//! The command bus, as its callers see it.

use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use lamport_gateway::{Command, Commands, Delivery, Error, Handler, Limits, NotRun, Outcome};

type Bus = Commands<String, &'static str>;
type Connected = Handler<String, &'static str>;
type Sent<'a> = Pin<Box<dyn Future<Output = Result<Outcome<&'static str>, Error>> + 'a>>;

const TIMEOUT: Duration = Duration::from_secs(10);
const NO_HANDLER: Outcome<&str> = Outcome::NotRun(NotRun::NoHandler);

fn bus() -> Arc<Bus> {
    Arc::new(Bus::new(Limits::default()))
}

/// A command `id` named `name`, whose body is its identifier.
fn command(id: &str, name: &str) -> Command<String> {
    Command {
        id: id.to_owned(),
        name: name.to_owned(),
        routing_key: None,
        priority: 0,
        size: 1,
        body: id.to_owned(),
    }
}

/// Connects the handler `client`, subscribed to `name` and with `permits`.
fn handler(bus: &Arc<Bus>, client: &str, name: &str, permits: u32) -> Connected {
    let handler = bus.connect("context", client);
    handler.subscribe([(name.to_owned(), 0)]).unwrap();
    handler.permit(permits).unwrap();
    handler
}

/// Polls `future` once.
fn poll<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// Sends `command`, and returns the call that waits for its outcome.
fn send(bus: &Bus, command: Command<String>) -> Sent<'_> {
    let mut sent: Sent<'_> = Box::pin(bus.dispatch("context", command, TIMEOUT));
    assert!(poll(sent.as_mut()).is_pending(), "the command is over already");
    sent
}

/// The next command that `handler` receives without waiting, by its body.
fn received(handler: &Connected) -> Option<String> {
    match poll(pin!(handler.next())) {
        Poll::Ready(delivery) => Some(delivery.body),
        Poll::Pending => None,
    }
}

#[tokio::test]
async fn a_command_reaches_its_handler_and_the_answer_its_sender() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 2);
    let first = send(&bus, command("c-1", "name"));
    let second = send(&bus, command("c-2", "name"));

    let delivery = |number, body: &str| Delivery {
        number,
        body: body.to_owned(),
    };
    assert_eq!(handler.next().await, delivery(1, "c-1"));
    assert_eq!(handler.next().await, delivery(2, "c-2"));
    handler.answer(2, "to the second").unwrap();
    handler.answer(1, "to the first").unwrap();
    assert_eq!(first.await, Ok(Outcome::Answered("to the first")));
    assert_eq!(second.await, Ok(Outcome::Answered("to the second")));
}

#[tokio::test]
async fn a_handler_that_waits_is_woken_by_a_command_and_by_a_permit() {
    let bus = bus();
    let handler = Arc::new(handler(&bus, "one", "name", 1));
    let receive = |handler: &Arc<Connected>| {
        let handler = Arc::clone(handler);
        tokio::spawn(async move { handler.next().await.body })
    };

    let waiting = receive(&handler);
    tokio::task::yield_now().await;
    let _first = send(&bus, command("c-1", "name"));
    assert_eq!(waiting.await.unwrap(), "c-1");

    let _second = send(&bus, command("c-2", "name"));
    let waiting = receive(&handler);
    tokio::task::yield_now().await;
    handler.permit(1).unwrap();
    assert_eq!(waiting.await.unwrap(), "c-2");
}

#[tokio::test]
async fn a_command_without_a_handler_is_not_run() {
    let bus = bus();
    let _other = handler(&bus, "one", "other", 1);
    assert_eq!(
        bus.dispatch("context", command("c-1", "name"), TIMEOUT).await,
        Ok(NO_HANDLER)
    );
}

#[tokio::test]
async fn contexts_are_separate() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 2);
    assert_eq!(
        bus.dispatch("another", command("c-1", "name"), TIMEOUT).await,
        Ok(NO_HANDLER)
    );

    // The same identifier can run in both.
    let another = bus.connect("another", "one");
    another.subscribe([("name".to_owned(), 0)]).unwrap();
    another.permit(1).unwrap();
    let _here = send(&bus, command("c-1", "name"));
    let mut there = Box::pin(bus.dispatch("another", command("c-1", "name"), TIMEOUT));
    assert!(poll(there.as_mut()).is_pending());
    assert_eq!(received(&another).as_deref(), Some("c-1"));
    another.answer(1, "there").unwrap();
    assert_eq!(there.await, Ok(Outcome::Answered("there")));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    assert_eq!(received(&handler), None);
}

#[tokio::test]
async fn a_routing_key_has_one_handler_and_load_factors_share_the_keys() {
    let bus = bus();
    let usual = handler(&bus, "usual", "name", 10_000);
    let double = bus.connect("context", "double");
    double.permit(10_000).unwrap();
    // The later subscription to a name replaces its load factor. 0 counts as 100.
    double.subscribe([("name".to_owned(), 1)]).unwrap();
    double.subscribe([("name".to_owned(), 200)]).unwrap();

    let mut sent = Vec::new();
    for number in 0..3_000 {
        for part in ["a", "b"] {
            sent.push(send(
                &bus,
                Command {
                    routing_key: Some(format!("key-{number}")),
                    ..command(&format!("{number}-{part}"), "name")
                },
            ));
        }
    }
    let keys = |handler: &Connected| {
        let bodies: Vec<_> = std::iter::from_fn(|| received(handler)).collect();
        for pair in bodies.chunks(2) {
            let key = |body: &str| body.split_once('-').unwrap().0.to_owned();
            assert_eq!(pair.len(), 2);
            assert_eq!(key(&pair[0]), key(&pair[1]), "one key has two handlers");
        }
        bodies.len() / 2
    };
    let (usual, double) = (keys(&usual), keys(&double));
    assert_eq!(usual + double, 3_000);
    assert!((900..1_100).contains(&usual), "{usual} and {double}");
}

#[tokio::test]
async fn queued_commands_are_delivered_by_priority_then_by_arrival() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    let mut sent = Vec::new();
    for (id, priority) in [("low", -1), ("first", 0), ("high", 7), ("second", 0)] {
        sent.push(send(
            &bus,
            Command {
                priority,
                ..command(id, "name")
            },
        ));
    }
    handler.permit(10).unwrap();
    let order: Vec<_> = std::iter::from_fn(|| received(&handler)).collect();
    assert_eq!(order, ["high", "first", "second", "low"]);
}

#[tokio::test]
async fn a_delivery_uses_a_permit() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    let _sent = ["c-1", "c-2", "c-3"].map(|id| send(&bus, command(id, "name")));
    assert_eq!(received(&handler), None);
    handler.permit(1).unwrap();
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    assert_eq!(received(&handler), None);
    // An answer brings no permit back.
    handler.answer(1, "done").unwrap();
    assert_eq!(received(&handler), None);
    handler.permit(1).unwrap();
    handler.permit(1).unwrap();
    assert_eq!(received(&handler).as_deref(), Some("c-2"));
    assert_eq!(received(&handler).as_deref(), Some("c-3"));
}

#[tokio::test]
async fn unused_permits_have_a_limit() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 9_999);
    handler.permit(1).unwrap();
    assert_eq!(handler.permit(1), Err(Error::TooManyPermits));
    assert_eq!(handler.permit(u32::MAX), Err(Error::TooManyPermits));
    let _sent = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    handler.permit(1).unwrap();
}

#[tokio::test]
async fn an_answer_must_name_a_delivery() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    let sent = send(&bus, command("c-1", "name"));
    assert_eq!(handler.answer(1, "before the delivery"), Err(Error::NeverDelivered(1)));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    assert_eq!(handler.answer(0, "to nothing"), Err(Error::NeverDelivered(0)));
    assert_eq!(handler.answer(2, "to nothing"), Err(Error::NeverDelivered(2)));
    handler.answer(1, "first").unwrap();
    // Further answers to a delivery are ignored.
    handler.answer(1, "second").unwrap();
    assert_eq!(sent.await, Ok(Outcome::Answered("first")));
}

#[tokio::test]
async fn subscriptions_have_a_limit() {
    let bus = Arc::new(Bus::new(Limits {
        subscriptions: 2,
        ..Limits::default()
    }));
    let handler = bus.connect("context", "one");
    let names = |names: &[&str]| names.iter().map(|name| ((*name).to_owned(), 0)).collect::<Vec<_>>();
    handler.subscribe(names(&["a", "b", "b"])).unwrap();
    handler.subscribe(names(&["a"])).unwrap();
    assert_eq!(
        handler.subscribe(names(&["b", "c"])),
        Err(Error::TooManySubscriptions(2))
    );
}
