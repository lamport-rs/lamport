//! The command bus, as its callers see it.

use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use lamport_gateway::{Command, Commands, Delivery, Error, Handler, Limits, NotRun, Outcome, Unknown};

type Bus = Commands<String, &'static str>;
type Connected = Handler<String, &'static str>;
type Sent<'a> = Pin<Box<dyn Future<Output = Result<Outcome<&'static str>, Error>> + 'a>>;

const TIMEOUT: Duration = Duration::from_secs(10);
const NO_HANDLER: Outcome<&str> = Outcome::NotRun(NotRun::NoHandler);
const TOO_MANY_WAITING: Outcome<&str> = Outcome::NotRun(NotRun::TooManyWaiting);
const NO_PERMIT_IN_TIME: Outcome<&str> = Outcome::NotRun(NotRun::NoPermitInTime);
const TIME_UP: Outcome<&str> = Outcome::Unknown(Unknown::TimeUp);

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

/// Sends `command`, which is over at once, and returns what became of it.
fn over(bus: &Bus, command: Command<String>) -> Result<Outcome<&'static str>, Error> {
    match poll(pin!(bus.dispatch("context", command, TIMEOUT))) {
        Poll::Ready(outcome) => outcome,
        Poll::Pending => panic!("the command is still running"),
    }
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

/// Waits for what becomes of a command, for an hour at most.
async fn outcome(sent: Sent<'_>) -> Result<Outcome<&'static str>, Error> {
    let hour = Duration::from_hours(1);
    tokio::time::timeout(hour, sent)
        .await
        .expect("the command has no outcome")
}

#[tokio::test(start_paused = true)]
async fn a_command_without_a_permit_before_its_timeout_is_not_run() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    let start = tokio::time::Instant::now();
    assert_eq!(outcome(send(&bus, command("c-1", "name"))).await, Ok(NO_PERMIT_IN_TIME));
    assert_eq!(start.elapsed().as_secs(), TIMEOUT.as_secs());
    // It is never delivered.
    handler.permit(1).unwrap();
    assert_eq!(received(&handler), None);
}

/// A stream without room asks for no command, whatever permits the handler has.
#[tokio::test(start_paused = true)]
async fn a_command_stays_queued_while_the_stream_has_no_room() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    assert_eq!(outcome(send(&bus, command("c-1", "name"))).await, Ok(NO_PERMIT_IN_TIME));
    // The command used no permit, so the next one gets it.
    let _sent = send(&bus, command("c-2", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-2"));
}

#[tokio::test(start_paused = true)]
async fn the_result_of_a_command_without_an_answer_before_its_timeout_is_unknown() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    let sent = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    assert_eq!(outcome(sent).await, Ok(TIME_UP));
    // A late answer is no error.
    handler.answer(1, "late").unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_timeout_ends_at_the_limit() {
    let bus = bus();
    let _handler = handler(&bus, "one", "name", 0);
    let start = tokio::time::Instant::now();
    let sent = Box::pin(bus.dispatch("context", command("c-1", "name"), Duration::MAX));
    assert_eq!(outcome(sent).await, Ok(NO_PERMIT_IN_TIME));
    assert_eq!(start.elapsed().as_secs(), 5 * 60);
}

#[tokio::test]
async fn a_cancelled_command_leaves_the_queue() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    drop(send(&bus, command("c-1", "name")));
    assert_eq!(received(&handler), None);
    // Its identifier is free, and its permit is unused.
    let _again = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
}

#[tokio::test]
async fn a_handler_finishes_a_delivered_command_whose_sender_cancelled() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 2);
    let sent = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    drop(sent);
    assert_eq!(
        over(&bus, command("c-1", "name")),
        Err(Error::IdTaken),
        "the handler may still be working on it"
    );
    handler.answer(1, "to nobody").unwrap();
    let _again = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
}

#[tokio::test]
async fn an_identifier_is_taken_until_the_command_is_over() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    handler.subscribe([("another".to_owned(), 0)]).unwrap();
    let taken = || over(&bus, command("c-1", "another")) == Err(Error::IdTaken);

    let sent = send(&bus, command("c-1", "name"));
    assert!(taken(), "queued");
    handler.permit(1).unwrap();
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    assert!(taken(), "delivered");
    handler.answer(1, "done").unwrap();
    assert_eq!(sent.await, Ok(Outcome::Answered("done")));
    let _again = send(&bus, command("c-1", "another"));
}

#[tokio::test(start_paused = true)]
async fn a_command_that_timed_out_frees_its_identifier_after_the_longest_timeout() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 2);
    let start = tokio::time::Instant::now();
    let sent = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    assert_eq!(outcome(sent).await, Ok(TIME_UP));

    let limit = start + Duration::from_mins(5);
    tokio::time::sleep_until(limit - Duration::from_secs(1)).await;
    assert_eq!(over(&bus, command("c-1", "name")), Err(Error::IdTaken));
    tokio::time::sleep_until(limit).await;
    let again = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    // An answer to the first delivery is still accepted, and doesn't answer the second.
    handler.answer(1, "very late").unwrap();
    handler.answer(2, "done").unwrap();
    assert_eq!(outcome(again).await, Ok(Outcome::Answered("done")));
}

#[tokio::test]
async fn at_most_ten_thousand_commands_are_queued_for_a_handler() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    let mut sent: Vec<_> = (0..10_000)
        .map(|id| send(&bus, command(&id.to_string(), "name")))
        .collect();
    let more = || over(&bus, command("more", "name"));
    assert_eq!(more(), Ok(TOO_MANY_WAITING));
    // It took no identifier, and there is room again once a command is delivered or cancelled.
    assert_eq!(more(), Ok(TOO_MANY_WAITING));
    handler.permit(1).unwrap();
    assert_eq!(received(&handler).as_deref(), Some("0"));
    let _more = send(&bus, command("more", "name"));
    drop(sent.pop());
    let _last = send(&bus, command("last", "name"));
    assert_eq!(more(), Err(Error::IdTaken));
}

#[tokio::test(start_paused = true)]
async fn the_size_of_the_queued_commands_on_the_node_has_a_limit() {
    let bus = Arc::new(Bus::new(Limits {
        queued_bytes: 10,
        ..Limits::default()
    }));
    let stuck = handler(&bus, "stuck", "stuck", 0);
    let busy = handler(&bus, "busy", "busy", 0);
    let sized = |id: &str, name: &str, size| Command {
        size,
        ..command(id, name)
    };
    let too_many = |command| over(&bus, command) == Ok(TOO_MANY_WAITING);

    let queued = send(&bus, sized("c-1", "stuck", 4));
    let cancelled = send(&bus, sized("c-2", "busy", 6));
    assert!(too_many(sized("more", "busy", 1)));
    // A command no longer counts when it is cancelled, delivered or over.
    drop(cancelled);
    assert!(too_many(sized("more", "busy", 7)));
    let _delivered = send(&bus, sized("c-3", "busy", 6));
    busy.permit(1).unwrap();
    assert_eq!(received(&busy).as_deref(), Some("c-3"));
    assert_eq!(outcome(queued).await, Ok(NO_PERMIT_IN_TIME));
    let _full = send(&bus, sized("c-4", "stuck", 10));
    assert!(too_many(sized("more", "busy", 1)));
    assert_eq!(received(&stuck), None);
}

/// A handler that keeps up is not held back by the queue of another one.
#[tokio::test]
async fn a_handler_that_waits_for_a_command_receives_one_when_the_node_is_full() {
    let bus = Arc::new(Bus::new(Limits {
        queued_bytes: 1,
        ..Limits::default()
    }));
    let _stuck = handler(&bus, "stuck", "stuck", 0);
    let idle = handler(&bus, "idle", "idle", 0);
    let _full = send(&bus, command("c-1", "stuck"));
    let too_many = |id| over(&bus, command(id, "idle")) == Ok(TOO_MANY_WAITING);

    assert_eq!(received(&idle), None);
    assert!(too_many("without a permit"));
    idle.permit(3).unwrap();
    let _first = send(&bus, command("c-2", "idle"));
    assert!(too_many("behind another"));
    assert_eq!(received(&idle).as_deref(), Some("c-2"));
    assert!(too_many("without room on the stream"));
    assert_eq!(received(&idle), None);
    let _second = send(&bus, command("c-3", "idle"));
}
