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

fn too_many_waiting(handler: &str) -> Outcome<&'static str> {
    let handler = handler.into();
    Outcome::NotRun(NotRun::TooManyWaiting { handler })
}

fn no_permit_in_time(handler: &str) -> Outcome<&'static str> {
    let handler = handler.into();
    Outcome::NotRun(NotRun::NoPermitInTime { handler })
}

fn handler_lost(handler: &str) -> Outcome<&'static str> {
    let handler = handler.into();
    Outcome::Unknown(Unknown::HandlerLost { handler })
}

fn time_up(handler: &str) -> Outcome<&'static str> {
    let handler = handler.into();
    Outcome::Unknown(Unknown::TimeUp { handler })
}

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
    assert_eq!(woken(waiting).await, "c-1");

    let _second = send(&bus, command("c-2", "name"));
    let waiting = receive(&handler);
    tokio::task::yield_now().await;
    handler.permit(1).unwrap();
    assert_eq!(woken(waiting).await, "c-2");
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
    assert_eq!(
        outcome(send(&bus, command("c-1", "name"))).await,
        Ok(no_permit_in_time("one"))
    );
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
    assert_eq!(
        outcome(send(&bus, command("c-1", "name"))).await,
        Ok(no_permit_in_time("one"))
    );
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
    assert_eq!(outcome(sent).await, Ok(time_up("one")));
    // A late answer is no error.
    handler.answer(1, "late").unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_timeout_ends_at_the_limit() {
    let bus = bus();
    let _handler = handler(&bus, "one", "name", 0);
    let start = tokio::time::Instant::now();
    let sent = Box::pin(bus.dispatch("context", command("c-1", "name"), Duration::MAX));
    assert_eq!(outcome(sent).await, Ok(no_permit_in_time("one")));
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
    assert_eq!(outcome(sent).await, Ok(time_up("one")));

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
    assert_eq!(more(), Ok(too_many_waiting("one")));
    // It took no identifier, and there is room again once a command is delivered or cancelled.
    assert_eq!(more(), Ok(too_many_waiting("one")));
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
    let too_many = |command| over(&bus, command) == Ok(too_many_waiting("busy"));

    let queued = send(&bus, sized("c-1", "stuck", 4));
    let cancelled = send(&bus, sized("c-2", "busy", 6));
    assert!(too_many(sized("more", "busy", 1)));
    // A command no longer counts when it is cancelled, delivered or over.
    drop(cancelled);
    assert!(too_many(sized("more", "busy", 7)));
    let _delivered = send(&bus, sized("c-3", "busy", 6));
    busy.permit(1).unwrap();
    assert_eq!(received(&busy).as_deref(), Some("c-3"));
    assert_eq!(outcome(queued).await, Ok(no_permit_in_time("stuck")));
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
    let too_many = |id| over(&bus, command(id, "idle")) == Ok(too_many_waiting("idle"));

    // As a stream does, which asks, and then waits until it is worth another try.
    let waits = || {
        assert!(idle.try_next().is_none());
        idle.ready()
    };
    let waiting = waits();
    assert!(too_many("without a permit"));
    idle.permit(3).unwrap();
    let _first = send(&bus, command("c-2", "idle"));
    assert!(too_many("behind another"));
    assert_eq!(received(&idle).as_deref(), Some("c-2"));
    drop(waiting);
    assert!(too_many("without room on the stream"));
    let waiting = waits();
    let _second = send(&bus, command("c-3", "idle"));
    assert_eq!(received(&idle).as_deref(), Some("c-3"));
    drop(waiting);
    drop(waits());
    assert!(too_many("after the stream did something else"));
}

/// What the task `waiting` received, which has to be woken within 5 seconds.
async fn woken(waiting: tokio::task::JoinHandle<String>) -> String {
    let woken = tokio::time::timeout(Duration::from_secs(5), waiting).await;
    woken.expect("the handler still waits").unwrap()
}

/// Everything that `handler` receives without waiting, by its body.
fn all_received(handler: &Connected) -> Vec<String> {
    std::iter::from_fn(|| received(handler)).collect()
}

/// What became of a command that is over already.
fn ended(mut sent: Sent<'_>) -> Result<Outcome<&'static str>, Error> {
    match poll(sent.as_mut()) {
        Poll::Ready(outcome) => outcome,
        Poll::Pending => panic!("the command is still running"),
    }
}

#[tokio::test]
async fn the_result_of_a_command_is_unknown_when_its_handler_is_lost() {
    let bus = bus();
    let lost = handler(&bus, "one", "name", 1);
    let sent = send(&bus, command("c-1", "name"));
    assert_eq!(received(&lost).as_deref(), Some("c-1"));
    let _other = handler(&bus, "two", "name", 1);
    drop(lost);
    assert_eq!(ended(sent), Ok(handler_lost("one")));
    // Its identifier is free, and only the other handler is left.
    let _again = send(&bus, command("c-1", "name"));
}

#[tokio::test]
async fn queued_commands_of_a_lost_handler_are_not_run_without_another_handler() {
    let bus = bus();
    let lost = handler(&bus, "one", "name", 0);
    let sent = send(&bus, command("c-1", "name"));
    drop(lost);
    assert_eq!(ended(sent), Ok(NO_HANDLER));
    assert_eq!(over(&bus, command("c-1", "name")), Ok(NO_HANDLER));
}

#[tokio::test]
async fn queued_commands_of_a_lost_handler_keep_their_place_at_another() {
    let bus = bus();
    let lost = handler(&bus, "one", "name", 0);
    let ranked = |id: &str, priority| Command {
        priority,
        ..command(id, "name")
    };
    let _first = send(&bus, ranked("first", 0));
    let _low = send(&bus, ranked("low", -1));
    let staying = handler(&bus, "two", "other", 0);
    let _middle = send(
        &bus,
        Command {
            name: "other".to_owned(),
            ..ranked("middle", 0)
        },
    );
    let _last = send(&bus, ranked("last", 0));
    staying.subscribe([("name".to_owned(), 0)]).unwrap();
    // A new subscription moves nothing.
    staying.permit(10).unwrap();
    assert_eq!(received(&staying).as_deref(), Some("middle"));
    assert_eq!(received(&staying), None);
    let _late = send(
        &bus,
        Command {
            name: "other".to_owned(),
            ..ranked("late", 0)
        },
    );

    drop(lost);
    assert_eq!(all_received(&staying), ["first", "last", "late", "low"]);
}

#[tokio::test]
async fn a_command_that_moves_wakes_its_new_handler() {
    let bus = bus();
    let lost = handler(&bus, "one", "name", 0);
    let _sent = send(&bus, command("c-1", "name"));
    let other = handler(&bus, "two", "name", 1);
    let waiting = tokio::spawn(async move { other.next().await.body });
    tokio::task::yield_now().await;
    drop(lost);
    assert_eq!(woken(waiting).await, "c-1");
}

#[tokio::test]
async fn a_command_that_moves_to_a_full_queue_is_not_run() {
    let bus = bus();
    let lost = handler(&bus, "one", "name", 0);
    let moved = send(&bus, command("moved", "name"));
    let full = handler(&bus, "two", "other", 0);
    let _queued: Vec<_> = (0..10_000)
        .map(|id| send(&bus, command(&id.to_string(), "other")))
        .collect();
    full.subscribe([("name".to_owned(), 0)]).unwrap();
    drop(lost);
    assert_eq!(ended(moved), Ok(too_many_waiting("two")));
}

#[tokio::test]
async fn an_unsubscribed_handler_receives_no_more_commands_of_the_name() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    handler.subscribe([("kept".to_owned(), 0)]).unwrap();
    let delivered = send(&bus, command("delivered", "name"));
    assert_eq!(received(&handler).as_deref(), Some("delivered"));
    let queued = send(&bus, command("queued", "name"));
    let _kept = send(&bus, command("kept", "kept"));

    handler.unsubscribe(["name".to_owned(), "never subscribed".to_owned()]);
    assert_eq!(ended(queued), Ok(NO_HANDLER));
    assert_eq!(over(&bus, command("late", "name")), Ok(NO_HANDLER));
    handler.permit(10).unwrap();
    assert_eq!(all_received(&handler), ["kept"]);
    // It can still answer what it received.
    handler.answer(1, "done").unwrap();
    assert_eq!(delivered.await, Ok(Outcome::Answered("done")));
    // It can subscribe again.
    handler.subscribe([("name".to_owned(), 0)]).unwrap();
    let _again = send(&bus, command("again", "name"));
    assert_eq!(received(&handler).as_deref(), Some("again"));
}

#[tokio::test]
async fn queued_commands_of_an_unsubscribed_name_move_to_another_handler() {
    let bus = bus();
    let leaving = handler(&bus, "one", "name", 0);
    let _sent = send(&bus, command("c-1", "name"));
    let other = handler(&bus, "two", "name", 1);
    leaving.unsubscribe(["name".to_owned()]);
    assert_eq!(received(&other).as_deref(), Some("c-1"));
}

#[tokio::test]
async fn an_unsubscribed_name_no_longer_counts_for_the_limit() {
    let bus = Arc::new(Bus::new(Limits {
        subscriptions: 1,
        ..Limits::default()
    }));
    let handler = handler(&bus, "one", "a", 0);
    handler.unsubscribe(["a".to_owned()]);
    handler.subscribe([("b".to_owned(), 0)]).unwrap();
}

/// A client replaces its stream, for example to renew its token.
#[tokio::test]
async fn of_two_streams_of_a_handler_the_last_to_subscribe_receives_the_commands() {
    let bus = bus();
    let older = handler(&bus, "one", "name", 2);
    older.subscribe([("older only".to_owned(), 0)]).unwrap();
    let first = send(&bus, command("c-1", "name"));
    assert_eq!(received(&older).as_deref(), Some("c-1"));
    let _queued = send(&bus, command("c-2", "name"));
    let _stays = send(&bus, command("c-3", "older only"));

    // The queued commands of the name move to the newer stream, whatever its load factor.
    let newer = bus.connect("context", "one");
    newer.subscribe([("name".to_owned(), 1)]).unwrap();
    newer.permit(10).unwrap();
    assert_eq!(all_received(&newer), ["c-2"]);
    assert_eq!(all_received(&older), ["c-3"]);
    let _next = send(&bus, command("c-4", "name"));
    assert_eq!(all_received(&newer), ["c-4"]);
    older.answer(1, "from the older stream").unwrap();
    assert_eq!(first.await, Ok(Outcome::Answered("from the older stream")));

    // The older stream is still subscribed, so it receives the commands again without the newer one.
    let _last = send(&bus, command("c-5", "name"));
    drop(newer);
    older.permit(1).unwrap();
    assert_eq!(all_received(&older), ["c-5"]);
}

#[tokio::test]
async fn queued_commands_of_an_older_stream_move_to_no_other_handler() {
    let bus = bus();
    let _older = handler(&bus, "one", "name", 0);
    let _queued: Vec<_> = (0..10).map(|id| send(&bus, command(&id.to_string(), "name"))).collect();
    let other = bus.connect("context", "two");
    other.subscribe([("name".to_owned(), 10_000)]).unwrap();
    other.permit(10).unwrap();
    let newer = bus.connect("context", "one");
    newer.subscribe([("name".to_owned(), 1)]).unwrap();
    newer.permit(10).unwrap();
    assert_eq!(all_received(&other), [""; 0]);
    assert_eq!(all_received(&newer).len(), 10);
}

#[tokio::test]
async fn the_end_of_an_older_stream_leaves_the_newer_one_alone() {
    let bus = bus();
    let older = handler(&bus, "one", "name", 0);
    let newer = handler(&bus, "one", "name", 1);
    let _sent = send(&bus, command("c-1", "name"));
    drop(older);
    assert_eq!(all_received(&newer), ["c-1"]);
}

#[tokio::test]
async fn a_command_that_moves_counts_once_for_the_size_of_the_queues() {
    let bus = Arc::new(Bus::new(Limits {
        queued_bytes: 2,
        ..Limits::default()
    }));
    let lost = handler(&bus, "one", "name", 0);
    let _moved = send(&bus, command("c-1", "name"));
    let other = handler(&bus, "two", "name", 0);
    drop(lost);
    let queued = send(&bus, command("c-2", "name"));
    assert_eq!(over(&bus, command("c-3", "name")), Ok(too_many_waiting("two")));
    drop(other);
    assert_eq!(ended(queued), Ok(NO_HANDLER));
    // Nothing is queued now.
    let _three = handler(&bus, "three", "name", 0);
    let _full = send(
        &bus,
        Command {
            size: 2,
            ..command("c-4", "name")
        },
    );
}

/// A handler that never answers would otherwise fill the memory of the node.
#[tokio::test(start_paused = true)]
async fn a_handler_has_at_most_ten_thousand_deliveries_without_an_answer() {
    let bus = Arc::new(Bus::new(Limits {
        queued_bytes: 1,
        ..Limits::default()
    }));
    let handler = Arc::new(handler(&bus, "one", "name", 10_000));
    for id in 0..10_000 {
        let sent = send(&bus, command(&id.to_string(), "name"));
        assert_eq!(received(&handler), Some(id.to_string()));
        // It counts also when its sender no longer waits.
        drop(sent);
    }
    handler.permit(2).unwrap();
    let _next = send(&bus, command("next", "name"));
    assert_eq!(received(&handler), None);
    // The command is queued, so it counts for the size of the queues.
    assert_eq!(over(&bus, command("more", "name")), Ok(too_many_waiting("one")));

    let waiting = tokio::spawn({
        let handler = Arc::clone(&handler);
        async move { handler.next().await.body }
    });
    tokio::task::yield_now().await;
    handler.answer(1, "done").unwrap();
    assert_eq!(woken(waiting).await, "next");
    let last = send(&bus, command("last", "name"));
    assert_eq!(received(&handler), None);

    // Those without an answer are over after the longest timeout.
    tokio::time::advance(Duration::from_mins(5)).await;
    assert_eq!(ended(last), Ok(no_permit_in_time("one")));
    let _later = send(&bus, command("later", "name"));
    assert_eq!(received(&handler).as_deref(), Some("later"));
}

/// The bus cleans up a few of them with each command, and still knows which identifiers are free.
#[tokio::test(start_paused = true)]
async fn many_identifiers_are_free_at_once_after_the_longest_timeout() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 2_000);
    for id in 0..1_000 {
        let sent = send(&bus, command(&id.to_string(), "name"));
        assert!(received(&handler).is_some());
        drop(sent);
    }
    tokio::time::advance(Duration::from_mins(5)).await;
    for id in (0..1_000).rev() {
        drop(send(&bus, command(&id.to_string(), "name")));
    }
}

/// The permit can come after the timeout and before the task of the sender runs.
#[tokio::test(start_paused = true)]
async fn a_command_past_its_timeout_is_not_delivered() {
    let bus = Arc::new(Bus::new(Limits {
        queued_bytes: 2,
        ..Limits::default()
    }));
    let handler = handler(&bus, "one", "name", 0);
    let first = send(&bus, command("c-1", "name"));
    let second = send(&bus, command("c-2", "name"));
    tokio::time::advance(TIMEOUT).await;
    handler.permit(1).unwrap();
    assert_eq!(received(&handler), None);
    assert_eq!(ended(first), Ok(no_permit_in_time("one")));
    assert_eq!(ended(second), Ok(no_permit_in_time("one")));
    // They used no permit, and no longer count for the size of the queues.
    let _next = send(
        &bus,
        Command {
            size: 2,
            ..command("c-3", "name")
        },
    );
    assert_eq!(received(&handler).as_deref(), Some("c-3"));
}

/// The stream waits already, so nothing else wakes it for the second command.
#[tokio::test(start_paused = true)]
async fn a_command_behind_one_past_its_timeout_is_delivered() {
    let bus = bus();
    let handler = Arc::new(handler(&bus, "one", "name", 0));
    let _expired = send(&bus, command("expired", "name"));
    let mut live = std::pin::pin!(bus.dispatch("context", command("live", "name"), TIMEOUT * 6));
    assert!(poll(live.as_mut()).is_pending());
    let waiting = tokio::spawn({
        let handler = Arc::clone(&handler);
        async move { handler.next().await.body }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(TIMEOUT).await;
    handler.permit(1).unwrap();
    assert_eq!(woken(waiting).await, "live");
}

#[tokio::test(start_paused = true)]
async fn the_longest_timeout_can_be_longer_than_the_clock_can_count() {
    let bus = Arc::new(Bus::new(Limits {
        timeout: Duration::MAX,
        ..Limits::default()
    }));
    let handler = handler(&bus, "one", "name", 1);
    let mut sent: Sent<'_> = Box::pin(bus.dispatch("context", command("c-1", "name"), Duration::MAX));
    assert!(poll(sent.as_mut()).is_pending());
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    handler.answer(1, "done").unwrap();
    assert_eq!(ended(sent), Ok(Outcome::Answered("done")));
}

#[tokio::test(start_paused = true)]
async fn a_command_that_moved_keeps_its_timeout() {
    let bus = bus();
    let lost = handler(&bus, "one", "name", 0);
    let start = tokio::time::Instant::now();
    let moved = send(&bus, command("c-1", "name"));
    tokio::time::advance(TIMEOUT / 2).await;
    let _other = handler(&bus, "two", "name", 0);
    drop(lost);
    assert_eq!(outcome(moved).await, Ok(no_permit_in_time("two")));
    assert_eq!(start.elapsed().as_secs(), TIMEOUT.as_secs());
}

#[tokio::test]
async fn commands_that_move_are_shared_among_the_other_handlers_by_key() {
    let bus = bus();
    let lost = handler(&bus, "one", "name", 0);
    let keyed = |number: usize| Command {
        routing_key: Some(format!("key-{}", number / 2)),
        ..command(&format!("{}-{number}", number / 2), "name")
    };
    let _sent: Vec<_> = (0..400).map(|number| send(&bus, keyed(number))).collect();
    let others = ["two", "three"].map(|name| handler(&bus, name, "name", 1_000));
    drop(lost);
    let shares = others.each_ref().map(all_received);
    assert_eq!(shares[0].len() + shares[1].len(), 400);
    for share in shares {
        assert!((120..280).contains(&share.len()), "{} of 400", share.len());
        for pair in share.chunks(2) {
            let key = |body: &str| body.split_once('-').unwrap().0.to_owned();
            assert_eq!(key(&pair[0]), key(&pair[1]), "one key has two handlers");
        }
    }
}

const STOPPING: Outcome<&str> = Outcome::NotRun(NotRun::Stopping);

#[tokio::test]
async fn a_stop_ends_queued_and_new_commands_and_lets_handlers_answer() {
    let bus = Arc::new(Bus::new(Limits {
        queued_bytes: 1,
        ..Limits::default()
    }));
    let one = handler(&bus, "one", "name", 1);
    let _two = handler(&bus, "two", "other", 0);
    let delivered = send(&bus, command("c-1", "name"));
    assert_eq!(received(&one).as_deref(), Some("c-1"));
    let queued = send(&bus, command("c-2", "other"));

    bus.stop();
    assert_eq!(ended(queued), Ok(STOPPING));
    assert_eq!(over(&bus, command("c-3", "name")), Ok(STOPPING));
    assert_eq!(over(&bus, command("c-4", "nobody handles this")), Ok(STOPPING));
    assert_eq!(over(&bus, command("c-1", "name")), Err(Error::IdTaken));

    // A handler that arrives late changes nothing.
    let late = handler(&bus, "three", "name", 1);
    assert_eq!(over(&bus, command("c-5", "name")), Ok(STOPPING));
    assert_eq!(received(&late), None);
    one.answer(1, "done").unwrap();
    assert_eq!(ended(delivered), Ok(Outcome::Answered("done")));
}

/// Whether `handler` has answered everything.
fn settled(handler: &Connected) -> bool {
    poll(pin!(handler.settled())).is_ready()
}

#[tokio::test]
async fn a_handler_is_settled_once_it_answered_everything() {
    let bus = bus();
    let handler = Arc::new(handler(&bus, "one", "name", 2));
    assert!(settled(&handler));
    let _sent = ["c-1", "c-2"].map(|id| send(&bus, command(id, "name")));
    assert!(settled(&handler), "a queued command is not a delivery");
    assert_eq!(all_received(&handler).len(), 2);

    let waiting = tokio::spawn({
        let handler = Arc::clone(&handler);
        async move {
            handler.settled().await;
            "settled".to_owned()
        }
    });
    tokio::task::yield_now().await;
    handler.answer(1, "done").unwrap();
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished(), "one is not answered");
    handler.answer(2, "done").unwrap();
    assert_eq!(woken(waiting).await, "settled");
}

#[tokio::test(start_paused = true)]
async fn a_handler_is_settled_once_its_deliveries_are_past_the_longest_timeout() {
    let timeout = TIMEOUT * 2;
    let bus = Arc::new(Bus::new(Limits {
        timeout,
        ..Limits::default()
    }));
    let handler = handler(&bus, "one", "name", 1);
    let start = tokio::time::Instant::now();
    let sent = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    assert_eq!(outcome(sent).await, Ok(time_up("one")));
    handler.settled().await;
    // The timer counts in milliseconds.
    assert_eq!(start.elapsed().as_secs(), timeout.as_secs());
}

/// The task of the sender may not have run since its timeout.
#[tokio::test(start_paused = true)]
async fn a_handler_is_settled_even_if_the_timer_of_a_sender_is_late() {
    let bus = Arc::new(Bus::new(Limits {
        timeout: TIMEOUT,
        ..Limits::default()
    }));
    let handler = handler(&bus, "one", "name", 1);
    let sent = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    tokio::time::advance(TIMEOUT).await;
    assert!(settled(&handler));
    assert_eq!(ended(sent), Ok(time_up("one")));
}

#[tokio::test]
async fn a_handler_that_disconnects_receives_and_loses_nothing_more() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 5);
    let sent = send(&bus, command("c-1", "name"));
    assert_eq!(received(&handler).as_deref(), Some("c-1"));
    handler.disconnect();
    assert_eq!(ended(sent), Ok(handler_lost("one")));
    assert_eq!(over(&bus, command("c-2", "name")), Ok(NO_HANDLER));
    assert!(settled(&handler));

    // Whatever comes after is ignored.
    handler.subscribe([("name".to_owned(), 0)]).unwrap();
    handler.permit(1).unwrap();
    handler.answer(1, "late").unwrap();
    handler.disconnect();
    assert_eq!(received(&handler), None);
    assert_eq!(over(&bus, command("c-3", "name")), Ok(NO_HANDLER));
}
