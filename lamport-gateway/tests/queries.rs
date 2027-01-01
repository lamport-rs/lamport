//! The query bus, as its callers see it.

use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use lamport_gateway::{
    Asked, Command, Commands, Error, Limits, Queries, Query, QueryDelivery, QueryHandler, QueryLimits, Reply,
};

type Bus = Queries<String, &'static str, &'static str>;
type Handler = QueryHandler<String, &'static str, &'static str>;
type Sender = Asked<String, &'static str, &'static str>;
type Replied = Reply<&'static str, &'static str>;

const TIMEOUT: Duration = Duration::from_secs(10);
const MILLISECOND: Duration = Duration::from_millis(1);
/// Two milliseconds before [`TIMEOUT`].
const ALMOST: Duration = Duration::from_millis(9_998);

/// Number of results that a handler can send before its sender reads.
const ROOM: u32 = 16;

fn bus_with(limits: QueryLimits, queued_bytes: usize) -> Arc<Bus> {
    let commands = Commands::<(), ()>::new(Limits {
        queued_bytes,
        ..Limits::default()
    });
    Arc::new(Bus::new(limits, commands.queued_bytes()))
}

fn bus() -> Arc<Bus> {
    bus_with(QueryLimits::default(), 1_000_000)
}

/// A bus that holds `each` bytes for a sender, and `total` for all.
fn holding(each: usize, total: usize) -> Arc<Bus> {
    let limits = QueryLimits {
        unread_bytes: each,
        unread_total_bytes: total,
        ..QueryLimits::default()
    };
    bus_with(limits, 1_000_000)
}

/// A query `id` named `name`, whose body is its identifier.
fn query(id: &str, name: &str) -> Query<String> {
    Query {
        id: id.to_owned(),
        name: name.to_owned(),
        priority: 0,
        size: 1,
        body: id.to_owned(),
    }
}

fn ask(bus: &Arc<Bus>, query: Query<String>) -> Sender {
    bus.ask("context", query, TIMEOUT).unwrap()
}

fn watch(bus: &Arc<Bus>, id: &str) -> Sender {
    bus.watch("context", query(id, "name"), TIMEOUT).unwrap()
}

/// Passes `update` on with its length as the size.
fn update(handler: &Handler, number: u64, update: &'static str) {
    handler.update(number, update.len(), update).unwrap();
}

/// Connects the handler `client`, subscribed to `name` and with `permits`.
fn handler(bus: &Arc<Bus>, client: &str, name: &str, permits: u32) -> Handler {
    let handler = bus.connect("context", client);
    handler.subscribe([name.to_owned()]).unwrap();
    handler.permit(permits).unwrap();
    handler
}

/// Passes `result` on with its length as the size.
fn respond(handler: &Handler, number: u64, result: &'static str) {
    handler.respond(number, vec![(result.len(), result)]).unwrap();
}

/// What the handler receives without waiting.
fn sent(handler: &Handler) -> Vec<String> {
    let deliveries = std::iter::from_fn(|| handler.try_next());
    let shown = deliveries.map(|delivery| match delivery {
        QueryDelivery::Query { number, room, body } => {
            assert_eq!(room, ROOM);
            format!("{number}: {body}")
        }
        QueryDelivery::Room { number, results } => format!("{number}: room for {results}"),
        QueryDelivery::Cancelled { number } => format!("{number}: cancelled"),
        QueryDelivery::LiveQueryStarted { number, body } => format!("live {number}: {body}"),
        QueryDelivery::LiveQueryEnded { number } => format!("live {number}: over"),
    });
    shown.collect()
}

/// What the sender reads without waiting, and whether the query has ended.
fn replies(sender: &mut Sender) -> (Vec<Replied>, bool) {
    let mut seen = Vec::new();
    loop {
        match poll(pin!(sender.next())) {
            Poll::Ready(Some(reply)) => seen.push(reply),
            Poll::Ready(None) => return (seen, true),
            Poll::Pending => return (seen, false),
        }
    }
}

/// Polls `future` once.
fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn name(handler: &str) -> Arc<str> {
    handler.into()
}

fn lost(handler: &str, delivered: bool) -> Replied {
    let handler = name(handler);
    Reply::HandlerLost { handler, delivered }
}

const NOTHING: [&str; 0] = [];

#[tokio::test]
async fn a_query_reaches_its_handler_and_the_results_its_sender() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 2);
    let (mut first, mut second) = (ask(&bus, query("q-1", "name")), ask(&bus, query("q-2", "name")));
    assert_eq!(sent(&handler), ["1: q-1", "2: q-2"]);

    respond(&handler, 2, "to the second");
    handler.respond(1, vec![(1, "a"), (1, "b")]).unwrap();
    handler.complete(1, 1, Ok("done")).unwrap();
    let all = vec![Reply::Result("a"), Reply::Result("b"), Reply::Completed("done")];
    assert_eq!(replies(&mut first), (all, true));
    assert_eq!(replies(&mut second), (vec![Reply::Result("to the second")], false));
    // A query without a result.
    handler.complete(2, 1, Ok("done")).unwrap();
    assert_eq!(replies(&mut second), (vec![Reply::Completed("done")], true));
}

#[tokio::test(start_paused = true)]
async fn each_side_is_woken_by_what_the_other_one_does() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    let mut sender = ask(&bus, query("q-1", "name"));
    let handled = async {
        assert!(matches!(handler.next().await, QueryDelivery::Query { number: 1, .. }));
        respond(&handler, 1, "a");
        let room = QueryDelivery::Room { number: 1, results: 1 };
        assert_eq!(handler.next().await, room);
        handler.complete(1, 1, Ok("done")).unwrap();
        // The next one comes while the handler waits for it.
        assert!(matches!(handler.next().await, QueryDelivery::Query { number: 2, .. }));
        assert_eq!(handler.next().await, QueryDelivery::Cancelled { number: 2 });
    };
    let asked = async {
        tokio::time::sleep(MILLISECOND).await;
        handler.permit(2).unwrap();
        assert_eq!(sender.next().await, Some(Reply::Result("a")));
        assert_eq!(sender.next().await, Some(Reply::Completed("done")));
        assert_eq!(sender.next().await, None);
        tokio::time::sleep(MILLISECOND).await;
        let second = ask(&bus, query("q-2", "name"));
        tokio::time::sleep(MILLISECOND).await;
        drop(second);
    };
    tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(handled, asked) })
        .await
        .expect("a side was not woken");
}

#[tokio::test]
async fn a_query_nobody_subscribed_to_has_no_handler() {
    let bus = bus();
    let handler = handler(&bus, "one", "known", 1);
    assert_eq!(
        replies(&mut ask(&bus, query("q", "unknown"))),
        (vec![Reply::NoHandler], true)
    );
    let mut elsewhere = bus.ask("elsewhere", query("q", "known"), TIMEOUT).unwrap();
    assert_eq!(replies(&mut elsewhere), (vec![Reply::NoHandler], true));
    assert_eq!(replies(&mut ask(&bus, query("q", "known"))), (vec![], false));

    handler.unsubscribe(["known".to_owned(), "never subscribed".to_owned()]);
    assert_eq!(
        replies(&mut ask(&bus, query("q", "known"))),
        (vec![Reply::NoHandler], true)
    );
}

#[tokio::test]
async fn handlers_of_a_name_take_turns_also_those_with_one_name() {
    let bus = bus();
    let handlers = ["a", "b", "b"].map(|client| handler(&bus, client, "name", 10));
    // Subscribing again gives no second turn.
    handlers[0].subscribe(["name".to_owned()]).unwrap();
    let _asked: Vec<_> = (0..6).map(|id| ask(&bus, query(&id.to_string(), "name"))).collect();
    assert_eq!(sent(&handlers[0]), ["1: 0", "2: 3"]);
    assert_eq!(sent(&handlers[1]), ["1: 1", "2: 4"]);
    assert_eq!(sent(&handlers[2]), ["1: 2", "2: 5"]);
}

#[tokio::test]
async fn queries_of_two_names_asked_in_turn_are_each_shared_by_the_handlers() {
    let bus = bus();
    let handlers = ["a", "b"].map(|client| handler(&bus, client, "list", 1000));
    for handler in &handlers {
        handler.subscribe(["find".to_owned()]).unwrap();
    }
    let mut asked = Vec::new();
    for number in 0..50 {
        for name in ["list", "find"] {
            asked.push(ask(&bus, query(&format!("{name}-{number}"), name)));
        }
    }
    for handler in &handlers {
        let received = sent(handler);
        for name in ["list", "find"] {
            assert_eq!(received.iter().filter(|line| line.contains(name)).count(), 25, "{name}");
        }
    }
}

#[tokio::test]
async fn a_busy_handler_keeps_its_turn() {
    let bus = bus();
    let (busy, free) = (handler(&bus, "busy", "name", 0), handler(&bus, "free", "name", 5));
    let _asked: Vec<_> = (0..4).map(|id| ask(&bus, query(&id.to_string(), "name"))).collect();
    assert_eq!(sent(&free), ["1: 1", "2: 3"]);
    busy.permit(5).unwrap();
    assert_eq!(sent(&busy), ["1: 0", "2: 2"]);
}

#[tokio::test]
async fn queries_wait_for_permits_by_priority_and_one_whose_sender_gave_up_is_not_sent() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    let prioritized = |id: &str, priority| Query {
        priority,
        ..query(id, "name")
    };
    let _low = ask(&bus, prioritized("low", -1));
    let _normal = ask(&bus, prioritized("normal", 0));
    let given_up = ask(&bus, prioritized("gone", 9));
    let _high = ask(&bus, prioritized("high", 5));
    let _later = ask(&bus, prioritized("later", 0));
    drop(given_up);
    assert_eq!(sent(&handler), NOTHING);

    handler.permit(1).unwrap();
    assert_eq!(sent(&handler), ["1: high"]);
    handler.permit(5).unwrap();
    assert_eq!(sent(&handler), ["2: normal", "3: later", "4: low"]);
}

#[tokio::test]
async fn queued_queries_stay_with_a_handler_that_unsubscribes() {
    let bus = bus();
    let leaving = handler(&bus, "one", "name", 0);
    let mut queued = ask(&bus, query("q-1", "name"));
    let other = handler(&bus, "two", "name", 5);
    leaving.unsubscribe(["name".to_owned()]);
    let _next = ask(&bus, query("q-2", "name"));
    assert_eq!(sent(&other), ["1: q-2"]);

    leaving.permit(5).unwrap();
    assert_eq!(sent(&leaving), ["1: q-1"]);
    respond(&leaving, 1, "a");
    assert_eq!(replies(&mut queued), (vec![Reply::Result("a")], false));
}

#[tokio::test]
async fn a_handler_that_leaves_fails_the_queries_it_holds_sent_or_waiting() {
    let bus = bus();
    let leaving = handler(&bus, "one", "name", 1);
    let (mut delivered, mut queued) = (ask(&bus, query("q-1", "name")), ask(&bus, query("q-2", "name")));
    let other = handler(&bus, "two", "name", 5);
    assert_eq!(sent(&leaving), ["1: q-1"]);
    respond(&leaving, 1, "a");
    drop(leaving);

    let so_far = vec![Reply::Result("a"), lost("one", true)];
    assert_eq!(replies(&mut delivered), (so_far, true));
    assert_eq!(replies(&mut queued), (vec![lost("one", false)], true));
    // Neither goes to another handler, and the one that left gets no further query.
    assert_eq!(sent(&other), NOTHING);
    let _asked = ["q-3", "q-4"].map(|id| ask(&bus, query(id, "name")));
    assert_eq!(sent(&other), ["1: q-3", "2: q-4"]);
}

#[tokio::test]
async fn a_handler_that_is_disconnected_receives_and_changes_nothing() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    let mut sender = ask(&bus, query("q-1", "name"));
    assert_eq!(sent(&handler), ["1: q-1"]);
    handler.disconnect();
    handler.subscribe(["name".to_owned()]).unwrap();
    handler.permit(1).unwrap();
    respond(&handler, 1, "late");
    handler.complete(1, 1, Ok("late")).unwrap();
    assert_eq!(replies(&mut sender), (vec![lost("one", true)], true));
    assert_eq!(
        replies(&mut ask(&bus, query("q-2", "name"))),
        (vec![Reply::NoHandler], true)
    );
    assert_eq!(sent(&handler), NOTHING);
}

#[tokio::test]
async fn a_sender_that_stops_waiting_has_its_query_cancelled_where_it_was_sent() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 5);
    let (open, mut completed) = (ask(&bus, query("q-1", "name")), ask(&bus, query("q-2", "name")));
    assert_eq!(sent(&handler), ["1: q-1", "2: q-2"]);
    handler.complete(2, 1, Ok("done")).unwrap();
    assert_eq!(replies(&mut completed), (vec![Reply::Completed("done")], true));
    drop((open, completed));
    // Only the one that it has not completed.
    assert_eq!(sent(&handler), ["1: cancelled"]);
    // What crosses with the message is ignored.
    respond(&handler, 1, "late");
    handler.complete(1, 1, Ok("late")).unwrap();
    assert_eq!(sent(&handler), NOTHING);
}

#[tokio::test]
async fn a_number_that_was_never_delivered_is_rejected() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    let _asked = ["q-1", "q-2"].map(|id| ask(&bus, query(id, "name")));
    assert_eq!(sent(&handler), ["1: q-1"]);
    for number in [0, 2] {
        let never = Err(Error::NeverDelivered(number));
        assert_eq!(handler.respond(number, vec![(1, "a")]), never);
        assert_eq!(handler.complete(number, 1, Ok("done")), never);
    }
}

#[tokio::test]
async fn a_handler_is_allowed_more_results_as_the_sender_takes_them() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    let mut sender = ask(&bus, query("q-1", "name"));
    assert_eq!(sent(&handler), ["1: q-1"]);
    for _ in 0..ROOM {
        respond(&handler, 1, "item");
    }
    assert_eq!(sent(&handler), NOTHING);
    assert_eq!(sender.next().await, Some(Reply::Result("item")));
    assert_eq!(sent(&handler), ["1: room for 1"]);
    // A handler that reads later receives one message for all.
    for _ in 0..3 {
        assert_eq!(sender.next().await, Some(Reply::Result("item")));
    }
    assert_eq!(sent(&handler), ["1: room for 3"]);

    // Room for a delivery that is over is of no use.
    assert_eq!(sender.next().await, Some(Reply::Result("item")));
    handler.complete(1, 1, Ok("done")).unwrap();
    assert_eq!(sender.next().await, Some(Reply::Result("item")));
    assert_eq!(sent(&handler), NOTHING);
}

#[tokio::test]
async fn a_query_ends_once_its_sender_left_too_much_unread() {
    let bus = holding(10, 1000);
    let handler = handler(&bus, "one", "name", 5);
    let mut sender = ask(&bus, query("q-1", "name"));
    assert_eq!(sent(&handler), ["1: q-1"]);
    respond(&handler, 1, "12345");
    respond(&handler, 1, "67890");
    assert_eq!(sent(&handler), NOTHING);
    respond(&handler, 1, "1");
    assert_eq!(sent(&handler), ["1: cancelled"]);
    respond(&handler, 1, "after");
    handler.complete(1, 1, Ok("done")).unwrap();
    assert_eq!(replies(&mut sender), (vec![Reply::LeftUnread], true));

    // The handler goes on with other queries.
    let mut next = ask(&bus, query("q-2", "name"));
    assert_eq!(sent(&handler), ["2: q-2"]);
    handler.respond(2, vec![(6, "a"), (6, "b"), (1, "c")]).unwrap();
    assert_eq!(replies(&mut next), (vec![Reply::LeftUnread], true));
    let mut next = ask(&bus, query("q-3", "name"));
    assert_eq!(sent(&handler), ["2: cancelled", "3: q-3"]);
    respond(&handler, 3, "1234567890");
    assert_eq!(replies(&mut next), (vec![Reply::Result("1234567890")], false));
}

#[tokio::test]
async fn what_a_sender_read_is_held_no_more_and_one_result_may_be_of_any_size() {
    let bus = holding(10, 10);
    let handler = handler(&bus, "one", "name", 5);
    let mut sender = ask(&bus, query("q-1", "name"));
    assert_eq!(sent(&handler), ["1: q-1"]);
    for _ in 0..5 {
        respond(&handler, 1, "more than ten bytes");
        assert_eq!(
            replies(&mut sender),
            (vec![Reply::Result("more than ten bytes")], false)
        );
    }
}

/// The end can be as large as a result, and a node has room for many queries.
#[tokio::test]
async fn an_unread_end_counts_like_a_result() {
    let bus = holding(10, 15);
    let handler = handler(&bus, "one", "name", 5);
    let mut senders = ["q-1", "q-2", "q-3"].map(|id| ask(&bus, query(id, "name")));
    sent(&handler);
    respond(&handler, 1, "12345");
    handler.complete(1, 6, Ok("large")).unwrap();
    assert_eq!(replies(&mut senders[0]), (vec![Reply::LeftUnread], true));

    handler.complete(2, 8, Ok("first")).unwrap();
    handler.complete(3, 8, Ok("second")).unwrap();
    assert_eq!(replies(&mut senders[1]), (vec![Reply::LeftUnread], true));
    assert_eq!(replies(&mut senders[2]), (vec![Reply::Completed("second")], true));
    // The handler completed them, so there is nothing to cancel but the first.
    assert_eq!(sent(&handler), ["1: cancelled"]);
}

#[tokio::test]
async fn above_the_total_the_query_whose_sender_took_nothing_for_the_longest_time_ends() {
    let bus = holding(100, 20);
    let handler = handler(&bus, "one", "name", 5);
    let mut senders = ["q-1", "q-2", "q-3", "q-4"].map(|id| ask(&bus, query(id, "name")));
    sent(&handler);
    respond(&handler, 1, "12345");
    respond(&handler, 1, "12345");
    respond(&handler, 2, "12345");
    respond(&handler, 3, "12345");
    // The first sender reads, so the second one is now that which has read nothing for the longest time.
    assert_eq!(senders[0].next().await, Some(Reply::Result("12345")));
    respond(&handler, 3, "12345");
    respond(&handler, 3, "1");
    assert_eq!(sent(&handler), ["2: cancelled", "1: room for 1"]);
    assert_eq!(replies(&mut senders[1]), (vec![Reply::LeftUnread], true));
    // One that has nothing unread is never chosen, however long that is.
    assert_eq!(replies(&mut senders[3]), (vec![], false));
    assert_eq!(replies(&mut senders[0]), (vec![Reply::Result("12345")], false));
    assert_eq!(replies(&mut senders[2]).0.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_query_without_a_permit_in_time_is_not_run() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    let mut sender = ask(&bus, query("q-1", "name"));
    tokio::time::sleep(ALMOST).await;
    assert_eq!(replies(&mut sender), (vec![], false));
    tokio::time::sleep(3 * MILLISECOND).await;
    handler.permit(1).unwrap();
    assert_eq!(sent(&handler), NOTHING);
    let handler = name("one");
    assert_eq!(replies(&mut sender), (vec![Reply::NoPermitInTime { handler }], true));
}

#[tokio::test(start_paused = true)]
async fn a_sender_waits_as_long_again_after_each_result() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 0);
    let mut sender = ask(&bus, query("q-1", "name"));
    // The time in the queue counts.
    tokio::time::sleep(TIMEOUT / 2).await;
    handler.permit(1).unwrap();
    assert_eq!(sent(&handler), ["1: q-1"]);
    tokio::time::sleep(ALMOST / 2).await;
    for _ in 0..3 {
        respond(&handler, 1, "a");
        assert_eq!(replies(&mut sender), (vec![Reply::Result("a")], false));
        tokio::time::sleep(ALMOST).await;
    }
    assert_eq!(sent(&handler), ["1: room for 3"]);
    tokio::time::sleep(3 * MILLISECOND).await;
    // Also if the sender doesn't ask for the next reply.
    assert_eq!(sent(&handler), ["1: cancelled"]);
    respond(&handler, 1, "late");
    let handler = name("one");
    assert_eq!(replies(&mut sender), (vec![Reply::TimeUp { handler }], true));
}

#[tokio::test(start_paused = true)]
async fn the_time_in_which_the_handler_has_no_room_does_not_count() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    let mut sender = ask(&bus, query("q-1", "name"));
    assert_eq!(sent(&handler), ["1: q-1"]);
    for _ in 0..ROOM {
        respond(&handler, 1, "a");
    }
    tokio::time::sleep(5 * TIMEOUT + TIMEOUT / 2).await;
    assert_eq!(sent(&handler), NOTHING);
    assert_eq!(sender.next().await, Some(Reply::Result("a")));
    tokio::time::sleep(ALMOST).await;
    assert_eq!(sent(&handler), ["1: room for 1"]);
    tokio::time::sleep(3 * MILLISECOND).await;
    assert_eq!(sent(&handler), ["1: cancelled"]);
    let (read, over) = replies(&mut sender);
    assert_eq!(read.len(), ROOM as usize);
    let handler = name("one");
    assert_eq!((read.last(), over), (Some(&Reply::TimeUp { handler }), true));
}

#[tokio::test(start_paused = true)]
async fn a_timeout_ends_at_the_longest_one() {
    let limits = QueryLimits {
        timeout: TIMEOUT,
        ..QueryLimits::default()
    };
    let bus = bus_with(limits, 10);
    let _handler = handler(&bus, "one", "name", 0);
    let mut sender = bus.ask("context", query("q-1", "name"), Duration::MAX).unwrap();
    tokio::time::sleep(TIMEOUT + MILLISECOND).await;
    assert!(replies(&mut sender).1);

    let limits = QueryLimits {
        timeout: Duration::MAX,
        ..limits
    };
    let bus = bus_with(limits, 10);
    let _handler = handler(&bus, "one", "name", 0);
    let mut sender = bus.ask("context", query("q-1", "name"), Duration::MAX).unwrap();
    assert!(!replies(&mut sender).1);
}

#[tokio::test]
async fn an_identifier_is_taken_until_the_query_is_over_for_its_sender() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 5);
    let mut first = ask(&bus, query("q-1", "name"));
    let taken = |bus: &Arc<Bus>| bus.ask("context", query("q-1", "name"), TIMEOUT).err();
    assert_eq!(taken(&bus), Some(Error::IdTaken));
    bus.ask("elsewhere", query("q-1", "name"), TIMEOUT).unwrap();

    assert_eq!(sent(&handler), ["1: q-1"]);
    handler.complete(1, 1, Ok("done")).unwrap();
    assert_eq!(taken(&bus), Some(Error::IdTaken), "the sender has not read the end");
    assert_eq!(replies(&mut first), (vec![Reply::Completed("done")], true));
    let second = ask(&bus, query("q-1", "name"));
    // The first one is over, so its end changes nothing for the second.
    drop(first);
    assert_eq!(taken(&bus), Some(Error::IdTaken));
    assert_eq!(sent(&handler), ["2: q-1"]);
    drop(second);
    assert_eq!(taken(&bus), None, "the handler is still working on it");
}

#[tokio::test]
async fn a_handler_with_too_many_queries_waiting_is_given_no_more() {
    let bus = bus();
    let stuck = handler(&bus, "one", "name", 0);
    let waiting: Vec<_> = (0..10_000)
        .map(|id| ask(&bus, query(&id.to_string(), "name")))
        .collect();
    let handler = name("one");
    assert_eq!(
        replies(&mut ask(&bus, query("more", "name"))),
        (vec![Reply::TooManyWaiting { handler }], true)
    );
    // Senders that give up make room.
    drop(waiting);
    assert_eq!(replies(&mut ask(&bus, query("more", "name"))), (vec![], false));
    drop(stuck);
}

#[tokio::test]
async fn a_handler_has_at_most_ten_thousand_open_deliveries() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 10_000);
    let mut asked: Vec<_> = (0..10_000)
        .map(|id| ask(&bus, query(&id.to_string(), "name")))
        .collect();
    assert_eq!(sent(&handler).len(), 10_000);
    handler.permit(10).unwrap();
    asked.push(ask(&bus, query("more", "name")));
    assert_eq!(sent(&handler), NOTHING);
    while poll(pin!(handler.ready())).is_ready() {}
    let mut waits = pin!(handler.ready());
    assert!(poll(waits.as_mut()).is_pending());
    handler.complete(7, 1, Ok("done")).unwrap();
    assert!(poll(waits).is_ready(), "the handler is not woken");
    assert_eq!(sent(&handler), ["10001: more"]);
    // One that is cancelled counts no more as well.
    asked.push(ask(&bus, query("last", "name")));
    assert_eq!(sent(&handler), NOTHING);
    drop(asked.swap_remove(0));
    assert_eq!(sent(&handler), ["1: cancelled", "10002: last"]);
}

#[tokio::test]
async fn permits_and_subscriptions_have_limits() {
    let limits = QueryLimits {
        subscriptions: 2,
        ..QueryLimits::default()
    };
    let bus = bus_with(limits, 10);
    let handler = bus.connect("context", "one");
    handler.permit(10_000).unwrap();
    assert_eq!(handler.permit(1), Err(Error::TooManyPermits));
    assert_eq!(handler.permit(u32::MAX), Err(Error::TooManyPermits));

    let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect::<Vec<_>>();
    handler.subscribe(names(&["a", "b", "b"])).unwrap();
    assert_eq!(
        handler.subscribe(names(&["a", "c"])),
        Err(Error::TooManySubscriptions(2))
    );
    handler.subscribe(names(&["a"])).unwrap();
    handler.unsubscribe(names(&["a"]));
    handler.subscribe(names(&["c"])).unwrap();
}

#[tokio::test]
async fn commands_and_queries_share_the_bytes_that_can_be_queued() {
    let limits = Limits {
        queued_bytes: 10,
        ..Limits::default()
    };
    let commands = Arc::new(Commands::<(), ()>::new(limits));
    let bus = Arc::new(Bus::new(QueryLimits::default(), commands.queued_bytes()));
    let of_commands = commands.connect("context", "one");
    of_commands.subscribe([("name".to_owned(), 0)]).unwrap();
    let command = Command {
        id: "c-1".to_owned(),
        name: "name".to_owned(),
        routing_key: None,
        priority: 0,
        size: 6,
        body: (),
    };
    let mut queued = Box::pin(commands.dispatch("context", command, TIMEOUT));
    assert!(poll(queued.as_mut()).is_pending());

    let one = handler(&bus, "one", "name", 0);
    let sized = |id: &str, size| Query {
        size,
        ..query(id, "name")
    };
    let _fits = ask(&bus, sized("q-1", 4));
    let handler = name("one");
    let too_many = (vec![Reply::TooManyWaiting { handler }], true);
    assert_eq!(replies(&mut ask(&bus, sized("q-2", 1))), too_many);
    drop(queued);
    let given_up = ask(&bus, sized("q-3", 6));
    assert_eq!(replies(&mut ask(&bus, sized("q-2", 1))), too_many);
    drop(given_up);
    // One that is delivered is not queued any more.
    one.permit(1).unwrap();
    assert_eq!(sent(&one), ["1: q-1"]);
    let _all = ask(&bus, sized("q-4", 10));
    // A handler that waits for a query gets it at once.
    let waits = self::handler(&bus, "two", "other", 1);
    assert_eq!(sent(&waits), NOTHING);
    let _waiting = waits.ready();
    let _large = ask(
        &bus,
        Query {
            size: 1000,
            ..query("q-5", "other")
        },
    );
    assert_eq!(sent(&waits), ["1: q-5"]);
}

#[tokio::test]
async fn a_bus_that_stops_delivers_nothing_more_and_passes_on_what_handlers_still_send() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    let (mut delivered, mut queued) = (ask(&bus, query("q-1", "name")), ask(&bus, query("q-2", "name")));
    assert_eq!(sent(&handler), ["1: q-1"]);
    bus.stop();
    handler.permit(5).unwrap();
    assert_eq!(sent(&handler), NOTHING);
    let stopping = (vec![Reply::Stopping], true);
    assert_eq!(replies(&mut queued), stopping);
    assert_eq!(replies(&mut ask(&bus, query("q-3", "name"))), stopping);

    let mut settled = Box::pin(handler.settled());
    assert!(poll(settled.as_mut()).is_pending());
    respond(&handler, 1, "a");
    assert_eq!(delivered.next().await, Some(Reply::Result("a")));
    assert_eq!(sent(&handler), ["1: room for 1"]);
    handler.complete(1, 1, Ok("done")).unwrap();
    assert_eq!(replies(&mut delivered), (vec![Reply::Completed("done")], true));
    settled.await;
}

/// A stream without room for more doesn't wait, whatever it sent last.
#[tokio::test]
async fn a_query_counts_as_queued_while_the_stream_of_its_handler_does_not_wait() {
    let bus = bus_with(QueryLimits::default(), 2);
    let handler = handler(&bus, "one", "name", 5);
    let too_many = |id| {
        let handler = name("one");
        replies(&mut ask(
            &bus,
            Query {
                size: 3,
                ..query(id, "name")
            },
        )) == (vec![Reply::TooManyWaiting { handler }], true)
    };
    let left = ask(&bus, query("q-1", "name"));
    assert_eq!(sent(&handler), ["1: q-1"]);
    drop(left);
    assert!(matches!(
        handler.try_next(),
        Some(QueryDelivery::Cancelled { number: 1 })
    ));
    assert!(too_many("after a cancelled one"));

    assert!(handler.try_next().is_none());
    drop(handler.ready());
    assert!(too_many("after the stream did something else"));

    assert!(handler.try_next().is_none());
    let _waits = handler.ready();
    let _delivered = ask(
        &bus,
        Query {
            size: 3,
            ..query("q-2", "name")
        },
    );
    assert_eq!(sent(&handler), ["2: q-2"]);
}

#[tokio::test]
async fn a_live_query_has_the_current_results_and_then_the_updates_of_every_handler() {
    let bus = bus();
    let [one, two] = ["one", "two"].map(|client| handler(&bus, client, "name", 5));
    let mut sender = watch(&bus, "q-1");
    // It is announced to all before one is asked, and uses no permit.
    assert_eq!(sent(&one), ["live 1: q-1", "1: q-1"]);
    assert_eq!(sent(&two), ["live 1: q-1"]);

    // An update waits until the current results are complete.
    update(&two, 1, "early");
    respond(&one, 1, "a");
    assert_eq!(replies(&mut sender), (vec![Reply::Result("a")], false));
    respond(&one, 1, "b");
    one.complete(1, 1, Ok("done")).unwrap();
    let all = vec![Reply::Result("b"), Reply::Current, Reply::Update("early")];
    assert_eq!(replies(&mut sender), (all, false));
    update(&one, 1, "first");
    update(&two, 1, "second");
    let all = vec![Reply::Update("first"), Reply::Update("second")];
    assert_eq!(replies(&mut sender), (all, false));
    assert_eq!(sent(&one), NOTHING);

    drop(sender);
    for handler in [&one, &two] {
        assert_eq!(sent(handler), ["live 1: over"]);
        update(handler, 1, "late");
        handler.complete_updates(1, 1, "late").unwrap();
        assert_eq!(sent(handler), NOTHING);
    }
}

#[tokio::test(start_paused = true)]
async fn the_sides_of_a_live_query_are_woken_by_each_other_and_it_has_no_timeout_once_it_is_current() {
    let bus = bus();
    let [one, two] = ["one", "two"].map(|client| handler(&bus, client, "name", 5));
    let handled = async {
        assert!(matches!(
            two.next().await,
            QueryDelivery::LiveQueryStarted { number: 1, .. }
        ));
        assert!(matches!(
            one.next().await,
            QueryDelivery::LiveQueryStarted { number: 1, .. }
        ));
        assert!(matches!(one.next().await, QueryDelivery::Query { number: 1, .. }));
        tokio::time::sleep(ALMOST).await;
        one.complete(1, 1, Ok("done")).unwrap();
        tokio::time::sleep(100 * TIMEOUT).await;
        update(&two, 1, "a");
        tokio::time::sleep(MILLISECOND).await;
        one.complete_updates(1, 1, "no more").unwrap();
        assert_eq!(two.next().await, QueryDelivery::LiveQueryEnded { number: 1 });
    };
    let watched = async {
        tokio::time::sleep(MILLISECOND).await;
        let mut sender = watch(&bus, "q-1");
        assert_eq!(sender.next().await, Some(Reply::Current));
        assert_eq!(sender.next().await, Some(Reply::Update("a")));
        assert_eq!(sender.next().await, Some(Reply::Completed("no more")));
        assert_eq!(sender.next().await, None);
    };
    tokio::join!(handled, watched);
}

#[tokio::test]
async fn each_message_of_a_live_query_wakes_the_side_that_waits_for_it() {
    /// Checks that `waits` completes because of `cause`, and not before.
    fn woken<F: Future>(waits: F, cause: impl FnOnce()) -> F::Output {
        let mut waits = pin!(waits);
        assert!(poll(waits.as_mut()).is_pending());
        cause();
        match poll(waits) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("not woken"),
        }
    }

    let bus = bus();
    // Without a permit, a handler is woken by live queries only.
    let (one, two) = (handler(&bus, "one", "name", 5), handler(&bus, "two", "name", 0));
    let mut sender = None;
    let started = woken(two.next(), || sender = Some(watch(&bus, "q-1")));
    assert!(matches!(started, QueryDelivery::LiveQueryStarted { number: 1, .. }));
    let mut sender = sender.unwrap();
    sent(&one);
    let current = woken(sender.next(), || one.complete(1, 1, Ok("done")).unwrap());
    assert_eq!(current, Some(Reply::Current));
    let updated = woken(sender.next(), || update(&two, 1, "a"));
    assert_eq!(updated, Some(Reply::Update("a")));
    let ended = woken(two.next(), || one.complete_updates(1, 1, "no more").unwrap());
    assert_eq!(ended, QueryDelivery::LiveQueryEnded { number: 1 });
    assert_eq!(replies(&mut sender), (vec![Reply::Completed("no more")], true));
}

#[tokio::test]
async fn a_handler_that_subscribes_later_receives_the_open_live_queries_of_the_name_once() {
    let bus = bus();
    let first = handler(&bus, "one", "name", 0);
    let mut senders = ["q-1", "q-2", "q-3", "q-4"].map(|id| watch(&bus, id)).into_iter();
    let mut kept = senders.next().unwrap();
    drop(senders.next());
    // One that is over before the handler receives it is not worth a message.
    assert_eq!(sent(&first), ["live 1: q-1", "live 2: q-3", "live 3: q-4"]);
    let later = handler(&bus, "two", "name", 0);
    assert_eq!(sent(&later), ["live 1: q-1", "live 2: q-3", "live 3: q-4"]);
    update(&later, 1, "a");

    // One that unsubscribes keeps what it has, and doesn't receive it again.
    later.unsubscribe(["name".to_owned()]);
    let _not_for_it = watch(&bus, "q-5");
    update(&later, 1, "b");
    later.subscribe(["name".to_owned()]).unwrap();
    assert_eq!(sent(&later), ["live 4: q-5"]);
    assert_eq!(sent(&first), ["live 4: q-5"]);

    // Other names and contexts have live queries of their own.
    let other = handler(&bus, "three", "other", 0);
    let elsewhere = bus.connect("elsewhere", "four");
    elsewhere.subscribe(["name".to_owned()]).unwrap();
    assert_eq!(sent(&other), NOTHING);
    assert_eq!(sent(&elsewhere), NOTHING);

    first.permit(1).unwrap();
    assert_eq!(sent(&first), ["1: q-1"]);
    first.complete(1, 1, Ok("done")).unwrap();
    let all = vec![Reply::Current, Reply::Update("a"), Reply::Update("b")];
    assert_eq!(replies(&mut kept), (all, false));
    // It stays open without a handler, and the next one receives it.
    drop((first, later));
    assert_eq!(replies(&mut kept), (vec![], false));
    let next = handler(&bus, "five", "name", 0);
    assert_eq!(sent(&next), ["live 1: q-1"]);
    update(&next, 1, "c");
    assert_eq!(replies(&mut kept), (vec![Reply::Update("c")], false));
}

#[tokio::test]
async fn one_handler_completes_the_updates_for_all_also_before_the_results_are_complete() {
    let bus = bus();
    let [one, two] = ["one", "two"].map(|client| handler(&bus, client, "name", 5));
    let mut sender = watch(&bus, "q-1");
    sent(&one);
    sent(&two);
    update(&two, 1, "a");
    two.complete_updates(1, 1, "no more").unwrap();
    update(&two, 1, "late");
    assert_eq!(sent(&one), ["live 1: over"]);
    assert_eq!(sent(&two), NOTHING);
    update(&one, 1, "late");
    respond(&one, 1, "now");
    assert_eq!(replies(&mut sender), (vec![Reply::Result("now")], false));
    one.complete(1, 1, Ok("done")).unwrap();
    let all = vec![Reply::Current, Reply::Update("a"), Reply::Completed("no more")];
    assert_eq!(replies(&mut sender), (all, true));

    // A handler that comes now doesn't receive it.
    let later = handler(&bus, "three", "name", 5);
    assert_eq!(sent(&later), NOTHING);
}

#[tokio::test(start_paused = true)]
async fn a_live_query_ends_as_the_query_for_its_results_does() {
    let bus = bus();
    assert_eq!(replies(&mut watch(&bus, "q-0")), (vec![Reply::NoHandler], true));

    let one = handler(&bus, "one", "name", 1);
    let other = handler(&bus, "two", "other", 1);
    let mut refused = watch(&bus, "q-1");
    assert_eq!(sent(&one), ["live 1: q-1", "1: q-1"]);
    respond(&one, 1, "a");
    update(&one, 1, "of no use");
    one.complete(1, 1, Err("refused")).unwrap();
    assert_eq!(
        replies(&mut refused),
        (vec![Reply::Result("a"), Reply::Completed("refused")], true)
    );
    assert_eq!(sent(&one), ["live 1: over"]);

    // Without a permit, and without an end.
    let mut queued = watch(&bus, "q-2");
    tokio::time::sleep(TIMEOUT + MILLISECOND).await;
    assert_eq!(
        replies(&mut queued),
        (vec![Reply::NoPermitInTime { handler: name("one") }], true)
    );
    assert_eq!(sent(&one), NOTHING);
    one.permit(2).unwrap();
    let mut silent = watch(&bus, "q-3");
    assert_eq!(sent(&one), ["live 2: q-3", "2: q-3"]);
    tokio::time::sleep(TIMEOUT + MILLISECOND).await;
    assert_eq!(
        replies(&mut silent),
        (vec![Reply::TimeUp { handler: name("one") }], true)
    );
    assert_eq!(sent(&one), ["2: cancelled", "live 2: over"]);

    let mut left = watch(&bus, "q-4");
    assert_eq!(sent(&one), ["live 3: q-4", "3: q-4"]);
    let stays = handler(&bus, "three", "name", 1);
    assert_eq!(sent(&stays), ["live 1: q-4"]);
    drop(one);
    assert_eq!(replies(&mut left), (vec![lost("one", true)], true));
    assert_eq!(sent(&stays), ["live 1: over"]);
    assert_eq!(sent(&other), NOTHING);
}

#[tokio::test]
async fn a_live_query_ends_once_its_sender_left_too_much_unread() {
    let bus = holding(10, 1000);
    let handler = handler(&bus, "one", "name", 5);
    let mut sender = watch(&bus, "q-1");
    sent(&handler);
    // Updates that wait for the current results count with these.
    update(&handler, 1, "12345");
    respond(&handler, 1, "67890");
    update(&handler, 1, "1");
    assert_eq!(sent(&handler), ["1: cancelled", "live 1: over"]);
    assert_eq!(replies(&mut sender), (vec![Reply::LeftUnread], true));

    let mut sender = watch(&bus, "q-2");
    sent(&handler);
    handler.complete(2, 100, Ok("done")).unwrap();
    for _ in 0..5 {
        update(&handler, 2, "more than ten bytes");
        let (seen, _) = replies(&mut sender);
        assert_eq!(seen.last(), Some(&Reply::Update("more than ten bytes")));
    }
    update(&handler, 2, "12345");
    update(&handler, 2, "678901");
    update(&handler, 2, "late");
    assert_eq!(replies(&mut sender), (vec![Reply::LeftUnread], true));
    assert_eq!(sent(&handler), ["live 2: over"]);

    // Without its results, it isn't said to be current.
    let mut sender = watch(&bus, "q-3");
    sent(&handler);
    respond(&handler, 3, "12345");
    handler.complete(3, 1, Ok("done")).unwrap();
    update(&handler, 3, "678901");
    assert_eq!(replies(&mut sender), (vec![Reply::LeftUnread], true));

    // Above the total, a live query can be the one that ends.
    let bus = holding(100, 10);
    let handler = self::handler(&bus, "one", "name", 5);
    let mut senders = ["q-1", "q-2"].map(|id| watch(&bus, id));
    sent(&handler);
    update(&handler, 1, "12345");
    update(&handler, 2, "123456");
    assert_eq!(replies(&mut senders[0]), (vec![Reply::LeftUnread], true));
    assert_eq!(replies(&mut senders[1]), (vec![], false));
}

#[tokio::test]
async fn a_live_query_shares_identifiers_and_queued_bytes_until_it_ends() {
    // A live query counts 100 bytes more for each of its handlers.
    let bus = bus_with(QueryLimits::default(), 200);
    let handler = handler(&bus, "one", "name", 10);
    let sized = |id: &str, size| Query {
        size,
        ..query(id, "name")
    };
    let open = |id, size| bus.watch("context", sized(id, size), TIMEOUT);
    let mut live = open("q-1", 60).unwrap();
    assert!(matches!(open("q-1", 1), Err(Error::IdTaken)));
    assert!(matches!(
        bus.ask("context", sized("q-1", 1), TIMEOUT),
        Err(Error::IdTaken)
    ));

    // The node keeps the query for handlers that come later, so it counts after the delivery as well.
    assert_eq!(sent(&handler), ["live 1: q-1", "1: q-1"]);
    handler.complete(1, 1, Ok("done")).unwrap();
    assert_eq!(replies(&mut live), (vec![Reply::Current], false));
    assert_eq!(sent(&handler), NOTHING);
    // That also holds for a handler that waits for one.
    let _waits = handler.ready();
    let too_many = (vec![Reply::TooManyWaiting { handler: name("one") }], true);
    assert_eq!(replies(&mut open("q-2", 41).unwrap()), too_many);
    assert_eq!(sent(&handler), NOTHING);

    handler.complete_updates(1, 1, "no more").unwrap();
    assert!(
        matches!(open("q-1", 1), Err(Error::IdTaken)),
        "its sender has not read the end"
    );
    assert_eq!(replies(&mut live), (vec![Reply::Completed("no more")], true));
    // The updates can end before the query for the results, which the node then still keeps.
    let mut early = open("q-1", 200).unwrap();
    assert!(matches!(
        handler.try_next(),
        Some(QueryDelivery::LiveQueryStarted { number: 2, .. })
    ));
    handler.complete_updates(2, 1, "no more").unwrap();
    assert_eq!(replies(&mut open("q-2", 1).unwrap()), too_many);
    assert_eq!(sent(&handler), ["2: q-1"]);
    handler.complete(2, 1, Ok("done")).unwrap();
    assert!(!replies(&mut open("q-2", 200).unwrap()).1);
    assert!(replies(&mut early).1);
}

/// The bus keeps something for each pair of them, and both can be many.
#[tokio::test]
async fn each_handler_of_a_live_query_counts_as_queued_while_it_has_the_live_query() {
    let bus = bus_with(QueryLimits::default(), 1_000);
    let mut handlers: Vec<_> = ["one", "two", "three", "four"]
        .map(|client| handler(&bus, client, "name", 0))
        .into();
    let refused = |id| matches!(replies(&mut watch(&bus, id)), (seen, true) if matches!(seen[..], [Reply::TooManyWaiting { .. }]));
    let mut senders: Vec<_> = ["q-1", "q-2"].map(|id| watch(&bus, id)).into();
    // A handler that subscribes is never refused.
    handlers.push(handler(&bus, "five", "name", 0));
    assert!(refused("q-3"));
    for handler in &handlers[..3] {
        assert_eq!(sent(handler), ["live 1: q-1", "live 2: q-2"]);
    }

    // One received them, and one did not.
    handlers.remove(4);
    handlers.remove(0);
    senders.push(watch(&bus, "q-3"));
    assert!(!replies(&mut senders[2]).1);
    // It is over for the one that completes the updates and for the others.
    handlers[0].complete_updates(1, 1, "no more").unwrap();
    drop((handlers, senders));

    let _handler = handler(&bus, "six", "name", 0);
    let large = |id, size| Query {
        size,
        ..query(id, "name")
    };
    let mut all = ask(&bus, large("all", 1_000));
    assert_eq!(replies(&mut all), (vec![], false), "nothing is counted any more");
    assert!(replies(&mut ask(&bus, large("more", 1))).1);
}

#[tokio::test]
async fn a_live_query_that_was_never_received_is_rejected() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 1);
    let _senders = ["q-1", "q-2"].map(|id| watch(&bus, id));
    assert!(handler.try_next().is_some());
    for number in [0, 2] {
        let never = Err(Error::NeverStarted(number));
        assert_eq!(handler.update(number, 1, "a"), never);
        assert_eq!(handler.complete_updates(number, 1, "done"), never);
    }
}

#[tokio::test]
async fn a_bus_that_stops_ends_live_queries_before_they_are_current_and_the_others_when_it_closes() {
    let bus = bus();
    let handler = handler(&bus, "one", "name", 2);
    let [mut current, mut delivered, mut queued] = ["q-1", "q-2", "q-3"].map(|id| watch(&bus, id));
    assert_eq!(sent(&handler).len(), 5);
    handler.complete(1, 1, Ok("done")).unwrap();
    let behind = self::handler(&bus, "two", "name", 1);
    bus.stop();
    assert_eq!(sent(&behind), NOTHING);
    let stopping = (vec![Reply::Stopping], true);
    assert_eq!(replies(&mut delivered), stopping);
    assert_eq!(replies(&mut queued), stopping);
    assert_eq!(replies(&mut watch(&bus, "q-4")), stopping);
    assert_eq!(sent(&handler), ["2: cancelled", "live 3: over", "live 2: over"]);
    // It holds no delivery, so nothing keeps the node.
    handler.settled().await;

    update(&handler, 1, "a");
    assert_eq!(replies(&mut current), (vec![Reply::Current, Reply::Update("a")], false));
    let later = self::handler(&bus, "three", "name", 1);
    assert_eq!(sent(&later), NOTHING);
    bus.close();
    assert_eq!(replies(&mut current), stopping);
    assert_eq!(sent(&handler), ["live 1: over"]);
}

/// A handler that doesn't read delays nobody, and is told of nothing that is over by then.
#[tokio::test]
async fn live_queries_go_on_while_one_handler_does_not_read() {
    let bus = bus();
    let (reads, silent) = (handler(&bus, "one", "name", 9), handler(&bus, "two", "name", 0));
    for turn in 0..3 {
        // Every second query is for the one that doesn't read.
        let mut sender = watch(&bus, "q-1");
        let given = sent(&reads);
        if let [_, delivery] = &*given {
            let number = delivery.split(':').next().unwrap().parse().unwrap();
            reads.complete(number, 1, Ok("done")).unwrap();
            assert_eq!(replies(&mut sender), (vec![Reply::Current], false), "{turn}");
        }
        drop(sender);
        assert_eq!(sent(&reads).len(), 1);
    }
    assert_eq!(sent(&silent), NOTHING);
}
