//! The store's contract, held against every engine.
//!
//! Each test is written once, against the database it is given, and run on each engine by
//! [`on_every_engine!`]: on Turso in memory, and on PostgreSQL in a container of its own,
//! which needs Docker. One engine's half runs alone with a filter, `turso::` or
//! `postgres::`. What only one engine does is tested at the end, under that engine's name.

use std::net::Ipv6Addr;
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use lamport_persistence::{
    Accepted, AcceptedCommand, AcceptedCount, AcceptedState, Assignment, Change, Changes, CommandLookup, CommandRecord,
    Criterion, Database, Durability, Error, EventCacheUsage, EventPage, Following, HandlerElsewhere, HandlerKind,
    HandlerRecord, HeldCommand, NewDcbEvent, NewInstruction, NodeLoad, OpenCommand, Outcome, PlatformClient,
    ProcessorReport, ReadTo, Reclaimed, SelectionChange, Store, Stored, StreamDefinition, Tag,
};
use sqlx::{Connection as _, Executor as _};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner as _;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt as _};

/// The database a test runs against, on one engine, and nobody else's.
struct Subject {
    database: Database,
    /// The container PostgreSQL runs in, which is removed when the test ends.
    _container: Option<ContainerAsync<Postgres>>,
}

impl Subject {
    /// A Turso database in memory.
    fn turso() -> Self {
        Self {
            database: Database::Embedded { path: None },
            _container: None,
        }
    }

    /// A PostgreSQL database in a container of its own.
    async fn postgres() -> Self {
        let container = Postgres::default()
            .with_tag("18.7")
            .start()
            .await
            .expect("PostgreSQL starts");
        Self {
            database: Database::Postgres {
                url: format!(
                    "postgres://postgres:postgres@{}/postgres",
                    mapped_address(&container).await
                ),
                replica_url: None,
                connections: None,
                event_cache: None,
            },
            _container: Some(container),
        }
    }

    /// Opens a store on the database.
    ///
    /// An in-memory database is the store's own, so a Turso subject is opened once per test.
    async fn open(&self) -> Store {
        Store::open(&self.database).await.expect("the store opens")
    }

    /// Opens a store on the database and creates the context `c` in it.
    async fn store(&self) -> Store {
        let store = self.open().await;
        assert!(store.create_context("c").await.unwrap());
        store
    }
}

/// Returns the address PostgreSQL's port is reached at from here.
///
/// The container runtime occasionally reports a started container before its port mapping
/// is visible, so the lookup is retried briefly.
async fn mapped_address(container: &ContainerAsync<Postgres>) -> String {
    for attempt in 0..50 {
        if let Ok(mapped) = container.get_host_port_ipv6(5432).await {
            let connecting = tokio::net::TcpStream::connect((Ipv6Addr::LOCALHOST, mapped));
            if matches!(
                tokio::time::timeout(Duration::from_secs(1), connecting).await,
                Ok(Ok(_))
            ) {
                return format!("[::1]:{mapped}");
            }
        }
        if attempt >= 20
            && let Ok(mapped) = container.get_host_port_ipv4(5432).await
        {
            return format!("127.0.0.1:{mapped}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the port of PostgreSQL is not mapped");
}

/// Runs each of the named tests on every engine, as `turso::<test>` and `postgres::<test>`.
macro_rules! on_every_engine {
    ($($test:ident),* $(,)?) => {
        mod turso {
            $(
                #[tokio::test]
                async fn $test() {
                    super::$test(super::Subject::turso()).await;
                }
            )*
        }

        mod postgres {
            $(
                #[tokio::test]
                async fn $test() {
                    super::$test(super::Subject::postgres().await).await;
                }
            )*
        }
    };
}

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

fn event(name: &str, tags: &[Tag]) -> NewDcbEvent {
    NewDcbEvent {
        timestamp: 1000,
        name: name.to_owned(),
        tags: tags.to_vec(),
        body: name.as_bytes().to_vec(),
    }
}

fn by_tag(tag: Tag) -> Vec<Criterion> {
    vec![Criterion {
        names: Vec::new(),
        tags: vec![tag],
    }]
}

async fn next_change(changes: &mut Changes) -> Change {
    tokio::time::timeout(Duration::from_secs(5), changes.next())
        .await
        .expect("a change is announced")
}

async fn contexts_are_created_once_and_deleted_with_what_they_hold(subject: Subject) {
    let store = subject.store().await;
    assert!(!store.create_context("c").await.unwrap());
    assert!(store.create_context_in("d", "group").await.unwrap());
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &[tag("k", "v")])])
        .await
        .unwrap();
    store.add_dcb_snapshot("c", None, b"key", 0, false, b"s").await.unwrap();

    let summaries = store.context_summaries().await.unwrap();
    let summary: Vec<_> = summaries
        .iter()
        .map(|summary| {
            (
                summary.name.as_str(),
                summary.group.as_str(),
                summary.events,
                summary.snapshots,
            )
        })
        .collect();
    assert_eq!(summary, [("c", "c", 1, 1), ("d", "group", 0, 0)]);

    assert!(store.delete_context("c").await.unwrap());
    assert!(!store.delete_context("c").await.unwrap());
    assert!(store.create_context("c").await.unwrap());
    assert_eq!(store.next_position("c").await.unwrap(), 0);
    assert_eq!(
        store.read_dcb_events("c", 0, 10, &[], 10).await.unwrap().events.len(),
        0
    );
    assert!(store.last_dcb_snapshot("c", b"key").await.unwrap().is_none());
    // Nothing is left of the old context's tags to find the new context's events by.
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &[])])
        .await
        .unwrap();
    let by_old_tag = store.read_dcb_events("c", 0, 10, &by_tag(tag("k", "v")), 10).await;
    assert_eq!(by_old_tag.unwrap().events.len(), 0);
    assert_eq!(store.contexts().await.unwrap(), ["c", "d"]);
    assert!(matches!(store.next_position("e").await, Err(Error::UnknownContext(_))));
}

/// Reclaims until nothing is left, and returns the steps it took.
async fn reclaim_all(store: &Store, rows: i64) -> Vec<Reclaimed> {
    let mut steps = Vec::new();
    loop {
        let step = store.reclaim(rows).await.unwrap();
        if step == Reclaimed::Nothing {
            return steps;
        }
        steps.push(step);
        assert!(steps.len() < 1000, "reclaiming does not end");
    }
}

async fn a_deleted_context_is_gone_at_once_and_what_it_stored_is_reclaimed_after(subject: Subject) {
    let store = subject.store().await;
    let events = (0..7).map(|index| event("a", &[tag("k", "v"), tag("n", &index.to_string())]));
    store
        .append_dcb_events("c", None, Some("receipt"), None, events.collect())
        .await
        .unwrap();
    store.add_dcb_snapshot("c", None, b"key", 0, false, b"s").await.unwrap();
    assert!(store.record_command("c", "command", "book", b"answer").await.unwrap());
    store
        .create_stream(
            "c",
            &StreamDefinition {
                stream_id: "s".to_owned(),
                name: "s".to_owned(),
                segments: 1,
                policy: "SequentialPolicy".to_owned(),
                policy_parameters: Vec::new(),
                filter: String::new(),
                selection: None,
            },
            0,
        )
        .await
        .unwrap();

    assert!(store.delete_context("c").await.unwrap());
    // Gone at once: unknown, and its name free for a context that starts empty.
    assert!(matches!(store.next_position("c").await, Err(Error::UnknownContext(_))));
    assert_eq!(store.contexts().await.unwrap(), Vec::<String>::new());
    assert!(store.create_context("c").await.unwrap());
    assert_eq!(store.next_position("c").await.unwrap(), 0);
    assert_eq!(store.streams("c").await.unwrap().len(), 0);
    assert!(store.last_dcb_snapshot("c", b"key").await.unwrap().is_none());
    assert_eq!(store.command("c", "command").await.unwrap().record, None);
    assert_eq!(
        store
            .read_dcb_events("c", 0, 10, &by_tag(tag("k", "v")), 10)
            .await
            .unwrap()
            .events
            .len(),
        0
    );
    store
        .append_dcb_events("c", None, None, None, vec![event("b", &[tag("k", "v")])])
        .await
        .unwrap();

    // Reclaiming what the old context stored leaves the new one as it is.
    reclaim_all(&store, 3).await;
    assert_eq!(store.next_position("c").await.unwrap(), 1);
    let read = store
        .read_dcb_events_tagged("c", 0, 10, &by_tag(tag("k", "v")), 10)
        .await
        .unwrap()
        .events;
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].tags, Some(vec![tag("k", "v")]));
    assert_eq!(store.reclaim(3).await.unwrap(), Reclaimed::Nothing);
}

async fn appends_get_gap_free_positions_and_keep_their_conditions(subject: Subject) {
    let store = subject.store().await;
    let first = store
        .append_dcb_events(
            "c",
            None,
            None,
            None,
            vec![event("a", &[tag("k", "1")]), event("b", &[])],
        )
        .await
        .unwrap();
    assert_eq!((first.first_sequence, first.head), (0, 2));

    // An event tagged k=1 exists at 0, so a condition from 0 on fails and one from 1 on holds.
    let refused = store
        .append_dcb_events("c", None, None, Some((0, by_tag(tag("k", "1")))), vec![event("c", &[])])
        .await;
    assert!(matches!(refused, Err(Error::ConditionNotMet)));
    let accepted = store
        .append_dcb_events("c", None, None, Some((1, by_tag(tag("k", "1")))), vec![event("c", &[])])
        .await
        .unwrap();
    assert_eq!(accepted.first_sequence, 2);
    let ahead = store
        .append_dcb_events("c", None, None, Some((9, by_tag(tag("k", "1")))), vec![event("d", &[])])
        .await;
    assert!(matches!(ahead, Err(Error::MarkerAhead { marker: 9, head: 3 })));
    assert!(matches!(
        store
            .append_dcb_events("x", None, None, None, vec![event("a", &[])])
            .await,
        Err(Error::UnknownContext(_))
    ));
    assert_eq!(store.next_position("c").await.unwrap(), 3);
}

async fn concurrent_appends_to_one_context_never_share_a_position(subject: Subject) {
    let store = subject.store().await;
    let appends = (0..32).map(|index| {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .append_dcb_events("c", None, None, None, vec![event(&format!("e{index}"), &[]); 3])
                .await
                .unwrap()
        })
    });
    let mut firsts = Vec::new();
    for append in appends {
        firsts.push(append.await.unwrap().first_sequence);
    }
    firsts.sort_unstable();
    assert_eq!(firsts, (0..32).map(|index| index * 3).collect::<Vec<_>>());
    assert_eq!(store.next_position("c").await.unwrap(), 96);
}

/// Concurrent appends that each require their tag to be unused: whichever transactions they
/// share or run in side by side, exactly one per tag is accepted, and positions stay
/// gap-free.
async fn concurrent_conditional_appends_accept_exactly_one_per_tag(subject: Subject) {
    let store = subject.store().await;
    let rounds = 6;
    for round in 0..rounds {
        let head = store.next_position("c").await.unwrap();
        let appends = (0..48).map(|index| {
            let store = store.clone();
            // Four tags, twelve appends each.
            let entity = tag("entity", &format!("{round}-{}", index % 4));
            tokio::spawn(async move {
                store
                    .append_dcb_events(
                        "c",
                        None,
                        None,
                        Some((head, by_tag(entity.clone()))),
                        vec![event(&format!("e{index}"), &[entity])],
                    )
                    .await
            })
        });
        let mut accepted = Vec::new();
        for append in appends {
            match append.await.unwrap() {
                Ok(appended) => accepted.push(appended.first_sequence),
                Err(Error::ConditionNotMet) => {}
                Err(other) => panic!("unexpected {other}"),
            }
        }
        accepted.sort_unstable();
        assert_eq!(accepted, (head..head + 4).collect::<Vec<_>>(), "round {round}");
        for index in 0..4 {
            let entity = tag("entity", &format!("{round}-{index}"));
            let found = store
                .read_dcb_events("c", 0, i64::MAX, &by_tag(entity), 100)
                .await
                .unwrap()
                .events;
            assert_eq!(found.len(), 1, "round {round}, tag {index}");
        }
    }
    assert_eq!(store.next_position("c").await.unwrap(), 4 * rounds);
}

async fn an_append_made_again_under_its_receipt_is_answered_as_the_first_time(subject: Subject) {
    let store = subject.store().await;
    let first = store
        .append_dcb_events("c", None, Some("id"), None, vec![event("a", &[]), event("b", &[])])
        .await
        .unwrap();
    let again = store
        .append_dcb_events("c", None, Some("id"), None, vec![event("a", &[]), event("b", &[])])
        .await
        .unwrap();
    assert_eq!(first, again);
    assert_eq!(store.next_position("c").await.unwrap(), 2);
    assert_eq!(store.prune_append_receipts(Duration::ZERO).await.unwrap(), 1);
}

/// An append sent again finds the events it stored the first time in its own way. It is
/// answered all the same, whatever its condition asks for and whatever waits with it.
async fn an_append_made_again_is_answered_although_its_own_events_break_its_condition(subject: Subject) {
    let store = subject.store().await;
    let seat = [tag("show", "1"), tag("seat", "7")];
    let conditions = [
        ("one tag", by_tag(tag("seat", "7"))),
        (
            "two tags",
            vec![Criterion {
                names: Vec::new(),
                tags: seat.to_vec(),
            }],
        ),
        (
            "a name",
            vec![Criterion {
                names: vec!["booked".to_owned()],
                tags: Vec::new(),
            }],
        ),
    ];
    for (id, criteria) in conditions {
        let from = store.next_position("c").await.unwrap();
        let book = || {
            let condition = Some((from, criteria.clone()));
            store.append_dcb_events("c", None, Some(id), condition, vec![event("booked", &seat)])
        };
        let first = book().await.unwrap();
        assert_eq!(book().await.unwrap(), first, "{id}");
        let (again, other) = tokio::join!(
            book(),
            store.append_dcb_events("c", None, None, None, vec![event("other", &[])])
        );
        assert_eq!(again.unwrap(), first, "{id}");
        other.unwrap();
        // Under another identifier it is another append, and refused.
        let condition = Some((from, criteria.clone()));
        let another = store
            .append_dcb_events("c", None, Some("another"), condition, vec![event("booked", &seat)])
            .await;
        assert!(matches!(another, Err(Error::ConditionNotMet)), "{id}: {another:?}");
        assert_eq!(store.next_position("c").await.unwrap(), from + 2, "{id}");
    }
}

/// A context that is made anew under its name has none of the appends of the one before: an
/// identifier used there is a new one here.
async fn an_append_is_not_answered_from_a_deleted_context_of_the_name(subject: Subject) {
    let store = subject.store().await;
    let named = |events: usize| {
        let events = vec![event("a", &[tag("k", "v")]); events];
        store.append_dcb_events("c", None, Some("id"), Some((0, by_tag(tag("k", "v")))), events)
    };
    let before = named(3).await.unwrap();
    assert_eq!((before.first_sequence, before.head), (0, 3));
    assert!(store.delete_context("c").await.unwrap());
    assert!(store.create_context("c").await.unwrap());

    let first = named(1).await.unwrap();
    assert_eq!((first.first_sequence, first.head), (0, 1));
    // Sent again, it is answered from the receipt of the new context.
    assert_eq!(named(1).await.unwrap(), first);
    assert_eq!(store.next_position("c").await.unwrap(), 1);
}

/// Has `node` take the command `id` of the context `c`, a command named `book`.
async fn accept(store: &Store, node: &str, id: &str, deadline: Duration) -> Accepted {
    store
        .accept_command(node, "c", id, "book", b"body", deadline)
        .await
        .unwrap()
}

/// Has `node` take the command `id` of the context `c` and returns the number of its hold.
async fn held(store: &Store, node: &str, id: &str, deadline: Duration) -> i64 {
    match accept(store, node, id, deadline).await {
        Accepted::Here { hold, .. } => hold,
        Accepted::Elsewhere => panic!("{node} has the command {id}"),
    }
}

/// Returns what the holder under `hold` finds of the command `id` of the context `c`.
async fn state(store: &Store, id: &str, hold: i64) -> AcceptedState {
    store.accepted_command("c", id, hold).await.unwrap()
}

async fn an_accepted_command_is_one_nodes_until_it_ends(subject: Subject) {
    let store = subject.store().await;
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    store.register_node("two", "localhost", 8125, 9025).await.unwrap();
    let hour = Duration::from_secs(3600);

    // Whether a context's commands are accepted comes with the lookup of their records.
    assert_eq!(store.command("c", "id").await.unwrap(), CommandLookup::default());
    assert!(store.set_command_deadline("c", Some(hour)).await.unwrap());
    assert!(!store.set_command_deadline("nowhere", Some(hour)).await.unwrap());
    assert_eq!(store.command("c", "id").await.unwrap().deadline, Some(hour));
    let summary = store.context_summaries().await.unwrap().remove(0);
    assert_eq!(summary.command_deadline, Some(hour));

    let Accepted::Here { hold: first, remaining } = accept(&store, "one", "id", hour).await else {
        panic!("the node has the command");
    };
    assert!(remaining <= hour && remaining > hour / 2, "{remaining:?}");
    assert_eq!(state(&store, "id", first).await, AcceptedState::Held);
    assert_eq!(accept(&store, "two", "id", hour).await, Accepted::Elsewhere);
    // The node that has it is given it again, with what is left of its first deadline, and
    // under a new hold: the one before stands no longer.
    let Accepted::Here { hold, remaining } = accept(&store, "one", "id", hour * 9).await else {
        panic!("the node still has the command");
    };
    assert!(remaining <= hour, "{remaining:?}");
    assert_ne!(hold, first);
    assert_eq!(state(&store, "id", hold).await, AcceptedState::Held);
    assert_eq!(state(&store, "id", first).await, AcceptedState::Gone);
    assert_eq!(state(&store, "other", hold).await, AcceptedState::Gone);
    assert_eq!(
        store.accepted_command("nowhere", "id", hold).await.unwrap(),
        AcceptedState::Gone
    );

    // One that ended without an answer is accepted anew, by whoever is sent it, and only its
    // holder ends it that way, or gives it back.
    store.end_command("c", "id", first).await.unwrap();
    store.release_command("c", "id", first).await.unwrap();
    assert_eq!(state(&store, "id", hold).await, AcceptedState::Held);
    assert_eq!(accept(&store, "two", "id", hour).await, Accepted::Elsewhere);
    store.end_command("c", "id", hold).await.unwrap();
    assert_eq!(state(&store, "id", hold).await, AcceptedState::Gone);
    let second = held(&store, "two", "id", hour).await;

    // One that is taken over past its deadline gets a new one: it is sent anew.
    let past = held(&store, "one", "past", Duration::ZERO).await;
    store.release_command("c", "past", past).await.unwrap();
    let Accepted::Here { hold: anew, remaining } = accept(&store, "two", "past", hour).await else {
        panic!("the command was given back");
    };
    assert!(remaining <= hour && remaining > hour / 2, "{remaining:?}");
    store.end_command("c", "past", anew).await.unwrap();

    // An answer is recorded whoever brings it, and ends the command.
    store.finish_command("c", "id", "book", b"answer").await.unwrap();
    let answered = CommandRecord::Answered(b"answer".to_vec());
    assert_eq!(store.command("c", "id").await.unwrap().record, Some(answered.clone()));
    assert_eq!(state(&store, "id", second).await, AcceptedState::Recorded(answered));
    let book = [("c".to_owned(), "book".to_owned())];
    store.release_commands("two").await.unwrap();
    assert_eq!(store.claim_commands("one", &book, 10).await.unwrap(), []);

    // What is recorded of a command comes before who has it, and stays for as long as the
    // command is accepted, however old: without it the command would be handled again.
    let late = held(&store, "one", "late", hour).await;
    assert!(store.record_command("c", "late", "book", b"done").await.unwrap());
    let done = AcceptedState::Recorded(CommandRecord::Answered(b"done".to_vec()));
    assert_eq!(state(&store, "late", late).await, done);
    assert_eq!(state(&store, "late", first).await, done);
    assert_eq!(store.prune_commands(Duration::ZERO, 10).await.unwrap(), 1);
    assert_eq!(state(&store, "late", late).await, done);
    store.end_command("c", "late", late).await.unwrap();
    assert_eq!(store.prune_commands(Duration::ZERO, 10).await.unwrap(), 1);

    assert!(matches!(
        store
            .accept_command("one", "nowhere", "id", "book", b"body", hour)
            .await,
        Err(Error::UnknownContext(_))
    ));
    assert!(store.set_command_deadline("c", None).await.unwrap());
    assert_eq!(store.command("c", "id").await.unwrap().deadline, None);
}

async fn the_accepted_commands_that_have_not_ended_are_listed_with_the_node_that_has_them(subject: Subject) {
    let store = subject.store().await;
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    store.register_node("two", "localhost", 8125, 9025).await.unwrap();
    let hour = Duration::from_secs(3600);
    let listed = async |limit| {
        let open = store.open_commands("c", limit).await.unwrap().oldest;
        assert!(open.iter().all(|command| command.age < hour / 2), "{open:?}");
        open.into_iter()
            .map(|OpenCommand { id, name, node, .. }| (id, name, node))
            .collect::<Vec<_>>()
    };
    let row = |id: &str, node: Option<&str>| (id.to_owned(), "book".to_owned(), node.map(str::to_owned));
    assert_eq!(listed(10).await, []);

    held(&store, "one", "b", hour).await;
    held(&store, "two", "a", hour).await;
    let given_back = held(&store, "one", "c", hour).await;
    store.release_command("c", "c", given_back).await.unwrap();
    let ended = held(&store, "one", "d", hour).await;
    store.end_command("c", "d", ended).await.unwrap();
    let expired = held(&store, "one", "e", Duration::from_millis(1)).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        listed(10).await,
        [
            row("b", Some("one")),
            row("a", Some("two")),
            row("c", None),
            row("e", Some("one"))
        ]
    );
    let open = store.open_commands("c", 10).await.unwrap().oldest;
    assert!(open[0].remaining <= hour && open[0].remaining > hour / 2);
    assert_eq!(open[3].remaining, Duration::ZERO);
    store.end_command("c", "e", expired).await.unwrap();
    assert_eq!(listed(2).await, [row("b", Some("one")), row("a", Some("two"))]);
    assert!(matches!(
        store.open_commands("nowhere", 10).await,
        Err(Error::UnknownContext(_))
    ));

    // The oldest are those of all names together, and every name is counted however few are
    // listed. What another context accepted is its own.
    store.create_context("other").await.unwrap();
    assert!(store.set_command_deadline("c", Some(hour)).await.unwrap());
    for (context, id, name) in [("c", "f", "cancel"), ("c", "g", "book"), ("other", "h", "book")] {
        store
            .accept_command("two", context, id, name, b"body", hour)
            .await
            .unwrap();
    }
    let open = store.open_commands("c", 4).await.unwrap();
    assert_eq!(open.deadline, Some(hour));
    let names: Vec<_> = open
        .names
        .iter()
        .map(|of| (&*of.context, &*of.name, of.commands))
        .collect();
    assert_eq!(names, [("c", "book", 4), ("c", "cancel", 1)]);
    let oldest: Vec<_> = open
        .oldest
        .iter()
        .map(|command| (&*command.id, &*command.name))
        .collect();
    assert_eq!(oldest, [("b", "book"), ("a", "book"), ("c", "book"), ("f", "cancel")]);
    for id in ["f", "g"] {
        let (name, answer) = (if id == "f" { "cancel" } else { "book" }, b"answer");
        store.finish_command("c", id, name, answer).await.unwrap();
    }

    // A node that is gone sees nothing through.
    store.remove_node("one").await.unwrap();
    assert_eq!(
        listed(10).await,
        [row("b", None), row("a", Some("two")), row("c", None)]
    );
}

async fn accepted_commands_are_counted_by_name_until_they_end(subject: Subject) {
    let store = subject.store().await;
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    store.create_context("b").await.unwrap();
    let hour = Duration::from_secs(3600);
    let counted = async || {
        store
            .accepted_command_counts()
            .await
            .unwrap()
            .into_iter()
            .map(
                |AcceptedCount {
                     context,
                     name,
                     commands,
                 }| format!("{context} {name} {commands}"),
            )
            .collect::<Vec<_>>()
    };
    assert_eq!(counted().await, Vec::<String>::new());

    let first = held(&store, "one", "1", hour).await;
    // Whether a node has it or not, it has not ended.
    let given_back = held(&store, "one", "2", hour).await;
    store.release_command("c", "2", given_back).await.unwrap();
    store
        .accept_command("one", "c", "3", "cancel", b"body", hour)
        .await
        .unwrap();
    store
        .accept_command("one", "b", "1", "book", b"body", hour)
        .await
        .unwrap();
    assert_eq!(counted().await, ["b book 1", "c book 2", "c cancel 1"]);

    store.end_command("c", "1", first).await.unwrap();
    store.finish_command("c", "3", "cancel", b"answer").await.unwrap();
    store.delete_context("b").await.unwrap();
    assert_eq!(counted().await, ["c book 1"]);
}

async fn the_accepted_commands_a_node_gave_back_are_claimed_by_another(subject: Subject) {
    let store = subject.store().await;
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    store.register_node("two", "localhost", 8125, 9025).await.unwrap();
    let hour = Duration::from_secs(3600);
    let book = [("c".to_owned(), "book".to_owned())];
    let mut holds = Vec::new();
    for id in ["a", "b", "d"] {
        holds.push(held(&store, "one", id, hour).await);
    }
    let ids = |claimed: Vec<AcceptedCommand>| claimed.into_iter().map(|command| command.id).collect::<Vec<_>>();

    // Nobody claims from a node that lives.
    assert_eq!(store.claim_commands("two", &book, 10).await.unwrap(), []);

    // A node that stops gives its commands back, and has them no longer. They are claimed
    // oldest first, a bounded number at a time, by a node with a handler for them.
    store.release_commands("one").await.unwrap();
    assert_eq!(state(&store, "a", holds[0]).await, AcceptedState::Gone);
    let elsewhere = [
        ("d".to_owned(), "book".to_owned()),
        ("c".to_owned(), "cancel".to_owned()),
    ];
    assert_eq!(store.claim_commands("two", &elsewhere, 10).await.unwrap(), []);
    let claimed = store.claim_commands("two", &book, 1).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        (
            claimed[0].context.as_str(),
            claimed[0].id.as_str(),
            claimed[0].name.as_str()
        ),
        ("c", "a", "book")
    );
    assert_eq!(claimed[0].body, b"body");
    assert!(claimed[0].remaining <= hour && claimed[0].remaining > hour / 2);
    // It is claimed under a new hold, so what the node that had it still does changes nothing.
    assert_eq!(state(&store, "a", claimed[0].hold).await, AcceptedState::Held);
    store.end_command("c", "a", holds[0]).await.unwrap();
    store.release_command("c", "a", holds[0]).await.unwrap();
    assert_eq!(state(&store, "a", claimed[0].hold).await, AcceptedState::Held);
    // One that is sent again is taken by the node it is sent to.
    held(&store, "one", "b", hour).await;
    let claimed = store.claim_commands("two", &book, 10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, "d");

    // A holder gives back the command it has, and no other.
    store.release_command("c", "b", claimed[0].hold).await.unwrap();
    assert_eq!(store.claim_commands("two", &book, 10).await.unwrap(), []);
    store.release_command("c", "d", claimed[0].hold).await.unwrap();
    assert_eq!(state(&store, "d", claimed[0].hold).await, AcceptedState::Gone);
    assert_eq!(ids(store.claim_commands("two", &book, 10).await.unwrap()), ["d"]);
    // Given back and not taken yet, a command is still ended by whoever had it last.
    let given_back = held(&store, "two", "e", hour).await;
    store.release_command("c", "e", given_back).await.unwrap();
    store.end_command("c", "e", given_back).await.unwrap();
    assert_eq!(store.claim_commands("two", &book, 10).await.unwrap(), []);

    // A node finds what it has, each under the hold it has it under, and nothing that was
    // given back or is another node's.
    let mine = async || {
        let mut held = store.held_commands("two").await.unwrap();
        held.sort_by(|left, right| left.id.cmp(&right.id));
        held.into_iter()
            .map(|HeldCommand { context, id, hold }| (context, id, hold))
            .collect::<Vec<_>>()
    };
    let found = held(&store, "two", "f", hour).await;
    let given_back = held(&store, "two", "g", hour).await;
    store.release_command("c", "g", given_back).await.unwrap();
    let before = mine().await;
    assert_eq!(
        before.iter().map(|(_, id, _)| id.as_str()).collect::<Vec<_>>(),
        ["a", "d", "f"]
    );
    assert_eq!(before[2], ("c".to_owned(), "f".to_owned(), found));
    assert_eq!(store.held_commands("nobody").await.unwrap(), []);
    // One that is taken anew after the node looked is not given back by what it found.
    let anew = held(&store, "two", "f", hour).await;
    store.release_command("c", "f", found).await.unwrap();
    assert_eq!(state(&store, "f", anew).await, AcceptedState::Held);
    assert_eq!(mine().await[2].2, anew);
    store.end_command("c", "f", anew).await.unwrap();
    store.end_command("c", "g", given_back).await.unwrap();

    // What a node gave back is taken by whoever is sent it.
    store.release_commands("two").await.unwrap();
    assert!(matches!(accept(&store, "one", "a", hour).await, Accepted::Here { .. }));

    // Past its deadline a command is not claimed, only removed, a bounded number at a time.
    for id in ["x", "y"] {
        assert!(matches!(
            accept(&store, "one", id, Duration::ZERO).await,
            Accepted::Here { .. }
        ));
    }
    // What a living node has is its own to end, past its deadline too: a handler may still
    // be at it.
    assert_eq!(store.prune_accepted_commands("two", 10).await.unwrap(), 0);
    store.release_commands("one").await.unwrap();
    assert_eq!(
        ids(store.claim_commands("one", &book, 10).await.unwrap()),
        ["a", "b", "d"]
    );
    assert_eq!(store.prune_accepted_commands("one", 1).await.unwrap(), 1);
    assert_eq!(store.prune_accepted_commands("one", 10).await.unwrap(), 1);

    // What a context accepted is not found once the context is gone, nor in the next one of
    // its name, and is removed with what the context stored.
    let last = held(&store, "one", "z", Duration::ZERO).await;
    store.release_commands("one").await.unwrap();
    assert!(store.delete_context("c").await.unwrap());
    assert!(store.create_context("c").await.unwrap());
    assert_eq!(store.claim_commands("one", &book, 10).await.unwrap(), []);
    assert_eq!(state(&store, "z", last).await, AcceptedState::Gone);
    reclaim_all(&store, 100).await;
    assert_eq!(store.prune_accepted_commands("one", 10).await.unwrap(), 0);
}

/// While the database is away no node can say that it is there. The first one back finds all the
/// others silent for as long as itself, and they are still at their commands.
async fn commands_are_taken_from_a_silent_node_only_by_one_that_was_not_silent_itself(subject: Subject) {
    let store = subject.store().await;
    let hour = Duration::from_secs(3600);
    let book = [("c".to_owned(), "book".to_owned())];
    let register = async |node| store.register_node(node, "localhost", 8124, 9024).await.unwrap();
    register("one").await;
    register("two").await;
    let under_way = held(&store, "one", "a", hour).await;
    let sent_again = held(&store, "one", "b", hour).await;
    held(&store, "one", "past", Duration::ZERO).await;
    let nothing_is_taken = async |when: &str| {
        let claimed = store.claim_commands("two", &book, 10).await.unwrap();
        assert_eq!(claimed, [], "{when}");
        assert_eq!(accept(&store, "two", "b", hour).await, Accepted::Elsewhere, "{when}");
        assert_eq!(store.prune_accepted_commands("two", 10).await.unwrap(), 0, "{when}");
    };

    tokio::time::sleep(Duration::from_secs(11)).await;
    let back = Instant::now();
    // What a node asks for may reach the database before its registration does.
    nothing_is_taken("before the node is there again").await;
    register("two").await;
    nothing_is_taken("as the node is there again").await;
    assert_eq!(state(&store, "a", under_way).await, AcceptedState::Held);
    assert_eq!(state(&store, "b", sent_again).await, AcceptedState::Held);

    // The other does not come back, and is gone once it had the time to.
    let claimed = loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        register("two").await;
        let claimed = store.claim_commands("two", &book, 1).await.unwrap();
        if !claimed.is_empty() {
            break claimed;
        }
        assert!(
            back.elapsed() < Duration::from_secs(60),
            "the commands stay with nobody"
        );
    };
    assert!(back.elapsed() > Duration::from_secs(9), "{:?}", back.elapsed());
    assert_eq!(claimed[0].id, "a");
    assert_eq!(state(&store, "a", under_way).await, AcceptedState::Gone);
    assert!(matches!(accept(&store, "two", "b", hour).await, Accepted::Here { .. }));
    assert_eq!(store.prune_accepted_commands("two", 10).await.unwrap(), 1);

    // It takes nothing from a node that lives, however long it was there itself.
    register("three").await;
    let living = held(&store, "three", "c", hour).await;
    held(&store, "three", "past", Duration::ZERO).await;
    assert_eq!(store.claim_commands("two", &book, 10).await.unwrap(), []);
    assert_eq!(accept(&store, "two", "c", hour).await, Accepted::Elsewhere);
    assert_eq!(store.prune_accepted_commands("two", 10).await.unwrap(), 0);
    assert_eq!(state(&store, "c", living).await, AcceptedState::Held);
    // One that is not registered any more is gone.
    store.remove_node("three").await.unwrap();
    let claimed = store.claim_commands("two", &book, 10).await.unwrap();
    assert_eq!(
        claimed.iter().map(|command| command.id.as_str()).collect::<Vec<_>>(),
        ["c"]
    );
    assert_eq!(store.prune_accepted_commands("two", 10).await.unwrap(), 1);
}

async fn a_command_is_recorded_once_and_answered_from_its_record(subject: Subject) {
    let store = subject.store().await;
    assert!(store.create_context("d").await.unwrap());
    assert_eq!(store.command("c", "id").await.unwrap().record, None);

    // The first answer under an identifier is the one that stays.
    assert!(store.record_command("c", "id", "book", b"first").await.unwrap());
    assert!(!store.record_command("c", "id", "book", b"second").await.unwrap());
    assert_eq!(
        store.command("c", "id").await.unwrap().record,
        Some(CommandRecord::Answered(b"first".to_vec()))
    );

    // An identifier names a command of one context, and nothing is recorded for a context
    // that does not exist.
    assert_eq!(store.command("d", "id").await.unwrap().record, None);
    assert!(store.record_command("d", "id", "book", b"elsewhere").await.unwrap());
    assert!(!store.record_command("nowhere", "id", "book", b"lost").await.unwrap());
    assert_eq!(store.command("nowhere", "id").await.unwrap().record, None);

    // Old records are removed a bounded number at a time.
    assert!(store.record_command("c", "other", "book", b"third").await.unwrap());
    assert_eq!(store.prune_commands(Duration::from_secs(3600), 10).await.unwrap(), 0);
    assert_eq!(store.prune_commands(Duration::ZERO, 2).await.unwrap(), 2);
    assert_eq!(store.prune_commands(Duration::ZERO, 2).await.unwrap(), 1);
    assert_eq!(store.command("c", "id").await.unwrap().record, None);
}

/// An append made again finds the events it stored the first time, which its own condition
/// asks about. What it is told is that its command has a record, whatever its criteria: a
/// client answers a condition that is not met by handling the command once more.
async fn an_append_of_a_recorded_command_is_refused_for_its_record_before_its_condition(subject: Subject) {
    let store = subject.store().await;
    let tags = [tag("k", "1"), tag("l", "2")];
    let criteria = [
        by_tag(tag("k", "1")),
        vec![Criterion {
            names: Vec::new(),
            tags: tags.to_vec(),
        }],
        vec![Criterion {
            names: vec!["a".to_owned()],
            tags: Vec::new(),
        }],
    ];
    for (criteria, command) in criteria.into_iter().zip(["one tag", "two tags", "a name"]) {
        let marker = store.next_position("c").await.unwrap();
        let append =
            |events| store.append_dcb_events_of("c", None, None, command, Some((marker, criteria.clone())), events);
        append(vec![event("a", &tags)]).await.unwrap();
        for events in [vec![event("a", &tags)], Vec::new()] {
            let again = append(events).await;
            assert!(
                matches!(again, Err(Error::CommandRecorded { .. })),
                "{command}: {again:?}"
            );
        }
    }
    assert_eq!(store.next_position("c").await.unwrap(), 3);
}

/// Appends made at the same time share a transaction, and none is told anything else for it:
/// one of a recorded command is refused beside another that stores its event, whether it has
/// events of its own or a condition that is not met.
async fn an_append_of_a_recorded_command_is_refused_whatever_shares_its_transaction(subject: Subject) {
    let store = subject.store().await;
    let violated = Some((
        0,
        vec![Criterion {
            names: vec!["a".to_owned()],
            tags: Vec::new(),
        }],
    ));
    let append = |command: &'static str, condition: Option<(i64, Vec<Criterion>)>, events| {
        store.append_dcb_events_of("c", None, None, command, condition, events)
    };
    append("done", None, vec![event("a", &[])]).await.unwrap();
    let (stored, empty, stale, new) = tokio::join!(
        store.append_dcb_events("c", None, None, None, vec![event("b", &[])]),
        append("done", None, Vec::new()),
        append("done", violated.clone(), vec![event("a", &[])]),
        append("new", violated, vec![event("a", &[])]),
    );
    stored.unwrap();
    assert_eq!(store.next_position("c").await.unwrap(), 2);
    assert!(matches!(empty, Err(Error::CommandRecorded { .. })), "{empty:?}");
    assert!(matches!(stale, Err(Error::CommandRecorded { .. })), "{stale:?}");
    assert!(matches!(new, Err(Error::ConditionNotMet)), "{new:?}");

    let (stored, empty) = tokio::join!(
        store.append_dcb_events("c", None, None, None, vec![event("b", &[])]),
        append("done", None, Vec::new()),
    );
    stored.unwrap();
    assert_eq!(store.next_position("c").await.unwrap(), 3);
    assert!(matches!(empty, Err(Error::CommandRecorded { .. })), "{empty:?}");
}

async fn the_events_of_a_command_are_appended_once_and_recorded_with_it(subject: Subject) {
    let store = subject.store().await;
    let of = |command: &'static str, receipt: Option<&'static str>, name: &'static str| {
        let store = store.clone();
        async move {
            store
                .append_dcb_events_of("c", None, receipt, command, None, vec![event(name, &[])])
                .await
        }
    };
    assert_eq!(store.command("c", "command").await.unwrap().record, None);

    // The first append of a command stores its events and records the command with them.
    let first = of("command", Some("id"), "first").await.unwrap();
    assert_eq!(
        store.command("c", "command").await.unwrap().record,
        Some(CommandRecord::Appended)
    );
    // A second is refused and stores nothing, whether this node still knows where it left
    // the context or another append has come between.
    assert!(matches!(
        of("command", None, "second").await,
        Err(Error::CommandRecorded { id }) if id == "command"
    ));
    store
        .append_dcb_events("c", None, None, None, vec![event("other", &[])])
        .await
        .unwrap();
    assert!(matches!(
        of("command", None, "third").await,
        Err(Error::CommandRecorded { .. })
    ));
    assert_eq!(store.next_position("c").await.unwrap(), 2);
    // The first, made again under its identifier, is answered as the first time.
    assert_eq!(of("command", Some("id"), "first").await.unwrap(), first);

    // Of two appends of one command made at the same time, one is stored.
    let (one, other) = tokio::join!(of("twice", None, "one"), of("twice", None, "other"));
    assert_eq!(u8::from(one.is_ok()) + u8::from(other.is_ok()), 1, "{one:?} {other:?}");
    assert_eq!(store.next_position("c").await.unwrap(), 3);

    // The answer joins the record of the events, and a command that was answered without
    // appending appends no more.
    assert!(store.record_command("c", "command", "book", b"answer").await.unwrap());
    assert!(!store.record_command("c", "command", "book", b"another").await.unwrap());
    assert_eq!(
        store.command("c", "command").await.unwrap().record,
        Some(CommandRecord::Answered(b"answer".to_vec()))
    );
    assert!(store.record_command("c", "answered", "book", b"answer").await.unwrap());
    assert!(matches!(
        of("answered", None, "late").await,
        Err(Error::CommandRecorded { .. })
    ));
    assert_eq!(store.next_position("c").await.unwrap(), 3);
}

async fn events_are_found_by_name_and_tags_and_read_with_their_tags(subject: Subject) {
    let store = subject.store().await;
    store
        .append_dcb_events(
            "c",
            None,
            None,
            None,
            vec![
                event("a", &[tag("k", "1"), tag("l", "1")]),
                event("b", &[tag("k", "1")]),
                event("a", &[tag("k", "2")]),
                event("c", &[]),
            ],
        )
        .await
        .unwrap();
    let positions =
        |stored: Vec<lamport_persistence::Stored>| stored.iter().map(|event| event.position).collect::<Vec<_>>();
    let criterion = |names: &[&str], tags: Vec<Tag>| Criterion {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
        tags,
    };

    let all = store.read_dcb_events("c", 0, 4, &[], 10).await.unwrap().events;
    assert_eq!(positions(all), [0, 1, 2, 3]);
    let tagged = store
        .read_dcb_events("c", 0, 4, &[criterion(&[], vec![tag("k", "1")])], 10)
        .await
        .unwrap()
        .events;
    assert_eq!(positions(tagged), [0, 1]);
    let both_tags = criterion(&[], vec![tag("k", "1"), tag("l", "1")]);
    let named = criterion(&["c"], Vec::new());
    let united = store
        .read_dcb_events("c", 0, 4, &[both_tags, named.clone()], 10)
        .await
        .unwrap()
        .events;
    assert_eq!(positions(united), [0, 3]);
    let limited = store
        .read_dcb_events("c", 1, 4, &[criterion(&["a", "b"], Vec::new())], 1)
        .await
        .unwrap()
        .events;
    assert_eq!(positions(limited), [1]);
    let named_and_tagged = store
        .read_dcb_events("c", 0, 4, &[criterion(&["a"], vec![tag("k", "2")])], 10)
        .await
        .unwrap()
        .events;
    assert_eq!(positions(named_and_tagged), [2]);

    // A read by criteria comes with the tags. A read of every event comes with them where
    // the engine holds them in the events' rows, and leaves them to a query of their own
    // where it would have to look them up.
    let with_tags = store
        .read_dcb_events_tagged("c", 0, 2, &[criterion(&[], vec![tag("k", "1")])], 10)
        .await
        .unwrap()
        .events;
    assert_eq!(with_tags[0].tags, Some(vec![tag("k", "1"), tag("l", "1")]));
    assert_eq!(with_tags[0].body, b"a");
    let everything = store.read_dcb_events_tagged("c", 0, 2, &[], 10).await.unwrap().events;
    let in_rows = matches!(subject.database, Database::Postgres { .. });
    let tags = in_rows.then(|| vec![tag("k", "1"), tag("l", "1")]);
    assert_eq!(everything[0].tags, tags);
    let (head, from_head) = store
        .read_dcb_head_and_events("c", 1, &[criterion(&[], vec![tag("k", "1")])], 10, true)
        .await
        .unwrap();
    assert_eq!((head, positions(from_head.events)), (4, vec![1]));
    assert_eq!(
        store.dcb_tags_of("c", &[1, 0]).await.unwrap(),
        [(0, tag("k", "1")), (0, tag("l", "1")), (1, tag("k", "1"))]
    );
}

async fn events_matching_criteria_are_read_newest_first(subject: Subject) {
    let store = subject.store().await;
    store
        .append_dcb_events(
            "c",
            None,
            None,
            None,
            vec![
                event("a", &[tag("k", "1")]),
                event("b", &[tag("k", "2")]),
                event("a", &[tag("k", "1")]),
                event("c", &[tag("k", "1")]),
                event("a", &[]),
            ],
        )
        .await
        .unwrap();
    let positions =
        |stored: &[lamport_persistence::Stored]| stored.iter().map(|event| event.position).collect::<Vec<_>>();
    let tagged = store
        .read_dcb_events_backward("c", 5, &by_tag(tag("k", "1")), 10, true)
        .await
        .unwrap()
        .events;
    assert_eq!(positions(&tagged), [3, 2, 0]);
    assert_eq!(tagged[0].tags, Some(vec![tag("k", "1")]));
    let below = store
        .read_dcb_events_backward("c", 3, &by_tag(tag("k", "1")), 1, false)
        .await
        .unwrap()
        .events;
    assert_eq!(positions(&below), [2]);
    let named = Criterion {
        names: vec!["a".to_owned()],
        tags: Vec::new(),
    };
    let united = store
        .read_dcb_events_backward("c", 5, &[named, by_tag(tag("k", "2")).remove(0)], 3, false)
        .await
        .unwrap()
        .events;
    assert_eq!(positions(&united), [4, 2, 1]);
    let everything = store
        .read_dcb_events_backward("c", 4, &[], 2, true)
        .await
        .unwrap()
        .events;
    assert_eq!(positions(&everything), [3, 2]);
    assert_eq!(everything[1].tags, Some(vec![tag("k", "1")]));
}

/// The sizes of the events of `c` that [`pages_end_by_their_size`] reads: large ones after small
/// ones, more of them than fit into a page, and one that is larger than a page.
fn sizes() -> Vec<usize> {
    const MIB: usize = 1 << 20;
    let mut sizes = vec![10; 3];
    sizes.extend([MIB; 9]);
    sizes.extend([10, 5 * MIB, 10]);
    sizes.extend([20_000; 5]);
    sizes
}

/// Reads page after page with `read`, which is given the position to go on from, and checks each:
/// no more than 4 MiB or one event, and `more` until the end. Returns the positions read.
async fn paged(newest_first: bool, tags: bool, read: impl AsyncFn(i64) -> EventPage) -> Vec<i64> {
    let sizes = sizes();
    let head = i64::try_from(sizes.len()).unwrap();
    let mut at = if newest_first { head } else { 0 };
    let mut found = Vec::new();
    loop {
        let page = read(at).await;
        let bytes: usize = page.events.iter().map(|event| event.body.len()).sum();
        assert!(
            bytes <= 4 << 20 || page.events.len() == 1,
            "{} events of {bytes} bytes in one page from {at}",
            page.events.len()
        );
        for event in &page.events {
            let index = usize::try_from(event.position).unwrap();
            let expected = u8::try_from(index).unwrap();
            assert_eq!(event.body.len(), sizes[index], "the event at {index}");
            assert!(event.body.iter().all(|byte| *byte == expected), "the event at {index}");
            assert_eq!(event.tags, tags.then(|| vec![tag("k", "1")]), "the event at {index}");
            found.push(event.position);
        }
        let Some(last) = page.events.last().filter(|_| page.more) else {
            return found;
        };
        at = if newest_first { last.position } else { last.position + 1 };
    }
}

/// However large the events are, a page of them stays small, and says that there may be more.
/// Every kind of read returns each event once, in order, over its pages.
async fn pages_end_by_their_size(subject: Subject) {
    let store = subject.store().await;
    let sizes = sizes();
    let events: Vec<NewDcbEvent> = (0..)
        .zip(&sizes)
        .map(|(index, size)| NewDcbEvent {
            body: vec![index; *size],
            ..event("a", &[tag("k", "1")])
        })
        .collect();
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    let head = i64::try_from(sizes.len()).unwrap();
    let forward: Vec<i64> = (0..head).collect();
    let backward: Vec<i64> = (0..head).rev().collect();

    let store = &store;
    // The second time, the node has the bodies of the reads that keep them.
    for round in 0..2 {
        for (criteria, limit) in [(vec![], 256), (by_tag(tag("k", "1")), 256), (by_tag(tag("k", "1")), 2)] {
            let criteria = &criteria;
            for tags in [false, true] {
                let described = format!("round {round}, {criteria:?}, at most {limit}, tags {tags}");
                let read = paged(false, tags, async |from| {
                    let (at, page) = store
                        .read_dcb_head_and_events("c", from, criteria, limit, tags)
                        .await
                        .unwrap();
                    assert_eq!(at, head);
                    page
                });
                assert_eq!(read.await, forward, "with the head: {described}");
                let read = paged(true, tags, async |before| {
                    store
                        .read_dcb_events_backward("c", before, criteria, limit, tags)
                        .await
                        .unwrap()
                });
                assert_eq!(read.await, backward, "backward: {described}");
            }
            let read = paged(false, false, async |from| {
                store.read_dcb_events("c", from, head, criteria, limit).await.unwrap()
            });
            assert_eq!(
                read.await,
                forward,
                "in a range: round {round}, {criteria:?}, at most {limit}"
            );
        }
    }
    let usage = store.event_cache_usage();
    if matches!(subject.database, Database::Postgres { .. }) {
        assert!(usage.held > 0, "the bodies read again were in memory: {usage:?}");
        assert_eq!(usage.missed, 0, "{usage:?}");
    }
}

async fn an_event_holds_each_of_its_tags_once_in_the_order_given(subject: Subject) {
    let store = subject.store().await;
    let tags = [tag("k", "1"), tag("l", "1"), tag("k", "1")];
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &tags)])
        .await
        .unwrap();

    let read = store
        .read_dcb_events_tagged("c", 0, 1, &by_tag(tag("l", "1")), 10)
        .await
        .unwrap()
        .events;
    assert_eq!(read[0].tags, Some(vec![tag("k", "1"), tag("l", "1")]));
    assert_eq!(
        store.dcb_tags_of("c", &[0]).await.unwrap(),
        [(0, tag("k", "1")), (0, tag("l", "1"))]
    );
    assert_eq!(store.dcb_tags("c", 0).await.unwrap(), [tag("l", "1"), tag("k", "1")]);
}

async fn tags_are_added_and_removed_and_listed_newest_first(subject: Subject) {
    let store = subject.store().await;
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &[tag("k", "1")])])
        .await
        .unwrap();
    store
        .add_dcb_tags("c", None, 0, &[tag("m", "1"), tag("k", "1")])
        .await
        .unwrap();
    assert_eq!(store.dcb_tags("c", 0).await.unwrap(), [tag("m", "1"), tag("k", "1")]);
    store
        .remove_dcb_tags("c", None, 0, &[tag("k", "1"), tag("x", "x")])
        .await
        .unwrap();
    assert_eq!(store.dcb_tags("c", 0).await.unwrap(), [tag("m", "1")]);
    store.add_dcb_tags("c", None, 7, &[tag("k", "1")]).await.unwrap_err();
    assert!(matches!(
        store.add_dcb_tags("x", None, 0, &[tag("k", "1")]).await,
        Err(Error::UnknownContext(_))
    ));
}

/// An append without events stores nothing, so no statement that stores can check its
/// condition: one that names a single tag was once reported as met for that reason.
async fn an_append_without_events_is_refused_when_its_condition_is_not_met(subject: Subject) {
    let store = subject.store().await;
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &[tag("k", "1")])])
        .await
        .unwrap();
    let named = vec![Criterion {
        names: vec!["a".to_owned()],
        tags: vec![tag("k", "1")],
    }];
    for criteria in [by_tag(tag("k", "1")), named] {
        let refused = store
            .append_dcb_events("c", None, None, Some((0, criteria.clone())), Vec::new())
            .await;
        assert!(matches!(refused, Err(Error::ConditionNotMet)), "{refused:?}");
        let met = store
            .append_dcb_events("c", None, None, Some((1, criteria)), Vec::new())
            .await
            .unwrap();
        assert_eq!((met.first_sequence, met.head), (1, 1));
    }
    assert_eq!(store.next_position("c").await.unwrap(), 1);
}

/// Conditions are decided alike whether the node that appends knows the events since their
/// marker or has to ask: by tag, by name, by both, and by a tag added to a stored event.
async fn conditions_hold_on_what_was_appended_and_tagged_since(subject: Subject) {
    let store = subject.store().await;
    let append = |condition: Option<(i64, Vec<Criterion>)>, name: &'static str, tags: Vec<Tag>| {
        let store = &store;
        async move {
            store
                .append_dcb_events("c", None, None, condition, vec![event(name, &tags)])
                .await
        }
    };
    let named = |names: &[&str], tags: Vec<Tag>| {
        vec![Criterion {
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            tags,
        }]
    };
    // 0: a, k=1. 1: b, k=2. The node knows both from here on.
    append(None, "a", vec![tag("k", "1")]).await.unwrap();
    append(None, "b", vec![tag("k", "2")]).await.unwrap();

    // 2: met, as k=1 was last written at 0.
    append(Some((1, by_tag(tag("k", "1")))), "c", vec![tag("k", "3")])
        .await
        .unwrap();
    assert!(matches!(
        append(Some((1, by_tag(tag("k", "2")))), "c", Vec::new()).await,
        Err(Error::ConditionNotMet)
    ));
    // By name: b was written at 1.
    assert!(matches!(
        append(Some((1, named(&["b"], Vec::new()))), "d", Vec::new()).await,
        Err(Error::ConditionNotMet)
    ));
    // 3: met, as b was written, and k=3, but no b with k=3.
    append(Some((1, named(&["b"], vec![tag("k", "3")]))), "d", Vec::new())
        .await
        .unwrap();
    // A tag added to the event at 2 counts from 2.
    let by_new_tag = by_tag(tag("x", "1"));
    store.add_dcb_tags("c", None, 2, &[tag("x", "1")]).await.unwrap();
    assert!(matches!(
        append(Some((2, by_new_tag.clone())), "e", Vec::new()).await,
        Err(Error::ConditionNotMet)
    ));
    // 4: met, from after it.
    append(Some((3, by_new_tag)), "e", Vec::new()).await.unwrap();
    // A marker before every event, with tags of two events but no one event carrying both.
    append(
        Some((0, named(&[], vec![tag("k", "1"), tag("k", "2")]))),
        "f",
        Vec::new(),
    )
    .await
    .unwrap();
}

async fn a_context_stands_where_its_last_append_left_it(subject: Subject) {
    let store = subject.open().await;
    let names = ["a", "b", "nowhere"].map(str::to_owned);
    assert_eq!(store.heads(&[]).await.unwrap(), Vec::new());
    for context in ["a", "b"] {
        store.create_context(context).await.unwrap();
    }
    store
        .append_dcb_events("b", None, None, None, vec![event("one", &[]), event("two", &[])])
        .await
        .unwrap();
    let mut heads = store.heads(&names).await.unwrap();
    heads.sort_by(|a, b| a.name.cmp(&b.name));
    let stands: Vec<_> = heads.iter().map(|head| (head.name.as_str(), head.position)).collect();
    assert_eq!(stands, [("a", 0), ("b", 2)]);
}

async fn the_database_answers_a_ping(subject: Subject) {
    let store = subject.open().await;
    store.ping().await.expect("the database answers");
    assert!(store.ping_replica().await.is_none(), "there is no replica to ping");
}

async fn the_sequence_at_a_time_is_the_last_event_not_after_it(subject: Subject) {
    let store = subject.store().await;
    let at = |timestamp| NewDcbEvent {
        timestamp,
        ..event("a", &[])
    };
    store
        .append_dcb_events("c", None, None, None, vec![at(10), at(20), at(30)])
        .await
        .unwrap();
    assert_eq!(store.dcb_sequence_at("c", 5).await.unwrap(), 0);
    assert_eq!(store.dcb_sequence_at("c", 25).await.unwrap(), 1);
    assert_eq!(store.dcb_sequence_at("c", 30).await.unwrap(), 3);
}

async fn snapshots_are_replaced_pruned_and_listed(subject: Subject) {
    let store = subject.store().await;
    for sequence in [1, 2, 3] {
        store
            .add_dcb_snapshot("c", None, b"a", sequence, false, format!("a{sequence}").as_bytes())
            .await
            .unwrap();
    }
    store.add_dcb_snapshot("c", None, b"b", 1, false, b"b1").await.unwrap();
    store.add_dcb_snapshot("c", None, b"a", 3, false, b"a3'").await.unwrap();
    assert_eq!(store.last_dcb_snapshot("c", b"a").await.unwrap().unwrap().body, b"a3'");
    let listed: Vec<i64> = store
        .dcb_snapshots("c", b"a", 2, 4, 10)
        .await
        .unwrap()
        .iter()
        .map(|snapshot| snapshot.position)
        .collect();
    assert_eq!(listed, [3, 2]);
    let newest = store.dcb_snapshots("c", b"a", 0, 4, 2).await.unwrap();
    let newest: Vec<i64> = newest.iter().map(|snapshot| snapshot.position).collect();
    assert_eq!(newest, [3, 2], "a limit keeps the newest");

    let all = store.all_dcb_snapshots("c", None, 10).await.unwrap();
    let keys: Vec<(Vec<u8>, i64)> = all
        .iter()
        .map(|(key, snapshot)| (key.clone(), snapshot.position))
        .collect();
    assert_eq!(
        keys,
        [
            (b"b".to_vec(), 1),
            (b"a".to_vec(), 3),
            (b"a".to_vec(), 2),
            (b"a".to_vec(), 1)
        ]
    );
    let after = store.all_dcb_snapshots("c", Some((b"a", 3)), 10).await.unwrap();
    assert_eq!(after.len(), 2);

    store.add_dcb_snapshot("c", None, b"a", 4, true, b"a4").await.unwrap();
    assert_eq!(store.dcb_snapshots("c", b"a", 0, 10, 10).await.unwrap().len(), 1);
    store.delete_dcb_snapshots("c", None, b"b", 2).await.unwrap();
    assert!(store.last_dcb_snapshot("c", b"b").await.unwrap().is_none());
}

async fn a_leader_writes_in_its_term_and_is_fenced_out_of_the_next(subject: Subject) {
    let store = subject.store().await;
    let mut session = store.leader_session("node", Duration::from_secs(5)).await.unwrap();
    let groups = ["c".to_owned(), "gone".to_owned()];
    assert_eq!(session.free(&groups).await.unwrap(), ["c", "gone"]);
    let epoch = session.try_lead("c", "http://node").await.unwrap().unwrap();
    assert!(session.leads("c"));
    assert_eq!(session.try_lead("c", "http://node").await.unwrap(), None);
    assert_eq!(session.try_lead("gone", "http://node").await.unwrap(), None);
    assert_eq!(session.free(&groups).await.unwrap(), ["gone"]);

    let mut other = store.leader_session("other", Duration::from_secs(5)).await.unwrap();
    assert_eq!(other.try_lead("c", "http://other").await.unwrap(), None);
    // Both can lead, whether or not they do.
    let nodes = ["node".to_owned(), "other".to_owned()];
    assert_eq!(session.present(&nodes).await.unwrap(), ["node", "other"]);

    let leader = store.context_leader("c").await.unwrap().unwrap();
    assert_eq!((leader.epoch, leader.node.as_deref()), (epoch, Some("node")));
    store
        .append_dcb_events("c", Some(epoch), None, None, vec![event("a", &[])])
        .await
        .unwrap();
    store
        .add_dcb_snapshot("c", Some(epoch), b"k", 0, false, b"s")
        .await
        .unwrap();

    session.resign("c").await.unwrap();
    let vacant = store.context_leader("c").await.unwrap().unwrap();
    assert!(vacant.epoch > epoch && vacant.node.is_none());
    assert!(matches!(
        store
            .append_dcb_events("c", Some(epoch), None, None, vec![event("b", &[])])
            .await,
        Err(Error::NotLeader { .. })
    ));
    assert!(matches!(
        store.add_dcb_snapshot("c", Some(epoch), b"k", 1, false, b"s").await,
        Err(Error::NotLeader { .. })
    ));

    let next = other.try_lead("c", "http://other").await.unwrap().unwrap();
    assert!(next > vacant.epoch);
    drop(other);
    // PostgreSQL releases the lock once it notices that the connection has ended.
    tokio::time::timeout(Duration::from_secs(10), async {
        while session.free(&groups).await.unwrap() != ["c", "gone"] {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the lock of a session that ended is released");
    session.close().await.unwrap();
}

async fn changes_are_announced_when_they_are_committed(subject: Subject) {
    let store = subject.open().await;
    let mut changes = store.changes().await.unwrap();
    store.create_context("c").await.unwrap();
    assert_eq!(next_change(&mut changes).await, Change::Created("c".to_owned()));
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &[])])
        .await
        .unwrap();
    assert_eq!(next_change(&mut changes).await, Change::Appended("c".to_owned()));
    // A refused append changes nothing, and says nothing.
    let _refused = store
        .append_dcb_events(
            "c",
            None,
            None,
            Some((0, Vec::from([Criterion::default()]))),
            vec![event("b", &[])],
        )
        .await;
    store.delete_context("c").await.unwrap();
    assert_eq!(next_change(&mut changes).await, Change::Deleted("c".to_owned()));
}

/// Whoever keeps an event in memory hears which one has other tags now.
async fn a_change_of_tags_is_announced_with_the_event_it_concerns(subject: Subject) {
    let store = subject.store().await;
    let events = vec![event("a", &[tag("k", "1")]), event("b", &[]), event("c", &[])];
    let mut changes = store.changes().await.unwrap();
    append(&store, events).await;
    assert_eq!(next_change(&mut changes).await, Change::Appended("c".to_owned()));
    store.add_dcb_tags("c", None, 2, &[tag("k", "2")]).await.unwrap();
    assert_eq!(next_change(&mut changes).await, Change::Tagged("c".to_owned(), 2));
    // There is no such event, so nothing is announced.
    let _none = store.add_dcb_tags("c", None, 7, &[tag("k", "2")]).await;
    let _none = store.remove_dcb_tags("c", None, 7, &[tag("k", "2")]).await;
    // Refused, as the caller leads no longer.
    let refused = store.add_dcb_tags("c", Some(9), 1, &[tag("k", "2")]).await;
    assert!(matches!(refused, Err(Error::NotLeader { .. })), "{refused:?}");
    store.remove_dcb_tags("c", None, 0, &[tag("k", "1")]).await.unwrap();
    assert_eq!(next_change(&mut changes).await, Change::Tagged("c".to_owned(), 0));
}

fn stream_of(segments: i32) -> StreamDefinition {
    StreamDefinition {
        stream_id: "s".to_owned(),
        name: "stream".to_owned(),
        segments,
        policy: "p".to_owned(),
        policy_parameters: vec!["x".to_owned()],
        filter: String::new(),
        selection: None,
    }
}

/// Returns the numbers of the segments a connection holds.
fn numbers(assignment: &Assignment) -> Vec<i32> {
    assignment.held.iter().map(|claimed| claimed.segment).collect()
}

/// Connects to the stream `s`, which has no selection.
async fn connect(store: &Store, connection: &str, client: &str) {
    let connected = store.connect_to_stream("c", "s", connection, client, None).await;
    connected.unwrap();
}

async fn the_segments_of_a_stream_are_shared_by_its_connections(subject: Subject) {
    let store = subject.store().await;
    let definition = stream_of(3);
    assert!(store.create_stream("c", &definition, -1).await.unwrap());
    assert!(!store.create_stream("c", &definition, -1).await.unwrap());
    let other_policy = StreamDefinition {
        policy: "q".to_owned(),
        ..definition.clone()
    };
    assert!(matches!(
        store.create_stream("c", &other_policy, -1).await,
        Err(Error::StreamConflict { .. })
    ));
    assert_eq!(store.stream("c", "s").await.unwrap(), Some(definition));
    // What the clients of the stream are sent and confirm.
    let events = vec![event("e", &[]); 42];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();

    connect(&store, "one", "client-1").await;
    let alone = store
        .rebalance_stream("c", "s", "one", &[], &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(alone.held.len(), 3);
    connect(&store, "two", "client-2").await;
    let given_up = store
        .rebalance_stream("c", "s", "one", &[], &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(numbers(&given_up), [0, 1]);
    let taken = store
        .rebalance_stream("c", "s", "two", &[], &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(numbers(&taken), [2]);

    store.confirm_stream_position("c", "s", "two", 2, 0, 41).await.unwrap();
    store
        .report_stream_error("c", "s", "two", 2, 0, "broken")
        .await
        .unwrap();
    let (_, statuses) = store.streams("c").await.unwrap().remove(0);
    assert_eq!(statuses[2].position, 41);
    assert_eq!(
        (statuses[2].client_id.as_str(), statuses[2].error.as_str()),
        ("client-2", "broken")
    );

    // A reset begins every segment anew, with the connection that has it.
    store.reset_stream("c", "s", 7).await.unwrap();
    store.rebalance_stream("c", "s", "one", &[], &[]).await.unwrap();
    let reset = store
        .rebalance_stream("c", "s", "two", &[], &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reset.held[0].segment, 2);
    assert_eq!(reset.held[0].position, 7);
    assert_eq!(reset.held[0].replay_until, 41);
    assert_eq!(reset.held[0].epoch, 1);

    // What was confirmed of the delivery before the reset does not undo it.
    let position = async || store.streams("c").await.unwrap().remove(0).1[2].position;
    store.confirm_stream_position("c", "s", "two", 2, 0, 41).await.unwrap();
    assert_eq!(position().await, 7);
    store.confirm_stream_position("c", "s", "two", 2, 1, 8).await.unwrap();
    assert_eq!(position().await, 8);

    store.update_stream("c", "s", Some(2), Some("renamed")).await.unwrap();
    let (definition, statuses) = store.streams("c").await.unwrap().remove(0);
    assert_eq!(
        (definition.name.as_str(), definition.segments, statuses.len()),
        ("renamed", 2, 2)
    );
    // Its segments hold other events than those of the same number before.
    let divided = store
        .rebalance_stream("c", "s", "one", &[], &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(divided.segments, 2);
    assert_eq!(divided.held[0].epoch, 2);

    assert!(store.renew_stream_connection("two").await.unwrap());
    store.disconnect_from_stream("c", "s", "two").await.unwrap();
    assert!(!store.renew_stream_connection("two").await.unwrap());
    assert!(
        store
            .rebalance_stream("c", "s", "two", &[], &[])
            .await
            .unwrap()
            .is_none()
    );
    store.delete_stream("c", "s").await.unwrap();
    assert!(
        store
            .rebalance_stream("c", "s", "one", &[], &[])
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.update_stream("c", "s", None, None).await,
        Err(Error::UnknownStream(_))
    ));
}

/// A segment whose client still has events of it stays with its connection until the client is
/// done, so that two clients are not at the same events.
async fn a_segment_is_handed_on_once_its_client_is_done(subject: Subject) {
    let store = subject.store().await;
    let definition = stream_of(4);
    store.create_stream("c", &definition, -1).await.unwrap();
    let events = vec![event("e", &[]); 6];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    let held = async |connection: &str, unconfirmed: &[i32]| {
        let assignment = store.rebalance_stream("c", "s", connection, unconfirmed, &[]).await;
        let assignment = assignment.unwrap();
        numbers(&assignment.unwrap())
    };
    connect(&store, "one", "client-1").await;
    assert_eq!(held("one", &[]).await, [0, 1, 2, 3]);
    connect(&store, "two", "client-2").await;
    assert_eq!(held("one", &[0, 3]).await, [0, 1]);
    assert_eq!(held("two", &[]).await, [2], "the client of `one` is still at segment 3");
    // It gives up no more in its place, and what its client confirms meanwhile counts.
    assert_eq!(held("one", &[0, 3]).await, [0, 1]);
    store.confirm_stream_position("c", "s", "one", 3, 0, 5).await.unwrap();

    // Only a segment that is to be given up is released.
    store.release_stream_segment("c", "s", "one", 0).await.unwrap();
    store.release_stream_segment("c", "s", "two", 3).await.unwrap();
    assert_eq!(held("two", &[]).await, [2]);
    store.release_stream_segment("c", "s", "one", 3).await.unwrap();
    assert_eq!(held("two", &[]).await, [2, 3]);
    assert_eq!(held("one", &[0]).await, [0, 1]);
    let (_, statuses) = store.streams("c").await.unwrap().remove(0);
    assert_eq!(statuses[3].position, 5);

    // A connection that leaves is not waited for.
    store.disconnect_from_stream("c", "s", "two").await.unwrap();
    assert_eq!(held("one", &[0]).await, [0, 1, 2, 3]);
    connect(&store, "three", "client-3").await;
    let kept = held("one", &[0, 1, 2, 3]).await.len();
    assert_eq!(held("three", &[]).await.len(), 0);
    store.disconnect_from_stream("c", "s", "one").await.unwrap();
    assert_eq!(kept, 2);
    assert_eq!(held("three", &[]).await, [0, 1, 2, 3]);
}

/// A database that failed may come back without its last commits. A stream then goes on from
/// what is confirmed of the events there are, and not from those that were lost.
async fn a_segment_begins_anew_when_the_events_that_were_read_for_it_are_gone(subject: Subject) {
    let store = subject.store().await;
    let definition = stream_of(2);
    store.create_stream("c", &definition, -1).await.unwrap();
    let events = vec![event("e", &[]); 5];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    connect(&store, "one", "client-1").await;
    let look = async |read: &[(i32, i64, i64)]| {
        let read: Vec<ReadTo> = read
            .iter()
            .map(|(segment, epoch, token)| ReadTo {
                segment: *segment,
                epoch: *epoch,
                token: *token,
            })
            .collect();
        let assignment = store.rebalance_stream("c", "s", "one", &[], &read).await.unwrap();
        let held = assignment.unwrap().held.into_iter();
        held.map(|claimed| (claimed.epoch, claimed.position))
            .collect::<Vec<_>>()
    };
    assert_eq!(look(&[]).await, [(0, -1), (0, -1)]);
    store.confirm_stream_position("c", "s", "one", 0, 0, 2).await.unwrap();
    assert_eq!(look(&[(0, 0, 4), (1, 0, 4)]).await, [(0, 2), (0, -1)]);

    // The client was sent events up to 7, of which there are five.
    store.confirm_stream_position("c", "s", "one", 0, 0, 7).await.unwrap();
    assert_eq!(look(&[(0, 0, 7), (1, 0, 4)]).await, [(1, 2), (0, -1)]);
    // It is told once, and what it goes on with counts again.
    store.confirm_stream_position("c", "s", "one", 0, 0, 3).await.unwrap();
    assert_eq!(look(&[]).await, [(1, 2), (0, -1)]);
    store.confirm_stream_position("c", "s", "one", 0, 1, 3).await.unwrap();
    assert_eq!(look(&[(0, 1, 4)]).await, [(1, 3), (0, -1)]);

    // A reset that the database lost as well had raised the epoch, and so had the claim of one
    // that is nobody's by what the database has.
    assert_eq!(look(&[(1, 1, 7)]).await, [(1, 3), (2, -1)]);
    // What the client is still told is closed was read for a delivery that is over.
    assert_eq!(look(&[(1, 1, 7)]).await, [(1, 3), (2, -1)]);
    store.disconnect_from_stream("c", "s", "one").await.unwrap();
    connect(&store, "one", "client-1").await;
    assert_eq!(look(&[(0, 1, 7)]).await, [(2, 3), (2, -1)]);
}

/// What a subscription of Lamport's own protocol selects changes while its consumers are at
/// work. An event that only the new selection has must not be passed over by what they confirm
/// of the old one.
async fn a_stream_changes_its_selection_if_it_is_the_one_the_caller_saw(subject: Subject) {
    let store = subject.store().await;
    let definition = StreamDefinition {
        filter: "old".to_owned(),
        selection: Some(vec![1]),
        ..stream_of(2)
    };
    store.create_stream("c", &definition, -1).await.unwrap();
    assert_eq!(store.stream("c", "s").await.unwrap(), Some(definition));
    let events = vec![event("e", &[]); 9];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    store
        .connect_to_stream("c", "s", "one", "client-1", Some(&[1]))
        .await
        .unwrap();
    let look = async |connection: &str| {
        let assignment = store.rebalance_stream("c", "s", connection, &[0], &[]).await.unwrap();
        let assignment = assignment.unwrap();
        let held = assignment.held.iter();
        let held: Vec<_> = held.map(|claimed| (claimed.epoch, claimed.position)).collect();
        (assignment.selection, held)
    };
    let confirm = async |connection: &str, epoch: i64, position: i64| {
        let stored = store.confirm_stream_position("c", "s", connection, 0, epoch, position);
        stored.await.unwrap()
    };
    let change = |expected, selection, segments| SelectionChange {
        expected,
        selection,
        filter: "new",
        segments,
    };
    assert_eq!(look("one").await, (Some(vec![1]), vec![(0, -1), (0, -1)]));
    assert!(confirm("one", 0, 3).await);

    let late = change(&[7], &[2], Some(5));
    assert!(!store.change_selection("c", "s", late).await.unwrap());
    assert_eq!(look("one").await, (Some(vec![1]), vec![(0, 3), (0, -1)]));

    let first = change(&[1], &[2], None);
    assert!(store.change_selection("c", "s", first).await.unwrap());
    let (stored, _) = store.streams("c").await.unwrap().remove(0);
    assert_eq!((stored.selection, stored.filter.as_str()), (Some(vec![2]), "new"));
    assert!(!confirm("one", 0, 5).await, "it is of an event of the old selection");

    // Who serves the old one has no share any more, and leaves the segment that nothing is under
    // way of at once.
    store
        .connect_to_stream("c", "s", "two", "client-2", Some(&[2]))
        .await
        .unwrap();
    assert_eq!(look("two").await, (Some(vec![2]), vec![]));
    assert_eq!(look("one").await, (Some(vec![2]), vec![]));
    assert_eq!(look("two").await, (Some(vec![2]), vec![(1, -1)]));
    store.release_stream_segment("c", "s", "one", 0).await.unwrap();
    assert_eq!(look("two").await, (Some(vec![2]), vec![(1, 3), (1, -1)]));
    assert_eq!(look("one").await, (Some(vec![2]), vec![]));
    assert!(confirm("two", 1, 5).await);

    // The same selection again leaves what is under way alone.
    assert!(
        store
            .change_selection("c", "s", change(&[2], &[2], None))
            .await
            .unwrap()
    );
    assert!(confirm("two", 1, 6).await);

    // With another number of segments, all start again from the lowest position.
    let divided = change(&[2], &[3], Some(3));
    assert!(store.change_selection("c", "s", divided).await.unwrap());
    store
        .connect_to_stream("c", "s", "three", "client-3", Some(&[3]))
        .await
        .unwrap();
    let (selection, held) = look("three").await;
    assert_eq!((selection, held.len()), (Some(vec![3]), 3));
    let anew = held.iter().all(|(epoch, position)| *epoch > 1 && *position == -1);
    assert!(anew, "{held:?}");

    // What no frontend gave a selection has none to change.
    let other = StreamDefinition {
        stream_id: "t".to_owned(),
        ..stream_of(1)
    };
    store.create_stream("c", &other, -1).await.unwrap();
    assert!(!store.change_selection("c", "t", change(&[], &[2], None)).await.unwrap());
    let unknown = store.change_selection("c", "u", change(&[], &[2], None)).await;
    assert!(matches!(unknown, Err(Error::UnknownStream(_))));
}

/// What the caller looked up before may be of an earlier context of the name. Started beyond the
/// head, a subscription would pass over every event up to there.
async fn a_stream_with_a_selection_starts_no_later_than_at_the_head(subject: Subject) {
    let store = subject.store().await;
    let events = vec![event("e", &[]); 3];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    let definition = StreamDefinition {
        selection: Some(vec![1]),
        ..stream_of(1)
    };
    let ahead = store.create_stream("c", &definition, 3).await;
    assert!(
        matches!(ahead, Err(Error::StartAhead { next: 4, head: 3 })),
        "{ahead:?}"
    );
    assert_eq!(store.stream("c", "s").await.unwrap(), None);
    assert!(store.create_stream("c", &definition, 2).await.unwrap());
    let ahead = store.reset_stream("c", "s", 3).await;
    assert!(
        matches!(ahead, Err(Error::StartAhead { next: 4, head: 3 })),
        "{ahead:?}"
    );
    store.reset_stream("c", "s", -1).await.unwrap();
    store.reset_stream("c", "s", 2).await.unwrap();
    let (_, segments) = store.streams("c").await.unwrap().remove(0);
    assert_eq!(segments[0].position, 2);
}

/// An event that comes again is told from one that is to be handled anew by the stream it is
/// of and how often that was reset, which a claim says with the position it goes on from.
async fn a_claim_says_which_stream_it_is_of_and_how_often_that_was_reset(subject: Subject) {
    let store = subject.store().await;
    let claim = async |connection: &str| {
        let assignment = store.rebalance_stream("c", "s", connection, &[], &[]).await.unwrap();
        let assignment = assignment.unwrap();
        (assignment.incarnation, assignment.resets, assignment.held[0].position)
    };
    store.create_stream("c", &stream_of(1), 4).await.unwrap();
    connect(&store, "one", "client-1").await;
    let (first, resets, position) = claim("one").await;
    assert_eq!((resets, position), (0, 4));
    store.reset_stream("c", "s", 2).await.unwrap();
    store.reset_stream("c", "s", 1).await.unwrap();
    assert_eq!(claim("one").await, (first, 2, 1));
    store.update_stream("c", "s", Some(3), None).await.unwrap();
    assert_eq!(claim("one").await, (first, 2, 1), "another division is no reset");

    store.delete_stream("c", "s").await.unwrap();
    store.create_stream("c", &stream_of(1), 4).await.unwrap();
    connect(&store, "two", "client-1").await;
    let (second, resets, _) = claim("two").await;
    assert_ne!(second, first);
    assert_eq!(resets, 0);
}

async fn a_rebalancing_run_that_is_not_finished_is_due_again(subject: Subject) {
    let store = subject.store().await;
    let processor = [("p".to_owned(), "t".to_owned())];
    let claim = async |lease_seconds| store.claim_due_balances(lease_seconds).await.unwrap().pop();
    let claimed = async |lease_seconds| store.claim_due_balances(lease_seconds).await.unwrap().len();
    store
        .set_balancing_strategy("c", "p", "t", "threadNumber")
        .await
        .unwrap();
    assert_eq!(claimed(60.0).await, 0);

    store.schedule_balances("c", &processor, 0.0).await.unwrap();
    let late = claim(0.0).await.expect("the run is due");
    let again = claim(60.0)
        .await
        .expect("the node that took it did not finish it in time");
    assert_eq!(claimed(60.0).await, 0, "the run is under way");

    // What changes during a run is balanced after it.
    store.schedule_balances("c", &processor, 0.0).await.unwrap();
    assert_eq!(claimed(60.0).await, 0);
    store.finish_balance(&late).await.unwrap();
    assert_eq!(claimed(60.0).await, 0, "the run is another node's by now");
    store.finish_balance(&again).await.unwrap();
    let after = claim(60.0).await.expect("the change is due");
    store.finish_balance(&after).await.unwrap();
    assert_eq!(claimed(60.0).await, 0);

    // A run that is made again leaves a change that is due later where it is.
    store.schedule_balances("c", &processor, 0.0).await.unwrap();
    assert_eq!(claimed(0.0).await, 1);
    store.schedule_balances("c", &processor, 60.0).await.unwrap();
    assert_eq!(claimed(0.0).await, 1);
    let last = claim(60.0).await.expect("the run is made again");
    store.finish_balance(&last).await.unwrap();
    assert_eq!(claimed(60.0).await, 0);
}

async fn instructions_reach_their_connection_and_answers_come_back(subject: Subject) {
    let store = subject.store().await;
    let mut changes = store.changes().await.unwrap();
    let client = PlatformClient {
        id: "conn",
        context: "c",
        client_id: "client",
        component: "app",
        version: "1",
        node: "node",
    };
    store.register_platform_client(&client).await.unwrap();
    let report = ProcessorReport {
        processor: "p",
        token_store: "t",
        info: b"status",
    };
    let refreshed = store.report_processors("conn", &[report]).await.unwrap();
    assert!(refreshed.registered && !refreshed.instructions_waiting);
    let instances = store.processor_instances(Some("c")).await.unwrap();
    assert_eq!(
        (instances.len(), instances[0].info.as_slice()),
        (1, b"status".as_slice())
    );

    let instruction = |id: &str, awaited| NewInstruction {
        instruction_id: id.to_owned(),
        stream_id: "conn".to_owned(),
        body: id.as_bytes().to_vec(),
        awaited,
    };
    store
        .send_instructions(&[instruction("i", true), instruction("j", false)])
        .await
        .unwrap();
    assert_eq!(next_change(&mut changes).await, Change::Instruction("conn".to_owned()));
    assert!(store.report_processors("conn", &[]).await.unwrap().instructions_waiting);
    let taken = store.take_instructions("conn").await.unwrap();
    assert_eq!(
        taken
            .iter()
            .map(|taken| taken.instruction_id.as_str())
            .collect::<Vec<_>>(),
        ["i", "j"]
    );
    assert_eq!(store.take_instructions("conn").await.unwrap().len(), 0);

    assert_eq!(
        store.instruction_outcomes("i").await.unwrap(),
        [("conn".to_owned(), None)]
    );
    let failure = Outcome::Failure {
        code: "code".to_owned(),
        message: "message".to_owned(),
    };
    store.record_instruction_outcome("i", "conn", &failure).await.unwrap();
    store
        .record_instruction_outcome("i", "conn", &Outcome::Success)
        .await
        .unwrap();
    assert_eq!(
        next_change(&mut changes).await,
        Change::InstructionResult("i".to_owned())
    );
    assert_eq!(
        store.instruction_outcomes("i").await.unwrap(),
        [("conn".to_owned(), Some(failure))]
    );
    store.forget_instruction("i").await.unwrap();
    assert_eq!(store.instruction_outcomes("i").await.unwrap().len(), 0);

    store.register_node("node", "localhost", 8124, 9024).await.unwrap();
    let load = store.client_load("c", "app").await.unwrap();
    assert_eq!((load.len(), load[0].clients), (1, 1));
    assert_eq!(store.application_loads("node").await.unwrap()[0].clients, 1);
    assert_eq!(
        store.client_of("node", "c", "app").await.unwrap().as_deref(),
        Some("conn")
    );

    store
        .set_balancing_strategy("c", "p", "t", "threadNumber")
        .await
        .unwrap();
    assert!(matches!(
        store.set_balancing_strategy("x", "p", "t", "threadNumber").await,
        Err(Error::UnknownContext(_))
    ));
    store.send_instructions(&[instruction("k", true)]).await.unwrap();
    store.remove_platform_client("conn", 0.0).await.unwrap();
    let due = store.claim_due_balances(60.0).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(store.claim_due_balances(60.0).await.unwrap().len(), 0);
    assert_eq!(store.processor_instances(None).await.unwrap().len(), 0);
    assert!(!store.report_processors("conn", &[]).await.unwrap().registered);
    assert_eq!(store.balancing_strategies(None).await.unwrap().len(), 1);
}

/// One client's failure ends an operation. What the other connections have not taken by then still
/// reaches their clients.
async fn an_instruction_not_taken_yet_outlives_its_operation(subject: Subject) {
    let store = subject.store().await;
    for id in ["answering", "waited for", "told only"] {
        let client = PlatformClient {
            id,
            context: "c",
            client_id: id,
            component: "app",
            version: "1",
            node: "node",
        };
        store.register_platform_client(&client).await.unwrap();
    }
    let instruction = |stream_id: &str, awaited| NewInstruction {
        instruction_id: "i".to_owned(),
        stream_id: stream_id.to_owned(),
        body: Vec::new(),
        awaited,
    };
    store
        .send_instructions(&[
            instruction("answering", true),
            instruction("waited for", true),
            instruction("told only", false),
        ])
        .await
        .unwrap();
    assert_eq!(store.take_instructions("answering").await.unwrap().len(), 1);

    store.forget_instruction("i").await.unwrap();

    for id in ["waited for", "told only"] {
        assert_eq!(store.take_instructions(id).await.unwrap().len(), 1, "{id}");
    }
}

/// Tags are read by the sequences of their events, whether those lie close together, as a
/// stream reads them, or far apart, as an aggregate's do.
async fn the_tags_of_events_far_apart_and_close_together_are_read(subject: Subject) {
    let store = subject.store().await;
    let events = (0..60)
        .map(|index| match index {
            0 | 30 | 59 => event("tagged", &[tag("k", &index.to_string()), tag("aggregate", "a")]),
            _ => event("plain", &[]),
        })
        .collect();
    store.append_dcb_events("c", None, None, None, events).await.unwrap();

    assert_eq!(
        store.dcb_tags_of("c", &[59, 0]).await.unwrap(),
        [
            (0, tag("k", "0")),
            (0, tag("aggregate", "a")),
            (59, tag("k", "59")),
            (59, tag("aggregate", "a"))
        ]
    );
    assert_eq!(
        store.dcb_tags_of("c", &[29, 30, 31]).await.unwrap(),
        [(30, tag("k", "30")), (30, tag("aggregate", "a"))]
    );
    let aggregate = [Criterion {
        names: Vec::new(),
        tags: vec![tag("aggregate", "a")],
    }];
    let read = store
        .read_dcb_events_tagged("c", 0, 60, &aggregate, 10)
        .await
        .unwrap()
        .events;
    assert_eq!(read.iter().map(|event| event.position).collect::<Vec<_>>(), [0, 30, 59]);
    assert_eq!(read[1].tags, Some(vec![tag("k", "30"), tag("aggregate", "a")]));
    assert_eq!(read[1].body, b"tagged");
}

/// With appends confirmed before they are flushed, the store works as it does otherwise.
async fn a_store_that_does_not_wait_for_the_disk_stores_and_reads_as_ever(subject: Subject) {
    let store = subject.open().await.with_durability(Durability::Deferred);
    assert!(store.create_context("c").await.unwrap());
    for round in 0..3 {
        let appended = store
            .append_dcb_events("c", None, None, None, vec![event("a", &[tag("k", "v")])])
            .await
            .unwrap();
        assert_eq!(appended.first_sequence, round);
    }
    assert_eq!(store.next_position("c").await.unwrap(), 3);
    assert_eq!(store.dcb_tags("c", 2).await.unwrap(), [tag("k", "v")]);
}

async fn events_matching_either_of_two_tag_pairs_are_read_page_by_page(subject: Subject) {
    let store = subject.store().await;
    let (first, second) = ([tag("a", "1"), tag("b", "1")], [tag("c", "1"), tag("d", "1")]);
    let events: Vec<NewDcbEvent> = (0..200)
        .map(|index| event("e", if index % 2 == 0 { &first } else { &second }))
        .collect();
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    let criteria = [
        Criterion {
            names: Vec::new(),
            tags: first.to_vec(),
        },
        Criterion {
            names: Vec::new(),
            tags: second.to_vec(),
        },
    ];
    let mut read = Vec::new();
    let mut from = 0;
    loop {
        let page = store
            .read_dcb_events("c", from, 200, &criteria, 32)
            .await
            .unwrap()
            .events;
        let Some(last) = page.last() else { break };
        from = last.position + 1;
        read.extend(page.iter().map(|event| event.position));
    }
    assert_eq!(read, (0..200).collect::<Vec<_>>());
}
/// Every read that streams following the head make, of the events of `c` up to `end` and a
/// little past it, written out to be compared.
async fn every_read(store: &Store, end: i64) -> Vec<String> {
    let mut reads = Vec::new();
    for from in 0..=end + 1 {
        for criteria in &selections() {
            for limit in [1, 2, 100] {
                for before in [from, end - 1, end, i64::MAX] {
                    let plain = store.read_dcb_events("c", from, before, criteria, limit).await;
                    let tagged = store.read_dcb_events_tagged("c", from, before, criteria, limit).await;
                    reads.push(format!("{from} {before} {criteria:?} {limit}: {plain:?} {tagged:?}"));
                }
                for tags in [false, true] {
                    let read = store.read_dcb_head_and_events("c", from, criteria, limit, tags).await;
                    reads.push(format!("{from} head {criteria:?} {limit} {tags}: {read:?}"));
                    let newest = store.read_dcb_events_backward("c", from, criteria, limit, tags).await;
                    reads.push(format!("{from} newest {criteria:?} {limit} {tags}: {newest:?}"));
                }
            }
        }
        let sequences: Vec<i64> = (from..=end).collect();
        reads.push(format!("{from} tags: {:?}", store.dcb_tags_of("c", &sequences).await));
    }
    reads
}

/// What streams select: everything, or by name, by tag, by both, and in several ways at once.
fn selections() -> [Vec<Criterion>; 5] {
    [
        Vec::new(),
        by_tag(tag("k", "1")),
        vec![Criterion {
            names: vec!["a".to_owned(), "c".to_owned()],
            tags: Vec::new(),
        }],
        vec![
            Criterion {
                names: vec!["b".to_owned()],
                tags: vec![tag("k", "1"), tag("x", "1")],
            },
            Criterion {
                names: Vec::new(),
                tags: vec![tag("j", "1")],
            },
        ],
        vec![Criterion::default(), by_tag(tag("k", "2")).remove(0)],
    ]
}

/// Reads `every_read` from the memory of `store`, which must hold `held` of the events of
/// `c`, and again from the database once the subscription that lets it hold them is closed,
/// and tells whether they are the same.
async fn reads_from_memory_and_database(store: &Store, changes: Changes, held: std::ops::Range<i64>, end: i64) {
    assert_eq!(store.in_memory("c"), Some(held));
    let from_memory = every_read(store, end).await;
    drop(changes);
    assert_eq!(store.in_memory("c"), None);
    let from_database = every_read(store, end).await;
    for (memory, database) in from_memory.iter().zip(&from_database) {
        assert_eq!(memory, database);
    }
    assert_eq!(from_memory.len(), from_database.len());
}

async fn the_events_appended_last_are_read_from_memory_as_from_the_database(subject: Subject) {
    let store = subject.store().await;
    let changes = store.changes().await.unwrap();
    // Before anything is appended, the ring starts at the first append.
    store
        .append_dcb_events(
            "c",
            None,
            None,
            None,
            vec![
                event("a", &[tag("k", "1"), tag("k", "1"), tag("j", "1")]),
                event("b", &[tag("k", "1"), tag("x", "1")]),
            ],
        )
        .await
        .unwrap();
    // Appends that arrive together share a transaction, a refused one among them.
    let (first, refused, last) = tokio::join!(
        store.append_dcb_events("c", None, None, None, vec![event("c", &[tag("k", "2")])]),
        store.append_dcb_events("c", None, None, Some((0, by_tag(tag("j", "1")))), vec![event("x", &[])]),
        store.append_dcb_events(
            "c",
            None,
            None,
            None,
            vec![event("a", &[]), event("b", &[tag("k", "1")])]
        ),
    );
    first.unwrap();
    last.unwrap();
    assert!(matches!(refused, Err(Error::ConditionNotMet)));
    // Made again under its receipt, an append is answered from the receipt, not stored.
    store
        .append_dcb_events("c", None, Some("r"), None, vec![event("c", &[tag("j", "1")])])
        .await
        .unwrap();
    store
        .append_dcb_events("c", None, Some("r"), None, vec![event("c", &[tag("j", "1")])])
        .await
        .unwrap();
    reads_from_memory_and_database(&store, changes, 0..6, 6).await;

    // A tag changed on a stored event: memory forgets it and what lies before it.
    let changes = store.changes().await.unwrap();
    store
        .append_dcb_events(
            "c",
            None,
            None,
            None,
            vec![
                event("a", &[tag("k", "1")]),
                event("b", &[tag("j", "1")]),
                event("c", &[]),
            ],
        )
        .await
        .unwrap();
    assert_eq!(store.in_memory("c"), Some(6..9));
    store
        .add_dcb_tags("c", None, 6, &[tag("x", "1"), tag("k", "2")])
        .await
        .unwrap();
    assert_eq!(store.in_memory("c"), Some(7..9));
    store.remove_dcb_tags("c", None, 7, &[tag("j", "1")]).await.unwrap();
    store
        .append_dcb_events("c", None, None, None, vec![event("b", &[tag("k", "1"), tag("x", "1")])])
        .await
        .unwrap();
    reads_from_memory_and_database(&store, changes, 8..10, 10).await;

    // A new term starts memory again, from the term's first append.
    let mut changes = store.changes().await.unwrap();
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &[tag("k", "1")])])
        .await
        .unwrap();
    assert_eq!(store.in_memory("c"), Some(10..11));
    let mut session = store.leader_session("node", Duration::from_secs(5)).await.unwrap();
    let epoch = session.try_lead("c", "http://node").await.unwrap().unwrap();
    loop {
        if let Change::Leader(_) = next_change(&mut changes).await {
            break;
        }
    }
    assert_eq!(store.in_memory("c"), None);
    store
        .append_dcb_events("c", Some(epoch), None, None, vec![event("c", &[tag("j", "1")])])
        .await
        .unwrap();
    store
        .append_dcb_events("c", Some(epoch), None, None, vec![event("b", &[tag("k", "1")])])
        .await
        .unwrap();
    reads_from_memory_and_database(&store, changes, 11..13, 13).await;
    session.close().await.unwrap();
}

/// Reads the events of `c` that carry `tag` from `from`, at most `limit` of them, without
/// their tags, as a source does: the head, and each event's position and body.
async fn sourced(store: &Store, tag: Tag, from: i64, limit: i64) -> (i64, Vec<(i64, String)>) {
    let (head, page) = store
        .read_dcb_head_and_events("c", from, &by_tag(tag), limit, false)
        .await
        .unwrap();
    let events = page
        .events
        .into_iter()
        .map(|stored| {
            assert_eq!(stored.tags, None);
            (stored.position, String::from_utf8(stored.body).unwrap())
        })
        .collect();
    (head, events)
}

fn bodies(events: &[(i64, &str)]) -> Vec<(i64, String)> {
    events
        .iter()
        .map(|(position, body)| (*position, (*body).to_owned()))
        .collect()
}

/// Reads the same tagged events of `c` again and again while events are appended and tags
/// are added and removed in between, and checks each read against what the database holds.
async fn read_again_while_the_context_changes(store: &Store) {
    let k = || tag("k", "1");
    let events = vec![event("a", &[k()]), event("b", &[tag("k", "2")]), event("c", &[k()])];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    assert_eq!(sourced(store, k(), 0, 10).await, (3, bodies(&[(0, "a"), (2, "c")])));
    assert_eq!(sourced(store, k(), 0, 10).await, (3, bodies(&[(0, "a"), (2, "c")])));

    let events = vec![event("d", &[k()]), event("e", &[tag("k", "2")])];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    let with_d = bodies(&[(0, "a"), (2, "c"), (3, "d")]);
    assert_eq!(sourced(store, k(), 0, 10).await, (5, with_d));

    // An event read before under other criteria is given the tag, and one loses it.
    store.add_dcb_tags("c", None, 1, &[k()]).await.unwrap();
    let with_b = bodies(&[(0, "a"), (1, "b"), (2, "c"), (3, "d")]);
    assert_eq!(sourced(store, k(), 0, 10).await, (5, with_b));
    store.remove_dcb_tags("c", None, 2, &[k()]).await.unwrap();
    let without_c = bodies(&[(0, "a"), (1, "b"), (3, "d")]);
    assert_eq!(sourced(store, k(), 0, 10).await, (5, without_c.clone()));

    // From a later position, and cut off by the limit.
    assert_eq!(sourced(store, k(), 2, 10).await, (5, bodies(&[(3, "d")])));
    assert_eq!(sourced(store, k(), 0, 2).await, (5, bodies(&[(0, "a"), (1, "b")])));
    assert_eq!(sourced(store, k(), 0, 10).await, (5, without_c));
}

/// A read of tagged events returns what the database holds at that moment, however often
/// the same criteria were read before and whatever was appended and tagged since. On
/// PostgreSQL the bodies read before come from the node's memory.
async fn tagged_events_read_again_are_those_the_database_holds_now(subject: Subject) {
    let store = subject.store().await;
    read_again_while_the_context_changes(&store).await;

    let usage = store.event_cache_usage();
    if matches!(subject.database, Database::Postgres { .. }) {
        // Three bodies came with a first read of theirs, one was read by its position when
        // its event was given the tag, and every other body was in memory.
        assert_eq!((usage.held, usage.read, usage.missed), (16, 3, 1));
        assert!(usage.bytes > 0);
    } else {
        assert_eq!(usage, EventCacheUsage::default());
    }
}

/// A context made anew under the name of a deleted one is read without anything the node
/// kept of the old one.
async fn a_context_made_anew_is_read_without_what_was_kept_of_the_old_one(subject: Subject) {
    let store = subject.store().await;
    let k = || tag("k", "1");
    let events = vec![event("a", &[k()]), event("b", &[k()])];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    assert_eq!(sourced(&store, k(), 0, 10).await, (2, bodies(&[(0, "a"), (1, "b")])));

    assert!(store.delete_context("c").await.unwrap());
    assert!(matches!(
        store.read_dcb_head_and_events("c", 0, &by_tag(k()), 10, false).await,
        Err(Error::UnknownContext(_))
    ));
    assert!(store.create_context("c").await.unwrap());
    assert_eq!(sourced(&store, k(), 0, 10).await, (0, Vec::new()));
    store
        .append_dcb_events("c", None, None, None, vec![event("x", &[k()])])
        .await
        .unwrap();
    assert_eq!(sourced(&store, k(), 0, 10).await, (1, bodies(&[(0, "x")])));
    assert_eq!(sourced(&store, k(), 0, 10).await, (1, bodies(&[(0, "x")])));
}

fn handler(connection: &str, kind: HandlerKind, name: &str, load: i32) -> HandlerRecord {
    HandlerRecord {
        connection: connection.to_owned(),
        kind,
        context: "c".to_owned(),
        name: name.to_owned(),
        client_id: format!("client-of-{connection}"),
        component: "app".to_owned(),
        load,
    }
}

async fn the_handlers_of_a_context_are_listed_whatever_node_they_are_connected_to(subject: Subject) {
    let store = subject.open().await;
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    store.register_node("two", "localhost", 8125, 9025).await.unwrap();
    let at = |node: &str, handler: &HandlerRecord| HandlerElsewhere {
        node: node.to_owned(),
        endpoint: format!("http://{node}"),
        handler: handler.clone(),
    };
    let query = handler("k-1", HandlerKind::Query, "a", 0);
    let place = handler("k-1", HandlerKind::Command, "place", 100);
    let also = handler("k-2", HandlerKind::Command, "place", 50);
    let cancel = handler("k-2", HandlerKind::Command, "cancel", 100);
    let another = HandlerRecord {
        context: "d".to_owned(),
        ..handler("k-3", HandlerKind::Command, "place", 100)
    };
    store
        .publish_handlers("one", "http://one", &[query.clone(), place.clone(), another])
        .await
        .unwrap();
    store
        .publish_handlers("two", "http://two", &[also.clone(), cancel.clone()])
        .await
        .unwrap();
    assert_eq!(
        store.handlers("c").await.unwrap(),
        [
            at("two", &cancel),
            at("one", &place),
            at("two", &also),
            at("one", &query)
        ]
    );
    assert_eq!(store.handlers("nowhere").await.unwrap(), []);
    store.remove_node("one").await.unwrap();
    assert_eq!(
        store.handlers("c").await.unwrap(),
        [at("two", &cancel), at("two", &also)]
    );
}

async fn handlers_are_known_to_the_other_nodes_while_their_node_lives(subject: Subject) {
    let store = subject.open().await;
    let mut changes = store.changes().await.unwrap();
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    store.register_node("two", "localhost", 8125, 9025).await.unwrap();
    let elsewhere = |handler: &HandlerRecord| HandlerElsewhere {
        node: "one".to_owned(),
        endpoint: "http://one:8124".to_owned(),
        handler: handler.clone(),
    };
    // One name is subscribed to as a command and as a query apart.
    let command = handler("k-1", HandlerKind::Command, "place", 100);
    let query = handler("k-1", HandlerKind::Query, "place", 0);
    let other = handler("k-2", HandlerKind::Command, "place", 50);
    let all = [command.clone(), query.clone(), other.clone()];

    store.publish_handlers("one", "http://one:8124", &all).await.unwrap();
    assert_eq!(
        store.handlers_elsewhere("two").await.unwrap(),
        [elsewhere(&command), elsewhere(&query), elsewhere(&other)]
    );
    assert_eq!(next_change(&mut changes).await, Change::Handlers("one".to_owned()));
    // A node is not told of its own.
    assert_eq!(store.handlers_elsewhere("one").await.unwrap(), []);

    // Publishing the same again is not announced, nor is having none before and after: the
    // next change is that of the last of these.
    store.publish_handlers("one", "http://one:8124", &all).await.unwrap();
    store.publish_handlers("two", "http://two:8125", &[]).await.unwrap();
    let heavier = HandlerRecord { load: 200, ..command };
    let left = std::slice::from_ref(&heavier);
    store.publish_handlers("one", "http://one:8124", left).await.unwrap();
    assert_eq!(store.handlers_elsewhere("two").await.unwrap(), [elsewhere(&heavier)]);
    assert_eq!(next_change(&mut changes).await, Change::Handlers("one".to_owned()));

    // A node that is not registered is not there to be sent anything.
    store.remove_node("one").await.unwrap();
    assert_eq!(store.handlers_elsewhere("two").await.unwrap(), []);
    // Back again, it is where it was until it publishes anew.
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    assert_eq!(store.handlers_elsewhere("two").await.unwrap(), [elsewhere(&heavier)]);
    store.publish_handlers("one", "http://one:8124", &[]).await.unwrap();
    assert_eq!(store.handlers_elsewhere("two").await.unwrap(), []);
    assert_eq!(next_change(&mut changes).await, Change::Handlers("one".to_owned()));
}

/// A container made anew has a new name, so the names of those before it would pile up.
async fn a_node_gone_for_long_is_forgotten_with_its_handlers(subject: Subject) {
    let store = subject.open().await;
    let place = |connection: &str| handler(connection, HandlerKind::Command, "place", 100);
    for node in ["gone", "here", "left"] {
        store.register_node(node, "localhost", 8124, 9024).await.unwrap();
        store
            .publish_handlers(node, "http://node", &[place(node)])
            .await
            .unwrap();
    }
    // One that stopped takes its registration with it, but may fail to take its handlers.
    store.remove_node("left").await.unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    store.register_node("here", "localhost", 8124, 9024).await.unwrap();

    assert_eq!(store.forget_nodes(Duration::from_secs(600)).await.unwrap(), 0);
    let connections = |handlers: Vec<HandlerElsewhere>| {
        let connections = handlers.into_iter().map(|handler| handler.handler.connection);
        connections.collect::<Vec<_>>()
    };
    let known = connections(store.handlers_elsewhere("asking").await.unwrap());
    assert_eq!(known, ["gone", "here"]);

    assert_eq!(store.forget_nodes(Duration::from_secs(3)).await.unwrap(), 1);
    let nodes: Vec<_> = store.nodes().await.unwrap().into_iter().map(|node| node.name).collect();
    assert_eq!(nodes, ["here"]);
    // Nodes of these names have none of the handlers that were there before.
    for node in ["gone", "left"] {
        store.register_node(node, "localhost", 8124, 9024).await.unwrap();
    }
    let known = connections(store.handlers_elsewhere("asking").await.unwrap());
    assert_eq!(known, ["here"]);
}

/// Taking a living node for gone costs a client nothing, as another node takes it, but loses
/// the commands at its handlers. So its clients go elsewhere sooner than its handlers do.
async fn a_node_that_stopped_refreshing_gets_no_clients_but_keeps_its_handlers(subject: Subject) {
    let store = subject.open().await;
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    store.register_node("two", "localhost", 8125, 9025).await.unwrap();
    for node in ["one", "two"] {
        let client = PlatformClient {
            id: node,
            context: "c",
            client_id: node,
            component: "app",
            version: "1",
            node,
        };
        store.register_platform_client(&client).await.unwrap();
    }
    let place = handler("k-1", HandlerKind::Command, "place", 100);
    store
        .publish_handlers("two", "http://two:8125", std::slice::from_ref(&place))
        .await
        .unwrap();
    let nodes = |loads: Vec<NodeLoad>| loads.into_iter().map(|load| load.node).collect::<Vec<_>>();
    assert_eq!(nodes(store.client_load("c", "app").await.unwrap()), ["one", "two"]);

    tokio::time::sleep(Duration::from_secs(6)).await;
    store.register_node("one", "localhost", 8124, 9024).await.unwrap();

    let elsewhere = store.handlers_elsewhere("one").await.unwrap();
    assert_eq!(elsewhere.len(), 1);
    assert_eq!((elsewhere[0].node.as_str(), &elsewhere[0].handler), ("two", &place));
    assert_eq!(nodes(store.client_load("c", "app").await.unwrap()), ["one"]);
    let applications = store.application_loads("one").await.unwrap();
    assert_eq!(
        applications.iter().map(|load| load.node.as_str()).collect::<Vec<_>>(),
        ["one"]
    );
}

on_every_engine!(
    a_node_that_stopped_refreshing_gets_no_clients_but_keeps_its_handlers,
    a_node_gone_for_long_is_forgotten_with_its_handlers,
    handlers_are_known_to_the_other_nodes_while_their_node_lives,
    events_matching_criteria_are_read_newest_first,
    a_context_stands_where_its_last_append_left_it,
    the_database_answers_a_ping,
    contexts_are_created_once_and_deleted_with_what_they_hold,
    a_deleted_context_is_gone_at_once_and_what_it_stored_is_reclaimed_after,
    concurrent_conditional_appends_accept_exactly_one_per_tag,
    appends_get_gap_free_positions_and_keep_their_conditions,
    concurrent_appends_to_one_context_never_share_a_position,
    an_append_made_again_under_its_receipt_is_answered_as_the_first_time,
    an_append_made_again_is_answered_although_its_own_events_break_its_condition,
    an_append_is_not_answered_from_a_deleted_context_of_the_name,
    a_command_is_recorded_once_and_answered_from_its_record,
    an_accepted_command_is_one_nodes_until_it_ends,
    accepted_commands_are_counted_by_name_until_they_end,
    the_accepted_commands_that_have_not_ended_are_listed_with_the_node_that_has_them,
    the_handlers_of_a_context_are_listed_whatever_node_they_are_connected_to,
    the_accepted_commands_a_node_gave_back_are_claimed_by_another,
    commands_are_taken_from_a_silent_node_only_by_one_that_was_not_silent_itself,
    an_append_of_a_recorded_command_is_refused_for_its_record_before_its_condition,
    an_append_of_a_recorded_command_is_refused_whatever_shares_its_transaction,
    the_events_of_a_command_are_appended_once_and_recorded_with_it,
    events_are_found_by_name_and_tags_and_read_with_their_tags,
    pages_end_by_their_size,
    an_event_holds_each_of_its_tags_once_in_the_order_given,
    tags_are_added_and_removed_and_listed_newest_first,
    the_sequence_at_a_time_is_the_last_event_not_after_it,
    snapshots_are_replaced_pruned_and_listed,
    a_leader_writes_in_its_term_and_is_fenced_out_of_the_next,
    changes_are_announced_when_they_are_committed,
    a_change_of_tags_is_announced_with_the_event_it_concerns,
    the_segments_of_a_stream_are_shared_by_its_connections,
    a_segment_is_handed_on_once_its_client_is_done,
    a_segment_begins_anew_when_the_events_that_were_read_for_it_are_gone,
    a_stream_changes_its_selection_if_it_is_the_one_the_caller_saw,
    a_claim_says_which_stream_it_is_of_and_how_often_that_was_reset,
    a_stream_with_a_selection_starts_no_later_than_at_the_head,
    instructions_reach_their_connection_and_answers_come_back,
    an_instruction_not_taken_yet_outlives_its_operation,
    a_rebalancing_run_that_is_not_finished_is_due_again,
    the_tags_of_events_far_apart_and_close_together_are_read,
    a_store_that_does_not_wait_for_the_disk_stores_and_reads_as_ever,
    events_matching_either_of_two_tag_pairs_are_read_page_by_page,
    an_append_without_events_is_refused_when_its_condition_is_not_met,
    conditions_hold_on_what_was_appended_and_tagged_since,
    the_events_appended_last_are_read_from_memory_as_from_the_database,
    tagged_events_read_again_are_those_the_database_holds_now,
    a_context_made_anew_is_read_without_what_was_kept_of_the_old_one,
);

// ---- What only Turso does ----------------------------------------------------------------

#[tokio::test]
async fn turso_a_database_in_a_file_outlives_its_store() {
    let path = std::env::temp_dir().join(format!("lamport-embedded-{}.db", std::process::id()));
    let _ignored = std::fs::remove_file(&path);
    {
        let store = Store::embedded(Some(&path)).await.unwrap();
        store.create_context("c").await.unwrap();
        store
            .append_dcb_events("c", None, None, None, vec![event("a", &[tag("k", "v")])])
            .await
            .unwrap();
    };
    let store = Store::embedded(Some(&path)).await.unwrap();
    assert_eq!(store.next_position("c").await.unwrap(), 1);
    // The file is this store's while it is open: a second one would be a second node.
    Store::embedded(Some(&path)).await.unwrap_err();
    let by_tag = Criterion {
        names: Vec::new(),
        tags: vec![tag("k", "v")],
    };
    let read = store
        .read_dcb_events_tagged("c", 0, 1, &[by_tag], 1)
        .await
        .unwrap()
        .events;
    assert_eq!(read[0].tags, Some(vec![tag("k", "v")]));
    drop(store);
    for suffix in ["", "-wal", "-shm", ".lock"] {
        let _ignored = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}

// ---- What only PostgreSQL does -----------------------------------------------------------

/// The data is the database's, not the store's: another store on the same database finds it.
#[tokio::test]
async fn postgres_a_database_outlives_its_store() {
    let subject = Subject::postgres().await;
    let first = subject.store().await;
    first
        .append_dcb_events("c", None, None, None, vec![event("a", &[tag("k", "v")])])
        .await
        .unwrap();
    drop(first);
    let store = subject.open().await;
    assert_eq!(store.next_position("c").await.unwrap(), 1);
    assert_eq!(store.dcb_tags("c", 0).await.unwrap(), [tag("k", "v")]);
}

/// Takes the last event of the context `c` back, as a database does that lost its last commit:
/// after a crash with deferred durability, or by the promotion of a replica that was behind.
async fn lose_the_last_event(subject: &Subject) {
    let Database::Postgres { url, .. } = &subject.database else {
        unreachable!("a PostgreSQL subject")
    };
    let mut database = sqlx::PgConnection::connect(url).await.unwrap();
    sqlx::raw_sql(
        "BEGIN; UPDATE contexts SET next_token = next_token - 1 WHERE name = 'c'; \
         DELETE FROM dcb_tags t USING contexts c WHERE c.name = 'c' AND t.context_id = c.id AND t.sequence >= c.next_token; \
         DELETE FROM dcb_events e USING contexts c WHERE c.name = 'c' AND e.context_id = c.id AND e.sequence >= c.next_token; \
         COMMIT",
    )
    .execute(&mut database)
    .await
    .unwrap();
}

/// What a node keeps in memory of events that the database lost is not taken for the events
/// that came to their positions since.
#[tokio::test]
async fn postgres_a_read_after_the_database_went_back_returns_what_was_stored_since() {
    let k = || tag("k", "1");
    // The next append may be another node's, and one may have been refused before it.
    for (elsewhere, refused) in [(false, false), (false, true), (true, false)] {
        let subject = Subject::postgres().await;
        let store = subject.store().await;
        for name in ["a", "lost"] {
            let events = vec![event(name, &[k()])];
            store.append_dcb_events("c", None, None, None, events).await.unwrap();
        }
        let both = (2, bodies(&[(0, "a"), (1, "lost")]));
        assert_eq!(sourced(&store, k(), 0, 10).await, both);

        lose_the_last_event(&subject).await;
        if refused {
            let condition = Some((0, by_tag(k())));
            let outcome = store
                .append_dcb_events("c", None, None, condition, vec![event("x", &[])])
                .await;
            assert!(matches!(outcome, Err(Error::ConditionNotMet)), "{outcome:?}");
        }
        let writer = if elsewhere { subject.open().await } else { store.clone() };
        let events = vec![event("new", &[k()])];
        writer.append_dcb_events("c", None, None, None, events).await.unwrap();
        let now = (2, bodies(&[(0, "a"), (1, "new")]));
        assert_eq!(
            sourced(&store, k(), 0, 10).await,
            now,
            "elsewhere: {elsewhere}, refused: {refused}"
        );
    }
}

/// Counts the rows of the context with identifier `id` in each of the tables that grow with
/// a context, and whether its row is still there.
async fn rows_of(subject: &Subject, id: i64) -> (i64, i64, i64, bool) {
    let Database::Postgres { url, .. } = &subject.database else {
        unreachable!("a PostgreSQL subject")
    };
    let pool = sqlx::PgPool::connect(url).await.unwrap();
    let count = |table: &str| format!("SELECT COUNT(*) FROM {table} WHERE context_id = $1");
    let mut counts = Vec::new();
    for table in ["dcb_events", "dcb_tags", "dcb_snapshots"] {
        counts.push(
            sqlx::query_scalar::<_, i64>(&count(table))
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap(),
        );
    }
    let exists = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM contexts WHERE id = $1)")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    (counts[0], counts[1], counts[2], exists)
}

/// Deleting a context removes nothing it stored; reclaiming removes it a bounded batch at a
/// time, and the context's row last.
#[tokio::test]
async fn postgres_what_a_deleted_context_stored_is_removed_in_batches() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let events = (0..7).map(|index| event("a", &[tag("k", &index.to_string())]));
    store
        .append_dcb_events("c", None, None, None, events.collect())
        .await
        .unwrap();
    store.add_dcb_snapshot("c", None, b"key", 0, false, b"s").await.unwrap();
    // The first context a database holds is the first identifier.
    assert_eq!(rows_of(&subject, 1).await, (7, 7, 1, true));

    assert!(store.delete_context("c").await.unwrap());
    assert_eq!(rows_of(&subject, 1).await, (7, 7, 1, true));

    let steps = reclaim_all(&store, 3).await;
    // Seven tags and seven events three at a time, one snapshot, and then the context.
    let rows: Vec<u64> = steps
        .iter()
        .filter_map(|step| match step {
            Reclaimed::Rows(rows) => Some(*rows),
            _ => None,
        })
        .collect();
    assert_eq!(rows, [3, 3, 1, 3, 3, 1, 1]);
    assert_eq!(steps.last(), Some(&Reclaimed::Context));
    assert_eq!(rows_of(&subject, 1).await, (0, 0, 0, false));
}

#[tokio::test]
async fn postgres_a_node_is_present_for_as_long_as_its_leader_session() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let timeout = Duration::from_secs(5);
    let nodes = ["one".to_owned(), "two".to_owned(), "never".to_owned()];
    let mut one = store.leader_session("one", timeout).await.unwrap();
    let two = store.leader_session("two", timeout).await.unwrap();
    assert_eq!(one.present(&nodes).await.unwrap(), ["one", "two"]);
    drop(two);
    // PostgreSQL releases the locks once it notices that the connection has ended.
    tokio::time::timeout(Duration::from_secs(10), async {
        while one.present(&nodes).await.unwrap() != ["one"] {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a node without a session is not present");
}

/// A name is one node's at a time, and a node tells what is left of its own last session from
/// another node.
#[tokio::test]
async fn postgres_a_name_is_taken_for_as_long_as_the_leader_session_of_its_node() {
    let subject = Subject::postgres().await;
    let (node, other) = (subject.store().await, subject.open().await);
    let timeout = Duration::from_secs(5);
    let held = node.leader_session("one", timeout).await.unwrap();
    // One try after the other: what is left of the last is not in the way of the next.
    for _ in 0..30 {
        let taken = other
            .leader_session("one", Duration::from_millis(150))
            .await
            .unwrap_err();
        assert!(matches!(&taken, Error::NameTaken(name) if name == "one"), "{taken}");
    }
    let lingers = node.leader_session("one", timeout).await.unwrap_err();
    assert!(matches!(lingers, Error::EarlierSession), "{lingers}");

    held.close().await.unwrap();
    // PostgreSQL releases the locks once it notices that the connection has ended.
    let taken = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(session) = other.leader_session("one", timeout).await {
                return session;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    let _held = taken.await.expect("the name is free again");
    let taken = node.leader_session("one", timeout).await.unwrap_err();
    assert!(matches!(taken, Error::NameTaken(_)), "{taken}");
}

/// PostgreSQL releases the locks of a session that ends one after the other, so a node that lost
/// its own may find it gone, and its name not free yet. That is no other node.
#[tokio::test]
async fn postgres_a_name_that_is_about_to_be_free_is_waited_for() {
    let subject = Subject::postgres().await;
    let (node, other) = (subject.store().await, subject.open().await);
    let timeout = Duration::from_secs(5);
    let held = node.leader_session("one", timeout).await.unwrap();
    let (taken, closed) = tokio::join!(other.leader_session("one", timeout), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        held.close().await
    });
    closed.unwrap();
    taken.expect("the name is free a moment later");
}

/// A node takes a condition as met from the events it wrote itself. That holds only if no
/// other node appended since, which an append without events has to ask about.
#[tokio::test]
async fn postgres_an_append_without_events_sees_what_another_node_appended_since() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let other = subject.open().await;
    for node in [&store, &other] {
        node.append_dcb_events("c", None, None, None, vec![event("a", &[tag("k", "1")])])
            .await
            .unwrap();
    }
    let refused = store
        .append_dcb_events("c", None, None, Some((1, by_tag(tag("k", "1")))), Vec::new())
        .await;
    assert!(matches!(refused, Err(Error::ConditionNotMet)), "{refused:?}");
}

/// The appends `store` had written in one statement, and under the lock.
fn written(store: &Store) -> (u64, u64) {
    let paths = store.append_paths();
    (paths.statement, paths.locked)
}

/// A node that knows where it left the context writes an append that carries an identifier in
/// one statement, as any other, and those that wait with it. Only one sent again takes the lock.
#[tokio::test]
async fn postgres_an_append_under_an_identifier_is_written_in_one_statement() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let append = |id: Option<&'static str>, name: &'static str| {
        store.append_dcb_events("c", None, id, None, vec![event(name, &[tag("k", name)])])
    };
    // Where the context stands is read under the lock once.
    append(None, "first").await.unwrap();
    assert_eq!(written(&store), (0, 1));

    let named = append(Some("id"), "named").await.unwrap();
    assert_eq!(written(&store), (1, 1));
    let (one, other, unnamed) = tokio::join!(
        append(Some("one"), "one"),
        append(Some("other"), "other"),
        append(None, "unnamed"),
    );
    for stored in [one, other, unnamed] {
        stored.unwrap();
    }
    let (_, locked) = written(&store);
    assert_eq!(locked, 1);
    assert_eq!(store.next_position("c").await.unwrap(), 5);

    // Whichever way it was written, the append sent again is answered as the first time.
    assert_eq!(append(Some("id"), "named").await.unwrap(), named);
    assert_eq!(written(&store).1, 2);
    assert_eq!(store.next_position("c").await.unwrap(), 5);
    assert_eq!(store.prune_append_receipts(Duration::ZERO).await.unwrap(), 3);
}

/// PostgreSQL would check a reference once for each receipt, though all receipts of a
/// transaction are of one context, and that is the dearest part of storing them.
#[tokio::test]
async fn postgres_receipts_refer_to_no_other_table() {
    let subject = Subject::postgres().await;
    drop(subject.open().await);
    let references: Vec<String> = sqlx::query_scalar(
        "SELECT conname::text FROM pg_constraint WHERE contype = 'f' AND conrelid = 'append_receipts'::regclass",
    )
    .fetch_all(&mut connection(&subject).await)
    .await
    .unwrap();
    assert_eq!(references, Vec::<String>::new());
}

/// A named append that is refused for what others stored is refused without the lock, as one
/// without an identifier is.
#[tokio::test]
async fn postgres_a_refused_append_under_an_identifier_takes_no_lock() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    append(&store, vec![event("a", &[tag("k", "1"), tag("l", "1")])]).await;
    let criteria = vec![Criterion {
        names: Vec::new(),
        tags: vec![tag("k", "1"), tag("l", "1")],
    }];
    let refused = store
        .append_dcb_events("c", None, Some("id"), Some((0, criteria)), vec![event("b", &[])])
        .await;
    assert!(matches!(refused, Err(Error::ConditionNotMet)), "{refused:?}");
    assert_eq!(written(&store), (1, 1));
}

/// An append that another node stored under the same identifier is stored once, whether that
/// node was done before or is at it while this one writes. The statement then waits for the other's
/// transaction, whose receipt it did not see, and has to find that the context moved.
#[tokio::test]
async fn postgres_an_append_another_node_made_under_its_identifier_is_stored_once() {
    let subject = Subject::postgres().await;
    let (store, other) = (subject.store().await, subject.open().await);
    let named = |node: &Store, id: &'static str| {
        let node = node.clone();
        async move {
            node.append_dcb_events("c", None, Some(id), None, vec![event("a", &[])])
                .await
                .unwrap()
        }
    };
    append(&store, vec![event("a", &[])]).await;
    let before = named(&other, "before").await;
    assert_eq!(named(&store, "before").await, before);
    assert_eq!(store.next_position("c").await.unwrap(), 2);

    // This node knows where the context stands again, while the other node's transaction is
    // held open until this one waits for it. What that one stores is what an append stores.
    append(&store, vec![event("a", &[])]).await;
    let mut under_way = connection(&subject).await;
    sqlx::raw_sql(
        "BEGIN; UPDATE contexts SET next_token = 4 WHERE name = 'c'; \
         INSERT INTO dcb_events (context_id, sequence, timestamp, name, body) \
         SELECT id, 3, 0, 'a', 'a' FROM contexts WHERE name = 'c'; \
         INSERT INTO append_receipts (context_id, id, first_position, next_position) \
         SELECT id, 'under way', 3, 4 FROM contexts WHERE name = 'c'",
    )
    .execute(&mut under_way)
    .await
    .unwrap();
    let locked = written(&store).1;
    let again = tokio::spawn(named(&store, "under way"));
    let mut watching = connection(&subject).await;
    let waiting = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'WITH moved%'";
    let deadline = Instant::now() + Duration::from_secs(10);
    while sqlx::query_scalar::<_, i64>(waiting)
        .fetch_one(&mut watching)
        .await
        .unwrap()
        == 0
    {
        assert!(
            Instant::now() < deadline,
            "the statement does not wait for the other node"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    sqlx::raw_sql("COMMIT").execute(&mut under_way).await.unwrap();
    let answered = again.await.unwrap();
    assert_eq!((answered.first_sequence, answered.head), (3, 4));
    assert_eq!(written(&store).1, locked + 1);
    assert_eq!(store.next_position("c").await.unwrap(), 4);
}

/// Appends that arrive together share a transaction, and one the database does not take
/// fails alone, whether or not the node knows where the context stands.
#[tokio::test]
async fn postgres_an_append_the_database_does_not_take_fails_alone() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    for round in 0..3 {
        let append = |name: &str| store.append_dcb_events("c", None, None, None, vec![event(name, &[])]);
        let (first, bad, second, third) = tokio::join!(append("a"), append("b\0"), append("c"), append("d"));
        assert!(bad.is_err(), "round {round}");
        for good in [first, second, third] {
            good.unwrap();
        }
    }
    let (head, _) = store.read_dcb_head_and_events("c", 0, &[], 100, false).await.unwrap();
    assert_eq!(head, 9);
}

/// What a node holds in memory of the events it appended last is no longer read past its end
/// once it hears that another node appended beyond it, and it reads that node's events from
/// the database; a read inside it still comes from memory.
#[tokio::test]
async fn postgres_a_node_that_hears_of_another_nodes_append_reads_it_from_the_database() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let other = subject.open().await;
    let mut changes = store.changes().await.unwrap();
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &[]), event("b", &[])])
        .await
        .unwrap();
    // Until this node hears of it, the other node's append is not there for it to read, as
    // it was not when it last looked.
    other
        .append_dcb_events("c", None, None, None, vec![event("c", &[])])
        .await
        .unwrap();
    assert_eq!(store.in_memory("c"), Some(0..2));
    loop {
        // This node's own appends are announced too; they change nothing.
        assert_eq!(store.in_memory("c"), Some(0..2));
        assert_eq!(next_change(&mut changes).await, Change::Appended("c".to_owned()));
        if store.in_memory("c").is_none() {
            break;
        }
    }
    let read = store
        .read_dcb_events_tagged("c", 2, i64::MAX, &[], 10)
        .await
        .unwrap()
        .events;
    assert_eq!(read.iter().map(|stored| stored.position).collect::<Vec<_>>(), [2]);
    assert_eq!(
        store.read_dcb_head_and_events("c", 0, &[], 10, false).await.unwrap().0,
        3
    );
    // This node's next append starts memory again where it is.
    store
        .append_dcb_events("c", None, None, None, vec![event("d", &[])])
        .await
        .unwrap();
    assert_eq!(store.in_memory("c"), Some(3..4));
}

/// An append is announced after it is committed. When that fails, for however long, the
/// other nodes hear of the append once it works again.
#[tokio::test]
async fn postgres_an_append_that_could_not_be_announced_is_announced_once_it_can_be() {
    let subject = Subject::postgres().await;
    let Database::Postgres { url, .. } = &subject.database else {
        unreachable!("a PostgreSQL subject")
    };
    // A superuser may announce whatever is revoked, so the store is an ordinary user's.
    let mut root = sqlx::PgConnection::connect(url).await.unwrap();
    for statement in [
        "CREATE ROLE lamport LOGIN PASSWORD 'lamport'",
        "CREATE DATABASE lamport OWNER lamport",
    ] {
        root.execute(statement).await.unwrap();
    }
    let (_, address) = url.rsplit_once('@').unwrap();
    let address = address.strip_suffix("/postgres").unwrap();
    let mut root = sqlx::PgConnection::connect(&format!("postgres://postgres:postgres@{address}/lamport"))
        .await
        .unwrap();
    let url = format!("postgres://lamport:lamport@{address}/lamport");
    let (store, other) = (Store::connect(&url).await.unwrap(), Store::connect(&url).await.unwrap());
    assert!(store.create_context("c").await.unwrap());
    let mut changes = other.changes().await.unwrap();

    root.execute("REVOKE EXECUTE ON FUNCTION pg_notify(text, text) FROM PUBLIC")
        .await
        .unwrap();
    store
        .append_dcb_events("c", None, None, None, vec![event("a", &[])])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    root.execute("GRANT EXECUTE ON FUNCTION pg_notify(text, text) TO PUBLIC")
        .await
        .unwrap();
    assert_eq!(next_change(&mut changes).await, Change::Appended("c".to_owned()));
}

/// Every read of the events of `c` that a stream makes that follows its head with `following` and
/// is at one of `positions`, written out to be compared.
async fn every_read_of_a_stream(following: &Following, positions: RangeInclusive<i64>) -> Vec<String> {
    let mut reads = Vec::new();
    for from in positions {
        for criteria in &selections() {
            for limit in [1, 2, 1_000] {
                let tagged = following.read_dcb_events_tagged(from, criteria, limit).await;
                reads.push(format!("{from} {criteria:?} {limit}: {tagged:?}"));
                for tags in [false, true] {
                    let read = following.read_dcb_head_and_events(from, criteria, limit, tags).await;
                    reads.push(format!("{from} head {criteria:?} {limit} {tags}: {read:?}"));
                }
            }
        }
    }
    reads
}

/// The same, as the database answers each of them.
async fn every_read_of_the_database(store: &Store, positions: RangeInclusive<i64>) -> Vec<String> {
    let mut reads = Vec::new();
    for from in positions {
        for criteria in &selections() {
            for limit in [1, 2, 1_000] {
                let tagged = store.read_dcb_events_tagged("c", from, i64::MAX, criteria, limit).await;
                reads.push(format!("{from} {criteria:?} {limit}: {tagged:?}"));
                for tags in [false, true] {
                    let read = store.read_dcb_head_and_events("c", from, criteria, limit, tags).await;
                    reads.push(format!("{from} head {criteria:?} {limit} {tags}: {read:?}"));
                }
            }
        }
    }
    reads
}

/// Fills the shared memory of `c`, and returns how often its streams were to be woken.
async fn filled(store: &Store) -> usize {
    let woken = AtomicUsize::new(0);
    store
        .fill("c", || {
            woken.fetch_add(1, Ordering::Relaxed);
        })
        .await;
    woken.into_inner()
}

/// Has `node` append `events` to `c`.
async fn append(node: &Store, events: Vec<NewDcbEvent>) {
    node.append_dcb_events("c", None, None, None, events).await.unwrap();
}

/// Two nodes on the PostgreSQL database of `subject`. The first hears of the changes and
/// shares the context `c`, where the other one appended `events` before.
async fn sharing(subject: &Subject, events: Vec<NewDcbEvent>) -> (Store, Changes, Store) {
    let (store, other) = (subject.store().await, subject.open().await);
    let mut changes = store.changes().await.unwrap();
    append(&other, events).await;
    // Heard of now, it is not taken for the next append later.
    assert_eq!(next_change(&mut changes).await, Change::Appended("c".to_owned()));
    store.share("c");
    assert_eq!(filled(&store).await, 1);
    (store, changes, other)
}

/// Opens a connection of its own to the PostgreSQL database of `subject`.
async fn connection(subject: &Subject) -> sqlx::PgConnection {
    let Database::Postgres { url, .. } = &subject.database else {
        unreachable!("a PostgreSQL subject")
    };
    sqlx::PgConnection::connect(url).await.unwrap()
}

/// Ends every other session of the database of `connection`, whose stores are gone. A session reports
/// what it read when it ends, at the latest.
async fn end_others(connection: &mut sqlx::PgConnection) {
    let others = "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
                  WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()";
    let deadline = Instant::now() + Duration::from_secs(10);
    while sqlx::query_scalar::<_, i64>(others)
        .fetch_one(&mut *connection)
        .await
        .unwrap()
        > 0
    {
        assert!(Instant::now() < deadline, "others stay connected");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Locks what the contexts hold away from everybody, until the connection is closed.
async fn locked(subject: &Subject) -> sqlx::PgConnection {
    let mut connection = connection(subject).await;
    for statement in ["BEGIN", "LOCK TABLE contexts, dcb_events, dcb_tags"] {
        connection.execute(statement).await.unwrap();
    }
    connection
}

/// What other nodes append to a shared context is read once. Its streams are not woken before,
/// and then read from memory what they would read from the database.
#[tokio::test]
async fn postgres_what_another_node_appends_is_read_once_for_every_stream() {
    let subject = Subject::postgres().await;
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[tag("k", "1")])]).await;
    // It begins where the head is, without what was appended before.
    assert_eq!(store.in_shared_memory("c"), Some(1..1));

    let events = vec![
        event("a", &[tag("k", "1"), tag("k", "1"), tag("j", "1")]),
        event("b", &[tag("k", "1"), tag("x", "1")]),
        event("c", &[]),
        event("a", &[tag("k", "2")]),
        event("d", &[tag("j", "1")]),
        event("b", &[tag("k", "1")]),
    ];
    append(&other, events).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    assert_eq!(filled(&store).await, 1);
    assert_eq!(filled(&store).await, 0, "there is nothing more");
    assert_eq!(store.in_shared_memory("c"), Some(1..7));

    let expected = every_read_of_the_database(&store, 1..=7).await;
    // Once, a stream asks the database which context it follows.
    let stream = store.following("c");
    assert_eq!(what_a_stream_reads(&stream, 7).await, (7, Vec::new()));
    let lock = locked(&subject).await;
    let reads = tokio::time::timeout(Duration::from_secs(10), every_read_of_a_stream(&stream, 1..=7))
        .await
        .expect("no stream asks the database");
    lock.close().await.unwrap();
    assert_eq!(reads, expected);
    // A stream that memory cannot answer, as it is behind or ahead, asks the database.
    for from in [0, 8] {
        assert_eq!(
            every_read_of_a_stream(&stream, from..=from).await,
            every_read_of_the_database(&store, from..=from).await
        );
    }

    // Tags that change are not read from memory any more.
    other.add_dcb_tags("c", None, 3, &[tag("x", "1")]).await.unwrap();
    assert_eq!(next_change(&mut changes).await, Change::Tagged("c".to_owned(), 3));
    assert_eq!(store.in_shared_memory("c"), Some(4..7));
    assert_eq!(filled(&store).await, 0);

    // A burst comes in pages, and the streams are woken after each.
    append(&other, vec![event("a", &[tag("k", "1")]); 600]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    let pages = filled(&store).await;
    assert!((3..=10).contains(&pages), "{pages} pages");
    assert_eq!(store.in_shared_memory("c"), Some(4..607));
    for from in [1..=5, 200..=201, 606..=608] {
        assert_eq!(
            every_read_of_a_stream(&stream, from.clone()).await,
            every_read_of_the_database(&store, from).await
        );
    }
}

/// Small events say nothing of the size of the next ones, so a page is no larger for them.
#[tokio::test]
async fn postgres_a_burst_of_large_events_after_small_ones_is_read_in_small_pages() {
    const SMALL: usize = 300;
    const LARGE: usize = 20;
    let subject = Subject::postgres().await;
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[])]).await;
    let stream = store.following("c");

    append(&other, vec![event("a", &[]); SMALL]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    assert!(filled(&store).await > 1);
    let first = store.in_shared_memory("c").unwrap().end;

    let large = |index: usize| NewDcbEvent {
        body: vec![u8::try_from(index).unwrap(); 1 << 20],
        ..event("b", &[tag("k", "1")])
    };
    append(&other, (0..LARGE).map(large).collect()).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    let ends = std::sync::Mutex::new(vec![first]);
    let shared = &store;
    store
        .fill("c", || {
            ends.lock().unwrap().push(shared.in_shared_memory("c").unwrap().end);
        })
        .await;
    let ends = ends.into_inner().unwrap();
    assert_eq!(ends.last(), Some(&(first + i64::try_from(LARGE).unwrap())));
    let pages: Vec<i64> = ends.windows(2).map(|ends| ends[1] - ends[0]).collect();
    assert!(
        pages.iter().all(|events| (1..=4).contains(events)),
        "events of 1 MiB in each page: {pages:?}"
    );

    // The last ones are in memory, whole.
    let held = store.in_shared_memory("c").unwrap();
    assert!(!held.is_empty());
    let read = stream.read_dcb_events_tagged(held.start, &[], 256).await.unwrap();
    assert_eq!(read.events.len(), usize::try_from(held.end - held.start).unwrap());
    for found in read.events {
        let appended = large(usize::try_from(found.position - first).unwrap());
        assert!(
            found.body == appended.body && found.tags == Some(appended.tags),
            "{}",
            found.position
        );
    }
}

/// Memory is forgotten whenever it may hold something else than the database, or end before
/// it, and nobody would tell the streams.
#[tokio::test]
async fn postgres_shared_events_are_forgotten_when_they_may_not_be_the_last() {
    let subject = Subject::postgres().await;
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[])]).await;
    let head = async |store: &Store| {
        let read = store.following("c").read_dcb_head_and_events(0, &[], 10, false).await;
        read.unwrap().0
    };

    // This node appends something itself. Its streams are woken for it as ever.
    append(&store, vec![event("b", &[])]).await;
    assert_eq!(store.in_shared_memory("c"), None);
    assert_eq!(head(&store).await, 2);
    assert_eq!(next_change(&mut changes).await, Change::Appended("c".to_owned()));
    assert_eq!(filled(&store).await, 0);
    // So they are for the next append of another node, which has memory begin again.
    append(&other, vec![event("c", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Appended("c".to_owned()));
    assert_eq!(head(&store).await, 3);
    assert_eq!(filled(&store).await, 1);
    assert_eq!(store.in_shared_memory("c"), Some(3..3));

    // The context goes, and another one comes under its name.
    assert!(other.delete_context("c").await.unwrap());
    assert_eq!(next_change(&mut changes).await, Change::Deleted("c".to_owned()));
    assert_eq!(store.in_shared_memory("c"), None);
    assert_eq!(filled(&store).await, 0, "there is none to read, and nobody to tell");
    assert!(other.create_context("c").await.unwrap());
    assert_eq!(next_change(&mut changes).await, Change::Created("c".to_owned()));
    assert_eq!(filled(&store).await, 1);
    assert_eq!(store.in_shared_memory("c"), Some(0..0));

    // Not heard of yet, its events are still told from those of the next one.
    append(&other, vec![event("d", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    assert!(other.delete_context("c").await.unwrap());
    assert!(other.create_context("c").await.unwrap());
    append(&other, vec![event("e", &[]), event("f", &[])]).await;
    assert_eq!(filled(&store).await, 2, "forgotten, and begun again");
    assert_eq!(store.in_shared_memory("c"), Some(2..2));

    // Nobody tells this node of appends.
    drop(changes);
    assert_eq!(store.in_shared_memory("c"), None);
    assert_eq!(filled(&store).await, 0);
    let _changes = store.changes().await.unwrap();
    assert_eq!(filled(&store).await, 1);

    store.unshare("c");
    assert_eq!(store.in_shared_memory("c"), None);
    assert_eq!(filled(&store).await, 0);
}

/// Has `other` append one more event to `c`, which the streams of `store` are woken for, and
/// shared memory begin again at `head`.
async fn begins_again(store: &Store, changes: &mut Changes, other: &Store, head: i64) {
    append(other, vec![event("c", &[])]).await;
    assert_eq!(next_change(changes).await, Change::Appended("c".to_owned()));
    assert_eq!(filled(store).await, 1);
    assert_eq!(store.in_shared_memory("c"), Some(head..head));
}

/// When the events do not come, the streams are woken to read for themselves, whether the
/// database is slow, or fails, or whoever reads them gives up.
#[tokio::test]
async fn postgres_streams_read_for_themselves_what_is_not_read_for_them() {
    let subject = Subject::postgres().await;
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[])]).await;

    // Slow: they are woken after two seconds, while the read goes on.
    append(&other, vec![event("b", &[])]).await;
    let began = tokio::time::Instant::now();
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    let lock = locked(&subject).await;
    let (woken, mut wakes) = tokio::sync::mpsc::unbounded_channel();
    let filling = store.fill("c", || woken.send(()).unwrap());
    let meanwhile = async {
        wakes.recv().await.unwrap();
        assert!(began.elapsed() > Duration::from_millis(1_500), "{:?}", began.elapsed());
        assert_eq!(store.in_shared_memory("c"), None);
        assert_eq!(filled(&store).await, 0, "one read is under way already");
        lock.close().await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(filling, meanwhile) })
        .await
        .expect("the streams are woken, and the read ends");
    wakes.try_recv().unwrap_err();
    assert_eq!(store.in_shared_memory("c"), None);
    begins_again(&store, &mut changes, &other, 3).await;

    // Given up.
    append(&other, vec![event("b", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    let lock = locked(&subject).await;
    let woken = AtomicUsize::new(0);
    let filling = store.fill("c", || {
        woken.fetch_add(1, Ordering::Relaxed);
    });
    tokio::time::timeout(Duration::from_millis(300), filling)
        .await
        .unwrap_err();
    assert_eq!(woken.into_inner(), 1);
    assert_eq!(store.in_shared_memory("c"), None);
    lock.close().await.unwrap();
    begins_again(&store, &mut changes, &other, 5).await;

    // The connection breaks, and another one reads them.
    append(&other, vec![event("b", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    let mut root = connection(&subject).await;
    let lock = locked(&subject).await;
    let broken = async {
        let waiting = "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
                       WHERE wait_event_type = 'Lock' AND query LIKE '%dcb_events%'";
        while sqlx::query_scalar::<_, i64>(waiting)
            .fetch_one(&mut root)
            .await
            .unwrap()
            == 0
        {}
        lock.close().await.unwrap();
    };
    assert_eq!(tokio::join!(filled(&store), broken).0, 1);
    assert_eq!(store.in_shared_memory("c"), Some(5..6));

    // Failed: the database is not asked again before there is something new.
    append(&other, vec![event("b", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    root.execute("ALTER TABLE dcb_events RENAME TO moved").await.unwrap();
    assert_eq!(filled(&store).await, 1);
    root.execute("ALTER TABLE moved RENAME TO dcb_events").await.unwrap();
    assert_eq!(store.in_shared_memory("c"), None);
    assert_eq!(filled(&store).await, 0);
    begins_again(&store, &mut changes, &other, 8).await;
}

/// A stream that reads from a replica is woken once the replica shows an append, and shared
/// memory may end before that. So it does not read there.
#[tokio::test]
async fn postgres_streams_on_a_replica_do_not_read_shared_events() {
    let mut subject = Subject::postgres().await;
    if let Database::Postgres { url, replica_url, .. } = &mut subject.database {
        *replica_url = Some(url.clone());
    }
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[])]).await;
    append(&other, vec![event("b", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    assert_eq!(filled(&store).await, 1);

    // What never happens tells where an event is read from.
    let mut root = connection(&subject).await;
    root.execute("UPDATE dcb_events SET body = 'changed'").await.unwrap();
    for (reader, expected) in [(store.clone(), "b"), (store.reader(), "changed")] {
        let (head, read) = what_a_stream_reads(&reader.following("c"), 1).await;
        assert_eq!((head, read), (2, vec![expected.to_owned()]));
    }
}

/// Every stream of a context waits for the one read, so it does not wait for clients, whose reads
/// can hold every connection the node reads with.
#[tokio::test]
async fn postgres_events_are_read_for_all_while_clients_hold_every_connection() {
    let mut subject = Subject::postgres().await;
    if let Database::Postgres { connections, .. } = &mut subject.database {
        *connections = Some(1);
    }
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[tag("k", "1")])]).await;
    append(&other, vec![event("b", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));

    let mut root = connection(&subject).await;
    for statement in ["BEGIN", "LOCK TABLE dcb_tags"] {
        root.execute(statement).await.unwrap();
    }
    let selected = [Criterion {
        names: Vec::new(),
        tags: vec![tag("k", "1")],
    }];
    let client = {
        let store = store.clone();
        tokio::spawn(async move { store.read_dcb_events("c", 0, 10, &selected, 10).await })
    };
    let waiting = "SELECT count(*) FROM pg_locks WHERE NOT granted";
    while sqlx::query_scalar::<_, i64>(waiting)
        .fetch_one(&mut root)
        .await
        .unwrap()
        == 0
    {}
    let filled = tokio::time::timeout(Duration::from_secs(10), filled(&store)).await;
    assert_eq!(filled, Ok(1), "it waits for a client");
    assert_eq!(store.in_shared_memory("c"), Some(1..2));

    root.close().await.unwrap();
    assert_eq!(client.await.unwrap().unwrap().events.len(), 1);
}

/// A node may read more contexts for all of their streams than it has connections for its appends.
/// Reads that get no answer leave those to what a node must not go without: it would count as gone.
#[tokio::test]
async fn postgres_reads_for_all_that_stand_still_hold_up_nothing_else() {
    let subject = Subject::postgres().await;
    let (store, other) = (subject.open().await, subject.open().await);
    let mut changes = store.changes().await.unwrap();
    let contexts: Vec<String> = (0..16).map(|number| format!("c{number}")).collect();
    let append = async |context: &str| {
        let appended = other.append_dcb_events(context, None, None, None, vec![event("a", &[])]);
        appended.await.unwrap();
    };
    for context in &contexts {
        assert!(other.create_context(context).await.unwrap());
        append(context).await;
        while next_change(&mut changes).await != Change::Appended(context.clone()) {}
        store.share(context);
        store.fill(context, || {}).await;
        assert_eq!(store.in_shared_memory(context), Some(1..1));
        append(context).await;
        assert_eq!(next_change(&mut changes).await, Change::Shared(context.clone()));
    }

    let lock = locked(&subject).await;
    let (woken, mut wakes) = tokio::sync::mpsc::unbounded_channel();
    let mut reads = tokio::task::JoinSet::new();
    for context in contexts {
        let (store, woken) = (store.clone(), woken.clone());
        reads.spawn(async move { store.fill(&context, || woken.send(()).unwrap()).await });
    }
    // Each has waited for as long as its streams do.
    for _ in 0..reads.len() {
        wakes.recv().await.unwrap();
    }
    let needed = async {
        store.ping().await.unwrap();
        store.register_node("one", "localhost", 8124, 9024).await.unwrap();
    };
    let answered = tokio::time::timeout(Duration::from_secs(5), needed).await;
    answered.expect("the node has a connection for itself");
    lock.close().await.unwrap();
    reads.join_all().await;
}

/// PostgreSQL compiles a plan that looks dear, each time it runs it, and the plan of the read for all
/// looks the dearer the more events there are, however few a page has.
#[tokio::test]
async fn postgres_the_read_for_all_is_not_compiled() {
    let subject = Subject::postgres().await;
    let mut root = connection(&subject).await;
    // So any plan looks dear enough.
    root.execute("ALTER DATABASE postgres SET jit_above_cost = 0")
        .await
        .unwrap();
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[])]).await;
    append(&other, vec![event("b", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    assert_eq!(filled(&store).await, 1);

    // A session loads the compiler when it first needs it.
    let compiles = "SELECT pg_read_file('/proc/' || pid || '/maps') LIKE '%llvmjit.so%' \
                    FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND query LIKE ";
    let mut client = connection(&subject).await;
    client.execute("SELECT count(*) FROM dcb_events").await.unwrap();
    for (query, expected) in [
        ("'SELECT count(*) FROM dcb_events'", true),
        ("'%e.tag_values, e.timestamp, e.name%'", false),
    ] {
        let sessions: Vec<bool> = sqlx::query_scalar(&format!("{compiles}{query}"))
            .fetch_all(&mut root)
            .await
            .unwrap();
        assert!(!sessions.is_empty(), "{query}");
        assert!(
            sessions.iter().all(|compiled| *compiled == expected),
            "{query}: {sessions:?}"
        );
    }
}

/// The database walks over the events once, whatever the number of pages, also when it made the plan
/// that it keeps while there were none, when reading all of them for each page looked as cheap.
#[tokio::test]
async fn postgres_events_are_read_for_all_by_key_however_empty_the_tables_were() {
    let subject = Subject::postgres().await;
    // Makes the tables. What changes them later has the plan made anew.
    drop(subject.open().await);
    let mut root = connection(&subject).await;
    for table in ["dcb_events", "dcb_tags"] {
        let kept = format!("ALTER TABLE {table} SET (autovacuum_enabled = off); ANALYZE {table}");
        sqlx::raw_sql(&kept).execute(&mut root).await.unwrap();
    }
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[])]).await;
    // Large bodies are read by a statement of their own.
    let size = |index: i64| if index % 50 == 0 { 17_000 } else { 4 };
    let events = (0..MANY).map(|index| NewDcbEvent {
        body: vec![7; size(index)],
        ..event("a", &[])
    });
    append(&other, events.collect()).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    let pages = filled(&store).await;
    assert!(pages > 50, "{pages} pages");
    assert_eq!(store.in_shared_memory("c").map(|held| held.end), Some(MANY + 1));

    drop((store, changes, other));
    end_others(&mut root).await;
    let read = "SELECT (COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0))::bigint \
                FROM pg_stat_user_tables WHERE relname = 'dcb_events'";
    let rows: i64 = sqlx::query_scalar(read).fetch_one(&mut root).await.unwrap();
    assert!((MANY..MANY * 2).contains(&rows), "{rows} rows read for {MANY} events");
}

/// The head a stream finds at `from`, and the bodies of the events from there on.
async fn what_a_stream_reads(following: &Following, from: i64) -> (i64, Vec<String>) {
    let bodies = |events: Vec<Stored>| -> Vec<String> {
        let body = |stored: Stored| String::from_utf8(stored.body).unwrap();
        events.into_iter().map(body).collect()
    };
    let (head, page) = following.read_dcb_head_and_events(from, &[], 10, false).await.unwrap();
    let tagged = following.read_dcb_events_tagged(from, &[], 10).await.unwrap().events;
    let events = bodies(page.events);
    assert_eq!(bodies(tagged), events);
    (head, events)
}

/// Deletes `c` through `node`, and has it hold `events` when it is made anew.
async fn made_anew(node: &Store, events: &[&str]) {
    assert!(node.delete_context("c").await.unwrap());
    assert!(node.create_context("c").await.unwrap());
    append(node, events.iter().map(|name| event(name, &[])).collect()).await;
}

/// A stream may open on a context that was made anew before its node hears of that. What the node
/// remembers of the one before is not for it: a consumer would confirm positions of events that it
/// never saw.
#[tokio::test]
async fn postgres_a_stream_reads_nothing_of_an_earlier_context_of_the_name() {
    let subject = Subject::postgres().await;
    let (store, mut changes, other) = sharing(&subject, vec![event("a", &[])]).await;

    // Of what other nodes appended.
    append(&other, vec![event("b", &[])]).await;
    assert_eq!(next_change(&mut changes).await, Change::Shared("c".to_owned()));
    assert_eq!(filled(&store).await, 1);
    let before = store.following("c");
    let old = (2, vec!["b".to_owned()]);
    assert_eq!(what_a_stream_reads(&before, 1).await, old);
    made_anew(&other, &["x", "y", "z"]).await;
    assert_eq!(store.in_shared_memory("c"), Some(1..2), "it has not heard yet");
    let opened = store.following("c");
    let new = (3, vec!["y".to_owned(), "z".to_owned()]);
    assert_eq!(what_a_stream_reads(&opened, 1).await, new);
    // One that is there from before is told that its context is gone, and until then goes on.
    assert_eq!(what_a_stream_reads(&before, 1).await, old);
    for expected in [Change::Deleted, Change::Created, Change::Appended] {
        assert_eq!(next_change(&mut changes).await, expected("c".to_owned()));
    }

    // Of what this node appended itself.
    append(&store, vec![event("own", &[])]).await;
    assert_eq!(store.in_memory("c"), Some(3..4));
    let own = (4, vec!["own".to_owned()]);
    assert_eq!(what_a_stream_reads(&opened, 3).await, own);
    made_anew(&other, &["k", "l", "m", "n", "o"]).await;
    assert_eq!(store.in_memory("c"), Some(3..4), "it has not heard yet");
    let new = (5, vec!["n".to_owned(), "o".to_owned()]);
    assert_eq!(what_a_stream_reads(&store.following("c"), 3).await, new);
    assert_eq!(what_a_stream_reads(&opened, 3).await, own);
}

/// Opens a store on the PostgreSQL database of `subject` that keeps up to `event_cache`
/// bytes of the bodies it reads.
async fn store_keeping(subject: &Subject, event_cache: usize) -> Store {
    let Database::Postgres { url, .. } = &subject.database else {
        unreachable!("a PostgreSQL subject")
    };
    let store = Store::open(&Database::Postgres {
        url: url.clone(),
        replica_url: None,
        connections: None,
        event_cache: Some(event_cache),
    })
    .await
    .unwrap();
    assert!(store.create_context("c").await.unwrap());
    store
}

/// With the memory for bodies set to nothing, every read gets its bodies from the database.
#[tokio::test]
async fn postgres_a_node_told_to_keep_no_bodies_reads_them_all_from_the_database() {
    let subject = Subject::postgres().await;
    let store = store_keeping(&subject, 0).await;
    read_again_while_the_context_changes(&store).await;
    assert_eq!(store.event_cache_usage(), EventCacheUsage::default());
}

/// With memory for a history of two events and no more, reads return what they return with
/// plenty: a history is kept whole or forgotten whole.
#[tokio::test]
async fn postgres_reads_are_the_same_with_too_little_memory_for_what_they_return() {
    let subject = Subject::postgres().await;
    // The memory is divided over sixteen parts; each holds one history of two short bodies.
    let budget = 16 * 250;
    let store = store_keeping(&subject, budget).await;
    read_again_while_the_context_changes(&store).await;

    let usage = store.event_cache_usage();
    assert!(usage.held > 0, "the history of two events was read from memory");
    assert!(usage.held < 16, "the longer histories were not");
    assert_eq!(
        usage.missed, 0,
        "a history that is not kept is read whole, in one statement"
    );
    assert!(usage.bytes <= u64::try_from(budget).unwrap());
}

/// What another node appends, tags, and untags shows in the next read here, also of
/// criteria this node read before and holds the bodies of.
#[tokio::test]
async fn postgres_a_read_shows_what_another_node_appended_and_tagged_since() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let other = subject.open().await;
    let k = || tag("k", "1");
    let events = vec![event("a", &[k()]), event("b", &[]), event("c", &[k()])];
    store.append_dcb_events("c", None, None, None, events).await.unwrap();
    assert_eq!(sourced(&store, k(), 0, 10).await, (3, bodies(&[(0, "a"), (2, "c")])));

    other
        .append_dcb_events("c", None, None, None, vec![event("d", &[k()])])
        .await
        .unwrap();
    other.add_dcb_tags("c", None, 1, &[k()]).await.unwrap();
    other.remove_dcb_tags("c", None, 0, &[k()]).await.unwrap();
    assert_eq!(
        sourced(&store, k(), 0, 10).await,
        (4, bodies(&[(1, "b"), (2, "c"), (3, "d")]))
    );
}

/// How many events [`rows_read_under_a_plan_made_on_empty_tables`] stores.
const MANY: i64 = 20_000;

/// How many of the [`MANY`] events carry the tag, and the name, that its reads ask for.
const MATCHES: i64 = 50;

/// A way of reading events by criteria.
#[derive(Debug, Clone, Copy)]
enum Reading {
    WithHead,
    Range,
    Backward,
}

/// Reads the events that match `criteria` on a connection that first did so often enough,
/// while the tables were empty, to have kept its plan, and returns how many rows of events
/// and tags the database read for it. Each event has a body of `size` bytes.
///
/// Uses a database of its own, `name`, on the server at `server`, whose statistics of the
/// tables are never refreshed: refreshing them has PostgreSQL plan the statement anew.
async fn rows_read_under_a_plan_made_on_empty_tables(
    server: &str,
    name: &str,
    reading: Reading,
    criteria: &[Criterion],
    event_cache: Option<usize>,
    size: usize,
) -> i64 {
    let admin = sqlx::PgPool::connect(&format!("{server}/postgres")).await.unwrap();
    sqlx::raw_sql(&format!("CREATE DATABASE {name}"))
        .execute(&admin)
        .await
        .unwrap();
    let url = format!("{server}/{name}");
    let store = Store::open(&Database::Postgres {
        url: url.clone(),
        replica_url: None,
        // One, so that every read finds the plans of those before it.
        connections: Some(1),
        event_cache,
    })
    .await
    .unwrap();
    assert!(store.create_context("c").await.unwrap());
    let mut database = sqlx::PgConnection::connect(&url).await.unwrap();
    for table in ["dcb_events", "dcb_tags"] {
        sqlx::raw_sql(&format!("ALTER TABLE {table} SET (autovacuum_enabled = off)"))
            .execute(&mut database)
            .await
            .unwrap();
    }
    let read = async || match reading {
        Reading::WithHead => {
            store
                .read_dcb_head_and_events("c", 0, criteria, 100, false)
                .await
                .unwrap()
                .1
                .events
        }
        Reading::Range => store.read_dcb_events("c", 0, MANY, criteria, 100).await.unwrap().events,
        Reading::Backward => {
            store
                .read_dcb_events_backward("c", MANY, criteria, 100, false)
                .await
                .unwrap()
                .events
        }
    };

    // PostgreSQL plans a statement for the values at hand five times before it may keep one
    // plan for all.
    for _ in 0..8 {
        assert_eq!(read().await, []);
    }
    let every = MANY / MATCHES;
    sqlx::raw_sql(&format!(
        "INSERT INTO dcb_events (context_id, sequence, timestamp, name, body) \
         SELECT 1, g, g, CASE g % {every} WHEN 7 THEN 'wanted' ELSE 'other' END, convert_to(repeat('x', {size}), 'UTF8') \
         FROM generate_series(0, {MANY} - 1) g; \
         INSERT INTO dcb_tags (context_id, sequence, key, value) \
         SELECT 1, g, 'entity', convert_to((g % {every})::text, 'UTF8') FROM generate_series(0, {MANY} - 1) g; \
         INSERT INTO dcb_tags (context_id, sequence, key, value) \
         SELECT 1, g, 'kind', 'all' FROM generate_series(0, {MANY} - 1) g; \
         UPDATE contexts SET next_token = {MANY} WHERE id = 1"
    ))
    .execute(&mut database)
    .await
    .unwrap();
    let read = read().await;
    assert_eq!(i64::try_from(read.len()).unwrap(), MATCHES);
    assert!(read.iter().all(|event| event.body.len() == size));

    drop(store);
    end_others(&mut database).await;
    sqlx::query_scalar(
        "SELECT SUM(COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0))::bigint \
         FROM pg_stat_user_tables WHERE relname IN ('dcb_events', 'dcb_tags')",
    )
    .fetch_one(&mut database)
    .await
    .unwrap()
}

/// A read by criteria looks up the events it returns by their keys, and never reads the
/// context once per match, also when PostgreSQL made the plan it keeps for the statement while
/// the tables were still empty, when reading all of a context looked as cheap.
#[tokio::test]
async fn postgres_reads_by_criteria_look_events_up_by_key_however_empty_the_tables_were() {
    let subject = Subject::postgres().await;
    let Database::Postgres { url, .. } = &subject.database else {
        unreachable!("a PostgreSQL subject")
    };
    let server = url.strip_suffix("/postgres").unwrap();
    let criterion = |names: &[&str], tags: &[Tag]| Criterion {
        names: names.iter().map(|&name| name.to_owned()).collect(),
        tags: tags.to_vec(),
    };
    let (entity, kind) = (tag("entity", "7"), tag("kind", "all"));
    let one_tag = vec![criterion(&[], std::slice::from_ref(&entity))];
    let shapes = [
        ("with_head", Reading::WithHead, one_tag.clone()),
        ("in_a_range", Reading::Range, one_tag.clone()),
        ("backward", Reading::Backward, one_tag.clone()),
        (
            "two_tags",
            Reading::WithHead,
            vec![criterion(&[], &[entity.clone(), kind])],
        ),
        (
            "tag_and_name",
            Reading::WithHead,
            vec![criterion(&["wanted"], &[entity])],
        ),
        ("name", Reading::WithHead, vec![criterion(&["wanted"], &[])]),
        (
            "two_criteria",
            Reading::WithHead,
            vec![one_tag[0].clone(), criterion(&["wanted"], &[])],
        ),
    ];
    // A read with the head is another statement while the node keeps the bodies it read,
    // so those shapes are read both ways.
    let uncached = shapes
        .iter()
        .filter(|(_, reading, _)| matches!(reading, Reading::WithHead))
        .map(|(name, reading, criteria)| (format!("{name}_uncached"), *reading, criteria.clone(), Some(0), 4));
    // Large bodies are read by a statement of their own.
    let large = [
        ("large_with_head", Reading::WithHead, None),
        ("large_with_head_uncached", Reading::WithHead, Some(0)),
        ("large_in_a_range", Reading::Range, None),
    ];
    let large =
        large.map(|(name, reading, event_cache)| (name.to_owned(), reading, one_tag.clone(), event_cache, 17_000));
    let shapes: Vec<_> = shapes
        .iter()
        .map(|(name, reading, criteria)| ((*name).to_owned(), *reading, criteria.clone(), None, 4))
        .chain(uncached)
        .chain(large)
        .collect();
    let mut scans = Vec::new();
    for (name, reading, criteria, event_cache, size) in shapes {
        let rows =
            rows_read_under_a_plan_made_on_empty_tables(server, &name, reading, &criteria, event_cache, size).await;
        // Each match is looked up a few times at most: in the tags, by name, and as an event.
        // The matches of names alone may be found by walking the context, but only once.
        let walked = if criteria.iter().any(|one| one.tags.is_empty()) {
            MANY
        } else {
            0
        };
        if rows > walked + MATCHES * 5 {
            scans.push((name, rows));
        }
    }
    assert!(
        scans.is_empty(),
        "read far more rows than the {MATCHES} that match: {scans:?}"
    );
}
