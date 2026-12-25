//! Subscriptions over Lamport's own protocol: how one is made, changed, reset, deleted and
//! listed, and who may do that.

use lamport_tests as common;

use std::collections::HashMap;
use std::sync::{Mutex, Once};

use common::identity::Issuer;
use common::native::{Subscriptions, client, criterion, order_event, subscriptions, subscriptions_with};
use common::{Fixture, drain};
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::{
    CreateStreamRequest, InitializationProperties, ListStreamsRequest, SequencingPolicy,
};
use lamport_frontend_native::proto::order::By;
use lamport_frontend_native::proto::{
    AppendRequest, ChangeRequest, CreateRequest, Criteria, Criterion, DeleteRequest, Everything, ListRequest, Order,
    ResetRequest, Segment, Subscription, change_reply, create_reply,
};
use lamport_frontend_native::{CONTEXT_METADATA_KEY, DEFAULT_CONTEXT};
use lamport_persistence::Store;
use lamport_server::Limits;
use lamport_server::security::audit::TARGET as AUDIT;
use tonic::{Code, Status};

fn by_order() -> Order {
    Order {
        by: Some(By::Tag(b"order".to_vec())),
    }
}

fn everything() -> Order {
    Order {
        by: Some(By::Everything(Everything {})),
    }
}

fn any(criteria: &[Criterion]) -> Criteria {
    Criteria { any: criteria.to_vec() }
}

/// A subscription to what is placed, kept in order by the order, with two segments.
fn placed(name: &str) -> CreateRequest {
    CreateRequest {
        name: name.to_owned(),
        criteria: Some(any(&[criterion(&["Placed"], None)])),
        order: Some(by_order()),
        segments: 2,
        next: Some(0),
    }
}

async fn create(
    client: &mut Subscriptions,
    request: CreateRequest,
) -> Result<(create_reply::Outcome, Subscription), Status> {
    let reply = client.create(request).await?.into_inner();
    Ok((
        reply.outcome(),
        reply.subscription.expect("a subscription is there now"),
    ))
}

async fn change(
    client: &mut Subscriptions,
    request: ChangeRequest,
) -> Result<(change_reply::Outcome, Option<Subscription>), Status> {
    let reply = client.change(request).await?.into_inner();
    Ok((reply.outcome(), reply.subscription))
}

async fn reset(client: &mut Subscriptions, name: &str, next: Option<i64>) -> Result<bool, Status> {
    let name = name.to_owned();
    Ok(client.reset(ResetRequest { name, next }).await?.into_inner().reset)
}

async fn delete(client: &mut Subscriptions, name: &str) -> Result<bool, Status> {
    let name = name.to_owned();
    Ok(client.delete(DeleteRequest { name }).await?.into_inner().deleted)
}

async fn list(client: &mut Subscriptions) -> Vec<Subscription> {
    client.list(ListRequest {}).await.unwrap().into_inner().subscriptions
}

fn nexts(subscription: &Subscription) -> Vec<i64> {
    subscription.segments.iter().map(|segment| segment.next).collect()
}

/// Stores `count` events in `context`.
async fn append(fixture: &Fixture, context: &str, count: usize) {
    let request = AppendRequest {
        events: vec![order_event("Placed", "1"); count],
        ..AppendRequest::default()
    };
    client(fixture, 0, context).await.append(request).await.unwrap();
}

fn code<T: std::fmt::Debug>(answer: Result<T, Status>, what: &str) -> Code {
    answer.expect_err(what).code()
}

#[tokio::test]
async fn a_subscription_is_made_once_and_never_changed_by_making_it_again() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    append(&fixture, "orders", 3).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;

    let request = CreateRequest {
        criteria: Some(any(&[
            criterion(&["Placed", "Shipped"], None),
            criterion(&["Cancelled"], Some("7")),
        ])),
        next: Some(2),
        ..placed("mails")
    };
    let (outcome, made) = create(&mut client, request.clone()).await.unwrap();
    assert_eq!(outcome, create_reply::Outcome::Created);
    assert_eq!(made.name, "mails");
    assert_eq!(made.order, request.order);
    assert_ne!(made.version, "");
    let segment = |segment| Segment {
        segment,
        next: 2,
        ..Segment::default()
    };
    assert_eq!(made.segments, [segment(0), segment(1)]);
    let mut selected = made.criteria.clone().unwrap().any;
    selected.sort_by_key(|criterion| criterion.names.len());
    assert_eq!(
        selected,
        [
            criterion(&["Cancelled"], Some("7")),
            criterion(&["Placed", "Shipped"], None),
        ]
    );

    // The same criteria, said otherwise. Neither the number of segments nor `next` counts.
    let again = CreateRequest {
        criteria: Some(any(&[
            criterion(&["Cancelled"], Some("7")),
            criterion(&["Shipped", "Placed", "Shipped"], None),
            criterion(&["Cancelled"], Some("7")),
        ])),
        segments: 5,
        next: Some(0),
        ..request.clone()
    };
    let (outcome, stored) = create(&mut client, again).await.unwrap();
    assert_eq!(outcome, create_reply::Outcome::Same);
    assert_eq!(stored, made);

    for other in [
        CreateRequest {
            criteria: Some(any(&[criterion(&["Placed"], None)])),
            ..request.clone()
        },
        CreateRequest {
            criteria: None,
            ..request.clone()
        },
        CreateRequest {
            order: Some(Order {
                by: Some(By::Tag(b"customer".to_vec())),
            }),
            ..request.clone()
        },
        CreateRequest {
            order: Some(everything()),
            segments: 1,
            ..request.clone()
        },
    ] {
        let (outcome, stored) = create(&mut client, other.clone()).await.unwrap();
        assert_eq!(outcome, create_reply::Outcome::Different, "{other:?}");
        assert_eq!(stored, made, "it is as it was");
    }
    assert_eq!(list(&mut client).await, [made]);
}

#[tokio::test]
async fn of_instances_that_start_at_once_one_makes_the_subscription() {
    let mut fixture = Fixture::start().await;
    fixture.context("orders").await;
    let second = if common::embedded() {
        0
    } else {
        fixture.add_server().await
    };
    let mut one = subscriptions(&fixture, 0, "orders").await;
    let mut other = subscriptions(&fixture, second, "orders").await;

    for round in 0..10 {
        let request = placed(&format!("mails-{round}"));
        let (first, second) = tokio::join!(create(&mut one, request.clone()), create(&mut other, request));
        let (first, second) = (first.unwrap(), second.unwrap());
        let mut outcomes = [first.0, second.0];
        outcomes.sort();
        assert_eq!(outcomes, [create_reply::Outcome::Created, create_reply::Outcome::Same]);
        assert_eq!(first.1, second.1);
    }
}

#[tokio::test]
async fn a_change_is_made_to_the_version_it_was_decided_on_only() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    append(&fixture, "orders", 4).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let request = CreateRequest {
        next: Some(3),
        ..placed("mails")
    };
    let (_, made) = create(&mut client, request).await.unwrap();

    let grown = any(&[criterion(&["Placed"], None), criterion(&["Shipped"], None)]);
    let growing = ChangeRequest {
        name: "mails".to_owned(),
        version: made.version.clone(),
        criteria: Some(grown),
        segments: None,
    };
    let (outcome, changed) = change(&mut client, growing.clone()).await.unwrap();
    let changed = changed.unwrap();
    assert_eq!(outcome, change_reply::Outcome::Changed);
    assert_ne!(changed.version, made.version);
    assert_eq!(changed.criteria.as_ref().unwrap().any.len(), 2);
    assert_eq!(changed.order, made.order);
    assert_eq!(nexts(&changed), [3, 3], "it goes on from where it was");

    // Decided on what is no longer there.
    let late = ChangeRequest {
        criteria: Some(any(&[])),
        segments: Some(7),
        ..growing.clone()
    };
    let (outcome, stored) = change(&mut client, late).await.unwrap();
    assert_eq!(outcome, change_reply::Outcome::Different);
    assert_eq!(stored.as_ref(), Some(&changed));
    assert_eq!(list(&mut client).await, std::slice::from_ref(&changed));

    // The number of segments alone, which is no part of the version.
    let wider = ChangeRequest {
        version: changed.version.clone(),
        criteria: None,
        segments: Some(3),
        ..growing.clone()
    };
    let (outcome, stored) = change(&mut client, wider).await.unwrap();
    let stored = stored.unwrap();
    assert_eq!(outcome, change_reply::Outcome::Changed);
    assert_eq!(
        (&stored.version, &stored.criteria),
        (&changed.version, &changed.criteria)
    );
    assert_eq!(nexts(&stored), [3, 3, 3]);

    // Criteria without a criterion are every event, unlike no criteria.
    let all = ChangeRequest {
        version: changed.version.clone(),
        criteria: Some(any(&[])),
        ..growing.clone()
    };
    let (outcome, stored) = change(&mut client, all).await.unwrap();
    assert_eq!(outcome, change_reply::Outcome::Changed);
    assert_eq!(stored.unwrap().criteria, Some(any(&[])));

    let missing = ChangeRequest {
        name: "nobody".to_owned(),
        ..growing
    };
    assert_eq!(
        change(&mut client, missing).await.unwrap(),
        (change_reply::Outcome::Missing, None)
    );
}

#[tokio::test]
async fn of_changes_decided_on_the_same_version_one_is_made() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut one = subscriptions(&fixture, 0, "orders").await;
    let mut other = subscriptions(&fixture, 0, "orders").await;
    let (_, made) = create(&mut one, placed("mails")).await.unwrap();
    let growing = |name| ChangeRequest {
        name: "mails".to_owned(),
        version: made.version.clone(),
        criteria: Some(any(&[criterion(&["Placed"], None), criterion(&[name], None)])),
        segments: None,
    };
    let (first, second) = tokio::join!(
        change(&mut one, growing("Shipped")),
        change(&mut other, growing("Cancelled"))
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    let mut outcomes = [first.0, second.0];
    outcomes.sort();
    assert_eq!(
        outcomes,
        [change_reply::Outcome::Changed, change_reply::Outcome::Different]
    );
    let stored = list(&mut one).await.remove(0);
    let lost = if first.0 == change_reply::Outcome::Different {
        first.1
    } else {
        second.1
    };
    assert_eq!(lost, Some(stored), "whose change was not made sees the other's");
}

#[tokio::test]
async fn a_reset_and_a_deletion_are_answered_with_whether_there_was_something() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    append(&fixture, "orders", 5).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let (_, made) = create(&mut client, placed("mails")).await.unwrap();

    assert!(reset(&mut client, "mails", Some(5)).await.unwrap());
    let listed = list(&mut client).await.remove(0);
    assert_eq!(nexts(&listed), [5, 5]);
    assert_eq!(listed.version, made.version);
    assert!(reset(&mut client, "mails", Some(0)).await.unwrap());
    assert_eq!(nexts(&list(&mut client).await[0]), [0, 0]);
    assert!(!reset(&mut client, "nobody", Some(0)).await.unwrap());

    assert!(delete(&mut client, "mails").await.unwrap());
    assert!(!delete(&mut client, "mails").await.unwrap());
    assert_eq!(list(&mut client).await, []);
    // What is made under the name starts where it is told to.
    let anew = CreateRequest {
        next: Some(1),
        ..placed("mails")
    };
    let (outcome, stored) = create(&mut client, anew).await.unwrap();
    assert_eq!(outcome, create_reply::Outcome::Created);
    assert_eq!(nexts(&stored), [1, 1]);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one request after the other")]
async fn what_makes_no_sense_is_refused_and_changes_nothing() {
    let mut fixture = Fixture::without_servers("subscriptions-refused", lamport_server::Access::open()).await;
    fixture.limit_clients(Limits {
        stream_segments: 3,
        criteria_terms: 4,
        ..Limits::default()
    });
    fixture.add_server().await;
    fixture.context("orders").await;
    append(&fixture, "orders", 2).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let tag = |key: Vec<u8>| Some(Order { by: Some(By::Tag(key)) });
    let named = |name: &str| any(&[criterion(&[name], None)]);

    // Just within the bounds.
    for (index, request) in [
        CreateRequest {
            segments: 3,
            next: Some(2),
            ..placed(&"n".repeat(255))
        },
        CreateRequest {
            criteria: Some(any(&[criterion(&["a", "b", "c"], Some("1"))])),
            order: tag(vec![0; 2_048]),
            ..placed("within")
        },
        CreateRequest {
            order: Some(everything()),
            segments: 1,
            ..placed("total")
        },
    ]
    .into_iter()
    .enumerate()
    {
        let (outcome, _) = create(&mut client, request).await.unwrap();
        assert_eq!(outcome, create_reply::Outcome::Created, "{index}");
    }
    let before = list(&mut client).await;
    assert_eq!(before.len(), 3);

    for (expected, request) in [
        (Code::InvalidArgument, placed("")),
        (Code::InvalidArgument, placed(&"n".repeat(256))),
        (Code::InvalidArgument, placed("n\0")),
        (
            Code::InvalidArgument,
            CreateRequest {
                order: None,
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                order: Some(Order { by: None }),
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                order: tag(Vec::new()),
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                order: tag(vec![1; 2_049]),
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                order: Some(everything()),
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                segments: 0,
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                segments: -1,
                ..placed("n")
            },
        ),
        (
            Code::ResourceExhausted,
            CreateRequest {
                segments: 4,
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                next: None,
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                next: Some(-1),
                ..placed("n")
            },
        ),
        (
            Code::OutOfRange,
            CreateRequest {
                next: Some(3),
                ..placed("n")
            },
        ),
        (
            Code::InvalidArgument,
            CreateRequest {
                criteria: Some(named("a\0")),
                ..placed("n")
            },
        ),
        (
            Code::ResourceExhausted,
            CreateRequest {
                criteria: Some(any(&[criterion(&["a", "b", "c", "d"], Some("1"))])),
                ..placed("n")
            },
        ),
    ] {
        assert_eq!(
            code(create(&mut client, request.clone()).await, "create"),
            expected,
            "{request:?}"
        );
    }

    let stored = |name: &str| before.iter().find(|subscription| subscription.name == name).unwrap();
    let changing = |name: &str| ChangeRequest {
        name: name.to_owned(),
        version: stored(name).version.clone(),
        ..ChangeRequest::default()
    };
    for (expected, request) in [
        (
            Code::InvalidArgument,
            ChangeRequest {
                version: String::new(),
                ..changing("within")
            },
        ),
        (Code::InvalidArgument, changing("within")),
        (
            Code::InvalidArgument,
            ChangeRequest {
                segments: Some(0),
                ..changing("within")
            },
        ),
        (
            Code::ResourceExhausted,
            ChangeRequest {
                segments: Some(4),
                ..changing("within")
            },
        ),
        (
            Code::InvalidArgument,
            ChangeRequest {
                segments: Some(2),
                ..changing("total")
            },
        ),
        (
            Code::InvalidArgument,
            ChangeRequest {
                criteria: Some(named("a\0")),
                ..changing("within")
            },
        ),
        (
            Code::ResourceExhausted,
            ChangeRequest {
                criteria: Some(any(&[criterion(&["a", "b", "c", "d"], Some("1"))])),
                ..changing("within")
            },
        ),
    ] {
        assert_eq!(
            code(change(&mut client, request.clone()).await, "change"),
            expected,
            "{request:?}"
        );
    }

    for (expected, next) in [
        (Code::InvalidArgument, None),
        (Code::InvalidArgument, Some(-1)),
        (Code::OutOfRange, Some(3)),
    ] {
        assert_eq!(
            code(reset(&mut client, "within", next).await, "reset"),
            expected,
            "{next:?}"
        );
    }
    assert_eq!(
        code(reset(&mut client, "", Some(0)).await, "reset"),
        Code::InvalidArgument
    );
    assert_eq!(code(delete(&mut client, "").await, "delete"), Code::InvalidArgument);
    assert_eq!(list(&mut client).await, before);

    let mut nowhere = subscriptions(&fixture, 0, "nowhere").await;
    assert_eq!(code(create(&mut nowhere, placed("n")).await, "create"), Code::NotFound);
    let request = changing("within");
    let request = ChangeRequest {
        segments: Some(2),
        ..request
    };
    assert_eq!(code(change(&mut nowhere, request).await, "change"), Code::NotFound);
    assert_eq!(
        code(reset(&mut nowhere, "within", Some(0)).await, "reset"),
        Code::NotFound
    );
    assert_eq!(code(delete(&mut nowhere, "within").await, "delete"), Code::NotFound);
    assert_eq!(code(nowhere.list(ListRequest {}).await, "list"), Code::NotFound);
}

#[tokio::test]
async fn the_persistent_streams_of_axon_servers_clients_are_none() {
    let fixture = Fixture::start().await;
    let mut streams = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let request = CreateStreamRequest {
        stream_id: "projection".to_owned(),
        initialization_properties: Some(InitializationProperties {
            segments: 1,
            initial_position: 0,
            sequencing_policy: Some(SequencingPolicy {
                policy_name: "SequentialPerAggregatePolicy".to_owned(),
                parameter: Vec::new(),
            }),
            filter: String::new(),
            stream_name: "projection".to_owned(),
        }),
    };
    streams.create_stream(request).await.unwrap();
    let mut client = subscriptions(&fixture, 0, "orders").await;

    assert_eq!(list(&mut client).await, []);
    let refused = Code::FailedPrecondition;
    assert_eq!(code(create(&mut client, placed("projection")).await, "create"), refused);
    let changing = ChangeRequest {
        name: "projection".to_owned(),
        version: "1".to_owned(),
        criteria: None,
        segments: Some(2),
    };
    assert_eq!(code(change(&mut client, changing).await, "change"), refused);
    assert_eq!(code(reset(&mut client, "projection", Some(0)).await, "reset"), refused);
    assert_eq!(code(delete(&mut client, "projection").await, "delete"), refused);

    // Those clients see what is made here, with a text for what it selects.
    let request = CreateRequest {
        criteria: Some(any(&[criterion(&["Placed", "Shipped"], Some("7"))])),
        ..placed("mails")
    };
    create(&mut client, request).await.unwrap();
    let listed = drain(&mut streams.list_streams(ListStreamsRequest {}).await.unwrap().into_inner()).await;
    let shown: Vec<_> = listed
        .iter()
        .map(|stream| (stream.stream_id.as_str(), stream.filter.as_str(), stream.segments.len()))
        .collect();
    assert_eq!(
        shown,
        [("mails", "Placed or Shipped and order=7", 2), ("projection", "", 1)]
    );
}

#[tokio::test]
async fn a_listing_shows_how_far_each_segment_is_who_has_it_and_what_failed() {
    if common::embedded() {
        return;
    }
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    append(&fixture, "orders", 5).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    create(&mut client, placed("mails")).await.unwrap();
    create(&mut client, placed("invoices")).await.unwrap();

    let store = Store::connect(fixture.database_url()).await.unwrap();
    let (context, name, connection) = ("orders", "mails", "c-1");
    let selection = store.stream(context, name).await.unwrap().unwrap().selection;
    store
        .connect_to_stream(context, name, connection, "mailer-1", selection.as_deref())
        .await
        .unwrap();
    let held = store
        .rebalance_stream(context, name, connection, &[], &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(held.held.len(), 2);
    let epoch = held.held[0].epoch;
    assert!(
        store
            .confirm_stream_position(context, name, connection, 0, epoch, 3)
            .await
            .unwrap()
    );
    store
        .report_stream_error(context, name, connection, 1, epoch, "no such customer")
        .await
        .unwrap();

    let listed = list(&mut client).await;
    let names: Vec<_> = listed.iter().map(|subscription| subscription.name.as_str()).collect();
    assert_eq!(names, ["invoices", "mails"]);
    assert_eq!(
        listed[1].segments,
        [
            Segment {
                segment: 0,
                next: 4,
                consumer: "mailer-1".to_owned(),
                failure: String::new(),
            },
            Segment {
                segment: 1,
                next: 0,
                consumer: "mailer-1".to_owned(),
                failure: "no such customer".to_owned(),
            },
        ]
    );
    assert!(listed[0].segments.iter().all(|segment| segment.consumer.is_empty()));
}

/// One entry of the audit log: who asked, the action, the context, the access and the outcome.
type Audited = [String; 5];

/// What the servers of this process wrote to the audit log.
static AUDITED: Mutex<Vec<Audited>> = Mutex::new(Vec::new());

/// Collects the audit log of the servers of this process.
struct Collector;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Collector {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        #[derive(Default)]
        struct Fields(HashMap<&'static str, String>);
        impl tracing::field::Visit for Fields {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name(), value.to_owned());
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        if event.metadata().target() == AUDIT {
            let mut fields = Fields::default();
            event.record(&mut fields);
            let entry = ["subject", "action", "context", "access", "outcome"];
            let entry = entry.map(|name| fields.0.remove(name).unwrap_or_default());
            AUDITED.lock().unwrap().push(entry);
        }
    }
}

#[tokio::test]
async fn each_call_needs_its_role_and_the_ones_that_change_something_are_audited() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        use tracing_subscriber::layer::SubscriberExt as _;
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Collector))
            .expect("nothing else collects");
    });
    let issuer = Issuer::new();
    let fixture = Fixture::start_with(issuer.access().await).await;
    let created = reqwest::Client::new()
        .post(format!("{}/api/v1/contexts", fixture.http(0)))
        .bearer_auth(issuer.token("operator", &["lamport-system:admin"]))
        .json(&serde_json::json!({ "name": DEFAULT_CONTEXT }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    // The five calls, one after the other, with the code each is answered with.
    let calls = async |subject: &str, permission: &str| {
        let bearer = format!("Bearer {}", issuer.token(subject, &[permission]));
        let mut client = subscriptions_with(&fixture, 0, &[("authorization", &bearer)]).await;
        let version = create(&mut client, placed("mails")).await.map(|(_, made)| made.version);
        let changing = ChangeRequest {
            name: "mails".to_owned(),
            version: version.clone().unwrap_or_else(|_| "1".to_owned()),
            segments: Some(3),
            criteria: None,
        };
        let answers = [
            version.map(drop),
            change(&mut client, changing).await.map(drop),
            reset(&mut client, "mails", Some(1)).await.map(drop),
            delete(&mut client, "mails").await.map(drop),
            client.list(ListRequest {}).await.map(drop),
        ];
        answers.map(|answer| answer.map_or_else(|refusal| refusal.code(), |()| Code::Ok))
    };
    let audited = |subject: &str| -> Vec<Audited> {
        let entries = AUDITED.lock().unwrap();
        entries.iter().filter(|entry| entry[0] == subject).cloned().collect()
    };
    let entries = |subject: &str, outcomes: [&str; 4]| -> Vec<Audited> {
        let actions = ["Create", "Change", "Reset", "Delete"].into_iter().zip(outcomes);
        let entry = |(action, outcome): (&str, &str)| {
            let action = format!("lamport.v1.Subscriptions/{action}");
            [subject, &action, DEFAULT_CONTEXT, "write", outcome].map(str::to_owned)
        };
        actions.map(entry).collect()
    };

    let denied = Code::PermissionDenied;
    assert_eq!(
        calls("subscriber-writes", "default:write").await,
        // There is no event yet, so position 1 is beyond the head.
        [Code::Ok, Code::Ok, Code::OutOfRange, Code::Ok, Code::Ok]
    );
    assert_eq!(
        audited("subscriber-writes"),
        entries("subscriber-writes", ["allowed"; 4])
    );

    assert_eq!(
        calls("subscriber-reads", "default:read").await,
        [denied, denied, denied, denied, Code::Ok]
    );
    assert_eq!(audited("subscriber-reads"), entries("subscriber-reads", ["denied"; 4]));

    assert_eq!(calls("subscriber-elsewhere", "orders:admin").await, [denied; 5]);
    assert_eq!(
        audited("subscriber-elsewhere"),
        entries("subscriber-elsewhere", ["denied"; 4])
    );

    let mut nobody = subscriptions_with(&fixture, 0, &[(CONTEXT_METADATA_KEY, "nobodys")]).await;
    assert_eq!(
        code(delete(&mut nobody, "mails").await, "no token"),
        Code::Unauthenticated
    );
    let entries = AUDITED.lock().unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry[2] == "nobodys")
        .expect("it is audited");
    assert_eq!(
        entry,
        &["", "lamport.v1.Subscriptions/Delete", "nobodys", "write", "denied"].map(str::to_owned)
    );
}

/// A context that is deleted takes its subscriptions with it.
#[tokio::test]
async fn a_context_made_anew_has_none_of_the_subscriptions_before() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    create(&mut client, placed("mails")).await.unwrap();
    assert_eq!(list(&mut client).await.len(), 1);
    let deleted = reqwest::Client::new()
        .delete(format!("{}/api/v1/contexts/orders", fixture.http(0)))
        .send();
    assert!(deleted.await.unwrap().status().is_success());
    fixture.context("orders").await;
    assert_eq!(list(&mut client).await, []);
}
