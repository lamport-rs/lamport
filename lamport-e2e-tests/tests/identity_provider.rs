//! Calls with the tokens of an identity provider, which is Keycloak.

mod support;

use std::time::Duration;

use futures_util::stream::{self, StreamExt as _};
use lamport_frontend::proto::admin::contexts_service_client::ContextsServiceClient;
use lamport_frontend::proto::admin::{CreateContextRequest, ListContextsRequest};
use lamport_frontend::proto::commands::handle_response::Kind as Told;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use lamport_frontend::proto::events::{Event, ReadRequest};
use lamport_frontend::proto::queries::handle_response::Kind as Heard;
use lamport_frontend::proto::queries::{AskRequest, LiveQueryStarted, WatchRequest, ended};
use lamport_frontend::proto::subscriptions::consume_request::Kind as Said;
use lamport_frontend::proto::subscriptions::consume_response::Kind as Given;
use lamport_frontend::proto::subscriptions::{ConsumeRequest, CreateRequest, ListRequest, Subscription};
use lamport_frontend::proto::{commands, queries};
use lamport_server::{AccessControl, IdentityProvider};
use lamport_testing::{Application, Keycloak};
use prost::Message as _;
use support::events::{Events, Follower, appending, criterion, event, following, read, store};
use support::queries::{Answerer, Asker, Queries, Watcher, found, query, question};
use support::raw::Raw;
use support::subscriptions::{Consumer, Subscriptions, any, confirm, create, opening, placed};
use support::{
    Client, Handler, InDefault, Node, answer, channel, command, done, methods, open, outcome, reason, send,
    slow_channel, soon, unsubscribe, with_token,
};
use tokio::time::{Instant, sleep, sleep_until, timeout_at};
use tonic::client::Grpc;
use tonic::{Code, Status};

/// How long a token of [`SHORT_LIVED`] is accepted: its lifetime, and the tolerance for clocks that differ.
const ACCEPTED: Duration = Duration::from_secs(3 + 5);

const ADMIN: Application<'_> = Application {
    name: "admin",
    permissions: &["lamport-system:admin"],
    audience: "lamport",
    lifetime: 300,
};
const WRITER: Application<'_> = Application {
    name: "writer",
    permissions: &["default:write"],
    ..ADMIN
};
const SHORT_LIVED: Application<'_> = Application {
    name: "short-lived",
    lifetime: 3,
    ..WRITER
};

/// Time between two reads of the keys.
const REFRESH: Duration = Duration::from_millis(200);

/// Starts a server that accepts the tokens of the realm `lamport`, with the context `default`.
async fn restricted(keycloak: &Keycloak) -> Node {
    let node = Node::without_contexts(|config| {
        config.access = AccessControl::IdentityProvider(IdentityProvider {
            // With the keys of both, only the issuer tells their tokens apart.
            key_sources: vec![keycloak.keys("lamport"), keycloak.keys("other")],
            key_refresh_interval: Some(REFRESH),
            ca_file: Some(keycloak.authority().to_owned()),
            issuer: keycloak.issuer("lamport"),
            audience: Some("lamport".to_owned()),
            permissions_claim: "permissions".to_owned(),
            permissions_regex: None,
        });
    })
    .await;
    let admin = connection(&node, &keycloak.token("lamport", "admin").await).await;
    let name = "default".to_owned();
    let mut contexts = ContextsServiceClient::new(admin);
    contexts.create_context(CreateContextRequest { name }).await.unwrap();
    node
}

async fn connection(node: &Node, token: &str) -> InDefault {
    with_token(channel(node.address).await, token)
}

/// Makes a call that is open to every caller with a valid token.
async fn call(node: &Node, token: &str) -> Result<(), Status> {
    let mut contexts = ContextsServiceClient::new(connection(node, token).await);
    contexts.list_contexts(ListContextsRequest {}).await.map(drop)
}

fn token_invalid() -> (Code, String) {
    (Code::Unauthenticated, "TOKEN_INVALID".to_owned())
}

/// A subscription whose description is longer than what a client receives before it reads.
fn described_at_length(name: &str) -> CreateRequest {
    let names: Vec<_> = (0..1_000).map(|number| format!("{number:0>200}")).collect();
    let names: Vec<_> = names.iter().map(String::as_str).collect();
    CreateRequest {
        criteria: Some(any(&[criterion(&names, None)])),
        ..placed(name)
    }
}

/// The first message of a call that stays open until its token expires.
fn first_message(method: &str, subscription: &Subscription, head: i64) -> Vec<u8> {
    let name = "held";
    match method {
        "/lamport.commands.v1.CommandsService/Handle" => {
            let kind = Some(open(name));
            commands::HandleRequest { kind }.encode_to_vec()
        }
        "/lamport.queries.v1.QueriesService/Handle" => {
            let kind = Some(support::queries::open(name));
            queries::HandleRequest { kind }.encode_to_vec()
        }
        "/lamport.subscriptions.v1.SubscriptionsService/Consume" => {
            let kind = Some(Said::Open(opening(subscription, name, 1)));
            ConsumeRequest { kind }.encode_to_vec()
        }
        "/lamport.queries.v1.QueriesService/Ask" => AskRequest {
            query: Some(query("asked", "unanswered")),
            timeout_ms: None,
        }
        .encode_to_vec(),
        "/lamport.queries.v1.QueriesService/Watch" => WatchRequest {
            query: Some(query("watched", "unanswered")),
            timeout_ms: None,
        }
        .encode_to_vec(),
        "/lamport.events.v1.EventsService/Follow" => following(head).encode_to_vec(),
        "/lamport.events.v1.EventsService/Read" => ReadRequest::default().encode_to_vec(),
        "/lamport.subscriptions.v1.SubscriptionsService/List" => ListRequest {}.encode_to_vec(),
        other => panic!("this test has to hold {other} open until its token expires"),
    }
}

#[tokio::test]
async fn keycloak_tokens_end_each_call_with_a_stream_of_responses() {
    let keycloak = Keycloak::start(&[ADMIN, WRITER, SHORT_LIVED]).await;
    let node = restricted(&keycloak).await;
    let writer = connection(&node, &keycloak.token("lamport", "writer").await).await;
    let large = Event {
        payload: vec![0; 1_000_000],
        ..event("Stored", "1")
    };
    store(&mut Events::new(writer.clone()), vec![large; 12]).await;
    let mut subscriptions = Subscriptions::new(writer.clone());
    for name in ["a", "b", "c"] {
        create(&mut subscriptions, described_at_length(name)).await.unwrap();
    }
    let (_, subscription) = create(&mut subscriptions, placed("consumed")).await.unwrap();
    let mut silent = Answerer::connect(&Queries::new(writer.clone()), "silent", "unanswered", 10).await;
    let mut handler = Handler::connect(&Client::new(writer), "late", "slow", 1).await;

    let token = keycloak.token("lamport", "short-lived").await;
    let start = Instant::now();
    let single = send(&Client::new(connection(&node, &token).await), command("1", "slow"));
    let (delivery, _) = handler.received().await;
    let mut calls = Vec::new();
    for method in methods().into_iter().filter(|method| method.has_responses) {
        let first = first_message(&method.path, &subscription, 12);
        let channel = with_token(slow_channel(&node).await, &token);
        calls.push(tokio::spawn(async move {
            let mut client = Grpc::new(channel).max_decoding_message_size(usize::MAX);
            client.ready().await.unwrap();
            let rest = if method.has_requests {
                stream::pending().boxed()
            } else {
                stream::empty().boxed()
            };
            let request = tonic::Request::new(stream::iter([first]).chain(rest));
            let begun = client.streaming(request, method.path.parse().unwrap(), Raw::default());
            let mut responses = soon(begun).await.unwrap().into_inner();
            // These two end once the client has read everything, so it waits until the token has expired.
            if ["/Read", "/List"].iter().any(|name| method.path.ends_with(name)) {
                sleep_until(start + ACCEPTED + Duration::from_secs(1)).await;
            }
            let end = loop {
                match responses.message().await {
                    Ok(Some(_response)) => {}
                    Ok(None) => panic!("{} ended with OK", method.path),
                    Err(end) => break end,
                }
            };
            assert_eq!(reason(&end), token_invalid(), "{}", method.path);
            // The expiry is a whole second.
            let (after, least) = (start.elapsed(), ACCEPTED.saturating_sub(Duration::from_secs(1)));
            assert!(after >= least, "{} ended after {after:?}", method.path);
        }));
    }
    assert_eq!(calls.len(), 8);
    for call in calls {
        let limit = start + ACCEPTED + Duration::from_secs(4);
        timeout_at(limit, call).await.expect("a call is still open").unwrap();
    }

    // The query and the live query are over for the handler as well.
    let mut over = 0;
    while over < 2 {
        over += usize::from(matches!(
            silent.told().await,
            Heard::LiveQueryEnded(_) | Heard::Cancelled(_)
        ));
    }
    // A call with a single response continues until it is done, and a new call is refused.
    handler
        .say(answer(delivery, commands::answer::Outcome::Done(done("late"))))
        .await;
    assert!(matches!(outcome(single).await.unwrap(), Outcome::Done(_)));
    assert_eq!(reason(&call(&node, &token).await.unwrap_err()), token_invalid());
}

/// What each part of the next test does [`STEPS`] times, which takes longer than a token is accepted.
const STEPS: i64 = 400;

/// Waits for the time of `step`.
async fn step(start: Instant, step: i64) {
    sleep_until(start + Duration::from_millis(25) * u32::try_from(step).unwrap()).await;
}

/// The time at which a client replaces the streams of a token.
const REPLACED: Duration = Duration::from_secs(2);

async fn send_commands(client: &Client, start: Instant) {
    for number in 0..STEPS {
        step(start, number).await;
        let outcome = outcome(send(client, command(&number.to_string(), "name"))).await;
        assert!(matches!(outcome, Ok(Outcome::Done(_))), "command {number}: {outcome:?}");
    }
}

/// Answers `told` if it is a command, and returns whether it was.
async fn answer_command(handler: &mut Handler, told: Told) -> bool {
    let Told::Delivery(delivery) = told else { return false };
    let outcome = commands::answer::Outcome::Done(done("done"));
    handler.say(answer(delivery.id, outcome)).await;
    true
}

/// Handles commands, and moves from `old` to `new`.
async fn handle_commands(old: &Client, new: &Client, start: Instant) {
    let mut handler = Handler::connect(old, "one", "name", 10_000).await;
    while let Ok(told) = timeout_at(start + REPLACED, handler.told()).await {
        answer_command(&mut handler, told).await;
    }
    let mut next = Handler::connect(new, "one", "name", 10_000).await;
    handler.say(unsubscribe("name")).await;
    loop {
        let told = handler.told().await;
        if !answer_command(&mut handler, told).await {
            break;
        }
    }
    handler.complete();
    handler.end().await.unwrap();
    loop {
        let told = next.told().await;
        answer_command(&mut next, told).await;
    }
}

async fn send_queries(client: &Queries, start: Instant) {
    for number in 0..STEPS {
        step(start, number).await;
        let asker = Asker::ask(client, question(&number.to_string(), "name")).await;
        let (results, outcome) = asker.rest().await;
        assert!(
            matches!(outcome, Ok(ended::Outcome::Done(_))),
            "query {number}: {outcome:?}"
        );
        assert_eq!(results, [found("result")]);
    }
}

/// Answers `heard` if it is a query.
async fn answer_query(handler: &mut Answerer, heard: &Heard) {
    if let Heard::Delivery(delivery) = heard {
        handler.answer(delivery.id, &[found("result")]).await;
        handler.done(delivery.id).await;
    }
}

/// Handles queries, and moves from `old` to `new`.
async fn handle_queries(old: &Queries, new: &Queries, start: Instant) {
    let mut handler = Answerer::connect(old, "one", "name", 10_000).await;
    while let Ok(heard) = timeout_at(start + REPLACED, handler.told()).await {
        answer_query(&mut handler, &heard).await;
    }
    let mut next = Answerer::connect(new, "one", "name", 10_000).await;
    handler.say(support::queries::unsubscribe(&["name"])).await;
    loop {
        let heard = handler.told().await;
        answer_query(&mut handler, &heard).await;
        if matches!(heard, Heard::Unsubscribed(_)) {
            break;
        }
    }
    handler.complete();
    handler.end().await.unwrap();
    loop {
        let heard = next.told().await;
        answer_query(&mut next, &heard).await;
    }
}

async fn append_events(client: &mut Events, start: Instant) {
    for number in 0..STEPS {
        step(start, number).await;
        store(client, vec![event("Placed", "1")]).await;
    }
}

/// Confirms the events in `given`, and adds their positions to `done`.
async fn confirm_events(consumer: &Consumer, given: Given, done: &mut Vec<i64>) {
    if let Given::Delivery(delivery) = given {
        done.extend(delivery.events.iter().map(|event| event.position));
        consumer.say(confirm(delivery.grant, done.last().unwrap() + 1)).await;
    }
}

/// Consumes every event once, and moves from `old` to `new`.
async fn consume(old: &Subscriptions, new: &Subscriptions, subscription: &Subscription, first: i64, start: Instant) {
    let mut done = Vec::new();
    let mut consumer = Consumer::open(old, subscription, "one", 10).await;
    while let Ok(given) = timeout_at(start + REPLACED, consumer.told()).await {
        confirm_events(&consumer, given, &mut done).await;
    }
    // Events that are on their way are not confirmed, so the new stream receives them.
    consumer.leave();
    while soon(consumer.told.message()).await.unwrap().is_some() {}
    assert_ne!(done, [0_i64; 0]);
    let mut next = Consumer::open(new, subscription, "one", 10).await;
    while done.last() != Some(&(first + STEPS - 1)) {
        let given = next.told().await;
        confirm_events(&next, given, &mut done).await;
    }
    assert!(done.into_iter().eq(first..first + STEPS));
}

/// Follows with `old` until its token has expired, and continues with `new`.
async fn follow(old: &mut Events, new: &mut Events, first: i64) {
    let (mut seen, mut next) = (Vec::new(), first);
    let mut follower = Follower::start(old, following(first)).await;
    let end = loop {
        match follower.next().await {
            Ok(response) => {
                seen.extend(response.events.iter().map(|event| event.position));
                next = response.next;
            }
            Err(end) => break end,
        }
    };
    assert_eq!(reason(&end), token_invalid());
    assert!(seen.len() < 400, "the token expired too late for this test");
    let mut follower = Follower::start(new, following(next)).await;
    while next < first + STEPS {
        let (positions, further) = follower.positions().await;
        seen.extend(positions);
        next = further;
    }
    assert!(seen.into_iter().eq(first..first + STEPS));
}

/// Reads the large events below `before` with `old` until its token has expired, and the rest with `new`.
async fn read_late(old: &mut Events, new: &mut Events, before: i64, start: Instant) {
    let mut request = ReadRequest {
        before: Some(before),
        ..ReadRequest::default()
    };
    let mut responses = old.read(request.clone()).await.unwrap().into_inner();
    sleep_until(start + ACCEPTED + Duration::from_secs(1)).await;
    let mut seen = Vec::new();
    let end = loop {
        match soon(responses.message()).await {
            Ok(response) => seen.extend(response.expect("the read ended with OK").events),
            Err(end) => break end,
        }
    };
    assert_eq!(reason(&end), token_invalid());
    request.from = seen.last().unwrap().position + 1;
    let rest = read(new, request).await.unwrap();
    seen.extend(rest.into_iter().flat_map(|response| response.events));
    assert!(seen.iter().map(|event| event.position).eq(0..before));
}

/// Answers each live query with the number of the last step, and sends the next ones as updates.
async fn handle_live_queries(client: &Queries, start: Instant) {
    let mut handler = Answerer::connect(client, "state", "state", 10).await;
    let (mut last, mut open) = (0, Vec::new());
    loop {
        match timeout_at(start + Duration::from_millis(25) * (last + 1), handler.told()).await {
            Ok(Heard::LiveQueryStarted(LiveQueryStarted { id, .. })) => open.push(id),
            Ok(Heard::LiveQueryEnded(ended)) => open.retain(|id| *id != ended.live_query_id),
            Ok(Heard::Delivery(delivery)) => {
                handler.answer(delivery.id, &[found(&last.to_string())]).await;
                handler.done(delivery.id).await;
            }
            Ok(_other) => {}
            Err(_next_step) => {
                last += 1;
                for id in &open {
                    handler.update(*id, &last.to_string()).await;
                }
            }
        }
    }
}

/// The number in a result.
fn number(result: &queries::QueryResult) -> i64 {
    std::str::from_utf8(&result.payload).unwrap().parse().unwrap()
}

/// Sees every update, and moves from `old` to `new`.
async fn watch(old: &Queries, new: &Queries, start: Instant) {
    let mut watcher = Watcher::watch(old, question("first", "state")).await;
    let mut last = number(&watcher.current().await[0]);
    while let Ok(update) = timeout_at(start + REPLACED, watcher.update()).await {
        assert_eq!(number(&update), last + 1);
        last += 1;
    }
    let mut next = Watcher::watch(new, question("second", "state")).await;
    let current = number(&next.current().await[0]);
    while last < current {
        assert_eq!(number(&watcher.update().await), last + 1);
        last += 1;
    }
    drop(watcher);
    for expected in current + 1..STEPS {
        assert_eq!(number(&next.update().await), expected);
    }
}

#[tokio::test]
async fn keycloak_tokens_are_replaced_without_a_loss() {
    let keycloak = Keycloak::start(&[ADMIN, WRITER, SHORT_LIVED]).await;
    let node = restricted(&keycloak).await;
    let new = connection(&node, &keycloak.token("lamport", "writer").await).await;
    let large = Event {
        payload: vec![0; 1_000_000],
        ..event("Stored", "1")
    };
    let first = 12;
    let events = || Events::new(new.clone()).max_decoding_message_size(usize::MAX);
    store(&mut events(), vec![large; 12]).await;
    let (_, subscription) = create(&mut Subscriptions::new(new.clone()), placed("consumed"))
        .await
        .unwrap();

    let token = keycloak.token("lamport", "short-lived").await;
    let start = Instant::now();
    let old = connection(&node, &token).await;
    let slow = with_token(slow_channel(&node).await, &token);
    let (commands, queries) = (Client::new(new.clone()), Queries::new(new.clone()));
    let (old_commands, old_queries) = (Client::new(old.clone()), Queries::new(old.clone()));
    let (old_consumers, consumers) = (Subscriptions::new(old.clone()), Subscriptions::new(new.clone()));
    let mut slow = Events::new(slow).max_decoding_message_size(usize::MAX);
    let (mut old_events, mut followed, mut appended, mut read) = (Events::new(old), events(), events(), events());
    let handlers = async {
        tokio::join!(
            handle_commands(&old_commands, &commands, start),
            handle_queries(&old_queries, &queries, start),
            handle_live_queries(&queries, start),
        );
    };
    let clients = async {
        // The handlers have connected by then.
        sleep(Duration::from_millis(500)).await;
        tokio::join!(
            send_commands(&commands, start),
            send_queries(&queries, start),
            watch(&old_queries, &queries, start),
        );
    };
    let with_events = async {
        tokio::join!(
            append_events(&mut appended, start),
            consume(&old_consumers, &consumers, &subscription, first, start),
            follow(&mut old_events, &mut followed, first),
            read_late(&mut slow, &mut read, first, start),
        );
    };
    tokio::select! {
        () = handlers => unreachable!("the handlers never end"),
        ((), ()) = async { tokio::join!(clients, with_events) } => {}
    }
    assert!(
        start.elapsed() > ACCEPTED,
        "the old streams have to end by their replacement, not with the test"
    );
}

/// Waits until `token` is accepted, or refused.
async fn becomes(node: &Node, token: &str, accepted: bool) {
    soon(async {
        while call(node, token).await.is_ok() != accepted {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn keycloak_tokens_are_accepted_by_issuer_audience_and_key() {
    let elsewhere = Application {
        name: "elsewhere",
        audience: "elsewhere",
        ..WRITER
    };
    let reader = Application {
        name: "reader",
        permissions: &["default:read"],
        ..WRITER
    };
    let keycloak = Keycloak::start(&[ADMIN, WRITER, elsewhere, reader]).await;
    let node = restricted(&keycloak).await;
    for (realm, application) in [("other", "writer"), ("lamport", "elsewhere")] {
        let token = keycloak.token(realm, application).await;
        let refused = call(&node, &token).await.unwrap_err();
        assert_eq!(reason(&refused), token_invalid(), "{application} of {realm}");
    }
    let reader = connection(&node, &keycloak.token("lamport", "reader").await).await;
    let mut events = Events::new(reader);
    read(&mut events, ReadRequest::default()).await.unwrap();
    let refused = events
        .append(appending(vec![event("Placed", "1")], None))
        .await
        .unwrap_err();
    assert_eq!(reason(&refused), (Code::PermissionDenied, "ROLE_MISSING".to_owned()));

    let first = keycloak.token("lamport", "writer").await;
    call(&node, &first).await.unwrap();
    keycloak.add_key().await;
    let second = keycloak.token("lamport", "writer").await;
    becomes(&node, &second, true).await;
    call(&node, &first).await.unwrap();
    keycloak.remove_first_key().await;
    becomes(&node, &first, false).await;
    call(&node, &second).await.unwrap();

    // An outage of the identity provider affects no token.
    keycloak.remove_realm().await;
    let status = keycloak.status(&keycloak.keys("lamport")).await.unwrap();
    assert!(!status.is_success(), "{status}");
    sleep(REFRESH * 5).await;
    call(&node, &second).await.unwrap();
    keycloak.stop().await;
    assert_eq!(keycloak.status(&keycloak.keys("lamport")).await, None);
    sleep(REFRESH * 5).await;
    call(&node, &second).await.unwrap();
    call(&node, &first).await.unwrap_err();
}
