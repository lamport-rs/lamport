//! The JSON API behind the web UI, the embedded UI, and the standalone UI server.

use lamport_tests as common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::Form;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::routing;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use common::commands::{self, command, start};
use common::identity::Issuer;
use common::queries;
use common::{EVENTUALLY, Fixture, domain_event, event};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{AppendEventsRequest, Event as TaggedBody, Tag, TaggedEvent};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::{CreateStreamRequest, InitializationProperties, SequencingPolicy};
use lamport_server::SsoSettings;
use lamport_server::security::tls::ClientTls;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::net::TcpListener;

async fn get(url: String) -> Value {
    let response = reqwest::get(&url).await.expect("the request is sent");
    assert!(response.status().is_success(), "{url} answered {}", response.status());
    response.json().await.expect("the answer is JSON")
}

/// Asks for `url` until `ready` holds of the answer, and returns the last answer.
async fn get_until(url: &str, ready: impl Fn(&Value) -> bool) -> Value {
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    loop {
        let answer = get(url.to_owned()).await;
        if ready(&answer) || tokio::time::Instant::now() > deadline {
            return answer;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn the_api_lists_handlers_and_accepted_commands() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let api = format!("{}/api/v1/contexts", fixture.http(0));

    let none = json!({ "commands": [], "queries": [] });
    assert_eq!(get(format!("{api}/orders/handlers")).await, none);
    let nothing = json!({ "deadlineMs": null, "names": [], "oldest": [] });
    assert_eq!(get(format!("{api}/orders/commands")).await, nothing);
    for listed in ["commands", "handlers"] {
        let missing = reqwest::get(format!("{api}/missing/{listed}")).await.unwrap();
        assert_eq!(missing.status(), 404, "{listed}");
    }

    let mut commanded = commands::Handler::connect(channel.clone(), "worker-1");
    commanded.subscribe("book").await;
    let _asked = queries::Handler::of(&channel, "reader-1", "projections", "seats").await;
    let handlers = get_until(&format!("{api}/orders/handlers"), |answer| {
        answer["commands"][0].is_object() && answer["queries"][0].is_object()
    })
    .await;
    assert_eq!(
        handlers,
        json!({
            "commands": [{ "name": "book", "client": "worker-1", "node": "node-0", "loadFactor": 100 }],
            "queries": [{ "name": "seats", "client": "reader-1", "component": "projections", "node": "node-0" }],
        })
    );

    let accepting = reqwest::Client::new()
        .put(format!("{api}/orders/commands"))
        .json(&json!({ "deadlineMs": 3_600_000 }))
        .send()
        .await
        .unwrap();
    assert_eq!(accepting.status(), 204);
    let first = start(&channel, command("c-1", "book"));
    let url = format!("{api}/orders/commands");
    get_until(&url, |answer| answer["oldest"][0].is_object()).await;
    let second = start(&channel, command("c-2", "cancel"));
    let mut open = get_until(&url, |answer| {
        // The two are read one after the other, so one may show a command before the other.
        answer["oldest"][1].is_object() && answer["names"][1].is_object()
    })
    .await;
    for (index, id) in ["c-1", "c-2"].into_iter().enumerate() {
        let listed = open["oldest"][index].take();
        assert_eq!((&listed["id"], &listed["node"]), (&json!(id), &json!("node-0")));
        let (age, left) = (
            listed["ageMs"].as_u64().unwrap(),
            listed["remainingMs"].as_u64().unwrap(),
        );
        assert!(age < 60_000, "{age}");
        assert!((3_500_000..=3_600_000).contains(&left), "{left}");
    }
    assert_eq!(open["deadlineMs"], 3_600_000);
    assert_eq!(
        open["names"],
        json!([{ "name": "book", "commands": 1 }, { "name": "cancel", "commands": 1 }])
    );
    first.abort();
    second.abort();
}

#[tokio::test]
#[allow(clippy::too_many_lines, reason = "one walk through the API reads best in one place")]
async fn the_api_lists_events_aggregates_streams_and_nodes() {
    let fixture = Fixture::start().await;
    let api = format!("{}/api/v1", fixture.http(0));
    let client = reqwest::Client::new();

    let created = client
        .post(format!("{api}/contexts"))
        .json(&json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let duplicate = client
        .post(format!("{api}/contexts"))
        .json(&json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), 409);
    let invalid = client
        .post(format!("{api}/contexts"))
        .json(&json!({ "name": "no spaces" }))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), 400);

    let mut store = EventStoreClient::new(fixture.channel("orders").await);
    let mut events = vec![event("loose", 5)];
    events.extend((0..4).map(|index| domain_event(&format!(r#"{{"step":{index}}}"#), "order-1", index)));
    store.append_event(tokio_stream::iter(events)).await.unwrap();
    store
        .append_snapshot(domain_event("state", "order-1", 2))
        .await
        .unwrap();

    let contexts = get(format!("{api}/contexts")).await;
    // The one node leads the context; where it is reached depends on the port it got, and in
    // which term on what took an epoch before.
    let endpoint = contexts[0]["leaderEndpoint"].clone();
    let epoch = contexts[0]["leaderEpoch"].clone();
    assert!(epoch.as_i64() > Some(0), "{epoch}");
    assert!(
        endpoint
            .as_str()
            .is_some_and(|url| url.starts_with("http://localhost:"))
    );
    assert_eq!(
        contexts,
        json!([{
            "name": "orders",
            "replicationGroup": "orders",
            "dcb": true,
            "events": 5,
            "snapshots": 1,
            "commandDeadlineMs": null,
            "leader": "node-0",
            "leaderEndpoint": endpoint,
            "leaderEpoch": epoch,
        }])
    );

    let page = get(format!("{api}/contexts/orders/events?limit=2")).await;
    let tokens: Vec<i64> = page["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["sequence"].as_i64().unwrap())
        .collect();
    assert_eq!((tokens, &page["next"]), (vec![4, 3], &json!(3)));
    let older = get(format!("{api}/contexts/orders/events?limit=10&before=3")).await;
    assert_eq!(older["rows"].as_array().unwrap().len(), 3);
    assert_eq!(older["next"], Value::Null);

    let newest = &page["rows"][0];
    assert_eq!(newest["payload"], r#"{"step":3}"#);
    assert_eq!(
        newest["tags"],
        json!([{ "key": "Aggregate", "value": "order-1" }, { "key": "AGGREGATE_ID", "value": "order-1" }]),
        "an aggregate event is a tagged event"
    );

    let history = get(format!("{api}/contexts/orders/aggregates/order-1")).await;
    assert_eq!(
        (
            history["events"].as_array().unwrap().len(),
            history["snapshots"].as_array().unwrap().len()
        ),
        (4, 1)
    );
    let sequences = |page: &Value, of: &str| -> Vec<i64> {
        let rows = page[of].as_array().unwrap().iter();
        rows.map(|row| row["sequence"].as_i64().unwrap()).collect()
    };
    assert_eq!(history["next"], Value::Null);
    store
        .append_snapshot(domain_event("state", "order-1", 4))
        .await
        .unwrap();
    let oldest = get(format!("{api}/contexts/orders/aggregates/order-1?limit=3")).await;
    assert_eq!(
        (sequences(&oldest, "events"), &oldest["next"]),
        (vec![1, 2, 3], &json!(4))
    );
    assert_eq!(sequences(&oldest, "snapshots"), [4, 2], "newest first");
    let rest = get(format!("{api}/contexts/orders/aggregates/order-1?limit=1&from=4")).await;
    assert_eq!(sequences(&rest, "events"), [4]);
    assert_eq!(
        sequences(&rest, "snapshots"),
        [4],
        "as many as the page's limit, the newest"
    );

    assert_eq!(
        client
            .get(format!("{api}/contexts/missing/events"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );

    let mut streams = PersistentStreamServiceClient::new(fixture.channel("orders").await);
    let properties = InitializationProperties {
        segments: 2,
        initial_position: 2,
        sequencing_policy: Some(SequencingPolicy {
            policy_name: "SequentialPolicy".to_owned(),
            parameter: Vec::new(),
        }),
        filter: String::new(),
        stream_name: "projection".to_owned(),
    };
    streams
        .create_stream(CreateStreamRequest {
            stream_id: "p1".to_owned(),
            initialization_properties: Some(properties),
        })
        .await
        .unwrap();
    let listed = get(format!("{api}/contexts/orders/streams")).await;
    assert_eq!(listed["head"], 4);
    assert_eq!(
        listed["streams"][0]["segments"][0],
        json!({ "segment": 0, "position": 1, "behind": 3, "clientId": "", "error": "" })
    );

    let reset = client
        .post(format!("{api}/contexts/orders/streams/p1/reset"))
        .json(&json!({ "to": "head" }))
        .send()
        .await
        .unwrap();
    assert_eq!(reset.status(), 204);
    assert_eq!(
        get(format!("{api}/contexts/orders/streams")).await["streams"][0]["segments"][1]["behind"],
        0
    );
    let bad_reset = client
        .post(format!("{api}/contexts/orders/streams/p1/reset"))
        .json(&json!({ "to": "nowhere" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_reset.status(), 400);
    assert_eq!(
        client
            .delete(format!("{api}/contexts/orders/streams/p1"))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(
        get(format!("{api}/contexts/orders/streams")).await["streams"],
        json!([])
    );

    assert_eq!(
        client
            .delete(format!("{api}/contexts/orders"))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(get(format!("{api}/contexts")).await, json!([]));
}

#[tokio::test]
async fn the_api_lists_tagged_events_with_their_tags() {
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let tagged = |id: &str, tags: Vec<Tag>| TaggedEvent {
        event: Some(TaggedBody {
            identifier: id.to_owned(),
            name: "enrolled".to_owned(),
            ..TaggedBody::default()
        }),
        tag: tags,
    };
    let request = AppendEventsRequest {
        condition: None,
        event: vec![
            tagged(
                "e0",
                vec![Tag {
                    key: b"course".to_vec(),
                    value: b"rust".to_vec(),
                }],
            ),
            tagged("e1", Vec::new()),
        ],
    };
    store.append(tokio_stream::iter(vec![request])).await.unwrap();

    let page = get(format!("{}/api/v1/contexts/courses/events", fixture.http(0))).await;
    assert_eq!(page["dcb"], true);
    assert_eq!(page["rows"][0]["identifier"], "e1");
    assert_eq!(page["rows"][1]["tags"], json!([{ "key": "course", "value": "rust" }]));
}

#[tokio::test]
async fn the_ui_is_served_by_the_server_and_by_the_standalone_ui_server() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let standalone = format!("http://{}", listener.local_addr().unwrap());
    let upstream = fixture.http(0);
    tokio::spawn(async move { axum::serve(listener, lamport_ui::standalone(&upstream)).await });

    for base in [fixture.http(0), standalone.clone()] {
        let index = reqwest::get(format!("{base}/")).await.unwrap();
        assert!(
            index.headers()["content-type"]
                .to_str()
                .unwrap()
                .starts_with("text/html")
        );
        assert!(index.text().await.unwrap().contains("/ui/app.js"));
        for (asset, kind) in [("app.js", "text/javascript"), ("app.css", "text/css")] {
            let response = reqwest::get(format!("{base}/ui/{asset}")).await.unwrap();
            assert!(response.headers()["content-type"].to_str().unwrap().starts_with(kind));
        }
        let contexts = get(format!("{base}/api/v1/contexts")).await;
        assert_eq!(contexts[0]["name"], "orders");
        assert!(get(format!("{base}/api/v1/cluster")).await["version"].is_string());
        let script = reqwest::get(format!("{base}/ui/app.js"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            script.contains(r#"["processors", "Processors"]"#),
            "the app has a page for event processors"
        );
        let processors = get(format!("{base}/api/v1/contexts/orders/processors")).await;
        assert_eq!(processors["processors"], json!([]));
        assert_eq!(processors["strategies"][1]["name"], "threadNumber");
    }

    // The standalone server relays writes and the node's error answers unchanged.
    let client = reqwest::Client::new();
    let created = client
        .post(format!("{standalone}/api/v1/contexts"))
        .json(&json!({ "name": "billing" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let strategy = client
        .put(format!(
            "{standalone}/api/v1/contexts/orders/processors/invoices/strategy?tokenStore=store"
        ))
        .json(&json!({ "strategy": "threadNumber" }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        strategy.status(),
        204,
        "a change to a processor is relayed with its query"
    );
    let refused = client
        .post(format!("{standalone}/api/v1/contexts/orders/processors/invoices/pause"))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 404);
    assert_eq!(
        refused.json::<Value>().await.unwrap()["message"],
        "no such event processor"
    );
    let missing = client
        .get(format!("{standalone}/api/v1/contexts/missing/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
    assert!(missing.json::<Value>().await.unwrap()["message"].is_string());

    let unreachable = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let orphan = format!("http://{}", unreachable.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(unreachable, lamport_ui::standalone("http://127.0.0.1:1")).await });
    assert_eq!(
        reqwest::get(format!("{orphan}/api/v1/contexts"))
            .await
            .unwrap()
            .status(),
        502
    );
}

#[tokio::test]
async fn the_standalone_ui_server_turns_to_another_node_when_one_cannot_be_reached() {
    let mut fixture = Fixture::start().await;
    let second = fixture.add_server().await;
    fixture.context("orders").await;

    // Nothing listens where the first of the three is said to be.
    let nowhere = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unreachable = format!("http://{}", nowhere.local_addr().unwrap());
    drop(nowhere);
    let upstreams = format!("{unreachable}, {}/,{}", fixture.http(0), fixture.http(second));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let standalone = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, lamport_ui::standalone(&upstreams)).await });

    let contexts = get(format!("{standalone}/api/v1/contexts")).await;
    assert_eq!(contexts[0]["name"], "orders");

    // The node that answered goes away: reads and writes go on through the one that is left.
    fixture.stop(0).await;
    let contexts = get(format!("{standalone}/api/v1/contexts")).await;
    assert_eq!(contexts[0]["name"], "orders");
    let created = reqwest::Client::new()
        .post(format!("{standalone}/api/v1/contexts"))
        .json(&json!({ "name": "billing" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);

    // With no node left the UI says so.
    fixture.stop(second).await;
    let answer = reqwest::get(format!("{standalone}/api/v1/contexts")).await.unwrap();
    assert_eq!(answer.status(), 502);
}

// ---- Signing in with an identity provider -------------------------------------------------

/// What the fake identity provider remembers of the sign-in under way.
#[derive(Clone, Default)]
struct SignIn {
    challenge: Arc<Mutex<Option<String>>>,
}

/// Code the fake provider issues.
const CODE: &str = "the-code";

/// Starts an identity provider that signs every user in as an administrator of the system
/// and checks the code verifier and the client secret, and returns its URL.
async fn identity_provider(issuer: Arc<Issuer>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let sign_in = SignIn::default();
    let discovery = {
        let base = base.clone();
        move || async move {
            axum::Json(json!({
                "issuer": base,
                "authorization_endpoint": format!("{base}/authorize"),
                "token_endpoint": format!("{base}/token"),
            }))
        }
    };
    let authorize = |State(sign_in): State<SignIn>, Query(query): Query<HashMap<String, String>>| async move {
        assert_eq!(query["response_type"], "code");
        assert_eq!(query["client_id"], "lamport-ui");
        assert_eq!(query["code_challenge_method"], "S256");
        assert!(query["scope"].split(' ').any(|scope| scope == "openid"));
        *sign_in.challenge.lock().unwrap() = Some(query["code_challenge"].clone());
        let back = format!("{}?code={CODE}&state={}", query["redirect_uri"], query["state"]);
        (StatusCode::FOUND, [(header::LOCATION, back)])
    };
    let token = move |State(sign_in): State<SignIn>, headers: HeaderMap, Form(form): Form<HashMap<String, String>>| {
        let issuer = Arc::clone(&issuer);
        async move {
            let secret = format!("Basic {}", STANDARD.encode("lamport-ui:s3cret"));
            let challenge = sign_in.challenge.lock().unwrap().clone().unwrap_or_default();
            let verified = URL_SAFE_NO_PAD.encode(Sha256::digest(form["code_verifier"].as_bytes()));
            if headers.get(header::AUTHORIZATION).and_then(|value| value.to_str().ok()) != Some(secret.as_str())
                || form["grant_type"] != "authorization_code"
                || form["code"] != CODE
                || verified != challenge
            {
                return (StatusCode::BAD_REQUEST, axum::Json(json!({ "error": "invalid_grant" })));
            }
            let token = issuer.token("operator", &["lamport-system:admin"]);
            (
                StatusCode::OK,
                axum::Json(json!({ "access_token": token, "id_token": "unused", "token_type": "Bearer" })),
            )
        }
    };
    let router = axum::Router::new()
        .route("/.well-known/openid-configuration", routing::get(discovery))
        .route("/authorize", routing::get(authorize))
        .route("/token", routing::post(token))
        .with_state(sign_in);
    tokio::spawn(async move { axum::serve(listener, router).await });
    base
}

/// Returns the value of the cookie `name` that `response` sets.
fn set_cookie(response: &reqwest::Response, name: &str) -> Option<String> {
    response
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find_map(|cookie| {
            let (pair, _) = cookie.split_once(';').unwrap_or((cookie, ""));
            let (key, value) = pair.split_once('=')?;
            (key == name).then(|| value.to_owned())
        })
}

#[tokio::test]
async fn the_ui_signs_its_users_in_with_the_identity_provider() {
    let issuer = Arc::new(Issuer::new());
    let provider = identity_provider(Arc::clone(&issuer)).await;
    let mut fixture = Fixture::without_servers("node", issuer.access().await).await;
    fixture.sign_in_with(SsoSettings {
        provider_url: provider.clone(),
        client_id: "lamport-ui".to_owned(),
        client_secret: Some("s3cret".to_owned()),
        // Where the browser would reach the UI; the test takes the browser's part itself.
        callback_url: "http://lamport.test/auth/sso/callback".to_owned(),
        scopes: lamport_ui::sso::DEFAULT_SCOPES.map(str::to_owned).to_vec(),
        use_id_token_as_bearer: false,
        provider_tls: ClientTls::default(),
    });
    fixture.add_server().await;
    let base = fixture.http(0);
    let browser = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    let config: Value = browser
        .get(format!("{base}/auth/config"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(config, json!({ "sso": true }));

    // The UI sends the browser to the provider, and keeps the state of the sign-in.
    let started = browser.get(format!("{base}/auth/sso")).send().await.unwrap();
    assert_eq!(started.status(), 303);
    let to_provider = started.headers()[header::LOCATION].to_str().unwrap().to_owned();
    assert!(
        to_provider.starts_with(&format!("{provider}/authorize?")),
        "{to_provider}"
    );
    let flow = set_cookie(&started, "lamport_sso").expect("the sign-in is kept in a cookie");

    // The provider sends the browser back with a code.
    let signed_in = browser.get(&to_provider).send().await.unwrap();
    let back = signed_in.headers()[header::LOCATION].to_str().unwrap().to_owned();
    let query = back
        .strip_prefix("http://lamport.test/auth/sso/callback?")
        .expect("back to the callback");

    // A callback that does not match the sign-in under way is refused.
    let forged = browser
        .get(format!("{base}/auth/sso/callback?code={CODE}&state=forged"))
        .header(header::COOKIE, format!("lamport_sso={flow}"))
        .send()
        .await
        .unwrap();
    assert_eq!(forged.status(), 400);
    let elsewhere = browser
        .get(format!("{base}/auth/sso/callback?{query}"))
        .send()
        .await
        .unwrap();
    assert_eq!(elsewhere.status(), 400, "a sign-in started in another browser");

    // The UI exchanges the code and hands the provider's token to the app.
    let back = browser
        .get(format!("{base}/auth/sso/callback?{query}"))
        .header(header::COOKIE, format!("lamport_sso={flow}"))
        .send()
        .await
        .unwrap();
    assert_eq!(back.status(), 303);
    assert_eq!(back.headers()[header::LOCATION], "/");
    let token = set_cookie(&back, "lamport_token").expect("the token is handed to the app");

    // The node accepts the token, and nothing without it.
    let contexts = browser
        .get(format!("{base}/api/v1/contexts"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(contexts.status(), 200);
    let anonymous = browser.get(format!("{base}/api/v1/contexts")).send().await.unwrap();
    assert_eq!(anonymous.status(), 403);
}

#[tokio::test]
async fn without_an_identity_provider_the_ui_does_not_sign_users_in() {
    let fixture = Fixture::start().await;
    let base = fixture.http(0);
    let config: Value = reqwest::get(format!("{base}/auth/config"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(config, json!({ "sso": false }));
    let started = reqwest::get(format!("{base}/auth/sso")).await.unwrap();
    assert_eq!(started.status(), 404);
}
