//! The spans that a collector receives of calls, of the database and of queues.

mod support;

use std::collections::HashSet;
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures_util::future::join_all;
use lamport_frontend::proto::commands::{Command, InvokeRequest, answer as answered};
use lamport_frontend::proto::events::{Event, ReadRequest};
use lamport_telemetry::{Exporters, Headers, Otlp, export};
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{TraceService, TraceServiceServer};
use opentelemetry_proto::tonic::collector::trace::v1::{ExportTraceServiceRequest, ExportTraceServiceResponse};
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::trace::v1::Span;
use opentelemetry_proto::tonic::trace::v1::status::StatusCode;
use support::events::{append, appending, event, events, following, store};
use support::queries::{Answerer, Asker, found, queries, question};
use support::{Handler, Node, answer, channel, command, done, in_default, soon};
use tonic::client::Grpc;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;

/// The span that the calls of the tests belong to.
const CALLER: &str = "00f067aa0ba902b7";

/// The name of the span of a read.
const READ: &str = "lamport.events.v1.EventsService/Read";

/// What no span may contain.
const SECRET: &str = "hunter2";

/// The spans that arrived.
#[derive(Clone, Default)]
struct Received(Arc<Mutex<Vec<Span>>>);

#[tonic::async_trait]
impl TraceService for Received {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        // Nothing arrives without the header of the configuration.
        if request
            .metadata()
            .get("authorization")
            .is_none_or(|token| token != "Bearer token")
        {
            return Err(Status::unauthenticated("no token"));
        }
        let resources = request.into_inner().resource_spans.into_iter();
        let scopes = resources.flat_map(|resource| resource.scope_spans);
        self.0.lock().unwrap().extend(scopes.flat_map(|scope| scope.spans));
        Ok(Response::new(ExportTraceServiceResponse::default()))
    }
}

/// A collector in this process, which all tests of the process share.
struct Collector {
    received: Received,
    exporters: Exporters,
}

fn collector() -> &'static Collector {
    static COLLECTOR: OnceLock<Collector> = OnceLock::new();
    COLLECTOR.get_or_init(|| {
        let (ready, started) = mpsc::channel();
        // In a runtime of its own, because the one of a test ends with it.
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build();
            runtime.unwrap().block_on(async {
                let listener = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
                let otlp = Otlp {
                    traces: true,
                    endpoint: format!("http://{}", listener.local_addr().unwrap()),
                    headers: Headers("authorization=Bearer%20token".to_owned()),
                    ..Otlp::default()
                };
                let received = Received::default();
                let exporters = export(&otlp, false).unwrap();
                let service = TraceServiceServer::new(received.clone());
                ready.send(Collector { received, exporters }).unwrap();
                Server::builder()
                    .add_service(service)
                    .serve_with_incoming(listener)
                    .await
                    .unwrap();
            });
        });
        started.recv().unwrap()
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::new(), |text, byte| format!("{text}{byte:02x}"))
}

/// A trace of a caller.
struct Trace(String);

impl Trace {
    /// Each test needs a `number` of its own.
    fn new(number: u32) -> Self {
        Self(format!("{number:032x}"))
    }

    /// Makes `request` a part of the trace.
    fn with<T>(&self, message: T) -> Request<T> {
        self.flagged(message, "01")
    }

    fn flagged<T>(&self, message: T, flags: &str) -> Request<T> {
        let mut request = Request::new(message);
        let parent = format!("00-{}-{CALLER}-{flags}", self.0);
        request.metadata_mut().insert("traceparent", parent.parse().unwrap());
        request
    }

    /// The spans of the trace that have ended.
    async fn now(&self) -> Spans {
        let collector = collector();
        tokio::task::spawn_blocking(|| collector.exporters.flush())
            .await
            .unwrap();
        let received = collector.received.0.lock().unwrap();
        let ours = received.iter().filter(|span| hex(&span.trace_id) == self.0);
        Spans(ours.cloned().collect())
    }

    /// Waits until the spans `names` have ended.
    async fn spans(&self, names: &[&str]) -> Spans {
        let all = async {
            loop {
                let spans = self.now().await;
                if names.iter().all(|name| spans.0.iter().any(|span| span.name == *name)) {
                    return spans;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        if let Ok(spans) = tokio::time::timeout(Duration::from_secs(5), all).await {
            return spans;
        }
        panic!("{names:?} are not in {:?}", self.now().await)
    }
}

#[derive(Debug)]
struct Spans(Vec<Span>);

impl Spans {
    /// The only span with this name.
    fn one(&self, name: &str) -> &Span {
        let named: Vec<_> = self.0.iter().filter(|span| span.name == name).collect();
        assert_eq!(named.len(), 1, "{name}: {self:?}");
        named[0]
    }

    fn names(&self) -> Vec<&str> {
        let mut names: Vec<_> = self.0.iter().map(|span| span.name.as_str()).collect();
        names.sort_unstable();
        names
    }
}

/// The value of an attribute, if the span has it.
fn attribute(span: &Span, name: &str) -> Option<String> {
    let found = span.attributes.iter().find(|attribute| attribute.key == name)?;
    match found.value.clone()?.value? {
        Value::StringValue(text) => Some(text),
        Value::IntValue(number) => Some(number.to_string()),
        other => panic!("{other:?}"),
    }
}

/// A server whose calls are traced.
async fn traced() -> Node {
    collector();
    Node::start().await
}

fn secret_event() -> Event {
    Event {
        payload: SECRET.into(),
        ..event("Placed", SECRET)
    }
}

#[tokio::test]
async fn the_trace_of_a_caller_continues_in_the_server() {
    let trace = Trace::new(1);
    let node = traced().await;
    let mut client = events(&node).await;
    store(&mut client, vec![secret_event()]).await;
    let read = client.read(trace.with(ReadRequest::default())).await.unwrap();
    let responses = support::events::rest(read.into_inner()).await.unwrap();
    assert_eq!(responses[0].events.len(), 1);

    let spans = trace.spans(&[READ, "database.read_cached"]).await;
    let call = spans.one(READ);
    assert_eq!(hex(&call.parent_span_id), CALLER);
    for (name, value) in [
        ("rpc.system", "grpc"),
        ("rpc.service", "lamport.events.v1.EventsService"),
        ("rpc.method", "Read"),
        ("rpc.grpc.status_code", "0"),
        ("lamport.context", "default"),
    ] {
        assert_eq!(attribute(call, name).as_deref(), Some(value), "{name}");
    }
    let read = spans.one("database.read_cached");
    assert_eq!(read.parent_span_id, call.span_id);
    assert!(read.start_time_unix_nano >= call.start_time_unix_nano);
    assert!(read.end_time_unix_nano <= call.end_time_unix_nano);
    assert!(!format!("{spans:?}").contains(SECRET), "{spans:?}");
}

#[tokio::test]
async fn a_call_without_a_trace_begins_one() {
    let node = traced().await;
    let mut client = events(&node).await;
    store(&mut client, vec![event("Placed", "1")]).await;
    let collector = collector();
    tokio::task::spawn_blocking(|| collector.exporters.flush())
        .await
        .unwrap();
    let received = collector.received.0.lock().unwrap();
    let mut appends = received.iter().filter(|span| span.name.ends_with("/Append"));
    assert!(appends.any(|span| span.parent_span_id.is_empty()), "{received:?}");
}

/// The caller decides, so that a trace is complete or absent.
#[tokio::test]
async fn a_call_whose_caller_keeps_no_trace_has_no_span() {
    let trace = Trace::new(2);
    let node = traced().await;
    let mut client = events(&node).await;
    let request = trace.flagged(appending(vec![event("Placed", "1")], None), "00");
    append(&mut client, request).await.unwrap();
    let last = Trace::new(3);
    append(&mut client, last.with(appending(vec![event("Placed", "1")], None)))
        .await
        .unwrap();
    last.spans(&["lamport.events.v1.EventsService/Append"]).await;
    assert_eq!(trace.now().await.names(), [""; 0]);
}

/// The pages after the first one are read in tasks of their own, while the response is sent.
#[tokio::test]
async fn every_page_of_a_read_is_in_the_trace() {
    let trace = Trace::new(9);
    let node = traced().await;
    let mut client = events(&node).await;
    store(&mut client, vec![event("Placed", "1"); 600]).await;
    let read = client.read(trace.with(ReadRequest::default())).await.unwrap();
    support::events::rest(read.into_inner()).await.unwrap();
    let spans = trace.spans(&[READ]).await;
    let call = spans.one(READ);
    let pages = spans.0.iter().filter(|span| span.name == "database.read_cached");
    let parents: Vec<_> = pages.map(|page| &page.parent_span_id).collect();
    assert!(parents.len() >= 3, "{spans:?}");
    assert!(parents.iter().all(|parent| **parent == call.span_id), "{spans:?}");
}

#[tokio::test]
async fn a_failed_call_has_its_status() {
    let trace = Trace::new(4);
    let node = traced().await;
    let request = ReadRequest {
        limit: -1,
        ..ReadRequest::default()
    };
    events(&node).await.read(trace.with(request)).await.unwrap_err();
    let spans = trace.spans(&[READ]).await;
    let call = spans.one(READ);
    assert_eq!(attribute(call, "rpc.grpc.status_code").as_deref(), Some("3"));
    // The request is wrong, and not the server.
    assert_eq!(
        call.status.as_ref().map(|status| status.code()),
        Some(StatusCode::Unset)
    );

    let trace = Trace::new(10);
    let mut client = Grpc::new(in_default(channel(node.address).await));
    client.ready().await.unwrap();
    let path = PathAndQuery::from_static("/lamport.events.v1.EventsService/Invented");
    let codec = ProstCodec::<(), ()>::default();
    client.unary(trace.with(()), path, codec).await.unwrap_err();
    let spans = trace.spans(&["unknown/unknown"]).await;
    let call = spans.one("unknown/unknown");
    assert_eq!(attribute(call, "rpc.grpc.status_code").as_deref(), Some("12"));
    assert_eq!(
        call.status.as_ref().map(|status| status.code()),
        Some(StatusCode::Error)
    );
    assert!(!format!("{spans:?}").contains("Invented"), "{spans:?}");
}

/// One transaction stores the appends of several calls, and is in the trace of one of them.
#[tokio::test]
async fn appends_are_linked_to_the_transaction_that_stores_them() {
    const CALL: &str = "lamport.events.v1.EventsService/Append";
    // More than the library links by default.
    let traces: Vec<_> = (100..400).map(Trace::new).collect();
    let node = traced().await;
    let client = events(&node).await;
    let appends = traces.iter().map(|trace| {
        let (mut client, request) = (client.clone(), trace.with(appending(vec![secret_event()], None)));
        async move { append(&mut client, request).await.unwrap() }
    });
    join_all(appends).await;

    let mut all = Vec::new();
    for trace in &traces {
        all.push(trace.spans(&[CALL, "queue.append"]).await);
    }
    let spans = || all.iter().flat_map(|spans| &spans.0);
    let transactions: Vec<_> = spans().filter(|span| span.name == "database.append").collect();
    let links = transactions.iter().map(|transaction| transaction.links.len()).max();
    assert!(links > Some(128), "no transaction has enough appends: {links:?}");
    for spans in &all {
        let (call, queue) = (spans.one(CALL), spans.one("queue.append"));
        assert_eq!(queue.parent_span_id, call.span_id);
        let stored_by: HashSet<_> = transactions
            .iter()
            .filter(|transaction| {
                let of_this_call = transaction.parent_span_id == call.span_id;
                let linked = transaction.links.iter().any(|link| link.span_id == call.span_id);
                assert!(!(of_this_call && linked), "{transaction:?}");
                let back = queue.links.iter().any(|link| link.span_id == transaction.span_id);
                assert_eq!(linked, back, "{queue:?} and {transaction:?}");
                of_this_call || linked
            })
            .map(|transaction| &transaction.span_id)
            .collect();
        assert_eq!(stored_by.len(), 1, "{spans:?}");
    }
    assert!(!format!("{all:?}").contains(SECRET), "{all:?}");
}

#[tokio::test]
async fn a_command_has_its_name_and_its_time_in_the_queue() {
    const CALL: &str = "lamport.commands.v1.CommandsService/Invoke";
    let trace = Trace::new(5);
    let node = traced().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "Place", 0).await;
    let sent = Command {
        payload: SECRET.into(),
        ..command("c-1", "Place")
    };
    let mut invoking = client.clone();
    let request = trace.with(InvokeRequest {
        command: Some(sent.clone()),
        timeout_ms: None,
    });
    let invoked = tokio::spawn(async move { invoking.invoke(request).await });
    handler.hears_nothing().await;
    handler.say(support::permits(1)).await;
    let (delivery, received) = handler.received().await;
    assert_eq!(received, sent, "the trace is not in the command");
    handler
        .say(answer(delivery, answered::Outcome::Done(done(SECRET))))
        .await;
    soon(invoked).await.unwrap().unwrap();

    let spans = trace.spans(&[CALL, "queue.command"]).await;
    let (call, queue) = (spans.one(CALL), spans.one("queue.command"));
    assert_eq!(attribute(call, "lamport.command").as_deref(), Some("Place"));
    assert_eq!(queue.parent_span_id, call.span_id);
    let waited = Duration::from_nanos(queue.end_time_unix_nano - queue.start_time_unix_nano);
    // Less than the handler was silent for, because the command was on its way for a part of it.
    assert!(waited >= Duration::from_millis(50), "{waited:?}");
    assert!(queue.end_time_unix_nano < call.end_time_unix_nano);
    assert!(!format!("{spans:?}").contains(SECRET), "{spans:?}");
}

#[tokio::test]
async fn a_query_has_its_name_and_its_time_in_the_queue() {
    const CALL: &str = "lamport.queries.v1.QueriesService/Ask";
    let trace = Trace::new(6);
    let node = traced().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "Find", 1).await;
    let mut request = question("q-1", "Find");
    request.query.as_mut().unwrap().payload = SECRET.into();
    let asked = Asker::ask(&client, trace.with(request)).await;
    let (delivery, _) = handler.received().await;
    handler.answer(delivery, &[found(SECRET)]).await;
    handler.done(delivery).await;
    asked.rest().await.1.unwrap();

    let spans = trace.spans(&[CALL, "queue.query"]).await;
    let (call, queue) = (spans.one(CALL), spans.one("queue.query"));
    assert_eq!(attribute(call, "lamport.query").as_deref(), Some("Find"));
    assert_eq!(attribute(call, "rpc.grpc.status_code").as_deref(), Some("0"));
    assert_eq!(queue.parent_span_id, call.span_id);
    assert!(!format!("{spans:?}").contains(SECRET), "{spans:?}");
}

/// It can stay open for days, and nobody would see its span until then.
#[tokio::test]
async fn the_span_of_a_stream_ends_with_the_first_response() {
    const CALL: &str = "lamport.events.v1.EventsService/Follow";
    let trace = Trace::new(7);
    let node = traced().await;
    let mut client = events(&node).await;
    store(&mut client, vec![event("Placed", "1")]).await;
    let followed = client.follow(trace.with(following(0))).await.unwrap();
    let mut responses = followed.into_inner();
    soon(responses.message()).await.unwrap().unwrap();
    let spans = trace.spans(&[CALL]).await;
    let first = spans.names().len();

    // Later events are in no trace.
    store(&mut client, vec![event("Placed", "1")]).await;
    soon(responses.message()).await.unwrap().unwrap();
    assert_eq!(trace.now().await.names().len(), first, "{spans:?}");
}

/// A caller that leaves ends the call and everything in it.
#[tokio::test]
async fn a_call_that_is_given_up_ends_its_spans() {
    const CALL: &str = "lamport.commands.v1.CommandsService/Invoke";
    let node = traced().await;
    let client = node.client().await;
    let mut idle = Handler::connect(&client, "one", "Place", 0).await;
    let trace = Trace::new(8);
    let mut invoking = client.clone();
    let request = trace.with(InvokeRequest {
        command: Some(command("c-1", "Place")),
        timeout_ms: None,
    });
    let sent = tokio::spawn(async move { invoking.invoke(request).await });
    idle.hears_nothing().await;
    sent.abort();
    let spans = trace.spans(&[CALL, "queue.command"]).await;
    assert_eq!(attribute(spans.one(CALL), "rpc.grpc.status_code").as_deref(), Some("1"));
}
