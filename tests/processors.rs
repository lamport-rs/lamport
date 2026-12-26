//! Event processor administration: clients report their event processors over the platform
//! channel, every node lists them, and an operation on a processor reaches the clients that
//! run it as instructions, whichever nodes they are connected to. The web UI's JSON API does
//! the same as the gRPC service.

use std::time::Duration;

use lamport_tests as common;

use common::{ContextChannel, EVENTUALLY, Fixture, INSTRUCTION_TIMEOUT, QUIET, drain, next};
use lamport_frontend::proto::compat::processor::{
    CLIENT_DISCONNECTED_CODE, EXECUTION_FAILED_CODE, INSTRUCTION_TIMEOUT_CODE, MODE_TRACKING, MODE_UNKNOWN,
    MOVE_NO_THREADS, MOVE_UNKNOWN_TARGET, NOT_FOUND,
};
use lamport_frontend::proto::compat::{ERROR_CODE_METADATA_KEY, OTHER_ERROR_CODE};
use lamport_frontend::proto::grpc::admin::context_admin_service_client::ContextAdminServiceClient;
use lamport_frontend::proto::grpc::admin::event_processor_admin_service_client::EventProcessorAdminServiceClient;
use lamport_frontend::proto::grpc::admin::{
    AdminActionResult, EventProcessor, EventProcessorIdentifier, LoadBalanceRequest, MoveSegment,
    Result as ActionResult,
};
use lamport_frontend::proto::grpc::control::event_processor_info::SegmentStatus;
use lamport_frontend::proto::grpc::control::platform_inbound_instruction::Request as Inbound;
use lamport_frontend::proto::grpc::control::platform_outbound_instruction::Request as Outbound;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::control::{
    ClientIdentification, EventProcessorInfo, PlatformInboundInstruction, PlatformOutboundInstruction,
};
use lamport_frontend::proto::grpc::{Component, ErrorMessage, InstructionAck, InstructionResult};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status, Streaming};

/// How long at most a rebalancing run that came to nothing waits to be made again.
const RUN_AGAIN: Duration = Duration::from_secs(25);

type Admin = EventProcessorAdminServiceClient<ContextChannel>;

/// An application's platform connection as a test drives it.
struct Client {
    instructions: Streaming<PlatformOutboundInstruction>,
    requests: Option<mpsc::Sender<PlatformInboundInstruction>>,
}

impl Client {
    /// Connects and registers as the instance `client_id` of the application `component`.
    async fn connect(channel: ContextChannel, client_id: &str, component: &str) -> Self {
        Self::connect_as(channel, client_id, component, "5.0.0").await
    }

    /// Connects and registers as a client library of the given version.
    async fn connect_as(channel: ContextChannel, client_id: &str, component: &str, version: &str) -> Self {
        let (requests, inbound) = mpsc::channel(64);
        let registration = ClientIdentification {
            client_id: client_id.to_owned(),
            component_name: component.to_owned(),
            version: version.to_owned(),
            ..ClientIdentification::default()
        };
        requests
            .send(PlatformInboundInstruction {
                request: Some(Inbound::Register(registration)),
                instruction_id: "register".to_owned(),
            })
            .await
            .unwrap();
        let mut instructions = PlatformServiceClient::new(channel)
            .open_stream(ReceiverStream::new(inbound))
            .await
            .expect("the call opens")
            .into_inner();
        let acknowledged = next(&mut instructions).await;
        assert!(
            matches!(acknowledged.request, Some(Outbound::Ack(_))),
            "{acknowledged:?}"
        );
        Self {
            instructions,
            requests: Some(requests),
        }
    }

    async fn send(&self, request: Inbound, instruction_id: &str) {
        let requests = self.requests.as_ref().expect("the client has not hung up");
        requests
            .send(PlatformInboundInstruction {
                request: Some(request),
                instruction_id: instruction_id.to_owned(),
            })
            .await
            .expect("the instruction is queued");
    }

    /// Reports the status of an event processor, as a client does every couple of seconds.
    async fn report(&self, info: EventProcessorInfo) {
        self.send(Inbound::EventProcessorInfo(info), "").await;
    }

    /// Reads the next instruction of the server, leaving out its acknowledgements.
    async fn next_instruction(&mut self) -> PlatformOutboundInstruction {
        loop {
            let instruction = next(&mut self.instructions).await;
            if !matches!(instruction.request, Some(Outbound::Ack(_))) {
                return instruction;
            }
        }
    }

    /// Answers an instruction with a result, as a current client does once it has acted.
    async fn answer(&self, instruction_id: &str, error: Option<ErrorMessage>) {
        let result = InstructionResult {
            instruction_id: instruction_id.to_owned(),
            success: error.is_none(),
            error,
        };
        self.send(Inbound::Result(result), "").await;
    }

    async fn succeed(&self, instruction_id: &str) {
        self.answer(instruction_id, None).await;
    }

    async fn fail(&self, instruction_id: &str, code: &str, message: &str) {
        let error = ErrorMessage {
            message: message.to_owned(),
            error_code: code.to_owned(),
            ..ErrorMessage::default()
        };
        self.answer(instruction_id, Some(error)).await;
    }

    /// Acknowledges an instruction, which is all a client says before it acts.
    async fn acknowledge(&self, instruction_id: &str) {
        let ack = InstructionAck {
            instruction_id: instruction_id.to_owned(),
            success: true,
            error: None,
        };
        self.send(Inbound::Ack(ack), "").await;
    }

    /// Asserts that the server sends nothing for a while.
    async fn assert_no_instruction(&mut self) {
        if let Ok(instruction) = tokio::time::timeout(QUIET, self.instructions.next()).await {
            panic!("expected no instruction, got {instruction:?}");
        }
    }

    /// Asserts that the server asks for the release of no segment for a while.
    async fn assert_no_release(&mut self) {
        let release = async {
            loop {
                let instruction = self.next_instruction().await;
                if matches!(instruction.request, Some(Outbound::ReleaseSegment(_))) {
                    return instruction;
                }
            }
        };
        if let Ok(instruction) = tokio::time::timeout(QUIET, release).await {
            panic!("expected no release, got {instruction:?}");
        }
    }

    /// Ends the client's side of the call, as an application that stops does.
    fn hang_up(&mut self) {
        self.requests = None;
    }
}

/// Builds the status of a running tracking processor that holds `segments`, each given as
/// `(segment, one part of)`, and has two more threads to spare.
fn processor(name: &str, segments: &[(i32, i32)]) -> EventProcessorInfo {
    EventProcessorInfo {
        processor_name: name.to_owned(),
        mode: MODE_TRACKING.to_owned(),
        active_threads: i32::try_from(segments.len()).unwrap(),
        running: true,
        segment_status: segments
            .iter()
            .map(|&(segment_id, one_part_of)| SegmentStatus {
                segment_id,
                one_part_of,
                caught_up: true,
                token_position: 10,
                ..SegmentStatus::default()
            })
            .collect(),
        available_threads: 2,
        token_store_identifier: "store".to_owned(),
        is_streaming_processor: true,
        ..EventProcessorInfo::default()
    }
}

async fn listed(admin: &mut Admin) -> Vec<EventProcessor> {
    drain(&mut admin.get_all_event_processors(()).await.unwrap().into_inner()).await
}

/// Lists the processors until the listing satisfies `done`, failing the test if it never does.
async fn listed_until(admin: &mut Admin, done: impl Fn(&[EventProcessor]) -> bool) -> Vec<EventProcessor> {
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    loop {
        let processors = listed(admin).await;
        if done(&processors) {
            return processors;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the listing never became what was expected: {processors:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// Returns the clients running each listed processor, by processor name.
fn clients(processors: &[EventProcessor]) -> Vec<(String, Vec<String>)> {
    processors
        .iter()
        .map(|processor| {
            (
                processor.identifier.as_ref().unwrap().processor_name.clone(),
                processor
                    .client_instance
                    .iter()
                    .map(|instance| instance.client_id.clone())
                    .collect(),
            )
        })
        .collect()
}

/// Names the processor `name` of the token store the test processors use, in the context of
/// the call.
fn identifier(name: &str) -> EventProcessorIdentifier {
    EventProcessorIdentifier {
        processor_name: name.to_owned(),
        token_store_identifier: "store".to_owned(),
        context_name: String::new(),
    }
}

/// An operation in progress: the call is made, and the test plays the clients meanwhile.
type Operation = JoinHandle<Result<tonic::Response<AdminActionResult>, Status>>;

fn pausing(admin: &Admin, name: &str) -> Operation {
    let (mut admin, identifier) = (admin.clone(), identifier(name));
    tokio::spawn(async move { admin.pause_event_processor(identifier).await })
}

/// Waits for an operation to end and returns its result.
async fn ended(operation: Operation) -> Result<ActionResult, Status> {
    let response = tokio::time::timeout(EVENTUALLY, operation)
        .await
        .expect("the operation ends in time")
        .expect("the call does not panic")?;
    Ok(response.into_inner().result())
}

/// Returns a status message as it is sent: the error code in brackets, then the reason.
fn coded(code: &str, reason: &str) -> String {
    format!("[{code}] {reason}")
}

fn error_code(status: &Status) -> &str {
    status
        .metadata()
        .get(ERROR_CODE_METADATA_KEY)
        .expect("the status carries an error code")
        .to_str()
        .unwrap()
}

/// Connects two instances of `billing` that run the processor `invoices` with a segment each,
/// the first to node 0 and the second to `second_node`, and waits until both are listed.
async fn two_instances(fixture: &Fixture, admin: &mut Admin, second_node: usize) -> (Client, Client) {
    let first = Client::connect(fixture.channel_to(0, "orders").await, "billing-1", "billing").await;
    let second = Client::connect(fixture.channel_to(second_node, "orders").await, "billing-2", "billing").await;
    first.report(processor("invoices", &[(0, 2)])).await;
    second.report(processor("invoices", &[(1, 2)])).await;
    listed_until(admin, |processors| {
        processors.len() == 1 && processors[0].client_instance.len() == 2
    })
    .await;
    (first, second)
}

#[tokio::test]
async fn reported_processors_are_listed_with_their_instances_and_segments() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    assert_eq!(listed(&mut admin).await, []);

    let client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let mut status = processor("invoices", &[(0, 2), (1, 2)]);
    status.segment_status[1].error_state = "handler failed".to_owned();
    status.segment_status[1].replaying = true;
    client.report(status).await;

    let processors = listed_until(&mut admin, |processors| !processors.is_empty()).await;
    assert_eq!(processors.len(), 1);
    let invoices = &processors[0];
    let identifier = invoices.identifier.as_ref().unwrap();
    assert_eq!(
        (
            identifier.processor_name.as_str(),
            identifier.token_store_identifier.as_str(),
            identifier.context_name.as_str()
        ),
        ("invoices", "store", "")
    );
    assert_eq!((invoices.mode.as_str(), invoices.is_streaming), (MODE_TRACKING, true));
    assert_eq!(invoices.load_balancing_strategy_name, "");
    let instance = &invoices.client_instance[0];
    assert_eq!(
        (instance.client_id.as_str(), instance.is_running, instance.max_capacity),
        ("billing-1", true, 4)
    );
    let first = &instance.claimed_segment[0];
    assert_eq!(
        (
            first.id,
            first.one_part_of,
            first.claimed_by.as_str(),
            first.is_caught_up
        ),
        (0, 2, "billing-1", true)
    );
    assert_eq!(
        (first.token_position, first.is_in_error, first.is_replaying),
        (10, false, false)
    );
    let second = &instance.claimed_segment[1];
    assert_eq!(
        (
            second.id,
            second.is_in_error,
            second.error.as_str(),
            second.is_replaying
        ),
        (1, true, "handler failed", true)
    );
}

#[tokio::test]
async fn a_report_replaces_the_one_before() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    client.report(processor("invoices", &[(0, 1)])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;

    let mut stopped = processor("invoices", &[]);
    stopped.running = false;
    client.report(stopped).await;

    let processors = listed_until(&mut admin, |processors| !processors[0].client_instance[0].is_running).await;
    assert_eq!(processors[0].client_instance[0].claimed_segment, []);
}

#[tokio::test]
async fn processors_reported_to_one_node_are_listed_by_another() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let client = Client::connect(fixture.channel_to(other, "orders").await, "billing-1", "billing").await;
    client.report(processor("invoices", &[(0, 1)])).await;

    let mut admin = Admin::new(fixture.channel_to(0, "orders").await);
    let processors = listed_until(&mut admin, |processors| !processors.is_empty()).await;
    assert_eq!(
        clients(&processors),
        [("invoices".to_owned(), vec!["billing-1".to_owned()])]
    );
}

#[tokio::test]
async fn instances_of_one_processor_are_grouped_and_differing_modes_read_unknown() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let first = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let second = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    let elsewhere = Client::connect(fixture.channel("payments").await, "billing-3", "billing").await;

    first.report(processor("invoices", &[(0, 2)])).await;
    first.report(processor("reminders", &[(0, 1)])).await;
    let mut subscribing = processor("invoices", &[(1, 2)]);
    subscribing.mode = "Subscribing".to_owned();
    subscribing.is_streaming_processor = false;
    second.report(subscribing).await;
    elsewhere.report(processor("invoices", &[(0, 1)])).await;

    let processors = listed_until(&mut admin, |processors| {
        processors.len() == 3 && processors[0].client_instance.len() == 2
    })
    .await;
    assert_eq!(
        clients(&processors),
        [
            (
                "invoices".to_owned(),
                vec!["billing-1".to_owned(), "billing-2".to_owned()]
            ),
            ("reminders".to_owned(), vec!["billing-1".to_owned()]),
            ("invoices".to_owned(), vec!["billing-3".to_owned()]),
        ],
        "one processor per name, token store, and context"
    );
    assert_eq!(
        (processors[0].mode.as_str(), processors[0].is_streaming),
        (MODE_UNKNOWN, false)
    );
    assert_eq!(
        (processors[2].mode.as_str(), processors[2].is_streaming),
        (MODE_TRACKING, true)
    );
}

#[tokio::test]
async fn processors_are_listed_by_component() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let billing = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let shipping = Client::connect(fixture.channel("orders").await, "shipping-1", "shipping").await;
    billing.report(processor("invoices", &[(0, 2)])).await;
    shipping.report(processor("invoices", &[(1, 2)])).await;
    shipping.report(processor("parcels", &[(0, 1)])).await;
    listed_until(&mut admin, |processors| {
        processors.len() == 2 && processors[0].client_instance.len() == 2
    })
    .await;

    let by_component = |component: &str| {
        let mut admin = admin.clone();
        let component = Component {
            component: component.to_owned(),
        };
        async move {
            let mut stream = admin
                .get_event_processors_by_component(component)
                .await
                .unwrap()
                .into_inner();
            clients(&drain(&mut stream).await)
        }
    };
    assert_eq!(
        by_component("shipping").await,
        [
            ("invoices".to_owned(), vec!["shipping-1".to_owned()]),
            ("parcels".to_owned(), vec!["shipping-1".to_owned()]),
        ]
    );
    assert_eq!(
        by_component("billing").await,
        [("invoices".to_owned(), vec!["billing-1".to_owned()])]
    );
    assert_eq!(by_component("nobody").await, []);
}

#[tokio::test]
async fn a_processor_leaves_the_listing_when_its_client_disconnects() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let mut leaving = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let mut staying = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    leaving.report(processor("invoices", &[(0, 2)])).await;
    staying.report(processor("invoices", &[(1, 2)])).await;
    listed_until(&mut admin, |processors| {
        processors.len() == 1 && processors[0].client_instance.len() == 2
    })
    .await;

    leaving.hang_up();

    let processors = listed_until(&mut admin, |processors| processors[0].client_instance.len() == 1).await;
    assert_eq!(
        clients(&processors),
        [("invoices".to_owned(), vec!["billing-2".to_owned()])]
    );
    staying.assert_no_instruction().await;
}

#[tokio::test]
async fn what_a_vanished_node_left_behind_is_neither_listed_nor_kept() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let database = sqlx::PgPool::connect(fixture.database_url()).await.unwrap();
    // In one statement, so that the node cannot remove the connection in between.
    sqlx::query(
        "WITH gone AS (INSERT INTO platform_clients (id, context, client_id, component, version, node, seen_at) \
         VALUES ('gone', 'orders', 'billing-1', 'billing', '5.0.0', 'node-9', now() - interval '1 minute') \
         RETURNING id) \
         INSERT INTO processor_instances (stream_id, processor, token_store, info) \
         SELECT id, 'invoices', 'store', '' FROM gone",
    )
    .execute(&database)
    .await
    .unwrap();

    assert_eq!(listed(&mut admin).await, []);

    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    loop {
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM processor_instances")
            .fetch_one(&database)
            .await
            .unwrap();
        if left == 0 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "the rows are never removed");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn the_balancing_strategies_are_disabled_and_thread_number() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);

    let strategies = drain(&mut admin.get_balancing_strategies(()).await.unwrap().into_inner()).await;

    let strategies: Vec<_> = strategies
        .iter()
        .map(|strategy| (strategy.strategy.as_str(), strategy.label.as_str()))
        .collect();
    assert_eq!(strategies, [("disabled", "Disabled"), ("threadNumber", "Threads")]);
}

#[tokio::test]
async fn the_other_administration_services_are_not_implemented() {
    let fixture = Fixture::start().await;
    let mut contexts = ContextAdminServiceClient::new(fixture.channel("orders").await);

    let refused = contexts.get_contexts(()).await.expect_err("the service is not served");

    assert_eq!(refused.code(), Code::Unimplemented);
}

#[tokio::test]
async fn pausing_reaches_every_instance_and_waits_for_each_result() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let (mut first, mut second) = two_instances(&fixture, &mut admin, 0).await;

    let pause = pausing(&admin, "invoices");

    let to_first = first.next_instruction().await;
    let to_second = second.next_instruction().await;
    let Some(Outbound::PauseEventProcessor(reference)) = &to_first.request else {
        panic!("expected a pause, got {to_first:?}");
    };
    assert_eq!(reference.processor_name, "invoices");
    assert!(
        matches!(to_second.request, Some(Outbound::PauseEventProcessor(_))),
        "{to_second:?}"
    );
    assert_ne!(to_first.instruction_id, "");
    assert_eq!(to_first.instruction_id, to_second.instruction_id);

    first.succeed(&to_first.instruction_id).await;
    tokio::time::sleep(QUIET).await;
    assert!(!pause.is_finished(), "the second instance has not answered");
    second.succeed(&to_second.instruction_id).await;

    assert_eq!(ended(pause).await.unwrap(), ActionResult::Success);
    first.assert_no_instruction().await;
}

#[tokio::test]
async fn starting_reaches_a_client_connected_to_another_node() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let mut admin = Admin::new(fixture.channel_to(0, "orders").await);
    let (mut first, mut second) = two_instances(&fixture, &mut admin, other).await;

    let start = tokio::spawn({
        let mut admin = admin.clone();
        async move { admin.start_event_processor(identifier("invoices")).await }
    });

    let to_first = first.next_instruction().await;
    let to_second = second.next_instruction().await;
    assert!(
        matches!(to_first.request, Some(Outbound::StartEventProcessor(_))),
        "{to_first:?}"
    );
    assert!(
        matches!(to_second.request, Some(Outbound::StartEventProcessor(_))),
        "{to_second:?}"
    );
    second.succeed(&to_second.instruction_id).await;
    first.succeed(&to_first.instruction_id).await;

    assert_eq!(ended(start).await.unwrap(), ActionResult::Success);
}

#[tokio::test]
async fn an_operation_names_its_processor_by_name_token_store_and_context() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let mut client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    client.report(processor("invoices", &[(0, 1)])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;

    let unknown = admin
        .pause_event_processor(identifier("reminders"))
        .await
        .expect_err("nobody runs the processor");
    assert_eq!(
        (unknown.code(), unknown.message()),
        (Code::NotFound, coded(NOT_FOUND.0, "no such event processor").as_str())
    );
    assert_eq!(error_code(&unknown), NOT_FOUND.0);

    let other_store = EventProcessorIdentifier {
        token_store_identifier: "another".to_owned(),
        ..identifier("invoices")
    };
    let refused = admin
        .pause_event_processor(other_store)
        .await
        .expect_err("no such token store");
    assert_eq!(refused.code(), Code::NotFound);

    let mut elsewhere = Admin::new(fixture.channel("payments").await);
    let refused = elsewhere
        .pause_event_processor(identifier("invoices"))
        .await
        .expect_err("the processor runs in another context");
    assert_eq!(refused.code(), Code::NotFound);
    client.assert_no_instruction().await;

    let named = EventProcessorIdentifier {
        context_name: "orders".to_owned(),
        ..identifier("invoices")
    };
    let pause = tokio::spawn(async move { elsewhere.pause_event_processor(named).await });
    let instruction = client.next_instruction().await;
    client.succeed(&instruction.instruction_id).await;
    assert_eq!(ended(pause).await.unwrap(), ActionResult::Success);
}

#[tokio::test]
async fn a_failing_result_fails_the_call_with_the_clients_error() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let (mut first, mut second) = two_instances(&fixture, &mut admin, 0).await;

    let pause = pausing(&admin, "invoices");
    let instruction = first.next_instruction().await;
    second.next_instruction().await;
    first
        .fail(
            &instruction.instruction_id,
            EXECUTION_FAILED_CODE,
            "the handler refused",
        )
        .await;

    let failed = ended(pause).await.expect_err("an instance failed");
    assert_eq!(
        (failed.code(), failed.message()),
        (
            Code::Internal,
            coded(EXECUTION_FAILED_CODE, "the handler refused").as_str()
        )
    );
    assert_eq!(error_code(&failed), EXECUTION_FAILED_CODE);

    let pause = pausing(&admin, "invoices");
    let instruction = first.next_instruction().await;
    first.fail(&instruction.instruction_id, "", "no reason given").await;
    let failed = ended(pause).await.expect_err("an instance failed");
    assert_eq!(
        (failed.code(), failed.message()),
        (Code::Cancelled, coded(OTHER_ERROR_CODE, "no reason given").as_str())
    );
    assert_eq!(error_code(&failed), OTHER_ERROR_CODE);
}

#[tokio::test]
async fn an_instruction_nobody_answers_times_out() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let mut client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    client.report(processor("invoices", &[(0, 1)])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;

    let asked = tokio::time::Instant::now();
    let pause = pausing(&admin, "invoices");
    let instruction = client.next_instruction().await;
    let timed_out = ended(pause).await.expect_err("nobody answers");

    assert!(
        asked.elapsed() >= INSTRUCTION_TIMEOUT,
        "it gave up after {:?}",
        asked.elapsed()
    );
    assert_eq!(timed_out.code(), Code::DeadlineExceeded);
    assert_eq!(error_code(&timed_out), INSTRUCTION_TIMEOUT_CODE);
    assert_eq!(
        timed_out.message(),
        coded(
            INSTRUCTION_TIMEOUT_CODE,
            &format!(
                "no answer in time to Pause of invoices (instruction {}), sent to billing-1",
                instruction.instruction_id
            )
        )
    );
}

#[tokio::test]
async fn a_client_leaving_before_it_answers_fails_the_call() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let mut admin = Admin::new(fixture.channel_to(0, "orders").await);
    let (mut first, mut second) = two_instances(&fixture, &mut admin, other).await;

    let asked = tokio::time::Instant::now();
    let pause = pausing(&admin, "invoices");
    let instruction = first.next_instruction().await;
    second.next_instruction().await;
    first.succeed(&instruction.instruction_id).await;
    second.hang_up();

    let failed = ended(pause).await.expect_err("an instance left");
    assert!(asked.elapsed() < INSTRUCTION_TIMEOUT, "it waited for the timeout");
    assert_eq!(failed.code(), Code::NotFound);
    assert_eq!(error_code(&failed), CLIENT_DISCONNECTED_CODE);
    assert!(
        failed.message().starts_with(&coded(
            CLIENT_DISCONNECTED_CODE,
            "client billing-2 went away before answering Pause of invoices "
        )),
        "{}",
        failed.message()
    );
}

#[tokio::test]
async fn a_client_from_before_results_is_taken_at_its_acknowledgement() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let mut current = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let mut old = Client::connect_as(fixture.channel("orders").await, "billing-2", "billing", "4.5.3").await;
    current.report(processor("invoices", &[(0, 2)])).await;
    old.report(processor("invoices", &[(1, 2)])).await;
    listed_until(&mut admin, |processors| {
        processors.len() == 1 && processors[0].client_instance.len() == 2
    })
    .await;

    let pause = pausing(&admin, "invoices");
    let to_current = current.next_instruction().await;
    let to_old = old.next_instruction().await;

    // A current client acknowledges too, and that says nothing yet.
    current.acknowledge(&to_current.instruction_id).await;
    old.acknowledge(&to_old.instruction_id).await;
    tokio::time::sleep(QUIET).await;
    assert!(!pause.is_finished(), "the current client has not reported its result");
    current.succeed(&to_current.instruction_id).await;

    assert_eq!(ended(pause).await.unwrap(), ActionResult::Accepted);
}

/// Starts an operation on the processor `invoices`.
macro_rules! operating {
    ($admin:expr, $operation:ident) => {{
        let mut admin = $admin.clone();
        tokio::spawn(async move { admin.$operation(identifier("invoices")).await })
    }};
}

#[tokio::test]
async fn splitting_asks_the_holder_of_the_largest_segment_and_then_for_a_fresh_status() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let mut first = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let mut second = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    first.report(processor("invoices", &[(0, 2)])).await;
    second.report(processor("invoices", &[(1, 4), (3, 4)])).await;
    listed_until(&mut admin, |processors| {
        processors.len() == 1 && processors[0].client_instance.len() == 2
    })
    .await;

    let split: Operation = operating!(admin, split_event_processor);

    let instruction = first.next_instruction().await;
    let Some(Outbound::SplitEventProcessorSegment(segment)) = &instruction.request else {
        panic!("expected a split, got {instruction:?}");
    };
    assert_eq!(
        (segment.processor_name.as_str(), segment.segment_identifier),
        ("invoices", 0)
    );
    first.succeed(&instruction.instruction_id).await;
    assert_eq!(ended(split).await.unwrap(), ActionResult::Success);

    for client in [&mut first, &mut second] {
        let request = client.next_instruction().await;
        let Some(Outbound::RequestEventProcessorInfo(reference)) = &request.request else {
            panic!("expected a request for the status, got {request:?}");
        };
        assert_eq!(
            (reference.processor_name.as_str(), request.instruction_id.as_str()),
            ("invoices", "")
        );
    }
    first.report(processor("invoices", &[(0, 4), (2, 4)])).await;
    let processors = listed_until(&mut admin, |processors| {
        processors[0].client_instance[0].claimed_segment.len() == 2
    })
    .await;
    assert_eq!(processors[0].client_instance[0].claimed_segment[1].id, 2);
    second.assert_no_instruction().await;
}

#[tokio::test]
async fn merging_releases_the_counterpart_elsewhere_and_merges_on_the_holder() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let mut admin = Admin::new(fixture.channel_to(0, "orders").await);
    let (mut first, mut second) = two_instances(&fixture, &mut admin, other).await;

    let merge: Operation = operating!(admin, merge_event_processor);

    // Of two segments of one size, that of the instance whose identifier comes first is merged.
    let merging = first.next_instruction().await;
    let release = second.next_instruction().await;
    let Some(Outbound::ReleaseSegment(released)) = &release.request else {
        panic!("expected a release, got {release:?}");
    };
    let Some(Outbound::MergeEventProcessorSegment(merged)) = &merging.request else {
        panic!("expected a merge, got {merging:?}");
    };
    assert_eq!((released.segment_identifier, merged.segment_identifier), (1, 0));
    assert_eq!(release.instruction_id, merging.instruction_id);

    // Only the client that merges is waited for.
    first.succeed(&merging.instruction_id).await;
    assert_eq!(ended(merge).await.unwrap(), ActionResult::Success);
    second.succeed(&release.instruction_id).await;
    assert!(
        matches!(
            second.next_instruction().await.request,
            Some(Outbound::RequestEventProcessorInfo(_))
        ),
        "the status is asked for once the segments are merged"
    );
}

#[tokio::test]
async fn a_processor_without_segments_is_neither_split_nor_merged() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let mut client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    client.report(processor("invoices", &[])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;

    let split = admin
        .split_event_processor(identifier("invoices"))
        .await
        .expect_err("there is nothing to split");
    assert_eq!((split.code(), error_code(&split)), (Code::NotFound, NOT_FOUND.0));

    let merge = admin
        .merge_event_processor(identifier("invoices"))
        .await
        .expect_err("there is nothing to merge");
    assert_eq!((merge.code(), error_code(&merge)), (Code::Cancelled, OTHER_ERROR_CODE));
    assert_eq!(merge.message(), "the processor invoices has no segments to merge");
    client.assert_no_instruction().await;
}

/// Asks for `segment` of the processor `invoices` to move to the client `target`.
fn moving(admin: &Admin, segment: i32, target: &str) -> Operation {
    let mut admin = admin.clone();
    let request = MoveSegment {
        event_processor: Some(identifier("invoices")),
        segment,
        target_client_id: target.to_owned(),
    };
    tokio::spawn(async move { admin.move_event_processor_segment(request).await })
}

#[tokio::test]
async fn moving_a_segment_releases_it_on_every_client_but_the_target() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let mut admin = Admin::new(fixture.channel_to(0, "orders").await);
    let (mut first, mut second) = two_instances(&fixture, &mut admin, other).await;
    let mut third = Client::connect(fixture.channel_to(other, "orders").await, "billing-3", "billing").await;
    third.report(processor("invoices", &[])).await;
    listed_until(&mut admin, |processors| processors[0].client_instance.len() == 3).await;

    let moved = moving(&admin, 0, "billing-2");

    let to_first = first.next_instruction().await;
    let to_third = third.next_instruction().await;
    for instruction in [&to_first, &to_third] {
        let Some(Outbound::ReleaseSegment(segment)) = &instruction.request else {
            panic!("expected a release, got {instruction:?}");
        };
        assert_eq!(
            (segment.processor_name.as_str(), segment.segment_identifier),
            ("invoices", 0)
        );
    }
    first.succeed(&to_first.instruction_id).await;
    tokio::time::sleep(QUIET).await;
    assert!(!moved.is_finished(), "every client that releases is waited for");
    third.succeed(&to_third.instruction_id).await;

    assert_eq!(ended(moved).await.unwrap(), ActionResult::Success);
    second.assert_no_instruction().await;
}

#[tokio::test]
async fn a_move_that_cannot_work_is_refused() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.channel("orders").await);
    let mut first = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    first.report(processor("invoices", &[(0, 2)])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;

    let alone = ended(moving(&admin, 1, "billing-1"))
        .await
        .expect_err("nobody else could hold it");
    assert_eq!((alone.code(), error_code(&alone)), (Code::Cancelled, OTHER_ERROR_CODE));
    assert_eq!(
        alone.message(),
        coded(OTHER_ERROR_CODE, "no other instance holds the segment")
    );

    let mut second = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    let mut busy = processor("invoices", &[(1, 2)]);
    busy.available_threads = 0;
    second.report(busy).await;
    listed_until(&mut admin, |processors| processors[0].client_instance.len() == 2).await;

    let unknown = ended(moving(&admin, 0, "billing-9")).await.expect_err("no such client");
    assert_eq!(
        (unknown.code(), error_code(&unknown)),
        (Code::NotFound, MOVE_UNKNOWN_TARGET.0)
    );
    assert_eq!(
        unknown.message(),
        coded(
            MOVE_UNKNOWN_TARGET.0,
            "the target of the move does not run the processor"
        )
    );

    let no_threads = ended(moving(&admin, 0, "billing-2"))
        .await
        .expect_err("the target is busy");
    assert_eq!(
        (no_threads.code(), error_code(&no_threads)),
        (Code::NotFound, MOVE_NO_THREADS.0)
    );
    assert_eq!(
        no_threads.message(),
        coded(MOVE_NO_THREADS.0, "the target has no thread free for the segment")
    );

    assert_eq!(
        ended(moving(&admin, 1, "billing-2")).await.unwrap(),
        ActionResult::Success,
        "the target holds the segment already"
    );
    first.assert_no_instruction().await;
    second.assert_no_instruction().await;
}

/// Asks for the processor `invoices` to be balanced once with `strategy`.
async fn balance(admin: &mut Admin, strategy: &str) {
    let request = LoadBalanceRequest {
        processor: Some(identifier("invoices")),
        strategy: strategy.to_owned(),
    };
    let mut done = admin.load_balance_processor(request).await.unwrap().into_inner();
    assert_eq!(drain(&mut done).await, []);
}

/// Reads the next instruction and returns the segment it releases.
async fn released(client: &mut Client) -> (i32, String) {
    let instruction = client.next_instruction().await;
    let Some(Outbound::ReleaseSegment(segment)) = &instruction.request else {
        panic!("expected a release, got {instruction:?}");
    };
    assert_eq!(segment.processor_name, "invoices");
    (segment.segment_identifier, instruction.instruction_id)
}

#[tokio::test]
async fn balancing_by_thread_number_releases_segments_towards_the_idle_client() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let mut admin = Admin::new(fixture.channel_to(0, "orders").await);
    let mut loaded = Client::connect(fixture.channel_to(0, "orders").await, "billing-1", "billing").await;
    let mut idle = Client::connect(fixture.channel_to(other, "orders").await, "billing-2", "billing").await;
    loaded
        .report(processor("invoices", &[(0, 4), (1, 4), (2, 4), (3, 4)]))
        .await;
    idle.report(processor("invoices", &[])).await;
    listed_until(&mut admin, |processors| {
        processors.len() == 1 && processors[0].client_instance.len() == 2
    })
    .await;

    balance(&mut admin, "disabled").await;
    balance(&mut admin, "no such strategy").await;
    loaded.assert_no_instruction().await;

    // The call does not wait for the clients.
    balance(&mut admin, "threadNumber").await;

    let (first, first_id) = released(&mut loaded).await;
    let (second, second_id) = released(&mut loaded).await;
    assert_eq!(
        (first, second),
        (3, 2),
        "the two highest of the four segments are to move"
    );
    assert_ne!(first_id, "");
    assert_ne!(first_id, second_id);
    loaded.succeed(&first_id).await;
    loaded.succeed(&second_id).await;
    loaded.assert_no_instruction().await;
    idle.assert_no_instruction().await;
}

/// Gives the processor `invoices` of the context of `admin` a load balancing strategy.
async fn set_strategy(admin: &mut Admin, strategy: &str) -> Result<(), Status> {
    let request = LoadBalanceRequest {
        processor: Some(identifier("invoices")),
        strategy: strategy.to_owned(),
    };
    let mut done = admin.set_auto_load_balance_strategy(request).await?.into_inner();
    assert_eq!(drain(&mut done).await, []);
    Ok(())
}

/// Waits until what `clients` reported of `invoices` can no longer have it rebalanced by a strategy
/// that is set from now on.
///
/// A node stores a report, which lists it, and looks for a strategy after that. It does both before
/// it stores what the client reports next, so another processor that is listed says that it has looked.
async fn settled(admin: &mut Admin, clients: &[&Client]) {
    listed_by(admin, "invoices", clients.len()).await;
    for client in clients {
        client.report(processor("settled", &[])).await;
    }
    listed_by(admin, "settled", clients.len()).await;
}

/// Waits until the processor `name` is listed with `instances` clients that run it.
async fn listed_by(admin: &mut Admin, name: &str, instances: usize) {
    listed_until(admin, |processors| {
        clients(processors)
            .iter()
            .any(|(listed, by)| listed == name && by.len() == instances)
    })
    .await;
}

/// Expects the server to ask for the status of `invoices` and answers with `status`.
async fn report_when_asked(client: &mut Client, status: EventProcessorInfo) {
    let request = client.next_instruction().await;
    assert!(
        matches!(request.request, Some(Outbound::RequestEventProcessorInfo(_))),
        "expected a request for the status, got {request:?}"
    );
    client.report(status).await;
}

#[tokio::test]
async fn a_stored_strategy_is_listed_with_the_processor() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    client.report(processor("invoices", &[(0, 1)])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;

    set_strategy(&mut admin, "threadNumber").await.unwrap();

    assert_eq!(listed(&mut admin).await[0].load_balancing_strategy_name, "threadNumber");
    let component = Component {
        component: "billing".to_owned(),
    };
    let mut by_component = admin
        .get_event_processors_by_component(component)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        drain(&mut by_component).await[0].load_balancing_strategy_name,
        "",
        "the listing by component leaves the strategy out"
    );

    set_strategy(&mut admin, "disabled").await.unwrap();
    client.hang_up();
    listed_until(&mut admin, <[_]>::is_empty).await;
    let returned = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    returned.report(processor("invoices", &[(0, 1)])).await;
    let processors = listed_until(&mut admin, |processors| !processors.is_empty()).await;
    assert_eq!(processors[0].load_balancing_strategy_name, "disabled");
}

#[tokio::test]
async fn a_strategy_belongs_to_a_context_and_goes_with_it() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let database = sqlx::PgPool::connect(fixture.database_url()).await.unwrap();
    let stored = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM processor_balancing")
            .fetch_one(&database)
            .await
            .unwrap()
    };

    let mut nowhere = Admin::new(fixture.channel("no-such-context").await);
    let refused = set_strategy(&mut nowhere, "threadNumber")
        .await
        .expect_err("the context does not exist");
    assert_eq!(refused.code(), Code::NotFound);

    set_strategy(&mut admin, "threadNumber").await.unwrap();
    assert_eq!(stored().await, 1);

    let deleted = reqwest::Client::new()
        .delete(format!("{}/v1/context/orders", fixture.http(0)))
        .send()
        .await
        .unwrap();
    assert!(deleted.status().is_success());
    assert_eq!(stored().await, 0);
}

#[tokio::test]
async fn a_joining_instance_is_given_segments_after_the_delay() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut loaded = Client::connect(fixture.channel_to(0, "orders").await, "billing-1", "billing").await;
    let held = processor("invoices", &[(0, 4), (1, 4), (2, 4), (3, 4)]);
    loaded.report(held.clone()).await;
    settled(&mut admin, &[&loaded]).await;
    set_strategy(&mut admin, "threadNumber").await.unwrap();
    loaded.assert_no_instruction().await;

    let mut joining = Client::connect(fixture.channel_to(other, "orders").await, "billing-2", "billing").await;
    joining.report(processor("invoices", &[])).await;

    // Both nodes see the run become due; one of them takes it and first asks how things are.
    report_when_asked(&mut loaded, held).await;
    report_when_asked(&mut joining, processor("invoices", &[])).await;
    let (first, _) = released(&mut loaded).await;
    let (second, _) = released(&mut loaded).await;
    assert_eq!((first, second), (3, 2), "the higher half of the segments is to move");
    loaded.assert_no_instruction().await;
    joining.assert_no_instruction().await;
}

/// An instance that does not answer at first leaves the processor uneven only for so long.
#[tokio::test]
async fn a_rebalancing_run_that_an_instance_did_not_answer_is_made_again() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut loaded = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let held = processor("invoices", &[(0, 4), (1, 4), (2, 4), (3, 4)]);
    loaded.report(held.clone()).await;
    settled(&mut admin, &[&loaded]).await;
    set_strategy(&mut admin, "threadNumber").await.unwrap();
    let mut joining = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    joining.report(processor("invoices", &[])).await;

    report_when_asked(&mut loaded, held.clone()).await;
    let unanswered = joining.next_instruction().await;
    assert!(
        matches!(unanswered.request, Some(Outbound::RequestEventProcessorInfo(_))),
        "{unanswered:?}"
    );

    let again = tokio::time::timeout(RUN_AGAIN, joining.instructions.next())
        .await
        .expect("the run is made again");
    assert!(
        matches!(
            again,
            Some(Ok(PlatformOutboundInstruction {
                request: Some(Outbound::RequestEventProcessorInfo(_)),
                ..
            }))
        ),
        "{again:?}"
    );
    joining.report(processor("invoices", &[])).await;
    report_when_asked(&mut loaded, held).await;
    assert_eq!(released(&mut loaded).await.0, 3);
    assert_eq!(released(&mut loaded).await.0, 2);
}

/// A failover loses what clients reported and keeps the runs that are due, so one may find
/// nobody there and come to its end.
#[tokio::test]
async fn processors_are_rebalanced_after_the_database_lost_what_was_reported() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let held = processor("invoices", &[(0, 2), (1, 2)]);
    client.report(held.clone()).await;
    settled(&mut admin, &[&client]).await;
    set_strategy(&mut admin, "threadNumber").await.unwrap();
    client.assert_no_instruction().await;

    let lost = fixture.in_database("TRUNCATE platform_clients CASCADE").await;
    assert_eq!(lost, "TRUNCATE TABLE");
    report_when_asked(&mut client, held).await;
}

#[tokio::test]
async fn a_change_the_database_did_not_take_is_rebalanced_later() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut loaded = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let held = processor("invoices", &[(0, 4), (1, 4), (2, 4), (3, 4)]);
    loaded.report(held.clone()).await;
    settled(&mut admin, &[&loaded]).await;
    set_strategy(&mut admin, "threadNumber").await.unwrap();

    let renamed = fixture.in_database("ALTER TABLE processor_balancing RENAME TO away");
    assert_eq!(renamed.await, "ALTER TABLE");
    let mut joining = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    joining.report(processor("invoices", &[])).await;
    tokio::time::timeout(EVENTUALLY, async {
        let reported = "SELECT count(*) FROM processor_instances WHERE processor = 'invoices'";
        while fixture.in_database(reported).await != "2" {
            tokio::time::sleep(QUIET).await;
        }
    })
    .await
    .expect("both instances have reported");
    joining.assert_no_instruction().await;
    let renamed = fixture.in_database("ALTER TABLE away RENAME TO processor_balancing");
    assert_eq!(renamed.await, "ALTER TABLE");

    report_when_asked(&mut loaded, held).await;
    report_when_asked(&mut joining, processor("invoices", &[])).await;
    assert_eq!(released(&mut loaded).await.0, 3);
}

/// Connects two instances of which the first holds every segment and the second, which
/// reports `status`, can take none, and gives the processor a strategy.
async fn one_that_cannot_help(fixture: &Fixture, status: EventProcessorInfo) -> (Client, Client) {
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut loaded = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let mut idle = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    loaded
        .report(processor("invoices", &[(0, 4), (1, 4), (2, 4), (3, 4)]))
        .await;
    idle.report(status).await;
    settled(&mut admin, &[&loaded, &idle]).await;
    set_strategy(&mut admin, "threadNumber").await.unwrap();
    tokio::time::sleep(common::AUTO_BALANCE_DELAY).await;
    loaded.assert_no_instruction().await;
    idle.assert_no_instruction().await;
    (loaded, idle)
}

/// Has the second instance of [`one_that_cannot_help`] report that it can take segments, and
/// expects it to be given its share.
async fn helps_out(mut loaded: Client, mut idle: Client) {
    idle.report(processor("invoices", &[])).await;
    report_when_asked(&mut loaded, processor("invoices", &[(0, 4), (1, 4), (2, 4), (3, 4)])).await;
    report_when_asked(&mut idle, processor("invoices", &[])).await;
    assert_eq!(released(&mut loaded).await.0, 3);
    assert_eq!(released(&mut loaded).await.0, 2);
}

#[tokio::test]
async fn an_instance_that_gets_threads_to_spare_is_given_segments() {
    let fixture = Fixture::start().await;
    let mut busy = processor("invoices", &[]);
    busy.available_threads = 0;
    let (loaded, idle) = one_that_cannot_help(&fixture, busy).await;
    helps_out(loaded, idle).await;
}

#[tokio::test]
async fn an_instance_that_starts_is_given_segments() {
    let fixture = Fixture::start().await;
    let mut stopped = processor("invoices", &[]);
    stopped.running = false;
    let (loaded, idle) = one_that_cannot_help(&fixture, stopped).await;
    helps_out(loaded, idle).await;
}

#[tokio::test]
async fn segments_are_rebalanced_when_a_client_leaves() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut staying = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let mut leaving = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    let mut idle = Client::connect(fixture.channel("orders").await, "billing-3", "billing").await;
    staying.report(processor("invoices", &[(0, 4), (1, 4)])).await;
    leaving.report(processor("invoices", &[(2, 4), (3, 4)])).await;
    let mut resting = processor("invoices", &[]);
    resting.available_threads = 0;
    idle.report(resting).await;
    settled(&mut admin, &[&staying, &leaving, &idle]).await;

    // Setting a strategy moves nothing by itself, and here nothing could move anyway.
    set_strategy(&mut admin, "threadNumber").await.unwrap();
    tokio::time::sleep(common::AUTO_BALANCE_DELAY + QUIET).await;
    staying.assert_no_instruction().await;

    leaving.hang_up();

    report_when_asked(&mut staying, processor("invoices", &[(0, 4), (1, 4)])).await;
    // By now the idle instance has threads to spare.
    report_when_asked(&mut idle, processor("invoices", &[])).await;
    assert_eq!(released(&mut staying).await.0, 1);
    // The idle instance's threads changed, so another run asks for the status in a moment.
    staying.assert_no_release().await;
    idle.assert_no_release().await;
}

/// Returns the URL of the processor part of the first server's JSON API for the context `orders`.
fn api(fixture: &Fixture) -> String {
    format!("{}/api/v1/contexts/orders/processors", fixture.http(0))
}

/// Posts to the JSON API in the background and returns the status and the reply's message.
fn posting(url: String, body: Value) -> JoinHandle<(u16, String)> {
    tokio::spawn(async move {
        let reply = reqwest::Client::new().post(url).json(&body).send().await.unwrap();
        let status = reply.status().as_u16();
        let body: Value = reply.json().await.unwrap_or(Value::Null);
        (status, body["message"].as_str().unwrap_or_default().to_owned())
    })
}

async fn posted(call: JoinHandle<(u16, String)>) -> (u16, String) {
    tokio::time::timeout(EVENTUALLY, call)
        .await
        .expect("the call ends in time")
        .unwrap()
}

#[tokio::test]
async fn the_api_lists_the_processors_of_a_context_with_what_looks_wrong() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let first = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let second = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    let elsewhere = Client::connect(fixture.channel("payments").await, "billing-3", "billing").await;
    let mut failing = processor("invoices", &[(0, 4), (1, 4)]);
    failing.segment_status[1].error_state = "handler failed".to_owned();
    first.report(failing).await;
    second.report(processor("invoices", &[(1, 4)])).await;
    elsewhere.report(processor("refunds", &[(0, 1)])).await;
    listed_until(&mut admin, |processors| {
        processors.len() == 2 && processors[0].client_instance.len() == 2
    })
    .await;
    set_strategy(&mut admin, "threadNumber").await.unwrap();

    let listing: Value = reqwest::get(api(&fixture)).await.unwrap().json().await.unwrap();

    assert_eq!(
        listing,
        json!({
            "processors": [{
                "name": "invoices",
                "tokenStoreIdentifier": "store",
                "mode": "Tracking",
                "streaming": true,
                "strategy": "threadNumber",
                "warnings": ["a segment is claimed by more than one instance", "some segments are not claimed"],
                "instances": [
                    {
                        "clientId": "billing-1",
                        "component": "billing",
                        "running": true,
                        "error": false,
                        "activeThreads": 2,
                        "availableThreads": 2,
                        "segments": [
                            { "id": 0, "onePartOf": 4, "caughtUp": true, "replaying": false, "position": 10, "error": "" },
                            {
                                "id": 1, "onePartOf": 4, "caughtUp": true, "replaying": false, "position": 10,
                                "error": "handler failed"
                            },
                        ],
                    },
                    {
                        "clientId": "billing-2",
                        "component": "billing",
                        "running": true,
                        "error": false,
                        "activeThreads": 1,
                        "availableThreads": 2,
                        "segments": [
                            { "id": 1, "onePartOf": 4, "caughtUp": true, "replaying": false, "position": 10, "error": "" },
                        ],
                    },
                ],
            }],
            "strategies": [
                { "name": "disabled", "label": "Disabled" },
                { "name": "threadNumber", "label": "Threads" },
            ],
        })
    );
}

#[tokio::test]
async fn the_api_operates_on_a_processor_as_the_service_does() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let (mut first, mut second) = two_instances(&fixture, &mut admin, other).await;
    let api = api(&fixture);
    let on = |action: &str| format!("{api}/invoices/{action}?tokenStore=store");

    let instructed = |request: &Option<Outbound>| match request {
        Some(Outbound::PauseEventProcessor(_)) => "pause",
        Some(Outbound::StartEventProcessor(_)) => "start",
        Some(Outbound::SplitEventProcessorSegment(_)) => "split",
        Some(Outbound::MergeEventProcessorSegment(_)) => "merge",
        Some(Outbound::ReleaseSegment(_)) => "release",
        Some(Outbound::RequestEventProcessorInfo(_)) => "status",
        _ => "something else",
    };
    for action in ["pause", "start"] {
        let call = posting(on(action), Value::Null);
        for client in [&mut first, &mut second] {
            let instruction = client.next_instruction().await;
            assert_eq!(instructed(&instruction.request), action);
            client.succeed(&instruction.instruction_id).await;
        }
        assert_eq!(posted(call).await, (204, String::new()), "{action}");
    }

    // Of two segments of one size, that of the instance whose identifier comes first is split, and
    // merged.
    for action in ["split", "merge"] {
        let call = posting(on(action), Value::Null);
        if action == "merge" {
            assert_eq!(instructed(&second.next_instruction().await.request), "release");
        }
        let instruction = first.next_instruction().await;
        assert_eq!(instructed(&instruction.request), action);
        first.succeed(&instruction.instruction_id).await;
        assert_eq!(posted(call).await, (204, String::new()), "{action}");
        for client in [&mut first, &mut second] {
            assert_eq!(instructed(&client.next_instruction().await.request), "status");
        }
    }

    let call = posting(on("segments/0/move"), json!({ "target": "billing-2" }));
    let release = first.next_instruction().await;
    assert_eq!(instructed(&release.request), "release");
    first.succeed(&release.instruction_id).await;
    assert_eq!(posted(call).await, (204, String::new()));

    let call = posting(on("balance"), json!({ "strategy": "threadNumber" }));
    assert_eq!(posted(call).await, (204, String::new()));
    let stored = reqwest::Client::new()
        .put(on("strategy"))
        .json(&json!({ "strategy": "threadNumber" }))
        .send()
        .await
        .unwrap();
    assert_eq!(stored.status(), 204);
    assert_eq!(listed(&mut admin).await[0].load_balancing_strategy_name, "threadNumber");
}

#[tokio::test]
async fn the_api_says_why_an_operation_did_not_work() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut current = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    current.report(processor("invoices", &[])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;
    let api = api(&fixture);
    let on = |action: &str| format!("{api}/invoices/{action}?tokenStore=store");

    assert_eq!(
        posted(posting(format!("{api}/reminders/pause?tokenStore=store"), Value::Null)).await,
        (404, "no such event processor".to_owned())
    );
    assert_eq!(
        posted(posting(format!("{api}/invoices/pause"), Value::Null)).await.0,
        404,
        "the token store is part of what names a processor"
    );
    assert_eq!(
        posted(posting(on("merge"), Value::Null)).await,
        (409, "the processor invoices has no segments to merge".to_owned())
    );
    assert_eq!(
        posted(posting(on("segments/0/move"), json!({ "target": "billing-9" }))).await,
        (404, "the target of the move does not run the processor".to_owned())
    );
    assert_eq!(posted(posting(on("segments/0/move"), json!({}))).await.0, 400);
    assert_eq!(posted(posting(on("balance"), json!({}))).await.0, 400);

    let call = posting(on("pause"), Value::Null);
    let instruction = current.next_instruction().await;
    current
        .fail(
            &instruction.instruction_id,
            EXECUTION_FAILED_CODE,
            "the handler refused",
        )
        .await;
    assert_eq!(posted(call).await, (500, "the handler refused".to_owned()));

    let call = posting(on("pause"), Value::Null);
    current.next_instruction().await;
    let (status, message) = posted(call).await;
    assert_eq!(status, 504);
    assert!(
        message.starts_with("no answer in time to Pause of invoices "),
        "{message}"
    );

    current.hang_up();
    listed_until(&mut admin, <[_]>::is_empty).await;
    let mut old = Client::connect_as(fixture.channel("orders").await, "billing-2", "billing", "4.5.3").await;
    old.report(processor("invoices", &[])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;
    let call = posting(on("start"), Value::Null);
    let instruction = old.next_instruction().await;
    old.acknowledge(&instruction.instruction_id).await;
    assert_eq!(
        posted(call).await.0,
        202,
        "a client that only acknowledges is taken at its word"
    );
}

// ---- Axon Server's own HTTP paths ----------------------------------------------------------

/// Returns the URL of the first server's processors of the application `billing`, on Axon
/// Server's own path.
fn component_path(fixture: &Fixture) -> String {
    format!("{}/v1/components/billing/processors", fixture.http(0))
}

/// The parameters that name the test processors' context and token store.
const NAMED: &str = "context=orders&tokenStoreIdentifier=store";

/// Makes an operation's call in the background and returns the status and the reply.
fn patching(url: String) -> JoinHandle<(u16, Value)> {
    tokio::spawn(async move {
        let reply = reqwest::Client::new().patch(url).send().await.unwrap();
        (reply.status().as_u16(), reply.json().await.unwrap_or(Value::Null))
    })
}

/// Waits for the call of an operation, and returns its status and whether it says that it
/// succeeded.
async fn patched(call: JoinHandle<(u16, Value)>) -> (u16, Option<bool>, String) {
    let (status, body) = tokio::time::timeout(EVENTUALLY, call)
        .await
        .expect("the call ends in time")
        .unwrap();
    let message = body["message"].as_str().unwrap_or_default().to_owned();
    (status, body["success"].as_bool(), message)
}

#[tokio::test]
async fn axon_servers_path_lists_the_processors_of_an_application() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let first = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let second = Client::connect(fixture.channel("orders").await, "billing-2", "billing").await;
    let other = Client::connect(fixture.channel("orders").await, "reports-1", "reports").await;
    let mut failing = processor("invoices", &[(3, 4), (0, 4)]);
    failing.segment_status[0].error_state = "handler failed".to_owned();
    first.report(failing).await;
    let mut paused = processor("invoices", &[(1, 4)]);
    paused.running = false;
    paused.available_threads = 0;
    second.report(paused).await;
    other.report(processor("invoices", &[(2, 4)])).await;
    listed_until(&mut admin, |processors| {
        processors.len() == 1 && processors[0].client_instance.len() == 3
    })
    .await;
    let listing = async |component: &str, query: &str| -> (u16, Value) {
        let url = format!("{}/v1/components/{component}/processors{query}", fixture.http(0));
        let reply = reqwest::get(url).await.unwrap();
        (reply.status().as_u16(), reply.json().await.unwrap())
    };

    let (status, listed) = listing("billing", "?context=orders").await;

    assert_eq!(status, 200);
    let segment = |client: &str, segment: i32, error: &str| {
        json!({
            "clientId": client, "segmentId": segment, "onePartOf": 4, "caughtUp": true, "replaying": false,
            "tokenPosition": 10, "errorState": error,
        })
    };
    assert_eq!(
        listed,
        json!([{
            "name": "invoices",
            "context": "orders",
            "tokenStoreIdentifier": "store",
            "fullName": "invoices@store",
            "mode": "Tracking",
            "isStreaming": true,
            "activeThreads": 3,
            "freeThreadInstances": ["billing-1"],
            "warnings": [{ "message": "some segments are not claimed" }],
            "canPause": true,
            "canPlay": true,
            "canSplit": true,
            "canMerge": true,
            "trackers": [
                segment("billing-1", 0, ""), segment("billing-2", 1, ""), segment("billing-1", 3, "handler failed"),
            ],
        }]),
        "what another application runs of the processor is not shown"
    );
    assert_eq!(listing("shipping", "?context=orders").await, (200, json!([])));
    assert_eq!(listing("billing", "?context=nowhere").await, (200, json!([])));
    let of_default = Client::connect(fixture.channel("default").await, "billing-3", "billing").await;
    of_default.report(processor("reminders", &[(0, 1)])).await;
    listed_until(&mut admin, |processors| processors.len() == 2).await;
    let (status, of_no_name) = listing("billing", "?context=").await;
    assert_eq!(
        (status, &of_no_name[0]["name"], &of_no_name[0]["context"]),
        (200, &json!("reminders"), &json!("default")),
        "an empty name is the default context's: {of_no_name}"
    );
    let (status, refused) = listing("billing", "").await;
    assert_eq!((status, &refused["success"]), (400, &json!(false)), "{refused}");
}

#[tokio::test]
async fn axon_servers_paths_steer_a_processor_and_answer_once_its_clients_did() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let (mut first, mut second) = two_instances(&fixture, &mut admin, other).await;
    let path = component_path(&fixture);
    let on = |action: &str| format!("{path}/invoices/{action}?{NAMED}");

    for action in ["pause", "start"] {
        let call = patching(on(action));
        for client in [&mut first, &mut second] {
            assert!(!call.is_finished(), "an instance that did not answer yet is waited for");
            let instruction = client.next_instruction().await;
            match (action, &instruction.request) {
                ("pause", Some(Outbound::PauseEventProcessor(_)))
                | ("start", Some(Outbound::StartEventProcessor(_))) => {}
                other => panic!("unexpected {other:?}"),
            }
            client.succeed(&instruction.instruction_id).await;
        }
        let (status, success, message) = patched(call).await;
        assert_eq!((status, success), (200, Some(true)), "{message}");
    }

    let call = patching(on("segments/split"));
    let split = first.next_instruction().await;
    assert!(
        matches!(&split.request, Some(Outbound::SplitEventProcessorSegment(segment)) if segment.segment_identifier == 0),
        "{split:?}"
    );
    first.succeed(&split.instruction_id).await;
    assert_eq!(patched(call).await.0, 200);
    for client in [&mut first, &mut second] {
        let status = client.next_instruction().await;
        assert!(
            matches!(status.request, Some(Outbound::RequestEventProcessorInfo(_))),
            "{status:?}"
        );
    }

    let call = patching(on("segments/merge"));
    let merge = first.next_instruction().await;
    assert!(
        matches!(&merge.request, Some(Outbound::MergeEventProcessorSegment(segment)) if segment.segment_identifier == 0),
        "{merge:?}"
    );
    first.succeed(&merge.instruction_id).await;
    assert_eq!(
        patched(call).await.0,
        200,
        "the instance that releases is not waited for"
    );
    let release = second.next_instruction().await;
    assert!(
        matches!(&release.request, Some(Outbound::ReleaseSegment(segment)) if segment.segment_identifier == 1),
        "{release:?}"
    );
    for client in [&mut first, &mut second] {
        client.next_instruction().await;
    }

    // The application in the path narrows the listing only.
    let elsewhere = format!("{}/v1/components/shipping/processors", fixture.http(0));
    let call = patching(format!("{elsewhere}/invoices/segments/0/move?{NAMED}&target=billing-2"));
    let release = first.next_instruction().await;
    assert!(
        matches!(&release.request, Some(Outbound::ReleaseSegment(segment)) if segment.segment_identifier == 0),
        "{release:?}"
    );
    first.succeed(&release.instruction_id).await;
    assert_eq!(patched(call).await.0, 200);

    let there = patching(format!("{path}/invoices/segments/1/move?{NAMED}&target=billing-2"));
    assert_eq!(patched(there).await.0, 200, "the target holds the segment");
    second.assert_no_instruction().await;
}

#[tokio::test]
async fn axon_servers_paths_say_why_an_operation_did_not_work() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    client.report(processor("invoices", &[])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;
    let path = component_path(&fixture);
    let refused = async |call: &str| {
        let (status, success, message) = patched(patching(format!("{path}/{call}"))).await;
        assert_eq!(success, Some(false), "{call}: {status} {message}");
        (status, message)
    };

    for incomplete in [
        "invoices/pause?tokenStoreIdentifier=store",
        "invoices/segments/split?context=orders",
        "invoices/segments/0/move?context=orders&tokenStoreIdentifier=store",
    ] {
        assert_eq!(refused(incomplete).await.0, 400, "{incomplete}");
    }
    let not_found = coded(NOT_FOUND.0, NOT_FOUND.1);
    for unknown in [
        format!("reminders/pause?{NAMED}"),
        "invoices/start?context=nowhere&tokenStoreIdentifier=store".to_owned(),
        "invoices/pause?context=&tokenStoreIdentifier=store".to_owned(),
        "invoices/segments/split?context=orders&tokenStoreIdentifier=other".to_owned(),
    ] {
        assert_eq!(refused(&unknown).await, (404, not_found.clone()), "{unknown}");
    }
    // A merge does not tell a processor nobody runs from one without segments.
    for (without, name) in [
        (format!("invoices/segments/merge?{NAMED}"), "invoices"),
        (format!("reminders/segments/merge?{NAMED}"), "reminders"),
        (
            "invoices/segments/merge?context=orders&tokenStoreIdentifier=other".to_owned(),
            "invoices",
        ),
    ] {
        let message = format!("the processor {name} has no segments to merge");
        assert_eq!(refused(&without).await, (500, message), "{without}");
    }
    assert_eq!(
        refused(&format!("invoices/segments/0/move?{NAMED}&target=billing-9")).await,
        (404, coded(MOVE_UNKNOWN_TARGET.0, MOVE_UNKNOWN_TARGET.1))
    );

    let call = patching(format!("{path}/invoices/pause?{NAMED}"));
    let instruction = client.next_instruction().await;
    // A code that clients are not known to send, which the service answers with `CANCELLED`.
    client
        .fail(&instruction.instruction_id, "", "the handler refused")
        .await;
    assert_eq!(
        patched(call).await,
        (500, Some(false), coded(OTHER_ERROR_CODE, "the handler refused"))
    );

    let call = patching(format!("{path}/invoices/pause?{NAMED}"));
    client.next_instruction().await;
    let (status, success, message) = patched(call).await;
    assert_eq!((status, success), (504, Some(false)));
    assert!(
        message.starts_with(&format!("[{INSTRUCTION_TIMEOUT_CODE}] ")),
        "{message}"
    );
}

#[tokio::test]
async fn of_equal_segments_the_one_an_instance_reported_last_is_split_and_merged() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut client = Client::connect(fixture.channel("orders").await, "billing-1", "billing").await;
    let path = component_path(&fixture);

    for (reported, last) in [([(1, 2), (0, 2)], 0), ([(0, 2), (1, 2)], 1)] {
        client.report(processor("invoices", &reported)).await;
        listed_until(&mut admin, |processors| {
            let segments = processors
                .first()
                .map(|processor| &processor.client_instance[0].claimed_segment);
            segments.is_some_and(|segments| segments.last().is_some_and(|segment| segment.id == last))
        })
        .await;

        for action in ["split", "merge"] {
            let call = patching(format!("{path}/invoices/segments/{action}?{NAMED}"));
            let instruction = client.next_instruction().await;
            let picked = match &instruction.request {
                Some(Outbound::SplitEventProcessorSegment(segment)) if action == "split" => segment,
                Some(Outbound::MergeEventProcessorSegment(segment)) if action == "merge" => segment,
                other => panic!("unexpected {other:?}"),
            };
            assert_eq!(picked.segment_identifier, last, "{action} of {reported:?}");
            client.succeed(&instruction.instruction_id).await;
            assert_eq!(patched(call).await.0, 200);
            client.next_instruction().await;
        }
    }
}

#[tokio::test]
async fn axon_servers_paths_take_a_client_from_before_results_at_its_acknowledgement() {
    let fixture = Fixture::start().await;
    let mut admin = Admin::new(fixture.context("orders").await);
    let mut old = Client::connect_as(fixture.channel("orders").await, "billing-1", "billing", "4.5.3").await;
    old.report(processor("invoices", &[(0, 1)])).await;
    listed_until(&mut admin, |processors| !processors.is_empty()).await;

    let call = patching(format!("{}/invoices/pause?{NAMED}", component_path(&fixture)));
    let instruction = old.next_instruction().await;
    old.acknowledge(&instruction.instruction_id).await;

    let (status, success, message) = patched(call).await;
    assert_eq!((status, success), (202, Some(true)), "{message}");
}
