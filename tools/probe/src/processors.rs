//! The event processor scenario: scripted applications report their processors over the
//! platform channel, and every administration call is made against them.
//!
//! Instruction identifiers differ from run to run and are printed as `<id>`. What each
//! client received is printed after the call that caused it, client by client.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use lamport_frontend::proto::compat::processor::EXECUTION_FAILED_CODE;
use lamport_frontend::proto::grpc::admin::event_processor_admin_service_client::EventProcessorAdminServiceClient;
use lamport_frontend::proto::grpc::admin::{EventProcessorIdentifier, LoadBalanceRequest, MoveSegment};
use lamport_frontend::proto::grpc::control::event_processor_info::SegmentStatus;
use lamport_frontend::proto::grpc::control::platform_inbound_instruction::Request as Inbound;
use lamport_frontend::proto::grpc::control::platform_outbound_instruction::Request as Outbound;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::control::{ClientIdentification, EventProcessorInfo, PlatformInboundInstruction};
use lamport_frontend::proto::grpc::{Component, ErrorMessage, InstructionAck, InstructionResult};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::{Intercepted, drain, show};

/// How long the probe gives the server to take in what the clients reported.
const SETTLE: Duration = Duration::from_secs(3);

/// How a scripted client answers an instruction that carries an identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// With a successful result.
    Success,
    /// With a failed result.
    Failure,
    /// With an acknowledgement only, as a client from before results existed.
    Acknowledgement,
    /// Not at all.
    Silence,
}

/// What a scripted client does, shared with the task that plays it.
#[derive(Debug)]
struct Script {
    answer: Answer,
    /// What the client reports when asked for its status, by processor.
    statuses: Vec<EventProcessorInfo>,
    /// The instructions received since they were last printed.
    received: Vec<String>,
}

/// A scripted application instance.
struct Client {
    name: &'static str,
    script: Arc<Mutex<Script>>,
    requests: Option<mpsc::Sender<PlatformInboundInstruction>>,
}

/// Replaces everything shaped like a generated identifier by `<id>`.
pub(crate) fn stable(text: &str) -> String {
    let characters: Vec<char> = text.chars().collect();
    let is_identifier = |window: &[char]| {
        window.iter().enumerate().all(|(index, character)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                *character == '-'
            } else {
                character.is_ascii_hexdigit()
            }
        })
    };
    let mut stable = String::with_capacity(text.len());
    let mut index = 0;
    while index < characters.len() {
        if index + 36 <= characters.len() && is_identifier(&characters[index..index + 36]) {
            stable.push_str("<id>");
            index += 36;
        } else {
            stable.push(characters[index]);
            index += 1;
        }
    }
    stable
}

fn instruction(request: Inbound) -> PlatformInboundInstruction {
    PlatformInboundInstruction {
        request: Some(request),
        instruction_id: String::new(),
    }
}

impl Client {
    async fn connect(channel: Intercepted, name: &'static str, version: &str) -> Self {
        let (requests, inbound) = mpsc::channel(64);
        let identification = ClientIdentification {
            client_id: name.to_owned(),
            component_name: "probe-app".to_owned(),
            version: version.to_owned(),
            ..ClientIdentification::default()
        };
        let _ignored = requests.send(instruction(Inbound::Register(identification))).await;
        let script = Arc::new(Mutex::new(Script {
            answer: Answer::Success,
            statuses: Vec::new(),
            received: Vec::new(),
        }));
        let opened = PlatformServiceClient::new(channel)
            .open_stream(ReceiverStream::new(inbound))
            .await;
        match opened {
            Ok(response) => {
                tokio::spawn(play(response.into_inner(), requests.downgrade(), Arc::clone(&script)));
            }
            Err(status) => println!("{name} cannot connect: {status:?}"),
        }
        Self {
            name,
            script,
            requests: Some(requests),
        }
    }

    fn script(&self) -> std::sync::MutexGuard<'_, Script> {
        self.script.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reports the statuses of the client's processors, and keeps them for when the server asks.
    async fn report(&self, statuses: Vec<EventProcessorInfo>) {
        self.script().statuses.clone_from(&statuses);
        if let Some(requests) = &self.requests {
            for status in statuses {
                let _ignored = requests.send(instruction(Inbound::EventProcessorInfo(status))).await;
            }
        }
    }

    fn answer_with(&self, answer: Answer) {
        self.script().answer = answer;
    }

    fn hang_up(&mut self) {
        self.requests = None;
    }

    /// Prints what the client received since the last time, under `label`.
    fn show_received(&self, label: &str) {
        let received = std::mem::take(&mut self.script().received);
        println!("## {label}: received by {}", self.name);
        for line in &received {
            println!("INSTRUCTION {line}");
        }
        println!();
    }
}

/// How often a scripted client repeats its statuses, as applications do.
const REPORT_INTERVAL: Duration = Duration::from_secs(2);

/// Plays a client until it hangs up: repeats its statuses, notes every instruction, answers
/// it as scripted, and reports a status when asked for it.
async fn play(
    mut instructions: tonic::Streaming<lamport_frontend::proto::grpc::control::PlatformOutboundInstruction>,
    requests: mpsc::WeakSender<PlatformInboundInstruction>,
    script: Arc<Mutex<Script>>,
) {
    let send = async |request: Inbound| match requests.upgrade() {
        Some(requests) => requests.send(instruction(request)).await.is_ok(),
        None => false,
    };
    let mut repeat = tokio::time::interval(REPORT_INTERVAL);
    loop {
        let received = tokio::select! {
            message = instructions.message() => match message {
                Ok(Some(received)) => received,
                Ok(None) | Err(_) => return,
            },
            _ = repeat.tick() => {
                let statuses = script.lock().unwrap_or_else(PoisonError::into_inner).statuses.clone();
                for status in statuses {
                    if !send(Inbound::EventProcessorInfo(status)).await {
                        return;
                    }
                }
                continue;
            }
        };
        let (answer, statuses) = {
            let mut script = script.lock().unwrap_or_else(PoisonError::into_inner);
            // Acknowledgements and heartbeats come whenever; they are not what is probed.
            if matches!(received.request, Some(Outbound::Ack(_) | Outbound::Heartbeat(_))) {
                continue;
            }
            script.received.push(stable(&format!("{received:?}")));
            (script.answer, script.statuses.clone())
        };
        if let Some(Outbound::RequestEventProcessorInfo(reference)) = &received.request {
            for status in statuses {
                if status.processor_name == reference.processor_name {
                    send(Inbound::EventProcessorInfo(status)).await;
                }
            }
        }
        if received.instruction_id.is_empty() {
            continue;
        }
        let instruction_id = received.instruction_id.clone();
        let reply = match answer {
            Answer::Silence => continue,
            Answer::Acknowledgement => Inbound::Ack(InstructionAck {
                instruction_id,
                success: true,
                error: None,
            }),
            Answer::Success => Inbound::Result(InstructionResult {
                instruction_id,
                success: true,
                error: None,
            }),
            Answer::Failure => Inbound::Result(InstructionResult {
                instruction_id,
                success: false,
                error: Some(ErrorMessage {
                    message: "the probe refuses".to_owned(),
                    location: "probe".to_owned(),
                    details: Vec::new(),
                    error_code: EXECUTION_FAILED_CODE.to_owned(),
                }),
            }),
        };
        send(reply).await;
    }
}

/// Builds the status of a running tracking processor holding `segments`, each given as
/// `(segment, one part of)`, with `available` threads to spare.
fn status(name: &str, segments: &[(i32, i32)], available: i32) -> EventProcessorInfo {
    EventProcessorInfo {
        processor_name: name.to_owned(),
        mode: "Tracking".to_owned(),
        active_threads: i32::try_from(segments.len()).unwrap_or(i32::MAX),
        running: true,
        segment_status: segments
            .iter()
            .map(|&(segment_id, one_part_of)| SegmentStatus {
                segment_id,
                one_part_of,
                caught_up: true,
                token_position: 7,
                ..SegmentStatus::default()
            })
            .collect(),
        available_threads: available,
        token_store_identifier: "probe-store".to_owned(),
        is_streaming_processor: true,
        ..EventProcessorInfo::default()
    }
}

fn identifier(name: &str) -> EventProcessorIdentifier {
    EventProcessorIdentifier {
        processor_name: name.to_owned(),
        token_store_identifier: "probe-store".to_owned(),
        context_name: String::new(),
    }
}

fn shown<T: std::fmt::Debug>(label: &str, result: &Result<tonic::Response<T>, tonic::Status>) {
    match result {
        Ok(response) => println!("## {label}\nOK {:?}\n", response.get_ref()),
        Err(status) => {
            let stable =
                tonic::Status::with_metadata(status.code(), stable(status.message()), status.metadata().clone());
            show::<()>(label, &Err(stable));
        }
    }
}

#[allow(clippy::too_many_lines, reason = "a linear script reads best in one place")]
pub(crate) async fn processors(channel: Intercepted) {
    let mut admin = EventProcessorAdminServiceClient::new(channel.clone());
    let move_to = |segment: i32, target: &str| MoveSegment {
        event_processor: Some(identifier("orders")),
        segment,
        target_client_id: target.to_owned(),
    };
    let balancing = |name: &str, strategy: &str| LoadBalanceRequest {
        processor: Some(identifier(name)),
        strategy: strategy.to_owned(),
    };

    drain("admin.strategies", admin.get_balancing_strategies(())).await;
    drain("admin.all (nobody connected)", admin.get_all_event_processors(())).await;

    let a = Client::connect(channel.clone(), "probe-a", "2026.1.0").await;
    let mut b = Client::connect(channel.clone(), "probe-b", "2026.1.0").await;
    let old = Client::connect(channel.clone(), "probe-old", "4.5.0").await;
    a.report(vec![
        status("orders", &[(0, 2)], 3),
        status("idle", &[], 2),
        status("wide", &[(0, 4), (1, 4), (2, 4), (3, 4)], 0),
    ])
    .await;
    b.report(vec![status("orders", &[(1, 4), (3, 4)], 1), status("wide", &[], 4)])
        .await;
    old.report(vec![status("legacy", &[(0, 1)], 1)]).await;
    tokio::time::sleep(SETTLE).await;
    let received = |label: &str| {
        for client in [&a, &b, &old] {
            client.show_received(label);
        }
    };

    drain("admin.all", admin.get_all_event_processors(())).await;
    let component = |name: &str| Component {
        component: name.to_owned(),
    };
    drain(
        "admin.by_component",
        admin.get_event_processors_by_component(component("probe-app")),
    )
    .await;
    drain(
        "admin.by_component (unknown)",
        admin.get_event_processors_by_component(component("nobody")),
    )
    .await;

    shown("admin.pause", &admin.pause_event_processor(identifier("orders")).await);
    received("admin.pause");
    shown("admin.start", &admin.start_event_processor(identifier("orders")).await);
    received("admin.start");
    shown(
        "admin.pause (unknown processor)",
        &admin.pause_event_processor(identifier("nothing")).await,
    );
    let other_store = EventProcessorIdentifier {
        token_store_identifier: "another".to_owned(),
        ..identifier("orders")
    };
    shown(
        "admin.pause (other token store)",
        &admin.pause_event_processor(other_store).await,
    );

    shown("admin.split", &admin.split_event_processor(identifier("orders")).await);
    tokio::time::sleep(SETTLE).await;
    received("admin.split");
    shown("admin.merge", &admin.merge_event_processor(identifier("orders")).await);
    tokio::time::sleep(SETTLE).await;
    received("admin.merge");
    shown(
        "admin.split (no segments)",
        &admin.split_event_processor(identifier("idle")).await,
    );
    shown(
        "admin.merge (no segments)",
        &admin.merge_event_processor(identifier("idle")).await,
    );

    shown(
        "admin.move",
        &admin.move_event_processor_segment(move_to(0, "probe-b")).await,
    );
    received("admin.move");
    shown(
        "admin.move (target holds it)",
        &admin.move_event_processor_segment(move_to(1, "probe-b")).await,
    );
    shown(
        "admin.move (unknown target)",
        &admin.move_event_processor_segment(move_to(0, "probe-z")).await,
    );
    let alone = MoveSegment {
        event_processor: Some(identifier("legacy")),
        segment: 5,
        target_client_id: "probe-old".to_owned(),
    };
    shown(
        "admin.move (no other client)",
        &admin.move_event_processor_segment(alone).await,
    );
    b.report(vec![status("orders", &[(1, 4), (3, 4)], 0), status("wide", &[], 4)])
        .await;
    tokio::time::sleep(SETTLE).await;
    shown(
        "admin.move (no threads on target)",
        &admin.move_event_processor_segment(move_to(0, "probe-b")).await,
    );
    received("admin.move refusals");

    old.answer_with(Answer::Acknowledgement);
    shown(
        "admin.pause (client that only acknowledges)",
        &admin.pause_event_processor(identifier("legacy")).await,
    );
    a.answer_with(Answer::Acknowledgement);
    b.answer_with(Answer::Acknowledgement);
    shown(
        "admin.pause (current clients that only acknowledge)",
        &admin.pause_event_processor(identifier("orders")).await,
    );
    a.answer_with(Answer::Failure);
    b.answer_with(Answer::Success);
    shown(
        "admin.pause (a client fails)",
        &admin.pause_event_processor(identifier("orders")).await,
    );
    a.answer_with(Answer::Success);
    received("admin.pause answers");

    drain(
        "admin.balance (disabled)",
        admin.load_balance_processor(balancing("wide", "disabled")),
    )
    .await;
    drain(
        "admin.balance (unknown strategy)",
        admin.load_balance_processor(balancing("wide", "bogus")),
    )
    .await;
    received("admin.balance that moves nothing");
    drain(
        "admin.balance (threadNumber)",
        admin.load_balance_processor(balancing("wide", "threadNumber")),
    )
    .await;
    tokio::time::sleep(SETTLE).await;
    received("admin.balance");

    drain(
        "admin.set_strategy",
        admin.set_auto_load_balance_strategy(balancing("idle", "threadNumber")),
    )
    .await;
    drain(
        "admin.set_strategy (unknown strategy)",
        admin.set_auto_load_balance_strategy(balancing("legacy", "bogus")),
    )
    .await;
    tokio::time::sleep(SETTLE).await;
    drain("admin.all (with strategies)", admin.get_all_event_processors(())).await;
    drain(
        "admin.by_component (with strategies)",
        admin.get_event_processors_by_component(component("probe-app")),
    )
    .await;
    received("admin.set_strategy");

    b.answer_with(Answer::Silence);
    let leaving = tokio::spawn({
        let mut admin = admin.clone();
        async move { admin.pause_event_processor(identifier("orders")).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    b.hang_up();
    match leaving.await {
        Ok(result) => shown("admin.pause (a client leaves)", &result),
        Err(error) => println!("## admin.pause (a client leaves)\nPANIC {error}\n"),
    }
    tokio::time::sleep(SETTLE).await;
    drain("admin.all (a client left)", admin.get_all_event_processors(())).await;

    a.answer_with(Answer::Silence);
    shown(
        "admin.pause (nobody answers)",
        &admin.pause_event_processor(identifier("idle")).await,
    );
}
