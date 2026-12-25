//! The platform channel: where a client asks which node to use and then stays connected.
//!
//! A connected client reports its event processors here every couple of seconds. The node
//! holding the connection keeps the latest report of each and writes them to the database,
//! where every node reads them. The connection itself is registered there too, which is how
//! the nodes know where the clients of an application are (see `clients`).
//!
//! Instructions for the client arrive the other way: any node writes them to the database,
//! and the node holding the connection sends them and writes back what the client answers.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::proto::grpc::InstructionAck;
use crate::proto::grpc::control::platform_inbound_instruction::Request as Inbound;
use crate::proto::grpc::control::platform_outbound_instruction::Request as Outbound;
use crate::proto::grpc::control::platform_service_server::PlatformService;
use crate::proto::grpc::control::{
    ClientIdentification, EventProcessorInfo, PlatformInboundInstruction, PlatformInfo, PlatformOutboundInstruction,
};
use lamport_eventstore::{EventStore, Leaders};
use lamport_persistence::{Outcome, PlatformClient, ProcessorReport};
use prost::Message as _;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::clients::Clients;
use crate::control::ProcessorSettings;
use crate::metrics::Application;
use crate::processors::reports_results;
use crate::{Node, ReplyStream, context_of, decode, reply_channel};

/// How often a connection writes what its client reported and refreshes its registration.
const STATUS_FLUSH_INTERVAL: Duration = Duration::from_secs(2);

/// How soon a connection writes a report that changes what a processor looks like: a new
/// processor, a segment claimed or released, a start or a stop.
///
/// Long enough for the reports a client sends together to be written together.
const FLUSH_SOON: Duration = Duration::from_millis(100);

/// How often a report that keeps arriving unchanged is written anyway, so that it does not
/// count as stale. A third of the time after which a status is no longer listed.
const STATUS_KEEPALIVE: Duration = Duration::from_secs(10);

/// How long a connection keeps a report its client stopped repeating.
const REPORT_RETENTION: Duration = Duration::from_secs(30);

/// How long a connection remembers an instruction its client has not answered.
const ANSWER_RETENTION: Duration = Duration::from_secs(300);

/// The client left.
#[derive(Debug)]
struct Gone;

/// Serves the platform channel for a single node.
#[derive(Debug)]
pub(crate) struct Platform {
    node: Node,
    store: Arc<EventStore>,
    settings: ProcessorSettings,
    clients: Arc<Clients>,
    leaders: Arc<Leaders>,
}

impl Platform {
    pub(crate) fn new(
        node: Node,
        store: Arc<EventStore>,
        settings: ProcessorSettings,
        clients: Arc<Clients>,
        leaders: Arc<Leaders>,
    ) -> Self {
        Self {
            node,
            store,
            settings,
            clients,
            leaders,
        }
    }
}

#[tonic::async_trait]
impl PlatformService for Platform {
    type OpenStreamStream = ReplyStream<PlatformOutboundInstruction>;

    /// Tells the client which node to connect to: the one that holds fewest clients of its
    /// application, which is this node unless another holds fewer.
    async fn get_platform_server(
        &self,
        request: Request<ClientIdentification>,
    ) -> Result<Response<PlatformInfo>, Status> {
        let primary = self.clients.place(&context_of(&request), request.get_ref()).await;
        Ok(Response::new(PlatformInfo {
            same_connection: primary.node_name == self.node.name,
            primary: Some(primary),
        }))
    }

    /// Acknowledges every instruction that asks for it, keeps track of the event processors
    /// the client reports, and passes on the instructions meant for the client.
    ///
    /// A client counts as a connected application from its registration until the stream ends.
    async fn open_stream(
        &self,
        request: Request<Streaming<PlatformInboundInstruction>>,
    ) -> Result<Response<Self::OpenStreamStream>, Status> {
        let (replies, stream) = reply_channel();
        let mut connection = Connection {
            store: Arc::clone(&self.store),
            leaders: Arc::clone(&self.leaders),
            node: self.node.name.clone(),
            context: context_of(&request),
            id: Uuid::new_v4().to_string(),
            client: None,
            application: None,
            registered: false,
            reports: HashMap::new(),
            flush_pending: false,
            awaited: HashMap::new(),
            status_requested: HashSet::new(),
            rebalance: HashSet::new(),
            balance_delay: self.settings.auto_balance_delay,
            replies,
        };
        let inbound = request.into_inner();
        tokio::spawn(async move {
            connection.serve(inbound).await;
            connection.leave().await;
        });
        Ok(Response::new(stream))
    }
}

/// The latest report of one event processor.
struct Reported {
    /// The report as it is stored.
    bytes: Vec<u8>,
    /// The report without what changes as events are processed.
    shape: EventProcessorInfo,
    /// Whether the report differs from what was last written.
    changed: bool,
    /// When the client last sent the report.
    received: Instant,
    /// When the report was last written.
    written: Option<Instant>,
}

/// One client's platform connection.
struct Connection {
    store: Arc<EventStore>,
    leaders: Arc<Leaders>,
    node: String,
    context: String,
    /// Identifier of this connection among the platform connections of every node.
    id: String,
    /// How the client identified itself, once it has.
    client: Option<ClientIdentification>,
    /// Held until the stream ends, which is when the application counts as disconnected.
    application: Option<Application>,
    /// Whether the database knows this connection. It learns of it once the client has
    /// said who it is.
    registered: bool,
    /// The latest report of each processor, by processor name.
    reports: HashMap<String, Reported>,
    /// Whether a write is already due sooner than the regular interval.
    flush_pending: bool,
    /// The instructions sent to the client whose answer someone waits for, with when they
    /// were sent.
    awaited: HashMap<String, Instant>,
    /// The processors whose status the client was asked for and has not reported since.
    status_requested: HashSet<String>,
    /// The processors, each with its token store, that gained an instance here or whose
    /// instance here changed how many segments it processes: the ones to rebalance.
    rebalance: HashSet<(String, String)>,
    /// How long after such a change a processor is rebalanced.
    balance_delay: Duration,
    replies: mpsc::Sender<Result<PlatformOutboundInstruction, Status>>,
}

/// Returns a report without the positions of its segments, which move with every event.
fn shape(info: &EventProcessorInfo) -> EventProcessorInfo {
    let mut shape = info.clone();
    for segment in &mut shape.segment_status {
        segment.token_position = 0;
    }
    shape
}

/// Returns what an answer of the client means: `done` if it reports success, else its failure.
fn outcome(success: bool, done: Outcome, error: Option<crate::proto::grpc::ErrorMessage>) -> Outcome {
    if success {
        return done;
    }
    let error = error.unwrap_or_default();
    Outcome::Failure {
        code: error.error_code,
        message: error.message,
    }
}

impl Connection {
    /// Serves the connection until the client leaves.
    async fn serve(&mut self, mut inbound: Streaming<PlatformInboundInstruction>) {
        let mut flush = tokio::time::interval(STATUS_FLUSH_INTERVAL);
        flush.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut announced = self.store.instructions();
        loop {
            let served = tokio::select! {
                message = inbound.message() => {
                    let Ok(Some(instruction)) = message else { return };
                    match self.handle(instruction).await {
                        Ok(reshaped) => {
                            if reshaped && !self.flush_pending {
                                self.flush_pending = true;
                                flush.reset_after(FLUSH_SOON);
                            }
                            Ok(())
                        }
                        Err(gone) => Err(gone),
                    }
                }
                _ = flush.tick() => self.flush().await,
                announcement = announced.recv() => {
                    let mine = match announcement {
                        Ok(stream_id) => stream_id.is_empty() || *stream_id == *self.id,
                        // Some announcements were missed; one may have been for this connection.
                        Err(RecvError::Lagged(_)) => true,
                        Err(RecvError::Closed) => return,
                    };
                    if mine { self.deliver().await } else { Ok(()) }
                }
                () = self.replies.closed() => return,
            };
            if served.is_err() {
                return;
            }
        }
    }

    /// Handles one instruction of the client. Returns whether it changed what the database
    /// is to know soon: who the client is, or what a processor looks like.
    async fn handle(&mut self, instruction: PlatformInboundInstruction) -> Result<bool, Gone> {
        let reshaped = match instruction.request {
            Some(Inbound::Register(identification)) => {
                if self.client.is_none() {
                    // The application is counted under its context for as long as it stays, so
                    // a context created a moment ago is looked up if the node has not heard of
                    // it. Without an answer the application is counted under no context.
                    if let Err(error) = self.leaders.locate(&self.context).await {
                        tracing::debug!(name: "platform.context.unknown", error = %error, "cannot look up the context of a client");
                    }
                    self.application = Some(Application::connected(
                        &*self.leaders,
                        &self.context,
                        &identification.component_name,
                    ));
                    self.client = Some(identification);
                    // Registered soon, so that the nodes count this client where it is.
                    true
                } else {
                    false
                }
            }
            // A report says nothing about whose processor it is; that comes from the registration.
            Some(Inbound::EventProcessorInfo(info)) if self.client.is_some() => self.record(info),
            Some(Inbound::Result(result)) => {
                let outcome = outcome(result.success, Outcome::Success, result.error);
                self.answer(&result.instruction_id, outcome).await;
                false
            }
            // A client from before results existed says no more than this about an instruction.
            Some(Inbound::Ack(ack)) if !self.reports_results() => {
                let outcome = outcome(ack.success, Outcome::Accepted, ack.error);
                self.answer(&ack.instruction_id, outcome).await;
                false
            }
            _ => false,
        };
        if !instruction.instruction_id.is_empty() {
            let ack = PlatformOutboundInstruction {
                instruction_id: String::new(),
                request: Some(Outbound::Ack(InstructionAck {
                    instruction_id: instruction.instruction_id,
                    success: true,
                    error: None,
                })),
            };
            self.replies.send(Ok(ack)).await.map_err(|_closed| Gone)?;
        }
        Ok(reshaped)
    }

    /// Returns whether the client answers an instruction with its result.
    fn reports_results(&self) -> bool {
        self.client
            .as_ref()
            .is_some_and(|client| reports_results(&client.version))
    }

    /// Sends the client the instructions that wait for it.
    ///
    /// A database failure is survived: the instructions stay where they are until the next
    /// flush finds them.
    async fn deliver(&mut self) -> Result<(), Gone> {
        if !self.registered {
            return Ok(());
        }
        let instructions = match self.store.store().take_instructions(&self.id).await {
            Ok(instructions) => instructions,
            Err(error) => {
                tracing::warn!(name: "platform.deliver.failed", error = %error, "cannot take the instructions for a client");
                return Ok(());
            }
        };
        for instruction in instructions {
            let Ok(outbound) = decode::<PlatformOutboundInstruction>(&instruction.body) else {
                continue;
            };
            if instruction.awaited {
                self.awaited.insert(instruction.instruction_id, Instant::now());
            }
            if let Some(Outbound::RequestEventProcessorInfo(reference)) = &outbound.request {
                self.status_requested.insert(reference.processor_name.clone());
            }
            self.replies.send(Ok(outbound)).await.map_err(|_closed| Gone)?;
        }
        Ok(())
    }

    /// Stores the client's answer to an instruction, if someone waits for it.
    async fn answer(&mut self, instruction_id: &str, outcome: Outcome) {
        if self.awaited.remove(instruction_id).is_none() {
            return;
        }
        let recorded = self
            .store
            .store()
            .record_instruction_outcome(instruction_id, &self.id, &outcome)
            .await;
        if let Err(error) = recorded {
            tracing::warn!(name: "platform.answer.failed", error = %error, "cannot store a client's answer to an instruction");
        }
    }

    /// Keeps a report. Returns whether it is to be written soon: the processor now looks
    /// different, or the report was asked for.
    fn record(&mut self, info: EventProcessorInfo) -> bool {
        let bytes = info.encode_to_vec();
        let now = Instant::now();
        let requested = self.status_requested.remove(&info.processor_name);
        let processor = || (info.processor_name.clone(), info.token_store_identifier.clone());
        if let Some(reported) = self.reports.get_mut(&info.processor_name) {
            reported.received = now;
            reported.changed |= requested;
            if reported.bytes == bytes {
                return requested;
            }
            let shape = shape(&info);
            let reshaped = reported.shape != shape;
            if reported.shape.active_threads != shape.active_threads {
                self.rebalance.insert(processor());
            }
            reported.bytes = bytes;
            reported.shape = shape;
            reported.changed = true;
            reshaped || requested
        } else {
            let reported = Reported {
                bytes,
                shape: shape(&info),
                changed: true,
                received: now,
                written: None,
            };
            self.rebalance.insert(processor());
            self.reports.insert(info.processor_name, reported);
            true
        }
    }

    /// Writes the reports that changed, or that are about to count as stale, and refreshes
    /// the registration.
    ///
    /// A database failure is survived: the reports stay due and the client stays connected.
    async fn flush(&mut self) -> Result<(), Gone> {
        self.flush_pending = false;
        let now = Instant::now();
        self.reports
            .retain(|_, reported| now.duration_since(reported.received) < REPORT_RETENTION);
        self.awaited
            .retain(|_, sent| now.duration_since(*sent) < ANSWER_RETENTION);
        let Some(client) = &self.client else { return Ok(()) };
        let store = self.store.store();
        if !self.registered {
            let registration = PlatformClient {
                id: &self.id,
                context: &self.context,
                client_id: &client.client_id,
                component: &client.component_name,
                version: &client.version,
                node: &self.node,
            };
            if let Err(error) = store.register_platform_client(&registration).await {
                tracing::warn!(name: "platform.register.failed", error = %error, "cannot register a platform connection");
                return Ok(());
            }
            self.registered = true;
            for reported in self.reports.values_mut() {
                reported.changed = true;
            }
        }
        let due = |reported: &Reported| {
            reported.changed
                || reported.written.is_none_or(|written| {
                    reported.received > written && now.duration_since(written) >= STATUS_KEEPALIVE
                })
        };
        let reports: Vec<ProcessorReport<'_>> = self
            .reports
            .iter()
            .filter(|(_, reported)| due(reported))
            .map(|(processor, reported)| ProcessorReport {
                processor,
                token_store: &reported.shape.token_store_identifier,
                info: &reported.bytes,
            })
            .collect();
        match store.report_processors(&self.id, &reports).await {
            Ok(refreshed) if refreshed.registered => {
                for reported in self.reports.values_mut().filter(|reported| due(reported)) {
                    reported.changed = false;
                    reported.written = Some(now);
                }
                self.schedule_rebalancing().await;
                // An instruction whose announcement was missed is found here.
                if refreshed.instructions_waiting {
                    return self.deliver().await;
                }
            }
            // Another node took this connection for gone, or the database lost the table's
            // contents. The next flush registers again and writes everything.
            Ok(_) => self.registered = false,
            Err(error) => {
                tracing::warn!(name: "platform.report.failed", error = %error, "cannot store event processor reports");
            }
        }
        Ok(())
    }

    /// Sets the processors that changed here to be rebalanced, now that their new status is
    /// stored. Only those with a load balancing strategy are.
    async fn schedule_rebalancing(&mut self) {
        if self.rebalance.is_empty() {
            return;
        }
        let processors: Vec<(String, String)> = self.rebalance.drain().collect();
        let scheduled = self
            .store
            .store()
            .schedule_balances(&self.context, &processors, self.balance_delay.as_secs_f64())
            .await;
        if let Err(error) = scheduled {
            tracing::warn!(name: "platform.schedule.failed", error = %error, "cannot set processors to be rebalanced");
        }
    }

    /// Removes what the database knows of the connection.
    async fn leave(&mut self) {
        if !self.registered {
            return;
        }
        if let Err(error) = self
            .store
            .store()
            .remove_platform_client(&self.id, self.balance_delay.as_secs_f64())
            .await
        {
            tracing::warn!(name: "platform.leave.failed", error = %error, "cannot remove a platform connection");
        }
    }
}
