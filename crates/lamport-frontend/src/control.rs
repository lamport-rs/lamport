//! The event processor control plane: what every node knows about the processors of the
//! clients connected to any node, and the background work that keeps it true.

use std::sync::Arc;
use std::time::Duration;

use crate::proto::compat::processor::{
    CLIENT_DISCONNECTED_CODE, CLIENT_DISCONNECTED_MIDDLE, CLIENT_DISCONNECTED_START, INSTRUCTION_TIMEOUT_CODE,
    INSTRUCTION_TIMEOUT_PREFIX,
};
use crate::proto::grpc::admin;
use crate::proto::grpc::control::PlatformOutboundInstruction;
use lamport_eventstore::EventStore;
use lamport_persistence::{DueBalance, NewInstruction, Outcome};
use prost::Message as _;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tonic::Status;

use crate::processors::{
    Dispatch, Instance, MovePlan, Processor, ProcessorId, balancing_moves, combine, failure_status, group,
    moves_segments, plan_merge, plan_move, plan_pause, plan_split, plan_start, refused, releases, status_requests,
};
use crate::{decode, status};

/// How often a node removes the platform connections that stopped refreshing.
const REAP_INTERVAL: Duration = Duration::from_secs(5);

/// How often an operation looks for its clients' answers without having heard of one.
const RESULT_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// How long an instruction outlives the longest wait for its answer before any node may
/// remove it.
const INSTRUCTION_GRACE: Duration = Duration::from_secs(30);

/// How often a node looks for rebalancing runs that are due.
const BALANCE_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// How long a rebalancing run waits for every instance to report a fresh status. A run that
/// does not get them is given up: moving segments on a stale picture does harm.
const STATUS_REFRESH_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a node has for a rebalancing run it took before the run is due again: the wait
/// for the statuses, and as long again for the database.
const RUN_LEASE: Duration = Duration::from_secs(20);

/// How long a rebalancing run may take before it is given up. Shorter than [`RUN_LEASE`], so
/// that two nodes are never at the runs of one processor.
const RUN_TIMEOUT: Duration = Duration::from_secs(15);

/// How often a rebalancing run looks whether the fresh statuses have arrived.
const STATUS_REFRESH_POLL: Duration = Duration::from_millis(200);

/// How the control plane of a node behaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessorSettings {
    /// How long an operation waits for the clients it instructed to answer.
    pub instruction_timeout: Duration,
    /// How long after its instances changed a processor with a load balancing strategy is
    /// rebalanced. Changes that follow each other within this time are balanced together.
    pub auto_balance_delay: Duration,
}

impl Default for ProcessorSettings {
    fn default() -> Self {
        Self {
            instruction_timeout: Duration::from_secs(10),
            auto_balance_delay: Duration::from_secs(15),
        }
    }
}

/// Something an operator does to an event processor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Operation {
    /// Pause it on every client that runs it.
    Pause,
    /// Start it on every client that runs it.
    Start,
    /// Split its largest segment in two.
    Split,
    /// Merge its smallest segment with that segment's counterpart.
    Merge,
    /// Have the client `target` process `segment`.
    Move {
        /// The segment to move.
        segment: i32,
        /// The client that is to process it.
        target: String,
    },
}

/// Access to the event processors of the connected clients, shared by the services of a node.
#[derive(Debug)]
pub struct Control {
    events: Arc<EventStore>,
    settings: ProcessorSettings,
}

impl Control {
    /// Creates the control plane of a node on top of `events`.
    #[must_use]
    pub fn new(events: Arc<EventStore>, settings: ProcessorSettings) -> Self {
        Self { events, settings }
    }

    /// Returns how this control plane behaves.
    pub(crate) fn settings(&self) -> ProcessorSettings {
        self.settings
    }

    /// Runs this node's share of the control plane's background work until `shutdown`
    /// completes: removing what the connections of a crashed node left behind, and carrying
    /// out the rebalancing runs this node is first to claim.
    pub async fn run(self: Arc<Self>, shutdown: impl Future<Output = ()>) {
        tokio::pin!(shutdown);
        let mut reap = tokio::time::interval(REAP_INTERVAL);
        let mut balance = tokio::time::interval(BALANCE_POLL_INTERVAL);
        // Dropped on the way out, which ends the runs still in progress.
        let mut runs = JoinSet::new();
        loop {
            tokio::select! {
                _ = reap.tick() => {
                    let retention = self.settings.instruction_timeout * 2 + INSTRUCTION_GRACE;
                    let reaped = self
                        .events
                        .store()
                        .reap_platform_clients(self.settings.auto_balance_delay.as_secs_f64(), retention.as_secs_f64())
                        .await;
                    if let Err(error) = reaped {
                        tracing::warn!(name: "control.reap.failed", error = %error, "cannot remove stale platform connections");
                    }
                }
                _ = balance.tick() => {
                    while runs.try_join_next().is_some() {}
                    match self.events.store().claim_due_balances(RUN_LEASE.as_secs_f64()).await {
                        Ok(due) => {
                            for run in due {
                                let control = Arc::clone(&self);
                                runs.spawn(async move { control.rebalance(run).await });
                            }
                        }
                        Err(error) => {
                            tracing::warn!(name: "control.claim.failed", error = %error, "cannot look for due rebalancing runs");
                        }
                    }
                }
                () = &mut shutdown => return,
            }
        }
    }

    /// Carries out a rebalancing run: asks every instance for a fresh status and, once all
    /// have reported, balances the processor with its strategy.
    ///
    /// A run that comes to nothing is not finished, so it is made again, by this node or
    /// another. That ends with the instance that does not answer: its last status is soon too
    /// old for it to be asked.
    async fn rebalance(&self, run: DueBalance) {
        let strategy = &run.strategy;
        let id = ProcessorId {
            context: strategy.context.clone(),
            name: strategy.processor.clone(),
            token_store: strategy.token_store.clone(),
        };
        let balanced = async {
            if moves_segments(&strategy.strategy) {
                if !self.refresh(&id).await? {
                    tracing::warn!(
                        name: "control.rebalance.abandoned",
                        processor = %id.name,
                        context = %id.context,
                        "not every instance of {{processor}} in {{context}} reported its status; not rebalancing yet",
                    );
                    return Ok(());
                }
                self.balance(&id, &strategy.strategy).await?;
            }
            self.events.store().finish_balance(&run).await.map_err(status)
        };
        let balanced = tokio::time::timeout(RUN_TIMEOUT, balanced)
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("the run took too long")));
        if let Err(error) = balanced {
            tracing::warn!(name: "control.rebalance.failed", error = %error, "cannot rebalance a processor");
        }
    }

    /// Asks every instance of a processor for a fresh status and waits for all to report.
    /// Returns whether they did in time.
    async fn refresh(&self, id: &ProcessorId) -> Result<bool, Status> {
        let asked = Instant::now();
        let instances = self.instances_of(id).await?;
        self.request_status(&instances, &id.name).await?;
        while asked.elapsed() < STATUS_REFRESH_TIMEOUT {
            tokio::time::sleep(STATUS_REFRESH_POLL).await;
            // Taken before reading, so that a status counts as fresh only if it is.
            let since_asked = asked.elapsed();
            let instances = self.instances_of(id).await?;
            if instances.iter().all(|instance| instance.reported_ago < since_asked) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Lists the event processors of one context, or of all.
    pub(crate) async fn processors(&self, context: Option<&str>) -> Result<Vec<Processor>, Status> {
        Ok(group(self.instances(context).await?))
    }

    /// Lists the event processor instances of one context, or of all.
    pub(crate) async fn instances(&self, context: Option<&str>) -> Result<Vec<Instance>, Status> {
        let stored = self.events.store().processor_instances(context).await.map_err(status)?;
        stored
            .into_iter()
            .map(|instance| {
                Ok(Instance {
                    info: decode(&instance.info)?,
                    stream_id: instance.stream_id,
                    context: instance.context,
                    client_id: instance.client_id,
                    component: instance.component,
                    reported_ago: Duration::try_from_secs_f64(instance.seconds_since_report).unwrap_or_default(),
                })
            })
            .collect()
    }

    /// Lists the instances that run one processor.
    pub(crate) async fn instances_of(&self, id: &ProcessorId) -> Result<Vec<Instance>, Status> {
        let mut instances = self.instances(Some(&id.context)).await?;
        instances.retain(|instance| {
            instance.info.processor_name == id.name && instance.info.token_store_identifier == id.token_store
        });
        Ok(instances)
    }

    /// Carries out an operation on a processor and waits for the clients it involves.
    ///
    /// An operation that changes the processor's segments is followed by a request for a
    /// fresh status, so that the listing soon shows what became of them.
    ///
    /// # Errors
    ///
    /// Fails if the operation cannot work on the processor as it is, or as
    /// [`Control::execute`] does.
    pub(crate) async fn operate(&self, id: &ProcessorId, operation: &Operation) -> Result<admin::Result, Status> {
        let instances = self.instances_of(id).await?;
        let planned = match operation {
            Operation::Pause => plan_pause(&instances, &id.name),
            Operation::Start => plan_start(&instances, &id.name),
            Operation::Split => plan_split(&instances, &id.name),
            Operation::Merge => plan_merge(&instances, &id.name),
            Operation::Move { segment, target } => match plan_move(&instances, &id.name, *segment, target) {
                Ok(MovePlan::AlreadyThere) => return Ok(admin::Result::Success),
                Ok(MovePlan::Release(dispatch)) => Ok(dispatch),
                Err(refusal) => Err(refusal),
            },
        };
        let dispatch = planned.map_err(|refusal| refusal.status())?;
        let result = self.execute(dispatch).await?;
        if matches!(operation, Operation::Split | Operation::Merge) {
            self.request_status(&instances, &id.name).await?;
        }
        Ok(result)
    }

    /// Sends the instructions of an operation and waits for the awaited clients to answer.
    ///
    /// # Errors
    ///
    /// Fails with a client's failure, if a client leaves before answering, or if the answers
    /// do not arrive in time.
    async fn execute(&self, dispatch: Dispatch) -> Result<admin::Result, Status> {
        // Listening before sending, so that no answer is announced unheard.
        let mut answered = self.events.instruction_results();
        let awaits = |stream_id: &str| dispatch.awaited.iter().any(|(awaited, _)| awaited == stream_id);
        let instructions: Vec<NewInstruction> = dispatch
            .send
            .iter()
            .map(|(stream_id, request)| NewInstruction {
                instruction_id: dispatch.instruction_id.clone(),
                stream_id: stream_id.clone(),
                body: PlatformOutboundInstruction {
                    request: Some(request.clone()),
                    instruction_id: dispatch.instruction_id.clone(),
                }
                .encode_to_vec(),
                awaited: awaits(stream_id),
            })
            .collect();
        let store = self.events.store();
        store.send_instructions(&instructions).await.map_err(status)?;

        let deadline = Instant::now() + self.settings.instruction_timeout;
        let result = loop {
            match self.answers(&dispatch).await {
                Ok(Some(result)) => break Ok(result),
                Ok(None) => {}
                Err(failed) => break Err(failed),
            }
            let heard = async {
                loop {
                    match answered.recv().await {
                        Ok(id) if id.is_empty() || *id == *dispatch.instruction_id => return,
                        Ok(_) => {}
                        Err(RecvError::Lagged(_)) => return,
                        Err(RecvError::Closed) => std::future::pending().await,
                    }
                }
            };
            tokio::select! {
                () = heard => {}
                () = tokio::time::sleep(RESULT_POLL_INTERVAL) => {}
                () = tokio::time::sleep_until(deadline) => {
                    break Err(refused(
                        tonic::Code::DeadlineExceeded,
                        INSTRUCTION_TIMEOUT_CODE,
                        &format!("{INSTRUCTION_TIMEOUT_PREFIX}{}", dispatch.description),
                    ));
                }
            }
        };
        if let Err(error) = store.forget_instruction(&dispatch.instruction_id).await {
            tracing::warn!(name: "control.forget.failed", error = %error, "cannot remove an instruction");
        }
        result
    }

    /// Asks every instance for a fresh status of the processor `name`, without waiting for it.
    ///
    /// # Errors
    ///
    /// Fails if the requests cannot be stored.
    async fn request_status(&self, instances: &[Instance], name: &str) -> Result<(), Status> {
        let requests: Vec<NewInstruction> = status_requests(instances, name)
            .into_iter()
            .map(|(stream_id, request)| NewInstruction {
                instruction_id: String::new(),
                stream_id,
                body: PlatformOutboundInstruction {
                    request: Some(request),
                    instruction_id: String::new(),
                }
                .encode_to_vec(),
                awaited: false,
            })
            .collect();
        self.events.store().send_instructions(&requests).await.map_err(status)
    }

    /// Has the load balancing strategy named `strategy` even out which instance holds which
    /// segment of a processor, without waiting for the clients to act.
    ///
    /// # Errors
    ///
    /// Fails if the storage layer does.
    pub(crate) async fn balance(&self, id: &ProcessorId, strategy: &str) -> Result<(), Status> {
        let instances = self.instances_of(id).await?;
        let moves = balancing_moves(strategy, &instances);
        let instructions: Vec<NewInstruction> = releases(&instances, &id.name, &moves)
            .into_iter()
            .map(|(stream_id, instruction_id, request)| NewInstruction {
                body: PlatformOutboundInstruction {
                    request: Some(request),
                    instruction_id: instruction_id.clone(),
                }
                .encode_to_vec(),
                instruction_id,
                stream_id,
                awaited: false,
            })
            .collect();
        if instructions.is_empty() {
            return Ok(());
        }
        tracing::info!(
            name: "control.balanced",
            processor = %id.name,
            context = %id.context,
            moves = moves.len(),
            "moving {{moves}} segments of {{processor}} in {{context}}",
        );
        self.events
            .store()
            .send_instructions(&instructions)
            .await
            .map_err(status)
    }

    /// Returns the result of an operation once every awaited client has answered.
    ///
    /// # Errors
    ///
    /// Fails if a client failed or left.
    async fn answers(&self, dispatch: &Dispatch) -> Result<Option<admin::Result>, Status> {
        let outcomes = self
            .events
            .store()
            .instruction_outcomes(&dispatch.instruction_id)
            .await
            .map_err(status)?;
        let mut given = Vec::with_capacity(dispatch.awaited.len());
        for (stream_id, client_id) in &dispatch.awaited {
            match outcomes.iter().find(|(answering, _)| answering == stream_id) {
                // The connection went, and its instructions with it.
                None => {
                    return Err(refused(
                        tonic::Code::NotFound,
                        CLIENT_DISCONNECTED_CODE,
                        &format!(
                            "{CLIENT_DISCONNECTED_START}{client_id}{CLIENT_DISCONNECTED_MIDDLE}{}",
                            dispatch.description
                        ),
                    ));
                }
                Some((_, Some(Outcome::Failure { code, message }))) => return Err(failure_status(code, message)),
                Some((_, Some(outcome))) => given.push(outcome.clone()),
                Some((_, None)) => {}
            }
        }
        Ok((given.len() == dispatch.awaited.len()).then(|| combine(&given)))
    }

    /// Returns the load balancing strategy of each event processor that has one.
    pub(crate) async fn strategies(&self, context: Option<&str>) -> Result<Vec<(ProcessorId, String)>, Status> {
        let strategies = self
            .events
            .store()
            .balancing_strategies(context)
            .await
            .map_err(status)?;
        Ok(strategies
            .into_iter()
            .map(|strategy| {
                let id = ProcessorId {
                    context: strategy.context,
                    name: strategy.processor,
                    token_store: strategy.token_store,
                };
                (id, strategy.strategy)
            })
            .collect())
    }

    /// Gives a processor the load balancing strategy it is rebalanced with on its own.
    ///
    /// # Errors
    ///
    /// Fails if the context does not exist.
    pub(crate) async fn set_strategy(&self, id: &ProcessorId, strategy: &str) -> Result<(), Status> {
        self.events
            .store()
            .set_balancing_strategy(&id.context, &id.name, &id.token_store, strategy)
            .await
            .map_err(status)
    }
}
