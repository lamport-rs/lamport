//! What a database engine does for the store.
//!
//! [`Store`](crate::Store) is the facade every caller holds; it is an [`Engine`] behind a
//! pointer. Each trait here is one concern of the store, in the engine's own SQL: an engine
//! implements all of them. The contract of each operation is documented on the
//! [`Store`](crate::Store) method of the same name, and both engines are held to it.
//!
//! What is the same for every engine is not here: deciding an append
//! ([`append`](crate::append)), the last events appended, kept in memory
//! ([`tail`](crate::tail)), the events read once for all streams
//! ([`shared`](crate::shared)), dividing segments, and the leader session's bookkeeping
//! ([`LeaderSession`](crate::LeaderSession)).

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::append::{Appended, Durability, Room, Write};
use crate::cluster::ChangeFeed;
use crate::dcb::{Criterion, Tag};
use crate::leadership::{ContextLeader, LeaderLocks};
use crate::processors::{
    ApplicationLoad, BalancingStrategy, DueBalance, Instruction, NewInstruction, NodeLoad, Outcome, PlatformClient,
    ProcessorInstance, ProcessorReport, Refreshed,
};
use crate::shared::Page;
use crate::streams::{Assignment, ReadTo, SegmentStatus, SelectionChange, StreamDefinition};
use crate::tail::Tail;
use crate::{
    AcceptedCommand, AcceptedCount, AcceptedState, AppendPaths, CommandLookup, ContextHead, ContextSummary,
    EventCacheUsage, EventPage, HandlerElsewhere, HandlerRecord, HeldCommand, NodeRecord, OpenCommands, Reclaimed,
    Result, Stored,
};

/// A database engine: every concern of the store, and where it reads events from.
pub(crate) trait Engine:
    Contexts
    + Events
    + Snapshots
    + Streams
    + Platform
    + Cluster
    + Leadership
    + Commands
    + Health
    + Debug
    + Send
    + Sync
    + 'static
{
    /// Returns this engine with appends confirmed as `durability` says.
    fn with_durability(&self, durability: Durability) -> Arc<dyn Engine>;

    /// Returns whether the engine has a replica to read events from.
    fn replicated(&self) -> bool;

    /// Returns an engine that reads stored events, their tags, and the position of a
    /// context from the replica, and does everything else as this one does.
    fn reader(&self) -> Arc<dyn Engine>;

    /// Returns whether this is an engine that reads from a replica ([`Engine::reader`]).
    fn reads_replica(&self) -> bool {
        false
    }

    /// Returns how many of the engine's connections are in use and how many are idle.
    fn pool_usage(&self) -> (u32, u32);

    /// Returns how the engine's cache of event bodies was used and what it holds; all
    /// zero for an engine that keeps none.
    fn event_cache_usage(&self) -> EventCacheUsage {
        EventCacheUsage::default()
    }

    /// Returns how the engine's transactions of appends were written; all zero for an engine
    /// that writes them in one way only.
    fn append_paths(&self) -> AppendPaths {
        AppendPaths::default()
    }

    /// Returns the last events this node appended to each context, which its appends fill,
    /// shared by every handle of the engine.
    fn tail(&self) -> &Arc<Tail>;

    /// Returns the room the appends that wait to be written may take, shared by every handle
    /// of the engine.
    fn room(&self) -> &Arc<Room>;
}

/// Whether the database, and its replica, answer.
#[async_trait]
pub(crate) trait Health {
    async fn ping(&self) -> Result<()>;
    async fn ping_replica(&self) -> Option<Result<()>>;
}

/// Contexts and their positions.
#[async_trait]
pub(crate) trait Contexts {
    async fn create_context_in(&self, name: &str, group: &str) -> Result<bool>;
    async fn delete_context(&self, name: &str) -> Result<bool>;
    async fn reclaim(&self, rows: i64) -> Result<Reclaimed>;
    async fn contexts(&self) -> Result<Vec<String>>;
    async fn context_summaries(&self) -> Result<Vec<ContextSummary>>;
    async fn next_position(&self, context: &str) -> Result<i64>;
    async fn heads(&self, contexts: &[String]) -> Result<Vec<ContextHead>>;
}

/// Tagged events: appending them, reading them, and changing their tags.
#[async_trait]
pub(crate) trait Events {
    /// Whether an event's row holds its tags, so that every read returns them for nothing.
    fn rows_hold_tags(&self) -> bool {
        false
    }
    async fn append(&self, context: &str, write: Write) -> Result<Appended>;
    async fn read_dcb_events(
        &self,
        context: &str,
        from: i64,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<EventPage>;
    async fn read_dcb_head_and_events(
        &self,
        context: &str,
        from: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<(i64, EventPage)>;
    /// The events of a context from `from` on, `limit` at most, whole and with their tags, with
    /// the head they lie below; without `from`, the head alone.
    async fn read_dcb_page(&self, context: &str, from: Option<i64>, limit: i64) -> Result<Page>;
    async fn read_dcb_events_backward(
        &self,
        context: &str,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<EventPage>;
    async fn read_dcb_newest(&self, context: &str, before: i64, limit: i64) -> Result<EventPage>;
    async fn dcb_tags_of(&self, context: &str, sequences: &[i64]) -> Result<Vec<(i64, Tag)>>;
    async fn dcb_sequence_at(&self, context: &str, timestamp: i64) -> Result<i64>;
    async fn dcb_tags(&self, context: &str, sequence: i64) -> Result<Vec<Tag>>;
    async fn add_dcb_tags(&self, context: &str, epoch: Option<i64>, sequence: i64, tags: &[Tag]) -> Result<()>;
    async fn remove_dcb_tags(&self, context: &str, epoch: Option<i64>, sequence: i64, tags: &[Tag]) -> Result<()>;
}

/// Snapshots stored under an opaque key.
#[async_trait]
pub(crate) trait Snapshots {
    async fn add_dcb_snapshot(
        &self,
        context: &str,
        epoch: Option<i64>,
        key: &[u8],
        sequence: i64,
        prune: bool,
        body: &[u8],
    ) -> Result<()>;
    async fn delete_dcb_snapshots(&self, context: &str, epoch: Option<i64>, key: &[u8], before: i64) -> Result<()>;
    async fn dcb_snapshots(&self, context: &str, key: &[u8], from: i64, before: i64, limit: i64)
    -> Result<Vec<Stored>>;
    async fn all_dcb_snapshots(
        &self,
        context: &str,
        after: Option<(&[u8], i64)>,
        limit: i64,
    ) -> Result<Vec<(Vec<u8>, Stored)>>;
    async fn last_dcb_snapshot(&self, context: &str, key: &[u8]) -> Result<Option<Stored>>;
}

/// Persistent streams, their segments, and the connections that consume them.
#[async_trait]
pub(crate) trait Streams {
    async fn create_stream(&self, context: &str, definition: &StreamDefinition, position: i64) -> Result<bool>;
    async fn streams(&self, context: &str) -> Result<Vec<(StreamDefinition, Vec<SegmentStatus>)>>;
    async fn delete_stream(&self, context: &str, stream_id: &str) -> Result<()>;
    async fn update_stream(
        &self,
        context: &str,
        stream_id: &str,
        segments: Option<i32>,
        name: Option<&str>,
    ) -> Result<()>;
    async fn change_selection(&self, context: &str, stream_id: &str, change: SelectionChange<'_>) -> Result<bool>;
    async fn reset_stream(&self, context: &str, stream_id: &str, position: i64) -> Result<()>;
    async fn connect_to_stream(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        client_id: &str,
        selection: Option<&[u8]>,
    ) -> Result<()>;
    async fn disconnect_from_stream(&self, context: &str, stream_id: &str, connection: &str) -> Result<()>;
    async fn renew_stream_connection(&self, connection: &str) -> Result<bool>;
    async fn rebalance_stream(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        unconfirmed: &[i32],
        read: &[ReadTo],
    ) -> Result<Option<Assignment>>;
    async fn release_stream_segment(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
    ) -> Result<()>;
    async fn confirm_stream_position(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
        epoch: i64,
        position: i64,
    ) -> Result<bool>;
    async fn report_stream_error(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
        epoch: i64,
        error: &str,
    ) -> Result<()>;
}

/// What clients report over the platform channel: their connections, their event
/// processors, the instructions for them, and how processors are balanced.
#[async_trait]
pub(crate) trait Platform {
    async fn register_platform_client(&self, client: &PlatformClient<'_>) -> Result<()>;
    async fn report_processors(&self, stream_id: &str, reports: &[ProcessorReport<'_>]) -> Result<Refreshed>;
    async fn remove_platform_client(&self, stream_id: &str, balance_delay_seconds: f64) -> Result<()>;
    async fn reap_platform_clients(
        &self,
        balance_delay_seconds: f64,
        instruction_retention_seconds: f64,
    ) -> Result<u64>;
    async fn client_load(&self, context: &str, component: &str) -> Result<Vec<NodeLoad>>;
    async fn application_loads(&self, node: &str) -> Result<Vec<ApplicationLoad>>;
    async fn client_of(&self, node: &str, context: &str, component: &str) -> Result<Option<String>>;
    async fn processor_instances(&self, context: Option<&str>) -> Result<Vec<ProcessorInstance>>;
    async fn send_instructions(&self, instructions: &[NewInstruction]) -> Result<()>;
    async fn take_instructions(&self, stream_id: &str) -> Result<Vec<Instruction>>;
    async fn record_instruction_outcome(&self, instruction_id: &str, stream_id: &str, outcome: &Outcome) -> Result<()>;
    async fn instruction_outcomes(&self, instruction_id: &str) -> Result<Vec<(String, Option<Outcome>)>>;
    async fn forget_instruction(&self, instruction_id: &str) -> Result<()>;
    async fn set_balancing_strategy(
        &self,
        context: &str,
        processor: &str,
        token_store: &str,
        strategy: &str,
    ) -> Result<()>;
    async fn balancing_strategies(&self, context: Option<&str>) -> Result<Vec<BalancingStrategy>>;
    async fn schedule_balances(&self, context: &str, processors: &[(String, String)], delay_seconds: f64)
    -> Result<()>;
    async fn claim_due_balances(&self, lease_seconds: f64) -> Result<Vec<DueBalance>>;
    async fn finish_balance(&self, run: &DueBalance) -> Result<()>;
}

/// What nodes sharing the database need from it: changes and the node registry.
#[async_trait]
pub(crate) trait Cluster {
    async fn changes(&self) -> Result<Box<dyn ChangeFeed>>;
    async fn register_node(&self, name: &str, host_name: &str, grpc_port: i32, http_port: i32) -> Result<()>;
    async fn remove_node(&self, name: &str) -> Result<()>;
    async fn nodes(&self) -> Result<Vec<NodeRecord>>;
    async fn forget_nodes(&self, age: Duration) -> Result<u64>;
    async fn publish_handlers(&self, node: &str, endpoint: &str, handlers: &[HandlerRecord]) -> Result<()>;
    async fn handlers_elsewhere(&self, node: &str) -> Result<Vec<HandlerElsewhere>>;
    async fn handlers(&self, context: &str) -> Result<Vec<HandlerElsewhere>>;
}

/// The records of the commands that were answered, which a command sent again is answered
/// with, and the commands that were accepted and have not ended.
#[async_trait]
pub(crate) trait Commands {
    async fn command(&self, context: &str, id: &str) -> Result<CommandLookup>;
    async fn record_command(&self, context: &str, id: &str, name: &str, answer: &[u8]) -> Result<bool>;
    async fn prune_commands(&self, age: Duration, rows: i64) -> Result<u64>;
    async fn set_command_deadline(&self, context: &str, deadline: Option<Duration>) -> Result<bool>;
    /// Returns the number of the new hold and the time left until the command's deadline
    /// if `node` has the command now, and nothing if another node has it.
    async fn accept_command(
        &self,
        node: &str,
        context: &str,
        id: &str,
        name: &str,
        body: &[u8],
        deadline: Duration,
    ) -> Result<Option<(i64, Duration)>>;
    async fn accepted_command(&self, context: &str, id: &str, hold: i64) -> Result<AcceptedState>;
    async fn finish_command(&self, context: &str, id: &str, name: &str, answer: &[u8]) -> Result<()>;
    async fn end_command(&self, context: &str, id: &str, hold: i64) -> Result<()>;
    async fn held_commands(&self, node: &str) -> Result<Vec<HeldCommand>>;
    async fn accepted_command_counts(&self) -> Result<Vec<AcceptedCount>>;
    async fn open_commands(&self, context: &str, limit: i64) -> Result<OpenCommands>;
    async fn release_commands(&self, node: &str) -> Result<()>;
    async fn release_command(&self, context: &str, id: &str, hold: i64) -> Result<()>;
    async fn claim_commands(
        &self,
        node: &str,
        handlers: &[(String, String)],
        limit: i64,
    ) -> Result<Vec<AcceptedCommand>>;
    async fn prune_accepted_commands(&self, node: &str, rows: i64) -> Result<u64>;
}

/// The leadership of replication groups: the registry, the sessions that hold the locks,
/// and the receipts of appends sent on to a leader.
#[async_trait]
pub(crate) trait Leadership {
    async fn context_leaders(&self) -> Result<Vec<ContextLeader>>;
    async fn context_leader(&self, context: &str) -> Result<Option<ContextLeader>>;
    async fn leaders_named(&self, name: &str) -> Result<Vec<ContextLeader>>;
    async fn prune_append_receipts(&self, age: Duration) -> Result<u64>;
    async fn leader_session(&self, node: &str, timeout: Duration) -> Result<Box<dyn LeaderLocks>>;
}

/// Returns `duration` in the whole milliseconds a column holds.
pub(crate) fn as_millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// Returns the duration of `millis`, none if negative.
pub(crate) fn from_millis(millis: i64) -> Duration {
    Duration::from_millis(u64::try_from(millis).unwrap_or(0))
}

/// Returns `names`, each with how many accepted commands `context` has of it, as counts.
pub(crate) fn counted(context: &str, names: Vec<(String, i64)>) -> Vec<AcceptedCount> {
    let of = |(name, commands)| AcceptedCount {
        context: context.to_owned(),
        name,
        commands,
    };
    names.into_iter().map(of).collect()
}

/// Returns the duration of `seconds`, none if negative.
pub(crate) fn from_seconds(seconds: f64) -> Duration {
    Duration::try_from_secs_f64(seconds).unwrap_or(Duration::ZERO)
}
