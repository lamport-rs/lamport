//! Protocol literals that existing clients and deployment tooling already use.
//!
//! These names are fixed by compatibility and are not Lamport's to choose. Keep every such
//! literal here so the rest of the workspace refers to it by constant.

/// Request metadata key that names the context a call applies to.
pub const CONTEXT_METADATA_KEY: &str = "axoniq-context";

/// Request metadata key that carries the client's access token.
pub const ACCESS_TOKEN_METADATA_KEY: &str = "axoniq-access-token";

/// Request metadata key that carries the client's instance identifier.
pub const CLIENT_ID_METADATA_KEY: &str = "axoniq-clientid";

/// Metadata key under which Axon Framework 5 names the cause of a message it publishes.
///
/// The value is the identifier of the message whose handling published it: for the events
/// a command handler publishes, the identifier of the command. It is the framework's
/// default, which an application can change.
pub const CAUSATION_ID_METADATA_KEY: &str = "causationId";

/// Node name of a single-node deployment of the server existing tooling was written for.
///
/// Context management requests name the node that takes each role.
pub const SINGLE_NODE_NAME: &str = "axonserver";

/// Status message clients receive when an append violates its consistency condition.
///
/// Clients compare this text verbatim, including the type name it embeds.
pub const CONSISTENCY_CONDITION_NOT_MET: &str =
    "io.axoniq.axonserver.eventstore.api.ConsistencyConditionException: Consistency condition is not met.";

/// Start of the status message for an append whose consistency marker lies beyond the head.
///
/// The full message is this, the marker, [`MARKER_AHEAD_MIDDLE`], the head, and
/// [`MARKER_AHEAD_END`]. Clients recognize the refusal by the type name it starts with, as in
/// [`CONSISTENCY_CONDITION_NOT_MET`]; the rest is Lamport's own wording.
pub const MARKER_AHEAD_START: &str =
    "io.axoniq.axonserver.eventstore.api.ConsistencyConditionException: the consistency marker ";

/// Middle of the status message that starts with [`MARKER_AHEAD_START`].
pub const MARKER_AHEAD_MIDDLE: &str = " is ahead of the head of the context, ";

/// End of the status message that starts with [`MARKER_AHEAD_START`].
pub const MARKER_AHEAD_END: &str = ".";

/// Key of the tag that carries the aggregate identifier of an event appended through the
/// aggregate API. Reading an aggregate selects by this tag.
pub const AGGREGATE_ID_TAG_KEY: &str = "AGGREGATE_ID";

/// Prefix of the snapshot key an aggregate's snapshots are stored under, followed by the
/// aggregate identifier.
pub const AGGREGATE_SNAPSHOT_KEY_PREFIX: &str = "sn-";

/// Status message for an aggregate-API call the tagged store has no answer to. The status
/// is what clients act on; the wording is Lamport's own.
pub const NOT_SUPPORTED_IN_DCB: &str = "not available on a DCB context";

/// Status message for every attempt to transform the events of a context. The status is
/// what clients act on; the wording is Lamport's own.
pub const TRANSFORMATION_NOT_SUPPORTED: &str = "event transformations are not available on a DCB context";

/// Start of the status message for an ad-hoc query that is turned away, followed by the reason.
pub const QUERY_REFUSED_PREFIX: &str = "CANCELLED: ";

/// Status message for an ad-hoc query that names a column the result does not have,
/// followed by the name.
pub const INVALID_IDENTIFIER: &str = "unknown field: ";

/// Response metadata key that carries the machine-readable error code of a failed call.
pub const ERROR_CODE_METADATA_KEY: &str = "axoniq-errorcode";

/// What every error code of the protocol starts with, before its number.
pub const ERROR_CODE_START: &str = "AXONIQ-";

/// Returns whether `code` is an error code of the protocol that a client, a handler or the
/// server gives a failed request, and not just text of that form.
#[must_use]
pub fn is_error_code(code: &str) -> bool {
    let Some(number) = code.strip_prefix(ERROR_CODE_START) else {
        return false;
    };
    number.bytes().all(|byte| byte.is_ascii_digit())
        && (number.len() == 4 || number.len() == 5 && !number.starts_with('0'))
        && matches!(
            number.parse(),
            Ok(
                1
                | 1000..=1004
                | 2000
                | 2001
                | 2100
                | 3001
                | 3002
                | 4000..=4009
                | 5000..=5009
                | 6001
                | 9000
                | 9001
                | 9100..=9102
                | 9200
                | 9900
                | 11000,
            )
        )
}

/// Error code for an aggregate event whose sequence number is not the next one.
pub const INVALID_SEQUENCE_CODE: &str = "AXONIQ-2000";

/// Error code of the answer to a command nobody handles.
pub const NO_HANDLER_FOR_COMMAND_CODE: &str = "AXONIQ-4000";

/// Start of the message of the answer to a command nobody handles, followed by the name of
/// the command.
///
/// Clients compare this text with the name, verbatim.
pub const NO_HANDLER_FOR_COMMAND_START: &str = "No Handler for command: ";

/// Error code of the answer to a command whose handler disconnected before answering it.
pub const COMMAND_HANDLER_LOST_CODE: &str = "AXONIQ-4001";

/// Error code of the answer to a command that failed at its handler, or was not answered in time.
pub const COMMAND_EXECUTION_ERROR_CODE: &str = "AXONIQ-4002";

/// Error code of the answer to a command that could not be given to a handler.
pub const COMMAND_DISPATCH_ERROR_CODE: &str = "AXONIQ-4003";

/// Error code of the answer to a query nobody handles, and message of the status a
/// subscription query nobody handles fails with.
pub const NO_HANDLER_FOR_QUERY_CODE: &str = "AXONIQ-5000";

/// Error code of the answer to a command whose identifier is another command's.
///
/// Clients take it for a refusal and don't send the command again.
pub const COMMAND_DUPLICATED_CODE: &str = "AXONIQ-4005";

/// Error code of the answer to a query that could not be given to a handler.
pub const QUERY_DISPATCH_ERROR_CODE: &str = "AXONIQ-5002";

/// Error code of the answer to a query whose handler disconnected before completing it.
pub const QUERY_HANDLER_LOST_CODE: &str = "AXONIQ-4001";

/// Error code of the answer to a query that took longer than the server lets a query take.
pub const QUERY_TIMED_OUT_CODE: &str = "AXONIQ-5006";

/// Milliseconds a handler is told a query has, when its sender gave it no time of its own.
pub const DEFAULT_QUERY_TIMEOUT_MS: i64 = 5_000;

/// Error code of the acknowledgement of an instruction the server does not know.
pub const UNSUPPORTED_INSTRUCTION_CODE: &str = "AXONIQ-1002";

/// Error code for a failure that has no more specific code.
pub const OTHER_ERROR_CODE: &str = "AXONIQ-0001";

/// Error code for an append that is larger than the server takes.
pub const APPEND_TOO_LARGE_CODE: &str = "AXONIQ-9200";

/// Error code for a call to a context that has no leader to take it.
pub const NO_LEADER_CODE: &str = "AXONIQ-2100";

/// Start of the status message for a call to a context that has no leader to take it,
/// followed by the name of the context. Clients act on the status and [`NO_LEADER_CODE`].
pub const NO_LEADER_START: &str = "no node leads the context ";

/// Server version reported to clients, which gate features on its format.
///
/// Clients enable scheduling and later features only for versions shaped like a year. This
/// is the release of the client API whose contracts `proto/` holds.
pub const REPORTED_VERSION: &str = "2026.1.0";

/// Error code for a call that carries no access token although one is required.
pub const MISSING_TOKEN_CODE: &str = "AXONIQ-1000";

/// Error code for a call whose access token is not accepted.
pub const INVALID_TOKEN_CODE: &str = "AXONIQ-1001";

/// Literals of event processor administration: what clients and operators' tooling compare.
pub mod processor {
    /// Mode reported for a processor whose instances do not agree on one.
    pub const MODE_UNKNOWN: &str = "Unknown";

    /// Mode that marks an instance as a streaming processor even if it does not say so.
    pub const MODE_TRACKING: &str = "Tracking";

    /// Name and label of the load balancing strategy that moves nothing.
    pub const STRATEGY_DISABLED: (&str, &str) = ("disabled", "Disabled");

    /// Name and label of the load balancing strategy that evens out the number of segments
    /// each instance holds, within the threads it has.
    pub const STRATEGY_THREAD_NUMBER: (&str, &str) = ("threadNumber", "Threads");

    /// Warning shown for a processor of which two instances report the same segment.
    pub const WARNING_DUPLICATED_CLAIM: &str = "a segment is claimed by more than one instance";

    /// Warning shown for a processor whose reported segments do not cover all events.
    pub const WARNING_UNCLAIMED_SEGMENTS: &str = "some segments are not claimed";

    /// Error code and status message for an operation on a processor no connected client runs.
    pub const NOT_FOUND: (&str, &str) = ("AXONIQ-2800", "no such event processor");

    /// Error code for an instruction that was not answered in time.
    pub const INSTRUCTION_TIMEOUT_CODE: &str = "AXONIQ-11000";

    /// Start of the status message for an instruction that was not answered in time,
    /// followed by the description of the instruction.
    pub const INSTRUCTION_TIMEOUT_PREFIX: &str = "no answer in time to ";

    /// Error code for an instruction whose client left before answering.
    pub const CLIENT_DISCONNECTED_CODE: &str = "AXONIQ-6001";

    /// Start of the status message for an instruction whose client left before answering.
    ///
    /// The full message is this, the client, [`CLIENT_DISCONNECTED_MIDDLE`], and the
    /// description of the instruction.
    pub const CLIENT_DISCONNECTED_START: &str = "client ";

    /// Middle of the status message that starts with [`CLIENT_DISCONNECTED_START`].
    pub const CLIENT_DISCONNECTED_MIDDLE: &str = " went away before answering ";

    /// Middle of the description of an instruction: it follows the operation and the
    /// processor name, and is followed by the instruction identifier.
    pub const DESCRIPTION_MIDDLE: &str = " (instruction ";

    /// End of the description of an instruction, followed by the clients it was sent to.
    pub const DESCRIPTION_END: &str = "), sent to ";

    /// Name of the operation that pauses a processor, as descriptions spell it.
    pub const OPERATION_PAUSE: &str = "Pause";

    /// Name of the operation that starts a processor, as descriptions spell it.
    pub const OPERATION_START: &str = "Start";

    /// Name of the operation that splits a segment of a processor, as descriptions spell it.
    pub const OPERATION_SPLIT: &str = "Split";

    /// Name of the operation that merges two segments of a processor, as descriptions spell it.
    pub const OPERATION_MERGE: &str = "Merge";

    /// Name of the operation that moves a segment of a processor, as descriptions spell it.
    pub const OPERATION_MOVE: &str = "Move";

    /// Error code and status message for moving a segment to a client that does not run the
    /// processor.
    pub const MOVE_UNKNOWN_TARGET: (&str, &str) = ("AXONIQ-2801", "the target of the move does not run the processor");

    /// Error code and status message for moving a segment to a client all of whose threads
    /// are busy.
    pub const MOVE_NO_THREADS: (&str, &str) = ("AXONIQ-2802", "the target has no thread free for the segment");

    /// Status message for moving a segment when no client but the target runs the processor.
    pub const MOVE_NO_OTHER_CLIENT: &str = "no other instance holds the segment";

    /// Start of the status message for merging a processor that holds no segment, followed
    /// by the processor name and [`NO_SEGMENTS_END`].
    pub const NO_SEGMENTS_START: &str = "the processor ";

    /// End of the status message that starts with [`NO_SEGMENTS_START`].
    pub const NO_SEGMENTS_END: &str = " has no segments to merge";

    /// First major and minor version of the client library whose clients answer an
    /// instruction with its result. Older clients only acknowledge it.
    pub const RESULTS_SINCE: (u32, u32) = (4, 6);

    /// Error code a client sends with the result of an instruction it could not carry out.
    pub const EXECUTION_FAILED_CODE: &str = "AXONIQ-1004";

    /// Returns the status code and the error code a failed instruction is answered with,
    /// given the error code the client sent.
    ///
    /// A code clients are not known to send is answered as a failure without a more
    /// specific code.
    #[must_use]
    pub fn failure(client_code: &str) -> (tonic::Code, &'static str) {
        match client_code {
            "AXONIQ-1002" => (tonic::Code::Unknown, "AXONIQ-1002"),
            "AXONIQ-1003" => (tonic::Code::Internal, "AXONIQ-1003"),
            EXECUTION_FAILED_CODE => (tonic::Code::Internal, EXECUTION_FAILED_CODE),
            _ => (tonic::Code::Cancelled, super::OTHER_ERROR_CODE),
        }
    }
}
