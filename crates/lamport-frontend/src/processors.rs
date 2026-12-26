//! Event processors as the connected clients report them, and what to make of the reports.
//!
//! Everything here is decided from the reports alone, without I/O: which instances make up
//! one processor, how it is shown, and which instructions an operation on it comes down to.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::proto::compat::OTHER_ERROR_CODE;
use crate::proto::compat::processor::{
    DESCRIPTION_END, DESCRIPTION_MIDDLE, MODE_TRACKING, MODE_UNKNOWN, MOVE_NO_OTHER_CLIENT, MOVE_NO_THREADS,
    MOVE_UNKNOWN_TARGET, NO_SEGMENTS_END, NO_SEGMENTS_START, NOT_FOUND, OPERATION_MERGE, OPERATION_MOVE,
    OPERATION_PAUSE, OPERATION_SPLIT, OPERATION_START, RESULTS_SINCE, STRATEGY_THREAD_NUMBER, WARNING_DUPLICATED_CLAIM,
    WARNING_UNCLAIMED_SEGMENTS, failure,
};
use crate::proto::grpc::admin;
use crate::proto::grpc::control::platform_outbound_instruction::Request as Outbound;
use crate::proto::grpc::control::{EventProcessorInfo, EventProcessorReference, EventProcessorSegmentReference};
use lamport_persistence::Outcome;
use tonic::Status;
use uuid::Uuid;

use crate::coded;

/// One event processor on one connected client.
#[derive(Debug, Clone)]
pub(crate) struct Instance {
    /// Identifier of the platform connection that reported it.
    pub(crate) stream_id: String,
    /// Context the client connected to.
    pub(crate) context: String,
    /// Identifier of the client instance.
    pub(crate) client_id: String,
    /// Name of the application the client is an instance of.
    pub(crate) component: String,
    /// The status the client last reported.
    pub(crate) info: EventProcessorInfo,
    /// How long ago the status was last written.
    pub(crate) reported_ago: Duration,
}

/// What makes instances the same processor: they share a token store in one context.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ProcessorId {
    /// Context the processor's clients are connected to.
    pub(crate) context: String,
    /// Name of the processor.
    pub(crate) name: String,
    /// Identifier of the token store the processor uses.
    pub(crate) token_store: String,
}

/// An event processor with the instances that run it.
#[derive(Debug, Clone)]
pub(crate) struct Processor {
    pub(crate) id: ProcessorId,
    pub(crate) instances: Vec<Instance>,
}

/// Groups instances into processors, ordered by context, name, and token store.
pub(crate) fn group(instances: Vec<Instance>) -> Vec<Processor> {
    let mut processors: BTreeMap<ProcessorId, Vec<Instance>> = BTreeMap::new();
    for instance in instances {
        let id = ProcessorId {
            context: instance.context.clone(),
            name: instance.info.processor_name.clone(),
            token_store: instance.info.token_store_identifier.clone(),
        };
        processors.entry(id).or_default().push(instance);
    }
    processors
        .into_iter()
        .map(|(id, instances)| Processor { id, instances })
        .collect()
}

impl Processor {
    /// Returns the mode the instances agree on, or that it is unknown.
    pub(crate) fn mode(&self) -> &str {
        let mut modes = self.instances.iter().map(|instance| instance.info.mode.as_str());
        match modes.next() {
            Some(mode) if modes.all(|other| other == mode) => mode,
            _ => MODE_UNKNOWN,
        }
    }

    /// Returns whether every instance reads a stream of events and keeps a token.
    pub(crate) fn is_streaming(&self) -> bool {
        self.instances
            .iter()
            .all(|instance| instance.info.is_streaming_processor || instance.info.mode == MODE_TRACKING)
    }

    /// Returns what looks wrong about how the processor's segments are held.
    ///
    /// Segments that are each one part of `n` cover all events when their parts add up to
    /// the whole; a streaming processor whose segments add up to less leaves events
    /// unprocessed, and a segment two instances report is being claimed back and forth.
    pub(crate) fn warnings(&self) -> Vec<&'static str> {
        let mut held: Vec<(i32, i32)> = segments(&self.instances)
            .map(|(_, segment, one_part_of)| (segment, one_part_of))
            .collect();
        held.sort_unstable();
        let claims = held.len();
        held.dedup_by_key(|(segment, _)| *segment);
        let covered: f64 = held
            .iter()
            .filter(|(_, one_part_of)| *one_part_of > 0)
            .map(|(_, one_part_of)| 1.0 / f64::from(*one_part_of))
            .sum();
        let mut warnings = Vec::new();
        if held.len() < claims {
            warnings.push(WARNING_DUPLICATED_CLAIM);
        }
        if self.is_streaming() && covered < 1.0 - 1e-9 {
            warnings.push(WARNING_UNCLAIMED_SEGMENTS);
        }
        warnings
    }

    /// Returns the processor as administration clients are shown it.
    ///
    /// The identifier carries no context, as clients expect.
    pub(crate) fn to_admin(&self, strategy: Option<&str>) -> admin::EventProcessor {
        admin::EventProcessor {
            identifier: Some(admin::EventProcessorIdentifier {
                processor_name: self.id.name.clone(),
                token_store_identifier: self.id.token_store.clone(),
                context_name: String::new(),
            }),
            mode: self.mode().to_owned(),
            is_streaming: self.is_streaming(),
            client_instance: self.instances.iter().map(Instance::to_admin).collect(),
            load_balancing_strategy_name: strategy.unwrap_or_default().to_owned(),
        }
    }
}

impl Instance {
    /// Returns the number of segments the instance can hold: those its threads are
    /// processing plus those its idle threads could take.
    pub(crate) fn capacity(&self) -> i32 {
        self.info.active_threads.saturating_add(self.info.available_threads)
    }

    fn to_admin(&self) -> admin::EventProcessorInstance {
        admin::EventProcessorInstance {
            client_id: self.client_id.clone(),
            is_running: self.info.running,
            max_capacity: self.capacity(),
            claimed_segment: self
                .info
                .segment_status
                .iter()
                .map(|segment| admin::EventProcessorSegment {
                    id: segment.segment_id,
                    one_part_of: segment.one_part_of,
                    claimed_by: self.client_id.clone(),
                    is_caught_up: segment.caught_up,
                    is_replaying: segment.replaying,
                    token_position: segment.token_position,
                    is_in_error: !segment.error_state.is_empty(),
                    error: segment.error_state.clone(),
                })
                .collect(),
        }
    }
}

/// Why an operation on a processor is not attempted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// No connected client runs the processor.
    NotFound,
    /// No client holds a segment of the processor with this name.
    NoSegments(String),
    /// The client a segment is to move to does not run the processor.
    UnknownTarget,
    /// The client a segment is to move to has no thread free to process it.
    NoAvailableThreads,
    /// No client but the one a segment is to move to runs the processor.
    NoOtherClient,
}

/// Returns a status that carries `error_code` both as metadata and, in brackets, at the
/// start of its message, which is how clients are told why an operation did not work.
pub(crate) fn refused(code: tonic::Code, error_code: &'static str, message: &str) -> Status {
    coded(Status::new(code, format!("[{error_code}] {message}")), error_code)
}

impl Refusal {
    /// Returns the status the caller is answered with.
    pub(crate) fn status(&self) -> Status {
        match self {
            Self::NotFound => refused(tonic::Code::NotFound, NOT_FOUND.0, NOT_FOUND.1),
            Self::UnknownTarget => refused(tonic::Code::NotFound, MOVE_UNKNOWN_TARGET.0, MOVE_UNKNOWN_TARGET.1),
            Self::NoAvailableThreads => refused(tonic::Code::NotFound, MOVE_NO_THREADS.0, MOVE_NO_THREADS.1),
            Self::NoOtherClient => refused(tonic::Code::Cancelled, OTHER_ERROR_CODE, MOVE_NO_OTHER_CLIENT),
            // This one message comes without its code in front.
            Self::NoSegments(name) => coded(
                Status::cancelled(format!("{NO_SEGMENTS_START}{name}{NO_SEGMENTS_END}")),
                OTHER_ERROR_CODE,
            ),
        }
    }
}

/// The instructions one operation sends, and whose answers it waits for.
#[derive(Debug, Clone)]
pub(crate) struct Dispatch {
    /// Identifier every instruction carries and every answer names.
    pub(crate) instruction_id: String,
    /// What the operation is, for the messages about how it ended.
    pub(crate) description: String,
    /// The instructions, each with the platform connection it goes to.
    pub(crate) send: Vec<(String, Outbound)>,
    /// The platform connections whose answer is waited for, each with its client.
    pub(crate) awaited: Vec<(String, String)>,
}

impl Dispatch {
    /// Starts an operation named `operation` on the processor `name`, waiting for `awaited`.
    fn new(operation: &str, name: &str, awaited: &[&Instance]) -> Self {
        let instruction_id = Uuid::new_v4().to_string();
        let mut clients: Vec<&str> = awaited.iter().map(|instance| instance.client_id.as_str()).collect();
        clients.sort_unstable();
        clients.dedup();
        let description = format!(
            "{operation} of {name}{DESCRIPTION_MIDDLE}{instruction_id}{DESCRIPTION_END}{}",
            clients.join(", ")
        );
        Self {
            instruction_id,
            description,
            send: Vec::new(),
            awaited: awaited
                .iter()
                .map(|instance| (instance.stream_id.clone(), instance.client_id.clone()))
                .collect(),
        }
    }
}

/// Plans one instruction for every instance, each of which must answer.
fn plan_for_all(
    instances: &[Instance],
    name: &str,
    operation: &str,
    instruction: impl Fn(EventProcessorReference) -> Outbound,
) -> Result<Dispatch, Refusal> {
    if instances.is_empty() {
        return Err(Refusal::NotFound);
    }
    let mut dispatch = Dispatch::new(operation, name, &instances.iter().collect::<Vec<_>>());
    dispatch.send = instances
        .iter()
        .map(|instance| {
            let reference = EventProcessorReference {
                processor_name: name.to_owned(),
            };
            (instance.stream_id.clone(), instruction(reference))
        })
        .collect();
    Ok(dispatch)
}

/// Plans pausing the processor `name` on every instance.
pub(crate) fn plan_pause(instances: &[Instance], name: &str) -> Result<Dispatch, Refusal> {
    plan_for_all(instances, name, OPERATION_PAUSE, Outbound::PauseEventProcessor)
}

/// Plans starting the processor `name` on every instance.
pub(crate) fn plan_start(instances: &[Instance], name: &str) -> Result<Dispatch, Refusal> {
    plan_for_all(instances, name, OPERATION_START, Outbound::StartEventProcessor)
}

/// Returns the segments of a processor, each with the instance that holds it and how many
/// such segments make up the whole, in the order the instances are given.
fn segments(instances: &[Instance]) -> impl Iterator<Item = (&Instance, i32, i32)> {
    instances.iter().flat_map(|instance| {
        instance
            .info
            .segment_status
            .iter()
            .map(move |segment| (instance, segment.segment_id, segment.one_part_of))
    })
}

fn segment_reference(name: &str, segment: i32) -> EventProcessorSegmentReference {
    EventProcessorSegmentReference {
        processor_name: name.to_owned(),
        segment_identifier: segment,
    }
}

/// Returns the segment that, merged with `segment`, makes a segment twice the size.
///
/// A segment that is one part of `n` covers the tokens whose hash, taken modulo `n`, is the
/// segment's number. Its counterpart differs in the highest bit that `n` distinguishes.
pub(crate) fn sibling(segment: i32, one_part_of: i32) -> i32 {
    segment ^ (one_part_of >> 1)
}

/// Returns the segment that `size`, given how many such segments make up the whole, puts first,
/// with the instance that holds it and that number.
///
/// Of several equal ones it is that of the instance whose client's identifier comes first, and
/// of those the one it reported last. Clients of Axon Server count on the last: the connector's own
/// test has one instance report two halves, and expects the second to be split and merged.
fn pick<K: Ord>(instances: &[Instance], size: impl Fn(i32) -> K) -> Option<(&Instance, i32, i32)> {
    let mut by_client: Vec<&Instance> = instances.iter().collect();
    by_client.sort_by(|a, b| (&a.client_id, &a.stream_id).cmp(&(&b.client_id, &b.stream_id)));
    by_client
        .into_iter()
        .flat_map(|instance| {
            let reported = instance.info.segment_status.iter().rev();
            reported.map(move |segment| (instance, segment.segment_id, segment.one_part_of))
        })
        .min_by_key(|&(_, _, one_part_of)| size(one_part_of))
}

/// Plans splitting the largest segment of the processor `name`, on the instance holding it.
pub(crate) fn plan_split(instances: &[Instance], name: &str) -> Result<Dispatch, Refusal> {
    let (owner, segment, _) = pick(instances, |one_part_of| one_part_of).ok_or(Refusal::NotFound)?;
    let mut dispatch = Dispatch::new(OPERATION_SPLIT, name, &[owner]);
    let split = Outbound::SplitEventProcessorSegment(segment_reference(name, segment));
    dispatch.send.push((owner.stream_id.clone(), split));
    Ok(dispatch)
}

/// Plans merging the smallest segment of the processor `name` with its counterpart, on the
/// instance holding the former.
///
/// The other clients holding segments are told to release the counterpart, so that the
/// merging instance can claim it; only that instance's answer is waited for.
pub(crate) fn plan_merge(instances: &[Instance], name: &str) -> Result<Dispatch, Refusal> {
    let (owner, segment, one_part_of) =
        pick(instances, std::cmp::Reverse).ok_or_else(|| Refusal::NoSegments(name.to_owned()))?;
    let mut dispatch = Dispatch::new(OPERATION_MERGE, name, &[owner]);
    let counterpart = segment_reference(name, sibling(segment, one_part_of));
    dispatch.send = instances
        .iter()
        .filter(|instance| !instance.info.segment_status.is_empty() && instance.client_id != owner.client_id)
        .map(|instance| {
            (
                instance.stream_id.clone(),
                Outbound::ReleaseSegment(counterpart.clone()),
            )
        })
        .collect();
    let merge = Outbound::MergeEventProcessorSegment(segment_reference(name, segment));
    dispatch.send.push((owner.stream_id.clone(), merge));
    Ok(dispatch)
}

/// What moving a segment comes down to.
#[derive(Debug, Clone)]
pub(crate) enum MovePlan {
    /// The target already holds the segment.
    AlreadyThere,
    /// The other clients release the segment, for the target to claim.
    Release(Dispatch),
}

/// Plans moving `segment` of the processor `name` to the client `target`.
///
/// Every other client is told to release the segment and must answer. Nothing is sent to
/// the target: a client claims the segments it finds free.
pub(crate) fn plan_move(instances: &[Instance], name: &str, segment: i32, target: &str) -> Result<MovePlan, Refusal> {
    let receiving = instances
        .iter()
        .find(|instance| instance.client_id == target)
        .ok_or(Refusal::UnknownTarget)?;
    let held = |status: &crate::proto::grpc::control::event_processor_info::SegmentStatus| status.segment_id == segment;
    if receiving.info.segment_status.iter().any(held) {
        return Ok(MovePlan::AlreadyThere);
    }
    if receiving.info.available_threads < 1 {
        return Err(Refusal::NoAvailableThreads);
    }
    let others: Vec<&Instance> = instances
        .iter()
        .filter(|instance| instance.client_id != target)
        .collect();
    if others.is_empty() {
        return Err(Refusal::NoOtherClient);
    }
    let mut dispatch = Dispatch::new(OPERATION_MOVE, name, &others);
    dispatch.send = others
        .iter()
        .map(|instance| {
            let release = Outbound::ReleaseSegment(segment_reference(name, segment));
            (instance.stream_id.clone(), release)
        })
        .collect();
    Ok(MovePlan::Release(dispatch))
}

/// A segment to move so that the instances of a processor share its segments more evenly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Move {
    /// The segment to move.
    pub(crate) segment: i32,
    /// The client that is to process it.
    pub(crate) target: String,
}

/// Returns the moves the load balancing strategy named `strategy` makes among `instances`.
///
/// Any name but that of the one strategy that moves segments stands for moving nothing.
pub(crate) fn balancing_moves(strategy: &str, instances: &[Instance]) -> Vec<Move> {
    if moves_segments(strategy) {
        thread_number_moves(instances)
    } else {
        Vec::new()
    }
}

/// Returns whether a processor may be balanced differently now that one of its instances,
/// which reported `before`, reports `now`: whether anything [`thread_number_moves`] goes by
/// changed, or which processor it is an instance of.
pub(crate) fn changes_balance(before: &EventProcessorInfo, now: &EventProcessorInfo) -> bool {
    let decisive = |info: &EventProcessorInfo| {
        (
            info.running,
            info.active_threads,
            info.available_threads,
            info.segment_status.len(),
        )
    };
    decisive(before) != decisive(now) || before.token_store_identifier != now.token_store_identifier
}

/// Returns whether the load balancing strategy named `strategy` ever moves a segment.
pub(crate) fn moves_segments(strategy: &str) -> bool {
    strategy == STRATEGY_THREAD_NUMBER.0
}

/// Returns the moves that give each running instance its share of the segments.
///
/// The segments the running instances hold are shared out evenly, but no instance is given
/// more than it has threads for, counting those processing a segment and those idle; what
/// one cannot take goes to the others. Where the segments do not divide evenly, the instances
/// holding the most keep the one over, so that instances differing by one are left alone. An
/// instance above its share gives its highest-numbered segments, to the instances below theirs
/// in the order of their names.
fn thread_number_moves(instances: &[Instance]) -> Vec<Move> {
    struct Load<'a> {
        client: &'a str,
        capacity: usize,
        segments: Vec<i32>,
        share: usize,
    }
    let mut loads: Vec<Load<'_>> = instances
        .iter()
        .filter(|instance| instance.info.running)
        .map(|instance| {
            let mut segments: Vec<i32> = instance
                .info
                .segment_status
                .iter()
                .map(|segment| segment.segment_id)
                .collect();
            segments.sort_unstable();
            Load {
                client: &instance.client_id,
                capacity: usize::try_from(instance.info.available_threads).unwrap_or_default() + segments.len(),
                segments,
                share: 0,
            }
        })
        .collect();
    loads.sort_by(|a, b| a.client.cmp(b.client));

    // Who gets one over an even share: those holding most, then by name.
    let mut by_holding: Vec<usize> = (0..loads.len()).collect();
    by_holding.sort_by_key(|&index| std::cmp::Reverse(loads[index].segments.len()));
    let mut open = by_holding;
    let mut left: usize = loads.iter().map(|load| load.segments.len()).sum();
    while !open.is_empty() {
        let (even, over) = (left / open.len(), left % open.len());
        let wanted = |rank: usize| even + usize::from(rank < over);
        let capped: Vec<usize> = open
            .iter()
            .enumerate()
            .filter(|&(rank, &index)| loads[index].capacity < wanted(rank))
            .map(|(_, &index)| index)
            .collect();
        if capped.is_empty() {
            for (rank, &index) in open.iter().enumerate() {
                loads[index].share = wanted(rank);
            }
            break;
        }
        for index in capped {
            loads[index].share = loads[index].capacity;
            left -= loads[index].capacity;
            open.retain(|&other| other != index);
        }
    }

    let mut given: Vec<i32> = Vec::new();
    for load in &mut loads {
        while load.segments.len() > load.share {
            given.extend(load.segments.pop());
        }
    }
    let mut given = given.into_iter();
    let mut moves = Vec::new();
    for load in &loads {
        for _ in load.segments.len()..load.share {
            let Some(segment) = given.next() else {
                return moves;
            };
            moves.push(Move {
                segment,
                target: load.client.to_owned(),
            });
        }
    }
    moves
}

/// Returns the instructions that carry out `moves` on the processor `name`: for each, every
/// instance but the target's releases the segment, for the target to claim. Each instruction
/// comes with an identifier of its own.
pub(crate) fn releases(instances: &[Instance], name: &str, moves: &[Move]) -> Vec<(String, String, Outbound)> {
    moves
        .iter()
        .flat_map(|moved| {
            instances
                .iter()
                .filter(|instance| instance.client_id != moved.target)
                .map(|instance| {
                    let release = Outbound::ReleaseSegment(segment_reference(name, moved.segment));
                    (instance.stream_id.clone(), Uuid::new_v4().to_string(), release)
                })
        })
        .collect()
}

/// Returns the instructions that ask every instance for a fresh status of the processor `name`.
pub(crate) fn status_requests(instances: &[Instance], name: &str) -> Vec<(String, Outbound)> {
    instances
        .iter()
        .map(|instance| {
            let reference = EventProcessorReference {
                processor_name: name.to_owned(),
            };
            (
                instance.stream_id.clone(),
                Outbound::RequestEventProcessorInfo(reference),
            )
        })
        .collect()
}

/// Returns whether a client library of this version answers an instruction with its
/// result. One that does not only acknowledges it, and so does one of an unknown version.
pub(crate) fn reports_results(version: &str) -> bool {
    let mut parts = version.split('.').map(str::parse::<u32>);
    let (Some(Ok(major)), Some(Ok(minor))) = (parts.next(), parts.next()) else {
        return false;
    };
    (major, minor) >= RESULTS_SINCE
}

/// Returns the result of an operation every awaited client answered without failing.
pub(crate) fn combine(outcomes: &[Outcome]) -> admin::Result {
    if outcomes.contains(&Outcome::Accepted) {
        admin::Result::Accepted
    } else {
        admin::Result::Success
    }
}

/// Returns the status for an instruction a client failed, given its error code and message.
pub(crate) fn failure_status(code: &str, message: &str) -> Status {
    let (status, code) = failure(code);
    refused(status, code, message)
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::proto::compat::processor::EXECUTION_FAILED_CODE;
    use crate::proto::grpc::control::event_processor_info::SegmentStatus;

    use super::*;

    /// Builds an instance of `processor` on `client` holding `segments`, each given as
    /// `(segment, one part of)`.
    pub(crate) fn instance(client: &str, processor: &str, segments: &[(i32, i32)]) -> Instance {
        Instance {
            stream_id: format!("stream-{client}"),
            context: "default".to_owned(),
            client_id: client.to_owned(),
            component: "component".to_owned(),
            reported_ago: Duration::ZERO,
            info: EventProcessorInfo {
                processor_name: processor.to_owned(),
                mode: MODE_TRACKING.to_owned(),
                active_threads: i32::try_from(segments.len()).unwrap(),
                running: true,
                segment_status: segments
                    .iter()
                    .map(|&(segment_id, one_part_of)| SegmentStatus {
                        segment_id,
                        one_part_of,
                        ..SegmentStatus::default()
                    })
                    .collect(),
                available_threads: 2,
                token_store_identifier: "store".to_owned(),
                is_streaming_processor: true,
                ..EventProcessorInfo::default()
            },
        }
    }

    #[test]
    fn a_processor_is_balanced_anew_when_what_decides_it_changes() {
        let before = instance("a", "orders", &[(0, 2), (1, 2)]).info;
        assert!(!changes_balance(&before, &before));
        let changed = |change: fn(&mut EventProcessorInfo)| {
            let mut now = before.clone();
            change(&mut now);
            changes_balance(&before, &now)
        };
        assert!(changed(|now| now.running = false), "stopped");
        assert!(changed(|now| now.active_threads = 1), "works on fewer segments");
        assert!(changed(|now| now.available_threads = 0), "has no thread to spare");
        assert!(changed(|now| now.token_store_identifier = "other".to_owned()));
        assert!(changed(|now| now.segment_status.truncate(1)), "holds fewer segments");

        assert!(!changed(|now| now.segment_status[0].token_position = 99));
        assert!(!changed(|now| now.segment_status[0].caught_up = true));
        assert!(!changed(|now| now.segment_status[0].replaying = true));
    }

    #[test]
    fn instances_sharing_name_token_store_and_context_are_one_processor() {
        let mut elsewhere = instance("c", "orders", &[]);
        elsewhere.context = "other".to_owned();
        let mut other_store = instance("d", "orders", &[]);
        other_store.info.token_store_identifier = "second".to_owned();
        let processors = group(vec![
            instance("a", "orders", &[(0, 2)]),
            instance("b", "orders", &[(1, 2)]),
            elsewhere,
            other_store,
            instance("a", "billing", &[]),
        ]);

        let shape: Vec<_> = processors
            .iter()
            .map(|processor| {
                (
                    processor.id.context.as_str(),
                    processor.id.name.as_str(),
                    processor.id.token_store.as_str(),
                    processor.instances.len(),
                )
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("default", "billing", "store", 1),
                ("default", "orders", "second", 1),
                ("default", "orders", "store", 2),
                ("other", "orders", "store", 1),
            ]
        );
    }

    #[test]
    fn the_mode_is_the_one_every_instance_reports_or_unknown() {
        let mut pooled = instance("b", "orders", &[]);
        pooled.info.mode = "Pooled Streaming".to_owned();
        let agreeing = group(vec![instance("a", "orders", &[]), instance("b", "orders", &[])]);
        let differing = group(vec![instance("a", "orders", &[]), pooled]);

        assert_eq!(agreeing[0].mode(), MODE_TRACKING);
        assert_eq!(differing[0].mode(), MODE_UNKNOWN);
    }

    #[test]
    fn a_processor_is_streaming_only_if_every_instance_is() {
        let mut subscribing = instance("b", "orders", &[]);
        subscribing.info.mode = "Subscribing".to_owned();
        subscribing.info.is_streaming_processor = false;
        let mut tracking_by_mode = instance("c", "orders", &[]);
        tracking_by_mode.info.is_streaming_processor = false;

        assert!(group(vec![instance("a", "orders", &[]), tracking_by_mode])[0].is_streaming());
        assert!(!group(vec![instance("a", "orders", &[]), subscribing])[0].is_streaming());
    }

    #[test]
    fn an_instance_is_shown_with_its_capacity_and_segments() {
        let mut failing = instance("a", "orders", &[(0, 2), (1, 2)]);
        failing.info.segment_status[1].error_state = "boom".to_owned();
        failing.info.segment_status[0].token_position = 42;
        let shown = group(vec![failing])[0].to_admin(Some("threadNumber"));

        assert_eq!(shown.load_balancing_strategy_name, "threadNumber");
        assert_eq!(shown.identifier.as_ref().unwrap().context_name, "");
        let instance = &shown.client_instance[0];
        assert_eq!((instance.client_id.as_str(), instance.max_capacity), ("a", 4));
        let segments = &instance.claimed_segment;
        assert_eq!((segments[0].token_position, segments[0].is_in_error), (42, false));
        assert_eq!(
            (
                segments[1].claimed_by.as_str(),
                segments[1].is_in_error,
                segments[1].error.as_str()
            ),
            ("a", true, "boom")
        );
    }

    #[test]
    fn pausing_and_starting_instruct_every_instance_and_wait_for_each() {
        let instances = [instance("b", "orders", &[(0, 2)]), instance("a", "orders", &[(1, 2)])];

        let pause = plan_pause(&instances, "orders").unwrap();
        let start = plan_start(&instances, "orders").unwrap();

        let reference = EventProcessorReference {
            processor_name: "orders".to_owned(),
        };
        assert_eq!(
            pause.send,
            [
                ("stream-b".to_owned(), Outbound::PauseEventProcessor(reference.clone())),
                ("stream-a".to_owned(), Outbound::PauseEventProcessor(reference.clone())),
            ]
        );
        assert_eq!(
            pause.awaited,
            [
                ("stream-b".to_owned(), "b".to_owned()),
                ("stream-a".to_owned(), "a".to_owned())
            ]
        );
        assert_eq!(
            pause.description,
            format!("Pause of orders (instruction {}), sent to a, b", pause.instruction_id)
        );
        assert_eq!(start.send[0].1, Outbound::StartEventProcessor(reference));
        assert!(
            start.description.starts_with("Start of orders "),
            "{}",
            start.description
        );
    }

    #[test]
    fn a_processor_nobody_runs_is_not_found() {
        let refusal = plan_pause(&[], "orders").unwrap_err();

        assert_eq!(refusal, Refusal::NotFound);
        assert_eq!(refusal.status().code(), tonic::Code::NotFound);
    }

    #[test]
    fn clients_answer_with_results_from_the_version_that_introduced_them() {
        for version in ["4.6.0", "4.10.1", "5.0", "2024.1.0"] {
            assert!(reports_results(version), "{version}");
        }
        for version in ["4.5.9", "3.9.0", "", "4", "snapshot"] {
            assert!(!reports_results(version), "{version}");
        }
    }

    #[test]
    fn an_acknowledgement_among_the_answers_makes_the_result_accepted() {
        assert_eq!(combine(&[Outcome::Success, Outcome::Success]), admin::Result::Success);
        assert_eq!(combine(&[Outcome::Success, Outcome::Accepted]), admin::Result::Accepted);
    }

    #[test]
    fn a_failed_instruction_is_answered_by_what_the_clients_code_stands_for() {
        let executing = failure_status(EXECUTION_FAILED_CODE, "boom");
        let unknown = failure_status("", "boom");

        assert_eq!(
            (executing.code(), executing.message()),
            (
                tonic::Code::Internal,
                format!("[{EXECUTION_FAILED_CODE}] boom").as_str()
            )
        );
        assert_eq!(
            (unknown.code(), unknown.message()),
            (tonic::Code::Cancelled, format!("[{OTHER_ERROR_CODE}] boom").as_str())
        );
    }

    #[test]
    fn the_counterpart_of_a_segment_differs_in_its_highest_bit() {
        let counterparts = [(0, 2), (1, 2), (1, 4), (3, 4), (2, 8), (0, 1)].map(|(id, parts)| sibling(id, parts));

        assert_eq!(counterparts, [1, 0, 3, 1, 6, 0]);
    }

    #[test]
    fn splitting_asks_the_holder_of_the_largest_segment() {
        let instances = [
            instance("a", "orders", &[(1, 4), (0, 2)]),
            instance("b", "orders", &[(3, 4)]),
            instance("c", "orders", &[]),
        ];

        let split = plan_split(&instances, "orders").unwrap();

        let reference = segment_reference("orders", 0);
        assert_eq!(
            split.send,
            [("stream-a".to_owned(), Outbound::SplitEventProcessorSegment(reference))]
        );
        assert_eq!(split.awaited, [("stream-a".to_owned(), "a".to_owned())]);
        assert!(
            split.description.starts_with("Split of orders "),
            "{}",
            split.description
        );
    }

    /// Returns the segment that `plan` has split or merged, and the client that is to do it.
    fn picked(plan: &Dispatch) -> (i32, &str) {
        let segment = plan.send.iter().find_map(|(_, request)| match request {
            Outbound::SplitEventProcessorSegment(segment) | Outbound::MergeEventProcessorSegment(segment) => {
                Some(segment.segment_identifier)
            }
            _ => None,
        });
        (segment.expect("a segment is picked"), &plan.awaited[0].1)
    }

    /// The spreads that Axon Server was asked to split and merge, with what it picked. The instance
    /// it prefers is `a` here.
    #[test]
    fn of_equal_segments_the_one_the_first_instance_reported_last_is_picked() {
        type Spread = &'static [(i32, i32)];
        type Picked = (i32, &'static str);
        let spreads: [(Spread, Spread, Picked, Picked); 15] = [
            (&[(0, 1)], &[], (0, "a"), (0, "a")),
            (&[(0, 2), (1, 2)], &[], (1, "a"), (1, "a")),
            (&[(1, 2), (0, 2)], &[], (0, "a"), (0, "a")),
            (&[(0, 2)], &[(1, 2)], (0, "a"), (0, "a")),
            (&[(1, 2)], &[(0, 2)], (1, "a"), (1, "a")),
            (&[(0, 2)], &[(1, 4), (3, 4)], (0, "a"), (3, "b")),
            (&[(1, 4), (3, 4)], &[(0, 2)], (0, "b"), (3, "a")),
            (&[(1, 2), (0, 4)], &[(2, 4)], (1, "a"), (0, "a")),
            (&[(2, 4)], &[(1, 2), (0, 4)], (1, "b"), (2, "a")),
            (&[(0, 4), (2, 4)], &[(1, 4), (3, 4)], (2, "a"), (2, "a")),
            (&[(1, 4), (3, 4)], &[(0, 4), (2, 4)], (3, "a"), (3, "a")),
            (&[(0, 4), (1, 4)], &[(2, 4), (3, 4)], (1, "a"), (1, "a")),
            (&[(0, 4), (1, 4), (2, 4), (3, 4)], &[], (3, "a"), (3, "a")),
            (&[(0, 2), (3, 8)], &[(1, 4), (7, 8)], (0, "a"), (3, "a")),
            (&[(1, 4), (7, 8)], &[(0, 2), (3, 8)], (0, "b"), (7, "a")),
        ];
        for (first, second, split, merged) in spreads {
            let (a, b) = (instance("a", "orders", first), instance("b", "orders", second));
            for instances in [[a.clone(), b.clone()], [b, a]] {
                let spread = format!("{first:?} and {second:?}");
                assert_eq!(
                    picked(&plan_split(&instances, "orders").unwrap()),
                    split,
                    "split of {spread}"
                );
                assert_eq!(
                    picked(&plan_merge(&instances, "orders").unwrap()),
                    merged,
                    "merge of {spread}"
                );
            }
        }
    }

    #[test]
    fn merging_releases_the_counterpart_elsewhere_and_merges_on_the_holder() {
        let instances = [
            instance("a", "orders", &[(0, 2)]),
            instance("b", "orders", &[(1, 4)]),
            instance("c", "orders", &[(3, 4)]),
            instance("d", "orders", &[]),
        ];

        let merge = plan_merge(&instances, "orders").unwrap();

        let release = Outbound::ReleaseSegment(segment_reference("orders", 3));
        assert_eq!(
            merge.send,
            [
                ("stream-a".to_owned(), release.clone()),
                ("stream-c".to_owned(), release),
                (
                    "stream-b".to_owned(),
                    Outbound::MergeEventProcessorSegment(segment_reference("orders", 1))
                ),
            ],
            "of the smallest segments the first instance's is merged; the clients holding \
             segments release its counterpart, and one holding none is left alone"
        );
        assert_eq!(merge.awaited, [("stream-b".to_owned(), "b".to_owned())]);
    }

    #[test]
    fn a_processor_without_segments_is_neither_split_nor_merged() {
        let instances = [instance("a", "orders", &[])];

        let split = plan_split(&instances, "orders").unwrap_err();
        let merge = plan_merge(&instances, "orders").unwrap_err();

        assert_eq!(split, Refusal::NotFound);
        assert_eq!(merge.status().code(), tonic::Code::Cancelled);
        assert_eq!(
            merge.status().message(),
            "the processor orders has no segments to merge"
        );
    }

    #[test]
    fn moving_a_segment_releases_it_on_every_client_but_the_target() {
        let instances = [
            instance("a", "orders", &[(0, 2)]),
            instance("b", "orders", &[(1, 2)]),
            instance("c", "orders", &[]),
        ];

        let MovePlan::Release(release) = plan_move(&instances, "orders", 0, "b").unwrap() else {
            panic!("the target does not hold the segment yet");
        };

        let released = Outbound::ReleaseSegment(segment_reference("orders", 0));
        assert_eq!(
            release.send,
            [
                ("stream-a".to_owned(), released.clone()),
                ("stream-c".to_owned(), released)
            ]
        );
        assert_eq!(
            release.awaited,
            [
                ("stream-a".to_owned(), "a".to_owned()),
                ("stream-c".to_owned(), "c".to_owned())
            ]
        );
        assert!(
            release.description.starts_with("Move of orders "),
            "{}",
            release.description
        );
    }

    #[test]
    fn a_move_is_refused_for_the_first_reason_that_applies() {
        let mut busy = instance("b", "orders", &[(1, 2)]);
        busy.info.available_threads = 0;
        let instances = [instance("a", "orders", &[(0, 2)]), busy.clone()];

        assert_eq!(plan_move(&[], "orders", 0, "a").unwrap_err(), Refusal::UnknownTarget);
        assert_eq!(
            plan_move(&instances, "orders", 0, "z").unwrap_err(),
            Refusal::UnknownTarget
        );
        assert!(
            matches!(plan_move(&instances, "orders", 1, "b"), Ok(MovePlan::AlreadyThere)),
            "holding the segment comes before having no thread for it"
        );
        assert_eq!(
            plan_move(&instances, "orders", 0, "b").unwrap_err(),
            Refusal::NoAvailableThreads
        );
        assert_eq!(
            plan_move(&[busy], "orders", 0, "b").unwrap_err(),
            Refusal::NoAvailableThreads,
            "having no thread comes before being alone"
        );
        assert_eq!(
            plan_move(&instances[..1], "orders", 1, "a").unwrap_err(),
            Refusal::NoOtherClient
        );
    }

    /// Returns the moves of the thread number strategy as `(segment, target)`.
    fn moves(instances: &[Instance]) -> Vec<(i32, String)> {
        balancing_moves("threadNumber", instances)
            .into_iter()
            .map(|moved| (moved.segment, moved.target))
            .collect()
    }

    #[test]
    fn each_instance_is_brought_to_an_equal_share_with_its_highest_segments_given_first() {
        let instances = [
            instance("c", "orders", &[(5, 8)]),
            instance("a", "orders", &[(0, 8), (1, 8), (2, 8), (3, 8), (4, 8)]),
            instance("b", "orders", &[]),
        ];

        assert_eq!(
            moves(&instances),
            [(4, "b".to_owned()), (3, "b".to_owned()), (2, "c".to_owned())],
            "five, none, and one become two each; takers are served in the order of their names"
        );
        assert_eq!(moves(&instances[1..2]), []);
    }

    #[test]
    fn a_share_that_does_not_divide_evenly_stays_with_those_holding_most() {
        let instances = [
            instance("a", "orders", &[(0, 8)]),
            instance("b", "orders", &[(1, 8), (2, 8), (3, 8), (4, 8), (5, 8)]),
            instance("c", "orders", &[(6, 8), (7, 8)]),
        ];

        assert_eq!(
            moves(&instances),
            [(5, "a".to_owned()), (4, "c".to_owned())],
            "eight over three is three, three and two; the two over go to b and c, which hold most"
        );
    }

    #[test]
    fn an_instance_takes_no_more_segments_than_it_has_threads_for() {
        let mut one_thread = instance("b", "orders", &[]);
        one_thread.info.available_threads = 1;
        let mut no_thread = instance("c", "orders", &[]);
        no_thread.info.available_threads = 0;
        let instances = [
            instance("a", "orders", &[(0, 4), (1, 4), (2, 4), (3, 4)]),
            one_thread,
            no_thread,
        ];

        assert_eq!(
            moves(&instances),
            [(3, "b".to_owned())],
            "c has no thread, b one; a keeps the other three"
        );
    }

    #[test]
    fn instances_that_differ_by_one_segment_are_left_alone() {
        let instances = [
            instance("a", "orders", &[(0, 4), (1, 4)]),
            instance("b", "orders", &[(2, 4)]),
        ];

        assert_eq!(moves(&instances), []);
        assert_eq!(balancing_moves("disabled", &instances), []);
        assert_eq!(balancing_moves("no such strategy", &instances), []);
    }

    #[test]
    fn an_instance_that_is_not_running_takes_nothing_but_is_told_to_release() {
        let mut stopped = instance("c", "orders", &[]);
        stopped.info.running = false;
        let instances = [
            instance("a", "orders", &[(0, 2), (1, 2)]),
            instance("b", "orders", &[]),
            stopped,
        ];

        let moves = balancing_moves("threadNumber", &instances);
        let released = releases(&instances, "orders", &moves);

        assert_eq!(
            moves,
            [Move {
                segment: 1,
                target: "b".to_owned()
            }]
        );
        let release = Outbound::ReleaseSegment(segment_reference("orders", 1));
        let sent: Vec<_> = released
            .iter()
            .map(|(stream, _, request)| (stream.as_str(), request))
            .collect();
        assert_eq!(sent, [("stream-a", &release), ("stream-c", &release)]);
        assert_ne!(
            released[0].1, released[1].1,
            "each instruction has an identifier of its own"
        );
    }

    #[test]
    fn segments_held_twice_or_not_at_all_are_warned_about() {
        let complete = group(vec![
            instance("a", "orders", &[(0, 2)]),
            instance("b", "orders", &[(1, 4), (3, 4)]),
        ]);
        let unclaimed = group(vec![
            instance("a", "orders", &[(0, 2)]),
            instance("b", "orders", &[(1, 4)]),
        ]);
        let duplicated = group(vec![
            instance("a", "orders", &[(0, 2), (1, 2)]),
            instance("b", "orders", &[(1, 2)]),
        ]);
        let mut subscribing = instance("a", "orders", &[]);
        subscribing.info.is_streaming_processor = false;
        subscribing.info.mode = "Subscribing".to_owned();

        assert_eq!(complete[0].warnings(), [] as [&str; 0]);
        assert_eq!(unclaimed[0].warnings(), ["some segments are not claimed"]);
        assert_eq!(
            duplicated[0].warnings(),
            ["a segment is claimed by more than one instance"]
        );
        assert_eq!(group(vec![subscribing])[0].warnings(), [] as [&str; 0]);
    }
}
