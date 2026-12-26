//! Persistent streams: event streams whose progress the server keeps per segment.
//!
//! A stream divides events over a fixed number of segments, by a key its sequencing policy
//! derives from each event, so that events sharing a key stay in order. The connections to
//! a stream, on whichever node, share its segments; each connection is sent the events of
//! the segments it holds and confirms how far it has processed them.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use crate::proto::compat::OTHER_ERROR_CODE;
use crate::proto::grpc::event::{Event, EventWithToken};
use crate::proto::grpc::meta_data_value::Data as MetaData;
use crate::proto::grpc::streams::persistent_stream_service_server::PersistentStreamService;
use crate::proto::grpc::streams::reset_stream_configuration::Type as ResetTo;
use crate::proto::grpc::streams::stream_request::Request as Inbound;
use crate::proto::grpc::streams::stream_signal::Type as Signal;
use crate::proto::grpc::streams::{
    CreateResult, CreateStreamRequest, CreateStreamResponse, DeleteStreamRequest, InitializationProperties,
    ListStreamsRequest, OpenSegment, PersistentStreamEvent, ResetStreamRequest, SegmentPosition, SequencingPolicy,
    StreamRequest, StreamSignal, StreamStatus, UpdateStreamRequest,
};
use lamport_eventstore::EventStore;
use lamport_persistence::{CLOSE_TIMEOUT, Claimed, Error, Following, ReadTo, StreamDefinition};
use tokio::time::Instant;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::access::{CHANGE, Caller};
use crate::aggregate::Numbering;
use crate::events::load;
use crate::expression::{DELIVERED_EVENT, Delivered, Expression};
use crate::limits::Limits;
use crate::metrics::{Delivery, Open, delivered};
use crate::replies::{Replies, ReplyStream, reply_queue};
use crate::{READ_BATCH, add_permits, coded, context_of, reply_all, status};
use prost::Message as _;

/// Initial position that means "start after the newest event".
const HEAD_POSITION: i64 = -99;

/// Position a client confirms to say it has finished with a segment the server closed.
const SEGMENT_DONE_MARKER: i64 = -45;

/// How often a connection refreshes itself and rechecks its share of the segments.
const REFRESH_INTERVAL: Duration = Duration::from_secs(2);

/// How many of the messages that have arrived a connection takes in before it does anything else.
const MESSAGES_AT_ONCE: usize = 1_000;

/// Sequencing policies, by the names clients use for them.
const POLICIES: [&str; 5] = [
    "SequentialPerAggregatePolicy",
    "FullConcurrencyPolicy",
    "PropertySequencingPolicy",
    "MetaDataSequencingPolicy",
    "SequentialPolicy",
];

/// Serves persistent streams.
#[derive(Debug)]
pub(crate) struct Streams {
    store: Arc<EventStore>,
    /// Name of this node, which labels the metrics it records.
    node: String,
    limits: Limits,
}

impl Streams {
    pub(crate) fn new(store: Arc<EventStore>, node: String, limits: Limits) -> Self {
        Self { store, node, limits }
    }
}

fn cancelled(message: impl Into<String>) -> Status {
    coded(Status::cancelled(message), OTHER_ERROR_CODE)
}

/// Maps a storage error to a status, giving stream errors the wording clients expect.
fn stream_status(context: &str, stream_id: &str, error: Error) -> Status {
    match error {
        Error::UnknownStream(key) => cancelled(format!("no persistent stream {key}")),
        Error::StreamConflict { expected_policy } => cancelled(format!(
            "the persistent stream {context}/{stream_id} has the sequencing policy {expected_policy}; \
             open it with that policy"
        )),
        other => status(other),
    }
}

/// Returns the stream `properties` describe, and the position it is to start at.
fn described(stream_id: &str, properties: InitializationProperties) -> Result<(StreamDefinition, i64), Status> {
    let policy = properties.sequencing_policy.unwrap_or_default();
    if !POLICIES.contains(&policy.policy_name.as_str()) {
        return Err(cancelled(format!(
            "the sequencing policy {} is not one of: {}",
            policy.policy_name,
            POLICIES.join(", ")
        )));
    }
    let definition = StreamDefinition {
        stream_id: stream_id.to_owned(),
        name: properties.stream_name,
        segments: properties.segments.max(1),
        policy: policy.policy_name,
        policy_parameters: policy.parameter,
        filter: properties.filter,
        selection: None,
    };
    Ok((definition, properties.initial_position))
}

/// Refuses a subscription of Lamport's own protocol, which is kept among the persistent streams
/// and is not one: it is held to a selection that nothing here reads, and its consumers rely on
/// what only their own frontend sees to.
fn check_kind(definition: &StreamDefinition) -> Result<(), Status> {
    if definition.selection.is_some() {
        return Err(cancelled(format!(
            "{} is a subscription of Lamport's own protocol, not a persistent stream",
            definition.stream_id
        )));
    }
    Ok(())
}

/// Refuses to change the stream `stream_id` if it is none of this protocol
/// ([`check_kind`]). One that does not exist is for the change itself to refuse.
pub(crate) async fn check_own(store: &EventStore, context: &str, stream_id: &str) -> Result<(), Status> {
    let definition = store.store().stream(context, stream_id).await.map_err(status)?;
    definition.as_ref().map_or(Ok(()), check_kind)
}

/// Refuses more segments than the node's limits allow.
fn check_segments(segments: i32, limits: &Limits) -> Result<(), Status> {
    if usize::try_from(segments).is_ok_and(|segments| segments > limits.stream_segments) {
        return Err(cancelled(format!(
            "a persistent stream may have {} segments, not {segments}",
            limits.stream_segments
        )));
    }
    Ok(())
}

/// Creates the stream unless it exists. Returns whether it was created.
///
/// The limits hold here and not where a stream is opened, so that lower ones leave the streams
/// there are alone.
async fn create(
    store: &EventStore,
    limits: &Limits,
    context: &str,
    definition: &StreamDefinition,
    initial_position: i64,
) -> Result<bool, Status> {
    check_segments(definition.segments, limits)?;
    Expression::parse(&definition.filter, DELIVERED_EVENT, limits).map_err(cancelled)?;
    // The stored position is the last confirmed token, so a stream that starts at token
    // `n` is stored as having confirmed `n - 1`.
    let position = if initial_position == HEAD_POSITION {
        store.store().next_position(context).await.map_err(status)? - 1
    } else {
        initial_position.max(0) - 1
    };
    store
        .store()
        .create_stream(context, definition, position)
        .await
        .map_err(|error| stream_status(context, &definition.stream_id, error))
}

/// Has the stream that a connection opens exist, as `properties` describe it. A stream that
/// has to be created needs of the caller what creating one needs.
async fn ensure(
    store: &EventStore,
    limits: &Limits,
    caller: &Caller,
    context: &str,
    stream_id: &str,
    properties: InitializationProperties,
) -> Result<(), Status> {
    let (definition, initial_position) = described(stream_id, properties)?;
    let Some(existing) = store.store().stream(context, stream_id).await.map_err(status)? else {
        caller.authorize(context, CHANGE)?;
        create(store, limits, context, &definition, initial_position).await?;
        return Ok(());
    };
    // Decided here and not by creating it once more: it may be deleted in the meantime, and
    // a caller that only reads would create it.
    if (&existing.policy, &existing.policy_parameters) != (&definition.policy, &definition.policy_parameters) {
        let expected_policy = existing.policy;
        return Err(stream_status(
            context,
            stream_id,
            Error::StreamConflict { expected_policy },
        ));
    }
    Ok(())
}

/// FNV-1a, a stable hash: the segment of a key must not change between nodes or releases.
fn stable_hash(key: &[u8]) -> u64 {
    key.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// Returns the key whose events must stay in order under the stream's sequencing policy.
fn sequencing_key(definition: &StreamDefinition, event: &Event) -> Vec<u8> {
    let per_aggregate = || {
        if event.aggregate_identifier.is_empty() {
            &event.message_identifier
        } else {
            &event.aggregate_identifier
        }
        .clone()
        .into_bytes()
    };
    match definition.policy.as_str() {
        "SequentialPolicy" => Vec::new(),
        "FullConcurrencyPolicy" => event.message_identifier.clone().into_bytes(),
        "MetaDataSequencingPolicy" => {
            let mut key = Vec::new();
            for name in &definition.policy_parameters {
                match event.meta_data.get(name).and_then(|value| value.data.as_ref()) {
                    Some(MetaData::TextValue(text)) => key.extend_from_slice(text.as_bytes()),
                    Some(MetaData::NumberValue(number)) => key.extend_from_slice(&number.to_be_bytes()),
                    Some(MetaData::BooleanValue(boolean)) => key.push(u8::from(*boolean)),
                    Some(MetaData::DoubleValue(double)) => key.extend_from_slice(&double.to_be_bytes()),
                    Some(MetaData::BytesValue(bytes)) => key.extend_from_slice(&bytes.data),
                    None => {}
                }
                key.push(0);
            }
            if key.iter().all(|byte| *byte == 0) {
                per_aggregate()
            } else {
                key
            }
        }
        "PropertySequencingPolicy" => property_key(definition, event).unwrap_or_else(per_aggregate),
        _ => per_aggregate(),
    }
}

/// Reads the sequencing property from a JSON payload.
///
/// The policy's parameters name, in order, the serialization format, the payload type the
/// property belongs to, and the property. Only JSON payloads of that type are inspected;
/// anything else falls back to sequencing per aggregate.
fn property_key(definition: &StreamDefinition, event: &Event) -> Option<Vec<u8>> {
    let [format, payload_type, property, ..] = definition.policy_parameters.as_slice() else {
        return None;
    };
    let payload = event.payload.as_ref()?;
    if !format.eq_ignore_ascii_case("JSON") || payload.r#type != *payload_type {
        return None;
    }
    let document: serde_json::Value = serde_json::from_slice(&payload.data).ok()?;
    let value = property.split('.').try_fold(&document, |value, name| value.get(name))?;
    Some(value.to_string().into_bytes())
}

/// A segment this connection holds, and how far it has been sent.
struct Held {
    /// Token the next read starts at.
    next: i64,
    /// Events the client has asked for and not yet been sent.
    permits: i64,
    /// Events up to this token are replays of an earlier delivery.
    replay_until: i64,
    /// Whether every stored event has been considered, so reading can wait for a change.
    caught_up: bool,
    /// Number of the delivery the segment was claimed for.
    epoch: i64,
    /// Token the segment was claimed after.
    claimed: i64,
    /// Token of the last event the client was sent.
    sent: i64,
    /// Highest token the client confirmed.
    confirmed: i64,
}

/// A segment the client was told is closed while it still had events of it.
///
/// The client may be at work on them, so nobody is sent the segment until it is done: it
/// confirms the last event it was sent, or [`SEGMENT_DONE_MARKER`].
struct Closing {
    /// Number of the delivery the client was sent the events in. What it confirms counts for
    /// that one, and for nothing if the stream was reset or divided anew since.
    epoch: i64,
    /// Token of the last event the client was sent.
    sent: i64,
    /// When the client is not waited for any longer.
    until: Instant,
    /// Whether the segment is to go to another connection.
    given_up: bool,
}

impl Closing {
    /// Waits for the client until the time is up that it has from `now` on.
    fn since(now: Instant, held: &Held, given_up: bool) -> Self {
        Self {
            epoch: held.epoch,
            sent: held.sent,
            until: now + CLOSE_TIMEOUT,
            given_up,
        }
    }

    /// Returns how far it was read as the segment `segment`.
    fn read(&self, segment: i32) -> ReadTo {
        ReadTo {
            segment,
            epoch: self.epoch,
            token: self.sent,
        }
    }

    /// Whether the client is still waited for.
    fn is_awaited(&self, now: Instant) -> bool {
        self.until > now
    }

    /// Takes note that the segment is to go to another connection, as a look that began at
    /// `look` found out. From the first time on the database waits as long as for one that was
    /// open, so this connection does as well: until it says that its client is done, the
    /// segment is nobody's.
    ///
    /// The database was not asked to wait for a client whose time was up by then.
    fn give_up(&mut self, look: Instant, now: Instant) {
        if !self.given_up && self.is_awaited(look) {
            self.given_up = true;
            self.until = now + CLOSE_TIMEOUT;
        }
    }
}

/// What came of what a client sent.
#[derive(Default)]
struct Heard {
    /// It asked for events, so there may be more to send.
    asked: bool,
    /// It is done with a segment, which may open again, here or elsewhere.
    done: bool,
    /// It ended its side of the call, or is gone.
    left: bool,
}

/// What a client confirmed of a segment that is not stored yet.
struct Confirmed {
    /// Number of the delivery the client was sent the events in.
    epoch: i64,
    /// The position it confirmed last, if any.
    position: Option<i64>,
    /// Whether it is done with the segment, which was closed.
    done: bool,
}

impl Held {
    /// Whether the client was sent events that it did not confirm.
    fn is_unconfirmed(&self) -> bool {
        self.sent > self.confirmed
    }

    /// Returns how far it was read as the segment `segment`, if it was since it was claimed.
    fn read(&self, segment: i32) -> Option<ReadTo> {
        (self.next > self.claimed + 1).then_some(ReadTo {
            segment,
            epoch: self.epoch,
            token: self.next - 1,
        })
    }

    /// Whether there may be events to send it.
    fn wants(&self) -> bool {
        self.permits > 0 && !self.caught_up
    }
}

/// Why a connection does not wait any longer for what it waits for.
enum Unfinished {
    /// The segments are not this connection's any more, or its client has gone away.
    Over,
    /// It took [`CLOSE_TIMEOUT`].
    Late,
}

/// How a connection that did not fail came to its end.
enum End {
    /// Its client is done with it, or gone.
    Left,
    /// It lost its claim on the segments, its client took nothing any more or was late with a
    /// segment that came back, the node stops, or the stream is gone.
    Cut,
}

/// One client connection to a persistent stream.
struct Connection {
    store: Arc<EventStore>,
    node: String,
    context: String,
    /// What it reads events with.
    following: Arc<Following>,
    id: String,
    definition: StreamDefinition,
    filter: Expression,
    held: BTreeMap<i32, Held>,
    /// Segments that the client did not say it is done with, also once it is not waited for
    /// any longer.
    closing: BTreeMap<i32, Closing>,
    /// The segment that was read for last.
    read: i32,
    /// When the claim on the segments was last renewed, or was to be.
    renewed: Instant,
    /// What the client is still to be told of its segments, for which there was no room.
    untold: VecDeque<StreamSignal>,
    /// Since when there is no room for what the client is sent and it has taken nothing, if there is
    /// no room.
    full_since: Option<Instant>,
    /// How many replies it had taken then.
    taken: u64,
    /// The size of what there is no room for then.
    lacking: usize,
    /// Whether the client was told that all its segments are closed, because the call is to end.
    leaving: bool,
    replies: Replies<StreamSignal>,
}

impl Connection {
    /// Waits for `work`, and renews the claim on the segments meanwhile: a connection that
    /// waits is not gone, unless it does for [`CLOSE_TIMEOUT`].
    ///
    /// The two run side by side, because both may need a connection to the database, and
    /// `work` may have the last. A renewal that has begun is waited for, also when `work` is
    /// done: given up, it would keep its connection until the database is through with it.
    async fn holding<T>(&mut self, work: impl Future<Output = T>) -> Result<T, Unfinished> {
        let mut work = pin!(work);
        let mut late = pin!(tokio::time::sleep(CLOSE_TIMEOUT));
        loop {
            tokio::select! {
                biased;
                done = &mut work => return Ok(done),
                () = self.replies.closed() => return Err(Unfinished::Over),
                () = &mut late => return Err(Unfinished::Late),
                () = tokio::time::sleep_until(self.renewed + REFRESH_INTERVAL) => {}
            }
            self.renewed = Instant::now();
            let mut renewing = pin!(self.store.store().renew_stream_connection(&self.id));
            let mut done = None;
            let renewed = loop {
                tokio::select! {
                    biased;
                    renewed = &mut renewing => break renewed,
                    outcome = &mut work, if done.is_none() => done = Some(outcome),
                    () = self.replies.closed() => return Err(Unfinished::Over),
                    () = &mut late => return done.ok_or(Unfinished::Late),
                }
            };
            // What keeps the database from answering shows at the next look.
            if matches!(renewed, Ok(false)) {
                return Err(Unfinished::Over);
            }
            if let Some(done) = done {
                return Ok(done);
            }
        }
    }

    /// Renews the claim on the segments if it is time to. For between the statements of
    /// something that may take many.
    ///
    /// A claim that is lost shows at the next look, and so does what keeps the database from
    /// answering. It is not noted as renewed then, or events would be sent without that look.
    async fn renew_if_due(&mut self) {
        if self.renewed.elapsed() < REFRESH_INTERVAL {
            return;
        }
        let began = Instant::now();
        if let Ok(true) = self.store.store().renew_stream_connection(&self.id).await {
            self.renewed = began;
        }
    }

    /// Tells the client what became of a segment, once there is room for it: a connection that
    /// waited for a client to read would not hear what the client says.
    fn tell(&mut self, segment: i32, signal: Signal) {
        // A client that does not know yet that the segment opened again is told neither.
        if signal == Signal::Closed(true) {
            let opening = |untold: &StreamSignal| {
                untold.segment == segment && untold.r#type == Some(Signal::Open(OpenSegment {}))
            };
            if let Some(opening) = self.untold.iter().position(opening) {
                self.untold.remove(opening);
                return;
            }
        }
        self.untold.push_back(StreamSignal {
            segment,
            r#type: Some(signal),
        });
        self.tell_rest();
    }

    /// Tells the client what it was not told yet, as far as there is room.
    fn tell_rest(&mut self) {
        while let Some(signal) = self.untold.pop_front() {
            if let Err(signal) = self.replies.try_send(signal) {
                self.untold.push_front(signal);
                if self.full_since.is_none() {
                    self.full(0);
                }
                return;
            }
        }
    }

    /// Notes that there is no room for a reply of `lacking` bytes, and what the client has taken by
    /// now: its time runs from the same moment, or it would lose what it took just before.
    fn full(&mut self, lacking: usize) {
        self.full_since = Some(Instant::now());
        self.lacking = lacking;
        self.taken = self.replies.taken();
    }

    /// Tells whether a client without room for more has taken something since the last look, and
    /// gives it its time anew if so. A large event waits until much is taken before it.
    fn takes(&mut self) -> bool {
        let taken = self.replies.taken();
        if self.full_since.is_none() || taken == self.taken {
            return false;
        }
        self.full_since = Some(Instant::now());
        self.taken = taken;
        true
    }

    /// Recomputes this connection's segments and tells the client what changed.
    ///
    /// If it was given a segment again that its client never said it was done with, the call is
    /// to end ([`Self::leave`]): what the client may still say of the segment as it was could
    /// not be told from what it says of it now.
    ///
    /// Returns `false` when the connection has to end at once, because the stream is gone or the
    /// others took this connection for gone.
    async fn rebalance(&mut self) -> Result<bool, Status> {
        let now = Instant::now();
        self.renewed = now;
        let unconfirmed = self.held.iter().filter(|(_, held)| held.is_unconfirmed());
        let awaited = self.closing.iter().filter(|(_, closing)| closing.is_awaited(now));
        let unconfirmed: Vec<i32> = unconfirmed
            .map(|(segment, _)| *segment)
            .chain(awaited.map(|(segment, _)| *segment))
            .collect();
        // What a client is still at counts as well: what it confirms of events that were lost
        // must not count for the ones in their place.
        let closing = self.closing.iter().map(|(segment, closing)| closing.read(*segment));
        let read: Vec<ReadTo> = self
            .held
            .iter()
            .filter_map(|(segment, held)| held.read(*segment))
            .chain(closing)
            .collect();
        let assignment = self
            .store
            .store()
            .rebalance_stream(&self.context, &self.definition.stream_id, &self.id, &unconfirmed, &read)
            .await
            .map_err(status)?;
        let Some(assignment) = assignment else { return Ok(false) };

        // Read with the claims, so that no event is sent by another division than the one the
        // segments were claimed under.
        self.definition.segments = assignment.segments;
        let given_up = |segment: i32| !assignment.held.iter().any(|claimed| claimed.segment == segment);
        for (segment, closing) in &mut self.closing {
            if given_up(*segment) {
                closing.give_up(now, Instant::now());
            }
        }
        let lost: Vec<i32> = self
            .held
            .iter()
            .filter(|(segment, held)| {
                !assignment
                    .held
                    .iter()
                    .any(|claimed| claimed.segment == **segment && claimed.epoch == held.epoch)
            })
            .map(|(segment, _)| *segment)
            .collect();
        for segment in lost {
            if let Some(held) = self.held.remove(&segment)
                && held.is_unconfirmed()
            {
                let closing = Closing::since(Instant::now(), &held, given_up(segment));
                self.closing.insert(segment, closing);
            }
            self.tell(segment, Signal::Closed(true));
        }
        for Claimed {
            segment,
            position,
            replay_until,
            epoch,
        } in assignment.held
        {
            if self.leaving || self.held.contains_key(&segment) {
                continue;
            }
            if let Some(closing) = self.closing.get(&segment) {
                if !closing.is_awaited(now) {
                    // It may still be at the events of the others.
                    self.leave(Instant::now() + CLOSE_TIMEOUT);
                }
                continue;
            }
            self.held.insert(
                segment,
                Held {
                    next: position + 1,
                    permits: 0,
                    replay_until,
                    caught_up: false,
                    epoch,
                    claimed: position,
                    sent: position,
                    confirmed: position,
                },
            );
            self.tell(segment, Signal::Open(OpenSegment {}));
        }
        Ok(true)
    }

    /// Tells the client that its segments are closed, because the call is to end, and gives it
    /// until `until` to be done with what it was sent. A later call can only shorten that time.
    ///
    /// All of them stay this connection's for that long, also those the client has nothing of:
    /// the database would give a free one to this connection again.
    fn leave(&mut self, until: Instant) {
        self.leaving = true;
        let now = Instant::now();
        for (segment, held) in std::mem::take(&mut self.held) {
            if held.is_unconfirmed() {
                self.closing.insert(segment, Closing::since(now, &held, true));
            }
            self.tell(segment, Signal::Closed(true));
        }
        for closing in self.closing.values_mut() {
            closing.given_up = true;
            closing.until = closing.until.min(until);
        }
    }

    /// Returns the segment to read for next: the segments that want events take turns.
    fn next_wanting(&self) -> Option<i32> {
        let after = self.held.range((Bound::Excluded(self.read), Bound::Unbounded));
        after
            .chain(self.held.range(..=self.read))
            .find(|(_, held)| held.wants())
            .map(|(number, _)| *number)
    }

    /// Sends the held segments events they have permits for, until about a batch of stored
    /// events has been considered, the time for another look is there, none wants more, or
    /// the client leaves no room.
    ///
    /// A filter that matches little, or a segment that few events fall into, has this read
    /// far more than it sends. What it leaves is for the next call, so that the connection
    /// is looked after in between.
    ///
    /// Returns `false` when the client has gone away.
    async fn deliver(&mut self) -> Result<bool, Status> {
        let until = Instant::now() + REFRESH_INTERVAL;
        let mut considered = 0;
        while considered < READ_BATCH && Instant::now() < until && self.full_since.is_none() {
            let Some(number) = self.next_wanting() else { break };
            self.read = number;
            let Some(read) = self.deliver_batch(number).await? else {
                return Ok(false);
            };
            // A read that finds nothing costs one all the same.
            considered += read.max(1);
        }
        Ok(true)
    }

    /// Reads a batch of events for the segment `number` and sends it those that are its own,
    /// as far as the client takes them in the time between two looks.
    ///
    /// That time begins once they are read. If that took longer than the time between two
    /// looks, the connection looks at its segments first, and some are sent if this one is
    /// still its own, however long it took: what is left is read again.
    ///
    /// Returns how many were read, or `None` when the client has gone away, or the others
    /// took this connection for gone.
    async fn deliver_batch(&mut self, number: i32) -> Result<Option<i64>, Status> {
        let segments = u64::try_from(self.definition.segments.max(1)).unwrap_or(1);
        let Some((next, epoch)) = self.held.get(&number).map(|held| (held.next, held.epoch)) else {
            return Ok(Some(0));
        };
        let began = Instant::now();
        let (store, context) = (Arc::clone(&self.store), self.context.clone());
        let following = Arc::clone(&self.following);
        let mut reading = pin!(async {
            let page = following
                .read_dcb_events_tagged(next, &[], READ_BATCH)
                .await
                .map_err(status)?;
            let read = i64::try_from(page.events.len()).unwrap_or(i64::MAX);
            let events = load(store.reads(false), &context, page.events).await?;
            Ok::<_, Status>((read, page.more, events))
        });
        let (read, more, events) = match self.holding(reading.as_mut()).await {
            Ok(outcome) => outcome?,
            Err(Unfinished::Over) => return Ok(None),
            // The others may have the segments now, if they are quicker.
            Err(Unfinished::Late) => reading.await?,
        };
        if began.elapsed().max(self.renewed.elapsed()) >= REFRESH_INTERVAL {
            if !self.rebalance().await? {
                return Ok(None);
            }
            // It may be another's now, or begin anew. Without room the client was not told yet
            // which segments it has.
            if self.held.get(&number).is_none_or(|held| held.epoch != epoch) || self.full_since.is_some() {
                return Ok(Some(read));
            }
        }
        let mut cut_short = false;
        let replies = self.replies.clone();
        let until = Instant::now() + REFRESH_INTERVAL;
        for loaded in events {
            let position = loaded.sequence;
            let event = loaded.classic(Numbering::Zero);
            let segment = stable_hash(&sequencing_key(&self.definition, &event)) % segments;
            let mine = i32::try_from(segment).is_ok_and(|segment| segment == number)
                && self.filter.matches(&Delivered {
                    token: position,
                    event: &event,
                });
            let Some(held) = self.held.get_mut(&number) else { break };
            if !mine {
                held.next = position + 1;
                continue;
            }
            if held.permits <= 0 || Instant::now() >= until {
                cut_short = true;
                break;
            }
            let replay = position <= held.replay_until;
            let event = EventWithToken {
                token: position,
                event: Some(event),
            };
            let event = Signal::Event(PersistentStreamEvent {
                event: Some(event),
                replay,
            });
            let signal = StreamSignal {
                segment: number,
                r#type: Some(event),
            };
            let size = signal.encoded_len();
            let room = match tokio::time::timeout_at(until, replies.reserve(size)).await {
                Ok(Ok(room)) => room,
                Ok(Err(_)) => return Ok(None),
                // What the client says is not heard meanwhile, so the rest is sent later.
                Err(_) => {
                    self.full(size);
                    cut_short = true;
                    break;
                }
            };
            held.permits -= 1;
            held.next = position + 1;
            held.sent = position;
            delivered(&self.node, &self.context, Delivery::Persistent, 1);
            room.send(signal);
        }
        if let Some(held) = self.held.get_mut(&number) {
            held.caught_up = !more && !cut_short;
        }
        Ok(Some(read))
    }

    /// Serves the connection until the client leaves, the stream is deleted or the node stops.
    ///
    /// However far behind its segments are, a turn reads about a batch of events, and then
    /// what the client sent, what became of the stream, and the claim on the segments have
    /// theirs. Others take the segments of a connection that does not renew its claim.
    ///
    /// The client is heard however little it reads. One that leaves no room and takes nothing for
    /// [`CLOSE_TIMEOUT`] loses its segments: they are of more use to the others, though its
    /// transport still answers for it.
    async fn serve(&mut self, mut inbound: Streaming<StreamRequest>) -> Result<End, Status> {
        let stream_id = self.definition.stream_id.clone();
        let mut events = self.store.watch_reads(&self.context, false);
        let mut stream = self.store.watch_stream(&self.context, &stream_id);
        let mut stopping = self.store.stopping();
        let mut refresh = tokio::time::interval(REFRESH_INTERVAL);
        let mut deliver = true;
        loop {
            let stop = *stopping.borrow_and_update();
            if let Some(until) = stop {
                self.leave(until);
            }
            // Each segment is read for by itself.
            events.costs(self.held.len());
            let awaited = self.closing.values().map(|closing| closing.until).max();
            let awaited = awaited.unwrap_or_else(Instant::now);
            if self.leaving && awaited <= Instant::now() {
                return Ok(End::Cut);
            }
            if deliver && self.full_since.is_none() {
                let delivered = tokio::select! {
                    biased;
                    // The time that the client has is running, and what is read is not for it.
                    _ = stopping.changed() => continue,
                    delivered = self.deliver() => delivered?,
                };
                if !delivered {
                    return Ok(End::Cut);
                }
            }
            deliver = true;
            if self.takes() {
                self.tell_rest();
            }
            let full = self.full_since.is_some();
            let more = !full && self.held.values().any(Held::wants);
            let stuck = self.full_since.unwrap_or_else(Instant::now) + CLOSE_TIMEOUT;
            tokio::select! {
                message = inbound.message() => {
                    let heard = self.take_in(message, &mut inbound).await?;
                    if heard.left {
                        return Ok(End::Left);
                    }
                    if heard.done && !self.leaving && !self.rebalance().await? {
                        return Ok(End::Cut);
                    }
                    // What gives nothing to send is not followed by a read, or a client's
                    // many confirmations would wait for as many batches.
                    deliver = heard.asked || heard.done;
                },
                // Looks for room before the time, which may be up by the first look.
                room = async { tokio::time::timeout_at(stuck, self.replies.reserve(self.lacking)).await.is_ok() }, if full => {
                    if !room && self.takes() {
                        self.tell_rest();
                        continue;
                    }
                    if !room {
                        tracing::warn!(
                            name: "streams.client.stuck",
                            stream = %self.definition.stream_id,
                            context = %self.context,
                            "a client of {{stream}} in {{context}} takes nothing any more; giving up its segments",
                        );
                        return Ok(End::Cut);
                    }
                    self.full_since = None;
                    self.lacking = 0;
                    self.tell_rest();
                }
                appended = events.changed() => {
                    if appended.is_err() {
                        return Ok(End::Cut);
                    }
                    for held in self.held.values_mut() {
                        held.caught_up = false;
                    }
                }
                _ = stream.changed() => if !self.rebalance().await? { return Ok(End::Cut) },
                _ = refresh.tick() => if !self.rebalance().await? { return Ok(End::Cut) },
                () = self.replies.closed() => return Ok(End::Left),
                _ = stopping.changed() => {}
                () = tokio::time::sleep_until(awaited), if self.leaving => {}
                // Is not ready at once, so whatever else is goes first.
                () = tokio::task::yield_now(), if more => {}
            }
        }
    }

    /// Takes in `message` and what else the client has sent by now, so that a client that
    /// confirms each event costs the database as little as one that confirms the last of many.
    ///
    /// Fails with what is wrong with a message that cannot be read. Its client is still there.
    async fn take_in(
        &mut self,
        mut message: Result<Option<StreamRequest>, Status>,
        inbound: &mut Streaming<StreamRequest>,
    ) -> Result<Heard, Status> {
        let mut heard = Heard::default();
        let mut confirmed = BTreeMap::new();
        let mut taken = 0;
        loop {
            let request = match message {
                Ok(Some(request)) => request,
                Ok(None) => {
                    heard.left = true;
                    break;
                }
                Err(error) => {
                    self.store_confirmed(confirmed).await?;
                    return Err(error);
                }
            };
            match request.request {
                Some(Inbound::Requests(requests)) => {
                    if let Some(held) = self.held.get_mut(&requests.segment) {
                        add_permits(&mut held.permits, requests.requests.into());
                    }
                    heard.asked = true;
                }
                Some(Inbound::AcknowledgeProgress(progress)) => {
                    self.confirm(progress.segment, progress.position, &mut confirmed);
                }
                Some(Inbound::Error(error)) => {
                    // In turn, because a confirmation takes the error before it off the segment.
                    heard.done |= self.store_confirmed(std::mem::take(&mut confirmed)).await?;
                    if let Some(epoch) = self.epoch(error.segment) {
                        self.renew_if_due().await;
                        let stream_id = &self.definition.stream_id;
                        self.store
                            .store()
                            .report_stream_error(&self.context, stream_id, &self.id, error.segment, epoch, &error.error)
                            .await
                            .map_err(status)?;
                    }
                }
                Some(Inbound::Open(_)) | None => {}
            }
            taken += 1;
            if taken == MESSAGES_AT_ONCE {
                break;
            }
            message = tokio::select! {
                biased;
                message = inbound.message() => message,
                () = std::future::ready(()) => break,
            };
        }
        heard.done |= self.store_confirmed(confirmed).await?;
        Ok(heard)
    }

    /// Returns the number of the delivery the client was sent the events of a segment in, if
    /// it was sent any that may still count.
    fn epoch(&self, segment: i32) -> Option<i64> {
        let closing = self.closing.get(&segment).map(|closing| closing.epoch);
        closing.or_else(|| self.held.get(&segment).map(|held| held.epoch))
    }

    /// Adds the position a client confirmed for a segment, or that it is done with it, to what
    /// is to be stored.
    fn confirm(&mut self, segment: i32, position: i64, confirmed: &mut BTreeMap<i32, Confirmed>) {
        let Some(epoch) = self.epoch(segment) else { return };
        let confirmed = confirmed.entry(segment).or_insert(Confirmed {
            epoch,
            position: None,
            done: false,
        });
        if confirmed.done {
            return;
        }
        if position != SEGMENT_DONE_MARKER {
            confirmed.position = Some(position);
        }
        if let Some(held) = self.held.get_mut(&segment) {
            held.confirmed = held.confirmed.max(position);
        }
        let done = |closing: &Closing| position == SEGMENT_DONE_MARKER || position >= closing.sent;
        confirmed.done = self.closing.get(&segment).is_some_and(done);
    }

    /// Stores what the client confirmed, once for each segment, and frees the segments that it
    /// is done with. Returns whether there are any.
    async fn store_confirmed(&mut self, confirmed: BTreeMap<i32, Confirmed>) -> Result<bool, Status> {
        let mut done = false;
        for (segment, confirmed) in confirmed {
            self.renew_if_due().await;
            let (store, stream_id) = (self.store.store(), &self.definition.stream_id);
            if let Some(position) = confirmed.position {
                store
                    .confirm_stream_position(&self.context, stream_id, &self.id, segment, confirmed.epoch, position)
                    .await
                    .map_err(status)?;
            }
            if confirmed.done {
                self.closing.remove(&segment);
                store
                    .release_stream_segment(&self.context, stream_id, &self.id, segment)
                    .await
                    .map_err(status)?;
                done = true;
            }
        }
        Ok(done)
    }

    /// Returns what a client is told whose connection ended without its doing.
    ///
    /// Only a stream that is gone ends without an error. A client takes such an end for the end
    /// of the stream, and never opens it again.
    async fn cut(&self) -> Result<(), Status> {
        let stream_id = &self.definition.stream_id;
        let stream = self.store.store().stream(&self.context, stream_id).await;
        match stream.map_err(status)? {
            Some(_) => Err(coded(
                Status::unavailable(format!(
                    "the connection to persistent stream {}/{stream_id} has ended; open it again",
                    self.context
                )),
                OTHER_ERROR_CODE,
            )),
            None => Ok(()),
        }
    }
}

/// Runs one connection from its opening request to its cleanup.
async fn run_connection(
    store: Arc<EventStore>,
    limits: Limits,
    node: String,
    caller: Caller,
    context: String,
    mut inbound: Streaming<StreamRequest>,
    replies: Replies<StreamSignal>,
) -> Result<(), Status> {
    let Ok(Some(StreamRequest {
        request: Some(Inbound::Open(open)),
    })) = inbound.message().await
    else {
        return Err(Status::invalid_argument(
            "the first request on a persistent stream must open it",
        ));
    };
    if let Some(properties) = open.initialization_properties {
        ensure(&store, &limits, &caller, &context, &open.stream_id, properties).await?;
    }
    let definition = store
        .store()
        .stream(&context, &open.stream_id)
        .await
        .map_err(status)?
        .ok_or_else(|| cancelled(format!("no persistent stream {context}/{}", open.stream_id)))?;
    check_kind(&definition)?;
    let filter = Expression::stored(&definition.filter, DELIVERED_EVENT).map_err(cancelled)?;

    let id = Uuid::new_v4().to_string();
    if let Err(error) = store
        .store()
        .connect_to_stream(&context, &open.stream_id, &id, &open.client_id, None)
        .await
    {
        // It may be stored all the same, if only the answer was lost, and would have a share of
        // the segments then.
        if !error.is_refusal() {
            store.leave_stream(&context, &open.stream_id, &id).await;
        }
        return Err(stream_status(&context, &open.stream_id, error));
    }
    let _open = Open::stream_connection(&node, &context);
    let mut connection = Connection {
        store: Arc::clone(&store),
        node,
        following: Arc::new(store.reads(false).following(&context)),
        context,
        id,
        definition,
        filter,
        held: BTreeMap::new(),
        closing: BTreeMap::new(),
        read: -1,
        renewed: Instant::now(),
        untold: VecDeque::new(),
        full_since: None,
        taken: 0,
        lacking: 0,
        leaving: false,
        replies,
    };

    let served = match connection.rebalance().await {
        Ok(true) => connection.serve(inbound).await,
        Ok(false) => Ok(End::Cut),
        Err(error) => Err(error),
    };
    // Before the client is told, who may take long to read it: the segments are free by now,
    // unless the database is away.
    let stream_id = &connection.definition.stream_id;
    store.leave_stream(&connection.context, stream_id, &connection.id).await;
    let served = match served {
        Ok(End::Cut) => connection.cut().await,
        served => served.map(|_| ()),
    };
    for segment in connection.held.keys() {
        let closed = StreamSignal {
            segment: *segment,
            r#type: Some(Signal::Closed(true)),
        };
        let _ignored = connection.replies.send(Ok(closed)).await;
    }
    served
}

#[tonic::async_trait]
impl PersistentStreamService for Streams {
    type DeleteStreamStream = ReplyStream<()>;
    type ListStreamsStream = ReplyStream<StreamStatus>;
    type OpenStreamStream = ReplyStream<StreamSignal>;
    type ResetStreamStream = ReplyStream<()>;
    type UpdateStreamStream = ReplyStream<()>;

    async fn create_stream(
        &self,
        request: Request<CreateStreamRequest>,
    ) -> Result<Response<CreateStreamResponse>, Status> {
        let context = context_of(&request);
        let request = request.into_inner();
        let properties = request.initialization_properties.unwrap_or_default();
        let (definition, initial_position) = described(&request.stream_id, properties)?;
        let created = create(&self.store, &self.limits, &context, &definition, initial_position).await?;
        let result = if created {
            CreateResult::Created
        } else {
            CreateResult::AlreadyExists
        };
        Ok(Response::new(CreateStreamResponse { result: result.into() }))
    }

    /// Opens a connection to a stream, creating the stream first if properties are given.
    async fn open_stream(
        &self,
        request: Request<Streaming<StreamRequest>>,
    ) -> Result<Response<Self::OpenStreamStream>, Status> {
        let caller = Caller::of(&request)?;
        let context = context_of(&request);
        let (replies, stream) = reply_queue();
        let store = Arc::clone(&self.store);
        let (node, limits) = (self.node.clone(), self.limits);
        tokio::spawn(async move {
            if let Err(error) = run_connection(
                store,
                limits,
                node,
                caller,
                context,
                request.into_inner(),
                replies.clone(),
            )
            .await
            {
                let _ignored = replies.send(Err(error)).await;
            }
        });
        Ok(Response::new(stream))
    }

    async fn delete_stream(
        &self,
        request: Request<DeleteStreamRequest>,
    ) -> Result<Response<Self::DeleteStreamStream>, Status> {
        let context = context_of(&request);
        check_own(&self.store, &context, &request.get_ref().stream_id).await?;
        self.store
            .store()
            .delete_stream(&context, &request.get_ref().stream_id)
            .await
            .map_err(status)?;
        Ok(Response::new(reply_all(Vec::new())))
    }

    /// Changes the name of a stream and, if a positive number is given, its segment count.
    async fn update_stream(
        &self,
        request: Request<UpdateStreamRequest>,
    ) -> Result<Response<Self::UpdateStreamStream>, Status> {
        let context = context_of(&request);
        let request = request.into_inner();
        let segments = (request.segments > 0).then_some(request.segments);
        check_segments(request.segments, &self.limits)?;
        check_own(&self.store, &context, &request.stream_id).await?;
        let name = (!request.stream_name.is_empty()).then_some(request.stream_name.as_str());
        self.store
            .store()
            .update_stream(&context, &request.stream_id, segments, name)
            .await
            .map_err(|error| stream_status(&context, &request.stream_id, error))?;
        Ok(Response::new(reply_all(Vec::new())))
    }

    async fn list_streams(
        &self,
        request: Request<ListStreamsRequest>,
    ) -> Result<Response<Self::ListStreamsStream>, Status> {
        let context = context_of(&request);
        let streams = self.store.store().streams(&context).await.map_err(status)?;
        let statuses = streams
            .into_iter()
            .map(|(definition, segments)| StreamStatus {
                stream_id: definition.stream_id,
                stream_name: definition.name,
                sequencing_policy: Some(SequencingPolicy {
                    policy_name: definition.policy,
                    parameter: definition.policy_parameters,
                }),
                filter: definition.filter,
                segments: segments
                    .into_iter()
                    .map(|segment| SegmentPosition {
                        segment: segment.segment,
                        position: segment.position,
                        client_id: segment.client_id,
                        error: segment.error,
                    })
                    .collect(),
            })
            .collect();
        Ok(Response::new(reply_all(statuses)))
    }

    /// Moves a stream to the head, the tail, a time, or a position, and reassigns its segments.
    ///
    /// Connected clients see their segments closed and reopened at the new position; events
    /// they had already confirmed arrive again marked as replays.
    async fn reset_stream(
        &self,
        request: Request<ResetStreamRequest>,
    ) -> Result<Response<Self::ResetStreamStream>, Status> {
        let context = context_of(&request);
        let request = request.into_inner();
        check_own(&self.store, &context, &request.stream_id).await?;
        let store = self.store.store();
        let start = match request.options.and_then(|options| options.r#type) {
            Some(ResetTo::Head(())) => store.next_position(&context).await.map_err(status)?,
            Some(ResetTo::Datetime(instant)) => store.dcb_sequence_at(&context, instant).await.map_err(status)?,
            Some(ResetTo::Position(position)) => position.max(0),
            Some(ResetTo::Tail(())) | None => 0,
        };
        store
            .reset_stream(&context, &request.stream_id, start - 1)
            .await
            .map_err(|error| stream_status(&context, &request.stream_id, error))?;
        Ok(Response::new(reply_all(Vec::new())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A segment is reset while its client is at work, and given to another connection later.
    #[test]
    fn a_client_is_waited_for_as_long_as_the_database_waits() {
        let reset = Instant::now();
        let held = Held {
            next: 6,
            permits: 0,
            replay_until: -1,
            caught_up: true,
            epoch: 0,
            claimed: -1,
            sent: 5,
            confirmed: 2,
        };
        let mut closing = Closing::since(reset, &held, false);
        assert_eq!(closing.until, reset + CLOSE_TIMEOUT);
        let taken = reset + Duration::from_secs(25);
        closing.give_up(taken, taken);
        assert_eq!(closing.until, taken + CLOSE_TIMEOUT);
        let later = taken + Duration::from_secs(2);
        closing.give_up(later, later);
        assert_eq!(closing.until, taken + CLOSE_TIMEOUT, "it counts from the first time on");
    }

    /// The database was not asked to wait for that client, and gave the segment away at once.
    #[test]
    fn a_client_whose_time_is_up_is_not_waited_for_again() {
        let reset = Instant::now();
        let mut closing = Closing {
            epoch: 0,
            sent: 5,
            until: reset + CLOSE_TIMEOUT,
            given_up: false,
        };
        let look = reset + CLOSE_TIMEOUT + Duration::from_millis(500);
        closing.give_up(look, look);
        assert!(!closing.is_awaited(look));
    }
}
