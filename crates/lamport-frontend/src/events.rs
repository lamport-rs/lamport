//! The aggregate-based event store service, served from the tagged store.
//!
//! See [`crate::aggregate`] for how aggregate events and snapshots map to tagged events and
//! keyed snapshots.

use std::collections::HashMap;
use std::sync::Arc;

use crate::proto::compat::{NOT_SUPPORTED_IN_DCB, OTHER_ERROR_CODE, QUERY_REFUSED_PREFIX};
use crate::proto::grpc::event::event_store_client::EventStoreClient;
use crate::proto::grpc::event::event_store_server::EventStore;
use crate::proto::grpc::event::query_events_response::Data;
use crate::proto::grpc::event::query_value::Data as Value;
use crate::proto::grpc::event::{
    ColumnsResponse, Confirmation, ConfirmationWithConsistencyMarker, ConsistencyMarker, Event, EventWithToken,
    GetAggregateEventsRequest, GetAggregateSnapshotsRequest, GetEventsRequest, GetFirstTokenRequest,
    GetLastTokenRequest, GetTokenAtRequest, QueryEventsRequest, QueryEventsResponse, QueryValue,
    ReadHighestSequenceNrRequest, ReadHighestSequenceNrResponse, RowResponse, TrackingToken,
};
use lamport_eventstore::EventStore as Store;
use lamport_persistence::{Stored, Tag};
use prost::Message as _;
use tokio::sync::mpsc;
use tonic::{Extensions, Request, Response, Status, Streaming};

use crate::access::{Caller, READ};
use crate::aggregate::{self, Numbering};
use crate::expression::{self, Query, Record};
use crate::limits::{AppendSize, Limits};
use crate::metrics::{Delivery, Open, Operation, delivered};
use crate::record::{shown_metadata, stored_event, stored_snapshot, value_text};
use crate::route::Routing;
use crate::time::iso_instant;
use crate::{
    READ_BATCH, REPLY_BUFFER, ReplyStream, SNAPSHOT_BATCH, add_permits, after_first_reply, coded, context_of,
    reply_channel, reply_pages, status,
};
use lamport_eventstore::record;

/// Serves the aggregate-based event store.
#[derive(Debug)]
pub(crate) struct Events {
    store: Arc<Store>,
    routing: Arc<Routing>,
    /// Name of this node, which labels the metrics it records.
    node: String,
    limits: Limits,
}

impl Events {
    pub(crate) fn new(store: Arc<Store>, routing: Arc<Routing>, node: String, limits: Limits) -> Self {
        Self {
            store,
            routing,
            node,
            limits,
        }
    }
}

/// A stored event, decoded, with its tags in the order they were attached.
#[derive(Debug, Clone)]
pub(crate) struct Loaded {
    /// Sequence of the event.
    pub(crate) sequence: i64,
    /// The event as stored.
    pub(crate) event: record::Event,
    /// The tags of the event.
    pub(crate) tags: Vec<Tag>,
}

impl Loaded {
    /// Returns the event as the aggregate API replies with it.
    pub(crate) fn classic(self, numbering: Numbering) -> Event {
        aggregate::classic(self.sequence, self.event, &self.tags, numbering)
    }
}

/// Decodes a batch of stored events and fetches their tags.
///
/// The tags are read where the batch was: from `reads`.
pub(crate) async fn load(
    reads: &lamport_persistence::Store,
    context: &str,
    batch: Vec<Stored>,
) -> Result<Vec<Loaded>, Status> {
    if batch.is_empty() {
        return Ok(Vec::new());
    }
    // Read with the events, as the readers of this module read them, the tags cost nothing
    // more; otherwise they are read now.
    let mut tags: HashMap<i64, Vec<Tag>> = HashMap::new();
    if batch.iter().any(|stored| stored.tags.is_none()) {
        let sequences: Vec<i64> = batch.iter().map(|stored| stored.position).collect();
        for (sequence, tag) in reads.dcb_tags_of(context, &sequences).await.map_err(status)? {
            tags.entry(sequence).or_default().push(tag);
        }
    }
    batch
        .into_iter()
        .map(|stored| {
            Ok(Loaded {
                sequence: stored.position,
                event: stored_event(&stored.body)?,
                tags: stored
                    .tags
                    .unwrap_or_else(|| tags.remove(&stored.position).unwrap_or_default()),
            })
        })
        .collect()
}

fn text(value: impl Into<String>) -> QueryValue {
    QueryValue {
        data: Some(Value::TextValue(value.into())),
    }
}

fn number(value: i64) -> QueryValue {
    QueryValue {
        data: Some(Value::NumberValue(value)),
    }
}

/// Renders the entries of a map column as `{key=value, ..}`, ordered by key.
pub(crate) fn map_text<'a>(entries: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let mut entries: Vec<(&str, &str)> = entries.collect();
    entries.sort_unstable();
    let rendered: Vec<String> = entries.iter().map(|(key, value)| format!("{key}={value}")).collect();
    format!("{{{}}}", rendered.join(", "))
}

/// Renders the metadata of a record as a map column, values of every type as text.
pub(crate) fn metadata_text(text: &HashMap<String, String>, typed: &HashMap<String, record::Value>) -> String {
    let shown = shown_metadata(text.clone(), typed);
    map_text(shown.iter().map(|(key, value)| (key.as_str(), value.as_str())))
}

/// Renders tags as a map column.
pub(crate) fn tags_text(tags: &[Tag]) -> String {
    let readable: Vec<(String, String)> = tags
        .iter()
        .map(|tag| {
            (
                String::from_utf8_lossy(&tag.key).into_owned(),
                String::from_utf8_lossy(&tag.value).into_owned(),
            )
        })
        .collect();
    map_text(readable.iter().map(|(key, value)| (key.as_str(), value.as_str())))
}

/// Returns the metadata entry `key` of a record as a query sees it: as text, whatever its type.
fn metadata_entry(
    text: &HashMap<String, String>,
    typed: &HashMap<String, record::Value>,
    key: &str,
) -> expression::Value {
    text.get(key)
        .cloned()
        .or_else(|| typed.get(key).map(value_text))
        .map_or(expression::Value::Missing, expression::Value::Text)
}

impl Record for Loaded {
    #[allow(clippy::cast_precision_loss, reason = "sequences and timestamps stay far below 2^53")]
    fn field(&self, column: &str) -> expression::Value {
        match column {
            "token" => expression::Value::Number(self.sequence as f64),
            "eventIdentifier" => expression::Value::Text(self.event.identifier.clone()),
            "type" => expression::Value::Text(self.event.name.clone()),
            "version" => expression::Value::Text(self.event.version.clone()),
            "data" => expression::Value::Text(String::from_utf8_lossy(&self.event.payload).into_owned()),
            "timestamp" => expression::Value::Number(self.event.timestamp as f64),
            _ => expression::Value::Missing,
        }
    }

    fn entry(&self, column: &str, key: &str) -> expression::Value {
        if column == "tags" {
            // A key attached more than once has the value attached last.
            return self
                .tags
                .iter()
                .rfind(|tag| tag.key == key.as_bytes())
                .map_or(expression::Value::Missing, |tag| {
                    expression::Value::Text(String::from_utf8_lossy(&tag.value).into_owned())
                });
        }
        metadata_entry(&self.event.metadata, &self.event.typed_metadata, key)
    }
}

impl Loaded {
    /// Builds the query result row of the event.
    fn row(&self) -> RowResponse {
        let event = &self.event;
        let values = HashMap::from([
            ("token".to_owned(), number(self.sequence)),
            ("eventIdentifier".to_owned(), text(event.identifier.as_str())),
            ("type".to_owned(), text(event.name.as_str())),
            ("version".to_owned(), text(event.version.as_str())),
            ("data".to_owned(), text(String::from_utf8_lossy(&event.payload))),
            ("timestamp".to_owned(), text(iso_instant(event.timestamp))),
            (
                "metaData".to_owned(),
                text(metadata_text(&event.metadata, &event.typed_metadata)),
            ),
            ("tags".to_owned(), text(tags_text(&self.tags))),
        ]);
        RowResponse {
            id_values: vec![number(self.sequence)],
            sort_values: vec![number(self.sequence)],
            values,
        }
    }
}

/// A stored snapshot with its key, as an ad-hoc query sees it.
struct SnapshotRow {
    key: String,
    sequence: i64,
    snapshot: record::Snapshot,
}

impl Record for SnapshotRow {
    #[allow(clippy::cast_precision_loss, reason = "sequences and timestamps stay far below 2^53")]
    fn field(&self, column: &str) -> expression::Value {
        match column {
            "key" => expression::Value::Text(self.key.clone()),
            "sequence" => expression::Value::Number(self.sequence as f64),
            "type" => expression::Value::Text(self.snapshot.name.clone()),
            "version" => expression::Value::Text(self.snapshot.version.clone()),
            "timestamp" => expression::Value::Number(self.snapshot.timestamp as f64),
            "data" => expression::Value::Text(String::from_utf8_lossy(&self.snapshot.payload).into_owned()),
            _ => expression::Value::Missing,
        }
    }

    fn entry(&self, _column: &str, key: &str) -> expression::Value {
        metadata_entry(&self.snapshot.metadata, &self.snapshot.typed_metadata, key)
    }
}

impl SnapshotRow {
    fn row(&self) -> RowResponse {
        let snapshot = &self.snapshot;
        let values = HashMap::from([
            ("key".to_owned(), text(self.key.as_str())),
            ("sequence".to_owned(), number(self.sequence)),
            ("type".to_owned(), text(snapshot.name.as_str())),
            ("version".to_owned(), text(snapshot.version.as_str())),
            ("timestamp".to_owned(), text(iso_instant(snapshot.timestamp))),
            ("data".to_owned(), text(String::from_utf8_lossy(&snapshot.payload))),
            (
                "metaData".to_owned(),
                text(metadata_text(&snapshot.metadata, &snapshot.typed_metadata)),
            ),
        ]);
        let id = vec![text(self.key.as_str()), number(self.sequence)];
        RowResponse {
            id_values: id.clone(),
            sort_values: id,
            values,
        }
    }
}

/// Permits a client has granted to a query stream, and the requests that grant more.
struct Flow {
    inbound: Streaming<QueryEventsRequest>,
    permits: i64,
}

impl Flow {
    /// Takes one permit, waiting for the client to grant more if none is left.
    ///
    /// Returns `false` when the client has gone away.
    async fn take(&mut self) -> bool {
        while self.permits <= 0 {
            match self.inbound.message().await {
                Ok(Some(more)) => add_permits(&mut self.permits, more.number_of_permits),
                Ok(None) | Err(_) => return false,
            }
        }
        self.permits -= 1;
        true
    }
}

/// The rows of a running query: what passes its filter, shaped by its stages.
struct Rows {
    query: Query,
    columns: Vec<String>,
    flow: Flow,
    replies: mpsc::Sender<Result<QueryEventsResponse, Status>>,
    /// Rows that passed the filter so far.
    matched: u64,
    /// Sort values of the first row that passed the filter, which a count is sorted by.
    first_sort: Vec<QueryValue>,
}

impl Rows {
    async fn send(&self, data: Data) -> bool {
        self.replies
            .send(Ok(QueryEventsResponse { data: Some(data) }))
            .await
            .is_ok()
    }

    /// Returns whether the query has produced all the rows its limit allows.
    fn complete(&self) -> bool {
        self.query.limit().is_some_and(|limit| self.matched >= limit)
    }

    /// Considers a record for the result. Returns `false` when the client has gone away.
    async fn offer(&mut self, record: &(dyn Record + Sync), row: impl FnOnce() -> RowResponse) -> bool {
        if self.complete() || !self.query.filter.matches(record) {
            return true;
        }
        self.matched += 1;
        let mut row = row();
        if self.matched == 1 {
            self.first_sort.clone_from(&row.sort_values);
        }
        if self.query.counts() {
            return true;
        }
        row.values.retain(|column, _| self.columns.contains(column));
        self.flow.take().await && self.send(Data::Row(row)).await
    }

    /// Sends the number of matched rows, for a counting query. The row replaces the previous one.
    async fn send_count(&mut self) -> bool {
        if !self.query.counts() {
            return true;
        }
        let count = number(i64::try_from(self.matched).unwrap_or(i64::MAX));
        let row = RowResponse {
            id_values: vec![text("count")],
            sort_values: self.first_sort.clone(),
            values: HashMap::from([("count".to_owned(), count)]),
        };
        self.flow.take().await && self.send(Data::Row(row)).await
    }
}

/// Offers every stored snapshot of the context to a query, then ends it.
async fn query_snapshots(store: &Store, context: &str, rows: &mut Rows) -> Result<(), Status> {
    let mut after: Option<(Vec<u8>, i64)> = None;
    while !rows.complete() {
        let cursor = after.as_ref().map(|(key, sequence)| (key.as_slice(), *sequence));
        let batch = store
            .store()
            .all_dcb_snapshots(context, cursor, READ_BATCH)
            .await
            .map_err(status)?;
        let Some((key, last)) = batch.last() else { break };
        after = Some((key.clone(), last.position));
        for (key, stored) in &batch {
            let row = SnapshotRow {
                key: String::from_utf8_lossy(key).into_owned(),
                sequence: stored.position,
                snapshot: stored_snapshot(&stored.body)?,
            };
            if !rows.offer(&row, || row.row()).await {
                return Ok(());
            }
        }
    }
    let _client_gone =
        !rows.send_count().await || !rows.send(Data::FilesCompleted(Confirmation { success: true })).await;
    Ok(())
}

/// Bytes of matches a query with a limit keeps in memory: what a page of a read holds at most.
const KEPT_BYTES: usize = 4 << 20;

/// What a query with a limit has found so far: the matches themselves while they are no more than
/// a page of a read holds, and otherwise only where the last one is.
#[derive(Debug)]
struct Matches {
    /// How many are wanted.
    limit: u64,
    count: u64,
    /// Sequence of the last match.
    last: Option<i64>,
    /// The matches, oldest first, or `None` once they were too many or too large to keep.
    kept: Option<Vec<Loaded>>,
    /// Size of the events in `kept`.
    bytes: usize,
}

impl Matches {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            count: 0,
            last: None,
            kept: Some(Vec::new()),
            bytes: 0,
        }
    }

    fn is_complete(&self) -> bool {
        self.count >= self.limit
    }

    fn add(&mut self, loaded: Loaded) {
        self.count += 1;
        self.last = Some(loaded.sequence);
        self.bytes += loaded.event.encoded_len();
        if self.count > READ_BATCH.unsigned_abs() || self.bytes > KEPT_BYTES {
            self.kept = None;
        }
        if let Some(kept) = &mut self.kept {
            kept.push(loaded);
        }
    }
}

/// Runs a query with a limit: the first rows that pass the filter, oldest first, are the
/// result, and are sent newest first. Such a query ends there, live or not.
///
/// A result of more than a page is read twice, first to find where it ends, so that it is never
/// all in memory. Tags that change in between count as they are when an event is sent, as in a
/// query without a limit; the oldest rows can then be missing.
async fn query_first(
    reads: &lamport_persistence::Store,
    context: &str,
    rows: &mut Rows,
    limit: u64,
) -> Result<(), Status> {
    let mut matches = Matches::new(limit);
    let mut from = 0;
    while !matches.is_complete() {
        let page = reads
            .read_dcb_events_tagged(context, from, i64::MAX, &[], READ_BATCH)
            .await
            .map_err(status)?;
        let Some(last) = page.events.last() else { break };
        from = last.position + 1;
        for loaded in load(reads, context, page.events).await? {
            if !matches.is_complete() && rows.query.filter.matches(&loaded) {
                matches.add(loaded);
            }
        }
        if !page.more {
            break;
        }
    }
    if let Some(kept) = matches.kept {
        for loaded in kept.iter().rev() {
            if !rows.offer(loaded, || loaded.row()).await {
                return Ok(());
            }
        }
    } else {
        // Read again from the last match backward, a page at a time.
        let mut before = matches.last.map_or(0, |last| last + 1);
        while !rows.complete() {
            let batch = reads
                .read_dcb_events_backward(context, before, &[], READ_BATCH, true)
                .await
                .map_err(status)?
                .events;
            let Some(oldest) = batch.last() else { break };
            before = oldest.position;
            for loaded in load(reads, context, batch).await? {
                if !rows.offer(&loaded, || loaded.row()).await {
                    return Ok(());
                }
            }
        }
    }
    let _client_gone = !rows.send_count().await;
    Ok(())
}

/// Returns whether `batch` has as many snapshots as were asked for, so that there may be more.
pub(crate) fn is_full(batch: &[Stored], limit: i64) -> bool {
    i64::try_from(batch.len()).unwrap_or(i64::MAX) >= limit
}

/// Runs an ad-hoc query that has been parsed: the stored rows newest first, then, for a
/// live query over events, new rows as they are appended. A query over snapshots ends
/// with the stored rows.
async fn run_query(
    store: Arc<Store>,
    context: String,
    first: QueryEventsRequest,
    mut rows: Rows,
) -> Result<(), Status> {
    let columns = rows.columns.clone();
    if !rows.send(Data::Columns(ColumnsResponse { column: columns })).await {
        return Ok(());
    }
    if first.query_snapshots {
        return query_snapshots(&store, &context, &mut rows).await;
    }
    // The events are read from the replica, if there is one, unless the client insists on
    // the leader's.
    let from_leader = first.force_read_from_leader;
    let reads = store.reads(from_leader);
    if let Some(limit) = rows.query.limit() {
        return query_first(reads, &context, &mut rows, limit).await;
    }

    // Only a live query goes on to hear of changes, and it listens from before its first read.
    let changes = first.live_events.then(|| store.watch_reads(&context, from_leader));
    let head = reads.next_position(&context).await.map_err(status)?;
    let mut before = head;
    loop {
        let batch = reads
            .read_dcb_events_backward(&context, before, &[], READ_BATCH, true)
            .await
            .map_err(status)?
            .events;
        let Some(oldest) = batch.last() else { break };
        before = oldest.position;
        for loaded in load(reads, &context, batch).await? {
            if !rows.offer(&loaded, || loaded.row()).await {
                return Ok(());
            }
        }
    }
    if !rows.send_count().await {
        return Ok(());
    }
    let Some(mut changes) = changes else {
        // Only a query that ends says that it has sent everything there is.
        let _client_gone = !rows.send(Data::FilesCompleted(Confirmation { success: true })).await;
        return Ok(());
    };

    let following = reads.following(&context);
    let mut position = head;
    loop {
        let batch = following
            .read_dcb_events_tagged(position, &[], READ_BATCH)
            .await
            .map_err(status)?
            .events;
        let quiet = batch.is_empty();
        let matched_before = rows.matched;
        for loaded in load(reads, &context, batch).await? {
            position = loaded.sequence + 1;
            if !rows.offer(&loaded, || loaded.row()).await {
                return Ok(());
            }
        }
        if rows.matched != matched_before && !rows.send_count().await {
            return Ok(());
        }
        if quiet {
            tokio::select! {
                wake = changes.changed() => if wake.is_err() { return Ok(()) },
                message = rows.flow.inbound.message() => match message {
                    Ok(Some(more)) => add_permits(&mut rows.flow.permits, more.number_of_permits),
                    Ok(None) | Err(_) => return Ok(()),
                },
                () = rows.replies.closed() => return Ok(()),
            }
        }
    }
}

/// Streams events from a token onward, as far as the client's permits allow, forever.
///
/// A token below zero starts at the first event.
async fn run_event_stream(
    store: Arc<Store>,
    node: String,
    context: String,
    mut inbound: Streaming<GetEventsRequest>,
    replies: mpsc::Sender<Result<EventWithToken, Status>>,
) -> Result<(), Status> {
    let Ok(Some(first)) = inbound.message().await else {
        return Ok(());
    };
    let _open = Open::tracking_stream(&node, &context);
    let mut position = first.tracking_token.max(0);
    let mut permits = first.number_of_permits.max(0);
    // The events are read from the replica, if there is one, unless the client insists on
    // the leader's.
    let from_leader = first.force_read_from_leader;
    let reads = store.reads(from_leader);
    let mut changes = store.watch_reads(&context, from_leader);
    let following = reads.following(&context);
    loop {
        if permits > 0 {
            let batch = following
                .read_dcb_events_tagged(position, &[], permits.min(READ_BATCH))
                .await
                .map_err(status)?
                .events;
            if !batch.is_empty() {
                for loaded in load(reads, &context, batch).await? {
                    let token = loaded.sequence;
                    let reply = EventWithToken {
                        token,
                        event: Some(loaded.classic(Numbering::Sequence)),
                    };
                    if replies.send(Ok(reply)).await.is_err() {
                        return Ok(());
                    }
                    position = token + 1;
                    permits -= 1;
                    delivered(&node, &context, Delivery::Tracking, 1);
                }
                continue;
            }
        }
        tokio::select! {
            wake = changes.changed() => if wake.is_err() { return Ok(()) },
            message = inbound.message() => match message {
                Ok(Some(more)) => add_permits(&mut permits, more.number_of_permits),
                Ok(None) | Err(_) => return Ok(()),
            },
            () = replies.closed() => return Ok(()),
        }
    }
}

#[tonic::async_trait]
impl EventStore for Events {
    type ListAggregateEventsStream = ReplyStream<Event>;
    type ListAggregateSnapshotsStream = ReplyStream<Event>;
    type ListEventsStream = ReplyStream<EventWithToken>;
    type QueryEventsStream = ReplyStream<QueryEventsResponse>;

    /// Appends the events of the call as one transaction of tagged events.
    ///
    /// The append is conditional on the aggregates it names; see [`aggregate::condition`].
    /// The reply carries the head after the append, or no marker if the call had no events.
    ///
    /// The leader of the context writes the append; on another node the call is sent on to it.
    async fn append_event(
        &self,
        request: Request<Streaming<Event>>,
    ) -> Result<Response<ConfirmationWithConsistencyMarker>, Status> {
        let context = context_of(&request);
        let operation = Operation::start(&crate::metrics::APPEND, self.routing.leaders(), &context);
        let (metadata, extensions, mut inbound) = request.into_parts();
        let mut events = Vec::new();
        let mut size = AppendSize::new(self.limits);
        while let Some(event) = inbound.message().await? {
            if let Err(refusal) = size.add(1, event.encoded_len()) {
                operation.failed(&refusal);
                return Err(refusal);
            }
            events.push(event);
        }
        if crate::cancel::failed(&extensions) {
            return Err(Status::cancelled("the client cancelled the append"));
        }
        let count = events.len();
        if count == 0 {
            operation.done(0);
            return Ok(Response::new(ConfirmationWithConsistencyMarker {
                success: true,
                consistency_marker: None,
            }));
        }
        let (store, events, context) = (&self.store, &events, context.as_str());
        let local = |epoch, receipt: Option<String>| async move {
            let tagged = events.iter().map(aggregate::tagged).collect();
            let appended = store
                .append_dcb_events(
                    context,
                    epoch,
                    receipt.as_deref(),
                    None,
                    aggregate::condition(events),
                    tagged,
                )
                .await?;
            Ok(ConfirmationWithConsistencyMarker {
                success: true,
                consistency_marker: Some(ConsistencyMarker { token: appended.head }),
            })
        };
        let remote = |leader, metadata| async move {
            let call = Request::from_parts(metadata, Extensions::default(), tokio_stream::iter(events.clone()));
            let reply = EventStoreClient::new(leader).append_event(call).await?;
            Ok(reply.into_inner())
        };
        let (appended, written) = self.routing.write(context, &metadata, local, remote).await;
        operation.settle(&appended, written, count);
        Ok(Response::new(appended?))
    }

    /// Stores the snapshot under the aggregate's snapshot key, at the sequence it names.
    ///
    /// The leader of the context stores it; on another node the call is sent on to it.
    async fn append_snapshot(&self, request: Request<Event>) -> Result<Response<Confirmation>, Status> {
        let context = context_of(&request);
        let operation = Operation::start(&crate::metrics::SNAPSHOT_APPEND, self.routing.leaders(), &context);
        let (metadata, _, snapshot) = request.into_parts();
        let (store, snapshot, context) = (&self.store, &snapshot, context.as_str());
        let local = |epoch, _| async move {
            store
                .store()
                .add_dcb_snapshot(
                    context,
                    Some(epoch),
                    &aggregate::snapshot_key(&snapshot.aggregate_identifier),
                    snapshot.aggregate_sequence_number,
                    false,
                    &aggregate::keyed_snapshot(snapshot).encode_to_vec(),
                )
                .await?;
            Ok(Confirmation { success: true })
        };
        let remote = |leader, metadata| async move {
            let call = Request::from_parts(metadata, Extensions::default(), snapshot.clone());
            let reply = EventStoreClient::new(leader).append_snapshot(call).await?;
            Ok(reply.into_inner())
        };
        let (stored, written) = self.routing.write(context, &metadata, local, remote).await;
        operation.settle(&stored, written, 1);
        Ok(Response::new(stored?))
    }

    /// Replies with the events tagged with the aggregate, in sequence order.
    ///
    /// The initial sequence is the first sequence read. The maximum sequence, if given, is
    /// the first one not read; otherwise the read ends at the head. Snapshots are not
    /// mixed in, whatever the request allows.
    async fn list_aggregate_events(
        &self,
        request: Request<GetAggregateEventsRequest>,
    ) -> Result<Response<Self::ListAggregateEventsStream>, Status> {
        let context = context_of(&request);
        let operation = Operation::start(&crate::metrics::READ_AGGREGATE, self.routing.leaders(), &context);
        let request = request.into_inner();
        let criteria = [aggregate::of(&request.aggregate_id)];
        let store = Arc::clone(&self.store);
        // Up to the head, the first batch comes with the head, in one query.
        let up_to = (request.max_sequence > 0).then_some(request.max_sequence);
        let read = move |(from, to): (i64, Option<i64>)| {
            let (store, context, criteria) = (Arc::clone(&store), context.clone(), criteria.clone());
            async move {
                let store = store.store();
                let (to, page) = match to {
                    Some(to) => store
                        .read_dcb_events_tagged(&context, from, to, &criteria, READ_BATCH)
                        .await
                        .map(|page| (to, page)),
                    None => {
                        store
                            .read_dcb_head_and_events(&context, from, &criteria, READ_BATCH, true)
                            .await
                    }
                }
                .map_err(status)?;
                let next = page
                    .events
                    .last()
                    .filter(|_| page.more)
                    .map(|last| (last.position + 1, Some(to)));
                let events = load(store, &context, page.events).await?;
                let events = events
                    .into_iter()
                    .map(|loaded| loaded.classic(Numbering::Sequence))
                    .collect();
                Ok((events, next))
            }
        };
        let start = (request.initial_sequence, up_to);
        Ok(Response::new(reply_pages(Some(operation), start, read).await?))
    }

    /// Replies with the aggregate's snapshots in the requested range, newest first, as many
    /// as the request asks for. The range excludes its upper bound.
    async fn list_aggregate_snapshots(
        &self,
        request: Request<GetAggregateSnapshotsRequest>,
    ) -> Result<Response<Self::ListAggregateSnapshotsStream>, Status> {
        let context = context_of(&request);
        let operation = Operation::start(&crate::metrics::SNAPSHOT_READ, self.routing.leaders(), &context);
        let request = request.into_inner();
        let key = aggregate::snapshot_key(&request.aggregate_id);
        let store = Arc::clone(&self.store);
        let read = move |(before, wanted): (i64, i64)| {
            let (store, context, key) = (Arc::clone(&store), context.clone(), key.clone());
            let id = request.aggregate_id.clone();
            async move {
                let batch = wanted.min(SNAPSHOT_BATCH);
                let stored = store
                    .store()
                    .dcb_snapshots(&context, &key, request.initial_sequence, before, batch)
                    .await
                    .map_err(status)?;
                let next = stored
                    .last()
                    .filter(|_| wanted > batch && is_full(&stored, batch))
                    .map(|last| (last.position, wanted - batch));
                let snapshots = stored
                    .iter()
                    .map(|stored| {
                        let snapshot = stored_snapshot(&stored.body)?;
                        Ok(aggregate::classic_snapshot(&id, stored.position, snapshot))
                    })
                    .collect::<Result<_, Status>>()?;
                Ok((snapshots, next))
            }
        };
        // A request that asks for no snapshot, or for fewer, gets none.
        let start = (request.max_sequence, i64::from(request.max_results).max(0));
        Ok(Response::new(reply_pages(Some(operation), start, read).await?))
    }

    /// Streams events to the client. The call replies with nothing until there is a first
    /// event to send.
    async fn list_events(
        &self,
        request: Request<Streaming<GetEventsRequest>>,
    ) -> Result<Response<Self::ListEventsStream>, Status> {
        let context = context_of(&request);
        let (replies, receiver) = mpsc::channel(REPLY_BUFFER);
        let store = Arc::clone(&self.store);
        let node = self.node.clone();
        tokio::spawn(async move {
            if let Err(error) = run_event_stream(store, node, context, request.into_inner(), replies.clone()).await {
                let _ignored = replies.send(Err(error)).await;
            }
        });
        Ok(Response::new(after_first_reply(receiver).await?))
    }

    /// Refuses: an aggregate has no sequence numbers of its own in a tagged store.
    async fn read_highest_sequence_nr(
        &self,
        _request: Request<ReadHighestSequenceNrRequest>,
    ) -> Result<Response<ReadHighestSequenceNrResponse>, Status> {
        Err(coded(Status::cancelled(NOT_SUPPORTED_IN_DCB), OTHER_ERROR_CODE))
    }

    /// Runs an ad-hoc query, in the context it names or else the call's. A query that cannot
    /// be parsed is refused before any reply.
    async fn query_events(
        &self,
        request: Request<Streaming<QueryEventsRequest>>,
    ) -> Result<Response<Self::QueryEventsStream>, Status> {
        let caller = Caller::of(&request)?;
        let context = context_of(&request);
        let mut inbound = request.into_inner();
        let (replies, stream) = reply_channel();
        let Ok(Some(first)) = inbound.message().await else {
            return Ok(Response::new(stream));
        };
        let context = if first.context_name.is_empty() {
            context
        } else {
            first.context_name.clone()
        };
        caller.authorize(&context, READ)?;
        let schema = if first.query_snapshots {
            expression::SNAPSHOTS
        } else {
            expression::EVENTS
        };
        let query = Query::parse(&first.query, schema, &self.limits).map_err(|reason| {
            coded(
                Status::cancelled(format!("{QUERY_REFUSED_PREFIX}{reason}")),
                OTHER_ERROR_CODE,
            )
        })?;
        let rows = Rows {
            columns: query.columns(),
            query,
            flow: Flow {
                inbound,
                permits: first.number_of_permits.max(0),
            },
            replies: replies.clone(),
            matched: 0,
            first_sort: Vec::new(),
        };
        let store = Arc::clone(&self.store);
        tokio::spawn(async move {
            if let Err(error) = run_query(store, context, first, rows).await {
                let _ignored = replies.send(Err(error)).await;
            }
        });
        Ok(Response::new(stream))
    }

    /// Replies with the token of the oldest event, which is always 0.
    async fn get_first_token(
        &self,
        _request: Request<GetFirstTokenRequest>,
    ) -> Result<Response<TrackingToken>, Status> {
        Ok(Response::new(TrackingToken { token: 0 }))
    }

    /// Replies with the token of the newest event, or -1 if the context is empty.
    async fn get_last_token(&self, request: Request<GetLastTokenRequest>) -> Result<Response<TrackingToken>, Status> {
        let context = context_of(&request);
        let next = self.store.store().next_position(&context).await.map_err(status)?;
        Ok(Response::new(TrackingToken { token: next - 1 }))
    }

    /// Replies with the token of the event in effect at an instant.
    async fn get_token_at(&self, request: Request<GetTokenAtRequest>) -> Result<Response<TrackingToken>, Status> {
        let context = context_of(&request);
        let token = self
            .store
            .reads(false)
            .dcb_sequence_at(&context, request.get_ref().instant)
            .await
            .map_err(status)?;
        Ok(Response::new(TrackingToken { token }))
    }
}

#[cfg(test)]
mod tests {
    use super::{Loaded, Matches, READ_BATCH};
    use lamport_eventstore::record;

    /// Adds `count` matches of `size` bytes each, and returns how many are kept, if they are.
    fn kept(count: i64, size: usize) -> Option<usize> {
        let mut matches = Matches::new(1_000);
        for sequence in 0..count {
            matches.add(Loaded {
                sequence,
                event: record::Event {
                    payload: vec![0; size],
                    ..record::Event::default()
                },
                tags: Vec::new(),
            });
        }
        assert_eq!(matches.last, (count > 0).then(|| count - 1));
        assert!(!matches.is_complete());
        matches.kept.map(|kept| kept.len())
    }

    #[test]
    fn matches_are_kept_while_they_are_few_and_small() {
        assert_eq!(kept(0, 0), Some(0));
        assert_eq!(kept(READ_BATCH, 100), Some(256));
        assert_eq!(kept(READ_BATCH + 1, 100), None, "too many");
        assert_eq!(kept(3, 1 << 20), Some(3));
        assert_eq!(kept(5, 1 << 20), None, "too large together");
        assert_eq!(kept(1, 5 << 20), None, "too large by itself");
    }
}
