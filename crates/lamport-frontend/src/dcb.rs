//! The DCB services: tagged events selected by criteria, and snapshots keyed by an opaque key.

use std::sync::Arc;

use crate::commands::Commands;
use crate::proto::compat::{CAUSATION_ID_METADATA_KEY, OTHER_ERROR_CODE};
use crate::proto::grpc::event::dcb;
use crate::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use crate::proto::grpc::event::dcb::dcb_event_store_server::DcbEventStore;
use crate::proto::grpc::event::dcb::dcb_snapshot_store_client::DcbSnapshotStoreClient;
use crate::proto::grpc::event::dcb::dcb_snapshot_store_server::DcbSnapshotStore;
use crate::proto::grpc::event::dcb::snapshotted_dcb_event_store_server::SnapshottedDcbEventStore;
use crate::proto::grpc::event::dcb::snapshotted_source_events_response::Result as SnapshottedResult;
use crate::proto::grpc::event::dcb::source_events_response::Result as SourceResult;
use crate::proto::{COMMAND_ID_MAX_LENGTH, COMMAND_ID_METADATA_KEY};
use lamport_eventstore::EventStore;
use lamport_persistence::{Criterion, NewDcbEvent, Store, Stored, Tag};
use prost::Message as _;
use tokio::sync::mpsc;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Extensions, Request, Response, Status, Streaming};
use tracing::Instrument as _;

use crate::events::is_full;
use crate::limits::{AppendSize, Limits, check_criteria};
use crate::metrics::{Delivery, Operation, delivered};
use crate::record::{event_body, shown_event, shown_snapshot as shown, snapshot_body, stored_event, stored_snapshot};
use crate::route::Routing;
use crate::{
    READ_BATCH, REPLY_BUFFER, ReplyStream, SNAPSHOT_BATCH, after_first_reply, coded, context_of, reply_all,
    reply_channel, reply_pages, status,
};

/// Serves the DCB event store, its snapshot store, and snapshot-aware sourcing.
#[derive(Debug)]
pub(crate) struct Dcb {
    store: Arc<EventStore>,
    routing: Arc<Routing>,
    /// The commands under way on this node, which the appends of their handlers belong to.
    commands: Arc<Commands>,
    /// Name of this node, which labels the metrics it records.
    node: String,
    limits: Limits,
}

impl Dcb {
    pub(crate) fn new(
        store: Arc<EventStore>,
        routing: Arc<Routing>,
        commands: Arc<Commands>,
        node: String,
        limits: Limits,
    ) -> Self {
        Self {
            store,
            routing,
            commands,
            node,
            limits,
        }
    }
}

/// Returns `id` as request metadata if it can name a command there.
///
/// It can when it is 1 to [`COMMAND_ID_MAX_LENGTH`] visible ASCII characters without a
/// space: what a header carries unchanged from one node to the next.
fn nameable(id: &str) -> Option<MetadataValue<tonic::metadata::Ascii>> {
    let usable = !id.is_empty() && id.len() <= COMMAND_ID_MAX_LENGTH && id.bytes().all(|byte| byte.is_ascii_graphic());
    MetadataValue::try_from(id).ok().filter(|_| usable)
}

/// Finds the command whose handling made an append, and names it in `metadata`, which the
/// append takes its command from, here or on the node the call is sent on to.
///
/// The caller may have named the command itself. Otherwise it is the command the first
/// event names as its cause, as Axon Framework does for what a command handler publishes,
/// if that is a command `under_way` on this node: the node that gave a command to a
/// handler is the node the handler appends through.
///
/// Returns the command's identifier, if the append belongs to one.
fn name_command(
    metadata: &mut MetadataMap,
    parts: &[dcb::AppendEventsRequest],
    under_way: impl Fn(&str) -> bool,
) -> Result<Option<String>, Status> {
    if let Some(named) = metadata.get(COMMAND_ID_METADATA_KEY) {
        return match named.to_str() {
            Ok(id) if nameable(id).is_some() => Ok(Some(id.to_owned())),
            _ => Err(coded(
                Status::invalid_argument(format!(
                    "{COMMAND_ID_METADATA_KEY} must be 1 to {COMMAND_ID_MAX_LENGTH} visible ASCII characters without a space"
                )),
                OTHER_ERROR_CODE,
            )),
        };
    }
    let cause = parts
        .iter()
        .flat_map(|part| &part.event)
        .find_map(|tagged| tagged.event.as_ref())
        .and_then(|event| event.metadata.get(CAUSATION_ID_METADATA_KEY));
    let Some((id, value)) = cause.and_then(|id| Some((id, nameable(id)?))) else {
        return Ok(None);
    };
    if !under_way(id) {
        return Ok(None);
    }
    metadata.insert(COMMAND_ID_METADATA_KEY, value);
    Ok(Some(id.clone()))
}

fn tag(tag: dcb::Tag) -> Tag {
    Tag {
        key: tag.key,
        value: tag.value,
    }
}

fn tags(tags: Vec<dcb::Tag>) -> Vec<Tag> {
    tags.into_iter().map(tag).collect()
}

/// Returns whether a call may ask for `criteria`.
///
/// # Errors
///
/// Returns the refusal of the call if they are more than `limits` allow.
fn check(criteria: &[dcb::Criterion], limits: Limits) -> Result<(), Status> {
    let terms = criteria.iter().map(|criterion| {
        let selection = criterion.tags_and_names.as_ref();
        selection.map_or(1, |selection| (selection.tag.len() + selection.name.len()).max(1))
    });
    check_criteria(limits, terms.sum())
}

fn criteria(criteria: Vec<dcb::Criterion>) -> Vec<Criterion> {
    criteria
        .into_iter()
        .map(|criterion| {
            let selection = criterion.tags_and_names.unwrap_or_default();
            Criterion {
                names: selection.name,
                tags: tags(selection.tag),
            }
        })
        .collect()
}

fn sequenced(stored: &Stored) -> Result<dcb::SequencedEvent, Status> {
    Ok(dcb::SequencedEvent {
        sequence: stored.position,
        event: Some(shown_event(stored_event(&stored.body)?)),
    })
}

/// Shows a snapshot key in a status message: quoted, as text where it is text, with other
/// bytes escaped, and cut short when long.
fn key_text(key: &[u8]) -> String {
    /// Bytes shown in full; a longer key shows fewer and an ellipsis.
    const SHOWN: usize = 64;
    let shown = key.get(..SHOWN).unwrap_or(key);
    let mut text = format!("{:?}", String::from_utf8_lossy(shown));
    if key.len() > SHOWN {
        text.push_str("...");
    }
    text
}

/// Decodes a stored snapshot as the tagged API shows it.
fn shown_snapshot(body: &[u8]) -> Result<dcb::Snapshot, Status> {
    Ok(shown(stored_snapshot(body)?))
}

/// Sends the events in `from..head` that match `criteria`, in order, as `reads` shows them.
///
/// Returns how many were sent, or `None` when the client has gone away.
async fn send_range<T: Send>(
    reads: &Store,
    context: &str,
    mut from: i64,
    head: i64,
    criteria: &[Criterion],
    replies: &mpsc::Sender<Result<T, Status>>,
    wrap: fn(dcb::SequencedEvent) -> T,
) -> Result<Option<usize>, Status> {
    let mut sent = 0;
    loop {
        let batch = reads
            .read_dcb_events(context, from, head, criteria, READ_BATCH)
            .await
            .map_err(status)?;
        let Some(last) = batch.last() else {
            return Ok(Some(sent));
        };
        from = last.position + 1;
        // A batch short of the limit holds every match up to the head.
        let complete = i64::try_from(batch.len()).unwrap_or(i64::MAX) < READ_BATCH;
        for stored in &batch {
            if replies.send(Ok(wrap(sequenced(stored)?))).await.is_err() {
                return Ok(None);
            }
            sent += 1;
        }
        if complete {
            return Ok(Some(sent));
        }
    }
}

/// Counts `events` events that a source on `node` returned from `context`.
fn sourced(node: &str, context: &str, events: usize) {
    delivered(
        node,
        context,
        Delivery::Source,
        u64::try_from(events).unwrap_or(u64::MAX),
    );
}

/// Spawns `work`, measured as `operation`, and forwards its failure, if any, to the client
/// as the end of the stream.
fn spawn_stream<T, F>(replies: mpsc::Sender<Result<T, Status>>, operation: Operation, work: F)
where
    T: Send + 'static,
    F: Future<Output = Result<(), Status>> + Send + 'static,
{
    let task = async move {
        let outcome = work.await;
        operation.finish(&outcome, 1);
        if let Err(error) = outcome {
            let _ignored = replies.send(Err(error)).await;
        }
    };
    tokio::spawn(task.in_current_span());
}

#[tonic::async_trait]
impl DcbEventStore for Dcb {
    type SourceStream = ReplyStream<dcb::SourceEventsResponse>;
    type StreamStream = ReplyStream<dcb::StreamEventsResponse>;

    /// Appends the events of every request in the call as one transaction.
    ///
    /// The condition of the first request that carries one applies to the whole transaction.
    ///
    /// The leader of the context writes the append; on another node the call is sent on to it.
    async fn append(
        &self,
        request: Request<Streaming<dcb::AppendEventsRequest>>,
    ) -> Result<Response<dcb::AppendEventsResponse>, Status> {
        let context = context_of(&request);
        let operation = Operation::start(&crate::metrics::APPEND, self.routing.leaders(), &context);
        let (mut metadata, extensions, mut inbound) = request.into_parts();
        let mut parts = Vec::new();
        let mut size = AppendSize::new(self.limits);
        let mut conditional = false;
        while let Some(mut part) = inbound.message().await? {
            if let Err(refusal) = size.add(part.event.len(), part.encoded_len()) {
                operation.failed(&refusal);
                return Err(refusal);
            }
            // Only the first condition counts, and what is left of a request without events
            // is not kept: a client may send any number of those.
            if conditional {
                part.condition = None;
            }
            if let Some(condition) = &part.condition {
                conditional = true;
                if let Err(refusal) = check(&condition.criterion, self.limits) {
                    operation.failed(&refusal);
                    return Err(refusal);
                }
            }
            if part.condition.is_some() || !part.event.is_empty() {
                parts.push(part);
            }
        }
        if crate::cancel::failed(&extensions) {
            return Err(Status::cancelled("the client cancelled the append"));
        }
        let count = parts.iter().map(|part| part.event.len()).sum::<usize>();
        let command = if self.commands.remembers() {
            name_command(&mut metadata, &parts, |id| self.commands.under_way(&context, id))?
        } else {
            // Nobody would remove the record, and nothing would read it.
            metadata.remove(COMMAND_ID_METADATA_KEY);
            None
        };
        let (store, parts, context, command) = (&self.store, &parts, context.as_str(), command.as_deref());
        let local = |epoch, receipt: Option<String>| async move {
            let condition = parts
                .iter()
                .find_map(|part| part.condition.clone())
                .map(|condition| (condition.consistency_marker, criteria(condition.criterion)));
            let events = parts
                .iter()
                .flat_map(|part| &part.event)
                .map(|tagged| {
                    let (event, name, timestamp) = match &tagged.event {
                        Some(event) => (event_body(event), event.name.clone(), event.timestamp),
                        None => (Vec::new(), String::new(), 0),
                    };
                    NewDcbEvent {
                        timestamp,
                        name,
                        tags: tags(tagged.tag.clone()),
                        body: event,
                    }
                })
                .collect();
            let appended = store
                .append_dcb_events(context, epoch, receipt.as_deref(), command, condition, events)
                .await?;
            Ok(dcb::AppendEventsResponse {
                sequence_of_the_first_event: appended.first_sequence,
                transaction_size: i32::try_from(count).unwrap_or(i32::MAX),
                consistency_marker: appended.head,
            })
        };
        let remote = |leader, metadata| async move {
            let call = Request::from_parts(metadata, Extensions::default(), tokio_stream::iter(parts.clone()));
            let reply = DcbEventStoreClient::new(leader).append(call).await?;
            Ok(reply.into_inner())
        };
        let (appended, written) = self.routing.write(context, &metadata, local, remote).await;
        operation.settle(&appended, written, count);
        Ok(Response::new(appended?))
    }

    /// Replies with the matching events up to the current head, then a consistency marker.
    ///
    /// The marker is the head observed when the call started, or the requested start if
    /// that lies beyond it.
    async fn source(&self, request: Request<dcb::SourceEventsRequest>) -> Result<Response<Self::SourceStream>, Status> {
        let context = context_of(&request);
        let request = request.into_inner();
        let operation = Operation::start(&crate::metrics::SOURCE, self.routing.leaders(), &context);
        if let Err(refusal) = check(&request.criterion, self.limits) {
            operation.failed(&refusal);
            return Err(refusal);
        }
        let criteria = criteria(request.criterion);
        let wrap = |event| dcb::SourceEventsResponse {
            result: Some(SourceResult::Event(event)),
        };
        // The head comes with the first batch, which is all there is for most sources.
        let first = self
            .store
            .store()
            .read_dcb_head_and_events(&context, request.from_sequence, &criteria, READ_BATCH, false)
            .await
            .map_err(status)
            .and_then(|(head, first)| {
                let replies = first
                    .iter()
                    .map(|stored| sequenced(stored).map(wrap))
                    .collect::<Result<Vec<_>, Status>>()?;
                Ok((head, first.last().map(|stored| stored.position + 1), replies))
            });
        let (head, after_last, mut replies) = match first {
            Ok(first) => first,
            Err(failure) => {
                operation.failed(&failure);
                return Err(failure);
            }
        };
        let marker = dcb::SourceEventsResponse {
            result: Some(SourceResult::ConsistencyMarker(head.max(request.from_sequence))),
        };
        sourced(&self.node, &context, replies.len());
        if i64::try_from(replies.len()).unwrap_or(i64::MAX) < READ_BATCH {
            // Everything there is: the reply is complete before it is sent, and goes out as
            // one, with no task or channel between the database and the client.
            replies.push(marker);
            operation.finish(&Ok(()), 1);
            return Ok(Response::new(reply_all(replies)));
        }
        // More than a batch: the rest is read and sent while the first batch goes out.
        let store = Arc::clone(&self.store);
        let (sender, stream) = reply_channel();
        let forwarding = sender.clone();
        let rest_from = after_last.unwrap_or(request.from_sequence);
        let node = self.node.clone();
        spawn_stream(forwarding, operation, async move {
            for reply in replies {
                if sender.send(Ok(reply)).await.is_err() {
                    return Ok(());
                }
            }
            if let Some(sent) = send_range(store.store(), &context, rest_from, head, &criteria, &sender, wrap).await? {
                sourced(&node, &context, sent);
                let _ignored = sender.send(Ok(marker)).await;
            }
            Ok(())
        });
        Ok(Response::new(stream))
    }

    /// Replies with the matching events from the requested sequence onward, forever. The
    /// call replies with nothing until there is a first event to send.
    async fn stream(&self, request: Request<dcb::StreamEventsRequest>) -> Result<Response<Self::StreamStream>, Status> {
        let context = context_of(&request);
        let request = request.into_inner();
        let store = Arc::clone(&self.store);
        let (replies, receiver) = mpsc::channel(REPLY_BUFFER);
        let sender = replies.clone();
        let node = self.node.clone();
        let limits = self.limits;
        let operation = Operation::start(&crate::metrics::STREAM, self.routing.leaders(), &context);
        spawn_stream(replies, operation, async move {
            check(&request.criterion, limits)?;
            let criteria = criteria(request.criterion);
            // A stream reads from the replica, if there is one.
            let following = store.reads(false).following(&context);
            let mut changes = store.watch_reads(&context, false);
            let mut position = request.from_sequence;
            loop {
                // The head comes with the events below it, from one source, so the next round
                // starts exactly where this one ended, whether or not the events in between
                // matched the criteria. A batch that fills its limit may have more after it,
                // which the next read takes up from its last event: a later head from another
                // source never makes the stream skip, and an earlier one never takes it back.
                let (head, batch) = following
                    .read_dcb_head_and_events(position, &criteria, READ_BATCH, false)
                    .await
                    .map_err(status)?;
                let full = i64::try_from(batch.len()).unwrap_or(i64::MAX) >= READ_BATCH;
                let last = batch.last().map(|stored| stored.position);
                for stored in &batch {
                    let reply = dcb::StreamEventsResponse {
                        event: Some(sequenced(stored)?),
                    };
                    if sender.send(Ok(reply)).await.is_err() {
                        return Ok(());
                    }
                }
                delivered(
                    &node,
                    &context,
                    Delivery::Tagged,
                    u64::try_from(batch.len()).unwrap_or(0),
                );
                if let (true, Some(last)) = (full, last) {
                    position = last + 1;
                    continue;
                }
                position = position.max(head);
                tokio::select! {
                    wake = changes.changed() => if wake.is_err() { return Ok(()) },
                    () = sender.closed() => return Ok(()),
                }
            }
        });
        Ok(Response::new(after_first_reply(receiver).await?))
    }

    /// Replies with the sequence the next appended event will get.
    async fn get_head(&self, request: Request<dcb::GetHeadRequest>) -> Result<Response<dcb::GetHeadResponse>, Status> {
        let context = context_of(&request);
        let sequence = self.store.reads(false).next_position(&context).await.map_err(status)?;
        Ok(Response::new(dcb::GetHeadResponse { sequence }))
    }

    /// Replies with the sequence of the oldest event, which is always 0.
    async fn get_tail(&self, _request: Request<dcb::GetTailRequest>) -> Result<Response<dcb::GetTailResponse>, Status> {
        Ok(Response::new(dcb::GetTailResponse { sequence: 0 }))
    }

    async fn get_sequence_at(
        &self,
        request: Request<dcb::GetSequenceAtRequest>,
    ) -> Result<Response<dcb::GetSequenceAtResponse>, Status> {
        let context = context_of(&request);
        let sequence = self
            .store
            .reads(false)
            .dcb_sequence_at(&context, request.get_ref().timestamp)
            .await
            .map_err(status)?;
        Ok(Response::new(dcb::GetSequenceAtResponse { sequence }))
    }

    /// The leader of the context adds the tags; on another node the call is sent on to it.
    async fn add_tags(&self, request: Request<dcb::AddTagsRequest>) -> Result<Response<dcb::AddTagsResponse>, Status> {
        let context = context_of(&request);
        let (metadata, _, request) = request.into_parts();
        let (store, request, context) = (&self.store, &request, context.as_str());
        let local = |epoch, _| async move {
            store
                .store()
                .add_dcb_tags(context, Some(epoch), request.sequence, &tags(request.tag.clone()))
                .await?;
            Ok(dcb::AddTagsResponse {})
        };
        let remote = |leader, metadata| async move {
            let call = Request::from_parts(metadata, Extensions::default(), request.clone());
            Ok(DcbEventStoreClient::new(leader).add_tags(call).await?.into_inner())
        };
        let (added, _) = self.routing.write(context, &metadata, local, remote).await;
        Ok(Response::new(added?))
    }

    /// The leader of the context removes the tags; on another node the call is sent on to it.
    async fn remove_tags(
        &self,
        request: Request<dcb::RemoveTagsRequest>,
    ) -> Result<Response<dcb::RemoveTagsResponse>, Status> {
        let context = context_of(&request);
        let (metadata, _, request) = request.into_parts();
        let (store, request, context) = (&self.store, &request, context.as_str());
        let local = |epoch, _| async move {
            store
                .store()
                .remove_dcb_tags(context, Some(epoch), request.sequence, &tags(request.tag.clone()))
                .await?;
            Ok(dcb::RemoveTagsResponse {})
        };
        let remote = |leader, metadata| async move {
            let call = Request::from_parts(metadata, Extensions::default(), request.clone());
            Ok(DcbEventStoreClient::new(leader).remove_tags(call).await?.into_inner())
        };
        let (removed, _) = self.routing.write(context, &metadata, local, remote).await;
        Ok(Response::new(removed?))
    }

    async fn get_tags(&self, request: Request<dcb::GetTagsRequest>) -> Result<Response<dcb::GetTagsResponse>, Status> {
        let context = context_of(&request);
        let stored = self
            .store
            .reads(false)
            .dcb_tags(&context, request.get_ref().sequence)
            .await
            .map_err(status)?;
        let tag = stored
            .into_iter()
            .map(|tag| dcb::Tag {
                key: tag.key,
                value: tag.value,
            })
            .collect();
        Ok(Response::new(dcb::GetTagsResponse { tag }))
    }
}

#[tonic::async_trait]
impl DcbSnapshotStore for Dcb {
    type ListStream = ReplyStream<dcb::ListSnapshotsResponse>;

    /// The leader of the context stores the snapshot; on another node the call is sent on
    /// to it.
    async fn add(
        &self,
        request: Request<dcb::AddSnapshotRequest>,
    ) -> Result<Response<dcb::AddSnapshotResponse>, Status> {
        let context = context_of(&request);
        let (metadata, _, request) = request.into_parts();
        let (store, request, context) = (&self.store, &request, context.as_str());
        let local = |epoch, _| async move {
            let body = snapshot_body(request.snapshot.as_ref().unwrap_or(&dcb::Snapshot::default()));
            store
                .store()
                .add_dcb_snapshot(
                    context,
                    Some(epoch),
                    &request.key,
                    request.sequence,
                    request.prune,
                    &body,
                )
                .await?;
            Ok(dcb::AddSnapshotResponse {})
        };
        let remote = |leader, metadata| async move {
            let call = Request::from_parts(metadata, Extensions::default(), request.clone());
            Ok(DcbSnapshotStoreClient::new(leader).add(call).await?.into_inner())
        };
        let (added, _) = self.routing.write(context, &metadata, local, remote).await;
        Ok(Response::new(added?))
    }

    /// Removes the snapshots of the key whose sequence is below the requested bound.
    ///
    /// The leader of the context removes them; on another node the call is sent on to it.
    async fn delete(
        &self,
        request: Request<dcb::DeleteSnapshotsRequest>,
    ) -> Result<Response<dcb::DeleteSnapshotsResponse>, Status> {
        let context = context_of(&request);
        let (metadata, _, request) = request.into_parts();
        let (store, request, context) = (&self.store, &request, context.as_str());
        let local = |epoch, _| async move {
            store
                .store()
                .delete_dcb_snapshots(context, Some(epoch), &request.key, request.to_sequence)
                .await?;
            Ok(dcb::DeleteSnapshotsResponse {})
        };
        let remote = |leader, metadata| async move {
            let call = Request::from_parts(metadata, Extensions::default(), request.clone());
            Ok(DcbSnapshotStoreClient::new(leader).delete(call).await?.into_inner())
        };
        let (removed, _) = self.routing.write(context, &metadata, local, remote).await;
        Ok(Response::new(removed?))
    }

    /// Replies with the snapshots of the key in the requested range, newest first.
    ///
    /// The range includes its lower bound and excludes its upper bound, and must not be empty.
    async fn list(&self, request: Request<dcb::ListSnapshotsRequest>) -> Result<Response<Self::ListStream>, Status> {
        let context = context_of(&request);
        let request = request.into_inner();
        if request.from_sequence >= request.to_sequence {
            return Err(Status::cancelled("fromSequence must be smaller than toSequence"));
        }
        let store = Arc::clone(&self.store);
        let start = request.to_sequence;
        let read = move |before| {
            let (store, context, key) = (Arc::clone(&store), context.clone(), request.key.clone());
            async move {
                let stored = store
                    .store()
                    .dcb_snapshots(&context, &key, request.from_sequence, before, SNAPSHOT_BATCH)
                    .await
                    .map_err(status)?;
                let next = stored
                    .last()
                    .filter(|_| is_full(&stored, SNAPSHOT_BATCH))
                    .map(|last| last.position);
                let snapshots = stored
                    .iter()
                    .map(|stored| {
                        Ok(dcb::ListSnapshotsResponse {
                            key: key.clone(),
                            sequence: stored.position,
                            snapshot: Some(shown_snapshot(&stored.body)?),
                        })
                    })
                    .collect::<Result<_, Status>>()?;
                Ok((snapshots, next))
            }
        };
        Ok(Response::new(reply_pages(None, start, read).await?))
    }

    async fn get_last(
        &self,
        request: Request<dcb::GetLastSnapshotRequest>,
    ) -> Result<Response<dcb::GetLastSnapshotResponse>, Status> {
        let context = context_of(&request);
        let key = request.into_inner().key;
        let Some(stored) = self
            .store
            .store()
            .last_dcb_snapshot(&context, &key)
            .await
            .map_err(status)?
        else {
            let message = format!("no snapshot under the key {} in the context {context}", key_text(&key));
            return Err(coded(Status::not_found(message), OTHER_ERROR_CODE));
        };
        Ok(Response::new(dcb::GetLastSnapshotResponse {
            key,
            sequence: stored.position,
            snapshot: Some(shown_snapshot(&stored.body)?),
        }))
    }
}

#[tonic::async_trait]
impl SnapshottedDcbEventStore for Dcb {
    type SourceStream = ReplyStream<dcb::SnapshottedSourceEventsResponse>;

    /// Replies like a plain source call, but starts from the newest snapshot of the key.
    ///
    /// When a snapshot exists it is sent first and only events after its sequence follow.
    async fn source(
        &self,
        request: Request<dcb::SnapshottedSourceRequest>,
    ) -> Result<Response<Self::SourceStream>, Status> {
        let context = context_of(&request);
        let request = request.into_inner();
        let store = Arc::clone(&self.store);
        let (replies, stream) = reply_channel();
        let sender = replies.clone();
        let operation = Operation::start(&crate::metrics::SOURCE, self.routing.leaders(), &context);
        let node = self.node.clone();
        let limits = self.limits;
        spawn_stream(replies, operation, async move {
            check(&request.criterion, limits)?;
            let criteria = criteria(request.criterion);
            let head = store.store().next_position(&context).await.map_err(status)?;
            let mut from = 0;
            if let Some(stored) = store
                .store()
                .last_dcb_snapshot(&context, &request.snapshot_key)
                .await
                .map_err(status)?
            {
                from = stored.position + 1;
                let reply = dcb::SnapshottedSourceEventsResponse {
                    result: Some(SnapshottedResult::Snapshot(shown_snapshot(&stored.body)?)),
                };
                if sender.send(Ok(reply)).await.is_err() {
                    return Ok(());
                }
            }
            let wrap = |event| dcb::SnapshottedSourceEventsResponse {
                result: Some(SnapshottedResult::Event(event)),
            };
            if let Some(sent) = send_range(store.store(), &context, from, head, &criteria, &sender, wrap).await? {
                sourced(&node, &context, sent);
                let reply = dcb::SnapshottedSourceEventsResponse {
                    result: Some(SnapshottedResult::ConsistencyMarker(head)),
                };
                let _ignored = sender.send(Ok(reply)).await;
            }
            Ok(())
        });
        Ok(Response::new(stream))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tonic::Code;
    use tonic::metadata::{MetadataMap, MetadataValue};

    use super::name_command;
    use crate::proto::grpc::event::dcb::{AppendEventsRequest, Event, TaggedEvent};
    use crate::proto::{COMMAND_ID_MAX_LENGTH, COMMAND_ID_METADATA_KEY};

    /// An append of two events, the first caused by `cause` if given.
    fn caused_by(cause: Option<&str>) -> Vec<AppendEventsRequest> {
        let event = |metadata: HashMap<String, String>| TaggedEvent {
            event: Some(Event {
                metadata,
                ..Event::default()
            }),
            tag: Vec::new(),
        };
        let first = cause
            .map(|cause| ("causationId".to_owned(), cause.to_owned()))
            .into_iter()
            .collect();
        vec![AppendEventsRequest {
            condition: None,
            event: vec![event(first), event(HashMap::new())],
        }]
    }

    fn naming(header: &'static str) -> MetadataMap {
        let mut metadata = MetadataMap::new();
        metadata.insert(COMMAND_ID_METADATA_KEY, MetadataValue::from_static(header));
        metadata
    }

    #[test]
    fn an_append_belongs_to_the_command_under_way_that_its_first_event_names_as_its_cause() {
        let under_way = |id: &str| id == "c-1";
        let mut metadata = MetadataMap::new();

        let named = name_command(&mut metadata, &caused_by(Some("c-1")), under_way);

        assert_eq!(named.unwrap().as_deref(), Some("c-1"));
        // The node the call is sent on to reads the command there.
        assert_eq!(metadata.get(COMMAND_ID_METADATA_KEY).unwrap(), "c-1");
    }

    #[test]
    fn an_append_belongs_to_no_command_when_its_cause_is_none_under_way_or_cannot_name_one() {
        // Everything is under way but one, so that what cannot name a command is refused
        // for that alone.
        let under_way = |id: &str| id != "event-1";
        let long = "c".repeat(COMMAND_ID_MAX_LENGTH + 1);
        for cause in [
            None,
            Some("event-1"),
            Some(""),
            Some("c-\u{e9}"),
            Some("c 1"),
            Some(long.as_str()),
        ] {
            let mut metadata = MetadataMap::new();

            let named = name_command(&mut metadata, &caused_by(cause), under_way);

            assert_eq!(named.unwrap(), None, "{cause:?}");
            assert!(metadata.is_empty(), "{cause:?}");
        }
        assert_eq!(name_command(&mut MetadataMap::new(), &[], under_way).unwrap(), None);
    }

    #[test]
    fn an_append_belongs_to_the_command_its_caller_names_whatever_its_events_say() {
        let nothing_under_way = |_: &str| false;

        let named = name_command(&mut naming("c-2"), &caused_by(Some("c-1")), nothing_under_way);
        let unusable = name_command(&mut naming(""), &caused_by(None), nothing_under_way);

        assert_eq!(named.unwrap().as_deref(), Some("c-2"));
        assert_eq!(unusable.unwrap_err().code(), Code::InvalidArgument);
    }
}
