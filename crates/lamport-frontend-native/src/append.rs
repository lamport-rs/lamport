//! Appending events, if conditions on what is stored hold.
//!
//! The leader of a context makes its appends. How an append gets to it is not this crate's
//! matter ([`ToLeader`]): here is what the leader does ([`Append::here`]), and the call that
//! another node makes for its client ([`Append::there`]).

use std::fmt;
use std::sync::Arc;

use lamport_eventstore::EventStore;
use lamport_persistence::{Criterion, Error, NewDcbEvent};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::Channel;
use tonic::{Extensions, Request, Status};

use crate::event::{check_criteria, check_event, criteria, new_event, shown_event};
use crate::proto::append_reply::Outcome;
use crate::proto::events_client::EventsClient;
use crate::proto::{self, AppendReply, AppendRequest, Appended, Conflict, EventInTheWay, StoredEvent};
use crate::{CONTEXT_METADATA_KEY, Limits, REQUEST_BYTES, unbuilt};

/// The most characters in the name of an append.
const LONGEST_WRITE_ID: usize = 128;

/// Has appends made by the leader of their context.
#[tonic::async_trait]
pub trait ToLeader: Send + Sync + 'static {
    /// Has `append` made once: with [`Append::here`] if this node leads its context, and else
    /// with [`Append::there`] on a connection to the node that does.
    ///
    /// # Errors
    ///
    /// Returns the failure of the append, [`tonic::Code::Unavailable`] if no leader answered.
    async fn append(&self, append: &Append) -> Result<AppendReply, Status>;
}

/// An append that makes sense, as a client asked for it.
pub struct Append {
    store: Arc<EventStore>,
    context: String,
    metadata: MetadataMap,
    request: AppendRequest,
}

impl fmt::Debug for Append {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // What the events hold is the application's, and the metadata has the caller's token.
        f.debug_struct("Append")
            .field("context", &self.context)
            .field("events", &self.request.events.len())
            .finish_non_exhaustive()
    }
}

impl Append {
    /// Takes the call `request` for `context`.
    ///
    /// # Errors
    ///
    /// Returns the refusal of an append that makes no sense, is larger than `limits` allow, or
    /// asks for what is not built.
    pub(crate) fn new(
        store: &Arc<EventStore>,
        context: String,
        request: Request<AppendRequest>,
        limits: Limits,
    ) -> Result<Self, Status> {
        let (metadata, _, request) = request.into_parts();
        check(&request, limits)?;
        Ok(Self {
            store: Arc::clone(store),
            context,
            metadata,
            request,
        })
    }

    /// The context it appends to.
    #[must_use]
    pub fn context(&self) -> &str {
        &self.context
    }

    /// The metadata of the client's call.
    #[must_use]
    pub fn metadata(&self) -> &MetadataMap {
        &self.metadata
    }

    /// The name its client gave it, if it gave one.
    #[must_use]
    pub fn write_id(&self) -> Option<&str> {
        Some(self.request.write_id.as_str()).filter(|id| !id.is_empty())
    }

    /// Makes the append on this node, as the leader of its context in the term with `epoch`,
    /// under the name `write_id`.
    ///
    /// # Errors
    ///
    /// Returns the failure of the storage layer, [`Error::NotLeader`] if the term has ended. A
    /// condition that does not hold is an answer.
    pub async fn here(&self, epoch: i64, write_id: Option<&str>) -> Result<AppendReply, Error> {
        let events: Vec<NewDcbEvent> = self.request.events.iter().map(new_event).collect();
        let condition = self
            .request
            .conditions
            .first()
            .map(|first| (first.next, self.merged_criteria()));
        let appended = self
            .store
            .append_dcb_events(&self.context, epoch, write_id, None, condition, events)
            .await;
        let outcome = match appended {
            Ok(appended) => Outcome::Appended(Appended {
                first: appended.first_sequence,
                next: appended.head,
            }),
            Err(Error::MarkerAhead { head, .. }) => Outcome::Conflict(Conflict {
                conditions: indices(self.request.conditions.iter().map(|_| true)),
                event: None,
                head,
            }),
            Err(Error::ConditionNotMet) => Outcome::Conflict(self.conflict().await?),
            Err(failure) => return Err(failure),
        };
        Ok(AppendReply { outcome: Some(outcome) })
    }

    /// Makes the client's call to the node behind `leader`, with `metadata` and under the name
    /// `write_id`.
    ///
    /// # Errors
    ///
    /// Returns the failure of the call.
    pub async fn there(
        &self,
        leader: Channel,
        mut metadata: MetadataMap,
        write_id: String,
    ) -> Result<AppendReply, Status> {
        let context = MetadataValue::try_from(self.context.as_str())
            .map_err(|_invalid| Status::internal("the name of the context is not ASCII text"))?;
        metadata.insert(CONTEXT_METADATA_KEY, context);
        let request = AppendRequest {
            write_id,
            ..self.request.clone()
        };
        let call = Request::from_parts(metadata, Extensions::default(), request);
        let reply = EventsClient::new(leader).append(call).await?;
        Ok(reply.into_inner())
    }

    /// Returns how many events `reply`, an answer to this append, stored; `None` if it is the
    /// refusal of a condition.
    #[must_use]
    pub fn stored(&self, reply: &AppendReply) -> Option<usize> {
        match reply.outcome {
            Some(Outcome::Conflict(_)) => None,
            _ => Some(self.request.events.len()),
        }
    }

    /// Returns the criteria of all conditions, which start at one position: they all hold if
    /// no event from there on matches any of these.
    fn merged_criteria(&self) -> Vec<Criterion> {
        let conditions = self.request.conditions.iter();
        conditions
            .flat_map(|condition| {
                if condition.criteria.is_empty() {
                    // Every event matches. To the store, no criteria are no condition.
                    vec![Criterion::default()]
                } else {
                    criteria(condition.criteria.clone())
                }
            })
            .collect()
    }

    /// Finds the first event in the way of the append, and the conditions it breaks.
    async fn conflict(&self) -> Result<Conflict, Error> {
        let next = self.request.conditions.first().map_or(0, |first| first.next);
        let (head, found) = self
            .store
            .store()
            .read_dcb_head_and_events(&self.context, next, &self.merged_criteria(), 1, true)
            .await?;
        let event = found
            .into_iter()
            .next()
            .and_then(|stored| shown_event(stored).ok())
            .and_then(in_the_way);
        let broken = |condition| event.as_ref().is_some_and(|event| breaks(event, condition));
        Ok(Conflict {
            conditions: indices(self.request.conditions.iter().map(broken)),
            event,
            head,
        })
    }
}

/// Returns what a client is told of an event that is in the way of its append.
fn in_the_way(stored: StoredEvent) -> Option<EventInTheWay> {
    let event = stored.event?;
    Some(EventInTheWay {
        position: stored.position,
        name: event.name,
        tags: event.tags,
    })
}

/// Whether `event`, which is not before the position of `condition`, breaks it.
fn breaks(event: &EventInTheWay, condition: &proto::Condition) -> bool {
    condition.criteria.is_empty()
        || condition.criteria.iter().any(|criterion| {
            (criterion.names.is_empty() || criterion.names.contains(&event.name))
                && criterion.tags.iter().all(|tag| event.tags.contains(tag))
        })
}

/// Returns the indices at which `chosen` is true.
fn indices(chosen: impl Iterator<Item = bool>) -> Vec<i32> {
    (0..)
        .zip(chosen)
        .filter(|(_, chosen)| *chosen)
        .map(|(index, _)| index)
        .collect()
}

/// Refuses an append that makes no sense, is too large, or asks for what is not built.
fn check(request: &AppendRequest, limits: Limits) -> Result<(), Status> {
    let write_id = request.write_id.as_bytes();
    if write_id.len() > LONGEST_WRITE_ID || !write_id.iter().all(u8::is_ascii_graphic) {
        return Err(Status::invalid_argument(format!(
            "`write_id` has more than {LONGEST_WRITE_ID} characters, or others than visible ASCII"
        )));
    }
    if request.conditions.iter().any(|condition| condition.next < 0) {
        return Err(Status::invalid_argument("`next` of a condition is below 0"));
    }
    request.events.iter().try_for_each(check_event)?;
    // A condition without criteria is a search of its own like one with a criterion.
    let bare = request
        .conditions
        .iter()
        .filter(|condition| condition.criteria.is_empty());
    let named = request.conditions.iter().flat_map(|condition| &condition.criteria);
    check_criteria(named, bare.count(), limits)?;
    check_size(request, limits)?;
    if !request.handled.is_empty() {
        return Err(unbuilt("`handled`"));
    }
    if !request.messages.is_empty() {
        return Err(unbuilt("`messages`"));
    }
    if request.conditions.windows(2).any(|pair| pair[0].next != pair[1].next) {
        return Err(unbuilt("conditions with different `next`"));
    }
    Ok(())
}

/// Refuses an append that is larger than `limits` allow.
///
/// The name of the append is not counted: the node that sends an append on may add it, and the
/// leader has to come to the same answer.
fn check_size(request: &AppendRequest, limits: Limits) -> Result<(), Status> {
    let (events, most) = (request.events.len(), limits.append_events);
    if events > most {
        return Err(Status::resource_exhausted(format!(
            "the append has {events} events, more than the {most} this server allows"
        )));
    }
    let bytes: usize = request.events.iter().map(prost::Message::encoded_len).sum();
    let most = limits.append_bytes;
    if bytes > most {
        return Err(Status::resource_exhausted(format!(
            "the events of the append have {bytes} bytes, more than the {most} this server allows"
        )));
    }
    let conditions: usize = request.conditions.iter().map(prost::Message::encoded_len).sum();
    if conditions > REQUEST_BYTES {
        return Err(Status::resource_exhausted(format!(
            "the conditions of the append have {conditions} bytes, more than the {REQUEST_BYTES} this server allows"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{breaks, indices};
    use crate::event::shown_tag;
    use crate::proto::{Condition, Criterion, EventInTheWay, Tag};
    use lamport_persistence::Tag as StoredTag;

    fn tag(key: &str) -> Tag {
        shown_tag(StoredTag {
            key: key.as_bytes().to_vec(),
            value: b"v".to_vec(),
        })
    }

    #[test]
    fn an_event_breaks_the_conditions_that_it_matches() {
        let event = EventInTheWay {
            position: 3,
            name: "Paid".to_owned(),
            tags: vec![tag("a"), tag("b")],
        };
        let condition = |criteria: &[(&[&str], &[&str])]| Condition {
            next: 0,
            criteria: criteria
                .iter()
                .map(|(names, tags)| Criterion {
                    names: names.iter().map(|name| (*name).to_owned()).collect(),
                    tags: tags.iter().map(|key| tag(key)).collect(),
                })
                .collect(),
        };
        assert!(breaks(&event, &condition(&[])));
        assert!(breaks(&event, &condition(&[(&[], &["a", "b"])])));
        assert!(breaks(
            &event,
            &condition(&[(&["Lost"], &[]), (&["Lost", "Paid"], &["b"])])
        ));
        assert!(!breaks(&event, &condition(&[(&["Lost"], &["a"])])));
        assert!(!breaks(&event, &condition(&[(&["Paid"], &["a", "c"])])));
    }

    #[test]
    fn conditions_are_named_by_their_index() {
        assert_eq!(indices([true, false, true].into_iter()), [0, 2]);
    }
}
