//! Subscriptions: reads of events whose place the server keeps.
//!
//! They are kept among the persistent streams of the store, told from those of other protocols
//! by their selection, which only this frontend gives them ([`settings`]). Here is what is asked
//! of them beside their events, which are in [`consume`]. The store keeps the last position that was confirmed; this
//! protocol says the one after it, `next`.

mod consume;
mod settings;

use std::sync::Arc;

use lamport_eventstore::EventStore;
use lamport_eventstore::delivery::Order;
use lamport_persistence::{Error, SegmentStatus, SelectionChange, Store, StreamDefinition};
use tonic::{Request, Response, Status, Streaming};

use crate::proto::subscriptions_server::Subscriptions;
use crate::proto::{
    ChangeReply, ChangeRequest, ConsumerMessage, CreateReply, CreateRequest, DeleteReply, DeleteRequest, ListReply,
    ListRequest, ResetReply, ResetRequest, Segment, Subscription, change_reply, create_reply,
};
use crate::subscriptions::settings::{Settings, asked_order, version};
use crate::{Limits, access, request, status};

/// The most bytes in the name of a subscription.
const LONGEST_NAME: usize = 255;

/// The service for subscriptions.
pub(crate) struct Service {
    pub(crate) store: Arc<EventStore>,
    pub(crate) limits: Limits,
}

/// A subscription as it is stored.
struct Stored {
    /// Its settings, encoded.
    selection: Vec<u8>,
    segments: Vec<SegmentStatus>,
}

#[tonic::async_trait]
impl Subscriptions for Service {
    type ConsumeStream = consume::Messages;

    async fn create(&self, request: Request<CreateRequest>) -> Result<Response<CreateReply>, Status> {
        request::decoded(&request);
        let context = access::context_of(&request)?;
        let request = request.into_inner();
        check_name(&request.name)?;
        let settings = Settings::new(request.criteria, asked_order(request.order)?)?;
        self.check_segments(request.segments, settings.order())?;
        let next = self.position(&context, request.next).await?;
        let selection = settings.encoded();
        let (policy, policy_parameters) = settings.policy();
        let definition = StreamDefinition {
            stream_id: request.name.clone(),
            name: request.name.clone(),
            segments: request.segments,
            policy,
            policy_parameters,
            filter: settings.text(),
            selection: Some(selection.clone()),
        };
        loop {
            let created = match self.store().create_stream(&context, &definition, next - 1).await {
                Ok(created) => created,
                Err(Error::StreamConflict { .. }) => false,
                Err(error) => return Err(status(error)),
            };
            // One deleted since is made again.
            let Some(stored) = self.stored(&context, &request.name).await? else {
                continue;
            };
            let outcome = if created {
                create_reply::Outcome::Created
            } else if stored.selection == selection {
                create_reply::Outcome::Same
            } else {
                create_reply::Outcome::Different
            };
            return Ok(Response::new(CreateReply {
                outcome: outcome.into(),
                subscription: Some(stored.shown(request.name)?),
            }));
        }
    }

    async fn change(&self, request: Request<ChangeRequest>) -> Result<Response<ChangeReply>, Status> {
        request::decoded(&request);
        let context = access::context_of(&request)?;
        let request = request.into_inner();
        check_name(&request.name)?;
        if request.version.is_empty() {
            return Err(Status::invalid_argument(
                "a change needs the `version` it was decided on",
            ));
        }
        if request.criteria.is_none() && request.segments.is_none() {
            return Err(Status::invalid_argument(
                "a change needs `criteria`, `segments`, or both",
            ));
        }
        let mut changed = false;
        loop {
            let Some(stored) = self.stored(&context, &request.name).await? else {
                return Ok(Response::new(ChangeReply {
                    outcome: change_reply::Outcome::Missing.into(),
                    subscription: None,
                }));
            };
            let outcome = if changed {
                change_reply::Outcome::Changed
            } else if version(&stored.selection) == request.version {
                let current = Settings::stored(&stored.selection)?;
                let settings = match &request.criteria {
                    Some(criteria) => Settings::new(Some(criteria.clone()), current.order().clone())?,
                    None => current,
                };
                if let Some(segments) = request.segments {
                    self.check_segments(segments, settings.order())?;
                }
                let change = SelectionChange {
                    expected: &stored.selection,
                    selection: &settings.encoded(),
                    filter: &settings.text(),
                    segments: request.segments,
                };
                // One changed or deleted since is looked at again.
                changed = match self.store().change_selection(&context, &request.name, change).await {
                    Ok(changed) => changed,
                    Err(Error::UnknownStream(_)) => false,
                    Err(error) => return Err(status(error)),
                };
                continue;
            } else {
                change_reply::Outcome::Different
            };
            return Ok(Response::new(ChangeReply {
                outcome: outcome.into(),
                subscription: Some(stored.shown(request.name)?),
            }));
        }
    }

    async fn reset(&self, request: Request<ResetRequest>) -> Result<Response<ResetReply>, Status> {
        request::decoded(&request);
        let context = access::context_of(&request)?;
        let ResetRequest { name, next } = request.into_inner();
        check_name(&name)?;
        let next = self.position(&context, next).await?;
        let mut reset = self.stored(&context, &name).await?.is_some();
        if reset {
            reset = match self.store().reset_stream(&context, &name, next - 1).await {
                Ok(()) => true,
                Err(Error::UnknownStream(_)) => false,
                Err(error) => return Err(status(error)),
            };
        }
        Ok(Response::new(ResetReply { reset }))
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<DeleteReply>, Status> {
        request::decoded(&request);
        let context = access::context_of(&request)?;
        let DeleteRequest { name } = request.into_inner();
        check_name(&name)?;
        let deleted = self.stored(&context, &name).await?.is_some();
        if deleted {
            self.store().delete_stream(&context, &name).await.map_err(status)?;
        }
        Ok(Response::new(DeleteReply { deleted }))
    }

    async fn list(&self, request: Request<ListRequest>) -> Result<Response<ListReply>, Status> {
        request::decoded(&request);
        let context = access::context_of(&request)?;
        // The store lists none of a context there is none of.
        self.head(&context).await?;
        let streams = self.store().streams(&context).await.map_err(status)?;
        let subscriptions = streams.into_iter().filter_map(|(definition, segments)| {
            let selection = definition.selection?;
            Some(Stored { selection, segments }.shown(definition.stream_id))
        });
        Ok(Response::new(ListReply {
            subscriptions: subscriptions.collect::<Result<_, _>>()?,
        }))
    }

    async fn consume(
        &self,
        request: Request<Streaming<ConsumerMessage>>,
    ) -> Result<Response<Self::ConsumeStream>, Status> {
        let context = access::context_of(&request)?;
        let messages = consume::consume(Arc::clone(&self.store), context, request.into_inner());
        Ok(Response::new(messages))
    }
}

impl Service {
    fn store(&self) -> &Store {
        self.store.store()
    }

    /// Returns the position the next event of `context` gets, which the database says and not a
    /// replica.
    async fn head(&self, context: &str) -> Result<i64, Status> {
        self.store().next_position(context).await.map_err(status)
    }

    async fn stored(&self, context: &str, name: &str) -> Result<Option<Stored>, Status> {
        stored(self.store(), context, name).await
    }

    /// Returns the position a request asks for, if the context has come that far. One beyond the
    /// head would have every event up to there passed over.
    async fn position(&self, context: &str, next: Option<i64>) -> Result<i64, Status> {
        let Some(next) = next.filter(|next| *next >= 0) else {
            return Err(Status::invalid_argument("`next` is not given, or is below 0"));
        };
        let head = self.head(context).await?;
        if next > head {
            return Err(Status::out_of_range(format!(
                "`next` is {next}, beyond the head {head}"
            )));
        }
        Ok(next)
    }

    /// Refuses a number of segments that a subscription in `order` cannot have, or this server
    /// does not allow.
    fn check_segments(&self, segments: i32, order: &Order) -> Result<(), Status> {
        let count = usize::try_from(segments).unwrap_or(0);
        if count == 0 {
            return Err(Status::invalid_argument("a subscription needs a segment or more"));
        }
        if *order == Order::Everything && count > 1 {
            return Err(Status::invalid_argument(
                "a subscription that keeps everything in order has one segment",
            ));
        }
        if count > self.limits.segments {
            return Err(Status::resource_exhausted(format!(
                "a subscription may have {} segments, not {segments}",
                self.limits.segments
            )));
        }
        Ok(())
    }
}

impl Stored {
    /// Returns the subscription, whose name is `name`, as it is replied.
    fn shown(self, name: String) -> Result<Subscription, Status> {
        let (criteria, order) = Settings::stored(&self.selection)?.shown();
        let segments = self.segments.into_iter().map(|segment| Segment {
            segment: segment.segment,
            next: segment.position + 1,
            consumer: segment.client_id,
            failure: segment.error,
        });
        Ok(Subscription {
            name,
            criteria: Some(criteria),
            order: Some(order),
            version: version(&self.selection),
            segments: segments.collect(),
        })
    }
}

/// Returns the subscription `name`, if there is one.
///
/// # Errors
///
/// Fails if a persistent stream of another protocol has the name.
async fn stored(store: &Store, context: &str, name: &str) -> Result<Option<Stored>, Status> {
    let streams = store.streams(context).await.map_err(status)?;
    let found = streams.into_iter().find(|(definition, _)| definition.stream_id == name);
    let Some((definition, segments)) = found else {
        // The store finds none in a context there is none of either.
        store.next_position(context).await.map_err(status)?;
        return Ok(None);
    };
    let Some(selection) = definition.selection else {
        return Err(Status::failed_precondition(format!(
            "{name} is a persistent stream of another protocol, not a subscription"
        )));
    };
    Ok(Some(Stored { selection, segments }))
}

/// Refuses a name that no subscription has.
fn check_name(name: &str) -> Result<(), Status> {
    if name.is_empty() || name.len() > LONGEST_NAME || name.contains('\0') {
        return Err(Status::invalid_argument(format!(
            "the name of a subscription has no byte, more than {LONGEST_NAME}, or a null character"
        )));
    }
    Ok(())
}
