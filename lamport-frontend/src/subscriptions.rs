//! The service that manages subscriptions.

use std::sync::Arc;

use futures_util::StreamExt as _;
use futures_util::stream::{Empty, empty, try_unfold};
use lamport_eventstore::EventStore;
use lamport_eventstore::record::{Selection, selection};
use lamport_persistence::{self as persistence, NewSubscription, SubscriptionChange};
use prost::Message as _;
use tokio_util::task::TaskTracker;
use tonic::{Request, Response, Status};

use crate::append::EventLimits;
use crate::events::apart;
use crate::failure::{invalid, storage, too_large};
use crate::proto::common::ErrorReason;
use crate::proto::subscriptions::subscriptions_service_server::SubscriptionsService;
use crate::proto::subscriptions::{
    ChangeRequest, ChangeResponse, CreateRequest, CreateResponse, DeleteRequest, DeleteResponse, ListRequest,
    ListResponse, PauseRequest, PauseResponse, ResetRequest, ResetResponse, ResumeRequest, ResumeResponse, Segment,
    Subscription, change_response, create_response,
};
use crate::request;
use crate::selection::{self as stored, version};
use crate::send::{Sending, respond, respond_once};

/// Size of the name of a subscription.
const MAX_NAME_BYTES: usize = 255;

/// The service `lamport.subscriptions.v1.SubscriptionsService`.
pub(crate) struct Service {
    pub(crate) events: Arc<EventStore>,
    pub(crate) sending: Arc<Sending>,
    pub(crate) limits: EventLimits,
    /// The calls that a stop waits for.
    pub(crate) running: TaskTracker,
}

#[tonic::async_trait]
impl SubscriptionsService for Service {
    type ListStream = Empty<Result<ListResponse, Status>>;

    async fn create(&self, request: Request<CreateRequest>) -> Result<Response<CreateResponse>, Status> {
        use create_response::Outcome;

        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let request = request.into_inner();
        check_name(&request.name)?;
        let order = stored::order(request.order)?;
        self.check_segments(request.segments)?;
        check_order(&order, request.segments)?;
        let position = position(request.next)?;
        let criteria = request.criteria.unwrap_or_default();
        self.limits.check_criteria(&criteria.any)?;
        let selection = Selection {
            criteria: stored::criteria(criteria)?,
            order: Some(order),
        };
        let selection = selection.encode_to_vec();
        let new = NewSubscription {
            name: &request.name,
            selection: &selection,
            segments: request.segments,
            position,
        };
        let created = self.events.store().create_subscription(&context, new).await;
        let (created, subscription) = created.map_err(storage)?;
        let outcome = if created {
            Outcome::Created
        } else if subscription.selection == selection {
            Outcome::Same
        } else {
            Outcome::Different
        };
        let response = CreateResponse {
            outcome: outcome.into(),
            subscription: Some(shown(request.name, subscription)?),
        };
        Ok(respond_once(&self.sending, response, running))
    }

    async fn change(&self, request: Request<ChangeRequest>) -> Result<Response<ChangeResponse>, Status> {
        use change_response::Outcome;

        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let request = request.into_inner();
        let name = request.name.clone();
        let (outcome, subscription) = match self.changed(&context, request).await? {
            Some((true, subscription)) => (Outcome::Changed, Some(subscription)),
            Some((false, subscription)) => (Outcome::Different, Some(subscription)),
            None => (Outcome::Missing, None),
        };
        let subscription = subscription.map(|subscription| shown(name, subscription));
        let response = ChangeResponse {
            outcome: outcome.into(),
            subscription: subscription.transpose()?,
        };
        Ok(respond_once(&self.sending, response, running))
    }

    async fn reset(&self, request: Request<ResetRequest>) -> Result<Response<ResetResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let ResetRequest { name, next } = request.into_inner();
        check_name(&name)?;
        let position = position(next)?;
        let reset = self.events.store().reset_subscription(&context, &name, position).await;
        let reset = reset.map_err(storage)?;
        Ok(respond_once(&self.sending, ResetResponse { reset }, running))
    }

    async fn pause(&self, request: Request<PauseRequest>) -> Result<Response<PauseResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let PauseRequest { name } = request.into_inner();
        check_name(&name)?;
        let paused = self.events.store().pause_subscription(&context, &name, true).await;
        let paused = paused.map_err(storage)?;
        Ok(respond_once(&self.sending, PauseResponse { paused }, running))
    }

    async fn resume(&self, request: Request<ResumeRequest>) -> Result<Response<ResumeResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let ResumeRequest { name } = request.into_inner();
        check_name(&name)?;
        let resumed = self.events.store().pause_subscription(&context, &name, false).await;
        let resumed = resumed.map_err(storage)?;
        Ok(respond_once(&self.sending, ResumeResponse { resumed }, running))
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<DeleteResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let DeleteRequest { name } = request.into_inner();
        check_name(&name)?;
        let deleted = self.events.store().delete_subscription(&context, &name).await;
        let deleted = deleted.map_err(storage)?;
        Ok(respond_once(&self.sending, DeleteResponse { deleted }, running))
    }

    async fn list(&self, request: Request<ListRequest>) -> Result<Response<Self::ListStream>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let names = self.events.store().subscriptions(&context).await.map_err(storage)?;
        let events = Arc::clone(&self.events);
        let listed = try_unfold(names.into_iter(), move |names| {
            next_subscription(Arc::clone(&events), context.clone(), names)
        });
        // The call is running until the client has read the last response.
        let listed = Box::pin(listed.inspect(move |_response| _ = &running));
        Ok(respond(&self.sending, ErrorReason::LeftUnread, empty(), listed))
    }
}

/// Reads the next of the subscriptions `names` that still exists.
async fn next_subscription(
    events: Arc<EventStore>,
    context: String,
    mut names: std::vec::IntoIter<String>,
) -> Result<Option<(ListResponse, std::vec::IntoIter<String>)>, Status> {
    // As for a read, so that only one waits for the client.
    tokio::task::yield_now().await;
    apart(async move {
        while let Some(name) = names.next() {
            let found = events.store().subscription(&context, &name).await.map_err(storage)?;
            if let Some(subscription) = found {
                let subscription = Some(shown(name, subscription)?);
                return Ok(Some((ListResponse { subscription }, names)));
            }
        }
        Ok(None)
    })
    .await?
}

impl Service {
    /// Makes the change of `request`, as [`persistence::Store::change_subscription`] does.
    async fn changed(
        &self,
        context: &str,
        request: ChangeRequest,
    ) -> Result<Option<(bool, persistence::Subscription)>, Status> {
        let ChangeRequest {
            name,
            version: based_on,
            criteria,
            segments,
        } = request;
        check_name(&name)?;
        if based_on.is_empty() {
            return Err(invalid("`version` is missing"));
        }
        if criteria.is_none() && segments.is_none() {
            return Err(invalid("a change needs `criteria` or `segments`"));
        }
        segments.map_or(Ok(()), |segments| self.check_segments(segments))?;
        let criteria = criteria.map(|criteria| {
            self.limits.check_criteria(&criteria.any)?;
            stored::criteria(criteria)
        });
        let criteria = criteria.transpose()?;

        let store = self.events.store();
        let Some(current) = store.subscription(context, &name).await.map_err(storage)? else {
            return Ok(None);
        };
        if version(&current.selection) != based_on {
            return Ok(Some((false, current)));
        }
        let mut selection = stored::decode(&current.selection)?;
        if let (Some(order), Some(segments)) = (&selection.order, segments) {
            check_order(order, segments)?;
        }
        if let Some(criteria) = criteria {
            selection.criteria = criteria;
        }
        let change = SubscriptionChange {
            expected: &current.selection,
            selection: &selection.encode_to_vec(),
            segments,
        };
        store.change_subscription(context, &name, change).await.map_err(storage)
    }

    fn check_segments(&self, segments: i32) -> Result<(), Status> {
        let limit = self.limits.segments;
        match usize::try_from(segments) {
            Err(_) | Ok(0) => Err(invalid("`segments` must be at least 1")),
            Ok(segments) if segments > limit => Err(too_large(format!("a subscription has at most {limit} segments"))),
            Ok(_) => Ok(()),
        }
    }
}

/// Checks that a subscription in this order can have `segments`.
fn check_order(order: &selection::Order, segments: i32) -> Result<(), Status> {
    if matches!(order, selection::Order::Everything(_)) && segments > 1 {
        return Err(invalid("a subscription with the order of all events has one segment"));
    }
    Ok(())
}

fn check_name(name: &str) -> Result<(), Status> {
    if !(1..=MAX_NAME_BYTES).contains(&name.len()) || name.contains('\0') {
        return Err(invalid(format!(
            "the name of a subscription has 1 to {MAX_NAME_BYTES} bytes and no null character"
        )));
    }
    Ok(())
}

fn position(next: Option<i64>) -> Result<i64, Status> {
    next.filter(|next| *next >= 0)
        .ok_or_else(|| invalid("`next` is required and must be at least 0"))
}

/// Returns the stored subscription `name` as a client receives it.
fn shown(name: String, subscription: persistence::Subscription) -> Result<Subscription, Status> {
    let version = version(&subscription.selection);
    let (criteria, order) = stored::shown(stored::decode(&subscription.selection)?);
    let segments = (0..).zip(subscription.segments).map(|(segment, stored)| Segment {
        segment,
        next: stored.position,
        failure: stored.failure,
    });
    Ok(Subscription {
        name,
        criteria: Some(criteria),
        order: Some(order),
        version,
        segments: segments.collect(),
        paused: subscription.paused,
    })
}
