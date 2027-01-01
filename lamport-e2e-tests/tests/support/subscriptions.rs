//! The client that manages subscriptions.

use futures_util::TryStreamExt as _;
use lamport_frontend::proto::events::Criterion;
use lamport_frontend::proto::subscriptions::order::By;
use lamport_frontend::proto::subscriptions::subscriptions_service_client::SubscriptionsServiceClient;
use lamport_frontend::proto::subscriptions::{
    ChangeRequest, CreateRequest, Criteria, DeleteRequest, Everything, ListRequest, Order, PauseRequest, ResetRequest,
    ResumeRequest, Subscription, change_response, create_response,
};
use tonic::{IntoRequest, Status};

use super::events::criterion;
use super::{InDefault, Node, channel, in_default};

pub type Subscriptions = SubscriptionsServiceClient<InDefault>;

pub async fn subscriptions(node: &Node) -> Subscriptions {
    Subscriptions::new(in_default(channel(node.address).await))
}

pub fn by_tag(key: &[u8]) -> Order {
    Order {
        by: Some(By::Tag(key.to_vec())),
    }
}

pub fn everything() -> Order {
    Order {
        by: Some(By::Everything(Everything {})),
    }
}

pub fn any(criteria: &[Criterion]) -> Criteria {
    Criteria { any: criteria.to_vec() }
}

/// A subscription to the events `Placed`, in the sequence of each order, with two segments.
pub fn placed(name: &str) -> CreateRequest {
    CreateRequest {
        name: name.to_owned(),
        criteria: Some(any(&[criterion(&["Placed"], None)])),
        order: Some(by_tag(b"order")),
        segments: 2,
        next: Some(0),
    }
}

pub async fn create(
    client: &mut Subscriptions,
    request: impl IntoRequest<CreateRequest>,
) -> Result<(create_response::Outcome, Subscription), Status> {
    let response = client.create(request).await?.into_inner();
    let subscription = response.subscription.clone().expect("it is always set");
    Ok((response.outcome(), subscription))
}

pub async fn change(
    client: &mut Subscriptions,
    request: impl IntoRequest<ChangeRequest>,
) -> Result<(change_response::Outcome, Option<Subscription>), Status> {
    let response = client.change(request).await?.into_inner();
    Ok((response.outcome(), response.subscription))
}

pub async fn reset(client: &mut Subscriptions, name: &str, next: impl Into<Option<i64>>) -> Result<bool, Status> {
    let request = ResetRequest {
        name: name.to_owned(),
        next: next.into(),
    };
    Ok(client.reset(request).await?.into_inner().reset)
}

pub async fn pause(client: &mut Subscriptions, name: &str) -> Result<bool, Status> {
    let request = PauseRequest { name: name.to_owned() };
    Ok(client.pause(request).await?.into_inner().paused)
}

pub async fn resume(client: &mut Subscriptions, name: &str) -> Result<bool, Status> {
    let request = ResumeRequest { name: name.to_owned() };
    Ok(client.resume(request).await?.into_inner().resumed)
}

pub async fn remove(client: &mut Subscriptions, name: &str) -> Result<bool, Status> {
    let request = DeleteRequest { name: name.to_owned() };
    Ok(client.delete(request).await?.into_inner().deleted)
}

pub async fn list(client: &mut Subscriptions) -> Result<Vec<Subscription>, Status> {
    let responses = client.list(ListRequest {}).await?.into_inner();
    let listed = responses.map_ok(|response| response.subscription.expect("each response has one"));
    listed.try_collect().await
}

pub fn nexts(subscription: &Subscription) -> Vec<i64> {
    subscription.segments.iter().map(|segment| segment.next).collect()
}
