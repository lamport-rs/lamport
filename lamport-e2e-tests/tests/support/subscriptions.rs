//! The client that manages subscriptions, and consumes them.

use std::time::Duration;

use futures_util::{TryStreamExt as _, stream};
use lamport_frontend::proto::events::{Criterion, StoredEvent};
use lamport_frontend::proto::subscriptions::consume_request::Kind as Sent;
use lamport_frontend::proto::subscriptions::consume_response::Kind;
use lamport_frontend::proto::subscriptions::order::By;
use lamport_frontend::proto::subscriptions::subscriptions_service_client::SubscriptionsServiceClient;
use lamport_frontend::proto::subscriptions::{
    ChangeRequest, Confirm, ConsumeRequest, ConsumeResponse, CreateRequest, Criteria, DeleteRequest, Ended, Everything,
    Failed, Granted, ListRequest, Open, Order, PauseRequest, Release, ResetRequest, ResumeRequest, Subscription,
    change_response, closed, create_response, ended,
};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tonic::{Code, IntoRequest, Status, Streaming};

use super::events::criterion;
use super::{InDefault, Node, channel, in_default, reason, slow_channel, soon};

pub type Subscriptions = SubscriptionsServiceClient<InDefault>;

pub async fn subscriptions(node: &Node) -> Subscriptions {
    Subscriptions::new(in_default(channel(node.address).await))
}

/// A client whose calls receive 64 KiB until they are read.
pub async fn slow_subscriptions(node: &Node) -> Subscriptions {
    Subscriptions::new(in_default(slow_channel(node).await))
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

/// Returns the subscription `name`, which exists.
pub async fn listed(client: &mut Subscriptions, name: &str) -> Subscription {
    let listed = list(client).await.unwrap().into_iter();
    listed.into_iter().find(|listed| listed.name == name).unwrap()
}

/// Waits until the subscription `name` is as `expected`.
pub async fn becomes(client: &mut Subscriptions, name: &str, expected: impl Fn(&Subscription) -> bool) {
    soon(async {
        while !expected(&listed(client, name).await) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// The name of the consumer of each segment.
pub fn consumers(subscription: &Subscription) -> Vec<&str> {
    let segments = subscription.segments.iter();
    segments.map(|segment| segment.consumer.as_str()).collect()
}

/// Opens `subscription` under the name `consumer`.
pub fn opening(subscription: &Subscription, consumer: &str, window: i32) -> Open {
    Open {
        name: subscription.name.clone(),
        version: subscription.version.clone(),
        consumer: consumer.to_owned(),
        window,
        tags: false,
    }
}

pub fn confirm(grant: i64, next: impl Into<Option<i64>>) -> Sent {
    Sent::Confirm(Confirm {
        grant,
        next: next.into(),
    })
}

pub fn release(grant: i64) -> Sent {
    Sent::Release(Release { grant })
}

pub fn failed(grant: i64, failure: &str) -> Sent {
    Sent::Failed(Failed {
        grant,
        failure: failure.to_owned(),
    })
}

/// The stream of a consumer.
pub struct Consumer {
    /// Absent once the consumer has ended its side.
    said: Option<mpsc::Sender<ConsumeRequest>>,
    pub told: Streaming<ConsumeResponse>,
}

impl Consumer {
    /// Opens a stream whose first message is `first`.
    pub async fn sending(client: &Subscriptions, first: Option<Sent>) -> Result<Self, Status> {
        let (said, messages) = mpsc::channel(1_024);
        said.send(ConsumeRequest { kind: first }).await.unwrap();
        let messages = stream::unfold(messages, async |mut messages| Some((messages.recv().await?, messages)));
        let told = soon(client.clone().consume(messages)).await?.into_inner();
        Ok(Self { said: Some(said), told })
    }

    /// Opens `subscription` under the name `consumer`.
    pub async fn open(client: &Subscriptions, subscription: &Subscription, consumer: &str, window: i32) -> Self {
        Self::opened(client, opening(subscription, consumer, window)).await
    }

    pub async fn opened(client: &Subscriptions, open: Open) -> Self {
        let mut consumer = Self::sending(client, Some(Sent::Open(open))).await.unwrap();
        assert!(matches!(consumer.told().await, Kind::Opened(_)));
        consumer
    }

    pub async fn say(&self, kind: impl Into<Option<Sent>>) {
        let said = self.said.as_ref().expect("the consumer ended its side");
        let message = ConsumeRequest { kind: kind.into() };
        said.send(message).await.expect("the stream has ended");
    }

    /// Ends the side of the consumer.
    pub fn leave(&mut self) {
        self.said = None;
    }

    /// The next message.
    pub async fn told(&mut self) -> Kind {
        let message = soon(self.told.message()).await.unwrap();
        message.expect("the stream has ended").kind.unwrap()
    }

    pub async fn granted(&mut self) -> Granted {
        match self.told().await {
            Kind::Granted(granted) => granted,
            other => panic!("not a grant: {other:?}"),
        }
    }

    /// The next `count` events of `grant`.
    pub async fn received(&mut self, grant: i64, count: usize) -> Vec<StoredEvent> {
        let mut events = Vec::new();
        while events.len() < count {
            match self.told().await {
                Kind::Delivery(delivery) => {
                    assert_eq!(delivery.grant, grant);
                    events.extend(delivery.events);
                }
                other => panic!("not events: {other:?}"),
            }
        }
        assert_eq!(events.len(), count);
        events
    }

    pub async fn positions(&mut self, grant: i64, count: usize) -> Vec<i64> {
        let events = self.received(grant, count).await;
        events.iter().map(|event| event.position).collect()
    }

    /// Confirms the events of `grant` below `next`, and returns the position in the answer.
    pub async fn confirmed(&mut self, grant: i64, next: i64) -> i64 {
        self.say(confirm(grant, next)).await;
        self.answered(grant).await
    }

    /// The position in the next message, which answers a confirmation for `grant`.
    pub async fn answered(&mut self, grant: i64) -> i64 {
        match self.told().await {
            Kind::Confirmed(confirmed) => {
                assert_eq!(confirmed.grant, grant);
                confirmed.next
            }
            other => panic!("not a confirmation: {other:?}"),
        }
    }

    /// The grant that is being revoked, why, and for how long.
    pub async fn revoking(&mut self) -> (i64, ended::Reason, Duration) {
        match self.told().await {
            Kind::Revoking(revoking) => {
                let left = u64::try_from(revoking.left_ms).unwrap();
                (revoking.grant, revoking.reason(), Duration::from_millis(left))
            }
            other => panic!("not being revoked: {other:?}"),
        }
    }

    pub async fn ended(&mut self) -> (i64, ended::Reason) {
        match self.told().await {
            Kind::Ended(ended) => (ended.grant, Ended::reason(&ended)),
            other => panic!("not the end of a grant: {other:?}"),
        }
    }

    /// The reason in the next message, which has to be the last one.
    pub async fn closed(&mut self) -> closed::Reason {
        let reason = match self.told().await {
            Kind::Closed(closed) => closed.reason(),
            other => panic!("not closed: {other:?}"),
        };
        self.end().await.unwrap();
        reason
    }

    /// The end of the stream, which has to come next.
    pub async fn end(&mut self) -> Result<(), Status> {
        let message = soon(self.told.message()).await?;
        assert!(message.is_none(), "{message:?}");
        Ok(())
    }

    /// The code and the reason of the failure that has to come next.
    pub async fn failure(&mut self) -> (Code, String) {
        reason(&self.end().await.unwrap_err())
    }

    /// The code and the reason that the stream fails with, after the messages before it.
    pub async fn last_failure(&mut self) -> (Code, String) {
        loop {
            match soon(self.told.message()).await {
                Ok(message) => assert!(message.is_some(), "the stream ended with OK"),
                Err(status) => return reason(&status),
            }
        }
    }

    /// Checks that no message arrives for a while.
    pub async fn hears_nothing(&mut self) {
        let message = timeout(Duration::from_millis(200), self.told.message()).await;
        assert!(message.is_err(), "{message:?}");
    }
}
