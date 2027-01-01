//! Subscriptions, whose positions the store keeps.

/// A subscription as it is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    /// The criteria and the order in their stored form, which is opaque to the store.
    pub selection: Vec<u8>,
    /// Whether the delivery is stopped.
    pub paused: bool,
    /// The segments, in the order of their numbers, which start at 0.
    pub segments: Vec<Segment>,
}

/// A part of the events of a subscription, with a position of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    /// Every event of the segment below this position is done.
    pub position: i64,
    /// Why a consumer can't handle the next event. Empty if it can.
    pub failure: String,
}

/// A subscription to create.
#[derive(Debug, Clone, Copy)]
pub struct NewSubscription<'a> {
    /// The name, unique in the context.
    pub name: &'a str,
    /// The criteria and the order, as in [`Subscription`].
    pub selection: &'a [u8],
    /// Number of segments, at least 1.
    pub segments: i32,
    /// The position of every segment.
    pub position: i64,
}

/// A change of a subscription.
#[derive(Debug, Clone, Copy)]
pub struct SubscriptionChange<'a> {
    /// The selection that the change is based on. Nothing is changed if the subscription has another one.
    pub expected: &'a [u8],
    /// The new selection. The segments keep their positions.
    pub selection: &'a [u8],
    /// The new number of segments, at least 1. With another number than before, all segments start at the lowest
    /// position of the old ones, without a failure.
    pub segments: Option<i32>,
}
