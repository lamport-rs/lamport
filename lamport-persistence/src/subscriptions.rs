//! Subscriptions, whose positions the store keeps.

/// Selects the fields of [`Behind`] for every subscription, on each database. On PostgreSQL, a deleted context has no
/// name until its rows are removed.
pub(crate) const SELECT_BEHIND: &str = "SELECT c.name, s.name, g.segment, c.next_position - g.next_position \
     FROM contexts c \
     JOIN subscriptions s ON s.context_id = c.id \
     JOIN subscription_segments g ON g.context_id = s.context_id AND g.subscription_id = s.id \
     WHERE c.name IS NOT NULL";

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

/// A subscription between two changes after which earlier confirmations no longer count: a reset, another number of
/// segments, and another selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Generation {
    /// Identifier of the subscription. A later one with the same name has another.
    pub id: i64,
    /// Number of such changes.
    pub epoch: i64,
}

/// What the delivery of a subscription depends on, at one point in time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    /// Identifier of the context.
    pub context_id: i64,
    /// Head of the context.
    pub head: i64,
    /// What confirmations have to be for.
    pub generation: Generation,
    /// How often the subscription was reset.
    pub resets: i64,
    /// As in [`Subscription`].
    pub selection: Vec<u8>,
    /// As in [`Subscription`].
    pub paused: bool,
    /// The position of each segment.
    pub positions: Vec<i64>,
}

/// How far a segment of a subscription is behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Behind {
    /// The name of the context.
    pub context: String,
    /// The name of the subscription.
    pub subscription: String,
    /// The number of the segment.
    pub segment: i64,
    /// Number of positions from the position of the segment to the head of the context.
    pub events: i64,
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
