//! Persistent streams: subscriptions whose per-segment progress is stored, and whose
//! segments are divided among the connections that consume them.

use std::time::Duration;

use crate::{Error, Result};

/// Seconds without a refresh after which a connection is considered gone.
///
/// Connections refresh every couple of seconds, so this tolerates a few missed refreshes
/// without leaving the segments of a crashed node unconsumed for long.
pub(crate) const CONNECTION_TIMEOUT_SECONDS: f64 = 10.0;

/// Seconds without a refresh after which a connection that is there again counts as having
/// been away, more than two refreshes.
///
/// What kept it from refreshing may have kept the others as well, as a database that was away
/// does. So it takes nobody for gone until it refreshed for [`CONNECTION_TIMEOUT_SECONDS`]
/// without such a gap, in which the others are back too.
pub(crate) const CONNECTION_GAP_SECONDS: f64 = 5.0;

/// How long a connection keeps a segment it was told to give up, while its client still has
/// events of it that it did not confirm.
///
/// Nobody is sent the segment's events in that time, so it is a limit for clients that never
/// say they are done, and long enough for a handler at work.
pub const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// The definition of a persistent stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamDefinition {
    /// Identifier of the stream, unique within its context.
    pub stream_id: String,
    /// Display name of the stream.
    pub name: String,
    /// Number of segments the events are divided over.
    pub segments: i32,
    /// Name of the policy that decides which events must stay in order.
    pub policy: String,
    /// Parameters of the policy.
    pub policy_parameters: Vec<String>,
    /// Expression selecting the events the stream delivers. Empty selects all.
    pub filter: String,
    /// What a subscription of Lamport's own protocol selects and keeps in order, in the form
    /// its frontend gave it: the same bytes are the same selection. Its filter is a text for
    /// people then, and says nothing about the events.
    pub selection: Option<Vec<u8>>,
}

/// Another selection for a subscription of Lamport's own protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SelectionChange<'a> {
    /// The selection the change was decided on.
    pub expected: &'a [u8],
    /// The selection from now on.
    pub selection: &'a [u8],
    /// The text for people that goes with it.
    pub filter: &'a str,
    /// Number of segments from now on, if it is to change.
    pub segments: Option<i32>,
}

/// Progress of one segment of a persistent stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentStatus {
    /// Number of the segment.
    pub segment: i32,
    /// Token of the last confirmed event, or -1 if none.
    pub position: i64,
    /// Client consuming the segment, or empty if there is none.
    pub client_id: String,
    /// Last error the consumer reported for the segment, or empty.
    pub error: String,
}

/// How far a connection read a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadTo {
    /// Number of the segment.
    pub segment: i32,
    /// Number of the delivery it was read for ([`Claimed::epoch`]).
    pub epoch: i64,
    /// Token of the last event that was read.
    pub token: i64,
}

/// A segment a connection has just been given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claimed {
    /// Number of the segment.
    pub segment: i32,
    /// Token of the last confirmed event, or -1 if none.
    pub position: i64,
    /// Events up to this token are replays of an earlier delivery.
    pub replay_until: i64,
    /// Number of the segment's delivery: another one begins with a reset, with a new division
    /// or selection of the stream, and when an owner that never said it was done lost the segment.
    pub epoch: i64,
}

impl Claimed {
    /// The first segment of a new stream that starts after `position`.
    pub(crate) const fn first(position: i64) -> Self {
        Self {
            segment: 0,
            position,
            replay_until: -1,
            epoch: 0,
        }
    }
}

/// The segments a connection holds after its share was recomputed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Assignment {
    /// Number of segments the events of the stream are divided over.
    pub segments: i32,
    /// The selection of the stream ([`StreamDefinition::selection`]) that the segments are held
    /// under.
    pub selection: Option<Vec<u8>>,
    /// What tells the stream from every other there was, one deleted under its name included.
    pub incarnation: i64,
    /// How often the stream was reset.
    pub resets: i64,
    /// Every segment the connection now holds, without those it is to give up.
    pub held: Vec<Claimed>,
}

/// Returns what tells a new stream from every other there was: random, as a count kept in the
/// database would go back with it.
pub(crate) fn new_incarnation() -> i64 {
    uuid::Uuid::new_v4().as_u64_pair().0.cast_signed()
}

/// Returns the name of a stream in its context, as notifications and errors give it.
pub(crate) fn stream_key(context: &str, stream_id: &str) -> String {
    format!("{context}/{stream_id}")
}

/// Refuses to have a stream with a selection start after `position` in a context whose next
/// event gets the position `head`, if there is no such event.
///
/// What the caller looked up before may be of another context of the name by now.
pub(crate) fn check_start(selection: Option<&[u8]>, position: i64, head: i64) -> Result<()> {
    if selection.is_some() && position >= head {
        return Err(Error::StartAhead {
            next: position + 1,
            head,
        });
    }
    Ok(())
}

/// Returns how many of `segments` the connection `connection` is to hold among the live
/// `connections` that serve the stream, ordered by identifier: an equal share each, the first
/// ones taking the remainder. One that is not among them is to hold none.
pub(crate) fn share(segments: i32, connections: &[String], connection: &str) -> i64 {
    let Some(rank) = connections.iter().position(|id| id == connection) else {
        return 0;
    };
    let count = i32::try_from(connections.len()).unwrap_or(i32::MAX).max(1);
    let rank = i32::try_from(rank).unwrap_or(i32::MAX);
    i64::from(segments / count + i32::from(rank < segments % count))
}

/// The segments a connection gives up, by when others may have them.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct GivenUp {
    /// Those whose client is done with them: at once.
    pub(crate) free: Vec<i32>,
    /// Those whose client still has events of them: once it is done.
    pub(crate) closing: Vec<i32>,
}

/// Returns what a connection that holds the segments `held`, in order, gives up to have no
/// more than `share`: the highest ones.
pub(crate) fn give_up(held: &[i32], share: i64, unconfirmed: &[i32]) -> GivenUp {
    let kept = usize::try_from(share).unwrap_or(0).min(held.len());
    let (closing, free) = held[kept..].iter().partition(|segment| unconfirmed.contains(segment));
    GivenUp { free, closing }
}

/// Returns what of `read` was read up to an event that a context does not have, whose next
/// event gets the position `head`.
pub(crate) fn read_past(read: &[ReadTo], head: i64) -> Vec<ReadTo> {
    read.iter().filter(|read| read.token >= head).copied().collect()
}

#[cfg(test)]
mod tests {
    use super::{GivenUp, ReadTo, give_up, read_past, share};

    #[test]
    fn a_segment_is_read_past_the_events_there_are_if_its_last_one_is_not_there() {
        let to = |segment, token| ReadTo {
            segment,
            epoch: 0,
            token,
        };
        assert_eq!(read_past(&[to(0, 4), to(1, 5), to(2, 9)], 5), [to(1, 5), to(2, 9)]);
        assert_eq!(read_past(&[to(0, 0)], 0), [to(0, 0)]);
        assert_eq!(read_past(&[], 0), []);
    }

    #[test]
    fn the_highest_segments_are_given_up_and_wait_for_a_client_at_work() {
        let given_up = |share, unconfirmed: &[i32]| {
            let GivenUp { free, closing } = give_up(&[1, 3, 4, 7], share, unconfirmed);
            (free, closing)
        };
        assert_eq!(given_up(2, &[]), (vec![4, 7], vec![]));
        assert_eq!(given_up(2, &[1, 7]), (vec![4], vec![7]));
        assert_eq!(given_up(0, &[1]), (vec![3, 4, 7], vec![1]));
        assert_eq!(given_up(4, &[1]), (vec![], vec![]));
        assert_eq!(given_up(9, &[1]), (vec![], vec![]));
    }

    #[test]
    fn the_first_connections_take_the_remainder() {
        let connections = ["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let shares: Vec<i64> = ["a", "b", "c"]
            .iter()
            .map(|connection| share(5, &connections, connection))
            .collect();
        assert_eq!(shares, [2, 2, 1]);
        assert_eq!(share(5, &connections, "d"), 0);
    }
}
