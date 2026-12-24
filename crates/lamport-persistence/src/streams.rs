//! Persistent streams: subscriptions whose per-segment progress is stored, and whose
//! segments are divided among the connections that consume them.

/// Seconds without a refresh after which a connection is considered gone.
///
/// Connections refresh every couple of seconds, so this tolerates a few missed refreshes
/// without leaving the segments of a crashed node unconsumed for long.
pub(crate) const CONNECTION_TIMEOUT_SECONDS: f64 = 10.0;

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

/// A segment a connection has just been given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claimed {
    /// Number of the segment.
    pub segment: i32,
    /// Token of the last confirmed event, or -1 if none.
    pub position: i64,
    /// Events up to this token are replays of an earlier delivery.
    pub replay_until: i64,
    /// Number of times the segment has been reset.
    pub epoch: i64,
}

/// The segments a connection holds after its share was recomputed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Assignment {
    /// Every segment the connection now holds.
    pub held: Vec<Claimed>,
}

/// Returns the name of a stream in its context, as notifications and errors give it.
pub(crate) fn stream_key(context: &str, stream_id: &str) -> String {
    format!("{context}/{stream_id}")
}

/// Returns how many of `segments` the connection `connection` is to hold among the live
/// `connections`, ordered by identifier: an equal share each, the first ones taking the
/// remainder.
pub(crate) fn share(segments: i32, connections: &[String], connection: &str) -> i64 {
    let count = i32::try_from(connections.len()).unwrap_or(i32::MAX).max(1);
    let rank = i32::try_from(connections.iter().position(|id| id == connection).unwrap_or(0)).unwrap_or(i32::MAX);
    i64::from(segments / count + i32::from(rank < segments % count))
}

#[cfg(test)]
mod tests {
    use super::share;

    #[test]
    fn the_first_connections_take_the_remainder() {
        let connections = ["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let shares: Vec<i64> = ["a", "b", "c"]
            .iter()
            .map(|connection| share(5, &connections, connection))
            .collect();
        assert_eq!(shares, [2, 2, 1]);
        assert_eq!(share(5, &[], "a"), 5);
    }
}
