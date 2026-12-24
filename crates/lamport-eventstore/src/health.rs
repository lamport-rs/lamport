//! The health of a node: whether it can serve its clients, and which checks decide it.
//!
//! As Temporal's deep health check does, a node's health is a list of checks. Each says
//! whether one thing the node depends on is serving, and is either enforced, deciding
//! whether the node serves, or reported only. The node serves if every enforced check does.
//!
//! What each check comes down to is decided without I/O, by the functions below that take
//! what was observed; [`Health::check`] only gathers the observations.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use lamport_persistence::Result;

use crate::{EventStore, Leaders, Subscription};

/// How long the database and the replica have to answer a ping.
const PING_TIMEOUT: Duration = Duration::from_secs(2);

/// How long after its last interruption the change subscription still counts as
/// interrupted. While the database cannot be reached the subscription is interrupted again
/// and again; once it has reconnected nothing more is heard of it, so a quiet stretch this
/// long is what tells that it is back.
const INTERRUPTION_GRACE: Duration = Duration::from_secs(10);

/// How long since its last refresh the node's registration still counts: three heartbeats.
/// The other nodes see the node as gone soon after.
const REGISTRATION_GRACE: Duration = Duration::from_secs(6);

/// Whether something serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// It serves.
    Serving,
    /// It does not.
    NotServing,
}

impl State {
    /// Returns the state's name as the gRPC health protocol spells it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Serving => "SERVING",
            Self::NotServing => "NOT_SERVING",
        }
    }

    fn of(serving: bool) -> Self {
        if serving { Self::Serving } else { Self::NotServing }
    }
}

/// One thing a node depends on, and whether it serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    /// What is checked.
    pub name: &'static str,
    /// Whether it serves.
    pub state: State,
    /// Whether the node serves only if this does. A check that is not enforced is reported
    /// only.
    pub enforced: bool,
    /// What was found, for a person to read.
    pub detail: String,
}

/// The health of a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// Whether the node serves: whether every enforced check does.
    pub state: State,
    /// Every check, in a fixed order.
    pub checks: Vec<Check>,
}

impl Report {
    fn of(checks: Vec<Check>) -> Self {
        let serving = checks
            .iter()
            .all(|check| !check.enforced || check.state == State::Serving);
        Self {
            state: State::of(serving),
            checks,
        }
    }
}

/// Checks the health of this node.
#[derive(Debug)]
pub struct Health {
    events: Arc<EventStore>,
    leaders: Arc<Leaders>,
    stopping: AtomicBool,
}

impl Health {
    /// Creates the health of the node that `events` and `leaders` belong to.
    #[must_use]
    pub fn new(events: Arc<EventStore>, leaders: Arc<Leaders>) -> Self {
        Self {
            events,
            leaders,
            stopping: AtomicBool::new(false),
        }
    }

    /// Records that the node is stopping. From now on it does not serve, so that those who
    /// route to it turn elsewhere before it stops taking calls.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Relaxed);
    }

    /// Checks everything the node depends on and reports whether it serves.
    pub async fn check(&self) -> Report {
        let store = self.events.store();
        let (database, replica) = tokio::join!(timed(store.ping()), async {
            let started = Instant::now();
            match tokio::time::timeout(PING_TIMEOUT, store.ping_replica()).await {
                Ok(None) => None,
                Ok(Some(answer)) => Some(Ping::Answered(answer, started.elapsed())),
                Err(_) => Some(Ping::Unanswered),
            }
        },);
        let mut checks = vec![
            lifecycle(self.stopping.load(Ordering::Relaxed)),
            pinged("database", &database),
        ];
        if let Some(replica) = replica {
            checks.push(pinged("replica", &replica));
        }
        checks.push(changes(self.events.subscription()));
        checks.push(registration(self.events.since_registered()));
        checks.push(leader_session(self.leaders.session_open()));
        Report::of(checks)
    }
}

/// What came of a ping.
#[derive(Debug)]
enum Ping {
    /// The database answered, with this, after this long.
    Answered(Result<()>, Duration),
    /// It did not answer within [`PING_TIMEOUT`].
    Unanswered,
}

async fn timed(ping: impl Future<Output = Result<()>>) -> Ping {
    let started = Instant::now();
    match tokio::time::timeout(PING_TIMEOUT, ping).await {
        Ok(answer) => Ping::Answered(answer, started.elapsed()),
        Err(_) => Ping::Unanswered,
    }
}

/// Whether the node is still taking calls or is stopping.
fn lifecycle(stopping: bool) -> Check {
    Check {
        name: "node",
        state: State::of(!stopping),
        enforced: true,
        detail: if stopping { "stopping" } else { "running" }.to_owned(),
    }
}

/// Whether a database answered its ping in time.
fn pinged(name: &'static str, ping: &Ping) -> Check {
    let (state, detail) = match ping {
        Ping::Answered(Ok(()), took) => (State::Serving, format!("answered in {} ms", took.as_millis())),
        Ping::Answered(Err(error), _) => (State::NotServing, error.to_string()),
        Ping::Unanswered => (
            State::NotServing,
            format!("did not answer within {} s", PING_TIMEOUT.as_secs()),
        ),
    };
    Check {
        name,
        state,
        enforced: true,
        detail,
    }
}

/// Whether the node hears the changes made on other nodes, which wake its streams.
fn changes(subscription: Subscription) -> Check {
    let (state, detail) = match subscription {
        Subscription::Listening => (State::Serving, "listening".to_owned()),
        Subscription::Interrupted(since) if since >= INTERRUPTION_GRACE => (
            State::Serving,
            format!("listening again since an interruption {} s ago", since.as_secs()),
        ),
        Subscription::Interrupted(since) => (State::NotServing, format!("interrupted {} s ago", since.as_secs())),
        Subscription::Absent => (State::NotServing, "not subscribed".to_owned()),
    };
    Check {
        name: "changes",
        state,
        enforced: true,
        detail,
    }
}

/// Whether the node's registration is fresh, which is how the other nodes and clients
/// looking for a node know of it.
fn registration(since: Option<Duration>) -> Check {
    let (state, detail) = match since {
        Some(since) if since <= REGISTRATION_GRACE => (State::Serving, format!("refreshed {} s ago", since.as_secs())),
        Some(since) => (State::NotServing, format!("last refreshed {} s ago", since.as_secs())),
        None => (State::NotServing, "not registered yet".to_owned()),
    };
    Check {
        name: "registration",
        state,
        enforced: true,
        detail,
    }
}

/// Whether the node holds a leader session. Reported only: without one the node leads
/// nothing, but it still serves reads and sends writes on to the nodes that lead.
fn leader_session(open: bool) -> Check {
    Check {
        name: "leader_session",
        state: State::of(open),
        enforced: false,
        detail: if open {
            "open"
        } else {
            "closed: this node leads no replication group"
        }
        .to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_serves_only_if_every_enforced_check_does() {
        let serving = Report::of(vec![
            lifecycle(false),
            registration(Some(Duration::ZERO)),
            leader_session(false),
        ]);
        assert_eq!(
            serving.state,
            State::Serving,
            "a failing check that is not enforced is only reported"
        );

        let stopping = Report::of(vec![lifecycle(true), registration(Some(Duration::ZERO))]);
        assert_eq!(stopping.state, State::NotServing);
    }

    #[test]
    fn a_database_serves_if_it_answers_in_time() {
        let answered = pinged("database", &Ping::Answered(Ok(()), Duration::from_millis(3)));
        assert_eq!(
            (answered.state, answered.detail.as_str()),
            (State::Serving, "answered in 3 ms")
        );
        assert_eq!(pinged("database", &Ping::Unanswered).state, State::NotServing);
    }

    #[test]
    fn the_change_subscription_serves_once_it_has_been_quiet_for_a_while() {
        assert_eq!(changes(Subscription::Listening).state, State::Serving);
        assert_eq!(changes(Subscription::Absent).state, State::NotServing);
        assert_eq!(
            changes(Subscription::Interrupted(Duration::from_secs(1))).state,
            State::NotServing,
            "a recent interruption may well go on"
        );
        assert_eq!(
            changes(Subscription::Interrupted(INTERRUPTION_GRACE)).state,
            State::Serving,
            "a subscription not interrupted again has reconnected"
        );
    }

    #[test]
    fn a_registration_serves_while_it_is_fresh() {
        assert_eq!(registration(Some(Duration::from_secs(1))).state, State::Serving);
        assert_eq!(registration(Some(Duration::from_secs(30))).state, State::NotServing);
        assert_eq!(registration(None).state, State::NotServing);
    }
}
