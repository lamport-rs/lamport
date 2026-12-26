//! Which node leads a replication group: the lock that decides it and the registry that
//! records it.
//!
//! A replication group is a set of contexts that are led together. A node leads a group,
//! and with it every context in it, while it holds the group's lock. The locks are taken on
//! a [`LeaderSession`], which the node keeps for as long as it runs: when the session ends,
//! however it ends, its locks are gone and another node can take over.
//!
//! Taking the lock is followed by one transaction that starts the leader's term: it gives
//! the group a new epoch, records the leader in the registry, and writes the epoch to every
//! context of the group. A write carries the epoch of the term it was accepted under and is
//! refused if its context has moved on ([`Error::NotLeader`](crate::Error::NotLeader)),
//! which is what keeps a leader that lost its session without noticing from writing.
//!
//! One lock, one term, and one announcement per group: what an election costs does not
//! grow with the number of contexts in the group.

use std::collections::HashMap;

use async_trait::async_trait;

use crate::{NodeRecord, Result};

/// What the registry says about the leadership of one context, which is that of its
/// replication group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextLeader {
    /// Name of the context.
    pub context: String,
    /// Name of the replication group the context belongs to.
    pub group: String,
    /// Epoch of the group's current term. A later term has a higher epoch, unless the database
    /// went back in between, in a failover that lost its last commits or by a restore.
    pub epoch: i64,
    /// Name of the leading node, or `None` while the group has no leader.
    pub node: Option<String>,
    /// URL of the leader's gRPC services, or `None` while the group has no leader.
    pub endpoint: Option<String>,
}

/// What came of starting a term.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Term {
    /// It began, with this epoch.
    Begun(i64),
    /// There is no such group.
    NoGroup,
    /// A write in flight to one of the group's contexts kept it waiting for too long.
    /// Nothing has changed.
    Busy,
}

/// What an engine does for a leader session: hold the locks of groups, and start and end
/// terms. A session is used by one task at a time.
#[async_trait]
pub(crate) trait LeaderLocks: std::fmt::Debug + Send + Sync {
    /// Tells for each of `groups` whether no session holds its lock.
    async fn free(&mut self, groups: &[String]) -> Result<Vec<bool>>;

    /// Tells for each of `nodes` whether it has a leader session open.
    async fn present(&mut self, nodes: &[String]) -> Result<Vec<bool>>;

    /// Reads the registry: what it says of every context, or of the context `name` and those
    /// of the group `name`.
    async fn registry(&mut self, name: Option<&str>) -> Result<Vec<ContextLeader>>;

    /// Reads the nodes that are registered.
    async fn nodes(&mut self) -> Result<Vec<NodeRecord>>;

    /// Checks that the session still holds what it took.
    async fn check(&mut self) -> Result<()>;

    /// Takes the lock of `group` if no session holds it, and tells whether it did.
    async fn lock(&mut self, group: &str) -> Result<bool>;

    /// Releases the lock of `group`, which this session holds.
    async fn unlock(&mut self, group: &str) -> Result<()>;

    /// Starts a term of `node` for `group`, reachable at `endpoint`. Its epoch is written to
    /// every context of the group, after the writes in flight to them, which it does not wait
    /// for as long as the session may go unanswered.
    async fn begin_term(&mut self, group: &str, node: &str, endpoint: &str) -> Result<Term>;

    /// Ends the term with `epoch` of `group`, leaving the group without a leader, unless
    /// another term has begun since. Returns `false`, with nothing changed, if the writes in
    /// flight kept it waiting for too long.
    async fn end_term(&mut self, group: &str, epoch: i64) -> Result<bool>;

    /// Ends the session, which releases every lock it holds.
    async fn close(self: Box<Self>) -> Result<()>;
}

/// The session a node holds its group locks on.
///
/// The database ends a session that is not used for as long as it may go unanswered, so the
/// node has to use it more often than that: [`LeaderSession::check`] does.
///
/// Dropping the session ends it, which releases every lock it holds.
#[derive(Debug)]
pub struct LeaderSession {
    locks: Box<dyn LeaderLocks>,
    node: String,
    /// Every replication group this session leads, and the epoch of its term.
    held: HashMap<String, i64>,
}

impl LeaderSession {
    pub(crate) fn new(locks: Box<dyn LeaderLocks>, node: &str) -> Self {
        Self {
            locks,
            node: node.to_owned(),
            held: HashMap::new(),
        }
    }

    /// Returns whether this session holds the lock of `group`.
    #[must_use]
    pub fn leads(&self, group: &str) -> bool {
        self.held.contains_key(group)
    }

    /// Returns the replication groups whose lock this session holds.
    pub fn led(&self) -> impl Iterator<Item = &str> {
        self.held.keys().map(String::as_str)
    }

    /// Returns those of `groups` whose lock no session holds: the groups without a leader,
    /// which are the ones worth standing for.
    ///
    /// One look at the locks, however many groups there are. It also tells whether the
    /// session is still there.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails; the session should then be given up.
    pub async fn free<'a>(&mut self, groups: &'a [String]) -> Result<Vec<&'a str>> {
        let free = self.locks.free(groups).await?;
        Ok(groups
            .iter()
            .zip(free)
            .filter(|(_, free)| *free)
            .map(|(group, _)| group.as_str())
            .collect())
    }

    /// Returns those of `nodes` that have a leader session open: the nodes that can lead.
    ///
    /// A node can serve and be registered without one, and then takes no group it is left.
    /// A node whose session ended, however it ended, is not among them any more.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails; the session should then be given up.
    pub async fn present<'a>(&mut self, nodes: &'a [String]) -> Result<Vec<&'a str>> {
        let present = self.locks.present(nodes).await?;
        Ok(nodes
            .iter()
            .zip(present)
            .filter(|(_, present)| *present)
            .map(|(node, _)| node.as_str())
            .collect())
    }

    /// Reads from the registry who leads every context, as
    /// [`Store::context_leaders`](crate::Store::context_leaders) does.
    ///
    /// On the session, which waits for nobody: the connections of the store may all be taken.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails; the session should then be given up.
    pub async fn context_leaders(&mut self) -> Result<Vec<ContextLeader>> {
        self.locks.registry(None).await
    }

    /// Reads from the registry who leads the context `name` and the contexts of the
    /// replication group `name`, as [`Store::leaders_named`](crate::Store::leaders_named) does.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails; the session should then be given up.
    pub async fn leaders_named(&mut self, name: &str) -> Result<Vec<ContextLeader>> {
        self.locks.registry(Some(name)).await
    }

    /// Reads the nodes that are registered, as [`Store::nodes`](crate::Store::nodes) does.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails; the session should then be given up.
    pub async fn nodes(&mut self) -> Result<Vec<NodeRecord>> {
        self.locks.nodes().await
    }

    /// Checks that the session is still there.
    ///
    /// # Errors
    ///
    /// Returns an error if it is not, in which case every lock it held is gone.
    pub async fn check(&mut self) -> Result<()> {
        self.locks.check().await
    }

    /// Tries to become the leader of `group` and returns the epoch of the new term.
    ///
    /// Returns `None` if another session leads the group, or if the group does not exist,
    /// which is to say no context belongs to it. A session that already leads the group is
    /// told so with `None` as well: its term has an epoch already. So is one that the writes in
    /// flight kept waiting for a third of the time the session may go unanswered: the group
    /// is then left as it was, for this session or another to stand for again.
    ///
    /// Starting the term gives the group its new epoch and writes it to every context of
    /// the group, waiting for the writes in flight to them, so every write still carrying
    /// an earlier epoch is refused from then on. `endpoint` is where the other nodes will
    /// send the writes to the group's contexts.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails; the session should then be given up.
    #[tracing::instrument(name = "store.lead_group", skip_all, fields(group, node = self.node))]
    pub async fn try_lead(&mut self, group: &str, endpoint: &str) -> Result<Option<i64>> {
        if self.leads(group) || !self.locks.lock(group).await? {
            return Ok(None);
        }
        let epoch = match self.locks.begin_term(group, &self.node, endpoint).await? {
            Term::Begun(epoch) => epoch,
            Term::NoGroup => {
                // The group is gone; so is the reason to hold its lock.
                self.locks.unlock(group).await?;
                return Ok(None);
            }
            Term::Busy => {
                tracing::warn!(
                    name: "store.lead_group.busy",
                    group,
                    node = self.node,
                    "a write in flight keeps {{node}} from leading {{group}}; it will stand again",
                );
                self.locks.unlock(group).await?;
                return Ok(None);
            }
        };
        self.held.insert(group.to_owned(), epoch);
        Ok(Some(epoch))
    }

    /// Gives up the leadership of `group`, leaving it without a leader, and returns whether
    /// this session leads it no longer.
    ///
    /// The group and its contexts get a new epoch, so what this session's node still has
    /// queued for them is refused, and the lock is released for another session to take.
    /// Does nothing if this session does not lead the group.
    ///
    /// It is `false` if the writes in flight kept it waiting for a third of the time the session
    /// may go unanswered. The term then goes on, and nothing has changed.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails; the session should then be given up.
    #[tracing::instrument(name = "store.resign_group", skip_all, fields(group, node = self.node))]
    pub async fn resign(&mut self, group: &str) -> Result<bool> {
        let Some(epoch) = self.held.get(group).copied() else {
            return Ok(true);
        };
        // Only this session's own term is ended: a node that took over after this session
        // lost the lock without noticing keeps its term.
        if !self.locks.end_term(group, epoch).await? {
            tracing::warn!(
                name: "store.resign_group.busy",
                group,
                node = self.node,
                "a write in flight keeps {{node}} from giving {{group}} up; it leads on",
            );
            return Ok(false);
        }
        self.held.remove(group);
        self.locks.unlock(group).await?;
        Ok(true)
    }

    /// Releases the lock of a group without touching the registry, for a group that is gone
    /// or whose term another node has ended.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails; the session should then be given up.
    pub async fn release(&mut self, group: &str) -> Result<()> {
        if self.held.remove(group).is_some() {
            self.locks.unlock(group).await?;
        }
        Ok(())
    }

    /// Gives up every leadership. A group that is busy keeps its term ([`LeaderSession::resign`]).
    ///
    /// # Errors
    ///
    /// Returns the first failure; the session should then be given up.
    pub async fn resign_all(&mut self) -> Result<()> {
        let groups: Vec<String> = self.held.keys().cloned().collect();
        for group in groups {
            self.resign(&group).await?;
        }
        Ok(())
    }

    /// Gives up every leadership and closes the session.
    ///
    /// # Errors
    ///
    /// Returns the first failure. The session is closed either way, which releases its locks.
    pub async fn close(mut self) -> Result<()> {
        let outcome = self.resign_all().await;
        self.locks.close().await?;
        outcome
    }
}
