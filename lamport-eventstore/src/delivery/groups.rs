//! The subscriptions that have consumers, and the task of each that divides the segments.
//!
//! The database says where each segment stands, and the [`Division`] who has it. A task reads the one and updates the
//! other whenever one of them can have changed.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use lamport_persistence::{Error, Store};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use super::Consumer;
use super::division::{Claim, Division, Over};
use crate::RETRY;

/// The context and the name of a subscription.
type Key = (String, String);

/// The subscriptions that have consumers.
#[derive(Debug, Default)]
pub(crate) struct Groups(Mutex<HashMap<Key, Arc<Group>>>);

/// The consumers of one subscription.
#[derive(Debug)]
struct Group {
    division: Mutex<Division>,
    /// Notified when the subscription has to be looked at.
    look: Notify,
    /// Changes after each look. A clone has seen none of them, so a consumer doesn't miss one that ends while it joins.
    divided: watch::Receiver<()>,
}

/// A consumer that takes part in a subscription, until this is dropped.
#[derive(Debug)]
pub(super) struct Membership {
    groups: Arc<Groups>,
    key: Key,
    group: Arc<Group>,
    member: u64,
    divided: watch::Receiver<()>,
}

/// Looks at a subscription when it is dropped, so also after a call whose client is gone.
#[derive(Debug)]
pub(crate) struct LookAfter<'a> {
    groups: &'a Groups,
    context: &'a str,
    name: &'a str,
}

impl Drop for LookAfter<'_> {
    fn drop(&mut self) {
        if let Some(group) = self.groups.get(self.context, self.name) {
            group.look.notify_one();
        }
    }
}

impl Groups {
    fn groups(&self) -> MutexGuard<'_, HashMap<Key, Arc<Group>>> {
        // No code under the lock panics halfway through a change.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn get(&self, context: &str, name: &str) -> Option<Arc<Group>> {
        self.groups().get(&(context.to_owned(), name.to_owned())).cloned()
    }

    /// Adds `consumer` to its subscription in `store`.
    pub(super) fn join(self: &Arc<Self>, store: &Store, consumer: Arc<Consumer>) -> Membership {
        let key = (consumer.context.clone(), consumer.subscription.clone());
        let mut groups = self.groups();
        let group = match groups.entry(key.clone()) {
            Entry::Occupied(group) => Arc::clone(group.get()),
            Entry::Vacant(vacant) => {
                let (divided, group) = Group::new();
                // It ends after the last consumer has left.
                tokio::spawn(divide(store.clone(), key.clone(), Arc::clone(&group), divided));
                Arc::clone(vacant.insert(group))
            }
        };
        // Under the lock, so that the group isn't removed in between.
        let member = group.division().join(consumer);
        drop(groups);
        group.look.notify_one();
        Membership::new(self, key, group, member)
    }

    /// Looks at the subscription once the returned value is dropped. Take it before a change of the subscription.
    pub(crate) fn look_after<'a>(&'a self, context: &'a str, name: &'a str) -> LookAfter<'a> {
        LookAfter {
            groups: self,
            context,
            name,
        }
    }

    /// Looks at all subscriptions.
    pub(crate) fn look_at_all(&self) {
        for group in self.groups().values() {
            group.look.notify_one();
        }
    }

    /// Returns the name of the consumer of each segment that has one, in a subscription with `segments`.
    pub(crate) fn holders(&self, context: &str, name: &str, segments: i32) -> Vec<(i32, String)> {
        let group = self.get(context, name);
        group.map_or_else(Vec::new, |group| group.division().holders(segments))
    }
}

impl Group {
    /// Returns a group without consumers, and what its task notifies.
    fn new() -> (watch::Sender<()>, Arc<Self>) {
        let (sender, divided) = watch::channel(());
        let group = Self {
            division: Mutex::default(),
            look: Notify::new(),
            divided,
        };
        (sender, Arc::new(group))
    }

    fn division(&self) -> MutexGuard<'_, Division> {
        // As above.
        self.division.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Membership {
    fn new(groups: &Arc<Groups>, key: Key, group: Arc<Group>, member: u64) -> Self {
        Self {
            groups: Arc::clone(groups),
            key,
            divided: group.divided.clone(),
            group,
            member,
        }
    }

    /// Waits until the segments were divided since this last returned. Returns `false` if the task that divides them
    /// has failed.
    pub(super) async fn divided(&mut self) -> bool {
        self.divided.changed().await.is_ok()
    }

    /// Returns what the consumer has, and whether the subscription is over for it.
    pub(super) fn claims(&self) -> (Vec<Claim>, Option<Over>) {
        self.group.division().of(self.member)
    }

    /// Takes note of how far was read for each claim.
    pub(super) fn read(&self, read: impl Iterator<Item = (i64, i64)>) {
        let mut division = self.group.division();
        for (claim, next) in read {
            division.read(claim, next);
        }
    }

    /// Gives claims back. Nothing that was confirmed for them may still be under way to the database.
    pub(super) fn release(&self, claims: &[i64]) {
        if claims.is_empty() {
            return;
        }
        let mut division = self.group.division();
        for claim in claims {
            division.release(*claim);
        }
        drop(division);
        self.look();
    }

    /// Takes no more segments.
    pub(super) fn leaving(&self) {
        self.group.division().is_leaving(self.member);
    }

    /// Looks at the subscription.
    pub(super) fn look(&self) {
        self.group.look.notify_one();
    }
}

impl Drop for Membership {
    fn drop(&mut self) {
        let mut groups = self.groups.groups();
        let mut division = self.group.division();
        division.leave(self.member);
        if division.is_empty() {
            groups.remove(&self.key);
        }
        drop(division);
        drop(groups);
        self.look();
    }
}

/// Divides the segments of a subscription each time that it has to be looked at, for as long as it has consumers.
async fn divide(store: Store, (context, name): Key, group: Arc<Group>, divided: watch::Sender<()>) {
    let mut failed = false;
    loop {
        group.look.notified().await;
        let noted = {
            let division = group.division();
            if division.is_empty() {
                return;
            }
            division.note()
        };
        match store.progress(&context, &name).await {
            Ok(Some(progress)) => group.division().divide(&noted, &progress, Instant::now()),
            Ok(None) => group.division().end(&noted, Over::Deleted),
            Err(Error::ContextMissing(_)) => group.division().end(&noted, Over::ContextMissing),
            Err(error) => {
                if !failed {
                    tracing::warn!(
                        name: "eventstore.subscription.unreadable",
                        error = %error,
                        "can't divide the segments of a subscription, trying again every second",
                    );
                }
                failed = true;
                tokio::time::sleep(RETRY).await;
                group.look.notify_one();
                continue;
            }
        }
        failed = false;
        divided.send_replace(());
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{Group, Groups, Membership};

    /// The membership of a consumer in `group`, as [`Groups::join`] returns it.
    fn membership(group: &Arc<Group>) -> Membership {
        Membership::new(
            &Arc::<Groups>::default(),
            (String::new(), String::new()),
            Arc::clone(group),
            1,
        )
    }

    /// The division can have ended before the consumer listens, and then it has segments already.
    #[tokio::test]
    async fn a_consumer_hears_of_a_division_from_before_it_listened() {
        let (sender, group) = Group::new();
        sender.send_replace(());
        assert!(membership(&group).divided().await);
    }

    /// Otherwise it would wait for a segment without an end.
    #[tokio::test]
    async fn a_consumer_hears_that_the_division_has_failed() {
        let (sender, group) = Group::new();
        let mut membership = membership(&group);
        drop(sender);
        assert!(!membership.divided().await);
    }
}
