//! Events, the criteria that select them, and the calls that append and read them.

use std::collections::{HashSet, VecDeque};

/// A label of an event, by which criteria select it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Tag {
    /// The key.
    pub key: Vec<u8>,
    /// The value.
    pub value: Vec<u8>,
}

impl Tag {
    /// Number of bytes of the key and the value.
    pub(crate) fn size(&self) -> usize {
        self.key.len() + self.value.len()
    }
}

/// Selects the events that have all of `tags` and, if there are `names`, one of them.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Criterion {
    /// Names, any of which matches. Without names, every name does.
    pub names: Vec<String>,
    /// Tags, all of which the event must have.
    pub tags: Vec<Tag>,
}

impl Criterion {
    /// Approximate number of bytes in memory.
    pub(crate) fn cost(&self) -> usize {
        let names: usize = self.names.iter().map(|name| name.len() + size_of::<String>()).sum();
        let tags: usize = self.tags.iter().map(|tag| tag.size() + size_of::<Tag>()).sum();
        size_of::<Self>() + names + tags
    }

    /// Whether the criterion selects `event`.
    pub(crate) fn matches(&self, event: &NewEvent) -> bool {
        (self.names.is_empty() || self.names.contains(&event.name))
            && self.tags.iter().all(|tag| event.tags.contains(tag))
    }
}

/// Whether `criteria` select every event: there are none, or one of them has neither names nor tags.
pub(crate) fn selects_everything(criteria: &[Criterion]) -> bool {
    criteria.is_empty()
        || criteria
            .iter()
            .any(|criterion| criterion.names.is_empty() && criterion.tags.is_empty())
}

/// An event to append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEvent {
    /// Time of the event, in milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// Name of the event.
    pub name: String,
    /// Tags of the event. A tag given twice is stored once.
    pub tags: Vec<Tag>,
    /// The stored form of the event, which is opaque to the store.
    pub body: Vec<u8>,
}

impl NewEvent {
    /// Keeps each tag once, where it was given first.
    pub(crate) fn remove_repeated_tags(&mut self) {
        let mut given = HashSet::with_capacity(self.tags.len());
        let mut first: VecDeque<bool> = self.tags.iter().map(|tag| given.insert(tag)).collect();
        self.tags.retain(|_| first.pop_front().unwrap_or(true));
    }

    /// Approximate number of bytes on the way to the database.
    pub(crate) fn size(&self) -> usize {
        self.name.len() + self.body.len() + self.tags.iter().map(Tag::size).sum::<usize>()
    }

    /// Approximate number of bytes in memory.
    pub(crate) fn cost(&self) -> usize {
        size_of::<Self>() + self.size() + self.tags.len() * size_of::<Tag>()
    }
}

/// Holds if no event at or after `position` matches one of `criteria`. Without criteria, every event matches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Condition {
    /// The lowest position that is checked.
    pub position: i64,
    /// The criteria.
    pub criteria: Vec<Criterion>,
}

impl Condition {
    /// Whether `event`, which is not stored yet, gets `position` and violates the condition there.
    pub(crate) fn is_violated_by(&self, position: i64, event: &NewEvent) -> bool {
        position >= self.position
            && (self.criteria.is_empty() || self.criteria.iter().any(|criterion| criterion.matches(event)))
    }
}

/// Events to append together, or not at all.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Append {
    /// Identifier under which the append is stored at most once. A later append with the same identifier returns the
    /// positions of the first, until [`Store::remove_receipts`](crate::Store::remove_receipts) removes its receipt.
    pub write_id: Option<String>,
    /// The condition under which the events are stored.
    pub condition: Option<Condition>,
    /// The events. Without events, only the condition is checked.
    pub events: Vec<NewEvent>,
}

/// The positions that an append received.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Appended {
    /// Position of the first event.
    pub first: i64,
    /// Position after the last event.
    pub next: i64,
}

/// When an append is confirmed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Durability {
    /// Once its commit is on disk, and on each standby that the database waits for.
    #[default]
    Flushed,
    /// Once its commit is in the log of the database, before the log is on disk.
    ///
    /// A crash of the database can lose the latest appends. An append is never lost while a later one survives.
    Deferred,
}

/// How a store appends, and what it keeps in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreSettings {
    /// When an append is confirmed. On Turso, it applies to every write.
    pub durability: Durability,
    /// Number of bytes that the appends and snapshots waiting for the database take in memory at most, for all contexts
    /// together. A single append can exceed it.
    pub waiting_bytes: usize,
    /// Number of bytes of new events that stay in memory for [`Store::read_next`](crate::Store::read_next) at most, for
    /// all contexts together. With 0, none do.
    pub new_events_cache_bytes: usize,
    /// Number of bytes of events that [`Store::read_cached`](crate::Store::read_cached) returned and that stay in
    /// memory at most, for all contexts together. With 0, none do.
    pub read_cache_bytes: usize,
}

impl Default for StoreSettings {
    fn default() -> Self {
        Self {
            durability: Durability::Flushed,
            waiting_bytes: 256 << 20,
            new_events_cache_bytes: 256 << 20,
            read_cache_bytes: 256 << 20,
        }
    }
}

/// Selects a page of events.
#[derive(Debug, Clone, Copy)]
pub struct PageQuery<'a> {
    /// The [`EventPage::context_id`] of the page before this one. The read fails if the context was deleted since then,
    /// also if a context with the same name exists.
    pub context_id: Option<i64>,
    /// The criteria, one of which each event matches. Without criteria, every event does.
    pub criteria: &'a [Criterion],
    /// The lowest position.
    pub from: i64,
    /// The position below which the events are. Without it, the page can reach the head.
    pub before: Option<i64>,
    /// Number of events at most.
    pub limit: i64,
    /// Whether the events with the highest positions come first.
    pub newest_first: bool,
}

/// A page of events, as they were at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventPage {
    /// Identifier of the context, which a later context with the same name doesn't have.
    pub context_id: i64,
    /// Position that the next event of the context receives.
    pub head: i64,
    /// The events, in the requested order.
    pub events: Vec<StoredEvent>,
    /// Whether more events can follow.
    pub more: bool,
}

/// A stored event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEvent {
    /// Position in the context.
    pub position: i64,
    /// The stored form, as it was appended.
    pub body: Vec<u8>,
    /// The tags, in the order in which they were appended.
    pub tags: Vec<Tag>,
}

impl StoredEvent {
    /// Number of bytes that count towards the size of a page.
    pub(crate) fn size(&self) -> usize {
        self.body.len() + self.tags.iter().map(Tag::size).sum::<usize>()
    }

    /// Approximate number of bytes in memory.
    pub(crate) fn cost(&self) -> usize {
        size_of::<Self>() + self.size() + self.tags.len() * size_of::<Tag>()
    }
}

/// Result of one step in removing what deleted contexts stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reclaimed {
    /// This number of rows was removed, and more can be left.
    Rows(u64),
    /// Nothing was left of a deleted context, which is now removed itself.
    Context,
    /// No deleted context is left, except those that other nodes work on.
    Nothing,
}

#[cfg(test)]
mod tests {
    use super::{Condition, Criterion, NewEvent, Tag, selects_everything};

    fn tag(key: &str, value: &str) -> Tag {
        Tag {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    fn criterion(names: &[&str], tags: &[Tag]) -> Criterion {
        Criterion {
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            tags: tags.to_vec(),
        }
    }

    fn event() -> NewEvent {
        NewEvent {
            timestamp: 0,
            name: "n".to_owned(),
            tags: vec![tag("k", "v"), tag("l", "w")],
            body: Vec::new(),
        }
    }

    #[test]
    fn no_criteria_and_a_criterion_without_terms_select_everything() {
        let named = criterion(&["n"], &[]);
        assert!(selects_everything(&[]));
        assert!(selects_everything(&[named.clone(), Criterion::default()]));
        assert!(!selects_everything(&[named]));
    }

    #[test]
    fn a_criterion_matches_an_event_with_all_its_tags_and_one_of_its_names() {
        assert!(criterion(&[], &[tag("k", "v")]).matches(&event()));
        assert!(criterion(&["m", "n"], &[tag("k", "v"), tag("l", "w")]).matches(&event()));
        assert!(!criterion(&["m"], &[]).matches(&event()));
        assert!(!criterion(&[], &[tag("k", "w")]).matches(&event()));
    }

    #[test]
    fn a_condition_is_violated_from_its_position_on() {
        let condition = |position, criteria: &[Criterion]| Condition {
            position,
            criteria: criteria.to_vec(),
        };
        let (by_tag, by_other_name) = (criterion(&[], &[tag("k", "v")]), criterion(&["m"], &[]));
        assert!(condition(7, std::slice::from_ref(&by_tag)).is_violated_by(7, &event()));
        assert!(!condition(8, &[by_tag]).is_violated_by(7, &event()));
        assert!(!condition(0, &[by_other_name]).is_violated_by(7, &event()));
        assert!(condition(7, &[]).is_violated_by(7, &event()));
        assert!(!condition(8, &[]).is_violated_by(7, &event()));
    }
}
