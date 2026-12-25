//! Tagged events selected by criteria (DCB), and snapshots keyed by an opaque key.

/// A key/value label attached to a tagged event.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Tag {
    /// The tag key.
    pub key: Vec<u8>,
    /// The tag value.
    pub value: Vec<u8>,
}

/// Selects events that carry all of `tags` and, if `names` is not empty, one of `names`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Criterion {
    /// Event names, any of which matches. Empty matches every name.
    pub names: Vec<String>,
    /// Tags, all of which the event must carry.
    pub tags: Vec<Tag>,
}

impl Criterion {
    /// Returns about how many bytes it takes in memory.
    pub(crate) fn cost(&self) -> usize {
        let names: usize = self.names.iter().map(|name| name.len() + size_of::<String>()).sum();
        let tags = self.tags.iter();
        let tags: usize = tags.map(|tag| tag.key.len() + tag.value.len() + size_of::<Tag>()).sum();
        size_of::<Self>() + names + tags
    }

    /// Whether `event` carries all of the tags and, if names are given, one of the names.
    pub(crate) fn matches(&self, event: &NewDcbEvent) -> bool {
        (self.names.is_empty() || self.names.contains(&event.name))
            && self.tags.iter().all(|tag| event.tags.contains(tag))
    }
}

/// A tagged event to append, with the columns the store indexes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewDcbEvent {
    /// Event time in milliseconds since the epoch.
    pub timestamp: i64,
    /// Name of the event.
    pub name: String,
    /// Tags attached to the event.
    pub tags: Vec<Tag>,
    /// The opaque event body.
    pub body: Vec<u8>,
}

impl NewDcbEvent {
    /// Returns about how many bytes the event is on its way to the database.
    pub(crate) fn size(&self) -> usize {
        let tags = self.tags.iter().map(|tag| tag.key.len() + tag.value.len());
        self.name.len() + self.body.len() + tags.sum::<usize>()
    }
}

/// Outcome of a successful tagged append.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DcbAppend {
    /// Sequence assigned to the first appended event.
    pub first_sequence: i64,
    /// Sequence the next append will start at.
    pub head: i64,
}

/// Whether `criteria` select every event: there are none, or one of them asks for nothing.
pub(crate) fn selects_everything(criteria: &[Criterion]) -> bool {
    criteria.is_empty()
        || criteria
            .iter()
            .any(|criterion| criterion.names.is_empty() && criterion.tags.is_empty())
}

/// The sequences a search for matches is confined to, and how many it may yield.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Range {
    /// Lowest sequence that may match.
    pub(crate) from: i64,
    /// Sequence below which matches must lie, if the range has an end.
    pub(crate) before: Option<i64>,
    /// Most matches wanted, lowest first (highest first if `newest_first`). Without it the
    /// search is unordered.
    pub(crate) limit: Option<i64>,
    /// Whether the matches are wanted highest first.
    pub(crate) newest_first: bool,
}

#[cfg(test)]
mod tests {
    use super::{Criterion, NewDcbEvent, Tag, selects_everything};

    fn tag(key: &str, value: &str) -> Tag {
        Tag {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    #[test]
    fn no_criteria_and_a_criterion_asking_for_nothing_select_everything() {
        let named = Criterion {
            names: vec!["n".to_owned()],
            tags: Vec::new(),
        };
        assert!(selects_everything(&[]));
        assert!(selects_everything(&[named.clone(), Criterion::default()]));
        assert!(!selects_everything(&[named]));
    }

    #[test]
    fn a_criterion_matches_an_event_with_all_its_tags_and_one_of_its_names() {
        let event = NewDcbEvent {
            timestamp: 0,
            name: "n".to_owned(),
            tags: vec![tag("k", "v"), tag("l", "w")],
            body: Vec::new(),
        };
        let criterion = |names: &[&str], tags: Vec<Tag>| Criterion {
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            tags,
        };
        assert!(criterion(&[], vec![tag("k", "v")]).matches(&event));
        assert!(criterion(&["m", "n"], vec![tag("k", "v"), tag("l", "w")]).matches(&event));
        assert!(!criterion(&["m"], Vec::new()).matches(&event));
        assert!(!criterion(&[], vec![tag("k", "w")]).matches(&event));
    }
}
