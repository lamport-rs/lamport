//! Appending events.
//!
//! Two bytes on the wire can become an event or a tag that uses a hundred times as much in memory. So the events of
//! an append, and what is in them, are counted before the message is decoded.

use lamport_eventstore::EventStore;
use lamport_persistence::{Append, Condition, Error, PageQuery};
use tonic::Status;

use crate::codec::{decode_counted, fields};
use crate::event;
use crate::failure::{invalid, storage, too_large};
use crate::proto::events::append_response::Outcome;
use crate::proto::events::{self, AppendRequest, Appended, Conflict, ConflictingEvent};
use crate::request::{MAX_ID_CHARACTERS, MAX_MESSAGE_BYTES, visible};

/// Bytes that a tag or an entry of the metadata counts beside its own, for the memory that it takes.
const ENTRY_BYTES: usize = 128;

/// Bytes before an event in the message at most: the number of the field, and the length.
const EVENT_PREFIX_BYTES: usize = 6;

/// The limits of an append, of criteria and of a subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventLimits {
    /// Events in one append. 10,000 by default.
    pub append_events: usize,
    /// Bytes of the events in one append, where each tag and each entry of the metadata counts 128 bytes more. 64 MiB
    /// by default.
    pub append_bytes: usize,
    /// Tags and names in the criteria of one append, read, follower or subscription. A criterion without any counts as
    /// one. 1,024 by default.
    pub criteria_terms: usize,
    /// Segments of one subscription. 1,024 by default.
    pub segments: usize,
}

impl Default for EventLimits {
    fn default() -> Self {
        Self {
            append_events: 10_000,
            append_bytes: 64 * 1024 * 1024,
            criteria_terms: 1_024,
            segments: 1_024,
        }
    }
}

impl EventLimits {
    /// Returns the size of the largest encoded append, in bytes. Its condition can be as large as any other message.
    #[must_use]
    pub fn largest_append(&self) -> usize {
        let prefixes = self.append_events.saturating_mul(EVENT_PREFIX_BYTES);
        self.append_bytes
            .saturating_add(prefixes)
            .saturating_add(MAX_MESSAGE_BYTES)
    }

    /// Checks the number of tags and names in `criteria`.
    pub(crate) fn check_criteria(&self, criteria: &[events::Criterion]) -> Result<(), Status> {
        let mut terms = Count::terms(self);
        let mut counts = criteria
            .iter()
            .map(|criterion| criterion.names.len() + criterion.tags.len());
        counts.try_for_each(|count| terms.add(count.max(1)))
    }

    /// Checks what is in `encoded`, an append.
    fn check_append(&self, encoded: &[u8]) -> Result<(), Status> {
        let mut events = Count::new("events in an append", self.append_events);
        let mut bytes = Count::new("bytes in the events of an append", self.append_bytes);
        let mut terms = Count::terms(self);
        for field in fields(encoded) {
            match field? {
                (1, event) => {
                    events.add(1)?;
                    bytes.add(event.len())?;
                    for part in fields(event) {
                        // Metadata and tags.
                        if let (6 | 7, _) = part? {
                            bytes.add(ENTRY_BYTES)?;
                        }
                    }
                }
                (2, condition) => {
                    for part in fields(condition) {
                        if let (2, criterion) = part? {
                            let mut count = 0;
                            for term in fields(criterion) {
                                term?;
                                count += 1;
                            }
                            terms.add(count.max(1))?;
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// How many there are of something that has a limit.
struct Count {
    what: &'static str,
    limit: usize,
    found: usize,
}

impl Count {
    fn new(what: &'static str, limit: usize) -> Self {
        Self { what, limit, found: 0 }
    }

    fn terms(limits: &EventLimits) -> Self {
        Self::new("tags and names in the criteria", limits.criteria_terms)
    }

    fn add(&mut self, more: usize) -> Result<(), Status> {
        self.found = self.found.saturating_add(more);
        if self.found > self.limit {
            return Err(too_large(format!(
                "there are more {} than the limit of {}",
                self.what, self.limit
            )));
        }
        Ok(())
    }
}

/// Decodes an append within `limits`, and returns it as the store takes it.
pub(crate) fn decode(encoded: &[u8], limits: &EventLimits) -> Result<Append, Status> {
    limits.check_append(encoded)?;
    let AppendRequest {
        events,
        condition,
        write_id,
    } = decode_counted(encoded)?;
    if !write_id.is_empty() && !visible(write_id.as_bytes(), MAX_ID_CHARACTERS) {
        return Err(invalid(format!(
            "`write_id` can have at most {MAX_ID_CHARACTERS} characters, all of them visible ASCII"
        )));
    }
    let condition = condition.map(|events::Condition { next, criteria }| {
        if next < 0 {
            return Err(invalid("`next` of the condition must be at least 0"));
        }
        Ok(Condition {
            position: next,
            criteria: event::criteria(criteria)?,
        })
    });
    Ok(Append {
        write_id: Some(write_id).filter(|id| !id.is_empty()),
        condition: condition.transpose()?,
        events: events.into_iter().map(event::new).collect::<Result<_, _>>()?,
    })
}

/// Appends to `context`. A condition that doesn't hold is an outcome.
pub(crate) async fn append(events: &EventStore, context: &str, append: Append) -> Result<Outcome, Status> {
    let condition = append.condition.clone();
    let event = match (events.store().append(context, append).await, condition) {
        (Ok(appended), _) => {
            return Ok(Outcome::Appended(Appended {
                first: appended.first,
                next: appended.next,
            }));
        }
        (Err(Error::ConditionBeyondHead { head, .. }), _) => {
            return Ok(Outcome::Conflict(Conflict { event: None, head }));
        }
        (Err(Error::ConditionNotMet), Some(condition)) => first_conflict(events, context, &condition).await?,
        (Err(error), _) => return Err(storage(error)),
    };
    Ok(Outcome::Conflict(event))
}

/// Finds the first event that violates `condition`.
///
/// There is none if the context was deleted since the append and created again, which is then true for the client as
/// well.
async fn first_conflict(events: &EventStore, context: &str, condition: &Condition) -> Result<Conflict, Status> {
    let query = PageQuery {
        context_id: None,
        criteria: &condition.criteria,
        from: condition.position,
        before: None,
        limit: 1,
        newest_first: false,
    };
    let page = events.store().read(context, query).await.map_err(storage)?;
    let first = page.events.into_iter().next().map(event::shown).transpose()?;
    let event = first.and_then(|stored| {
        let event = stored.event?;
        Some(ConflictingEvent {
            position: stored.position,
            name: event.name,
            tags: event.tags,
        })
    });
    Ok(Conflict { event, head: page.head })
}

#[cfg(test)]
mod tests {
    use prost::Message as _;
    use tonic::Code;

    use super::{ENTRY_BYTES, EventLimits, decode};
    use crate::proto::common::{Value, value::Kind};
    use crate::proto::events::{AppendRequest, Condition, Criterion, Event, Tag};

    const LIMITS: EventLimits = EventLimits {
        append_events: 3,
        append_bytes: 1_000,
        criteria_terms: 4,
        segments: 1,
    };

    fn code(encoded: &[u8]) -> Code {
        decode(encoded, &LIMITS).map_or_else(|status| status.code(), |_| Code::Ok)
    }

    fn append(events: Vec<Event>, criteria: Vec<Criterion>) -> Code {
        let request = AppendRequest {
            events,
            condition: Some(Condition { next: 7, criteria }),
            write_id: "w".repeat(128),
        };
        assert!(request.encoded_len() <= LIMITS.largest_append());
        code(&request.encode_to_vec())
    }

    fn event(payload: usize, tags: usize, entries: u8) -> Event {
        let value = Value {
            kind: Some(Kind::Real(1.5)),
        };
        Event {
            name: "n".to_owned(),
            version: "1".to_owned(),
            time_ms: -1,
            payload: vec![1; payload],
            tags: vec![Tag::default(); tags],
            metadata: (0..entries).map(|entry| (entry.to_string(), value.clone())).collect(),
            ..Event::default()
        }
    }

    #[test]
    fn the_events_of_an_append_and_their_bytes_have_limits() {
        assert_eq!(append(vec![event(0, 0, 0); 3], Vec::new()), Code::Ok);
        assert_eq!(append(vec![event(0, 0, 0); 4], Vec::new()), Code::ResourceExhausted);
        for (tags, entries) in [(0, 0), (2, 0), (0, 2), (1, 3)] {
            let taken = event(500, tags, entries).encoded_len() - 500 + (tags + usize::from(entries)) * ENTRY_BYTES;
            let code = |payload| append(vec![event(payload, tags, entries)], Vec::new());
            assert_eq!(code(1_000 - taken), Code::Ok, "{tags} {entries}");
            assert_eq!(code(1_001 - taken), Code::ResourceExhausted, "{tags} {entries}");
        }
    }

    #[test]
    fn the_tags_and_names_of_criteria_have_a_limit() {
        let criterion = |names, tags| Criterion {
            names: vec![String::new(); names],
            tags: vec![Tag::default(); tags],
        };
        for (criteria, expected) in [
            (vec![criterion(2, 2)], Code::Ok),
            (vec![criterion(1, 0), criterion(0, 3)], Code::Ok),
            (vec![criterion(0, 0); 4], Code::Ok),
            (vec![criterion(3, 2)], Code::ResourceExhausted),
            (vec![criterion(0, 0); 5], Code::ResourceExhausted),
        ] {
            let read = LIMITS.check_criteria(&criteria);
            assert_eq!(read.map_or_else(|status| status.code(), |()| Code::Ok), expected);
            assert_eq!(append(Vec::new(), criteria), expected);
        }
    }

    #[test]
    fn what_is_no_append_is_rejected() {
        // An event that is shorter than its length, one without a length, a group, and a key that doesn't end.
        for encoded in [&[0x0a, 9, 1][..], &[0x0a], &[0x0b, 0x0c], &[0xff; 11]] {
            assert_eq!(code(encoded), Code::InvalidArgument, "{encoded:?}");
        }
        assert_eq!(code(&[15 << 3, 1]), Code::Unimplemented, "an unknown field");
    }

    /// The fields of every other message have a limit, which a usual append exceeds.
    #[test]
    fn an_append_can_have_more_fields_than_another_message() {
        let request = AppendRequest {
            events: vec![event(0, 4, 0); 10_000],
            ..AppendRequest::default()
        };
        let append = decode(&request.encode_to_vec(), &EventLimits::default()).unwrap();
        assert_eq!(append.events.len(), 10_000);
    }
}
