//! Events and criteria, between the protocol and the store.

use std::collections::HashMap;

use lamport_eventstore::record;
use lamport_persistence::{Criterion, NewEvent, StoredEvent, Tag};
use prost::Message as _;
use tonic::Status;

use crate::failure::{failed, invalid};
use crate::proto::common::{self, ErrorReason, value};
use crate::proto::events;

/// Size of the name of an event, of the key and the value of a tag together, and of the key of a snapshot. The database
/// indexes them, and PostgreSQL accepts no longer entry than a third of a page.
pub(crate) const MAX_KEY_BYTES: usize = 2048;

fn check_name(name: &str) -> Result<(), Status> {
    if name.len() > MAX_KEY_BYTES || name.contains('\0') {
        return Err(invalid(format!(
            "the name of an event can have at most {MAX_KEY_BYTES} bytes and no null character"
        )));
    }
    Ok(())
}

fn check_tags(tags: &[events::Tag]) -> Result<(), Status> {
    if tags.iter().any(|tag| tag.key.len() + tag.value.len() > MAX_KEY_BYTES) {
        return Err(invalid(format!(
            "the key and the value of a tag can have at most {MAX_KEY_BYTES} bytes together"
        )));
    }
    Ok(())
}

/// Returns the event as the store takes it.
pub(crate) fn new(event: events::Event) -> Result<NewEvent, Status> {
    check_name(&event.name)?;
    if event.name.is_empty() || event.version.is_empty() {
        return Err(invalid("an event needs a name and a version"));
    }
    check_tags(&event.tags)?;
    let body = record::Event {
        identifier: event.identifier,
        time_ms: event.time_ms,
        name: event.name,
        version: event.version,
        payload: event.payload,
        metadata: kept_metadata(event.metadata)?,
    };
    Ok(NewEvent {
        timestamp: body.time_ms,
        body: body.encode_to_vec(),
        name: body.name,
        tags: event.tags.into_iter().map(stored_tag).collect(),
    })
}

/// Returns a stored event as a client receives it.
pub(crate) fn shown(stored: StoredEvent) -> Result<events::StoredEvent, Status> {
    let body =
        record::Event::decode(stored.body.as_slice()).map_err(|error| undecodable("event", stored.position, &error))?;
    Ok(events::StoredEvent {
        position: stored.position,
        event: Some(events::Event {
            identifier: body.identifier,
            time_ms: body.time_ms,
            name: body.name,
            version: body.version,
            payload: body.payload,
            metadata: shown_metadata(body.metadata),
            tags: stored.tags.into_iter().map(shown_tag).collect(),
        }),
    })
}

/// Returns the failure for a stored body, which is `what` at `position`, that is not in its format.
pub(crate) fn undecodable(what: &str, position: i64, error: &prost::DecodeError) -> Status {
    tracing::error!(name: "record.undecodable", what, position, error = %error, "a stored {{what}} can't be decoded");
    failed(ErrorReason::Internal, format!("a stored {what} can't be decoded"))
}

/// Returns the criteria as the store takes them.
///
/// A name or a tag that no event can have is rejected, because it is a mistake of the client.
pub(crate) fn criteria(criteria: Vec<events::Criterion>) -> Result<Vec<Criterion>, Status> {
    let checked = criteria.into_iter().map(|events::Criterion { tags, names }| {
        names.iter().try_for_each(|name| check_name(name))?;
        check_tags(&tags)?;
        Ok(Criterion {
            names,
            tags: tags.into_iter().map(stored_tag).collect(),
        })
    });
    checked.collect()
}

fn stored_tag(events::Tag { key, value }: events::Tag) -> Tag {
    Tag { key, value }
}

fn shown_tag(Tag { key, value }: Tag) -> events::Tag {
    events::Tag { key, value }
}

/// Returns metadata in its stored form. Each entry needs a value.
pub(crate) fn kept_metadata(
    metadata: HashMap<String, common::Value>,
) -> Result<HashMap<String, record::Value>, Status> {
    let kept = metadata.into_iter().map(|(key, value)| {
        let kind = value
            .kind
            .ok_or_else(|| invalid("an entry of the metadata has no value"))?;
        Ok((key, record::Value { kind: Some(kept(kind)) }))
    });
    kept.collect()
}

/// Returns stored metadata as it was given.
pub(crate) fn shown_metadata(metadata: HashMap<String, record::Value>) -> HashMap<String, common::Value> {
    let shown = metadata.into_iter().map(|(key, value)| {
        let kind = value.kind.map(given);
        (key, common::Value { kind })
    });
    shown.collect()
}

/// Returns a metadata value in its stored form.
fn kept(kind: value::Kind) -> record::value::Kind {
    use record::value::Kind;

    match kind {
        value::Kind::Text(text) => Kind::Text(text),
        value::Kind::Integer(integer) => Kind::Integer(integer),
        value::Kind::Boolean(boolean) => Kind::Boolean(boolean),
        value::Kind::Real(real) => Kind::Real(real),
        value::Kind::Binary(common::Binary { r#type, version, data }) => {
            Kind::Binary(record::Binary { r#type, version, data })
        }
    }
}

/// Returns a stored metadata value as it was given.
fn given(kind: record::value::Kind) -> value::Kind {
    use record::value::Kind;

    match kind {
        Kind::Text(text) => value::Kind::Text(text),
        Kind::Integer(integer) => value::Kind::Integer(integer),
        Kind::Boolean(boolean) => value::Kind::Boolean(boolean),
        Kind::Real(real) => value::Kind::Real(real),
        Kind::Binary(record::Binary { r#type, version, data }) => {
            value::Kind::Binary(common::Binary { r#type, version, data })
        }
    }
}

#[cfg(test)]
mod tests {
    use lamport_persistence::StoredEvent;
    use tonic::Code;

    use super::shown;

    #[test]
    fn a_body_that_is_no_event_is_a_failure_of_the_server() {
        let stored = StoredEvent {
            position: 7,
            body: vec![0x0a, 9, 1],
            tags: Vec::new(),
        };
        assert_eq!(shown(stored).unwrap_err().code(), Code::Internal);
    }
}
