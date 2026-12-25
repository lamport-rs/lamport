//! Stored events and criteria, between the store and this protocol.
//!
//! What a client of another protocol stored is shown as that client gave it, its metadata
//! with the types it has. The body of an event is the record every frontend shares
//! ([`lamport_eventstore::record`]).

use std::collections::HashMap;

use lamport_eventstore::record;
use lamport_persistence::{Criterion, NewDcbEvent, Stored, Tag};
use prost::Message as _;
use tonic::Status;

use crate::proto::value::Kind;
use crate::{Limits, proto};

/// The most bytes in the name of an event, and in the key and the value of a tag together. An
/// event is found by them, and the database takes no key longer than a third of its page.
const LONGEST_KEY: usize = 2_048;

/// Refuses criteria that no event can match, or that ask for more than `limits` allow. `more`
/// is how many searches are made beside them.
///
/// Each is a search of its own to the database, one that asks for nothing included.
pub(crate) fn check_criteria<'a>(
    criteria: impl Iterator<Item = &'a proto::Criterion>,
    more: usize,
    limits: Limits,
) -> Result<(), Status> {
    let mut terms = more;
    for criterion in criteria {
        criterion.names.iter().try_for_each(|name| check_name(name))?;
        terms += (criterion.tags.len() + criterion.names.len()).max(1);
    }
    let most = limits.criteria_terms;
    if terms > most {
        return Err(Status::resource_exhausted(format!(
            "the criteria have {terms} tags and names, more than the {most} this server allows"
        )));
    }
    Ok(())
}

/// Refuses a name that the database cannot hold.
fn check_name(name: &str) -> Result<(), Status> {
    if name.len() > LONGEST_KEY || name.contains('\0') {
        return Err(Status::invalid_argument(format!(
            "the name of an event has more than {LONGEST_KEY} bytes, or a null character"
        )));
    }
    Ok(())
}

/// Refuses an event that cannot be stored as it is.
pub(crate) fn check_event(event: &proto::Event) -> Result<(), Status> {
    check_name(&event.name)?;
    if event
        .tags
        .iter()
        .any(|tag| tag.key.len() + tag.value.len() > LONGEST_KEY)
    {
        return Err(Status::invalid_argument(format!(
            "the key and the value of a tag have more than {LONGEST_KEY} bytes"
        )));
    }
    if let Some((key, _)) = event.metadata.iter().find(|(_, value)| value.kind.is_none()) {
        return Err(Status::invalid_argument(format!(
            "the metadata {key:?} has no value of a kind this server knows"
        )));
    }
    Ok(())
}

/// Returns `event` as it is stored.
pub(crate) fn new_event(event: &proto::Event) -> NewDcbEvent {
    let mut text = HashMap::new();
    let mut typed = HashMap::new();
    for (key, value) in &event.metadata {
        let kind = match &value.kind {
            Some(Kind::Text(value)) => {
                text.insert(key.clone(), value.clone());
                continue;
            }
            Some(Kind::Integer(integer)) => record::value::Kind::Integer(*integer),
            Some(Kind::Boolean(boolean)) => record::value::Kind::Boolean(*boolean),
            Some(Kind::Real(real)) => record::value::Kind::Real(*real),
            Some(Kind::Binary(binary)) => record::value::Kind::Binary(
                record::Binary {
                    r#type: binary.r#type.clone(),
                    version: binary.version.clone(),
                    data: binary.data.clone(),
                }
                .encode_to_vec(),
            ),
            None => continue,
        };
        typed.insert(key.clone(), record::Value { kind: Some(kind) });
    }
    let body = record::Event {
        identifier: event.identifier.clone(),
        timestamp: event.time,
        name: event.name.clone(),
        version: event.version.clone(),
        payload: event.payload.clone(),
        metadata: text,
        opaque_metadata: Vec::new(),
        typed_metadata: typed,
    };
    NewDcbEvent {
        timestamp: event.time,
        name: event.name.clone(),
        tags: event.tags.iter().cloned().map(stored_tag).collect(),
        body: body.encode_to_vec(),
    }
}

/// Returns the criteria of a request as the store takes them.
pub(crate) fn criteria(criteria: Vec<proto::Criterion>) -> Vec<Criterion> {
    criteria
        .into_iter()
        .map(|criterion| Criterion {
            names: criterion.names,
            tags: criterion.tags.into_iter().map(stored_tag).collect(),
        })
        .collect()
}

fn stored_tag(tag: proto::Tag) -> Tag {
    Tag {
        key: tag.key,
        value: tag.value,
    }
}

pub(crate) fn shown_tag(tag: Tag) -> proto::Tag {
    proto::Tag {
        key: tag.key,
        value: tag.value,
    }
}

/// Returns a stored event as it is replied, with the tags it was read with.
///
/// # Errors
///
/// Fails if its body is not a record.
pub(crate) fn shown_event(stored: Stored) -> Result<proto::StoredEvent, Status> {
    let event = record::Event::decode(stored.body.as_slice()).map_err(|error| {
        tracing::error!(
            name: "native.body.undecodable",
            position = stored.position,
            error = %error,
            "stored body cannot be decoded"
        );
        Status::internal("stored body cannot be decoded")
    })?;
    Ok(proto::StoredEvent {
        position: stored.position,
        event: Some(proto::Event {
            identifier: event.identifier,
            time: event.timestamp,
            name: event.name,
            version: event.version,
            payload: event.payload,
            metadata: shown_metadata(event.metadata, event.typed_metadata),
            tags: stored.tags.unwrap_or_default().into_iter().map(shown_tag).collect(),
        }),
    })
}

/// Returns the metadata of a record, which keeps text apart from values of other types.
fn shown_metadata(
    text: HashMap<String, String>,
    typed: HashMap<String, record::Value>,
) -> HashMap<String, proto::Value> {
    let text = text.into_iter().map(|(key, value)| (key, Kind::Text(value)));
    let typed = typed.into_iter().filter_map(|(key, value)| {
        let kind = match value.kind? {
            record::value::Kind::Integer(integer) => Kind::Integer(integer),
            record::value::Kind::Boolean(boolean) => Kind::Boolean(boolean),
            record::value::Kind::Real(real) => Kind::Real(real),
            record::value::Kind::Binary(bytes) => Kind::Binary(shown_binary(bytes)),
        };
        Some((key, kind))
    });
    text.chain(typed)
        .map(|(key, kind)| (key, proto::Value { kind: Some(kind) }))
        .collect()
}

/// Returns a binary value of metadata. Bytes that do not say what they are, are shown as bytes
/// of no type.
fn shown_binary(bytes: Vec<u8>) -> proto::Binary {
    match record::Binary::decode(bytes.as_slice()) {
        Ok(binary) => proto::Binary {
            r#type: binary.r#type,
            version: binary.version,
            data: binary.data,
        },
        Err(_) => proto::Binary {
            data: bytes,
            ..proto::Binary::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use lamport_eventstore::record;
    use lamport_persistence::Stored;
    use prost::Message as _;
    use tonic::Code;

    use super::{shown_binary, shown_event};

    #[test]
    fn a_binary_value_keeps_what_its_bytes_are() {
        let stored = record::Binary {
            r#type: "Trace".to_owned(),
            version: "2".to_owned(),
            data: vec![1, 2],
        };
        let shown = shown_binary(stored.encode_to_vec());
        assert_eq!((shown.r#type.as_str(), shown.version.as_str()), ("Trace", "2"));
        assert_eq!(shown.data, [1, 2]);
    }

    #[test]
    fn a_binary_value_of_bytes_alone_is_shown_with_no_type() {
        // A field that says it is longer than what follows.
        let shown = shown_binary(vec![0x0a, 9, 1]);
        assert_eq!((shown.r#type.as_str(), shown.data.as_slice()), ("", &[0x0a, 9, 1][..]));
    }

    #[test]
    fn a_body_that_is_no_record_is_a_fault_of_the_server() {
        let stored = Stored {
            position: 7,
            body: vec![0x0a, 9, 1],
            tags: None,
        };
        assert_eq!(shown_event(stored).unwrap_err().code(), Code::Internal);
    }
}
