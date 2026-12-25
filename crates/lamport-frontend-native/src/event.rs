//! Stored events and criteria, between the store and this protocol.
//!
//! What a client of another protocol stored is shown as that client gave it, its metadata
//! with the types it has. The body of an event is the record every frontend shares
//! ([`lamport_eventstore::record`]).

use std::collections::HashMap;

use lamport_eventstore::record;
use lamport_persistence::{Criterion, Stored, Tag};
use prost::Message as _;
use tonic::Status;

use crate::proto;
use crate::proto::value::Kind;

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

fn shown_tag(tag: Tag) -> proto::Tag {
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
