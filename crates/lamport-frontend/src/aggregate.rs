//! Aggregate events and snapshots as tagged events and keyed snapshots.
//!
//! Every context stores tagged events. The aggregate API is a view on them:
//!
//! - An event of an aggregate is a tagged event that carries the tags `<type>=<id>` and
//!   `AGGREGATE_ID=<id>`. Reading an aggregate selects by the second.
//! - Its aggregate sequence number is its global sequence. A client that appends "the next
//!   event" of an aggregate therefore names a sequence after the last event it read, and the
//!   append is accepted if the aggregate got no event at or after that sequence since.
//! - An aggregate's snapshots are the keyed snapshots under `sn-<id>`.
//! - Metadata of a tagged event is text. The record of an aggregate event keeps values of
//!   other types with their type, and the tagged API shows them as text.

use std::collections::HashMap;

use crate::proto::compat::{AGGREGATE_ID_TAG_KEY, AGGREGATE_SNAPSHOT_KEY_PREFIX};
use crate::proto::grpc::event::Event;
use crate::proto::grpc::meta_data_value::Data;
use crate::proto::grpc::{MetaDataValue, SerializedObject};
use crate::record::value_text;
use lamport_eventstore::record::{self, value::Kind};
use lamport_persistence::{Criterion, NewDcbEvent, Tag};
use prost::Message;

/// Metadata as a record keeps it: the text values, and the values of other types.
type Stored = (HashMap<String, String>, HashMap<String, record::Value>);

/// Splits metadata appended through the aggregate API into the text values and the typed
/// values a record keeps. A value of no type says nothing and is not stored.
fn stored_metadata(metadata: &HashMap<String, MetaDataValue>) -> Stored {
    let mut text = HashMap::new();
    let mut typed = HashMap::new();
    for (key, value) in metadata {
        let kind = match &value.data {
            Some(Data::TextValue(value)) => {
                text.insert(key.clone(), value.clone());
                continue;
            }
            Some(Data::NumberValue(value)) => Kind::Integer(*value),
            Some(Data::BooleanValue(value)) => Kind::Boolean(*value),
            Some(Data::DoubleValue(value)) => Kind::Real(*value),
            Some(Data::BytesValue(value)) => Kind::Binary(value.encode_to_vec()),
            None => continue,
        };
        typed.insert(key.clone(), record::Value { kind: Some(kind) });
    }
    (text, typed)
}

/// Returns the metadata the aggregate API replies with, from what a record keeps.
///
/// Bytes that do not read as a serialized object are returned as text.
fn replied_metadata(
    text: HashMap<String, String>,
    typed: HashMap<String, record::Value>,
) -> HashMap<String, MetaDataValue> {
    let typed = typed.into_iter().filter_map(|(key, value)| {
        let data = match &value.kind {
            Some(Kind::Integer(integer)) => Data::NumberValue(*integer),
            Some(Kind::Boolean(boolean)) => Data::BooleanValue(*boolean),
            Some(Kind::Real(real)) => Data::DoubleValue(*real),
            Some(Kind::Binary(bytes)) => SerializedObject::decode(bytes.as_slice())
                .map_or_else(|_| Data::TextValue(value_text(&value)), Data::BytesValue),
            None => return None,
        };
        Some((key, MetaDataValue { data: Some(data) }))
    });
    text.into_iter()
        .map(|(key, value)| {
            (
                key,
                MetaDataValue {
                    data: Some(Data::TextValue(value)),
                },
            )
        })
        .chain(typed)
        .collect()
}

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

/// Returns whether an event appended through the aggregate API belongs to an aggregate.
///
/// The aggregate type decides, not the identifier: an event that names an identifier but no
/// type is stored without tags and is not checked.
fn of_aggregate(event: &Event) -> bool {
    !event.aggregate_type.is_empty()
}

/// Turns an event appended through the aggregate API into the tagged event that is stored.
pub(crate) fn tagged(event: &Event) -> NewDcbEvent {
    let payload = event.payload.clone().unwrap_or_default();
    let tags = if of_aggregate(event) {
        vec![
            tag(&event.aggregate_type, &event.aggregate_identifier),
            tag(AGGREGATE_ID_TAG_KEY, &event.aggregate_identifier),
        ]
    } else {
        Vec::new()
    };
    let (metadata, typed_metadata) = stored_metadata(&event.meta_data);
    let body = record::Event {
        identifier: event.message_identifier.clone(),
        timestamp: event.timestamp,
        name: payload.r#type.clone(),
        version: payload.revision,
        payload: payload.data,
        metadata,
        typed_metadata,
        opaque_metadata: Vec::new(),
    };
    NewDcbEvent {
        timestamp: event.timestamp,
        name: payload.r#type,
        tags,
        body: body.encode_to_vec(),
    }
}

/// Selects the events of the aggregate `id`.
pub(crate) fn of(id: &str) -> Criterion {
    Criterion {
        names: Vec::new(),
        tags: vec![tag(AGGREGATE_ID_TAG_KEY, id)],
    }
}

/// Derives the consistency condition of an append through the aggregate API.
///
/// The append names, for each aggregate, the sequence it expects that aggregate's next
/// event at: the sequence number of the first event it carries for it. No event of any of
/// those aggregates may exist at or after the highest of these.
pub(crate) fn condition(events: &[Event]) -> Option<(i64, Vec<Criterion>)> {
    let mut expected: Vec<(&str, i64)> = Vec::new();
    for event in events.iter().filter(|event| of_aggregate(event)) {
        if !expected.iter().any(|(id, _)| *id == event.aggregate_identifier) {
            expected.push((&event.aggregate_identifier, event.aggregate_sequence_number));
        }
    }
    let marker = expected.iter().map(|(_, sequence)| *sequence).max()?;
    Some((marker, expected.iter().map(|(id, _)| of(id)).collect()))
}

/// Which sequence number an event that belongs to no aggregate is given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Numbering {
    /// Its global sequence, as for events of an aggregate. Event streams and aggregate reads.
    Sequence,
    /// Zero. Persistent streams.
    Zero,
}

/// Turns a stored tagged event into the event the aggregate API replies with.
///
/// The aggregate is read from the first tag that is not the aggregate identifier tag: its
/// key is the aggregate type and its value the identifier. An event without such a tag
/// belongs to no aggregate.
pub(crate) fn classic(sequence: i64, event: record::Event, tags: &[Tag], numbering: Numbering) -> Event {
    let aggregate = tags
        .iter()
        .find(|tag| tag.key != AGGREGATE_ID_TAG_KEY.as_bytes())
        .map(|tag| {
            (
                String::from_utf8_lossy(&tag.key).into_owned(),
                String::from_utf8_lossy(&tag.value).into_owned(),
            )
        });
    let numbered = aggregate.is_some() || numbering == Numbering::Sequence;
    let (aggregate_type, aggregate_identifier) = aggregate.unwrap_or_default();
    Event {
        message_identifier: event.identifier,
        aggregate_identifier,
        aggregate_sequence_number: if numbered { sequence } else { 0 },
        aggregate_type,
        timestamp: event.timestamp,
        meta_data: replied_metadata(event.metadata, event.typed_metadata),
        payload: Some(SerializedObject {
            r#type: event.name,
            revision: event.version,
            data: event.payload,
        }),
        snapshot: false,
    }
}

/// Returns the key an aggregate's snapshots are stored under.
pub(crate) fn snapshot_key(aggregate: &str) -> Vec<u8> {
    format!("{AGGREGATE_SNAPSHOT_KEY_PREFIX}{aggregate}").into_bytes()
}

/// Turns a snapshot appended through the aggregate API into the keyed snapshot that is stored.
pub(crate) fn keyed_snapshot(snapshot: &Event) -> record::Snapshot {
    let payload = snapshot.payload.clone().unwrap_or_default();
    let (metadata, typed_metadata) = stored_metadata(&snapshot.meta_data);
    record::Snapshot {
        name: payload.r#type,
        version: payload.revision,
        payload: payload.data,
        timestamp: snapshot.timestamp,
        metadata,
        typed_metadata,
    }
}

/// Turns a keyed snapshot into the snapshot event the aggregate API replies with.
///
/// The aggregate type is the last segment of the snapshot's dotted name.
pub(crate) fn classic_snapshot(aggregate: &str, sequence: i64, snapshot: record::Snapshot) -> Event {
    let aggregate_type = snapshot.name.rsplit('.').next().unwrap_or_default().to_owned();
    Event {
        message_identifier: String::new(),
        aggregate_identifier: aggregate.to_owned(),
        aggregate_sequence_number: sequence,
        aggregate_type,
        timestamp: snapshot.timestamp,
        meta_data: replied_metadata(snapshot.metadata, snapshot.typed_metadata),
        payload: Some(SerializedObject {
            r#type: snapshot.name,
            revision: snapshot.version,
            data: snapshot.payload,
        }),
        snapshot: false,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::proto::grpc::event::Event;
    use crate::proto::grpc::meta_data_value::Data;
    use crate::proto::grpc::{MetaDataValue, SerializedObject};
    use lamport_eventstore::record;
    use lamport_eventstore::record::value::Kind;
    use prost::Message;

    use super::{Numbering, classic, classic_snapshot, condition, keyed_snapshot, tagged};
    use crate::record::shown_event;

    fn stored_value(kind: Kind) -> record::Value {
        record::Value { kind: Some(kind) }
    }

    fn value(data: Data) -> MetaDataValue {
        MetaDataValue { data: Some(data) }
    }

    fn event(aggregate_type: &str, aggregate: &str, sequence: i64) -> Event {
        Event {
            message_identifier: "id".to_owned(),
            aggregate_identifier: aggregate.to_owned(),
            aggregate_sequence_number: sequence,
            aggregate_type: aggregate_type.to_owned(),
            timestamp: 7,
            payload: Some(SerializedObject {
                r#type: "com.example.Placed".to_owned(),
                revision: "2".to_owned(),
                data: b"data".to_vec(),
            }),
            ..Event::default()
        }
    }

    fn typed() -> HashMap<String, MetaDataValue> {
        HashMap::from([
            ("text".to_owned(), value(Data::TextValue("t".to_owned()))),
            ("number".to_owned(), value(Data::NumberValue(42))),
            ("flag".to_owned(), value(Data::BooleanValue(true))),
            ("ratio".to_owned(), value(Data::DoubleValue(1.5))),
            ("whole".to_owned(), value(Data::DoubleValue(2.0))),
            (
                "blob".to_owned(),
                value(Data::BytesValue(SerializedObject {
                    r#type: "bin".to_owned(),
                    revision: "r".to_owned(),
                    data: vec![1, 2, 3],
                })),
            ),
        ])
    }

    #[test]
    fn metadata_is_stored_with_its_types_and_nothing_beside_it() {
        let appended = Event {
            meta_data: typed(),
            ..event("Order", "o-1", 0)
        };

        let stored = record::Event::decode(tagged(&appended).body.as_slice()).unwrap();

        assert_eq!(stored.metadata, HashMap::from([("text".to_owned(), "t".to_owned())]));
        assert_eq!(
            stored.typed_metadata,
            HashMap::from([
                ("number".to_owned(), stored_value(Kind::Integer(42))),
                ("flag".to_owned(), stored_value(Kind::Boolean(true))),
                ("ratio".to_owned(), stored_value(Kind::Real(1.5))),
                ("whole".to_owned(), stored_value(Kind::Real(2.0))),
                (
                    "blob".to_owned(),
                    stored_value(Kind::Binary(b"\n\x03bin\x12\x01r\x1a\x03\x01\x02\x03".to_vec()))
                ),
            ])
        );
        assert_eq!(classic(1, stored, &[], Numbering::Sequence).meta_data, typed());
    }

    #[test]
    fn the_tagged_api_shows_typed_metadata_as_text() {
        let stored = record::Event::decode(
            tagged(&Event {
                meta_data: typed(),
                ..event("Order", "o-1", 0)
            })
            .body
            .as_slice(),
        )
        .unwrap();

        let shown = shown_event(stored).metadata;

        let expected: HashMap<String, String> = [
            ("text", "t"),
            ("number", "42"),
            ("flag", "true"),
            ("ratio", "1.5"),
            ("whole", "2.0"),
            ("blob", "CgNiaW4SAXIaAwECAw=="),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
        assert_eq!(shown, expected);
    }

    #[test]
    fn an_aggregate_event_is_tagged_with_its_type_and_its_identifier() {
        let stored = tagged(&event("Order", "order-1", 3));
        let tags: Vec<(&[u8], &[u8])> = stored
            .tags
            .iter()
            .map(|tag| (tag.key.as_slice(), tag.value.as_slice()))
            .collect();
        assert_eq!(
            tags,
            [
                (b"Order".as_slice(), b"order-1".as_slice()),
                (b"AGGREGATE_ID".as_slice(), b"order-1".as_slice())
            ]
        );
        assert_eq!(stored.name, "com.example.Placed");
        let body = record::Event::decode(stored.body.as_slice()).unwrap();
        assert_eq!((body.identifier.as_str(), body.version.as_str()), ("id", "2"));

        let read = classic(9, body, &stored.tags, Numbering::Sequence);
        assert_eq!(read, event("Order", "order-1", 9));
    }

    #[test]
    fn an_event_without_an_aggregate_type_is_stored_without_tags() {
        assert_eq!(tagged(&event("", "order-1", 0)).tags, []);
        assert_eq!(condition(&[event("", "order-1", 0)]), None);
    }

    #[test]
    fn the_condition_is_the_highest_first_sequence_of_the_aggregates_appended_to() {
        let events = [
            event("", "", 99),
            event("Order", "a", 4),
            event("Order", "a", 0),
            event("Order", "b", 6),
            event("Order", "c", 1),
        ];
        let (marker, criteria) = condition(&events).unwrap();
        assert_eq!(marker, 6);
        let aggregates: Vec<&[u8]> = criteria.iter().map(|one| one.tags[0].value.as_slice()).collect();
        assert_eq!(aggregates, [b"a", b"b", b"c"]);
    }

    #[test]
    fn an_event_of_no_aggregate_is_numbered_by_sequence_or_zero() {
        let body = record::Event::default();
        assert_eq!(
            classic(5, body.clone(), &[], Numbering::Sequence).aggregate_sequence_number,
            5
        );
        assert_eq!(classic(5, body, &[], Numbering::Zero).aggregate_sequence_number, 0);
    }

    #[test]
    fn a_snapshot_is_typed_by_the_last_segment_of_its_name() {
        let stored = keyed_snapshot(&event("Order", "order-1", 5));
        let read = classic_snapshot("order-1", 5, stored);
        assert_eq!(read.aggregate_type, "Placed");
        assert_eq!(read.message_identifier, "");
        assert_eq!(read.payload, event("", "", 0).payload);
    }
}
