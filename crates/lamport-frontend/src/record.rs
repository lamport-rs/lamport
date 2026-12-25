//! How the events and snapshots of this protocol are stored: as the records every frontend
//! shares ([`lamport_eventstore::record`]).
//!
//! The protocol's `dcb.Event` and `dcb.Snapshot` carry the record's text fields under the
//! same numbers and types, so a tagged event or snapshot is stored as it is, without
//! converting or copying a payload; the tests below hold them to that. A record can also
//! hold metadata of other types than text, which only the aggregate API writes. The tagged
//! API shows those values as text. Every body this frontend writes or reads goes through
//! here, or through the record types themselves.

use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use lamport_eventstore::record::{self, value::Kind};
use prost::Message as _;
use tonic::Status;

use crate::decode;
use crate::proto::grpc::event::dcb;

/// Returns the stored body of `event`.
pub(crate) fn event_body(event: &dcb::Event) -> Vec<u8> {
    event.encode_to_vec()
}

/// Reads the record a stored event body holds.
pub(crate) fn stored_event(body: &[u8]) -> Result<record::Event, Status> {
    decode(body)
}

/// Returns `event` as the tagged API shows it, with its metadata all text.
pub(crate) fn shown_event(event: record::Event) -> dcb::Event {
    dcb::Event {
        metadata: shown_metadata(event.metadata, &event.typed_metadata),
        identifier: event.identifier,
        timestamp: event.timestamp,
        name: event.name,
        version: event.version,
        payload: event.payload,
    }
}

/// Returns the stored body of `snapshot`.
pub(crate) fn snapshot_body(snapshot: &dcb::Snapshot) -> Vec<u8> {
    snapshot.encode_to_vec()
}

/// Reads the record a stored snapshot body holds.
pub(crate) fn stored_snapshot(body: &[u8]) -> Result<record::Snapshot, Status> {
    decode(body)
}

/// Returns `snapshot` as the tagged API shows it, with its metadata all text.
pub(crate) fn shown_snapshot(snapshot: record::Snapshot) -> dcb::Snapshot {
    dcb::Snapshot {
        metadata: shown_metadata(snapshot.metadata, &snapshot.typed_metadata),
        name: snapshot.name,
        version: snapshot.version,
        payload: snapshot.payload,
        timestamp: snapshot.timestamp,
    }
}

/// Returns the text metadata of a record together with its typed metadata as text.
pub(crate) fn shown_metadata(
    mut text: HashMap<String, String>,
    typed: &HashMap<String, record::Value>,
) -> HashMap<String, String> {
    text.extend(typed.iter().map(|(key, value)| (key.clone(), value_text(value))));
    text
}

/// Renders a metadata value of another type than text as text.
///
/// A real number always has a fraction, so `1` is `1.0`, as Java clients render a double.
/// Bytes are base64.
pub(crate) fn value_text(value: &record::Value) -> String {
    match value.kind {
        Some(Kind::Integer(integer)) => integer.to_string(),
        Some(Kind::Boolean(boolean)) => boolean.to_string(),
        Some(Kind::Real(real)) if real.is_finite() && real.fract() == 0.0 && real.abs() < 1e7 => {
            format!("{real:.1}")
        }
        Some(Kind::Real(real)) => real.to_string(),
        Some(Kind::Binary(ref bytes)) => BASE64.encode(bytes),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use lamport_eventstore::record;
    use prost::Message as _;

    use super::{event_body, shown_event, shown_snapshot, snapshot_body, stored_event, stored_snapshot};
    use crate::proto::grpc::SerializedObject;
    use crate::proto::grpc::event::dcb;

    fn metadata() -> HashMap<String, String> {
        HashMap::from([("correlation".to_owned(), "c-1".to_owned())])
    }

    #[test]
    fn an_event_is_stored_as_its_record() {
        let event = dcb::Event {
            identifier: "e-1".to_owned(),
            timestamp: 1_700_000_000_123,
            name: "OrderPlaced".to_owned(),
            version: "2".to_owned(),
            payload: vec![0, 1, 2, 255],
            metadata: metadata(),
        };
        let expected = record::Event {
            identifier: "e-1".to_owned(),
            timestamp: 1_700_000_000_123,
            name: "OrderPlaced".to_owned(),
            version: "2".to_owned(),
            payload: vec![0, 1, 2, 255],
            metadata: metadata(),
            opaque_metadata: Vec::new(),
            typed_metadata: HashMap::new(),
        };
        let body = event_body(&event);
        assert_eq!(body, expected.encode_to_vec());
        assert_eq!(record::Event::decode(body.as_slice()).unwrap(), expected);
        assert_eq!(shown_event(stored_event(&expected.encode_to_vec()).unwrap()), event);
    }

    #[test]
    fn a_snapshot_is_stored_as_its_record() {
        let snapshot = dcb::Snapshot {
            name: "OrderState".to_owned(),
            version: "3".to_owned(),
            payload: vec![9, 8, 7],
            timestamp: 1_700_000_000_456,
            metadata: metadata(),
        };
        let expected = record::Snapshot {
            name: "OrderState".to_owned(),
            version: "3".to_owned(),
            payload: vec![9, 8, 7],
            timestamp: 1_700_000_000_456,
            metadata: metadata(),
            typed_metadata: HashMap::new(),
        };
        let body = snapshot_body(&snapshot);
        assert_eq!(body, expected.encode_to_vec());
        assert_eq!(record::Snapshot::decode(body.as_slice()).unwrap(), expected);
        assert_eq!(
            shown_snapshot(stored_snapshot(&expected.encode_to_vec()).unwrap()),
            snapshot
        );
    }

    #[test]
    fn a_serialized_object_in_metadata_is_stored_as_the_binary_value_of_a_record() {
        let object = SerializedObject {
            r#type: "com.example.Trace".to_owned(),
            revision: "2".to_owned(),
            data: vec![0, 1, 255],
        };
        let expected = record::Binary {
            r#type: "com.example.Trace".to_owned(),
            version: "2".to_owned(),
            data: vec![0, 1, 255],
        };
        assert_eq!(object.encode_to_vec(), expected.encode_to_vec());
    }
}
