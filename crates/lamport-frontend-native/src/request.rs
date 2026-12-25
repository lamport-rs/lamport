//! What a request may hold, decided on its bytes.
//!
//! Two bytes of a request can be an event, or a tag, that takes a hundred times as much in
//! memory. So a request is received whole, up to the bytes a call of its method may have, and
//! what is in it is counted ([`measure`]) before any of it is decoded.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use tokio_stream::StreamExt as _;
use tonic::{Code, Status};

use crate::{Limits, unbuilt};

/// The most bytes in a request beside the events of an append: what gRPC allows a message
/// unless told otherwise.
pub(crate) const REQUEST_BYTES: usize = 4 * 1024 * 1024;

/// Bytes an append may have beside those that are counted: its name, and what tells the
/// fields of the request apart.
const UNCOUNTED_BYTES: usize = 1024 * 1024;

/// The bytes that tell an event from the next, at the most.
const EVENT_PREFIX_BYTES: usize = 6;

/// The bytes that a tag or an entry of metadata counts beside its own, for what it takes in
/// memory.
const ENTRY_BYTES: usize = 128;

/// The bytes before a message: whether it is compressed, and its length.
const PREFIX_BYTES: usize = 5;

/// The path of an append.
const APPEND: &str = "/lamport.v1.Events/Append";

/// The path of a read.
const READ: &str = "/lamport.v1.Events/Read";

/// The path of making a subscription.
const CREATE: &str = "/lamport.v1.Subscriptions/Create";

/// The path of changing a subscription.
const CHANGE: &str = "/lamport.v1.Subscriptions/Change";

/// The path of consuming a subscription: the one call with a stream of requests. None of them
/// holds anything in any number, so each is held to its bytes only, where it is decoded.
const CONSUME: &str = "/lamport.v1.Subscriptions/Consume";

/// Whether the request of a call was decoded, and so got to the service.
#[derive(Debug, Clone, Default)]
struct Decoded(Arc<AtomicBool>);

/// Takes note that `request` was decoded. Every method of the service does so first.
pub(crate) fn decoded<T>(request: &tonic::Request<T>) {
    if let Some(Decoded(decoded)) = request.extensions().get() {
        decoded.store(true, Ordering::Relaxed);
    }
}

/// Lets a call on once its request is received and within `limits`.
///
/// A request that cannot be decoded is `INVALID_ARGUMENT`. The transport calls it a fault of
/// the server, after which a client would send its append again.
pub(crate) async fn check(State(limits): State<Limits>, request: Request, next: Next) -> Response {
    if request.uri().path() == CONSUME {
        return next.run(request).await;
    }
    let (mut parts, body) = request.into_parts();
    let received = match receive(parts.uri.path(), body, limits).await {
        Ok(received) => received,
        Err(refusal) => return refusal.into_http(),
    };
    let decoded = Decoded::default();
    parts.extensions.insert(decoded.clone());
    let response = next.run(Request::from_parts(parts, Body::from(received))).await;
    if decoded.0.load(Ordering::Relaxed) {
        return response;
    }
    match Status::from_header_map(response.headers()) {
        Some(refusal) if refusal.code() == Code::Internal => Status::invalid_argument(refusal.message()).into_http(),
        _ => response,
    }
}

/// Receives the request of a call to `path`, which is one message with its prefix.
///
/// # Errors
///
/// Returns the refusal of a request that is larger than `limits` allow, as soon as it says so.
async fn receive(path: &str, body: Body, limits: Limits) -> Result<Vec<u8>, Status> {
    let most = if path == APPEND {
        largest_append(limits)
    } else {
        REQUEST_BYTES
    };
    let mut received = Vec::new();
    let mut chunks = body.into_data_stream();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(|_broken| Status::cancelled("the request ended before it was whole"))?;
        received.extend_from_slice(&chunk);
        if let Some(announced) = announced(&received) {
            if announced > most {
                return Err(Status::resource_exhausted(format!(
                    "the request has {announced} bytes, more than the {most} this server allows"
                )));
            }
            if received.len() - PREFIX_BYTES > announced {
                return Err(Status::invalid_argument("the call has more than one request"));
            }
        }
    }
    // One that is not whole, or is compressed, is refused where it would be decoded.
    if announced(&received) == Some(received.len().saturating_sub(PREFIX_BYTES)) && received[0] == 0 {
        measure(path, &received[PREFIX_BYTES..], limits)?;
    }
    Ok(received)
}

/// The most bytes an append may have. The next check of its events is the exact one.
fn largest_append(limits: Limits) -> usize {
    limits
        .append_events
        .saturating_mul(EVENT_PREFIX_BYTES)
        .saturating_add(limits.append_bytes)
        .saturating_add(REQUEST_BYTES + UNCOUNTED_BYTES)
}

/// The length of the message that `received` begins with, by its prefix.
fn announced(received: &[u8]) -> Option<usize> {
    let length = received.get(1..PREFIX_BYTES)?.try_into().ok()?;
    usize::try_from(u32::from_be_bytes(length)).ok()
}

/// Refuses `message`, the request of a call to `path`, if it holds more than `limits` allow, or
/// asks for what is not built and has no limit yet.
///
/// The leader of a context comes to the same answer for an append as the node that sent it on,
/// so the name of the append, which that node may add, does not count.
fn measure(path: &str, message: &[u8], limits: Limits) -> Result<(), Status> {
    let mut events = Count::new("events in the append", limits.append_events);
    let mut event_bytes = Count::new("bytes in the events of the append", limits.append_bytes);
    let mut terms = Count::new("tags and names in the criteria", limits.criteria_terms);
    let mut condition_bytes = Count::new("bytes in the conditions of the append", REQUEST_BYTES);
    match path {
        APPEND => {
            for field in Fields(message) {
                match field? {
                    (1, event) => {
                        events.add(1)?;
                        event_bytes.add(event.len())?;
                        for part in Fields(event) {
                            // Metadata and tags.
                            if let (6 | 7, _) = part? {
                                event_bytes.add(ENTRY_BYTES)?;
                            }
                        }
                    }
                    (2, condition) => {
                        condition_bytes.add(condition.len())?;
                        let mut bare = true;
                        for part in Fields(condition) {
                            if let (2, criterion) = part? {
                                bare = false;
                                terms.add(terms_of(criterion)?)?;
                            }
                        }
                        // A search of its own like one with a criterion.
                        terms.add(usize::from(bare))?;
                    }
                    (3, _) => return Err(unbuilt("`handled`")),
                    (5, _) => return Err(unbuilt("`messages`")),
                    _ => {}
                }
            }
        }
        READ => {
            for field in Fields(message) {
                if let (1, criterion) = field? {
                    terms.add(terms_of(criterion)?)?;
                }
            }
        }
        CREATE | CHANGE => {
            let criteria = if path == CREATE { 2 } else { 3 };
            for field in Fields(message) {
                match field? {
                    (number, any) if number == criteria => {
                        for part in Fields(any) {
                            if let (1, criterion) = part? {
                                terms.add(terms_of(criterion)?)?;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        // The others hold nothing in any number.
        _ => {}
    }
    Ok(())
}

/// How many tags and names a criterion asks for. One that asks for nothing is a search too.
fn terms_of(criterion: &[u8]) -> Result<usize, Status> {
    let mut terms = 0;
    for part in Fields(criterion) {
        if let (1 | 2, _) = part? {
            terms += 1;
        }
    }
    Ok(terms.max(1))
}

/// How much there is of something, and may be.
struct Count {
    what: &'static str,
    most: usize,
    found: usize,
}

impl Count {
    fn new(what: &'static str, most: usize) -> Self {
        Self { what, most, found: 0 }
    }

    fn add(&mut self, more: usize) -> Result<(), Status> {
        self.found = self.found.saturating_add(more);
        if self.found > self.most {
            return Err(Status::resource_exhausted(format!(
                "there are more {} than the {} this server allows",
                self.what, self.most
            )));
        }
        Ok(())
    }
}

/// The fields of an encoded message: the number of each, and the bytes of one that has a
/// length. The others are shown as empty.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    /// Takes the next field, or returns `None` if what is left is none.
    fn take(&mut self) -> Option<(usize, &'a [u8])> {
        let key = self.varint()?;
        let bytes = match key & 7 {
            0 => {
                self.varint()?;
                &[]
            }
            1 => self.bytes(8).map(|_| &[][..])?,
            2 => {
                let length = self.varint()?;
                self.bytes(length)?
            }
            5 => self.bytes(4).map(|_| &[][..])?,
            _ => return None,
        };
        Some((key >> 3, bytes))
    }

    fn varint(&mut self) -> Option<usize> {
        prost::decode_length_delimiter(&mut self.0).ok()
    }

    fn bytes(&mut self, length: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(taken)
    }
}

impl<'a> Iterator for Fields<'a> {
    type Item = Result<(usize, &'a [u8]), Status>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        let field = self.take();
        if field.is_none() {
            self.0 = &[];
        }
        Some(field.ok_or_else(|| Status::invalid_argument("the request is not a message of this protocol")))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use axum::body::Body;
    use prost::Message as _;
    use tonic::{Code, Status};

    use super::{APPEND, CHANGE, CREATE, ENTRY_BYTES, READ, measure, receive};
    use crate::Limits;
    use crate::proto::value::Kind;
    use crate::proto::{
        AppendRequest, ChangeRequest, Condition, CreateRequest, Criteria, Criterion, Event, ReadRequest, Tag, Value,
    };

    const LIMITS: Limits = Limits {
        criteria_terms: 4,
        append_events: 3,
        append_bytes: 1_000,
        segments: 8,
    };

    fn code(outcome: Result<(), Status>) -> Code {
        outcome.map_or_else(|refusal| refusal.code(), |()| Code::Ok)
    }

    fn append(events: Vec<Event>, conditions: Vec<Condition>) -> Code {
        let request = AppendRequest {
            events,
            conditions,
            write_id: "w".repeat(5_000),
            ..AppendRequest::default()
        };
        code(measure(APPEND, &request.encode_to_vec(), LIMITS))
    }

    fn criterion(names: usize, tags: usize) -> Criterion {
        Criterion {
            tags: vec![Tag::default(); tags],
            names: vec![String::new(); names],
        }
    }

    #[test]
    fn an_append_is_held_to_its_events_and_what_they_take() {
        let event = |payload, tags, entries: u8| Event {
            time: -1,
            payload: vec![1; payload],
            tags: vec![Tag::default(); tags],
            metadata: (0..entries)
                .map(|entry| {
                    (
                        entry.to_string(),
                        Value {
                            kind: Some(Kind::Real(1.5)),
                        },
                    )
                })
                .collect::<HashMap<_, _>>(),
            ..Event::default()
        };
        assert_eq!(append(vec![event(0, 0, 0); 3], Vec::new()), Code::Ok);
        assert_eq!(append(vec![event(0, 0, 0); 4], Vec::new()), Code::ResourceExhausted);
        for (tags, entries) in [(0, 0), (2, 0), (0, 2), (1, 3)] {
            let taken = event(500, tags, entries).encoded_len() - 500 + (tags + usize::from(entries)) * ENTRY_BYTES;
            let most = event(1_000 - taken, tags, entries);
            assert_eq!(append(vec![most], Vec::new()), Code::Ok, "{tags} {entries}");
            let more = event(1_001 - taken, tags, entries);
            assert_eq!(
                append(vec![more], Vec::new()),
                Code::ResourceExhausted,
                "{tags} {entries}"
            );
        }
    }

    #[test]
    fn criteria_are_held_to_their_tags_and_names() {
        let condition = |criteria| Condition { next: 7, criteria };
        for (criteria, expected) in [
            (vec![criterion(2, 2)], Code::Ok),
            (vec![criterion(1, 0), criterion(0, 3)], Code::Ok),
            (vec![criterion(0, 0); 4], Code::Ok),
            (vec![criterion(3, 2)], Code::ResourceExhausted),
            (vec![criterion(0, 0); 5], Code::ResourceExhausted),
        ] {
            let read = ReadRequest {
                criteria: criteria.clone(),
                from: 3,
                tags: true,
                ..ReadRequest::default()
            };
            assert_eq!(code(measure(READ, &read.encode_to_vec(), LIMITS)), expected, "{read:?}");
            assert_eq!(append(Vec::new(), vec![condition(criteria.clone())]), expected);
            let create = CreateRequest {
                name: "n".repeat(9),
                criteria: Some(Criteria { any: criteria.clone() }),
                ..CreateRequest::default()
            };
            assert_eq!(code(measure(CREATE, &create.encode_to_vec(), LIMITS)), expected);
            let change = ChangeRequest {
                version: "v".repeat(9),
                criteria: Some(Criteria { any: criteria }),
                ..ChangeRequest::default()
            };
            assert_eq!(code(measure(CHANGE, &change.encode_to_vec(), LIMITS)), expected);
        }
        assert_eq!(append(Vec::new(), vec![condition(Vec::new()); 4]), Code::Ok);
        assert_eq!(
            append(Vec::new(), vec![condition(Vec::new()); 5]),
            Code::ResourceExhausted
        );
    }

    #[test]
    fn what_is_no_message_is_refused() {
        // An event that says it is longer than what follows, one that breaks off, and a group.
        for bytes in [&[0x0a, 9, 1][..], &[0x0a], &[0x0b, 0x0c], &[0xff; 11]] {
            assert_eq!(code(measure(APPEND, bytes, LIMITS)), Code::InvalidArgument, "{bytes:?}");
        }
        // A field this server does not know is none of its matter.
        assert_eq!(
            code(measure(APPEND, &[0xf8, 1, 1, 0xfd, 1, 0, 0, 0, 0], LIMITS)),
            Code::Ok
        );
    }

    fn framed(message: &[u8]) -> Vec<u8> {
        let length = u32::try_from(message.len()).unwrap().to_be_bytes();
        [&[0], &length[..], message].concat()
    }

    #[tokio::test]
    async fn a_request_is_received_as_it_came_if_it_is_within_the_limits() {
        let request = framed(&AppendRequest::default().encode_to_vec());
        let received = receive(APPEND, Body::from(request.clone()), LIMITS).await;
        assert_eq!(received.unwrap(), request);

        // Millions of events, of two bytes each.
        let many = framed(&[0x0a, 0].repeat(1_000_000));
        let refusal = receive(APPEND, Body::from(many), LIMITS).await.unwrap_err();
        assert_eq!(refusal.code(), Code::ResourceExhausted);

        // The length alone is enough.
        let refusal = receive(READ, Body::from(vec![0, 1, 0, 0, 0]), LIMITS)
            .await
            .unwrap_err();
        assert_eq!(refusal.code(), Code::ResourceExhausted);

        // A second request would not be counted.
        let two = [framed(&[]), framed(&[0x0a, 0].repeat(9))].concat();
        let refusal = receive(READ, Body::from(two), LIMITS).await.unwrap_err();
        assert_eq!(refusal.code(), Code::InvalidArgument);
    }
}
