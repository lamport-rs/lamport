//! Decodes requests, and rejects those that the contract doesn't cover.
//!
//! The generated code ignores fields that it doesn't have, so the server would execute a request without
//! the behavior that a newer client asked for. The number of fields is limited as well, because two bytes
//! on the wire can become a name that uses 24 in memory. Both are checked before the request is decoded.
//! An append has limits of its own, which [`crate::append`] checks.
//!
//! Responses are not checked: clients ignore what they don't support.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::LazyLock;

use prost::bytes::Buf as _;
use prost::{Message, Name};
use prost_types::{DescriptorProto, FileDescriptorSet};
use tonic::Status;
use tonic::codec::{BufferSettings, DecodeBuf, Decoder};
use tonic_prost::ProstEncoder;

use crate::failure::{failed, invalid, too_large};
use crate::proto::common::ErrorReason;

/// Number of fields in a request, including those of the messages in it.
pub(crate) const MAX_FIELDS: usize = 65_536;

static CONTRACT: LazyLock<Contract> = LazyLock::new(|| {
    let files: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/contract.bin"));
    Contract::new(&FileDescriptorSet::decode(files).expect("the build script wrote the file"))
});

/// The codec of the generated services and clients.
#[derive(Debug)]
pub(crate) struct Codec<T, U>(PhantomData<(T, U)>);

impl<T, U> Default for Codec<T, U> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T, U> tonic::codec::Codec for Codec<T, U>
where
    T: Message + Send + 'static,
    U: Message + Name + Default + Send + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = ProstEncoder<T>;
    type Decoder = Checked<U>;

    fn encoder(&mut self) -> Self::Encoder {
        ProstEncoder::new(BufferSettings::default())
    }

    fn decoder(&mut self) -> Self::Decoder {
        Checked {
            request: CONTRACT.requests.get(&U::full_name()).copied(),
            message: PhantomData,
        }
    }
}

/// Decodes messages of the type `U`.
#[derive(Debug)]
pub(crate) struct Checked<U> {
    /// The index of the message in the contract, if it is a request.
    request: Option<usize>,
    message: PhantomData<U>,
}

impl<U: Message + Default> Decoder for Checked<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        let encoded = src.copy_to_bytes(src.remaining());
        decode_as(self.request, &encoded, MAX_FIELDS).map(Some)
    }
}

/// Decodes a message of the type `U`. A request with a field that the contract doesn't have is rejected.
pub(crate) fn decode<U: Message + Name + Default>(encoded: &[u8]) -> Result<U, Status> {
    decode_as(CONTRACT.requests.get(&U::full_name()).copied(), encoded, MAX_FIELDS)
}

/// Decodes a message as [`decode`] does, with any number of fields. The caller has counted them.
pub(crate) fn decode_counted<U: Message + Name + Default>(encoded: &[u8]) -> Result<U, Status> {
    decode_as(CONTRACT.requests.get(&U::full_name()).copied(), encoded, usize::MAX)
}

fn decode_as<U: Message + Default>(request: Option<usize>, encoded: &[u8], fields: usize) -> Result<U, Status> {
    if let Some(request) = request {
        let mut left = fields;
        CONTRACT.check(request, encoded, &mut left)?;
    }
    U::decode(encoded).map_err(|_error| undecodable())
}

/// Whether the client of the method at `path` sends more than one message.
pub(crate) fn is_stream(path: &str) -> bool {
    method(path).is_some_and(|method| method.is_stream)
}

/// Returns the method at `path`, if the contract has one.
pub(crate) fn method(path: &str) -> Option<&'static Method> {
    CONTRACT.methods.get(path)
}

/// Returns every method of the contract.
#[cfg(test)]
pub(crate) fn methods() -> impl Iterator<Item = &'static Method> {
    CONTRACT.methods.values()
}

fn undecodable() -> Status {
    invalid("the message can't be decoded")
}

/// What the contract says about its messages.
struct Contract {
    messages: Vec<Fields>,
    /// The index of each message that is a request, by its full name.
    requests: HashMap<String, usize>,
    /// Each method by its path.
    methods: HashMap<String, Method>,
}

/// What the contract says about a method.
#[derive(Debug)]
pub(crate) struct Method {
    /// The service with its package, such as `lamport.events.v1.EventsService`.
    pub(crate) service: String,
    pub(crate) name: String,
    /// The path of its calls, such as `/lamport.events.v1.EventsService/Read`.
    pub(crate) path: String,
    /// Whether the client sends more than one message.
    is_stream: bool,
}

/// The number of each field of a message, and the index of the message in it, if it contains one.
type Fields = HashMap<u64, Option<usize>>;

impl Contract {
    fn new(files: &FileDescriptorSet) -> Self {
        let mut found = Vec::new();
        for file in &files.file {
            for message in &file.message_type {
                collect(file.package(), message, &mut found);
            }
        }
        let indexes: HashMap<_, _> = found.iter().map(|(name, _)| name.as_str()).zip(0..).collect();
        // A type is written with a dot before its full name.
        let index = |name: &str| indexes.get(name.trim_start_matches('.')).copied();
        let fields = |message: &DescriptorProto| {
            let fields = message.field.iter();
            fields
                .map(|field| (u64::from(field.number().unsigned_abs()), index(field.type_name())))
                .collect()
        };
        let services = files.file.iter().flat_map(|file| &file.service);
        let requests = services.flat_map(|service| &service.method).filter_map(|method| {
            let name = method.input_type().trim_start_matches('.');
            Some((name.to_owned(), index(name)?))
        });
        let methods = files.file.iter().flat_map(|file| {
            file.service.iter().flat_map(move |service| {
                service.method.iter().map(move |method| {
                    let full_name = format!("{}.{}", file.package(), service.name());
                    let method = Method {
                        path: format!("/{full_name}/{}", method.name()),
                        service: full_name,
                        name: method.name().to_owned(),
                        is_stream: method.client_streaming(),
                    };
                    (method.path.clone(), method)
                })
            })
        });
        Self {
            methods: methods.collect(),
            requests: requests.collect(),
            messages: found.iter().map(|(_, message)| fields(message)).collect(),
        }
    }

    /// Rejects `encoded`, a message with the index `message`, if it has a field that is not in the
    /// contract, or more than `left` fields.
    ///
    /// No message of the contract contains its own type, so the depth has a limit.
    fn check(&self, message: usize, encoded: &[u8], left: &mut usize) -> Result<(), Status> {
        for field in fields(encoded) {
            let (number, content) = field?;
            *left = left
                .checked_sub(1)
                .ok_or_else(|| too_large(format!("a message can have at most {MAX_FIELDS} fields")))?;
            let Some(contained) = self.messages[message].get(&number) else {
                return Err(failed(
                    ErrorReason::FieldUnknown,
                    format!("the server doesn't support the field {number} of a message in the request"),
                ));
            };
            if let Some(contained) = contained {
                self.check(*contained, content, left)?;
            }
        }
        Ok(())
    }
}

/// Adds `message` and the messages that are declared in it, each with its full name.
fn collect<'a>(scope: &str, message: &'a DescriptorProto, found: &mut Vec<(String, &'a DescriptorProto)>) {
    let name = format!("{scope}.{}", message.name());
    for nested in &message.nested_type {
        collect(&name, nested, found);
    }
    found.push((name, message));
}

/// Returns the fields of an encoded message: the number of each, and its content if it has a length.
pub(crate) fn fields(mut encoded: &[u8]) -> impl Iterator<Item = Result<(u64, &[u8]), Status>> {
    std::iter::from_fn(move || {
        if encoded.is_empty() {
            return None;
        }
        let next = field(&mut encoded).ok_or_else(undecodable);
        if next.is_err() {
            encoded = &[];
        }
        Some(next)
    })
}

/// Takes the next field from `encoded`: its number, and its content if it has a length.
fn field<'a>(encoded: &mut &'a [u8]) -> Option<(u64, &'a [u8])> {
    let key = prost::encoding::decode_varint(encoded).ok()?;
    let length = match key & 7 {
        0 => {
            prost::encoding::decode_varint(encoded).ok()?;
            0
        }
        1 => 8,
        2 => usize::try_from(prost::encoding::decode_varint(encoded).ok()?).ok()?,
        5 => 4,
        _ => return None,
    };
    let (content, rest) = encoded.split_at_checked(length)?;
    *encoded = rest;
    let number = key >> 3;
    (number > 0).then_some((number, content))
}

#[cfg(test)]
mod tests {
    use prost::Message as _;
    use prost_types::FileDescriptorSet;
    use tonic::Code;

    use super::{CONTRACT, MAX_FIELDS};
    use crate::proto::commands::handle_request::Kind;
    use crate::proto::commands::{Command, HandleRequest, InvokeRequest, Unsubscribe};
    use crate::proto::common::{Binary, Value, value};

    #[test]
    fn only_handlers_and_consumers_send_more_than_one_message() {
        let methods = CONTRACT.methods.keys();
        let mut streams: Vec<_> = methods.filter(|path| super::is_stream(path)).collect();
        streams.sort_unstable();
        assert_eq!(
            streams,
            [
                "/lamport.commands.v1.CommandsService/Handle",
                "/lamport.queries.v1.QueriesService/Handle",
                "/lamport.subscriptions.v1.SubscriptionsService/Consume"
            ]
        );
    }

    #[test]
    fn every_file_of_the_contract_sets_the_java_options() {
        let files: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/contract.bin"));
        let contract = FileDescriptorSet::decode(files).unwrap();
        for file in contract.file.iter().filter(|file| file.name().starts_with("lamport/")) {
            let options = file.options.clone().unwrap_or_default();
            assert_eq!(options.java_multiple_files, Some(true), "{}", file.name());
            assert_eq!(
                options.java_package,
                Some(format!("rs.{}", file.package())),
                "{}",
                file.name()
            );
        }
    }

    fn check(request: &str, encoded: &[u8]) -> Result<(), Code> {
        let request = CONTRACT.requests[&format!("lamport.commands.v1.{request}")];
        let mut left = MAX_FIELDS;
        let checked = CONTRACT.check(request, encoded, &mut left);
        checked.map_err(|status| status.code())
    }

    /// Wraps `content` in the field `number`.
    fn within(number: u8, content: &[u8]) -> Vec<u8> {
        let mut field = vec![number << 3 | 2];
        prost::encode_length_delimiter(content.len(), &mut field).unwrap();
        field.extend_from_slice(content);
        field
    }

    #[test]
    fn no_message_contains_its_own_type() {
        fn repeats(message: usize, above: &[usize]) -> bool {
            let above = [above, &[message]].concat();
            let mut contained = CONTRACT.messages[message].values().flatten();
            contained.any(|contained| above.contains(contained) || repeats(*contained, &above))
        }
        assert!((0..CONTRACT.messages.len()).all(|message| !repeats(message, &[])));
    }

    #[test]
    fn requests_are_checked_and_responses_are_not() {
        let mut requests: Vec<_> = CONTRACT.requests.keys().map(String::as_str).collect();
        requests.sort_unstable();
        assert_eq!(
            requests,
            [
                "lamport.admin.v1.CreateContextRequest",
                "lamport.admin.v1.DeleteContextRequest",
                "lamport.admin.v1.ListContextsRequest",
                "lamport.commands.v1.HandleRequest",
                "lamport.commands.v1.InvokeRequest",
                "lamport.events.v1.AppendRequest",
                "lamport.events.v1.FindRequest",
                "lamport.events.v1.FollowRequest",
                "lamport.events.v1.ReadRequest",
                "lamport.queries.v1.AskRequest",
                "lamport.queries.v1.HandleRequest",
                "lamport.queries.v1.WatchRequest",
                "lamport.snapshots.v1.DeleteRequest",
                "lamport.snapshots.v1.GetRequest",
                "lamport.snapshots.v1.StoreRequest",
                "lamport.subscriptions.v1.ChangeRequest",
                "lamport.subscriptions.v1.ConsumeRequest",
                "lamport.subscriptions.v1.CreateRequest",
                "lamport.subscriptions.v1.DeleteRequest",
                "lamport.subscriptions.v1.ListRequest",
                "lamport.subscriptions.v1.PauseRequest",
                "lamport.subscriptions.v1.ResetRequest",
                "lamport.subscriptions.v1.ResumeRequest"
            ]
        );
    }

    #[test]
    fn accepts_a_request_with_every_kind_of_field() {
        let kinds = [
            value::Kind::Text("text".to_owned()),
            value::Kind::Integer(-1),
            value::Kind::Boolean(true),
            value::Kind::Real(0.5),
            value::Kind::Binary(Binary {
                r#type: "type".to_owned(),
                version: "1".to_owned(),
                data: vec![0xff; 300],
            }),
        ];
        let metadata = kinds.into_iter().zip('a'..);
        let command = Command {
            id: "id".to_owned(),
            name: "name".to_owned(),
            version: "1".to_owned(),
            routing_key: "key".to_owned(),
            priority: i64::MIN,
            payload: vec![0xff; 300],
            metadata: metadata
                .map(|(kind, key)| (key.to_string(), Value { kind: Some(kind) }))
                .collect(),
        };
        let request = InvokeRequest {
            command: Some(command),
            timeout_ms: Some(u32::MAX),
        };
        assert_eq!(check("InvokeRequest", &request.encode_to_vec()), Ok(()));
    }

    #[test]
    fn rejects_an_unknown_field_at_any_depth() {
        let unknown = [15 << 3, 1];
        assert_eq!(check("InvokeRequest", &unknown), Err(Code::Unimplemented));
        let command = within(1, &unknown);
        assert_eq!(check("InvokeRequest", &command), Err(Code::Unimplemented));
        // In a value of the metadata: request, command, entry, value.
        let value = within(1, &within(7, &within(2, &unknown)));
        assert_eq!(check("InvokeRequest", &value), Err(Code::Unimplemented));
        let subscription = within(2, &within(1, &unknown));
        assert_eq!(check("HandleRequest", &subscription), Err(Code::Unimplemented));
    }

    #[test]
    fn rejects_a_message_that_is_none() {
        let broken: [&[u8]; 6] = [
            &[0xff],             // a key that doesn't end
            &[1 << 3 | 2, 5, 0], // content that is shorter than its length
            &[1 << 3 | 1, 0],    // eight bytes that are one
            &[1 << 3 | 5, 0],    // four bytes that are one
            &[1 << 3 | 3],       // a group
            &[2, 0],             // the field number 0
        ];
        for encoded in broken {
            assert_eq!(
                check("InvokeRequest", encoded),
                Err(Code::InvalidArgument),
                "{encoded:?}"
            );
        }
    }

    #[test]
    fn rejects_more_fields_than_the_limit() {
        let request = |names| HandleRequest {
            kind: Some(Kind::Unsubscribe(Unsubscribe {
                names: vec![String::new(); names],
            })),
        };
        // The field with the message counts as well.
        let most = request(MAX_FIELDS - 1).encode_to_vec();
        assert_eq!(check("HandleRequest", &most), Ok(()));
        let more = request(MAX_FIELDS).encode_to_vec();
        assert_eq!(check("HandleRequest", &more), Err(Code::ResourceExhausted));
    }
}
