//! Checks the values of a request against the rules of the contract.

use std::collections::HashMap;
use std::time::Duration;

use axum::http::HeaderMap;
use lamport_gateway::{Command, Error, Query};
use lamport_security::SYSTEM;
use prost::Message;
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::failure::{failed, invalid, too_large};
use crate::proto::commands::{self, Subscription, answer};
use crate::proto::common::{ErrorReason, Value, value};
use crate::proto::queries::{
    self, Completed, DeliveryResults, QueryResult, Update, UpdatesCompleted, completed, updates_completed,
};

/// Size of an encoded message, in bytes.
pub const MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// Size of an encoded command, query, answer, or message with results, in bytes. It leaves room for the message around it.
const MAX_CONTENT_BYTES: usize = MAX_MESSAGE_BYTES - 64 * 1024;

pub(crate) const MAX_ID_CHARACTERS: usize = 128;
/// Size of the name of a command or a query.
const MAX_NAME_BYTES: usize = 2048;
const MAX_HANDLER_NAME_BYTES: usize = 255;
const MAX_CONTEXT_CHARACTERS: usize = 255;
const MAX_LOAD_FACTOR: u32 = 10_000;

/// The time that a sender waits if it sets none.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// Memory of an entry of the metadata beside its content. The map keeps some of its space free.
const ENTRY_BYTES: usize = 2 * size_of::<(String, Value)>();

/// The metadata that names the context of a call.
pub(crate) const CONTEXT: &str = "lamport-context";

/// Returns the context of a call.
pub(crate) fn context(metadata: &MetadataMap) -> Result<String, Status> {
    context_in(metadata.as_ref())
}

/// Returns the context of the call with these `headers`, which are its metadata.
pub(crate) fn context_in(headers: &HeaderMap) -> Result<String, Status> {
    let mut contexts = headers.get_all(CONTEXT).iter();
    let Some(context) = contexts.next() else {
        return Err(invalid(format!(
            "the metadata `{CONTEXT}`, which names the context, is missing"
        )));
    };
    let context = context.as_bytes();
    if contexts.next().is_some() || !visible(context, MAX_CONTEXT_CHARACTERS) {
        return Err(invalid(format!(
            "`{CONTEXT}` must be one value of 1 to {MAX_CONTEXT_CHARACTERS} visible ASCII characters"
        )));
    }
    Ok(String::from_utf8_lossy(context).into_owned())
}

/// Checks the name of a context to create or delete.
///
/// A [`context`] of a call can have more characters. No context with them exists.
pub(crate) fn context_name(name: &str) -> Result<(), Status> {
    let allowed = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.@".contains(&byte);
    if name == SYSTEM || !(1..=MAX_CONTEXT_CHARACTERS).contains(&name.len()) || !name.bytes().all(allowed) {
        return Err(invalid(format!(
            "`name` must have 1 to {MAX_CONTEXT_CHARACTERS} ASCII letters, digits, `-`, `_`, `.` and `@`, and can't be \
             `{SYSTEM}`"
        )));
    }
    Ok(())
}

/// Returns the time that a sender waits, at most `longest`.
pub(crate) fn timeout(timeout_ms: Option<u32>, longest: Duration) -> Result<Duration, Status> {
    let Some(timeout_ms) = timeout_ms else {
        return Ok(DEFAULT_TIMEOUT.min(longest));
    };
    let timeout = Duration::from_millis(timeout_ms.into());
    if timeout.is_zero() || timeout > longest {
        return Err(invalid(format!(
            "`timeout_ms` must be from 1 to {}",
            longest.as_millis()
        )));
    }
    Ok(timeout)
}

/// Checks the encoded size of `message`, which is `what`.
fn fits(what: &str, message: &impl Message) -> Result<(), Status> {
    if message.encoded_len() > MAX_CONTENT_BYTES {
        return Err(too_large(format!("{what} can have at most {MAX_CONTENT_BYTES} bytes")));
    }
    Ok(())
}

/// Returns the command as the bus takes it.
pub(crate) fn command(command: Option<commands::Command>) -> Result<Command<commands::Command>, Status> {
    let command = command.ok_or_else(|| invalid("`command` is missing"))?;
    fits("a command", &command)?;
    identifier("a command", &command.id)?;
    call_name("a command", &command.name)?;
    let routing_key = Some(command.routing_key.clone()).filter(|key| !key.is_empty());
    Ok(Command {
        id: command.id.clone(),
        name: command.name.clone(),
        routing_key,
        priority: command.priority,
        size: size(&command),
        body: command,
    })
}

/// Returns the query as the bus takes it.
pub(crate) fn query(query: Option<queries::Query>) -> Result<Query<queries::Query>, Status> {
    let query = query.ok_or_else(|| invalid("`query` is missing"))?;
    fits("a query", &query)?;
    identifier("a query", &query.id)?;
    call_name("a query", &query.name)?;
    // The bus has its own copy of the identifier.
    let size = size_of::<Query<queries::Query>>()
        + 2 * query.id.len()
        + query.name.len()
        + query.version.len()
        + query.payload.len()
        + metadata_size(&query.metadata);
    Ok(Query {
        id: query.id.clone(),
        name: query.name.clone(),
        priority: query.priority,
        size,
        body: query,
    })
}

/// Returns the memory that `command` uses while it is queued, in bytes.
fn size(command: &commands::Command) -> usize {
    // The bus has its own copy of the identifier, the name and the key.
    size_of::<Command<commands::Command>>()
        + 2 * (command.id.len() + command.name.len() + command.routing_key.len())
        + command.version.len()
        + command.payload.len()
        + metadata_size(&command.metadata)
}

/// Returns the memory that `metadata` uses beside the map itself, in bytes.
fn metadata_size(metadata: &HashMap<String, Value>) -> usize {
    let entries = metadata.iter().map(|(key, value)| {
        let content = match &value.kind {
            Some(value::Kind::Text(text)) => text.len(),
            Some(value::Kind::Binary(binary)) => binary.r#type.len() + binary.version.len() + binary.data.len(),
            _ => 0,
        };
        ENTRY_BYTES + key.len() + content
    });
    // The smallest map has space for several entries.
    let smallest = if metadata.is_empty() { 0 } else { ENTRY_BYTES };
    smallest + entries.sum::<usize>()
}

/// Returns the memory that `result` uses while it is unread, in bytes.
fn result_size(result: &QueryResult) -> usize {
    size_of::<(usize, QueryResult)>()
        + result.r#type.len()
        + result.version.len()
        + result.payload.len()
        + metadata_size(&result.metadata)
}

pub(crate) fn handler_name(name: &str) -> Result<(), Status> {
    if !named(name, MAX_HANDLER_NAME_BYTES) {
        return Err(invalid(format!(
            "`handler` must have 1 to {MAX_HANDLER_NAME_BYTES} bytes without a null character"
        )));
    }
    Ok(())
}

/// Checks the identifier of `call`, such as `a command`.
fn identifier(call: &str, id: &str) -> Result<(), Status> {
    if !visible(id.as_bytes(), MAX_ID_CHARACTERS) {
        return Err(invalid(format!(
            "the `id` of {call} must have 1 to {MAX_ID_CHARACTERS} visible ASCII characters"
        )));
    }
    Ok(())
}

/// Checks the name of `call`, such as `a command`.
fn call_name(call: &str, name: &str) -> Result<(), Status> {
    if !named(name, MAX_NAME_BYTES) {
        return Err(invalid(format!(
            "the name of {call} must have 1 to {MAX_NAME_BYTES} bytes without a null character"
        )));
    }
    Ok(())
}

/// Returns the names to subscribe to, each with its load factor.
pub(crate) fn subscriptions(subscriptions: Vec<Subscription>) -> Result<Vec<(String, u32)>, Status> {
    if subscriptions.is_empty() {
        return Err(invalid("`subscribe` needs at least one subscription"));
    }
    let checked = subscriptions.into_iter().map(|Subscription { name, load_factor }| {
        call_name("a command", &name)?;
        if load_factor > MAX_LOAD_FACTOR {
            return Err(invalid(format!("`load_factor` can be at most {MAX_LOAD_FACTOR}")));
        }
        Ok((name, load_factor))
    });
    checked.collect()
}

/// Checks the names to unsubscribe from.
pub(crate) fn unsubscribed(names: &[String]) -> Result<(), Status> {
    if names.is_empty() {
        return Err(invalid("`unsubscribe` needs at least one name"));
    }
    names.iter().try_for_each(|name| call_name("a command", name))
}

/// Checks the query names of the message `kind`.
pub(crate) fn query_names(kind: &str, names: &[String]) -> Result<(), Status> {
    if names.is_empty() {
        return Err(invalid(format!("`{kind}` needs at least one name")));
    }
    names.iter().try_for_each(|name| call_name("a query", name))
}

/// Returns the outcome of an answer.
pub(crate) fn answer(answer: commands::Answer) -> Result<(u64, answer::Outcome), Status> {
    fits("an answer", &answer)?;
    let outcome = answer
        .outcome
        .ok_or_else(|| invalid("the `outcome` of an answer is missing"))?;
    Ok((answer.delivery_id, outcome))
}

/// Returns the results of a delivery, each with its size.
pub(crate) fn results(results: DeliveryResults) -> Result<(u64, Vec<(usize, QueryResult)>), Status> {
    fits("a message with results", &results)?;
    if results.results.is_empty() {
        return Err(invalid("`results` needs at least one result"));
    }
    let sized = results.results.into_iter().map(|result| (result_size(&result), result));
    Ok((results.delivery_id, sized.collect()))
}

/// Returns the end of a delivery, with its size.
pub(crate) fn completed(completed: Completed) -> Result<(u64, usize, completed::Outcome), Status> {
    fits("the end of a delivery", &completed)?;
    let outcome = completed
        .outcome
        .ok_or_else(|| invalid("the `outcome` of `completed` is missing"))?;
    Ok((completed.delivery_id, outcome_size(&outcome), outcome))
}

/// Returns an update for a live query, with its size.
pub(crate) fn update(update: Update) -> Result<(u64, usize, QueryResult), Status> {
    fits("an update", &update)?;
    let result = update.update.ok_or_else(|| invalid("`update` has no content"))?;
    Ok((update.live_query_id, result_size(&result), result))
}

/// Returns the end of the updates for a live query, with its size.
pub(crate) fn updates_completed(completed: UpdatesCompleted) -> Result<(u64, usize, completed::Outcome), Status> {
    use updates_completed::Outcome;

    fits("the end of the updates", &completed)?;
    let outcome = match completed.outcome {
        Some(Outcome::Done(done)) => completed::Outcome::Done(done),
        Some(Outcome::Refused(refused)) => completed::Outcome::Refused(refused),
        Some(Outcome::Failed(failed)) => completed::Outcome::Failed(failed),
        None => return Err(invalid("the `outcome` of `updates_completed` is missing")),
    };
    Ok((completed.live_query_id, outcome_size(&outcome), outcome))
}

/// Returns the memory that `outcome` uses while it is unread, in bytes.
fn outcome_size(outcome: &completed::Outcome) -> usize {
    use completed::Outcome;

    let (message, detail) = match outcome {
        Outcome::Done(_) => (0, None),
        Outcome::Refused(refused) => (refused.message.len(), refused.detail.as_ref()),
        Outcome::Failed(failed) => (failed.message.len(), failed.detail.as_ref()),
    };
    size_of::<Outcome>() + message + detail.map_or(0, result_size)
}

/// Returns the status of a request that the bus rejects.
pub(crate) fn rejected(error: Error) -> Status {
    let reason = match error {
        Error::IdTaken => ErrorReason::CommandIdTaken,
        Error::NeverDelivered(_) | Error::NeverStarted(_) => ErrorReason::RequestInvalid,
        Error::TooManyPermits | Error::TooManySubscriptions(_) => ErrorReason::RequestTooLarge,
    };
    failed(reason, error.to_string())
}

pub(crate) fn visible(text: &[u8], most: usize) -> bool {
    (1..=most).contains(&text.len()) && text.iter().all(u8::is_ascii_graphic)
}

fn named(name: &str, most: usize) -> bool {
    (1..=most).contains(&name.len()) && !name.contains('\0')
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use prost::Message as _;
    use tonic::metadata::{MetadataMap, MetadataValue};
    use tonic::{Code, Status};

    use super::{
        MAX_CONTENT_BYTES, answer, command, completed, context, context_name, handler_name, query, results, size,
        subscriptions, timeout, unsubscribed, update,
    };
    use crate::proto::commands::{Answer, Command, CommandResult, Done, Subscription, answer::Outcome};
    use crate::proto::common::{Value, value};
    use crate::proto::queries::{
        self, Completed, DeliveryResults, QueryResult, Update, UpdatesCompleted, updates_completed,
    };

    const INVALID: Option<Code> = Some(Code::InvalidArgument);
    const TOO_LARGE: Option<Code> = Some(Code::ResourceExhausted);

    fn code<T>(checked: Result<T, Status>) -> Option<Code> {
        checked.err().map(|status| status.code())
    }

    fn valid() -> Command {
        Command {
            id: "id".to_owned(),
            name: "name".to_owned(),
            ..Command::default()
        }
    }

    #[test]
    fn the_context_is_one_value_of_visible_characters() {
        let named = |values: &[&[u8]]| {
            let mut metadata = MetadataMap::new();
            for value in values {
                metadata.append("lamport-context", MetadataValue::try_from(*value).unwrap());
            }
            context(&metadata).map_err(|status| status.code())
        };
        assert_eq!(named(&[]), Err(Code::InvalidArgument), "a call names its context");
        assert_eq!(named(&[b"orders-2"]).as_deref(), Ok("orders-2"));
        assert_eq!(named(&[&[b'c'; 255]]), Ok("c".repeat(255)));
        for wrong in [&b""[..], b"two words", b"tab\there", "\u{e9}".as_bytes(), &[b'c'; 256]] {
            assert_eq!(named(&[wrong]), Err(Code::InvalidArgument), "{wrong:?}");
        }
        assert_eq!(named(&[b"one", b"two"]), Err(Code::InvalidArgument));
    }

    #[test]
    fn the_name_of_a_context_has_letters_digits_and_few_signs() {
        for name in ["default", "Orders-2", "a_b.c@d", "-", &"c".repeat(255)] {
            context_name(name).unwrap();
        }
        for name in [
            "",
            " ",
            "two words",
            "a/b",
            "null\0",
            "\u{e9}",
            "lamport-system",
            &"c".repeat(256),
        ] {
            assert_eq!(code(context_name(name)), INVALID, "{name:?}");
        }
    }

    #[test]
    fn the_timeout_is_ten_seconds_by_default_and_within_the_maximum() {
        let (minute, second) = (Duration::from_mins(1), Duration::from_secs(1));
        assert_eq!(timeout(None, minute).unwrap(), Duration::from_secs(10));
        assert_eq!(timeout(None, second).unwrap(), second);
        assert_eq!(timeout(Some(1), second).unwrap(), Duration::from_millis(1));
        assert_eq!(timeout(Some(1000), second).unwrap(), second);
        assert_eq!(code(timeout(Some(0), second)), INVALID);
        assert_eq!(code(timeout(Some(1001), second)), INVALID);
    }

    #[test]
    fn a_command_has_an_identifier_and_a_name() {
        assert_eq!(code(command(None)), INVALID);
        for (id, expected) in [
            ("!".to_owned(), None),
            ("~".repeat(128), None),
            (String::new(), INVALID),
            ("i".repeat(129), INVALID),
            ("two words".to_owned(), INVALID),
            ("\u{e9}".to_owned(), INVALID),
        ] {
            let checked = command(Some(Command {
                id: id.clone(),
                ..valid()
            }));
            assert_eq!(code(checked), expected, "{id}");
        }
        for (name, expected) in names(2048) {
            let checked = command(Some(Command {
                name: name.clone(),
                ..valid()
            }));
            assert_eq!(code(checked), expected, "{name}");
        }
    }

    /// Names, and how a name with at most `most` bytes is checked.
    fn names(most: usize) -> [(String, Option<Code>); 6] {
        [
            ("shop.Place Order \u{e9}".to_owned(), None),
            ("n".repeat(most), None),
            (String::new(), INVALID),
            ("n".repeat(most + 1), INVALID),
            // Bytes count, not characters.
            ("\u{e9}".repeat(most / 2 + 1), INVALID),
            ("null\0".to_owned(), INVALID),
        ]
    }

    #[test]
    fn handlers_and_subscriptions_have_names() {
        for (name, expected) in names(255) {
            assert_eq!(code(handler_name(&name)), expected, "{name}");
        }
        let subscription = |name: &str, load_factor| Subscription {
            name: name.to_owned(),
            load_factor,
        };
        for (name, expected) in names(2048) {
            let several = vec![subscription("valid", 0), subscription(&name, 0)];
            assert_eq!(code(subscriptions(several)), expected, "{name}");
            assert_eq!(
                code(unsubscribed(&["valid".to_owned(), name.clone()])),
                expected,
                "{name}"
            );
        }
        assert_eq!(code(subscriptions(Vec::new())), INVALID);
        assert_eq!(code(unsubscribed(&[])), INVALID);
        let load = |factor| subscriptions(vec![subscription("name", factor)]);
        assert_eq!(load(10_000).unwrap(), [("name".to_owned(), 10_000)]);
        assert_eq!(code(load(10_001)), INVALID);
    }

    #[test]
    fn an_empty_routing_key_is_none() {
        let keyed = |key: &str| Command {
            routing_key: key.to_owned(),
            ..valid()
        };
        assert_eq!(command(Some(keyed(""))).unwrap().routing_key, None);
        assert_eq!(command(Some(keyed("key"))).unwrap().routing_key.as_deref(), Some("key"));
    }

    #[test]
    fn a_command_and_an_answer_have_a_largest_size() {
        // The payload has a tag and a length of four bytes.
        let around = valid().encoded_len() + 5;
        let sized = |bytes| Command {
            payload: vec![0; bytes - around],
            ..valid()
        };
        assert_eq!(sized(MAX_CONTENT_BYTES).encoded_len(), MAX_CONTENT_BYTES);
        assert_eq!(code(command(Some(sized(MAX_CONTENT_BYTES)))), None);
        assert_eq!(code(command(Some(sized(MAX_CONTENT_BYTES + 1)))), TOO_LARGE);

        let sized = |payload| Answer {
            delivery_id: 1,
            outcome: Some(Outcome::Done(Done {
                result: Some(CommandResult {
                    payload: vec![0; payload],
                    ..CommandResult::default()
                }),
            })),
        };
        let around = sized(MAX_CONTENT_BYTES).encoded_len() - MAX_CONTENT_BYTES;
        assert_eq!(code(answer(sized(MAX_CONTENT_BYTES - around))), None);
        assert_eq!(code(answer(sized(MAX_CONTENT_BYTES - around + 1))), TOO_LARGE);
        assert_eq!(
            code(answer(Answer {
                delivery_id: 1,
                outcome: None
            })),
            INVALID
        );
    }

    #[test]
    fn the_size_of_a_command_covers_what_small_metadata_uses() {
        let entries = |count: u32| Command {
            metadata: (0..count)
                .map(|number| {
                    let kind = Some(value::Kind::Boolean(true));
                    (number.to_string(), Value { kind })
                })
                .collect(),
            ..valid()
        };
        let command = entries(10_000);
        let map = command.metadata.capacity() * size_of::<(String, Value)>();
        assert!(size(&command) > map, "{} for a map of {map}", size(&command));
    }

    #[test]
    fn the_sizes_of_queries_results_and_ends_cover_their_payload_and_metadata() {
        use crate::proto::queries::completed::Outcome;

        const PAYLOAD: usize = 100_000;
        let metadata: std::collections::HashMap<_, _> = (0..10_000)
            .map(|number: u32| {
                let kind = Some(value::Kind::Boolean(true));
                (number.to_string(), Value { kind })
            })
            .collect();
        let least = PAYLOAD + metadata.capacity() * size_of::<(String, Value)>();
        let asked = queries::Query {
            id: "id".to_owned(),
            name: "name".to_owned(),
            payload: vec![0; PAYLOAD],
            metadata: metadata.clone(),
            ..queries::Query::default()
        };
        let result = QueryResult {
            payload: vec![0; PAYLOAD],
            metadata,
            ..QueryResult::default()
        };
        assert!(query(Some(asked)).unwrap().size > least);

        let sent = DeliveryResults {
            delivery_id: 7,
            results: vec![result.clone(), QueryResult::default()],
        };
        let (number, sized) = results(sent).unwrap();
        assert_eq!(number, 7);
        assert!(sized[0].0 > least, "{}", sized[0].0);
        assert!(sized[1].0 < 1_000, "{}", sized[1].0);

        let sent = Update {
            live_query_id: 8,
            update: Some(result.clone()),
        };
        let (number, size, _) = update(sent).unwrap();
        assert_eq!(number, 8);
        assert!(size > least, "{size}");

        let (message, detail) = ("m".repeat(PAYLOAD), Some(result));
        let end = UpdatesCompleted {
            live_query_id: 8,
            outcome: Some(updates_completed::Outcome::Refused(queries::Refused {
                message: message.clone(),
                detail: detail.clone(),
            })),
        };
        let (number, size, _) = super::updates_completed(end).unwrap();
        assert_eq!(number, 8);
        assert!(size > PAYLOAD + least, "{size}");

        for outcome in [
            Outcome::Refused(queries::Refused {
                message: message.clone(),
                detail: detail.clone(),
            }),
            Outcome::Failed(queries::Failed { message, detail }),
        ] {
            let end = Completed {
                delivery_id: 7,
                outcome: Some(outcome),
            };
            let (number, size, _) = completed(end).unwrap();
            assert_eq!(number, 7);
            assert!(size > PAYLOAD + least, "{size}");
        }
    }

    #[test]
    fn an_update_and_the_end_of_updates_have_a_largest_size() {
        let sized = |payload| {
            Some(QueryResult {
                payload: vec![0; payload],
                ..QueryResult::default()
            })
        };
        let updated = |payload| Update {
            live_query_id: 1,
            update: sized(payload),
        };
        let ended = |payload| UpdatesCompleted {
            live_query_id: 1,
            outcome: Some(updates_completed::Outcome::Refused(queries::Refused {
                message: String::new(),
                detail: sized(payload),
            })),
        };
        let fits = 2 * MAX_CONTENT_BYTES - updated(MAX_CONTENT_BYTES).encoded_len();
        assert_eq!(code(update(updated(fits))), None);
        assert_eq!(code(update(updated(fits + 1))), TOO_LARGE);
        let fits = 2 * MAX_CONTENT_BYTES - ended(MAX_CONTENT_BYTES).encoded_len();
        assert_eq!(code(super::updates_completed(ended(fits))), None);
        assert_eq!(code(super::updates_completed(ended(fits + 1))), TOO_LARGE);
    }

    #[test]
    fn the_size_of_a_few_entries_covers_the_smallest_map() {
        let mut metadata = std::collections::HashMap::new();
        for number in 0..20 {
            let kind = Some(value::Kind::Boolean(true));
            metadata.insert(number.to_string(), Value { kind });
            // A map keeps at least an eighth of its places free, and the smallest one has four.
            let places = (metadata.capacity() + 1).next_power_of_two();
            let map = places * size_of::<(String, Value)>();
            assert!(super::metadata_size(&metadata) >= map, "{number}");
        }
    }
}
