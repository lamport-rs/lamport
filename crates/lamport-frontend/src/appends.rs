//! Appends of another frontend, made where the leader of their context is.
//!
//! Which node leads a context, how an append gets there, and that it is made once however
//! often a call between nodes breaks, is the same whatever protocol the client speaks. The
//! code that sees to it ([`crate::route`]) belongs to this frontend for now. This is what the
//! server hands of it to the others. It takes their calls as they are and gives back statuses
//! without anything of Axon Server's protocol in them.

use std::sync::Arc;

use lamport_eventstore::Leaders;
use lamport_persistence::Error;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig};
use tonic::{Code, Status};

use crate::metrics::{APPEND, Operation};
use crate::proto::WRITE_ID_METADATA_KEY;
use crate::proto::compat::{ERROR_CODE_METADATA_KEY, NO_LEADER_CODE};
use crate::route::{FORWARDED_BY_KEY, Routing, in_transit};

/// The call of a client that appends.
#[derive(Debug, Clone, Copy)]
pub struct AppendCall<'a> {
    /// The context it appends to.
    pub context: &'a str,
    /// The metadata of the call: the bearer token and the trace go with it to another node.
    pub metadata: &'a MetadataMap,
    /// The name the client, or the node that sent the call on, gave the append: 1 to 128
    /// visible ASCII characters.
    pub write_id: Option<&'a str>,
}

/// Makes appends where the leader of their context is: here, or on the node that leads it.
#[derive(Debug)]
pub struct Appends {
    routing: Routing,
}

impl Appends {
    /// Returns what makes appends where `leaders` says. Calls to the other nodes speak TLS
    /// with `internode`, if given.
    #[must_use]
    pub fn new(leaders: &Arc<Leaders>, internode: Option<ClientTlsConfig>) -> Self {
        Self {
            routing: Routing::new(Arc::clone(leaders), internode),
        }
    }

    /// Makes the append of `call`, and measures it with the appends of every other client.
    ///
    /// `here` makes it on this node, in the term with the epoch and under the name it is
    /// given. `there` makes the client's call to the leader, on a connection to it, with the
    /// metadata and under the name it is given. Either may run more than once, and the append
    /// is still made once. `stored` says how many events an answer stored, or that it is the
    /// refusal of a condition, which each frontend answers in its own way.
    ///
    /// # Errors
    ///
    /// Returns the failure of the append. It is [`Code::Unavailable`] if no leader made the
    /// append in time, or if its answer was lost: then it may be made. A node that another one
    /// sent the call on to returns its failure as that node needs it.
    pub async fn make<T, L, LF, R, RF>(
        &self,
        call: AppendCall<'_>,
        here: L,
        there: R,
        stored: impl Fn(&T) -> Option<usize>,
    ) -> Result<T, Status>
    where
        L: Fn(i64, Option<String>) -> LF,
        LF: Future<Output = Result<T, Error>>,
        R: Fn(Channel, MetadataMap, String) -> RF,
        RF: Future<Output = Result<T, Status>>,
    {
        let operation = Operation::start(&APPEND, self.routing.leaders(), call.context);
        let mut metadata = call.metadata.clone();
        // Only the name in the call itself counts.
        metadata.remove(WRITE_ID_METADATA_KEY);
        if let Some(id) = call.write_id.and_then(|id| MetadataValue::try_from(id).ok()) {
            metadata.insert(WRITE_ID_METADATA_KEY, id);
        }
        let there = |leader, mut metadata: MetadataMap| {
            let name = metadata.remove(WRITE_ID_METADATA_KEY);
            let name = name.and_then(|name| name.to_str().map(str::to_owned).ok());
            there(leader, metadata, name.unwrap_or_default())
        };
        let (made, written) = self.routing.write(call.context, &metadata, here, there).await;
        match made.as_ref().map(&stored) {
            Ok(None) => operation.conflicted(written),
            Ok(Some(events)) => operation.settle(&made, written, events),
            Err(_) => operation.settle(&made, written, 0),
        }
        if metadata.contains_key(FORWARDED_BY_KEY) {
            // The other node tells an answer of the leader from a call that broke by the code.
            return made;
        }
        made.map_err(|failure| plain(&failure))
    }
}

/// Returns `failure` without anything of Axon Server's protocol.
fn plain(failure: &Status) -> Status {
    let coded = failure.metadata().get(ERROR_CODE_METADATA_KEY);
    let code = match coded {
        Some(code) if code == NO_LEADER_CODE => Code::Unavailable,
        // A call that broke on its way to the leader or back, whose code says how it broke.
        None if in_transit(failure) => Code::Unavailable,
        // Too many appends wait. A condition that does not hold is no failure here.
        Some(_) if failure.code() == Code::Cancelled => Code::ResourceExhausted,
        // An answer.
        _ => failure.code(),
    };
    Status::new(code, failure.message())
}

#[cfg(test)]
mod tests {
    use lamport_persistence::Error;
    use tonic::{Code, Status};

    use super::plain;
    use crate::proto::compat::OTHER_ERROR_CODE;
    use crate::{coded, no_leader, status};

    #[test]
    fn a_failure_is_unavailable_if_no_leader_answered_and_what_the_leader_said_otherwise() {
        for (failure, expected) in [
            (no_leader("orders"), Code::Unavailable),
            (Status::cancelled("the connection ended"), Code::Unavailable),
            (Status::unknown("the connection ended"), Code::Unavailable),
            (Status::deadline_exceeded("no answer"), Code::Unavailable),
            (
                coded(Status::internal("the database failed"), OTHER_ERROR_CODE),
                Code::Internal,
            ),
            (
                coded(Status::not_found("no such context"), OTHER_ERROR_CODE),
                Code::NotFound,
            ),
            (status(Error::TooManyAppends), Code::ResourceExhausted),
            (Status::permission_denied("no role"), Code::PermissionDenied),
            (Status::resource_exhausted("too large"), Code::ResourceExhausted),
        ] {
            let shown = plain(&failure);
            assert_eq!((shown.code(), shown.message()), (expected, failure.message()));
            assert!(shown.metadata().is_empty(), "{shown:?}");
        }
    }
}
