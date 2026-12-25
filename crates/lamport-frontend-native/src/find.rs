//! Finding a position: the head, or the one at a time.

use lamport_persistence::Store;
use tonic::Status;

use crate::proto::find_request::Of;
use crate::proto::{FindReply, FindRequest};
use crate::status;

/// Finds the position `request` asks for in `context`.
///
/// It is asked of the database and never of a replica, because a client may append under a
/// condition that starts there.
///
/// # Errors
///
/// Returns the refusal of a request that does not say what to find, or of a context there is
/// none of.
pub(crate) async fn find(store: &Store, context: &str, request: &FindRequest) -> Result<FindReply, Status> {
    let position = match &request.of {
        Some(Of::Next(_)) => store.next_position(context).await,
        Some(Of::Time(time)) => store.dcb_sequence_at(context, *time).await,
        None => return Err(Status::invalid_argument("the request does not say what to find")),
    };
    let position = position.map_err(status)?;
    Ok(FindReply { position })
}
