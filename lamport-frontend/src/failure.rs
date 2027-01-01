//! The statuses of failed calls, each with a reason from the contract.

use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt as _};

use crate::proto::common::ErrorReason;

/// The domain of the reasons in `google.rpc.ErrorInfo`.
const DOMAIN: &str = "lamport";

/// The metadata in which the gRPC library lists the compressions that it supports.
const COMPRESSIONS: &str = "grpc-accept-encoding";

/// Returns the status of a call that failed for `reason`. The `message` is for people.
///
/// The status is sent in headers, whose size clients limit, so the message doesn't quote a request.
pub(crate) fn failed(reason: ErrorReason, message: impl Into<String>) -> Status {
    let details = ErrorDetails::with_error_info(reason.as_str_name(), DOMAIN, []);
    Status::with_error_details(code(reason), message, details)
}

pub(crate) fn invalid(message: impl Into<String>) -> Status {
    failed(ErrorReason::RequestInvalid, message)
}

pub(crate) fn too_large(message: impl Into<String>) -> Status {
    failed(ErrorReason::RequestTooLarge, message)
}

pub(crate) fn node_stopping() -> Status {
    failed(ErrorReason::NodeStopping, "the node is shutting down")
}

/// The status code of each reason, as `errors.proto` defines it.
fn code(reason: ErrorReason) -> Code {
    match reason {
        ErrorReason::RequestInvalid => Code::InvalidArgument,
        ErrorReason::RequestTooLarge | ErrorReason::LeftUnread | ErrorReason::NodeBusy => Code::ResourceExhausted,
        ErrorReason::FieldUnknown | ErrorReason::MethodUnknown | ErrorReason::CompressionUnknown => Code::Unimplemented,
        ErrorReason::RequestTooSlow => Code::DeadlineExceeded,
        ErrorReason::CommandIdTaken | ErrorReason::QueryIdTaken => Code::AlreadyExists,
        ErrorReason::NodeStopping | ErrorReason::DatabaseAway => Code::Unavailable,
        ErrorReason::Internal | ErrorReason::Unspecified => Code::Internal,
    }
}

/// Gives a status of the gRPC library a reason. A status that has one stays as it is.
///
/// The library reports a request that it can't decode as a failure of the server, and one that is too
/// large as out of range. A status with another code is about a connection that is gone.
pub(crate) fn with_reason(status: Status) -> Status {
    if !status.details().is_empty() {
        return status;
    }
    let compression = status.metadata().contains_key(COMPRESSIONS);
    let reason = match status.code() {
        Code::Internal => ErrorReason::RequestInvalid,
        Code::OutOfRange => ErrorReason::RequestTooLarge,
        Code::Unimplemented if compression => ErrorReason::CompressionUnknown,
        Code::Unimplemented => ErrorReason::MethodUnknown,
        _ => return status,
    };
    let message = match reason {
        ErrorReason::MethodUnknown => "the server doesn't support the method",
        _ => status.message(),
    };
    let mut failure = failed(reason, message);
    *failure.metadata_mut() = status.metadata().clone();
    failure
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    use super::{ErrorReason, code};

    /// `errors.proto` starts the comment of each reason with its status code.
    #[test]
    fn every_reason_has_the_status_code_of_the_contract() {
        let contract = include_str!("../../proto/lamport/common/v1/errors.proto");
        let mut checked = 0;
        for paragraph in contract.trim_end_matches(['}', '\n']).split("\n\n") {
            let Some((comment, value)) = paragraph.rsplit_once('\n') else {
                continue;
            };
            let name = value.trim().split(" = ").next().unwrap();
            let Some(reason) = ErrorReason::from_str_name(name).filter(|reason| *reason != ErrorReason::Unspecified)
            else {
                continue;
            };
            let expected = comment.trim().trim_start_matches("// ").split(':').next().unwrap();
            let name = format!("{:?}", code(reason));
            let name = name.chars().fold(String::new(), |name, letter| {
                let start = letter.is_uppercase() && !name.is_empty();
                name + if start { "_" } else { "" } + &letter.to_uppercase().to_string()
            });
            assert_eq!(name, expected, "{reason:?}");
            checked += 1;
        }
        assert_eq!(checked, 13, "every reason is checked");
        assert_eq!(code(ErrorReason::Unspecified), Code::Internal);
    }
}
