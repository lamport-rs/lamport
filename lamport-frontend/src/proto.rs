//! The types and services that are generated from the contract in `proto/`, by package.

/// The packages under the names that the generated code uses.
#[allow(
    clippy::all,
    clippy::pedantic,
    clippy::restriction,
    missing_debug_implementations,
    reason = "generated code"
)]
mod lamport {
    pub mod admin {
        pub mod v1 {
            tonic::include_proto!("lamport.admin.v1");
        }
    }

    pub mod commands {
        pub mod v1 {
            tonic::include_proto!("lamport.commands.v1");
        }
    }

    pub mod common {
        pub mod v1 {
            tonic::include_proto!("lamport.common.v1");
        }
    }

    pub mod events {
        pub mod v1 {
            tonic::include_proto!("lamport.events.v1");
        }
    }

    pub mod queries {
        pub mod v1 {
            tonic::include_proto!("lamport.queries.v1");
        }
    }

    pub mod snapshots {
        pub mod v1 {
            tonic::include_proto!("lamport.snapshots.v1");
        }
    }

    pub mod subscriptions {
        pub mod v1 {
            tonic::include_proto!("lamport.subscriptions.v1");
        }
    }
}

pub use lamport::admin::v1 as admin;
pub use lamport::commands::v1 as commands;
pub use lamport::common::v1 as common;
pub use lamport::events::v1 as events;
pub use lamport::queries::v1 as queries;
pub use lamport::snapshots::v1 as snapshots;
pub use lamport::subscriptions::v1 as subscriptions;
