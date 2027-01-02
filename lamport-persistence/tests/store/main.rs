//! The contract of the store, on both engines.
//!
//! [`on_every_engine!`] runs each test of the contract on Turso, in memory, and on PostgreSQL, in a container of its
//! own, which needs Docker. The filters `turso::` and `postgres::` select one engine.

mod appends;
mod contexts;
mod files;
mod followed;
mod lost_database;
mod one_server;
mod reads;
mod reclaim;
mod repeated;
mod schema;
mod snapshots;
mod subject;
mod subscriptions;
