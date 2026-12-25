//! How much a client may send before it is refused.
//!
//! What a client sends costs the node memory and the database time, for every client of the
//! node. Each limit is far above what an application needs, and can be set where one needs more.

use std::collections::HashSet;

use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::coded;
use crate::expression::MAX_FILTER_DEPTH;
use crate::proto::compat::{APPEND_TOO_LARGE_CODE, CLIENT_ID_METADATA_KEY, OTHER_ERROR_CODE};

/// The most a client may send of what the node keeps in memory or has the database do at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Segments of a persistent stream, when it is created or changed.
    pub stream_segments: usize,
    /// Bytes in the text of a filter or an ad-hoc query.
    pub filter_bytes: usize,
    /// Parentheses and `not`s inside each other in a filter, at most
    /// [`Limits::HIGHEST_FILTER_DEPTH`].
    pub filter_depth: usize,
    /// Conditions in a filter. Each value in the list of an `in` counts as one.
    pub filter_terms: usize,
    /// Tags and names in the criteria of one read or one condition, a criterion without any
    /// counting as one, at most [`Limits::HIGHEST_CRITERIA_TERMS`].
    pub criteria_terms: usize,
    /// Events in one append.
    pub append_events: usize,
    /// Bytes of the events in one append, as the client sends them.
    pub append_bytes: usize,
    /// Bytes of the appends of all clients that wait to be written, as the node holds them, with
    /// their conditions but without the requests they came in. One append is taken whatever its
    /// size when no other waits.
    pub waiting_append_bytes: usize,
    /// Names of commands, or of queries, that one connection of a handler is subscribed to.
    pub subscriptions: usize,
    /// Bytes in such a name, and in the names a client gives itself, its application, its
    /// version, its event processors, and their token stores, at most
    /// [`Limits::HIGHEST_SUBSCRIPTION_NAME_BYTES`].
    pub subscription_name_bytes: usize,
    /// Bytes of what handlers sent for one query, or one subscription query, that its sender
    /// has not read yet, as the node holds them. One response or update is taken whatever its
    /// size.
    pub unread_bytes: usize,
    /// Bytes of the latest reports of event processors one connection sent, as the node holds
    /// them.
    pub report_bytes: usize,
}

impl Limits {
    /// Highest [`Limits::filter_depth`]: each level is a call within a call when an event is
    /// compared with the filter, and the stack has to hold them all.
    pub const HIGHEST_FILTER_DEPTH: usize = MAX_FILTER_DEPTH;

    /// Highest [`Limits::criteria_terms`]: each criterion is a query within a query to the
    /// database, whose stack was seen to hold 6,000 of them, and not 8,192.
    pub const HIGHEST_CRITERIA_TERMS: usize = 4_096;

    /// Highest [`Limits::subscription_name_bytes`]: the name is part of a key in the database,
    /// which takes no key longer than a third of its page.
    pub const HIGHEST_SUBSCRIPTION_NAME_BYTES: usize = 2_048;
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            stream_segments: 1_024,
            filter_bytes: 16 * 1_024,
            filter_depth: 64,
            filter_terms: 1_024,
            criteria_terms: 1_024,
            append_events: 10_000,
            append_bytes: 64 * 1_024 * 1_024,
            waiting_append_bytes: 256 * 1_024 * 1_024,
            subscriptions: 10_000,
            subscription_name_bytes: 1_024,
            unread_bytes: 64 * 1_024 * 1_024,
            report_bytes: 16 * 1_024 * 1_024,
        }
    }
}

/// What an append holds so far, counted as it is received, so that one that is too large is
/// refused before the node keeps all of it.
#[derive(Debug)]
pub(crate) struct AppendSize {
    limits: Limits,
    events: usize,
    bytes: usize,
}

impl AppendSize {
    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            limits,
            events: 0,
            bytes: 0,
        }
    }

    /// Counts a message of `bytes` bytes with `events` events.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the append if it is larger than the limits with that message.
    pub(crate) fn add(&mut self, events: usize, bytes: usize) -> Result<(), Status> {
        self.events = self.events.saturating_add(events);
        self.bytes = self.bytes.saturating_add(bytes);
        let Limits {
            append_events,
            append_bytes,
            ..
        } = self.limits;
        let message = if self.events > append_events {
            format!("an append holds at most {append_events} events")
        } else if self.bytes > append_bytes {
            format!("an append holds at most {append_bytes} bytes")
        } else {
            return Ok(());
        };
        Err(coded(Status::cancelled(message), APPEND_TOO_LARGE_CODE))
    }
}

/// Returns whether a read or a condition may have criteria with `terms` tags and names.
///
/// # Errors
///
/// Returns the refusal of the criteria.
pub(crate) fn check_criteria(limits: Limits, terms: usize) -> Result<(), Status> {
    let most = limits.criteria_terms;
    if terms > most {
        return Err(refused(format!(
            "criteria ask for at most {most} tags and names, and these for {terms}"
        )));
    }
    Ok(())
}

/// What a connection may name: itself, its application, and what it subscribes to or reports.
///
/// A node publishes the handlers of all its connections in one statement, so a name the
/// database does not take would keep the other nodes from hearing of any of them.
#[derive(Debug)]
pub(crate) struct Names {
    limits: Limits,
    /// What the connection is subscribed to.
    subscribed: HashSet<String>,
}

impl Names {
    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            limits,
            subscribed: HashSet::new(),
        }
    }

    /// Returns the name the client gives itself in the metadata of its call, if it gives one.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the call if the client may not have that name.
    pub(crate) fn of_client(&self, metadata: &MetadataMap) -> Result<Option<String>, Status> {
        let named = metadata
            .get(CLIENT_ID_METADATA_KEY)
            .and_then(|value| value.to_str().ok());
        named
            .map(|client| self.check(client).map(|()| client.to_owned()))
            .transpose()
    }

    /// Returns whether a client may use `name`, for itself or for anything else.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the name.
    pub(crate) fn check(&self, name: &str) -> Result<(), Status> {
        let longest = self.limits.subscription_name_bytes;
        if name.len() > longest {
            return Err(refused(format!(
                "a name has at most {longest} bytes, and this one has {}",
                name.len()
            )));
        }
        if name.contains('\0') {
            return Err(refused("a name does not contain the character U+0000".to_owned()));
        }
        Ok(())
    }

    /// Notes that the connection is subscribed to `name`.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the subscription, which changed nothing then.
    pub(crate) fn subscribe(&mut self, name: &str) -> Result<(), Status> {
        self.check(name)?;
        if self.subscribed.contains(name) {
            return Ok(());
        }
        let most = self.limits.subscriptions;
        if self.subscribed.len() >= most {
            return Err(refused(format!("a connection is subscribed to at most {most} names")));
        }
        self.subscribed.insert(name.to_owned());
        Ok(())
    }

    /// Notes that the connection is not subscribed to `name` any more.
    pub(crate) fn unsubscribe(&mut self, name: &str) {
        self.subscribed.remove(name);
    }
}

pub(crate) fn refused(message: String) -> Status {
    coded(Status::cancelled(message), OTHER_ERROR_CODE)
}
