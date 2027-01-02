//! Following events: from a position to the head, and then each new one.
//!
//! A follower reads pages up to the head, waits until the context has changed, and reads on. Each page has to be one of
//! the same context, so a follower never continues in a new one with the same name.

use lamport_eventstore::{AppendWatch, EventStore};
use lamport_persistence::{Criterion, EventPage, PageQuery, Result as Stored};
use tonic::Status;

use crate::append::EventLimits;
use crate::event;
use crate::failure::{failed, invalid};
use crate::proto::common::ErrorReason;
use crate::proto::events::{FollowRequest, FollowResponse};
use crate::read::{PAGE_EVENTS, parts};

/// A follower, and how far it has come.
#[derive(Debug)]
pub(crate) struct Follow {
    context: String,
    criteria: Vec<Criterion>,
    /// Whether the client asked for the tags.
    tags: bool,
    /// Identifier of the context, once the first page was read.
    context_id: Option<i64>,
    /// The position at which the next page starts.
    from: i64,
    /// Whether more events can follow, without a change.
    more: bool,
    appends: AppendWatch,
}

impl Follow {
    /// Checks `request`, for a follower of `context`, and begins to watch the context.
    pub(crate) fn new(
        context: String,
        request: FollowRequest,
        limits: &EventLimits,
        events: &EventStore,
    ) -> Result<Self, Status> {
        if request.from < 0 {
            return Err(invalid("`from` must be at least 0"));
        }
        limits.check_criteria(&request.criteria)?;
        Ok(Self {
            criteria: event::criteria(request.criteria)?,
            tags: request.tags,
            context_id: None,
            from: request.from,
            more: true,
            appends: events.watch_appends(&context),
            context,
        })
    }

    /// Waits until the next page can have something new.
    pub(crate) async fn ready(&mut self) {
        if !self.more {
            self.appends.changed().await;
        }
    }

    /// Reads the next page.
    pub(crate) async fn page(&self, events: &EventStore) -> Stored<EventPage> {
        let query = PageQuery {
            context_id: self.context_id,
            criteria: &self.criteria,
            from: self.from,
            before: None,
            limit: PAGE_EVENTS,
            newest_first: false,
        };
        events.store().read_next(&self.context, query).await
    }

    /// Takes the next page, and returns the responses with its events. There is none if the client knows all of it,
    /// except for the first page.
    pub(crate) fn responses(&mut self, page: EventPage) -> Result<Vec<FollowResponse>, Status> {
        // Later on, only a database that lost commits has such a head.
        if page.head < self.from {
            return Err(failed(
                ErrorReason::PositionBeyondHead,
                format!(
                    "the position {} is beyond the head {} of the context",
                    self.from, page.head
                ),
            ));
        }
        let next = match page.events.last() {
            Some(last) if page.more => last.position + 1,
            _ => page.head,
        };
        self.more = page.more;
        let first = self.context_id.replace(page.context_id).is_none();
        if std::mem::replace(&mut self.from, next) == next && !first {
            return Ok(Vec::new());
        }
        let parts = parts("Follow", &self.context, page.events, self.tags)?.into_iter();
        let mut responses: Vec<_> = parts
            .map(|events| FollowResponse {
                next: events.last().map_or(next, |last| last.position + 1),
                events,
            })
            .collect();
        if let Some(last) = responses.last_mut() {
            last.next = next;
        }
        Ok(responses)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use lamport_eventstore::EventStore;
    use lamport_persistence::{Append, Database, EventPage, NewEvent, Store, StoreSettings, StoredEvent};
    use tokio::time::timeout;
    use tonic::Code;

    use super::Follow;
    use crate::append::EventLimits;
    use crate::proto::events::FollowRequest;

    async fn event_store() -> EventStore {
        let store = Store::open(&Database::Embedded { path: None }, StoreSettings::default());
        EventStore::new(store.await.unwrap())
    }

    fn follow_in(events: &EventStore) -> Follow {
        let request = FollowRequest::default();
        Follow::new("orders".to_owned(), request, &EventLimits::default(), events).unwrap()
    }

    async fn follow() -> Follow {
        follow_in(&event_store().await)
    }

    /// Otherwise, a follower misses an event that is stored between its first page and the start of the watch.
    #[tokio::test]
    async fn a_follower_watches_the_context_before_it_reads_the_first_page() {
        let events = event_store().await;
        events.store().create_context("orders").await.unwrap();
        let mut follow = follow_in(&events);
        let event = NewEvent {
            timestamp: 0,
            name: "Placed".to_owned(),
            tags: Vec::new(),
            body: Vec::new(),
        };
        let append = Append {
            events: vec![event],
            ..Append::default()
        };
        events.store().append("orders", append).await.unwrap();
        let first = follow.page(&events).await.unwrap();
        assert_eq!(step(&mut follow, first), [(1, 1)]);
        let woken = timeout(Duration::from_secs(5), follow.ready()).await;
        woken.expect("the watch has the append from before the first page");
    }

    fn page(head: i64, events: &[i64], more: bool) -> EventPage {
        let event = |position: &i64| StoredEvent {
            position: *position,
            body: Vec::new(),
            tags: Vec::new(),
        };
        EventPage {
            context_id: 5,
            head,
            events: events.iter().map(event).collect(),
            more,
        }
    }

    /// Takes a page, and returns the number of events and the next position of each response.
    fn step(follow: &mut Follow, page: EventPage) -> Vec<(usize, i64)> {
        let responses = follow.responses(page).unwrap();
        responses.iter().map(|one| (one.events.len(), one.next)).collect()
    }

    #[tokio::test]
    async fn a_follower_continues_after_a_full_page_and_waits_at_the_head() {
        let mut follow = follow().await;
        // Event 7 doesn't match. The page is full before the head.
        assert_eq!(step(&mut follow, page(9, &[3, 6], true)), [(2, 7)]);
        assert!(follow.more);
        assert_eq!(step(&mut follow, page(9, &[8], false)), [(1, 9)]);
        assert!(!follow.more);
        assert_eq!(step(&mut follow, page(9, &[], false)), []);
        assert_eq!(step(&mut follow, page(11, &[], false)), [(0, 11)]);
        assert_eq!(follow.context_id, Some(5));
    }

    #[tokio::test]
    async fn the_first_page_has_a_response_also_without_an_event() {
        assert_eq!(step(&mut follow().await, page(0, &[], false)), [(0, 0)]);
    }

    /// After a failover to a standby that had not received the last commits.
    #[tokio::test]
    async fn a_follower_ends_when_the_database_lost_commits() {
        let mut follow = follow().await;
        step(&mut follow, page(9, &[8], false));
        let ended = follow.responses(page(8, &[], false)).unwrap_err();
        assert_eq!(ended.code(), Code::OutOfRange);
    }
}
