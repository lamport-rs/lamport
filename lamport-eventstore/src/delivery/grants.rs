//! What a consumer has of a subscription, and what follows from what it sends: decided without I/O.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::time::Duration;

use lamport_persistence::{Generation, StoredEvent};
use tokio::time::Instant;

use super::division::{Claim, REVOCATION, Revoked};
use super::{Misuse, Reason, Said, segment_of};
use crate::record::selection::Order;

/// A claim as the consumer knows it.
#[derive(Debug)]
struct Grant {
    claim: i64,
    segment: i32,
    context_id: i64,
    generation: Generation,
    /// The next position to read.
    next: i64,
    /// Whether everything stored was read, so that reading can wait for an append.
    caught_up: bool,
    /// Positions of the events that were delivered and not confirmed.
    waiting: VecDeque<i64>,
    /// The highest position that the consumer can confirm: the one after the last delivered event.
    sent: i64,
    /// Every event below this position is done, and that is stored.
    confirmed: i64,
    /// What the consumer confirmed, until it is settled.
    asked: Option<i64>,
    revoked: Option<Revoked>,
    /// Whether the consumer has given the segment back.
    released: bool,
}

/// A position to store for a grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Storing {
    pub(super) grant: i64,
    pub(super) segment: i32,
    pub(super) generation: Generation,
    pub(super) next: i64,
    /// How far was read for the grant.
    pub(super) read: i64,
}

/// What follows from a confirmation.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Settled {
    /// It has to be stored.
    Store(Storing),
    /// This position, or a higher one, is stored already.
    Known(i64),
    /// It no longer counts.
    Void,
}

/// What a change of the claims leads to.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Taken {
    /// What the consumer is told.
    pub(super) said: Vec<Said>,
    /// The claims to give back.
    pub(super) released: Vec<i64>,
}

/// A page to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Turn {
    pub(super) context_id: i64,
    pub(super) from: i64,
    /// Number of events that are worth reading.
    pub(super) room: i64,
}

/// The grants of a consumer.
#[derive(Debug)]
pub(super) struct Grants {
    /// Number of events of a segment that can be delivered and not confirmed.
    window: usize,
    /// By their numbers, which only grow.
    given: BTreeMap<i64, Grant>,
    /// The highest number given.
    last: i64,
    /// The grant that was read for last.
    turn: i64,
    /// Whether there can be new events since the last turn, which its page can be without.
    woken: bool,
    /// Number of segments that the events are divided into.
    segments: i32,
    /// Whether the server stops, and the consumer gets nothing more.
    leaving: bool,
}

impl Grants {
    pub(super) fn new(window: usize) -> Self {
        Self {
            window,
            given: BTreeMap::new(),
            last: 0,
            turn: 0,
            woken: false,
            segments: 1,
            leaving: false,
        }
    }

    /// Takes the claims of the consumer: grants new ones, and revokes or ends the others.
    pub(super) fn take(&mut self, claims: &[Claim]) -> Taken {
        let mut taken = Taken::default();
        for (number, grant) in &mut self.given {
            let claim = claims.iter().find(|claim| claim.number == grant.claim);
            let Some(now) = claim.and_then(|claim| claim.revoked) else {
                continue;
            };
            match &mut grant.revoked {
                // Only what is confirmed can have stopped to count.
                Some(revoked) => revoked.reason = now.reason,
                None => taken.said.extend(grant.revoke(*number, now)),
            }
        }
        self.end_idle(&mut taken);

        for claim in claims {
            if self.given.values().any(|grant| grant.claim == claim.number) || taken.released.contains(&claim.number) {
                continue;
            }
            if self.leaving || claim.revoked.is_some() {
                // The consumer never heard of it.
                taken.released.push(claim.number);
                continue;
            }
            self.last += 1;
            self.segments = claim.segments;
            taken.said.push(Said::Granted {
                grant: self.last,
                segment: claim.segment,
                next: claim.position,
                source: claim.source,
            });
            self.given.insert(self.last, Grant::of(claim));
        }
        taken
    }

    /// Revokes all grants, because the server stops: the consumer can finish what it has until `until`, or until
    /// earlier if it was told so. It is told again about a grant that was revoked already and has less time now.
    pub(super) fn leave(&mut self, now: Instant, until: Instant) -> Taken {
        self.leaving = true;
        let until = until.min(now + REVOCATION);
        let mut taken = Taken::default();
        for (number, grant) in &mut self.given {
            match &mut grant.revoked {
                Some(revoked) if until < revoked.until => {
                    revoked.until = until;
                    taken.said.push(Said::Revoking {
                        grant: *number,
                        reason: revoked.reason,
                        until,
                    });
                }
                Some(_) => {}
                None => {
                    let reason = Reason::Moved;
                    taken.said.extend(grant.revoke(*number, Revoked { reason, until }));
                }
            }
        }
        self.end_idle(&mut taken);
        taken
    }

    /// Ends the grants that are revoked and have nothing to wait for.
    fn end_idle(&mut self, taken: &mut Taken) {
        self.given.retain(|number, grant| {
            let Some(revoked) = grant.revoked.filter(|_| grant.waiting.is_empty()) else {
                return true;
            };
            taken.released.push(grant.claim);
            taken.said.push(Said::Ended {
                grant: *number,
                reason: revoked.reason,
            });
            false
        });
    }

    pub(super) fn is_empty(&self) -> bool {
        self.given.is_empty()
    }

    pub(super) fn is_leaving(&self) -> bool {
        self.leaving
    }

    /// Returns the claims, and how far each was read.
    pub(super) fn read(&self) -> impl Iterator<Item = (i64, i64)> {
        self.given.values().map(|grant| (grant.claim, grant.next))
    }

    /// Takes a confirmation that every event of `grant` below `next` is done.
    ///
    /// # Errors
    ///
    /// Returns an error if the grant was never given, or `next` is above what was delivered.
    pub(super) fn confirm(&mut self, grant: i64, next: i64) -> Result<(), Misuse> {
        let Some(grant) = self.at(grant)? else {
            return Ok(());
        };
        if next < 0 || next > grant.sent.max(grant.confirmed) {
            return Err(Misuse::Beyond { next, sent: grant.sent });
        }
        grant.asked = grant.asked.max(Some(next));
        Ok(())
    }

    /// Takes note that the consumer gives `grant` back.
    ///
    /// # Errors
    ///
    /// Returns an error if the grant was never given, or is not revoked.
    pub(super) fn release(&mut self, number: i64) -> Result<(), Misuse> {
        let Some(grant) = self.at(number)? else {
            return Ok(());
        };
        if grant.revoked.is_none() {
            return Err(Misuse::NotRevoking(number));
        }
        grant.released = true;
        Ok(())
    }

    /// Returns the segment of `grant`, unless it has ended.
    ///
    /// # Errors
    ///
    /// Returns an error if the grant was never given.
    pub(super) fn segment(&mut self, grant: i64) -> Result<Option<(i32, Generation)>, Misuse> {
        Ok(self.at(grant)?.map(|grant| (grant.segment, grant.generation)))
    }

    /// Returns the grant `number`, or `None` if it has ended.
    fn at(&mut self, number: i64) -> Result<Option<&mut Grant>, Misuse> {
        if number < 1 || number > self.last {
            return Err(Misuse::NeverGiven(number));
        }
        Ok(self.given.get_mut(&number))
    }

    /// Decides what follows from the confirmations since the last call.
    pub(super) fn settle(&mut self) -> Vec<(i64, Settled)> {
        let settled = self
            .given
            .iter_mut()
            .filter_map(|(number, grant)| Some((*number, grant.settle(*number)?)));
        settled.collect()
    }

    /// Returns the positions to store of the grants that were read further than what is stored, and have no event at
    /// the consumer.
    pub(super) fn passed(&self) -> Vec<Storing> {
        let passed = self
            .given
            .iter()
            .filter(|(_, grant)| grant.revoked.is_none() && grant.waiting.is_empty() && grant.next > grant.confirmed);
        passed
            .map(|(number, grant)| grant.storing(*number, grant.next))
            .collect()
    }

    /// Takes note that a position was stored.
    pub(super) fn stored(&mut self, storing: Storing) {
        if let Some(grant) = self.given.get_mut(&storing.grant) {
            grant.confirmed = grant.confirmed.max(storing.next);
        }
    }

    /// Returns when the next revoked grant ends, if its consumer doesn't give it back.
    pub(super) fn deadline(&self) -> Option<Instant> {
        self.given.values().filter_map(|grant| Some(grant.revoked?.until)).min()
    }

    /// Ends the grants that are over at `now`: the consumer is done with them, or their time is up.
    pub(super) fn end(&mut self, now: Instant) -> Taken {
        for grant in self.given.values_mut() {
            if grant.released || grant.revoked.is_some_and(|revoked| revoked.until <= now) {
                // The next consumer gets them.
                grant.waiting.clear();
            }
        }
        let mut taken = Taken::default();
        self.end_idle(&mut taken);
        taken
    }

    /// Takes note that there can be new events.
    pub(super) fn wake(&mut self) {
        self.woken = true;
        for grant in self.given.values_mut() {
            grant.caught_up = false;
        }
    }

    /// Returns the next page to read, if a grant wants events. The grants take turns.
    ///
    /// Worth reading is what the grant has room for, times the segments that the events are divided into.
    pub(super) fn next_turn(&mut self) -> Option<Turn> {
        let after = self.given.range((Bound::Excluded(self.turn), Bound::Unbounded));
        let mut from_there = after.chain(self.given.range(..=self.turn));
        let (number, grant) = from_there.find(|(_, grant)| grant.wants(self.window))?;
        self.turn = *number;
        self.woken = false;
        let room = i64::try_from(self.window - grant.waiting.len()).unwrap_or(i64::MAX);
        Some(Turn {
            context_id: grant.context_id,
            from: grant.next,
            room: room.saturating_mul(self.segments.into()),
        })
    }

    /// Divides `events` between the grants: all that match from the position `from` to below `covered`. `head` is the
    /// head of the context.
    ///
    /// Each grant whose next position is in this range gets its events, and not only the one that was read for.
    pub(super) fn deliver(
        &mut self,
        order: &Order,
        from: i64,
        covered: i64,
        head: i64,
        events: Vec<StoredEvent>,
    ) -> Vec<Said> {
        let mut delivered: BTreeMap<i64, Vec<StoredEvent>> = BTreeMap::new();
        // Their window is full. They continue with the first event that had no room.
        let mut full = Vec::new();
        let mut reached: BTreeMap<i32, (i64, &mut Grant)> = self
            .given
            .iter_mut()
            .filter(|(_, grant)| grant.revoked.is_none() && (from..=covered).contains(&grant.next))
            .map(|(number, grant)| (grant.segment, (*number, grant)))
            .collect();
        for event in events {
            let segment = segment_of(order, &event, self.segments);
            let Some((number, grant)) = reached.get_mut(&segment) else {
                continue;
            };
            if grant.next > event.position || full.contains(number) {
                continue;
            }
            if grant.waiting.len() >= self.window {
                grant.next = event.position;
                grant.caught_up = false;
                full.push(*number);
                continue;
            }
            grant.next = event.position + 1;
            grant.sent = grant.next;
            grant.waiting.push_back(event.position);
            delivered.entry(*number).or_default().push(event);
        }
        for (number, grant) in reached.into_values() {
            if !full.contains(&number) {
                grant.next = covered;
                grant.caught_up = covered >= head && !self.woken;
            }
        }
        let delivered = delivered.into_iter();
        delivered
            .map(|(grant, events)| Said::Events { grant, events })
            .collect()
    }
}

impl Grant {
    fn of(claim: &Claim) -> Self {
        Self {
            claim: claim.number,
            segment: claim.segment,
            context_id: claim.context_id,
            generation: claim.generation,
            next: claim.position,
            caught_up: false,
            waiting: VecDeque::new(),
            sent: claim.position,
            confirmed: claim.position,
            asked: None,
            revoked: None,
            released: false,
        }
    }

    /// Revokes the grant, and returns what the consumer is told if it has something to finish.
    fn revoke(&mut self, number: i64, revoked: Revoked) -> Option<Said> {
        self.revoked = Some(revoked);
        let Revoked { reason, until } = revoked;
        (!self.waiting.is_empty()).then_some(Said::Revoking {
            grant: number,
            reason,
            until,
        })
    }

    fn settle(&mut self, number: i64) -> Option<Settled> {
        let asked = self.asked.take()?;
        while self.waiting.front().is_some_and(|position| *position < asked) {
            self.waiting.pop_front();
        }
        let void = [Reason::Restarted, Reason::Changed];
        if self.revoked.is_some_and(|revoked| void.contains(&revoked.reason)) {
            return Some(Settled::Void);
        }
        // Without an event at the consumer, everything that was read is done.
        let next = if self.waiting.is_empty() {
            self.next.max(asked)
        } else {
            asked
        };
        if next <= self.confirmed {
            return Some(Settled::Known(self.confirmed));
        }
        Some(Settled::Store(self.storing(number, next)))
    }

    fn storing(&self, number: i64, next: i64) -> Storing {
        Storing {
            grant: number,
            segment: self.segment,
            generation: self.generation,
            next,
            read: self.next,
        }
    }

    fn wants(&self, window: usize) -> bool {
        self.revoked.is_none() && !self.caught_up && self.waiting.len() < window
    }
}

/// Returns `deadline`, or a time far away without one.
pub(super) fn or_never(deadline: Option<Instant>) -> Instant {
    deadline.unwrap_or_else(|| Instant::now() + Duration::from_hours(24))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use lamport_persistence::{Generation, StoredEvent, Tag};
    use tokio::time::Instant;

    use super::{Grants, Settled, Storing, Taken, Turn};
    use crate::delivery::division::{Claim, REVOCATION, Revoked};
    use crate::delivery::{Misuse, Reason, Said, Source, segment_of};
    use crate::record::{Everything, selection::Order};

    const GENERATION: Generation = Generation { id: 9, epoch: 4 };
    const SOURCE: Source = Source {
        subscription: 9,
        resets: 0,
    };

    /// A claim of one of two segments.
    fn claim(number: i64, segment: i32, position: i64) -> Claim {
        Claim {
            number,
            segment,
            segments: 2,
            position,
            context_id: 1,
            generation: GENERATION,
            source: SOURCE,
            revoked: None,
        }
    }

    fn revoked(claim: Claim, reason: Reason, until: Instant) -> Claim {
        Claim {
            revoked: Some(Revoked { reason, until }),
            ..claim
        }
    }

    fn turn(from: i64, room: i64) -> Turn {
        Turn {
            context_id: 1,
            from,
            room,
        }
    }

    fn everything() -> Order {
        Order::Everything(Everything {})
    }

    fn events(positions: impl IntoIterator<Item = i64>) -> Vec<StoredEvent> {
        let stored = |position| StoredEvent {
            position,
            body: Vec::new(),
            tags: Vec::new(),
        };
        positions.into_iter().map(stored).collect()
    }

    /// The grants with the positions of their events.
    fn sent(said: Vec<Said>) -> Vec<(i64, Vec<i64>)> {
        let events = said.into_iter().map(|said| match said {
            Said::Events { grant, events } => (grant, events.iter().map(|event| event.position).collect()),
            other => panic!("not events: {other:?}"),
        });
        events.collect()
    }

    /// A consumer with the claim 5 of the segment 0 from the position 0 on, and with the events 0 to 2.
    fn at_work() -> Grants {
        let mut grants = Grants::new(10);
        grants.take(&[claim(5, 0, 0)]);
        assert_eq!(grants.next_turn(), Some(turn(0, 20)), "10 for each of two segments");
        let said = grants.deliver(&everything(), 0, 3, 3, events(0..3));
        assert_eq!(sent(said), [(1, vec![0, 1, 2])]);
        grants
    }

    fn storing(next: i64, read: i64) -> Storing {
        Storing {
            grant: 1,
            segment: 0,
            generation: GENERATION,
            next,
            read,
        }
    }

    fn store(next: i64, read: i64) -> Vec<(i64, Settled)> {
        vec![(1, Settled::Store(storing(next, read)))]
    }

    fn ended(grant: i64, reason: Reason) -> Said {
        Said::Ended { grant, reason }
    }

    #[test]
    fn an_append_during_a_read_is_read_next() {
        let mut grants = Grants::new(10);
        grants.take(&[claim(5, 0, 0)]);
        assert_eq!(grants.next_turn(), Some(turn(0, 20)));
        grants.wake();
        // The page is from before the append.
        grants.deliver(&everything(), 0, 3, 3, events(0..3));
        assert_eq!(grants.next_turn(), Some(turn(3, 14)));
        grants.deliver(&everything(), 3, 3, 3, events([]));
        assert_eq!(grants.next_turn(), None);
    }

    #[test]
    fn a_window_stops_before_the_first_event_without_room_and_continues_there() {
        let mut grants = Grants::new(2);
        grants.take(&[claim(1, 0, 10)]);
        assert_eq!(grants.next_turn(), Some(turn(10, 4)));
        let said = grants.deliver(&everything(), 10, 20, 20, events([11, 13, 17, 18]));
        assert_eq!(sent(said), [(1, vec![11, 13])]);
        assert_eq!(grants.next_turn(), None);

        grants.confirm(1, 12).unwrap();
        assert_eq!(grants.settle(), store(12, 17));
        assert_eq!(grants.next_turn(), Some(turn(17, 2)));
        let said = grants.deliver(&everything(), 17, 20, 20, events([17, 18]));
        assert_eq!(sent(said), [(1, vec![17])]);
    }

    #[test]
    fn one_page_is_for_every_segment_that_it_reaches() {
        let order = Order::Tag(b"o".to_vec());
        let tagged = |position, value: &str| StoredEvent {
            position,
            body: Vec::new(),
            tags: vec![Tag {
                key: b"o".to_vec(),
                value: value.as_bytes().to_vec(),
            }],
        };
        let segment = |value| segment_of(&order, &tagged(0, value), 2);
        let (zero, one) = if segment("a") == 0 { ("a", "b") } else { ("b", "a") };
        assert_eq!((segment(zero), segment(one)), (0, 1));

        // The second one is further than the first, and doesn't get event 1 again.
        let mut grants = Grants::new(10);
        grants.take(&[claim(1, 0, 0), claim(2, 1, 3)]);
        let page = vec![tagged(0, zero), tagged(1, one), tagged(3, one), tagged(4, zero)];
        assert_eq!(grants.next_turn(), Some(turn(0, 20)));
        let said = grants.deliver(&order, 0, 5, 5, page);
        assert_eq!(sent(said), [(1, vec![0, 4]), (2, vec![3])]);
        assert_eq!(grants.next_turn(), None, "both have read everything");

        // One that starts above the page stays there.
        let mut grants = Grants::new(10);
        grants.take(&[claim(1, 0, 0), claim(2, 1, 100)]);
        grants.deliver(&order, 0, 5, 200, vec![tagged(0, one)]);
        assert_eq!(grants.read().collect::<Vec<_>>(), [(1, 5), (2, 100)]);
    }

    #[test]
    fn a_confirmation_is_stored_once_and_as_far_as_was_read() {
        let mut grants = at_work();
        assert_eq!(grants.settle(), []);
        grants.confirm(1, 2).unwrap();
        grants.confirm(1, 1).unwrap();
        assert_eq!(grants.settle(), store(2, 3));
        grants.stored(storing(2, 3));
        for repeated in [2, 0] {
            grants.confirm(1, repeated).unwrap();
            assert_eq!(grants.settle(), [(1, Settled::Known(2))]);
        }
        assert_eq!(grants.passed(), []);

        // The events 3 to 8 don't match. Once 2 is done, they are too.
        grants.wake();
        assert_eq!(
            grants.next_turn(),
            Some(turn(3, 18)),
            "one of its 10 is at the consumer"
        );
        grants.deliver(&everything(), 3, 9, 9, Vec::new());
        assert_eq!(grants.passed(), [], "the consumer has one still");
        grants.confirm(1, 3).unwrap();
        assert_eq!(grants.settle(), store(9, 9));
        assert_eq!(grants.passed(), [storing(9, 9)], "it is not stored yet");
        grants.stored(storing(9, 9));
        assert_eq!(grants.passed(), []);
    }

    #[test]
    fn what_makes_no_sense_is_distinguished_from_what_is_late() {
        let mut grants = at_work();
        assert_eq!(grants.confirm(1, 4), Err(Misuse::Beyond { next: 4, sent: 3 }));
        assert_eq!(grants.confirm(1, -1), Err(Misuse::Beyond { next: -1, sent: 3 }));
        assert_eq!(grants.release(1), Err(Misuse::NotRevoking(1)));
        for grant in [0, 2, -1] {
            assert_eq!(grants.confirm(grant, 1), Err(Misuse::NeverGiven(grant)));
            assert_eq!(grants.release(grant), Err(Misuse::NeverGiven(grant)));
            assert_eq!(grants.segment(grant), Err(Misuse::NeverGiven(grant)));
        }
        let now = Instant::now();
        grants.take(&[revoked(claim(5, 0, 0), Reason::Moved, now + REVOCATION)]);
        grants.release(1).unwrap();
        assert_eq!(grants.end(now).released, [5]);
        grants.confirm(1, 99).unwrap();
        grants.release(1).unwrap();
        assert_eq!(grants.segment(1), Ok(None));
        assert_eq!(grants.settle(), []);
    }

    #[test]
    fn a_revoked_grant_ends_once_the_consumer_is_done_and_at_its_deadline_at_the_latest() {
        let now = Instant::now();
        let until = now + REVOCATION;
        let claims = [revoked(claim(5, 0, 0), Reason::Moved, until)];
        for (done, released) in [(true, false), (false, true), (false, false)] {
            let mut grants = at_work();
            let revoking = Said::Revoking {
                grant: 1,
                reason: Reason::Moved,
                until,
            };
            let expected = Taken {
                said: vec![revoking],
                released: vec![],
            };
            assert_eq!(grants.take(&claims), expected);
            grants.wake();
            assert_eq!(grants.next_turn(), None, "no more events of it");
            assert_eq!(grants.take(&claims), Taken::default(), "it is told once");
            assert_eq!(grants.end(now), Taken::default());
            assert_eq!(grants.deadline(), Some(until));

            let next = if done { 3 } else { 1 };
            grants.confirm(1, next).unwrap();
            assert_eq!(grants.settle(), store(next, 3), "it counts");
            if released {
                grants.release(1).unwrap();
            }
            let expected = Taken {
                said: vec![ended(1, Reason::Moved)],
                released: vec![5],
            };
            assert_eq!(grants.end(if done || released { now } else { until }), expected);
            assert!(grants.is_empty());
            assert_eq!(grants.deadline(), None);
        }
    }

    #[test]
    fn a_grant_without_events_at_the_consumer_ends_at_once() {
        let mut grants = Grants::new(10);
        grants.take(&[claim(5, 0, 7)]);
        let taken = grants.take(&[
            revoked(claim(5, 0, 7), Reason::Paused, Instant::now() + REVOCATION),
            claim(6, 1, 8),
        ]);
        let granted = Said::Granted {
            grant: 2,
            segment: 1,
            next: 8,
            source: SOURCE,
        };
        let expected = Taken {
            said: vec![ended(1, Reason::Paused), granted],
            released: vec![5],
        };
        assert_eq!(taken, expected);
    }

    #[test]
    fn confirmations_from_before_a_reset_do_not_count() {
        for reason in [Reason::Restarted, Reason::Changed] {
            let mut grants = at_work();
            let until = Instant::now() + REVOCATION;
            grants.take(&[revoked(claim(5, 0, 0), reason, until)]);
            grants.confirm(1, 3).unwrap();
            assert_eq!(grants.settle(), [(1, Settled::Void)]);
            assert_eq!(grants.end(Instant::now()).said, [ended(1, reason)]);

            // The same for a grant that was revoked already.
            let mut grants = at_work();
            grants.take(&[revoked(claim(5, 0, 0), Reason::Paused, until)]);
            assert_eq!(grants.take(&[revoked(claim(5, 0, 0), reason, until)]), Taken::default());
            grants.confirm(1, 1).unwrap();
            assert_eq!(grants.settle(), [(1, Settled::Void)]);
            grants.release(1).unwrap();
            assert_eq!(grants.end(Instant::now()).said, [ended(1, reason)]);
        }
    }

    #[test]
    fn a_claim_that_was_revoked_before_it_was_seen_is_given_back() {
        let mut grants = Grants::new(10);
        let taken = grants.take(&[revoked(claim(5, 0, 0), Reason::Moved, Instant::now())]);
        let expected = Taken {
            said: vec![],
            released: vec![5],
        };
        assert_eq!(taken, expected);
    }

    #[test]
    fn a_server_that_stops_waits_for_events_at_the_consumer_and_no_longer_than_told() {
        let now = Instant::now();
        let until = now + Duration::from_secs(1);
        let mut grants = at_work();
        grants.take(&[claim(5, 0, 0), claim(6, 1, 0)]);
        let revoking = |until| Said::Revoking {
            grant: 1,
            reason: Reason::Moved,
            until,
        };
        let expected = Taken {
            said: vec![revoking(until), ended(2, Reason::Moved)],
            released: vec![6],
        };
        assert_eq!(grants.leave(now, until), expected);
        assert!(!grants.is_empty());
        assert_eq!(grants.deadline(), Some(until));
        // What was given out in the meantime goes back.
        assert_eq!(grants.take(&[claim(5, 0, 0), claim(7, 1, 0)]).released, [7]);
        grants.confirm(1, 3).unwrap();
        assert_eq!(grants.settle(), store(3, 3), "it counts");
        assert_eq!(grants.end(now).released, [5]);
        assert!(grants.is_empty());

        // A segment never waits longer than usual.
        let mut grants = at_work();
        grants.leave(now, now + 2 * REVOCATION);
        assert_eq!(grants.deadline(), Some(now + REVOCATION));

        // A grant that was revoked already never gets more time.
        for (before, told) in [(until + REVOCATION, vec![revoking(until)]), (now, vec![])] {
            let mut grants = at_work();
            grants.take(&[revoked(claim(5, 0, 0), Reason::Moved, before)]);
            assert_eq!(grants.leave(now, until).said, told);
            assert_eq!(grants.deadline(), Some(before.min(until)));
        }
    }

    #[test]
    fn grants_take_turns() {
        let mut grants = Grants::new(10);
        grants.take(&[claim(1, 0, 10), claim(2, 1, 200)]);
        let mut turns = Vec::new();
        for _ in 0..4 {
            let from = grants.next_turn().unwrap().from;
            turns.push(from);
            grants.deliver(&Order::Tag(vec![1]), from, from + 5, 10_000, Vec::new());
        }
        assert_eq!(turns, [10, 200, 15, 205]);
    }
}
