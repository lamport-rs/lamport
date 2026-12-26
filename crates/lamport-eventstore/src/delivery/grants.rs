//! What a consumer has of a subscription, and what follows from what it says: decided without I/O.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::time::Duration;

use lamport_persistence::{Assignment, CLOSE_TIMEOUT, Claimed, ReadTo, Stored};
use tokio::time::Instant;

use super::{Misuse, Order, Reason, Said, Source, segment_of};

/// One hand-out of a segment to the consumer.
#[derive(Debug)]
struct Grant {
    segment: i32,
    /// Number of the delivery the segment was claimed for. The database takes a confirmation for
    /// that one only.
    epoch: i64,
    /// The first position the segment was claimed from.
    claimed: i64,
    /// The first position not looked at yet.
    next: i64,
    /// Whether everything stored was looked at, so that reading can wait for a change.
    caught_up: bool,
    /// Positions of the events that were sent and not confirmed.
    waiting: VecDeque<i64>,
    /// The highest position a consumer may confirm: the one after the last event it was sent.
    sent: i64,
    /// Every event below this position is done, and that is stored.
    confirmed: i64,
    /// What the consumer confirmed and was not answered.
    asked: Option<i64>,
    /// Set once the segment is to go.
    revoked: Option<Revoked>,
}

#[derive(Debug, Clone, Copy)]
struct Revoked {
    reason: Reason,
    /// When the consumer is not waited for any longer.
    until: Instant,
    /// Whether the consumer said it is done.
    released: bool,
    /// Whether the database waits for the consumer too, and is to be told that it is done.
    closing: bool,
}

/// A position to store for a grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Storing {
    pub(super) grant: i64,
    pub(super) segment: i32,
    pub(super) epoch: i64,
    pub(super) next: i64,
}

/// What a confirmation comes to.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Settled {
    /// It is to be stored.
    Store(Storing),
    /// As much is stored already.
    Known(i64),
    /// It counts no more.
    Void,
}

/// What the consumer has of the subscription.
#[derive(Debug)]
pub(super) struct Grants {
    /// How many events of a segment may be sent and not confirmed.
    window: usize,
    /// By their numbers, which only grow.
    given: BTreeMap<i64, Grant>,
    /// The highest number given.
    last: i64,
    /// The grant that was read for last.
    turn: i64,
    /// Number of segments and count of resets when segments were last claimed.
    division: Option<(i32, i64)>,
    /// Whether the subscription has another selection than the consumer opened.
    changed: bool,
    /// Whether the node stops, and the consumer is given nothing more.
    leaving: bool,
}

impl Grants {
    pub(super) fn new(window: usize) -> Self {
        Self {
            window,
            given: BTreeMap::new(),
            last: 0,
            turn: 0,
            division: None,
            changed: false,
            leaving: false,
        }
    }

    /// The segments the consumer may be at work on.
    pub(super) fn unconfirmed(&self) -> Vec<i32> {
        let at_work = self
            .given
            .values()
            .filter(|grant| grant.revoked.is_some() || !grant.waiting.is_empty());
        at_work.map(|grant| grant.segment).collect()
    }

    /// How far the segments were read for, also those that are to go: what the consumer confirms
    /// of events the database lost must not count for the ones in their place.
    pub(super) fn read(&self) -> Vec<ReadTo> {
        let read = self.given.values().filter(|grant| grant.next > grant.claimed);
        let read = read.map(|grant| ReadTo {
            segment: grant.segment,
            epoch: grant.epoch,
            token: grant.next - 1,
        });
        read.collect()
    }

    /// Takes in what the database gives the consumer, which was asked at `asked`, and returns
    /// what there is to tell the consumer.
    ///
    /// The time a segment waits for its consumer begins before the database's own does, so that
    /// a grant ends before anybody else is given the segment.
    pub(super) fn take(&mut self, assignment: &Assignment, selection: &[u8], asked: Instant) -> Vec<Said> {
        let mut said = Vec::new();
        self.changed |= assignment.selection.as_deref() != Some(selection);
        let division = (assignment.segments, assignment.resets);
        let divided = self.division.is_some_and(|before| before != division);
        self.division = Some(division);

        let until = asked + CLOSE_TIMEOUT;
        self.given.retain(|number, grant| {
            if grant.revoked.is_some() {
                return true;
            }
            let claim = assignment.held.iter().find(|claim| claim.segment == grant.segment);
            let reason = if self.changed {
                Reason::Changed
            } else if claim.is_some_and(|claim| claim.epoch == grant.epoch) {
                return true;
            } else if divided || claim.is_some() {
                Reason::Restarted
            } else {
                Reason::Moved
            };
            if grant.waiting.is_empty() {
                said.push(Said::Ended { grant: *number, reason });
                return false;
            }
            grant.revoked = Some(Revoked {
                reason,
                until,
                released: false,
                closing: true,
            });
            said.push(Said::Revoking {
                grant: *number,
                reason,
                until,
            });
            true
        });
        if self.changed || self.leaving {
            return said;
        }
        let source = Source {
            incarnation: assignment.incarnation,
            resets: assignment.resets,
        };
        for claim in &assignment.held {
            // One that the consumer may still be at work on is granted again once that ended.
            if self.given.values().any(|grant| grant.segment == claim.segment) {
                continue;
            }
            self.last += 1;
            let grant = Grant::of(*claim);
            said.push(Said::Granted {
                grant: self.last,
                segment: grant.segment,
                next: grant.next,
                source,
            });
            self.given.insert(self.last, grant);
        }
        said
    }

    /// Takes back every segment, because the node stops: the consumer may finish what it is at
    /// until `until`, or until earlier if it was told so. Returns what there is to tell it, which
    /// is once more that a segment is to go if there is less time for that now.
    ///
    /// Nobody else is given a segment before the consumer is gone from the database, or its
    /// time to wait is over there. That begins after `now` at the earliest.
    pub(super) fn leave(&mut self, now: Instant, until: Instant) -> Vec<Said> {
        self.leaving = true;
        let until = until.min(now + CLOSE_TIMEOUT);
        let reason = Reason::Moved;
        let mut said = Vec::new();
        self.given.retain(|number, grant| {
            if let Some(revoked) = &mut grant.revoked {
                if until < revoked.until {
                    revoked.until = until;
                    said.push(Said::Revoking {
                        grant: *number,
                        reason: revoked.reason,
                        until,
                    });
                }
                return true;
            }
            if grant.waiting.is_empty() {
                said.push(Said::Ended { grant: *number, reason });
                return false;
            }
            grant.revoked = Some(Revoked {
                reason,
                until,
                released: false,
                closing: false,
            });
            said.push(Said::Revoking {
                grant: *number,
                reason,
                until,
            });
            true
        });
        said
    }

    /// Takes in that the consumer was not sent the events of `grant` from the position `from` on,
    /// and is not going to be: the grant is being revoked, and waits for the others only.
    pub(super) fn withdraw(&mut self, grant: i64, from: i64) {
        let Some(grant) = self.given.get_mut(&grant) else {
            return;
        };
        while grant.waiting.back().is_some_and(|position| *position >= from) {
            grant.waiting.pop_back();
        }
        grant.next = grant.next.min(from);
        grant.sent = grant.sent.min(from);
    }

    /// Whether a grant can end without waiting for anything.
    pub(super) fn is_any_done(&self) -> bool {
        self.given.values().any(Grant::is_done)
    }

    /// Whether the segments were taken back because the node stops.
    pub(super) fn is_leaving(&self) -> bool {
        self.leaving
    }

    /// Whether the consumer is done with everything it had when the node was stopped.
    pub(super) fn has_left(&self) -> bool {
        self.leaving && self.given.is_empty()
    }

    /// Whether the consumer has nothing left of a subscription that changed.
    pub(super) fn is_over(&self) -> bool {
        self.changed && self.given.is_empty()
    }

    /// Takes in that every event of `grant` below `next` is done.
    ///
    /// # Errors
    ///
    /// Fails if the grant was never given, or `next` is beyond what was sent.
    pub(super) fn confirm(&mut self, grant: i64, next: i64) -> Result<(), Misuse> {
        let Some(grant) = self.at(grant)? else { return Ok(()) };
        if next < 0 || next > grant.sent.max(grant.confirmed) {
            return Err(Misuse::Beyond { next, sent: grant.sent });
        }
        grant.asked = grant.asked.max(Some(next));
        Ok(())
    }

    /// Takes in that the consumer is done with `grant`.
    ///
    /// # Errors
    ///
    /// Fails if the grant was never given, or is not being revoked.
    pub(super) fn release(&mut self, number: i64) -> Result<(), Misuse> {
        let Some(grant) = self.at(number)? else { return Ok(()) };
        let revoked = grant.revoked.as_mut().ok_or(Misuse::NotRevoking(number))?;
        revoked.released = true;
        Ok(())
    }

    /// Returns the segment of `grant` and the delivery it is of, unless the grant has ended.
    ///
    /// # Errors
    ///
    /// Fails if the grant was never given.
    pub(super) fn segment(&mut self, grant: i64) -> Result<Option<(i32, i64)>, Misuse> {
        Ok(self.at(grant)?.map(|grant| (grant.segment, grant.epoch)))
    }

    /// Returns the grant `number`, or `None` if it has ended.
    fn at(&mut self, number: i64) -> Result<Option<&mut Grant>, Misuse> {
        if number < 1 || number > self.last {
            return Err(Misuse::NeverGiven(number));
        }
        Ok(self.given.get_mut(&number))
    }

    /// The grants with a confirmation that was not answered, or that may end.
    pub(super) fn unsettled(&self) -> Vec<i64> {
        let unsettled = self
            .given
            .iter()
            .filter(|(_, grant)| grant.asked.is_some() || grant.is_done());
        unsettled.map(|(number, _)| *number).collect()
    }

    /// Decides what the consumer confirmed of `number`, if anything.
    pub(super) fn settle(&mut self, number: i64) -> Option<Settled> {
        let grant = self.given.get_mut(&number)?;
        let asked = grant.asked.take()?;
        while grant.waiting.front().is_some_and(|position| *position < asked) {
            grant.waiting.pop_front();
        }
        if grant
            .revoked
            .is_some_and(|revoked| matches!(revoked.reason, Reason::Restarted | Reason::Changed))
        {
            return Some(Settled::Void);
        }
        // With nothing left to wait for, whatever was looked at is done.
        let next = if grant.waiting.is_empty() {
            grant.next.max(asked)
        } else {
            asked
        };
        if next <= grant.confirmed {
            return Some(Settled::Known(grant.confirmed));
        }
        Some(Settled::Store(Storing {
            grant: number,
            segment: grant.segment,
            epoch: grant.epoch,
            next,
        }))
    }

    /// The positions to store of segments that few events are for: each looked further than what
    /// is stored, and its consumer has nothing of it.
    pub(super) fn passed(&self) -> Vec<Storing> {
        let passed = self
            .given
            .iter()
            .filter(|(_, grant)| grant.revoked.is_none() && grant.waiting.is_empty() && grant.next > grant.confirmed);
        let passed = passed.map(|(number, grant)| Storing {
            grant: *number,
            segment: grant.segment,
            epoch: grant.epoch,
            next: grant.next,
        });
        passed.collect()
    }

    /// Takes in that a position was stored.
    pub(super) fn stored(&mut self, storing: Storing) {
        if let Some(grant) = self.given.get_mut(&storing.grant) {
            grant.confirmed = grant.confirmed.max(storing.next);
        }
    }

    /// Whether the segment of `number` is not to go.
    pub(super) fn is_kept(&self, number: i64) -> bool {
        self.given.get(&number).is_some_and(|grant| grant.revoked.is_none())
    }

    /// When the next grant ends whose consumer does not say that it is done.
    pub(super) fn deadline(&self) -> Option<Instant> {
        self.given.values().filter_map(|grant| Some(grant.revoked?.until)).min()
    }

    /// Ends a grant that is over at `now`: the consumer is done with it, or its time is up.
    /// Returns its segment, if the database waits for that, and what there is to tell the consumer.
    pub(super) fn end(&mut self, now: Instant) -> Option<(Option<i32>, Said)> {
        let (number, revoked) = self.given.iter().find_map(|(number, grant)| {
            let revoked = grant.revoked?;
            (grant.is_done() || revoked.until <= now).then_some((*number, revoked))
        })?;
        let grant = self.given.remove(&number)?;
        let ended = Said::Ended {
            grant: number,
            reason: revoked.reason,
        };
        Some((revoked.closing.then_some(grant.segment), ended))
    }

    /// Takes note that more may have been stored.
    pub(super) fn wake(&mut self) {
        for grant in self.given.values_mut() {
            grant.caught_up = false;
        }
    }

    /// Whether the consumer has a segment.
    pub(super) fn has_any(&self) -> bool {
        !self.given.is_empty()
    }

    /// Whether a grant wants events.
    pub(super) fn wants_any(&self) -> bool {
        self.given.values().any(|grant| grant.wants(self.window))
    }

    /// Returns the position to read from next, if a grant wants events, and how many events are
    /// worth reading: what the grant has room for, and as many for each of the segments the
    /// events are divided over. The grants take turns.
    pub(super) fn next_turn(&mut self) -> Option<(i64, i64)> {
        let after = self.given.range((Bound::Excluded(self.turn), Bound::Unbounded));
        let mut from_there = after.chain(self.given.range(..=self.turn));
        let (number, grant) = from_there.find(|(_, grant)| grant.wants(self.window))?;
        self.turn = *number;
        let room = i64::try_from(self.window - grant.waiting.len()).unwrap_or(i64::MAX);
        let segments = self.division.map_or(1, |(segments, _)| i64::from(segments));
        Some((grant.next, room.saturating_mul(segments)))
    }

    /// Divides `events` over the grants: all that match from the position `from` to below
    /// `covered`. `head` is the position after the last event of the context.
    ///
    /// Not only the grant that was read for gets its events: what the others have looked at
    /// ends somewhere in between more often than not, as after every new event.
    pub(super) fn deliver(
        &mut self,
        order: &Order,
        from: i64,
        covered: i64,
        head: i64,
        events: Vec<Stored>,
    ) -> Vec<Said> {
        let Some((segments, _)) = self.division else {
            return Vec::new();
        };
        let mut delivered: BTreeMap<i64, Vec<Stored>> = BTreeMap::new();
        // Those whose window is full. They stop before the first event there is no room for.
        let mut full = Vec::new();
        let reached = |grant: &Grant| grant.revoked.is_none() && (from..=covered).contains(&grant.next);
        for event in events {
            let segment = segment_of(order, &event, segments);
            let grant = self
                .given
                .iter_mut()
                .find(|(_, grant)| grant.segment == segment && reached(grant) && grant.next <= event.position);
            let Some((number, grant)) = grant else { continue };
            if full.contains(number) {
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
        for (number, grant) in &mut self.given {
            if reached(grant) && !full.contains(number) {
                grant.next = covered;
                grant.caught_up = covered >= head;
            }
        }
        let delivered = delivered.into_iter();
        delivered
            .map(|(grant, events)| Said::Events { grant, events })
            .collect()
    }
}

impl Grant {
    fn of(claim: Claimed) -> Self {
        let next = claim.position + 1;
        Self {
            segment: claim.segment,
            epoch: claim.epoch,
            claimed: next,
            next,
            caught_up: false,
            waiting: VecDeque::new(),
            sent: next,
            confirmed: next,
            asked: None,
            revoked: None,
        }
    }

    /// Whether there may be events to send it.
    fn wants(&self, window: usize) -> bool {
        self.revoked.is_none() && !self.caught_up && self.waiting.len() < window
    }

    /// Whether the segment can go: the consumer said it is done, or confirmed all it was sent.
    fn is_done(&self) -> bool {
        self.revoked
            .is_some_and(|revoked| revoked.released || self.waiting.is_empty())
    }
}

/// How long is left until `deadline`, or for ever without one.
pub(super) fn until(deadline: Option<Instant>) -> Instant {
    // Far enough, and not past what a timer takes.
    deadline.unwrap_or_else(|| Instant::now() + Duration::from_hours(24))
}

#[cfg(test)]
mod tests {
    use lamport_persistence::Tag;

    use super::*;

    const SELECTION: &[u8] = b"placed";

    fn claim(segment: i32, position: i64, epoch: i64) -> Claimed {
        Claimed {
            segment,
            position,
            replay_until: -1,
            epoch,
        }
    }

    fn assignment(held: &[Claimed]) -> Assignment {
        Assignment {
            segments: 2,
            selection: Some(SELECTION.to_vec()),
            incarnation: 9,
            resets: 0,
            held: held.to_vec(),
        }
    }

    /// Events of everything at these positions.
    fn events(positions: impl IntoIterator<Item = i64>) -> Vec<Stored> {
        let stored = |position| Stored {
            position,
            body: Vec::new(),
            tags: None,
        };
        positions.into_iter().map(stored).collect()
    }

    /// The grants with their events' positions.
    fn sent(said: Vec<Said>) -> Vec<(i64, Vec<i64>)> {
        let events = said.into_iter().map(|said| match said {
            Said::Events { grant, events } => (grant, events.iter().map(|event| event.position).collect()),
            other => panic!("not events: {other:?}"),
        });
        events.collect()
    }

    /// A consumer with one segment from position 0 on, and the events 0 to 2 of it.
    fn at_work() -> Grants {
        let mut grants = Grants::new(10);
        grants.take(&assignment(&[claim(0, -1, 4)]), SELECTION, Instant::now());
        let (from, room) = grants.next_turn().unwrap();
        assert_eq!((from, room), (0, 20), "10 for each of two segments");
        let said = grants.deliver(&Order::Everything, from, 3, 3, events(0..3));
        assert_eq!(sent(said), [(1, vec![0, 1, 2])]);
        grants
    }

    fn storing(next: i64) -> Settled {
        Settled::Store(Storing {
            grant: 1,
            segment: 0,
            epoch: 4,
            next,
        })
    }

    #[test]
    fn a_window_stops_before_the_first_event_without_room_and_goes_on_there() {
        let mut grants = Grants::new(2);
        grants.take(&assignment(&[claim(0, 9, 0)]), SELECTION, Instant::now());
        assert_eq!(grants.next_turn(), Some((10, 4)));
        let said = grants.deliver(&Order::Everything, 10, 20, 20, events([11, 13, 17, 18]));
        assert_eq!(sent(said), [(1, vec![11, 13])]);
        assert_eq!((grants.next_turn(), grants.wants_any()), (None, false));

        grants.confirm(1, 12).unwrap();
        assert!(matches!(
            grants.settle(1),
            Some(Settled::Store(Storing { next: 12, .. }))
        ));
        assert_eq!(grants.next_turn(), Some((17, 2)));
        let said = grants.deliver(&Order::Everything, 17, 20, 20, events([17, 18]));
        assert_eq!(sent(said), [(1, vec![17])]);
    }

    #[test]
    fn one_read_serves_every_segment_it_reaches() {
        let order = Order::Tag(b"o".to_vec());
        let tagged = |position, value: &str| Stored {
            position,
            body: Vec::new(),
            tags: Some(vec![Tag {
                key: b"o".to_vec(),
                value: value.as_bytes().to_vec(),
            }]),
        };
        let segment = |value| segment_of(&order, &tagged(0, value), 2);
        let (zero, one) = if segment("a") == 0 { ("a", "b") } else { ("b", "a") };
        assert_eq!((segment(zero), segment(one)), (0, 1));

        // The second is further than the first: what it has seen is not sent to it again.
        let mut grants = Grants::new(10);
        grants.take(
            &assignment(&[claim(0, -1, 0), claim(1, 2, 0)]),
            SELECTION,
            Instant::now(),
        );
        let read = vec![tagged(0, zero), tagged(1, one), tagged(3, one), tagged(4, zero)];
        assert_eq!(grants.next_turn(), Some((0, 20)));
        let said = grants.deliver(&order, 0, 5, 5, read);
        assert_eq!(sent(said), [(1, vec![0, 4]), (2, vec![3])]);
        assert!(!grants.wants_any(), "both looked at everything there is");

        // One that begins beyond what was read is left alone.
        let mut grants = Grants::new(10);
        grants.take(
            &assignment(&[claim(0, -1, 0), claim(1, 99, 0)]),
            SELECTION,
            Instant::now(),
        );
        grants.deliver(&order, 0, 5, 200, vec![tagged(0, one)]);
        let read = ReadTo {
            segment: 0,
            epoch: 0,
            token: 4,
        };
        assert_eq!(grants.read(), [read]);
        assert!(grants.wants_any());
    }

    #[test]
    fn a_confirmation_is_stored_once_and_as_far_as_was_looked() {
        let mut grants = at_work();
        assert_eq!(grants.unconfirmed(), [0]);
        assert_eq!(grants.settle(1), None);
        grants.confirm(1, 2).unwrap();
        grants.confirm(1, 1).unwrap();
        assert_eq!(grants.unsettled(), [1]);
        assert_eq!(grants.settle(1), Some(storing(2)));
        grants.stored(Storing {
            grant: 1,
            segment: 0,
            epoch: 4,
            next: 2,
        });
        for repeated in [2, 0] {
            grants.confirm(1, repeated).unwrap();
            assert_eq!(grants.settle(1), Some(Settled::Known(2)));
        }
        assert_eq!(grants.passed(), []);

        // Events 3 to 8 are for nobody here. Once 2 is done, they are too.
        grants.wake();
        assert_eq!(grants.next_turn(), Some((3, 18)), "one of its 10 is out");
        grants.deliver(&Order::Everything, 3, 9, 9, Vec::new());
        assert_eq!(grants.passed(), [], "the consumer is still at one");
        grants.confirm(1, 3).unwrap();
        assert_eq!(grants.settle(1), Some(storing(9)));
        assert_eq!(grants.unconfirmed(), [0; 0]);
    }

    #[test]
    fn what_makes_no_sense_is_told_from_what_is_late() {
        let mut grants = at_work();
        assert_eq!(grants.confirm(1, 4), Err(Misuse::Beyond { next: 4, sent: 3 }));
        assert_eq!(grants.confirm(1, -1), Err(Misuse::Beyond { next: -1, sent: 3 }));
        assert_eq!(grants.release(1), Err(Misuse::NotRevoking(1)));
        for grant in [0, 2, -1] {
            assert_eq!(grants.confirm(grant, 1), Err(Misuse::NeverGiven(grant)));
            assert_eq!(grants.release(grant), Err(Misuse::NeverGiven(grant)));
            assert_eq!(grants.segment(grant), Err(Misuse::NeverGiven(grant)));
        }
        grants.take(&assignment(&[]), SELECTION, Instant::now());
        grants.release(1).unwrap();
        assert!(grants.end(Instant::now()).is_some());
        // Whatever it says now is late.
        grants.confirm(1, 99).unwrap();
        grants.release(1).unwrap();
        assert_eq!(grants.segment(1), Ok(None));
        assert_eq!(grants.unsettled(), [0; 0]);
    }

    #[test]
    fn a_segment_that_moves_waits_for_its_consumer_and_no_longer_than_it_may() {
        let asked = Instant::now();
        for (done, released) in [(true, false), (false, true), (false, false)] {
            let mut grants = at_work();
            let said = grants.take(&assignment(&[]), SELECTION, asked);
            let [
                Said::Revoking {
                    grant: 1,
                    reason: Reason::Moved,
                    until,
                },
            ] = said[..]
            else {
                panic!("{said:?}")
            };
            assert_eq!(until, asked + CLOSE_TIMEOUT);
            assert!(!grants.wants_any(), "no more events of it");
            assert_eq!(
                grants.read()[0].token,
                2,
                "the database is asked whether it has them still"
            );
            assert_eq!(grants.unconfirmed(), [0]);
            assert_eq!(grants.take(&assignment(&[]), SELECTION, asked), [], "it is told once");
            assert_eq!(grants.end(asked), None);
            assert_eq!(grants.deadline(), Some(asked + CLOSE_TIMEOUT));

            grants.confirm(1, if done { 3 } else { 1 }).unwrap();
            assert_eq!(grants.settle(1), Some(storing(if done { 3 } else { 1 })), "it counts");
            if released {
                grants.release(1).unwrap();
            }
            let now = if done || released { asked } else { asked + CLOSE_TIMEOUT };
            let ended = Said::Ended {
                grant: 1,
                reason: Reason::Moved,
            };
            assert_eq!(grants.end(now), Some((Some(0), ended)));
            assert_eq!((grants.end(now), grants.deadline()), (None, None));
        }
    }

    #[test]
    fn a_segment_that_starts_again_is_granted_once_its_consumer_is_done() {
        let mut grants = at_work();
        let reset = Assignment {
            resets: 1,
            ..assignment(&[claim(0, -1, 5)])
        };
        let said = grants.take(&reset, SELECTION, Instant::now());
        let restarted = Reason::Restarted;
        assert!(matches!(said[..], [Said::Revoking { reason, .. }] if reason == restarted));
        grants.confirm(1, 3).unwrap();
        assert_eq!(grants.settle(1), Some(Settled::Void), "it does not undo the reset");
        assert_eq!(
            grants.end(Instant::now()),
            Some((
                Some(0),
                Said::Ended {
                    grant: 1,
                    reason: restarted
                }
            ))
        );
        let again = Said::Granted {
            grant: 2,
            segment: 0,
            next: 0,
            source: Source {
                incarnation: 9,
                resets: 1,
            },
        };
        assert_eq!(grants.take(&reset, SELECTION, Instant::now()), [again]);

        // Without anything to wait for it is one step. The database lost events: same division.
        let lost = Assignment {
            resets: 1,
            ..assignment(&[claim(0, -1, 6)])
        };
        let said = grants.take(&lost, SELECTION, Instant::now());
        assert!(
            matches!(said[..], [Said::Ended { grant: 2, reason }, Said::Granted { grant: 3, .. }] if reason == restarted),
            "{said:?}"
        );

        // Divided anew, a segment that is another's now did not just move.
        let divided = Assignment {
            segments: 1,
            ..lost.clone()
        };
        let divided = Assignment {
            held: Vec::new(),
            ..divided
        };
        let said = grants.take(&divided, SELECTION, Instant::now());
        assert!(matches!(said[..], [Said::Ended { grant: 3, reason }] if reason == restarted));
    }

    #[test]
    fn a_consumer_of_other_criteria_finishes_and_gets_nothing_more() {
        let changed = Assignment {
            selection: Some(b"placed or shipped".to_vec()),
            ..assignment(&[claim(0, -1, 5), claim(1, -1, 1)])
        };
        let mut grants = at_work();
        let said = grants.take(&changed, SELECTION, Instant::now());
        assert!(
            matches!(
                said[..],
                [Said::Revoking {
                    reason: Reason::Changed,
                    ..
                }]
            ),
            "{said:?}"
        );
        assert!(!grants.is_over());
        // Changed back, it is over all the same.
        assert_eq!(
            grants.take(&assignment(&[claim(1, -1, 2)]), SELECTION, Instant::now()),
            []
        );
        grants.confirm(1, 2).unwrap();
        assert_eq!(grants.settle(1), Some(Settled::Void));
        grants.release(1).unwrap();
        assert!(grants.end(Instant::now()).is_some());
        assert!(grants.is_over());

        let mut late = Grants::new(1);
        assert_eq!(late.take(&changed, SELECTION, Instant::now()), []);
        assert!(late.is_over());
    }

    #[test]
    fn a_node_that_stops_waits_for_those_at_work_and_no_longer_than_they_were_told() {
        let now = Instant::now();
        let until = now + Duration::from_secs(1);
        let mut grants = at_work();
        grants.take(&assignment(&[claim(0, -1, 4), claim(1, -1, 0)]), SELECTION, now);
        let reason = Reason::Moved;
        let told = [
            Said::Revoking {
                grant: 1,
                reason,
                until,
            },
            Said::Ended { grant: 2, reason },
        ];
        assert_eq!(grants.leave(now, until), told);
        assert!(!grants.wants_any() && !grants.has_left());
        assert_eq!(grants.deadline(), Some(until));
        // The database is asked on, or nobody would notice that it lost the events at work. It
        // knows nothing of the stop, and gives the segment that is free again.
        assert_eq!(grants.read().len(), 1);
        let held = assignment(&[claim(0, -1, 4), claim(1, -1, 0)]);
        assert_eq!(grants.take(&held, SELECTION, now), []);
        grants.confirm(1, 3).unwrap();
        assert_eq!(grants.settle(1), Some(storing(3)), "it counts");
        let ended = Said::Ended { grant: 1, reason };
        assert_eq!(grants.end(now), Some((None, ended)), "nothing waits for it");
        assert!(grants.has_left());

        // The others wait no longer than that, however long the node does.
        let mut grants = at_work();
        grants.leave(now, now + CLOSE_TIMEOUT * 2);
        assert_eq!(grants.deadline(), Some(now + CLOSE_TIMEOUT));

        // One that is to go already hears it again if it has less time, and never gets more.
        let half = Duration::from_millis(500);
        for (told, expected) in [(now, until), (now + half - CLOSE_TIMEOUT, now + half)] {
            let mut grants = at_work();
            grants.take(&assignment(&[]), SELECTION, told);
            let again = Said::Revoking {
                grant: 1,
                reason,
                until,
            };
            let again = if expected == until { vec![again] } else { Vec::new() };
            assert_eq!(grants.leave(now, until), again);
            assert_eq!(grants.deadline(), Some(expected));
            let ended = Said::Ended { grant: 1, reason };
            assert_eq!(grants.end(expected), Some((Some(0), ended)), "the database waits");
        }
    }

    #[test]
    fn a_segment_that_goes_does_not_wait_for_events_the_consumer_was_not_sent() {
        // Events 1 and 2 are still here, and 0 is at the consumer.
        let mut grants = at_work();
        grants.take(&assignment(&[]), SELECTION, Instant::now());
        grants.withdraw(1, 1);
        assert!(!grants.is_any_done());
        assert_eq!(grants.confirm(1, 2), Err(Misuse::Beyond { next: 2, sent: 1 }));
        grants.confirm(1, 1).unwrap();
        assert_eq!(
            grants.settle(1),
            Some(storing(1)),
            "and not what was looked at after it"
        );
        assert!(grants.is_any_done());

        let mut grants = at_work();
        grants.take(&assignment(&[]), SELECTION, Instant::now());
        grants.withdraw(1, 0);
        assert!(grants.is_any_done());
        grants.withdraw(2, 0);
    }

    #[test]
    fn segments_take_turns() {
        let mut grants = Grants::new(10);
        let held = [claim(0, 9, 0), claim(1, 199, 0)];
        grants.take(&assignment(&held), SELECTION, Instant::now());
        let mut turns = Vec::new();
        for _ in 0..4 {
            let (from, _) = grants.next_turn().unwrap();
            turns.push(from);
            grants.deliver(&Order::Tag(vec![1]), from, from + 5, 10_000, Vec::new());
        }
        assert_eq!(turns, [10, 200, 15, 205]);
    }
}
