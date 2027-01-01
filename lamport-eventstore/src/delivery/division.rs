//! Which consumer of a subscription has which segment: decided without I/O.
//!
//! Only one server uses a database, so the assignment is in memory. A [`Claim`] is one assignment of a segment. It
//! stays until its consumer gives it back, also after it was revoked.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use lamport_persistence::{Generation, Progress};
use tokio::time::Instant;

use super::{Consumer, Reason, Source};

/// How long a revoked segment waits for its consumer.
pub(super) const REVOCATION: Duration = Duration::from_secs(30);

/// One assignment of a segment to a consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Claim {
    /// Identifies the claim among all of the subscription.
    pub(super) number: i64,
    pub(super) segment: i32,
    /// Number of segments that the events are divided into.
    pub(super) segments: i32,
    /// The position from which the events are delivered.
    pub(super) position: i64,
    pub(super) context_id: i64,
    /// What confirmations have to be for.
    pub(super) generation: Generation,
    pub(super) source: Source,
    pub(super) revoked: Option<Revoked>,
}

/// Why a claim has to be given back, and by when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Revoked {
    pub(super) reason: Reason,
    pub(super) until: Instant,
}

/// Why a subscription has nothing more for a consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Over {
    /// It has another selection. The consumer can finish what it has.
    Changed,
    /// It was deleted, also if there is a new one with its name.
    Deleted,
    /// Its context was deleted.
    ContextMissing,
}

/// A connected consumer.
#[derive(Debug)]
struct Member {
    consumer: Arc<Consumer>,
    /// Identifiers of the context and the subscription, once the consumer took part in a division.
    subscription: Option<(i64, i64)>,
    over: Option<Over>,
    /// Whether the consumer gets no more segments, because the server stops.
    leaving: bool,
}

#[derive(Debug)]
struct Held {
    member: u64,
    claim: Claim,
    /// The position after the last one that was read for it.
    read: i64,
}

/// The consumers of a subscription, and what they have of it.
#[derive(Debug, Default)]
pub(super) struct Division {
    /// In the order in which they connected.
    members: BTreeMap<u64, Member>,
    claims: BTreeMap<i64, Held>,
    last_member: u64,
    last_claim: i64,
}

/// What the consumers had before the subscription was read from the database.
///
/// A position in the database contains every confirmation for the claims that had ended by then, and a head is above
/// everything that was read by then. Neither holds for what happens while the database is being read.
#[derive(Debug)]
pub(super) struct Noted {
    claims: BTreeMap<i64, NotedClaim>,
    /// Number of the last consumer. What is read says nothing about one that connects later, which can have opened a
    /// newer version.
    last_member: u64,
}

#[derive(Debug)]
struct NotedClaim {
    segment: i32,
    segments: i32,
    read: i64,
}

impl Division {
    /// Adds a consumer, and returns its number.
    pub(super) fn join(&mut self, consumer: Arc<Consumer>) -> u64 {
        self.last_member += 1;
        let member = Member {
            consumer,
            subscription: None,
            over: None,
            leaving: false,
        };
        self.members.insert(self.last_member, member);
        self.last_member
    }

    /// Removes a consumer with its claims. Nothing that it confirmed may still be under way to the database.
    pub(super) fn leave(&mut self, member: u64) {
        self.members.remove(&member);
        self.claims.retain(|_, held| held.member != member);
    }

    /// Gives a consumer no more segments.
    pub(super) fn is_leaving(&mut self, member: u64) {
        if let Some(member) = self.members.get_mut(&member) {
            member.leaving = true;
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Returns the claims of a consumer, and whether the subscription is over for it.
    pub(super) fn of(&self, member: u64) -> (Vec<Claim>, Option<Over>) {
        let claims = self.claims.values().filter(|held| held.member == member);
        let over = self.members.get(&member).and_then(|member| member.over);
        (claims.map(|held| held.claim).collect(), over)
    }

    /// Ends a claim. Nothing that was confirmed for it may still be under way to the database.
    pub(super) fn release(&mut self, claim: i64) {
        self.claims.remove(&claim);
    }

    /// Takes note of how far was read for a claim.
    pub(super) fn read(&mut self, claim: i64, next: i64) {
        if let Some(held) = self.claims.get_mut(&claim) {
            held.read = next;
        }
    }

    /// Returns the name of the consumer of each segment that has one, in a subscription with `segments`.
    pub(super) fn holders(&self, segments: i32) -> Vec<(i32, String)> {
        let claims = self.claims.values().filter(|held| held.claim.segments == segments);
        let holders = claims.filter_map(|held| {
            let member = self.members.get(&held.member)?;
            Some((held.claim.segment, member.consumer.name.clone()))
        });
        holders.collect()
    }

    /// Returns what the consumers have, for [`Self::divide`]. Call it before the subscription is read.
    pub(super) fn note(&self) -> Noted {
        let claims = self.claims.iter().map(|(number, held)| {
            let noted = NotedClaim {
                segment: held.claim.segment,
                segments: held.claim.segments,
                read: held.read,
            };
            (*number, noted)
        });
        Noted {
            claims: claims.collect(),
            last_member: self.last_member,
        }
    }

    /// Ends the subscription for the consumers that were connected when `noted` was taken.
    pub(super) fn end(&mut self, noted: &Noted, over: Over) {
        for (_, member) in self.members.range_mut(..=noted.last_member) {
            member.over = Some(over);
        }
    }

    /// Revokes what the consumers can't keep, and gives out the free segments. `progress` is the subscription as it
    /// was read after `noted`.
    pub(super) fn divide(&mut self, noted: &Noted, progress: &Progress, now: Instant) {
        for (_, member) in self.members.range_mut(..=noted.last_member) {
            member.look_at(progress);
        }
        self.revoke_outdated(noted, progress, now);
        let shares = self.shares(noted, progress);
        self.revoke_surplus(&shares, now);
        self.give_out(noted, progress, &shares);
    }

    fn revoke_outdated(&mut self, noted: &Noted, progress: &Progress, now: Instant) {
        for (number, held) in &mut self.claims {
            let claim = &mut held.claim;
            let changed = self
                .members
                .get(&held.member)
                .is_some_and(|member| member.over == Some(Over::Changed));
            // The database lost its last commits. Other events can get the positions below `read`. What is stored is
            // never beyond the head, so the next claim isn't lost again.
            let lost = noted.claims.get(number).is_some_and(|noted| noted.read > progress.head);
            let reason = if changed {
                Reason::Changed
            } else if lost || claim.generation != progress.generation {
                Reason::Restarted
            } else if progress.paused {
                Reason::Paused
            } else {
                continue;
            };
            match &mut claim.revoked {
                // The time doesn't start again. Only what is confirmed stops to count.
                Some(revoked) if reason != Reason::Paused => revoked.reason = reason,
                Some(_) => {}
                None => claim.revoked = Some(Revoked::at(now, reason)),
            }
        }
    }

    /// Returns how many segments each consumer gets: the same number, and one more for the first ones if there is a
    /// remainder.
    fn shares(&self, noted: &Noted, progress: &Progress) -> BTreeMap<u64, usize> {
        let members = self.members.range(..=noted.last_member).filter(|(_, member)| {
            // While a subscription is paused, nobody gets one.
            member.over.is_none() && !member.leaving && !progress.paused
        });
        let members: Vec<u64> = members.map(|(number, _)| *number).collect();
        let (segments, count) = (progress.positions.len(), members.len().max(1));
        let shares = members.into_iter().enumerate();
        shares
            .map(|(index, member)| (member, segments / count + usize::from(index < segments % count)))
            .collect()
    }

    fn revoke_surplus(&mut self, shares: &BTreeMap<u64, usize>, now: Instant) {
        for (member, share) in shares {
            let claims = self.claims.values_mut().filter(|held| held.member == *member);
            let kept = claims.filter(|held| held.claim.revoked.is_none());
            for held in kept.skip(*share) {
                held.claim.revoked = Some(Revoked::at(now, Reason::Moved));
            }
        }
    }

    fn give_out(&mut self, noted: &Noted, progress: &Progress, shares: &BTreeMap<u64, usize>) {
        let segments = i32::try_from(progress.positions.len()).unwrap_or(i32::MAX);
        // Each segment of another number has events of several new ones.
        if noted.claims.values().any(|noted| noted.segments != segments) {
            return;
        }
        let mut wanting = shares.iter().flat_map(|(member, share)| {
            let has = self
                .claims
                .values()
                .filter(|held| held.member == *member && held.claim.revoked.is_none())
                .count();
            std::iter::repeat_n(*member, share.saturating_sub(has))
        });
        let held: BTreeSet<i32> = noted.claims.values().map(|noted| noted.segment).collect();
        let free = (0..segments).zip(&progress.positions);
        let free = free.filter(|(segment, _)| !held.contains(segment));
        let given: Vec<_> = free
            .map_while(|(segment, position)| Some((wanting.next()?, segment, *position)))
            .collect();
        for (member, segment, position) in given {
            self.last_claim += 1;
            let claim = Claim {
                number: self.last_claim,
                segment,
                segments,
                position,
                context_id: progress.context_id,
                generation: progress.generation,
                source: Source {
                    subscription: progress.generation.id,
                    resets: progress.resets,
                },
                revoked: None,
            };
            let held = Held {
                member,
                claim,
                read: position,
            };
            self.claims.insert(self.last_claim, held);
        }
    }
}

impl Member {
    fn look_at(&mut self, progress: &Progress) {
        let now = (progress.context_id, progress.generation.id);
        let (context, subscription) = *self.subscription.get_or_insert(now);
        if context != now.0 {
            self.over = Some(Over::ContextMissing);
        } else if subscription != now.1 {
            self.over = Some(Over::Deleted);
        } else if progress.selection != self.consumer.selection {
            self.over = Some(Over::Changed);
        }
    }
}

impl Revoked {
    fn at(now: Instant, reason: Reason) -> Self {
        Self {
            reason,
            until: now + REVOCATION,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use lamport_persistence::{Generation, Progress};
    use tokio::time::Instant;

    use super::{Division, Over, REVOCATION};
    use crate::delivery::{Consumer, Reason};
    use crate::record::{Everything, selection};

    fn consumer(name: &str, selection: &[u8]) -> Arc<Consumer> {
        Arc::new(Consumer {
            context: "orders".to_owned(),
            subscription: "mails".to_owned(),
            name: name.to_owned(),
            selection: selection.to_vec(),
            criteria: Vec::new(),
            order: selection::Order::Everything(Everything {}),
            window: 10,
            tags: false,
        })
    }

    /// A subscription with `segments`, each at the position 10 more than its number.
    fn progress(segments: i64) -> Progress {
        Progress {
            context_id: 1,
            head: 100,
            generation: Generation { id: 7, epoch: 0 },
            resets: 0,
            selection: b"placed".to_vec(),
            paused: false,
            positions: (10..10 + segments).collect(),
        }
    }

    fn joined(count: usize) -> Division {
        let mut division = Division::default();
        for _ in 0..count {
            division.join(consumer("mailer", b"placed"));
        }
        division
    }

    fn divide(division: &mut Division, progress: &Progress) {
        let noted = division.note();
        division.divide(&noted, progress, Instant::now());
    }

    /// The segments that a consumer keeps.
    fn kept(division: &Division, member: u64) -> Vec<i32> {
        let (claims, _) = division.of(member);
        let kept = claims.iter().filter(|claim| claim.revoked.is_none());
        kept.map(|claim| claim.segment).collect()
    }

    /// The segments that a consumer has to give back, and why.
    fn revoked(division: &Division, member: u64) -> Vec<(i32, Reason)> {
        let (claims, _) = division.of(member);
        let revoked = claims.iter();
        revoked
            .filter_map(|claim| Some((claim.segment, claim.revoked?.reason)))
            .collect()
    }

    /// Gives back everything that was revoked.
    fn finish(division: &mut Division) {
        let members: Vec<u64> = division.members.keys().copied().collect();
        for member in members {
            for claim in division.of(member).0 {
                if claim.revoked.is_some() {
                    division.release(claim.number);
                }
            }
        }
    }

    #[test]
    fn consumers_get_the_same_number_of_segments_and_the_first_ones_the_remainder() {
        for (segments, expected) in [
            (1, vec![vec![0], vec![], vec![]]),
            (5, vec![vec![0, 1], vec![2, 3], vec![4]]),
            (6, vec![vec![0, 1], vec![2, 3], vec![4, 5]]),
        ] {
            let mut division = joined(3);
            divide(&mut division, &progress(segments));
            let got: Vec<_> = (1..=3).map(|member| kept(&division, member)).collect();
            assert_eq!(got, expected);
        }
    }

    #[test]
    fn a_claim_starts_at_the_position_of_its_segment() {
        let mut division = joined(1);
        divide(&mut division, &progress(2));
        let (claims, over) = division.of(1);
        let positions: Vec<_> = claims.iter().map(|claim| (claim.segment, claim.position)).collect();
        assert_eq!((positions, over), (vec![(0, 10), (1, 11)], None));
        assert_eq!(claims[0].generation, progress(2).generation);
        assert_eq!(
            division.holders(2),
            [(0, "mailer".to_owned()), (1, "mailer".to_owned())]
        );
        assert_eq!(division.holders(3), []);
    }

    #[test]
    fn only_the_segments_above_a_share_move_and_only_once_they_are_given_back() {
        let mut division = joined(1);
        divide(&mut division, &progress(5));
        let second = division.join(consumer("second", b"placed"));
        divide(&mut division, &progress(5));
        assert_eq!(kept(&division, 1), [0, 1, 2]);
        assert_eq!(revoked(&division, 1), [(3, Reason::Moved), (4, Reason::Moved)]);
        assert_eq!(kept(&division, second), [0; 0]);

        let (before, _) = division.of(1);
        divide(&mut division, &progress(5));
        assert_eq!(division.of(1).0, before, "another run changes nothing");

        finish(&mut division);
        divide(&mut division, &progress(5));
        assert_eq!(
            (kept(&division, 1), kept(&division, second)),
            (vec![0, 1, 2], vec![3, 4])
        );

        division.leave(1);
        divide(&mut division, &progress(5));
        assert_eq!(kept(&division, second), [3, 4, 0, 1, 2]);
    }

    /// The position that was read can be from before the last confirmation.
    #[test]
    fn a_segment_that_is_given_back_while_the_database_is_read_is_not_free_yet() {
        let mut division = joined(2);
        divide(&mut division, &progress(2));
        let noted = division.note();
        division.leave(1);
        division.divide(&noted, &progress(2), Instant::now());
        assert_eq!(kept(&division, 2), [1]);
        divide(&mut division, &progress(2));
        assert_eq!(kept(&division, 2), [1, 0]);
    }

    #[test]
    fn a_reset_gives_each_segment_out_again_once_it_is_given_back() {
        let mut division = joined(1);
        divide(&mut division, &progress(2));
        let reset = Progress {
            generation: Generation { id: 7, epoch: 1 },
            resets: 1,
            positions: vec![3, 3],
            ..progress(2)
        };
        divide(&mut division, &reset);
        assert_eq!(revoked(&division, 1), [(0, Reason::Restarted), (1, Reason::Restarted)]);
        division.release(1);
        divide(&mut division, &reset);
        assert_eq!(
            (kept(&division, 1), revoked(&division, 1)),
            (vec![0], vec![(1, Reason::Restarted)])
        );
        let (claims, _) = division.of(1);
        let claim = claims.iter().find(|claim| claim.segment == 0).unwrap();
        assert_eq!((claim.position, claim.source.resets), (3, 1));
    }

    #[test]
    fn with_another_number_of_segments_none_is_free_until_all_old_ones_are_given_back() {
        let mut division = joined(1);
        divide(&mut division, &progress(2));
        let wider = Progress {
            generation: Generation { id: 7, epoch: 1 },
            ..progress(3)
        };
        divide(&mut division, &wider);
        division.release(1);
        divide(&mut division, &wider);
        assert_eq!(kept(&division, 1), [0; 0], "the segment 1 of 2 is still there");
        division.release(2);
        divide(&mut division, &wider);
        assert_eq!(kept(&division, 1), [0, 1, 2]);
    }

    #[test]
    fn a_paused_subscription_gives_nothing_out_and_a_later_reset_keeps_the_time() {
        let mut division = joined(1);
        divide(&mut division, &progress(1));
        let start = Instant::now();
        let paused = Progress {
            paused: true,
            ..progress(1)
        };
        let noted = division.note();
        division.divide(&noted, &paused, start);
        assert_eq!(revoked(&division, 1), [(0, Reason::Paused)]);

        let reset = Progress {
            generation: Generation { id: 7, epoch: 1 },
            ..paused
        };
        division.divide(&noted, &reset, start + Duration::from_secs(20));
        let revoked = division.of(1).0[0].revoked.unwrap();
        assert_eq!((revoked.reason, revoked.until), (Reason::Restarted, start + REVOCATION));

        finish(&mut division);
        divide(&mut division, &reset);
        assert_eq!(division.of(1).0, []);
        divide(&mut division, &Progress { paused: false, ..reset });
        assert_eq!(kept(&division, 1), [0]);
    }

    #[test]
    fn consumers_of_other_criteria_finish_and_those_of_the_new_ones_take_over() {
        let mut division = joined(1);
        divide(&mut division, &progress(2));
        let new = division.join(consumer("new", b"shipped"));
        let changed = Progress {
            generation: Generation { id: 7, epoch: 1 },
            selection: b"shipped".to_vec(),
            ..progress(2)
        };
        divide(&mut division, &changed);
        assert_eq!(division.of(1).1, Some(Over::Changed));
        assert_eq!(revoked(&division, 1), [(0, Reason::Changed), (1, Reason::Changed)]);
        finish(&mut division);
        divide(&mut division, &changed);
        assert_eq!((kept(&division, 1), kept(&division, new)), (vec![], vec![0, 1]));

        // Changed back, it is over all the same.
        divide(
            &mut division,
            &Progress {
                generation: Generation { id: 7, epoch: 2 },
                ..progress(2)
            },
        );
        assert_eq!(division.of(1).1, Some(Over::Changed));
        assert_eq!(division.of(new).1, Some(Over::Changed));
    }

    #[test]
    fn a_new_subscription_or_context_with_the_same_name_is_not_the_old_one() {
        for (context_id, id, expected) in [(1, 8, Over::Deleted), (2, 8, Over::ContextMissing)] {
            let mut division = joined(1);
            divide(&mut division, &progress(1));
            let new = division.join(consumer("new", b"placed"));
            let other = Progress {
                context_id,
                generation: Generation { id, epoch: 0 },
                ..progress(1)
            };
            divide(&mut division, &other);
            assert_eq!((division.of(1).1, division.of(new).1), (Some(expected), None));
            division.leave(1);
            divide(&mut division, &other);
            assert_eq!(kept(&division, new), [0]);
        }
    }

    #[test]
    fn segments_that_were_read_beyond_the_head_start_again() {
        let mut division = joined(1);
        divide(&mut division, &progress(3));
        division.read(1, 90);
        division.read(2, 91);
        let lost = Progress {
            head: 90,
            ..progress(3)
        };
        divide(&mut division, &lost);
        assert_eq!(
            (kept(&division, 1), revoked(&division, 1)),
            (vec![0, 2], vec![(1, Reason::Restarted)])
        );

        // So do those without anything read, if another head was theirs.
        let mut division = joined(1);
        divide(&mut division, &progress(3));
        let lost = Progress {
            head: 11,
            positions: vec![10, 11, 11],
            ..progress(3)
        };
        divide(&mut division, &lost);
        assert_eq!(
            (kept(&division, 1), revoked(&division, 1)),
            (vec![0, 1], vec![(2, Reason::Restarted)])
        );

        // What is confirmed doesn't count either if it was to be given back already.
        let mut division = joined(1);
        divide(&mut division, &progress(1));
        division.read(1, 91);
        let paused = Progress {
            paused: true,
            ..progress(1)
        };
        divide(&mut division, &paused);
        divide(&mut division, &Progress { head: 90, ..paused });
        assert_eq!(revoked(&division, 1), [(0, Reason::Restarted)]);

        // Appends while the database is read are no loss.
        let mut division = joined(1);
        divide(&mut division, &progress(1));
        let noted = division.note();
        division.read(1, 120);
        division.divide(&noted, &progress(1), Instant::now());
        assert_eq!(kept(&division, 1), [0]);
    }

    #[test]
    fn a_consumer_that_leaves_gets_nothing_more() {
        let mut division = joined(2);
        divide(&mut division, &progress(2));
        division.is_leaving(1);
        division.release(1);
        divide(&mut division, &progress(2));
        assert_eq!((kept(&division, 1), kept(&division, 2)), (vec![], vec![1, 0]));
    }

    /// It can have opened what the subscription became after it was read.
    #[test]
    fn a_consumer_that_connects_while_the_database_is_read_waits_for_the_next_time() {
        let mut division = joined(1);
        let noted = division.note();
        let new = division.join(consumer("new", b"shipped"));
        division.divide(&noted, &progress(2), Instant::now());
        assert_eq!((kept(&division, 1), kept(&division, new)), (vec![0, 1], vec![]));
        assert_eq!(division.of(new).1, None);
        division.end(&noted, Over::Deleted);
        assert_eq!((division.of(1).1, division.of(new).1), (Some(Over::Deleted), None));
    }
}
