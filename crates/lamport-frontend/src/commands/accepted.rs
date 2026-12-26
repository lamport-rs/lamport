//! Durable commands: those of a context that accepts commands before they are handled.
//!
//! Such a command is stored first, and then given to handlers until it ends: a handler
//! answers it, with a result or an error, or its deadline passes. It waits while it has no
//! handler, and is given to one again when the one that had it is lost. So it may be handled
//! more than once; what its handler appends is stored once, as for every command.
//!
//! One node has an accepted command at a time. The node it was sent to has it until it
//! ends, and gives it to handlers of any node. What a node that is gone had, or gave back,
//! is claimed by a node with a handler for it, which gives it to its own handlers only:
//! nobody's call stands behind it any more that another node could look at.
//!
//! A node has a command under a hold, a number the database gives out anew each time the
//! command is taken. The node names it when it ends the command without a record or gives
//! it back, and asks whether it still stands before it gives the command to a handler. So a
//! node that was taken for gone, and whose command another node took, does no harm when it
//! goes on. Only an answer is recorded whoever brings it.

use std::collections::BTreeSet;
use std::collections::hash_map::Entry;
use std::ops::ControlFlow;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use lamport_gateway::{Given, Outcome};
use lamport_persistence::{Accepted, AcceptedCommand, AcceptedState, Error, HeldCommand};
use prost::Message as _;
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::time::{Instant, MissedTickBehavior};
use tracing::Instrument as _;

use super::{Commands, Key, Memory, Reach, Remembered, failed};
use crate::proto::compat::COMMAND_DISPATCH_ERROR_CODE;
use crate::proto::grpc::command::{Command, CommandResponse};

/// How long a command waits after it lost its first handler before it is given to another.
/// Each further loss doubles it.
const FIRST_PAUSE: Duration = Duration::from_secs(1);

/// The longest it waits.
const LONGEST_PAUSE: Duration = Duration::from_mins(1);

/// How long a node waits the first time before it looks again at a command that another
/// node has, or makes a write again that the database did not take. Each further time
/// doubles it.
const FIRST_LOOK: Duration = Duration::from_millis(100);

/// The longest it waits between two looks, or two tries.
const LONGEST_LOOK: Duration = Duration::from_secs(2);

/// How often a node looks for commands to claim when none of its handlers changed.
const CLAIM_INTERVAL: Duration = Duration::from_secs(5);

/// Most commands a node claims in one statement.
const CLAIM_BATCH: usize = 100;

/// Most commands a node has claimed that have not ended.
pub(super) const MAX_CLAIMED: usize = 1_000;

/// How long after a claim or an accept that failed a node goes on looking for what it took
/// all the same: the database may still be at the statement when the node hears that it
/// failed.
const STRAYS_SOUGHT: Duration = Duration::from_mins(1);

/// How often it looks for them when nothing failed: another process may have left commands under
/// the name of this node, one that was replaced by it and went on for a moment.
const STRAYS_INTERVAL: Duration = Duration::from_secs(30);

/// A node's hold on an accepted command.
#[derive(Debug, Clone, Copy)]
struct Hold {
    /// The number the database knows the hold by.
    number: i64,
    /// From when on the command is given to no other handler.
    deadline: Instant,
}

impl Hold {
    fn new(number: i64, remaining: Duration) -> Self {
        Self {
            number,
            deadline: Instant::now() + remaining,
        }
    }
}

/// What a command waits for before it is looked at again.
enum Wait {
    /// A change to the handlers it may be given to.
    Handler,
    /// Some time, which grows with each wait.
    Pause,
    /// Whichever comes first. After the time its state is read: a handler that was given
    /// the command and counts as lost may still record it.
    Look,
}

impl Wait {
    /// Completes when what the command waits for has come: the time `until`, or a change to
    /// `handlers`. Returns whether it was the time.
    async fn over(&self, until: Instant, handlers: &mut watch::Receiver<()>) -> bool {
        let time = tokio::time::sleep_until(until);
        match self {
            // The bus lives as long as the command waits, so there is always news to come.
            Self::Handler => {
                drop(handlers.changed().await);
                false
            }
            Self::Pause => {
                time.await;
                true
            }
            Self::Look => tokio::select! {
                _ = handlers.changed() => false,
                () = time => true,
            },
        }
    }
}

/// Accepted commands that this node has by their rows, and that nobody sees through.
struct Strays {
    /// When their rows had been read.
    read: Instant,
    /// Each with the hold it is under.
    held: Vec<(Key, i64)>,
}

/// Returns whether a node looks for more commands to claim at once, after it asked for at
/// most `most`, was given `claimed`, and has `taken` of those seen through.
///
/// A full batch says that there may be more. One that was not all taken does not: what the
/// node gave straight back would be claimed again at once, and given back again.
const fn more_to_claim(most: usize, claimed: usize, taken: usize) -> bool {
    claimed == most && taken == claimed
}

impl Memory {
    /// Makes a write that an accepted command depends on, again until the database takes it
    /// or the node stops. Left unmade, the command would be nobody's while its row says it
    /// is this node's, or it would be handled again though it is done.
    pub(super) async fn written<F>(&self, context: &str, write: impl Fn() -> F)
    where
        F: Future<Output = lamport_persistence::Result<()>>,
    {
        let mut pause = FIRST_LOOK;
        loop {
            let Err(error) = write().await else {
                return;
            };
            tracing::warn!(name: "commands.accepted.unwritten", context, error = %error, "cannot write what became of an accepted command, and tries again");
            tokio::select! {
                () = self.stopped() => return,
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(LONGEST_LOOK);
        }
    }

    /// Has this node look for commands that it has and does not see through for a while: the
    /// database failed to say whether it gave it one.
    fn suspect_strays(&self) {
        self.seek_strays(Instant::now() + STRAYS_SOUGHT);
    }

    /// Has this node look for such commands each time it claims, until `until`, and once at least.
    fn seek_strays(&self, until: Instant) {
        let mut sought = self.strays.lock().unwrap_or_else(PoisonError::into_inner);
        *sought = (*sought).max(Some(until));
    }

    /// Reads something until the database says what it is, and returns it. Returns nothing
    /// if the node stops before that.
    async fn until_known<T, F>(&self, read: impl Fn() -> F) -> Option<T>
    where
        F: Future<Output = Option<T>>,
    {
        let mut pause = FIRST_LOOK;
        loop {
            if let Some(known) = read().await {
                return Some(known);
            }
            tokio::select! {
                () = self.stopped() => return None,
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(LONGEST_LOOK);
        }
    }

    /// Records `answer` as what the command `key`, a command named `name`, was answered
    /// with, and ends the command if it was accepted.
    pub(super) async fn finished(&self, key: &Key, name: &str, answer: &[u8]) {
        let (context, id) = key;
        let store = self.events.store();
        self.written(context, || store.finish_command(context, id, name, answer))
            .await;
    }
}

impl Remembered {
    /// Accepts `command` and sees it through, or waits for its end if another node has it.
    /// It is given to handlers until `deadline` after it was accepted.
    pub(super) async fn see_through(&self, command: Command, deadline: Duration) -> CommandResponse {
        let hold = match self.accept(&command, deadline).await {
            ControlFlow::Continue(hold) => hold,
            ControlFlow::Break(answer) => return answer,
        };
        if let Some(answer) = self.deliver(command, hold).await {
            return answer;
        }
        failed(
            self.key.1.clone(),
            COMMAND_DISPATCH_ERROR_CODE,
            "the command is accepted, and this node has it no longer: send it again to wait for its answer".to_owned(),
            &self.handling.node,
        )
    }

    /// Has this node accept the command and returns its hold on it, or returns what to
    /// answer if the command is not to be given to a handler.
    ///
    /// While another node has the command this waits: until that node recorded its answer,
    /// or ended it without one, after which it is accepted here and runs again.
    async fn accept(&self, command: &Command, deadline: Duration) -> ControlFlow<CommandResponse, Hold> {
        let (context, id) = &self.key;
        let memory = &self.memory;
        let body = command.encode_to_vec();
        let mut pause = FIRST_LOOK;
        loop {
            let accepted = async {
                memory.free_earlier().await?;
                let store = memory.events.store();
                store
                    .accept_command(&memory.node, context, id, &command.name, &body, deadline)
                    .await
            };
            match accepted.await {
                Ok(Accepted::Here { hold, remaining }) => return ControlFlow::Continue(Hold::new(hold, remaining)),
                Ok(Accepted::Elsewhere) => {}
                Err(Error::UnknownContext(_)) => {
                    return ControlFlow::Break(self.unknown(id, "its context is gone"));
                }
                // Whether it is stored is not known then, so it is not left at that: stored and
                // not seen through, the command would be this node's and nobody's.
                Err(error) => {
                    // Made late, it takes the hold from the try that follows.
                    memory.suspect_strays();
                    tracing::warn!(name: "commands.unaccepted", context, error = %error, "cannot store a command to be handled, and tries again");
                }
            }
            tokio::select! {
                () = memory.stopped() => {
                    return ControlFlow::Break(self.unknown(id, "this node stops, and does not have it"));
                }
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(LONGEST_LOOK);
        }
    }

    /// Gives `command`, which this node has under `hold`, to handlers until one answers it,
    /// and returns the answer. Once its deadline has passed it is given to no other handler,
    /// and is answered with what is recorded of it, or else with its last failure.
    ///
    /// Returns nothing if this node has the command no longer, or sees it through no longer:
    /// it gave the command back, another node took it, or this node stops. The command stays
    /// accepted then.
    async fn deliver(&self, command: Command, hold: Hold) -> Option<CommandResponse> {
        let (context, id) = &self.key;
        let name = command.name.as_str();
        let mut handlers = self.handling.bus.handler_changes();
        let mut pause = FIRST_PAUSE;
        // Whether a handler was given the command and did not answer: it may still be at it.
        let mut lost = self.visits_over().await?;
        let mut failure = if lost {
            Outcome::HandlerLost { client: String::new() }
        } else {
            Outcome::NoHandler
        };
        // The handlers on other nodes that returned the command. No connection comes back.
        let mut gone = Vec::new();
        // Whether the command's state is to be read although no handler is in reach. At first
        // it is: whoever had the command before may have recorded it. Later it is when the
        // state was not known, when the command waited for a handler that left, or when a lost
        // handler may have recorded it since.
        let mut look = true;
        // When a command that waits for a look is looked at. It stays when handlers change
        // meanwhile, which those of other commands may do all the time.
        let mut look_at = None;
        loop {
            handlers.mark_unchanged();
            let reachable = match self.reach {
                Reach::Everywhere(_) => self.handling.bus.handles(context, name),
                Reach::Here => self.handling.bus.handles_here(context, name),
            };
            // Before it is given to a handler, each time: whoever had the command may have
            // recorded it, and another node may have taken it from this one.
            let known = if reachable || look {
                match self.standing(hold).await {
                    ControlFlow::Break(over) => return over,
                    ControlFlow::Continue(known) => known,
                }
            } else {
                true
            };
            look = !known;
            let wait = if !known {
                Wait::Pause
            } else if !reachable {
                if matches!(self.reach, Reach::Here) {
                    // Its handler may have connected to another node, which is to have it.
                    self.give_back(hold).await;
                    return None;
                }
                if lost {
                    Wait::Look
                } else {
                    failure = Outcome::NoHandler;
                    Wait::Handler
                }
            } else if Instant::now() >= hold.deadline {
                // Its state was just read: nothing is recorded of it.
                self.end(hold).await;
                return Some(self.handling.answer_for(id.clone(), name, failure));
            } else {
                look_at = None;
                let offered = self
                    .handling
                    .offered(&mut gone, context, &self.reach, command.clone(), hold.deadline);
                match offered.await {
                    Given::Over(Outcome::Answered(response)) => return self.answered(name, response, hold).await,
                    // The node of its handler takes the token of its sender no longer, so this
                    // node cannot bring it there. That node claims it, and needs no token.
                    _ if self.reach.refused() => {
                        self.give_back(hold).await;
                        return None;
                    }
                    // Its handler left before it was sent the command. Its state is read again at
                    // once, and then the next is given it.
                    Given::Returned(_) if !self.memory.stops() => {
                        look = true;
                        continue;
                    }
                    Given::Returned(_) => return None,
                    // A handler that was lost before may have done part of its work. That is
                    // what the sender is told then, not that this one never got the command.
                    Given::Over(Outcome::NoHandler) => {
                        if !lost {
                            failure = Outcome::NoHandler;
                        }
                        Wait::Look
                    }
                    Given::Over(outcome) => {
                        if matches!(outcome, Outcome::HandlerLost { .. }) {
                            lost = true;
                            failure = outcome;
                            // It may have stored the command's events: then the command is done.
                            match self.standing(hold).await {
                                ControlFlow::Break(over) => return over,
                                ControlFlow::Continue(known) => look = !known,
                            }
                        } else if !lost {
                            failure = outcome;
                        }
                        Wait::Pause
                    }
                }
            };
            let paused = Instant::now() + pause;
            let until = match wait {
                Wait::Look => *look_at.get_or_insert(paused),
                Wait::Handler | Wait::Pause => paused,
            };
            tokio::select! {
                biased;
                // It stays accepted: a node that stops gives back what it has.
                () = self.memory.stopped() => return None,
                () = tokio::time::sleep_until(hold.deadline) => return self.expired(hold, name, failure).await,
                passed = wait.over(until, &mut handlers) => if passed {
                    look = true;
                    look_at = None;
                    pause = (pause * 2).min(LONGEST_PAUSE);
                }
            }
        }
    }

    /// Waits until no handler connected here is at the command for the node that had it
    /// before, however long that takes: what it answers with success is recorded. Returns
    /// whether one was, or nothing if this node stops.
    async fn visits_over(&self) -> Option<bool> {
        let mut visited = false;
        while self.memory.visited(&self.key) {
            visited = true;
            tokio::select! {
                () = self.memory.stopped() => return None,
                () = tokio::time::sleep(FIRST_LOOK) => {}
            }
        }
        Some(visited)
    }

    /// Ends the command, which this node has under `hold` and whose deadline has passed, and
    /// returns its answer: what is recorded of it, or else `failure`. Returns nothing if this
    /// node has it no longer.
    ///
    /// The record is looked for once more, because a handler that counted as lost may have
    /// recorded the command while it waited for another. Until the database says whether
    /// there is one, the command is not given up.
    async fn expired(&self, hold: Hold, name: &str, failure: Outcome<CommandResponse>) -> Option<CommandResponse> {
        let state = self.memory.until_known(|| async {
            match self.standing(hold).await {
                ControlFlow::Break(over) => Some(ControlFlow::Break(over)),
                ControlFlow::Continue(true) => Some(ControlFlow::Continue(())),
                ControlFlow::Continue(false) => None,
            }
        });
        if let ControlFlow::Break(over) = state.await? {
            return over;
        }
        self.end(hold).await;
        Some(self.handling.answer_for(self.key.1.clone(), name, failure))
    }

    /// Reads what became of the command, which this node has under `hold`.
    ///
    /// Breaks with how it is over for this node: with the answer of a command that is
    /// recorded, which is ended then, or with nothing if the hold stands no longer. Continues
    /// otherwise, with whether the database said that the hold stands.
    async fn standing(&self, hold: Hold) -> ControlFlow<Option<CommandResponse>, bool> {
        let (context, id) = &self.key;
        match self
            .memory
            .events
            .store()
            .accepted_command(context, id, hold.number)
            .await
        {
            Ok(AcceptedState::Held) => ControlFlow::Continue(true),
            Ok(AcceptedState::Recorded(record)) => {
                self.end(hold).await;
                ControlFlow::Break(Some(self.recorded(record)))
            }
            Ok(AcceptedState::Gone) => ControlFlow::Break(None),
            // Whether it is done is not known, so it is not given to a handler now.
            Err(error) => {
                tracing::warn!(name: "commands.record.unread", context, error = %error, "cannot tell whether a command was handled before");
                ControlFlow::Continue(false)
            }
        }
    }

    /// Ends the command, whose handler answered it with `response`, and returns its answer.
    ///
    /// An error is dropped if the command's events are stored: the command is done then, and
    /// the error may only say that a handler before this one stored them. Until the database
    /// says whether they are, the command is not ended. If this node stops before that, it
    /// stays accepted, and nothing is returned.
    async fn answered(&self, name: &str, response: CommandResponse, hold: Hold) -> Option<CommandResponse> {
        let (context, id) = &self.key;
        if response.error_code.is_empty() {
            self.memory.finished(&self.key, name, &response.encode_to_vec()).await;
            return Some(response);
        }
        let store = self.memory.events.store();
        let recorded = self.memory.until_known(|| async {
            match store.command(context, id).await {
                Ok(known) => Some(known.record),
                Err(error) => {
                    tracing::warn!(name: "commands.record.unread", context, error = %error, "cannot tell whether the events of a command are stored");
                    None
                }
            }
        });
        let recorded = recorded.await?;
        self.end(hold).await;
        Some(recorded.map_or(response, |record| self.recorded(record)))
    }

    /// Ends the command, which this node has under `hold`, without a record.
    async fn end(&self, hold: Hold) {
        let (context, id) = &self.key;
        let store = self.memory.events.store();
        self.memory
            .written(context, || store.end_command(context, id, hold.number))
            .await;
    }

    /// Gives the command, which this node has under `hold`, back for another node to claim.
    ///
    /// It is under way here no longer from before that: sent here again meanwhile, it is
    /// accepted under a new hold, which giving back this one leaves alone.
    async fn give_back(&self, hold: Hold) {
        let (context, id) = &self.key;
        self.leave();
        let store = self.memory.events.store();
        self.memory
            .written(context, || store.release_command(context, id, hold.number))
            .await;
    }

    /// Sees a claimed command through.
    async fn resume(
        self,
        command: Command,
        hold: Hold,
        done: watch::Sender<Option<CommandResponse>>,
        _slot: OwnedSemaphorePermit,
    ) {
        let answer = self.deliver(command, hold).await;
        // Under way here no longer, now that its end is written.
        drop(self);
        if answer.is_some() {
            let _nobody_waits = done.send(answer);
        }
    }
}

impl Commands {
    /// Claims the accepted commands that no living node has, for the handlers connected to
    /// this one, until `shutdown` completes. Then gives back what this node has.
    pub(crate) async fn claim(&self, shutdown: impl Future<Output = ()>) {
        if !self.remembers() {
            return shutdown.await;
        }
        let mut handlers = self.bus().subscription_changes();
        let mut look = tokio::time::interval(CLAIM_INTERVAL);
        look.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut strays = tokio::time::interval(STRAYS_INTERVAL);
        strays.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // What is given back once it is certain that they are this node's.
        let mut found: Option<Strays> = None;
        // Whether the last claim says that there is more to claim at once.
        let mut more = false;
        tokio::pin!(shutdown);
        loop {
            let read = found.as_ref().map(|strays| strays.read);
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                own = self.own_at(read) => self.give_back(found.take().filter(|_| own)).await,
                () = std::future::ready(()), if more => {}
                _ = strays.tick() => self.memory.seek_strays(Instant::now()),
                _ = look.tick() => {}
                Ok(()) = handlers.changed() => {}
            }
            handlers.mark_unchanged();
            more = match self.claim_some(&mut found).await {
                Ok(more) => more,
                Err(error) => {
                    tracing::warn!(name: "commands.unclaimed", error = %error, "cannot look for commands to claim");
                    false
                }
            };
        }
        let memory = &self.memory;
        memory.stopping.send_replace(true);
        // Without the name, what is accepted under it may be another node's.
        if !memory.events.had_name_at_stop().await {
            return;
        }
        if let Err(error) = memory.events.store().release_commands(&memory.node).await {
            tracing::warn!(name: "commands.unreleased", error = %error, "cannot give back the commands of this node");
        }
    }

    /// Finds the commands this node has by their rows and does not see through, while there
    /// may be some (`Memory::strays`).
    ///
    /// A claim that failed may have been made all the same, when its answer was lost on the
    /// way, and so may an accept, after the one that followed it. Its commands would be this
    /// node's for as long as it lives, with nobody at them.
    ///
    /// The rows are read first, and compared with what is under way after. A command is under
    /// way from before this node accepts it, so one that was read and is not under way now
    /// either ended meanwhile or has nobody at it. Claims are made by the task that runs this,
    /// between two of these.
    ///
    /// Or else another node has the name since, and sees them through. So they are given back
    /// only once it is certain that this node had the name when they were read.
    async fn strays(&self) -> lamport_persistence::Result<Option<Strays>> {
        let memory = &self.memory;
        let sought = || memory.strays.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(until) = *sought() else {
            return Ok(None);
        };
        // They would not be given back.
        if !memory.events.has_name() {
            return Ok(None);
        }
        let last = Instant::now() >= until;
        let store = memory.events.store();
        let held = store.held_commands(&memory.node).await?;
        let read = Instant::now();
        let mut held: Vec<(Key, i64)> = held
            .into_iter()
            .map(|HeldCommand { context, id, hold }| ((context, id), hold))
            .collect();
        {
            let running = memory.running.lock().unwrap_or_else(PoisonError::into_inner);
            held.retain(|(key, _)| !running.contains_key(key));
        };
        // Unless something failed again meanwhile.
        let mut strays = sought();
        if last && *strays == Some(until) {
            *strays = None;
        }
        Ok((!held.is_empty()).then_some(Strays { read, held }))
    }

    /// Returns whether this node had its name at `read`, once that is certain. Never completes
    /// without an instant to tell it of.
    async fn own_at(&self, read: Option<Instant>) -> bool {
        match read {
            Some(read) => self.memory.events.had_name_at(read).await,
            None => std::future::pending().await,
        }
    }

    /// Gives `strays` back, each under the hold that was read: one that was accepted anew since
    /// stays with who accepted it.
    async fn give_back(&self, strays: Option<Strays>) {
        let store = self.memory.events.store();
        for ((context, id), hold) in strays.into_iter().flat_map(|strays| strays.held) {
            if let Err(error) = store.release_command(&context, &id, hold).await {
                tracing::warn!(name: "commands.stray", context, error = %error, "cannot give back a command nobody sees through, and looks for it again");
                return self.memory.suspect_strays();
            }
        }
    }

    /// Claims some commands and has them seen through. Returns whether there may be more.
    ///
    /// Before that it looks for strays, unless there are some `found` to be given back.
    async fn claim_some(&self, found: &mut Option<Strays>) -> lamport_persistence::Result<bool> {
        // Also without a handler here: other nodes may have one for what this one had.
        self.memory.free_earlier().await?;
        if found.is_none() {
            *found = self.strays().await?;
        }
        let most = self.claimed.available_permits().min(CLAIM_BATCH);
        let handlers: BTreeSet<Key> = self
            .bus()
            .subscriptions()
            .into_iter()
            .map(|subscription| (subscription.context, subscription.name))
            .collect();
        if most == 0 || handlers.is_empty() {
            return Ok(false);
        }
        let handlers: Vec<Key> = handlers.into_iter().collect();
        let limit = i64::try_from(most).unwrap_or(i64::MAX);
        let store = self.memory.events.store();
        let claimed = match store.claim_commands(&self.memory.node, &handlers, limit).await {
            Ok(claimed) => claimed,
            Err(error) => {
                self.memory.suspect_strays();
                return Err(error);
            }
        };
        let (found, mut taken) = (claimed.len(), 0);
        for command in claimed {
            // Only this function takes slots, and it claimed no more than there are.
            if let Ok(slot) = Arc::clone(&self.claimed).try_acquire_owned()
                && self.take_over(command, slot).await
            {
                taken += 1;
            }
        }
        Ok(more_to_claim(most, found, taken))
    }

    /// Has the command `claimed` seen through by a task of its own. Returns whether it has:
    /// a command that cannot be read is given up, and one that is under way here already is
    /// given back.
    async fn take_over(&self, claimed: AcceptedCommand, slot: OwnedSemaphorePermit) -> bool {
        let AcceptedCommand {
            context,
            id,
            body,
            hold,
            remaining,
            ..
        } = claimed;
        let memory = &self.memory;
        let store = memory.events.store();
        let command = match Command::decode(body.as_slice()) {
            Ok(command) => command,
            Err(error) => {
                tracing::error!(name: "commands.accepted.unreadable", context, error = %error, "an accepted command cannot be read, and is given up");
                memory
                    .written(&context, || store.end_command(&context, &id, hold))
                    .await;
                return false;
            }
        };
        let key: Key = (context, id);
        let (done, answer) = watch::channel(None);
        let under_way = match memory
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key.clone())
        {
            Entry::Occupied(_) => true,
            Entry::Vacant(free) => {
                free.insert(answer);
                false
            }
        };
        if under_way {
            // It was sent to this node meanwhile, and whoever sees it through here accepts it
            // under a hold of its own. This one is given back, which changes nothing if that
            // has happened already.
            let (context, id) = &key;
            memory
                .written(context, || store.release_command(context, id, hold))
                .await;
            return false;
        }
        let remembered = Remembered::new(&self.handling, memory, Reach::Here, key);
        // The task ends with the command, or when the node stops.
        tokio::spawn(
            remembered
                .resume(command, Hold::new(hold, remaining), done, slot)
                .in_current_span(),
        );
        true
    }
}

#[cfg(test)]
mod tests {
    use super::more_to_claim;

    #[test]
    fn a_node_claims_more_at_once_only_after_a_full_batch_that_it_took_whole() {
        assert!(more_to_claim(100, 100, 100));
        assert!(!more_to_claim(100, 99, 99), "there were no more");
        assert!(!more_to_claim(100, 0, 0));
        // What it gave straight back is free again, and would come with the next batch.
        assert!(!more_to_claim(100, 100, 99));
        assert!(!more_to_claim(100, 100, 0));
    }
}
