//! Live queries: the results of a query, and then the updates that its handlers send.
//!
//! Every handler of the name is told of a live query before one of them receives the query, and each that
//! subscribes later is told as well. It goes on while handlers come and go, until its sender leaves or a
//! handler completes the updates.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::mem;
use std::sync::Arc;

use super::{Open, Place, QueryDelivery, QueryLimits, Reply, Results, State};
use crate::commands::Error;

/// What the bus keeps for each handler of each live query, in bytes. It counts as queued, like the query.
const HANDLER_BYTES: usize = 100;

/// What an open query has in addition if it is a live one.
pub(super) struct Watching<Q, R, E> {
    /// What handlers are told. Absent once the live query is over for them.
    told: Option<Told<Q>>,
    /// The size of the query, which counts as queued until the live query is over for its sender.
    size: usize,
    stage: Stage,
    /// The updates that the sender has not taken.
    pub(super) updates: Results<R>,
    /// The end of the updates, if a handler completed them before the current results.
    end: Option<E>,
}

/// How far the sender of a live query is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// The current results are not complete.
    Results,
    /// They are complete, and the sender has not read that.
    Current,
    /// The sender reads updates.
    Updates,
}

/// What handlers are told of a live query.
pub(super) struct Told<Q> {
    context: String,
    name: String,
    body: Arc<Q>,
    /// The handlers that can send updates, each with its number for the live query once it received it.
    handlers: HashMap<u64, Option<u64>>,
}

/// What a connected handler has of live queries.
#[derive(Default)]
pub(super) struct Watched {
    /// The live queries that it has to be told of, in the order in which they began.
    starting: BTreeSet<u64>,
    /// The number of the last one that it was told of.
    started: u64,
    /// Those that it was told of and that are not over, by its number for them.
    open: HashMap<u64, u64>,
    /// Those whose end it has to be told, by its number for them.
    ended: VecDeque<u64>,
}

/// The live queries that are not over for their handlers, by context and query name.
pub(super) type Names = HashMap<String, HashMap<String, BTreeSet<u64>>>;

impl<Q, R, E> Watching<Q, R, E> {
    /// Returns what the sender can take after the current results, with its size.
    pub(super) fn next(&mut self) -> Option<(usize, Reply<R, E>)> {
        match self.stage {
            Stage::Results => None,
            Stage::Current => {
                self.stage = Stage::Updates;
                Some((0, Reply::Current))
            }
            Stage::Updates => {
                let (size, update) = self.updates.pop_front()?;
                Some((size, Reply::Update(update)))
            }
        }
    }
}

impl<Q, R, E> State<Q, R, E> {
    /// Makes the open query `number` a live one, and has every handler of `name` told of it.
    pub(super) fn watch(&mut self, number: u64, context: &str, name: String, size: usize, body: Arc<Q>) {
        let Some(open) = self.queries.get_mut(&number) else {
            return;
        };
        let names = self.live.entry(context.to_owned()).or_default();
        names.entry(name.clone()).or_default().insert(number);
        let subscribers = self.subscribers.get(context).and_then(|names| names.get(&name));
        let connections = subscribers.map_or_else(Vec::new, |subscribers| subscribers.connections.clone());
        open.live = Some(Box::new(Watching {
            told: Some(Told {
                context: context.to_owned(),
                name,
                body,
                handlers: HashMap::new(),
            }),
            size,
            stage: Stage::Results,
            updates: Results::new(),
            end: None,
        }));
        for connection in connections {
            self.hold(connection, number);
        }
    }

    /// Has the handler `connection` told of the live query `query`, unless it was already.
    fn hold(&mut self, connection: u64, query: u64) {
        let (Some(handler), Some(told)) = (self.handlers.get_mut(&connection), told(&mut self.queries, query)) else {
            return;
        };
        if let Entry::Vacant(entry) = told.handlers.entry(connection) {
            entry.insert(None);
            // A handler is never refused for it, and the next live query is.
            self.queued_bytes.add(HANDLER_BYTES, true);
            handler.watched.starting.insert(query);
            handler.ready.notify_one();
        }
    }

    /// Has the handler `connection` told of the live queries of `name` that it was not told of.
    pub(super) fn catch_up(&mut self, connection: u64, context: &str, name: &str) {
        // The stream of the handler ends, and the live queries end with the node.
        if self.stopped {
            return;
        }
        let live = self.live.get(context).and_then(|names| names.get(name));
        for query in live.cloned().unwrap_or_default() {
            self.hold(connection, query);
        }
    }

    /// Returns what the handler `connection` has to be told about live queries, if there is anything.
    pub(super) fn tell(&mut self, connection: u64) -> Option<QueryDelivery<Arc<Q>>> {
        let watched = &mut self.handlers.get_mut(&connection)?.watched;
        if let Some(number) = watched.ended.pop_front() {
            return Some(QueryDelivery::LiveQueryEnded { number });
        }
        let query = watched.starting.pop_first()?;
        let told = told(&mut self.queries, query)?;
        watched.started += 1;
        let number = watched.started;
        watched.open.insert(number, query);
        told.handlers.insert(connection, Some(number));
        let body = Arc::clone(&told.body);
        Some(QueryDelivery::LiveQueryStarted { number, body })
    }

    /// Returns the live query that the handler `connection` has as `number`, unless it is over.
    pub(super) fn watched(&self, connection: u64, number: u64) -> Result<Option<u64>, Error> {
        let Some(handler) = self.handlers.get(&connection) else {
            return Ok(None);
        };
        if number == 0 || number > handler.watched.started {
            return Err(Error::NeverStarted(number));
        }
        Ok(handler.watched.open.get(&number).copied())
    }

    /// Passes an update on to the sender of `query`, unless the query is over.
    pub(super) fn update(&mut self, query: u64, size: usize, update: R, limits: &QueryLimits) -> Vec<Results<R>> {
        self.unless_overrun(query, size, limits, |state| {
            if let Some(open) = state.queries.get_mut(&query)
                && let Some(live) = &mut open.live
            {
                live.updates.push_back((size, update));
                open.changed.notify_one();
            }
        })
    }

    /// Ends the updates of `query` for all handlers. The one that says so has the live query as `number`, and
    /// is not told.
    pub(super) fn complete_updates(
        &mut self,
        query: u64,
        (connection, number): (u64, u64),
        size: usize,
        end: E,
        limits: &QueryLimits,
    ) -> Vec<Results<R>> {
        self.forget(connection, query);
        if let Some(handler) = self.handlers.get_mut(&connection) {
            handler.watched.open.remove(&number);
        }
        self.unless_overrun(query, size, limits, |state| {
            let Some(open) = state.queries.get_mut(&query) else {
                return;
            };
            if matches!(open.place, Place::Watching) {
                state.end(query, Reply::Completed(end));
            } else if let Some(live) = &mut open.live {
                live.end = Some(end);
                state.unwatch(query);
            }
        })
    }

    /// Records that the handler of the live query `query` returned all current results. Returns false if this
    /// is no live query.
    pub(super) fn becomes_current(&mut self, query: u64) -> bool {
        let Some(open) = self.queries.get_mut(&query) else {
            return false;
        };
        let Some(live) = &mut open.live else {
            return false;
        };
        live.stage = Stage::Current;
        let end = live.end.take();
        let next = end.map_or(Place::Watching, |end| Place::Over(Reply::Completed(end)));
        let before = mem::replace(&mut open.place, next);
        let over = matches!(open.place, Place::Over(_));
        open.changed.notify_one();
        self.release(&before, true);
        if over {
            self.end_watching(query);
        }
        true
    }

    /// Ends `query` for its handlers, and counts it as queued no more, if it is a live one.
    pub(super) fn end_watching(&mut self, query: u64) {
        self.unwatch(query);
        if let Some(live) = self.queries.get_mut(&query).and_then(|open| open.live.as_mut()) {
            self.queued_bytes.remove(mem::take(&mut live.size));
        }
    }

    /// Has the handlers of `query` told that it is over, if it is a live one and they were not.
    fn unwatch(&mut self, query: u64) {
        let live = self.queries.get_mut(&query).and_then(|open| open.live.as_mut());
        let Some(told) = live.and_then(|live| live.told.take()) else {
            return;
        };
        self.queued_bytes.remove(told.handlers.len() * HANDLER_BYTES);
        if let Some(names) = self.live.get_mut(&told.context) {
            if let Some(live) = names.get_mut(&told.name) {
                live.remove(&query);
                if live.is_empty() {
                    names.remove(&told.name);
                }
            }
            if names.is_empty() {
                self.live.remove(&told.context);
            }
        }
        for (connection, number) in told.handlers {
            let Some(handler) = self.handlers.get_mut(&connection) else {
                continue;
            };
            if let Some(number) = number {
                handler.watched.open.remove(&number);
                handler.watched.ended.push_back(number);
                handler.ready.notify_one();
            } else {
                handler.watched.starting.remove(&query);
            }
        }
    }

    /// Takes the handler `connection`, which is gone, from its live queries. They go on.
    pub(super) fn leave_watched(&mut self, connection: u64, watched: Watched) {
        for query in watched.open.into_values().chain(watched.starting) {
            self.forget(connection, query);
        }
    }

    fn forget(&mut self, connection: u64, query: u64) {
        let handler = told(&mut self.queries, query).and_then(|told| told.handlers.remove(&connection));
        if handler.is_some() {
            self.queued_bytes.remove(HANDLER_BYTES);
        }
    }

    /// Ends the live queries whose current results are not complete, because the node stops.
    pub(super) fn stop_watching(&mut self) {
        let early = |open: &Open<Q, R, E>| matches!(open.place, Place::Delivered(..)) && open.live.is_some();
        self.end_where(early);
        let untold = self.handlers.iter_mut().flat_map(|(connection, handler)| {
            let starting = mem::take(&mut handler.watched.starting);
            starting.into_iter().map(|query| (*connection, query))
        });
        for (connection, query) in untold.collect::<Vec<_>>() {
            self.forget(connection, query);
        }
    }

    /// Ends every live query, because the node stops.
    pub(super) fn close(&mut self) {
        self.end_where(|open| matches!(open.place, Place::Watching));
    }

    fn end_where(&mut self, ends: impl Fn(&Open<Q, R, E>) -> bool) {
        let chosen = self.queries.iter().filter(|(_, open)| ends(open));
        for query in chosen.map(|(query, _)| *query).collect::<Vec<_>>() {
            self.end(query, Reply::Stopping);
        }
    }
}

/// Returns what handlers are told of `query`, if it is a live one and not over for them.
fn told<Q, R, E>(queries: &mut HashMap<u64, Open<Q, R, E>>, query: u64) -> Option<&mut Told<Q>> {
    queries.get_mut(&query)?.live.as_mut()?.told.as_mut()
}

#[cfg(test)]
impl<Q, R, E> State<Q, R, E> {
    /// Checks that the parts of the state agree about live queries, and returns the bytes that these keep.
    pub(super) fn check_live(&self) -> usize {
        let (mut kept, mut holds) = (0, 0);
        for (query, open) in &self.queries {
            let Some(live) = &open.live else {
                continue;
            };
            match open.place {
                Place::Queued(..) | Place::Delivered(..) => assert!(live.stage == Stage::Results),
                Place::Watching => assert!(live.stage != Stage::Results && live.told.is_some()),
                Place::Over(_) => assert!(live.told.is_none()),
            }
            kept += live.size;
            assert!(live.size == 0 || !matches!(open.place, Place::Over(_)));
            let Some(told) = &live.told else {
                continue;
            };
            assert!(live.end.is_none() && !matches!(open.place, Place::Over(_)));
            assert!(self.live[&told.context][&told.name].contains(query));
            kept += told.handlers.len() * HANDLER_BYTES;
            for (connection, number) in &told.handlers {
                let watched = &self.handlers[connection].watched;
                match number {
                    Some(number) => assert_eq!(watched.open[number], *query),
                    None => assert!(watched.starting.contains(query)),
                }
                holds += 1;
            }
            // Every handler that is subscribed to the name has it.
            let subscribed = self
                .subscribers
                .get(&told.context)
                .and_then(|names| names.get(&told.name));
            for connection in subscribed.iter().flat_map(|subscribers| &subscribers.connections) {
                assert!(self.stopped || told.handlers.contains_key(connection));
            }
        }
        let watched = || self.handlers.values().map(|handler| &handler.watched);
        let held: usize = watched()
            .map(|watched| watched.open.len() + watched.starting.len())
            .sum();
        assert_eq!(held, holds);
        for watched in watched() {
            assert!(watched.ended.iter().all(|number| !watched.open.contains_key(number)));
        }
        let live = self.live.values().flat_map(HashMap::values);
        assert!(live.clone().all(|queries| !queries.is_empty()));
        let told = self
            .queries
            .values()
            .filter_map(|open| open.live.as_ref()?.told.as_ref());
        assert_eq!(live.map(BTreeSet::len).sum::<usize>(), told.count());
        kept
    }
}
