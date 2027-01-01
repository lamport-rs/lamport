//! A relay between a store and PostgreSQL, which stands for the network and the host of the database.

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use lamport_persistence::{Database, Store};
use lamport_testing::{free_port, postgres_url};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::subject::Subject;

/// What happens to the connections that were open when the state changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// They are relayed.
    Open,
    /// They stay open, and nothing is relayed any more.
    Silent,
    /// They are closed.
    Closed,
    /// The one with this number is reset. The others stay open, and nothing is relayed any more.
    Reset(usize),
}

pub(crate) struct Relay {
    port: u16,
    /// The port of PostgreSQL.
    upstream: u16,
    /// Of the connections since the last [`Relay::admit`].
    state: watch::Sender<State>,
    /// How many more connections are relayed. Every other one is accepted and never answered.
    admits: Arc<AtomicUsize>,
    /// How many connections were relayed.
    relayed: Arc<AtomicUsize>,
    accepting: JoinHandle<()>,
}

impl Relay {
    /// Starts a relay to the database of `subject`, and opens a store behind it.
    pub(crate) async fn start(subject: &Subject) -> (Self, Store) {
        let port = free_port();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await.unwrap();
        let upstream = subject.server().port();
        let state = watch::Sender::new(State::Open);
        let admits = Arc::new(AtomicUsize::new(usize::MAX));
        let relayed = Arc::new(AtomicUsize::new(0));
        let accepting = accept(
            listener,
            upstream,
            state.subscribe(),
            Arc::clone(&admits),
            Arc::clone(&relayed),
        );
        let relay = Self {
            port,
            upstream,
            state,
            admits,
            relayed,
            accepting,
        };
        let store = Store::open(&relay.database(None)).await.expect("the store opens");
        (relay, store)
    }

    /// The database behind the relay.
    pub(crate) fn database(&self, connections: Option<u32>) -> Database {
        Database::Postgres {
            url: postgres_url(self.port),
            connections,
        }
    }

    /// The host vanishes: open connections stay open without an answer, and so do new ones.
    pub(crate) fn vanish(&self) {
        self.admit_only(0);
        self.state.send_replace(State::Silent);
    }

    /// Relays only the next `connections`. Every other one is accepted and never answered.
    pub(crate) fn admit_only(&self, connections: usize) {
        self.admits.store(connections, Ordering::SeqCst);
    }

    /// How many connections are still relayed after [`Relay::admit_only`].
    pub(crate) fn admits(&self) -> usize {
        self.admits.load(Ordering::SeqCst)
    }

    /// The host vanishes, and another one takes its place for new connections.
    pub(crate) async fn replace_host(&mut self) {
        self.refuse().await;
        self.state.send_replace(State::Silent);
        self.admit().await;
    }

    /// The host restarts at once, and knows no connection any more. It resets the latest one, as if that one had sent
    /// something. The others wait for an answer, so they don't learn of it.
    pub(crate) fn forget(&self) {
        let latest = self.relayed.load(Ordering::SeqCst) - 1;
        self.state.send_replace(State::Reset(latest));
    }

    /// Closes the open connections.
    pub(crate) fn close(&self) {
        self.state.send_replace(State::Closed);
    }

    /// Refuses new connections, as a host without a database does. Open ones stay.
    pub(crate) async fn refuse(&mut self) {
        self.accepting.abort();
        while !self.accepting.is_finished() {
            tokio::task::yield_now().await;
        }
    }

    /// Accepts connections again after [`Relay::refuse`].
    pub(crate) async fn admit(&mut self) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, self.port))
            .await
            .expect("the port is still free");
        // The open connections keep the state that they have.
        self.state = watch::Sender::new(State::Open);
        self.accepting = accept(
            listener,
            self.upstream,
            self.state.subscribe(),
            Arc::clone(&self.admits),
            Arc::clone(&self.relayed),
        );
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

fn accept(
    listener: TcpListener,
    upstream: u16,
    state: watch::Receiver<State>,
    admits: Arc<AtomicUsize>,
    relayed: Arc<AtomicUsize>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut unanswered = Vec::new();
        while let Ok((client, _)) = listener.accept().await {
            let admitted = admits.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1));
            if admitted.is_ok() {
                let number = relayed.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(relay(client, number, upstream, state.clone()));
            } else {
                unanswered.push(client);
            }
        }
    })
}

/// Relays one connection until either end closes it or the state changes.
async fn relay(mut client: TcpStream, number: usize, upstream: u16, mut state: watch::Receiver<State>) {
    let Ok(mut server) = TcpStream::connect((Ipv4Addr::LOCALHOST, upstream)).await else {
        return;
    };
    let state = tokio::select! {
        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => State::Closed,
        Ok(state) = state.wait_for(|state| *state != State::Open) => *state,
    };
    match state {
        State::Open | State::Closed => {}
        State::Reset(reset) if reset == number => client.set_zero_linger().unwrap(),
        State::Silent | State::Reset(_) => std::future::pending().await,
    }
}
