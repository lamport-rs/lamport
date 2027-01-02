//! How a server stops, and how it detects clients that are gone.

mod support;

use std::sync::Arc;
use std::time::Duration;

use lamport_frontend::proto::commands::handle_response::Kind as Told;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use lamport_frontend::proto::commands::{Unknown, answer::Outcome as Answered, unknown};
use lamport_frontend::proto::events::{Event, ReadRequest};
use lamport_server::{Config, Error, Keepalive, Server};
use support::events::{Events, events, identified, rest, store};
use support::{Handler, Node, answer, command, done, in_default, outcome, permits, reason, send, slow_channel, soon};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::Code;

fn node_stopping() -> (Code, String) {
    (Code::Unavailable, "NODE_STOPPING".to_owned())
}

async fn closing(handler: &mut Handler) -> u64 {
    match handler.told().await {
        Told::Closing(closing) => closing.left_ms,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_server_that_stops_waits_for_answers_and_runs_no_further_command() {
    let node = Node::with(|config| config.drain = Duration::from_secs(2)).await;
    let address = node.address;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let mut silent = Handler::silent(&client).await;
    let mut idle = Handler::connect(&client, "two", "other", 1).await;
    let answered = send(&client, command("answered", "name"));
    let (number, _) = handler.received().await;
    let queued = send(&client, command("queued", "name"));
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut ended = node.stop();
    let left = closing(&mut handler).await;
    assert!((1..=2_000).contains(&left), "{left}");
    assert_eq!(reason(&outcome(queued).await.unwrap_err()), node_stopping());
    // Streams without an unanswered command end at once.
    assert_eq!(silent.failure().await, node_stopping());
    closing(&mut idle).await;
    assert_eq!(idle.failure().await, node_stopping());

    // New connections and streams are refused. Commands on this connection still get an answer.
    soon(async {
        while TcpStream::connect(address).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let refused = Handler::try_silent(&client).await.err().unwrap();
    assert_eq!(reason(&refused), node_stopping());
    let during = outcome(send(&client, command("during", "other"))).await.unwrap_err();
    assert_eq!(reason(&during), node_stopping());

    // The handler can still use its stream, without effect.
    handler.subscribe(&[("late", 0)]).await;
    handler.unsubscribe("late").await;
    handler.say(permits(1)).await;
    assert!(!ended.is_finished(), "the server doesn't wait for the answer");
    handler.say(answer(number, Answered::Done(done("in time")))).await;
    assert_eq!(outcome(answered).await.unwrap(), Outcome::Done(done("in time")));
    assert_eq!(handler.failure().await, node_stopping());
    soon(&mut ended).await.unwrap().unwrap();
}

/// Answers the most deliveries that a handler can have, after the server was asked to stop if `stopping`.
/// Returns how long the answers take to reach the senders.
async fn time_of_10_000_answers(stopping: bool) -> Duration {
    const MINUTE: Duration = Duration::from_secs(60);
    let node = Node::with(|config| config.drain = MINUTE).await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 10_000).await;
    let mut sent = Vec::new();
    // Several connections, because each has a limit for its calls.
    for sender in 0..20 {
        let client = node.client().await;
        let send = |id| support::send_for(&client, command(&format!("{sender}-{id}"), "name"), Some(120_000));
        sent.extend((0..500).map(send));
    }
    let mut numbers = Vec::new();
    for _ in 0..10_000 {
        numbers.push(handler.received().await.0);
    }
    let mut ended = None;
    if stopping {
        ended = Some(node.stop());
        closing(&mut handler).await;
    }
    let start = Instant::now();
    for number in numbers {
        handler.say(answer(number, Answered::Done(done("")))).await;
    }
    for sent in sent {
        let outcome = tokio::time::timeout(MINUTE, sent).await.unwrap().unwrap();
        assert!(
            matches!(outcome, Ok(Outcome::Done(_))),
            "an answer is lost: {outcome:?}"
        );
    }
    let took = start.elapsed();
    if let Some(ended) = ended {
        soon(ended).await.unwrap().unwrap();
    }
    took
}

/// A stream that falls behind loses the answers that are left when the time is up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_stops_takes_the_answers_of_a_busy_handler_as_fast_as_before() {
    let running = time_of_10_000_answers(false).await;
    let stopping = time_of_10_000_answers(true).await;
    assert!(stopping < running * 5, "{stopping:?} during a stop, {running:?} before");
}

#[tokio::test]
async fn a_server_that_stops_gives_up_on_a_handler_that_never_answers() {
    let node = Node::with(|config| config.drain = Duration::from_millis(300)).await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let sent = send(&client, command("c-1", "name"));
    handler.received().await;
    let start = Instant::now();
    let ended = node.stop();
    let Outcome::Unknown(Unknown { reason: lost, .. }) = outcome(sent).await.unwrap() else {
        panic!("the outcome is known");
    };
    assert_eq!(lost, i32::from(unknown::Reason::HandlerLost));
    assert!(start.elapsed() >= Duration::from_millis(300), "{:?}", start.elapsed());
    closing(&mut handler).await;
    assert_eq!(handler.failure().await, node_stopping());
    soon(ended).await.unwrap().unwrap();
    assert!(start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
}

#[tokio::test]
async fn a_server_without_work_stops_at_once() {
    let node = Node::start().await;
    let client = node.client().await;
    let _nobody = outcome(send(&client, command("c-1", "name"))).await;
    let start = Instant::now();
    soon(node.stop()).await.unwrap().unwrap();
    assert!(start.elapsed() < Duration::from_millis(900), "{:?}", start.elapsed());
}

/// The client reads nothing, so its stream can't end by itself.
#[tokio::test]
async fn a_client_that_does_not_read_delays_the_stop_by_one_second_at_most() {
    let node = Node::with(|config| config.drain = Duration::from_millis(100)).await;
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{}", node.address)).unwrap();
    let narrow = endpoint.initial_stream_window_size(65_535);
    let narrow = support::Client::new(support::in_default(narrow.connect().await.unwrap()));
    let _handler = Handler::connect(&narrow, "one", "name", 10).await;
    let client = node.client().await;
    // Unknown means delivered, so the stream is full.
    soon(async {
        for number in 0.. {
            let mut large = command(&number.to_string(), "name");
            large.payload = vec![0; 1_000_000];
            if let Outcome::Unknown(_) = outcome(support::send_for(&client, large, Some(100))).await.unwrap() {
                break;
            }
        }
    })
    .await;
    let start = Instant::now();
    soon(node.stop()).await.unwrap().unwrap();
    let took = start.elapsed();
    assert!((1_000..3_000).contains(&took.as_millis()), "{took:?}");
}

#[tokio::test]
async fn a_connection_has_a_largest_number_of_calls() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handlers = Vec::new();
    for _ in 0..1_000 {
        handlers.push(Handler::silent(&client).await);
    }
    // The client library waits until another call has ended.
    let waiting = tokio::spawn(async move { Handler::silent(&client).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished(), "the call is accepted");
    Handler::silent(&node.client().await).await;
    handlers.pop();
    soon(waiting).await.unwrap();
}

#[tokio::test]
async fn an_address_that_is_in_use_is_reported() {
    let node = Node::start().await;
    let free = ([127, 0, 0, 1], 0).into();
    for (address, metrics_address) in [(node.address, free), (free, node.address)] {
        let config = Config {
            address,
            metrics_address,
            ..Config::default()
        };
        let error = Server::bind(config).await.unwrap_err();
        assert!(matches!(error, Error::Listen { address, .. } if address == node.address));
    }
}

/// Forwards connections to `server` until `silent` is set. They stay open then, and nothing arrives.
async fn proxy(server: std::net::SocketAddr, silent: watch::Receiver<bool>) -> std::net::SocketAddr {
    async fn forward(
        mut from: tokio::net::tcp::OwnedReadHalf,
        mut to: tokio::net::tcp::OwnedWriteHalf,
        silent: watch::Receiver<bool>,
    ) {
        let mut buffer = vec![0; 64 * 1024];
        while let Ok(read @ 1..) = from.read(&mut buffer).await {
            if *silent.borrow() {
                std::future::pending::<()>().await;
            }
            if to.write_all(&buffer[..read]).await.is_err() {
                break;
            }
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (from_client, to_client) = client.into_split();
            let (from_server, to_server) = TcpStream::connect(server).await.unwrap().into_split();
            tokio::spawn(forward(from_client, to_server, silent.clone()));
            tokio::spawn(forward(from_server, to_client, silent.clone()));
        }
    });
    address
}

#[tokio::test]
async fn a_client_that_is_gone_is_disconnected_and_an_idle_one_is_not() {
    let keepalive = Keepalive {
        interval: Duration::from_millis(200),
        timeout: Duration::from_secs(1),
    };
    let node = Node::with(|config| config.keepalive = keepalive).await;
    let (silence, silent) = watch::channel(false);
    let gone_client = support::Client::new(support::in_default(
        support::channel(proxy(node.address, silent).await).await,
    ));
    let mut gone = Handler::connect(&gone_client, "gone", "name", 1).await;
    let client = node.client().await;
    let mut idle = Handler::connect(&client, "idle", "other", 1).await;
    let sent = send(&client, command("c-1", "name"));
    gone.received().await;

    let start = Instant::now();
    silence.send(true).unwrap();
    let lost = outcome(sent).await.unwrap();
    assert!(matches!(lost, Outcome::Unknown(_)), "{lost:?}");
    let took = start.elapsed();
    // Less than the timeout is possible, because the server can have sent its ping just before the silence.
    assert!((500..4_000).contains(&took.as_millis()), "{took:?}");

    tokio::time::sleep(Duration::from_secs(2)).await;
    let _sent = send(&client, command("c-2", "other"));
    assert_eq!(idle.received_id().await, "c-2");
}

/// Answers to different clients don't depend on each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_clients_that_come_and_go_leave_nothing_behind() {
    let node = Arc::new(Node::start().await);
    let clients = (0..20).map(|number| {
        let node = Arc::clone(&node);
        tokio::spawn(async move {
            let client = node.client().await;
            let name = format!("name-{}", number % 5);
            for round in 0..10 {
                let mut handler = Handler::connect(&client, &format!("handler-{number}"), &name, 5).await;
                let sent = send(&client, command(&format!("{number}-{round}"), &name));
                // The command may have reached the handler of another client, which leaves it.
                if let Ok((delivery, _)) = tokio::time::timeout(Duration::from_millis(20), handler.received()).await {
                    handler.say(answer(delivery, Answered::Done(done("")))).await;
                    // Once this is confirmed, the answer has been processed. Other commands can come first.
                    handler.say(support::subscribe(&[("end", 0)])).await;
                    while !matches!(handler.told().await, Told::Subscribed(_)) {}
                }
                drop(handler);
                sent.abort();
            }
        })
    });
    for client in clients.collect::<Vec<_>>() {
        tokio::time::timeout(Duration::from_secs(30), client)
            .await
            .unwrap()
            .unwrap();
    }
    let node = Arc::into_inner(node).unwrap();
    let client = node.client().await;
    for name in 0..5 {
        // The server may still have to process the last disconnects, whose handlers lose the command.
        soon(async {
            loop {
                match outcome(send(&client, command("last", &format!("name-{name}"))))
                    .await
                    .unwrap()
                {
                    Outcome::NotRun(_) => break,
                    Outcome::Unknown(_) => {}
                    other => panic!("{other:?}"),
                }
            }
        })
        .await;
    }
    soon(node.stop()).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_server_that_stops_waits_for_a_client_that_still_reads_events() {
    let node = Node::start().await;
    let mut client = events(&node).await;
    let large = Event {
        payload: vec![7; 32 * 1024],
        ..identified("large")
    };
    for _ in 0..6 {
        store(&mut client, vec![large.clone(); 100]).await;
    }
    let mut slow = Events::new(in_default(slow_channel(&node).await));
    let mut responses = slow.read(ReadRequest::default()).await.unwrap().into_inner();
    let first = soon(responses.message()).await.unwrap().unwrap();

    let mut ended = node.stop();
    // Longer than the time that a stopping server has for what is left once no call is running.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(!ended.is_finished(), "the server doesn't wait for the client");
    let others = rest(responses).await.unwrap();
    let found: usize = [first]
        .iter()
        .chain(&others)
        .map(|response| response.events.len())
        .sum();
    assert_eq!(found, 600);
    soon(&mut ended).await.unwrap().unwrap();
}
