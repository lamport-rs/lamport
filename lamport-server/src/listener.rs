//! Accepts connections.

use std::convert::Infallible;
use std::io::{self, ErrorKind, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use futures_util::Stream;
use futures_util::stream::unfold;
use lamport_telemetry::{Counted, names};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, Sleep};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::server::TlsStream;
use tokio_util::either::Either;
use tokio_util::sync::CancellationToken;
use tonic::transport::server::Connected;

/// Pause after a failure that the next attempt would repeat, such as too many open files.
const PAUSE: Duration = Duration::from_secs(1);

/// Least time between two warnings about refused connections.
const WARNING_INTERVAL: Duration = Duration::from_mins(1);

/// Bytes that a client sends first on a connection with HTTP/2.
const PREFACE_BYTES: usize = 24;

/// Limits for connections.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Connections that can be open at once.
    pub(crate) connections: u32,
    /// Time that a client has to start TLS and HTTP/2, and later to accept more data. The pings of HTTP/2 detect
    /// every other client that doesn't respond.
    pub(crate) timeout: Duration,
}

/// Returns the connections to `listener`, with TLS if there is a configuration for it. A connection above the limit is
/// closed. Once `close` is cancelled, the listener is closed and no further connection follows. The stream itself
/// doesn't end, because its end would shut the server down.
pub(crate) fn connections(
    listener: TcpListener,
    limits: Limits,
    tls: Option<watch::Receiver<Arc<ServerConfig>>>,
    close: CancellationToken,
) -> impl Stream<Item = Result<Connection, Infallible>> {
    let places = usize::try_from(limits.connections).unwrap_or(usize::MAX);
    let places = places.min(Semaphore::MAX_PERMITS);
    let acceptor = Acceptor {
        listener,
        limits,
        tls,
        handshakes: JoinSet::new(),
        places: Arc::new(Semaphore::new(places)),
        refused: Warning::default(),
        failed: Warning::default(),
    };
    unfold((acceptor, close), async |(mut acceptor, close)| {
        let accepted = close.run_until_cancelled(acceptor.next()).await;
        let Some(connection) = accepted else {
            drop(acceptor);
            return std::future::pending().await;
        };
        Some((Ok(connection), (acceptor, close)))
    })
}

struct Acceptor {
    listener: TcpListener,
    limits: Limits,
    /// What the next connection uses. Absent without TLS.
    tls: Option<watch::Receiver<Arc<ServerConfig>>>,
    /// Those that have not ended. Dropping this ends them.
    handshakes: JoinSet<Result<Connection, Option<io::Error>>>,
    places: Arc<Semaphore>,
    refused: Warning,
    failed: Warning,
}

impl Acceptor {
    async fn next(&mut self) -> Connection {
        loop {
            tokio::select! {
                stream = accept(&self.listener) => {
                    let Some(socket) = self.admit(stream) else {
                        continue;
                    };
                    let until = Instant::now() + self.limits.timeout;
                    let Some(tls) = &self.tls else {
                        return Connection::new(Either::Left(socket), until);
                    };
                    let config = Arc::clone(&tls.borrow());
                    self.handshakes.spawn(secure(socket, config, until));
                }
                Some(ended) = self.handshakes.join_next() => match ended {
                    Ok(Ok(connection)) => return connection,
                    Ok(Err(Some(error))) => if let Some(failed) = self.failed.next() {
                        tracing::warn!(
                            name: "server.handshakes.failed",
                            failed,
                            reason = %error,
                            "clients could not connect, because their TLS handshake failed",
                        );
                    },
                    // The client left without sending anything, or the log has the panic.
                    Ok(Err(None)) | Err(_) => {}
                }
            }
        }
    }

    /// Returns the connection if it is within the limit.
    fn admit(&mut self, stream: TcpStream) -> Option<Socket> {
        if let Ok(place) = Arc::clone(&self.places).try_acquire_owned() {
            return Some(Socket {
                stream,
                timeout: self.limits.timeout,
                blocked: None,
                _place: Place::take(place),
            });
        }
        // Closed and not left waiting, so that the client can try another node.
        drop(stream);
        if let Some(refused) = self.refused.next() {
            tracing::warn!(
                name: "server.connections.refused",
                refused,
                limit = self.limits.connections,
                "refused connections because of limits.connections (LAMPORT_LIMIT_CONNECTIONS)",
            );
        }
        None
    }
}

/// Completes the TLS handshake with a client, until `until` at most. An error is absent if the client left without
/// sending anything, as the checks of load balancers do.
async fn secure(socket: Socket, config: Arc<ServerConfig>, until: Instant) -> Result<Connection, Option<io::Error>> {
    let mut first = [0];
    match tokio::time::timeout_at(until, socket.stream.peek(&mut first)).await {
        Ok(Ok(1)) => {}
        Ok(_left) => return Err(None),
        Err(_elapsed) => return Err(Some(ErrorKind::TimedOut.into())),
    }
    let handshake = tokio::time::timeout_at(until, TlsAcceptor::from(config).accept(socket));
    let stream = handshake
        .await
        .unwrap_or_else(|_elapsed| Err(ErrorKind::TimedOut.into()))?;
    Ok(Connection::new(Either::Right(stream), until))
}

/// A warning about something that can happen often, which is logged at most once per [`WARNING_INTERVAL`].
#[derive(Debug, Default)]
struct Warning {
    /// How often it has happened since the last warning.
    count: u64,
    warned: Option<Instant>,
}

impl Warning {
    /// Counts one more. Returns how many there were, if it is time for a warning.
    fn next(&mut self) -> Option<u64> {
        self.count += 1;
        if self.warned.is_some_and(|warned| warned.elapsed() < WARNING_INTERVAL) {
            return None;
        }
        self.warned = Some(Instant::now());
        Some(std::mem::take(&mut self.count))
    }
}

/// A connection with or without TLS, whose client has to start HTTP/2 in time.
#[derive(Debug)]
pub(crate) struct Connection {
    stream: Either<Socket, TlsStream<Socket>>,
    /// Bytes that the client still has to send, and until when. Absent once HTTP/2 has started.
    starting: Option<(usize, Pin<Box<Sleep>>)>,
}

impl Connection {
    fn new(stream: Either<Socket, TlsStream<Socket>>, until: Instant) -> Self {
        Self {
            stream,
            starting: Some((PREFACE_BYTES, Box::pin(tokio::time::sleep_until(until)))),
        }
    }
}

impl AsyncRead for Connection {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let before = buf.filled().len();
        let read = Pin::new(&mut this.stream).poll_read(cx, buf);
        if let Some((missing, until)) = &mut this.starting {
            *missing = missing.saturating_sub(buf.filled().len() - before);
            if *missing == 0 {
                this.starting = None;
            } else if read.is_pending() && until.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(ErrorKind::TimedOut.into()));
            }
        }
        read
    }
}

impl AsyncWrite for Connection {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

impl Connected for Connection {
    type ConnectInfo = <TcpStream as Connected>::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        let socket = match &self.stream {
            Either::Left(socket) => socket,
            Either::Right(stream) => stream.get_ref().0,
        };
        socket.stream.connect_info()
    }
}

/// A connection below TLS, which counts towards the limit until it is dropped.
#[derive(Debug)]
pub(crate) struct Socket {
    stream: TcpStream,
    timeout: Duration,
    /// Until when the client has to accept more data. Present while it accepts none.
    blocked: Option<Pin<Box<Sleep>>>,
    _place: Place,
}

/// A place within the limit, which counts as an open connection in the metrics.
#[derive(Debug)]
struct Place {
    _permit: OwnedSemaphorePermit,
    _counted: Counted,
}

impl Place {
    fn take(permit: OwnedSemaphorePermit) -> Self {
        Self {
            _permit: permit,
            _counted: Counted::new(metrics::gauge!(names::CLIENT_CONNECTIONS)),
        }
    }
}

impl Socket {
    /// Returns `written`, or a failure once the client has accepted nothing for too long.
    ///
    /// After a ping without a response, HTTP/2 still writes the end of the connection, and waits without a
    /// limit until the client accepts it.
    fn or_too_late(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<usize>>,
        write: impl FnOnce(SockRef<'_>) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        if written.is_ready() {
            self.blocked = None;
            return written;
        }
        let until = self
            .blocked
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(self.timeout)));
        ready!(until.as_mut().poll(cx));
        // Linux reports a client that accepts data only once about a third of the buffer is free, which takes
        // longer than the timeout on a slow connection. Only a write shows whether the buffer is still full.
        self.blocked = None;
        Poll::Ready(write(SockRef::from(&self.stream)).map_err(|error| match error.kind() {
            ErrorKind::WouldBlock => ErrorKind::TimedOut.into(),
            _ => error,
        }))
    }
}

impl AsyncRead for Socket {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.or_too_late(cx, written, |socket| socket.send(buf))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.or_too_late(cx, written, |socket| socket.send_vectored(bufs))
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

/// Returns the next connection.
pub(crate) async fn accept(listener: &TcpListener) -> TcpStream {
    loop {
        match listener.accept().await {
            Ok((connection, _peer)) => {
                // Responses are small. Otherwise the system holds each one back until the client has
                // acknowledged the previous one. A connection without the option still works.
                let _slower = connection.set_nodelay(true);
                return connection;
            }
            Err(error) if is_about_the_client(&error) => {}
            Err(error) => {
                tracing::error!(name: "server.accept.failed", error = %error, "cannot accept a connection");
                tokio::time::sleep(PAUSE).await;
            }
        }
    }
}

/// Whether the client gave up the connection before the server accepted it.
fn is_about_the_client(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::ConnectionRefused | ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
    )
}

#[cfg(test)]
mod tests {
    use std::io::{ErrorKind, Read as _};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use lamport_testing::{Authority, Folder};
    use socket2::SockRef;
    use tokio::io::AsyncWrite as _;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;
    use tokio::time::Instant;
    use tokio_rustls::TlsConnector;
    use tokio_rustls::rustls::pki_types::CertificateDer;
    use tokio_rustls::rustls::pki_types::pem::PemObject as _;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};

    use super::{Place, Socket};
    use crate::GrpcTls;
    use crate::tls::Certificates;

    #[tokio::test]
    async fn an_accepted_connection_has_no_delay() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let connection = super::accept(&listener).await;
        assert!(connection.nodelay().unwrap(), "responses are delayed");
        drop(client);
    }

    /// A slow client is not a frozen one.
    #[tokio::test]
    async fn the_time_to_accept_data_starts_again_after_progress() {
        let (mut connection, client) = accepted().await;
        let full = |_: SockRef<'_>| Err(ErrorKind::WouldBlock.into());
        tokio::time::pause();
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..3 {
            assert!(connection.or_too_late(&mut cx, Poll::Pending, full).is_pending());
            tokio::time::advance(Duration::from_secs(9)).await;
            assert!(connection.or_too_late(&mut cx, Poll::Pending, full).is_pending());
            assert!(matches!(
                connection.or_too_late(&mut cx, Poll::Ready(Ok(1)), full),
                Poll::Ready(Ok(1))
            ));
        }
        assert!(connection.or_too_late(&mut cx, Poll::Pending, full).is_pending());
        tokio::time::advance(Duration::from_secs(11)).await;
        let Poll::Ready(Err(error)) = connection.or_too_late(&mut cx, Poll::Pending, full) else {
            panic!("a frozen client keeps its connection");
        };
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        drop(client);
    }
    /// The system can report a slow client as ready only long after it has accepted data. Linux waits until
    /// about a third of its buffer is free.
    #[tokio::test]
    async fn a_client_that_accepted_data_without_a_report_of_the_system_stays_connected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut connection = Socket {
            stream: super::accept(&listener).await,
            timeout: Duration::from_secs(10),
            blocked: None,
            _place: Place::take(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()),
        };
        let mut cx = Context::from_waker(Waker::noop());
        let bytes = vec![0; 64 * 1024];
        tokio::time::pause();
        let mut sent = 0;
        // Until nothing more fits, because the system can make its buffers larger.
        loop {
            let before = sent;
            while let Poll::Ready(written) = Pin::new(&mut connection).poll_write(&mut cx, &bytes) {
                sent += written.unwrap();
            }
            if sent == before {
                break;
            }
            tokio::time::advance(Duration::from_secs(5)).await;
        }
        tokio::time::advance(Duration::from_secs(6)).await;

        // Without an await from here on, so that Tokio doesn't receive a report.
        client.read_exact(&mut vec![0; sent]).unwrap();
        let written = Pin::new(&mut connection).poll_write(&mut cx, &bytes);
        assert!(matches!(written, Poll::Ready(Ok(1..))), "{written:?}");
    }

    /// A client that only closes its connection is the check of a load balancer, and no failure.
    #[tokio::test]
    async fn a_silent_client_fails_and_one_that_leaves_does_not() {
        let config = certificates(&Authority::new()).await;
        for leaves in [false, true] {
            let (socket, client) = accepted().await;
            let silent = (!leaves).then_some(client);
            let until = Instant::now() + Duration::from_millis(200);
            let failure = super::secure(socket, Arc::clone(&config), until).await.unwrap_err();
            let expected = silent.as_ref().map(|_| ErrorKind::TimedOut);
            assert_eq!(failure.map(|error| error.kind()), expected);
        }
    }

    /// Otherwise a client could take the time once for TLS and once more for HTTP/2.
    #[tokio::test]
    async fn the_time_to_start_http_does_not_begin_again_after_the_handshake() {
        let authority = Authority::new();
        let config = certificates(&authority).await;
        let (socket, client) = accepted().await;
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_slice(authority.pem().as_bytes()).unwrap())
            .unwrap();
        let client_config = ClientConfig::builder_with_provider(Arc::clone(config.crypto_provider()));
        let client_config = client_config.with_safe_default_protocol_versions().unwrap();
        let client_config = client_config.with_root_certificates(roots).with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_config));
        let until = Instant::now() + Duration::from_secs(5);
        let (connection, _client) = tokio::join!(
            super::secure(socket, config, until),
            connector.connect("localhost".try_into().unwrap(), client),
        );
        let (missing, limit) = connection.unwrap().starting.unwrap();
        assert_eq!((missing, limit.deadline()), (super::PREFACE_BYTES, until));
    }

    async fn accepted() -> (Socket, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let socket = Socket {
            stream: super::accept(&listener).await,
            timeout: Duration::from_secs(10),
            blocked: None,
            _place: Place::take(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()),
        };
        (socket, client)
    }

    async fn certificates(authority: &Authority) -> Arc<ServerConfig> {
        let (folder, identity) = (Folder::new(), authority.issue("localhost"));
        let certificates = Certificates::read(GrpcTls {
            cert_file: folder.write("server.pem", identity.certificate),
            key_file: folder.write("server.key", identity.key),
            client_ca_file: None,
            refresh_interval: None,
        });
        Arc::clone(&certificates.await.unwrap().config().borrow())
    }
}
