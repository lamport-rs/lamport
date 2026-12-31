//! Accepts connections.

use std::convert::Infallible;
use std::io::{self, ErrorKind, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::Stream;
use futures_util::stream::unfold;
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};
use tokio_util::sync::CancellationToken;
use tonic::transport::server::Connected;

/// Pause after a failure that the next attempt would repeat, such as too many open files.
const PAUSE: Duration = Duration::from_secs(1);

/// Time without traffic until the system checks whether the client is still there.
const KEEPALIVE: Duration = Duration::from_secs(60);

/// Least time between two warnings about refused connections.
const WARNING_INTERVAL: Duration = Duration::from_mins(1);

/// Bytes that a client sends first on a connection with HTTP/2.
const PREFACE_BYTES: usize = 24;

/// Limits for connections.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Connections that can be open at once.
    pub(crate) connections: u32,
    /// Time that a client has to start HTTP/2. After that, HTTP/2 detects a client that doesn't respond.
    pub(crate) start: Duration,
}

/// Returns the connections to `listener`. A connection above the limit is closed. Once `close` is
/// cancelled, the listener is closed and no further connection follows. The stream itself doesn't end,
/// because its end would shut the server down.
pub(crate) fn connections(
    listener: TcpListener,
    limits: Limits,
    close: CancellationToken,
) -> impl Stream<Item = Result<Connection, Infallible>> {
    let places = usize::try_from(limits.connections).unwrap_or(usize::MAX);
    let places = places.min(Semaphore::MAX_PERMITS);
    let acceptor = Acceptor {
        listener,
        limits,
        places: Arc::new(Semaphore::new(places)),
        refused: 0,
        warned: None,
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
    places: Arc<Semaphore>,
    /// Connections that were refused since the last warning.
    refused: u64,
    warned: Option<Instant>,
}

impl Acceptor {
    async fn next(&mut self) -> Connection {
        loop {
            let stream = accept(&self.listener).await;
            if let Ok(place) = Arc::clone(&self.places).try_acquire_owned() {
                return Connection {
                    stream,
                    starting: Some((PREFACE_BYTES, Box::pin(tokio::time::sleep(self.limits.start)))),
                    _place: place,
                };
            }
            // Closed and not left waiting, so that the client can try another node.
            drop(stream);
            self.refused += 1;
            if self.warned.is_none_or(|warned| warned.elapsed() >= WARNING_INTERVAL) {
                tracing::warn!(
                    name: "server.connections.refused",
                    refused = self.refused,
                    limit = self.limits.connections,
                    "refused connections because of LAMPORT_LIMIT_CONNECTIONS",
                );
                (self.refused, self.warned) = (0, Some(Instant::now()));
            }
        }
    }
}

/// A connection that counts towards the limit until it is dropped.
#[derive(Debug)]
pub(crate) struct Connection {
    stream: TcpStream,
    /// Bytes that the client still has to send, and until when. Absent once HTTP/2 has started.
    starting: Option<(usize, Pin<Box<Sleep>>)>,
    _place: OwnedSemaphorePermit,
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
        self.stream.connect_info()
    }
}

async fn accept(listener: &TcpListener) -> TcpStream {
    loop {
        match listener.accept().await {
            Ok((connection, _peer)) => {
                // Responses are small. Otherwise the system holds each one back until the client has
                // acknowledged the previous one. A connection without the option still works.
                let _slower = connection.set_nodelay(true);
                // The pings of HTTP/2 start only after its handshake. This detects a client that is gone before.
                let keepalive = TcpKeepalive::new().with_time(KEEPALIVE);
                let _undetected = SockRef::from(&connection).set_tcp_keepalive(&keepalive);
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
    use socket2::SockRef;
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn an_accepted_connection_has_no_delay_and_detects_a_client_that_is_gone() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let connection = super::accept(&listener).await;
        assert!(connection.nodelay().unwrap(), "responses are delayed");
        assert!(
            SockRef::from(&connection).keepalive().unwrap(),
            "a lost client is not detected"
        );
        drop(client);
    }
}
