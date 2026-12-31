//! Accepts connections.

use std::convert::Infallible;
use std::io::{self, ErrorKind};
use std::time::Duration;

use futures_util::Stream;
use futures_util::stream::unfold;
use socket2::{SockRef, TcpKeepalive};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

/// Pause after a failure that the next attempt would repeat, such as too many open files.
const PAUSE: Duration = Duration::from_secs(1);

/// Time without traffic until the system checks whether the client is still there.
const KEEPALIVE: Duration = Duration::from_secs(60);

/// Returns the connections to `listener`. Once `close` is cancelled, the listener is closed and no
/// further connection follows. The stream itself doesn't end, because its end would shut the server down.
pub(crate) fn connections(
    listener: TcpListener,
    close: CancellationToken,
) -> impl Stream<Item = Result<TcpStream, Infallible>> {
    unfold((listener, close), async |(listener, close)| {
        let accepted = close.run_until_cancelled(accept(&listener)).await;
        let Some(connection) = accepted else {
            drop(listener);
            return std::future::pending().await;
        };
        Some((Ok(connection), (listener, close)))
    })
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
