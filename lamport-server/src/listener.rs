//! Accepts connections.

use std::convert::Infallible;
use std::io::{self, ErrorKind};
use std::time::Duration;

use futures_util::Stream;
use futures_util::stream::unfold;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

/// Pause after a failure that the next attempt would repeat, such as too many open files.
const PAUSE: Duration = Duration::from_secs(1);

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
