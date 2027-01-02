//! Answers over HTTP whether the server is alive, whether it is ready, and with its metrics, and changes the
//! log level.

use std::convert::Infallible;
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, HeaderValue, ORIGIN};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use lamport_telemetry::{PrometheusHandle, log};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::task::AbortOnDropHandle;

use crate::listener::accept;

/// Connections that can be open at once. Further ones wait, so that they use no files that clients of gRPC need.
const CONNECTIONS: usize = 100;

/// Time that a connection can be open.
const TIMEOUT: Duration = Duration::from_secs(10);

/// The health checks of a server, until this is dropped.
#[derive(Debug)]
pub(crate) struct Health {
    is_ready: Arc<AtomicBool>,
    _serving: AbortOnDropHandle<()>,
}

impl Health {
    /// Answers the requests to `listener`, also for `metrics` if they are collected. The server isn't ready at first.
    pub(crate) fn serve(listener: TcpListener, metrics: Option<PrometheusHandle>) -> Self {
        let is_ready = Arc::new(AtomicBool::new(false));
        let serving = tokio::spawn(serve(listener, Arc::clone(&is_ready), metrics));
        Self {
            is_ready,
            _serving: AbortOnDropHandle::new(serving),
        }
    }

    /// Records whether the server accepts connections from clients.
    pub(crate) fn set_ready(&self, is_ready: bool) {
        self.is_ready.store(is_ready, Ordering::Relaxed);
    }
}

async fn serve(listener: TcpListener, is_ready: Arc<AtomicBool>, metrics: Option<PrometheusHandle>) {
    let places = Arc::new(Semaphore::new(CONNECTIONS));
    while let Ok(place) = Arc::clone(&places).acquire_owned().await {
        let stream = accept(&listener).await;
        let (is_ready, metrics) = (Arc::clone(&is_ready), metrics.clone());
        let service = service_fn(move |request: Request<Incoming>| {
            let is_ready = is_ready.load(Ordering::Relaxed);
            let response = log_level(&request)
                .unwrap_or_else(|| response(request.method(), request.uri().path(), is_ready, metrics.as_ref()));
            ready(Ok::<_, Infallible>(response))
        });
        // One request per connection, as probes send it.
        let connection = http1::Builder::new()
            .keep_alive(false)
            .serve_connection(TokioIo::new(stream), service);
        tokio::spawn(async move {
            let _ended = tokio::time::timeout(TIMEOUT, connection).await;
            drop(place);
        });
    }
}

fn response(method: &Method, path: &str, is_ready: bool, metrics: Option<&PrometheusHandle>) -> Response<String> {
    if let (&Method::GET | &Method::HEAD, "/metrics", Some(metrics)) = (method, path, metrics) {
        let mut response = Response::new(lamport_telemetry::render(metrics));
        let format = HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8");
        response.headers_mut().insert(CONTENT_TYPE, format);
        return response;
    }
    let (status, text) = match (method, path) {
        (&Method::GET | &Method::HEAD, "/health/live") => (StatusCode::OK, "alive\n"),
        (&Method::GET | &Method::HEAD, "/health/ready") if is_ready => (StatusCode::OK, "ready\n"),
        (&Method::GET | &Method::HEAD, "/health/ready") => (StatusCode::SERVICE_UNAVAILABLE, "not ready\n"),
        _ => (StatusCode::NOT_FOUND, "not found\n"),
    };
    let mut response = Response::new(text.to_owned());
    *response.status_mut() = status;
    response
}

/// Returns the level of the log, or changes it. Absent for other requests, and if the process logs in its own way.
fn log_level<B>(request: &Request<B>) -> Option<Response<String>> {
    let path = request.uri().path().strip_prefix("/log/level")?;
    // After the path, because a change that waits for the error stream would hold up the health checks otherwise.
    let level = log::level()?;
    let (status, text) = match (request.method(), path.strip_prefix('/')) {
        (&Method::GET | &Method::HEAD, None) if path.is_empty() => (StatusCode::OK, level.to_string()),
        // Only browsers send it, for a website that the operator visits.
        (&Method::PUT, Some(_)) if request.headers().contains_key(ORIGIN) => {
            (StatusCode::FORBIDDEN, "websites cannot change the level".to_owned())
        }
        (&Method::PUT, Some(name)) if !name.contains('/') => {
            if let Some(level) = log::LEVELS.into_iter().find(|level| level.to_string() == name) {
                log::change(level);
                (StatusCode::OK, name.to_owned())
            } else {
                let levels = log::LEVELS.map(|level| level.to_string()).join(", ");
                (StatusCode::BAD_REQUEST, format!("the level must be one of: {levels}"))
            }
        }
        _ => return None,
    };
    let mut response = Response::new(text + "\n");
    *response.status_mut() = status;
    Some(response)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::{CONNECTIONS, Health, TIMEOUT};

    #[tokio::test]
    async fn silent_clients_delay_a_check_and_do_not_prevent_it() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let _health = Health::serve(listener, None);
        let mut silent = Vec::new();
        for _ in 0..CONNECTIONS {
            silent.push(TcpStream::connect(address).await.unwrap());
        }
        let mut client = TcpStream::connect(address).await.unwrap();
        let request = b"GET /health/live HTTP/1.1\r\nhost: a\r\n\r\n";
        client.write_all(request).await.unwrap();
        let mut response = String::new();
        let soon = Duration::from_millis(200);
        timeout(soon, client.read_to_string(&mut response)).await.unwrap_err();
        // Only for a moment, because a paused clock can pass the limit of the client while its response is on the way.
        tokio::time::pause();
        tokio::time::advance(TIMEOUT).await;
        tokio::time::resume();
        let response_in_time = timeout(TIMEOUT / 2, client.read_to_string(&mut response));
        response_in_time.await.unwrap().unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert_eq!(
            silent[0].read(&mut [0]).await.unwrap(),
            0,
            "the silent client is connected"
        );
    }
}
