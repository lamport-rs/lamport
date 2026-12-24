//! Reaching the server under test: connections for the workloads and context management.

use std::time::Duration;

use lamport_frontend::proto::compat::{ACCESS_TOKEN_METADATA_KEY, CONTEXT_METADATA_KEY};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};

use crate::Error;
use crate::config::Target;

/// How long a context may take to appear or disappear after it was asked for.
const CONTEXT_PATIENCE: Duration = Duration::from_secs(60);

/// Context every target has once it is initialized.
const INITIAL_CONTEXT: &str = "default";

/// Adds the context, and the token if there is one, to every call.
#[derive(Debug, Clone)]
pub(crate) struct Scope {
    context: MetadataValue<Ascii>,
    token: Option<MetadataValue<Ascii>>,
}

impl Interceptor for Scope {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        request
            .metadata_mut()
            .insert(CONTEXT_METADATA_KEY, self.context.clone());
        if let Some(token) = &self.token {
            request.metadata_mut().insert(ACCESS_TOKEN_METADATA_KEY, token.clone());
        }
        Ok(request)
    }
}

/// A connection whose calls all apply to one context.
pub(crate) type Connection = InterceptedService<Channel, Scope>;

/// The server under test.
pub(crate) struct Server {
    target: Target,
    http: reqwest::Client,
}

impl Server {
    pub(crate) fn new(target: Target) -> Self {
        Self {
            target,
            http: reqwest::Client::new(),
        }
    }

    pub(crate) fn target(&self) -> &Target {
        &self.target
    }

    fn authorized(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.target.token {
            Some(token) => request.header(ACCESS_TOKEN_METADATA_KEY, token),
            None => request,
        }
    }

    /// Returns the version the target reports about itself, or `unknown`.
    pub(crate) async fn version(&self) -> String {
        let source = &self.target.version;
        let info = self
            .http
            .get(format!("{}{}", self.target.http, source.path))
            .send()
            .await;
        let Ok(info) = info else { return "unknown".to_owned() };
        let body: serde_json::Value = info.json().await.unwrap_or_default();
        body.pointer(&source.pointer)
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown")
            .to_owned()
    }

    async fn contexts(&self) -> Result<Vec<String>, Error> {
        let request = self.http.get(format!("{}/internal/raft/contexts", self.target.http));
        let listed: serde_json::Value = self
            .authorized(request)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let names = listed
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|context| context["context"].as_str());
        Ok(names.map(str::to_owned).collect())
    }

    async fn wait_until(&self, context: &str, present: bool) -> Result<(), Error> {
        let deadline = tokio::time::Instant::now() + CONTEXT_PATIENCE;
        while self.contexts().await?.iter().any(|name| name == context) != present {
            if tokio::time::Instant::now() > deadline {
                return Err(Error::Context(format!("context {context} did not settle in time")));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    /// Waits until the target says it is healthy, for at most `patience`.
    pub(crate) async fn wait_until_healthy(&self, patience: Duration) -> Result<(), Error> {
        let deadline = tokio::time::Instant::now() + patience;
        loop {
            let health = self
                .http
                .get(format!("{}{}", self.target.http, self.target.health))
                .send()
                .await;
            if health.is_ok_and(|response| response.status().is_success()) {
                return Ok(());
            }
            if tokio::time::Instant::now() > deadline {
                return Err(Error::Context("the target did not become healthy in time".to_owned()));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Initializes the target if it needs it and waits until it accepts context management.
    pub(crate) async fn prepare(&self) -> Result<(), Error> {
        if self.target.initialize {
            let request = self.http.post(format!("{}/v1/context/init", self.target.http));
            // A target that is already initialized refuses; that is as good as accepting.
            let _already_initialized = self.authorized(request).send().await?;
            // Initialization creates the first contexts in the background, and context
            // management is refused until it has finished.
            self.wait_until(INITIAL_CONTEXT, true).await?;
        }
        self.contexts().await.map(|_| ())
    }

    /// Replaces the context `name` with an empty DCB context.
    ///
    /// Every scenario runs on a DCB context, the aggregate ones through the aggregate API, so
    /// that targets are compared on the kind of context Lamport has.
    pub(crate) async fn fresh_context(&self, name: &str) -> Result<(), Error> {
        self.delete_context(name).await?;
        let body = serde_json::json!({
            "context": name,
            "dcbContext": true,
            "replicationGroup": name,
            "roles": [{ "node": self.target.node, "role": "PRIMARY" }],
        });
        let request = self.http.post(format!("{}/v1/context", self.target.http)).json(&body);
        self.authorized(request).send().await?.error_for_status()?;
        self.wait_until(name, true).await?;
        // A context is listed slightly before it serves calls on every target.
        tokio::time::sleep(Duration::from_secs(1)).await;
        Ok(())
    }

    /// Deletes the context `name` if it exists.
    pub(crate) async fn delete_context(&self, name: &str) -> Result<(), Error> {
        if self.contexts().await?.iter().any(|existing| existing == name) {
            let request = self.http.delete(format!("{}/v1/context/{name}", self.target.http));
            self.authorized(request).send().await?.error_for_status()?;
            self.wait_until(name, false).await?;
        }
        Ok(())
    }

    /// Opens `count` connections for calls on `context`, spread over the target's nodes.
    pub(crate) async fn connect(&self, context: &str, count: usize) -> Result<Vec<Connection>, Error> {
        let scope = Scope {
            context: MetadataValue::try_from(context)
                .map_err(|error| Error::Context(format!("{context} is not a valid context name: {error}")))?,
            token: match &self.target.token {
                Some(token) => Some(
                    MetadataValue::try_from(token.as_str())
                        .map_err(|error| Error::Context(format!("the token is not a valid header value: {error}")))?,
                ),
                None => None,
            },
        };
        let mut connections = Vec::with_capacity(count);
        for index in 0..count.max(1) {
            let address = &self.target.grpc[index % self.target.grpc.len()];
            let channel = Endpoint::from_shared(address.clone())?
                .tcp_nodelay(true)
                .connect()
                .await?;
            connections.push(InterceptedService::new(channel, scope.clone()));
        }
        Ok(connections)
    }
}
