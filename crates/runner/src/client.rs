//! Typed HTTP client for FerrisBuild's `/api/sandboxes` API.

use std::collections::BTreeMap;
use std::fmt;
use std::pin::Pin;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{Stream, StreamExt};
use reqwest::{header, Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::auth::{Auth, TokenSource};
use crate::cancel::CancelToken;
use crate::executor::{ATTEMPTS, ATTEMPT_WAITS};

/// How much longer than its run timeout a run's pod lives when no explicit TTL
/// is set: Kubernetes counts the TTL from node scheduling, image pull included.
pub const TTL_SLACK: Duration = Duration::from_secs(600);

const DEFAULT_POLL: Duration = Duration::from_secs(5);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_FULL_BACKOFF: (Duration, Duration) =
    (Duration::from_secs(10), Duration::from_secs(120));
const DEFAULT_OUTAGE_BACKOFF: (Duration, Duration) =
    (Duration::from_secs(1), Duration::from_secs(15));
const DEFAULT_OUTAGE: Duration = Duration::from_secs(120);
const DEFAULT_STOPPING: Duration = Duration::from_secs(60);

/// Requested CPU and memory for a run sandbox, bounded by its pool on the server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunResources {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
}

/// Typed body of `POST /api/sandboxes`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRequest {
    pub job: String,
    pub repo: String,
    #[serde(rename = "ref")]
    pub git_ref: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<RunResources>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: BTreeMap<String, String>,
}

impl fmt::Debug for RunRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted: BTreeMap<&str, &str> = self
            .secrets
            .keys()
            .map(|k| (k.as_str(), "[REDACTED]"))
            .collect();
        f.debug_struct("RunRequest")
            .field("job", &self.job)
            .field("repo", &self.repo)
            .field("git_ref", &self.git_ref)
            .field("run_id", &self.run_id)
            .field("ttl_secs", &self.ttl_secs)
            .field("command", &self.command)
            .field("git_url", &self.git_url)
            .field("pool", &self.pool)
            .field("resources", &self.resources)
            .field("env", &self.env)
            .field("secrets", &redacted)
            .finish()
    }
}

fn deserialize_present_option<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::deserialize(deserializer)?))
}

#[derive(Deserialize)]
struct RawSandboxInfo {
    #[serde(default)]
    id: String,
    #[serde(default)]
    state: String,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    node: Option<String>,
    #[serde(default)]
    job: String,
    #[serde(default, rename = "ref")]
    git_ref: String,
    #[serde(default)]
    run_id: String,
    #[serde(default)]
    owner: String,
    #[serde(default)]
    expires_at: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    cause: Option<String>,
    #[serde(default)]
    run: bool,
    #[serde(default)]
    exit_code: Option<i32>,
    #[serde(default, deserialize_with = "deserialize_present_option")]
    started_at: Option<Option<String>>,
    #[serde(default)]
    finished_at: Option<String>,
    #[serde(default)]
    pool: Option<String>,
}

/// Typed representation of a sandbox returned by `/api/sandboxes`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "RawSandboxInfo")]
pub struct SandboxInfo {
    pub id: String,
    pub state: String,
    pub endpoint: Option<String>,
    pub node: Option<String>,
    pub job: String,
    pub git_ref: String,
    pub run_id: String,
    pub owner: String,
    pub expires_at: Option<String>,
    pub reason: Option<String>,
    pub cause: Option<String>,
    pub run: bool,
    pub exit_code: Option<i32>,
    pub started_at: Option<String>,
    pub(crate) started_at_known: bool,
    pub finished_at: Option<String>,
    pub pool: Option<String>,
}

impl From<RawSandboxInfo> for SandboxInfo {
    fn from(raw: RawSandboxInfo) -> Self {
        let (started_at_known, started_at) = match raw.started_at {
            Some(value) => (true, value),
            None => (false, None),
        };
        Self {
            id: raw.id,
            state: raw.state,
            endpoint: raw.endpoint,
            node: raw.node,
            job: raw.job,
            git_ref: raw.git_ref,
            run_id: raw.run_id,
            owner: raw.owner,
            expires_at: raw.expires_at,
            reason: raw.reason,
            cause: raw.cause,
            run: raw.run,
            exit_code: raw.exit_code,
            started_at,
            started_at_known,
            finished_at: raw.finished_at,
            pool: raw.pool,
        }
    }
}

/// Configuration for [`SandboxClient`], including injectable retry/poll timings
/// for deterministic tests.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub api: String,
    pub auth: Auth,
    pub max_runs: usize,
    pub request_timeout: Duration,
    pub poll: Duration,
    pub full_backoff: (Duration, Duration),
    pub outage_backoff: (Duration, Duration),
    pub outage: Duration,
    pub stopping: Duration,
    pub attempt_waits: [Duration; ATTEMPTS as usize - 1],
}

impl ClientConfig {
    /// Production defaults targeting `api` with `auth`.
    pub fn new(api: impl Into<String>, auth: Auth) -> Self {
        Self {
            api: api.into(),
            auth,
            max_runs: 4,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            poll: DEFAULT_POLL,
            full_backoff: DEFAULT_FULL_BACKOFF,
            outage_backoff: DEFAULT_OUTAGE_BACKOFF,
            outage: DEFAULT_OUTAGE,
            stopping: DEFAULT_STOPPING,
            attempt_waits: ATTEMPT_WAITS,
        }
    }
}

/// Outcome of a cancellable `POST /api/sandboxes` wait loop.
pub(crate) enum CreateOutcome {
    Created(String),
    Cancelled,
}

/// Outcome of a cancellable `GET /api/sandboxes/{id}` call.
pub(crate) enum GetOutcome {
    Found(Box<SandboxInfo>),
    NotFound,
    Cancelled,
}

/// Outcome of a cancellable `GET /api/sandboxes?run_id=` lookup.
pub(crate) enum ExistingOutcome {
    Resolved(Option<String>),
    Cancelled,
}

/// Incremental log snapshot returned by `GET /api/sandboxes/{id}/log?offset=...`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogChunk {
    pub content: Bytes,
    pub next_offset: u64,
    pub truncated: bool,
    pub state: String,
}

/// Live byte stream returned by [`SandboxClient::follow_log`].
pub type LogStream = Pin<Box<dyn Stream<Item = anyhow::Result<Bytes>> + Send>>;
/// Client for FerrisBuild's `/api/sandboxes` HTTP API with concurrency control,
/// `429`/outage backoff, live log streaming, and authentication.
pub struct SandboxClient {
    http: reqwest::Client,
    stream_http: reqwest::Client,
    api: String,
    tokens: TokenSource,
    runs: Semaphore,
    full_backoff: (Duration, Duration),
    outage_backoff: (Duration, Duration),
    outage: Duration,
    stopping: Duration,
    poll: Duration,
    attempt_waits: [Duration; ATTEMPTS as usize - 1],
}

struct Outage<'a> {
    client: &'a SandboxClient,
    since: Instant,
    wait: Duration,
}

impl Outage<'_> {
    async fn wait(&mut self, failure: anyhow::Error, cancel: &CancelToken) -> anyhow::Result<bool> {
        if self.since.elapsed() + self.wait > self.client.outage {
            return Err(failure);
        }
        tracing::warn!("{failure:#}, trying again in {:?}", self.wait);
        if sleep_or_cancel(self.wait, cancel).await {
            return Ok(true);
        }
        self.wait = (self.wait * 2).min(self.client.outage_backoff.1);
        Ok(false)
    }
}

/// Sleeps for `duration` unless `cancel` triggers first; returns `true` when
/// cancelled.
pub(crate) async fn sleep_or_cancel(duration: Duration, cancel: &CancelToken) -> bool {
    if cancel.is_cancelled() {
        return true;
    }
    tokio::select! {
        biased;
        () = cancel.cancelled() => true,
        () = tokio::time::sleep(duration) => false,
    }
}

fn transient(status: StatusCode) -> bool {
    status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS
}

fn parse_retry_after(headers: &header::HeaderMap) -> Option<Duration> {
    headers
        .get(header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

fn encode_query_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

impl SandboxClient {
    pub fn new(config: ClientConfig) -> anyhow::Result<Self> {
        let http = rbe_tls_roots::http_client_builder()
            .timeout(config.request_timeout)
            .build()?;
        let stream_http = rbe_tls_roots::http_client_builder()
            .connect_timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            http,
            stream_http,
            api: config.api.trim_end_matches('/').to_string(),
            tokens: TokenSource::new(config.auth),
            runs: Semaphore::new(config.max_runs.max(1)),
            full_backoff: config.full_backoff,
            outage_backoff: config.outage_backoff,
            outage: config.outage,
            stopping: config.stopping,
            poll: config.poll,
            attempt_waits: config.attempt_waits,
        })
    }

    pub(crate) fn poll_interval(&self) -> Duration {
        self.poll
    }

    pub(crate) fn stopping_grace(&self) -> Duration {
        self.stopping
    }

    pub(crate) fn attempt_waits(&self) -> [Duration; ATTEMPTS as usize - 1] {
        self.attempt_waits
    }

    /// Acquires one concurrency permit from this client's run semaphore.
    pub async fn permit(&self) -> SemaphorePermit<'_> {
        self.runs
            .acquire()
            .await
            .expect("the run semaphore is never closed")
    }

    /// Acquires one concurrency permit unless `cancel` triggers first.
    pub(crate) async fn permit_or_cancel(
        &self,
        cancel: &CancelToken,
    ) -> Option<SemaphorePermit<'_>> {
        if cancel.is_cancelled() {
            return None;
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => None,
            permit = self.permit() => Some(permit),
        }
    }

    /// Creates a sandbox for `request`, retrying `429` until `deadline` and
    /// checking [`Self::existing`] after transient outages so lost responses do
    /// not duplicate pods.
    pub async fn create(&self, request: &RunRequest, deadline: Instant) -> anyhow::Result<String> {
        let never = CancelToken::new();
        match self.create_cancellable(request, deadline, &never).await? {
            CreateOutcome::Created(id) => Ok(id),
            CreateOutcome::Cancelled => anyhow::bail!("sandbox creation cancelled"),
        }
    }

    pub(crate) async fn create_cancellable(
        &self,
        request: &RunRequest,
        deadline: Instant,
        cancel: &CancelToken,
    ) -> anyhow::Result<CreateOutcome> {
        let (mut wait, longest) = self.full_backoff;
        let mut outage = None;
        let payload = serde_json::to_vec(request)?;
        loop {
            if cancel.is_cancelled() {
                return Ok(CreateOutcome::Cancelled);
            }
            let answer = self
                .call_raw(Method::POST, "/api/sandboxes", Some(payload.clone()))
                .await
                .and_then(|(status, headers, body)| {
                    anyhow::ensure!(
                        !status.is_server_error(),
                        "POST /api/sandboxes: {status} {body}"
                    );
                    Ok((status, headers, body))
                });
            let (status, headers, created) = match answer {
                Ok(answer) => answer,
                Err(e) => {
                    if outage
                        .get_or_insert_with(|| self.outage())
                        .wait(e, cancel)
                        .await?
                    {
                        return Ok(CreateOutcome::Cancelled);
                    }
                    match self.existing_cancellable(&request.run_id, cancel).await? {
                        ExistingOutcome::Resolved(Some(id)) => {
                            return Ok(CreateOutcome::Created(id));
                        }
                        ExistingOutcome::Resolved(None) => {}
                        ExistingOutcome::Cancelled => return Ok(CreateOutcome::Cancelled),
                    }
                    continue;
                }
            };
            outage = None;
            if status == StatusCode::TOO_MANY_REQUESTS {
                let delay = parse_retry_after(&headers)
                    .map(|hint| hint.min(longest).max(wait))
                    .unwrap_or(wait);
                if Instant::now() + delay < deadline {
                    if sleep_or_cancel(delay, cancel).await {
                        return Ok(CreateOutcome::Cancelled);
                    }
                    wait = (wait * 2).min(longest);
                    continue;
                }
            }
            anyhow::ensure!(
                status == StatusCode::CREATED,
                "POST /api/sandboxes: {status} {created}"
            );
            let id = created["id"]
                .as_str()
                .map(String::from)
                .ok_or_else(|| anyhow::anyhow!("POST /api/sandboxes answered no id"))?;
            return Ok(CreateOutcome::Created(id));
        }
    }

    /// Reads the sandbox `id`, returning `Ok(None)` when the server answers
    /// `404 Not Found`.
    pub async fn get(&self, id: &str) -> anyhow::Result<Option<SandboxInfo>> {
        let never = CancelToken::new();
        match self.get_cancellable(id, &never).await? {
            GetOutcome::Found(info) => Ok(Some(*info)),
            GetOutcome::NotFound => Ok(None),
            GetOutcome::Cancelled => anyhow::bail!("GET sandbox {id} cancelled"),
        }
    }

    pub(crate) async fn get_cancellable(
        &self,
        id: &str,
        cancel: &CancelToken,
    ) -> anyhow::Result<GetOutcome> {
        let Some((status, body)) = self
            .get_json_cancellable(&format!("/api/sandboxes/{id}"), cancel)
            .await?
        else {
            return Ok(GetOutcome::Cancelled);
        };
        if status == StatusCode::NOT_FOUND {
            return Ok(GetOutcome::NotFound);
        }
        anyhow::ensure!(status == StatusCode::OK, "GET sandbox {id}: {status}");
        Ok(GetOutcome::Found(Box::new(serde_json::from_value(body)?)))
    }

    /// Lists sandboxes visible to this client, optionally filtered by `run_id`.
    pub async fn list(&self, run_id: Option<&str>) -> anyhow::Result<Vec<SandboxInfo>> {
        let never = CancelToken::new();
        self.list_cancellable(run_id, &never)
            .await?
            .ok_or_else(|| anyhow::anyhow!("GET /api/sandboxes cancelled"))
    }

    async fn list_cancellable(
        &self,
        run_id: Option<&str>,
        cancel: &CancelToken,
    ) -> anyhow::Result<Option<Vec<SandboxInfo>>> {
        let path = match run_id {
            Some(run) => format!("/api/sandboxes?run_id={run}"),
            None => "/api/sandboxes".to_string(),
        };
        let Some((status, body)) = self.get_json_cancellable(&path, cancel).await? else {
            return Ok(None);
        };
        anyhow::ensure!(status == StatusCode::OK, "GET {path}: {status}");
        Ok(Some(serde_json::from_value(body)?))
    }

    /// Returns the best sandbox already started for `run_id` (an active one
    /// before an ended one, breaking ties by latest `expires_at`).
    pub async fn existing(&self, run_id: &str) -> anyhow::Result<Option<String>> {
        let never = CancelToken::new();
        match self.existing_cancellable(run_id, &never).await? {
            ExistingOutcome::Resolved(id) => Ok(id),
            ExistingOutcome::Cancelled => {
                anyhow::bail!("GET /api/sandboxes?run_id={run_id} cancelled")
            }
        }
    }

    pub(crate) async fn existing_cancellable(
        &self,
        run_id: &str,
        cancel: &CancelToken,
    ) -> anyhow::Result<ExistingOutcome> {
        let Some(listed) = self.list_cancellable(Some(run_id), cancel).await? else {
            return Ok(ExistingOutcome::Cancelled);
        };
        let best = listed
            .into_iter()
            .max_by_key(|sandbox| {
                let ended = matches!(sandbox.state.as_str(), "stopping" | "succeeded" | "failed");
                (!ended, sandbox.expires_at.clone().unwrap_or_default())
            })
            .map(|sandbox| sandbox.id);
        Ok(ExistingOutcome::Resolved(best))
    }

    /// Deletes sandbox `id`, treating `404 Not Found` as already deleted.
    pub async fn delete(&self, id: &str) -> anyhow::Result<()> {
        let (status, _, body) = self
            .call_raw(Method::DELETE, &format!("/api/sandboxes/{id}"), None)
            .await?;
        if status.is_success() || status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        anyhow::bail!("DELETE sandbox {id}: {status} {body}");
    }

    /// Fetches the last `lines` lines of sandbox `id`'s log snapshot.
    pub async fn log_tail(&self, id: &str, lines: usize) -> anyhow::Result<String> {
        let response = self
            .tokens
            .send(
                &self.http,
                self.http
                    .get(format!("{}/api/sandboxes/{id}/log", self.api)),
            )
            .await?;
        anyhow::ensure!(
            response.status().is_success(),
            "GET log: {}",
            response.status()
        );
        let text = response.text().await?;
        let all: Vec<&str> = text.lines().collect();
        Ok(all[all.len().saturating_sub(lines)..].join("\n"))
    }

    /// Reads an incremental log slice starting at `offset` via
    /// `GET /api/sandboxes/{id}/log?offset={offset}`.
    pub async fn log_chunk(&self, id: &str, offset: u64) -> anyhow::Result<LogChunk> {
        let path = format!("/api/sandboxes/{id}/log?offset={offset}");
        let never = CancelToken::new();
        let mut outage = self.outage();
        loop {
            let response = match self
                .tokens
                .send(&self.http, self.http.get(format!("{}{path}", self.api)))
                .await
            {
                Ok(resp) if transient(resp.status()) => {
                    outage
                        .wait(anyhow::anyhow!("GET {path}: {}", resp.status()), &never)
                        .await?;
                    continue;
                }
                Ok(resp) => resp,
                Err(e) => {
                    outage.wait(e, &never).await?;
                    continue;
                }
            };
            anyhow::ensure!(
                response.status() == StatusCode::OK,
                "GET {path}: {}",
                response.status()
            );
            let headers = response.headers().clone();
            let content = response.bytes().await?;
            let next_offset = headers
                .get("x-log-offset")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(offset.saturating_add(content.len() as u64));
            let truncated = headers
                .get("x-log-truncated")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v == "true");
            let state = headers
                .get("x-sandbox-state")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            return Ok(LogChunk {
                content,
                next_offset,
                truncated,
                state,
            });
        }
    }

    /// Opens a live log stream (`GET /api/sandboxes/{id}/log?follow=true`),
    /// retrying `409 Conflict` while the container is still `Pending`.
    pub async fn follow_log(
        &self,
        id: &str,
        since_time: Option<&str>,
        timestamps: bool,
    ) -> anyhow::Result<LogStream> {
        let never = CancelToken::new();
        self.follow_log_cancellable(id, since_time, timestamps, &never)
            .await?
            .ok_or_else(|| anyhow::anyhow!("GET /api/sandboxes/{id}/log follow cancelled"))
    }

    /// Like [`Self::follow_log`], returning `Ok(None)` if `cancel` triggers
    /// before the stream opens.
    pub async fn follow_log_cancellable(
        &self,
        id: &str,
        since_time: Option<&str>,
        timestamps: bool,
        cancel: &CancelToken,
    ) -> anyhow::Result<Option<LogStream>> {
        let mut path = format!("/api/sandboxes/{id}/log?follow=true");
        if timestamps {
            path.push_str("&timestamps=true");
        }
        if let Some(since) = since_time {
            path.push_str("&since_time=");
            path.push_str(&encode_query_component(since));
        }
        let mut outage = self.outage();
        loop {
            if cancel.is_cancelled() {
                return Ok(None);
            }
            let request = self.stream_http.get(format!("{}{path}", self.api));
            let response = tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(None),
                res = self.tokens.send(&self.stream_http, request) => res,
            };
            let response = match response {
                Ok(resp) => resp,
                Err(e) => {
                    if outage.wait(e, cancel).await? {
                        return Ok(None);
                    }
                    continue;
                }
            };
            match response.status() {
                StatusCode::OK => {
                    let stream = response
                        .bytes_stream()
                        .map(|chunk| chunk.map_err(anyhow::Error::from));
                    return Ok(Some(Box::pin(stream)));
                }
                StatusCode::CONFLICT => {
                    outage = self.outage();
                    let delay = parse_retry_after(response.headers()).unwrap_or(self.poll);
                    if sleep_or_cancel(delay, cancel).await {
                        return Ok(None);
                    }
                }
                status if transient(status) => {
                    if outage
                        .wait(anyhow::anyhow!("GET {path}: {status}"), cancel)
                        .await?
                    {
                        return Ok(None);
                    }
                }
                status => {
                    anyhow::bail!("GET {path}: {status}");
                }
            }
        }
    }

    fn outage(&self) -> Outage<'_> {
        Outage {
            client: self,
            since: Instant::now(),
            wait: self.outage_backoff.0,
        }
    }

    async fn get_json_cancellable(
        &self,
        path: &str,
        cancel: &CancelToken,
    ) -> anyhow::Result<Option<(StatusCode, Value)>> {
        let mut outage = self.outage();
        loop {
            if cancel.is_cancelled() {
                return Ok(None);
            }
            match self.call_raw(Method::GET, path, None).await {
                Ok((status, _, body)) if transient(status) => {
                    if outage
                        .wait(anyhow::anyhow!("GET {path}: {status} {body}"), cancel)
                        .await?
                    {
                        return Ok(None);
                    }
                }
                Ok((status, _, body)) => return Ok(Some((status, body))),
                Err(e) => {
                    if outage.wait(e, cancel).await? {
                        return Ok(None);
                    }
                }
            }
        }
    }

    async fn call_raw(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> anyhow::Result<(StatusCode, header::HeaderMap, Value)> {
        let mut request = self.http.request(method, format!("{}{path}", self.api));
        if let Some(body) = body {
            request = request
                .header(header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        let response = self.tokens.send(&self.http, request).await?;
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response.bytes().await.unwrap_or_default();
        let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| {
            let text = String::from_utf8_lossy(&bytes);
            if text.trim().is_empty() {
                Value::Null
            } else {
                Value::String(text.into_owned())
            }
        });
        Ok((status, headers, parsed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use serde_json::json;

    fn sample_request(run_id: &str) -> RunRequest {
        RunRequest {
            job: "quality:test".into(),
            repo: "https://git.example.com/acme/repo".into(),
            git_ref: "main".into(),
            run_id: run_id.into(),
            ttl_secs: Some(600),
            command: Some(vec!["bazel".into(), "test".into()]),
            git_url: None,
            pool: Some("default".into()),
            resources: Some(RunResources {
                cpu: Some("2".into()),
                memory: Some("4Gi".into()),
            }),
            env: BTreeMap::from([("CI".into(), "1".into())]),
            secrets: BTreeMap::from([("SECRET_TOKEN".into(), "top-secret".into())]),
        }
    }

    #[test]
    fn run_request_debug_redacts_secrets() {
        let req = sample_request("run-1");
        let rendered = format!("{req:?}");
        assert!(rendered.contains("SECRET_TOKEN"));
        assert!(rendered.contains("[REDACTED]"));
        assert!(!rendered.contains("top-secret"));
    }

    #[test]
    fn sandbox_info_distinguishes_absent_from_null_started_at() {
        let absent: SandboxInfo =
            serde_json::from_value(json!({"state": "failed", "cause": "evicted"})).unwrap();
        assert!(!absent.started_at_known);
        assert_eq!(absent.started_at, None);

        let null_started: SandboxInfo = serde_json::from_value(json!({
            "state": "failed",
            "cause": "evicted",
            "started_at": null
        }))
        .unwrap();
        assert!(null_started.started_at_known);
        assert_eq!(null_started.started_at, None);

        let started: SandboxInfo = serde_json::from_value(json!({
            "state": "failed",
            "cause": "evicted",
            "started_at": "2026-12-08T10:00:00Z"
        }))
        .unwrap();
        assert!(started.started_at_known);
        assert_eq!(started.started_at.as_deref(), Some("2026-12-08T10:00:00Z"));
    }

    #[tokio::test]
    async fn bearer_auth_sends_token_and_client_credentials_refreshes_once_on_401() {
        let token_calls = Arc::new(AtomicUsize::new(0));
        let api_calls = Arc::new(AtomicUsize::new(0));

        let tc = token_calls.clone();
        let ac = api_calls.clone();
        let app = Router::new()
            .route(
                "/token",
                post(move || {
                    let tc = tc.clone();
                    async move {
                        let n = tc.fetch_add(1, Ordering::SeqCst) + 1;
                        Json(json!({"access_token": format!("tok-{n}"), "expires_in": 300}))
                    }
                }),
            )
            .route(
                "/api/sandboxes",
                get(move |headers: HeaderMap| {
                    let ac = ac.clone();
                    async move {
                        let auth = headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        ac.fetch_add(1, Ordering::SeqCst);
                        if auth == "Bearer static-tok" || auth == "Bearer tok-2" {
                            (StatusCode::OK, Json(json!([])))
                        } else {
                            (StatusCode::UNAUTHORIZED, Json(json!({"error": "expired"})))
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let bearer_client =
            SandboxClient::new(ClientConfig::new(&base, Auth::Bearer("static-tok".into())))
                .unwrap();
        assert!(bearer_client.list(None).await.unwrap().is_empty());

        let oidc_client = SandboxClient::new(ClientConfig::new(
            &base,
            Auth::ClientCredentials {
                token_url: format!("{base}/token"),
                client_id: "runner".into(),
                client_secret: "secret".into(),
            },
        ))
        .unwrap();
        assert!(oidc_client.list(None).await.unwrap().is_empty());
        assert_eq!(token_calls.load(Ordering::SeqCst), 2);
        assert!(oidc_client.list(None).await.unwrap().is_empty());
        assert_eq!(token_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn create_retries_429_and_recovers_from_lost_create_via_existing() {
        #[derive(Default)]
        struct FakeApi {
            posts: AtomicUsize,
            created_after_outage: std::sync::Mutex<Option<String>>,
        }
        let state = Arc::new(FakeApi::default());
        let app = Router::new()
            .route(
                "/api/sandboxes",
                post(
                    |State(state): State<Arc<FakeApi>>, Json(body): Json<Value>| async move {
                        let n = state.posts.fetch_add(1, Ordering::SeqCst);
                        match n {
                            0 => (
                                StatusCode::TOO_MANY_REQUESTS,
                                [(header::RETRY_AFTER, "0")],
                                Json(json!({"error": "full", "scope": "global", "limit": 1})),
                            ),
                            1 => {
                                *state.created_after_outage.lock().unwrap() =
                                    Some(body["run_id"].as_str().unwrap().to_string());
                                (
                                    StatusCode::BAD_GATEWAY,
                                    [(header::RETRY_AFTER, "0")],
                                    Json(json!({"error": "upstream reset"})),
                                )
                            }
                            _ => (
                                StatusCode::CREATED,
                                [(header::RETRY_AFTER, "0")],
                                Json(json!({"id": "sb-unexpected"})),
                            ),
                        }
                    },
                )
                .get(|State(state): State<Arc<FakeApi>>| async move {
                    let items: Vec<Value> = state
                        .created_after_outage
                        .lock()
                        .unwrap()
                        .iter()
                        .map(|run_id| {
                            json!({
                                "id": "sb-recovered",
                                "state": "warming",
                                "run_id": run_id,
                                "expires_at": "2026-12-09T05:00:00Z"
                            })
                        })
                        .collect();
                    Json(json!(items))
                }),
            )
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut cfg = ClientConfig::new(base, Auth::None);
        cfg.full_backoff = (Duration::from_millis(5), Duration::from_millis(20));
        cfg.outage_backoff = (Duration::from_millis(5), Duration::from_millis(20));
        cfg.outage = Duration::from_secs(2);
        let client = SandboxClient::new(cfg).unwrap();

        let id = client
            .create(
                &sample_request("run-recover"),
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(id, "sb-recovered");
        assert_eq!(state.posts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn create_cancellable_stops_during_existing_outage_and_preserves_plain_text_errors() {
        let app = Router::new().route(
            "/api/sandboxes",
            post(|Json(body): Json<Value>| async move {
                if body["run_id"].as_str() == Some("run-bad-pool") {
                    (StatusCode::BAD_REQUEST, "unknown sandbox pool")
                } else {
                    (StatusCode::BAD_GATEWAY, "temporary post outage")
                }
            })
            .get(|| async { (StatusCode::BAD_GATEWAY, "temporary list outage") }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut cfg = ClientConfig::new(base, Auth::None);
        cfg.outage_backoff = (Duration::from_millis(20), Duration::from_secs(5));
        cfg.outage = Duration::from_secs(30);
        let client = SandboxClient::new(cfg).unwrap();

        let err = client
            .create(
                &sample_request("run-bad-pool"),
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unknown sandbox pool"),
            "unexpected error: {err:#}"
        );

        let cancel = CancelToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            trigger.cancel();
        });
        let started = Instant::now();
        let outcome = client
            .create_cancellable(
                &sample_request("run-outage"),
                Instant::now() + Duration::from_secs(30),
                &cancel,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, CreateOutcome::Cancelled));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "create_cancellable blocked during outage: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn log_chunk_and_follow_log_handle_offsets_409_retry_and_since_time() {
        use axum::body::Body;
        use axum::extract::Query;
        use std::collections::HashMap;
        use std::sync::Mutex;

        let follow_attempts = Arc::new(AtomicUsize::new(0));
        let seen_queries = Arc::new(Mutex::new(Vec::<HashMap<String, String>>::new()));

        let fa = follow_attempts.clone();
        let sq = seen_queries.clone();
        let app = Router::new().route(
            "/api/sandboxes/{id}/log",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let fa = fa.clone();
                let sq = sq.clone();
                async move {
                    sq.lock().unwrap().push(params.clone());
                    if params.get("follow").map(String::as_str) == Some("true") {
                        let n = fa.fetch_add(1, Ordering::SeqCst);
                        if n < 2 {
                            return (
                                StatusCode::CONFLICT,
                                [
                                    (header::RETRY_AFTER, "0".to_string()),
                                    (header::CONTENT_TYPE, "application/json".to_string()),
                                ],
                                Body::from(
                                    r#"{"error":"container has not started yet","state":"pending"}"#,
                                ),
                            );
                        }
                        let stream = futures::stream::iter([
                            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"chunk-1\n")),
                            Ok(Bytes::from_static(b"chunk-2\n")),
                        ]);
                        return (
                            StatusCode::OK,
                            [
                                (header::CACHE_CONTROL, "no-cache".to_string()),
                                (
                                    header::CONTENT_TYPE,
                                    "text/plain; charset=utf-8".to_string(),
                                ),
                            ],
                            Body::from_stream(stream),
                        );
                    }
                    let offset: usize = params
                        .get("offset")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    let full = b"hello world\n";
                    let slice = if offset <= full.len() {
                        &full[offset..]
                    } else {
                        b""
                    };
                    (
                        StatusCode::OK,
                        [
                            (
                                header::HeaderName::from_static("x-log-offset"),
                                full.len().to_string(),
                            ),
                            (
                                header::HeaderName::from_static("x-log-truncated"),
                                if offset > full.len() { "true" } else { "false" }.to_string(),
                            ),
                        ],
                        Body::from(slice.to_vec()),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut cfg = ClientConfig::new(base, Auth::None);
        cfg.poll = Duration::from_millis(5);
        let client = SandboxClient::new(cfg).unwrap();

        let chunk = client.log_chunk("sb-1", 6).await.unwrap();
        assert_eq!(&chunk.content[..], b"world\n");
        assert_eq!(chunk.next_offset, 12);
        assert!(!chunk.truncated);

        let rotated = client.log_chunk("sb-1", 99).await.unwrap();
        assert!(rotated.content.is_empty());
        assert!(rotated.truncated);

        let mut stream = client
            .follow_log("sb-1", Some("2026-12-08T10:00:00+02:00"), true)
            .await
            .unwrap();
        let mut collected = Vec::new();
        while let Some(item) = stream.next().await {
            collected.extend_from_slice(&item.unwrap());
        }
        assert_eq!(collected, b"chunk-1\nchunk-2\n");
        assert_eq!(follow_attempts.load(Ordering::SeqCst), 3);

        let queries = seen_queries.lock().unwrap();
        let last = queries.last().unwrap();
        assert_eq!(last.get("follow").map(String::as_str), Some("true"));
        assert_eq!(last.get("timestamps").map(String::as_str), Some("true"));
        assert_eq!(
            last.get("since_time").map(String::as_str),
            Some("2026-12-08T10:00:00+02:00")
        );
    }
}
