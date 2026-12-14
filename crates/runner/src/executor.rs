//! Forge-agnostic run orchestration: attempts, restart adoption, retry
//! policies, concurrency permits, and cooperative cancellation.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::Deserialize;

use crate::cancel::CancelToken;
use crate::client::{
    sleep_or_cancel, CreateOutcome, ExistingOutcome, GetOutcome, RunRequest, RunResources,
    SandboxClient, SandboxInfo, TTL_SLACK,
};
use crate::masker::SecretMasker;

/// How many times a run is attempted at most.
pub const ATTEMPTS: u32 = 3;
/// Default waits before the second attempt and the third.
pub const ATTEMPT_WAITS: [Duration; ATTEMPTS as usize - 1] =
    [Duration::from_secs(15), Duration::from_secs(60)];
/// Maximum Kubernetes label value length.
const MAX_LABEL: usize = 63;
/// Lines of a failed run's log retained in [`Outcome::Failed::log_tail`].
const LOG_TAIL_LINES: usize = 40;

/// Which interrupted attempts of a run start again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Retry {
    /// Retry any infrastructure interruption (`evicted`, `node_lost`, `lost`).
    #[default]
    Infra,
    /// Retry only when the container had not started yet.
    BeforeStart,
    /// Never retry interrupted attempts.
    Never,
}

impl Retry {
    fn covers(self, interruption: &Interruption) -> bool {
        match self {
            Self::Infra => true,
            Self::BeforeStart => !interruption.started,
            Self::Never => false,
        }
    }
}

/// How a run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Passed,
    Failed {
        exit_code: Option<i32>,
        reason: Option<String>,
        log_tail: String,
    },
    /// The run could not start or finish (API refusal, queue/run timeout, etc.).
    Error(String),
    /// The cluster took its last attempt away.
    Interrupted,
    /// Cooperatively cancelled by [`CancelToken`] or a `DELETE` on the sandbox.
    Cancelled,
}

/// What took an attempt of a run away.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interruption {
    /// `evicted`, `node_lost`, or `lost` (pod disappeared without reporting cause).
    pub cause: String,
    /// Whether its container may have started executing.
    pub started: bool,
    pub node: Option<String>,
}

impl Interruption {
    fn of(sandbox: &SandboxInfo) -> Option<Self> {
        let cause = sandbox.cause.as_deref()?;
        matches!(cause, "evicted" | "node_lost").then(|| Self {
            cause: cause.into(),
            started: sandbox.started_at.is_some() || !sandbox.started_at_known,
            node: sandbox.node.clone(),
        })
    }
}

impl fmt::Display for Interruption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let what = match self.cause.as_str() {
            "evicted" => "evicted",
            "node_lost" => "lost with its node, gone",
            _ => "gone",
        };
        match &self.node {
            Some(node) => write!(f, "{what} from `{node}`"),
            None => f.write_str(what),
        }
    }
}

/// An attempt the cluster interrupted and how long it lasted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interrupted {
    pub interruption: Interruption,
    pub lasted: Duration,
}

/// Final result of [`RunExecutor::run`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ended {
    pub outcome: Outcome,
    /// Attempt that ended the run, counted from 1.
    pub attempt: u32,
    /// Infrastructure interruptions observed before completion.
    pub interrupted: Vec<Interrupted>,
}

impl Ended {
    /// End of a run that finished on attempt 1 without interruptions.
    pub fn at_once(outcome: Outcome) -> Self {
        Self {
            outcome,
            attempt: 1,
            interrupted: Vec::new(),
        }
    }

    /// Human-readable summary of non-trivial outcomes and retries.
    pub fn detail(&self) -> String {
        let interruptions = self
            .interrupted
            .iter()
            .map(|i| {
                let lasted = u64::try_from(i.lasted.as_millis()).unwrap_or(u64::MAX);
                format!("{} after {}", i.interruption, elapsed(lasted))
            })
            .collect::<Vec<_>>()
            .join("; ");
        let known = if interruptions.is_empty() {
            String::new()
        } else {
            format!(": {interruptions}")
        };
        let which = match self.attempt {
            2 => "second",
            _ => "third",
        };
        let why = match &self.outcome {
            Outcome::Passed if self.attempt == 1 => return String::new(),
            Outcome::Passed => return format!("passed on the {which} attempt{known}"),
            Outcome::Cancelled => return "cancelled".into(),
            Outcome::Interrupted if self.attempt == 1 => {
                return format!("interrupted{known}, not retried")
            }
            Outcome::Interrupted => return format!("{} attempts interrupted{known}", self.attempt),
            Outcome::Failed {
                exit_code: Some(code),
                ..
            } => format!("exit {code}"),
            Outcome::Failed {
                reason: Some(reason),
                ..
            } => reason.clone(),
            Outcome::Failed { .. } => "failed".into(),
            Outcome::Error(e) => e.clone(),
        };
        match self.attempt {
            1 => why,
            _ => format!("{why}, on the {which} attempt{known}"),
        }
    }
}

/// Compact elapsed duration format (`45s`, `3m07s`).
pub fn elapsed(ms: u64) -> String {
    let seconds = ms / 1000;
    if seconds < 60 {
        format!("{seconds}s")
    } else {
        format!("{}m{:02}s", seconds / 60, seconds % 60)
    }
}

/// Queue and execution timeouts for a single attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    /// Time allowed before the pod leaves `pending` (quota backoff + scheduling).
    pub queue: Duration,
    /// Time allowed once the pod leaves `pending`.
    pub run: Duration,
}

/// Progress event emitted whenever a sandbox transitions state or reason.
#[derive(Debug, Clone, Copy)]
pub struct Progress<'a> {
    pub sandbox: &'a str,
    pub state: &'a str,
    pub reason: Option<&'a str>,
    pub node: Option<&'a str>,
    pub attempt: u32,
}

/// Observer receiving progress transitions and masked live log chunks during a run.
pub trait RunObserver: Send + Sync {
    fn on_progress(&self, _progress: &Progress<'_>) {}
    fn on_log_chunk(&self, _chunk: &[u8]) {}
    /// Whether [`RunExecutor`] should attach a live `follow=true` log stream
    /// to each attempt and forward masked chunks to [`Self::on_log_chunk`].
    fn wants_logs(&self) -> bool {
        false
    }
}

/// Observer that ignores every callback.
pub struct NoopObserver;

impl RunObserver for NoopObserver {}

/// Adapter wrapping a progress callback closure as a [`RunObserver`].
pub struct FnObserver<F>(pub F);

impl<F: Fn(&Progress<'_>) + Send + Sync> RunObserver for FnObserver<F> {
    fn on_progress(&self, progress: &Progress<'_>) {
        (self.0)(progress);
    }
}

/// Forge-agnostic specification of a single CI job run.
#[derive(Clone)]
pub struct RunSpec {
    pub name: String,
    pub suffix: String,
    pub job: String,
    pub repo: String,
    pub git_ref: String,
    pub git_url: Option<String>,
    pub command: Vec<String>,
    pub ttl_secs: Option<u64>,
    pub pool: Option<String>,
    pub resources: Option<RunResources>,
    pub env: BTreeMap<String, String>,
    pub secrets: BTreeMap<String, String>,
    pub retry: Retry,
}

impl fmt::Debug for RunSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted: BTreeMap<&str, &str> = self
            .secrets
            .keys()
            .map(|k| (k.as_str(), "[REDACTED]"))
            .collect();
        f.debug_struct("RunSpec")
            .field("name", &self.name)
            .field("suffix", &self.suffix)
            .field("job", &self.job)
            .field("repo", &self.repo)
            .field("git_ref", &self.git_ref)
            .field("git_url", &self.git_url)
            .field("command", &self.command)
            .field("ttl_secs", &self.ttl_secs)
            .field("pool", &self.pool)
            .field("resources", &self.resources)
            .field("env", &self.env)
            .field("secrets", &redacted)
            .field("retry", &self.retry)
            .finish()
    }
}

impl RunSpec {
    /// Deterministic Kubernetes label value (`run_id`) for `attempt` (1-based).
    pub fn id(&self, attempt: u32) -> String {
        match attempt {
            1 => label(&self.name, &self.suffix),
            n => label(&self.name, &format!("{}-a{n}", self.suffix)),
        }
    }

    /// Builds the [`RunRequest`] for `attempt`, defaulting TTL to
    /// `run_timeout + TTL_SLACK` when `ttl_secs` is unset.
    pub fn request(&self, attempt: u32, run_timeout: Duration) -> RunRequest {
        RunRequest {
            job: self.job.clone(),
            repo: self.repo.clone(),
            git_ref: self.git_ref.clone(),
            run_id: self.id(attempt),
            ttl_secs: Some(
                self.ttl_secs
                    .unwrap_or_else(|| (run_timeout + TTL_SLACK).as_secs()),
            ),
            command: Some(self.command.clone()),
            git_url: self.git_url.clone(),
            pool: self.pool.clone(),
            resources: self.resources.clone(),
            env: self.env.clone(),
            secrets: self.secrets.clone(),
        }
    }
}

/// Formats `name` + `suffix` as a valid Kubernetes label value (≤ 63 chars),
/// hashing `name` with FNV-1a when truncation or sanitization is needed so two
/// distinct names do not collide.
pub fn label(name: &str, suffix: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "-_.".contains(c);
    let whole = !name.is_empty()
        && name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name.chars().all(plain)
        && name.ends_with(|c: char| c.is_ascii_alphanumeric());
    if whole && name.len() + suffix.len() <= MAX_LABEL {
        return format!("{name}{suffix}");
    }
    let hash = format!("-{:08x}", fnv1a(name.as_bytes()));
    let max_kept = MAX_LABEL.saturating_sub(hash.len() + suffix.len());
    let mut kept: String = name
        .chars()
        .map(|c| if plain(c) { c } else { '-' })
        .take(max_kept)
        .collect();
    while kept.starts_with(|c: char| !c.is_ascii_alphanumeric()) {
        kept.remove(0);
    }
    while kept.ends_with(|c: char| !c.is_ascii_alphanumeric()) {
        kept.pop();
    }
    if kept.is_empty() {
        format!("{:08x}{suffix}", fnv1a(name.as_bytes()))
    } else {
        format!("{kept}{hash}{suffix}")
    }
}

fn fnv1a(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5, |hash, byte| {
        (hash ^ u32::from(*byte)).wrapping_mul(0x0100_0193)
    })
}

struct AttemptEnded {
    outcome: Outcome,
    interruption: Option<Interruption>,
}

impl AttemptEnded {
    fn terminal(outcome: Outcome) -> Self {
        Self {
            outcome,
            interruption: None,
        }
    }

    fn interrupted(interruption: Interruption) -> Self {
        Self {
            outcome: Outcome::Interrupted,
            interruption: Some(interruption),
        }
    }

    fn gone(last: Option<&SandboxInfo>) -> Self {
        let Some(last) = last else {
            return Self::interrupted(Interruption {
                cause: "lost".into(),
                started: true,
                node: None,
            });
        };
        match last.cause.as_deref() {
            Some("cancelled") => Self::terminal(Outcome::Cancelled),
            Some(cause) => match Interruption::of(last) {
                Some(interruption) => Self::interrupted(interruption),
                None => Self::terminal(Outcome::Error(cause.into())),
            },
            None => Self::interrupted(Interruption {
                cause: "lost".into(),
                started: true,
                node: last.node.clone(),
            }),
        }
    }
}

/// Orchestrates sandbox attempts over a [`SandboxClient`].
pub struct RunExecutor {
    client: SandboxClient,
}

impl RunExecutor {
    pub fn new(client: SandboxClient) -> Self {
        Self { client }
    }

    pub fn client(&self) -> &SandboxClient {
        &self.client
    }

    /// Executes `spec` to completion, handling restart adoption, semaphore
    /// permits, retry policies and cooperative cancellation.
    pub async fn run(
        &self,
        spec: &RunSpec,
        timeouts: Timeouts,
        cancel: CancelToken,
        observer: &dyn RunObserver,
    ) -> Ended {
        let mut ended = Ended::at_once(Outcome::Interrupted);
        ended.outcome = match self
            .attempts(spec, timeouts, &cancel, observer, &mut ended)
            .await
        {
            Ok(outcome) => outcome,
            Err(e) => Outcome::Error(format!("{e:#}")),
        };
        ended
    }

    async fn attempts(
        &self,
        spec: &RunSpec,
        timeouts: Timeouts,
        cancel: &CancelToken,
        observer: &dyn RunObserver,
        so_far: &mut Ended,
    ) -> anyhow::Result<Outcome> {
        let Some(mut permit) = self.client.permit_or_cancel(cancel).await else {
            return Ok(Outcome::Cancelled);
        };
        let Some((mut attempt, mut followed)) = self.latest(spec, cancel).await? else {
            return Ok(Outcome::Cancelled);
        };
        loop {
            if cancel.is_cancelled() {
                if let Some(id) = followed.take() {
                    let _ = self.client.delete(&id).await;
                }
                return Ok(Outcome::Cancelled);
            }
            so_far.attempt = attempt;
            let request = spec.request(attempt, timeouts.run);
            let asked = Instant::now();
            let ended = self
                .attempt(
                    &request,
                    attempt,
                    followed.take(),
                    timeouts,
                    cancel,
                    observer,
                )
                .await?;
            let Some(interruption) = ended.interruption else {
                return Ok(ended.outcome);
            };
            so_far.interrupted.push(Interrupted {
                interruption: interruption.clone(),
                lasted: asked.elapsed(),
            });
            if attempt >= ATTEMPTS || !spec.retry.covers(&interruption) {
                return Ok(ended.outcome);
            }
            drop(permit);
            let wait = self.client.attempt_waits()[attempt as usize - 1];
            tracing::warn!(
                "run {}: {interruption}, attempt {} in {wait:?}",
                spec.id(attempt),
                attempt + 1
            );
            attempt += 1;
            let reason = interruption.to_string();
            observer.on_progress(&Progress {
                sandbox: "",
                state: "retrying",
                reason: Some(&reason),
                node: interruption.node.as_deref(),
                attempt,
            });
            if sleep_or_cancel(wait, cancel).await {
                return Ok(Outcome::Cancelled);
            }
            let Some(next_permit) = self.client.permit_or_cancel(cancel).await else {
                return Ok(Outcome::Cancelled);
            };
            permit = next_permit;
        }
    }

    async fn attempt(
        &self,
        request: &RunRequest,
        number: u32,
        followed: Option<String>,
        timeouts: Timeouts,
        cancel: &CancelToken,
        observer: &dyn RunObserver,
    ) -> anyhow::Result<AttemptEnded> {
        let queued_until = Instant::now() + timeouts.queue;
        let mut runs_until = None;
        let id = match followed {
            Some(id) => id,
            None => match self
                .client
                .create_cancellable(request, queued_until, cancel)
                .await?
            {
                CreateOutcome::Created(id) => id,
                CreateOutcome::Cancelled => return Ok(AttemptEnded::terminal(Outcome::Cancelled)),
            },
        };
        let mut reported: Option<(String, Option<String>)> = None;
        let mut last: Option<SandboxInfo> = None;
        let mut stopping_since = None;
        let log_stop = CancelToken::new();
        let poll_loop = async {
            loop {
                if cancel.is_cancelled() {
                    let _ = self.client.delete(&id).await;
                    return Ok(AttemptEnded::terminal(Outcome::Cancelled));
                }
                let sandbox = match self.client.get_cancellable(&id, cancel).await? {
                    GetOutcome::Found(sandbox) => *sandbox,
                    GetOutcome::NotFound => return Ok(AttemptEnded::gone(last.as_ref())),
                    GetOutcome::Cancelled => {
                        let _ = self.client.delete(&id).await;
                        return Ok(AttemptEnded::terminal(Outcome::Cancelled));
                    }
                };
                let now = (sandbox.state.clone(), sandbox.reason.clone());
                if reported.as_ref() != Some(&now) {
                    observer.on_progress(&Progress {
                        sandbox: &id,
                        state: &now.0,
                        reason: now.1.as_deref(),
                        node: sandbox.node.as_deref(),
                        attempt: number,
                    });
                    reported = Some(now);
                }
                let pending = sandbox.state == "pending";
                let deadline = if pending {
                    queued_until
                } else {
                    *runs_until.get_or_insert_with(|| Instant::now() + timeouts.run)
                };
                match sandbox.state.as_str() {
                    "succeeded" => return Ok(AttemptEnded::terminal(Outcome::Passed)),
                    "failed" => {
                        if sandbox.cause.as_deref() == Some("cancelled") {
                            return Ok(AttemptEnded::terminal(Outcome::Cancelled));
                        }
                        if let Some(interruption) = Interruption::of(&sandbox) {
                            return Ok(AttemptEnded::interrupted(interruption));
                        }
                        let raw_tail = self
                            .client
                            .log_tail(&id, LOG_TAIL_LINES)
                            .await
                            .unwrap_or_default();
                        let log_tail = mask_text(&raw_tail, &request.secrets);
                        return Ok(AttemptEnded::terminal(Outcome::Failed {
                            exit_code: sandbox.exit_code,
                            reason: sandbox.reason.clone(),
                            log_tail,
                        }));
                    }
                    "stopping" => {
                        if sandbox.cause.as_deref() == Some("cancelled") {
                            return Ok(AttemptEnded::terminal(Outcome::Cancelled));
                        }
                        let since = *stopping_since.get_or_insert_with(Instant::now);
                        if since.elapsed() >= self.client.stopping_grace() {
                            return Ok(AttemptEnded::gone(Some(&sandbox)));
                        }
                        if sleep_or_cancel(self.client.poll_interval(), cancel).await {
                            let _ = self.client.delete(&id).await;
                            return Ok(AttemptEnded::terminal(Outcome::Cancelled));
                        }
                    }
                    _ if Instant::now() >= deadline => {
                        let _ = self.client.delete(&id).await;
                        return Ok(AttemptEnded::terminal(Outcome::Error(if pending {
                            format!(
                                "waited {} s for a node: {}",
                                timeouts.queue.as_secs(),
                                sandbox.reason.as_deref().unwrap_or("pending")
                            )
                        } else {
                            format!("ran for more than {} s", timeouts.run.as_secs())
                        })));
                    }
                    _ => {
                        if sleep_or_cancel(self.client.poll_interval(), cancel).await {
                            let _ = self.client.delete(&id).await;
                            return Ok(AttemptEnded::terminal(Outcome::Cancelled));
                        }
                    }
                }
                last = Some(sandbox);
            }
        };

        if !observer.wants_logs() {
            return poll_loop.await;
        }
        let secrets = &request.secrets;
        let log_future = self.stream_attempt_logs(&id, secrets, &log_stop, cancel, observer);
        let (result, ()) = tokio::join!(
            async {
                let outcome = poll_loop.await;
                log_stop.cancel();
                outcome
            },
            log_future,
        );
        result
    }

    async fn stream_attempt_logs(
        &self,
        id: &str,
        secrets: &BTreeMap<String, String>,
        attempt_done: &CancelToken,
        cancel: &CancelToken,
        observer: &dyn RunObserver,
    ) {
        let mut masker = SecretMasker::with_variants(secrets.values());
        let mut line_buf = Vec::<u8>::new();
        let mut cursor = TimestampCursor::default();
        let reconnect_wait = self.client.poll_interval().min(Duration::from_secs(2));
        let stop = CancelToken::new();
        let done_or_cancel = CancelToken::new();
        let open_stop = CancelToken::new();

        let stop_on_cancel = stop.clone();
        let done_on_cancel = done_or_cancel.clone();
        let open_on_cancel = open_stop.clone();
        let cancel_clone = cancel.clone();
        let cancel_forwarder = tokio::spawn(async move {
            cancel_clone.cancelled().await;
            stop_on_cancel.cancel();
            done_on_cancel.cancel();
            open_on_cancel.cancel();
        });

        let done_on_attempt = done_or_cancel.clone();
        let open_on_attempt = open_stop.clone();
        let attempt_clone = attempt_done.clone();
        let attempt_forwarder = tokio::spawn(async move {
            attempt_clone.cancelled().await;
            done_on_attempt.cancel();
            tokio::time::sleep(Duration::from_millis(200)).await;
            open_on_attempt.cancel();
        });

        loop {
            if done_or_cancel.is_cancelled() {
                break;
            }
            let stream = match self
                .client
                .follow_log_cancellable(id, cursor.since_time(), true, &open_stop)
                .await
            {
                Ok(Some(stream)) => stream,
                Ok(None) => break,
                Err(e) => {
                    tracing::debug!("sandbox {id} log stream open failed: {e:#}");
                    if done_or_cancel.is_cancelled()
                        || sleep_or_cancel(reconnect_wait, &done_or_cancel).await
                    {
                        break;
                    }
                    line_buf.clear();
                    cursor.prepare_reconnect();
                    continue;
                }
            };
            let mut stream = stream;
            let mut had_error = false;
            let mut drain_deadline: Option<Instant> = None;
            loop {
                let next_chunk = if let Some(until) = drain_deadline {
                    let left = until.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => break,
                        () = tokio::time::sleep(left) => break,
                        item = stream.next() => item,
                    }
                } else {
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => break,
                        () = attempt_done.cancelled() => {
                            drain_deadline = Some(Instant::now() + Duration::from_secs(2));
                            continue;
                        }
                        item = stream.next() => item,
                    }
                };
                match next_chunk {
                    Some(Ok(bytes)) => {
                        forward_timestamped_bytes(
                            &bytes,
                            &mut line_buf,
                            &mut cursor,
                            &mut masker,
                            observer,
                        );
                    }
                    Some(Err(e)) => {
                        tracing::debug!("sandbox {id} log stream interrupted: {e:#}");
                        had_error = true;
                        break;
                    }
                    None => break,
                }
            }
            if done_or_cancel.is_cancelled() {
                break;
            }
            if had_error || cursor.since_time().is_some() {
                if sleep_or_cancel(reconnect_wait, &done_or_cancel).await {
                    break;
                }
                line_buf.clear();
                cursor.prepare_reconnect();
            } else {
                break;
            }
        }
        cancel_forwarder.abort();
        attempt_forwarder.abort();
        if !line_buf.is_empty() {
            if let Some(line) = cursor.accept(&line_buf) {
                let masked = masker.push(line);
                if !masked.is_empty() {
                    observer.on_log_chunk(&masked);
                }
            }
            line_buf.clear();
        }
        let tail = masker.finish();
        if !tail.is_empty() {
            observer.on_log_chunk(&tail);
        }
    }

    async fn latest(
        &self,
        spec: &RunSpec,
        cancel: &CancelToken,
    ) -> anyhow::Result<Option<(u32, Option<String>)>> {
        for attempt in (1..=ATTEMPTS).rev() {
            match self
                .client
                .existing_cancellable(&spec.id(attempt), cancel)
                .await?
            {
                ExistingOutcome::Resolved(Some(id)) => {
                    tracing::info!("following {id}, attempt {attempt} of {}", spec.id(1));
                    return Ok(Some((attempt, Some(id))));
                }
                ExistingOutcome::Resolved(None) => {}
                ExistingOutcome::Cancelled => return Ok(None),
            }
        }
        Ok(Some((1, None)))
    }
}

fn mask_text(text: &str, secrets: &BTreeMap<String, String>) -> String {
    if secrets.is_empty() || text.is_empty() {
        return text.to_string();
    }
    let mut masker = SecretMasker::with_variants(secrets.values());
    let mut masked = masker.push(text.as_bytes());
    masked.extend_from_slice(&masker.finish());
    String::from_utf8_lossy(&masked).into_owned()
}

const MAX_LINE_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Default)]
struct TimestampCursor {
    last_instant: Option<DateTime<Utc>>,
    last_raw: Option<String>,
    seen_at_last_ts: usize,
    skip_at_last_ts: usize,
}

impl TimestampCursor {
    fn since_time(&self) -> Option<&str> {
        self.last_raw.as_deref()
    }

    fn prepare_reconnect(&mut self) {
        self.skip_at_last_ts = self.seen_at_last_ts;
    }

    fn accept<'a>(&mut self, line: &'a [u8]) -> Option<&'a [u8]> {
        let Some((instant, raw, rest)) = split_rfc3339_prefix(line) else {
            return Some(line);
        };
        if let Some(prev) = self.last_instant {
            if instant == prev {
                if self.skip_at_last_ts > 0 {
                    self.skip_at_last_ts -= 1;
                    return None;
                }
                self.seen_at_last_ts += 1;
                return Some(rest);
            }
            if instant < prev {
                return None;
            }
        }
        self.last_instant = Some(instant);
        self.last_raw = Some(raw.to_string());
        self.seen_at_last_ts = 1;
        self.skip_at_last_ts = 0;
        Some(rest)
    }
}

fn forward_timestamped_bytes(
    bytes: &[u8],
    line_buf: &mut Vec<u8>,
    cursor: &mut TimestampCursor,
    masker: &mut SecretMasker,
    observer: &dyn RunObserver,
) {
    line_buf.extend_from_slice(bytes);
    while let Some(nl) = line_buf.iter().position(|&b| b == b'\n') {
        let raw_line: Vec<u8> = line_buf.drain(..=nl).collect();
        if let Some(stripped) = cursor.accept(&raw_line) {
            let masked = masker.push(stripped);
            if !masked.is_empty() {
                observer.on_log_chunk(&masked);
            }
        }
    }
    if line_buf.len() >= MAX_LINE_BUFFER_BYTES {
        let overflow = std::mem::take(line_buf);
        if let Some(stripped) = cursor.accept(&overflow) {
            let masked = masker.push(stripped);
            if !masked.is_empty() {
                observer.on_log_chunk(&masked);
            }
        }
    }
}

fn split_rfc3339_prefix(line: &[u8]) -> Option<(DateTime<Utc>, &str, &[u8])> {
    let search_end = line.len().min(48);
    let space = line[..search_end].iter().position(|&b| b == b' ')?;
    let candidate = std::str::from_utf8(&line[..space]).ok()?;
    let instant = DateTime::parse_from_rfc3339(candidate)
        .ok()?
        .with_timezone(&Utc);
    Some((instant, candidate, &line[space + 1..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::{HashMap, VecDeque};
    use std::sync::{Arc, Mutex};

    use axum::extract::{Path, Query, State};
    use axum::http::StatusCode;
    use axum::routing::get;
    use axum::{Json, Router};
    use serde_json::{json, Value};

    use crate::auth::Auth;
    use crate::client::ClientConfig;

    fn spec(name: &str, retry: Retry) -> RunSpec {
        RunSpec {
            name: name.into(),
            suffix: String::new(),
            job: "quality:build".into(),
            repo: "https://git.example.com/acme/monorepo".into(),
            git_ref: "e15f3d8defb5f1c94f34ae9be7de44b8623a0f06".into(),
            git_url: Some("git://seed.example/z4B9".into()),
            command: vec!["bazel".into(), "test".into(), "//...".into()],
            ttl_secs: None,
            pool: Some("default".into()),
            resources: None,
            env: BTreeMap::new(),
            secrets: BTreeMap::new(),
            retry,
        }
    }

    #[test]
    fn run_spec_ids_match_k8s_label_rules_and_avoid_collisions() {
        let long = "x".repeat(80);
        let names = [
            "ci-z4B9yQ-4429806-e15f3d8-check",
            "lint:",
            "-leading",
            "quality:build",
            "quality-build",
            &format!("{long}a"),
            &format!("{long}b"),
        ];
        let mut ids: Vec<String> = names
            .iter()
            .flat_map(|name| (1..=ATTEMPTS).map(|n| spec(name, Retry::Infra).id(n)))
            .collect();
        assert_eq!(
            spec("ci-z4B9yQ-4429806-e15f3d8-check", Retry::Infra).id(1),
            "ci-z4B9yQ-4429806-e15f3d8-check"
        );
        assert_eq!(
            spec("ci-z4B9yQ-4429806-e15f3d8-check", Retry::Infra).id(2),
            "ci-z4B9yQ-4429806-e15f3d8-check-a2"
        );
        for id in &ids {
            assert!(id.len() <= 63, "{id}");
            assert!(
                id.starts_with(|c: char| c.is_ascii_alphanumeric())
                    && id.ends_with(|c: char| c.is_ascii_alphanumeric())
                    && id
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c)),
                "{id}"
            );
        }
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), names.len() * ATTEMPTS as usize);
    }

    #[derive(Default)]
    struct FakeCluster {
        plan: Mutex<VecDeque<Vec<(u16, Value)>>>,
        sandboxes: Mutex<HashMap<String, VecDeque<(u16, Value)>>>,
        created: Mutex<Vec<String>>,
        deleted: Mutex<Vec<String>>,
        listed: Mutex<HashMap<String, Value>>,
    }

    async fn cluster(
        plan: &[&[(u16, Value)]],
        max_runs: usize,
        attempt_waits: [Duration; 2],
    ) -> (RunExecutor, Arc<FakeCluster>) {
        let cluster = Arc::new(FakeCluster {
            plan: Mutex::new(plan.iter().map(|polls| polls.to_vec()).collect()),
            ..Default::default()
        });
        async fn list(
            State(cluster): State<Arc<FakeCluster>>,
            Query(query): Query<HashMap<String, String>>,
        ) -> Json<Value> {
            let run_id = query.get("run_id").cloned().unwrap_or_default();
            Json(
                cluster
                    .listed
                    .lock()
                    .unwrap()
                    .get(&run_id)
                    .cloned()
                    .unwrap_or_else(|| json!([])),
            )
        }
        async fn create(
            State(cluster): State<Arc<FakeCluster>>,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            let mut created = cluster.created.lock().unwrap();
            let id = format!("sb-{}", created.len() + 1);
            created.push(body["run_id"].as_str().unwrap().to_string());
            let polls = cluster
                .plan
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| vec![(200, json!({"id": id, "state": "succeeded"}))]);
            cluster
                .sandboxes
                .lock()
                .unwrap()
                .insert(id.clone(), polls.into());
            (StatusCode::CREATED, Json(json!({"id": id})))
        }
        async fn one(
            State(cluster): State<Arc<FakeCluster>>,
            Path(id): Path<String>,
        ) -> (StatusCode, Json<Value>) {
            let mut sandboxes = cluster.sandboxes.lock().unwrap();
            let Some(polls) = sandboxes.get_mut(&id) else {
                return (StatusCode::NOT_FOUND, Json(Value::Null));
            };
            let (status, body) = if polls.len() > 1 {
                polls.pop_front().unwrap()
            } else {
                polls[0].clone()
            };
            (StatusCode::from_u16(status).unwrap(), Json(body))
        }
        async fn remove(
            State(cluster): State<Arc<FakeCluster>>,
            Path(id): Path<String>,
        ) -> StatusCode {
            cluster.deleted.lock().unwrap().push(id);
            StatusCode::NO_CONTENT
        }
        async fn log(Path(id): Path<String>) -> String {
            format!("line 1 of {id}\nline 2 of {id}")
        }
        let app = Router::new()
            .route("/api/sandboxes", get(list).post(create))
            .route("/api/sandboxes/{id}", get(one).delete(remove))
            .route("/api/sandboxes/{id}/log", get(log))
            .with_state(cluster.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut cfg = ClientConfig::new(base, Auth::None);
        cfg.max_runs = max_runs;
        cfg.poll = Duration::from_millis(10);
        cfg.stopping = Duration::from_millis(40);
        cfg.attempt_waits = attempt_waits;
        let executor = RunExecutor::new(SandboxClient::new(cfg).unwrap());
        (executor, cluster)
    }

    #[tokio::test]
    async fn retries_evictions_according_to_policy_and_adopts_existing_attempt() {
        let evicted_started = json!({
            "id": "sb-1",
            "state": "failed",
            "cause": "evicted",
            "started_at": "2026-12-08T10:00:00Z",
            "node": "node-a"
        });
        let evicted_unstarted = json!({
            "id": "sb-1",
            "state": "failed",
            "cause": "evicted",
            "started_at": null,
            "node": "node-a"
        });
        let passed = json!({"id": "sb-2", "state": "succeeded"});

        let (executor, fake) = cluster(
            &[&[(200, evicted_started.clone())], &[(200, passed.clone())]],
            2,
            [Duration::from_millis(5), Duration::from_millis(5)],
        )
        .await;
        let events = Arc::new(Mutex::new(Vec::<(String, u32)>::new()));
        let ev = events.clone();
        let observer = FnObserver(move |p: &Progress<'_>| {
            ev.lock().unwrap().push((p.state.to_string(), p.attempt));
        });
        let ended = executor
            .run(
                &spec("infra-job", Retry::Infra),
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                CancelToken::new(),
                &observer,
            )
            .await;
        assert_eq!(ended.outcome, Outcome::Passed);
        assert_eq!(ended.attempt, 2);
        assert_eq!(ended.interrupted.len(), 1);
        assert_eq!(
            *fake.created.lock().unwrap(),
            vec!["infra-job", "infra-job-a2"]
        );
        assert!(events
            .lock()
            .unwrap()
            .iter()
            .any(|(s, a)| s == "retrying" && *a == 2));

        let (executor, _) = cluster(
            &[&[(200, evicted_started)], &[(200, passed.clone())]],
            2,
            [Duration::from_millis(5), Duration::from_millis(5)],
        )
        .await;
        let not_retried = executor
            .run(
                &spec("before-start-job", Retry::BeforeStart),
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                CancelToken::new(),
                &NoopObserver,
            )
            .await;
        assert_eq!(not_retried.outcome, Outcome::Interrupted);
        assert_eq!(not_retried.attempt, 1);

        let (executor, _) = cluster(
            &[&[(200, evicted_unstarted)], &[(200, passed.clone())]],
            2,
            [Duration::from_millis(5), Duration::from_millis(5)],
        )
        .await;
        let retried = executor
            .run(
                &spec("before-start-unstarted", Retry::BeforeStart),
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                CancelToken::new(),
                &NoopObserver,
            )
            .await;
        assert_eq!(retried.outcome, Outcome::Passed);
        assert_eq!(retried.attempt, 2);

        let (executor, fake) =
            cluster(&[], 2, [Duration::from_millis(5), Duration::from_millis(5)]).await;
        fake.listed.lock().unwrap().insert(
            "adopted-job-a2".into(),
            json!([{"id": "sb-existing", "state": "warming", "expires_at": "2026-12-09T06:00:00Z"}]),
        );
        fake.sandboxes.lock().unwrap().insert(
            "sb-existing".into(),
            VecDeque::from([(200, json!({"id": "sb-existing", "state": "succeeded"}))]),
        );
        let adopted = executor
            .run(
                &spec("adopted-job", Retry::Infra),
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                CancelToken::new(),
                &NoopObserver,
            )
            .await;
        assert_eq!(adopted.outcome, Outcome::Passed);
        assert_eq!(adopted.attempt, 2);
        assert!(fake.created.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cooperative_cancel_deletes_sandbox_and_never_retries() {
        let running = json!({"id": "sb-1", "state": "warming"});
        let (executor, fake) = cluster(
            &[&[(200, running)]],
            2,
            [Duration::from_millis(5), Duration::from_millis(5)],
        )
        .await;
        let cancel = CancelToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            trigger.cancel();
        });
        let ended = executor
            .run(
                &spec("cancel-me", Retry::Infra),
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                cancel,
                &NoopObserver,
            )
            .await;
        assert_eq!(ended.outcome, Outcome::Cancelled);
        assert_eq!(ended.attempt, 1);
        assert_eq!(*fake.deleted.lock().unwrap(), vec!["sb-1"]);
        assert_eq!(fake.created.lock().unwrap().len(), 1);

        let cancelled_on_server = json!({
            "id": "sb-1",
            "state": "failed",
            "cause": "cancelled"
        });
        let (executor, fake) = cluster(
            &[&[(200, cancelled_on_server)]],
            2,
            [Duration::from_millis(5), Duration::from_millis(5)],
        )
        .await;
        let ended = executor
            .run(
                &spec("server-cancelled", Retry::Infra),
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                CancelToken::new(),
                &NoopObserver,
            )
            .await;
        assert_eq!(ended.outcome, Outcome::Cancelled);
        assert_eq!(fake.created.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn retry_backoff_releases_concurrency_permit_for_other_runs() {
        let evicted = json!({
            "id": "sb-1",
            "state": "failed",
            "cause": "evicted",
            "started_at": null
        });
        let passed = json!({"id": "sb-ok", "state": "succeeded"});
        let (executor, _) = cluster(
            &[
                &[(200, evicted)],
                &[(200, passed.clone())],
                &[(200, passed)],
            ],
            1,
            [Duration::from_millis(250), Duration::from_millis(250)],
        )
        .await;
        let executor = Arc::new(executor);
        let timeouts = Timeouts {
            queue: Duration::from_secs(5),
            run: Duration::from_secs(5),
        };
        let started = Instant::now();
        let ex1 = executor.clone();
        let first = tokio::spawn(async move {
            ex1.run(
                &spec("run-retry", Retry::Infra),
                timeouts,
                CancelToken::new(),
                &NoopObserver,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let second_done = executor
            .run(
                &spec("run-fast", Retry::Infra),
                timeouts,
                CancelToken::new(),
                &NoopObserver,
            )
            .await;
        let second_elapsed = started.elapsed();
        assert_eq!(second_done.outcome, Outcome::Passed);
        assert!(
            second_elapsed < Duration::from_millis(220),
            "second run waited for first run's backoff ({second_elapsed:?})"
        );
        let first_done = first.await.unwrap();
        assert_eq!(first_done.outcome, Outcome::Passed);
        assert_eq!(first_done.attempt, 2);
    }

    #[tokio::test]
    async fn cancel_interrupts_initial_existing_lookup_during_api_outage() {
        let app = Router::new().route(
            "/api/sandboxes",
            get(|| async { (StatusCode::BAD_GATEWAY, "api down") }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut cfg = ClientConfig::new(base, Auth::None);
        cfg.outage_backoff = (Duration::from_millis(20), Duration::from_secs(5));
        cfg.outage = Duration::from_secs(30);
        let executor = RunExecutor::new(SandboxClient::new(cfg).unwrap());

        let cancel = CancelToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            trigger.cancel();
        });
        let started = Instant::now();
        let ended = executor
            .run(
                &spec("outage-cancel", Retry::Infra),
                Timeouts {
                    queue: Duration::from_secs(30),
                    run: Duration::from_secs(30),
                },
                cancel,
                &NoopObserver,
            )
            .await;
        assert_eq!(ended.outcome, Outcome::Cancelled);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "cancel waited for outage window: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn executor_streams_masked_live_logs_with_409_retry_and_since_time_reconnect() {
        use axum::body::Body;
        use axum::http::header;
        use bytes::Bytes;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let secret = "ghp_liveSecret/42";
        let poll_count = Arc::new(AtomicUsize::new(0));
        let log_calls = Arc::new(AtomicUsize::new(0));
        let seen_since = Arc::new(Mutex::new(Vec::<Option<String>>::new()));

        let pc = poll_count.clone();
        let lc = log_calls.clone();
        let ss = seen_since.clone();
        let app = Router::new()
            .route(
                "/api/sandboxes",
                get(|| async { Json(json!([])) })
                    .post(|| async { (StatusCode::CREATED, Json(json!({"id": "sb-live"}))) }),
            )
            .route(
                "/api/sandboxes/{id}",
                get(move || {
                    let pc = pc.clone();
                    async move {
                        let n = pc.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            Json(json!({"id": "sb-live", "state": "pending"}))
                        } else if n < 6 {
                            Json(json!({"id": "sb-live", "state": "warming"}))
                        } else {
                            Json(json!({
                                "id": "sb-live",
                                "state": "failed",
                                "exit_code": 1,
                                "reason": "Error"
                            }))
                        }
                    }
                }),
            )
            .route(
                "/api/sandboxes/{id}/log",
                get(move |Query(params): Query<HashMap<String, String>>| {
                    let lc = lc.clone();
                    let ss = ss.clone();
                    async move {
                        if params.get("follow").map(String::as_str) != Some("true") {
                            return (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, "text/plain; charset=utf-8".to_string())],
                                Body::from(format!("fatal token={secret}\n")),
                            );
                        }
                        let n = lc.fetch_add(1, Ordering::SeqCst);
                        ss.lock().unwrap().push(params.get("since_time").cloned());
                        match n {
                            0 => (
                                StatusCode::CONFLICT,
                                [(header::RETRY_AFTER, "0".to_string())],
                                Body::from(
                                    r#"{"error":"container has not started yet","state":"pending"}"#,
                                ),
                            ),
                            1 => {
                                let stream = futures::stream::iter([
                                    Ok::<Bytes, std::io::Error>(Bytes::from_static(
                                        b"2026-12-08T10:00:01Z start ghp_live",
                                    )),
                                    Ok(Bytes::from_static(b"Secret/42 done\n")),
                                ]);
                                (
                                    StatusCode::OK,
                                    [(header::CACHE_CONTROL, "no-cache".to_string())],
                                    Body::from_stream(stream),
                                )
                            }
                            _ => {
                                let stream = futures::stream::iter([
                                    Ok::<Bytes, std::io::Error>(Bytes::from_static(
                                        b"2026-12-08T10:00:01Z start ghp_liveSecret/42 done\n",
                                    )),
                                    Ok(Bytes::from_static(
                                        b"2026-12-08T10:00:02Z url=ghp_liveSecret%2F42 end\n",
                                    )),
                                ]);
                                (
                                    StatusCode::OK,
                                    [(header::CACHE_CONTROL, "no-cache".to_string())],
                                    Body::from_stream(stream),
                                )
                            }
                        }
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut cfg = ClientConfig::new(base, Auth::None);
        cfg.poll = Duration::from_millis(15);
        let executor = RunExecutor::new(SandboxClient::new(cfg).unwrap());

        struct CollectingObserver(Mutex<Vec<u8>>);
        impl RunObserver for CollectingObserver {
            fn wants_logs(&self) -> bool {
                true
            }
            fn on_log_chunk(&self, chunk: &[u8]) {
                self.0.lock().unwrap().extend_from_slice(chunk);
            }
        }
        let observer = CollectingObserver(Mutex::new(Vec::new()));
        let mut run_spec = spec("live-log-job", Retry::Never);
        run_spec.secrets.insert("FORGE_TOKEN".into(), secret.into());

        let ended = executor
            .run(
                &run_spec,
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                CancelToken::new(),
                &observer,
            )
            .await;
        match ended.outcome {
            Outcome::Failed {
                exit_code: Some(1),
                log_tail,
                ..
            } => {
                assert!(log_tail.contains("[MASKED]"), "{log_tail}");
                assert!(!log_tail.contains(secret), "{log_tail}");
            }
            other => panic!("unexpected outcome: {other:?}"),
        }

        let streamed = String::from_utf8(observer.0.lock().unwrap().clone()).unwrap();
        assert_eq!(
            streamed.matches("start [MASKED] done\n").count(),
            1,
            "{streamed}"
        );
        assert_eq!(
            streamed.matches("url=[MASKED] end\n").count(),
            1,
            "{streamed}"
        );
        assert!(!streamed.contains(secret), "{streamed}");
        assert!(!streamed.contains("ghp_liveSecret%2F42"), "{streamed}");

        let since_calls = seen_since.lock().unwrap();
        assert!(
            since_calls
                .iter()
                .any(|s| s.as_deref() == Some("2026-12-08T10:00:01Z")),
            "expected reconnect with since_time, got: {since_calls:?}"
        );
    }

    #[tokio::test]
    async fn executor_finishes_promptly_when_pod_fails_in_pending_with_live_logs() {
        use axum::http::header;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let polls = Arc::new(AtomicUsize::new(0));
        let p = polls.clone();
        let app = Router::new()
            .route(
                "/api/sandboxes",
                get(|| async { Json(json!([])) })
                    .post(|| async { (StatusCode::CREATED, Json(json!({"id": "sb-img-err"}))) }),
            )
            .route(
                "/api/sandboxes/{id}",
                get(move || {
                    let p = p.clone();
                    async move {
                        if p.fetch_add(1, Ordering::SeqCst) == 0 {
                            Json(json!({"id": "sb-img-err", "state": "pending"}))
                        } else {
                            Json(json!({
                                "id": "sb-img-err",
                                "state": "failed",
                                "cause": "start_error",
                                "reason": "ImagePullBackOff"
                            }))
                        }
                    }
                }),
            )
            .route(
                "/api/sandboxes/{id}/log",
                get(|| async {
                    (
                        StatusCode::CONFLICT,
                        [(header::RETRY_AFTER, "0")],
                        r#"{"error":"container has not started yet","state":"pending"}"#,
                    )
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut cfg = ClientConfig::new(base, Auth::None);
        cfg.poll = Duration::from_millis(15);
        let executor = RunExecutor::new(SandboxClient::new(cfg).unwrap());

        struct LogWantingObserver;
        impl RunObserver for LogWantingObserver {
            fn wants_logs(&self) -> bool {
                true
            }
        }
        let started = Instant::now();
        let ended = executor
            .run(
                &spec("pending-fail", Retry::Never),
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                CancelToken::new(),
                &LogWantingObserver,
            )
            .await;
        assert!(
            matches!(
                ended.outcome,
                Outcome::Failed {
                    reason: Some(ref r),
                    ..
                } if r == "ImagePullBackOff"
            ),
            "unexpected outcome: {:?}",
            ended.outcome
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "pending failure hung waiting for live logs: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn timestamp_cursor_orders_rfc3339_subsecond_instants_and_deduplicates_equivalents() {
        let mut cursor = TimestampCursor::default();
        assert_eq!(
            cursor.accept(b"2026-12-09T04:00:01Z exact-second\n"),
            Some(&b"exact-second\n"[..])
        );
        assert_eq!(
            cursor.accept(b"2026-12-09T04:00:01.5Z half-second\n"),
            Some(&b"half-second\n"[..])
        );
        cursor.prepare_reconnect();
        assert_eq!(cursor.accept(b"2026-12-09T04:00:01Z exact-second\n"), None);
        assert_eq!(
            cursor.accept(b"2026-12-09T04:00:01.500000000Z half-second\n"),
            None
        );
        assert_eq!(
            cursor.accept(b"2026-12-09T04:00:01.500000000+00:00 second-at-half\n"),
            Some(&b"second-at-half\n"[..])
        );
        assert_eq!(
            cursor.accept(b"2026-12-09T04:00:01.900000000Z later-subsecond\n"),
            Some(&b"later-subsecond\n"[..])
        );
    }

    #[tokio::test]
    async fn executor_recovers_cleanly_from_mid_line_disconnect_without_corruption() {
        use axum::body::Body;
        use axum::http::header;
        use bytes::Bytes;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let log_calls = Arc::new(AtomicUsize::new(0));
        let reconnected = Arc::new(AtomicBool::new(false));
        let lc = log_calls.clone();
        let rc = reconnected.clone();
        let rc_poll = reconnected.clone();
        let app = Router::new()
            .route(
                "/api/sandboxes",
                get(|| async { Json(json!([])) })
                    .post(|| async { (StatusCode::CREATED, Json(json!({"id": "sb-mid"}))) }),
            )
            .route(
                "/api/sandboxes/{id}",
                get(move || {
                    let rc_poll = rc_poll.clone();
                    async move {
                        if rc_poll.load(Ordering::SeqCst) {
                            Json(json!({"id": "sb-mid", "state": "succeeded"}))
                        } else {
                            Json(json!({"id": "sb-mid", "state": "ready"}))
                        }
                    }
                }),
            )
            .route(
                "/api/sandboxes/{id}/log",
                get(move || {
                    let lc = lc.clone();
                    let rc = rc.clone();
                    async move {
                        let n = lc.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            let (tx, rx) =
                                tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
                            tokio::spawn(async move {
                                let _ = tx
                                    .send(Ok(Bytes::from_static(
                                        b"2026-12-09T04:00:01Z first\n2026-12-09T04:00:02Z par",
                                    )))
                                    .await;
                                tokio::time::sleep(Duration::from_millis(25)).await;
                                let _ = tx
                                    .send(Err(std::io::Error::other("mid-line disconnect")))
                                    .await;
                            });
                            let stream = futures::stream::unfold(rx, |mut rx| async move {
                                rx.recv().await.map(|item| (item, rx))
                            });
                            (
                                StatusCode::OK,
                                [(header::CACHE_CONTROL, "no-cache".to_string())],
                                Body::from_stream(stream),
                            )
                        } else {
                            let (tx, rx) =
                                tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
                            tokio::spawn(async move {
                                let _ = tx
                                    .send(Ok(Bytes::from_static(
                                        b"2026-12-09T04:00:01Z first\n2026-12-09T04:00:01.500000000Z subsecond\n2026-12-09T04:00:02Z partial line complete\n",
                                    )))
                                    .await;
                                tokio::time::sleep(Duration::from_millis(25)).await;
                                rc.store(true, Ordering::SeqCst);
                            });
                            let stream = futures::stream::unfold(rx, |mut rx| async move {
                                rx.recv().await.map(|item| (item, rx))
                            });
                            (
                                StatusCode::OK,
                                [(header::CACHE_CONTROL, "no-cache".to_string())],
                                Body::from_stream(stream),
                            )
                        }
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut cfg = ClientConfig::new(base, Auth::None);
        cfg.poll = Duration::from_millis(15);
        let executor = RunExecutor::new(SandboxClient::new(cfg).unwrap());

        struct CollectingObserver(Mutex<Vec<u8>>);
        impl RunObserver for CollectingObserver {
            fn wants_logs(&self) -> bool {
                true
            }
            fn on_log_chunk(&self, chunk: &[u8]) {
                self.0.lock().unwrap().extend_from_slice(chunk);
            }
        }
        let observer = CollectingObserver(Mutex::new(Vec::new()));
        let ended = executor
            .run(
                &spec("mid-line-job", Retry::Never),
                Timeouts {
                    queue: Duration::from_secs(5),
                    run: Duration::from_secs(5),
                },
                CancelToken::new(),
                &observer,
            )
            .await;
        assert_eq!(ended.outcome, Outcome::Passed);
        assert!(log_calls.load(Ordering::SeqCst) >= 2);

        let streamed = String::from_utf8(observer.0.lock().unwrap().clone()).unwrap();
        assert_eq!(streamed, "first\nsubsecond\npartial line complete\n");
    }
}
