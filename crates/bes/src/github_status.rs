//! GitHub Commit Statuses for CI jobs, persisted before any outgoing request.
//!
//! BEP supplies progress only. The final state always comes from a validated
//! GitHub `workflow_job`; a finished Bazel invocation never concludes the job.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use axum::http::{HeaderMap, StatusCode};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures::TryStreamExt;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::api::TenantDisabledFn;
use crate::models::{is_probe_metadata, BuildStatus, BuildSummary};
use crate::storage::BesStorage;
use rbe_core::role::Role;
use rbe_core::tenant::Tenant;
use rbe_metrics::Metrics;

pub const MAX_WEBHOOK_BODY_BYTES: usize = 1024 * 1024;
/// Metadata key stamped authoritatively by [`crate::service::BesService`] on
/// `ferris_ci_v1` streams to distinguish native FerrisBuild CI invocations from
/// GitHub Actions builds.
pub const NATIVE_CI_SOURCE_KEY: &str = "FERRIS_CI_SOURCE";
/// Value of [`NATIVE_CI_SOURCE_KEY`] for native FerrisBuild CI invocations.
pub const NATIVE_CI_SOURCE_VALUE: &str = "native";
/// Inclusive floor for monotonic native FerrisBuild CI `run_id` values
/// (`10^15 + unix_ms`, strictly below `2^53 - 1` and disjoint from GitHub
/// Actions run IDs).
pub const NATIVE_CI_RUN_ID_MIN: u64 = 1_000_000_000_000_000;
/// Pull-request label that triggers alternative `triage+` approval.
pub const NATIVE_CI_APPROVAL_LABEL: &str = "ferris:run";
/// Check-run `requested_action.identifier` for the 1-click `"Approve and run"`
/// button.
pub const NATIVE_CI_APPROVAL_ACTION_ID: &str = "approve_run";

const STATUS_RETENTION: Duration = Duration::from_secs(30 * 24 * 3600);
const DEFAULT_RECONCILE_AFTER: Duration = Duration::from_secs(120);
const MAX_PENDING_AGE: Duration = Duration::from_secs(6 * 3600 + 300);
const TOKEN_REFRESH_BEFORE: i64 = 60;

pub type RepoTenantFn = Arc<dyn Fn(&str, Option<&str>) -> Option<Tenant> + Send + Sync>;

/// Live repository settings needed to filter native GitHub CI webhooks before
/// persisting them to `ci-deliveries/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeCiTenantTarget {
    pub default_branch: String,
}

/// Resolves whether a tenant currently has native GitHub CI enabled and returns
/// its default branch for pre-S3 webhook filtering.
pub type NativeCiTargetFn = Arc<dyn Fn(&Tenant) -> Option<NativeCiTenantTarget> + Send + Sync>;

/// Formats the clean GitHub Commit Status context for a native FerrisBuild CI
/// job (`FerrisBuild / <job_name>`).
pub fn native_ci_context(job_name: &str) -> String {
    format!("FerrisBuild / {job_name}")
}

/// Returns whether a pull-request comment body starts with `/ferris rerun` on
/// a word boundary (`^/ferris\s+rerun(\s|$)` after trimming leading/trailing
/// whitespace), rejecting `/ferris run` and prefix collisions such as
/// `/ferris rerun2`.
pub fn is_ferris_rerun_comment(body: &str) -> bool {
    let trimmed = body.trim();
    let Some(rest) = trimmed.strip_prefix("/ferris") else {
        return false;
    };
    let mut chars = rest.chars();
    let Some(first_ws) = chars.next() else {
        return false;
    };
    if !first_ws.is_whitespace() {
        return false;
    }
    let after_ws = rest.trim_start();
    let Some(after_cmd) = after_ws.strip_prefix("rerun") else {
        return false;
    };
    after_cmd.is_empty() || after_cmd.chars().next().is_some_and(char::is_whitespace)
}

#[derive(Clone)]
pub struct GitHubStatusConfig {
    pub enabled: bool,
    pub app_id: Option<String>,
    pub private_key: Option<Vec<u8>>,
    pub webhook_secrets: Vec<Vec<u8>>,
    pub webhook_hosts: Vec<String>,
    pub api_url: String,
    pub builds_url: String,
}

impl std::fmt::Debug for GitHubStatusConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitHubStatusConfig")
            .field("enabled", &self.enabled)
            .field("app_configured", &self.app_id.is_some())
            .field("private_key_configured", &self.private_key.is_some())
            .field("webhook_secrets", &self.webhook_secrets.len())
            .field("webhook_hosts", &self.webhook_hosts)
            .field("api_url", &self.api_url)
            .field("builds_url", &self.builds_url)
            .finish()
    }
}

fn explicit_or_default_path(key: &str, default: &str) -> (String, bool) {
    match rbe_core::env::var(key) {
        Ok(path) => (path, true),
        Err(_) => (default.to_string(), false),
    }
}

fn read_trimmed_file(path: &str, required: bool) -> Result<Option<Vec<u8>>> {
    match std::fs::read(path) {
        Ok(mut bytes) => {
            while matches!(bytes.last(), Some(b'\n' | b'\r' | b' ' | b'\t')) {
                bytes.pop();
            }
            Ok(Some(bytes))
        }
        Err(error) if !required && error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("reading GitHub App file {path}")),
    }
}

fn optional_file(key: &str, default: &str) -> Result<Option<Vec<u8>>> {
    let (path, explicit) = explicit_or_default_path(key, default);
    read_trimmed_file(&path, explicit)
}

impl GitHubStatusConfig {
    pub fn from_env() -> Result<Self> {
        let app_id = optional_file("FERRIS_GITHUB_APP_ID_FILE", "/etc/ferris-github-app/app-id")?
            .map(|bytes| String::from_utf8(bytes).context("GitHub App ID is not UTF-8"))
            .transpose()?;
        let private_key = optional_file(
            "FERRIS_GITHUB_APP_PRIVATE_KEY_FILE",
            "/etc/ferris-github-app/private-key.pem",
        )?;
        let mut webhook_secrets = Vec::new();
        for (key, default) in [
            (
                "FERRIS_GITHUB_WEBHOOK_SECRET_FILE",
                "/etc/ferris-github-app/webhook-secret",
            ),
            (
                "FERRIS_GITHUB_WEBHOOK_SECRET_PREVIOUS_FILE",
                "/etc/ferris-github-app-previous/webhook-secret",
            ),
        ] {
            if let Some(secret) = optional_file(key, default)?.filter(|secret| !secret.is_empty()) {
                webhook_secrets.push(secret);
            }
        }
        let webhook_hosts = rbe_core::env::var("FERRIS_GITHUB_WEBHOOK_HOSTS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .map(str::to_string)
            .collect();
        Ok(Self {
            enabled: rbe_core::env::parsed_or("FERRIS_GITHUB_STATUS_ENABLED", false),
            app_id,
            private_key,
            webhook_secrets,
            webhook_hosts,
            api_url: rbe_core::env::var("FERRIS_GITHUB_API_URL")
                .unwrap_or_else(|_| "https://api.github.com".to_string()),
            builds_url: rbe_core::env::var("FERRIS_PUBLIC_BES_URL")
                .unwrap_or_else(|_| "https://app.ferris.build/builds".to_string()),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitHubResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Value,
}

#[async_trait]
pub trait GitHubTransport: Send + Sync {
    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        token: &str,
        body: Option<Value>,
    ) -> Result<GitHubResponse>;
}

struct HttpTransport {
    client: reqwest::Client,
    base: String,
}

impl HttpTransport {
    fn new(base: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .user_agent("ferrisbuild-commit-status")
            .timeout(Duration::from_secs(20))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            client,
            base: base.trim_end_matches('/').to_string(),
        })
    }
}

#[async_trait]
impl GitHubTransport for HttpTransport {
    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        token: &str,
        body: Option<Value>,
    ) -> Result<GitHubResponse> {
        if !path.starts_with('/') || path.contains("..") {
            bail!("invalid GitHub API path");
        }
        let mut request = self
            .client
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(token)
            .header("Accept", "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28");
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(serde_json::to_vec(&body)?);
        }
        let response = request.send().await?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.as_str().to_ascii_lowercase(), value.to_string()))
            })
            .collect();
        let body = response
            .bytes()
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or(Value::Null);
        Ok(GitHubResponse {
            status,
            headers,
            body,
        })
    }
}

#[derive(Debug, Clone)]
struct CachedToken {
    value: String,
    expires_at: i64,
}

#[derive(Debug, Default)]
struct TokenCache {
    app: Option<CachedToken>,
    installations: HashMap<u64, CachedToken>,
    repositories: HashMap<String, u64>,
}

#[derive(Debug, Clone)]
struct RepoCoordinates {
    full_name: String,
}

impl RepoCoordinates {
    fn parse(url: &str) -> Result<Self> {
        let rest = url
            .strip_prefix("https://github.com/")
            .ok_or_else(|| anyhow!("repository URL is not canonical GitHub HTTPS"))?;
        let mut components = rest
            .trim_end_matches('/')
            .trim_end_matches(".git")
            .split('/');
        let owner = components.next().unwrap_or_default();
        let repo = components.next().unwrap_or_default();
        let valid = |part: &str| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        };
        if !valid(owner) || !valid(repo) || components.next().is_some() {
            bail!("invalid GitHub repository coordinates");
        }
        Ok(Self {
            full_name: format!("{owner}/{repo}"),
        })
    }

    fn api_prefix(&self) -> String {
        format!("/repos/{}", self.full_name)
    }
}

fn valid_sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn url_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn hmac_sha256(secret: &[u8], body: &[u8]) -> [u8; 32] {
    let mut padded = [0u8; 64];
    if secret.len() > padded.len() {
        padded[..32].copy_from_slice(&Sha256::digest(secret));
    } else {
        padded[..secret.len()].copy_from_slice(secret);
    }
    let mut inner_pad = [0x36u8; 64];
    let mut outer_pad = [0x5cu8; 64];
    for index in 0..64 {
        inner_pad[index] ^= padded[index];
        outer_pad[index] ^= padded[index];
    }
    let mut hasher = Sha256::new();
    hasher.update(inner_pad);
    hasher.update(body);
    let inner = hasher.finalize();
    let outer = [outer_pad.as_slice(), inner.as_slice()].concat();
    Sha256::digest(outer).into()
}

fn valid_signature(secret: &[u8], body: &[u8], signature: &str) -> bool {
    let Some(hex) = signature.strip_prefix("sha256=") else {
        return false;
    };
    if hex.len() != 64 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return false;
    }
    let supplied = hex.as_bytes();
    let expected = hex::encode(hmac_sha256(secret, body));
    supplied
        .iter()
        .zip(expected.as_bytes().iter())
        .fold(0u8, |difference, (left, right)| difference | (left ^ right))
        == 0
}

fn signature_header(headers: &HeaderMap) -> Option<&str> {
    headers.get("x-hub-signature-256")?.to_str().ok()
}

fn host_allowed(hosts: &[String], supplied: Option<&str>) -> bool {
    if hosts.is_empty() {
        return true;
    }
    let Some(authority) =
        supplied.and_then(|value| value.parse::<axum::http::uri::Authority>().ok())
    else {
        return false;
    };
    hosts.iter().any(|allowed| {
        allowed
            .parse::<axum::http::uri::Authority>()
            .is_ok_and(|expected| {
                expected.host().eq_ignore_ascii_case(authority.host())
                    && expected.port_u16().unwrap_or(443) == authority.port_u16().unwrap_or(443)
            })
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommitState {
    Pending,
    Success,
    Failure,
    Error,
}

impl CommitState {
    fn is_terminal(self) -> bool {
        self != Self::Pending
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Success => "success",
            Self::Failure => "failure",
            Self::Error => "error",
        }
    }
}

/// Origin of a queued GitHub Commit Status.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusSource {
    #[default]
    GitHubActions,
    NativeCi,
}

impl StatusSource {
    fn is_github_actions(&self) -> bool {
        matches!(self, Self::GitHubActions)
    }
}

/// Parameters to create or update a native FerrisBuild CI Commit Status.
#[derive(Debug, Clone)]
pub struct NativeStatusUpdate {
    pub tenant: String,
    pub repository: String,
    pub run_id: u64,
    pub attempt: u32,
    pub job_name: String,
    pub target_sha: String,
    pub pr_number: Option<u64>,
    pub state: CommitState,
    pub description: String,
    pub target_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct InvocationProgress {
    status: BuildStatus,
    total_actions: u64,
    cached_actions: u64,
    failed_actions: u64,
    target_count: usize,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    probe: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StatusState {
    tenant: String,
    repository: String,
    run_id: u64,
    attempt: u32,
    context: String,
    job_name: String,
    target_sha: String,
    pr_number: Option<u64>,
    target_url: String,
    state: CommitState,
    description: String,
    seq: u64,
    last_sent_seq: u64,
    epoch: u64,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    terminal_at: Option<DateTime<Utc>>,
    next_attempt_at: DateTime<Utc>,
    next_reconcile_at: DateTime<Utc>,
    job_id: Option<u64>,
    last_error: Option<String>,
    #[serde(default)]
    retry_count: u32,
    #[serde(default, skip_serializing_if = "StatusSource::is_github_actions")]
    source: StatusSource,
    progress: BTreeMap<String, InvocationProgress>,
}

impl StatusState {
    fn key(&self) -> StatusKey {
        StatusKey {
            tenant: self.tenant.clone(),
            run_id: self.run_id,
            attempt: self.attempt,
            context_hash: sha256_hex(self.context.as_bytes()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct StatusKey {
    tenant: String,
    run_id: u64,
    attempt: u32,
    context_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WebhookDelivery {
    delivery_id: String,
    tenant: String,
    signature: String,
    received_at: DateTime<Utc>,
    processed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    next_attempt_at: Option<DateTime<Utc>>,
    #[serde(default)]
    last_error: Option<String>,
    payload: Value,
}

/// Persisted native GitHub CI webhook delivery stored under
/// `ci-deliveries/<tenant>/<sha256(delivery_id)>.json`, decoupled from
/// `webhook-deliveries/` (`workflow_job`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CiWebhookDelivery {
    pub delivery_id: String,
    pub tenant: String,
    pub event_type: String,
    pub signature: String,
    pub received_at: DateTime<Utc>,
    pub processed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub next_attempt_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub last_error: Option<String>,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WorkflowJob {
    id: u64,
    run_id: u64,
    run_attempt: u32,
    name: String,
    head_sha: String,
    status: String,
    conclusion: Option<String>,
}

#[derive(Debug)]
enum JobProgress {
    Running,
    Completed(CommitState, String),
}

#[derive(Clone)]
pub struct GitHubStatusService {
    inner: Arc<Inner>,
}

/// Storage and authorization dependencies of a status queue.
pub struct GitHubStatusDependencies {
    pub store: Arc<dyn ObjectStore>,
    pub prefix: String,
    pub role: Role,
    pub map_tenant: RepoTenantFn,
    pub disabled: TenantDisabledFn,
    pub metrics: Arc<Metrics>,
}

#[derive(Debug, Clone, Copy)]
struct StatusTiming {
    retention: Duration,
    reconcile_after: Duration,
    max_pending_age: Duration,
}

struct Inner {
    config: GitHubStatusConfig,
    storage: BesStorage,
    transport: Arc<dyn GitHubTransport>,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    role: Role,
    map_tenant: RepoTenantFn,
    disabled: TenantDisabledFn,
    native_ci_target: parking_lot::RwLock<Option<NativeCiTargetFn>>,
    metrics: Arc<Metrics>,
    tokens: Mutex<TokenCache>,
    write_lock: Mutex<()>,
    epoch: std::sync::atomic::AtomicU64,
    last_native_run_id: std::sync::atomic::AtomicU64,
    active_states: parking_lot::Mutex<BTreeMap<StatusKey, DateTime<Utc>>>,
    pending_deliveries: parking_lot::Mutex<BTreeMap<ObjectPath, Option<DateTime<Utc>>>>,
    reconciled_terminals: parking_lot::Mutex<BTreeSet<StatusKey>>,
    timing: parking_lot::Mutex<StatusTiming>,
}

impl std::fmt::Debug for GitHubStatusService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitHubStatusService")
            .field("config", &self.inner.config)
            .field("prefix", &self.inner.prefix)
            .finish_non_exhaustive()
    }
}

impl GitHubStatusService {
    pub fn new(
        config: GitHubStatusConfig,
        storage: BesStorage,
        transport: Arc<dyn GitHubTransport>,
        dependencies: GitHubStatusDependencies,
    ) -> Self {
        let GitHubStatusDependencies {
            store,
            prefix,
            role,
            map_tenant,
            disabled,
            metrics,
        } = dependencies;
        Self {
            inner: Arc::new(Inner {
                config,
                storage,
                transport,
                store,
                prefix,
                role,
                map_tenant,
                disabled,
                native_ci_target: parking_lot::RwLock::new(None),
                metrics,
                tokens: Mutex::new(TokenCache::default()),
                write_lock: Mutex::new(()),
                epoch: std::sync::atomic::AtomicU64::new(1),
                last_native_run_id: std::sync::atomic::AtomicU64::new(NATIVE_CI_RUN_ID_MIN),
                active_states: parking_lot::Mutex::new(BTreeMap::new()),
                pending_deliveries: parking_lot::Mutex::new(BTreeMap::new()),
                reconciled_terminals: parking_lot::Mutex::new(BTreeSet::new()),
                timing: parking_lot::Mutex::new(StatusTiming {
                    retention: STATUS_RETENTION,
                    reconcile_after: DEFAULT_RECONCILE_AFTER,
                    max_pending_age: MAX_PENDING_AGE,
                }),
            }),
        }
    }

    pub fn from_env(
        storage: BesStorage,
        role: Role,
        store: Arc<dyn ObjectStore>,
        prefix: String,
        map_tenant: RepoTenantFn,
        disabled: TenantDisabledFn,
        metrics: Arc<Metrics>,
    ) -> Result<Self> {
        let config = GitHubStatusConfig::from_env()?;
        let transport = Arc::new(HttpTransport::new(&config.api_url)?);
        Ok(Self::new(
            config,
            storage,
            transport,
            GitHubStatusDependencies {
                store,
                prefix,
                role,
                map_tenant,
                disabled,
                metrics,
            },
        ))
    }

    /// Enables pre-S3 filtering and routing of native GitHub CI webhook events
    /// (`push`, `pull_request`, `check_run`, `issue_comment`) into
    /// `ci-deliveries/` for tenants whose `native_ci.enabled` policy is active.
    pub fn with_native_ci_target(self, target: NativeCiTargetFn) -> Self {
        *self.inner.native_ci_target.write() = Some(target);
        self
    }

    /// Object store backing the GitHub status queue and CI delivery queues.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.inner.store
    }

    /// Object-store key prefix shared by status, delivery, and native CI state.
    pub fn prefix(&self) -> &str {
        &self.inner.prefix
    }

    /// Public builds UI base URL (`FERRIS_PUBLIC_BES_URL`).
    pub fn builds_url(&self) -> &str {
        &self.inner.config.builds_url
    }

    /// Configured GitHub App numeric ID string, if present.
    pub fn app_id(&self) -> Option<&str> {
        self.inner.config.app_id.as_deref()
    }

    /// Sends an authenticated GitHub App installation request to
    /// `/repos/{repository}{path}` (where `path` starts with `/`), returning
    /// the raw [`GitHubResponse`].
    pub async fn github_repo_request(
        &self,
        repository: &str,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<GitHubResponse> {
        let repo = RepoCoordinates::parse(&format!("https://github.com/{repository}"))?;
        if !path.starts_with('/') || path.contains("..") {
            bail!("invalid GitHub repository API path");
        }
        let (_, token) = self
            .installation_token(&repo.full_name)
            .await
            .map_err(|error| anyhow!("GitHub installation token failed: {error}"))?;
        self.inner
            .transport
            .request(
                method,
                &format!("{}{path}", repo.api_prefix()),
                &token,
                body,
            )
            .await
    }

    fn path(&self, relative: &str) -> ObjectPath {
        ObjectPath::from(format!("{}{relative}", self.inner.prefix))
    }

    fn state_path(&self, key: &StatusKey) -> ObjectPath {
        self.path(&format!(
            "status-queue/{}/{}/{}/{}/state.json",
            key.tenant, key.run_id, key.attempt, key.context_hash
        ))
    }

    fn delivery_path(&self, tenant: &str, delivery_id: &str) -> ObjectPath {
        self.path(&format!(
            "webhook-deliveries/{tenant}/{}.json",
            sha256_hex(delivery_id.as_bytes())
        ))
    }

    /// Object-store path for a persisted native GitHub CI webhook delivery.
    pub fn ci_delivery_path(&self, tenant: &str, delivery_id: &str) -> ObjectPath {
        self.path(&format!(
            "ci-deliveries/{tenant}/{}.json",
            sha256_hex(delivery_id.as_bytes())
        ))
    }

    /// Builds the `app.ferris.build` target URL for a native CI job status,
    /// carrying `run_id` and `attempt` for `(u64, u32)` anti-regression checks.
    pub fn native_ci_target_url(
        &self,
        tenant: &str,
        commit_sha: &str,
        job_name: &str,
        run_id: u64,
        attempt: u32,
    ) -> String {
        format!(
            "{}?tenant={}&commit={}&job={}&run_id={}&attempt={}",
            self.inner.config.builds_url,
            url_encode(tenant),
            commit_sha.to_ascii_lowercase(),
            url_encode(job_name),
            run_id,
            attempt
        )
    }

    /// Allocates a strictly monotonic native CI `run_id` (`>= 10^15 + unix_ms`,
    /// `< 2^53 - 1`), staying above the S3 floor synchronized at leader start.
    pub fn next_native_run_id(&self) -> u64 {
        let unix_ms = Utc::now().timestamp_millis().max(0) as u64;
        let candidate = NATIVE_CI_RUN_ID_MIN.saturating_add(unix_ms);
        let mut current = self
            .inner
            .last_native_run_id
            .load(std::sync::atomic::Ordering::Acquire);
        loop {
            let next = candidate.max(current.saturating_add(1));
            match self.inner.last_native_run_id.compare_exchange_weak(
                current,
                next,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            ) {
                Ok(_) => return next,
                Err(observed) => current = observed,
            }
        }
    }

    /// Raises the in-memory native `run_id` floor to the highest native
    /// `run_id` persisted under `status-queue/` or `ci-runs/` in S3.
    pub async fn sync_native_run_id_floor(&self) -> Result<u64> {
        let mut floor = NATIVE_CI_RUN_ID_MIN;
        for relative in ["status-queue/", "ci-runs/"] {
            let prefix = format!("{}/", self.path(relative).as_ref().trim_end_matches('/'));
            for path in self.list_paths(relative).await? {
                if let Some(run_id) = extract_native_run_id_from_path(path.as_ref(), &prefix) {
                    floor = floor.max(run_id);
                }
            }
        }
        let previous = self
            .inner
            .last_native_run_id
            .fetch_max(floor, std::sync::atomic::Ordering::AcqRel);
        Ok(previous.max(floor))
    }

    /// Creates or updates a [`StatusSource::NativeCi`] commit status entry in
    /// `status-queue/` and publishes it to GitHub when this replica leads.
    pub async fn upsert_native_status(&self, update: NativeStatusUpdate) -> Result<()> {
        let Some(tenant) = Tenant::parse(&update.tenant).filter(|t| !t.is_shared()) else {
            bail!("invalid native CI tenant {:?}", update.tenant);
        };
        if update.run_id < NATIVE_CI_RUN_ID_MIN {
            bail!(
                "native CI run_id {} must be >= {}",
                update.run_id,
                NATIVE_CI_RUN_ID_MIN
            );
        }
        if update.attempt == 0 {
            bail!("native CI attempt must be > 0");
        }
        if update.job_name.is_empty() {
            bail!("native CI job_name must not be empty");
        }
        if !valid_sha(&update.target_sha) {
            bail!("invalid native CI target_sha {:?}", update.target_sha);
        }
        let repo = RepoCoordinates::parse(&format!("https://github.com/{}", update.repository))?;
        let context = native_ci_context(&update.job_name);
        let target_sha = update.target_sha.to_ascii_lowercase();
        let target_url = update.target_url.unwrap_or_else(|| {
            self.native_ci_target_url(
                tenant.as_str(),
                &target_sha,
                &update.job_name,
                update.run_id,
                update.attempt,
            )
        });
        let description: String = update.description.chars().take(140).collect();
        let key = StatusKey {
            tenant: tenant.as_str().to_string(),
            run_id: update.run_id,
            attempt: update.attempt,
            context_hash: sha256_hex(context.as_bytes()),
        };
        let path = self.state_path(&key);
        let now = Utc::now();
        let state = {
            let _guard = self.inner.write_lock.lock().await;
            let next = match self.read_json::<StatusState>(&path).await? {
                Some(mut existing) => {
                    if existing.source != StatusSource::NativeCi {
                        bail!("refusing to overwrite non-native status queue entry");
                    }
                    if existing.state.is_terminal() && !update.state.is_terminal() {
                        return Ok(());
                    }
                    existing.state = update.state;
                    existing.description = description;
                    existing.target_url = target_url;
                    existing.pr_number = update.pr_number.or(existing.pr_number);
                    if existing.state.is_terminal() {
                        existing.terminal_at.get_or_insert(now);
                    }
                    existing.seq = existing.seq.saturating_add(1);
                    existing.epoch = self.next_epoch();
                    existing.updated_at = now;
                    existing.next_attempt_at = now;
                    existing.retry_count = 0;
                    existing.last_error = None;
                    existing
                }
                None => {
                    let max_pending_age =
                        ChronoDuration::from_std(self.inner.timing.lock().max_pending_age)
                            .unwrap_or_default();
                    StatusState {
                        tenant: tenant.as_str().to_string(),
                        repository: repo.full_name,
                        run_id: update.run_id,
                        attempt: update.attempt,
                        context,
                        job_name: update.job_name,
                        target_sha,
                        pr_number: update.pr_number,
                        target_url,
                        state: update.state,
                        description,
                        seq: 1,
                        last_sent_seq: 0,
                        epoch: self.next_epoch(),
                        created_at: now,
                        updated_at: now,
                        terminal_at: update.state.is_terminal().then_some(now),
                        next_attempt_at: now,
                        next_reconcile_at: now + max_pending_age,
                        job_id: None,
                        last_error: None,
                        retry_count: 0,
                        source: StatusSource::NativeCi,
                        progress: BTreeMap::new(),
                    }
                }
            };
            self.inner.reconciled_terminals.lock().remove(&key);
            self.write_json(&path, &next).await?;
            self.schedule_state(&next);
            next
        };
        if self.inner.config.enabled && self.inner.role.is_leader() {
            if let Err(error) = self
                .post_state(state.clone(), state.state.is_terminal())
                .await
            {
                self.handle_api_error(&state, error).await;
            }
        }
        Ok(())
    }

    async fn read_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &ObjectPath,
    ) -> Result<Option<T>> {
        match self.inner.store.get(path).await {
            Ok(result) => Ok(Some(serde_json::from_slice(&result.bytes().await?)?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn write_json<T: Serialize>(&self, path: &ObjectPath, value: &T) -> Result<()> {
        self.inner
            .store
            .put(path, PutPayload::from(serde_json::to_vec(value)?))
            .await?;
        Ok(())
    }

    /// Records a body rejected by the HTTP layer before webhook dispatch.
    pub fn record_body_too_large(&self) {
        self.inner.metrics.record_github_webhook("too_large");
    }

    pub async fn webhook(&self, headers: &HeaderMap, body: &[u8]) -> (StatusCode, &'static str) {
        if body.len() > MAX_WEBHOOK_BODY_BYTES {
            self.inner.metrics.record_github_webhook("too_large");
            return (StatusCode::PAYLOAD_TOO_LARGE, "webhook body exceeds 1 MiB");
        }
        let host = headers.get("host").and_then(|value| value.to_str().ok());
        if !host_allowed(&self.inner.config.webhook_hosts, host) {
            self.inner.metrics.record_github_webhook("wrong_host");
            return (StatusCode::NOT_FOUND, "not found");
        }
        if self.inner.config.webhook_secrets.is_empty() {
            self.inner.metrics.record_github_webhook("unconfigured");
            return (StatusCode::SERVICE_UNAVAILABLE, "webhook is not configured");
        }
        let Some(signature) = signature_header(headers) else {
            self.inner
                .metrics
                .record_github_webhook("invalid_signature");
            return (StatusCode::UNAUTHORIZED, "invalid webhook signature");
        };
        if !self
            .inner
            .config
            .webhook_secrets
            .iter()
            .any(|secret| valid_signature(secret, body, signature))
        {
            self.inner
                .metrics
                .record_github_webhook("invalid_signature");
            return (StatusCode::UNAUTHORIZED, "invalid webhook signature");
        }
        let Some(delivery_id) = headers
            .get("x-github-delivery")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty() && value.len() <= 255)
        else {
            self.inner.metrics.record_github_webhook("invalid_delivery");
            return (StatusCode::BAD_REQUEST, "missing X-GitHub-Delivery");
        };
        let event_type = headers
            .get("x-github-event")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        match event_type {
            "workflow_job" => {
                self.handle_workflow_job_webhook(delivery_id, signature, body)
                    .await
            }
            "push" | "pull_request" | "check_run" | "issue_comment" => {
                self.handle_native_ci_webhook(event_type, delivery_id, signature, body)
                    .await
            }
            _ => {
                self.inner.metrics.record_github_webhook("ignored");
                (StatusCode::ACCEPTED, "event ignored")
            }
        }
    }

    async fn handle_workflow_job_webhook(
        &self,
        delivery_id: &str,
        signature: &str,
        body: &[u8],
    ) -> (StatusCode, &'static str) {
        let payload: Value = match serde_json::from_slice(body) {
            Ok(payload) => payload,
            Err(_) => {
                self.inner.metrics.record_github_webhook("invalid_json");
                return (StatusCode::BAD_REQUEST, "invalid JSON");
            }
        };
        if serde_json::from_value::<WorkflowJob>(payload["workflow_job"].clone()).is_err() {
            self.inner.metrics.record_github_webhook("invalid_job");
            return (StatusCode::BAD_REQUEST, "invalid workflow_job");
        }
        let Some(repository) = payload["repository"]["full_name"].as_str() else {
            self.inner
                .metrics
                .record_github_webhook("invalid_repository");
            return (StatusCode::BAD_REQUEST, "missing repository");
        };
        let repository_id = payload["repository"]["id"]
            .as_u64()
            .map(|id| id.to_string());
        let Some(tenant) = (self.inner.map_tenant)(repository, repository_id.as_deref()) else {
            self.inner.metrics.record_github_webhook("unknown_tenant");
            return (StatusCode::NOT_FOUND, "not found");
        };
        let path = self.delivery_path(tenant.as_str(), delivery_id);
        match self.read_json::<WebhookDelivery>(&path).await {
            Ok(Some(_)) => {
                self.inner.metrics.record_github_webhook("duplicate");
                return (StatusCode::OK, "duplicate delivery");
            }
            Ok(None) => {}
            Err(error) => {
                warn!("GitHub webhook deduplication read failed: {error}");
                self.inner.metrics.record_github_webhook("storage_error");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "delivery was not persisted",
                );
            }
        }
        let delivery = WebhookDelivery {
            delivery_id: delivery_id.to_string(),
            tenant: tenant.as_str().to_string(),
            signature: signature.to_string(),
            received_at: Utc::now(),
            processed_at: None,
            next_attempt_at: None,
            last_error: None,
            payload,
        };
        if let Err(error) = self.write_json(&path, &delivery).await {
            warn!("GitHub webhook persistence failed: {error}");
            self.inner.metrics.record_github_webhook("storage_error");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "delivery was not persisted",
            );
        }
        self.inner.pending_deliveries.lock().insert(path, None);
        self.inner.metrics.record_github_webhook("accepted");
        (StatusCode::ACCEPTED, "delivery persisted")
    }

    async fn handle_native_ci_webhook(
        &self,
        event_type: &str,
        delivery_id: &str,
        signature: &str,
        body: &[u8],
    ) -> (StatusCode, &'static str) {
        let payload: Value = match serde_json::from_slice(body) {
            Ok(payload) => payload,
            Err(_) => {
                self.inner.metrics.record_github_webhook("invalid_json");
                return (StatusCode::BAD_REQUEST, "invalid JSON");
            }
        };
        let Some(repository) = payload["repository"]["full_name"].as_str() else {
            self.inner
                .metrics
                .record_github_webhook("invalid_repository");
            return (StatusCode::BAD_REQUEST, "missing repository");
        };
        let repository_id = payload["repository"]["id"]
            .as_u64()
            .map(|id| id.to_string());
        let Some(tenant) = (self.inner.map_tenant)(repository, repository_id.as_deref()) else {
            self.inner.metrics.record_github_webhook("ignored");
            return (StatusCode::ACCEPTED, "event ignored");
        };
        if (self.inner.disabled)(&tenant) {
            self.inner.metrics.record_github_webhook("ignored");
            return (StatusCode::ACCEPTED, "event ignored");
        }
        let target = {
            let resolver = self.inner.native_ci_target.read();
            resolver.as_ref().and_then(|resolve| resolve(&tenant))
        };
        let Some(target) = target else {
            self.inner.metrics.record_github_webhook("ignored");
            return (StatusCode::ACCEPTED, "event ignored");
        };
        let configured_app_id = self
            .inner
            .config
            .app_id
            .as_deref()
            .and_then(|id| id.trim().parse::<u64>().ok());
        if !matches_native_ci_webhook(event_type, &payload, &target, configured_app_id) {
            self.inner.metrics.record_github_webhook("ignored");
            return (StatusCode::ACCEPTED, "event ignored");
        }
        let path = self.ci_delivery_path(tenant.as_str(), delivery_id);
        match self.read_json::<CiWebhookDelivery>(&path).await {
            Ok(Some(_)) => {
                self.inner.metrics.record_github_webhook("duplicate");
                return (StatusCode::OK, "duplicate delivery");
            }
            Ok(None) => {}
            Err(error) => {
                warn!("Native CI webhook deduplication read failed: {error}");
                self.inner.metrics.record_github_webhook("storage_error");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "delivery was not persisted",
                );
            }
        }
        let delivery = CiWebhookDelivery {
            delivery_id: delivery_id.to_string(),
            tenant: tenant.as_str().to_string(),
            event_type: event_type.to_string(),
            signature: signature.to_string(),
            received_at: Utc::now(),
            processed_at: None,
            next_attempt_at: None,
            last_error: None,
            payload,
        };
        if let Err(error) = self.write_json(&path, &delivery).await {
            warn!("Native CI webhook persistence failed: {error}");
            self.inner.metrics.record_github_webhook("storage_error");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "delivery was not persisted",
            );
        }
        self.inner.metrics.record_github_webhook("accepted");
        (StatusCode::ACCEPTED, "delivery persisted")
    }

    pub async fn record_build(&self, summary: &BuildSummary) -> Result<bool> {
        if !self.inner.config.enabled || !self.inner.role.is_leader() {
            return Ok(false);
        }
        let Some((key, source)) = self.build_key_and_source(summary)? else {
            return Ok(false);
        };
        let _guard = self.inner.write_lock.lock().await;
        let now = Utc::now();
        let progress = InvocationProgress {
            status: summary.status,
            total_actions: summary.total_actions,
            cached_actions: summary.cached_actions,
            failed_actions: summary.failed_actions,
            target_count: summary.targets.len(),
            probe: is_probe_metadata(&summary.metadata),
        };
        let path = self.state_path(&key);
        let mut state = match self.read_json::<StatusState>(&path).await? {
            Some(state) if state.source == source => state,
            Some(_) => return Ok(false),
            None if source == StatusSource::NativeCi => return Ok(false),
            None => self.new_state(summary, key, now).await?,
        };
        let sha_mismatch = source == StatusSource::GitHubActions
            && state.target_sha != summary.metadata["COMMIT_SHA"].to_ascii_lowercase();
        if state.state.is_terminal()
            || state.last_error.is_some()
            || sha_mismatch
            || state.progress.get(&summary.invocation_id) == Some(&progress)
        {
            return Ok(false);
        }
        state
            .progress
            .insert(summary.invocation_id.clone(), progress);
        if source == StatusSource::NativeCi {
            state.description = self.progress_description(&state);
        }
        state.seq = state.seq.saturating_add(1);
        state.epoch = self.next_epoch();
        state.updated_at = now;
        state.next_attempt_at = now;
        state.last_error = None;
        self.write_json(&path, &state).await?;
        self.schedule_state(&state);
        Ok(true)
    }

    pub async fn observe_build(&self, summary: &BuildSummary) {
        if let Err(error) = self.record_build(summary).await {
            warn!("Could not queue GitHub Commit Status: {error}");
        }
    }

    #[cfg(test)]
    fn build_key(&self, summary: &BuildSummary) -> Result<Option<StatusKey>> {
        Ok(self.build_key_and_source(summary)?.map(|(key, _)| key))
    }

    fn build_key_and_source(
        &self,
        summary: &BuildSummary,
    ) -> Result<Option<(StatusKey, StatusSource)>> {
        let metadata = &summary.metadata;
        if metadata.get("JOB_NAME_EXPLICIT").map(String::as_str) != Some("true") {
            return Ok(None);
        }
        let Some(job_name) = metadata.get("JOB_NAME").filter(|name| !name.is_empty()) else {
            return Ok(None);
        };
        let run_id = match metadata.get("GITHUB_RUN_ID").map(|value| value.parse()) {
            Some(Ok(run_id)) if run_id > 0 => run_id,
            _ => return Ok(None),
        };
        let attempt = match metadata
            .get("GITHUB_RUN_ATTEMPT")
            .map(|value| value.parse())
        {
            Some(Ok(attempt)) if attempt > 0 => attempt,
            _ => return Ok(None),
        };
        if is_native_ci_metadata(metadata) {
            if run_id < NATIVE_CI_RUN_ID_MIN {
                return Ok(None);
            }
            let Some(tenant) = Tenant::parse(&summary.tenant).filter(|t| !t.is_shared()) else {
                return Ok(None);
            };
            return Ok(Some((
                StatusKey {
                    tenant: tenant.as_str().to_string(),
                    run_id,
                    attempt,
                    context_hash: sha256_hex(native_ci_context(job_name).as_bytes()),
                },
                StatusSource::NativeCi,
            )));
        }
        if run_id >= NATIVE_CI_RUN_ID_MIN {
            return Ok(None);
        }
        let Some(_commit) = metadata.get("COMMIT_SHA").filter(|sha| valid_sha(sha)) else {
            return Ok(None);
        };
        let repository = RepoCoordinates::parse(
            metadata
                .get("REPO_URL")
                .ok_or_else(|| anyhow!("missing REPO_URL"))?,
        )?;
        let repository_id = metadata.get("GITHUB_REPOSITORY_ID").map(String::as_str);
        let Some(tenant) = (self.inner.map_tenant)(&repository.full_name, repository_id) else {
            return Ok(None);
        };
        if tenant.as_str() != summary.tenant {
            return Ok(None);
        }
        Ok(Some((
            StatusKey {
                tenant: tenant.as_str().to_string(),
                run_id,
                attempt,
                context_hash: sha256_hex(format!("FerrisBuild {job_name}").as_bytes()),
            },
            StatusSource::GitHubActions,
        )))
    }

    async fn new_state(
        &self,
        summary: &BuildSummary,
        key: StatusKey,
        now: DateTime<Utc>,
    ) -> Result<StatusState> {
        let metadata = &summary.metadata;
        let job_name = metadata["JOB_NAME"].clone();
        let context = format!("FerrisBuild {job_name}");
        let repository = RepoCoordinates::parse(&metadata["REPO_URL"])?;
        let pr_number = metadata
            .get("PR_NUMBER")
            .and_then(|value| value.parse().ok());
        let target_url = format!(
            "{}?tenant={}&commit={}&job={}&run_id={}&attempt={}",
            self.inner.config.builds_url,
            url_encode(&summary.tenant),
            metadata["COMMIT_SHA"].to_ascii_lowercase(),
            url_encode(&job_name),
            key.run_id,
            key.attempt
        );
        Ok(StatusState {
            tenant: summary.tenant.clone(),
            repository: repository.full_name,
            run_id: key.run_id,
            attempt: key.attempt,
            context,
            job_name,
            target_sha: metadata["COMMIT_SHA"].to_ascii_lowercase(),
            pr_number,
            target_url,
            state: CommitState::Pending,
            description: "Waiting for the GitHub job".to_string(),
            seq: 0,
            last_sent_seq: 0,
            epoch: self.next_epoch(),
            created_at: now,
            updated_at: now,
            terminal_at: None,
            next_attempt_at: now,
            next_reconcile_at: now
                + ChronoDuration::from_std(self.inner.timing.lock().reconcile_after)
                    .unwrap_or_default(),
            job_id: None,
            last_error: None,
            retry_count: 0,
            source: StatusSource::GitHubActions,
            progress: BTreeMap::new(),
        })
    }

    fn next_epoch(&self) -> u64 {
        self.inner
            .epoch
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
    }

    fn schedule_state(&self, state: &StatusState) {
        let mut active = self.inner.active_states.lock();
        let key = state.key();
        if state.last_error.is_some()
            || Tenant::parse(&state.tenant).is_none_or(|tenant| (self.inner.disabled)(&tenant))
            || (state.state.is_terminal()
                && state.last_sent_seq >= state.seq
                && self.inner.reconciled_terminals.lock().contains(&key))
        {
            active.remove(&key);
        } else {
            let due = match state.source {
                StatusSource::GitHubActions => {
                    if state.last_sent_seq >= state.seq {
                        state.next_reconcile_at
                    } else {
                        state.next_attempt_at.min(state.next_reconcile_at)
                    }
                }
                StatusSource::NativeCi => {
                    if state.last_sent_seq >= state.seq {
                        if state.state.is_terminal() {
                            state.next_attempt_at
                        } else {
                            state.created_at
                                + ChronoDuration::from_std(self.inner.timing.lock().max_pending_age)
                                    .unwrap_or_default()
                        }
                    } else {
                        state.next_attempt_at
                    }
                }
            };
            active.insert(key, due);
        }
    }

    fn due_states(&self) -> Vec<StatusKey> {
        self.inner
            .active_states
            .lock()
            .iter()
            .filter(|(_, due)| **due <= Utc::now())
            .map(|(key, _)| key.clone())
            .collect()
    }

    async fn app_jwt(&self) -> Result<String> {
        let mut cache = self.inner.tokens.lock().await;
        let now = Utc::now().timestamp();
        if cache
            .app
            .as_ref()
            .is_some_and(|token| token.expires_at > now + TOKEN_REFRESH_BEFORE)
        {
            return Ok(cache.app.as_ref().expect("cached token").value.clone());
        }
        let app_id = self
            .inner
            .config
            .app_id
            .as_deref()
            .ok_or_else(|| anyhow!("GitHub App ID is not configured"))?;
        let pem = self
            .inner
            .config
            .private_key
            .as_deref()
            .ok_or_else(|| anyhow!("GitHub App private key is not configured"))?;
        let key = EncodingKey::from_rsa_pem(pem)?;
        let expires_at = now + 9 * 60;
        #[derive(Serialize)]
        struct Claims<'a> {
            iat: i64,
            exp: i64,
            iss: &'a str,
        }
        let token = jsonwebtoken::encode(
            &Header::new(Algorithm::RS256),
            &Claims {
                iat: now - 60,
                exp: expires_at,
                iss: app_id,
            },
            &key,
        )?;
        cache.app = Some(CachedToken {
            value: token.clone(),
            expires_at,
        });
        Ok(token)
    }

    async fn installation_token(&self, repository: &str) -> Result<(u64, String), ApiError> {
        let jwt = self
            .app_jwt()
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?;
        let now = Utc::now().timestamp();
        {
            let cache = self.inner.tokens.lock().await;
            if let Some(installation_id) = cache.repositories.get(repository) {
                if let Some(token) = cache.installations.get(installation_id) {
                    if token.expires_at > now + TOKEN_REFRESH_BEFORE {
                        return Ok((*installation_id, token.value.clone()));
                    }
                }
            }
        }
        let cached_installation = self
            .inner
            .tokens
            .lock()
            .await
            .repositories
            .get(repository)
            .copied();
        let installation_id = match cached_installation {
            Some(installation_id) => installation_id,
            None => {
                let repo = RepoCoordinates {
                    full_name: repository.to_string(),
                };
                let response = self
                    .inner
                    .transport
                    .request(
                        reqwest::Method::GET,
                        &format!("{}/installation", repo.api_prefix()),
                        &jwt,
                        None,
                    )
                    .await
                    .map_err(|error| ApiError::Transport(error.to_string()))?;
                if !(200..300).contains(&response.status) {
                    return Err(ApiError::Response(response));
                }
                response.body["id"]
                    .as_u64()
                    .ok_or_else(|| ApiError::Invalid("GitHub installation has no id".to_string()))?
            }
        };
        let mut cache = self.inner.tokens.lock().await;
        cache
            .repositories
            .insert(repository.to_string(), installation_id);
        let response = self
            .inner
            .transport
            .request(
                reqwest::Method::POST,
                &format!("/app/installations/{installation_id}/access_tokens"),
                &jwt,
                Some(json!({})),
            )
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?;
        if !(200..300).contains(&response.status) {
            return Err(ApiError::Response(response));
        }
        let token = response.body["token"]
            .as_str()
            .ok_or_else(|| ApiError::Invalid("GitHub installation token is missing".to_string()))?
            .to_string();
        let expires_at = response.body["expires_at"]
            .as_str()
            .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
            .map(|value| value.timestamp())
            .unwrap_or(now + 3600);
        cache.installations.insert(
            installation_id,
            CachedToken {
                value: token.clone(),
                expires_at,
            },
        );
        Ok((installation_id, token))
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[derive(Debug)]
enum ApiError {
    Transport(String),
    Response(GitHubResponse),
    Invalid(String),
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(message) | Self::Invalid(message) => f.write_str(message),
            Self::Response(response) => write!(f, "GitHub API returned {}", response.status),
        }
    }
}

impl GitHubStatusService {
    async fn api_get(&self, repository: &str, path: &str) -> Result<Value, ApiError> {
        let (_, token) = self.installation_token(repository).await?;
        let response = self
            .inner
            .transport
            .request(
                reqwest::Method::GET,
                &format!("/repos/{repository}{path}"),
                &token,
                None,
            )
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?;
        if !(200..300).contains(&response.status) {
            return Err(ApiError::Response(response));
        }
        Ok(response.body)
    }

    async fn validate_job(
        &self,
        state: &StatusState,
        supplied: Option<&WorkflowJob>,
    ) -> Result<JobProgress, ApiError> {
        let run = self
            .api_get(
                &state.repository,
                &format!("/actions/runs/{}", state.run_id),
            )
            .await?;
        let mut matching = Vec::new();
        for page in 1..=100 {
            let jobs = self
                .api_get(
                    &state.repository,
                    &format!(
                        "/actions/runs/{}/attempts/{}/jobs?per_page=100&page={page}",
                        state.run_id, state.attempt
                    ),
                )
                .await?;
            let items = jobs["jobs"].as_array().ok_or_else(|| {
                ApiError::Invalid("GitHub jobs response is not an array".to_string())
            })?;
            let count = items.len();
            matching.extend(
                items
                    .iter()
                    .filter(|candidate| candidate["name"].as_str() == Some(state.job_name.as_str()))
                    .cloned(),
            );
            if count < 100 {
                break;
            }
            if page == 100 {
                return Err(ApiError::Invalid(
                    "too many workflow jobs to validate".to_string(),
                ));
            }
        }
        if matching.len() != 1 {
            return Err(ApiError::Invalid(format!(
                "expected one workflow_job named {}, found {}",
                state.job_name,
                matching.len()
            )));
        }
        let actual: WorkflowJob = serde_json::from_value(matching.remove(0))
            .map_err(|error| ApiError::Invalid(error.to_string()))?;
        if actual.run_id != state.run_id
            || actual.run_attempt != state.attempt
            || actual.name != state.job_name
            || supplied.is_some_and(|job| {
                job.id != actual.id
                    || job.run_id != actual.run_id
                    || job.run_attempt != actual.run_attempt
                    || job.name != actual.name
                    || job.head_sha != actual.head_sha
            })
        {
            return Err(ApiError::Invalid(
                "workflow_job identity does not match the queued job".to_string(),
            ));
        }
        let run_sha = run["head_sha"].as_str().unwrap_or_default();
        if !valid_sha(run_sha) || actual.head_sha != run_sha {
            return Err(ApiError::Invalid(
                "workflow_job SHA does not match its workflow run".to_string(),
            ));
        }
        let is_pull_request = run["event"]
            .as_str()
            .is_some_and(|event| event.starts_with("pull_request"));
        let linked_prs: Vec<u64> = run["pull_requests"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|pull| pull["number"].as_u64())
            .collect();
        if is_pull_request && linked_prs.is_empty() {
            return Err(ApiError::Invalid(
                "pull request run has no linked pull request".to_string(),
            ));
        }
        if is_pull_request {
            let Some(number) = state.pr_number.filter(|number| linked_prs.contains(number)) else {
                return Err(ApiError::Invalid(
                    "pull request number is not linked to this workflow run".to_string(),
                ));
            };
            let linked_head = run["pull_requests"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|linked| linked["number"].as_u64() == Some(number))
                .and_then(|linked| linked["head"]["sha"].as_str())
                .unwrap_or_default();
            if !valid_sha(linked_head)
                || (!linked_head.eq_ignore_ascii_case(&state.target_sha)
                    && !run_sha.eq_ignore_ascii_case(&state.target_sha))
            {
                return Err(ApiError::Invalid(
                    "workflow run does not match the historical PR head".to_string(),
                ));
            }
            let pull = self
                .api_get(&state.repository, &format!("/pulls/{number}"))
                .await?;
            let current_head = pull["head"]["sha"].as_str().unwrap_or_default();
            let current_merge = pull["merge_commit_sha"].as_str().unwrap_or_default();
            let matches_run = run_sha.eq_ignore_ascii_case(current_head)
                || (valid_sha(current_merge) && run_sha.eq_ignore_ascii_case(current_merge));
            if !valid_sha(current_head)
                || (current_head.eq_ignore_ascii_case(&state.target_sha) && !matches_run)
            {
                return Err(ApiError::Invalid(
                    "pull request head or merge SHA does not match the workflow run".to_string(),
                ));
            }
        } else if !run_sha.eq_ignore_ascii_case(&state.target_sha) {
            return Err(ApiError::Invalid(
                "push head does not match the BES target SHA".to_string(),
            ));
        }
        if supplied.is_some_and(|job| job.status == "completed") && actual.status != "completed" {
            return Ok(JobProgress::Running);
        }
        if actual.status != "completed" {
            return Ok(JobProgress::Running);
        }
        let conclusion = actual.conclusion.as_deref().unwrap_or("unknown");
        if supplied.is_some_and(|job| {
            job.conclusion
                .as_deref()
                .is_some_and(|conclusion| conclusion != actual.conclusion.as_deref().unwrap_or(""))
        }) {
            return Ok(JobProgress::Running);
        }
        let state = match conclusion {
            "success" => CommitState::Success,
            "failure" | "timed_out" | "cancelled" | "action_required" | "startup_failure" => {
                CommitState::Failure
            }
            _ => CommitState::Error,
        };
        Ok(JobProgress::Completed(state, conclusion.to_string()))
    }

    fn progress_description(&self, state: &StatusState) -> String {
        let mut actions: u64 = 0;
        let mut cached: u64 = 0;
        let mut failed: u64 = 0;
        let mut expected: u64 = 0;
        for progress in state.progress.values() {
            actions = actions.saturating_add(progress.total_actions);
            cached = cached.saturating_add(progress.cached_actions);
            if progress.probe {
                expected = expected.saturating_add(progress.failed_actions);
            } else {
                failed = failed.saturating_add(progress.failed_actions);
            }
        }
        let text = if expected > 0 {
            format!(
                "{} invocation(s) · {actions} actions, {cached} cached, {failed} failed, {expected} expected · run {}/{}",
                state.progress.len(),
                state.run_id,
                state.attempt
            )
        } else {
            format!(
                "{} invocation(s) · {actions} actions, {cached} cached, {failed} failed · run {}/{}",
                state.progress.len(),
                state.run_id,
                state.attempt
            )
        };
        text.chars().take(140).collect()
    }

    async fn process_job(
        &self,
        state: &StatusState,
        supplied: Option<&WorkflowJob>,
    ) -> Result<(), ApiError> {
        let progress = self.validate_job(state, supplied).await?;
        self.apply_job_progress(state, supplied, progress).await
    }

    async fn apply_job_progress(
        &self,
        queued: &StatusState,
        supplied: Option<&WorkflowJob>,
        progress: JobProgress,
    ) -> Result<(), ApiError> {
        let _guard = self.inner.write_lock.lock().await;
        let path = self.state_path(&queued.key());
        let mut state = self
            .read_json::<StatusState>(&path)
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?
            .ok_or_else(|| ApiError::Invalid("queued job disappeared".to_string()))?;
        if state.last_error.is_some()
            || (state.state.is_terminal()
                && (state.seq != queued.seq || state.epoch != queued.epoch))
        {
            return Ok(());
        }
        let now = Utc::now();
        let previous_state = state.state;
        let previous_description = state.description.clone();
        let reconcile_remote = matches!(progress, JobProgress::Completed(_, _));
        match progress {
            JobProgress::Running if state.state.is_terminal() => {
                drop(_guard);
                return self.post_state(state, true).await;
            }
            JobProgress::Running => {
                state.description = self.progress_description(&state);
            }
            JobProgress::Completed(next, conclusion) => {
                state.state = next;
                state.description = format!(
                    "GitHub job: {conclusion} · {}",
                    self.progress_description(&state)
                )
                .chars()
                .take(140)
                .collect();
                state.terminal_at = Some(now);
            }
        }
        state.job_id = supplied.map(|job| job.id).or(state.job_id);
        if state.state != previous_state || state.description != previous_description {
            state.seq = state.seq.saturating_add(1);
        }
        state.epoch = self.next_epoch();
        state.updated_at = now;
        state.next_attempt_at = now;
        state.next_reconcile_at = now
            + ChronoDuration::from_std(self.inner.timing.lock().reconcile_after)
                .unwrap_or_default();
        state.retry_count = 0;
        state.last_error = None;
        self.write_json(&path, &state)
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?;
        self.schedule_state(&state);
        drop(_guard);
        self.post_state(state, reconcile_remote).await
    }

    async fn publish_state(&self, queued: &StatusState) {
        if !self.inner.config.enabled
            || !self.inner.role.is_leader()
            || Tenant::parse(&queued.tenant).is_none_or(|tenant| (self.inner.disabled)(&tenant))
        {
            return;
        }
        let reconcile_terminal = queued.state.is_terminal() && queued.last_sent_seq >= queued.seq;
        if reconcile_terminal
            && self
                .inner
                .reconciled_terminals
                .lock()
                .contains(&queued.key())
        {
            return;
        }
        if queued.last_error.is_some() || Utc::now() < queued.next_attempt_at {
            return;
        }
        if !reconcile_terminal
            && queued.last_sent_seq >= queued.seq
            && queued.source == StatusSource::GitHubActions
            && Utc::now() < queued.next_reconcile_at
        {
            return;
        }
        if queued.state == CommitState::Pending
            && Utc::now().signed_duration_since(queued.created_at)
                > ChronoDuration::from_std(self.inner.timing.lock().max_pending_age)
                    .unwrap_or_default()
        {
            let _guard = self.inner.write_lock.lock().await;
            let path = self.state_path(&queued.key());
            let Ok(Some(mut state)) = self.read_json::<StatusState>(&path).await else {
                return;
            };
            if state.seq != queued.seq || state.state != CommitState::Pending {
                return;
            }
            state.state = CommitState::Error;
            state.description = match state.source {
                StatusSource::GitHubActions => "GitHub job exceeded the maximum wait".to_string(),
                StatusSource::NativeCi => "FerrisBuild job exceeded the maximum wait".to_string(),
            };
            state.seq = state.seq.saturating_add(1);
            state.terminal_at = Some(Utc::now());
            state.next_attempt_at = Utc::now();
            if let Err(error) = self.write_json(&path, &state).await {
                warn!("Could not expire GitHub status: {error}");
                return;
            }
            self.schedule_state(&state);
            drop(_guard);
            if let Err(error) = self.post_state(state, true).await {
                warn!("Could not publish expired GitHub status: {error}");
            }
            return;
        }
        if queued.source == StatusSource::NativeCi {
            if queued.last_sent_seq < queued.seq || reconcile_terminal {
                if let Err(error) = self.post_state(queued.clone(), reconcile_terminal).await {
                    self.handle_api_error(queued, error).await;
                }
            }
            return;
        }
        if let Err(error) = self.process_job(queued, None).await {
            self.handle_api_error(queued, error).await;
        }
    }

    async fn post_state(
        &self,
        queued: StatusState,
        reconcile_remote: bool,
    ) -> Result<(), ApiError> {
        if !self.inner.config.enabled
            || !self.inner.role.is_leader()
            || queued.last_error.is_some()
            || (queued.last_sent_seq >= queued.seq && !reconcile_remote)
            || Utc::now() < queued.next_attempt_at
        {
            return Ok(());
        }
        let Some(tenant) = Tenant::parse(&queued.tenant) else {
            return Ok(());
        };
        if (self.inner.disabled)(&tenant) {
            return Ok(());
        }
        let repo = RepoCoordinates {
            full_name: queued.repository.clone(),
        };
        let (_, token) = self.installation_token(&queued.repository).await?;
        let remote = self
            .inner
            .transport
            .request(
                reqwest::Method::GET,
                &format!("{}/commits/{}/status", repo.api_prefix(), queued.target_sha),
                &token,
                None,
            )
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?;
        if !(200..300).contains(&remote.status) {
            self.handle_api_error(&queued, ApiError::Response(remote))
                .await;
            return Ok(());
        }
        if let Some(current) = remote.body["statuses"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|status| status["context"].as_str() == Some(queued.context.as_str()))
        {
            if current["state"].as_str() == Some(queued.state.as_str())
                && current["description"].as_str() == Some(queued.description.as_str())
                && current["target_url"].as_str() == Some(queued.target_url.as_str())
            {
                self.inner.metrics.record_github_status_post("deduplicated");
                self.mark_sent(&queued).await?;
                return Ok(());
            }
            let remote_key = current["target_url"]
                .as_str()
                .and_then(parse_target_url_run_attempt);
            let queued_key = (queued.run_id, queued.attempt);
            let remote_state = serde_json::from_value::<CommitState>(current["state"].clone()).ok();

            if let Some(remote_state) = remote_state.filter(|state| {
                queued.state == CommitState::Pending
                    && state.is_terminal()
                    && remote_key.is_some_and(|key| key >= queued_key)
            }) {
                let _guard = self.inner.write_lock.lock().await;
                let path = self.state_path(&queued.key());
                if let Some(mut latest) = self
                    .read_json::<StatusState>(&path)
                    .await
                    .map_err(|error| ApiError::Transport(error.to_string()))?
                {
                    latest.state = remote_state;
                    latest.last_sent_seq = latest.seq;
                    latest.terminal_at = Some(Utc::now());
                    latest.next_reconcile_at = Utc::now()
                        + ChronoDuration::from_std(self.inner.timing.lock().reconcile_after)
                            .unwrap_or_default();
                    self.write_json(&path, &latest)
                        .await
                        .map_err(|error| ApiError::Transport(error.to_string()))?;
                    self.inner.reconciled_terminals.lock().insert(latest.key());
                    self.schedule_state(&latest);
                }
                self.inner.metrics.record_github_status_post("reconciled");
                return Ok(());
            }

            if remote_key.is_some_and(|key| key > queued_key) {
                self.mark_sent(&queued).await?;
                self.inner.metrics.record_github_status_post("reconciled");
                return Ok(());
            }
        }
        if !self.inner.role.is_leader() || (self.inner.disabled)(&tenant) {
            return Ok(());
        }
        let response = self
            .inner
            .transport
            .request(
                reqwest::Method::POST,
                &format!("{}/statuses/{}", repo.api_prefix(), queued.target_sha),
                &token,
                Some(json!({
                    "state": queued.state.as_str(),
                    "target_url": queued.target_url.clone(),
                    "description": queued.description.clone(),
                    "context": queued.context.clone(),
                })),
            )
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?;
        if !(200..300).contains(&response.status) {
            self.handle_api_error(&queued, ApiError::Response(response))
                .await;
            return Ok(());
        }
        if !self.inner.role.is_leader() || (self.inner.disabled)(&tenant) {
            self.inner.metrics.record_github_status_post("fenced");
            return Ok(());
        }
        self.inner.metrics.record_github_status_post("success");
        self.mark_sent(&queued).await
    }

    async fn mark_sent(&self, sent: &StatusState) -> Result<(), ApiError> {
        let _guard = self.inner.write_lock.lock().await;
        let path = self.state_path(&sent.key());
        let mut latest = self
            .read_json::<StatusState>(&path)
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?
            .ok_or_else(|| ApiError::Invalid("queued job disappeared".to_string()))?;
        if latest.seq == sent.seq && self.inner.role.is_leader() {
            latest.last_sent_seq = sent.seq;
            latest.next_reconcile_at = Utc::now()
                + ChronoDuration::from_std(self.inner.timing.lock().reconcile_after)
                    .unwrap_or_default();
            latest.next_attempt_at = Utc::now();
            latest.retry_count = 0;
            latest.last_error = None;
            latest.epoch = self.next_epoch();
            if latest.state.is_terminal() {
                latest.terminal_at.get_or_insert_with(Utc::now);
            }
            self.write_json(&path, &latest)
                .await
                .map_err(|error| ApiError::Transport(error.to_string()))?;
            if latest.state.is_terminal() {
                self.inner.reconciled_terminals.lock().insert(latest.key());
            }
            self.schedule_state(&latest);
        }
        Ok(())
    }

    async fn handle_api_error(&self, queued: &StatusState, error: ApiError) {
        let _guard = self.inner.write_lock.lock().await;
        let path = self.state_path(&queued.key());
        let Ok(Some(mut state)) = self.read_json::<StatusState>(&path).await else {
            return;
        };
        if state.seq != queued.seq || state.epoch != queued.epoch {
            return;
        }
        let not_found = matches!(&error, ApiError::Response(response) if response.status == 404);
        if not_found {
            if state.state == CommitState::Error {
                state.last_error = Some("github_not_found".to_string());
            } else {
                state.seq = state.seq.saturating_add(1);
                state.last_error = None;
            }
            state.state = CommitState::Error;
            state.description = "GitHub run or job not found".to_string();
            state.terminal_at = Some(Utc::now());
            state.next_attempt_at = Utc::now();
            self.inner.metrics.record_github_status_post("not_found");
        } else {
            let retryable = match &error {
                ApiError::Response(response) => retryable_response(response),
                _ => true,
            };
            let retry_after = match &error {
                ApiError::Response(response) => retry_delay(response),
                _ => None,
            };
            if let ApiError::Response(response) = &error {
                if !retryable && matches!(response.status, 401 | 403) {
                    state.last_error = Some("github_permission_or_installation".to_string());
                    state.terminal_at = Some(Utc::now());
                    self.inner.metrics.record_github_status_post("forbidden");
                }
            }
            if state.last_error.is_none() {
                let jitter = fastrand::u64(0..=1000);
                let delay = retry_after.unwrap_or_else(|| {
                    Duration::from_millis(
                        (1000u64 << state.retry_count.min(6)).saturating_add(jitter),
                    )
                });
                state.retry_count = state.retry_count.saturating_add(1);
                state.next_attempt_at = Utc::now()
                    + ChronoDuration::from_std(delay.min(Duration::from_secs(15 * 60)))
                        .unwrap_or_default();
                self.inner.metrics.record_github_status_post("retry");
            }
        }
        state.updated_at = Utc::now();
        state.epoch = self.next_epoch();
        self.schedule_state(&state);
        if let Err(error) = self.write_json(&path, &state).await {
            warn!("Could not persist GitHub API retry: {error}");
        }
        drop(_guard);
        if not_found && state.last_error.is_none() {
            if let Err(error) = Box::pin(self.post_state(state, true)).await {
                warn!("Could not close a missing GitHub job: {error}");
            }
        } else if state.retry_count >= 8 && state.last_error.is_none() {
            warn!("GitHub status validation keeps failing for a queued job: {error}");
        }
    }

    async fn process_delivery(&self, delivery: &WebhookDelivery) -> Result<bool, ApiError> {
        let job: WorkflowJob = serde_json::from_value(delivery.payload["workflow_job"].clone())
            .map_err(|error| ApiError::Invalid(error.to_string()))?;
        let Some(repository) = delivery.payload["repository"]["full_name"].as_str() else {
            return Ok(true);
        };
        let repository_id = delivery.payload["repository"]["id"]
            .as_u64()
            .map(|id| id.to_string());
        let Some(tenant) = (self.inner.map_tenant)(repository, repository_id.as_deref()) else {
            return Ok(true);
        };
        if (self.inner.disabled)(&tenant) {
            return Ok(false);
        }
        let key = StatusKey {
            tenant: tenant.as_str().to_string(),
            run_id: job.run_id,
            attempt: job.run_attempt,
            context_hash: sha256_hex(format!("FerrisBuild {}", job.name).as_bytes()),
        };
        let Some(state) = self
            .read_json::<StatusState>(&self.state_path(&key))
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?
        else {
            return Ok(false);
        };
        if state.repository != repository || state.job_name != job.name {
            return Ok(true);
        }
        if state.last_error.is_some()
            || (state.state.is_terminal() && state.last_sent_seq >= state.seq)
        {
            return Ok(true);
        }
        if Utc::now() < state.next_attempt_at {
            return Ok(false);
        }
        self.process_job(&state, Some(&job)).await?;
        let Some(latest) = self
            .read_json::<StatusState>(&self.state_path(&key))
            .await
            .map_err(|error| ApiError::Transport(error.to_string()))?
        else {
            return Ok(false);
        };
        Ok(latest.last_sent_seq >= latest.seq && latest.last_error.is_none())
    }

    async fn update_delivery_from_state(&self, delivery: &mut WebhookDelivery) {
        let Some(key) = delivery_job_key(delivery) else {
            return;
        };
        let Ok(Some(state)) = self.read_json::<StatusState>(&self.state_path(&key)).await else {
            return;
        };
        delivery.next_attempt_at = Some(state.next_attempt_at);
        delivery.last_error = state.last_error.clone();
        if state.last_error.is_some()
            || (state.state.is_terminal() && state.last_sent_seq >= state.seq)
        {
            delivery.processed_at = Some(Utc::now());
        }
    }

    async fn process_delivery_path(&self, path: &ObjectPath) {
        let Ok(Some(mut delivery)) = self.read_json::<WebhookDelivery>(path).await else {
            self.inner.pending_deliveries.lock().remove(path);
            return;
        };
        if delivery.processed_at.is_some() || delivery.last_error.is_some() {
            self.inner.pending_deliveries.lock().remove(path);
            return;
        }
        self.inner
            .pending_deliveries
            .lock()
            .insert(path.clone(), delivery.next_attempt_at);
        if delivery
            .next_attempt_at
            .is_some_and(|attempt| attempt > Utc::now())
        {
            return;
        }
        match self.process_delivery(&delivery).await {
            Ok(true) => {
                delivery.processed_at = Some(Utc::now());
            }
            Ok(false) => {
                self.update_delivery_from_state(&mut delivery).await;
            }
            Err(error) => {
                if let Some(key) = delivery_job_key(&delivery) {
                    if let Ok(Some(state)) =
                        self.read_json::<StatusState>(&self.state_path(&key)).await
                    {
                        self.handle_api_error(&state, error).await;
                    }
                }
                self.update_delivery_from_state(&mut delivery).await;
            }
        }
        if delivery.processed_at.is_none()
            && delivery.next_attempt_at.is_none_or(|due| due <= Utc::now())
        {
            delivery.next_attempt_at = Some(
                Utc::now()
                    + ChronoDuration::from_std(self.inner.timing.lock().reconcile_after)
                        .unwrap_or_default(),
            );
        }
        {
            let mut pending = self.inner.pending_deliveries.lock();
            if delivery.processed_at.is_some() || delivery.last_error.is_some() {
                pending.remove(path);
            } else {
                pending.insert(path.clone(), delivery.next_attempt_at);
            }
        }
        if let Err(error) = self.write_json(path, &delivery).await {
            warn!("Could not update GitHub delivery state: {error}");
        }
    }

    async fn process_due_deliveries(&self) {
        let paths: Vec<ObjectPath> = self
            .inner
            .pending_deliveries
            .lock()
            .iter()
            .filter(|(_, due)| due.is_none_or(|due| due <= Utc::now()))
            .map(|(path, _)| path.clone())
            .collect();
        for path in paths {
            self.process_delivery_path(&path).await;
        }
    }

    async fn process_deliveries(&self) {
        let paths = match self.list_paths("webhook-deliveries/").await {
            Ok(paths) => paths,
            Err(error) => {
                warn!("Could not list GitHub webhook deliveries: {error}");
                return;
            }
        };
        for path in paths {
            self.process_delivery_path(&path).await;
        }
    }

    async fn process_due_states(&self) {
        for key in self.due_states() {
            let path = self.state_path(&key);
            if let Ok(Some(state)) = self.read_json::<StatusState>(&path).await {
                self.publish_state(&state).await;
            } else {
                self.inner.active_states.lock().remove(&key);
            }
        }
    }

    async fn process_states(&self) {
        let paths = match self.list_paths("status-queue/").await {
            Ok(paths) => paths,
            Err(error) => {
                warn!("Could not list GitHub status queue: {error}");
                return;
            }
        };
        for path in paths {
            if let Ok(Some(state)) = self.read_json::<StatusState>(&path).await {
                self.schedule_state(&state);
                self.publish_state(&state).await;
            }
        }
    }

    async fn list_paths(&self, prefix: &str) -> Result<Vec<ObjectPath>> {
        let mut paths: Vec<ObjectPath> = self
            .inner
            .store
            .list(Some(&self.path(prefix)))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await?;
        paths.sort();
        Ok(paths)
    }

    async fn sync_existing_builds(&self) -> Result<()> {
        if !self.inner.storage.history_loaded() {
            return Ok(());
        }
        let builds = self.inner.storage.list_builds().await?;
        for build in builds {
            if build.metadata.get("JOB_NAME_EXPLICIT").map(String::as_str) != Some("true") {
                continue;
            }
            if let Some(summary) = self.inner.storage.get_build(&build.invocation_id).await? {
                self.observe_build(&summary).await;
            }
        }
        Ok(())
    }

    async fn update_pending_age(&self) {
        let now = Utc::now();
        let mut oldest = 0;
        for path in self.list_paths("status-queue/").await.unwrap_or_default() {
            if let Ok(Some(state)) = self.read_json::<StatusState>(&path).await {
                if state.state == CommitState::Pending {
                    oldest = oldest.max(
                        now.signed_duration_since(state.created_at)
                            .num_seconds()
                            .max(0),
                    );
                }
            }
        }
        self.inner.metrics.set_github_status_pending_age(oldest);
    }

    pub async fn sweep_expired(&self) -> Result<()> {
        if !self.inner.role.is_leader() {
            return Ok(());
        }
        let cutoff = Utc::now()
            - ChronoDuration::from_std(self.inner.timing.lock().retention).unwrap_or_default();
        for path in self.list_paths("webhook-deliveries/").await? {
            if let Some(delivery) = self.read_json::<WebhookDelivery>(&path).await? {
                if delivery.received_at < cutoff {
                    self.inner.store.delete(&path).await?;
                    self.inner.pending_deliveries.lock().remove(&path);
                }
            }
        }
        for path in self.list_paths("ci-deliveries/").await? {
            if let Some(delivery) = self.read_json::<CiWebhookDelivery>(&path).await? {
                if delivery.received_at < cutoff {
                    self.inner.store.delete(&path).await?;
                }
            }
        }
        for path in self.list_paths("ci-approvals/").await? {
            if let Some(approval) = self.read_json::<Value>(&path).await? {
                if approval_timestamp(&approval).is_some_and(|at| at < cutoff) {
                    self.inner.store.delete(&path).await?;
                }
            }
        }
        for path in self.list_paths("status-queue/").await? {
            if let Some(state) = self.read_json::<StatusState>(&path).await? {
                if state.terminal_at.is_some_and(|at| at < cutoff) {
                    self.inner.store.delete(&path).await?;
                }
            }
        }
        Ok(())
    }

    pub async fn run_once(&self) {
        if !self.inner.role.is_leader() || !self.inner.config.enabled {
            return;
        }
        self.process_deliveries().await;
        self.process_states().await;
        self.update_pending_age().await;
    }

    pub async fn run(&self) {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        let mut synced = false;
        let mut full_scan_at = std::time::Instant::now();
        let mut sweep_at = std::time::Instant::now();
        loop {
            tokio::select! {
                _ = self.inner.role.closed() => break,
                _ = interval.tick() => {
                    if !self.inner.role.is_leader() {
                        synced = false;
                        continue;
                    }
                    if !synced {
                        self.inner.reconciled_terminals.lock().clear();
                        if let Err(error) = self.sync_native_run_id_floor().await {
                            warn!("Could not synchronize native CI run_id floor: {error}");
                        }
                        match self.sync_existing_builds().await {
                            Ok(()) if self.inner.storage.history_loaded() => {
                                synced = true;
                                info!("GitHub Commit Status queue synchronized with BES");
                            }
                            Ok(()) => continue,
                            Err(error) => {
                                warn!("Could not synchronize GitHub statuses with BES: {error}");
                                continue;
                            }
                        }
                    }
                    if !self.inner.config.enabled {
                        continue;
                    }
                    self.process_due_deliveries().await;
                    self.process_due_states().await;
                    if full_scan_at.elapsed() >= Duration::from_secs(30) {
                        self.run_once().await;
                        full_scan_at = std::time::Instant::now();
                    }
                    if sweep_at.elapsed() >= Duration::from_secs(3600) {
                        if let Err(error) = self.sweep_expired().await {
                            warn!("Could not expire GitHub status queue entries: {error}");
                        }
                        sweep_at = std::time::Instant::now();
                    }
                }
            }
        }
    }

    #[cfg(test)]
    fn with_timing(self, retention: Duration, reconcile_after: Duration) -> Self {
        let mut timing = self.inner.timing.lock();
        timing.retention = retention;
        timing.reconcile_after = reconcile_after;
        timing.max_pending_age = Duration::from_secs(3600);
        drop(timing);
        self
    }
}

fn parse_target_url_run_attempt(target_url: &str) -> Option<(u64, u32)> {
    let without_fragment = target_url.split('#').next()?;
    let (_, query) = without_fragment.split_once('?')?;
    let mut run_id: Option<u64> = None;
    let mut attempt: Option<u32> = None;
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            continue;
        };
        match key {
            "run_id" => {
                if run_id.is_some() {
                    return None;
                }
                let parsed = value.parse::<u64>().ok()?;
                if parsed == 0 {
                    return None;
                }
                run_id = Some(parsed);
            }
            "attempt" => {
                if attempt.is_some() {
                    return None;
                }
                let parsed = value.parse::<u32>().ok()?;
                if parsed == 0 {
                    return None;
                }
                attempt = Some(parsed);
            }
            _ => {}
        }
    }
    Some((run_id?, attempt?))
}

fn retryable_response(response: &GitHubResponse) -> bool {
    response.status == 429
        || response.status >= 500
        || (response.status == 403
            && (response
                .headers
                .get("x-ratelimit-remaining")
                .map(String::as_str)
                == Some("0")
                || response.headers.contains_key("retry-after")))
}

fn retry_delay(response: &GitHubResponse) -> Option<Duration> {
    let retry_after = response
        .headers
        .get("retry-after")
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs);
    let reset = response
        .headers
        .get("x-ratelimit-reset")
        .and_then(|value| value.parse::<i64>().ok())
        .map(|at| Duration::from_secs((at - Utc::now().timestamp()).max(0) as u64));
    if retryable_response(response) {
        retry_after.or(reset)
    } else {
        None
    }
}

fn delivery_job_key(delivery: &WebhookDelivery) -> Option<StatusKey> {
    let job: WorkflowJob = serde_json::from_value(delivery.payload["workflow_job"].clone()).ok()?;
    Some(StatusKey {
        tenant: delivery.tenant.clone(),
        run_id: job.run_id,
        attempt: job.run_attempt,
        context_hash: sha256_hex(format!("FerrisBuild {}", job.name).as_bytes()),
    })
}

fn is_native_ci_metadata(metadata: &BTreeMap<String, String>) -> bool {
    metadata.get(NATIVE_CI_SOURCE_KEY).map(String::as_str) == Some(NATIVE_CI_SOURCE_VALUE)
}

fn matches_native_ci_webhook(
    event_type: &str,
    payload: &Value,
    target: &NativeCiTenantTarget,
    configured_app_id: Option<u64>,
) -> bool {
    match event_type {
        "push" => {
            payload["deleted"].as_bool() != Some(true)
                && payload["ref"]
                    .as_str()
                    .and_then(|r| r.strip_prefix("refs/heads/"))
                    == Some(target.default_branch.as_str())
        }
        "pull_request" => match payload["action"].as_str() {
            Some("opened" | "synchronize" | "reopened" | "closed") => true,
            Some("labeled") => payload["label"]["name"].as_str() == Some(NATIVE_CI_APPROVAL_LABEL),
            _ => false,
        },
        "check_run" => {
            payload["action"].as_str() == Some("requested_action")
                && payload["requested_action"]["identifier"].as_str()
                    == Some(NATIVE_CI_APPROVAL_ACTION_ID)
                && configured_app_id.is_some_and(|expected| {
                    payload["check_run"]["app"]["id"].as_u64() == Some(expected)
                })
        }
        "issue_comment" => {
            payload["action"].as_str() == Some("created")
                && !payload["issue"]["pull_request"].is_null()
                && payload["comment"]["body"]
                    .as_str()
                    .is_some_and(is_ferris_rerun_comment)
        }
        _ => false,
    }
}

fn extract_native_run_id_from_path(full_path: &str, root_prefix: &str) -> Option<u64> {
    let relative = full_path.strip_prefix(root_prefix)?;
    let mut parts = relative.split('/');
    let _tenant = parts.next()?;
    let run_id_segment = parts.next()?;
    let run_id_str = run_id_segment
        .strip_suffix(".json")
        .unwrap_or(run_id_segment);
    let run_id = run_id_str.parse::<u64>().ok()?;
    (run_id >= NATIVE_CI_RUN_ID_MIN).then_some(run_id)
}

fn approval_timestamp(value: &Value) -> Option<DateTime<Utc>> {
    ["approved_at", "updated_at", "created_at"]
        .iter()
        .filter_map(|field| value.get(*field).and_then(Value::as_str))
        .filter_map(|raw| DateTime::parse_from_rfc3339(raw).ok())
        .map(|dt| dt.with_timezone(&Utc))
        .max()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BesConfig;
    use object_store::memory::InMemory;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};

    const TEST_KEY: &str = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEAzuvhnSpbFsCGQW7YoPP/UZ9MDj7K4tYhnza4Xzqs/RpuThtC\nGULbWvGX1duOsW4o+mWr/W7i3Le+p8g3sEvx8W2FMQYKVJUUt18i8qv+pkuZ0Yk6\nallXlDLvDppRQuT/OD+QhKTeAvo5nYnmGlNYE7cG+sTHIROSJqyR812/bl9gSnrJ\nKnIvYdW1KZkWnkt5SlAqsgJD4dEKhiNnEy2L61yRp1MXfKzTcghGdHM9BicEuuqk\nDvicPER+t/TbeCIXpyAJjTq0MxuChTNtIDlR2Rs0ZWGJfJJI+KIMRkZnZ7Imvky4\nnoxXZXQO/TIKsKyx134AuS4hd6YhHLPoVwairQIDAQABAoIBAQDLLuJmsq2pJLlw\nTQkY2x7tpi9Hma8dmMiBD3lxwSsWibqgpbF9HqJIpgzDKYnvfk1suyNsg1LvCtqC\n5F6SlbBosnNkFRtVvOIPwbKOegdegcPz9f1PapVN58nIHA4JUtWuBPTC2yVJ5S1o\nHX2+gfJtwX5wBYPHXfFYWoIiZ/7Ov8LBfEq4oUJGY1HvO6Lxt1RnmeglaHBjt4sU\nfKYh7tV4vMu/Vtx5/DTn2gko3ZlgBpqSfzie/kyWw47SMgpO9lzZ/HQUwiqLpAqt\nPAbDUchb8w/GuDuRxAQySgkeIQMQxLi4LRWhIv2cloxaqQM49N7ZUuNk3qZAsaXU\n8BmeX0DhAoGBAOlEcv1yxk/4esPdmasQShYq9fWH0fiODnJtGhzQYg6VQ2Sbp4bj\njXHSl0O+SCCWVc7O1X0anlriOfh2HYO1cF5d+WlPsM9Hz0cNngGSvKKbp4GZjTaF\npCQaIQ/u60gU/QMCkmXVeVPvxqkG9FBnqSVsAeYYycuLfpVpHn1f1C61AoGBAOMW\nJ0DhKqVWV3v+YCZf91ysn7mqKx2ZSfXXM1PmwzvHlVVNkXo66VcATKi3ZAAWLwbb\nfa/m/JHW63QXIySI+VJVC0fOq08G0tg0nDoCMXLj1igN6Ky3sFAuWLbWADscVhkM\ndJGjTNXpnwaaXtFQduKYhHeOEJnauyEsuk3dPqcZAoGAM0PSzbaitMKUIGWcNwce\ncR7B7VMLJ0f5DtbBbWGymyfcpsi6mZ9632/7xGyWJ2tCsm+sZZErCig7u0oiFGcU\nqfiXLrjPz84lVKU+e3QHNulkd8wKR9g5CaIgcAL+/Fl4fWfcSrsOrg69JzqbCOyv\nNMU26Z27A5vFlwqCI+WimR0CgYA601VN0EZs2CYHf8jGiBubDTi/Lt7GZxwqrBmm\nxWOTy8racyKZaENj/zbcic1E3HpIK3mupIaO/P63bvryju0PL+qhKl9kNF9QFKjX\nuhO3MGActiWtAFSTIL5odp1OsrN2/6v+wi+4RjGk0z52uIJjhqDiG5IfWPMaz+xf\nGU4OmQKBgQDLSsYoFMrsTd5fmak2Y/8R/Q6MkE1Yf6HAJSK0j5eNglcGx1qg+wE4\nTQ96NZXOLfSqO2iQc81VBqORo5KICpfJBOqKHQKma730CLIZJh5NMSsXwP6WNfmC\nkKUyE0q8BILjt7yaJXHzlsHGYaMHU4HEVPUefAFF8/6A/9PVEboslg==\n-----END RSA PRIVATE KEY-----\n";

    #[derive(Debug, Clone)]
    struct Call {
        method: reqwest::Method,
        path: String,
        body: Option<Value>,
    }

    #[derive(Default)]
    struct MockTransport {
        responses: std::sync::Mutex<VecDeque<(reqwest::Method, String, GitHubResponse)>>,
        calls: std::sync::Mutex<Vec<Call>>,
    }

    impl MockTransport {
        fn push(&self, method: reqwest::Method, path: impl Into<String>, body: Value) {
            self.push_response(method, path, 200, body, BTreeMap::new());
        }

        fn push_response(
            &self,
            method: reqwest::Method,
            path: impl Into<String>,
            status: u16,
            body: Value,
            headers: BTreeMap<String, String>,
        ) {
            self.responses.lock().unwrap().push_back((
                method,
                path.into(),
                GitHubResponse {
                    status,
                    headers,
                    body,
                },
            ));
        }

        fn status_posts(&self) -> Vec<Value> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| {
                    call.method == reqwest::Method::POST && call.path.contains("/statuses/")
                })
                .filter_map(|call| call.body.clone())
                .collect()
        }
    }

    #[async_trait]
    impl GitHubTransport for MockTransport {
        async fn request(
            &self,
            method: reqwest::Method,
            path: &str,
            _token: &str,
            body: Option<Value>,
        ) -> Result<GitHubResponse> {
            self.calls.lock().unwrap().push(Call {
                method: method.clone(),
                path: path.to_string(),
                body,
            });
            let (expected_method, expected_path, response) = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| panic!("unexpected GitHub request: {method} {path}"));
            assert_eq!(method, expected_method);
            assert_eq!(path, expected_path);
            Ok(response)
        }
    }

    struct Fixture {
        _temp: tempfile::TempDir,
        service: GitHubStatusService,
        transport: Arc<MockTransport>,
        control: rbe_core::role::RoleControl,
        disabled: Arc<AtomicBool>,
    }

    fn config(enabled: bool) -> GitHubStatusConfig {
        GitHubStatusConfig {
            enabled,
            app_id: Some("12345".to_string()),
            private_key: Some(TEST_KEY.as_bytes().to_vec()),
            webhook_secrets: vec![b"webhook-test-secret".to_vec()],
            webhook_hosts: Vec::new(),
            api_url: "https://api.github.test".to_string(),
            builds_url: "https://app.ferris.build/builds".to_string(),
        }
    }

    async fn fixture(enabled: bool) -> Fixture {
        let temp = tempfile::tempdir().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().join("bes"),
            ..Default::default()
        })
        .await
        .unwrap();
        let transport = Arc::new(MockTransport::default());
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (control, role) = Role::new(true);
        let disabled = Arc::new(AtomicBool::new(false));
        let disabled_check = disabled.clone();
        let service = GitHubStatusService::new(
            config(enabled),
            storage,
            transport.clone(),
            GitHubStatusDependencies {
                store: store.clone(),
                prefix: "prod/".to_string(),
                role,
                map_tenant: Arc::new(|_, _| Tenant::parse("gh-acme-repo")),
                disabled: Arc::new(move |_| disabled_check.load(Ordering::Acquire)),
                metrics: Arc::new(Metrics::new()),
            },
        );
        Fixture {
            _temp: temp,
            service,
            transport,
            control,
            disabled,
        }
    }

    fn summary() -> BuildSummary {
        BuildSummary {
            invocation_id: "inv-1".to_string(),
            tenant: "gh-acme-repo".to_string(),
            status: BuildStatus::InProgress,
            total_actions: 5,
            cached_actions: 2,
            targets: vec!["//a:a".to_string()],
            metadata: BTreeMap::from([
                (
                    "REPO_URL".to_string(),
                    "https://github.com/acme/repo".to_string(),
                ),
                ("COMMIT_SHA".to_string(), "a".repeat(40)),
                ("JOB_NAME".to_string(), "test linux".to_string()),
                ("JOB_NAME_EXPLICIT".to_string(), "true".to_string()),
                ("GITHUB_RUN_ID".to_string(), "123".to_string()),
                ("GITHUB_RUN_ATTEMPT".to_string(), "2".to_string()),
            ]),
            ..Default::default()
        }
    }

    fn workflow_job(sha: &str, status: &str, conclusion: Option<&str>) -> Value {
        json!({
            "id": 55,
            "run_id": 123,
            "run_attempt": 2,
            "name": "test linux",
            "head_sha": sha,
            "status": status,
            "conclusion": conclusion,
        })
    }

    fn queue_tokens(fixture: &Fixture) {
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/installation",
            json!({"id": 42}),
        );
        fixture.transport.push(
            reqwest::Method::POST,
            "/app/installations/42/access_tokens",
            json!({
                "token": "test-installation-token",
                "expires_at": (Utc::now() + ChronoDuration::hours(1)).to_rfc3339(),
            }),
        );
    }

    fn queue_validation(fixture: &Fixture, run_sha: &str, status: &str, conclusion: Option<&str>) {
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123",
            json!({
                "head_sha": run_sha,
                "event": "push",
                "pull_requests": [],
            }),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/2/jobs?per_page=100&page=1",
            json!({"jobs": [workflow_job(run_sha, status, conclusion)]}),
        );
    }

    fn queue_status_post(fixture: &Fixture, sha: &str, remote: Value) {
        fixture.transport.push(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            json!({"statuses": remote}),
        );
        fixture.transport.push_response(
            reqwest::Method::POST,
            format!("/repos/acme/repo/statuses/{sha}"),
            201,
            json!({}),
            BTreeMap::new(),
        );
    }

    fn signed_headers(body: &[u8]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("x-github-event", "workflow_job".parse().unwrap());
        headers.insert("x-github-delivery", "delivery-1".parse().unwrap());
        headers.insert(
            "x-hub-signature-256",
            format!(
                "sha256={}",
                hex::encode(hmac_sha256(b"webhook-test-secret", body))
            )
            .parse()
            .unwrap(),
        );
        headers
    }

    #[test]
    fn hmac_and_exact_host_checks_preserve_the_webhook_boundary() {
        let body = b"The quick brown fox jumps over the lazy dog";
        let expected = "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8";
        assert_eq!(hex::encode(hmac_sha256(b"key", body)), expected);
        assert!(valid_signature(b"key", body, &format!("sha256={expected}")));
        let long_secret = vec![b'x'; 65];
        let signature = format!("sha256={}", hex::encode(hmac_sha256(&long_secret, body)));
        assert!(valid_signature(&long_secret, body, &signature));
        assert!(!valid_signature(b"key", body, "sha256=00"));
        assert!(!valid_signature(
            b"key",
            b"tampered",
            &format!("sha256={expected}")
        ));
        let hosts = vec!["app.ferris.build".to_string()];
        assert!(host_allowed(&hosts, Some("app.ferris.build")));
        assert!(host_allowed(&hosts, Some("app.ferris.build:443")));
        assert!(!host_allowed(&hosts, Some("app.ferris.build.evil.test")));
        assert!(!host_allowed(&hosts, None));
        assert!(host_allowed(&[], Some("127.0.0.1:31080")));
    }

    #[test]
    fn repository_urls_queries_and_rate_limits_are_validated() {
        assert_eq!(
            RepoCoordinates::parse("https://github.com/acme/repo.git")
                .unwrap()
                .full_name,
            "acme/repo"
        );
        assert!(RepoCoordinates::parse("git@github.com:acme/repo.git").is_err());
        assert!(RepoCoordinates::parse("https://github.com/acme/repo/other").is_err());
        assert_eq!(
            url_encode("test linux/x% +ñ"),
            "test%20linux%2Fx%25%20%2B%C3%B1"
        );
        let rate_limited = GitHubResponse {
            status: 403,
            headers: BTreeMap::from([("x-ratelimit-remaining".to_string(), "0".to_string())]),
            body: Value::Null,
        };
        assert!(retryable_response(&rate_limited));
        let forbidden = GitHubResponse {
            status: 403,
            headers: BTreeMap::new(),
            body: Value::Null,
        };
        assert!(!retryable_response(&forbidden));
    }

    #[tokio::test]
    async fn webhook_persists_before_accepting_and_deduplicates() {
        let fixture = fixture(false).await;
        let body = serde_json::to_vec(&json!({
            "workflow_job": workflow_job(&"a".repeat(40), "completed", Some("success")),
            "repository": {"full_name": "acme/repo", "id": 999},
        }))
        .unwrap();
        let headers = signed_headers(&body);
        assert_eq!(
            fixture.service.webhook(&headers, &body).await.0,
            StatusCode::ACCEPTED
        );
        assert!(fixture
            .service
            .read_json::<WebhookDelivery>(
                &fixture.service.delivery_path("gh-acme-repo", "delivery-1")
            )
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            fixture.service.webhook(&headers, &body).await.0,
            StatusCode::OK
        );
        assert!(fixture.transport.calls.lock().unwrap().is_empty());
        let mut bad = headers;
        bad.insert(
            "x-hub-signature-256",
            "sha256=0000000000000000000000000000000000000000000000000000000000000000"
                .parse()
                .unwrap(),
        );
        assert_eq!(
            fixture.service.webhook(&bad, &body).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            fixture
                .service
                .webhook(&HeaderMap::new(), &vec![b'x'; MAX_WEBHOOK_BODY_BYTES + 1])
                .await
                .0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
    }

    #[tokio::test]
    async fn bep_never_concludes_a_job_before_the_validated_workflow_job() {
        let fixture = fixture(true).await;
        let mut build = summary();
        let sha = "a".repeat(40);
        assert!(fixture.service.record_build(&build).await.unwrap());
        assert!(!fixture.service.record_build(&build).await.unwrap());
        assert!(fixture.transport.calls.lock().unwrap().is_empty());

        queue_tokens(&fixture);
        queue_validation(&fixture, &sha, "in_progress", None);
        queue_status_post(&fixture, &sha, json!([]));
        fixture.service.run_once().await;
        build.status = BuildStatus::Success;
        assert!(fixture.service.record_build(&build).await.unwrap());
        queue_validation(&fixture, &sha, "in_progress", None);
        queue_status_post(&fixture, &sha, json!([]));
        fixture.service.run_once().await;
        assert_eq!(
            fixture
                .transport
                .status_posts()
                .iter()
                .map(|body| body["state"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["pending", "pending"]
        );

        let body = serde_json::to_vec(&json!({
            "workflow_job": workflow_job(&sha, "completed", Some("success")),
            "repository": {"full_name": "acme/repo", "id": 999},
        }))
        .unwrap();
        let headers = signed_headers(&body);
        assert_eq!(
            fixture.service.webhook(&headers, &body).await.0,
            StatusCode::ACCEPTED
        );
        queue_validation(&fixture, &sha, "completed", Some("success"));
        queue_status_post(&fixture, &sha, json!([]));
        fixture.service.run_once().await;
        let posts = fixture.transport.status_posts();
        assert_eq!(posts.last().unwrap()["state"], "success");
        assert_eq!(posts.last().unwrap()["context"], "FerrisBuild test linux");
        assert!(posts.last().unwrap()["target_url"]
            .as_str()
            .unwrap()
            .contains("job=test%20linux&run_id=123&attempt=2"));
        assert!(fixture
            .service
            .read_json::<WebhookDelivery>(
                &fixture.service.delivery_path("gh-acme-repo", "delivery-1")
            )
            .await
            .unwrap()
            .unwrap()
            .processed_at
            .is_some());
        assert_eq!(
            fixture.service.webhook(&headers, &body).await.0,
            StatusCode::OK
        );
        let calls = fixture.transport.calls.lock().unwrap().len();
        fixture.service.run_once().await;
        assert_eq!(fixture.transport.calls.lock().unwrap().len(), calls);
    }

    #[tokio::test]
    async fn pull_request_posts_only_to_the_validated_head_not_the_merge_sha() {
        let fixture = fixture(true).await;
        let mut build = summary();
        let head = "b".repeat(40);
        let merge = "c".repeat(40);
        build
            .metadata
            .insert("PR_NUMBER".to_string(), "77".to_string());
        build
            .metadata
            .insert("COMMIT_SHA".to_string(), head.clone());
        fixture.service.record_build(&build).await.unwrap();
        queue_tokens(&fixture);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123",
            json!({
                "head_sha": merge,
                "event": "pull_request",
                "pull_requests": [{"number": 77, "head": {"sha": head}}],
            }),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/2/jobs?per_page=100&page=1",
            json!({"jobs": [workflow_job(&merge, "in_progress", None)]}),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/pulls/77",
            json!({"head": {"sha": head}, "merge_commit_sha": merge}),
        );
        queue_status_post(&fixture, &head, json!([]));
        fixture.service.run_once().await;
        let posts = fixture.transport.status_posts();
        assert_eq!(posts.len(), 1);
        assert!(posts[0]["target_url"]
            .as_str()
            .unwrap()
            .contains(&format!("commit={head}")));
        assert!(!posts[0]["target_url"].as_str().unwrap().contains(&merge));
        assert!(fixture
            .transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| !call.path.contains("/contents")));
    }

    #[tokio::test]
    async fn real_pull_request_heads_are_accepted_with_or_without_merge_sha() {
        for merge_commit in [Some("c".repeat(40)), None] {
            let fixture = fixture(true).await;
            let mut build = summary();
            let head = "b".repeat(40);
            build
                .metadata
                .insert("PR_NUMBER".to_string(), "77".to_string());
            build
                .metadata
                .insert("COMMIT_SHA".to_string(), head.clone());
            fixture.service.record_build(&build).await.unwrap();
            queue_tokens(&fixture);
            fixture.transport.push(
                reqwest::Method::GET,
                "/repos/acme/repo/actions/runs/123",
                json!({
                    "head_sha": head,
                    "event": "pull_request",
                    "pull_requests": [{"number": 77, "head": {"sha": head}}],
                }),
            );
            fixture.transport.push(
                reqwest::Method::GET,
                "/repos/acme/repo/actions/runs/123/attempts/2/jobs?per_page=100&page=1",
                json!({"jobs": [workflow_job(&head, "completed", Some("success"))]}),
            );
            fixture.transport.push(
                reqwest::Method::GET,
                "/repos/acme/repo/pulls/77",
                json!({"head": {"sha": head}, "merge_commit_sha": merge_commit}),
            );
            queue_status_post(&fixture, &head, json!([]));
            fixture.service.run_once().await;
            let posts = fixture.transport.status_posts();
            assert_eq!(posts.len(), 1);
            assert_eq!(posts[0]["state"], "success");
            assert!(posts[0]["target_url"]
                .as_str()
                .unwrap()
                .contains(&format!("commit={head}")));
        }
    }

    #[tokio::test]
    async fn pr_number_must_belong_to_the_workflow_run() {
        let fixture = fixture(true).await;
        let mut build = summary();
        build
            .metadata
            .insert("PR_NUMBER".to_string(), "99".to_string());
        build
            .metadata
            .insert("COMMIT_SHA".to_string(), "b".repeat(40));
        fixture.service.record_build(&build).await.unwrap();
        queue_tokens(&fixture);
        let merge = "c".repeat(40);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123",
            json!({
                "head_sha": merge,
                "event": "pull_request",
                "pull_requests": [{"number": 77, "head": {"sha": "b".repeat(40)}}],
            }),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/2/jobs?per_page=100&page=1",
            json!({"jobs": [workflow_job(&merge, "completed", Some("success"))]}),
        );
        fixture.service.run_once().await;
        assert!(fixture.transport.status_posts().is_empty());
        assert!(fixture
            .transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| !call.path.contains("/pulls/")));
    }

    #[tokio::test]
    async fn an_advanced_pr_keeps_the_result_on_the_historical_head() {
        let fixture = fixture(true).await;
        let mut build = summary();
        let head = "b".repeat(40);
        let current_head = "d".repeat(40);
        build
            .metadata
            .insert("PR_NUMBER".to_string(), "77".to_string());
        build
            .metadata
            .insert("COMMIT_SHA".to_string(), head.clone());
        fixture.service.record_build(&build).await.unwrap();
        queue_tokens(&fixture);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123",
            json!({
                "head_sha": head,
                "event": "pull_request",
                "pull_requests": [{"number": 77, "head": {"sha": current_head}}],
            }),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/2/jobs?per_page=100&page=1",
            json!({"jobs": [workflow_job(&head, "in_progress", None)]}),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/pulls/77",
            json!({
                "head": {"sha": current_head},
                "merge_commit_sha": "e".repeat(40),
            }),
        );
        queue_status_post(&fixture, &head, json!([]));
        fixture.service.run_once().await;
        let posts = fixture.transport.status_posts();
        assert_eq!(posts.len(), 1);
        assert!(posts[0]["target_url"]
            .as_str()
            .unwrap()
            .contains(&format!("commit={head}")));
        assert!(!posts[0]["target_url"]
            .as_str()
            .unwrap()
            .contains(&current_head));
    }

    #[tokio::test]
    async fn missing_run_closes_as_error_without_retrying() {
        let fixture = fixture(true).await;
        let build = summary();
        fixture.service.record_build(&build).await.unwrap();
        let key = fixture.service.build_key(&build).unwrap().unwrap();
        let path = fixture.service.state_path(&key);
        let state = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        queue_tokens(&fixture);
        let sha = "a".repeat(40);
        fixture.transport.push_response(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            200,
            json!({"statuses": []}),
            BTreeMap::new(),
        );
        fixture.transport.push_response(
            reqwest::Method::POST,
            format!("/repos/acme/repo/statuses/{sha}"),
            201,
            json!({"state": "error"}),
            BTreeMap::new(),
        );
        fixture
            .service
            .handle_api_error(
                &state,
                ApiError::Response(GitHubResponse {
                    status: 404,
                    headers: BTreeMap::new(),
                    body: json!({"message": "not found"}),
                }),
            )
            .await;
        let closed = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(closed.state, CommitState::Error);
        assert_eq!(closed.retry_count, 0);
        assert_eq!(closed.last_error, None);
        assert_eq!(closed.last_sent_seq, closed.seq);
        assert_eq!(fixture.transport.status_posts().len(), 1);
        assert_eq!(fixture.transport.status_posts()[0]["state"], "error");
        let call_count = fixture.transport.calls.lock().unwrap().len();
        fixture.service.run_once().await;
        assert_eq!(fixture.transport.calls.lock().unwrap().len(), call_count);
    }

    #[tokio::test]
    async fn delivery_backoff_and_terminal_errors_stop_retries() {
        let fixture = fixture(true).await;
        fixture.service.record_build(&summary()).await.unwrap();
        let body = serde_json::to_vec(&json!({
            "workflow_job": workflow_job(&"a".repeat(40), "completed", Some("success")),
            "repository": {"full_name": "acme/repo", "id": 999},
        }))
        .unwrap();
        let headers = signed_headers(&body);
        assert_eq!(
            fixture.service.webhook(&headers, &body).await.0,
            StatusCode::ACCEPTED
        );
        let path = fixture.service.delivery_path("gh-acme-repo", "delivery-1");
        queue_tokens(&fixture);
        queue_validation(&fixture, &"a".repeat(40), "in_progress", None);
        fixture.transport.push_response(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{}/status", "a".repeat(40)),
            429,
            json!({}),
            BTreeMap::from([("retry-after".to_string(), "7".to_string())]),
        );
        fixture.service.process_delivery_path(&path).await;
        let mut delivery = fixture
            .service
            .read_json::<WebhookDelivery>(&path)
            .await
            .unwrap()
            .unwrap();
        assert!(delivery.next_attempt_at.unwrap() > Utc::now() + ChronoDuration::seconds(6));
        let call_count = fixture.transport.calls.lock().unwrap().len();
        fixture.service.process_delivery_path(&path).await;
        assert_eq!(fixture.transport.calls.lock().unwrap().len(), call_count);
        delivery.last_error = Some("github_permission_or_installation".to_string());
        fixture.service.write_json(&path, &delivery).await.unwrap();
        fixture.service.process_delivery_path(&path).await;
        assert_eq!(fixture.transport.calls.lock().unwrap().len(), call_count);
        assert!(!fixture
            .service
            .inner
            .pending_deliveries
            .lock()
            .contains_key(&path));
    }

    #[tokio::test]
    async fn an_orphan_delivery_renews_backoff_after_every_due_attempt() {
        let fixture = fixture(true).await;
        let body = serde_json::to_vec(&json!({
            "workflow_job": workflow_job(&"a".repeat(40), "completed", Some("success")),
            "repository": {"full_name": "acme/repo", "id": 999},
        }))
        .unwrap();
        let headers = signed_headers(&body);
        assert_eq!(
            fixture.service.webhook(&headers, &body).await.0,
            StatusCode::ACCEPTED
        );
        let path = fixture.service.delivery_path("gh-acme-repo", "delivery-1");
        fixture.service.process_delivery_path(&path).await;
        let mut delivery = fixture
            .service
            .read_json::<WebhookDelivery>(&path)
            .await
            .unwrap()
            .unwrap();
        let first_due = delivery.next_attempt_at.unwrap();
        assert!(first_due > Utc::now());
        delivery.next_attempt_at = Some(Utc::now() - ChronoDuration::seconds(1));
        fixture.service.write_json(&path, &delivery).await.unwrap();
        fixture.service.process_delivery_path(&path).await;
        delivery = fixture
            .service
            .read_json::<WebhookDelivery>(&path)
            .await
            .unwrap()
            .unwrap();
        let second_due = delivery.next_attempt_at.unwrap();
        assert!(second_due > first_due);
        assert!(delivery.processed_at.is_none());
        fixture.service.process_due_deliveries().await;
        assert_eq!(
            fixture.service.inner.pending_deliveries.lock().get(&path),
            Some(&Some(second_due))
        );
    }

    #[tokio::test]
    async fn published_states_and_delayed_deliveries_are_not_due_every_tick() {
        let fixture = fixture(true).await;
        fixture.service.record_build(&summary()).await.unwrap();
        let key = fixture.service.build_key(&summary()).unwrap().unwrap();
        let mut state = fixture
            .service
            .read_json::<StatusState>(&fixture.service.state_path(&key))
            .await
            .unwrap()
            .unwrap();
        state.last_sent_seq = state.seq;
        state.next_attempt_at = Utc::now() - ChronoDuration::hours(1);
        state.next_reconcile_at = Utc::now() + ChronoDuration::hours(1);
        fixture.service.schedule_state(&state);
        assert!(fixture.service.due_states().is_empty());
        let path = fixture.service.delivery_path("gh-acme-repo", "delayed");
        fixture
            .service
            .inner
            .pending_deliveries
            .lock()
            .insert(path, Some(Utc::now() + ChronoDuration::hours(1)));
        fixture.service.process_due_deliveries().await;
        assert!(fixture.transport.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn standby_disabled_tenant_and_rate_limit_cannot_publish() {
        let fixture = fixture(true).await;
        fixture.service.record_build(&summary()).await.unwrap();
        fixture.control.set_leader(false);
        fixture.service.run_once().await;
        assert!(fixture.transport.calls.lock().unwrap().is_empty());
        fixture.control.set_leader(true);
        fixture.disabled.store(true, Ordering::Release);
        fixture.service.run_once().await;
        assert!(fixture.transport.calls.lock().unwrap().is_empty());
        fixture.disabled.store(false, Ordering::Release);

        queue_tokens(&fixture);
        let sha = "a".repeat(40);
        queue_validation(&fixture, &sha, "in_progress", None);
        fixture.transport.push(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            json!({"statuses": []}),
        );
        fixture.transport.push_response(
            reqwest::Method::POST,
            format!("/repos/acme/repo/statuses/{sha}"),
            429,
            json!({}),
            BTreeMap::from([("retry-after".to_string(), "7".to_string())]),
        );
        fixture.service.run_once().await;
        let key = fixture.service.build_key(&summary()).unwrap().unwrap();
        let state = fixture
            .service
            .read_json::<StatusState>(&fixture.service.state_path(&key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.last_sent_seq, 0);
        assert_eq!(state.retry_count, 1);
        assert!(state.next_attempt_at > Utc::now() + ChronoDuration::seconds(6));
        assert!(fixture
            .service
            .inner
            .metrics
            .gather()
            .contains("rbe_github_status_posts_total{outcome=\"retry\"} 1"));
    }

    #[tokio::test]
    async fn a_terminal_job_cannot_be_reopened_by_later_bes_events() {
        let fixture = fixture(true).await;
        let mut build = summary();
        fixture.service.record_build(&build).await.unwrap();
        let key = fixture.service.build_key(&build).unwrap().unwrap();
        let path = fixture.service.state_path(&key);
        let mut state = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        let queued = state.clone();
        state.state = CommitState::Success;
        state.seq = state.seq.saturating_add(1);
        state.last_sent_seq = state.seq;
        state.last_error = Some("github_permission_or_installation".to_string());
        state.terminal_at = Some(Utc::now());
        fixture.service.write_json(&path, &state).await.unwrap();
        build.total_actions = 6;
        assert!(!fixture.service.record_build(&build).await.unwrap());
        let latest = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest.state, CommitState::Success);
        assert_eq!(latest.last_sent_seq, latest.seq);
        assert_eq!(latest.progress["inv-1"].total_actions, 5);
        fixture
            .service
            .apply_job_progress(
                &queued,
                None,
                JobProgress::Completed(CommitState::Failure, "failure".to_string()),
            )
            .await
            .unwrap();
        let stopped = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stopped.state, CommitState::Success);
        assert_eq!(stopped.last_error, latest.last_error);
        assert!(fixture.transport.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_stale_api_error_cannot_overwrite_newer_build_progress() {
        let fixture = fixture(true).await;
        let mut build = summary();
        fixture.service.record_build(&build).await.unwrap();
        let key = fixture.service.build_key(&build).unwrap().unwrap();
        let path = fixture.service.state_path(&key);
        let stale = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        build.total_actions = 6;
        fixture.service.record_build(&build).await.unwrap();
        let expected = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        fixture
            .service
            .handle_api_error(
                &stale,
                ApiError::Response(GitHubResponse {
                    status: 404,
                    headers: BTreeMap::new(),
                    body: json!({"message": "not found"}),
                }),
            )
            .await;
        let actual = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert!(fixture.transport.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn duplicate_job_names_are_rejected_instead_of_merging_matrix_legs() {
        let fixture = fixture(true).await;
        fixture.service.record_build(&summary()).await.unwrap();
        queue_tokens(&fixture);
        let sha = "a".repeat(40);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123",
            json!({"head_sha": sha, "event": "push", "pull_requests": []}),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/2/jobs?per_page=100&page=1",
            json!({"jobs": [
                workflow_job(&sha, "completed", Some("success")),
                workflow_job(&sha, "completed", Some("failure")),
            ]}),
        );
        fixture.service.run_once().await;
        assert!(fixture.transport.status_posts().is_empty());
        let key = fixture.service.build_key(&summary()).unwrap().unwrap();
        let state = fixture
            .service
            .read_json::<StatusState>(&fixture.service.state_path(&key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.state, CommitState::Pending);
        assert_eq!(state.retry_count, 1);
    }

    #[tokio::test]
    async fn validation_reads_later_job_pages() {
        let fixture = fixture(true).await;
        fixture.service.record_build(&summary()).await.unwrap();
        queue_tokens(&fixture);
        let sha = "a".repeat(40);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123",
            json!({"head_sha": sha, "event": "push", "pull_requests": []}),
        );
        let other_jobs: Vec<Value> = (0..100)
            .map(|id| {
                let mut job = workflow_job(&sha, "in_progress", None);
                job["id"] = Value::from(id);
                job["name"] = Value::from(format!("other-{id}"));
                job
            })
            .collect();
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/2/jobs?per_page=100&page=1",
            json!({"jobs": other_jobs}),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/2/jobs?per_page=100&page=2",
            json!({"jobs": [workflow_job(&sha, "in_progress", None)]}),
        );
        queue_status_post(&fixture, &sha, json!([]));
        fixture.service.run_once().await;
        assert_eq!(fixture.transport.status_posts().len(), 1);
        assert!(fixture
            .transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call.path.ends_with("page=2")));
    }

    #[tokio::test]
    async fn forbidden_installation_is_terminal_without_a_retry_loop() {
        let fixture = fixture(true).await;
        fixture.service.record_build(&summary()).await.unwrap();
        queue_tokens(&fixture);
        let sha = "a".repeat(40);
        queue_validation(&fixture, &sha, "in_progress", None);
        fixture.transport.push_response(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            403,
            json!({"message": "forbidden"}),
            BTreeMap::new(),
        );
        fixture.service.run_once().await;
        let calls = fixture.transport.calls.lock().unwrap().len();
        fixture.service.run_once().await;
        assert_eq!(fixture.transport.calls.lock().unwrap().len(), calls);
        assert!(fixture.transport.status_posts().is_empty());
        let key = fixture.service.build_key(&summary()).unwrap().unwrap();
        let state = fixture
            .service
            .read_json::<StatusState>(&fixture.service.state_path(&key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state.last_error.as_deref(),
            Some("github_permission_or_installation")
        );
        assert!(fixture
            .service
            .inner
            .metrics
            .gather()
            .contains("rbe_github_status_posts_total{outcome=\"forbidden\"} 1"));
    }

    #[tokio::test]
    async fn a_new_leader_repairs_pending_and_terminal_states_independently() {
        let fixture = fixture(true).await;
        let build = summary();
        fixture.service.record_build(&build).await.unwrap();
        let key = fixture.service.build_key(&build).unwrap().unwrap();
        let path = fixture.service.state_path(&key);
        let mut state = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        state.state = CommitState::Success;
        state.description = "GitHub job: success · 1 invocation(s)".to_string();
        state.last_sent_seq = state.seq;
        state.terminal_at = Some(Utc::now());
        state.next_reconcile_at = Utc::now() + ChronoDuration::hours(1);
        fixture.service.write_json(&path, &state).await.unwrap();
        let mut pending = summary();
        pending.invocation_id = "inv-pending".to_string();
        pending
            .metadata
            .insert("GITHUB_RUN_ID".to_string(), "122".to_string());
        fixture.service.record_build(&pending).await.unwrap();

        let (control, role) = Role::new(true);
        let disabled = fixture.disabled.clone();
        let service = GitHubStatusService::new(
            config(true),
            fixture.service.inner.storage.clone(),
            fixture.transport.clone(),
            GitHubStatusDependencies {
                store: fixture.service.inner.store.clone(),
                prefix: "prod/".to_string(),
                role,
                map_tenant: Arc::new(|_, _| Tenant::parse("gh-acme-repo")),
                disabled: Arc::new(move |_| disabled.load(Ordering::Acquire)),
                metrics: Arc::new(Metrics::new()),
            },
        );
        queue_tokens(&fixture);
        let sha = "a".repeat(40);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/122",
            json!({"head_sha": sha, "event": "push", "pull_requests": []}),
        );
        let mut pending_job = workflow_job(&sha, "in_progress", None);
        pending_job["run_id"] = json!(122);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/122/attempts/2/jobs?per_page=100&page=1",
            json!({"jobs": [pending_job]}),
        );
        queue_status_post(&fixture, &sha, json!([]));
        queue_validation(&fixture, &sha, "completed", Some("success"));
        queue_status_post(
            &fixture,
            &sha,
            json!([{
                "state": "pending",
                "context": state.context,
                "description": state.description,
                "target_url": state.target_url,
            }]),
        );
        service.run_once().await;
        let posts = fixture.transport.status_posts();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0]["state"], "pending");
        assert_eq!(posts[1]["state"], "success");
        let calls = fixture.transport.calls.lock().unwrap().len();
        service.run_once().await;
        assert_eq!(fixture.transport.calls.lock().unwrap().len(), calls);
        drop(control);
    }

    #[tokio::test]
    async fn installation_tokens_refresh_once_per_expiry_window() {
        let fixture = fixture(true).await;
        queue_tokens(&fixture);
        let (_, first) = fixture
            .service
            .installation_token("acme/repo")
            .await
            .unwrap();
        let (_, second) = fixture
            .service
            .installation_token("acme/repo")
            .await
            .unwrap();
        assert_eq!(first, second);
        let jwt = fixture.service.app_jwt().await.unwrap();
        assert_eq!(jwt.split('.').count(), 3);
        assert_eq!(jwt, fixture.service.app_jwt().await.unwrap());
        assert_eq!(
            fixture
                .transport
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call.path.ends_with("/access_tokens"))
                .count(),
            1
        );
        {
            let mut cache = fixture.service.inner.tokens.lock().await;
            cache.repositories.insert("acme/repo".to_string(), 42);
            cache.installations.insert(
                42,
                CachedToken {
                    value: first,
                    expires_at: Utc::now().timestamp() + 30,
                },
            );
        }
        fixture.transport.push(
            reqwest::Method::POST,
            "/app/installations/42/access_tokens",
            json!({
                "token": "renewed-test-token",
                "expires_at": (Utc::now() + ChronoDuration::hours(1)).to_rfc3339(),
            }),
        );
        let (_, renewed) = fixture
            .service
            .installation_token("acme/repo")
            .await
            .unwrap();
        assert_eq!(renewed, "renewed-test-token");
        assert_eq!(
            fixture
                .transport
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call.path == "/repos/acme/repo/installation")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn pending_age_tracks_the_oldest_pending_state_and_returns_to_zero() {
        let fixture = fixture(true).await;
        let key = StatusKey {
            tenant: "gh-acme-repo".to_string(),
            run_id: 123,
            attempt: 2,
            context_hash: sha256_hex(b"FerrisBuild test linux"),
        };
        let mut state = fixture
            .service
            .new_state(
                &summary(),
                key.clone(),
                Utc::now() - ChronoDuration::hours(2),
            )
            .await
            .unwrap();
        state.next_attempt_at = Utc::now() + ChronoDuration::hours(1);
        state.next_reconcile_at = Utc::now() + ChronoDuration::hours(1);
        let path = fixture.service.state_path(&key);
        fixture.service.write_json(&path, &state).await.unwrap();
        fixture.service.run_once().await;
        let exported = fixture.service.inner.metrics.gather();
        let age = exported
            .lines()
            .find(|line| line.starts_with("rbe_github_status_pending_age_seconds "))
            .and_then(|line| line.split_whitespace().last())
            .and_then(|value| value.parse::<f64>().ok())
            .unwrap();
        assert!(age >= 7_100.0, "{exported}");
        state.state = CommitState::Success;
        fixture.service.write_json(&path, &state).await.unwrap();
        fixture.service.run_once().await;
        assert!(fixture
            .service
            .inner
            .metrics
            .gather()
            .contains("rbe_github_status_pending_age_seconds 0"));
    }

    #[tokio::test]
    async fn sweeper_removes_only_processed_and_terminal_expired_entries() {
        let fixture = fixture(true).await;
        let service = fixture
            .service
            .clone()
            .with_timing(Duration::from_secs(3600), Duration::from_secs(120));
        let build = summary();
        service.record_build(&build).await.unwrap();
        let key = service.build_key(&build).unwrap().unwrap();
        let state_path = service.state_path(&key);
        let delivery = WebhookDelivery {
            delivery_id: "old-delivery".to_string(),
            tenant: "gh-acme-repo".to_string(),
            signature: "sha256=unused".to_string(),
            received_at: Utc::now() - ChronoDuration::days(2),
            processed_at: None,
            next_attempt_at: None,
            last_error: None,
            payload: json!({}),
        };
        let delivery_path = service.delivery_path("gh-acme-repo", "old-delivery");
        service.write_json(&delivery_path, &delivery).await.unwrap();
        let fresh_path = service.delivery_path("gh-acme-repo", "fresh-delivery");
        let fresh = WebhookDelivery {
            received_at: Utc::now(),
            ..delivery.clone()
        };
        service.write_json(&fresh_path, &fresh).await.unwrap();
        service.sweep_expired().await.unwrap();
        assert!(service
            .read_json::<WebhookDelivery>(&delivery_path)
            .await
            .unwrap()
            .is_none());
        assert!(service
            .read_json::<WebhookDelivery>(&fresh_path)
            .await
            .unwrap()
            .is_some());
        assert!(service
            .read_json::<StatusState>(&state_path)
            .await
            .unwrap()
            .is_some());

        let mut delivered = delivery;
        delivered.processed_at = Some(Utc::now());
        service
            .write_json(&delivery_path, &delivered)
            .await
            .unwrap();
        let mut state = service
            .read_json::<StatusState>(&state_path)
            .await
            .unwrap()
            .unwrap();
        state.state = CommitState::Success;
        state.terminal_at = Some(Utc::now() - ChronoDuration::days(2));
        service.write_json(&state_path, &state).await.unwrap();
        service.sweep_expired().await.unwrap();
        assert!(service
            .read_json::<WebhookDelivery>(&delivery_path)
            .await
            .unwrap()
            .is_none());
        assert!(service
            .read_json::<StatusState>(&state_path)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn rerun_attempt_publishes_pending_after_previous_attempt_terminal_status() {
        let fixture = fixture(true).await;
        let sha = "a".repeat(40);
        let build = summary();
        fixture.service.record_build(&build).await.unwrap();
        queue_tokens(&fixture);
        queue_validation(&fixture, &sha, "in_progress", None);
        queue_status_post(
            &fixture,
            &sha,
            json!([{
                "state": "success",
                "context": "FerrisBuild test linux",
                "description": "GitHub job: success · 1 invocation(s) · run 123/1",
                "target_url": format!(
                    "https://app.ferris.build/builds?tenant=gh-acme-repo&commit={sha}&job=test%20linux&run_id=123&attempt=1"
                ),
            }]),
        );

        fixture.service.run_once().await;

        let posts = fixture.transport.status_posts();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0]["state"], "pending");
        assert_eq!(posts[0]["context"], "FerrisBuild test linux");
        assert!(posts[0]["target_url"]
            .as_str()
            .unwrap()
            .contains("run_id=123&attempt=2"));

        let key = fixture.service.build_key(&build).unwrap().unwrap();
        let state = fixture
            .service
            .read_json::<StatusState>(&fixture.service.state_path(&key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.state, CommitState::Pending);
        assert!(state.terminal_at.is_none());
        let rendered = fixture.service.inner.metrics.gather();
        assert!(rendered.contains("rbe_github_status_posts_total{outcome=\"reconciled\"} 0"));
        assert!(rendered.contains("rbe_github_status_posts_total{outcome=\"success\"} 1"));

        let mut newer_run = summary();
        newer_run.invocation_id = "inv-newer-run".to_string();
        newer_run
            .metadata
            .insert("GITHUB_RUN_ID".to_string(), "124".to_string());
        newer_run
            .metadata
            .insert("GITHUB_RUN_ATTEMPT".to_string(), "1".to_string());
        fixture.service.record_build(&newer_run).await.unwrap();
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/124",
            json!({
                "head_sha": sha,
                "event": "workflow_dispatch",
                "pull_requests": [],
            }),
        );
        let mut newer_job = workflow_job(&sha, "in_progress", None);
        newer_job["run_id"] = json!(124);
        newer_job["run_attempt"] = json!(1);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/124/attempts/1/jobs?per_page=100&page=1",
            json!({"jobs": [newer_job]}),
        );
        queue_status_post(
            &fixture,
            &sha,
            json!([{
                "state": "failure",
                "context": "FerrisBuild test linux",
                "description": "GitHub job: failure · 1 invocation(s) · run 123/2",
                "target_url": format!(
                    "https://app.ferris.build/builds?tenant=gh-acme-repo&commit={sha}&job=test%20linux&run_id=123&attempt=2"
                ),
            }]),
        );

        fixture.service.run_once().await;

        let posts = fixture.transport.status_posts();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[1]["state"], "pending");
        assert!(posts[1]["target_url"]
            .as_str()
            .unwrap()
            .contains("run_id=124&attempt=1"));
    }

    #[tokio::test]
    async fn same_or_newer_remote_terminal_status_reconciles_pending_without_downgrading() {
        let fixture = fixture(true).await;
        let sha = "a".repeat(40);
        let build = summary();
        fixture.service.record_build(&build).await.unwrap();
        queue_tokens(&fixture);
        queue_validation(&fixture, &sha, "in_progress", None);
        fixture.transport.push(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            json!({"statuses": [{
                "state": "success",
                "context": "FerrisBuild test linux",
                "description": "GitHub job: success · 1 invocation(s) · run 123/2",
                "target_url": format!(
                    "https://app.ferris.build/builds?tenant=gh-acme-repo&commit={sha}&job=test%20linux&run_id=123&attempt=2"
                ),
            }]}),
        );

        fixture.service.run_once().await;

        assert!(fixture.transport.status_posts().is_empty());
        let key = fixture.service.build_key(&build).unwrap().unwrap();
        let state = fixture
            .service
            .read_json::<StatusState>(&fixture.service.state_path(&key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.state, CommitState::Success);
        assert!(state.terminal_at.is_some());

        let mut older = summary();
        older.invocation_id = "inv-older".to_string();
        older
            .metadata
            .insert("GITHUB_RUN_ATTEMPT".to_string(), "1".to_string());
        fixture.service.record_build(&older).await.unwrap();
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123",
            json!({
                "head_sha": sha,
                "event": "push",
                "pull_requests": [],
            }),
        );
        let mut older_job = workflow_job(&sha, "in_progress", None);
        older_job["run_attempt"] = json!(1);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/1/jobs?per_page=100&page=1",
            json!({"jobs": [older_job]}),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            json!({"statuses": [{
                "state": "success",
                "context": "FerrisBuild test linux",
                "description": "GitHub job: success · 1 invocation(s) · run 123/2",
                "target_url": format!(
                    "https://app.ferris.build/builds?tenant=gh-acme-repo&commit={sha}&job=test%20linux&run_id=123&attempt=2"
                ),
            }]}),
        );

        fixture.service.run_once().await;

        assert!(fixture.transport.status_posts().is_empty());
        let older_key = fixture.service.build_key(&older).unwrap().unwrap();
        let older_state = fixture
            .service
            .read_json::<StatusState>(&fixture.service.state_path(&older_key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(older_state.state, CommitState::Success);
        assert!(fixture
            .service
            .inner
            .metrics
            .gather()
            .contains("rbe_github_status_posts_total{outcome=\"reconciled\"} 2"));
    }

    #[test]
    fn target_url_run_attempt_parsing_handles_edge_cases() {
        assert_eq!(
            parse_target_url_run_attempt(
                "https://app.ferris.build/builds?tenant=gh-acme&run_id=123&attempt=2#graph"
            ),
            Some((123, 2))
        );
        assert_eq!(
            parse_target_url_run_attempt("https://app.ferris.build/builds?tenant=gh-acme"),
            None
        );
        assert_eq!(
            parse_target_url_run_attempt(
                "https://app.ferris.build/builds?run_id=123&run_id=124&attempt=1"
            ),
            None
        );
        assert_eq!(
            parse_target_url_run_attempt("https://app.ferris.build/builds?run_id=0&attempt=1"),
            None
        );
        assert_eq!(
            parse_target_url_run_attempt("https://external.example/status"),
            None
        );
    }

    #[tokio::test]
    async fn older_attempt_never_overwrites_strictly_newer_remote_status_on_failover() {
        let sha = "a".repeat(40);
        let newer_target_url = format!(
            "https://app.ferris.build/builds?tenant=gh-acme-repo&commit={sha}&job=test%20linux&run_id=123&attempt=2"
        );

        for (remote_state, remote_desc) in [
            (
                "success",
                "GitHub job: success · 1 invocation(s) · run 123/2",
            ),
            ("pending", "1 invocation(s) · 3 actions · run 123/2"),
        ] {
            let fixture = fixture(true).await;
            let mut old_build = summary();
            old_build
                .metadata
                .insert("GITHUB_RUN_ATTEMPT".to_string(), "1".to_string());
            fixture.service.record_build(&old_build).await.unwrap();
            let old_key = fixture.service.build_key(&old_build).unwrap().unwrap();
            let old_path = fixture.service.state_path(&old_key);
            let mut old_state = fixture
                .service
                .read_json::<StatusState>(&old_path)
                .await
                .unwrap()
                .unwrap();
            old_state.state = CommitState::Failure;
            old_state.description = "GitHub job: failure · 1 invocation(s) · run 123/1".to_string();
            old_state.last_sent_seq = old_state.seq;
            old_state.terminal_at = Some(Utc::now());
            old_state.next_reconcile_at = Utc::now() + ChronoDuration::hours(1);
            fixture
                .service
                .write_json(&old_path, &old_state)
                .await
                .unwrap();

            let (control, role) = Role::new(true);
            let disabled = fixture.disabled.clone();
            let metrics = Arc::new(Metrics::new());
            let new_leader = GitHubStatusService::new(
                config(true),
                fixture.service.inner.storage.clone(),
                fixture.transport.clone(),
                GitHubStatusDependencies {
                    store: fixture.service.inner.store.clone(),
                    prefix: "prod/".to_string(),
                    role,
                    map_tenant: Arc::new(|_, _| Tenant::parse("gh-acme-repo")),
                    disabled: Arc::new(move |_| disabled.load(Ordering::Acquire)),
                    metrics: metrics.clone(),
                },
            );
            queue_tokens(&fixture);
            fixture.transport.push(
                reqwest::Method::GET,
                "/repos/acme/repo/actions/runs/123",
                json!({
                    "head_sha": sha,
                    "event": "push",
                    "pull_requests": [],
                }),
            );
            let mut old_job = workflow_job(&sha, "completed", Some("failure"));
            old_job["run_attempt"] = json!(1);
            fixture.transport.push(
                reqwest::Method::GET,
                "/repos/acme/repo/actions/runs/123/attempts/1/jobs?per_page=100&page=1",
                json!({"jobs": [old_job]}),
            );
            fixture.transport.push(
                reqwest::Method::GET,
                format!("/repos/acme/repo/commits/{sha}/status"),
                json!({"statuses": [{
                    "state": remote_state,
                    "context": old_state.context,
                    "description": remote_desc,
                    "target_url": newer_target_url,
                }]}),
            );

            new_leader.run_once().await;

            assert!(fixture.transport.status_posts().is_empty());
            assert!(new_leader
                .inner
                .reconciled_terminals
                .lock()
                .contains(&old_key));
            assert!(metrics
                .gather()
                .contains("rbe_github_status_posts_total{outcome=\"reconciled\"} 1"));

            let calls_after_first = fixture.transport.calls.lock().unwrap().len();
            new_leader.run_once().await;
            assert_eq!(
                fixture.transport.calls.lock().unwrap().len(),
                calls_after_first
            );
            drop(control);
        }

        let fixture = fixture(true).await;
        let mut late_pending = summary();
        late_pending
            .metadata
            .insert("GITHUB_RUN_ATTEMPT".to_string(), "1".to_string());
        fixture.service.record_build(&late_pending).await.unwrap();
        queue_tokens(&fixture);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123",
            json!({
                "head_sha": sha,
                "event": "push",
                "pull_requests": [],
            }),
        );
        let mut old_job = workflow_job(&sha, "in_progress", None);
        old_job["run_attempt"] = json!(1);
        fixture.transport.push(
            reqwest::Method::GET,
            "/repos/acme/repo/actions/runs/123/attempts/1/jobs?per_page=100&page=1",
            json!({"jobs": [old_job]}),
        );
        fixture.transport.push(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            json!({"statuses": [{
                "state": "pending",
                "context": "FerrisBuild test linux",
                "description": "1 invocation(s) · 3 actions · run 123/2",
                "target_url": newer_target_url,
            }]}),
        );

        fixture.service.run_once().await;

        assert!(fixture.transport.status_posts().is_empty());
        let late_key = fixture.service.build_key(&late_pending).unwrap().unwrap();
        let late_state = fixture
            .service
            .read_json::<StatusState>(&fixture.service.state_path(&late_key))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(late_state.last_sent_seq, late_state.seq);
        assert!(fixture
            .service
            .inner
            .metrics
            .gather()
            .contains("rbe_github_status_posts_total{outcome=\"reconciled\"} 1"));
    }

    #[tokio::test]
    async fn pending_status_closes_as_error_after_max_pending_age() {
        assert_eq!(MAX_PENDING_AGE, Duration::from_secs(6 * 3600 + 300));
        let fixture = fixture(true).await;
        let sha = "a".repeat(40);
        let build = summary();
        fixture.service.record_build(&build).await.unwrap();
        let key = fixture.service.build_key(&build).unwrap().unwrap();
        let path = fixture.service.state_path(&key);
        let mut state = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        state.created_at = Utc::now() - ChronoDuration::seconds(6 * 3600 + 290);
        state.last_sent_seq = state.seq;
        state.next_reconcile_at = Utc::now() - ChronoDuration::seconds(1);
        fixture.service.write_json(&path, &state).await.unwrap();
        fixture.service.schedule_state(&state);

        queue_tokens(&fixture);
        queue_validation(&fixture, &sha, "in_progress", None);
        queue_status_post(&fixture, &sha, json!([]));
        fixture.service.run_once().await;

        let still_pending = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(still_pending.state, CommitState::Pending);
        assert!(still_pending.terminal_at.is_none());
        let initial_posts = fixture.transport.status_posts();
        assert_eq!(initial_posts.len(), 1);
        assert_eq!(initial_posts[0]["state"], "pending");

        let mut expired = still_pending;
        expired.created_at = Utc::now() - ChronoDuration::seconds(6 * 3600 + 305);
        expired.next_reconcile_at = Utc::now() - ChronoDuration::seconds(1);
        fixture.service.write_json(&path, &expired).await.unwrap();
        fixture.service.schedule_state(&expired);

        queue_status_post(
            &fixture,
            &sha,
            json!([{
                "state": "pending",
                "context": expired.context,
                "description": expired.description,
                "target_url": expired.target_url,
            }]),
        );

        fixture.service.run_once().await;

        let posts = fixture.transport.status_posts();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[1]["state"], "error");
        assert_eq!(
            posts[1]["description"],
            "GitHub job exceeded the maximum wait"
        );
        assert_eq!(posts[1]["context"], "FerrisBuild test linux");

        let closed = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(closed.state, CommitState::Error);
        assert_eq!(closed.description, "GitHub job exceeded the maximum wait");
        assert!(closed.terminal_at.is_some());
        assert_eq!(closed.last_sent_seq, closed.seq);
        assert!(fixture
            .service
            .inner
            .reconciled_terminals
            .lock()
            .contains(&key));

        let rendered = fixture.service.inner.metrics.gather();
        assert!(rendered.contains("rbe_github_status_posts_total{outcome=\"success\"} 2"));
        assert!(rendered.contains("rbe_github_status_pending_age_seconds 0"));

        let calls_after_expiry = fixture.transport.calls.lock().unwrap().len();
        fixture.service.run_once().await;
        assert_eq!(
            fixture.transport.calls.lock().unwrap().len(),
            calls_after_expiry
        );
    }

    #[tokio::test]
    async fn probe_failures_report_as_expected_separately_from_real_failures() {
        let fixture = fixture(true).await;

        let mut green = summary();
        green.invocation_id = "inv-green".to_string();
        green.status = BuildStatus::Success;
        green.total_actions = 7494;
        green.cached_actions = 5503;
        green.failed_actions = 0;
        assert!(fixture.service.record_build(&green).await.unwrap());

        let key = fixture.service.build_key(&green).unwrap().unwrap();
        let path = fixture.service.state_path(&key);
        let state = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fixture.service.progress_description(&state),
            "1 invocation(s) · 7494 actions, 5503 cached, 0 failed · run 123/2"
        );

        let mut probe = summary();
        probe.invocation_id = "inv-probe".to_string();
        probe.status = BuildStatus::Failure;
        probe.total_actions = 23;
        probe.cached_actions = 0;
        probe.failed_actions = 23;
        probe
            .metadata
            .insert("FERRIS_PROBE".to_string(), "expect_failures".to_string());
        assert!(fixture.service.record_build(&probe).await.unwrap());

        let state = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fixture.service.progress_description(&state),
            "2 invocation(s) · 7517 actions, 5503 cached, 0 failed, 23 expected · run 123/2"
        );

        let mut real_fail = summary();
        real_fail.invocation_id = "inv-real-fail".to_string();
        real_fail.status = BuildStatus::Failure;
        real_fail.total_actions = 2;
        real_fail.cached_actions = 0;
        real_fail.failed_actions = 2;
        assert!(fixture.service.record_build(&real_fail).await.unwrap());

        let state = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fixture.service.progress_description(&state),
            "3 invocation(s) · 7519 actions, 5503 cached, 2 failed, 23 expected · run 123/2"
        );
    }

    #[tokio::test]
    async fn progress_description_with_expected_probe_failures_fits_140_chars_for_large_ids() {
        let fixture = fixture(true).await;

        let mut real_fail = summary();
        real_fail.invocation_id = "inv-large-real".to_string();
        real_fail.status = BuildStatus::Failure;
        real_fail.total_actions = 100_000;
        real_fail.cached_actions = 99_999;
        real_fail.failed_actions = 123;
        real_fail
            .metadata
            .insert("GITHUB_RUN_ID".to_string(), "999999999999999".to_string());
        real_fail
            .metadata
            .insert("GITHUB_RUN_ATTEMPT".to_string(), "999".to_string());
        assert!(fixture.service.record_build(&real_fail).await.unwrap());

        let mut probe = real_fail.clone();
        probe.invocation_id = "inv-large-probe".to_string();
        probe.total_actions = 456;
        probe.cached_actions = 0;
        probe.failed_actions = 456;
        probe
            .metadata
            .insert("FERRIS_PROBE".to_string(), "expect_failures".to_string());
        assert!(fixture.service.record_build(&probe).await.unwrap());

        let key = fixture.service.build_key(&real_fail).unwrap().unwrap();
        let path = fixture.service.state_path(&key);
        let state = fixture
            .service
            .read_json::<StatusState>(&path)
            .await
            .unwrap()
            .unwrap();

        let progress = fixture.service.progress_description(&state);
        assert!(
            progress.chars().count() <= 140,
            "progress exceeded 140 chars: {progress}"
        );
        assert!(
            progress.contains("123 failed, 456 expected"),
            "unexpected progress: {progress}"
        );
        assert!(
            progress.contains("run 999999999999999/999"),
            "run_id/attempt truncated: {progress}"
        );

        let completed = format!("GitHub job: success · {progress}");
        assert!(
            completed.chars().count() <= 140,
            "completed description exceeded 140 chars: {completed}"
        );
    }

    #[tokio::test]
    async fn legacy_status_state_without_probe_field_deserializes_cleanly() {
        let fixture = fixture(true).await;
        let now = Utc::now();
        let legacy_json = json!({
            "tenant": "gh-acme-repo",
            "repository": "acme/repo",
            "target_sha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "run_id": 123,
            "attempt": 2,
            "job_name": "test linux",
            "context": "FerrisBuild test linux",
            "target_url": "https://app.ferris.build/builds?tenant=gh-acme-repo",
            "state": "pending",
            "description": "legacy",
            "seq": 1,
            "last_sent_seq": 0,
            "epoch": 1,
            "created_at": now,
            "updated_at": now,
            "next_attempt_at": now,
            "next_reconcile_at": now,
            "job_id": null,
            "last_error": null,
            "retry_count": 0,
            "progress": {
                "inv-old": {
                    "status": "failure",
                    "total_actions": 10,
                    "cached_actions": 4,
                    "failed_actions": 3,
                    "target_count": 2
                }
            }
        });
        let state: StatusState = serde_json::from_value(legacy_json).unwrap();
        assert_eq!(state.source, StatusSource::GitHubActions);
        assert!(!state.progress["inv-old"].probe);
        assert_eq!(
            fixture.service.progress_description(&state),
            "1 invocation(s) · 10 actions, 4 cached, 3 failed · run 123/2"
        );
        let serialized = serde_json::to_value(&state).unwrap();
        assert!(serialized.get("source").is_none());
    }

    fn signed_event_headers(event: &str, delivery_id: &str, body: &[u8]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("x-github-event", event.parse().unwrap());
        headers.insert("x-github-delivery", delivery_id.parse().unwrap());
        headers.insert(
            "x-hub-signature-256",
            format!(
                "sha256={}",
                hex::encode(hmac_sha256(b"webhook-test-secret", body))
            )
            .parse()
            .unwrap(),
        );
        headers
    }

    #[test]
    fn ferris_rerun_comment_enforces_word_boundary_and_rejects_ferris_run() {
        assert!(is_ferris_rerun_comment("/ferris rerun"));
        assert!(is_ferris_rerun_comment("  /ferris\t  rerun all\n"));
        assert!(is_ferris_rerun_comment("/ferris rerun buildifier"));
        assert!(is_ferris_rerun_comment("/ferris\nrerun\nplease"));

        assert!(!is_ferris_rerun_comment("/ferris run"));
        assert!(!is_ferris_rerun_comment("/ferris run all"));
        assert!(!is_ferris_rerun_comment("/ferris rerun2"));
        assert!(!is_ferris_rerun_comment("/ferrisrerun"));
        assert!(!is_ferris_rerun_comment("please /ferris rerun"));
        assert!(!is_ferris_rerun_comment("/ferris"));
        assert!(!is_ferris_rerun_comment(""));
    }

    #[tokio::test]
    async fn native_ci_webhooks_route_to_ci_deliveries_without_touching_webhook_deliveries() {
        let fixture = fixture(true).await;
        let service = fixture.service.clone().with_native_ci_target(Arc::new(|_| {
            Some(NativeCiTenantTarget {
                default_branch: "main".to_string(),
            })
        }));

        let repo_json = json!({"full_name": "acme/repo", "id": 77});

        let wf_body = serde_json::to_vec(&json!({
            "repository": repo_json,
            "workflow_job": workflow_job(&"a".repeat(40), "completed", Some("success")),
        }))
        .unwrap();
        assert_eq!(
            service
                .webhook(
                    &signed_event_headers("workflow_job", "wf-1", &wf_body),
                    &wf_body
                )
                .await
                .0,
            StatusCode::ACCEPTED
        );
        assert_eq!(
            service
                .list_paths("webhook-deliveries/")
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(service.list_paths("ci-deliveries/").await.unwrap().len(), 0);

        let push_main = serde_json::to_vec(&json!({
            "ref": "refs/heads/main",
            "deleted": false,
            "after": "a".repeat(40),
            "repository": repo_json,
        }))
        .unwrap();
        assert_eq!(
            service
                .webhook(
                    &signed_event_headers("push", "ci-push-1", &push_main),
                    &push_main
                )
                .await
                .0,
            StatusCode::ACCEPTED
        );
        assert_eq!(
            service
                .webhook(
                    &signed_event_headers("push", "ci-push-1", &push_main),
                    &push_main
                )
                .await
                .0,
            StatusCode::OK
        );

        let ignored_cases: Vec<(&str, &str, Value)> = vec![
            (
                "push",
                "ci-push-feature",
                json!({"ref": "refs/heads/feature", "deleted": false, "repository": repo_json}),
            ),
            (
                "push",
                "ci-push-deleted",
                json!({"ref": "refs/heads/main", "deleted": true, "repository": repo_json}),
            ),
            (
                "pull_request",
                "ci-pr-edited",
                json!({"action": "edited", "repository": repo_json}),
            ),
            (
                "pull_request",
                "ci-pr-other-label",
                json!({"action": "labeled", "label": {"name": "bug"}, "repository": repo_json}),
            ),
            (
                "check_run",
                "ci-cr-wrong-action",
                json!({
                    "action": "requested_action",
                    "requested_action": {"identifier": "other"},
                    "check_run": {"app": {"id": 12345}},
                    "repository": repo_json,
                }),
            ),
            (
                "check_run",
                "ci-cr-wrong-app",
                json!({
                    "action": "requested_action",
                    "requested_action": {"identifier": NATIVE_CI_APPROVAL_ACTION_ID},
                    "check_run": {"app": {"id": 99999}},
                    "repository": repo_json,
                }),
            ),
            (
                "issue_comment",
                "ci-comment-run-rejected",
                json!({
                    "action": "created",
                    "issue": {"number": 5, "pull_request": {"url": "https://api.github.com/repos/acme/repo/pulls/5"}},
                    "comment": {"body": "/ferris run"},
                    "repository": repo_json,
                }),
            ),
            (
                "issue_comment",
                "ci-comment-non-pr",
                json!({
                    "action": "created",
                    "issue": {"number": 6},
                    "comment": {"body": "/ferris rerun"},
                    "repository": repo_json,
                }),
            ),
        ];
        for (event, delivery_id, payload) in ignored_cases {
            let body = serde_json::to_vec(&payload).unwrap();
            let (status, msg) = service
                .webhook(&signed_event_headers(event, delivery_id, &body), &body)
                .await;
            assert_eq!(status, StatusCode::ACCEPTED, "{delivery_id}");
            assert_eq!(msg, "event ignored", "{delivery_id}");
        }
        assert_eq!(service.list_paths("ci-deliveries/").await.unwrap().len(), 1);

        let accepted_cases: Vec<(&str, &str, Value)> = vec![
            (
                "pull_request",
                "ci-pr-open",
                json!({"action": "opened", "repository": repo_json}),
            ),
            (
                "pull_request",
                "ci-pr-label-ferris",
                json!({
                    "action": "labeled",
                    "label": {"name": NATIVE_CI_APPROVAL_LABEL},
                    "repository": repo_json,
                }),
            ),
            (
                "check_run",
                "ci-cr-approve",
                json!({
                    "action": "requested_action",
                    "requested_action": {"identifier": NATIVE_CI_APPROVAL_ACTION_ID},
                    "check_run": {"app": {"id": 12345}},
                    "repository": repo_json,
                }),
            ),
            (
                "issue_comment",
                "ci-comment-rerun",
                json!({
                    "action": "created",
                    "issue": {"number": 5, "pull_request": {"url": "https://api.github.com/repos/acme/repo/pulls/5"}},
                    "comment": {"body": "  /ferris rerun all  "},
                    "repository": repo_json,
                }),
            ),
        ];
        for (event, delivery_id, payload) in accepted_cases {
            let body = serde_json::to_vec(&payload).unwrap();
            let (status, msg) = service
                .webhook(&signed_event_headers(event, delivery_id, &body), &body)
                .await;
            assert_eq!(status, StatusCode::ACCEPTED, "{delivery_id}");
            assert_eq!(msg, "delivery persisted", "{delivery_id}");
        }
        assert_eq!(service.list_paths("ci-deliveries/").await.unwrap().len(), 5);
        assert_eq!(
            service
                .list_paths("webhook-deliveries/")
                .await
                .unwrap()
                .len(),
            1
        );

        let stored: CiWebhookDelivery = service
            .read_json(&service.ci_delivery_path("gh-acme-repo", "ci-cr-approve"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.event_type, "check_run");
        assert_eq!(stored.delivery_id, "ci-cr-approve");

        let no_native = super::tests::fixture(true).await;
        let (status, msg) = no_native
            .service
            .webhook(
                &signed_event_headers("push", "ci-push-disabled", &push_main),
                &push_main,
            )
            .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(msg, "event ignored");
        assert_eq!(
            no_native
                .service
                .list_paths("ci-deliveries/")
                .await
                .unwrap()
                .len(),
            0
        );
    }

    #[tokio::test]
    async fn sweep_expired_cleans_ci_deliveries_and_ci_approvals() {
        let fixture = fixture(true).await;
        let service = fixture
            .service
            .clone()
            .with_timing(Duration::from_secs(60), Duration::from_secs(120));
        let old = Utc::now() - ChronoDuration::seconds(120);
        let fresh = Utc::now();

        let old_delivery = CiWebhookDelivery {
            delivery_id: "old".to_string(),
            tenant: "gh-acme-repo".to_string(),
            event_type: "push".to_string(),
            signature: "sha256=00".to_string(),
            received_at: old,
            processed_at: Some(old),
            next_attempt_at: None,
            last_error: None,
            payload: json!({}),
        };
        let fresh_delivery = CiWebhookDelivery {
            delivery_id: "fresh".to_string(),
            received_at: fresh,
            processed_at: None,
            ..old_delivery.clone()
        };
        service
            .write_json(
                &service.ci_delivery_path("gh-acme-repo", "old"),
                &old_delivery,
            )
            .await
            .unwrap();
        service
            .write_json(
                &service.ci_delivery_path("gh-acme-repo", "fresh"),
                &fresh_delivery,
            )
            .await
            .unwrap();
        service
            .write_json(
                &service.path("ci-approvals/gh-acme-repo/pr-1.json"),
                &json!({"state": "pending", "created_at": old}),
            )
            .await
            .unwrap();
        service
            .write_json(
                &service.path("ci-approvals/gh-acme-repo/pr-2.json"),
                &json!({"state": "approved", "created_at": old, "approved_at": fresh}),
            )
            .await
            .unwrap();

        service.sweep_expired().await.unwrap();
        assert_eq!(service.list_paths("ci-deliveries/").await.unwrap().len(), 1);
        assert!(service
            .read_json::<CiWebhookDelivery>(&service.ci_delivery_path("gh-acme-repo", "fresh"))
            .await
            .unwrap()
            .is_some());
        assert_eq!(service.list_paths("ci-approvals/").await.unwrap().len(), 1);
        assert!(service
            .read_json::<Value>(&service.path("ci-approvals/gh-acme-repo/pr-2.json"))
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn monotonic_native_run_id_respects_s3_floor_across_failover() {
        let fixture = fixture(true).await;
        let high_status_run = NATIVE_CI_RUN_ID_MIN + 4_000_000_000_000;
        let higher_ci_run = NATIVE_CI_RUN_ID_MIN + 5_000_000_000_000;
        fixture
            .service
            .write_json(
                &fixture.service.path(&format!(
                    "status-queue/gh-acme-repo/{high_status_run}/1/abc/state.json"
                )),
                &json!({}),
            )
            .await
            .unwrap();
        fixture
            .service
            .write_json(
                &fixture
                    .service
                    .path(&format!("ci-runs/gh-acme-repo/{higher_ci_run}.json")),
                &json!({}),
            )
            .await
            .unwrap();

        let floor = fixture.service.sync_native_run_id_floor().await.unwrap();
        assert_eq!(floor, higher_ci_run);

        let first = fixture.service.next_native_run_id();
        let second = fixture.service.next_native_run_id();
        assert!(first > higher_ci_run);
        assert!(second > first);
        assert!(second < (1u64 << 53) - 1);
    }

    #[tokio::test]
    async fn native_ci_status_skips_actions_api_past_reconcile_after_and_tracks_nobazelrc_bep() {
        let fixture = fixture(true).await;
        let service = fixture
            .service
            .clone()
            .with_timing(Duration::from_secs(3600), Duration::from_millis(1));
        let sha = "c".repeat(40);
        let run_id = service.next_native_run_id();

        queue_tokens(&fixture);
        queue_status_post(&fixture, &sha, json!([]));
        service
            .upsert_native_status(NativeStatusUpdate {
                tenant: "gh-acme-repo".to_string(),
                repository: "acme/repo".to_string(),
                run_id,
                attempt: 1,
                job_name: "buildifier".to_string(),
                target_sha: sha.clone(),
                pr_number: Some(42),
                state: CommitState::Pending,
                description: "Queued".to_string(),
                target_url: None,
            })
            .await
            .unwrap();

        let posts = fixture.transport.status_posts();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0]["context"], "FerrisBuild / buildifier");
        assert_eq!(posts[0]["state"], "pending");
        assert!(posts[0]["target_url"]
            .as_str()
            .unwrap()
            .contains(&format!("run_id={run_id}&attempt=1")));

        let key = StatusKey {
            tenant: "gh-acme-repo".to_string(),
            run_id,
            attempt: 1,
            context_hash: sha256_hex(native_ci_context("buildifier").as_bytes()),
        };
        let path = service.state_path(&key);
        let mut stored: StatusState = service.read_json(&path).await.unwrap().unwrap();
        stored.next_reconcile_at = Utc::now() - ChronoDuration::hours(1);
        service.write_json(&path, &stored).await.unwrap();

        let calls_before = fixture.transport.calls.lock().unwrap().len();
        service.run_once().await;
        assert_eq!(
            fixture.transport.calls.lock().unwrap().len(),
            calls_before,
            "NativeCi must never poll GitHub Actions API past reconcile_after"
        );
        let after_tick: StatusState = service.read_json(&path).await.unwrap().unwrap();
        assert_eq!(after_tick.state, CommitState::Pending);

        let nobazelrc_summary = BuildSummary {
            invocation_id: "inv-nobazelrc".to_string(),
            tenant: "gh-acme-repo".to_string(),
            status: BuildStatus::Success,
            total_actions: 12,
            cached_actions: 9,
            failed_actions: 0,
            targets: vec!["//...:all".to_string()],
            metadata: BTreeMap::from([
                ("GITHUB_RUN_ID".to_string(), run_id.to_string()),
                ("GITHUB_RUN_ATTEMPT".to_string(), "1".to_string()),
                ("JOB_NAME".to_string(), "buildifier".to_string()),
                ("JOB_NAME_EXPLICIT".to_string(), "true".to_string()),
                (
                    NATIVE_CI_SOURCE_KEY.to_string(),
                    NATIVE_CI_SOURCE_VALUE.to_string(),
                ),
            ]),
            ..Default::default()
        };
        assert!(service.record_build(&nobazelrc_summary).await.unwrap());

        queue_status_post(&fixture, &sha, json!([]));
        service.run_once().await;
        let posts = fixture.transport.status_posts();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[1]["context"], "FerrisBuild / buildifier");
        assert_eq!(posts[1]["state"], "pending");
        assert!(posts[1]["description"]
            .as_str()
            .unwrap()
            .contains("1 invocation(s) · 12 actions, 9 cached, 0 failed"));

        let mut unknown_job = nobazelrc_summary.clone();
        unknown_job
            .metadata
            .insert("JOB_NAME".to_string(), "uncreated".to_string());
        assert!(!service.record_build(&unknown_job).await.unwrap());
        assert_eq!(service.list_paths("status-queue/").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn native_ci_status_preserves_run_attempt_anti_regression_order() {
        let fixture = fixture(true).await;
        let sha = "d".repeat(40);
        let run_id = fixture.service.next_native_run_id();
        let context = native_ci_context("test");
        let attempt_1_url =
            fixture
                .service
                .native_ci_target_url("gh-acme-repo", &sha, "test", run_id, 1);
        let attempt_2_url =
            fixture
                .service
                .native_ci_target_url("gh-acme-repo", &sha, "test", run_id, 2);

        queue_tokens(&fixture);
        queue_status_post(
            &fixture,
            &sha,
            json!([{
                "context": context,
                "state": "failure",
                "description": "attempt 1 failed",
                "target_url": attempt_1_url,
            }]),
        );
        fixture
            .service
            .upsert_native_status(NativeStatusUpdate {
                tenant: "gh-acme-repo".to_string(),
                repository: "acme/repo".to_string(),
                run_id,
                attempt: 2,
                job_name: "test".to_string(),
                target_sha: sha.clone(),
                pr_number: Some(9),
                state: CommitState::Pending,
                description: "Rerunning".to_string(),
                target_url: None,
            })
            .await
            .unwrap();
        assert_eq!(fixture.transport.status_posts().len(), 1);
        assert_eq!(fixture.transport.status_posts()[0]["state"], "pending");

        fixture.transport.push(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            json!({"statuses": [{
                "context": context,
                "state": "pending",
                "description": "Rerunning",
                "target_url": attempt_2_url,
            }]}),
        );
        fixture
            .service
            .upsert_native_status(NativeStatusUpdate {
                tenant: "gh-acme-repo".to_string(),
                repository: "acme/repo".to_string(),
                run_id,
                attempt: 1,
                job_name: "test".to_string(),
                target_sha: sha.clone(),
                pr_number: Some(9),
                state: CommitState::Failure,
                description: "late attempt 1 failure".to_string(),
                target_url: None,
            })
            .await
            .unwrap();
        assert_eq!(
            fixture.transport.status_posts().len(),
            1,
            "older attempt must never overwrite newer attempt"
        );

        fixture.transport.push(
            reqwest::Method::GET,
            format!("/repos/acme/repo/commits/{sha}/status"),
            json!({"statuses": [{
                "context": context,
                "state": "success",
                "description": "passed",
                "target_url": attempt_2_url,
            }]}),
        );
        fixture
            .service
            .upsert_native_status(NativeStatusUpdate {
                tenant: "gh-acme-repo".to_string(),
                repository: "acme/repo".to_string(),
                run_id,
                attempt: 2,
                job_name: "test".to_string(),
                target_sha: sha,
                pr_number: Some(9),
                state: CommitState::Pending,
                description: "stale pending".to_string(),
                target_url: None,
            })
            .await
            .unwrap();
        assert_eq!(
            fixture.transport.status_posts().len(),
            1,
            "same-attempt pending must never regress remote terminal status"
        );
        let key_2 = StatusKey {
            tenant: "gh-acme-repo".to_string(),
            run_id,
            attempt: 2,
            context_hash: sha256_hex(context.as_bytes()),
        };
        let state_2: StatusState = fixture
            .service
            .read_json(&fixture.service.state_path(&key_2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state_2.state, CommitState::Success);
    }
}
