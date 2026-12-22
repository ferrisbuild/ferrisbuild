//! Native GitHub CI orchestrator (`crates/github_ci`).
//!
//! Runs exclusively on the active `rbe-cache` leader:
//! - sweeps `ci-deliveries/` every 3 seconds,
//! - reads and validates `.ferris/ci.yaml` (Linux `arm64` only),
//! - evaluates `fork_policy` (`trusted_only` default via live
//!   `GET /collaborators/{login}/permission`) with idempotent `Pending -> Approved`
//!   transitions in `ci-approvals/` driven by the 1-click Check Run
//!   `"FerrisBuild / approval"` (`"Approve and run"`) or the `ferris:run` label,
//! - schedules acyclic DAG `needs` jobs into isolated `ferris-oss-ci` pods via
//!   `Sandboxes::create_internal` with ephemeral `ferris_ci_v1` tokens and
//!   read-only `/run/ferris-ci/steps.json`,
//! - enforces `scheduling_timeout`, max 1x Spot retry (`attempt + 1`),
//!   pre-`graph_publish` `git/ref` freshness checks, failover adoption, and
//!   128 KiB redacted pod log capture.

pub mod api;
pub mod approval;
pub mod config;
pub mod state;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;
use tracing::{info, warn};

use rbe_bes::{CiWebhookDelivery, CommitState, GitHubStatusService, NativeStatusUpdate};
use rbe_core::github_oidc::{GitHubPrRole, GitHubRepoPolicy, NativeCiPolicy};
use rbe_core::native_ci_token::{NativeCiTokenClaims, NativeCiTokenRole};
use rbe_core::role::Role;
use rbe_core::tenant::Tenant;
use rbe_metrics::Metrics;
use rbe_sandbox::sandbox::{
    Cause, InternalCreateOptions, Reach, SandboxError, SandboxRequest, SandboxState, Sandboxes,
};

use crate::approval::{
    allows_auto_run, create_approval_check_run, delete_approval_label, extract_pr_fields,
    fetch_collaborator_permission, fetch_live_pull_request, has_triage_permission,
    has_write_permission, parse_approval_external_id, parse_rerun_target,
    patch_approval_check_run_approved, patch_approval_check_run_cancelled, pr_touches_ci_yaml,
    ApprovalState,
};
use crate::config::{
    parse_ci_yaml, parse_github_contents_response, CiConfig, ConfigError, MountedStepsPayload,
    CONFIG_STATUS_JOB_NAME,
};
use crate::state::{redact_ci_log, CiEventKind, CiJobRecord, CiJobStatus, CiRun, MAX_CI_LOG_BYTES};

/// Polling cadence for `ci-deliveries/` and active job reconciliation.
pub const POLL_INTERVAL: Duration = Duration::from_secs(3);
/// Retention window for `ci-runs/` and `ci-logs/` in object storage.
const STATE_RETENTION: Duration = Duration::from_secs(30 * 24 * 3600);
/// Token TTL buffer beyond a job's configured `timeout_secs`.
const TOKEN_TTL_GRACE_SECS: u64 = 120;
/// Maximum automatic Spot infrastructure retries per job.
const MAX_SPOT_INFRA_RETRIES: u32 = 1;
/// Extra tail bytes fetched before redaction so tokens straddling the 128 KiB
/// boundary are masked intact prior to final tail trimming.
const LOG_REDACTION_HEADROOM_BYTES: usize = 4 * 1024;
/// Entrypoint executed inside `//oci:ci-runner` run pods.
const CI_RUNNER_ENTRYPOINT: &str = "/usr/local/bin/ferris-ci-entrypoint";

/// Live repository and native CI policy lookup (backed by `AuthState`).
pub type NativeCiPolicyFn =
    Arc<dyn Fn(&Tenant) -> Option<(GitHubRepoPolicy, NativeCiPolicy)> + Send + Sync>;

/// Signing, immediate revocation, and active-job tracking interface for
/// `ferris_ci_v1` ephemeral tokens.
#[async_trait]
pub trait NativeCiTokenAuthority: Send + Sync {
    fn sign(&self, claims: &NativeCiTokenClaims) -> Result<String>;
    async fn revoke(&self, jti: &str, exp: u64) -> Result<()>;
    async fn sweep_expired(&self, now_unix: u64) -> usize;
    fn set_active_jobs(&self, count: usize);
}

/// Dependencies required to run [`NativeCiOrchestrator`].
pub struct NativeCiDependencies {
    pub role: Role,
    pub github_status: Arc<GitHubStatusService>,
    pub sandboxes: Arc<Sandboxes>,
    pub policy: NativeCiPolicyFn,
    pub tokens: Arc<dyn NativeCiTokenAuthority>,
    pub metrics: Arc<Metrics>,
}

/// Leader-only orchestrator for native GitHub CI runs.
#[derive(Clone)]
pub struct NativeCiOrchestrator {
    inner: Arc<Inner>,
}

struct Inner {
    role: Role,
    github: Arc<GitHubStatusService>,
    sandboxes: Arc<Sandboxes>,
    policy: NativeCiPolicyFn,
    tokens: Arc<dyn NativeCiTokenAuthority>,
    metrics: Arc<Metrics>,
    state_lock: Mutex<()>,
    active_runs: parking_lot::Mutex<Option<BTreeSet<(String, u64)>>>,
    ephemeral_tokens: parking_lot::Mutex<HashMap<String, String>>,
    retention: parking_lot::Mutex<Duration>,
}

impl NativeCiOrchestrator {
    pub fn new(deps: NativeCiDependencies) -> Self {
        Self {
            inner: Arc::new(Inner {
                role: deps.role,
                github: deps.github_status,
                sandboxes: deps.sandboxes,
                policy: deps.policy,
                tokens: deps.tokens,
                metrics: deps.metrics,
                state_lock: Mutex::new(()),
                active_runs: parking_lot::Mutex::new(None),
                ephemeral_tokens: parking_lot::Mutex::new(HashMap::new()),
                retention: parking_lot::Mutex::new(STATE_RETENTION),
            }),
        }
    }

    fn track_active_run(&self, tenant: &str, run_id: u64) {
        if let Some(active) = self.inner.active_runs.lock().as_mut() {
            active.insert((tenant.to_string(), run_id));
        }
    }

    fn untrack_active_run(&self, tenant: &str, run_id: u64) {
        if let Some(active) = self.inner.active_runs.lock().as_mut() {
            active.remove(&(tenant.to_string(), run_id));
        }
    }

    #[cfg(test)]
    pub(crate) fn with_retention(self, retention: Duration) -> Self {
        *self.inner.retention.lock() = retention;
        self
    }

    fn store(&self) -> &Arc<dyn ObjectStore> {
        self.inner.github.store()
    }

    fn path(&self, relative: &str) -> ObjectPath {
        ObjectPath::from(format!("{}{relative}", self.inner.github.prefix()))
    }

    fn approval_path(&self, tenant: &str, pr_number: u64) -> ObjectPath {
        self.path(&format!("ci-approvals/{tenant}/pr-{pr_number}.json"))
    }

    fn run_path(&self, tenant: &str, run_id: u64) -> ObjectPath {
        self.path(&format!("ci-runs/{tenant}/{run_id}.json"))
    }

    fn log_path(&self, tenant: &str, run_id: u64, attempt: u32, context_hash: &str) -> ObjectPath {
        self.path(&format!(
            "ci-logs/{tenant}/{run_id}/{attempt}/{context_hash}.log"
        ))
    }

    async fn read_json<T: DeserializeOwned>(&self, path: &ObjectPath) -> Result<Option<T>> {
        match self.store().get(path).await {
            Ok(result) => Ok(Some(serde_json::from_slice(&result.bytes().await?)?)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn write_json<T: Serialize>(&self, path: &ObjectPath, value: &T) -> Result<()> {
        self.store()
            .put(path, PutPayload::from(serde_json::to_vec(value)?))
            .await?;
        Ok(())
    }

    async fn list_paths(&self, relative: &str) -> Result<Vec<ObjectPath>> {
        let mut paths: Vec<ObjectPath> = self
            .store()
            .list(Some(&self.path(relative)))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await?;
        paths.sort();
        Ok(paths)
    }

    /// Runs the 3-second leader loop until `role` closes.
    pub async fn run(&self) {
        let mut interval = tokio::time::interval(POLL_INTERVAL);
        let mut adopted = false;
        let mut sweep_at = std::time::Instant::now();
        loop {
            tokio::select! {
                _ = self.inner.role.closed() => break,
                _ = interval.tick() => {
                    if !self.inner.role.is_leader() {
                        adopted = false;
                        *self.inner.active_runs.lock() = None;
                        self.inner.metrics.set_github_ci_active_jobs(0);
                        self.inner.tokens.set_active_jobs(0);
                        continue;
                    }
                    if !adopted {
                        if let Err(err) = self.inner.github.sync_native_run_id_floor().await {
                            warn!("Native CI run_id floor sync failed: {err:#}");
                        }
                        if let Err(err) = self.adopt_active_runs().await {
                            warn!("Native CI failover adoption failed: {err:#}");
                        }
                        adopted = true;
                    }
                    if let Err(err) = self.tick_once().await {
                        warn!("Native CI orchestrator tick failed: {err:#}");
                    }
                    if sweep_at.elapsed() >= Duration::from_secs(3600) {
                        if let Err(err) = self.sweep_expired().await {
                            warn!("Native CI sweeper failed: {err:#}");
                        }
                        sweep_at = std::time::Instant::now();
                    }
                }
            }
        }
    }

    /// Executes one full leader tick: process pending `ci-deliveries/` and
    /// reconcile + dispatch active `ci-runs/`.
    pub async fn tick_once(&self) -> Result<()> {
        if !self.inner.role.is_leader() {
            return Ok(());
        }
        self.process_deliveries_once().await?;
        self.reconcile_runs_once().await?;
        Ok(())
    }

    /// Adopts any in-flight `ci-runs/` after a leader failover by scanning S3
    /// once to hydrate the in-memory active-run index and reconciling each
    /// running job against live Kubernetes pods.
    pub async fn adopt_active_runs(&self) -> Result<usize> {
        if !self.inner.role.is_leader() {
            return Ok(0);
        }
        let runs = self.hydrate_active_runs().await?;
        let adopted_count = runs.len();
        if adopted_count > 0 {
            info!("Adopted {adopted_count} active native GitHub CI run(s) after failover");
        }
        self.reconcile_runs_once().await?;
        Ok(adopted_count)
    }

    /// Sweeps `ci-runs/`, `ci-logs/`, and expired `ci-revoked/` entries past
    /// retention.
    pub async fn sweep_expired(&self) -> Result<()> {
        if !self.inner.role.is_leader() {
            return Ok(());
        }
        let retention = *self.inner.retention.lock();
        let cutoff = Utc::now() - ChronoDuration::from_std(retention).unwrap_or_default();
        for path in self.list_paths("ci-runs/").await? {
            if let Some(run) = self.read_json::<CiRun>(&path).await? {
                if !run.is_active() && run.finished_at.unwrap_or(run.updated_at) < cutoff {
                    let _ = self.store().delete(&path).await;
                }
            }
        }
        let log_metas: Vec<_> = self
            .store()
            .list(Some(&self.path("ci-logs/")))
            .try_collect()
            .await?;
        for meta in log_metas {
            if meta.last_modified < cutoff {
                let _ = self.store().delete(&meta.location).await;
            }
        }
        let now_unix = Utc::now().timestamp().max(0) as u64;
        let _ = self.inner.tokens.sweep_expired(now_unix).await;
        Ok(())
    }

    /// Processes all unprocessed entries currently under `ci-deliveries/`.
    pub async fn process_deliveries_once(&self) -> Result<()> {
        if !self.inner.role.is_leader() {
            return Ok(());
        }
        for path in self.list_paths("ci-deliveries/").await? {
            let Some(mut delivery) = self.read_json::<CiWebhookDelivery>(&path).await? else {
                continue;
            };
            if delivery.processed_at.is_some() {
                continue;
            }
            if delivery
                .next_attempt_at
                .is_some_and(|next| next > Utc::now())
            {
                continue;
            }
            let event_type = delivery.event_type.clone();
            match self.handle_delivery(&delivery).await {
                Ok(outcome) => {
                    delivery.processed_at = Some(Utc::now());
                    delivery.last_error = None;
                    self.inner
                        .metrics
                        .record_github_ci_delivery(&event_type, outcome);
                }
                Err(err) => {
                    warn!(
                        "Native CI delivery {} ({}) failed, retrying: {err:#}",
                        delivery.delivery_id, event_type
                    );
                    delivery.last_error = Some(err.to_string());
                    delivery.next_attempt_at = Some(Utc::now() + ChronoDuration::seconds(15));
                    self.inner
                        .metrics
                        .record_github_ci_delivery(&event_type, "retry");
                }
            }
            self.write_json(&path, &delivery).await?;
        }
        Ok(())
    }

    async fn handle_delivery(&self, delivery: &CiWebhookDelivery) -> Result<&'static str> {
        let Some(tenant) = Tenant::parse(&delivery.tenant).filter(|t| !t.is_shared()) else {
            return Ok("ignored");
        };
        let Some((repo_policy, native_policy)) = (self.inner.policy)(&tenant) else {
            return Ok("disabled");
        };
        let Some(repository) = delivery.payload["repository"]["full_name"].as_str() else {
            return Ok("ignored");
        };
        match delivery.event_type.as_str() {
            "push" => {
                self.handle_push(
                    &tenant,
                    &repo_policy,
                    &native_policy,
                    repository,
                    &delivery.payload,
                )
                .await
            }
            "pull_request" => {
                self.handle_pull_request(
                    &tenant,
                    &repo_policy,
                    &native_policy,
                    repository,
                    &delivery.payload,
                )
                .await
            }
            "check_run" => {
                self.handle_check_run(
                    &tenant,
                    &repo_policy,
                    &native_policy,
                    repository,
                    &delivery.payload,
                )
                .await
            }
            "issue_comment" => {
                self.handle_issue_comment(
                    &tenant,
                    &repo_policy,
                    &native_policy,
                    repository,
                    &delivery.payload,
                )
                .await
            }
            _ => Ok("ignored"),
        }
    }

    async fn fetch_and_parse_config(
        &self,
        repository: &str,
        head_sha: &str,
        native_policy: &NativeCiPolicy,
    ) -> Result<std::result::Result<Option<CiConfig>, ConfigError>> {
        let response = self
            .inner
            .github
            .github_repo_request(
                repository,
                reqwest::Method::GET,
                &format!("/contents/.ferris/ci.yaml?ref={head_sha}"),
                None,
            )
            .await?;
        let raw = match parse_github_contents_response(response.status, &response.body) {
            Ok(Some(raw)) => raw,
            Ok(None) => return Ok(Ok(None)),
            Err(err) => return Ok(Err(err)),
        };
        match parse_ci_yaml(&raw, native_policy) {
            Ok(cfg) => Ok(Ok(Some(cfg))),
            Err(err) => Ok(Err(err)),
        }
    }

    async fn publish_config_error(
        &self,
        tenant: &Tenant,
        repository: &str,
        head_sha: &str,
        pr_number: Option<u64>,
        err: &ConfigError,
    ) -> Result<()> {
        let run_id = self.inner.github.next_native_run_id();
        self.inner
            .github
            .upsert_native_status(NativeStatusUpdate {
                tenant: tenant.as_str().to_string(),
                repository: repository.to_string(),
                run_id,
                attempt: 1,
                job_name: CONFIG_STATUS_JOB_NAME.to_string(),
                target_sha: head_sha.to_string(),
                pr_number,
                state: CommitState::Error,
                description: err.message().to_string(),
                target_url: None,
            })
            .await
    }

    async fn handle_push(
        &self,
        tenant: &Tenant,
        repo_policy: &GitHubRepoPolicy,
        native_policy: &NativeCiPolicy,
        repository: &str,
        payload: &Value,
    ) -> Result<&'static str> {
        if payload["deleted"].as_bool() == Some(true) {
            return Ok("ignored");
        }
        let expected_ref = format!("refs/heads/{}", repo_policy.default_branch);
        if payload["ref"].as_str() != Some(expected_ref.as_str()) {
            return Ok("ignored");
        }
        let Some(head_sha) = payload["after"]
            .as_str()
            .filter(|sha| is_valid_sha(sha) && !sha.bytes().all(|b| b == b'0'))
            .map(str::to_ascii_lowercase)
        else {
            return Ok("ignored");
        };

        self.cancel_active_runs_where(
            tenant.as_str(),
            |run| run.event == CiEventKind::PushDefaultBranch && run.head_sha != head_sha,
            "Superseded by newer commit on default branch",
        )
        .await?;

        let config = match self
            .fetch_and_parse_config(repository, &head_sha, native_policy)
            .await?
        {
            Ok(Some(config)) => config,
            Ok(None) => {
                self.inner.metrics.record_github_ci_run("push", "no_config");
                return Ok("no_config");
            }
            Err(err) => {
                self.publish_config_error(tenant, repository, &head_sha, None, &err)
                    .await?;
                self.inner
                    .metrics
                    .record_github_ci_run("push", "config_error");
                return Ok("config_error");
            }
        };

        let run_id = self.inner.github.next_native_run_id();
        self.start_run(
            run_id,
            tenant,
            repository,
            CiEventKind::PushDefaultBranch,
            &head_sha,
            &repo_policy.default_branch,
            None,
            &config,
        )
        .await?;
        self.inner.metrics.record_github_ci_run("push", "started");
        Ok("started")
    }

    async fn handle_pull_request(
        &self,
        tenant: &Tenant,
        repo_policy: &GitHubRepoPolicy,
        native_policy: &NativeCiPolicy,
        repository: &str,
        payload: &Value,
    ) -> Result<&'static str> {
        let Some(action) = payload["action"].as_str() else {
            return Ok("ignored");
        };
        let Some((pr_number, head_sha, author_login, author_association)) =
            extract_pr_fields(payload)
        else {
            return Ok("ignored");
        };

        match action {
            "closed" => {
                self.retire_pending_approval(
                    tenant.as_str(),
                    repository,
                    pr_number,
                    &head_sha,
                    true,
                    "Pull request closed",
                )
                .await?;
                self.cancel_active_runs_where(
                    tenant.as_str(),
                    |run| run.pr_number == Some(pr_number),
                    "Pull request closed",
                )
                .await?;
                self.inner
                    .metrics
                    .record_github_ci_run("pull_request", "cancelled");
                Ok("cancelled")
            }
            "synchronize" => {
                let _ = delete_approval_label(&self.inner.github, repository, pr_number).await;
                self.retire_pending_approval(
                    tenant.as_str(),
                    repository,
                    pr_number,
                    &head_sha,
                    false,
                    "Superseded by newer commit",
                )
                .await?;
                self.cancel_active_runs_where(
                    tenant.as_str(),
                    |run| run.pr_number == Some(pr_number) && run.head_sha != head_sha,
                    "Superseded by newer commit",
                )
                .await?;
                self.evaluate_pr_open_or_sync(
                    tenant,
                    repo_policy,
                    native_policy,
                    repository,
                    pr_number,
                    &head_sha,
                    &author_login,
                    author_association.as_deref(),
                )
                .await
            }
            "opened" | "reopened" => {
                self.evaluate_pr_open_or_sync(
                    tenant,
                    repo_policy,
                    native_policy,
                    repository,
                    pr_number,
                    &head_sha,
                    &author_login,
                    author_association.as_deref(),
                )
                .await
            }
            "labeled" => {
                if payload["label"]["name"].as_str() != Some(rbe_bes::NATIVE_CI_APPROVAL_LABEL) {
                    return Ok("ignored");
                }
                self.handle_label_approval(
                    tenant,
                    repo_policy,
                    native_policy,
                    repository,
                    pr_number,
                    &head_sha,
                    payload,
                )
                .await
            }
            _ => Ok("ignored"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_pr_open_or_sync(
        &self,
        tenant: &Tenant,
        repo_policy: &GitHubRepoPolicy,
        native_policy: &NativeCiPolicy,
        repository: &str,
        pr_number: u64,
        head_sha: &str,
        author_login: &str,
        author_association: Option<&str>,
    ) -> Result<&'static str> {
        let config = match self
            .fetch_and_parse_config(repository, head_sha, native_policy)
            .await?
        {
            Ok(Some(config)) => config,
            Ok(None) => {
                self.inner
                    .metrics
                    .record_github_ci_run("pull_request", "no_config");
                return Ok("no_config");
            }
            Err(err) => {
                self.publish_config_error(tenant, repository, head_sha, Some(pr_number), &err)
                    .await?;
                self.inner
                    .metrics
                    .record_github_ci_run("pull_request", "config_error");
                return Ok("config_error");
            }
        };
        if config.jobs_for_event(false).is_empty() {
            return Ok("no_jobs");
        }

        let live_permission =
            fetch_collaborator_permission(&self.inner.github, repository, author_login).await?;
        let auto_run = allows_auto_run(
            native_policy.fork_policy,
            live_permission.as_deref(),
            author_association,
        );

        let approval_path = self.approval_path(tenant.as_str(), pr_number);
        if auto_run {
            let run_id = {
                let _guard = self.inner.state_lock.lock().await;
                if let Some(existing) = self.read_json::<ApprovalState>(&approval_path).await? {
                    if existing.is_approved_for(head_sha).is_some() {
                        return Ok("duplicate");
                    }
                }
                let run_id = self.inner.github.next_native_run_id();
                self.write_json(
                    &approval_path,
                    &ApprovalState::Approved {
                        head_sha: head_sha.to_string(),
                        run_id,
                        approved_by: author_login.to_string(),
                        approved_at: Utc::now(),
                        check_run_id: None,
                    },
                )
                .await?;
                run_id
            };
            self.start_run(
                run_id,
                tenant,
                repository,
                CiEventKind::PullRequest,
                head_sha,
                &repo_policy.default_branch,
                Some(pr_number),
                &config,
            )
            .await?;
            self.inner
                .metrics
                .record_github_ci_run("pull_request", "started");
            return Ok("started");
        }

        let touched_ci_yaml = pr_touches_ci_yaml(&self.inner.github, repository, pr_number).await;
        let _guard = self.inner.state_lock.lock().await;
        if let Some(existing) = self.read_json::<ApprovalState>(&approval_path).await? {
            match existing {
                ApprovalState::Approved {
                    head_sha: ref sha, ..
                } if sha.eq_ignore_ascii_case(head_sha) => return Ok("duplicate"),
                ApprovalState::Pending {
                    head_sha: ref sha, ..
                } if sha.eq_ignore_ascii_case(head_sha) => return Ok("duplicate"),
                _ => {}
            }
        }
        let check_run_id = create_approval_check_run(
            &self.inner.github,
            repository,
            pr_number,
            head_sha,
            author_login,
            touched_ci_yaml,
        )
        .await?;
        self.write_json(
            &approval_path,
            &ApprovalState::Pending {
                head_sha: head_sha.to_string(),
                check_run_id,
                created_at: Utc::now(),
            },
        )
        .await?;
        self.inner
            .metrics
            .record_github_ci_run("pull_request", "awaiting_approval");
        Ok("awaiting_approval")
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_label_approval(
        &self,
        tenant: &Tenant,
        repo_policy: &GitHubRepoPolicy,
        native_policy: &NativeCiPolicy,
        repository: &str,
        pr_number: u64,
        payload_head_sha: &str,
        payload: &Value,
    ) -> Result<&'static str> {
        let Some(sender) = payload["sender"]["login"].as_str() else {
            return Ok("ignored");
        };
        let permission =
            fetch_collaborator_permission(&self.inner.github, repository, sender).await?;
        if !permission.as_deref().is_some_and(has_triage_permission) {
            self.inner
                .metrics
                .record_github_ci_approval("label", "denied");
            return Ok("denied");
        }
        let _ = delete_approval_label(&self.inner.github, repository, pr_number).await;

        let live_pr = fetch_live_pull_request(&self.inner.github, repository, pr_number).await?;
        if live_pr.state != "open" || !live_pr.head_sha.eq_ignore_ascii_case(payload_head_sha) {
            let reason = if live_pr.state != "open" {
                "Pull request closed"
            } else {
                "Superseded by newer commit"
            };
            self.retire_pending_approval(
                tenant.as_str(),
                repository,
                pr_number,
                &live_pr.head_sha,
                live_pr.state != "open",
                reason,
            )
            .await?;
            self.inner
                .metrics
                .record_github_ci_approval("label", "stale");
            return Ok("stale");
        }

        let approval_path = self.approval_path(tenant.as_str(), pr_number);
        let (run_id, pending_check_run_id) = {
            let _guard = self.inner.state_lock.lock().await;
            let existing = self.read_json::<ApprovalState>(&approval_path).await?;
            if let Some(ref state) = existing {
                if state.is_approved_for(&live_pr.head_sha).is_some() {
                    self.inner
                        .metrics
                        .record_github_ci_approval("label", "duplicate");
                    return Ok("duplicate");
                }
            }
            let check_run_id = existing.and_then(|s| s.pending_check_run_id());
            let run_id = self.inner.github.next_native_run_id();
            self.write_json(
                &approval_path,
                &ApprovalState::Approved {
                    head_sha: live_pr.head_sha.clone(),
                    run_id,
                    approved_by: sender.to_string(),
                    approved_at: Utc::now(),
                    check_run_id,
                },
            )
            .await?;
            (run_id, check_run_id)
        };

        if let Some(check_run_id) = pending_check_run_id {
            let _ = patch_approval_check_run_approved(
                &self.inner.github,
                repository,
                check_run_id,
                sender,
            )
            .await;
        }
        self.inner
            .metrics
            .record_github_ci_approval("label", "approved");

        let config = match self
            .fetch_and_parse_config(repository, &live_pr.head_sha, native_policy)
            .await?
        {
            Ok(Some(config)) => config,
            Ok(None) => return Ok("no_config"),
            Err(err) => {
                self.publish_config_error(
                    tenant,
                    repository,
                    &live_pr.head_sha,
                    Some(pr_number),
                    &err,
                )
                .await?;
                return Ok("config_error");
            }
        };
        self.start_run(
            run_id,
            tenant,
            repository,
            CiEventKind::PullRequest,
            &live_pr.head_sha,
            &repo_policy.default_branch,
            Some(pr_number),
            &config,
        )
        .await?;
        self.inner
            .metrics
            .record_github_ci_run("pull_request", "started");
        Ok("approved")
    }

    async fn handle_check_run(
        &self,
        tenant: &Tenant,
        repo_policy: &GitHubRepoPolicy,
        native_policy: &NativeCiPolicy,
        repository: &str,
        payload: &Value,
    ) -> Result<&'static str> {
        if payload["action"].as_str() != Some("requested_action")
            || payload["requested_action"]["identifier"].as_str()
                != Some(rbe_bes::NATIVE_CI_APPROVAL_ACTION_ID)
        {
            return Ok("ignored");
        }
        let Some(check_run_id) = payload["check_run"]["id"].as_u64() else {
            return Ok("ignored");
        };
        let Some(check_head_sha) = payload["check_run"]["head_sha"]
            .as_str()
            .filter(|sha| is_valid_sha(sha))
            .map(str::to_ascii_lowercase)
        else {
            return Ok("ignored");
        };
        let Some(external_id) = payload["check_run"]["external_id"].as_str() else {
            return Ok("ignored");
        };
        let Some((pr_number, ext_sha)) = parse_approval_external_id(external_id) else {
            return Ok("ignored");
        };
        if !ext_sha.eq_ignore_ascii_case(&check_head_sha) {
            return Ok("ignored");
        }
        let Some(sender) = payload["sender"]["login"].as_str() else {
            return Ok("ignored");
        };

        let permission =
            fetch_collaborator_permission(&self.inner.github, repository, sender).await?;
        if !permission.as_deref().is_some_and(has_write_permission) {
            self.inner
                .metrics
                .record_github_ci_approval("check_run", "denied");
            return Ok("denied");
        }

        let live_pr = fetch_live_pull_request(&self.inner.github, repository, pr_number).await?;
        if live_pr.state != "open" || !live_pr.head_sha.eq_ignore_ascii_case(&check_head_sha) {
            let reason = if live_pr.state != "open" {
                "Pull request closed"
            } else {
                "Superseded by newer commit"
            };
            let _ = patch_approval_check_run_cancelled(
                &self.inner.github,
                repository,
                check_run_id,
                reason,
            )
            .await;
            self.inner
                .metrics
                .record_github_ci_approval("check_run", "stale");
            return Ok("stale");
        }

        let approval_path = self.approval_path(tenant.as_str(), pr_number);
        let run_id = {
            let _guard = self.inner.state_lock.lock().await;
            if let Some(existing) = self.read_json::<ApprovalState>(&approval_path).await? {
                if existing.is_approved_for(&check_head_sha).is_some() {
                    self.inner
                        .metrics
                        .record_github_ci_approval("check_run", "duplicate");
                    return Ok("duplicate");
                }
            }
            let run_id = self.inner.github.next_native_run_id();
            self.write_json(
                &approval_path,
                &ApprovalState::Approved {
                    head_sha: check_head_sha.clone(),
                    run_id,
                    approved_by: sender.to_string(),
                    approved_at: Utc::now(),
                    check_run_id: Some(check_run_id),
                },
            )
            .await?;
            run_id
        };

        let _ =
            patch_approval_check_run_approved(&self.inner.github, repository, check_run_id, sender)
                .await;
        self.inner
            .metrics
            .record_github_ci_approval("check_run", "approved");

        let config = match self
            .fetch_and_parse_config(repository, &check_head_sha, native_policy)
            .await?
        {
            Ok(Some(config)) => config,
            Ok(None) => return Ok("no_config"),
            Err(err) => {
                self.publish_config_error(
                    tenant,
                    repository,
                    &check_head_sha,
                    Some(pr_number),
                    &err,
                )
                .await?;
                return Ok("config_error");
            }
        };
        self.start_run(
            run_id,
            tenant,
            repository,
            CiEventKind::PullRequest,
            &check_head_sha,
            &repo_policy.default_branch,
            Some(pr_number),
            &config,
        )
        .await?;
        self.inner
            .metrics
            .record_github_ci_run("pull_request", "started");
        Ok("approved")
    }

    async fn handle_issue_comment(
        &self,
        tenant: &Tenant,
        _repo_policy: &GitHubRepoPolicy,
        _native_policy: &NativeCiPolicy,
        repository: &str,
        payload: &Value,
    ) -> Result<&'static str> {
        if payload["action"].as_str() != Some("created")
            || payload["issue"]["pull_request"].is_null()
        {
            return Ok("ignored");
        }
        let Some(body) = payload["comment"]["body"].as_str() else {
            return Ok("ignored");
        };
        if !rbe_bes::is_ferris_rerun_comment(body) {
            return Ok("ignored");
        }
        let Some(pr_number) = payload["issue"]["number"].as_u64() else {
            return Ok("ignored");
        };
        let Some(sender) = payload["sender"]["login"].as_str() else {
            return Ok("ignored");
        };
        let permission =
            fetch_collaborator_permission(&self.inner.github, repository, sender).await?;
        if !permission.as_deref().is_some_and(has_write_permission) {
            return Ok("denied");
        }
        let live_pr = fetch_live_pull_request(&self.inner.github, repository, pr_number).await?;
        if live_pr.state != "open" {
            return Ok("ignored");
        }

        let approval_path = self.approval_path(tenant.as_str(), pr_number);
        let Some(existing_approval) = self.read_json::<ApprovalState>(&approval_path).await? else {
            return Ok("unapproved");
        };
        let Some(run_id) = existing_approval.is_approved_for(&live_pr.head_sha) else {
            return Ok("unapproved");
        };

        let target = parse_rerun_target(body);
        let run_path = self.run_path(tenant.as_str(), run_id);
        let updates = {
            let _guard = self.inner.state_lock.lock().await;
            let Some(mut run) = self.read_json::<CiRun>(&run_path).await? else {
                return Ok("not_found");
            };
            if !run.head_sha.eq_ignore_ascii_case(&live_pr.head_sha) {
                return Ok("stale");
            }
            let Some(selected) = run.select_rerun_jobs(target.as_deref()) else {
                return Ok("unknown_job");
            };
            if selected.is_empty() {
                return Ok("nothing_to_rerun");
            }
            let now = Utc::now();
            run.attempt = run.attempt.saturating_add(1);
            run.cancelled_reason = None;
            run.finished_at = None;
            run.updated_at = now;
            let mut status_updates = Vec::new();
            for slug in selected {
                if let Some(job) = run.jobs.get_mut(&slug) {
                    if let (Some(jti), Some(exp)) = (job.token_jti.take(), job.token_exp.take()) {
                        let _ = self.inner.tokens.revoke(&jti, exp).await;
                    }
                    if let Some(sandbox_id) = job.sandbox_id.take() {
                        let _ = self
                            .inner
                            .sandboxes
                            .delete(&sandbox_id, Reach::Everyone)
                            .await;
                    }
                    job.attempt = run.attempt;
                    job.status = CiJobStatus::Pending;
                    job.summary = "Queued (rerun)".to_string();
                    job.infra_retries = 0;
                    job.launched_at = None;
                    job.started_at = None;
                    job.finished_at = None;
                    job.has_log = false;
                    job.exit_code = None;
                    status_updates.push(NativeStatusUpdate {
                        tenant: run.tenant.clone(),
                        repository: run.repository.clone(),
                        run_id: run.run_id,
                        attempt: job.attempt,
                        job_name: job.name.clone(),
                        target_sha: run.head_sha.clone(),
                        pr_number: run.pr_number,
                        state: CommitState::Pending,
                        description: job.summary.clone(),
                        target_url: None,
                    });
                }
            }
            self.write_json(&run_path, &run).await?;
            self.track_active_run(tenant.as_str(), run_id);
            status_updates
        };

        for update in updates {
            self.inner.github.upsert_native_status(update).await?;
        }
        self.inner.metrics.record_github_ci_run("rerun", "started");
        Ok("rerun")
    }

    async fn retire_pending_approval(
        &self,
        tenant: &str,
        repository: &str,
        pr_number: u64,
        new_head_sha: &str,
        closed: bool,
        reason: &str,
    ) -> Result<()> {
        let approval_path = self.approval_path(tenant, pr_number);
        let pending_check_run_id = {
            let _guard = self.inner.state_lock.lock().await;
            let Some(existing) = self.read_json::<ApprovalState>(&approval_path).await? else {
                return Ok(());
            };
            let check_run_id = existing.pending_check_run_id();
            let should_retire = closed
                || match &existing {
                    ApprovalState::Pending { head_sha, .. } => {
                        !head_sha.eq_ignore_ascii_case(new_head_sha)
                    }
                    ApprovalState::Approved { head_sha, .. } => {
                        !head_sha.eq_ignore_ascii_case(new_head_sha)
                    }
                    ApprovalState::Superseded { .. } | ApprovalState::Closed { .. } => false,
                };
            if should_retire {
                let next = if closed {
                    ApprovalState::Closed {
                        head_sha: new_head_sha.to_string(),
                        updated_at: Utc::now(),
                    }
                } else {
                    ApprovalState::Superseded {
                        head_sha: new_head_sha.to_string(),
                        updated_at: Utc::now(),
                    }
                };
                self.write_json(&approval_path, &next).await?;
            }
            check_run_id.filter(|_| should_retire)
        };
        if let Some(check_run_id) = pending_check_run_id {
            let _ = patch_approval_check_run_cancelled(
                &self.inner.github,
                repository,
                check_run_id,
                reason,
            )
            .await;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_run(
        &self,
        run_id: u64,
        tenant: &Tenant,
        repository: &str,
        event: CiEventKind,
        head_sha: &str,
        default_branch: &str,
        pr_number: Option<u64>,
        config: &CiConfig,
    ) -> Result<()> {
        let selected = config.jobs_for_event(event.is_push_default_branch());
        if selected.is_empty() {
            return Ok(());
        }
        let now = Utc::now();
        let mut jobs = BTreeMap::new();
        let mut initial_statuses = Vec::new();
        for (slug, spec) in selected {
            let record = CiJobRecord::from_spec(spec, 1, now);
            initial_statuses.push(NativeStatusUpdate {
                tenant: tenant.as_str().to_string(),
                repository: repository.to_string(),
                run_id,
                attempt: 1,
                job_name: record.name.clone(),
                target_sha: head_sha.to_string(),
                pr_number,
                state: CommitState::Pending,
                description: record.summary.clone(),
                target_url: None,
            });
            jobs.insert(slug, record);
        }
        let run = CiRun {
            run_id,
            attempt: 1,
            tenant: tenant.as_str().to_string(),
            repository: repository.to_string(),
            event,
            head_sha: head_sha.to_string(),
            default_branch: default_branch.to_string(),
            pr_number,
            created_at: now,
            updated_at: now,
            finished_at: None,
            cancelled_reason: None,
            jobs,
        };
        {
            let _guard = self.inner.state_lock.lock().await;
            self.write_json(&self.run_path(tenant.as_str(), run_id), &run)
                .await?;
            self.track_active_run(tenant.as_str(), run_id);
        }
        for status in initial_statuses {
            self.inner.github.upsert_native_status(status).await?;
        }
        Ok(())
    }

    async fn cancel_run_in_place(
        &self,
        path: &ObjectPath,
        run: &mut CiRun,
        reason: &str,
    ) -> Result<bool> {
        let mut to_delete = Vec::new();
        let mut to_revoke = Vec::new();
        let mut status_updates = Vec::new();
        let now = Utc::now();
        {
            let _guard = self.inner.state_lock.lock().await;
            let Some(mut latest) = self.read_json::<CiRun>(path).await? else {
                self.untrack_active_run(&run.tenant, run.run_id);
                return Ok(false);
            };
            if !latest.is_active() {
                *run = latest;
                self.untrack_active_run(&run.tenant, run.run_id);
                return Ok(false);
            }
            latest.cancelled_reason = Some(reason.to_string());
            latest.updated_at = now;
            latest.finished_at = Some(now);
            for job in latest.jobs.values_mut() {
                if job.status.is_terminal() {
                    continue;
                }
                if let Some(sandbox_id) = job.sandbox_id.take() {
                    to_delete.push(sandbox_id);
                }
                if let (Some(jti), Some(exp)) = (job.token_jti.take(), job.token_exp.take()) {
                    to_revoke.push((jti, exp));
                }
                job.status = CiJobStatus::Cancelled;
                job.summary = reason.to_string();
                job.finished_at = Some(now);
                status_updates.push(NativeStatusUpdate {
                    tenant: latest.tenant.clone(),
                    repository: latest.repository.clone(),
                    run_id: latest.run_id,
                    attempt: job.attempt,
                    job_name: job.name.clone(),
                    target_sha: latest.head_sha.clone(),
                    pr_number: latest.pr_number,
                    state: CommitState::Error,
                    description: reason.to_string(),
                    target_url: None,
                });
            }
            self.write_json(path, &latest).await?;
            *run = latest;
            self.untrack_active_run(&run.tenant, run.run_id);
        }
        for (jti, exp) in to_revoke {
            let _ = self.inner.tokens.revoke(&jti, exp).await;
            self.inner.ephemeral_tokens.lock().remove(&jti);
        }
        for sandbox_id in to_delete {
            let _ = self
                .inner
                .sandboxes
                .delete(&sandbox_id, Reach::Everyone)
                .await;
        }
        for update in status_updates {
            let _ = self.inner.github.upsert_native_status(update).await;
            self.inner.metrics.record_github_ci_job("cancelled");
        }
        self.inner
            .metrics
            .record_github_ci_run(run.event.as_metric_label(), "cancelled");
        Ok(true)
    }

    async fn cancel_active_runs_where(
        &self,
        tenant: &str,
        predicate: impl Fn(&CiRun) -> bool,
        reason: &str,
    ) -> Result<()> {
        let cached_paths: Option<Vec<ObjectPath>> =
            self.inner.active_runs.lock().as_ref().map(|s| {
                s.iter()
                    .filter(|(t, _)| t == tenant)
                    .map(|(t, run_id)| self.run_path(t, *run_id))
                    .collect()
            });
        let paths = match cached_paths {
            Some(paths) => paths,
            None => self.list_paths(&format!("ci-runs/{tenant}/")).await?,
        };
        for path in paths {
            let Some(mut run) = self.read_json::<CiRun>(&path).await? else {
                continue;
            };
            if !run.is_active() {
                self.untrack_active_run(&run.tenant, run.run_id);
                continue;
            }
            if !predicate(&run) {
                continue;
            }
            self.cancel_run_in_place(&path, &mut run, reason).await?;
        }
        Ok(())
    }

    async fn hydrate_active_runs(&self) -> Result<Vec<(ObjectPath, CiRun)>> {
        let mut active = Vec::new();
        let mut keys = BTreeSet::new();
        for path in self.list_paths("ci-runs/").await? {
            if let Some(run) = self.read_json::<CiRun>(&path).await? {
                if run.is_active() {
                    keys.insert((run.tenant.clone(), run.run_id));
                    active.push((path, run));
                }
            }
        }
        *self.inner.active_runs.lock() = Some(keys);
        active.sort_by_key(|(_, run)| run.run_id);
        Ok(active)
    }

    async fn load_active_runs(&self) -> Result<Vec<(ObjectPath, CiRun)>> {
        let cached_keys: Option<Vec<(String, u64)>> = self
            .inner
            .active_runs
            .lock()
            .as_ref()
            .map(|set| set.iter().cloned().collect());
        let Some(keys) = cached_keys else {
            return self.hydrate_active_runs().await;
        };
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut active = Vec::with_capacity(keys.len());
        for (tenant, run_id) in keys {
            let path = self.run_path(&tenant, run_id);
            match self.read_json::<CiRun>(&path).await? {
                Some(run) if run.is_active() => active.push((path, run)),
                _ => self.untrack_active_run(&tenant, run_id),
            }
        }
        active.sort_by_key(|(_, run)| run.run_id);
        Ok(active)
    }

    /// Reconciles every running pod, handles Spot retries / `scheduling_timeout`
    /// / downstream `needs` closure, and dispatches ready `Pending` jobs within
    /// per-tenant concurrency limits.
    pub async fn reconcile_runs_once(&self) -> Result<()> {
        if !self.inner.role.is_leader() {
            return Ok(());
        }
        let mut active_runs = self.load_active_runs().await?;
        let mut running_per_tenant: HashMap<String, usize> = HashMap::new();
        let mut active_runs_per_tenant: HashMap<String, usize> = HashMap::new();

        for (path, run) in &mut active_runs {
            let Some(tenant) = Tenant::parse(&run.tenant) else {
                continue;
            };
            let Some((_, native_policy)) = (self.inner.policy)(&tenant) else {
                self.cancel_run_in_place(path, run, "Native CI disabled for repository")
                    .await?;
                continue;
            };
            self.reconcile_running_jobs(path, run, &native_policy)
                .await?;
            if !run.is_active() {
                self.untrack_active_run(&run.tenant, run.run_id);
            }
            let currently_running = run
                .jobs
                .values()
                .filter(|job| job.status == CiJobStatus::Running)
                .count();
            *running_per_tenant.entry(run.tenant.clone()).or_insert(0) += currently_running;
        }

        for (path, run) in &mut active_runs {
            if !run.is_active() {
                continue;
            }
            let Some(tenant) = Tenant::parse(&run.tenant) else {
                continue;
            };
            let Some((repo_policy, native_policy)) = (self.inner.policy)(&tenant) else {
                continue;
            };
            let run_rank = active_runs_per_tenant
                .entry(run.tenant.clone())
                .or_insert(0);
            *run_rank += 1;
            if *run_rank <= native_policy.max_concurrent_runs {
                let tenant_running = running_per_tenant.entry(run.tenant.clone()).or_insert(0);
                self.dispatch_ready_jobs(path, run, &repo_policy, &native_policy, tenant_running)
                    .await?;
                if !run.is_active() {
                    self.untrack_active_run(&run.tenant, run.run_id);
                }
            }
        }

        let total_active_jobs: usize = active_runs
            .iter()
            .flat_map(|(_, run)| run.jobs.values())
            .filter(|job| job.status == CiJobStatus::Running)
            .count();
        self.inner
            .metrics
            .set_github_ci_active_jobs(total_active_jobs);
        self.inner.tokens.set_active_jobs(total_active_jobs);
        Ok(())
    }

    async fn reconcile_running_jobs(
        &self,
        path: &ObjectPath,
        run: &mut CiRun,
        native_policy: &NativeCiPolicy,
    ) -> Result<()> {
        let running_slugs: Vec<String> = run
            .jobs
            .iter()
            .filter(|(_, job)| job.status == CiJobStatus::Running)
            .map(|(slug, _)| slug.clone())
            .collect();
        let now = Utc::now();
        let header = RunHeader::from_run(run);
        let mut dirty = false;
        let mut status_updates = Vec::new();

        for slug in running_slugs {
            let Some(sandbox_id) = run.jobs.get(&slug).and_then(|j| j.sandbox_id.clone()) else {
                continue;
            };
            let pod_state = self.inner.sandboxes.get(&sandbox_id, Reach::Everyone).await;

            match pod_state {
                Ok(sandbox) => match sandbox.state {
                    SandboxState::Pending => {
                        let launched_at = run.jobs[&slug].launched_at.unwrap_or(run.created_at);
                        let waited_secs =
                            now.signed_duration_since(launched_at).num_seconds().max(0) as u64;
                        if waited_secs >= native_policy.scheduling_timeout_secs {
                            let job = run.jobs.get_mut(&slug).expect("job exists");
                            self.capture_redacted_log(
                                &header.tenant,
                                header.run_id,
                                job,
                                &sandbox_id,
                            )
                            .await;
                            self.revoke_job_token(job).await;
                            let _ = self
                                .inner
                                .sandboxes
                                .delete(&sandbox_id, Reach::Everyone)
                                .await;
                            job.sandbox_id = None;
                            job.status = CiJobStatus::Error;
                            job.summary = "Timed out waiting for runner".to_string();
                            job.finished_at = Some(now);
                            status_updates.push(header.status_update(job));
                            self.inner
                                .metrics
                                .record_github_ci_job("scheduling_timeout");
                            dirty = true;
                        }
                    }
                    SandboxState::Warming | SandboxState::Ready => {
                        let job = run.jobs.get_mut(&slug).expect("job exists");
                        if job.started_at.is_none() {
                            job.started_at = Some(now);
                            if let Some(launched) = job.launched_at {
                                let waited = now
                                    .signed_duration_since(launched)
                                    .num_milliseconds()
                                    .max(0) as f64
                                    / 1000.0;
                                self.inner
                                    .metrics
                                    .observe_github_ci_scheduling_seconds(waited);
                            }
                            dirty = true;
                        }
                    }
                    SandboxState::Succeeded => {
                        let job = run.jobs.get_mut(&slug).expect("job exists");
                        self.revoke_job_token(job).await;
                        job.sandbox_id = None;
                        job.status = CiJobStatus::Succeeded;
                        job.exit_code = sandbox.exit_code.or(Some(0));
                        job.summary = "Passed".to_string();
                        job.finished_at = Some(now);
                        status_updates.push(header.status_update(job));
                        self.inner.metrics.record_github_ci_job("succeeded");
                        dirty = true;
                    }
                    SandboxState::Stopping
                        if !matches!(
                            sandbox.cause,
                            Some(Cause::Evicted | Cause::NodeLost | Cause::Cancelled)
                        ) => {}
                    SandboxState::Failed | SandboxState::Stopping => {
                        let infra_interrupted =
                            matches!(sandbox.cause, Some(Cause::Evicted | Cause::NodeLost));
                        let job = run.jobs.get_mut(&slug).expect("job exists");
                        if infra_interrupted && job.infra_retries < MAX_SPOT_INFRA_RETRIES {
                            self.revoke_job_token(job).await;
                            let _ = self
                                .inner
                                .sandboxes
                                .delete(&sandbox_id, Reach::Everyone)
                                .await;
                            job.sandbox_id = None;
                            job.infra_retries += 1;
                            job.attempt = job.attempt.saturating_add(1);
                            job.status = CiJobStatus::Pending;
                            job.summary = "Retrying after runner interruption".to_string();
                            job.launched_at = None;
                            job.started_at = None;
                            job.finished_at = None;
                            status_updates.push(header.status_update(job));
                            self.inner.metrics.record_github_ci_job("retried");
                            dirty = true;
                        } else {
                            self.capture_redacted_log(
                                &header.tenant,
                                header.run_id,
                                job,
                                &sandbox_id,
                            )
                            .await;
                            self.revoke_job_token(job).await;
                            job.sandbox_id = None;
                            job.exit_code = sandbox.exit_code;
                            job.finished_at = Some(now);
                            let (status, summary, metric_outcome) = match sandbox.cause {
                                Some(Cause::Evicted | Cause::NodeLost) => (
                                    CiJobStatus::Error,
                                    "Runner interrupted".to_string(),
                                    "interrupted",
                                ),
                                Some(Cause::Deadline) => {
                                    (CiJobStatus::Error, "Job timed out".to_string(), "timeout")
                                }
                                Some(Cause::Oom) => (
                                    CiJobStatus::Error,
                                    "Runner out of memory".to_string(),
                                    "oom",
                                ),
                                Some(Cause::StartError) => (
                                    CiJobStatus::Error,
                                    "Runner failed to start".to_string(),
                                    "start_error",
                                ),
                                Some(Cause::Cancelled) => {
                                    (CiJobStatus::Cancelled, "Cancelled".to_string(), "cancelled")
                                }
                                _ => {
                                    let code = sandbox.exit_code.unwrap_or(1);
                                    (
                                        CiJobStatus::Failed,
                                        format!("Failed (exit code {code})"),
                                        "failed",
                                    )
                                }
                            };
                            job.status = status;
                            job.summary = summary;
                            status_updates.push(header.status_update(job));
                            self.inner.metrics.record_github_ci_job(metric_outcome);
                            dirty = true;
                        }
                    }
                },
                Err(SandboxError::NotFound) => {
                    let job = run.jobs.get_mut(&slug).expect("job exists");
                    self.revoke_job_token(job).await;
                    job.sandbox_id = None;
                    if job.infra_retries < MAX_SPOT_INFRA_RETRIES {
                        job.infra_retries += 1;
                        job.attempt = job.attempt.saturating_add(1);
                        job.status = CiJobStatus::Pending;
                        job.summary = "Retrying after runner disappeared".to_string();
                        job.launched_at = None;
                        job.started_at = None;
                        status_updates.push(header.status_update(job));
                        self.inner.metrics.record_github_ci_job("retried");
                    } else {
                        job.status = CiJobStatus::Error;
                        job.summary = "Runner interrupted".to_string();
                        job.finished_at = Some(now);
                        status_updates.push(header.status_update(job));
                        self.inner.metrics.record_github_ci_job("interrupted");
                    }
                    dirty = true;
                }
                Err(err) => {
                    warn!("Checking native CI sandbox {sandbox_id} failed: {err:?}");
                }
            }
        }

        let closed_downstream = run.close_blocked_downstream(now);
        for (slug, _) in closed_downstream {
            if let Some(job) = run.jobs.get(&slug) {
                status_updates.push(header.status_update(job));
                self.inner.metrics.record_github_ci_job("skipped");
            }
            dirty = true;
        }

        if dirty {
            run.updated_at = now;
            if !run.is_active() {
                run.finished_at.get_or_insert(now);
                self.inner
                    .metrics
                    .record_github_ci_run(run.event.as_metric_label(), "completed");
            }
            {
                let _guard = self.inner.state_lock.lock().await;
                self.write_json(path, run).await?;
            }
            for update in status_updates {
                if let Err(err) = self.inner.github.upsert_native_status(update).await {
                    warn!("Updating native CI status failed: {err:#}");
                }
            }
        }
        Ok(())
    }

    async fn dispatch_ready_jobs(
        &self,
        path: &ObjectPath,
        run: &mut CiRun,
        repo_policy: &GitHubRepoPolicy,
        native_policy: &NativeCiPolicy,
        tenant_running: &mut usize,
    ) -> Result<()> {
        let ready = run.ready_jobs();
        if ready.is_empty() {
            return Ok(());
        }
        let now = Utc::now();
        let header = RunHeader::from_run(run);
        let mut dirty = false;
        let mut status_updates = Vec::new();

        for slug in ready {
            if *tenant_running >= native_policy.max_concurrent_jobs {
                break;
            }
            let effective_graph_publish = if run.event.is_push_default_branch() {
                run.jobs[&slug].graph_publish.clone()
            } else {
                Vec::new()
            };
            if !effective_graph_publish.is_empty() {
                match self
                    .default_branch_head_matches(
                        &run.repository,
                        &run.default_branch,
                        &run.head_sha,
                    )
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        let job = run.jobs.get_mut(&slug).expect("job exists");
                        job.status = CiJobStatus::Cancelled;
                        job.summary = "Superseded by newer commit on default branch".to_string();
                        job.finished_at = Some(now);
                        status_updates.push(header.status_update(job));
                        self.inner.metrics.record_github_ci_job("cancelled");
                        dirty = true;
                        continue;
                    }
                    Err(err) => {
                        warn!(
                            "Could not verify default branch ref before graph_publish for {}: {err:#}",
                            run.repository
                        );
                        continue;
                    }
                }
            }

            let job_snapshot = run.jobs[&slug].clone();
            let jti = uuid::Uuid::new_v4().simple().to_string();
            let exp = (Utc::now().timestamp().max(0) as u64)
                .saturating_add(job_snapshot.timeout_secs)
                .saturating_add(TOKEN_TTL_GRACE_SECS);
            let default_branch_flag = run.event.is_push_default_branch();
            let token_role = if default_branch_flag {
                NativeCiTokenRole::Client
            } else {
                match repo_policy.pr_role {
                    GitHubPrRole::Client => NativeCiTokenRole::Client,
                    GitHubPrRole::Developer => NativeCiTokenRole::Developer,
                    GitHubPrRole::ReadOnly => NativeCiTokenRole::ReadOnly,
                }
            };
            let claims = NativeCiTokenClaims {
                jti: jti.clone(),
                tenant: run.tenant.clone(),
                role: token_role,
                default_branch: default_branch_flag,
                run_id: run.run_id,
                attempt: job_snapshot.attempt,
                job_slug: job_snapshot.slug.clone(),
                job_name: job_snapshot.name.clone(),
                exp,
            };
            let token = self.inner.tokens.sign(&claims)?;

            let fetch_ref = if default_branch_flag {
                format!("refs/heads/{}", run.default_branch)
            } else {
                format!("refs/pull/{}/head", run.pr_number.unwrap_or_default())
            };
            let repo_https = format!("https://github.com/{}", run.repository);
            let request = SandboxRequest {
                job: job_snapshot.slug.clone(),
                repo: repo_https.clone(),
                git_ref: fetch_ref.clone(),
                run_id: run.run_id.to_string(),
                ttl_secs: Some(job_snapshot.timeout_secs),
                command: Some(vec![CI_RUNNER_ENTRYPOINT.to_string()]),
                git_url: Some(format!("{repo_https}.git")),
                pool: Some(native_policy.pool.clone()),
                resources: job_snapshot.resources.clone(),
                env: job_snapshot.env.clone(),
                secrets: BTreeMap::new(),
            };

            let mut system_env = BTreeMap::new();
            system_env.insert("FERRIS_COMMIT_SHA".to_string(), run.head_sha.clone());
            system_env.insert("FERRIS_FETCH_REF".to_string(), fetch_ref);
            system_env.insert(
                "FERRIS_FETCH_DEPTH".to_string(),
                if effective_graph_publish.is_empty() {
                    "1".to_string()
                } else {
                    "0".to_string()
                },
            );
            system_env.insert("FERRIS_TENANT".to_string(), run.tenant.clone());
            system_env.insert("FERRIS_RUN_ID".to_string(), run.run_id.to_string());
            system_env.insert(
                "FERRIS_RUN_ATTEMPT".to_string(),
                job_snapshot.attempt.to_string(),
            );
            system_env.insert("FERRIS_JOB_SLUG".to_string(), job_snapshot.slug.clone());
            system_env.insert(
                "FERRIS_DEFAULT_BRANCH".to_string(),
                run.default_branch.clone(),
            );
            system_env.insert(
                "FERRIS_IS_DEFAULT_BRANCH".to_string(),
                default_branch_flag.to_string(),
            );
            system_env.insert(
                "FERRIS_ALLOW_WARM".to_string(),
                (default_branch_flag && native_policy.allow_warm_main).to_string(),
            );
            system_env.insert(
                "FERRIS_BES_ENABLED".to_string(),
                (!job_snapshot.steps.is_empty() || effective_graph_publish.is_empty()).to_string(),
            );
            if let Some(workdir) = &job_snapshot.workdir {
                system_env.insert("FERRIS_WORKDIR".to_string(), workdir.clone());
            }
            if let Some(workspace) = &job_snapshot.workspace {
                system_env.insert("GRAPH_WORKSPACE".to_string(), workspace.clone());
            }
            if let Some(bazel_version) = &job_snapshot.bazel_version {
                system_env.insert("USE_BAZEL_VERSION".to_string(), bazel_version.clone());
            }
            if let Some(pr_number) = run.pr_number {
                system_env.insert("PR_NUMBER".to_string(), pr_number.to_string());
            }

            let mut system_secrets = BTreeMap::new();
            system_secrets.insert("FERRIS_CI_TOKEN".to_string(), token.clone());

            let steps_payload = MountedStepsPayload {
                steps: job_snapshot.steps.clone(),
                graph_publish: effective_graph_publish,
            };
            let mut mounted_files = BTreeMap::new();
            mounted_files.insert(
                "steps.json".to_string(),
                serde_json::to_string(&steps_payload)?,
            );

            let options = InternalCreateOptions {
                image: Some(job_snapshot.image.clone()),
                system_env,
                system_secrets,
                mounted_files,
                mount_dir: None,
            };
            let owner = format!("github-ci:{}", run.tenant);
            match self
                .inner
                .sandboxes
                .create_internal(&request, &owner, true, None, &options)
                .await
            {
                Ok(sandbox) => {
                    self.inner
                        .ephemeral_tokens
                        .lock()
                        .insert(jti.clone(), token);
                    let job = run.jobs.get_mut(&slug).expect("job exists");
                    job.sandbox_id = Some(sandbox.id);
                    job.token_jti = Some(jti);
                    job.token_exp = Some(exp);
                    job.status = CiJobStatus::Running;
                    job.summary = "Running".to_string();
                    job.launched_at = Some(now);
                    *tenant_running += 1;
                    dirty = true;
                }
                Err(SandboxError::Full(_)) => {
                    break;
                }
                Err(err) => {
                    warn!(
                        "Failed to create native CI pod for {}/{}: {err:?}",
                        run.tenant, slug
                    );
                    let _ = self.inner.tokens.revoke(&jti, exp).await;
                    let job = run.jobs.get_mut(&slug).expect("job exists");
                    job.status = CiJobStatus::Error;
                    job.summary = "Failed to schedule runner pod".to_string();
                    job.finished_at = Some(now);
                    status_updates.push(header.status_update(job));
                    self.inner.metrics.record_github_ci_job("launch_error");
                    dirty = true;
                }
            }
        }

        let closed_downstream = run.close_blocked_downstream(now);
        for (slug, _) in closed_downstream {
            if let Some(job) = run.jobs.get(&slug) {
                status_updates.push(header.status_update(job));
                self.inner.metrics.record_github_ci_job("skipped");
            }
            dirty = true;
        }

        if dirty {
            run.updated_at = now;
            if !run.is_active() {
                run.finished_at.get_or_insert(now);
                self.inner
                    .metrics
                    .record_github_ci_run(run.event.as_metric_label(), "completed");
            }
            {
                let _guard = self.inner.state_lock.lock().await;
                self.write_json(path, run).await?;
            }
            for update in status_updates {
                if let Err(err) = self.inner.github.upsert_native_status(update).await {
                    warn!("Updating native CI status failed: {err:#}");
                }
            }
        }
        Ok(())
    }

    async fn default_branch_head_matches(
        &self,
        repository: &str,
        default_branch: &str,
        expected_sha: &str,
    ) -> Result<bool> {
        let response = self
            .inner
            .github
            .github_repo_request(
                repository,
                reqwest::Method::GET,
                &format!("/git/ref/heads/{default_branch}"),
                None,
            )
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(anyhow!(
                "GET /git/ref/heads/{default_branch} returned HTTP {}",
                response.status
            ));
        }
        let current_sha = response.body["object"]["sha"]
            .as_str()
            .ok_or_else(|| anyhow!("git/ref response missing object.sha"))?;
        Ok(current_sha.eq_ignore_ascii_case(expected_sha))
    }

    async fn capture_redacted_log(
        &self,
        tenant: &str,
        run_id: u64,
        job: &mut CiJobRecord,
        sandbox_id: &str,
    ) {
        let raw = match self
            .inner
            .sandboxes
            .log_tail(
                sandbox_id,
                MAX_CI_LOG_BYTES + LOG_REDACTION_HEADROOM_BYTES,
                Reach::Everyone,
            )
            .await
        {
            Ok(bytes) if !bytes.is_empty() => bytes,
            Ok(_) => return,
            Err(err) => {
                warn!("Could not fetch pod log tail for {sandbox_id}: {err:?}");
                return;
            }
        };
        let ephemeral = job
            .token_jti
            .as_deref()
            .and_then(|jti| self.inner.ephemeral_tokens.lock().get(jti).cloned());
        let redacted = redact_ci_log(&raw, ephemeral.as_deref());
        let path = self.log_path(tenant, run_id, job.attempt, &job.context_hash);
        match self.store().put(&path, PutPayload::from(redacted)).await {
            Ok(_) => job.has_log = true,
            Err(err) => warn!("Could not persist redacted CI log to {path}: {err}"),
        }
    }

    async fn revoke_job_token(&self, job: &mut CiJobRecord) {
        if let (Some(jti), Some(exp)) = (job.token_jti.take(), job.token_exp.take()) {
            self.inner.ephemeral_tokens.lock().remove(&jti);
            if let Err(err) = self.inner.tokens.revoke(&jti, exp).await {
                warn!("Could not revoke native CI token {jti}: {err:#}");
            }
        }
    }
}

struct RunHeader {
    tenant: String,
    repository: String,
    run_id: u64,
    head_sha: String,
    pr_number: Option<u64>,
}

impl RunHeader {
    fn from_run(run: &CiRun) -> Self {
        Self {
            tenant: run.tenant.clone(),
            repository: run.repository.clone(),
            run_id: run.run_id,
            head_sha: run.head_sha.clone(),
            pr_number: run.pr_number,
        }
    }

    fn status_update(&self, job: &CiJobRecord) -> NativeStatusUpdate {
        NativeStatusUpdate {
            tenant: self.tenant.clone(),
            repository: self.repository.clone(),
            run_id: self.run_id,
            attempt: job.attempt,
            job_name: job.name.clone(),
            target_sha: self.head_sha.clone(),
            pr_number: self.pr_number,
            state: job.status.to_commit_state(),
            description: job.summary.clone(),
            target_url: None,
        }
    }
}

fn is_valid_sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|b| b.is_ascii_hexdigit())
}
