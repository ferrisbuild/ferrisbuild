//! Persistent run/job state, DAG dependency helpers, and redacted pod log tails.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use rbe_bes::{native_ci_context, CommitState};
use rbe_core::native_ci_token::NATIVE_CI_TOKEN_PREFIX;
use rbe_runner::{SecretMasker, MASK};
use rbe_sandbox::sandbox::SandboxResources;

use crate::config::{GraphPublishSpec, JobSpec, StepSpec};

/// Maximum tail size persisted to `ci-logs/<tenant>/<run_id>/<attempt>/<context_hash>.log`.
pub const MAX_CI_LOG_BYTES: usize = 128 * 1024;

/// Trigger event that originated a native GitHub CI run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CiEventKind {
    PushDefaultBranch,
    PullRequest,
}

impl CiEventKind {
    pub fn as_metric_label(self) -> &'static str {
        match self {
            Self::PushDefaultBranch => "push",
            Self::PullRequest => "pull_request",
        }
    }

    pub fn is_push_default_branch(self) -> bool {
        matches!(self, Self::PushDefaultBranch)
    }
}

/// Lifecycle state of one job inside a [`CiRun`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CiJobStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    Error,
    Cancelled,
    Skipped,
}

impl CiJobStatus {
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Pending | Self::Running)
    }

    pub fn to_commit_state(self) -> CommitState {
        match self {
            Self::Pending | Self::Running => CommitState::Pending,
            Self::Succeeded => CommitState::Success,
            Self::Failed => CommitState::Failure,
            Self::Error | Self::Cancelled | Self::Skipped => CommitState::Error,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
            Self::Skipped => "skipped",
        }
    }
}

/// Persistent state for one job in a native CI run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CiJobRecord {
    pub slug: String,
    pub name: String,
    pub context_hash: String,
    pub image: String,
    #[serde(default)]
    pub workdir: Option<String>,
    #[serde(default)]
    pub workspace: Option<String>,
    #[serde(default)]
    pub bazel_version: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub steps: Vec<StepSpec>,
    #[serde(default)]
    pub graph_publish: Vec<GraphPublishSpec>,
    #[serde(default)]
    pub resources: Option<SandboxResources>,
    pub timeout_secs: u64,
    #[serde(default)]
    pub needs: Vec<String>,
    pub attempt: u32,
    pub status: CiJobStatus,
    pub summary: String,
    #[serde(default)]
    pub sandbox_id: Option<String>,
    #[serde(default)]
    pub token_jti: Option<String>,
    #[serde(default)]
    pub token_exp: Option<u64>,
    #[serde(default)]
    pub infra_retries: u32,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub launched_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub has_log: bool,
    #[serde(default)]
    pub exit_code: Option<i32>,
}

impl CiJobRecord {
    pub fn from_spec(spec: JobSpec, attempt: u32, now: DateTime<Utc>) -> Self {
        let context = native_ci_context(&spec.name);
        Self {
            slug: spec.slug,
            name: spec.name,
            context_hash: context_hash(&context),
            image: spec.image,
            workdir: spec.workdir,
            workspace: spec.workspace,
            bazel_version: spec.bazel_version,
            env: spec.env,
            steps: spec.steps,
            graph_publish: spec.graph_publish,
            resources: spec.resources,
            timeout_secs: spec.timeout_secs,
            needs: spec.needs,
            attempt,
            status: CiJobStatus::Pending,
            summary: "Queued".to_string(),
            sandbox_id: None,
            token_jti: None,
            token_exp: None,
            infra_retries: 0,
            created_at: now,
            launched_at: None,
            started_at: None,
            finished_at: None,
            has_log: false,
            exit_code: None,
        }
    }
}

/// Persistent state of a native GitHub CI run (`ci-runs/<tenant>/<run_id>.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CiRun {
    pub run_id: u64,
    pub attempt: u32,
    pub tenant: String,
    pub repository: String,
    pub event: CiEventKind,
    pub head_sha: String,
    pub default_branch: String,
    #[serde(default)]
    pub pr_number: Option<u64>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub cancelled_reason: Option<String>,
    pub jobs: BTreeMap<String, CiJobRecord>,
}

impl CiRun {
    pub fn is_active(&self) -> bool {
        self.jobs.values().any(|job| !job.status.is_terminal())
    }

    /// Returns job slugs currently `Pending` whose `needs` have all `Succeeded`.
    pub fn ready_jobs(&self) -> Vec<String> {
        if self.cancelled_reason.is_some() {
            return Vec::new();
        }
        self.jobs
            .iter()
            .filter(|(_, job)| job.status == CiJobStatus::Pending)
            .filter(|(_, job)| {
                job.needs.iter().all(|dep| {
                    self.jobs
                        .get(dep)
                        .is_some_and(|parent| parent.status == CiJobStatus::Succeeded)
                })
            })
            .map(|(slug, _)| slug.clone())
            .collect()
    }

    /// Closes any `Pending` downstream jobs blocked by a failed, errored,
    /// cancelled, or skipped dependency, returning `(slug, summary)` for every
    /// newly closed job.
    pub fn close_blocked_downstream(&mut self, now: DateTime<Utc>) -> Vec<(String, String)> {
        let mut closed = Vec::new();
        loop {
            let mut newly_blocked: Vec<(String, String)> = Vec::new();
            for (slug, job) in &self.jobs {
                if job.status != CiJobStatus::Pending {
                    continue;
                }
                if let Some(failed_dep) = job.needs.iter().find(|dep| {
                    self.jobs.get(*dep).is_some_and(|parent| {
                        matches!(
                            parent.status,
                            CiJobStatus::Failed
                                | CiJobStatus::Error
                                | CiJobStatus::Cancelled
                                | CiJobStatus::Skipped
                        )
                    })
                }) {
                    let parent_status = self.jobs[failed_dep].status;
                    let summary = if parent_status == CiJobStatus::Cancelled {
                        "Cancelled".to_string()
                    } else {
                        format!("Skipped: dependency {failed_dep} failed")
                    };
                    newly_blocked.push((slug.clone(), summary));
                }
            }
            if newly_blocked.is_empty() {
                break;
            }
            for (slug, summary) in newly_blocked {
                if let Some(job) = self.jobs.get_mut(&slug) {
                    job.status = CiJobStatus::Skipped;
                    job.summary = summary.clone();
                    job.finished_at = Some(now);
                }
                closed.push((slug, summary));
            }
        }
        if !closed.is_empty() {
            self.updated_at = now;
        }
        closed
    }

    /// Computes the set of job slugs to rerun for `/ferris rerun [all | <slug>]`:
    ///
    /// - `None`: every job not in [`CiJobStatus::Succeeded`] plus its
    ///   transitive downstream dependents in `needs`.
    /// - `Some("all")`: every job in the run (including already-green jobs).
    /// - `Some(target)`: `target` plus its transitive downstream dependents in
    ///   `needs` (returns `None` when `target` is not in the run).
    pub fn select_rerun_jobs(&self, target: Option<&str>) -> Option<BTreeSet<String>> {
        let mut selected = BTreeSet::new();
        let mut queue = VecDeque::new();
        match target {
            None => {
                for (slug, job) in &self.jobs {
                    if job.status != CiJobStatus::Succeeded && selected.insert(slug.clone()) {
                        queue.push_back(slug.clone());
                    }
                }
            }
            Some("all") => {
                for slug in self.jobs.keys() {
                    if selected.insert(slug.clone()) {
                        queue.push_back(slug.clone());
                    }
                }
            }
            Some(slug) => {
                if !self.jobs.contains_key(slug) {
                    return None;
                }
                selected.insert(slug.to_string());
                queue.push_back(slug.to_string());
            }
        }
        while let Some(current) = queue.pop_front() {
            for (slug, job) in &self.jobs {
                if job.needs.iter().any(|dep| dep == &current) && selected.insert(slug.clone()) {
                    queue.push_back(slug.clone());
                }
            }
        }
        Some(selected)
    }
}

/// Public read-only view of one native CI job served by `GET /api/ci-jobs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CiJobView {
    pub tenant: String,
    pub repository: String,
    pub run_id: u64,
    pub attempt: u32,
    pub job_slug: String,
    pub job_name: String,
    pub context: String,
    pub context_hash: String,
    pub head_sha: String,
    pub pr_number: Option<u64>,
    pub status: CiJobStatus,
    pub summary: String,
    pub exit_code: Option<i32>,
    pub has_log: bool,
    pub log_url: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

impl CiJobView {
    pub fn from_run(run: &CiRun, job: &CiJobRecord) -> Self {
        let log_url = job.has_log.then(|| {
            format!(
                "/api/ci-jobs/{}/{}/{}/log?tenant={}",
                run.run_id, job.attempt, job.context_hash, run.tenant
            )
        });
        Self {
            tenant: run.tenant.clone(),
            repository: run.repository.clone(),
            run_id: run.run_id,
            attempt: job.attempt,
            job_slug: job.slug.clone(),
            job_name: job.name.clone(),
            context: native_ci_context(&job.name),
            context_hash: job.context_hash.clone(),
            head_sha: run.head_sha.clone(),
            pr_number: run.pr_number,
            status: job.status,
            summary: job.summary.clone(),
            exit_code: job.exit_code,
            has_log: job.has_log,
            log_url,
            created_at: job.created_at,
            started_at: job.started_at,
            finished_at: job.finished_at,
        }
    }
}

pub fn context_hash(context: &str) -> String {
    format!("{:x}", Sha256::digest(context.as_bytes()))
}

/// Masks both the concrete `ephemeral_token` (with URL/base64 variants via
/// [`SecretMasker`]) and any generic `ferris_ci_v1.<token>` pattern over the
/// full captured buffer, then trims to at most [`MAX_CI_LOG_BYTES`] from the
/// tail aligned to a valid UTF-8 character boundary.
pub fn redact_ci_log(raw: &[u8], ephemeral_token: Option<&str>) -> Vec<u8> {
    let masked = if let Some(token) = ephemeral_token.filter(|t| !t.is_empty()) {
        let mut masker = SecretMasker::with_variants([token]);
        let mut out = masker.push(raw);
        out.extend_from_slice(&masker.finish());
        out
    } else {
        raw.to_vec()
    };
    let scrubbed = scrub_native_ci_tokens(&masked);
    trim_tail_utf8_boundary(scrubbed, MAX_CI_LOG_BYTES)
}

fn trim_tail_utf8_boundary(bytes: Vec<u8>, max_bytes: usize) -> Vec<u8> {
    if bytes.len() <= max_bytes {
        return bytes;
    }
    let mut start = bytes.len() - max_bytes;
    let limit = (start + 3).min(bytes.len());
    while start < limit && (bytes[start] & 0b1100_0000) == 0b1000_0000 {
        start += 1;
    }
    bytes[start..].to_vec()
}

fn scrub_native_ci_tokens(input: &[u8]) -> Vec<u8> {
    let prefix = NATIVE_CI_TOKEN_PREFIX.as_bytes();
    let mut out = Vec::with_capacity(input.len());
    let mut index = 0;
    while index < input.len() {
        if input[index..].starts_with(prefix) {
            out.extend_from_slice(MASK);
            index += prefix.len();
            while index < input.len() && is_token_byte(input[index]) {
                index += 1;
            }
        } else {
            out.push(input[index]);
            index += 1;
        }
    }
    out
}

fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_')
}
