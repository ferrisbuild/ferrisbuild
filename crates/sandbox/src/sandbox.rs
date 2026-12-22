//! Agent sandboxes, enabled by `FERRIS_SANDBOX_POD_TEMPLATE`.
//!
//! An agent harness asks for a sandbox (`POST /api/sandboxes`): a pod from
//! the template on a CI node, which takes the warm image of the CI job it
//! names (`ferris-runner job-warm`, as a job pod does) and so starts with a
//! restored Bazel server. The harness polls `GET /api/sandboxes/{id}` until
//! the pod is `ready` (its readiness probe passes), talks to the endpoint it
//! answers and deletes it when the turn ends (`DELETE`).
//!
//! A request with a `command` asks for a run instead: the template's
//! entrypoint warms as for an agent and then execs the command (the pod's
//! `args`), the pod ends with it, and the sandbox reports `succeeded` or
//! `failed` with the exit code; `GET /api/sandboxes/{id}/log` answers its
//! output while the pod exists. CI jobs are runs. A run's pod drops what only
//! the agent needs ([`AGENT_ONLY`]): it runs code nobody reviewed and must not
//! carry the agent's password or model keys. A run that fetches its ref from
//! its own `git_url` also drops the GitLab credentials ([`GIT_CREDENTIALS`]),
//! which only a fetch from `CI_PROJECT_URL` uses.
//!
//! A sandbox never outlives its TTL: the pod carries it as
//! `activeDeadlineSeconds`, so the kubelet stops it even if the harness and
//! this server are gone, and the leader deletes the pods that stopped
//! ([`reap`]), a run's only `FERRIS_SANDBOX_RUN_RETENTION_SECS` after it ended
//! so its caller still reads the exit code and the log. At most
//! `FERRIS_SANDBOX_MAX` run at once.
//!
//! The template is a `v1` Pod as JSON, read again on every request; the
//! server adds a generated name, the labels, the annotations, the deadline
//! and, in its first container, `JOB_NAME` and `REPO_URL` (also as
//! `CI_JOB_NAME` and `CI_PROJECT_URL` for one more release), `FERRIS_SANDBOX_REF` and `FERRIS_SANDBOX_RUN`, plus `FERRIS_SANDBOX_GIT_URL`
//! when the request names where to fetch the ref from (`git_url`): `repo`
//! still names the repository as CI does, the identity of its warm profiles.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use chrono::{DateTime, SecondsFormat, Utc};
use futures::{Stream, StreamExt};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};

use rbe_core::role::Role;
use rbe_kube::Kube;
use rbe_metrics::Metrics;

const COMPONENT_LABEL: &str = "app.kubernetes.io/component";
const COMPONENT: &str = "agent-sandbox";
const RUN_LABEL: &str = "ferrisrbe.dev/run";
/// Kubernetes pod label naming the sandbox run pool.
pub const POOL_LABEL: &str = "ferrisrbe.dev/pool";
const SANDBOX_LABEL: &str = "ferrisrbe.dev/sandbox";
/// Default pool name used when a run omits `pool`.
pub const DEFAULT_POOL: &str = "default";
const MAX_USER_ENV_ENTRIES: usize = 64;
const MAX_USER_SECRET_ENTRIES: usize = 64;
const MAX_USER_ENV_VALUE_BYTES: usize = 32 * 1024;
const MAX_USER_ENV_TOTAL_BYTES: usize = 256 * 1024;
const MAX_MOUNTED_FILE_ENTRIES: usize = 16;
const MAX_MOUNTED_FILE_BYTES: usize = MAX_USER_ENV_VALUE_BYTES;
const MAX_MOUNTED_FILES_TOTAL_BYTES: usize = 64 * 1024;
const MOUNTED_FILES_VOLUME_NAME: &str = "ferris-ci-files";
const MOUNTED_FILES_KEY_PREFIX: &str = "file--";
const MOUNTED_FILES_MODE: u32 = 0o444;
/// Default mount path for server-internal read-only files (such as `steps.json`).
pub const DEFAULT_MOUNTED_FILES_DIR: &str = "/run/ferris-ci";
const RESERVED_ENV_EXACT: &[&str] = &[
    "JOB_NAME",
    "REPO_URL",
    "CI_JOB_NAME",
    "CI_PROJECT_URL",
    "PATH",
    "HOME",
    "USER",
    "SHELL",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
    "GIT_SSH_COMMAND",
    "GIT_EXEC_PATH",
    "GIT_ASKPASS",
    "BASH_ENV",
    "ENV",
    "PROMPT_COMMAND",
];
const RESERVED_ENV_PREFIXES: &[&str] = &[
    "FERRIS_",
    "RBE_",
    "LD_",
    "POD_",
    "KUBERNETES_",
    "SSL_CERT_",
    "GIT_CONFIG_",
];
const JOB_ANNOTATION: &str = "ferrisrbe.dev/job";
const REF_ANNOTATION: &str = "ferrisrbe.dev/ref";
const OWNER_ANNOTATION: &str = "ferrisrbe.dev/owner";
const EXPIRES_ANNOTATION: &str = "ferrisrbe.dev/expires-at";
const MODE_ANNOTATION: &str = "ferrisrbe.dev/mode";
/// When `DELETE` was called on the sandbox.
const CANCELLED_ANNOTATION: &str = "ferrisrbe.dev/cancelled";
const RUN_MODE: &str = "run";
/// The most of a run's output `GET /api/sandboxes/{id}/log` answers.
const LOG_LIMIT_BYTES: u64 = 10 << 20;
const LOG_TAIL_MIN_LINES: usize = 64;
const LOG_TAIL_MAX_LINES: usize = 8_192;
const LOG_TAIL_MAX_STREAM_BYTES: usize = 16 << 20;
const MIN_TTL: Duration = Duration::from_secs(60);

/// Sandbox settings, from the environment.
#[derive(Debug, Clone)]
pub struct SandboxConfig {
    pub namespace: String,
    pub template: PathBuf,
    /// Sandboxes running at once; a request past it is `429`.
    pub max: usize,
    pub default_ttl: Duration,
    pub max_ttl: Duration,
    /// The port the sandbox serves on, answered as its endpoint.
    pub port: u16,
    /// How long a finished run stays for its caller to read.
    pub run_retention: Duration,
    /// Without HTTP auth every caller may manage sandboxes, as every other
    /// `/api/` endpoint is open then.
    pub open: bool,
    /// Named run pools (`FERRIS_SANDBOX_POOLS` and/or legacy
    /// `FERRIS_SANDBOX_RUN_*`); empty keeps runs on the template's nodes.
    pub pools: BTreeMap<String, SandboxPool>,
    /// Per-owner, per-mode and per-pool ceilings under `max`
    /// (`FERRIS_SANDBOX_QUOTAS`).
    pub quotas: SandboxQuotas,
}

/// Which quota ceiling rejected a sandbox creation request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum QuotaScope {
    Global,
    Owner,
    Mode,
    Pool,
}

/// Details of a quota rejection, serialized into a structured `429` response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotaExceeded {
    pub scope: QuotaScope,
    pub limit: usize,
    pub message: String,
}

/// Running-sandbox ceilings under the global `FERRIS_SANDBOX_MAX` cap, parsed
/// from `FERRIS_SANDBOX_QUOTAS` (`owner:<principal>=N`, `owner:*=N`,
/// `mode:agent|run=N`, `pool:<name>=N`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SandboxQuotas {
    pub default_owner: Option<usize>,
    pub per_owner: BTreeMap<String, usize>,
    pub agent: Option<usize>,
    pub run: Option<usize>,
    pub per_pool: BTreeMap<String, usize>,
}

impl SandboxQuotas {
    /// Parses `FERRIS_SANDBOX_QUOTAS`; fails closed on unknown keys or invalid
    /// counts.
    pub fn parse(spec: &str) -> anyhow::Result<Self> {
        let mut quotas = Self::default();
        for entry in spec.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            let Some((raw_key, raw_limit)) = entry.split_once('=') else {
                anyhow::bail!("FERRIS_SANDBOX_QUOTAS: invalid entry {entry:?}");
            };
            let key = raw_key.trim();
            let limit = raw_limit.trim().parse::<usize>().with_context(|| {
                format!("FERRIS_SANDBOX_QUOTAS: invalid limit in entry {entry:?}")
            })?;
            if key == "owner:*" {
                quotas.default_owner = Some(limit);
            } else if let Some(owner) = key.strip_prefix("owner:") {
                if owner.is_empty() {
                    anyhow::bail!("FERRIS_SANDBOX_QUOTAS: empty owner in entry {entry:?}");
                }
                quotas.per_owner.insert(owner.to_string(), limit);
            } else if key == "mode:agent" {
                quotas.agent = Some(limit);
            } else if key == "mode:run" {
                quotas.run = Some(limit);
            } else if let Some(pool) = key.strip_prefix("pool:") {
                if !is_k8s_label_value(pool) {
                    anyhow::bail!("FERRIS_SANDBOX_QUOTAS: invalid pool name in entry {entry:?}");
                }
                quotas.per_pool.insert(pool.to_string(), limit);
            } else {
                anyhow::bail!("FERRIS_SANDBOX_QUOTAS: unknown quota key in entry {entry:?}");
            }
        }
        Ok(quotas)
    }

    /// Evaluates every applicable quota and the global `global_max` cap
    /// against currently running `sandboxes`.
    pub fn check(
        &self,
        global_max: usize,
        sandboxes: &[Sandbox],
        owner: &str,
        is_run: bool,
        pool: Option<&str>,
    ) -> Option<QuotaExceeded> {
        let running: Vec<&Sandbox> = sandboxes.iter().filter(|s| s.running()).collect();
        if let Some(limit) = self.per_owner.get(owner).copied().or(self.default_owner) {
            let count = running.iter().filter(|s| s.owner == owner).count();
            if count >= limit {
                return Some(QuotaExceeded {
                    scope: QuotaScope::Owner,
                    limit,
                    message: format!(
                        "owner quota reached: {count}/{limit} sandboxes running for {owner}"
                    ),
                });
            }
        }
        let mode_limit = if is_run { self.run } else { self.agent };
        if let Some(limit) = mode_limit {
            let count = running.iter().filter(|s| s.run == is_run).count();
            if count >= limit {
                let mode = if is_run { "run" } else { "agent" };
                return Some(QuotaExceeded {
                    scope: QuotaScope::Mode,
                    limit,
                    message: format!(
                        "mode quota reached: {count}/{limit} {mode} sandboxes running"
                    ),
                });
            }
        }
        if let Some(pool_name) = pool {
            if let Some(&limit) = self.per_pool.get(pool_name) {
                let count = running
                    .iter()
                    .filter(|s| s.pool.as_deref() == Some(pool_name))
                    .count();
                if count >= limit {
                    return Some(QuotaExceeded {
                        scope: QuotaScope::Pool,
                        limit,
                        message: format!(
                            "pool quota reached: {count}/{limit} sandboxes running in pool {pool_name}"
                        ),
                    });
                }
            }
        }
        if running.len() >= global_max {
            return Some(QuotaExceeded {
                scope: QuotaScope::Global,
                limit: global_max,
                message: format!("{global_max} sandboxes are running already"),
            });
        }
        None
    }

    /// Evaluates quotas while respecting isolated pools (`SandboxPool::isolated_quota`).
    ///
    /// Isolated pools are bounded strictly by their own `isolated_quota` and
    /// neither consume nor are blocked by `global_max` or non-isolated quotas.
    pub fn check_with_pools(
        &self,
        global_max: usize,
        pools: &BTreeMap<String, SandboxPool>,
        sandboxes: &[Sandbox],
        owner: &str,
        is_run: bool,
        pool: Option<&str>,
    ) -> Option<QuotaExceeded> {
        if let Some(pool_name) = pool {
            if let Some(limit) = pools.get(pool_name).and_then(|cfg| cfg.isolated_quota) {
                let count = sandboxes
                    .iter()
                    .filter(|s| s.running() && s.pool.as_deref() == Some(pool_name))
                    .count();
                if count >= limit {
                    return Some(QuotaExceeded {
                        scope: QuotaScope::Pool,
                        limit,
                        message: format!(
                            "isolated pool quota reached: {count}/{limit} sandboxes running in pool {pool_name}"
                        ),
                    });
                }
                return None;
            }
        }
        let shared: Vec<Sandbox> = sandboxes
            .iter()
            .filter(|s| {
                s.pool
                    .as_deref()
                    .and_then(|name| pools.get(name))
                    .is_none_or(|cfg| cfg.isolated_quota.is_none())
            })
            .cloned()
            .collect();
        self.check(global_max, &shared, owner, is_run, pool)
    }
}

/// Placement, resource bounds, and access control for a named run pool.
///
/// Runs without an explicit `pool` use [`DEFAULT_POOL`] (`"default"`), which is
/// also seeded from the legacy `FERRIS_SANDBOX_RUN_*` variables plus
/// `FERRIS_SANDBOX_RUN_CPU`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxPool {
    /// Node selector replacing the template's when non-empty.
    #[serde(default)]
    pub node_selector: BTreeMap<String, String>,
    /// Taint keys tolerated with `NoSchedule`.
    #[serde(default)]
    pub tolerations: Vec<String>,
    /// Labels overlaid on the template's labels.
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    /// Default CPU request for the first container (e.g. `"4"` or `"500m"`).
    #[serde(default)]
    pub cpu_request: Option<String>,
    /// Maximum CPU limit/cap for the first container.
    #[serde(default)]
    pub cpu_limit: Option<String>,
    /// Default memory request for the first container (e.g. `"9Gi"`).
    #[serde(default)]
    pub memory_request: Option<String>,
    /// Maximum memory limit/cap for the first container.
    #[serde(default)]
    pub memory_limit: Option<String>,
    /// Principals allowed to schedule onto this pool (`Principal.name` or
    /// `"*"`). Empty or containing `"*"` allows any sandbox caller; operators
    /// are always allowed.
    #[serde(default)]
    pub allowed_owners: Vec<String>,
    /// Optional target Kubernetes namespace for pods placed in this pool;
    /// defaults to [`SandboxConfig::namespace`] when unset.
    #[serde(default)]
    pub namespace: Option<String>,
    /// Optional pod template JSON path overriding [`SandboxConfig::template`]
    /// for runs in this pool.
    #[serde(default)]
    pub template: Option<PathBuf>,
    /// Immutable OCI image references allowed as container-0 overrides for
    /// server-internal runs in this pool.
    #[serde(default)]
    pub allowed_images: Vec<String>,
    /// Optional independent concurrency ceiling for this pool, decoupled from
    /// `FERRIS_SANDBOX_MAX` so isolated OSS pools never starve internal pools.
    #[serde(default)]
    pub isolated_quota: Option<usize>,
}

impl SandboxPool {
    /// Builds the `"default"` pool from legacy `FERRIS_SANDBOX_RUN_*` plus
    /// `FERRIS_SANDBOX_RUN_CPU`; returns `None` when none are set.
    fn from_legacy_env(var: &impl Fn(&str) -> Option<String>) -> Option<Self> {
        let pairs = |raw: Option<String>| -> BTreeMap<String, String> {
            raw.unwrap_or_default()
                .split(',')
                .filter_map(|pair| pair.trim().split_once('='))
                .map(|(key, value)| (key.trim().to_string(), value.trim().to_string()))
                .filter(|(key, _)| !key.is_empty())
                .collect()
        };
        let node_selector = pairs(var("FERRIS_SANDBOX_RUN_NODE_SELECTOR"));
        let tolerations: Vec<String> = var("FERRIS_SANDBOX_RUN_TOLERATIONS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(String::from)
            .collect();
        let labels = pairs(var("FERRIS_SANDBOX_RUN_LABELS"));
        let cpu_request = var("FERRIS_SANDBOX_RUN_CPU");
        let memory_request = var("FERRIS_SANDBOX_RUN_MEMORY");
        if node_selector.is_empty()
            && tolerations.is_empty()
            && labels.is_empty()
            && cpu_request.is_none()
            && memory_request.is_none()
        {
            return None;
        }
        Some(Self {
            node_selector,
            tolerations,
            labels,
            cpu_request,
            cpu_limit: None,
            memory_request,
            memory_limit: None,
            allowed_owners: Vec::new(),
            namespace: None,
            template: None,
            allowed_images: Vec::new(),
            isolated_quota: None,
        })
    }

    /// Validates the pool name and configured resource quantities/bounds.
    pub fn validate(&self, name: &str) -> anyhow::Result<()> {
        if !is_k8s_label_value(name) {
            anyhow::bail!("sandbox pool name {name:?} must be a valid Kubernetes label value");
        }
        let cpu_req = self
            .cpu_request
            .as_deref()
            .map(|v| {
                parse_cpu_millis(v).ok_or_else(|| {
                    anyhow::anyhow!("sandbox pool {name:?}: invalid cpu_request {v:?}")
                })
            })
            .transpose()?;
        let cpu_lim = self
            .cpu_limit
            .as_deref()
            .map(|v| {
                parse_cpu_millis(v).ok_or_else(|| {
                    anyhow::anyhow!("sandbox pool {name:?}: invalid cpu_limit {v:?}")
                })
            })
            .transpose()?;
        if let (Some(req), Some(lim)) = (cpu_req, cpu_lim) {
            if req > lim {
                anyhow::bail!("sandbox pool {name:?}: cpu_request exceeds cpu_limit");
            }
        }
        let mem_req = self
            .memory_request
            .as_deref()
            .map(|v| {
                parse_memory_bytes(v).ok_or_else(|| {
                    anyhow::anyhow!("sandbox pool {name:?}: invalid memory_request {v:?}")
                })
            })
            .transpose()?;
        let mem_lim = self
            .memory_limit
            .as_deref()
            .map(|v| {
                parse_memory_bytes(v).ok_or_else(|| {
                    anyhow::anyhow!("sandbox pool {name:?}: invalid memory_limit {v:?}")
                })
            })
            .transpose()?;
        if let (Some(req), Some(lim)) = (mem_req, mem_lim) {
            if req > lim {
                anyhow::bail!("sandbox pool {name:?}: memory_request exceeds memory_limit");
            }
        }
        if let Some(ns) = self.namespace.as_deref() {
            if !is_k8s_dns_label(ns) {
                anyhow::bail!(
                    "sandbox pool {name:?}: namespace {ns:?} must be a valid DNS-1123 label"
                );
            }
        }
        if let Some(path) = self.template.as_deref() {
            if path.as_os_str().is_empty() {
                anyhow::bail!("sandbox pool {name:?}: template path must not be empty");
            }
        }
        for image in &self.allowed_images {
            if image.is_empty() || image.chars().any(|c| c.is_whitespace() || c.is_control()) {
                anyhow::bail!("sandbox pool {name:?}: invalid allowed_images entry {image:?}");
            }
        }
        if self.isolated_quota == Some(0) {
            anyhow::bail!("sandbox pool {name:?}: isolated_quota must be greater than zero");
        }
        Ok(())
    }

    /// Whether `image` is listed in this pool's `allowed_images`.
    pub fn allows_image(&self, image: &str) -> bool {
        !self.allowed_images.is_empty()
            && self.allowed_images.iter().any(|allowed| allowed == image)
    }

    /// Whether `owner` (with operator privilege `is_operator`) may use this pool.
    pub fn allows(&self, owner: &str, is_operator: bool) -> bool {
        is_operator
            || self.allowed_owners.is_empty()
            || self
                .allowed_owners
                .iter()
                .any(|allowed| allowed == "*" || allowed == owner)
    }

    /// Checks that `requested` CPU and memory are valid and within this pool's
    /// configured caps.
    pub fn validate_resources(
        &self,
        requested: Option<&SandboxResources>,
    ) -> Result<(), SandboxError> {
        let Some(resources) = requested else {
            return Ok(());
        };
        if let Some(cpu) = resources.cpu.as_deref() {
            let want = parse_cpu_millis(cpu).ok_or(SandboxError::Invalid(
                "resources.cpu must be a positive Kubernetes CPU quantity",
            ))?;
            let cap_raw = self
                .cpu_limit
                .as_deref()
                .or(self.cpu_request.as_deref())
                .ok_or(SandboxError::Invalid("pool does not allow overriding cpu"))?;
            let cap = parse_cpu_millis(cap_raw)
                .ok_or(SandboxError::Invalid("pool has invalid cpu bound"))?;
            if want > cap {
                return Err(SandboxError::Invalid("requested cpu exceeds pool limit"));
            }
        }
        if let Some(memory) = resources.memory.as_deref() {
            let want = parse_memory_bytes(memory).ok_or(SandboxError::Invalid(
                "resources.memory must be a positive Kubernetes memory quantity",
            ))?;
            let cap_raw = self
                .memory_limit
                .as_deref()
                .or(self.memory_request.as_deref())
                .ok_or(SandboxError::Invalid(
                    "pool does not allow overriding memory",
                ))?;
            let cap = parse_memory_bytes(cap_raw)
                .ok_or(SandboxError::Invalid("pool has invalid memory bound"))?;
            if want > cap {
                return Err(SandboxError::Invalid("requested memory exceeds pool limit"));
            }
        }
        Ok(())
    }

    /// Moves a run's pod onto this pool and applies default/requested resources.
    fn apply(&self, pod: &mut Value, requested: Option<&SandboxResources>) {
        if !self.node_selector.is_empty() {
            let selector: serde_json::Map<String, Value> = self
                .node_selector
                .iter()
                .map(|(key, value)| (key.clone(), json!(value)))
                .collect();
            pod["spec"]["nodeSelector"] = Value::Object(selector);
            pod["spec"]["tolerations"] = json!(self
                .tolerations
                .iter()
                .map(|key| json!({"key": key, "operator": "Exists", "effect": "NoSchedule"}))
                .collect::<Vec<_>>());
            if let Some(fields) = pod["spec"].as_object_mut() {
                fields.remove("affinity");
            }
        } else if !self.tolerations.is_empty() {
            pod["spec"]["tolerations"] = json!(self
                .tolerations
                .iter()
                .map(|key| json!({"key": key, "operator": "Exists", "effect": "NoSchedule"}))
                .collect::<Vec<_>>());
        }
        for (key, value) in &self.labels {
            pod["metadata"]["labels"][key] = json!(value);
        }
        let cpu_request = requested
            .and_then(|r| r.cpu.as_deref())
            .or(self.cpu_request.as_deref());
        let memory_request = requested
            .and_then(|r| r.memory.as_deref())
            .or(self.memory_request.as_deref());
        if let Some(cpu) = cpu_request {
            pod["spec"]["containers"][0]["resources"]["requests"]["cpu"] = json!(cpu);
        }
        if let Some(cpu) = &self.cpu_limit {
            pod["spec"]["containers"][0]["resources"]["limits"]["cpu"] = json!(cpu);
        }
        if let Some(memory) = memory_request {
            pod["spec"]["containers"][0]["resources"]["requests"]["memory"] = json!(memory);
        }
        if let Some(memory) = &self.memory_limit {
            pod["spec"]["containers"][0]["resources"]["limits"]["memory"] = json!(memory);
        }
    }
}

/// Loads named run pools from `FERRIS_SANDBOX_POOLS` (inline JSON or path to a
/// JSON file) and merges legacy `FERRIS_SANDBOX_RUN_*` plus
/// `FERRIS_SANDBOX_RUN_CPU` as [`DEFAULT_POOL`] when not overridden.
pub fn load_pools_from_env(
    var: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<BTreeMap<String, SandboxPool>> {
    let mut pools: BTreeMap<String, SandboxPool> = match var("FERRIS_SANDBOX_POOLS") {
        Some(raw) => {
            let trimmed = raw.trim();
            let text = if trimmed.starts_with('{') {
                trimmed.to_string()
            } else {
                std::fs::read_to_string(trimmed)
                    .with_context(|| format!("reading FERRIS_SANDBOX_POOLS from {trimmed}"))?
            };
            serde_json::from_str(&text).context("parsing FERRIS_SANDBOX_POOLS JSON")?
        }
        None => BTreeMap::new(),
    };
    if !pools.contains_key(DEFAULT_POOL) {
        if let Some(legacy) = SandboxPool::from_legacy_env(&var) {
            pools.insert(DEFAULT_POOL.to_string(), legacy);
        }
    }
    for (name, pool) in &pools {
        pool.validate(name)?;
    }
    Ok(pools)
}

/// Whether `value` is a valid non-empty Kubernetes label value.
fn is_k8s_label_value(value: &str) -> bool {
    let edges_alphanumeric = value.starts_with(|c: char| c.is_ascii_alphanumeric())
        && value.ends_with(|c: char| c.is_ascii_alphanumeric());
    !value.is_empty()
        && value.len() <= 63
        && edges_alphanumeric
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

/// Whether `value` is a valid Kubernetes DNS-1123 label (e.g. a namespace name).
fn is_k8s_dns_label(value: &str) -> bool {
    let edges_alnum = value.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && value.ends_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit());
    !value.is_empty()
        && value.len() <= 63
        && edges_alnum
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Parses a positive Kubernetes CPU quantity into millicores (e.g. `"500m"`,
/// `"2"`, `"1.25"`).
pub fn parse_cpu_millis(raw: &str) -> Option<u64> {
    if raw.is_empty() {
        return None;
    }
    if let Some(millis) = raw.strip_suffix('m') {
        if millis.is_empty() || !millis.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let value = millis.parse::<u64>().ok()?;
        return (value > 0).then_some(value);
    }
    let total = match raw.split_once('.') {
        None => {
            if !raw.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            raw.parse::<u64>().ok()?.checked_mul(1000)?
        }
        Some((whole_str, frac_str)) => {
            if whole_str.is_empty()
                || frac_str.is_empty()
                || frac_str.len() > 3
                || !whole_str.bytes().all(|b| b.is_ascii_digit())
                || !frac_str.bytes().all(|b| b.is_ascii_digit())
            {
                return None;
            }
            let whole = whole_str.parse::<u64>().ok()?.checked_mul(1000)?;
            let scale = 10u64.pow((3 - frac_str.len()) as u32);
            let frac = frac_str.parse::<u64>().ok()?.checked_mul(scale)?;
            whole.checked_add(frac)?
        }
    };
    (total > 0).then_some(total)
}

/// Parses a positive Kubernetes memory quantity into bytes (e.g. `"512Mi"`,
/// `"9Gi"`, `"1.5Gi"`, `"1000M"`, `"1048576"`).
pub fn parse_memory_bytes(raw: &str) -> Option<u64> {
    if raw.is_empty() {
        return None;
    }
    let (num_str, mult): (&str, u128) = if let Some(n) = raw.strip_suffix("Ki") {
        (n, 1024)
    } else if let Some(n) = raw.strip_suffix("Mi") {
        (n, 1024u128.pow(2))
    } else if let Some(n) = raw.strip_suffix("Gi") {
        (n, 1024u128.pow(3))
    } else if let Some(n) = raw.strip_suffix("Ti") {
        (n, 1024u128.pow(4))
    } else if let Some(n) = raw.strip_suffix("Pi") {
        (n, 1024u128.pow(5))
    } else if let Some(n) = raw.strip_suffix("Ei") {
        (n, 1024u128.pow(6))
    } else if let Some(n) = raw.strip_suffix('k') {
        (n, 1000)
    } else if let Some(n) = raw.strip_suffix('M') {
        (n, 1000u128.pow(2))
    } else if let Some(n) = raw.strip_suffix('G') {
        (n, 1000u128.pow(3))
    } else if let Some(n) = raw.strip_suffix('T') {
        (n, 1000u128.pow(4))
    } else if let Some(n) = raw.strip_suffix('P') {
        (n, 1000u128.pow(5))
    } else if let Some(n) = raw.strip_suffix('E') {
        (n, 1000u128.pow(6))
    } else {
        (raw, 1)
    };
    let total = match num_str.split_once('.') {
        None => {
            if num_str.is_empty() || !num_str.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            num_str.parse::<u128>().ok()?.checked_mul(mult)?
        }
        Some((w, f)) => {
            if mult == 1
                || w.is_empty()
                || f.is_empty()
                || f.len() > 6
                || !w.bytes().all(|b| b.is_ascii_digit())
                || !f.bytes().all(|b| b.is_ascii_digit())
            {
                return None;
            }
            let whole = w.parse::<u128>().ok()?.checked_mul(mult)?;
            let denom = 10u128.pow(f.len() as u32);
            let frac = f.parse::<u128>().ok()?.checked_mul(mult)?.div_ceil(denom);
            whole.checked_add(frac)?
        }
    };
    let bytes = u64::try_from(total).ok()?;
    (bytes > 0).then_some(bytes)
}

impl SandboxConfig {
    /// `None` unless `FERRIS_SANDBOX_POD_TEMPLATE` names the pod template.
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let var = rbe_core::env::non_empty;
        let Some(path) = var("FERRIS_SANDBOX_POD_TEMPLATE") else {
            return Ok(None);
        };
        let template = PathBuf::from(&path);
        rbe_kube::read_pod_template(&template)?;
        let namespace = rbe_kube::namespace()?;
        let number = rbe_core::env::checked_or::<u64>;
        let max_ttl = Duration::from_secs(number("FERRIS_SANDBOX_MAX_TTL_SECS", 4 * 3600)?);
        let default_ttl =
            Duration::from_secs(number("FERRIS_SANDBOX_DEFAULT_TTL_SECS", 3600)?).min(max_ttl);
        let pools = load_pools_from_env(var)?;
        for (name, pool) in &pools {
            if let Some(pool_template) = pool.template.as_deref() {
                rbe_kube::read_pod_template(pool_template).with_context(|| {
                    format!(
                        "reading pod template for sandbox pool {name:?} from {}",
                        pool_template.display()
                    )
                })?;
            }
        }
        Ok(Some(Self {
            namespace,
            template,
            max: number("FERRIS_SANDBOX_MAX", 8)? as usize,
            default_ttl,
            max_ttl,
            port: number("FERRIS_SANDBOX_PORT", 4096)? as u16,
            run_retention: Duration::from_secs(number("FERRIS_SANDBOX_RUN_RETENTION_SECS", 600)?),
            open: !matches!(var("FERRIS_AUTH_ENABLED").as_deref(), Some("true" | "1")),
            pools,
            quotas: match var("FERRIS_SANDBOX_QUOTAS") {
                Some(spec) => SandboxQuotas::parse(&spec)?,
                None => SandboxQuotas::default(),
            },
        }))
    }

    /// Target Kubernetes namespace for `pool`, falling back to [`Self::namespace`].
    pub fn pool_namespace<'a>(&'a self, pool: Option<&'a SandboxPool>) -> &'a str {
        pool.and_then(|p| p.namespace.as_deref())
            .unwrap_or(&self.namespace)
    }

    /// Deduplicated Kubernetes namespaces managed by this config (default
    /// namespace first, followed by any pool-specific namespaces).
    pub fn namespaces(&self) -> Vec<&str> {
        let mut out = vec![self.namespace.as_str()];
        for pool in self.pools.values() {
            if let Some(ns) = pool.namespace.as_deref() {
                if !out.contains(&ns) {
                    out.push(ns);
                }
            }
        }
        out
    }

    /// Resolves and authorizes the pool and resource overrides for `request`.
    pub fn resolve_pool<'a>(
        &'a self,
        request: &SandboxRequest,
        owner: &str,
        is_operator: bool,
    ) -> Result<Option<(&'a str, &'a SandboxPool)>, SandboxError> {
        if request.command.is_none() {
            if request.pool.is_some() || request.resources.is_some() {
                return Err(SandboxError::Invalid(
                    "pool and resources are only valid for runs",
                ));
            }
            return Ok(None);
        }
        let resolved = match request.pool.as_deref() {
            Some(name) => self
                .pools
                .get_key_value(name)
                .map(|(k, v)| (k.as_str(), v))
                .ok_or(SandboxError::Invalid("unknown sandbox pool"))?,
            None => match self.pools.get_key_value(DEFAULT_POOL) {
                Some((k, v)) => (k.as_str(), v),
                None if self.pools.is_empty() => {
                    if request.resources.is_some() {
                        return Err(SandboxError::Invalid(
                            "resources require a configured sandbox pool",
                        ));
                    }
                    return Ok(None);
                }
                None => {
                    return Err(SandboxError::Invalid(
                        "pool is required when no default pool is configured",
                    ));
                }
            },
        };
        let (pool_name, pool) = resolved;
        if !pool.allows(owner, is_operator) {
            return Err(SandboxError::Forbidden(
                "owner is not allowed to use this sandbox pool",
            ));
        }
        pool.validate_resources(request.resources.as_ref())?;
        Ok(Some((pool_name, pool)))
    }

    /// The TTL a request gets: its own within [`MIN_TTL`] and `max_ttl`, or
    /// the default.
    pub fn ttl(&self, requested: Option<u64>) -> Duration {
        requested
            .map(Duration::from_secs)
            .unwrap_or(self.default_ttl)
            .clamp(MIN_TTL, self.max_ttl)
    }

    /// The pod that serves `request` for `owner` from `template`.
    pub fn pod_for(
        &self,
        template: &Value,
        request: &SandboxRequest,
        owner: &str,
        options: PodOptions<'_>,
        now: DateTime<Utc>,
    ) -> Value {
        let ttl = self.ttl(request.ttl_secs);
        let expires = now + chrono::Duration::from_std(ttl).unwrap_or_default();
        let pod_name = options
            .pod_name
            .map(str::to_string)
            .unwrap_or_else(generate_pod_name);
        let mut pod = template.clone();
        if let Some(meta) = pod["metadata"].as_object_mut() {
            meta.remove("generateName");
        }
        let target_namespace = self.pool_namespace(options.pool.map(|(_, p)| p));
        pod["metadata"]["name"] = json!(pod_name);
        pod["metadata"]["namespace"] = json!(target_namespace);
        if !pod["metadata"]["labels"].is_object() {
            pod["metadata"]["labels"] = json!({});
        }
        pod["metadata"]["labels"][COMPONENT_LABEL] = json!(COMPONENT);
        pod["metadata"]["labels"][RUN_LABEL] = json!(request.run_id);
        if !pod["metadata"]["annotations"].is_object() {
            pod["metadata"]["annotations"] = json!({});
        }
        let annotations = &mut pod["metadata"]["annotations"];
        annotations[JOB_ANNOTATION] = json!(request.job);
        annotations[REF_ANNOTATION] = json!(request.git_ref);
        annotations[OWNER_ANNOTATION] = json!(owner);
        annotations[EXPIRES_ANNOTATION] = json!(expires.to_rfc3339());
        if request.command.is_some() {
            annotations[MODE_ANNOTATION] = json!(RUN_MODE);
        }
        pod["spec"]["restartPolicy"] = json!("Never");
        pod["spec"]["activeDeadlineSeconds"] = json!(ttl.as_secs());
        if request.command.is_some() {
            drop_agent_only(&mut pod["spec"], &AgentOnly::of(template));
            if request.git_url.is_some() {
                drop_env(&mut pod["spec"], |name| GIT_CREDENTIALS.contains(&name));
            }
            if let Some((pool_name, pool)) = options.pool {
                pool.apply(&mut pod, request.resources.as_ref());
                pod["metadata"]["labels"][COMPONENT_LABEL] = json!(COMPONENT);
                pod["metadata"]["labels"][RUN_LABEL] = json!(request.run_id);
                pod["metadata"]["labels"][POOL_LABEL] = json!(pool_name);
            }
        }
        if let Some(label) = options.warm_image_label {
            apply_warm_node_affinity(&mut pod["spec"], label);
        }
        let container = &mut pod["spec"]["containers"][0];
        if let Some(image) = options.image {
            container["image"] = json!(image);
        }
        if let Some(command) = &request.command {
            container["args"] = json!(command);
            if let Some(fields) = container.as_object_mut() {
                fields.remove("readinessProbe");
            }
        }
        if !container["env"].is_array() {
            container["env"] = json!([]);
        }
        let mut set = vec![
            ("JOB_NAME", request.job.as_str()),
            ("REPO_URL", request.repo.as_str()),
            ("CI_JOB_NAME", request.job.as_str()),
            ("CI_PROJECT_URL", request.repo.as_str()),
            ("FERRIS_SANDBOX_REF", request.git_ref.as_str()),
            ("FERRIS_SANDBOX_RUN", request.run_id.as_str()),
        ];
        if let Some(url) = &request.git_url {
            set.push(("FERRIS_SANDBOX_GIT_URL", url.as_str()));
        }
        let secret_name = secret_name_for(&pod_name);
        if let Some(env) = container["env"].as_array_mut() {
            env.retain(|e| {
                let name = e["name"].as_str().unwrap_or_default();
                !set.iter().any(|(reserved, _)| *reserved == name)
                    && !request.env.contains_key(name)
                    && !request.secrets.contains_key(name)
                    && !options.system_env.is_some_and(|sys| sys.contains_key(name))
                    && !options
                        .system_secrets
                        .is_some_and(|sys| sys.contains_key(name))
            });
            env.extend(
                request
                    .env
                    .iter()
                    .map(|(name, value)| json!({"name": name, "value": value})),
            );
            env.extend(request.secrets.keys().map(|name| {
                json!({
                    "name": name,
                    "valueFrom": {
                        "secretKeyRef": {
                            "name": secret_name,
                            "key": name,
                        }
                    }
                })
            }));
            if let Some(system_env) = options.system_env {
                env.extend(
                    system_env
                        .iter()
                        .map(|(name, value)| json!({"name": name, "value": value})),
                );
            }
            if let Some(system_secrets) = options.system_secrets {
                env.extend(system_secrets.keys().map(|name| {
                    json!({
                        "name": name,
                        "valueFrom": {
                            "secretKeyRef": {
                                "name": secret_name,
                                "key": name,
                            }
                        }
                    })
                }));
            }
            env.extend(
                set.iter()
                    .map(|(name, value)| json!({"name": name, "value": value})),
            );
        }
        if let Some(mounted_files) = options.mounted_files.filter(|files| !files.is_empty()) {
            let mount_dir = options.mount_dir.unwrap_or(DEFAULT_MOUNTED_FILES_DIR);
            if !container["volumeMounts"].is_array() {
                container["volumeMounts"] = json!([]);
            }
            if let Some(mounts) = container["volumeMounts"].as_array_mut() {
                mounts.retain(|m| m["name"] != MOUNTED_FILES_VOLUME_NAME);
                mounts.push(json!({
                    "name": MOUNTED_FILES_VOLUME_NAME,
                    "mountPath": mount_dir,
                    "readOnly": true,
                }));
            }
            let items: Vec<Value> = mounted_files
                .keys()
                .map(|file_name| {
                    json!({
                        "key": mounted_file_secret_key(file_name),
                        "path": file_name,
                    })
                })
                .collect();
            if !pod["spec"]["volumes"].is_array() {
                pod["spec"]["volumes"] = json!([]);
            }
            if let Some(volumes) = pod["spec"]["volumes"].as_array_mut() {
                volumes.retain(|v| v["name"] != MOUNTED_FILES_VOLUME_NAME);
                volumes.push(json!({
                    "name": MOUNTED_FILES_VOLUME_NAME,
                    "secret": {
                        "secretName": secret_name,
                        "defaultMode": MOUNTED_FILES_MODE,
                        "items": items,
                    }
                }));
            }
        }
        pod
    }
}

/// Server-resolved naming and placement inputs for [`SandboxConfig::pod_for`].
#[derive(Debug, Clone, Copy, Default)]
pub struct PodOptions<'a> {
    pub pod_name: Option<&'a str>,
    pub pool: Option<(&'a str, &'a SandboxPool)>,
    pub warm_image_label: Option<&'a str>,
    pub image: Option<&'a str>,
    pub system_env: Option<&'a BTreeMap<String, String>>,
    pub system_secrets: Option<&'a BTreeMap<String, String>>,
    pub mounted_files: Option<&'a BTreeMap<String, String>>,
    pub mount_dir: Option<&'a str>,
}

/// Server-internal options accepted by [`Sandboxes::create_internal`].
#[derive(Clone, Default)]
pub struct InternalCreateOptions {
    /// Optional container-0 image override, validated against
    /// [`SandboxPool::allowed_images`].
    pub image: Option<String>,
    /// Server-controlled environment variables (may use reserved prefixes such
    /// as `FERRIS_*`).
    pub system_env: BTreeMap<String, String>,
    /// Server-controlled secret environment variables (such as
    /// `FERRIS_CI_TOKEN`), stored in `<pod>-env` and projected via
    /// `secretKeyRef`.
    pub system_secrets: BTreeMap<String, String>,
    /// Read-only files stored in `<pod>-env` under `file--<name>`, excluded
    /// from `container["env"]`, and mounted under `mount_dir` (`0444`).
    pub mounted_files: BTreeMap<String, String>,
    /// Mount directory for `mounted_files`; defaults to
    /// [`DEFAULT_MOUNTED_FILES_DIR`] (`/run/ferris-ci`).
    pub mount_dir: Option<String>,
}

impl std::fmt::Debug for InternalCreateOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_secrets: BTreeMap<&str, &str> = self
            .system_secrets
            .keys()
            .map(|k| (k.as_str(), "[REDACTED]"))
            .collect();
        f.debug_struct("InternalCreateOptions")
            .field("image", &self.image)
            .field("system_env", &self.system_env)
            .field("system_secrets", &redacted_secrets)
            .field(
                "mounted_files",
                &self.mounted_files.keys().collect::<Vec<_>>(),
            )
            .field("mount_dir", &self.mount_dir)
            .finish()
    }
}

/// Secret data key used for a mounted file so it can never collide with a POSIX
/// environment variable name.
pub fn mounted_file_secret_key(file_name: &str) -> String {
    format!("{MOUNTED_FILES_KEY_PREFIX}{file_name}")
}

fn is_valid_mounted_file_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

const POD_MANAGED_ENV: &[&str] = &[
    "JOB_NAME",
    "REPO_URL",
    "CI_JOB_NAME",
    "CI_PROJECT_URL",
    "FERRIS_SANDBOX_REF",
    "FERRIS_SANDBOX_RUN",
    "FERRIS_SANDBOX_GIT_URL",
];

fn validate_internal_options(
    options: &InternalCreateOptions,
    request: &SandboxRequest,
    pool: Option<&SandboxPool>,
) -> Result<(), SandboxError> {
    if let Some(image) = options.image.as_deref() {
        if image.is_empty() || image.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(SandboxError::Invalid("image must be a valid OCI reference"));
        }
        if !pool.is_some_and(|p| p.allows_image(image)) {
            return Err(SandboxError::Forbidden(
                "image is not allowed for this sandbox pool",
            ));
        }
    }
    if options.system_env.len() > MAX_USER_ENV_ENTRIES {
        return Err(SandboxError::Invalid(
            "system_env must contain at most 64 variables",
        ));
    }
    if options.system_secrets.len() > MAX_USER_SECRET_ENTRIES {
        return Err(SandboxError::Invalid(
            "system_secrets must contain at most 64 variables",
        ));
    }
    for (name, value) in options
        .system_env
        .iter()
        .chain(options.system_secrets.iter())
    {
        if !is_posix_env_name(name) {
            return Err(SandboxError::Invalid(
                "system_env and system_secrets keys must be valid POSIX identifiers",
            ));
        }
        if POD_MANAGED_ENV.contains(&name.as_str()) {
            return Err(SandboxError::Invalid(
                "system_env and system_secrets must not override pod-managed sandbox variables",
            ));
        }
        if value.len() > MAX_USER_ENV_VALUE_BYTES || value.contains('\0') {
            return Err(SandboxError::Invalid(
                "system_env and system_secrets values must be at most 32 KiB without NUL bytes",
            ));
        }
    }
    if options
        .system_env
        .keys()
        .any(|k| options.system_secrets.contains_key(k))
    {
        return Err(SandboxError::Invalid(
            "system_env and system_secrets must not share variable names",
        ));
    }
    if options
        .system_env
        .keys()
        .chain(options.system_secrets.keys())
        .any(|k| request.env.contains_key(k) || request.secrets.contains_key(k))
    {
        return Err(SandboxError::Invalid(
            "user env or secrets must not collide with system variables",
        ));
    }
    if options.mounted_files.len() > MAX_MOUNTED_FILE_ENTRIES {
        return Err(SandboxError::Invalid(
            "mounted_files must contain at most 16 files",
        ));
    }
    let mut total_mounted_bytes: usize = 0;
    for (name, content) in &options.mounted_files {
        if !is_valid_mounted_file_name(name) {
            return Err(SandboxError::Invalid(
                "mounted_files names must be safe single-segment filenames",
            ));
        }
        if content.len() > MAX_MOUNTED_FILE_BYTES || content.contains('\0') {
            return Err(SandboxError::Invalid(
                "mounted_files entries must be at most 32 KiB without NUL bytes",
            ));
        }
        total_mounted_bytes = total_mounted_bytes.saturating_add(content.len());
        if total_mounted_bytes > MAX_MOUNTED_FILES_TOTAL_BYTES {
            return Err(SandboxError::Invalid(
                "mounted_files combined exceed the 64 KiB size limit",
            ));
        }
    }
    if let Some(dir) = options.mount_dir.as_deref() {
        if !dir.starts_with('/')
            || dir.len() > 128
            || dir.contains("..")
            || dir.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(SandboxError::Invalid(
                "mount_dir must be a clean absolute path",
            ));
        }
    }
    Ok(())
}

/// Generates a server-chosen deterministic sandbox pod name (`ferris-sandbox-<16-hex>`).
pub fn generate_pod_name() -> String {
    let id = uuid::Uuid::new_v4().simple().to_string();
    format!("ferris-sandbox-{}", &id[..16])
}

/// Deterministic ephemeral `Secret` name carrying per-run secret variables for `pod_name`.
pub fn secret_name_for(pod_name: &str) -> String {
    format!("{pod_name}-env")
}

/// Builds the Kubernetes `Opaque` `Secret` manifest for a sandbox's ephemeral secrets.
pub fn secret_for(namespace: &str, pod_name: &str, secrets: &BTreeMap<String, String>) -> Value {
    secret_for_entries(namespace, pod_name, secrets, None, None)
}

/// Builds the Kubernetes `Opaque` `Secret` manifest combining user secrets,
/// server-internal secrets, and mounted read-only files (`file--<name>`).
pub fn secret_for_entries(
    namespace: &str,
    pod_name: &str,
    secrets: &BTreeMap<String, String>,
    system_secrets: Option<&BTreeMap<String, String>>,
    mounted_files: Option<&BTreeMap<String, String>>,
) -> Value {
    let mut string_data: BTreeMap<String, String> = secrets.clone();
    if let Some(sys) = system_secrets {
        for (k, v) in sys {
            string_data.insert(k.clone(), v.clone());
        }
    }
    if let Some(files) = mounted_files {
        for (name, content) in files {
            string_data.insert(mounted_file_secret_key(name), content.clone());
        }
    }
    json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "metadata": {
            "name": secret_name_for(pod_name),
            "namespace": namespace,
            "labels": {
                COMPONENT_LABEL: COMPONENT,
                SANDBOX_LABEL: pod_name,
            },
        },
        "stringData": string_data,
    })
}

/// Appends a soft `nodeAffinity` preference for nodes carrying `label=1`
/// while preserving any existing `spec.affinity` rules.
fn apply_warm_node_affinity(spec: &mut Value, label: &str) {
    if label.is_empty() {
        return;
    }
    if !spec["affinity"].is_object() {
        spec["affinity"] = json!({});
    }
    let affinity = &mut spec["affinity"];
    if !affinity["nodeAffinity"].is_object() {
        affinity["nodeAffinity"] = json!({});
    }
    let node_affinity = &mut affinity["nodeAffinity"];
    if !node_affinity["preferredDuringSchedulingIgnoredDuringExecution"].is_array() {
        node_affinity["preferredDuringSchedulingIgnoredDuringExecution"] = json!([]);
    }
    if let Some(terms) =
        node_affinity["preferredDuringSchedulingIgnoredDuringExecution"].as_array_mut()
    {
        terms.push(json!({
            "weight": 100,
            "preference": {
                "matchExpressions": [{
                    "key": label,
                    "operator": "In",
                    "values": ["1"],
                }]
            }
        }));
    }
}

/// The template annotation that lists what the template carries for the
/// agent alone, which a run drops: `{"volumes": [...], "env": [...]}`, the
/// volumes with their init containers and mounts, and the environment
/// variables, where a name ending in `*` is a prefix.
const AGENT_ONLY_ANNOTATION: &str = "ferrisrbe.dev/agent-only";

/// What a run drops from the template, as [`AGENT_ONLY_ANNOTATION`] lists it.
#[derive(Debug, Default, PartialEq, Deserialize)]
struct AgentOnly {
    #[serde(default)]
    volumes: Vec<String>,
    #[serde(default)]
    env: Vec<String>,
}

impl AgentOnly {
    /// The list in `template`'s annotation. A template without one, or with
    /// one that does not parse, gets the list Cosmos's template needed before
    /// it carried the annotation, for one more release.
    fn of(template: &Value) -> Self {
        let annotation = &template["metadata"]["annotations"][AGENT_ONLY_ANNOTATION];
        match annotation.as_str().map(serde_json::from_str) {
            Some(Ok(listed)) => listed,
            Some(Err(e)) => {
                warn!("sandbox template: {AGENT_ONLY_ANNOTATION} does not parse ({e}); runs drop the agent's coder volume, OPENCODE_* and VIOLET_API_KEY");
                Self::before_the_annotation()
            }
            None => {
                warn!("sandbox template: no {AGENT_ONLY_ANNOTATION}; runs drop the agent's coder volume, OPENCODE_* and VIOLET_API_KEY until the next release");
                Self::before_the_annotation()
            }
        }
    }

    fn before_the_annotation() -> Self {
        Self {
            volumes: vec!["coder".into()],
            env: vec!["OPENCODE_*".into(), "VIOLET_API_KEY".into()],
        }
    }

    fn drops_env(&self, name: &str) -> bool {
        self.env
            .iter()
            .any(|listed| match listed.strip_suffix('*') {
                Some(prefix) => name.starts_with(prefix),
                None => name == listed,
            })
    }
}

/// The template's read-only GitLab credentials (`ferris-generation-auth`),
/// which the entrypoint uses only to fetch the ref from `CI_PROJECT_URL`.
const GIT_CREDENTIALS: &[&str] = &["FERRIS_GIT_USER", "FERRIS_GIT_TOKEN"];

/// Removes `agent_only` from a run's pod spec.
fn drop_agent_only(spec: &mut Value, agent_only: &AgentOnly) {
    let listed = |item: &Value| {
        agent_only
            .volumes
            .iter()
            .any(|volume| item["name"] == volume.as_str())
    };
    for list in ["initContainers", "volumes"] {
        if let Some(items) = spec[list].as_array_mut() {
            items.retain(|item| !listed(item));
        }
    }
    if let Some(containers) = spec["containers"].as_array_mut() {
        for container in containers {
            if let Some(mounts) = container["volumeMounts"].as_array_mut() {
                mounts.retain(|mount| !listed(mount));
            }
        }
    }
    drop_env(spec, |name| agent_only.drops_env(name));
}

/// Removes from every container and init container of `spec` the
/// environment variables whose name `dropped` matches.
fn drop_env(spec: &mut Value, dropped: impl Fn(&str) -> bool) {
    for list in ["initContainers", "containers"] {
        if let Some(containers) = spec[list].as_array_mut() {
            for container in containers {
                if let Some(env) = container["env"].as_array_mut() {
                    env.retain(|e| !dropped(e["name"].as_str().unwrap_or_default()));
                }
            }
        }
    }
}

/// Requested container resources for a run sandbox, bounded by the target pool.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct SandboxResources {
    #[serde(default)]
    pub cpu: Option<String>,
    #[serde(default)]
    pub memory: Option<String>,
}

/// Body of `POST /api/sandboxes`.
#[derive(Clone, Deserialize)]
pub struct SandboxRequest {
    /// The CI job whose warm image the sandbox starts from.
    pub job: String,
    /// The repository, as CI names it (`CI_PROJECT_URL`).
    pub repo: String,
    /// The branch or commit the sandbox checks out.
    #[serde(rename = "ref")]
    pub git_ref: String,
    /// The harness run the sandbox serves; a label value.
    pub run_id: String,
    #[serde(default)]
    pub ttl_secs: Option<u64>,
    /// Makes the sandbox a run: the pod execs this once warm and ends.
    #[serde(default)]
    pub command: Option<Vec<String>>,
    /// Where the pod fetches `ref` from instead of `repo`, such as the
    /// Radicle CI node's `git://` endpoint.
    #[serde(default)]
    pub git_url: Option<String>,
    /// Named run pool (`FERRIS_SANDBOX_POOLS`); runs without one use
    /// [`DEFAULT_POOL`], and agent sandboxes refuse it.
    #[serde(default)]
    pub pool: Option<String>,
    /// Requested CPU/memory for a run sandbox, bounded by its pool.
    #[serde(default)]
    pub resources: Option<SandboxResources>,
    /// Non-secret environment variables injected into the main container.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Ephemeral secret environment variables materialized in `<pod-name>-env`.
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
}

impl std::fmt::Debug for SandboxRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted: BTreeMap<&str, &str> = self
            .secrets
            .keys()
            .map(|k| (k.as_str(), "[REDACTED]"))
            .collect();
        f.debug_struct("SandboxRequest")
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

fn is_posix_env_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && matches!(name.as_bytes()[0], b'A'..=b'Z' | b'a'..=b'z' | b'_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn is_reserved_env_name(name: &str) -> bool {
    RESERVED_ENV_EXACT.contains(&name)
        || RESERVED_ENV_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        || matches!(
            name.to_ascii_uppercase().as_str(),
            "HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY" | "NO_PROXY"
        )
}

fn validate_env_maps(
    env: &BTreeMap<String, String>,
    secrets: &BTreeMap<String, String>,
    agent_only: Option<&AgentOnly>,
) -> Option<&'static str> {
    if env.len() > MAX_USER_ENV_ENTRIES {
        return Some("env must contain at most 64 variables");
    }
    if secrets.len() > MAX_USER_SECRET_ENTRIES {
        return Some("secrets must contain at most 64 variables");
    }
    let mut total_bytes: usize = 0;
    for (name, value) in env.iter().chain(secrets.iter()) {
        if !is_posix_env_name(name) {
            return Some("env and secrets keys must be valid POSIX identifiers");
        }
        if value.len() > MAX_USER_ENV_VALUE_BYTES || value.contains('\0') {
            return Some("env and secrets values must be at most 32 KiB without NUL bytes");
        }
        if is_reserved_env_name(name) {
            return Some("env and secrets must not override reserved sandbox variables");
        }
        if agent_only.is_some_and(|only| only.drops_env(name)) {
            return Some("env and secrets must not override agent-only variables");
        }
        total_bytes = total_bytes.saturating_add(name.len() + value.len());
        if total_bytes > MAX_USER_ENV_TOTAL_BYTES {
            return Some("env and secrets combined exceed the 256 KiB size limit");
        }
    }
    if env.keys().any(|k| secrets.contains_key(k)) {
        return Some("env and secrets must not share variable names");
    }
    None
}

impl SandboxRequest {
    /// Why the request cannot become a pod, if it cannot.
    pub fn invalid(&self) -> Option<&'static str> {
        let safe = |s: &str, extra: &[char]| {
            s.chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c) || extra.contains(&c))
        };
        if self.job.is_empty() || self.job.len() > 200 || !safe(&self.job, &[':', ' ', '/']) {
            return Some("job must be a CI job name");
        }
        if !self.repo.starts_with("https://") || self.repo.len() > 300 || self.repo.contains(' ') {
            return Some("repo must be an https URL");
        }
        if let Some(url) = &self.git_url {
            let scheme = url.starts_with("git://") || url.starts_with("https://");
            if !scheme || url.len() > 300 || url.contains(char::is_whitespace) {
                return Some("git_url must be a git:// or https:// URL");
            }
        }
        if self.git_ref.is_empty()
            || self.git_ref.len() > 200
            || self.git_ref.starts_with('-')
            || self.git_ref.contains("..")
            || !safe(&self.git_ref, &['/'])
        {
            return Some("ref must be a branch name or a commit");
        }
        if !is_k8s_label_value(&self.run_id) {
            return Some("run_id must be a Kubernetes label value");
        }
        if let Some(command) = &self.command {
            if command.is_empty()
                || command.len() > 64
                || command.iter().any(|a| a.len() > 4096 || a.contains('\0'))
            {
                return Some("command must be 1-64 arguments of up to 4096 bytes");
            }
        } else if self.pool.is_some() || self.resources.is_some() {
            return Some("pool and resources are only valid for runs");
        }
        if let Some(pool) = &self.pool {
            if !is_k8s_label_value(pool) {
                return Some("pool must be a Kubernetes label value");
            }
        }
        if let Some(resources) = &self.resources {
            if let Some(cpu) = resources.cpu.as_deref() {
                if parse_cpu_millis(cpu).is_none() {
                    return Some("resources.cpu must be a positive Kubernetes CPU quantity");
                }
            }
            if let Some(memory) = resources.memory.as_deref() {
                if parse_memory_bytes(memory).is_none() {
                    return Some("resources.memory must be a positive Kubernetes memory quantity");
                }
            }
        }
        validate_env_maps(&self.env, &self.secrets, None)
    }

    /// Validates `env` and `secrets` against `template`'s `AgentOnly` list.
    pub fn validate_against_template(&self, template: &Value) -> Result<(), SandboxError> {
        if self.env.is_empty() && self.secrets.is_empty() {
            return Ok(());
        }
        if let Some(why) =
            validate_env_maps(&self.env, &self.secrets, Some(&AgentOnly::of(template)))
        {
            return Err(SandboxError::Invalid(why));
        }
        Ok(())
    }
}

/// Where a sandbox is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SandboxState {
    /// Waiting for a node or pulling its image.
    Pending,
    /// Running, restoring the Bazel server: not ready yet.
    Warming,
    /// Its readiness probe passes: the endpoint serves.
    Ready,
    /// Being deleted.
    Stopping,
    /// A run whose command exited 0.
    Succeeded,
    /// Stopped: a run that failed, an agent that ended, or past its TTL.
    Failed,
}

impl SandboxState {
    /// Lowercase wire name of the state, matching JSON serialization.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Warming => "warming",
            Self::Ready => "ready",
            Self::Stopping => "stopping",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

/// Why a sandbox ended, or is ending.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    /// Its container ended by itself: `exit_code` is the command's.
    Command,
    /// The cluster took the pod away: an eviction, a preemption, or a kubelet
    /// that shut down, ran short of memory or disk, or refused the pod.
    Evicted,
    /// Its node went away or stopped reporting.
    NodeLost,
    /// Its container was killed for using more memory than its limit.
    Oom,
    /// It ran past its TTL.
    Deadline,
    /// Its container could not start.
    StartError,
    /// `DELETE` was called on it.
    Cancelled,
}

/// What took a pod away while it ran, and when.
struct Interruption {
    cause: Cause,
    at: Option<DateTime<Utc>>,
}

impl Interruption {
    /// The earliest of `pod`'s `DELETE` and its `DisruptionTarget`.
    fn of_pod(pod: &Value) -> Option<Self> {
        let cancelled = pod["metadata"]["annotations"][CANCELLED_ANNOTATION]
            .as_str()
            .map(|at| Self {
                cause: Cause::Cancelled,
                at: instant(at),
            });
        let disrupted = pod["status"]["conditions"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|c| c["type"] == "DisruptionTarget" && c["status"] == "True")
            .map(|c| Self {
                cause: match c["reason"].as_str() {
                    Some("DeletionByTaintManager" | "DeletionByPodGC") => Cause::NodeLost,
                    _ => Cause::Evicted,
                },
                at: c["lastTransitionTime"].as_str().and_then(instant),
            });
        match (cancelled, disrupted) {
            (Some(a), Some(b)) => {
                let first = b.at.is_some_and(|b| a.at.is_none_or(|a| b < a));
                Some(if first { b } else { a })
            }
            (a, b) => a.or(b),
        }
    }

    /// Whether a container that ended with `terminated` did so by itself,
    /// before this came: it counts as interrupted when it ended later, when nobody
    /// knows, or in the same second with another exit code than 0, as the
    /// SIGTERM of an eviction makes it. Kubernetes times have whole seconds.
    fn spared(&self, terminated: &Value) -> bool {
        let ended = terminated["finishedAt"].as_str().and_then(instant);
        match (ended, self.at) {
            (Some(ended), Some(at)) if ended.timestamp() == at.timestamp() => {
                terminated["exitCode"] == 0
            }
            (Some(ended), Some(at)) => ended < at,
            _ => false,
        }
    }
}

fn instant(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|at| at.with_timezone(&Utc))
}

/// Why `pod` ended or is ending, when its status says, and whether its
/// container ended by itself.
fn ending(pod: &Value) -> (Option<Cause>, bool) {
    let status = &pod["status"];
    let terminated = &status["containerStatuses"][0]["state"]["terminated"];
    let interruption = Interruption::of_pod(pod);
    if let Some(interruption) = &interruption {
        if terminated.is_null() || !interruption.spared(terminated) {
            return (Some(interruption.cause), false);
        }
    }
    let cause = match (status["reason"].as_str(), terminated["reason"].as_str()) {
        (Some("DeadlineExceeded"), _) => Some(Cause::Deadline),
        (_, Some("OOMKilled")) => Some(Cause::Oom),
        (_, Some("StartError" | "ContainerCannotRun")) => Some(Cause::StartError),
        (_, Some("ContainerStatusUnknown")) => Some(Cause::NodeLost),
        (Some("NodeLost"), _) => Some(Cause::NodeLost),
        (
            Some(
                "Evicted"
                | "Terminated"
                | "Shutdown"
                | "NodeShutdown"
                | "NodeAffinity"
                | "OutOfcpu"
                | "OutOfmemory"
                | "OutOfpods"
                | "UnexpectedAdmissionError",
            ),
            None,
        ) => Some(Cause::Evicted),
        _ if !terminated.is_null() => Some(Cause::Command),
        _ => None,
    };
    (cause, !terminated.is_null())
}

/// A sandbox, as the API answers it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Sandbox {
    pub id: String,
    pub state: SandboxState,
    /// `http://<pod IP>:<port>`, once `ready`.
    pub endpoint: Option<String>,
    pub node: Option<String>,
    pub job: String,
    #[serde(rename = "ref")]
    pub git_ref: String,
    pub run_id: String,
    pub owner: String,
    pub expires_at: Option<String>,
    /// Why it is still pending or why it failed, when Kubernetes says.
    pub reason: Option<String>,
    /// Why it ended or is stopping, when its pod's status says.
    pub cause: Option<Cause>,
    /// Whether it is a run (the request had a `command`).
    pub run: bool,
    /// The exit code of the sandbox's container, once it ended.
    pub exit_code: Option<i32>,
    /// When that container started, if it did.
    pub started_at: Option<String>,
    /// When that container ended.
    pub finished_at: Option<String>,
    /// Named pool that placed this run, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    /// Kubernetes namespace hosting this pod, when reported by the API.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// Whether its pod is already being deleted.
    #[serde(skip)]
    deleting: bool,
}

impl Sandbox {
    /// The sandbox `pod` is, serving on `port`.
    pub fn of_pod(pod: &Value, port: u16) -> Self {
        let text = |v: &Value| v.as_str().map(String::from);
        let metadata = &pod["metadata"];
        let status = &pod["status"];
        let container = &status["containerStatuses"][0];
        let run = metadata["annotations"][MODE_ANNOTATION] == RUN_MODE;
        let ready = status["conditions"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|c| c["type"] == "Ready" && c["status"] == "True");
        let deleting = metadata["deletionTimestamp"].is_string();
        let (cause, ended) = ending(pod);
        let state = if deleting && run && ended {
            if container["state"]["terminated"]["exitCode"] == 0 {
                SandboxState::Succeeded
            } else {
                SandboxState::Failed
            }
        } else if deleting {
            SandboxState::Stopping
        } else {
            match status["phase"].as_str() {
                Some("Running") if ready => SandboxState::Ready,
                Some("Running") => SandboxState::Warming,
                Some("Succeeded") if run => SandboxState::Succeeded,
                Some("Succeeded" | "Failed") => SandboxState::Failed,
                _ => SandboxState::Pending,
            }
        };
        let reason = text(&container["state"]["waiting"]["reason"])
            .or_else(|| text(&container["state"]["terminated"]["reason"]))
            .or_else(|| text(&status["reason"]))
            .or_else(|| {
                status["conditions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|c| c["type"] == "PodScheduled" && c["status"] == "False")
                    .and_then(|c| text(&c["reason"]))
            });
        let endpoint = (state == SandboxState::Ready)
            .then(|| text(&status["podIP"]))
            .flatten()
            .map(|ip| {
                if ip.contains(':') {
                    format!("http://[{ip}]:{port}")
                } else {
                    format!("http://{ip}:{port}")
                }
            });
        let annotation = |key: &str| text(&metadata["annotations"][key]).unwrap_or_default();
        Self {
            id: text(&metadata["name"]).unwrap_or_default(),
            state,
            endpoint,
            node: text(&pod["spec"]["nodeName"]),
            job: annotation(JOB_ANNOTATION),
            git_ref: annotation(REF_ANNOTATION),
            run_id: text(&metadata["labels"][RUN_LABEL]).unwrap_or_default(),
            owner: annotation(OWNER_ANNOTATION),
            expires_at: text(&metadata["annotations"][EXPIRES_ANNOTATION]),
            reason: match state {
                SandboxState::Ready
                | SandboxState::Warming
                | SandboxState::Stopping
                | SandboxState::Succeeded => None,
                SandboxState::Pending | SandboxState::Failed => reason,
            },
            cause: match state {
                SandboxState::Stopping | SandboxState::Succeeded | SandboxState::Failed => cause,
                SandboxState::Pending | SandboxState::Warming | SandboxState::Ready => None,
            },
            run,
            exit_code: container["state"]["terminated"]["exitCode"]
                .as_i64()
                .and_then(|code| i32::try_from(code).ok()),
            started_at: text(&container["state"]["running"]["startedAt"])
                .or_else(|| text(&container["state"]["terminated"]["startedAt"])),
            finished_at: text(&container["state"]["terminated"]["finishedAt"]),
            pool: text(&metadata["labels"][POOL_LABEL]),
            namespace: text(&metadata["namespace"]),
            deleting,
        }
    }

    fn running(&self) -> bool {
        matches!(
            self.state,
            SandboxState::Pending | SandboxState::Warming | SandboxState::Ready
        )
    }

    /// Whether the leader may delete it at `now`: it stopped, nobody deleted
    /// it yet and, for a run, it ended at least `retention` ago (or when,
    /// Kubernetes no longer says).
    fn reapable(&self, now: DateTime<Utc>, retention: Duration) -> bool {
        if self.deleting || !matches!(self.state, SandboxState::Failed | SandboxState::Succeeded) {
            return false;
        }
        if !self.run {
            return true;
        }
        let ended = self
            .finished_at
            .as_deref()
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok());
        ended.is_none_or(|at| {
            now.signed_duration_since(at)
                .to_std()
                .is_ok_and(|age| age >= retention)
        })
    }
}

/// Why a sandbox call failed, as the API answers it.
#[derive(Debug)]
pub enum SandboxError {
    Invalid(&'static str),
    Forbidden(&'static str),
    NotFound,
    /// The sandbox's container has not started yet (e.g. `Pending` / `ContainerCreating`).
    NotStarted(SandboxState),
    Full(QuotaExceeded),
    Kubernetes(anyhow::Error),
}

/// Snapshot or incremental slice of a sandbox's container log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogChunk {
    /// Bytes from the requested offset to the end of the retained snapshot.
    pub content: Bytes,
    /// Next byte offset to request on a subsequent poll.
    pub next_offset: u64,
    /// True when the snapshot hit [`LOG_LIMIT_BYTES`] or `offset` exceeded
    /// the retained log length (for example after kubelet log rotation).
    pub truncated: bool,
    /// Current state of the sandbox.
    pub state: SandboxState,
}

/// Options for live log streaming (`follow=true`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogFollow {
    /// Optional RFC 3339 timestamp passed to Kubernetes `sinceTime`.
    pub since_time: Option<String>,
    /// Whether Kubernetes prepends RFC 3339 timestamps to each line.
    pub timestamps: bool,
}

/// A live stream of raw UTF-8/byte chunks from a sandbox container log.
pub type LogStream = Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;

/// The sandboxes of this server's namespace, through the Kubernetes API.
pub struct Sandboxes {
    config: SandboxConfig,
    kube: Kube,
    creating: tokio::sync::Mutex<()>,
    metrics: Option<Arc<Metrics>>,
}

/// Whose sandboxes a call reaches: one owner's, or everyone's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach<'a> {
    Owner(&'a str),
    Everyone,
}

impl Reach<'_> {
    fn reaches(&self, sandbox: &Sandbox) -> bool {
        match self {
            Reach::Owner(owner) => sandbox.owner == *owner,
            Reach::Everyone => true,
        }
    }
}

impl Sandboxes {
    pub fn new(config: SandboxConfig, kube: Kube) -> Self {
        Self {
            config,
            kube,
            creating: tokio::sync::Mutex::new(()),
            metrics: None,
        }
    }

    /// Reports active sandbox gauges, creations and rejections to `metrics`.
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    fn record_rejection(&self, error: &SandboxError) {
        let Some(metrics) = &self.metrics else {
            return;
        };
        let reason = match error {
            SandboxError::Invalid(_) => "invalid",
            SandboxError::Forbidden(_) => "forbidden",
            SandboxError::Full(exceeded) => match exceeded.scope {
                QuotaScope::Global => "quota_global",
                QuotaScope::Owner => "quota_owner",
                QuotaScope::Mode => "quota_mode",
                QuotaScope::Pool => "quota_pool",
            },
            SandboxError::NotFound | SandboxError::NotStarted(_) | SandboxError::Kubernetes(_) => {
                return
            }
        };
        metrics.record_sandbox_rejection(reason);
    }

    fn report_active(&self, sandboxes: &[Sandbox]) {
        let Some(metrics) = &self.metrics else {
            return;
        };
        let mut counts: BTreeMap<(&str, &str, &str), usize> = BTreeMap::new();
        for sandbox in sandboxes {
            if !matches!(
                sandbox.state,
                SandboxState::Pending
                    | SandboxState::Warming
                    | SandboxState::Ready
                    | SandboxState::Stopping
            ) {
                continue;
            }
            let mode = if sandbox.run { "run" } else { "agent" };
            let pool = sandbox.pool.as_deref().unwrap_or("none");
            *counts
                .entry((mode, pool, sandbox.state.as_str()))
                .or_insert(0) += 1;
        }
        let entries: Vec<(&str, &str, &str, usize)> = counts
            .into_iter()
            .map(|((mode, pool, state), count)| (mode, pool, state, count))
            .collect();
        metrics.record_sandboxes_active(&entries);
    }

    pub fn open(&self) -> bool {
        self.config.open
    }

    fn pods_path_in(&self, namespace: &str) -> String {
        format!("/api/v1/namespaces/{namespace}/pods")
    }

    fn secrets_path_in(&self, namespace: &str) -> String {
        format!("/api/v1/namespaces/{namespace}/secrets")
    }

    /// The sandboxes `reach` covers, optionally filtered by `run_id` and `pool`.
    pub async fn list(
        &self,
        run_id: Option<&str>,
        pool: Option<&str>,
        reach: Reach<'_>,
    ) -> Result<Vec<Sandbox>, SandboxError> {
        Ok(self
            .all(run_id, pool)
            .await?
            .into_iter()
            .filter(|sandbox| reach.reaches(sandbox))
            .filter(|sandbox| run_id.is_none_or(|run| sandbox.run_id == run))
            .filter(|sandbox| pool.is_none_or(|p| sandbox.pool.as_deref() == Some(p)))
            .collect())
    }

    /// Every sandbox pod across the relevant configured namespaces, optionally
    /// filtered by `run_id` and `pool`.
    async fn all(
        &self,
        run_id: Option<&str>,
        pool: Option<&str>,
    ) -> Result<Vec<Sandbox>, SandboxError> {
        let mut selector = format!("{COMPONENT_LABEL}={COMPONENT}");
        if let Some(run) = run_id {
            selector.push_str(&format!(",{RUN_LABEL}={run}"));
        }
        if let Some(pool_name) = pool {
            selector.push_str(&format!(",{POOL_LABEL}={pool_name}"));
        }
        let encoded_selector = selector
            .replace('/', "%2F")
            .replace(',', "%2C")
            .replace('=', "%3D");
        let namespaces: Vec<&str> = match pool.and_then(|name| self.config.pools.get(name)) {
            Some(pool_cfg) => vec![self.config.pool_namespace(Some(pool_cfg))],
            None => self.config.namespaces(),
        };
        let mut out = Vec::new();
        for namespace in namespaces {
            let path = format!(
                "{}?labelSelector={encoded_selector}",
                self.pods_path_in(namespace),
            );
            let (status, body) = self
                .kube
                .call(Method::GET, &path, None)
                .await
                .map_err(SandboxError::Kubernetes)?;
            if status != StatusCode::OK {
                return Err(SandboxError::Kubernetes(anyhow::anyhow!(
                    "GET pods in {namespace}: {status} {body}"
                )));
            }
            out.extend(
                body["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|pod| Sandbox::of_pod(pod, self.config.port)),
            );
        }
        Ok(out)
    }

    /// Starts a sandbox for `request` on behalf of `owner`.
    pub async fn create(
        &self,
        request: &SandboxRequest,
        owner: &str,
        is_operator: bool,
        warm_image_label: Option<&str>,
    ) -> Result<Sandbox, SandboxError> {
        self.create_with_options(request, owner, is_operator, warm_image_label, None)
            .await
    }

    /// Starts a server-internal sandbox (for example a GitHub native CI job)
    /// with validated image override, server-managed secrets, and read-only
    /// mounted files excluded from `container["env"]`.
    pub async fn create_internal(
        &self,
        request: &SandboxRequest,
        owner: &str,
        is_operator: bool,
        warm_image_label: Option<&str>,
        options: &InternalCreateOptions,
    ) -> Result<Sandbox, SandboxError> {
        self.create_with_options(request, owner, is_operator, warm_image_label, Some(options))
            .await
    }

    async fn create_with_options(
        &self,
        request: &SandboxRequest,
        owner: &str,
        is_operator: bool,
        warm_image_label: Option<&str>,
        internal: Option<&InternalCreateOptions>,
    ) -> Result<Sandbox, SandboxError> {
        if let Some(why) = request.invalid() {
            let err = SandboxError::Invalid(why);
            self.record_rejection(&err);
            return Err(err);
        }
        let pool = match self.config.resolve_pool(request, owner, is_operator) {
            Ok(pool) => pool,
            Err(err) => {
                self.record_rejection(&err);
                return Err(err);
            }
        };
        if let Some(options) = internal {
            if let Err(err) = validate_internal_options(options, request, pool.map(|(_, p)| p)) {
                self.record_rejection(&err);
                return Err(err);
            }
        }
        let template_path = pool
            .and_then(|(_, p)| p.template.as_deref())
            .unwrap_or(&self.config.template);
        let target_namespace = self.config.pool_namespace(pool.map(|(_, p)| p));
        let template =
            rbe_kube::read_pod_template(template_path).map_err(SandboxError::Kubernetes)?;
        if let Err(err) = request.validate_against_template(&template) {
            self.record_rejection(&err);
            return Err(err);
        }
        let _one_at_a_time = self.creating.lock().await;
        let mut existing = self.all(None, None).await?;
        self.report_active(&existing);
        if let Some(exceeded) = self.config.quotas.check_with_pools(
            self.config.max,
            &self.config.pools,
            &existing,
            owner,
            request.command.is_some(),
            pool.map(|(name, _)| name),
        ) {
            let err = SandboxError::Full(exceeded);
            self.record_rejection(&err);
            return Err(err);
        }
        let pod_name = generate_pod_name();
        let secret_name = secret_name_for(&pod_name);
        let system_secrets = internal.map(|o| &o.system_secrets);
        let mounted_files = internal.map(|o| &o.mounted_files);
        let has_secret_object = !request.secrets.is_empty()
            || system_secrets.is_some_and(|s| !s.is_empty())
            || mounted_files.is_some_and(|f| !f.is_empty());
        if has_secret_object {
            let secret = secret_for_entries(
                target_namespace,
                &pod_name,
                &request.secrets,
                system_secrets,
                mounted_files,
            );
            let (status, _) = self
                .kube
                .call(
                    Method::POST,
                    &self.secrets_path_in(target_namespace),
                    Some(("application/json", secret)),
                )
                .await
                .map_err(SandboxError::Kubernetes)?;
            if status != StatusCode::CREATED {
                return Err(SandboxError::Kubernetes(anyhow::anyhow!(
                    "POST secret {target_namespace}/{secret_name}: {status}"
                )));
            }
        }
        let pod = self.config.pod_for(
            &template,
            request,
            owner,
            PodOptions {
                pod_name: Some(&pod_name),
                pool,
                warm_image_label,
                image: internal.and_then(|o| o.image.as_deref()),
                system_env: internal.map(|o| &o.system_env),
                system_secrets,
                mounted_files,
                mount_dir: internal.and_then(|o| o.mount_dir.as_deref()),
            },
            Utc::now(),
        );
        let post_pod = self
            .kube
            .call(
                Method::POST,
                &self.pods_path_in(target_namespace),
                Some(("application/json", pod)),
            )
            .await;
        let body = match post_pod {
            Ok((StatusCode::CREATED, body)) => body,
            Ok((status, body)) => {
                if has_secret_object {
                    self.delete_secret_best_effort(target_namespace, &secret_name)
                        .await;
                }
                return Err(SandboxError::Kubernetes(anyhow::anyhow!(
                    "POST pod {target_namespace}/{pod_name}: {status} {body}"
                )));
            }
            Err(e) => {
                if has_secret_object {
                    self.delete_secret_best_effort(target_namespace, &secret_name)
                        .await;
                }
                return Err(SandboxError::Kubernetes(e));
            }
        };
        if has_secret_object {
            let Some(pod_uid) = body["metadata"]["uid"]
                .as_str()
                .filter(|uid| !uid.is_empty())
            else {
                self.delete_pod_best_effort(target_namespace, &pod_name)
                    .await;
                self.delete_secret_best_effort(target_namespace, &secret_name)
                    .await;
                return Err(SandboxError::Kubernetes(anyhow::anyhow!(
                    "POST pod {target_namespace}/{pod_name}: response missing metadata.uid"
                )));
            };
            let owner_patch = json!({
                "metadata": {
                    "ownerReferences": [{
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "name": pod_name,
                        "uid": pod_uid,
                        "controller": true,
                        "blockOwnerDeletion": false,
                    }]
                }
            });
            let patch_result = self
                .kube
                .call(
                    Method::PATCH,
                    &format!("{}/{secret_name}", self.secrets_path_in(target_namespace)),
                    Some(("application/merge-patch+json", owner_patch)),
                )
                .await;
            match patch_result {
                Ok((status, _)) if status.is_success() => {}
                Ok((status, _)) => {
                    self.delete_pod_best_effort(target_namespace, &pod_name)
                        .await;
                    self.delete_secret_best_effort(target_namespace, &secret_name)
                        .await;
                    return Err(SandboxError::Kubernetes(anyhow::anyhow!(
                        "PATCH secret {target_namespace}/{secret_name} ownerReferences: {status}"
                    )));
                }
                Err(e) => {
                    self.delete_pod_best_effort(target_namespace, &pod_name)
                        .await;
                    self.delete_secret_best_effort(target_namespace, &secret_name)
                        .await;
                    return Err(SandboxError::Kubernetes(e));
                }
            }
        }
        let sandbox = Sandbox::of_pod(&body, self.config.port);
        if let Some(metrics) = &self.metrics {
            let mode = if sandbox.run { "run" } else { "agent" };
            let pool_label = sandbox.pool.as_deref().unwrap_or("none");
            metrics.record_sandbox_creation(mode, pool_label);
        }
        existing.push(sandbox.clone());
        self.report_active(&existing);
        info!(
            "sandbox {target_namespace}/{} for {owner}: {} at {} (run {})",
            sandbox.id, request.job, request.git_ref, request.run_id
        );
        Ok(sandbox)
    }

    async fn delete_pod_best_effort(&self, namespace: &str, pod_name: &str) {
        match self
            .kube
            .call(
                Method::DELETE,
                &format!("{}/{pod_name}", self.pods_path_in(namespace)),
                None,
            )
            .await
        {
            Ok((status, _)) if status.is_success() || status == StatusCode::NOT_FOUND => {}
            Ok((status, _)) => {
                warn!("sandbox {namespace}/{pod_name}: rollback DELETE pod: {status}")
            }
            Err(e) => warn!("sandbox {namespace}/{pod_name}: rollback DELETE pod: {e:#}"),
        }
    }

    async fn delete_secret_best_effort(&self, namespace: &str, secret_name: &str) {
        match self
            .kube
            .call(
                Method::DELETE,
                &format!("{}/{secret_name}", self.secrets_path_in(namespace)),
                None,
            )
            .await
        {
            Ok((status, _)) if status.is_success() || status == StatusCode::NOT_FOUND => {}
            Ok((status, _)) => {
                warn!("sandbox secret {namespace}/{secret_name}: DELETE: {status}")
            }
            Err(e) => warn!("sandbox secret {namespace}/{secret_name}: DELETE: {e:#}"),
        }
    }

    /// The sandbox `id`; any other pod, or one `reach` does not cover, is
    /// [`SandboxError::NotFound`], so another owner's cannot be told from a
    /// missing one.
    pub async fn get(&self, id: &str, reach: Reach<'_>) -> Result<Sandbox, SandboxError> {
        let (_, pod) = self.pod(id, reach).await?;
        Ok(Sandbox::of_pod(&pod, self.config.port))
    }

    async fn pod(&self, id: &str, reach: Reach<'_>) -> Result<(String, Value), SandboxError> {
        let (namespace, pod) = self.any_pod(id).await?;
        if !reach.reaches(&Sandbox::of_pod(&pod, self.config.port)) {
            return Err(SandboxError::NotFound);
        }
        Ok((namespace, pod))
    }

    async fn any_pod(&self, id: &str) -> Result<(String, Value), SandboxError> {
        if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
            return Err(SandboxError::NotFound);
        }
        for namespace in self.config.namespaces() {
            let (status, pod) = self
                .kube
                .call(
                    Method::GET,
                    &format!("{}/{id}", self.pods_path_in(namespace)),
                    None,
                )
                .await
                .map_err(SandboxError::Kubernetes)?;
            match status {
                StatusCode::OK if pod["metadata"]["labels"][COMPONENT_LABEL] == COMPONENT => {
                    return Ok((namespace.to_string(), pod));
                }
                StatusCode::OK | StatusCode::NOT_FOUND => continue,
                _ => {
                    return Err(SandboxError::Kubernetes(anyhow::anyhow!(
                        "GET pod {namespace}/{id}: {status} {pod}"
                    )));
                }
            }
        }
        Err(SandboxError::NotFound)
    }

    /// The output of the sandbox `id`'s container, its first
    /// [`LOG_LIMIT_BYTES`] at most, while its pod exists.
    pub async fn log(&self, id: &str, reach: Reach<'_>) -> Result<String, SandboxError> {
        let chunk = self.log_chunk(id, 0, false, reach).await?;
        Ok(String::from_utf8_lossy(&chunk.content).into_owned())
    }

    /// Captures up to the last `max_bytes` of the sandbox `id`'s container log
    /// using Kubernetes `tailLines` and a bounded streaming ring buffer so
    /// arbitrarily large container logs are never buffered wholesale in memory.
    /// Returns empty bytes when `max_bytes == 0` or the container has not
    /// started yet.
    pub async fn log_tail(
        &self,
        id: &str,
        max_bytes: usize,
        reach: Reach<'_>,
    ) -> Result<Bytes, SandboxError> {
        if max_bytes == 0 {
            return Ok(Bytes::new());
        }
        let (namespace, pod) = self.pod(id, reach).await?;
        let sandbox = Sandbox::of_pod(&pod, self.config.port);
        if is_pending_unstarted(&pod, &sandbox) {
            return Ok(Bytes::new());
        }
        let container = pod["spec"]["containers"][0]["name"]
            .as_str()
            .unwrap_or_default();
        let tail_lines = (max_bytes / 16).clamp(LOG_TAIL_MIN_LINES, LOG_TAIL_MAX_LINES);
        let path = format!(
            "{}/{id}/log?container={container}&tailLines={tail_lines}",
            self.pods_path_in(&namespace)
        );
        let response = self
            .kube
            .stream_text(&path)
            .await
            .map_err(SandboxError::Kubernetes)?;
        let status = response.status();
        match status {
            StatusCode::OK => {
                let mut stream = response.bytes_stream();
                let mut ring = VecDeque::with_capacity(max_bytes.min(256 * 1024));
                let mut total_read = 0usize;
                let stream_cap = max_bytes.max(LOG_TAIL_MAX_STREAM_BYTES);
                while let Some(chunk) = stream.next().await {
                    let chunk =
                        chunk.map_err(|err| SandboxError::Kubernetes(anyhow::Error::from(err)))?;
                    if chunk.is_empty() {
                        continue;
                    }
                    let remaining = stream_cap.saturating_sub(total_read);
                    if remaining == 0 {
                        break;
                    }
                    let slice = if chunk.len() > remaining {
                        &chunk[..remaining]
                    } else {
                        &chunk[..]
                    };
                    push_tail_bytes(&mut ring, slice, max_bytes);
                    total_read = total_read.saturating_add(slice.len());
                    if total_read >= stream_cap {
                        break;
                    }
                }
                let (head, tail) = ring.as_slices();
                let mut out = Vec::with_capacity(ring.len());
                out.extend_from_slice(head);
                out.extend_from_slice(tail);
                Ok(Bytes::from(out))
            }
            StatusCode::BAD_REQUEST => {
                let text = response.text().await.unwrap_or_default();
                if sandbox.state == SandboxState::Pending || is_waiting_to_start(&text) {
                    Ok(Bytes::new())
                } else {
                    Err(SandboxError::Kubernetes(anyhow::anyhow!(
                        "GET pod {namespace}/{id} log tail: {status} {text}"
                    )))
                }
            }
            StatusCode::NOT_FOUND => Err(SandboxError::NotFound),
            _ => {
                let text = response.text().await.unwrap_or_default();
                Err(SandboxError::Kubernetes(anyhow::anyhow!(
                    "GET pod {namespace}/{id} log tail: {status} {text}"
                )))
            }
        }
    }

    /// Snapshot or incremental slice of the sandbox `id`'s container log
    /// starting at byte `offset` over the first [`LOG_LIMIT_BYTES`] bytes.
    pub async fn log_chunk(
        &self,
        id: &str,
        offset: u64,
        timestamps: bool,
        reach: Reach<'_>,
    ) -> Result<LogChunk, SandboxError> {
        let (namespace, pod) = self.pod(id, reach).await?;
        let sandbox = Sandbox::of_pod(&pod, self.config.port);
        if is_pending_unstarted(&pod, &sandbox) {
            return Ok(LogChunk {
                content: Bytes::new(),
                next_offset: 0,
                truncated: offset > 0,
                state: sandbox.state,
            });
        }
        let container = pod["spec"]["containers"][0]["name"]
            .as_str()
            .unwrap_or_default();
        let mut path = format!(
            "{}/{id}/log?container={container}&limitBytes={LOG_LIMIT_BYTES}",
            self.pods_path_in(&namespace)
        );
        if timestamps {
            path.push_str("&timestamps=true");
        }
        let (status, body) = self
            .kube
            .bytes(&path)
            .await
            .map_err(SandboxError::Kubernetes)?;
        match status {
            StatusCode::OK => Ok(slice_log(body, offset, LOG_LIMIT_BYTES, sandbox.state)),
            StatusCode::BAD_REQUEST => {
                let text = String::from_utf8_lossy(&body);
                if sandbox.state == SandboxState::Pending || is_waiting_to_start(&text) {
                    Ok(LogChunk {
                        content: Bytes::new(),
                        next_offset: 0,
                        truncated: offset > 0,
                        state: sandbox.state,
                    })
                } else {
                    Err(SandboxError::Kubernetes(anyhow::anyhow!(
                        "GET pod {namespace}/{id} log: {status} {text}"
                    )))
                }
            }
            StatusCode::NOT_FOUND => Err(SandboxError::NotFound),
            _ => Err(SandboxError::Kubernetes(anyhow::anyhow!(
                "GET pod {namespace}/{id} log: {status} {}",
                String::from_utf8_lossy(&body)
            ))),
        }
    }

    /// Streams the output of the sandbox `id`'s container live (`follow=true`,
    /// without `limitBytes`). Returns [`SandboxError::NotStarted`] while the
    /// container has not started yet.
    pub async fn follow_log(
        &self,
        id: &str,
        options: &LogFollow,
        reach: Reach<'_>,
    ) -> Result<LogStream, SandboxError> {
        let since_time = match &options.since_time {
            Some(raw) => Some(
                DateTime::parse_from_rfc3339(raw)
                    .map(|at| {
                        at.with_timezone(&Utc)
                            .to_rfc3339_opts(SecondsFormat::AutoSi, true)
                    })
                    .map_err(|_| SandboxError::Invalid("since_time must be RFC 3339"))?,
            ),
            None => None,
        };
        let (namespace, pod) = self.pod(id, reach).await?;
        let sandbox = Sandbox::of_pod(&pod, self.config.port);
        if is_pending_unstarted(&pod, &sandbox) {
            return Err(SandboxError::NotStarted(sandbox.state));
        }
        let container = pod["spec"]["containers"][0]["name"]
            .as_str()
            .unwrap_or_default();
        let mut path = format!(
            "{}/{id}/log?container={container}&follow=true",
            self.pods_path_in(&namespace)
        );
        if options.timestamps {
            path.push_str("&timestamps=true");
        }
        if let Some(since) = since_time {
            path.push_str("&sinceTime=");
            path.push_str(&encode_query_component(&since));
        }
        let response = self
            .kube
            .stream_text(&path)
            .await
            .map_err(SandboxError::Kubernetes)?;
        let status = response.status();
        match status {
            StatusCode::OK => Ok(Box::pin(response.bytes_stream())),
            StatusCode::BAD_REQUEST => {
                let text = response.text().await.unwrap_or_default();
                if sandbox.state == SandboxState::Pending || is_waiting_to_start(&text) {
                    Err(SandboxError::NotStarted(sandbox.state))
                } else {
                    Err(SandboxError::Kubernetes(anyhow::anyhow!(
                        "GET pod {namespace}/{id} log stream: {status} {text}"
                    )))
                }
            }
            StatusCode::NOT_FOUND => Err(SandboxError::NotFound),
            _ => {
                let text = response.text().await.unwrap_or_default();
                Err(SandboxError::Kubernetes(anyhow::anyhow!(
                    "GET pod {namespace}/{id} log stream: {status} {text}"
                )))
            }
        }
    }

    /// Deletes the sandbox `id` for its caller: the pod says so first, as it
    /// stays a while and its caller must tell this from an eviction. A pod
    /// that cannot be marked is deleted all the same.
    pub async fn delete(&self, id: &str, reach: Reach<'_>) -> Result<(), SandboxError> {
        let (namespace, _) = self.pod(id, reach).await?;
        let patch =
            json!({"metadata": {"annotations": {CANCELLED_ANNOTATION: Utc::now().to_rfc3339()}}});
        match self
            .kube
            .call(
                Method::PATCH,
                &format!("{}/{id}", self.pods_path_in(&namespace)),
                Some(("application/merge-patch+json", patch)),
            )
            .await
        {
            Ok((status, _)) if status.is_success() || status == StatusCode::NOT_FOUND => {}
            Ok((status, body)) => {
                warn!("sandbox {namespace}/{id}: marking it cancelled: {status} {body}")
            }
            Err(e) => warn!("sandbox {namespace}/{id}: marking it cancelled: {e:#}"),
        }
        self.remove_in(&namespace, id).await
    }

    /// Deletes the pod `id`, only if it is a sandbox, and cleans up its
    /// deterministic ephemeral secret if one existed.
    async fn remove(&self, id: &str) -> Result<(), SandboxError> {
        let (namespace, _) = self.any_pod(id).await?;
        self.remove_in(&namespace, id).await
    }

    async fn remove_in(&self, namespace: &str, id: &str) -> Result<(), SandboxError> {
        let (status, body) = self
            .kube
            .call(
                Method::DELETE,
                &format!("{}/{id}", self.pods_path_in(namespace)),
                None,
            )
            .await
            .map_err(SandboxError::Kubernetes)?;
        match status {
            StatusCode::OK | StatusCode::ACCEPTED => {
                self.delete_secret_best_effort(namespace, &secret_name_for(id))
                    .await;
                Ok(())
            }
            StatusCode::NOT_FOUND => Err(SandboxError::NotFound),
            _ => Err(SandboxError::Kubernetes(anyhow::anyhow!(
                "DELETE pod {namespace}/{id}: {status} {body}"
            ))),
        }
    }
}

fn is_pending_unstarted(pod: &Value, sandbox: &Sandbox) -> bool {
    pod["status"]["phase"] == "Pending"
        && sandbox.started_at.is_none()
        && sandbox.finished_at.is_none()
}

fn is_waiting_to_start(body: &str) -> bool {
    let lower = body.to_ascii_lowercase();
    lower.contains("waiting to start")
        || lower.contains("containercreating")
        || lower.contains("podinitializing")
}

fn push_tail_bytes(buf: &mut VecDeque<u8>, chunk: &[u8], max_bytes: usize) {
    if max_bytes == 0 || chunk.is_empty() {
        return;
    }
    if chunk.len() >= max_bytes {
        buf.clear();
        buf.extend(&chunk[chunk.len() - max_bytes..]);
        return;
    }
    let overflow = buf
        .len()
        .saturating_add(chunk.len())
        .saturating_sub(max_bytes);
    if overflow > 0 {
        buf.drain(..overflow);
    }
    buf.extend(chunk);
}

fn slice_log(body: Bytes, offset: u64, limit_bytes: u64, state: SandboxState) -> LogChunk {
    let len = body.len() as u64;
    let hit_limit = len >= limit_bytes;
    if offset > len {
        return LogChunk {
            content: Bytes::new(),
            next_offset: len,
            truncated: true,
            state,
        };
    }
    LogChunk {
        content: body.slice(offset as usize..),
        next_offset: len,
        truncated: hit_limit,
        state,
    }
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

/// Deletes the sandboxes that stopped, every minute while this replica
/// leads.
pub async fn reap(sandboxes: std::sync::Arc<Sandboxes>, role: Role) {
    let mut interval = tokio::time::interval(Duration::from_secs(60));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        if !role.is_leader() {
            continue;
        }
        let now = Utc::now();
        let retention = sandboxes.config.run_retention;
        let all = match sandboxes.list(None, None, Reach::Everyone).await {
            Ok(all) => all,
            Err(e) => {
                warn!("sandboxes: {e:?}");
                continue;
            }
        };
        sandboxes.report_active(&all);
        for sandbox in all.into_iter().filter(|s| s.reapable(now, retention)) {
            match sandboxes.remove(&sandbox.id).await {
                Ok(()) => info!(
                    "sandbox {} stopped ({}): deleted",
                    sandbox.id,
                    sandbox.reason.as_deref().unwrap_or("finished")
                ),
                Err(e) => warn!("sandbox {}: {e:?}", sandbox.id),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake;

    fn config() -> SandboxConfig {
        SandboxConfig {
            namespace: "gitlab".into(),
            template: PathBuf::new(),
            max: 2,
            default_ttl: Duration::from_secs(3600),
            max_ttl: Duration::from_secs(4 * 3600),
            port: 4096,
            run_retention: Duration::from_secs(600),
            open: false,
            pools: BTreeMap::new(),
            quotas: SandboxQuotas::default(),
        }
    }

    fn request() -> SandboxRequest {
        SandboxRequest {
            job: "quality:build".into(),
            repo: "https://git.example.com/acme/monorepo".into(),
            git_ref: "coder/RH-26".into(),
            run_id: "run-42".into(),
            ttl_secs: None,
            command: None,
            git_url: None,
            pool: None,
            resources: None,
            env: BTreeMap::new(),
            secrets: BTreeMap::new(),
        }
    }

    fn template() -> Value {
        json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"labels": {"app": "ferris-sandbox"}},
            "spec": {
                "initContainers": [{"name": "coder", "image": "coder"}],
                "volumes": [{"name": "coder", "emptyDir": {}}, {"name": "scratch", "emptyDir": {}}],
                "containers": [{
                    "name": "sandbox",
                    "args": ["/bin/bash", "/opt/ferris-sandbox/agent.sh"],
                    "readinessProbe": {"exec": {"command": ["true"]}},
                    "volumeMounts": [{"name": "coder", "mountPath": "/app"}, {"name": "scratch", "mountPath": "/scratch"}],
                    "env": [
                        {"name": "CI_JOB_NAME", "value": "stale"},
                        {"name": "LANG", "value": "C.UTF-8"},
                        {"name": "FERRIS_CI_TOKEN", "value": "sandbox"},
                        {"name": "OPENCODE_SERVER_PASSWORD", "value": "agent-password"},
                        {"name": "VIOLET_API_KEY", "value": "model-key"},
                        {"name": "FERRIS_GIT_USER", "valueFrom": {"secretKeyRef": {"name": "ferris-generation-auth", "key": "username"}}},
                        {"name": "FERRIS_GIT_TOKEN", "valueFrom": {"secretKeyRef": {"name": "ferris-generation-auth", "key": "token"}}}
                    ]
                }]
            }
        })
    }

    #[test]
    fn the_pod_carries_the_request_the_deadline_and_the_template() {
        let now = DateTime::parse_from_rfc3339("2026-11-11T05:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let pod = config().pod_for(
            &template(),
            &request(),
            "keycloak:coder",
            PodOptions::default(),
            now,
        );
        let pod_name = pod["metadata"]["name"].as_str().unwrap();
        assert!(pod_name.starts_with("ferris-sandbox-"), "{pod_name}");
        assert_eq!(pod_name.len(), "ferris-sandbox-".len() + 16);
        assert!(pod["metadata"].get("generateName").is_none());
        assert_eq!(pod["metadata"]["labels"]["app"], "ferris-sandbox");
        assert_eq!(pod["metadata"]["labels"][COMPONENT_LABEL], COMPONENT);
        assert_eq!(pod["metadata"]["labels"][RUN_LABEL], "run-42");
        assert_eq!(
            pod["metadata"]["annotations"][EXPIRES_ANNOTATION],
            "2026-11-11T06:00:00+00:00"
        );
        assert_eq!(
            pod["metadata"]["annotations"][OWNER_ANNOTATION],
            "keycloak:coder"
        );
        assert_eq!(pod["spec"]["activeDeadlineSeconds"], 3600);
        assert_eq!(pod["spec"]["restartPolicy"], "Never");
        let env = pod["spec"]["containers"][0]["env"].as_array().unwrap();
        let value = |name: &str| {
            let values: Vec<_> = env.iter().filter(|e| e["name"] == name).collect();
            assert_eq!(values.len(), 1, "{name} once");
            values[0]["value"].as_str().unwrap().to_string()
        };
        assert_eq!(value("CI_JOB_NAME"), "quality:build");
        assert_eq!(value("JOB_NAME"), "quality:build");
        assert_eq!(
            value("CI_PROJECT_URL"),
            "https://git.example.com/acme/monorepo"
        );
        assert_eq!(value("REPO_URL"), value("CI_PROJECT_URL"));
        assert_eq!(value("FERRIS_SANDBOX_REF"), "coder/RH-26");
        assert_eq!(value("FERRIS_SANDBOX_RUN"), "run-42");
        assert!(env.iter().all(|e| e["name"] != "FERRIS_SANDBOX_GIT_URL"));
        assert_eq!(value("LANG"), "C.UTF-8");
    }

    #[test]
    fn the_ttl_stays_between_a_minute_and_the_maximum() {
        let config = config();
        assert_eq!(config.ttl(None), Duration::from_secs(3600));
        assert_eq!(config.ttl(Some(5)), MIN_TTL);
        assert_eq!(config.ttl(Some(900)), Duration::from_secs(900));
        assert_eq!(config.ttl(Some(99_999)), Duration::from_secs(4 * 3600));
    }

    #[test]
    fn requests_that_would_not_make_a_safe_pod_are_refused() {
        assert_eq!(request().invalid(), None);
        let with = |change: fn(&mut SandboxRequest)| {
            let mut r = request();
            change(&mut r);
            r.invalid()
        };
        assert!(with(|r| r.job.clear()).is_some());
        assert!(with(|r| r.job = "a\nb".into()).is_some());
        assert!(with(|r| r.repo = "http://insecure".into()).is_some());
        assert!(with(|r| r.git_ref = "--upload-pack=x".into()).is_some());
        assert!(with(|r| r.git_ref = "a/../b".into()).is_some());
        assert!(with(|r| r.git_ref = "a;rm".into()).is_some());
        assert!(with(|r| r.run_id = "-run".into()).is_some());
        assert!(with(|r| r.run_id = "x".repeat(64)).is_some());
        assert!(with(|r| r.run_id = "a,b=c".into()).is_some());
        assert_eq!(with(|r| r.git_ref = "3b76a6632".into()), None);
        assert!(with(|r| r.command = Some(vec![])).is_some());
        assert!(with(|r| r.command = Some(vec!["a\0b".into()])).is_some());
        assert!(with(|r| r.command = Some(vec!["x".into(); 65])).is_some());
        assert_eq!(
            with(|r| r.command = Some(vec!["bazel".into(), "aspect".into(), "build".into()])),
            None
        );
    }

    #[test]
    fn a_git_url_is_where_the_pod_fetches_and_repo_stays_the_identity() {
        let mut from_radicle = request();
        from_radicle.git_url =
            Some("git://radicle-ci.radicle.svc.cluster.local/z4B9yQAAPALKvH4CQ7DiQbmbZXXqE".into());
        assert_eq!(from_radicle.invalid(), None);
        let pod = config().pod_for(
            &template(),
            &from_radicle,
            "keycloak:ci",
            PodOptions::default(),
            Utc::now(),
        );
        let env = pod["spec"]["containers"][0]["env"].as_array().unwrap();
        let value = |name: &str| {
            env.iter()
                .find(|e| e["name"] == name)
                .map(|e| e["value"].clone())
        };
        assert_eq!(
            value("FERRIS_SANDBOX_GIT_URL"),
            Some(json!(
                "git://radicle-ci.radicle.svc.cluster.local/z4B9yQAAPALKvH4CQ7DiQbmbZXXqE"
            ))
        );
        assert_eq!(
            value("CI_PROJECT_URL"),
            Some(json!("https://git.example.com/acme/monorepo"))
        );
        for bad in [
            "ssh://host/repo",
            "file:///etc",
            "git://host/a b",
            "--upload-pack=x",
        ] {
            from_radicle.git_url = Some(bad.into());
            assert!(from_radicle.invalid().is_some(), "{bad}");
        }
    }

    #[test]
    fn a_run_execs_its_command_without_the_agent_probe() {
        let now = Utc::now();
        let agent = config().pod_for(
            &template(),
            &request(),
            "keycloak:coder",
            PodOptions::default(),
            now,
        );
        assert_eq!(
            agent["spec"]["containers"][0]["args"],
            json!(["/bin/bash", "/opt/ferris-sandbox/agent.sh"])
        );
        assert!(agent["spec"]["containers"][0]["readinessProbe"].is_object());
        assert!(agent["metadata"]["annotations"][MODE_ANNOTATION].is_null());

        let mut run = request();
        run.command = Some(vec!["bazel".into(), "aspect".into(), "build".into()]);
        let pod = config().pod_for(&template(), &run, "keycloak:ci", PodOptions::default(), now);
        let container = &pod["spec"]["containers"][0];
        assert_eq!(container["args"], json!(["bazel", "aspect", "build"]));
        assert!(container["readinessProbe"].is_null());
        assert_eq!(pod["metadata"]["annotations"][MODE_ANNOTATION], RUN_MODE);
    }

    #[test]
    fn a_run_drops_what_the_templates_annotation_lists() {
        let mut template = template();
        template["metadata"]["annotations"] = json!({
            AGENT_ONLY_ANNOTATION: r#"{"volumes": ["scratch"], "env": ["LANG", "FERRIS_*"]}"#
        });
        let mut run = request();
        run.command = Some(vec!["bazel".into(), "test".into()]);
        let pod = config().pod_for(
            &template,
            &run,
            "keycloak:ci",
            PodOptions::default(),
            Utc::now(),
        );
        let spec = &pod["spec"];
        let names = |list: &Value| -> Vec<String> {
            list.as_array()
                .into_iter()
                .flatten()
                .map(|item| item["name"].as_str().unwrap_or_default().to_string())
                .collect()
        };
        assert_eq!(names(&spec["volumes"]), ["coder"]);
        assert_eq!(names(&spec["containers"][0]["volumeMounts"]), ["coder"]);
        let env = names(&spec["containers"][0]["env"]);
        assert!(!env.contains(&"LANG".to_string()));
        assert!(!env.contains(&"FERRIS_CI_TOKEN".to_string()));
        assert!(env.contains(&"OPENCODE_SERVER_PASSWORD".to_string()));
        assert!(env.contains(&"VIOLET_API_KEY".to_string()));
    }

    #[test]
    fn a_template_without_the_annotation_keeps_the_list_of_before() {
        assert_eq!(
            AgentOnly::of(&template()),
            AgentOnly::before_the_annotation()
        );
        let mut garbled = template();
        garbled["metadata"]["annotations"] = json!({AGENT_ONLY_ANNOTATION: "coder"});
        assert_eq!(AgentOnly::of(&garbled), AgentOnly::before_the_annotation());
    }

    #[test]
    fn a_run_carries_none_of_what_only_the_agent_needs() {
        let names = |list: &Value| -> Vec<String> {
            list.as_array()
                .into_iter()
                .flatten()
                .map(|item| item["name"].as_str().unwrap_or_default().to_string())
                .collect()
        };
        let now = Utc::now();
        let agent = config().pod_for(
            &template(),
            &request(),
            "keycloak:coder",
            PodOptions::default(),
            now,
        );
        assert_eq!(names(&agent["spec"]["initContainers"]), ["coder"]);
        assert!(names(&agent["spec"]["containers"][0]["env"])
            .contains(&"OPENCODE_SERVER_PASSWORD".to_string()));

        let mut run = request();
        run.command = Some(vec!["bazel".into(), "test".into()]);
        let pod = config().pod_for(&template(), &run, "keycloak:ci", PodOptions::default(), now);
        let spec = &pod["spec"];
        assert!(names(&spec["initContainers"]).is_empty());
        assert_eq!(names(&spec["volumes"]), ["scratch"]);
        assert_eq!(names(&spec["containers"][0]["volumeMounts"]), ["scratch"]);
        let env = names(&spec["containers"][0]["env"]);
        assert!(!env.contains(&"OPENCODE_SERVER_PASSWORD".to_string()));
        assert!(!env.contains(&"VIOLET_API_KEY".to_string()));
        assert!(env.contains(&"FERRIS_CI_TOKEN".to_string()));
        assert!(env.contains(&"LANG".to_string()));
    }

    #[test]
    fn a_run_that_fetches_from_its_own_git_url_carries_no_gitlab_credentials() {
        let env = |pod: &Value| -> Vec<String> {
            pod["spec"]["containers"][0]["env"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|e| e["name"].as_str().unwrap_or_default().to_string())
                .collect()
        };
        let has_credentials = |pod: &Value| {
            let names = env(pod);
            GIT_CREDENTIALS
                .iter()
                .all(|name| names.contains(&name.to_string()))
        };
        let now = Utc::now();

        let mut from_radicle = request();
        from_radicle.command = Some(vec!["git".into(), "log".into()]);
        from_radicle.git_url = Some("git://seed.example/z3abc.git".into());
        let run = config().pod_for(
            &template(),
            &from_radicle,
            "keycloak:ferris-ci",
            PodOptions::default(),
            now,
        );
        assert!(GIT_CREDENTIALS
            .iter()
            .all(|name| !env(&run).contains(&name.to_string())));
        assert!(env(&run).contains(&"FERRIS_SANDBOX_GIT_URL".to_string()));
        assert!(env(&run).contains(&"FERRIS_CI_TOKEN".to_string()));

        let mut from_gitlab = request();
        from_gitlab.command = Some(vec!["git".into(), "log".into()]);
        let run = config().pod_for(
            &template(),
            &from_gitlab,
            "keycloak:ci",
            PodOptions::default(),
            now,
        );
        assert!(
            has_credentials(&run),
            "a fetch from CI_PROJECT_URL needs them"
        );

        let mut agent_request = from_radicle.clone();
        agent_request.command = None;
        let agent = config().pod_for(
            &template(),
            &agent_request,
            "keycloak:coder",
            PodOptions::default(),
            now,
        );
        assert!(has_credentials(&agent), "an agent fetches with them");
    }

    #[test]
    fn a_run_goes_to_the_ci_nodes_as_a_ci_job_pod_and_an_agent_stays() {
        let env = |key: &str| {
            match key {
                "FERRIS_SANDBOX_RUN_NODE_SELECTOR" => {
                    Some("workload=ci-ephemeral, kubernetes.io/arch=arm64")
                }
                "FERRIS_SANDBOX_RUN_TOLERATIONS" => Some("ci-ephemeral"),
                "FERRIS_SANDBOX_RUN_LABELS" => Some("app=gitlab-ci-ephemeral-job"),
                "FERRIS_SANDBOX_RUN_CPU" => Some("4"),
                "FERRIS_SANDBOX_RUN_MEMORY" => Some("9Gi"),
                _ => None,
            }
            .map(String::from)
        };
        let placed = SandboxConfig {
            pools: load_pools_from_env(env).unwrap(),
            ..config()
        };
        let now = Utc::now();
        let mut run = request();
        run.command = Some(vec!["git".into(), "log".into(), "-1".into()]);

        let pool = placed
            .resolve_pool(&run, "keycloak:ferris-ci", false)
            .unwrap();
        let pod = placed.pod_for(
            &template(),
            &run,
            "keycloak:ferris-ci",
            PodOptions {
                pool,
                ..PodOptions::default()
            },
            now,
        );
        assert_eq!(
            pod["spec"]["nodeSelector"],
            json!({"workload": "ci-ephemeral", "kubernetes.io/arch": "arm64"})
        );
        assert_eq!(
            pod["spec"]["tolerations"],
            json!([{"key": "ci-ephemeral", "operator": "Exists", "effect": "NoSchedule"}])
        );
        assert_eq!(pod["metadata"]["labels"]["app"], "gitlab-ci-ephemeral-job");
        assert_eq!(pod["metadata"]["labels"][RUN_LABEL], run.run_id.as_str());
        assert_eq!(pod["metadata"]["labels"][POOL_LABEL], DEFAULT_POOL);
        assert_eq!(
            pod["spec"]["containers"][0]["resources"]["requests"]["cpu"],
            "4"
        );
        assert_eq!(
            pod["spec"]["containers"][0]["resources"]["requests"]["memory"],
            "9Gi"
        );
        assert_eq!(
            Sandbox::of_pod(&pod, 4096).pool.as_deref(),
            Some(DEFAULT_POOL)
        );

        let agent = placed.pod_for(
            &template(),
            &request(),
            "keycloak:coder",
            PodOptions::default(),
            now,
        );
        assert_eq!(
            agent["spec"]["nodeSelector"],
            template()["spec"]["nodeSelector"]
        );
        assert_eq!(
            agent["metadata"]["labels"]["app"],
            template()["metadata"]["labels"]["app"]
        );
        assert_eq!(Sandbox::of_pod(&agent, 4096).pool, None);

        assert!(load_pools_from_env(|_| None).unwrap().is_empty());
    }

    #[test]
    fn warm_image_label_adds_soft_node_affinity_after_run_placement_and_preserves_agent_affinity() {
        let env = |key: &str| {
            match key {
                "FERRIS_SANDBOX_RUN_NODE_SELECTOR" => Some("workload=ci-ephemeral"),
                _ => None,
            }
            .map(String::from)
        };
        let placed = SandboxConfig {
            pools: load_pools_from_env(env).unwrap(),
            ..config()
        };
        let mut tmpl = template();
        tmpl["spec"]["affinity"] = json!({
            "podAntiAffinity": {
                "preferredDuringSchedulingIgnoredDuringExecution": [{
                    "weight": 50,
                    "podAffinityTerm": {
                        "topologyKey": "kubernetes.io/hostname"
                    }
                }]
            },
            "nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {
                    "nodeSelectorTerms": [{
                        "matchExpressions": [{
                            "key": "pool",
                            "operator": "In",
                            "values": ["agents"]
                        }]
                    }]
                },
                "preferredDuringSchedulingIgnoredDuringExecution": [{
                    "weight": 25,
                    "preference": {
                        "matchExpressions": [{
                            "key": "zone",
                            "operator": "In",
                            "values": ["a"]
                        }]
                    }
                }]
            }
        });
        let warm_label = rbe_core::warm_protocol::warm_image_label("warm/bf531904c04aed98/42");
        let now = Utc::now();
        let mut run = request();
        run.command = Some(vec!["bazel".into(), "test".into()]);
        let pool = placed.resolve_pool(&run, "keycloak:ci", false).unwrap();

        let run_without_warm = placed.pod_for(
            &tmpl,
            &run,
            "keycloak:ci",
            PodOptions {
                pool,
                ..PodOptions::default()
            },
            now,
        );
        assert!(run_without_warm["spec"].get("affinity").is_none());

        let run_with_warm = placed.pod_for(
            &tmpl,
            &run,
            "keycloak:ci",
            PodOptions {
                pool,
                warm_image_label: Some(&warm_label),
                ..PodOptions::default()
            },
            now,
        );
        assert!(run_with_warm["spec"]["affinity"]
            .get("podAntiAffinity")
            .is_none());
        assert!(run_with_warm["spec"]["affinity"]["nodeAffinity"]
            .get("requiredDuringSchedulingIgnoredDuringExecution")
            .is_none());
        assert_eq!(
            run_with_warm["spec"]["affinity"]["nodeAffinity"]
                ["preferredDuringSchedulingIgnoredDuringExecution"],
            json!([{
                "weight": 100,
                "preference": {
                    "matchExpressions": [{
                        "key": warm_label,
                        "operator": "In",
                        "values": ["1"]
                    }]
                }
            }])
        );

        let agent_with_warm = placed.pod_for(
            &tmpl,
            &request(),
            "keycloak:coder",
            PodOptions {
                warm_image_label: Some(&warm_label),
                ..PodOptions::default()
            },
            now,
        );
        assert_eq!(
            agent_with_warm["spec"]["affinity"]["podAntiAffinity"],
            tmpl["spec"]["affinity"]["podAntiAffinity"]
        );
        assert_eq!(
            agent_with_warm["spec"]["affinity"]["nodeAffinity"]
                ["requiredDuringSchedulingIgnoredDuringExecution"],
            tmpl["spec"]["affinity"]["nodeAffinity"]
                ["requiredDuringSchedulingIgnoredDuringExecution"]
        );
        let preferred = agent_with_warm["spec"]["affinity"]["nodeAffinity"]
            ["preferredDuringSchedulingIgnoredDuringExecution"]
            .as_array()
            .unwrap();
        assert_eq!(preferred.len(), 2);
        assert_eq!(preferred[0]["weight"], 25);
        assert_eq!(preferred[1]["weight"], 100);
        assert_eq!(
            preferred[1]["preference"]["matchExpressions"][0]["key"],
            warm_label
        );
    }

    #[test]
    fn k8s_quantity_parsers_accept_valid_and_reject_invalid_values() {
        assert_eq!(parse_cpu_millis("500m"), Some(500));
        assert_eq!(parse_cpu_millis("1"), Some(1000));
        assert_eq!(parse_cpu_millis("4"), Some(4000));
        assert_eq!(parse_cpu_millis("0.5"), Some(500));
        assert_eq!(parse_cpu_millis("1.25"), Some(1250));
        assert_eq!(parse_cpu_millis("0.001"), Some(1));
        for bad in ["", "0", "0m", "-1", "1.5m", "1.", ".5", "1.0001", "2cores"] {
            assert_eq!(parse_cpu_millis(bad), None, "{bad}");
        }

        assert_eq!(parse_memory_bytes("1024"), Some(1024));
        assert_eq!(parse_memory_bytes("512Ki"), Some(512 * 1024));
        assert_eq!(parse_memory_bytes("256Mi"), Some(256 * 1024 * 1024));
        assert_eq!(parse_memory_bytes("9Gi"), Some(9 * 1024 * 1024 * 1024));
        assert_eq!(
            parse_memory_bytes("1.5Gi"),
            Some(1024 * 1024 * 1024 + 512 * 1024 * 1024)
        );
        assert_eq!(parse_memory_bytes("2G"), Some(2_000_000_000));
        assert_eq!(parse_memory_bytes("500M"), Some(500_000_000));
        assert_eq!(parse_memory_bytes("1.0001k"), Some(1001));
        for bad in [
            "",
            "0",
            "0Gi",
            "-2Gi",
            "100m",
            "1.5",
            "1.Gi",
            "9999999999Ei",
        ] {
            assert_eq!(parse_memory_bytes(bad), None, "{bad}");
        }
    }

    #[test]
    fn named_pools_load_from_json_file_and_validate_bounds_and_acls() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("pools.json");
        std::fs::write(
            &file,
            serde_json::to_vec(&json!({
                "large": {
                    "node_selector": {"workload": "ci-large"},
                    "tolerations": ["ci-large"],
                    "cpu_request": "4",
                    "cpu_limit": "16",
                    "memory_request": "16Gi",
                    "memory_limit": "32Gi",
                    "allowed_owners": ["*"]
                },
                "protected": {
                    "node_selector": {"workload": "ci-protected"},
                    "cpu_request": "2",
                    "memory_request": "4Gi",
                    "allowed_owners": ["keycloak:release"]
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let env = |key: &str| match key {
            "FERRIS_SANDBOX_POOLS" => Some(file.display().to_string()),
            "FERRIS_SANDBOX_RUN_NODE_SELECTOR" => Some("workload=ci-ephemeral".into()),
            "FERRIS_SANDBOX_RUN_CPU" => Some("2".into()),
            "FERRIS_SANDBOX_RUN_MEMORY" => Some("8Gi".into()),
            _ => None,
        };
        let cfg = SandboxConfig {
            pools: load_pools_from_env(env).unwrap(),
            ..config()
        };
        assert_eq!(cfg.pools.len(), 3);

        let mut agent_pool = request();
        agent_pool.pool = Some("large".into());
        assert!(agent_pool.invalid().is_some());
        assert!(matches!(
            cfg.resolve_pool(&agent_pool, "keycloak:dev", false),
            Err(SandboxError::Invalid(_))
        ));

        let mut run_unknown = request();
        run_unknown.command = Some(vec!["bazel".into(), "test".into()]);
        run_unknown.pool = Some("missing".into());
        assert!(matches!(
            cfg.resolve_pool(&run_unknown, "keycloak:dev", false),
            Err(SandboxError::Invalid(_))
        ));

        let mut run_protected = request();
        run_protected.command = Some(vec!["bazel".into(), "run".into()]);
        run_protected.pool = Some("protected".into());
        assert!(matches!(
            cfg.resolve_pool(&run_protected, "keycloak:dev", false),
            Err(SandboxError::Forbidden(_))
        ));
        assert!(cfg
            .resolve_pool(&run_protected, "keycloak:release", false)
            .is_ok());
        assert!(cfg
            .resolve_pool(&run_protected, "keycloak:ops", true)
            .is_ok());

        let mut run_large = request();
        run_large.command = Some(vec!["bazel".into(), "test".into()]);
        run_large.pool = Some("large".into());
        run_large.resources = Some(SandboxResources {
            cpu: Some("12".into()),
            memory: Some("24Gi".into()),
        });
        let resolved = cfg.resolve_pool(&run_large, "keycloak:dev", false).unwrap();
        let pod = cfg.pod_for(
            &template(),
            &run_large,
            "keycloak:dev",
            PodOptions {
                pool: resolved,
                ..PodOptions::default()
            },
            Utc::now(),
        );
        assert_eq!(pod["metadata"]["labels"][POOL_LABEL], "large");
        assert_eq!(
            pod["spec"]["containers"][0]["resources"],
            json!({
                "requests": {"cpu": "12", "memory": "24Gi"},
                "limits": {"cpu": "16", "memory": "32Gi"}
            })
        );

        run_large.resources = Some(SandboxResources {
            cpu: Some("16.5".into()),
            memory: None,
        });
        assert!(matches!(
            cfg.resolve_pool(&run_large, "keycloak:dev", false),
            Err(SandboxError::Invalid(_))
        ));

        let bad_bounds = load_pools_from_env(|key| match key {
            "FERRIS_SANDBOX_POOLS" => {
                Some(r#"{"bad": {"cpu_request": "8", "cpu_limit": "4"}}"#.into())
            }
            _ => None,
        });
        assert!(bad_bounds.is_err());

        let unknown_field = load_pools_from_env(|key| match key {
            "FERRIS_SANDBOX_POOLS" => {
                Some(r#"{"protected": {"allowedOwners": ["keycloak:release"]}}"#.into())
            }
            _ => None,
        });
        assert!(unknown_field.is_err());

        let spoofing_labels = SandboxConfig {
            pools: load_pools_from_env(|key| match key {
                "FERRIS_SANDBOX_POOLS" => Some(
                    r#"{"large": {"labels": {"ferrisrbe.dev/pool": "other", "ferrisrbe.dev/run": "spoofed", "app": "ci"}}}"#
                        .into(),
                ),
                _ => None,
            })
            .unwrap(),
            ..config()
        };
        let mut spoof_run = request();
        spoof_run.command = Some(vec!["bazel".into(), "test".into()]);
        spoof_run.pool = Some("large".into());
        let spoof_pool = spoofing_labels
            .resolve_pool(&spoof_run, "keycloak:dev", false)
            .unwrap();
        let spoof_pod = spoofing_labels.pod_for(
            &template(),
            &spoof_run,
            "keycloak:dev",
            PodOptions {
                pool: spoof_pool,
                ..PodOptions::default()
            },
            Utc::now(),
        );
        assert_eq!(spoof_pod["metadata"]["labels"][POOL_LABEL], "large");
        assert_eq!(spoof_pod["metadata"]["labels"][RUN_LABEL], "run-42");
        assert_eq!(spoof_pod["metadata"]["labels"][COMPONENT_LABEL], COMPONENT);
        assert_eq!(spoof_pod["metadata"]["labels"]["app"], "ci");

        let no_default = SandboxConfig {
            pools: load_pools_from_env(|key| match key {
                "FERRIS_SANDBOX_POOLS" => Some(r#"{"only": {"cpu_request": "2"}}"#.into()),
                _ => None,
            })
            .unwrap(),
            ..config()
        };
        let mut run_no_pool = request();
        run_no_pool.command = Some(vec!["bazel".into(), "test".into()]);
        assert!(matches!(
            no_default.resolve_pool(&run_no_pool, "keycloak:dev", false),
            Err(SandboxError::Invalid(_))
        ));
    }

    fn pod(phase: &str, ready: bool) -> Value {
        json!({
            "metadata": {
                "name": "ferris-sandbox-abcde",
                "labels": {COMPONENT_LABEL: COMPONENT, RUN_LABEL: "run-42"},
                "annotations": {JOB_ANNOTATION: "quality:build", REF_ANNOTATION: "main", OWNER_ANNOTATION: "keycloak:coder", EXPIRES_ANNOTATION: "2026-11-11T06:00:00+00:00"}
            },
            "spec": {"nodeName": "ip-192-168-104-137.ec2.internal"},
            "status": {
                "phase": phase,
                "podIP": "192.168.114.228",
                "conditions": [{"type": "Ready", "status": if ready { "True" } else { "False" }}]
            }
        })
    }

    #[test]
    fn a_pod_is_ready_only_once_its_probe_passes() {
        let warming = Sandbox::of_pod(&pod("Running", false), 4096);
        assert_eq!(warming.state, SandboxState::Warming);
        assert_eq!(warming.endpoint, None);
        let ready = Sandbox::of_pod(&pod("Running", true), 4096);
        assert_eq!(ready.state, SandboxState::Ready);
        assert_eq!(
            ready.endpoint.as_deref(),
            Some("http://192.168.114.228:4096")
        );
        assert_eq!(ready.id, "ferris-sandbox-abcde");
        assert_eq!(ready.run_id, "run-42");
        assert_eq!(ready.job, "quality:build");
        assert_eq!(
            ready.node.as_deref(),
            Some("ip-192-168-104-137.ec2.internal")
        );
    }

    #[test]
    fn pending_failed_and_deleted_pods_say_why() {
        let mut pending = pod("Pending", false);
        pending["status"]["conditions"] =
            json!([{"type": "PodScheduled", "status": "False", "reason": "Unschedulable"}]);
        let sandbox = Sandbox::of_pod(&pending, 4096);
        assert_eq!(sandbox.state, SandboxState::Pending);
        assert_eq!(sandbox.reason.as_deref(), Some("Unschedulable"));

        let mut expired = pod("Failed", false);
        expired["status"]["reason"] = json!("DeadlineExceeded");
        let sandbox = Sandbox::of_pod(&expired, 4096);
        assert_eq!(sandbox.state, SandboxState::Failed);
        assert_eq!(sandbox.reason.as_deref(), Some("DeadlineExceeded"));
        assert!(!sandbox.running());

        let mut ended = pod("Succeeded", false);
        ended["status"]["containerStatuses"] = json!([{"state": {"terminated": {"exitCode": 0, "finishedAt": "2026-11-11T05:20:00Z"}}}]);
        let agent = Sandbox::of_pod(&ended, 4096);
        assert_eq!(
            agent.state,
            SandboxState::Failed,
            "an agent that ends failed"
        );
        assert!(!agent.run);

        let mut deleting = pod("Running", true);
        deleting["metadata"]["deletionTimestamp"] = json!("2026-11-11T05:30:00Z");
        let sandbox = Sandbox::of_pod(&deleting, 4096);
        assert_eq!(sandbox.state, SandboxState::Stopping);
        assert_eq!(sandbox.endpoint, None);
    }

    fn run_pod(phase: &str, exit_code: i64, finished_at: &str) -> Value {
        let mut pod = pod(phase, false);
        pod["metadata"]["annotations"][MODE_ANNOTATION] = json!(RUN_MODE);
        pod["status"]["containerStatuses"] = json!([{
            "state": {"terminated": {"exitCode": exit_code, "reason": if exit_code == 0 { "Completed" } else { "Error" }, "finishedAt": finished_at}}
        }]);
        pod
    }

    #[test]
    fn a_run_says_how_it_ended() {
        let passed = Sandbox::of_pod(&run_pod("Succeeded", 0, "2026-11-11T05:20:00Z"), 4096);
        assert_eq!(passed.state, SandboxState::Succeeded);
        assert!(passed.run);
        assert_eq!(passed.exit_code, Some(0));
        assert_eq!(passed.reason, None);
        assert_eq!(passed.finished_at.as_deref(), Some("2026-11-11T05:20:00Z"));

        let broke = Sandbox::of_pod(&run_pod("Failed", 3, "2026-11-11T05:20:00Z"), 4096);
        assert_eq!(broke.state, SandboxState::Failed);
        assert_eq!(broke.exit_code, Some(3));
        assert_eq!(broke.reason.as_deref(), Some("Error"));
    }

    /// `pod` with the `DisruptionTarget` condition `reason` since `at`.
    fn disrupted(mut pod: Value, reason: &str, at: &str) -> Value {
        pod["status"]["conditions"] = json!([{"type": "DisruptionTarget", "status": "True", "reason": reason, "lastTransitionTime": at}]);
        pod
    }

    fn deleting(mut pod: Value) -> Value {
        pod["metadata"]["deletionTimestamp"] = json!("2026-11-11T05:20:10Z");
        pod
    }

    fn cancelled(mut pod: Value, at: &str) -> Value {
        pod["metadata"]["annotations"][CANCELLED_ANNOTATION] = json!(at);
        pod
    }

    fn still_running() -> Value {
        let mut pod = run_pod("Running", 0, "");
        pod["status"]["containerStatuses"] = json!([{"state": {"running": {}}}]);
        pod
    }

    fn ended_for(reason: &str, exit_code: i64) -> Value {
        let mut pod = run_pod("Failed", exit_code, "2026-11-11T05:20:00Z");
        pod["status"]["containerStatuses"][0]["state"]["terminated"]["reason"] = json!(reason);
        pod
    }

    fn rejected(reason: &str) -> Value {
        let mut pod = run_pod("Failed", 0, "");
        pod["status"] = json!({"phase": "Failed", "reason": reason});
        pod
    }

    #[test]
    fn a_run_says_why_it_ended() {
        use SandboxState::{Failed, Ready, Stopping, Succeeded};
        const EVICTION: &str = "EvictionByEvictionAPI";
        let passed = || run_pod("Succeeded", 0, "2026-11-11T05:20:00Z");
        let broke = |code| run_pod("Failed", code, "2026-11-11T05:20:00Z");
        let (before, same, after) = (
            "2026-11-11T05:19:59Z",
            "2026-11-11T05:20:00Z",
            "2026-11-11T05:20:01Z",
        );
        let mut ready = still_running();
        ready["status"]["conditions"] = json!([{"type": "Ready", "status": "True"}]);
        let mut expired = broke(137);
        expired["status"]["reason"] = json!("DeadlineExceeded");
        for (what, pod, state, cause) in [
            ("running", ready, Ready, None),
            ("passed", passed(), Succeeded, Some(Cause::Command)),
            ("exits 3", broke(3), Failed, Some(Cause::Command)),
            (
                "exits 143 by itself",
                broke(143),
                Failed,
                Some(Cause::Command),
            ),
            (
                "out of memory",
                ended_for("OOMKilled", 137),
                Failed,
                Some(Cause::Oom),
            ),
            (
                "cannot start",
                ended_for("StartError", 128),
                Failed,
                Some(Cause::StartError),
            ),
            (
                "status lost",
                ended_for("ContainerStatusUnknown", 137),
                Failed,
                Some(Cause::NodeLost),
            ),
            (
                "past its TTL",
                expired.clone(),
                Failed,
                Some(Cause::Deadline),
            ),
            (
                "past its TTL, evicted later",
                disrupted(expired, EVICTION, after),
                Failed,
                Some(Cause::Deadline),
            ),
            (
                "refused by the kubelet",
                rejected("OutOfcpu"),
                Failed,
                Some(Cause::Evicted),
            ),
            (
                "its node lost",
                rejected("NodeLost"),
                Failed,
                Some(Cause::NodeLost),
            ),
            ("failed, nobody says why", rejected(""), Failed, None),
            (
                "evicted while it runs",
                deleting(disrupted(still_running(), EVICTION, same)),
                Stopping,
                Some(Cause::Evicted),
            ),
            (
                "evicted, container gone",
                deleting(disrupted(broke(143), EVICTION, before)),
                Stopping,
                Some(Cause::Evicted),
            ),
            (
                "evicted, exits 0 a second later",
                deleting(disrupted(passed(), EVICTION, before)),
                Stopping,
                Some(Cause::Evicted),
            ),
            (
                "evicted by the kubelet, not deleted",
                disrupted(broke(137), "TerminationByKubelet", before),
                Failed,
                Some(Cause::Evicted),
            ),
            (
                "evicted in the second it exits 1",
                deleting(disrupted(broke(1), EVICTION, same)),
                Stopping,
                Some(Cause::Evicted),
            ),
            (
                "evicted in the second it exits 0",
                deleting(disrupted(passed(), EVICTION, same)),
                Succeeded,
                Some(Cause::Command),
            ),
            (
                "evicted after it passed",
                deleting(disrupted(passed(), EVICTION, after)),
                Succeeded,
                Some(Cause::Command),
            ),
            (
                "evicted after it failed",
                deleting(disrupted(broke(3), EVICTION, after)),
                Failed,
                Some(Cause::Command),
            ),
            (
                "its node tainted",
                deleting(disrupted(still_running(), "DeletionByTaintManager", same)),
                Stopping,
                Some(Cause::NodeLost),
            ),
            (
                "its node gone",
                deleting(disrupted(still_running(), "DeletionByPodGC", same)),
                Stopping,
                Some(Cause::NodeLost),
            ),
            (
                "preempted",
                deleting(disrupted(still_running(), "PreemptionByScheduler", same)),
                Stopping,
                Some(Cause::Evicted),
            ),
            (
                "deleted by its caller",
                deleting(cancelled(still_running(), same)),
                Stopping,
                Some(Cause::Cancelled),
            ),
            (
                "deleted, killed",
                deleting(cancelled(broke(137), before)),
                Stopping,
                Some(Cause::Cancelled),
            ),
            (
                "deleted after it passed",
                deleting(cancelled(passed(), after)),
                Succeeded,
                Some(Cause::Command),
            ),
            (
                "deleted, then evicted",
                deleting(cancelled(disrupted(still_running(), EVICTION, after), same)),
                Stopping,
                Some(Cause::Cancelled),
            ),
            (
                "evicted, then deleted",
                deleting(cancelled(
                    disrupted(still_running(), EVICTION, before),
                    same,
                )),
                Stopping,
                Some(Cause::Evicted),
            ),
            (
                "deleted behind the API's back",
                deleting(still_running()),
                Stopping,
                None,
            ),
        ] {
            let sandbox = Sandbox::of_pod(&pod, 4096);
            assert_eq!((sandbox.state, sandbox.cause), (state, cause), "{what}");
        }

        let mut agent = deleting(passed());
        agent["metadata"]["annotations"][MODE_ANNOTATION] = Value::Null;
        assert_eq!(
            Sandbox::of_pod(&agent, 4096).state,
            Stopping,
            "an agent being deleted"
        );
    }

    #[test]
    fn the_cause_is_part_of_the_answer() {
        let answer = serde_json::to_value(Sandbox::of_pod(&rejected("NodeLost"), 4096)).unwrap();
        assert_eq!(answer["cause"], "node_lost");
        assert_eq!(answer.get("started_at"), Some(&Value::Null));
        let mut running = still_running();
        running["status"]["containerStatuses"][0]["state"]["running"]["startedAt"] =
            json!("2026-11-11T05:19:00Z");
        let answer = serde_json::to_value(Sandbox::of_pod(&running, 4096)).unwrap();
        assert_eq!(answer["started_at"], "2026-11-11T05:19:00Z");
        let mut ended = run_pod("Failed", 3, "2026-11-11T05:20:00Z");
        ended["status"]["containerStatuses"][0]["state"]["terminated"]["startedAt"] =
            json!("2026-11-11T05:19:00Z");
        let answer = serde_json::to_value(Sandbox::of_pod(&ended, 4096)).unwrap();
        assert_eq!(answer["started_at"], "2026-11-11T05:19:00Z");
        assert!(answer.get("deleting").is_none());
    }

    #[test]
    fn a_run_being_deleted_is_not_deleted_again() {
        let at = DateTime::parse_from_rfc3339("2026-11-11T09:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let gone = deleting(run_pod("Succeeded", 0, "2026-11-11T05:20:00Z"));
        let sandbox = Sandbox::of_pod(&gone, 4096);
        assert_eq!(sandbox.state, SandboxState::Succeeded);
        assert!(!sandbox.reapable(at, Duration::from_secs(600)));
    }

    #[tokio::test]
    async fn a_deleted_sandbox_is_marked_cancelled_first_and_a_reaped_one_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let (sandboxes, pods) = fake::sandboxes(dir.path(), 8, false).await;
        let cancelled = sandboxes
            .create(&fake::request("run-a"), "keycloak:ci", false, None)
            .await
            .unwrap();
        sandboxes
            .delete(&cancelled.id, Reach::Everyone)
            .await
            .unwrap();
        assert_eq!(*pods.1.lock().unwrap(), [cancelled.id]);

        let reaped = sandboxes
            .create(&fake::request("run-b"), "keycloak:ci", false, None)
            .await
            .unwrap();
        sandboxes.remove(&reaped.id).await.unwrap();
        assert!(names(&pods).is_empty());
        assert_eq!(pods.1.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_finished_run_stays_for_its_retention_and_an_agent_goes_at_once() {
        let at = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
        let retention = Duration::from_secs(600);
        let run = Sandbox::of_pod(&run_pod("Succeeded", 0, "2026-11-11T05:20:00Z"), 4096);
        assert!(!run.reapable(at("2026-11-11T05:25:00Z"), retention));
        assert!(run.reapable(at("2026-11-11T05:30:00Z"), retention));

        let mut expired = pod("Failed", false);
        expired["status"]["reason"] = json!("DeadlineExceeded");
        assert!(Sandbox::of_pod(&expired, 4096).reapable(at("2026-11-11T05:00:00Z"), retention));

        let mut unknown_end = run_pod("Failed", 1, "");
        unknown_end["status"]["containerStatuses"] = json!([]);
        assert!(Sandbox::of_pod(&unknown_end, 4096).reapable(at("2026-11-11T05:00:00Z"), retention));

        assert!(!Sandbox::of_pod(&pod("Running", true), 4096)
            .reapable(at("2026-11-11T09:00:00Z"), retention));
    }

    /// `pod` under `name`.
    fn named(name: &str, mut pod: Value) -> Value {
        pod["metadata"]["name"] = json!(name);
        pod
    }

    fn names(pods: &fake::Pods) -> Vec<String> {
        let pods = pods.0.lock().unwrap();
        pods.iter()
            .map(|p| p["metadata"]["name"].as_str().unwrap().to_string())
            .collect()
    }

    /// Stopped and running sandboxes, after a stopped pod that is not one,
    /// which cannot be deleted.
    fn fill(pods: &fake::Pods) {
        let mut stranger = named("stranger", pod("Failed", false));
        stranger["metadata"]["labels"] = json!({});
        let now = Utc::now().to_rfc3339();
        *pods.0.lock().unwrap() = vec![
            stranger,
            named("expired", pod("Failed", false)),
            named("ready", pod("Running", true)),
            named("just-ended", run_pod("Succeeded", 0, &now)),
            named("long-ended", run_pod("Failed", 1, "2026-01-01T00:00:00Z")),
        ];
    }

    #[tokio::test]
    async fn the_leader_deletes_the_sandboxes_that_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let (sandboxes, pods) = fake::sandboxes(dir.path(), 8, false).await;
        fill(&pods);
        let reaper = tokio::spawn(reap(std::sync::Arc::new(sandboxes), Role::standalone()));

        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while names(&pods) != ["stranger", "ready", "just-ended"] {
            assert!(
                std::time::Instant::now() < deadline,
                "left: {:?}",
                names(&pods)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!reaper.is_finished());
        reaper.abort();
    }

    #[tokio::test]
    async fn a_standby_deletes_no_sandbox() {
        let dir = tempfile::tempdir().unwrap();
        let (sandboxes, pods) = fake::sandboxes(dir.path(), 8, false).await;
        fill(&pods);
        let (_control, role) = Role::new(false);
        let reaper = tokio::spawn(reap(std::sync::Arc::new(sandboxes), role));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(names(&pods).len(), 5);
        assert!(!reaper.is_finished());
        reaper.abort();
    }

    #[tokio::test]
    async fn a_failed_listing_does_not_end_the_reaper() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let dir = tempfile::tempdir().unwrap();
        let token = dir.path().join("token");
        std::fs::write(&token, "token").unwrap();
        let sandboxes = Sandboxes::new(config(), Kube::at(closed, token));
        assert!(sandboxes.list(None, None, Reach::Everyone).await.is_err());

        let reaper = tokio::spawn(reap(std::sync::Arc::new(sandboxes), Role::standalone()));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!reaper.is_finished());
        reaper.abort();
    }

    #[tokio::test]
    async fn creations_at_once_never_pass_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let (sandboxes, pods) = fake::sandboxes(dir.path(), 2, false).await;
        let requests: Vec<SandboxRequest> =
            (0..5).map(|i| fake::request(&format!("run-{i}"))).collect();
        let outcomes = futures::future::join_all(
            requests
                .iter()
                .map(|r| sandboxes.create(r, "keycloak:ci", false, None)),
        )
        .await;
        let created = outcomes.iter().filter(|o| o.is_ok()).count();
        let full = outcomes
            .iter()
            .filter(|o| {
                matches!(
                    o,
                    Err(SandboxError::Full(QuotaExceeded {
                        scope: QuotaScope::Global,
                        limit: 2,
                        ..
                    }))
                )
            })
            .count();
        assert_eq!((created, full), (2, 3));
        assert_eq!(pods.0.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn an_owner_reaches_only_its_own_sandboxes() {
        let dir = tempfile::tempdir().unwrap();
        let (sandboxes, pods) = fake::sandboxes(dir.path(), 8, false).await;
        let alice = sandboxes
            .create(&fake::request("run-a"), "keycloak:alice", false, None)
            .await
            .unwrap();
        let bob = sandboxes
            .create(&fake::request("run-b"), "keycloak:bob", false, None)
            .await
            .unwrap();
        let as_alice = Reach::Owner("keycloak:alice");

        let listed = sandboxes.list(None, None, as_alice).await.unwrap();
        assert_eq!(
            listed.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
            vec![alice.id.as_str()]
        );
        assert!(matches!(
            sandboxes.get(&bob.id, as_alice).await,
            Err(SandboxError::NotFound)
        ));
        assert!(matches!(
            sandboxes.log(&bob.id, as_alice).await,
            Err(SandboxError::NotFound)
        ));
        assert!(matches!(
            sandboxes.delete(&bob.id, as_alice).await,
            Err(SandboxError::NotFound)
        ));
        assert_eq!(
            pods.0.lock().unwrap().len(),
            2,
            "bob's sandbox is still there"
        );

        assert_eq!(
            sandboxes.log(&alice.id, as_alice).await.unwrap(),
            format!("log of {}", alice.id)
        );
        assert_eq!(
            sandboxes
                .list(None, None, Reach::Everyone)
                .await
                .unwrap()
                .len(),
            2
        );
        sandboxes.delete(&bob.id, Reach::Everyone).await.unwrap();
        assert_eq!(pods.0.lock().unwrap().len(), 1);
    }

    #[test]
    fn slice_log_handles_offsets_utf8_boundaries_truncation_and_rotation() {
        let full = Bytes::from_static("héllo\n".as_bytes());
        let len = full.len() as u64;

        let from_start = slice_log(full.clone(), 0, 100, SandboxState::Ready);
        assert_eq!(from_start.content, full);
        assert_eq!(from_start.next_offset, len);
        assert!(!from_start.truncated);

        let mid_utf8 = slice_log(full.clone(), 2, 100, SandboxState::Ready);
        assert_eq!(&mid_utf8.content[..], &full[2..]);
        assert_eq!(mid_utf8.next_offset, len);
        assert!(!mid_utf8.truncated);

        let at_end = slice_log(full.clone(), len, 100, SandboxState::Ready);
        assert!(at_end.content.is_empty());
        assert_eq!(at_end.next_offset, len);
        assert!(!at_end.truncated);

        let hit_limit = slice_log(full.clone(), 0, len, SandboxState::Ready);
        assert!(hit_limit.truncated);
        assert_eq!(hit_limit.next_offset, len);

        let rotated = slice_log(full, len + 10, 100, SandboxState::Ready);
        assert!(rotated.content.is_empty());
        assert_eq!(rotated.next_offset, len);
        assert!(rotated.truncated);
    }

    #[tokio::test]
    async fn log_chunk_and_follow_log_handle_pending_streaming_and_query_params() {
        use axum::body::Body;
        use axum::extract::{Path as UrlPath, Query};
        use axum::routing::get;
        use axum::Router;
        use futures::StreamExt;
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};

        let pod_state = Arc::new(Mutex::new(json!({
            "metadata": {
                "name": "ferris-sandbox-0",
                "labels": {"app.kubernetes.io/component": "agent-sandbox", "ferrisrbe.dev/run": "run-1"},
                "annotations": {"ferrisrbe.dev/owner": "keycloak:alice", "ferrisrbe.dev/job": "build", "ferrisrbe.dev/ref": "main"}
            },
            "spec": {"containers": [{"name": "sandbox"}]},
            "status": {"phase": "Pending"}
        })));
        let seen_queries = Arc::new(Mutex::new(Vec::<HashMap<String, String>>::new()));
        let kube_400 = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let pod_for_get = pod_state.clone();
        let queries_for_log = seen_queries.clone();
        let kube_400_for_log = kube_400.clone();
        let app = Router::new()
            .route(
                "/api/v1/namespaces/gitlab/pods/{name}",
                get(move |UrlPath(_name): UrlPath<String>| {
                    let pod = pod_for_get.clone();
                    async move { axum::Json(pod.lock().unwrap().clone()) }
                }),
            )
            .route(
                "/api/v1/namespaces/gitlab/pods/{name}/log",
                get(move |Query(params): Query<HashMap<String, String>>| {
                    let queries = queries_for_log.clone();
                    let fail_400 = kube_400_for_log.clone();
                    async move {
                        queries.lock().unwrap().push(params.clone());
                        if fail_400.load(std::sync::atomic::Ordering::SeqCst) {
                            return (
                                axum::http::StatusCode::BAD_REQUEST,
                                Body::from("container \"sandbox\" in pod \"ferris-sandbox-0\" is waiting to start: ContainerCreating"),
                            );
                        }
                        if params.get("follow").map(String::as_str) == Some("true") {
                            let stream = futures::stream::iter([
                                Ok::<Bytes, std::io::Error>(Bytes::from_static(b"line-1\n")),
                                Ok(Bytes::from_static(b"line-2\n")),
                            ]);
                            (axum::http::StatusCode::OK, Body::from_stream(stream))
                        } else {
                            (axum::http::StatusCode::OK, Body::from("line-1\nline-2\n"))
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let token = dir.path().join("token");
        std::fs::write(&token, "token").unwrap();
        let sandboxes = Sandboxes::new(
            SandboxConfig {
                namespace: "gitlab".into(),
                template: PathBuf::new(),
                max: 4,
                default_ttl: Duration::from_secs(3600),
                max_ttl: Duration::from_secs(4 * 3600),
                port: 4096,
                run_retention: Duration::from_secs(600),
                open: false,
                pools: BTreeMap::new(),
                quotas: SandboxQuotas::default(),
            },
            Kube::at(base, token),
        );
        let reach = Reach::Owner("keycloak:alice");

        let pending_chunk = sandboxes
            .log_chunk("ferris-sandbox-0", 0, false, reach)
            .await
            .unwrap();
        assert!(pending_chunk.content.is_empty());
        assert_eq!(pending_chunk.next_offset, 0);
        assert!(!pending_chunk.truncated);
        assert_eq!(pending_chunk.state, SandboxState::Pending);
        assert!(seen_queries.lock().unwrap().is_empty());

        assert!(matches!(
            sandboxes
                .follow_log("ferris-sandbox-0", &LogFollow::default(), reach)
                .await,
            Err(SandboxError::NotStarted(SandboxState::Pending))
        ));

        *pod_state.lock().unwrap() = json!({
            "metadata": {
                "name": "ferris-sandbox-0",
                "labels": {"app.kubernetes.io/component": "agent-sandbox", "ferrisrbe.dev/run": "run-1"},
                "annotations": {"ferrisrbe.dev/owner": "keycloak:alice", "ferrisrbe.dev/job": "build", "ferrisrbe.dev/ref": "main"}
            },
            "spec": {"containers": [{"name": "sandbox"}]},
            "status": {
                "phase": "Running",
                "containerStatuses": [{"state": {"running": {"startedAt": "2026-12-08T10:00:00Z"}}}]
            }
        });

        kube_400.store(true, std::sync::atomic::Ordering::SeqCst);
        let race_chunk = sandboxes
            .log_chunk("ferris-sandbox-0", 0, false, reach)
            .await
            .unwrap();
        assert!(race_chunk.content.is_empty());
        assert!(matches!(
            sandboxes
                .follow_log("ferris-sandbox-0", &LogFollow::default(), reach)
                .await,
            Err(SandboxError::NotStarted(SandboxState::Warming))
        ));
        kube_400.store(false, std::sync::atomic::Ordering::SeqCst);

        let partial = sandboxes
            .log_chunk("ferris-sandbox-0", 7, true, reach)
            .await
            .unwrap();
        assert_eq!(&partial.content[..], b"line-2\n");
        assert_eq!(partial.next_offset, 14);
        assert!(!partial.truncated);

        assert!(matches!(
            sandboxes
                .follow_log(
                    "ferris-sandbox-0",
                    &LogFollow {
                        since_time: Some("not-a-timestamp".into()),
                        timestamps: false,
                    },
                    reach,
                )
                .await,
            Err(SandboxError::Invalid(_))
        ));

        let stream = sandboxes
            .follow_log(
                "ferris-sandbox-0",
                &LogFollow {
                    since_time: Some("2026-12-08T10:00:05+02:00".into()),
                    timestamps: true,
                },
                reach,
            )
            .await
            .unwrap();
        let data: Vec<u8> = stream
            .map(|item| item.unwrap())
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flat_map(|c| c.to_vec())
            .collect();
        assert_eq!(data, b"line-1\nline-2\n");

        let queries = seen_queries.lock().unwrap();
        let last = queries.last().unwrap();
        assert_eq!(last.get("follow").map(String::as_str), Some("true"));
        assert_eq!(last.get("timestamps").map(String::as_str), Some("true"));
        assert_eq!(
            last.get("sinceTime").map(String::as_str),
            Some("2026-12-08T08:00:05Z")
        );
        assert!(!last.contains_key("limitBytes"));
    }

    #[tokio::test]
    async fn log_tail_uses_tail_lines_and_streams_bounded_tail() {
        use axum::body::Body;
        use axum::extract::{Path as UrlPath, Query};
        use axum::routing::get;
        use axum::Router;
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};

        let pod_state = Arc::new(Mutex::new(json!({
            "metadata": {
                "name": "ferris-sandbox-tail",
                "labels": {"app.kubernetes.io/component": "agent-sandbox", "ferrisrbe.dev/run": "run-tail"},
                "annotations": {"ferrisrbe.dev/owner": "github-ci:acme", "ferrisrbe.dev/job": "test", "ferrisrbe.dev/ref": "main"}
            },
            "spec": {"containers": [{"name": "runner"}]},
            "status": {
                "phase": "Failed",
                "containerStatuses": [{"name": "runner", "state": {"terminated": {"exitCode": 1}}}]
            }
        })));
        let seen_queries = Arc::new(Mutex::new(Vec::<HashMap<String, String>>::new()));

        let pod_for_get = pod_state.clone();
        let queries_for_log = seen_queries.clone();
        let app = Router::new()
            .route(
                "/api/v1/namespaces/gitlab/pods/{name}",
                get(move |UrlPath(_name): UrlPath<String>| {
                    let pod = pod_for_get.clone();
                    async move { axum::Json(pod.lock().unwrap().clone()) }
                }),
            )
            .route(
                "/api/v1/namespaces/gitlab/pods/{name}/log",
                get(move |Query(params): Query<HashMap<String, String>>| {
                    let queries = queries_for_log.clone();
                    async move {
                        queries.lock().unwrap().push(params);
                        let stream = futures::stream::iter([
                            Ok::<Bytes, std::io::Error>(Bytes::from("0123456789".repeat(3))),
                            Ok(Bytes::from("abcdefghij")),
                            Ok(Bytes::from("KLMNOPQRST")),
                        ]);
                        (axum::http::StatusCode::OK, Body::from_stream(stream))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = tempfile::tempdir().unwrap();
        let token = dir.path().join("token");
        std::fs::write(&token, "token").unwrap();
        let sandboxes = Sandboxes::new(
            SandboxConfig {
                namespace: "gitlab".into(),
                template: PathBuf::new(),
                max: 4,
                default_ttl: Duration::from_secs(3600),
                max_ttl: Duration::from_secs(4 * 3600),
                port: 4096,
                run_retention: Duration::from_secs(600),
                open: false,
                pools: BTreeMap::new(),
                quotas: SandboxQuotas::default(),
            },
            Kube::at(base, token),
        );

        let tail = sandboxes
            .log_tail("ferris-sandbox-tail", 15, Reach::Everyone)
            .await
            .unwrap();
        assert_eq!(tail, Bytes::from_static(b"fghijKLMNOPQRST"));

        let empty = sandboxes
            .log_tail("ferris-sandbox-tail", 0, Reach::Everyone)
            .await
            .unwrap();
        assert!(empty.is_empty());

        let queries = seen_queries.lock().unwrap();
        assert_eq!(queries.len(), 1);
        let params = &queries[0];
        assert_eq!(params.get("container").map(String::as_str), Some("runner"));
        assert_eq!(params.get("tailLines").map(String::as_str), Some("64"));
        assert!(!params.contains_key("tailBytes"));
    }

    #[test]
    fn user_env_and_secrets_validate_names_collisions_limits_and_blocklist() {
        let mut req = request();
        req.env.insert("BUILD_FLAVOR".into(), "release".into());
        req.env.insert("_CUSTOM_1".into(), "ok".into());
        req.secrets
            .insert("API_TOKEN".into(), "super-secret-value".into());
        assert_eq!(req.invalid(), None);
        assert!(req.validate_against_template(&template()).is_ok());
        let debug_text = format!("{req:?}");
        assert!(debug_text.contains("API_TOKEN"));
        assert!(debug_text.contains("[REDACTED]"));
        assert!(!debug_text.contains("super-secret-value"));

        for bad_name in ["", "1BAD", "FOO-BAR", "A=B", "HAS SPACE"] {
            let mut bad = request();
            bad.env.insert(bad_name.into(), "v".into());
            assert!(bad.invalid().is_some(), "env {bad_name:?}");
            let mut bad_s = request();
            bad_s.secrets.insert(bad_name.into(), "v".into());
            assert!(bad_s.invalid().is_some(), "secret {bad_name:?}");
        }

        let mut collision = request();
        collision.env.insert("SHARED_VAR".into(), "a".into());
        collision.secrets.insert("SHARED_VAR".into(), "b".into());
        assert!(collision.invalid().is_some());

        let mut nul_val = request();
        nul_val.secrets.insert("OK_NAME".into(), "a\0b".into());
        assert!(nul_val.invalid().is_some());

        let mut too_many = request();
        for i in 0..=MAX_USER_ENV_ENTRIES {
            too_many.env.insert(format!("VAR_{i}"), "1".into());
        }
        assert!(too_many.invalid().is_some());

        let mut too_big_val = request();
        too_big_val
            .secrets
            .insert("BIG".into(), "x".repeat(MAX_USER_ENV_VALUE_BYTES + 1));
        assert!(too_big_val.invalid().is_some());

        for reserved in [
            "JOB_NAME",
            "REPO_URL",
            "CI_JOB_NAME",
            "CI_PROJECT_URL",
            "FERRIS_API_URL",
            "RBE_ENDPOINT",
            "PATH",
            "HOME",
            "USER",
            "SHELL",
            "LD_PRELOAD",
            "POD_NAME",
            "KUBERNETES_SERVICE_HOST",
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "no_proxy",
            "SSL_CERT_FILE",
            "REQUESTS_CA_BUNDLE",
            "CURL_CA_BUNDLE",
            "GIT_CONFIG_GLOBAL",
            "GIT_SSH_COMMAND",
            "GIT_EXEC_PATH",
            "GIT_ASKPASS",
            "BASH_ENV",
            "ENV",
            "PROMPT_COMMAND",
        ] {
            let mut blocked = request();
            blocked.env.insert(reserved.into(), "x".into());
            assert!(blocked.invalid().is_some(), "reserved env {reserved}");
            let mut blocked_secret = request();
            blocked_secret.secrets.insert(reserved.into(), "x".into());
            assert!(
                blocked_secret.invalid().is_some(),
                "reserved secret {reserved}"
            );
        }

        let tmpl = template();
        for agent_var in ["OPENCODE_SERVER_PASSWORD", "VIOLET_API_KEY"] {
            let mut blocked = request();
            blocked.secrets.insert(agent_var.into(), "x".into());
            assert!(
                matches!(
                    blocked.validate_against_template(&tmpl),
                    Err(SandboxError::Invalid(_))
                ),
                "agent-only {agent_var}"
            );
        }

        let mut custom_tmpl = template();
        custom_tmpl["metadata"]["annotations"] = json!({
            AGENT_ONLY_ANNOTATION: r#"{"volumes": [], "env": ["CUSTOM_AGENT_*"]}"#
        });
        let mut custom_blocked = request();
        custom_blocked
            .env
            .insert("CUSTOM_AGENT_TOKEN".into(), "x".into());
        assert!(matches!(
            custom_blocked.validate_against_template(&custom_tmpl),
            Err(SandboxError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn ephemeral_secret_lifecycle_patches_owner_references_rolls_back_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        let (sandboxes, pods) = fake::sandboxes(dir.path(), 8, false).await;

        let mut req = fake::request("run-sec");
        req.command = Some(vec!["bazel".into(), "test".into()]);
        req.env.insert("BUILD_TARGET".into(), "//app:all".into());
        req.secrets
            .insert("DEPLOY_TOKEN".into(), "tok-12345".into());

        let created = sandboxes
            .create(&req, "keycloak:ci", false, None)
            .await
            .unwrap();
        assert!(created.id.starts_with("ferris-sandbox-"));
        let created_json = serde_json::to_string(&created).unwrap();
        assert!(!created_json.contains("tok-12345"));
        assert!(!created_json.contains("DEPLOY_TOKEN"));

        let expected_secret = secret_name_for(&created.id);
        {
            let stored_pods = pods.0.lock().unwrap();
            assert_eq!(stored_pods.len(), 1);
            let env = stored_pods[0]["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap();
            assert!(env
                .iter()
                .any(|e| e["name"] == "BUILD_TARGET" && e["value"] == "//app:all"));
            assert!(env.iter().any(|e| {
                e["name"] == "DEPLOY_TOKEN"
                    && e["valueFrom"]["secretKeyRef"]["name"] == expected_secret
                    && e["valueFrom"]["secretKeyRef"]["key"] == "DEPLOY_TOKEN"
            }));
            let pod_uid = stored_pods[0]["metadata"]["uid"].as_str().unwrap();
            let stored_secrets = pods.2.lock().unwrap();
            assert_eq!(stored_secrets.len(), 1);
            assert_eq!(stored_secrets[0]["metadata"]["name"], expected_secret);
            assert_eq!(
                stored_secrets[0]["metadata"]["labels"][SANDBOX_LABEL],
                created.id
            );
            assert_eq!(stored_secrets[0]["stringData"]["DEPLOY_TOKEN"], "tok-12345");
            assert_eq!(
                stored_secrets[0]["metadata"]["ownerReferences"],
                json!([{
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "name": created.id,
                    "uid": pod_uid,
                    "controller": true,
                    "blockOwnerDeletion": false,
                }])
            );
        }

        sandboxes
            .delete(&created.id, Reach::Everyone)
            .await
            .unwrap();
        assert!(pods.0.lock().unwrap().is_empty());
        assert!(pods.2.lock().unwrap().is_empty());
        assert!(pods.3.lock().unwrap().contains(&expected_secret));

        pods.set_fail_post_pod(true);
        let pod_fail = sandboxes.create(&req, "keycloak:ci", false, None).await;
        assert!(matches!(pod_fail, Err(SandboxError::Kubernetes(_))));
        assert!(pods.0.lock().unwrap().is_empty());
        assert!(pods.2.lock().unwrap().is_empty());
        pods.set_fail_post_pod(false);

        pods.set_fail_patch_secret(true);
        let patch_fail = sandboxes.create(&req, "keycloak:ci", false, None).await;
        assert!(matches!(patch_fail, Err(SandboxError::Kubernetes(_))));
        assert!(pods.0.lock().unwrap().is_empty());
        assert!(pods.2.lock().unwrap().is_empty());
        pods.set_fail_patch_secret(false);
    }

    #[test]
    fn sandbox_quotas_parse_and_reject_invalid_entries() {
        let parsed = SandboxQuotas::parse(
            "owner:keycloak:ci=4, owner:*=2, mode:agent=3, mode:run=6, pool:protected=1",
        )
        .unwrap();
        assert_eq!(parsed.per_owner.get("keycloak:ci"), Some(&4));
        assert_eq!(parsed.default_owner, Some(2));
        assert_eq!(parsed.agent, Some(3));
        assert_eq!(parsed.run, Some(6));
        assert_eq!(parsed.per_pool.get("protected"), Some(&1));

        assert_eq!(SandboxQuotas::parse("").unwrap(), SandboxQuotas::default());
        for bad in [
            "owner:ci",
            "owner:=2",
            "mode:other=2",
            "pool:bad pool=1",
            "unknown:x=1",
            "mode:run=-1",
            "mode:run=abc",
        ] {
            assert!(SandboxQuotas::parse(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn quotas_prevent_starvation_between_agents_and_ci_runs_and_record_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let pools = BTreeMap::from([
            ("default".to_string(), SandboxPool::default()),
            ("large".to_string(), SandboxPool::default()),
        ]);
        let quotas =
            SandboxQuotas::parse("mode:run=2,mode:agent=2,owner:*=2,pool:large=1").unwrap();
        let (sandboxes, _pods) =
            fake::sandboxes_with_pools_and_quotas(dir.path(), 3, false, pools, quotas).await;
        let metrics = Arc::new(Metrics::new());
        let sandboxes = sandboxes.with_metrics(metrics.clone());

        let mut run = fake::request("run-1");
        run.command = Some(vec!["bazel".into(), "test".into()]);
        run.pool = Some("large".into());
        sandboxes
            .create(&run, "keycloak:ci-a", false, None)
            .await
            .unwrap();

        let mut run2 = fake::request("run-2");
        run2.command = Some(vec!["bazel".into(), "test".into()]);
        run2.pool = Some("large".into());
        assert!(matches!(
            sandboxes.create(&run2, "keycloak:ci-b", false, None).await,
            Err(SandboxError::Full(QuotaExceeded {
                scope: QuotaScope::Pool,
                limit: 1,
                ..
            }))
        ));

        let mut run3 = fake::request("run-3");
        run3.command = Some(vec!["bazel".into(), "test".into()]);
        sandboxes
            .create(&run3, "keycloak:ci-b", false, None)
            .await
            .unwrap();

        let mut run4 = fake::request("run-4");
        run4.command = Some(vec!["bazel".into(), "test".into()]);
        assert!(matches!(
            sandboxes.create(&run4, "keycloak:ci-c", false, None).await,
            Err(SandboxError::Full(QuotaExceeded {
                scope: QuotaScope::Mode,
                limit: 2,
                ..
            }))
        ));

        sandboxes
            .create(&fake::request("agent-1"), "keycloak:coder", false, None)
            .await
            .unwrap();

        assert!(matches!(
            sandboxes
                .create(&fake::request("agent-2"), "keycloak:coder-2", false, None)
                .await,
            Err(SandboxError::Full(QuotaExceeded {
                scope: QuotaScope::Global,
                limit: 3,
                ..
            }))
        ));

        let text = metrics.gather();
        assert!(text.contains(r#"rbe_sandbox_creations_total{mode="run",pool="large"} 1"#));
        assert!(text.contains(r#"rbe_sandbox_creations_total{mode="run",pool="default"} 1"#));
        assert!(text.contains(r#"rbe_sandbox_creations_total{mode="agent",pool="none"} 1"#));
        assert!(text.contains(r#"rbe_sandbox_rejections_total{reason="quota_pool"} 1"#));
        assert!(text.contains(r#"rbe_sandbox_rejections_total{reason="quota_mode"} 1"#));
        assert!(text.contains(r#"rbe_sandbox_rejections_total{reason="quota_global"} 1"#));
        assert!(
            text.contains(r#"rbe_sandboxes_active{mode="agent",pool="none",state="pending"} 1"#)
        );
    }

    #[test]
    fn pool_validation_rejects_bad_namespace_zero_isolated_quota_and_blank_images() {
        let bad_ns = SandboxPool {
            namespace: Some("Upper_Case".into()),
            ..Default::default()
        };
        assert!(bad_ns.validate("oss-ci").is_err());

        let bad_quota = SandboxPool {
            isolated_quota: Some(0),
            ..Default::default()
        };
        assert!(bad_quota.validate("oss-ci").is_err());

        let bad_img = SandboxPool {
            allowed_images: vec!["ghcr.io/ferrisbuild/runner bad".into()],
            ..Default::default()
        };
        assert!(bad_img.validate("oss-ci").is_err());

        let bad_tpl = SandboxPool {
            template: Some(PathBuf::new()),
            ..Default::default()
        };
        assert!(bad_tpl.validate("oss-ci").is_err());

        let good = SandboxPool {
            namespace: Some("ferris-oss-ci".into()),
            template: Some(PathBuf::from("/etc/ferris/oss-ci-pod.json")),
            allowed_images: vec!["ghcr.io/ferrisbuild/ferris-ci-runner@sha256:abc".into()],
            isolated_quota: Some(12),
            ..Default::default()
        };
        good.validate("oss-github-ci").unwrap();
    }

    #[tokio::test]
    async fn create_internal_isolates_namespace_quota_and_mounts_files_outside_env() {
        let dir = tempfile::tempdir().unwrap();
        let oss_template = dir.path().join("oss-ci-pod.json");
        std::fs::write(
            &oss_template,
            serde_json::to_vec(&json!({
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"labels": {"app": "ferris-oss-ci"}},
                "spec": {
                    "containers": [{
                        "name": "ci",
                        "image": "ghcr.io/ferrisbuild/default@sha256:000",
                        "args": ["/usr/local/bin/entrypoint"]
                    }]
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let allowed_img = "ghcr.io/ferrisbuild/ferris-ci-runner@sha256:deadbeef";
        let pools = BTreeMap::from([
            ("default".into(), SandboxPool::default()),
            (
                "oss-github-ci".into(),
                SandboxPool {
                    namespace: Some("ferris-oss-ci".into()),
                    template: Some(oss_template),
                    allowed_images: vec![allowed_img.into()],
                    isolated_quota: Some(2),
                    ..Default::default()
                },
            ),
        ]);
        let (sandboxes, pods) = fake::sandboxes_with_pools(dir.path(), 1, false, pools).await;

        let internal_run = |run_id: &str| {
            let mut req = fake::request(run_id);
            req.command = Some(vec!["/usr/local/bin/ferris-ci-entrypoint".into()]);
            req.pool = Some("oss-github-ci".into());
            req.env.insert("BAZEL_VERSION".into(), "8.2.1".into());
            req
        };

        let bad_img_opts = InternalCreateOptions {
            image: Some("docker.io/evil/image:latest".into()),
            ..Default::default()
        };
        assert!(matches!(
            sandboxes
                .create_internal(
                    &internal_run("oss-bad-img"),
                    "github-ci",
                    true,
                    None,
                    &bad_img_opts
                )
                .await,
            Err(SandboxError::Forbidden(_))
        ));

        let pod_managed_opts = InternalCreateOptions {
            system_env: BTreeMap::from([("JOB_NAME".into(), "dup".into())]),
            ..Default::default()
        };
        assert!(matches!(
            sandboxes
                .create_internal(
                    &internal_run("oss-dup-env"),
                    "github-ci",
                    true,
                    None,
                    &pod_managed_opts
                )
                .await,
            Err(SandboxError::Invalid(_))
        ));

        let mut bad_file_opts = InternalCreateOptions::default();
        bad_file_opts
            .mounted_files
            .insert("../escape".into(), "{}".into());
        assert!(matches!(
            sandboxes
                .create_internal(
                    &internal_run("oss-bad-file"),
                    "github-ci",
                    true,
                    None,
                    &bad_file_opts
                )
                .await,
            Err(SandboxError::Invalid(_))
        ));

        let mut oversized_file_opts = InternalCreateOptions::default();
        oversized_file_opts
            .mounted_files
            .insert("steps.json".into(), "x".repeat(MAX_MOUNTED_FILE_BYTES + 1));
        assert!(matches!(
            sandboxes
                .create_internal(
                    &internal_run("oss-big-file"),
                    "github-ci",
                    true,
                    None,
                    &oversized_file_opts
                )
                .await,
            Err(SandboxError::Invalid(_))
        ));

        let opts = InternalCreateOptions {
            image: Some(allowed_img.into()),
            system_env: BTreeMap::from([("FERRIS_COMMIT_SHA".into(), "abc123".into())]),
            system_secrets: BTreeMap::from([("FERRIS_CI_TOKEN".into(), "ferris_ci_v1.tok".into())]),
            mounted_files: BTreeMap::from([(
                "steps.json".into(),
                r#"[{"run":"bazel test //..."}]"#.into(),
            )]),
            mount_dir: None,
        };

        let oss1 = sandboxes
            .create_internal(&internal_run("oss-1"), "github-ci", true, None, &opts)
            .await
            .unwrap();
        let oss2 = sandboxes
            .create_internal(&internal_run("oss-2"), "github-ci", true, None, &opts)
            .await
            .unwrap();
        assert_eq!(oss1.namespace.as_deref(), Some("ferris-oss-ci"));
        assert_eq!(oss2.namespace.as_deref(), Some("ferris-oss-ci"));

        assert!(matches!(
            sandboxes
                .create_internal(&internal_run("oss-3"), "github-ci", true, None, &opts)
                .await,
            Err(SandboxError::Full(QuotaExceeded {
                scope: QuotaScope::Pool,
                limit: 2,
                ..
            }))
        ));

        let internal_agent = sandboxes
            .create(&fake::request("internal-1"), "keycloak:coder", false, None)
            .await
            .unwrap();
        assert_eq!(internal_agent.namespace.as_deref(), Some("gitlab"));

        assert!(matches!(
            sandboxes
                .create(&fake::request("internal-2"), "keycloak:coder", false, None)
                .await,
            Err(SandboxError::Full(QuotaExceeded {
                scope: QuotaScope::Global,
                limit: 1,
                ..
            }))
        ));

        let stored_pods = pods.0.lock().unwrap().clone();
        let oss_pod = stored_pods
            .iter()
            .find(|p| p["metadata"]["name"] == oss1.id.as_str())
            .unwrap();
        assert_eq!(oss_pod["metadata"]["namespace"], "ferris-oss-ci");
        assert_eq!(oss_pod["spec"]["containers"][0]["image"], allowed_img);
        let env_names: Vec<&str> = oss_pod["spec"]["containers"][0]["env"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| e["name"].as_str())
            .collect();
        assert!(env_names.contains(&"FERRIS_CI_TOKEN"));
        assert!(env_names.contains(&"FERRIS_COMMIT_SHA"));
        assert!(env_names.contains(&"BAZEL_VERSION"));
        assert!(!env_names.iter().any(|name| name.contains("steps.json")));

        let mounts = oss_pod["spec"]["containers"][0]["volumeMounts"]
            .as_array()
            .unwrap();
        assert!(mounts.iter().any(|m| {
            m["name"] == MOUNTED_FILES_VOLUME_NAME
                && m["mountPath"] == DEFAULT_MOUNTED_FILES_DIR
                && m["readOnly"] == true
        }));
        let volumes = oss_pod["spec"]["volumes"].as_array().unwrap();
        assert!(volumes.iter().any(|v| {
            v["name"] == MOUNTED_FILES_VOLUME_NAME
                && v["secret"]["secretName"] == secret_name_for(&oss1.id)
                && v["secret"]["defaultMode"] == MOUNTED_FILES_MODE
                && v["secret"]["items"]
                    == json!([{"key": "file--steps.json", "path": "steps.json"}])
        }));

        let stored_secrets = pods.2.lock().unwrap().clone();
        let oss_secret = stored_secrets
            .iter()
            .find(|s| s["metadata"]["name"] == secret_name_for(&oss1.id))
            .unwrap();
        assert_eq!(oss_secret["metadata"]["namespace"], "ferris-oss-ci");
        assert_eq!(
            oss_secret["stringData"]["FERRIS_CI_TOKEN"],
            "ferris_ci_v1.tok"
        );
        assert_eq!(
            oss_secret["stringData"]["file--steps.json"],
            r#"[{"run":"bazel test //..."}]"#
        );
        assert!(oss_secret["metadata"]["ownerReferences"].is_array());

        let fetched = sandboxes.get(&oss1.id, Reach::Everyone).await.unwrap();
        assert_eq!(fetched.namespace.as_deref(), Some("ferris-oss-ci"));
        let all_listed = sandboxes.list(None, None, Reach::Everyone).await.unwrap();
        assert_eq!(all_listed.len(), 3);
        let oss_only = sandboxes
            .list(None, Some("oss-github-ci"), Reach::Everyone)
            .await
            .unwrap();
        assert_eq!(oss_only.len(), 2);

        sandboxes.delete(&oss1.id, Reach::Everyone).await.unwrap();
        assert!(matches!(
            sandboxes.get(&oss1.id, Reach::Everyone).await,
            Err(SandboxError::NotFound)
        ));
    }
}
