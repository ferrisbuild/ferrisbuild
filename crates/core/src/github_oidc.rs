//! Policy and claim evaluation for GitHub Actions OIDC tokens.
//!
//! Public repositories authorized through `FERRIS_GITHUB_OIDC_CONFIG` are
//! matched strictly by numeric `repository_id` and `repository_owner_id` so
//! repository renames and ownership transfers never inherit access.
//! `pull_request_target` is unconditionally refused server-side.

use std::collections::{BTreeMap, HashSet};

use serde::Deserialize;
use thiserror::Error;

use crate::principal::{IssuerKind, Principal, Role};
use crate::tenant::{Membership, Tenant};

/// Default OIDC issuer URL for GitHub Actions.
pub const DEFAULT_GITHUB_OIDC_ISSUER: &str = "https://token.actions.githubusercontent.com";

fn default_github_issuer() -> String {
    DEFAULT_GITHUB_OIDC_ISSUER.to_string()
}

fn default_branch() -> String {
    "main".to_string()
}

fn default_true() -> bool {
    true
}

fn default_max_concurrent_runs() -> usize {
    4
}

fn default_max_concurrent_jobs() -> usize {
    8
}

fn default_max_jobs_per_run() -> usize {
    32
}

fn default_max_job_timeout_secs() -> u64 {
    1800
}

fn default_scheduling_timeout_secs() -> u64 {
    300
}

/// Approval policy controlling which pull requests execute automatically under
/// native GitHub CI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkPolicy {
    /// Only PRs whose author holds `write`, `maintain`, or `admin` permission
    /// on the base repository run automatically; all others wait for manual
    /// approval via the `"Approve and run"` check action or `ferris:run` label.
    #[default]
    TrustedOnly,
    /// Opt-in per repository: runs automatically when the author holds
    /// `write`/`maintain`/`admin` or `author_association` is `CONTRIBUTOR`,
    /// `COLLABORATOR`, `MEMBER`, or `OWNER`.
    FirstTimeOnly,
    /// Opt-in per repository: runs every pull request without manual approval.
    Always,
}

/// Server-side guardrails and quotas for native GitHub CI (`native_ci` block
/// inside [`GitHubRepoPolicy`]).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCiPolicy {
    /// Independent kill switch for native GitHub CI on this repository.
    #[serde(default)]
    pub enabled: bool,
    /// Target sandbox pool name (for example `"oss-github-ci"`).
    pub pool: String,
    /// Map of logical image alias -> immutable Linux `arm64` OCI reference
    /// approved by the operator.
    #[serde(default)]
    pub allowed_images: BTreeMap<String, String>,
    /// Key inside [`Self::allowed_images`] used when `.ferris/ci.yaml` omits
    /// `image`.
    pub default_image: String,
    #[serde(default = "default_max_concurrent_runs")]
    pub max_concurrent_runs: usize,
    #[serde(default = "default_max_concurrent_jobs")]
    pub max_concurrent_jobs: usize,
    #[serde(default = "default_max_jobs_per_run")]
    pub max_jobs_per_run: usize,
    #[serde(default = "default_max_job_timeout_secs")]
    pub max_job_timeout_secs: u64,
    #[serde(default = "default_scheduling_timeout_secs")]
    pub scheduling_timeout_secs: u64,
    #[serde(default)]
    pub fork_policy: ForkPolicy,
    /// Opt-in for CRIU warm snapshots on `push` to `default_branch` only.
    #[serde(default)]
    pub allow_warm_main: bool,
}

/// Role granted to a same-repository `pull_request` event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitHubPrRole {
    /// May read Action Cache, execute remotely, and publish BES, but cannot
    /// write the Action Cache.
    #[default]
    Developer,
    /// Full client role, including Action Cache writes.
    Client,
    /// Read-only cache access without remote execution, cache writes, or BES.
    ReadOnly,
}

impl GitHubPrRole {
    /// Maps the configured pull-request role to a runtime [`Role`].
    pub fn into_role(self) -> Role {
        match self {
            Self::Developer => Role::Developer,
            Self::Client => Role::Client,
            Self::ReadOnly => Role::ReadOnly,
        }
    }
}

/// Configuration of the GitHub Actions OIDC issuer and its authorized public
/// repositories (`FERRIS_GITHUB_OIDC_CONFIG`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitHubOidcConfig {
    /// Issuer URL as GitHub tokens carry it in `iss`. Defaults to
    /// [`DEFAULT_GITHUB_OIDC_ISSUER`] and may be overridden for local tests.
    #[serde(default = "default_github_issuer")]
    pub issuer: String,
    /// Exact `aud` claim every GitHub Actions JWT must carry.
    pub audience: String,
    /// Authorized public repositories.
    #[serde(default)]
    pub repos: Vec<GitHubRepoPolicy>,
}

/// Authorization policy for one public GitHub repository.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitHubRepoPolicy {
    /// Tenant name this repository maps to (for example `gh-rules-vite`).
    pub tenant: String,
    /// Numeric GitHub `repository_id` (ASCII digits only).
    pub repository_id: String,
    /// Numeric GitHub `repository_owner_id` (ASCII digits only).
    pub repository_owner_id: String,
    /// Default branch name without `refs/heads/` (defaults to `main`).
    #[serde(default = "default_branch")]
    pub default_branch: String,
    /// Whether `push` on `refs/tags/*` also receives [`Role::Client`].
    #[serde(default)]
    pub allow_release_tags: bool,
    /// Role granted to same-repo `pull_request` events; defaults to
    /// [`GitHubPrRole::Developer`].
    #[serde(default)]
    pub pr_role: GitHubPrRole,
    /// Exact prefixes `job_workflow_ref` must start with; each entry must
    /// end with `@` so it pins a complete workflow path without matching
    /// partial ref suffixes.
    pub allowed_workflow_ref_prefixes: Vec<String>,
    /// Kill switch: when `true`, every call for this repository/tenant is
    /// immediately refused with `PERMISSION_DENIED`.
    #[serde(default)]
    pub disabled: bool,
    /// Optional daily UTC CPU-minute quota for this tenant; overrides the
    /// default in `FERRIS_TENANT_MAX_CPU_MINUTES_PER_DAY` when set.
    #[serde(default)]
    pub max_cpu_minutes_per_day: Option<u64>,
    /// Optional CAS byte quota for this tenant; overrides
    /// `FERRIS_TENANT_CAS_MAX_BYTES` when set.
    #[serde(default)]
    pub max_cas_bytes: Option<u64>,
    /// Whether this repository's BES builds, targets, tests, and referenced
    /// blobs are readable anonymously (read-only) without signing in.
    #[serde(default)]
    pub public_bes: bool,
    /// Whether this repository may invoke `Execution/Execute` and
    /// `Execution/WaitExecution`. Defaults to `true`; set to `false` for
    /// remote-cache + BES pilots with no public execution pool.
    #[serde(default = "default_true")]
    pub allow_execute: bool,
    /// Whether this repository may invoke
    /// `build.bazel.remote.asset.v1.Fetch/FetchBlob` via the remote downloader.
    /// Defaults to `false` (strict opt-in per tenant).
    #[serde(default)]
    pub allow_remote_downloader: bool,
    /// Whether this repository may produce and consume warm Bazel snapshots
    /// via isolated OSS warm runners. Defaults to `false` (strict opt-in).
    #[serde(default)]
    pub allow_warm_runners: bool,
    /// Optional native GitHub CI policy (Linux `arm64` pods managed directly
    /// by FerrisBuild without GitHub Actions).
    #[serde(default)]
    pub native_ci: Option<NativeCiPolicy>,
}

/// Claims read from a cryptographically verified GitHub Actions OIDC JWT.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitHubClaims {
    pub iss: String,
    pub exp: u64,
    pub nbf: u64,
    #[serde(default)]
    pub repository_id: Option<String>,
    #[serde(default)]
    pub repository_owner_id: Option<String>,
    #[serde(default)]
    pub event_name: Option<String>,
    #[serde(rename = "ref", default)]
    pub git_ref: Option<String>,
    #[serde(default)]
    pub job_workflow_ref: Option<String>,
    #[serde(default)]
    pub run_id: Option<String>,
}

/// Why a [`GitHubOidcConfig`] is invalid at startup.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum GitHubConfigError {
    #[error("github oidc issuer must not be empty")]
    EmptyIssuer,

    #[error("github oidc audience must not be empty")]
    EmptyAudience,

    #[error("invalid tenant name {0:?}")]
    InvalidTenant(String),

    #[error("repository_id {0:?} for tenant {1} must be non-empty ASCII digits")]
    InvalidRepositoryId(String, String),

    #[error("repository_owner_id {0:?} for tenant {1} must be non-empty ASCII digits")]
    InvalidRepositoryOwnerId(String, String),

    #[error("duplicate repository_id {0:?} in github oidc config")]
    DuplicateRepositoryId(String),

    #[error("duplicate tenant {0:?} in github oidc config")]
    DuplicateTenant(String),

    #[error("invalid default_branch {0:?} for tenant {1}")]
    InvalidDefaultBranch(String, String),

    #[error("tenant {0} must configure at least one allowed_workflow_ref_prefixes entry")]
    EmptyWorkflowPrefixes(String),

    #[error("workflow ref prefix {0:?} for tenant {1} must pin a workflow path ending with '@'")]
    InvalidWorkflowPrefix(String, String),

    #[error("max_cpu_minutes_per_day for tenant {0} must be greater than zero")]
    ZeroCpuQuota(String),

    #[error("max_cas_bytes for tenant {0} must be greater than zero")]
    ZeroCasQuota(String),

    #[error("native_ci.enabled for tenant {0} requires public_bes = true")]
    NativeCiRequiresPublicBes(String),

    #[error("invalid native_ci configuration for tenant {0}: {1}")]
    InvalidNativeCi(String, &'static str),

    #[error("invalid github oidc config json: {0}")]
    InvalidJson(String),
}

/// Why a verified GitHub Actions OIDC JWT was refused by repository policy.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum GitHubPolicyError {
    #[error("pull_request_target tokens are forbidden")]
    PullRequestTargetForbidden,

    #[error("tenant {0} is disabled by kill switch")]
    TenantDisabled(String),

    #[error("missing required GitHub OIDC claim {0}")]
    MissingClaim(&'static str),

    #[error("repository_id={repository_id} owner_id={owner_id} is not authorized")]
    RepositoryNotAllowed {
        repository_id: String,
        owner_id: String,
    },

    #[error("job_workflow_ref {0:?} is not authorized for tenant {1}")]
    WorkflowNotAllowed(String, String),

    #[error("event_name {0:?} is not authorized for tenant {1}")]
    EventNotAllowed(String, String),

    #[error("ref {0:?} is not authorized for event {1:?} in tenant {2}")]
    RefNotAllowed(String, String, String),
}

fn is_ascii_digits(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
}

impl GitHubOidcConfig {
    /// Deserializes and validates a [`GitHubOidcConfig`] JSON payload.
    pub fn parse_json(raw: &str) -> Result<Self, GitHubConfigError> {
        let config: Self = serde_json::from_str(raw)
            .map_err(|err| GitHubConfigError::InvalidJson(err.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    /// Checks every invariant required before accepting tokens against this
    /// configuration.
    pub fn validate(&self) -> Result<(), GitHubConfigError> {
        if self.issuer.trim().is_empty() || self.issuer != self.issuer.trim() {
            return Err(GitHubConfigError::EmptyIssuer);
        }
        if self.audience.trim().is_empty() || self.audience != self.audience.trim() {
            return Err(GitHubConfigError::EmptyAudience);
        }
        let mut seen_repos = HashSet::new();
        let mut seen_tenants = HashSet::new();
        for repo in &self.repos {
            let Some(tenant) = Tenant::parse(&repo.tenant) else {
                return Err(GitHubConfigError::InvalidTenant(repo.tenant.clone()));
            };
            if !seen_tenants.insert(tenant) {
                return Err(GitHubConfigError::DuplicateTenant(repo.tenant.clone()));
            }
            if !is_ascii_digits(&repo.repository_id) {
                return Err(GitHubConfigError::InvalidRepositoryId(
                    repo.repository_id.clone(),
                    repo.tenant.clone(),
                ));
            }
            if !is_ascii_digits(&repo.repository_owner_id) {
                return Err(GitHubConfigError::InvalidRepositoryOwnerId(
                    repo.repository_owner_id.clone(),
                    repo.tenant.clone(),
                ));
            }
            if !seen_repos.insert(repo.repository_id.as_str()) {
                return Err(GitHubConfigError::DuplicateRepositoryId(
                    repo.repository_id.clone(),
                ));
            }
            if repo.default_branch.trim().is_empty()
                || repo.default_branch != repo.default_branch.trim()
                || repo.default_branch.starts_with("refs/")
                || repo.default_branch.chars().any(char::is_whitespace)
            {
                return Err(GitHubConfigError::InvalidDefaultBranch(
                    repo.default_branch.clone(),
                    repo.tenant.clone(),
                ));
            }
            if repo.allowed_workflow_ref_prefixes.is_empty() {
                return Err(GitHubConfigError::EmptyWorkflowPrefixes(
                    repo.tenant.clone(),
                ));
            }
            for prefix in &repo.allowed_workflow_ref_prefixes {
                let valid = prefix
                    .strip_suffix('@')
                    .is_some_and(|path| !path.is_empty() && !path.contains('@'))
                    && !prefix.chars().any(char::is_whitespace);
                if !valid {
                    return Err(GitHubConfigError::InvalidWorkflowPrefix(
                        prefix.clone(),
                        repo.tenant.clone(),
                    ));
                }
            }
            if repo.max_cpu_minutes_per_day == Some(0) {
                return Err(GitHubConfigError::ZeroCpuQuota(repo.tenant.clone()));
            }
            if repo.max_cas_bytes == Some(0) {
                return Err(GitHubConfigError::ZeroCasQuota(repo.tenant.clone()));
            }
            if let Some(native_ci) = &repo.native_ci {
                validate_native_ci(&repo.tenant, repo.public_bes, native_ci)?;
            }
        }
        Ok(())
    }

    /// Whether `tenant` is disabled by the repository kill switch.
    pub fn is_tenant_disabled(&self, tenant: &Tenant) -> bool {
        if tenant.is_shared() {
            return false;
        }
        self.repos
            .iter()
            .any(|repo| repo.tenant == tenant.as_str() && repo.disabled)
    }

    /// Whether `tenant` is allowed to invoke `Execution/Execute` and
    /// `Execution/WaitExecution`. Fails closed for unknown tenants.
    pub fn is_execute_allowed(&self, tenant: &Tenant) -> bool {
        if tenant.is_shared() {
            return false;
        }
        self.repos
            .iter()
            .find(|repo| repo.tenant == tenant.as_str())
            .is_some_and(|repo| repo.allow_execute)
    }

    /// Whether `tenant` is allowed to invoke
    /// `build.bazel.remote.asset.v1.Fetch/FetchBlob`. Fails closed for unknown
    /// tenants and for [`Tenant::Shared`].
    pub fn is_remote_downloader_allowed(&self, tenant: &Tenant) -> bool {
        if tenant.is_shared() {
            return false;
        }
        self.repos
            .iter()
            .find(|repo| repo.tenant == tenant.as_str())
            .is_some_and(|repo| repo.allow_remote_downloader)
    }

    /// Whether `tenant` is opted into OSS warm runners and not disabled by the
    /// live kill switch. Fails closed for unknown tenants and for
    /// [`Tenant::Shared`].
    pub fn is_warm_runners_allowed(&self, tenant: &Tenant) -> bool {
        if tenant.is_shared() {
            return false;
        }
        self.repos
            .iter()
            .find(|repo| repo.tenant == tenant.as_str())
            .is_some_and(|repo| repo.allow_warm_runners && !repo.disabled)
    }

    /// Returns the configured [`GitHubRepoPolicy`] for `tenant`, if any.
    pub fn repo_policy_for_tenant(&self, tenant: &Tenant) -> Option<&GitHubRepoPolicy> {
        if tenant.is_shared() {
            return None;
        }
        self.repos
            .iter()
            .find(|repo| repo.tenant == tenant.as_str())
    }

    /// Returns the active [`NativeCiPolicy`] for `tenant` only when the
    /// repository is not disabled, has `public_bes: true`, and has
    /// `native_ci.enabled: true`.
    pub fn active_native_ci(
        &self,
        tenant: &Tenant,
    ) -> Option<(&GitHubRepoPolicy, &NativeCiPolicy)> {
        let repo = self.repo_policy_for_tenant(tenant)?;
        if repo.disabled || !repo.public_bes {
            return None;
        }
        let native_ci = repo.native_ci.as_ref().filter(|cfg| cfg.enabled)?;
        Some((repo, native_ci))
    }

    /// Whether at least one enabled, non-disabled repository has native GitHub
    /// CI active.
    pub fn has_any_native_ci_enabled(&self) -> bool {
        self.repos.iter().any(|repo| {
            !repo.disabled
                && repo.public_bes
                && repo.native_ci.as_ref().is_some_and(|cfg| cfg.enabled)
        })
    }

    /// Optional per-repository daily UTC CPU-minute quota for `tenant`.
    pub fn cpu_limit_minutes(&self, tenant: &Tenant) -> Option<u64> {
        if tenant.is_shared() {
            return None;
        }
        self.repos
            .iter()
            .find(|repo| repo.tenant == tenant.as_str())
            .and_then(|repo| repo.max_cpu_minutes_per_day)
    }

    /// Optional per-repository CAS byte quota for `tenant`.
    pub fn cas_limit_bytes(&self, tenant: &Tenant) -> Option<u64> {
        if tenant.is_shared() {
            return None;
        }
        self.repos
            .iter()
            .find(|repo| repo.tenant == tenant.as_str())
            .and_then(|repo| repo.max_cas_bytes)
    }

    /// Sorted, deduplicated tenants whose BES data is exposed for anonymous
    /// read-only browsing (`public_bes: true`).
    pub fn public_bes_tenants(&self) -> Vec<Tenant> {
        let mut tenants: Vec<Tenant> = self
            .repos
            .iter()
            .filter(|repo| repo.public_bes)
            .filter_map(|repo| Tenant::parse(&repo.tenant))
            .collect();
        tenants.sort();
        tenants.dedup();
        tenants
    }

    /// Maps verified GitHub Actions OIDC claims to a tenant-scoped
    /// [`Principal`] with [`IssuerKind::GitHub`].
    pub fn evaluate(&self, claims: &GitHubClaims) -> Result<Principal, GitHubPolicyError> {
        let event_name = claims
            .event_name
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or(GitHubPolicyError::MissingClaim("event_name"))?;
        if event_name == "pull_request_target" {
            return Err(GitHubPolicyError::PullRequestTargetForbidden);
        }

        let repository_id = claims
            .repository_id
            .as_deref()
            .filter(|value| is_ascii_digits(value))
            .ok_or(GitHubPolicyError::MissingClaim("repository_id"))?;
        let owner_id = claims
            .repository_owner_id
            .as_deref()
            .filter(|value| is_ascii_digits(value))
            .ok_or(GitHubPolicyError::MissingClaim("repository_owner_id"))?;
        let git_ref = claims
            .git_ref
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or(GitHubPolicyError::MissingClaim("ref"))?;
        let workflow_ref = claims
            .job_workflow_ref
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or(GitHubPolicyError::MissingClaim("job_workflow_ref"))?;

        let policy = self
            .repos
            .iter()
            .find(|repo| {
                repo.repository_id == repository_id && repo.repository_owner_id == owner_id
            })
            .ok_or_else(|| GitHubPolicyError::RepositoryNotAllowed {
                repository_id: repository_id.to_string(),
                owner_id: owner_id.to_string(),
            })?;

        if policy.disabled {
            return Err(GitHubPolicyError::TenantDisabled(policy.tenant.clone()));
        }

        if !policy
            .allowed_workflow_ref_prefixes
            .iter()
            .any(|prefix| workflow_ref.starts_with(prefix))
        {
            return Err(GitHubPolicyError::WorkflowNotAllowed(
                workflow_ref.to_string(),
                policy.tenant.clone(),
            ));
        }

        let default_ref = format!("refs/heads/{}", policy.default_branch);
        let (role, default_branch) = match event_name {
            "push" => {
                if git_ref == default_ref {
                    (Role::Client, true)
                } else if policy.allow_release_tags && git_ref.starts_with("refs/tags/") {
                    (Role::Client, false)
                } else {
                    return Err(GitHubPolicyError::RefNotAllowed(
                        git_ref.to_string(),
                        event_name.to_string(),
                        policy.tenant.clone(),
                    ));
                }
            }
            "workflow_dispatch" => {
                if git_ref == default_ref {
                    (Role::Client, true)
                } else {
                    return Err(GitHubPolicyError::RefNotAllowed(
                        git_ref.to_string(),
                        event_name.to_string(),
                        policy.tenant.clone(),
                    ));
                }
            }
            "pull_request" => {
                if git_ref.starts_with("refs/pull/") {
                    (policy.pr_role.into_role(), false)
                } else {
                    return Err(GitHubPolicyError::RefNotAllowed(
                        git_ref.to_string(),
                        event_name.to_string(),
                        policy.tenant.clone(),
                    ));
                }
            }
            other => {
                return Err(GitHubPolicyError::EventNotAllowed(
                    other.to_string(),
                    policy.tenant.clone(),
                ));
            }
        };

        let tenant = Tenant::parse(&policy.tenant)
            .expect("GitHubOidcConfig::validate guarantees valid tenant names");
        let run_id = claims
            .run_id
            .as_deref()
            .filter(|value| !value.is_empty())
            .unwrap_or("unknown");

        Ok(Principal {
            role,
            name: format!("github:{repository_id}:{run_id}"),
            membership: Membership::Of(vec![tenant]),
            sandboxes: false,
            readonly: role != Role::Client,
            issuer: IssuerKind::GitHub { default_branch },
            worker_pool: crate::principal::WorkerPool::default_pool(),
            native_ci: None,
        })
    }
}

fn is_valid_ci_slug(value: &str) -> bool {
    let edges_ok = value
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && value
            .bytes()
            .last()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    !value.is_empty()
        && value.len() <= 63
        && edges_ok
        && value.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

fn validate_native_ci(
    tenant: &str,
    public_bes: bool,
    native_ci: &NativeCiPolicy,
) -> Result<(), GitHubConfigError> {
    if native_ci.enabled && !public_bes {
        return Err(GitHubConfigError::NativeCiRequiresPublicBes(
            tenant.to_string(),
        ));
    }
    if !is_valid_ci_slug(&native_ci.pool) {
        return Err(GitHubConfigError::InvalidNativeCi(
            tenant.to_string(),
            "pool must be a lowercase Kubernetes label slug",
        ));
    }
    if native_ci.allowed_images.is_empty() {
        return Err(GitHubConfigError::InvalidNativeCi(
            tenant.to_string(),
            "allowed_images must contain at least one image",
        ));
    }
    for (alias, image) in &native_ci.allowed_images {
        if !is_valid_ci_slug(alias) {
            return Err(GitHubConfigError::InvalidNativeCi(
                tenant.to_string(),
                "allowed_images alias must be a lowercase slug",
            ));
        }
        if image.is_empty() || image.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(GitHubConfigError::InvalidNativeCi(
                tenant.to_string(),
                "allowed_images value must be a non-empty OCI reference without whitespace",
            ));
        }
    }
    if !native_ci
        .allowed_images
        .contains_key(&native_ci.default_image)
    {
        return Err(GitHubConfigError::InvalidNativeCi(
            tenant.to_string(),
            "default_image must name a key in allowed_images",
        ));
    }
    if native_ci.max_concurrent_runs == 0 {
        return Err(GitHubConfigError::InvalidNativeCi(
            tenant.to_string(),
            "max_concurrent_runs must be greater than zero",
        ));
    }
    if native_ci.max_concurrent_jobs == 0 {
        return Err(GitHubConfigError::InvalidNativeCi(
            tenant.to_string(),
            "max_concurrent_jobs must be greater than zero",
        ));
    }
    if native_ci.max_jobs_per_run == 0 {
        return Err(GitHubConfigError::InvalidNativeCi(
            tenant.to_string(),
            "max_jobs_per_run must be greater than zero",
        ));
    }
    if native_ci.max_job_timeout_secs < 60 {
        return Err(GitHubConfigError::InvalidNativeCi(
            tenant.to_string(),
            "max_job_timeout_secs must be at least 60 seconds",
        ));
    }
    if native_ci.scheduling_timeout_secs < 30 {
        return Err(GitHubConfigError::InvalidNativeCi(
            tenant.to_string(),
            "scheduling_timeout_secs must be at least 30 seconds",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_config() -> GitHubOidcConfig {
        GitHubOidcConfig {
            issuer: DEFAULT_GITHUB_OIDC_ISSUER.to_string(),
            audience: "https://rbe.example.com".to_string(),
            repos: vec![GitHubRepoPolicy {
                tenant: "gh-rules-vite".to_string(),
                repository_id: "1398659858".to_string(),
                repository_owner_id: "13787208".to_string(),
                default_branch: "main".to_string(),
                allow_release_tags: false,
                pr_role: GitHubPrRole::Developer,
                allowed_workflow_ref_prefixes: vec![
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@".to_string(),
                ],
                disabled: false,
                max_cpu_minutes_per_day: None,
                max_cas_bytes: None,
                public_bes: false,
                allow_execute: true,
                allow_remote_downloader: false,
                allow_warm_runners: false,
                native_ci: None,
            }],
        }
    }

    fn sample_claims(event_name: &str, git_ref: &str) -> GitHubClaims {
        GitHubClaims {
            iss: DEFAULT_GITHUB_OIDC_ISSUER.to_string(),
            exp: 2_000_000_000,
            nbf: 1_999_999_000,
            repository_id: Some("1398659858".to_string()),
            repository_owner_id: Some("13787208".to_string()),
            event_name: Some(event_name.to_string()),
            git_ref: Some(git_ref.to_string()),
            job_workflow_ref: Some(format!(
                "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@{git_ref}"
            )),
            run_id: Some("4242".to_string()),
        }
    }

    #[test]
    fn valid_config_passes_and_malformed_entries_are_rejected() {
        let valid = sample_config();
        assert!(valid.validate().is_ok());

        let mut empty_aud = valid.clone();
        empty_aud.audience = "  ".to_string();
        assert_eq!(empty_aud.validate(), Err(GitHubConfigError::EmptyAudience));

        let mut bad_repo_id = valid.clone();
        bad_repo_id.repos[0].repository_id = "xangcastle/rules_vite".to_string();
        assert!(matches!(
            bad_repo_id.validate(),
            Err(GitHubConfigError::InvalidRepositoryId(_, _))
        ));

        let mut bad_owner_id = valid.clone();
        bad_owner_id.repos[0].repository_owner_id = String::new();
        assert!(matches!(
            bad_owner_id.validate(),
            Err(GitHubConfigError::InvalidRepositoryOwnerId(_, _))
        ));

        let mut bad_prefix = valid.clone();
        bad_prefix.repos[0].allowed_workflow_ref_prefixes =
            vec!["xangcastle/rules_vite/.github/workflows/ferris".to_string()];
        assert!(matches!(
            bad_prefix.validate(),
            Err(GitHubConfigError::InvalidWorkflowPrefix(_, _))
        ));

        let mut trailing_ref_prefix = valid.clone();
        trailing_ref_prefix.repos[0].allowed_workflow_ref_prefixes = vec![
            "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@refs/heads/main".to_string(),
        ];
        assert!(matches!(
            trailing_ref_prefix.validate(),
            Err(GitHubConfigError::InvalidWorkflowPrefix(_, _))
        ));

        let mut extra_at_prefix = valid.clone();
        extra_at_prefix.repos[0].allowed_workflow_ref_prefixes =
            vec!["xangcastle/rules_vite/.github/workflows/ferris-ci.yml@@".to_string()];
        assert!(matches!(
            extra_at_prefix.validate(),
            Err(GitHubConfigError::InvalidWorkflowPrefix(_, _))
        ));

        let mut dup_tenant = valid.clone();
        let mut second_repo = dup_tenant.repos[0].clone();
        second_repo.repository_id = "1494327145".to_string();
        dup_tenant.repos.push(second_repo);
        assert_eq!(
            dup_tenant.validate(),
            Err(GitHubConfigError::DuplicateTenant(
                "gh-rules-vite".to_string()
            ))
        );

        let mut dup_repo = valid.clone();
        let mut second_tenant = dup_repo.repos[0].clone();
        second_tenant.tenant = "gh-other".to_string();
        dup_repo.repos.push(second_tenant);
        assert!(matches!(
            dup_repo.validate(),
            Err(GitHubConfigError::DuplicateRepositoryId(_))
        ));
    }

    #[test]
    fn push_and_workflow_dispatch_on_default_branch_grant_client_role() {
        let config = sample_config();
        for event in ["push", "workflow_dispatch"] {
            let principal = config
                .evaluate(&sample_claims(event, "refs/heads/main"))
                .unwrap();
            assert_eq!(principal.role, Role::Client);
            assert_eq!(
                principal.issuer,
                IssuerKind::GitHub {
                    default_branch: true
                }
            );
            assert_eq!(principal.name, "github:1398659858:4242");
            assert_eq!(
                principal.membership,
                Membership::Of(vec![Tenant::parse("gh-rules-vite").unwrap()])
            );
            assert!(!principal.sandboxes);
            assert!(!principal.readonly);
        }
    }

    #[test]
    fn pull_request_grants_developer_role_by_default() {
        let config = sample_config();
        let principal = config
            .evaluate(&sample_claims("pull_request", "refs/pull/12/merge"))
            .unwrap();
        assert_eq!(principal.role, Role::Developer);
        assert_eq!(
            principal.issuer,
            IssuerKind::GitHub {
                default_branch: false
            }
        );
        assert!(principal.readonly);
        assert!(!principal.sandboxes);
    }

    #[test]
    fn pull_request_target_is_always_refused() {
        let config = sample_config();
        assert_eq!(
            config.evaluate(&sample_claims("pull_request_target", "refs/heads/main")),
            Err(GitHubPolicyError::PullRequestTargetForbidden)
        );
    }

    #[test]
    fn mismatched_numeric_ids_workflow_or_branch_are_refused() {
        let config = sample_config();

        let mut wrong_repo = sample_claims("push", "refs/heads/main");
        wrong_repo.repository_id = Some("9999999".to_string());
        assert!(matches!(
            config.evaluate(&wrong_repo),
            Err(GitHubPolicyError::RepositoryNotAllowed { .. })
        ));

        let mut wrong_owner = sample_claims("push", "refs/heads/main");
        wrong_owner.repository_owner_id = Some("8888888".to_string());
        assert!(matches!(
            config.evaluate(&wrong_owner),
            Err(GitHubPolicyError::RepositoryNotAllowed { .. })
        ));

        let mut wrong_workflow = sample_claims("push", "refs/heads/main");
        wrong_workflow.job_workflow_ref =
            Some("xangcastle/rules_vite/.github/workflows/other.yml@refs/heads/main".to_string());
        assert!(matches!(
            config.evaluate(&wrong_workflow),
            Err(GitHubPolicyError::WorkflowNotAllowed(_, _))
        ));

        assert!(matches!(
            config.evaluate(&sample_claims("push", "refs/heads/feature")),
            Err(GitHubPolicyError::RefNotAllowed(_, _, _))
        ));

        assert!(matches!(
            config.evaluate(&sample_claims("push", "refs/tags/v1.0.0")),
            Err(GitHubPolicyError::RefNotAllowed(_, _, _))
        ));

        assert!(matches!(
            config.evaluate(&sample_claims("issue_comment", "refs/heads/main")),
            Err(GitHubPolicyError::EventNotAllowed(_, _))
        ));
    }

    #[test]
    fn release_tags_are_accepted_only_when_enabled() {
        let mut config = sample_config();
        config.repos[0].allow_release_tags = true;
        let principal = config
            .evaluate(&sample_claims("push", "refs/tags/v1.2.3"))
            .unwrap();
        assert_eq!(principal.role, Role::Client);
    }

    #[test]
    fn disabled_repo_is_refused_by_kill_switch_and_zero_cpu_quota_is_rejected() {
        let mut config = sample_config();
        config.repos[0].disabled = true;
        assert!(config.validate().is_ok());
        assert!(config.is_tenant_disabled(&Tenant::parse("gh-rules-vite").unwrap()));
        assert!(!config.is_tenant_disabled(&Tenant::shared()));
        assert_eq!(
            config.evaluate(&sample_claims("push", "refs/heads/main")),
            Err(GitHubPolicyError::TenantDisabled(
                "gh-rules-vite".to_string()
            ))
        );

        let mut zero_quota = sample_config();
        zero_quota.repos[0].max_cpu_minutes_per_day = Some(0);
        assert_eq!(
            zero_quota.validate(),
            Err(GitHubConfigError::ZeroCpuQuota("gh-rules-vite".to_string()))
        );

        let mut readonly_pr = sample_config();
        readonly_pr.repos[0].pr_role = GitHubPrRole::ReadOnly;
        let principal = readonly_pr
            .evaluate(&sample_claims("pull_request", "refs/pull/5/merge"))
            .unwrap();
        assert_eq!(principal.role, Role::ReadOnly);
        assert!(principal.readonly);
        assert!(!principal.issuer.is_github_default_branch());

        let mut client_pr_and_tags = sample_config();
        client_pr_and_tags.repos[0].pr_role = GitHubPrRole::Client;
        client_pr_and_tags.repos[0].allow_release_tags = true;
        let pr_client = client_pr_and_tags
            .evaluate(&sample_claims("pull_request", "refs/pull/7/merge"))
            .unwrap();
        assert_eq!(pr_client.role, Role::Client);
        assert!(!pr_client.readonly);
        assert_eq!(
            pr_client.issuer,
            IssuerKind::GitHub {
                default_branch: false
            }
        );
        let tag_client = client_pr_and_tags
            .evaluate(&sample_claims("push", "refs/tags/v1.0.0"))
            .unwrap();
        assert_eq!(tag_client.role, Role::Client);
        assert!(!tag_client.readonly);
        assert_eq!(
            tag_client.issuer,
            IssuerKind::GitHub {
                default_branch: false
            }
        );

        let mut zero_cas = sample_config();
        zero_cas.repos[0].max_cas_bytes = Some(0);
        assert_eq!(
            zero_cas.validate(),
            Err(GitHubConfigError::ZeroCasQuota("gh-rules-vite".to_string()))
        );

        let mut cas_quota = sample_config();
        cas_quota.repos[0].max_cas_bytes = Some(1_048_576);
        assert!(cas_quota.validate().is_ok());
        assert_eq!(
            cas_quota.cas_limit_bytes(&Tenant::parse("gh-rules-vite").unwrap()),
            Some(1_048_576)
        );
        assert_eq!(cas_quota.cas_limit_bytes(&Tenant::shared()), None);
    }

    #[test]
    fn allow_execute_can_be_disabled_per_tenant() {
        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        let default_cfg = sample_config();
        assert!(default_cfg.repos[0].allow_execute);
        assert!(default_cfg.is_execute_allowed(&tenant));
        assert!(!default_cfg.is_execute_allowed(&Tenant::shared()));
        assert!(!default_cfg.is_execute_allowed(&Tenant::parse("gh-unknown").unwrap()));

        let mut cache_only = sample_config();
        cache_only.repos[0].allow_execute = false;
        assert!(cache_only.validate().is_ok());
        assert!(!cache_only.is_execute_allowed(&tenant));
    }

    #[test]
    fn allow_remote_downloader_defaults_false_and_opts_in_per_tenant() {
        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        let default_cfg = sample_config();
        assert!(!default_cfg.repos[0].allow_remote_downloader);
        assert!(!default_cfg.is_remote_downloader_allowed(&tenant));
        assert!(!default_cfg.is_remote_downloader_allowed(&Tenant::shared()));
        assert!(!default_cfg.is_remote_downloader_allowed(&Tenant::parse("gh-unknown").unwrap()));

        let mut opted_in = sample_config();
        opted_in.repos[0].allow_remote_downloader = true;
        assert!(opted_in.validate().is_ok());
        assert!(opted_in.is_remote_downloader_allowed(&tenant));
        assert!(!opted_in.is_remote_downloader_allowed(&Tenant::shared()));
    }

    #[test]
    fn allow_warm_runners_defaults_false_and_respects_kill_switch() {
        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        let default_cfg = sample_config();
        assert!(!default_cfg.repos[0].allow_warm_runners);
        assert!(!default_cfg.is_warm_runners_allowed(&tenant));
        assert!(!default_cfg.is_warm_runners_allowed(&Tenant::shared()));
        assert!(!default_cfg.is_warm_runners_allowed(&Tenant::parse("gh-unknown").unwrap()));

        let mut opted_in = sample_config();
        opted_in.repos[0].allow_warm_runners = true;
        assert!(opted_in.validate().is_ok());
        assert!(opted_in.is_warm_runners_allowed(&tenant));
        assert!(!opted_in.is_warm_runners_allowed(&Tenant::shared()));

        opted_in.repos[0].disabled = true;
        assert!(!opted_in.is_warm_runners_allowed(&tenant));
    }

    #[test]
    fn native_ci_validation_requires_public_bes_and_defaults_to_trusted_only() {
        let raw = r#"{
            "audience": "https://rbe.example.com",
            "repos": [{
                "tenant": "gh-rules-vite",
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "public_bes": true,
                "allowed_workflow_ref_prefixes": ["acme/rules_vite/.github/workflows/ci.yml@"],
                "native_ci": {
                    "enabled": true,
                    "pool": "oss-github-ci",
                    "allowed_images": {
                        "default": "ghcr.io/ferrisbuild/ferris-ci-runner@sha256:abc"
                    },
                    "default_image": "default"
                }
            }]
        }"#;
        let cfg = GitHubOidcConfig::parse_json(raw).unwrap();
        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        let (_, native_ci) = cfg.active_native_ci(&tenant).unwrap();
        assert_eq!(native_ci.fork_policy, ForkPolicy::TrustedOnly);
        assert!(!native_ci.allow_warm_main);
        assert_eq!(native_ci.scheduling_timeout_secs, 300);
        assert_eq!(native_ci.max_job_timeout_secs, 1800);
        assert!(cfg.has_any_native_ci_enabled());

        let mut without_public_bes = cfg.clone();
        without_public_bes.repos[0].public_bes = false;
        assert!(matches!(
            without_public_bes.validate(),
            Err(GitHubConfigError::NativeCiRequiresPublicBes(t)) if t == "gh-rules-vite"
        ));

        let mut disabled_native_without_public_bes = without_public_bes;
        disabled_native_without_public_bes.repos[0]
            .native_ci
            .as_mut()
            .unwrap()
            .enabled = false;
        assert!(disabled_native_without_public_bes.validate().is_ok());
        assert!(!disabled_native_without_public_bes.has_any_native_ci_enabled());

        let mut bad_default_img = cfg.clone();
        bad_default_img.repos[0]
            .native_ci
            .as_mut()
            .unwrap()
            .default_image = "missing".into();
        assert!(matches!(
            bad_default_img.validate(),
            Err(GitHubConfigError::InvalidNativeCi(_, _))
        ));

        let mut disabled_repo = cfg;
        disabled_repo.repos[0].disabled = true;
        assert!(disabled_repo.active_native_ci(&tenant).is_none());
        assert!(!disabled_repo.has_any_native_ci_enabled());
    }
}
