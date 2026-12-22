//! Who is behind a call.

use std::fmt;
use std::sync::Arc;

use crate::tenant::Membership;

/// Longest worker pool name.
const MAX_POOL_LEN: usize = 63;

/// Isolated execution pool a worker belongs to and an action requires.
///
/// The default pool (`""`, displayed as `"default"`) serves primary/internal
/// workloads. Named pools (such as `"public"`) are strictly isolated by worker
/// credentials: a worker in a named pool only runs actions targeting that exact
/// pool, and a default worker never runs actions targeting a named pool.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WorkerPool(Arc<str>);

impl WorkerPool {
    /// Name of the isolated pool used by untrusted/public tenants.
    pub const PUBLIC: &'static str = "public";

    /// The default pool for internal workloads.
    pub fn default_pool() -> Self {
        Self(Arc::from(""))
    }

    /// The isolated public pool (`"public"`).
    pub fn public() -> Self {
        Self(Arc::from(Self::PUBLIC))
    }

    /// Parses a pool name: empty or `"default"` maps to [`Self::default_pool`];
    /// any other valid lowercase ASCII identifier (`[a-z0-9][a-z0-9_-]*`, up to
    /// 63 bytes) maps to a named isolated pool.
    pub fn parse(name: &str) -> Option<Self> {
        if name.is_empty() || name == "default" {
            return Some(Self::default_pool());
        }
        let valid_start = name
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
        let valid = name.len() <= MAX_POOL_LEN
            && valid_start
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'));
        valid.then(|| Self(Arc::from(name)))
    }

    /// Raw pool name (`""` for the default pool).
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Human-readable pool name (`"default"` for the default pool).
    pub fn name(&self) -> &str {
        if self.is_default() {
            "default"
        } else {
            &self.0
        }
    }

    /// Whether this is the default internal pool.
    pub fn is_default(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Display for WorkerPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Where a [`Principal`] came from, controlling which surfaces (HTTP vs gRPC)
/// and which gRPC services it may reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IssuerKind {
    /// Static tokens, worker tokens, and the primary interactive OIDC issuer
    /// (`FERRIS_OIDC_ISSUER` / Keycloak).
    #[default]
    Primary,
    /// A GitHub Actions OIDC token: restricted on gRPC to an explicit REAPI +
    /// BES allowlist and refused on HTTP with `403`, except that tokens minted
    /// directly on a `public_bes: true` repository's `default_branch`
    /// (`default_branch: true`) may publish dependency graph snapshots via
    /// `PUT /api/graphs/{workspace}`.
    GitHub {
        /// Whether the token was minted for a `push` or `workflow_dispatch`
        /// event directly on the repository's configured `default_branch`
        /// (`false` for `pull_request` events, even when `pr_role: "client"`,
        /// and for `refs/tags/*` release pushes).
        default_branch: bool,
    },
}

impl IssuerKind {
    /// Whether this credential came from GitHub Actions OIDC.
    pub fn is_github(self) -> bool {
        matches!(self, Self::GitHub { .. })
    }

    /// Whether this credential is a GitHub Actions OIDC token minted directly
    /// on the repository's configured default branch.
    pub fn is_github_default_branch(self) -> bool {
        matches!(
            self,
            Self::GitHub {
                default_branch: true
            }
        )
    }
}

/// Authoritative native GitHub CI run/job identity verified from a signed
/// `ferris_ci_v1` ephemeral token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeCiIdentity {
    pub jti: String,
    pub run_id: u64,
    pub attempt: u32,
    pub job_slug: String,
    pub job_name: String,
}

/// The credential behind a call: its [`Role`], the tenants it may act for,
/// and its name as the audit trail records it: `static:`, `worker:` plus the
/// first 8 hex digits of the token's SHA-256, `github:<repository_id>:<run_id>`,
/// `github-ci:<tenant>:<run_id>:<job_slug>`, or the issuer's principal prefix
/// (`keycloak:` by default) plus the user name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub role: Role,
    pub name: String,
    pub membership: Membership,
    /// May manage agent sandboxes: an issuer's token carrying
    /// `AuthConfig::sandbox_role`.
    pub sandboxes: bool,
    /// Read-only static token (`FERRIS_AUTH_READONLY_TOKENS`): forbidden from
    /// mutating HTTP endpoints such as graph publish/delete.
    pub readonly: bool,
    /// Origin of the credential: primary issuer/tokens or GitHub Actions OIDC.
    pub issuer: IssuerKind,
    /// Execution pool a [`Role::Worker`] credential is bound to; always
    /// [`WorkerPool::default_pool`] for non-worker principals.
    pub worker_pool: WorkerPool,
    /// Signed native GitHub CI identity when authenticated with `ferris_ci_v1`.
    pub native_ci: Option<NativeCiIdentity>,
}

/// What a gRPC credential may call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// CI and other static tokens: all services but the worker stream.
    Client,
    /// A user of the OIDC issuer: as [`Role::Client`], except writing the
    /// Action Cache.
    Developer,
    /// Read-only cache client: `GetCapabilities`, `GetActionResult`,
    /// `FindMissingBlobs`, `BatchReadBlobs`, `GetTree`, and `ByteStream/Read`
    /// only. Denies execution, cache writes, BES, Remote Asset, and worker
    /// streams.
    ReadOnly,
    /// A worker: the worker stream and the CAS only.
    Worker,
}
