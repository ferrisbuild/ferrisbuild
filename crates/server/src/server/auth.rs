//! Authentication of the HTTP and gRPC surfaces.
//!
//! Both accept the same primary credentials: a configured static token, or an
//! RS256 access token issued by the OpenID Connect issuer in
//! `FERRIS_OIDC_ISSUER` (or, for one more release, the Keycloak realm in
//! `RBE_KEYCLOAK_URL` and `RBE_KEYCLOAK_REALM`), whose signing keys come from
//! the `jwks_uri` of its discovery document. When `FERRIS_GITHUB_OIDC_CONFIG`
//! is configured, gRPC also accepts RS256 GitHub Actions OIDC tokens matching
//! the configured `audience` and numeric repository allowlist; GitHub tokens
//! are restricted on gRPC to an explicit REAPI + BES allowlist and refused on
//! HTTP with `403`, except that tokens minted directly on a `public_bes: true`
//! repository's configured `default_branch` (`push` / `workflow_dispatch`) may
//! publish dependency graph snapshots via `PUT /api/graphs/{workspace}`.
//! Without any issuer only static tokens are accepted.
//!
//! - HTTP (`FERRIS_AUTH_ENABLED`): `/api/*` and `/mcp` are protected. Probes
//!   (`/healthz`, `/readyz`, `/metrics`), the pull-through proxy and the SPA
//!   stay open: Bazel's downloader cannot do OIDC, and the SPA is useless
//!   without an authorized API.
//! - gRPC (`FERRIS_GRPC_AUTH_ENABLED`): every call to the REAPI, BES, Remote
//!   Asset and worker services is protected, except load-balancer health
//!   checks. Bazel presents the credential through `--credential_helper`, so
//!   the token never appears on a command line recorded by the BES.
//!
//! Over gRPC a credential has a [`Role`]. Worker tokens
//! (`FERRIS_AUTH_WORKER_TOKENS`) only reach the worker stream and the CAS; every
//! other credential reaches everything but the worker stream, so a client
//! token cannot register as a worker and receive other builds' actions, and
//! a worker token cannot write the Action Cache or read the BES. Keycloak
//! tokens, the developers' laptops, cannot write the Action Cache either:
//! only CI's static tokens publish results that every build then trusts.
//! Read-only static tokens (`FERRIS_AUTH_READONLY_TOKENS`) get the developers'
//! role, for headless clients that run code nobody reviewed, like the agent
//! sandboxes and the ferris-ci runs.
//!
//! A credential also carries the tenants it may act for (see
//! [`rbe_core::tenant`]), on gRPC calls and HTTP requests alike.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::{
    extract::{Request, State},
    http::{header, HeaderMap, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::RwLock;
use tonic::body::BoxBody;
use tracing::{debug, info, warn};

use crate::server::audit;
use anyhow::Context as _;
use futures::TryStreamExt as _;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use rbe_core::github_oidc::{
    GitHubClaims, GitHubOidcConfig, GitHubPolicyError, GitHubRepoPolicy, NativeCiPolicy,
};
use rbe_core::native_ci_token::{
    is_valid_jti, NativeCiTokenError, NativeCiTokenKeys, NATIVE_CI_TOKEN_PREFIX,
};
use rbe_core::principal::{IssuerKind, NativeCiIdentity, Principal, Role, WorkerPool};
use rbe_core::tenant::{Membership, TenancyConfig, Tenant};

/// Minimum spacing between JWKS fetches. A token signed with an unknown key
/// triggers at most one refetch per interval, so a flood of forged `kid`s
/// cannot turn into a flood of requests to Keycloak.
const JWKS_MIN_RETRY: Duration = Duration::from_secs(2);
const JWKS_HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// gRPC paths reachable without credentials: load-balancer health checks,
/// which cannot present a token.
const GRPC_OPEN_PATH_PREFIXES: &[&str] = &["/grpc.health.v1.Health/", "/AWS.ALB/"];

const WORKER_SERVICE_PREFIX: &str = "/ferris.rbe.worker.WorkerService/";

const UPDATE_ACTION_RESULT_PATH: &str =
    "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";

/// What a worker calls: its work stream, and the CAS it reads inputs from
/// and writes outputs to.
const WORKER_PATH_PREFIXES: &[&str] = &[
    WORKER_SERVICE_PREFIX,
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/",
    "/google.bytestream.ByteStream/",
];

/// Read-only REAPI methods reachable by [`Role::ReadOnly`] and GitHub Actions
/// OIDC credentials.
const CACHE_READ_PATHS: &[&str] = &[
    "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
    "/build.bazel.remote.execution.v2.ActionCache/GetActionResult",
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetTree",
    "/google.bytestream.ByteStream/Read",
];

/// Minimum interval between disk checks when reloading
/// `FERRIS_GITHUB_OIDC_CONFIG` in place for live kill-switch and quota updates.
const GITHUB_CONFIG_RELOAD_INTERVAL: Duration = Duration::from_secs(1);

/// Execution methods gated by [`GitHubRepoPolicy::allow_execute`] for GitHub
/// Actions OIDC credentials.
const GITHUB_EXEC_PATHS: &[&str] = &[
    "/build.bazel.remote.execution.v2.Execution/Execute",
    "/build.bazel.remote.execution.v2.Execution/WaitExecution",
];

/// Remote Asset API method gated by
/// [`GitHubRepoPolicy::allow_remote_downloader`] for GitHub Actions OIDC
/// credentials (`FetchDirectory` and `Push/*` remain denied).
const GITHUB_REMOTE_ASSET_PATHS: &[&str] = &["/build.bazel.remote.asset.v1.Fetch/FetchBlob"];

/// Write, execution, and BES methods reachable by trusted GitHub Actions OIDC
/// credentials (`Role::Client` and `Role::Developer`); `UpdateActionResult` is
/// granted separately to `Role::Client` only. `Fetch/FetchBlob` is gated by
/// [`GitHubRepoPolicy::allow_remote_downloader`]; `FetchDirectory`, `Push/*`,
/// `WorkerService/*`, and any future service stay denied by default.
const GITHUB_EXEC_AND_WRITE_PATHS: &[&str] = &[
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
    "/google.bytestream.ByteStream/Write",
    "/google.bytestream.ByteStream/QueryWriteStatus",
    "/build.bazel.remote.execution.v2.Execution/Execute",
    "/build.bazel.remote.execution.v2.Execution/WaitExecution",
    "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream",
    "/google.devtools.build.v1.PublishBuildEvent/PublishLifecycleEvent",
];

/// How long a Keycloak token stays trusted after its signature was verified,
/// never beyond its own `exp`. Every gRPC call carries the token, and an RS256
/// verification per CAS read would dominate the latency of small blobs.
const VERIFIED_TOKEN_TTL: Duration = Duration::from_secs(300);
const VERIFIED_TOKEN_CAPACITY: u64 = 10_000;
const CI_REVOKED_DIR: &str = "ci-revoked";
const CI_REVOKED_REFRESH_INTERVAL: Duration = Duration::from_secs(5);

/// Who may call the protected HTTP surfaces, from the `FERRIS_AUTH_*` and
/// `FERRIS_OIDC_*` environment.
#[derive(Debug, Clone)]
pub struct AuthConfig {
    /// When `false`, every HTTP request passes through unauthenticated.
    pub enabled: bool,
    /// When `false`, every gRPC call passes through unauthenticated.
    pub grpc_enabled: bool,
    /// The OpenID Connect issuer, exactly as its tokens carry it in `iss`;
    /// `None` when none is configured, and then no such token validates.
    pub issuer: Option<String>,
    /// Empty list accepts any `azp`; otherwise the token client must match.
    pub allowed_clients: Vec<String>,
    /// Realm role every Keycloak token must carry (`FERRIS_AUTH_REQUIRED_ROLE`);
    /// `None` accepts any user of the realm.
    pub required_role: Option<String>,
    /// Keycloak group every token must carry in its `groups` claim
    /// (`FERRIS_AUTH_REQUIRED_GROUP`), by name or full path; its subgroups count
    /// too. `None` accepts any group.
    pub required_group: Option<String>,
    /// Long-lived bearer tokens for headless clients that cannot run the
    /// Keycloak flow (e.g. the MCP client in an editor). Compared by SHA-256.
    pub static_tokens: Vec<String>,
    /// Static tokens that may do everything a Keycloak user may, but not write
    /// the Action Cache. A token also listed in `static_tokens` is read-only.
    pub readonly_tokens: Vec<String>,
    /// Tenant-scoped read-only tokens (`<tenant>:<token>`) for warm runner
    /// sidecars (`FERRIS_AUTH_WARM_READER_TOKENS`): admitted only when
    /// `<tenant>` has `allow_warm_runners: true` and is not disabled, and only
    /// on `GET /api/warm-images`, `POST /api/cas/urls`, and gRPC
    /// `CACHE_READ_PATHS`.
    pub warm_reader_tokens: Vec<String>,
    /// Tenant-scoped producer tokens (`<tenant>:<token>`) for isolated OSS
    /// snapshot producers (`FERRIS_AUTH_WARM_PRODUCER_TOKENS`): admitted only
    /// when `<tenant>` has `allow_warm_runners: true` and is not disabled,
    /// restricted on HTTP to `POST /api/warm-leases`, `POST /api/cas/urls`, and
    /// `PUT /api/cas/blobs/{hash}/{size}`, and gated on gRPC by the same
    /// public-tenant allowlist and `allow_execute`/`allow_remote_downloader`
    /// flags as GitHub OIDC principals, regardless of `FERRIS_TENANT_GROUPS`.
    pub warm_producer_tokens: Vec<String>,
    /// Bearer tokens of the workers, the only credentials that may open the
    /// worker stream. A token also listed in `static_tokens` is a worker
    /// token only.
    pub worker_tokens: Vec<String>,
    /// How credentials map to tenants; off unless configured.
    pub tenancy: TenancyConfig,
    /// Realm role that lets a Keycloak token manage agent sandboxes
    /// (`FERRIS_SANDBOX_ROLE`); `None` lets no token.
    pub sandbox_role: Option<String>,
    /// Where the issuer's tokens carry roles, groups, client and user.
    pub claims: ClaimMapping,
    /// Optional GitHub Actions OIDC issuer and repository policy loaded from
    /// `FERRIS_GITHUB_OIDC_CONFIG`.
    pub github_oidc: Option<GitHubOidcConfig>,
    /// File path of `FERRIS_GITHUB_OIDC_CONFIG` when loaded from disk, polled
    /// for live kill-switch and quota updates without restarting the server.
    pub github_oidc_path: Option<PathBuf>,
    /// Tenants whose BES data is readable anonymously (read-only) over HTTP,
    /// from `FERRIS_PUBLIC_BES_TENANTS` (merged with `public_bes: true` entries
    /// in `FERRIS_GITHUB_OIDC_CONFIG`).
    pub public_bes_tenants: Vec<Tenant>,
    /// Shared 32-byte HMAC-SHA256 key set for `ferris_ci_v1` ephemeral tokens
    /// (`FERRIS_CI_TOKEN_KEY_FILE` + optional `FERRIS_CI_TOKEN_KEY_PREVIOUS_FILE`).
    pub native_ci_keys: Option<NativeCiTokenKeys>,
}

/// Where an issuer's access tokens carry what the server reads, from
/// `FERRIS_OIDC_*_CLAIM`. Each is a claim name, tried whole first and then as a
/// dotted path (`realm_access.roles`), so namespaced claims that are URLs
/// still work; the client and user names take a comma-separated list, the
/// first claim present winning. The defaults read Keycloak's tokens.
#[derive(Debug, Clone, PartialEq)]
pub struct ClaimMapping {
    /// `FERRIS_OIDC_ROLES_CLAIM`: Keycloak's realm roles; Entra's `roles`.
    pub roles: String,
    /// `FERRIS_OIDC_GROUPS_CLAIM`: `groups` in Keycloak, Okta and Entra.
    pub groups: String,
    /// `FERRIS_OIDC_CLIENT_CLAIM`: `azp`; Okta's `cid`, Entra v1's `appid`.
    pub client: Vec<String>,
    /// `FERRIS_OIDC_USERNAME_CLAIM`: `preferred_username`; the client stands in
    /// for a token without one, a service account's.
    pub user: Vec<String>,
    /// `FERRIS_OIDC_PRINCIPAL_PREFIX`: what a user's principal name starts with,
    /// `keycloak:` by default, which audit records and sandbox owners keep.
    pub principal_prefix: String,
}

impl Default for ClaimMapping {
    fn default() -> Self {
        Self {
            roles: "realm_access.roles".into(),
            groups: "groups".into(),
            client: vec!["azp".into()],
            user: vec!["preferred_username".into()],
            principal_prefix: "keycloak".into(),
        }
    }
}

impl ClaimMapping {
    fn from_env() -> Self {
        let var = rbe_core::env::non_blank;
        let default = Self::default();
        Self {
            roles: var("FERRIS_OIDC_ROLES_CLAIM").unwrap_or(default.roles),
            groups: var("FERRIS_OIDC_GROUPS_CLAIM").unwrap_or(default.groups),
            client: var("FERRIS_OIDC_CLIENT_CLAIM")
                .map(|list| comma_separated(&list))
                .unwrap_or(default.client),
            user: var("FERRIS_OIDC_USERNAME_CLAIM")
                .map(|list| comma_separated(&list))
                .unwrap_or(default.user),
            principal_prefix: var("FERRIS_OIDC_PRINCIPAL_PREFIX")
                .unwrap_or(default.principal_prefix),
        }
    }

    /// What the server reads from a validated token's claims.
    fn read(&self, raw: &serde_json::Value) -> Claims {
        let first = |names: &[String]| {
            names
                .iter()
                .find_map(|name| claim(raw, name).and_then(serde_json::Value::as_str))
                .map(str::to_string)
        };
        Claims {
            iss: raw["iss"].as_str().unwrap_or_default().to_string(),
            exp: raw["exp"].as_u64().unwrap_or_default(),
            client: first(&self.client),
            user: first(&self.user),
            roles: strings(claim(raw, &self.roles)),
            groups: strings(claim(raw, &self.groups)),
        }
    }
}

/// The claim `name` of `raw`: the key itself, or else a dotted path.
fn claim<'a>(raw: &'a serde_json::Value, name: &str) -> Option<&'a serde_json::Value> {
    raw.get(name)
        .or_else(|| name.split('.').try_fold(raw, |value, key| value.get(key)))
}

/// A claim's strings: the elements of a list, or a single string.
fn strings(value: Option<&serde_json::Value>) -> Vec<String> {
    match value {
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_string))
            .collect(),
        Some(serde_json::Value::String(one)) => vec![one.clone()],
        _ => Vec::new(),
    }
}

/// The non-empty, trimmed entries of a comma-separated list.
fn comma_separated(list: &str) -> Vec<String> {
    list.split(',')
        .map(|entry| entry.trim().to_string())
        .filter(|entry| !entry.is_empty())
        .collect()
}

/// Combines `FERRIS_AUTH_WORKER_TOKENS` with any optional raw tokens from
/// `FERRIS_AUTH_PUBLIC_WORKER_TOKEN` (bound to the `@public` worker pool).
fn combine_worker_tokens(worker_tokens_raw: &str, public_worker_token_raw: &str) -> Vec<String> {
    let mut tokens = comma_separated(worker_tokens_raw);
    for token in comma_separated(public_worker_token_raw) {
        if token.starts_with('@') {
            tokens.push(token);
        } else {
            tokens.push(format!("@public:{token}"));
        }
    }
    tokens
}

impl AuthConfig {
    /// Open configuration with HTTP and gRPC authentication disabled, never
    /// reading the process environment.
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            grpc_enabled: false,
            issuer: None,
            allowed_clients: Vec::new(),
            required_role: None,
            required_group: None,
            static_tokens: Vec::new(),
            readonly_tokens: Vec::new(),
            warm_reader_tokens: Vec::new(),
            warm_producer_tokens: Vec::new(),
            worker_tokens: Vec::new(),
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: Vec::new(),
            native_ci_keys: None,
        }
    }

    /// Loads [`AuthConfig`] from the process environment, failing if
    /// `FERRIS_GITHUB_OIDC_CONFIG` is set but unreadable or invalid.
    pub fn try_from_env() -> anyhow::Result<Self> {
        let flag = |name: &str| {
            rbe_core::env::var(name)
                .map(|v| v == "true" || v == "1")
                .unwrap_or(false)
        };
        let enabled = flag("FERRIS_AUTH_ENABLED");
        let grpc_enabled = flag("FERRIS_GRPC_AUTH_ENABLED");
        let issuer = rbe_core::oidc::issuer(|name| rbe_core::env::var(name).ok());
        if let Some(issuer) = issuer.as_ref().filter(|issuer| issuer.from_keycloak_names) {
            warn!(
                "RBE_KEYCLOAK_URL and RBE_KEYCLOAK_REALM are read as FERRIS_OIDC_ISSUER={}; set it, they stop being read in the next release",
                issuer.url
            );
        }
        let allowed_clients =
            comma_separated(&rbe_core::env::var("FERRIS_AUTH_ALLOWED_CLIENTS").unwrap_or_default());
        let non_blank = rbe_core::env::non_blank;
        let required_role = non_blank("FERRIS_AUTH_REQUIRED_ROLE");
        let required_group = non_blank("FERRIS_AUTH_REQUIRED_GROUP");
        let static_tokens =
            comma_separated(&rbe_core::env::var("FERRIS_AUTH_STATIC_TOKENS").unwrap_or_default());
        let worker_tokens = combine_worker_tokens(
            &rbe_core::env::var("FERRIS_AUTH_WORKER_TOKENS").unwrap_or_default(),
            &rbe_core::env::var("FERRIS_AUTH_PUBLIC_WORKER_TOKEN").unwrap_or_default(),
        );
        let readonly_tokens =
            comma_separated(&rbe_core::env::var("FERRIS_AUTH_READONLY_TOKENS").unwrap_or_default());
        let warm_reader_tokens = comma_separated(
            &rbe_core::env::var("FERRIS_AUTH_WARM_READER_TOKENS").unwrap_or_default(),
        );
        let warm_producer_tokens = comma_separated(
            &rbe_core::env::var("FERRIS_AUTH_WARM_PRODUCER_TOKENS").unwrap_or_default(),
        );
        let (tenancy, invalid) = TenancyConfig::from_env();
        if !invalid.is_empty() {
            warn!(
                "FERRIS_TENANT_GROUPS: skipping entries that are not <group>=<tenant>: {invalid:?}"
            );
        }
        let issuer = issuer.map(|issuer| issuer.url);
        let github_oidc_path = non_blank("FERRIS_GITHUB_OIDC_CONFIG").map(PathBuf::from);
        let github_oidc = match &github_oidc_path {
            Some(path) => Some(load_github_oidc_config(
                &path.to_string_lossy(),
                issuer.as_deref(),
            )?),
            None => None,
        };
        let mut public_bes_tenants = Vec::new();
        for entry in
            comma_separated(&rbe_core::env::var("FERRIS_PUBLIC_BES_TENANTS").unwrap_or_default())
        {
            match Tenant::parse(&entry) {
                Some(tenant) => public_bes_tenants.push(tenant),
                None => warn!("FERRIS_PUBLIC_BES_TENANTS: skipping invalid tenant {entry:?}"),
            }
        }
        public_bes_tenants.sort();
        public_bes_tenants.dedup();
        let native_ci_key_path = non_blank("FERRIS_CI_TOKEN_KEY_FILE").map(PathBuf::from);
        let native_ci_prev_path = non_blank("FERRIS_CI_TOKEN_KEY_PREVIOUS_FILE").map(PathBuf::from);
        let native_ci_keys = load_native_ci_keys_from(
            native_ci_key_path,
            native_ci_prev_path,
            std::path::Path::new(DEFAULT_NATIVE_CI_KEY_PATH),
            std::path::Path::new(DEFAULT_NATIVE_CI_PREVIOUS_KEY_PATH),
        )?;
        Ok(Self {
            enabled,
            grpc_enabled,
            issuer,
            allowed_clients,
            required_role,
            required_group,
            static_tokens,
            readonly_tokens,
            warm_reader_tokens,
            warm_producer_tokens,
            worker_tokens,
            tenancy,
            sandbox_role: non_blank("FERRIS_SANDBOX_ROLE"),
            claims: ClaimMapping::from_env(),
            github_oidc,
            github_oidc_path,
            public_bes_tenants,
            native_ci_keys,
        })
    }

    pub fn from_env() -> Self {
        Self::try_from_env().expect("invalid auth configuration")
    }
}

const DEFAULT_NATIVE_CI_KEY_PATH: &str = "/etc/ferris-ci-token/key";
const DEFAULT_NATIVE_CI_PREVIOUS_KEY_PATH: &str = "/etc/ferris-ci-token-previous/key";

fn load_native_ci_keys_from(
    explicit_current: Option<PathBuf>,
    explicit_previous: Option<PathBuf>,
    default_current: &std::path::Path,
    default_previous: &std::path::Path,
) -> anyhow::Result<Option<NativeCiTokenKeys>> {
    match (explicit_current, explicit_previous) {
        (Some(current), previous) => Ok(Some(
            NativeCiTokenKeys::from_files(&current, previous.as_deref()).with_context(|| {
                format!(
                    "loading FERRIS_CI_TOKEN_KEY_FILE from {}",
                    current.display()
                )
            })?,
        )),
        (None, Some(_)) => {
            anyhow::bail!("FERRIS_CI_TOKEN_KEY_PREVIOUS_FILE requires FERRIS_CI_TOKEN_KEY_FILE");
        }
        (None, None) => {
            match std::fs::metadata(default_current) {
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!(
                            "checking default native CI key {}",
                            default_current.display()
                        )
                    });
                }
            }
            let previous = match std::fs::metadata(default_previous) {
                Ok(_) => Some(default_previous),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!(
                            "checking default previous native CI key {}",
                            default_previous.display()
                        )
                    });
                }
            };
            Ok(Some(
                NativeCiTokenKeys::from_files(default_current, previous).with_context(|| {
                    format!(
                        "loading default native CI key from {}",
                        default_current.display()
                    )
                })?,
            ))
        }
    }
}

/// Reads and validates a [`GitHubOidcConfig`] JSON file from `path`, refusing
/// an issuer URL that collides with the primary OIDC issuer.
fn load_github_oidc_config(
    path: &str,
    primary_issuer: Option<&str>,
) -> anyhow::Result<GitHubOidcConfig> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("reading FERRIS_GITHUB_OIDC_CONFIG from {path}"))?;
    let config: GitHubOidcConfig = serde_json::from_str(&raw)
        .with_context(|| format!("parsing FERRIS_GITHUB_OIDC_CONFIG from {path}"))?;
    config
        .validate()
        .with_context(|| format!("validating FERRIS_GITHUB_OIDC_CONFIG from {path}"))?;
    if primary_issuer.is_some_and(|primary| primary == config.issuer) {
        anyhow::bail!(
            "FERRIS_GITHUB_OIDC_CONFIG issuer {} must differ from FERRIS_OIDC_ISSUER",
            config.issuer
        );
    }
    Ok(config)
}

/// Why a request was refused; rendered as the body of the 401 response.
#[derive(Debug, Error)]
pub enum AuthError {
    #[error("missing bearer token")]
    MissingToken,

    #[error("invalid token: {0}")]
    InvalidToken(#[from] jsonwebtoken::errors::Error),

    #[error("token client not allowed")]
    ClientNotAllowed,

    #[error("token lacks the role {0}")]
    RoleMissing(String),

    #[error("token lacks the group {0}")]
    GroupMissing(String),

    #[error("unknown signing key")]
    UnknownKey,

    #[error("failed to fetch JWKS: {0}")]
    JwksFetch(#[from] reqwest::Error),

    #[error("invalid JWKS: {0}")]
    JwksFormat(String),

    #[error("invalid discovery document: {0}")]
    Discovery(String),

    #[error("no OIDC issuer configured (FERRIS_OIDC_ISSUER)")]
    NoIssuer,

    #[error("a {role:?} credential may not call {path}", role = .0.role, path = .1)]
    Forbidden(Principal, String),

    #[error("GitHub OIDC policy denied {0}: {1}")]
    PolicyDenied(String, #[source] GitHubPolicyError),

    #[error("native CI token invalid: {0}")]
    NativeCiToken(#[from] NativeCiTokenError),

    #[error("native CI token revoked")]
    TokenRevoked,
}

fn principal_of_token(
    role: Role,
    kind: &str,
    token: &str,
    membership: Membership,
    readonly: bool,
    worker_pool: WorkerPool,
) -> Principal {
    let digest = Sha256::digest(token.as_bytes());
    Principal {
        role,
        name: format!("{kind}:{}", hex::encode(&digest[..4])),
        membership,
        sandboxes: false,
        readonly,
        issuer: IssuerKind::Primary,
        worker_pool,
        native_ci: None,
    }
}

fn may_call(principal: &Principal, path: &str) -> bool {
    if principal.role == Role::ReadOnly {
        return CACHE_READ_PATHS.contains(&path);
    }
    if principal.issuer.is_github() || principal.name.starts_with("warm-producer:") {
        return match principal.role {
            Role::Client => {
                CACHE_READ_PATHS.contains(&path)
                    || GITHUB_EXEC_AND_WRITE_PATHS.contains(&path)
                    || GITHUB_REMOTE_ASSET_PATHS.contains(&path)
                    || path == UPDATE_ACTION_RESULT_PATH
            }
            Role::Developer => {
                CACHE_READ_PATHS.contains(&path)
                    || GITHUB_EXEC_AND_WRITE_PATHS.contains(&path)
                    || GITHUB_REMOTE_ASSET_PATHS.contains(&path)
            }
            Role::ReadOnly => CACHE_READ_PATHS.contains(&path),
            Role::Worker => false,
        };
    }
    match principal.role {
        Role::Client => !path.starts_with(WORKER_SERVICE_PREFIX),
        Role::Developer => {
            !path.starts_with(WORKER_SERVICE_PREFIX) && path != UPDATE_ACTION_RESULT_PATH
        }
        Role::ReadOnly => CACHE_READ_PATHS.contains(&path),
        Role::Worker => WORKER_PATH_PREFIXES
            .iter()
            .any(|prefix| path.starts_with(prefix)),
    }
}

/// The part of an issuer's discovery document the server reads.
#[derive(Debug, Deserialize)]
struct Discovery {
    issuer: String,
    jwks_uri: String,
}

#[derive(Debug, Deserialize)]
struct Jwks {
    keys: Vec<Jwk>,
}

#[derive(Debug, Deserialize)]
struct Jwk {
    kid: Option<String>,
    kty: String,
    alg: Option<String>,
    n: Option<String>,
    e: Option<String>,
}

/// What the server reads from a validated access token, where
/// [`ClaimMapping`] finds it.
#[derive(Debug, Clone, PartialEq)]
pub struct Claims {
    pub iss: String,
    pub exp: u64,
    /// The client the token was issued to.
    pub client: Option<String>,
    pub user: Option<String>,
    pub roles: Vec<String>,
    /// Keycloak sends full group paths when the client scope maps them.
    pub groups: Vec<String>,
}

/// Whether claims carrying `roles` satisfy `required`; no requirement
/// admits every token.
fn role_granted(required: Option<&str>, roles: &[String]) -> bool {
    required.is_none_or(|role| roles.iter().any(|granted| granted == role))
}

/// Whether `groups` holds `required` or one of its subgroups. Keycloak sends
/// `Platform` or `/Platform` depending on the mapper's Full group path, and only
/// the subgroup a user is in, so `/Platform/ops` grants `Platform`.
fn group_granted(required: Option<&str>, groups: &[String]) -> bool {
    required.is_none_or(|group| {
        let wanted = group.trim_matches('/');
        groups.iter().any(|granted| {
            let granted = granted.trim_start_matches('/');
            granted == wanted
                || granted
                    .strip_prefix(wanted)
                    .is_some_and(|rest| rest.starts_with('/'))
        })
    })
}

#[derive(Default)]
struct JwksCache {
    by_kid: HashMap<String, Arc<DecodingKey>>,
    last_fetch: Option<Instant>,
}

impl JwksCache {
    /// The cached key for `kid`; `Err(UnknownKey)` when it is absent and the
    /// keys were fetched within [`JWKS_MIN_RETRY`]; `Ok(None)` when absent and
    /// a refetch is due.
    fn lookup(&self, kid: &str) -> Result<Option<Arc<DecodingKey>>, AuthError> {
        if let Some(key) = self.by_kid.get(kid) {
            return Ok(Some(key.clone()));
        }
        match self.last_fetch {
            Some(fetched) if fetched.elapsed() < JWKS_MIN_RETRY => Err(AuthError::UnknownKey),
            _ => Ok(None),
        }
    }
}

/// Whether a token whose authorized party is `azp` may call the server. An
/// empty allowlist admits every client, including tokens without `azp`.
fn client_allowed(allowed_clients: &[String], azp: Option<&str>) -> bool {
    allowed_clients.is_empty()
        || azp.is_some_and(|azp| allowed_clients.iter().any(|client| client == azp))
}

/// Unverified `iss` peek used solely to select which configured OIDC issuer's
/// JWKS verifies the token signature; the token is never trusted until full
/// signature and claim validation succeeds against that issuer.
#[derive(Deserialize)]
struct IssuerPeek {
    iss: String,
}

fn peek_issuer(token: &str) -> Result<String, AuthError> {
    use base64::Engine as _;

    let invalid = || AuthError::InvalidToken(jsonwebtoken::errors::ErrorKind::InvalidToken.into());
    let mut parts = token.split('.');
    let (_header, payload, _sig) = (
        parts.next().ok_or_else(invalid)?,
        parts.next().ok_or_else(invalid)?,
        parts.next().ok_or_else(invalid)?,
    );
    if parts.next().is_some() {
        return Err(invalid());
    }
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| invalid())?;
    let peek: IssuerPeek = serde_json::from_slice(&decoded).map_err(|_| invalid())?;
    Ok(peek.iss)
}

/// Discovery document and cached RS256 signing keys for one OIDC issuer.
struct OidcVerifier {
    issuer: String,
    http: reqwest::Client,
    /// The issuer's `jwks_uri`, discovered on the first key fetch; a failed
    /// discovery is tried again on the next one.
    jwks_uri: tokio::sync::OnceCell<String>,
    keys: RwLock<JwksCache>,
}

impl OidcVerifier {
    fn new(issuer: String, http: reqwest::Client) -> Self {
        Self {
            issuer,
            http,
            jwks_uri: tokio::sync::OnceCell::new(),
            keys: RwLock::new(JwksCache::default()),
        }
    }

    /// The `jwks_uri` of the issuer's discovery document, whose `issuer` must
    /// be the configured one (OpenID Connect Discovery 1.0, section 4.3).
    async fn jwks_uri(&self) -> Result<&str, AuthError> {
        self.jwks_uri
            .get_or_try_init(|| async {
                let body = self
                    .http
                    .get(rbe_core::oidc::discovery_url(&self.issuer))
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await?;
                let discovery: Discovery =
                    serde_json::from_str(&body).map_err(|e| AuthError::Discovery(e.to_string()))?;
                if discovery.issuer != self.issuer {
                    return Err(AuthError::Discovery(format!(
                        "it names the issuer {}, not {}",
                        discovery.issuer, self.issuer
                    )));
                }
                Ok(discovery.jwks_uri)
            })
            .await
            .map(String::as_str)
    }

    /// The signing key for `kid`, refetching the JWKS when the key is not
    /// cached. The lookup is repeated under the write lock, so concurrent
    /// requests for the same new key trigger a single fetch.
    async fn decoding_key(&self, kid: &str) -> Result<Arc<DecodingKey>, AuthError> {
        if let Some(key) = self.keys.read().await.lookup(kid)? {
            return Ok(key);
        }

        let mut cache = self.keys.write().await;
        if let Some(key) = cache.lookup(kid)? {
            return Ok(key);
        }

        let jwks_uri = self.jwks_uri().await?;
        let body = self
            .http
            .get(jwks_uri)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        let jwks: Jwks =
            serde_json::from_str(&body).map_err(|e| AuthError::JwksFormat(e.to_string()))?;
        cache.by_kid = AuthState::parse_jwks(&jwks);
        cache.last_fetch = Some(Instant::now());
        cache.by_kid.get(kid).cloned().ok_or(AuthError::UnknownKey)
    }

    /// Verifies an RS256 JWT against this issuer's JWKS, `iss`, `exp`, and
    /// optionally `aud` and `nbf`.
    async fn decode_claims<T: serde::de::DeserializeOwned>(
        &self,
        token: &str,
        audience: Option<&str>,
        require_nbf: bool,
    ) -> Result<T, AuthError> {
        let header = decode_header(token)?;
        if header.alg != Algorithm::RS256 {
            return Err(AuthError::InvalidToken(
                jsonwebtoken::errors::ErrorKind::InvalidAlgorithm.into(),
            ));
        }
        let kid = header.kid.ok_or(AuthError::UnknownKey)?;
        let key = self.decoding_key(&kid).await?;

        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[&self.issuer]);
        if let Some(aud) = audience {
            validation.set_audience(&[aud]);
            validation.validate_aud = true;
        } else {
            validation.validate_aud = false;
        }
        validation.validate_nbf = require_nbf;
        if require_nbf {
            validation.set_required_spec_claims(&["exp", "nbf", "iss", "aud"]);
        }
        Ok(decode::<T>(token, &key, &validation)?.claims)
    }
}

/// Predicate reporting whether `tenant` is currently blocked by the live
/// kill switch.
pub type TenantDisabledFn = Arc<dyn Fn(&Tenant) -> bool + Send + Sync>;

/// Predicate reporting whether `tenant` is a configured public (GitHub OIDC)
/// tenant that must execute in the isolated public worker pool without
/// network access.
pub type PublicTenantFn = Arc<dyn Fn(&Tenant) -> bool + Send + Sync>;

/// Verified GitHub Actions OIDC issuer state and repository policy.
struct GitHubAuth {
    config: GitHubOidcConfig,
    verifier: Arc<OidcVerifier>,
}

/// Tracks the last loaded `FERRIS_GITHUB_OIDC_CONFIG` bytes for hot reloads.
struct GitHubConfigWatch {
    path: PathBuf,
    last_checked: Instant,
    last_digest: Option<[u8; 32]>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct RevokedMarker {
    exp: u64,
}

struct CiRevocationStore {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl CiRevocationStore {
    fn list_prefix(&self) -> ObjectPath {
        let joined = if self.prefix.is_empty() {
            CI_REVOKED_DIR.to_string()
        } else {
            format!("{}/{CI_REVOKED_DIR}", self.prefix.trim_end_matches('/'))
        };
        ObjectPath::from(joined)
    }

    fn key_for(&self, jti: &str) -> ObjectPath {
        let joined = if self.prefix.is_empty() {
            format!("{CI_REVOKED_DIR}/{jti}.json")
        } else {
            format!(
                "{}/{CI_REVOKED_DIR}/{jti}.json",
                self.prefix.trim_end_matches('/')
            )
        };
        ObjectPath::from(joined)
    }
}

#[derive(Default)]
struct RevocationMap {
    entries: HashMap<String, u64>,
    last_sync: Option<Instant>,
}

/// In-memory revocation cache for `ferris_ci_v1` `jti`s backed by
/// `ci-revoked/<jti>.json` in S3 / ObjectStore.
///
/// Never polls S3 at rest: refreshes at most once every `refresh_interval`
/// (5 s) and only when a `ferris_ci_v1` token is verified while native CI is
/// enabled.
struct CiRevocationCache {
    store: Option<CiRevocationStore>,
    map: RwLock<RevocationMap>,
    sync_lock: tokio::sync::Mutex<()>,
    refresh_interval: Duration,
    #[cfg(test)]
    remote_get_count: std::sync::atomic::AtomicUsize,
}

impl CiRevocationCache {
    fn new(store: Option<(Arc<dyn ObjectStore>, String)>, refresh_interval: Duration) -> Self {
        Self {
            store: store.map(|(store, prefix)| CiRevocationStore { store, prefix }),
            map: RwLock::new(RevocationMap::default()),
            sync_lock: tokio::sync::Mutex::new(()),
            refresh_interval,
            #[cfg(test)]
            remote_get_count: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    async fn is_revoked(&self, jti: &str, now_unix: u64, native_ci_enabled: bool) -> bool {
        {
            let guard = self.map.read().await;
            if guard.entries.get(jti).is_some_and(|&exp| exp > now_unix) {
                return true;
            }
            if self.store.is_none()
                || !native_ci_enabled
                || guard
                    .last_sync
                    .is_some_and(|synced| synced.elapsed() < self.refresh_interval)
            {
                return false;
            }
        }
        let Some(store) = &self.store else {
            return false;
        };
        let _sync_guard = self.sync_lock.lock().await;
        let known_active: HashSet<String> = {
            let guard = self.map.read().await;
            if guard.entries.get(jti).is_some_and(|&exp| exp > now_unix) {
                return true;
            }
            if guard
                .last_sync
                .is_some_and(|synced| synced.elapsed() < self.refresh_interval)
            {
                return false;
            }
            guard
                .entries
                .iter()
                .filter(|&(_, &exp)| exp > now_unix)
                .map(|(k, _)| k.clone())
                .collect()
        };
        let fetched = self
            .fetch_remote_entries(store, now_unix, &known_active)
            .await;
        let mut guard = self.map.write().await;
        if let Ok(remote) = fetched {
            guard.entries.retain(|_, exp| *exp > now_unix);
            for (remote_jti, exp) in remote {
                guard
                    .entries
                    .entry(remote_jti)
                    .and_modify(|cur| *cur = (*cur).max(exp))
                    .or_insert(exp);
            }
            guard.last_sync = Some(Instant::now());
        } else {
            guard.last_sync = Some(Instant::now());
        }
        guard.entries.get(jti).is_some_and(|&exp| exp > now_unix)
    }

    async fn fetch_remote_entries(
        &self,
        store: &CiRevocationStore,
        now_unix: u64,
        known_active: &HashSet<String>,
    ) -> anyhow::Result<HashMap<String, u64>> {
        let prefix = store.list_prefix();
        let metas: Vec<_> = store.store.list(Some(&prefix)).try_collect().await?;
        let mut entries = HashMap::new();
        for meta in metas {
            let Some(file_name) = meta.location.filename() else {
                continue;
            };
            let Some(jti) = file_name.strip_suffix(".json") else {
                continue;
            };
            if known_active.contains(jti) {
                continue;
            }
            #[cfg(test)]
            self.remote_get_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let bytes = match store.store.get(&meta.location).await {
                Ok(result) => match result.bytes().await {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        warn!("reading ci-revoked/{file_name}: {e}");
                        continue;
                    }
                },
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(e) => {
                    warn!("fetching ci-revoked/{file_name}: {e}");
                    continue;
                }
            };
            match serde_json::from_slice::<RevokedMarker>(&bytes) {
                Ok(marker) if marker.exp > now_unix => {
                    entries.insert(jti.to_string(), marker.exp);
                }
                Ok(_) => {}
                Err(e) => warn!("parsing ci-revoked/{file_name}: {e}"),
            }
        }
        Ok(entries)
    }

    async fn revoke(&self, jti: &str, exp: u64) -> anyhow::Result<()> {
        if !is_valid_jti(jti) {
            anyhow::bail!("invalid native CI token jti {jti:?}");
        }
        {
            let mut guard = self.map.write().await;
            guard
                .entries
                .entry(jti.to_string())
                .and_modify(|cur| *cur = (*cur).max(exp))
                .or_insert(exp);
        }
        if let Some(store) = &self.store {
            let payload = serde_json::to_vec(&RevokedMarker { exp })?;
            store
                .store
                .put(&store.key_for(jti), bytes::Bytes::from(payload).into())
                .await
                .with_context(|| format!("writing ci-revoked/{jti}.json"))?;
        }
        Ok(())
    }

    async fn sweep_expired(&self, now_unix: u64) -> usize {
        let mut removed = 0usize;
        {
            let mut guard = self.map.write().await;
            let before = guard.entries.len();
            guard.entries.retain(|_, exp| *exp > now_unix);
            removed += before.saturating_sub(guard.entries.len());
        }
        let Some(store) = &self.store else {
            return removed;
        };
        let prefix = store.list_prefix();
        let Ok(metas) = store
            .store
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
        else {
            return removed;
        };
        for meta in metas {
            let Ok(result) = store.store.get(&meta.location).await else {
                continue;
            };
            let Ok(bytes) = result.bytes().await else {
                continue;
            };
            let Ok(marker) = serde_json::from_slice::<RevokedMarker>(&bytes) else {
                continue;
            };
            if marker.exp <= now_unix && store.store.delete(&meta.location).await.is_ok() {
                removed += 1;
            }
        }
        removed
    }
}

/// Configuration plus each configured OIDC issuer's signing keys, fetched
/// lazily and cached by key id.
pub struct AuthState {
    config: AuthConfig,
    http: reqwest::Client,
    /// Each static token with what it may act for.
    static_members: Vec<(String, Membership)>,
    readonly_members: Vec<(String, Membership)>,
    warm_reader_members: Vec<(String, Membership)>,
    warm_producer_members: Vec<(String, Membership)>,
    /// Each worker token with the tenant its worker serves, if any, and the
    /// execution pool its credential binds it to.
    worker_members: Vec<(String, Membership, WorkerPool)>,
    /// Primary interactive OIDC issuer (`FERRIS_OIDC_ISSUER`).
    primary: Option<OidcVerifier>,
    /// Optional GitHub Actions OIDC issuer (`FERRIS_GITHUB_OIDC_CONFIG`),
    /// swapped atomically on live reloads.
    github: parking_lot::RwLock<Option<Arc<GitHubAuth>>>,
    /// File watcher state for `FERRIS_GITHUB_OIDC_CONFIG`.
    github_watch: Option<parking_lot::Mutex<GitHubConfigWatch>>,
    /// SHA-256 of verified OIDC tokens mapped to their `exp` and principal;
    /// see [`VERIFIED_TOKEN_TTL`].
    verified: moka::future::Cache<[u8; 32], (u64, Arc<Principal>)>,
    /// Shared HMAC-SHA256 keys for `ferris_ci_v1` ephemeral job tokens.
    native_ci_keys: Option<NativeCiTokenKeys>,
    /// Revoked `jti` cache backed by `ci-revoked/` with zero S3 polling at rest.
    ci_revocations: CiRevocationCache,
    /// Optional Prometheus metrics registry for `rbe_github_ci_token_auth_total`.
    metrics: Option<Arc<rbe_metrics::Metrics>>,
}

impl AuthState {
    /// Open authentication state for local mode, never reading the process
    /// environment.
    pub fn disabled() -> Self {
        Self::new(AuthConfig::disabled())
    }

    pub fn new(mut config: AuthConfig) -> Self {
        let mut worker_members: Vec<(String, Membership, WorkerPool)> = Vec::new();
        for entry in &config.worker_tokens {
            match config.tenancy.worker_entry_with_pool(entry) {
                Some((token, membership, pool)) => {
                    worker_members.push((token.to_string(), membership, pool));
                }
                None => {
                    warn!(
                        "FERRIS_AUTH_WORKER_TOKENS: skipping malformed pool-scoped worker token entry"
                    );
                }
            }
        }
        let is_worker_token = |entry: &str| {
            let (secret, _) = config.tenancy.static_entry(entry);
            config.worker_tokens.iter().any(|w| w == entry)
                || worker_members
                    .iter()
                    .any(|(tok, _, _)| tok == entry || tok == secret)
        };
        let mut warm_reader_members: Vec<(String, Membership)> = Vec::new();
        for entry in &config.warm_reader_tokens {
            match parse_scoped_tenant_token(entry) {
                Some((token, membership)) => {
                    warm_reader_members.push((token, membership));
                }
                None => {
                    warn!(
                        "FERRIS_AUTH_WARM_READER_TOKENS: skipping entry without <tenant>:<token> non-shared tenant scope"
                    );
                }
            }
        }
        let mut warm_producer_members: Vec<(String, Membership)> = Vec::new();
        for entry in &config.warm_producer_tokens {
            match parse_scoped_tenant_token(entry) {
                Some((token, membership)) => {
                    warm_producer_members.push((token, membership));
                }
                None => {
                    warn!(
                        "FERRIS_AUTH_WARM_PRODUCER_TOKENS: skipping entry without <tenant>:<token> non-shared tenant scope"
                    );
                }
            }
        }
        warm_reader_members.retain(|(tok, _)| !is_worker_token(tok));
        warm_producer_members.retain(|(tok, _)| {
            !is_worker_token(tok) && !warm_reader_members.iter().any(|(wr, _)| wr == tok)
        });
        let matches_token_list = |entry: &str, list: &[(String, Membership)]| {
            let (secret, _) = config.tenancy.static_entry(entry);
            let split_secret = entry.split_once(':').map(|(_, tok)| tok);
            list.iter().any(|(tok, _)| {
                tok == entry || tok == secret || split_secret.is_some_and(|s| tok == s)
            })
        };
        let is_warm_scoped_token = |entry: &str| {
            config.warm_reader_tokens.iter().any(|w| w == entry)
                || config.warm_producer_tokens.iter().any(|w| w == entry)
                || matches_token_list(entry, &warm_reader_members)
                || matches_token_list(entry, &warm_producer_members)
        };
        config.static_tokens.retain(|token| !is_worker_token(token));
        config
            .readonly_tokens
            .retain(|token| !is_worker_token(token));
        config
            .static_tokens
            .retain(|token| !is_warm_scoped_token(token));
        config
            .readonly_tokens
            .retain(|token| !is_warm_scoped_token(token));
        let readonly_tokens = config.readonly_tokens.clone();
        config
            .static_tokens
            .retain(|token| !readonly_tokens.contains(token));
        let static_members: Vec<(String, Membership)> = config
            .static_tokens
            .iter()
            .map(|entry| {
                let (token, membership) = config.tenancy.static_entry(entry);
                (token.to_string(), membership)
            })
            .collect();
        let readonly_members: Vec<(String, Membership)> = config
            .readonly_tokens
            .iter()
            .map(|entry| {
                let (token, membership) = config.tenancy.static_entry(entry);
                (token.to_string(), membership)
            })
            .collect();
        if config.tenancy.enabled() {
            if !config.grpc_enabled {
                warn!(
                    "Tenancy is configured but gRPC auth is off: every call acts for the shared namespace"
                );
            }
            let tenantless = static_members
                .iter()
                .filter(|(_, membership)| *membership == Membership::Of(Vec::new()))
                .count();
            if tenantless > 0 {
                warn!(
                    "{} static token(s) name no tenant (tenant:token) and are refused on every call",
                    tenantless
                );
            }
        }
        let http = rbe_tls_roots::http_client_builder()
            .timeout(JWKS_HTTP_TIMEOUT)
            .build()
            .expect("reqwest client");
        let primary = config
            .issuer
            .clone()
            .map(|issuer| OidcVerifier::new(issuer, http.clone()));
        let github = config.github_oidc.clone().and_then(|gh| {
            if let Err(error) = gh.validate() {
                warn!("Ignoring invalid GitHub OIDC config: {error}");
                return None;
            }
            if config.issuer.as_deref() == Some(gh.issuer.as_str()) {
                warn!(
                    "Ignoring GitHub OIDC config: issuer {} matches FERRIS_OIDC_ISSUER",
                    gh.issuer
                );
                return None;
            }
            let verifier = Arc::new(OidcVerifier::new(gh.issuer.clone(), http.clone()));
            Some(Arc::new(GitHubAuth {
                config: gh,
                verifier,
            }))
        });
        let github_watch = config.github_oidc_path.clone().map(|path| {
            let last_digest = std::fs::read(&path)
                .ok()
                .map(|bytes| Sha256::digest(&bytes).into());
            parking_lot::Mutex::new(GitHubConfigWatch {
                path,
                last_checked: Instant::now(),
                last_digest,
            })
        });
        let native_ci_keys = config.native_ci_keys.clone();
        Self {
            config,
            http,
            static_members,
            readonly_members,
            warm_reader_members,
            warm_producer_members,
            worker_members,
            primary,
            github: parking_lot::RwLock::new(github),
            github_watch,
            verified: moka::future::Cache::builder()
                .max_capacity(VERIFIED_TOKEN_CAPACITY)
                .time_to_live(VERIFIED_TOKEN_TTL)
                .build(),
            native_ci_keys,
            ci_revocations: CiRevocationCache::new(None, CI_REVOKED_REFRESH_INTERVAL),
            metrics: None,
        }
    }

    /// Attaches Prometheus metrics for native CI token authentication counters.
    pub fn with_metrics(mut self, metrics: Arc<rbe_metrics::Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Attaches the shared S3/ObjectStore backing `ci-revoked/` for HA
    /// `ferris_ci_v1` token revocation across replicas.
    pub fn with_ci_revocation_store(mut self, store: Arc<dyn ObjectStore>, prefix: String) -> Self {
        self.ci_revocations =
            CiRevocationCache::new(Some((store, prefix)), CI_REVOKED_REFRESH_INTERVAL);
        self
    }

    #[cfg(test)]
    fn with_ci_revocation_store_and_interval(
        mut self,
        store: Arc<dyn ObjectStore>,
        prefix: String,
        interval: Duration,
    ) -> Self {
        self.ci_revocations = CiRevocationCache::new(Some((store, prefix)), interval);
        self
    }

    /// Shared HMAC keys for signing/verifying `ferris_ci_v1` ephemeral job tokens.
    pub fn native_ci_keys(&self) -> Option<&NativeCiTokenKeys> {
        self.native_ci_keys.as_ref()
    }

    /// Immediately revokes `jti` locally and persists `ci-revoked/<jti>.json`
    /// so every HA replica rejects the token on its next refresh.
    pub async fn revoke_native_ci_token(&self, jti: &str, exp: u64) -> anyhow::Result<()> {
        self.ci_revocations.revoke(jti, exp).await
    }

    /// Removes expired `ci-revoked/` markers locally and in ObjectStore.
    pub async fn sweep_expired_native_ci_revocations(&self, now_unix: u64) -> usize {
        self.ci_revocations.sweep_expired(now_unix).await
    }

    pub fn config(&self) -> &AuthConfig {
        &self.config
    }

    /// Reloads `FERRIS_GITHUB_OIDC_CONFIG` from disk when at least
    /// [`GITHUB_CONFIG_RELOAD_INTERVAL`] has elapsed since the previous check
    /// and the file contents changed. Invalid updates are logged and ignored,
    /// keeping the previous valid policy active.
    pub fn maybe_reload_github_config(&self) {
        self.reload_github_config(false);
    }

    /// Forces an immediate check of `FERRIS_GITHUB_OIDC_CONFIG` on disk.
    pub fn reload_github_config_now(&self) {
        self.reload_github_config(true);
    }

    fn reload_github_config(&self, force: bool) {
        let Some(watch_lock) = &self.github_watch else {
            return;
        };
        let (path, prev_digest) = {
            let mut watch = watch_lock.lock();
            if !force && watch.last_checked.elapsed() < GITHUB_CONFIG_RELOAD_INTERVAL {
                return;
            }
            watch.last_checked = Instant::now();
            (watch.path.clone(), watch.last_digest)
        };
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::error!(
                    "Failed to reload FERRIS_GITHUB_OIDC_CONFIG from {}: {error}; keeping previous policy",
                    path.display()
                );
                return;
            }
        };
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        if prev_digest == Some(digest) {
            return;
        }
        let raw = match std::str::from_utf8(&bytes) {
            Ok(raw) => raw,
            Err(error) => {
                tracing::error!(
                    "Invalid UTF-8 in FERRIS_GITHUB_OIDC_CONFIG {}: {error}; keeping previous policy",
                    path.display()
                );
                return;
            }
        };
        let parsed: GitHubOidcConfig = match serde_json::from_str(raw) {
            Ok(parsed) => parsed,
            Err(error) => {
                tracing::error!(
                    "Failed to parse reloaded FERRIS_GITHUB_OIDC_CONFIG {}: {error}; keeping previous policy",
                    path.display()
                );
                return;
            }
        };
        if let Err(error) = parsed.validate() {
            tracing::error!(
                "Invalid reloaded FERRIS_GITHUB_OIDC_CONFIG {}: {error}; keeping previous policy",
                path.display()
            );
            return;
        }
        if self.config.issuer.as_deref() == Some(parsed.issuer.as_str()) {
            tracing::error!(
                "Reloaded FERRIS_GITHUB_OIDC_CONFIG issuer {} matches FERRIS_OIDC_ISSUER; keeping previous policy",
                parsed.issuer
            );
            return;
        }
        {
            let mut slot = self.github.write();
            let verifier = match slot.as_ref() {
                Some(existing) if existing.config.issuer == parsed.issuer => {
                    existing.verifier.clone()
                }
                _ => Arc::new(OidcVerifier::new(parsed.issuer.clone(), self.http.clone())),
            };
            *slot = Some(Arc::new(GitHubAuth {
                config: parsed,
                verifier,
            }));
        }
        watch_lock.lock().last_digest = Some(digest);
        self.verified.invalidate_all();
        info!("Reloaded FERRIS_GITHUB_OIDC_CONFIG from {}", path.display());
    }

    fn current_github(&self) -> Option<Arc<GitHubAuth>> {
        self.maybe_reload_github_config();
        self.github.read().clone()
    }

    /// Whether `principal` (with [`IssuerKind::GitHub`]) is currently permitted
    /// by the reloadable GitHub OIDC policy to invoke remote execution RPCs.
    fn github_tenant_allows_execute(&self, principal: &Principal) -> bool {
        let Membership::Of(tenants) = &principal.membership else {
            return false;
        };
        if tenants.is_empty() {
            return false;
        }
        self.current_github().is_some_and(|github| {
            tenants
                .iter()
                .all(|tenant| github.config.is_execute_allowed(tenant))
        })
    }

    /// Whether `principal` (with [`IssuerKind::GitHub`]) is currently permitted
    /// by the reloadable GitHub OIDC policy to invoke `Fetch/FetchBlob`.
    fn github_tenant_allows_remote_downloader(&self, principal: &Principal) -> bool {
        let Membership::Of(tenants) = &principal.membership else {
            return false;
        };
        if tenants.is_empty() {
            return false;
        }
        self.current_github().is_some_and(|github| {
            tenants
                .iter()
                .all(|tenant| github.config.is_remote_downloader_allowed(tenant))
        })
    }

    /// Whether `tenant` is currently disabled by the reloadable GitHub OIDC
    /// kill switch.
    pub fn is_tenant_disabled(&self, tenant: &Tenant) -> bool {
        self.current_github()
            .is_some_and(|github| github.config.is_tenant_disabled(tenant))
    }

    /// Resolves an exact GitHub repository to its configured tenant, optionally
    /// checking the numeric repository id from a signed webhook.
    pub fn github_tenant_for_repository(
        &self,
        repository: &str,
        repository_id: Option<&str>,
    ) -> Option<Tenant> {
        self.current_github()?
            .config
            .repos
            .iter()
            .find_map(|policy| {
                if repository_id.is_some_and(|id| id != policy.repository_id) {
                    return None;
                }
                let matches = policy.allowed_workflow_ref_prefixes.iter().any(|prefix| {
                    prefix
                        .split("/.github/workflows/")
                        .next()
                        .is_some_and(|name| name.eq_ignore_ascii_case(repository))
                });
                matches.then(|| Tenant::parse(&policy.tenant)).flatten()
            })
    }

    /// Whether `tenant` is a configured GitHub OIDC (public) tenant.
    pub fn is_public_tenant(&self, tenant: &Tenant) -> bool {
        self.current_github().is_some_and(|github| {
            github
                .config
                .repos
                .iter()
                .any(|repo| repo.tenant == tenant.as_str())
        })
    }

    /// Whether `tenant` is opted into OSS warm runners and not disabled by the
    /// live kill switch.
    pub fn is_warm_runners_allowed(&self, tenant: &Tenant) -> bool {
        self.current_github()
            .is_some_and(|github| github.config.is_warm_runners_allowed(tenant))
    }

    /// Returns the configured default branch for `tenant` when `native_ci` is
    /// enabled (and `public_bes` is true and the tenant is not disabled), or
    /// `None` otherwise.
    pub fn github_native_ci_default_branch(&self, tenant: &Tenant) -> Option<String> {
        let github = self.current_github()?;
        let (repo, _) = github.config.active_native_ci(tenant)?;
        Some(repo.default_branch.clone())
    }

    /// Returns cloned repository and native CI policies for `tenant` when
    /// `native_ci` is active (`enabled && public_bes && !disabled`).
    pub fn github_native_ci_policy(
        &self,
        tenant: &Tenant,
    ) -> Option<(GitHubRepoPolicy, NativeCiPolicy)> {
        let github = self.current_github()?;
        let (repo, native_ci) = github.config.active_native_ci(tenant)?;
        Some((repo.clone(), native_ci.clone()))
    }

    /// Live daily UTC CPU-minute limit configured for `tenant` in
    /// `FERRIS_GITHUB_OIDC_CONFIG`, if any.
    pub fn github_cpu_limit_minutes(&self, tenant: &Tenant) -> Option<u64> {
        self.current_github()
            .and_then(|github| github.config.cpu_limit_minutes(tenant))
    }

    /// Live CAS byte limit configured for `tenant` in
    /// `FERRIS_GITHUB_OIDC_CONFIG`, if any.
    pub fn github_cas_limit_bytes(&self, tenant: &Tenant) -> Option<u64> {
        self.current_github()
            .and_then(|github| github.config.cas_limit_bytes(tenant))
    }

    /// Sorted, deduplicated tenants exposed for anonymous read-only BES access
    /// (`FERRIS_PUBLIC_BES_TENANTS` merged with `public_bes: true` repos in
    /// `FERRIS_GITHUB_OIDC_CONFIG`).
    pub fn public_bes_tenants(&self) -> Vec<Tenant> {
        let mut tenants = self.config.public_bes_tenants.clone();
        if let Some(github) = self.current_github() {
            tenants.extend(github.config.public_bes_tenants());
        }
        tenants.retain(|tenant| !self.is_tenant_disabled(tenant));
        tenants.sort();
        tenants.dedup();
        tenants
    }

    /// Whether anonymous read-only BES access is active for at least one tenant.
    pub fn has_public_bes(&self) -> bool {
        self.config.enabled && !self.public_bes_tenants().is_empty()
    }

    pub fn try_from_env() -> anyhow::Result<Self> {
        Ok(Self::new(AuthConfig::try_from_env()?))
    }

    pub fn from_env() -> Self {
        Self::new(AuthConfig::from_env())
    }

    /// The RS256 RSA keys of `jwks` by key id; keys without an id, of another
    /// type or algorithm, or with malformed components are skipped.
    fn parse_jwks(jwks: &Jwks) -> HashMap<String, Arc<DecodingKey>> {
        let mut by_kid = HashMap::new();
        for key in &jwks.keys {
            let (Some(kid), Some(n), Some(e)) = (&key.kid, &key.n, &key.e) else {
                continue;
            };
            if key.kty != "RSA" {
                continue;
            }
            if let Some(alg) = &key.alg {
                if alg != "RS256" {
                    continue;
                }
            }
            if let Ok(decoding_key) = DecodingKey::from_rsa_components(n, e) {
                by_kid.insert(kid.clone(), Arc::new(decoding_key));
            }
        }
        by_kid
    }

    #[cfg(test)]
    async fn jwks_uri(&self) -> Result<&str, AuthError> {
        let primary = self.primary.as_ref().ok_or(AuthError::NoIssuer)?;
        primary.jwks_uri().await
    }

    /// Validates an RS256 access token against the primary OIDC issuer:
    /// signature against the issuer's keys, expiry, issuer, and the `azp`
    /// claim against the client allowlist.
    ///
    /// Audience is not checked: Keycloak access tokens carry `aud="account"`,
    /// and the calling client is identified by `azp` instead.
    pub async fn validate(&self, token: &str) -> Result<Claims, AuthError> {
        let primary = self.primary.as_ref().ok_or(AuthError::NoIssuer)?;
        let raw: serde_json::Value = primary.decode_claims(token, None, false).await?;
        let claims = self.config.claims.read(&raw);

        if !client_allowed(&self.config.allowed_clients, claims.client.as_deref()) {
            return Err(AuthError::ClientNotAllowed);
        }
        let required_role = self.config.required_role.as_deref();
        if !role_granted(required_role, &claims.roles) {
            return Err(AuthError::RoleMissing(
                required_role.unwrap_or_default().to_string(),
            ));
        }
        let required_group = self.config.required_group.as_deref();
        if !group_granted(required_group, &claims.groups) {
            return Err(AuthError::GroupMissing(
                required_group.unwrap_or_default().to_string(),
            ));
        }
        Ok(claims)
    }

    /// Validates a GitHub Actions RS256 JWT (`iss`, `aud`, `exp`, `nbf`) and
    /// evaluates repository policy, returning `(exp, Principal)`.
    async fn authorize_github(
        &self,
        github: &GitHubAuth,
        token: &str,
    ) -> Result<(u64, Principal), AuthError> {
        let claims: GitHubClaims = github
            .verifier
            .decode_claims(token, Some(&github.config.audience), true)
            .await?;
        let principal = github.config.evaluate(&claims).map_err(|error| {
            let repo = claims.repository_id.as_deref().unwrap_or("unknown");
            let run = claims.run_id.as_deref().unwrap_or("unknown");
            AuthError::PolicyDenied(format!("github:{repo}:{run}"), error)
        })?;
        Ok((claims.exp, principal))
    }

    fn authorize_warm_scoped(
        &self,
        role: Role,
        prefix: &str,
        token: &str,
        membership: Membership,
        readonly: bool,
    ) -> Result<Principal, AuthError> {
        let principal = principal_of_token(
            role,
            prefix,
            token,
            membership.clone(),
            readonly,
            WorkerPool::default_pool(),
        );
        let Membership::Of(tenants) = &membership else {
            return Err(AuthError::Forbidden(
                principal,
                "warm_runners_not_allowed".to_string(),
            ));
        };
        if tenants.is_empty() {
            return Err(AuthError::Forbidden(
                principal,
                "warm_runners_not_allowed".to_string(),
            ));
        }
        if let Some(disabled) = tenants.iter().find(|t| self.is_tenant_disabled(t)) {
            return Err(AuthError::PolicyDenied(
                principal.name,
                GitHubPolicyError::TenantDisabled(disabled.as_str().to_string()),
            ));
        }
        if !tenants.iter().all(|t| self.is_warm_runners_allowed(t)) {
            return Err(AuthError::Forbidden(
                principal,
                "warm_runners_not_allowed".to_string(),
            ));
        }
        Ok(principal)
    }

    /// The role `token` grants: [`Role::Worker`] for a worker token,
    /// [`Role::Developer`] for a read-only static token, [`Role::Client`] for
    /// any other static token, a mapped GitHub Actions [`Principal`] for a
    /// GitHub OIDC token, or [`Role::Developer`] for a primary OIDC access
    /// token that [`validate`] accepts. An OIDC token is verified once and
    /// then trusted until the earlier of its `exp` and [`VERIFIED_TOKEN_TTL`],
    /// unless a reloaded kill switch revokes its tenant first.
    ///
    /// [`validate`]: AuthState::validate
    pub async fn authorize(&self, token: &str) -> Result<Principal, AuthError> {
        if let Some((membership, pool)) = worker_member_of(&self.worker_members, token) {
            return Ok(principal_of_token(
                Role::Worker,
                "worker",
                token,
                membership,
                false,
                pool,
            ));
        }
        if let Some(membership) = member_of(&self.warm_reader_members, token) {
            return self.authorize_warm_scoped(
                Role::ReadOnly,
                "warm-reader",
                token,
                membership,
                true,
            );
        }
        if let Some(membership) = member_of(&self.warm_producer_members, token) {
            return self.authorize_warm_scoped(
                Role::Client,
                "warm-producer",
                token,
                membership,
                false,
            );
        }
        if let Some(membership) = member_of(&self.readonly_members, token) {
            return Ok(principal_of_token(
                Role::Developer,
                "readonly",
                token,
                membership,
                true,
                WorkerPool::default_pool(),
            ));
        }
        if let Some(membership) = self.static_membership(token) {
            return Ok(principal_of_token(
                Role::Client,
                "static",
                token,
                membership,
                false,
                WorkerPool::default_pool(),
            ));
        }
        if token.starts_with(NATIVE_CI_TOKEN_PREFIX) {
            return self.authorize_native_ci(token).await;
        }
        let github = self.current_github();
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if let Some((exp, principal)) = self.verified.get(&digest).await {
            if exp > unix_now() {
                if principal.issuer.is_github() {
                    if let Membership::Of(tenants) = &principal.membership {
                        if let Some(disabled) = tenants.iter().find(|tenant| {
                            github
                                .as_ref()
                                .is_some_and(|gh| gh.config.is_tenant_disabled(tenant))
                        }) {
                            self.verified.invalidate(&digest).await;
                            return Err(AuthError::PolicyDenied(
                                principal.name.clone(),
                                GitHubPolicyError::TenantDisabled(disabled.as_str().to_string()),
                            ));
                        }
                    }
                }
                return Ok((*principal).clone());
            }
            self.verified.invalidate(&digest).await;
        }
        if self.primary.is_none() && github.is_none() {
            return Err(AuthError::NoIssuer);
        }
        let token_issuer = peek_issuer(token)?;
        let (exp, principal) = if let Some(github) = github
            .as_ref()
            .filter(|github| github.config.issuer == token_issuer)
        {
            self.authorize_github(github, token).await?
        } else if self
            .primary
            .as_ref()
            .is_some_and(|primary| primary.issuer == token_issuer)
        {
            let claims = self.validate(token).await?;
            let membership = self
                .config
                .tenancy
                .membership_of_user(&claims.groups, &claims.roles);
            let user = claims
                .user
                .or(claims.client)
                .unwrap_or_else(|| "unknown".to_string());
            let sandboxes = self
                .config
                .sandbox_role
                .as_deref()
                .is_some_and(|role| claims.roles.iter().any(|granted| granted == role));
            let principal = Principal {
                role: Role::Developer,
                name: format!("{}:{user}", self.config.claims.principal_prefix),
                membership,
                sandboxes,
                readonly: false,
                issuer: IssuerKind::Primary,
                worker_pool: WorkerPool::default_pool(),
                native_ci: None,
            };
            (claims.exp, principal)
        } else {
            return Err(AuthError::InvalidToken(
                jsonwebtoken::errors::ErrorKind::InvalidIssuer.into(),
            ));
        };
        self.verified
            .insert(digest, (exp, Arc::new(principal.clone())))
            .await;
        Ok(principal)
    }

    /// Verifies a `ferris_ci_v1` shared-key HMAC-SHA256 token without inserting
    /// it into [`Self::verified`], enforcing live `current_github()` policy and
    /// `jti` revocation on every call.
    async fn authorize_native_ci(&self, token: &str) -> Result<Principal, AuthError> {
        let record = |outcome: &str| {
            if let Some(metrics) = &self.metrics {
                metrics.record_github_ci_token_auth(outcome);
            }
        };
        let Some(keys) = &self.native_ci_keys else {
            record("invalid");
            return Err(AuthError::NativeCiToken(
                NativeCiTokenError::InvalidSignature,
            ));
        };
        let now = unix_now();
        let claims = match keys.verify(token, now) {
            Ok(claims) => claims,
            Err(NativeCiTokenError::Expired) => {
                record("expired");
                return Err(AuthError::NativeCiToken(NativeCiTokenError::Expired));
            }
            Err(err) => {
                record("invalid");
                return Err(AuthError::NativeCiToken(err));
            }
        };
        let Some(tenant) = Tenant::parse(&claims.tenant).filter(|t| !t.is_shared()) else {
            record("invalid");
            return Err(AuthError::NativeCiToken(NativeCiTokenError::InvalidClaims(
                "tenant",
            )));
        };
        let principal_name = format!(
            "github-ci:{}:{}:{}",
            claims.tenant, claims.run_id, claims.job_slug
        );
        let Some(github) = self.current_github() else {
            record("denied");
            return Err(AuthError::PolicyDenied(
                principal_name,
                GitHubPolicyError::TenantDisabled(claims.tenant),
            ));
        };
        let Some((repo, _native_ci)) = github.config.active_native_ci(&tenant) else {
            record("denied");
            return Err(AuthError::PolicyDenied(
                principal_name,
                GitHubPolicyError::TenantDisabled(claims.tenant),
            ));
        };
        let expected_role = if claims.default_branch {
            Role::Client
        } else {
            repo.pr_role.into_role()
        };
        let role = claims.role.into_role();
        if role != expected_role {
            record("denied");
            return Err(AuthError::PolicyDenied(
                principal_name,
                GitHubPolicyError::EventNotAllowed("native_ci_role_mismatch".into(), claims.tenant),
            ));
        }
        if self.ci_revocations.is_revoked(&claims.jti, now, true).await {
            record("revoked");
            return Err(AuthError::TokenRevoked);
        }
        record("ok");
        Ok(Principal {
            role,
            name: principal_name,
            membership: Membership::Of(vec![tenant]),
            sandboxes: false,
            readonly: role != Role::Client,
            issuer: IssuerKind::GitHub {
                default_branch: claims.default_branch,
            },
            worker_pool: WorkerPool::default_pool(),
            native_ci: Some(NativeCiIdentity {
                jti: claims.jti,
                run_id: claims.run_id,
                attempt: claims.attempt,
                job_slug: claims.job_slug,
                job_name: claims.job_name,
            }),
        })
    }

    /// What the static token `token` may act for; `None` when it is not one.
    fn static_membership(&self, token: &str) -> Option<Membership> {
        member_of(&self.static_members, token)
    }

    /// Enforces [`AuthConfig::grpc_enabled`] on one gRPC call to `path`:
    /// open paths and a disabled configuration pass, anything else needs an
    /// `authorization: Bearer` credential that [`authorize`] accepts with a
    /// [`Principal`] permitted to call `path`.
    ///
    /// [`authorize`]: AuthState::authorize
    async fn authorize_grpc(
        &self,
        path: &str,
        headers: &HeaderMap,
    ) -> Result<Option<Principal>, AuthError> {
        if !self.config.grpc_enabled
            || GRPC_OPEN_PATH_PREFIXES
                .iter()
                .any(|prefix| path.starts_with(prefix))
        {
            return Ok(None);
        }
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or(AuthError::MissingToken)?;
        let principal = self.authorize(token).await?;
        if !may_call(&principal, path) {
            return Err(AuthError::Forbidden(principal, path.to_string()));
        }
        let public_gated =
            principal.issuer.is_github() || principal.name.starts_with("warm-producer:");
        if public_gated
            && GITHUB_EXEC_PATHS.contains(&path)
            && !self.github_tenant_allows_execute(&principal)
        {
            return Err(AuthError::Forbidden(principal, path.to_string()));
        }
        if public_gated
            && GITHUB_REMOTE_ASSET_PATHS.contains(&path)
            && !self.github_tenant_allows_remote_downloader(&principal)
        {
            return Err(AuthError::Forbidden(principal, path.to_string()));
        }
        Ok(Some(principal))
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Tower layer applying [`GrpcAuthService`] to every service of the gRPC
/// server.
#[derive(Clone)]
pub struct GrpcAuthLayer {
    state: Arc<AuthState>,
}

impl GrpcAuthLayer {
    pub fn new(state: Arc<AuthState>) -> Self {
        Self { state }
    }
}

impl<S> tower::Layer<S> for GrpcAuthLayer {
    type Service = GrpcAuthService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GrpcAuthService {
            inner,
            state: self.state.clone(),
        }
    }
}

/// Answers a gRPC call that lacks an accepted credential with
/// `UNAUTHENTICATED`, and one whose credential may not call it with
/// `PERMISSION_DENIED`, as a trailers-only response, before it reaches a
/// service, and records the refusal in the audit trail. Every other call is
/// forwarded with its [`Principal`] in the request extensions.
#[derive(Clone)]
pub struct GrpcAuthService<S> {
    inner: S,
    state: Arc<AuthState>,
}

impl<S> tower::Service<axum::http::Request<BoxBody>> for GrpcAuthService<S>
where
    S: tower::Service<axum::http::Request<BoxBody>, Response = axum::http::Response<BoxBody>>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = axum::http::Response<BoxBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: axum::http::Request<BoxBody>) -> Self::Future {
        let ready = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, ready);
        let state = self.state.clone();
        Box::pin(async move {
            match state
                .authorize_grpc(request.uri().path(), request.headers())
                .await
            {
                Ok(Some(principal)) => {
                    request.extensions_mut().insert(principal);
                }
                Ok(None) => {}
                Err(e) => {
                    let principal = match &e {
                        AuthError::Forbidden(principal, _) => principal.name.as_str(),
                        AuthError::PolicyDenied(principal, _) => principal.as_str(),
                        _ => "unauthenticated",
                    };
                    info!(
                        target: audit::TARGET,
                        event = "grpc_denied",
                        principal,
                        path = request.uri().path(),
                        peer = %audit::peer(request.extensions()),
                        reason = %e,
                    );
                    let status = match e {
                        AuthError::Forbidden(..) | AuthError::PolicyDenied(..) => {
                            tonic::Status::permission_denied(e.to_string())
                        }
                        _ => tonic::Status::unauthenticated(e.to_string()),
                    };
                    return Ok(status.into_http());
                }
            }
            inner.call(request).await
        })
    }
}

/// Parses one tenant-scoped warm token entry (`FERRIS_AUTH_WARM_READER_TOKENS`
/// or `FERRIS_AUTH_WARM_PRODUCER_TOKENS`) of the form `<tenant>:<token>`,
/// requiring an explicit non-shared tenant name regardless of
/// `FERRIS_TENANT_GROUPS`.
fn parse_scoped_tenant_token(entry: &str) -> Option<(String, Membership)> {
    let (tenant_str, token) = entry.split_once(':')?;
    if token.is_empty() {
        return None;
    }
    let tenant = Tenant::parse(tenant_str)?;
    if tenant.is_shared() {
        return None;
    }
    Some((token.to_string(), Membership::Of(vec![tenant])))
}

/// Whether `(method, path)` belongs to the exact HTTP allowlist reachable by a
/// `warm-reader` token: `GET /api/warm-images` and `POST /api/cas/urls` only.
fn is_warm_reader_http_path(method: &Method, path: &str) -> bool {
    (*method == Method::GET && path == "/api/warm-images")
        || (*method == Method::POST && path == "/api/cas/urls")
}

/// Whether `(method, path)` belongs to the exact HTTP allowlist reachable by a
/// `warm-producer` token: `POST /api/warm-leases`, `POST /api/cas/urls`, and
/// `PUT /api/cas/blobs/{hash}/{size}` (two valid path segments) only.
fn is_warm_producer_http_path(method: &Method, path: &str) -> bool {
    if *method == Method::POST && (path == "/api/warm-leases" || path == "/api/cas/urls") {
        return true;
    }
    if *method == Method::PUT {
        if let Some(rest) = path.strip_prefix("/api/cas/blobs/") {
            let mut segments = rest.split('/');
            return match (segments.next(), segments.next(), segments.next()) {
                (Some(hash), Some(size), None) => {
                    !hash.is_empty()
                        && !size.is_empty()
                        && hash != "."
                        && hash != ".."
                        && size != "."
                        && size != ".."
                }
                _ => false,
            };
        }
    }
    false
}

/// Whether `path` belongs to a protected surface: the REST API and MCP.
fn needs_auth(path: &str) -> bool {
    path.starts_with("/api/") || path == "/api" || path.starts_with("/mcp")
}

/// The membership of `token` among `members`, or `None` when it is not one
/// of them.
///
/// Tokens are compared by SHA-256 digest: every comparison runs over the
/// same fixed length regardless of how much of the plaintext matches.
fn member_of(members: &[(String, Membership)], token: &str) -> Option<Membership> {
    let presented = Sha256::digest(token.as_bytes());
    members
        .iter()
        .find(|(configured, _)| Sha256::digest(configured.as_bytes())[..] == presented[..])
        .map(|(_, membership)| membership.clone())
}

fn worker_member_of(
    members: &[(String, Membership, WorkerPool)],
    token: &str,
) -> Option<(Membership, WorkerPool)> {
    let presented = Sha256::digest(token.as_bytes());
    members
        .iter()
        .find(|(configured, _, _)| Sha256::digest(configured.as_bytes())[..] == presented[..])
        .map(|(_, membership, pool)| (membership.clone(), pool.clone()))
}

/// The bearer token of a request: the `Authorization: Bearer` header, or the
/// `token` query parameter, which browser WebSocket handshakes use because
/// they cannot set headers.
fn presented_token(req: &Request) -> Result<&str, AuthError> {
    let from_header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if let Some(token) = from_header {
        return Ok(token);
    }
    let query = req.uri().query().ok_or(AuthError::MissingToken)?;
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix("token="))
        .ok_or(AuthError::MissingToken)
}

/// Whether `path` belongs to the exact read-only BES HTTP allowlist reachable
/// without login when public BES tenants are configured.
fn is_public_bes_read_path(path: &str) -> bool {
    let Some(rest) = path.strip_prefix("/api/") else {
        return false;
    };
    let segments: Vec<&str> = rest.split('/').collect();
    if segments
        .iter()
        .any(|seg| seg.is_empty() || *seg == "." || *seg == "..")
    {
        return false;
    }
    matches!(
        segments.as_slice(),
        ["health"]
            | ["stats"]
            | ["builds"]
            | ["targets"]
            | ["tests"]
            | ["graphs"]
            | ["ci-jobs"]
            | ["ci-jobs", _, _, _, "log"]
            | ["builds", _]
            | ["targets", _]
            | ["tests", _]
            | [
                "builds",
                _,
                "events"
                    | "timeline"
                    | "log"
                    | "inputs"
                    | "profile"
                    | "misses"
                    | "targets"
                    | "graph"
            ]
            | ["builds", _, "graph", "delta"]
            | ["builds", _, "blobs", _, _]
            | [
                "graphs",
                _,
                "status" | "roots" | "children" | "parents" | "hotspots"
            ]
    )
}

/// Whether `method` and `path` target the single dependency graph publish
/// endpoint (`PUT /api/graphs/{workspace}`).
fn is_github_graph_publish_request(method: &Method, path: &str) -> bool {
    if *method != Method::PUT {
        return false;
    }
    let Some(rest) = path.strip_prefix("/api/") else {
        return false;
    };
    let segments: Vec<&str> = rest.split('/').collect();
    if segments
        .iter()
        .any(|seg| seg.is_empty() || *seg == "." || *seg == "..")
    {
        return false;
    }
    matches!(segments.as_slice(), ["graphs", _])
}

/// Whether `principal` is a GitHub Actions OIDC token minted directly on a
/// configured `public_bes: true` repository's `default_branch` (`push` or
/// `workflow_dispatch`) allowed to publish a dependency graph snapshot via
/// `PUT /api/graphs/{workspace}`.
fn allow_github_graph_publish(
    state: &AuthState,
    principal: &Principal,
    method: &Method,
    path: &str,
) -> bool {
    if !principal.issuer.is_github_default_branch()
        || principal.role != Role::Client
        || principal.readonly
        || !is_github_graph_publish_request(method, path)
    {
        return false;
    }
    let Membership::Of(tenants) = &principal.membership else {
        return false;
    };
    if tenants.is_empty() {
        return false;
    }
    let public = state.public_bes_tenants();
    tenants.iter().all(|tenant| public.contains(tenant))
}

/// Whether `req` presented any credential (either an `Authorization` header
/// or a `token=` query parameter), even a malformed one.
fn has_presented_credential(req: &Request) -> bool {
    if req.headers().contains_key(header::AUTHORIZATION) {
        return true;
    }
    req.uri()
        .query()
        .is_some_and(|query| query.split('&').any(|pair| pair.starts_with("token=")))
}

/// Axum middleware enforcing [`AuthConfig`] on the protected paths: a static
/// token or a valid primary OIDC access token is required, anything else gets
/// a `401` with a `WWW-Authenticate: Bearer` challenge — except that when
/// public BES tenants are configured, unauthenticated `GET`/`HEAD` requests to
/// [`is_public_bes_read_path`] receive a read-only anonymous [`Principal`]
/// scoped strictly to those tenants. Worker tokens are refused with `401`, and
/// GitHub Actions OIDC tokens are refused on every protected HTTP path with
/// `403`, except tokens minted directly on a `public_bes: true` repository's
/// configured `default_branch` (`push` / `workflow_dispatch`) publishing
/// snapshots via `PUT /api/graphs/{workspace}`.
/// The caller's [`Principal`] goes into the request extensions.
pub async fn auth_middleware(
    State(state): State<Arc<AuthState>>,
    mut req: Request,
    next: Next,
) -> Response {
    if !state.config.enabled || !needs_auth(req.uri().path()) {
        return next.run(req).await;
    }
    if req.method() == Method::POST && req.uri().path() == "/api/webhooks/github" {
        return next.run(req).await;
    }

    if !has_presented_credential(&req) {
        if matches!(*req.method(), Method::GET | Method::HEAD)
            && is_public_bes_read_path(req.uri().path())
        {
            let public_tenants = state.public_bes_tenants();
            if !public_tenants.is_empty() {
                req.extensions_mut().insert(Principal {
                    role: Role::ReadOnly,
                    name: "public:anonymous".to_string(),
                    membership: Membership::Of(public_tenants),
                    sandboxes: false,
                    readonly: true,
                    issuer: IssuerKind::Primary,
                    worker_pool: WorkerPool::default_pool(),
                    native_ci: None,
                });
                return next.run(req).await;
            }
        }
        return unauthorized(AuthError::MissingToken);
    }

    let token = match presented_token(&req) {
        Ok(token) => token.to_string(),
        Err(e) => return unauthorized(e),
    };

    match state.authorize(&token).await {
        Ok(principal) if principal.issuer.is_github() => {
            if allow_github_graph_publish(&state, &principal, req.method(), req.uri().path()) {
                debug!(
                    "authorized GitHub OIDC graph publish {} for {}",
                    principal.name,
                    req.uri().path()
                );
                req.extensions_mut().insert(principal);
                next.run(req).await
            } else {
                let path = req.uri().path().to_string();
                forbidden(AuthError::Forbidden(principal, path))
            }
        }
        Ok(principal) if principal.role == Role::ReadOnly => {
            let path = req.uri().path().to_string();
            if principal.issuer == IssuerKind::Primary
                && principal.name.starts_with("warm-reader:")
                && is_warm_reader_http_path(req.method(), &path)
            {
                debug!("authorized {} for {}", principal.name, path);
                req.extensions_mut().insert(principal);
                next.run(req).await
            } else {
                forbidden(AuthError::Forbidden(principal, path))
            }
        }
        Ok(principal) if principal.name.starts_with("warm-producer:") => {
            let path = req.uri().path().to_string();
            if is_warm_producer_http_path(req.method(), &path) {
                debug!("authorized {} for {}", principal.name, path);
                req.extensions_mut().insert(principal);
                next.run(req).await
            } else {
                forbidden(AuthError::Forbidden(principal, path))
            }
        }
        Ok(principal) if principal.role == Role::Worker => {
            let path = req.uri().path().to_string();
            unauthorized(AuthError::Forbidden(principal, path))
        }
        Ok(principal) => {
            debug!("authorized {} for {}", principal.name, req.uri().path());
            req.extensions_mut().insert(principal);
            next.run(req).await
        }
        Err(e @ (AuthError::PolicyDenied(..) | AuthError::Forbidden(..))) => forbidden(e),
        Err(e) => unauthorized(e),
    }
}

fn forbidden(error: AuthError) -> Response {
    debug!("request forbidden: {}", error);
    (StatusCode::FORBIDDEN, error.to_string()).into_response()
}

fn unauthorized(error: AuthError) -> Response {
    debug!("request rejected: {}", error);
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer realm=\"ferris-rbe\"")],
        error.to_string(),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request as HttpRequest, routing::get, Router};
    use tower::ServiceExt;

    const SAMPLE_JWKS: &str = r#"{
        "keys": [
            {
                "kid": "rsa-key-1",
                "kty": "RSA",
                "alg": "RS256",
                "use": "sig",
                "n": "oahUIoWw0K0usKNu_O6JuOW77y8fV3d6Va2XYf8WlCUQ",
                "e": "AQAB"
            },
            {
                "kid": "ec-key",
                "kty": "EC",
                "alg": "ES256",
                "crv": "P-256",
                "x": "MKBCTNIcKUSDii11ySs3526iDZ8AiTo7Tu6KPAqv7D4",
                "y": "4Etl6SRW2YiLUrN5vfvVHuhp7x8PxltmWWlbbM4IFyM"
            },
            {
                "kty": "RSA",
                "n": "no-kid-key",
                "e": "AQAB"
            }
        ]
    }"#;

    #[test]
    fn jwks_parsing_keeps_only_rs256_keys_with_kid() {
        let jwks: Jwks = serde_json::from_str(SAMPLE_JWKS).unwrap();
        let by_kid = AuthState::parse_jwks(&jwks);
        assert_eq!(by_kid.len(), 1);
        assert!(by_kid.contains_key("rsa-key-1"));
    }

    #[test]
    fn only_api_and_mcp_paths_require_authentication() {
        for path in ["/api/stats", "/api/builds/abc", "/api", "/mcp", "/mcp/x"] {
            assert!(needs_auth(path), "{path}");
        }
        for path in [
            "/healthz",
            "/readyz",
            "/metrics",
            "/",
            "/builds",
            "/proxy/github.com/foo",
            "/apihealth",
        ] {
            assert!(!needs_auth(path), "{path}");
        }
    }

    #[test]
    fn azp_must_be_in_the_allowlist_unless_it_is_empty() {
        let allowed = vec!["rbe-cli".to_string()];
        assert!(client_allowed(&allowed, Some("rbe-cli")));
        assert!(!client_allowed(&allowed, Some("other-client")));
        assert!(!client_allowed(&allowed, None));

        assert!(client_allowed(&[], Some("anything")));
        assert!(client_allowed(&[], None));
    }

    #[test]
    fn a_required_role_must_be_among_the_realm_roles() {
        let roles = vec!["offline_access".to_string(), "ferrisrbe-user".to_string()];
        assert!(role_granted(Some("ferrisrbe-user"), &roles));
        assert!(!role_granted(
            Some("ferrisrbe-user"),
            &["offline_access".to_string()]
        ));
        assert!(!role_granted(Some("ferrisrbe-user"), &[]));
        assert!(role_granted(None, &[]));
    }

    #[test]
    fn a_required_group_matches_its_name_path_or_subgroups() {
        let groups = |names: &[&str]| names.iter().map(|g| g.to_string()).collect::<Vec<_>>();
        assert!(group_granted(Some("Platform"), &groups(&["/Platform"])));
        assert!(group_granted(Some("Platform"), &groups(&["Platform"])));
        assert!(group_granted(
            Some("/Platform"),
            &groups(&["/Platform/ops"])
        ));
        assert!(!group_granted(
            Some("Platform"),
            &groups(&["/Platform Tech"])
        ));
        assert!(!group_granted(Some("Platform"), &groups(&["/PlatformX"])));
        assert!(!group_granted(
            Some("Platform"),
            &groups(&["/tenants/Platform"])
        ));
        assert!(!group_granted(Some("Platform"), &[]));
        assert!(group_granted(None, &[]));
    }

    #[test]
    fn realm_roles_are_read_from_keycloak_claims_and_default_to_none() {
        let mapping = ClaimMapping::default();
        let with_roles = mapping.read(&serde_json::json!(
            {"iss":"i","exp":1,"realm_access":{"roles":["ferrisrbe-user"]}}
        ));
        assert_eq!(with_roles.roles, vec!["ferrisrbe-user"]);
        let without = mapping.read(&serde_json::json!({"iss":"i","exp":1}));
        assert!(without.roles.is_empty());
    }

    #[test]
    fn a_keycloak_token_reads_as_it_always_did() {
        let claims = ClaimMapping::default().read(&serde_json::json!({
            "iss": "https://kc/realms/acme", "exp": 9, "azp": "acme-cli",
            "preferred_username": "ana", "realm_access": {"roles": ["ferris-sandbox"]},
            "groups": ["/Platform", "/tenants/acme"],
        }));
        assert_eq!(
            claims,
            Claims {
                iss: "https://kc/realms/acme".into(),
                exp: 9,
                client: Some("acme-cli".into()),
                user: Some("ana".into()),
                roles: vec!["ferris-sandbox".into()],
                groups: vec!["/Platform".into(), "/tenants/acme".into()],
            }
        );
    }

    #[test]
    fn okta_and_entra_tokens_read_through_their_mapping() {
        let okta = ClaimMapping {
            roles: "groups".into(),
            client: vec!["cid".into()],
            user: vec!["email".into(), "sub".into()],
            principal_prefix: "okta".into(),
            ..ClaimMapping::default()
        };
        let claims = okta.read(&serde_json::json!({
            "iss": "https://acme.okta.com/oauth2/default", "exp": 9, "cid": "0oa1",
            "sub": "00u1", "groups": ["ferris-users", "acme"],
        }));
        assert_eq!(claims.client.as_deref(), Some("0oa1"));
        assert_eq!(claims.user.as_deref(), Some("00u1"));
        assert_eq!(claims.roles, ["ferris-users", "acme"]);

        let entra = ClaimMapping {
            roles: "roles".into(),
            client: vec!["azp".into(), "appid".into()],
            user: vec!["preferred_username".into()],
            principal_prefix: "entra".into(),
            ..ClaimMapping::default()
        };
        let v1 = entra.read(&serde_json::json!({
            "iss": "https://sts.windows.net/t/", "exp": 9, "appid": "a1",
            "roles": "Ferris.User", "groups": ["5f0c-guid"],
        }));
        assert_eq!(v1.client.as_deref(), Some("a1"));
        assert_eq!(v1.roles, ["Ferris.User"]);
        assert_eq!(v1.groups, ["5f0c-guid"]);
        assert_eq!(v1.user, None);
    }

    #[test]
    fn a_namespaced_claim_is_read_whole_before_as_a_path() {
        let mapping = ClaimMapping {
            roles: "https://ferris.example.com/roles".into(),
            ..ClaimMapping::default()
        };
        let claims = mapping.read(&serde_json::json!({
            "https://ferris.example.com/roles": ["admin"],
        }));
        assert_eq!(claims.roles, ["admin"]);
    }

    #[test]
    fn comma_separated_lists_drop_blank_entries() {
        assert_eq!(
            comma_separated(" rbe-cli, ,ferris-rbe-ui ,"),
            vec!["rbe-cli".to_string(), "ferris-rbe-ui".to_string()]
        );
        assert!(comma_separated("").is_empty());
    }

    #[tokio::test]
    async fn without_a_realm_only_static_tokens_pass() {
        let state = AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec!["s3cret".to_string()],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        });
        assert!(state.authorize("s3cret").await.is_ok());
        assert!(matches!(
            state.authorize("header.payload.signature").await,
            Err(AuthError::NoIssuer)
        ));
    }

    #[tokio::test]
    async fn disabled_auth_passes_everything_through() {
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: false,
            grpc_enabled: false,
            issuer: Some("https://keycloak.example.com/realms/ferris".to_string()),
            allowed_clients: vec!["rbe-cli".to_string()],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));
        let app = Router::new()
            .route("/api/stats", get(|| async { "stats" }))
            .layer(axum::middleware::from_fn_with_state(state, auth_middleware));

        let response = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/stats")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn enabled_auth_rejects_api_but_not_probes() {
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: false,
            issuer: Some("https://keycloak.example.com/realms/ferris".to_string()),
            allowed_clients: vec!["rbe-cli".to_string()],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));
        let app = Router::new()
            .route("/api/stats", get(|| async { "stats" }))
            .route("/healthz", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(state, auth_middleware));

        let response = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/stats")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let response = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn static_token_authorizes_headless_clients() {
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: false,
            issuer: Some("https://keycloak.example.com/realms/ferris".to_string()),
            allowed_clients: vec!["rbe-cli".to_string()],
            required_role: None,
            required_group: None,
            static_tokens: vec!["opaque-machine-token".to_string()],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));
        let app = Router::new()
            .route("/api/stats", get(|| async { "stats" }))
            .layer(axum::middleware::from_fn_with_state(state, auth_middleware));

        let authorized = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/stats")
                    .header(header::AUTHORIZATION, "Bearer opaque-machine-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(authorized.status(), StatusCode::OK);

        let rejected = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/stats")
                    .header(header::AUTHORIZATION, "Bearer opaque-machine-tokfn")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);

        let via_query = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/stats?token=opaque-machine-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(via_query.status(), StatusCode::OK);
    }

    fn with_issuer(issuer: Option<String>) -> AuthState {
        AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        })
    }

    /// An issuer at `/oidc` whose discovery document names `named` as the
    /// issuer; the URL of the served one.
    async fn serve_discovery(named: impl Fn(&str) -> String + Send + Sync + 'static) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let issuer = format!("{base}/oidc");
        let document = serde_json::json!({
            "issuer": named(&issuer),
            "jwks_uri": format!("{base}/oidc/keys"),
        });
        let app = Router::new().route(
            "/oidc/.well-known/openid-configuration",
            get(move || {
                let document = document.clone();
                async move { axum::Json(document) }
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        issuer
    }

    #[tokio::test]
    async fn the_keys_are_where_the_issuers_discovery_document_says() {
        let issuer = serve_discovery(|issuer| issuer.to_string()).await;
        let state = with_issuer(Some(issuer.clone()));
        assert_eq!(state.jwks_uri().await.unwrap(), format!("{issuer}/keys"));

        let trailing = with_issuer(Some(format!("{issuer}/")));
        assert!(matches!(
            trailing.jwks_uri().await,
            Err(AuthError::Discovery(_))
        ));
    }

    #[tokio::test]
    async fn a_discovery_document_of_another_issuer_is_refused() {
        let issuer = serve_discovery(|_| "https://evil.example.com".to_string()).await;
        let error = with_issuer(Some(issuer)).jwks_uri().await.unwrap_err();
        assert!(error.to_string().contains("evil.example.com"), "{error}");
        assert!(matches!(
            with_issuer(None).jwks_uri().await,
            Err(AuthError::NoIssuer)
        ));
    }

    /// A throwaway RSA key made for these tests alone, and its public half
    /// as a JWK modulus.
    const TEST_KEY: &str = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEAzuvhnSpbFsCGQW7YoPP/UZ9MDj7K4tYhnza4Xzqs/RpuThtC\nGULbWvGX1duOsW4o+mWr/W7i3Le+p8g3sEvx8W2FMQYKVJUUt18i8qv+pkuZ0Yk6\nallXlDLvDppRQuT/OD+QhKTeAvo5nYnmGlNYE7cG+sTHIROSJqyR812/bl9gSnrJ\nKnIvYdW1KZkWnkt5SlAqsgJD4dEKhiNnEy2L61yRp1MXfKzTcghGdHM9BicEuuqk\nDvicPER+t/TbeCIXpyAJjTq0MxuChTNtIDlR2Rs0ZWGJfJJI+KIMRkZnZ7Imvky4\nnoxXZXQO/TIKsKyx134AuS4hd6YhHLPoVwairQIDAQABAoIBAQDLLuJmsq2pJLlw\nTQkY2x7tpi9Hma8dmMiBD3lxwSsWibqgpbF9HqJIpgzDKYnvfk1suyNsg1LvCtqC\n5F6SlbBosnNkFRtVvOIPwbKOegdegcPz9f1PapVN58nIHA4JUtWuBPTC2yVJ5S1o\nHX2+gfJtwX5wBYPHXfFYWoIiZ/7Ov8LBfEq4oUJGY1HvO6Lxt1RnmeglaHBjt4sU\nfKYh7tV4vMu/Vtx5/DTn2gko3ZlgBpqSfzie/kyWw47SMgpO9lzZ/HQUwiqLpAqt\nPAbDUchb8w/GuDuRxAQySgkeIQMQxLi4LRWhIv2cloxaqQM49N7ZUuNk3qZAsaXU\n8BmeX0DhAoGBAOlEcv1yxk/4esPdmasQShYq9fWH0fiODnJtGhzQYg6VQ2Sbp4bj\njXHSl0O+SCCWVc7O1X0anlriOfh2HYO1cF5d+WlPsM9Hz0cNngGSvKKbp4GZjTaF\npCQaIQ/u60gU/QMCkmXVeVPvxqkG9FBnqSVsAeYYycuLfpVpHn1f1C61AoGBAOMW\nJ0DhKqVWV3v+YCZf91ysn7mqKx2ZSfXXM1PmwzvHlVVNkXo66VcATKi3ZAAWLwbb\nfa/m/JHW63QXIySI+VJVC0fOq08G0tg0nDoCMXLj1igN6Ky3sFAuWLbWADscVhkM\ndJGjTNXpnwaaXtFQduKYhHeOEJnauyEsuk3dPqcZAoGAM0PSzbaitMKUIGWcNwce\ncR7B7VMLJ0f5DtbBbWGymyfcpsi6mZ9632/7xGyWJ2tCsm+sZZErCig7u0oiFGcU\nqfiXLrjPz84lVKU+e3QHNulkd8wKR9g5CaIgcAL+/Fl4fWfcSrsOrg69JzqbCOyv\nNMU26Z27A5vFlwqCI+WimR0CgYA601VN0EZs2CYHf8jGiBubDTi/Lt7GZxwqrBmm\nxWOTy8racyKZaENj/zbcic1E3HpIK3mupIaO/P63bvryju0PL+qhKl9kNF9QFKjX\nuhO3MGActiWtAFSTIL5odp1OsrN2/6v+wi+4RjGk0z52uIJjhqDiG5IfWPMaz+xf\nGU4OmQKBgQDLSsYoFMrsTd5fmak2Y/8R/Q6MkE1Yf6HAJSK0j5eNglcGx1qg+wE4\nTQ96NZXOLfSqO2iQc81VBqORo5KICpfJBOqKHQKma730CLIZJh5NMSsXwP6WNfmC\nkKUyE0q8BILjt7yaJXHzlsHGYaMHU4HEVPUefAFF8/6A/9PVEboslg==\n-----END RSA PRIVATE KEY-----";
    const TEST_KEY_MODULUS: &str = "zuvhnSpbFsCGQW7YoPP_UZ9MDj7K4tYhnza4Xzqs_RpuThtCGULbWvGX1duOsW4o-mWr_W7i3Le-p8g3sEvx8W2FMQYKVJUUt18i8qv-pkuZ0Yk6allXlDLvDppRQuT_OD-QhKTeAvo5nYnmGlNYE7cG-sTHIROSJqyR812_bl9gSnrJKnIvYdW1KZkWnkt5SlAqsgJD4dEKhiNnEy2L61yRp1MXfKzTcghGdHM9BicEuuqkDvicPER-t_TbeCIXpyAJjTq0MxuChTNtIDlR2Rs0ZWGJfJJI-KIMRkZnZ7Imvky4noxXZXQO_TIKsKyx134AuS4hd6YhHLPoVwairQ";

    /// An issuer at `/oidc` that publishes [`TEST_KEY`] under the id `test`.
    async fn serve_issuer() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}/oidc", listener.local_addr().unwrap());
        let document = serde_json::json!({
            "issuer": issuer,
            "jwks_uri": format!("{issuer}/keys"),
        });
        let keys = serde_json::json!({"keys": [{
            "kid": "test", "kty": "RSA", "alg": "RS256", "use": "sig",
            "n": TEST_KEY_MODULUS, "e": "AQAB",
        }]});
        let app = Router::new()
            .route(
                "/oidc/.well-known/openid-configuration",
                get(move || {
                    let document = document.clone();
                    async move { axum::Json(document) }
                }),
            )
            .route(
                "/oidc/keys",
                get(move || {
                    let keys = keys.clone();
                    async move { axum::Json(keys) }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        issuer
    }

    fn signed(claims: serde_json::Value) -> String {
        let mut header = jsonwebtoken::Header::new(Algorithm::RS256);
        header.kid = Some("test".into());
        let key = jsonwebtoken::EncodingKey::from_rsa_pem(TEST_KEY.as_bytes()).unwrap();
        jsonwebtoken::encode(&header, &claims, &key).unwrap()
    }

    #[tokio::test]
    async fn a_token_of_the_discovered_issuer_validates_and_one_of_another_does_not() {
        let issuer = serve_issuer().await;
        let state = with_issuer(Some(issuer.clone()));
        let exp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 600;
        let claims = state
            .validate(&signed(serde_json::json!({
                "iss": issuer, "exp": exp, "azp": "ferris-rbe-ui",
                "preferred_username": "ana", "groups": ["/Platform"],
            })))
            .await
            .unwrap();
        assert_eq!(claims.user.as_deref(), Some("ana"));
        assert!(state
            .validate(&signed(serde_json::json!({
                "iss": "https://another.example.com", "exp": exp,
            })))
            .await
            .is_err());
    }

    fn grpc_state(grpc_enabled: bool) -> Arc<AuthState> {
        Arc::new(AuthState::new(AuthConfig {
            enabled: false,
            grpc_enabled,
            issuer: Some("http://127.0.0.1:9/realms/ferris".to_string()),
            allowed_clients: vec!["rbe-cli".to_string()],
            required_role: None,
            required_group: None,
            static_tokens: vec![
                "ci-machine-token".to_string(),
                "also-a-worker-token".to_string(),
                "also-read-only-token".to_string(),
            ],
            readonly_tokens: vec![
                "sandbox-token".to_string(),
                "also-read-only-token".to_string(),
            ],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![
                "worker-token".to_string(),
                "also-a-worker-token".to_string(),
            ],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }))
    }

    /// A gRPC client of `state` in front of a service that always answers
    /// `200` with an empty body; returns the `grpc-status` of the reply, or
    /// `None` when the call reached the service.
    async fn grpc_status_of(
        state: Arc<AuthState>,
        path: &str,
        authorization: Option<&str>,
    ) -> Option<String> {
        use tower::{Layer as _, Service as _};
        let backend = tower::service_fn(|_: axum::http::Request<BoxBody>| async {
            Ok::<_, std::convert::Infallible>(axum::http::Response::new(tonic::body::empty_body()))
        });
        let mut service = GrpcAuthLayer::new(state).layer(backend);
        let mut request = axum::http::Request::builder().uri(path);
        if let Some(value) = authorization {
            request = request.header(header::AUTHORIZATION, value);
        }
        let response = service
            .call(request.body(tonic::body::empty_body()).unwrap())
            .await
            .unwrap();
        response
            .headers()
            .get("grpc-status")
            .map(|v| v.to_str().unwrap().to_string())
    }

    const CAS_PATH: &str =
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";

    #[tokio::test]
    async fn grpc_calls_pass_while_grpc_auth_is_disabled() {
        assert_eq!(
            grpc_status_of(grpc_state(false), CAS_PATH, None).await,
            None
        );
    }

    #[tokio::test]
    async fn grpc_calls_without_a_credential_are_unauthenticated() {
        let unauthenticated = Some((tonic::Code::Unauthenticated as i32).to_string());
        assert_eq!(
            grpc_status_of(grpc_state(true), CAS_PATH, None).await,
            unauthenticated
        );
        assert_eq!(
            grpc_status_of(grpc_state(true), CAS_PATH, Some("Basic abc")).await,
            unauthenticated,
            "only bearer credentials are accepted"
        );
        assert_eq!(
            grpc_status_of(grpc_state(true), CAS_PATH, Some("Bearer not-a-jwt")).await,
            unauthenticated
        );
    }

    #[tokio::test]
    async fn grpc_static_token_reaches_the_service() {
        assert_eq!(
            grpc_status_of(grpc_state(true), CAS_PATH, Some("Bearer ci-machine-token")).await,
            None
        );
    }

    const WORKER_PATH: &str = "/ferris.rbe.worker.WorkerService/StreamWork";
    const ACTION_CACHE_PATH: &str =
        "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";

    #[tokio::test]
    async fn keycloak_users_read_but_do_not_write_the_action_cache() {
        let state = grpc_state(true);
        let digest: [u8; 32] = Sha256::digest(b"laptop-jwt").into();
        state
            .verified
            .insert(
                digest,
                (unix_now() + 60, Arc::new(developer("laptop-user"))),
            )
            .await;
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());

        assert_eq!(
            grpc_status_of(state.clone(), ACTION_CACHE_PATH, Some("Bearer laptop-jwt")).await,
            denied
        );
        for path in [
            "/build.bazel.remote.execution.v2.ActionCache/GetActionResult",
            CAS_PATH,
            "/build.bazel.remote.execution.v2.Execution/Execute",
        ] {
            assert_eq!(
                grpc_status_of(state.clone(), path, Some("Bearer laptop-jwt")).await,
                None,
                "{path}"
            );
        }
        assert_eq!(
            grpc_status_of(state, WORKER_PATH, Some("Bearer laptop-jwt")).await,
            denied
        );
    }

    #[tokio::test]
    async fn static_tokens_write_the_action_cache() {
        assert_eq!(
            grpc_status_of(
                grpc_state(true),
                ACTION_CACHE_PATH,
                Some("Bearer ci-machine-token")
            )
            .await,
            None
        );
    }

    #[tokio::test]
    async fn only_worker_tokens_open_the_worker_stream() {
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());
        assert_eq!(
            grpc_status_of(grpc_state(true), WORKER_PATH, Some("Bearer worker-token")).await,
            None
        );
        assert_eq!(
            grpc_status_of(
                grpc_state(true),
                WORKER_PATH,
                Some("Bearer ci-machine-token")
            )
            .await,
            denied
        );
    }

    #[tokio::test]
    async fn worker_tokens_reach_only_the_cas_besides_their_stream() {
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());
        for path in [CAS_PATH, "/google.bytestream.ByteStream/Read"] {
            assert_eq!(
                grpc_status_of(grpc_state(true), path, Some("Bearer worker-token")).await,
                None,
                "{path}"
            );
        }
        for path in [
            ACTION_CACHE_PATH,
            "/build.bazel.remote.execution.v2.Execution/Execute",
            "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream",
        ] {
            assert_eq!(
                grpc_status_of(grpc_state(true), path, Some("Bearer worker-token")).await,
                denied,
                "{path}"
            );
        }
    }

    #[tokio::test]
    async fn read_only_tokens_cannot_write_the_action_cache() {
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());
        for token in ["Bearer sandbox-token", "Bearer also-read-only-token"] {
            assert_eq!(
                grpc_status_of(grpc_state(true), ACTION_CACHE_PATH, Some(token)).await,
                denied,
                "{token} wrote the Action Cache"
            );
            assert_eq!(
                grpc_status_of(grpc_state(true), CAS_PATH, Some(token)).await,
                None,
                "{token} cannot reach the CAS"
            );
        }
        let state = grpc_state(true);
        assert_eq!(
            state.authorize("also-read-only-token").await.unwrap().role,
            Role::Developer
        );
        assert!(member_of(&state.static_members, "also-read-only-token").is_none());
    }

    #[tokio::test]
    async fn a_token_listed_as_both_static_and_worker_is_a_worker_token() {
        let state = grpc_state(true);
        assert_eq!(
            state.authorize("also-a-worker-token").await.unwrap().role,
            Role::Worker
        );
        assert!(member_of(&state.static_members, "also-a-worker-token").is_none());
    }

    #[tokio::test]
    async fn grpc_health_checks_need_no_credential() {
        for path in ["/grpc.health.v1.Health/Check", "/AWS.ALB/healthcheck"] {
            assert_eq!(
                grpc_status_of(grpc_state(true), path, None).await,
                None,
                "{path}"
            );
        }
    }

    fn tenancy_state() -> Arc<AuthState> {
        Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: Some("http://127.0.0.1:9/realms/ferris".to_string()),
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec!["acme:acme-ci-token".to_string(), "bare-token".to_string()],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![
                "worker-token".to_string(),
                "acme:acme-worker-token".to_string(),
            ],
            tenancy: TenancyConfig {
                group_prefix: Some("/tenants/".to_string()),
                group_tenants: None,
                operator_role: Some("ferrisrbe-admin".to_string()),
            },
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }))
    }

    #[tokio::test]
    async fn with_tenancy_static_tokens_act_for_the_tenant_written_before_them() {
        let state = tenancy_state();
        let ci = state.authorize("acme-ci-token").await.unwrap();
        assert_eq!(ci.role, Role::Client);
        assert_eq!(ci.membership.resolve("").unwrap().as_str(), "acme");
        assert!(
            state.authorize("acme:acme-ci-token").await.is_err(),
            "the tenant prefix is not part of the token"
        );
        let bare = state.authorize("bare-token").await.unwrap();
        assert_eq!(bare.membership, Membership::Of(Vec::new()));
        let worker = state.authorize("worker-token").await.unwrap();
        assert_eq!(worker.membership, Membership::Unscoped);
        let acme_worker = state.authorize("acme-worker-token").await.unwrap();
        assert_eq!(acme_worker.role, Role::Worker);
        assert_eq!(acme_worker.membership.resolve("").unwrap().as_str(), "acme");
    }

    #[tokio::test]
    async fn http_requests_carry_the_principal_and_refuse_worker_tokens() {
        let app = Router::new()
            .route(
                "/api/whoami",
                get(|req: Request| async move {
                    req.extensions()
                        .get::<Principal>()
                        .map(|p| p.membership.resolve("").unwrap().to_string())
                        .unwrap_or_default()
                }),
            )
            .layer(axum::middleware::from_fn_with_state(
                tenancy_state(),
                auth_middleware,
            ));
        let call = |token: &'static str| {
            let app = app.clone();
            async move {
                app.oneshot(
                    HttpRequest::builder()
                        .uri("/api/whoami")
                        .header(header::AUTHORIZATION, format!("Bearer {token}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        let ci = call("acme-ci-token").await;
        assert_eq!(ci.status(), StatusCode::OK);
        let body = axum::body::to_bytes(ci.into_body(), 1024).await.unwrap();
        assert_eq!(&body[..], b"acme");
        assert_eq!(
            call("worker-token").await.status(),
            StatusCode::UNAUTHORIZED
        );
    }

    fn developer(user: &str) -> Principal {
        Principal {
            role: Role::Developer,
            name: format!("keycloak:{user}"),
            membership: Membership::Unscoped,
            sandboxes: false,
            readonly: false,
            issuer: IssuerKind::Primary,
            worker_pool: WorkerPool::default_pool(),
            native_ci: None,
        }
    }

    #[tokio::test]
    async fn verified_keycloak_tokens_are_trusted_until_their_expiry() {
        let state = grpc_state(true);
        let live = "live-token";
        let lapsed = "lapsed-token";
        let digest = |t: &str| -> [u8; 32] { Sha256::digest(t.as_bytes()).into() };
        state
            .verified
            .insert(
                digest(live),
                (unix_now() + 60, Arc::new(developer("alice"))),
            )
            .await;
        state
            .verified
            .insert(digest(lapsed), (unix_now() - 1, Arc::new(developer("bob"))))
            .await;

        assert_eq!(state.authorize(live).await.unwrap(), developer("alice"));
        assert!(
            state.authorize(lapsed).await.is_err(),
            "an expired cached token must be re-verified, and this one cannot be"
        );
        assert!(state.verified.get(&digest(lapsed)).await.is_none());
    }

    #[test]
    fn tokens_are_matched_by_digest() {
        let members = vec![
            ("alpha".to_string(), Membership::Unscoped),
            ("beta".to_string(), Membership::Operator),
        ];
        assert_eq!(member_of(&members, "alpha"), Some(Membership::Unscoped));
        assert_eq!(member_of(&members, "beta"), Some(Membership::Operator));
        assert_eq!(member_of(&members, "alphb"), None);
        assert_eq!(member_of(&members, ""), None);
        assert_eq!(member_of(&[], "alpha"), None);
    }

    #[tokio::test]
    async fn readonly_tokens_set_readonly_flag_and_worker_is_rejected_on_graph_api() {
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec!["ci-token".to_string()],
            readonly_tokens: vec!["ro-token".to_string()],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec!["worker-token".to_string()],
            claims: ClaimMapping::default(),
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));

        let ro = state.authorize("ro-token").await.unwrap();
        assert!(ro.readonly);
        assert_eq!(ro.role, Role::Developer);

        let ci = state.authorize("ci-token").await.unwrap();
        assert!(!ci.readonly);
        assert_eq!(ci.role, Role::Client);

        let app = Router::new()
            .route(
                "/api/graphs/demo",
                axum::routing::put(
                    |axum::Extension(p): axum::Extension<Principal>| async move {
                        if p.readonly {
                            StatusCode::FORBIDDEN
                        } else {
                            StatusCode::OK
                        }
                    },
                ),
            )
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&state),
                auth_middleware,
            ));

        let send_put = |token: &str| {
            let app = app.clone();
            let req = HttpRequest::builder()
                .method(axum::http::Method::PUT)
                .uri("/api/graphs/demo")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap();
            async move { app.oneshot(req).await.unwrap().status() }
        };

        assert_eq!(send_put("worker-token").await, StatusCode::UNAUTHORIZED);
        assert_eq!(send_put("ro-token").await, StatusCode::FORBIDDEN);
        assert_eq!(send_put("ci-token").await, StatusCode::OK);
    }

    /// Second throwaway RSA key dedicated to the mock GitHub OIDC issuer so
    /// tests verify cross-issuer key isolation.
    const GITHUB_TEST_KEY: &str = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAw2VmXNazyQSIeNowef9Y7mZ3+zy4b9iyNbAlNMZAglXX8FOs\nuWNJiPF0ytN4gp7k2V4BiROGu9ITqpM8UVwq6Ucubbu15IFipk+xDp5cp0KwgYyN\nxuWPyE48DiW0HDu3ZIyUgM3eRoat6EoLqNoiAqBwSGeoGn7q9ahH1kq7vcZ00o2w\n9VeJ3eYiWoVa2joZRloKoNH0bPPqVgWsb4OIdXyhN7zob4EOswH0Fpe/Qi2dpcnh\nGiBsXq6fAhePYmvNjEHU/vVhLJCLvzBN5nk26ggVYsYMbWNr/3uWBX32UIbloA7y\n7MzcC+UXzC3XNMKr3zfS01yUdxJpUrFKgCKi+QIDAQABAoIBAC4xGXrXEtdxp+WS\nByXAFMD/HlwZZayjOLXyd0k7mOJ28r6QuWN2MlsaYbbVOUb/0zADxi8mm5JpPlbz\nya2eMVLGjhZI6t4jLDQO4NeI3nR4Eov9s0KS4GPFAvOBPEv0Xg16Il00zdg0XIZu\ngsUfFC00ynaDcr0YxejfKGRjdHCPQQYi8y+LQg020qSaSijspX8g7CVdMJDeY+Ac\nr4TSAO4bMsAWJLChbJAYXqxVhQ6HVNRoK2I/cgqFJjK6+08pQieSoJ9+KSn5Qjxy\nlpQi50R+JhcgIy6KnEVXmMQlHia5JPCRZvaz/QIYbzKzNCIn3Oz/24Ybk3dqDSmU\nJSLkY9ECgYEA7BmcTSRJ4X4Pt2+k0y39UAWMKv56AhmK+4zbUEiBxcXtHNsrMTkK\nIugtHyvdXybXLoEMnMfMcZ7vVHz3AqDsCoS/b4GTbPB1ln5R8IquurP3CMUJjap9\nSa9m+Bsqu1Mm+I5BCWyfE71rCTJ2SYHRM4qD6To5WCYmUXw54gnRb+UCgYEA092C\nk886efOo4YiHntXY2DG2EzdQj8twH+9ohx8y+Mx5iwQSExqrgzB8UZNlzRyz4rr4\nyc8NCffCUc8VcgB2Cm45Pkb9lDKMNQ5K9RDymQnPPiIA/zRadpV7V5yZnbRNcRTO\nVTuXF5GfEKWsZyCC4FUnCkyIWbpu7xSGIqIDbYUCgYB6uIEu88rXQ6BFt+lTv5bo\nzkliW63tg3tjb37bxyR1OYEbO6zCxCRJqqcxiapieBznVjrJD21sLbG3F9GI8z5d\n5UxgWFjaCk8Er5pFzsAt2bdxPoHNui2vbFW4Zt6aSgl6ru6NSIGTUCTfvfQQF0M3\naCtSwmnmMMZAGrM3k+TiJQKBgQCdp7gDRbG+DhMdwPsqtvcl6dgTdJX+auSE3yJp\nak4D1iSbzeulS7NVbD8WdRjMCQ/TKE753ZlWUYfIWNEchDtSh7MRJMKOBQ9Qa9Jb\nisD8INCW67bSMaMfmxytlVq6f/EgtNrVkgJdB3/WY3JnS0oYpUTn5QuRuanTPvKR\n0v26AQKBgGdEYELf9xOjdBOvn0q2SSBa1EetFmVQ0XPt5GaNpkOzGYBjS9i6i/Xs\nWVSBHEhM0VzxOBo14r9ONNew2qbDTJAE+cPIdoAZFrWoOFxD5p0qQcpOLvCikdAy\nRUhpP/qlIc9yJYjsdKC9ihcC8L9PP+C7NTuwUM498iy5m5KiIWL0\n-----END RSA PRIVATE KEY-----\n";
    const GITHUB_TEST_KEY_MODULUS: &str = "w2VmXNazyQSIeNowef9Y7mZ3-zy4b9iyNbAlNMZAglXX8FOsuWNJiPF0ytN4gp7k2V4BiROGu9ITqpM8UVwq6Ucubbu15IFipk-xDp5cp0KwgYyNxuWPyE48DiW0HDu3ZIyUgM3eRoat6EoLqNoiAqBwSGeoGn7q9ahH1kq7vcZ00o2w9VeJ3eYiWoVa2joZRloKoNH0bPPqVgWsb4OIdXyhN7zob4EOswH0Fpe_Qi2dpcnhGiBsXq6fAhePYmvNjEHU_vVhLJCLvzBN5nk26ggVYsYMbWNr_3uWBX32UIbloA7y7MzcC-UXzC3XNMKr3zfS01yUdxJpUrFKgCKi-Q";

    const GITHUB_AUDIENCE: &str = "https://rbe.example.com";

    async fn serve_issuer_with_key(kid: &'static str, modulus: &'static str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}/oidc", listener.local_addr().unwrap());
        let document = serde_json::json!({
            "issuer": issuer,
            "jwks_uri": format!("{issuer}/keys"),
        });
        let keys = serde_json::json!({"keys": [{
            "kid": kid, "kty": "RSA", "alg": "RS256", "use": "sig",
            "n": modulus, "e": "AQAB",
        }]});
        let app = Router::new()
            .route(
                "/oidc/.well-known/openid-configuration",
                get(move || {
                    let document = document.clone();
                    async move { axum::Json(document) }
                }),
            )
            .route(
                "/oidc/keys",
                get(move || {
                    let keys = keys.clone();
                    async move { axum::Json(keys) }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        issuer
    }

    fn signed_with(pem: &str, kid: &str, claims: serde_json::Value) -> String {
        let mut header = jsonwebtoken::Header::new(Algorithm::RS256);
        header.kid = Some(kid.to_string());
        let key = jsonwebtoken::EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap();
        jsonwebtoken::encode(&header, &claims, &key).unwrap()
    }

    async fn multi_issuer_state() -> (Arc<AuthState>, String, String) {
        let primary_issuer = serve_issuer_with_key("kc-key", TEST_KEY_MODULUS).await;
        let github_issuer = serve_issuer_with_key("gh-key", GITHUB_TEST_KEY_MODULUS).await;
        let github_oidc = GitHubOidcConfig {
            issuer: github_issuer.clone(),
            audience: GITHUB_AUDIENCE.to_string(),
            repos: vec![rbe_core::github_oidc::GitHubRepoPolicy {
                tenant: "gh-rules-vite".to_string(),
                repository_id: "1398659858".to_string(),
                repository_owner_id: "13787208".to_string(),
                default_branch: "main".to_string(),
                allow_release_tags: false,
                pr_role: rbe_core::github_oidc::GitHubPrRole::Developer,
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
        };
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: Some(primary_issuer.clone()),
            allowed_clients: vec!["rbe-cli".to_string()],
            required_role: None,
            required_group: None,
            static_tokens: vec!["ci-machine-token".to_string()],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec!["worker-machine-token".to_string()],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(github_oidc),
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));
        (state, primary_issuer, github_issuer)
    }

    fn github_jwt(github_issuer: &str, event: &str, git_ref: &str) -> String {
        let now = unix_now();
        signed_with(
            GITHUB_TEST_KEY,
            "gh-key",
            serde_json::json!({
                "iss": github_issuer,
                "aud": GITHUB_AUDIENCE,
                "nbf": now - 10,
                "exp": now + 300,
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "event_name": event,
                "ref": git_ref,
                "job_workflow_ref": format!("xangcastle/rules_vite/.github/workflows/ferris-ci.yml@{git_ref}"),
                "run_id": "4242",
            }),
        )
    }

    #[tokio::test]
    async fn github_push_and_workflow_dispatch_grant_client_on_allowlisted_grpc_only() {
        let (state, _, github_issuer) = multi_issuer_state().await;
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());

        for event in ["push", "workflow_dispatch"] {
            let token = github_jwt(&github_issuer, event, "refs/heads/main");
            let principal = state.authorize(&token).await.unwrap();
            assert_eq!(principal.role, Role::Client);
            assert_eq!(
                principal.issuer,
                IssuerKind::GitHub {
                    default_branch: true
                }
            );
            assert_eq!(principal.name, "github:1398659858:4242");
            assert_eq!(
                principal.membership.resolve("").unwrap().as_str(),
                "gh-rules-vite"
            );
            assert!(!principal.sandboxes);

            let bearer = format!("Bearer {token}");
            for path in CACHE_READ_PATHS
                .iter()
                .chain(GITHUB_EXEC_AND_WRITE_PATHS.iter())
                .chain(std::iter::once(&UPDATE_ACTION_RESULT_PATH))
            {
                assert_eq!(
                    grpc_status_of(state.clone(), path, Some(&bearer)).await,
                    None,
                    "{event} should reach {path}"
                );
            }
            for blocked in [
                "/build.bazel.remote.asset.v1.Fetch/FetchBlob",
                "/build.bazel.remote.asset.v1.Fetch/FetchDirectory",
                WORKER_PATH,
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/SplitBlob",
                "/unknown.v1.Future/Call",
            ] {
                assert_eq!(
                    grpc_status_of(state.clone(), blocked, Some(&bearer)).await,
                    denied,
                    "{event} must be denied on {blocked}"
                );
            }
        }
    }

    #[tokio::test]
    async fn github_pull_request_grants_developer_without_action_cache_write() {
        let (state, _, github_issuer) = multi_issuer_state().await;
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());
        let token = github_jwt(&github_issuer, "pull_request", "refs/pull/19/merge");
        let principal = state.authorize(&token).await.unwrap();
        assert_eq!(principal.role, Role::Developer);
        assert_eq!(
            principal.issuer,
            IssuerKind::GitHub {
                default_branch: false
            }
        );
        assert_eq!(
            principal.membership.resolve("").unwrap().as_str(),
            "gh-rules-vite"
        );

        let bearer = format!("Bearer {token}");
        for allowed in [
            "/build.bazel.remote.execution.v2.ActionCache/GetActionResult",
            "/build.bazel.remote.execution.v2.Execution/Execute",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
            "/google.bytestream.ByteStream/Write",
            "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream",
        ] {
            assert_eq!(
                grpc_status_of(state.clone(), allowed, Some(&bearer)).await,
                None,
                "same-repo PR should reach {allowed}"
            );
        }
        for blocked in [
            UPDATE_ACTION_RESULT_PATH,
            "/build.bazel.remote.asset.v1.Fetch/FetchBlob",
            WORKER_PATH,
        ] {
            assert_eq!(
                grpc_status_of(state.clone(), blocked, Some(&bearer)).await,
                denied,
                "same-repo PR must be denied on {blocked}"
            );
        }
    }

    #[tokio::test]
    async fn github_pull_request_target_and_policy_mismatches_return_permission_denied() {
        let (state, _, github_issuer) = multi_issuer_state().await;
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());
        let now = unix_now();

        let pr_target = github_jwt(&github_issuer, "pull_request_target", "refs/heads/main");
        assert_eq!(
            grpc_status_of(
                state.clone(),
                CAS_PATH,
                Some(&format!("Bearer {pr_target}"))
            )
            .await,
            denied
        );

        let renamed_repo = signed_with(
            GITHUB_TEST_KEY,
            "gh-key",
            serde_json::json!({
                "iss": github_issuer,
                "aud": GITHUB_AUDIENCE,
                "nbf": now - 10,
                "exp": now + 300,
                "repository_id": "9999999999",
                "repository_owner_id": "13787208",
                "event_name": "push",
                "ref": "refs/heads/main",
                "job_workflow_ref": "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@refs/heads/main",
                "run_id": "1",
            }),
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                CAS_PATH,
                Some(&format!("Bearer {renamed_repo}"))
            )
            .await,
            denied
        );

        let transferred_owner = signed_with(
            GITHUB_TEST_KEY,
            "gh-key",
            serde_json::json!({
                "iss": github_issuer,
                "aud": GITHUB_AUDIENCE,
                "nbf": now - 10,
                "exp": now + 300,
                "repository_id": "1398659858",
                "repository_owner_id": "7777777",
                "event_name": "push",
                "ref": "refs/heads/main",
                "job_workflow_ref": "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@refs/heads/main",
                "run_id": "2",
            }),
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                CAS_PATH,
                Some(&format!("Bearer {transferred_owner}"))
            )
            .await,
            denied
        );

        let wrong_workflow = signed_with(
            GITHUB_TEST_KEY,
            "gh-key",
            serde_json::json!({
                "iss": github_issuer,
                "aud": GITHUB_AUDIENCE,
                "nbf": now - 10,
                "exp": now + 300,
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "event_name": "push",
                "ref": "refs/heads/main",
                "job_workflow_ref": "xangcastle/rules_vite/.github/workflows/unlisted.yml@refs/heads/main",
                "run_id": "3",
            }),
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                CAS_PATH,
                Some(&format!("Bearer {wrong_workflow}"))
            )
            .await,
            denied
        );

        let feature_branch = github_jwt(&github_issuer, "push", "refs/heads/feature");
        assert_eq!(
            grpc_status_of(state, CAS_PATH, Some(&format!("Bearer {feature_branch}"))).await,
            denied
        );
    }

    #[tokio::test]
    async fn github_oidc_enforces_audience_nbf_exp_and_cross_issuer_key_isolation() {
        let (state, primary_issuer, github_issuer) = multi_issuer_state().await;
        let unauthenticated = Some((tonic::Code::Unauthenticated as i32).to_string());
        let now = unix_now();

        let base_claims = |aud: &str, nbf: Option<u64>, exp: u64, iss: &str| {
            let mut value = serde_json::json!({
                "iss": iss,
                "aud": aud,
                "exp": exp,
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "event_name": "push",
                "ref": "refs/heads/main",
                "job_workflow_ref": "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@refs/heads/main",
                "run_id": "99",
            });
            if let Some(nbf) = nbf {
                value["nbf"] = serde_json::json!(nbf);
            }
            value
        };

        let cases = [
            signed_with(
                GITHUB_TEST_KEY,
                "gh-key",
                base_claims(
                    "https://other.example.com",
                    Some(now - 10),
                    now + 300,
                    &github_issuer,
                ),
            ),
            signed_with(
                GITHUB_TEST_KEY,
                "gh-key",
                base_claims(GITHUB_AUDIENCE, None, now + 300, &github_issuer),
            ),
            signed_with(
                GITHUB_TEST_KEY,
                "gh-key",
                base_claims(GITHUB_AUDIENCE, Some(now + 120), now + 600, &github_issuer),
            ),
            signed_with(
                GITHUB_TEST_KEY,
                "gh-key",
                base_claims(GITHUB_AUDIENCE, Some(now - 300), now - 120, &github_issuer),
            ),
            signed_with(
                TEST_KEY,
                "kc-key",
                base_claims(GITHUB_AUDIENCE, Some(now - 10), now + 300, &github_issuer),
            ),
            signed_with(
                GITHUB_TEST_KEY,
                "gh-key",
                serde_json::json!({
                    "iss": primary_issuer,
                    "exp": now + 300,
                    "azp": "rbe-cli",
                    "preferred_username": "alice",
                }),
            ),
            signed_with(
                GITHUB_TEST_KEY,
                "gh-key",
                base_claims(
                    GITHUB_AUDIENCE,
                    Some(now - 10),
                    now + 300,
                    "https://rogue.example.com",
                ),
            ),
        ];

        for token in cases {
            assert_eq!(
                grpc_status_of(state.clone(), CAS_PATH, Some(&format!("Bearer {token}"))).await,
                unauthenticated
            );
        }
    }

    #[tokio::test]
    async fn github_jwt_is_forbidden_on_every_protected_http_route_while_primary_works() {
        let (state, primary_issuer, github_issuer) = multi_issuer_state().await;
        let app = Router::new()
            .route("/api/blobs/{hash}/{size}", get(|| async { "blob" }))
            .route("/api/cas/urls", axum::routing::post(|| async { "urls" }))
            .route(
                "/api/cas/blobs/{hash}/{size}",
                axum::routing::put(|| async { "put" }),
            )
            .route("/api/sandboxes", get(|| async { "sandboxes" }))
            .route("/api/workers", get(|| async { "workers" }))
            .route("/api/ws", get(|| async { "ws" }))
            .route("/api/report", axum::routing::post(|| async { "report" }))
            .route("/api/warm-leases", axum::routing::post(|| async { "warm" }))
            .route("/api/proxy/externals", get(|| async { "proxy" }))
            .route("/api/graphs/demo", get(|| async { "graph" }))
            .route("/api/stats", get(|| async { "stats" }))
            .route("/mcp", axum::routing::post(|| async { "mcp" }))
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                auth_middleware,
            ));

        let gh_token = github_jwt(&github_issuer, "push", "refs/heads/main");
        for (method, uri) in [
            (axum::http::Method::GET, "/api/blobs/abcd/12"),
            (axum::http::Method::POST, "/api/cas/urls"),
            (axum::http::Method::PUT, "/api/cas/blobs/abcd/12"),
            (axum::http::Method::GET, "/api/sandboxes"),
            (axum::http::Method::GET, "/api/workers"),
            (axum::http::Method::GET, "/api/ws"),
            (axum::http::Method::POST, "/api/report"),
            (axum::http::Method::POST, "/api/warm-leases"),
            (axum::http::Method::GET, "/api/proxy/externals"),
            (axum::http::Method::GET, "/api/graphs/demo"),
            (axum::http::Method::GET, "/api/stats"),
            (axum::http::Method::POST, "/mcp"),
        ] {
            let response = app
                .clone()
                .oneshot(
                    HttpRequest::builder()
                        .method(method)
                        .uri(uri)
                        .header(header::AUTHORIZATION, format!("Bearer {gh_token}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "GitHub JWT must get 403 on {uri}"
            );
        }

        let ws_query = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri(format!("/api/ws?token={gh_token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ws_query.status(), StatusCode::FORBIDDEN);

        let now = unix_now();
        let kc_token = signed_with(
            TEST_KEY,
            "kc-key",
            serde_json::json!({
                "iss": primary_issuer,
                "exp": now + 300,
                "azp": "rbe-cli",
                "preferred_username": "alice",
            }),
        );
        let kc_principal = state.authorize(&kc_token).await.unwrap();
        assert_eq!(kc_principal.issuer, IssuerKind::Primary);
        assert_eq!(kc_principal.membership, Membership::Unscoped);
        let kc_http = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/stats")
                    .header(header::AUTHORIZATION, format!("Bearer {kc_token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(kc_http.status(), StatusCode::OK);

        let static_ci = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/api/stats")
                    .header(header::AUTHORIZATION, "Bearer ci-machine-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(static_ci.status(), StatusCode::OK);
    }

    #[test]
    fn load_github_oidc_config_validates_file_and_rejects_issuer_collision() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("github-oidc.json");
        std::fs::write(
            &path,
            r#"{
                "audience": "https://rbe.example.com",
                "repos": [{
                    "tenant": "gh-rules-vite",
                    "repository_id": "1398659858",
                    "repository_owner_id": "13787208",
                    "allowed_workflow_ref_prefixes": [
                        "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
                    ]
                }]
            }"#,
        )
        .unwrap();

        let loaded = load_github_oidc_config(
            path.to_str().unwrap(),
            Some("https://kc.example.com/realms/acme"),
        )
        .unwrap();
        assert_eq!(
            loaded.issuer,
            rbe_core::github_oidc::DEFAULT_GITHUB_OIDC_ISSUER
        );
        assert_eq!(loaded.repos.len(), 1);

        assert!(load_github_oidc_config(
            path.to_str().unwrap(),
            Some(rbe_core::github_oidc::DEFAULT_GITHUB_OIDC_ISSUER),
        )
        .is_err());

        let bad_path = dir.path().join("bad.json");
        std::fs::write(&bad_path, r#"{"audience": ""}"#).unwrap();
        assert!(load_github_oidc_config(bad_path.to_str().unwrap(), None).is_err());
        assert!(
            load_github_oidc_config(dir.path().join("missing.json").to_str().unwrap(), None)
                .is_err()
        );
    }

    #[tokio::test]
    async fn read_only_role_permits_cache_reads_and_denies_writes_execution_bes_and_fetch() {
        let denied_paths = [
            "/build.bazel.remote.execution.v2.Execution/Execute",
            "/build.bazel.remote.execution.v2.Execution/WaitExecution",
            UPDATE_ACTION_RESULT_PATH,
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
            "/google.bytestream.ByteStream/Write",
            "/google.bytestream.ByteStream/QueryWriteStatus",
            "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream",
            "/google.devtools.build.v1.PublishBuildEvent/PublishLifecycleEvent",
            "/build.bazel.remote.asset.v1.Fetch/FetchBlob",
            "/build.bazel.remote.asset.v1.Fetch/FetchDirectory",
            WORKER_PATH,
            "/unknown.v1.Future/Call",
        ];

        for issuer in [
            IssuerKind::Primary,
            IssuerKind::GitHub {
                default_branch: false,
            },
        ] {
            let principal = Principal {
                role: Role::ReadOnly,
                name: "reader".to_string(),
                membership: Membership::Of(vec![Tenant::parse("gh-rules-vite").unwrap()]),
                sandboxes: false,
                readonly: true,
                issuer,
                worker_pool: WorkerPool::default_pool(),
                native_ci: None,
            };
            for allowed in CACHE_READ_PATHS {
                assert!(
                    may_call(&principal, allowed),
                    "Role::ReadOnly ({issuer:?}) should allow {allowed}"
                );
            }
            for blocked in denied_paths {
                assert!(
                    !may_call(&principal, blocked),
                    "Role::ReadOnly ({issuer:?}) must deny {blocked}"
                );
            }
        }

        let github_issuer = serve_issuer_with_key("gh-key", GITHUB_TEST_KEY_MODULUS).await;
        let github_oidc = GitHubOidcConfig {
            issuer: github_issuer.clone(),
            audience: GITHUB_AUDIENCE.to_string(),
            repos: vec![rbe_core::github_oidc::GitHubRepoPolicy {
                tenant: "gh-rules-vite".to_string(),
                repository_id: "1398659858".to_string(),
                repository_owner_id: "13787208".to_string(),
                default_branch: "main".to_string(),
                allow_release_tags: false,
                pr_role: rbe_core::github_oidc::GitHubPrRole::ReadOnly,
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
        };
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(github_oidc),
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));

        let pr_token = github_jwt(&github_issuer, "pull_request", "refs/pull/7/merge");
        let principal = state.authorize(&pr_token).await.unwrap();
        assert_eq!(principal.role, Role::ReadOnly);
        assert!(principal.readonly);

        let bearer = format!("Bearer {pr_token}");
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());
        for allowed in CACHE_READ_PATHS {
            assert_eq!(
                grpc_status_of(state.clone(), allowed, Some(&bearer)).await,
                None,
                "GitHub Role::ReadOnly should reach {allowed}"
            );
        }
        for blocked in denied_paths {
            assert_eq!(
                grpc_status_of(state.clone(), blocked, Some(&bearer)).await,
                denied,
                "GitHub Role::ReadOnly must be denied on {blocked}"
            );
        }
    }

    #[tokio::test]
    async fn github_oidc_hot_reload_kill_switch_revokes_cached_jwt_and_survives_invalid_updates() {
        let github_issuer = serve_issuer_with_key("gh-key", GITHUB_TEST_KEY_MODULUS).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("github-oidc.json");

        let write_config = |disabled: bool, max_cpu_minutes_per_day: Option<u64>| {
            let doc = serde_json::json!({
                "issuer": github_issuer,
                "audience": GITHUB_AUDIENCE,
                "repos": [{
                    "tenant": "gh-rules-vite",
                    "repository_id": "1398659858",
                    "repository_owner_id": "13787208",
                    "default_branch": "main",
                    "allowed_workflow_ref_prefixes": [
                        "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
                    ],
                    "disabled": disabled,
                    "public_bes": true,
                    "max_cpu_minutes_per_day": max_cpu_minutes_per_day,
                }]
            });
            std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
        };

        write_config(false, Some(120));
        let initial = load_github_oidc_config(path.to_str().unwrap(), None).unwrap();
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(initial),
            github_oidc_path: Some(path.clone()),
            public_bes_tenants: vec![Tenant::parse("gh-rules-vite").unwrap()],
            native_ci_keys: None,
        }));

        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        let token = github_jwt(&github_issuer, "push", "refs/heads/main");
        let bearer = format!("Bearer {token}");
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());

        assert!(!state.is_tenant_disabled(&tenant));
        assert_eq!(state.public_bes_tenants(), vec![tenant.clone()]);
        assert_eq!(state.github_cpu_limit_minutes(&tenant), Some(120));
        assert_eq!(
            grpc_status_of(state.clone(), CAS_PATH, Some(&bearer)).await,
            None
        );

        write_config(true, Some(30));
        state.reload_github_config_now();
        assert!(state.is_tenant_disabled(&tenant));
        assert!(state.public_bes_tenants().is_empty());
        assert_eq!(state.github_cpu_limit_minutes(&tenant), Some(30));
        assert_eq!(
            grpc_status_of(state.clone(), CAS_PATH, Some(&bearer)).await,
            denied,
            "kill switch must immediately revoke an already-cached JWT"
        );

        std::fs::write(&path, b"{not valid json").unwrap();
        state.reload_github_config_now();
        assert!(
            state.is_tenant_disabled(&tenant),
            "invalid reload must keep the previous valid policy active"
        );
        assert!(state.public_bes_tenants().is_empty());
        assert_eq!(
            grpc_status_of(state.clone(), CAS_PATH, Some(&bearer)).await,
            denied
        );

        write_config(false, Some(240));
        state.reload_github_config_now();
        assert!(!state.is_tenant_disabled(&tenant));
        assert_eq!(state.public_bes_tenants(), vec![tenant.clone()]);
        assert_eq!(state.github_cpu_limit_minutes(&tenant), Some(240));
        assert_eq!(
            grpc_status_of(state.clone(), CAS_PATH, Some(&bearer)).await,
            None,
            "clearing disabled must restore access without restart"
        );
    }

    #[tokio::test]
    async fn pool_scoped_worker_tokens_bind_worker_pool_and_reject_malformed_entries() {
        let state = AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec!["pub-secret".to_string(), "client-secret".to_string()],
            readonly_tokens: vec!["pub-secret".to_string()],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![
                "default-worker-secret".to_string(),
                "@public:pub-secret".to_string(),
                "@BAD POOL:bad-secret".to_string(),
                "@:empty-pool".to_string(),
                "@public:".to_string(),
            ],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        });

        let pub_worker = state.authorize("pub-secret").await.unwrap();
        assert_eq!(pub_worker.role, Role::Worker);
        assert_eq!(pub_worker.worker_pool, WorkerPool::public());
        assert_eq!(pub_worker.membership, Membership::Unscoped);

        let def_worker = state.authorize("default-worker-secret").await.unwrap();
        assert_eq!(def_worker.role, Role::Worker);
        assert_eq!(def_worker.worker_pool, WorkerPool::default_pool());

        let client = state.authorize("client-secret").await.unwrap();
        assert_eq!(client.role, Role::Client);
        assert_eq!(client.worker_pool, WorkerPool::default_pool());

        for bad in [
            "bad-secret",
            "@BAD POOL:bad-secret",
            "empty-pool",
            "@public:",
        ] {
            assert!(
                state.authorize(bad).await.is_err(),
                "malformed worker entry {bad:?} must never authorize"
            );
        }
    }

    #[tokio::test]
    async fn optional_public_worker_token_env_binds_public_pool_and_ignores_blank() {
        let absent = combine_worker_tokens("default-tok", "");
        assert_eq!(absent, vec!["default-tok"]);

        let blank = combine_worker_tokens("default-tok", "  ,  ");
        assert_eq!(blank, vec!["default-tok"]);

        let combined = combine_worker_tokens("default-tok", "pub-tok");
        assert_eq!(combined, vec!["default-tok", "@public:pub-tok"]);

        let state = AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: combined,
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        });

        let default_worker = state.authorize("default-tok").await.unwrap();
        assert_eq!(default_worker.role, Role::Worker);
        assert_eq!(default_worker.worker_pool, WorkerPool::default_pool());

        let public_worker = state.authorize("pub-tok").await.unwrap();
        assert_eq!(public_worker.role, Role::Worker);
        assert_eq!(public_worker.worker_pool, WorkerPool::public());
    }

    #[tokio::test]
    async fn public_bes_anonymous_http_allowlist_and_github_jwt_denial() {
        let github_issuer = serve_issuer_with_key("gh-key", GITHUB_TEST_KEY_MODULUS).await;
        let github_oidc = GitHubOidcConfig {
            issuer: github_issuer.clone(),
            audience: GITHUB_AUDIENCE.to_string(),
            repos: vec![rbe_core::github_oidc::GitHubRepoPolicy {
                tenant: "gh-rules-vite".to_string(),
                repository_id: "1398659858".to_string(),
                repository_owner_id: "13787208".to_string(),
                default_branch: "main".to_string(),
                allow_release_tags: false,
                pr_role: rbe_core::github_oidc::GitHubPrRole::Developer,
                allowed_workflow_ref_prefixes: vec![
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@".to_string(),
                ],
                disabled: false,
                max_cpu_minutes_per_day: None,
                max_cas_bytes: None,
                public_bes: true,
                allow_execute: true,
                allow_remote_downloader: false,
                allow_warm_runners: false,
                native_ci: None,
            }],
        };
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec!["ci-token".to_string()],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(github_oidc),
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));

        assert!(state.has_public_bes());
        assert_eq!(
            state.public_bes_tenants(),
            vec![Tenant::parse("gh-rules-vite").unwrap()]
        );
        assert_eq!(
            state.github_tenant_for_repository("xangcastle/rules_vite", Some("1398659858")),
            Tenant::parse("gh-rules-vite")
        );
        assert_eq!(
            state.github_tenant_for_repository("xangcastle/rules_vite", Some("other")),
            None
        );
        assert_eq!(
            state.github_tenant_for_repository("xangcastle/other", None),
            None
        );

        let echo = |principal: Option<axum::Extension<Principal>>| async move {
            match principal {
                Some(axum::Extension(p)) => format!("{:?}:{:?}", p.role, p.membership),
                None => "none".to_string(),
            }
        };
        let app = axum::Router::new()
            .fallback(echo)
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                auth_middleware,
            ));

        let send = |method: Method, uri: &str, auth_hdr: Option<&str>| {
            let app = app.clone();
            let uri = uri.to_string();
            let auth_hdr = auth_hdr.map(str::to_string);
            async move {
                let mut builder = axum::http::Request::builder().method(method).uri(uri);
                if let Some(h) = auth_hdr {
                    builder = builder.header(header::AUTHORIZATION, h);
                }
                app.oneshot(builder.body(axum::body::Body::empty()).unwrap())
                    .await
                    .unwrap()
            }
        };

        let allowed = [
            "/api/health",
            "/api/stats",
            "/api/builds?tenant=gh-rules-vite&commit=abc",
            "/api/builds/inv-1",
            "/api/builds/inv-1/events",
            "/api/builds/inv-1/timeline",
            "/api/builds/inv-1/log",
            "/api/builds/inv-1/inputs",
            "/api/builds/inv-1/profile",
            "/api/builds/inv-1/misses",
            "/api/builds/inv-1/targets",
            "/api/builds/inv-1/graph",
            "/api/builds/inv-1/graph/delta?since_seq=7",
            "/api/builds/inv-1/blobs/abcd/12",
            "/api/targets",
            "/api/targets/%2F%2Fpkg%3At",
            "/api/tests",
            "/api/tests/%2F%2Fpkg%3Atest",
            "/api/graphs",
            "/api/graphs?tenant=gh-rules-vite",
            "/api/graphs/rules-vite/status",
            "/api/graphs/rules-vite/roots",
            "/api/graphs/rules-vite/children?label=%2F%2Fpkg%3At",
            "/api/graphs/rules-vite/parents?label=%2F%2Fpkg%3At",
            "/api/graphs/rules-vite/hotspots",
        ];
        for path in allowed {
            let resp = send(Method::GET, path, None).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "anonymous GET {path} must be allowed"
            );
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let body = String::from_utf8_lossy(&body);
            assert!(
                body.contains("ReadOnly") && body.contains("gh-rules-vite"),
                "anonymous {path} got {body}"
            );
            let head_resp = send(Method::HEAD, path, None).await;
            assert_eq!(
                head_resp.status(),
                StatusCode::OK,
                "anonymous HEAD {path} must be allowed"
            );
            for method in [Method::POST, Method::PUT, Method::DELETE] {
                let write_resp = send(method.clone(), path, None).await;
                assert_eq!(
                    write_resp.status(),
                    StatusCode::UNAUTHORIZED,
                    "anonymous {method} {path} must be 401"
                );
            }
        }

        let denied = [
            "/api/ws",
            "/api/workers",
            "/api/blobs/abcd/12",
            "/api/cas/urls",
            "/api/cas/blobs/abcd/12",
            "/api/sandboxes",
            "/api/sandboxes/sb-1",
            "/api/proxy/externals",
            "/api/report",
            "/api/warm-profiles",
            "/api/warm-leases",
            "/api/warm-images",
            "/api/graph",
            "/api/graphs/ws",
            "/api/graphs/ws/status/extra",
            "/api/graphs/../workers",
            "/mcp",
            "/mcp/sse",
            "/api/builds/inv-1/blobs/abcd/12/extra",
            "/api/builds/inv-1/delta",
            "/api/builds/inv-1/graph/delta/extra",
            "/api/builds/../workers",
        ];
        for path in denied {
            let resp = send(Method::GET, path, None).await;
            assert_eq!(
                resp.status(),
                StatusCode::UNAUTHORIZED,
                "anonymous GET {path} must be 401"
            );
        }

        for method in [Method::PUT, Method::DELETE] {
            let resp = send(method.clone(), "/api/graphs/rules-vite", None).await;
            assert_eq!(
                resp.status(),
                StatusCode::UNAUTHORIZED,
                "anonymous {method} /api/graphs/rules-vite must be 401"
            );
        }
        assert_eq!(
            send(Method::POST, "/api/webhooks/github", None)
                .await
                .status(),
            StatusCode::OK,
            "only the exact signed webhook bypasses Bearer"
        );
        for path in ["/api/webhooks/github/", "/api/webhooks/other"] {
            assert_eq!(
                send(Method::POST, path, None).await.status(),
                StatusCode::UNAUTHORIZED
            );
        }

        assert_eq!(
            send(Method::GET, "/api/builds", Some("Bearer bogus"))
                .await
                .status(),
            StatusCode::UNAUTHORIZED,
            "invalid bearer token must never fall back to anonymous"
        );
        assert_eq!(
            send(Method::GET, "/api/graphs", Some("Bearer bogus"))
                .await
                .status(),
            StatusCode::UNAUTHORIZED,
            "invalid bearer token on /api/graphs must never fall back to anonymous"
        );
        assert_eq!(
            send(Method::GET, "/api/builds", Some("Basic abc"))
                .await
                .status(),
            StatusCode::UNAUTHORIZED,
            "non-bearer Authorization header must never fall back to anonymous"
        );

        let gh_jwt = github_jwt(&github_issuer, "push", "refs/heads/main");
        let gh_hdr = format!("Bearer {gh_jwt}");
        for path in [
            "/api/builds",
            "/api/graphs",
            "/api/graphs/rules-vite/roots",
            "/api/blobs/abcd/12",
            "/api/cas/urls",
            "/api/sandboxes",
            "/api/ws",
            "/mcp",
        ] {
            let resp = send(Method::GET, path, Some(&gh_hdr)).await;
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "GitHub JWT on {path} must be 403"
            );
        }
    }

    #[tokio::test]
    async fn github_oidc_graph_publish_allows_only_default_branch_public_bes_put() {
        let github_issuer = serve_issuer_with_key("gh-key", GITHUB_TEST_KEY_MODULUS).await;
        let github_oidc = GitHubOidcConfig {
            issuer: github_issuer.clone(),
            audience: GITHUB_AUDIENCE.to_string(),
            repos: vec![
                rbe_core::github_oidc::GitHubRepoPolicy {
                    tenant: "gh-rules-vite".to_string(),
                    repository_id: "1398659858".to_string(),
                    repository_owner_id: "13787208".to_string(),
                    default_branch: "main".to_string(),
                    allow_release_tags: false,
                    pr_role: rbe_core::github_oidc::GitHubPrRole::Developer,
                    allowed_workflow_ref_prefixes: vec![
                        "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@".to_string(),
                    ],
                    disabled: false,
                    max_cpu_minutes_per_day: None,
                    max_cas_bytes: None,
                    public_bes: true,
                    allow_execute: true,
                    allow_remote_downloader: false,
                    allow_warm_runners: false,
                    native_ci: None,
                },
                rbe_core::github_oidc::GitHubRepoPolicy {
                    tenant: "gh-private-repo".to_string(),
                    repository_id: "999999999".to_string(),
                    repository_owner_id: "13787208".to_string(),
                    default_branch: "main".to_string(),
                    allow_release_tags: false,
                    pr_role: rbe_core::github_oidc::GitHubPrRole::Developer,
                    allowed_workflow_ref_prefixes: vec![
                        "xangcastle/private_repo/.github/workflows/ci.yml@".to_string(),
                    ],
                    disabled: false,
                    max_cpu_minutes_per_day: None,
                    max_cas_bytes: None,
                    public_bes: false,
                    allow_execute: true,
                    allow_remote_downloader: false,
                    allow_warm_runners: false,
                    native_ci: None,
                },
                rbe_core::github_oidc::GitHubRepoPolicy {
                    tenant: "gh-disabled-pub".to_string(),
                    repository_id: "777777777".to_string(),
                    repository_owner_id: "13787208".to_string(),
                    default_branch: "main".to_string(),
                    allow_release_tags: false,
                    pr_role: rbe_core::github_oidc::GitHubPrRole::Developer,
                    allowed_workflow_ref_prefixes: vec![
                        "xangcastle/disabled_pub/.github/workflows/ci.yml@".to_string(),
                    ],
                    disabled: true,
                    max_cpu_minutes_per_day: None,
                    max_cas_bytes: None,
                    public_bes: true,
                    allow_execute: true,
                    allow_remote_downloader: false,
                    allow_warm_runners: false,
                    native_ci: None,
                },
            ],
        };
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec!["ci-token".to_string()],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(github_oidc),
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));

        let echo = |principal: Option<axum::Extension<Principal>>| async move {
            match principal {
                Some(axum::Extension(p)) => {
                    format!("{:?}:{}:{:?}", p.role, p.readonly, p.membership)
                }
                None => "none".to_string(),
            }
        };
        let app = axum::Router::new()
            .fallback(echo)
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                auth_middleware,
            ));

        let send = |method: Method, uri: &str, token: &str| {
            let app = app.clone();
            let uri = uri.to_string();
            let hdr = format!("Bearer {token}");
            async move {
                app.oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header(header::AUTHORIZATION, hdr)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        let pub_main = github_jwt(&github_issuer, "push", "refs/heads/main");
        let pub_dispatch = github_jwt(&github_issuer, "workflow_dispatch", "refs/heads/main");
        let pub_pr = github_jwt(&github_issuer, "pull_request", "refs/pull/9/merge");
        let now = unix_now();
        let priv_main = signed_with(
            GITHUB_TEST_KEY,
            "gh-key",
            serde_json::json!({
                "iss": github_issuer,
                "aud": GITHUB_AUDIENCE,
                "nbf": now - 10,
                "exp": now + 300,
                "repository_id": "999999999",
                "repository_owner_id": "13787208",
                "event_name": "push",
                "ref": "refs/heads/main",
                "job_workflow_ref": "xangcastle/private_repo/.github/workflows/ci.yml@refs/heads/main",
                "run_id": "5555",
            }),
        );
        let disabled_main = signed_with(
            GITHUB_TEST_KEY,
            "gh-key",
            serde_json::json!({
                "iss": github_issuer,
                "aud": GITHUB_AUDIENCE,
                "nbf": now - 10,
                "exp": now + 300,
                "repository_id": "777777777",
                "repository_owner_id": "13787208",
                "event_name": "push",
                "ref": "refs/heads/main",
                "job_workflow_ref": "xangcastle/disabled_pub/.github/workflows/ci.yml@refs/heads/main",
                "run_id": "6666",
            }),
        );

        for token in [&pub_main, &pub_dispatch] {
            let ok = send(Method::PUT, "/api/graphs/rules-vite", token).await;
            assert_eq!(
                ok.status(),
                StatusCode::OK,
                "default-branch public_bes GitHub JWT must be allowed on PUT /api/graphs/{{ws}}"
            );
            let body = axum::body::to_bytes(ok.into_body(), usize::MAX)
                .await
                .unwrap();
            let text = String::from_utf8_lossy(&body);
            assert!(
                text.contains("Client:false") && text.contains("gh-rules-vite"),
                "unexpected principal for GitHub graph publish: {text}"
            );
        }

        for (method, path) in [
            (Method::DELETE, "/api/graphs/rules-vite"),
            (Method::POST, "/api/graphs/rules-vite"),
            (Method::GET, "/api/graphs/rules-vite"),
            (Method::GET, "/api/graphs"),
            (Method::GET, "/api/graphs/rules-vite/roots"),
            (Method::PUT, "/api/graphs"),
            (Method::PUT, "/api/graphs/rules-vite/status"),
            (Method::PUT, "/api/graphs/rules-vite/extra"),
            (Method::PUT, "/api/graphs/../workers"),
            (Method::PUT, "/api/cas/blobs/abcd/12"),
            (Method::POST, "/api/cas/urls"),
            (Method::GET, "/api/builds"),
            (Method::GET, "/api/workers"),
            (Method::POST, "/mcp"),
        ] {
            let resp = send(method.clone(), path, &pub_main).await;
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "GitHub JWT {method} {path} must remain 403"
            );
        }

        for (label, token) in [
            ("pull_request on public_bes repo", &pub_pr),
            ("default-branch push on public_bes=false repo", &priv_main),
            ("disabled public_bes repo", &disabled_main),
        ] {
            let resp = send(Method::PUT, "/api/graphs/rules-vite", token).await;
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "{label} must be 403 on PUT /api/graphs/{{ws}}"
            );
        }
    }

    #[tokio::test]
    async fn github_oidc_graph_publish_rejects_pr_client_role_and_release_tags() {
        let github_issuer = serve_issuer_with_key("gh-key", GITHUB_TEST_KEY_MODULUS).await;
        let github_oidc = GitHubOidcConfig {
            issuer: github_issuer.clone(),
            audience: GITHUB_AUDIENCE.to_string(),
            repos: vec![rbe_core::github_oidc::GitHubRepoPolicy {
                tenant: "gh-rules-vite".to_string(),
                repository_id: "1398659858".to_string(),
                repository_owner_id: "13787208".to_string(),
                default_branch: "main".to_string(),
                allow_release_tags: true,
                pr_role: rbe_core::github_oidc::GitHubPrRole::Client,
                allowed_workflow_ref_prefixes: vec![
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@".to_string(),
                ],
                disabled: false,
                max_cpu_minutes_per_day: None,
                max_cas_bytes: None,
                public_bes: true,
                allow_execute: true,
                allow_remote_downloader: false,
                allow_warm_runners: false,
                native_ci: None,
            }],
        };
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(github_oidc),
            github_oidc_path: None,
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));

        let app = axum::Router::new()
            .fallback(|| async { StatusCode::OK })
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                auth_middleware,
            ));

        let send = |token: &str| {
            let app = app.clone();
            let hdr = format!("Bearer {token}");
            async move {
                app.oneshot(
                    axum::http::Request::builder()
                        .method(Method::PUT)
                        .uri("/api/graphs/rules-vite")
                        .header(header::AUTHORIZATION, hdr)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        let main_token = github_jwt(&github_issuer, "push", "refs/heads/main");
        let pr_client_token = github_jwt(&github_issuer, "pull_request", "refs/pull/42/merge");
        let tag_token = github_jwt(&github_issuer, "push", "refs/tags/v1.0.0");

        let pr_principal = state.authorize(&pr_client_token).await.unwrap();
        assert_eq!(pr_principal.role, Role::Client);
        assert!(!pr_principal.readonly);

        let tag_principal = state.authorize(&tag_token).await.unwrap();
        assert_eq!(tag_principal.role, Role::Client);
        assert!(!tag_principal.readonly);

        assert_eq!(
            send(&main_token).await.status(),
            StatusCode::OK,
            "default-branch push must still publish"
        );
        assert_eq!(
            send(&pr_client_token).await.status(),
            StatusCode::FORBIDDEN,
            "pull_request with pr_role=client must remain 403 on PUT /api/graphs/{{ws}}"
        );
        assert_eq!(
            send(&tag_token).await.status(),
            StatusCode::FORBIDDEN,
            "release tag push with allow_release_tags=true must remain 403 on PUT /api/graphs/{{ws}}"
        );
    }

    #[test]
    fn has_public_bes_is_false_when_http_auth_is_disabled() {
        let state = AuthState::new(AuthConfig {
            enabled: false,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(GitHubOidcConfig {
                issuer: "https://token.actions.githubusercontent.com".to_string(),
                audience: GITHUB_AUDIENCE.to_string(),
                repos: vec![rbe_core::github_oidc::GitHubRepoPolicy {
                    tenant: "gh-rules-vite".to_string(),
                    repository_id: "1398659858".to_string(),
                    repository_owner_id: "13787208".to_string(),
                    default_branch: "main".to_string(),
                    allow_release_tags: false,
                    pr_role: rbe_core::github_oidc::GitHubPrRole::Developer,
                    allowed_workflow_ref_prefixes: vec![
                        "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@".to_string(),
                    ],
                    disabled: false,
                    max_cpu_minutes_per_day: None,
                    max_cas_bytes: None,
                    public_bes: true,
                    allow_execute: true,
                    allow_remote_downloader: false,
                    allow_warm_runners: false,
                    native_ci: None,
                }],
            }),
            github_oidc_path: None,
            public_bes_tenants: vec![Tenant::parse("gh-extra").unwrap()],
            native_ci_keys: None,
        });

        assert!(
            !state.has_public_bes(),
            "PUBLIC_BES UI flag must stay false when HTTP auth is disabled"
        );
    }

    #[tokio::test]
    async fn github_oidc_allow_execute_false_denies_execution_and_hot_reloads() {
        let github_issuer = serve_issuer_with_key("gh-key", GITHUB_TEST_KEY_MODULUS).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("github-oidc.json");

        let write_config = |allow_execute: Option<bool>| {
            let mut repo = serde_json::json!({
                "tenant": "gh-rules-vite",
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "default_branch": "main",
                "pr_role": "developer",
                "allowed_workflow_ref_prefixes": [
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
                ],
            });
            if let Some(value) = allow_execute {
                repo["allow_execute"] = serde_json::json!(value);
            }
            let doc = serde_json::json!({
                "issuer": github_issuer,
                "audience": GITHUB_AUDIENCE,
                "repos": [repo]
            });
            std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
        };

        write_config(None);
        let initial = load_github_oidc_config(path.to_str().unwrap(), None).unwrap();
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(initial),
            github_oidc_path: Some(path.clone()),
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));

        let push_bearer = format!(
            "Bearer {}",
            github_jwt(&github_issuer, "push", "refs/heads/main")
        );
        let pr_bearer = format!(
            "Bearer {}",
            github_jwt(&github_issuer, "pull_request", "refs/pull/9/merge")
        );
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());

        for exec_path in GITHUB_EXEC_PATHS {
            assert_eq!(
                grpc_status_of(state.clone(), exec_path, Some(&push_bearer)).await,
                None,
                "allow_execute=true should admit {exec_path}"
            );
        }

        write_config(Some(false));
        state.reload_github_config_now();

        for exec_path in GITHUB_EXEC_PATHS {
            assert_eq!(
                grpc_status_of(state.clone(), exec_path, Some(&push_bearer)).await,
                denied,
                "allow_execute=false must deny {exec_path} for cached push JWT"
            );
            assert_eq!(
                grpc_status_of(state.clone(), exec_path, Some(&pr_bearer)).await,
                denied,
                "allow_execute=false must deny {exec_path} for PR JWT"
            );
        }

        let cache_and_bes_paths = [
            "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
            "/build.bazel.remote.execution.v2.ActionCache/GetActionResult",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
            "/google.bytestream.ByteStream/Read",
            "/google.bytestream.ByteStream/Write",
            "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream",
        ];
        for allowed_path in cache_and_bes_paths {
            assert_eq!(
                grpc_status_of(state.clone(), allowed_path, Some(&push_bearer)).await,
                None,
                "push JWT must retain cache/BES access on {allowed_path}"
            );
            assert_eq!(
                grpc_status_of(state.clone(), allowed_path, Some(&pr_bearer)).await,
                None,
                "PR JWT must retain cache/BES access on {allowed_path}"
            );
        }
        assert_eq!(
            grpc_status_of(state.clone(), UPDATE_ACTION_RESULT_PATH, Some(&push_bearer)).await,
            None,
            "push JWT must retain ActionCache write"
        );
        assert_eq!(
            grpc_status_of(state.clone(), UPDATE_ACTION_RESULT_PATH, Some(&pr_bearer)).await,
            denied,
            "PR JWT must still be denied ActionCache write"
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/build.bazel.remote.asset.v1.Fetch/FetchBlob",
                Some(&push_bearer),
            )
            .await,
            denied,
            "RemoteAsset must remain denied"
        );
    }

    #[tokio::test]
    async fn github_oidc_allow_remote_downloader_gates_fetch_blob_and_hot_reloads() {
        let github_issuer = serve_issuer_with_key("gh-key", GITHUB_TEST_KEY_MODULUS).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("github-oidc.json");

        let write_config = |allow_remote_downloader: Option<bool>| {
            let mut repo = serde_json::json!({
                "tenant": "gh-rules-vite",
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "default_branch": "main",
                "pr_role": "developer",
                "allowed_workflow_ref_prefixes": [
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
                ],
                "allow_execute": false
            });
            if let Some(value) = allow_remote_downloader {
                repo["allow_remote_downloader"] = serde_json::json!(value);
            }
            let doc = serde_json::json!({
                "issuer": github_issuer,
                "audience": GITHUB_AUDIENCE,
                "repos": [repo]
            });
            std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
        };

        write_config(None);
        let initial = load_github_oidc_config(path.to_str().unwrap(), None).unwrap();
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec![],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![],
            warm_producer_tokens: vec![],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(initial),
            github_oidc_path: Some(path.clone()),
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));

        let push_bearer = format!(
            "Bearer {}",
            github_jwt(&github_issuer, "push", "refs/heads/main")
        );
        let pr_bearer = format!(
            "Bearer {}",
            github_jwt(&github_issuer, "pull_request", "refs/pull/9/merge")
        );
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());
        let fetch_blob = "/build.bazel.remote.asset.v1.Fetch/FetchBlob";
        let fetch_dir = "/build.bazel.remote.asset.v1.Fetch/FetchDirectory";
        let push_blob = "/build.bazel.remote.asset.v1.Push/PushBlob";

        assert_eq!(
            grpc_status_of(state.clone(), fetch_blob, Some(&push_bearer)).await,
            denied,
            "FetchBlob must default to denied when allow_remote_downloader is omitted"
        );
        assert_eq!(
            grpc_status_of(state.clone(), fetch_blob, Some(&pr_bearer)).await,
            denied,
            "PR JWT must be denied FetchBlob by default"
        );

        write_config(Some(true));
        state.reload_github_config_now();

        assert_eq!(
            grpc_status_of(state.clone(), fetch_blob, Some(&push_bearer)).await,
            None,
            "allow_remote_downloader=true should admit FetchBlob for push JWT"
        );
        assert_eq!(
            grpc_status_of(state.clone(), fetch_blob, Some(&pr_bearer)).await,
            None,
            "allow_remote_downloader=true should admit FetchBlob for PR developer JWT"
        );
        assert_eq!(
            grpc_status_of(state.clone(), fetch_dir, Some(&push_bearer)).await,
            denied,
            "FetchDirectory must stay denied even when allow_remote_downloader=true"
        );
        assert_eq!(
            grpc_status_of(state.clone(), push_blob, Some(&push_bearer)).await,
            denied,
            "PushBlob must stay denied even when allow_remote_downloader=true"
        );

        write_config(Some(false));
        state.reload_github_config_now();

        assert_eq!(
            grpc_status_of(state.clone(), fetch_blob, Some(&push_bearer)).await,
            denied,
            "hot-reloading allow_remote_downloader=false must immediately deny FetchBlob"
        );
        assert_eq!(
            grpc_status_of(state.clone(), fetch_blob, Some(&pr_bearer)).await,
            denied,
            "hot-reloading allow_remote_downloader=false must deny PR JWT too"
        );
    }

    #[tokio::test]
    async fn warm_reader_token_is_strictly_scoped_on_http_grpc_and_kill_switch() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("github-oidc.json");
        let write_config =
            |disabled: bool, allow_warm_runners: bool, allow_execute: bool, allow_rd: bool| {
                let body = serde_json::json!({
                    "audience": "https://rbe.example.test",
                    "repos": [{
                        "tenant": "gh-a",
                        "repository_id": "1001",
                        "repository_owner_id": "2002",
                        "default_branch": "main",
                        "allowed_workflow_ref_prefixes": ["org/repo/.github/workflows/ci.yml@"],
                        "disabled": disabled,
                        "allow_warm_runners": allow_warm_runners,
                        "allow_execute": allow_execute,
                        "allow_remote_downloader": allow_rd,
                    }]
                });
                std::fs::write(&cfg_path, body.to_string()).unwrap();
            };
        write_config(false, true, false, false);

        let initial_gh = load_github_oidc_config(&cfg_path.to_string_lossy(), None).unwrap();
        let state = Arc::new(AuthState::new(AuthConfig {
            enabled: true,
            grpc_enabled: true,
            issuer: None,
            allowed_clients: vec![],
            required_role: None,
            required_group: None,
            static_tokens: vec!["gh-a:wr-secret".to_string(), "gh-a:wp-secret".to_string()],
            readonly_tokens: vec![],
            warm_reader_tokens: vec![
                "gh-a:wr-secret".to_string(),
                "unscoped-bad-token".to_string(),
                ":bad-empty-tenant-token".to_string(),
                "INVALID/TENANT:bad-chars-token".to_string(),
            ],
            warm_producer_tokens: vec![
                "gh-a:wp-secret".to_string(),
                "gh-a:wr-secret".to_string(),
                "gh-unknown:wp-unknown".to_string(),
                "unscoped-producer".to_string(),
            ],
            worker_tokens: vec![],
            tenancy: TenancyConfig::default(),
            sandbox_role: None,
            claims: ClaimMapping::default(),
            github_oidc: Some(initial_gh),
            github_oidc_path: Some(cfg_path.clone()),
            public_bes_tenants: vec![],
            native_ci_keys: None,
        }));

        assert!(state.is_warm_runners_allowed(&Tenant::parse("gh-a").unwrap()));
        assert!(!state.is_warm_runners_allowed(&Tenant::parse("gh-other").unwrap()));

        let app = axum::Router::new()
            .route("/api/warm-images", axum::routing::get(|| async { "ok" }))
            .route("/api/cas/urls", axum::routing::post(|| async { "ok" }))
            .route("/api/warm-leases", axum::routing::post(|| async { "ok" }))
            .route(
                "/api/cas/blobs/abc/10",
                axum::routing::put(|| async { "ok" }),
            )
            .route(
                "/api/cas/blobs/a/b/c",
                axum::routing::put(|| async { "ok" }),
            )
            .route("/api/blobs/abc/10", axum::routing::get(|| async { "ok" }))
            .route("/api/ws", axum::routing::get(|| async { "ok" }))
            .route("/api/graphs/default", axum::routing::put(|| async { "ok" }))
            .route("/api/builds", axum::routing::get(|| async { "ok" }))
            .route("/api/sandboxes", axum::routing::get(|| async { "ok" }))
            .route("/mcp", axum::routing::post(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                auth_middleware,
            ));

        let send = |method: &str, uri: &str, token: &str| {
            let app = app.clone();
            let method = method.to_string();
            let uri = uri.to_string();
            let token = token.to_string();
            async move {
                let req = axum::http::Request::builder()
                    .method(method.as_str())
                    .uri(&uri)
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(axum::body::Body::empty())
                    .unwrap();
                app.oneshot(req).await.unwrap().status()
            }
        };

        assert_eq!(
            send("GET", "/api/warm-images", "wr-secret").await,
            StatusCode::OK
        );
        assert_eq!(
            send("POST", "/api/cas/urls", "wr-secret").await,
            StatusCode::OK
        );

        for (method, uri) in [
            ("POST", "/api/warm-leases"),
            ("PUT", "/api/cas/blobs/abc/10"),
            ("PUT", "/api/graphs/default"),
            ("GET", "/api/builds"),
            ("GET", "/api/sandboxes"),
            ("POST", "/mcp"),
        ] {
            assert_eq!(
                send(method, uri, "wr-secret").await,
                StatusCode::FORBIDDEN,
                "warm-reader must be forbidden on {method} {uri}"
            );
        }

        assert_eq!(
            send("GET", "/api/warm-images", "unscoped-bad-token").await,
            StatusCode::UNAUTHORIZED,
            "unscoped warm-reader entry must be rejected fail-closed"
        );
        assert_eq!(
            send("GET", "/api/warm-images", "bad-empty-tenant-token").await,
            StatusCode::UNAUTHORIZED,
            "empty tenant warm-reader entry must be rejected fail-closed"
        );
        assert_eq!(
            send("GET", "/api/warm-images", "bad-chars-token").await,
            StatusCode::UNAUTHORIZED,
            "invalid tenant warm-reader entry must be rejected fail-closed"
        );
        assert_eq!(
            send("GET", "/api/warm-images", "gh-a:wr-secret").await,
            StatusCode::UNAUTHORIZED,
            "literal tenant:token in static_tokens must be stripped even with tenancy off"
        );
        assert_eq!(
            send("POST", "/api/warm-leases", "gh-a:wp-secret").await,
            StatusCode::UNAUTHORIZED,
            "literal tenant:token for warm-producer in static_tokens must be stripped with tenancy off"
        );
        assert_eq!(
            send("POST", "/api/warm-leases", "unscoped-producer").await,
            StatusCode::UNAUTHORIZED,
            "unscoped warm-producer entry must be rejected fail-closed"
        );

        let producer_principal = state.authorize("wp-secret").await.unwrap();
        assert_eq!(producer_principal.role, Role::Client);
        assert!(!producer_principal.readonly);
        assert_eq!(
            producer_principal.membership,
            Membership::Of(vec![Tenant::parse("gh-a").unwrap()])
        );
        assert!(
            !producer_principal.membership.sees_platform(),
            "warm-producer must never gain platform/shared reach when tenancy groups are off"
        );
        assert_eq!(
            send("POST", "/api/warm-leases", "wp-secret").await,
            StatusCode::OK
        );
        assert_eq!(
            send("POST", "/api/cas/urls", "wp-secret").await,
            StatusCode::OK
        );
        assert_eq!(
            send("PUT", "/api/cas/blobs/abc/10", "wp-secret").await,
            StatusCode::OK
        );
        for (method, uri) in [
            ("POST", "/mcp"),
            ("PUT", "/api/graphs/default"),
            ("GET", "/api/blobs/abc/10"),
            ("GET", "/api/builds"),
            ("GET", "/api/ws"),
            ("GET", "/api/sandboxes"),
            ("GET", "/api/warm-images"),
            ("PUT", "/api/cas/blobs/a/b/c"),
        ] {
            assert_eq!(
                send(method, uri, "wp-secret").await,
                StatusCode::FORBIDDEN,
                "warm-producer must be forbidden on {method} {uri}"
            );
        }
        assert_eq!(
            send("POST", "/api/warm-leases", "wp-unknown").await,
            StatusCode::FORBIDDEN,
            "warm-producer for tenant absent from github_oidc config must fail closed"
        );

        let bearer = "Bearer wr-secret";
        let prod_bearer = "Bearer wp-secret";
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
                Some(bearer),
            )
            .await,
            None
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/google.bytestream.ByteStream/Read",
                Some(bearer),
            )
            .await,
            None
        );
        let denied = Some("7".to_string());
        for path in [
            "/google.bytestream.ByteStream/Write",
            "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult",
            "/build.bazel.remote.execution.v2.Execution/Execute",
            "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream",
        ] {
            assert_eq!(
                grpc_status_of(state.clone(), path, Some(bearer)).await,
                denied,
                "warm-reader must be denied gRPC {path}"
            );
        }

        for path in [
            "/google.bytestream.ByteStream/Write",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
            "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult",
            "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream",
        ] {
            assert_eq!(
                grpc_status_of(state.clone(), path, Some(prod_bearer)).await,
                None,
                "warm-producer must be allowed gRPC {path}"
            );
        }
        for path in [
            "/build.bazel.remote.execution.v2.Execution/Execute",
            "/build.bazel.remote.execution.v2.Execution/WaitExecution",
            "/build.bazel.remote.asset.v1.Fetch/FetchBlob",
            "/build.bazel.remote.asset.v1.Fetch/FetchDirectory",
            "/ferris.rbe.worker.WorkerService/Work",
        ] {
            assert_eq!(
                grpc_status_of(state.clone(), path, Some(prod_bearer)).await,
                denied,
                "warm-producer must be denied gRPC {path} when allow_execute=false and allow_remote_downloader=false"
            );
        }
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/google.bytestream.ByteStream/Write",
                Some("Bearer wp-unknown"),
            )
            .await,
            denied,
            "warm-producer for unconfigured tenant must be denied on gRPC"
        );

        write_config(false, true, true, true);
        state.reload_github_config_now();
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/build.bazel.remote.execution.v2.Execution/Execute",
                Some(prod_bearer),
            )
            .await,
            None,
            "warm-producer with allow_execute=true may call Execute"
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/build.bazel.remote.asset.v1.Fetch/FetchBlob",
                Some(prod_bearer),
            )
            .await,
            None,
            "warm-producer with allow_remote_downloader=true may call FetchBlob"
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/build.bazel.remote.asset.v1.Fetch/FetchDirectory",
                Some(prod_bearer),
            )
            .await,
            denied,
            "FetchDirectory must remain denied for warm-producer"
        );

        write_config(false, false, false, false);
        state.reload_github_config_now();
        assert_eq!(
            send("GET", "/api/warm-images", "wr-secret").await,
            StatusCode::FORBIDDEN,
            "allow_warm_runners=false must reject warm-reader on HTTP"
        );
        assert_eq!(
            send("POST", "/api/warm-leases", "wp-secret").await,
            StatusCode::FORBIDDEN,
            "allow_warm_runners=false must reject warm-producer on HTTP"
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/google.bytestream.ByteStream/Read",
                Some(bearer),
            )
            .await,
            denied,
            "allow_warm_runners=false must reject warm-reader on gRPC"
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/google.bytestream.ByteStream/Write",
                Some(prod_bearer),
            )
            .await,
            denied,
            "allow_warm_runners=false must reject warm-producer on gRPC"
        );

        write_config(true, true, true, true);
        state.reload_github_config_now();
        assert!(!state.is_warm_runners_allowed(&Tenant::parse("gh-a").unwrap()));
        assert_eq!(
            send("GET", "/api/warm-images", "wr-secret").await,
            StatusCode::FORBIDDEN,
            "kill switch must immediately reject warm-reader on HTTP"
        );
        assert_eq!(
            grpc_status_of(
                state.clone(),
                "/google.bytestream.ByteStream/Read",
                Some(bearer),
            )
            .await,
            denied,
            "kill switch must immediately reject warm-reader on gRPC"
        );
        assert_eq!(
            send("POST", "/api/warm-leases", "wp-secret").await,
            StatusCode::FORBIDDEN,
            "kill switch must immediately reject warm-producer on HTTP"
        );
        assert_eq!(
            grpc_status_of(
                state,
                "/google.bytestream.ByteStream/Write",
                Some(prod_bearer),
            )
            .await,
            denied,
            "kill switch must immediately reject warm-producer on gRPC"
        );
    }

    #[tokio::test]
    async fn native_ci_token_ha_isolation_kill_switch_and_cross_replica_revocation() {
        use rbe_core::github_oidc::{ForkPolicy, GitHubPrRole, GitHubRepoPolicy, NativeCiPolicy};
        use rbe_core::native_ci_token::{NativeCiTokenClaims, NativeCiTokenRole};
        use std::collections::BTreeMap;

        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("github_oidc.json");
        let write_policy = |disabled: bool, native_enabled: bool, allow_execute: bool| {
            let json = serde_json::json!({
                "audience": "https://rbe.example.com",
                "repos": [{
                    "tenant": "gh-rules-vite",
                    "repository_id": "1398659858",
                    "repository_owner_id": "13787208",
                    "public_bes": true,
                    "disabled": disabled,
                    "allow_execute": allow_execute,
                    "allow_remote_downloader": false,
                    "allowed_workflow_ref_prefixes": ["acme/rules_vite/.github/workflows/ci.yml@"],
                    "native_ci": {
                        "enabled": native_enabled,
                        "pool": "oss-github-ci",
                        "allowed_images": {
                            "default": "ghcr.io/ferrisbuild/ferris-ci-runner@sha256:abc"
                        },
                        "default_image": "default",
                        "fork_policy": "trusted_only"
                    }
                }]
            });
            std::fs::write(&config_path, serde_json::to_vec(&json).unwrap()).unwrap();
        };
        write_policy(false, true, false);

        let key_old = [0xAAu8; 32];
        let key_new = [0xBBu8; 32];
        let shared_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());

        let make_replica = |keys: NativeCiTokenKeys| {
            let gh_cfg = GitHubOidcConfig {
                issuer: rbe_core::github_oidc::DEFAULT_GITHUB_OIDC_ISSUER.to_string(),
                audience: "https://rbe.example.com".to_string(),
                repos: vec![GitHubRepoPolicy {
                    tenant: "gh-rules-vite".to_string(),
                    repository_id: "1398659858".to_string(),
                    repository_owner_id: "13787208".to_string(),
                    default_branch: "main".to_string(),
                    allow_release_tags: false,
                    pr_role: GitHubPrRole::Developer,
                    allowed_workflow_ref_prefixes: vec![
                        "acme/rules_vite/.github/workflows/ci.yml@".to_string(),
                    ],
                    disabled: false,
                    max_cpu_minutes_per_day: None,
                    max_cas_bytes: None,
                    public_bes: true,
                    allow_execute: false,
                    allow_remote_downloader: false,
                    allow_warm_runners: false,
                    native_ci: Some(NativeCiPolicy {
                        enabled: true,
                        pool: "oss-github-ci".to_string(),
                        allowed_images: BTreeMap::from([(
                            "default".to_string(),
                            "ghcr.io/ferrisbuild/ferris-ci-runner@sha256:abc".to_string(),
                        )]),
                        default_image: "default".to_string(),
                        max_concurrent_runs: 4,
                        max_concurrent_jobs: 8,
                        max_jobs_per_run: 32,
                        max_job_timeout_secs: 1800,
                        scheduling_timeout_secs: 300,
                        fork_policy: ForkPolicy::TrustedOnly,
                        allow_warm_main: false,
                    }),
                }],
            };
            gh_cfg.validate().unwrap();
            Arc::new(
                AuthState::new(AuthConfig {
                    enabled: true,
                    grpc_enabled: true,
                    issuer: None,
                    allowed_clients: Vec::new(),
                    required_role: None,
                    required_group: None,
                    static_tokens: Vec::new(),
                    readonly_tokens: Vec::new(),
                    warm_reader_tokens: Vec::new(),
                    warm_producer_tokens: Vec::new(),
                    worker_tokens: Vec::new(),
                    tenancy: TenancyConfig::default(),
                    sandbox_role: None,
                    claims: ClaimMapping::default(),
                    github_oidc: Some(gh_cfg),
                    github_oidc_path: Some(config_path.clone()),
                    public_bes_tenants: Vec::new(),
                    native_ci_keys: Some(keys),
                })
                .with_ci_revocation_store_and_interval(
                    shared_store.clone(),
                    "rbe".to_string(),
                    Duration::from_millis(10),
                ),
            )
        };

        let replica_0 = make_replica(NativeCiTokenKeys::new(key_old, None));
        let replica_1 = make_replica(NativeCiTokenKeys::new(key_new, Some(key_old)));

        let exp = unix_now() + 600;
        let pr_claims = NativeCiTokenClaims {
            jti: "jti-pr-1".into(),
            tenant: "gh-rules-vite".into(),
            role: NativeCiTokenRole::Developer,
            default_branch: false,
            run_id: 1_000_000_000_000_100,
            attempt: 1,
            job_slug: "test-bazel-9".into(),
            job_name: "test (bazel 9)".into(),
            exp,
        };
        let pr_token = replica_0
            .native_ci_keys()
            .unwrap()
            .sign(&pr_claims)
            .unwrap();

        let main_claims = NativeCiTokenClaims {
            jti: "jti-main-1".into(),
            tenant: "gh-rules-vite".into(),
            role: NativeCiTokenRole::Client,
            default_branch: true,
            run_id: 1_000_000_000_000_200,
            attempt: 1,
            job_slug: "graph-publish".into(),
            job_name: "graph publish".into(),
            exp,
        };
        let main_token = replica_0
            .native_ci_keys()
            .unwrap()
            .sign(&main_claims)
            .unwrap();

        let principal = replica_1.authorize(&pr_token).await.unwrap();
        assert_eq!(principal.role, Role::Developer);
        assert!(!principal.sandboxes);
        assert!(principal.readonly);
        assert_eq!(
            principal.issuer,
            IssuerKind::GitHub {
                default_branch: false
            }
        );
        assert_eq!(
            principal.membership,
            Membership::Of(vec![Tenant::parse("gh-rules-vite").unwrap()])
        );
        assert_eq!(
            principal.native_ci,
            Some(NativeCiIdentity {
                jti: "jti-pr-1".into(),
                run_id: 1_000_000_000_000_100,
                attempt: 1,
                job_slug: "test-bazel-9".into(),
                job_name: "test (bazel 9)".into(),
            })
        );

        let app = Router::new()
            .route(
                "/api/graphs/rules_vite",
                axum::routing::put(|| async { "ok" }),
            )
            .route("/api/sandboxes", axum::routing::post(|| async { "ok" }))
            .route_layer(axum::middleware::from_fn_with_state(
                replica_1.clone(),
                auth_middleware,
            ));

        let send_http = |method: &str, path: &str, tok: &str| {
            let app = app.clone();
            let req = HttpRequest::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {tok}"))
                .body(Body::empty())
                .unwrap();
            async move { app.oneshot(req).await.unwrap().status() }
        };

        assert_eq!(
            send_http("PUT", "/api/graphs/rules_vite", &pr_token).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send_http("POST", "/api/sandboxes", &pr_token).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send_http("PUT", "/api/graphs/rules_vite", &main_token).await,
            StatusCode::OK
        );
        assert_eq!(
            send_http("POST", "/api/sandboxes", &main_token).await,
            StatusCode::FORBIDDEN
        );

        let pr_bearer = format!("Bearer {pr_token}");
        let main_bearer = format!("Bearer {main_token}");
        assert_eq!(
            grpc_status_of(
                replica_1.clone(),
                "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream",
                Some(&pr_bearer),
            )
            .await,
            None
        );
        let denied = Some((tonic::Code::PermissionDenied as i32).to_string());
        assert_eq!(
            grpc_status_of(
                replica_1.clone(),
                UPDATE_ACTION_RESULT_PATH,
                Some(&pr_bearer),
            )
            .await,
            denied
        );
        assert_eq!(
            grpc_status_of(
                replica_1.clone(),
                "/build.bazel.remote.execution.v2.Execution/Execute",
                Some(&pr_bearer),
            )
            .await,
            denied
        );
        assert_eq!(
            grpc_status_of(
                replica_1.clone(),
                UPDATE_ACTION_RESULT_PATH,
                Some(&main_bearer),
            )
            .await,
            None
        );

        replica_0
            .revoke_native_ci_token("jti-pr-1", exp)
            .await
            .unwrap();
        assert!(matches!(
            replica_0.authorize(&pr_token).await,
            Err(AuthError::TokenRevoked)
        ));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(matches!(
            replica_1.authorize(&pr_token).await,
            Err(AuthError::TokenRevoked)
        ));

        let swept = replica_0.sweep_expired_native_ci_revocations(exp + 1).await;
        assert!(swept >= 1);

        write_policy(false, false, false);
        replica_1.reload_github_config_now();
        assert!(matches!(
            replica_1.authorize(&main_token).await,
            Err(AuthError::PolicyDenied(..))
        ));
    }

    #[tokio::test]
    async fn ci_revocation_cache_skips_get_for_known_jti_and_rejects_invalid_jti() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let writer = CiRevocationCache::new(
            Some((store.clone(), "rbe".to_string())),
            Duration::from_millis(10),
        );
        let reader = CiRevocationCache::new(
            Some((store.clone(), "rbe".to_string())),
            Duration::from_millis(10),
        );

        let now = unix_now();
        let exp = now + 600;
        for bad in ["", "../escape", "a/b", "bad space", &"x".repeat(129)] {
            assert!(
                writer.revoke(bad, exp).await.is_err(),
                "expected err for {bad:?}"
            );
        }

        writer.revoke("jti-cached-1", exp).await.unwrap();
        assert!(reader.is_revoked("jti-cached-1", now, true).await);
        assert_eq!(
            reader
                .remote_get_count
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        tokio::time::sleep(Duration::from_millis(20)).await;
        writer.revoke("jti-cached-2", exp).await.unwrap();
        assert!(reader.is_revoked("jti-cached-2", now, true).await);
        assert_eq!(
            reader
                .remote_get_count
                .load(std::sync::atomic::Ordering::SeqCst),
            2
        );

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!reader.is_revoked("jti-unknown", now, true).await);
        assert_eq!(
            reader
                .remote_get_count
                .load(std::sync::atomic::Ordering::SeqCst),
            2
        );
    }

    #[test]
    fn public_bes_read_paths_include_ci_jobs_and_logs_only() {
        assert!(is_public_bes_read_path("/api/ci-jobs"));
        assert!(is_public_bes_read_path(
            "/api/ci-jobs/1000000000000001/1/abcdef0123456789/log"
        ));
        assert!(!is_public_bes_read_path("/api/ci-jobs/123/1/abc/delete"));
        assert!(!is_public_bes_read_path("/api/ci-jobs/../secrets"));
    }

    #[test]
    fn native_ci_keys_support_optional_default_mount_and_fail_closed_when_explicit() {
        use rbe_core::native_ci_token::{NativeCiTokenClaims, NativeCiTokenRole};
        let dir = tempfile::tempdir().unwrap();
        let default_cur = dir.path().join("current/key");
        let default_prev = dir.path().join("previous/key");

        assert!(
            load_native_ci_keys_from(None, None, &default_cur, &default_prev)
                .unwrap()
                .is_none()
        );
        assert!(load_native_ci_keys_from(
            Some(default_cur.clone()),
            None,
            &default_cur,
            &default_prev
        )
        .is_err());
        assert!(load_native_ci_keys_from(
            None,
            Some(default_prev.clone()),
            &default_cur,
            &default_prev
        )
        .is_err());

        std::fs::create_dir_all(default_cur.parent().unwrap()).unwrap();
        std::fs::write(&default_cur, [7u8; 32]).unwrap();
        let loaded = load_native_ci_keys_from(None, None, &default_cur, &default_prev)
            .unwrap()
            .expect("default mount key loaded");
        let claims = NativeCiTokenClaims {
            jti: "jti-default-mount".into(),
            tenant: "gh-rules-vite".into(),
            role: NativeCiTokenRole::Developer,
            default_branch: false,
            run_id: 1,
            attempt: 1,
            job_slug: "test".into(),
            job_name: "test".into(),
            exp: unix_now() + 60,
        };
        let token = loaded.sign(&claims).unwrap();
        assert_eq!(loaded.verify(&token, unix_now()).unwrap().jti, claims.jti);

        std::fs::create_dir_all(default_prev.parent().unwrap()).unwrap();
        std::fs::write(&default_prev, [9u8; 32]).unwrap();
        let prev_only = NativeCiTokenKeys::new([9u8; 32], None);
        let old_token = prev_only.sign(&claims).unwrap();
        let rotated = load_native_ci_keys_from(None, None, &default_cur, &default_prev)
            .unwrap()
            .expect("rotated default mount keys loaded");
        assert_eq!(
            rotated.verify(&old_token, unix_now()).unwrap().jti,
            claims.jti
        );
    }
}
