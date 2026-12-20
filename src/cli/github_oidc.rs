//! GitHub Actions OIDC token acquisition and local caching for the Bazel
//! credential helper (`ferris-cli credential-helper get --github-oidc`).
//!
//! Fetches a short-lived RS256 JWT from `ACTIONS_ID_TOKEN_REQUEST_URL` using
//! `ACTIONS_ID_TOKEN_REQUEST_TOKEN`, caches it under `$RUNNER_TEMP` with mode
//! `0600`, renews proactively before `exp - REFRESH_LEEWAY_SECS`, and formats
//! the Bazel credential helper response with an RFC 3339 `expires` timestamp
//! compatible with Bazel 8 and 9.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context};
use base64::Engine as _;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

/// Seconds before JWT `exp` at which a cached token is renewed and at which
/// Bazel is told the credential expires.
pub const REFRESH_LEEWAY_SECS: u64 = 60;

/// HTTP timeout for fetching a GitHub Actions OIDC JWT.
const OIDC_FETCH_TIMEOUT: Duration = Duration::from_secs(15);

/// Resolved inputs for GitHub Actions OIDC token acquisition.
#[derive(Debug, Clone)]
pub struct GitHubOidcEnv {
    pub request_url: String,
    pub request_token: String,
    pub audience: String,
    pub cache_dir: PathBuf,
}

impl GitHubOidcEnv {
    /// Reads `ACTIONS_ID_TOKEN_REQUEST_URL`, `ACTIONS_ID_TOKEN_REQUEST_TOKEN`,
    /// and `RUNNER_TEMP` (falling back to the OS temp dir) from the process
    /// environment.
    pub fn from_env(audience: String) -> anyhow::Result<Self> {
        let non_blank = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let audience = audience.trim().to_string();
        anyhow::ensure!(
            !audience.is_empty(),
            "GitHub OIDC audience is empty: pass --audience <url> or set FERRIS_GITHUB_AUDIENCE"
        );
        let request_url = non_blank("ACTIONS_ID_TOKEN_REQUEST_URL").context(
            "ACTIONS_ID_TOKEN_REQUEST_URL is not set; enable `permissions: id-token: write` in the workflow",
        )?;
        let request_token = non_blank("ACTIONS_ID_TOKEN_REQUEST_TOKEN").context(
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN is not set; enable `permissions: id-token: write` in the workflow",
        )?;
        let cache_dir = non_blank("RUNNER_TEMP")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        Ok(Self {
            request_url,
            request_token,
            audience,
            cache_dir,
        })
    }

    /// Per-audience cache file path under [`Self::cache_dir`].
    pub fn cache_path(&self) -> PathBuf {
        let digest = Sha256::digest(self.audience.as_bytes());
        let suffix = encode_hex_prefix(&digest[..4]);
        self.cache_dir
            .join(format!("ferris-oidc-token-{suffix}.json"))
    }
}

/// A GitHub Actions OIDC JWT paired with its parsed `exp` and optional `iat`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedGitHubToken {
    pub audience: String,
    pub token: String,
    pub expires_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issued_at: Option<u64>,
}

impl CachedGitHubToken {
    /// Whether this token is still outside [`REFRESH_LEEWAY_SECS`] of `exp`.
    pub fn is_fresh_at(&self, now_unix: u64) -> bool {
        now_unix.saturating_add(REFRESH_LEEWAY_SECS) < self.expires_at
    }

    /// Bazel credential helper `expires` timestamp (`exp - REFRESH_LEEWAY_SECS`)
    /// formatted as RFC 3339 UTC (`YYYY-MM-DDTHH:MM:SSZ`).
    pub fn bazel_expires_rfc3339(&self) -> anyhow::Result<String> {
        let effective = self.expires_at.saturating_sub(REFRESH_LEEWAY_SECS);
        let dt = DateTime::<Utc>::from_timestamp(effective as i64, 0)
            .context("invalid JWT exp timestamp")?;
        Ok(dt.to_rfc3339_opts(SecondsFormat::Secs, true))
    }
}

#[derive(Deserialize)]
struct GitHubTokenResponse {
    value: String,
}

#[derive(Deserialize)]
struct JwtTimeClaims {
    exp: u64,
    #[serde(default)]
    iat: Option<u64>,
}

/// Returns a valid cached GitHub OIDC token for `env`, or fetches and caches a
/// new one from `env.request_url`.
pub async fn obtain_token(env: &GitHubOidcEnv) -> anyhow::Result<CachedGitHubToken> {
    obtain_token_at(env, unix_now()).await
}

/// Same as [`obtain_token`] with an explicit current Unix timestamp for tests.
pub async fn obtain_token_at(
    env: &GitHubOidcEnv,
    now_unix: u64,
) -> anyhow::Result<CachedGitHubToken> {
    let path = env.cache_path();
    if let Ok(Some(cached)) = read_cache(&path) {
        if cached.audience == env.audience && cached.is_fresh_at(now_unix) {
            return Ok(cached);
        }
    }
    let fresh = fetch_token(env).await?;
    write_cache_atomic(&path, &fresh)?;
    Ok(fresh)
}

/// Formats a Bazel credential helper JSON response carrying both
/// `Authorization: Bearer <token>` and RFC 3339 `expires`.
pub fn credential_response_with_expiry(token: &str, expires_rfc3339: &str) -> serde_json::Value {
    serde_json::json!({
        "headers": {
            "Authorization": [format!("Bearer {token}")]
        },
        "expires": expires_rfc3339
    })
}

async fn fetch_token(env: &GitHubOidcEnv) -> anyhow::Result<CachedGitHubToken> {
    let mut url = reqwest::Url::parse(&env.request_url)
        .with_context(|| format!("invalid ACTIONS_ID_TOKEN_REQUEST_URL {:?}", env.request_url))?;
    url.query_pairs_mut().append_pair("audience", &env.audience);

    let http = rbe_tls_roots::http_client_builder()
        .timeout(OIDC_FETCH_TIMEOUT)
        .build()
        .context("building HTTP client for GitHub OIDC")?;
    let response = http
        .get(url)
        .bearer_auth(&env.request_token)
        .header(reqwest::header::ACCEPT, "application/json; api-version=2.0")
        .send()
        .await
        .context("requesting GitHub Actions OIDC token")?;

    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        bail!(
            "GitHub OIDC token request failed with HTTP {}: {}",
            status.as_u16(),
            body.trim()
        );
    }
    let body = response
        .bytes()
        .await
        .context("reading GitHub OIDC token response body")?;
    let parsed: GitHubTokenResponse =
        serde_json::from_slice(&body).context("decoding GitHub OIDC token response JSON")?;
    let claims = decode_jwt_time_claims(&parsed.value)?;
    Ok(CachedGitHubToken {
        audience: env.audience.clone(),
        token: parsed.value,
        expires_at: claims.exp,
        issued_at: claims.iat,
    })
}

fn decode_jwt_time_claims(jwt: &str) -> anyhow::Result<JwtTimeClaims> {
    let mut parts = jwt.split('.');
    let _header = parts.next().context("JWT missing header segment")?;
    let payload = parts.next().context("JWT missing payload segment")?;
    let _sig = parts.next().context("JWT missing signature segment")?;
    anyhow::ensure!(parts.next().is_none(), "JWT has more than three segments");

    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .context("decoding base64url JWT payload")?;
    serde_json::from_slice(&decoded).context("parsing JWT exp/iat claims")
}

fn read_cache(path: &Path) -> anyhow::Result<Option<CachedGitHubToken>> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("reading GitHub OIDC cache {}", path.display()))?;
    let parsed = serde_json::from_str(&raw)
        .with_context(|| format!("parsing GitHub OIDC cache {}", path.display()))?;
    Ok(Some(parsed))
}

fn write_cache_atomic(path: &Path, token: &CachedGitHubToken) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    let payload = serde_json::to_string(token).context("serializing GitHub OIDC cache")?;
    let tmp_name = format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("ferris-oidc"),
        uuid::Uuid::new_v4()
    );
    let tmp_path = path.with_file_name(tmp_name);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut file = options
        .open(&tmp_path)
        .with_context(|| format!("creating {}", tmp_path.display()))?;
    file.write_all(payload.as_bytes())?;
    file.write_all(b"\n")?;
    file.flush()?;
    drop(file);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("setting 0600 permissions on {}", tmp_path.display()))?;
    }
    std::fs::rename(&tmp_path, path)
        .with_context(|| format!("renaming {} to {}", tmp_path.display(), path.display()))?;
    Ok(())
}

fn encode_hex_prefix(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use axum::extract::{Query, State};
    use axum::http::{header, HeaderMap, StatusCode};
    use axum::routing::get;
    use axum::{Json, Router};

    fn fake_jwt(iat: u64, exp: u64) -> String {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"RS256","typ":"JWT"}"#);
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!(r#"{{"iat":{iat},"exp":{exp}}}"#));
        format!("{header}.{payload}.signature")
    }

    #[derive(Clone)]
    struct MockOidcState {
        expected_bearer: String,
        calls: Arc<AtomicUsize>,
        seen_audiences: Arc<Mutex<Vec<Option<String>>>>,
        next_exp: Arc<Mutex<u64>>,
        iat: u64,
    }

    async fn mock_oidc_handler(
        State(state): State<MockOidcState>,
        headers: HeaderMap,
        Query(query): Query<HashMap<String, String>>,
    ) -> Result<Json<serde_json::Value>, StatusCode> {
        let auth = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if auth != format!("Bearer {}", state.expected_bearer) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        state.calls.fetch_add(1, Ordering::SeqCst);
        state
            .seen_audiences
            .lock()
            .unwrap()
            .push(query.get("audience").cloned());
        let exp = *state.next_exp.lock().unwrap();
        Ok(Json(serde_json::json!({
            "value": fake_jwt(state.iat, exp),
        })))
    }

    async fn start_mock_oidc(iat: u64, exp: u64) -> (String, MockOidcState) {
        let state = MockOidcState {
            expected_bearer: "gh-actions-request-token".to_string(),
            calls: Arc::new(AtomicUsize::new(0)),
            seen_audiences: Arc::new(Mutex::new(Vec::new())),
            next_exp: Arc::new(Mutex::new(exp)),
            iat,
        };
        let app = Router::new()
            .route("/token", get(mock_oidc_handler))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/token?api-version=2.0",
            listener.local_addr().unwrap()
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (url, state)
    }

    #[tokio::test]
    async fn fetches_caches_with_0600_renews_before_exp_and_formats_rfc3339() {
        let now = 1_765_000_000_u64;
        let first_exp = now + 300;
        let (url, state) = start_mock_oidc(now, first_exp).await;
        let dir = tempfile::TempDir::new().unwrap();
        let env = GitHubOidcEnv {
            request_url: url,
            request_token: "gh-actions-request-token".to_string(),
            audience: "https://rbe-grpc.example.com".to_string(),
            cache_dir: dir.path().to_path_buf(),
        };

        let token_1 = obtain_token_at(&env, now).await.unwrap();
        assert_eq!(state.calls.load(Ordering::SeqCst), 1);
        assert_eq!(token_1.expires_at, first_exp);
        assert_eq!(token_1.issued_at, Some(now));
        assert_eq!(
            state.seen_audiences.lock().unwrap().as_slice(),
            &[Some("https://rbe-grpc.example.com".to_string())]
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(env.cache_path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "cached OIDC token file must have mode 0600");
        }

        let token_2 = obtain_token_at(&env, now + 100).await.unwrap();
        assert_eq!(
            state.calls.load(Ordering::SeqCst),
            1,
            "fresh cached token must be reused without hitting OIDC endpoint"
        );
        assert_eq!(token_2, token_1);

        let refreshed_exp = now + 600;
        *state.next_exp.lock().unwrap() = refreshed_exp;
        let token_3 = obtain_token_at(&env, first_exp - REFRESH_LEEWAY_SECS)
            .await
            .unwrap();
        assert_eq!(
            state.calls.load(Ordering::SeqCst),
            2,
            "token within 60s of exp must trigger proactive renewal"
        );
        assert_eq!(token_3.expires_at, refreshed_exp);

        let expires_str = token_3.bazel_expires_rfc3339().unwrap();
        let parsed = DateTime::parse_from_rfc3339(&expires_str).unwrap();
        assert_eq!(
            parsed.timestamp() as u64,
            refreshed_exp - REFRESH_LEEWAY_SECS
        );
        let response = credential_response_with_expiry(&token_3.token, &expires_str);
        assert_eq!(
            response["headers"]["Authorization"][0].as_str().unwrap(),
            format!("Bearer {}", token_3.token)
        );
        assert_eq!(response["expires"].as_str().unwrap(), expires_str);

        let other_aud = GitHubOidcEnv {
            audience: "https://other.example.com".to_string(),
            ..env
        };
        obtain_token_at(&other_aud, now + 100).await.unwrap();
        assert_eq!(
            state.calls.load(Ordering::SeqCst),
            3,
            "different audience must not reuse another audience's cached token"
        );
    }

    #[tokio::test]
    async fn unauthorized_request_token_surfaces_http_error() {
        let now = 1_765_000_000_u64;
        let (url, _state) = start_mock_oidc(now, now + 300).await;
        let dir = tempfile::TempDir::new().unwrap();
        let env = GitHubOidcEnv {
            request_url: url,
            request_token: "wrong-request-token".to_string(),
            audience: "https://rbe-grpc.example.com".to_string(),
            cache_dir: dir.path().to_path_buf(),
        };
        let err = obtain_token_at(&env, now).await.unwrap_err();
        assert!(err.to_string().contains("401"), "{err}");
    }

    fn setup_script_path() -> PathBuf {
        PathBuf::from(
            std::env::var("FERRIS_SETUP_SCRIPT")
                .unwrap_or_else(|_| "github/setup/setup.sh".to_string()),
        )
    }

    #[test]
    fn github_setup_action_generates_bazelrc_handles_forks_and_refuses_pr_target() {
        let script = setup_script_path();
        let dir = tempfile::TempDir::new().unwrap();
        let fake_cli = dir.path().join("ferris-cli");
        std::fs::write(&fake_cli, "#!/usr/bin/env bash\necho ok\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&fake_cli, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let run_case = |name: &str, extra_env: &[(&str, &str)]| {
            let case_dir = dir.path().join(name);
            let runner_temp = case_dir.join("tmp");
            std::fs::create_dir_all(&runner_temp).unwrap();
            let bazelrc = case_dir.join(".bazelrc.ferris");
            let output_file = case_dir.join("github_output");
            let summary_file = case_dir.join("github_summary");
            std::fs::write(&output_file, "").unwrap();
            std::fs::write(&summary_file, "").unwrap();

            let mut cmd = std::process::Command::new("bash");
            cmd.arg(&script)
                .env_clear()
                .env("PATH", std::env::var("PATH").unwrap_or_default())
                .env("RUNNER_TEMP", &runner_temp)
                .env("GITHUB_OUTPUT", &output_file)
                .env("GITHUB_STEP_SUMMARY", &summary_file)
                .env("GITHUB_SERVER_URL", "https://github.com")
                .env("GITHUB_REPOSITORY", "xangcastle/rules_vite")
                .env("GITHUB_SHA", "deadbeef1234")
                .env("GITHUB_RUN_ID", "777")
                .env("GITHUB_RUN_ATTEMPT", "2")
                .env("GITHUB_JOB", "test")
                .env("FERRIS_SETUP_TENANT", "gh-rules-vite")
                .env(
                    "FERRIS_SETUP_GRPC_ENDPOINT",
                    "grpcs://rbe-grpc.example.com:443",
                )
                .env("FERRIS_SETUP_BES_URL", "https://rbe.example.com")
                .env("FERRIS_SETUP_BES", "true")
                .env("FERRIS_SETUP_REMOTE_CACHE", "true")
                .env("FERRIS_SETUP_REMOTE_EXEC", "true")
                .env("FERRIS_SETUP_AUDIENCE", "")
                .env("FERRIS_SETUP_VERSION", "")
                .env("FERRIS_SETUP_SHA256", "")
                .env("FERRIS_SETUP_RELEASE_REPO", "ferrisbuild/ferrisbuild")
                .env("FERRIS_SETUP_CLI", &fake_cli)
                .env("FERRIS_SETUP_BAZELRC", &bazelrc)
                .env("FERRIS_SETUP_CACHE_DURATION", "180s")
                .env("FERRIS_SETUP_WRITE_SUMMARY", "true");
            for (k, v) in extra_env {
                cmd.env(k, v);
            }
            let status = cmd.output().unwrap();
            (status, bazelrc, output_file, summary_file, runner_temp)
        };

        let (pr_out, pr_rc, pr_gh_out, pr_summary, pr_tmp) = run_case(
            "same-repo-pr",
            &[
                ("GITHUB_EVENT_NAME", "pull_request"),
                ("GITHUB_REF", "refs/pull/42/merge"),
                ("GITHUB_HEAD_REF", "feat-branch"),
                ("ACTIONS_ID_TOKEN_REQUEST_URL", "http://127.0.0.1:9/oidc"),
                ("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "req-tok"),
            ],
        );
        assert!(
            pr_out.status.success(),
            "same-repo PR failed: {}",
            String::from_utf8_lossy(&pr_out.stderr)
        );
        let rc_text = std::fs::read_to_string(&pr_rc).unwrap();
        assert!(
            rc_text.contains("--credential_helper=rbe-grpc.example.com="),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--credential_helper_cache_duration=180s"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--remote_cache=grpcs://rbe-grpc.example.com:443"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--remote_executor=grpcs://rbe-grpc.example.com:443"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--remote_instance_name=gh-rules-vite"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--bes_backend=grpcs://rbe-grpc.example.com:443"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--bes_instance_name=gh-rules-vite"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--bes_results_url=https://rbe.example.com/builds/"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--build_metadata=COMMIT_SHA=deadbeef1234"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--build_metadata=PR_NUMBER=42"),
            "{rc_text}"
        );
        assert!(
            rc_text.contains("--build_metadata=GITHUB_RUN_ATTEMPT=2"),
            "{rc_text}"
        );
        assert!(
            !rc_text.contains("--invocation_id"),
            "must not pin a single invocation_id"
        );
        let summary_text = std::fs::read_to_string(&pr_summary).unwrap();
        assert!(
            summary_text.contains(
                "https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=777&attempt=2&commit=deadbeef1234"
            ),
            "{summary_text}"
        );
        let gh_out_text = std::fs::read_to_string(&pr_gh_out).unwrap();
        assert!(gh_out_text.contains("enabled=true"), "{gh_out_text}");
        let helper = pr_tmp.join("ferris-bin/ferris-credential-helper");
        let helper_body = std::fs::read_to_string(&helper).unwrap();
        assert!(
            helper_body.contains("--github-oidc --audience https://rbe-grpc.example.com"),
            "{helper_body}"
        );
        assert!(
            !helper_body.contains("req-tok"),
            "wrapper must never persist ACTIONS_ID_TOKEN_REQUEST_TOKEN on disk"
        );

        let (fork_out, fork_rc, fork_gh_out, fork_summary, _) = run_case(
            "fork-pr",
            &[
                ("GITHUB_EVENT_NAME", "pull_request"),
                ("GITHUB_REF", "refs/pull/99/merge"),
            ],
        );
        assert!(
            fork_out.status.success(),
            "fork PR must exit 0 gracefully: {}",
            String::from_utf8_lossy(&fork_out.stderr)
        );
        assert!(std::fs::read_to_string(&fork_rc).unwrap().is_empty());
        assert!(std::fs::read_to_string(&fork_gh_out)
            .unwrap()
            .contains("enabled=false"));
        assert!(std::fs::read_to_string(&fork_summary).unwrap().is_empty());

        let (target_out, _, _, _, _) = run_case(
            "pr-target",
            &[
                ("GITHUB_EVENT_NAME", "pull_request_target"),
                ("ACTIONS_ID_TOKEN_REQUEST_URL", "http://127.0.0.1:9/oidc"),
                ("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "req-tok"),
            ],
        );
        assert!(
            !target_out.status.success(),
            "pull_request_target must be refused"
        );
    }

    #[test]
    fn github_setup_action_verifies_release_archive_sha256() {
        let script = setup_script_path();
        let dir = tempfile::TempDir::new().unwrap();
        let stage = dir.path().join("stage");
        std::fs::create_dir_all(&stage).unwrap();
        let fake_cli = stage.join("ferris-cli");
        std::fs::write(&fake_cli, "#!/usr/bin/env bash\necho ok\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&fake_cli, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let os = match std::env::consts::OS {
            "linux" => "linux",
            "macos" => "darwin",
            other => panic!("unexpected os {other}"),
        };
        let arch = match std::env::consts::ARCH {
            "aarch64" => "arm64",
            "x86_64" => "amd64",
            other => panic!("unexpected arch {other}"),
        };
        let fixtures = dir.path().join("fixtures");
        std::fs::create_dir_all(&fixtures).unwrap();
        let archive_name = format!("ferrisbuild-0.9.0-{os}-{arch}.tar.gz");
        let archive_path = fixtures.join(&archive_name);
        let tar_status = std::process::Command::new("tar")
            .args([
                "-C",
                stage.to_str().unwrap(),
                "-czf",
                archive_path.to_str().unwrap(),
                "./ferris-cli",
            ])
            .status()
            .unwrap();
        assert!(tar_status.success());

        let archive_bytes = std::fs::read(&archive_path).unwrap();
        let expected_sha = {
            let digest = Sha256::digest(&archive_bytes);
            let mut hex = String::with_capacity(64);
            for b in digest {
                use std::fmt::Write as _;
                let _ = write!(&mut hex, "{b:02x}");
            }
            hex
        };
        std::fs::write(
            fixtures.join("SHA256SUMS"),
            format!("{expected_sha}  ./{archive_name}\n"),
        )
        .unwrap();

        let stub_bin = dir.path().join("stub-bin");
        std::fs::create_dir_all(&stub_bin).unwrap();
        let fake_curl = stub_bin.join("curl");
        std::fs::write(
            &fake_curl,
            format!(
                "#!/usr/bin/env bash\nset -euo pipefail\nout=\"\"\nurl=\"\"\nhttp_code=\"\"\nwhile [[ $# -gt 0 ]]; do\n  case \"$1\" in\n    -o) out=\"$2\"; shift 2 ;;\n    -w) http_code=\"$2\"; shift 2 ;;\n    --retry|--retry-delay) shift 2 ;;\n    -*) shift ;;\n    *) url=\"$1\"; shift ;;\n  esac\ndone\ncp {}/\"$(basename \"$url\")\" \"$out\"\nif [[ -n \"$http_code\" ]]; then\n  printf '200'\nfi\n",
                fixtures.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&fake_curl, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let test_path = format!(
            "{}:{}",
            stub_bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );

        let run_download = |name: &str, sha256_input: &str| {
            let case_dir = dir.path().join(name);
            let runner_temp = case_dir.join("tmp");
            std::fs::create_dir_all(&runner_temp).unwrap();
            let bazelrc = case_dir.join(".bazelrc.ferris");
            let output_file = case_dir.join("github_output");
            let summary_file = case_dir.join("github_summary");
            std::fs::write(&output_file, "").unwrap();
            std::fs::write(&summary_file, "").unwrap();
            std::process::Command::new("bash")
                .arg(&script)
                .env_clear()
                .env("PATH", &test_path)
                .env("RUNNER_TEMP", &runner_temp)
                .env("GITHUB_OUTPUT", &output_file)
                .env("GITHUB_STEP_SUMMARY", &summary_file)
                .env("GITHUB_EVENT_NAME", "push")
                .env("GITHUB_REF_NAME", "main")
                .env("GITHUB_SERVER_URL", "https://github.com")
                .env("GITHUB_REPOSITORY", "xangcastle/rules_vite")
                .env("GITHUB_SHA", "abcdef01")
                .env("GITHUB_RUN_ID", "888")
                .env("GITHUB_JOB", "test")
                .env("ACTIONS_ID_TOKEN_REQUEST_URL", "http://127.0.0.1:9/oidc")
                .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "req-tok")
                .env("FERRIS_SETUP_TENANT", "gh-rules-vite")
                .env(
                    "FERRIS_SETUP_GRPC_ENDPOINT",
                    "grpcs://rbe-grpc.example.com:443",
                )
                .env("FERRIS_SETUP_BES_URL", "https://rbe.example.com")
                .env("FERRIS_SETUP_BES", "true")
                .env("FERRIS_SETUP_REMOTE_CACHE", "true")
                .env("FERRIS_SETUP_REMOTE_EXEC", "true")
                .env("FERRIS_SETUP_AUDIENCE", "")
                .env("FERRIS_SETUP_VERSION", "v0.9.0")
                .env("FERRIS_SETUP_SHA256", sha256_input)
                .env("FERRIS_SETUP_RELEASE_REPO", "ferrisbuild/ferrisbuild")
                .env("FERRIS_SETUP_CLI", "")
                .env("FERRIS_SETUP_BAZELRC", &bazelrc)
                .env("FERRIS_SETUP_CACHE_DURATION", "180s")
                .env("FERRIS_SETUP_WRITE_SUMMARY", "true")
                .output()
                .unwrap()
        };

        let ok_via_sums = run_download("via-sums", "");
        assert!(
            ok_via_sums.status.success(),
            "download via SHA256SUMS failed: {}",
            String::from_utf8_lossy(&ok_via_sums.stderr)
        );
        let ok_via_pin = run_download("via-pin", &expected_sha);
        assert!(
            ok_via_pin.status.success(),
            "download via pinned sha256 failed: {}",
            String::from_utf8_lossy(&ok_via_pin.stderr)
        );
        let bad_sha = run_download("bad-sha", &"0".repeat(64));
        assert!(
            !bad_sha.status.success(),
            "mismatched sha256 must fail installation"
        );
    }
}
