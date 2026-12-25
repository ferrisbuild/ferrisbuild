//! ferris-cli — OpenID Connect login and local access to a private FerrisBuild.
//!
//! `login` runs the OAuth2 Authorization Code + PKCE loopback flow against
//! the issuer and client in `FERRIS_OIDC_*` and persists tokens to
//! ~/.ferris/token.json, which later refreshes reuse. `connect` keeps a kubectl
//! port-forward to the in-cluster server alive: HTTP goes through a local reverse proxy that injects the
//! Bearer token and refreshes it on expiry or 401, so MCP clients and curl can
//! just talk to http://localhost:<port>; gRPC is forwarded as is, and Bazel
//! authenticates it through `credential-helper`.

mod env;
mod github_oidc;
mod graph;
mod mcp;
mod oauth;
mod proxy;
mod report;
mod scale_to_zero;
pub mod store;

use std::io::Read as _;

use anyhow::Context as _;
use oauth::OAuthConfig;

/// Help text printed by `help`, `--help`, `-h` and a bare invocation.
const USAGE: &str = "ferris-cli — authenticated access to FerrisBuild

USAGE:
  ferris-cli login             OAuth2 login (PKCE, loopback) against the OIDC issuer
  ferris-cli token [--refresh] Print the current access token
  ferris-cli connect [OPTIONS] Port-forward to the cluster + local proxy with a Bearer token
  ferris-cli mcp               Stdio MCP server in front of the public MCP endpoint
                               (FERRIS_MCP_URL, or the one install saved)
  ferris-cli report [OPTIONS]  Before/after invoice metrics from the BES API or neutral JSON
  ferris-cli scale-to-zero [OPTIONS]
                               Simulate MIN_NODES=0 over the BES history or neutral JSON
  ferris-cli graph <publish|status> [OPTIONS]
                               Extract and upload Bazel dependency graphs, or inspect status
  ferris-cli install           Copy this binary to ~/.ferris/bin/ferris-cli and save
                               FERRIS_MCP_URL, if set, in ~/.ferris/config.json
  ferris-cli credential-helper get [--github-oidc [--audience <AUD>] | --token-env <VAR>]
                               Bazel credential helper (--credential_helper)

CONNECT OPTIONS:
  --port <PORT>             Local port of the HTTP proxy (default 18080)
  --grpc-port <PORT>        Local port of the forwarded gRPC (default 19094)
  --namespace <NS>          Namespace of the service (default $FERRIS_CONNECT_NAMESPACE or default)
  --service <SVC>           Service to forward (default $FERRIS_CONNECT_SERVICE or rbe-cache)
  --remote-port <P>         HTTP port of the server in the pod (default 8080)
  --remote-grpc-port <P>    gRPC port of the server in the pod (default 9094)

REPORT OPTIONS:
  --input <PATH>          Actual neutral JSON window; skips the API
  --baseline <PATH>       Optional baseline neutral JSON window
  --api-url <URL>         FerrisBuild base URL (default FERRIS_API_URL or FERRIS_MCP_URL)
  --start / --end <TIME>  RFC 3339 actual BES window (end exclusive)
  --node <N=S:C>          Nodegroup N with S node-seconds and C cold starts; repeatable
  --node-hourly-rate <N=R>  Override N's dollars per node-hour (exclusive with --node-cost)
  --node-cost <N=C>       Reconcile N with C dollars from an invoice (exclusive with --node-hourly-rate)
  --node-instance-type <N=T> / --node-zone <N=Z>
                          Select N's price gauges when no rate or invoice cost is given
  --format <json|markdown>  Output format (default markdown)

SCALE-TO-ZERO OPTIONS:
  --input <PATH>          Neutral JSON window; skips the BES API
  --api-url <URL>         FerrisBuild base URL (default FERRIS_API_URL or FERRIS_MCP_URL)
  --start / --end <TIME>  RFC 3339 BES window (end exclusive)
  --node-hourly-rate <R>  Client's dollars per node-hour (required, greater than zero)
  --cold-start-seconds <S>  Node time and job wait per cold start (default 390)
  --format <json|markdown>  Output format (default markdown)

ENV (login):
  FERRIS_OIDC_ISSUER / FERRIS_OIDC_CLIENT_ID

Each FERRIS_* variable is also read as RBE_* (rbe-cli's name), and the issuer
as RBE_KEYCLOAK_URL / RBE_KEYCLOAK_REALM / RBE_KEYCLOAK_CLIENT_ID, until the
next release; ~/.rbe is read when ~/.ferris has no login yet.";

/// Dispatch the subcommand in the first argument.
pub async fn run() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    dispatch(&args).await
}

/// Whether `cmd` is a subcommand handled by `ferris-cli`.
pub fn is_subcommand(cmd: &str) -> bool {
    matches!(
        cmd,
        "login"
            | "token"
            | "connect"
            | "mcp"
            | "report"
            | "scale-to-zero"
            | "graph"
            | "install"
            | "credential-helper"
    )
}

/// Dispatches any `ferris-cli` subcommand (`login`, `token`, `connect`, `mcp`,
/// `report`, `scale-to-zero`, `graph`, `install`, `credential-helper`).
pub async fn dispatch(args: &[String]) -> anyhow::Result<()> {
    match args.first().map(String::as_str) {
        Some("login") => login().await,
        Some("token") => print_token(&args[1..]).await,
        Some("connect") => proxy::connect(&args[1..]).await,
        Some("mcp") => mcp::run().await,
        Some("report") => report::run(&args[1..]).await,
        Some("scale-to-zero") => scale_to_zero::run(&args[1..]).await,
        Some("graph") => graph::run(&args[1..]).await,
        Some("install") => install(),
        Some("credential-helper") => credential_helper(&args[1..]).await,
        Some("--help" | "-h" | "help") | None => {
            println!("{USAGE}");
            Ok(())
        }
        Some(other) => anyhow::bail!("unknown command: {other}\n\n{USAGE}"),
    }
}

/// `ferris-cli login`: interactive login, then persist the tokens.
async fn login() -> anyhow::Result<()> {
    let config = OAuthConfig::from_env()?;
    let output = oauth::login_interactive(&config).await?;
    store::save(&config.stored(output))?;
    println!("Login OK. Tokens in {}", store::path().display());
    Ok(())
}

/// `ferris-cli token`: print a valid access token, refreshing it when it is
/// about to expire or when `--refresh` is given.
async fn print_token(args: &[String]) -> anyhow::Result<()> {
    let force_refresh = args.iter().any(|a| a == "--refresh");
    println!("{}", valid_access_token(force_refresh).await?);
    Ok(())
}

/// The stored access token, refreshed and persisted first when it is about
/// to expire or when `force_refresh` is set.
async fn valid_access_token(force_refresh: bool) -> anyhow::Result<String> {
    let mut tokens = store::load()?
        .ok_or_else(|| anyhow::anyhow!("no FerrisBuild session: run ferris-cli login"))?;
    if force_refresh || tokens.expired() {
        tokens = oauth::refresh(&OAuthConfig::of(&tokens), &tokens).await?;
        store::save(&tokens)?;
    }
    Ok(tokens.access_token)
}

/// Parsed flags for `ferris-cli credential-helper get`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CredentialHelperArgs {
    github_oidc: bool,
    audience: Option<String>,
    token_env: Option<String>,
}

fn is_valid_env_var_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && matches!(name.as_bytes()[0], b'A'..=b'Z' | b'a'..=b'z' | b'_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn parse_credential_helper_args(
    args: &[String],
    env_audience: Option<String>,
) -> anyhow::Result<CredentialHelperArgs> {
    let mut saw_get = false;
    let mut github_oidc = false;
    let mut audience: Option<String> = None;
    let mut token_env: Option<String> = None;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "get" => saw_get = true,
            "--github-oidc" => github_oidc = true,
            "--audience" => {
                let value = iter
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--audience requires a value"))?;
                github_oidc = true;
                audience = Some(value.clone());
            }
            other if other.starts_with("--audience=") => {
                github_oidc = true;
                audience = Some(other["--audience=".len()..].to_string());
            }
            "--token-env" => {
                let value = iter
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--token-env requires a variable name"))?;
                token_env = Some(value.clone());
            }
            other if other.starts_with("--token-env=") => {
                token_env = Some(other["--token-env=".len()..].to_string());
            }
            other => anyhow::bail!(
                "unknown credential-helper argument {other:?}; usage: ferris-cli credential-helper get [--github-oidc [--audience <AUD>] | --token-env <VAR>]"
            ),
        }
    }
    anyhow::ensure!(
        saw_get,
        "usage: ferris-cli credential-helper get [--github-oidc [--audience <AUD>] | --token-env <VAR>]"
    );
    if let Some(var_name) = token_env.as_deref() {
        if github_oidc || audience.is_some() {
            anyhow::bail!("--token-env cannot be combined with --github-oidc or --audience");
        }
        anyhow::ensure!(
            is_valid_env_var_name(var_name),
            "--token-env variable name {var_name:?} must be a valid POSIX environment variable name"
        );
    }
    if token_env.is_none() && audience.is_none() {
        if let Some(from_env) = env_audience {
            github_oidc = true;
            audience = Some(from_env);
        }
    }
    if github_oidc && audience.as_deref().is_none_or(|a| a.trim().is_empty()) {
        anyhow::bail!(
            "--github-oidc requires --audience <AUD> or FERRIS_GITHUB_AUDIENCE to be set"
        );
    }
    Ok(CredentialHelperArgs {
        github_oidc,
        audience,
        token_env,
    })
}

fn token_from_env_lookup(
    var_name: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<String> {
    let value = lookup(var_name)
        .map(|raw| raw.trim().to_string())
        .filter(|trimmed| !trimmed.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!("environment variable {var_name} is unset or empty for --token-env")
        })?;
    Ok(value)
}

/// `ferris-cli credential-helper get`: the Bazel credential helper protocol.
///
/// Bazel writes `{"uri": ...}` on stdin and reads the headers to attach to
/// every remote cache, BES and remote downloader call for that URI. When
/// `--token-env <VAR>` is set, the helper reads the bearer token directly from
/// that environment variable without placing credentials in `.bazelrc`. When
/// `--github-oidc` or `FERRIS_GITHUB_AUDIENCE` is set, the helper fetches and
/// caches a short-lived GitHub Actions OIDC JWT and returns an RFC 3339
/// `expires` field for Bazel 8 and 9; otherwise it uses the interactive login
/// stored by `ferris-cli login`.
async fn credential_helper(args: &[String]) -> anyhow::Result<()> {
    let parsed = parse_credential_helper_args(args, env::var("FERRIS_GITHUB_AUDIENCE"))?;
    let mut request = String::new();
    std::io::stdin()
        .read_to_string(&mut request)
        .context("reading the request from Bazel")?;
    if let Some(var_name) = parsed.token_env.as_deref() {
        let token = token_from_env_lookup(var_name, |name| std::env::var(name).ok())?;
        println!("{}", credential_response(&token));
        return Ok(());
    }
    if parsed.github_oidc {
        let oidc_env = github_oidc::GitHubOidcEnv::from_env(parsed.audience.unwrap_or_default())?;
        let token = github_oidc::obtain_token(&oidc_env).await?;
        let expires = token.bazel_expires_rfc3339()?;
        println!(
            "{}",
            github_oidc::credential_response_with_expiry(&token.token, &expires)
        );
        return Ok(());
    }
    let token = valid_access_token(false).await?;
    println!("{}", credential_response(&token));
    Ok(())
}

fn credential_response(token: &str) -> serde_json::Value {
    serde_json::json!({ "headers": { "Authorization": [format!("Bearer {token}")] } })
}

/// `ferris-cli install`: copy the running binary to
/// `~/.ferris/bin/ferris-cli`, the fixed path a `--credential_helper` wrapper
/// can point at, and keep `FERRIS_MCP_URL`, when set, for `mcp`. The copy is staged and renamed so a
/// running helper is never overwritten in place.
fn install() -> anyhow::Result<()> {
    if let Some(mcp_url) = env::var("FERRIS_MCP_URL") {
        store::save_settings(&store::Settings {
            mcp_url: Some(mcp_url),
        })?;
    }
    let source = std::env::current_exe().context("locating the current binary")?;
    let bin = store::ferris_dir().join("bin");
    std::fs::create_dir_all(&bin).with_context(|| format!("creating {}", bin.display()))?;
    let staged = bin.join(".ferris-cli.partial");
    std::fs::copy(&source, &staged).with_context(|| format!("copying {}", source.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o755))?;
    }
    let target = bin.join("ferris-cli");
    std::fs::rename(&staged, &target)
        .with_context(|| format!("installing {}", target.display()))?;
    println!("Installed in {}", target.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_response_follows_the_bazel_protocol() {
        assert_eq!(
            credential_response("abc").to_string(),
            r#"{"headers":{"Authorization":["Bearer abc"]}}"#
        );
    }

    #[test]
    fn credential_helper_args_support_flags_in_any_order_and_env_fallback() {
        let strs = |items: &[&str]| items.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();

        assert_eq!(
            parse_credential_helper_args(&strs(&["get"]), None).unwrap(),
            CredentialHelperArgs {
                github_oidc: false,
                audience: None,
                token_env: None,
            }
        );
        assert_eq!(
            parse_credential_helper_args(
                &strs(&[
                    "get",
                    "--github-oidc",
                    "--audience",
                    "https://rbe.example.com"
                ]),
                None,
            )
            .unwrap(),
            CredentialHelperArgs {
                github_oidc: true,
                audience: Some("https://rbe.example.com".to_string()),
                token_env: None,
            }
        );
        assert_eq!(
            parse_credential_helper_args(
                &strs(&["--github-oidc", "--audience=https://rbe.example.com", "get"]),
                None,
            )
            .unwrap(),
            CredentialHelperArgs {
                github_oidc: true,
                audience: Some("https://rbe.example.com".to_string()),
                token_env: None,
            }
        );
        assert_eq!(
            parse_credential_helper_args(
                &strs(&["get", "--audience", "https://rbe.example.com"]),
                None,
            )
            .unwrap(),
            CredentialHelperArgs {
                github_oidc: true,
                audience: Some("https://rbe.example.com".to_string()),
                token_env: None,
            }
        );
        assert_eq!(
            parse_credential_helper_args(
                &strs(&["get", "--audience=https://rbe.example.com"]),
                None,
            )
            .unwrap(),
            CredentialHelperArgs {
                github_oidc: true,
                audience: Some("https://rbe.example.com".to_string()),
                token_env: None,
            }
        );
        assert_eq!(
            parse_credential_helper_args(
                &strs(&["get"]),
                Some("https://rbe.example.com".to_string()),
            )
            .unwrap(),
            CredentialHelperArgs {
                github_oidc: true,
                audience: Some("https://rbe.example.com".to_string()),
                token_env: None,
            }
        );
        assert_eq!(
            parse_credential_helper_args(
                &strs(&["get", "--token-env", "FERRIS_CI_TOKEN"]),
                Some("https://rbe.example.com".to_string()),
            )
            .unwrap(),
            CredentialHelperArgs {
                github_oidc: false,
                audience: None,
                token_env: Some("FERRIS_CI_TOKEN".to_string()),
            }
        );
        assert_eq!(
            parse_credential_helper_args(&strs(&["--token-env=FERRIS_CI_TOKEN", "get"]), None)
                .unwrap(),
            CredentialHelperArgs {
                github_oidc: false,
                audience: None,
                token_env: Some("FERRIS_CI_TOKEN".to_string()),
            }
        );
        assert!(parse_credential_helper_args(
            &strs(&["get", "--token-env", "FERRIS_CI_TOKEN", "--github-oidc"]),
            None,
        )
        .is_err());
        assert!(
            parse_credential_helper_args(&strs(&["get", "--token-env", "1BAD"]), None).is_err()
        );
        assert!(parse_credential_helper_args(&strs(&["get", "--token-env"]), None).is_err());
        assert!(parse_credential_helper_args(&strs(&["get", "--github-oidc"]), None).is_err());
        assert!(parse_credential_helper_args(&strs(&["--github-oidc"]), None).is_err());

        let tok = token_from_env_lookup("FERRIS_CI_TOKEN", |k| {
            (k == "FERRIS_CI_TOKEN").then(|| "  ferris_ci_v1.abc.def \n".to_string())
        })
        .unwrap();
        assert_eq!(tok, "ferris_ci_v1.abc.def");
        assert!(token_from_env_lookup("FERRIS_CI_TOKEN", |_| Some("   ".to_string())).is_err());
        assert!(token_from_env_lookup("FERRIS_CI_TOKEN", |_| None).is_err());
    }

    #[tokio::test]
    async fn report_dispatches_a_local_neutral_json_window() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("report.json");
        std::fs::write(
            &path,
            r#"{
                "unit":"forge_job",
                "start":"2026-11-01T00:00:00Z",
                "end":"2026-11-02T00:00:00Z",
                "records":[{"id":"1","started_at":"2026-11-01T01:00:00Z","duration_ms":60000,"status":"success"}],
                "node_groups":[{"nodegroup":"ci","node_seconds":3600,"cold_starts":1,"hourly_rate":0.5}]
            }"#,
        )
        .unwrap();
        let args = vec![
            "report".to_string(),
            "--input".to_string(),
            path.display().to_string(),
            "--format".to_string(),
            "json".to_string(),
        ];
        dispatch(&args).await.unwrap();
    }

    #[tokio::test]
    async fn scale_to_zero_dispatches_a_local_neutral_json_window() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("scale.json");
        std::fs::write(
            &path,
            r#"{
                "unit":"forge_job",
                "start":"2026-11-01T00:00:00Z",
                "end":"2026-11-02T00:00:00Z",
                "records":[{"id":"1","started_at":"2026-11-01T01:00:00Z","duration_ms":60000,"status":"success"}],
                "node_groups":[]
            }"#,
        )
        .unwrap();
        let args = vec![
            "scale-to-zero".to_string(),
            "--input".to_string(),
            path.display().to_string(),
            "--node-hourly-rate".to_string(),
            "0.5".to_string(),
            "--format".to_string(),
            "json".to_string(),
        ];
        dispatch(&args).await.unwrap();
    }
}
