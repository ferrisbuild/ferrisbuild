//! Unprivileged forge-adapter dispatcher boundary for `ferris-runner`.
//!
//! Subcommands handled here (`radicle`, `gitlab`, `github`) talk solely to
//! FerrisBuild's HTTP `/api/sandboxes` API through [`rbe_runner`]: they never
//! touch `/dev`, `mount`, `dm-thin`, or `criu`, and are safe to run as
//! non-root (`65534:65534`) inside `//oci:runner-client.*.image`.

use std::path::Path;

use anyhow::{bail, Context, Result};
use rbe_runner::{Auth, ClientConfig, SandboxClient};

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .try_init();
}

/// Native forge adapter subcommands reserved for unprivileged `ferris-runner`
/// deployments (`PLAN-FERRIS-BLOCK3`).
pub const FORGE_ADAPTERS: &[&str] = &["radicle", "gitlab", "github"];

/// Parsed invocation of an unprivileged client subcommand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdapterInvocation<'a> {
    pub forge: &'a str,
    pub args: &'a [String],
}

/// Matches an unprivileged forge-adapter subcommand, returning `None` for
/// privileged node/pod commands and other `ferris-runner` verbs.
pub fn parse(args: &[String]) -> Option<AdapterInvocation<'_>> {
    let forge = args.first().map(String::as_str)?;
    FORGE_ADAPTERS
        .iter()
        .copied()
        .find(|candidate| *candidate == forge)
        .map(|forge| AdapterInvocation {
            forge,
            args: &args[1..],
        })
}

/// Builds an unprivileged [`SandboxClient`] from standard `FERRIS_*` client
/// environment variables without touching host devices or privileged APIs.
#[allow(dead_code)]
pub fn client_from_env() -> Result<SandboxClient> {
    let config = client_config_from(
        |key| std::env::var(key).ok().filter(|v| !v.is_empty()),
        |path| std::fs::read_to_string(path),
    )?;
    SandboxClient::new(config)
}

fn client_config_from(
    var: impl Fn(&str) -> Option<String>,
    read_file: impl Fn(&Path) -> std::io::Result<String>,
) -> Result<ClientConfig> {
    let api = var("FERRIS_API_URL")
        .context("FERRIS_API_URL is not set: expected FerrisBuild HTTP API base URL")?;
    let auth = if let Some(token_url) = var("FERRIS_CI_TOKEN_URL") {
        let client_id = var("FERRIS_CI_CLIENT_ID")
            .context("FERRIS_CI_CLIENT_ID is required when FERRIS_CI_TOKEN_URL is set")?;
        let client_secret = var("FERRIS_CI_CLIENT_SECRET")
            .context("FERRIS_CI_CLIENT_SECRET is required when FERRIS_CI_TOKEN_URL is set")?;
        Auth::ClientCredentials {
            token_url,
            client_id,
            client_secret,
        }
    } else if let Some(token) = var("FERRIS_TOKEN") {
        Auth::Bearer(token)
    } else if let Some(path) = var("FERRIS_TOKEN_FILE") {
        let token = read_file(Path::new(&path))
            .with_context(|| format!("reading FERRIS_TOKEN_FILE at {path}"))?
            .trim()
            .to_string();
        anyhow::ensure!(!token.is_empty(), "FERRIS_TOKEN_FILE at {path} is empty");
        Auth::Bearer(token)
    } else {
        Auth::None
    };
    let mut config = ClientConfig::new(api, auth);
    if let Some(raw_max) = var("FERRIS_MAX_RUNS") {
        let parsed: usize = raw_max
            .parse()
            .with_context(|| format!("FERRIS_MAX_RUNS={raw_max:?} is not a positive integer"))?;
        anyhow::ensure!(parsed >= 1, "FERRIS_MAX_RUNS must be at least 1");
        config.max_runs = parsed;
    }
    Ok(config)
}

/// Dispatches an unprivileged client subcommand.
pub async fn run(invocation: AdapterInvocation<'_>) -> Result<()> {
    if matches!(
        invocation.args.first().map(String::as_str),
        Some("--help" | "-h" | "help")
    ) {
        println!("{}", adapter_usage(invocation.forge));
        return Ok(());
    }
    if invocation.forge == "radicle" {
        if !invocation.args.is_empty() {
            bail!(
                "ferris-runner radicle takes no arguments (or --help)\n\n{}",
                adapter_usage("radicle")
            );
        }
        init_tracing();
        return rbe_radicle::run().await;
    }
    bail!(
        "ferris-runner {} adapter is not yet enabled in this build (reserved for unprivileged forge adapters over rbe_runner)\n\n{}",
        invocation.forge,
        adapter_usage(invocation.forge)
    )
}

fn adapter_usage(forge: &str) -> String {
    if forge == "radicle" {
        return "ferris-runner radicle: unprivileged Radicle CI broker over FerrisBuild /api/sandboxes\n\n\
             ENV:\n  \
             FERRIS_API_URL              HTTP API of FerrisBuild (required)\n  \
             FERRIS_CI_JOBS              JSON jobs file keyed by repository RID (required)\n  \
             FERRIS_CI_SOCKET            Radicle node control socket (default /root/.radicle/node/control.sock)\n  \
             FERRIS_CI_RAD               rad executable (default rad)\n  \
             FERRIS_CI_POOL              default sandbox pool, e.g. ephemeral (fallback FERRIS_POOL)\n  \
             FERRIS_CI_MAX_RUNS          concurrent sandbox limit (fallback FERRIS_MAX_RUNS, default 2)\n  \
             FERRIS_CI_QUEUE_TIMEOUT_SECS queue timeout in seconds (default 3600)\n  \
             FERRIS_CI_RUN_TIMEOUT_SECS  run timeout in seconds (default 3600)\n  \
             FERRIS_CI_TOKEN_URL         OIDC client_credentials token endpoint\n  \
             FERRIS_CI_CLIENT_ID         OIDC client id (with FERRIS_CI_TOKEN_URL)\n  \
             FERRIS_CI_CLIENT_SECRET     OIDC client secret (with FERRIS_CI_TOKEN_URL)\n  \
             FERRIS_TOKEN                static bearer token (or FERRIS_TOKEN_FILE)\n  \
             MATTERMOST_API_BASE         Mattermost server URL or /api/v4 base (optional)\n  \
             MATTERMOST_BOT_TOKEN        Mattermost bot token (optional)\n  \
             MATTERMOST_CI_CHANNEL_ID    Mattermost CI channel id (optional)"
            .to_string();
    }
    format!(
        "ferris-runner {forge}: unprivileged {forge} CI adapter over FerrisBuild /api/sandboxes\n\n\
         ENV:\n  \
         FERRIS_API_URL          HTTP API of FerrisBuild (required)\n  \
         FERRIS_TOKEN            static bearer token (or FERRIS_TOKEN_FILE)\n  \
         FERRIS_CI_TOKEN_URL     OIDC client_credentials token endpoint\n  \
         FERRIS_CI_CLIENT_ID     OIDC client id (with FERRIS_CI_TOKEN_URL)\n  \
         FERRIS_CI_CLIENT_SECRET OIDC client secret (with FERRIS_CI_TOKEN_URL)\n  \
         FERRIS_MAX_RUNS         concurrent sandbox limit (default 4)"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;

    #[test]
    fn parse_matches_only_unprivileged_forge_adapters() {
        let args = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        for forge in FORGE_ADAPTERS {
            let input = args(&[forge, "--help"]);
            assert_eq!(
                parse(&input),
                Some(AdapterInvocation {
                    forge,
                    args: &input[1..],
                })
            );
        }
        for other in [
            "checkpoint",
            "resume",
            "prepare",
            "produce",
            "job-warm",
            "prefetch",
            "volume",
            "image",
            "get",
            "unknown",
        ] {
            assert_eq!(parse(&args(&[other])), None, "{other}");
        }
        assert_eq!(parse(&[]), None);
    }

    #[test]
    fn client_config_supports_bearer_token_file_oidc_and_open_modes() {
        let env_from = |pairs: &[(&str, &str)]| {
            let map: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            move |key: &str| map.get(key).cloned().filter(|v| !v.is_empty())
        };
        let no_files = |_: &Path| Err(std::io::Error::new(std::io::ErrorKind::NotFound, "missing"));

        let open = client_config_from(
            env_from(&[("FERRIS_API_URL", "https://rbe.example")]),
            no_files,
        )
        .unwrap();
        assert_eq!(open.api, "https://rbe.example");
        assert!(matches!(open.auth, Auth::None));
        assert_eq!(open.max_runs, 4);

        let bearer = client_config_from(
            env_from(&[
                ("FERRIS_API_URL", "https://rbe.example"),
                ("FERRIS_TOKEN", "tok-1"),
                ("FERRIS_MAX_RUNS", "8"),
            ]),
            no_files,
        )
        .unwrap();
        assert!(matches!(bearer.auth, Auth::Bearer(ref t) if t == "tok-1"));
        assert_eq!(bearer.max_runs, 8);
        assert!(SandboxClient::new(bearer).is_ok());

        let file_token = client_config_from(
            env_from(&[
                ("FERRIS_API_URL", "https://rbe.example"),
                ("FERRIS_TOKEN_FILE", "/run/secrets/token"),
            ]),
            |_| Ok("  tok-file\n".into()),
        )
        .unwrap();
        assert!(matches!(file_token.auth, Auth::Bearer(ref t) if t == "tok-file"));

        let oidc = client_config_from(
            env_from(&[
                ("FERRIS_API_URL", "https://rbe.example"),
                ("FERRIS_CI_TOKEN_URL", "https://auth.example/token"),
                ("FERRIS_CI_CLIENT_ID", "runner"),
                ("FERRIS_CI_CLIENT_SECRET", "sec"),
            ]),
            no_files,
        )
        .unwrap();
        assert!(matches!(
            oidc.auth,
            Auth::ClientCredentials {
                ref token_url,
                ref client_id,
                ref client_secret,
            } if token_url == "https://auth.example/token"
                && client_id == "runner"
                && client_secret == "sec"
        ));

        assert!(client_config_from(env_from(&[]), no_files).is_err());
        assert!(client_config_from(
            env_from(&[
                ("FERRIS_API_URL", "https://rbe.example"),
                ("FERRIS_MAX_RUNS", "0"),
            ]),
            no_files,
        )
        .is_err());
    }

    #[tokio::test]
    async fn radicle_subcommand_handles_help_and_rejects_unexpected_args() {
        let help = vec!["radicle".to_string(), "--help".to_string()];
        run(parse(&help).unwrap()).await.unwrap();

        let extra = vec!["radicle".to_string(), "--unexpected".to_string()];
        let err = run(parse(&extra).unwrap()).await.unwrap_err().to_string();
        assert!(err.contains("takes no arguments"), "{err}");
        assert!(err.contains("FERRIS_CI_POOL"), "{err}");

        let gitlab = vec!["gitlab".to_string()];
        let err = run(parse(&gitlab).unwrap()).await.unwrap_err().to_string();
        assert!(err.contains("not yet enabled"), "{err}");
    }
}
