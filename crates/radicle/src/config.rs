//! Settings, from the environment, and the jobs file.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use rbe_runner::{Auth, Retry, RunResources, Timeouts};
use serde::Deserialize;

/// A repository the broker runs CI for, keyed by its RID in the jobs file.
#[derive(Debug, Clone, Deserialize)]
pub struct Repo {
    /// The name the Mattermost post shows; the RID when unset.
    #[serde(default)]
    pub name: Option<String>,
    /// The repository as CI names it (`CI_PROJECT_URL`): picks the warm
    /// profile the runs start from.
    pub repo: String,
    /// Where the runs fetch the revision from: the node's git-daemon.
    pub git_url: String,
    /// Optional sandbox pool overriding the broker default for this repository.
    #[serde(default)]
    pub pool: Option<String>,
    pub jobs: Vec<Job>,
}

/// One run per revision: a sandbox of the CI job `job` that execs `command`.
#[derive(Debug, Clone, Deserialize)]
pub struct Job {
    /// The name the report shows.
    pub name: String,
    /// The CI job whose warm image the run starts from (`quality:build`).
    pub job: String,
    pub command: Vec<String>,
    #[serde(default)]
    pub ttl_secs: Option<u64>,
    /// Optional sandbox pool overriding the repository and broker defaults.
    #[serde(default)]
    pub pool: Option<String>,
    /// Optional CPU and memory requests bounded by the selected sandbox pool.
    #[serde(default)]
    pub resources: Option<RunResources>,
    /// Which runs that the cluster interrupts start again.
    #[serde(default)]
    pub retry: Retry,
}

/// Where the Mattermost posts go: the bot and the CI channel.
#[derive(Clone)]
pub struct MattermostSettings {
    /// `<server>/api/v4`.
    pub base: String,
    pub token: String,
    pub channel: String,
}

impl fmt::Debug for MattermostSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MattermostSettings")
            .field("base", &self.base)
            .field("token", &"[REDACTED]")
            .field("channel", &self.channel)
            .finish()
    }
}

/// Broker configuration loaded from environment variables and the jobs file.
#[derive(Debug)]
pub struct Config {
    /// The node's control socket.
    pub socket: PathBuf,
    /// The `rad` executable, run with the node's `RAD_HOME`.
    pub rad: PathBuf,
    /// FerrisBuild's HTTP API.
    pub api: String,
    /// Authentication for FerrisBuild's `/api/sandboxes` HTTP API.
    pub auth: Auth,
    /// Default sandbox pool for runs when neither job nor repository specifies one.
    pub pool: Option<String>,
    pub repos: HashMap<String, Repo>,
    /// How long a run may wait and run before the broker deletes it.
    pub timeouts: Timeouts,
    /// How many runs the broker keeps at once: FerrisBuild's sandbox quota
    /// (`FERRIS_SANDBOX_MAX` / `FERRIS_SANDBOX_QUOTAS`) may also cap runs per
    /// owner or pool.
    pub max_runs: usize,
    /// `None` without `MATTERMOST_API_BASE`, `MATTERMOST_BOT_TOKEN` and
    /// `MATTERMOST_CI_CHANNEL_ID`: no posts, only the patch comment.
    pub mattermost: Option<MattermostSettings>,
}

impl Config {
    /// Loads broker settings from the process environment and the JSON file
    /// named by `FERRIS_CI_JOBS`.
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_env_with(
            |key| std::env::var(key).ok().filter(|v| !v.is_empty()),
            |path| std::fs::read(path),
        )
    }

    /// Loads broker settings using injectable environment and file readers.
    pub fn from_env_with(
        var: impl Fn(&str) -> Option<String>,
        read: impl Fn(&Path) -> std::io::Result<Vec<u8>>,
    ) -> anyhow::Result<Self> {
        let required = |key: &str| var(key).ok_or_else(|| anyhow::anyhow!("{key} is not set"));
        let seconds = |key: &str| -> anyhow::Result<Duration> {
            let given = var(key)
                .map(|v| {
                    v.parse::<u64>()
                        .with_context(|| format!("{key}={v:?} is not a non-negative integer"))
                })
                .transpose()?;
            Ok(Duration::from_secs(given.unwrap_or(3600)))
        };
        let jobs = PathBuf::from(required("FERRIS_CI_JOBS")?);
        let jobs_bytes =
            read(&jobs).with_context(|| format!("reading FERRIS_CI_JOBS at {}", jobs.display()))?;
        let auth = if let Some(token_url) = var("FERRIS_CI_TOKEN_URL") {
            Auth::ClientCredentials {
                token_url,
                client_id: required("FERRIS_CI_CLIENT_ID")?,
                client_secret: required("FERRIS_CI_CLIENT_SECRET")?,
            }
        } else if let Some(token) = var("FERRIS_TOKEN") {
            Auth::Bearer(token)
        } else if let Some(path) = var("FERRIS_TOKEN_FILE") {
            let raw = read(Path::new(&path))
                .with_context(|| format!("reading FERRIS_TOKEN_FILE at {path}"))?;
            let token = String::from_utf8(raw)
                .with_context(|| format!("FERRIS_TOKEN_FILE at {path} is not valid UTF-8"))?
                .trim()
                .to_string();
            anyhow::ensure!(!token.is_empty(), "FERRIS_TOKEN_FILE at {path} is empty");
            Auth::Bearer(token)
        } else {
            Auth::None
        };
        let pool = var("FERRIS_CI_POOL")
            .or_else(|| var("FERRIS_POOL"))
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty());
        let max_runs = match var("FERRIS_CI_MAX_RUNS").or_else(|| var("FERRIS_MAX_RUNS")) {
            Some(raw) => {
                let parsed: usize = raw.parse().with_context(|| {
                    format!("FERRIS_CI_MAX_RUNS/FERRIS_MAX_RUNS={raw:?} is not a positive integer")
                })?;
                anyhow::ensure!(parsed >= 1, "max_runs must be at least 1");
                parsed
            }
            None => 2,
        };
        Ok(Self {
            socket: PathBuf::from(
                var("FERRIS_CI_SOCKET")
                    .unwrap_or_else(|| "/root/.radicle/node/control.sock".into()),
            ),
            rad: PathBuf::from(var("FERRIS_CI_RAD").unwrap_or_else(|| "rad".into())),
            api: required("FERRIS_API_URL")?
                .trim_end_matches('/')
                .to_string(),
            auth,
            pool,
            repos: parse_jobs(&jobs_bytes)?,
            timeouts: Timeouts {
                queue: seconds("FERRIS_CI_QUEUE_TIMEOUT_SECS")?,
                run: seconds("FERRIS_CI_RUN_TIMEOUT_SECS")?,
            },
            max_runs,
            mattermost: match (
                var("MATTERMOST_API_BASE"),
                var("MATTERMOST_BOT_TOKEN"),
                var("MATTERMOST_CI_CHANNEL_ID"),
            ) {
                (Some(base), Some(token), Some(channel)) => Some(MattermostSettings {
                    base: api_base(&base),
                    token,
                    channel,
                }),
                _ => None,
            },
        })
    }
}

/// A Mattermost server URL or API base, as `<server>/api/v4`.
pub fn api_base(url: &str) -> String {
    let base = url.trim_end_matches('/');
    if base.ends_with("/api/v4") {
        base.to_string()
    } else {
        format!("{base}/api/v4")
    }
}

/// The jobs file: `{"<rid>": {"repo", "git_url", "pool"?, "jobs": [...]}}`.
pub fn parse_jobs(bytes: &[u8]) -> anyhow::Result<HashMap<String, Repo>> {
    let repos: HashMap<String, Repo> = serde_json::from_slice(bytes)?;
    for (rid, repo) in &repos {
        anyhow::ensure!(rid.starts_with("rad:"), "{rid} is not a RID");
        anyhow::ensure!(!repo.jobs.is_empty(), "{rid} has no jobs");
        if let Some(pool) = &repo.pool {
            anyhow::ensure!(!pool.trim().is_empty(), "{rid}: empty pool");
        }
        for job in &repo.jobs {
            anyhow::ensure!(!job.command.is_empty(), "{rid} {}: empty command", job.name);
            if let Some(pool) = &job.pool {
                anyhow::ensure!(!pool.trim().is_empty(), "{rid} {}: empty pool", job.name);
            }
        }
    }
    Ok(repos)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_JOBS: &[u8] = br#"{"rad:z4B9yQAAPALKvH4CQ7DiQbmbZXXqE": {
        "repo": "https://git.example.com/acme/monorepo",
        "git_url": "git://radicle-ci.radicle.svc.cluster.local/z4B9yQAAPALKvH4CQ7DiQbmbZXXqE",
        "jobs": [{"name": "check", "job": "quality:build", "command": ["git", "log", "-1"]}]
    }}"#;

    fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |key: &str| map.get(key).cloned().filter(|v| !v.is_empty())
    }

    #[test]
    fn a_mattermost_url_becomes_its_api_base() {
        assert_eq!(
            api_base("https://chat.example/"),
            "https://chat.example/api/v4"
        );
        assert_eq!(
            api_base("https://chat.example/api/v4"),
            "https://chat.example/api/v4"
        );
    }

    #[test]
    fn mattermost_settings_debug_redacts_token() {
        let settings = MattermostSettings {
            base: "https://chat.example/api/v4".into(),
            token: "super-secret-bot-token".into(),
            channel: "chan-1".into(),
        };
        let rendered = format!("{settings:?}");
        assert!(!rendered.contains("super-secret-bot-token"));
        assert!(rendered.contains("[REDACTED]"));
    }

    #[test]
    fn the_jobs_file_names_each_repository_by_its_rid() {
        let repos = parse_jobs(SAMPLE_JOBS).unwrap();
        let repo = &repos["rad:z4B9yQAAPALKvH4CQ7DiQbmbZXXqE"];
        assert_eq!(repo.jobs[0].job, "quality:build");
        assert_eq!(repo.jobs[0].ttl_secs, None);
        assert_eq!(repo.pool, None);
        assert_eq!(repo.jobs[0].pool, None);
        assert_eq!(repo.jobs[0].resources, None);
        assert!(parse_jobs(br#"{"z4B9": {"repo": "r", "git_url": "g", "jobs": [{"name": "a", "job": "b", "command": ["c"]}]}}"#).is_err());
        assert!(parse_jobs(br#"{"rad:z4B9": {"repo": "r", "git_url": "g", "jobs": []}}"#).is_err());
        assert!(parse_jobs(br#"{"rad:z4B9": {"repo": "r", "git_url": "g", "jobs": [{"name": "a", "job": "b", "command": []}]}}"#).is_err());
        assert!(parse_jobs(br#"{"rad:z4B9": {"repo": "r", "git_url": "g", "pool": "  ", "jobs": [{"name": "a", "job": "b", "command": ["c"]}]}}"#).is_err());
        assert!(parse_jobs(br#"{"rad:z4B9": {"repo": "r", "git_url": "g", "jobs": [{"name": "a", "job": "b", "pool": "", "command": ["c"]}]}}"#).is_err());
    }

    #[test]
    fn the_jobs_file_parses_pool_and_resources() {
        let repos = parse_jobs(
            br#"{"rad:z4B9yQAAPALKvH4CQ7DiQbmbZXXqE": {
                "repo": "https://git.example.com/acme/monorepo",
                "git_url": "git://radicle-ci.radicle.svc.cluster.local/z4B9",
                "pool": "ephemeral",
                "jobs": [{
                    "name": "build",
                    "job": "quality:build",
                    "pool": "ephemeral-large",
                    "resources": {"cpu": "4", "memory": "12Gi"},
                    "command": ["bazel", "build", "//..."]
                }]
            }}"#,
        )
        .unwrap();
        let repo = &repos["rad:z4B9yQAAPALKvH4CQ7DiQbmbZXXqE"];
        assert_eq!(repo.pool.as_deref(), Some("ephemeral"));
        assert_eq!(repo.jobs[0].pool.as_deref(), Some("ephemeral-large"));
        assert_eq!(
            repo.jobs[0].resources,
            Some(RunResources {
                cpu: Some("4".into()),
                memory: Some("12Gi".into()),
            })
        );
    }

    #[test]
    fn config_reads_auth_pool_and_max_runs_from_env() {
        let read_files = |path: &Path| {
            if path == Path::new("/etc/jobs.json") {
                Ok(SAMPLE_JOBS.to_vec())
            } else if path == Path::new("/run/secrets/token") {
                Ok(b"  file-token\n".to_vec())
            } else {
                Err(std::io::Error::new(std::io::ErrorKind::NotFound, "missing"))
            }
        };

        let oidc = Config::from_env_with(
            env_from(&[
                ("FERRIS_API_URL", "https://rbe.example/"),
                ("FERRIS_CI_JOBS", "/etc/jobs.json"),
                ("FERRIS_CI_TOKEN_URL", "https://auth.example/token"),
                ("FERRIS_CI_CLIENT_ID", "ferris-ci"),
                ("FERRIS_CI_CLIENT_SECRET", "sec"),
                ("FERRIS_CI_POOL", "ephemeral"),
                ("FERRIS_CI_MAX_RUNS", "4"),
            ]),
            read_files,
        )
        .unwrap();
        assert_eq!(oidc.api, "https://rbe.example");
        assert_eq!(oidc.pool.as_deref(), Some("ephemeral"));
        assert_eq!(oidc.max_runs, 4);
        assert!(matches!(
            oidc.auth,
            Auth::ClientCredentials {
                ref token_url,
                ref client_id,
                ref client_secret,
            } if token_url == "https://auth.example/token"
                && client_id == "ferris-ci"
                && client_secret == "sec"
        ));

        let bearer = Config::from_env_with(
            env_from(&[
                ("FERRIS_API_URL", "https://rbe.example"),
                ("FERRIS_CI_JOBS", "/etc/jobs.json"),
                ("FERRIS_TOKEN", "static-tok"),
                ("FERRIS_POOL", "ephemeral"),
                ("FERRIS_MAX_RUNS", "6"),
            ]),
            read_files,
        )
        .unwrap();
        assert!(matches!(bearer.auth, Auth::Bearer(ref t) if t == "static-tok"));
        assert_eq!(bearer.pool.as_deref(), Some("ephemeral"));
        assert_eq!(bearer.max_runs, 6);

        let token_file = Config::from_env_with(
            env_from(&[
                ("FERRIS_API_URL", "https://rbe.example"),
                ("FERRIS_CI_JOBS", "/etc/jobs.json"),
                ("FERRIS_TOKEN_FILE", "/run/secrets/token"),
            ]),
            read_files,
        )
        .unwrap();
        assert!(matches!(token_file.auth, Auth::Bearer(ref t) if t == "file-token"));
        assert_eq!(token_file.pool, None);
        assert_eq!(token_file.max_runs, 2);

        assert!(Config::from_env_with(
            env_from(&[
                ("FERRIS_API_URL", "https://rbe.example"),
                ("FERRIS_CI_JOBS", "/etc/jobs.json"),
                ("FERRIS_CI_MAX_RUNS", "0"),
            ]),
            read_files,
        )
        .is_err());
    }
}
