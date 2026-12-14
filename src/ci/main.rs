//! `ferris-ci`: transitional entrypoint delegating to [`rbe_radicle`] while
//! deployments migrate to `ferris-runner radicle`.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    rbe_radicle::run().await
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;
    use std::time::Duration;

    use rbe_radicle::config::Config;
    use rbe_radicle::run::Run;
    use rbe_runner::Auth;

    #[test]
    fn ci_shim_accepts_legacy_env_and_builds_radicle_run_request() {
        let jobs = br#"{"rad:z4B9yQAAPALKvH4CQ7DiQbmbZXXqE": {
            "repo": "https://git.example.com/acme/monorepo",
            "git_url": "git://radicle-ci.radicle.svc.cluster.local/z4B9",
            "jobs": [{"name": "check", "job": "quality:build", "command": ["git", "log", "-1"]}]
        }}"#;
        let env: HashMap<&str, &str> = [
            ("FERRIS_API_URL", "https://rbe.example"),
            ("FERRIS_CI_JOBS", "/etc/ferris-ci/jobs.json"),
            ("FERRIS_CI_TOKEN_URL", "https://auth.example/token"),
            ("FERRIS_CI_CLIENT_ID", "ferris-ci"),
            ("FERRIS_CI_CLIENT_SECRET", "secret"),
            ("FERRIS_CI_POOL", "ephemeral"),
        ]
        .into_iter()
        .collect();
        let config = Config::from_env_with(
            |key| env.get(key).map(|value| (*value).to_string()),
            |path: &Path| {
                assert_eq!(path, Path::new("/etc/ferris-ci/jobs.json"));
                Ok(jobs.to_vec())
            },
        )
        .unwrap();
        assert!(matches!(config.auth, Auth::ClientCredentials { .. }));
        assert_eq!(config.pool.as_deref(), Some("ephemeral"));

        let rid = "rad:z4B9yQAAPALKvH4CQ7DiQbmbZXXqE";
        let repo = &config.repos[rid];
        let request = Run::with_pool(
            repo,
            &repo.jobs[0],
            config.pool.as_deref(),
            rid,
            "4429806ad52f54f2af0b4a2518fc66aaab7f7e72",
            "e15f3d8defb5f1c94f34ae9be7de44b8623a0f06",
            Duration::from_secs(3600),
        )
        .request(1);
        assert_eq!(request["pool"], "ephemeral");
        assert_eq!(request["run_id"], "ci-z4B9yQ-4429806-e15f3d8-check");
    }
}
