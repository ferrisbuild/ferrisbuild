//! Runs on FerrisBuild's sandbox API (`bazel/rbe/docs/sandboxes.md`), backed by
//! the shared [`rbe_runner`] crate.

use rbe_runner::{ClientConfig, RunExecutor, SandboxClient};

use crate::config::Config;

pub use rbe_runner::{Outcome, Progress, Timeouts};

/// FerrisBuild's sandbox API client backed by [`RunExecutor`].
pub struct Client {
    executor: RunExecutor,
}

impl Client {
    /// Builds a [`Client`] from broker [`Config`].
    pub fn new(config: &Config) -> anyhow::Result<Self> {
        let mut client_config = ClientConfig::new(config.api.clone(), config.auth.clone());
        client_config.max_runs = config.max_runs;
        Ok(Self {
            executor: RunExecutor::new(SandboxClient::new(client_config)?),
        })
    }

    /// Wraps a preconfigured [`RunExecutor`].
    pub fn from_executor(executor: RunExecutor) -> Self {
        Self { executor }
    }

    pub(crate) fn executor(&self) -> &RunExecutor {
        &self.executor
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use rbe_runner::{Auth, CancelToken, FnObserver, Retry, RunSpec};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// A sandbox API that refuses the first `full` creations with `429` and
    /// reports each sandbox running on its first poll and succeeded on the
    /// next; it counts the sandboxes alive at once.
    struct FakeApi {
        full: AtomicUsize,
        created: AtomicUsize,
        alive: AtomicUsize,
        most_alive: AtomicUsize,
        refused: AtomicUsize,
        polled: std::sync::Mutex<std::collections::HashSet<String>>,
        /// What `GET /api/sandboxes?run_id=` answers.
        listed: std::sync::Mutex<String>,
        /// What every poll of a sandbox answers instead, and how many were
        /// deleted.
        stuck: std::sync::Mutex<Option<String>>,
        deleted: AtomicUsize,
        /// Whether every `POST` is answered `400`, and how many there were.
        refusing: std::sync::atomic::AtomicBool,
        posts: AtomicUsize,
        /// How many `GET` are still answered `502`.
        broken: AtomicUsize,
        /// How many `POST` still create their sandbox and drop the connection.
        dropped: AtomicUsize,
        /// Tokens `POST /token` handed out, named `t0`, `t1`...
        tokens: AtomicUsize,
        /// Tokens the API answers `401` to.
        revoked: std::sync::Mutex<std::collections::HashSet<String>>,
    }

    impl FakeApi {
        fn answer(&self, method: &str, path: &str, token: Option<&str>) -> (u16, String) {
            if path == "/token" {
                let n = self.tokens.fetch_add(1, Ordering::SeqCst);
                return (
                    200,
                    format!(r#"{{"access_token":"t{n}","expires_in":3600}}"#),
                );
            }
            if token.is_some_and(|token| self.revoked.lock().unwrap().contains(token)) {
                return (401, "{}".into());
            }
            if method == "GET" && take(&self.broken) {
                return (502, "no leader".into());
            }
            if method == "POST" {
                self.posts.fetch_add(1, Ordering::SeqCst);
                if self.refusing.load(Ordering::SeqCst) {
                    return (400, "no".into());
                }
                if self.full.load(Ordering::SeqCst) > 0 {
                    self.full.fetch_sub(1, Ordering::SeqCst);
                    self.refused.fetch_add(1, Ordering::SeqCst);
                    return (429, "8 sandboxes are running already".into());
                }
                let id = self.created.fetch_add(1, Ordering::SeqCst);
                let alive = self.alive.fetch_add(1, Ordering::SeqCst) + 1;
                self.most_alive.fetch_max(alive, Ordering::SeqCst);
                if take(&self.dropped) {
                    *self.listed.lock().unwrap() =
                        format!(r#"[{{"id":"s{id}","state":"pending"}}]"#);
                    return (0, String::new());
                }
                return (201, format!(r#"{{"id":"s{id}"}}"#));
            }
            if path.starts_with("/api/sandboxes?") {
                return (200, self.listed.lock().unwrap().clone());
            }
            if method == "DELETE" {
                self.deleted.fetch_add(1, Ordering::SeqCst);
                return (204, String::new());
            }
            if let Some(stuck) = self.stuck.lock().unwrap().clone() {
                return (200, stuck);
            }
            let id = path.trim_start_matches("/api/sandboxes/").to_string();
            if self.polled.lock().unwrap().insert(id) {
                return (200, r#"{"state":"running"}"#.into());
            }
            let _ = self
                .alive
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
            (200, r#"{"state":"succeeded"}"#.into())
        }
    }

    fn long() -> Timeouts {
        Timeouts {
            queue: Duration::from_secs(10),
            run: Duration::from_secs(10),
        }
    }

    /// Whether `left` was above zero; one less then.
    fn take(left: &AtomicUsize) -> bool {
        left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
    }

    async fn serve(full: usize) -> (String, Arc<FakeApi>) {
        serve_listing(full, "[]").await
    }

    async fn serve_listing(full: usize, listed: &str) -> (String, Arc<FakeApi>) {
        let api = Arc::new(FakeApi {
            full: AtomicUsize::new(full),
            created: AtomicUsize::new(0),
            alive: AtomicUsize::new(0),
            most_alive: AtomicUsize::new(0),
            refused: AtomicUsize::new(0),
            polled: Default::default(),
            listed: std::sync::Mutex::new(listed.to_string()),
            stuck: Default::default(),
            deleted: AtomicUsize::new(0),
            refusing: Default::default(),
            posts: AtomicUsize::new(0),
            broken: AtomicUsize::new(0),
            dropped: AtomicUsize::new(0),
            tokens: AtomicUsize::new(0),
            revoked: Default::default(),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let served = api.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let api = served.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let n = socket.read(&mut buf).await.unwrap();
                        request.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&request);
                        if let Some(end) = text.find("\r\n\r\n") {
                            let length = text[..end]
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("content-length:")
                                        .map(|v| v.trim().parse::<usize>().unwrap())
                                })
                                .unwrap_or(0);
                            if request.len() >= end + 4 + length || n == 0 {
                                break;
                            }
                        }
                        if n == 0 {
                            break;
                        }
                    }
                    let text = String::from_utf8_lossy(&request);
                    let mut first = text.lines().next().unwrap_or("").split(' ');
                    let (method, path) = (first.next().unwrap_or(""), first.next().unwrap_or(""));
                    let token = text.lines().find_map(|line| {
                        line.strip_prefix("authorization: Bearer ")
                            .or_else(|| line.strip_prefix("Authorization: Bearer "))
                    });
                    let (status, body) = api.answer(method, path, token);
                    if status == 0 {
                        return;
                    }
                    let response = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        (url, api)
    }

    fn spec(name: &str) -> RunSpec {
        RunSpec {
            name: name.into(),
            suffix: String::new(),
            job: "quality:build".into(),
            repo: "https://git.example.com/acme/monorepo".into(),
            git_ref: "e15f3d8".into(),
            git_url: None,
            command: vec!["true".into()],
            ttl_secs: None,
            pool: None,
            resources: None,
            env: BTreeMap::new(),
            secrets: BTreeMap::new(),
            retry: Retry::Never,
        }
    }

    impl Client {
        async fn run(&self, name: &str, timeout: Duration) -> Outcome {
            let timeouts = Timeouts {
                queue: timeout,
                run: timeout,
            };
            self.within(name, timeouts, &|_| {}).await
        }

        async fn within(
            &self,
            name: &str,
            timeouts: Timeouts,
            progress: &(dyn Fn(&Progress<'_>) + Send + Sync),
        ) -> Outcome {
            self.executor
                .run(
                    &spec(name),
                    timeouts,
                    CancelToken::new(),
                    &FnObserver(progress),
                )
                .await
                .outcome
        }
    }

    pub fn test_config(api: String, max_runs: usize) -> ClientConfig {
        let mut cfg = ClientConfig::new(api, Auth::None);
        cfg.max_runs = max_runs;
        cfg.full_backoff = (Duration::from_millis(10), Duration::from_millis(40));
        cfg.outage_backoff = (Duration::from_millis(5), Duration::from_millis(20));
        cfg.outage = Duration::from_millis(500);
        cfg.stopping = Duration::from_millis(100);
        cfg.poll = Duration::from_millis(10);
        cfg.attempt_waits = [Duration::from_millis(10); 2];
        cfg
    }

    pub fn client_with(config: ClientConfig) -> Client {
        Client {
            executor: RunExecutor::new(SandboxClient::new(config).unwrap()),
        }
    }

    pub fn client(api: String, max_runs: usize) -> Client {
        client_with(test_config(api, max_runs))
    }

    #[tokio::test]
    async fn a_run_an_earlier_process_started_is_followed_instead_of_started_again() {
        let (url, api) = serve_listing(
            0,
            r#"[{"id":"s-gone","state":"stopping"},{"id":"s-old","state":"ready"}]"#,
        )
        .await;
        let outcome = client(url, 1)
            .run("ci-z4B9-4429806-e15f3d8-check", Duration::from_secs(10))
            .await;
        assert_eq!(outcome, Outcome::Passed);
        assert_eq!(api.created.load(Ordering::SeqCst), 0);
        assert!(api.polled.lock().unwrap().contains("s-old"));
    }

    #[tokio::test]
    async fn every_new_state_of_a_run_is_reported_once() {
        let (url, _api) = serve(0).await;
        let seen = std::sync::Mutex::new(Vec::new());
        let outcome = client(url, 1)
            .within("check", long(), &|progress| {
                seen.lock()
                    .unwrap()
                    .push((progress.sandbox.to_string(), progress.state.to_string()))
            })
            .await;
        assert_eq!(outcome, Outcome::Passed);
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                ("s0".to_string(), "running".to_string()),
                ("s0".to_string(), "succeeded".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn of_several_sandboxes_the_one_that_has_not_ended_then_the_last_to_expire() {
        for (listed, followed) in [
            (
                r#"[{"id":"a","state":"stopping","expires_at":"2026-12-01T09:00:00Z"},{"id":"b","state":"ready","expires_at":"2026-12-01T08:00:00Z"}]"#,
                Some("b"),
            ),
            (
                r#"[{"id":"a","state":"stopping","expires_at":"2026-12-01T09:00:00Z"},{"id":"b","state":"failed","expires_at":"2026-12-01T08:00:00Z"}]"#,
                Some("a"),
            ),
            (r#"[{"id":"a","state":"stopping"}]"#, Some("a")),
            ("[]", None),
        ] {
            let (url, _) = serve_listing(0, listed).await;
            let existing = client(url, 1)
                .executor()
                .client()
                .existing("run")
                .await
                .unwrap();
            assert_eq!(existing.as_deref(), followed, "{listed}");
        }
    }

    #[tokio::test]
    async fn an_api_that_cannot_answer_for_a_while_does_not_end_the_run() {
        let (url, api) = serve(0).await;
        api.broken.store(3, Ordering::SeqCst);
        let outcome = client(url, 1).run("check", Duration::from_secs(10)).await;
        assert_eq!(outcome, Outcome::Passed);
        assert_eq!(api.broken.load(Ordering::SeqCst), 0);
        assert_eq!(api.created.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn an_api_that_stays_unable_to_answer_ends_the_run() {
        let (url, api) = serve(0).await;
        api.broken.store(usize::MAX, Ordering::SeqCst);
        let outcome = client(url, 1).run("check", Duration::from_secs(10)).await;
        assert!(
            matches!(&outcome, Outcome::Error(e) if e.contains("502")),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn a_creation_whose_answer_is_lost_is_followed_instead_of_sent_again() {
        let (url, api) = serve(0).await;
        api.dropped.store(1, Ordering::SeqCst);
        let outcome = client(url, 1)
            .run("ci-z4B9-4429806-e15f3d8-check", Duration::from_secs(10))
            .await;
        assert_eq!(outcome, Outcome::Passed);
        assert_eq!(api.created.load(Ordering::SeqCst), 1);
        assert!(api.polled.lock().unwrap().contains("s0"));
    }

    #[tokio::test]
    async fn a_request_the_api_refuses_ends_the_run_at_once() {
        let (url, api) = serve(0).await;
        api.refusing.store(true, Ordering::SeqCst);
        let outcome = client(url, 1).run("check", Duration::from_secs(10)).await;
        assert!(
            matches!(&outcome, Outcome::Error(e) if e.contains("400")),
            "{outcome:?}"
        );
        assert_eq!(api.posts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_full_quota_is_waited_out_longer_than_an_outage() {
        let (url, api) = serve(6).await;
        let mut cfg = test_config(url, 1);
        cfg.outage = Duration::from_millis(1);
        let outcome = client_with(cfg).run("check", Duration::from_secs(10)).await;
        assert_eq!(outcome, Outcome::Passed);
        assert_eq!(api.refused.load(Ordering::SeqCst), 6);
    }

    #[tokio::test]
    async fn a_run_nobody_started_is_created() {
        let (url, api) = serve(0).await;
        let outcome = client(url, 1)
            .run("ci-z4B9-4429806-e15f3d8-check", Duration::from_secs(10))
            .await;
        assert_eq!(outcome, Outcome::Passed);
        assert_eq!(api.created.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_full_quota_is_waited_out_instead_of_failing_the_run() {
        let (url, api) = serve(3).await;
        let outcome = client(url, 2).run("check", Duration::from_secs(10)).await;
        assert_eq!(outcome, Outcome::Passed);
        assert_eq!(api.refused.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_quota_still_full_at_the_deadline_fails_the_run() {
        let (url, _) = serve(usize::MAX).await;
        let outcome = client(url, 2)
            .run("check", Duration::from_millis(100))
            .await;
        assert!(
            matches!(&outcome, Outcome::Error(e) if e.contains("429")),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn a_run_that_waits_too_long_for_a_node_is_deleted_and_says_so() {
        let (url, api) = serve(0).await;
        *api.stuck.lock().unwrap() = Some(r#"{"state":"pending","reason":"Unschedulable"}"#.into());
        let timeouts = Timeouts {
            queue: Duration::from_millis(60),
            run: Duration::from_secs(10),
        };
        let outcome = client(url, 1).within("check", timeouts, &|_| {}).await;
        assert_eq!(
            outcome,
            Outcome::Error("waited 0 s for a node: Unschedulable".into())
        );
        assert_eq!(api.deleted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_run_that_runs_too_long_is_deleted_and_says_so() {
        let (url, api) = serve(0).await;
        *api.stuck.lock().unwrap() = Some(r#"{"state":"ready"}"#.into());
        let timeouts = Timeouts {
            queue: Duration::from_secs(10),
            run: Duration::from_millis(60),
        };
        let asked = Instant::now();
        let outcome = client(url, 1).within("check", timeouts, &|_| {}).await;
        assert_eq!(outcome, Outcome::Error("ran for more than 0 s".into()));
        assert!(asked.elapsed() < timeouts.queue, "its own deadline");
        assert_eq!(api.deleted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn the_wait_for_a_node_does_not_count_as_running() {
        let (url, api) = serve(0).await;
        *api.stuck.lock().unwrap() = Some(r#"{"state":"pending"}"#.into());
        let client = client(url, 1);
        let timeouts = Timeouts {
            queue: Duration::from_secs(10),
            run: Duration::from_millis(400),
        };
        let run = client.within("check", timeouts, &|_| {});
        let unstick = async {
            tokio::time::sleep(Duration::from_millis(700)).await;
            *api.stuck.lock().unwrap() = None;
        };
        let (outcome, ()) = tokio::join!(run, unstick);
        assert_eq!(outcome, Outcome::Passed);
    }

    #[tokio::test]
    async fn the_broker_keeps_at_most_its_runs_at_once() {
        let (url, api) = serve(0).await;
        let client = client(url, 2);
        let runs = (0..5).map(|_| client.run("check", Duration::from_secs(10)));
        let outcomes = futures::future::join_all(runs).await;
        assert!(
            outcomes.iter().all(|o| *o == Outcome::Passed),
            "{outcomes:?}"
        );
        assert_eq!(api.created.load(Ordering::SeqCst), 5);
        assert_eq!(api.most_alive.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_token_the_api_refuses_is_renewed_and_the_request_sent_again() {
        let (url, api) = serve(0).await;
        api.revoked.lock().unwrap().insert("t0".into());
        let mut cfg = test_config(url.clone(), 1);
        cfg.auth = Auth::ClientCredentials {
            token_url: format!("{url}/token"),
            client_id: "ferris-ci".into(),
            client_secret: "secret".into(),
        };
        let outcome = client_with(cfg)
            .run("ci-z4B9-4429806-e15f3d8-check", Duration::from_secs(10))
            .await;
        assert_eq!(outcome, Outcome::Passed);
        assert_eq!(
            api.tokens.load(Ordering::SeqCst),
            2,
            "one renewal, then cached"
        );
    }
}
