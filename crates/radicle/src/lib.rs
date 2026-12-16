//! Unprivileged Radicle CI broker over FerrisBuild's `/api/sandboxes` API
//! ([`rbe_runner`]).
//!
//! Runs beside a Radicle CI node and subscribes to the node's events on its
//! control socket. When the node fetches a new revision of a patch of a
//! configured repository, it runs each of the repository's jobs as a FerrisBuild
//! sandbox run on the revision's head, fetched from the node's git-daemon,
//! waits for them and comments the outcome on that revision with the node's
//! identity (`rad patch comment`).
//!
//! Jobs come from the JSON file `FERRIS_CI_JOBS` ([`config::Repo`]).
//!
//! Every time it subscribes, at start and when the node restarts, it also
//! goes through the open patches of each repository: a revision fetched
//! while it was down, or whose runs it was waiting for when it stopped, gets
//! its report then, every patch at once, as [`rbe_runner::SandboxClient`]
//! already caps the runs in flight. A run it had started is followed, not
//! started again ([`run`]), and a revision that already has its report is
//! left alone ([`patch::reported`]).
//!
//! A delegate's `/retry` on the revision under CI runs its jobs again
//! ([`retry`]).
//!
//! With the `MATTERMOST_*` settings it also keeps a post per patch in the CI
//! channel, edited live as each run moves ([`mattermost::Post`]).

pub mod board;
pub mod config;
pub mod events;
pub mod mattermost;
pub mod patch;
pub mod retry;
pub mod run;
pub mod sandbox;
pub mod seen;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tracing::{error, info, warn};

use crate::board::Board;
use crate::config::{Config, Job};
use crate::mattermost::{Mattermost, Post};
use crate::run::{Ended, Run};
use crate::sandbox::{Client, Outcome};
use crate::seen::Seen;

/// What every check shares: settings, the sandbox client, the revision heads
/// this process took on (given back when their comment fails, so the next
/// check of the patch comments them), this node's Node ID and the Mattermost
/// client.
pub struct Broker {
    config: Config,
    client: Client,
    seen: Mutex<Seen>,
    node: Option<String>,
    mattermost: Option<Arc<Mattermost>>,
    /// The heads whose jobs are running again, as `<rid>/<head>`.
    retrying: Mutex<HashSet<String>>,
}

/// The only retry of a head at a time, while it lives.
struct Retrying<'a> {
    heads: &'a Mutex<HashSet<String>>,
    head: String,
}

impl<'a> Retrying<'a> {
    /// `None` when `head` has one already.
    fn start(heads: &'a Mutex<HashSet<String>>, head: String) -> Option<Self> {
        let free = heads.lock().expect("retrying lock").insert(head.clone());
        free.then_some(Self { heads, head })
    }
}

impl Drop for Retrying<'_> {
    fn drop(&mut self) {
        self.heads.lock().expect("retrying lock").remove(&self.head);
    }
}

/// Loads [`Config`] from the environment and runs the Radicle CI broker loop.
pub async fn run() -> anyhow::Result<()> {
    let config = Config::from_env()?;
    run_with_config(config).await
}

/// Runs the Radicle CI broker loop with `config`.
pub async fn run_with_config(config: Config) -> anyhow::Result<()> {
    let broker = Arc::new(Broker::from_config(config).await?);
    broker.serve().await
}

/// This node's Node ID, or `None` when `rad` cannot say; without it every
/// open revision looks unreported, so a restart may comment one again.
async fn node_id(config: &Config) -> Option<String> {
    match patch::node_id(&config.rad).await {
        Ok(nid) => Some(nid),
        Err(e) => {
            warn!("{e:#}");
            None
        }
    }
}

impl Broker {
    /// Builds a [`Broker`] from `config`, probing the node's own identity via
    /// `rad self --nid`.
    pub async fn from_config(config: Config) -> anyhow::Result<Self> {
        let client = Client::new(&config)?;
        let node = node_id(&config).await;
        let mattermost = config
            .mattermost
            .clone()
            .map(Mattermost::new)
            .transpose()?
            .map(Arc::new);
        info!(
            "ferris-runner radicle: {} repositories, events from {}, pool {}, max_runs {}, Mattermost {}",
            config.repos.len(),
            config.socket.display(),
            config.pool.as_deref().unwrap_or("default"),
            config.max_runs,
            if mattermost.is_some() { "on" } else { "off" }
        );
        Ok(Self {
            config,
            client,
            seen: Mutex::new(Seen::new(seen::CAPACITY)),
            node,
            mattermost,
            retrying: Mutex::default(),
        })
    }

    /// Subscribes to the Radicle node's control socket and dispatches patch
    /// checks indefinitely, re-scanning open patches after every reconnection.
    pub async fn serve(self: Arc<Self>) -> anyhow::Result<()> {
        loop {
            let mut lines = match events::subscribe(&self.config.socket).await {
                Ok(lines) => lines,
                Err(e) => {
                    warn!("subscribing to {}: {e:#}", self.config.socket.display());
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            for rid in self.config.repos.keys() {
                let (broker, rid) = (self.clone(), rid.clone());
                tokio::spawn(async move {
                    let patches = match patch::list(&broker.config.rad, &rid).await {
                        Ok(patches) => patches,
                        Err(e) => return error!("{rid}: listing patches: {e:#}"),
                    };
                    for patch in patches {
                        let (broker, rid) = (broker.clone(), rid.clone());
                        tokio::spawn(async move {
                            if let Err(e) = broker.check(&rid, &patch).await {
                                error!("{rid} patch {patch}: {e:#}");
                            }
                        });
                    }
                });
            }
            while let Ok(Some(line)) = lines.next_line().await {
                for (rid, patch) in events::fetched_patches(&line) {
                    if !self.config.repos.contains_key(&rid) {
                        continue;
                    }
                    let broker = self.clone();
                    tokio::spawn(async move {
                        if let Err(e) = broker.check(&rid, &patch).await {
                            error!("{rid} patch {patch}: {e:#}");
                        }
                    });
                }
            }
            warn!("the node closed its event stream, subscribing again");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Runs the jobs of `rid` on the newest revision of `patch`, once per
    /// revision head, and comments their outcome on it, unless it is
    /// already there; then the `/retry` comments on it. The patch's
    /// Mattermost post follows the runs live.
    pub async fn check(&self, rid: &str, patch: &str) -> anyhow::Result<()> {
        let config = &self.config;
        let repo = &config.repos[rid];
        let shown = patch::show(&config.rad, rid, patch).await?;
        let Some(revision) = patch::revision_to_check(&shown) else {
            return Ok(());
        };
        let key = format!("{rid}/{}/{}", revision.id, revision.head);
        let reported = self
            .node
            .as_deref()
            .is_some_and(|node| patch::reported(&shown, &revision, node));
        if reported || !self.seen.lock().expect("seen lock").take(&key) {
            return self.retries(rid, patch, &shown, &revision, reported).await;
        }
        let jobs: Vec<&Job> = repo.jobs.iter().collect();
        let header = patch::report_header(&revision.head);
        let commented = self
            .run_jobs(rid, patch, &shown, &revision, &jobs, &header, None)
            .await;
        if commented.is_err() {
            self.seen.lock().expect("seen lock").release(&key);
        }
        commented
    }

    /// Runs `jobs` on `revision` and comments their outcome under `header`;
    /// `retry` is the comment that asked for them again.
    #[allow(clippy::too_many_arguments)]
    async fn run_jobs(
        &self,
        rid: &str,
        patch: &str,
        shown: &serde_json::Value,
        revision: &patch::Revision,
        jobs: &[&Job],
        header: &str,
        retry: Option<&str>,
    ) -> anyhow::Result<()> {
        let config = &self.config;
        let repo = &config.repos[rid];
        info!(
            "{rid} patch {patch}: revision {} at {}{}",
            revision.id,
            revision.head,
            retry.map_or(String::new(), |id| format!(", asked again by {id}"))
        );
        let post = self.open_post(rid, patch, shown, revision, jobs).await;
        let runs = jobs.iter().map(|job| {
            let mut request = Run::with_pool(
                repo,
                job,
                config.pool.as_deref(),
                rid,
                patch,
                &revision.head,
                config.timeouts.run,
            );
            if let Some(id) = retry {
                request = request.again(id);
            }
            let post = post.as_ref();
            async move {
                let ended = self
                    .client
                    .run_observed(&request, config.timeouts, &|progress| {
                        if let Some(post) = post {
                            post.progress(&job.name, progress);
                        }
                    })
                    .await;
                (*job, ended)
            }
        });
        let outcomes = futures::future::join_all(runs).await;
        for (job, ended) in &outcomes {
            match &ended.outcome {
                Outcome::Passed => info!("{rid} {}: {} passed", revision.head, job.name),
                other => warn!("{rid} {}: {} {other:?}", revision.head, job.name),
            }
        }
        let message = patch::report_under(header, &outcomes);
        let commented = patch::comment(&config.rad, rid, &revision.id, &message).await;
        if let Some(post) = post {
            let ended: Vec<(String, String, Ended)> = outcomes
                .iter()
                .map(|(job, ended)| (job.name.clone(), job.job.clone(), ended.clone()))
                .collect();
            post.finish(&revision.head, &ended).await;
        }
        commented
    }

    /// Answers the `/retry` comments of `revision`'s delegates, each once:
    /// with the report of the jobs it starts, or with why it starts none.
    /// `reported` is whether the revision has its initial report.
    async fn retries(
        &self,
        rid: &str,
        patch: &str,
        shown: &serde_json::Value,
        revision: &patch::Revision,
        reported: bool,
    ) -> anyhow::Result<()> {
        let Some(node) = self.node.as_deref() else {
            return Ok(());
        };
        let discussion = &shown["revisions"][&revision.id]["discussion"];
        let requests = retry::requests(discussion, node);
        if requests.is_empty() {
            return Ok(());
        }
        let delegates = patch::delegates(&self.config.rad, rid).await?;
        let (allowed, others) = retry::of_delegates(requests, &delegates);
        for request in others {
            info!(
                "{rid} patch {patch}: {} of {}, not a delegate: left alone",
                request.id, request.author
            );
        }
        let answers = allowed.iter().map(|request| async move {
            let key = format!("{rid}/{}/{}", revision.id, request.id);
            if !self.seen.lock().expect("seen lock").take(&key) {
                return Ok(());
            }
            let answered = self
                .answer(rid, patch, shown, revision, reported, node, request)
                .await;
            if answered.is_err() {
                self.seen.lock().expect("seen lock").release(&key);
            }
            answered
        });
        futures::future::join_all(answers)
            .await
            .into_iter()
            .collect::<anyhow::Result<()>>()
    }

    #[allow(clippy::too_many_arguments)]
    async fn answer(
        &self,
        rid: &str,
        patch: &str,
        shown: &serde_json::Value,
        revision: &patch::Revision,
        reported: bool,
        node: &str,
        request: &retry::Request,
    ) -> anyhow::Result<()> {
        let config = &self.config;
        let repo = &config.repos[rid];
        let discussion = &shown["revisions"][&revision.id]["discussion"];
        let header = retry::header(&request.id, &revision.head);
        let retrying = Retrying::start(&self.retrying, format!("{rid}/{}", revision.head));
        let not_passed = retry::not_passed(discussion, &revision.head, node, &repo.jobs);
        match retry::jobs_for(
            request,
            reported,
            retrying.is_none(),
            &repo.jobs,
            not_passed,
        ) {
            Ok(jobs) => {
                self.run_jobs(
                    rid,
                    patch,
                    shown,
                    revision,
                    &jobs,
                    &header,
                    Some(&request.id),
                )
                .await
            }
            Err(why) => {
                drop(retrying);
                let message = format!("{header}\n\nNot started: {why}");
                patch::comment(&config.rad, rid, &revision.id, &message).await
            }
        }
    }

    /// The patch's Mattermost post with `jobs` of this revision queued, or
    /// `None` without Mattermost or when the post cannot be made: the runs
    /// and the patch comment go on regardless.
    async fn open_post(
        &self,
        rid: &str,
        patch: &str,
        shown: &serde_json::Value,
        revision: &patch::Revision,
        jobs: &[&Job],
    ) -> Option<Post> {
        let mattermost = self.mattermost.clone()?;
        let repo = &self.config.repos[rid];
        let board = Board {
            group: board::group(rid, patch),
            rid: rid.to_string(),
            repo: repo.name.clone().unwrap_or_else(|| rid.to_string()),
            patch: patch.to_string(),
            title: shown["title"].as_str().unwrap_or_default().to_string(),
            author: shown["author"]["id"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            ..Default::default()
        };
        let jobs: Vec<(String, String)> = jobs
            .iter()
            .map(|job| (job.name.clone(), job.job.clone()))
            .collect();
        match Post::open(mattermost, board, &revision.id, &revision.head, &jobs).await {
            Ok(post) => Some(post),
            Err(e) => {
                warn!("{rid} patch {patch}: Mattermost post: {e:#}");
                None
            }
        }
    }
}

#[cfg(test)]
mod dependency_tests {
    #[test]
    fn radicle_has_no_privileged_or_criu_dependencies() {
        let graph_path = std::env::var("RADICLE_DEPS_GRAPH")
            .expect("RADICLE_DEPS_GRAPH must be injected by Bazel");
        let graph = std::fs::read_to_string(&graph_path)
            .unwrap_or_else(|e| panic!("reading {graph_path}: {e}"));
        assert!(
            !graph.trim().is_empty(),
            "RADICLE_DEPS_GRAPH at {graph_path} must not be empty"
        );
        let forbidden_transitive = [
            "criu",
            "bubblewrap",
            "//crates/kube",
            "//crates/storage",
            "//crates/sandbox",
            "//crates/server",
            "//crates/worker",
            "rbe_crates__nix",
            "dm-thin",
            "nbd",
        ];
        for line in graph.lines() {
            let trimmed = line.trim();
            for forbidden in forbidden_transitive {
                assert!(
                    !trimmed.contains(forbidden),
                    "crates/radicle transitively pulled forbidden privileged/server dependency `{forbidden}` via `{trimmed}`"
                );
            }
        }

        let build_path = std::env::var("RADICLE_BUILD_FILE")
            .expect("RADICLE_BUILD_FILE must be injected by Bazel");
        let build_text = std::fs::read_to_string(&build_path)
            .unwrap_or_else(|e| panic!("reading {build_path}: {e}"));
        let forbidden_direct = [
            "@rbe_crates//:libc",
            "@rbe_crates//:nix",
            "@criu",
            "//crates/kube",
            "//crates/storage",
            "//crates/sandbox",
            "//crates/server",
            "//crates/worker",
        ];
        for forbidden in forbidden_direct {
            assert!(
                !build_text.contains(forbidden),
                "crates/radicle/BUILD.bazel directly depends on forbidden target `{forbidden}`"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    use axum::extract::{Path as AxumPath, State};
    use axum::http::StatusCode;
    use axum::routing::get;
    use axum::{Json, Router};
    use rbe_runner::{Auth, RunExecutor, SandboxClient, Timeouts};
    use serde_json::{json, Value};

    use crate::config::Repo;

    #[test]
    fn a_head_has_one_retry_at_a_time() {
        let heads = Mutex::default();
        let first = Retrying::start(&heads, "rid/head".into());
        assert!(first.is_some());
        assert!(Retrying::start(&heads, "rid/head".into()).is_none());
        assert!(Retrying::start(&heads, "rid/other".into()).is_some());
        drop(first);
        assert!(Retrying::start(&heads, "rid/head".into()).is_some());
    }

    #[tokio::test]
    async fn broker_checks_patch_with_ephemeral_pool_and_posts_comment() {
        let dir = tempfile::tempdir().unwrap();
        let comments_file = dir.path().join("comments.txt");
        let patch_file = dir.path().join("patch.json");
        let rad_script = dir.path().join("rad");

        let patch_json = json!({
            "title": "feat: radicle over runner",
            "author": {"id": "did:key:z6MkAuthor"},
            "state": {"status": "open"},
            "revisions": {
                "rev1234567": {
                    "oid": "0123456789abcdef0123456789abcdef01234567",
                    "discussion": {"comments": {}, "timeline": []}
                }
            },
            "timeline": ["rev1234567"]
        });
        std::fs::write(&patch_file, serde_json::to_vec(&patch_json).unwrap()).unwrap();

        let script = format!(
            "#!/bin/sh\n\
             set -eu\n\
             case \"$1 $2\" in\n\
               'self --nid') echo z6MkCiNode ;;\n\
               'cob show') cat '{}' ;;\n\
               'patch comment')\n\
                 shift 2\n\
                 rev=$1; shift\n\
                 msg=''\n\
                 while [ $# -gt 0 ]; do\n\
                   if [ \"$1\" = '--message' ]; then msg=$2; shift 2; else shift; fi\n\
                 done\n\
                 printf '%s\\n---\\n%s\\n' \"$rev\" \"$msg\" > '{}'\n\
                 ;;\n\
               *) exit 1 ;;\n\
             esac\n",
            patch_file.display(),
            comments_file.display()
        );
        std::fs::write(&rad_script, script).unwrap();
        let mut perms = std::fs::metadata(&rad_script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&rad_script, perms).unwrap();

        let created = Arc::new(Mutex::new(Vec::<Value>::new()));
        let app = Router::new()
            .route(
                "/api/sandboxes",
                get(|| async { Json(json!([])) }).post(
                    |State(created): State<Arc<Mutex<Vec<Value>>>>, Json(body): Json<Value>| async move {
                        let id = body["run_id"].as_str().unwrap().to_string();
                        created.lock().unwrap().push(body);
                        (StatusCode::CREATED, Json(json!({"id": id})))
                    },
                ),
            )
            .route(
                "/api/sandboxes/{id}",
                get(|AxumPath(id): AxumPath<String>| async move {
                    Json(json!({"id": id, "state": "succeeded", "cause": "command"}))
                }),
            )
            .with_state(created.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let rid = "rad:z4B9yQAAPALKvH4CQ7DiQbmbZXXqE";
        let mut repos = HashMap::new();
        repos.insert(
            rid.to_string(),
            Repo {
                name: Some("monorepo".into()),
                repo: "https://git.example.com/acme/monorepo".into(),
                git_url: "git://radicle-ci.radicle.svc.cluster.local/z4B9".into(),
                pool: None,
                jobs: vec![crate::run::tests::job("check")],
            },
        );
        let config = Config {
            socket: PathBuf::from("/nonexistent.sock"),
            rad: rad_script,
            api: api_url.clone(),
            auth: Auth::None,
            pool: Some("ephemeral".into()),
            repos,
            timeouts: Timeouts {
                queue: Duration::from_secs(10),
                run: Duration::from_secs(10),
            },
            max_runs: 2,
            mattermost: None,
        };
        let node = node_id(&config).await;
        assert_eq!(node.as_deref(), Some("z6MkCiNode"));
        let client_cfg = crate::sandbox::tests::test_config(api_url, 2);
        let broker = Broker {
            config,
            client: Client::from_executor(RunExecutor::new(
                SandboxClient::new(client_cfg).unwrap(),
            )),
            seen: Mutex::new(Seen::new(seen::CAPACITY)),
            node,
            mattermost: None,
            retrying: Mutex::default(),
        };

        broker.check(rid, "patch1234567").await.unwrap();
        broker.check(rid, "patch1234567").await.unwrap();

        let requests = created.lock().unwrap();
        assert_eq!(requests.len(), 1, "seen deduplicates second check");
        assert_eq!(requests[0]["pool"], "ephemeral");
        assert_eq!(
            requests[0]["git_url"],
            "git://radicle-ci.radicle.svc.cluster.local/z4B9"
        );
        assert_eq!(
            requests[0]["ref"],
            "0123456789abcdef0123456789abcdef01234567"
        );
        let posted = std::fs::read_to_string(&comments_file).unwrap();
        assert!(
            posted.starts_with("rev1234567\n---\nferris ci · `0123456`"),
            "{posted}"
        );
        assert!(posted.contains("- ✅ check (quality:build)"), "{posted}");
    }
}
