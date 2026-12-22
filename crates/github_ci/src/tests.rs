use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine;
use chrono::{Duration as ChronoDuration, Utc};
use object_store::memory::InMemory;
use object_store::ObjectStore;
use serde_json::{json, Value};
use tower::ServiceExt;

use rbe_bes::config::BesConfig;
use rbe_bes::{
    native_ci_context, BesStorage, CiWebhookDelivery, GitHubResponse, GitHubStatusConfig,
    GitHubStatusDependencies, GitHubStatusService, GitHubTransport,
};
use rbe_core::github_oidc::{ForkPolicy, GitHubPrRole, GitHubRepoPolicy, NativeCiPolicy};
use rbe_core::native_ci_token::{NativeCiTokenClaims, NativeCiTokenKeys};
use rbe_core::principal::{IssuerKind, Principal, Role as PrincipalRole, WorkerPool};
use rbe_core::role::Role;
use rbe_core::tenant::{Membership, Tenant};
use rbe_metrics::Metrics;
use rbe_sandbox::sandbox::{SandboxPool, Sandboxes};
use rbe_sandbox_fake::{sandboxes_with_pools, Pods};

use crate::api::{router as ci_jobs_router, CiJobsApiState};
use crate::approval::{
    allows_auto_run, format_approval_external_id, ApprovalState, APPROVAL_ACTION_LABEL,
    APPROVAL_CHECK_RUN_NAME,
};
use crate::config::{parse_ci_yaml, parse_github_contents_response, MAX_CI_YAML_BYTES};
use crate::state::{context_hash, redact_ci_log, CiJobStatus, CiRun, MAX_CI_LOG_BYTES};
use crate::{NativeCiDependencies, NativeCiOrchestrator, NativeCiTokenAuthority};

const TEST_KEY: &str = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEAzuvhnSpbFsCGQW7YoPP/UZ9MDj7K4tYhnza4Xzqs/RpuThtC\nGULbWvGX1duOsW4o+mWr/W7i3Le+p8g3sEvx8W2FMQYKVJUUt18i8qv+pkuZ0Yk6\nallXlDLvDppRQuT/OD+QhKTeAvo5nYnmGlNYE7cG+sTHIROSJqyR812/bl9gSnrJ\nKnIvYdW1KZkWnkt5SlAqsgJD4dEKhiNnEy2L61yRp1MXfKzTcghGdHM9BicEuuqk\nDvicPER+t/TbeCIXpyAJjTq0MxuChTNtIDlR2Rs0ZWGJfJJI+KIMRkZnZ7Imvky4\nnoxXZXQO/TIKsKyx134AuS4hd6YhHLPoVwairQIDAQABAoIBAQDLLuJmsq2pJLlw\nTQkY2x7tpi9Hma8dmMiBD3lxwSsWibqgpbF9HqJIpgzDKYnvfk1suyNsg1LvCtqC\n5F6SlbBosnNkFRtVvOIPwbKOegdegcPz9f1PapVN58nIHA4JUtWuBPTC2yVJ5S1o\nHX2+gfJtwX5wBYPHXfFYWoIiZ/7Ov8LBfEq4oUJGY1HvO6Lxt1RnmeglaHBjt4sU\nfKYh7tV4vMu/Vtx5/DTn2gko3ZlgBpqSfzie/kyWw47SMgpO9lzZ/HQUwiqLpAqt\nPAbDUchb8w/GuDuRxAQySgkeIQMQxLi4LRWhIv2cloxaqQM49N7ZUuNk3qZAsaXU\n8BmeX0DhAoGBAOlEcv1yxk/4esPdmasQShYq9fWH0fiODnJtGhzQYg6VQ2Sbp4bj\njXHSl0O+SCCWVc7O1X0anlriOfh2HYO1cF5d+WlPsM9Hz0cNngGSvKKbp4GZjTaF\npCQaIQ/u60gU/QMCkmXVeVPvxqkG9FBnqSVsAeYYycuLfpVpHn1f1C61AoGBAOMW\nJ0DhKqVWV3v+YCZf91ysn7mqKx2ZSfXXM1PmwzvHlVVNkXo66VcATKi3ZAAWLwbb\nfa/m/JHW63QXIySI+VJVC0fOq08G0tg0nDoCMXLj1igN6Ky3sFAuWLbWADscVhkM\ndJGjTNXpnwaaXtFQduKYhHeOEJnauyEsuk3dPqcZAoGAM0PSzbaitMKUIGWcNwce\ncR7B7VMLJ0f5DtbBbWGymyfcpsi6mZ9632/7xGyWJ2tCsm+sZZErCig7u0oiFGcU\nqfiXLrjPz84lVKU+e3QHNulkd8wKR9g5CaIgcAL+/Fl4fWfcSrsOrg69JzqbCOyv\nNMU26Z27A5vFlwqCI+WimR0CgYA601VN0EZs2CYHf8jGiBubDTi/Lt7GZxwqrBmm\nxWOTy8racyKZaENj/zbcic1E3HpIK3mupIaO/P63bvryju0PL+qhKl9kNF9QFKjX\nuhO3MGActiWtAFSTIL5odp1OsrN2/6v+wi+4RjGk0z52uIJjhqDiG5IfWPMaz+xf\nGU4OmQKBgQDLSsYoFMrsTd5fmak2Y/8R/Q6MkE1Yf6HAJSK0j5eNglcGx1qg+wE4\nTQ96NZXOLfSqO2iQc81VBqORo5KICpfJBOqKHQKma730CLIZJh5NMSsXwP6WNfmC\nkKUyE0q8BILjt7yaJXHzlsHGYaMHU4HEVPUefAFF8/6A/9PVEboslg==\n-----END RSA PRIVATE KEY-----\n";

const RUNNER_IMAGE: &str = "ghcr.io/ferrisbuild/ci-runner@sha256:0123456789abcdef";

#[derive(Debug, Clone)]
struct RecordedCall {
    method: reqwest::Method,
    path: String,
    body: Option<Value>,
}

#[derive(Default)]
struct ScriptedGitHub {
    responses: Mutex<VecDeque<(reqwest::Method, String, GitHubResponse)>>,
    calls: Mutex<Vec<RecordedCall>>,
}

impl ScriptedGitHub {
    fn push(&self, method: reqwest::Method, path: impl Into<String>, status: u16, body: Value) {
        self.responses.lock().unwrap().push_back((
            method,
            path.into(),
            GitHubResponse {
                status,
                headers: BTreeMap::new(),
                body,
            },
        ));
    }

    fn calls(&self) -> Vec<RecordedCall> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl GitHubTransport for ScriptedGitHub {
    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        _token: &str,
        body: Option<Value>,
    ) -> anyhow::Result<GitHubResponse> {
        self.calls.lock().unwrap().push(RecordedCall {
            method: method.clone(),
            path: path.to_string(),
            body,
        });
        if method == reqwest::Method::GET && path == "/repos/acme/repo/installation" {
            return Ok(GitHubResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: json!({"id": 77}),
            });
        }
        if method == reqwest::Method::POST && path == "/app/installations/77/access_tokens" {
            return Ok(GitHubResponse {
                status: 201,
                headers: BTreeMap::new(),
                body: json!({
                    "token": "ghs_test_token",
                    "expires_at": (Utc::now() + ChronoDuration::hours(1)).to_rfc3339(),
                }),
            });
        }
        if method == reqwest::Method::GET && path.contains("/commits/") && path.ends_with("/status")
        {
            return Ok(GitHubResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: json!({"statuses": []}),
            });
        }
        if method == reqwest::Method::POST && path.contains("/statuses/") {
            return Ok(GitHubResponse {
                status: 201,
                headers: BTreeMap::new(),
                body: json!({}),
            });
        }
        let (expected_method, expected_path, response) = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| panic!("unexpected GitHub API call: {method} {path}"));
        assert_eq!(
            (method, path),
            (expected_method, expected_path.as_str()),
            "GitHub API request mismatch"
        );
        Ok(response)
    }
}

struct FakeTokens {
    keys: NativeCiTokenKeys,
    revoked: Mutex<Vec<String>>,
    active_jobs: AtomicUsize,
}

impl FakeTokens {
    fn new() -> Self {
        Self {
            keys: NativeCiTokenKeys::new([7u8; 32], None),
            revoked: Mutex::new(Vec::new()),
            active_jobs: AtomicUsize::new(0),
        }
    }

    fn revoked(&self) -> Vec<String> {
        self.revoked.lock().unwrap().clone()
    }
}

#[async_trait]
impl NativeCiTokenAuthority for FakeTokens {
    fn sign(&self, claims: &NativeCiTokenClaims) -> anyhow::Result<String> {
        self.keys.sign(claims).map_err(Into::into)
    }

    async fn revoke(&self, jti: &str, _exp: u64) -> anyhow::Result<()> {
        self.revoked.lock().unwrap().push(jti.to_string());
        Ok(())
    }

    async fn sweep_expired(&self, _now_unix: u64) -> usize {
        0
    }

    fn set_active_jobs(&self, count: usize) {
        self.active_jobs.store(count, Ordering::SeqCst);
    }
}

fn test_native_policy(fork_policy: ForkPolicy) -> NativeCiPolicy {
    NativeCiPolicy {
        enabled: true,
        pool: "oss-github-ci".to_string(),
        allowed_images: BTreeMap::from([("default".to_string(), RUNNER_IMAGE.to_string())]),
        default_image: "default".to_string(),
        max_concurrent_runs: 4,
        max_concurrent_jobs: 8,
        max_jobs_per_run: 16,
        max_job_timeout_secs: 1800,
        scheduling_timeout_secs: 300,
        fork_policy,
        allow_warm_main: false,
    }
}

fn test_repo_policy(fork_policy: ForkPolicy) -> GitHubRepoPolicy {
    GitHubRepoPolicy {
        tenant: "gh-acme-repo".to_string(),
        repository_id: "12345".to_string(),
        repository_owner_id: "67890".to_string(),
        default_branch: "main".to_string(),
        allow_release_tags: false,
        pr_role: GitHubPrRole::Developer,
        allowed_workflow_ref_prefixes: vec!["acme/repo/.github/workflows/ci.yml@".to_string()],
        disabled: false,
        max_cpu_minutes_per_day: None,
        max_cas_bytes: None,
        public_bes: true,
        allow_execute: false,
        allow_remote_downloader: true,
        allow_warm_runners: false,
        native_ci: Some(test_native_policy(fork_policy)),
    }
}

struct Harness {
    _temp: tempfile::TempDir,
    orchestrator: NativeCiOrchestrator,
    github_status: Arc<GitHubStatusService>,
    transport: Arc<ScriptedGitHub>,
    sandboxes: Arc<Sandboxes>,
    pods: Arc<Pods>,
    tokens: Arc<FakeTokens>,
    metrics: Arc<Metrics>,
    store: Arc<dyn ObjectStore>,
    disabled: Arc<AtomicBool>,
    _role_control: rbe_core::role::RoleControl,
}

async fn harness(fork_policy: ForkPolicy) -> Harness {
    let temp = tempfile::tempdir().unwrap();
    let bes_storage = BesStorage::new(BesConfig {
        data_dir: temp.path().join("bes"),
        ..Default::default()
    })
    .await
    .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let transport = Arc::new(ScriptedGitHub::default());
    let metrics = Arc::new(Metrics::new());
    let (control, role) = Role::new(true);
    let disabled = Arc::new(AtomicBool::new(false));
    let disabled_flag = disabled.clone();
    let github_status = Arc::new(GitHubStatusService::new(
        GitHubStatusConfig {
            enabled: true,
            app_id: Some("12345".to_string()),
            private_key: Some(TEST_KEY.as_bytes().to_vec()),
            webhook_secrets: vec![b"test-secret".to_vec()],
            webhook_hosts: Vec::new(),
            api_url: "https://api.github.test".to_string(),
            builds_url: "https://app.ferris.build/builds".to_string(),
        },
        bes_storage,
        transport.clone(),
        GitHubStatusDependencies {
            store: store.clone(),
            prefix: "prod/".to_string(),
            role: role.clone(),
            map_tenant: Arc::new(|_, _| Tenant::parse("gh-acme-repo")),
            disabled: Arc::new(move |_| disabled_flag.load(Ordering::Acquire)),
            metrics: metrics.clone(),
        },
    ));
    let mut pools = BTreeMap::new();
    pools.insert(
        "oss-github-ci".to_string(),
        SandboxPool {
            namespace: Some("ferris-oss-ci".to_string()),
            allowed_images: vec![RUNNER_IMAGE.to_string()],
            isolated_quota: Some(8),
            ..SandboxPool::default()
        },
    );
    let (sandboxes, pods) = sandboxes_with_pools(temp.path(), 8, true, pools).await;
    let sandboxes = Arc::new(sandboxes);
    let tokens = Arc::new(FakeTokens::new());
    let repo_policy = test_repo_policy(fork_policy);
    let native_policy = repo_policy.native_ci.clone().unwrap();
    let orchestrator = NativeCiOrchestrator::new(NativeCiDependencies {
        role,
        github_status: github_status.clone(),
        sandboxes: sandboxes.clone(),
        policy: Arc::new(move |tenant| {
            (tenant.as_str() == "gh-acme-repo")
                .then(|| (repo_policy.clone(), native_policy.clone()))
        }),
        tokens: tokens.clone(),
        metrics: metrics.clone(),
    });
    Harness {
        _temp: temp,
        orchestrator,
        github_status,
        transport,
        sandboxes,
        pods,
        tokens,
        metrics,
        store,
        disabled,
        _role_control: control,
    }
}

fn contents_file_json(yaml: &str) -> Value {
    let encoded = base64::engine::general_purpose::STANDARD.encode(yaml.as_bytes());
    json!({
        "type": "file",
        "encoding": "base64",
        "content": encoded,
    })
}

async fn enqueue_delivery(h: &Harness, delivery_id: &str, event_type: &str, payload: Value) {
    let delivery = CiWebhookDelivery {
        delivery_id: delivery_id.to_string(),
        tenant: "gh-acme-repo".to_string(),
        event_type: event_type.to_string(),
        signature: "sha256=00".to_string(),
        received_at: Utc::now(),
        processed_at: None,
        next_attempt_at: None,
        last_error: None,
        payload,
    };
    let path = h
        .github_status
        .ci_delivery_path("gh-acme-repo", delivery_id);
    h.orchestrator.write_json(&path, &delivery).await.unwrap();
}

#[test]
fn contents_api_and_ci_yaml_parser_enforce_linux_arm64_and_strict_bounds() {
    let policy = test_native_policy(ForkPolicy::TrustedOnly);

    assert_eq!(
        parse_github_contents_response(404, &json!({})).unwrap(),
        None
    );
    assert!(parse_github_contents_response(200, &json!([])).is_err());
    assert!(parse_github_contents_response(
        200,
        &json!({"type": "symlink", "encoding": "base64", "content": "YQ=="})
    )
    .is_err());
    assert!(parse_github_contents_response(
        200,
        &json!({"type": "file", "encoding": "base64", "content": ""})
    )
    .is_err());
    let huge = "a".repeat(MAX_CI_YAML_BYTES + 1);
    assert!(parse_github_contents_response(200, &contents_file_json(&huge)).is_err());

    let non_linux = r#"
version: 1
jobs:
  darwin:
    platform: macos
    steps:
      - name: test
        run: bazel test //...
"#;
    let err = parse_ci_yaml(non_linux, &policy).unwrap_err();
    assert!(err.message().contains("linux/arm64"), "{err}");
    assert!(err.message().chars().count() <= 140);

    let amd64 = r#"
version: 1
platform: linux/amd64
jobs:
  build:
    steps:
      - name: build
        run: bazel build //...
"#;
    assert!(parse_ci_yaml(amd64, &policy)
        .unwrap_err()
        .message()
        .contains("linux/arm64"));

    let unknown_field = r#"
version: 1
bogus_key: true
jobs:
  build:
    steps:
      - name: build
        run: bazel build //...
"#;
    assert!(parse_ci_yaml(unknown_field, &policy).is_err());

    let cycle = r#"
version: 1
jobs:
  a:
    needs: [b]
    steps:
      - name: a
        run: echo a
  b:
    needs: [a]
    steps:
      - name: b
        run: echo b
"#;
    assert!(parse_ci_yaml(cycle, &policy)
        .unwrap_err()
        .message()
        .contains("cycle"));

    let reserved_env = r#"
version: 1
jobs:
  a:
    env:
      FERRIS_CI_TOKEN: spoof
    steps:
      - name: a
        run: echo a
"#;
    assert!(parse_ci_yaml(reserved_env, &policy).is_err());

    let reserved_pr_number = r#"
version: 1
jobs:
  a:
    env:
      PR_NUMBER: "1"
    steps:
      - name: a
        run: echo a
"#;
    assert!(parse_ci_yaml(reserved_pr_number, &policy).is_err());

    let huge_step = format!(
        "version: 1\njobs:\n  big:\n    steps:\n      - name: s\n        run: {}\n",
        "x".repeat(33 * 1024)
    );
    assert!(parse_ci_yaml(&huge_step, &policy)
        .unwrap_err()
        .message()
        .contains("32 KiB"));

    let valid = r#"
version: 1
platform: linux/arm64
jobs:
  build:
    name: build (linux)
    steps:
      - name: build
        run: bazel build //...
  graph:
    needs: [build]
    on:
      push_default_branch: true
      pull_request: false
    graph_publish:
      - dir: .
        workspace: root
"#;
    let parsed = parse_ci_yaml(valid, &policy).unwrap();
    assert_eq!(parsed.jobs.len(), 2);
    assert_eq!(parsed.jobs_for_event(false).len(), 1);
    assert_eq!(parsed.jobs_for_event(true).len(), 2);
}

#[test]
fn fork_policy_trusted_only_ignores_author_association() {
    assert!(!allows_auto_run(
        ForkPolicy::TrustedOnly,
        Some("read"),
        Some("CONTRIBUTOR")
    ));
    assert!(!allows_auto_run(
        ForkPolicy::TrustedOnly,
        Some("triage"),
        Some("MEMBER")
    ));
    assert!(allows_auto_run(
        ForkPolicy::TrustedOnly,
        Some("write"),
        Some("NONE")
    ));
    assert!(allows_auto_run(
        ForkPolicy::TrustedOnly,
        Some("maintain"),
        None
    ));
    assert!(allows_auto_run(
        ForkPolicy::FirstTimeOnly,
        Some("read"),
        Some("CONTRIBUTOR")
    ));
    assert!(allows_auto_run(
        ForkPolicy::Always,
        None,
        Some("FIRST_TIMER")
    ));
}

#[tokio::test]
async fn push_config_error_and_404_noop() {
    let h = harness(ForkPolicy::TrustedOnly).await;
    let sha_404 = "1".repeat(40);
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha_404}"),
        404,
        json!({"message": "Not Found"}),
    );
    enqueue_delivery(
        &h,
        "push-404",
        "push",
        json!({
            "ref": "refs/heads/main",
            "deleted": false,
            "after": sha_404,
            "repository": {"full_name": "acme/repo", "id": 12345},
        }),
    )
    .await;
    h.orchestrator.tick_once().await.unwrap();
    assert!(h
        .transport
        .calls()
        .iter()
        .all(|c| !c.path.contains("/statuses/")));

    let sha_bad = "2".repeat(40);
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha_bad}"),
        200,
        contents_file_json("version: 1\njobs:\n  mac:\n    platform: darwin\n    steps:\n      - name: t\n        run: echo hi\n"),
    );
    enqueue_delivery(
        &h,
        "push-bad",
        "push",
        json!({
            "ref": "refs/heads/main",
            "deleted": false,
            "after": sha_bad,
            "repository": {"full_name": "acme/repo", "id": 12345},
        }),
    )
    .await;
    h.orchestrator.tick_once().await.unwrap();
    let status_calls: Vec<_> = h
        .transport
        .calls()
        .into_iter()
        .filter(|c| c.method == reqwest::Method::POST && c.path.contains("/statuses/"))
        .collect();
    assert_eq!(status_calls.len(), 1);
    let body = status_calls[0].body.as_ref().unwrap();
    assert_eq!(body["context"], "FerrisBuild / config");
    assert_eq!(body["state"], "error");
    assert!(body["description"]
        .as_str()
        .unwrap()
        .contains("linux/arm64"));
}

#[tokio::test]
async fn trusted_only_1click_approval_denies_non_write_without_touching_actions_and_is_idempotent()
{
    let h = harness(ForkPolicy::TrustedOnly).await;
    let sha = "a".repeat(40);
    let yaml = "version: 1\njobs:\n  build:\n    steps:\n      - name: build\n        run: bazel build //...\n";

    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha}"),
        200,
        contents_file_json(yaml),
    );
    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/collaborators/external-dev/permission",
        200,
        json!({"permission": "read"}),
    );
    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/pulls/12/files?per_page=100",
        200,
        json!([{"filename": ".ferris/ci.yaml"}]),
    );
    h.transport.push(
        reqwest::Method::POST,
        "/repos/acme/repo/check-runs",
        201,
        json!({"id": 9001}),
    );

    enqueue_delivery(
        &h,
        "pr-open-12",
        "pull_request",
        json!({
            "action": "opened",
            "repository": {"full_name": "acme/repo", "id": 12345},
            "pull_request": {
                "number": 12,
                "head": {"sha": sha},
                "user": {"login": "external-dev"},
                "author_association": "CONTRIBUTOR",
            },
        }),
    )
    .await;
    h.orchestrator.process_deliveries_once().await.unwrap();

    let check_create = h
        .transport
        .calls()
        .into_iter()
        .find(|c| c.method == reqwest::Method::POST && c.path == "/repos/acme/repo/check-runs")
        .unwrap();
    let create_body = check_create.body.unwrap();
    assert_eq!(create_body["name"], APPROVAL_CHECK_RUN_NAME);
    assert_eq!(create_body["conclusion"], "action_required");
    assert_eq!(create_body["actions"][0]["label"], APPROVAL_ACTION_LABEL);
    assert_eq!(
        create_body["external_id"],
        format_approval_external_id(12, &sha)
    );
    assert!(create_body["output"]["summary"]
        .as_str()
        .unwrap()
        .contains(".ferris/ci.yaml"));

    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/collaborators/triage-user/permission",
        200,
        json!({"permission": "triage"}),
    );
    enqueue_delivery(
        &h,
        "cr-click-denied",
        "check_run",
        json!({
            "action": "requested_action",
            "requested_action": {"identifier": "approve_run"},
            "sender": {"login": "triage-user"},
            "repository": {"full_name": "acme/repo", "id": 12345},
            "check_run": {
                "id": 9001,
                "head_sha": sha,
                "external_id": format_approval_external_id(12, &sha),
                "pull_requests": [],
                "app": {"id": 12345},
            },
        }),
    )
    .await;
    h.orchestrator.process_deliveries_once().await.unwrap();
    assert!(
        h.transport
            .calls()
            .iter()
            .all(|c| !(c.method == reqwest::Method::PATCH && c.path.contains("/check-runs/"))),
        "denied click must never mutate or clear actions on the Check Run"
    );

    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/collaborators/maintainer/permission",
        200,
        json!({"permission": "write"}),
    );
    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/pulls/12",
        200,
        json!({"state": "open", "head": {"sha": sha}}),
    );
    h.transport.push(
        reqwest::Method::PATCH,
        "/repos/acme/repo/check-runs/9001",
        200,
        json!({}),
    );
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha}"),
        200,
        contents_file_json(yaml),
    );
    enqueue_delivery(
        &h,
        "cr-click-ok",
        "check_run",
        json!({
            "action": "requested_action",
            "requested_action": {"identifier": "approve_run"},
            "sender": {"login": "maintainer"},
            "repository": {"full_name": "acme/repo", "id": 12345},
            "check_run": {
                "id": 9001,
                "head_sha": sha,
                "external_id": format_approval_external_id(12, &sha),
                "pull_requests": [],
                "app": {"id": 12345},
            },
        }),
    )
    .await;
    h.orchestrator.process_deliveries_once().await.unwrap();

    let patch_call = h
        .transport
        .calls()
        .into_iter()
        .find(|c| {
            c.method == reqwest::Method::PATCH && c.path == "/repos/acme/repo/check-runs/9001"
        })
        .unwrap();
    assert_eq!(patch_call.body.as_ref().unwrap()["conclusion"], "success");
    assert_eq!(patch_call.body.as_ref().unwrap()["actions"], json!([]));

    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/collaborators/maintainer/permission",
        200,
        json!({"permission": "write"}),
    );
    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/pulls/12",
        200,
        json!({"state": "open", "head": {"sha": sha}}),
    );
    enqueue_delivery(
        &h,
        "cr-click-dup",
        "check_run",
        json!({
            "action": "requested_action",
            "requested_action": {"identifier": "approve_run"},
            "sender": {"login": "maintainer"},
            "repository": {"full_name": "acme/repo", "id": 12345},
            "check_run": {
                "id": 9001,
                "head_sha": sha,
                "external_id": format_approval_external_id(12, &sha),
                "pull_requests": [],
                "app": {"id": 12345},
            },
        }),
    )
    .await;
    h.orchestrator.process_deliveries_once().await.unwrap();
    assert_eq!(
        h.orchestrator.list_paths("ci-runs/").await.unwrap().len(),
        1
    );

    let metrics = h.metrics.gather();
    assert!(metrics
        .contains("rbe_github_ci_approvals_total{method=\"check_run\",outcome=\"denied\"} 1"));
    assert!(metrics
        .contains("rbe_github_ci_approvals_total{method=\"check_run\",outcome=\"approved\"} 1"));
    assert!(metrics
        .contains("rbe_github_ci_approvals_total{method=\"check_run\",outcome=\"duplicate\"} 1"));
}

#[tokio::test]
async fn label_approval_synchronize_cancel_and_ferris_rerun_rules() {
    let h = harness(ForkPolicy::TrustedOnly).await;
    let sha1 = "b".repeat(40);
    let sha2 = "c".repeat(40);
    let yaml = r#"
version: 1
jobs:
  a:
    steps:
      - name: a
        run: echo a
  b:
    steps:
      - name: b
        run: echo b
  c:
    needs: [b]
    steps:
      - name: c
        run: echo c
"#;

    let approval_path = h.orchestrator.approval_path("gh-acme-repo", 21);
    h.orchestrator
        .write_json(
            &approval_path,
            &ApprovalState::Pending {
                head_sha: sha1.clone(),
                check_run_id: 4001,
                created_at: Utc::now(),
            },
        )
        .await
        .unwrap();

    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/collaborators/maintainer/permission",
        200,
        json!({"permission": "write"}),
    );
    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/pulls/21",
        200,
        json!({"state": "open", "head": {"sha": sha1}}),
    );
    enqueue_delivery(
        &h,
        "rerun-unapproved",
        "issue_comment",
        json!({
            "action": "created",
            "sender": {"login": "maintainer"},
            "repository": {"full_name": "acme/repo", "id": 12345},
            "issue": {"number": 21, "pull_request": {"url": "https://api.github.com/repos/acme/repo/pulls/21"}},
            "comment": {"body": "/ferris rerun"},
        }),
    )
    .await;
    h.orchestrator.process_deliveries_once().await.unwrap();
    assert_eq!(
        h.orchestrator.list_paths("ci-runs/").await.unwrap().len(),
        0
    );

    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/collaborators/triager/permission",
        200,
        json!({"permission": "triage"}),
    );
    h.transport.push(
        reqwest::Method::DELETE,
        "/repos/acme/repo/issues/21/labels/ferris%3Arun",
        200,
        json!([]),
    );
    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/pulls/21",
        200,
        json!({"state": "open", "head": {"sha": sha1}}),
    );
    h.transport.push(
        reqwest::Method::PATCH,
        "/repos/acme/repo/check-runs/4001",
        200,
        json!({}),
    );
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha1}"),
        200,
        contents_file_json(yaml),
    );
    enqueue_delivery(
        &h,
        "label-approve-21",
        "pull_request",
        json!({
            "action": "labeled",
            "label": {"name": "ferris:run"},
            "sender": {"login": "triager"},
            "repository": {"full_name": "acme/repo", "id": 12345},
            "pull_request": {
                "number": 21,
                "head": {"sha": sha1},
                "user": {"login": "external"},
            },
        }),
    )
    .await;
    h.orchestrator.process_deliveries_once().await.unwrap();

    let run_paths = h.orchestrator.list_paths("ci-runs/").await.unwrap();
    assert_eq!(run_paths.len(), 1);
    let mut run: CiRun = h
        .orchestrator
        .read_json(&run_paths[0])
        .await
        .unwrap()
        .unwrap();
    run.jobs.get_mut("a").unwrap().status = CiJobStatus::Succeeded;
    run.jobs.get_mut("b").unwrap().status = CiJobStatus::Failed;
    run.jobs.get_mut("c").unwrap().status = CiJobStatus::Skipped;
    h.orchestrator
        .write_json(&run_paths[0], &run)
        .await
        .unwrap();

    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/collaborators/maintainer/permission",
        200,
        json!({"permission": "write"}),
    );
    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/pulls/21",
        200,
        json!({"state": "open", "head": {"sha": sha1}}),
    );
    enqueue_delivery(
        &h,
        "rerun-approved",
        "issue_comment",
        json!({
            "action": "created",
            "sender": {"login": "maintainer"},
            "repository": {"full_name": "acme/repo", "id": 12345},
            "issue": {"number": 21, "pull_request": {"url": "https://api.github.com/repos/acme/repo/pulls/21"}},
            "comment": {"body": "/ferris rerun"},
        }),
    )
    .await;
    h.orchestrator.process_deliveries_once().await.unwrap();
    let rerun: CiRun = h
        .orchestrator
        .read_json(&run_paths[0])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rerun.attempt, 2);
    assert_eq!(rerun.jobs["a"].status, CiJobStatus::Succeeded);
    assert_eq!(rerun.jobs["a"].attempt, 1);
    assert_eq!(rerun.jobs["b"].status, CiJobStatus::Pending);
    assert_eq!(rerun.jobs["b"].attempt, 2);
    assert_eq!(rerun.jobs["c"].status, CiJobStatus::Pending);
    assert_eq!(rerun.jobs["c"].attempt, 2);

    h.orchestrator.reconcile_runs_once().await.unwrap();
    assert_eq!(h.pods.0.lock().unwrap().len(), 1);

    h.transport.push(
        reqwest::Method::DELETE,
        "/repos/acme/repo/issues/21/labels/ferris%3Arun",
        404,
        json!({}),
    );
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha2}"),
        404,
        json!({}),
    );
    enqueue_delivery(
        &h,
        "pr-sync-21",
        "pull_request",
        json!({
            "action": "synchronize",
            "repository": {"full_name": "acme/repo", "id": 12345},
            "pull_request": {
                "number": 21,
                "head": {"sha": sha2},
                "user": {"login": "external"},
            },
        }),
    )
    .await;
    h.orchestrator.process_deliveries_once().await.unwrap();
    let cancelled: CiRun = h
        .orchestrator
        .read_json(&run_paths[0])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled.jobs["b"].status, CiJobStatus::Cancelled);
    assert_eq!(cancelled.jobs["c"].status, CiJobStatus::Cancelled);
    assert!(h.pods.0.lock().unwrap().is_empty());
    assert!(!h.tokens.revoked().is_empty());
}

#[tokio::test]
async fn dag_needs_spot_retry_max_1x_scheduling_timeout_and_main_graph_publish_ref_check() {
    let h = harness(ForkPolicy::Always).await;
    let sha = "d".repeat(40);
    let yaml = r#"
version: 1
jobs:
  build:
    steps:
      - name: build
        run: bazel build //...
  downstream:
    needs: [build]
    steps:
      - name: test
        run: bazel test //...
  graph:
    needs: [build]
    on:
      push_default_branch: true
      pull_request: false
    graph_publish:
      - dir: .
        workspace: root
"#;
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha}"),
        200,
        contents_file_json(yaml),
    );
    enqueue_delivery(
        &h,
        "push-main-dag",
        "push",
        json!({
            "ref": "refs/heads/main",
            "deleted": false,
            "after": sha,
            "repository": {"full_name": "acme/repo", "id": 12345},
        }),
    )
    .await;
    h.orchestrator.tick_once().await.unwrap();

    {
        let pods = h.pods.0.lock().unwrap();
        assert_eq!(pods.len(), 1);
        assert_eq!(pods[0]["metadata"]["namespace"], "ferris-oss-ci");
        let container = &pods[0]["spec"]["containers"][0];
        assert_eq!(container["image"], RUNNER_IMAGE);
        assert!(container["env"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["name"] != "file--steps.json"));
        let secrets = h.pods.2.lock().unwrap();
        assert_eq!(secrets.len(), 1);
        assert!(secrets[0]["stringData"]["FERRIS_CI_TOKEN"].is_string());
        assert!(secrets[0]["stringData"]["file--steps.json"].is_string());
    }

    {
        let mut pods = h.pods.0.lock().unwrap();
        pods[0]["status"] = json!({"phase": "Failed", "reason": "Evicted"});
    }
    h.orchestrator.reconcile_runs_once().await.unwrap();
    let run_path = h
        .orchestrator
        .list_paths("ci-runs/")
        .await
        .unwrap()
        .remove(0);
    let after_retry: CiRun = h.orchestrator.read_json(&run_path).await.unwrap().unwrap();
    assert_eq!(after_retry.jobs["build"].attempt, 2);
    assert_eq!(after_retry.jobs["build"].infra_retries, 1);
    assert_eq!(after_retry.jobs["build"].status, CiJobStatus::Running);

    {
        let mut pods = h.pods.0.lock().unwrap();
        pods[0]["status"] = json!({"phase": "Failed", "reason": "Evicted"});
    }
    h.orchestrator.reconcile_runs_once().await.unwrap();
    let after_second: CiRun = h.orchestrator.read_json(&run_path).await.unwrap().unwrap();
    assert_eq!(after_second.jobs["build"].status, CiJobStatus::Error);
    assert_eq!(after_second.jobs["build"].summary, "Runner interrupted");
    assert_eq!(after_second.jobs["downstream"].status, CiJobStatus::Skipped);
    assert_eq!(
        after_second.jobs["downstream"].summary,
        "Skipped: dependency build failed"
    );
    assert_eq!(after_second.jobs["graph"].status, CiJobStatus::Skipped);

    let sha_race = "e".repeat(40);
    let sha_newer = "f".repeat(40);
    let graph_only = r#"
version: 1
jobs:
  graph:
    graph_publish:
      - dir: .
        workspace: root
"#;
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha_race}"),
        200,
        contents_file_json(graph_only),
    );
    h.transport.push(
        reqwest::Method::GET,
        "/repos/acme/repo/git/ref/heads/main",
        200,
        json!({"object": {"sha": sha_newer}}),
    );
    enqueue_delivery(
        &h,
        "push-main-race",
        "push",
        json!({
            "ref": "refs/heads/main",
            "deleted": false,
            "after": sha_race,
            "repository": {"full_name": "acme/repo", "id": 12345},
        }),
    )
    .await;
    h.orchestrator.tick_once().await.unwrap();
    let all_runs = h.orchestrator.list_paths("ci-runs/").await.unwrap();
    let race_run: CiRun = h
        .orchestrator
        .read_json(all_runs.last().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(race_run.jobs["graph"].status, CiJobStatus::Cancelled);
}

#[tokio::test]
async fn failover_adoption_redacted_128kib_log_tail_and_public_ci_jobs_api() {
    let h = harness(ForkPolicy::Always).await;
    let sha = "9".repeat(40);
    let yaml = "version: 1\njobs:\n  lint:\n    steps:\n      - name: lint\n        run: bazel test //...\n";
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha}"),
        200,
        contents_file_json(yaml),
    );
    enqueue_delivery(
        &h,
        "push-failover",
        "push",
        json!({
            "ref": "refs/heads/main",
            "deleted": false,
            "after": sha,
            "repository": {"full_name": "acme/repo", "id": 12345},
        }),
    )
    .await;
    h.orchestrator.tick_once().await.unwrap();

    let leaked = format!(
        "{}secret=ferris_ci_v1.eyJqdGkiOiJ0ZXN0In0.deadbeef1234\nfinal failure line\n",
        "x".repeat(MAX_CI_LOG_BYTES + 2048)
    );
    {
        let mut pods = h.pods.0.lock().unwrap();
        pods[0]["metadata"]["annotations"]["test.ferris/log"] = json!(leaked);
        pods[0]["status"] = json!({
            "phase": "Failed",
            "containerStatuses": [{
                "name": "sandbox",
                "state": {"terminated": {"exitCode": 1, "reason": "Error"}}
            }]
        });
    }

    let repo_policy = test_repo_policy(ForkPolicy::Always);
    let native_policy = repo_policy.native_ci.clone().unwrap();
    let (_ctrl2, role2) = Role::new(true);
    let leader2 = NativeCiOrchestrator::new(NativeCiDependencies {
        role: role2,
        github_status: h.github_status.clone(),
        sandboxes: h.sandboxes.clone(),
        policy: Arc::new(move |t| {
            (t.as_str() == "gh-acme-repo").then(|| (repo_policy.clone(), native_policy.clone()))
        }),
        tokens: h.tokens.clone(),
        metrics: h.metrics.clone(),
    });
    assert_eq!(leader2.adopt_active_runs().await.unwrap(), 1);

    let run_path = h
        .orchestrator
        .list_paths("ci-runs/")
        .await
        .unwrap()
        .remove(0);
    let run: CiRun = h.orchestrator.read_json(&run_path).await.unwrap().unwrap();
    let job = &run.jobs["lint"];
    assert_eq!(job.status, CiJobStatus::Failed);
    assert!(job.has_log);

    let disabled_flag = h.disabled.clone();
    let app = ci_jobs_router(CiJobsApiState {
        store: h.store.clone(),
        prefix: "prod/".to_string(),
        disabled: Arc::new(move |_| disabled_flag.load(Ordering::Acquire)),
    });

    let public_principal = Principal {
        role: PrincipalRole::ReadOnly,
        name: "public-bes".to_string(),
        membership: Membership::Of(vec![Tenant::parse("gh-acme-repo").unwrap()]),
        sandboxes: false,
        readonly: true,
        issuer: IssuerKind::Primary,
        worker_pool: WorkerPool::default_pool(),
        native_ci: None,
    };

    let mut req = Request::builder()
        .uri(format!(
            "/api/ci-jobs?tenant=gh-acme-repo&run_id={}",
            run.run_id
        ))
        .body(Body::empty())
        .unwrap();
    req.extensions_mut().insert(public_principal.clone());
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let json_body: Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(json_body["jobs"].as_array().unwrap().len(), 1);
    assert_eq!(json_body["jobs"][0]["status"], "failed");
    assert_eq!(json_body["jobs"][0]["has_log"], true);

    let ctx_hash = context_hash(&native_ci_context("lint"));
    let mut log_req = Request::builder()
        .uri(format!(
            "/api/ci-jobs/{}/1/{ctx_hash}/log?tenant=gh-acme-repo",
            run.run_id
        ))
        .body(Body::empty())
        .unwrap();
    log_req.extensions_mut().insert(public_principal);
    let log_resp = app.clone().oneshot(log_req).await.unwrap();
    assert_eq!(log_resp.status(), StatusCode::OK);
    assert_eq!(
        log_resp.headers().get("content-type").unwrap(),
        "text/plain; charset=utf-8"
    );
    assert_eq!(
        log_resp.headers().get("x-content-type-options").unwrap(),
        "nosniff"
    );
    let log_bytes = axum::body::to_bytes(log_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert!(log_bytes.len() <= MAX_CI_LOG_BYTES);
    let log_text = String::from_utf8_lossy(&log_bytes);
    assert!(log_text.contains("[MASKED]"));
    assert!(!log_text.contains("ferris_ci_v1."));
    assert!(log_text.contains("final failure line"));

    let other_principal = Principal {
        role: PrincipalRole::ReadOnly,
        name: "other".to_string(),
        membership: Membership::Of(vec![Tenant::parse("other-tenant").unwrap()]),
        sandboxes: false,
        readonly: true,
        issuer: IssuerKind::Primary,
        worker_pool: WorkerPool::default_pool(),
        native_ci: None,
    };
    let mut denied_req = Request::builder()
        .uri(format!(
            "/api/ci-jobs?tenant=gh-acme-repo&run_id={}",
            run.run_id
        ))
        .body(Body::empty())
        .unwrap();
    denied_req.extensions_mut().insert(other_principal);
    let denied_resp = app.clone().oneshot(denied_req).await.unwrap();
    assert_eq!(denied_resp.status(), StatusCode::NOT_FOUND);

    let rendered = h.metrics.gather();
    for metric_name in [
        "rbe_github_ci_runs_total",
        "rbe_github_ci_jobs_total",
        "rbe_github_ci_active_jobs",
        "rbe_github_ci_scheduling_seconds",
        "rbe_github_ci_token_auth_total",
        "rbe_github_ci_deliveries_total",
        "rbe_github_ci_approvals_total",
    ] {
        assert!(
            rendered.contains(metric_name),
            "missing metric {metric_name}"
        );
    }
}

#[test]
fn redact_ci_log_masks_token_variants_boundary_tokens_and_utf8_boundaries() {
    let token = "ferris_ci_v1.payload123.sig456";
    let b64 = base64::engine::general_purpose::STANDARD.encode(token.as_bytes());
    let raw = format!("prefix {token} b64={b64} other=ferris_ci_v1.zzz.yyy end");
    let masked = String::from_utf8(redact_ci_log(raw.as_bytes(), Some(token))).unwrap();
    assert!(!masked.contains("payload123"));
    assert!(!masked.contains(&b64));
    assert!(!masked.contains("ferris_ci_v1."));
    assert!(masked.contains("[MASKED]"));

    let mut straddling = "a".repeat(2048);
    straddling.push_str(token);
    straddling.push_str(&"b".repeat(MAX_CI_LOG_BYTES - 10));
    let boundary_masked =
        String::from_utf8(redact_ci_log(straddling.as_bytes(), Some(token))).unwrap();
    assert!(boundary_masked.len() <= MAX_CI_LOG_BYTES);
    assert!(!boundary_masked.contains("payload123"));
    assert!(!boundary_masked.contains("sig456"));
    assert!(!boundary_masked.contains("ferris_ci_v1."));

    let mut multibyte = "x".repeat(128);
    multibyte.push('🚀');
    multibyte.push_str(&"y".repeat(MAX_CI_LOG_BYTES - 2));
    let utf8_tail = redact_ci_log(multibyte.as_bytes(), None);
    assert!(utf8_tail.len() <= MAX_CI_LOG_BYTES);
    let valid = String::from_utf8(utf8_tail).expect("tail must start on UTF-8 boundary");
    assert!(valid.ends_with(&"y".repeat(16)));
}

#[tokio::test]
async fn scheduling_timeout_deletes_pending_pod_revokes_token_and_cascades_downstream() {
    let h = harness(ForkPolicy::Always).await;
    let sha = "7".repeat(40);
    let yaml = r#"
version: 1
jobs:
  build:
    steps:
      - name: build
        run: bazel build //...
  test:
    needs: [build]
    steps:
      - name: test
        run: bazel test //...
"#;
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha}"),
        200,
        contents_file_json(yaml),
    );
    enqueue_delivery(
        &h,
        "push-sched-timeout",
        "push",
        json!({
            "ref": "refs/heads/main",
            "deleted": false,
            "after": sha,
            "repository": {"full_name": "acme/repo", "id": 12345},
        }),
    )
    .await;
    h.orchestrator.tick_once().await.unwrap();

    let run_path = h
        .orchestrator
        .list_paths("ci-runs/")
        .await
        .unwrap()
        .remove(0);
    let mut run: CiRun = h.orchestrator.read_json(&run_path).await.unwrap().unwrap();
    run.jobs.get_mut("build").unwrap().launched_at =
        Some(Utc::now() - ChronoDuration::seconds(400));
    h.orchestrator.write_json(&run_path, &run).await.unwrap();

    h.orchestrator.reconcile_runs_once().await.unwrap();
    let updated: CiRun = h.orchestrator.read_json(&run_path).await.unwrap().unwrap();
    assert_eq!(updated.jobs["build"].status, CiJobStatus::Error);
    assert_eq!(
        updated.jobs["build"].summary,
        "Timed out waiting for runner"
    );
    assert_eq!(updated.jobs["test"].status, CiJobStatus::Skipped);
    assert_eq!(
        updated.jobs["test"].summary,
        "Skipped: dependency build failed"
    );
    assert!(h.pods.0.lock().unwrap().is_empty());
    assert_eq!(h.tokens.revoked().len(), 1);
}

#[tokio::test]
async fn sweep_expired_deletes_old_finished_runs_and_keeps_active_runs() {
    let h = harness(ForkPolicy::Always).await;
    let orchestrator = h
        .orchestrator
        .clone()
        .with_retention(std::time::Duration::from_secs(60));
    let old = Utc::now() - ChronoDuration::seconds(120);
    let finished_run = CiRun {
        run_id: rbe_bes::NATIVE_CI_RUN_ID_MIN + 1,
        attempt: 1,
        tenant: "gh-acme-repo".to_string(),
        repository: "acme/repo".to_string(),
        event: crate::state::CiEventKind::PushDefaultBranch,
        head_sha: "1".repeat(40),
        default_branch: "main".to_string(),
        pr_number: None,
        created_at: old,
        updated_at: old,
        finished_at: Some(old),
        cancelled_reason: None,
        jobs: BTreeMap::new(),
    };
    let fresh_run = CiRun {
        run_id: rbe_bes::NATIVE_CI_RUN_ID_MIN + 2,
        finished_at: Some(Utc::now()),
        updated_at: Utc::now(),
        ..finished_run.clone()
    };
    orchestrator
        .write_json(
            &orchestrator.run_path("gh-acme-repo", finished_run.run_id),
            &finished_run,
        )
        .await
        .unwrap();
    orchestrator
        .write_json(
            &orchestrator.run_path("gh-acme-repo", fresh_run.run_id),
            &fresh_run,
        )
        .await
        .unwrap();
    orchestrator.sweep_expired().await.unwrap();
    assert_eq!(orchestrator.list_paths("ci-runs/").await.unwrap().len(), 1);
    assert!(orchestrator
        .read_json::<CiRun>(&orchestrator.run_path("gh-acme-repo", fresh_run.run_id))
        .await
        .unwrap()
        .is_some());
}

#[test]
fn select_rerun_jobs_all_includes_succeeded_while_default_preserves_them() {
    let policy = test_native_policy(ForkPolicy::Always);
    let yaml = r#"
version: 1
jobs:
  lint:
    steps:
      - name: lint
        run: echo lint
  build:
    steps:
      - name: build
        run: echo build
  test:
    needs: [build]
    steps:
      - name: test
        run: echo test
"#;
    let parsed = parse_ci_yaml(yaml, &policy).unwrap();
    let now = Utc::now();
    let mut jobs = BTreeMap::new();
    for (slug, spec) in parsed.jobs {
        let mut record = crate::state::CiJobRecord::from_spec(spec, 1, now);
        record.status = CiJobStatus::Succeeded;
        jobs.insert(slug, record);
    }
    let mut run = CiRun {
        run_id: rbe_bes::NATIVE_CI_RUN_ID_MIN + 10,
        attempt: 1,
        tenant: "gh-acme-repo".to_string(),
        repository: "acme/repo".to_string(),
        event: crate::state::CiEventKind::PullRequest,
        head_sha: "a".repeat(40),
        default_branch: "main".to_string(),
        pr_number: Some(5),
        created_at: now,
        updated_at: now,
        finished_at: Some(now),
        cancelled_reason: None,
        jobs,
    };

    assert!(run.select_rerun_jobs(None).unwrap().is_empty());
    let all = run.select_rerun_jobs(Some("all")).unwrap();
    assert_eq!(all.len(), 3);
    assert!(all.contains("lint"));
    assert!(all.contains("build"));
    assert!(all.contains("test"));

    run.jobs.get_mut("build").unwrap().status = CiJobStatus::Failed;
    let default_only = run.select_rerun_jobs(None).unwrap();
    assert!(!default_only.contains("lint"));
    assert!(default_only.contains("build"));
    assert!(default_only.contains("test"));
}

#[tokio::test]
async fn stopping_without_conclusive_cause_waits_until_pod_terminates() {
    let h = harness(ForkPolicy::Always).await;
    let sha = "c".repeat(40);
    let yaml = r#"
version: 1
jobs:
  build:
    steps:
      - name: build
        run: bazel build //...
"#;
    h.transport.push(
        reqwest::Method::GET,
        format!("/repos/acme/repo/contents/.ferris/ci.yaml?ref={sha}"),
        200,
        contents_file_json(yaml),
    );
    enqueue_delivery(
        &h,
        "push-stopping",
        "push",
        json!({
            "ref": "refs/heads/main",
            "deleted": false,
            "after": sha,
            "repository": {"full_name": "acme/repo", "id": 12345},
        }),
    )
    .await;
    h.orchestrator.tick_once().await.unwrap();

    {
        let mut pods = h.pods.0.lock().unwrap();
        assert_eq!(pods.len(), 1);
        pods[0]["metadata"]["deletionTimestamp"] = json!("2026-12-22T03:00:00Z");
        pods[0]["status"] = json!({"phase": "Running"});
    }
    h.orchestrator.reconcile_runs_once().await.unwrap();

    let run_path = h
        .orchestrator
        .list_paths("ci-runs/")
        .await
        .unwrap()
        .remove(0);
    let during_stopping: CiRun = h.orchestrator.read_json(&run_path).await.unwrap().unwrap();
    assert_eq!(during_stopping.jobs["build"].status, CiJobStatus::Running);
    assert!(h.tokens.revoked().is_empty());

    {
        let mut pods = h.pods.0.lock().unwrap();
        pods[0]["status"] = json!({
            "phase": "Succeeded",
            "containerStatuses": [{"name": "sandbox", "state": {"terminated": {"exitCode": 0}}}]
        });
    }
    h.orchestrator.reconcile_runs_once().await.unwrap();

    let finished: CiRun = h.orchestrator.read_json(&run_path).await.unwrap().unwrap();
    assert_eq!(finished.jobs["build"].status, CiJobStatus::Succeeded);
    assert_eq!(h.tokens.revoked().len(), 1);
}

#[tokio::test]
async fn two_simultaneous_runs_respect_global_max_concurrent_jobs_and_kill_switch() {
    let temp = tempfile::tempdir().unwrap();
    let bes_storage = BesStorage::new(BesConfig {
        data_dir: temp.path().join("bes"),
        ..Default::default()
    })
    .await
    .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let transport = Arc::new(ScriptedGitHub::default());
    let metrics = Arc::new(Metrics::new());
    let (_control, role) = Role::new(true);
    let enabled = Arc::new(AtomicBool::new(true));
    let enabled_for_policy = enabled.clone();
    let github_status = Arc::new(GitHubStatusService::new(
        GitHubStatusConfig {
            enabled: true,
            app_id: Some("12345".to_string()),
            private_key: Some(TEST_KEY.as_bytes().to_vec()),
            webhook_secrets: vec![b"test-secret".to_vec()],
            webhook_hosts: Vec::new(),
            api_url: "https://api.github.test".to_string(),
            builds_url: "https://app.ferris.build/builds".to_string(),
        },
        bes_storage,
        transport.clone(),
        GitHubStatusDependencies {
            store: store.clone(),
            prefix: "prod/".to_string(),
            role: role.clone(),
            map_tenant: Arc::new(|_, _| Tenant::parse("gh-acme-repo")),
            disabled: Arc::new(|_| false),
            metrics: metrics.clone(),
        },
    ));
    let mut pools = BTreeMap::new();
    pools.insert(
        "oss-github-ci".to_string(),
        SandboxPool {
            namespace: Some("ferris-oss-ci".to_string()),
            allowed_images: vec![RUNNER_IMAGE.to_string()],
            isolated_quota: Some(16),
            ..SandboxPool::default()
        },
    );
    let (sandboxes, pods) = sandboxes_with_pools(temp.path(), 16, true, pools).await;
    let sandboxes = Arc::new(sandboxes);
    let tokens = Arc::new(FakeTokens::new());
    let mut repo_policy = test_repo_policy(ForkPolicy::Always);
    let mut native_policy = repo_policy.native_ci.clone().unwrap();
    native_policy.max_concurrent_jobs = 4;
    native_policy.max_concurrent_runs = 4;
    repo_policy.native_ci = Some(native_policy.clone());
    let orchestrator = NativeCiOrchestrator::new(NativeCiDependencies {
        role,
        github_status: github_status.clone(),
        sandboxes,
        policy: Arc::new(move |tenant| {
            (tenant.as_str() == "gh-acme-repo" && enabled_for_policy.load(Ordering::Acquire))
                .then(|| (repo_policy.clone(), native_policy.clone()))
        }),
        tokens: tokens.clone(),
        metrics: metrics.clone(),
    });

    let yaml = r#"
version: 1
jobs:
  j1:
    steps:
      - name: j1
        run: echo 1
  j2:
    steps:
      - name: j2
        run: echo 2
  j3:
    steps:
      - name: j3
        run: echo 3
  j4:
    steps:
      - name: j4
        run: echo 4
"#;
    let parsed = parse_ci_yaml(yaml, &test_native_policy(ForkPolicy::Always)).unwrap();
    let tenant = Tenant::parse("gh-acme-repo").unwrap();
    let run1_id = rbe_bes::NATIVE_CI_RUN_ID_MIN + 100;
    let run2_id = rbe_bes::NATIVE_CI_RUN_ID_MIN + 200;
    let now = Utc::now();

    let mut run1_jobs = BTreeMap::new();
    let mut run2_jobs = BTreeMap::new();
    for (slug, spec) in &parsed.jobs {
        run1_jobs.insert(
            slug.clone(),
            crate::state::CiJobRecord::from_spec(spec.clone(), 1, now),
        );
        run2_jobs.insert(
            slug.clone(),
            crate::state::CiJobRecord::from_spec(spec.clone(), 1, now),
        );
    }
    let mut run2 = CiRun {
        run_id: run2_id,
        attempt: 1,
        tenant: tenant.as_str().to_string(),
        repository: "acme/repo".to_string(),
        event: crate::state::CiEventKind::PullRequest,
        head_sha: "2".repeat(40),
        default_branch: "main".to_string(),
        pr_number: Some(2),
        created_at: now,
        updated_at: now,
        finished_at: None,
        cancelled_reason: None,
        jobs: run2_jobs,
    };
    let run1 = CiRun {
        run_id: run1_id,
        head_sha: "1".repeat(40),
        pr_number: Some(1),
        jobs: run1_jobs,
        ..run2.clone()
    };

    for (idx, slug) in ["j1", "j2", "j3"].into_iter().enumerate() {
        let pod_name = format!("preexisting-pod-{idx}");
        pods.0.lock().unwrap().push(json!({
            "metadata": {
                "name": pod_name,
                "namespace": "ferris-oss-ci",
                "labels": {"app.kubernetes.io/component": "agent-sandbox", "ferrisrbe.dev/run": run2_id.to_string()},
                "annotations": {"ferrisrbe.dev/owner": "github-ci:gh-acme-repo", "ferrisrbe.dev/job": slug, "ferrisrbe.dev/ref": "refs/pull/2/head"}
            },
            "spec": {"containers": [{"name": "sandbox"}]},
            "status": {"phase": "Running"}
        }));
        let job = run2.jobs.get_mut(slug).unwrap();
        job.status = CiJobStatus::Running;
        job.sandbox_id = Some(pod_name);
        job.launched_at = Some(now);
    }

    orchestrator
        .write_json(&orchestrator.run_path(tenant.as_str(), run1_id), &run1)
        .await
        .unwrap();
    orchestrator
        .write_json(&orchestrator.run_path(tenant.as_str(), run2_id), &run2)
        .await
        .unwrap();

    orchestrator.reconcile_runs_once().await.unwrap();

    let updated1: CiRun = orchestrator
        .read_json(&orchestrator.run_path(tenant.as_str(), run1_id))
        .await
        .unwrap()
        .unwrap();
    let updated2: CiRun = orchestrator
        .read_json(&orchestrator.run_path(tenant.as_str(), run2_id))
        .await
        .unwrap()
        .unwrap();
    let running1 = updated1
        .jobs
        .values()
        .filter(|j| j.status == CiJobStatus::Running)
        .count();
    let running2 = updated2
        .jobs
        .values()
        .filter(|j| j.status == CiJobStatus::Running)
        .count();
    assert_eq!(
        running1 + running2,
        4,
        "global concurrent pods must never exceed max_concurrent_jobs=4 (got run1={running1}, run2={running2})"
    );
    assert_eq!(running1, 1);
    assert_eq!(running2, 3);
    assert_eq!(tokens.active_jobs.load(Ordering::SeqCst), 4);

    enabled.store(false, Ordering::Release);
    orchestrator.reconcile_runs_once().await.unwrap();
    assert_eq!(
        tokens.active_jobs.load(Ordering::SeqCst),
        0,
        "kill-switch must immediately drop active_jobs gauge to 0 on the same tick"
    );
    assert!(metrics.gather().contains("rbe_github_ci_active_jobs 0"));
}

#[derive(Debug)]
struct CountingStore {
    inner: InMemory,
    gets: AtomicUsize,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get_opts(location, options).await
    }

    async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

#[tokio::test]
async fn idle_reconcile_ticks_do_not_reread_finished_runs_from_storage() {
    let temp = tempfile::tempdir().unwrap();
    let bes_storage = BesStorage::new(BesConfig {
        data_dir: temp.path().join("bes"),
        ..Default::default()
    })
    .await
    .unwrap();
    let counting = Arc::new(CountingStore {
        inner: InMemory::new(),
        gets: AtomicUsize::new(0),
    });
    let store: Arc<dyn ObjectStore> = counting.clone();
    let transport = Arc::new(ScriptedGitHub::default());
    let metrics = Arc::new(Metrics::new());
    let (_control, role) = Role::new(true);
    let github_status = Arc::new(GitHubStatusService::new(
        GitHubStatusConfig {
            enabled: true,
            app_id: Some("12345".to_string()),
            private_key: Some(TEST_KEY.as_bytes().to_vec()),
            webhook_secrets: vec![b"test-secret".to_vec()],
            webhook_hosts: Vec::new(),
            api_url: "https://api.github.test".to_string(),
            builds_url: "https://app.ferris.build/builds".to_string(),
        },
        bes_storage,
        transport,
        GitHubStatusDependencies {
            store: store.clone(),
            prefix: "prod/".to_string(),
            role: role.clone(),
            map_tenant: Arc::new(|_, _| Tenant::parse("gh-acme-repo")),
            disabled: Arc::new(|_| false),
            metrics: metrics.clone(),
        },
    ));
    let (sandboxes, _) = sandboxes_with_pools(temp.path(), 4, true, BTreeMap::new()).await;
    let repo_policy = test_repo_policy(ForkPolicy::Always);
    let native_policy = repo_policy.native_ci.clone().unwrap();
    let orchestrator = NativeCiOrchestrator::new(NativeCiDependencies {
        role,
        github_status,
        sandboxes: Arc::new(sandboxes),
        policy: Arc::new(move |tenant| {
            (tenant.as_str() == "gh-acme-repo")
                .then(|| (repo_policy.clone(), native_policy.clone()))
        }),
        tokens: Arc::new(FakeTokens::new()),
        metrics,
    });

    let now = Utc::now();
    for offset in 0..25u64 {
        let run = CiRun {
            run_id: rbe_bes::NATIVE_CI_RUN_ID_MIN + offset,
            attempt: 1,
            tenant: "gh-acme-repo".to_string(),
            repository: "acme/repo".to_string(),
            event: crate::state::CiEventKind::PushDefaultBranch,
            head_sha: "e".repeat(40),
            default_branch: "main".to_string(),
            pr_number: None,
            created_at: now,
            updated_at: now,
            finished_at: Some(now),
            cancelled_reason: None,
            jobs: BTreeMap::new(),
        };
        orchestrator
            .write_json(&orchestrator.run_path("gh-acme-repo", run.run_id), &run)
            .await
            .unwrap();
    }

    assert_eq!(orchestrator.adopt_active_runs().await.unwrap(), 0);
    counting.gets.store(0, Ordering::SeqCst);

    for _ in 0..5 {
        orchestrator.reconcile_runs_once().await.unwrap();
    }
    assert_eq!(
        counting.gets.load(Ordering::SeqCst),
        0,
        "idle reconcile ticks must perform 0 S3 GETs on historical finished runs"
    );
}
