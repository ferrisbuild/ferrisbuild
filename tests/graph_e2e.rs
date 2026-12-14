//! End-to-end test for the Bazel dependency graph feature: exercises the real
//! `ferris-cli graph publish` / `status` commands against the real
//! `ferris-server` binary backed by local disk and an in-process mock S3 HTTP
//! server, verifying `/api/graphs/*` queries, Bzlmod modules, tenancy and write
//! guards, persistence across restart, and cold S3 failover reload.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::Router;
use serde_json::Value;
use tempfile::TempDir;
use tokio::process::{Child, Command as TokioCommand};

const BUCKET: &str = "graph-e2e-bucket";
const S3_PREFIX: &str = "rbe-e2e";

#[derive(Clone, Default)]
struct MockS3 {
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
}

impl MockS3 {
    fn keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        self.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect()
    }
}

#[derive(Debug, serde::Deserialize, Default)]
struct S3ListParams {
    prefix: Option<String>,
}

fn xml_escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

async fn s3_list_bucket(
    State(s3): State<MockS3>,
    AxumPath(bucket): AxumPath<String>,
    Query(params): Query<S3ListParams>,
) -> Response {
    if bucket != BUCKET {
        return StatusCode::NOT_FOUND.into_response();
    }
    let prefix = params.prefix.unwrap_or_default();
    let entries: Vec<(String, usize)> = s3
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .map(|(k, v)| (k.clone(), v.len()))
        .collect();

    let mut body = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
    );
    body.push_str(&format!("<Name>{}</Name>", xml_escape(&bucket)));
    body.push_str(&format!("<Prefix>{}</Prefix>", xml_escape(&prefix)));
    body.push_str(&format!("<KeyCount>{}</KeyCount>", entries.len()));
    body.push_str("<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>");
    for (key, size) in entries {
        body.push_str("<Contents>");
        body.push_str(&format!("<Key>{}</Key>", xml_escape(&key)));
        body.push_str("<LastModified>2026-12-09T00:00:00.000Z</LastModified>");
        body.push_str("<ETag>\"00000000000000000000000000000000\"</ETag>");
        body.push_str(&format!("<Size>{size}</Size>"));
        body.push_str("<StorageClass>STANDARD</StorageClass>");
        body.push_str("</Contents>");
    }
    body.push_str("</ListBucketResult>");
    ([(header::CONTENT_TYPE, "application/xml")], body).into_response()
}

async fn s3_put_object(
    State(s3): State<MockS3>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    body: Bytes,
) -> Response {
    if bucket != BUCKET {
        return StatusCode::NOT_FOUND.into_response();
    }
    s3.objects.lock().unwrap().insert(key, body.to_vec());
    let mut headers = HeaderMap::new();
    headers.insert(
        header::ETAG,
        "\"00000000000000000000000000000000\"".parse().unwrap(),
    );
    (StatusCode::OK, headers).into_response()
}

async fn s3_get_object(
    State(s3): State<MockS3>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    if bucket != BUCKET {
        return StatusCode::NOT_FOUND.into_response();
    }
    let maybe = s3.objects.lock().unwrap().get(&key).cloned();
    match maybe {
        Some(data) => {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_LENGTH,
                data.len().to_string().parse().unwrap(),
            );
            headers.insert(
                header::ETAG,
                "\"00000000000000000000000000000000\"".parse().unwrap(),
            );
            (StatusCode::OK, headers, data).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn s3_head_object(
    State(s3): State<MockS3>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    if bucket != BUCKET {
        return StatusCode::NOT_FOUND.into_response();
    }
    let maybe_len = s3.objects.lock().unwrap().get(&key).map(Vec::len);
    match maybe_len {
        Some(len) => {
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_LENGTH, len.to_string().parse().unwrap());
            headers.insert(
                header::ETAG,
                "\"00000000000000000000000000000000\"".parse().unwrap(),
            );
            (StatusCode::OK, headers).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn s3_delete_object(
    State(s3): State<MockS3>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    if bucket != BUCKET {
        return StatusCode::NOT_FOUND.into_response();
    }
    s3.objects.lock().unwrap().remove(&key);
    StatusCode::NO_CONTENT.into_response()
}

async fn start_mock_s3() -> (MockS3, String, tokio::task::JoinHandle<()>) {
    let s3 = MockS3::default();
    let app = Router::new()
        .route("/{bucket}", get(s3_list_bucket))
        .route("/{bucket}/", get(s3_list_bucket))
        .route(
            "/{bucket}/{*key}",
            put(s3_put_object)
                .get(s3_get_object)
                .head(s3_head_object)
                .delete(s3_delete_object),
        )
        .with_state(s3.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (s3, format!("http://{addr}"), handle)
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn env_binary(var: &str) -> PathBuf {
    PathBuf::from(std::env::var(var).unwrap_or_else(|_| panic!("{var} is not set")))
}

struct RunningServer {
    child: Child,
    base_url: String,
}

impl RunningServer {
    async fn start(cache_dir: &Path, s3_endpoint: &str) -> Self {
        let grpc_port = free_port();
        let http_port = free_port();
        let bes_dir = cache_dir.join("bes");
        std::fs::create_dir_all(&bes_dir).unwrap();

        let child = TokioCommand::new(env_binary("RBE_SERVER_BIN"))
            .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
            .env("FERRIS_PORT", grpc_port.to_string())
            .env("FERRIS_HTTP_PORT", http_port.to_string())
            .env("FERRIS_CACHE_DIR", cache_dir)
            .env("FERRIS_BES_DATA_DIR", &bes_dir)
            .env("FERRIS_AUTH_ENABLED", "true")
            .env("FERRIS_GRPC_AUTH_ENABLED", "true")
            .env("FERRIS_TENANT_GROUPS", "team-alpha=alpha,team-beta=beta")
            .env(
                "FERRIS_AUTH_STATIC_TOKENS",
                "alpha:alpha-secret,beta:beta-secret",
            )
            .env("FERRIS_AUTH_READONLY_TOKENS", "alpha:alpha-ro-secret")
            .env("FERRIS_AUTH_WORKER_TOKENS", "worker-secret")
            .env("FERRIS_CAS_S3_BUCKET", BUCKET)
            .env("FERRIS_CAS_S3_PREFIX", S3_PREFIX)
            .env("AWS_ENDPOINT", s3_endpoint)
            .env("AWS_REGION", "us-east-1")
            .env("AWS_ACCESS_KEY_ID", "test-access-key")
            .env("AWS_SECRET_ACCESS_KEY", "test-secret-key")
            .env("AWS_ALLOW_HTTP", "true")
            .env("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false")
            .env("FERRIS_GRAPH_MAX_MEMORY_MB", "64")
            .env("FERRIS_GRAPH_MAX_WORKSPACES_PER_TENANT", "8")
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn ferris-server");

        let base_url = format!("http://127.0.0.1:{http_port}");
        let client = reqwest::Client::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(resp) = client.get(format!("{base_url}/readyz")).send().await {
                if resp.status().is_success() {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "ferris-server at {base_url} did not become ready in time"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Self { child, base_url }
    }

    async fn stop(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

fn prepare_synthetic_checkout() -> (TempDir, PathBuf, PathBuf) {
    let dir = TempDir::new().unwrap();
    let root = dir.path();

    std::fs::write(
        root.join("MODULE.bazel"),
        "module(\n    name = \"demo_app\",\n    version = \"1.0.0\",\n)\n",
    )
    .unwrap();

    let fake_bin_dir = root.join("fake-bin");
    std::fs::create_dir_all(&fake_bin_dir).unwrap();

    let fake_git = fake_bin_dir.join("git");
    let git_script = r#"#!/bin/sh
set -eu
is_log=0
marker="---COMMIT---"
for arg in "$@"; do
  if [ "$arg" = "log" ]; then
    is_log=1
  fi
  case "$arg" in
    --pretty=format:*)
      marker="${arg#--pretty=format:}"
      ;;
  esac
done
if [ "$is_log" = "1" ]; then
  printf '%s\ncore/lib.rs\n\n%s\napp/main.rs\ncore/lib.rs\n' "$marker" "$marker"
  exit 0
fi
if [ "$1" = "rev-parse" ] && [ "${2:-}" = "--abbrev-ref" ]; then
  printf 'main\n'
  exit 0
fi
if [ "$1" = "rev-parse" ]; then
  printf '0123456789abcdef0123456789abcdef01234567\n'
  exit 0
fi
echo "unexpected git command: $*" >&2
exit 1
"#;
    std::fs::write(&fake_git, git_script).unwrap();
    let mut git_perms = std::fs::metadata(&fake_git).unwrap().permissions();
    git_perms.set_mode(0o755);
    std::fs::set_permissions(&fake_git, git_perms).unwrap();

    let fake_bazel = fake_bin_dir.join("fake-bazel");
    let script = r#"#!/bin/sh
set -eu
if [ "$1" = "query" ]; then
  cat <<'JSONL'
{"type":"SOURCE_FILE","sourceFile":{"name":"//app:main.rs"}}
{"type":"SOURCE_FILE","sourceFile":{"name":"//core:lib.rs"}}
{"type":"GENERATED_FILE","generatedFile":{"name":"//core:gen.rs","generatingRule":"//core:gen"}}
{"type":"RULE","rule":{"name":"//core:gen","ruleClass":"genrule","ruleInput":[],"ruleOutput":["//core:gen.rs"]}}
{"type":"RULE","rule":{"name":"//core:lib","ruleClass":"rust_library","ruleInput":["//core:lib.rs","//core:gen.rs","@ext//:pkg"]}}
{"type":"RULE","rule":{"name":"//core:lib_test","ruleClass":"rust_test","ruleInput":["//core:lib"]}}
{"type":"RULE","rule":{"name":"//app:server","ruleClass":"rust_binary","ruleInput":["//app:main.rs","//core:lib","@ext//:pkg"]}}
{"type":"RULE","rule":{"name":"//app:server.publish","ruleClass":"package_publish","attribute":[{"name":"tags","type":"STRING_LIST","stringListValue":["deliverable"]}],"ruleInput":["//app:server"]}}
JSONL
  exit 0
fi
if [ "$1" = "mod" ]; then
  cat <<'JSON'
{
  "key": "<root>",
  "name": "demo_app",
  "version": "1.0.0",
  "dependencies": [
    {
      "key": "rules_rust@0.70.0",
      "name": "rules_rust",
      "version": "0.70.0",
      "dependencies": [
        {
          "key": "platforms@1.0.0",
          "name": "platforms",
          "version": "1.0.0",
          "dependencies": []
        }
      ]
    }
  ]
}
JSON
  exit 0
fi
echo "unexpected bazel command: $*" >&2
exit 1
"#;
    std::fs::write(&fake_bazel, script).unwrap();
    let mut perms = std::fs::metadata(&fake_bazel).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_bazel, perms).unwrap();

    (dir, fake_bazel, fake_bin_dir)
}

async fn get_json(client: &reqwest::Client, url: &str, token: &str) -> Value {
    let body = client
        .get(url)
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    serde_json::from_str(&body).unwrap_or_else(|e| panic!("invalid JSON from {url}: {e}: {body}"))
}

async fn wait_for_ready_roots(
    client: &reqwest::Client,
    base_url: &str,
    workspace: &str,
    token: &str,
) -> Value {
    let url = format!("{base_url}/api/graphs/{workspace}/roots");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let resp = client.get(&url).bearer_auth(token).send().await.unwrap();
        if resp.status() == StatusCode::OK {
            let body = resp.text().await.unwrap();
            return serde_json::from_str(&body)
                .unwrap_or_else(|e| panic!("invalid JSON from {url}: {e}: {body}"));
        }
        assert!(
            resp.status() == StatusCode::SERVICE_UNAVAILABLE
                || resp.status() == StatusCode::NOT_FOUND,
            "unexpected status {} from {url}",
            resp.status()
        );
        assert!(
            Instant::now() < deadline,
            "workspace {workspace} did not become ready before deadline (last status {})",
            resp.status()
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

#[tokio::test]
async fn graph_cli_publish_query_tenancy_restart_and_s3_failover_e2e() {
    let (mock_s3, s3_endpoint, s3_handle) = start_mock_s3().await;
    let pvc_dir = TempDir::new().unwrap();
    let (checkout_dir, fake_bazel, fake_bin_dir) = prepare_synthetic_checkout();
    let server = RunningServer::start(pvc_dir.path(), &s3_endpoint).await;

    let path_env = match std::env::var_os("PATH") {
        Some(existing) => {
            let mut paths = vec![fake_bin_dir.clone()];
            paths.extend(std::env::split_paths(&existing));
            std::env::join_paths(paths).unwrap()
        }
        None => std::env::join_paths([&fake_bin_dir]).unwrap(),
    };

    let publish_out = TokioCommand::new(env_binary("RBE_CLI_BIN"))
        .args([
            "graph",
            "publish",
            "--api-url",
            &server.base_url,
            "--dir",
            checkout_dir.path().to_str().unwrap(),
            "--bazel",
            fake_bazel.to_str().unwrap(),
        ])
        .env("PATH", &path_env)
        .env("FERRIS_TOKEN", "alpha-secret")
        .output()
        .await
        .expect("run ferris-cli graph publish");
    assert!(
        publish_out.status.success(),
        "ferris-cli graph publish failed: stdout={} stderr={}",
        String::from_utf8_lossy(&publish_out.stdout),
        String::from_utf8_lossy(&publish_out.stderr),
    );
    let publish_stdout = String::from_utf8_lossy(&publish_out.stdout);
    assert!(
        publish_stdout.contains("workspace=demo_app"),
        "{publish_stdout}"
    );
    assert!(publish_stdout.contains("published="), "{publish_stdout}");

    let status_out = TokioCommand::new(env_binary("RBE_CLI_BIN"))
        .args([
            "graph",
            "status",
            "--api-url",
            &server.base_url,
            "--workspace",
            "demo_app",
        ])
        .env("FERRIS_TOKEN", "alpha-secret")
        .output()
        .await
        .expect("run ferris-cli graph status");
    assert!(status_out.status.success());
    let status_stdout = String::from_utf8_lossy(&status_out.stdout);
    assert!(status_stdout.contains("state=ready"), "{status_stdout}");

    let s3_keys = mock_s3.keys_with_prefix(&format!("{S3_PREFIX}/graphs/alpha/demo_app/"));
    assert_eq!(
        s3_keys.len(),
        2,
        "expected latest.snap.zst and meta.json in mock S3: {s3_keys:?}"
    );

    let client = reqwest::Client::new();

    let status_json = get_json(
        &client,
        &format!("{}/api/graphs/demo_app/status", server.base_url),
        "alpha-secret",
    )
    .await;
    assert_eq!(status_json["state"], "ready");
    assert_eq!(
        status_json["meta"]["summary"]["meta"]["git_available"],
        true
    );
    assert_eq!(
        status_json["meta"]["summary"]["meta"]["commit"],
        "0123456789abcdef0123456789abcdef01234567"
    );
    assert_eq!(status_json["meta"]["summary"]["meta"]["branch"], "main");
    assert_eq!(status_json["meta"]["summary"]["module_count"], 3);
    assert_eq!(status_json["meta"]["summary"]["deliverable_count"], 1);

    let deliverable_roots = get_json(
        &client,
        &format!(
            "{}/api/graphs/demo_app/roots?deliverables=true",
            server.base_url
        ),
        "alpha-secret",
    )
    .await;
    assert_eq!(deliverable_roots["total"], 1);
    assert_eq!(
        deliverable_roots["items"][0]["label"],
        "//app:server.publish"
    );
    assert_eq!(deliverable_roots["items"][0]["deliverable"], true);

    let roots_json = get_json(
        &client,
        &format!("{}/api/graphs/demo_app/roots", server.base_url),
        "alpha-secret",
    )
    .await;
    assert_eq!(roots_json["total"], 2);
    assert_eq!(roots_json["items"][0]["label"], "//app:server");

    let roots_with_tests = get_json(
        &client,
        &format!("{}/api/graphs/demo_app/roots?tests=true", server.base_url),
        "alpha-secret",
    )
    .await;
    assert_eq!(roots_with_tests["total"], 3);

    let children_json = get_json(
        &client,
        &format!(
            "{}/api/graphs/demo_app/children?label=//app:server&external=false",
            server.base_url
        ),
        "alpha-secret",
    )
    .await;
    assert_eq!(children_json["focus"]["label"], "//app:server");
    assert_eq!(children_json["total"], 2);

    let parents_json = get_json(
        &client,
        &format!(
            "{}/api/graphs/demo_app/parents?label=//core:lib",
            server.base_url
        ),
        "alpha-secret",
    )
    .await;
    assert_eq!(parents_json["total"], 2);

    let file_hotspots = get_json(
        &client,
        &format!(
            "{}/api/graphs/demo_app/hotspots?of=files&sort=changes",
            server.base_url
        ),
        "alpha-secret",
    )
    .await;
    assert_eq!(file_hotspots["git_available"], true);
    assert_eq!(file_hotspots["items"][0]["label"], "//core:lib.rs");
    assert_eq!(file_hotspots["items"][0]["changes"], 2);
    assert_eq!(file_hotspots["items"][0]["rank"], 1);

    let module_roots = get_json(
        &client,
        &format!(
            "{}/api/graphs/demo_app/roots?graph=modules",
            server.base_url
        ),
        "alpha-secret",
    )
    .await;
    assert_eq!(module_roots["total"], 1);
    let root_mod_label = module_roots["items"][0]["label"].as_str().unwrap();

    let module_children = get_json(
        &client,
        &format!(
            "{}/api/graphs/demo_app/children?graph=modules&label={root_mod_label}",
            server.base_url
        ),
        "alpha-secret",
    )
    .await;
    assert_eq!(module_children["items"][0]["label"], "rules_rust@0.70.0");

    let beta_list = get_json(
        &client,
        &format!("{}/api/graphs", server.base_url),
        "beta-secret",
    )
    .await;
    assert_eq!(beta_list["workspaces"].as_array().unwrap().len(), 0);

    let beta_cross_tenant = client
        .get(format!("{}/api/graphs/demo_app/roots", server.base_url))
        .bearer_auth("beta-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(beta_cross_tenant.status(), StatusCode::NOT_FOUND);

    let readonly_delete = client
        .delete(format!("{}/api/graphs/demo_app", server.base_url))
        .bearer_auth("alpha-ro-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(readonly_delete.status(), StatusCode::FORBIDDEN);

    let worker_get = client
        .get(format!("{}/api/graphs", server.base_url))
        .bearer_auth("worker-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(worker_get.status(), StatusCode::UNAUTHORIZED);

    let ui_page = client
        .get(format!("{}/graph", server.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(ui_page.status(), StatusCode::OK);

    let metrics_text = client
        .get(format!("{}/metrics", server.base_url))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics_text.contains("rbe_graph_workspaces 1"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("rbe_graph_memory_bytes "),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("rbe_graph_publishes_total{outcome=\"ok\"} 1"),
        "{metrics_text}"
    );

    server.stop().await;

    let restarted = RunningServer::start(pvc_dir.path(), &s3_endpoint).await;
    let after_pvc_restart =
        wait_for_ready_roots(&client, &restarted.base_url, "demo_app", "alpha-secret").await;
    assert_eq!(after_pvc_restart["items"][0]["label"], "//app:server");
    restarted.stop().await;

    let cold_pvc_dir = TempDir::new().unwrap();
    let failover = RunningServer::start(cold_pvc_dir.path(), &s3_endpoint).await;
    let after_s3_failover =
        wait_for_ready_roots(&client, &failover.base_url, "demo_app", "alpha-secret").await;
    assert_eq!(after_s3_failover["items"][0]["label"], "//app:server");
    failover.stop().await;

    s3_handle.abort();
}
