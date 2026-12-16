//! End-to-end test for OSS warm-runner isolation, `ferris-runner warm-helper`,
//! `ferris-runner warm-restore`, and the live tenant kill switch against the
//! real `ferris-server` binary and an in-process S3 server with separate
//! private and public buckets.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Write};
use std::net::Shutdown;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query as AxumQuery, State as AxumState};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use chrono::{Duration as ChronoDuration, Utc};
use rbe_bes::config::BesConfig;
use rbe_bes::storage::BesStorage;
use rbe_core::tenant::Tenant;
use rbe_core::types::DigestInfo;
use rbe_proto::build::bazel::build_event_stream::{
    build_event::Payload, build_finished::ExitCode, BuildEvent, BuildFinished, BuildMetadata,
    BuildStarted, OptionsParsed,
};
use tempfile::TempDir;
use tokio::process::{Child, Command as TokioCommand};

async fn seed_tenant_bes_profile(bes_dir: &Path, tenant: &str, job: &str, repo_url: &str) {
    let storage = BesStorage::new(BesConfig {
        data_dir: bes_dir.to_path_buf(),
        max_retention_days: None,
        ..Default::default()
    })
    .await
    .unwrap();
    let parsed_tenant = Tenant::parse(tenant).unwrap();
    for i in 0..6i64 {
        let id = format!("11111111-1111-1111-1111-00000000000{i}");
        storage.claim_tenant(&id, &parsed_tenant).await.unwrap();
        let start = Utc::now() - ChronoDuration::minutes(i + 1);
        let ts = |t: chrono::DateTime<Utc>| {
            Some(prost_types::Timestamp {
                seconds: t.timestamp(),
                nanos: 0,
            })
        };
        let metadata: HashMap<String, String> = [
            ("REPO_URL".to_string(), repo_url.to_string()),
            ("JOB_NAME".to_string(), job.to_string()),
        ]
        .into();
        for payload in [
            Payload::Started(BuildStarted {
                uuid: id.clone(),
                command: "build".to_string(),
                workspace_directory: "/home/runner/.cache/workspace".to_string(),
                start_time: ts(start),
                ..Default::default()
            }),
            Payload::BuildMetadata(BuildMetadata { metadata }),
            Payload::OptionsParsed(OptionsParsed {
                startup_options: vec!["--output_base=/home/runner/.cache/ob-react".to_string()],
                cmd_line: vec!["--nostamp".to_string()],
                explicit_cmd_line: vec!["--nostamp".to_string()],
                ..Default::default()
            }),
            Payload::Finished(BuildFinished {
                exit_code: Some(ExitCode {
                    name: "SUCCESS".to_string(),
                    code: 0,
                }),
                finish_time: ts(start + ChronoDuration::seconds(20)),
                ..Default::default()
            }),
        ] {
            storage
                .store_event(
                    &id,
                    BuildEvent {
                        payload: Some(payload),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        storage
            .store_event(
                &id,
                BuildEvent {
                    last_message: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    let flush_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let all_flushed = (0..6i64).all(|i| {
            let id = format!("11111111-1111-1111-1111-00000000000{i}");
            storage.config().summary_path(&id).exists()
        });
        if all_flushed {
            break;
        }
        assert!(
            Instant::now() < flush_deadline,
            "seeded BES summaries did not flush to disk"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[derive(Default)]
struct MockS3State {
    objects: Mutex<BTreeMap<(String, String), Bytes>>,
    private_cas_writes: Mutex<Vec<String>>,
}

async fn s3_list_bucket(
    AxumState(state): AxumState<Arc<MockS3State>>,
    AxumPath(bucket): AxumPath<String>,
    AxumQuery(params): AxumQuery<BTreeMap<String, String>>,
) -> impl IntoResponse {
    let prefix = params.get("prefix").cloned().unwrap_or_default();
    let guard = state.objects.lock().unwrap();
    let mut contents = String::new();
    for ((obj_bucket, key), data) in guard.iter() {
        if obj_bucket == &bucket && key.starts_with(&prefix) {
            contents.push_str(&format!(
                "<Contents><Key>{key}</Key><Size>{}</Size><LastModified>2026-01-01T00:00:00.000Z</LastModified></Contents>",
                data.len()
            ));
        }
    }
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{bucket}</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
    );
    (StatusCode::OK, [("content-type", "application/xml")], body)
}

async fn s3_get_object(
    AxumState(state): AxumState<Arc<MockS3State>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    match state.objects.lock().unwrap().get(&(bucket, key)).cloned() {
        Some(bytes) => (StatusCode::OK, bytes).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn s3_head_object(
    AxumState(state): AxumState<Arc<MockS3State>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    match state.objects.lock().unwrap().get(&(bucket, key)) {
        Some(bytes) => (
            StatusCode::OK,
            [("content-length", bytes.len().to_string())],
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn s3_put_object(
    AxumState(state): AxumState<Arc<MockS3State>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    body: Bytes,
) -> impl IntoResponse {
    if bucket == "private-cas" && (key.starts_with("cas/") || key.starts_with("ac/")) {
        state.private_cas_writes.lock().unwrap().push(key.clone());
    }
    state.objects.lock().unwrap().insert((bucket, key), body);
    (StatusCode::OK, [("etag", "\"mock-etag\"")])
}

async fn s3_delete_object(
    AxumState(state): AxumState<Arc<MockS3State>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    state.objects.lock().unwrap().remove(&(bucket, key));
    StatusCode::NO_CONTENT
}

async fn start_mock_s3() -> (String, Arc<MockS3State>) {
    let state = Arc::new(MockS3State::default());
    let app = Router::new()
        .route("/{bucket}", get(s3_list_bucket))
        .route(
            "/{bucket}/{*key}",
            get(s3_get_object)
                .head(s3_head_object)
                .put(s3_put_object)
                .delete(s3_delete_object),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (endpoint, state)
}

async fn start_mock_oidc() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}/oidc", listener.local_addr().unwrap());
    let discovery = serde_json::json!({
        "issuer": issuer,
        "jwks_uri": format!("{issuer}/jwks"),
    });
    let jwks = serde_json::json!({ "keys": [] });
    let app = Router::new()
        .route(
            "/oidc/.well-known/openid-configuration",
            get(move || {
                let discovery = discovery.clone();
                async move { axum::Json(discovery) }
            }),
        )
        .route(
            "/oidc/jwks",
            get(move || {
                let jwks = jwks.clone();
                async move { axum::Json(jwks) }
            }),
        );
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    issuer
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn write_oidc_config(path: &Path, issuer: &str, tenant_a_disabled: bool) {
    let cfg = serde_json::json!({
        "issuer": issuer,
        "audience": "https://rbe.example.test",
        "repos": [
            {
                "tenant": "gh-tenant-a",
                "repository_id": "1001",
                "repository_owner_id": "2001",
                "default_branch": "main",
                "allowed_workflow_ref_prefixes": ["org/repo-a/.github/workflows/ci.yml@"],
                "disabled": tenant_a_disabled,
                "allow_warm_runners": true
            },
            {
                "tenant": "gh-tenant-b",
                "repository_id": "1002",
                "repository_owner_id": "2002",
                "default_branch": "main",
                "allowed_workflow_ref_prefixes": ["org/repo-b/.github/workflows/ci.yml@"],
                "disabled": false,
                "allow_warm_runners": true
            }
        ]
    });
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, cfg.to_string()).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

struct ServerGuard {
    child: Child,
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

async fn wait_for_ready(http_url: &str, child: &mut Child, log_path: &Path) {
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(log_path).unwrap_or_default();
            panic!("ferris-server exited early with {status}:\n{logs}");
        }
        if let Ok(resp) = client.get(format!("{http_url}/readyz")).send().await {
            if resp.status().is_success() {
                if let Ok(targets_resp) = client
                    .get(format!("{http_url}/api/targets"))
                    .bearer_auth("operator-secret")
                    .send()
                    .await
                {
                    if targets_resp.status().is_success() {
                        if let Ok(bytes) = targets_resp.bytes().await {
                            if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                                if body.get("loading") != Some(&serde_json::Value::Bool(true)) {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        }
        if Instant::now() >= deadline {
            let logs = std::fs::read_to_string(log_path).unwrap_or_default();
            panic!("ferris-server did not become ready at {http_url}:\n{logs}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn send_raw_socket(sock: &Path, payload: &str) -> serde_json::Value {
    let mut stream = UnixStream::connect(sock).expect("connect to warm-helper socket");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(payload.as_bytes()).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(Shutdown::Write);
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    serde_json::from_str(line.trim()).expect("valid JSON response from warm-helper")
}

#[tokio::test]
async fn warm_helper_and_tenant_isolation_e2e() {
    let server_bin = PathBuf::from(std::env::var("RBE_SERVER_BIN").expect("RBE_SERVER_BIN"));
    let runner_bin = PathBuf::from(std::env::var("RBE_SNAPSHOT_BIN").expect("RBE_SNAPSHOT_BIN"));

    let temp = TempDir::new().unwrap();
    let (s3_endpoint, s3_state) = start_mock_s3().await;
    let oidc_issuer = start_mock_oidc().await;
    let oidc_cfg_path = temp.path().join("github-oidc.json");
    write_oidc_config(&oidc_cfg_path, &oidc_issuer, false);

    let bes_dir = temp.path().join("bes");
    seed_tenant_bes_profile(
        &bes_dir,
        "gh-tenant-a",
        "react",
        "https://github.com/org/repo-a",
    )
    .await;

    let grpc_port = free_port();
    let http_port = free_port();
    let http_url = format!("http://127.0.0.1:{http_port}");

    let log_path = temp.path().join("server.log");
    let stdout_log = std::fs::File::create(&log_path).unwrap();
    let stderr_log = stdout_log.try_clone().unwrap();

    let mut child = TokioCommand::new(&server_bin)
        .env("FERRIS_PORT", grpc_port.to_string())
        .env("FERRIS_HTTP_PORT", http_port.to_string())
        .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
        .env("FERRIS_CACHE_DIR", temp.path().join("cas"))
        .env("FERRIS_BES_DATA_DIR", &bes_dir)
        .env("FERRIS_AUTH_ENABLED", "true")
        .env("FERRIS_GRPC_AUTH_ENABLED", "true")
        .env("FERRIS_AUTH_STATIC_TOKENS", "operator-secret")
        .env(
            "FERRIS_AUTH_WARM_PRODUCER_TOKENS",
            "gh-tenant-a:prod-a,gh-tenant-b:prod-b",
        )
        .env(
            "FERRIS_AUTH_WARM_READER_TOKENS",
            "gh-tenant-a:read-a,gh-tenant-b:read-b",
        )
        .env("FERRIS_GITHUB_OIDC_CONFIG", &oidc_cfg_path)
        .env("FERRIS_CAS_S3_BUCKET", "private-cas")
        .env("FERRIS_PUBLIC_CAS_S3_BUCKET", "public-cas")
        .env("AWS_ENDPOINT", &s3_endpoint)
        .env("AWS_ALLOW_HTTP", "true")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .stdout(Stdio::from(stdout_log))
        .stderr(Stdio::from(stderr_log))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ferris-server");
    wait_for_ready(&http_url, &mut child, &log_path).await;
    let _guard = ServerGuard { child };

    let http = reqwest::Client::new();
    let chunk = Bytes::from_static(b"tenant-a-warm-image-chunk-payload");
    let digest = DigestInfo::from_bytes(&chunk);
    let blob_path = format!(
        "{http_url}/api/cas/blobs/{}/{}",
        digest.hash_to_string(),
        digest.size
    );

    let put_resp = http
        .put(&blob_path)
        .bearer_auth("prod-a")
        .body(chunk.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::NO_CONTENT);

    let private_writes = s3_state.private_cas_writes.lock().unwrap().clone();
    assert!(
        private_writes.is_empty(),
        "OSS producer must never write to the private CAS bucket, got: {private_writes:?}"
    );
    assert!(
        s3_state
            .objects
            .lock()
            .unwrap()
            .keys()
            .any(|(bucket, key)| bucket == "public-cas" && key.starts_with("gh-tenant-a/")),
        "tenant-a chunk must land under public-cas/gh-tenant-a/"
    );

    let acquire_body = serde_json::to_vec(&serde_json::json!({
        "producer": "oss-prod-a-1",
        "repos": ["https://github.com/org/repo-a"],
        "cache_dir": "/home/runner/.cache"
    }))
    .unwrap();
    let acquire_resp = http
        .post(format!("{http_url}/api/warm-leases"))
        .bearer_auth("prod-a")
        .header("content-type", "application/json")
        .body(acquire_body)
        .send()
        .await
        .unwrap();
    assert_eq!(acquire_resp.status(), StatusCode::OK);
    let acquired: serde_json::Value =
        serde_json::from_slice(&acquire_resp.bytes().await.unwrap()).unwrap();
    let profile_id = acquired["profile"]["id"]
        .as_str()
        .unwrap_or_else(|| {
            panic!("tenant-a producer must lease the seeded react profile: {acquired}")
        })
        .to_string();

    let lease_body = serde_json::json!({
        "producer": "oss-prod-a-1",
        "current": profile_id,
        "repos": ["https://github.com/org/repo-a"],
        "cache_dir": "/home/runner/.cache",
        "published": {
            "image": "warm/gh-tenant-a/react-profile/gen-1",
            "commit": "0123456789abcdef0123456789abcdef01234567",
            "generation": "1"
        }
    });
    let lease_bytes = serde_json::to_vec(&lease_body).unwrap();
    let lease_resp = http
        .post(format!("{http_url}/api/warm-leases"))
        .bearer_auth("prod-a")
        .header("content-type", "application/json")
        .body(lease_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(lease_resp.status(), StatusCode::OK);

    let reader_a_image = http
        .get(format!("{http_url}/api/warm-images"))
        .bearer_auth("read-a")
        .query(&[("job", "react"), ("repo", "https://github.com/org/repo-a")])
        .send()
        .await
        .unwrap();
    assert_eq!(reader_a_image.status(), StatusCode::OK);
    let image_json: serde_json::Value =
        serde_json::from_slice(&reader_a_image.bytes().await.unwrap()).unwrap();
    assert_eq!(image_json["image"], "warm/gh-tenant-a/react-profile/gen-1");

    let urls_req = serde_json::json!({
        "digests": [{ "hash": digest.hash_to_string(), "size_bytes": digest.size }]
    });
    let urls_body = serde_json::to_vec(&urls_req).unwrap();
    let reader_a_urls = http
        .post(format!("{http_url}/api/cas/urls"))
        .bearer_auth("read-a")
        .header("content-type", "application/json")
        .body(urls_body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(reader_a_urls.status(), StatusCode::OK);
    let urls_a: serde_json::Value =
        serde_json::from_slice(&reader_a_urls.bytes().await.unwrap()).unwrap();
    let signed_url = urls_a["urls"][0]["url"]
        .as_str()
        .expect("tenant-a reader must receive presigned GET URL");
    let downloaded = http
        .get(signed_url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(downloaded, chunk);

    let reader_b_image = http
        .get(format!("{http_url}/api/warm-images"))
        .bearer_auth("read-b")
        .query(&[("job", "react"), ("repo", "https://github.com/org/repo-a")])
        .send()
        .await
        .unwrap();
    assert_eq!(reader_b_image.status(), StatusCode::NOT_FOUND);

    let reader_b_urls = http
        .post(format!("{http_url}/api/cas/urls"))
        .bearer_auth("read-b")
        .header("content-type", "application/json")
        .body(urls_body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(reader_b_urls.status(), StatusCode::OK);
    let urls_b: serde_json::Value =
        serde_json::from_slice(&reader_b_urls.bytes().await.unwrap()).unwrap();
    assert!(urls_b["urls"][0]["url"].is_null());

    assert_eq!(
        http.post(format!("{http_url}/api/warm-leases"))
            .bearer_auth("read-a")
            .header("content-type", "application/json")
            .body(lease_bytes.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http.put(&blob_path)
            .bearer_auth("read-a")
            .body(chunk.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http.put(format!("{http_url}/api/graphs/g1"))
            .bearer_auth("read-a")
            .body("x")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    let loose_token = temp.path().join("loose-token");
    std::fs::write(&loose_token, "read-b\n").unwrap();
    std::fs::set_permissions(&loose_token, std::fs::Permissions::from_mode(0o644)).unwrap();
    let rejected_start = TokioCommand::new(&runner_bin)
        .args([
            "warm-helper",
            "--socket",
            temp.path().join("unused.sock").to_str().unwrap(),
            "--repo",
            "https://github.com/org/repo-b",
            "--token-file",
            loose_token.to_str().unwrap(),
            "--exit-after-restore",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        !rejected_start.status.success(),
        "warm-helper must reject a world-readable token file"
    );

    let strict_token = temp.path().join("warm-reader-b.token");
    std::fs::write(&strict_token, "read-b\n").unwrap();
    std::fs::set_permissions(&strict_token, std::fs::Permissions::from_mode(0o400)).unwrap();
    let sock_path = temp.path().join("restore.sock");
    let scratch_dir = temp.path().join("scratch");
    std::fs::create_dir_all(&scratch_dir).unwrap();

    let mut helper = TokioCommand::new(&runner_bin)
        .args([
            "warm-helper",
            "--socket",
            sock_path.to_str().unwrap(),
            "--repo",
            "https://github.com/org/repo-b",
            "--token-file",
            strict_token.to_str().unwrap(),
            "--exit-after-restore",
        ])
        .env("FERRIS_API_URL", &http_url)
        .env("FERRIS_SCRATCH", &scratch_dir)
        .env("FERRIS_CENTRAL_DIR", temp.path().join("central"))
        .env("FERRIS_METRICS_DIR", temp.path().join("metrics"))
        .env_remove("FERRIS_CI_TOKEN")
        .env_remove("FERRIS_TOKEN")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ferris-runner warm-helper");

    let sock_deadline = Instant::now() + Duration::from_secs(10);
    while !sock_path.exists() {
        assert!(
            Instant::now() < sock_deadline,
            "restore.sock did not appear"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let bad_resp = send_raw_socket(&sock_path, "{\"job_type\":\"../escape\"}\n");
    assert_eq!(bad_resp["code"], 400);
    let spoof_repo = send_raw_socket(
        &sock_path,
        "{\"job_type\":\"react\",\"repo\":\"https://github.com/org/repo-a\"}\n",
    );
    assert_eq!(spoof_repo["code"], 400);

    let restore_out = TokioCommand::new(&runner_bin)
        .args([
            "warm-restore",
            "--socket",
            sock_path.to_str().unwrap(),
            "react",
        ])
        .env_remove("FERRIS_CI_TOKEN")
        .env_remove("FERRIS_TOKEN")
        .output()
        .await
        .unwrap();
    assert!(
        restore_out.status.success(),
        "warm-restore should exit 0 on cold fallback: {}",
        String::from_utf8_lossy(&restore_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&restore_out.stderr).contains("starts cold"),
        "tenant-b must not see tenant-a warm image: {}",
        String::from_utf8_lossy(&restore_out.stderr)
    );

    let helper_status = helper.wait().await.unwrap();
    assert!(helper_status.success());
    assert!(
        !sock_path.exists(),
        "warm-helper must unlink restore.sock immediately after handling one restore"
    );

    let second_restore = TokioCommand::new(&runner_bin)
        .args([
            "warm-restore",
            "--socket",
            sock_path.to_str().unwrap(),
            "react",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        !second_restore.status.success(),
        "second warm-restore must fail after socket unlink"
    );

    write_oidc_config(&oidc_cfg_path, &oidc_issuer, true);
    let kill_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let status = http
            .get(format!("{http_url}/api/warm-images"))
            .bearer_auth("read-a")
            .query(&[("job", "react"), ("repo", "https://github.com/org/repo-a")])
            .send()
            .await
            .unwrap()
            .status();
        if status == StatusCode::FORBIDDEN {
            break;
        }
        assert!(
            Instant::now() < kill_deadline,
            "kill switch did not take effect within 15s (last status {status})"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    assert_eq!(
        http.post(format!("{http_url}/api/cas/urls"))
            .bearer_auth("read-a")
            .header("content-type", "application/json")
            .body(urls_body)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http.post(format!("{http_url}/api/warm-leases"))
            .bearer_auth("prod-a")
            .header("content-type", "application/json")
            .body(lease_bytes)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http.put(&blob_path)
            .bearer_auth("prod-a")
            .body(chunk)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
}
