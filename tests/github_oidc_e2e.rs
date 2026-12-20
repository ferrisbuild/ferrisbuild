//! End-to-end test for GitHub Actions OIDC authentication: boots the real
//! `ferris-server` binary against an in-process mock GitHub OIDC HTTP server
//! (discovery + JWKS) and verifies real gRPC REAPI, Remote Asset, and HTTP
//! authorization behavior alongside static tokens.

use std::collections::HashMap;
use std::io::Cursor;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query as AxumQuery, State as AxumState};
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use chrono::{Duration as ChronoDuration, Utc};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
use prost::Message as _;
use prost_types::Any;
use rbe_core::grpc_credentials::BearerAuth;
use rbe_core::types::DigestInfo;
use rbe_graph::{build_snapshot, encode_zstd, parse_bazel_query, parse_mod_graph, SnapshotMeta};
use rbe_proto::build::bazel::build_event_stream::workspace_status::Item as WorkspaceStatusItem;
use rbe_proto::build::bazel::build_event_stream::{
    build_event::Payload as BesPayload, build_finished::ExitCode, file::File as BesFileLocation,
    ActionExecuted, BuildEvent as BazelBuildEvent, BuildFinished, BuildMetadata, BuildStarted,
    File as BesFile, UnstructuredCommandLine, WorkspaceStatus,
};
use rbe_proto::build::bazel::remote::asset::v1::{fetch_client::FetchClient, FetchBlobRequest};
use rbe_proto::build::bazel::remote::execution::v2::{
    action_cache_client::ActionCacheClient, batch_update_blobs_request,
    capabilities_client::CapabilitiesClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
    execution_client::ExecutionClient, platform::Property as PlatformProperty, Action,
    ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Command as ReapiCommand, Digest,
    ExecuteRequest, ExecuteResponse, FindMissingBlobsRequest, GetActionResultRequest,
    GetCapabilitiesRequest, OutputFile, Platform, UpdateActionResultRequest,
};
use rbe_proto::ferris::rbe::worker::{
    server_message, worker_message, worker_service_client::WorkerServiceClient,
    ExecutionResult as ProtoExecutionResult, NetworkAccess, WorkerCapabilities, WorkerMessage,
    WorkerRegistration,
};
use rbe_proto::google::bytestream::{
    byte_stream_client::ByteStreamClient, ReadRequest, WriteRequest,
};
use rbe_proto::google::devtools::build::v1::publish_build_event_client::PublishBuildEventClient;
use rbe_proto::google::devtools::build::v1::{
    build_event::{BuildComponentStreamFinished, Event as GoogleBuildEventKind},
    BuildEvent as GoogleBuildEvent, OrderedBuildEvent, PublishBuildToolEventStreamRequest,
    StreamId,
};
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::process::{Child, Command as TokioCommand};
use tonic::transport::Channel;
use tonic::Code;

const GITHUB_TEST_KEY: &str = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAw2VmXNazyQSIeNowef9Y7mZ3+zy4b9iyNbAlNMZAglXX8FOs\nuWNJiPF0ytN4gp7k2V4BiROGu9ITqpM8UVwq6Ucubbu15IFipk+xDp5cp0KwgYyN\nxuWPyE48DiW0HDu3ZIyUgM3eRoat6EoLqNoiAqBwSGeoGn7q9ahH1kq7vcZ00o2w\n9VeJ3eYiWoVa2joZRloKoNH0bPPqVgWsb4OIdXyhN7zob4EOswH0Fpe/Qi2dpcnh\nGiBsXq6fAhePYmvNjEHU/vVhLJCLvzBN5nk26ggVYsYMbWNr/3uWBX32UIbloA7y\n7MzcC+UXzC3XNMKr3zfS01yUdxJpUrFKgCKi+QIDAQABAoIBAC4xGXrXEtdxp+WS\nByXAFMD/HlwZZayjOLXyd0k7mOJ28r6QuWN2MlsaYbbVOUb/0zADxi8mm5JpPlbz\nya2eMVLGjhZI6t4jLDQO4NeI3nR4Eov9s0KS4GPFAvOBPEv0Xg16Il00zdg0XIZu\ngsUfFC00ynaDcr0YxejfKGRjdHCPQQYi8y+LQg020qSaSijspX8g7CVdMJDeY+Ac\nr4TSAO4bMsAWJLChbJAYXqxVhQ6HVNRoK2I/cgqFJjK6+08pQieSoJ9+KSn5Qjxy\nlpQi50R+JhcgIy6KnEVXmMQlHia5JPCRZvaz/QIYbzKzNCIn3Oz/24Ybk3dqDSmU\nJSLkY9ECgYEA7BmcTSRJ4X4Pt2+k0y39UAWMKv56AhmK+4zbUEiBxcXtHNsrMTkK\nIugtHyvdXybXLoEMnMfMcZ7vVHz3AqDsCoS/b4GTbPB1ln5R8IquurP3CMUJjap9\nSa9m+Bsqu1Mm+I5BCWyfE71rCTJ2SYHRM4qD6To5WCYmUXw54gnRb+UCgYEA092C\nk886efOo4YiHntXY2DG2EzdQj8twH+9ohx8y+Mx5iwQSExqrgzB8UZNlzRyz4rr4\nyc8NCffCUc8VcgB2Cm45Pkb9lDKMNQ5K9RDymQnPPiIA/zRadpV7V5yZnbRNcRTO\nVTuXF5GfEKWsZyCC4FUnCkyIWbpu7xSGIqIDbYUCgYB6uIEu88rXQ6BFt+lTv5bo\nzkliW63tg3tjb37bxyR1OYEbO6zCxCRJqqcxiapieBznVjrJD21sLbG3F9GI8z5d\n5UxgWFjaCk8Er5pFzsAt2bdxPoHNui2vbFW4Zt6aSgl6ru6NSIGTUCTfvfQQF0M3\naCtSwmnmMMZAGrM3k+TiJQKBgQCdp7gDRbG+DhMdwPsqtvcl6dgTdJX+auSE3yJp\nak4D1iSbzeulS7NVbD8WdRjMCQ/TKE753ZlWUYfIWNEchDtSh7MRJMKOBQ9Qa9Jb\nisD8INCW67bSMaMfmxytlVq6f/EgtNrVkgJdB3/WY3JnS0oYpUTn5QuRuanTPvKR\n0v26AQKBgGdEYELf9xOjdBOvn0q2SSBa1EetFmVQ0XPt5GaNpkOzGYBjS9i6i/Xs\nWVSBHEhM0VzxOBo14r9ONNew2qbDTJAE+cPIdoAZFrWoOFxD5p0qQcpOLvCikdAy\nRUhpP/qlIc9yJYjsdKC9ihcC8L9PP+C7NTuwUM498iy5m5KiIWL0\n-----END RSA PRIVATE KEY-----\n";

const GITHUB_TEST_KEY_MODULUS: &str = "w2VmXNazyQSIeNowef9Y7mZ3-zy4b9iyNbAlNMZAglXX8FOsuWNJiPF0ytN4gp7k2V4BiROGu9ITqpM8UVwq6Ucubbu15IFipk-xDp5cp0KwgYyNxuWPyE48DiW0HDu3ZIyUgM3eRoat6EoLqNoiAqBwSGeoGn7q9ahH1kq7vcZ00o2w9VeJ3eYiWoVa2joZRloKoNH0bPPqVgWsb4OIdXyhN7zob4EOswH0Fpe_Qi2dpcnhGiBsXq6fAhePYmvNjEHU_vVhLJCLvzBN5nk26ggVYsYMbWNr_3uWBX32UIbloA7y7MzcC-UXzC3XNMKr3zfS01yUdxJpUrFKgCKi-Q";

const AUDIENCE: &str = "https://rbe.example.com";
const TENANT: &str = "gh-rules-vite";
const READONLY_TENANT: &str = "gh-readonly-demo";

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

async fn start_mock_github_oidc() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}/github", listener.local_addr().unwrap());
    let discovery = serde_json::json!({
        "issuer": issuer,
        "jwks_uri": format!("{issuer}/jwks"),
    });
    let jwks = serde_json::json!({
        "keys": [{
            "kid": "gh-e2e",
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "n": GITHUB_TEST_KEY_MODULUS,
            "e": "AQAB",
        }]
    });
    let app = Router::new()
        .route(
            "/github/.well-known/openid-configuration",
            get(move || {
                let discovery = discovery.clone();
                async move { axum::Json(discovery) }
            }),
        )
        .route(
            "/github/jwks",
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

fn sign_github_jwt(issuer: &str, aud: &str, event: &str, git_ref: &str) -> String {
    sign_github_jwt_for(
        issuer,
        aud,
        "1398659858",
        "13787208",
        "xangcastle/rules_vite/.github/workflows/ferris-ci.yml",
        event,
        git_ref,
    )
}

fn sign_github_jwt_for(
    issuer: &str,
    aud: &str,
    repository_id: &str,
    repository_owner_id: &str,
    workflow: &str,
    event: &str,
    git_ref: &str,
) -> String {
    let now = unix_now();
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some("gh-e2e".to_string());
    let key = EncodingKey::from_rsa_pem(GITHUB_TEST_KEY.as_bytes()).unwrap();
    let claims = serde_json::json!({
        "iss": issuer,
        "aud": aud,
        "nbf": now - 10,
        "exp": now + 300,
        "repository_id": repository_id,
        "repository_owner_id": repository_owner_id,
        "event_name": event,
        "ref": git_ref,
        "job_workflow_ref": format!("{workflow}@{git_ref}"),
        "run_id": "9001",
    });
    jsonwebtoken::encode(&header, &claims, &key).unwrap()
}

struct RunningServer {
    _dir: TempDir,
    child: Child,
    grpc_channel: Channel,
    http_base: String,
    config_path: PathBuf,
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

fn github_oidc_config_json(
    github_issuer: &str,
    primary_disabled: bool,
    public_bes: bool,
) -> Vec<u8> {
    let config = serde_json::json!({
        "issuer": github_issuer,
        "audience": AUDIENCE,
        "repos": [
            {
                "tenant": TENANT,
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "default_branch": "main",
                "allowed_workflow_ref_prefixes": [
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
                ],
                "disabled": primary_disabled,
                "public_bes": public_bes,
                "max_cpu_minutes_per_day": 60
            },
            {
                "tenant": READONLY_TENANT,
                "repository_id": "246810",
                "repository_owner_id": "13579",
                "default_branch": "main",
                "pr_role": "read_only",
                "allowed_workflow_ref_prefixes": [
                    "example-org/readonly-demo/.github/workflows/ci.yml@"
                ]
            }
        ]
    });
    serde_json::to_vec(&config).unwrap()
}

async fn start_server(github_issuer: &str) -> RunningServer {
    start_server_with_public_bes(github_issuer, false).await
}

async fn start_server_with_public_bes(github_issuer: &str, public_bes: bool) -> RunningServer {
    start_server_configured(github_issuer, public_bes, &[]).await
}

async fn start_server_configured(
    github_issuer: &str,
    public_bes: bool,
    extra_env: &[(&str, &str)],
) -> RunningServer {
    let bin = PathBuf::from(std::env::var("RBE_SERVER_BIN").expect("RBE_SERVER_BIN is not set"));
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("github-oidc.json");
    std::fs::write(
        &config_path,
        github_oidc_config_json(github_issuer, false, public_bes),
    )
    .unwrap();

    let grpc_port = free_port();
    let http_port = free_port();
    let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
    let err_log = log.try_clone().unwrap();

    let mut child = TokioCommand::new(&bin)
        .env("FERRIS_PORT", grpc_port.to_string())
        .env("FERRIS_HTTP_PORT", http_port.to_string())
        .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
        .env("FERRIS_CACHE_DIR", dir.path().join("cache"))
        .env("FERRIS_BES_DATA_DIR", dir.path().join("bes"))
        .env("FERRIS_AUTH_ENABLED", "true")
        .env("FERRIS_GRPC_AUTH_ENABLED", "true")
        .env("FERRIS_AUTH_STATIC_TOKENS", "ci-machine-token")
        .env(
            "FERRIS_AUTH_WORKER_TOKENS",
            "worker-machine-token,@public:public-worker-token",
        )
        .env("FERRIS_TENANT_MAX_CPU_MINUTES_PER_DAY", "*=120")
        .env("FERRIS_GITHUB_OIDC_CONFIG", &config_path)
        .envs(extra_env.iter().copied())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err_log))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ferris-server");

    let http_base = format!("http://127.0.0.1:{http_port}");
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(dir.path().join("server.log")).unwrap_or_default();
            panic!("ferris-server exited early with {status}:\n{logs}");
        }
        if let Ok(resp) = client.get(format!("{http_base}/readyz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting for /readyz");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let grpc_channel = Channel::from_shared(format!("http://127.0.0.1:{grpc_port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    RunningServer {
        _dir: dir,
        child,
        grpc_channel,
        http_base,
        config_path,
    }
}

#[tokio::test]
async fn real_server_enforces_github_oidc_grpc_allowlist_and_blocks_http() {
    let github_issuer = start_mock_github_oidc().await;
    let server = start_server(&github_issuer).await;

    let push_jwt = sign_github_jwt(&github_issuer, AUDIENCE, "push", "refs/heads/main");
    let pr_jwt = sign_github_jwt(
        &github_issuer,
        AUDIENCE,
        "pull_request",
        "refs/pull/42/merge",
    );
    let pr_target_jwt = sign_github_jwt(
        &github_issuer,
        AUDIENCE,
        "pull_request_target",
        "refs/heads/main",
    );
    let wrong_aud_jwt = sign_github_jwt(
        &github_issuer,
        "https://wrong-aud.example.com",
        "push",
        "refs/heads/main",
    );

    let push_auth = BearerAuth::new(Some(&push_jwt)).unwrap();
    let mut caps =
        CapabilitiesClient::with_interceptor(server.grpc_channel.clone(), push_auth.clone());
    caps.get_capabilities(GetCapabilitiesRequest {
        instance_name: TENANT.to_string(),
    })
    .await
    .expect("push JWT must reach Capabilities");

    let mut cas = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        push_auth.clone(),
    );
    cas.find_missing_blobs(FindMissingBlobsRequest {
        instance_name: TENANT.to_string(),
        blob_digests: vec![],
        digest_function: 0,
    })
    .await
    .expect("push JWT must reach CAS");

    let empty_digest = Digest {
        hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string(),
        size_bytes: 0,
    };
    let mut ac_push =
        ActionCacheClient::with_interceptor(server.grpc_channel.clone(), push_auth.clone());
    ac_push
        .update_action_result(UpdateActionResultRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(empty_digest.clone()),
            action_result: Some(ActionResult::default()),
            results_cache_policy: None,
            digest_function: 0,
        })
        .await
        .expect("push JWT with Role::Client must write tenant Action Cache");

    let other_tenant_err = ac_push
        .get_action_result(GetActionResultRequest {
            instance_name: "other-tenant".to_string(),
            action_digest: Some(empty_digest.clone()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        other_tenant_err.code(),
        Code::PermissionDenied,
        "GitHub JWT must not access another tenant's Action Cache"
    );

    let mut fetch = FetchClient::with_interceptor(server.grpc_channel.clone(), push_auth);
    let fetch_err = fetch
        .fetch_blob(FetchBlobRequest {
            instance_name: TENANT.to_string(),
            uris: vec!["http://169.254.169.254/latest/meta-data/".to_string()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        fetch_err.code(),
        Code::PermissionDenied,
        "RemoteAsset/FetchBlob must be denied for GitHub OIDC"
    );

    let pr_auth = BearerAuth::new(Some(&pr_jwt)).unwrap();
    let mut ac_pr = ActionCacheClient::with_interceptor(server.grpc_channel.clone(), pr_auth);
    ac_pr
        .get_action_result(GetActionResultRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(empty_digest.clone()),
            ..Default::default()
        })
        .await
        .expect("same-repo PR JWT must read tenant Action Cache");
    let pr_write_err = ac_pr
        .update_action_result(UpdateActionResultRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(empty_digest.clone()),
            action_result: Some(ActionResult::default()),
            results_cache_policy: None,
            digest_function: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(
        pr_write_err.code(),
        Code::PermissionDenied,
        "same-repo PR JWT (Role::Developer) must not write Action Cache"
    );

    let pr_target_auth = BearerAuth::new(Some(&pr_target_jwt)).unwrap();
    let mut cas_pr_target = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        pr_target_auth,
    );
    let pr_target_err = cas_pr_target
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: TENANT.to_string(),
            blob_digests: vec![],
            digest_function: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(pr_target_err.code(), Code::PermissionDenied);

    let wrong_aud_auth = BearerAuth::new(Some(&wrong_aud_jwt)).unwrap();
    let mut cas_wrong_aud = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        wrong_aud_auth,
    );
    let wrong_aud_err = cas_wrong_aud
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: TENANT.to_string(),
            blob_digests: vec![],
            digest_function: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(wrong_aud_err.code(), Code::Unauthenticated);

    let static_auth = BearerAuth::new(Some("ci-machine-token")).unwrap();
    let mut cas_static = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        static_auth.clone(),
    );
    cas_static
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: String::new(),
            blob_digests: vec![],
            digest_function: 0,
        })
        .await
        .expect("static token must keep working without tenancy");

    let mut ac_static =
        ActionCacheClient::with_interceptor(server.grpc_channel.clone(), static_auth);
    let shared_ac_err = ac_static
        .get_action_result(GetActionResultRequest {
            instance_name: String::new(),
            action_digest: Some(empty_digest),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        shared_ac_err.code(),
        Code::NotFound,
        "ActionResult written by GitHub tenant must not be visible in Tenant::shared()"
    );

    let http = reqwest::Client::new();
    for (method, path) in [
        (reqwest::Method::GET, "/api/stats"),
        (reqwest::Method::GET, "/api/blobs/deadbeef/1"),
        (reqwest::Method::POST, "/api/cas/urls"),
        (reqwest::Method::GET, "/api/workers"),
        (reqwest::Method::GET, "/api/sandboxes"),
        (reqwest::Method::GET, "/api/ws"),
        (reqwest::Method::POST, "/mcp"),
    ] {
        let resp = http
            .request(method, format!("{}{path}", server.http_base))
            .bearer_auth(&push_jwt)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::FORBIDDEN,
            "GitHub JWT must be refused with 403 on HTTP {path}"
        );
    }

    let static_http = http
        .get(format!("{}/api/stats", server.http_base))
        .bearer_auth("ci-machine-token")
        .send()
        .await
        .unwrap();
    assert_eq!(static_http.status(), reqwest::StatusCode::OK);

    let readonly_jwt = sign_github_jwt_for(
        &github_issuer,
        AUDIENCE,
        "246810",
        "13579",
        "example-org/readonly-demo/.github/workflows/ci.yml",
        "pull_request",
        "refs/pull/5/merge",
    );
    let readonly_auth = BearerAuth::new(Some(&readonly_jwt)).unwrap();
    let mut ro_caps =
        CapabilitiesClient::with_interceptor(server.grpc_channel.clone(), readonly_auth.clone());
    ro_caps
        .get_capabilities(GetCapabilitiesRequest {
            instance_name: READONLY_TENANT.to_string(),
        })
        .await
        .expect("Role::ReadOnly must reach GetCapabilities");

    let mut ro_cas = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        readonly_auth.clone(),
    );
    ro_cas
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: READONLY_TENANT.to_string(),
            blob_digests: vec![],
            digest_function: 0,
        })
        .await
        .expect("Role::ReadOnly must reach FindMissingBlobs");
    let ro_write_cas = ro_cas
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: READONLY_TENANT.to_string(),
            requests: vec![],
            digest_function: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(ro_write_cas.code(), Code::PermissionDenied);

    let mut ro_ac =
        ActionCacheClient::with_interceptor(server.grpc_channel.clone(), readonly_auth.clone());
    let ro_ac_read = ro_ac
        .get_action_result(GetActionResultRequest {
            instance_name: READONLY_TENANT.to_string(),
            action_digest: Some(Digest {
                hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                    .to_string(),
                size_bytes: 0,
            }),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        ro_ac_read.code(),
        Code::NotFound,
        "Role::ReadOnly must reach GetActionResult (miss -> NotFound)"
    );
    let ro_ac_write = ro_ac
        .update_action_result(UpdateActionResultRequest {
            instance_name: READONLY_TENANT.to_string(),
            action_digest: Some(Digest {
                hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                    .to_string(),
                size_bytes: 0,
            }),
            action_result: Some(ActionResult::default()),
            results_cache_policy: None,
            digest_function: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(ro_ac_write.code(), Code::PermissionDenied);

    let mut ro_exec =
        ExecutionClient::with_interceptor(server.grpc_channel.clone(), readonly_auth.clone());
    let ro_exec_err = ro_exec
        .execute(ExecuteRequest {
            instance_name: READONLY_TENANT.to_string(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(ro_exec_err.code(), Code::PermissionDenied);

    let mut ro_fetch = FetchClient::with_interceptor(server.grpc_channel.clone(), readonly_auth);
    let ro_fetch_err = ro_fetch
        .fetch_blob(FetchBlobRequest {
            instance_name: READONLY_TENANT.to_string(),
            uris: vec!["https://example.com/archive.tar.gz".to_string()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(ro_fetch_err.code(), Code::PermissionDenied);

    std::fs::write(
        &server.config_path,
        github_oidc_config_json(&github_issuer, true, false),
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;

    let killed_err = cas
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: TENANT.to_string(),
            blob_digests: vec![],
            digest_function: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(
        killed_err.code(),
        Code::PermissionDenied,
        "live kill switch must revoke cached push JWT without server restart"
    );

    ro_caps
        .get_capabilities(GetCapabilitiesRequest {
            instance_name: READONLY_TENANT.to_string(),
        })
        .await
        .expect("kill switch on one tenant must not disable other tenants");

    std::fs::write(
        &server.config_path,
        github_oidc_config_json(&github_issuer, false, false),
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;

    cas.find_missing_blobs(FindMissingBlobsRequest {
        instance_name: TENANT.to_string(),
        blob_digests: vec![],
        digest_function: 0,
    })
    .await
    .expect("clearing disabled in config must restore access without restart");
}

#[derive(Default, Clone)]
struct MockS3State {
    objects: Arc<Mutex<HashMap<(String, String), Bytes>>>,
}

async fn mock_s3_list(
    AxumState(state): AxumState<MockS3State>,
    AxumPath(bucket): AxumPath<String>,
    AxumQuery(params): AxumQuery<HashMap<String, String>>,
) -> impl IntoResponse {
    let prefix = params.get("prefix").map(String::as_str).unwrap_or("");
    let entries: Vec<(String, usize)> = {
        let guard = state.objects.lock().unwrap();
        let mut keys: Vec<(String, usize)> = guard
            .iter()
            .filter(|((b, k), _)| b == &bucket && k.starts_with(prefix))
            .map(|((_, k), v)| (k.clone(), v.len()))
            .collect();
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        keys
    };
    let mut xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>{bucket}</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>"#
    );
    for (key, size) in entries {
        xml.push_str(&format!(
            "<Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>\"deadbeef\"</ETag><Size>{size}</Size></Contents>"
        ));
    }
    xml.push_str("</ListBucketResult>");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        xml,
    )
}

async fn mock_s3_put(
    AxumState(state): AxumState<MockS3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    body: Bytes,
) -> impl IntoResponse {
    state.objects.lock().unwrap().insert((bucket, key), body);
    (StatusCode::OK, [(header::ETAG, "\"deadbeef\"")])
}

async fn mock_s3_get(
    AxumState(state): AxumState<MockS3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    match state.objects.lock().unwrap().get(&(bucket, key)).cloned() {
        Some(body) => (
            StatusCode::OK,
            [
                (header::ETAG, "\"deadbeef\"".to_string()),
                (header::CONTENT_LENGTH, body.len().to_string()),
            ],
            body,
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn mock_s3_head(
    AxumState(state): AxumState<MockS3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    match state.objects.lock().unwrap().get(&(bucket, key)) {
        Some(body) => (
            StatusCode::OK,
            [
                (header::ETAG, "\"deadbeef\"".to_string()),
                (header::CONTENT_LENGTH, body.len().to_string()),
            ],
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn mock_s3_delete(
    AxumState(state): AxumState<MockS3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    state.objects.lock().unwrap().remove(&(bucket, key));
    StatusCode::NO_CONTENT
}

async fn start_mock_s3() -> (String, MockS3State) {
    let state = MockS3State::default();
    let app = Router::new()
        .route("/{bucket}", get(mock_s3_list))
        .route("/{bucket}/", get(mock_s3_list))
        .route(
            "/{bucket}/{*key}",
            get(mock_s3_get)
                .put(mock_s3_put)
                .head(mock_s3_head)
                .delete(mock_s3_delete),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (endpoint, state)
}

fn proto_digest(data: &[u8]) -> Digest {
    let info = DigestInfo::from_bytes(data);
    Digest {
        hash: info.hash_to_string(),
        size_bytes: info.size,
    }
}

#[tokio::test]
async fn real_server_isolates_tenant_cas_namespaces_and_enforces_byte_quota_with_s3() {
    let github_issuer = start_mock_github_oidc().await;
    let (s3_endpoint, s3_state) = start_mock_s3().await;

    let bin = PathBuf::from(std::env::var("RBE_SERVER_BIN").expect("RBE_SERVER_BIN is not set"));
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("github-oidc.json");
    let config = serde_json::json!({
        "issuer": github_issuer,
        "audience": AUDIENCE,
        "repos": [{
            "tenant": TENANT,
            "repository_id": "1398659858",
            "repository_owner_id": "13787208",
            "default_branch": "main",
            "allowed_workflow_ref_prefixes": [
                "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
            ],
            "max_cas_bytes": 120
        }]
    });
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    let grpc_port = free_port();
    let http_port = free_port();
    let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
    let err_log = log.try_clone().unwrap();

    let mut child = TokioCommand::new(&bin)
        .env("FERRIS_PORT", grpc_port.to_string())
        .env("FERRIS_HTTP_PORT", http_port.to_string())
        .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
        .env("FERRIS_CACHE_DIR", dir.path().join("cache"))
        .env("FERRIS_BES_DATA_DIR", dir.path().join("bes"))
        .env("FERRIS_BES_JOURNAL", "false")
        .env("FERRIS_AUTH_ENABLED", "true")
        .env("FERRIS_GRPC_AUTH_ENABLED", "true")
        .env("FERRIS_AUTH_STATIC_TOKENS", "ci-machine-token")
        .env("FERRIS_AUTH_WORKER_TOKENS", "worker-machine-token")
        .env("FERRIS_GITHUB_OIDC_CONFIG", &config_path)
        .env("FERRIS_CAS_S3_BUCKET", "shared-cas-bucket")
        .env("FERRIS_CAS_S3_PREFIX", "prod")
        .env("FERRIS_PUBLIC_CAS_S3_BUCKET", "public-cas-bucket")
        .env("AWS_ENDPOINT", &s3_endpoint)
        .env("AWS_ALLOW_HTTP", "true")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err_log))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ferris-server");

    let http_base = format!("http://127.0.0.1:{http_port}");
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(dir.path().join("server.log")).unwrap_or_default();
            panic!("ferris-server exited early with {status}:\n{logs}");
        }
        if let Ok(resp) = http.get(format!("{http_base}/readyz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting for /readyz");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let channel = Channel::from_shared(format!("http://127.0.0.1:{grpc_port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    let push_jwt = sign_github_jwt(&github_issuer, AUDIENCE, "push", "refs/heads/main");
    let push_auth = BearerAuth::new(Some(&push_jwt)).unwrap();
    let static_auth = BearerAuth::new(Some("ci-machine-token")).unwrap();

    let mut cas_shared =
        ContentAddressableStorageClient::with_interceptor(channel.clone(), static_auth.clone());
    let mut bs_shared = ByteStreamClient::with_interceptor(channel.clone(), static_auth.clone());
    let mut cas_public =
        ContentAddressableStorageClient::with_interceptor(channel.clone(), push_auth.clone());
    let mut bs_public = ByteStreamClient::with_interceptor(channel.clone(), push_auth.clone());
    let mut ac_public = ActionCacheClient::with_interceptor(channel.clone(), push_auth);

    let shared_batch_bytes = b"shared-secret-batch-blob";
    let shared_batch_digest = proto_digest(shared_batch_bytes);
    let resp = cas_shared
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(shared_batch_digest.clone()),
                data: shared_batch_bytes.to_vec(),
                compressor: 0,
            }],
            digest_function: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.responses[0].status.as_ref().unwrap().code, 0);

    let shared_stream_bytes = b"shared-secret-bytestream-blob";
    let shared_stream_digest = proto_digest(shared_stream_bytes);
    bs_shared
        .write(tokio_stream::iter(vec![WriteRequest {
            resource_name: format!(
                "uploads/u-shared/blobs/{}/{}",
                shared_stream_digest.hash, shared_stream_digest.size_bytes
            ),
            write_offset: 0,
            finish_write: true,
            data: shared_stream_bytes.to_vec(),
        }]))
        .await
        .unwrap();

    let public_batch_bytes = b"public-tenant-batch-blob-1234567890";
    let public_batch_digest = proto_digest(public_batch_bytes);
    let resp = cas_public
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: TENANT.to_string(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(public_batch_digest.clone()),
                data: public_batch_bytes.to_vec(),
                compressor: 0,
            }],
            digest_function: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.responses[0].status.as_ref().unwrap().code, 0);

    let public_stream_bytes = b"public-tenant-bytestream-blob-1234567890";
    let public_stream_digest = proto_digest(public_stream_bytes);
    bs_public
        .write(tokio_stream::iter(vec![WriteRequest {
            resource_name: format!(
                "{TENANT}/uploads/u-pub/blobs/{}/{}",
                public_stream_digest.hash, public_stream_digest.size_bytes
            ),
            write_offset: 0,
            finish_write: true,
            data: public_stream_bytes.to_vec(),
        }]))
        .await
        .unwrap();

    let missing_for_public = cas_public
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: TENANT.to_string(),
            blob_digests: vec![
                shared_batch_digest.clone(),
                shared_stream_digest.clone(),
                public_batch_digest.clone(),
                public_stream_digest.clone(),
            ],
            digest_function: 0,
        })
        .await
        .unwrap()
        .into_inner()
        .missing_blob_digests;
    let missing_pub_hashes: Vec<&str> =
        missing_for_public.iter().map(|d| d.hash.as_str()).collect();
    assert_eq!(
        missing_pub_hashes,
        vec![
            shared_batch_digest.hash.as_str(),
            shared_stream_digest.hash.as_str(),
        ],
        "public tenant must see shared blobs as missing"
    );

    let pub_read_shared = cas_public
        .batch_read_blobs(BatchReadBlobsRequest {
            instance_name: TENANT.to_string(),
            digests: vec![shared_batch_digest.clone()],
            acceptable_compressors: vec![],
            digest_function: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        pub_read_shared.responses[0].status.as_ref().unwrap().code,
        Code::NotFound as i32
    );

    let mut pub_bs_shared = bs_public
        .read(ReadRequest {
            resource_name: format!(
                "{TENANT}/blobs/{}/{}",
                shared_stream_digest.hash, shared_stream_digest.size_bytes
            ),
            read_offset: 0,
            read_limit: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        pub_bs_shared.message().await.unwrap_err().code(),
        Code::NotFound
    );

    let missing_for_shared = cas_shared
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: String::new(),
            blob_digests: vec![
                shared_batch_digest.clone(),
                shared_stream_digest.clone(),
                public_batch_digest.clone(),
                public_stream_digest.clone(),
            ],
            digest_function: 0,
        })
        .await
        .unwrap()
        .into_inner()
        .missing_blob_digests;
    let missing_shared_hashes: Vec<&str> =
        missing_for_shared.iter().map(|d| d.hash.as_str()).collect();
    assert_eq!(
        missing_shared_hashes,
        vec![
            public_batch_digest.hash.as_str(),
            public_stream_digest.hash.as_str(),
        ],
        "shared namespace must see public tenant blobs as missing"
    );

    let action_digest = proto_digest(b"action-for-verifier");
    let ac_cross_err = ac_public
        .update_action_result(UpdateActionResultRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(action_digest.clone()),
            action_result: Some(ActionResult {
                output_files: vec![OutputFile {
                    path: "stolen.txt".to_string(),
                    digest: Some(shared_batch_digest.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            results_cache_policy: None,
            digest_function: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(
        ac_cross_err.code(),
        Code::FailedPrecondition,
        "ActionCache verifier must check the tenant's own CAS namespace"
    );

    ac_public
        .update_action_result(UpdateActionResultRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(action_digest),
            action_result: Some(ActionResult {
                output_files: vec![OutputFile {
                    path: "own.txt".to_string(),
                    digest: Some(public_batch_digest.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            results_cache_policy: None,
            digest_function: 0,
        })
        .await
        .expect("ActionCache update referencing the tenant's own CAS blob must succeed");

    let overflow_bytes = vec![b'z'; 80];
    let overflow_digest = proto_digest(&overflow_bytes);
    let batch_overflow = cas_public
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: TENANT.to_string(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(overflow_digest.clone()),
                data: overflow_bytes.clone(),
                compressor: 0,
            }],
            digest_function: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        batch_overflow.responses[0].status.as_ref().unwrap().code,
        Code::ResourceExhausted as i32,
        "BatchUpdateBlobs past max_cas_bytes must return RESOURCE_EXHAUSTED"
    );

    let bs_overflow = bs_public
        .write(tokio_stream::iter(vec![WriteRequest {
            resource_name: format!(
                "{TENANT}/uploads/u-over/blobs/{}/{}",
                overflow_digest.hash, overflow_digest.size_bytes
            ),
            write_offset: 0,
            finish_write: true,
            data: overflow_bytes,
        }]))
        .await
        .unwrap_err();
    assert_eq!(
        bs_overflow.code(),
        Code::ResourceExhausted,
        "ByteStream/Write past max_cas_bytes must return RESOURCE_EXHAUSTED"
    );

    let shared_still_ok = cas_shared
        .batch_read_blobs(BatchReadBlobsRequest {
            instance_name: String::new(),
            digests: vec![shared_batch_digest.clone()],
            acceptable_compressors: vec![],
            digest_function: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(shared_still_ok.responses[0].data, shared_batch_bytes);

    let objects = s3_state.objects.lock().unwrap();
    assert!(
        objects.contains_key(&(
            "shared-cas-bucket".to_string(),
            format!("prod/cas/{}", shared_batch_digest.hash)
        )),
        "shared blob must land at prod/cas/<sha256> in shared-cas-bucket"
    );
    assert!(
        objects.contains_key(&(
            "shared-cas-bucket".to_string(),
            format!("prod/cas/{}", shared_stream_digest.hash)
        )),
        "shared stream blob must land at prod/cas/<sha256> in shared-cas-bucket"
    );
    assert!(
        !objects.contains_key(&(
            "shared-cas-bucket".to_string(),
            format!("prod/cas/{}", public_batch_digest.hash)
        )),
        "public blob must never land in shared-cas-bucket"
    );
    assert!(
        objects.contains_key(&(
            "public-cas-bucket".to_string(),
            format!("{TENANT}/cas/{}", public_batch_digest.hash)
        )),
        "public batch blob must land at <tenant>/cas/<sha256> in public-cas-bucket"
    );
    assert!(
        objects.contains_key(&(
            "public-cas-bucket".to_string(),
            format!("{TENANT}/cas/{}", public_stream_digest.hash)
        )),
        "public stream blob must land at <tenant>/cas/<sha256> in public-cas-bucket"
    );

    let _ = child.start_kill();
}

async fn start_mock_github_oidc_with_token_endpoint() -> (String, String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let issuer = format!("http://{addr}/github");
    let token_url = format!("{issuer}/idtoken?api-version=2.0");
    let calls = Arc::new(AtomicUsize::new(0));
    let discovery = serde_json::json!({
        "issuer": issuer,
        "jwks_uri": format!("{issuer}/jwks"),
    });
    let jwks = serde_json::json!({
        "keys": [{
            "kid": "gh-e2e",
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "n": GITHUB_TEST_KEY_MODULUS,
            "e": "AQAB",
        }]
    });
    let issuer_for_token = issuer.clone();
    let calls_for_token = calls.clone();
    let app = Router::new()
        .route(
            "/github/.well-known/openid-configuration",
            get(move || {
                let discovery = discovery.clone();
                async move { axum::Json(discovery) }
            }),
        )
        .route(
            "/github/jwks",
            get(move || {
                let jwks = jwks.clone();
                async move { axum::Json(jwks) }
            }),
        )
        .route(
            "/github/idtoken",
            get(
                move |headers: HeaderMap, AxumQuery(query): AxumQuery<HashMap<String, String>>| {
                    let issuer = issuer_for_token.clone();
                    let calls = calls_for_token.clone();
                    async move {
                        let auth = headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if auth != "Bearer gh-actions-e2e-req-token" {
                            return Err(StatusCode::UNAUTHORIZED);
                        }
                        calls.fetch_add(1, Ordering::SeqCst);
                        let aud = query
                            .get("audience")
                            .cloned()
                            .unwrap_or_else(|| AUDIENCE.to_string());
                        let jwt = sign_github_jwt(&issuer, &aud, "push", "refs/heads/main");
                        Ok(axum::Json(serde_json::json!({ "value": jwt })))
                    }
                },
            ),
        );
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (issuer, token_url, calls)
}

fn setup_script_path() -> PathBuf {
    PathBuf::from(std::env::var("FERRIS_SETUP_SCRIPT").expect("FERRIS_SETUP_SCRIPT is not set"))
}

fn bes_event_request_for(
    project_id: &str,
    invocation_id: &str,
    sequence_number: i64,
    event: GoogleBuildEventKind,
) -> PublishBuildToolEventStreamRequest {
    PublishBuildToolEventStreamRequest {
        project_id: project_id.to_string(),
        ordered_build_event: Some(OrderedBuildEvent {
            stream_id: Some(StreamId {
                invocation_id: invocation_id.to_string(),
                ..Default::default()
            }),
            sequence_number,
            event: Some(GoogleBuildEvent {
                event: Some(event),
                ..Default::default()
            }),
        }),
        ..Default::default()
    }
}

fn bes_event_request(
    invocation_id: &str,
    sequence_number: i64,
    event: GoogleBuildEventKind,
) -> PublishBuildToolEventStreamRequest {
    bes_event_request_for(TENANT, invocation_id, sequence_number, event)
}

fn bazel_any_event(event: BazelBuildEvent) -> GoogleBuildEventKind {
    GoogleBuildEventKind::BazelEvent(Any {
        type_url: "type.googleapis.com/build_event_stream.BuildEvent".to_string(),
        value: event.encode_to_vec(),
    })
}

#[tokio::test]
async fn setup_action_and_real_ferris_cli_authenticate_reapi_and_bes_against_real_server() {
    let (github_issuer, token_url, idtoken_calls) =
        start_mock_github_oidc_with_token_endpoint().await;
    let server = start_server(&github_issuer).await;

    let cli_bin =
        std::fs::canonicalize(std::env::var("RBE_CLI_BIN").expect("RBE_CLI_BIN is not set"))
            .expect("canonicalize ferris-cli");
    let script = setup_script_path();

    let work = TempDir::new().unwrap();
    let runner_temp = work.path().join("runner-temp");
    std::fs::create_dir_all(&runner_temp).unwrap();
    let bazelrc = work.path().join(".bazelrc.ferris");
    let gh_output = work.path().join("github_output");
    let gh_summary = work.path().join("github_summary");
    std::fs::write(&gh_output, "").unwrap();
    std::fs::write(&gh_summary, "").unwrap();

    let commit_sha = "cafebabe4242";
    let setup_out = tokio::process::Command::new("bash")
        .arg(&script)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("RUNNER_TEMP", &runner_temp)
        .env("GITHUB_OUTPUT", &gh_output)
        .env("GITHUB_STEP_SUMMARY", &gh_summary)
        .env("GITHUB_EVENT_NAME", "push")
        .env("GITHUB_REF_NAME", "main")
        .env("GITHUB_SERVER_URL", "https://github.com")
        .env("GITHUB_REPOSITORY", "xangcastle/rules_vite")
        .env("GITHUB_SHA", commit_sha)
        .env("GITHUB_RUN_ID", "9001")
        .env("GITHUB_RUN_ATTEMPT", "2")
        .env("GITHUB_JOB", "test")
        .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
        .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
        .env("FERRIS_SETUP_TENANT", TENANT)
        .env(
            "FERRIS_SETUP_GRPC_ENDPOINT",
            "grpcs://rbe-grpc.example.com:443",
        )
        .env("FERRIS_SETUP_BES_URL", &server.http_base)
        .env("FERRIS_SETUP_BES", "true")
        .env("FERRIS_SETUP_REMOTE_CACHE", "true")
        .env("FERRIS_SETUP_REMOTE_EXEC", "true")
        .env("FERRIS_SETUP_AUDIENCE", AUDIENCE)
        .env("FERRIS_SETUP_VERSION", "")
        .env("FERRIS_SETUP_SHA256", "")
        .env("FERRIS_SETUP_RELEASE_REPO", "ferrisbuild/ferrisbuild")
        .env("FERRIS_SETUP_CLI", &cli_bin)
        .env("FERRIS_SETUP_BAZELRC", &bazelrc)
        .env("FERRIS_SETUP_CACHE_DURATION", "180s")
        .env("FERRIS_SETUP_WRITE_SUMMARY", "true")
        .output()
        .await
        .expect("run github/setup/setup.sh");
    assert!(
        setup_out.status.success(),
        "github/setup failed: {}",
        String::from_utf8_lossy(&setup_out.stderr)
    );

    let rc_contents = std::fs::read_to_string(&bazelrc).unwrap();
    let helper_path = rc_contents
        .lines()
        .find_map(|line| line.strip_prefix("common --credential_helper=rbe-grpc.example.com="))
        .expect(".bazelrc.ferris must register the generated credential helper")
        .to_string();

    let invoke_helper = || async {
        use tokio::io::AsyncWriteExt as _;
        let mut child = tokio::process::Command::new(&helper_path)
            .arg("get")
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("RUNNER_TEMP", &runner_temp)
            .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
            .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn generated ferris-credential-helper");
        {
            let mut stdin = child.stdin.take().unwrap();
            stdin
                .write_all(br#"{"uri":"grpcs://rbe-grpc.example.com:443"}"#)
                .await
                .unwrap();
        }
        let out = child.wait_with_output().await.unwrap();
        assert!(
            out.status.success(),
            "credential helper failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let bearer = parsed["headers"]["Authorization"][0]
            .as_str()
            .expect("Authorization header")
            .strip_prefix("Bearer ")
            .expect("Bearer prefix")
            .to_string();
        let expires = parsed["expires"]
            .as_str()
            .expect("RFC 3339 expires field")
            .to_string();
        (bearer, expires)
    };

    let (jwt_1, expires_1) = invoke_helper().await;
    let (jwt_2, expires_2) = invoke_helper().await;
    assert_eq!(
        idtoken_calls.load(Ordering::SeqCst),
        1,
        "two consecutive helper calls must reuse the 0600 cached JWT"
    );
    assert_eq!(jwt_1, jwt_2);
    assert_eq!(expires_1, expires_2);
    assert!(
        expires_1.ends_with('Z'),
        "expected UTC RFC 3339: {expires_1}"
    );

    let auth = BearerAuth::new(Some(&jwt_1)).unwrap();
    let mut caps = CapabilitiesClient::with_interceptor(server.grpc_channel.clone(), auth.clone());
    caps.get_capabilities(GetCapabilitiesRequest {
        instance_name: TENANT.to_string(),
    })
    .await
    .expect("JWT from real ferris-cli must authenticate Capabilities");

    let mut cas = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        auth.clone(),
    );
    cas.find_missing_blobs(FindMissingBlobsRequest {
        instance_name: TENANT.to_string(),
        blob_digests: vec![],
        digest_function: 0,
    })
    .await
    .expect("JWT from real ferris-cli must authenticate CAS");

    let mut bes = PublishBuildEventClient::with_interceptor(server.grpc_channel.clone(), auth);
    for inv in ["e2e-cli-inv-1", "e2e-cli-inv-2"] {
        let mut metadata = HashMap::new();
        metadata.insert("COMMIT_SHA".to_string(), commit_sha.to_string());
        metadata.insert(
            "REPO_URL".to_string(),
            "https://github.com/xangcastle/rules_vite".to_string(),
        );
        let events = vec![
            bes_event_request(
                inv,
                1,
                bazel_any_event(BazelBuildEvent {
                    payload: Some(BesPayload::Started(BuildStarted {
                        uuid: inv.to_string(),
                        command: "test".to_string(),
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
            ),
            bes_event_request(
                inv,
                2,
                bazel_any_event(BazelBuildEvent {
                    payload: Some(BesPayload::BuildMetadata(BuildMetadata { metadata })),
                    ..Default::default()
                }),
            ),
            bes_event_request(
                inv,
                3,
                bazel_any_event(BazelBuildEvent {
                    payload: Some(BesPayload::Finished(BuildFinished::default())),
                    last_message: true,
                    ..Default::default()
                }),
            ),
            bes_event_request(
                inv,
                4,
                GoogleBuildEventKind::ComponentStreamFinished(BuildComponentStreamFinished {
                    r#type: 1,
                }),
            ),
        ];
        let mut acks = bes
            .publish_build_tool_event_stream(tokio_stream::iter(events))
            .await
            .expect("BES stream must authenticate with real ferris-cli JWT")
            .into_inner();
        let mut ack_count = 0;
        while let Some(ack) = acks.message().await.unwrap() {
            assert_eq!(ack.stream_id.unwrap().invocation_id, inv);
            ack_count += 1;
        }
        assert_eq!(ack_count, 4, "all 4 BES events for {inv} must be ACKed");
    }

    let summary_text = std::fs::read_to_string(&gh_summary).unwrap();
    assert!(
        summary_text.contains(&format!(
            "{}/builds?tenant={TENANT}&job=test&run_id=9001&attempt=2&commit={commit_sha}",
            server.http_base
        )),
        "{summary_text}"
    );
}

#[tokio::test]
async fn setup_action_opt_in_bes_only_and_cache_exec_authenticate_against_real_server() {
    let (github_issuer, token_url, idtoken_calls) =
        start_mock_github_oidc_with_token_endpoint().await;
    let server = start_server_with_public_bes(&github_issuer, true).await;

    let cli_bin =
        std::fs::canonicalize(std::env::var("RBE_CLI_BIN").expect("RBE_CLI_BIN is not set"))
            .expect("canonicalize ferris-cli");
    let script = setup_script_path();

    let work = TempDir::new().unwrap();
    let bes_dir = work.path().join("bes-only");
    let bes_runner_temp = bes_dir.join("runner-temp");
    std::fs::create_dir_all(&bes_runner_temp).unwrap();
    let bes_rc = bes_dir.join(".bazelrc.ferris");
    let bes_out = bes_dir.join("github_output");
    let bes_summary = bes_dir.join("github_summary");
    std::fs::write(&bes_out, "").unwrap();
    std::fs::write(&bes_summary, "").unwrap();

    let commit_sha = "feedface1111";
    let bes_setup = tokio::process::Command::new("bash")
        .arg(&script)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("RUNNER_TEMP", &bes_runner_temp)
        .env("GITHUB_OUTPUT", &bes_out)
        .env("GITHUB_STEP_SUMMARY", &bes_summary)
        .env("GITHUB_EVENT_NAME", "push")
        .env("GITHUB_REF_NAME", "main")
        .env("GITHUB_SERVER_URL", "https://github.com")
        .env("GITHUB_REPOSITORY", "xangcastle/rules_vite")
        .env("GITHUB_SHA", commit_sha)
        .env("GITHUB_RUN_ID", "9002")
        .env("GITHUB_RUN_ATTEMPT", "1")
        .env("GITHUB_JOB", "bes-only")
        .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
        .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
        .env("FERRIS_SETUP_TENANT", TENANT)
        .env(
            "FERRIS_SETUP_GRPC_ENDPOINT",
            "grpcs://rbe-grpc.example.com:443",
        )
        .env("FERRIS_SETUP_BES_URL", &server.http_base)
        .env("FERRIS_SETUP_AUDIENCE", AUDIENCE)
        .env("FERRIS_SETUP_VERSION", "")
        .env("FERRIS_SETUP_SHA256", "")
        .env("FERRIS_SETUP_RELEASE_REPO", "ferrisbuild/ferrisbuild")
        .env("FERRIS_SETUP_CLI", &cli_bin)
        .env("FERRIS_SETUP_BAZELRC", &bes_rc)
        .env("FERRIS_SETUP_CACHE_DURATION", "180s")
        .env("FERRIS_SETUP_WRITE_SUMMARY", "true")
        .output()
        .await
        .expect("run setup.sh in default BES-only mode");
    assert!(
        bes_setup.status.success(),
        "BES-only setup failed: {}",
        String::from_utf8_lossy(&bes_setup.stderr)
    );

    let bes_rc_text = std::fs::read_to_string(&bes_rc).unwrap();
    assert!(
        bes_rc_text.contains("common --bes_backend=grpcs://rbe-grpc.example.com:443"),
        "{bes_rc_text}"
    );
    assert!(
        bes_rc_text.contains(&format!("common --bes_instance_name={TENANT}")),
        "{bes_rc_text}"
    );
    assert!(
        bes_rc_text.contains(&format!(
            "common --bes_results_url={}/builds/",
            server.http_base
        )),
        "{bes_rc_text}"
    );
    assert!(!bes_rc_text.contains("--remote_cache"), "{bes_rc_text}");
    assert!(
        !bes_rc_text.contains("--remote_instance_name"),
        "{bes_rc_text}"
    );
    assert!(!bes_rc_text.contains("--remote_executor"), "{bes_rc_text}");

    let bes_helper = bes_rc_text
        .lines()
        .find_map(|line| line.strip_prefix("common --credential_helper=rbe-grpc.example.com="))
        .expect("BES-only .bazelrc must register credential helper")
        .to_string();

    let run_helper = |helper: String, runner_temp: PathBuf| {
        let token_url = token_url.clone();
        async move {
            use tokio::io::AsyncWriteExt as _;
            let mut child = tokio::process::Command::new(&helper)
                .arg("get")
                .env_clear()
                .env("PATH", std::env::var("PATH").unwrap_or_default())
                .env("RUNNER_TEMP", &runner_temp)
                .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
                .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn generated credential helper");
            {
                let mut stdin = child.stdin.take().unwrap();
                stdin
                    .write_all(br#"{"uri":"grpcs://rbe-grpc.example.com:443"}"#)
                    .await
                    .unwrap();
            }
            let out = child.wait_with_output().await.unwrap();
            assert!(
                out.status.success(),
                "credential helper failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            parsed["headers"]["Authorization"][0]
                .as_str()
                .expect("Authorization header")
                .strip_prefix("Bearer ")
                .expect("Bearer prefix")
                .to_string()
        }
    };

    let bes_jwt = run_helper(bes_helper, bes_runner_temp).await;
    let bes_auth = BearerAuth::new(Some(&bes_jwt)).unwrap();
    let mut bes_client =
        PublishBuildEventClient::with_interceptor(server.grpc_channel.clone(), bes_auth);
    let bes_inv = "e2e-bes-only-inv-1";
    let bes_events = vec![
        bes_event_request(
            bes_inv,
            1,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Started(BuildStarted {
                    uuid: bes_inv.to_string(),
                    command: "test".to_string(),
                    ..Default::default()
                })),
                ..Default::default()
            }),
        ),
        bes_event_request(
            bes_inv,
            2,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::BuildMetadata(BuildMetadata {
                    metadata: HashMap::from([("COMMIT_SHA".to_string(), commit_sha.to_string())]),
                })),
                ..Default::default()
            }),
        ),
        bes_event_request(
            bes_inv,
            3,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Finished(BuildFinished::default())),
                last_message: true,
                ..Default::default()
            }),
        ),
        bes_event_request(
            bes_inv,
            4,
            GoogleBuildEventKind::ComponentStreamFinished(BuildComponentStreamFinished {
                r#type: 1,
            }),
        ),
    ];
    let mut acks = bes_client
        .publish_build_tool_event_stream(tokio_stream::iter(bes_events))
        .await
        .expect("BES-only JWT must publish BES stream")
        .into_inner();
    let mut ack_count = 0;
    while let Some(ack) = acks.message().await.unwrap() {
        assert_eq!(ack.stream_id.unwrap().invocation_id, bes_inv);
        ack_count += 1;
    }
    assert_eq!(ack_count, 4);

    let http = reqwest::Client::new();
    let builds_resp = http
        .get(format!(
            "{}/api/builds?tenant={TENANT}&commit={commit_sha}",
            server.http_base
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(builds_resp.status(), StatusCode::OK);
    let builds_json: serde_json::Value =
        serde_json::from_slice(&builds_resp.bytes().await.unwrap()).unwrap();
    let ids: Vec<&str> = builds_json["builds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["invocation_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec![bes_inv]);
    assert!(std::fs::read_to_string(&bes_summary)
        .unwrap()
        .contains(&format!(
            "{}/builds?tenant={TENANT}&job=bes-only&run_id=9002&attempt=1&commit={commit_sha}",
            server.http_base
        )));
    assert!(std::fs::read_to_string(&bes_out)
        .unwrap()
        .contains(&format!(
            "builds-url={}/builds?tenant={TENANT}&job=bes-only&run_id=9002&attempt=1&commit={commit_sha}",
            server.http_base
        )));

    let exec_dir = work.path().join("cache-exec-no-bes");
    let exec_runner_temp = exec_dir.join("runner-temp");
    std::fs::create_dir_all(&exec_runner_temp).unwrap();
    let exec_rc = exec_dir.join(".bazelrc.ferris");
    let exec_out = exec_dir.join("github_output");
    let exec_summary = exec_dir.join("github_summary");
    std::fs::write(&exec_out, "").unwrap();
    std::fs::write(&exec_summary, "").unwrap();

    let exec_setup = tokio::process::Command::new("bash")
        .arg(&script)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("RUNNER_TEMP", &exec_runner_temp)
        .env("GITHUB_OUTPUT", &exec_out)
        .env("GITHUB_STEP_SUMMARY", &exec_summary)
        .env("GITHUB_EVENT_NAME", "push")
        .env("GITHUB_REF_NAME", "main")
        .env("GITHUB_SERVER_URL", "https://github.com")
        .env("GITHUB_REPOSITORY", "xangcastle/rules_vite")
        .env("GITHUB_SHA", commit_sha)
        .env("GITHUB_RUN_ID", "9003")
        .env("GITHUB_JOB", "cache-exec")
        .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
        .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
        .env("FERRIS_SETUP_TENANT", TENANT)
        .env(
            "FERRIS_SETUP_GRPC_ENDPOINT",
            "grpcs://rbe-grpc.example.com:443",
        )
        .env("FERRIS_SETUP_BES_URL", "")
        .env("FERRIS_SETUP_BES", "false")
        .env("FERRIS_SETUP_REMOTE_CACHE", "true")
        .env("FERRIS_SETUP_REMOTE_EXEC", "true")
        .env("FERRIS_SETUP_AUDIENCE", AUDIENCE)
        .env("FERRIS_SETUP_VERSION", "")
        .env("FERRIS_SETUP_SHA256", "")
        .env("FERRIS_SETUP_RELEASE_REPO", "ferrisbuild/ferrisbuild")
        .env("FERRIS_SETUP_CLI", &cli_bin)
        .env("FERRIS_SETUP_BAZELRC", &exec_rc)
        .env("FERRIS_SETUP_CACHE_DURATION", "180s")
        .env("FERRIS_SETUP_WRITE_SUMMARY", "true")
        .output()
        .await
        .expect("run setup.sh in cache+exec mode without BES");
    assert!(
        exec_setup.status.success(),
        "cache+exec setup failed: {}",
        String::from_utf8_lossy(&exec_setup.stderr)
    );

    let exec_rc_text = std::fs::read_to_string(&exec_rc).unwrap();
    assert!(
        exec_rc_text.contains("common --remote_cache=grpcs://rbe-grpc.example.com:443"),
        "{exec_rc_text}"
    );
    assert!(
        exec_rc_text.contains(&format!("common --remote_instance_name={TENANT}")),
        "{exec_rc_text}"
    );
    assert!(
        exec_rc_text.contains("common --remote_executor=grpcs://rbe-grpc.example.com:443"),
        "{exec_rc_text}"
    );
    assert!(!exec_rc_text.contains("--bes_"), "{exec_rc_text}");
    assert!(!exec_rc_text.contains("--build_metadata"), "{exec_rc_text}");
    assert!(std::fs::read_to_string(&exec_summary).unwrap().is_empty());
    let exec_out_text = std::fs::read_to_string(&exec_out).unwrap();
    assert!(exec_out_text.contains("enabled=true"), "{exec_out_text}");
    assert!(
        exec_out_text.lines().any(|l| l == "builds-url="),
        "{exec_out_text}"
    );

    let exec_helper = exec_rc_text
        .lines()
        .find_map(|line| line.strip_prefix("common --credential_helper=rbe-grpc.example.com="))
        .expect("cache+exec .bazelrc must register credential helper")
        .to_string();
    let exec_jwt = run_helper(exec_helper, exec_runner_temp).await;
    assert_eq!(idtoken_calls.load(Ordering::SeqCst), 2);

    let exec_auth = BearerAuth::new(Some(&exec_jwt)).unwrap();
    let (worker_tx, mut worker_stream) = connect_mock_worker(
        &server.grpc_channel,
        "public-worker-token",
        "optin-public-worker",
        &["os=linux", "arch=arm64"],
    )
    .await;
    let action_digest = upload_action_to_cas(
        &server.grpc_channel,
        &exec_auth,
        TENANT,
        &["/bin/echo", "optin-exec-ok"],
        &[("OSFamily", "linux")],
    )
    .await;
    let mut exec_client =
        ExecutionClient::with_interceptor(server.grpc_channel.clone(), exec_auth.clone());
    let mut op_stream = exec_client
        .execute(ExecuteRequest {
            instance_name: TENANT.to_string(),
            skip_cache_lookup: true,
            action_digest: Some(action_digest),
            ..Default::default()
        })
        .await
        .expect("cache+exec JWT must authenticate Execute")
        .into_inner();
    let assignment = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(server_message::Payload::Assignment(a)) =
                worker_stream.message().await.unwrap().unwrap().payload
            {
                return a;
            }
        }
    })
    .await
    .expect("public worker must receive opt-in Execute assignment");
    assert_eq!(assignment.tenant, TENANT);
    worker_tx
        .send(WorkerMessage {
            payload: Some(worker_message::Payload::Result(ProtoExecutionResult {
                worker_id: "optin-public-worker".to_string(),
                execution_id: assignment.execution_id,
                exit_code: 0,
                stdout: b"optin-exec-ok".to_vec(),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let exec_resp = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(op) = op_stream.message().await.unwrap() {
            if op.done {
                if let Some(rbe_proto::google::longrunning::operation::Result::Response(any)) =
                    op.result
                {
                    return ExecuteResponse::decode(any.value.as_slice()).unwrap();
                }
            }
        }
        panic!("Execute stream ended without response");
    })
    .await
    .unwrap();
    assert_eq!(
        exec_resp.result.unwrap().execution_metadata.unwrap().worker,
        "optin-public-worker"
    );
}

async fn upload_action_to_cas(
    channel: &Channel,
    auth: &BearerAuth,
    instance_name: &str,
    args: &[&str],
    platform_props: &[(&str, &str)],
) -> Digest {
    let mut cas = ContentAddressableStorageClient::with_interceptor(channel.clone(), auth.clone());
    let command = ReapiCommand {
        arguments: args.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    };
    let cmd_bytes = command.encode_to_vec();
    let cmd_digest = proto_digest(&cmd_bytes);
    let platform = if platform_props.is_empty() {
        None
    } else {
        Some(Platform {
            properties: platform_props
                .iter()
                .map(|(k, v)| PlatformProperty {
                    name: k.to_string(),
                    value: v.to_string(),
                })
                .collect(),
        })
    };
    let action = Action {
        command_digest: Some(cmd_digest.clone()),
        platform,
        do_not_cache: true,
        ..Default::default()
    };
    let action_bytes = action.encode_to_vec();
    let action_digest = proto_digest(&action_bytes);
    cas.batch_update_blobs(BatchUpdateBlobsRequest {
        instance_name: instance_name.to_string(),
        requests: vec![
            batch_update_blobs_request::Request {
                digest: Some(cmd_digest),
                data: cmd_bytes,
                compressor: 0,
            },
            batch_update_blobs_request::Request {
                digest: Some(action_digest.clone()),
                data: action_bytes,
                compressor: 0,
            },
        ],
        digest_function: 0,
    })
    .await
    .expect("upload Action and Command to CAS");
    action_digest
}

async fn connect_mock_worker(
    channel: &Channel,
    token: &str,
    worker_id: &str,
    labels: &[&str],
) -> (
    tokio::sync::mpsc::Sender<WorkerMessage>,
    tonic::Streaming<rbe_proto::ferris::rbe::worker::ServerMessage>,
) {
    let auth = BearerAuth::new(Some(token)).unwrap();
    let mut client = WorkerServiceClient::with_interceptor(channel.clone(), auth);
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    tx.send(WorkerMessage {
        payload: Some(worker_message::Payload::Registration(WorkerRegistration {
            worker_id: worker_id.to_string(),
            worker_type: "default".to_string(),
            labels: labels.iter().map(|s| s.to_string()).collect(),
            capabilities: Some(WorkerCapabilities {
                max_concurrent: 4,
                ..Default::default()
            }),
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let mut stream = client
        .stream_work(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .expect("open worker stream")
        .into_inner();
    let ack = stream.message().await.unwrap().unwrap();
    match ack.payload {
        Some(server_message::Payload::Ack(ack)) => assert!(ack.accepted),
        other => panic!("expected worker RegistrationAck, got {other:?}"),
    }
    (tx, stream)
}

#[tokio::test]
async fn real_server_isolates_public_and_default_worker_pools_and_rejects_network_on() {
    let github_issuer = start_mock_github_oidc().await;
    let server = start_server(&github_issuer).await;

    let pub_worker_auth = BearerAuth::new(Some("public-worker-token")).unwrap();
    let mut pub_worker_cas = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        pub_worker_auth.clone(),
    );
    let shared_cas_err = pub_worker_cas
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: String::new(),
            blob_digests: vec![proto_digest(b"secret-shared-blob")],
            digest_function: 0,
        })
        .await
        .expect_err("public worker must be denied access to shared CAS namespace");
    assert_eq!(shared_cas_err.code(), Code::PermissionDenied);

    pub_worker_cas
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: TENANT.to_string(),
            blob_digests: vec![proto_digest(b"public-blob")],
            digest_function: 0,
        })
        .await
        .expect("public worker must reach public tenant CAS namespace");

    let (def_tx, mut def_stream) = connect_mock_worker(
        &server.grpc_channel,
        "worker-machine-token",
        "default-worker-1",
        &["os=linux", "arch=arm64", "pool=public"],
    )
    .await;
    let (pub_tx, mut pub_stream) = connect_mock_worker(
        &server.grpc_channel,
        "public-worker-token",
        "public-worker-1",
        &["os=linux", "arch=arm64"],
    )
    .await;

    let mut hijack_client =
        WorkerServiceClient::with_interceptor(server.grpc_channel.clone(), pub_worker_auth.clone());
    let (hijack_tx, hijack_rx) = tokio::sync::mpsc::channel(4);
    hijack_tx
        .send(WorkerMessage {
            payload: Some(worker_message::Payload::Registration(WorkerRegistration {
                worker_id: "default-worker-1".to_string(),
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let mut hijack_stream = hijack_client
        .stream_work(tokio_stream::wrappers::ReceiverStream::new(hijack_rx))
        .await
        .unwrap()
        .into_inner();
    assert!(
        hijack_stream.message().await.unwrap().is_none(),
        "public worker must be refused when registering a default worker's id"
    );

    let gh_jwt = sign_github_jwt(&github_issuer, AUDIENCE, "push", "refs/heads/main");
    let gh_auth = BearerAuth::new(Some(&gh_jwt)).unwrap();
    let static_auth = BearerAuth::new(Some("ci-machine-token")).unwrap();

    let net_on_digest = upload_action_to_cas(
        &server.grpc_channel,
        &gh_auth,
        TENANT,
        &["/bin/true", "net-on"],
        &[("Network", "on")],
    )
    .await;
    let mut gh_exec =
        ExecutionClient::with_interceptor(server.grpc_channel.clone(), gh_auth.clone());
    let mut net_on_stream = gh_exec
        .execute(ExecuteRequest {
            instance_name: TENANT.to_string(),
            skip_cache_lookup: true,
            action_digest: Some(net_on_digest),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        net_on_stream.message().await.unwrap_err().code(),
        Code::PermissionDenied,
        "public tenant requesting Network=on must be denied"
    );

    let bad_pool_digest = upload_action_to_cas(
        &server.grpc_channel,
        &gh_auth,
        TENANT,
        &["/bin/true", "bad-pool"],
        &[("Pool", "fast")],
    )
    .await;
    let mut bad_pool_stream = gh_exec
        .execute(ExecuteRequest {
            instance_name: TENANT.to_string(),
            skip_cache_lookup: true,
            action_digest: Some(bad_pool_digest),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        bad_pool_stream.message().await.unwrap_err().code(),
        Code::PermissionDenied,
        "public tenant requesting non-public Pool must be denied"
    );

    let pub_action = upload_action_to_cas(
        &server.grpc_channel,
        &gh_auth,
        TENANT,
        &["/bin/echo", "from-public"],
        &[("OSFamily", "linux")],
    )
    .await;
    let mut pub_op_stream = gh_exec
        .execute(ExecuteRequest {
            instance_name: TENANT.to_string(),
            skip_cache_lookup: true,
            action_digest: Some(pub_action),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();

    let pub_assignment = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(server_message::Payload::Assignment(a)) =
                pub_stream.message().await.unwrap().unwrap().payload
            {
                return a;
            }
        }
    })
    .await
    .expect("public action must be dispatched to public-worker-1");
    assert_eq!(pub_assignment.tenant, TENANT);
    assert_eq!(
        pub_assignment.network,
        NetworkAccess::NetworkOff as i32,
        "public actions must always receive NetworkOff"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), def_stream.message())
            .await
            .is_err(),
        "default-worker-1 must never receive a public action"
    );
    pub_tx
        .send(WorkerMessage {
            payload: Some(worker_message::Payload::Result(ProtoExecutionResult {
                worker_id: "public-worker-1".to_string(),
                execution_id: pub_assignment.execution_id,
                exit_code: 0,
                stdout: b"public-ok".to_vec(),
                ..Default::default()
            })),
        })
        .await
        .unwrap();

    let pub_response = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(op) = pub_op_stream.message().await.unwrap() {
            if op.done {
                if let Some(rbe_proto::google::longrunning::operation::Result::Response(any)) =
                    op.result
                {
                    return ExecuteResponse::decode(any.value.as_slice()).unwrap();
                }
            }
        }
        panic!("public Execute stream ended without ExecuteResponse");
    })
    .await
    .unwrap();
    assert_eq!(
        pub_response
            .result
            .unwrap()
            .execution_metadata
            .unwrap()
            .worker,
        "public-worker-1"
    );

    let int_action = upload_action_to_cas(
        &server.grpc_channel,
        &static_auth,
        "",
        &["/bin/echo", "from-internal"],
        &[("OSFamily", "linux")],
    )
    .await;
    let mut int_exec =
        ExecutionClient::with_interceptor(server.grpc_channel.clone(), static_auth.clone());
    let mut int_op_stream = int_exec
        .execute(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: true,
            action_digest: Some(int_action),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();

    let def_assignment = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(server_message::Payload::Assignment(a)) =
                def_stream.message().await.unwrap().unwrap().payload
            {
                return a;
            }
        }
    })
    .await
    .expect("internal action must be dispatched to default-worker-1");
    assert_eq!(def_assignment.tenant, "");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), pub_stream.message())
            .await
            .is_err(),
        "public-worker-1 must never receive an internal action"
    );
    def_tx
        .send(WorkerMessage {
            payload: Some(worker_message::Payload::Result(ProtoExecutionResult {
                worker_id: "default-worker-1".to_string(),
                execution_id: def_assignment.execution_id,
                exit_code: 0,
                stdout: b"internal-ok".to_vec(),
                ..Default::default()
            })),
        })
        .await
        .unwrap();

    let int_response = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(op) = int_op_stream.message().await.unwrap() {
            if op.done {
                if let Some(rbe_proto::google::longrunning::operation::Result::Response(any)) =
                    op.result
                {
                    return ExecuteResponse::decode(any.value.as_slice()).unwrap();
                }
            }
        }
        panic!("internal Execute stream ended without ExecuteResponse");
    })
    .await
    .unwrap();
    assert_eq!(
        int_response
            .result
            .unwrap()
            .execution_metadata
            .unwrap()
            .worker,
        "default-worker-1"
    );

    let worker_bin =
        PathBuf::from(std::env::var("RBE_WORKER_BIN").expect("RBE_WORKER_BIN is not set"));
    let worker_dir = TempDir::new().unwrap();
    let bad_mode = TokioCommand::new(&worker_bin)
        .env("FERRIS_WORKDIR", worker_dir.path())
        .env("FERRIS_WORKER_NETWORK", "sometimes")
        .env("FERRIS_WORKER_SANDBOX", "off")
        .env("FERRIS_WORKER_CGROUPS", "off")
        .output()
        .await
        .expect("spawn ferris-worker with invalid network mode");
    assert!(
        !bad_mode.status.success(),
        "invalid FERRIS_WORKER_NETWORK must fail at startup"
    );

    let never_out = TokioCommand::new(&worker_bin)
        .env("FERRIS_WORKDIR", worker_dir.path())
        .env("FERRIS_WORKER_NETWORK", "never")
        .env("FERRIS_WORKER_SANDBOX", "off")
        .env("FERRIS_WORKER_CGROUPS", "off")
        .env("FERRIS_SERVER_ENDPOINT", "http://127.0.0.1:1")
        .env("FERRIS_CAS_ENDPOINT", "http://127.0.0.1:1")
        .env("FERRIS_MAX_RECONNECT_ATTEMPTS", "1")
        .env("FERRIS_RECONNECT_BASE_DELAY_MS", "10")
        .env("FERRIS_CONNECTION_TIMEOUT_SECS", "2")
        .output()
        .await
        .expect("spawn ferris-worker with FERRIS_WORKER_NETWORK=never");
    assert!(
        !never_out.status.success(),
        "ferris-worker with FERRIS_WORKER_NETWORK=never must exit non-zero when namespaces or server are unavailable"
    );
    if !cfg!(target_os = "linux") {
        let stderr = String::from_utf8_lossy(&never_out.stderr);
        assert!(
            stderr.contains("network isolation unavailable"),
            "expected fail-closed startup error off Linux, got: {stderr}"
        );
    }
}

#[tokio::test]
async fn real_server_serves_public_bes_readonly_isolates_shared_and_redacts_github_env() {
    let github_issuer = start_mock_github_oidc().await;
    let bin = PathBuf::from(std::env::var("RBE_SERVER_BIN").expect("RBE_SERVER_BIN is not set"));
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("github-oidc.json");
    let config_json = serde_json::json!({
        "issuer": github_issuer,
        "audience": AUDIENCE,
        "repos": [
            {
                "tenant": TENANT,
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "default_branch": "main",
                "pr_role": "developer",
                "allowed_workflow_ref_prefixes": [
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
                ],
                "public_bes": true
            }
        ]
    })
    .to_string();
    std::fs::write(&config_path, config_json).unwrap();

    let grpc_port = free_port();
    let http_port = free_port();
    let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
    let err_log = log.try_clone().unwrap();
    let mut child = TokioCommand::new(&bin)
        .env("FERRIS_PORT", grpc_port.to_string())
        .env("FERRIS_HTTP_PORT", http_port.to_string())
        .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
        .env("FERRIS_CACHE_DIR", dir.path().join("cache"))
        .env("FERRIS_PUBLIC_CAS_DIR", dir.path().join("public-cas"))
        .env("FERRIS_BES_DATA_DIR", dir.path().join("bes"))
        .env("FERRIS_AUTH_ENABLED", "true")
        .env("FERRIS_GRPC_AUTH_ENABLED", "true")
        .env("FERRIS_AUTH_STATIC_TOKENS", "ci-machine-token")
        .env("FERRIS_GITHUB_OIDC_CONFIG", &config_path)
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err_log))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ferris-server for public BES e2e");

    let http_base = format!("http://127.0.0.1:{http_port}");
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(dir.path().join("server.log")).unwrap_or_default();
            panic!("ferris-server exited early with {status}:\n{logs}");
        }
        if let Ok(resp) = http.get(format!("{http_base}/readyz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting for /readyz");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let grpc_channel = Channel::from_shared(format!("http://127.0.0.1:{grpc_port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    let gh_jwt = sign_github_jwt(&github_issuer, AUDIENCE, "push", "refs/heads/main");
    let gh_auth = BearerAuth::new(Some(&gh_jwt)).unwrap();
    let static_auth = BearerAuth::new(Some("ci-machine-token")).unwrap();

    let pub_stderr = b"public test failed on line 42\n".to_vec();
    let pub_stderr_digest = proto_digest(&pub_stderr);
    let mut gh_cas =
        ContentAddressableStorageClient::with_interceptor(grpc_channel.clone(), gh_auth.clone());
    gh_cas
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: TENANT.to_string(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(pub_stderr_digest.clone()),
                data: pub_stderr.clone(),
                compressor: 0,
            }],
            digest_function: 0,
        })
        .await
        .unwrap();

    let shared_secret = b"private internal stderr secret\n".to_vec();
    let shared_secret_digest = proto_digest(&shared_secret);
    let mut shared_cas = ContentAddressableStorageClient::with_interceptor(
        grpc_channel.clone(),
        static_auth.clone(),
    );
    shared_cas
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(shared_secret_digest.clone()),
                data: shared_secret.clone(),
                compressor: 0,
            }],
            digest_function: 0,
        })
        .await
        .unwrap();

    let commit_sha = "cafebabe9999";
    let pub_inv = "public-bes-inv-1";
    let mut gh_bes = PublishBuildEventClient::with_interceptor(grpc_channel.clone(), gh_auth);
    let pub_events = vec![
        bes_event_request_for(
            TENANT,
            pub_inv,
            1,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Started(BuildStarted {
                    uuid: pub_inv.to_string(),
                    command: "test".to_string(),
                    ..Default::default()
                })),
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            TENANT,
            pub_inv,
            2,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::BuildMetadata(BuildMetadata {
                    metadata: HashMap::from([("COMMIT_SHA".to_string(), commit_sha.to_string())]),
                })),
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            TENANT,
            pub_inv,
            3,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::UnstructuredCommandLine(
                    UnstructuredCommandLine {
                        args: vec![
                            "test".to_string(),
                            "--client_env=ACTIONS_ID_TOKEN_REQUEST_URL=https://oidc.internal/?sig=1"
                                .to_string(),
                            "--client_env=ACTIONS_RUNTIME_URL=https://runtime.internal/secret"
                                .to_string(),
                            "--client_env=ACTIONS_CACHE_URL=https://cache.internal/secret"
                                .to_string(),
                        ],
                    },
                )),
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            TENANT,
            pub_inv,
            4,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::WorkspaceStatus(WorkspaceStatus {
                    item: vec![
                        WorkspaceStatusItem {
                            key: "ACTIONS_RUNTIME_URL".to_string(),
                            value: "https://runtime.internal/ws".to_string(),
                        },
                        WorkspaceStatusItem {
                            key: "BUILD_USER".to_string(),
                            value: "runner".to_string(),
                        },
                    ],
                })),
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            TENANT,
            pub_inv,
            5,
            bazel_any_event(BazelBuildEvent {
                #[allow(deprecated)]
                payload: Some(BesPayload::Action(ActionExecuted {
                    success: false,
                    r#type: "TestRunner".to_string(),
                    exit_code: 1,
                    label: "//pkg:public_test".to_string(),
                    stderr: Some(BesFile {
                        name: "stderr".to_string(),
                        digest: pub_stderr_digest.hash.clone(),
                        length: pub_stderr_digest.size_bytes,
                        file: Some(BesFileLocation::Uri(format!(
                            "bytestream://rbe/blobs/{}/{}",
                            pub_stderr_digest.hash, pub_stderr_digest.size_bytes
                        ))),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            TENANT,
            pub_inv,
            6,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Finished(BuildFinished::default())),
                last_message: true,
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            TENANT,
            pub_inv,
            7,
            GoogleBuildEventKind::ComponentStreamFinished(BuildComponentStreamFinished {
                r#type: 1,
            }),
        ),
    ];
    let mut acks = gh_bes
        .publish_build_tool_event_stream(tokio_stream::iter(pub_events))
        .await
        .unwrap()
        .into_inner();
    while acks.message().await.unwrap().is_some() {}

    let private_inv = "private-shared-inv-1";
    let mut shared_bes =
        PublishBuildEventClient::with_interceptor(grpc_channel.clone(), static_auth);
    let priv_events = vec![
        bes_event_request_for(
            "",
            private_inv,
            1,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Started(BuildStarted {
                    uuid: private_inv.to_string(),
                    command: "build".to_string(),
                    ..Default::default()
                })),
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            "",
            private_inv,
            2,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::BuildMetadata(BuildMetadata {
                    metadata: HashMap::from([("COMMIT_SHA".to_string(), commit_sha.to_string())]),
                })),
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            "",
            private_inv,
            3,
            bazel_any_event(BazelBuildEvent {
                #[allow(deprecated)]
                payload: Some(BesPayload::Action(ActionExecuted {
                    success: false,
                    r#type: "Compile".to_string(),
                    exit_code: 1,
                    label: "//internal:secret".to_string(),
                    stderr: Some(BesFile {
                        name: "stderr".to_string(),
                        digest: shared_secret_digest.hash.clone(),
                        length: shared_secret_digest.size_bytes,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            "",
            private_inv,
            4,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Finished(BuildFinished::default())),
                last_message: true,
                ..Default::default()
            }),
        ),
        bes_event_request_for(
            "",
            private_inv,
            5,
            GoogleBuildEventKind::ComponentStreamFinished(BuildComponentStreamFinished {
                r#type: 1,
            }),
        ),
    ];
    let mut acks = shared_bes
        .publish_build_tool_event_stream(tokio_stream::iter(priv_events))
        .await
        .unwrap()
        .into_inner();
    while acks.message().await.unwrap().is_some() {}

    let index_html = http.get(format!("{http_base}/")).send().await.unwrap();
    assert_eq!(index_html.status(), StatusCode::OK);
    let html_text = index_html.text().await.unwrap();
    assert!(
        html_text.contains(r#""PUBLIC_BES":true"#),
        "SPA index.html must inject PUBLIC_BES:true"
    );

    let builds_resp = http
        .get(format!(
            "{http_base}/api/builds?tenant={TENANT}&commit={commit_sha}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(builds_resp.status(), StatusCode::OK);
    let builds_body: serde_json::Value =
        serde_json::from_slice(&builds_resp.bytes().await.unwrap()).unwrap();
    let ids: Vec<&str> = builds_body["builds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["invocation_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec![pub_inv]);

    let graph_resp = http
        .get(format!("{http_base}/api/builds/{pub_inv}/graph?limit=1"))
        .send()
        .await
        .unwrap();
    assert_eq!(graph_resp.status(), StatusCode::OK);
    let graph: serde_json::Value =
        serde_json::from_slice(&graph_resp.bytes().await.unwrap()).unwrap();
    assert_eq!(graph["state"], "unavailable");
    assert_eq!(graph["build_status"], "failure");
    assert_eq!(graph["next_seq"], 6);
    assert_eq!(graph["summary_seq"], 6);
    assert_eq!(graph["total"], 1);
    assert_eq!(graph["nodes"][0]["label"], "//pkg:public_test");
    assert_eq!(graph["nodes"][0]["status"], "failed");
    assert!(graph["nodes"][0].get("command_line").is_none());

    let delta_resp = http
        .get(format!(
            "{http_base}/api/builds/{pub_inv}/graph/delta?since_seq=4"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(delta_resp.status(), StatusCode::OK);
    let delta: serde_json::Value =
        serde_json::from_slice(&delta_resp.bytes().await.unwrap()).unwrap();
    assert_eq!(delta["next_seq"], 6);
    assert_eq!(delta["summary_seq"], 6);
    assert_eq!(delta["build_status"], "failure");
    assert_eq!(delta["resync_required"], false);
    assert_eq!(delta["deltas"].as_array().unwrap().len(), 1);
    assert_eq!(delta["deltas"][0]["label"], "//pkg:public_test");
    assert_eq!(delta["deltas"][0]["status"], "failed");

    let inputs_resp = http
        .get(format!("{http_base}/api/builds/{pub_inv}/inputs"))
        .send()
        .await
        .unwrap();
    assert_eq!(inputs_resp.status(), StatusCode::OK);
    let inputs_text = inputs_resp.text().await.unwrap();
    assert!(
        !inputs_text.contains("oidc.internal")
            && !inputs_text.contains("runtime.internal")
            && !inputs_text.contains("cache.internal"),
        "GitHub Actions runtime/OIDC URLs leaked in /inputs: {inputs_text}"
    );
    assert!(inputs_text.contains("<redacted>"));

    let blob_ok = http
        .get(format!(
            "{http_base}/api/builds/{pub_inv}/blobs/{}/{}",
            pub_stderr_digest.hash, pub_stderr_digest.size_bytes
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(blob_ok.status(), StatusCode::OK);
    assert_eq!(
        blob_ok.bytes().await.unwrap().as_ref(),
        pub_stderr.as_slice()
    );

    let cross_blob = http
        .get(format!(
            "{http_base}/api/builds/{pub_inv}/blobs/{}/{}",
            shared_secret_digest.hash, shared_secret_digest.size_bytes
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(cross_blob.status(), StatusCode::NOT_FOUND);

    for private_path in [
        format!("/api/builds/{private_inv}"),
        format!("/api/builds/{private_inv}/events"),
        format!("/api/builds/{private_inv}/log"),
        format!("/api/builds/{private_inv}/inputs"),
        format!("/api/builds/{private_inv}/graph"),
        format!("/api/builds/{private_inv}/graph/delta?since_seq=0"),
        format!(
            "/api/builds/{private_inv}/blobs/{}/{}",
            shared_secret_digest.hash, shared_secret_digest.size_bytes
        ),
    ] {
        let resp = http
            .get(format!("{http_base}{private_path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "anonymous access to {private_path} must return 404"
        );
    }

    for protected in [
        "/api/ws".to_string(),
        "/api/workers".to_string(),
        format!(
            "/api/blobs/{}/{}",
            pub_stderr_digest.hash, pub_stderr_digest.size_bytes
        ),
        "/api/cas/urls".to_string(),
        "/api/sandboxes".to_string(),
        "/api/proxy/externals".to_string(),
        "/api/report".to_string(),
        "/api/warm-profiles".to_string(),
        "/mcp".to_string(),
        "/api/graphs/ws".to_string(),
    ] {
        let resp = http
            .get(format!("{http_base}{protected}"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::UNAUTHORIZED,
            "anonymous GET {protected} must return 401"
        );
        let gh_resp = http
            .get(format!("{http_base}{protected}"))
            .header(header::AUTHORIZATION, format!("Bearer {gh_jwt}"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            gh_resp.status(),
            StatusCode::FORBIDDEN,
            "GitHub JWT GET {protected} must return 403"
        );
    }

    let internal_ok = http
        .get(format!("{http_base}/api/builds/{private_inv}"))
        .header(header::AUTHORIZATION, "Bearer ci-machine-token")
        .send()
        .await
        .unwrap();
    assert_eq!(internal_ok.status(), StatusCode::OK);

    let enabled_config = std::fs::read_to_string(&config_path).unwrap();
    let mut disabled_config: serde_json::Value = serde_json::from_str(&enabled_config).unwrap();
    disabled_config["repos"][0]["disabled"] = serde_json::json!(true);
    std::fs::write(&config_path, disabled_config.to_string()).unwrap();
    let disabled_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let response = http
            .get(format!("{http_base}/api/builds/{pub_inv}/graph"))
            .send()
            .await
            .unwrap();
        if response.status() == StatusCode::UNAUTHORIZED {
            break;
        }
        assert!(Instant::now() < disabled_deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    std::fs::write(&config_path, "not json\n").unwrap();
    let preserved = http
        .get(format!("{http_base}/api/builds/{pub_inv}/graph"))
        .send()
        .await
        .unwrap();
    assert_eq!(preserved.status(), StatusCode::UNAUTHORIZED);
    std::fs::write(&config_path, enabled_config).unwrap();
    let restored_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let response = http
            .get(format!("{http_base}/api/builds/{pub_inv}/graph"))
            .send()
            .await
            .unwrap();
        if response.status() == StatusCode::OK {
            break;
        }
        assert!(Instant::now() < restored_deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    std::fs::write(
        dir.path().join("bes").join(pub_inv).join("events.jsonl"),
        "not json\n",
    )
    .unwrap();
    let empty_resp = http
        .get(format!(
            "{http_base}/api/builds/{pub_inv}/graph/delta?since_seq=6"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(empty_resp.status(), StatusCode::OK);
    let empty: serde_json::Value =
        serde_json::from_slice(&empty_resp.bytes().await.unwrap()).unwrap();
    assert_eq!(empty["next_seq"], 6);
    assert_eq!(empty["summary_seq"], 6);
    assert_eq!(empty["build_status"], "failure");
    assert!(empty["deltas"].as_array().unwrap().is_empty());
    assert_eq!(empty["resync_required"], false);
    let metrics = http
        .get(format!("{http_base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let snapshot_requests = metrics
        .lines()
        .find(|line| {
            line.starts_with("rbe_build_graph_requests_total{outcome=\"ok\",route=\"snapshot\"} ")
        })
        .and_then(|line| line.split_whitespace().last())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("missing snapshot metric: {metrics}"));
    assert!(snapshot_requests >= 2, "{metrics}");
    assert!(metrics.contains("rbe_build_graph_requests_total{outcome=\"ok\",route=\"delta\"} 2"));
    assert!(!metrics.contains("invocation_id="));

    let _ = child.start_kill();
}

fn sample_e2e_graph_zstd(
    workspace: &str,
    warning: Option<&str>,
    modules_error: Option<&str>,
) -> (Vec<u8>, String) {
    let query = r#"{"type":"SOURCE_FILE","sourceFile":{"name":"//lib:core.rs"}}
{"type":"RULE","rule":{"name":"//lib:core","ruleClass":"rust_library","ruleInput":["//lib:core.rs"]}}
{"type":"RULE","rule":{"name":"//app:server","ruleClass":"rust_binary","ruleInput":["//lib:core"]}}
"#;
    let parsed = parse_bazel_query(Cursor::new(query)).unwrap();
    let modules = if modules_error.is_some() {
        None
    } else {
        Some(
            parse_mod_graph(
                br#"{"key":"<root>","name":"rules_vite","version":"0.1.0","dependencies":[{"key":"bazel_skylib@1.7.1","name":"bazel_skylib","version":"1.7.1","dependencies":[]}]}"#,
            )
            .unwrap(),
        )
    };
    let meta = SnapshotMeta {
        workspace: workspace.to_string(),
        commit: Some("cafebabe1234".to_string()),
        branch: Some("main".to_string()),
        generated_at: "2026-12-14T00:00:00Z".to_string(),
        git_available: false,
        warning: warning.map(str::to_string),
        modules_error: modules_error.map(str::to_string),
        bazel_query_ms: 12,
        git_log_ms: 0,
        mod_graph_ms: 4,
    };
    let snap = build_snapshot(parsed, Vec::new(), modules, meta).unwrap();
    let encoded = encode_zstd(&snap).unwrap();
    (encoded.bytes, encoded.sha256)
}

#[tokio::test]
async fn real_server_serves_public_graph_readonly_isolates_tenants_and_redacts_urls() {
    let github_issuer = start_mock_github_oidc().await;
    let primary_issuer = start_mock_github_oidc().await;
    let bin = PathBuf::from(std::env::var("RBE_SERVER_BIN").expect("RBE_SERVER_BIN is not set"));
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("github-oidc.json");
    let private_tenant = "gh-private-repo";
    let config_json = serde_json::json!({
        "issuer": github_issuer,
        "audience": AUDIENCE,
        "repos": [
            {
                "tenant": TENANT,
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "default_branch": "main",
                "pr_role": "developer",
                "allowed_workflow_ref_prefixes": [
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
                ],
                "public_bes": true
            },
            {
                "tenant": private_tenant,
                "repository_id": "999999999",
                "repository_owner_id": "13787208",
                "default_branch": "main",
                "pr_role": "developer",
                "allowed_workflow_ref_prefixes": [
                    "xangcastle/private_repo/.github/workflows/ci.yml@"
                ],
                "public_bes": false
            }
        ]
    })
    .to_string();
    std::fs::write(&config_path, config_json).unwrap();

    let grpc_port = free_port();
    let http_port = free_port();
    let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
    let err_log = log.try_clone().unwrap();
    let mut child = TokioCommand::new(&bin)
        .env("FERRIS_PORT", grpc_port.to_string())
        .env("FERRIS_HTTP_PORT", http_port.to_string())
        .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
        .env("FERRIS_CACHE_DIR", dir.path().join("cache"))
        .env("FERRIS_PUBLIC_CAS_DIR", dir.path().join("public-cas"))
        .env("FERRIS_BES_DATA_DIR", dir.path().join("bes"))
        .env("FERRIS_AUTH_ENABLED", "true")
        .env("FERRIS_GRPC_AUTH_ENABLED", "true")
        .env("FERRIS_OIDC_ISSUER", &primary_issuer)
        .env(
            "FERRIS_TENANT_GROUPS",
            format!("pub={TENANT},priv={private_tenant}"),
        )
        .env("FERRIS_TENANT_OPERATOR_ROLE", "rbe-admin")
        .env(
            "FERRIS_AUTH_STATIC_TOKENS",
            format!("{TENANT}:pub-graph-token,{private_tenant}:priv-graph-token"),
        )
        .env("FERRIS_GITHUB_OIDC_CONFIG", &config_path)
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err_log))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ferris-server for public graph e2e");

    let http_base = format!("http://127.0.0.1:{http_port}");
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(dir.path().join("server.log")).unwrap_or_default();
            panic!("ferris-server exited early with {status}:\n{logs}");
        }
        if let Ok(resp) = http.get(format!("{http_base}/readyz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting for /readyz");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut op_header = Header::new(Algorithm::RS256);
    op_header.kid = Some("gh-e2e".to_string());
    let op_claims = serde_json::json!({
        "iss": primary_issuer,
        "sub": "ops-user",
        "preferred_username": "ops",
        "realm_access": { "roles": ["rbe-admin"] },
        "iat": now,
        "exp": now + 600,
    });
    let op_jwt = jsonwebtoken::encode(
        &op_header,
        &op_claims,
        &EncodingKey::from_rsa_pem(GITHUB_TEST_KEY.as_bytes()).unwrap(),
    )
    .unwrap();

    let (pub_bytes, pub_sha) = sample_e2e_graph_zstd(
        "rules-vite",
        Some("partial query from https://ci-user:top-secret-pw@git.internal/rules_vite.git"),
        None,
    );
    let (shared_bytes, shared_sha) = sample_e2e_graph_zstd("internal-monorepo", None, None);
    let (priv_bytes, priv_sha) = sample_e2e_graph_zstd("private-repo", None, None);

    for (uri, token, bytes, sha) in [
        (
            format!("/api/graphs/rules-vite?tenant={TENANT}"),
            "pub-graph-token".to_string(),
            pub_bytes.clone(),
            pub_sha.clone(),
        ),
        (
            "/api/graphs/internal-monorepo".to_string(),
            op_jwt.clone(),
            shared_bytes,
            shared_sha,
        ),
        (
            format!("/api/graphs/private-repo?tenant={private_tenant}"),
            "priv-graph-token".to_string(),
            priv_bytes,
            priv_sha,
        ),
    ] {
        let resp = http
            .put(format!("{http_base}{uri}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header("x-graph-sha256", sha)
            .body(bytes)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "PUT {uri} failed");
    }

    let list_resp = http
        .get(format!("{http_base}/api/graphs"))
        .send()
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_text = list_resp.text().await.unwrap();
    assert!(
        !list_text.contains("top-secret-pw"),
        "URL credentials leaked in public /api/graphs: {list_text}"
    );
    assert!(list_text.contains("ci-user:<redacted>@git.internal"));
    let list_json: serde_json::Value = serde_json::from_str(&list_text).unwrap();
    let workspaces = list_json["workspaces"].as_array().unwrap();
    assert_eq!(workspaces.len(), 1);
    assert_eq!(workspaces[0]["tenant"], TENANT);
    assert_eq!(workspaces[0]["workspace"], "rules-vite");

    for empty_filter in [
        "/api/graphs?tenant=_shared".to_string(),
        format!("/api/graphs?tenant={private_tenant}"),
    ] {
        let resp = http
            .get(format!("{http_base}{empty_filter}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
        assert!(
            body["workspaces"].as_array().unwrap().is_empty(),
            "anonymous {empty_filter} must return empty workspaces"
        );
    }

    for public_ok in [
        "/api/graphs/rules-vite/status",
        "/api/graphs/rules-vite/roots",
        "/api/graphs/rules-vite/roots?graph=modules",
        "/api/graphs/rules-vite/children?label=%2F%2Fapp%3Aserver",
        "/api/graphs/rules-vite/parents?label=%2F%2Flib%3Acore",
        "/api/graphs/rules-vite/hotspots?of=targets&sort=dependents",
    ] {
        let resp = http
            .get(format!("{http_base}{public_ok}"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "anonymous GET {public_ok} must succeed"
        );
        let text = resp.text().await.unwrap();
        assert!(!text.contains("top-secret-pw"));
    }

    for isolated_404 in [
        "/api/graphs/internal-monorepo/roots".to_string(),
        "/api/graphs/internal-monorepo/roots?tenant=_shared".to_string(),
        "/api/graphs/internal-monorepo/status?tenant=_shared".to_string(),
        "/api/graphs/internal-monorepo/children?label=%2F%2Flib%3Acore".to_string(),
        "/api/graphs/internal-monorepo/parents?label=%2F%2Flib%3Acore".to_string(),
        "/api/graphs/internal-monorepo/hotspots".to_string(),
        "/api/graphs/private-repo/roots".to_string(),
        format!("/api/graphs/private-repo/roots?tenant={private_tenant}"),
        format!("/api/graphs/private-repo/status?tenant={private_tenant}"),
    ] {
        let resp = http
            .get(format!("{http_base}{isolated_404}"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "anonymous GET {isolated_404} must return 404"
        );
    }

    let anon_put = http
        .put(format!("{http_base}/api/graphs/rules-vite?tenant={TENANT}"))
        .header("x-graph-sha256", &pub_sha)
        .body(pub_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(anon_put.status(), StatusCode::UNAUTHORIZED);

    let anon_del = http
        .delete(format!("{http_base}/api/graphs/rules-vite?tenant={TENANT}"))
        .send()
        .await
        .unwrap();
    assert_eq!(anon_del.status(), StatusCode::UNAUTHORIZED);

    let anon_get_bare = http
        .get(format!("{http_base}/api/graphs/rules-vite"))
        .send()
        .await
        .unwrap();
    assert_eq!(anon_get_bare.status(), StatusCode::UNAUTHORIZED);

    let gh_jwt = sign_github_jwt(&github_issuer, AUDIENCE, "push", "refs/heads/main");
    for path in ["/api/graphs", "/api/graphs/rules-vite/roots"] {
        let resp = http
            .get(format!("{http_base}{path}"))
            .header(header::AUTHORIZATION, format!("Bearer {gh_jwt}"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "GitHub JWT on {path} must return 403"
        );
    }

    let op_list = http
        .get(format!("{http_base}/api/graphs"))
        .header(header::AUTHORIZATION, format!("Bearer {op_jwt}"))
        .send()
        .await
        .unwrap();
    assert_eq!(op_list.status(), StatusCode::OK);
    let op_json: serde_json::Value =
        serde_json::from_slice(&op_list.bytes().await.unwrap()).unwrap();
    assert_eq!(op_json["workspaces"].as_array().unwrap().len(), 3);

    let _ = child.start_kill();
}

#[tokio::test]
async fn real_server_allows_default_branch_github_oidc_graph_publish_for_public_bes_only() {
    let (github_issuer, token_url, token_calls) =
        start_mock_github_oidc_with_token_endpoint().await;
    let bin = PathBuf::from(std::env::var("RBE_SERVER_BIN").expect("RBE_SERVER_BIN is not set"));
    let cli_bin = PathBuf::from(std::env::var("RBE_CLI_BIN").expect("RBE_CLI_BIN is not set"));
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("github-oidc.json");
    let private_tenant = "gh-private-repo";
    let config_json = serde_json::json!({
        "issuer": github_issuer,
        "audience": AUDIENCE,
        "repos": [
            {
                "tenant": TENANT,
                "repository_id": "1398659858",
                "repository_owner_id": "13787208",
                "default_branch": "main",
                "pr_role": "developer",
                "allowed_workflow_ref_prefixes": [
                    "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
                ],
                "public_bes": true
            },
            {
                "tenant": private_tenant,
                "repository_id": "999999999",
                "repository_owner_id": "13787208",
                "default_branch": "main",
                "pr_role": "developer",
                "allowed_workflow_ref_prefixes": [
                    "xangcastle/private_repo/.github/workflows/ci.yml@"
                ],
                "public_bes": false
            }
        ]
    })
    .to_string();
    std::fs::write(&config_path, config_json).unwrap();

    let grpc_port = free_port();
    let http_port = free_port();
    let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
    let err_log = log.try_clone().unwrap();
    let mut child = TokioCommand::new(&bin)
        .env("FERRIS_PORT", grpc_port.to_string())
        .env("FERRIS_HTTP_PORT", http_port.to_string())
        .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
        .env("FERRIS_CACHE_DIR", dir.path().join("cache"))
        .env("FERRIS_PUBLIC_CAS_DIR", dir.path().join("public-cas"))
        .env("FERRIS_BES_DATA_DIR", dir.path().join("bes"))
        .env("FERRIS_AUTH_ENABLED", "true")
        .env("FERRIS_GRPC_AUTH_ENABLED", "true")
        .env("FERRIS_AUTH_STATIC_TOKENS", "ci-machine-token")
        .env("FERRIS_GITHUB_OIDC_CONFIG", &config_path)
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err_log))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ferris-server for public graph publish e2e");

    let http_base = format!("http://127.0.0.1:{http_port}");
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(dir.path().join("server.log")).unwrap_or_default();
            panic!("ferris-server exited early with {status}:\n{logs}");
        }
        if let Ok(resp) = http.get(format!("{http_base}/readyz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting for /readyz");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let pub_main_jwt = sign_github_jwt(&github_issuer, AUDIENCE, "push", "refs/heads/main");
    let pub_pr_jwt = sign_github_jwt(
        &github_issuer,
        AUDIENCE,
        "pull_request",
        "refs/pull/42/merge",
    );
    let priv_main_jwt = sign_github_jwt_for(
        &github_issuer,
        AUDIENCE,
        "999999999",
        "13787208",
        "xangcastle/private_repo/.github/workflows/ci.yml",
        "push",
        "refs/heads/main",
    );

    let (pub_bytes, pub_sha) = sample_e2e_graph_zstd(
        "rules-vite",
        Some("partial query from https://ci-user:secret-pub@git.internal/rules_vite.git"),
        None,
    );
    let (shared_bytes, shared_sha) = sample_e2e_graph_zstd("internal-mono", None, None);

    let shared_put = http
        .put(format!("{http_base}/api/graphs/internal-mono"))
        .header(header::AUTHORIZATION, "Bearer ci-machine-token")
        .header("x-graph-sha256", &shared_sha)
        .body(shared_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(shared_put.status(), StatusCode::OK);

    let pub_put = http
        .put(format!("{http_base}/api/graphs/rules-vite"))
        .header(header::AUTHORIZATION, format!("Bearer {pub_main_jwt}"))
        .header("x-graph-sha256", &pub_sha)
        .body(pub_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(pub_put.status(), StatusCode::OK);
    let pub_put_text = pub_put.text().await.unwrap();
    assert!(!pub_put_text.contains("secret-pub"));
    let pub_put_json: serde_json::Value = serde_json::from_str(&pub_put_text).unwrap();
    assert_eq!(pub_put_json["tenant"], TENANT);
    assert_eq!(pub_put_json["workspace"], "rules-vite");

    let cross_shared = http
        .put(format!(
            "{http_base}/api/graphs/internal-mono?tenant=_shared"
        ))
        .header(header::AUTHORIZATION, format!("Bearer {pub_main_jwt}"))
        .header("x-graph-sha256", &pub_sha)
        .body(pub_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(cross_shared.status(), StatusCode::BAD_REQUEST);

    let cross_other = http
        .put(format!(
            "{http_base}/api/graphs/rules-vite?tenant={private_tenant}"
        ))
        .header(header::AUTHORIZATION, format!("Bearer {pub_main_jwt}"))
        .header("x-graph-sha256", &pub_sha)
        .body(pub_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(cross_other.status(), StatusCode::FORBIDDEN);

    let pr_put = http
        .put(format!("{http_base}/api/graphs/rules-vite"))
        .header(header::AUTHORIZATION, format!("Bearer {pub_pr_jwt}"))
        .header("x-graph-sha256", &pub_sha)
        .body(pub_bytes.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(pr_put.status(), StatusCode::FORBIDDEN);

    let priv_put = http
        .put(format!("{http_base}/api/graphs/private-repo"))
        .header(header::AUTHORIZATION, format!("Bearer {priv_main_jwt}"))
        .header("x-graph-sha256", &pub_sha)
        .body(pub_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(priv_put.status(), StatusCode::FORBIDDEN);

    let gh_del = http
        .delete(format!("{http_base}/api/graphs/rules-vite"))
        .header(header::AUTHORIZATION, format!("Bearer {pub_main_jwt}"))
        .send()
        .await
        .unwrap();
    assert_eq!(gh_del.status(), StatusCode::FORBIDDEN);

    for forbidden_get in [
        "/api/graphs",
        "/api/graphs/rules-vite/roots",
        "/api/builds",
        "/api/workers",
    ] {
        let resp = http
            .get(format!("{http_base}{forbidden_get}"))
            .header(header::AUTHORIZATION, format!("Bearer {pub_main_jwt}"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "GitHub JWT GET {forbidden_get} must remain 403"
        );
    }

    let anon_list = http
        .get(format!("{http_base}/api/graphs"))
        .send()
        .await
        .unwrap();
    assert_eq!(anon_list.status(), StatusCode::OK);
    let anon_json: serde_json::Value =
        serde_json::from_slice(&anon_list.bytes().await.unwrap()).unwrap();
    let list_ws = anon_json["workspaces"].as_array().unwrap();
    assert_eq!(list_ws.len(), 1);
    assert_eq!(list_ws[0]["tenant"], TENANT);
    assert_eq!(list_ws[0]["workspace"], "rules-vite");

    let anon_shared = http
        .get(format!("{http_base}/api/graphs/internal-mono/roots"))
        .send()
        .await
        .unwrap();
    assert_eq!(anon_shared.status(), StatusCode::NOT_FOUND);

    let checkout_dir = dir.path().join("checkout");
    std::fs::create_dir_all(&checkout_dir).unwrap();
    std::fs::write(
        checkout_dir.join("MODULE.bazel"),
        "module(name = \"cli_oidc_ws\", version = \"0.1.0\")\n",
    )
    .unwrap();
    let fake_bazel = dir.path().join("fake-bazel.sh");
    std::fs::write(
        &fake_bazel,
        "#!/usr/bin/env bash\nset -euo pipefail\nif [[ -n \"${FERRIS_TEST_BAZEL_LOG:-}\" ]]; then\n  printf '%s\\n' \"$*\" >> \"${FERRIS_TEST_BAZEL_LOG}\"\nfi\nif [[ \"$1\" == --bazelrc=* ]]; then\n  shift\nfi\nif [[ \"${!#}\" != \"--bes_backend=\" ]]; then\n  echo 'BES was not disabled' >&2\n  exit 90\nfi\nif [[ \"$1\" == \"query\" ]]; then\n  printf '%s\\n' '{\"type\":\"SOURCE_FILE\",\"sourceFile\":{\"name\":\"//lib:core.rs\"}}' '{\"type\":\"RULE\",\"rule\":{\"name\":\"//lib:core\",\"ruleClass\":\"rust_library\",\"ruleInput\":[\"//lib:core.rs\"]}}'\n  exit 0\nfi\nif [[ \"$1\" == \"mod\" ]]; then\n  printf '%s\\n' '{\"key\":\"<root>\",\"name\":\"cli_root\",\"version\":\"\",\"apparentName\":\"cli_root\",\"dependencies\":[],\"indirectDependencies\":[],\"cycles\":[],\"root\":true}'\n  exit 0\nfi\nexit 1\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(&fake_bazel).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake_bazel, perms).unwrap();
    }

    let runner_temp = dir.path().join("runner-temp");
    std::fs::create_dir_all(&runner_temp).unwrap();
    let cli_out = TokioCommand::new(&cli_bin)
        .args([
            "graph",
            "publish",
            "--api-url",
            &http_base,
            "--github-oidc",
            "--audience",
            AUDIENCE,
            "--dir",
            checkout_dir.to_str().unwrap(),
            "--bazel",
            fake_bazel.to_str().unwrap(),
            "--no-git",
            "--no-modules",
        ])
        .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
        .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
        .env("RUNNER_TEMP", &runner_temp)
        .output()
        .await
        .expect("run ferris-cli graph publish --github-oidc");
    assert!(
        cli_out.status.success(),
        "ferris-cli graph publish --github-oidc failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&cli_out.stdout),
        String::from_utf8_lossy(&cli_out.stderr)
    );
    assert!(token_calls.load(Ordering::SeqCst) >= 1);

    let cli_roots = http
        .get(format!("{http_base}/api/graphs/cli_oidc_ws/roots"))
        .send()
        .await
        .unwrap();
    assert_eq!(cli_roots.status(), StatusCode::OK);

    let fake_bin_dir = dir.path().join("fake-bin");
    std::fs::create_dir_all(&fake_bin_dir).unwrap();
    std::fs::copy(&fake_bazel, fake_bin_dir.join("bazel")).unwrap();
    std::fs::copy(&fake_bazel, fake_bin_dir.join("bazelisk")).unwrap();
    let bazel_log = dir.path().join("bazel-argv.log");
    for (workspace, checkout) in [
        ("cli_root", dir.path().join("checkout-root")),
        ("cli_nested", dir.path().join("checkout-nested")),
    ] {
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::write(
            checkout.join("MODULE.bazel"),
            format!("module(name = \"{workspace}\")\n"),
        )
        .unwrap();
        let bazelrc = checkout.join(".bazelrc.ferris");
        let setup_out = TokioCommand::new(setup_script_path())
            .env(
                "PATH",
                format!(
                    "{}:{}",
                    fake_bin_dir.display(),
                    std::env::var("PATH").unwrap()
                ),
            )
            .env("GITHUB_EVENT_NAME", "push")
            .env("GITHUB_REF", "refs/heads/main")
            .env("GITHUB_REF_NAME", "main")
            .env("GITHUB_REPOSITORY", "xangcastle/rules_vite")
            .env("GITHUB_SERVER_URL", "https://github.com")
            .env("GITHUB_SHA", "cafebabe0001")
            .env("GITHUB_RUN_ID", "9001")
            .env("GITHUB_JOB", "graph")
            .env("GITHUB_WORKSPACE", &checkout)
            .env("GITHUB_OUTPUT", checkout.join("github-output"))
            .env("GITHUB_STEP_SUMMARY", checkout.join("github-summary"))
            .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
            .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
            .env("FERRIS_SETUP_TENANT", TENANT)
            .env("FERRIS_SETUP_GRPC_ENDPOINT", "")
            .env("FERRIS_SETUP_BES_URL", &http_base)
            .env("FERRIS_SETUP_BES", "false")
            .env("FERRIS_SETUP_REMOTE_CACHE", "false")
            .env("FERRIS_SETUP_REMOTE_EXEC", "false")
            .env("FERRIS_SETUP_REMOTE_DOWNLOADER", "false")
            .env("FERRIS_SETUP_GRAPH", "true")
            .env("FERRIS_SETUP_WORKSPACE", workspace)
            .env("FERRIS_SETUP_DIR", &checkout)
            .env("FERRIS_SETUP_DEFAULT_BRANCH", "main")
            .env("FERRIS_SETUP_CLI", &cli_bin)
            .env("FERRIS_SETUP_BAZELRC", &bazelrc)
            .env("FERRIS_SETUP_AUDIENCE", AUDIENCE)
            .env("FERRIS_SETUP_VERSION", "")
            .env("FERRIS_SETUP_SHA256", "")
            .env("FERRIS_SETUP_RELEASE_REPO", "ferrisbuild/ferrisbuild")
            .env("FERRIS_SETUP_WRITE_SUMMARY", "false")
            .env("FERRIS_TEST_BAZEL_LOG", &bazel_log)
            .env("RUNNER_TEMP", &runner_temp)
            .output()
            .await
            .expect("run github/setup graph publish");
        assert!(
            setup_out.status.success(),
            "setup graph publish failed for {workspace}:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&setup_out.stdout),
            String::from_utf8_lossy(&setup_out.stderr)
        );
        let enabled = std::fs::read_to_string(checkout.join("github-output")).unwrap();
        assert!(enabled.contains("enabled=true"), "{enabled}");
        assert!(enabled.contains("ferris-cli="), "{enabled}");
    }

    let argv = std::fs::read_to_string(&bazel_log).unwrap();
    let calls: Vec<&str> = argv.lines().collect();
    assert_eq!(calls.len(), 4, "{argv}");
    for call in calls {
        assert!(call.starts_with("--bazelrc="), "{call}");
        assert!(call.ends_with("--bes_backend="), "{call}");
    }

    let anon_after_setup = http
        .get(format!("{http_base}/api/graphs"))
        .send()
        .await
        .unwrap();
    assert_eq!(anon_after_setup.status(), StatusCode::OK);
    let after_json: serde_json::Value =
        serde_json::from_slice(&anon_after_setup.bytes().await.unwrap()).unwrap();
    let after_ws = after_json["workspaces"].as_array().unwrap();
    assert_eq!(after_ws.len(), 4, "{after_json}");
    for workspace in ["cli_root", "cli_nested"] {
        assert!(
            after_ws.iter().any(|entry| entry["workspace"] == workspace),
            "missing {workspace} in {after_json}"
        );
    }

    let _ = child.start_kill();
}

#[tokio::test]
async fn single_host_builds_ferrisbuild_dev_default_authenticates_against_real_server() {
    let public_audience = "https://app.ferris.build";
    let (issuer, token_url, token_calls) = start_mock_github_oidc_with_token_endpoint().await;
    let bin = PathBuf::from(std::env::var("RBE_SERVER_BIN").expect("RBE_SERVER_BIN is not set"));
    let cli_bin = PathBuf::from(std::env::var("RBE_CLI_BIN").expect("RBE_CLI_BIN is not set"));
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("github-oidc.json");
    let config = serde_json::json!({
        "issuer": issuer,
        "audience": public_audience,
        "repos": [{
            "tenant": TENANT,
            "repository_id": "1398659858",
            "repository_owner_id": "13787208",
            "default_branch": "main",
            "allowed_workflow_ref_prefixes": [
                "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
            ],
            "public_bes": true
        }]
    });
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    let grpc_port = free_port();
    let http_port = free_port();
    let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
    let err_log = log.try_clone().unwrap();
    let mut child = TokioCommand::new(&bin)
        .env("FERRIS_PORT", grpc_port.to_string())
        .env("FERRIS_HTTP_PORT", http_port.to_string())
        .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
        .env("FERRIS_CACHE_DIR", dir.path().join("cache"))
        .env("FERRIS_BES_DATA_DIR", dir.path().join("bes"))
        .env("FERRIS_AUTH_ENABLED", "true")
        .env("FERRIS_GRPC_AUTH_ENABLED", "true")
        .env("FERRIS_AUTH_STATIC_TOKENS", "ci-machine-token")
        .env("FERRIS_AUTH_WORKER_TOKENS", "worker-machine-token")
        .env("FERRIS_GITHUB_OIDC_CONFIG", &config_path)
        .env(
            "FERRIS_OIDC_ISSUER",
            "https://keycloak.internal.example/realms/internal",
        )
        .env("FERRIS_OIDC_UI_CLIENT", "ferris-rbe-ui")
        .env("FERRIS_PUBLIC_BES_HOSTS", "app.ferris.build")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err_log))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ferris-server");

    let http_base = format!("http://127.0.0.1:{http_port}");
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(dir.path().join("server.log")).unwrap_or_default();
            panic!("ferris-server exited early with {status}:\n{logs}");
        }
        if let Ok(resp) = http.get(format!("{http_base}/readyz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "server did not become ready");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let runner_temp = dir.path().join("runner-temp");
    std::fs::create_dir_all(&runner_temp).unwrap();
    let bazelrc_path = dir.path().join(".bazelrc.ferris");
    let gh_output = dir.path().join("gh-output");
    let gh_summary = dir.path().join("gh-summary");
    std::fs::write(&gh_output, "").unwrap();
    std::fs::write(&gh_summary, "").unwrap();

    let setup_out = TokioCommand::new("bash")
        .arg(setup_script_path())
        .env("RUNNER_TEMP", &runner_temp)
        .env("GITHUB_OUTPUT", &gh_output)
        .env("GITHUB_STEP_SUMMARY", &gh_summary)
        .env("GITHUB_EVENT_NAME", "push")
        .env("GITHUB_REF_NAME", "main")
        .env("GITHUB_SERVER_URL", "https://github.com")
        .env("GITHUB_REPOSITORY", "xangcastle/rules_vite")
        .env("GITHUB_SHA", "cafebabe0001")
        .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
        .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
        .env("FERRIS_SETUP_TENANT", TENANT)
        .env("FERRIS_SETUP_GRPC_ENDPOINT", "")
        .env("FERRIS_SETUP_BES_URL", "")
        .env("FERRIS_SETUP_BES", "true")
        .env("FERRIS_SETUP_REMOTE_CACHE", "true")
        .env("FERRIS_SETUP_REMOTE_EXEC", "true")
        .env("FERRIS_SETUP_CLI", &cli_bin)
        .env("FERRIS_SETUP_BAZELRC", &bazelrc_path)
        .output()
        .await
        .expect("run github/setup/setup.sh");
    assert!(
        setup_out.status.success(),
        "github/setup failed: {}",
        String::from_utf8_lossy(&setup_out.stderr)
    );

    let rc_text = std::fs::read_to_string(&bazelrc_path).unwrap();
    assert!(rc_text.contains("common --remote_cache=grpcs://app.ferris.build\n"));
    assert!(rc_text.contains("common --remote_executor=grpcs://app.ferris.build\n"));
    assert!(rc_text.contains("common --bes_backend=grpcs://app.ferris.build\n"));
    assert!(rc_text.contains("common --bes_results_url=https://app.ferris.build/builds/\n"));
    let helper_path = rc_text
        .lines()
        .find_map(|line| line.strip_prefix("common --credential_helper=app.ferris.build="))
        .expect("single-host credential_helper line");

    let mut helper = TokioCommand::new(helper_path)
        .arg("get")
        .env("RUNNER_TEMP", &runner_temp)
        .env("ACTIONS_ID_TOKEN_REQUEST_URL", &token_url)
        .env("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "gh-actions-e2e-req-token")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn helper");
    {
        use tokio::io::AsyncWriteExt as _;
        let mut stdin = helper.stdin.take().unwrap();
        stdin
            .write_all(br#"{"uri":"grpcs://app.ferris.build"}"#)
            .await
            .unwrap();
    }
    let helper_out = helper.wait_with_output().await.unwrap();
    assert!(helper_out.status.success());
    assert_eq!(token_calls.load(Ordering::SeqCst), 1);

    let cred_json: serde_json::Value = serde_json::from_slice(&helper_out.stdout).unwrap();
    let bearer = cred_json["headers"]["Authorization"][0]
        .as_str()
        .expect("Authorization header")
        .strip_prefix("Bearer ")
        .expect("Bearer prefix");

    let grpc_channel = Channel::from_shared(format!("http://127.0.0.1:{grpc_port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let auth = BearerAuth::new(Some(bearer)).unwrap();
    let mut caps = CapabilitiesClient::with_interceptor(grpc_channel.clone(), auth.clone());
    caps.get_capabilities(GetCapabilitiesRequest {
        instance_name: TENANT.to_string(),
    })
    .await
    .expect("GetCapabilities with https://app.ferris.build audience");

    let mut cas = ContentAddressableStorageClient::with_interceptor(grpc_channel, auth);
    cas.find_missing_blobs(FindMissingBlobsRequest {
        instance_name: TENANT.to_string(),
        blob_digests: vec![],
        digest_function: 0,
    })
    .await
    .expect("FindMissingBlobs with https://app.ferris.build audience");

    let public_html = http
        .get(format!("{http_base}/builds?tenant={TENANT}"))
        .header(header::HOST, "app.ferris.build")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        public_html.contains(r#""PUBLIC_BES":true"#),
        "public host must enable PUBLIC_BES: {public_html}"
    );
    assert!(
        !public_html.contains("OIDC_ISSUER") && !public_html.contains("keycloak.internal.example"),
        "public host must not expose internal OIDC issuer: {public_html}"
    );

    let internal_html = http
        .get(format!("{http_base}/"))
        .header(header::HOST, "internal.example")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        internal_html.contains("keycloak.internal.example"),
        "internal host must keep OIDC_ISSUER: {internal_html}"
    );

    let _ = child.start_kill();
}

#[tokio::test]
async fn server_degrades_gracefully_when_public_s3_bucket_and_public_worker_secret_are_missing() {
    let issuer = start_mock_github_oidc().await;
    let bin = PathBuf::from(std::env::var("RBE_SERVER_BIN").expect("RBE_SERVER_BIN is not set"));
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("github-oidc.json");
    std::fs::write(&config_path, github_oidc_config_json(&issuer, false, true)).unwrap();

    let grpc_port = free_port();
    let http_port = free_port();
    let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
    let err_log = log.try_clone().unwrap();
    let mut child = TokioCommand::new(&bin)
        .env("FERRIS_PORT", grpc_port.to_string())
        .env("FERRIS_HTTP_PORT", http_port.to_string())
        .env("FERRIS_BIND_ADDRESS", "127.0.0.1")
        .env("FERRIS_CACHE_DIR", dir.path().join("cache"))
        .env("FERRIS_BES_DATA_DIR", dir.path().join("bes"))
        .env("FERRIS_AUTH_ENABLED", "true")
        .env("FERRIS_GRPC_AUTH_ENABLED", "true")
        .env("FERRIS_AUTH_STATIC_TOKENS", "ci-machine-token")
        .env("FERRIS_AUTH_WORKER_TOKENS", "worker-machine-token")
        .env_remove("FERRIS_AUTH_PUBLIC_WORKER_TOKEN")
        .env("FERRIS_GITHUB_OIDC_CONFIG", &config_path)
        .env("FERRIS_PUBLIC_CAS_S3_BUCKET", "missing-public-cas-bucket")
        .env("FERRIS_PUBLIC_CAS_MAX_SIZE_GB", "0")
        .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
        .env("AWS_ACCESS_KEY_ID", "test")
        .env("AWS_SECRET_ACCESS_KEY", "test")
        .env("AWS_REGION", "us-east-1")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err_log))
        .kill_on_drop(true)
        .spawn()
        .expect("spawn ferris-server");

    let http_base = format!("http://127.0.0.1:{http_port}");
    let http = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let logs = std::fs::read_to_string(dir.path().join("server.log")).unwrap_or_default();
            panic!("ferris-server must degrade instead of crashing ({status}):\n{logs}");
        }
        if let Ok(resp) = http.get(format!("{http_base}/readyz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "degraded server did not become ready"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let grpc_channel = Channel::from_shared(format!("http://127.0.0.1:{grpc_port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    let shared_auth = BearerAuth::new(Some("ci-machine-token")).unwrap();
    let mut shared_cas =
        ContentAddressableStorageClient::with_interceptor(grpc_channel.clone(), shared_auth);
    let payload = b"shared-cas-still-works".to_vec();
    let digest = DigestInfo::from_bytes(&payload);
    let proto_digest = Digest {
        hash: digest.hash_to_string(),
        size_bytes: digest.size,
    };
    let shared_resp = shared_cas
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(proto_digest.clone()),
                data: payload,
                compressor: 0,
            }],
            digest_function: 0,
        })
        .await
        .expect("shared CAS must stay operational")
        .into_inner();
    assert_eq!(
        shared_resp.responses[0].status.as_ref().map(|s| s.code),
        Some(0)
    );

    let gh_jwt = sign_github_jwt(&issuer, AUDIENCE, "push", "refs/heads/main");
    let gh_auth = BearerAuth::new(Some(&gh_jwt)).unwrap();
    let mut pub_cas = ContentAddressableStorageClient::with_interceptor(grpc_channel, gh_auth);
    let pub_payload = b"public-cas-must-fail-closed".to_vec();
    let pub_digest = DigestInfo::from_bytes(&pub_payload);
    let pub_err = pub_cas
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: TENANT.to_string(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(Digest {
                    hash: pub_digest.hash_to_string(),
                    size_bytes: pub_digest.size,
                }),
                data: pub_payload,
                compressor: 0,
            }],
            digest_function: 0,
        })
        .await
        .expect_err("public tenant CAS must fail closed when S3 bucket is unavailable");
    assert_ne!(pub_err.code(), Code::Ok);

    let _ = child.start_kill();
}

#[tokio::test]
async fn real_server_allow_execute_false_blocks_execution_while_allowing_cache_and_bes() {
    let github_issuer = start_mock_github_oidc().await;
    let server = start_server_with_public_bes(&github_issuer, true).await;

    let cache_only_config = serde_json::json!({
        "issuer": github_issuer,
        "audience": AUDIENCE,
        "repos": [{
            "tenant": TENANT,
            "repository_id": "1398659858",
            "repository_owner_id": "13787208",
            "default_branch": "main",
            "pr_role": "developer",
            "allowed_workflow_ref_prefixes": [
                "xangcastle/rules_vite/.github/workflows/ferris-ci.yml@"
            ],
            "disabled": false,
            "public_bes": true,
            "allow_execute": false
        }]
    });
    std::fs::write(
        &server.config_path,
        serde_json::to_vec(&cache_only_config).unwrap(),
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;

    let push_jwt = sign_github_jwt(&github_issuer, AUDIENCE, "push", "refs/heads/main");
    let push_auth = BearerAuth::new(Some(&push_jwt)).unwrap();
    let pr_jwt = sign_github_jwt(
        &github_issuer,
        AUDIENCE,
        "pull_request",
        "refs/pull/42/merge",
    );
    let pr_auth = BearerAuth::new(Some(&pr_jwt)).unwrap();

    let mut push_exec =
        ExecutionClient::with_interceptor(server.grpc_channel.clone(), push_auth.clone());
    let exec_err = push_exec
        .execute(ExecuteRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(Digest {
                hash: "0".repeat(64),
                size_bytes: 0,
            }),
            skip_cache_lookup: true,
            ..Default::default()
        })
        .await
        .expect_err("allow_execute=false must deny Execution/Execute for push JWT");
    assert_eq!(exec_err.code(), Code::PermissionDenied);

    let mut pr_exec =
        ExecutionClient::with_interceptor(server.grpc_channel.clone(), pr_auth.clone());
    let pr_exec_err = pr_exec
        .execute(ExecuteRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(Digest {
                hash: "0".repeat(64),
                size_bytes: 0,
            }),
            skip_cache_lookup: true,
            ..Default::default()
        })
        .await
        .expect_err("allow_execute=false must deny Execution/Execute for PR JWT");
    assert_eq!(pr_exec_err.code(), Code::PermissionDenied);

    let payload = b"cache-only-pilot-blob".to_vec();
    let digest = DigestInfo::from_bytes(&payload);
    let proto_digest = Digest {
        hash: digest.hash_to_string(),
        size_bytes: digest.size,
    };
    let mut push_cas = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        push_auth.clone(),
    );
    let update = push_cas
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: TENANT.to_string(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(proto_digest.clone()),
                data: payload,
                compressor: 0,
            }],
            digest_function: 0,
        })
        .await
        .expect("CAS write must remain allowed")
        .into_inner();
    assert_eq!(update.responses[0].status.as_ref().map(|s| s.code), Some(0));

    let mut push_ac =
        ActionCacheClient::with_interceptor(server.grpc_channel.clone(), push_auth.clone());
    push_ac
        .update_action_result(UpdateActionResultRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(proto_digest.clone()),
            action_result: Some(ActionResult {
                exit_code: 0,
                ..Default::default()
            }),
            results_cache_policy: None,
            digest_function: 0,
        })
        .await
        .expect("push JWT must be able to write ActionCache");

    let mut pr_ac = ActionCacheClient::with_interceptor(server.grpc_channel.clone(), pr_auth);
    let cached = pr_ac
        .get_action_result(GetActionResultRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(proto_digest.clone()),
            ..Default::default()
        })
        .await
        .expect("PR JWT must be able to read ActionCache")
        .into_inner();
    assert_eq!(cached.exit_code, 0);

    let pr_write_err = pr_ac
        .update_action_result(UpdateActionResultRequest {
            instance_name: TENANT.to_string(),
            action_digest: Some(proto_digest),
            action_result: Some(ActionResult {
                exit_code: 0,
                ..Default::default()
            }),
            results_cache_policy: None,
            digest_function: 0,
        })
        .await
        .expect_err("PR JWT must still be denied ActionCache writes");
    assert_eq!(pr_write_err.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn real_server_exports_per_tenant_cas_bytes_and_service_request_metrics() {
    let github_issuer = start_mock_github_oidc().await;
    let server = start_server_with_public_bes(&github_issuer, true).await;

    let push_jwt = sign_github_jwt(&github_issuer, AUDIENCE, "push", "refs/heads/main");
    let push_auth = BearerAuth::new(Some(&push_jwt)).unwrap();

    let batch_payload = b"tenant-metrics-batch-blob-payload".to_vec();
    let batch_digest = DigestInfo::from_bytes(&batch_payload);
    let batch_proto = Digest {
        hash: batch_digest.hash_to_string(),
        size_bytes: batch_digest.size,
    };

    let mut cas = ContentAddressableStorageClient::with_interceptor(
        server.grpc_channel.clone(),
        push_auth.clone(),
    );
    cas.batch_update_blobs(BatchUpdateBlobsRequest {
        instance_name: TENANT.to_string(),
        requests: vec![batch_update_blobs_request::Request {
            digest: Some(batch_proto.clone()),
            data: batch_payload.clone(),
            compressor: 0,
        }],
        digest_function: 0,
    })
    .await
    .expect("BatchUpdateBlobs");

    cas.batch_read_blobs(BatchReadBlobsRequest {
        instance_name: TENANT.to_string(),
        digests: vec![batch_proto.clone()],
        acceptable_compressors: vec![],
        digest_function: 0,
    })
    .await
    .expect("BatchReadBlobs");

    let stream_payload = b"tenant-metrics-bytestream-payload-1234567890".to_vec();
    let stream_digest = DigestInfo::from_bytes(&stream_payload);
    let write_resource = format!(
        "{TENANT}/uploads/metrics-test-uuid/blobs/{}/{}",
        stream_digest.hash_to_string(),
        stream_digest.size
    );
    let read_resource = format!(
        "{TENANT}/blobs/{}/{}",
        stream_digest.hash_to_string(),
        stream_digest.size
    );

    let mut bs = ByteStreamClient::with_interceptor(server.grpc_channel.clone(), push_auth.clone());
    bs.write(tokio_stream::iter(vec![WriteRequest {
        resource_name: write_resource,
        write_offset: 0,
        finish_write: true,
        data: stream_payload.clone(),
    }]))
    .await
    .expect("ByteStream::Write");

    let mut read_stream = bs
        .read(ReadRequest {
            resource_name: read_resource,
            read_offset: 0,
            read_limit: 0,
        })
        .await
        .expect("ByteStream::Read")
        .into_inner();
    let mut streamed_bytes = Vec::new();
    while let Some(chunk) = read_stream.message().await.expect("read chunk") {
        streamed_bytes.extend_from_slice(&chunk.data);
    }
    assert_eq!(streamed_bytes, stream_payload);

    let mut ac =
        ActionCacheClient::with_interceptor(server.grpc_channel.clone(), push_auth.clone());
    ac.update_action_result(UpdateActionResultRequest {
        instance_name: TENANT.to_string(),
        action_digest: Some(batch_proto.clone()),
        action_result: Some(ActionResult {
            exit_code: 0,
            ..Default::default()
        }),
        results_cache_policy: None,
        digest_function: 0,
    })
    .await
    .expect("UpdateActionResult");

    ac.get_action_result(GetActionResultRequest {
        instance_name: TENANT.to_string(),
        action_digest: Some(batch_proto),
        ..Default::default()
    })
    .await
    .expect("GetActionResult");

    let mut bes = PublishBuildEventClient::with_interceptor(server.grpc_channel.clone(), push_auth);
    let inv = "e2e-metrics-inv-1";
    let events = vec![
        bes_event_request(
            inv,
            1,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Started(BuildStarted {
                    uuid: inv.to_string(),
                    command: "test".to_string(),
                    ..Default::default()
                })),
                ..Default::default()
            }),
        ),
        bes_event_request(
            inv,
            2,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Finished(BuildFinished::default())),
                last_message: true,
                ..Default::default()
            }),
        ),
    ];
    let mut acks = bes
        .publish_build_tool_event_stream(tokio_stream::iter(events))
        .await
        .expect("PublishBuildToolEventStream")
        .into_inner();
    while acks.message().await.expect("BES ack").is_some() {}

    let expected_bytes = (batch_payload.len() + stream_payload.len()) as u64;
    let body = reqwest::Client::new()
        .get(format!("{}/metrics", server.http_base))
        .send()
        .await
        .expect("GET /metrics")
        .text()
        .await
        .expect("metrics body");

    for expected in [
        format!(
            r#"rbe_tenant_cas_bytes_total{{direction="read",tenant="{TENANT}"}} {expected_bytes}"#
        ),
        format!(
            r#"rbe_tenant_cas_bytes_total{{direction="write",tenant="{TENANT}"}} {expected_bytes}"#
        ),
        format!(r#"rbe_tenant_requests_total{{service="cas",tenant="{TENANT}"}} 4"#),
        format!(r#"rbe_tenant_requests_total{{service="ac",tenant="{TENANT}"}} 2"#),
        format!(r#"rbe_tenant_requests_total{{service="bes",tenant="{TENANT}"}} 1"#),
    ] {
        assert!(
            body.lines().any(|line| line == expected),
            "expected `{expected}` in /metrics:\n{body}"
        );
    }
}

struct MockGithub {
    base_url: String,
    head_sha: String,
    merge_sha: String,
    job: Mutex<(String, Option<String>)>,
    posts: Mutex<Vec<(String, serde_json::Value)>>,
    app_tokens: Mutex<Vec<String>>,
}

impl MockGithub {
    fn posted(&self) -> Vec<serde_json::Value> {
        self.posts
            .lock()
            .unwrap()
            .iter()
            .map(|(_, body)| body.clone())
            .collect()
    }
}

async fn start_mock_github_status() -> Arc<MockGithub> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let api = Arc::new(MockGithub {
        base_url,
        head_sha: "b".repeat(40),
        merge_sha: "c".repeat(40),
        job: Mutex::new(("in_progress".to_string(), None)),
        posts: Mutex::new(Vec::new()),
        app_tokens: Mutex::new(Vec::new()),
    });
    let app = Router::new()
        .fallback(axum::routing::any(github_api))
        .with_state(api.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    api
}

async fn github_api(
    AxumState(api): AxumState<Arc<MockGithub>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    let path = uri.path();
    if method == Method::GET && path == "/repos/xangcastle/rules_vite/installation" {
        return axum::Json(serde_json::json!({"id": 42})).into_response();
    }
    if method == Method::POST && path == "/app/installations/42/access_tokens" {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .expect("App JWT");
        let key = DecodingKey::from_rsa_components(GITHUB_TEST_KEY_MODULUS, "AQAB").unwrap();
        let claims = jsonwebtoken::decode::<serde_json::Value>(
            token,
            &key,
            &Validation::new(Algorithm::RS256),
        )
        .unwrap()
        .claims;
        assert_eq!(claims["iss"], "12345");
        assert!(claims["exp"].as_i64().unwrap() - claims["iat"].as_i64().unwrap() <= 600);
        api.app_tokens.lock().unwrap().push(token.to_string());
        return (
            StatusCode::CREATED,
            axum::Json(serde_json::json!({
                "token": "mock-installation-token",
                "expires_at": (Utc::now() + ChronoDuration::hours(1)).to_rfc3339(),
            })),
        )
            .into_response();
    }
    if method == Method::GET && path == "/repos/xangcastle/rules_vite/actions/runs/9001" {
        return axum::Json(serde_json::json!({
            "head_sha": api.merge_sha,
            "event": "pull_request",
            "pull_requests": [{"number": 77, "head": {"sha": api.head_sha}}],
        }))
        .into_response();
    }
    if method == Method::GET
        && path == "/repos/xangcastle/rules_vite/actions/runs/9001/attempts/2/jobs"
    {
        let (status, conclusion) = api.job.lock().unwrap().clone();
        return axum::Json(serde_json::json!({"jobs": [{
            "id": 55,
            "run_id": 9001,
            "run_attempt": 2,
            "name": "test",
            "head_sha": api.merge_sha,
            "status": status,
            "conclusion": conclusion,
        }]}))
        .into_response();
    }
    if method == Method::GET && path == "/repos/xangcastle/rules_vite/pulls/77" {
        return axum::Json(serde_json::json!({
            "head": {"sha": api.head_sha},
            "merge_commit_sha": api.merge_sha,
        }))
        .into_response();
    }
    if method == Method::GET
        && path.starts_with("/repos/xangcastle/rules_vite/commits/")
        && path.ends_with("/status")
    {
        let sha = path.trim_end_matches("/status").rsplit('/').next().unwrap();
        let statuses: Vec<serde_json::Value> = api
            .posts
            .lock()
            .unwrap()
            .iter()
            .filter(|(candidate, _)| candidate == sha)
            .map(|(_, body)| body.clone())
            .collect();
        return axum::Json(serde_json::json!({"statuses": statuses})).into_response();
    }
    if method == Method::POST && path.starts_with("/repos/xangcastle/rules_vite/statuses/") {
        let sha = path.rsplit('/').next().unwrap().to_string();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        api.posts.lock().unwrap().push((sha, payload));
        return (StatusCode::CREATED, axum::Json(serde_json::json!({}))).into_response();
    }
    (
        StatusCode::NOT_FOUND,
        axum::Json(serde_json::json!({"message": "not found"})),
    )
        .into_response()
}

async fn start_server_with_status(github_issuer: &str, api_url: &str) -> RunningServer {
    let files = TempDir::new().unwrap();
    let app_id = files.path().join("app-id");
    let private_key = files.path().join("private-key.pem");
    let webhook_secret = files.path().join("webhook-secret");
    std::fs::write(&app_id, "12345\n").unwrap();
    std::fs::write(&private_key, GITHUB_TEST_KEY).unwrap();
    std::fs::write(&webhook_secret, "e2e-webhook-secret\n").unwrap();
    start_server_configured(
        github_issuer,
        true,
        &[
            ("FERRIS_GITHUB_STATUS_ENABLED", "true"),
            ("FERRIS_GITHUB_API_URL", api_url),
            ("FERRIS_GITHUB_APP_ID_FILE", app_id.to_str().unwrap()),
            (
                "FERRIS_GITHUB_APP_PRIVATE_KEY_FILE",
                private_key.to_str().unwrap(),
            ),
            (
                "FERRIS_GITHUB_WEBHOOK_SECRET_FILE",
                webhook_secret.to_str().unwrap(),
            ),
            ("FERRIS_GITHUB_WEBHOOK_HOSTS", ""),
            ("FERRIS_PUBLIC_BES_URL", "https://app.ferris.build/builds"),
        ],
    )
    .await
}

fn hmac_for_webhook(body: &[u8]) -> String {
    let secret = b"e2e-webhook-secret";
    let mut padded = [0u8; 64];
    padded[..secret.len()].copy_from_slice(secret);
    let mut inner_pad = [0x36u8; 64];
    let mut outer_pad = [0x5cu8; 64];
    for index in 0..64 {
        inner_pad[index] ^= padded[index];
        outer_pad[index] ^= padded[index];
    }
    let inner = Sha256::digest([inner_pad.as_slice(), body].concat());
    hex::encode(Sha256::digest(
        [outer_pad.as_slice(), inner.as_slice()].concat(),
    ))
}

async fn send_status_invocation(
    server: &RunningServer,
    github_issuer: &str,
    invocation: &str,
    metadata: HashMap<String, String>,
) {
    let jwt = sign_github_jwt(github_issuer, AUDIENCE, "push", "refs/heads/main");
    let auth = BearerAuth::new(Some(&jwt)).unwrap();
    let mut bes = PublishBuildEventClient::with_interceptor(server.grpc_channel.clone(), auth);
    let events = vec![
        bes_event_request(
            invocation,
            1,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Started(BuildStarted {
                    uuid: invocation.to_string(),
                    command: "test".to_string(),
                    ..Default::default()
                })),
                ..Default::default()
            }),
        ),
        bes_event_request(
            invocation,
            2,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::BuildMetadata(BuildMetadata { metadata })),
                ..Default::default()
            }),
        ),
        bes_event_request(
            invocation,
            3,
            bazel_any_event(BazelBuildEvent {
                payload: Some(BesPayload::Finished(BuildFinished {
                    exit_code: Some(ExitCode {
                        name: "SUCCESS".to_string(),
                        code: 0,
                    }),
                    ..Default::default()
                })),
                last_message: true,
                ..Default::default()
            }),
        ),
        bes_event_request(
            invocation,
            4,
            GoogleBuildEventKind::ComponentStreamFinished(BuildComponentStreamFinished {
                r#type: 1,
            }),
        ),
    ];
    let mut acks = bes
        .publish_build_tool_event_stream(tokio_stream::iter(events))
        .await
        .unwrap()
        .into_inner();
    let mut count = 0;
    while let Some(ack) = acks.message().await.unwrap() {
        assert_eq!(ack.stream_id.unwrap().invocation_id, invocation);
        count += 1;
    }
    assert_eq!(count, 4);
}

async fn wait_for_status(
    api: &MockGithub,
    state: &str,
    server: &RunningServer,
) -> Vec<serde_json::Value> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let posts = api.posted();
        if posts.last().and_then(|post| post["state"].as_str()) == Some(state) {
            return posts;
        }
        if Instant::now() >= deadline {
            let logs =
                std::fs::read_to_string(server._dir.path().join("server.log")).unwrap_or_default();
            panic!("no {state} Commit Status: {posts:?}\nserver log:\n{logs}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn github_commit_status_e2e_waits_for_the_real_job_and_uses_pr_head() {
    let github_issuer = start_mock_github_oidc().await;
    let api = start_mock_github_status().await;
    let server = start_server_with_status(&github_issuer, &api.base_url).await;
    let metadata = HashMap::from([
        (
            "REPO_URL".to_string(),
            "https://github.com/xangcastle/rules_vite".to_string(),
        ),
        ("COMMIT_SHA".to_string(), "b".repeat(40)),
        ("PR_NUMBER".to_string(), "77".to_string()),
        ("JOB_NAME".to_string(), "test".to_string()),
        ("JOB_NAME_EXPLICIT".to_string(), "true".to_string()),
        ("GITHUB_RUN_ID".to_string(), "9001".to_string()),
        ("GITHUB_RUN_ATTEMPT".to_string(), "2".to_string()),
    ]);
    send_status_invocation(
        &server,
        &github_issuer,
        "e2e-status-build",
        metadata.clone(),
    )
    .await;
    send_status_invocation(&server, &github_issuer, "e2e-status-test", metadata).await;
    let pending = wait_for_status(&api, "pending", &server).await;
    assert!(pending.iter().all(|post| post["state"] == "pending"));
    assert!(pending.last().unwrap()["target_url"]
        .as_str()
        .unwrap()
        .contains(&format!("commit={}", "b".repeat(40))));
    assert_eq!(api.app_tokens.lock().unwrap().len(), 1);

    let client = reqwest::Client::new();
    let bad = client
        .post(format!("{}/api/webhooks/github", server.http_base))
        .header("X-GitHub-Event", "workflow_job")
        .header("X-GitHub-Delivery", "invalid-signature")
        .header("X-Hub-Signature-256", format!("sha256={}", "0".repeat(64)))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);
    let oversized = client
        .post(format!("{}/api/webhooks/github", server.http_base))
        .body(vec![b'x'; 1024 * 1024 + 1])
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);

    *api.job.lock().unwrap() = ("completed".to_string(), Some("success".to_string()));
    let payload = serde_json::to_vec(&serde_json::json!({
        "workflow_job": {
            "id": 55,
            "run_id": 9001,
            "run_attempt": 2,
            "name": "test",
            "head_sha": "c".repeat(40),
            "status": "completed",
            "conclusion": "success",
        },
        "repository": {"full_name": "xangcastle/rules_vite", "id": 1398659858},
    }))
    .unwrap();
    let signature = format!("sha256={}", hmac_for_webhook(&payload));
    let send = |delivery: &str| {
        let payload = payload.clone();
        let signature = signature.clone();
        let client = client.clone();
        let url = format!("{}/api/webhooks/github", server.http_base);
        let delivery = delivery.to_string();
        async move {
            client
                .post(url)
                .header("X-GitHub-Event", "workflow_job")
                .header("X-GitHub-Delivery", delivery)
                .header("X-Hub-Signature-256", signature)
                .header(header::CONTENT_TYPE, "application/json")
                .body(payload)
                .send()
                .await
                .unwrap()
        }
    };
    assert_eq!(send("job-completed").await.status(), StatusCode::ACCEPTED);
    assert_eq!(send("job-completed").await.status(), StatusCode::OK);
    let posts = wait_for_status(&api, "success", &server).await;
    assert_eq!(posts.last().unwrap()["context"], "FerrisBuild test");
    assert!(!posts.last().unwrap()["target_url"]
        .as_str()
        .unwrap()
        .contains(&"c".repeat(40)));

    let metrics = client
        .get(format!("{}/metrics", server.http_base))
        .bearer_auth("ci-machine-token")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("rbe_github_webhook_total{outcome=\"accepted\"} 1"));
    assert!(metrics.contains("rbe_github_webhook_total{outcome=\"duplicate\"} 1"));
    assert!(metrics.contains("rbe_github_webhook_total{outcome=\"too_large\"} 1"));
    assert!(metrics.contains("rbe_github_status_pending_age_seconds 0"));
    assert!(server
        ._dir
        .path()
        .join("cache/github-status/status-queue")
        .exists());
    let logs = std::fs::read_to_string(server._dir.path().join("server.log")).unwrap();
    assert!(!logs.contains("mock-installation-token"));
    assert!(!logs.contains("e2e-webhook-secret"));
}
