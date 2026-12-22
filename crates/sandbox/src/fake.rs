//! A Kubernetes API that keeps sandbox pods and ephemeral secrets in memory,
//! for tests that go through [`Sandboxes`]: a pod creation takes a while, as a
//! real one does.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path as UrlPath, State};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use reqwest::StatusCode;
use serde_json::{json, Value};

use rbe_kube::Kube;
use rbe_sandbox::sandbox::{SandboxConfig, SandboxPool, SandboxQuotas, SandboxRequest, Sandboxes};

/// The pods, the names of those patched as cancelled, the ephemeral secrets,
/// and fault-injection flags for testing secret/pod rollback paths.
#[derive(Default)]
pub struct Pods(
    pub Mutex<Vec<Value>>,
    pub Mutex<Vec<String>>,
    pub Mutex<Vec<Value>>,
    pub Mutex<Vec<String>>,
    pub AtomicBool,
    pub AtomicBool,
);

impl Pods {
    /// Injects a `500` on `POST /pods` to verify secret rollback.
    pub fn set_fail_post_pod(&self, fail: bool) {
        self.4.store(fail, Ordering::SeqCst);
    }

    /// Injects a `500` on `PATCH /secrets/{name}` to verify pod+secret rollback.
    pub fn set_fail_patch_secret(&self, fail: bool) {
        self.5.store(fail, Ordering::SeqCst);
    }
}

/// [`Sandboxes`] allowing `max` at once over a fake API, and its pods;
/// `dir` holds the pod template and the token.
pub async fn sandboxes(dir: &std::path::Path, max: usize, open: bool) -> (Sandboxes, Arc<Pods>) {
    sandboxes_with_pools(dir, max, open, BTreeMap::new()).await
}

/// Like [`sandboxes`], with configured named run pools.
pub async fn sandboxes_with_pools(
    dir: &std::path::Path,
    max: usize,
    open: bool,
    pools: BTreeMap<String, SandboxPool>,
) -> (Sandboxes, Arc<Pods>) {
    sandboxes_with_pools_and_quotas(dir, max, open, pools, SandboxQuotas::default()).await
}

/// Like [`sandboxes_with_pools`], with configured per-owner/mode/pool quotas.
pub async fn sandboxes_with_pools_and_quotas(
    dir: &std::path::Path,
    max: usize,
    open: bool,
    pools: BTreeMap<String, SandboxPool>,
    quotas: SandboxQuotas,
) -> (Sandboxes, Arc<Pods>) {
    async fn list(State(pods): State<Arc<Pods>>, UrlPath(ns): UrlPath<String>) -> Json<Value> {
        let items: Vec<Value> = pods
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p["metadata"]["namespace"].as_str().unwrap_or("gitlab") == ns)
            .cloned()
            .collect();
        Json(json!({"items": items}))
    }
    async fn create(
        State(pods): State<Arc<Pods>>,
        UrlPath(ns): UrlPath<String>,
        Json(mut pod): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if pods.4.load(Ordering::SeqCst) {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"message": "injected POST pod failure"})),
            );
        }
        let mut all = pods.0.lock().unwrap();
        let next_idx = all.len();
        if pod["metadata"]["name"]
            .as_str()
            .is_none_or(|name| name.is_empty())
        {
            pod["metadata"]["name"] = json!(format!("ferris-sandbox-{next_idx}"));
        }
        pod["metadata"]["namespace"] = json!(ns);
        if pod["metadata"]["uid"]
            .as_str()
            .is_none_or(|uid| uid.is_empty())
        {
            pod["metadata"]["uid"] = json!(format!("uid-{next_idx}"));
        }
        all.push(pod.clone());
        (StatusCode::CREATED, Json(pod))
    }
    async fn one(
        State(pods): State<Arc<Pods>>,
        UrlPath((ns, name)): UrlPath<(String, String)>,
    ) -> (StatusCode, Json<Value>) {
        match pods.0.lock().unwrap().iter().find(|p| {
            p["metadata"]["name"] == name.as_str()
                && p["metadata"]["namespace"].as_str().unwrap_or("gitlab") == ns
        }) {
            Some(pod) => (StatusCode::OK, Json(pod.clone())),
            None => (StatusCode::NOT_FOUND, Json(Value::Null)),
        }
    }
    async fn remove(
        State(pods): State<Arc<Pods>>,
        UrlPath((ns, name)): UrlPath<(String, String)>,
    ) -> StatusCode {
        pods.0.lock().unwrap().retain(|p| {
            !(p["metadata"]["name"] == name.as_str()
                && p["metadata"]["namespace"].as_str().unwrap_or("gitlab") == ns)
        });
        StatusCode::OK
    }
    async fn patch_pod(
        State(pods): State<Arc<Pods>>,
        UrlPath((_ns, name)): UrlPath<(String, String)>,
        body: String,
    ) -> Json<Value> {
        assert!(body.contains("ferrisrbe.dev/cancelled"), "{body}");
        pods.1.lock().unwrap().push(name);
        Json(Value::Null)
    }
    async fn log(
        State(pods): State<Arc<Pods>>,
        UrlPath((ns, name)): UrlPath<(String, String)>,
    ) -> String {
        pods.0
            .lock()
            .unwrap()
            .iter()
            .find(|p| {
                p["metadata"]["name"] == name.as_str()
                    && p["metadata"]["namespace"].as_str().unwrap_or("gitlab") == ns
            })
            .and_then(|p| p["metadata"]["annotations"]["test.ferris/log"].as_str())
            .map(str::to_string)
            .unwrap_or_else(|| format!("log of {name}"))
    }
    async fn create_secret(
        State(pods): State<Arc<Pods>>,
        UrlPath(ns): UrlPath<String>,
        Json(mut secret): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        secret["metadata"]["namespace"] = json!(ns);
        pods.2.lock().unwrap().push(secret.clone());
        (StatusCode::CREATED, Json(secret))
    }
    async fn patch_secret(
        State(pods): State<Arc<Pods>>,
        UrlPath((ns, name)): UrlPath<(String, String)>,
        Json(patch_body): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        if pods.5.load(Ordering::SeqCst) {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"message": "injected PATCH secret failure"})),
            );
        }
        let mut secrets = pods.2.lock().unwrap();
        let Some(secret) = secrets.iter_mut().find(|s| {
            s["metadata"]["name"] == name.as_str()
                && s["metadata"]["namespace"].as_str().unwrap_or("gitlab") == ns
        }) else {
            return (StatusCode::NOT_FOUND, Json(Value::Null));
        };
        if let Some(owners) = patch_body["metadata"].get("ownerReferences") {
            secret["metadata"]["ownerReferences"] = owners.clone();
        }
        (StatusCode::OK, Json(secret.clone()))
    }
    async fn delete_secret(
        State(pods): State<Arc<Pods>>,
        UrlPath((ns, name)): UrlPath<(String, String)>,
    ) -> StatusCode {
        pods.3.lock().unwrap().push(name.clone());
        let mut secrets = pods.2.lock().unwrap();
        let before = secrets.len();
        secrets.retain(|s| {
            !(s["metadata"]["name"] == name.as_str()
                && s["metadata"]["namespace"].as_str().unwrap_or("gitlab") == ns)
        });
        if secrets.len() < before {
            StatusCode::OK
        } else {
            StatusCode::NOT_FOUND
        }
    }

    let pods = Arc::new(Pods::default());
    let app = Router::new()
        .route("/api/v1/namespaces/{ns}/pods", get(list).post(create))
        .route(
            "/api/v1/namespaces/{ns}/pods/{name}",
            get(one).patch(patch_pod).delete(remove),
        )
        .route("/api/v1/namespaces/{ns}/pods/{name}/log", get(log))
        .route("/api/v1/namespaces/{ns}/secrets", post(create_secret))
        .route(
            "/api/v1/namespaces/{ns}/secrets/{name}",
            patch(patch_secret).delete(delete_secret),
        )
        .with_state(pods.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let template = dir.join("pod.json");
    std::fs::write(&template, serde_json::to_vec(&pod_template()).unwrap()).unwrap();
    let token = dir.join("token");
    std::fs::write(&token, "token").unwrap();
    let config = SandboxConfig {
        namespace: "gitlab".into(),
        template,
        max,
        default_ttl: Duration::from_secs(3600),
        max_ttl: Duration::from_secs(4 * 3600),
        port: 4096,
        run_retention: Duration::from_secs(600),
        open,
        pools,
        quotas,
    };
    (Sandboxes::new(config, Kube::at(base, token)), pods)
}

pub fn pod_template() -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"labels": {"app": "ferris-sandbox"}},
        "spec": {"containers": [{"name": "sandbox", "args": ["/bin/bash"]}]}
    })
}

pub fn request(run: &str) -> SandboxRequest {
    SandboxRequest {
        job: "quality:build".into(),
        repo: "https://git.example.com/acme/monorepo".into(),
        git_ref: "main".into(),
        run_id: run.into(),
        ttl_secs: None,
        command: None,
        git_url: None,
        pool: None,
        resources: None,
        env: BTreeMap::new(),
        secrets: BTreeMap::new(),
    }
}
