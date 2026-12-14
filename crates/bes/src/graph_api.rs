//! HTTP REST handlers for `/api/graphs/*`: workspace listing, streaming `zstd`
//! snapshot publish (`<= 16 MiB`), deletion, status, and paginated target/module
//! graph and hotspot queries.
//!
//! Tenancy and authorization rules:
//! - `GET` endpoints enforce `caller.sees(&tenant)` and return `404 Not Found`
//!   for cross-tenant workspaces or unknown labels.
//! - `PUT` / `DELETE` endpoints use [`GraphWriter`], which reads [`Principal`]
//!   optionally (allowing `FERRIS_AUTH_ENABLED=false` as [`Tenant::shared`]),
//!   rejects `principal.readonly` (`FERRIS_AUTH_READONLY_TOKENS`) with `403
//!   Forbidden`, rejects [`Role::Worker`] with `401 Unauthorized` (defense in
//!   depth behind `auth_middleware`), and resolves the target tenant through
//!   [`Membership::resolve`].

use std::sync::Arc;

use axum::{
    body::Body,
    extract::{FromRequestParts, Path, Query, State},
    http::{header, request::Parts, HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response},
    routing::{get, put},
    Router,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tonic::Code;
use tracing::error;

use crate::api::{BesApiState, Caller};
use crate::graph_store::{
    GraphLookup, GraphMeta, GraphStore, GraphStoreError, WorkspaceState, WorkspaceStatus,
};
use rbe_core::principal::{Principal, Role};
use rbe_core::tenant::{Membership, Tenant};
use rbe_graph::{
    validate_workspace_name, GraphError, GraphKind, HotspotSort, HotspotTarget, HotspotsQuery,
    NeighborsQuery, RootsQuery, DEFAULT_PAGE_LIMIT, MAX_COMPRESSED_BYTES,
};

/// Optional SHA-256 checksum header verified against the compressed `zstd` body on `PUT`.
pub const GRAPH_SHA256_HEADER: &str = "x-graph-sha256";

/// Extractor authorizing mutating graph endpoints (`PUT` / `DELETE`).
///
/// Works with `FERRIS_AUTH_ENABLED=false` (absent [`Principal`] maps to
/// [`Membership::Unscoped`]), rejects [`Role::Worker`] with `401 Unauthorized`,
/// and rejects `FERRIS_AUTH_READONLY_TOKENS` (`principal.readonly == true`)
/// with `403 Forbidden`.
pub(crate) struct GraphWriter(pub(crate) Membership);

impl<S: Send + Sync> FromRequestParts<S> for GraphWriter {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let Some(principal) = parts.extensions.get::<Principal>() else {
            return Ok(Self(Membership::Unscoped));
        };
        if principal.role == Role::Worker {
            return Err((
                StatusCode::UNAUTHORIZED,
                "worker credentials may not mutate dependency graphs",
            )
                .into_response());
        }
        if principal.readonly {
            return Err((
                StatusCode::FORBIDDEN,
                "read-only credentials may not mutate dependency graphs",
            )
                .into_response());
        }
        Ok(Self(principal.membership.clone()))
    }
}

/// Registers all `/api/graphs/*` routes onto a router backed by [`BesApiState`].
pub(crate) fn router(state: Arc<BesApiState>) -> Router {
    Router::new()
        .route("/api/graphs", get(list_graphs_handler))
        .route(
            "/api/graphs/{workspace}",
            put(put_graph_handler).delete(delete_graph_handler),
        )
        .route("/api/graphs/{workspace}/status", get(graph_status_handler))
        .route("/api/graphs/{workspace}/roots", get(graph_roots_handler))
        .route(
            "/api/graphs/{workspace}/children",
            get(graph_children_handler),
        )
        .route(
            "/api/graphs/{workspace}/parents",
            get(graph_parents_handler),
        )
        .route(
            "/api/graphs/{workspace}/hotspots",
            get(graph_hotspots_handler),
        )
        .with_state(state)
}

#[derive(Debug, Deserialize, Default)]
struct TenantQuery {
    tenant: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct RootsParams {
    tenant: Option<String>,
    graph: Option<String>,
    deliverables: Option<bool>,
    tests: Option<bool>,
    q: Option<String>,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize, Default)]
struct NeighborsParams {
    tenant: Option<String>,
    label: Option<String>,
    graph: Option<String>,
    external: Option<bool>,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize, Default)]
struct HotspotsParams {
    tenant: Option<String>,
    of: Option<String>,
    sort: Option<String>,
    external: Option<bool>,
    q: Option<String>,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
struct GraphListResponse {
    workspaces: Vec<WorkspaceStatus>,
}

#[derive(Debug, Serialize, Deserialize)]
struct GraphPublishResponse {
    state: WorkspaceState,
    tenant: String,
    workspace: String,
    meta: GraphMeta,
}

#[derive(Debug, Serialize, Deserialize)]
struct GraphUnavailableResponse {
    state: WorkspaceState,
    tenant: String,
    workspace: String,
    meta: GraphMeta,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn require_store(state: &BesApiState) -> Result<&Arc<GraphStore>, Response> {
    state
        .graph_store
        .as_ref()
        .ok_or_else(|| StatusCode::NOT_IMPLEMENTED.into_response())
}

fn sync_metrics(state: &BesApiState, store: &GraphStore) {
    if let Some(metrics) = &state.metrics {
        let stats = store.stats();
        metrics.record_graph_stats(stats.workspace_count, stats.memory_bytes);
    }
}

fn resolve_write_tenant(
    membership: &Membership,
    requested: Option<&str>,
) -> Result<Tenant, Response> {
    let raw = requested.map(str::trim).unwrap_or("");
    membership.resolve(raw).map_err(|status| {
        let code = match status.code() {
            Code::PermissionDenied => StatusCode::FORBIDDEN,
            Code::InvalidArgument => StatusCode::BAD_REQUEST,
            _ => StatusCode::FORBIDDEN,
        };
        (code, status.message().to_string()).into_response()
    })
}

fn parse_requested_tenant(raw: &str) -> Option<Tenant> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "_shared" {
        Some(Tenant::shared())
    } else {
        Tenant::parse(trimmed)
    }
}

fn resolve_read_tenant(
    caller: &Membership,
    store: &GraphStore,
    workspace: &str,
    requested: Option<&str>,
) -> Result<Tenant, Response> {
    if let Some(raw) = requested.map(str::trim).filter(|s| !s.is_empty()) {
        let Some(tenant) = parse_requested_tenant(raw) else {
            return Err(StatusCode::NOT_FOUND.into_response());
        };
        if !caller.sees(tenant.as_str()) {
            return Err(StatusCode::NOT_FOUND.into_response());
        }
        return Ok(tenant);
    }
    match caller {
        Membership::Unscoped => Ok(Tenant::shared()),
        Membership::Of(tenants) if tenants.len() == 1 => Ok(tenants[0].clone()),
        Membership::Operator | Membership::Of(_) => {
            let matching = store.list_matching(|t| caller.sees(t));
            if matching
                .iter()
                .any(|w| w.workspace == workspace && w.tenant.is_empty())
            {
                return Ok(Tenant::shared());
            }
            if let Some(tenant) = matching
                .iter()
                .filter(|w| w.workspace == workspace)
                .find_map(|w| Tenant::parse(&w.tenant))
            {
                return Ok(tenant);
            }
            match caller {
                Membership::Operator => Ok(Tenant::shared()),
                _ => Err(StatusCode::NOT_FOUND.into_response()),
            }
        }
    }
}

fn parse_graph_kind(raw: Option<&str>) -> Result<GraphKind, Response> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None | Some("targets") => Ok(GraphKind::Targets),
        Some("modules") => Ok(GraphKind::Modules),
        Some(other) => Err((
            StatusCode::BAD_REQUEST,
            format!("invalid graph parameter '{other}': expected 'targets' or 'modules'"),
        )
            .into_response()),
    }
}

fn parse_hotspot_target(raw: Option<&str>) -> Result<HotspotTarget, Response> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None | Some("targets") => Ok(HotspotTarget::Targets),
        Some("files") => Ok(HotspotTarget::Files),
        Some(other) => Err((
            StatusCode::BAD_REQUEST,
            format!("invalid of parameter '{other}': expected 'targets' or 'files'"),
        )
            .into_response()),
    }
}

fn parse_hotspot_sort(raw: Option<&str>) -> Result<HotspotSort, Response> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None | Some("dependents") => Ok(HotspotSort::Dependents),
        Some("changes") => Ok(HotspotSort::Changes),
        Some(other) => Err((
            StatusCode::BAD_REQUEST,
            format!("invalid sort parameter '{other}': expected 'dependents' or 'changes'"),
        )
            .into_response()),
    }
}

fn loading_response(meta: GraphMeta) -> Response {
    let body = GraphUnavailableResponse {
        state: WorkspaceState::Loading,
        tenant: meta.tenant.clone(),
        workspace: meta.workspace.clone(),
        meta,
        error: None,
    };
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
        Json(body),
    )
        .into_response()
}

fn error_state_response(meta: GraphMeta, message: String) -> Response {
    let body = GraphUnavailableResponse {
        state: WorkspaceState::Error,
        tenant: meta.tenant.clone(),
        workspace: meta.workspace.clone(),
        meta,
        error: Some(message),
    };
    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
}

fn map_query_error(err: GraphError) -> Response {
    match err {
        GraphError::NotFound(msg) => (StatusCode::NOT_FOUND, msg).into_response(),
        GraphError::InvalidQuery(msg) | GraphError::InvalidWorkspaceName(msg) => {
            (StatusCode::BAD_REQUEST, msg).into_response()
        }
        other => (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()).into_response(),
    }
}

async fn list_graphs_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Query(query): Query<TenantQuery>,
) -> Response {
    let store = match require_store(&state) {
        Ok(store) => store,
        Err(resp) => return resp,
    };
    let tenant_filter = if let Some(raw) = query
        .tenant
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let Some(tenant) = parse_requested_tenant(raw) else {
            return Json(GraphListResponse {
                workspaces: Vec::new(),
            })
            .into_response();
        };
        if !caller.sees(tenant.as_str()) {
            return Json(GraphListResponse {
                workspaces: Vec::new(),
            })
            .into_response();
        }
        Some(tenant)
    } else {
        None
    };

    let workspaces = store.list_matching(|tenant| {
        if !caller.sees(tenant) {
            return false;
        }
        match &tenant_filter {
            Some(expected) => expected.as_str() == tenant,
            None => true,
        }
    });
    Json(GraphListResponse { workspaces }).into_response()
}

async fn put_graph_handler(
    State(state): State<Arc<BesApiState>>,
    GraphWriter(membership): GraphWriter,
    Path(workspace): Path<String>,
    Query(query): Query<TenantQuery>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let store = match require_store(&state) {
        Ok(store) => store,
        Err(resp) => return resp,
    };
    if let Err(err) = validate_workspace_name(&workspace) {
        return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
    }
    let tenant = match resolve_write_tenant(&membership, query.tenant.as_deref()) {
        Ok(tenant) => tenant,
        Err(resp) => return resp,
    };
    let expected_sha = headers
        .get(GRAPH_SHA256_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut data = Vec::new();
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(bytes) => bytes,
            Err(err) => {
                if let Some(metrics) = &state.metrics {
                    metrics.record_graph_publish(false);
                }
                return (
                    StatusCode::BAD_REQUEST,
                    format!("failed reading graph upload body: {err}"),
                )
                    .into_response();
            }
        };
        if data.len().saturating_add(chunk.len()) > MAX_COMPRESSED_BYTES {
            if let Some(metrics) = &state.metrics {
                metrics.record_graph_publish(false);
            }
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("compressed snapshot exceeds limit of {MAX_COMPRESSED_BYTES} bytes"),
            )
                .into_response();
        }
        data.extend_from_slice(&chunk);
    }

    match store
        .publish(&tenant, &workspace, data, expected_sha.as_deref())
        .await
    {
        Ok(meta) => {
            if let Some(metrics) = &state.metrics {
                metrics.record_graph_publish(true);
            }
            sync_metrics(&state, store);
            Json(GraphPublishResponse {
                state: WorkspaceState::Ready,
                tenant: meta.tenant.clone(),
                workspace: meta.workspace.clone(),
                meta,
            })
            .into_response()
        }
        Err(err) => {
            if let Some(metrics) = &state.metrics {
                metrics.record_graph_publish(false);
            }
            match err {
                GraphStoreError::Graph(GraphError::CompressedTooLarge { .. }) => {
                    (StatusCode::PAYLOAD_TOO_LARGE, err.to_string()).into_response()
                }
                GraphStoreError::Graph(
                    GraphError::InvalidWorkspaceName(_)
                    | GraphError::DecompressedTooLarge { .. }
                    | GraphError::UnsupportedVersion { .. }
                    | GraphError::TooManyNodes { .. }
                    | GraphError::TooManyEdges { .. }
                    | GraphError::InvalidSnapshot(_)
                    | GraphError::Codec(_)
                    | GraphError::InvalidQuery(_),
                )
                | GraphStoreError::ChecksumMismatch { .. } => {
                    (StatusCode::BAD_REQUEST, err.to_string()).into_response()
                }
                GraphStoreError::TooManyWorkspaces { .. } => {
                    (StatusCode::TOO_MANY_REQUESTS, err.to_string()).into_response()
                }
                GraphStoreError::Remote(_)
                | GraphStoreError::Local(_)
                | GraphStoreError::Task(_)
                | GraphStoreError::Graph(_) => {
                    error!(
                        tenant = %tenant,
                        workspace = %workspace,
                        error = %err,
                        "failed to publish graph snapshot"
                    );
                    StatusCode::INTERNAL_SERVER_ERROR.into_response()
                }
            }
        }
    }
}

async fn delete_graph_handler(
    State(state): State<Arc<BesApiState>>,
    GraphWriter(membership): GraphWriter,
    Path(workspace): Path<String>,
    Query(query): Query<TenantQuery>,
) -> Response {
    let store = match require_store(&state) {
        Ok(store) => store,
        Err(resp) => return resp,
    };
    if let Err(err) = validate_workspace_name(&workspace) {
        return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
    }
    let tenant = match resolve_write_tenant(&membership, query.tenant.as_deref()) {
        Ok(tenant) => tenant,
        Err(resp) => return resp,
    };
    match store.delete(&tenant, &workspace).await {
        Ok(true) => {
            sync_metrics(&state, store);
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(GraphStoreError::Graph(GraphError::InvalidWorkspaceName(msg))) => {
            (StatusCode::BAD_REQUEST, msg).into_response()
        }
        Err(err) => {
            error!(
                tenant = %tenant,
                workspace = %workspace,
                error = %err,
                "failed to delete graph workspace"
            );
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn graph_status_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path(workspace): Path<String>,
    Query(query): Query<TenantQuery>,
) -> Response {
    let store = match require_store(&state) {
        Ok(store) => store,
        Err(resp) => return resp,
    };
    if let Err(err) = validate_workspace_name(&workspace) {
        return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
    }
    let tenant = match resolve_read_tenant(&caller, store, &workspace, query.tenant.as_deref()) {
        Ok(tenant) => tenant,
        Err(resp) => return resp,
    };
    let status = store.status_or_load(&tenant, &workspace);
    sync_metrics(&state, store);
    Json(status).into_response()
}

async fn graph_roots_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path(workspace): Path<String>,
    Query(params): Query<RootsParams>,
) -> Response {
    let store = match require_store(&state) {
        Ok(store) => store,
        Err(resp) => return resp,
    };
    if let Err(err) = validate_workspace_name(&workspace) {
        return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
    }
    let graph = match parse_graph_kind(params.graph.as_deref()) {
        Ok(kind) => kind,
        Err(resp) => return resp,
    };
    let tenant = match resolve_read_tenant(&caller, store, &workspace, params.tenant.as_deref()) {
        Ok(tenant) => tenant,
        Err(resp) => return resp,
    };
    match store.get_or_load(&tenant, &workspace) {
        GraphLookup::NotFound => StatusCode::NOT_FOUND.into_response(),
        GraphLookup::Loading { meta } => loading_response(meta),
        GraphLookup::Error { meta, message } => error_state_response(meta, message),
        GraphLookup::Ready { index, .. } => {
            let req = RootsQuery {
                graph,
                deliverables: params.deliverables.unwrap_or(false),
                tests: params.tests.unwrap_or(false),
                q: params.q,
                offset: params.offset.unwrap_or(0),
                limit: params.limit.unwrap_or(DEFAULT_PAGE_LIMIT),
            };
            match index.roots(&req) {
                Ok(resp) => Json(resp).into_response(),
                Err(err) => map_query_error(err),
            }
        }
    }
}

async fn graph_children_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path(workspace): Path<String>,
    Query(params): Query<NeighborsParams>,
) -> Response {
    graph_neighbors_handler(state, caller, workspace, params, false).await
}

async fn graph_parents_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path(workspace): Path<String>,
    Query(params): Query<NeighborsParams>,
) -> Response {
    graph_neighbors_handler(state, caller, workspace, params, true).await
}

async fn graph_neighbors_handler(
    state: Arc<BesApiState>,
    caller: Membership,
    workspace: String,
    params: NeighborsParams,
    parents: bool,
) -> Response {
    let store = match require_store(&state) {
        Ok(store) => store,
        Err(resp) => return resp,
    };
    if let Err(err) = validate_workspace_name(&workspace) {
        return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
    }
    let Some(label) = params
        .label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return (
            StatusCode::BAD_REQUEST,
            "missing required query parameter 'label'",
        )
            .into_response();
    };
    let graph = match parse_graph_kind(params.graph.as_deref()) {
        Ok(kind) => kind,
        Err(resp) => return resp,
    };
    let tenant = match resolve_read_tenant(&caller, store, &workspace, params.tenant.as_deref()) {
        Ok(tenant) => tenant,
        Err(resp) => return resp,
    };
    match store.get_or_load(&tenant, &workspace) {
        GraphLookup::NotFound => StatusCode::NOT_FOUND.into_response(),
        GraphLookup::Loading { meta } => loading_response(meta),
        GraphLookup::Error { meta, message } => error_state_response(meta, message),
        GraphLookup::Ready { index, .. } => {
            let req = NeighborsQuery {
                label: label.to_string(),
                graph,
                external: params.external.unwrap_or(false),
                offset: params.offset.unwrap_or(0),
                limit: params.limit.unwrap_or(DEFAULT_PAGE_LIMIT),
            };
            let result = if parents {
                index.parents(&req)
            } else {
                index.children(&req)
            };
            match result {
                Ok(resp) => Json(resp).into_response(),
                Err(err) => map_query_error(err),
            }
        }
    }
}

async fn graph_hotspots_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path(workspace): Path<String>,
    Query(params): Query<HotspotsParams>,
) -> Response {
    let store = match require_store(&state) {
        Ok(store) => store,
        Err(resp) => return resp,
    };
    if let Err(err) = validate_workspace_name(&workspace) {
        return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
    }
    let of = match parse_hotspot_target(params.of.as_deref()) {
        Ok(target) => target,
        Err(resp) => return resp,
    };
    let sort = match parse_hotspot_sort(params.sort.as_deref()) {
        Ok(sort) => sort,
        Err(resp) => return resp,
    };
    let tenant = match resolve_read_tenant(&caller, store, &workspace, params.tenant.as_deref()) {
        Ok(tenant) => tenant,
        Err(resp) => return resp,
    };
    match store.get_or_load(&tenant, &workspace) {
        GraphLookup::NotFound => StatusCode::NOT_FOUND.into_response(),
        GraphLookup::Loading { meta } => loading_response(meta),
        GraphLookup::Error { meta, message } => error_state_response(meta, message),
        GraphLookup::Ready { index, .. } => {
            let req = HotspotsQuery {
                of,
                sort,
                external: params.external.unwrap_or(false),
                q: params.q,
                offset: params.offset.unwrap_or(0),
                limit: params.limit.unwrap_or(DEFAULT_PAGE_LIMIT),
            };
            Json(index.hotspots(&req)).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::time::Instant;

    use axum::http::{Method, Request};
    use object_store::memory::InMemory;
    use object_store::ObjectStore;
    use tempfile::TempDir;
    use tower::ServiceExt;

    use super::*;
    use crate::api::BesApi;
    use crate::config::BesConfig;
    use crate::graph_store::{GraphRemote, GraphStoreConfig};
    use crate::storage::BesStorage;
    use rbe_graph::{
        build_snapshot, encode_zstd, parse_bazel_query, parse_git_log, parse_mod_graph,
        HotspotsResponse, NeighborsResponse, RootsResponse, SnapshotMeta, MAX_DECOMPRESSED_BYTES,
    };
    use rbe_metrics::Metrics;

    async fn test_api_with_store(
        remote: Option<GraphRemote>,
    ) -> (TempDir, Router, Arc<GraphStore>, Arc<Metrics>) {
        let dir = TempDir::new().unwrap();
        let bes_cfg = BesConfig {
            data_dir: dir.path().join("bes"),
            max_retention_days: None,
            max_size_bytes: None,
            retention_interval: std::time::Duration::from_secs(3600),
        };
        let storage = BesStorage::new(bes_cfg.clone()).await.unwrap();
        let store = GraphStore::new(
            GraphStoreConfig {
                root_dir: dir.path().join("graphs"),
                max_memory_bytes: 256 * 1024 * 1024,
                max_workspaces_per_tenant: 32,
                max_concurrent_builds: 2,
            },
            remote,
        );
        let metrics = Arc::new(Metrics::new());
        let router = BesApi::new(storage, bes_cfg)
            .with_metrics(Arc::clone(&metrics))
            .with_graph_store(Arc::clone(&store))
            .router();
        (dir, router, store, metrics)
    }

    fn make_principal(role: Role, membership: Membership, readonly: bool) -> Principal {
        Principal {
            role,
            name: "test:caller".to_string(),
            membership,
            sandboxes: false,
            readonly,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
        }
    }

    fn sample_snapshot_zstd(workspace: &str, extra_rules: usize) -> (Vec<u8>, String) {
        let mut query = String::from(
            r#"{"type":"SOURCE_FILE","sourceFile":{"name":"//app:main.rs"}}
{"type":"SOURCE_FILE","sourceFile":{"name":"//lib:core.rs"}}
{"type":"RULE","rule":{"name":"//lib:core","ruleClass":"rust_library","ruleInput":["//lib:core.rs","@ext_dep//pkg:lib"]}}
{"type":"RULE","rule":{"name":"//app:server","ruleClass":"rust_binary","ruleInput":["//app:main.rs","//lib:core"]}}
{"type":"RULE","rule":{"name":"//app:server_test","ruleClass":"rust_test","ruleInput":["//app:server"]}}
"#,
        );
        for i in 0..extra_rules {
            query.push_str(&format!(
                "{{\"type\":\"RULE\",\"rule\":{{\"name\":\"//pkg/r{i}:t{i}\",\"ruleClass\":\"rust_library\",\"ruleInput\":[\"//lib:core\"]}}}}\n"
            ));
        }
        let git = "___COMMIT___\napp/main.rs\nlib/core.rs\n___COMMIT___\nlib/core.rs\n";
        let mods = r#"{"key":"<root>","name":"demo","version":"1.0","dependencies":[{"key":"rules_rust@0.70.0","name":"rules_rust","version":"0.70.0","dependencies":[]}]}"#;
        let parsed = parse_bazel_query(Cursor::new(query)).unwrap();
        let changes = parse_git_log(Cursor::new(git), &parsed).unwrap();
        let modules = parse_mod_graph(mods.as_bytes()).unwrap();
        let meta = SnapshotMeta {
            workspace: workspace.to_string(),
            commit: Some("abc1234".to_string()),
            branch: Some("main".to_string()),
            generated_at: "2026-12-09T00:00:00Z".to_string(),
            git_available: true,
            warning: None,
            modules_error: None,
            bazel_query_ms: 10,
            git_log_ms: 5,
            mod_graph_ms: 2,
        };
        let snap = build_snapshot(parsed, changes, Some(modules), meta).unwrap();
        let encoded = encode_zstd(&snap).unwrap();
        (encoded.bytes, encoded.sha256)
    }

    async fn send(
        router: &Router,
        method: Method,
        uri: &str,
        body: Vec<u8>,
        principal: Option<Principal>,
        sha: Option<&str>,
    ) -> Response {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(sha) = sha {
            builder = builder.header(GRAPH_SHA256_HEADER, sha);
        }
        let mut req = builder.body(Body::from(body)).unwrap();
        if let Some(principal) = principal {
            req.extensions_mut().insert(principal);
        }
        router.clone().oneshot(req).await.unwrap()
    }

    #[tokio::test]
    async fn auth_disabled_put_query_and_delete_work_without_principal() {
        let (_dir, router, _store, metrics) = test_api_with_store(None).await;
        let (bytes, sha) = sample_snapshot_zstd("demo-ws", 2);

        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/demo-ws",
            bytes,
            None,
            Some(&sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let published: GraphPublishResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(published.state, WorkspaceState::Ready);
        assert_eq!(published.meta.sha256, sha);

        let resp = send(&router, Method::GET, "/api/graphs", Vec::new(), None, None).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let list: GraphListResponse = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(list.workspaces.len(), 1);
        assert_eq!(list.workspaces[0].workspace, "demo-ws");

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/demo-ws/roots?tests=true",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let roots: RootsResponse = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(roots.total, 2);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/demo-ws/children?label=//lib:core&external=true",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let children: NeighborsResponse = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(children.total, 2);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/demo-ws/parents?label=//lib:core",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let parents: NeighborsResponse = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(parents.total, 3);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/demo-ws/hotspots?of=files&sort=changes",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let hotspots: HotspotsResponse = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(hotspots.items[0].label, "//lib:core.rs");
        assert_eq!(hotspots.items[0].changes, 2);

        let unknown = send(
            &router,
            Method::GET,
            "/api/graphs/demo-ws/children?label=//does/not:exist",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

        let exported = metrics.gather();
        assert!(exported.contains("rbe_graph_workspaces 1"));
        assert!(exported.contains("rbe_graph_publishes_total{outcome=\"ok\"} 1"));

        let del = send(
            &router,
            Method::DELETE,
            "/api/graphs/demo-ws",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(del.status(), StatusCode::NO_CONTENT);
        let del_again = send(
            &router,
            Method::DELETE,
            "/api/graphs/demo-ws",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(del_again.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn tenancy_isolation_operator_access_and_readonly_worker_guards() {
        let (_dir, router, _store, _metrics) = test_api_with_store(None).await;
        let (bytes, sha) = sample_snapshot_zstd("repo-a", 1);

        let acme = Tenant::parse("acme").unwrap();
        let beta = Tenant::parse("beta").unwrap();
        let acme_client = make_principal(Role::Client, Membership::Of(vec![acme.clone()]), false);
        let acme_readonly =
            make_principal(Role::Developer, Membership::Of(vec![acme.clone()]), true);
        let beta_dev = make_principal(Role::Developer, Membership::Of(vec![beta.clone()]), false);
        let operator = make_principal(Role::Developer, Membership::Operator, false);
        let worker = make_principal(Role::Worker, Membership::Unscoped, false);

        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/repo-a",
            bytes.clone(),
            Some(acme_readonly.clone()),
            Some(&sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/repo-a",
            bytes.clone(),
            Some(worker),
            Some(&sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/repo-a",
            bytes.clone(),
            Some(acme_client.clone()),
            Some(&sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/repo-a/roots",
            Vec::new(),
            Some(acme_readonly.clone()),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/repo-a/roots",
            Vec::new(),
            Some(beta_dev.clone()),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/repo-a/roots?tenant=acme",
            Vec::new(),
            Some(beta_dev.clone()),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/repo-a/roots?tenant=acme",
            Vec::new(),
            Some(operator.clone()),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = send(
            &router,
            Method::DELETE,
            "/api/graphs/repo-a",
            Vec::new(),
            Some(acme_readonly),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/repo-a?tenant=beta",
            bytes,
            Some(acme_client),
            Some(&sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn tenant_literally_named_shared_does_not_collide_with_global_namespace() {
        let (_dir, router, _store, _metrics) = test_api_with_store(None).await;
        let (named_bytes, named_sha) = sample_snapshot_zstd("ws-shared", 3);
        let (global_bytes, global_sha) = sample_snapshot_zstd("ws-shared", 0);

        let shared_tenant = Tenant::parse("shared").unwrap();
        let shared_client =
            make_principal(Role::Client, Membership::Of(vec![shared_tenant]), false);
        let operator = make_principal(Role::Developer, Membership::Operator, false);

        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/ws-shared?tenant=shared",
            named_bytes,
            Some(shared_client.clone()),
            Some(&named_sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/ws-shared",
            global_bytes,
            None,
            Some(&global_sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs?tenant=shared",
            Vec::new(),
            Some(shared_client.clone()),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let list: GraphListResponse = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(list.workspaces.len(), 1);
        assert_eq!(list.workspaces[0].tenant, "shared");
        assert_eq!(list.workspaces[0].meta.as_ref().unwrap().sha256, named_sha);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/ws-shared/status?tenant=shared",
            Vec::new(),
            Some(shared_client),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let st: WorkspaceStatus = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(st.tenant, "shared");
        assert_eq!(st.meta.unwrap().sha256, named_sha);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/ws-shared/status?tenant=shared",
            Vec::new(),
            Some(operator.clone()),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let op_named: WorkspaceStatus = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(op_named.tenant, "shared");
        assert_eq!(op_named.meta.unwrap().sha256, named_sha);

        let resp = send(
            &router,
            Method::GET,
            "/api/graphs/ws-shared/status?tenant=_shared",
            Vec::new(),
            Some(operator),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let op_global: WorkspaceStatus = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(op_global.tenant, "");
        assert_eq!(op_global.meta.unwrap().sha256, global_sha);
    }

    #[tokio::test]
    async fn cold_reload_returns_503_with_retry_after_then_200_ready() {
        let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (_dir1, router1, _store1, _) =
            test_api_with_store(Some(GraphRemote::new(Arc::clone(&s3), "ha"))).await;
        let (bytes, sha) = sample_snapshot_zstd("ha-ws", 5);
        let resp = send(
            &router1,
            Method::PUT,
            "/api/graphs/ha-ws",
            bytes,
            None,
            Some(&sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let (_dir2, router2, store2, _) =
            test_api_with_store(Some(GraphRemote::new(Arc::clone(&s3), "ha"))).await;
        store2.sync_from_remote().await.unwrap();

        let notify = store2.reload_notifier();
        let notified = notify.notified();
        let resp = send(
            &router2,
            Method::GET,
            "/api/graphs/ha-ws/roots",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        let payload: GraphUnavailableResponse = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(payload.state, WorkspaceState::Loading);

        notified.await;

        let resp = send(
            &router2,
            Method::GET,
            "/api/graphs/ha-ws/status",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let st: WorkspaceStatus = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(st.state, WorkspaceState::Ready);

        let resp = send(
            &router2,
            Method::GET,
            "/api/graphs/ha-ws/roots",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn body_limits_accept_over_2mib_reject_over_16mib_and_reject_zip_bomb() {
        let (_dir, router, _store, _) = test_api_with_store(None).await;

        let oversized = vec![0u8; MAX_COMPRESSED_BYTES + 1];
        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/big-ws",
            oversized,
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

        let mut bomb = Vec::new();
        {
            let mut enc = zstd::stream::write::Encoder::new(&mut bomb, 1).unwrap();
            let chunk = vec![b'A'; 1024 * 1024];
            for _ in 0..((MAX_DECOMPRESSED_BYTES / (1024 * 1024)) + 2) {
                std::io::Write::write_all(&mut enc, &chunk).unwrap();
            }
            enc.finish().unwrap();
        }
        assert!(bomb.len() < 1024 * 1024);
        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/bomb-ws",
            bomb,
            None,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let mut random_warning = String::with_capacity(4_500_000);
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let hex_chars = b"0123456789abcdef";
        while random_warning.len() < 4_500_000 {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            for shift in (0..64).step_by(4) {
                random_warning.push(hex_chars[((x >> shift) & 0xf) as usize] as char);
            }
        }
        let parsed = parse_bazel_query(Cursor::new(
            r#"{"type":"RULE","rule":{"name":"//app:bin","ruleClass":"rust_binary","ruleInput":[]}}"#,
        ))
        .unwrap();
        let meta = SnapshotMeta {
            workspace: "large-ok".to_string(),
            commit: Some("deadbeef".to_string()),
            branch: Some("main".to_string()),
            generated_at: "2026-12-09T00:00:00Z".to_string(),
            git_available: false,
            warning: Some(random_warning),
            modules_error: None,
            bazel_query_ms: 0,
            git_log_ms: 0,
            mod_graph_ms: 0,
        };
        let large_snap = build_snapshot(parsed, Vec::new(), None, meta).unwrap();
        let large_encoded = encode_zstd(&large_snap).unwrap();
        assert!(
            large_encoded.bytes.len() > 2 * 1024 * 1024
                && large_encoded.bytes.len() <= MAX_COMPRESSED_BYTES,
            "expected valid zstd payload > 2 MiB, got {} bytes",
            large_encoded.bytes.len()
        );
        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/large-ok",
            large_encoded.bytes,
            None,
            Some(&large_encoded.sha256),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    #[ignore]
    async fn bench_http_graph_api_env() {
        let snap_path = std::env::var("GRAPH_BENCH_SNAPSHOT_ZST")
            .expect("set GRAPH_BENCH_SNAPSHOT_ZST to a zstd GraphSnapshot file");
        let bytes = std::fs::read(&snap_path).expect("read snapshot");
        let sha = rbe_graph::sha256_hex(&bytes);
        let (_dir, router, _store, _) = test_api_with_store(None).await;

        let t_put = Instant::now();
        let resp = send(
            &router,
            Method::PUT,
            "/api/graphs/bench-ws",
            bytes,
            None,
            Some(&sha),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let put_ms = t_put.elapsed().as_secs_f64() * 1000.0;

        let roots_resp = send(
            &router,
            Method::GET,
            "/api/graphs/bench-ws/roots?limit=50",
            Vec::new(),
            None,
            None,
        )
        .await;
        assert_eq!(roots_resp.status(), StatusCode::OK);
        let roots: RootsResponse = serde_json::from_slice(
            &axum::body::to_bytes(roots_resp.into_body(), 4 * 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        let sample_label = roots.items[0].label.clone();

        let measure = |uri: String| {
            let router = router.clone();
            async move {
                let mut samples = Vec::with_capacity(50);
                for _ in 0..50 {
                    let t = Instant::now();
                    let r = send(&router, Method::GET, &uri, Vec::new(), None, None).await;
                    assert_eq!(r.status(), StatusCode::OK);
                    let _ = axum::body::to_bytes(r.into_body(), 4 * 1024 * 1024)
                        .await
                        .unwrap();
                    samples.push(t.elapsed().as_secs_f64() * 1000.0);
                }
                samples.sort_by(|a, b| a.total_cmp(b));
                (
                    samples[samples.len() / 2],
                    samples[(samples.len() * 99) / 100],
                )
            }
        };

        let (roots_p50, roots_p99) =
            measure("/api/graphs/bench-ws/roots?limit=50&offset=0".to_string()).await;
        let (children_p50, children_p99) = measure(format!(
            "/api/graphs/bench-ws/children?label={sample_label}&limit=50"
        ))
        .await;
        let (parents_p50, parents_p99) = measure(format!(
            "/api/graphs/bench-ws/parents?label={sample_label}&limit=50"
        ))
        .await;
        let (hotspots_p50, hotspots_p99) = measure(
            "/api/graphs/bench-ws/hotspots?of=targets&sort=dependents&limit=50".to_string(),
        )
        .await;

        println!(
            "GRAPH_HTTP_BENCH put_ms={put_ms:.1} roots_p50={roots_p50:.2} roots_p99={roots_p99:.2} children_p50={children_p50:.2} children_p99={children_p99:.2} parents_p50={parents_p50:.2} parents_p99={parents_p99:.2} hotspots_p50={hotspots_p50:.2} hotspots_p99={hotspots_p99:.2}"
        );
    }
}
