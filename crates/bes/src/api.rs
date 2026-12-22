//! BES REST API under `/api/`.
//!
//! Serves builds, their events, console, targets and cache misses, the
//! cross-build target and test histories, and snapshots of the worker
//! registry and the pull-through cache. Listings are paginated server-side.
//! Storage failures are logged and answered with `500`; endpoints whose
//! backing component is not configured answer `501`.
//!
//! Every answer is limited to what the caller's tenants may see (see
//! [`rbe_core::tenant`]): a build of another tenant is `404`, listings,
//! stats and the target and test indexes (one aggregate per tenant and
//! label) leave it out, and what belongs to the whole platform (workers, the
//! externals cache) is `403` to tenant members, and open to operators and
//! to everyone without tenancy.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::sync::Arc;

use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequestParts, Path, Query, State},
    http::{header, request::Parts, StatusCode},
    response::{IntoResponse, Json, Response},
    routing::{get, post, put},
    Router,
};
use serde::{Deserialize, Serialize};
use tracing::{error, warn};

use crate::build_graph::{BuildGraphQuery, BuildNodeStatus, GraphDirection};
use crate::config::{is_invocation_id, BesConfig};
use crate::github_status::{GitHubStatusService, MAX_WEBHOOK_BODY_BYTES};
use crate::graph_api::{error_state_response_with_build, loading_response_with_build, GraphReader};
use crate::graph_store::{GraphLookup, GraphStore};
use crate::lease::{fits, LeaseRequest, WarmLeases};
use crate::models::{
    BuildListItem, BuildStatus, BuildStatusFilter, HealthResponse, TargetExecutionStatus,
};
use crate::profile::ProfileLookup;
use crate::storage::{BesStorage, DEFAULT_PAGE_SIZE};
use crate::warm::{warm_profiles, WarmQuery};
use rbe_core::principal::{Principal, Role};
use rbe_core::tenant::{Membership, Tenant};
use rbe_core::types::DigestInfo;
use rbe_core::warm_protocol::warm_image_label;
use rbe_fleet::WorkerRegistry;
use rbe_graph::{GraphError, GraphIndex};
use rbe_metrics::Metrics;
use rbe_proxy::PullThroughCache;
use rbe_report::prometheus::{node_groups_at, savings_at, NodeGroupsError, PrometheusClient};
use rbe_report::{
    apply_node_hourly_rates, apply_node_ondemand_hourly_rates, Report, ReportRequest, WindowInput,
    WorkRecord, WorkUnit,
};
use rbe_sandbox::sandbox::{LogFollow, Reach, SandboxError, SandboxRequest, Sandboxes};
use rbe_storage::cas::backends::ObjectStoreBackend;
use rbe_storage::cas::{CasBackend, CasStore, SharedCasBackend};

/// Predicate reporting whether `tenant` is currently blocked by the live
/// kill switch.
pub type TenantDisabledFn = Arc<dyn Fn(&Tenant) -> bool + Send + Sync>;

/// Shared state of the BES API handlers.
#[derive(Clone)]
pub struct BesApiState {
    pub storage: BesStorage,
    pub config: BesConfig,
    /// Supplies current price gauges when a report has no explicit rate.
    pub metrics: Option<Arc<Metrics>>,
    /// Reads historical node-group usage when the caller supplies none.
    pub prometheus: Option<PrometheusClient>,
    /// Configured hourly rates per node group (`FERRIS_NODE_HOURLY_RATES`).
    pub node_hourly_rates: BTreeMap<String, f64>,
    /// Configured reference on-demand hourly rates per node group
    /// (`FERRIS_NODE_ONDEMAND_HOURLY_RATES`).
    pub node_ondemand_hourly_rates: BTreeMap<String, f64>,
    /// Serves CAS blobs (profiles, stdout/stderr) resolved by tenant namespace.
    pub cas: Option<Arc<CasStore>>,
    /// Backs GET /api/workers with a REST snapshot of the registry.
    pub workers: Option<Arc<WorkerRegistry>>,
    /// Backs GET /api/proxy/externals with the pull-through cache listing.
    pub proxy: Option<Arc<PullThroughCache>>,
    /// Signs the URLs of POST /api/cas/urls and takes the blobs of PUT
    /// /api/cas/blobs: the CAS tier on S3.
    pub blob_store: Option<Arc<ObjectStoreBackend>>,
    /// Bounds the blobs PUT /api/cas/blobs holds in memory at once.
    pub blob_uploads: Arc<tokio::sync::Semaphore>,
    /// Backs POST /api/warm-leases and GET /api/warm-images.
    pub leases: Arc<WarmLeases>,
    /// Backs /api/sandboxes.
    pub sandboxes: Option<Arc<Sandboxes>>,
    /// Backs /api/graphs/*.
    pub graph_store: Option<Arc<GraphStore>>,
    /// Receives signed GitHub workflow_job deliveries.
    pub github_status: Option<Arc<GitHubStatusService>>,
    /// Live per-tenant kill switch enforced on warm endpoints and tenant CAS
    /// blob routes.
    pub tenant_disabled: Option<TenantDisabledFn>,
}

/// BES REST API server.
#[derive(Clone)]
pub struct BesApi {
    state: Arc<BesApiState>,
}

impl BesApi {
    /// An API backed by `storage`, with no CAS, worker registry or proxy.
    pub fn new(storage: BesStorage, config: BesConfig) -> Self {
        Self {
            state: Arc::new(BesApiState {
                storage,
                config,
                metrics: None,
                prometheus: None,
                node_hourly_rates: BTreeMap::new(),
                node_ondemand_hourly_rates: BTreeMap::new(),
                cas: None,
                workers: None,
                proxy: None,
                blob_store: None,
                blob_uploads: Arc::new(tokio::sync::Semaphore::new(PARALLEL_BLOB_UPLOADS)),
                leases: Arc::default(),
                sandboxes: None,
                graph_store: None,
                github_status: None,
                tenant_disabled: None,
            }),
        }
    }

    /// Configures a live per-tenant kill switch for warm image and tenant CAS
    /// endpoints.
    pub fn with_tenant_disabled(mut self, disabled: TenantDisabledFn) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.tenant_disabled = Some(disabled);
        self
    }

    /// Supplies the current spot and on-demand price gauges to reports.
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.metrics = Some(metrics);
        self
    }

    /// Uses `prometheus` for historical node-group usage in reports.
    pub fn with_prometheus(mut self, client: Option<PrometheusClient>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.prometheus = client;
        self
    }

    /// Applies `rates` to node groups in reports without an explicit rate or cost.
    pub fn with_node_hourly_rates(mut self, rates: BTreeMap<String, f64>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.node_hourly_rates = rates;
        self
    }

    /// Applies reference on-demand `rates` to node groups in reports without an
    /// explicit `ondemand_hourly_rate`.
    pub fn with_node_ondemand_hourly_rates(mut self, rates: BTreeMap<String, f64>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.node_ondemand_hourly_rates = rates;
        self
    }

    /// Shares the leases with the leader's producer jobs.
    pub fn with_leases(mut self, leases: Arc<WarmLeases>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.leases = leases;
        self
    }

    /// Enables `GET /api/blobs/{hash}/{size}` and build profiles over a single
    /// shared CAS backend.
    pub fn with_cas(self, cas: SharedCasBackend) -> Self {
        self.with_cas_store(Arc::new(CasStore::shared_only(cas)))
    }

    /// Enables `GET /api/blobs/{hash}/{size}` and build profiles over a
    /// tenant-partitioned [`CasStore`].
    pub fn with_cas_store(mut self, cas: Arc<CasStore>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.cas = Some(cas);
        self
    }

    /// Enables `POST /api/cas/urls` and `PUT /api/cas/blobs/{hash}/{size}`.
    pub fn with_blob_store(mut self, store: Arc<ObjectStoreBackend>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.blob_store = Some(store);
        self
    }

    /// Enables `GET /api/workers`.
    pub fn with_workers(mut self, workers: Arc<WorkerRegistry>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.workers = Some(workers);
        self
    }

    /// Enables `/api/sandboxes`.
    pub fn with_sandboxes(mut self, sandboxes: Arc<Sandboxes>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.sandboxes = Some(sandboxes);
        self
    }

    /// Enables `/api/graphs/*`.
    pub fn with_graph_store(mut self, graph_store: Arc<GraphStore>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.graph_store = Some(graph_store);
        self
    }

    /// Enables signed GitHub workflow_job webhook deliveries.
    pub fn with_github_status(mut self, service: Arc<GitHubStatusService>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.github_status = Some(service);
        self
    }

    /// Enables `GET /api/proxy/externals`.
    pub fn with_proxy(mut self, proxy: Arc<PullThroughCache>) -> Self {
        let state = Arc::make_mut(&mut self.state);
        state.proxy = Some(proxy);
        self
    }

    /// The router serving every `/api/` endpoint, streaming routes included.
    pub fn router(&self) -> Router {
        self.unary_router().merge(self.streaming_router())
    }

    /// The router serving bounded `/api/` endpoints that belong under the
    /// server's HTTP timeout layer.
    pub fn unary_router(&self) -> Router {
        let state = self.state.clone();
        Router::new()
            .route("/api/health", get(health_handler))
            .route(
                "/api/webhooks/github",
                post(github_webhook_handler).layer(DefaultBodyLimit::max(MAX_WEBHOOK_BODY_BYTES)),
            )
            .route("/api/stats", get(stats_handler))
            .route("/api/report", post(report_handler))
            .route("/api/workers", get(list_workers_handler))
            .route("/api/builds", get(list_builds_handler))
            .route("/api/builds/{id}", get(get_build_handler))
            .route("/api/builds/{id}/graph", get(build_graph_handler))
            .route(
                "/api/builds/{id}/graph/delta",
                get(build_graph_delta_handler),
            )
            .route("/api/builds/{id}/events", get(get_events_handler))
            .route(
                "/api/builds/{id}/timeline",
                get(get_action_timeline_handler),
            )
            .route("/api/builds/{id}/log", get(get_log_handler))
            .route("/api/builds/{id}/inputs", get(get_build_inputs_handler))
            .route("/api/builds/{id}/profile", get(get_profile_handler))
            .route(
                "/api/builds/{id}/blobs/{hash}/{size}",
                get(get_build_blob_handler),
            )
            .route("/api/blobs/{hash}/{size}", get(get_blob_handler))
            .route("/api/cas/urls", post(blob_urls_handler))
            .route("/api/cas/blobs/{hash}/{size}", put(put_blob_handler))
            .route("/api/builds/{id}/misses", get(get_misses_handler))
            .route("/api/builds/{id}/targets", get(get_build_targets_handler))
            .route("/api/targets", get(list_targets_handler))
            .route("/api/targets/{label}", get(get_target_history_handler))
            .route("/api/tests", get(list_tests_handler))
            .route("/api/tests/{label}", get(get_test_history_handler))
            .route("/api/proxy/externals", get(list_proxy_externals_handler))
            .route("/api/warm-profiles", get(warm_profiles_handler))
            .route("/api/warm-leases", post(warm_lease_handler))
            .route("/api/warm-images", get(warm_image_handler))
            .route(
                "/api/sandboxes",
                get(list_sandboxes_handler).post(create_sandbox_handler),
            )
            .route(
                "/api/sandboxes/{id}",
                get(get_sandbox_handler).delete(delete_sandbox_handler),
            )
            .with_state(state.clone())
            .merge(crate::graph_api::router(state))
    }

    /// Long-lived streaming `/api/` routes mounted outside the unary HTTP
    /// timeout layer while keeping authentication and panic protection.
    pub fn streaming_router(&self) -> Router {
        Router::new()
            .route("/api/sandboxes/{id}/log", get(sandbox_log_handler))
            .with_state(self.state.clone())
    }
}

async fn github_webhook_handler(
    State(state): State<Arc<BesApiState>>,
    headers: axum::http::HeaderMap,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    let body = match body {
        Ok(body) => body,
        Err(_) => {
            if let Some(service) = &state.github_status {
                service.record_body_too_large();
            }
            return (StatusCode::PAYLOAD_TOO_LARGE, "webhook body exceeds 1 MiB").into_response();
        }
    };
    let Some(service) = &state.github_status else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "GitHub webhook is not configured",
        )
            .into_response();
    };
    service.webhook(&headers, &body).await.into_response()
}

/// `result` as a JSON `200`, or a logged `500` whose log line reads
/// `"{failure}: {error}"`.
fn json_or_500<T: Serialize, E: Display>(
    result: Result<T, E>,
    failure: impl FnOnce() -> String,
) -> Response {
    match result {
        Ok(value) => Json(value).into_response(),
        Err(e) => {
            error!("{}: {}", failure(), e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn health_handler() -> Json<HealthResponse> {
    Json(HealthResponse::default())
}

/// What the caller may see: the membership of the [`Principal`] the HTTP
/// auth middleware attached, or [`Membership::Unscoped`] without HTTP auth.
pub(crate) struct Caller(pub(crate) Membership);

impl<S: Send + Sync> FromRequestParts<S> for Caller {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self(
            parts
                .extensions
                .get::<Principal>()
                .map_or(Membership::Unscoped, |principal| {
                    principal.membership.clone()
                }),
        ))
    }
}

async fn stats_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
) -> impl IntoResponse {
    json_or_500(
        state.storage.stats_where(|b| caller.sees(&b.tenant)).await,
        || "Failed to compute stats".to_string(),
    )
}

fn report_record(build: BuildListItem) -> WorkRecord {
    let status = match build.status {
        BuildStatus::InProgress => "in_progress",
        BuildStatus::Success => "success",
        BuildStatus::Failure => "failure",
        BuildStatus::Interrupted => "interrupted",
    };
    let warm_image = build
        .metadata
        .get(rbe_core::warm_protocol::WARM_IMAGE_METADATA)
        .map(|image| {
            if image.trim().is_empty() {
                "cold".to_string()
            } else {
                "warm".to_string()
            }
        });
    let job_name = build
        .metadata
        .get(crate::warm::JOB_NAME_KEY)
        .map(|job| job.trim())
        .filter(|job| !job.is_empty())
        .map(str::to_string);
    WorkRecord {
        id: build.invocation_id,
        started_at: build.start_time.unwrap_or_default(),
        duration_ms: build.duration_ms,
        status: status.to_string(),
        tenant: (!build.tenant.is_empty()).then_some(build.tenant),
        command: (!build.command.is_empty()).then_some(build.command),
        job_name,
        warm_image,
    }
}

fn report_work_scope(caller: &Membership) -> String {
    match caller {
        Membership::Unscoped => "all_visible_tenants".to_string(),
        Membership::Operator => "platform_all_tenants".to_string(),
        Membership::Of(tenants) => format!(
            "tenants:{}",
            tenants
                .iter()
                .map(|tenant| tenant.as_str())
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

async fn report_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Json(request): Json<ReportRequest>,
) -> Response {
    let ReportRequest {
        start,
        end,
        node_groups,
        baseline,
    } = request;
    let builds = match state.storage.list_builds().await {
        Ok(builds) => builds,
        Err(error) => {
            error!("Failed to read builds for report: {error}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    let records = builds
        .into_iter()
        .filter(|build| caller.sees(&build.tenant))
        .map(report_record)
        .collect();
    let mut node_groups = node_groups;
    let mut node_scope = "caller_provided_node_groups_not_tenant_allocated".to_string();
    let mut allow_unpriced_node_groups = false;
    if node_groups.is_empty() {
        if let Some(client) = &state.prometheus {
            if caller.sees_platform() {
                match node_groups_at(client, &start, &end).await {
                    Ok(groups) => {
                        node_groups = groups;
                        node_scope = "prometheus_node_groups_not_tenant_allocated".to_string();
                        allow_unpriced_node_groups = true;
                    }
                    Err(NodeGroupsError::InvalidWindow(error)) => {
                        return (StatusCode::BAD_REQUEST, error).into_response();
                    }
                    Err(NodeGroupsError::Upstream(error)) => {
                        error!("Failed to query Prometheus for report: {error}");
                        return (StatusCode::BAD_GATEWAY, error).into_response();
                    }
                }
            } else {
                node_scope = "fleet_prometheus_requires_operator".to_string();
            }
        }
    }
    let mut platform_savings = None;
    if caller.sees_platform() {
        apply_node_hourly_rates(&mut node_groups, &state.node_hourly_rates);
        apply_node_ondemand_hourly_rates(&mut node_groups, &state.node_ondemand_hourly_rates);
        if let Some(client) = &state.prometheus {
            match savings_at(client, &start, &end).await {
                Ok(savings) => platform_savings = Some(savings),
                Err(NodeGroupsError::InvalidWindow(error)) => {
                    return (StatusCode::BAD_REQUEST, error).into_response();
                }
                Err(NodeGroupsError::Upstream(error)) => {
                    warn!("Failed to query Prometheus for report savings: {error}");
                }
            }
        }
    }
    let actual = WindowInput {
        unit: WorkUnit::BazelInvocation,
        source: "bes".to_string(),
        start,
        end,
        records,
        node_groups,
        work_scope: report_work_scope(&caller),
        node_scope,
        coverage_start: None,
        coverage_end: None,
        strict_timestamps: false,
        allow_unpriced_node_groups,
        platform_savings,
        include_savings: true,
    };
    let needs_gauges = actual
        .node_groups
        .iter()
        .any(|group| group.cost_dollars.is_none() && group.hourly_rate.is_none());
    let metrics = if needs_gauges {
        state
            .metrics
            .as_ref()
            .map(|metrics| metrics.gather())
            .unwrap_or_default()
    } else {
        String::new()
    };
    match Report::new(actual, baseline, &metrics) {
        Ok(report) => Json(report).into_response(),
        Err(error) => (StatusCode::BAD_REQUEST, error).into_response(),
    }
}

async fn list_workers_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
) -> impl IntoResponse {
    if !caller.sees_platform() {
        return StatusCode::FORBIDDEN.into_response();
    }
    match &state.workers {
        Some(registry) => Json(registry.snapshot()).into_response(),
        None => StatusCode::NOT_IMPLEMENTED.into_response(),
    }
}

/// Query of `GET /api/proxy/externals`.
#[derive(Debug, Default, Deserialize)]
struct ExternalsQuery {
    /// Page size; clamped to the server maximum.
    limit: Option<usize>,
    offset: Option<usize>,
    /// Case-insensitive substring of the artifact's URL or package name.
    q: Option<String>,
    /// Only artifacts of this ecosystem (`python`, `npm`, `go`, ...).
    ecosystem: Option<String>,
    /// `downloads` (default), `size`, `newest` or `name`.
    sort: Option<String>,
}

async fn list_proxy_externals_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Query(query): Query<ExternalsQuery>,
) -> impl IntoResponse {
    if !caller.sees_platform() {
        return StatusCode::FORBIDDEN.into_response();
    }
    match &state.proxy {
        Some(cache) => {
            let ecosystem = match query.ecosystem.as_deref().filter(|e| !e.is_empty()) {
                None => None,
                Some(value) => match rbe_proxy::artifact::Ecosystem::parse(value) {
                    Some(ecosystem) => Some(ecosystem),
                    None => return StatusCode::BAD_REQUEST.into_response(),
                },
            };
            let page = cache
                .list_externals_page(
                    query.limit.unwrap_or(DEFAULT_PAGE_SIZE),
                    query.offset.unwrap_or(0),
                    query.q.as_deref().unwrap_or(""),
                    ecosystem,
                    rbe_proxy::ExternalsSort::parse(query.sort.as_deref().unwrap_or("")),
                )
                .await;
            Json(page).into_response()
        }
        None => StatusCode::NOT_IMPLEMENTED.into_response(),
    }
}

/// Query of `GET /api/builds`.
#[derive(Debug, Default, Deserialize)]
struct BuildsQuery {
    /// Exact match against the build's tenant name.
    tenant: Option<String>,
    /// Exact match against the COMMIT_SHA build metadata.
    commit: Option<String>,
    /// Exact match against the BRANCH_NAME build metadata.
    branch: Option<String>,
    /// Exact match against the PR_NUMBER build metadata.
    pr: Option<String>,
    /// Exact match against the JOB_NAME build metadata.
    job: Option<String>,
    /// Exact match against the GITHUB_RUN_ID build metadata.
    run_id: Option<String>,
    /// Exact match against the GITHUB_RUN_ATTEMPT build metadata.
    attempt: Option<String>,
    /// Page size; clamped to the server maximum.
    limit: Option<usize>,
    /// `next_cursor` of the previous page.
    cursor: Option<String>,
    /// Only builds in this status, including expected-failure probes separately.
    status: Option<BuildStatusFilter>,
}

/// Whether `build` matches the requested tenant, commit, branch, pull request,
/// job, run and attempt filters. An absent filter matches every build.
fn matches_build_filters(build: &BuildListItem, query: &BuildsQuery) -> bool {
    let metadata_matches = |key: &str, want: Option<&str>| match want {
        None => true,
        Some(want) => build.metadata.get(key).map(|v| v == want).unwrap_or(false),
    };
    query
        .tenant
        .as_deref()
        .is_none_or(|want| build.tenant == want)
        && metadata_matches("COMMIT_SHA", query.commit.as_deref())
        && metadata_matches("BRANCH_NAME", query.branch.as_deref())
        && metadata_matches("PR_NUMBER", query.pr.as_deref())
        && metadata_matches("JOB_NAME", query.job.as_deref())
        && metadata_matches("GITHUB_RUN_ID", query.run_id.as_deref())
        && metadata_matches("GITHUB_RUN_ATTEMPT", query.attempt.as_deref())
}

async fn list_builds_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Query(query): Query<BuildsQuery>,
) -> impl IntoResponse {
    let page = state
        .storage
        .list_builds_page_for_status(
            query.limit.unwrap_or(DEFAULT_PAGE_SIZE),
            query.cursor.as_deref(),
            query.status,
            |b| caller.sees(&b.tenant) && matches_build_filters(b, &query),
        )
        .await;
    json_or_500(page, || "Failed to list builds".to_string())
}

/// The Bazel servers worth keeping warm for the CI jobs the caller may see
/// ([`crate::warm`]).
async fn warm_profiles_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Query(query): Query<WarmQuery>,
) -> impl IntoResponse {
    json_or_500(
        warm_profiles(&state.storage, &query, |b| caller.sees(&b.tenant)).await,
        || "Failed to compute the warm profiles".to_string(),
    )
}

fn is_tenant_disabled(state: &BesApiState, tenant: &Tenant) -> bool {
    state
        .tenant_disabled
        .as_ref()
        .is_some_and(|check| check(tenant))
}

fn is_readonly_caller(principal: Option<&Principal>) -> bool {
    principal.is_some_and(|p| p.readonly || p.role == Role::ReadOnly)
}

fn single_named_tenant(principal: Option<&Principal>) -> Option<&Tenant> {
    let Membership::Of(tenants) = &principal?.membership else {
        return None;
    };
    match tenants.as_slice() {
        [tenant] if !tenant.is_shared() => Some(tenant),
        _ => None,
    }
}

/// Leases a warm profile the caller may see to one of its producers
/// ([`crate::lease`]).
async fn warm_lease_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    principal: Option<axum::Extension<Principal>>,
    Json(request): Json<LeaseRequest>,
) -> impl IntoResponse {
    if is_readonly_caller(principal.as_ref().map(|p| &p.0)) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(tenant) = single_named_tenant(principal.as_ref().map(|p| &p.0)) {
        if is_tenant_disabled(&state, tenant) {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    if request.producer.is_empty() {
        return (StatusCode::BAD_REQUEST, "producer is required").into_response();
    }
    let profiles = match state.leases.profiles(&state.storage).await {
        Ok(profiles) => profiles,
        Err(e) => {
            error!("Failed to compute the warm profiles: {e:#}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    let eligible: Vec<_> = profiles
        .profiles
        .iter()
        .filter(|p| {
            let Some(tenant) = Tenant::parse_optional(&p.tenant) else {
                return false;
            };
            caller.sees(&p.tenant)
                && !is_tenant_disabled(&state, &tenant)
                && fits(p, &request.repos, &request.cache_dir)
        })
        .cloned()
        .collect();
    let caller_name = principal.map(|p| p.0.name).unwrap_or_default();
    let holder = format!("{caller_name}/{}", request.producer);
    Json(state.leases.lease(&holder, &request, &eligible)).into_response()
}

/// The [`Sandboxes`] a caller may manage, with its name for the audit
/// annotation and whose sandboxes it reaches: a Keycloak token carrying
/// the sandbox role reaches its own, an operator's everyone's, and anyone
/// reaches every sandbox when HTTP auth is off. `501` without sandboxes,
/// `403` for any other caller.
struct SandboxCaller(Arc<Sandboxes>, String, bool);

impl SandboxCaller {
    fn reach(&self) -> Reach<'_> {
        if self.2 {
            Reach::Everyone
        } else {
            Reach::Owner(&self.1)
        }
    }
}

impl FromRequestParts<Arc<BesApiState>> for SandboxCaller {
    type Rejection = StatusCode;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<BesApiState>,
    ) -> Result<Self, Self::Rejection> {
        let sandboxes = state.sandboxes.clone().ok_or(StatusCode::NOT_IMPLEMENTED)?;
        match parts.extensions.get::<Principal>() {
            Some(principal) if principal.sandboxes => Ok(Self(
                sandboxes,
                principal.name.clone(),
                principal.membership == Membership::Operator,
            )),
            None if sandboxes.open() => Ok(Self(sandboxes, "anonymous".to_string(), true)),
            _ => Err(StatusCode::FORBIDDEN),
        }
    }
}

fn sandbox_error_response(error: SandboxError) -> Response {
    match error {
        SandboxError::Invalid(why) => (StatusCode::BAD_REQUEST, why).into_response(),
        SandboxError::Forbidden(why) => (StatusCode::FORBIDDEN, why).into_response(),
        SandboxError::NotFound => StatusCode::NOT_FOUND.into_response(),
        SandboxError::NotStarted(state) => (
            StatusCode::CONFLICT,
            [(header::RETRY_AFTER, "2")],
            Json(serde_json::json!({
                "error": "container has not started yet",
                "state": state,
            })),
        )
            .into_response(),
        SandboxError::Full(exceeded) => (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, "5")],
            Json(serde_json::json!({
                "error": exceeded.message,
                "scope": exceeded.scope,
                "limit": exceeded.limit,
            })),
        )
            .into_response(),
        SandboxError::Kubernetes(e) => {
            error!("sandboxes: {e:#}");
            StatusCode::BAD_GATEWAY.into_response()
        }
    }
}

/// Query of `GET /api/sandboxes`.
#[derive(Debug, Deserialize)]
struct SandboxListQuery {
    #[serde(default)]
    run_id: Option<String>,
    #[serde(default)]
    pool: Option<String>,
}

fn valid_label_query(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.starts_with(|c: char| c.is_ascii_alphanumeric())
        && value.ends_with(|c: char| c.is_ascii_alphanumeric())
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

async fn list_sandboxes_handler(
    caller: SandboxCaller,
    Query(query): Query<SandboxListQuery>,
) -> Response {
    let run = match query.run_id.as_deref() {
        None => None,
        Some(run) if valid_label_query(run) => Some(run),
        Some(_) => return (StatusCode::BAD_REQUEST, "invalid run_id").into_response(),
    };
    let pool = match query.pool.as_deref() {
        None => None,
        Some(pool) if valid_label_query(pool) => Some(pool),
        Some(_) => return (StatusCode::BAD_REQUEST, "invalid pool").into_response(),
    };
    match caller.0.list(run, pool, caller.reach()).await {
        Ok(list) => Json(list).into_response(),
        Err(e) => sandbox_error_response(e),
    }
}

/// Best-effort lookup of the warm-image node label for `request`, restricted
/// to warm profiles `caller` may see.
async fn resolve_warm_image_label(
    state: &BesApiState,
    caller: &Membership,
    request: &SandboxRequest,
) -> Option<String> {
    if request.invalid().is_some() {
        return None;
    }
    let profiles = match state.leases.profiles(&state.storage).await {
        Ok(profiles) => profiles,
        Err(e) => {
            warn!("sandboxes: failed to resolve warm profiles for affinity: {e:#}");
            return None;
        }
    };
    let served = state
        .leases
        .image_for(&profiles, &request.job, Some(&request.repo), |tenant| {
            caller.sees(tenant)
        })
        .or_else(|| {
            state
                .leases
                .any_image_for(&profiles, &request.repo, |tenant| caller.sees(tenant))
        });
    served.map(|image| warm_image_label(&image.published.image))
}

/// Starts a sandbox ([`rbe_sandbox::sandbox`]); `201` with its state.
async fn create_sandbox_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    SandboxCaller(sandboxes, owner, is_operator): SandboxCaller,
    Json(request): Json<SandboxRequest>,
) -> Response {
    let warm_label = resolve_warm_image_label(&state, &caller, &request).await;
    match sandboxes
        .create(&request, &owner, is_operator, warm_label.as_deref())
        .await
    {
        Ok(sandbox) => (StatusCode::CREATED, Json(sandbox)).into_response(),
        Err(e) => sandbox_error_response(e),
    }
}

async fn get_sandbox_handler(caller: SandboxCaller, Path(id): Path<String>) -> Response {
    match caller.0.get(&id, caller.reach()).await {
        Ok(sandbox) => Json(sandbox).into_response(),
        Err(e) => sandbox_error_response(e),
    }
}

/// Query of `GET /api/sandboxes/{id}/log`.
#[derive(Debug, Default, Deserialize)]
struct SandboxLogQuery {
    #[serde(default)]
    follow: bool,
    #[serde(default)]
    offset: Option<u64>,
    #[serde(default)]
    since_time: Option<String>,
    #[serde(default)]
    timestamps: bool,
}

/// The output of a sandbox's container as plain text: a snapshot/incremental
/// slice (`follow=false`, default) or a live chunked stream (`follow=true`).
async fn sandbox_log_handler(
    caller: SandboxCaller,
    Path(id): Path<String>,
    Query(query): Query<SandboxLogQuery>,
) -> Response {
    if query.follow && query.offset.is_some() {
        return (
            StatusCode::BAD_REQUEST,
            "offset cannot be combined with follow=true",
        )
            .into_response();
    }
    if !query.follow && query.since_time.is_some() {
        return (StatusCode::BAD_REQUEST, "since_time requires follow=true").into_response();
    }
    if query.follow {
        let options = LogFollow {
            since_time: query.since_time,
            timestamps: query.timestamps,
        };
        return match caller.0.follow_log(&id, &options, caller.reach()).await {
            Ok(stream) => (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
                    (header::CACHE_CONTROL, "no-cache"),
                ],
                axum::body::Body::from_stream(stream),
            )
                .into_response(),
            Err(e) => sandbox_error_response(e),
        };
    }
    match caller
        .0
        .log_chunk(
            &id,
            query.offset.unwrap_or(0),
            query.timestamps,
            caller.reach(),
        )
        .await
    {
        Ok(chunk) => (
            StatusCode::OK,
            [
                (
                    header::CONTENT_TYPE,
                    "text/plain; charset=utf-8".to_string(),
                ),
                (
                    header::HeaderName::from_static("x-log-offset"),
                    chunk.next_offset.to_string(),
                ),
                (
                    header::HeaderName::from_static("x-log-truncated"),
                    if chunk.truncated { "true" } else { "false" }.to_string(),
                ),
                (
                    header::HeaderName::from_static("x-sandbox-state"),
                    chunk.state.as_str().to_string(),
                ),
            ],
            chunk.content,
        )
            .into_response(),
        Err(e) => sandbox_error_response(e),
    }
}

async fn delete_sandbox_handler(caller: SandboxCaller, Path(id): Path<String>) -> Response {
    match caller.0.delete(&id, caller.reach()).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => sandbox_error_response(e),
    }
}

/// Query of `GET /api/warm-images`.
#[derive(Debug, Deserialize)]
struct WarmImageQuery {
    job: String,
    #[serde(default)]
    repo: Option<String>,
    /// With `repo`, answer the repository's newest image when no profile
    /// serves the job ([`WarmLeases::any_image_for`]).
    #[serde(default)]
    fallback: bool,
}

/// The published image that serves a CI job, `404` when none does.
async fn warm_image_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Query(query): Query<WarmImageQuery>,
) -> impl IntoResponse {
    let profiles = match state.leases.profiles(&state.storage).await {
        Ok(profiles) => profiles,
        Err(e) => {
            error!("Failed to compute the warm profiles: {e:#}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    let visible = |tenant_name: &str| {
        let Some(tenant) = Tenant::parse_optional(tenant_name) else {
            return false;
        };
        caller.sees(tenant_name) && !is_tenant_disabled(&state, &tenant)
    };
    let served = state
        .leases
        .image_for(&profiles, &query.job, query.repo.as_deref(), visible)
        .or_else(|| {
            let repo = query.repo.as_deref().filter(|_| query.fallback)?;
            state.leases.any_image_for(&profiles, repo, visible)
        });
    match served {
        Some(image) => Json(image).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// The `{id}` of a `/api/builds/{id}` route. An id that is not an
/// invocation id ([`is_invocation_id`]) is `404`: no build can have it, and
/// it never reaches a path under the BES data directory. So is a build the
/// caller may not see, the same answer as one that does not exist.
struct InvocationPath(String);

impl FromRequestParts<Arc<BesApiState>> for InvocationPath {
    type Rejection = StatusCode;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<BesApiState>,
    ) -> Result<Self, Self::Rejection> {
        let Path(id) = Path::<String>::from_request_parts(parts, state)
            .await
            .map_err(|_| StatusCode::NOT_FOUND)?;
        if !is_invocation_id(&id) {
            return Err(StatusCode::NOT_FOUND);
        }
        let Ok(Caller(caller)) = Caller::from_request_parts(parts, state).await;
        let visible = match state.storage.tenant_of(&id) {
            Some(tenant) => caller.sees(&tenant),
            None => caller.sees_platform(),
        };
        if visible {
            Ok(Self(id))
        } else {
            Err(StatusCode::NOT_FOUND)
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct BuildGraphParams {
    focus: Option<String>,
    direction: Option<String>,
    status: Option<String>,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
struct BuildDeltaParams {
    since_seq: Option<i64>,
}

fn graph_index_for_build(
    state: &BesApiState,
    invocation_id: &str,
    summary: &crate::models::BuildSummary,
    readonly: bool,
) -> Result<Option<Arc<GraphIndex>>, Response> {
    let Some(workspace) = summary.metadata.get("GRAPH_WORKSPACE") else {
        return Ok(None);
    };
    let Some(store) = &state.graph_store else {
        return Ok(None);
    };
    let tenant = state
        .storage
        .tenant_of(invocation_id)
        .and_then(|tenant| Tenant::parse(&tenant))
        .unwrap_or_else(Tenant::shared);
    match store.get_or_load(&tenant, workspace) {
        GraphLookup::Ready { index, .. } => Ok(Some(index)),
        GraphLookup::Loading { meta } => {
            let (next_seq, summary_seq, status) =
                state.storage.get_build_graph_head_metadata(invocation_id);
            if let Some(metrics) = &state.metrics {
                metrics.record_build_graph_request("snapshot", "loading");
            }
            Err(loading_response_with_build(
                meta,
                next_seq,
                summary_seq,
                status.unwrap_or(summary.status),
            ))
        }
        GraphLookup::Error { meta, message } => {
            let (next_seq, summary_seq, status) =
                state.storage.get_build_graph_head_metadata(invocation_id);
            if let Some(metrics) = &state.metrics {
                metrics.record_build_graph_request("snapshot", "error");
            }
            Err(error_state_response_with_build(
                meta,
                message,
                readonly,
                next_seq,
                summary_seq,
                status.unwrap_or(summary.status),
            ))
        }
        GraphLookup::NotFound => Ok(None),
    }
}

fn build_graph_error(
    state: &BesApiState,
    error: crate::storage::BesError,
    route: &str,
) -> Response {
    let outcome = match &error {
        crate::storage::BesError::Graph(GraphError::TraversalLimit { .. }) => "traversal_limit",
        crate::storage::BesError::Graph(GraphError::NotFound(_))
        | crate::storage::BesError::InvocationNotFound(_) => "not_found",
        _ => "error",
    };
    if let Some(metrics) = &state.metrics {
        metrics.record_build_graph_request(route, outcome);
    }
    match error {
        crate::storage::BesError::Graph(GraphError::NotFound(message))
        | crate::storage::BesError::InvocationNotFound(message) => {
            (StatusCode::NOT_FOUND, message).into_response()
        }
        crate::storage::BesError::Graph(GraphError::InvalidQuery(message)) => {
            (StatusCode::BAD_REQUEST, message).into_response()
        }
        crate::storage::BesError::Graph(GraphError::TraversalLimit { resource, limit }) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("traversal_limit: {resource} budget of {limit} exceeded"),
        )
            .into_response(),
        other => {
            error!("Failed to build graph: {other}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn build_graph_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
    reader: GraphReader,
    Query(params): Query<BuildGraphParams>,
) -> Response {
    let summary = match state.storage.get_build(&id).await {
        Ok(Some(summary)) => summary,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(error) => {
            error!("Failed to get build {id}: {error}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    let direction = match params.direction.as_deref() {
        None | Some("children") => GraphDirection::Children,
        Some("parents") => GraphDirection::Parents,
        Some(other) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid direction '{other}'"),
            )
                .into_response();
        }
    };
    let status = match params.status.as_deref() {
        None => None,
        Some("done") => Some(BuildNodeStatus::Done),
        Some("failed") => Some(BuildNodeStatus::Failed),
        Some("cached") => Some(BuildNodeStatus::Cached),
        Some("pending") => Some(BuildNodeStatus::Pending),
        Some("unreported") => Some(BuildNodeStatus::Unreported),
        Some("non_target") => Some(BuildNodeStatus::NonTarget),
        Some("outside_scope") => Some(BuildNodeStatus::OutsideScope),
        Some("unmapped") => Some(BuildNodeStatus::Unmapped),
        Some(other) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid graph status '{other}'"),
            )
                .into_response();
        }
    };
    let index = match graph_index_for_build(&state, &id, &summary, reader.readonly) {
        Ok(index) => index,
        Err(response) => return response,
    };
    let query = BuildGraphQuery {
        focus: params.focus,
        direction,
        status,
        offset: params.offset.unwrap_or(0),
        limit: params.limit.unwrap_or(50),
    };
    match state.storage.get_build_graph(&id, index, query).await {
        Ok(graph) => Json(graph).into_response(),
        Err(error) => build_graph_error(&state, error, "snapshot"),
    }
}

async fn build_graph_delta_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
    Query(params): Query<BuildDeltaParams>,
) -> Response {
    match state
        .storage
        .get_build_graph_delta(&id, params.since_seq.unwrap_or(0))
        .await
    {
        Ok(page) => Json(page).into_response(),
        Err(error) => build_graph_error(&state, error, "delta"),
    }
}

async fn get_build_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
) -> impl IntoResponse {
    match state.storage.get_build(&id).await {
        Ok(Some(summary)) => Json(summary).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => {
            error!("Failed to get build {}: {}", id, e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn get_build_inputs_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
) -> impl IntoResponse {
    match state.storage.get_build_inputs(&id).await {
        Ok(Some(inputs)) => Json(inputs).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => {
            error!("Failed to read the inputs of build {}: {}", id, e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// The build's Bazel profile summarized for a Gantt chart: 404 when the
/// build announced no profile, 410 when the CAS no longer holds it.
async fn get_profile_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
) -> impl IntoResponse {
    let Some(cas_store) = &state.cas else {
        return StatusCode::NOT_IMPLEMENTED.into_response();
    };
    let tenant = state
        .storage
        .tenant_of(&id)
        .and_then(|tenant| Tenant::parse(&tenant))
        .unwrap_or_else(Tenant::shared);
    let cas = match cas_store.for_tenant(&tenant).await {
        Ok(cas) => cas,
        Err(e) => {
            error!("Failed to open CAS namespace for {}: {}", tenant, e);
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    match crate::profile::load(&state.storage, &cas, &id).await {
        Ok(ProfileLookup::Found(profile)) => Json(profile).into_response(),
        Ok(ProfileLookup::NotAnnounced) => StatusCode::NOT_FOUND.into_response(),
        Ok(ProfileLookup::Evicted) => StatusCode::GONE.into_response(),
        Ok(ProfileLookup::Unreadable(e)) => {
            error!("Failed to parse the profile of {}: {}", id, e);
            StatusCode::UNPROCESSABLE_ENTITY.into_response()
        }
        Err(e) => {
            error!("Failed to load the profile of {}: {}", id, e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// Query of `GET /api/builds/{id}/events`.
#[derive(Debug, Default, Deserialize)]
struct EventsQuery {
    /// Only the events worth reading: command, metadata, failures, finish.
    #[serde(default)]
    important: bool,
}

async fn get_events_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
    Query(query): Query<EventsQuery>,
) -> impl IntoResponse {
    json_or_500(state.storage.get_events(&id, query.important).await, || {
        format!("Failed to get events for {}", id)
    })
}

async fn get_action_timeline_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
) -> impl IntoResponse {
    json_or_500(state.storage.get_action_timeline(&id).await, || {
        format!("Failed to build action timeline for {}", id)
    })
}

async fn get_log_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
) -> impl IntoResponse {
    match state.storage.get_console(&id).await {
        Ok(text) => ([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], text).into_response(),
        Err(e) => {
            error!("Failed to get log for {}: {}", id, e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// A CAS blob referenced by build `{id}` as text; verifies that `{id}` is
/// visible to `caller`, that `{hash}/{size}` is referenced by an event of
/// `{id}`, and reads from `{id}`'s tenant CAS namespace.
async fn get_build_blob_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path((id, hash, size)): Path<(String, String, i64)>,
) -> impl IntoResponse {
    if !is_invocation_id(&id) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(tenant_name) = state.storage.tenant_of(&id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !caller.sees(&tenant_name) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(cas_store) = &state.cas else {
        return StatusCode::NOT_IMPLEMENTED.into_response();
    };
    let Ok(digest) = DigestInfo::new(&hash, size) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match state
        .storage
        .build_references_blob(&id, &digest.hash_to_string(), digest.size)
        .await
    {
        Ok(true) => {}
        Ok(false) => return StatusCode::NOT_FOUND.into_response(),
        Err(e) => {
            error!("Failed to check blob reference for {}: {}", id, e);
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    }
    let tenant = Tenant::parse(&tenant_name).unwrap_or_else(Tenant::shared);
    let cas = match cas_store.for_tenant(&tenant).await {
        Ok(cas) => cas,
        Err(e) => {
            error!("Failed to open CAS namespace for {}: {}", tenant, e);
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    match cas.read_stream(&digest, 0, None).await {
        Ok(Some(stream)) => (
            [
                (
                    header::CONTENT_TYPE,
                    "text/plain; charset=utf-8".to_string(),
                ),
                (header::CONTENT_LENGTH, digest.size.to_string()),
            ],
            axum::body::Body::from_stream(stream),
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => {
            error!("Failed to read blob {}/{} for {}: {}", hash, size, id, e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// A CAS blob as text; used for the stdout and stderr of failed actions.
async fn get_blob_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path((hash, size)): Path<(String, i64)>,
) -> impl IntoResponse {
    let Some(cas_store) = &state.cas else {
        return StatusCode::NOT_IMPLEMENTED.into_response();
    };
    let Ok(digest) = DigestInfo::new(&hash, size) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let tenant = match &caller {
        Membership::Of(tenants) if tenants.len() == 1 => tenants[0].clone(),
        Membership::Of(_) => return StatusCode::FORBIDDEN.into_response(),
        Membership::Unscoped | Membership::Operator => Tenant::shared(),
    };
    let cas = match cas_store.for_tenant(&tenant).await {
        Ok(cas) => cas,
        Err(e) => {
            error!("Failed to open CAS namespace for {}: {}", tenant, e);
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    match cas.read_stream(&digest, 0, None).await {
        Ok(Some(stream)) => (
            [
                (
                    header::CONTENT_TYPE,
                    "text/plain; charset=utf-8".to_string(),
                ),
                (header::CONTENT_LENGTH, digest.size.to_string()),
            ],
            axum::body::Body::from_stream(stream),
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => {
            error!("Failed to read blob {}/{}: {}", hash, size, e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// Digests one `POST /api/cas/urls` may ask for.
const MAX_BLOB_URLS: usize = 1000;

/// Largest blob `PUT /api/cas/blobs` takes: a warm image chunk is at most
/// 64 MiB before compression.
const MAX_BLOB_UPLOAD_BYTES: usize = 256 << 20;

/// Blobs `PUT /api/cas/blobs` holds in memory at once, across callers.
const PARALLEL_BLOB_UPLOADS: usize = 8;

/// How long a URL of `POST /api/cas/urls` stays valid.
const BLOB_URL_TTL: std::time::Duration = std::time::Duration::from_secs(900);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct BlobRef {
    hash: String,
    size_bytes: i64,
}

#[derive(Debug, Deserialize)]
struct BlobUrlsRequest {
    digests: Vec<BlobRef>,
}

#[derive(Debug, Serialize, Deserialize)]
struct BlobUrl {
    #[serde(flatten)]
    digest: BlobRef,
    /// `None` when the blob is not on S3.
    url: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct BlobUrls {
    expires_in_secs: u64,
    urls: Vec<BlobUrl>,
}

enum BlobStoreTarget {
    Shared(Arc<ObjectStoreBackend>),
    Tenant {
        remote: Arc<ObjectStoreBackend>,
        writer: SharedCasBackend,
    },
}

async fn resolve_blob_store(
    state: &BesApiState,
    caller: &Membership,
    principal: Option<&Principal>,
) -> Result<BlobStoreTarget, StatusCode> {
    if caller.sees_platform() {
        return state
            .blob_store
            .clone()
            .map(BlobStoreTarget::Shared)
            .ok_or(StatusCode::NOT_IMPLEMENTED);
    }
    let tenant = single_named_tenant(principal).ok_or(StatusCode::FORBIDDEN)?;
    if is_tenant_disabled(state, tenant) {
        return Err(StatusCode::FORBIDDEN);
    }
    let cas = state.cas.as_ref().ok_or(StatusCode::FORBIDDEN)?;
    let (remote, writer) = cas
        .public_blob_store_for_tenant(tenant)
        .await
        .ok_or(StatusCode::FORBIDDEN)?;
    Ok(BlobStoreTarget::Tenant { remote, writer })
}

/// URLs that read CAS blobs straight from S3, so a client downloading
/// gigabytes, such as a warm image, does not pull them through this server.
/// Platform callers resolve the shared bucket; single-tenant callers resolve
/// only their isolated public tenant prefix.
async fn blob_urls_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    principal: Option<axum::Extension<Principal>>,
    Json(request): Json<BlobUrlsRequest>,
) -> impl IntoResponse {
    let target = match resolve_blob_store(&state, &caller, principal.as_ref().map(|p| &p.0)).await {
        Ok(target) => target,
        Err(status) => return status.into_response(),
    };
    let store = match &target {
        BlobStoreTarget::Shared(store) => store,
        BlobStoreTarget::Tenant { remote, .. } => remote,
    };
    if request.digests.len() > MAX_BLOB_URLS {
        return (
            StatusCode::BAD_REQUEST,
            format!("at most {MAX_BLOB_URLS} digests per request"),
        )
            .into_response();
    }
    let Ok(digests) = request
        .digests
        .iter()
        .map(|d| DigestInfo::new(&d.hash, d.size_bytes))
        .collect::<Result<Vec<_>, _>>()
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let missing = match store.find_missing(&digests).await {
        Ok(missing) => missing,
        Err(e) => {
            error!("Failed to look up {} blobs on S3: {}", digests.len(), e);
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    let mut urls = Vec::with_capacity(digests.len());
    for (digest, requested) in digests.iter().zip(request.digests) {
        let url = if missing.contains(digest) {
            None
        } else {
            match store.signed_read_url(digest, BLOB_URL_TTL).await {
                Ok(url) => url,
                Err(e) => {
                    error!("Failed to sign a URL for {}: {}", requested.hash, e);
                    return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                }
            }
        };
        urls.push(BlobUrl {
            digest: requested,
            url,
        });
    }
    Json(BlobUrls {
        expires_in_secs: BLOB_URL_TTL.as_secs(),
        urls,
    })
    .into_response()
}

/// Stores a blob straight in the CAS tier on S3, without this server's disk,
/// once its bytes match its digest. Platform callers write to the shared
/// bucket; single-tenant non-readonly callers write exclusively to their
/// isolated public tenant prefix under its `max_cas_bytes` quota.
async fn put_blob_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    principal: Option<axum::Extension<Principal>>,
    Path((hash, size)): Path<(String, i64)>,
    body: axum::body::Body,
) -> impl IntoResponse {
    if is_readonly_caller(principal.as_ref().map(|p| &p.0)) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let target = match resolve_blob_store(&state, &caller, principal.as_ref().map(|p| &p.0)).await {
        Ok(target) => target,
        Err(status) => return status.into_response(),
    };
    let Ok(digest) = DigestInfo::new(&hash, size) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if usize::try_from(size)
        .ok()
        .is_none_or(|size| size > MAX_BLOB_UPLOAD_BYTES)
    {
        return (
            StatusCode::BAD_REQUEST,
            format!("blobs over {MAX_BLOB_UPLOAD_BYTES} bytes go over ByteStream"),
        )
            .into_response();
    }
    let Ok(_slot) = state.blob_uploads.acquire().await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let data = match axum::body::to_bytes(body, MAX_BLOB_UPLOAD_BYTES).await {
        Ok(data) => data,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let result = match target {
        BlobStoreTarget::Shared(store) => store.write(&digest, data).await,
        BlobStoreTarget::Tenant { writer, .. } => writer.write(&digest, data).await,
    };
    match result {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(
            e @ (rbe_storage::cas::CasError::InvalidDigest(_)
            | rbe_storage::cas::CasError::DigestMismatch { .. }),
        ) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
        Err(e @ rbe_storage::cas::CasError::QuotaExceeded { .. }) => {
            (StatusCode::PAYLOAD_TOO_LARGE, e.to_string()).into_response()
        }
        Err(e) => {
            error!("Failed to store {} on S3: {}", hash, e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn get_misses_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
) -> impl IntoResponse {
    json_or_500(state.storage.get_misses(&id).await, || {
        format!("Failed to get misses for {}", id)
    })
}

async fn get_build_targets_handler(
    State(state): State<Arc<BesApiState>>,
    InvocationPath(id): InvocationPath,
) -> impl IntoResponse {
    json_or_500(state.storage.get_build_targets(&id).await, || {
        format!("Failed to get targets for build {}", id)
    })
}

/// Query of `GET /api/targets` and `GET /api/tests`; `status` applies to
/// targets only.
#[derive(Debug, Deserialize)]
struct LabelsQuery {
    /// Page size; clamped to the server maximum.
    limit: Option<usize>,
    offset: Option<usize>,
    /// Case-insensitive substring of the label (or target kind).
    q: Option<String>,
    /// Latest status to keep: success, failure, cached or dependency.
    status: Option<TargetExecutionStatus>,
}

/// A listing of the per-label aggregates, flagged while a restarted replica
/// is still loading them: until then it shows only what ran since.
#[derive(Serialize)]
struct HistoryPage<T> {
    #[serde(flatten)]
    page: T,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    loading: bool,
}

fn history_page<T>(storage: &BesStorage, page: T) -> HistoryPage<T> {
    HistoryPage {
        page,
        loading: !storage.history_loaded(),
    }
}

async fn list_targets_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Query(query): Query<LabelsQuery>,
) -> impl IntoResponse {
    let page = state
        .storage
        .list_targets_page(
            query.limit.unwrap_or(DEFAULT_PAGE_SIZE),
            query.offset.unwrap_or(0),
            query.q.as_deref().unwrap_or(""),
            query.status,
            |tenant| caller.sees(tenant),
        )
        .await
        .map(|page| history_page(&state.storage, page));
    json_or_500(page, || "Failed to list targets".to_string())
}

/// Executions a history request answers when it names no `limit`.
const HISTORY_PAGE: usize = 200;
/// The most executions one history request answers.
const HISTORY_PAGE_MAX: usize = 1000;

/// `limit` and `offset` of a history request: a page of the newest records
/// first, as a label with thousands of executions over the retention made
/// one unbounded answer the browser gave up on.
#[derive(Debug, Deserialize)]
struct HistoryQuery {
    limit: Option<usize>,
    offset: Option<usize>,
}

impl HistoryQuery {
    fn limit(&self) -> usize {
        self.limit
            .unwrap_or(HISTORY_PAGE)
            .clamp(1, HISTORY_PAGE_MAX)
    }

    fn offset(&self) -> usize {
        self.offset.unwrap_or(0)
    }
}

async fn get_target_history_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path(label): Path<String>,
    Query(query): Query<HistoryQuery>,
) -> impl IntoResponse {
    let platform = caller.sees_platform();
    let page = state
        .storage
        .get_target_history_page(
            &label,
            query.limit(),
            query.offset(),
            move |tenant| caller.sees(tenant),
            platform,
        )
        .await;
    json_or_500(page, || {
        format!("Failed to get target history for {}", label)
    })
}

async fn list_tests_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Query(query): Query<LabelsQuery>,
) -> impl IntoResponse {
    let page = state
        .storage
        .list_tests_page(
            query.limit.unwrap_or(DEFAULT_PAGE_SIZE),
            query.offset.unwrap_or(0),
            query.q.as_deref().unwrap_or(""),
            |tenant| caller.sees(tenant),
        )
        .await
        .map(|page| history_page(&state.storage, page));
    json_or_500(page, || "Failed to list tests".to_string())
}

async fn get_test_history_handler(
    State(state): State<Arc<BesApiState>>,
    Caller(caller): Caller,
    Path(label): Path<String>,
    Query(query): Query<HistoryQuery>,
) -> impl IntoResponse {
    let platform = caller.sees_platform();
    let page = state
        .storage
        .get_test_history_page(
            &label,
            query.limit(),
            query.offset(),
            move |tenant| caller.sees(tenant),
            platform,
        )
        .await;
    json_or_500(page, || format!("Failed to get test history for {}", label))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::BuildStatusCounts;
    use axum::body::Body;
    use rbe_fleet::WorkerState;
    use std::time::Instant;
    use tower::ServiceExt;

    async fn api_with_workers(workers: Option<Arc<WorkerRegistry>>) -> Router {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let api = BesApi::new(storage, BesConfig::default());
        match workers {
            Some(workers) => api.with_workers(workers),
            None => api,
        }
        .router()
    }

    #[tokio::test]
    async fn github_webhook_rejects_bodies_over_one_mib() {
        let app = api_with_workers(None).await;
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/webhooks/github")
                    .body(Body::from(vec![b'x'; MAX_WEBHOOK_BODY_BYTES + 1]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn a_target_history_answers_a_bounded_page_of_its_newest_executions() {
        let temp = tempfile::TempDir::new().unwrap();
        let mut lines = String::new();
        for i in 0..1500 {
            let execution = serde_json::json!({
                "label": "//a:lib", "target_kind": "rust_library", "invocation_id": format!("inv-{i}"),
                "status": "success", "tags": [], "build_start_time": null, "build_end_time": null
            });
            lines.push_str(&execution.to_string());
            lines.push('\n');
        }
        std::fs::write(temp.path().join("targets.jsonl"), lines).unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        storage.warm_up().await.unwrap();
        storage.wait_label_index().await;
        let app = BesApi::new(storage, BesConfig::default()).router();
        let page = |query: &'static str| {
            let app = app.clone();
            async move {
                let response = app
                    .oneshot(
                        axum::http::Request::builder()
                            .uri(format!("/api/targets/%2F%2Fa%3Alib{query}"))
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                serde_json::from_slice::<serde_json::Value>(&body).unwrap()
            }
        };

        let default = page("").await;
        assert_eq!(default["total"], 1500);
        assert_eq!(default["items"].as_array().unwrap().len(), HISTORY_PAGE);
        assert_eq!(default["items"][0]["invocation_id"], "inv-1499");
        let capped = page("?limit=5000").await;
        assert_eq!(capped["items"].as_array().unwrap().len(), HISTORY_PAGE_MAX);
        let next = page("?limit=200&offset=200").await;
        assert_eq!(next["items"][0]["invocation_id"], "inv-1299");
    }

    fn registry_with_one_worker() -> Arc<WorkerRegistry> {
        let registry = Arc::new(WorkerRegistry::new());
        let (assignment_tx, _assignment_rx) = tokio::sync::mpsc::channel(1);
        registry.register(rbe_fleet::WorkerInfo {
            worker_id: "worker-1".to_string(),
            worker_type: "default".to_string(),
            labels: vec!["os=linux".to_string()],
            state: WorkerState::Idle,
            capacity: 1,
            running: vec![],
            last_heartbeat: Instant::now(),
            assignment_tx,
            tenant: None,
            pool: rbe_fleet::WorkerPool::default_pool(),
            memory_bytes: None,
        });
        registry
    }

    async fn get(router: Router, path: &str) -> axum::response::Response {
        router
            .oneshot(
                axum::http::Request::builder()
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    /// A CAS that only streams: reading a blob whole fails, as a blob
    /// handler that buffered it would.
    struct StreamOnly(ObjectStoreBackend);

    #[async_trait::async_trait]
    impl CasBackend for StreamOnly {
        async fn contains(&self, digest: &DigestInfo) -> rbe_storage::cas::CasResult<bool> {
            self.0.contains(digest).await
        }
        async fn read(&self, _: &DigestInfo) -> rbe_storage::cas::CasResult<Option<bytes::Bytes>> {
            Err(rbe_storage::cas::CasError::Storage(
                "read whole".to_string(),
            ))
        }
        async fn read_stream(
            &self,
            digest: &DigestInfo,
            offset: usize,
            limit: Option<usize>,
        ) -> rbe_storage::cas::CasResult<
            Option<futures::stream::BoxStream<'static, rbe_storage::cas::CasResult<bytes::Bytes>>>,
        > {
            self.0.read_stream(digest, offset, limit).await
        }
        async fn write(
            &self,
            digest: &DigestInfo,
            data: bytes::Bytes,
        ) -> rbe_storage::cas::CasResult<()> {
            self.0.write(digest, data).await
        }
        async fn write_stream(
            &self,
            digest: &DigestInfo,
            stream: futures::stream::BoxStream<'static, rbe_storage::cas::CasResult<bytes::Bytes>>,
        ) -> rbe_storage::cas::CasResult<()> {
            self.0.write_stream(digest, stream).await
        }
        async fn delete(&self, digest: &DigestInfo) -> rbe_storage::cas::CasResult<()> {
            self.0.delete(digest).await
        }
        async fn local_path(
            &self,
            digest: &DigestInfo,
        ) -> rbe_storage::cas::CasResult<Option<std::path::PathBuf>> {
            self.0.local_path(digest).await
        }
    }

    #[tokio::test]
    async fn a_blob_is_streamed_without_holding_it_whole() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let cas = StreamOnly(ObjectStoreBackend::new(
            Arc::new(object_store::memory::InMemory::new()),
            "",
        ));
        let log = bytes::Bytes::from(vec![b'x'; 3 << 20]);
        let digest = DigestInfo::from_bytes(&log);
        cas.write(&digest, log.clone()).await.unwrap();
        let router = BesApi::new(storage, BesConfig::default())
            .with_cas(Arc::new(cas))
            .router();

        let response = get(
            router.clone(),
            &format!("/api/blobs/{}/{}", digest.hash_to_string(), digest.size),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            digest.size.to_string().as_str()
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body, log);

        let missing = DigestInfo::from_bytes(b"not in the CAS");
        let response = get(
            router,
            &format!("/api/blobs/{}/{}", missing.hash_to_string(), missing.size),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn put_blob_stores_on_s3_only_the_bytes_of_its_digest() {
        let store = Arc::new(ObjectStoreBackend::new(
            Arc::new(object_store::memory::InMemory::new()),
            "prod/",
        ));
        let chunk = bytes::Bytes::from_static(b"a warm image chunk");
        let digest = DigestInfo::from_bytes(&chunk);
        let put = |path: String, body: bytes::Bytes| {
            axum::http::Request::builder()
                .method("PUT")
                .uri(path)
                .body(Body::from(body))
                .unwrap()
        };
        let path = format!("/api/cas/blobs/{}/{}", digest.hash_to_string(), digest.size);

        let router = api_with_workers(None).await;
        let response = router
            .oneshot(put(path.clone(), chunk.clone()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);

        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let router = BesApi::new(storage, BesConfig::default())
            .with_blob_store(store.clone())
            .router();
        let forged = bytes::Bytes::from_static(b"other bytes, same size");
        let response = router
            .clone()
            .oneshot(put(path.clone(), forged.slice(..chunk.len())))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!store.contains(&digest).await.unwrap());

        let oversized = format!(
            "/api/cas/blobs/{}/{}",
            digest.hash_to_string(),
            MAX_BLOB_UPLOAD_BYTES + 1
        );
        let response = router
            .clone()
            .oneshot(put(oversized, chunk.clone()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = router.oneshot(put(path, chunk.clone())).await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(store.read(&digest).await.unwrap(), Some(chunk));
    }

    #[tokio::test]
    async fn blob_urls_sign_the_blobs_on_s3_and_leave_out_the_rest() {
        let s3 = Arc::new(
            object_store::aws::AmazonS3Builder::new()
                .with_region("us-east-1")
                .with_bucket_name("bucket")
                .with_access_key_id("key")
                .with_secret_access_key("secret")
                .build()
                .unwrap(),
        );
        let store = Arc::new(
            ObjectStoreBackend::new(Arc::new(object_store::memory::InMemory::new()), "prod/")
                .with_signer(s3),
        );
        let stored = bytes::Bytes::from_static(b"stored chunk");
        let stored_digest = DigestInfo::from_bytes(&stored);
        store.write(&stored_digest, stored).await.unwrap();
        let absent = DigestInfo::from_bytes(b"absent chunk");
        let blob = |d: &DigestInfo| BlobRef {
            hash: d.hash_to_string(),
            size_bytes: d.size,
        };
        let request = |body: String| {
            axum::http::Request::builder()
                .method("POST")
                .uri("/api/cas/urls")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap()
        };
        let router = api_with_workers(None).await;
        let unsigned = router
            .clone()
            .oneshot(request(r#"{"digests": []}"#.to_string()))
            .await
            .unwrap();
        assert_eq!(unsigned.status(), StatusCode::NOT_IMPLEMENTED);

        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let router = BesApi::new(storage, BesConfig::default())
            .with_blob_store(store)
            .router();
        let body = serde_json::json!({"digests": [blob(&stored_digest), blob(&absent)]});
        let response = router
            .clone()
            .oneshot(request(body.to_string()))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let answer: BlobUrls = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(answer.expires_in_secs, 900);
        assert_eq!(answer.urls[0].digest, blob(&stored_digest));
        assert!(answer.urls[0]
            .url
            .as_deref()
            .unwrap()
            .contains(&format!("/prod/cas/{}?", stored_digest.hash_to_string())));
        assert_eq!(answer.urls[1].digest, blob(&absent));
        assert_eq!(answer.urls[1].url, None);

        let too_many = vec![blob(&absent); MAX_BLOB_URLS + 1];
        let response = router
            .oneshot(request(
                serde_json::json!({ "digests": too_many }).to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn a_producer_leases_a_profile_and_its_image_serves_the_job() {
        use crate::warm::{tests::record, JOB_NAME_KEY};
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        for i in 0..6 {
            record(
                &storage,
                &format!("lint-{i}"),
                &[(JOB_NAME_KEY, "quality:lint")],
                "/ob/lint",
                i,
            )
            .await;
        }
        let router = BesApi::new(storage, BesConfig::default()).router();
        let lease = |body: serde_json::Value| {
            axum::http::Request::builder()
                .method("POST")
                .uri("/api/warm-leases")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let json = |response: axum::response::Response| async move {
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
        };

        let nameless = router
            .clone()
            .oneshot(lease(serde_json::json!({})))
            .await
            .unwrap();
        assert_eq!(nameless.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let anonymous = router
            .clone()
            .oneshot(lease(serde_json::json!({"producer": ""})))
            .await
            .unwrap();
        assert_eq!(anonymous.status(), StatusCode::BAD_REQUEST);

        let first = router
            .clone()
            .oneshot(lease(
                serde_json::json!({"producer": "p0", "cache_dir": "/"}),
            ))
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let first = json(first).await;
        let id = first["profile"]["id"].as_str().unwrap().to_string();
        assert_eq!(
            first["profile"]["startup_options"][0],
            "--output_base=/ob/lint"
        );
        let elsewhere = json(
            router
                .clone()
                .oneshot(lease(serde_json::json!({"producer": "p1"})))
                .await
                .unwrap(),
        )
        .await;
        assert!(elsewhere["profile"].is_null(), "p0 holds the only profile");

        let none = get(router.clone(), "/api/warm-images?job=quality:lint").await;
        assert_eq!(none.status(), StatusCode::NOT_FOUND);
        let renewed = json(
            router
                .clone()
                .oneshot(lease(serde_json::json!({
                    "producer": "p0",
                    "current": id,
                    "published": {"image": "warm/lint", "commit": "abc", "generation": "7"},
                })))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(renewed["profile"]["id"], id.as_str());
        let image = get(
            router.clone(),
            "/api/warm-images?job=quality:lint&repo=https://git/acme",
        )
        .await;
        assert_eq!(image.status(), StatusCode::OK);
        let image = json(image).await;
        assert_eq!(image["image"], "warm/lint");
        assert_eq!(image["commit"], "abc");
        assert_eq!(image["profile"]["id"], id.as_str());
        let other = get(router, "/api/warm-images?job=quality:build").await;
        assert_eq!(other.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn builds_endpoint_filters_by_status() {
        use rbe_proto::build::bazel::build_event_stream::{build_event::Payload, BuildStarted};
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        storage
            .store_event(
                "running",
                rbe_proto::build::bazel::build_event_stream::BuildEvent {
                    payload: Some(Payload::Started(BuildStarted {
                        uuid: "running".to_string(),
                        command: "build".to_string(),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let router = BesApi::new(storage, BesConfig::default()).router();
        for (status, expected) in [("in_progress", 1), ("success", 0)] {
            let response = get(router.clone(), &format!("/api/builds?status={status}")).await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(page["total"], expected, "{status}");
            assert_eq!(page["status_counts"]["all"], 1, "{status}");
            assert_eq!(page["status_counts"]["in_progress"], 1, "{status}");
            assert_eq!(page["status_counts"]["success"], 0, "{status}");
            assert_eq!(page["status_counts"]["failure"], 0, "{status}");
            assert_eq!(page["status_counts"]["interrupted"], 0, "{status}");
        }
    }

    #[tokio::test]
    async fn builds_endpoint_decodes_job_filters_and_separates_multi_workspace_probes() {
        use rbe_proto::build::bazel::build_event_stream::{
            build_event::Payload, build_finished::ExitCode, BuildEvent, BuildFinished,
            BuildMetadata, BuildStarted,
        };

        struct Fixture<'a> {
            id: &'a str,
            tenant: &'a str,
            workspace: &'a str,
            command: &'a str,
            success: bool,
            probe: bool,
            job: &'a str,
        }

        async fn record(storage: &BesStorage, fixture: Fixture<'_>) {
            let Fixture {
                id,
                tenant,
                workspace,
                command,
                success,
                probe,
                job,
            } = fixture;
            storage
                .claim_tenant(id, &Tenant::parse(tenant).unwrap())
                .await
                .unwrap();
            storage
                .store_event(
                    id,
                    BuildEvent {
                        payload: Some(Payload::Started(BuildStarted {
                            uuid: id.to_string(),
                            command: command.to_string(),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let mut metadata = std::collections::HashMap::from([
                ("COMMIT_SHA".to_string(), "abc123".to_string()),
                ("JOB_NAME".to_string(), job.to_string()),
                ("GITHUB_RUN_ID".to_string(), "9001".to_string()),
                ("GITHUB_RUN_ATTEMPT".to_string(), "2".to_string()),
                ("GRAPH_WORKSPACE".to_string(), workspace.to_string()),
            ]);
            if probe {
                metadata.insert("FERRIS_PROBE".to_string(), "expect_failures".to_string());
            }
            storage
                .store_event(
                    id,
                    BuildEvent {
                        payload: Some(Payload::BuildMetadata(BuildMetadata { metadata })),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            storage
                .store_event(
                    id,
                    BuildEvent {
                        payload: Some(Payload::Finished(BuildFinished {
                            exit_code: Some(ExitCode {
                                code: if success { 0 } else { 1 },
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            storage
                .store_event(
                    id,
                    BuildEvent {
                        last_message: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }

        async fn get_for_tenant(router: Router, tenant: &str, path: &str) -> serde_json::Value {
            let response = router
                .oneshot(
                    axum::http::Request::builder()
                        .uri(path)
                        .extension(Principal {
                            role: Role::Client,
                            name: "static:test".to_string(),
                            membership: Membership::Of(vec![Tenant::parse(tenant).unwrap()]),
                            sandboxes: false,
                            readonly: false,
                            issuer: rbe_core::principal::IssuerKind::Primary,
                            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
                            native_ci: None,
                        })
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            serde_json::from_slice(&body).unwrap()
        }

        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        for fixture in [
            Fixture {
                id: "inv-probe",
                tenant: "gh-rules-thrift",
                workspace: "rules_thrift-e2e-fbthrift",
                command: "test",
                success: false,
                probe: true,
                job: "ferris (root)",
            },
            Fixture {
                id: "inv-success",
                tenant: "gh-rules-thrift",
                workspace: "rules_thrift",
                command: "test --norun_validations",
                success: true,
                probe: false,
                job: "ferris (root)",
            },
            Fixture {
                id: "inv-failure",
                tenant: "gh-rules-thrift",
                workspace: "rules_thrift-gazelle",
                command: "test",
                success: false,
                probe: false,
                job: "ferris (root)",
            },
            Fixture {
                id: "other-job",
                tenant: "gh-rules-thrift",
                workspace: "other-workspace",
                command: "test",
                success: true,
                probe: false,
                job: "other-job",
            },
            Fixture {
                id: "other-tenant",
                tenant: "gh-other",
                workspace: "other-workspace",
                command: "test",
                success: true,
                probe: false,
                job: "ferris (root)",
            },
        ] {
            record(&storage, fixture).await;
        }
        let router = BesApi::new(storage, BesConfig::default()).router();
        let filters =
            "tenant=gh-rules-thrift&job=ferris%20(root)&run_id=9001&attempt=2&commit=abc123";

        let probes = get_for_tenant(
            router.clone(),
            "gh-rules-thrift",
            &format!("/api/builds?{filters}&status=probe"),
        )
        .await;
        assert_eq!(probes["total"], 1);
        assert_eq!(probes["builds"][0]["invocation_id"], "inv-probe");
        assert_eq!(probes["builds"][0]["status"], "failure");
        assert_eq!(
            probes["builds"][0]["metadata"]["GRAPH_WORKSPACE"],
            "rules_thrift-e2e-fbthrift"
        );

        let failures = get_for_tenant(
            router.clone(),
            "gh-rules-thrift",
            &format!("/api/builds?{filters}&status=failure"),
        )
        .await;
        assert_eq!(failures["total"], 1);
        assert_eq!(failures["builds"][0]["invocation_id"], "inv-failure");

        let all = get_for_tenant(
            router.clone(),
            "gh-rules-thrift",
            &format!("/api/builds?{filters}"),
        )
        .await;
        assert_eq!(all["total"], 3);
        assert_eq!(all["status_counts"]["success"], 1);
        assert_eq!(all["status_counts"]["failure"], 1);
        assert_eq!(all["status_counts"]["probe"], 1);
        let mut workspaces: Vec<&str> = all["builds"]
            .as_array()
            .unwrap()
            .iter()
            .map(|build| build["metadata"]["GRAPH_WORKSPACE"].as_str().unwrap())
            .collect();
        workspaces.sort_unstable();
        assert_eq!(
            workspaces,
            vec![
                "rules_thrift",
                "rules_thrift-e2e-fbthrift",
                "rules_thrift-gazelle"
            ]
        );
        let success = all["builds"]
            .as_array()
            .unwrap()
            .iter()
            .find(|build| build["invocation_id"] == "inv-success")
            .unwrap();
        assert_eq!(success["command"], "test --norun_validations");

        let other_tenant = get_for_tenant(
            router,
            "gh-other",
            &format!("/api/builds?{filters}&status=probe"),
        )
        .await;
        assert_eq!(other_tenant["total"], 0);
    }

    #[tokio::test]
    async fn each_tenant_sees_only_its_builds_and_operators_the_platform() {
        use rbe_core::principal::Role;
        use rbe_core::tenant::Tenant;
        use rbe_proto::build::bazel::build_event_stream::{build_event::Payload, BuildStarted};
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let acme_build = "11111111-1111-1111-1111-111111111111";
        let globex_build = "22222222-2222-2222-2222-222222222222";
        for (id, tenant) in [(acme_build, "acme"), (globex_build, "globex")] {
            storage
                .claim_tenant(id, &Tenant::parse(tenant).unwrap())
                .await
                .unwrap();
            storage
                .store_event(
                    id,
                    rbe_proto::build::bazel::build_event_stream::BuildEvent {
                        payload: Some(Payload::Started(BuildStarted {
                            uuid: id.to_string(),
                            command: "build".to_string(),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        let router = BesApi::new(storage, BesConfig::default())
            .with_workers(registry_with_one_worker())
            .router();
        let call = |membership: Membership, path: String| {
            let router = router.clone();
            async move {
                let response = router
                    .oneshot(
                        axum::http::Request::builder()
                            .uri(path)
                            .extension(Principal {
                                role: Role::Client,
                                name: "static:test".to_string(),
                                membership,
                                sandboxes: false,
                                readonly: false,
                                issuer: rbe_core::principal::IssuerKind::Primary,
                                worker_pool: rbe_core::principal::WorkerPool::default_pool(),
                                native_ci: None,
                            })
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = response.status();
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (
                    status,
                    serde_json::from_slice::<serde_json::Value>(&body).ok(),
                )
            }
        };
        let acme = || Membership::Of(vec![Tenant::parse("acme").unwrap()]);

        let (status, page) = call(acme(), "/api/builds".into()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page.unwrap()["total"], 1);
        assert_eq!(
            call(acme(), format!("/api/builds/{acme_build}")).await.0,
            StatusCode::OK
        );
        assert_eq!(
            call(acme(), format!("/api/builds/{globex_build}")).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(acme(), format!("/api/builds/{globex_build}/log"))
                .await
                .0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(acme(), "/api/stats".into()).await.1.unwrap()["total_builds"],
            1
        );
        for platform in ["/api/workers", "/api/proxy/externals"] {
            assert_eq!(
                call(acme(), platform.into()).await.0,
                StatusCode::FORBIDDEN,
                "{platform}"
            );
        }

        assert_eq!(
            call(Membership::Operator, "/api/builds".into())
                .await
                .1
                .unwrap()["total"],
            2
        );
        assert_eq!(
            call(Membership::Operator, "/api/workers".into()).await.0,
            StatusCode::OK
        );
        assert_eq!(
            call(Membership::Unscoped, "/api/builds".into())
                .await
                .1
                .unwrap()["total"],
            0,
            "without a tenant, only the shared namespace"
        );
    }

    #[tokio::test]
    async fn target_and_test_listings_say_when_the_history_is_still_loading() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let router = BesApi::new(storage.clone(), BesConfig::default()).router();
        let loading = |path: &'static str| {
            let router = router.clone();
            async move {
                let response = get(router, path).await;
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
                page["loading"].as_bool().unwrap_or(false)
            }
        };
        assert!(loading("/api/targets").await);
        assert!(loading("/api/tests").await);
        storage.warm_up().await.unwrap();
        assert!(!loading("/api/targets").await);
        assert!(!loading("/api/tests").await);
    }

    #[tokio::test]
    async fn workers_endpoint_returns_the_registry_snapshot() {
        let router = api_with_workers(Some(registry_with_one_worker())).await;
        let response = get(router, "/api/workers").await;
        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let workers: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        assert_eq!(workers.len(), 1);
        assert_eq!(workers[0]["worker_id"], "worker-1");
        assert_eq!(workers[0]["state"], "idle");
    }

    #[tokio::test]
    async fn a_build_id_outside_the_data_directory_is_not_found() {
        for path in [
            "/api/builds/..%2F..%2Fetc/events",
            "/api/builds/%2Fetc%2Fpasswd/log",
            "/api/builds/by-label/targets",
        ] {
            let response = get(api_with_workers(None).await, path).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn workers_endpoint_without_a_registry_is_not_implemented() {
        let router = api_with_workers(None).await;
        let response = get(router, "/api/workers").await;
        assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
    }

    async fn api_with_proxy(cache: Option<Arc<PullThroughCache>>) -> (Router, tempfile::TempDir) {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let api = BesApi::new(storage, BesConfig::default());
        let router = match cache {
            Some(cache) => api.with_proxy(cache),
            None => api,
        }
        .router();
        (router, temp)
    }

    #[tokio::test]
    async fn externals_endpoint_lists_artifacts_with_download_counts() {
        let temp = tempfile::TempDir::new().unwrap();
        let config = rbe_proxy::ProxyConfig {
            dir: temp.path().to_path_buf(),
            ..Default::default()
        };
        let cache = PullThroughCache::new(config, Arc::new(rbe_metrics::Metrics::new()))
            .await
            .unwrap();

        let url = "https://github.com/example/tool/releases/download/v1/tool.tar.gz";
        let key = rbe_proxy::store::ProxyStore::cache_key(url);
        cache
            .index()
            .insert(
                key.clone(),
                Arc::new(rbe_proxy::BlobMeta {
                    url: url.to_string(),
                    size: 1024,
                    sha256_hex: "ab".repeat(32),
                    content_type: None,
                    etag: None,
                    fetched_at_unix: 1_700_000_000,
                    immutable: true,
                    downloads: 0,
                }),
            )
            .await;
        cache.index().record_download(&key);
        cache.index().record_download(&key);
        cache.index().record_download(&key);

        let (router, _temp) = api_with_proxy(Some(cache)).await;
        let response = get(router, "/api/proxy/externals").await;
        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(page["total"], 1);
        let externals = page["items"].as_array().unwrap();
        assert_eq!(externals.len(), 1);
        assert_eq!(externals[0]["url"], url);
        assert_eq!(externals[0]["downloads"], 3);
        assert_eq!(externals[0]["immutable"], true);
        assert_eq!(externals[0]["size"], 1024);
    }

    #[tokio::test]
    async fn externals_endpoint_without_a_proxy_is_not_implemented() {
        let (router, _temp) = api_with_proxy(None).await;
        let response = get(router, "/api/proxy/externals").await;
        assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
    }

    #[tokio::test]
    async fn externals_endpoint_paginates_and_filters_by_url() {
        let temp = tempfile::TempDir::new().unwrap();
        let config = rbe_proxy::ProxyConfig {
            dir: temp.path().to_path_buf(),
            ..Default::default()
        };
        let cache = PullThroughCache::new(config, Arc::new(rbe_metrics::Metrics::new()))
            .await
            .unwrap();

        for (i, url) in [
            "https://github.com/example/one/release.tar.gz",
            "https://registry.npmjs.org/left-pad/-/left-pad-1.0.0.tgz",
            "https://crates.io/api/v1/crates/serde/1.0.0/download",
        ]
        .into_iter()
        .enumerate()
        {
            let key = rbe_proxy::store::ProxyStore::cache_key(url);
            cache
                .index()
                .insert(
                    key,
                    Arc::new(rbe_proxy::BlobMeta {
                        url: url.to_string(),
                        size: 100 + i as u64,
                        sha256_hex: format!("{:064x}", i),
                        content_type: None,
                        etag: None,
                        fetched_at_unix: 1_700_000_000,
                        immutable: true,
                        downloads: 0,
                    }),
                )
                .await;
        }

        let (router, _temp) = api_with_proxy(Some(cache)).await;

        let response = get(router.clone(), "/api/proxy/externals?limit=2&offset=0").await;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(page["total"], 3);
        assert_eq!(page["items"].as_array().unwrap().len(), 2);

        let response = get(router.clone(), "/api/proxy/externals?q=npmjs").await;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(page["total"], 1);
        assert_eq!(
            page["items"][0]["url"],
            "https://registry.npmjs.org/left-pad/-/left-pad-1.0.0.tgz"
        );

        let response = get(router, "/api/proxy/externals?q=nothing-matches").await;
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let page: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(page["total"], 0);
        assert!(page["items"].as_array().unwrap().is_empty());
    }

    fn build_with_metadata(entries: &[(&str, &str)]) -> BuildListItem {
        BuildListItem {
            metadata: entries
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn build_filters_match_exact_metadata() {
        let build = build_with_metadata(&[
            ("BRANCH_NAME", "xangcastle/ci-webpack-strategy"),
            ("PR_NUMBER", "1705"),
            ("COMMIT_SHA", "abc123"),
        ]);

        assert!(matches_build_filters(
            &build,
            &BuildsQuery {
                branch: Some("xangcastle/ci-webpack-strategy".into()),
                pr: Some("1705".into()),
                commit: Some("abc123".into()),
                ..Default::default()
            }
        ));
        assert!(!matches_build_filters(
            &build,
            &BuildsQuery {
                branch: Some("main".into()),
                ..Default::default()
            }
        ));
        assert!(!matches_build_filters(
            &build,
            &BuildsQuery {
                branch: Some("xangcastle/ci-webpack-strategy".into()),
                pr: Some("1".into()),
                ..Default::default()
            }
        ));
        assert!(matches_build_filters(&build, &BuildsQuery::default()));
    }

    #[test]
    fn build_filters_match_job_run_attempt_and_separate_probes() {
        let build = build_with_metadata(&[
            ("JOB_NAME", "test-ubuntu-8.0.0"),
            ("GITHUB_RUN_ID", "9001"),
            ("GITHUB_RUN_ATTEMPT", "2"),
            ("FERRIS_PROBE", "expect_failures"),
        ]);
        for (json, expected) in [
            ("\"in_progress\"", BuildStatusFilter::InProgress),
            ("\"success\"", BuildStatusFilter::Success),
            ("\"failure\"", BuildStatusFilter::Failure),
            ("\"interrupted\"", BuildStatusFilter::Interrupted),
            ("\"probe\"", BuildStatusFilter::Probe),
        ] {
            assert_eq!(
                serde_json::from_str::<BuildStatusFilter>(json).unwrap(),
                expected
            );
        }
        let query = BuildsQuery {
            job: Some("test-ubuntu-8.0.0".into()),
            run_id: Some("9001".into()),
            attempt: Some("2".into()),
            ..Default::default()
        };
        assert!(matches_build_filters(&build, &query));
        assert!(!matches_build_filters(
            &build,
            &BuildsQuery {
                job: Some("another-job".into()),
                ..Default::default()
            }
        ));
        assert!(!matches_build_filters(
            &build,
            &BuildsQuery {
                run_id: Some("9002".into()),
                ..Default::default()
            }
        ));
        assert!(!matches_build_filters(
            &build,
            &BuildsQuery {
                attempt: Some("3".into()),
                ..Default::default()
            }
        ));

        let mut probe = build.clone();
        probe.status = BuildStatus::Failure;
        assert!(BuildStatusFilter::Probe.matches(&probe));
        assert!(!BuildStatusFilter::Failure.matches(&probe));
        let mut real_failure = build.clone();
        real_failure.status = BuildStatus::Failure;
        real_failure.metadata.remove("FERRIS_PROBE");
        assert!(BuildStatusFilter::Failure.matches(&real_failure));
        assert!(!BuildStatusFilter::Probe.matches(&real_failure));

        let mut counts = BuildStatusCounts::default();
        counts.record_build(probe.status, &probe.metadata);
        counts.record_build(real_failure.status, &real_failure.metadata);
        assert_eq!(counts.all, 2);
        assert_eq!(counts.probe, 1);
        assert_eq!(counts.failure, 1);
    }

    #[test]
    fn build_filters_reject_summaries_without_metadata() {
        let build = build_with_metadata(&[]);
        assert!(!matches_build_filters(
            &build,
            &BuildsQuery {
                branch: Some("main".into()),
                ..Default::default()
            }
        ));
        assert!(!matches_build_filters(
            &build,
            &BuildsQuery {
                pr: Some("1705".into()),
                ..Default::default()
            }
        ));
        assert!(!matches_build_filters(
            &build,
            &BuildsQuery {
                commit: Some("abc123".into()),
                ..Default::default()
            }
        ));
        assert!(matches_build_filters(&build, &BuildsQuery::default()));
    }

    #[tokio::test]
    async fn sandboxes_are_not_implemented_without_a_pod_template() {
        let router = api_with_workers(None).await;
        let listing = get(router.clone(), "/api/sandboxes").await;
        assert_eq!(listing.status(), StatusCode::NOT_IMPLEMENTED);
        let one = get(router, "/api/sandboxes/ferris-sandbox-abcde").await;
        assert_eq!(one.status(), StatusCode::NOT_IMPLEMENTED);
    }

    async fn api_with_sandboxes(dir: &std::path::Path, open: bool) -> (Router, Arc<Sandboxes>) {
        let (sandboxes, _) = rbe_sandbox_fake::sandboxes(dir, 8, open).await;
        let sandboxes = Arc::new(sandboxes);
        let storage = BesStorage::new(BesConfig {
            data_dir: dir.join("bes"),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let router = BesApi::new(storage, BesConfig::default())
            .with_sandboxes(sandboxes.clone())
            .router();
        (router, sandboxes)
    }

    async fn sandbox_ids_seen_by(router: Router, principal: Principal) -> Vec<String> {
        let mut request = axum::http::Request::builder()
            .uri("/api/sandboxes")
            .body(Body::empty())
            .unwrap();
        request.extensions_mut().insert(principal);
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let listed: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        listed
            .iter()
            .map(|s| s["owner"].as_str().unwrap().to_string())
            .collect()
    }

    #[tokio::test]
    async fn a_sandbox_caller_lists_its_own_sandboxes_and_an_operator_everyone_s() {
        let dir = tempfile::tempdir().unwrap();
        let (router, sandboxes) = api_with_sandboxes(dir.path(), false).await;
        let request = rbe_sandbox_fake::request("run-a");
        sandboxes
            .create(&request, "keycloak:alice", false, None)
            .await
            .unwrap();
        sandboxes
            .create(&request, "keycloak:bob", false, None)
            .await
            .unwrap();
        let caller = |name: &str, membership: Membership| Principal {
            role: rbe_core::principal::Role::Developer,
            name: name.to_string(),
            membership,
            sandboxes: true,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };

        let alice = sandbox_ids_seen_by(
            router.clone(),
            caller("keycloak:alice", Membership::Unscoped),
        )
        .await;
        assert_eq!(alice, vec!["keycloak:alice"]);
        let mut operator =
            sandbox_ids_seen_by(router, caller("keycloak:ops", Membership::Operator)).await;
        operator.sort();
        assert_eq!(operator, vec!["keycloak:alice", "keycloak:bob"]);
    }

    #[tokio::test]
    async fn an_invalid_run_id_is_refused_instead_of_listing_every_sandbox() {
        let dir = tempfile::tempdir().unwrap();
        let (router, _) = api_with_sandboxes(dir.path(), true).await;
        let refused = get(router.clone(), "/api/sandboxes?run_id=a%20b").await;
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
        let empty = get(router.clone(), "/api/sandboxes?run_id=").await;
        assert_eq!(empty.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            get(router, "/api/sandboxes?run_id=run-a").await.status(),
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn report_reads_retained_invocations_and_uses_price_gauges() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        for (id, started_at, duration_ms, status) in [
            (
                "11111111-1111-1111-1111-111111111111",
                "2026-11-01T01:00:00Z",
                60_000,
                BuildStatus::Success,
            ),
            (
                "22222222-2222-2222-2222-222222222222",
                "2026-11-01T02:00:00Z",
                120_000,
                BuildStatus::Failure,
            ),
        ] {
            let summary = crate::models::BuildSummary {
                invocation_id: id.to_string(),
                start_time: Some(started_at.to_string()),
                duration_ms,
                status,
                ..Default::default()
            };
            let path = storage.config().summary_path(id);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, serde_json::to_vec(&summary).unwrap()).unwrap();
            storage.import_invocation(id).await.unwrap();
        }
        let metrics = Arc::new(Metrics::new());
        metrics.set_spot_price("m7g.8xlarge", "us-east-1a", 0.25);
        let router = BesApi::new(storage, BesConfig::default())
            .with_metrics(metrics)
            .router();
        let post = |body: serde_json::Value| {
            let router = router.clone();
            async move {
                router
                    .oneshot(
                        axum::http::Request::builder()
                            .method("POST")
                            .uri("/api/report")
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(body.to_string()))
                            .unwrap(),
                    )
                    .await
                    .unwrap()
            }
        };
        let response = post(serde_json::json!({
            "start": "2026-11-01T00:00:00Z",
            "end": "2026-11-02T00:00:00Z",
            "node_groups": [{
                "nodegroup": "workers",
                "node_seconds": 3600.0,
                "cold_starts": 2,
                "instance_type": "m7g.8xlarge",
                "zone": "us-east-1a"
            }]
        }))
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(report["unit"], "bazel_invocation");
        assert_eq!(report["actual"]["source"], "bes");
        assert_eq!(report["actual"]["work_count"], 2);
        assert_eq!(report["actual"]["successful_minutes"], 1.0);
        assert_eq!(report["actual"]["total_minutes"], 3.0);
        assert_eq!(report["actual"]["cost_per_success_minute"], 0.25);
        assert_eq!(report["actual"]["node_hours_per_work_hour"], 20.0);
        assert_eq!(report["actual"]["cold_starts_per_month"], 60.0);
        assert_eq!(
            report["actual"]["node_groups"][0]["rate_source"],
            "spot_gauge"
        );

        let mixed = post(serde_json::json!({
            "start": "2026-11-01T00:00:00Z",
            "end": "2026-11-02T00:00:00Z",
            "node_groups": [],
            "baseline": {
                "unit": "forge_job",
                "start": "2026-10-01T00:00:00Z",
                "end": "2026-10-02T00:00:00Z",
                "records": [],
                "node_groups": []
            }
        }))
        .await;
        assert_eq!(mixed.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn report_enforces_tenant_scope_and_accounts_for_bad_records() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        for (id, tenant, started_at, status) in [
            (
                "11111111-1111-1111-1111-111111111111",
                "acme",
                Some("2026-11-01T01:00:00Z"),
                BuildStatus::Success,
            ),
            (
                "22222222-2222-2222-2222-222222222222",
                "globex",
                Some("2026-11-01T01:00:00Z"),
                BuildStatus::Success,
            ),
            (
                "33333333-3333-3333-3333-333333333333",
                "acme",
                Some("2026-11-01T02:00:00Z"),
                BuildStatus::InProgress,
            ),
            (
                "44444444-4444-4444-4444-444444444444",
                "acme",
                Some("not-a-date"),
                BuildStatus::Success,
            ),
            (
                "55555555-5555-5555-5555-555555555555",
                "acme",
                None,
                BuildStatus::Success,
            ),
        ] {
            let summary = crate::models::BuildSummary {
                invocation_id: id.to_string(),
                start_time: started_at.map(str::to_string),
                duration_ms: 60_000,
                status,
                tenant: tenant.to_string(),
                ..Default::default()
            };
            let path = storage.config().summary_path(id);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, serde_json::to_vec(&summary).unwrap()).unwrap();
            storage.import_invocation(id).await.unwrap();
        }
        let router = BesApi::new(storage, BesConfig::default()).router();
        let mut request = axum::http::Request::builder()
            .method("POST")
            .uri("/api/report")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::json!({
                    "start": "2026-11-01T00:00:00Z",
                    "end": "2026-11-02T00:00:00Z",
                    "node_groups": [{
                        "nodegroup": "workers",
                        "node_seconds": 3600.0,
                        "cold_starts": 0,
                        "hourly_rate": 0.5
                    }]
                })
                .to_string(),
            ))
            .unwrap();
        request.extensions_mut().insert(Principal {
            role: rbe_core::principal::Role::Developer,
            name: "acme-user".to_string(),
            membership: Membership::Of(vec![rbe_core::tenant::Tenant::parse("acme").unwrap()]),
            sandboxes: false,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        });
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(report["actual"]["work_count"], 1);
        assert_eq!(report["actual"]["successful_minutes"], 1.0);
        assert_eq!(report["actual"]["in_progress_count"], 1);
        assert_eq!(report["actual"]["skipped_records"]["invalid_start_time"], 2);
        assert_eq!(report["actual"]["skipped_records"]["total"], 2);
        assert_eq!(report["actual"]["work_scope"], "tenants:acme");
        assert_eq!(
            report["actual"]["node_scope"],
            "caller_provided_node_groups_not_tenant_allocated"
        );
        assert_eq!(report["actual"]["cost_per_success_minute"], 0.5);
    }

    #[tokio::test]
    async fn report_collects_node_usage_from_prometheus_when_groups_are_empty() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let id = "11111111-1111-1111-1111-111111111111";
        let summary = crate::models::BuildSummary {
            invocation_id: id.to_string(),
            start_time: Some("2026-11-01T01:00:00Z".to_string()),
            duration_ms: 60_000,
            status: BuildStatus::Success,
            ..Default::default()
        };
        let path = storage.config().summary_path(id);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, serde_json::to_vec(&summary).unwrap()).unwrap();
        storage.import_invocation(id).await.unwrap();

        let handler = |axum::extract::Query(params): axum::extract::Query<
            std::collections::HashMap<String, String>,
        >| async move {
            let query = params["query"].as_str();
            let result = if query.contains("node_seconds_total") {
                serde_json::json!([{"metric":{"nodegroup":"workers"},"value":[0,"3600"]}])
            } else if query.contains("cold_starts_total") {
                serde_json::json!([{"metric":{"nodegroup":"workers"},"value":[0,"2"]}])
            } else {
                serde_json::json!([{"metric":{"nodegroup":"workers","instance_type":"m7g.8xlarge"},"value":[0,"1"]}])
            };
            Json(serde_json::json!({
                "status": "success",
                "data": {"resultType": "vector", "result": result}
            }))
        };
        let app = Router::new().route("/api/v1/query", axum::routing::get(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let metrics = Arc::new(Metrics::new());
        metrics.set_spot_price("m7g.8xlarge", "us-east-1a", 0.25);
        let router = BesApi::new(storage, BesConfig::default())
            .with_metrics(metrics)
            .with_prometheus(Some(PrometheusClient::new(&format!("http://{address}"))))
            .router();
        let response = router
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/report")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "start": "2026-11-01T00:00:00Z",
                            "end": "2026-11-02T00:00:00Z",
                            "node_groups": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(report["actual"]["work_count"], 1);
        assert_eq!(report["actual"]["cost_per_success_minute"], 0.25);
        assert_eq!(report["actual"]["cold_starts_per_month"], 60.0);
        assert_eq!(
            report["actual"]["node_scope"],
            "prometheus_node_groups_not_tenant_allocated"
        );
        assert_eq!(
            report["actual"]["node_groups"][0]["rate_source"],
            "spot_gauge"
        );
    }

    #[tokio::test]
    async fn report_does_not_query_prometheus_for_tenant_scoped_callers() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let id = "11111111-1111-1111-1111-111111111111";
        let summary = crate::models::BuildSummary {
            invocation_id: id.to_string(),
            start_time: Some("2026-11-01T01:00:00Z".to_string()),
            duration_ms: 60_000,
            status: BuildStatus::Success,
            tenant: "acme".to_string(),
            ..Default::default()
        };
        let path = storage.config().summary_path(id);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, serde_json::to_vec(&summary).unwrap()).unwrap();
        storage.import_invocation(id).await.unwrap();

        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_for_handler = hits.clone();
        let handler = move || {
            let hits = hits_for_handler.clone();
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        let app = Router::new().route("/api/v1/query", axum::routing::get(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let router = BesApi::new(storage, BesConfig::default())
            .with_prometheus(Some(PrometheusClient::new(&format!("http://{address}"))))
            .router();
        let mut request = axum::http::Request::builder()
            .method("POST")
            .uri("/api/report")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                serde_json::json!({
                    "start": "2026-11-01T00:00:00Z",
                    "end": "2026-11-02T00:00:00Z",
                    "node_groups": []
                })
                .to_string(),
            ))
            .unwrap();
        request.extensions_mut().insert(Principal {
            role: rbe_core::principal::Role::Developer,
            name: "acme-user".to_string(),
            membership: Membership::Of(vec![rbe_core::tenant::Tenant::parse("acme").unwrap()]),
            sandboxes: false,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        });
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(report["actual"]["work_count"], 1);
        assert_eq!(report["actual"]["work_scope"], "tenants:acme");
        assert_eq!(
            report["actual"]["node_scope"],
            "fleet_prometheus_requires_operator"
        );
        assert_eq!(report["actual"]["node_groups"], serde_json::json!([]));
        assert!(report["actual"]["cost_dollars"].is_null());
    }

    #[tokio::test]
    async fn report_keeps_unpriced_prometheus_groups_and_applies_configured_rates() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let id = "11111111-1111-1111-1111-111111111111";
        let summary = crate::models::BuildSummary {
            invocation_id: id.to_string(),
            start_time: Some("2026-11-01T01:00:00Z".to_string()),
            duration_ms: 60_000,
            status: BuildStatus::Success,
            ..Default::default()
        };
        let path = storage.config().summary_path(id);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, serde_json::to_vec(&summary).unwrap()).unwrap();
        storage.import_invocation(id).await.unwrap();

        let handler = |axum::extract::Query(params): axum::extract::Query<
            std::collections::HashMap<String, String>,
        >| async move {
            let query = params["query"].as_str();
            let result = if query.contains("node_seconds_total") {
                serde_json::json!([{"metric":{"nodegroup":"ci-runners"},"value":[0,"3600"]}])
            } else if query.contains("cold_starts_total") {
                serde_json::json!([{"metric":{"nodegroup":"ci-runners"},"value":[0,"2"]}])
            } else {
                serde_json::json!([
                    {"metric":{"nodegroup":"ci-runners","instance_type":"m7g.8xlarge"},"value":[0,"1"]},
                    {"metric":{"nodegroup":"ci-runners","instance_type":"x2gd.4xlarge"},"value":[0,"1"]}
                ])
            };
            Json(serde_json::json!({
                "status": "success",
                "data": {"resultType": "vector", "result": result}
            }))
        };
        let app = Router::new().route("/api/v1/query", axum::routing::get(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let payload = serde_json::json!({
            "start": "2026-11-01T00:00:00Z",
            "end": "2026-11-02T00:00:00Z",
            "node_groups": []
        })
        .to_string();

        let unpriced_router = BesApi::new(storage.clone(), BesConfig::default())
            .with_prometheus(Some(PrometheusClient::new(&format!("http://{address}"))))
            .router();
        let response = unpriced_router
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/report")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(report["actual"]["node_hours"], 1.0);
        assert_eq!(report["actual"]["cold_starts_per_month"], 60.0);
        assert!(report["actual"]["cost_dollars"].is_null());
        assert!(report["actual"]["cost_per_success_minute"].is_null());
        assert_eq!(
            report["actual"]["node_groups"][0]["rate_source"],
            "unpriced"
        );
        assert!(report["actual"]["node_groups"][0]["cost_dollars"].is_null());

        let priced_router = BesApi::new(storage, BesConfig::default())
            .with_prometheus(Some(PrometheusClient::new(&format!("http://{address}"))))
            .with_node_hourly_rates(BTreeMap::from([("ci-runners".to_string(), 0.25)]))
            .with_node_ondemand_hourly_rates(BTreeMap::from([("ci-runners".to_string(), 0.75)]))
            .router();
        let response = priced_router
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/report")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let report: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(report["actual"]["cost_dollars"], 0.25);
        assert_eq!(report["actual"]["cost_per_success_minute"], 0.25);
        assert_eq!(
            report["actual"]["node_groups"][0]["rate_source"],
            "configured"
        );
        assert_eq!(
            report["actual"]["savings"]["spot_vs_ondemand"]["savings_dollars"],
            0.5
        );
        assert_eq!(
            report["actual"]["savings"]["spot_vs_ondemand"]["covered_node_hours"],
            1.0
        );
    }

    #[tokio::test]
    async fn report_returns_502_on_prometheus_error_and_400_on_bad_window() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let app = Router::new().route(
            "/api/v1/query",
            axum::routing::get(|| async {
                Json(serde_json::json!({
                    "status": "error",
                    "errorType": "execution",
                    "error": "backend down"
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let router = BesApi::new(storage, BesConfig::default())
            .with_prometheus(Some(PrometheusClient::new(&format!("http://{address}"))))
            .router();

        let bad_window = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/report")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "start": "2026-11-02T00:00:00Z",
                            "end": "2026-11-01T00:00:00Z",
                            "node_groups": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_window.status(), StatusCode::BAD_REQUEST);

        let upstream = router
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/report")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::json!({
                            "start": "2026-11-01T00:00:00Z",
                            "end": "2026-11-02T00:00:00Z",
                            "node_groups": []
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(upstream.status(), StatusCode::BAD_GATEWAY);
    }

    #[tokio::test]
    async fn sandbox_log_supports_offset_pending_and_follow_streaming() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let (sandboxes, pods) = rbe_sandbox_fake::sandboxes(temp.path(), 4, false).await;
        let created = sandboxes
            .create(
                &rbe_sandbox_fake::request("run-log"),
                "keycloak:alice",
                false,
                None,
            )
            .await
            .unwrap();
        let router = BesApi::new(storage, BesConfig::default())
            .with_sandboxes(Arc::new(sandboxes))
            .router();

        let alice = || Principal {
            role: rbe_core::principal::Role::Developer,
            name: "keycloak:alice".to_string(),
            membership: Membership::Unscoped,
            sandboxes: true,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };
        let bob = || Principal {
            role: rbe_core::principal::Role::Developer,
            name: "keycloak:bob".to_string(),
            membership: Membership::Unscoped,
            sandboxes: true,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };

        let request = |uri: String, principal: Principal| {
            let mut req = axum::http::Request::builder()
                .method("GET")
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(principal);
            req
        };

        {
            let mut all = pods.0.lock().unwrap();
            all[0]["status"] = serde_json::json!({"phase": "Pending"});
        }

        let pending_snapshot = router
            .clone()
            .oneshot(request(
                format!("/api/sandboxes/{}/log", created.id),
                alice(),
            ))
            .await
            .unwrap();
        assert_eq!(pending_snapshot.status(), StatusCode::OK);
        assert_eq!(
            pending_snapshot
                .headers()
                .get("x-log-offset")
                .and_then(|v| v.to_str().ok()),
            Some("0")
        );
        assert_eq!(
            pending_snapshot
                .headers()
                .get("x-log-truncated")
                .and_then(|v| v.to_str().ok()),
            Some("false")
        );
        assert_eq!(
            pending_snapshot
                .headers()
                .get("x-sandbox-state")
                .and_then(|v| v.to_str().ok()),
            Some("pending")
        );
        let body = axum::body::to_bytes(pending_snapshot.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(body.is_empty());

        let pending_follow = router
            .clone()
            .oneshot(request(
                format!("/api/sandboxes/{}/log?follow=true", created.id),
                alice(),
            ))
            .await
            .unwrap();
        assert_eq!(pending_follow.status(), StatusCode::CONFLICT);
        assert_eq!(
            pending_follow
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("2")
        );
        let conflict: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(pending_follow.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(conflict["state"], "pending");

        let bad_combo = router
            .clone()
            .oneshot(request(
                format!("/api/sandboxes/{}/log?follow=true&offset=5", created.id),
                alice(),
            ))
            .await
            .unwrap();
        assert_eq!(bad_combo.status(), StatusCode::BAD_REQUEST);

        let bad_since = router
            .clone()
            .oneshot(request(
                format!(
                    "/api/sandboxes/{}/log?since_time=2026-12-08T00:00:00Z",
                    created.id
                ),
                alice(),
            ))
            .await
            .unwrap();
        assert_eq!(bad_since.status(), StatusCode::BAD_REQUEST);

        {
            let mut all = pods.0.lock().unwrap();
            all[0]["status"] = serde_json::json!({
                "phase": "Running",
                "containerStatuses": [{"state": {"running": {"startedAt": "2026-12-08T10:00:00Z"}}}]
            });
        }

        let foreign_follow = router
            .clone()
            .oneshot(request(
                format!("/api/sandboxes/{}/log?follow=true", created.id),
                bob(),
            ))
            .await
            .unwrap();
        assert_eq!(foreign_follow.status(), StatusCode::NOT_FOUND);

        let expected = format!("log of {}", created.id);
        let incremental = router
            .clone()
            .oneshot(request(
                format!("/api/sandboxes/{}/log?offset=7", created.id),
                alice(),
            ))
            .await
            .unwrap();
        assert_eq!(incremental.status(), StatusCode::OK);
        assert_eq!(
            incremental
                .headers()
                .get("x-log-offset")
                .and_then(|v| v.to_str().ok()),
            Some(expected.len().to_string().as_str())
        );
        assert_eq!(
            incremental
                .headers()
                .get("x-log-truncated")
                .and_then(|v| v.to_str().ok()),
            Some("false")
        );
        let body = axum::body::to_bytes(incremental.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], &expected.as_bytes()[7..]);

        let past_end = router
            .clone()
            .oneshot(request(
                format!("/api/sandboxes/{}/log?offset=999", created.id),
                alice(),
            ))
            .await
            .unwrap();
        assert_eq!(past_end.status(), StatusCode::OK);
        assert_eq!(
            past_end
                .headers()
                .get("x-log-truncated")
                .and_then(|v| v.to_str().ok()),
            Some("true")
        );
        let body = axum::body::to_bytes(past_end.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(body.is_empty());

        let followed = router
            .oneshot(request(
                format!("/api/sandboxes/{}/log?follow=true", created.id),
                alice(),
            ))
            .await
            .unwrap();
        assert_eq!(followed.status(), StatusCode::OK);
        assert_eq!(
            followed
                .headers()
                .get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-cache")
        );
        let body = axum::body::to_bytes(followed.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], expected.as_bytes());
    }

    #[tokio::test]
    async fn create_sandbox_injects_soft_warm_affinity_respecting_tenancy() {
        use crate::warm::{tests::record, JOB_NAME_KEY};
        use rbe_core::tenant::Tenant;

        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().join("bes"),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let acme = Tenant::parse("acme").unwrap();
        let globex = Tenant::parse("globex").unwrap();
        for i in 0..6 {
            let id = format!("acme-lint-{i}");
            storage.claim_tenant(&id, &acme).await.unwrap();
            record(
                &storage,
                &id,
                &[(JOB_NAME_KEY, "quality:lint")],
                "/ob/lint",
                i,
            )
            .await;
        }
        let leases = Arc::new(WarmLeases::default());
        let profiles = leases.profiles(&storage).await.unwrap();
        let acme_profile = profiles
            .profiles
            .iter()
            .find(|p| p.tenant == "acme")
            .expect("acme warm profile")
            .clone();
        let published_image = "warm/acme-lint/7";
        leases.restore_for_tenant(
            &acme_profile.tenant,
            &acme_profile.id,
            crate::lease::Published {
                image: published_image.to_string(),
                commit: "abc123".to_string(),
                generation: "7".to_string(),
                round: None,
            },
            chrono::Utc::now(),
        );

        let (sandboxes, pods) = rbe_sandbox_fake::sandboxes(temp.path(), 8, false).await;
        let router = BesApi::new(storage, BesConfig::default())
            .with_leases(leases)
            .with_sandboxes(Arc::new(sandboxes))
            .router();

        let post_sandbox = |principal: Principal, payload: serde_json::Value| {
            let router = router.clone();
            async move {
                let mut req = axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/sandboxes")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap();
                req.extensions_mut().insert(principal);
                router.oneshot(req).await.unwrap()
            }
        };
        let principal = |name: &str, tenant: Tenant| Principal {
            role: rbe_core::principal::Role::Developer,
            name: name.to_string(),
            membership: Membership::Of(vec![tenant]),
            sandboxes: true,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };

        let acme_direct = post_sandbox(
            principal("keycloak:acme-ci", acme.clone()),
            serde_json::json!({
                "job": "quality:lint",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-acme-direct",
                "command": ["bazel", "test", "//..."]
            }),
        )
        .await;
        assert_eq!(acme_direct.status(), StatusCode::CREATED);

        let acme_fallback = post_sandbox(
            principal("keycloak:acme-ci", acme.clone()),
            serde_json::json!({
                "job": "quality:other",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-acme-fallback",
                "command": ["bazel", "test", "//..."]
            }),
        )
        .await;
        assert_eq!(acme_fallback.status(), StatusCode::CREATED);

        let globex_isolated = post_sandbox(
            principal("keycloak:globex-ci", globex),
            serde_json::json!({
                "job": "quality:lint",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-globex",
                "command": ["bazel", "test", "//..."]
            }),
        )
        .await;
        assert_eq!(globex_isolated.status(), StatusCode::CREATED);

        let acme_no_image = post_sandbox(
            principal("keycloak:acme-ci", acme),
            serde_json::json!({
                "job": "quality:lint",
                "repo": "https://git/unwarmed",
                "ref": "main",
                "run_id": "run-acme-cold",
                "command": ["bazel", "test", "//..."]
            }),
        )
        .await;
        assert_eq!(acme_no_image.status(), StatusCode::CREATED);

        let expected_label = warm_image_label(published_image);
        let expected_affinity = serde_json::json!({
            "nodeAffinity": {
                "preferredDuringSchedulingIgnoredDuringExecution": [{
                    "weight": 100,
                    "preference": {
                        "matchExpressions": [{
                            "key": expected_label,
                            "operator": "In",
                            "values": ["1"]
                        }]
                    }
                }]
            }
        });
        let stored = pods.0.lock().unwrap();
        let pod_for_run = |run_id: &str| {
            stored
                .iter()
                .find(|p| p["metadata"]["labels"]["ferrisrbe.dev/run"] == run_id)
                .unwrap()
        };
        assert_eq!(
            pod_for_run("run-acme-direct")["spec"]["affinity"],
            expected_affinity
        );
        assert_eq!(
            pod_for_run("run-acme-fallback")["spec"]["affinity"],
            expected_affinity
        );
        assert!(pod_for_run("run-globex")["spec"].get("affinity").is_none());
        assert!(pod_for_run("run-acme-cold")["spec"]
            .get("affinity")
            .is_none());
    }

    #[tokio::test]
    async fn sandbox_pools_enforce_mode_acl_bounds_and_listing_filter() {
        use rbe_sandbox::sandbox::SandboxPool;

        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().join("bes"),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let pools = BTreeMap::from([
            (
                "default".to_string(),
                SandboxPool {
                    node_selector: BTreeMap::from([(
                        "workload".to_string(),
                        "ci-ephemeral".to_string(),
                    )]),
                    tolerations: vec!["ci-ephemeral".to_string()],
                    labels: BTreeMap::from([("app".to_string(), "ci-run".to_string())]),
                    cpu_request: Some("2".to_string()),
                    cpu_limit: Some("4".to_string()),
                    memory_request: Some("4Gi".to_string()),
                    memory_limit: Some("8Gi".to_string()),
                    allowed_owners: Vec::new(),
                    ..Default::default()
                },
            ),
            (
                "protected".to_string(),
                SandboxPool {
                    node_selector: BTreeMap::from([(
                        "workload".to_string(),
                        "ci-protected".to_string(),
                    )]),
                    tolerations: vec!["ci-protected".to_string()],
                    labels: BTreeMap::new(),
                    cpu_request: Some("4".to_string()),
                    cpu_limit: Some("8".to_string()),
                    memory_request: Some("8Gi".to_string()),
                    memory_limit: Some("16Gi".to_string()),
                    allowed_owners: vec!["keycloak:release-bot".to_string()],
                    ..Default::default()
                },
            ),
        ]);
        let (sandboxes, pods) =
            rbe_sandbox_fake::sandboxes_with_pools(temp.path(), 8, false, pools).await;
        let router = BesApi::new(storage, BesConfig::default())
            .with_sandboxes(Arc::new(sandboxes))
            .router();

        let post = |principal: Principal, payload: serde_json::Value| {
            let router = router.clone();
            async move {
                let mut req = axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/sandboxes")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap();
                req.extensions_mut().insert(principal);
                router.oneshot(req).await.unwrap()
            }
        };
        let list = |principal: Principal, uri: &str| {
            let router = router.clone();
            let uri = uri.to_string();
            async move {
                let mut req = axum::http::Request::builder()
                    .method("GET")
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap();
                req.extensions_mut().insert(principal);
                router.oneshot(req).await.unwrap()
            }
        };
        let principal = |name: &str, membership: Membership| Principal {
            role: rbe_core::principal::Role::Developer,
            name: name.to_string(),
            membership,
            sandboxes: true,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };
        let dev = || principal("keycloak:dev", Membership::Unscoped);
        let release_bot = || principal("keycloak:release-bot", Membership::Unscoped);
        let ops = || principal("keycloak:ops", Membership::Operator);

        let agent_with_pool = post(
            dev(),
            serde_json::json!({
                "job": "quality:build",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "agent-pool",
                "pool": "default"
            }),
        )
        .await;
        assert_eq!(agent_with_pool.status(), StatusCode::BAD_REQUEST);

        let agent_with_resources = post(
            dev(),
            serde_json::json!({
                "job": "quality:build",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "agent-res",
                "resources": {"cpu": "2"}
            }),
        )
        .await;
        assert_eq!(agent_with_resources.status(), StatusCode::BAD_REQUEST);

        let forbidden_pool = post(
            dev(),
            serde_json::json!({
                "job": "deploy:prod",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-forbid",
                "command": ["bazel", "run"],
                "pool": "protected"
            }),
        )
        .await;
        assert_eq!(forbidden_pool.status(), StatusCode::FORBIDDEN);

        let over_limit = post(
            dev(),
            serde_json::json!({
                "job": "quality:build",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-over",
                "command": ["bazel", "build"],
                "resources": {"cpu": "5"}
            }),
        )
        .await;
        assert_eq!(over_limit.status(), StatusCode::BAD_REQUEST);

        let default_run = post(
            dev(),
            serde_json::json!({
                "job": "quality:build",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-default",
                "command": ["bazel", "build"],
                "resources": {"cpu": "3", "memory": "6Gi"}
            }),
        )
        .await;
        assert_eq!(default_run.status(), StatusCode::CREATED);
        let default_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(default_run.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(default_json["pool"], "default");

        let protected_run = post(
            release_bot(),
            serde_json::json!({
                "job": "deploy:prod",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-protected",
                "command": ["bazel", "run"],
                "pool": "protected"
            }),
        )
        .await;
        assert_eq!(protected_run.status(), StatusCode::CREATED);
        let protected_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(protected_run.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(protected_json["pool"], "protected");

        let ops_protected = post(
            ops(),
            serde_json::json!({
                "job": "deploy:prod",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-ops",
                "command": ["bazel", "run"],
                "pool": "protected"
            }),
        )
        .await;
        assert_eq!(ops_protected.status(), StatusCode::CREATED);

        {
            let stored = pods.0.lock().unwrap();
            let pod = stored
                .iter()
                .find(|p| p["metadata"]["labels"]["ferrisrbe.dev/run"] == "run-default")
                .unwrap();
            assert_eq!(
                pod["spec"]["containers"][0]["resources"],
                serde_json::json!({
                    "requests": {"cpu": "3", "memory": "6Gi"},
                    "limits": {"cpu": "4", "memory": "8Gi"}
                })
            );
        }

        let bad_pool_filter = list(ops(), "/api/sandboxes?pool=bad%20pool").await;
        assert_eq!(bad_pool_filter.status(), StatusCode::BAD_REQUEST);

        let only_protected = list(ops(), "/api/sandboxes?pool=protected").await;
        assert_eq!(only_protected.status(), StatusCode::OK);
        let listed: Vec<serde_json::Value> = serde_json::from_slice(
            &axum::body::to_bytes(only_protected.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(listed.len(), 2);
        assert!(listed.iter().all(|s| s["pool"] == "protected"));
    }

    #[tokio::test]
    async fn create_sandbox_materializes_env_and_ephemeral_secrets_and_blocks_reserved() {
        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().join("bes"),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let (sandboxes, pods) = rbe_sandbox_fake::sandboxes(temp.path(), 8, false).await;
        let router = BesApi::new(storage, BesConfig::default())
            .with_sandboxes(Arc::new(sandboxes))
            .router();
        let principal = || Principal {
            role: rbe_core::principal::Role::Developer,
            name: "keycloak:ci".to_string(),
            membership: Membership::Unscoped,
            sandboxes: true,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };
        let post = |payload: serde_json::Value| {
            let router = router.clone();
            async move {
                let mut req = axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/sandboxes")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap();
                req.extensions_mut().insert(principal());
                router.oneshot(req).await.unwrap()
            }
        };

        let reserved = post(serde_json::json!({
            "job": "quality:test",
            "repo": "https://git/acme",
            "ref": "main",
            "run_id": "run-reserved",
            "command": ["bazel", "test"],
            "secrets": {"GIT_SSH_COMMAND": "evil"}
        }))
        .await;
        assert_eq!(reserved.status(), StatusCode::BAD_REQUEST);

        let collision = post(serde_json::json!({
            "job": "quality:test",
            "repo": "https://git/acme",
            "ref": "main",
            "run_id": "run-collision",
            "command": ["bazel", "test"],
            "env": {"TOKEN": "plain"},
            "secrets": {"TOKEN": "secret"}
        }))
        .await;
        assert_eq!(collision.status(), StatusCode::BAD_REQUEST);

        let created = post(serde_json::json!({
            "job": "quality:test",
            "repo": "https://git/acme",
            "ref": "main",
            "run_id": "run-ok",
            "command": ["bazel", "test"],
            "env": {"APP_ENV": "ci"},
            "secrets": {"FORGE_TOKEN": "ghp_very_secret"}
        }))
        .await;
        assert_eq!(created.status(), StatusCode::CREATED);
        let body = axum::body::to_bytes(created.into_body(), usize::MAX)
            .await
            .unwrap();
        let body_text = String::from_utf8_lossy(&body);
        assert!(!body_text.contains("ghp_very_secret"));
        let sandbox: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let sandbox_id = sandbox["id"].as_str().unwrap().to_string();
        assert_eq!(pods.2.lock().unwrap().len(), 1);
        assert_eq!(
            pods.2.lock().unwrap()[0]["metadata"]["name"],
            format!("{sandbox_id}-env")
        );

        let mut del = axum::http::Request::builder()
            .method("DELETE")
            .uri(format!("/api/sandboxes/{sandbox_id}"))
            .body(Body::empty())
            .unwrap();
        del.extensions_mut().insert(principal());
        let deleted = router.oneshot(del).await.unwrap();
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
        assert!(pods.2.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn sandbox_quotas_return_structured_429_with_retry_after_without_starvation() {
        use rbe_sandbox::sandbox::{SandboxPool, SandboxQuotas};

        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().join("bes"),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let pools = BTreeMap::from([
            ("default".to_string(), SandboxPool::default()),
            ("gpu".to_string(), SandboxPool::default()),
        ]);
        let quotas = SandboxQuotas::parse(
            "owner:keycloak:ci=1,owner:*=2,mode:agent=1,mode:run=2,pool:gpu=1",
        )
        .unwrap();
        let (sandboxes, _pods) =
            rbe_sandbox_fake::sandboxes_with_pools_and_quotas(temp.path(), 3, false, pools, quotas)
                .await;
        let metrics = Arc::new(Metrics::new());
        let sandboxes = Arc::new(sandboxes.with_metrics(metrics.clone()));
        let router = BesApi::new(storage, BesConfig::default())
            .with_sandboxes(sandboxes)
            .router();

        let post = |owner: &str, payload: serde_json::Value| {
            let router = router.clone();
            let owner = owner.to_string();
            async move {
                let mut req = axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/sandboxes")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap();
                req.extensions_mut().insert(Principal {
                    role: rbe_core::principal::Role::Developer,
                    name: owner,
                    membership: Membership::Unscoped,
                    sandboxes: true,
                    readonly: false,
                    issuer: rbe_core::principal::IssuerKind::Primary,
                    worker_pool: rbe_core::principal::WorkerPool::default_pool(),
                    native_ci: None,
                });
                router.oneshot(req).await.unwrap()
            }
        };

        let ci_1 = post(
            "keycloak:ci",
            serde_json::json!({
                "job": "quality:test",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-ci-1",
                "command": ["bazel", "test"],
                "pool": "gpu"
            }),
        )
        .await;
        assert_eq!(ci_1.status(), StatusCode::CREATED);

        let ci_2 = post(
            "keycloak:ci",
            serde_json::json!({
                "job": "quality:test",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-ci-2",
                "command": ["bazel", "test"],
                "pool": "default"
            }),
        )
        .await;
        assert_eq!(ci_2.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            ci_2.headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("5")
        );
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(ci_2.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["scope"], "owner");
        assert_eq!(body["limit"], 1);

        let other_gpu = post(
            "keycloak:ci-b",
            serde_json::json!({
                "job": "quality:test",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "run-gpu-2",
                "command": ["bazel", "test"],
                "pool": "gpu"
            }),
        )
        .await;
        assert_eq!(other_gpu.status(), StatusCode::TOO_MANY_REQUESTS);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(other_gpu.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["scope"], "pool");
        assert_eq!(body["limit"], 1);

        let agent_1 = post(
            "keycloak:coder",
            serde_json::json!({
                "job": "quality:test",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "agent-1"
            }),
        )
        .await;
        assert_eq!(agent_1.status(), StatusCode::CREATED);

        let agent_2 = post(
            "keycloak:coder-2",
            serde_json::json!({
                "job": "quality:test",
                "repo": "https://git/acme",
                "ref": "main",
                "run_id": "agent-2"
            }),
        )
        .await;
        assert_eq!(agent_2.status(), StatusCode::TOO_MANY_REQUESTS);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(agent_2.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["scope"], "mode");
        assert_eq!(body["limit"], 1);

        let exported = metrics.gather();
        assert!(exported.contains(r#"rbe_sandbox_rejections_total{reason="quota_owner"} 1"#));
        assert!(exported.contains(r#"rbe_sandbox_rejections_total{reason="quota_pool"} 1"#));
        assert!(exported.contains(r#"rbe_sandbox_rejections_total{reason="quota_mode"} 1"#));
        assert!(exported.contains(r#"rbe_sandbox_creations_total{mode="run",pool="gpu"} 1"#));
        assert!(exported.contains(r#"rbe_sandbox_creations_total{mode="agent",pool="none"} 1"#));
    }

    #[tokio::test]
    async fn get_profile_and_blob_resolve_tenant_cas_namespace() {
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use rbe_core::principal::{IssuerKind, Principal, Role};
        use rbe_proto::build::bazel::build_event_stream::{
            build_event::Payload, BuildEvent, BuildStarted, BuildToolLogs, File,
        };
        use rbe_storage::cas::backends::DiskBackend;
        use rbe_storage::cas::{CasStore, PublicCasConfig};
        use std::io::Write;
        use tower::ServiceExt;

        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().join("bes"),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        storage.warm_up().await.unwrap();

        let shared_cas = Arc::new(
            DiskBackend::with_max_size_bytes(temp.path().join("shared-cas"), 1024 * 1024)
                .await
                .unwrap(),
        );
        let cas_store = Arc::new(CasStore::new(
            shared_cas.clone(),
            PublicCasConfig::disk(temp.path().join("public-cas"), 1024 * 1024),
        ));

        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        let shared_blob = bytes::Bytes::from_static(b"shared-only-blob");
        let shared_digest = DigestInfo::from_bytes(&shared_blob);
        shared_cas.write(&shared_digest, shared_blob).await.unwrap();

        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(br#"{"traceEvents":[{"name":"action","cat":"action processing","ph":"X","ts":1000,"dur":2000,"tid":1}]}"#)
            .unwrap();
        let profile_bytes = bytes::Bytes::from(gz.finish().unwrap());
        let profile_digest = DigestInfo::from_bytes(&profile_bytes);
        cas_store
            .for_tenant(&tenant)
            .await
            .unwrap()
            .write(&profile_digest, profile_bytes)
            .await
            .unwrap();

        let inv = "pub-profile-1";
        storage.claim_tenant(inv, &tenant).await.unwrap();
        storage
            .store_event(
                inv,
                BuildEvent {
                    payload: Some(Payload::Started(BuildStarted {
                        uuid: inv.to_string(),
                        command: "build".to_string(),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        storage
            .store_event(
                inv,
                BuildEvent {
                    payload: Some(Payload::BuildToolLogs(BuildToolLogs {
                        log: vec![File {
                            name: "command.profile.gz".to_string(),
                            digest: profile_digest.hash_to_string(),
                            length: profile_digest.size,
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let app = BesApi::new(storage, BesConfig::default())
            .with_cas_store(cas_store)
            .unary_router();
        let tenant_principal = Principal {
            role: Role::Developer,
            name: "dev:public".to_string(),
            membership: Membership::Of(vec![tenant]),
            sandboxes: false,
            readonly: false,
            issuer: IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };

        let mut profile_req = axum::http::Request::builder()
            .uri(format!("/api/builds/{inv}/profile"))
            .body(axum::body::Body::empty())
            .unwrap();
        profile_req
            .extensions_mut()
            .insert(tenant_principal.clone());
        let profile_resp = app.clone().oneshot(profile_req).await.unwrap();
        assert_eq!(profile_resp.status(), StatusCode::OK);

        let mut shared_blob_req = axum::http::Request::builder()
            .uri(format!(
                "/api/blobs/{}/{}",
                shared_digest.hash_to_string(),
                shared_digest.size
            ))
            .body(axum::body::Body::empty())
            .unwrap();
        shared_blob_req
            .extensions_mut()
            .insert(tenant_principal.clone());
        let shared_blob_resp = app.clone().oneshot(shared_blob_req).await.unwrap();
        assert_eq!(shared_blob_resp.status(), StatusCode::NOT_FOUND);

        let mut public_blob_req = axum::http::Request::builder()
            .uri(format!(
                "/api/blobs/{}/{}",
                profile_digest.hash_to_string(),
                profile_digest.size
            ))
            .body(axum::body::Body::empty())
            .unwrap();
        public_blob_req.extensions_mut().insert(tenant_principal);
        let public_blob_resp = app.oneshot(public_blob_req).await.unwrap();
        assert_eq!(public_blob_resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn tenant_member_is_forbidden_from_shared_s3_cas_routes() {
        use rbe_core::principal::{IssuerKind, Principal, Role};
        use tower::ServiceExt;

        let temp = tempfile::TempDir::new().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: temp.path().join("bes"),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let blob_store = Arc::new(ObjectStoreBackend::new(
            Arc::new(object_store::memory::InMemory::new()),
            "prod",
        ));
        let app = BesApi::new(storage, BesConfig::default())
            .with_blob_store(blob_store)
            .unary_router();

        let payload = bytes::Bytes::from_static(b"warm-chunk-bytes");
        let digest = DigestInfo::from_bytes(&payload);
        let tenant_principal = Principal {
            role: Role::Developer,
            name: "dev:acme".to_string(),
            membership: Membership::Of(vec![Tenant::parse("acme").unwrap()]),
            sandboxes: false,
            readonly: false,
            issuer: IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };
        let operator_principal = Principal {
            role: Role::Developer,
            name: "dev:operator".to_string(),
            membership: Membership::Operator,
            sandboxes: false,
            readonly: false,
            issuer: IssuerKind::Primary,
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };

        let mut tenant_put = axum::http::Request::builder()
            .method(axum::http::Method::PUT)
            .uri(format!(
                "/api/cas/blobs/{}/{}",
                digest.hash_to_string(),
                digest.size
            ))
            .body(axum::body::Body::from(payload.clone()))
            .unwrap();
        tenant_put.extensions_mut().insert(tenant_principal.clone());
        assert_eq!(
            app.clone().oneshot(tenant_put).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let urls_body = serde_json::json!({
            "digests": [{
                "hash": digest.hash_to_string(),
                "size_bytes": digest.size,
            }]
        })
        .to_string();
        let mut tenant_urls = axum::http::Request::builder()
            .method(axum::http::Method::POST)
            .uri("/api/cas/urls")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(urls_body.clone()))
            .unwrap();
        tenant_urls.extensions_mut().insert(tenant_principal);
        assert_eq!(
            app.clone().oneshot(tenant_urls).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let mut op_put = axum::http::Request::builder()
            .method(axum::http::Method::PUT)
            .uri(format!(
                "/api/cas/blobs/{}/{}",
                digest.hash_to_string(),
                digest.size
            ))
            .body(axum::body::Body::from(payload))
            .unwrap();
        op_put.extensions_mut().insert(operator_principal.clone());
        assert_eq!(
            app.clone().oneshot(op_put).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );

        let mut op_urls = axum::http::Request::builder()
            .method(axum::http::Method::POST)
            .uri("/api/cas/urls")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(urls_body))
            .unwrap();
        op_urls.extensions_mut().insert(operator_principal);
        assert_eq!(app.oneshot(op_urls).await.unwrap().status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn build_scoped_blobs_and_tenant_commit_filters_isolate_public_and_shared_builds() {
        use bytes::Bytes;
        use rbe_core::principal::{IssuerKind, Principal, Role, WorkerPool};
        use rbe_proto::build::bazel::build_event_stream::{
            build_event::Payload, file::File as FileLocation, ActionExecuted, BuildEvent,
            BuildMetadata, BuildStarted, File,
        };
        use rbe_storage::cas::backends::DiskBackend;
        use rbe_storage::cas::{CasBackend, CasStore, PublicCasConfig};
        use std::collections::HashMap;
        use tower::ServiceExt;

        let dir = tempfile::TempDir::new().unwrap();
        let bes_config = BesConfig {
            data_dir: dir.path().join("bes"),
            max_retention_days: None,
            ..Default::default()
        };
        let storage = BesStorage::new(bes_config.clone()).await.unwrap();
        storage.warm_up().await.unwrap();
        let shared = Arc::new(
            DiskBackend::with_max_size_bytes(dir.path().join("cas-shared"), 1024 * 1024)
                .await
                .unwrap(),
        );
        let cas_store = Arc::new(CasStore::new(
            shared.clone(),
            PublicCasConfig::disk(dir.path().join("cas-public"), 1024 * 1024),
        ));

        let pub_tenant = Tenant::parse("gh-rules-vite").unwrap();
        let pub_cas = cas_store.for_tenant(&pub_tenant).await.unwrap();
        let referenced_bytes = Bytes::from_static(b"public action stderr output");
        let referenced_digest = DigestInfo::from_bytes(&referenced_bytes);
        pub_cas
            .write(&referenced_digest, referenced_bytes.clone())
            .await
            .unwrap();

        let unreferenced_pub_bytes = Bytes::from_static(b"unreferenced public blob");
        let unreferenced_pub_digest = DigestInfo::from_bytes(&unreferenced_pub_bytes);
        pub_cas
            .write(&unreferenced_pub_digest, unreferenced_pub_bytes)
            .await
            .unwrap();

        let shared_secret_bytes = Bytes::from_static(b"internal shared secret blob");
        let shared_secret_digest = DigestInfo::from_bytes(&shared_secret_bytes);
        shared
            .write(&shared_secret_digest, shared_secret_bytes)
            .await
            .unwrap();

        let pub_inv = "public-build-1";
        let shared_inv = "shared-build-1";
        let make_started = |uuid: &str| BuildEvent {
            payload: Some(Payload::Started(BuildStarted {
                uuid: uuid.to_string(),
                command: "test".to_string(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let make_meta = |commit: &str| BuildEvent {
            payload: Some(Payload::BuildMetadata(BuildMetadata {
                metadata: HashMap::from([("COMMIT_SHA".to_string(), commit.to_string())]),
            })),
            ..Default::default()
        };
        let make_action = |digest: &DigestInfo| {
            #[allow(deprecated)]
            let action = ActionExecuted {
                success: false,
                r#type: "TestRunner".to_string(),
                exit_code: 1,
                label: "//pkg:test".to_string(),
                stderr: Some(File {
                    name: "stderr".to_string(),
                    digest: digest.hash_to_string(),
                    length: digest.size,
                    file: Some(FileLocation::Uri(format!(
                        "bytestream://rbe/blobs/{}/{}",
                        digest.hash_to_string(),
                        digest.size
                    ))),
                    ..Default::default()
                }),
                ..Default::default()
            };
            BuildEvent {
                payload: Some(Payload::Action(action)),
                ..Default::default()
            }
        };

        storage.claim_tenant(pub_inv, &pub_tenant).await.unwrap();
        storage
            .store_event(pub_inv, make_started(pub_inv))
            .await
            .unwrap();
        storage
            .store_event(pub_inv, make_meta("deadbeef1"))
            .await
            .unwrap();
        storage
            .store_event(pub_inv, make_action(&referenced_digest))
            .await
            .unwrap();

        storage
            .store_event(shared_inv, make_started(shared_inv))
            .await
            .unwrap();
        storage
            .store_event(shared_inv, make_meta("deadbeef1"))
            .await
            .unwrap();
        storage
            .store_event(shared_inv, make_action(&shared_secret_digest))
            .await
            .unwrap();

        let app = BesApi::new(storage, bes_config)
            .with_cas_store(cas_store)
            .router();

        let public_anon = Principal {
            role: Role::ReadOnly,
            name: "public:anonymous".to_string(),
            membership: Membership::Of(vec![pub_tenant]),
            sandboxes: false,
            readonly: true,
            issuer: IssuerKind::Primary,
            worker_pool: WorkerPool::default_pool(),
            native_ci: None,
        };

        let get_as = |uri: String| {
            let app = app.clone();
            let principal = public_anon.clone();
            async move {
                let mut req = axum::http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .unwrap();
                req.extensions_mut().insert(principal);
                app.oneshot(req).await.unwrap()
            }
        };

        let list_resp = get_as("/api/builds?tenant=gh-rules-vite&commit=deadbeef1".into()).await;
        assert_eq!(list_resp.status(), StatusCode::OK);
        let list_body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(list_resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        let ids: Vec<&str> = list_body["builds"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["invocation_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec![pub_inv]);

        let miss_commit = get_as("/api/builds?tenant=gh-rules-vite&commit=other".into()).await;
        let miss_body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(miss_commit.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(miss_body["builds"].as_array().unwrap().is_empty());

        let shared_filter = get_as("/api/builds?tenant=".into()).await;
        let shared_body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(shared_filter.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(shared_body["builds"].as_array().unwrap().is_empty());

        let ok_blob = get_as(format!(
            "/api/builds/{pub_inv}/blobs/{}/{}",
            referenced_digest.hash_to_string(),
            referenced_digest.size
        ))
        .await;
        assert_eq!(ok_blob.status(), StatusCode::OK);
        assert_eq!(
            axum::body::to_bytes(ok_blob.into_body(), usize::MAX)
                .await
                .unwrap(),
            referenced_bytes
        );

        let unref_pub = get_as(format!(
            "/api/builds/{pub_inv}/blobs/{}/{}",
            unreferenced_pub_digest.hash_to_string(),
            unreferenced_pub_digest.size
        ))
        .await;
        assert_eq!(unref_pub.status(), StatusCode::NOT_FOUND);

        let cross_cas = get_as(format!(
            "/api/builds/{pub_inv}/blobs/{}/{}",
            shared_secret_digest.hash_to_string(),
            shared_secret_digest.size
        ))
        .await;
        assert_eq!(cross_cas.status(), StatusCode::NOT_FOUND);

        let shared_build_blob = get_as(format!(
            "/api/builds/{shared_inv}/blobs/{}/{}",
            shared_secret_digest.hash_to_string(),
            shared_secret_digest.size
        ))
        .await;
        assert_eq!(shared_build_blob.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn build_metadata_secrets_and_url_userinfo_are_redacted_in_list_detail_and_disk_reload() {
        use rbe_core::principal::{IssuerKind, Principal, Role, WorkerPool};
        use rbe_core::tenant::Tenant;
        use rbe_proto::build::bazel::build_event_stream::{
            build_event::Payload, BuildEvent, BuildMetadata,
        };
        use std::collections::HashMap;
        use tower::ServiceExt;

        let dir = tempfile::TempDir::new().unwrap();
        let disk_inv = "inv-disk-legacy-1";
        let disk_dir = dir.path().join(disk_inv);
        std::fs::create_dir_all(&disk_dir).unwrap();
        let legacy_summary = serde_json::json!({
            "invocation_id": disk_inv,
            "command": "test",
            "workspace": "rules_vite",
            "start_time": "2026-12-13T07:00:00Z",
            "end_time": "2026-12-13T07:00:02Z",
            "duration_ms": 2000,
            "status": "success",
            "total_actions": 1,
            "cached_actions": 1,
            "remote_cache_hits": 1,
            "local_actions": 0,
            "failed_actions": 0,
            "targets": [],
            "errors": [],
            "pattern": [],
            "metadata": {
                "COMMIT_SHA": "abc123",
                "ACTIONS_RUNTIME_URL": "https://pipelines.actions.githubusercontent.com/secret-run",
                "API_TOKEN": "ghs_supersecret",
                "REPO_URL": "https://x-access-token:ghp_topsecret@github.com/org/repo.git"
            },
            "tenant": "gh-rules-vite"
        });
        std::fs::write(
            disk_dir.join("summary.json"),
            serde_json::to_string_pretty(&legacy_summary).unwrap(),
        )
        .unwrap();

        let replay_inv = "inv-replay-events-1";
        let replay_dir = dir.path().join(replay_inv);
        std::fs::create_dir_all(&replay_dir).unwrap();
        std::fs::write(replay_dir.join("tenant"), "gh-rules-vite").unwrap();
        std::fs::write(
            replay_dir.join("events.jsonl"),
            format!(
                "{}\n",
                serde_json::json!({
                    "sequence_number": 1,
                    "kind": "BuildMetadata",
                    "payload": {
                        "BuildMetadata": {
                            "metadata": {
                                "COMMIT_SHA": "def456",
                                "CLIENT_SECRET": "raw-secret",
                                "REPO_URL": "https://bot:tok999@github.com/org/repo.git"
                            }
                        }
                    }
                })
            ),
        )
        .unwrap();

        let bes_config = BesConfig {
            data_dir: dir.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        };
        let storage = BesStorage::new(bes_config.clone()).await.unwrap();
        storage.warm_up().await.unwrap();
        let tenant = Tenant::parse("gh-rules-vite").unwrap();

        let live_inv = "inv-live-meta-1";
        storage.claim_tenant(live_inv, &tenant).await.unwrap();
        storage
            .store_event(
                live_inv,
                BuildEvent {
                    payload: Some(Payload::BuildMetadata(BuildMetadata {
                        metadata: HashMap::from([
                            ("COMMIT_SHA".to_string(), "ghi789".to_string()),
                            (
                                "ACTIONS_RUNTIME_URL".to_string(),
                                "https://pipelines.actions.githubusercontent.com/live-secret"
                                    .to_string(),
                            ),
                            ("DEPLOY_TOKEN".to_string(), "tok-live".to_string()),
                            (
                                "REPO_URL".to_string(),
                                "https://user:livepass@github.com/org/repo.git".to_string(),
                            ),
                        ]),
                    })),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        storage.finalize(live_inv).await.unwrap();

        let router = BesApi::new(storage, bes_config).router();
        let principal = Principal {
            role: Role::ReadOnly,
            name: "public:anonymous".to_string(),
            membership: Membership::Of(vec![tenant]),
            sandboxes: false,
            readonly: true,
            issuer: IssuerKind::Primary,
            worker_pool: WorkerPool::default_pool(),
            native_ci: None,
        };

        let get_json = |uri: &str| {
            let router = router.clone();
            let principal = principal.clone();
            let uri = uri.to_string();
            async move {
                let mut req = axum::http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .unwrap();
                req.extensions_mut().insert(principal);
                let resp = router.oneshot(req).await.unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                serde_json::from_slice::<serde_json::Value>(&body).unwrap()
            }
        };

        let listed = get_json("/api/builds?tenant=gh-rules-vite").await;
        let listed_str = listed.to_string();
        for leaked in [
            "secret-run",
            "ghs_supersecret",
            "ghp_topsecret",
            "raw-secret",
            "tok999",
            "live-secret",
            "tok-live",
            "livepass",
        ] {
            assert!(
                !listed_str.contains(leaked),
                "GET /api/builds leaked secret {leaked:?}: {listed_str}"
            );
        }

        for (inv, secret_key, expected_repo, expected_sha) in [
            (
                disk_inv,
                "ACTIONS_RUNTIME_URL",
                "https://x-access-token:<redacted>@github.com/org/repo.git",
                "abc123",
            ),
            (
                replay_inv,
                "CLIENT_SECRET",
                "https://bot:<redacted>@github.com/org/repo.git",
                "def456",
            ),
            (
                live_inv,
                "DEPLOY_TOKEN",
                "https://user:<redacted>@github.com/org/repo.git",
                "ghi789",
            ),
        ] {
            let detail = get_json(&format!("/api/builds/{inv}")).await;
            assert_eq!(detail["metadata"]["COMMIT_SHA"], expected_sha);
            assert_eq!(detail["metadata"][secret_key], "<redacted>");
            assert_eq!(detail["metadata"]["REPO_URL"], expected_repo);
        }
    }

    #[tokio::test]
    async fn tenant_warm_endpoints_enforce_isolation_readonly_quota_and_kill_switch() {
        use bytes::Bytes;
        use futures::TryStreamExt;
        use object_store::memory::InMemory;
        use object_store::ObjectStore;
        use rbe_core::principal::{IssuerKind, Principal, Role, WorkerPool};
        use rbe_core::tenant::TenantCasLimits;
        use rbe_storage::cas::backends::DiskBackend;
        use rbe_storage::cas::{CasStore, PublicCasConfig};
        use std::sync::atomic::{AtomicBool, Ordering};
        use tower::ServiceExt;

        let dir = tempfile::TempDir::new().unwrap();
        let bes_config = BesConfig {
            data_dir: dir.path().join("bes"),
            ..BesConfig::default()
        };
        let storage = BesStorage::new(bes_config.clone()).await.unwrap();
        let tenant_a = Tenant::parse("gh-a").unwrap();
        let tenant_b = Tenant::parse("gh-b").unwrap();

        let shared_object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let public_object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let shared_disk = Arc::new(
            DiskBackend::with_max_size_bytes(dir.path().join("shared-cas"), 1024 * 1024)
                .await
                .unwrap(),
        );
        let shared_remote = Arc::new(ObjectStoreBackend::new(shared_object_store.clone(), "prod"));
        let public_remote = Arc::new(ObjectStoreBackend::new(public_object_store.clone(), "pub"));
        let (byte_limits, invalid) = TenantCasLimits::parse("gh-a=16");
        assert!(invalid.is_empty());
        let mut public_config = PublicCasConfig::s3_only(public_remote);
        public_config.byte_limits = byte_limits;
        let cas_store = Arc::new(CasStore::new(shared_disk, public_config));

        let killed_a = Arc::new(AtomicBool::new(false));
        let killed_flag = killed_a.clone();

        let router = BesApi::new(storage, bes_config)
            .with_cas_store(cas_store)
            .with_blob_store(shared_remote)
            .with_tenant_disabled(Arc::new(move |t: &Tenant| {
                t.as_str() == "gh-a" && killed_flag.load(Ordering::Relaxed)
            }))
            .router();

        let make_principal = |role: Role, name: &str, tenant: &Tenant, readonly: bool| Principal {
            role,
            name: name.to_string(),
            membership: Membership::Of(vec![tenant.clone()]),
            sandboxes: false,
            readonly,
            issuer: IssuerKind::Primary,
            worker_pool: WorkerPool::default_pool(),
            native_ci: None,
        };

        let producer_a = make_principal(Role::Client, "static:prod-a", &tenant_a, false);
        let reader_a = make_principal(Role::ReadOnly, "warm-reader:a", &tenant_a, true);
        let readonly_a = make_principal(Role::Developer, "readonly:a", &tenant_a, true);
        let reader_b = make_principal(Role::ReadOnly, "warm-reader:b", &tenant_b, true);

        let chunk = Bytes::from_static(b"warm-chunk-a");
        let digest = DigestInfo::from_bytes(&chunk);
        let put_uri = format!("/api/cas/blobs/{}/{}", digest.hash_to_string(), digest.size);
        let urls_body = serde_json::json!({
            "digests": [{
                "hash": digest.hash_to_string(),
                "size_bytes": digest.size,
            }]
        })
        .to_string();

        for ro in [&reader_a, &readonly_a] {
            let mut req = axum::http::Request::builder()
                .method("POST")
                .uri("/api/warm-leases")
                .header(header::CONTENT_TYPE, "application/json")
                .body(axum::body::Body::from(r#"{"producer":"p0"}"#))
                .unwrap();
            req.extensions_mut().insert(ro.clone());
            assert_eq!(
                router.clone().oneshot(req).await.unwrap().status(),
                StatusCode::FORBIDDEN,
                "readonly principal {} must be rejected from POST /api/warm-leases",
                ro.name
            );

            let mut put_req = axum::http::Request::builder()
                .method("PUT")
                .uri(&put_uri)
                .body(axum::body::Body::from(chunk.clone()))
                .unwrap();
            put_req.extensions_mut().insert(ro.clone());
            assert_eq!(
                router.clone().oneshot(put_req).await.unwrap().status(),
                StatusCode::FORBIDDEN,
                "readonly principal {} must be rejected from PUT /api/cas/blobs",
                ro.name
            );
        }

        let mut prod_put = axum::http::Request::builder()
            .method("PUT")
            .uri(&put_uri)
            .body(axum::body::Body::from(chunk.clone()))
            .unwrap();
        prod_put.extensions_mut().insert(producer_a.clone());
        assert_eq!(
            router.clone().oneshot(prod_put).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );

        let shared_keys: Vec<_> = shared_object_store.list(None).try_collect().await.unwrap();
        assert!(
            shared_keys.is_empty(),
            "tenant PUT /api/cas/blobs must never touch the shared S3 bucket"
        );

        let mut reader_a_urls = axum::http::Request::builder()
            .method("POST")
            .uri("/api/cas/urls")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(urls_body.clone()))
            .unwrap();
        reader_a_urls.extensions_mut().insert(reader_a.clone());
        assert_eq!(
            router
                .clone()
                .oneshot(reader_a_urls)
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        let mut reader_b_urls = axum::http::Request::builder()
            .method("POST")
            .uri("/api/cas/urls")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(urls_body.clone()))
            .unwrap();
        reader_b_urls.extensions_mut().insert(reader_b);
        let resp_b = router.clone().oneshot(reader_b_urls).await.unwrap();
        assert_eq!(resp_b.status(), StatusCode::OK);
        let body_b = axum::body::to_bytes(resp_b.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed_b: BlobUrls = serde_json::from_slice(&body_b).unwrap();
        assert_eq!(
            parsed_b.urls[0].url, None,
            "tenant B must never see tenant A's blobs via POST /api/cas/urls"
        );

        let over_quota = Bytes::from_static(b"chunk-exceeding-16-bytes");
        let over_digest = DigestInfo::from_bytes(&over_quota);
        let mut over_req = axum::http::Request::builder()
            .method("PUT")
            .uri(format!(
                "/api/cas/blobs/{}/{}",
                over_digest.hash_to_string(),
                over_digest.size
            ))
            .body(axum::body::Body::from(over_quota))
            .unwrap();
        over_req.extensions_mut().insert(producer_a.clone());
        assert_eq!(
            router.clone().oneshot(over_req).await.unwrap().status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );

        killed_a.store(true, Ordering::Relaxed);
        let mut killed_lease = axum::http::Request::builder()
            .method("POST")
            .uri("/api/warm-leases")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(r#"{"producer":"p0"}"#))
            .unwrap();
        killed_lease.extensions_mut().insert(producer_a.clone());
        assert_eq!(
            router.clone().oneshot(killed_lease).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let mut killed_urls = axum::http::Request::builder()
            .method("POST")
            .uri("/api/cas/urls")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(urls_body))
            .unwrap();
        killed_urls.extensions_mut().insert(reader_a);
        assert_eq!(
            router.clone().oneshot(killed_urls).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let mut killed_put = axum::http::Request::builder()
            .method("PUT")
            .uri(&put_uri)
            .body(axum::body::Body::from(chunk))
            .unwrap();
        killed_put.extensions_mut().insert(producer_a);
        assert_eq!(
            router.oneshot(killed_put).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
}
