//! Read-only HTTP API for native GitHub CI jobs and redacted pod log tails:
//!
//! - `GET /api/ci-jobs` (`tenant`, `run_id`, `attempt`, `commit`, `job`)
//! - `GET /api/ci-jobs/{run_id}/{attempt}/{context_hash}/log?tenant=<t>`
//!
//! Both routes live in `is_public_bes_read_path` so anonymous browsers can read
//! `public_bes: true` repositories while non-public or disabled tenants fail
//! closed with `404`.

use std::sync::Arc;

use axum::extract::{Path as UrlPath, Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::request::Parts;
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use serde::Deserialize;

use rbe_bes::api::TenantDisabledFn;
use rbe_core::principal::Principal;
use rbe_core::tenant::{Membership, Tenant};

use crate::state::{CiJobView, CiRun};

const MAX_LISTED_CI_JOBS: usize = 200;

/// Shared state for the native CI jobs & logs HTTP router.
#[derive(Clone)]
pub struct CiJobsApiState {
    pub store: Arc<dyn ObjectStore>,
    pub prefix: String,
    pub disabled: TenantDisabledFn,
}

impl CiJobsApiState {
    fn path(&self, relative: &str) -> ObjectPath {
        ObjectPath::from(format!("{}{relative}", self.prefix))
    }

    fn run_path(&self, tenant: &str, run_id: u64) -> ObjectPath {
        self.path(&format!("ci-runs/{tenant}/{run_id}.json"))
    }

    fn log_path(&self, tenant: &str, run_id: u64, attempt: u32, context_hash: &str) -> ObjectPath {
        self.path(&format!(
            "ci-logs/{tenant}/{run_id}/{attempt}/{context_hash}.log"
        ))
    }

    async fn read_run(&self, path: &ObjectPath) -> Result<Option<CiRun>, object_store::Error> {
        match self.store.get(path).await {
            Ok(result) => {
                let bytes = result.bytes().await?;
                Ok(serde_json::from_slice(&bytes).ok())
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }
}

struct OptionalCaller(Option<Membership>);

impl<S: Send + Sync> axum::extract::FromRequestParts<S> for OptionalCaller {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self(
            parts
                .extensions
                .get::<Principal>()
                .map(|principal| principal.membership.clone()),
        ))
    }
}

#[derive(Debug, Deserialize)]
struct ListCiJobsQuery {
    #[serde(default)]
    tenant: Option<String>,
    #[serde(default)]
    run_id: Option<u64>,
    #[serde(default)]
    attempt: Option<u32>,
    #[serde(default)]
    commit: Option<String>,
    #[serde(default)]
    job: Option<String>,
}

#[derive(Debug, Deserialize)]
struct LogQuery {
    tenant: Option<String>,
}

fn authorize_tenant(
    caller: &OptionalCaller,
    disabled: &TenantDisabledFn,
    requested: Option<&str>,
) -> Option<Tenant> {
    let tenant = match requested {
        Some(raw) => Tenant::parse(raw).filter(|t| !t.is_shared())?,
        None => match &caller.0 {
            Some(Membership::Of(tenants)) if tenants.len() == 1 => {
                let only = tenants[0].clone();
                (!only.is_shared()).then_some(only)?
            }
            _ => return None,
        },
    };
    if disabled(&tenant) {
        return None;
    }
    if let Some(membership) = &caller.0 {
        if !membership.includes(&tenant) {
            return None;
        }
    }
    Some(tenant)
}

fn is_valid_context_hash(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Builds the Axum router serving `GET /api/ci-jobs` and
/// `GET /api/ci-jobs/{run_id}/{attempt}/{context_hash}/log`.
pub fn router(state: CiJobsApiState) -> Router {
    Router::new()
        .route("/api/ci-jobs", get(list_ci_jobs))
        .route(
            "/api/ci-jobs/{run_id}/{attempt}/{context_hash}/log",
            get(get_ci_job_log),
        )
        .with_state(Arc::new(state))
}

fn parse_run_id_from_path(path: &ObjectPath) -> Option<u64> {
    path.filename()?.strip_suffix(".json")?.parse::<u64>().ok()
}

fn append_matching_jobs(
    run: &CiRun,
    commit_filter: Option<&str>,
    attempt_filter: Option<u32>,
    job_filter: Option<&str>,
    out: &mut Vec<CiJobView>,
) {
    if let Some(expected_commit) = commit_filter {
        if !run.head_sha.eq_ignore_ascii_case(expected_commit) {
            return;
        }
    }
    for job in run.jobs.values() {
        if attempt_filter.is_some_and(|expected| job.attempt != expected) {
            continue;
        }
        if let Some(filter) = job_filter {
            if job.name != filter && job.slug != filter {
                continue;
            }
        }
        out.push(CiJobView::from_run(run, job));
    }
}

async fn list_ci_jobs(
    State(state): State<Arc<CiJobsApiState>>,
    caller: OptionalCaller,
    Query(query): Query<ListCiJobsQuery>,
) -> Response {
    let Some(tenant) = authorize_tenant(&caller, &state.disabled, query.tenant.as_deref()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let commit_filter = query.commit.as_deref().map(str::to_ascii_lowercase);
    let mut jobs: Vec<CiJobView> = Vec::new();
    if let Some(run_id) = query.run_id {
        match state
            .read_run(&state.run_path(tenant.as_str(), run_id))
            .await
        {
            Ok(Some(run)) => append_matching_jobs(
                &run,
                commit_filter.as_deref(),
                query.attempt,
                query.job.as_deref(),
                &mut jobs,
            ),
            Ok(None) => {}
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    } else {
        let prefix = state.path(&format!("ci-runs/{}/", tenant.as_str()));
        let mut paths: Vec<(u64, ObjectPath)> = match state
            .store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .try_collect::<Vec<_>>()
            .await
        {
            Ok(paths) => paths
                .into_iter()
                .filter_map(|path| Some((parse_run_id_from_path(&path)?, path)))
                .collect(),
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
        paths.sort_by(|a, b| b.0.cmp(&a.0));
        for (_, path) in paths {
            match state.read_run(&path).await {
                Ok(Some(run)) => {
                    append_matching_jobs(
                        &run,
                        commit_filter.as_deref(),
                        query.attempt,
                        query.job.as_deref(),
                        &mut jobs,
                    );
                    if jobs.len() >= MAX_LISTED_CI_JOBS {
                        break;
                    }
                }
                Ok(None) => {}
                Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            }
        }
    }

    jobs.sort_by(|a, b| {
        b.run_id
            .cmp(&a.run_id)
            .then_with(|| b.attempt.cmp(&a.attempt))
            .then_with(|| a.job_slug.cmp(&b.job_slug))
    });
    jobs.truncate(MAX_LISTED_CI_JOBS);
    Json(serde_json::json!({ "jobs": jobs })).into_response()
}

async fn get_ci_job_log(
    State(state): State<Arc<CiJobsApiState>>,
    caller: OptionalCaller,
    UrlPath((run_id, attempt, context_hash)): UrlPath<(u64, u32, String)>,
    Query(query): Query<LogQuery>,
) -> Response {
    if run_id == 0 || attempt == 0 || !is_valid_context_hash(&context_hash) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(tenant) = authorize_tenant(&caller, &state.disabled, query.tenant.as_deref()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let path = state.log_path(
        tenant.as_str(),
        run_id,
        attempt,
        &context_hash.to_ascii_lowercase(),
    );
    match state.store.get(&path).await {
        Ok(result) => match result.bytes().await {
            Ok(bytes) => {
                let mut response = (StatusCode::OK, bytes).into_response();
                let headers = response.headers_mut();
                headers.insert(
                    CONTENT_TYPE,
                    HeaderValue::from_static("text/plain; charset=utf-8"),
                );
                headers.insert(
                    HeaderName::from_static("x-content-type-options"),
                    HeaderValue::from_static("nosniff"),
                );
                headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
                response
            }
            Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        },
        Err(object_store::Error::NotFound { .. }) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
