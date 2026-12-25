//! The FerrisBuild server process: every gRPC service (REAPI CAS, Action
//! Cache, ByteStream, Execution, Capabilities, Remote Asset, worker control
//! and BES) on one port, and the HTTP surface (BES API, embedded UI,
//! pull-through proxy, MCP, metrics and probes) on another.
//!
//! Both listeners open before any store has loaded its state from disk.
//! Each store rebuilds its in-memory index in the background behind a
//! readiness gate, so `/healthz` answers from the first second while
//! `/readyz` holds traffic until every index reflects the PVC.
//!
//! With `FERRIS_LEADER_LEASE` several replicas run and one leads (see
//! [`leader`] and [`rbe_core::role`]); with an S3 bucket the BES is journaled there
//! and followed by the standbys (see [`rbe_bes::journal`]).
//!
//! `SIGTERM` hands the lease back, refuses new executions for up to
//! `FERRIS_SHUTDOWN_EXECUTION_DRAIN_SECS` while the running ones finish, ends
//! every long-lived stream so its client reconnects to the next leader, then
//! drains both listeners and flushes pending counters before exit. Workers
//! keep running what is left and the next leader adopts it.

pub mod action_cache_service;
pub mod audit;
pub mod auth;
pub mod autoscale;
pub(crate) mod aws;
pub mod byte_stream;
pub mod capabilities_service;
pub mod cas_service;
pub mod compression;
pub mod critical_actions;
pub mod edition;
pub mod execution_service;
pub mod image_gc;
pub mod leader;
pub mod nodes;
pub mod prefetch;
mod probes;
pub mod remote_asset_service;
pub mod request_metadata;
pub mod snapshot;
pub mod spot;
pub mod worker_service;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use include_dir::Dir;
use std::future::IntoFuture;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::timeout::TimeoutLayer;
use tracing::{error, info, warn};

use rbe_bes::archive::Archive;
use rbe_bes::journal::Journal;
use rbe_bes::{
    with_embedded_ui_config, with_embedded_ui_env, BesApi, BesConfig, BesService, BesStorage,
    EmbeddedUiEnv, GitHubStatusService, GraphRemote, GraphStore, GraphStoreConfig, LiveBus,
    NativeCiTenantTarget,
};
use rbe_core::env::parsed_or;
use rbe_kube::Kube;
use rbe_sandbox::sandbox;

use leader::{ElectionConfig, Elector};
use rbe_core::readiness::Readiness;
use rbe_core::role::{Role, RoleControl};
use rbe_core::tenant::{Tenant, TenantCaps, TenantCasLimits, TenantCpuLimits};
use rbe_execution::engine::ExecutionEngine;
use rbe_execution::quota::TenantCpuQuota;
use rbe_execution::results::ResultsStore;
use rbe_execution::scheduler::MultiLevelScheduler;
use rbe_execution::state_machine::StateMachineManager;
use rbe_fleet::WorkerRegistry;
use rbe_metrics::Metrics;
use rbe_proxy::{ProxyConfig, ProxyState, PullThroughCache};
use rbe_report::prometheus::PrometheusClient;
use rbe_report::{parse_node_hourly_rates, ENV_NODE_HOURLY_RATES, ENV_NODE_ONDEMAND_HOURLY_RATES};
use rbe_storage::cache::action_cache::ActionCacheStore;
use rbe_storage::cache::action_cache_log::ActionCacheLog;
use rbe_storage::cache::disk_action_cache::DiskActionCache;
use rbe_storage::cache::object_action_cache::ObjectActionCache;
use rbe_storage::cache::tiered_action_cache::TieredActionCache;
use rbe_storage::cas::backends::{
    BackfillOutcome, DiskBackend, ObjectStoreBackend, RefreshOutcome, TieredBackend,
};
use rbe_storage::cas::{CasStore, PublicCasConfig, SharedCasBackend};

/// A UI or API request that runs longer than this is answered 408; the
/// proxy streams large artifacts but every read is bounded well below it.
const HTTP_REQUEST_TIMEOUT_SECS: u64 = 300;

/// After the shutdown signal, in-flight requests get this long to finish
/// before the process exits on its own; the kubelet's grace period is the
/// hard limit.
const SHUTDOWN_DRAIN_SECS: u64 = 30;

/// How often in-memory proxy download counters are persisted to their
/// sidecars. A crash loses at most one interval of counts.
const DOWNLOAD_FLUSH_INTERVAL: Duration = Duration::from_secs(60);

/// How often CAS size and entry count are published as metrics.
const CAS_STATS_INTERVAL: Duration = Duration::from_secs(30);
/// How often the execution queue and fleet gauges are sampled.
const EXECUTION_LOAD_INTERVAL: Duration = Duration::from_secs(10);

/// Loopback interface bound in local mode.
pub const LOCAL_BIND_ADDRESS: &str = "127.0.0.1";
/// Default gRPC port in local mode.
pub const LOCAL_GRPC_PORT: u16 = 9094;
/// Default HTTP/UI port in local mode.
pub const LOCAL_HTTP_PORT: u16 = 8088;
/// Default CAS disk budget in GiB for local mode.
pub const LOCAL_CAS_MAX_SIZE_GB: u64 = 4;
/// Default Action Cache disk budget in GiB for local mode.
pub const LOCAL_AC_MAX_SIZE_GB: u64 = 1;
/// Default in-memory L1 Action Cache capacity for local mode.
pub const LOCAL_L1_CACHE_CAPACITY: usize = 10_000;

/// Listener addresses bound by [`RbeServer::run_with_shutdown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundAddrs {
    pub grpc: SocketAddr,
    pub http: SocketAddr,
}

/// Listener addresses, storage layout and cache budgets of the server.
#[derive(Debug, Clone)]
pub struct RbeServerConfig {
    /// Interface both listeners bind to.
    pub bind_address: String,
    /// gRPC: CAS, ActionCache, ByteStream, Remote Asset, Execution, Worker, BES.
    pub port: u16,
    /// HTTP: BES API, embedded UI, pull-through proxy, metrics and probes.
    pub http_port: u16,
    /// PVC root; the CAS, ActionCache, proxy and BES live under it.
    pub cache_dir: String,
    /// Disk budget of the CAS, in GiB; least recently used blobs are evicted past it.
    pub cas_max_size_gb: u64,
    /// GiB of that budget blobs of `cas_large_blob_bytes` or more never
    /// take from the smaller ones ([`DiskBackend::with_small_blob_reserve`]);
    /// `0` evicts by recency alone.
    pub cas_small_reserve_gb: u64,
    pub cas_large_blob_bytes: u64,
    /// Disk budget of the Action Cache, in GiB.
    pub ac_max_size_gb: u64,
    /// Age after which an Action Cache entry is treated as a miss.
    pub ac_ttl_secs: u64,
    /// Entries held by the in-memory Action Cache in front of the disk.
    pub l1_cache_capacity: usize,
    pub l1_cache_ttl_secs: u64,
    /// Whether remote execution is advertised and served.
    pub exec_enabled: bool,
    /// Isolated single-user local mode: loopback only, disk only, no auth,
    /// no S3, no Kubernetes/cluster tasks, and ignores cloud `FERRIS_*` env vars.
    pub local_mode: bool,
    /// S3 bucket behind the disk CAS and Action Cache ([`TieredBackend`],
    /// [`TieredActionCache`]); `None` keeps both on disk only.
    pub cas_s3_bucket: Option<String>,
    /// Key prefix of the CAS and Action Cache objects in [`Self::cas_s3_bucket`].
    pub cas_s3_prefix: String,
    /// Uploads in flight while the S3 tier of the CAS and of the Action
    /// Cache is backfilled from disk, and while the BES is bootstrapped from
    /// or backfilled into its archive.
    pub cas_s3_backfill_concurrency: usize,
    /// Backfill the S3 tier of the CAS and Action Cache from disk after
    /// startup. Writes reach S3 since the tier exists, so this only matters
    /// once, for a disk older than the tier; it lists the whole bucket.
    pub cas_s3_backfill: bool,
    /// Age of an S3 copy of a blob past which the refresh renews it if the
    /// disk used it within that age, so the bucket lifecycle, which expires
    /// by age, keeps the blobs in use; the leader renews the warm images it
    /// serves past the same age. Shorter than the lifecycle by enough
    /// refreshes to survive a failed one; `None` disables it.
    pub cas_s3_refresh_after: Option<Duration>,
    /// Interval between two refreshes (`FERRIS_CAS_S3_REFRESH_EVERY_SECS`).
    pub cas_s3_refresh_every: Duration,
    /// Directory holding isolated per-tenant public CAS subdirectories
    /// (`FERRIS_PUBLIC_CAS_DIR`, defaults to `<cache_dir>/public-cas`).
    pub public_cas_dir: Option<String>,
    /// Per-tenant local disk budget in GiB for public CAS namespaces
    /// (`FERRIS_PUBLIC_CAS_MAX_SIZE_GB`); `0` uses S3 directly when
    /// [`Self::public_cas_s3_bucket`] is set.
    pub public_cas_max_size_gb: u64,
    /// Separate S3 bucket backing isolated public tenant CAS namespaces
    /// (`FERRIS_PUBLIC_CAS_S3_BUCKET`).
    pub public_cas_s3_bucket: Option<String>,
    /// Optional key prefix under [`Self::public_cas_s3_bucket`]
    /// (`FERRIS_PUBLIC_CAS_S3_PREFIX`).
    pub public_cas_s3_prefix: String,
    /// The most actions each tenant runs at once (`FERRIS_TENANT_MAX_RUNNING`).
    pub tenant_caps: TenantCaps,
    /// Daily UTC CPU-minute quotas per tenant (`FERRIS_TENANT_MAX_CPU_MINUTES_PER_DAY`).
    pub tenant_cpu_limits: TenantCpuLimits,
    /// Per-tenant CAS byte quotas (`FERRIS_TENANT_CAS_MAX_BYTES`).
    pub tenant_cas_limits: TenantCasLimits,
    /// UI bundle served at `/`; `None` serves the API only.
    pub ui_assets: Option<&'static Dir<'static>>,
    /// Journal the BES in [`Self::cas_s3_bucket`] and follow it as a
    /// standby; ignored without a bucket.
    pub bes_journal: bool,
    /// Longest wait before journaled events are flushed and acknowledged.
    pub bes_journal_flush: Duration,
    /// How often a replica reads the journal for segments of the others.
    pub bes_journal_follow: Duration,
    /// How often a standby imports the archived builds it lacks.
    pub bes_archive_sync: Duration,
    /// After `SIGTERM`, how long running executions get to finish before
    /// the streams are cut. It also gives the next leader time to become
    /// reachable: cut earlier, clients and workers fail to reconnect and
    /// their gRPC backoff grows to tens of seconds.
    pub execution_drain: Duration,
    /// How long a new leader waits before dispatching, so the workers of
    /// the previous one report the executions they kept running first. It
    /// must outlast the previous leader's [`Self::execution_drain`], after
    /// which the workers reconnect.
    pub execution_adoption_window: Duration,
}

/// The caps of `FERRIS_TENANT_MAX_RUNNING`, logging the entries that do not
/// parse.
fn tenant_caps_from_env() -> TenantCaps {
    let (caps, invalid) =
        TenantCaps::parse(&rbe_core::env::var("FERRIS_TENANT_MAX_RUNNING").unwrap_or_default());
    if !invalid.is_empty() {
        warn!(
            "FERRIS_TENANT_MAX_RUNNING: ignoring {:?}; entries are tenant=n or *=n",
            invalid
        );
    }
    caps
}

/// The daily UTC CPU-minute quotas of `FERRIS_TENANT_MAX_CPU_MINUTES_PER_DAY`,
/// logging entries that do not parse.
fn tenant_cpu_limits_from_env() -> TenantCpuLimits {
    let (limits, invalid) = TenantCpuLimits::parse(
        &rbe_core::env::var("FERRIS_TENANT_MAX_CPU_MINUTES_PER_DAY").unwrap_or_default(),
    );
    if !invalid.is_empty() {
        warn!(
            "FERRIS_TENANT_MAX_CPU_MINUTES_PER_DAY: ignoring {:?}; entries are tenant=n or *=n",
            invalid
        );
    }
    limits
}

/// The per-tenant CAS byte quotas of `FERRIS_TENANT_CAS_MAX_BYTES`, logging
/// entries that do not parse.
fn tenant_cas_limits_from_env() -> TenantCasLimits {
    let (limits, invalid) = TenantCasLimits::parse(
        &rbe_core::env::var("FERRIS_TENANT_CAS_MAX_BYTES").unwrap_or_default(),
    );
    if !invalid.is_empty() {
        warn!(
            "FERRIS_TENANT_CAS_MAX_BYTES: ignoring {:?}; entries are tenant=n or *=n (bytes)",
            invalid
        );
    }
    limits
}

/// Parses a comma-separated `nodegroup=rate` environment variable, logging
/// entries that do not parse.
fn node_rates_from_env(var: &str) -> std::collections::BTreeMap<String, f64> {
    let raw = rbe_core::env::var(var).unwrap_or_default();
    let (rates, invalid) = parse_node_hourly_rates(&raw);
    if !invalid.is_empty() {
        warn!("{var}: ignoring {invalid:?}; entries are nodegroup=rate");
    }
    rates
}

impl RbeServerConfig {
    /// Configuration from the `FERRIS_*` environment, with the [`Default`]
    /// values for anything unset.
    pub fn from_env() -> Self {
        Self {
            bind_address: rbe_core::env::var("FERRIS_BIND_ADDRESS")
                .unwrap_or_else(|_| "0.0.0.0".to_string()),
            port: parsed_or("FERRIS_PORT", 9094),
            http_port: parsed_or("FERRIS_HTTP_PORT", 8080),
            cache_dir: rbe_core::env::var("FERRIS_CACHE_DIR")
                .unwrap_or_else(|_| "/data".to_string()),
            cas_max_size_gb: parsed_or("FERRIS_CACHE_MAX_SIZE_GB", 100),
            cas_small_reserve_gb: parsed_or("FERRIS_CACHE_SMALL_RESERVE_GB", 0),
            cas_large_blob_bytes: parsed_or("FERRIS_CACHE_LARGE_BLOB_BYTES", 1 << 20),
            ac_max_size_gb: parsed_or("FERRIS_CACHE_AC_MAX_SIZE_GB", 10),
            ac_ttl_secs: parsed_or("FERRIS_CACHE_AC_TTL_SECS", 3600),
            l1_cache_capacity: parsed_or("FERRIS_L1_CACHE_CAPACITY", 100_000),
            l1_cache_ttl_secs: parsed_or("FERRIS_L1_CACHE_TTL_SECS", 3600),
            exec_enabled: parsed_or("FERRIS_EXEC_ENABLED", true),
            local_mode: false,
            cas_s3_bucket: rbe_core::env::non_empty("FERRIS_CAS_S3_BUCKET"),
            cas_s3_prefix: rbe_core::env::var("FERRIS_CAS_S3_PREFIX").unwrap_or_default(),
            cas_s3_backfill_concurrency: parsed_or("FERRIS_CAS_S3_BACKFILL_CONCURRENCY", 16),
            cas_s3_backfill: parsed_or("FERRIS_CAS_S3_BACKFILL", false),
            public_cas_dir: rbe_core::env::non_empty("FERRIS_PUBLIC_CAS_DIR"),
            public_cas_max_size_gb: parsed_or("FERRIS_PUBLIC_CAS_MAX_SIZE_GB", 20),
            public_cas_s3_bucket: rbe_core::env::non_empty("FERRIS_PUBLIC_CAS_S3_BUCKET"),
            public_cas_s3_prefix: rbe_core::env::var("FERRIS_PUBLIC_CAS_S3_PREFIX")
                .unwrap_or_default(),
            tenant_caps: tenant_caps_from_env(),
            tenant_cpu_limits: tenant_cpu_limits_from_env(),
            tenant_cas_limits: tenant_cas_limits_from_env(),
            cas_s3_refresh_after: Some(parsed_or(
                "FERRIS_CAS_S3_REFRESH_AFTER_SECS",
                20 * 24 * 60 * 60,
            ))
            .filter(|secs| *secs > 0)
            .map(Duration::from_secs),
            cas_s3_refresh_every: Duration::from_secs(
                parsed_or("FERRIS_CAS_S3_REFRESH_EVERY_SECS", 24 * 60 * 60).max(60),
            ),
            ui_assets: None,
            bes_journal: parsed_or("FERRIS_BES_JOURNAL", true),
            bes_journal_flush: Duration::from_millis(parsed_or(
                "FERRIS_BES_JOURNAL_FLUSH_MS",
                1000,
            )),
            bes_journal_follow: Duration::from_millis(parsed_or(
                "FERRIS_BES_JOURNAL_FOLLOW_MS",
                1000,
            )),
            bes_archive_sync: Duration::from_secs(parsed_or("FERRIS_BES_ARCHIVE_SYNC_SECS", 600)),
            execution_drain: Duration::from_secs(parsed_or(
                "FERRIS_SHUTDOWN_EXECUTION_DRAIN_SECS",
                5,
            )),
            execution_adoption_window: Duration::from_secs(parsed_or(
                "FERRIS_EXECUTION_ADOPTION_WINDOW_SECS",
                10,
            )),
        }
    }
    /// Configuration for isolated single-user local mode on `127.0.0.1`,
    /// never reading cloud or cluster environment variables.
    pub fn local(
        cache_dir: impl Into<String>,
        port: u16,
        http_port: u16,
        cas_max_size_gb: u64,
    ) -> Self {
        Self {
            bind_address: LOCAL_BIND_ADDRESS.to_string(),
            port,
            http_port,
            cache_dir: cache_dir.into(),
            cas_max_size_gb,
            cas_small_reserve_gb: 0,
            cas_large_blob_bytes: 1 << 20,
            ac_max_size_gb: LOCAL_AC_MAX_SIZE_GB,
            ac_ttl_secs: 3600,
            l1_cache_capacity: LOCAL_L1_CACHE_CAPACITY,
            l1_cache_ttl_secs: 3600,
            exec_enabled: false,
            local_mode: true,
            cas_s3_bucket: None,
            cas_s3_prefix: String::new(),
            cas_s3_backfill_concurrency: 0,
            cas_s3_backfill: false,
            public_cas_dir: None,
            public_cas_max_size_gb: 0,
            public_cas_s3_bucket: None,
            public_cas_s3_prefix: String::new(),
            tenant_caps: TenantCaps::default(),
            tenant_cpu_limits: TenantCpuLimits::default(),
            tenant_cas_limits: TenantCasLimits::default(),
            cas_s3_refresh_after: None,
            cas_s3_refresh_every: Duration::from_secs(24 * 60 * 60),
            ui_assets: None,
            bes_journal: false,
            bes_journal_flush: Duration::from_secs(1),
            bes_journal_follow: Duration::from_secs(1),
            bes_archive_sync: Duration::from_secs(600),
            execution_drain: Duration::ZERO,
            execution_adoption_window: Duration::ZERO,
        }
    }
}

impl Default for RbeServerConfig {
    fn default() -> Self {
        Self {
            bind_address: "0.0.0.0".to_string(),
            port: 9094,
            http_port: 8080,
            cache_dir: "/data".to_string(),
            cas_max_size_gb: 100,
            cas_small_reserve_gb: 0,
            cas_large_blob_bytes: 1 << 20,
            ac_max_size_gb: 10,
            ac_ttl_secs: 3600,
            l1_cache_capacity: 100_000,
            l1_cache_ttl_secs: 3600,
            exec_enabled: true,
            local_mode: false,
            cas_s3_bucket: None,
            cas_s3_prefix: String::new(),
            cas_s3_backfill_concurrency: 16,
            cas_s3_backfill: false,
            public_cas_dir: None,
            public_cas_max_size_gb: 20,
            public_cas_s3_bucket: None,
            public_cas_s3_prefix: String::new(),
            tenant_caps: TenantCaps::default(),
            tenant_cpu_limits: TenantCpuLimits::default(),
            tenant_cas_limits: TenantCasLimits::default(),
            cas_s3_refresh_after: Some(Duration::from_secs(20 * 24 * 60 * 60)),
            cas_s3_refresh_every: Duration::from_secs(24 * 60 * 60),
            ui_assets: None,
            bes_journal: true,
            bes_journal_flush: Duration::from_secs(1),
            bes_journal_follow: Duration::from_secs(1),
            bes_archive_sync: Duration::from_secs(600),
            execution_drain: Duration::from_secs(5),
            execution_adoption_window: Duration::from_secs(10),
        }
    }
}

/// A configured server whose stores are open but not yet loaded; [`run`]
/// starts the listeners and the background warm-ups.
///
/// [`run`]: RbeServer::run
pub struct RbeServer {
    config: RbeServerConfig,
    cas_backend: Arc<DiskBackend>,
    /// What the services read and write for the default namespace:
    /// [`Self::cas_backend`], alone or in front of S3.
    cas: SharedCasBackend,
    /// Tenant-partitioned CAS store routing [`Tenant::shared`] to [`Self::cas`]
    /// and non-shared tenants to isolated public namespaces.
    cas_store: Arc<CasStore>,
    /// The disk-and-S3 CAS and its S3 tier, when S3 is configured.
    cas_tiers: Option<(Arc<TieredBackend>, Arc<ObjectStoreBackend>)>,
    /// The disk-and-S3 Action Cache and its S3 tier, when S3 is configured.
    action_cache_tiers: Option<(Arc<TieredActionCache>, Arc<ObjectActionCache>)>,
    action_cache: Arc<DiskActionCache>,
    /// What the services read and write: [`Self::action_cache`], alone or in
    /// front of S3.
    action_cache_store: Arc<dyn ActionCacheStore>,
    action_cache_log: Arc<ActionCacheLog>,
    proxy_cache: Option<Arc<PullThroughCache>>,
    public_proxy_cache: Option<Arc<PullThroughCache>>,
    metrics: Arc<Metrics>,
    scheduler: Arc<MultiLevelScheduler>,
    state_manager: Arc<StateMachineManager>,
    worker_registry: Arc<WorkerRegistry>,
    results_store: Arc<ResultsStore>,
    execution_engine: Arc<ExecutionEngine>,
    auth_state: Arc<auth::AuthState>,
    cpu_quota: Arc<TenantCpuQuota>,
    bes_config: BesConfig,
    bes_storage: BesStorage,
    github_status: Option<Arc<GitHubStatusService>>,
    graph_store: Arc<GraphStore>,
    live_bus: LiveBus,
    role: Role,
    role_control: Arc<RoleControl>,
    elector: Option<Arc<Elector>>,
    /// The BES journal and archive, when S3 is configured.
    durable_bes: Option<DurableBes>,
}

/// The BES in S3: the journal of live streams and the archive of finished
/// builds, with the ids of the builds to archive as they are written out.
struct DurableBes {
    journal: Arc<Journal>,
    archive: Arc<Archive>,
    evicted: tokio::sync::mpsc::UnboundedReceiver<String>,
}

/// Samples the scheduler queue and the worker fleet into the `rbe_execution_*`
/// and `rbe_worker*` gauges, which drive the worker autoscaler.
fn spawn_execution_load_collector(
    scheduler: Arc<MultiLevelScheduler>,
    registry: Arc<WorkerRegistry>,
    metrics: Arc<Metrics>,
) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(EXECUTION_LOAD_INTERVAL);
        loop {
            interval.tick().await;
            metrics.record_execution_load(scheduler.queued_len(), registry.load());
            metrics.record_tenant_actions(&scheduler.tenant_load());
        }
    });
}

/// Items between two progress lines of an S3 backfill.
const BACKFILL_PROGRESS_EVERY: u64 = 10_000;

/// Counts what one S3 backfill did, for its progress and summary lines.
struct BackfillProgress {
    /// What is being backfilled, as the log lines name it.
    what: &'static str,
    started: std::time::Instant,
    uploaded: AtomicU64,
    evicted: AtomicU64,
    failed: AtomicU64,
    bytes: AtomicU64,
}

impl BackfillProgress {
    fn new(what: &'static str) -> Self {
        Self {
            what,
            started: std::time::Instant::now(),
            uploaded: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    /// Counts one item and returns its metric label; logs every
    /// [`BACKFILL_PROGRESS_EVERY`] items.
    fn record(&self, outcome: BackfillOutcome, bytes: u64) -> &'static str {
        let (counter, label) = match outcome {
            BackfillOutcome::Uploaded => {
                self.bytes.fetch_add(bytes, Relaxed);
                (&self.uploaded, "uploaded")
            }
            BackfillOutcome::Evicted => (&self.evicted, "evicted"),
            BackfillOutcome::Failed => (&self.failed, "failed"),
        };
        counter.fetch_add(1, Relaxed);
        let handled =
            self.uploaded.load(Relaxed) + self.evicted.load(Relaxed) + self.failed.load(Relaxed);
        if handled.is_multiple_of(BACKFILL_PROGRESS_EVERY) {
            info!(
                "S3 backfill of {}: {} handled, {} uploaded ({} bytes)",
                self.what,
                handled,
                self.uploaded.load(Relaxed),
                self.bytes.load(Relaxed)
            );
        }
        label
    }

    fn finish(&self) {
        info!(
            "S3 backfill of {} done in {:?}: {} uploaded ({} bytes), {} evicted meanwhile, {} failed",
            self.what,
            self.started.elapsed(),
            self.uploaded.load(Relaxed),
            self.bytes.load(Relaxed),
            self.evicted.load(Relaxed),
            self.failed.load(Relaxed)
        );
    }
}

/// Uploads to S3 the blobs only the disk holds (see
/// [`TieredBackend::backfill`]), counting each in `rbe_cas_backfill_*`. A
/// failed listing skips it until the next start.
async fn backfill_cas(
    tiered: &TieredBackend,
    remote: &ObjectStoreBackend,
    concurrency: usize,
    metrics: &Metrics,
) {
    let progress = BackfillProgress::new("the CAS");
    let stored = match remote.stored_digests().await {
        Ok(stored) => stored,
        Err(e) => {
            warn!(
                "S3 backfill of the CAS skipped, the bucket listing failed: {}",
                e
            );
            return;
        }
    };
    info!(
        "S3 backfill of the CAS: {} blobs in S3, listed in {:?}; uploading the ones only the disk holds",
        stored.len(),
        progress.started.elapsed()
    );
    tiered
        .backfill(&stored, concurrency, |outcome, size| {
            metrics.record_cas_backfill(progress.record(outcome, size), size);
        })
        .await;
    progress.finish();
}

/// Renews the S3 blobs older than `refresh_after` that the disk used
/// within it (see [`TieredBackend::refresh`]), then uploads again the blobs
/// the disk used within it that S3 no longer lists at all (see
/// [`TieredBackend::reupload_lost`]), counting each in
/// `rbe_cas_s3_refresh_*`. A listing that fails midway ends the round; the
/// next one starts over.
async fn refresh_cas(
    tiered: &TieredBackend,
    remote: &ObjectStoreBackend,
    refresh_after: Duration,
    concurrency: usize,
    metrics: &Metrics,
) {
    let started = std::time::Instant::now();
    let cutoff = std::time::SystemTime::now() - refresh_after;
    let listing_failed = AtomicBool::new(false);
    let stale = remote
        .stored_before(cutoff.into())
        .take_while(|listed| {
            let ok = match listed {
                Ok(_) => true,
                Err(e) => {
                    warn!(
                        "S3 refresh of the CAS stopped, the bucket listing failed: {}",
                        e
                    );
                    listing_failed.store(true, Relaxed);
                    false
                }
            };
            std::future::ready(ok)
        })
        .filter_map(|listed| std::future::ready(listed.ok()));
    let counts: [AtomicU64; 4] = Default::default();
    let uploaded_bytes = AtomicU64::new(0);
    tiered
        .refresh(stale, cutoff, concurrency, |outcome, size| {
            let (slot, label) = match outcome {
                RefreshOutcome::Renewed => (0, "refreshed"),
                RefreshOutcome::Uploaded => (1, "refreshed"),
                RefreshOutcome::Unused => (2, "unused"),
                RefreshOutcome::Failed => (3, "failed"),
            };
            counts[slot].fetch_add(1, Relaxed);
            let uploaded = if outcome == RefreshOutcome::Uploaded {
                size
            } else {
                0
            };
            uploaded_bytes.fetch_add(uploaded, Relaxed);
            metrics.record_cas_refresh(label, uploaded);
        })
        .await;
    let lost = AtomicU64::new(0);
    if !listing_failed.load(Relaxed) {
        match remote.stored_digests().await {
            Ok(stored) => {
                tiered
                    .reupload_lost(
                        &stored,
                        cutoff,
                        concurrency,
                        |outcome, size| match outcome {
                            BackfillOutcome::Uploaded => {
                                lost.fetch_add(1, Relaxed);
                                uploaded_bytes.fetch_add(size, Relaxed);
                                metrics.record_cas_refresh("reuploaded", size);
                            }
                            BackfillOutcome::Evicted => {}
                            BackfillOutcome::Failed => {
                                counts[3].fetch_add(1, Relaxed);
                                metrics.record_cas_refresh("failed", 0);
                            }
                        },
                    )
                    .await;
                metrics.record_cas_refresh_done();
            }
            Err(e) => warn!(
                "S3 refresh of the CAS skipped the blobs S3 lost, the bucket listing failed: {}",
                e
            ),
        }
    }
    info!(
        "S3 refresh of the CAS done in {:?}: {} blobs older than {:?} renewed in place, {} uploaded again ({} bytes), {} in use that S3 had lost uploaded again, {} left to expire, {} failed",
        started.elapsed(),
        counts[0].load(Relaxed),
        refresh_after,
        counts[1].load(Relaxed),
        uploaded_bytes.load(Relaxed),
        lost.load(Relaxed),
        counts[2].load(Relaxed),
        counts[3].load(Relaxed)
    );
}

/// Uploads to S3 the action results only the disk holds (see
/// [`TieredActionCache::backfill`]), counting each in
/// `rbe_action_cache_backfill_total`. A failed listing skips it until the
/// next start.
async fn backfill_action_cache(
    tiered: &TieredActionCache,
    remote: &ObjectActionCache,
    concurrency: usize,
    metrics: &Metrics,
) {
    let progress = BackfillProgress::new("the Action Cache");
    let stored = match remote.stored_hashes().await {
        Ok(stored) => stored,
        Err(e) => {
            warn!(
                "S3 backfill of the Action Cache skipped, the bucket listing failed: {}",
                e
            );
            return;
        }
    };
    info!(
        "S3 backfill of the Action Cache: {} results in S3, listed in {:?}; uploading the ones only the disk holds",
        stored.len(),
        progress.started.elapsed()
    );
    tiered
        .backfill(&stored, concurrency, |outcome, size| {
            metrics.record_action_cache_backfill(progress.record(outcome, size));
        })
        .await;
    progress.finish();
}

fn spawn_cas_stats_collector(backend: Arc<DiskBackend>, metrics: Arc<Metrics>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(CAS_STATS_INTERVAL);
        loop {
            interval.tick().await;
            let size = backend.size_bytes();
            let entries = backend.count_entries().await;
            metrics.record_cas_stats(size, entries);
        }
    });
}

/// Persists the proxy's in-memory download counters every
/// [`DOWNLOAD_FLUSH_INTERVAL`]; serving never pays a disk write for them.
fn spawn_download_flusher(proxy: Arc<PullThroughCache>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(DOWNLOAD_FLUSH_INTERVAL);
        loop {
            interval.tick().await;
            proxy.flush_downloads().await;
        }
    });
}

/// Keepalive, timeout and flow-control settings of the gRPC listener, from
/// the `FERRIS_TCP_KEEPALIVE_SECS`, `FERRIS_HTTP2_*` and `FERRIS_REQUEST_TIMEOUT_SECS`
/// environment.
///
/// The windows are fixed rather than adaptive by default: h2 sheds a
/// connection (`GOAWAY ENHANCE_YOUR_CALM "too_many_data_frames"`) once the
/// small DATA frames it holds unread exceed half the connection window, and
/// the adaptive window starts at 64 KiB. A worker that starts with a full
/// queue sends hundreds of small CAS requests at once and lost every read on
/// its connection to that limit.
struct GrpcTransport {
    tcp_keepalive_secs: u64,
    http2_keepalive_interval_secs: u64,
    http2_keepalive_timeout_secs: u64,
    request_timeout_secs: u64,
    http2_adaptive_window: bool,
    http2_connection_window_bytes: u32,
    http2_stream_window_bytes: u32,
    tls_from_env: bool,
}

impl GrpcTransport {
    fn from_env() -> Self {
        Self {
            tcp_keepalive_secs: parsed_or("FERRIS_TCP_KEEPALIVE_SECS", 60),
            http2_keepalive_interval_secs: parsed_or("FERRIS_HTTP2_KEEPALIVE_INTERVAL_SECS", 60),
            http2_keepalive_timeout_secs: parsed_or("FERRIS_HTTP2_KEEPALIVE_TIMEOUT_SECS", 30),
            request_timeout_secs: parsed_or("FERRIS_REQUEST_TIMEOUT_SECS", 600),
            http2_adaptive_window: rbe_core::env::var("FERRIS_HTTP2_ADAPTIVE_WINDOW")
                .map(|s| s == "true" || s == "1")
                .unwrap_or(false),
            http2_connection_window_bytes: parsed_or(
                "FERRIS_HTTP2_CONNECTION_WINDOW_BYTES",
                16 << 20,
            ),
            http2_stream_window_bytes: parsed_or("FERRIS_HTTP2_STREAM_WINDOW_BYTES", 4 << 20),
            tls_from_env: true,
        }
    }

    /// Plaintext loopback transport settings for local mode, never reading the
    /// process environment.
    fn local() -> Self {
        Self {
            tcp_keepalive_secs: 60,
            http2_keepalive_interval_secs: 60,
            http2_keepalive_timeout_secs: 30,
            request_timeout_secs: 600,
            http2_adaptive_window: false,
            http2_connection_window_bytes: 16 << 20,
            http2_stream_window_bytes: 4 << 20,
            tls_from_env: false,
        }
    }

    /// A tonic server builder with these settings, serving TLS when enabled
    /// and both `FERRIS_TLS_CERT` and `FERRIS_TLS_KEY` hold PEM data, and
    /// plaintext otherwise.
    fn server_builder(&self) -> Result<Server, Box<dyn std::error::Error>> {
        info!("HTTP/2 Configuration: tcp_keepalive={}s, http2_interval={}s, http2_timeout={}s, request_timeout={}s, adaptive_window={}, connection_window={}, stream_window={}",
              self.tcp_keepalive_secs, self.http2_keepalive_interval_secs, self.http2_keepalive_timeout_secs,
              self.request_timeout_secs, self.http2_adaptive_window,
              self.http2_connection_window_bytes, self.http2_stream_window_bytes);

        let builder = Server::builder()
            .tcp_keepalive(Some(Duration::from_secs(self.tcp_keepalive_secs)))
            .tcp_nodelay(true)
            .http2_keepalive_interval(Some(Duration::from_secs(
                self.http2_keepalive_interval_secs,
            )))
            .http2_keepalive_timeout(Some(Duration::from_secs(self.http2_keepalive_timeout_secs)))
            .http2_adaptive_window(Some(self.http2_adaptive_window))
            .initial_connection_window_size(self.http2_connection_window_bytes)
            .initial_stream_window_size(self.http2_stream_window_bytes)
            .timeout(Duration::from_secs(self.request_timeout_secs));

        if !self.tls_from_env {
            info!("Running without TLS (local plaintext mode)");
            return Ok(builder);
        }
        let (Ok(cert_pem), Ok(key_pem)) = (
            rbe_core::env::var("FERRIS_TLS_CERT"),
            rbe_core::env::var("FERRIS_TLS_KEY"),
        ) else {
            info!("Running without TLS (plaintext mode)");
            return Ok(builder);
        };
        info!("Configuring TLS with provided certificates");
        let identity = Identity::from_pem(cert_pem.as_bytes(), key_pem.as_bytes());
        let builder = builder
            .tls_config(ServerTlsConfig::new().identity(identity))
            .map_err(|e| format!("Failed to configure TLS: {}", e))?;
        info!("TLS enabled successfully");
        Ok(builder)
    }
}

impl RbeServer {
    /// Opens every store under [`RbeServerConfig::cache_dir`] without
    /// scanning it; loading their state from disk is deferred to [`run`].
    ///
    /// [`run`]: RbeServer::run
    pub async fn new(config: RbeServerConfig) -> Result<Self, Box<dyn std::error::Error>> {
        if config.local_mode {
            let ip: std::net::IpAddr = config.bind_address.parse().map_err(|e| {
                format!(
                    "local mode bind_address {:?} must be a loopback IP address: {e}",
                    config.bind_address
                )
            })?;
            if !ip.is_loopback() {
                return Err(format!(
                    "local mode only allows loopback bind addresses (e.g. 127.0.0.1), got {}",
                    config.bind_address
                )
                .into());
            }
        }

        let metrics = Arc::new(Metrics::new());
        let cas_backend = Arc::new(
            DiskBackend::with_max_size(format!("{}/cas", config.cache_dir), config.cas_max_size_gb)
                .await
                .map_err(|e| format!("Failed to initialize CAS backend: {}", e))?
                .with_small_blob_reserve(
                    config.cas_large_blob_bytes,
                    config.cas_small_reserve_gb << 30,
                ),
        );
        let action_cache = Arc::new(
            DiskActionCache::new(
                format!("{}/ac", config.cache_dir),
                config.ac_max_size_gb,
                Duration::from_secs(config.ac_ttl_secs),
                config.l1_cache_capacity,
                Duration::from_secs(config.l1_cache_ttl_secs),
            )
            .await
            .map_err(|e| format!("Failed to initialize ActionCache backend: {}", e))?,
        );
        let mut cas: SharedCasBackend = cas_backend.clone();
        let mut cas_tiers = None;
        let mut action_cache_tiers = None;
        let mut action_cache_store: Arc<dyn ActionCacheStore> = action_cache.clone();
        if !config.local_mode {
            if let Some(bucket) = &config.cas_s3_bucket {
                let remote = ObjectStoreBackend::s3_from_env(bucket, config.cas_s3_prefix.clone())
                    .map_err(|e| format!("Failed to initialize the S3 CAS tier: {}", e))?;
                remote
                    .check_access()
                    .await
                    .map_err(|e| format!("S3 CAS tier s3://{bucket} is not usable: {}", e))?;
                info!(
                    "CAS and ActionCache tiers: s3://{}/{}{{cas,ac}}/",
                    bucket, config.cas_s3_prefix
                );
                let remote_action_cache = Arc::new(remote.action_cache());
                let mut tiered_action_cache =
                    TieredActionCache::new(action_cache.clone(), remote_action_cache.clone());
                if let Some(after) = config.cas_s3_refresh_after {
                    tiered_action_cache = tiered_action_cache.with_renewal(after);
                }
                let tiered_action_cache = Arc::new(tiered_action_cache);
                action_cache_store = tiered_action_cache.clone();
                action_cache_tiers = Some((tiered_action_cache, remote_action_cache));
                let remote = Arc::new(remote);
                let mut tiered_backend = TieredBackend::new(cas_backend.clone(), remote.clone())
                    .with_metrics(metrics.clone());
                if let Some(after) = config.cas_s3_refresh_after {
                    tiered_backend = tiered_backend.with_remote_renewal(after);
                }
                let tiered = Arc::new(tiered_backend);
                cas = tiered.clone();
                cas_tiers = Some((tiered, remote));
            }
        }
        info!(
            "Cache opened at {} (cas_max_gb={} cas_small_reserve_gb={} ac_max_gb={} ac_ttl_secs={} local_mode={})",
            config.cache_dir,
            config.cas_max_size_gb,
            config.cas_small_reserve_gb,
            config.ac_max_size_gb,
            config.ac_ttl_secs,
            config.local_mode
        );

        let (proxy_cache, public_proxy_cache) = if config.local_mode {
            (None, None)
        } else {
            let mut proxy_config = ProxyConfig::from_env();
            if rbe_core::env::var(rbe_proxy::config::ENV_DIR).is_err() {
                proxy_config.dir = PathBuf::from(&config.cache_dir).join("proxy");
            }
            let proxy_cache = PullThroughCache::new(proxy_config, metrics.clone())
                .await
                .map_err(|e| format!("Failed to initialize pull-through cache: {}", e))?;

            let mut public_proxy_config = ProxyConfig::public_from_env();
            if rbe_core::env::var(rbe_proxy::config::ENV_PUBLIC_DIR).is_err() {
                public_proxy_config.dir = PathBuf::from(&config.cache_dir).join("public-proxy");
            }
            let public_proxy_cache = PullThroughCache::new(public_proxy_config, metrics.clone())
                .await
                .map_err(|e| format!("Failed to initialize public pull-through cache: {}", e))?;

            (Some(proxy_cache), Some(public_proxy_cache))
        };

        let scheduler =
            Arc::new(MultiLevelScheduler::new().with_tenant_caps(config.tenant_caps.clone()));
        let state_manager = Arc::new(StateMachineManager::new());
        let worker_registry = Arc::new(WorkerRegistry::new());
        let results_store = Arc::new(ResultsStore::new());
        let action_cache_log = Arc::new(ActionCacheLog::new());

        let (role_control, role, elector) = if config.local_mode {
            let (control, role) = Role::new(true);
            (control, role, None)
        } else {
            match ElectionConfig::from_env().map_err(|e| format!("Leader election: {e}"))? {
                Some(election) => {
                    info!(
                        "Leader election on lease {}/{} as {}",
                        election.namespace, election.lease, election.identity
                    );
                    let (control, role) = Role::new(false);
                    let elector = Elector::new(election, &config.cache_dir)
                        .map_err(|e| format!("Leader election client: {e}"))?;
                    (control, role, Some(Arc::new(elector)))
                }
                None => {
                    let (control, role) = Role::new(true);
                    (control, role, None)
                }
            }
        };

        let (auth_state, status_backend) = if config.local_mode {
            (
                Arc::new(auth::AuthState::disabled().with_metrics(metrics.clone())),
                None,
            )
        } else {
            let (status_store, status_prefix): (Arc<dyn object_store::ObjectStore>, String) =
                match cas_tiers.as_ref() {
                    Some((_, remote)) => (remote.store(), remote.prefix().to_string()),
                    None => {
                        let root = PathBuf::from(&config.cache_dir).join("github-status");
                        std::fs::create_dir_all(&root)?;
                        (
                            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(root)?),
                            String::new(),
                        )
                    }
                };
            let auth_state = Arc::new(
                auth::AuthState::try_from_env()?
                    .with_ci_revocation_store(status_store.clone(), status_prefix.clone())
                    .with_metrics(metrics.clone()),
            );
            (auth_state, Some((status_store, status_prefix)))
        };

        let public_cas_config = if config.local_mode {
            PublicCasConfig {
                disk_dir: None,
                disk_max_bytes_per_tenant: 0,
                remote: None,
                byte_limits: TenantCasLimits::default(),
                dynamic_limit: None,
                refresh_after: None,
                metrics: Some(metrics.clone()),
            }
        } else {
            let (public_cas_remote, public_cas_unavailable) = match &config.public_cas_s3_bucket {
                Some(bucket) => {
                    match ObjectStoreBackend::s3_from_env(
                        bucket,
                        config.public_cas_s3_prefix.clone(),
                    ) {
                        Ok(remote) => match remote.check_access().await {
                            Ok(()) => {
                                info!(
                                    "Public tenant CAS S3 tier: s3://{}/{}<tenant>/cas/",
                                    bucket, config.public_cas_s3_prefix
                                );
                                (Some(Arc::new(remote)), false)
                            }
                            Err(e) => {
                                warn!(
                                    "Public S3 CAS tier s3://{bucket} is not usable ({e}); degrading public tenant CAS while keeping shared CAS available"
                                );
                                (None, true)
                            }
                        },
                        Err(e) => {
                            warn!(
                                "Failed to initialize public S3 CAS tier s3://{bucket} ({e}); degrading public tenant CAS while keeping shared CAS available"
                            );
                            (None, true)
                        }
                    }
                }
                None => (None, false),
            };
            let public_cas_dir = if public_cas_unavailable && config.public_cas_max_size_gb == 0 {
                None
            } else {
                Some(
                    config
                        .public_cas_dir
                        .as_ref()
                        .map(PathBuf::from)
                        .unwrap_or_else(|| PathBuf::from(&config.cache_dir).join("public-cas")),
                )
            };
            PublicCasConfig {
                disk_dir: public_cas_dir,
                disk_max_bytes_per_tenant: config.public_cas_max_size_gb.saturating_mul(1 << 30),
                remote: public_cas_remote,
                byte_limits: config.tenant_cas_limits.clone(),
                dynamic_limit: Some({
                    let auth = auth_state.clone();
                    Arc::new(move |tenant: &Tenant| auth.github_cas_limit_bytes(tenant))
                }),
                refresh_after: config.cas_s3_refresh_after,
                metrics: Some(metrics.clone()),
            }
        };
        let cas_store = Arc::new(CasStore::new(cas.clone(), public_cas_config));
        let cpu_quota = Arc::new(
            TenantCpuQuota::new(config.tenant_cpu_limits.clone()).with_dynamic_limit({
                let auth = auth_state.clone();
                Arc::new(move |tenant: &Tenant| auth.github_cpu_limit_minutes(tenant))
            }),
        );

        let recorder = execution_service::ActionRecorder::with_store(
            action_cache_store.clone(),
            cas_store.clone(),
        )
        .with_metrics(metrics.clone())
        .with_action_cache_log(action_cache_log.clone());
        let execution_engine = ExecutionEngine::new(
            scheduler.clone(),
            worker_registry.clone(),
            state_manager.clone(),
            results_store.clone(),
            Arc::new(recorder),
        )
        .with_metrics(metrics.clone())
        .with_cpu_quota(cpu_quota.clone());
        let execution_engine = Arc::new(match &elector {
            Some(_) => execution_engine
                .with_adoption_window(role.watch_leader(), config.execution_adoption_window),
            None => execution_engine,
        });

        let bes_config = if config.local_mode {
            BesConfig::local(PathBuf::from(&config.cache_dir).join("bes"))
        } else {
            let mut bes_config = BesConfig::from_env();
            if rbe_core::env::var("FERRIS_BES_DATA_DIR").is_err() {
                bes_config.data_dir = PathBuf::from(&config.cache_dir).join("bes");
            }
            bes_config
        };
        let live_bus = LiveBus::new();
        let mut bes_storage = BesStorage::new(bes_config.clone())
            .await?
            .with_action_cache_log(action_cache_log.clone())
            .with_live_bus(live_bus.clone())
            .with_metrics(metrics.clone())
            .with_role(role.clone());
        info!("BES storage opened at {:?}", bes_config.data_dir);

        let github_status = match status_backend {
            Some((status_store, status_prefix)) => {
                let service = Arc::new(
                    GitHubStatusService::from_env(
                        bes_storage.clone(),
                        role.clone(),
                        status_store,
                        status_prefix,
                        {
                            let auth = auth_state.clone();
                            Arc::new(move |repository, repository_id| {
                                auth.github_tenant_for_repository(repository, repository_id)
                            })
                        },
                        {
                            let auth = auth_state.clone();
                            Arc::new(move |tenant| auth.is_tenant_disabled(tenant))
                        },
                        metrics.clone(),
                    )?
                    .with_native_ci_target({
                        let auth = auth_state.clone();
                        Arc::new(move |tenant| {
                            auth.github_native_ci_default_branch(tenant)
                                .map(|default_branch| NativeCiTenantTarget { default_branch })
                        })
                    }),
                );
                bes_storage = bes_storage.with_build_observer({
                    let service = service.clone();
                    move |summary| {
                        let service = service.clone();
                        async move { service.observe_build(&summary).await }
                    }
                });
                Some(service)
            }
            None => None,
        };

        let mut durable_bes = None;
        if let Some((_, remote)) = cas_tiers.as_ref().filter(|_| config.bes_journal) {
            let (evicted_tx, evicted) = tokio::sync::mpsc::unbounded_channel();
            bes_storage = bes_storage.with_annex_export().with_evicted(evicted_tx);
            let archive = Arc::new(Archive::new(
                remote.store(),
                remote.prefix(),
                bes_config.clone(),
            ));
            let writer = std::env::var("POD_NAME")
                .or_else(|_| std::env::var("HOSTNAME"))
                .unwrap_or_else(|_| "ferris".to_string());
            let journal = Arc::new(Journal::new(
                remote.store(),
                remote.prefix(),
                &writer,
                bes_storage.clone(),
                archive.clone(),
            ));
            info!(
                "BES journal and archive: s3://{}/{}bes/{{log,archive}}/",
                config.cas_s3_bucket.as_deref().unwrap_or_default(),
                remote.prefix()
            );
            durable_bes = Some(DurableBes {
                journal,
                archive,
                evicted,
            });
        }

        let graph_remote = cas_tiers
            .as_ref()
            .map(|(_, remote)| GraphRemote::new(remote.store(), remote.prefix()));
        let graph_config = if config.local_mode {
            GraphStoreConfig::local(PathBuf::from(&config.cache_dir).join("graphs"))
        } else {
            GraphStoreConfig::from_env(PathBuf::from(&config.cache_dir).join("graphs"))
        };
        let graph_store = GraphStore::new(graph_config, graph_remote);

        Ok(Self {
            config,
            cas_backend,
            cas,
            cas_store,
            cas_tiers,
            action_cache_tiers,
            action_cache,
            action_cache_store,
            action_cache_log,
            proxy_cache,
            public_proxy_cache,
            metrics,
            scheduler,
            state_manager,
            worker_registry,
            results_store,
            execution_engine,
            auth_state,
            cpu_quota,
            bes_config,
            bes_storage,
            github_status,
            graph_store,
            live_bus,
            role,
            role_control: Arc::new(role_control),
            elector,
            durable_bes,
        })
    }

    /// Serves until `SIGTERM` or Ctrl-C.
    ///
    /// On the signal both listeners stop accepting and in-flight requests get
    /// up to [`SHUTDOWN_DRAIN_SECS`] to finish; pending proxy download counts
    /// are then flushed. A listener that stops on its own is an error and
    /// ends the process rather than leaving the other port serving alone.
    pub async fn run(self) -> Result<(), Box<dyn std::error::Error>> {
        self.run_with_shutdown(shutdown_signal(), None).await
    }

    /// Serves until `shutdown` resolves, optionally reporting the bound gRPC
    /// and HTTP listener addresses once both sockets are listening.
    pub async fn run_with_shutdown<F>(
        mut self,
        shutdown: F,
        on_bind: Option<tokio::sync::oneshot::Sender<BoundAddrs>>,
    ) -> Result<(), Box<dyn std::error::Error>>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let addr: SocketAddr =
            format!("{}:{}", self.config.bind_address, self.config.port).parse()?;
        let local_mode = self.config.local_mode;

        info!(
            "FerrisBuild listening on {} (exec_enabled={}, local_mode={}, embedded_ui={})",
            addr,
            self.config.exec_enabled,
            local_mode,
            self.config.ui_assets.is_some()
        );

        let metrics = self.metrics.clone();
        metrics.clone().spawn_process_collector();
        spawn_cas_stats_collector(self.cas_backend.clone(), metrics.clone());
        if self.config.exec_enabled {
            self.execution_engine.clone().spawn();
            info!("ExecutionEngine started");
            spawn_execution_load_collector(
                self.scheduler.clone(),
                self.worker_registry.clone(),
                metrics.clone(),
            );
        }
        if !local_mode {
            spot::spawn_from_env(self.role.clone(), metrics.clone());
            match autoscale::AutoscaleConfig::from_env() {
                Ok(None) => {}
                Ok(Some(config)) => match autoscale::KubeFleet::new(&config) {
                    Ok(fleet) => {
                        nodes::spawn_from_env(&config, self.role.clone(), self.metrics.clone());
                        tokio::spawn(autoscale::run(
                            config,
                            fleet,
                            self.role.clone(),
                            self.scheduler.clone(),
                            self.worker_registry.clone(),
                            metrics.clone(),
                        ));
                    }
                    Err(e) => error!("autoscaler disabled: no Kubernetes API: {e:#}"),
                },
                Err(e) => error!("autoscaler disabled: {e:#}"),
            }
        }

        let readiness = Arc::new(Readiness::new());
        let durable_bes = self.durable_bes.take();
        let journal = durable_bes.as_ref().map(|d| d.journal.clone());
        if let Some(service) = self.github_status.clone() {
            tokio::spawn(async move { service.run().await });
        }
        self.spawn_warm_ups(readiness.clone(), durable_bes.as_ref());
        if let Some(durable) = durable_bes {
            spawn_archiver(durable, self.role.clone());
        }
        spawn_leader_gauge(self.role.clone(), metrics.clone());
        spawn_graph_catalog_sync(self.graph_store.clone(), self.role.clone(), metrics.clone());
        if let Some(elector) = &self.elector {
            tokio::spawn(
                elector
                    .clone()
                    .run(self.role_control.clone(), readiness.clone()),
            );
        }

        if let Some(proxy) = self.proxy_cache.as_ref().filter(|p| p.config().enabled) {
            spawn_download_flusher(proxy.clone());
        }
        if let Some(proxy) = self
            .public_proxy_cache
            .as_ref()
            .filter(|p| p.config().enabled)
        {
            spawn_download_flusher(proxy.clone());
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let elector = self.elector.clone();
        let control = self.role_control.clone();
        let scheduler = self.scheduler.clone();
        let registry = self.worker_registry.clone();
        let execution_drain = self.config.execution_drain;
        tokio::spawn(async move {
            let handed_over = async {
                match &elector {
                    Some(elector) => elector.handed_over().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = shutdown => info!("Shutdown signal received"),
                _ = handed_over => info!("Shutting down to hand over the lease"),
            }
            if let Some(elector) = &elector {
                elector.release().await;
            }
            control.set_leader(false);
            control.drain();
            if !execution_drain.is_zero() {
                drain_executions(&scheduler, &registry, execution_drain).await;
            }
            control.close();
            info!("Long-lived streams closed; draining connections");
            let _ = shutdown_tx.send(true);
        });

        let auth_state = self.auth_state.clone();
        let tenant_disabled: auth::TenantDisabledFn = {
            let auth = auth_state.clone();
            Arc::new(move |tenant: &Tenant| auth.is_tenant_disabled(tenant))
        };
        let public_tenant: auth::PublicTenantFn = {
            let auth = auth_state.clone();
            Arc::new(move |tenant: &Tenant| auth.is_public_tenant(tenant))
        };
        let cas = self.cas.clone();
        let cas_store = self.cas_store.clone();
        let action_cache_store = self.action_cache_store.clone();
        let byte_stream_service =
            byte_stream::ByteStreamService::with_store(cas_store.clone(), metrics.clone())
                .with_tenant_disabled(tenant_disabled.clone());
        let result_verifier = Arc::new(action_cache_service::ResultVerifier::with_store(
            cas_store.clone(),
        ));
        let action_cache_service = action_cache_service::ActionCacheService::with_verifier(
            action_cache_store.clone(),
            result_verifier.clone(),
            metrics.clone(),
        )
        .with_log(self.action_cache_log.clone())
        .with_tenant_disabled(tenant_disabled.clone());
        let cas_service = cas_service::CasService::with_store(cas_store.clone(), metrics.clone())
            .with_tenant_disabled(tenant_disabled.clone());
        let capabilities_service = capabilities_service::CapabilitiesService::new(
            self.config.exec_enabled,
            metrics.clone(),
        );

        let auth_config = auth_state.config();
        info!(
            "Auth: http={} grpc={} issuer={} github_issuer={} github_repos={} allowed_clients={:?} required_role={:?} required_group={:?}",
            if auth_config.enabled {
                "enforced"
            } else {
                "open"
            },
            if auth_config.grpc_enabled {
                "enforced"
            } else {
                "open"
            },
            auth_config.issuer.as_deref().unwrap_or("none"),
            auth_config
                .github_oidc
                .as_ref()
                .map_or("none", |gh| gh.issuer.as_str()),
            auth_config
                .github_oidc
                .as_ref()
                .map_or(0, |gh| gh.repos.len()),
            auth_config.allowed_clients,
            auth_config.required_role,
            auth_config.required_group
        );
        if auth_config.grpc_enabled && auth_config.worker_tokens.is_empty() {
            warn!(
                "gRPC auth is enforced but FERRIS_AUTH_WORKER_TOKENS is empty: no worker can connect"
            );
        }
        let transport = if local_mode {
            GrpcTransport::local()
        } else {
            GrpcTransport::from_env()
        };
        let grpc_listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| format!("Failed to bind {addr}: {e}"))?;
        let bound_grpc_addr = grpc_listener.local_addr()?;
        let incoming = ClosingIncoming::new(
            TcpIncoming::from_listener(
                grpc_listener,
                true,
                Some(Duration::from_secs(transport.tcp_keepalive_secs)),
            )
            .map_err(|e| format!("Failed to configure gRPC listener {bound_grpc_addr}: {e}"))?,
            shutdown_rx.clone(),
        );
        let mut server_builder = transport
            .server_builder()?
            .layer(auth::GrpcAuthLayer::new(auth_state.clone()));

        let mut bes_service = BesService::new(self.bes_storage.clone())
            .with_role(self.role.clone())
            .with_tenant_disabled(tenant_disabled.clone());
        if let Some(journal) = journal {
            bes_service = bes_service.with_journal(journal, self.config.bes_journal_flush);
        }
        let mut grpc_router = if local_mode {
            server_builder
                .add_service(byte_stream_service.into_local_service())
                .add_service(action_cache_service.into_local_service())
                .add_service(cas_service.into_local_service())
                .add_service(capabilities_service.into_local_service())
                .add_service(bes_service.into_local_service())
        } else {
            server_builder
                .add_service(byte_stream_service.into_service())
                .add_service(action_cache_service.into_service())
                .add_service(cas_service.into_service())
                .add_service(capabilities_service.into_service())
                .add_service(bes_service.into_service())
        };
        if self.config.exec_enabled {
            let critical_actions = if local_mode {
                critical_actions::CriticalActions::default()
            } else {
                let actions = critical_actions::CriticalActions::from_env()?;
                if !actions.is_empty() {
                    info!("Critical actions: {:?}", actions);
                }
                actions
            };
            let execution_service = if local_mode {
                execution_service::ExecutionService::local_with_store(
                    self.scheduler.clone(),
                    self.state_manager.clone(),
                    action_cache_store,
                    self.results_store.clone(),
                    cas_store.clone(),
                )
            } else {
                execution_service::ExecutionService::with_store(
                    self.scheduler.clone(),
                    self.state_manager.clone(),
                    action_cache_store,
                    self.results_store.clone(),
                    cas_store.clone(),
                )
            }
            .with_critical_actions(critical_actions)
            .with_verifier(result_verifier)
            .with_metrics(metrics.clone())
            .with_action_cache_log(self.action_cache_log.clone())
            .with_role(self.role.clone())
            .with_cpu_quota(self.cpu_quota.clone())
            .with_tenant_disabled(tenant_disabled.clone())
            .with_public_tenant(public_tenant.clone());
            let mut worker_service = worker_service::WorkerServiceImpl::new(
                self.worker_registry.clone(),
                self.execution_engine.clone(),
            )
            .with_role(self.role.clone());
            if local_mode {
                worker_service = worker_service
                    .with_cas_endpoint(format!("http://127.0.0.1:{}", bound_grpc_addr.port()));
                grpc_router = grpc_router
                    .add_service(execution_service.into_local_service())
                    .add_service(worker_service.into_local_service());
            } else {
                grpc_router = grpc_router
                    .add_service(execution_service.into_service())
                    .add_service(worker_service.into_service());
            }
        }
        if let Some(proxy_cache) = &self.proxy_cache {
            let mut remote_asset_service = remote_asset_service::RemoteAssetService::new(
                proxy_cache.clone(),
                self.cas_backend.clone(),
                metrics.clone(),
            )
            .with_cas_store(cas_store.clone())
            .with_tenant_disabled(tenant_disabled)
            .with_public_tenant(public_tenant);
            if let Some(public_proxy_cache) = &self.public_proxy_cache {
                remote_asset_service =
                    remote_asset_service.with_public_cache(public_proxy_cache.clone());
            }
            if let Some((tiered, _)) = &self.cas_tiers {
                remote_asset_service = remote_asset_service.with_remote_tier(tiered.clone());
            }
            grpc_router = grpc_router.add_service(remote_asset_service.into_service());
        }
        let grpc =
            grpc_router.serve_with_incoming_shutdown(incoming, stop_when(shutdown_rx.clone()));

        let http_addr: SocketAddr =
            format!("{}:{}", self.config.bind_address, self.config.http_port).parse()?;
        self.live_bus.watch_workers(self.worker_registry.clone());
        let warm_leases =
            Arc::new(rbe_bes::lease::WarmLeases::default().with_metrics(self.metrics.clone()));
        let sandboxes = if local_mode {
            None
        } else {
            let edition = edition::Edition::from_env()?;
            info!("edition: {}", edition.name());
            match edition.warm_images("producer jobs", snapshot::SnapshotConfig::from_env()) {
                Ok(None) => {}
                Ok(Some(config)) => match Kube::in_cluster() {
                    Ok(kube) => {
                        nodes::spawn_for_jobs(&config, self.role.clone(), self.metrics.clone());
                        nodes::spawn_for_oss_jobs(&config, self.role.clone(), self.metrics.clone());
                        warm_leases.await_restore();
                        tokio::spawn(snapshot::run(
                            config,
                            kube,
                            self.role.clone(),
                            self.bes_storage.clone(),
                            warm_leases.clone(),
                            snapshot::ImageStore {
                                action_cache: self.action_cache_store.clone(),
                                remote: self
                                    .action_cache_tiers
                                    .as_ref()
                                    .map(|(_, remote)| remote.clone()),
                                cas: cas_store.clone(),
                                metrics: self.metrics.clone(),
                                renewal: self
                                    .cas_tiers
                                    .as_ref()
                                    .zip(self.config.cas_s3_refresh_after)
                                    .map(|((_, s3), after)| snapshot::ImageRenewal {
                                        s3: s3.clone(),
                                        after,
                                        every: self.config.cas_s3_refresh_every,
                                    }),
                            },
                            {
                                let auth = self.auth_state.clone();
                                Arc::new(move |tenant: &Tenant| {
                                    auth.is_warm_runners_allowed(tenant)
                                })
                            },
                        ));
                    }
                    Err(e) => error!("producer jobs disabled: no Kubernetes API: {e:#}"),
                },
                Err(e) => error!("producer jobs disabled: {e:#}"),
            }
            match edition.warm_images("prefetch jobs", prefetch::PrefetchConfig::from_env()) {
                Ok(None) => {}
                Ok(Some(config)) => match Kube::in_cluster() {
                    Ok(kube) => {
                        tokio::spawn(prefetch::run(
                            config,
                            kube,
                            self.role.clone(),
                            self.bes_storage.clone(),
                            warm_leases.clone(),
                        ));
                    }
                    Err(e) => error!("prefetch jobs disabled: no Kubernetes API: {e:#}"),
                },
                Err(e) => error!("prefetch jobs disabled: {e:#}"),
            }
            match sandbox::SandboxConfig::from_env() {
                Ok(None) => None,
                Ok(Some(config)) => match Kube::in_cluster() {
                    Ok(kube) => {
                        nodes::spawn_for_oss_ci(&config, self.role.clone(), self.metrics.clone());
                        let sandboxes = Arc::new(
                            sandbox::Sandboxes::new(config, kube)
                                .with_metrics(self.metrics.clone()),
                        );
                        tokio::spawn(sandbox::reap(sandboxes.clone(), self.role.clone()));
                        Some(sandboxes)
                    }
                    Err(e) => {
                        error!("sandboxes disabled: no Kubernetes API: {e:#}");
                        None
                    }
                },
                Err(e) => {
                    error!("sandboxes disabled: {e:#}");
                    None
                }
            }
        };
        let mut bes_api = BesApi::new(self.bes_storage.clone(), self.bes_config.clone())
            .with_leases(warm_leases)
            .with_cas_store(cas_store)
            .with_tenant_disabled({
                let auth = self.auth_state.clone();
                Arc::new(move |tenant: &Tenant| auth.is_tenant_disabled(tenant))
            })
            .with_workers(self.worker_registry.clone())
            .with_metrics(self.metrics.clone())
            .with_graph_store(self.graph_store.clone());
        if let Some(proxy) = &self.proxy_cache {
            bes_api = bes_api.with_proxy(proxy.clone());
        }
        if let Some(github_status) = &self.github_status {
            bes_api = bes_api.with_github_status(github_status.clone());
        }
        if !local_mode {
            bes_api = bes_api
                .with_prometheus(PrometheusClient::from_env())
                .with_node_hourly_rates(node_rates_from_env(ENV_NODE_HOURLY_RATES))
                .with_node_ondemand_hourly_rates(node_rates_from_env(
                    ENV_NODE_ONDEMAND_HOURLY_RATES,
                ));
        }
        if let Some((_, remote)) = &self.cas_tiers {
            bes_api = bes_api.with_blob_store(remote.clone());
        }
        if let Some(sandboxes) = sandboxes {
            if let Some(github_status) = self.github_status.as_ref() {
                if self.auth_state.native_ci_keys().is_some() {
                    let orchestrator = rbe_github_ci::NativeCiOrchestrator::new(
                        rbe_github_ci::NativeCiDependencies {
                            role: self.role.clone(),
                            github_status: github_status.clone(),
                            sandboxes: sandboxes.clone(),
                            policy: {
                                let auth = self.auth_state.clone();
                                Arc::new(move |tenant: &Tenant| {
                                    auth.github_native_ci_policy(tenant)
                                })
                            },
                            tokens: Arc::new(AuthNativeCiTokens(self.auth_state.clone())),
                            metrics: self.metrics.clone(),
                        },
                    );
                    tokio::spawn(async move { orchestrator.run().await });
                }
            }
            bes_api = bes_api.with_sandboxes(sandboxes);
        }
        let mut unary = probes::router(metrics.clone(), readiness)
            .merge(bes_api.unary_router())
            .merge(rbe_bes::live::router(
                self.live_bus.clone(),
                self.worker_registry.clone(),
                self.bes_storage.clone(),
            ))
            .merge(rbe_mcp::router(
                self.bes_storage.clone(),
                Some(cas.clone()),
                Some(self.worker_registry.clone()),
                self.proxy_cache.clone(),
                metrics.clone(),
            ));
        if let Some(proxy_cache) = &self.proxy_cache {
            let proxy_state = Arc::new(ProxyState {
                cache: proxy_cache.clone(),
                metrics: metrics.clone(),
            });
            unary = unary.merge(rbe_proxy::router(proxy_state));
        }
        if let Some(github_status) = &self.github_status {
            let ci_jobs_router = rbe_github_ci::api::router(rbe_github_ci::api::CiJobsApiState {
                store: github_status.store().clone(),
                prefix: github_status.prefix().to_string(),
                disabled: {
                    let auth = self.auth_state.clone();
                    Arc::new(move |tenant: &Tenant| auth.is_tenant_disabled(tenant))
                },
            });
            unary = unary.merge(ci_jobs_router);
        }
        if let Some(assets) = self.config.ui_assets {
            if local_mode {
                unary = with_embedded_ui_env(unary, assets, EmbeddedUiEnv::local());
            } else {
                let auth = auth_state.clone();
                unary =
                    with_embedded_ui_config(unary, assets, Arc::new(move || auth.has_public_bes()));
            }
        }
        let http = http_router(
            unary,
            bes_api.streaming_router(),
            auth_state,
            Duration::from_secs(HTTP_REQUEST_TIMEOUT_SECS),
        );
        let listener = tokio::net::TcpListener::bind(http_addr).await?;
        let bound_http_addr = listener.local_addr()?;
        info!(
            "HTTP server listening on http://{} (BES API, UI, metrics, probes)",
            bound_http_addr
        );
        if let Some(tx) = on_bind {
            let _ = tx.send(BoundAddrs {
                grpc: bound_grpc_addr,
                http: bound_http_addr,
            });
        }
        let http_server =
            axum::serve(listener, http).with_graceful_shutdown(stop_when(shutdown_rx.clone()));

        let mut grpc_task = tokio::spawn(grpc);
        let mut http_task = tokio::spawn(http_server.into_future());
        tokio::select! {
            result = &mut grpc_task => {
                exited("gRPC", join_outcome(result), &shutdown_rx)?;
                drain("HTTP", http_task).await;
            }
            result = &mut http_task => {
                exited("HTTP", join_outcome(result), &shutdown_rx)?;
                drain("gRPC", grpc_task).await;
            }
        }
        if let Some(proxy) = &self.proxy_cache {
            proxy.flush_downloads().await;
        }
        if let Some(proxy) = &self.public_proxy_cache {
            proxy.flush_downloads().await;
        }
        info!("FerrisBuild stopped");
        Ok(())
    }

    /// Loads the in-memory state of every store from the PVC while the
    /// listeners already serve.
    ///
    /// BES and the proxy hold a readiness gate until their load completes;
    /// BES maintenance (sweeps and retention) starts only once BES has loaded.
    /// The CAS and the action cache load in the background without a gate:
    /// with S3 behind them a miss on the half-indexed disk is served by read
    /// through, so the only cost of taking traffic early is more S3 reads and
    /// no local eviction until the index is complete. A load that fails is
    /// [`fatal`]: the pod restarts instead of serving a partial cache.
    fn spawn_warm_ups(&self, readiness: Arc<Readiness>, durable_bes: Option<&DurableBes>) {
        readiness.gate("bes");
        if self
            .proxy_cache
            .as_ref()
            .is_some_and(|p| p.config().enabled)
        {
            readiness.gate("proxy");
        }
        if self
            .public_proxy_cache
            .as_ref()
            .is_some_and(|p| p.config().enabled)
        {
            readiness.gate("public-proxy");
        }

        let cas = self.cas_backend.clone();
        let refresh = self.cas_tiers.clone().zip(self.config.cas_s3_refresh_after);
        let refresh_every = self.config.cas_s3_refresh_every;
        let backfill_from_disk =
            self.config.cas_s3_backfill && self.config.cas_s3_backfill_concurrency > 0;
        let backfill = self.cas_tiers.clone().filter(|_| backfill_from_disk);
        let concurrency = self.config.cas_s3_backfill_concurrency;
        let metrics = self.metrics.clone();
        tokio::spawn(async move {
            if let Err(e) = cas.warm_up().await {
                fatal("CAS warm-up failed", &e);
            }
            if let Some((tiered, remote)) = backfill {
                backfill_cas(&tiered, &remote, concurrency, &metrics).await;
            }
            if let Some(((tiered, remote), refresh_after)) = refresh {
                let mut every = tokio::time::interval(refresh_every);
                every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    every.tick().await;
                    refresh_cas(&tiered, &remote, refresh_after, concurrency, &metrics).await;
                }
            }
        });

        let action_cache = self.action_cache.clone();
        let backfill = self
            .action_cache_tiers
            .clone()
            .filter(|_| backfill_from_disk);
        let metrics = self.metrics.clone();
        tokio::spawn(async move {
            if let Err(e) = action_cache.warm_up().await {
                fatal("ActionCache warm-up failed", &e);
            }
            if let Some((tiered, remote)) = backfill {
                backfill_action_cache(&tiered, &remote, concurrency, &metrics).await;
            }
        });

        let bes = self.bes_storage.clone();
        let gates = readiness.clone();
        let durable = durable_bes.map(|d| (d.journal.clone(), d.archive.clone()));
        let follow_every = self.config.bes_journal_follow;
        let archive_sync_every = self.config.bes_archive_sync;
        let concurrency = self.config.cas_s3_backfill_concurrency.max(1);
        let role = self.role.clone();
        tokio::spawn(async move {
            let mut bootstrapped = false;
            if let Some((_, archive)) = &durable {
                match archive.bootstrap(concurrency).await {
                    Ok(0) => {}
                    Ok(_) => {
                        bootstrapped = true;
                        bes.reindex_labels();
                    }
                    Err(e) => fatal("BES bootstrap from the archive failed", &e),
                }
            }
            let history = {
                let bes = bes.clone();
                tokio::spawn(async move {
                    if let Err(e) = bes.warm_up().await {
                        fatal("BES warm-up failed", &e);
                    }
                })
            };
            if let Some((journal, _)) = &durable {
                journal.resume(bootstrapped).await;
                if let Err(e) = journal.catch_up().await {
                    warn!("BES journal: first follow round failed: {}", e);
                }
                journal.clone().spawn_follower(follow_every);
                spawn_archive_sync(journal.clone(), archive_sync_every);
            }
            gates.clear("bes");
            bes.spawn_live_counters();
            history.await.ok();
            bes.spawn_maintenance(role);
            if let Some((_, archive)) = durable {
                if let Err(e) = archive.backfill(&bes, 4).await {
                    warn!("BES archive backfill failed: {}", e);
                }
            }
        });

        if let Some(proxy) = self.proxy_cache.as_ref().filter(|p| p.config().enabled) {
            let proxy = proxy.clone();
            let gates = readiness.clone();
            tokio::spawn(async move {
                match proxy.warm_up().await {
                    Ok(()) => gates.clear("proxy"),
                    Err(e) => fatal("Pull-through cache warm-up failed", &e),
                }
            });
        }
        if let Some(proxy) = self
            .public_proxy_cache
            .as_ref()
            .filter(|p| p.config().enabled)
        {
            let proxy = proxy.clone();
            let gates = readiness.clone();
            tokio::spawn(async move {
                match proxy.warm_up().await {
                    Ok(()) => gates.clear("public-proxy"),
                    Err(e) => fatal("Public pull-through cache warm-up failed", &e),
                }
            });
        }
    }
}

/// Archives every build the storage writes out while this replica leads,
/// then marks it archived in the journal.
fn spawn_archiver(durable: DurableBes, role: Role) {
    let DurableBes {
        journal,
        archive,
        mut evicted,
    } = durable;
    tokio::spawn(async move {
        while let Some(invocation_id) = evicted.recv().await {
            if !role.is_leader() {
                continue;
            }
            match archive.upload(&invocation_id).await {
                Ok(bytes) => {
                    if let Err(e) = journal.write_archived(&invocation_id).await {
                        warn!("BES archive: marking {} failed: {}", invocation_id, e);
                    }
                    info!("BES archive: {} uploaded ({} bytes)", invocation_id, bytes);
                }
                Err(e) => warn!("BES archive: uploading {} failed: {}", invocation_id, e),
            }
        }
    });
}

/// Imports the archived builds this replica lacks, now and every `every`.
fn spawn_archive_sync(journal: Arc<Journal>, every: Duration) {
    tokio::spawn(async move {
        let mut sync = rbe_bes::journal::ArchiveSync::default();
        loop {
            if let Err(e) = journal.sync_archive(&mut sync).await {
                warn!("BES archive sync failed: {}", e);
            }
            tokio::time::sleep(every).await;
        }
    });
}

/// Keeps `rbe_leader` in step with the role.
fn spawn_leader_gauge(role: Role, metrics: Arc<Metrics>) {
    let mut leader = role.watch_leader();
    tokio::spawn(async move {
        loop {
            let leads = *leader.borrow_and_update();
            metrics.record_leader(leads);
            if leader.changed().await.is_err() {
                return;
            }
        }
    });
}

fn spawn_graph_catalog_sync(graph_store: Arc<GraphStore>, role: Role, metrics: Arc<Metrics>) {
    let notify_store = Arc::clone(&graph_store);
    let notify_metrics = Arc::clone(&metrics);
    tokio::spawn(async move {
        let notify = notify_store.reload_notifier();
        loop {
            notify.notified().await;
            let stats = notify_store.stats();
            notify_metrics.record_graph_stats(stats.workspace_count, stats.memory_bytes);
        }
    });

    let mut leader = role.watch_leader();
    tokio::spawn(async move {
        if let Err(err) = graph_store.sync_from_disk().await {
            warn!("initial local graph catalog scan failed: {}", err);
        }
        let stats = graph_store.stats();
        metrics.record_graph_stats(stats.workspace_count, stats.memory_bytes);
        loop {
            let leads = *leader.borrow_and_update();
            if leads {
                if let Err(err) = graph_store.sync_from_remote().await {
                    warn!("graph catalog sync from remote failed: {}", err);
                }
                let stats = graph_store.stats();
                metrics.record_graph_stats(stats.workspace_count, stats.memory_bytes);
            }
            if leader.changed().await.is_err() {
                return;
            }
        }
    });
}

/// Waits until no execution is queued or running, or `deadline` passes.
async fn drain_executions(
    scheduler: &MultiLevelScheduler,
    registry: &WorkerRegistry,
    deadline: Duration,
) {
    let started = std::time::Instant::now();
    loop {
        let queued = scheduler.queued_len();
        let running = registry.load().running;
        if queued == 0 && running == 0 {
            info!("Executions drained in {:?}", started.elapsed());
            return;
        }
        if started.elapsed() >= deadline {
            warn!(
                "{} running and {} queued executions left after {:?}; Bazel resubmits them to the next leader",
                running, queued, deadline
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The gRPC listener, closed the moment shutdown starts. tonic stops
/// accepting then, but keeps the socket open until every connection has
/// drained; a client that connects meanwhile (the leader Service still lists
/// this pod for a moment) would sit in the backlog until its connect timeout
/// instead of being refused and retrying against the next leader.
struct ClosingIncoming(Arc<parking_lot::Mutex<Option<TcpIncoming>>>);

impl ClosingIncoming {
    fn new(incoming: TcpIncoming, shutdown: watch::Receiver<bool>) -> Self {
        let slot = Arc::new(parking_lot::Mutex::new(Some(incoming)));
        let closer = slot.clone();
        tokio::spawn(async move {
            stop_when(shutdown).await;
            closer.lock().take();
        });
        Self(slot)
    }
}

impl tokio_stream::Stream for ClosingIncoming {
    type Item = std::io::Result<tokio::net::TcpStream>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.0.lock().as_mut() {
            Some(incoming) => std::pin::Pin::new(incoming).poll_next(cx),
            None => std::task::Poll::Ready(None),
        }
    }
}

/// Logs `error` and exits with status 1.
fn fatal(what: &str, error: &dyn std::fmt::Display) -> ! {
    error!("{}: {}", what, error);
    std::process::exit(1)
}

/// Resolves once the shutdown flag is raised.
async fn stop_when(mut shutdown: watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|stop| *stop).await;
}

/// Resolves on `SIGTERM` from the kubelet or Ctrl-C at a terminal.
///
/// The binary runs as PID 1 in its container, and the kernel applies no
/// default action to signals sent to PID 1: without this handler `SIGTERM`
/// is ignored until the grace period expires and the pod is killed.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                sigterm.recv().await;
            }
            Err(e) => {
                warn!("SIGTERM handler not installed: {}", e);
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

/// Assembles the server's HTTP router: bounded routes stay under
/// [`TimeoutLayer`], streaming routes bypass the unary timeout, and both share
/// authentication and panic protection.
fn http_router(
    unary: axum::Router,
    streaming: axum::Router,
    auth_state: Arc<auth::AuthState>,
    timeout: Duration,
) -> axum::Router {
    unary
        .layer(TimeoutLayer::with_status_code(
            axum::http::StatusCode::REQUEST_TIMEOUT,
            timeout,
        ))
        .merge(streaming)
        .layer(axum::middleware::from_fn_with_state(
            auth_state,
            auth::auth_middleware,
        ))
        .layer(CatchPanicLayer::new())
}

/// Flattens a listener task's join result into a single error message.
fn join_outcome<E: std::fmt::Display>(
    result: Result<Result<(), E>, tokio::task::JoinError>,
) -> Result<(), String> {
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(e) => Err(e.to_string()),
    }
}

/// A listener that stops without a shutdown signal (bind failure, panic)
/// takes the process down rather than leaving the other port serving alone.
fn exited(
    name: &str,
    outcome: Result<(), String>,
    shutdown: &watch::Receiver<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    outcome.map_err(|e| format!("{name} server failed: {e}"))?;
    if !*shutdown.borrow() {
        return Err(format!("{name} server exited without a shutdown signal").into());
    }
    Ok(())
}

struct AuthNativeCiTokens(Arc<auth::AuthState>);

#[async_trait::async_trait]
impl rbe_github_ci::NativeCiTokenAuthority for AuthNativeCiTokens {
    fn sign(
        &self,
        claims: &rbe_core::native_ci_token::NativeCiTokenClaims,
    ) -> anyhow::Result<String> {
        let keys = self
            .0
            .native_ci_keys()
            .ok_or_else(|| anyhow::anyhow!("FERRIS_CI_TOKEN_KEY_FILE is not configured"))?;
        keys.sign(claims).map_err(Into::into)
    }

    async fn revoke(&self, jti: &str, exp: u64) -> anyhow::Result<()> {
        self.0.revoke_native_ci_token(jti, exp).await
    }

    async fn sweep_expired(&self, now_unix: u64) -> usize {
        self.0.sweep_expired_native_ci_revocations(now_unix).await
    }

    fn set_active_jobs(&self, _count: usize) {}
}

/// Waits up to [`SHUTDOWN_DRAIN_SECS`] for a listener to finish its
/// in-flight requests; past that the process exits without it.
async fn drain<E: std::fmt::Display>(name: &str, task: JoinHandle<Result<(), E>>) {
    match tokio::time::timeout(Duration::from_secs(SHUTDOWN_DRAIN_SECS), task).await {
        Ok(result) => {
            if let Err(e) = join_outcome(result) {
                warn!("{} server ended with an error during drain: {}", name, e);
            }
        }
        Err(_) => warn!(
            "{} server still draining after {}s; exiting anyway",
            name, SHUTDOWN_DRAIN_SECS
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header, Request, StatusCode};
    use axum::routing::get;
    use bytes::Bytes;
    use tower::ServiceExt;

    fn auth_state(enabled: bool) -> Arc<auth::AuthState> {
        Arc::new(auth::AuthState::new(auth::AuthConfig {
            enabled,
            grpc_enabled: false,
            issuer: None,
            allowed_clients: Vec::new(),
            required_role: None,
            required_group: None,
            static_tokens: vec!["valid-token".to_string()],
            readonly_tokens: Vec::new(),
            warm_reader_tokens: Vec::new(),
            warm_producer_tokens: Vec::new(),
            worker_tokens: Vec::new(),
            tenancy: rbe_core::tenant::TenancyConfig::default(),
            sandbox_role: None,
            claims: auth::ClaimMapping::default(),
            github_oidc: None,
            github_oidc_path: None,
            public_bes_tenants: Vec::new(),
            native_ci_keys: None,
        }))
    }

    #[tokio::test]
    async fn streaming_routes_bypass_unary_timeout_while_keeping_auth() {
        let unary = axum::Router::new().route(
            "/api/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                "late"
            }),
        );
        let streaming = axum::Router::new().route(
            "/api/sandboxes/s0/log",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(120)).await;
                let chunks = futures::stream::unfold(0_u8, |step| async move {
                    match step {
                        0 => Some((Ok::<Bytes, std::io::Error>(Bytes::from_static(b"a\n")), 1)),
                        1 => {
                            tokio::time::sleep(Duration::from_millis(120)).await;
                            Some((Ok(Bytes::from_static(b"b\n")), 2))
                        }
                        _ => None,
                    }
                });
                Body::from_stream(chunks)
            }),
        );
        let router = http_router(
            unary,
            streaming,
            auth_state(true),
            Duration::from_millis(80),
        );

        let unauth = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/sandboxes/s0/log")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let timed_out = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/slow")
                    .header(header::AUTHORIZATION, "Bearer valid-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(timed_out.status(), StatusCode::REQUEST_TIMEOUT);

        let streamed = router
            .oneshot(
                Request::builder()
                    .uri("/api/sandboxes/s0/log")
                    .header(header::AUTHORIZATION, "Bearer valid-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(streamed.status(), StatusCode::OK);
        let body = axum::body::to_bytes(streamed.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], b"a\nb\n");
    }

    static LOCAL_UI_ASSETS: Dir<'static> = Dir::new(
        "dist",
        &[include_dir::DirEntry::File(include_dir::File::new(
            "index.html",
            b"<html><head><script id=\"env-config\" type=\"application/json\">{}</script></head><body>FerrisBuild</body></html>",
        ))],
    );

    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    struct EnvGuard {
        saved: Vec<(String, Option<std::ffi::OsString>)>,
        _lock: tokio::sync::MutexGuard<'static, ()>,
    }

    impl EnvGuard {
        async fn set(vars: &[(&str, &str)]) -> Self {
            let lock = ENV_LOCK.lock().await;
            let mut saved = Vec::with_capacity(vars.len());
            for (key, value) in vars {
                saved.push(((*key).to_string(), std::env::var_os(key)));
                std::env::set_var(key, value);
            }
            Self { saved, _lock: lock }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (key, previous) in self.saved.iter().rev() {
                match previous {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }

    #[tokio::test]
    async fn local_mode_rejects_non_loopback_bind_address() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = RbeServerConfig::local(dir.path().to_string_lossy(), 0, 0, 2);
        config.bind_address = "0.0.0.0".to_string();
        let err = RbeServer::new(config)
            .await
            .err()
            .expect("non-loopback bind_address must fail in local mode");
        assert!(err.to_string().contains("loopback"), "{err}");
    }

    #[tokio::test]
    async fn local_mode_isolates_cloud_env_disables_exec_and_serves_empty_ui_env() {
        let _env = EnvGuard::set(&[
            ("FERRIS_OIDC_ISSUER", "https://kc.example.com/realms/acme"),
            ("RBE_KEYCLOAK_URL", "https://kc.example.com"),
            ("RBE_KEYCLOAK_REALM", "acme"),
            ("FERRIS_PUBLIC_BES_HOSTS", "127.0.0.1,localhost"),
            ("FERRIS_CAS_S3_BUCKET", "ignored-s3-bucket"),
            ("FERRIS_PUBLIC_CAS_S3_BUCKET", "ignored-public-bucket"),
            ("FERRIS_LEADER_LEASE", "ignored-lease"),
            ("FERRIS_AUTH_ENABLED", "true"),
            ("FERRIS_GRPC_AUTH_ENABLED", "true"),
            ("FERRIS_EDITION", "invalid-edition"),
            ("FERRIS_CRITICAL_ACTIONS", "invalid-entry"),
            ("FERRIS_BES_DATA_DIR", "/nonexistent-local-ignored"),
            ("FERRIS_TLS_CERT", "not-a-cert"),
            ("FERRIS_TLS_KEY", "not-a-key"),
            ("FERRIS_EXEC_ENABLED", "true"),
        ])
        .await;

        let dir = tempfile::TempDir::new().unwrap();
        let mut config = RbeServerConfig::local(dir.path().to_string_lossy(), 0, 0, 2);
        config.ui_assets = Some(&LOCAL_UI_ASSETS);
        let server = RbeServer::new(config).await.unwrap();

        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_with_shutdown(
                    async move {
                        let _ = stop_rx.await;
                    },
                    Some(bound_tx),
                )
                .await
                .map_err(|e| e.to_string())
        });

        let addrs = bound_rx.await.unwrap();
        assert!(addrs.grpc.ip().is_loopback(), "grpc={}", addrs.grpc);
        assert!(addrs.http.ip().is_loopback(), "http={}", addrs.http);

        let client = reqwest::Client::new();
        let readyz_url = format!("http://{}/readyz", addrs.http);
        let mut ready = false;
        for _ in 0..50 {
            if let Ok(resp) = client.get(&readyz_url).send().await {
                if resp.status() == reqwest::StatusCode::OK {
                    ready = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(ready, "local server did not become ready");

        let builds_resp = client
            .get(format!("http://{}/api/builds", addrs.http))
            .send()
            .await
            .unwrap();
        assert_eq!(builds_resp.status(), reqwest::StatusCode::OK);

        let index_resp = client
            .get(format!("http://{}/", addrs.http))
            .send()
            .await
            .unwrap();
        assert_eq!(index_resp.status(), reqwest::StatusCode::OK);
        let html = index_resp.text().await.unwrap();
        assert!(
            html.contains(r#"<script id="env-config" type="application/json">{}</script>"#),
            "{html}"
        );
        assert!(!html.contains("OIDC_ISSUER"), "{html}");
        assert!(!html.contains("OIDC_CLIENT_ID"), "{html}");
        assert!(!html.contains("PUBLIC_BES"), "{html}");

        let grpc_url = format!("http://{}", addrs.grpc);
        let mut caps_client = rbe_proto::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient::connect(grpc_url.clone())
            .await
            .unwrap();
        let caps = caps_client
            .get_capabilities(
                rbe_proto::build::bazel::remote::execution::v2::GetCapabilitiesRequest {
                    instance_name: String::new(),
                },
            )
            .await
            .unwrap()
            .into_inner();
        let cache_caps = caps.cache_capabilities.expect("cache capabilities");
        assert!(
            cache_caps
                .action_cache_update_capabilities
                .expect("ac update caps")
                .update_enabled
        );
        let exec_caps = caps.execution_capabilities.expect("execution capabilities");
        assert!(!exec_caps.exec_enabled);

        let mut exec_client = rbe_proto::build::bazel::remote::execution::v2::execution_client::ExecutionClient::connect(grpc_url)
            .await
            .unwrap();
        let exec_err = exec_client
            .execute(
                rbe_proto::build::bazel::remote::execution::v2::ExecuteRequest {
                    digest_function: 1,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert_eq!(exec_err.code(), tonic::Code::Unimplemented);

        assert!(dir.path().join("cas").exists());
        assert!(dir.path().join("ac").exists());
        assert!(dir.path().join("bes").exists());
        assert!(!dir.path().join("proxy").exists());
        assert!(!dir.path().join("public-proxy").exists());
        assert!(!dir.path().join("public-cas").exists());
        assert!(!dir.path().join("github-status").exists());

        let _ = stop_tx.send(());
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn local_mode_with_exec_enabled_isolates_worker_and_execution_env() {
        let _env = EnvGuard::set(&[
            (
                "FERRIS_CAS_ENDPOINT",
                "https://contaminated-cas.example:9094",
            ),
            ("FERRIS_DEFAULT_ACTION_TIMEOUT_SECS", "1"),
            ("FERRIS_EXTRA_PLATFORM_PROPERTIES", "ContaminatedProp"),
            ("FERRIS_MAX_GRPC_MSG_SIZE", "64"),
        ])
        .await;

        let dir = tempfile::TempDir::new().unwrap();
        let mut config = RbeServerConfig::local(dir.path().to_string_lossy(), 0, 0, 1);
        config.exec_enabled = true;
        let server = RbeServer::new(config).await.unwrap();
        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_with_shutdown(
                    async move {
                        let _ = stop_rx.await;
                    },
                    Some(bound_tx),
                )
                .await
                .map_err(|e| e.to_string())
        });
        let addrs = bound_rx.await.unwrap();
        let grpc_url = format!("http://{}", addrs.grpc);

        let mut caps_client = rbe_proto::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient::connect(grpc_url.clone())
            .await
            .unwrap();
        let caps = caps_client
            .get_capabilities(
                rbe_proto::build::bazel::remote::execution::v2::GetCapabilitiesRequest {
                    instance_name: String::new(),
                },
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            caps.execution_capabilities
                .expect("execution capabilities")
                .exec_enabled
        );

        let mut worker_client =
            rbe_proto::ferris::rbe::worker::worker_service_client::WorkerServiceClient::connect(
                grpc_url.clone(),
            )
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let mut inbound = worker_client
            .stream_work(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        tx.send(rbe_proto::ferris::rbe::worker::WorkerMessage {
            payload: Some(
                rbe_proto::ferris::rbe::worker::worker_message::Payload::Registration(
                    rbe_proto::ferris::rbe::worker::WorkerRegistration {
                        worker_id: "local-test".to_string(),
                        worker_type: "default".to_string(),
                        labels: vec!["os=linux".to_string()],
                        capabilities: Some(rbe_proto::ferris::rbe::worker::WorkerCapabilities {
                            memory_mb: 1024,
                            cpu_millicores: 2000,
                            max_concurrent: 1,
                        }),
                        running: vec![],
                    },
                ),
            ),
        })
        .await
        .unwrap();

        let ack_msg = inbound.message().await.unwrap().expect("registration ack");
        let Some(rbe_proto::ferris::rbe::worker::server_message::Payload::Ack(ack)) =
            ack_msg.payload
        else {
            panic!("expected Ack, got {ack_msg:?}");
        };
        assert!(ack.accepted);
        let ack_cfg = ack.config.expect("server config in ack");
        assert_eq!(
            ack_cfg.cas_endpoint,
            format!("http://127.0.0.1:{}", addrs.grpc.port())
        );

        let payload = vec![b'x'; 256];
        let payload_hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(&payload))
        };
        let mut cas_client = rbe_proto::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient::connect(grpc_url)
            .await
            .unwrap();
        let batch_resp = cas_client
            .batch_update_blobs(
                rbe_proto::build::bazel::remote::execution::v2::BatchUpdateBlobsRequest {
                    instance_name: String::new(),
                    requests: vec![
                        rbe_proto::build::bazel::remote::execution::v2::batch_update_blobs_request::Request {
                            digest: Some(rbe_proto::build::bazel::remote::execution::v2::Digest {
                                hash: payload_hash,
                                size_bytes: payload.len() as i64,
                            }),
                            data: payload,
                            compressor: 0,
                        },
                    ],
                    digest_function: 1,
                },
            )
            .await
            .expect("CAS upload > 64 bytes must ignore FERRIS_MAX_GRPC_MSG_SIZE=64 in local mode")
            .into_inner();
        assert_eq!(batch_resp.responses.len(), 1);
        assert_eq!(
            batch_resp.responses[0]
                .status
                .as_ref()
                .map(|s| s.code)
                .unwrap_or(-1),
            0
        );

        let _ = stop_tx.send(());
        drop(tx);
        handle.await.unwrap().unwrap();
    }
}
