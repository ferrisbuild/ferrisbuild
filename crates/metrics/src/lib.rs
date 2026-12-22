//! Prometheus metrics of the FerrisBuild server, exported at `/metrics`.
//!
//! Metric names and label sets are part of the operational contract
//! (dashboards and alerts query them) and change only deliberately.

use rbe_core::tenant::Tenant;
use std::sync::Arc;
use std::time::Duration;

use prometheus::core::Collector;
use prometheus::{
    CounterVec, Encoder, Gauge, GaugeVec, Histogram, HistogramOpts, HistogramVec, Opts, Registry,
    TextEncoder,
};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, RefreshKind, System};
use tokio::time::interval;
use tracing::{debug, error};

use rbe_core::hit_tier::ActionCacheHitTier;
use rbe_core::worker_report::FleetLoad;

const PROCESS_COLLECTOR_INTERVAL_SECS: u64 = 15;

/// Buckets of BES storage work: from an uncontended lock to a compaction.
const BES_STORE_BUCKETS: &[f64] = &[
    0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0,
];

const GRPC_DURATION_BUCKETS: &[f64] = &[
    0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Buckets of one phase of an execution: from a cached-input link of a few
/// milliseconds to a bundle that runs for minutes.
const EXECUTION_PHASE_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0,
];

/// Buckets of a whole build or its critical path: from a cached no-op to a
/// cold `//...`.
const BUILD_DURATION_BUCKETS: &[f64] = &[
    1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 900.0, 1200.0, 1800.0, 2700.0, 3600.0, 7200.0,
];

/// Buckets from a fast node launch to one that takes half an hour.
const NODE_COLD_START_BUCKETS: &[f64] = &[
    30.0, 60.0, 120.0, 180.0, 300.0, 600.0, 900.0, 1200.0, 1800.0,
];

const INPUT_BYTES_BUCKETS: &[f64] = &[
    1e3, 1e4, 1e5, 1e6, 1e7, 5e7, 1e8, 2.5e8, 5e8, 1e9, 2.5e9, 5e9, 1e10,
];

/// Buckets of an action's peak resident memory from 16 MiB to 32 GiB.
const MEMORY_PEAK_BYTES_BUCKETS: &[f64] = &[
    16.0 * 1024.0 * 1024.0,
    64.0 * 1024.0 * 1024.0,
    128.0 * 1024.0 * 1024.0,
    256.0 * 1024.0 * 1024.0,
    512.0 * 1024.0 * 1024.0,
    1024.0 * 1024.0 * 1024.0,
    2.0 * 1024.0 * 1024.0 * 1024.0,
    4.0 * 1024.0 * 1024.0 * 1024.0,
    8.0 * 1024.0 * 1024.0 * 1024.0,
    16.0 * 1024.0 * 1024.0 * 1024.0,
    32.0 * 1024.0 * 1024.0 * 1024.0,
];

const INPUT_FILES_BUCKETS: &[f64] = &[
    1.0, 10.0, 100.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 25000.0, 50000.0, 100000.0, 250000.0,
];

/// Buckets of a spot node's life: from a launch interrupted at once to a
/// node that outlives a week.
const SPOT_LIFETIME_BUCKETS: &[f64] = &[
    300.0, 900.0, 1800.0, 3600.0, 7200.0, 14400.0, 28800.0, 86400.0, 259200.0, 604800.0,
];

/// Buckets of one operation on a CAS tier: from a disk lookup the page cache
/// answers to a multi-gigabyte upload to S3.
const CAS_TIER_OP_BUCKETS: &[f64] = &[
    0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
    30.0, 120.0,
];

/// The `cache_age` label of an action's inputs: how long the worker's blob
/// cache had been filling when the action ran. Workers live minutes, so the
/// first bucket is where an empty cache shows.
fn cache_age_label(secs: u64) -> &'static str {
    match secs {
        0..300 => "under_5m",
        300..1800 => "5m_to_30m",
        1800..7200 => "30m_to_2h",
        _ => "over_2h",
    }
}

const PROXY_DURATION_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
];

/// Registers `metric` in `registry` and returns it. Metric definitions are
/// static, so a registration failure is a programming error.
fn registered<M: Collector + Clone + 'static>(registry: &Registry, metric: M) -> M {
    registry
        .register(Box::new(metric.clone()))
        .expect("metric definitions are unique and valid");
    metric
}

/// The `tenant` label of `tenant`: its name, or `shared` for the namespace
/// every call acts for without tenancy.
fn tenant_label(tenant: &Tenant) -> &str {
    if tenant.is_shared() {
        "shared"
    } else {
        tenant.as_str()
    }
}

fn counter_vec(registry: &Registry, name: &str, help: &str, labels: &[&str]) -> CounterVec {
    registered(
        registry,
        CounterVec::new(Opts::new(name, help), labels).expect("valid counter definition"),
    )
}

fn gauge(registry: &Registry, name: &str, help: &str) -> Gauge {
    registered(
        registry,
        Gauge::with_opts(Opts::new(name, help)).expect("valid gauge definition"),
    )
}

fn gauge_vec(registry: &Registry, name: &str, help: &str, labels: &[&str]) -> GaugeVec {
    registered(
        registry,
        GaugeVec::new(Opts::new(name, help), labels).expect("valid gauge definition"),
    )
}

/// Buckets for native GitHub CI pod scheduling wait duration in seconds.
const GITHUB_CI_SCHEDULING_BUCKETS: &[f64] =
    &[1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 180.0, 300.0, 600.0];

fn histogram(registry: &Registry, name: &str, help: &str, buckets: &[f64]) -> Histogram {
    registered(
        registry,
        Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets.to_vec()))
            .expect("valid histogram definition"),
    )
}

fn histogram_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    buckets: &[f64],
    labels: &[&str],
) -> HistogramVec {
    registered(
        registry,
        HistogramVec::new(
            HistogramOpts::new(name, help).buckets(buckets.to_vec()),
            labels,
        )
        .expect("valid histogram definition"),
    )
}

/// Every metric the server exports, registered in one private registry.
#[derive(Debug)]
pub struct Metrics {
    registry: Registry,
    leader: Gauge,
    action_cache_requests_total: CounterVec,
    action_cache_hits_total: CounterVec,
    action_cache_misses_total: CounterVec,
    action_cache_stale_hits_total: CounterVec,
    action_cache_saved_execution_seconds_total: CounterVec,
    action_cache_saved_execution_hits_total: CounterVec,
    execution_abandoned_total: CounterVec,
    execution_unserved_total: CounterVec,
    execution_worker_losses_total: CounterVec,
    execution_lost_seconds_total: CounterVec,
    spot_instances: GaugeVec,
    spot_terminations_total: CounterVec,
    spot_launch_failures_total: CounterVec,
    spot_node_lifetime_seconds: HistogramVec,
    spot_price: GaugeVec,
    ondemand_price: GaugeVec,
    cas_find_missing_blobs_total: CounterVec,
    cas_tier_op_seconds: HistogramVec,
    cas_backfill_blobs_total: CounterVec,
    cas_backfill_bytes_total: CounterVec,
    action_cache_backfill_total: CounterVec,
    execution_adoptions_total: CounterVec,
    cas_refresh_blobs_total: CounterVec,
    cas_refresh_bytes_total: CounterVec,
    cas_refresh_last_success: Gauge,
    action_cache_update_validation_skips_total: CounterVec,
    grpc_requests_total: CounterVec,
    grpc_request_duration_seconds: HistogramVec,
    /// The request duration ends at the first response; this counts each
    /// ByteStream stream until its last chunk, so a stalled one stays visible.
    byte_stream_open_streams: GaugeVec,
    /// Blob bytes moved as zstd, by `direction` and `form`: `blob` before
    /// compression, `wire` as sent. Their ratio is what compression saves.
    cas_zstd_bytes_total: CounterVec,
    cas_size_bytes: Gauge,
    cas_entries: Gauge,
    /// Labelled by upstream `host`, which the proxy allow-list bounds. The
    /// request path is never a label: it is unbounded and would explode the
    /// series count.
    proxy_requests_total: CounterVec,
    proxy_cache_hits_total: CounterVec,
    proxy_cache_misses_total: CounterVec,
    proxy_singleflight_coalesced_total: CounterVec,
    proxy_request_duration_seconds: HistogramVec,
    proxy_upstream_bytes_total: CounterVec,
    proxy_cache_hit_bytes_total: CounterVec,
    proxy_disk_size_bytes: Gauge,
    bes_disk_size_bytes: Gauge,
    proxy_entries: Gauge,
    process_cpu_seconds_total: CounterVec,
    process_resident_memory_bytes: Gauge,
    process_cpu_usage_ratio: Gauge,
    execution_queued_actions: Gauge,
    execution_running_actions: Gauge,
    tenant_executions_total: CounterVec,
    tenant_execution_seconds_total: CounterVec,
    tenant_cpu_seconds_total: CounterVec,
    tenant_action_cache_lookups_total: CounterVec,
    tenant_cas_bytes_total: CounterVec,
    tenant_requests_total: CounterVec,
    tenant_remote_asset_fetches_total: CounterVec,
    tenant_remote_asset_bytes_total: CounterVec,
    tenant_actions: GaugeVec,
    workers: Gauge,
    worker_slots: Gauge,
    worker_free_slots: Gauge,
    autoscale_target_workers: Gauge,
    node_group_nodes: GaugeVec,
    node_group_node_seconds_total: CounterVec,
    node_group_cold_starts_total: CounterVec,
    node_group_cold_start_duration_seconds: HistogramVec,
    node_group_instance_info: GaugeVec,
    warm_image_published: GaugeVec,
    warm_job_image_published: GaugeVec,
    warm_rounds_total: CounterVec,
    warm_profile_state: GaugeVec,
    warm_producer_launches_total: CounterVec,
    warm_round_chunks_total: CounterVec,
    warm_round_bytes_total: CounterVec,
    warm_round_seconds_total: CounterVec,
    warm_collected_generations_total: CounterVec,
    warm_collected_chunks_total: CounterVec,
    warm_collected_bytes_total: CounterVec,
    warm_renewed_objects_total: CounterVec,
    /// Labelled by `phase`: `queued`, `input_fetch`, `execution`,
    /// `output_upload`.
    execution_phase_seconds: HistogramVec,
    execution_mnemonic_phase_seconds: HistogramVec,
    /// Labelled by `mnemonic`, which Bazel sends in `RequestMetadata`;
    /// `unknown` when the client sent none.
    execution_input_bytes: HistogramVec,
    execution_input_files: HistogramVec,
    /// Labelled by `source`: `cache` (the execroot or the worker's blob
    /// cache) or `download` (the CAS).
    execution_input_files_total: CounterVec,
    execution_input_bytes_total: CounterVec,
    /// OOM kills reported by worker action cgroups, labelled by `mnemonic`.
    execution_oom_kills_total: CounterVec,
    /// Peak memory usage in bytes reported by worker action cgroups, labelled by `mnemonic`.
    execution_memory_peak_bytes: HistogramVec,
    /// Bounded OOM retry outcomes (`requeued`, `exhausted`, `no_larger_worker`).
    execution_oom_retries_total: CounterVec,
    /// Labelled by Bazel `command`, final `status` and `image`: `warm` after a
    /// real resume, `cold` when the runner declares no resume, or `none`.
    bes_builds_total: CounterVec,
    bes_build_duration_seconds: HistogramVec,
    /// Labelled by `phase`: `lock_wait` (waiting for the BES write lock),
    /// `event` (storing one build event) and `maintenance` (reloading or
    /// compacting the histories while holding the lock).
    bes_store_seconds: HistogramVec,
    bes_critical_path_seconds: HistogramVec,
    /// Active sandboxes by `mode` (`agent`/`run`), `pool` (`none` or pool name) and `state`.
    sandboxes_active: GaugeVec,
    /// Sandboxes created by `mode` and `pool`.
    sandbox_creations_total: CounterVec,
    /// Sandbox creation rejections by `reason` (`quota_global`, `quota_owner`,
    /// `quota_mode`, `quota_pool`, `forbidden`, `invalid`).
    sandbox_rejections_total: CounterVec,
    /// Number of Bazel dependency graph workspaces registered in the catalog.
    graph_workspaces: Gauge,
    /// Estimated total heap memory bytes of resident CSR graph indexes.
    graph_memory_bytes: Gauge,
    /// Total graph snapshot publish attempts, labelled by `outcome` (`ok` or `error`).
    graph_publishes_total: CounterVec,
    github_webhook_total: CounterVec,
    github_status_posts_total: CounterVec,
    github_status_pending_age_seconds: Gauge,
    github_ci_runs_total: CounterVec,
    github_ci_jobs_total: CounterVec,
    github_ci_active_jobs: Gauge,
    github_ci_scheduling_seconds: Histogram,
    github_ci_token_auth_total: CounterVec,
    github_ci_deliveries_total: CounterVec,
    github_ci_approvals_total: CounterVec,
    /// Bounded per-build graph requests, labelled by `route` and `outcome`.
    build_graph_requests_total: CounterVec,
    /// Overlay entries evicted from the independent build graph LRU.
    build_graph_cache_evictions_total: CounterVec,
}

impl Metrics {
    /// A registry with every metric registered and every fixed-label proxy
    /// series initialised to zero.
    pub fn new() -> Self {
        let registry = Registry::new();
        let r = &registry;

        let metrics = Self {
            leader: gauge(
                r,
                "rbe_leader",
                "1 on the replica that leads (executions, workers, BES ingest), 0 on a standby",
            ),
            execution_queued_actions: gauge(
                r,
                "rbe_execution_queued_actions",
                "Actions waiting in the scheduler for a worker slot",
            ),
            execution_running_actions: gauge(
                r,
                "rbe_execution_running_actions",
                "Actions assigned to a worker and not yet reported back",
            ),
            tenant_executions_total: counter_vec(
                r,
                "rbe_tenant_executions_total",
                "Executions finished per tenant (shared without tenancy), by outcome: success, nonzero (the command failed) or failed (it could not run)",
                &["tenant", "outcome"],
            ),
            tenant_execution_seconds_total: counter_vec(
                r,
                "rbe_tenant_execution_seconds_total",
                "Worker time spent running each tenant's actions",
                &["tenant"],
            ),
            tenant_cpu_seconds_total: counter_vec(
                r,
                "rbe_tenant_cpu_seconds_total",
                "Worker CPU-seconds (duration * CPU slots) consumed per tenant",
                &["tenant"],
            ),
            tenant_action_cache_lookups_total: counter_vec(
                r,
                "rbe_tenant_action_cache_lookups_total",
                "GetActionResult calls per tenant, by result: hit or miss",
                &["tenant", "result"],
            ),
            tenant_cas_bytes_total: counter_vec(
                r,
                "rbe_tenant_cas_bytes_total",
                "Wire bytes transferred with clients per tenant in CAS and ByteStream RPCs, by direction: read (served) or write (received)",
                &["tenant", "direction"],
            ),
            tenant_requests_total: counter_vec(
                r,
                "rbe_tenant_requests_total",
                "gRPC requests handled per tenant, by service: cas, ac, bes or remote_asset",
                &["tenant", "service"],
            ),
            tenant_remote_asset_fetches_total: counter_vec(
                r,
                "rbe_tenant_remote_asset_fetches_total",
                "Remote Asset FetchBlob outcomes per tenant: cache_hit, upstream_fetch, rejected_no_checksum, rejected_headers, rejected_host, rejected_quota, rejected_checksum, rejected_bad_request, rejected_disabled or upstream_error",
                &["tenant", "outcome"],
            ),
            tenant_remote_asset_bytes_total: counter_vec(
                r,
                "rbe_tenant_remote_asset_bytes_total",
                "Remote Asset bytes resolved per tenant, by source: cache_hit or upstream_fetch",
                &["tenant", "source"],
            ),
            tenant_actions: gauge_vec(
                r,
                "rbe_tenant_actions",
                "Actions of each tenant by state: queued or running",
                &["tenant", "state"],
            ),
            workers: gauge(r, "rbe_workers", "Connected workers not marked unhealthy"),
            worker_slots: gauge(
                r,
                "rbe_worker_slots",
                "Execution slots across connected healthy workers",
            ),
            worker_free_slots: gauge(
                r,
                "rbe_worker_free_slots",
                "Execution slots of connected healthy workers with nothing assigned",
            ),
            autoscale_target_workers: gauge(
                r,
                "rbe_autoscale_target_workers",
                "Worker pods the autoscaler wants for the current queue and load",
            ),
            node_group_nodes: gauge_vec(
                r,
                "rbe_node_group_nodes",
                "Nodes of each node group this server sizes (workers, producers), as the leader last saw them",
                &["nodegroup"],
            ),
            node_group_node_seconds_total: counter_vec(
                r,
                "rbe_node_group_node_seconds_total",
                "Node-seconds observed by this leader's node-group scaling ticks",
                &["nodegroup"],
            ),
            node_group_cold_starts_total: counter_vec(
                r,
                "rbe_node_group_cold_starts_total",
                "Accepted zero-to-N transitions; a spot reclaim with desired nodes above zero is not a cold start",
                &["nodegroup"],
            ),
            node_group_cold_start_duration_seconds: histogram_vec(
                r,
                "rbe_node_group_cold_start_duration_seconds",
                "Time from an accepted zero-to-N scaling transition until its first node is Ready",
                NODE_COLD_START_BUCKETS,
                &["nodegroup"],
            ),
            node_group_instance_info: gauge_vec(
                r,
                "rbe_node_group_instance_info",
                "Instance types configured for each autoscaled node group",
                &["nodegroup", "instance_type"],
            ),
            warm_image_published: gauge_vec(
                r,
                "rbe_warm_image_published_timestamp_seconds",
                "Unix time the image the leader serves for each warm profile was published",
                &["profile"],
            ),
            warm_job_image_published: gauge_vec(
                r,
                "rbe_warm_job_image_published_timestamp_seconds",
                "Unix time the image the leader serves to each prefetched CI job was published; 0 when none serves it",
                &["job"],
            ),
            warm_rounds_total: counter_vec(
                r,
                "rbe_warm_rounds_total",
                "Producer rounds that published an image, per profile",
                &["profile"],
            ),
            warm_profile_state: gauge_vec(
                r,
                "rbe_warm_profile_state",
                "1 for the state the leader's last planning round left each warm profile in: outside_cache, below_min_builds, current, running, launched or waiting_slot",
                &["profile", "state"],
            ),
            warm_producer_launches_total: counter_vec(
                r,
                "rbe_warm_producer_launches_total",
                "Producer jobs the leader launched, per profile",
                &["profile"],
            ),
            warm_round_chunks_total: counter_vec(
                r,
                "rbe_warm_round_chunks_total",
                "Chunks of the images producer rounds published, by kind: total in the image or uploaded by the round",
                &["profile", "kind"],
            ),
            warm_round_bytes_total: counter_vec(
                r,
                "rbe_warm_round_bytes_total",
                "Compressed bytes producer rounds uploaded",
                &["profile"],
            ),
            warm_round_seconds_total: counter_vec(
                r,
                "rbe_warm_round_seconds_total",
                "Time producer rounds spent, by phase: warm (fetch and replay) or publish (dump and push)",
                &["profile", "phase"],
            ),
            warm_collected_generations_total: counter_vec(
                r,
                "rbe_warm_collected_generations_total",
                "Warm image generations the leader stopped serving and collected the chunks of",
                &["profile"],
            ),
            warm_collected_chunks_total: counter_vec(
                r,
                "rbe_warm_collected_chunks_total",
                "Chunks of collected warm image generations, by fate: deleted from the CAS or kept because a served generation still holds them",
                &["profile", "fate"],
            ),
            warm_collected_bytes_total: counter_vec(
                r,
                "rbe_warm_collected_bytes_total",
                "Compressed bytes of warm image chunks deleted from the CAS",
                &["profile"],
            ),
            warm_renewed_objects_total: counter_vec(
                r,
                "rbe_warm_renewed_objects_total",
                "S3 objects of the warm image generations the leader serves (chunks, manifests, Action Cache entries) it checked for age, by outcome: fresh, renewed, missing from S3, and of the missing blobs those written back from disk (repaired) or held nowhere (lost)",
                &["outcome"],
            ),
            execution_phase_seconds: histogram_vec(
                r,
                "rbe_execution_phase_seconds",
                "Time each executed action spent queued, fetching inputs, running and uploading outputs",
                EXECUTION_PHASE_BUCKETS,
                &["phase"],
            ),
            execution_mnemonic_phase_seconds: histogram_vec(
                r,
                "rbe_execution_mnemonic_phase_seconds",
                "Time each executed action spent fetching inputs, running, uploading outputs and cleaning up, by the action's mnemonic",
                EXECUTION_PHASE_BUCKETS,
                &["mnemonic", "phase"],
            ),
            execution_input_bytes: histogram_vec(
                r,
                "rbe_execution_input_bytes",
                "Bytes of the input root each executed action materialized",
                INPUT_BYTES_BUCKETS,
                &["mnemonic"],
            ),
            execution_input_files: histogram_vec(
                r,
                "rbe_execution_input_files",
                "Files in the input root each executed action materialized",
                INPUT_FILES_BUCKETS,
                &["mnemonic"],
            ),
            execution_input_files_total: counter_vec(
                r,
                "rbe_execution_input_files_total",
                "Input files the workers placed, by source: cache (execroot or local blob cache) or download (CAS), and by the age of the worker's blob cache",
                &["source", "cache_age"],
            ),
            execution_input_bytes_total: counter_vec(
                r,
                "rbe_execution_input_bytes_total",
                "Input bytes the workers placed, by source: cache (execroot or local blob cache) or download (CAS), and by the age of the worker's blob cache",
                &["source", "cache_age"],
            ),
            execution_oom_kills_total: counter_vec(
                r,
                "rbe_execution_oom_kills_total",
                "Total cgroup OOM kills observed across executed actions, by mnemonic",
                &["mnemonic"],
            ),
            execution_memory_peak_bytes: histogram_vec(
                r,
                "rbe_execution_memory_peak_bytes",
                "Peak cgroup memory usage in bytes of executed actions, by mnemonic",
                MEMORY_PEAK_BYTES_BUCKETS,
                &["mnemonic"],
            ),
            execution_oom_retries_total: counter_vec(
                r,
                "rbe_execution_oom_retries_total",
                "Bounded OOM retry decisions by outcome (requeued, exhausted, no_larger_worker)",
                &["outcome"],
            ),
            bes_builds_total: counter_vec(
                r,
                "rbe_bes_builds_total",
                "Bazel invocations that finished streaming to the BES: warm resume, declared cold runner, or none when undeclared",
                &["command", "status", "image"],
            ),
            bes_store_seconds: histogram_vec(
                r,
                "rbe_bes_store_seconds",
                "Time the BES store spent waiting for its write lock, storing an event, or maintaining its histories under the lock",
                BES_STORE_BUCKETS,
                &["phase"],
            ),
            bes_build_duration_seconds: histogram_vec(
                r,
                "rbe_bes_build_duration_seconds",
                "Wall time of Bazel invocations that finished streaming to the BES: warm resume, declared cold runner, or none when undeclared",
                BUILD_DURATION_BUCKETS,
                &["command", "status", "image"],
            ),
            bes_critical_path_seconds: histogram_vec(
                r,
                "rbe_bes_critical_path_seconds",
                "Critical path Bazel reported for each build",
                BUILD_DURATION_BUCKETS,
                &["command"],
            ),
            action_cache_requests_total: counter_vec(
                r,
                "rbe_action_cache_requests_total",
                "Total Action Cache requests by method",
                &["method"],
            ),
            action_cache_hits_total: counter_vec(
                r,
                "rbe_action_cache_hits_total",
                "Total Action Cache hits by tier",
                &["tier"],
            ),
            action_cache_misses_total: counter_vec(
                r,
                "rbe_action_cache_misses_total",
                "Total Action Cache misses",
                &[],
            ),
            action_cache_stale_hits_total: counter_vec(
                r,
                "rbe_action_cache_stale_hits_total",
                "Action Cache hits dropped because a referenced blob was gone from the CAS",
                &[],
            ),
            action_cache_saved_execution_seconds_total: counter_vec(
                r,
                "rbe_action_cache_saved_execution_seconds_total",
                "Action execution seconds avoided by serving verified Action Cache hits, from execution_metadata timestamps",
                &[],
            ),
            action_cache_saved_execution_hits_total: counter_vec(
                r,
                "rbe_action_cache_saved_execution_hits_total",
                "Verified Action Cache hits that carried valid execution_metadata execution timestamps",
                &[],
            ),
            execution_abandoned_total: counter_vec(
                r,
                "rbe_execution_abandoned_total",
                "Queued operations cancelled because no client followed them",
                &[],
            ),
            execution_unserved_total: counter_vec(
                r,
                "rbe_execution_unserved_total",
                "Queued operations failed because no connected worker could run them",
                &[],
            ),
            execution_worker_losses_total: counter_vec(
                r,
                "rbe_execution_worker_losses_total",
                "Executions whose worker was lost before reporting, by outcome: requeued or failed (too many losses)",
                &["outcome"],
            ),
            execution_lost_seconds_total: counter_vec(
                r,
                "rbe_execution_lost_seconds_total",
                "Worker time spent on executions whose worker was lost before reporting",
                &[],
            ),
            spot_instances: gauge_vec(
                r,
                "rbe_spot_instances",
                "Instances of each spot node group of the cluster, by instance type and zone",
                &["nodegroup", "instance_type", "zone"],
            ),
            spot_terminations_total: counter_vec(
                r,
                "rbe_spot_terminations_total",
                "Instances the spot node groups lost, by reason: interruption, rebalance, unhealthy, az_rebalance, scale_in, requested or other",
                &["nodegroup", "reason", "instance_type", "zone"],
            ),
            spot_launch_failures_total: counter_vec(
                r,
                "rbe_spot_launch_failures_total",
                "Launches the spot node groups could not complete, by reason: capacity, quota or other",
                &["nodegroup", "reason"],
            ),
            spot_node_lifetime_seconds: histogram_vec(
                r,
                "rbe_spot_node_lifetime_seconds",
                "Time from launch to termination of the spot instances, by termination reason",
                SPOT_LIFETIME_BUCKETS,
                &["nodegroup", "reason"],
            ),
            spot_price: gauge_vec(
                r,
                "rbe_spot_price_dollars_per_hour",
                "Current Linux spot price of the spot node groups' instance types, by zone",
                &["instance_type", "zone"],
            ),
            ondemand_price: gauge_vec(
                r,
                "rbe_ondemand_price_dollars_per_hour",
                "Linux on-demand price of the spot node groups' instance types in the region",
                &["instance_type"],
            ),
            cas_find_missing_blobs_total: counter_vec(
                r,
                "rbe_cas_find_missing_blobs_total",
                "Digests FindMissingBlobs asked each tier about, by result: present or absent; every digest the disk lacks costs a request to the remote tier",
                &["tier", "result"],
            ),
            cas_tier_op_seconds: histogram_vec(
                r,
                "rbe_cas_tier_op_seconds",
                "One operation of the tiered CAS on one tier (disk or remote), by op and outcome: ok, missing or error; read_stream ends when the stream opens",
                CAS_TIER_OP_BUCKETS,
                &["tier", "op", "outcome"],
            ),
            cas_backfill_blobs_total: counter_vec(
                r,
                "rbe_cas_backfill_blobs_total",
                "Blobs the S3 backfill handled, by outcome: uploaded, evicted or failed",
                &["outcome"],
            ),
            cas_backfill_bytes_total: counter_vec(
                r,
                "rbe_cas_backfill_bytes_total",
                "Bytes the S3 backfill uploaded",
                &[],
            ),
            action_cache_backfill_total: counter_vec(
                r,
                "rbe_action_cache_backfill_total",
                "Action results the S3 backfill handled, by outcome: uploaded, evicted (or expired) or failed",
                &["outcome"],
            ),
            cas_refresh_blobs_total: counter_vec(
                r,
                "rbe_cas_s3_refresh_blobs_total",
                "Old S3 blobs the refresh handled, by outcome: refreshed, unused or failed; reuploaded counts disk blobs in use that S3 had lost",
                &["outcome"],
            ),
            cas_refresh_bytes_total: counter_vec(
                r,
                "rbe_cas_s3_refresh_bytes_total",
                "Bytes the S3 refresh uploaded again, for the blobs S3 lost or could not renew in place",
                &[],
            ),
            cas_refresh_last_success: gauge(
                r,
                "rbe_cas_s3_refresh_last_success_timestamp_seconds",
                "Unix time the last S3 refresh of the CAS finished its listing",
            ),
            execution_adoptions_total: counter_vec(
                r,
                "rbe_execution_adoptions_total",
                "Executions workers kept running across a leader change, by outcome: new, queued (bound to a resubmitted operation), running (another worker has it) or invalid",
                &["outcome"],
            ),
            action_cache_update_validation_skips_total: counter_vec(
                r,
                "rbe_action_cache_update_validation_skips_total",
                "Action Cache updates rejected by validation, by reason: missing_blobs or cas_error",
                &["reason"],
            ),
            grpc_requests_total: counter_vec(
                r,
                "rbe_grpc_requests_total",
                "Total gRPC requests by service, method and status",
                &["service", "method", "status"],
            ),
            grpc_request_duration_seconds: histogram_vec(
                r,
                "rbe_grpc_request_duration_seconds",
                "gRPC request duration by service and method",
                GRPC_DURATION_BUCKETS,
                &["service", "method"],
            ),
            byte_stream_open_streams: gauge_vec(
                r,
                "rbe_byte_stream_open_streams",
                "ByteStream Read and Write streams open right now",
                &["method"],
            ),
            cas_zstd_bytes_total: counter_vec(
                r,
                "rbe_cas_zstd_bytes_total",
                "CAS blob bytes moved as zstd, by direction (read or write) and form (blob or wire)",
                &["direction", "form"],
            ),
            cas_size_bytes: gauge(r, "rbe_cas_size_bytes", "Current CAS size in bytes"),
            cas_entries: gauge(r, "rbe_cas_entries", "Current number of CAS entries"),
            proxy_requests_total: counter_vec(
                r,
                "rbe_proxy_requests_total",
                "Total pull-through proxy requests by upstream host and outcome",
                &["host", "status"],
            ),
            proxy_cache_hits_total: counter_vec(
                r,
                "rbe_proxy_cache_hits_total",
                "Pull-through proxy cache hits by asset class",
                &["class"],
            ),
            proxy_cache_misses_total: counter_vec(
                r,
                "rbe_proxy_cache_misses_total",
                "Pull-through proxy cache misses by asset class",
                &["class"],
            ),
            proxy_singleflight_coalesced_total: counter_vec(
                r,
                "rbe_proxy_singleflight_coalesced_total",
                "Requests merged into an in-flight fetch instead of hitting the origin",
                &[],
            ),
            proxy_request_duration_seconds: histogram_vec(
                r,
                "rbe_proxy_request_duration_seconds",
                "Pull-through proxy request duration by upstream host",
                PROXY_DURATION_BUCKETS,
                &["host"],
            ),
            proxy_upstream_bytes_total: counter_vec(
                r,
                "rbe_proxy_upstream_bytes_total",
                "Bytes downloaded from origins, i.e. traffic the cache did not save",
                &[],
            ),
            proxy_cache_hit_bytes_total: counter_vec(
                r,
                "rbe_proxy_cache_hit_bytes_total",
                "Bytes served from the pull-through cache or coalesced singleflight fetches without hitting upstream",
                &[],
            ),
            proxy_disk_size_bytes: gauge(
                r,
                "rbe_proxy_disk_size_bytes",
                "Bytes held by the pull-through cache on disk",
            ),
            bes_disk_size_bytes: gauge(
                r,
                "rbe_bes_disk_size_bytes",
                "Bytes the BES store takes on disk, at its last retention pass",
            ),
            proxy_entries: gauge(
                r,
                "rbe_proxy_entries",
                "Number of artifacts in the pull-through cache",
            ),
            process_cpu_seconds_total: counter_vec(
                r,
                "process_cpu_seconds_total",
                "Total user and system CPU time spent by the process in seconds",
                &[],
            ),
            process_resident_memory_bytes: gauge(
                r,
                "process_resident_memory_bytes",
                "Resident memory size of the process in bytes",
            ),
            process_cpu_usage_ratio: gauge(
                r,
                "process_cpu_usage_ratio",
                "Current CPU usage ratio of the process (0-1)",
            ),
            sandboxes_active: gauge_vec(
                r,
                "rbe_sandboxes_active",
                "Active sandboxes by mode (agent or run), pool (none or pool name) and state",
                &["mode", "pool", "state"],
            ),
            sandbox_creations_total: counter_vec(
                r,
                "rbe_sandbox_creations_total",
                "Total sandboxes created, by mode (agent or run) and pool (none or pool name)",
                &["mode", "pool"],
            ),
            sandbox_rejections_total: counter_vec(
                r,
                "rbe_sandbox_rejections_total",
                "Total sandbox creation rejections, by reason (quota_global, quota_owner, quota_mode, quota_pool, forbidden or invalid)",
                &["reason"],
            ),
            graph_workspaces: gauge(
                r,
                "rbe_graph_workspaces",
                "Number of Bazel dependency graph workspaces present in the catalog",
            ),
            graph_memory_bytes: gauge(
                r,
                "rbe_graph_memory_bytes",
                "Estimated heap memory in bytes held by resident CSR dependency graph indexes",
            ),
            graph_publishes_total: counter_vec(
                r,
                "rbe_graph_publishes_total",
                "Total graph snapshot publish attempts, by outcome (ok or error)",
                &["outcome"],
            ),
            github_webhook_total: counter_vec(
                r,
                "rbe_github_webhook_total",
                "GitHub webhook deliveries, by outcome",
                &["outcome"],
            ),
            github_status_posts_total: counter_vec(
                r,
                "rbe_github_status_posts_total",
                "GitHub Commit Status publishing attempts, by outcome",
                &["outcome"],
            ),
            github_status_pending_age_seconds: gauge(
                r,
                "rbe_github_status_pending_age_seconds",
                "Age of the oldest pending GitHub Commit Status",
            ),
            github_ci_runs_total: counter_vec(
                r,
                "rbe_github_ci_runs_total",
                "Native GitHub CI runs by event and outcome",
                &["event", "outcome"],
            ),
            github_ci_jobs_total: counter_vec(
                r,
                "rbe_github_ci_jobs_total",
                "Native GitHub CI jobs by terminal outcome",
                &["outcome"],
            ),
            github_ci_active_jobs: gauge(
                r,
                "rbe_github_ci_active_jobs",
                "Currently active native GitHub CI jobs",
            ),
            github_ci_scheduling_seconds: histogram(
                r,
                "rbe_github_ci_scheduling_seconds",
                "Seconds a native GitHub CI pod waited to be scheduled and start",
                GITHUB_CI_SCHEDULING_BUCKETS,
            ),
            github_ci_token_auth_total: counter_vec(
                r,
                "rbe_github_ci_token_auth_total",
                "Native GitHub CI ephemeral token authentication attempts by outcome",
                &["outcome"],
            ),
            github_ci_deliveries_total: counter_vec(
                r,
                "rbe_github_ci_deliveries_total",
                "Native GitHub CI webhook deliveries processed by event and outcome",
                &["event", "outcome"],
            ),
            github_ci_approvals_total: counter_vec(
                r,
                "rbe_github_ci_approvals_total",
                "Native GitHub CI pull-request approvals by method and outcome",
                &["method", "outcome"],
            ),
            build_graph_requests_total: counter_vec(
                r,
                "rbe_build_graph_requests_total",
                "Per-build graph requests, by route and outcome",
                &["route", "outcome"],
            ),
            build_graph_cache_evictions_total: counter_vec(
                r,
                "rbe_build_graph_cache_evictions_total",
                "Per-build overlay entries evicted from the LRU, by reason",
                &["reason"],
            ),
            registry,
        };

        metrics.initialize_proxy_series();
        for method in ["Read", "Write"] {
            metrics
                .byte_stream_open_streams
                .with_label_values(&[method])
                .set(0.0);
        }
        for outcome in ["ok", "error"] {
            metrics
                .graph_publishes_total
                .with_label_values(&[outcome])
                .inc_by(0.0);
        }
        for outcome in [
            "accepted",
            "duplicate",
            "ignored",
            "invalid_signature",
            "invalid_delivery",
            "invalid_json",
            "invalid_job",
            "invalid_repository",
            "unknown_tenant",
            "wrong_host",
            "too_large",
            "unconfigured",
            "storage_error",
        ] {
            metrics
                .github_webhook_total
                .with_label_values(&[outcome])
                .inc_by(0.0);
        }
        for outcome in [
            "success",
            "deduplicated",
            "reconciled",
            "fenced",
            "forbidden",
            "not_found",
            "retry",
        ] {
            metrics
                .github_status_posts_total
                .with_label_values(&[outcome])
                .inc_by(0.0);
        }
        metrics.github_status_pending_age_seconds.set(0.0);
        metrics.github_ci_active_jobs.set(0.0);
        for outcome in ["ok", "revoked", "expired", "invalid", "denied"] {
            metrics
                .github_ci_token_auth_total
                .with_label_values(&[outcome])
                .inc_by(0.0);
        }
        for method in ["check_run", "label"] {
            for outcome in ["approved", "duplicate", "denied", "stale"] {
                metrics
                    .github_ci_approvals_total
                    .with_label_values(&[method, outcome])
                    .inc_by(0.0);
            }
        }
        for route in ["snapshot", "delta"] {
            for outcome in ["ok", "error", "loading", "not_found", "traversal_limit"] {
                metrics
                    .build_graph_requests_total
                    .with_label_values(&[route, outcome])
                    .inc_by(0.0);
            }
        }
        metrics
            .build_graph_cache_evictions_total
            .with_label_values(&["lru"])
            .inc_by(0.0);
        metrics
    }

    /// Exports the proxy counter series whose label sets are known upfront at
    /// zero.
    ///
    /// A `CounterVec` exports nothing before its first increment; without this
    /// a fresh process would show hit-ratio panels as "No data" rather than
    /// zero, and `rate()` alerts on these counters would evaluate to nothing
    /// until the first event.
    fn initialize_proxy_series(&self) {
        self.action_cache_saved_execution_seconds_total
            .with_label_values(&[])
            .inc_by(0.0);
        self.action_cache_saved_execution_hits_total
            .with_label_values(&[])
            .inc_by(0.0);
        self.proxy_singleflight_coalesced_total
            .with_label_values(&[])
            .inc_by(0.0);
        self.proxy_upstream_bytes_total
            .with_label_values(&[])
            .inc_by(0.0);
        self.proxy_cache_hit_bytes_total
            .with_label_values(&[])
            .inc_by(0.0);
        for class in ["immutable", "mutable"] {
            self.proxy_cache_hits_total
                .with_label_values(&[class])
                .inc_by(0.0);
            self.proxy_cache_misses_total
                .with_label_values(&[class])
                .inc_by(0.0);
        }
    }

    /// Record the outcome and latency of a pull-through proxy request.
    pub fn record_proxy_request(&self, host: &str, status: &str, duration: Duration) {
        self.proxy_requests_total
            .with_label_values(&[host, status])
            .inc();
        self.proxy_request_duration_seconds
            .with_label_values(&[host])
            .observe(duration.as_secs_f64());
    }

    /// Record a pull-through cache hit for the given asset class.
    pub fn record_proxy_hit(&self, class: &str) {
        self.proxy_cache_hits_total
            .with_label_values(&[class])
            .inc();
    }

    /// Record a pull-through cache miss for the given asset class.
    pub fn record_proxy_miss(&self, class: &str) {
        self.proxy_cache_misses_total
            .with_label_values(&[class])
            .inc();
    }

    /// Record a request that joined an in-flight fetch instead of hitting the origin.
    pub fn record_proxy_coalesced(&self) {
        self.proxy_singleflight_coalesced_total
            .with_label_values(&[])
            .inc();
    }

    /// Record bytes pulled from an origin.
    pub fn record_proxy_upstream_bytes(&self, bytes: u64) {
        self.proxy_upstream_bytes_total
            .with_label_values(&[])
            .inc_by(bytes as f64);
    }

    /// Record bytes served from cache or coalesced without hitting an origin.
    pub fn record_proxy_cache_hit_bytes(&self, bytes: u64) {
        self.proxy_cache_hit_bytes_total
            .with_label_values(&[])
            .inc_by(bytes as f64);
    }

    /// Publish the BES store's disk footprint.
    pub fn record_bes_disk(&self, bytes: u64) {
        self.bes_disk_size_bytes.set(bytes as f64);
    }

    /// Publish the pull-through cache's disk footprint.
    pub fn record_proxy_disk(&self, bytes: u64, entries: u64) {
        self.proxy_disk_size_bytes.set(bytes as f64);
        self.proxy_entries.set(entries as f64);
    }

    /// Render all metrics in Prometheus text format.
    pub fn gather(&self) -> String {
        let metric_families = self.registry.gather();
        let mut buffer = Vec::new();
        let encoder = TextEncoder::new();
        if let Err(e) = encoder.encode(&metric_families, &mut buffer) {
            error!("Failed to encode Prometheus metrics: {}", e);
            return String::new();
        }
        String::from_utf8_lossy(&buffer).into_owned()
    }

    /// Record an Action Cache get request and its outcome tier.
    pub fn record_action_cache_get(&self, tier: ActionCacheHitTier) {
        self.action_cache_requests_total
            .with_label_values(&["get"])
            .inc();
        match tier {
            ActionCacheHitTier::L1 => self
                .action_cache_hits_total
                .with_label_values(&["l1"])
                .inc(),
            ActionCacheHitTier::L2 => self
                .action_cache_hits_total
                .with_label_values(&["l2"])
                .inc(),
            ActionCacheHitTier::Remote => self
                .action_cache_hits_total
                .with_label_values(&["remote"])
                .inc(),
            ActionCacheHitTier::Miss => self.action_cache_misses_total.with_label_values(&[]).inc(),
        }
    }

    /// Record `count` queued operations cancelled for lack of watchers.
    pub fn record_execution_abandoned(&self, count: usize) {
        self.execution_abandoned_total
            .with_label_values(&[])
            .inc_by(count as f64);
    }

    /// Record `count` queued operations failed for lack of a worker able to
    /// run them.
    pub fn record_execution_unserved(&self, count: usize) {
        self.execution_unserved_total
            .with_label_values(&[])
            .inc_by(count as f64);
    }

    /// Record one execution whose worker was lost after running it for
    /// `elapsed`.
    pub fn record_execution_worker_loss(&self, outcome: &str, elapsed: Duration) {
        self.execution_worker_losses_total
            .with_label_values(&[outcome])
            .inc();
        self.execution_lost_seconds_total
            .with_label_values(&[])
            .inc_by(elapsed.as_secs_f64());
    }

    /// Replace the instance counts of the spot node groups with `counts`
    /// (`nodegroup`, `instance_type`, `zone`, instances).
    pub fn set_spot_instances(&self, counts: &[(&str, &str, &str, usize)]) {
        self.spot_instances.reset();
        for (nodegroup, instance_type, zone, count) in counts {
            self.spot_instances
                .with_label_values(&[nodegroup, instance_type, zone])
                .set(*count as f64);
        }
    }

    /// Record one instance a spot node group lost, and how long it lived
    /// when its launch is known.
    pub fn record_spot_termination(
        &self,
        nodegroup: &str,
        reason: &str,
        instance_type: &str,
        zone: &str,
        lifetime: Option<Duration>,
    ) {
        self.spot_terminations_total
            .with_label_values(&[nodegroup, reason, instance_type, zone])
            .inc();
        if let Some(lifetime) = lifetime {
            self.spot_node_lifetime_seconds
                .with_label_values(&[nodegroup, reason])
                .observe(lifetime.as_secs_f64());
        }
    }

    /// Record one launch a spot node group could not complete.
    pub fn record_spot_launch_failure(&self, nodegroup: &str, reason: &str) {
        self.spot_launch_failures_total
            .with_label_values(&[nodegroup, reason])
            .inc();
    }

    /// Set the spot price of `instance_type` in `zone`.
    pub fn set_spot_price(&self, instance_type: &str, zone: &str, dollars_per_hour: f64) {
        self.spot_price
            .with_label_values(&[instance_type, zone])
            .set(dollars_per_hour);
    }

    /// Set the on-demand price of `instance_type`.
    pub fn set_ondemand_price(&self, instance_type: &str, dollars_per_hour: f64) {
        self.ondemand_price
            .with_label_values(&[instance_type])
            .set(dollars_per_hour);
    }

    /// Drop every spot gauge, on a replica that no longer leads.
    pub fn clear_spot(&self) {
        self.spot_instances.reset();
        self.spot_price.reset();
        self.ondemand_price.reset();
        self.node_group_instance_info.reset();
    }

    /// Record the digests one FindMissingBlobs asked `tier` about and how
    /// many it held.
    pub fn record_cas_find_missing(&self, tier: &str, present: u64, absent: u64) {
        self.cas_find_missing_blobs_total
            .with_label_values(&[tier, "present"])
            .inc_by(present as f64);
        self.cas_find_missing_blobs_total
            .with_label_values(&[tier, "absent"])
            .inc_by(absent as f64);
    }

    /// Record how long one operation of the tiered CAS took on `tier`.
    pub fn record_cas_tier_op(&self, tier: &str, op: &str, outcome: &str, seconds: f64) {
        self.cas_tier_op_seconds
            .with_label_values(&[tier, op, outcome])
            .observe(seconds);
    }

    /// Record one blob handled by the S3 backfill; `bytes` counts only when
    /// it was uploaded.
    pub fn record_cas_backfill(&self, outcome: &str, bytes: u64) {
        self.cas_backfill_blobs_total
            .with_label_values(&[outcome])
            .inc();
        if outcome == "uploaded" {
            self.cas_backfill_bytes_total
                .with_label_values(&[])
                .inc_by(bytes as f64);
        }
    }

    /// Record one old S3 blob handled by the refresh and the bytes it
    /// uploaded again, `0` unless S3 lost it or could not renew it in place.
    pub fn record_cas_refresh(&self, outcome: &str, uploaded_bytes: u64) {
        self.cas_refresh_blobs_total
            .with_label_values(&[outcome])
            .inc();
        self.cas_refresh_bytes_total
            .with_label_values(&[])
            .inc_by(uploaded_bytes as f64);
    }

    /// Record a refresh of the CAS that listed the whole bucket.
    pub fn record_cas_refresh_done(&self) {
        self.cas_refresh_last_success
            .set(chrono::Utc::now().timestamp() as f64);
    }

    /// Record one execution a worker reported at registration.
    pub fn record_execution_adoption(&self, outcome: &str) {
        self.execution_adoptions_total
            .with_label_values(&[outcome])
            .inc();
    }

    /// Record one action result handled by the S3 backfill.
    pub fn record_action_cache_backfill(&self, outcome: &str) {
        self.action_cache_backfill_total
            .with_label_values(&[outcome])
            .inc();
    }

    /// Record an Action Cache hit discarded because its outputs left the CAS.
    pub fn record_action_cache_stale_hit(&self) {
        self.action_cache_stale_hits_total
            .with_label_values(&[])
            .inc();
    }

    /// Record original worker execution time avoided by a verified Action Cache
    /// hit that carried valid execution timestamps.
    pub fn record_action_cache_saved_execution(&self, duration: Duration) {
        self.action_cache_saved_execution_seconds_total
            .with_label_values(&[])
            .inc_by(duration.as_secs_f64());
        self.action_cache_saved_execution_hits_total
            .with_label_values(&[])
            .inc();
    }

    /// Record an Action Cache update request and, if it was not stored, the
    /// reason it was skipped.
    pub fn record_action_cache_update(&self, skipped: Option<&str>) {
        self.action_cache_requests_total
            .with_label_values(&["update"])
            .inc();
        if let Some(reason) = skipped {
            self.action_cache_update_validation_skips_total
                .with_label_values(&[reason])
                .inc();
        }
    }

    /// Record a completed gRPC request.
    pub fn record_grpc_request(
        &self,
        service: &str,
        method: &str,
        duration: Duration,
        status: &str,
    ) {
        self.grpc_requests_total
            .with_label_values(&[service, method, status])
            .inc();
        self.grpc_request_duration_seconds
            .with_label_values(&[service, method])
            .observe(duration.as_secs_f64());
    }

    /// Counts a ByteStream `method` stream as open until the returned guard
    /// drops.
    pub fn open_byte_stream(&self, method: &str) -> OpenStream {
        let gauge = self.byte_stream_open_streams.with_label_values(&[method]);
        gauge.inc();
        OpenStream(gauge)
    }

    /// Counts one blob moved as zstd in `direction`: `blob` bytes that went
    /// over the wire as `wire` bytes.
    pub fn record_zstd_transfer(&self, direction: &str, blob: u64, wire: u64) {
        self.cas_zstd_bytes_total
            .with_label_values(&[direction, "blob"])
            .inc_by(blob as f64);
        self.cas_zstd_bytes_total
            .with_label_values(&[direction, "wire"])
            .inc_by(wire as f64);
    }

    /// Record the scheduler queue length and the worker fleet's load.
    pub fn record_leader(&self, leads: bool) {
        self.leader.set(if leads { 1.0 } else { 0.0 });
    }

    pub fn record_autoscale_target(&self, workers: usize) {
        self.autoscale_target_workers.set(workers as f64);
    }

    pub fn set_node_group_nodes(&self, nodegroup: &str, nodes: usize) {
        self.node_group_nodes
            .with_label_values(&[nodegroup])
            .set(nodes as f64);
    }

    /// Publish one instance type configured for `nodegroup`.
    pub fn set_node_group_instance_type(&self, nodegroup: &str, instance_type: &str) {
        self.node_group_instance_info
            .with_label_values(&[nodegroup, instance_type])
            .set(1.0);
    }

    /// Drop stale nodegroup-to-instance-type associations.
    pub fn clear_node_group_instance_info(&self) {
        self.node_group_instance_info.reset();
    }

    /// Add the node-seconds one scaling observation covers.
    pub fn record_node_group_node_seconds(&self, nodegroup: &str, nodes: usize, elapsed: Duration) {
        self.node_group_node_seconds_total
            .with_label_values(&[nodegroup])
            .inc_by(nodes as f64 * elapsed.as_secs_f64());
    }

    /// Count an accepted zero-to-N scaling transition.
    pub fn record_node_group_cold_start(&self, nodegroup: &str) {
        self.node_group_cold_starts_total
            .with_label_values(&[nodegroup])
            .inc();
    }

    /// Observe a cold start whose first node just became Ready.
    pub fn record_node_group_first_ready(&self, nodegroup: &str, elapsed: Duration) {
        self.node_group_cold_start_duration_seconds
            .with_label_values(&[nodegroup])
            .observe(elapsed.as_secs_f64());
    }

    /// Replace the planner state of every warm profile with `states`, so a
    /// profile that left the window drops out instead of keeping its last one.
    pub fn record_warm_planner(&self, states: &[(String, &str)]) {
        self.warm_profile_state.reset();
        for (profile, state) in states {
            self.warm_profile_state
                .with_label_values(&[profile.as_str(), state])
                .set(1.0);
        }
    }

    /// Count a producer job the leader launched for `profile`.
    pub fn record_warm_producer_launch(&self, profile: &str) {
        self.warm_producer_launches_total
            .with_label_values(&[profile])
            .inc();
    }

    /// Record when the image the leader serves for `profile` was published.
    pub fn record_warm_image(&self, profile: &str, published_at_secs: f64) {
        self.warm_image_published
            .with_label_values(&[profile])
            .set(published_at_secs);
    }

    /// Record when the image the leader serves to `job` was published, 0
    /// when no image serves it.
    pub fn record_warm_job_image(&self, job: &str, published_at_secs: f64) {
        self.warm_job_image_published
            .with_label_values(&[job])
            .set(published_at_secs);
    }

    /// Record a producer round that published an image of `profile`: the
    /// chunks of the image and the ones the round uploaded, the bytes it
    /// uploaded, and the seconds its warm and publish phases took.
    pub fn record_warm_round(
        &self,
        profile: &str,
        chunks: u64,
        uploaded_chunks: u64,
        uploaded_bytes: u64,
        warm_secs: f64,
        publish_secs: f64,
    ) {
        self.warm_rounds_total.with_label_values(&[profile]).inc();
        self.warm_round_chunks_total
            .with_label_values(&[profile, "total"])
            .inc_by(chunks as f64);
        self.warm_round_chunks_total
            .with_label_values(&[profile, "uploaded"])
            .inc_by(uploaded_chunks as f64);
        self.warm_round_bytes_total
            .with_label_values(&[profile])
            .inc_by(uploaded_bytes as f64);
        self.warm_round_seconds_total
            .with_label_values(&[profile, "warm"])
            .inc_by(warm_secs.max(0.0));
        self.warm_round_seconds_total
            .with_label_values(&[profile, "publish"])
            .inc_by(publish_secs.max(0.0));
    }

    /// Record a warm image generation of `profile` the leader collected:
    /// the chunks it deleted with their compressed bytes, and the ones a
    /// served generation still holds.
    pub fn record_warm_collected(&self, profile: &str, deleted: u64, bytes: u64, kept: u64) {
        self.warm_collected_generations_total
            .with_label_values(&[profile])
            .inc();
        self.warm_collected_chunks_total
            .with_label_values(&[profile, "deleted"])
            .inc_by(deleted as f64);
        self.warm_collected_chunks_total
            .with_label_values(&[profile, "kept"])
            .inc_by(kept as f64);
        self.warm_collected_bytes_total
            .with_label_values(&[profile])
            .inc_by(bytes as f64);
    }

    /// Record what the leader's renewal of the served warm images did with
    /// `count` S3 objects: `fresh`, `renewed` or `missing`.
    pub fn record_warm_renewed(&self, outcome: &str, count: u64) {
        self.warm_renewed_objects_total
            .with_label_values(&[outcome])
            .inc_by(count as f64);
    }

    /// Replaces the active sandbox gauge snapshot by `(mode, pool, state)`.
    pub fn record_sandboxes_active(&self, counts: &[(&str, &str, &str, usize)]) {
        self.sandboxes_active.reset();
        for &(mode, pool, state, count) in counts {
            self.sandboxes_active
                .with_label_values(&[mode, pool, state])
                .set(count as f64);
        }
    }

    /// Counts a sandbox successfully created in `mode` (`agent` or `run`) and `pool`.
    pub fn record_sandbox_creation(&self, mode: &str, pool: &str) {
        self.sandbox_creations_total
            .with_label_values(&[mode, pool])
            .inc();
    }

    /// Counts a sandbox creation rejected for `reason`.
    pub fn record_sandbox_rejection(&self, reason: &str) {
        self.sandbox_rejections_total
            .with_label_values(&[reason])
            .inc();
    }

    /// Updates the dependency graph workspace count and resident CSR memory gauges.
    pub fn record_graph_stats(&self, workspaces: usize, memory_bytes: usize) {
        self.graph_workspaces.set(workspaces as f64);
        self.graph_memory_bytes.set(memory_bytes as f64);
    }

    /// Records one graph snapshot publish attempt (`ok` or `error`).
    pub fn record_graph_publish(&self, ok: bool) {
        let outcome = if ok { "ok" } else { "error" };
        self.graph_publishes_total
            .with_label_values(&[outcome])
            .inc();
    }

    /// Records a verified or rejected GitHub webhook delivery.
    pub fn record_github_webhook(&self, outcome: &str) {
        self.github_webhook_total
            .with_label_values(&[outcome])
            .inc();
    }

    /// Records a Commit Status POST, reconciliation or bounded retry.
    pub fn record_github_status_post(&self, outcome: &str) {
        self.github_status_posts_total
            .with_label_values(&[outcome])
            .inc();
    }

    /// Sets the age of the oldest queued pending Commit Status.
    pub fn set_github_status_pending_age(&self, seconds: i64) {
        self.github_status_pending_age_seconds
            .set(seconds.max(0) as f64);
    }

    /// Records a native GitHub CI run lifecycle event (`event` e.g. `push`,
    /// `pull_request`, `rerun`; `outcome` e.g. `started`, `awaiting_approval`,
    /// `config_error`, `no_config`, `cancelled`, `completed`).
    pub fn record_github_ci_run(&self, event: &str, outcome: &str) {
        self.github_ci_runs_total
            .with_label_values(&[event, outcome])
            .inc();
    }

    /// Records a native GitHub CI job reaching a terminal or retried outcome.
    pub fn record_github_ci_job(&self, outcome: &str) {
        self.github_ci_jobs_total
            .with_label_values(&[outcome])
            .inc();
    }

    /// Sets the number of currently active native GitHub CI jobs.
    pub fn set_github_ci_active_jobs(&self, count: usize) {
        self.github_ci_active_jobs.set(count as f64);
    }

    /// Observes how long a native GitHub CI pod waited before starting.
    pub fn observe_github_ci_scheduling_seconds(&self, seconds: f64) {
        self.github_ci_scheduling_seconds.observe(seconds.max(0.0));
    }

    /// Records a `ferris_ci_v1` ephemeral token authentication outcome.
    pub fn record_github_ci_token_auth(&self, outcome: &str) {
        self.github_ci_token_auth_total
            .with_label_values(&[outcome])
            .inc();
    }

    /// Records a native GitHub CI webhook delivery outcome.
    pub fn record_github_ci_delivery(&self, event: &str, outcome: &str) {
        self.github_ci_deliveries_total
            .with_label_values(&[event, outcome])
            .inc();
    }

    /// Records a native GitHub CI pull-request approval attempt.
    pub fn record_github_ci_approval(&self, method: &str, outcome: &str) {
        self.github_ci_approvals_total
            .with_label_values(&[method, outcome])
            .inc();
    }

    /// Records one per-build graph request without unbounded tenant or invocation labels.
    pub fn record_build_graph_request(&self, route: &str, outcome: &str) {
        self.build_graph_requests_total
            .with_label_values(&[route, outcome])
            .inc();
    }

    /// Records an overlay entry evicted from the independent build graph LRU.
    pub fn record_build_graph_cache_eviction(&self, reason: &str) {
        self.build_graph_cache_evictions_total
            .with_label_values(&[reason])
            .inc();
    }

    pub fn record_execution_load(&self, queued: usize, load: FleetLoad) {
        self.execution_queued_actions.set(queued as f64);
        self.execution_running_actions.set(load.running as f64);
        self.workers.set(load.workers as f64);
        self.worker_slots.set(load.slots as f64);
        self.worker_free_slots.set(load.free_slots as f64);
    }

    /// Record one finished execution of `tenant` and the worker time it took.
    pub fn record_tenant_execution(&self, tenant: &Tenant, outcome: &str, ran: Duration) {
        let tenant = tenant_label(tenant);
        self.tenant_executions_total
            .with_label_values(&[tenant, outcome])
            .inc();
        self.tenant_execution_seconds_total
            .with_label_values(&[tenant])
            .inc_by(ran.as_secs_f64());
    }

    /// Record worker CPU-seconds (`execution_duration * cpu_slots`) consumed
    /// by `tenant`.
    pub fn record_tenant_cpu_seconds(&self, tenant: &Tenant, cpu_seconds: f64) {
        if cpu_seconds > 0.0 {
            self.tenant_cpu_seconds_total
                .with_label_values(&[tenant_label(tenant)])
                .inc_by(cpu_seconds);
        }
    }

    /// Record one Action Cache lookup of `tenant`.
    pub fn record_tenant_cache_lookup(&self, tenant: &Tenant, hit: bool) {
        self.tenant_action_cache_lookups_total
            .with_label_values(&[tenant_label(tenant), if hit { "hit" } else { "miss" }])
            .inc();
    }

    /// Record wire `bytes` transferred with clients for `tenant`
    /// (`direction`: `"read"` for bytes served or `"write"` for bytes received).
    pub fn record_tenant_cas_bytes(&self, tenant: &Tenant, direction: &str, bytes: u64) {
        if bytes > 0 {
            self.tenant_cas_bytes_total
                .with_label_values(&[tenant_label(tenant), direction])
                .inc_by(bytes as f64);
        }
    }

    /// Record one gRPC request handled for `tenant` (`service`: `"cas"`, `"ac"`,
    /// `"bes"` or `"remote_asset"`).
    pub fn record_tenant_request(&self, tenant: &Tenant, service: &str) {
        self.tenant_requests_total
            .with_label_values(&[tenant_label(tenant), service])
            .inc();
    }

    /// Record one Remote Asset `FetchBlob` outcome for `tenant`, and for
    /// successful resolutions (`"cache_hit"` or `"upstream_fetch"`) record the
    /// resolved artifact `bytes`.
    pub fn record_tenant_remote_asset_fetch(&self, tenant: &Tenant, outcome: &str, bytes: u64) {
        let tenant = tenant_label(tenant);
        self.tenant_remote_asset_fetches_total
            .with_label_values(&[tenant, outcome])
            .inc();
        if bytes > 0 && matches!(outcome, "cache_hit" | "upstream_fetch") {
            self.tenant_remote_asset_bytes_total
                .with_label_values(&[tenant, outcome])
                .inc_by(bytes as f64);
        }
    }

    /// Replace the per-tenant queued and running gauges with `load`, one
    /// `(tenant, queued, running)` per tenant with any action.
    pub fn record_tenant_actions(&self, load: &[(Tenant, usize, usize)]) {
        self.tenant_actions.reset();
        for (tenant, queued, running) in load {
            let tenant = tenant_label(tenant);
            self.tenant_actions
                .with_label_values(&[tenant, "queued"])
                .set(*queued as f64);
            self.tenant_actions
                .with_label_values(&[tenant, "running"])
                .set(*running as f64);
        }
    }

    /// Record how long one executed action of `mnemonic` spent in `phase`.
    /// The time queued depends on the load, not on the action, so only the
    /// worker's phases are kept by mnemonic.
    pub fn record_execution_phase(&self, phase: &str, mnemonic: &str, duration: Duration) {
        self.execution_phase_seconds
            .with_label_values(&[phase])
            .observe(duration.as_secs_f64());
        if phase != "queued" {
            let mnemonic = if mnemonic.is_empty() {
                "unknown"
            } else {
                mnemonic
            };
            self.execution_mnemonic_phase_seconds
                .with_label_values(&[mnemonic, phase])
                .observe(duration.as_secs_f64());
        }
    }

    /// Record the input root one executed action materialized.
    pub fn record_execution_inputs(&self, mnemonic: &str, files: u64, bytes: u64) {
        let mnemonic = if mnemonic.is_empty() {
            "unknown"
        } else {
            mnemonic
        };
        self.execution_input_bytes
            .with_label_values(&[mnemonic])
            .observe(bytes as f64);
        self.execution_input_files
            .with_label_values(&[mnemonic])
            .observe(files as f64);
    }

    /// Record where the input files of one executed action came from, by
    /// the age of the worker's blob cache: a worker starts with an empty one.
    pub fn record_input_sources(&self, stats: &rbe_core::worker_report::InputStats) {
        let downloaded_files = stats.files.saturating_sub(stats.cached_files);
        let cached_bytes = stats.bytes.saturating_sub(stats.downloaded_bytes);
        let cache_age = cache_age_label(stats.cache_age_secs);
        for (source, files, bytes) in [
            ("cache", stats.cached_files, cached_bytes),
            ("download", downloaded_files, stats.downloaded_bytes),
        ] {
            self.execution_input_files_total
                .with_label_values(&[source, cache_age])
                .inc_by(files as f64);
            self.execution_input_bytes_total
                .with_label_values(&[source, cache_age])
                .inc_by(bytes as f64);
        }
    }

    /// Record cgroup OOM kills and peak memory usage for one executed action.
    pub fn record_execution_memory(&self, mnemonic: &str, oom_kills: u64, peak_bytes: Option<u64>) {
        let mnemonic = if mnemonic.is_empty() {
            "unknown"
        } else {
            mnemonic
        };
        if oom_kills > 0 {
            self.execution_oom_kills_total
                .with_label_values(&[mnemonic])
                .inc_by(oom_kills as f64);
        }
        if let Some(bytes) = peak_bytes.filter(|&b| b > 0) {
            self.execution_memory_peak_bytes
                .with_label_values(&[mnemonic])
                .observe(bytes as f64);
        }
    }

    /// Record one bounded OOM retry decision (`requeued`, `exhausted`, or `no_larger_worker`).
    pub fn record_execution_oom_retry(&self, outcome: &str) {
        self.execution_oom_retries_total
            .with_label_values(&[outcome])
            .inc();
    }

    /// Record one `phase` of BES storage work.
    pub fn record_bes_store(&self, phase: &str, duration: Duration) {
        self.bes_store_seconds
            .with_label_values(&[phase])
            .observe(duration.as_secs_f64());
    }

    /// Record a Bazel invocation whose stream reached its final status.
    pub fn record_bes_build(&self, command: &str, status: &str, image: &str, duration: Duration) {
        self.bes_builds_total
            .with_label_values(&[command, status, image])
            .inc();
        self.bes_build_duration_seconds
            .with_label_values(&[command, status, image])
            .observe(duration.as_secs_f64());
    }

    /// Record the critical path Bazel reported for a build.
    pub fn record_bes_critical_path(&self, command: &str, duration: Duration) {
        self.bes_critical_path_seconds
            .with_label_values(&[command])
            .observe(duration.as_secs_f64());
    }

    /// Record current CAS size and entry count.
    pub fn record_cas_stats(&self, bytes: u64, entries: u64) {
        self.cas_size_bytes.set(bytes as f64);
        self.cas_entries.set(entries as f64);
    }

    /// Spawns a task that samples this process's CPU and resident memory every
    /// 15 seconds for the `process_*` metrics.
    pub fn spawn_process_collector(self: Arc<Self>) {
        tokio::spawn(async move {
            let mut system = System::new_with_specifics(
                RefreshKind::nothing().with_processes(ProcessRefreshKind::everything()),
            );
            let pid = Pid::from_u32(std::process::id());
            let mut interval = interval(Duration::from_secs(PROCESS_COLLECTOR_INTERVAL_SECS));

            loop {
                interval.tick().await;
                system.refresh_processes_specifics(
                    ProcessesToUpdate::Some(&[pid]),
                    false,
                    ProcessRefreshKind::everything(),
                );

                if let Some(process) = system.process(pid) {
                    let memory = process.memory();
                    let cpu_percent_since_last_sample = process.cpu_usage() as f64;
                    let cpu_ratio = cpu_percent_since_last_sample / 100.0;
                    let interval_seconds = PROCESS_COLLECTOR_INTERVAL_SECS as f64;
                    let cpu_seconds_delta = cpu_ratio * interval_seconds;

                    self.process_resident_memory_bytes.set(memory as f64);
                    self.process_cpu_usage_ratio.set(cpu_ratio);
                    self.process_cpu_seconds_total
                        .with_label_values(&[])
                        .inc_by(cpu_seconds_delta);

                    debug!(
                        "Process metrics updated: memory={} bytes, cpu_usage={:.2}%, cpu_seconds_delta={:.4}",
                        memory, cpu_percent_since_last_sample, cpu_seconds_delta
                    );
                } else {
                    error!("Failed to read current process info for metrics");
                }
            }
        });
    }
}

/// One open ByteStream stream in `rbe_byte_stream_open_streams`, released on
/// drop whichever way the stream ends.
#[derive(Debug)]
pub struct OpenStream(Gauge);

impl Drop for OpenStream {
    fn drop(&mut self) {
        self.0.dec();
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_execution_load_is_exported_under_the_names_the_autoscaler_reads() {
        let metrics = Metrics::new();
        metrics.record_execution_load(
            7,
            FleetLoad {
                workers: 2,
                slots: 32,
                free_slots: 5,
                running: 27,
            },
        );

        let text = metrics.gather();
        for line in [
            "rbe_execution_queued_actions 7",
            "rbe_execution_running_actions 27",
            "rbe_workers 2",
            "rbe_worker_slots 32",
            "rbe_worker_free_slots 5",
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing {line:?} in\n{text}"
            );
        }
    }

    #[test]
    fn tenant_metrics_name_the_tenant_or_shared() {
        let metrics = Metrics::new();
        let acme = Tenant::parse("acme").unwrap();
        metrics.record_tenant_execution(&acme, "success", Duration::from_millis(1500));
        metrics.record_tenant_execution(&Tenant::shared(), "nonzero", Duration::from_secs(2));
        metrics.record_tenant_cpu_seconds(&acme, 3.0);
        metrics.record_tenant_cache_lookup(&acme, true);
        metrics.record_tenant_actions(&[(acme.clone(), 3, 1)]);
        metrics.record_tenant_actions(&[(Tenant::shared(), 0, 2)]);

        let text = metrics.gather();
        for line in [
            r#"rbe_tenant_executions_total{outcome="success",tenant="acme"} 1"#,
            r#"rbe_tenant_executions_total{outcome="nonzero",tenant="shared"} 1"#,
            r#"rbe_tenant_execution_seconds_total{tenant="acme"} 1.5"#,
            r#"rbe_tenant_cpu_seconds_total{tenant="acme"} 3"#,
            r#"rbe_tenant_action_cache_lookups_total{result="hit",tenant="acme"} 1"#,
            r#"rbe_tenant_actions{state="running",tenant="shared"} 2"#,
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing {line:?} in\n{text}"
            );
        }
        assert!(
            !text.contains(r#"rbe_tenant_actions{state="queued",tenant="acme"}"#),
            "a tenant with nothing left drops out of the gauge"
        );
    }

    #[test]
    fn action_cache_metrics_are_exported_by_tier_and_reason() {
        let metrics = Metrics::new();

        metrics.record_action_cache_get(ActionCacheHitTier::L1);
        metrics.record_action_cache_get(ActionCacheHitTier::L2);
        metrics.record_action_cache_get(ActionCacheHitTier::Miss);
        metrics.record_action_cache_update(None);
        metrics.record_action_cache_update(Some("missing_blobs"));

        let output = metrics.gather();
        assert!(output.contains("rbe_action_cache_requests_total{method=\"get\"}"));
        assert!(output.contains("rbe_action_cache_hits_total{tier=\"l1\"}"));
        assert!(output.contains("rbe_action_cache_hits_total{tier=\"l2\"}"));
        assert!(output.contains("rbe_action_cache_misses_total"));
        assert!(output
            .contains("rbe_action_cache_update_validation_skips_total{reason=\"missing_blobs\"}"));
    }

    #[test]
    fn grpc_metrics_are_exported_by_service_method_and_status() {
        let metrics = Metrics::new();
        metrics.record_grpc_request("cas", "FindMissingBlobs", Duration::from_millis(5), "ok");

        let output = metrics.gather();
        assert!(output.contains(
            "rbe_grpc_requests_total{method=\"FindMissingBlobs\",service=\"cas\",status=\"ok\"}"
        ));
        assert!(output.contains(
            "rbe_grpc_request_duration_seconds_bucket{method=\"FindMissingBlobs\",service=\"cas\""
        ));
    }

    #[test]
    fn open_byte_streams_are_counted_until_their_guard_drops() {
        let metrics = Metrics::new();
        let open = |method: &str| format!("rbe_byte_stream_open_streams{{method=\"{method}\"}}");
        let gathered = |line: String| metrics.gather().lines().any(|l| l == line);

        assert!(gathered(format!("{} 0", open("Read"))));
        assert!(gathered(format!("{} 0", open("Write"))));

        let first = metrics.open_byte_stream("Read");
        let second = metrics.open_byte_stream("Read");
        let write = metrics.open_byte_stream("Write");
        assert!(gathered(format!("{} 2", open("Read"))));
        assert!(gathered(format!("{} 1", open("Write"))));

        drop(first);
        drop(write);
        assert!(gathered(format!("{} 1", open("Read"))));
        assert!(gathered(format!("{} 0", open("Write"))));
        drop(second);
        assert!(gathered(format!("{} 0", open("Read"))));
    }

    #[test]
    fn worker_phases_are_also_kept_by_mnemonic_and_the_queue_is_not() {
        let metrics = Metrics::new();
        metrics.record_execution_phase("input_fetch", "JsRunBinary", Duration::from_secs(3));
        metrics.record_execution_phase("queued", "JsRunBinary", Duration::from_secs(9));
        metrics.record_execution_phase("cleanup", "", Duration::from_millis(50));
        let output = metrics.gather();

        assert!(output.contains(
            r#"rbe_execution_mnemonic_phase_seconds_sum{mnemonic="JsRunBinary",phase="input_fetch"} 3"#
        ));
        assert!(output.contains(
            r#"rbe_execution_mnemonic_phase_seconds_count{mnemonic="unknown",phase="cleanup"} 1"#
        ));
        assert!(!output.contains(r#"mnemonic="JsRunBinary",phase="queued""#));
        assert!(output.contains(r#"rbe_execution_phase_seconds_sum{phase="queued"} 9"#));
    }

    #[test]
    fn build_and_input_metrics_are_exported_by_their_labels() {
        let metrics = Metrics::new();
        metrics.record_bes_build("build", "success", "warm", Duration::from_secs(42));
        metrics.record_bes_build("test", "failure", "cold", Duration::from_secs(3));
        metrics.record_bes_critical_path("build", Duration::from_secs(9));
        metrics.record_execution_inputs("ViteBuild", 35_492, 300_000_000);
        metrics.record_execution_inputs("", 2, 10);

        let output = metrics.gather();
        assert!(output.contains(
            "rbe_bes_builds_total{command=\"build\",image=\"warm\",status=\"success\"} 1"
        ));
        assert!(output.contains(
            "rbe_bes_builds_total{command=\"test\",image=\"cold\",status=\"failure\"} 1"
        ));
        assert!(output.contains(
            "rbe_bes_build_duration_seconds_sum{command=\"build\",image=\"warm\",status=\"success\"} 42"
        ));
        assert!(output.contains("rbe_bes_critical_path_seconds_sum{command=\"build\"} 9"));
        assert!(output.contains("rbe_execution_input_files_sum{mnemonic=\"ViteBuild\"} 35492"));
        assert!(output.contains("rbe_execution_input_bytes_count{mnemonic=\"unknown\"} 1"));
    }

    #[test]
    fn node_group_metrics_accumulate_usage_and_cold_start_durations() {
        let metrics = Metrics::new();
        metrics.record_node_group_node_seconds("workers", 2, Duration::from_secs(5));
        metrics.record_node_group_node_seconds("workers", 3, Duration::from_secs(5));
        metrics.record_node_group_cold_start("workers");
        metrics.record_node_group_first_ready("workers", Duration::from_secs(25));

        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_node_group_node_seconds_total{nodegroup="workers"} 25"#,
                r#"rbe_node_group_cold_starts_total{nodegroup="workers"} 1"#,
                r#"rbe_node_group_cold_start_duration_seconds_sum{nodegroup="workers"} 25"#,
                r#"rbe_node_group_cold_start_duration_seconds_count{nodegroup="workers"} 1"#,
            ],
        );
    }

    #[test]
    fn input_sources_split_files_and_bytes_between_cache_and_download() {
        let metrics = Metrics::new();
        metrics.record_input_sources(&rbe_core::worker_report::InputStats {
            files: 10,
            bytes: 1_000,
            groups: Vec::new(),
            cached_files: 7,
            downloaded_bytes: 400,
            cache_age_secs: 90,
        });
        metrics.record_input_sources(&rbe_core::worker_report::InputStats {
            files: 4,
            bytes: 100,
            groups: Vec::new(),
            cached_files: 4,
            downloaded_bytes: 0,
            cache_age_secs: 3 * 60 * 60,
        });

        let output = metrics.gather();
        for line in [
            r#"rbe_execution_input_files_total{cache_age="under_5m",source="cache"} 7"#,
            r#"rbe_execution_input_files_total{cache_age="under_5m",source="download"} 3"#,
            r#"rbe_execution_input_bytes_total{cache_age="under_5m",source="cache"} 600"#,
            r#"rbe_execution_input_bytes_total{cache_age="under_5m",source="download"} 400"#,
            r#"rbe_execution_input_files_total{cache_age="over_2h",source="cache"} 4"#,
            r#"rbe_execution_input_files_total{cache_age="over_2h",source="download"} 0"#,
        ] {
            assert!(output.contains(line), "missing {line}");
        }
        assert_eq!(cache_age_label(299), "under_5m");
        assert_eq!(cache_age_label(300), "5m_to_30m");
        assert_eq!(cache_age_label(1800), "30m_to_2h");
    }

    /// Fails unless every one of `lines` is a whole line of `text`.
    fn assert_exported(text: &str, lines: &[&str]) {
        for line in lines {
            assert!(
                text.lines().any(|l| l == *line),
                "missing {line:?} in\n{text}"
            );
        }
    }

    #[test]
    fn proxy_requests_are_counted_by_host_and_status_and_timed_by_host() {
        let metrics = Metrics::new();
        metrics.record_proxy_request("pypi.org", "hit", Duration::from_millis(500));
        metrics.record_proxy_request("pypi.org", "miss", Duration::from_secs(2));
        metrics.record_proxy_request("invalid", "bad_request", Duration::ZERO);
        metrics.record_proxy_coalesced();
        metrics.record_proxy_coalesced();

        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_proxy_requests_total{host="pypi.org",status="hit"} 1"#,
                r#"rbe_proxy_requests_total{host="pypi.org",status="miss"} 1"#,
                r#"rbe_proxy_requests_total{host="invalid",status="bad_request"} 1"#,
                r#"rbe_proxy_request_duration_seconds_count{host="pypi.org"} 2"#,
                r#"rbe_proxy_request_duration_seconds_sum{host="pypi.org"} 2.5"#,
                r#"rbe_proxy_request_duration_seconds_bucket{host="pypi.org",le="0.5"} 1"#,
                r#"rbe_proxy_request_duration_seconds_count{host="invalid"} 1"#,
                "rbe_proxy_singleflight_coalesced_total 2",
            ],
        );
    }

    #[test]
    fn abandoned_and_unserved_operations_add_up_in_their_own_counters() {
        let metrics = Metrics::new();
        metrics.record_execution_abandoned(3);
        metrics.record_execution_abandoned(2);
        metrics.record_execution_unserved(4);

        assert_exported(
            &metrics.gather(),
            &[
                "rbe_execution_abandoned_total 5",
                "rbe_execution_unserved_total 4",
            ],
        );
    }

    #[test]
    fn find_missing_splits_the_digests_of_each_tier_by_result() {
        let metrics = Metrics::new();
        metrics.record_cas_find_missing("disk", 7, 3);
        metrics.record_cas_find_missing("disk", 1, 0);
        metrics.record_cas_find_missing("remote", 0, 3);

        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_cas_find_missing_blobs_total{result="present",tier="disk"} 8"#,
                r#"rbe_cas_find_missing_blobs_total{result="absent",tier="disk"} 3"#,
                r#"rbe_cas_find_missing_blobs_total{result="present",tier="remote"} 0"#,
                r#"rbe_cas_find_missing_blobs_total{result="absent",tier="remote"} 3"#,
            ],
        );
    }

    #[test]
    fn the_s3_backfill_counts_bytes_only_for_uploaded_blobs() {
        let metrics = Metrics::new();
        metrics.record_cas_backfill("uploaded", 100);
        metrics.record_cas_backfill("uploaded", 50);
        metrics.record_cas_backfill("evicted", 1_000);
        metrics.record_cas_backfill("failed", 2_000);
        metrics.record_action_cache_backfill("uploaded");
        metrics.record_action_cache_backfill("failed");
        metrics.record_action_cache_backfill("failed");

        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_cas_backfill_blobs_total{outcome="uploaded"} 2"#,
                r#"rbe_cas_backfill_blobs_total{outcome="evicted"} 1"#,
                r#"rbe_cas_backfill_blobs_total{outcome="failed"} 1"#,
                "rbe_cas_backfill_bytes_total 150",
                r#"rbe_action_cache_backfill_total{outcome="uploaded"} 1"#,
                r#"rbe_action_cache_backfill_total{outcome="failed"} 2"#,
            ],
        );
    }

    #[test]
    fn the_s3_refresh_counts_blobs_by_outcome_and_the_bytes_it_uploaded() {
        let metrics = Metrics::new();
        metrics.record_cas_refresh("refreshed", 0);
        metrics.record_cas_refresh("refreshed", 30);
        metrics.record_cas_refresh("reuploaded", 12);
        metrics.record_cas_refresh("failed", 0);

        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_cas_s3_refresh_blobs_total{outcome="refreshed"} 2"#,
                r#"rbe_cas_s3_refresh_blobs_total{outcome="reuploaded"} 1"#,
                r#"rbe_cas_s3_refresh_blobs_total{outcome="failed"} 1"#,
                "rbe_cas_s3_refresh_bytes_total 42",
            ],
        );
    }

    #[test]
    fn the_warm_planner_replaces_the_state_of_every_profile() {
        let metrics = Metrics::new();
        metrics.record_warm_planner(&[
            ("stays".to_string(), "pending"),
            ("leaves".to_string(), "current"),
        ]);
        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_warm_profile_state{profile="stays",state="pending"} 1"#,
                r#"rbe_warm_profile_state{profile="leaves",state="current"} 1"#,
            ],
        );

        metrics.record_warm_planner(&[("stays".to_string(), "current")]);
        let text = metrics.gather();
        assert_eq!(
            text.lines()
                .filter(|l| l.starts_with("rbe_warm_profile_state{"))
                .collect::<Vec<_>>(),
            [r#"rbe_warm_profile_state{profile="stays",state="current"} 1"#],
            "a profile keeps one state and one that left the window drops out"
        );
    }

    #[test]
    fn warm_launches_add_up_and_job_images_keep_the_last_publish_time() {
        let metrics = Metrics::new();
        metrics.record_warm_producer_launch("p1");
        metrics.record_warm_producer_launch("p1");
        metrics.record_warm_producer_launch("p2");
        metrics.record_warm_job_image("quality:test", 1_700.0);
        metrics.record_warm_job_image("quality:test", 1_800.0);
        metrics.record_warm_job_image("quality:lint", 1_700.0);
        metrics.record_warm_job_image("quality:lint", 0.0);

        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_warm_producer_launches_total{profile="p1"} 2"#,
                r#"rbe_warm_producer_launches_total{profile="p2"} 1"#,
                r#"rbe_warm_job_image_published_timestamp_seconds{job="quality:test"} 1800"#,
                r#"rbe_warm_job_image_published_timestamp_seconds{job="quality:lint"} 0"#,
            ],
        );
    }

    #[test]
    fn fixed_label_proxy_series_are_exported_before_any_request() {
        let output = Metrics::new().gather();
        assert!(output.contains("rbe_proxy_cache_hits_total{class=\"immutable\"} 0"));
        assert!(output.contains("rbe_proxy_cache_misses_total{class=\"mutable\"} 0"));
        assert!(output.contains("rbe_proxy_upstream_bytes_total 0"));
        assert!(output.contains("rbe_proxy_cache_hit_bytes_total 0"));
        assert!(output.contains("rbe_action_cache_saved_execution_seconds_total 0"));
        assert!(output.contains("rbe_action_cache_saved_execution_hits_total 0"));
    }

    #[test]
    fn action_cache_saved_execution_and_proxy_hit_bytes_accumulate() {
        let metrics = Metrics::new();
        metrics.record_action_cache_saved_execution(Duration::from_millis(1_500));
        metrics.record_action_cache_saved_execution(Duration::from_millis(2_500));
        metrics.record_proxy_cache_hit_bytes(1024);
        metrics.record_proxy_cache_hit_bytes(2048);

        assert_exported(
            &metrics.gather(),
            &[
                "rbe_action_cache_saved_execution_seconds_total 4",
                "rbe_action_cache_saved_execution_hits_total 2",
                "rbe_proxy_cache_hit_bytes_total 3072",
            ],
        );
    }

    #[test]
    fn execution_memory_records_oom_kills_and_peak_bytes_by_mnemonic() {
        let metrics = Metrics::new();
        metrics.record_execution_memory("Rustc", 2, Some(512 * 1024 * 1024));
        metrics.record_execution_memory("", 0, Some(64 * 1024 * 1024));
        metrics.record_execution_oom_retry("requeued");
        metrics.record_execution_oom_retry("no_larger_worker");

        let output = metrics.gather();
        assert_exported(
            &output,
            &[
                r#"rbe_execution_oom_kills_total{mnemonic="Rustc"} 2"#,
                r#"rbe_execution_memory_peak_bytes_count{mnemonic="Rustc"} 1"#,
                r#"rbe_execution_memory_peak_bytes_count{mnemonic="unknown"} 1"#,
                r#"rbe_execution_oom_retries_total{outcome="requeued"} 1"#,
                r#"rbe_execution_oom_retries_total{outcome="no_larger_worker"} 1"#,
            ],
        );
        assert!(!output.contains(r#"rbe_execution_oom_kills_total{mnemonic="unknown"}"#));
    }

    #[test]
    fn sandbox_metrics_track_active_snapshot_creations_and_rejections() {
        let metrics = Metrics::new();
        metrics.record_sandbox_creation("run", "default");
        metrics.record_sandbox_creation("run", "default");
        metrics.record_sandbox_creation("agent", "none");
        metrics.record_sandbox_rejection("quota_owner");
        metrics.record_sandbox_rejection("quota_mode");
        metrics.record_sandboxes_active(&[
            ("run", "default", "ready", 2),
            ("agent", "none", "warming", 1),
        ]);
        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_sandbox_creations_total{mode="run",pool="default"} 2"#,
                r#"rbe_sandbox_creations_total{mode="agent",pool="none"} 1"#,
                r#"rbe_sandbox_rejections_total{reason="quota_owner"} 1"#,
                r#"rbe_sandbox_rejections_total{reason="quota_mode"} 1"#,
                r#"rbe_sandboxes_active{mode="run",pool="default",state="ready"} 2"#,
                r#"rbe_sandboxes_active{mode="agent",pool="none",state="warming"} 1"#,
            ],
        );

        metrics.record_sandboxes_active(&[("run", "default", "ready", 1)]);
        let text = metrics.gather();
        assert_eq!(
            text.lines()
                .filter(|l| l.starts_with("rbe_sandboxes_active{"))
                .collect::<Vec<_>>(),
            [r#"rbe_sandboxes_active{mode="run",pool="default",state="ready"} 1"#],
        );
    }

    #[test]
    fn tenant_cas_bytes_and_requests_track_wire_traffic_and_services() {
        let metrics = Metrics::new();
        let pilot = Tenant::parse("gh-rules-vite").unwrap();
        let shared = Tenant::shared();

        metrics.record_tenant_cas_bytes(&pilot, "read", 4096);
        metrics.record_tenant_cas_bytes(&pilot, "write", 1024);
        metrics.record_tenant_cas_bytes(&pilot, "read", 0);
        metrics.record_tenant_cas_bytes(&shared, "read", 512);
        metrics.record_tenant_request(&pilot, "cas");
        metrics.record_tenant_request(&pilot, "cas");
        metrics.record_tenant_request(&pilot, "ac");
        metrics.record_tenant_request(&pilot, "bes");
        metrics.record_tenant_request(&shared, "ac");

        assert_exported(
            &metrics.gather(),
            &[
                r#"rbe_tenant_cas_bytes_total{direction="read",tenant="gh-rules-vite"} 4096"#,
                r#"rbe_tenant_cas_bytes_total{direction="write",tenant="gh-rules-vite"} 1024"#,
                r#"rbe_tenant_cas_bytes_total{direction="read",tenant="shared"} 512"#,
                r#"rbe_tenant_requests_total{service="cas",tenant="gh-rules-vite"} 2"#,
                r#"rbe_tenant_requests_total{service="ac",tenant="gh-rules-vite"} 1"#,
                r#"rbe_tenant_requests_total{service="bes",tenant="gh-rules-vite"} 1"#,
                r#"rbe_tenant_requests_total{service="ac",tenant="shared"} 1"#,
            ],
        );
    }
}
