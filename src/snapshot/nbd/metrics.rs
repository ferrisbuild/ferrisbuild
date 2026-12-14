//! Prometheus metrics and `/metrics` HTTP endpoint for `ferris-runner nbd-daemon`.
//!
//! Exports chunk cache hits/misses, per-chunk latency histograms, kernel `EIO`
//! counts, disk-full skips and per-image hydration progress gauges refreshed on
//! every scrape so evicted images leave no stale series.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use prometheus::core::Collector;
use prometheus::{
    Counter, CounterVec, Encoder, Gauge, GaugeVec, HistogramOpts, HistogramVec, Opts, Registry,
    TextEncoder,
};
use tokio::net::TcpListener;
use tokio::sync::watch;

use super::ImageStatus;

/// Histogram buckets for serving one chunk (from page-cache/disk hit to remote S3/CAS fetch).
const CHUNK_DURATION_BUCKETS: &[f64] = &[
    0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

fn registered<M: Collector + Clone + 'static>(registry: &Registry, metric: M) -> M {
    registry
        .register(Box::new(metric.clone()))
        .expect("metric definitions are unique and valid");
    metric
}

/// Prometheus metrics registry for [`super::NbdDaemon`] and its [`super::cache::LazyImage`]s.
pub(super) struct NbdMetrics {
    registry: Registry,
    scrape_lock: Mutex<()>,
    chunk_reads_total: CounterVec,
    chunk_fetches_total: CounterVec,
    chunk_duration_seconds: HistogramVec,
    eio_total: Counter,
    disk_full_skips_total: Counter,
    attached_images: Gauge,
    active_leases: Gauge,
    hydration_chunks_hydrated: GaugeVec,
    hydration_chunks_total: GaugeVec,
    hydration_progress_ratio: GaugeVec,
    dump_ready: GaugeVec,
}

impl NbdMetrics {
    pub(super) fn new() -> Self {
        let registry = Registry::new();
        let chunk_reads_total = registered(
            &registry,
            CounterVec::new(
                Opts::new(
                    "ferris_nbd_chunk_reads_total",
                    "Chunk reads served by the NBD daemon, labelled by result (hit, miss, zero).",
                ),
                &["result"],
            )
            .expect("valid counter"),
        );
        let chunk_fetches_total = registered(
            &registry,
            CounterVec::new(
                Opts::new(
                    "ferris_nbd_chunk_fetches_total",
                    "Remote chunk fetches by source (s3, bytestream) and result (ok, error).",
                ),
                &["source", "result"],
            )
            .expect("valid counter"),
        );
        let chunk_duration_seconds = registered(
            &registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "ferris_nbd_chunk_duration_seconds",
                    "Latency to serve one chunk from local cache (hit) or remote fetch (miss).",
                )
                .buckets(CHUNK_DURATION_BUCKETS.to_vec()),
                &["result"],
            )
            .expect("valid histogram"),
        );
        let eio_total = registered(
            &registry,
            Counter::with_opts(Opts::new(
                "ferris_nbd_eio_total",
                "Total EIO errors returned to the Linux NBD kernel driver.",
            ))
            .expect("valid counter"),
        );
        let disk_full_skips_total = registered(
            &registry,
            Counter::with_opts(Opts::new(
                "ferris_nbd_disk_full_skips_total",
                "Times chunk caching or hydration paused because free space was below min_free.",
            ))
            .expect("valid counter"),
        );
        let attached_images = registered(
            &registry,
            Gauge::with_opts(Opts::new(
                "ferris_nbd_attached_images",
                "Number of warm images currently attached to /dev/nbdX devices.",
            ))
            .expect("valid gauge"),
        );
        let active_leases = registered(
            &registry,
            Gauge::with_opts(Opts::new(
                "ferris_nbd_active_leases",
                "Active mount leases currently held across all attached NBD images.",
            ))
            .expect("valid gauge"),
        );
        let hydration_chunks_hydrated = registered(
            &registry,
            GaugeVec::new(
                Opts::new(
                    "ferris_nbd_hydration_chunks_hydrated",
                    "Non-zero chunks present in the local sparse cache for each attached image.",
                ),
                &["image"],
            )
            .expect("valid gauge"),
        );
        let hydration_chunks_total = registered(
            &registry,
            GaugeVec::new(
                Opts::new(
                    "ferris_nbd_hydration_chunks_total",
                    "Total non-zero chunks in the manifest for each attached image.",
                ),
                &["image"],
            )
            .expect("valid gauge"),
        );
        let hydration_progress_ratio = registered(
            &registry,
            GaugeVec::new(
                Opts::new(
                    "ferris_nbd_hydration_progress_ratio",
                    "Fraction (0..1) of non-zero chunks hydrated locally for each attached image.",
                ),
                &["image"],
            )
            .expect("valid gauge"),
        );
        let dump_ready = registered(
            &registry,
            GaugeVec::new(
                Opts::new(
                    "ferris_nbd_dump_ready",
                    "Whether CRIU dump extents are hydrated locally (1) or still hydrating (0).",
                ),
                &["image"],
            )
            .expect("valid gauge"),
        );

        for label in ["hit", "miss", "zero"] {
            let _ = chunk_reads_total.with_label_values(&[label]);
        }
        for source in ["s3", "bytestream"] {
            for result in ["ok", "error"] {
                let _ = chunk_fetches_total.with_label_values(&[source, result]);
            }
        }
        for label in ["hit", "miss"] {
            let _ = chunk_duration_seconds.with_label_values(&[label]);
        }

        Self {
            registry,
            scrape_lock: Mutex::new(()),
            chunk_reads_total,
            chunk_fetches_total,
            chunk_duration_seconds,
            eio_total,
            disk_full_skips_total,
            attached_images,
            active_leases,
            hydration_chunks_hydrated,
            hydration_chunks_total,
            hydration_progress_ratio,
            dump_ready,
        }
    }

    pub(super) fn record_hit(&self, elapsed: Duration) {
        self.chunk_reads_total.with_label_values(&["hit"]).inc();
        self.chunk_duration_seconds
            .with_label_values(&["hit"])
            .observe(elapsed.as_secs_f64());
    }

    pub(super) fn record_miss(&self, elapsed: Duration) {
        self.chunk_reads_total.with_label_values(&["miss"]).inc();
        self.chunk_duration_seconds
            .with_label_values(&["miss"])
            .observe(elapsed.as_secs_f64());
    }

    pub(super) fn record_zero(&self) {
        self.chunk_reads_total.with_label_values(&["zero"]).inc();
    }

    pub(super) fn record_fetch(&self, source: &str, ok: bool) {
        let result = if ok { "ok" } else { "error" };
        self.chunk_fetches_total
            .with_label_values(&[source, result])
            .inc();
    }

    pub(super) fn record_eio(&self) {
        self.eio_total.inc();
    }

    pub(super) fn record_disk_full_skip(&self) {
        self.disk_full_skips_total.inc();
    }

    /// Refreshes per-image gauges from `images` and renders Prometheus text exposition.
    pub(super) fn render(&self, images: &[ImageStatus]) -> Result<String> {
        let _guard = self.scrape_lock.lock().unwrap();
        self.attached_images.set(images.len() as f64);
        let total_leases: usize = images.iter().map(|img| img.active_leases).sum();
        self.active_leases.set(total_leases as f64);

        self.hydration_chunks_hydrated.reset();
        self.hydration_chunks_total.reset();
        self.hydration_progress_ratio.reset();
        self.dump_ready.reset();

        for img in images {
            let ratio = if img.total_chunks == 0 {
                1.0
            } else {
                (img.hydrated_chunks as f64 / img.total_chunks as f64).clamp(0.0, 1.0)
            };
            self.hydration_chunks_hydrated
                .with_label_values(&[img.image.as_str()])
                .set(img.hydrated_chunks as f64);
            self.hydration_chunks_total
                .with_label_values(&[img.image.as_str()])
                .set(img.total_chunks as f64);
            self.hydration_progress_ratio
                .with_label_values(&[img.image.as_str()])
                .set(ratio);
            self.dump_ready
                .with_label_values(&[img.image.as_str()])
                .set(if img.dump_ready { 1.0 } else { 0.0 });
        }

        let mut buf = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut buf)?;
        Ok(String::from_utf8(buf)?)
    }
}

/// Serves `/metrics` and `/healthz` until `shutdown` flips to `true`.
pub(super) async fn serve_http<F, Fut>(
    listener: TcpListener,
    metrics: Arc<NbdMetrics>,
    status_fn: F,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Vec<ImageStatus>> + Send + 'static,
{
    let status_fn = Arc::new(status_fn);
    let app = Router::new()
        .route("/healthz", get(|| async { (StatusCode::OK, "ok\n") }))
        .route(
            "/metrics",
            get({
                let metrics = metrics.clone();
                let status_fn = status_fn.clone();
                move || {
                    let metrics = metrics.clone();
                    let status_fn = status_fn.clone();
                    async move {
                        let images = status_fn().await;
                        match metrics.render(&images) {
                            Ok(body) => (
                                StatusCode::OK,
                                [(
                                    header::CONTENT_TYPE,
                                    "text/plain; version=0.0.4; charset=utf-8",
                                )],
                                body,
                            )
                                .into_response(),
                            Err(e) => (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                format!("encoding metrics failed: {e:#}\n"),
                            )
                                .into_response(),
                        }
                    }
                }
            }),
        );

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.wait_for(|&stopped| stopped).await;
        })
        .await?;
    Ok(())
}
