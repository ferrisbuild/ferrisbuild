//! Read-only NBD daemon for warm `ext4` block images (`ferris-runner nbd-daemon`).
//!
//! Serves each registered [`ImageManifest`] on a `/dev/nbdX` device through
//! Linux's Generic Netlink interface with `dead_conn_timeout` and automatic
//! `NBD_CMD_RECONFIGURE` socket replacement, backed by a sparse cache +
//! bitmap in `FERRIS_CENTRAL_DIR`. Exposes a Unix domain socket in
//! `FERRIS_CENTRAL_DIR` where pods acquire/release leases before mounting;
//! disconnecting or evicting an image requires zero active leases and a
//! passing `open("/dev/nbdX", O_RDONLY | O_EXCL)` probe.

mod cache;
pub(crate) mod client;
mod metrics;
mod netlink;
mod protocol;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use rbe_core::types::DigestInfo;
use rbe_core::warm_protocol::IMAGE_MANIFEST_VERSION;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{watch, Mutex as AsyncMutex};
use tokio::task::JoinHandle;

use crate::image::{check_manifest_layout, image_key, ImageManifest};
#[cfg(target_os = "linux")]
use crate::{flag, Remote};

#[cfg(target_os = "linux")]
use self::cache::RemoteChunkFetcher;
use self::cache::{
    statvfs_free_bytes, CacheConfig, ChunkFetcher, DumpState, LazyImage, SpaceGuard,
    DEFAULT_HYDRATE_CONCURRENCY, DEFAULT_URL_WINDOW,
};
#[cfg(target_os = "linux")]
pub(crate) use self::client::run_ctl;
#[allow(unused_imports)]
pub(crate) use self::client::{
    socket_path, AcquiredLease, Client, DaemonUnavailable, LeaseGuard, RegisteredImage,
};
use self::metrics::NbdMetrics;
#[cfg(target_os = "linux")]
pub(crate) use self::netlink::ensure_nbd_node;
#[cfg(target_os = "linux")]
use self::netlink::KernelNbd;
use self::netlink::{ConnectSpec, NbdBackend, NBD_BLOCK_SIZE_BYTES};
use self::protocol::{serve_connection, DEFAULT_MAX_IN_FLIGHT};

pub(crate) const DEFAULT_SOCKET_NAME: &str = "nbd.sock";
const DEFAULT_MIN_FREE: u64 = 80 << 30;
const DEFAULT_DEAD_CONN_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_RECONNECT_BACKOFF: Duration = Duration::from_millis(200);
const MAX_RECONNECT_ATTEMPTS: usize = 30;

/// Configuration for [`NbdDaemon`].
#[derive(Debug, Clone)]
struct DaemonConfig {
    central_dir: PathBuf,
    socket_path: PathBuf,
    metrics_addr: Option<SocketAddr>,
    min_free: u64,
    dead_conn_timeout: Duration,
    request_timeout: Duration,
    max_in_flight: usize,
    reconnect_backoff: Duration,
    cache: CacheConfig,
}

impl DaemonConfig {
    #[cfg(target_os = "linux")]
    fn from_env_and_args(args: &[String]) -> Result<Self> {
        let central_dir = flag(args, "--dir")
            .or_else(|| rbe_core::env::non_empty("FERRIS_CENTRAL_DIR"))
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/var/lib/ferris-central"));
        let socket_path = flag(args, "--socket")
            .or_else(|| rbe_core::env::non_empty("FERRIS_NBD_SOCKET"))
            .map(PathBuf::from)
            .unwrap_or_else(|| central_dir.join(DEFAULT_SOCKET_NAME));
        let metrics_addr = flag(args, "--metrics-listen")
            .or_else(|| rbe_core::env::non_empty("FERRIS_NBD_METRICS_ADDR"))
            .filter(|v| !v.eq_ignore_ascii_case("off") && !v.eq_ignore_ascii_case("none"))
            .map(|addr| {
                addr.parse::<SocketAddr>()
                    .with_context(|| format!("invalid metrics listen address {addr}"))
            })
            .transpose()?;
        let min_free = match flag(args, "--min-free")
            .or_else(|| rbe_core::env::non_empty("FERRIS_CENTRAL_MIN_FREE"))
        {
            Some(text) => parse_size(&text)?,
            None => DEFAULT_MIN_FREE,
        };
        let dead_conn_timeout = flag(args, "--dead-conn-timeout")
            .or_else(|| rbe_core::env::non_empty("FERRIS_NBD_DEAD_CONN_TIMEOUT_SECS"))
            .map(|s| s.parse::<u64>().context("invalid dead-conn timeout"))
            .transpose()?
            .map(Duration::from_secs)
            .unwrap_or(DEFAULT_DEAD_CONN_TIMEOUT);
        let request_timeout = flag(args, "--request-timeout")
            .or_else(|| rbe_core::env::non_empty("FERRIS_NBD_REQUEST_TIMEOUT_SECS"))
            .map(|s| s.parse::<u64>().context("invalid request timeout"))
            .transpose()?
            .map(Duration::from_secs)
            .unwrap_or(dead_conn_timeout);
        let hydrate_concurrency = flag(args, "--hydrate-concurrency")
            .or_else(|| rbe_core::env::non_empty("FERRIS_NBD_HYDRATE_CONCURRENCY"))
            .map(|s| s.parse::<usize>().context("invalid hydrate concurrency"))
            .transpose()?
            .unwrap_or(DEFAULT_HYDRATE_CONCURRENCY)
            .max(1);
        let url_window = flag(args, "--url-window")
            .or_else(|| rbe_core::env::non_empty("FERRIS_NBD_URL_WINDOW"))
            .map(|s| s.parse::<usize>().context("invalid url window"))
            .transpose()?
            .unwrap_or(DEFAULT_URL_WINDOW)
            .max(1);
        let cache = CacheConfig {
            url_window,
            hydrate_concurrency,
            min_free,
            ..CacheConfig::default()
        };
        Ok(Self {
            central_dir,
            socket_path,
            metrics_addr,
            min_free,
            dead_conn_timeout,
            request_timeout,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            reconnect_backoff: DEFAULT_RECONNECT_BACKOFF,
            cache,
        })
    }
}

/// Parses a byte size with optional K, M, G or T binary suffix.
#[cfg(any(target_os = "linux", test))]
fn parse_size(text: &str) -> Result<u64> {
    let (number, unit) = match text.char_indices().find(|(_, c)| !c.is_ascii_digit()) {
        Some((at, _)) => text.split_at(at),
        None => (text, ""),
    };
    let shift = match unit {
        "" => 0,
        "K" | "k" => 10,
        "M" => 20,
        "G" => 30,
        "T" => 40,
        _ => bail!("size {text} must end in K, M, G or T"),
    };
    let number: u64 = number
        .parse()
        .with_context(|| format!("size {text} has no number"))?;
    number
        .checked_mul(1 << shift)
        .with_context(|| format!("size {text} is too large"))
}

/// Resolves an image name to its [`ImageManifest`].
trait ManifestResolver: Send + Sync + 'static {
    fn resolve<'a>(
        &'a self,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<ImageManifest>> + Send + 'a>>;
}

#[cfg(target_os = "linux")]
struct RemoteManifestResolver {
    remote: Arc<Remote>,
}

#[cfg(target_os = "linux")]
impl ManifestResolver for RemoteManifestResolver {
    fn resolve<'a>(
        &'a self,
        name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<ImageManifest>> + Send + 'a>> {
        Box::pin(async move {
            let data = self
                .remote
                .lookup(image_key(name), &format!("image named {name}"))
                .await?;
            let manifest: ImageManifest = serde_json::from_slice(&data)?;
            if manifest.version != IMAGE_MANIFEST_VERSION {
                bail!("image {name} has manifest version {}", manifest.version);
            }
            check_manifest_layout(&manifest, None)?;
            Ok(manifest)
        })
    }
}

/// Request sent over `FERRIS_CENTRAL_DIR/nbd.sock`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum ControlRequest {
    Register {
        image: String,
        #[serde(default)]
        manifest: Option<ImageManifest>,
        #[serde(default)]
        wait_dump: bool,
    },
    Acquire {
        image: String,
        holder: String,
        #[serde(default)]
        ttl_secs: Option<u64>,
        #[serde(default)]
        manifest: Option<ImageManifest>,
    },
    Release {
        lease_id: String,
    },
    Disconnect {
        image: String,
        #[serde(default)]
        remove_files: bool,
    },
    Status,
    Drain,
}

/// Per-image status returned by [`ControlRequest::Status`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct ImageStatus {
    pub image: String,
    pub device: String,
    pub index: u32,
    pub active_leases: usize,
    pub dump_ready: bool,
    pub hydrated_chunks: u64,
    pub total_chunks: u64,
    pub chunk_bytes: u64,
}

/// Response returned over `FERRIS_CENTRAL_DIR/nbd.sock`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum ControlResponse {
    Registered {
        image: String,
        device: String,
        index: u32,
        metadata: BTreeMap<String, String>,
        dump_ready: bool,
    },
    Acquired {
        lease_id: String,
        image: String,
        device: String,
        index: u32,
        metadata: BTreeMap<String, String>,
        dump_ready: bool,
    },
    Released {
        released: bool,
    },
    Disconnected {
        outcome: String,
    },
    Status {
        images: Vec<ImageStatus>,
    },
    Drained {
        disconnected: Vec<String>,
        busy: Vec<String>,
    },
    Error {
        message: String,
    },
}

/// Outcome of an explicit disconnect or eviction attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DisconnectOutcome {
    Disconnected,
    Busy,
    NotFound,
}

impl DisconnectOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Disconnected => "disconnected",
            Self::Busy => "busy",
            Self::NotFound => "not_found",
        }
    }
}

struct Lease {
    #[allow(dead_code)]
    holder: String,
    expires_at: Option<Instant>,
}

impl Lease {
    fn is_active(&self, now: Instant) -> bool {
        self.expires_at.is_none_or(|deadline| now < deadline)
    }
}

struct ManagedImage<F: ChunkFetcher, S: SpaceGuard> {
    name: String,
    index: u32,
    device: PathBuf,
    image: Arc<LazyImage<F, S>>,
    leases: HashMap<String, Lease>,
    draining: bool,
    last_used: Instant,
    cancel_tx: watch::Sender<bool>,
    pause_reconnect_tx: watch::Sender<bool>,
    serve_task: JoinHandle<()>,
    hydrate_task: JoinHandle<()>,
}

impl<F: ChunkFetcher, S: SpaceGuard> ManagedImage<F, S> {
    fn prune_expired(&mut self, now: Instant) {
        self.leases.retain(|_, lease| lease.is_active(now));
    }
}

/// Callback used by [`DaemonSpaceGuard`] to evict unleased images without
/// creating an ownership cycle.
type EvictFn =
    Arc<dyn Fn(&str, u64) -> Pin<Box<dyn Future<Output = Result<bool>> + Send>> + Send + Sync>;

type FreeProbe = Arc<dyn Fn(&Path) -> Result<u64> + Send + Sync>;

/// [`SpaceGuard`] that reads free bytes with `statvfs` (or a test probe) and
/// asks the owning [`NbdDaemon`] to evict unleased images when below `min_free`.
struct DaemonSpaceGuard {
    free_probe: FreeProbe,
    evict: std::sync::Mutex<Option<EvictFn>>,
}

impl DaemonSpaceGuard {
    #[cfg(target_os = "linux")]
    fn filesystem() -> Arc<Self> {
        Arc::new(Self {
            free_probe: Arc::new(statvfs_free_bytes),
            evict: std::sync::Mutex::new(None),
        })
    }

    #[cfg(test)]
    fn with_probe(probe: impl Fn(&Path) -> Result<u64> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            free_probe: Arc::new(probe),
            evict: std::sync::Mutex::new(None),
        })
    }

    fn attach_evictor(&self, evict: EvictFn) {
        *self.evict.lock().unwrap() = Some(evict);
    }
}

impl SpaceGuard for DaemonSpaceGuard {
    fn free_bytes(&self, dir: &Path) -> Result<u64> {
        (self.free_probe)(dir)
    }

    fn ensure_space<'a>(
        &'a self,
        dir: &'a Path,
        exclude_image: &'a str,
        min_free: u64,
    ) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>> {
        Box::pin(async move {
            if self.free_bytes(dir)? >= min_free {
                return Ok(true);
            }
            let evict = self.evict.lock().unwrap().clone();
            if let Some(evict) = evict {
                return evict(exclude_image, min_free).await;
            }
            Ok(self.free_bytes(dir)? >= min_free)
        })
    }
}

/// Central NBD daemon managing attached images, leases, eviction and reconnection.
struct NbdDaemon<B: NbdBackend + 'static, F: ChunkFetcher, M: ManifestResolver, S: SpaceGuard> {
    config: DaemonConfig,
    backend: Arc<B>,
    fetcher: Arc<F>,
    resolver: Arc<M>,
    space: Arc<S>,
    metrics: Arc<NbdMetrics>,
    images: AsyncMutex<HashMap<String, ManagedImage<F, S>>>,
    attach_locks: std::sync::Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
    lease_seq: AtomicU64,
}

impl<B, F, M, S> NbdDaemon<B, F, M, S>
where
    B: NbdBackend + 'static,
    F: ChunkFetcher,
    M: ManifestResolver,
    S: SpaceGuard,
{
    fn new(
        config: DaemonConfig,
        backend: Arc<B>,
        fetcher: Arc<F>,
        resolver: Arc<M>,
        space: Arc<S>,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            backend,
            fetcher,
            resolver,
            space,
            metrics: Arc::new(NbdMetrics::new()),
            images: AsyncMutex::new(HashMap::new()),
            attach_locks: std::sync::Mutex::new(HashMap::new()),
            lease_seq: AtomicU64::new(1),
        })
    }

    #[cfg(any(target_os = "linux", test))]
    fn metrics(&self) -> Arc<NbdMetrics> {
        self.metrics.clone()
    }

    fn attach_lock(&self, image_name: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self.attach_locks.lock().unwrap();
        locks.retain(|_, weak| weak.strong_count() > 0);
        if let Some(existing) = locks.get(image_name).and_then(Weak::upgrade) {
            return existing;
        }
        let created = Arc::new(AsyncMutex::new(()));
        locks.insert(image_name.to_string(), Arc::downgrade(&created));
        created
    }

    /// Registers `image_name` (or reuses an existing attached device), starts
    /// background hydration and optionally waits for dump extents to hydrate.
    async fn register(
        self: &Arc<Self>,
        image_name: &str,
        provided_manifest: Option<ImageManifest>,
        wait_dump: bool,
    ) -> Result<(PathBuf, u32, BTreeMap<String, String>, bool)> {
        let (device, index, metadata, mut dump_rx) =
            self.ensure_attached(image_name, provided_manifest).await?;
        if wait_dump {
            let final_state = dump_rx
                .wait_for(|state| !matches!(state, DumpState::Hydrating))
                .await
                .map_err(|_| anyhow::anyhow!("dump hydration channel closed for {image_name}"))?
                .clone();
            match final_state {
                DumpState::Ready => {}
                DumpState::Failed(msg) => {
                    bail!("dump hydration failed for {image_name}: {msg}");
                }
                DumpState::Cancelled => {
                    bail!("dump hydration cancelled for {image_name}");
                }
                DumpState::Hydrating => unreachable!(),
            }
        }
        let dump_ready = matches!(*dump_rx.borrow(), DumpState::Ready);
        Ok((device, index, metadata, dump_ready))
    }

    /// Acquires a lease on `image_name` before the caller mounts `/dev/nbdX`.
    async fn acquire(
        self: &Arc<Self>,
        image_name: &str,
        holder: &str,
        ttl: Option<Duration>,
        provided_manifest: Option<ImageManifest>,
    ) -> Result<(String, PathBuf, u32, BTreeMap<String, String>, bool)> {
        if holder.trim().is_empty() {
            bail!("acquire requires a non-empty holder");
        }
        self.ensure_attached(image_name, provided_manifest).await?;
        let mut images = self.images.lock().await;
        let entry = images
            .get_mut(image_name)
            .with_context(|| format!("image {image_name} disappeared before lease"))?;
        if entry.draining {
            bail!("image {image_name} is disconnecting; retry acquire");
        }
        let now = Instant::now();
        entry.prune_expired(now);
        let id = format!("lease-{}", self.lease_seq.fetch_add(1, Ordering::Relaxed));
        let expires_at = ttl.map(|d| now + d);
        entry.leases.insert(
            id.clone(),
            Lease {
                holder: holder.to_string(),
                expires_at,
            },
        );
        entry.last_used = now;
        let device = entry.device.clone();
        let index = entry.index;
        let metadata = entry.image.manifest().metadata.clone();
        let dump_ready = entry.image.dump_ready();
        Ok((id, device, index, metadata, dump_ready))
    }

    /// Releases a previously acquired lease by ID.
    async fn release(&self, lease_id: &str) -> bool {
        let mut images = self.images.lock().await;
        let now = Instant::now();
        for entry in images.values_mut() {
            entry.prune_expired(now);
            if entry.leases.remove(lease_id).is_some() {
                entry.last_used = now;
                return true;
            }
        }
        false
    }

    /// Disconnects `image_name` only when no active lease exists and
    /// `open(device, O_RDONLY | O_EXCL)` succeeds.
    async fn disconnect(&self, image_name: &str, remove_files: bool) -> Result<DisconnectOutcome> {
        let (index, device, pause_reconnect_tx) = {
            let mut images = self.images.lock().await;
            let Some(entry) = images.get_mut(image_name) else {
                return Ok(DisconnectOutcome::NotFound);
            };
            entry.prune_expired(Instant::now());
            if !entry.leases.is_empty() || entry.draining {
                return Ok(DisconnectOutcome::Busy);
            }
            entry.draining = true;
            (
                entry.index,
                entry.device.clone(),
                entry.pause_reconnect_tx.clone(),
            )
        };

        let backend = self.backend.clone();
        let probe_path = device.clone();
        let exclusive = tokio::task::spawn_blocking(move || backend.probe_exclusive(&probe_path))
            .await
            .context("joining O_EXCL probe")?;

        match exclusive {
            Ok(true) => {}
            Ok(false) => {
                let mut images = self.images.lock().await;
                if let Some(entry) = images.get_mut(image_name) {
                    entry.draining = false;
                }
                return Ok(DisconnectOutcome::Busy);
            }
            Err(e) => {
                let mut images = self.images.lock().await;
                if let Some(entry) = images.get_mut(image_name) {
                    entry.draining = false;
                }
                return Err(e);
            }
        }

        let _ = pause_reconnect_tx.send(true);
        let backend = self.backend.clone();
        let disc_result = tokio::task::spawn_blocking(move || backend.disconnect(index))
            .await
            .context("joining NBD disconnect")?;
        if let Err(err) = disc_result {
            let _ = pause_reconnect_tx.send(false);
            let mut images = self.images.lock().await;
            if let Some(entry) = images.get_mut(image_name) {
                entry.draining = false;
            }
            return Err(err);
        }

        let attach_lock = self.attach_lock(image_name);
        let _attach_guard = attach_lock.lock().await;

        let removed = {
            let mut images = self.images.lock().await;
            images.remove(image_name)
        };
        let Some(mut entry) = removed else {
            return Ok(DisconnectOutcome::NotFound);
        };
        let _ = entry.cancel_tx.send(true);
        entry.image.mark_dump_cancelled();
        if tokio::time::timeout(Duration::from_secs(5), &mut entry.serve_task)
            .await
            .is_err()
        {
            entry.serve_task.abort();
            let _ = entry.serve_task.await;
        }
        if tokio::time::timeout(Duration::from_secs(5), &mut entry.hydrate_task)
            .await
            .is_err()
        {
            entry.hydrate_task.abort();
            let _ = entry.hydrate_task.await;
        }
        if remove_files {
            let _ = std::fs::remove_file(entry.image.backing_path());
            let _ = std::fs::remove_file(entry.image.bitmap_path());
            if let Some(eager_stem) = safe_eager_stem(image_name) {
                let eager_img = self.config.central_dir.join(format!("{eager_stem}.img"));
                if !eager_img.exists() {
                    let images_dir = self.config.central_dir.join(format!("{eager_stem}.images"));
                    if images_dir.exists() {
                        let _ = std::fs::remove_dir_all(&images_dir);
                    }
                }
            }
        }
        Ok(DisconnectOutcome::Disconnected)
    }

    /// Evicts unleased images (oldest `last_used` first) other than
    /// `exclude_image` until `free_bytes >= min_free`.
    async fn evict_unleased_for_space(&self, exclude_image: &str, min_free: u64) -> Result<bool> {
        if self.space.free_bytes(&self.config.central_dir)? >= min_free {
            return Ok(true);
        }
        let candidates: Vec<(Instant, String)> = {
            let mut images = self.images.lock().await;
            let now = Instant::now();
            let mut list = Vec::new();
            for entry in images.values_mut() {
                entry.prune_expired(now);
                if entry.name != exclude_image && entry.leases.is_empty() && !entry.draining {
                    list.push((entry.last_used, entry.name.clone()));
                }
            }
            list.sort_by_key(|(at, _)| *at);
            list
        };
        for (_, name) in candidates {
            if self.space.free_bytes(&self.config.central_dir)? >= min_free {
                return Ok(true);
            }
            let _ = self.disconnect(&name, true).await;
        }
        Ok(self.space.free_bytes(&self.config.central_dir)? >= min_free)
    }

    /// Attempts to disconnect all currently attached images (used on node drain).
    async fn drain(&self) -> (Vec<String>, Vec<String>) {
        let names: Vec<String> = {
            let images = self.images.lock().await;
            images.keys().cloned().collect()
        };
        let mut disconnected = Vec::new();
        let mut busy = Vec::new();
        for name in names {
            match self.disconnect(&name, false).await {
                Ok(DisconnectOutcome::Disconnected) => disconnected.push(name),
                Ok(DisconnectOutcome::Busy) | Err(_) => busy.push(name),
                Ok(DisconnectOutcome::NotFound) => {}
            }
        }
        (disconnected, busy)
    }

    /// Snapshot of all attached images and their lease/hydration state.
    async fn status(&self) -> Vec<ImageStatus> {
        let mut images = self.images.lock().await;
        let now = Instant::now();
        let mut out = Vec::with_capacity(images.len());
        for entry in images.values_mut() {
            entry.prune_expired(now);
            let (hydrated_chunks, total_chunks) = entry.image.hydrated_chunks();
            out.push(ImageStatus {
                image: entry.name.clone(),
                device: entry.device.display().to_string(),
                index: entry.index,
                active_leases: entry.leases.len(),
                dump_ready: entry.image.dump_ready(),
                hydrated_chunks,
                total_chunks,
                chunk_bytes: entry.image.manifest().chunk_bytes,
            });
        }
        out.sort_by(|a, b| a.image.cmp(&b.image));
        out
    }

    async fn ensure_attached(
        self: &Arc<Self>,
        image_name: &str,
        provided_manifest: Option<ImageManifest>,
    ) -> Result<(
        PathBuf,
        u32,
        BTreeMap<String, String>,
        watch::Receiver<DumpState>,
    )> {
        {
            let mut images = self.images.lock().await;
            if let Some(entry) = images.get_mut(image_name) {
                if entry.draining {
                    bail!("image {image_name} is disconnecting; retry");
                }
                entry.last_used = Instant::now();
                return Ok((
                    entry.device.clone(),
                    entry.index,
                    entry.image.manifest().metadata.clone(),
                    entry.image.subscribe_dump_state(),
                ));
            }
        }

        let attach_lock = self.attach_lock(image_name);
        let _attach_guard = attach_lock.lock().await;

        {
            let mut images = self.images.lock().await;
            if let Some(entry) = images.get_mut(image_name) {
                if entry.draining {
                    bail!("image {image_name} is disconnecting; retry");
                }
                entry.last_used = Instant::now();
                return Ok((
                    entry.device.clone(),
                    entry.index,
                    entry.image.manifest().metadata.clone(),
                    entry.image.subscribe_dump_state(),
                ));
            }
        }

        let manifest = match provided_manifest {
            Some(manifest) => {
                if manifest.version != IMAGE_MANIFEST_VERSION {
                    bail!(
                        "image {image_name} has manifest version {}",
                        manifest.version
                    );
                }
                check_manifest_layout(&manifest, None)?;
                manifest
            }
            None => self.resolver.resolve(image_name).await?,
        };

        let stem = image_stem(image_name);
        let lazy = Arc::new(LazyImage::open_with_metrics(
            &self.config.central_dir,
            &stem,
            manifest,
            self.fetcher.clone(),
            self.space.clone(),
            self.config.cache.clone(),
            self.metrics.clone(),
        )?);
        let spec = ConnectSpec {
            index: None,
            size_bytes: lazy.manifest().size,
            block_size_bytes: NBD_BLOCK_SIZE_BYTES,
            request_timeout: self.config.request_timeout,
            dead_conn_timeout: self.config.dead_conn_timeout,
            identifier: image_name.to_string(),
        };

        let backend = self.backend.clone();
        let connect_spec = spec.clone();
        let connected = tokio::task::spawn_blocking(move || backend.connect(&connect_spec))
            .await
            .context("joining NBD connect")??;

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (pause_reconnect_tx, pause_reconnect_rx) = watch::channel(false);
        let serve_task = tokio::spawn(serve_with_reconnect(
            self.backend.clone(),
            connected.index,
            spec,
            connected.stream,
            lazy.clone(),
            self.config.max_in_flight,
            self.config.reconnect_backoff,
            cancel_rx.clone(),
            pause_reconnect_rx,
        ));
        let hydrate_task = tokio::spawn(lazy.clone().hydrate_background(cancel_rx));
        let metadata = lazy.manifest().metadata.clone();
        let dump_rx = lazy.subscribe_dump_state();
        let device = connected.path.clone();
        let index = connected.index;
        let mut images = self.images.lock().await;
        images.insert(
            image_name.to_string(),
            ManagedImage {
                name: image_name.to_string(),
                index,
                device: device.clone(),
                image: lazy,
                leases: HashMap::new(),
                draining: false,
                last_used: Instant::now(),
                cancel_tx,
                pause_reconnect_tx,
                serve_task,
                hydrate_task,
            },
        );
        Ok((device, index, metadata, dump_rx))
    }

    async fn handle_request(self: &Arc<Self>, req: ControlRequest) -> ControlResponse {
        match req {
            ControlRequest::Register {
                image,
                manifest,
                wait_dump,
            } => match self.register(&image, manifest, wait_dump).await {
                Ok((device, index, metadata, dump_ready)) => ControlResponse::Registered {
                    image,
                    device: device.display().to_string(),
                    index,
                    metadata,
                    dump_ready,
                },
                Err(e) => ControlResponse::Error {
                    message: format!("{e:#}"),
                },
            },
            ControlRequest::Acquire {
                image,
                holder,
                ttl_secs,
                manifest,
            } => match self
                .acquire(&image, &holder, ttl_secs.map(Duration::from_secs), manifest)
                .await
            {
                Ok((lease_id, device, index, metadata, dump_ready)) => ControlResponse::Acquired {
                    lease_id,
                    image,
                    device: device.display().to_string(),
                    index,
                    metadata,
                    dump_ready,
                },
                Err(e) => ControlResponse::Error {
                    message: format!("{e:#}"),
                },
            },
            ControlRequest::Release { lease_id } => {
                let released = self.release(&lease_id).await;
                ControlResponse::Released { released }
            }
            ControlRequest::Disconnect {
                image,
                remove_files,
            } => match self.disconnect(&image, remove_files).await {
                Ok(outcome) => ControlResponse::Disconnected {
                    outcome: outcome.as_str().to_string(),
                },
                Err(e) => ControlResponse::Error {
                    message: format!("{e:#}"),
                },
            },
            ControlRequest::Status => ControlResponse::Status {
                images: self.status().await,
            },
            ControlRequest::Drain => {
                let (disconnected, busy) = self.drain().await;
                ControlResponse::Drained { disconnected, busy }
            }
        }
    }

    /// Runs the control Unix socket server until `shutdown` flips to `true`.
    async fn serve_socket(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        if let Some(parent) = self.config.socket_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let _ = std::fs::remove_file(&self.config.socket_path);
        let listener = UnixListener::bind(&self.config.socket_path)
            .with_context(|| format!("binding {}", self.config.socket_path.display()))?;
        std::fs::set_permissions(
            &self.config.socket_path,
            std::fs::Permissions::from_mode(0o600),
        )?;

        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _)) => {
                            let daemon = self.clone();
                            tokio::spawn(async move {
                                if let Err(e) = handle_client(daemon, stream).await {
                                    eprintln!("nbd: control client error: {e:#}");
                                }
                            });
                        }
                        Err(e) => {
                            eprintln!("nbd: accept error: {e}");
                        }
                    }
                }
            }
        }
        let _ = std::fs::remove_file(&self.config.socket_path);
        Ok(())
    }
}

/// Attaches the daemon's eviction method to [`DaemonSpaceGuard`] via a weak
/// reference so dropping the daemon never leaks.
fn wire_eviction<B, F, M>(
    daemon: &Arc<NbdDaemon<B, F, M, DaemonSpaceGuard>>,
    space: &Arc<DaemonSpaceGuard>,
) where
    B: NbdBackend + 'static,
    F: ChunkFetcher,
    M: ManifestResolver,
{
    let weak: Weak<NbdDaemon<B, F, M, DaemonSpaceGuard>> = Arc::downgrade(daemon);
    space.attach_evictor(Arc::new(move |exclude, min_free| {
        let exclude = exclude.to_string();
        let weak = weak.clone();
        Box::pin(async move {
            let Some(daemon) = weak.upgrade() else {
                return Ok(false);
            };
            daemon.evict_unleased_for_space(&exclude, min_free).await
        })
    }));
}

async fn handle_client<B, F, M, S>(
    daemon: Arc<NbdDaemon<B, F, M, S>>,
    stream: UnixStream,
) -> Result<()>
where
    B: NbdBackend + 'static,
    F: ChunkFetcher,
    M: ManifestResolver,
    S: SpaceGuard,
{
    let (rx, mut tx) = stream.into_split();
    let mut reader = BufReader::new(rx);
    let mut line = String::new();
    while reader.read_line(&mut line).await? > 0 {
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            let response = match serde_json::from_str::<ControlRequest>(trimmed) {
                Ok(req) => daemon.handle_request(req).await,
                Err(e) => ControlResponse::Error {
                    message: format!("invalid request: {e}"),
                },
            };
            let encoded = serde_json::to_string(&response)?;
            tx.write_all(encoded.as_bytes()).await?;
            tx.write_all(b"\n").await?;
        }
        line.clear();
    }
    Ok(())
}

/// Sends one [`ControlRequest`] over `socket` and parses the response line.
#[cfg(test)]
async fn send_control_request(socket: &Path, request: &ControlRequest) -> Result<ControlResponse> {
    let stream = UnixStream::connect(socket)
        .await
        .with_context(|| format!("connecting to {}", socket.display()))?;
    let (rx, mut tx) = stream.into_split();
    let encoded = serde_json::to_string(request)?;
    tx.write_all(encoded.as_bytes()).await?;
    tx.write_all(b"\n").await?;
    tx.shutdown().await?;
    let mut reader = BufReader::new(rx);
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        bail!("nbd daemon closed control socket without replying");
    }
    Ok(serde_json::from_str(line.trim())?)
}

#[allow(clippy::too_many_arguments)]
async fn serve_with_reconnect<B, F, S>(
    backend: Arc<B>,
    index: u32,
    spec: ConnectSpec,
    initial_stream: UnixStream,
    image: Arc<LazyImage<F, S>>,
    max_in_flight: usize,
    reconnect_backoff: Duration,
    mut cancel: watch::Receiver<bool>,
    mut pause_reconnect: watch::Receiver<bool>,
) where
    B: NbdBackend + 'static,
    F: ChunkFetcher,
    S: SpaceGuard,
{
    let mut stream = initial_stream;
    let mut reconnects = 0usize;
    loop {
        if *cancel.borrow() {
            return;
        }
        let outcome = tokio::select! {
            _ = cancel.wait_for(|&c| c) => return,
            res = serve_connection(stream, image.clone(), max_in_flight) => res,
        };
        if *cancel.borrow() {
            return;
        }
        if *pause_reconnect.borrow() {
            let resumed = tokio::select! {
                _ = cancel.wait_for(|&c| c) => return,
                res = pause_reconnect.wait_for(|&paused| !paused) => res.is_ok(),
            };
            if !resumed || *cancel.borrow() {
                return;
            }
        }
        if let Err(e) = outcome {
            eprintln!("nbd: connection on nbd{index} dropped: {e:#}; reconfiguring");
        } else {
            eprintln!("nbd: connection on nbd{index} ended unexpectedly; reconfiguring");
        }
        loop {
            if *cancel.borrow() {
                return;
            }
            if *pause_reconnect.borrow() {
                let resumed = tokio::select! {
                    _ = cancel.wait_for(|&c| c) => return,
                    res = pause_reconnect.wait_for(|&paused| !paused) => res.is_ok(),
                };
                if !resumed || *cancel.borrow() {
                    return;
                }
            }
            reconnects += 1;
            if reconnects > MAX_RECONNECT_ATTEMPTS {
                eprintln!("nbd: giving up reconfiguring nbd{index} after {MAX_RECONNECT_ATTEMPTS} attempts");
                return;
            }
            if !reconnect_backoff.is_zero() {
                tokio::select! {
                    _ = cancel.changed() => {
                        if *cancel.borrow() {
                            return;
                        }
                    }
                    _ = tokio::time::sleep(reconnect_backoff) => {}
                }
            }
            if *cancel.borrow() {
                return;
            }
            if *pause_reconnect.borrow() {
                continue;
            }
            let b = backend.clone();
            let s = spec.clone();
            match tokio::task::spawn_blocking(move || b.reconfigure(index, &s)).await {
                Ok(Ok(new_stream)) => {
                    stream = new_stream;
                    reconnects = 0;
                    break;
                }
                Ok(Err(e)) => {
                    eprintln!("nbd: NBD_CMD_RECONFIGURE on nbd{index} failed: {e:#}");
                }
                Err(e) => {
                    eprintln!("nbd: reconfigure task failed on nbd{index}: {e}");
                    return;
                }
            }
        }
    }
}

fn safe_eager_stem(image_name: &str) -> Option<String> {
    let parts: Vec<&str> = image_name.split('/').collect();
    if parts.is_empty()
        || parts
            .iter()
            .any(|part| part.is_empty() || *part == "." || *part == ".." || part.contains('\\'))
    {
        return None;
    }
    let stem = parts.join("_");
    (!stem.contains("..")).then_some(stem)
}

pub(crate) fn image_stem(name: &str) -> String {
    let digest = DigestInfo::from_bytes(name.as_bytes()).hash_to_string();
    let short_hash = &digest[..16];
    let sanitized: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = sanitized.trim_matches('_');
    let prefix = if trimmed.is_empty() {
        "image"
    } else {
        &trimmed[..trimmed.len().min(48)]
    };
    format!("{prefix}-{short_hash}")
}

/// Entry point for `ferris-runner nbd-daemon`.
#[cfg(target_os = "linux")]
pub(super) fn run_daemon(args: &[String]) -> Result<()> {
    let config = DaemonConfig::from_env_and_args(args)?;
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async move {
        let remote = Arc::new(Remote::connect().await?);
        let backend = Arc::new(KernelNbd::open()?);
        let fetcher = Arc::new(RemoteChunkFetcher::new(remote.clone())?);
        let resolver = Arc::new(RemoteManifestResolver { remote });
        let space = DaemonSpaceGuard::filesystem();
        let daemon = NbdDaemon::new(config.clone(), backend, fetcher, resolver, space.clone());
        wire_eviction(&daemon, &space);

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let sig_tx = shutdown_tx.clone();
        tokio::spawn(async move {
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = async {
                    if let Some(ref mut s) = sigterm {
                        s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
            let _ = sig_tx.send(true);
        });

        let metrics_task = if let Some(addr) = config.metrics_addr {
            let listener = tokio::net::TcpListener::bind(addr)
                .await
                .with_context(|| format!("binding metrics endpoint on {addr}"))?;
            let bound = listener.local_addr().unwrap_or(addr);
            eprintln!("ferris-nbd: metrics listening on http://{bound}/metrics");
            let status_daemon = daemon.clone();
            let metrics = daemon.metrics();
            let metrics_shutdown = shutdown_rx.clone();
            Some(tokio::spawn(async move {
                if let Err(e) = metrics::serve_http(
                    listener,
                    metrics,
                    move || {
                        let d = status_daemon.clone();
                        async move { d.status().await }
                    },
                    metrics_shutdown,
                )
                .await
                {
                    eprintln!("ferris-nbd: metrics server stopped with error: {e:#}");
                }
            }))
        } else {
            None
        };

        eprintln!(
            "ferris-nbd: serving {} (min_free={} MiB, dead_conn_timeout={} s)",
            config.socket_path.display(),
            config.min_free >> 20,
            config.dead_conn_timeout.as_secs()
        );
        daemon.clone().serve_socket(shutdown_rx).await?;
        let _ = shutdown_tx.send(true);
        if let Some(task) = metrics_task {
            let _ = task.await;
        }
        let (disconnected, busy) = daemon.drain().await;
        eprintln!(
            "ferris-nbd: stopped (disconnected={}, still_busy={})",
            disconnected.len(),
            busy.len()
        );
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::image::ImageChunk;
    use bytes::Bytes;
    use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use self::cache::{FetchError, SignedBatch};
    use self::netlink::ConnectedDevice;
    use self::protocol::{Request, NBD_CMD_READ, NBD_REPLY_MAGIC};

    struct MockBackend {
        next_index: AtomicU32,
        busy_devices: Mutex<HashMap<PathBuf, bool>>,
        probe_delay: Duration,
        connect_delay: Duration,
        connect_calls: AtomicUsize,
        fail_disconnect: AtomicBool,
        kernel_streams: Mutex<HashMap<u32, UnixStream>>,
        reconfigured: AtomicUsize,
        disconnected: Mutex<Vec<u32>>,
    }

    impl MockBackend {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                next_index: AtomicU32::new(0),
                busy_devices: Mutex::new(HashMap::new()),
                probe_delay: Duration::ZERO,
                connect_delay: Duration::ZERO,
                connect_calls: AtomicUsize::new(0),
                fail_disconnect: AtomicBool::new(false),
                kernel_streams: Mutex::new(HashMap::new()),
                reconfigured: AtomicUsize::new(0),
                disconnected: Mutex::new(Vec::new()),
            })
        }

        fn set_busy(&self, device: &Path, busy: bool) {
            self.busy_devices
                .lock()
                .unwrap()
                .insert(device.to_path_buf(), busy);
        }

        fn take_kernel_stream(&self, index: u32) -> Option<UnixStream> {
            self.kernel_streams.lock().unwrap().remove(&index)
        }
    }

    impl NbdBackend for MockBackend {
        fn connect(&self, spec: &ConnectSpec) -> Result<ConnectedDevice> {
            self.connect_calls.fetch_add(1, Ordering::SeqCst);
            if !self.connect_delay.is_zero() {
                std::thread::sleep(self.connect_delay);
            }
            let index = spec
                .index
                .unwrap_or_else(|| self.next_index.fetch_add(1, Ordering::SeqCst));
            let (user, kernel) = UnixStream::pair()?;
            self.kernel_streams.lock().unwrap().insert(index, kernel);
            Ok(ConnectedDevice {
                index,
                path: PathBuf::from(format!("/dev/nbd{index}")),
                stream: user,
            })
        }

        fn reconfigure(&self, index: u32, _spec: &ConnectSpec) -> Result<UnixStream> {
            let (user, kernel) = UnixStream::pair()?;
            self.kernel_streams.lock().unwrap().insert(index, kernel);
            self.reconfigured.fetch_add(1, Ordering::SeqCst);
            Ok(user)
        }

        fn disconnect(&self, index: u32) -> Result<()> {
            if self.fail_disconnect.load(Ordering::SeqCst) {
                bail!("simulated NBD_CMD_DISCONNECT failure on nbd{index}");
            }
            self.disconnected.lock().unwrap().push(index);
            self.kernel_streams.lock().unwrap().remove(&index);
            Ok(())
        }

        fn probe_exclusive(&self, device: &Path) -> Result<bool> {
            if !self.probe_delay.is_zero() {
                std::thread::sleep(self.probe_delay);
            }
            let busy = self
                .busy_devices
                .lock()
                .unwrap()
                .get(device)
                .copied()
                .unwrap_or(false);
            Ok(!busy)
        }
    }

    struct MemFetcher {
        blobs: HashMap<String, Bytes>,
    }

    impl ChunkFetcher for MemFetcher {
        fn sign_urls<'a>(
            &'a self,
            chunks: &'a [ImageChunk],
        ) -> Pin<Box<dyn Future<Output = Result<SignedBatch>> + Send + 'a>> {
            Box::pin(async move {
                let urls = chunks
                    .iter()
                    .map(|c| (c.hash.clone(), format!("s3://{}", c.hash)))
                    .collect();
                Ok(SignedBatch {
                    urls,
                    ttl: Duration::from_secs(900),
                })
            })
        }

        fn fetch_url<'a>(
            &'a self,
            url: &'a str,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<Bytes, FetchError>> + Send + 'a>>
        {
            Box::pin(async move {
                let hash = url.strip_prefix("s3://").unwrap();
                self.blobs
                    .get(hash)
                    .cloned()
                    .ok_or_else(|| FetchError::Permanent("missing".to_string()))
            })
        }

        fn fetch_bytestream<'a>(
            &'a self,
            chunk: &'a ImageChunk,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + 'a>> {
            Box::pin(async move {
                self.blobs
                    .get(&chunk.hash)
                    .cloned()
                    .context("missing in bytestream")
            })
        }
    }

    struct MapResolver {
        manifests: HashMap<String, ImageManifest>,
    }

    impl ManifestResolver for MapResolver {
        fn resolve<'a>(
            &'a self,
            name: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<ImageManifest>> + Send + 'a>> {
            Box::pin(async move {
                self.manifests
                    .get(name)
                    .cloned()
                    .with_context(|| format!("unknown manifest {name}"))
            })
        }
    }

    fn test_manifest(
        name: &str,
        chunk_bytes: u64,
        byte: u8,
    ) -> (ImageManifest, HashMap<String, Bytes>) {
        let mut blobs = HashMap::new();
        let mut chunks = Vec::new();
        for index in 0..3u64 {
            let raw = vec![byte.wrapping_add(index as u8); chunk_bytes as usize];
            let packed = Bytes::from(zstd::bulk::compress(&raw, 1).unwrap());
            let digest = DigestInfo::from_bytes(&packed);
            let hash = digest.hash_to_string();
            chunks.push(ImageChunk {
                index,
                hash: hash.clone(),
                size: digest.size,
            });
            blobs.insert(hash, packed);
        }
        let mut metadata = BTreeMap::new();
        metadata.insert("profile".to_string(), name.to_string());
        metadata.insert(
            "dump_extents".to_string(),
            r#"{"pages.img":[[0,0]]}"#.to_string(),
        );
        let manifest = ImageManifest {
            version: IMAGE_MANIFEST_VERSION,
            name: name.to_string(),
            created_at: "2026-12-08T00:00:00Z".to_string(),
            size: 3 * chunk_bytes,
            chunk_bytes,
            chunks,
            metadata,
        };
        (manifest, blobs)
    }

    fn test_config(dir: &Path, min_free: u64) -> DaemonConfig {
        DaemonConfig {
            central_dir: dir.to_path_buf(),
            socket_path: dir.join(DEFAULT_SOCKET_NAME),
            metrics_addr: None,
            min_free,
            dead_conn_timeout: Duration::from_secs(30),
            request_timeout: Duration::from_secs(10),
            max_in_flight: 8,
            reconnect_backoff: Duration::from_millis(10),
            cache: CacheConfig {
                url_window: 2,
                url_renew_margin: Duration::from_millis(10),
                s3_retry_delays: vec![Duration::ZERO],
                bytestream_retry_delays: vec![Duration::ZERO],
                attempt_timeout: Duration::from_secs(2),
                hydrate_concurrency: 2,
                min_free,
                disk_full_pause: Duration::from_millis(10),
            },
        }
    }

    #[tokio::test]
    async fn disconnect_requires_zero_leases_and_passing_o_excl_probe() {
        let dir = tempfile::TempDir::new().unwrap();
        let (manifest, blobs) = test_manifest("warm/p/1", 4096, 0x30);
        let mut manifests = HashMap::new();
        manifests.insert(manifest.name.clone(), manifest);

        let backend = MockBackend::new();
        let fetcher = Arc::new(MemFetcher { blobs });
        let resolver = Arc::new(MapResolver { manifests });
        let space = DaemonSpaceGuard::with_probe(|_| Ok(1 << 40));
        let daemon = NbdDaemon::new(
            test_config(dir.path(), 1024),
            backend.clone(),
            fetcher,
            resolver,
            space.clone(),
        );
        wire_eviction(&daemon, &space);

        let (lease, device, index, _, _) = daemon
            .acquire("warm/p/1", "pod-a", None, None)
            .await
            .unwrap();
        assert_eq!(
            daemon.disconnect("warm/p/1", false).await.unwrap(),
            DisconnectOutcome::Busy
        );

        assert!(daemon.release(&lease).await);
        backend.set_busy(&device, true);
        assert_eq!(
            daemon.disconnect("warm/p/1", false).await.unwrap(),
            DisconnectOutcome::Busy
        );

        backend.set_busy(&device, false);
        assert_eq!(
            daemon.disconnect("warm/p/1", true).await.unwrap(),
            DisconnectOutcome::Disconnected
        );
        assert_eq!(*backend.disconnected.lock().unwrap(), vec![index]);
    }

    #[tokio::test]
    async fn concurrent_acquire_and_disconnect_never_races() {
        let dir = tempfile::TempDir::new().unwrap();
        let (manifest, blobs) = test_manifest("warm/race/1", 4096, 0x40);
        let mut manifests = HashMap::new();
        manifests.insert(manifest.name.clone(), manifest);

        let backend = Arc::new(MockBackend {
            probe_delay: Duration::from_millis(40),
            ..Arc::try_unwrap(MockBackend::new()).ok().unwrap()
        });
        let fetcher = Arc::new(MemFetcher { blobs });
        let resolver = Arc::new(MapResolver { manifests });
        let space = DaemonSpaceGuard::with_probe(|_| Ok(1 << 40));
        let daemon = NbdDaemon::new(
            test_config(dir.path(), 1024),
            backend.clone(),
            fetcher,
            resolver,
            space,
        );

        daemon.register("warm/race/1", None, false).await.unwrap();

        let d1 = daemon.clone();
        let disc = tokio::spawn(async move { d1.disconnect("warm/race/1", false).await.unwrap() });
        tokio::time::sleep(Duration::from_millis(10)).await;
        let acq = daemon.acquire("warm/race/1", "pod-b", None, None).await;
        let disc_outcome = disc.await.unwrap();
        assert_eq!(disc_outcome, DisconnectOutcome::Disconnected);
        assert!(acq.is_err());

        let (lease, _, new_index, _, _) = daemon
            .acquire("warm/race/1", "pod-b", None, None)
            .await
            .unwrap();
        assert_eq!(new_index, 1);
        assert!(daemon.release(&lease).await);
        let _ = daemon.drain().await;
    }

    #[tokio::test]
    async fn evicts_unleased_images_when_free_space_drops_below_min_free() {
        let dir = tempfile::TempDir::new().unwrap();
        let (m1, mut blobs) = test_manifest("warm/old/1", 4096, 0x10);
        let (m2, blobs2) = test_manifest("warm/new/2", 4096, 0x20);
        blobs.extend(blobs2);
        let mut manifests = HashMap::new();
        manifests.insert(m1.name.clone(), m1);
        manifests.insert(m2.name.clone(), m2);

        let old_filename = format!("{}.img", image_stem("warm/old/1"));
        let low_space = Arc::new(AtomicBool::new(false));
        let probe_flag = low_space.clone();
        let dir_path = dir.path().to_path_buf();
        let probe_filename = old_filename.clone();
        let space = DaemonSpaceGuard::with_probe(move |_| {
            let old_img = dir_path.join(&probe_filename);
            if probe_flag.load(Ordering::SeqCst) && old_img.exists() {
                Ok(512)
            } else {
                Ok(1 << 30)
            }
        });
        let backend = MockBackend::new();
        let fetcher = Arc::new(MemFetcher { blobs });
        let resolver = Arc::new(MapResolver { manifests });
        let daemon = NbdDaemon::new(
            test_config(dir.path(), 4096),
            backend.clone(),
            fetcher,
            resolver,
            space.clone(),
        );
        wire_eviction(&daemon, &space);

        daemon.register("warm/old/1", None, true).await.unwrap();
        assert!(dir.path().join(&old_filename).exists());

        low_space.store(true, Ordering::SeqCst);
        daemon.register("warm/new/2", None, true).await.unwrap();

        assert!(!dir.path().join(&old_filename).exists());
        assert_eq!(daemon.status().await.len(), 1);
        assert_eq!(daemon.status().await[0].image, "warm/new/2");
        let _ = daemon.drain().await;
    }

    #[tokio::test]
    async fn eviction_never_drops_leased_image_and_expired_lease_allows_disconnect() {
        let dir = tempfile::TempDir::new().unwrap();
        let (m1, blobs) = test_manifest("warm/leased/1", 4096, 0x10);
        let mut manifests = HashMap::new();
        manifests.insert(m1.name.clone(), m1);

        let space = DaemonSpaceGuard::with_probe(|_| Ok(512));
        let backend = MockBackend::new();
        let fetcher = Arc::new(MemFetcher { blobs });
        let resolver = Arc::new(MapResolver { manifests });
        let daemon = NbdDaemon::new(
            test_config(dir.path(), 4096),
            backend,
            fetcher,
            resolver,
            space.clone(),
        );
        wire_eviction(&daemon, &space);

        let (_lease, _, _, _, _) = daemon
            .acquire(
                "warm/leased/1",
                "pod-a",
                Some(Duration::from_millis(40)),
                None,
            )
            .await
            .unwrap();
        assert!(!daemon
            .evict_unleased_for_space("warm/other/2", 4096)
            .await
            .unwrap());
        assert_eq!(daemon.status().await.len(), 1);

        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            daemon.disconnect("warm/leased/1", true).await.unwrap(),
            DisconnectOutcome::Disconnected
        );
    }

    #[tokio::test]
    async fn unix_socket_control_and_nbd_reconfigure_work_end_to_end() {
        let dir = tempfile::TempDir::new().unwrap();
        let (manifest, blobs) = test_manifest("warm/sock/1", 8192, 0x70);
        let mut manifests = HashMap::new();
        manifests.insert(manifest.name.clone(), manifest);

        let backend = MockBackend::new();
        let fetcher = Arc::new(MemFetcher { blobs });
        let resolver = Arc::new(MapResolver { manifests });
        let space = DaemonSpaceGuard::with_probe(|_| Ok(1 << 40));
        let cfg = test_config(dir.path(), 1024);
        let sock = cfg.socket_path.clone();
        let daemon = NbdDaemon::new(cfg, backend.clone(), fetcher, resolver, space.clone());
        wire_eviction(&daemon, &space);

        let (shut_tx, shut_rx) = watch::channel(false);
        let server = tokio::spawn(daemon.clone().serve_socket(shut_rx));
        tokio::time::sleep(Duration::from_millis(20)).await;

        let resp = send_control_request(
            &sock,
            &ControlRequest::Acquire {
                image: "warm/sock/1".to_string(),
                holder: "pod-1".to_string(),
                ttl_secs: Some(60),
                manifest: None,
            },
        )
        .await
        .unwrap();
        let (lease_id, index) = match resp {
            ControlResponse::Acquired {
                lease_id, index, ..
            } => (lease_id, index),
            other => panic!("unexpected {other:?}"),
        };

        let kernel_sock = backend.take_kernel_stream(index).unwrap();
        drop(kernel_sock);

        let mut reconnected = None;
        for _ in 0..50 {
            if backend.reconfigured.load(Ordering::SeqCst) >= 1 {
                if let Some(s) = backend.take_kernel_stream(index) {
                    reconnected = Some(s);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut kernel = reconnected.expect("daemon should reconnect via NBD_CMD_RECONFIGURE");

        let read_req = Request {
            flags: 0,
            cmd: NBD_CMD_READ,
            handle: 77,
            offset: 8192,
            len: 64,
        };
        kernel.write_all(&read_req.encode()).await.unwrap();
        let mut hdr = [0u8; 16];
        kernel.read_exact(&mut hdr).await.unwrap();
        assert_eq!(
            u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]),
            NBD_REPLY_MAGIC
        );
        assert_eq!(u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]), 0);
        let mut body = [0u8; 64];
        kernel.read_exact(&mut body).await.unwrap();
        assert_eq!(body, [0x71; 64]);

        let rel = send_control_request(&sock, &ControlRequest::Release { lease_id })
            .await
            .unwrap();
        assert!(matches!(rel, ControlResponse::Released { released: true }));

        let disc = send_control_request(
            &sock,
            &ControlRequest::Disconnect {
                image: "warm/sock/1".to_string(),
                remove_files: true,
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            disc,
            ControlResponse::Disconnected { outcome } if outcome == "disconnected"
        ));

        let _ = shut_tx.send(true);
        server.await.unwrap().unwrap();
    }

    #[test]
    fn parse_size_handles_units() {
        assert_eq!(parse_size("4096").unwrap(), 4096);
        assert_eq!(parse_size("80G").unwrap(), 80 << 30);
        assert!(parse_size("10X").is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn request_timeout_follows_dead_conn_timeout_unless_overridden() {
        let to_vec = |items: &[&str]| items.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let cfg = DaemonConfig::from_env_and_args(&to_vec(&["--dead-conn-timeout", "2"])).unwrap();
        assert_eq!(cfg.dead_conn_timeout, Duration::from_secs(2));
        assert_eq!(cfg.request_timeout, Duration::from_secs(2));

        let custom = DaemonConfig::from_env_and_args(&to_vec(&[
            "--dead-conn-timeout",
            "2",
            "--request-timeout",
            "9",
        ]))
        .unwrap();
        assert_eq!(custom.dead_conn_timeout, Duration::from_secs(2));
        assert_eq!(custom.request_timeout, Duration::from_secs(9));
    }

    #[test]
    fn image_stem_avoids_collisions_and_dot_segments() {
        let slashed = image_stem("warm/a/1");
        let underscored = image_stem("warm_a_1");
        assert_ne!(slashed, underscored);
        assert_eq!(slashed, image_stem("warm/a/1"));

        let dot = image_stem(".");
        let dotdot = image_stem("..");
        let empty = image_stem("");
        assert_ne!(dot, dotdot);
        assert_ne!(dot, empty);
        assert_ne!(dotdot, empty);
        for stem in [&slashed, &underscored, &dot, &dotdot, &empty] {
            assert!(!stem.is_empty());
            assert!(!stem.contains('.'));
            assert!(!stem.contains('/'));
        }
    }

    #[tokio::test]
    async fn concurrent_attach_serializes_open_and_connect_per_image() {
        let dir = tempfile::TempDir::new().unwrap();
        let (manifest, blobs) = test_manifest("warm/shared/1", 4096, 0x55);
        let mut manifests = HashMap::new();
        manifests.insert(manifest.name.clone(), manifest);

        let backend = Arc::new(MockBackend {
            connect_delay: Duration::from_millis(40),
            ..Arc::try_unwrap(MockBackend::new()).ok().unwrap()
        });
        let fetcher = Arc::new(MemFetcher { blobs });
        let resolver = Arc::new(MapResolver { manifests });
        let space = DaemonSpaceGuard::with_probe(|_| Ok(1 << 40));
        let daemon = NbdDaemon::new(
            test_config(dir.path(), 1024),
            backend.clone(),
            fetcher,
            resolver,
            space,
        );

        let mut tasks = Vec::new();
        for i in 0..6 {
            let d = daemon.clone();
            tasks.push(tokio::spawn(async move {
                if i % 2 == 0 {
                    let (dev, idx, _, _) = d.register("warm/shared/1", None, false).await.unwrap();
                    (dev, idx)
                } else {
                    let (lease, dev, idx, _, _) = d
                        .acquire("warm/shared/1", &format!("pod-{i}"), None, None)
                        .await
                        .unwrap();
                    assert!(d.release(&lease).await);
                    (dev, idx)
                }
            }));
        }
        for task in tasks {
            let (dev, idx) = task.await.unwrap();
            assert_eq!(dev, PathBuf::from("/dev/nbd0"));
            assert_eq!(idx, 0);
        }
        assert_eq!(backend.connect_calls.load(Ordering::SeqCst), 1);
        let _ = daemon.drain().await;
    }

    #[tokio::test]
    async fn register_wait_dump_returns_error_on_dump_failure_and_cancellation() {
        let dir = tempfile::TempDir::new().unwrap();
        let (manifest, blobs) = test_manifest("warm/bad/1", 4096, 0x21);
        let mut manifests = HashMap::new();
        manifests.insert(manifest.name.clone(), manifest);

        let failing_daemon = NbdDaemon::new(
            test_config(dir.path(), 1024),
            MockBackend::new(),
            Arc::new(MemFetcher {
                blobs: HashMap::new(),
            }),
            Arc::new(MapResolver {
                manifests: manifests.clone(),
            }),
            DaemonSpaceGuard::with_probe(|_| Ok(1 << 40)),
        );
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            failing_daemon.register("warm/bad/1", None, true),
        )
        .await
        .expect("register(wait_dump=true) must not hang on dump chunk failure");
        assert!(res.is_err());
        let _ = failing_daemon.drain().await;

        let cancel_dir = tempfile::TempDir::new().unwrap();
        let cancel_daemon = NbdDaemon::new(
            test_config(cancel_dir.path(), 4096),
            MockBackend::new(),
            Arc::new(MemFetcher { blobs }),
            Arc::new(MapResolver { manifests }),
            DaemonSpaceGuard::with_probe(|_| Ok(0)),
        );
        let waiter_daemon = cancel_daemon.clone();
        let waiter =
            tokio::spawn(async move { waiter_daemon.register("warm/bad/1", None, true).await });
        for _ in 0..50 {
            if !cancel_daemon.status().await.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            cancel_daemon.disconnect("warm/bad/1", true).await.unwrap(),
            DisconnectOutcome::Disconnected
        );
        let wait_res = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("register(wait_dump=true) must not hang on disconnect")
            .unwrap();
        assert!(wait_res.is_err());
    }

    #[tokio::test]
    async fn failed_disconnect_preserves_tracking_and_cache_files_until_retry_succeeds() {
        let dir = tempfile::TempDir::new().unwrap();
        let (manifest, blobs) = test_manifest("warm/disc/1", 4096, 0x66);
        let mut manifests = HashMap::new();
        manifests.insert(manifest.name.clone(), manifest);

        let backend = MockBackend::new();
        let daemon = NbdDaemon::new(
            test_config(dir.path(), 1024),
            backend.clone(),
            Arc::new(MemFetcher { blobs }),
            Arc::new(MapResolver { manifests }),
            DaemonSpaceGuard::with_probe(|_| Ok(1 << 40)),
        );

        daemon.register("warm/disc/1", None, true).await.unwrap();
        let stem = image_stem("warm/disc/1");
        let img_path = dir.path().join(format!("{stem}.img"));
        let bmp_path = dir.path().join(format!("{stem}.bitmap"));
        assert!(img_path.exists());
        assert!(bmp_path.exists());

        backend.fail_disconnect.store(true, Ordering::SeqCst);
        assert!(daemon.disconnect("warm/disc/1", true).await.is_err());
        assert_eq!(daemon.status().await.len(), 1);
        assert!(img_path.exists());
        assert!(bmp_path.exists());

        backend.fail_disconnect.store(false, Ordering::SeqCst);
        assert_eq!(
            daemon.disconnect("warm/disc/1", true).await.unwrap(),
            DisconnectOutcome::Disconnected
        );
        assert!(daemon.status().await.is_empty());
        assert!(!img_path.exists());
        assert!(!bmp_path.exists());
    }

    #[tokio::test]
    async fn metrics_endpoint_reports_hits_misses_latency_eio_and_hydration() {
        let dir = tempfile::TempDir::new().unwrap();
        let (mut manifest, mut blobs) = test_manifest("warm/met/1", 4096, 0x55);
        blobs.remove(&manifest.chunks[2].hash);
        manifest.chunks.remove(1);
        let mut manifests = HashMap::new();
        manifests.insert("warm/met/1".to_string(), manifest);

        let backend = MockBackend::new();
        let mut cfg = test_config(dir.path(), 0);
        cfg.cache.hydrate_concurrency = 1;
        let daemon = NbdDaemon::new(
            cfg,
            backend.clone(),
            Arc::new(MemFetcher { blobs }),
            Arc::new(MapResolver { manifests }),
            DaemonSpaceGuard::with_probe(|_| Ok(1 << 40)),
        );

        let (lease_id, _dev, index, _meta, _ready) = daemon
            .acquire(
                "warm/met/1",
                "pod-metrics",
                Some(Duration::from_secs(60)),
                None,
            )
            .await
            .unwrap();
        let mut kernel = backend.take_kernel_stream(index).unwrap();

        async fn send_read(kernel: &mut UnixStream, handle: u64, offset: u64, len: u32) -> u32 {
            let req = Request {
                flags: 0,
                cmd: NBD_CMD_READ,
                handle,
                offset,
                len,
            };
            kernel.write_all(&req.encode()).await.unwrap();
            let mut hdr = [0u8; 16];
            kernel.read_exact(&mut hdr).await.unwrap();
            assert_eq!(
                u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]),
                NBD_REPLY_MAGIC
            );
            let error = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
            if error == 0 {
                let mut buf = vec![0u8; len as usize];
                kernel.read_exact(&mut buf).await.unwrap();
            }
            error
        }

        assert_eq!(send_read(&mut kernel, 1, 0, 4096).await, 0);
        assert_eq!(send_read(&mut kernel, 2, 0, 4096).await, 0);
        assert_eq!(send_read(&mut kernel, 3, 4096, 4096).await, 0);
        assert_eq!(
            send_read(&mut kernel, 4, 2 * 4096, 4096).await,
            protocol::NBD_EIO
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let status_daemon = daemon.clone();
        let server = tokio::spawn(metrics::serve_http(
            listener,
            daemon.metrics(),
            move || {
                let d = status_daemon.clone();
                async move { d.status().await }
            },
            shutdown_rx,
        ));

        let http = reqwest::Client::new();
        let health = http
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap();
        assert_eq!(health.status(), reqwest::StatusCode::OK);

        let body = http
            .get(format!("http://{addr}/metrics"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            body.contains("ferris_nbd_chunk_reads_total{result=\"hit\"}"),
            "{body}"
        );
        assert!(
            body.contains("ferris_nbd_chunk_reads_total{result=\"miss\"}"),
            "{body}"
        );
        assert!(
            body.contains("ferris_nbd_chunk_reads_total{result=\"zero\"} 1"),
            "{body}"
        );
        assert!(
            body.contains("ferris_nbd_chunk_duration_seconds_bucket{result=\"hit\""),
            "{body}"
        );
        assert!(body.contains("ferris_nbd_eio_total 1"), "{body}");
        assert!(body.contains("ferris_nbd_attached_images 1"), "{body}");
        assert!(body.contains("ferris_nbd_active_leases 1"), "{body}");
        assert!(
            body.contains("ferris_nbd_hydration_progress_ratio{image=\"warm/met/1\"}"),
            "{body}"
        );
        assert!(
            body.contains("ferris_nbd_dump_ready{image=\"warm/met/1\"}"),
            "{body}"
        );

        daemon.release(&lease_id).await;
        assert_eq!(
            daemon.disconnect("warm/met/1", true).await.unwrap(),
            DisconnectOutcome::Disconnected
        );
        let after = http
            .get(format!("http://{addr}/metrics"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(after.contains("ferris_nbd_attached_images 0"), "{after}");
        assert!(
            !after.contains("ferris_nbd_hydration_progress_ratio{image=\"warm/met/1\"}"),
            "{after}"
        );

        let _ = shutdown_tx.send(true);
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn sync_client_and_lease_guard_drive_daemon_over_unix_socket() {
        let dir = tempfile::TempDir::new().unwrap();
        let (manifest, blobs) = test_manifest("warm/cli/1", 4096, 0x41);
        let mut manifests = HashMap::new();
        manifests.insert("warm/cli/1".to_string(), manifest);

        let missing = Client::new(dir.path().join("missing.sock"));
        let err = missing.status().unwrap_err();
        assert!(err.downcast_ref::<DaemonUnavailable>().is_some());

        let backend = MockBackend::new();
        let cfg = test_config(dir.path(), 0);
        let socket = cfg.socket_path.clone();
        let daemon = NbdDaemon::new(
            cfg,
            backend,
            Arc::new(MemFetcher { blobs }),
            Arc::new(MapResolver { manifests }),
            DaemonSpaceGuard::with_probe(|_| Ok(1 << 40)),
        );
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server = tokio::spawn(daemon.clone().serve_socket(shutdown_rx));
        for _ in 0..50 {
            if socket.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let unpack_dir = dir.path().join("warm_cli_1.images");
        std::fs::create_dir_all(&unpack_dir).unwrap();
        let sock_for_client = socket.clone();
        tokio::task::spawn_blocking(move || {
            let client = Client::new(sock_for_client);
            assert!(client.wait_until_available(Duration::from_secs(1)));
            let reg = client
                .register("warm/cli/1", true, Some(Duration::from_secs(30)))
                .unwrap();
            assert!(reg.dump_ready);
            let acquired = client.acquire("warm/cli/1", "pod-cli", Some(60)).unwrap();
            let mut guard = LeaseGuard::new(client.clone(), acquired.lease_id.clone());
            assert_eq!(
                client.disconnect("warm/cli/1", true).unwrap(),
                DisconnectOutcome::Busy
            );
            guard.release_now();
            let status = client.status().unwrap();
            assert_eq!(status.len(), 1);
            assert_eq!(status[0].active_leases, 0);
            assert_eq!(
                client.disconnect("warm/cli/1", true).unwrap(),
                DisconnectOutcome::Disconnected
            );
            assert!(client.status().unwrap().is_empty());
        })
        .await
        .unwrap();

        assert!(
            !unpack_dir.exists(),
            "remove_files=true should also remove unpacked dumps"
        );
        let _ = shutdown_tx.send(true);
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn disconnect_remove_files_guards_eager_images_partial_and_path_traversal() {
        assert_eq!(safe_eager_stem("warm/p/1"), Some("warm_p_1".to_string()));
        for bad in [
            "",
            "../escape",
            "warm/../x",
            "warm/a/..",
            "warm/./1",
            "warm//1",
            "warm/a\\b",
            "warm/a..b/1",
        ] {
            assert_eq!(safe_eager_stem(bad), None, "must reject {bad:?}");
        }

        let dir = tempfile::TempDir::new().unwrap();
        let (m_eager, mut blobs) = test_manifest("warm/eager/1", 4096, 0x11);
        let (m_lazy, b_lazy) = test_manifest("warm/lazyonly/1", 4096, 0x22);
        blobs.extend(b_lazy);
        let mut manifests = HashMap::new();
        manifests.insert("warm/eager/1".to_string(), m_eager);
        manifests.insert("warm/lazyonly/1".to_string(), m_lazy);

        let daemon = NbdDaemon::new(
            test_config(dir.path(), 0),
            MockBackend::new(),
            Arc::new(MemFetcher { blobs }),
            Arc::new(MapResolver { manifests }),
            DaemonSpaceGuard::with_probe(|_| Ok(1 << 40)),
        );

        daemon.register("warm/eager/1", None, true).await.unwrap();
        daemon
            .register("warm/lazyonly/1", None, true)
            .await
            .unwrap();

        std::fs::write(dir.path().join("warm_eager_1.img"), b"eager").unwrap();
        std::fs::create_dir_all(dir.path().join("warm_eager_1.images")).unwrap();
        std::fs::create_dir_all(dir.path().join("warm_eager_1.partial")).unwrap();
        std::fs::create_dir_all(dir.path().join("warm_lazyonly_1.images")).unwrap();
        std::fs::create_dir_all(dir.path().join("warm_lazyonly_1.partial")).unwrap();

        assert_eq!(
            daemon.disconnect("warm/eager/1", true).await.unwrap(),
            DisconnectOutcome::Disconnected
        );
        assert!(dir.path().join("warm_eager_1.img").exists());
        assert!(
            dir.path().join("warm_eager_1.images").exists(),
            "must preserve .images while an eager .img exists"
        );
        assert!(
            dir.path().join("warm_eager_1.partial").exists(),
            "daemon must never touch .partial owned by unpack_once"
        );

        assert_eq!(
            daemon.disconnect("warm/lazyonly/1", true).await.unwrap(),
            DisconnectOutcome::Disconnected
        );
        assert!(!dir.path().join("warm_lazyonly_1.images").exists());
        assert!(
            dir.path().join("warm_lazyonly_1.partial").exists(),
            "daemon must never touch .partial owned by unpack_once"
        );
    }
}
