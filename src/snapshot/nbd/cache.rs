//! Sparse backing cache, chunk bitmap, singleflight, windowed signed URLs,
//! retries with ByteStream fallback, disk-space guard and background
//! hydration (dump extents first) for one `ImageManifest`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use rbe_core::types::DigestInfo;
use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Mutex as AsyncMutex};

use crate::image::{
    check_manifest_layout, write_chunk, ImageChunk, ImageManifest, S3_CONNECT_TIMEOUT,
    S3_READ_TIMEOUT, URLS_PER_REQUEST,
};
use crate::Remote;

use super::metrics::NbdMetrics;
use super::protocol::{BlockReader, NBD_EIO};

const BITMAP_MAGIC: [u8; 8] = *b"FRNBDBMP";
const BITMAP_VERSION: u32 = 1;
const BITMAP_HEADER_LEN: usize = 40;
const DEFAULT_URL_TTL: Duration = Duration::from_secs(900);
pub(super) const DEFAULT_URL_RENEW_MARGIN: Duration = Duration::from_secs(120);
pub(super) const DEFAULT_URL_WINDOW: usize = 64;
pub(super) const DEFAULT_HYDRATE_CONCURRENCY: usize = 4;
pub(super) const DEFAULT_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
pub(super) const DEFAULT_DISK_FULL_PAUSE: Duration = Duration::from_secs(5);

/// Tuning knobs for [`LazyImage`], all overridable in unit tests.
#[derive(Debug, Clone)]
pub(super) struct CacheConfig {
    pub url_window: usize,
    pub url_renew_margin: Duration,
    pub s3_retry_delays: Vec<Duration>,
    pub bytestream_retry_delays: Vec<Duration>,
    pub attempt_timeout: Duration,
    pub hydrate_concurrency: usize,
    pub min_free: u64,
    pub disk_full_pause: Duration,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            url_window: DEFAULT_URL_WINDOW,
            url_renew_margin: DEFAULT_URL_RENEW_MARGIN,
            s3_retry_delays: vec![
                Duration::from_millis(200),
                Duration::from_millis(500),
                Duration::from_secs(1),
            ],
            bytestream_retry_delays: vec![
                Duration::from_millis(200),
                Duration::from_millis(500),
                Duration::from_secs(1),
            ],
            attempt_timeout: DEFAULT_ATTEMPT_TIMEOUT,
            hydrate_concurrency: DEFAULT_HYDRATE_CONCURRENCY,
            min_free: 80 << 30,
            disk_full_pause: DEFAULT_DISK_FULL_PAUSE,
        }
    }
}

/// Signed URLs returned for a bounded window of chunks.
#[derive(Debug, Clone)]
pub(super) struct SignedBatch {
    pub urls: HashMap<String, String>,
    pub ttl: Duration,
}

/// Classification of an S3 GET failure so expired URLs trigger re-signing
/// while transient failures retry and eventually fall back to ByteStream.
#[derive(Debug, Clone)]
pub(super) enum FetchError {
    Expired(String),
    Transient(String),
    Permanent(String),
}

impl std::fmt::Display for FetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Expired(msg) => write!(f, "expired signed URL: {msg}"),
            Self::Transient(msg) => write!(f, "transient S3 error: {msg}"),
            Self::Permanent(msg) => write!(f, "S3 error: {msg}"),
        }
    }
}

/// Remote chunk transport: windowed URL signing, S3 GET and ByteStream fallback.
pub(super) trait ChunkFetcher: Send + Sync + 'static {
    /// Signs a bounded batch of chunks via `POST /api/cas/urls`.
    fn sign_urls<'a>(
        &'a self,
        chunks: &'a [ImageChunk],
    ) -> Pin<Box<dyn Future<Output = Result<SignedBatch>> + Send + 'a>>;

    /// Downloads compressed chunk bytes from a signed S3 URL.
    fn fetch_url<'a>(
        &'a self,
        url: &'a str,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<Bytes, FetchError>> + Send + 'a>>;

    /// Downloads compressed chunk bytes from the CAS over ByteStream.
    fn fetch_bytestream<'a>(
        &'a self,
        chunk: &'a ImageChunk,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + 'a>>;
}

/// Disk-space inspector and eviction hook checked before every disk write.
pub(super) trait SpaceGuard: Send + Sync + 'static {
    /// Free bytes available for writing in `dir`.
    fn free_bytes(&self, dir: &Path) -> Result<u64>;

    /// Tries to free space (evicting unleased images other than `exclude_image`)
    /// until `free_bytes >= min_free`. Returns whether `min_free` is met.
    fn ensure_space<'a>(
        &'a self,
        dir: &'a Path,
        exclude_image: &'a str,
        min_free: u64,
    ) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>>;
}

#[derive(Serialize)]
struct BlobRef<'a> {
    hash: &'a str,
    size_bytes: i64,
}

#[derive(Deserialize)]
struct BlobUrl {
    hash: String,
    url: Option<String>,
}

#[derive(Deserialize)]
struct BlobUrls {
    #[serde(default)]
    expires_in_secs: Option<u64>,
    urls: Vec<BlobUrl>,
}

/// Production [`ChunkFetcher`] backed by FerrisBuild's HTTP API and gRPC CAS.
pub(super) struct RemoteChunkFetcher {
    remote: Arc<Remote>,
    client: reqwest::Client,
}

impl RemoteChunkFetcher {
    pub(super) fn new(remote: Arc<Remote>) -> Result<Self> {
        let client = rbe_tls_roots::http_client_builder()
            .connect_timeout(S3_CONNECT_TIMEOUT)
            .read_timeout(S3_READ_TIMEOUT)
            .build()?;
        Ok(Self { remote, client })
    }
}

impl ChunkFetcher for RemoteChunkFetcher {
    fn sign_urls<'a>(
        &'a self,
        chunks: &'a [ImageChunk],
    ) -> Pin<Box<dyn Future<Output = Result<SignedBatch>> + Send + 'a>> {
        Box::pin(async move {
            let Some(api) = &self.remote.api_url else {
                return Ok(SignedBatch {
                    urls: HashMap::new(),
                    ttl: DEFAULT_URL_TTL,
                });
            };
            let batch = &chunks[..chunks.len().min(URLS_PER_REQUEST)];
            let body = serde_json::json!({
                "digests": batch
                    .iter()
                    .map(|c| BlobRef {
                        hash: &c.hash,
                        size_bytes: c.size,
                    })
                    .collect::<Vec<_>>()
            });
            let mut request = self
                .client
                .post(format!("{api}/api/cas/urls"))
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string());
            if let Some(token) = &self.remote.token {
                request = request.bearer_auth(token);
            }
            let response = request.send().await?;
            if response.status() == reqwest::StatusCode::NOT_IMPLEMENTED {
                return Ok(SignedBatch {
                    urls: HashMap::new(),
                    ttl: DEFAULT_URL_TTL,
                });
            }
            let bytes = response.error_for_status()?.bytes().await?;
            let parsed: BlobUrls = serde_json::from_slice(&bytes)?;
            let ttl = parsed
                .expires_in_secs
                .map(Duration::from_secs)
                .unwrap_or(DEFAULT_URL_TTL);
            let urls = parsed
                .urls
                .into_iter()
                .filter_map(|item| item.url.map(|url| (item.hash, url)))
                .collect();
            Ok(SignedBatch { urls, ttl })
        })
    }

    fn fetch_url<'a>(
        &'a self,
        url: &'a str,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<Bytes, FetchError>> + Send + 'a>> {
        Box::pin(async move {
            let response = self.client.get(url).send().await.map_err(|e| {
                if e.is_timeout() || e.is_connect() {
                    FetchError::Transient(format!("{e:#}"))
                } else {
                    FetchError::Permanent(format!("{e:#}"))
                }
            })?;
            let status = response.status();
            if status == reqwest::StatusCode::FORBIDDEN {
                return Err(FetchError::Expired(format!("HTTP {status}")));
            }
            if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                return Err(FetchError::Transient(format!("HTTP {status}")));
            }
            if !status.is_success() {
                return Err(FetchError::Permanent(format!("HTTP {status}")));
            }
            response
                .bytes()
                .await
                .map_err(|e| FetchError::Transient(format!("{e:#}")))
        })
    }

    fn fetch_bytestream<'a>(
        &'a self,
        chunk: &'a ImageChunk,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + 'a>> {
        Box::pin(async move { self.remote.get(&chunk.blob()).await })
    }
}

/// Reads free space on `path`'s filesystem with `statvfs`.
pub(super) fn statvfs_free_bytes(path: &Path) -> Result<u64> {
    let c_path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) } != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("statvfs {}", path.display()));
    }
    #[allow(clippy::unnecessary_cast)]
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

/// Persistent chunk presence bitmap backed by `<stem>.bitmap`.
struct ChunkBitmap {
    file: File,
    bits: Vec<u8>,
    total_chunks: u64,
}

impl ChunkBitmap {
    fn open_or_create(
        bitmap_path: &Path,
        backing_path: &Path,
        size: u64,
        chunk_bytes: u64,
        manifest_tag: [u8; 16],
    ) -> Result<(File, Self)> {
        let total_chunks = size.div_ceil(chunk_bytes);
        let byte_len = (total_chunks.div_ceil(8)) as usize;
        let expected_header = encode_bitmap_header(size, chunk_bytes, manifest_tag);
        let expected_len = (BITMAP_HEADER_LEN + byte_len) as u64;

        let reusable = (|| -> Result<Option<(File, Vec<u8>)>> {
            let backing_meta = std::fs::metadata(backing_path)?;
            if backing_meta.len() != size {
                return Ok(None);
            }
            let bmp = OpenOptions::new()
                .read(true)
                .write(true)
                .open(bitmap_path)?;
            if bmp.metadata()?.len() != expected_len {
                return Ok(None);
            }
            let mut header = [0u8; BITMAP_HEADER_LEN];
            bmp.read_exact_at(&mut header, 0)?;
            if header != expected_header {
                return Ok(None);
            }
            let mut bits = vec![0u8; byte_len];
            if byte_len > 0 {
                bmp.read_exact_at(&mut bits, BITMAP_HEADER_LEN as u64)?;
            }
            Ok(Some((bmp, bits)))
        })()
        .ok()
        .flatten();

        if let Some((bmp, bits)) = reusable {
            let backing = OpenOptions::new()
                .read(true)
                .write(true)
                .open(backing_path)?;
            return Ok((
                backing,
                Self {
                    file: bmp,
                    bits,
                    total_chunks,
                },
            ));
        }

        let backing = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(backing_path)
            .with_context(|| format!("creating sparse cache {}", backing_path.display()))?;
        backing.set_len(size)?;

        let bmp = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(bitmap_path)
            .with_context(|| format!("creating bitmap {}", bitmap_path.display()))?;
        let bits = vec![0u8; byte_len];
        bmp.write_all_at(&expected_header, 0)?;
        if byte_len > 0 {
            bmp.write_all_at(&bits, BITMAP_HEADER_LEN as u64)?;
        }
        Ok((
            backing,
            Self {
                file: bmp,
                bits,
                total_chunks,
            },
        ))
    }

    fn is_present(&self, index: u64) -> bool {
        if index >= self.total_chunks {
            return false;
        }
        let byte = (index / 8) as usize;
        let bit = 1u8 << (index % 8);
        (self.bits[byte] & bit) != 0
    }

    fn mark_present(&mut self, index: u64) -> std::io::Result<()> {
        if index >= self.total_chunks {
            return Ok(());
        }
        let byte = (index / 8) as usize;
        let bit = 1u8 << (index % 8);
        let updated = self.bits[byte] | bit;
        self.file
            .write_all_at(&[updated], (BITMAP_HEADER_LEN + byte) as u64)?;
        self.bits[byte] = updated;
        Ok(())
    }

    fn hydrated_count(&self, indexes: &[u64]) -> u64 {
        indexes.iter().filter(|&&idx| self.is_present(idx)).count() as u64
    }
}

fn encode_bitmap_header(
    size: u64,
    chunk_bytes: u64,
    manifest_tag: [u8; 16],
) -> [u8; BITMAP_HEADER_LEN] {
    let mut header = [0u8; BITMAP_HEADER_LEN];
    header[0..8].copy_from_slice(&BITMAP_MAGIC);
    header[8..12].copy_from_slice(&BITMAP_VERSION.to_le_bytes());
    header[12..20].copy_from_slice(&chunk_bytes.to_le_bytes());
    header[20..28].copy_from_slice(&size.to_le_bytes());
    header[28..40].copy_from_slice(&manifest_tag[..12]);
    header
}

fn manifest_tag(manifest: &ImageManifest) -> [u8; 16] {
    let serialized = serde_json::to_vec(&manifest.chunks).unwrap_or_default();
    let digest = DigestInfo::from_bytes(&serialized);
    let mut tag = [0u8; 16];
    tag.copy_from_slice(&digest.hash[..16]);
    tag
}

/// Parses `metadata["dump_extents"]` into unique sorted chunk indexes present
/// in `chunks`.
pub(super) fn dump_chunk_indexes(
    manifest: &ImageManifest,
    chunks: &HashMap<u64, ImageChunk>,
) -> Vec<u64> {
    let Some(raw) = manifest.metadata.get("dump_extents") else {
        return Vec::new();
    };
    let parsed: BTreeMap<String, Vec<(u64, u64)>> = match serde_json::from_str(raw) {
        Ok(parsed) => parsed,
        Err(e) => {
            eprintln!("nbd: ignoring malformed dump_extents metadata: {e}");
            return Vec::new();
        }
    };
    let mut indexes = Vec::new();
    let total_chunks = manifest.size.div_ceil(manifest.chunk_bytes);
    for ranges in parsed.values() {
        for &(first, last) in ranges {
            if first > last || first >= total_chunks {
                continue;
            }
            let capped_last = last.min(total_chunks - 1);
            for idx in first..=capped_last {
                if chunks.contains_key(&idx) {
                    indexes.push(idx);
                }
            }
        }
    }
    indexes.sort_unstable();
    indexes.dedup();
    indexes
}

/// Cached signed URL with its pre-expiry refresh deadline.
struct CachedUrl {
    url: String,
    renew_at: Instant,
}

/// Windowed signed URL cache shared by on-demand reads and background hydration.
struct UrlWindow {
    entries: HashMap<String, CachedUrl>,
    window_size: usize,
    renew_margin: Duration,
}

impl UrlWindow {
    fn new(window_size: usize, renew_margin: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            window_size: window_size.clamp(1, URLS_PER_REQUEST),
            renew_margin,
        }
    }

    fn get_fresh(&self, hash: &str, now: Instant) -> Option<String> {
        self.entries
            .get(hash)
            .filter(|entry| now < entry.renew_at)
            .map(|entry| entry.url.clone())
    }

    fn invalidate(&mut self, hash: &str) {
        self.entries.remove(hash);
    }

    fn insert_batch(&mut self, batch: SignedBatch, now: Instant) {
        let usable = if batch.ttl > self.renew_margin {
            batch.ttl - self.renew_margin
        } else if !batch.ttl.is_zero() {
            (batch.ttl / 2).max(Duration::from_nanos(1))
        } else {
            Duration::ZERO
        };
        let renew_at = now + usable;
        for (hash, url) in batch.urls {
            self.entries.insert(hash, CachedUrl { url, renew_at });
        }
    }
}

type FlightResult = std::result::Result<Arc<Bytes>, String>;

struct FlightEntry {
    rx: watch::Receiver<Option<FlightResult>>,
}

/// Removes an in-flight chunk entry on drop and notifies waiters if the leader
/// exited without delivering a result.
struct FlightGuard {
    map: Arc<Mutex<HashMap<u64, FlightEntry>>>,
    index: u64,
    tx: Option<watch::Sender<Option<FlightResult>>>,
}

impl FlightGuard {
    fn finish(mut self, result: FlightResult) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(result));
        }
        self.map.lock().unwrap().remove(&self.index);
    }
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(Err("chunk fetch cancelled".to_string())));
        }
        self.map.lock().unwrap().remove(&self.index);
    }
}

/// Runtime counters for observability and deterministic unit tests.
#[derive(Debug, Default)]
pub(super) struct CacheStats {
    pub disk_hits: AtomicU64,
    pub s3_fetches: AtomicU64,
    pub bytestream_fallbacks: AtomicU64,
    pub disk_full_skips: AtomicU64,
    pub sign_calls: AtomicU64,
}

/// Progress of the dump-extents hydration phase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum DumpState {
    Hydrating,
    Ready,
    Failed(String),
    Cancelled,
}

enum PhaseOutcome {
    Completed { last_error: Option<String> },
    Cancelled,
}

/// Read-only lazy block image backed by a sparse file + chunk bitmap.
pub(super) struct LazyImage<F: ChunkFetcher, S: SpaceGuard> {
    manifest: ImageManifest,
    chunks: HashMap<u64, ImageChunk>,
    dump_chunks: Vec<u64>,
    hydration_order: Vec<u64>,
    dir: PathBuf,
    backing_path: PathBuf,
    bitmap_path: PathBuf,
    backing: File,
    bitmap: Mutex<ChunkBitmap>,
    in_flight: Arc<Mutex<HashMap<u64, FlightEntry>>>,
    urls: AsyncMutex<UrlWindow>,
    fetcher: Arc<F>,
    space: Arc<S>,
    config: CacheConfig,
    dump_state_tx: watch::Sender<DumpState>,
    dump_state_rx: watch::Receiver<DumpState>,
    metrics: Arc<NbdMetrics>,
    pub(super) stats: CacheStats,
}

impl<F: ChunkFetcher, S: SpaceGuard> LazyImage<F, S> {
    /// Opens or initializes the sparse cache and bitmap for `manifest` under `dir`.
    #[cfg(test)]
    pub(super) fn open(
        dir: &Path,
        stem: &str,
        manifest: ImageManifest,
        fetcher: Arc<F>,
        space: Arc<S>,
        config: CacheConfig,
    ) -> Result<Self> {
        Self::open_with_metrics(
            dir,
            stem,
            manifest,
            fetcher,
            space,
            config,
            Arc::new(NbdMetrics::new()),
        )
    }

    /// Opens or initializes the sparse cache and bitmap for `manifest` under `dir`,
    /// publishing chunk metrics to `metrics`.
    pub(super) fn open_with_metrics(
        dir: &Path,
        stem: &str,
        manifest: ImageManifest,
        fetcher: Arc<F>,
        space: Arc<S>,
        config: CacheConfig,
        metrics: Arc<NbdMetrics>,
    ) -> Result<Self> {
        check_manifest_layout(&manifest, None)?;
        std::fs::create_dir_all(dir)?;
        let backing_path = dir.join(format!("{stem}.img"));
        let bitmap_path = dir.join(format!("{stem}.bitmap"));
        let tag = manifest_tag(&manifest);
        let (backing, bitmap) = ChunkBitmap::open_or_create(
            &bitmap_path,
            &backing_path,
            manifest.size,
            manifest.chunk_bytes,
            tag,
        )?;
        let chunks: HashMap<u64, ImageChunk> = manifest
            .chunks
            .iter()
            .cloned()
            .map(|chunk| (chunk.index, chunk))
            .collect();
        let dump_chunks = dump_chunk_indexes(&manifest, &chunks);
        let dump_set: HashSet<u64> = dump_chunks.iter().copied().collect();
        let mut hydration_order = dump_chunks.clone();
        let mut rest: Vec<u64> = chunks
            .keys()
            .copied()
            .filter(|idx| !dump_set.contains(idx))
            .collect();
        rest.sort_unstable();
        hydration_order.extend(rest);

        let initial_dump_state = if dump_chunks.iter().all(|&idx| bitmap.is_present(idx)) {
            DumpState::Ready
        } else {
            DumpState::Hydrating
        };
        let (dump_state_tx, dump_state_rx) = watch::channel(initial_dump_state);

        Ok(Self {
            manifest,
            chunks,
            dump_chunks,
            hydration_order,
            dir: dir.to_path_buf(),
            backing_path,
            bitmap_path,
            backing,
            bitmap: Mutex::new(bitmap),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            urls: AsyncMutex::new(UrlWindow::new(config.url_window, config.url_renew_margin)),
            fetcher,
            space,
            config,
            dump_state_tx,
            dump_state_rx,
            metrics,
            stats: CacheStats::default(),
        })
    }

    pub(super) fn manifest(&self) -> &ImageManifest {
        &self.manifest
    }

    pub(super) fn backing_path(&self) -> &Path {
        &self.backing_path
    }

    pub(super) fn bitmap_path(&self) -> &Path {
        &self.bitmap_path
    }

    pub(super) fn dump_ready(&self) -> bool {
        matches!(*self.dump_state_rx.borrow(), DumpState::Ready)
    }

    pub(super) fn subscribe_dump_state(&self) -> watch::Receiver<DumpState> {
        self.dump_state_rx.clone()
    }

    pub(super) fn mark_dump_cancelled(&self) {
        self.dump_state_tx.send_if_modified(|state| {
            if matches!(state, DumpState::Hydrating) {
                *state = DumpState::Cancelled;
                true
            } else {
                false
            }
        });
    }

    pub(super) fn hydrated_chunks(&self) -> (u64, u64) {
        let bmp = self.bitmap.lock().unwrap();
        (
            bmp.hydrated_count(&self.hydration_order),
            self.hydration_order.len() as u64,
        )
    }

    fn chunk_len(&self, index: u64) -> usize {
        let offset = index * self.manifest.chunk_bytes;
        self.manifest
            .chunk_bytes
            .min(self.manifest.size.saturating_sub(offset)) as usize
    }

    fn is_cached(&self, index: u64) -> bool {
        self.bitmap.lock().unwrap().is_present(index)
    }

    /// Reads an arbitrary byte range `[offset, offset + len)` across one or more
    /// chunks, serving cached chunks from disk, zero chunks directly and missing
    /// chunks through singleflight.
    pub(super) async fn read_range(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        let end = offset
            .checked_add(len as u64)
            .context("read range overflow")?;
        if end > self.manifest.size {
            bail!("read past end of image");
        }
        let mut out = vec![0u8; len];
        if len == 0 {
            return Ok(out);
        }
        let chunk_bytes = self.manifest.chunk_bytes;
        let mut cursor = offset;
        let mut written = 0usize;
        while written < len {
            let index = cursor / chunk_bytes;
            let in_chunk = (cursor % chunk_bytes) as usize;
            let take = (chunk_bytes as usize - in_chunk).min(len - written);
            if !self.chunks.contains_key(&index) {
                self.metrics.record_zero();
                cursor += take as u64;
                written += take;
                continue;
            }
            if self.is_cached(index) {
                let started = Instant::now();
                self.stats.disk_hits.fetch_add(1, Ordering::Relaxed);
                self.backing
                    .read_exact_at(&mut out[written..written + take], cursor)
                    .with_context(|| format!("reading cached chunk {index}"))?;
                self.metrics.record_hit(started.elapsed());
            } else {
                let started = Instant::now();
                let data = self.fetch_singleflight(index).await?;
                if in_chunk + take > data.len() {
                    bail!("decompressed chunk {index} shorter than expected");
                }
                out[written..written + take].copy_from_slice(&data[in_chunk..in_chunk + take]);
                self.metrics.record_miss(started.elapsed());
            }
            cursor += take as u64;
            written += take;
        }
        Ok(out)
    }

    /// Hydrates a single chunk through singleflight. Returns `Ok(false)` when
    /// disk space is below `min_free` (either before fetching or when writing
    /// the chunk to disk) so background hydration pauses and retries later.
    async fn hydrate_chunk(&self, index: u64) -> Result<bool> {
        if !self.chunks.contains_key(&index) || self.is_cached(index) {
            return Ok(true);
        }
        let has_space = self
            .space
            .ensure_space(&self.dir, &self.manifest.name, self.config.min_free)
            .await?;
        if !has_space {
            self.stats.disk_full_skips.fetch_add(1, Ordering::Relaxed);
            self.metrics.record_disk_full_skip();
            return Ok(false);
        }
        let _ = self.fetch_singleflight(index).await?;
        Ok(self.is_cached(index))
    }

    async fn fetch_singleflight(&self, index: u64) -> Result<Arc<Bytes>> {
        let mut maybe_waiter = None;
        let mut maybe_guard = None;
        {
            let mut map = self.in_flight.lock().unwrap();
            if let Some(entry) = map.get(&index) {
                maybe_waiter = Some(entry.rx.clone());
            } else {
                let (tx, rx) = watch::channel(None);
                map.insert(index, FlightEntry { rx });
                maybe_guard = Some(FlightGuard {
                    map: self.in_flight.clone(),
                    index,
                    tx: Some(tx),
                });
            }
        }
        if let Some(mut rx) = maybe_waiter {
            let result = rx
                .wait_for(|val| val.is_some())
                .await
                .map_err(|_| anyhow::anyhow!("in-flight chunk {index} sender dropped"))?
                .clone()
                .unwrap();
            return result.map_err(anyhow::Error::msg);
        }

        let guard = maybe_guard.unwrap();
        let outcome = self.load_and_cache_chunk(index).await;
        match outcome {
            Ok(bytes) => {
                guard.finish(Ok(bytes.clone()));
                Ok(bytes)
            }
            Err(err) => {
                let msg = format!("{err:#}");
                guard.finish(Err(msg));
                Err(err)
            }
        }
    }

    async fn load_and_cache_chunk(&self, index: u64) -> Result<Arc<Bytes>> {
        let expected_len = self.chunk_len(index);
        if self.is_cached(index) {
            let mut buf = vec![0u8; expected_len];
            self.backing
                .read_exact_at(&mut buf, index * self.manifest.chunk_bytes)?;
            return Ok(Arc::new(Bytes::from(buf)));
        }
        let Some(chunk) = self.chunks.get(&index) else {
            return Ok(Arc::new(Bytes::from(vec![0u8; expected_len])));
        };
        let compressed = self.download_verified_chunk(chunk).await?;
        let chunk_bytes = self.manifest.chunk_bytes as usize;
        let raw = tokio::task::spawn_blocking(move || {
            zstd::bulk::decompress(&compressed, chunk_bytes).context("decompressing chunk")
        })
        .await??;
        if raw.len() != expected_len {
            bail!(
                "chunk {index} decompressed to {} bytes, expected {expected_len}",
                raw.len()
            );
        }
        let has_space = self
            .space
            .ensure_space(&self.dir, &self.manifest.name, self.config.min_free)
            .await
            .unwrap_or(false);
        if has_space {
            let offset = index * self.manifest.chunk_bytes;
            let file = self.backing.try_clone()?;
            let to_write = raw.clone();
            tokio::task::spawn_blocking(move || write_chunk(&file, offset, &to_write)).await??;
            self.bitmap.lock().unwrap().mark_present(index)?;
            self.maybe_mark_dump_ready();
        } else {
            self.stats.disk_full_skips.fetch_add(1, Ordering::Relaxed);
            self.metrics.record_disk_full_skip();
        }
        Ok(Arc::new(Bytes::from(raw)))
    }

    fn maybe_mark_dump_ready(&self) {
        if self.dump_ready() {
            return;
        }
        let ready = {
            let bmp = self.bitmap.lock().unwrap();
            self.dump_chunks.iter().all(|&idx| bmp.is_present(idx))
        };
        if ready {
            let _ = self.dump_state_tx.send(DumpState::Ready);
        }
    }

    async fn signed_url_for(&self, chunk: &ImageChunk, force_refresh: bool) -> Option<String> {
        let mut urls = self.urls.lock().await;
        let now = Instant::now();
        if force_refresh {
            urls.invalidate(&chunk.hash);
        } else if let Some(url) = urls.get_fresh(&chunk.hash, now) {
            return Some(url);
        }

        let mut window = Vec::with_capacity(urls.window_size);
        let mut seen = HashSet::new();
        window.push(chunk.clone());
        seen.insert(chunk.hash.clone());
        {
            let bmp = self.bitmap.lock().unwrap();
            for &idx in &self.hydration_order {
                if window.len() >= urls.window_size {
                    break;
                }
                if bmp.is_present(idx) {
                    continue;
                }
                if let Some(candidate) = self.chunks.get(&idx) {
                    if urls.get_fresh(&candidate.hash, now).is_some() {
                        continue;
                    }
                    if seen.insert(candidate.hash.clone()) {
                        window.push(candidate.clone());
                    }
                }
            }
        }
        self.stats.sign_calls.fetch_add(1, Ordering::Relaxed);
        match tokio::time::timeout(self.config.attempt_timeout, self.fetcher.sign_urls(&window))
            .await
        {
            Ok(Ok(batch)) => {
                let signed_at = Instant::now();
                urls.insert_batch(batch, signed_at);
                urls.get_fresh(&chunk.hash, signed_at)
            }
            Ok(Err(e)) => {
                eprintln!("nbd: signing window failed, falling back to ByteStream: {e:#}");
                None
            }
            Err(_) => {
                eprintln!("nbd: signing window timed out, falling back to ByteStream");
                None
            }
        }
    }

    async fn download_verified_chunk(&self, chunk: &ImageChunk) -> Result<Bytes> {
        let expected = chunk.blob().digest()?;
        let mut refreshed_after_403 = false;
        let mut force_refresh = false;
        let mut tried_s3 = false;
        let max_attempts = self.config.s3_retry_delays.len() + 1;
        let mut attempt = 0usize;

        while attempt < max_attempts {
            let refresh = std::mem::take(&mut force_refresh);
            let Some(url) = self.signed_url_for(chunk, refresh).await else {
                break;
            };
            tried_s3 = true;
            let fetched =
                tokio::time::timeout(self.config.attempt_timeout, self.fetcher.fetch_url(&url))
                    .await;
            match fetched {
                Ok(Ok(data)) if DigestInfo::from_bytes(&data) == expected => {
                    self.stats.s3_fetches.fetch_add(1, Ordering::Relaxed);
                    self.metrics.record_fetch("s3", true);
                    return Ok(data);
                }
                Ok(Ok(_)) => {
                    eprintln!("nbd: chunk {} digest mismatch from S3", chunk.hash);
                }
                Ok(Err(FetchError::Expired(msg))) => {
                    eprintln!("nbd: signed URL expired for {}: {msg}", chunk.hash);
                    if !refreshed_after_403 {
                        refreshed_after_403 = true;
                        force_refresh = true;
                        continue;
                    }
                    break;
                }
                Ok(Err(FetchError::Permanent(msg))) => {
                    eprintln!("nbd: permanent S3 error for {}: {msg}", chunk.hash);
                    break;
                }
                Ok(Err(FetchError::Transient(msg))) => {
                    eprintln!(
                        "nbd: S3 attempt {} failed for {}: {msg}",
                        attempt + 1,
                        chunk.hash
                    );
                }
                Err(_) => {
                    eprintln!(
                        "nbd: S3 attempt {} timed out for {}",
                        attempt + 1,
                        chunk.hash
                    );
                }
            }
            if let Some(delay) = self.config.s3_retry_delays.get(attempt) {
                if !delay.is_zero() {
                    tokio::time::sleep(*delay).await;
                }
            }
            attempt += 1;
        }

        if tried_s3 {
            self.metrics.record_fetch("s3", false);
        }
        self.stats
            .bytestream_fallbacks
            .fetch_add(1, Ordering::Relaxed);
        let bs_attempts = self.config.bytestream_retry_delays.len() + 1;
        let mut last_err = anyhow::anyhow!("ByteStream failed for {}", chunk.hash);
        for attempt in 0..bs_attempts {
            match tokio::time::timeout(
                self.config.attempt_timeout,
                self.fetcher.fetch_bytestream(chunk),
            )
            .await
            {
                Ok(Ok(data)) if DigestInfo::from_bytes(&data) == expected => {
                    self.metrics.record_fetch("bytestream", true);
                    return Ok(data);
                }
                Ok(Ok(_)) => {
                    last_err =
                        anyhow::anyhow!("chunk {} digest mismatch from ByteStream", chunk.hash);
                }
                Ok(Err(e)) => {
                    last_err = e;
                }
                Err(_) => {
                    last_err = anyhow::anyhow!("ByteStream timed out for {}", chunk.hash);
                }
            }
            if let Some(delay) = self.config.bytestream_retry_delays.get(attempt) {
                if !delay.is_zero() {
                    tokio::time::sleep(*delay).await;
                }
            }
        }
        self.metrics.record_fetch("bytestream", false);
        Err(last_err)
    }

    /// Background hydration loop: hydrates dump extents first with bounded
    /// concurrency, updates [`DumpState`] to `Ready`, `Failed` or `Cancelled`,
    /// then hydrates the remaining chunks. Pauses when disk space stays below
    /// `min_free` and stops cleanly when `cancel` flips to `true`.
    pub(super) async fn hydrate_background(self: Arc<Self>, mut cancel: watch::Receiver<bool>) {
        let dump_set: HashSet<u64> = self.dump_chunks.iter().copied().collect();
        let remaining: Vec<u64> = self
            .hydration_order
            .iter()
            .copied()
            .filter(|idx| !dump_set.contains(idx))
            .collect();

        match self.hydrate_phase(&self.dump_chunks, &mut cancel).await {
            PhaseOutcome::Completed { last_error } => {
                self.maybe_mark_dump_ready();
                if !self.dump_ready() {
                    let msg = last_error.unwrap_or_else(|| {
                        format!(
                            "dump extents hydration incomplete for {}",
                            self.manifest.name
                        )
                    });
                    self.dump_state_tx.send_if_modified(|state| {
                        if matches!(state, DumpState::Hydrating) {
                            *state = DumpState::Failed(msg);
                            true
                        } else {
                            false
                        }
                    });
                }
            }
            PhaseOutcome::Cancelled => {
                self.mark_dump_cancelled();
                return;
            }
        }
        let _ = self.hydrate_phase(&remaining, &mut cancel).await;
    }

    async fn hydrate_phase(
        self: &Arc<Self>,
        indexes: &[u64],
        cancel: &mut watch::Receiver<bool>,
    ) -> PhaseOutcome {
        let concurrency = self.config.hydrate_concurrency.max(1);
        let mut cursor = 0usize;
        let mut active = FuturesUnordered::new();
        let mut last_error: Option<String> = None;

        while cursor < indexes.len() || !active.is_empty() {
            if *cancel.borrow() {
                return PhaseOutcome::Cancelled;
            }
            let mut paused_for_space = false;
            while cursor < indexes.len() && active.len() < concurrency {
                let idx = indexes[cursor];
                if self.is_cached(idx) {
                    cursor += 1;
                    continue;
                }
                match self
                    .space
                    .ensure_space(&self.dir, &self.manifest.name, self.config.min_free)
                    .await
                {
                    Ok(true) => {
                        let image = self.clone();
                        cursor += 1;
                        active.push(async move {
                            let res = image.hydrate_chunk(idx).await;
                            (idx, res)
                        });
                    }
                    Ok(false) => {
                        self.stats.disk_full_skips.fetch_add(1, Ordering::Relaxed);
                        self.metrics.record_disk_full_skip();
                        paused_for_space = true;
                        break;
                    }
                    Err(e) => {
                        eprintln!("nbd: disk space check failed: {e:#}");
                        paused_for_space = true;
                        break;
                    }
                }
            }

            if paused_for_space && active.is_empty() {
                tokio::select! {
                    _ = cancel.changed() => {
                        if *cancel.borrow() {
                            return PhaseOutcome::Cancelled;
                        }
                    }
                    _ = tokio::time::sleep(self.config.disk_full_pause) => {}
                }
                continue;
            }

            if active.is_empty() {
                break;
            }

            tokio::select! {
                _ = cancel.changed() => {
                    if *cancel.borrow() {
                        return PhaseOutcome::Cancelled;
                    }
                }
                Some((idx, res)) = active.next() => {
                    match res {
                        Ok(true) => {}
                        Ok(false) => {
                            cursor = cursor.min(indexes.iter().position(|&i| i == idx).unwrap_or(cursor));
                            tokio::select! {
                                _ = cancel.changed() => {
                                    if *cancel.borrow() {
                                        return PhaseOutcome::Cancelled;
                                    }
                                }
                                _ = tokio::time::sleep(self.config.disk_full_pause) => {}
                            }
                        }
                        Err(e) => {
                            let msg = format!("chunk {idx} failed: {e:#}");
                            eprintln!("nbd: background hydration of {msg}");
                            last_error = Some(msg);
                        }
                    }
                }
            }
        }
        PhaseOutcome::Completed { last_error }
    }
}

impl<F: ChunkFetcher, S: SpaceGuard> BlockReader for LazyImage<F, S> {
    fn size(&self) -> u64 {
        self.manifest.size
    }

    fn read_at(
        &self,
        offset: u64,
        len: usize,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<Vec<u8>, u32>> + Send + '_>> {
        Box::pin(async move {
            self.read_range(offset, len).await.map_err(|e| {
                self.metrics.record_eio();
                eprintln!(
                    "nbd: read {}+{} on {} failed: {e:#}",
                    offset, len, self.manifest.name
                );
                NBD_EIO
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbe_core::warm_protocol::IMAGE_MANIFEST_VERSION;
    use std::sync::atomic::AtomicUsize;

    struct FakeSpace {
        free: AtomicU64,
        evicted: AtomicUsize,
        free_after_evict: Option<u64>,
    }

    impl FakeSpace {
        fn plenty() -> Arc<Self> {
            Arc::new(Self {
                free: AtomicU64::new(1 << 40),
                evicted: AtomicUsize::new(0),
                free_after_evict: None,
            })
        }
    }

    impl SpaceGuard for FakeSpace {
        fn free_bytes(&self, _dir: &Path) -> Result<u64> {
            Ok(self.free.load(Ordering::SeqCst))
        }

        fn ensure_space<'a>(
            &'a self,
            _dir: &'a Path,
            _exclude_image: &'a str,
            min_free: u64,
        ) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>> {
            Box::pin(async move {
                if self.free.load(Ordering::SeqCst) >= min_free {
                    return Ok(true);
                }
                self.evicted.fetch_add(1, Ordering::SeqCst);
                if let Some(after) = self.free_after_evict {
                    self.free.store(after, Ordering::SeqCst);
                }
                Ok(self.free.load(Ordering::SeqCst) >= min_free)
            })
        }
    }

    enum S3Behavior {
        Ok,
        FailNTimes(usize),
        AlwaysTimeout,
        AlwaysFail,
        ExpiredOnce,
        Corrupt,
    }

    struct FakeFetcher {
        blobs: HashMap<String, Bytes>,
        s3_behavior: Mutex<S3Behavior>,
        bytestream_fail: AtomicUsize,
        s3_calls: AtomicUsize,
        bytestream_calls: AtomicUsize,
        signed_batches: Mutex<Vec<Vec<String>>>,
        url_ttl: Duration,
        delay: Duration,
        order_log: Mutex<Vec<String>>,
    }

    impl FakeFetcher {
        fn new(blobs: HashMap<String, Bytes>, behavior: S3Behavior) -> Arc<Self> {
            Arc::new(Self {
                blobs,
                s3_behavior: Mutex::new(behavior),
                bytestream_fail: AtomicUsize::new(0),
                s3_calls: AtomicUsize::new(0),
                bytestream_calls: AtomicUsize::new(0),
                signed_batches: Mutex::new(Vec::new()),
                url_ttl: Duration::from_secs(900),
                delay: Duration::ZERO,
                order_log: Mutex::new(Vec::new()),
            })
        }
    }

    impl ChunkFetcher for FakeFetcher {
        fn sign_urls<'a>(
            &'a self,
            chunks: &'a [ImageChunk],
        ) -> Pin<Box<dyn Future<Output = Result<SignedBatch>> + Send + 'a>> {
            Box::pin(async move {
                let hashes: Vec<String> = chunks.iter().map(|c| c.hash.clone()).collect();
                self.signed_batches.lock().unwrap().push(hashes.clone());
                let urls = hashes
                    .into_iter()
                    .map(|hash| (hash.clone(), format!("s3://{hash}")))
                    .collect();
                Ok(SignedBatch {
                    urls,
                    ttl: self.url_ttl,
                })
            })
        }

        fn fetch_url<'a>(
            &'a self,
            url: &'a str,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<Bytes, FetchError>> + Send + 'a>>
        {
            Box::pin(async move {
                self.s3_calls.fetch_add(1, Ordering::SeqCst);
                let hash = url.strip_prefix("s3://").unwrap().to_string();
                self.order_log.lock().unwrap().push(hash.clone());
                if !self.delay.is_zero() {
                    tokio::time::sleep(self.delay).await;
                }
                let action = {
                    let mut behavior = self.s3_behavior.lock().unwrap();
                    match &mut *behavior {
                        S3Behavior::Ok => 0,
                        S3Behavior::FailNTimes(n) if *n > 0 => {
                            *n -= 1;
                            1
                        }
                        S3Behavior::FailNTimes(_) => 0,
                        S3Behavior::AlwaysTimeout => 2,
                        S3Behavior::AlwaysFail => 1,
                        S3Behavior::ExpiredOnce => {
                            *behavior = S3Behavior::Ok;
                            3
                        }
                        S3Behavior::Corrupt => 4,
                    }
                };
                match action {
                    0 => Ok(self.blobs.get(&hash).unwrap().clone()),
                    1 => Err(FetchError::Transient("503 Service Unavailable".to_string())),
                    2 => {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        Ok(self.blobs.get(&hash).unwrap().clone())
                    }
                    3 => Err(FetchError::Expired("403".to_string())),
                    _ => Ok(Bytes::from_static(b"corrupt-bytes")),
                }
            })
        }

        fn fetch_bytestream<'a>(
            &'a self,
            chunk: &'a ImageChunk,
        ) -> Pin<Box<dyn Future<Output = Result<Bytes>> + Send + 'a>> {
            Box::pin(async move {
                self.bytestream_calls.fetch_add(1, Ordering::SeqCst);
                if self.bytestream_fail.load(Ordering::SeqCst) > 0 {
                    bail!("ByteStream unavailable");
                }
                Ok(self.blobs.get(&chunk.hash).unwrap().clone())
            })
        }
    }

    fn make_manifest(
        chunk_bytes: u64,
        chunk_contents: &[(u64, u8)],
        dump_extents: Option<&str>,
    ) -> (ImageManifest, HashMap<String, Bytes>) {
        let mut blobs = HashMap::new();
        let mut chunks = Vec::new();
        let mut max_index = 0u64;
        for &(index, byte) in chunk_contents {
            max_index = max_index.max(index);
            let raw = vec![byte; chunk_bytes as usize];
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
        if let Some(extents) = dump_extents {
            metadata.insert("dump_extents".to_string(), extents.to_string());
        }
        let manifest = ImageManifest {
            version: IMAGE_MANIFEST_VERSION,
            name: "warm/test/1".to_string(),
            created_at: "2026-12-08T00:00:00Z".to_string(),
            size: (max_index + 2) * chunk_bytes,
            chunk_bytes,
            chunks,
            metadata,
        };
        (manifest, blobs)
    }

    fn fast_config() -> CacheConfig {
        CacheConfig {
            url_window: 3,
            url_renew_margin: Duration::from_millis(20),
            s3_retry_delays: vec![Duration::ZERO, Duration::ZERO],
            bytestream_retry_delays: vec![Duration::ZERO],
            attempt_timeout: Duration::from_millis(50),
            hydrate_concurrency: 2,
            min_free: 1024,
            disk_full_pause: Duration::from_millis(10),
        }
    }

    #[tokio::test]
    async fn singleflight_deduplicates_concurrent_reads_and_handles_zero_chunks() {
        let chunk_bytes = 4096u64;
        let (manifest, blobs) = make_manifest(chunk_bytes, &[(0, 0x11), (2, 0x22)], None);
        let fetcher = FakeFetcher::new(blobs, S3Behavior::Ok);
        let fetcher = Arc::new(FakeFetcher {
            delay: Duration::from_millis(25),
            ..Arc::try_unwrap(fetcher).ok().unwrap()
        });
        let dir = tempfile::TempDir::new().unwrap();
        let image = Arc::new(
            LazyImage::open(
                dir.path(),
                "test",
                manifest,
                fetcher.clone(),
                FakeSpace::plenty(),
                fast_config(),
            )
            .unwrap(),
        );

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let img = image.clone();
            tasks.push(tokio::spawn(async move {
                img.read_range(0, 3 * chunk_bytes as usize).await.unwrap()
            }));
        }
        for task in tasks {
            let data = task.await.unwrap();
            assert_eq!(&data[..4096], &[0x11; 4096]);
            assert_eq!(&data[4096..8192], &[0x00; 4096]);
            assert_eq!(&data[8192..12288], &[0x22; 4096]);
        }
        assert_eq!(fetcher.s3_calls.load(Ordering::SeqCst), 2);

        let cached = image.read_range(100, 200).await.unwrap();
        assert_eq!(cached, vec![0x11; 200]);
        assert_eq!(fetcher.s3_calls.load(Ordering::SeqCst), 2);
        assert!(image.stats.disk_hits.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test]
    async fn retries_s3_falls_back_to_bytestream_and_returns_eio_only_when_both_fail() {
        let chunk_bytes = 8192u64;
        let (manifest, blobs) = make_manifest(chunk_bytes, &[(0, 0x5a)], None);
        let dir = tempfile::TempDir::new().unwrap();

        let flaky = FakeFetcher::new(blobs.clone(), S3Behavior::FailNTimes(2));
        let img = LazyImage::open(
            dir.path(),
            "flaky",
            manifest.clone(),
            flaky.clone(),
            FakeSpace::plenty(),
            fast_config(),
        )
        .unwrap();
        let data = img.read_range(0, 8192).await.unwrap();
        assert_eq!(data, vec![0x5a; 8192]);
        assert_eq!(flaky.s3_calls.load(Ordering::SeqCst), 3);
        assert_eq!(flaky.bytestream_calls.load(Ordering::SeqCst), 0);

        let timeout_fetcher = FakeFetcher::new(blobs.clone(), S3Behavior::AlwaysTimeout);
        let img_to = LazyImage::open(
            dir.path(),
            "timeout",
            manifest.clone(),
            timeout_fetcher.clone(),
            FakeSpace::plenty(),
            fast_config(),
        )
        .unwrap();
        let data = img_to.read_range(0, 8192).await.unwrap();
        assert_eq!(data, vec![0x5a; 8192]);
        assert_eq!(timeout_fetcher.bytestream_calls.load(Ordering::SeqCst), 1);

        let corrupt_fetcher = FakeFetcher::new(blobs.clone(), S3Behavior::Corrupt);
        let img_bad = LazyImage::open(
            dir.path(),
            "corrupt",
            manifest.clone(),
            corrupt_fetcher.clone(),
            FakeSpace::plenty(),
            fast_config(),
        )
        .unwrap();
        let data = img_bad.read_range(0, 8192).await.unwrap();
        assert_eq!(data, vec![0x5a; 8192]);
        assert_eq!(corrupt_fetcher.bytestream_calls.load(Ordering::SeqCst), 1);

        let both_fail = FakeFetcher::new(blobs, S3Behavior::AlwaysFail);
        both_fail.bytestream_fail.store(1, Ordering::SeqCst);
        let img_eio = LazyImage::open(
            dir.path(),
            "eio",
            manifest,
            both_fail.clone(),
            FakeSpace::plenty(),
            fast_config(),
        )
        .unwrap();
        let err = img_eio.read_at(0, 4096).await.unwrap_err();
        assert_eq!(err, NBD_EIO);
        assert_eq!(both_fail.s3_calls.load(Ordering::SeqCst), 3);
        assert_eq!(both_fail.bytestream_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn signs_only_bounded_windows_and_renews_expired_urls() {
        let chunk_bytes = 4096u64;
        let items: Vec<(u64, u8)> = (0..10u64).map(|i| (i, (i + 1) as u8)).collect();
        let (manifest, blobs) = make_manifest(chunk_bytes, &items, None);
        let fetcher = FakeFetcher::new(blobs, S3Behavior::ExpiredOnce);
        let fetcher = Arc::new(FakeFetcher {
            url_ttl: Duration::from_millis(60),
            ..Arc::try_unwrap(fetcher).ok().unwrap()
        });
        let dir = tempfile::TempDir::new().unwrap();
        let mut cfg = fast_config();
        cfg.url_window = 3;
        cfg.url_renew_margin = Duration::from_millis(20);
        let img = LazyImage::open(
            dir.path(),
            "win",
            manifest,
            fetcher.clone(),
            FakeSpace::plenty(),
            cfg,
        )
        .unwrap();

        let d0 = img.read_range(0, 4096).await.unwrap();
        assert_eq!(d0, vec![1; 4096]);
        let batches = fetcher.signed_batches.lock().unwrap().clone();
        assert!(batches.iter().all(|b| b.len() <= 3));
        assert_eq!(batches.len(), 2);

        tokio::time::sleep(Duration::from_millis(55)).await;
        let d1 = img.read_range(4096, 4096).await.unwrap();
        assert_eq!(d1, vec![2; 4096]);
        let batches_after = fetcher.signed_batches.lock().unwrap().clone();
        assert!(batches_after.len() >= 3);
        assert!(batches_after.iter().all(|b| b.len() <= 3));
    }

    #[tokio::test]
    async fn background_hydration_prioritizes_dump_extents_and_pauses_when_disk_full() {
        let chunk_bytes = 4096u64;
        let items: Vec<(u64, u8)> = (0..6u64).map(|i| (i, (i + 10) as u8)).collect();
        let (manifest, blobs) =
            make_manifest(chunk_bytes, &items, Some(r#"{"pages-1.img":[[4,5]]}"#));
        let dump_hashes: HashSet<String> = manifest
            .chunks
            .iter()
            .filter(|c| c.index == 4 || c.index == 5)
            .map(|c| c.hash.clone())
            .collect();
        let fetcher = FakeFetcher::new(blobs, S3Behavior::Ok);
        let space = Arc::new(FakeSpace {
            free: AtomicU64::new(0),
            evicted: AtomicUsize::new(0),
            free_after_evict: None,
        });
        let dir = tempfile::TempDir::new().unwrap();
        let mut cfg = fast_config();
        cfg.hydrate_concurrency = 1;
        let img = Arc::new(
            LazyImage::open(
                dir.path(),
                "prio",
                manifest,
                fetcher.clone(),
                space.clone(),
                cfg,
            )
            .unwrap(),
        );

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let hydrator = tokio::spawn(img.clone().hydrate_background(cancel_rx));

        tokio::time::sleep(Duration::from_millis(35)).await;
        assert_eq!(img.hydrated_chunks().0, 0);
        assert!(space.evicted.load(Ordering::SeqCst) >= 1);
        assert!(!img.dump_ready());

        let on_demand = img.read_range(0, 4096).await.unwrap();
        assert_eq!(on_demand, vec![10; 4096]);
        assert_eq!(img.hydrated_chunks().0, 0);

        space.free.store(1 << 30, Ordering::SeqCst);
        let mut ready_rx = img.subscribe_dump_state();
        tokio::time::timeout(
            Duration::from_secs(2),
            ready_rx.wait_for(|state| matches!(state, DumpState::Ready)),
        )
        .await
        .unwrap()
        .unwrap();
        hydrator.await.unwrap();
        let _ = cancel_tx.send(true);
        assert_eq!(img.hydrated_chunks(), (6, 6));

        let log = fetcher.order_log.lock().unwrap().clone();
        assert!(dump_hashes.contains(&log[1]));
        assert!(dump_hashes.contains(&log[2]));
    }

    #[test]
    fn bitmap_mark_present_does_not_poison_memory_on_write_error() {
        let dir = tempfile::TempDir::new().unwrap();
        let backing_path = dir.path().join("ro.img");
        let bitmap_path = dir.path().join("ro.bitmap");
        let (_, _) =
            ChunkBitmap::open_or_create(&bitmap_path, &backing_path, 8192, 4096, [0x42; 16])
                .unwrap();

        let ro_file = OpenOptions::new().read(true).open(&bitmap_path).unwrap();
        let mut bitmap = ChunkBitmap {
            file: ro_file,
            bits: vec![0u8; 1],
            total_chunks: 2,
        };
        assert!(bitmap.mark_present(0).is_err());
        assert!(!bitmap.is_present(0));
    }

    #[tokio::test]
    async fn short_url_ttl_not_exceeding_renew_margin_still_uses_s3() {
        let chunk_bytes = 4096u64;
        let (manifest, blobs) = make_manifest(chunk_bytes, &[(0, 0x33)], None);
        let fetcher = FakeFetcher::new(blobs, S3Behavior::Ok);
        let fetcher = Arc::new(FakeFetcher {
            url_ttl: Duration::from_millis(50),
            ..Arc::try_unwrap(fetcher).ok().unwrap()
        });
        let dir = tempfile::TempDir::new().unwrap();
        let mut cfg = fast_config();
        cfg.url_renew_margin = Duration::from_millis(200);
        let img = LazyImage::open(
            dir.path(),
            "short-ttl",
            manifest,
            fetcher.clone(),
            FakeSpace::plenty(),
            cfg,
        )
        .unwrap();

        let data = img.read_range(0, 4096).await.unwrap();
        assert_eq!(data, vec![0x33; 4096]);
        assert_eq!(fetcher.s3_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fetcher.bytestream_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn on_demand_read_joining_hydrator_singleflight_survives_disk_full() {
        let chunk_bytes = 4096u64;
        let (manifest, blobs) = make_manifest(chunk_bytes, &[(0, 0x77)], None);
        let fetcher = FakeFetcher::new(blobs, S3Behavior::Ok);
        let fetcher = Arc::new(FakeFetcher {
            delay: Duration::from_millis(60),
            ..Arc::try_unwrap(fetcher).ok().unwrap()
        });
        let space = FakeSpace::plenty();
        let dir = tempfile::TempDir::new().unwrap();
        let mut cfg = fast_config();
        cfg.attempt_timeout = Duration::from_secs(2);
        let img = Arc::new(
            LazyImage::open(
                dir.path(),
                "sf-full",
                manifest,
                fetcher.clone(),
                space.clone(),
                cfg,
            )
            .unwrap(),
        );

        let hydrate_img = img.clone();
        let hydrate_task = tokio::spawn(async move { hydrate_img.hydrate_chunk(0).await });

        for _ in 0..50 {
            if fetcher.s3_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(fetcher.s3_calls.load(Ordering::SeqCst), 1);

        space.free.store(0, Ordering::SeqCst);
        let on_demand = img.read_range(0, 4096).await.unwrap();
        let hydrated = hydrate_task.await.unwrap().unwrap();

        assert_eq!(on_demand, vec![0x77; 4096]);
        assert!(!hydrated);
        assert!(!img.is_cached(0));
        assert_eq!(fetcher.s3_calls.load(Ordering::SeqCst), 1);
        assert!(img.stats.disk_full_skips.load(Ordering::SeqCst) >= 1);

        space.free.store(1 << 30, Ordering::SeqCst);
        assert!(img.hydrate_chunk(0).await.unwrap());
        assert!(img.is_cached(0));
    }

    #[tokio::test]
    async fn dump_state_reaches_terminal_failed_and_cancelled_states() {
        let chunk_bytes = 4096u64;
        let (manifest, blobs) =
            make_manifest(chunk_bytes, &[(0, 0x11)], Some(r#"{"pages.img":[[0,0]]}"#));
        let dir = tempfile::TempDir::new().unwrap();

        let failing_fetcher = FakeFetcher::new(blobs.clone(), S3Behavior::AlwaysFail);
        failing_fetcher.bytestream_fail.store(1, Ordering::SeqCst);
        let failing_img = Arc::new(
            LazyImage::open(
                dir.path(),
                "dump-fail",
                manifest.clone(),
                failing_fetcher,
                FakeSpace::plenty(),
                fast_config(),
            )
            .unwrap(),
        );
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let hydrator = tokio::spawn(failing_img.clone().hydrate_background(cancel_rx));
        let mut dump_rx = failing_img.subscribe_dump_state();
        let state = tokio::time::timeout(
            Duration::from_secs(2),
            dump_rx.wait_for(|s| !matches!(s, DumpState::Hydrating)),
        )
        .await
        .unwrap()
        .unwrap()
        .clone();
        hydrator.await.unwrap();
        assert!(matches!(state, DumpState::Failed(_)));

        let stalled_space = Arc::new(FakeSpace {
            free: AtomicU64::new(0),
            evicted: AtomicUsize::new(0),
            free_after_evict: None,
        });
        let cancel_img = Arc::new(
            LazyImage::open(
                dir.path(),
                "dump-cancel",
                manifest,
                FakeFetcher::new(blobs, S3Behavior::Ok),
                stalled_space,
                fast_config(),
            )
            .unwrap(),
        );
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let hydrator = tokio::spawn(cancel_img.clone().hydrate_background(cancel_rx));
        tokio::time::sleep(Duration::from_millis(25)).await;
        let _ = cancel_tx.send(true);
        let mut cancel_dump_rx = cancel_img.subscribe_dump_state();
        let state = tokio::time::timeout(
            Duration::from_secs(2),
            cancel_dump_rx.wait_for(|s| !matches!(s, DumpState::Hydrating)),
        )
        .await
        .unwrap()
        .unwrap()
        .clone();
        hydrator.await.unwrap();
        assert_eq!(state, DumpState::Cancelled);
    }

    #[tokio::test]
    async fn persists_bitmap_across_reopen_and_handles_partial_tail_chunk() {
        let chunk_bytes = 8192u64;
        let tail_bytes = 4096usize;
        let total_size = 2 * chunk_bytes + tail_bytes as u64;
        let mut blobs = HashMap::new();
        let mut chunks = Vec::new();
        for (index, raw) in [
            (0u64, vec![0xaa; chunk_bytes as usize]),
            (2u64, vec![0xbb; tail_bytes]),
        ] {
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
        let manifest = ImageManifest {
            version: IMAGE_MANIFEST_VERSION,
            name: "warm/tail/1".to_string(),
            created_at: "2026-12-08T00:00:00Z".to_string(),
            size: total_size,
            chunk_bytes,
            chunks,
            metadata: BTreeMap::new(),
        };

        let dir = tempfile::TempDir::new().unwrap();
        let fetcher = FakeFetcher::new(blobs.clone(), S3Behavior::Ok);
        let first = LazyImage::open(
            dir.path(),
            "tail",
            manifest.clone(),
            fetcher.clone(),
            FakeSpace::plenty(),
            fast_config(),
        )
        .unwrap();
        let tail = first
            .read_range(chunk_bytes + 4096, 4096 + tail_bytes)
            .await
            .unwrap();
        assert_eq!(&tail[..4096], &[0u8; 4096]);
        assert_eq!(&tail[4096..], &[0xbb; 4096]);
        assert_eq!(fetcher.s3_calls.load(Ordering::SeqCst), 1);
        drop(first);

        let fetcher2 = FakeFetcher::new(blobs, S3Behavior::AlwaysFail);
        fetcher2.bytestream_fail.store(1, Ordering::SeqCst);
        let reopened = LazyImage::open(
            dir.path(),
            "tail",
            manifest,
            fetcher2.clone(),
            FakeSpace::plenty(),
            fast_config(),
        )
        .unwrap();
        let from_disk = reopened
            .read_range(2 * chunk_bytes, tail_bytes)
            .await
            .unwrap();
        assert_eq!(from_disk, vec![0xbb; tail_bytes]);
        assert_eq!(fetcher2.s3_calls.load(Ordering::SeqCst), 0);
    }
}
