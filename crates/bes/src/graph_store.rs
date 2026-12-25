//! Durable graph snapshot store backed by local PVC cache, optional S3
//! write-through via [`object_store::ObjectStore`], bounded LRU memory cache,
//! and singleflight background reload for leader failover.
//!
//! Disk layout under `<root_dir>` (typically `<cache_dir>/graphs`):
//!
//! ```text
//! <root_dir>/<tenant_dir>/<workspace>/latest.snap.zst
//! <root_dir>/<tenant_dir>/<workspace>/meta.json
//! ```
//!
//! Object store layout under `<prefix>graphs/`:
//!
//! ```text
//! <prefix>graphs/<tenant_dir>/<workspace>/latest.snap.zst
//! <prefix>graphs/<tenant_dir>/<workspace>/meta.json
//! ```
//!
//! The shared namespace uses `_shared` as `<tenant_dir>`, which cannot collide
//! with any valid [`Tenant`] name because valid tenants start with `[a-z0-9]`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::{Notify, Semaphore};
use tracing::{info, warn};

use rbe_core::tenant::Tenant;
use rbe_graph::{
    decode_zstd, sha256_hex, validate_workspace_name, GraphError, GraphIndex, GraphSummary,
    MAX_COMPRESSED_BYTES,
};

/// Default memory budget for cached CSR graph indexes (`256 MiB`).
pub const DEFAULT_MAX_MEMORY_MB: usize = 256;

/// Default maximum number of workspaces stored per tenant.
pub const DEFAULT_MAX_WORKSPACES_PER_TENANT: usize = 32;

/// Default maximum number of concurrent snapshot decode/index builds.
pub const DEFAULT_MAX_CONCURRENT_BUILDS: usize = 2;

/// Directory segment for [`Tenant::shared`]; starts with `_` so it can never
/// collide with any parsed non-shared tenant.
const SHARED_TENANT_DIR: &str = "_shared";
const SNAPSHOT_FILE: &str = "latest.snap.zst";
const META_FILE: &str = "meta.json";

/// Configuration for [`GraphStore`].
#[derive(Debug, Clone)]
pub struct GraphStoreConfig {
    /// Local PVC root directory (`<cache_dir>/graphs`).
    pub root_dir: PathBuf,
    /// Soft cap on total CSR memory kept resident in RAM across all tenants.
    pub max_memory_bytes: usize,
    /// Maximum number of workspaces allowed per tenant.
    pub max_workspaces_per_tenant: usize,
    /// Maximum number of concurrent decode + CSR index builds.
    pub max_concurrent_builds: usize,
}

/// Default memory budget for local-mode CSR graph indexes (`64 MiB`).
pub const LOCAL_MAX_MEMORY_MB: usize = 64;

/// Default maximum number of workspaces stored in local mode.
pub const LOCAL_MAX_WORKSPACES_PER_TENANT: usize = 16;

impl GraphStoreConfig {
    /// Local-mode graph store configuration rooted at `root_dir`, never
    /// reading the process environment.
    pub fn local(root_dir: PathBuf) -> Self {
        Self {
            root_dir,
            max_memory_bytes: LOCAL_MAX_MEMORY_MB.saturating_mul(1024 * 1024),
            max_workspaces_per_tenant: LOCAL_MAX_WORKSPACES_PER_TENANT,
            max_concurrent_builds: DEFAULT_MAX_CONCURRENT_BUILDS,
        }
    }

    /// Builds configuration from `root_dir` and environment variables
    /// `FERRIS_GRAPH_MAX_MEMORY_MB` (default `256`) and
    /// `FERRIS_GRAPH_MAX_WORKSPACES_PER_TENANT` (default `32`).
    pub fn from_env(root_dir: PathBuf) -> Self {
        let max_memory_mb = rbe_core::env::parsed::<usize>("FERRIS_GRAPH_MAX_MEMORY_MB")
            .filter(|&mb| mb > 0)
            .unwrap_or(DEFAULT_MAX_MEMORY_MB);
        let max_workspaces_per_tenant =
            rbe_core::env::parsed::<usize>("FERRIS_GRAPH_MAX_WORKSPACES_PER_TENANT")
                .filter(|&n| n > 0)
                .unwrap_or(DEFAULT_MAX_WORKSPACES_PER_TENANT);
        Self {
            root_dir,
            max_memory_bytes: max_memory_mb.saturating_mul(1024 * 1024),
            max_workspaces_per_tenant,
            max_concurrent_builds: DEFAULT_MAX_CONCURRENT_BUILDS,
        }
    }
}

/// Optional object store backing for write-through persistence and leader failover.
#[derive(Clone)]
pub struct GraphRemote {
    /// Underlying object store (S3 in production, `InMemory` in tests).
    pub store: Arc<dyn ObjectStore>,
    /// Normalized prefix ending in `/` (or empty when at bucket root).
    pub prefix: String,
}

impl GraphRemote {
    /// Creates a remote handle using the same prefix normalization as BES archives.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Self {
        let trimmed = prefix.trim_matches('/');
        let normalized = if trimmed.is_empty() {
            String::new()
        } else {
            format!("{trimmed}/")
        };
        Self {
            store,
            prefix: normalized,
        }
    }

    fn graphs_prefix(&self) -> String {
        format!("{}graphs/", self.prefix)
    }

    fn key(&self, tenant: &Tenant, workspace: &str, file: &str) -> ObjectPath {
        ObjectPath::from(format!(
            "{}{}/{}/{}",
            self.graphs_prefix(),
            tenant_dir(tenant),
            workspace,
            file
        ))
    }
}

/// Persistent catalog metadata stored in `meta.json` alongside `latest.snap.zst`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphMeta {
    /// Tenant string (`""` for the shared namespace).
    pub tenant: String,
    /// Validated workspace slug.
    pub workspace: String,
    /// Lowercase SHA-256 hex digest of the compressed `latest.snap.zst` payload.
    pub sha256: String,
    /// Compressed payload size in bytes.
    pub compressed_bytes: u64,
    /// Summary statistics of the indexed graph.
    pub summary: GraphSummary,
    /// Server-side publication timestamp in UTC.
    pub published_at: DateTime<Utc>,
}

/// Lifecycle state reported by `/api/graphs/{workspace}/status` and workspace listings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceState {
    /// Index is resident in memory and ready to serve queries.
    Ready,
    /// Snapshot exists in catalog and is currently loading into RAM in the background.
    Loading,
    /// The last background load failed; callers may retry or republish.
    Error,
    /// Workspace does not exist in catalog.
    Empty,
}

/// Status view for one workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceStatus {
    /// Tenant string (`""` for the shared namespace).
    pub tenant: String,
    /// Workspace slug.
    pub workspace: String,
    /// Current availability state.
    pub state: WorkspaceState,
    /// Persistent catalog metadata, when known.
    pub meta: Option<GraphMeta>,
    /// Last reload error message, when `state == WorkspaceState::Error`.
    pub error: Option<String>,
}

/// Result of looking up a workspace for serving a graph query.
pub enum GraphLookup {
    /// Index is loaded in RAM and ready.
    Ready {
        /// Shared immutable CSR index.
        index: Arc<GraphIndex>,
        /// Catalog metadata for this snapshot.
        meta: GraphMeta,
    },
    /// Workspace is known in catalog; a deduplicated background load is in progress.
    Loading {
        /// Catalog metadata for the snapshot being loaded.
        meta: GraphMeta,
    },
    /// Workspace is known in catalog, and its background reload failed.
    Error {
        /// Catalog metadata for the workspace.
        meta: GraphMeta,
        /// Human-readable diagnostic from the failed reload.
        message: String,
    },
    /// Workspace is not registered for this tenant.
    NotFound,
}

/// Aggregate memory and workspace counters exported to metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GraphStoreStats {
    /// Number of workspaces present in the catalog across all tenants.
    pub workspace_count: usize,
    /// Number of workspaces whose CSR index is currently resident in memory.
    pub loaded_count: usize,
    /// Total estimated memory bytes of all resident CSR indexes.
    pub memory_bytes: usize,
}

/// Errors returned by [`GraphStore`] write and maintenance operations.
#[derive(Debug, Error)]
pub enum GraphStoreError {
    /// Invalid workspace slug, oversized payload, corrupt zstd, or invalid snapshot.
    #[error(transparent)]
    Graph(#[from] GraphError),

    /// Provided `X-Graph-Sha256` header does not match the compressed payload.
    #[error("sha256 mismatch: expected {expected}, computed {actual}")]
    ChecksumMismatch {
        /// Caller-supplied SHA-256 hex digest.
        expected: String,
        /// Computed SHA-256 hex digest of the payload.
        actual: String,
    },

    /// Tenant has reached `FERRIS_GRAPH_MAX_WORKSPACES_PER_TENANT`.
    #[error("tenant '{tenant}' has reached the limit of {limit} workspaces")]
    TooManyWorkspaces {
        /// Tenant identifier (or `<shared>`).
        tenant: String,
        /// Configured per-tenant workspace limit.
        limit: usize,
    },

    /// Object store (S3) failure during write-through persistence or deletion.
    #[error("remote storage error: {0}")]
    Remote(String),

    /// Local PVC filesystem error.
    #[error("local storage error: {0}")]
    Local(String),

    /// Background build task panicked or was cancelled.
    #[error("index build task failed: {0}")]
    Task(String),
}

type WorkspaceKey = (String, String);

struct LoadedEntry {
    index: Arc<GraphIndex>,
    memory_bytes: usize,
    last_used_seq: u64,
}

struct CatalogEntry {
    meta: GraphMeta,
    loaded: Option<LoadedEntry>,
    loading: bool,
    loading_generation: u64,
    last_error: Option<String>,
}

struct StoreInner {
    entries: HashMap<WorkspaceKey, CatalogEntry>,
    reserving: HashSet<WorkspaceKey>,
    lru_seq: u64,
    cached_memory_bytes: usize,
}

impl StoreInner {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            reserving: HashSet::new(),
            lru_seq: 0,
            cached_memory_bytes: 0,
        }
    }

    fn next_seq(&mut self) -> u64 {
        self.lru_seq = self.lru_seq.wrapping_add(1);
        self.lru_seq
    }

    fn count_for_tenant(&self, tenant: &str) -> usize {
        let existing = self.entries.keys().filter(|(t, _)| t == tenant).count();
        let pending = self
            .reserving
            .iter()
            .filter(|k| k.0 == tenant && !self.entries.contains_key(*k))
            .count();
        existing + pending
    }

    fn evict_lru(&mut self, max_memory_bytes: usize, protected: Option<&WorkspaceKey>) {
        while self.cached_memory_bytes > max_memory_bytes {
            let victim = self
                .entries
                .iter()
                .filter(|(k, entry)| {
                    entry.loaded.is_some() && protected.is_none_or(|prot| prot != *k)
                })
                .min_by_key(|(_, entry)| {
                    entry.loaded.as_ref().map_or(u64::MAX, |l| l.last_used_seq)
                })
                .map(|(k, _)| k.clone());
            let Some(victim_key) = victim else {
                break;
            };
            if let Some(entry) = self.entries.get_mut(&victim_key) {
                if let Some(removed) = entry.loaded.take() {
                    self.cached_memory_bytes = self
                        .cached_memory_bytes
                        .saturating_sub(removed.memory_bytes);
                }
            }
        }
    }
}

/// Thread-safe, durable graph snapshot store shared by the HTTP API and leader lifecycle tasks.
pub struct GraphStore {
    config: GraphStoreConfig,
    remote: Option<GraphRemote>,
    inner: Mutex<StoreInner>,
    build_semaphore: Arc<Semaphore>,
    tmp_seq: AtomicU64,
    reload_notify: Arc<Notify>,
}

impl GraphStore {
    /// Creates a new store with the given configuration and optional S3 remote.
    pub fn new(config: GraphStoreConfig, remote: Option<GraphRemote>) -> Arc<Self> {
        let permits = config.max_concurrent_builds.max(1);
        Arc::new(Self {
            config,
            remote,
            inner: Mutex::new(StoreInner::new()),
            build_semaphore: Arc::new(Semaphore::new(permits)),
            tmp_seq: AtomicU64::new(1),
            reload_notify: Arc::new(Notify::new()),
        })
    }

    /// Returns the store configuration.
    pub fn config(&self) -> &GraphStoreConfig {
        &self.config
    }

    /// Returns aggregate workspace and memory statistics for observability.
    pub fn stats(&self) -> GraphStoreStats {
        let inner = self.inner.lock();
        let loaded_count = inner
            .entries
            .values()
            .filter(|e| e.loaded.is_some())
            .count();
        GraphStoreStats {
            workspace_count: inner.entries.len(),
            loaded_count,
            memory_bytes: inner.cached_memory_bytes,
        }
    }

    /// Notification handle triggered whenever a background singleflight reload settles.
    pub fn reload_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.reload_notify)
    }

    /// Scans the local PVC directory `<root_dir>/<tenant_dir>/<workspace>/meta.json`
    /// and populates the in-memory catalog without loading snapshot blobs into RAM.
    pub async fn sync_from_disk(&self) -> Result<usize, GraphStoreError> {
        if !fs::try_exists(&self.config.root_dir)
            .await
            .map_err(|e| GraphStoreError::Local(e.to_string()))?
        {
            return Ok(0);
        }
        let mut discovered = Vec::new();
        let mut tenant_entries = fs::read_dir(&self.config.root_dir)
            .await
            .map_err(|e| GraphStoreError::Local(e.to_string()))?;
        while let Some(tenant_entry) = tenant_entries
            .next_entry()
            .await
            .map_err(|e| GraphStoreError::Local(e.to_string()))?
        {
            let Ok(ft) = tenant_entry.file_type().await else {
                continue;
            };
            if !ft.is_dir() {
                continue;
            }
            let tenant_seg = tenant_entry.file_name().to_string_lossy().into_owned();
            let Some(tenant) = parse_tenant_dir(&tenant_seg) else {
                continue;
            };
            let Ok(mut ws_entries) = fs::read_dir(tenant_entry.path()).await else {
                continue;
            };
            while let Ok(Some(ws_entry)) = ws_entries.next_entry().await {
                let Ok(ws_ft) = ws_entry.file_type().await else {
                    continue;
                };
                if !ws_ft.is_dir() {
                    continue;
                }
                let workspace = ws_entry.file_name().to_string_lossy().into_owned();
                if validate_workspace_name(&workspace).is_err() {
                    continue;
                }
                let meta_path = ws_entry.path().join(META_FILE);
                let Ok(bytes) = fs::read(&meta_path).await else {
                    continue;
                };
                match serde_json::from_slice::<GraphMeta>(&bytes) {
                    Ok(mut meta) => {
                        meta.tenant = tenant.as_str().to_string();
                        meta.workspace = workspace;
                        discovered.push(meta);
                    }
                    Err(err) => {
                        warn!(path = %meta_path.display(), error = %err, "skipping corrupt local graph meta.json");
                    }
                }
            }
        }
        let count = discovered.len();
        let mut inner = self.inner.lock();
        for meta in discovered {
            let key = (meta.tenant.clone(), meta.workspace.clone());
            inner.entries.entry(key).or_insert_with(|| CatalogEntry {
                meta,
                loaded: None,
                loading: false,
                loading_generation: 0,
                last_error: None,
            });
        }
        Ok(count)
    }

    /// Synchronizes the workspace catalog (`meta.json` files only) from S3.
    ///
    /// Designed to run on startup and upon promotion to `Role::Leader` without
    /// downloading any snapshot blobs or blocking readiness probes.
    pub async fn sync_from_remote(&self) -> Result<usize, GraphStoreError> {
        let Some(remote) = &self.remote else {
            return Ok(0);
        };
        let root_prefix = remote.graphs_prefix();
        let list_prefix = ObjectPath::from(root_prefix.trim_end_matches('/'));
        let objects: Vec<_> = match remote.store.list(Some(&list_prefix)).try_collect().await {
            Ok(list) => list,
            Err(object_store::Error::NotFound { .. }) => Vec::new(),
            Err(err) => return Err(GraphStoreError::Remote(err.to_string())),
        };

        let mut remote_metas: HashMap<WorkspaceKey, GraphMeta> = HashMap::new();
        for obj in objects {
            let loc = obj.location.as_ref();
            let Some(rel) = loc.strip_prefix(&root_prefix) else {
                continue;
            };
            let parts: Vec<&str> = rel.split('/').collect();
            if parts.len() != 3 || parts[2] != META_FILE {
                continue;
            }
            let Some(tenant) = parse_tenant_dir(parts[0]) else {
                continue;
            };
            let workspace = parts[1];
            if validate_workspace_name(workspace).is_err() {
                continue;
            }
            let raw = match remote.store.get(&obj.location).await {
                Ok(res) => match res.bytes().await {
                    Ok(bytes) => bytes,
                    Err(err) => {
                        warn!(key = %loc, error = %err, "failed reading remote graph meta bytes");
                        continue;
                    }
                },
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(err) => {
                    warn!(key = %loc, error = %err, "failed fetching remote graph meta.json");
                    continue;
                }
            };
            match serde_json::from_slice::<GraphMeta>(&raw) {
                Ok(mut meta) => {
                    meta.tenant = tenant.as_str().to_string();
                    meta.workspace = workspace.to_string();
                    remote_metas.insert((meta.tenant.clone(), meta.workspace.clone()), meta);
                }
                Err(err) => {
                    warn!(key = %loc, error = %err, "skipping corrupt remote graph meta.json");
                }
            }
        }

        let count = remote_metas.len();
        let mut inner = self.inner.lock();
        let remote_keys: HashSet<WorkspaceKey> = remote_metas.keys().cloned().collect();
        let stale_keys: Vec<WorkspaceKey> = inner
            .entries
            .keys()
            .filter(|k| !remote_keys.contains(*k))
            .cloned()
            .collect();
        for key in stale_keys {
            if let Some(removed) = inner.entries.remove(&key) {
                if let Some(loaded) = removed.loaded {
                    inner.cached_memory_bytes = inner
                        .cached_memory_bytes
                        .saturating_sub(loaded.memory_bytes);
                }
            }
        }

        for (key, meta) in remote_metas {
            let mut freed = 0usize;
            match inner.entries.get_mut(&key) {
                Some(existing) => {
                    if existing.meta.sha256 != meta.sha256 {
                        if let Some(old_loaded) = existing.loaded.take() {
                            freed = old_loaded.memory_bytes;
                        }
                        existing.meta = meta;
                        existing.loading = false;
                        existing.loading_generation = existing.loading_generation.wrapping_add(1);
                        existing.last_error = None;
                    } else {
                        existing.meta = meta;
                    }
                }
                None => {
                    inner.entries.insert(
                        key,
                        CatalogEntry {
                            meta,
                            loaded: None,
                            loading: false,
                            loading_generation: 0,
                            last_error: None,
                        },
                    );
                }
            }
            if freed > 0 {
                inner.cached_memory_bytes = inner.cached_memory_bytes.saturating_sub(freed);
            }
        }

        info!(workspaces = count, "synchronized graph catalog from remote");
        Ok(count)
    }

    /// Validates, indexes, persists write-through (S3 then PVC), and atomically
    /// swaps a new compressed `zstd` snapshot into memory.
    ///
    /// Existing readers continue observing the previous `Arc<GraphIndex>` until
    /// indexing and durable persistence succeed.
    pub async fn publish(
        &self,
        tenant: &Tenant,
        workspace: &str,
        compressed: Vec<u8>,
        expected_sha256: Option<&str>,
    ) -> Result<GraphMeta, GraphStoreError> {
        validate_workspace_name(workspace)?;
        if compressed.len() > MAX_COMPRESSED_BYTES {
            return Err(GraphError::CompressedTooLarge {
                size: compressed.len(),
                limit: MAX_COMPRESSED_BYTES,
            }
            .into());
        }

        let key = (tenant.as_str().to_string(), workspace.to_string());
        let _reservation = {
            let mut inner = self.inner.lock();
            if !inner.entries.contains_key(&key) {
                if inner.count_for_tenant(tenant.as_str()) >= self.config.max_workspaces_per_tenant
                {
                    return Err(GraphStoreError::TooManyWorkspaces {
                        tenant: tenant.to_string(),
                        limit: self.config.max_workspaces_per_tenant,
                    });
                }
                if inner.reserving.insert(key.clone()) {
                    Some(SlotReservation {
                        store: self,
                        key: key.clone(),
                    })
                } else {
                    None
                }
            } else {
                None
            }
        };

        let expected = expected_sha256.map(|s| s.trim().to_ascii_lowercase());
        let compressed_arc = Arc::new(compressed);
        let compressed_for_build = Arc::clone(&compressed_arc);

        let permit = self
            .build_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| GraphStoreError::Task(e.to_string()))?;

        let (index, computed_sha256) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let actual_sha = sha256_hex(&compressed_for_build);
            if let Some(exp) = expected {
                if exp != actual_sha {
                    return Err(GraphStoreError::ChecksumMismatch {
                        expected: exp,
                        actual: actual_sha,
                    });
                }
            }
            let snapshot = decode_zstd(&compressed_for_build)?;
            let index = GraphIndex::from_snapshot(&snapshot)?;
            Ok((index, actual_sha))
        })
        .await
        .map_err(|e| GraphStoreError::Task(e.to_string()))??;

        let mut summary = index.summary();
        if let Some(warning) = summary.meta.warning.as_mut() {
            if let std::borrow::Cow::Owned(redacted) = crate::redact::url_credentials(warning) {
                *warning = redacted;
            }
        }
        if let Some(modules_error) = summary.meta.modules_error.as_mut() {
            if let std::borrow::Cow::Owned(redacted) = crate::redact::url_credentials(modules_error)
            {
                *modules_error = redacted;
            }
        }
        let memory_bytes = index.memory_bytes();
        let meta = GraphMeta {
            tenant: tenant.as_str().to_string(),
            workspace: workspace.to_string(),
            sha256: computed_sha256,
            compressed_bytes: compressed_arc.len() as u64,
            summary,
            published_at: Utc::now(),
        };
        let meta_bytes =
            serde_json::to_vec(&meta).map_err(|e| GraphStoreError::Local(e.to_string()))?;

        if let Some(remote) = &self.remote {
            remote
                .store
                .put(
                    &remote.key(tenant, workspace, SNAPSHOT_FILE),
                    PutPayload::from(compressed_arc.as_ref().clone()),
                )
                .await
                .map_err(|e| GraphStoreError::Remote(e.to_string()))?;
            remote
                .store
                .put(
                    &remote.key(tenant, workspace, META_FILE),
                    PutPayload::from(meta_bytes.clone()),
                )
                .await
                .map_err(|e| GraphStoreError::Remote(e.to_string()))?;
        }

        self.write_local_atomic(tenant, workspace, compressed_arc.as_ref(), &meta_bytes)
            .await?;

        let index_arc = Arc::new(index);
        {
            let mut inner = self.inner.lock();
            if !inner.entries.contains_key(&key)
                && !inner.reserving.contains(&key)
                && inner.count_for_tenant(tenant.as_str()) >= self.config.max_workspaces_per_tenant
            {
                return Err(GraphStoreError::TooManyWorkspaces {
                    tenant: tenant.to_string(),
                    limit: self.config.max_workspaces_per_tenant,
                });
            }
            let seq = inner.next_seq();
            let mut freed = 0usize;
            match inner.entries.get_mut(&key) {
                Some(existing) => {
                    if let Some(old_loaded) = existing.loaded.take() {
                        freed = old_loaded.memory_bytes;
                    }
                    existing.meta = meta.clone();
                    existing.loaded = Some(LoadedEntry {
                        index: index_arc,
                        memory_bytes,
                        last_used_seq: seq,
                    });
                    existing.loading = false;
                    existing.loading_generation = existing.loading_generation.wrapping_add(1);
                    existing.last_error = None;
                }
                None => {
                    inner.entries.insert(
                        key.clone(),
                        CatalogEntry {
                            meta: meta.clone(),
                            loaded: Some(LoadedEntry {
                                index: index_arc,
                                memory_bytes,
                                last_used_seq: seq,
                            }),
                            loading: false,
                            loading_generation: 1,
                            last_error: None,
                        },
                    );
                }
            }
            if freed > 0 {
                inner.cached_memory_bytes = inner.cached_memory_bytes.saturating_sub(freed);
            }
            inner.cached_memory_bytes = inner.cached_memory_bytes.saturating_add(memory_bytes);
            inner.evict_lru(self.config.max_memory_bytes, Some(&key));
        }

        Ok(meta)
    }

    /// Deletes a workspace from S3 (when configured), in-memory cache/catalog, and PVC.
    ///
    /// Returns `true` if the workspace existed in the catalog.
    pub async fn delete(&self, tenant: &Tenant, workspace: &str) -> Result<bool, GraphStoreError> {
        validate_workspace_name(workspace)?;
        if let Some(remote) = &self.remote {
            for file in [META_FILE, SNAPSHOT_FILE] {
                match remote
                    .store
                    .delete(&remote.key(tenant, workspace, file))
                    .await
                {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(err) => return Err(GraphStoreError::Remote(err.to_string())),
                }
            }
        }

        let key = (tenant.as_str().to_string(), workspace.to_string());
        let existed = {
            let mut inner = self.inner.lock();
            if let Some(removed) = inner.entries.remove(&key) {
                if let Some(loaded) = removed.loaded {
                    inner.cached_memory_bytes = inner
                        .cached_memory_bytes
                        .saturating_sub(loaded.memory_bytes);
                }
                true
            } else {
                false
            }
        };

        let dir = self.workspace_dir(tenant, workspace);
        match fs::remove_dir_all(&dir).await {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(GraphStoreError::Local(err.to_string())),
        }

        Ok(existed)
    }

    /// Lists all workspaces in the catalog visible to `predicate` (sorted by tenant then workspace).
    pub fn list_matching<F>(&self, mut predicate: F) -> Vec<WorkspaceStatus>
    where
        F: FnMut(&str) -> bool,
    {
        let inner = self.inner.lock();
        let mut statuses: Vec<WorkspaceStatus> = inner
            .entries
            .values()
            .filter(|entry| predicate(&entry.meta.tenant))
            .map(status_from_entry)
            .collect();
        statuses.sort_by(|a, b| {
            a.tenant
                .cmp(&b.tenant)
                .then_with(|| a.workspace.cmp(&b.workspace))
        });
        statuses
    }

    /// Returns the current status of `(tenant, workspace)` without triggering a reload.
    pub fn status(&self, tenant: &Tenant, workspace: &str) -> WorkspaceStatus {
        let key = (tenant.as_str().to_string(), workspace.to_string());
        let inner = self.inner.lock();
        match inner.entries.get(&key) {
            Some(entry) => status_from_entry(entry),
            None => WorkspaceStatus {
                tenant: tenant.as_str().to_string(),
                workspace: workspace.to_string(),
                state: WorkspaceState::Empty,
                meta: None,
                error: None,
            },
        }
    }

    /// Returns the current status of `(tenant, workspace)`, triggering a
    /// singleflight background reload if the workspace is in the catalog but
    /// not yet resident in memory (and has not failed its previous load).
    pub fn status_or_load(self: &Arc<Self>, tenant: &Tenant, workspace: &str) -> WorkspaceStatus {
        let key = (tenant.as_str().to_string(), workspace.to_string());
        let needs_load = {
            let inner = self.inner.lock();
            match inner.entries.get(&key) {
                Some(entry) => {
                    entry.loaded.is_none() && !entry.loading && entry.last_error.is_none()
                }
                None => false,
            }
        };
        if needs_load {
            let _ = self.get_or_load(tenant, workspace);
        }
        self.status(tenant, workspace)
    }

    /// Looks up `(tenant, workspace)` for serving a query.
    ///
    /// If the workspace is in the catalog (after failover or LRU eviction) but
    /// not resident in RAM, triggers a singleflight background reload and
    /// immediately returns [`GraphLookup::Loading`].
    pub fn get_or_load(self: &Arc<Self>, tenant: &Tenant, workspace: &str) -> GraphLookup {
        let key = (tenant.as_str().to_string(), workspace.to_string());
        let spawn_job = {
            let mut inner = self.inner.lock();
            if !inner.entries.contains_key(&key) {
                return GraphLookup::NotFound;
            }
            let seq = inner.next_seq();
            let entry = inner.entries.get_mut(&key).expect("key checked above");
            if let Some(loaded) = entry.loaded.as_mut() {
                loaded.last_used_seq = seq;
                return GraphLookup::Ready {
                    index: Arc::clone(&loaded.index),
                    meta: entry.meta.clone(),
                };
            }
            if entry.loading {
                return GraphLookup::Loading {
                    meta: entry.meta.clone(),
                };
            }
            entry.loading = true;
            entry.last_error = None;
            let gen = entry.loading_generation;
            let meta = entry.meta.clone();
            (tenant.clone(), workspace.to_string(), meta, gen)
        };

        let store = Arc::clone(self);
        let (job_tenant, job_workspace, job_meta, job_gen) = spawn_job;
        let ret_meta = job_meta.clone();
        tokio::spawn(async move {
            store
                .run_reload(job_tenant, job_workspace, job_meta, job_gen)
                .await;
        });

        GraphLookup::Loading { meta: ret_meta }
    }

    async fn run_reload(
        self: Arc<Self>,
        tenant: Tenant,
        workspace: String,
        meta: GraphMeta,
        expected_gen: u64,
    ) {
        let result = self
            .load_index_from_storage(&tenant, &workspace, &meta)
            .await;
        let key = (tenant.as_str().to_string(), workspace.clone());
        {
            let mut inner = self.inner.lock();
            let seq = inner.next_seq();
            let mut freed = 0usize;
            let mut added = 0usize;
            let mut loaded_ok = false;
            if let Some(entry) = inner.entries.get_mut(&key) {
                if entry.loading_generation == expected_gen {
                    entry.loading = false;
                    match result {
                        Ok(index) => {
                            let memory_bytes = index.memory_bytes();
                            if let Some(old_loaded) = entry.loaded.take() {
                                freed = old_loaded.memory_bytes;
                            }
                            entry.loaded = Some(LoadedEntry {
                                index: Arc::new(index),
                                memory_bytes,
                                last_used_seq: seq,
                            });
                            entry.last_error = None;
                            added = memory_bytes;
                            loaded_ok = true;
                        }
                        Err(err) => {
                            warn!(
                                tenant = %tenant,
                                workspace = %workspace,
                                error = %err,
                                "background graph reload failed"
                            );
                            entry.last_error = Some(err.to_string());
                        }
                    }
                }
            }
            if freed > 0 {
                inner.cached_memory_bytes = inner.cached_memory_bytes.saturating_sub(freed);
            }
            if added > 0 {
                inner.cached_memory_bytes = inner.cached_memory_bytes.saturating_add(added);
            }
            if loaded_ok {
                inner.evict_lru(self.config.max_memory_bytes, Some(&key));
            }
        }
        self.reload_notify.notify_waiters();
    }

    async fn load_index_from_storage(
        &self,
        tenant: &Tenant,
        workspace: &str,
        meta: &GraphMeta,
    ) -> Result<GraphIndex, GraphStoreError> {
        let local_snap = self.workspace_dir(tenant, workspace).join(SNAPSHOT_FILE);
        let mut compressed: Option<Vec<u8>> = None;
        if let Ok(bytes) = fs::read(&local_snap).await {
            if bytes.len() <= MAX_COMPRESSED_BYTES && sha256_hex(&bytes) == meta.sha256 {
                compressed = Some(bytes);
            }
        }

        let bytes = match compressed {
            Some(local_bytes) => local_bytes,
            None => {
                let Some(remote) = &self.remote else {
                    return Err(GraphStoreError::Local(format!(
                        "local snapshot missing or checksum mismatch at {}",
                        local_snap.display()
                    )));
                };
                let remote_bytes = remote
                    .store
                    .get(&remote.key(tenant, workspace, SNAPSHOT_FILE))
                    .await
                    .map_err(|e| GraphStoreError::Remote(e.to_string()))?
                    .bytes()
                    .await
                    .map_err(|e| GraphStoreError::Remote(e.to_string()))?
                    .to_vec();
                if remote_bytes.len() > MAX_COMPRESSED_BYTES {
                    return Err(GraphError::CompressedTooLarge {
                        size: remote_bytes.len(),
                        limit: MAX_COMPRESSED_BYTES,
                    }
                    .into());
                }
                let actual_sha = sha256_hex(&remote_bytes);
                if actual_sha != meta.sha256 {
                    return Err(GraphStoreError::ChecksumMismatch {
                        expected: meta.sha256.clone(),
                        actual: actual_sha,
                    });
                }
                if let Ok(meta_bytes) = serde_json::to_vec(meta) {
                    if let Err(err) = self
                        .write_local_atomic(tenant, workspace, &remote_bytes, &meta_bytes)
                        .await
                    {
                        warn!(
                            tenant = %tenant,
                            workspace = %workspace,
                            error = %err,
                            "failed caching fetched graph snapshot to local PVC"
                        );
                    }
                }
                remote_bytes
            }
        };

        let permit = self
            .build_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| GraphStoreError::Task(e.to_string()))?;

        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let snapshot = decode_zstd(&bytes)?;
            let index = GraphIndex::from_snapshot(&snapshot)?;
            Ok::<GraphIndex, GraphStoreError>(index)
        })
        .await
        .map_err(|e| GraphStoreError::Task(e.to_string()))?
    }

    fn workspace_dir(&self, tenant: &Tenant, workspace: &str) -> PathBuf {
        self.config
            .root_dir
            .join(tenant_dir(tenant))
            .join(workspace)
    }

    async fn write_local_atomic(
        &self,
        tenant: &Tenant,
        workspace: &str,
        compressed: &[u8],
        meta_bytes: &[u8],
    ) -> Result<(), GraphStoreError> {
        let dir = self.workspace_dir(tenant, workspace);
        fs::create_dir_all(&dir)
            .await
            .map_err(|e| GraphStoreError::Local(e.to_string()))?;
        self.write_file_atomic(&dir, SNAPSHOT_FILE, compressed)
            .await?;
        self.write_file_atomic(&dir, META_FILE, meta_bytes).await?;
        Ok(())
    }

    async fn write_file_atomic(
        &self,
        dir: &Path,
        filename: &str,
        data: &[u8],
    ) -> Result<(), GraphStoreError> {
        let seq = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        let tmp = dir.join(format!(".{filename}.{seq}.tmp"));
        let final_path = dir.join(filename);
        let write_result: std::io::Result<()> = async {
            let mut file = fs::File::create(&tmp).await?;
            file.write_all(data).await?;
            file.sync_all().await?;
            fs::rename(&tmp, &final_path).await?;
            Ok(())
        }
        .await;
        if let Err(err) = write_result {
            let _ = fs::remove_file(&tmp).await;
            return Err(GraphStoreError::Local(err.to_string()));
        }
        Ok(())
    }
}

struct SlotReservation<'a> {
    store: &'a GraphStore,
    key: WorkspaceKey,
}

impl Drop for SlotReservation<'_> {
    fn drop(&mut self) {
        let mut inner = self.store.inner.lock();
        inner.reserving.remove(&self.key);
    }
}

fn status_from_entry(entry: &CatalogEntry) -> WorkspaceStatus {
    let state = if entry.loaded.is_some() {
        WorkspaceState::Ready
    } else if entry.loading {
        WorkspaceState::Loading
    } else if entry.last_error.is_some() {
        WorkspaceState::Error
    } else {
        WorkspaceState::Loading
    };
    WorkspaceStatus {
        tenant: entry.meta.tenant.clone(),
        workspace: entry.meta.workspace.clone(),
        state,
        meta: Some(entry.meta.clone()),
        error: entry.last_error.clone(),
    }
}

/// Maps a [`Tenant`] to its filesystem/S3 directory segment.
pub fn tenant_dir(tenant: &Tenant) -> &str {
    if tenant.is_shared() {
        SHARED_TENANT_DIR
    } else {
        tenant.as_str()
    }
}

/// Parses a filesystem/S3 directory segment back into a [`Tenant`].
pub fn parse_tenant_dir(segment: &str) -> Option<Tenant> {
    if segment == SHARED_TENANT_DIR {
        Some(Tenant::shared())
    } else {
        Tenant::parse(segment)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::time::Instant;

    use object_store::memory::InMemory;
    use tempfile::TempDir;

    use super::*;
    use rbe_graph::{
        build_snapshot, encode_zstd, parse_bazel_query, parse_git_log, parse_mod_graph, RootsQuery,
        SnapshotMeta,
    };

    fn sample_compressed_snapshot(commit: &str, extra_rules: usize) -> (Vec<u8>, String) {
        let mut query = String::from(
            r#"{"type":"SOURCE_FILE","sourceFile":{"name":"//app:main.rs"}}
{"type":"SOURCE_FILE","sourceFile":{"name":"//lib:core.rs"}}
{"type":"RULE","rule":{"name":"//lib:core","ruleClass":"rust_library","ruleInput":["//lib:core.rs"]}}
{"type":"RULE","rule":{"name":"//app:server","ruleClass":"rust_binary","ruleInput":["//app:main.rs","//lib:core"]}}
"#,
        );
        for i in 0..extra_rules {
            query.push_str(&format!(
                "{{\"type\":\"RULE\",\"rule\":{{\"name\":\"//pkg/r{i}:t{i}\",\"ruleClass\":\"rust_library\",\"ruleInput\":[\"//lib:core\"]}}}}\n"
            ));
        }
        let git = "___COMMIT___\napp/main.rs\nlib/core.rs\n";
        let mods = r#"{"key":"<root>","name":"demo","version":"1.0","dependencies":[{"key":"rules_rust@0.70.0","name":"rules_rust","version":"0.70.0","dependencies":[]}]}"#;
        let parsed = parse_bazel_query(Cursor::new(query)).expect("parse query");
        let changes = parse_git_log(Cursor::new(git), &parsed).expect("parse git");
        let modules = parse_mod_graph(mods.as_bytes()).expect("parse mods");
        let meta = SnapshotMeta {
            workspace: "demo-ws".to_string(),
            commit: Some(commit.to_string()),
            branch: Some("main".to_string()),
            generated_at: "2026-12-08T00:00:00Z".to_string(),
            git_available: true,
            warning: None,
            modules_error: None,
            bazel_query_ms: 0,
            git_log_ms: 0,
            mod_graph_ms: 0,
        };
        let snapshot =
            build_snapshot(parsed, changes, Some(modules), meta).expect("build snapshot");
        let encoded = encode_zstd(&snapshot).expect("encode zstd");
        (encoded.bytes, encoded.sha256)
    }

    async fn wait_for_ready(
        store: &Arc<GraphStore>,
        tenant: &Tenant,
        workspace: &str,
    ) -> (Arc<GraphIndex>, GraphMeta) {
        let notify = store.reload_notifier();
        loop {
            let notified = notify.notified();
            match store.get_or_load(tenant, workspace) {
                GraphLookup::Ready { index, meta } => return (index, meta),
                GraphLookup::Loading { .. } => notified.await,
                GraphLookup::Error { message, .. } => panic!("reload failed: {message}"),
                GraphLookup::NotFound => panic!("workspace unexpectedly missing"),
            }
        }
    }

    #[test]
    fn tenant_dir_round_trips_shared_and_named_tenants() {
        assert_eq!(tenant_dir(&Tenant::shared()), "_shared");
        assert_eq!(parse_tenant_dir("_shared"), Some(Tenant::shared()));
        let acme = Tenant::parse("acme").unwrap();
        assert_eq!(tenant_dir(&acme), "acme");
        assert_eq!(parse_tenant_dir("acme"), Some(acme));
        assert_eq!(parse_tenant_dir("../bad"), None);
        assert_eq!(parse_tenant_dir("_unknown"), None);
    }

    #[tokio::test]
    async fn leader_write_through_and_standby_failover_transition_loading_to_ready() {
        let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let leader_dir = TempDir::new().unwrap();
        let standby_dir = TempDir::new().unwrap();
        let tenant = Tenant::parse("team-alpha").unwrap();

        let leader = GraphStore::new(
            GraphStoreConfig {
                root_dir: leader_dir.path().to_path_buf(),
                max_memory_bytes: 64 * 1024 * 1024,
                max_workspaces_per_tenant: 8,
                max_concurrent_builds: 2,
            },
            Some(GraphRemote::new(Arc::clone(&s3), "prod")),
        );

        let (bytes, sha) = sample_compressed_snapshot("aaa111", 10);
        let published = leader
            .publish(&tenant, "demo-ws", bytes, Some(&sha))
            .await
            .expect("publish on leader");
        assert_eq!(published.sha256, sha);
        assert_eq!(published.summary.meta.commit.as_deref(), Some("aaa111"));
        assert_eq!(leader.stats().workspace_count, 1);
        assert_eq!(leader.stats().loaded_count, 1);

        assert!(leader_dir
            .path()
            .join("team-alpha/demo-ws/latest.snap.zst")
            .exists());
        assert!(leader_dir
            .path()
            .join("team-alpha/demo-ws/meta.json")
            .exists());

        let standby = GraphStore::new(
            GraphStoreConfig {
                root_dir: standby_dir.path().to_path_buf(),
                max_memory_bytes: 64 * 1024 * 1024,
                max_workspaces_per_tenant: 8,
                max_concurrent_builds: 2,
            },
            Some(GraphRemote::new(Arc::clone(&s3), "prod")),
        );
        let synced = standby.sync_from_remote().await.expect("sync remote");
        assert_eq!(synced, 1);
        assert_eq!(standby.stats().workspace_count, 1);
        assert_eq!(standby.stats().loaded_count, 0);

        match standby.get_or_load(&tenant, "demo-ws") {
            GraphLookup::Loading { meta } => assert_eq!(meta.sha256, sha),
            _ => panic!("first lookup after failover must return Loading"),
        }

        let (index, meta) = wait_for_ready(&standby, &tenant, "demo-ws").await;
        assert_eq!(meta.sha256, sha);
        let roots = index.roots(&RootsQuery::default()).expect("roots query");
        assert_eq!(roots.total, 1);
        assert_eq!(roots.items[0].label, "//app:server");
        assert_eq!(
            standby.status(&tenant, "demo-ws").state,
            WorkspaceState::Ready
        );
        assert!(standby_dir
            .path()
            .join("team-alpha/demo-ws/latest.snap.zst")
            .exists());
    }

    #[tokio::test]
    async fn lru_eviction_and_pvc_reload_respect_memory_budget() {
        let pvc = TempDir::new().unwrap();
        let tenant = Tenant::shared();
        let (bytes_a, sha_a) = sample_compressed_snapshot("c1", 200);
        let (bytes_b, sha_b) = sample_compressed_snapshot("c2", 200);

        let probe_store = GraphStore::new(
            GraphStoreConfig {
                root_dir: pvc.path().to_path_buf(),
                max_memory_bytes: 64 * 1024 * 1024,
                max_workspaces_per_tenant: 8,
                max_concurrent_builds: 2,
            },
            None,
        );
        let meta_a = probe_store
            .publish(&tenant, "ws-a", bytes_a.clone(), Some(&sha_a))
            .await
            .unwrap();
        let single_mem = meta_a.summary.memory_bytes;
        assert!(single_mem > 0);

        let tight_pvc = TempDir::new().unwrap();
        let store = GraphStore::new(
            GraphStoreConfig {
                root_dir: tight_pvc.path().to_path_buf(),
                max_memory_bytes: single_mem + (single_mem / 2),
                max_workspaces_per_tenant: 8,
                max_concurrent_builds: 2,
            },
            None,
        );

        store
            .publish(&tenant, "ws-a", bytes_a, Some(&sha_a))
            .await
            .unwrap();
        assert_eq!(store.stats().loaded_count, 1);

        store
            .publish(&tenant, "ws-b", bytes_b, Some(&sha_b))
            .await
            .unwrap();
        assert_eq!(store.stats().workspace_count, 2);
        assert_eq!(store.stats().loaded_count, 1);
        assert_eq!(store.status(&tenant, "ws-b").state, WorkspaceState::Ready);
        assert_eq!(store.status(&tenant, "ws-a").state, WorkspaceState::Loading);

        let (reloaded_a, reloaded_meta) = wait_for_ready(&store, &tenant, "ws-a").await;
        assert_eq!(reloaded_meta.sha256, sha_a);
        assert_eq!(reloaded_a.summary().meta.commit.as_deref(), Some("c1"));
        assert_eq!(store.stats().loaded_count, 1);
        assert_eq!(store.status(&tenant, "ws-a").state, WorkspaceState::Ready);
        assert_eq!(store.status(&tenant, "ws-b").state, WorkspaceState::Loading);
    }

    #[tokio::test]
    async fn rejects_corrupt_checksum_mismatch_and_workspace_limit_without_clobbering_existing() {
        let pvc = TempDir::new().unwrap();
        let tenant = Tenant::parse("acme").unwrap();
        let store = GraphStore::new(
            GraphStoreConfig {
                root_dir: pvc.path().to_path_buf(),
                max_memory_bytes: 64 * 1024 * 1024,
                max_workspaces_per_tenant: 1,
                max_concurrent_builds: 2,
            },
            None,
        );

        let (good_bytes, good_sha) = sample_compressed_snapshot("good1", 5);
        store
            .publish(&tenant, "ws-1", good_bytes.clone(), Some(&good_sha))
            .await
            .unwrap();

        let err = store
            .publish(&tenant, "ws-1", b"not-zstd".to_vec(), None)
            .await
            .unwrap_err();
        assert!(matches!(err, GraphStoreError::Graph(_)));

        let err = store
            .publish(&tenant, "ws-1", good_bytes.clone(), Some("0000"))
            .await
            .unwrap_err();
        assert!(matches!(err, GraphStoreError::ChecksumMismatch { .. }));

        let err = store
            .publish(&tenant, "ws-2", good_bytes, Some(&good_sha))
            .await
            .unwrap_err();
        assert!(matches!(err, GraphStoreError::TooManyWorkspaces { .. }));

        match store.get_or_load(&tenant, "ws-1") {
            GraphLookup::Ready { index, meta } => {
                assert_eq!(meta.sha256, good_sha);
                assert_eq!(index.summary().meta.commit.as_deref(), Some("good1"));
            }
            _ => panic!("existing ready graph must stay intact after rejected publishes"),
        }
    }

    #[tokio::test]
    async fn concurrent_singleflight_and_atomic_swap_keep_store_consistent() {
        let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let pvc = TempDir::new().unwrap();
        let tenant = Tenant::shared();
        let store = GraphStore::new(
            GraphStoreConfig {
                root_dir: pvc.path().to_path_buf(),
                max_memory_bytes: 64 * 1024 * 1024,
                max_workspaces_per_tenant: 8,
                max_concurrent_builds: 2,
            },
            Some(GraphRemote::new(Arc::clone(&s3), "")),
        );

        let (v1_bytes, v1_sha) = sample_compressed_snapshot("v1", 20);
        store
            .publish(&tenant, "main-ws", v1_bytes, Some(&v1_sha))
            .await
            .unwrap();

        let cold_pvc = TempDir::new().unwrap();
        let cold = GraphStore::new(
            GraphStoreConfig {
                root_dir: cold_pvc.path().to_path_buf(),
                max_memory_bytes: 64 * 1024 * 1024,
                max_workspaces_per_tenant: 8,
                max_concurrent_builds: 2,
            },
            Some(GraphRemote::new(Arc::clone(&s3), "")),
        );
        cold.sync_from_remote().await.unwrap();

        let mut loading_hits = 0;
        for _ in 0..8 {
            if matches!(
                cold.get_or_load(&tenant, "main-ws"),
                GraphLookup::Loading { .. }
            ) {
                loading_hits += 1;
            }
        }
        assert!(loading_hits >= 1);

        let (idx_v1, _) = wait_for_ready(&cold, &tenant, "main-ws").await;
        assert_eq!(idx_v1.summary().meta.commit.as_deref(), Some("v1"));

        let (v2_bytes, v2_sha) = sample_compressed_snapshot("v2", 25);
        cold.publish(&tenant, "main-ws", v2_bytes, Some(&v2_sha))
            .await
            .unwrap();
        match cold.get_or_load(&tenant, "main-ws") {
            GraphLookup::Ready { index, meta } => {
                assert_eq!(meta.sha256, v2_sha);
                assert_eq!(index.summary().meta.commit.as_deref(), Some("v2"));
            }
            _ => panic!("expected Ready after atomic swap"),
        }

        assert!(cold.delete(&tenant, "main-ws").await.unwrap());
        assert!(matches!(
            cold.get_or_load(&tenant, "main-ws"),
            GraphLookup::NotFound
        ));
        assert_eq!(cold.status(&tenant, "main-ws").state, WorkspaceState::Empty);
    }

    #[tokio::test]
    async fn sync_from_disk_restores_catalog_without_loading_ram() {
        let pvc = TempDir::new().unwrap();
        let tenant = Tenant::parse("beta").unwrap();
        let (bytes, sha) = sample_compressed_snapshot("disk1", 15);
        {
            let first = GraphStore::new(
                GraphStoreConfig {
                    root_dir: pvc.path().to_path_buf(),
                    max_memory_bytes: 64 * 1024 * 1024,
                    max_workspaces_per_tenant: 8,
                    max_concurrent_builds: 2,
                },
                None,
            );
            first
                .publish(&tenant, "repo-a", bytes, Some(&sha))
                .await
                .unwrap();
        }

        let restarted = GraphStore::new(
            GraphStoreConfig {
                root_dir: pvc.path().to_path_buf(),
                max_memory_bytes: 64 * 1024 * 1024,
                max_workspaces_per_tenant: 8,
                max_concurrent_builds: 2,
            },
            None,
        );
        assert_eq!(restarted.sync_from_disk().await.unwrap(), 1);
        assert_eq!(restarted.stats().workspace_count, 1);
        assert_eq!(restarted.stats().loaded_count, 0);

        let (idx, meta) = wait_for_ready(&restarted, &tenant, "repo-a").await;
        assert_eq!(meta.sha256, sha);
        assert_eq!(idx.summary().meta.commit.as_deref(), Some("disk1"));
    }

    #[tokio::test]
    #[ignore]
    async fn bench_reload_from_pvc_and_s3_env() {
        let bytes = if let Ok(snap_path) = std::env::var("GRAPH_BENCH_SNAPSHOT_ZST") {
            std::fs::read(&snap_path).expect("read snapshot")
        } else {
            let query_path = std::env::var("GRAPH_BENCH_QUERY_FILE")
                .expect("set GRAPH_BENCH_SNAPSHOT_ZST or GRAPH_BENCH_QUERY_FILE");
            let git_path = std::env::var("GRAPH_BENCH_GIT_FILE").ok();
            let mod_path = std::env::var("GRAPH_BENCH_MOD_FILE").ok();
            let query_file = std::fs::File::open(&query_path).expect("open query file");
            let parsed =
                parse_bazel_query(std::io::BufReader::new(query_file)).expect("parse query");
            let changes = match git_path {
                Some(path) => {
                    let file = std::fs::File::open(&path).expect("open git file");
                    parse_git_log(std::io::BufReader::new(file), &parsed).expect("parse git")
                }
                None => Vec::new(),
            };
            let modules = mod_path.map(|path| {
                let raw = std::fs::read(&path).expect("read mod file");
                parse_mod_graph(&raw).expect("parse mod graph")
            });
            let meta = SnapshotMeta {
                workspace: "bench-ws".to_string(),
                commit: Some("0000000".to_string()),
                branch: Some("main".to_string()),
                generated_at: "2026-12-08T00:00:00Z".to_string(),
                git_available: !changes.is_empty(),
                warning: None,
                modules_error: None,
                bazel_query_ms: 0,
                git_log_ms: 0,
                mod_graph_ms: 0,
            };
            let snapshot = build_snapshot(parsed, changes, modules, meta).expect("build snapshot");
            let encoded = encode_zstd(&snapshot).expect("encode zstd");
            if let Ok(out_path) = std::env::var("GRAPH_BENCH_SAVE_ZST") {
                std::fs::write(&out_path, &encoded.bytes).expect("save zstd snapshot");
            }
            encoded.bytes
        };
        let sha = sha256_hex(&bytes);
        let s3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let pvc = TempDir::new().unwrap();
        let tenant = Tenant::shared();

        let leader = GraphStore::new(
            GraphStoreConfig {
                root_dir: pvc.path().to_path_buf(),
                max_memory_bytes: 256 * 1024 * 1024,
                max_workspaces_per_tenant: 32,
                max_concurrent_builds: 2,
            },
            Some(GraphRemote::new(Arc::clone(&s3), "bench")),
        );
        let t0 = Instant::now();
        let meta = leader
            .publish(&tenant, "bench-ws", bytes, Some(&sha))
            .await
            .expect("publish");
        let publish_ms = t0.elapsed().as_secs_f64() * 1000.0;

        let pvc_only = GraphStore::new(
            GraphStoreConfig {
                root_dir: pvc.path().to_path_buf(),
                max_memory_bytes: 256 * 1024 * 1024,
                max_workspaces_per_tenant: 32,
                max_concurrent_builds: 2,
            },
            None,
        );
        pvc_only.sync_from_disk().await.unwrap();
        let t1 = Instant::now();
        let (idx_pvc, _) = wait_for_ready(&pvc_only, &tenant, "bench-ws").await;
        let pvc_reload_ms = t1.elapsed().as_secs_f64() * 1000.0;

        let cold_dir = TempDir::new().unwrap();
        let s3_standby = GraphStore::new(
            GraphStoreConfig {
                root_dir: cold_dir.path().to_path_buf(),
                max_memory_bytes: 256 * 1024 * 1024,
                max_workspaces_per_tenant: 32,
                max_concurrent_builds: 2,
            },
            Some(GraphRemote::new(Arc::clone(&s3), "bench")),
        );
        let t2 = Instant::now();
        s3_standby.sync_from_remote().await.unwrap();
        let sync_remote_ms = t2.elapsed().as_secs_f64() * 1000.0;
        let t3 = Instant::now();
        let (idx_s3, _) = wait_for_ready(&s3_standby, &tenant, "bench-ws").await;
        let s3_reload_ms = t3.elapsed().as_secs_f64() * 1000.0;

        println!(
            "GRAPH_STORE_BENCH nodes={} edges={} zstd_bytes={} csr_bytes={} publish_ms={:.1} pvc_reload_ms={:.1} sync_remote_ms={:.1} s3_reload_ms={:.1}",
            meta.summary.total_nodes,
            meta.summary.edge_count,
            meta.compressed_bytes,
            idx_pvc.memory_bytes(),
            publish_ms,
            pvc_reload_ms,
            sync_remote_ms,
            s3_reload_ms
        );
        assert_eq!(idx_pvc.summary().total_nodes, idx_s3.summary().total_nodes);
    }
}
