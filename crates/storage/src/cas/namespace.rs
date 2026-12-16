//! Tenant-isolated Content Addressable Storage namespaces and byte quotas.
//!
//! [`Tenant::shared`] resolves to the default shared CAS backend without
//! altering its disk layout or S3 key layout (`<prefix>cas/<sha256>`). Every
//! non-shared tenant resolves to its own isolated backend under an independent
//! public disk directory and/or separate S3 bucket (`<prefix><tenant>/cas/<sha256>`)
//! wrapped in [`QuotaCasBackend`], so public tenants cannot read shared blobs
//! by digest and cannot evict blobs from the shared PVC.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use parking_lot::Mutex;
use tokio::sync::RwLock;

use rbe_core::tenant::{Tenant, TenantCasLimits};
use rbe_core::types::DigestInfo;
use rbe_metrics::Metrics;

use crate::cas::backends::{DiskBackend, ObjectStoreBackend, TieredBackend};
use crate::cas::{CasBackend, CasError, CasResult, SharedCasBackend};

/// Dynamic per-tenant CAS byte limit override (for example from a reloadable
/// `FERRIS_GITHUB_OIDC_CONFIG`).
pub type DynamicCasLimitFn = Arc<dyn Fn(&Tenant) -> Option<u64> + Send + Sync>;

/// Logical CAS partition: the default shared namespace or a dedicated tenant
/// namespace.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CasNamespace {
    Shared,
    Tenant(Tenant),
}

impl CasNamespace {
    /// The namespace for `tenant`.
    pub fn for_tenant(tenant: &Tenant) -> Self {
        if tenant.is_shared() {
            Self::Shared
        } else {
            Self::Tenant(tenant.clone())
        }
    }

    /// REAPI `instance_name` representing this namespace (`""` for shared).
    pub fn instance_name(&self) -> &str {
        match self {
            Self::Shared => "",
            Self::Tenant(tenant) => tenant.as_str(),
        }
    }
}

/// Configuration for isolated non-shared tenant CAS namespaces.
#[derive(Clone)]
pub struct PublicCasConfig {
    /// Directory holding per-tenant disk CAS subdirectories (`<disk_dir>/<tenant>/`).
    /// `None` uses the remote object store directly with zero local disk usage.
    pub disk_dir: Option<PathBuf>,
    /// Per-tenant local disk budget in bytes. When `0` and `remote` is set,
    /// tenant namespaces write directly to `remote` without using local disk.
    pub disk_max_bytes_per_tenant: u64,
    /// Optional separate S3/object store for non-shared tenant CAS namespaces;
    /// each tenant writes under `<remote.prefix()><tenant>/cas/<sha256>`.
    pub remote: Option<Arc<ObjectStoreBackend>>,
    /// Static per-tenant CAS byte quotas (`FERRIS_TENANT_CAS_MAX_BYTES`).
    pub byte_limits: TenantCasLimits,
    /// Optional live override (e.g. `max_cas_bytes` in `FERRIS_GITHUB_OIDC_CONFIG`).
    pub dynamic_limit: Option<DynamicCasLimitFn>,
    /// Optional renewal age passed to [`TieredBackend::with_remote_renewal`].
    pub refresh_after: Option<Duration>,
    /// Optional server metrics handle for tiered backends.
    pub metrics: Option<Arc<Metrics>>,
}

impl PublicCasConfig {
    /// Disk-only tenant namespaces under `disk_dir` with `disk_max_bytes_per_tenant`
    /// per tenant.
    pub fn disk(disk_dir: PathBuf, disk_max_bytes_per_tenant: u64) -> Self {
        Self {
            disk_dir: Some(disk_dir),
            disk_max_bytes_per_tenant,
            remote: None,
            byte_limits: TenantCasLimits::default(),
            dynamic_limit: None,
            refresh_after: None,
            metrics: None,
        }
    }

    /// Object-store-only tenant namespaces under `remote` with zero local disk
    /// usage.
    pub fn s3_only(remote: Arc<ObjectStoreBackend>) -> Self {
        Self {
            disk_dir: None,
            disk_max_bytes_per_tenant: 0,
            remote: Some(remote),
            byte_limits: TenantCasLimits::default(),
            dynamic_limit: None,
            refresh_after: None,
            metrics: None,
        }
    }
}

/// Tracks committed and in-flight bytes for [`QuotaCasBackend`].
struct QuotaAccounting {
    /// Cumulative tracked bytes used when the underlying backend is backed by
    /// a remote object store whose full size is not tracked locally.
    tracked_bytes: u64,
    /// Bytes reserved by concurrent writes currently in flight.
    in_flight_bytes: u64,
}

/// Tracks reserved bytes during an in-flight write and rolls them back unless
/// [`Self::commit`] is called after the underlying write succeeds.
struct QuotaReservation<'a> {
    accounting: &'a Mutex<QuotaAccounting>,
    reserved: u64,
    authoritative_inner_size: bool,
    committed: bool,
}

impl QuotaReservation<'_> {
    fn commit(mut self) {
        self.committed = true;
        let mut accounting = self.accounting.lock();
        accounting.in_flight_bytes = accounting.in_flight_bytes.saturating_sub(self.reserved);
        if !self.authoritative_inner_size {
            accounting.tracked_bytes = accounting.tracked_bytes.saturating_add(self.reserved);
        }
    }
}

impl Drop for QuotaReservation<'_> {
    fn drop(&mut self) {
        if !self.committed && self.reserved > 0 {
            let mut accounting = self.accounting.lock();
            accounting.in_flight_bytes = accounting.in_flight_bytes.saturating_sub(self.reserved);
        }
    }
}

/// Wraps a tenant's isolated [`CasBackend`] with a byte quota check on every
/// new blob write.
///
/// When `authoritative_inner_size` is `true` (disk-only backends), the quota
/// check reconciles directly against `inner.size_bytes() + in_flight_bytes`,
/// so LRU evictions on disk immediately reclaim budget. When `false` (remote
/// S3-tiered or object-store-only backends), the byte counter is a soft
/// process-memory bound backed by the remote bucket's lifecycle expiration.
pub struct QuotaCasBackend {
    tenant: Tenant,
    inner: SharedCasBackend,
    static_limit: Option<u64>,
    dynamic_limit: Option<DynamicCasLimitFn>,
    authoritative_inner_size: bool,
    accounting: Arc<Mutex<QuotaAccounting>>,
}

impl QuotaCasBackend {
    pub fn new(
        tenant: Tenant,
        inner: SharedCasBackend,
        static_limit: Option<u64>,
        dynamic_limit: Option<DynamicCasLimitFn>,
        authoritative_inner_size: bool,
    ) -> Self {
        let initial_bytes = inner.size_bytes();
        Self::with_accounting(
            tenant,
            inner,
            static_limit,
            dynamic_limit,
            authoritative_inner_size,
            Arc::new(Mutex::new(QuotaAccounting {
                tracked_bytes: initial_bytes,
                in_flight_bytes: 0,
            })),
        )
    }

    fn with_accounting(
        tenant: Tenant,
        inner: SharedCasBackend,
        static_limit: Option<u64>,
        dynamic_limit: Option<DynamicCasLimitFn>,
        authoritative_inner_size: bool,
        accounting: Arc<Mutex<QuotaAccounting>>,
    ) -> Self {
        Self {
            tenant,
            inner,
            static_limit,
            dynamic_limit,
            authoritative_inner_size,
            accounting,
        }
    }

    fn limit_bytes(&self) -> Option<u64> {
        if self.tenant.is_shared() {
            return None;
        }
        self.dynamic_limit
            .as_ref()
            .and_then(|lookup| lookup(&self.tenant))
            .or(self.static_limit)
    }

    fn reserve(&self, blob_size: u64) -> CasResult<Option<QuotaReservation<'_>>> {
        let mut accounting = self.accounting.lock();
        let base_bytes = if self.authoritative_inner_size {
            self.inner.size_bytes()
        } else {
            accounting.tracked_bytes
        };
        let current = base_bytes.saturating_add(accounting.in_flight_bytes);
        if let Some(limit) = self.limit_bytes() {
            if current.saturating_add(blob_size) > limit {
                return Err(CasError::QuotaExceeded {
                    tenant: self.tenant.as_str().to_string(),
                    used_bytes: current,
                    limit_bytes: limit,
                });
            }
        }
        accounting.in_flight_bytes = accounting.in_flight_bytes.saturating_add(blob_size);
        Ok(Some(QuotaReservation {
            accounting: &self.accounting,
            reserved: blob_size,
            authoritative_inner_size: self.authoritative_inner_size,
            committed: false,
        }))
    }
}

#[async_trait]
impl CasBackend for QuotaCasBackend {
    async fn contains(&self, digest: &DigestInfo) -> CasResult<bool> {
        self.inner.contains(digest).await
    }

    async fn read(&self, digest: &DigestInfo) -> CasResult<Option<Bytes>> {
        self.inner.read(digest).await
    }

    async fn read_stream(
        &self,
        digest: &DigestInfo,
        offset: usize,
        limit: Option<usize>,
    ) -> CasResult<Option<BoxStream<'static, CasResult<Bytes>>>> {
        self.inner.read_stream(digest, offset, limit).await
    }

    async fn write(&self, digest: &DigestInfo, data: Bytes) -> CasResult<()> {
        let already_stored = self.inner.contains(digest).await?;
        if already_stored {
            return self.inner.write(digest, data).await;
        }
        let blob_size = u64::try_from(digest.size).unwrap_or(0);
        let reservation = self.reserve(blob_size)?;
        let result = self.inner.write(digest, data).await;
        if result.is_ok() {
            if let Some(guard) = reservation {
                guard.commit();
            }
        }
        result
    }

    async fn write_stream(
        &self,
        digest: &DigestInfo,
        stream: BoxStream<'static, CasResult<Bytes>>,
    ) -> CasResult<()> {
        let already_stored = self.inner.contains(digest).await?;
        if already_stored {
            return self.inner.write_stream(digest, stream).await;
        }
        let blob_size = u64::try_from(digest.size).unwrap_or(0);
        let reservation = self.reserve(blob_size)?;
        let result = self.inner.write_stream(digest, stream).await;
        if result.is_ok() {
            if let Some(guard) = reservation {
                guard.commit();
            }
        }
        result
    }

    async fn find_missing(&self, digests: &[DigestInfo]) -> CasResult<Vec<DigestInfo>> {
        self.inner.find_missing(digests).await
    }

    async fn find_missing_renewing(
        &self,
        digests: &[DigestInfo],
        cutoff: DateTime<Utc>,
    ) -> CasResult<Vec<DigestInfo>> {
        self.inner.find_missing_renewing(digests, cutoff).await
    }

    async fn batch_read(
        &self,
        digests: &[DigestInfo],
    ) -> CasResult<Vec<(DigestInfo, Option<Bytes>)>> {
        self.inner.batch_read(digests).await
    }

    async fn delete(&self, digest: &DigestInfo) -> CasResult<()> {
        let existed = self.inner.contains(digest).await?;
        self.inner.delete(digest).await?;
        if existed && !self.authoritative_inner_size {
            let blob_size = u64::try_from(digest.size).unwrap_or(0);
            let mut accounting = self.accounting.lock();
            accounting.tracked_bytes = accounting.tracked_bytes.saturating_sub(blob_size);
        }
        Ok(())
    }

    async fn renew(&self, digest: &DigestInfo) -> CasResult<bool> {
        self.inner.renew(digest).await
    }

    async fn count_entries(&self) -> u64 {
        self.inner.count_entries().await
    }

    fn size_bytes(&self) -> u64 {
        if self.authoritative_inner_size {
            self.inner.size_bytes()
        } else {
            self.accounting
                .lock()
                .tracked_bytes
                .max(self.inner.size_bytes())
        }
    }

    async fn local_path(&self, digest: &DigestInfo) -> CasResult<Option<PathBuf>> {
        self.inner.local_path(digest).await
    }
}

/// Resolves each [`Tenant`] to its isolated [`CasBackend`].
pub struct CasStore {
    shared: SharedCasBackend,
    public: Option<PublicCasConfig>,
    tenants: RwLock<HashMap<Tenant, SharedCasBackend>>,
    tenant_blob_stores: RwLock<HashMap<Tenant, (Arc<ObjectStoreBackend>, SharedCasBackend)>>,
    tenant_accounting: RwLock<HashMap<Tenant, Arc<Mutex<QuotaAccounting>>>>,
}

impl CasStore {
    /// Single-namespace store for unit tests that only exercise one backend.
    pub fn shared_only(shared: SharedCasBackend) -> Self {
        Self {
            shared,
            public: None,
            tenants: RwLock::new(HashMap::new()),
            tenant_blob_stores: RwLock::new(HashMap::new()),
            tenant_accounting: RwLock::new(HashMap::new()),
        }
    }

    /// Store routing [`Tenant::shared`] to `shared` and every non-shared tenant
    /// to an isolated namespace configured by `public`.
    pub fn new(shared: SharedCasBackend, public: PublicCasConfig) -> Self {
        Self {
            shared,
            public: Some(public),
            tenants: RwLock::new(HashMap::new()),
            tenant_blob_stores: RwLock::new(HashMap::new()),
            tenant_accounting: RwLock::new(HashMap::new()),
        }
    }

    async fn accounting_for(
        &self,
        tenant: &Tenant,
        initial_bytes: u64,
    ) -> Arc<Mutex<QuotaAccounting>> {
        if let Some(existing) = self.tenant_accounting.read().await.get(tenant) {
            return existing.clone();
        }
        let mut map = self.tenant_accounting.write().await;
        map.entry(tenant.clone())
            .or_insert_with(|| {
                Arc::new(Mutex::new(QuotaAccounting {
                    tracked_bytes: initial_bytes,
                    in_flight_bytes: 0,
                }))
            })
            .clone()
    }

    /// Returns the isolated public S3 blob store and its quota-enforcing
    /// writer for a non-shared `tenant`, or `None` when `tenant` is shared or
    /// no public S3 object store is configured. Never falls back to the shared
    /// CAS. Shares quota accounting with [`Self::for_tenant`].
    pub async fn public_blob_store_for_tenant(
        &self,
        tenant: &Tenant,
    ) -> Option<(Arc<ObjectStoreBackend>, SharedCasBackend)> {
        if tenant.is_shared() {
            return None;
        }
        let public = self.public.as_ref()?;
        let parent = public.remote.as_ref()?;
        if let Some(existing) = self.tenant_blob_stores.read().await.get(tenant) {
            return Some(existing.clone());
        }
        let accounting = self.accounting_for(tenant, 0).await;
        let mut stores = self.tenant_blob_stores.write().await;
        if let Some(existing) = stores.get(tenant) {
            return Some(existing.clone());
        }
        let remote = Arc::new(parent.child(tenant.as_str()));
        let static_limit = public.byte_limits.limit_bytes(tenant);
        let writer: SharedCasBackend = Arc::new(QuotaCasBackend::with_accounting(
            tenant.clone(),
            remote.clone(),
            static_limit,
            public.dynamic_limit.clone(),
            false,
            accounting,
        ));
        let entry = (remote, writer);
        stores.insert(tenant.clone(), entry.clone());
        Some(entry)
    }

    /// The default shared CAS backend.
    pub fn shared(&self) -> &SharedCasBackend {
        &self.shared
    }

    /// Resolves the isolated [`CasBackend`] for `tenant`, lazily opening its
    /// dedicated disk/S3 namespace on first access.
    pub async fn for_tenant(&self, tenant: &Tenant) -> CasResult<SharedCasBackend> {
        if tenant.is_shared() {
            return Ok(self.shared.clone());
        }
        let Some(public) = &self.public else {
            return Ok(self.shared.clone());
        };
        if let Some(existing) = self.tenants.read().await.get(tenant) {
            return Ok(existing.clone());
        }

        let mut tenants = self.tenants.write().await;
        if let Some(existing) = tenants.get(tenant) {
            return Ok(existing.clone());
        }
        let backend = self.open_tenant_backend(public, tenant).await?;
        tenants.insert(tenant.clone(), backend.clone());
        Ok(backend)
    }

    /// Resolves the backend for `namespace`.
    pub async fn for_namespace(&self, namespace: &CasNamespace) -> CasResult<SharedCasBackend> {
        match namespace {
            CasNamespace::Shared => Ok(self.shared.clone()),
            CasNamespace::Tenant(tenant) => self.for_tenant(tenant).await,
        }
    }

    async fn open_tenant_backend(
        &self,
        public: &PublicCasConfig,
        tenant: &Tenant,
    ) -> CasResult<SharedCasBackend> {
        let remote = public
            .remote
            .as_ref()
            .map(|parent| Arc::new(parent.child(tenant.as_str())));
        let use_disk =
            public.disk_dir.is_some() && (public.disk_max_bytes_per_tenant > 0 || remote.is_none());

        let authoritative_inner_size = remote.is_none();
        let inner: SharedCasBackend = if use_disk {
            let root = public
                .disk_dir
                .as_ref()
                .expect("disk_dir checked")
                .join(tenant.as_str());
            let disk = Arc::new(
                DiskBackend::with_max_size_bytes(root, public.disk_max_bytes_per_tenant).await?,
            );
            disk.warm_up().await?;
            match remote {
                Some(remote) => {
                    let mut tiered = TieredBackend::new(disk, remote);
                    if let Some(metrics) = &public.metrics {
                        tiered = tiered.with_metrics(metrics.clone());
                    }
                    if let Some(after) = public.refresh_after {
                        tiered = tiered.with_remote_renewal(after);
                    }
                    Arc::new(tiered)
                }
                None => disk,
            }
        } else if let Some(remote) = remote {
            remote
        } else {
            return Err(CasError::Storage(format!(
                "no public CAS disk directory or object store configured for tenant {tenant}"
            )));
        };

        let static_limit = public.byte_limits.limit_bytes(tenant);
        let accounting = self.accounting_for(tenant, inner.size_bytes()).await;
        Ok(Arc::new(QuotaCasBackend::with_accounting(
            tenant.clone(),
            inner,
            static_limit,
            public.dynamic_limit.clone(),
            authoritative_inner_size,
            accounting,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use object_store::ObjectStore;
    use tempfile::TempDir;

    #[tokio::test]
    async fn shared_and_tenant_cas_namespaces_are_completely_disjoint_on_disk_and_s3() {
        let dir = TempDir::new().unwrap();
        let shared_object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let public_object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let shared_disk = Arc::new(
            DiskBackend::with_max_size_bytes(dir.path().join("shared-cas"), 1024 * 1024)
                .await
                .unwrap(),
        );
        let shared_remote = Arc::new(ObjectStoreBackend::new(shared_object_store.clone(), "prod"));
        let shared_tiered: SharedCasBackend =
            Arc::new(TieredBackend::new(shared_disk.clone(), shared_remote));

        let public_remote = Arc::new(ObjectStoreBackend::new(public_object_store.clone(), ""));
        let public_config = PublicCasConfig {
            disk_dir: Some(dir.path().join("public-cas")),
            disk_max_bytes_per_tenant: 1024 * 1024,
            remote: Some(public_remote),
            byte_limits: TenantCasLimits::default(),
            dynamic_limit: None,
            refresh_after: None,
            metrics: None,
        };
        let store = CasStore::new(shared_tiered, public_config);

        let shared = Tenant::shared();
        let repo_a = Tenant::parse("gh-rules-vite").unwrap();
        let repo_b = Tenant::parse("gh-gazelle-rules-py").unwrap();

        let shared_blob = Bytes::from_static(b"internal-build-secret");
        let shared_digest = DigestInfo::from_bytes(&shared_blob);
        store
            .for_tenant(&shared)
            .await
            .unwrap()
            .write(&shared_digest, shared_blob.clone())
            .await
            .unwrap();

        let repo_a_blob = Bytes::from_static(b"public-repo-a-artifact");
        let repo_a_digest = DigestInfo::from_bytes(&repo_a_blob);
        store
            .for_tenant(&repo_a)
            .await
            .unwrap()
            .write(&repo_a_digest, repo_a_blob.clone())
            .await
            .unwrap();

        let cas_shared = store.for_tenant(&shared).await.unwrap();
        let cas_a = store.for_tenant(&repo_a).await.unwrap();
        let cas_b = store.for_tenant(&repo_b).await.unwrap();

        assert_eq!(
            cas_shared.read(&shared_digest).await.unwrap(),
            Some(shared_blob)
        );
        assert_eq!(cas_shared.read(&repo_a_digest).await.unwrap(), None);
        assert_eq!(
            cas_shared
                .find_missing(&[shared_digest, repo_a_digest])
                .await
                .unwrap(),
            vec![repo_a_digest]
        );

        assert_eq!(cas_a.read(&repo_a_digest).await.unwrap(), Some(repo_a_blob));
        assert_eq!(cas_a.read(&shared_digest).await.unwrap(), None);
        assert_eq!(
            cas_a
                .find_missing(&[shared_digest, repo_a_digest])
                .await
                .unwrap(),
            vec![shared_digest]
        );

        assert_eq!(cas_b.read(&shared_digest).await.unwrap(), None);
        assert_eq!(cas_b.read(&repo_a_digest).await.unwrap(), None);

        let shared_keys: Vec<String> = shared_object_store
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            shared_keys,
            vec![format!("prod/cas/{}", shared_digest.hash_to_string())],
            "shared S3 key layout must remain prod/cas/<sha256>"
        );

        let public_keys: Vec<String> = public_object_store
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            public_keys,
            vec![format!(
                "gh-rules-vite/cas/{}",
                repo_a_digest.hash_to_string()
            )],
            "public S3 keys must live under <tenant>/cas/<sha256> in the separate bucket"
        );
    }

    #[tokio::test]
    async fn tenant_cas_quota_rejects_excess_without_evicting_shared_cas() {
        let dir = TempDir::new().unwrap();
        let shared_disk = Arc::new(
            DiskBackend::with_max_size_bytes(dir.path().join("shared-cas"), 1024 * 1024)
                .await
                .unwrap(),
        );
        shared_disk.warm_up().await.unwrap();

        let (byte_limits, invalid) = TenantCasLimits::parse("gh-rules-vite=100");
        assert!(invalid.is_empty());
        let mut public_config = PublicCasConfig::disk(dir.path().join("public-cas"), 1024);
        public_config.byte_limits = byte_limits;

        let store = CasStore::new(shared_disk.clone(), public_config);
        let shared = Tenant::shared();
        let repo_a = Tenant::parse("gh-rules-vite").unwrap();
        let repo_b = Tenant::parse("gh-other").unwrap();

        let shared_blob = Bytes::from(vec![b's'; 512]);
        let shared_digest = DigestInfo::from_bytes(&shared_blob);
        store
            .for_tenant(&shared)
            .await
            .unwrap()
            .write(&shared_digest, shared_blob.clone())
            .await
            .unwrap();

        let cas_a = store.for_tenant(&repo_a).await.unwrap();
        let first = Bytes::from(vec![b'a'; 60]);
        let first_digest = DigestInfo::from_bytes(&first);
        cas_a.write(&first_digest, first.clone()).await.unwrap();

        cas_a
            .write(&first_digest, first.clone())
            .await
            .expect("re-uploading an existing blob must not double-count quota");

        let mismatched_digest = DigestInfo::new(&"f".repeat(64), 30).unwrap();
        assert!(matches!(
            cas_a
                .write(&mismatched_digest, Bytes::from(vec![b'x'; 30]))
                .await,
            Err(CasError::DigestMismatch { .. })
        ));

        let fits_after_rollback = Bytes::from(vec![b'b'; 40]);
        let fits_digest = DigestInfo::from_bytes(&fits_after_rollback);
        cas_a
            .write(&fits_digest, fits_after_rollback)
            .await
            .expect("failed upload must release reserved quota bytes");

        let overflow = Bytes::from(vec![b'c'; 10]);
        let overflow_digest = DigestInfo::from_bytes(&overflow);
        let err = cas_a.write(&overflow_digest, overflow).await.unwrap_err();
        assert!(matches!(
            err,
            CasError::QuotaExceeded {
                limit_bytes: 100,
                ..
            }
        ));

        let repo_b_blob = Bytes::from(vec![b'd'; 200]);
        let repo_b_digest = DigestInfo::from_bytes(&repo_b_blob);
        store
            .for_tenant(&repo_b)
            .await
            .unwrap()
            .write(&repo_b_digest, repo_b_blob)
            .await
            .expect("quota on one tenant must not block another tenant");

        assert_eq!(
            shared_disk.read(&shared_digest).await.unwrap(),
            Some(shared_blob),
            "public tenant activity must never evict shared CAS blobs"
        );
    }

    #[tokio::test]
    async fn disk_only_quota_reconciles_after_lru_eviction() {
        let dir = TempDir::new().unwrap();
        let shared_disk = Arc::new(
            DiskBackend::with_max_size_bytes(dir.path().join("shared-cas"), 1024)
                .await
                .unwrap(),
        );
        let (byte_limits, invalid) = TenantCasLimits::parse("gh-rules-vite=100");
        assert!(invalid.is_empty());
        let mut public_config = PublicCasConfig::disk(dir.path().join("public-cas"), 80);
        public_config.byte_limits = byte_limits;

        let store = CasStore::new(shared_disk, public_config);
        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        let cas = store.for_tenant(&tenant).await.unwrap();

        let blob_1 = Bytes::from(vec![b'1'; 50]);
        let digest_1 = DigestInfo::from_bytes(&blob_1);
        cas.write(&digest_1, blob_1).await.unwrap();

        let blob_2 = Bytes::from(vec![b'2'; 50]);
        let digest_2 = DigestInfo::from_bytes(&blob_2);
        cas.write(&digest_2, blob_2).await.unwrap();
        assert_eq!(
            cas.size_bytes(),
            50,
            "80-byte disk cap must evict the older 50-byte blob"
        );

        let blob_3 = Bytes::from(vec![b'3'; 40]);
        let digest_3 = DigestInfo::from_bytes(&blob_3);
        cas.write(&digest_3, blob_3)
            .await
            .expect("after LRU eviction on disk, new writes within budget must succeed");

        let blob_4 = Bytes::from(vec![b'4'; 70]);
        let digest_4 = DigestInfo::from_bytes(&blob_4);
        let err = cas.write(&digest_4, blob_4).await.unwrap_err();
        assert!(matches!(
            err,
            CasError::QuotaExceeded {
                limit_bytes: 100,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn public_blob_store_isolates_tenants_enforces_quota_and_never_touches_shared() {
        let dir = TempDir::new().unwrap();
        let shared_object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let public_object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let shared_disk = Arc::new(
            DiskBackend::with_max_size_bytes(dir.path().join("shared-cas"), 1024 * 1024)
                .await
                .unwrap(),
        );
        let shared_remote = Arc::new(ObjectStoreBackend::new(shared_object_store.clone(), "prod"));
        let shared_tiered: SharedCasBackend =
            Arc::new(TieredBackend::new(shared_disk, shared_remote));

        let public_remote = Arc::new(ObjectStoreBackend::new(public_object_store.clone(), "pub"));
        let (byte_limits, invalid) = TenantCasLimits::parse("gh-a=16");
        assert!(invalid.is_empty());
        let mut public_config = PublicCasConfig::s3_only(public_remote);
        public_config.byte_limits = byte_limits;

        let store = CasStore::new(shared_tiered, public_config);
        assert!(store
            .public_blob_store_for_tenant(&Tenant::shared())
            .await
            .is_none());

        let tenant_a = Tenant::parse("gh-a").unwrap();
        let tenant_b = Tenant::parse("gh-b").unwrap();
        let (remote_a, writer_a) = store
            .public_blob_store_for_tenant(&tenant_a)
            .await
            .expect("tenant A must get a public blob store");
        let (remote_b, _writer_b) = store
            .public_blob_store_for_tenant(&tenant_b)
            .await
            .expect("tenant B must get a public blob store");

        let small = Bytes::from_static(b"chunk-a-01");
        let small_digest = DigestInfo::from_bytes(&small);
        writer_a.write(&small_digest, small).await.unwrap();

        assert!(remote_a.contains(&small_digest).await.unwrap());
        assert!(!remote_b.contains(&small_digest).await.unwrap());

        let shared_keys: Vec<_> = shared_object_store.list(None).try_collect().await.unwrap();
        assert!(
            shared_keys.is_empty(),
            "shared S3 bucket must stay completely untouched"
        );
        let public_keys: Vec<String> = public_object_store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .map(|meta| meta.location.to_string())
            .collect();
        assert_eq!(public_keys.len(), 1);
        assert!(
            public_keys[0].starts_with("pub/gh-a/cas/"),
            "unexpected public S3 key: {}",
            public_keys[0]
        );

        let over_quota = Bytes::from_static(b"chunk-a-over-limit");
        let over_digest = DigestInfo::from_bytes(&over_quota);
        let err = writer_a.write(&over_digest, over_quota).await.unwrap_err();
        assert!(matches!(
            err,
            CasError::QuotaExceeded {
                limit_bytes: 16,
                ..
            }
        ));

        let cas_a = store.for_tenant(&tenant_a).await.unwrap();
        let grpc_over = Bytes::from_static(b"7777777");
        let grpc_over_digest = DigestInfo::from_bytes(&grpc_over);
        let err = cas_a.write(&grpc_over_digest, grpc_over).await.unwrap_err();
        assert!(
            matches!(
                err,
                CasError::QuotaExceeded {
                    limit_bytes: 16,
                    ..
                }
            ),
            "for_tenant must share quota accounting with public_blob_store_for_tenant"
        );

        cas_a.delete(&small_digest).await.unwrap();

        let after_gc = Bytes::from_static(b"chunk-a-after-gc");
        let after_gc_digest = DigestInfo::from_bytes(&after_gc);
        writer_a
            .write(&after_gc_digest, after_gc)
            .await
            .expect("delete via for_tenant must reclaim quota for public_blob_store_for_tenant");
    }
}
