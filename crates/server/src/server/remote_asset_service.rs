//! Remote Asset API (`build.bazel.remote.asset.v1.Fetch`), the gRPC
//! counterpart of the HTTP `/proxy/` routes, used by Bazel's
//! `--experimental_remote_downloader`.
//!
//! The server fetches the URI itself, places the artifact in the CAS and
//! answers with its digest only. When the blob is already cached, Bazel
//! transfers nothing; unlike the HTTP path, the bytes never travel to the
//! runner unless an action needs them.
//!
//! Both paths share one [`PullThroughCache`]: a fetch through either warms the
//! other, and concurrent requests for the same URL are coalesced across them.
//! A fetch whose qualifiers carry HTTP headers (credentials) is cached apart,
//! per tenant, and never served to the other path or to another tenant. A
//! later fetch of the same tenant without headers is served from it: the
//! tenant's own token already admits every one of its callers, and the warm
//! image producer replays the CI jobs' builds without their GitLab job token
//! (it got 401 from the package registry on every round, and every job
//! refetched those repos).

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use futures::stream::StreamExt;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use tokio::io::AsyncReadExt;
use tonic::{Code, Request, Response, Status};
use tracing::{info, warn};

use crate::server::auth::{PublicTenantFn, TenantDisabledFn};
use rbe_core::principal::Principal;
use rbe_core::tenant::{request_tenant, Tenant};
use rbe_core::types::DigestInfo;
use rbe_metrics::Metrics;
use rbe_proto::build::bazel::remote::asset::v1::fetch_server::{Fetch, FetchServer};
use rbe_proto::build::bazel::remote::asset::v1::{
    FetchBlobRequest, FetchBlobResponse, FetchDirectoryRequest, FetchDirectoryResponse, Qualifier,
};
use rbe_proto::build::bazel::remote::execution::v2::Digest;
use rbe_proxy::classifier::{classify, AssetClass};
use rbe_proxy::config::is_private_host;
use rbe_proxy::error::ProxyError;
use rbe_proxy::fetcher::parse_proxy_path;
use rbe_proxy::store::BlobMeta;
use rbe_proxy::PullThroughCache;
use rbe_storage::cas::backends::{DiskBackend, TieredBackend};
use rbe_storage::cas::{CasError, CasStore};

const SERVICE_NAME: &str = "RemoteAsset";
const STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Qualifier Bazel uses to pin the expected content hash, as an SRI string
/// (`sha256-<base64>`). Treated as advisory input to verify against, not as a
/// requirement — Bazel re-checks the hash client-side regardless.
const QUALIFIER_CHECKSUM_SRI: &str = "checksum.sri";

/// `http_header:<name>`, applies to every URI in the request.
const QUALIFIER_HTTP_HEADER_PREFIX: &str = "http_header:";

/// `http_header_url:<index>:<name>`, bound to one URI; wins over the generic form.
const QUALIFIER_HTTP_HEADER_URL_PREFIX: &str = "http_header_url:";

/// `Fetch` over the pull-through cache, promoting fetched artifacts into the CAS.
pub struct RemoteAssetService {
    cache: Arc<PullThroughCache>,
    public_cache: Option<Arc<PullThroughCache>>,
    cas: Arc<DiskBackend>,
    cas_store: Option<Arc<CasStore>>,
    tiers: Option<Arc<TieredBackend>>,
    tenant_disabled: Option<TenantDisabledFn>,
    public_tenant: Option<PublicTenantFn>,
    metrics: Arc<Metrics>,
}

impl RemoteAssetService {
    pub fn new(cache: Arc<PullThroughCache>, cas: Arc<DiskBackend>, metrics: Arc<Metrics>) -> Self {
        Self {
            cache,
            public_cache: None,
            cas,
            cas_store: None,
            tiers: None,
            tenant_disabled: None,
            public_tenant: None,
            metrics,
        }
    }

    /// Publishes every fetched blob to the remote tier of `tiers` too. Bazel
    /// fetches and downloads on separate channels, which can reach
    /// different replicas: one with the blob only on its own disk would
    /// leave the other answering NOT_FOUND.
    pub fn with_remote_tier(mut self, tiers: Arc<TieredBackend>) -> Self {
        self.tiers = Some(tiers);
        self
    }

    /// Dedicated fail-closed pull-through cache used for public GitHub OIDC
    /// tenants, keeping their egress policy and disk budget isolated from the
    /// shared proxy cache.
    pub fn with_public_cache(mut self, public_cache: Arc<PullThroughCache>) -> Self {
        self.public_cache = Some(public_cache);
        self
    }

    /// Multi-tenant CAS store used to route non-shared tenants into their
    /// isolated public CAS namespace and enforce per-tenant byte quotas.
    pub fn with_cas_store(mut self, cas_store: Arc<CasStore>) -> Self {
        self.cas_store = Some(cas_store);
        self
    }

    /// Live kill-switch predicate for refusing disabled tenants.
    pub fn with_tenant_disabled(mut self, check: TenantDisabledFn) -> Self {
        self.tenant_disabled = Some(check);
        self
    }

    /// Predicate identifying public GitHub OIDC tenants subject to strict
    /// downloader guardrails.
    pub fn with_public_tenant(mut self, check: PublicTenantFn) -> Self {
        self.public_tenant = Some(check);
        self
    }

    pub fn into_service(self) -> FetchServer<Self> {
        FetchServer::new(self)
    }

    fn is_public_request(&self, request: &Request<FetchBlobRequest>, tenant: &Tenant) -> bool {
        request
            .extensions()
            .get::<Principal>()
            .is_some_and(|principal| principal.issuer.is_github())
            || self
                .public_tenant
                .as_ref()
                .is_some_and(|check| check(tenant))
    }

    /// What a fetch by `tenant` without credentials reads before going
    /// upstream: the shared cache, then the tenant's own, which its fetches
    /// with credentials filled. The shared tenant is every caller when
    /// tenancy is off, so its scope counts as its own too. `None` when
    /// neither holds `uri` or the fetch carries headers, so
    /// [`PullThroughCache::resolve`] runs under [`cache_scope`] as before.
    async fn cached_for<'a>(
        &self,
        uri: &str,
        tenant: &'a Tenant,
        headers: &HeaderMap,
    ) -> Result<Option<(Option<&'a str>, Arc<BlobMeta>)>, ProxyError> {
        if !headers.is_empty() {
            return Ok(None);
        }
        if let Some(meta) = self.cache.cached(uri, None).await? {
            return Ok(Some((None, meta)));
        }
        let scope = Some(tenant.as_str());
        Ok(self
            .cache
            .cached(uri, scope)
            .await?
            .map(|meta| (scope, meta)))
    }

    /// Fetches one URI through the pull-through cache, verifies it against
    /// `expected` when given, and hardlinks the cached file into the CAS.
    ///
    /// A URI that points back at this server's own `/proxy/` route is first
    /// unwrapped to the upstream URL it proxies, so the artifact is cached
    /// under one key regardless of which path requested it, and fetched
    /// without the headers Bazel attached to it (see [`upstream_request`]).
    async fn fetch_one(
        &self,
        uri: &str,
        tenant: &Tenant,
        expected: Option<&ExpectedChecksum>,
        headers: &HeaderMap,
    ) -> Result<Digest, ProxyError> {
        if !self.cache.config().enabled {
            return Err(ProxyError::Storage("pull-through proxy is disabled".into()));
        }

        let (uri, headers) = upstream_request(uri, headers);
        let headers = &headers;
        let host =
            uri_host(&uri).ok_or_else(|| ProxyError::BadRequest(format!("no host in {uri}")))?;
        if !self.cache.config().is_host_allowed(&host) {
            return Err(ProxyError::HostNotAllowed(host));
        }

        if expected.is_none() && classify(&uri) == AssetClass::Volatile {
            let blob = self.cache.fetch_volatile(&uri, headers).await?;
            return self
                .promote_for_tenant(tenant, &uri, &blob.meta, blob.path())
                .await;
        }

        let (scope, meta) = match self.cached_for(&uri, tenant, headers).await? {
            Some(found) => found,
            None => {
                let scope = cache_scope(tenant, headers);
                let meta = self
                    .cache
                    .resolve(&uri, scope, expected.map(|e| e.hex.as_str()), headers)
                    .await?;
                (scope, meta)
            }
        };

        if let Some(expected) = expected {
            if !expected.matches(&meta.sha256_hex) {
                return Err(ProxyError::ChecksumMismatch {
                    url: uri.to_string(),
                    expected: expected.hex.clone(),
                    actual: meta.sha256_hex.clone(),
                });
            }
        }

        let key = rbe_proxy::store::ProxyStore::scoped_key(&uri, scope);
        self.promote_for_tenant(tenant, &uri, &meta, &self.cache.blob_path(&key))
            .await
    }

    /// Strict fetch path for public GitHub OIDC tenants: requires `https://`,
    /// no userinfo, no `/proxy/` unwrapping, exact allow-listed public host,
    /// mandatory SHA-256 `checksum.sri`, isolated public pull-through cache,
    /// and promotion exclusively into `cas_store.for_tenant(tenant)`.
    async fn fetch_one_public(
        &self,
        public_cache: &Arc<PullThroughCache>,
        uri: &str,
        tenant: &Tenant,
        expected: &ExpectedChecksum,
    ) -> Result<(Digest, bool), ProxyError> {
        let parsed = reqwest::Url::parse(uri)
            .map_err(|_| ProxyError::BadRequest(format!("invalid upstream URL: {uri}")))?;
        if parsed.scheme() != "https" {
            return Err(ProxyError::BadRequest(format!(
                "public remote downloader requires https:// URI: {uri}"
            )));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(ProxyError::BadRequest(format!(
                "credentials are not accepted in URI authority: {uri}"
            )));
        }
        let host = parsed
            .host_str()
            .map(str::to_ascii_lowercase)
            .ok_or_else(|| ProxyError::BadRequest(format!("no host in {uri}")))?;
        if !public_cache.config().is_host_allowed(&host) {
            return Err(ProxyError::HostNotAllowed(host));
        }

        let (meta, from_cache) = public_cache
            .resolve_with_hit(uri, None, Some(expected.hex.as_str()), &HeaderMap::new())
            .await?;

        if !expected.matches(&meta.sha256_hex) {
            return Err(ProxyError::ChecksumMismatch {
                url: uri.to_string(),
                expected: expected.hex.clone(),
                actual: meta.sha256_hex.clone(),
            });
        }

        let key = rbe_proxy::store::ProxyStore::scoped_key(uri, None);
        let digest = self
            .promote_public_tenant(tenant, uri, &meta, &public_cache.blob_path(&key))
            .await?;
        Ok((digest, from_cache))
    }

    async fn fetch_blob_public(
        &self,
        tenant: &Tenant,
        request: FetchBlobRequest,
        expected: Option<ExpectedChecksum>,
        started: Instant,
    ) -> Result<Response<FetchBlobResponse>, Status> {
        let reject = |code: Code, message: String, outcome: &str| {
            self.metrics
                .record_tenant_remote_asset_fetch(tenant, outcome, 0);
            self.metrics
                .record_grpc_request(SERVICE_NAME, "FetchBlob", started.elapsed(), "error");
            Ok(Response::new(FetchBlobResponse {
                status: Some(rbe_proto::google::rpc::Status {
                    code: code as i32,
                    message,
                    details: Vec::new(),
                }),
                uri: request.uris.first().cloned().unwrap_or_default(),
                qualifiers: request.qualifiers.clone(),
                expires_at: None,
                blob_digest: None,
                digest_function: request.digest_function,
            }))
        };

        let Some(public_cache) = &self.public_cache else {
            return reject(
                Code::FailedPrecondition,
                "public remote downloader is not configured".into(),
                "rejected_disabled",
            );
        };
        if !public_cache.config().enabled {
            return reject(
                Code::FailedPrecondition,
                "public remote downloader is disabled".into(),
                "rejected_disabled",
            );
        }
        let Some(expected) = expected else {
            return reject(
                Code::InvalidArgument,
                "public remote downloader requires a valid sha256 checksum.sri qualifier".into(),
                "rejected_no_checksum",
            );
        };
        if has_http_header_qualifier(&request.qualifiers) {
            return reject(
                Code::InvalidArgument,
                "public remote downloader does not accept http_header qualifiers".into(),
                "rejected_headers",
            );
        }

        let mut last_error = None;
        for uri in &request.uris {
            match self
                .fetch_one_public(public_cache, uri, tenant, &expected)
                .await
            {
                Ok((digest, from_cache)) => {
                    let outcome = if from_cache {
                        "cache_hit"
                    } else {
                        "upstream_fetch"
                    };
                    let bytes = u64::try_from(digest.size_bytes).unwrap_or(0);
                    self.metrics
                        .record_tenant_remote_asset_fetch(tenant, outcome, bytes);
                    self.metrics.record_grpc_request(
                        SERVICE_NAME,
                        "FetchBlob",
                        started.elapsed(),
                        "ok",
                    );
                    return Ok(Response::new(FetchBlobResponse {
                        status: Some(ok_status()),
                        uri: uri.clone(),
                        qualifiers: request.qualifiers.clone(),
                        expires_at: None,
                        blob_digest: Some(digest),
                        digest_function: request.digest_function,
                    }));
                }
                Err(e) => {
                    warn!(tenant = tenant.as_str(), uri, error = %e, "public FetchBlob mirror failed");
                    last_error = Some(e);
                }
            }
        }

        let error = last_error.expect("uris was checked to be non-empty");
        self.metrics
            .record_tenant_remote_asset_fetch(tenant, public_error_outcome(&error), 0);
        self.metrics
            .record_grpc_request(SERVICE_NAME, "FetchBlob", started.elapsed(), "error");

        Ok(Response::new(FetchBlobResponse {
            status: Some(error_status(&error)),
            uri: request.uris.first().cloned().unwrap_or_default(),
            qualifiers: request.qualifiers,
            expires_at: None,
            blob_digest: None,
            digest_function: request.digest_function,
        }))
    }

    async fn promote_for_tenant(
        &self,
        tenant: &Tenant,
        uri: &str,
        meta: &BlobMeta,
        path: &std::path::Path,
    ) -> Result<Digest, ProxyError> {
        if !tenant.is_shared() {
            if let Some(cas_store) = &self.cas_store {
                return self
                    .promote_to_cas_store(cas_store, tenant, uri, meta, path)
                    .await;
            }
        }
        self.promote(uri, meta, path).await
    }

    async fn promote_public_tenant(
        &self,
        tenant: &Tenant,
        uri: &str,
        meta: &BlobMeta,
        path: &std::path::Path,
    ) -> Result<Digest, ProxyError> {
        if tenant.is_shared() {
            return Err(ProxyError::Storage(
                "public remote downloader refuses shared CAS namespace".into(),
            ));
        }
        let Some(cas_store) = &self.cas_store else {
            return Err(ProxyError::Storage(
                "public remote downloader requires isolated CasStore".into(),
            ));
        };
        self.promote_to_cas_store(cas_store, tenant, uri, meta, path)
            .await
    }

    /// Streams the verified file at `path` into `tenant`'s isolated CAS backend
    /// unless `digest` is already present, enforcing [`QuotaCasBackend`].
    async fn promote_to_cas_store(
        &self,
        cas_store: &CasStore,
        tenant: &Tenant,
        uri: &str,
        meta: &BlobMeta,
        path: &std::path::Path,
    ) -> Result<Digest, ProxyError> {
        let digest = DigestInfo::new(&meta.sha256_hex, meta.size as i64)
            .map_err(|e| ProxyError::Storage(format!("invalid digest for {uri}: {e}")))?;
        let backend = cas_store
            .for_tenant(tenant)
            .await
            .map_err(|e| map_cas_error(uri, e))?;
        if !backend
            .contains(&digest)
            .await
            .map_err(|e| map_cas_error(uri, e))?
        {
            let file = tokio::fs::File::open(path).await?;
            let stream = futures::stream::try_unfold(file, |mut file| async move {
                let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
                match file.read(&mut buf).await {
                    Ok(0) => Ok(None),
                    Ok(n) => {
                        buf.truncate(n);
                        Ok(Some((Bytes::from(buf), file)))
                    }
                    Err(e) => Err(CasError::Io(e)),
                }
            })
            .boxed();
            backend
                .write_stream(&digest, stream)
                .await
                .map_err(|e| map_cas_error(uri, e))?;
        }
        Ok(Digest {
            hash: meta.sha256_hex.clone(),
            size_bytes: meta.size as i64,
        })
    }

    /// Hardlinks the file at `path`, whose contents `meta` describes, into
    /// the shared CAS and publishes it to the remote tier.
    async fn promote(
        &self,
        uri: &str,
        meta: &BlobMeta,
        path: &std::path::Path,
    ) -> Result<Digest, ProxyError> {
        let digest = DigestInfo::new(&meta.sha256_hex, meta.size as i64)
            .map_err(|e| ProxyError::Storage(format!("invalid digest for {uri}: {e}")))?;

        self.cas
            .adopt_link(&digest, path)
            .await
            .map_err(|e| ProxyError::Storage(format!("promoting {uri} into CAS: {e}")))?;
        if let Some(tiers) = &self.tiers {
            tiers.publish(&digest).await.map_err(|e| {
                ProxyError::Storage(format!("publishing {uri} to the remote CAS tier: {e}"))
            })?;
        }

        Ok(Digest {
            hash: meta.sha256_hex.clone(),
            size_bytes: meta.size as i64,
        })
    }
}

fn map_cas_error(uri: &str, error: CasError) -> ProxyError {
    match error {
        CasError::QuotaExceeded { .. } => ProxyError::QuotaExceeded(error.to_string()),
        other => ProxyError::Storage(format!("promoting {uri} into tenant CAS: {other}")),
    }
}

fn has_http_header_qualifier(qualifiers: &[Qualifier]) -> bool {
    qualifiers.iter().any(|q| {
        q.name.starts_with(QUALIFIER_HTTP_HEADER_PREFIX)
            || q.name.starts_with(QUALIFIER_HTTP_HEADER_URL_PREFIX)
    })
}

fn public_error_outcome(error: &ProxyError) -> &'static str {
    match error {
        ProxyError::HostNotAllowed(_) => "rejected_host",
        ProxyError::QuotaExceeded(_) => "rejected_quota",
        ProxyError::ChecksumMismatch { .. } => "rejected_checksum",
        ProxyError::BadRequest(_) => "rejected_bad_request",
        _ => "upstream_error",
    }
}

#[tonic::async_trait]
impl Fetch for RemoteAssetService {
    /// Fetches the asset from the first of `uris` that succeeds; the URIs are
    /// mirrors of one asset and are tried in order.
    ///
    /// Failure of every mirror is reported in the response `status`, not as
    /// a gRPC error: an unsatisfiable fetch is a valid answer, and Bazel
    /// falls back to downloading directly when it receives one.
    async fn fetch_blob(
        &self,
        request: Request<FetchBlobRequest>,
    ) -> Result<Response<FetchBlobResponse>, Status> {
        let started = Instant::now();
        let tenant = request_tenant(&request, &request.get_ref().instance_name)?;
        if self
            .tenant_disabled
            .as_ref()
            .is_some_and(|check| check(&tenant))
        {
            return Err(Status::permission_denied(format!(
                "tenant {} is disabled",
                tenant.as_str()
            )));
        }
        let is_public = self.is_public_request(&request, &tenant);
        self.metrics.record_tenant_request(&tenant, "remote_asset");
        let request = request.into_inner();

        if !request.qualifiers.is_empty() {
            info!(
                qualifiers = ?request.qualifiers.iter().map(|q| q.name.as_str()).collect::<Vec<_>>(),
                "FetchBlob qualifiers"
            );
        }

        if request.uris.is_empty() {
            return Err(Status::invalid_argument("FetchBlobRequest.uris is empty"));
        }

        let expected = parse_checksum_sri(&request.qualifiers);

        if is_public {
            return self
                .fetch_blob_public(&tenant, request, expected, started)
                .await;
        }

        let mut last_error = None;
        for (index, uri) in request.uris.iter().enumerate() {
            let headers = headers_for_uri(&request.qualifiers, index);
            match self
                .fetch_one(uri, &tenant, expected.as_ref(), &headers)
                .await
            {
                Ok(digest) => {
                    self.metrics.record_grpc_request(
                        SERVICE_NAME,
                        "FetchBlob",
                        started.elapsed(),
                        "ok",
                    );
                    return Ok(Response::new(FetchBlobResponse {
                        status: Some(ok_status()),
                        uri: uri.clone(),
                        qualifiers: request.qualifiers.clone(),
                        expires_at: None,
                        blob_digest: Some(digest),
                        digest_function: request.digest_function,
                    }));
                }
                Err(e) => {
                    warn!(uri, error = %e, "FetchBlob mirror failed");
                    last_error = Some(e);
                }
            }
        }

        let error = last_error.expect("uris was checked to be non-empty");
        self.metrics
            .record_grpc_request(SERVICE_NAME, "FetchBlob", started.elapsed(), "error");

        Ok(Response::new(FetchBlobResponse {
            status: Some(error_status(&error)),
            uri: request.uris.first().cloned().unwrap_or_default(),
            qualifiers: request.qualifiers,
            expires_at: None,
            blob_digest: None,
            digest_function: request.digest_function,
        }))
    }

    /// `UNIMPLEMENTED`. Bazel's remote downloader only calls `FetchBlob`;
    /// directory assets would require unpacking archives server-side.
    async fn fetch_directory(
        &self,
        _request: Request<FetchDirectoryRequest>,
    ) -> Result<Response<FetchDirectoryResponse>, Status> {
        Err(Status::unimplemented(
            "FetchDirectory is not supported; use FetchBlob",
        ))
    }
}

/// The cache scope of a fetch for `tenant` that sends `headers`: none for a
/// public fetch, shared by every caller and by the `/proxy/` routes; the
/// tenant when headers (credentials) are sent, so the artifact is only
/// served to that tenant's fetches ([`RemoteAssetService::fetch_one`] reads
/// it for the tenant's fetches without headers too, but never writes it).
fn cache_scope<'a>(tenant: &'a Tenant, headers: &HeaderMap) -> Option<&'a str> {
    (!headers.is_empty()).then(|| tenant.as_str())
}

/// An expected content hash extracted from the request qualifiers.
#[derive(Debug, Clone)]
pub struct ExpectedChecksum {
    /// Lowercase hex SHA-256.
    pub hex: String,
}

impl ExpectedChecksum {
    fn matches(&self, actual_hex: &str) -> bool {
        self.hex.eq_ignore_ascii_case(actual_hex)
    }
}

/// Parse a `checksum.sri` qualifier into a hex SHA-256.
///
/// Subresource Integrity encodes the digest as `<alg>-<base64>`, and may list
/// several space-separated candidates. Only SHA-256 is understood; anything
/// else yields `None` so the fetch proceeds unverified rather than failing on a
/// hash this server cannot check.
pub fn parse_checksum_sri(qualifiers: &[Qualifier]) -> Option<ExpectedChecksum> {
    let raw = qualifiers
        .iter()
        .find(|q| q.name == QUALIFIER_CHECKSUM_SRI)?
        .value
        .as_str();

    raw.split_whitespace()
        .filter_map(|candidate| candidate.strip_prefix("sha256-"))
        .find_map(decode_base64)
        .filter(|bytes| bytes.len() == 32)
        .map(|bytes| ExpectedChecksum {
            hex: hex::encode(bytes),
        })
}

/// The HTTP headers Bazel attached for the URI at `index`: every
/// `http_header:<name>` qualifier, overridden by `http_header_url:<index>:<name>`
/// qualifiers for that URI. Malformed qualifiers and the headers that route
/// or frame the request ([`is_transport_header`]) are logged and dropped.
pub fn headers_for_uri(qualifiers: &[Qualifier], index: usize) -> HeaderMap {
    let mut headers = HeaderMap::new();

    for qualifier in qualifiers {
        if let Some(name) = qualifier.name.strip_prefix(QUALIFIER_HTTP_HEADER_PREFIX) {
            insert_header(&mut headers, name, &qualifier.value);
        }
    }

    for qualifier in qualifiers {
        let Some(rest) = qualifier
            .name
            .strip_prefix(QUALIFIER_HTTP_HEADER_URL_PREFIX)
        else {
            continue;
        };
        let Some((position, name)) = rest.split_once(':') else {
            warn!(qualifier = %qualifier.name, "malformed http_header_url qualifier");
            continue;
        };
        let Ok(position) = position.parse::<usize>() else {
            warn!(qualifier = %qualifier.name, "malformed http_header_url qualifier");
            continue;
        };
        if position == index {
            insert_header(&mut headers, name, &qualifier.value);
        }
    }

    headers
}

fn insert_header(headers: &mut HeaderMap, name: &str, value: &str) {
    match (
        HeaderName::from_bytes(name.as_bytes()),
        HeaderValue::from_str(value),
    ) {
        (Ok(name), _) if is_transport_header(&name) => {
            warn!(%name, "dropping qualifier that sets a transport header")
        }
        (Ok(name), Ok(value)) => {
            headers.insert(name, value);
        }
        _ => warn!(name, "dropping qualifier that is not a valid HTTP header"),
    }
}

/// Headers the fetcher owns: a client choosing them could send the request
/// for an allowed host to another virtual host behind the same address
/// (`Host`, `Forwarded`, `X-Forwarded-*`) or desynchronize its framing.
fn is_transport_header(name: &HeaderName) -> bool {
    const TRANSPORT: &[&str] = &[
        "host",
        "forwarded",
        "connection",
        "keep-alive",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "content-length",
    ];
    let name = name.as_str();
    TRANSPORT.contains(&name) || name.starts_with("x-forwarded-")
}

/// Standard base64 (RFC 4648 alphabet, padding optional); `None` on any
/// character outside the alphabet.
fn decode_base64(input: &str) -> Option<Vec<u8>> {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    let bytes = input.trim_end_matches('=').as_bytes();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    let mut accumulator: u32 = 0;
    let mut bits: u32 = 0;

    for &b in bytes {
        let value = TABLE.iter().position(|&c| c == b)? as u32;
        accumulator = (accumulator << 6) | value;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((accumulator >> bits) as u8);
        }
    }
    Some(out)
}

/// The lowercase host of a URI as the HTTP client reads it, without
/// userinfo or port; `None` when it does not parse or has no host. Parsing
/// it the way the client will is what keeps `http://169.254.169.254\x\@github.com`
/// from passing the allow-list as `github.com`.
pub fn uri_host(uri: &str) -> Option<String> {
    let parsed = reqwest::Url::parse(uri).ok()?;
    parsed.host_str().map(str::to_ascii_lowercase)
}

/// The URL and headers to fetch `uri` with. A loopback `/proxy/` URI is
/// unwrapped to its upstream and loses its headers: Bazel attaches them for
/// the host it was given, this server, so they carry the credential helper's
/// token for FerrisBuild and must never reach the upstream.
fn upstream_request(uri: &str, headers: &HeaderMap) -> (String, HeaderMap) {
    let upstream = unwrap_loopback_uri(uri);
    if upstream == uri {
        (upstream, headers.clone())
    } else {
        (upstream, HeaderMap::new())
    }
}

/// The upstream URL behind a private-host `/proxy/<host>/<path>` URI, or
/// `uri` unchanged when it is public or not a proxy route.
fn unwrap_loopback_uri(uri: &str) -> String {
    let Some(host) = uri_host(uri) else {
        return uri.to_string();
    };
    if !is_private_host(&host) {
        return uri.to_string();
    }
    let Some((_, after_scheme)) = uri.split_once("://") else {
        return uri.to_string();
    };
    let Some((_, path_query)) = after_scheme.split_once('/') else {
        return uri.to_string();
    };
    let Some(inner) = path_query.strip_prefix("proxy/") else {
        return uri.to_string();
    };
    let (path, query) = match inner.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (inner, None),
    };
    parse_proxy_path(path, query)
        .map(|(_, url)| url)
        .unwrap_or_else(|_| uri.to_string())
}

fn ok_status() -> rbe_proto::google::rpc::Status {
    rbe_proto::google::rpc::Status {
        code: Code::Ok as i32,
        message: String::new(),
        details: Vec::new(),
    }
}

/// The `google.rpc.Status` reported for a failed fetch.
fn error_status(error: &ProxyError) -> rbe_proto::google::rpc::Status {
    let code = match error {
        ProxyError::UpstreamStatus { status: 404, .. } => Code::NotFound,
        ProxyError::HostNotAllowed(_) => Code::PermissionDenied,
        ProxyError::QuotaExceeded(_) => Code::ResourceExhausted,
        ProxyError::BadRequest(_) | ProxyError::ChecksumMismatch { .. } => Code::InvalidArgument,
        ProxyError::UpstreamTimeout(_) => Code::DeadlineExceeded,
        ProxyError::UpstreamStatus { .. } | ProxyError::Upstream { .. } => Code::Unavailable,
        _ => Code::Internal,
    };
    rbe_proto::google::rpc::Status {
        code: code as i32,
        message: error.to_string(),
        details: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn qualifier(name: &str, value: &str) -> Qualifier {
        Qualifier {
            name: name.to_string(),
            value: value.to_string(),
        }
    }

    #[tokio::test]
    async fn a_tenant_reads_without_credentials_what_it_cached_with_them() {
        use rbe_proxy::config::ProxyConfig;
        use rbe_proxy::store::{now_unix, ProxyStore};
        let dir = tempfile::TempDir::new().unwrap();
        let config = ProxyConfig {
            dir: dir.path().join("proxy"),
            ..Default::default()
        };
        let url = "https://code.example.com/api/v4/projects/1/packages/generic/sdks/1/sdks.tar.gz";
        let store = ProxyStore::new(&config).await.unwrap();
        let mut writer = store.begin_write().await.unwrap();
        writer.write_chunk(b"sdk").await.unwrap();
        let blob = writer.finish().await.unwrap();
        let meta = BlobMeta {
            url: url.to_string(),
            size: blob.size,
            sha256_hex: blob.sha256_hex.clone(),
            content_type: None,
            etag: None,
            fetched_at_unix: now_unix(),
            immutable: true,
            downloads: 0,
        };
        store
            .commit(&ProxyStore::scoped_key(url, Some("acme")), blob, &meta)
            .await
            .unwrap();
        let metrics = Arc::new(Metrics::new());
        let cache = PullThroughCache::new(config, metrics.clone())
            .await
            .unwrap();
        cache.warm_up().await.unwrap();
        let cas = Arc::new(DiskBackend::new(dir.path().join("cas")).await.unwrap());
        let service = RemoteAssetService::new(cache, cas, metrics);

        let acme = Tenant::parse("acme").unwrap();
        let none = HeaderMap::new();
        let (scope, found) = service
            .cached_for(url, &acme, &none)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (scope, found.sha256_hex.as_str()),
            (Some("acme"), meta.sha256_hex.as_str())
        );
        let with = headers_for_uri(&[qualifier("http_header:Authorization", "Bearer x")], 0);
        assert!(
            service
                .cached_for(url, &acme, &with)
                .await
                .unwrap()
                .is_none(),
            "a fetch with credentials resolves under its scope as before"
        );
        let other = Tenant::parse("other").unwrap();
        assert!(service
            .cached_for(url, &other, &none)
            .await
            .unwrap()
            .is_none());
        assert!(
            service
                .cached_for(url, &Tenant::shared(), &none)
                .await
                .unwrap()
                .is_none(),
            "the shared tenant reads its own scope, not acme's"
        );

        let digest = service.fetch_one(url, &acme, None, &none).await.unwrap();
        assert_eq!(
            (digest.hash, digest.size_bytes),
            (meta.sha256_hex.clone(), 3)
        );
    }

    #[tokio::test]
    async fn without_tenancy_the_shared_scope_is_read_without_credentials_too() {
        use rbe_proxy::config::ProxyConfig;
        use rbe_proxy::store::{now_unix, ProxyStore};
        let dir = tempfile::TempDir::new().unwrap();
        let config = ProxyConfig {
            dir: dir.path().join("proxy"),
            ..Default::default()
        };
        let url = "https://code.example.com/api/v4/projects/1/packages/generic/aosp/1/aosp.tar.gz";
        let store = ProxyStore::new(&config).await.unwrap();
        let mut writer = store.begin_write().await.unwrap();
        writer.write_chunk(b"aosp").await.unwrap();
        let blob = writer.finish().await.unwrap();
        let meta = BlobMeta {
            url: url.to_string(),
            size: blob.size,
            sha256_hex: blob.sha256_hex.clone(),
            content_type: None,
            etag: None,
            fetched_at_unix: now_unix(),
            immutable: true,
            downloads: 0,
        };
        let shared = Tenant::shared();
        let with = headers_for_uri(&[qualifier("http_header:Authorization", "Bearer x")], 0);
        store
            .commit(
                &ProxyStore::scoped_key(url, cache_scope(&shared, &with)),
                blob,
                &meta,
            )
            .await
            .unwrap();
        let metrics = Arc::new(Metrics::new());
        let cache = PullThroughCache::new(config, metrics.clone())
            .await
            .unwrap();
        cache.warm_up().await.unwrap();
        let cas = Arc::new(DiskBackend::new(dir.path().join("cas")).await.unwrap());
        let service = RemoteAssetService::new(cache, cas, metrics);

        let none = HeaderMap::new();
        let (scope, found) = service
            .cached_for(url, &shared, &none)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (scope, found.sha256_hex.as_str()),
            (Some(""), meta.sha256_hex.as_str())
        );
        let acme = Tenant::parse("acme").unwrap();
        assert!(service
            .cached_for(url, &acme, &none)
            .await
            .unwrap()
            .is_none());
    }

    #[test]
    fn only_fetches_with_credentials_are_cached_per_tenant() {
        let acme = Tenant::parse("acme").unwrap();
        assert_eq!(cache_scope(&acme, &HeaderMap::new()), None);
        let headers = headers_for_uri(&[qualifier("http_header:Authorization", "Bearer x")], 0);
        assert_eq!(cache_scope(&acme, &headers), Some("acme"));
        assert_eq!(cache_scope(&Tenant::shared(), &headers), Some(""));
    }

    #[test]
    fn decodes_a_sha256_sri_qualifier() {
        let hello_world_sha256 = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
        let hex = hello_world_sha256;
        let raw = hex::decode(hex).unwrap();
        let b64 = encode_base64(&raw);

        let parsed =
            parse_checksum_sri(&[qualifier(QUALIFIER_CHECKSUM_SRI, &format!("sha256-{b64}"))])
                .expect("sri should parse");
        assert_eq!(parsed.hex, hex);
        assert!(parsed.matches(hex));
        assert!(parsed.matches(&hex.to_uppercase()));
        assert!(!parsed.matches(&"0".repeat(64)));
    }

    #[test]
    fn picks_the_sha256_candidate_from_a_multi_algorithm_sri() {
        let hex = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
        let b64 = encode_base64(&hex::decode(hex).unwrap());
        let value = format!("sha512-abcd sha256-{b64}");
        assert_eq!(
            parse_checksum_sri(&[qualifier(QUALIFIER_CHECKSUM_SRI, &value)])
                .unwrap()
                .hex,
            hex
        );
    }

    #[test]
    fn unknown_or_absent_qualifiers_skip_verification() {
        assert!(parse_checksum_sri(&[]).is_none());
        assert!(parse_checksum_sri(&[qualifier("bazel.canonical_id", "x")]).is_none());
        assert!(
            parse_checksum_sri(&[qualifier(QUALIFIER_CHECKSUM_SRI, "sha512-abcd")]).is_none(),
            "an algorithm this server cannot compute must not fail the fetch"
        );
    }

    #[test]
    fn generic_http_headers_apply_to_every_uri() {
        let qualifiers = [qualifier(
            "http_header:Accept",
            "application/vnd.oci.image.manifest.v1+json",
        )];
        for index in 0..3 {
            let headers = headers_for_uri(&qualifiers, index);
            assert_eq!(
                headers.get("accept").unwrap(),
                "application/vnd.oci.image.manifest.v1+json"
            );
        }
    }

    #[test]
    fn url_specific_headers_bind_to_their_index_and_win_over_generic() {
        let qualifiers = [
            qualifier("http_header:Authorization", "Bearer generic"),
            qualifier("http_header_url:1:Authorization", "Bearer mirror-one"),
        ];
        assert_eq!(
            headers_for_uri(&qualifiers, 0)
                .get("authorization")
                .unwrap(),
            "Bearer generic"
        );
        assert_eq!(
            headers_for_uri(&qualifiers, 1)
                .get("authorization")
                .unwrap(),
            "Bearer mirror-one"
        );
        assert_eq!(
            headers_for_uri(&qualifiers, 2)
                .get("authorization")
                .unwrap(),
            "Bearer generic"
        );
    }

    #[test]
    fn non_header_and_malformed_qualifiers_are_ignored() {
        let qualifiers = [
            qualifier(QUALIFIER_CHECKSUM_SRI, "sha256-abcd"),
            qualifier("bazel.canonical_id", "x"),
            qualifier("http_header_url:notanumber:Authorization", "Bearer x"),
            qualifier("http_header_url:0", "no-name"),
            qualifier("http_header:Bad Header", "x"),
            qualifier("http_header:X-Ok", "fine"),
        ];
        let headers = headers_for_uri(&qualifiers, 0);
        assert_eq!(headers.len(), 1);
        assert_eq!(headers.get("x-ok").unwrap(), "fine");
    }

    #[test]
    fn qualifiers_cannot_set_the_headers_that_route_the_request() {
        let qualifiers = [
            qualifier("http_header:Host", "internal.example"),
            qualifier("http_header:X-Forwarded-Host", "internal.example"),
            qualifier("http_header:Forwarded", "host=internal.example"),
            qualifier("http_header_url:0:Host", "internal.example"),
            qualifier("http_header_url:0:Transfer-Encoding", "chunked"),
            qualifier("http_header:Authorization", "Bearer x"),
        ];
        let headers = headers_for_uri(&qualifiers, 0);
        assert_eq!(headers.len(), 1);
        assert_eq!(headers.get("authorization").unwrap(), "Bearer x");
    }

    #[test]
    fn extracts_hosts_from_absolute_uris() {
        assert_eq!(
            uri_host("https://github.com/org/repo"),
            Some("github.com".into())
        );
        assert_eq!(
            uri_host("http://example.com:8080/a"),
            Some("example.com".into())
        );
        assert_eq!(uri_host("https://GitHub.com/a"), Some("github.com".into()));
        assert_eq!(
            uri_host("https://user@example.com/a"),
            Some("example.com".into())
        );
        assert_eq!(uri_host("https://example.com"), Some("example.com".into()));
        assert_eq!(uri_host("https://"), None);
    }

    #[test]
    fn reads_the_host_the_client_connects_to() {
        assert_eq!(
            uri_host("http://169.254.169.254\\latest\\@github.com/x"),
            Some("169.254.169.254".into())
        );
        assert_eq!(
            uri_host("http://169.254.169.254#@github.com"),
            Some("169.254.169.254".into())
        );
        assert_eq!(uri_host("http://[::1]:8080/a"), Some("[::1]".into()));
    }

    #[test]
    fn unwraps_loopback_proxy_uris_to_the_upstream() {
        let unwrapped = unwrap_loopback_uri(
            "http://rbe-cache.ci.svc.cluster.local:8080/proxy/bcr.bazel.build/modules/rules_proto/7.0.2/MODULE.bazel",
        );
        assert_eq!(
            unwrapped,
            "https://bcr.bazel.build/modules/rules_proto/7.0.2/MODULE.bazel"
        );
    }

    #[test]
    fn a_loopback_uri_is_fetched_without_the_headers_meant_for_this_server() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", HeaderValue::from_static("Bearer ferris"));
        let (url, sent) = upstream_request(
            "http://ferris.ferris.svc.cluster.local:8080/proxy/dl.registry.platformio.org/a.tar.gz",
            &headers,
        );
        assert_eq!(url, "https://dl.registry.platformio.org/a.tar.gz");
        assert!(sent.is_empty());

        let (url, sent) = upstream_request("https://example.com/a.tar.gz", &headers);
        assert_eq!(url, "https://example.com/a.tar.gz");
        assert_eq!(sent.get("authorization").unwrap(), "Bearer ferris");
    }

    #[test]
    fn loopback_unwrap_preserves_the_query_string() {
        let unwrapped = unwrap_loopback_uri("http://10.100.0.1:8080/proxy/example.com/a?x=1");
        assert_eq!(unwrapped, "https://example.com/a?x=1");
    }

    #[test]
    fn public_uris_are_not_unwrapped() {
        let uri = "https://bcr.bazel.build/modules/rules_proto/7.0.2/MODULE.bazel";
        assert_eq!(unwrap_loopback_uri(uri), uri);
        let proxied_public = "https://example.com/proxy/evil.com/x";
        assert_eq!(unwrap_loopback_uri(proxied_public), proxied_public);
    }

    #[test]
    fn private_uris_without_a_proxy_path_are_not_unwrapped() {
        let uri = "http://rbe-cache.ci.svc.cluster.local:8080/metrics";
        assert_eq!(unwrap_loopback_uri(uri), uri);
    }

    #[test]
    fn maps_proxy_errors_onto_grpc_status_codes() {
        assert_eq!(
            error_status(&ProxyError::UpstreamStatus {
                status: 404,
                url: "u".into()
            })
            .code,
            5
        );
        assert_eq!(
            error_status(&ProxyError::HostNotAllowed("h".into())).code,
            7
        );
        assert_eq!(
            error_status(&ProxyError::UpstreamTimeout("u".into())).code,
            4
        );
        assert_eq!(
            error_status(&ProxyError::ChecksumMismatch {
                url: "u".into(),
                expected: "a".into(),
                actual: "b".into()
            })
            .code,
            3
        );
    }

    /// Test-only base64 encoder, mirroring [`decode_base64`].
    fn encode_base64(input: &[u8]) -> String {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in input.chunks(3) {
            let b = [
                chunk[0],
                *chunk.get(1).unwrap_or(&0),
                *chunk.get(2).unwrap_or(&0),
            ];
            let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
            out.push(TABLE[(n >> 18) as usize & 63] as char);
            out.push(TABLE[(n >> 12) as usize & 63] as char);
            if chunk.len() > 1 {
                out.push(TABLE[(n >> 6) as usize & 63] as char);
            } else {
                out.push('=');
            }
            if chunk.len() > 2 {
                out.push(TABLE[n as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
        out
    }

    #[test]
    fn base64_round_trips() {
        for input in [&b""[..], b"a", b"ab", b"abc", b"abcd", b"hello world"] {
            assert_eq!(decode_base64(&encode_base64(input)).unwrap(), input);
        }
    }

    #[test]
    fn parse_checksum_sri_rejects_short_sha256_digests() {
        assert!(parse_checksum_sri(&[qualifier(QUALIFIER_CHECKSUM_SRI, "sha256-abcd")]).is_none());
        assert!(parse_checksum_sri(&[qualifier(QUALIFIER_CHECKSUM_SRI, "sha256-")]).is_none());
    }

    fn github_principal(tenant_name: &str) -> Principal {
        let tenant = Tenant::parse(tenant_name).unwrap();
        Principal {
            name: format!("github:{tenant_name}:42"),
            role: rbe_core::principal::Role::Client,
            readonly: false,
            sandboxes: false,
            membership: rbe_core::tenant::Membership::Of(vec![tenant]),
            issuer: rbe_core::principal::IssuerKind::GitHub {
                default_branch: true,
            },
            worker_pool: rbe_core::principal::WorkerPool::default(),
            native_ci: None,
        }
    }

    fn public_request(
        tenant_name: &str,
        uris: Vec<&str>,
        qualifiers: Vec<Qualifier>,
    ) -> Request<FetchBlobRequest> {
        let mut req = Request::new(FetchBlobRequest {
            instance_name: tenant_name.to_string(),
            oldest_content_accepted: None,
            uris: uris.into_iter().map(str::to_string).collect(),
            qualifiers,
            timeout: None,
            digest_function: 0,
        });
        req.extensions_mut().insert(github_principal(tenant_name));
        req
    }

    fn sri_for(bytes: &[u8]) -> String {
        use sha2::{Digest as _, Sha256};
        let hash = Sha256::digest(bytes);
        format!("sha256-{}", encode_base64(&hash))
    }

    async fn build_public_service(
        dir: &std::path::Path,
        allowed_hosts: Vec<String>,
        max_cas_bytes: Option<u64>,
        disabled: bool,
    ) -> (
        RemoteAssetService,
        Arc<PullThroughCache>,
        Arc<DiskBackend>,
        Arc<CasStore>,
        Arc<Metrics>,
    ) {
        use rbe_proxy::config::ProxyConfig;
        use rbe_storage::cas::{CasBackend, PublicCasConfig};

        let metrics = Arc::new(Metrics::new());
        let shared_proxy_cfg = ProxyConfig {
            dir: dir.join("shared-proxy"),
            ..Default::default()
        };
        let shared_proxy = PullThroughCache::new(shared_proxy_cfg, metrics.clone())
            .await
            .unwrap();
        let public_proxy_cfg = ProxyConfig {
            dir: dir.join("public-proxy"),
            allowed_hosts,
            private_hosts: Vec::new(),
            deny_when_allowlist_empty: true,
            exact_host_match: true,
            require_https: true,
            publish_proxy_metrics: false,
            ..Default::default()
        };
        let public_proxy = PullThroughCache::new(public_proxy_cfg, metrics.clone())
            .await
            .unwrap();
        let shared_cas = Arc::new(DiskBackend::new(dir.join("shared-cas")).await.unwrap());
        let cas_store = Arc::new(CasStore::new(
            shared_cas.clone() as Arc<dyn CasBackend>,
            PublicCasConfig {
                disk_dir: Some(dir.join("public-cas")),
                disk_max_bytes_per_tenant: 16 * 1024 * 1024,
                remote: None,
                byte_limits: rbe_core::tenant::TenantCasLimits::default(),
                dynamic_limit: Some(Arc::new(move |_: &Tenant| max_cas_bytes)),
                refresh_after: None,
                metrics: Some(metrics.clone()),
            },
        ));
        let service = RemoteAssetService::new(shared_proxy, shared_cas.clone(), metrics.clone())
            .with_public_cache(public_proxy.clone())
            .with_cas_store(cas_store.clone())
            .with_public_tenant(Arc::new(|t: &Tenant| t.as_str() == "gh-rules-vite"))
            .with_tenant_disabled(Arc::new(move |_: &Tenant| disabled));
        (service, public_proxy, shared_cas, cas_store, metrics)
    }

    #[tokio::test]
    async fn public_fetch_rejects_missing_checksum_headers_non_https_and_disallowed_hosts() {
        let dir = tempfile::TempDir::new().unwrap();
        let (service, _, _, _, metrics) = build_public_service(
            dir.path(),
            vec!["github.com".into(), "repo1.maven.org".into()],
            None,
            false,
        )
        .await;
        let valid_sri = sri_for(b"artifact-bytes");

        let no_checksum = service
            .fetch_blob(public_request(
                "gh-rules-vite",
                vec!["https://repo1.maven.org/maven2/a/b/1/b-1.jar"],
                vec![],
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            no_checksum.status.unwrap().code,
            Code::InvalidArgument as i32
        );
        assert!(no_checksum.blob_digest.is_none());

        let short_checksum = service
            .fetch_blob(public_request(
                "gh-rules-vite",
                vec!["https://repo1.maven.org/maven2/a/b/1/b-1.jar"],
                vec![qualifier(QUALIFIER_CHECKSUM_SRI, "sha256-abcd")],
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            short_checksum.status.unwrap().code,
            Code::InvalidArgument as i32
        );

        let with_headers = service
            .fetch_blob(public_request(
                "gh-rules-vite",
                vec!["https://repo1.maven.org/maven2/a/b/1/b-1.jar"],
                vec![
                    qualifier(QUALIFIER_CHECKSUM_SRI, &valid_sri),
                    qualifier("http_header:Authorization", "Bearer secret"),
                ],
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            with_headers.status.unwrap().code,
            Code::InvalidArgument as i32
        );

        let non_https = service
            .fetch_blob(public_request(
                "gh-rules-vite",
                vec!["http://repo1.maven.org/maven2/a/b/1/b-1.jar"],
                vec![qualifier(QUALIFIER_CHECKSUM_SRI, &valid_sri)],
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(non_https.status.unwrap().code, Code::InvalidArgument as i32);

        let loopback_proxy = service
            .fetch_blob(public_request(
                "gh-rules-vite",
                vec!["http://127.0.0.1:8080/proxy/repo1.maven.org/a.jar"],
                vec![qualifier(QUALIFIER_CHECKSUM_SRI, &valid_sri)],
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            loopback_proxy.status.unwrap().code,
            Code::InvalidArgument as i32
        );

        for blocked_uri in [
            "https://evil.github.com/org/repo/archive.tar.gz",
            "https://private.example.org/internal.tar.gz",
            "https://127.0.0.1/secret",
            "https://169.254.169.254/latest/meta-data",
        ] {
            let resp = service
                .fetch_blob(public_request(
                    "gh-rules-vite",
                    vec![blocked_uri],
                    vec![qualifier(QUALIFIER_CHECKSUM_SRI, &valid_sri)],
                ))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(
                resp.status.unwrap().code,
                Code::PermissionDenied as i32,
                "{blocked_uri} must be denied"
            );
            assert!(resp.blob_digest.is_none());
        }

        let rendered = metrics.gather();
        assert!(rendered.contains(
            r#"rbe_tenant_requests_total{service="remote_asset",tenant="gh-rules-vite"} 9"#
        ));
        assert!(rendered.contains(
            r#"rbe_tenant_remote_asset_fetches_total{outcome="rejected_no_checksum",tenant="gh-rules-vite"} 2"#
        ));
        assert!(rendered.contains(
            r#"rbe_tenant_remote_asset_fetches_total{outcome="rejected_headers",tenant="gh-rules-vite"} 1"#
        ));
        assert!(rendered.contains(
            r#"rbe_tenant_remote_asset_fetches_total{outcome="rejected_host",tenant="gh-rules-vite"} 4"#
        ));
    }

    #[tokio::test]
    async fn public_fetch_promotes_only_into_isolated_public_cas_never_shared_cas() {
        use rbe_proxy::store::{now_unix, ProxyStore};
        use rbe_storage::cas::CasBackend;

        let dir = tempfile::TempDir::new().unwrap();
        let (service, public_proxy, shared_cas, cas_store, metrics) = build_public_service(
            dir.path(),
            vec!["repo1.maven.org".into()],
            Some(1024),
            false,
        )
        .await;

        let url = "https://repo1.maven.org/maven2/org/demo/demo-1.0.jar";
        let payload = b"jar-payload-bytes";
        let store = ProxyStore::new(public_proxy.config()).await.unwrap();
        let mut writer = store.begin_write().await.unwrap();
        writer.write_chunk(payload).await.unwrap();
        let blob = writer.finish().await.unwrap();
        let meta = BlobMeta {
            url: url.to_string(),
            size: blob.size,
            sha256_hex: blob.sha256_hex.clone(),
            content_type: None,
            etag: None,
            fetched_at_unix: now_unix(),
            immutable: true,
            downloads: 0,
        };
        store
            .commit(&ProxyStore::scoped_key(url, None), blob, &meta)
            .await
            .unwrap();
        public_proxy.warm_up().await.unwrap();

        let sri = sri_for(payload);
        let resp = service
            .fetch_blob(public_request(
                "gh-rules-vite",
                vec![url],
                vec![qualifier(QUALIFIER_CHECKSUM_SRI, &sri)],
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.status.unwrap().code, Code::Ok as i32);
        let digest = resp.blob_digest.expect("blob digest");
        assert_eq!(digest.hash, meta.sha256_hex);
        assert_eq!(digest.size_bytes, payload.len() as i64);

        let info = DigestInfo::new(&digest.hash, digest.size_bytes).unwrap();
        assert!(
            !shared_cas.contains(&info).await.unwrap(),
            "public downloader must never write into shared CAS"
        );
        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        let tenant_cas = cas_store.for_tenant(&tenant).await.unwrap();
        assert_eq!(
            tenant_cas.read(&info).await.unwrap().as_deref(),
            Some(payload.as_slice())
        );

        let rendered = metrics.gather();
        assert!(rendered.contains(
            r#"rbe_tenant_remote_asset_fetches_total{outcome="cache_hit",tenant="gh-rules-vite"} 1"#
        ));
        assert!(rendered.contains(&format!(
            r#"rbe_tenant_remote_asset_bytes_total{{source="cache_hit",tenant="gh-rules-vite"}} {}"#,
            payload.len()
        )));
    }

    #[tokio::test]
    async fn public_fetch_enforces_tenant_cas_quota_and_kill_switch() {
        use rbe_proxy::store::{now_unix, ProxyStore};
        use rbe_storage::cas::CasBackend;

        let dir = tempfile::TempDir::new().unwrap();
        let (service, public_proxy, shared_cas, cas_store, metrics) =
            build_public_service(dir.path(), vec!["repo1.maven.org".into()], Some(4), false).await;

        let url = "https://repo1.maven.org/maven2/org/demo/big-1.0.jar";
        let payload = b"ten-bytes!";
        let store = ProxyStore::new(public_proxy.config()).await.unwrap();
        let mut writer = store.begin_write().await.unwrap();
        writer.write_chunk(payload).await.unwrap();
        let blob = writer.finish().await.unwrap();
        let meta = BlobMeta {
            url: url.to_string(),
            size: blob.size,
            sha256_hex: blob.sha256_hex.clone(),
            content_type: None,
            etag: None,
            fetched_at_unix: now_unix(),
            immutable: true,
            downloads: 0,
        };
        store
            .commit(&ProxyStore::scoped_key(url, None), blob, &meta)
            .await
            .unwrap();
        public_proxy.warm_up().await.unwrap();

        let sri = sri_for(payload);
        let resp = service
            .fetch_blob(public_request(
                "gh-rules-vite",
                vec![url],
                vec![qualifier(QUALIFIER_CHECKSUM_SRI, &sri)],
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.status.unwrap().code, Code::ResourceExhausted as i32);
        assert!(resp.blob_digest.is_none());

        let info = DigestInfo::new(&meta.sha256_hex, payload.len() as i64).unwrap();
        assert!(!shared_cas.contains(&info).await.unwrap());
        let tenant = Tenant::parse("gh-rules-vite").unwrap();
        assert!(!cas_store
            .for_tenant(&tenant)
            .await
            .unwrap()
            .contains(&info)
            .await
            .unwrap());
        assert!(metrics.gather().contains(
            r#"rbe_tenant_remote_asset_fetches_total{outcome="rejected_quota",tenant="gh-rules-vite"} 1"#
        ));

        let dir2 = tempfile::TempDir::new().unwrap();
        let (disabled_service, _, _, _, _) =
            build_public_service(dir2.path(), vec!["repo1.maven.org".into()], None, true).await;
        let err = disabled_service
            .fetch_blob(public_request(
                "gh-rules-vite",
                vec![url],
                vec![qualifier(QUALIFIER_CHECKSUM_SRI, &sri)],
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
    }
}
