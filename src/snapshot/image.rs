//! `ferris-runner image`: an ext4 volume kept in the CAS as a block image, so a
//! node that has never run Bazel gets a warm volume whole: the inodes and
//! ctimes Bazel compares come back as they were, and a server restored over
//! it reloads nothing (docs/ephemeral-runners.md).
//!
//! `push` cuts the volume, or a sparse image file of one, into chunks at
//! fixed offsets, compresses each one that holds data and stores it in the
//! CAS unless it is already there, so a generation uploads only what changed
//! since the last. The manifest is recorded in the Action Cache under the
//! name, which keeps it within the caller's tenant. With `FERRIS_API_URL` the
//! chunks go straight to the CAS tier on S3 (`PUT /api/cas/blobs`), which is
//! where jobs read them, not through the server's disk; and the manifest is
//! recorded only once S3 holds every chunk it names, inherited ones too, so
//! a chunk the bucket's lifecycle expired is uploaded again instead of
//! leaving an image no job can pull.
//!
//! `pull` rebuilds the image as a sparse file. With `FERRIS_API_URL` it reads
//! the chunks straight from S3 through URLs the server signs, so a node
//! does not share the server's bandwidth with every build; a chunk without
//! one comes over ByteStream. It leaves the manifest beside the image
//! ([`manifest_path`]), and given an earlier image with its manifest as the
//! base, takes the chunks the two share from it instead of fetching them: a
//! producer round rewrites about a quarter of them. On a file system with
//! reflinks (XFS, as CI nodes have) those chunks are cloned, not copied: the
//! two generations share their blocks on the node's disk.
//!
//! `push --base` takes such a clone: a chunk whose blocks are still the
//! base's, at the same offsets, has the base's bytes, since a file system
//! never rewrites a shared block in place. Its hash comes from the base's
//! manifest, without reading or compressing it, nor asking the CAS whether
//! it holds it; only the chunks a job wrote are packed and uploaded.
//!
//! `--chunk-bytes` picks the chunk size of a push (64 MiB without it, the
//! layout of every image pushed before the flag existed). `pull` reads the
//! size from the manifest and takes `--chunk-bytes` only as an assertion of
//! what it expects. A push asks S3 which chunks it lacks in groups, up to
//! `URLS_PER_REQUEST` chunks and `MAX_GROUP_BYTES` packed bytes at a time,
//! instead of one `POST /api/cas/urls` per chunk.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::os::unix::fs::{FileExt, FileTypeExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use rbe_core::types::DigestInfo;
use rbe_storage::cas::CasBackend;
use serde::{Deserialize, Serialize};

use super::{flag, metadata, positional, retrying, Chunk, Remote, ZSTD_LEVEL};

use rbe_core::warm_protocol::IMAGE_MANIFEST_VERSION;
/// The layout a push cuts without `--chunk-bytes`: every image pushed so far.
pub(super) const IMAGE_CHUNK_BYTES: u64 = 64 << 20;
/// The chunk size `ferris-runner produce` uses unless `--chunk-bytes` or
/// `FERRIS_CHUNK_BYTES` overrides it: 1 MiB cuts cold-node downloads 3-7x under
/// lazy NBD while staying compatible with eager pulls of 64 MiB generations.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) const PRODUCER_CHUNK_BYTES: u64 = 1 << 20;
/// Bounds of `--chunk-bytes`: a chunk is whole ext4 blocks, and even an
/// incompressible one (zstd adds frame and block overhead to it) stays
/// under the 256 MiB blob cap of `PUT /api/cas/blobs`: 128 MiB at most.
const MIN_CHUNK_BYTES: u64 = 4096;
const MAX_CHUNK_BYTES: u64 = 128 << 20;
/// A push asks S3 which chunks it lacks per group, not per chunk; a group
/// is bounded in count (the API's batch) and in packed bytes, so a push of
/// a whole image never holds it all in memory.
const MAX_GROUP_BYTES: u64 = 256 << 20;
const PARALLEL_CHUNKS: usize = 8;
const DEFAULT_PULL_JOBS: usize = 16;
pub(super) const URLS_PER_REQUEST: usize = 1000;
/// How long a node waits for S3 to answer a connection before it takes a
/// chunk from the server: without a limit a node that cannot reach the
/// bucket waited for the kernel to give up on each connection, 98 s against
/// 22 s for an image of 36 chunks.
pub(super) const S3_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a chunk's download may go without receiving anything.
pub(super) const S3_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Unit `pull` checks for zeros before writing, so the image stays sparse.
const ZERO_RUN: usize = 1 << 20;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(super) struct ImageManifest {
    pub(super) version: u32,
    pub(super) name: String,
    pub(super) created_at: String,
    pub(super) size: u64,
    pub(super) chunk_bytes: u64,
    pub(super) chunks: Vec<ImageChunk>,
    pub(super) metadata: BTreeMap<String, String>,
}

/// The chunk at `index * chunk_bytes`, compressed; chunks that are all
/// zeros are left out.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(super) struct ImageChunk {
    pub(super) index: u64,
    pub(super) hash: String,
    pub(super) size: i64,
}

impl ImageChunk {
    pub(super) fn blob(&self) -> Chunk {
        Chunk {
            hash: self.hash.clone(),
            size: self.size,
        }
    }
}

/// A chunk size within the bounds a push accepts.
pub(super) fn validate_chunk_bytes(chunk: u64) -> Result<()> {
    if !(MIN_CHUNK_BYTES..=MAX_CHUNK_BYTES).contains(&chunk) || !chunk.is_power_of_two() {
        bail!(
            "a chunk size must be a power of two between {MIN_CHUNK_BYTES} and {MAX_CHUNK_BYTES}"
        );
    }
    Ok(())
}

/// The `--chunk-bytes` value, or the default layout: a power of two between
/// 4 KiB and 128 MiB.
fn chunk_bytes_flag(args: &[String]) -> Result<u64> {
    let chunk = flag(args, "--chunk-bytes")
        .map(|value| value.parse().context("--chunk-bytes takes a number"))
        .transpose()?
        .unwrap_or(IMAGE_CHUNK_BYTES);
    validate_chunk_bytes(chunk)?;
    Ok(chunk)
}

/// The layout of a pulled manifest: within the same bounds a push accepts,
/// the size a caller asserted with `--chunk-bytes`, and no chunk whose
/// offset would overflow or pass the image's size.
pub(super) fn check_manifest_layout(manifest: &ImageManifest, expected: Option<u64>) -> Result<()> {
    validate_chunk_bytes(manifest.chunk_bytes)?;
    if let Some(expected) = expected {
        if manifest.chunk_bytes != expected {
            bail!(
                "image {} is cut in {} byte chunks, not the {expected} --chunk-bytes asked for",
                manifest.name,
                manifest.chunk_bytes
            );
        }
    }
    if manifest.chunks.iter().any(|chunk| {
        chunk
            .index
            .checked_mul(manifest.chunk_bytes)
            .is_none_or(|offset| offset >= manifest.size)
    }) {
        bail!("image {} has a chunk past its size", manifest.name);
    }
    Ok(())
}

pub(super) fn image_key(name: &str) -> rbe_proto::build::bazel::remote::execution::v2::Digest {
    let key = rbe_core::warm_protocol::image_key(name);
    rbe_proto::build::bazel::remote::execution::v2::Digest {
        hash: key.hash_to_string(),
        size_bytes: key.size,
    }
}

#[cfg(target_os = "linux")]
/// The name that always points at the newest image of a warm profile, so a
/// producer with no state of its own finds where to start from.
pub(super) fn latest_name(profile: &str) -> String {
    format!("warm/{profile}/latest")
}

pub(super) async fn run(args: &[String]) -> Result<()> {
    let rest = args.get(1..).unwrap_or_default();
    let name = flag(rest, "--name").context("--name is required")?;
    let paths = positional(rest);
    let [path] = paths.as_slice() else {
        bail!(
            "ferris-runner image {} takes one path",
            args.first().map_or("", String::as_str)
        );
    };
    let remote = Remote::connect().await?;
    match args.first().map(String::as_str) {
        Some("push") => {
            let scratch = flag(rest, "--scratch").map_or_else(std::env::temp_dir, PathBuf::from);
            let aliases: Vec<String> = flag(rest, "--alias").into_iter().collect();
            let base = flag(rest, "--base").map(PathBuf::from);
            push(
                &remote,
                &name,
                &aliases,
                Path::new(path),
                &scratch,
                metadata(rest)?,
                base.as_deref(),
                chunk_bytes_flag(rest)?,
            )
            .await
            .map(|_| ())
        }
        Some("pull") => {
            let jobs = flag(rest, "--jobs")
                .map(|jobs| jobs.parse())
                .transpose()
                .context("--jobs takes a number")?
                .unwrap_or(DEFAULT_PULL_JOBS);
            let base = flag(rest, "--base").map(PathBuf::from);
            let expected = flag(rest, "--chunk-bytes")
                .map(|_| chunk_bytes_flag(rest))
                .transpose()?;
            let manifest = pull(
                &remote,
                &name,
                Path::new(path),
                jobs,
                base.as_deref(),
                expected,
            )
            .await?;
            println!("{}", serde_json::to_string(&manifest.metadata)?);
            Ok(())
        }
        _ => bail!("ferris-runner image takes push or pull"),
    }
}

/// Removes the file when dropped.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// The indexes of the chunks of `file` that hold data, found by skipping
/// its holes instead of reading them.
fn data_chunks(file: &File, size: u64, chunk: u64) -> Result<Vec<u64>> {
    let fd = file.as_raw_fd();
    let mut indexes = Vec::new();
    let mut offset = 0u64;
    while offset < size {
        let start = unsafe { libc::lseek(fd, offset as libc::off_t, libc::SEEK_DATA) };
        if start < 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ENXIO) {
                break;
            }
            return Err(error).context("looking for data in the image");
        }
        let end = unsafe { libc::lseek(fd, start, libc::SEEK_HOLE) };
        if end < 0 {
            return Err(std::io::Error::last_os_error()).context("looking for holes in the image");
        }
        let (first, last) = (start as u64 / chunk, (end as u64 - 1) / chunk);
        if indexes.last() != Some(&first) {
            indexes.push(first);
        }
        indexes.extend(first + 1..=last);
        offset = (last + 1) * chunk;
    }
    Ok(indexes)
}

/// The chunk at `index`, compressed, or `None` when it is all zeros.
fn pack_chunk(file: &File, index: u64, chunk: u64, size: u64) -> Result<Option<Bytes>> {
    let len = chunk.min(size - index * chunk) as usize;
    let mut data = vec![0u8; len];
    file.read_exact_at(&mut data, index * chunk)?;
    if data.iter().all(|&b| b == 0) {
        return Ok(None);
    }
    Ok(Some(Bytes::from(zstd::bulk::compress(&data, ZSTD_LEVEL)?)))
}

/// What a push uploaded, for the round's report.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct PushReport {
    pub chunks: u64,
    pub uploaded_chunks: u64,
    pub uploaded_bytes: u64,
}

#[allow(clippy::too_many_arguments)]
async fn push(
    remote: &Remote,
    name: &str,
    aliases: &[String],
    source: &Path,
    scratch: &Path,
    metadata: BTreeMap<String, String>,
    base: Option<&Path>,
    chunk: u64,
) -> Result<PushReport> {
    let started = Instant::now();
    let (image, device_copy) = if std::fs::metadata(source)?.file_type().is_block_device() {
        let raw = scratch.join(format!("image-{}.raw", std::process::id()));
        let _ = std::fs::remove_file(&raw);
        let guard = Scratch(raw.clone());
        let status = std::process::Command::new("e2image")
            .arg("-ra")
            .arg(source)
            .arg(&raw)
            .status()
            .context("running e2image")?;
        if !status.success() {
            bail!("e2image of {} failed with {status}", source.display());
        }
        (raw, Some(guard))
    } else {
        (source.to_path_buf(), None)
    };
    let file = Arc::new(File::open(&image)?);
    let size = file.metadata()?.len();
    let indexes = data_chunks(&file, size, chunk)?;
    let inherited = match base {
        Some(base) if device_copy.is_none() => inherited_chunks(&file, base, size, chunk)?,
        _ => HashMap::new(),
    };
    let remote = Arc::new(remote.clone());
    let store = Arc::new(ServerChunks {
        remote: remote.clone(),
        client: reqwest::Client::new(),
    });
    let inherited_count = inherited.len();
    let (mut chunks, uploaded_chunks, uploaded_bytes) = pack_and_upload(
        store.clone(),
        Some(remote.clone()),
        &file,
        size,
        chunk,
        indexes,
        inherited,
    )
    .await?;
    let restored = complete_on_s3(store.as_ref(), &file, size, chunk, &mut chunks).await?;
    let manifest = ImageManifest {
        version: IMAGE_MANIFEST_VERSION,
        name: name.to_string(),
        created_at: chrono::Utc::now().to_rfc3339(),
        size,
        chunk_bytes: chunk,
        chunks,
        metadata,
    };
    let recorded = Bytes::from(serde_json::to_vec(&manifest)?);
    remote.record(image_key(name), recorded.clone()).await?;
    for alias in aliases {
        remote.record(image_key(alias), recorded.clone()).await?;
    }
    let stored: i64 = manifest.chunks.iter().map(|c| c.size).sum();
    let report = PushReport {
        chunks: manifest.chunks.len() as u64,
        uploaded_chunks,
        uploaded_bytes,
    };
    eprintln!(
        "pushed image {name}: {} chunks, {} MB compressed, {inherited_count} inherited from the base; uploaded {} new chunks, {} MB, and {restored} S3 had lost, in {:.1} s",
        report.chunks,
        stored >> 20,
        report.uploaded_chunks,
        report.uploaded_bytes >> 20,
        started.elapsed().as_secs_f64()
    );
    Ok(report)
}

/// Packs `indexes` (skipping the chunks `inherited` names) and uploads what
/// the store lacks, in groups of at most `URLS_PER_REQUEST` chunks and
/// `MAX_GROUP_BYTES` packed bytes. A group's upload runs in its own task, so
/// packing the next one overlaps it; at most two groups are in flight.
/// Returns the manifest's chunks, ordered by index, and how many chunks and
/// bytes were uploaded.
async fn pack_and_upload<S>(
    store: Arc<S>,
    remote: Option<Arc<Remote>>,
    file: &Arc<File>,
    size: u64,
    chunk: u64,
    indexes: Vec<u64>,
    inherited: HashMap<u64, ImageChunk>,
) -> Result<(Vec<ImageChunk>, u64, u64)>
where
    S: ChunkStore + Send + Sync + 'static,
{
    let mut packed = stream::iter(indexes)
        .map(|index| {
            let file = file.clone();
            let inherited = inherited.get(&index).cloned();
            async move {
                if let Some(inherited) = inherited {
                    return anyhow::Ok(Some((inherited, None)));
                }
                let data =
                    tokio::task::spawn_blocking(move || pack_chunk(&file, index, chunk, size))
                        .await??;
                let Some(data) = data else {
                    return anyhow::Ok(None);
                };
                let digest = DigestInfo::from_bytes(&data);
                anyhow::Ok(Some((
                    ImageChunk {
                        index,
                        hash: digest.hash_to_string(),
                        size: digest.size,
                    },
                    Some(data),
                )))
            }
        })
        .buffered(PARALLEL_CHUNKS);
    let mut chunks = Vec::new();
    let (mut uploaded, mut uploaded_bytes) = (0u64, 0u64);
    let mut group: Vec<(ImageChunk, Bytes)> = Vec::new();
    let mut group_bytes = 0u64;
    let mut in_flight = Vec::new();
    while let Some(item) = packed.try_next().await? {
        let Some((chunk, data)) = item else {
            continue;
        };
        let Some(data) = data else {
            chunks.push(chunk);
            continue;
        };
        group_bytes += data.len() as u64;
        group.push((chunk, data));
        if group.len() >= URLS_PER_REQUEST || group_bytes >= MAX_GROUP_BYTES {
            if in_flight.len() >= 2 {
                let (listed, count, bytes) = in_flight.remove(0).await??;
                chunks.extend(listed);
                uploaded += count;
                uploaded_bytes += bytes;
            }
            in_flight.push(tokio::spawn(upload_group(
                store.clone(),
                remote.clone(),
                std::mem::take(&mut group),
            )));
            group_bytes = 0;
        }
    }
    if !group.is_empty() {
        in_flight.push(tokio::spawn(upload_group(
            store.clone(),
            remote.clone(),
            std::mem::take(&mut group),
        )));
    }
    for handle in in_flight {
        let (listed, count, bytes) = handle.await??;
        chunks.extend(listed);
        uploaded += count;
        uploaded_bytes += bytes;
    }
    chunks.sort_by_key(|chunk| chunk.index);
    Ok((chunks, uploaded, uploaded_bytes))
}

/// Uploads the chunks of one group the store lacks, with one `missing()`
/// call for the whole group (a batched CAS `find_missing` when there is no
/// API to ask, and then over ByteStream, since the upload endpoint is part
/// of the same API). Returns every chunk for the manifest and how many
/// chunks and bytes were uploaded; two chunks with the same contents, at
/// different offsets, upload only once.
async fn upload_group<S>(
    store: Arc<S>,
    remote: Option<Arc<Remote>>,
    group: Vec<(ImageChunk, Bytes)>,
) -> Result<(Vec<ImageChunk>, u64, u64)>
where
    S: ChunkStore + Send + Sync + 'static,
{
    let listed: Vec<ImageChunk> = group.iter().map(|(chunk, _)| chunk.clone()).collect();
    let (missing, signable) = match store.missing(&listed).await? {
        Some(missing) => (missing, true),
        None => {
            let digests: Vec<DigestInfo> = listed
                .iter()
                .map(|chunk| chunk.blob().digest())
                .collect::<Result<_>>()?;
            match remote {
                Some(ref remote) => (
                    remote
                        .cas
                        .find_missing(&digests)
                        .await?
                        .into_iter()
                        .map(|digest| digest.hash_to_string())
                        .collect(),
                    false,
                ),
                None => bail!("no API to ask which chunks the store lacks"),
            }
        }
    };
    let uploaded = AtomicU64::new(0);
    let uploaded_bytes = AtomicU64::new(0);
    let uploaded_hashes = std::sync::Mutex::new(HashSet::new());
    stream::iter(group)
        .map(|(chunk, data)| {
            let missing = &missing;
            let uploaded = &uploaded;
            let uploaded_bytes = &uploaded_bytes;
            let uploaded_hashes = &uploaded_hashes;
            let store = store.clone();
            let remote = remote.clone();
            async move {
                if !missing.contains(&chunk.hash) {
                    return anyhow::Ok(());
                }
                if !uploaded_hashes.lock().unwrap().insert(chunk.hash.clone()) {
                    return anyhow::Ok(());
                }
                if signable {
                    store.upload(chunk.blob().digest()?, data.clone()).await?;
                } else {
                    match &remote {
                        Some(remote) => {
                            remote.put(data.clone()).await?;
                        }
                        None => bail!("the store cannot sign and there is no CAS to put chunks to"),
                    }
                }
                uploaded.fetch_add(1, Ordering::Relaxed);
                uploaded_bytes.fetch_add(chunk.size.max(0) as u64, Ordering::Relaxed);
                anyhow::Ok(())
            }
        })
        .buffer_unordered(PARALLEL_CHUNKS)
        .try_collect::<()>()
        .await?;
    Ok((listed, uploaded.into_inner(), uploaded_bytes.into_inner()))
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
    urls: Vec<BlobUrl>,
}

/// The CAS tier on S3 as a push sees it: which chunks it lacks, and putting
/// one there.
trait ChunkStore {
    /// The hashes of `chunks` S3 lacks; `None` when it cannot tell.
    fn missing(
        &self,
        chunks: &[ImageChunk],
    ) -> impl std::future::Future<Output = Result<Option<HashSet<String>>>> + Send;
    /// Puts the chunk `data` on S3.
    fn upload(
        &self,
        digest: DigestInfo,
        data: Bytes,
    ) -> impl std::future::Future<Output = Result<()>> + Send;
}

/// [`ChunkStore`] through the server: `POST /api/cas/urls` to ask S3 and
/// `PUT /api/cas/blobs` to upload, not the CAS, whose answer may come from
/// the server's disk while the bucket already expired the chunk. Without an
/// API, or against a server that predates the upload endpoint, it falls
/// back to the CAS.
struct ServerChunks {
    remote: Arc<Remote>,
    client: reqwest::Client,
}

impl ChunkStore for ServerChunks {
    async fn missing(&self, chunks: &[ImageChunk]) -> Result<Option<HashSet<String>>> {
        let Some(api) = &self.remote.api_url else {
            return Ok(None);
        };
        let mut missing = HashSet::new();
        for batch in chunks.chunks(URLS_PER_REQUEST) {
            let body = serde_json::json!({
                "digests": batch
                    .iter()
                    .map(|c| BlobRef { hash: &c.hash, size_bytes: c.size })
                    .collect::<Vec<_>>()
            })
            .to_string();
            let answer = retrying("asking S3 for the chunks", || {
                let mut request = self
                    .client
                    .post(format!("{api}/api/cas/urls"))
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body.clone());
                if let Some(token) = &self.remote.token {
                    request = request.bearer_auth(token);
                }
                async move {
                    let response = request.send().await?;
                    if response.status() == reqwest::StatusCode::NOT_IMPLEMENTED {
                        return Ok(None);
                    }
                    let body = response.error_for_status()?.bytes().await?;
                    Ok(Some(serde_json::from_slice::<BlobUrls>(&body)?))
                }
            })
            .await?;
            let Some(answer) = answer else {
                return Ok(None);
            };
            missing.extend(
                answer
                    .urls
                    .into_iter()
                    .filter(|u| u.url.is_none())
                    .map(|u| u.hash),
            );
        }
        Ok(Some(missing))
    }

    async fn upload(&self, digest: DigestInfo, data: Bytes) -> Result<()> {
        let Some(api) = &self.remote.api_url else {
            self.remote.put(data).await?;
            return Ok(());
        };
        let url = format!(
            "{api}/api/cas/blobs/{}/{}",
            digest.hash_to_string(),
            digest.size
        );
        let unsupported = retrying("uploading a chunk to S3", || {
            let mut request = self.client.put(&url).body(data.clone());
            if let Some(token) = &self.remote.token {
                request = request.bearer_auth(token);
            }
            let url = &url;
            async move {
                let response = request.send().await?;
                let status = response.status();
                if status.is_success() {
                    return Ok(false);
                }
                if matches!(
                    status,
                    reqwest::StatusCode::NOT_FOUND
                        | reqwest::StatusCode::METHOD_NOT_ALLOWED
                        | reqwest::StatusCode::NOT_IMPLEMENTED
                ) {
                    return Ok(true);
                }
                bail!(
                    "PUT {url}: {status} {}",
                    response.text().await.unwrap_or_default()
                )
            }
        })
        .await?;
        if unsupported {
            self.remote.put(data).await?;
        }
        Ok(())
    }
}

/// Uploads again every chunk of `chunks` S3 lacks, packed from `file` (an
/// inherited chunk's bytes are still there, at its offset), so the image is
/// whole on S3 before its manifest names it. A chunk that now packs to
/// other bytes than the base recorded takes its new digest. Returns how
/// many it uploaded; fails if S3 still lacks any after that.
async fn complete_on_s3(
    store: &impl ChunkStore,
    file: &Arc<File>,
    size: u64,
    chunk_bytes: u64,
    chunks: &mut [ImageChunk],
) -> Result<u64> {
    let Some(missing) = store.missing(chunks).await? else {
        return Ok(0);
    };
    if missing.is_empty() {
        return Ok(0);
    }
    let lost: Vec<(usize, u64)> = chunks
        .iter()
        .enumerate()
        .filter(|(_, c)| missing.contains(&c.hash))
        .map(|(i, c)| (i, c.index))
        .collect();
    let repacked: Vec<(usize, ImageChunk)> = stream::iter(lost)
        .map(|(i, index)| {
            let file = file.clone();
            async move {
                let packed = tokio::task::spawn_blocking(move || {
                    pack_chunk(&file, index, chunk_bytes, size)
                })
                .await??
                .with_context(|| format!("chunk {index} is all zeros but the image names it"))?;
                let digest = DigestInfo::from_bytes(&packed);
                store.upload(digest, packed).await?;
                anyhow::Ok((
                    i,
                    ImageChunk {
                        index,
                        hash: digest.hash_to_string(),
                        size: digest.size,
                    },
                ))
            }
        })
        .buffered(PARALLEL_CHUNKS)
        .try_collect()
        .await?;
    let restored = repacked.len() as u64;
    for (i, chunk) in repacked {
        if let Some(slot) = chunks.get_mut(i) {
            *slot = chunk;
        }
    }
    if let Some(still) = store.missing(chunks).await? {
        if !still.is_empty() {
            bail!("S3 still lacks {} chunks after uploading them", still.len());
        }
    }
    Ok(restored)
}

/// Signed S3 URLs of the chunks from `POST /api/cas/urls`; empty when the
/// server has no API URL configured or cannot sign.
async fn signed_urls(
    remote: &Remote,
    client: &reqwest::Client,
    chunks: &[ImageChunk],
) -> HashMap<String, String> {
    let Some(api) = &remote.api_url else {
        return HashMap::new();
    };
    let mut urls = HashMap::new();
    for batch in chunks.chunks(URLS_PER_REQUEST) {
        let body = serde_json::json!({
            "digests": batch
                .iter()
                .map(|c| BlobRef { hash: &c.hash, size_bytes: c.size })
                .collect::<Vec<_>>()
        });
        let mut request = client
            .post(format!("{api}/api/cas/urls"))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string());
        if let Some(token) = &remote.token {
            request = request.bearer_auth(token);
        }
        let answer = match request.send().await.and_then(|r| r.error_for_status()) {
            Ok(response) => match response.bytes().await {
                Ok(body) => serde_json::from_slice::<BlobUrls>(&body).map_err(anyhow::Error::from),
                Err(e) => Err(e.into()),
            },
            Err(e) => Err(e.into()),
        };
        match answer {
            Ok(answer) => urls.extend(
                answer
                    .urls
                    .into_iter()
                    .filter_map(|u| u.url.map(|url| (u.hash, url))),
            ),
            Err(e) => {
                eprintln!("no signed URLs from {api}, reading the chunks over ByteStream: {e}");
                return HashMap::new();
            }
        }
    }
    urls
}

/// The compressed chunk, from its signed URL when it has one and over
/// ByteStream otherwise or when the URL fails; either way checked against
/// its digest.
async fn fetch_chunk(
    remote: &Remote,
    s3: &SignedChunks,
    url: Option<&String>,
    chunk: &ImageChunk,
) -> Result<Bytes> {
    let digest = chunk.blob().digest()?;
    if let Some(url) = url {
        if let Some(data) = s3.fetch(url, &chunk.hash, &digest).await {
            return Ok(data);
        }
    }
    remote.get(&chunk.blob()).await
}

/// The chunks of one pull read by their signed URLs. Once S3 does not
/// answer a connection or stops sending, the rest of the pull takes every
/// chunk from the server, so a node that cannot reach the bucket pays one
/// wait and not one per chunk.
struct SignedChunks {
    client: reqwest::Client,
    unreachable: AtomicBool,
    fallbacks: AtomicU64,
}

impl SignedChunks {
    fn new(connect: Duration, read: Duration) -> Result<Self> {
        Ok(Self {
            client: rbe_tls_roots::http_client_builder()
                .connect_timeout(connect)
                .read_timeout(read)
                .build()?,
            unreachable: AtomicBool::new(false),
            fallbacks: AtomicU64::new(0),
        })
    }

    /// The chunk at `url` when it comes whole with `digest`; `None`, and a
    /// fallback counted, otherwise.
    async fn fetch(&self, url: &str, hash: &str, digest: &DigestInfo) -> Option<Bytes> {
        if self.unreachable.load(Ordering::Relaxed) {
            self.fallbacks.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let fetched = match self
            .client
            .get(url)
            .send()
            .await
            .and_then(|r| r.error_for_status())
        {
            Ok(response) => response.bytes().await,
            Err(e) => Err(e),
        };
        match fetched {
            Ok(data) if DigestInfo::from_bytes(&data) == *digest => return Some(data),
            Ok(_) => eprintln!("chunk {hash} came from S3 with other contents"),
            Err(e) if e.is_connect() || e.is_timeout() => {
                if !self.unreachable.swap(true, Ordering::Relaxed) {
                    eprintln!(
                        "S3 does not answer ({e:#}): the rest of the chunks come from the server"
                    );
                }
            }
            Err(e) => eprintln!("chunk {hash} not read from S3: {e:#}"),
        }
        self.fallbacks.fetch_add(1, Ordering::Relaxed);
        None
    }
}

/// Puts in `target` the `len` bytes of `base` at `offset`, cloned when the
/// file system can share the blocks and copied otherwise; `true` when
/// cloned.
fn copy_from_base(base: &File, target: &File, offset: u64, len: u64) -> std::io::Result<bool> {
    if clone_range(base, target, offset, len)? {
        return Ok(true);
    }
    let mut raw = vec![0u8; len as usize];
    base.read_exact_at(&mut raw, offset)?;
    write_chunk(target, offset, &raw)?;
    Ok(false)
}

/// Makes `len` bytes of `target` at `offset` share the blocks of `base` at
/// the same offset (`FICLONERANGE`); `false` when the file system cannot,
/// or the range is not block-aligned short of the end of `base`.
#[cfg(target_os = "linux")]
fn clone_range(base: &File, target: &File, offset: u64, len: u64) -> std::io::Result<bool> {
    #[repr(C)]
    struct FileCloneRange {
        src_fd: i64,
        src_offset: u64,
        src_length: u64,
        dest_offset: u64,
    }
    const FICLONERANGE: u64 = 0x4020_940d;
    let range = FileCloneRange {
        src_fd: i64::from(base.as_raw_fd()),
        src_offset: offset,
        src_length: len,
        dest_offset: offset,
    };
    if unsafe { libc::ioctl(target.as_raw_fd(), FICLONERANGE as _, &range) } == 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::EOPNOTSUPP | libc::EXDEV | libc::EINVAL | libc::ENOTTY) => Ok(false),
        _ => Err(error),
    }
}

#[cfg(not(target_os = "linux"))]
fn clone_range(_: &File, _: &File, _: u64, _: u64) -> std::io::Result<bool> {
    Ok(false)
}

/// The chunks of the image `file` still made of the blocks the earlier
/// image `base` has at the same offsets, by index, as `base`'s manifest
/// names them. Empty when `base` has no manifest of this layout or the file
/// system does not map its files (FIEMAP).
/// Whether `manifest` cuts an image of `size` bytes into chunks of `chunk`
/// bytes, as this push does. Only then does a chunk index name the same
/// bytes in both: inheriting a hash across layouts would publish an image
/// with another chunk's contents.
fn same_layout(manifest: &ImageManifest, size: u64, chunk: u64) -> bool {
    manifest.size == size && manifest.chunk_bytes == chunk
}

fn inherited_chunks(
    file: &File,
    base: &Path,
    size: u64,
    chunk: u64,
) -> Result<HashMap<u64, ImageChunk>> {
    let manifest: ImageManifest = match std::fs::read(manifest_path(base))
        .map_err(anyhow::Error::from)
        .and_then(|data| Ok(serde_json::from_slice(&data)?))
    {
        Ok(manifest) => manifest,
        Err(e) => {
            eprintln!("pushing without the base {}: {e:#}", base.display());
            return Ok(HashMap::new());
        }
    };
    if !same_layout(&manifest, size, chunk) {
        eprintln!(
            "pushing without the base {}: another layout",
            base.display()
        );
        return Ok(HashMap::new());
    }
    let (Some(ours), Some(theirs)) = (extents(file)?, extents(&File::open(base)?)?) else {
        eprintln!(
            "pushing without the base {}: the file system maps no extents",
            base.display()
        );
        return Ok(HashMap::new());
    };
    Ok(manifest
        .chunks
        .into_iter()
        .filter(|listed| {
            let ours = chunk_extents(&ours, listed.index, chunk);
            !ours.is_empty() && ours == chunk_extents(&theirs, listed.index, chunk)
        })
        .map(|listed| (listed.index, listed))
        .collect())
}

/// Where a run of a file's bytes lies on its device (FIEMAP).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Extent {
    logical: u64,
    physical: u64,
    length: u64,
    flags: u32,
}

/// The last extent of a file.
const FIEMAP_EXTENT_LAST: u32 = 0x1;
/// The extent's blocks belong to other files too.
const FIEMAP_EXTENT_SHARED: u32 = 0x2000;

/// The extents of `file` in order, with delayed allocations flushed first;
/// `None` when its file system does not map them.
#[cfg(target_os = "linux")]
fn extents(file: &File) -> std::io::Result<Option<Vec<Extent>>> {
    const FS_IOC_FIEMAP: u64 = 0xc020_660b;
    const FIEMAP_FLAG_SYNC: u32 = 0x1;
    const BATCH: usize = 512;
    #[repr(C)]
    struct Header {
        start: u64,
        length: u64,
        flags: u32,
        mapped: u32,
        count: u32,
        reserved: u32,
    }
    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct RawExtent {
        logical: u64,
        physical: u64,
        length: u64,
        reserved64: [u64; 2],
        flags: u32,
        reserved: [u32; 3],
    }
    #[repr(C)]
    struct Request {
        header: Header,
        extents: [RawExtent; BATCH],
    }
    let mut found = Vec::new();
    let mut start = 0u64;
    loop {
        let mut request = Box::new(Request {
            header: Header {
                start,
                length: u64::MAX - start,
                flags: FIEMAP_FLAG_SYNC,
                mapped: 0,
                count: BATCH as u32,
                reserved: 0,
            },
            extents: [RawExtent::default(); BATCH],
        });
        let request_ptr: *mut Request = &mut *request;
        if unsafe { libc::ioctl(file.as_raw_fd(), FS_IOC_FIEMAP as _, request_ptr) } != 0 {
            let error = std::io::Error::last_os_error();
            return match error.raw_os_error() {
                Some(libc::EOPNOTSUPP | libc::ENOTTY | libc::EINVAL) => Ok(None),
                _ => Err(error),
            };
        }
        let mapped = request.header.mapped as usize;
        if mapped == 0 {
            return Ok(Some(found));
        }
        for raw in &request.extents[..mapped] {
            found.push(Extent {
                logical: raw.logical,
                physical: raw.physical,
                length: raw.length,
                flags: raw.flags,
            });
            start = raw.logical + raw.length;
            if raw.flags & FIEMAP_EXTENT_LAST != 0 {
                return Ok(Some(found));
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn extents(_: &File) -> std::io::Result<Option<Vec<Extent>>> {
    Ok(None)
}

/// The parts of `extents`, sorted by offset, that fall in chunk `index`,
/// clipped to it and without the flags that tell nothing of its bytes.
fn chunk_extents(extents: &[Extent], index: u64, chunk: u64) -> Vec<Extent> {
    let (start, end) = (index * chunk, (index + 1) * chunk);
    let first = extents.partition_point(|e| e.logical + e.length <= start);
    extents[first..]
        .iter()
        .take_while(|e| e.logical < end)
        .map(|e| {
            let from = e.logical.max(start);
            let to = (e.logical + e.length).min(end);
            Extent {
                logical: from,
                physical: e.physical + (from - e.logical),
                length: to - from,
                flags: e.flags & !(FIEMAP_EXTENT_LAST | FIEMAP_EXTENT_SHARED),
            }
        })
        .collect()
}

/// FIEMAP says nothing of where these extents' bytes live: an unmapped
/// extent's physical address is 0, and an inline or in-inode-tail one lives
/// in the inode, not in the image's chunks. Their presence makes the whole
/// mapping useless (linux/fiemap.h).
const FIEMAP_EXTENT_UNKNOWN: u32 = 0x2;
const FIEMAP_EXTENT_DATA_INLINE: u32 = 0x200;
const FIEMAP_EXTENT_DATA_TAIL: u32 = 0x400;

/// The ranges of `chunk`-byte chunks `extents` fall in, by physical offset:
/// sorted, merged `[first, last]` chunk indexes. `None` with `chunk == 0` or
/// when any extent does not locate its bytes (unknown, inline or in-tail).
fn extents_to_chunk_ranges(extents: &[Extent], chunk: u64) -> Option<Vec<(u64, u64)>> {
    if chunk == 0
        || extents.iter().any(|extent| {
            extent.flags
                & (FIEMAP_EXTENT_UNKNOWN | FIEMAP_EXTENT_DATA_INLINE | FIEMAP_EXTENT_DATA_TAIL)
                != 0
        })
    {
        return None;
    }
    let mut ranges: Vec<(u64, u64)> = extents
        .iter()
        .filter(|extent| extent.length > 0)
        .map(|extent| {
            (
                extent.physical / chunk,
                (extent.physical + extent.length - 1) / chunk,
            )
        })
        .collect();
    ranges.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (first, last) in ranges {
        match merged.last_mut() {
            Some((_, previous_last)) if first <= *previous_last + 1 => {
                *previous_last = (*previous_last).max(last);
            }
            _ => merged.push((first, last)),
        }
    }
    Some(merged)
}

/// The chunks of `chunk` bytes the file's allocated blocks fall in, as
/// sorted `[first, last]` ranges of chunk indexes by *physical* offset: for
/// a file inside a mounted ext4 image, that offset is the byte offset in the
/// image file itself. `None` when the file system does not map extents.
#[cfg(target_os = "linux")]
pub(super) fn chunk_ranges(file: &File, chunk: u64) -> Option<Vec<(u64, u64)>> {
    extents_to_chunk_ranges(&extents(file).ok()??, chunk)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn chunk_ranges(_file: &File, _chunk: u64) -> Option<Vec<(u64, u64)>> {
    None
}

/// Writes the decompressed chunk at its offset, leaving its zero runs as
/// holes.
pub(super) fn write_chunk(file: &File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    for (i, run) in data.chunks(ZERO_RUN).enumerate() {
        if run.iter().any(|&b| b != 0) {
            file.write_all_at(run, offset + (i * ZERO_RUN) as u64)?;
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
/// Pushes the volume or image at `source` as image `name`, also recorded
/// under each of `aliases`, with `scratch` holding the sparse copy of a
/// device meanwhile.
#[allow(clippy::too_many_arguments)]
pub(super) async fn push_named(
    name: &str,
    aliases: &[String],
    source: &Path,
    scratch: &Path,
    metadata: BTreeMap<String, String>,
    base: Option<&Path>,
    api_url: &str,
    chunk: u64,
) -> Result<PushReport> {
    let mut remote = Remote::connect().await?;
    remote.api_url = Some(api_url.trim_end_matches('/').to_string());
    push(
        &remote, name, aliases, source, scratch, metadata, base, chunk,
    )
    .await
}

/// Makes `target` a clone of the pulled image `base` that shares all its
/// blocks, for a round to write on while `base` stays as it was pulled;
/// `false`, leaving no `target`, when the file system cannot clone.
pub(super) fn clone_image(base: &Path, target: &Path) -> Result<bool> {
    let source = File::open(base)?;
    let size = source.metadata()?.len();
    let clone = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(target)?;
    clone.set_len(size)?;
    if clone_range(&source, &clone, 0, size)? {
        return Ok(true);
    }
    drop(clone);
    std::fs::remove_file(target)?;
    Ok(false)
}

#[cfg(target_os = "linux")]
/// Pulls image `name` into `target`, reading its chunks from S3 through the
/// HTTP API at `api_url` or from the earlier image `base`, and returns its
/// metadata. When `token` is provided, it overrides any environment token
/// without exporting secrets into process environment variables.
pub(super) async fn pull_named(
    name: &str,
    target: &Path,
    api_url: &str,
    base: Option<&Path>,
    token: Option<&str>,
) -> Result<BTreeMap<String, String>> {
    let mut remote = match token {
        Some(token) => Remote::connect_with_token(Some(token.to_string())).await?,
        None => Remote::connect().await?,
    };
    remote.api_url = Some(api_url.trim_end_matches('/').to_string());
    Ok(pull(&remote, name, target, DEFAULT_PULL_JOBS, base, None)
        .await?
        .metadata)
}

/// Where `pull` leaves the manifest of the image at `image`.
pub(super) fn manifest_path(image: &Path) -> PathBuf {
    let mut path = image.as_os_str().to_owned();
    path.push(".manifest");
    PathBuf::from(path)
}

/// An earlier image of the same layout, and which chunk each index held.
struct BaseImage {
    file: Arc<File>,
    chunks: HashMap<u64, String>,
}

impl BaseImage {
    /// `None` when `path` has no manifest or another size or chunk size.
    fn open(path: &Path, manifest: &ImageManifest) -> Option<Self> {
        let open = || -> Result<Option<Self>> {
            let base: ImageManifest = serde_json::from_slice(&std::fs::read(manifest_path(path))?)?;
            if base.version != manifest.version
                || base.size != manifest.size
                || base.chunk_bytes != manifest.chunk_bytes
            {
                return Ok(None);
            }
            Ok(Some(Self {
                file: Arc::new(File::open(path)?),
                chunks: base.chunks.into_iter().map(|c| (c.index, c.hash)).collect(),
            }))
        };
        open().unwrap_or_else(|e| {
            eprintln!("not pulling from {}: {e:#}", path.display());
            None
        })
    }

    fn holds(&self, chunk: &ImageChunk) -> bool {
        self.chunks.get(&chunk.index) == Some(&chunk.hash)
    }
}

#[cfg(target_os = "linux")]
/// The metadata image `name` was pushed with, read from its manifest alone.
pub(super) async fn metadata_named(name: &str) -> Result<BTreeMap<String, String>> {
    let data = Remote::connect()
        .await?
        .lookup(image_key(name), &format!("image named {name}"))
        .await?;
    let manifest: ImageManifest = serde_json::from_slice(&data)?;
    Ok(manifest.metadata)
}

async fn pull(
    remote: &Remote,
    name: &str,
    target: &Path,
    jobs: usize,
    base: Option<&Path>,
    expected_chunk: Option<u64>,
) -> Result<ImageManifest> {
    let started = Instant::now();
    let data = remote
        .lookup(image_key(name), &format!("image named {name}"))
        .await?;
    let manifest: ImageManifest = serde_json::from_slice(&data)?;
    if manifest.version != IMAGE_MANIFEST_VERSION {
        bail!("image {name} has manifest version {}", manifest.version);
    }
    check_manifest_layout(&manifest, expected_chunk)?;
    let base = base.and_then(|path| BaseImage::open(path, &manifest));
    let fetched: Vec<ImageChunk> = manifest
        .chunks
        .iter()
        .filter(|c| !base.as_ref().is_some_and(|b| b.holds(c)))
        .cloned()
        .collect();
    let s3 = SignedChunks::new(S3_CONNECT_TIMEOUT, S3_READ_TIMEOUT)?;
    let urls = signed_urls(remote, &s3.client, &fetched).await;
    let partial = target.with_extension("partial");
    let file = Arc::new(File::create(&partial)?);
    file.set_len(manifest.size)?;
    let cloned = Arc::new(AtomicU64::new(0));
    let (chunk_bytes, size) = (manifest.chunk_bytes, manifest.size);
    let written = stream::iter(&manifest.chunks)
        .map(|chunk| {
            let (s3, urls, file) = (&s3, &urls, file.clone());
            let cloned = cloned.clone();
            let base = base
                .as_ref()
                .filter(|b| b.holds(chunk))
                .map(|b| b.file.clone());
            async move {
                let offset = chunk.index * chunk_bytes;
                if let Some(base) = base {
                    return tokio::task::spawn_blocking(move || -> Result<()> {
                        let len = chunk_bytes.min(size - offset);
                        if copy_from_base(&base, &file, offset, len)? {
                            cloned.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(())
                    })
                    .await?;
                }
                let data = fetch_chunk(remote, s3, urls.get(&chunk.hash), chunk).await?;
                tokio::task::spawn_blocking(move || -> Result<()> {
                    let raw = zstd::bulk::decompress(&data, chunk_bytes as usize)?;
                    write_chunk(&file, offset, &raw)?;
                    Ok(())
                })
                .await?
            }
        })
        .buffer_unordered(jobs.max(1))
        .try_collect::<()>()
        .await
        .and_then(|()| Ok(file.sync_all()?));
    if let Err(e) = written {
        let _ = std::fs::remove_file(&partial);
        return Err(e);
    }
    std::fs::rename(&partial, target)?;
    std::fs::write(manifest_path(target), serde_json::to_vec(&manifest)?)?;
    let stored: i64 = fetched.iter().map(|c| c.size).sum();
    let signed = fetched
        .iter()
        .filter(|c| urls.contains_key(&c.hash))
        .count() as u64;
    eprintln!(
        "pulled image {name} from {}: {} MB of chunks into {} MB, {} of {} chunks from S3, {} from the base, {} of them cloned, in {:.1} s",
        manifest.created_at,
        stored >> 20,
        manifest.size >> 20,
        signed - s3.fallbacks.load(Ordering::Relaxed),
        manifest.chunks.len(),
        manifest.chunks.len() - fetched.len(),
        cloned.load(Ordering::Relaxed),
        started.elapsed().as_secs_f64()
    );
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// A server on a local port that answers each connection with `answer`,
    /// or keeps it open without a word when `None`; and how many it took.
    async fn s3(answer: Option<(u16, &'static [u8])>) -> (String, Arc<AtomicU64>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/chunk", listener.local_addr().unwrap());
        let taken = Arc::new(AtomicU64::new(0));
        let counter = taken.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut request = [0u8; 1024];
                    let _ = socket.read(&mut request).await;
                    match answer {
                        Some((status, body)) => {
                            let head = format!(
                                "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = socket.write_all(head.as_bytes()).await;
                            let _ = socket.write_all(body).await;
                        }
                        None => tokio::time::sleep(Duration::from_secs(60)).await,
                    }
                });
            }
        });
        (url, taken)
    }

    fn quick() -> SignedChunks {
        SignedChunks::new(Duration::from_millis(500), Duration::from_millis(300)).unwrap()
    }

    const CHUNK: &[u8] = b"the compressed chunk";

    #[tokio::test]
    async fn a_chunk_comes_from_s3_when_it_answers_whole() {
        let (url, _) = s3(Some((200, CHUNK))).await;
        let chunks = quick();
        let got = chunks
            .fetch(&url, "h", &DigestInfo::from_bytes(CHUNK))
            .await;
        assert_eq!(got.as_deref(), Some(CHUNK));
        assert_eq!(chunks.fallbacks.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn s3_that_stops_sending_is_left_for_the_rest_of_the_pull() {
        let (silent, _) = s3(None).await;
        let (answering, taken) = s3(Some((200, CHUNK))).await;
        let chunks = quick();
        let digest = DigestInfo::from_bytes(CHUNK);
        let started = Instant::now();
        assert!(chunks.fetch(&silent, "a", &digest).await.is_none());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        assert!(chunks.fetch(&answering, "b", &digest).await.is_none());
        assert_eq!(
            taken.load(Ordering::SeqCst),
            0,
            "no connection after S3 went quiet"
        );
        assert_eq!(chunks.fallbacks.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn a_connection_s3_refuses_also_leaves_it() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed = format!("http://{}/chunk", listener.local_addr().unwrap());
        drop(listener);
        let chunks = quick();
        assert!(chunks
            .fetch(&closed, "a", &DigestInfo::from_bytes(CHUNK))
            .await
            .is_none());
        assert!(chunks.unreachable.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn a_chunk_s3_lacks_or_spoils_leaves_s3_for_the_others() {
        let digest = DigestInfo::from_bytes(CHUNK);
        let chunks = quick();
        let (missing, _) = s3(Some((404, b""))).await;
        assert!(chunks.fetch(&missing, "a", &digest).await.is_none());
        let (spoilt, _) = s3(Some((200, b"other bytes"))).await;
        assert!(chunks.fetch(&spoilt, "b", &digest).await.is_none());
        assert!(!chunks.unreachable.load(Ordering::Relaxed));
        let (answering, _) = s3(Some((200, CHUNK))).await;
        assert_eq!(
            chunks.fetch(&answering, "c", &digest).await.as_deref(),
            Some(CHUNK)
        );
        assert_eq!(chunks.fallbacks.load(Ordering::Relaxed), 2);
    }

    fn sparse_image(dir: &Path, chunk: u64) -> (PathBuf, Vec<u8>, Vec<u8>) {
        let path = dir.join("image.raw");
        let file = File::create(&path).unwrap();
        file.set_len(6 * chunk).unwrap();
        let first: Vec<u8> = (0..chunk as usize / 2).map(|i| (i % 251) as u8).collect();
        let last: Vec<u8> = (0..1000).map(|i| (i % 7) as u8 + 1).collect();
        file.write_all_at(&first, 0).unwrap();
        file.write_all_at(&last, 4 * chunk + chunk - 500).unwrap();
        file.write_all_at(&vec![0u8; 4096], 2 * chunk).unwrap();
        (path, first, last)
    }

    #[derive(Default)]
    struct FakeS3 {
        held: std::sync::Mutex<HashSet<String>>,
        uploads: std::sync::Mutex<Vec<String>>,
        missing_calls: AtomicU64,
        drops_uploads: bool,
    }

    impl ChunkStore for FakeS3 {
        async fn missing(&self, chunks: &[ImageChunk]) -> Result<Option<HashSet<String>>> {
            self.missing_calls.fetch_add(1, Ordering::SeqCst);
            let held = self.held.lock().unwrap();
            Ok(Some(
                chunks
                    .iter()
                    .filter(|c| !held.contains(&c.hash))
                    .map(|c| c.hash.clone())
                    .collect(),
            ))
        }

        async fn upload(&self, digest: DigestInfo, data: Bytes) -> Result<()> {
            assert_eq!(DigestInfo::from_bytes(&data), digest);
            self.uploads.lock().unwrap().push(digest.hash_to_string());
            if !self.drops_uploads {
                self.held.lock().unwrap().insert(digest.hash_to_string());
            }
            Ok(())
        }
    }

    fn packed(file: &File, index: u64, chunk: u64, size: u64) -> ImageChunk {
        let data = pack_chunk(file, index, chunk, size).unwrap().unwrap();
        let digest = DigestInfo::from_bytes(&data);
        ImageChunk {
            index,
            hash: digest.hash_to_string(),
            size: digest.size,
        }
    }

    #[tokio::test]
    async fn a_group_is_asked_for_once_and_uploads_only_what_the_store_lacks() {
        let s3 = Arc::new(FakeS3::default());
        let dir = tempfile::TempDir::new().unwrap();
        let chunk = 1 << 20;
        let (path, _, _) = sparse_image(dir.path(), chunk);
        let file = Arc::new(File::open(&path).unwrap());
        let size = file.metadata().unwrap().len();
        let indexes = data_chunks(&file, size, chunk).unwrap();
        let (chunks, uploaded, bytes) = pack_and_upload(
            s3.clone(),
            None,
            &file,
            size,
            chunk,
            indexes.clone(),
            HashMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(chunks.len(), 3);
        assert_eq!(uploaded, 3);
        assert!(bytes > 0);
        assert_eq!(s3.missing_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            chunks.iter().map(|chunk| chunk.index).collect::<Vec<_>>(),
            vec![0, 4, 5]
        );

        let (again, uploaded_again, _) = pack_and_upload(
            s3.clone(),
            None,
            &file,
            size,
            chunk,
            indexes,
            HashMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(again, chunks);
        assert_eq!(uploaded_again, 0);
        assert_eq!(s3.missing_calls.load(Ordering::SeqCst), 2);
        assert_eq!(s3.uploads.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn a_push_asks_in_groups_of_a_thousand_chunks() {
        let s3 = Arc::new(FakeS3::default());
        let dir = tempfile::TempDir::new().unwrap();
        let chunk = 4096u64;
        let path = dir.path().join("many.raw");
        let written = File::create(&path).unwrap();
        written.set_len(1001 * chunk).unwrap();
        written.write_all_at(&vec![7u8; chunk as usize], 0).unwrap();
        for index in 1..1001u64 {
            written
                .write_all_at(&[(index % 250 + 1) as u8; 128], index * chunk)
                .unwrap();
        }
        drop(written);
        let file = Arc::new(File::open(&path).unwrap());
        let indexes = data_chunks(&file, 1001 * chunk, chunk).unwrap();
        assert_eq!(indexes.len(), 1001);
        let (chunks, uploaded, _) = pack_and_upload(
            s3.clone(),
            None,
            &file,
            1001 * chunk,
            chunk,
            indexes,
            HashMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(chunks.len(), 1001);
        assert_eq!(
            uploaded, 251,
            "250 repeated patterns plus the full-page chunk"
        );
        assert_eq!(s3.missing_calls.load(Ordering::SeqCst), 2);
        assert!(chunks.windows(2).all(|pair| pair[0].index < pair[1].index));
    }

    #[tokio::test]
    async fn a_group_also_closes_on_packed_bytes() {
        let s3 = Arc::new(FakeS3::default());
        let dir = tempfile::TempDir::new().unwrap();
        let chunk = 64 << 20;
        let path = dir.path().join("big.raw");
        let written = File::create(&path).unwrap();
        let mut state = 0x12345678u64;
        let mut block = vec![0u8; 1 << 20];
        for index in 0..320u64 {
            for byte in block.iter_mut() {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *byte = state as u8;
            }
            written.write_all_at(&block, index << 20).unwrap();
        }
        drop(written);
        let file = Arc::new(File::open(&path).unwrap());
        let size = 5 * chunk as u64;
        let indexes = data_chunks(&file, size, chunk as u64).unwrap();
        assert_eq!(indexes.len(), 5);
        let (chunks, uploaded, _) = pack_and_upload(
            s3.clone(),
            None,
            &file,
            size,
            chunk as u64,
            indexes,
            HashMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(chunks.len(), 5);
        assert_eq!(uploaded, 5);
        assert_eq!(s3.missing_calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn the_chunk_size_flag_is_a_power_of_two_within_bounds() {
        let args = |value: &str| vec!["--chunk-bytes".to_string(), value.to_string()];
        assert_eq!(chunk_bytes_flag(&[]).unwrap(), IMAGE_CHUNK_BYTES);
        assert_eq!(chunk_bytes_flag(&args("1048576")).unwrap(), 1 << 20);
        assert_eq!(chunk_bytes_flag(&args("4096")).unwrap(), 4096);
        assert_eq!(chunk_bytes_flag(&args("134217728")).unwrap(), 128 << 20);
        for bad in ["0", "3000000", "2048", "268435456", "536870912", "abc"] {
            assert!(chunk_bytes_flag(&args(bad)).is_err(), "{bad} must fail");
        }
    }

    #[tokio::test]
    async fn an_image_names_only_chunks_s3_holds_inherited_ones_too() {
        let dir = tempfile::TempDir::new().unwrap();
        let chunk = 1 << 20;
        let (path, _, _) = sparse_image(dir.path(), chunk);
        let file = Arc::new(File::open(&path).unwrap());
        let size = file.metadata().unwrap().len();
        let mut chunks: Vec<ImageChunk> = [0, 4, 5]
            .iter()
            .map(|&index| packed(&file, index, chunk, size))
            .collect();
        let expired = chunks[1].clone();
        let stale_base = ImageChunk {
            hash: "0".repeat(64),
            ..chunks[2].clone()
        };
        let actual_last = chunks[2].clone();
        chunks[2] = stale_base;
        let s3 = FakeS3::default();
        s3.held.lock().unwrap().insert(chunks[0].hash.clone());

        let restored = complete_on_s3(&s3, &file, size, chunk, &mut chunks)
            .await
            .unwrap();

        assert_eq!(restored, 2);
        assert_eq!(chunks[1], expired);
        assert_eq!(chunks[2], actual_last);
        assert_eq!(s3.missing(&chunks).await.unwrap(), Some(HashSet::new()));
        assert_eq!(
            complete_on_s3(&s3, &file, size, chunk, &mut chunks)
                .await
                .unwrap(),
            0
        );

        let lossy = FakeS3 {
            drops_uploads: true,
            ..FakeS3::default()
        };
        let error = complete_on_s3(&lossy, &file, size, chunk, &mut chunks)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("still lacks 3 chunks"),
            "{error:#}"
        );
    }

    #[test]
    fn only_the_chunks_holding_data_are_cut() {
        let dir = tempfile::TempDir::new().unwrap();
        let chunk = 1 << 20;
        let (path, _, _) = sparse_image(dir.path(), chunk);
        let file = File::open(&path).unwrap();
        let size = file.metadata().unwrap().len();
        let indexes = data_chunks(&file, size, chunk).unwrap();
        assert!(indexes.starts_with(&[0]), "{indexes:?}");
        assert!(indexes.ends_with(&[4, 5]), "{indexes:?}");
        assert!(
            !indexes.contains(&1) && !indexes.contains(&3),
            "{indexes:?}"
        );
        assert_eq!(pack_chunk(&file, 2, chunk, size).unwrap(), None);
    }

    #[test]
    fn a_chunk_taken_from_the_base_keeps_its_bytes_whether_cloned_or_copied() {
        let dir = tempfile::TempDir::new().unwrap();
        let chunk = 1 << 20;
        let (path, first, last) = sparse_image(dir.path(), chunk);
        let base = File::open(&path).unwrap();
        let size = base.metadata().unwrap().len();
        let target = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.path().join("next.raw"))
            .unwrap();
        target.set_len(size).unwrap();

        let cloned = [0, 4, 5].map(|index| {
            copy_from_base(
                &base,
                &target,
                index * chunk,
                chunk.min(size - index * chunk),
            )
            .unwrap()
        });
        assert!(cloned.iter().all(|&c| c == cloned[0]), "{cloned:?}");
        let mut back = vec![0u8; size as usize];
        target.read_exact_at(&mut back, 0).unwrap();
        assert_eq!(&back[..first.len()], first.as_slice());
        let end = (4 * chunk + chunk - 500) as usize;
        assert_eq!(&back[end..end + last.len()], last.as_slice());
        assert!(back[chunk as usize..4 * chunk as usize]
            .iter()
            .all(|&b| b == 0));
    }

    #[test]
    fn a_chunk_is_inherited_only_where_both_images_map_the_same_blocks() {
        let extent = |logical, physical, length, flags| Extent {
            logical,
            physical,
            length,
            flags,
        };
        let base = [
            extent(0, 1000, 150, FIEMAP_EXTENT_SHARED),
            extent(200, 5000, 100, FIEMAP_EXTENT_SHARED | FIEMAP_EXTENT_LAST),
        ];
        let written = [
            extent(0, 1000, 50, FIEMAP_EXTENT_SHARED),
            extent(50, 9000, 10, 0),
            extent(60, 1060, 90, FIEMAP_EXTENT_SHARED),
            extent(200, 5000, 100, FIEMAP_EXTENT_LAST),
        ];
        let same = |index| chunk_extents(&base, index, 100) == chunk_extents(&written, index, 100);
        assert!(!same(0), "a block of chunk 0 was written");
        assert!(
            same(1),
            "chunk 1 has the base's blocks past the split extent"
        );
        assert!(
            same(2),
            "the flags that tell nothing of the bytes do not count"
        );
        assert_eq!(
            chunk_extents(&base, 1, 100),
            vec![extent(100, 1100, 50, 0)],
            "clipped to the chunk"
        );
        let trimmed = [extent(0, 1000, 150, 0)];
        assert_ne!(
            chunk_extents(&base, 2, 100),
            chunk_extents(&trimmed, 2, 100),
            "a range the base had that is now a hole changed"
        );
    }

    #[test]
    fn a_clone_inherits_every_chunk_but_the_one_written_after() {
        let dir = tempfile::TempDir::new().unwrap();
        let chunk = IMAGE_CHUNK_BYTES;
        let base_path = dir.path().join("base.img");
        let base = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&base_path)
            .unwrap();
        base.set_len(3 * chunk).unwrap();
        for index in 0..3u64 {
            base.write_all_at(&vec![index as u8 + 1; 8192], index * chunk)
                .unwrap();
        }
        base.sync_all().unwrap();
        let listed: Vec<ImageChunk> = (0..3)
            .map(|index| ImageChunk {
                index,
                hash: format!("{index:064x}"),
                size: 1,
            })
            .collect();
        let manifest = ImageManifest {
            version: IMAGE_MANIFEST_VERSION,
            name: "warm/p/1".to_string(),
            created_at: String::new(),
            size: 3 * chunk,
            chunk_bytes: chunk,
            chunks: listed.clone(),
            metadata: BTreeMap::new(),
        };
        std::fs::write(
            manifest_path(&base_path),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let next = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.path().join("next.img"))
            .unwrap();
        next.set_len(3 * chunk).unwrap();
        if !copy_from_base(&base, &next, 0, 3 * chunk).unwrap() {
            assert!(
                inherited_chunks(&next, &base_path, 3 * chunk, chunk)
                    .unwrap()
                    .is_empty(),
                "a copy does not share the base's blocks"
            );
            return;
        }
        next.write_all_at(b"written by the job", chunk + 100)
            .unwrap();
        let inherited = inherited_chunks(&next, &base_path, 3 * chunk, chunk).unwrap();
        let mut indexes: Vec<u64> = inherited.keys().copied().collect();
        indexes.sort_unstable();
        assert_eq!(indexes, vec![0, 2]);
        assert_eq!(inherited[&2], listed[2]);
        assert!(
            inherited_chunks(&next, &base_path, 3 * chunk, 2 * chunk)
                .unwrap()
                .is_empty(),
            "another layout inherits nothing, with chunks listed or not"
        );
    }

    #[test]
    fn a_base_of_another_layout_inherits_nothing() {
        let dir = tempfile::TempDir::new().unwrap();
        let base_path = dir.path().join("base.img");
        std::fs::write(&base_path, b"base").unwrap();
        let manifest = ImageManifest {
            version: IMAGE_MANIFEST_VERSION,
            name: "warm/p/1".to_string(),
            created_at: String::new(),
            size: 3 << 20,
            chunk_bytes: 1 << 20,
            chunks: Vec::new(),
            metadata: BTreeMap::new(),
        };
        std::fs::write(
            manifest_path(&base_path),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let next = dir.path().join("next.img");
        std::fs::write(&next, b"next").unwrap();
        assert!(
            inherited_chunks(&File::open(&next).unwrap(), &base_path, 3 << 20, 2 << 20)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn only_a_base_cut_the_same_way_is_inherited_from() {
        let manifest = ImageManifest {
            version: IMAGE_MANIFEST_VERSION,
            name: "warm/p/1".to_string(),
            created_at: String::new(),
            size: 3 << 20,
            chunk_bytes: 1 << 20,
            chunks: vec![ImageChunk {
                index: 0,
                hash: "aa".repeat(32),
                size: 7,
            }],
            metadata: BTreeMap::new(),
        };
        assert!(same_layout(&manifest, 3 << 20, 1 << 20));
        assert!(!same_layout(&manifest, 3 << 20, 2 << 20));
        assert!(!same_layout(&manifest, 3 << 20, 64 << 20));
        assert!(!same_layout(&manifest, 4 << 20, 1 << 20));
    }

    #[test]
    fn a_pulled_manifest_layout_is_validated() {
        let manifest = |chunk_bytes, size, indexes: Vec<u64>| ImageManifest {
            version: IMAGE_MANIFEST_VERSION,
            name: "warm/p/1".to_string(),
            created_at: String::new(),
            size,
            chunk_bytes,
            chunks: indexes
                .into_iter()
                .map(|index| ImageChunk {
                    index,
                    hash: "0".repeat(64),
                    size: 1,
                })
                .collect(),
            metadata: BTreeMap::new(),
        };
        let good = manifest(64 << 20, 3 * (64 << 20), vec![0, 2]);
        assert!(check_manifest_layout(&good, None).is_ok());
        assert!(check_manifest_layout(&good, Some(64 << 20)).is_ok());
        assert!(check_manifest_layout(&good, Some(1 << 20)).is_err());
        assert!(check_manifest_layout(&manifest(0, 1024, vec![0]), None).is_err());
        assert!(check_manifest_layout(&manifest(3 << 20, 1024, vec![0]), None).is_err());
        assert!(check_manifest_layout(&manifest(256 << 20, 1024, vec![0]), None).is_err());
        assert!(check_manifest_layout(&manifest(64 << 20, 3 * (64 << 20), vec![3]), None).is_err());
    }

    #[test]
    fn chunk_ranges_merge_and_reject_unmapped_extents() {
        let extent = |logical, physical, length, flags| Extent {
            logical,
            physical,
            length,
            flags,
        };
        let mapped = [
            extent(0, 3 * 4096, 4096, 0),
            extent(4096, 4096, 8192, 0),
            extent(8192, 2 * 4096, 4096, 0),
            extent(12288, 10 * 4096, 4096, 0),
        ];
        assert_eq!(
            extents_to_chunk_ranges(&mapped, 4096),
            Some(vec![(1, 3), (10, 10)])
        );
        assert_eq!(extents_to_chunk_ranges(&mapped, 0), None);
        assert_eq!(FIEMAP_EXTENT_UNKNOWN, 0x2);
        assert_eq!(FIEMAP_EXTENT_DATA_INLINE, 0x200);
        assert_eq!(FIEMAP_EXTENT_DATA_TAIL, 0x400);
        for flags in [0x2, 0x200, 0x400] {
            assert_eq!(
                extents_to_chunk_ranges(&[extent(0, 0, 4096, flags)], 4096),
                None,
                "kernel flag {flags:#x} must reject the mapping"
            );
        }
    }

    #[test]
    fn a_packed_chunk_writes_back_the_same_bytes_and_keeps_its_zeros_sparse() {
        let dir = tempfile::TempDir::new().unwrap();
        let chunk = 4 << 20;
        let (path, first, _) = sparse_image(dir.path(), chunk);
        let file = File::open(&path).unwrap();
        let size = file.metadata().unwrap().len();
        let packed = pack_chunk(&file, 0, chunk, size).unwrap().unwrap();
        assert_eq!(
            packed,
            pack_chunk(&file, 0, chunk, size).unwrap().unwrap(),
            "the same chunk must compress to the same blob, or generations never share one"
        );

        let out = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.path().join("out.raw"))
            .unwrap();
        out.set_len(chunk).unwrap();
        let raw = zstd::bulk::decompress(&packed, chunk as usize).unwrap();
        write_chunk(&out, 0, &raw).unwrap();
        let mut back = vec![0u8; chunk as usize];
        out.read_exact_at(&mut back, 0).unwrap();
        assert_eq!(&back[..first.len()], first.as_slice());
        assert!(back[first.len()..].iter().all(|&b| b == 0));
        assert!(
            data_chunks(&out, chunk, 1 << 20).unwrap().len() < 4,
            "the zero half must stay a hole"
        );
    }
}
