//! `ferris-runner job-warm <type>`: before a job in an ephemeral pod, a warm
//! generation becomes the pod's Bazel cache through an overlay, and the
//! server of the job's type comes back from it.
//!
//! The generation is the block image a producer Job published for the
//! profile that serves this job (`GET /api/warm-images` for `JOB_NAME`).
//! That image is pulled and its server dumps decompressed once per node into
//! `FERRIS_CENTRAL_DIR`, by the leader's prefetch or the node's first job
//! that needs it; every job pod there mounts it and resumes from those files
//! read-only. The type `cache` only mounts the generation, for jobs with no
//! warm server of their own.

use std::collections::{BTreeMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{bail, Context, Result};
use rbe_core::warm_protocol::WarmImage;

use crate::{bazel_server, image, nbd, volume};

/// The type whose job pods only take the generation's files.
const CACHE_ONLY: &str = "cache";
/// The type `prefetch` takes images as: with their dumps decompressed.
const PREFETCH: &str = "prefetch";
/// Held by the one pull or unpacking a node does at a time; always taken
/// after the profile's own lock.
const PULL_LOCK: &str = ".pull.lock";
/// An image takes 14-24 GB and its dumps a few more; the kubelet starts
/// evicting pods with 10 % of a CI node's 300 GB left.
const DEFAULT_MIN_FREE: u64 = 80 << 30;
/// `xino=off` hands the lower layer's inode numbers to Bazel unchanged, so a
/// restored server does not reload its packages.
const OVERLAY_OPTIONS: &str = "xino=off,index=off";
/// Safety TTL for mount leases in case a pod is killed between acquire and mount.
const DEFAULT_LEASE_TTL_SECS: u64 = 600;
/// Wait window for `nbd-daemon` on a freshly joined node during prefetch.
const DEFAULT_PREFETCH_NBD_WAIT_SECS: u64 = 15;
/// Maximum time `prefetch` waits for the daemon to hydrate dump extents.
const DEFAULT_DUMP_WAIT_TIMEOUT_SECS: u64 = 1800;

/// Parses an opt-in boolean environment variable (`1`, `true`, `yes`, `on`).
fn parse_bool_flag(value: Option<&str>) -> bool {
    value.is_some_and(|raw| {
        matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// Where things are, from the environment the runner gives the job pod.
#[derive(Clone)]
struct Settings {
    cache: PathBuf,
    scratch: PathBuf,
    metrics: PathBuf,
    central: PathBuf,
    /// Free space a pull leaves room for on the central directory's file
    /// system, by removing other profiles' images no pod has mounted.
    min_free: u64,
    api: Option<String>,
    token: String,
    job: String,
    repo: String,
    /// When set, the Bazel configuration that records the mounted generation.
    bazelrc: Option<PathBuf>,
    /// Opt-in lazy NBD block device mode (`FERRIS_LAZY_BLOCKS` or `--lazy`).
    lazy_blocks: bool,
    /// Control socket of `ferris-runner nbd-daemon`.
    nbd_socket: PathBuf,
    /// Lease TTL passed to `nbd-daemon` while mounting and unpacking.
    nbd_lease_ttl_secs: u64,
    /// How long to wait for `nbd_socket` before falling back to eager pull.
    nbd_wait: Duration,
}

impl Settings {
    fn from_env() -> Self {
        Self::from_env_with_default_wait(0)
    }

    fn from_env_with_default_wait(default_wait_secs: u64) -> Self {
        let path = |name: &str, default: &str| {
            PathBuf::from(rbe_core::env::var(name).unwrap_or_else(|_| default.to_string()))
        };
        let lookup = rbe_core::env::non_empty;
        let central = path("FERRIS_CENTRAL_DIR", "/var/lib/ferris-central");
        let nbd_socket = nbd::socket_path(&central);
        let nbd_lease_ttl_secs = lookup("FERRIS_NBD_LEASE_TTL_SECS")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_LEASE_TTL_SECS);
        let nbd_wait_secs = lookup("FERRIS_NBD_CONNECT_WAIT_SECS")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(default_wait_secs);
        Self {
            cache: path("FERRIS_CACHE", "/home/podman/.cache"),
            scratch: path("FERRIS_SCRATCH", "/scratch"),
            metrics: path("FERRIS_METRICS_DIR", "/var/lib/ferris-metrics"),
            central,
            min_free: rbe_core::env::var("FERRIS_CENTRAL_MIN_FREE")
                .ok()
                .and_then(|size| volume::parse_size(&size).ok())
                .unwrap_or(DEFAULT_MIN_FREE),
            api: rbe_core::env::non_empty("FERRIS_API_URL"),
            token: lookup("FERRIS_CI_TOKEN")
                .or_else(|| {
                    lookup("FERRIS_CI_TOKEN_FILE").and_then(|path| {
                        std::fs::read_to_string(path)
                            .ok()
                            .map(|content| content.trim().to_string())
                            .filter(|t| !t.is_empty())
                    })
                })
                .unwrap_or_default(),
            job: renamed(lookup, "JOB_NAME", "CI_JOB_NAME"),
            repo: renamed(lookup, "REPO_URL", "CI_PROJECT_URL"),
            bazelrc: lookup("FERRIS_JOB_BAZELRC").map(PathBuf::from),
            lazy_blocks: parse_bool_flag(lookup("FERRIS_LAZY_BLOCKS").as_deref()),
            nbd_socket,
            nbd_lease_ttl_secs,
            nbd_wait: Duration::from_secs(nbd_wait_secs),
        }
    }
}

/// `name`, or else `alias`, the GitLab variable it replaces, which is still
/// read for one release and says so on stderr.
fn renamed(var: impl Fn(&str) -> Option<String>, name: &str, alias: &str) -> String {
    var(name)
        .or_else(|| {
            let value = var(alias)?;
            eprintln!("ferris: {alias} is read as {name}; set {name}, {alias} stops being read in the next release");
            Some(value)
        })
        .unwrap_or_default()
}

/// No published image serves a job: not a failure of the node, whose pods of
/// that job start cold.
#[derive(Debug)]
struct NoImage(String);

impl std::fmt::Display for NoImage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "no warm image serves {} or its repository", self.0)
    }
}

impl std::error::Error for NoImage {}

/// A generation as a job pod uses it.
struct Generation {
    id: String,
    lower: PathBuf,
    images: PathBuf,
    output_user_root: PathBuf,
    only: PathBuf,
    /// Whether to resume the job type's server from it: not for the type
    /// `cache`, nor from an image no profile of the job made.
    resume: bool,
    /// Active NBD lease while the mount and unpack are being set up.
    lease: Option<nbd::LeaseGuard>,
}

impl Generation {
    fn release_lease(&mut self) {
        if let Some(mut lease) = self.lease.take() {
            lease.release_now();
        }
    }
}

/// `ferris-runner prefetch [--lazy] <job>...`: takes onto the node, for each CI job, the
/// image `job-warm` would pull for it with its dumps decompressed, so the
/// job's pods there find both in place. In lazy mode (`FERRIS_LAZY_BLOCKS=1` or
/// `--lazy`), registers the image with `nbd-daemon` and waits only for its CRIU
/// dump extents before unpacking and exiting, falling back to an eager pull if
/// no daemon is reachable. A job no image serves yet is left out rather than
/// failing the node: the leader keeps a node tainted until a prefetch succeeds
/// there, and one missing image held every new node empty for the whole taint
/// grace while jobs queued.
pub fn prefetch(jobs: &[String], force_lazy: bool) -> Result<()> {
    let mut settings = Settings::from_env_with_default_wait(DEFAULT_PREFETCH_NBD_WAIT_SECS);
    settings.lazy_blocks |= force_lazy;
    if settings.lazy_blocks && !settings.nbd_wait.is_zero() {
        let nbd_client = nbd::Client::new(settings.nbd_socket.clone());
        let _ = nbd_client.wait_until_available(settings.nbd_wait);
        settings.nbd_wait = Duration::ZERO;
    }
    let mut failed = Vec::new();
    for (i, job) in jobs.iter().enumerate() {
        let started = Instant::now();
        let settings = Settings {
            job: job.clone(),
            scratch: settings.scratch.join(format!("prefetch-{i}")),
            ..settings.clone()
        };
        let taken = central_generation(&settings, PREFETCH).and_then(|mut generation| {
            let res = volume::unmount(&generation.lower).map(|()| generation.id.clone());
            generation.release_lease();
            res
        });
        match taken {
            Ok(id) => eprintln!(
                "ferris: {job} has {id} on the node, in {:.1} s",
                started.elapsed().as_secs_f64()
            ),
            Err(e) if e.downcast_ref::<NoImage>().is_some() => {
                eprintln!("ferris: {e}; its pods on this node start cold");
            }
            Err(e) => {
                eprintln!("ferris: prefetching the image of {job} failed: {e:#}");
                failed.push(job.as_str());
            }
        }
    }
    if !failed.is_empty() {
        bail!("no image on the node for {}", failed.join(", "));
    }
    Ok(())
}

pub fn run(job_type: &str, force_lazy: bool) -> Result<()> {
    let mut settings = Settings::from_env();
    settings.lazy_blocks |= force_lazy;
    run_with_settings(&settings, job_type)
}

/// Runs a single restore on behalf of `ferris-runner warm-helper`, pinning the
/// repository URL and bearer token supplied by the sidecar rather than reading
/// untrusted job inputs or process environment tokens.
pub fn run_for_helper(
    job_type: &str,
    repo: &str,
    token: &str,
    force_lazy: bool,
) -> Result<crate::warm_helper::WarmOutcome> {
    let mut settings = Settings::from_env();
    settings.job = job_type.to_string();
    settings.repo = repo.to_string();
    settings.token = token.to_string();
    settings.lazy_blocks |= force_lazy;
    match run_with_settings(&settings, job_type) {
        Ok(()) => {
            let workspace_file = settings.scratch.join("workspace");
            let workspace = std::fs::read_to_string(&workspace_file)
                .map(|raw| raw.trim().to_string())
                .unwrap_or_default();
            Ok(crate::warm_helper::WarmOutcome::Restored { workspace })
        }
        Err(e) if e.downcast_ref::<NoImage>().is_some() => {
            Ok(crate::warm_helper::WarmOutcome::Cold(e.to_string()))
        }
        Err(e) => Err(e),
    }
}

fn run_with_settings(settings: &Settings, job_type: &str) -> Result<()> {
    let started = Instant::now();
    let outcome = warm(settings, job_type);
    if outcome.is_err() {
        declare_cold(settings.bazelrc.as_deref());
    }
    if let Err(e) = count_warmup(&settings.metrics, job_type, outcome.is_ok(), started) {
        eprintln!("ferris: could not count the warm-up: {e:#}");
    }
    outcome
}

fn declare_cold(bazelrc: Option<&Path>) {
    if let Some(bazelrc) = bazelrc {
        if let Err(error) = crate::prepare::append_warm_image(bazelrc, "") {
            eprintln!("ferris: could not record cold-start metadata: {error:#}");
        }
    }
}

fn warm(settings: &Settings, job_type: &str) -> Result<()> {
    let mut generation = central_generation(settings, job_type)?;
    let outcome = (|| -> Result<()> {
        let scratch = &settings.scratch;
        let upper = scratch.join("upper");
        let work = scratch.join("work");
        for dir in [&upper, &work, &scratch.join("criu"), &settings.cache] {
            std::fs::create_dir_all(dir)?;
        }
        let lower_meta = std::fs::metadata(&generation.lower)?;
        std::os::unix::fs::chown(&upper, Some(lower_meta.uid()), Some(lower_meta.gid()))?;
        std::fs::set_permissions(&upper, std::fs::Permissions::from_mode(lower_meta.mode()))?;
        volume::mount(
            Path::new("overlay"),
            &settings.cache,
            "overlay",
            0,
            &format!(
                "lowerdir={},upperdir={},workdir={},{OVERLAY_OPTIONS}",
                generation.lower.display(),
                upper.display(),
                work.display()
            ),
        )?;
        if generation.resume {
            bazel_server::resume_all(
                &generation.output_user_root,
                Some(&scratch.join("criu")),
                Some(&generation.images),
                Some(&generation.only),
                false,
            )?;
        }
        record_generation_metadata(
            scratch,
            settings.bazelrc.as_deref(),
            generation.resume,
            &generation.id,
        )
    })();
    if outcome.is_err() {
        let _ = volume::unmount(&generation.lower);
    }
    generation.release_lease();
    outcome
}

fn record_generation_metadata(
    scratch: &Path,
    bazelrc: Option<&Path>,
    resume: bool,
    image: &str,
) -> Result<()> {
    let declared = if resume { image } else { "" };
    let generation_file = scratch.join("generation");
    std::fs::write(&generation_file, format!("{declared}\n"))?;
    let _ = std::fs::set_permissions(&generation_file, std::fs::Permissions::from_mode(0o644));
    if let Some(bazelrc) = bazelrc {
        if let Err(error) = crate::prepare::append_warm_image(bazelrc, declared) {
            eprintln!("ferris: could not record warm-image metadata: {error:#}");
        }
    }
    Ok(())
}

/// Identifier for this pod or process when acquiring a lease from `nbd-daemon`.
fn lease_holder() -> String {
    rbe_core::env::non_empty("POD_NAME").unwrap_or_else(|| format!("pid-{}", std::process::id()))
}

/// Acquires a read-only NBD device from `nbd-daemon` and mounts its ext4
/// filesystem at `mounted`. In `prefetch` mode, waits only for the CRIU dump
/// extents to hydrate before mounting.
fn acquire_lazy_generation(
    client: &nbd::Client,
    image_name: &str,
    settings: &Settings,
    job_type: &str,
    mounted: &Path,
) -> Result<(nbd::LeaseGuard, BTreeMap<String, String>)> {
    if job_type == PREFETCH {
        client.register(
            image_name,
            true,
            Some(Duration::from_secs(DEFAULT_DUMP_WAIT_TIMEOUT_SECS)),
        )?;
    }
    let holder = lease_holder();
    let acquired = client.acquire(image_name, &holder, Some(settings.nbd_lease_ttl_secs))?;
    let guard = nbd::LeaseGuard::new(client.clone(), acquired.lease_id);
    let device = nbd::ensure_nbd_node(acquired.index)?;
    volume::mount_ro_ext4(&device, mounted)?;
    Ok((guard, acquired.metadata))
}

/// The published image of the profile that served most of this job's
/// builds, pulled once per node (or attached lazily through `nbd-daemon`)
/// and mounted read-only here. When no profile serves the job, the
/// repository's newest image gives it the checkout and the external repos
/// without a server.
fn central_generation(settings: &Settings, job_type: &str) -> Result<Generation> {
    let api = settings
        .api
        .as_deref()
        .context("no generation on the node and no FERRIS_API_URL")?;
    let mut runtime = Some(tokio::runtime::Runtime::new()?);
    let found = {
        let rt = runtime.as_ref().expect("runtime initialized");
        match rt.block_on(find_image(settings, api, false))? {
            Some(found) => found,
            None => rt
                .block_on(find_image(settings, api, true))?
                .ok_or_else(|| NoImage(settings.job.clone()))?,
        }
    };
    if found.fallback {
        eprintln!(
            "ferris: no profile serves {}; taking the files of {}",
            settings.job, found.published.image
        );
    }
    let resume = job_type != CACHE_ONLY && !found.fallback;
    let profile = found.profile.id.clone();
    let image_name = found.published.image.clone();
    let stem = image_name.replace('/', "_");
    let file = settings.central.join(format!("{stem}.img"));
    let meta_file = file.with_extension("img.json");
    let images = settings.central.join(format!("{stem}.images"));
    let mounted = settings.scratch.join("gen");
    std::fs::create_dir_all(&settings.central)?;
    std::fs::create_dir_all(&mounted)?;
    let lock = lock(&settings.central.join(format!("{profile}.lock")))?;
    let nbd_client = nbd::Client::new(settings.nbd_socket.clone());

    let mut lazy_result: Option<(nbd::LeaseGuard, BTreeMap<String, String>)> = None;
    if settings.lazy_blocks {
        if !settings.nbd_wait.is_zero() {
            let _ = nbd_client.wait_until_available(settings.nbd_wait);
        }
        match acquire_lazy_generation(&nbd_client, &image_name, settings, job_type, &mounted) {
            Ok((guard, metadata)) => {
                drop(runtime.take());
                let lazy_backing = settings
                    .central
                    .join(format!("{}.img", nbd::image_stem(&image_name)));
                if let Err(e) = make_room_with_nbd(
                    &settings.central,
                    &profile,
                    settings.min_free,
                    Some(&nbd_client),
                )
                .and_then(|()| {
                    collect_images_with_nbd(
                        &settings.central,
                        &profile,
                        Some(&image_name),
                        &lazy_backing,
                        Some(&nbd_client),
                    )
                }) {
                    let _ = volume::unmount(&mounted);
                    drop(guard);
                    return Err(e);
                }
                lazy_result = Some((guard, metadata));
            }
            Err(e) if e.downcast_ref::<nbd::DaemonUnavailable>().is_some() => {
                eprintln!("ferris: {e}; falling back to eager pull");
            }
            Err(e) => return Err(e),
        }
    }

    let (lease, metadata) = match lazy_result {
        Some((guard, metadata)) => (Some(guard), metadata),
        None => {
            let rt = runtime.take().expect("runtime alive for eager pull");
            if !meta_file.exists() {
                one_pull_at_a_time(&settings.central, || {
                    make_room_with_nbd(
                        &settings.central,
                        &profile,
                        settings.min_free,
                        Some(&nbd_client),
                    )?;
                    let base = newest_image(&settings.central, &profile, &file)?;
                    let token = (!settings.token.is_empty()).then_some(settings.token.as_str());
                    let metadata = rt.block_on(image::pull_named(
                        &image_name,
                        &file,
                        api,
                        base.as_deref(),
                        token,
                    ))?;
                    let partial = meta_file.with_extension("partial");
                    std::fs::write(&partial, serde_json::to_vec(&metadata)?)?;
                    Ok(std::fs::rename(&partial, &meta_file)?)
                })?;
            }
            drop(rt);
            collect_images_with_nbd(
                &settings.central,
                &profile,
                Some(&image_name),
                &file,
                Some(&nbd_client),
            )?;
            volume::mount_image(&file, &mounted)?;
            let metadata: BTreeMap<String, String> =
                serde_json::from_slice(&std::fs::read(&meta_file)?)?;
            (None, metadata)
        }
    };

    let prepare_generation = (|| -> Result<Generation> {
        let field = |key: &str| {
            metadata
                .get(key)
                .cloned()
                .with_context(|| format!("image {image_name} has no {key}"))
        };
        if Path::new(&field("cache")?) != settings.cache {
            bail!("{image_name} was warmed for another cache directory");
        }
        let output_user_root = PathBuf::from(field("output_user_root")?);
        let workspace_value = field("workspace")?;
        let repo_root_value = metadata.get("repo_root").cloned();
        let cache_str = settings.cache.display().to_string();
        rbe_core::warm_protocol::validate_repo_root(
            &workspace_value,
            repo_root_value.as_deref(),
            &cache_str,
        )
        .map_err(|err| {
            anyhow::anyhow!("image {image_name} has invalid workspace/repo_root: {err}")
        })?;
        let workspace_file = settings.scratch.join("workspace");
        std::fs::write(&workspace_file, format!("{workspace_value}\n"))?;
        let _ = std::fs::set_permissions(&workspace_file, std::fs::Permissions::from_mode(0o644));
        let repo_root_file = settings.scratch.join("repo_root");
        if let Some(repo_root) = repo_root_value {
            std::fs::write(&repo_root_file, format!("{repo_root}\n"))?;
            let _ =
                std::fs::set_permissions(&repo_root_file, std::fs::Permissions::from_mode(0o644));
        } else {
            let _ = std::fs::remove_file(&repo_root_file);
        }
        if resume {
            let in_image = output_user_root
                .strip_prefix(&settings.cache)
                .with_context(|| format!("{image_name}'s output user root is outside its cache"))?;
            unpack_once(&settings.central, &mounted.join(in_image), &images)?;
        }
        Ok(Generation {
            id: format!("{}-{}", field("profile")?, field("generation")?),
            lower: mounted.clone(),
            images,
            only: PathBuf::from(field("output_base")?),
            output_user_root,
            resume,
            lease: None,
        })
    })();

    match prepare_generation {
        Ok(mut generation) => {
            generation.lease = lease;
            drop(lock);
            Ok(generation)
        }
        Err(e) => {
            let _ = volume::unmount(&mounted);
            drop(lease);
            drop(lock);
            Err(e)
        }
    }
}

/// Decompresses the server dumps under `output_user_root` into `images`
/// unless an earlier pod of the node already did, so pods share one copy
/// instead of each writing gigabytes into its own scratch. Called under the
/// profile's lock; a directory there is complete, as it is renamed into
/// place only after the last dump.
fn unpack_once(central: &Path, output_user_root: &Path, images: &Path) -> Result<()> {
    if images.is_dir() {
        return Ok(());
    }
    one_pull_at_a_time(central, || {
        let partial = images.with_extension("partial");
        if partial.exists() {
            std::fs::remove_dir_all(&partial)?;
        }
        std::fs::create_dir_all(&partial)?;
        bazel_server::unpack_all(output_user_root, &partial)?;
        std::fs::rename(&partial, images)
            .with_context(|| format!("moving the unpacked dumps to {}", images.display()))
    })
}

/// Runs `work`, which fills the node's disk, while no other pod or prefetch of
/// the node does: five images at once share its throughput, so none is ready
/// before the last, and each would make room for itself with the others'
/// space. A job whose image is already there never comes here.
fn one_pull_at_a_time<T>(central: &Path, work: impl FnOnce() -> Result<T>) -> Result<T> {
    let _pull = lock(&central.join(PULL_LOCK))?;
    work()
}

/// `GET /api/warm-images` for this job; with `fallback`, the repository's
/// newest image when no profile serves it. `None` on `404`.
async fn find_image(settings: &Settings, api: &str, fallback: bool) -> Result<Option<WarmImage>> {
    let client = rbe_tls_roots::http_client_builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    let mut query = vec![
        ("job", settings.job.as_str()),
        ("repo", settings.repo.as_str()),
    ];
    if fallback {
        query.push(("fallback", "true"));
    }
    let response = client
        .get(format!("{}/api/warm-images", api.trim_end_matches('/')))
        .bearer_auth(&settings.token)
        .query(&query)
        .send()
        .await?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let response = response.error_for_status()?;
    Ok(Some(serde_json::from_slice(&response.bytes().await?)?))
}

/// The newest other image of `profile` on the node that has its manifest, to
/// pull the next one from.
fn newest_image(central: &Path, profile: &str, other: &Path) -> Result<Option<PathBuf>> {
    let prefix = format!("warm_{profile}_");
    let mut newest: Option<(std::time::SystemTime, PathBuf)> = None;
    for entry in std::fs::read_dir(central)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if !name.starts_with(&prefix)
            || !name.ends_with(".img")
            || path == other
            || !image::manifest_path(&path).exists()
        {
            continue;
        }
        let modified = std::fs::metadata(&path)?.modified()?;
        if newest.as_ref().is_none_or(|(at, _)| modified > *at) {
            newest = Some((modified, path));
        }
    }
    Ok(newest.map(|(_, path)| path))
}

fn belongs_to_profile(image_name: &str, profile: &str) -> bool {
    image_name.starts_with(&format!("warm/{profile}/"))
}

fn query_nbd_attached(nbd: Option<&nbd::Client>) -> Option<Vec<nbd::ImageStatus>> {
    let client = nbd?;
    match client.status() {
        Ok(images) => Some(images),
        Err(e) if e.downcast_ref::<nbd::DaemonUnavailable>().is_some() => None,
        Err(e) => {
            eprintln!("ferris: querying nbd daemon status: {e:#}");
            None
        }
    }
}

/// Removes the older images of `profile` that no job pod has mounted, with
/// their decompressed dumps, so the node keeps one image per profile once
/// its pods move on. When an NBD daemon is present, lazy images are
/// disconnected through its lease and `O_EXCL` checks.
#[cfg(test)]
fn collect_images(central: &Path, profile: &str, keep: &Path) -> Result<()> {
    collect_images_with_nbd(central, profile, None, keep, None)
}

fn collect_images_with_nbd(
    central: &Path,
    profile: &str,
    keep_image: Option<&str>,
    keep_file: &Path,
    nbd: Option<&nbd::Client>,
) -> Result<()> {
    let attached = query_nbd_attached(nbd);
    let mut attached_backing = HashSet::new();
    if let (Some(client), Some(images)) = (nbd, attached.as_ref()) {
        for status in images {
            attached_backing.insert(format!("{}.img", nbd::image_stem(&status.image)));
            if !belongs_to_profile(&status.image, profile)
                || Some(status.image.as_str()) == keep_image
            {
                continue;
            }
            match client.disconnect(&status.image, true) {
                Ok(nbd::DisconnectOutcome::Disconnected) => {
                    let eager_stem = status.image.replace('/', "_");
                    if !central.join(format!("{eager_stem}.img")).exists() {
                        let _ =
                            std::fs::remove_file(central.join(format!("{eager_stem}.img.json")));
                    }
                }
                Ok(nbd::DisconnectOutcome::Busy | nbd::DisconnectOutcome::NotFound) => {}
                Err(e) => eprintln!("ferris: disconnecting old image {}: {e:#}", status.image),
            }
        }
    }

    let prefix = format!("warm_{profile}_");
    for entry in std::fs::read_dir(central)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if !name.starts_with(&prefix) || !name.ends_with(".img") || path == keep_file {
            continue;
        }
        if attached_backing.contains(name) || path.with_extension("bitmap").exists() {
            continue;
        }
        if volume::image_in_use(&path)? {
            continue;
        }
        remove_image(&path)?;
    }
    Ok(())
}

/// Removes an image with its metadata, manifest and decompressed dumps.
fn remove_image(path: &Path) -> Result<()> {
    std::fs::remove_file(path)?;
    let _ = std::fs::remove_file(path.with_extension("img.json"));
    let _ = std::fs::remove_file(image::manifest_path(path));
    for dir in [
        path.with_extension("images"),
        path.with_extension("partial"),
    ] {
        if dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
    }
    Ok(())
}

/// Bytes free for an unprivileged writer on the file system of `path`.
fn free_bytes(path: &Path) -> Result<u64> {
    let c_path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) } != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("statvfs {}", path.display()));
    }
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

enum EvictCandidate {
    NbdImage(String),
    DiskFile(PathBuf),
}

/// Removes the images of profiles other than `profile` that no pod has
/// mounted, least recently pulled first, until `min_free` bytes are free.
/// Each profile's job pods only collect that profile's older images, so a
/// node that took images of many profiles kept them all until its disk
/// filled up. Called under `profile`'s lock; an image of another profile
/// that is being pulled is a `.partial`, never removed here. Lazy NBD images
/// are evicted through the daemon's lease and `O_EXCL` checks.
#[cfg(test)]
fn make_room(central: &Path, profile: &str, min_free: u64) -> Result<()> {
    make_room_with_nbd(central, profile, min_free, None)
}

fn make_room_with_nbd(
    central: &Path,
    profile: &str,
    min_free: u64,
    nbd: Option<&nbd::Client>,
) -> Result<()> {
    if free_bytes(central)? >= min_free {
        return Ok(());
    }
    let attached = query_nbd_attached(nbd);
    let mut attached_backing = HashSet::new();
    let mut candidates: Vec<(SystemTime, EvictCandidate)> = Vec::new();
    if let Some(images) = attached.as_ref() {
        for status in images {
            let backing_name = format!("{}.img", nbd::image_stem(&status.image));
            let mtime = std::fs::metadata(central.join(&backing_name))
                .and_then(|m| m.modified())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            attached_backing.insert(backing_name);
            if !belongs_to_profile(&status.image, profile) {
                candidates.push((mtime, EvictCandidate::NbdImage(status.image.clone())));
            }
        }
    }

    let own = format!("warm_{profile}_");
    for entry in std::fs::read_dir(central)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if !name.starts_with("warm_")
            || !name.ends_with(".img")
            || name.starts_with(&own)
            || attached_backing.contains(name)
            || path.with_extension("bitmap").exists()
        {
            continue;
        }
        let modified = std::fs::metadata(&path)?.modified()?;
        candidates.push((modified, EvictCandidate::DiskFile(path)));
    }
    candidates.sort_by_key(|(at, _)| *at);

    for (_, candidate) in candidates {
        if free_bytes(central)? >= min_free {
            break;
        }
        match candidate {
            EvictCandidate::NbdImage(image_name) => {
                let Some(client) = nbd else {
                    continue;
                };
                match client.disconnect(&image_name, true) {
                    Ok(nbd::DisconnectOutcome::Disconnected) => {
                        eprintln!("ferris: disconnected {image_name} to make room");
                        let eager_stem = image_name.replace('/', "_");
                        if !central.join(format!("{eager_stem}.img")).exists() {
                            let _ = std::fs::remove_file(
                                central.join(format!("{eager_stem}.img.json")),
                            );
                        }
                    }
                    Ok(nbd::DisconnectOutcome::Busy | nbd::DisconnectOutcome::NotFound) => {}
                    Err(e) => eprintln!("ferris: evicting {image_name} to make room: {e:#}"),
                }
            }
            EvictCandidate::DiskFile(path) => {
                if volume::image_in_use(&path)? {
                    continue;
                }
                eprintln!("ferris: removing {} to make room", path.display());
                remove_image(&path)?;
            }
        }
    }
    Ok(())
}

/// An exclusive `flock` on `path`, held until the file is dropped.
fn lock(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("opening {}", path.display()))?;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("locking {}", path.display()));
    }
    Ok(file)
}

/// Adds this warm-up to the counters every job pod of the node shares in
/// node-exporter's textfile directory: read, add and replace under a lock.
fn count_warmup(metrics: &Path, job_type: &str, ok: bool, started: Instant) -> Result<()> {
    std::fs::create_dir_all(metrics)?;
    let _lock = lock(&metrics.join(".ferris_jobs.lock"))?;
    let path = metrics.join("ferris_jobs.prom");
    let mut counters = parse_counters(&std::fs::read_to_string(&path).unwrap_or_default());
    let result = if ok { "ok" } else { "failed" };
    let labels = format!("{{type=\"{job_type}\",result=\"{result}\"}}");
    *counters
        .entry(format!("ferris_job_warmups_total{labels}"))
        .or_default() += 1.0;
    *counters
        .entry(format!("ferris_job_warmup_seconds_total{labels}"))
        .or_default() += started.elapsed().as_secs_f64();
    let partial = metrics.join("ferris_jobs.prom.tmp");
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o644)
        .open(&partial)?;
    file.write_all(render_counters(&counters).as_bytes())?;
    std::fs::set_permissions(&partial, std::fs::Permissions::from_mode(0o644))?;
    std::fs::rename(&partial, &path)?;
    Ok(())
}

fn parse_counters(text: &str) -> BTreeMap<String, f64> {
    let mut counters = BTreeMap::new();
    for line in text.lines() {
        if let Some((name, value)) = line.rsplit_once(' ') {
            if let Ok(value) = value.parse::<f64>() {
                *counters.entry(name.to_string()).or_default() += value;
            }
        }
    }
    counters
}

fn render_counters(counters: &BTreeMap<String, f64>) -> String {
    counters
        .iter()
        .map(|(name, value)| format!("{name} {value:.3}\n"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_neutral_names_win_and_the_gitlab_ones_still_name_the_same_profile() {
        let lookup = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.to_string())
            }
        };
        let gitlab = lookup(&[("CI_JOB_NAME", "quality:build")]);
        let neutral = lookup(&[("JOB_NAME", "quality:build")]);
        assert_eq!(
            renamed(gitlab, "JOB_NAME", "CI_JOB_NAME"),
            renamed(neutral, "JOB_NAME", "CI_JOB_NAME")
        );
        let both = lookup(&[("JOB_NAME", "build"), ("CI_JOB_NAME", "quality:build")]);
        assert_eq!(renamed(both, "JOB_NAME", "CI_JOB_NAME"), "build");
        assert_eq!(renamed(lookup(&[]), "REPO_URL", "CI_PROJECT_URL"), "");
    }

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn a_node_fills_its_disk_with_one_image_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let (at_once, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    one_pull_at_a_time(dir.path(), || {
                        most.fetch_max(
                            at_once.fetch_add(1, Ordering::SeqCst) + 1,
                            Ordering::SeqCst,
                        );
                        std::thread::sleep(Duration::from_millis(30));
                        at_once.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    })
                    .unwrap();
                });
            }
        });
        assert_eq!(most.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_pull_that_fails_or_a_pod_that_dies_lets_the_next_one_in() {
        let dir = tempfile::tempdir().unwrap();
        one_pull_at_a_time(dir.path(), || -> Result<()> { bail!("no space") }).unwrap_err();
        let died = lock(&dir.path().join(PULL_LOCK)).unwrap();
        drop(died);
        one_pull_at_a_time(dir.path(), || Ok(())).unwrap();
    }

    #[test]
    fn dumps_already_unpacked_wait_for_nobody() {
        let dir = tempfile::tempdir().unwrap();
        let images = dir.path().join("warm_build_1.images");
        std::fs::create_dir(&images).unwrap();
        let _another_pull = lock(&dir.path().join(PULL_LOCK)).unwrap();
        let (done, waited) = std::sync::mpsc::channel();
        let (central, images) = (dir.path().to_path_buf(), images.clone());
        std::thread::spawn(move || {
            unpack_once(&central, Path::new("/nowhere"), &images).unwrap();
            done.send(()).unwrap();
        });
        waited.recv_timeout(Duration::from_secs(10)).unwrap();
    }

    #[test]
    fn counters_add_up_across_pods() {
        let mut counters = parse_counters(
            "ferris_job_warmups_total{type=\"build\",result=\"ok\"} 3.000\n\
             ferris_job_warmup_seconds_total{type=\"build\",result=\"ok\"} 7.250\n",
        );
        *counters
            .entry("ferris_job_warmups_total{type=\"build\",result=\"ok\"}".to_string())
            .or_default() += 1.0;
        *counters
            .entry("ferris_job_warmups_total{type=\"lint\",result=\"failed\"}".to_string())
            .or_default() += 1.0;
        assert_eq!(
            render_counters(&counters),
            "ferris_job_warmup_seconds_total{type=\"build\",result=\"ok\"} 7.250\n\
             ferris_job_warmups_total{type=\"build\",result=\"ok\"} 4.000\n\
             ferris_job_warmups_total{type=\"lint\",result=\"failed\"} 1.000\n"
        );
    }

    #[test]
    fn older_images_of_the_profile_go_unless_kept() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "warm_build_1.img",
            "warm_build_1.img.json",
            "warm_build_2.img",
            "warm_lint_1.img",
            "build.lock",
        ] {
            File::create(dir.path().join(name)).unwrap();
        }
        for name in [
            "warm_build_1.images/build",
            "warm_build_1.partial",
            "warm_build_2.images",
        ] {
            std::fs::create_dir_all(dir.path().join(name)).unwrap();
        }
        collect_images(dir.path(), "build", &dir.path().join("warm_build_2.img")).unwrap();
        let mut left: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(
            left,
            [
                "build.lock",
                "warm_build_2.images",
                "warm_build_2.img",
                "warm_lint_1.img"
            ]
        );
    }

    #[test]
    fn making_room_removes_other_profiles_images_only_while_space_is_short() {
        let dir = tempfile::tempdir().unwrap();
        let names = [
            "warm_lint_1.img",
            "warm_lint_1.img.json",
            "warm_lint_1.img.manifest",
            "warm_test_1.img",
            "warm_build_1.img",
            "warm_test_2.partial",
        ];
        for name in names {
            File::create(dir.path().join(name)).unwrap();
        }
        std::fs::create_dir_all(dir.path().join("warm_lint_1.images/lint")).unwrap();
        let left = || {
            let mut left: Vec<String> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            left.sort();
            left
        };

        make_room(dir.path(), "build", 0).unwrap();
        assert_eq!(left().len(), names.len() + 1, "{:?}", left());

        make_room(dir.path(), "build", u64::MAX).unwrap();
        assert_eq!(left(), ["warm_build_1.img", "warm_test_2.partial"]);
    }

    #[test]
    fn metadata_distinguishes_resume_declared_cold_and_write_failures() {
        let dir = tempfile::tempdir().unwrap();
        let bazelrc = dir.path().join("bazelrc");
        record_generation_metadata(dir.path(), Some(&bazelrc), true, "profile-7").unwrap();
        record_generation_metadata(dir.path(), Some(&bazelrc), true, "profile-7").unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("generation")).unwrap(),
            "profile-7\n"
        );
        assert_eq!(
            std::fs::read_to_string(&bazelrc).unwrap(),
            "common '--build_metadata=FERRIS_WARM_IMAGE=profile-7'\n"
        );

        record_generation_metadata(dir.path(), Some(&bazelrc), false, "fallback-8").unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("generation")).unwrap(),
            "\n"
        );
        assert_eq!(
            std::fs::read_to_string(&bazelrc).unwrap(),
            "common '--build_metadata=FERRIS_WARM_IMAGE=profile-7'\ncommon '--build_metadata=FERRIS_WARM_IMAGE='\n"
        );

        let unwritable = dir.path().join("unwritable");
        std::fs::create_dir(&unwritable).unwrap();
        record_generation_metadata(dir.path(), Some(&unwritable), true, "profile-9").unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("generation")).unwrap(),
            "profile-9\n"
        );
    }

    #[test]
    fn a_failed_warm_declares_cold_without_replacing_the_original_error() {
        let dir = tempfile::tempdir().unwrap();
        let bazelrc = dir.path().join("bazelrc");
        let settings = Settings {
            cache: dir.path().join("cache"),
            scratch: dir.path().join("scratch"),
            metrics: dir.path().join("metrics"),
            central: dir.path().join("central"),
            min_free: 0,
            api: None,
            token: String::new(),
            job: "quality:build".to_string(),
            repo: "https://git.example.com/acme".to_string(),
            bazelrc: Some(bazelrc.clone()),
            lazy_blocks: false,
            nbd_socket: dir.path().join("central/nbd.sock"),
            nbd_lease_ttl_secs: DEFAULT_LEASE_TTL_SECS,
            nbd_wait: Duration::ZERO,
        };
        let error = run_with_settings(&settings, "build").unwrap_err();
        assert!(format!("{error:#}").contains("FERRIS_API_URL"));
        assert_eq!(
            std::fs::read_to_string(&bazelrc).unwrap(),
            "common '--build_metadata=FERRIS_WARM_IMAGE='\n"
        );
    }

    #[test]
    fn lazy_flag_defaults_off_and_accepts_opt_in_values() {
        assert!(!parse_bool_flag(None));
        assert!(!parse_bool_flag(Some("")));
        assert!(!parse_bool_flag(Some("0")));
        assert!(!parse_bool_flag(Some("false")));
        assert!(!parse_bool_flag(Some("off")));
        assert!(parse_bool_flag(Some("1")));
        assert!(parse_bool_flag(Some("true")));
        assert!(parse_bool_flag(Some("YES")));
        assert!(parse_bool_flag(Some(" on ")));
    }

    struct FakeNbdServer {
        socket: PathBuf,
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
        disconnected: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl FakeNbdServer {
        fn start(dir: &Path, statuses: Vec<nbd::ImageStatus>, busy: HashSet<String>) -> Self {
            use std::io::{BufRead, BufReader};
            use std::os::unix::net::UnixListener;
            use std::sync::{
                atomic::{AtomicBool, Ordering as AtomicOrdering},
                Arc, Mutex,
            };

            let socket = dir.join("nbd.sock");
            let listener = UnixListener::bind(&socket).unwrap();
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let stop_bg = stop.clone();
            let disconnected = Arc::new(Mutex::new(Vec::new()));
            let disconnected_bg = disconnected.clone();
            let central = dir.to_path_buf();
            let handle = std::thread::spawn(move || {
                let mut current = statuses;
                while !stop_bg.load(AtomicOrdering::SeqCst) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let mut reader = BufReader::new(stream.try_clone().unwrap());
                            let mut line = String::new();
                            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                                continue;
                            }
                            let req: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
                            let resp = match req["op"].as_str() {
                                Some("status") => {
                                    serde_json::json!({"status": "status", "images": current})
                                }
                                Some("disconnect") => {
                                    let image = req["image"].as_str().unwrap().to_string();
                                    let remove_files =
                                        req["remove_files"].as_bool().unwrap_or(false);
                                    if busy.contains(&image) {
                                        serde_json::json!({"status": "disconnected", "outcome": "busy"})
                                    } else {
                                        current.retain(|s| s.image != image);
                                        disconnected_bg.lock().unwrap().push(image.clone());
                                        if remove_files {
                                            let stem = nbd::image_stem(&image);
                                            let _ = std::fs::remove_file(
                                                central.join(format!("{stem}.img")),
                                            );
                                            let _ = std::fs::remove_file(
                                                central.join(format!("{stem}.bitmap")),
                                            );
                                            let eager = image.replace('/', "_");
                                            let _ = std::fs::remove_dir_all(
                                                central.join(format!("{eager}.images")),
                                            );
                                        }
                                        serde_json::json!({"status": "disconnected", "outcome": "disconnected"})
                                    }
                                }
                                _ => {
                                    serde_json::json!({"status": "error", "message": "unsupported"})
                                }
                            };
                            let encoded = serde_json::to_string(&resp).unwrap();
                            let _ = stream.write_all(encoded.as_bytes());
                            let _ = stream.write_all(b"\n");
                            let _ = stream.flush();
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                socket,
                stop,
                handle: Some(handle),
                disconnected,
            }
        }
    }

    impl Drop for FakeNbdServer {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn dummy_status(image: &str, active_leases: usize) -> nbd::ImageStatus {
        nbd::ImageStatus {
            image: image.to_string(),
            device: "/dev/nbd0".to_string(),
            index: 0,
            active_leases,
            dump_ready: true,
            hydrated_chunks: 1,
            total_chunks: 4,
            chunk_bytes: 1 << 20,
        }
    }

    #[test]
    fn collect_and_make_room_respect_nbd_leases_and_protect_bitmap_files_without_daemon() {
        let dir = tempfile::tempdir().unwrap();
        let images = [
            "warm/build/1",
            "warm/build/2",
            "warm/build/3",
            "warm/lint/1",
            "warm/test/1",
        ];
        for img in images {
            let stem = nbd::image_stem(img);
            File::create(dir.path().join(format!("{stem}.img"))).unwrap();
            File::create(dir.path().join(format!("{stem}.bitmap"))).unwrap();
            let eager = img.replace('/', "_");
            std::fs::create_dir_all(dir.path().join(format!("{eager}.images"))).unwrap();
        }

        let missing = nbd::Client::new(dir.path().join("absent.sock"));
        let keep_file = dir
            .path()
            .join(format!("{}.img", nbd::image_stem("warm/build/3")));
        collect_images_with_nbd(
            dir.path(),
            "build",
            Some("warm/build/3"),
            &keep_file,
            Some(&missing),
        )
        .unwrap();
        assert!(
            dir.path()
                .join(format!("{}.img", nbd::image_stem("warm/build/1")))
                .exists(),
            "lazy backing files must not be deleted while daemon is unreachable"
        );

        let server = FakeNbdServer::start(
            dir.path(),
            vec![
                dummy_status("warm/build/1", 0),
                dummy_status("warm/build/2", 1),
                dummy_status("warm/build/3", 1),
                dummy_status("warm/lint/1", 0),
                dummy_status("warm/test/1", 1),
            ],
            HashSet::from(["warm/build/2".to_string(), "warm/test/1".to_string()]),
        );
        let client = nbd::Client::new(server.socket.clone());

        collect_images_with_nbd(
            dir.path(),
            "build",
            Some("warm/build/3"),
            &keep_file,
            Some(&client),
        )
        .unwrap();
        assert!(!dir
            .path()
            .join(format!("{}.img", nbd::image_stem("warm/build/1")))
            .exists());
        assert!(!dir.path().join("warm_build_1.images").exists());
        assert!(dir
            .path()
            .join(format!("{}.img", nbd::image_stem("warm/build/2")))
            .exists());
        assert!(dir
            .path()
            .join(format!("{}.img", nbd::image_stem("warm/build/3")))
            .exists());

        make_room_with_nbd(dir.path(), "build", u64::MAX, Some(&client)).unwrap();
        assert!(!dir
            .path()
            .join(format!("{}.img", nbd::image_stem("warm/lint/1")))
            .exists());
        assert!(!dir.path().join("warm_lint_1.images").exists());
        assert!(dir
            .path()
            .join(format!("{}.img", nbd::image_stem("warm/test/1")))
            .exists());
        assert!(dir
            .path()
            .join(format!("{}.img", nbd::image_stem("warm/build/3")))
            .exists());
        let disconnected = server.disconnected.lock().unwrap().clone();
        assert_eq!(disconnected, vec!["warm/build/1", "warm/lint/1"]);
    }

    #[test]
    fn belongs_to_profile_and_bitmap_protection_avoid_prefix_collision_and_toctou() {
        assert!(belongs_to_profile("warm/build/1", "build"));
        assert!(!belongs_to_profile("warm/build_extra/1", "build"));
        assert!(belongs_to_profile("warm/build_extra/1", "build_extra"));

        let dir = tempfile::tempdir().unwrap();
        for img in ["warm/build/1", "warm/build/2", "warm/build_extra/1"] {
            let stem = nbd::image_stem(img);
            File::create(dir.path().join(format!("{stem}.img"))).unwrap();
            File::create(dir.path().join(format!("{stem}.bitmap"))).unwrap();
        }
        let unattached_stem = nbd::image_stem("warm/other/9");
        File::create(dir.path().join(format!("{unattached_stem}.img"))).unwrap();
        File::create(dir.path().join(format!("{unattached_stem}.bitmap"))).unwrap();

        let server = FakeNbdServer::start(
            dir.path(),
            vec![
                dummy_status("warm/build/1", 0),
                dummy_status("warm/build/2", 1),
                dummy_status("warm/build_extra/1", 0),
            ],
            HashSet::new(),
        );
        let client = nbd::Client::new(server.socket.clone());
        let keep_file = dir
            .path()
            .join(format!("{}.img", nbd::image_stem("warm/build/2")));

        collect_images_with_nbd(
            dir.path(),
            "build",
            Some("warm/build/2"),
            &keep_file,
            Some(&client),
        )
        .unwrap();
        assert!(
            dir.path()
                .join(format!("{}.img", nbd::image_stem("warm/build_extra/1")))
                .exists(),
            "build cleanup must not disconnect warm/build_extra/1"
        );
        assert!(
            dir.path().join(format!("{unattached_stem}.img")).exists(),
            "unattached bitmap-backed files must not be unlinked outside nbd-daemon"
        );

        make_room_with_nbd(dir.path(), "build", u64::MAX, Some(&client)).unwrap();
        assert!(
            !dir.path()
                .join(format!("{}.img", nbd::image_stem("warm/build_extra/1")))
                .exists(),
            "make_room for build must treat warm/build_extra/1 as another profile"
        );
        assert!(
            dir.path().join(format!("{unattached_stem}.img")).exists(),
            "make_room must not unlink unattached bitmap-backed files outside nbd-daemon"
        );
        let disconnected = server.disconnected.lock().unwrap().clone();
        assert_eq!(disconnected, vec!["warm/build/1", "warm/build_extra/1"]);
    }
}
