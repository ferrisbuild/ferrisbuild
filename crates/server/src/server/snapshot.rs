//! Producer jobs, enabled by `FERRIS_SNAPSHOT_JOB_TEMPLATE`.
//!
//! The leader keeps the warm images of the CI's profiles at the head of the
//! default branch (`FERRIS_SNAPSHOT_BRANCH`, `main`): every
//! `FERRIS_SNAPSHOT_INTERVAL_SECS` it finds the profiles whose newest image is
//! of an older commit and that no producer holds ([`WarmLeases::stale`]),
//! and launches a Kubernetes Job for each one that has none running, up to
//! `FERRIS_SNAPSHOT_MAX_JOBS` at once. A job runs one stateless round
//! (`ferris-runner produce --once`) with `FERRIS_PROFILE` naming its profile, and
//! goes away when it is done. The template is a `batch/v1` Job as JSON; the
//! leader adds a name, the profile label and `FERRIS_PROFILE`. It is read
//! again every round, so a ConfigMap mounted there (CI moves the runner
//! image tag in it) takes effect without a restart.
//!
//! The branch head comes from the BES: the newest build of the branch per
//! repository, so a profile is behind only once CI built the new commit.
//! Only profiles a job can warm qualify: of `FERRIS_SNAPSHOT_ORIGINS` (any when
//! empty), with their paths under `FERRIS_SNAPSHOT_CACHE`, and with at least
//! `FERRIS_SNAPSHOT_MIN_BUILDS` builds in the profiles' window: every image
//! costs a round and 14-24 GB on each CI node that mounts it, which a
//! profile built a dozen times a day does not repay. A profile that already
//! serves an image needs only a quarter of that count: after an outage or a
//! leader restart its builds come back one job at a time, and waiting for
//! them to reach the threshold left its jobs cold for an hour; the floor
//! keeps a rarely built profile from renewing its own image forever.
//! An image younger than `FERRIS_SNAPSHOT_MIN_AGE_SECS` is not behind yet: a
//! burst of commits then costs one round per profile, not one per commit,
//! and the nodes pull one image instead of several.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use tracing::{info, warn};

use super::image_gc;
use rbe_bes::lease::{branch_heads, fits, image_key, Published, WarmLeases};
use rbe_bes::storage::BesStorage;
use rbe_bes::warm::WarmProfile;
use rbe_core::role::Role;
use rbe_core::tenant::Tenant;
use rbe_core::types::DigestInfo;
use rbe_kube::Kube;
use rbe_metrics::Metrics;
use rbe_storage::cache::action_cache::ActionCacheStore;
use rbe_storage::cache::object_action_cache::ObjectActionCache;
use rbe_storage::cas::backends::ObjectStoreBackend;
use rbe_storage::cas::{CasStore, SharedCasBackend};

/// The label that names the profile a job warms.
const PROFILE_LABEL: &str = "ferrisrbe.dev/profile";
/// The label that names the tenant an OSS producer job warms.
const TENANT_LABEL: &str = "ferrisrbe.dev/tenant";
/// The label every producer job carries, to list them.
const COMPONENT_LABEL: &str = "app.kubernetes.io/component";
const COMPONENT: &str = "snapshot-producer";
const COMPONENT_OSS: &str = "snapshot-producer-oss";
/// Selects the pods of every producer job.
pub(crate) const JOB_POD_SELECTOR: &str = "app.kubernetes.io/component=snapshot-producer";
/// Selects the pods of every isolated OSS producer job.
pub(crate) const JOB_OSS_POD_SELECTOR: &str = "app.kubernetes.io/component=snapshot-producer-oss";

/// Predicate reporting whether a non-shared tenant is opted into OSS warm
/// runners and not blocked by the live kill switch.
pub(crate) type WarmTenantAllowedFn = Arc<dyn Fn(&Tenant) -> bool + Send + Sync>;

/// Optional isolated producer settings for opted-in OSS tenants, enabled by
/// `FERRIS_SNAPSHOT_OSS_JOB_TEMPLATE`.
#[derive(Debug, Clone)]
pub struct OssSnapshotConfig {
    pub template: PathBuf,
    pub namespace: Option<String>,
    pub max_jobs: usize,
    pub branch: String,
    pub cache_dir: String,
    pub min_builds: u64,
    pub min_age: Duration,
}

impl OssSnapshotConfig {
    /// `None` unless `FERRIS_SNAPSHOT_OSS_JOB_TEMPLATE` names the OSS job
    /// template file.
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let var = rbe_core::env::non_empty;
        let Some(path) = var("FERRIS_SNAPSHOT_OSS_JOB_TEMPLATE") else {
            return Ok(None);
        };
        let template = PathBuf::from(&path);
        rbe_kube::read_job_template(&template)?;
        let number = rbe_core::env::checked_or::<u64>;
        Ok(Some(Self {
            template,
            namespace: var("FERRIS_SNAPSHOT_OSS_NAMESPACE"),
            max_jobs: number("FERRIS_SNAPSHOT_OSS_MAX_JOBS", 2)? as usize,
            branch: var("FERRIS_SNAPSHOT_OSS_BRANCH").unwrap_or_else(|| "main".into()),
            cache_dir: var("FERRIS_SNAPSHOT_OSS_CACHE").unwrap_or_else(|| "/scratch/cache".into()),
            min_builds: number("FERRIS_SNAPSHOT_OSS_MIN_BUILDS", 2)?,
            min_age: Duration::from_secs(number("FERRIS_SNAPSHOT_OSS_MIN_AGE_SECS", 1800)?),
        }))
    }
}

/// Producer job settings, from the environment.
#[derive(Debug, Clone)]
pub struct SnapshotConfig {
    pub namespace: String,
    pub template: PathBuf,
    pub max_jobs: usize,
    pub branch: String,
    pub interval: Duration,
    pub origins: Vec<String>,
    pub cache_dir: String,
    pub min_builds: u64,
    pub min_age: Duration,
    pub oss: Option<OssSnapshotConfig>,
}

impl SnapshotConfig {
    /// `None` unless `FERRIS_SNAPSHOT_JOB_TEMPLATE` names the job template file.
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let var = rbe_core::env::non_empty;
        let Some(path) = var("FERRIS_SNAPSHOT_JOB_TEMPLATE") else {
            return Ok(None);
        };
        let template = PathBuf::from(&path);
        rbe_kube::read_job_template(&template)?;
        let namespace = rbe_kube::namespace()?;
        let number = rbe_core::env::checked_or::<u64>;
        let oss = OssSnapshotConfig::from_env()?;
        Ok(Some(Self {
            namespace,
            template,
            max_jobs: number("FERRIS_SNAPSHOT_MAX_JOBS", 4)? as usize,
            branch: var("FERRIS_SNAPSHOT_BRANCH").unwrap_or_else(|| "main".into()),
            interval: Duration::from_secs(number("FERRIS_SNAPSHOT_INTERVAL_SECS", 60)?),
            origins: var("FERRIS_SNAPSHOT_ORIGINS")
                .map(|o| o.split_whitespace().map(String::from).collect())
                .unwrap_or_default(),
            cache_dir: var("FERRIS_SNAPSHOT_CACHE").unwrap_or_else(|| "/home/podman/.cache".into()),
            min_builds: number("FERRIS_SNAPSHOT_MIN_BUILDS", 0)?,
            min_age: Duration::from_secs(number("FERRIS_SNAPSHOT_MIN_AGE_SECS", 0)?),
            oss,
        }))
    }

    /// The Job that warms `profile`: `template` with its labels and env.
    pub fn job_for(template: &Value, profile: &str) -> Value {
        let mut job = template.clone();
        job["metadata"]["generateName"] = json!("rbe-snapshot-");
        let label = |labels: &mut Value| {
            if !labels.is_object() {
                *labels = json!({});
            }
            labels[PROFILE_LABEL] = json!(profile);
            labels[COMPONENT_LABEL] = json!(COMPONENT);
        };
        label(&mut job["metadata"]["labels"]);
        label(&mut job["spec"]["template"]["metadata"]["labels"]);
        let container = &mut job["spec"]["template"]["spec"]["containers"][0];
        if !container["env"].is_array() {
            container["env"] = json!([]);
        }
        if let Some(env) = container["env"].as_array_mut() {
            env.retain(|e| e["name"] != "FERRIS_PROFILE");
            env.push(json!({"name": "FERRIS_PROFILE", "value": profile}));
        }
        job
    }

    /// The isolated OSS Job that warms `profile` for `tenant`, carrying its
    /// own component label, tenant-substituted secret names (`{{TENANT}}`),
    /// optional target namespace, and tenant-scoped env vars.
    pub fn job_for_oss(
        template: &Value,
        tenant: &str,
        profile: &str,
        repo_url: &str,
        cache_dir: &str,
        namespace: Option<&str>,
    ) -> Value {
        let mut job = template.clone();
        substitute_tenant_placeholder(&mut job, tenant);
        job["metadata"]["generateName"] = json!("rbe-snapshot-oss-");
        if let Some(ns) = namespace {
            job["metadata"]["namespace"] = json!(ns);
        }
        let label = |labels: &mut Value| {
            if !labels.is_object() {
                *labels = json!({});
            }
            labels[PROFILE_LABEL] = json!(profile);
            labels[TENANT_LABEL] = json!(tenant);
            labels[COMPONENT_LABEL] = json!(COMPONENT_OSS);
        };
        label(&mut job["metadata"]["labels"]);
        label(&mut job["spec"]["template"]["metadata"]["labels"]);
        let container = &mut job["spec"]["template"]["spec"]["containers"][0];
        if !container["env"].is_array() {
            container["env"] = json!([]);
        }
        let derived_cache = repo_cache_dir(cache_dir, repo_url);
        if let Some(env) = container["env"].as_array_mut() {
            env.retain(|e| {
                e["name"] != "FERRIS_PROFILE"
                    && e["name"] != "FERRIS_TENANT"
                    && (repo_url.is_empty() || e["name"] != "FERRIS_ORIGINS")
                    && (derived_cache.is_none() || e["name"] != "FERRIS_CACHE")
            });
            env.push(json!({"name": "FERRIS_TENANT", "value": tenant}));
            env.push(json!({"name": "FERRIS_PROFILE", "value": profile}));
            if !repo_url.is_empty() {
                env.push(json!({"name": "FERRIS_ORIGINS", "value": repo_url}));
            }
            if let Some(cache) = derived_cache {
                env.push(json!({"name": "FERRIS_CACHE", "value": cache}));
            }
        }
        job
    }
}

fn substitute_tenant_placeholder(value: &mut Value, tenant: &str) {
    match value {
        Value::String(s) if s.contains("{{TENANT}}") => {
            *s = s.replace("{{TENANT}}", tenant);
        }
        Value::Array(items) => {
            for item in items {
                substitute_tenant_placeholder(item, tenant);
            }
        }
        Value::Object(map) => {
            for (_, v) in map.iter_mut() {
                substitute_tenant_placeholder(v, tenant);
            }
        }
        _ => {}
    }
}

fn repo_cache_dir(base_cache: &str, repo_url: &str) -> Option<String> {
    let base = base_cache.trim().trim_end_matches('/');
    if base.is_empty() {
        return None;
    }
    let last = repo_url.trim().trim_end_matches('/').rsplit('/').next()?;
    let repo_name = last.strip_suffix(".git").unwrap_or(last);
    if repo_name.is_empty()
        || repo_name == "."
        || repo_name == ".."
        || !repo_name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
    {
        return None;
    }
    Some(format!("{base}/{repo_name}"))
}

/// The profiles of the producer jobs that have not succeeded, from a Job
/// list. A failed job keeps its profile until Kubernetes deletes it
/// (`ttlSecondsAfterFinished`), so a profile whose round keeps failing waits
/// that long between attempts instead of getting a new job every round.
pub fn running_profiles(jobs: &Value) -> HashSet<String> {
    jobs["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|job| {
            let status = &job["status"];
            status["succeeded"].as_u64().unwrap_or(0) == 0
        })
        .filter_map(|job| job["metadata"]["labels"][PROFILE_LABEL].as_str())
        .map(String::from)
        .collect()
}

/// What the leader needs from an image's manifest: to serve it, and to
/// collect the chunks of the generations it replaced ([`super::image_gc`]).
#[derive(serde::Deserialize)]
pub(crate) struct ImageManifest {
    pub name: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    #[serde(default)]
    pub chunks: Vec<ImageChunk>,
    pub metadata: BTreeMap<String, String>,
}

/// A compressed chunk of an image: a CAS blob.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Deserialize)]
pub(crate) struct ImageChunk {
    pub hash: String,
    pub size: i64,
}

impl ImageChunk {
    pub fn digest(&self) -> anyhow::Result<DigestInfo> {
        Ok(DigestInfo::new(&self.hash, self.size)?)
    }
}

/// Where the leader reads the images its producers pushed: the S3 tier of
/// the Action Cache when there is one, which every replica writes through
/// to, since a replica's disk may keep an older copy of a manifest another
/// replica recorded under the same name.
pub(crate) struct ImageStore {
    pub action_cache: Arc<dyn ActionCacheStore>,
    pub remote: Option<Arc<ObjectActionCache>>,
    pub cas: Arc<CasStore>,
    pub metrics: Arc<Metrics>,
    /// When the CAS has an S3 tier whose blobs the CAS refresh renews.
    pub renewal: Option<ImageRenewal>,
}

/// How the leader keeps the served generations alive in S3
/// ([`image_gc::renew`]): every `every`, the objects of each one older
/// than `after` are renewed.
pub(crate) struct ImageRenewal {
    pub s3: Arc<ObjectStoreBackend>,
    pub after: Duration,
    pub every: Duration,
}

impl ImageStore {
    /// Resolves the isolated [`CasBackend`] for `tenant`, failing closed on
    /// any non-empty invalid tenant name instead of falling back to shared.
    pub(crate) async fn cas_for(&self, tenant: &str) -> anyhow::Result<SharedCasBackend> {
        let tenant = Tenant::parse_optional(tenant)
            .ok_or_else(|| anyhow::anyhow!("invalid tenant name {tenant:?}"))?;
        Ok(self.cas.for_tenant(&tenant).await?)
    }

    /// The Action Cache key image `name` of a profile of `tenant` is
    /// recorded under, failing closed on any non-empty invalid tenant name.
    pub(crate) fn key(tenant: &str, name: &str) -> anyhow::Result<DigestInfo> {
        let tenant = Tenant::parse_optional(tenant)
            .ok_or_else(|| anyhow::anyhow!("invalid tenant name {tenant:?}"))?;
        Ok(tenant.scope(&image_key(name)))
    }

    /// The manifest recorded under `key` for `tenant`, `None` when no image is.
    pub(crate) async fn manifest(
        &self,
        tenant: &str,
        key: &DigestInfo,
    ) -> anyhow::Result<Option<ImageManifest>> {
        Ok(self
            .manifest_and_blob(tenant, key)
            .await?
            .map(|(manifest, _)| manifest))
    }

    /// The manifest recorded under `key` for `tenant` with the CAS blob that
    /// holds it, read strictly from that tenant's isolated CAS namespace.
    pub(crate) async fn manifest_and_blob(
        &self,
        tenant: &str,
        key: &DigestInfo,
    ) -> anyhow::Result<Option<(ImageManifest, DigestInfo)>> {
        let proto = match &self.remote {
            Some(remote) => remote.get(key).await?,
            None => self.action_cache.get(key).await.map(|result| result.proto),
        };
        let Some(proto) = proto else {
            return Ok(None);
        };
        let Some(digest) = proto
            .output_files
            .iter()
            .find(|file| file.path == rbe_bes::lease::IMAGE_MANIFEST_PATH)
            .and_then(|file| file.digest.as_ref())
        else {
            return Ok(None);
        };
        let blob = DigestInfo::new(&digest.hash, digest.size_bytes)?;
        let cas = self.cas_for(tenant).await?;
        let Some(data) = cas.read(&blob).await? else {
            return Ok(None);
        };
        Ok(Some((serde_json::from_slice(&data)?, blob)))
    }

    /// Removes the image recorded under `key` from every tier of the Action
    /// Cache; its manifest blob stays in the CAS until the lifecycle expires
    /// it.
    pub(crate) async fn forget(&self, key: &DigestInfo) {
        self.action_cache.remove(key).await;
        if let Some(remote) = &self.remote {
            if let Err(e) = remote.remove(key).await {
                warn!("producer jobs: removing an image from the S3 tier: {e:#}");
            }
        }
    }

    /// The newest image of `profile` (`warm/<profile>/latest`), as the
    /// producer that pushed it would have announced it.
    async fn latest(
        &self,
        profile: &WarmProfile,
    ) -> anyhow::Result<Option<(Published, chrono::DateTime<chrono::Utc>)>> {
        let key = Self::key(&profile.tenant, &format!("warm/{}/latest", profile.id))?;
        let Some(manifest) = self.manifest(&profile.tenant, &key).await? else {
            return Ok(None);
        };
        let (Some(commit), Some(generation)) = (
            manifest.metadata.get("commit"),
            manifest.metadata.get("generation"),
        ) else {
            return Ok(None);
        };
        Ok(Some((
            Published {
                image: manifest.name,
                commit: commit.clone(),
                generation: generation.clone(),
                round: None,
            },
            manifest.created_at,
        )))
    }
}

/// Launches producer jobs while this replica leads; a deposed leader
/// exits, so the loop never has to stop.
pub(crate) async fn run(
    config: SnapshotConfig,
    kube: Kube,
    role: Role,
    storage: BesStorage,
    leases: Arc<WarmLeases>,
    images: ImageStore,
    warm_allowed: WarmTenantAllowedFn,
) {
    role.led().await;
    info!(
        "producer jobs: up to {} at once for the profiles behind {} (every {:?})",
        config.max_jobs, config.branch, config.interval
    );
    let mut interval = tokio::time::interval(config.interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut restored = HashSet::new();
    let mut collected = HashMap::new();
    let mut renewed_at: Option<std::time::Instant> = None;
    loop {
        interval.tick().await;
        if let Err(e) = restore(&storage, &leases, &images, &mut restored).await {
            warn!("producer jobs: restoring the published images: {e:#}");
        }
        leases.restored();
        if let Err(e) = round(&config, &kube, &storage, &leases).await {
            warn!("producer jobs: {e:#}");
        }
        if let Some(oss) = &config.oss {
            if let Err(e) = round_oss(
                &config.namespace,
                oss,
                &kube,
                &storage,
                &leases,
                &warm_allowed,
            )
            .await
            {
                warn!("oss producer jobs: {e:#}");
            }
        }
        let collection = match leases.profiles(&storage).await {
            Ok(profiles) => image_gc::collect(&images, &leases, &profiles, &mut collected).await,
            Err(e) => Err(e),
        };
        if let Err(e) = collection {
            warn!("producer jobs: collecting the generations no longer served: {e:#}");
        }
        if let Some(renewal) = &images.renewal {
            if renewed_at.is_none_or(|at| at.elapsed() >= renewal.every) {
                let cutoff = chrono::Utc::now()
                    - chrono::Duration::from_std(renewal.after).unwrap_or(chrono::Duration::MAX);
                match leases.profiles(&storage).await {
                    Ok(profiles) => {
                        match image_gc::renew(&images, &renewal.s3, &leases, &profiles, cutoff)
                            .await
                        {
                            Ok(()) => renewed_at = Some(std::time::Instant::now()),
                            Err(e) => warn!("producer jobs: renewing the served images: {e:#}"),
                        }
                    }
                    Err(e) => warn!("producer jobs: renewing the served images: {e:#}"),
                }
            }
        }
    }
}

/// Publishes the newest image of each profile no producer has announced
/// since this replica took the lead, looked up once per `(tenant, profile)` in
/// `tried`.
async fn restore(
    storage: &BesStorage,
    leases: &WarmLeases,
    images: &ImageStore,
    tried: &mut HashSet<(String, String)>,
) -> anyhow::Result<()> {
    let profiles = leases.profiles(storage).await?;
    let untried: Vec<&WarmProfile> = profiles
        .profiles
        .iter()
        .filter(|p| tried.insert((p.tenant.clone(), p.id.clone())))
        .collect();
    for profile in untried {
        match images.latest(profile).await {
            Ok(Some((published, at))) => {
                let image = published.image.clone();
                if leases.restore_for_tenant(&profile.tenant, &profile.id, published, at) {
                    info!("producer jobs: restored {image} for profile {}", profile.id);
                }
            }
            Ok(None) => {}
            Err(e) => {
                tried.remove(&(profile.tenant.clone(), profile.id.clone()));
                warn!(
                    "producer jobs: reading the newest image of {}: {e:#}",
                    profile.id
                );
            }
        }
    }
    Ok(())
}

/// Whether `profile` was built often enough to earn an image: `min_builds`
/// times in the window, or a quarter of that when it already serves one.
fn is_eligible(profile: &WarmProfile, config: &SnapshotConfig, served: &HashSet<String>) -> bool {
    profile.builds >= config.min_builds
        || (served.contains(&profile.id) && profile.builds >= config.min_builds / 4)
}

/// The shared-tenant profiles a platform producer job may warm: shared tenant
/// only, of the configured origins and cache, and built often enough
/// ([`is_eligible`]).
fn eligible_profiles(
    profiles: &[WarmProfile],
    config: &SnapshotConfig,
    served: &HashSet<String>,
) -> Vec<WarmProfile> {
    profiles
        .iter()
        .filter(|p| p.tenant.is_empty())
        .filter(|p| is_eligible(p, config, served))
        .filter(|p| fits(p, &config.origins, &config.cache_dir))
        .cloned()
        .collect()
}

/// The non-shared OSS profiles an isolated OSS producer job may warm: only
/// tenants opted in via `allow_warm_runners` and not disabled by the kill
/// switch.
fn eligible_oss_profiles(
    profiles: &[WarmProfile],
    oss: &OssSnapshotConfig,
    served: &HashSet<(String, String)>,
    warm_allowed: &dyn Fn(&Tenant) -> bool,
) -> Vec<WarmProfile> {
    profiles
        .iter()
        .filter(|p| {
            let Some(tenant) = Tenant::parse(&p.tenant) else {
                return false;
            };
            !tenant.is_shared() && warm_allowed(&tenant)
        })
        .filter(|p| {
            p.builds >= oss.min_builds
                || (served.contains(&(p.tenant.clone(), p.id.clone()))
                    && p.builds >= oss.min_builds / 4)
        })
        .filter(|p| fits(p, &[], &oss.cache_dir))
        .cloned()
        .collect()
}

/// The `(tenant, profile)` pairs of OSS producer jobs that have not succeeded.
pub fn running_oss_profiles(jobs: &Value) -> HashSet<(String, String)> {
    jobs["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|job| {
            let status = &job["status"];
            status["succeeded"].as_u64().unwrap_or(0) == 0
        })
        .filter_map(|job| {
            let labels = &job["metadata"]["labels"];
            let tenant = labels[TENANT_LABEL].as_str()?;
            let profile = labels[PROFILE_LABEL].as_str()?;
            Some((tenant.to_string(), profile.to_string()))
        })
        .collect()
}

async fn round_oss(
    namespace: &str,
    oss: &OssSnapshotConfig,
    kube: &Kube,
    storage: &BesStorage,
    leases: &WarmLeases,
    warm_allowed: &WarmTenantAllowedFn,
) -> anyhow::Result<()> {
    let profiles = leases.profiles(storage).await?;
    let heads = branch_heads(&storage.list_builds().await?, &oss.branch);
    let served: HashSet<(String, String)> = leases
        .served_entries()
        .into_iter()
        .filter(|(tenant, _, _)| !tenant.is_empty())
        .map(|(tenant, profile, _)| (tenant, profile))
        .collect();
    let eligible = eligible_oss_profiles(&profiles.profiles, oss, &served, warm_allowed.as_ref());
    let stale = leases.stale(&eligible, &heads, oss.min_age);
    if stale.is_empty() {
        return Ok(());
    }
    let target_ns = oss.namespace.as_deref().unwrap_or(namespace);
    let jobs_path = format!("/apis/batch/v1/namespaces/{target_ns}/jobs");
    let (status, jobs) = kube
        .call(
            Method::GET,
            &format!("{jobs_path}?labelSelector={COMPONENT_LABEL}%3D{COMPONENT_OSS}"),
            None,
        )
        .await?;
    anyhow::ensure!(status == StatusCode::OK, "GET {jobs_path}: {status} {jobs}");
    let running = running_oss_profiles(&jobs);
    let template = rbe_kube::read_job_template(&oss.template)?;
    let free = oss.max_jobs.saturating_sub(running.len());
    for profile in stale
        .into_iter()
        .filter(|p| !running.contains(&(p.tenant.clone(), p.id.clone())))
        .take(free)
    {
        let (status, body) = kube
            .call(
                Method::POST,
                &jobs_path,
                Some((
                    "application/json",
                    SnapshotConfig::job_for_oss(
                        &template,
                        &profile.tenant,
                        &profile.id,
                        &profile.repo_url,
                        &oss.cache_dir,
                        oss.namespace.as_deref(),
                    ),
                )),
            )
            .await?;
        anyhow::ensure!(
            status.is_success(),
            "creating the OSS job of {}/{}: {status} {body}",
            profile.tenant,
            profile.id
        );
        leases.report_launch(&profile.id);
        info!(
            "oss producer jobs: launched {} for tenant {} profile {}",
            body["metadata"]["name"].as_str().unwrap_or("?"),
            profile.tenant,
            profile.id,
        );
    }
    Ok(())
}

async fn round(
    config: &SnapshotConfig,
    kube: &Kube,
    storage: &BesStorage,
    leases: &WarmLeases,
) -> anyhow::Result<()> {
    let profiles = leases.profiles(storage).await?;
    let heads = branch_heads(&storage.list_builds().await?, &config.branch);
    let served: HashSet<String> = leases
        .served_entries()
        .into_iter()
        .filter(|(tenant, _, _)| tenant.is_empty())
        .map(|(_, profile, _)| profile)
        .collect();
    let eligible = eligible_profiles(&profiles.profiles, config, &served);
    let stale = leases.stale(&eligible, &heads, config.min_age);
    let stale_ids: HashSet<String> = stale.iter().map(|p| p.id.clone()).collect();
    if stale.is_empty() {
        leases.report_planner(&planner_states(
            &profiles.profiles,
            config,
            &served,
            &stale_ids,
            &HashSet::new(),
            &HashSet::new(),
        ));
        return Ok(());
    }
    let jobs_path = format!("/apis/batch/v1/namespaces/{}/jobs", config.namespace);
    let (status, jobs) = kube
        .call(
            Method::GET,
            &format!("{jobs_path}?labelSelector={COMPONENT_LABEL}%3D{COMPONENT}"),
            None,
        )
        .await?;
    anyhow::ensure!(status == StatusCode::OK, "GET {jobs_path}: {status} {jobs}");
    let running = running_profiles(&jobs);
    let template = rbe_kube::read_job_template(&config.template)?;
    let free = config.max_jobs.saturating_sub(running.len());
    let mut launched = HashSet::new();
    for profile in stale
        .into_iter()
        .filter(|p| !running.contains(&p.id))
        .take(free)
    {
        let (status, body) = kube
            .call(
                Method::POST,
                &jobs_path,
                Some((
                    "application/json",
                    SnapshotConfig::job_for(&template, &profile.id),
                )),
            )
            .await?;
        anyhow::ensure!(
            status.is_success(),
            "creating the job of {}: {status} {body}",
            profile.id
        );
        launched.insert(profile.id.clone());
        leases.report_launch(&profile.id);
        info!(
            "producer jobs: launched {} for profile {} ({}) behind {}",
            body["metadata"]["name"].as_str().unwrap_or("?"),
            profile.id,
            profile.command,
            heads
                .get(&(profile.tenant.clone(), profile.repo_url.clone()))
                .map_or("?", |h| h.get(..11).unwrap_or(h))
        );
    }
    leases.report_planner(&planner_states(
        &profiles.profiles,
        config,
        &served,
        &stale_ids,
        &running,
        &launched,
    ));
    Ok(())
}

/// Why each warm profile has or has not a producer job after a round: it does
/// not fit the producers, is below the builds that earn an image, is current,
/// already has a job, got one now, or waits for a free slot.
fn planner_states(
    profiles: &[WarmProfile],
    config: &SnapshotConfig,
    served: &HashSet<String>,
    stale: &HashSet<String>,
    running: &HashSet<String>,
    launched: &HashSet<String>,
) -> Vec<(String, &'static str)> {
    profiles
        .iter()
        .map(|p| {
            let state = if !fits(p, &config.origins, &config.cache_dir) {
                "outside_cache"
            } else if !is_eligible(p, config, served) {
                "below_min_builds"
            } else if launched.contains(&p.id) {
                "launched"
            } else if running.contains(&p.id) {
                "running"
            } else if stale.contains(&p.id) {
                "waiting_slot"
            } else {
                "current"
            };
            (p.id.clone(), state)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_carries_its_profile_in_labels_and_env_over_the_template() {
        let template = json!({
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"labels": {"app": "rbe-snapshot"}},
            "spec": {"template": {"spec": {"containers": [{
                "name": "producer",
                "env": [{"name": "FERRIS_PROFILE", "value": "stale"}, {"name": "A", "value": "1"}]
            }]}}}
        });
        let job = SnapshotConfig::job_for(&template, "abc");
        assert_eq!(job["metadata"]["generateName"], "rbe-snapshot-");
        assert_eq!(job["metadata"]["labels"]["app"], "rbe-snapshot");
        assert_eq!(job["metadata"]["labels"][PROFILE_LABEL], "abc");
        assert_eq!(
            job["spec"]["template"]["metadata"]["labels"][COMPONENT_LABEL],
            COMPONENT
        );
        let env = &job["spec"]["template"]["spec"]["containers"][0]["env"];
        assert_eq!(
            env,
            &json!([{"name": "A", "value": "1"}, {"name": "FERRIS_PROFILE", "value": "abc"}])
        );
    }

    fn config(min_builds: u64) -> SnapshotConfig {
        SnapshotConfig {
            namespace: "gitlab".to_string(),
            template: PathBuf::new(),
            max_jobs: 4,
            branch: "main".to_string(),
            interval: Duration::from_secs(60),
            origins: vec!["https://git/acme".to_string()],
            cache_dir: "/cache".to_string(),
            min_builds,
            min_age: Duration::ZERO,
            oss: None,
        }
    }

    fn profile(id: &str, builds: u64, workspace: &str) -> WarmProfile {
        WarmProfile {
            id: id.to_string(),
            repo_url: "https://git/acme".to_string(),
            workspace: workspace.to_string(),
            startup_options: vec![format!("--output_base={workspace}-ob")],
            builds,
            ..Default::default()
        }
    }

    #[test]
    fn a_profile_serving_an_image_needs_a_quarter_of_the_minimum_builds() {
        let profiles = [
            profile("busy", 200, "/cache/busy"),
            profile("served", 40, "/cache/served"),
            profile("served-rare", 3, "/cache/served-rare"),
            profile("unserved", 40, "/cache/unserved"),
            profile("served-elsewhere", 40, "/builds/served-elsewhere"),
        ];
        let served = HashSet::from([
            "served".to_string(),
            "served-rare".to_string(),
            "served-elsewhere".to_string(),
        ]);
        let ids: Vec<String> = eligible_profiles(&profiles, &config(120), &served)
            .into_iter()
            .map(|p| p.id)
            .collect();
        assert_eq!(ids, ["busy", "served"]);
    }

    #[test]
    fn the_planner_tells_why_each_profile_has_or_lacks_a_producer_job() {
        let profiles = [
            profile("elsewhere", 500, "/builds/elsewhere"),
            profile("rare", 3, "/cache/rare"),
            profile("current", 500, "/cache/current"),
            profile("running", 500, "/cache/running"),
            profile("launched", 40, "/cache/launched"),
            profile("served-rare", 3, "/cache/served-rare"),
            profile("waiting", 500, "/cache/waiting"),
        ];
        let set = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<HashSet<_>>();
        let states = planner_states(
            &profiles,
            &config(120),
            &set(&["launched", "served-rare"]),
            &set(&["running", "launched", "waiting"]),
            &set(&["running"]),
            &set(&["launched"]),
        );
        assert_eq!(
            states,
            [
                ("elsewhere".to_string(), "outside_cache"),
                ("rare".to_string(), "below_min_builds"),
                ("current".to_string(), "current"),
                ("running".to_string(), "running"),
                ("launched".to_string(), "launched"),
                ("served-rare".to_string(), "below_min_builds"),
                ("waiting".to_string(), "waiting_slot"),
            ]
        );
    }

    #[test]
    fn the_node_autoscaler_selects_the_pods_the_jobs_label() {
        assert_eq!(JOB_POD_SELECTOR, format!("{COMPONENT_LABEL}={COMPONENT}"));
    }

    #[test]
    fn every_job_but_a_succeeded_one_holds_its_profile() {
        let job = |profile: &str, status: Value| json!({"metadata": {"labels": {PROFILE_LABEL: profile}}, "status": status});
        let jobs = json!({"items": [
            job("running", json!({"active": 1})),
            job("pending", json!({})),
            job("done", json!({"succeeded": 1})),
            job("failed", json!({"failed": 1})),
        ]});
        let running = running_profiles(&jobs);
        assert_eq!(
            running,
            HashSet::from([
                "running".to_string(),
                "pending".to_string(),
                "failed".to_string()
            ])
        );
    }

    #[test]
    fn oss_jobs_carry_tenant_label_env_and_separate_eligibility_from_shared() {
        let template = json!({
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"labels": {"app": "rbe-snapshot-oss"}},
            "spec": {"template": {"spec": {"containers": [{
                "name": "producer",
                "env": [
                    {"name": "FERRIS_TENANT", "value": "stale"},
                    {"name": "FERRIS_CI_TOKEN", "valueFrom": {"secretKeyRef": {"name": "ferris-oss-producer-{{TENANT}}", "key": "token"}}},
                    {"name": "A", "value": "1"}
                ]
            }]}}}
        });
        let job = SnapshotConfig::job_for_oss(
            &template,
            "gh-a",
            "prof-1",
            "https://github.com/org/rules_vite",
            "/home/runner/_work",
            Some("ferris-oss-warm"),
        );
        assert_eq!(job["metadata"]["generateName"], "rbe-snapshot-oss-");
        assert_eq!(job["metadata"]["namespace"], "ferris-oss-warm");
        assert_eq!(job["metadata"]["labels"][TENANT_LABEL], "gh-a");
        assert_eq!(job["metadata"]["labels"][PROFILE_LABEL], "prof-1");
        assert_eq!(
            job["spec"]["template"]["metadata"]["labels"][COMPONENT_LABEL],
            COMPONENT_OSS
        );
        let env = &job["spec"]["template"]["spec"]["containers"][0]["env"];
        assert_eq!(
            env,
            &json!([
                {"name": "FERRIS_CI_TOKEN", "valueFrom": {"secretKeyRef": {"name": "ferris-oss-producer-gh-a", "key": "token"}}},
                {"name": "A", "value": "1"},
                {"name": "FERRIS_TENANT", "value": "gh-a"},
                {"name": "FERRIS_PROFILE", "value": "prof-1"},
                {"name": "FERRIS_ORIGINS", "value": "https://github.com/org/rules_vite"},
                {"name": "FERRIS_CACHE", "value": "/home/runner/_work/rules_vite"}
            ])
        );

        let mut shared_p = profile("shared-p", 200, "/cache/shared");
        shared_p.tenant = String::new();
        let mut oss_allowed = profile("oss-ok", 5, "/scratch/cache/a");
        oss_allowed.tenant = "gh-a".to_string();
        let mut oss_denied = profile("oss-denied", 5, "/scratch/cache/b");
        oss_denied.tenant = "gh-b".to_string();
        let all = [shared_p, oss_allowed, oss_denied];

        let shared_ids: Vec<String> = eligible_profiles(&all, &config(120), &HashSet::new())
            .into_iter()
            .map(|p| p.id)
            .collect();
        assert_eq!(
            shared_ids,
            vec!["shared-p".to_string()],
            "shared snapshot planner must never pick up OSS tenant profiles"
        );

        let oss_cfg = OssSnapshotConfig {
            template: PathBuf::new(),
            namespace: Some("ferris-oss-warm".to_string()),
            max_jobs: 2,
            branch: "main".to_string(),
            cache_dir: "/scratch/cache".to_string(),
            min_builds: 2,
            min_age: Duration::from_secs(1800),
        };
        let oss_ids: Vec<String> =
            eligible_oss_profiles(&all, &oss_cfg, &HashSet::new(), &|t| t.as_str() == "gh-a")
                .into_iter()
                .map(|p| p.id)
                .collect();
        assert_eq!(
            oss_ids,
            vec!["oss-ok".to_string()],
            "OSS snapshot planner must only select opted-in, non-disabled non-shared tenants"
        );
    }

    #[tokio::test]
    async fn invalid_non_empty_tenant_fails_closed_in_image_store() {
        use object_store::memory::InMemory;
        use rbe_storage::cache::action_cache::L1ActionCache;

        assert!(ImageStore::key("", "warm/p/latest").is_ok());
        assert!(ImageStore::key("gh-a", "warm/p/latest").is_ok());
        assert!(
            ImageStore::key("../evil", "warm/p/latest").is_err(),
            "non-empty invalid tenant must never fall back to shared key"
        );
        assert!(ImageStore::key("UPPER", "warm/p/latest").is_err());

        let images = ImageStore {
            action_cache: Arc::new(L1ActionCache::new(16, Duration::from_secs(60))),
            remote: None,
            cas: Arc::new(CasStore::shared_only(Arc::new(ObjectStoreBackend::new(
                Arc::new(InMemory::new()),
                "",
            )))),
            metrics: Arc::new(Metrics::new()),
            renewal: None,
        };
        assert!(images.cas_for("").await.is_ok());
        assert!(
            images.cas_for("../evil").await.is_err(),
            "non-empty invalid tenant must never resolve to shared CAS"
        );
    }
}
