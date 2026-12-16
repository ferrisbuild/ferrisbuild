//! What the leader and the producers of warm images tell each other.

use std::collections::BTreeMap;
use std::path::{Component, Path};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::types::DigestInfo;

/// The version of the manifests `ferris-runner image push` records.
pub const IMAGE_MANIFEST_VERSION: u32 = 1;

/// The one output of the `ActionResult` an image's manifest is recorded as.
pub const IMAGE_MANIFEST_PATH: &str = "manifest.json";

/// `--build_metadata` key naming the generation a job resumed; empty declares
/// a cold runner and its absence leaves warm use undetermined.
pub const WARM_IMAGE_METADATA: &str = "FERRIS_WARM_IMAGE";

/// Prefix of the Kubernetes node labels advertising which warm images a node
/// currently holds (`ferrisrbe.dev/warm-<16-hex>=1`).
pub const WARM_IMAGE_LABEL_PREFIX: &str = "ferrisrbe.dev/warm-";

/// Short deterministic key (16 lowercase hex digits of SHA-256) identifying a
/// single warm image name in Kubernetes labels and Job annotations.
pub fn warm_image_key(image: &str) -> String {
    let digest = DigestInfo::from_bytes(image.as_bytes());
    digest.hash[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Formats a Kubernetes node label key from an image key returned by
/// [`warm_image_key`]: `ferrisrbe.dev/warm-<16-hex>` (21-char name, <= 63).
pub fn warm_image_label_from_key(key: &str) -> String {
    format!("{WARM_IMAGE_LABEL_PREFIX}{key}")
}

/// Kubernetes node label key advertising that a node holds `image`:
/// `ferrisrbe.dev/warm-<16-hex>` (value `"1"`).
pub fn warm_image_label(image: &str) -> String {
    warm_image_label_from_key(&warm_image_key(image))
}

/// The Action Cache key an image's manifest is recorded under, in the shared
/// tenant: where `ferris-runner image push` writes it and the leader reads it.
pub fn image_key(name: &str) -> DigestInfo {
    DigestInfo::from_bytes(format!("ferrisrbe-image/v{IMAGE_MANIFEST_VERSION}\0{name}").as_bytes())
}

/// `POST /api/warm-leases`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct LeaseRequest {
    /// Unique among the caller's producers, e.g. the pod name.
    pub producer: String,
    /// The profile the producer holds, so it keeps it.
    #[serde(default)]
    pub current: Option<String>,
    /// Repositories it may clone; empty takes any.
    #[serde(default)]
    pub repos: Vec<String>,
    /// Its volume: a profile qualifies when its workspace and output base
    /// lie under it. Empty takes any.
    #[serde(default)]
    pub cache_dir: String,
    /// The newest image of `current`.
    #[serde(default)]
    pub published: Option<Published>,
    /// The profile this producer was launched for: it gets it whenever it
    /// is eligible and nobody else holds it, whatever its rank.
    #[serde(default)]
    pub want: Option<String>,
}

/// An image of a warmed profile, as `ferris-runner image push` named it.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct Published {
    pub image: String,
    pub commit: String,
    pub generation: String,
    /// What the round that pushed it cost, for the leader's metrics; absent
    /// from a producer that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round: Option<RoundReport>,
}

/// The cost of one producer round, as the producer reports it with the image.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
pub struct RoundReport {
    /// Chunks the image holds.
    pub chunks: u64,
    /// Chunks the round uploaded: the ones it changed, or every one of a cold round.
    pub uploaded_chunks: u64,
    pub uploaded_bytes: u64,
    /// Fetch and replay.
    pub warm_secs: f64,
    /// Dump, trim and push.
    pub publish_secs: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseAnswer {
    /// `None` when every profile it may warm is held by another producer.
    pub profile: Option<WarmProfile>,
    pub expires_in_secs: u64,
    /// The newest image the leader serves for the profile, announced or
    /// restored: what a stateless round starts from. The `warm/<profile>/latest`
    /// alias in the Action Cache is written by whichever replica took the push
    /// and read from whichever answers, and a replica whose disk kept an older
    /// copy made every round warm cold (2026-11-06).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<Published>,
}

/// `GET /api/warm-images`: the image that serves a job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WarmImage {
    #[serde(flatten)]
    pub published: Published,
    pub published_at: DateTime<Utc>,
    pub profile: WarmProfile,
    /// The share of the job's builds this profile served.
    pub share: f64,
    /// No profile serves the job: this is the repository's newest image,
    /// good for its files (checkout, external repos) but not its servers.
    #[serde(default)]
    pub fallback: bool,
}

/// One Bazel server worth keeping warm, with what a producer replays to warm
/// it: `bazel <startup_options> <command> <args>` in `workspace`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct WarmProfile {
    /// Stable across windows while the profile does not change.
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tenant: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub repo_url: String,
    pub workspace: String,
    /// Git repository root containing `workspace` when Bazel runs in a
    /// subdirectory (for example `e2e/react` inside `GITHUB_WORKSPACE`).
    /// Absent when `workspace` is already the repository root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_root: Option<String>,
    /// `--binary_path` of the client: another binary starts another server.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub bazel: String,
    pub startup_options: Vec<String>,
    pub command: String,
    /// The explicit options of the newest sampled build and its Starlark
    /// build settings, without the unshaping ones, then `--` and its target
    /// patterns. A replay without the Starlark settings configures another
    /// build: `--config=ci` reaches it expanded into native options only.
    pub args: Vec<String>,
    /// Every shaping option, rc files and Starlark settings included: what
    /// makes the profile.
    pub options: Vec<String>,
    /// The `--remote_download_outputs` mode of the profile's builds, the one
    /// that downloads most when they differ. Left out of `options` because it
    /// does not shape analysis, but replayed: it decides which outputs the
    /// image holds, and a job that runs a tool it built (`aspect format` builds
    /// its formatter with `toplevel`) fails on an image without it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub download_outputs: String,
    /// The `--remote_download_regex` values of the profile's builds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub download_regex: Vec<String>,
    /// The `REPLAYED_OPTIONS` of the profile's builds in command-line
    /// order, rc files included: out of `options` and of the id, passed by the
    /// replay after them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replayed: Vec<String>,
    /// Estimated builds of the window served by this profile.
    pub builds: u64,
    /// Estimated builds per job.
    pub jobs: BTreeMap<String, u64>,
    /// The newest producer build in the window that replayed this profile.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warmed: Option<Warmed>,
}

impl WarmProfile {
    /// Returns the validated git repository root for this profile (either
    /// `repo_root` when set or `workspace`), rejecting traversal, paths
    /// outside `cache_dir` (when non-empty), or a `repo_root` that is not a
    /// clean ancestor of `workspace`.
    pub fn effective_repo_root(&self, cache_dir: &str) -> Result<&str, String> {
        validate_repo_root(&self.workspace, self.repo_root.as_deref(), cache_dir)
    }
}

fn has_unsafe_path_chars(path: &str) -> bool {
    path.is_empty() || path.contains('\0') || path.contains('\n') || path.contains('\r')
}

fn has_parent_dir(path: &Path) -> bool {
    path.components()
        .any(|component| matches!(component, Component::ParentDir))
}

fn is_strictly_under(path: &Path, cache_dir: &str) -> bool {
    let trimmed = cache_dir.trim_end_matches('/');
    let cache = Path::new(if trimmed.is_empty() && cache_dir.starts_with('/') {
        "/"
    } else {
        trimmed
    });
    cache.is_absolute() && !has_parent_dir(cache) && path.starts_with(cache) && path != cache
}

/// Validates `repo_root` (which may originate from untrusted `REPO_ROOT` build
/// metadata) against `workspace` and `cache_dir` (`FERRIS_CACHE`).
///
/// Rejects empty or relative paths, `..` components, control characters, paths
/// outside `cache_dir` when `cache_dir` is non-empty, and any `repo_root` that
/// is not a clean component-wise ancestor of (or equal to) `workspace`.
pub fn validate_repo_root<'a>(
    workspace: &'a str,
    repo_root: Option<&'a str>,
    cache_dir: &str,
) -> Result<&'a str, String> {
    if has_unsafe_path_chars(workspace) {
        return Err("workspace is empty or contains control characters".to_string());
    }
    let workspace_path = Path::new(workspace);
    if has_parent_dir(workspace_path) {
        return Err(format!("workspace contains '..': {workspace}"));
    }
    if !cache_dir.is_empty()
        && (!workspace_path.is_absolute() || !is_strictly_under(workspace_path, cache_dir))
    {
        return Err(format!(
            "workspace {workspace} is outside cache_dir {cache_dir}"
        ));
    }
    let Some(root) = repo_root else {
        return Ok(workspace);
    };
    if has_unsafe_path_chars(root) {
        return Err("repo_root is empty or contains control characters".to_string());
    }
    let root_path = Path::new(root);
    if !root_path.is_absolute() || !workspace_path.is_absolute() {
        return Err(format!(
            "repo_root ({root}) and workspace ({workspace}) must be absolute"
        ));
    }
    if has_parent_dir(root_path) {
        return Err(format!("repo_root contains '..': {root}"));
    }
    if !cache_dir.is_empty() && !is_strictly_under(root_path, cache_dir) {
        return Err(format!("repo_root {root} is outside cache_dir {cache_dir}"));
    }
    if !workspace_path.starts_with(root_path) {
        return Err(format!(
            "repo_root {root} is not an ancestor of workspace {workspace}"
        ));
    }
    Ok(root)
}

/// A producer's replay of a profile, as the BES recorded it.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Warmed {
    pub invocation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
    /// Whether the replay falls in the profile it claims: when it does not,
    /// the jobs' clients would not take the server it warmed.
    pub replays: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warm_image_label_is_deterministic_and_valid_k8s_label_key() {
        let label = warm_image_label("warm/bf531904c04aed98/42");
        let (prefix, name) = label.split_once('/').expect("label has prefix/name");
        assert_eq!(prefix, "ferrisrbe.dev");
        assert!(prefix.len() <= 253);
        assert!(name.starts_with("warm-"));
        assert_eq!(name.len(), 5 + 16);
        assert!(name.len() <= 63);
        let key = &name["warm-".len()..];
        assert!(key.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
        assert_eq!(label, warm_image_label("warm/bf531904c04aed98/42"));
        assert_eq!(
            label,
            warm_image_label_from_key(&warm_image_key("warm/bf531904c04aed98/42"))
        );
        assert_ne!(label, warm_image_label("warm/bf531904c04aed98/43"));
    }

    #[test]
    fn validate_repo_root_enforces_ancestry_cache_and_traversal_rules() {
        assert_eq!(
            validate_repo_root(
                "/home/runner/_work/app/app/e2e/web",
                Some("/home/runner/_work/app/app"),
                "/home/runner/_work/app",
            ),
            Ok("/home/runner/_work/app/app")
        );
        assert_eq!(
            validate_repo_root("/home/runner/_work/app/app", None, "/home/runner/_work/app",),
            Ok("/home/runner/_work/app/app")
        );
        assert_eq!(
            validate_repo_root("/ws/e2e/web", Some("/ws"), "/"),
            Ok("/ws")
        );
        assert!(validate_repo_root("/ws", Some("/"), "/").is_err());
        assert!(validate_repo_root(
            "/home/runner/_work/app/app/e2e/web",
            Some("/home/runner/_work/app/../escape"),
            "/home/runner/_work/app",
        )
        .is_err());
        assert!(validate_repo_root(
            "/home/runner/_work/app/app/e2e/web",
            Some("/etc"),
            "/home/runner/_work/app",
        )
        .is_err());
        assert!(validate_repo_root(
            "/home/runner/_work/app/app/e2e/web",
            Some("/home/runner/_work/app"),
            "/home/runner/_work/app",
        )
        .is_err());
        assert!(validate_repo_root(
            "/home/runner/_work/app/app_other/e2e/web",
            Some("/home/runner/_work/app/app"),
            "/home/runner/_work/app",
        )
        .is_err());
        assert!(validate_repo_root(
            "/home/runner/_work/app/app/e2e/web",
            Some("relative/path"),
            "",
        )
        .is_err());
        assert!(validate_repo_root(
            "/home/runner/_work/app/app/e2e/web",
            Some("/home/runner/_work/app/app\n"),
            "/home/runner/_work/app",
        )
        .is_err());
        assert!(validate_repo_root(
            "/home/runner/_work/app/app/e2e/web",
            Some(""),
            "/home/runner/_work/app",
        )
        .is_err());
        assert!(validate_repo_root(
            "/home/runner/_work/app/app/../escape",
            None,
            "/home/runner/_work/app",
        )
        .is_err());
    }
}
