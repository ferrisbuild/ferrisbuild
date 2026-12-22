//! Strict reader and validator for `.ferris/ci.yaml` (Linux `arm64` only).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use rbe_core::github_oidc::NativeCiPolicy;
use rbe_sandbox::sandbox::SandboxResources;

/// Maximum decoded UTF-8 byte length accepted for `.ferris/ci.yaml`.
pub const MAX_CI_YAML_BYTES: usize = 64 * 1024;
/// Maximum serialized byte length of one job's `steps.json` payload.
pub const MAX_JOB_STEPS_BYTES: usize = 32 * 1024;
/// Minimum permitted per-job timeout in seconds.
pub const MIN_JOB_TIMEOUT_SECS: u64 = 60;
/// Maximum number of environment variables declared on one job.
pub const MAX_JOB_ENV_ENTRIES: usize = 64;
/// Reserved context job name for configuration errors (`FerrisBuild / config`).
pub const CONFIG_STATUS_JOB_NAME: &str = "config";

const RESERVED_ENV_EXACT: &[&str] = &[
    "JOB_NAME",
    "REPO_URL",
    "CI_JOB_NAME",
    "CI_PROJECT_URL",
    "PATH",
    "HOME",
    "USER",
    "SHELL",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
    "GIT_SSH_COMMAND",
    "GIT_EXEC_PATH",
    "GIT_ASKPASS",
    "BASH_ENV",
    "ENV",
    "PROMPT_COMMAND",
    "USE_BAZEL_VERSION",
    "GRAPH_WORKSPACE",
    "PR_NUMBER",
];

const RESERVED_ENV_PREFIXES: &[&str] = &[
    "FERRIS_",
    "RBE_",
    "LD_",
    "POD_",
    "KUBERNETES_",
    "SSL_CERT_",
    "GIT_CONFIG_",
];

/// Bounded diagnostic reported as `FerrisBuild / config = error` (`<= 140` chars).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    pub fn new(message: impl Into<String>) -> Self {
        let raw = message.into();
        let cleaned: String = raw
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        let trimmed = cleaned.trim();
        Self {
            message: trimmed.chars().take(140).collect(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Single shell step executed inside the CI pod via `bash -euo pipefail -c`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepSpec {
    pub name: String,
    pub run: String,
}

/// Dependency graph publication entry (only executed on `push` to `default_branch`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GraphPublishSpec {
    pub dir: String,
    pub workspace: String,
}

/// Optional per-job trigger overrides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobTriggers {
    #[serde(default)]
    pub push_default_branch: Option<bool>,
    #[serde(default)]
    pub pull_request: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCiConfig {
    version: u32,
    #[serde(default)]
    image: Option<String>,
    #[serde(default)]
    platform: Option<String>,
    jobs: BTreeMap<String, RawJobSpec>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawJobSpec {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    image: Option<String>,
    #[serde(default)]
    platform: Option<String>,
    #[serde(default)]
    workdir: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    bazel_version: Option<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    steps: Vec<StepSpec>,
    #[serde(default)]
    resources: Option<SandboxResources>,
    #[serde(default)]
    timeout_secs: Option<u64>,
    #[serde(default)]
    needs: Vec<String>,
    #[serde(default)]
    on: Option<JobTriggers>,
    #[serde(default)]
    graph_publish: Vec<GraphPublishSpec>,
}

/// Validated, server-bounded job plan ready for DAG scheduling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSpec {
    pub slug: String,
    pub name: String,
    pub image: String,
    pub workdir: Option<String>,
    pub workspace: Option<String>,
    pub bazel_version: Option<String>,
    pub env: BTreeMap<String, String>,
    pub steps: Vec<StepSpec>,
    pub resources: Option<SandboxResources>,
    pub timeout_secs: u64,
    pub needs: Vec<String>,
    pub on_push_default_branch: bool,
    pub on_pull_request: bool,
    pub graph_publish: Vec<GraphPublishSpec>,
}

/// Serialized payload mounted read-only at `/run/ferris-ci/steps.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountedStepsPayload {
    pub steps: Vec<StepSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub graph_publish: Vec<GraphPublishSpec>,
}

/// Validated `.ferris/ci.yaml` configuration bound to a repository's
/// [`NativeCiPolicy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CiConfig {
    pub version: u32,
    pub jobs: BTreeMap<String, JobSpec>,
}

impl CiConfig {
    /// Returns the jobs triggered for `is_push_default_branch` (or PR when
    /// `false`), preserving deterministic slug order.
    pub fn jobs_for_event(&self, is_push_default_branch: bool) -> BTreeMap<String, JobSpec> {
        self.jobs
            .iter()
            .filter(|(_, job)| {
                if is_push_default_branch {
                    job.on_push_default_branch
                } else {
                    job.on_pull_request
                }
            })
            .map(|(slug, job)| (slug.clone(), job.clone()))
            .collect()
    }
}

/// Validates and decodes the JSON response of
/// `GET /repos/{owner}/{repo}/contents/.ferris/ci.yaml?ref=<sha>`.
///
/// Returns `Ok(None)` on HTTP `404` (clean no-op). Rejects directories,
/// symlinks, submodules, files larger than 1 MiB (`content: ""`), invalid
/// base64/UTF-8, and decoded payloads exceeding [`MAX_CI_YAML_BYTES`].
pub fn parse_github_contents_response(
    status: u16,
    body: &Value,
) -> Result<Option<String>, ConfigError> {
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(ConfigError::new(format!(
            "Could not fetch .ferris/ci.yaml (GitHub HTTP {status})"
        )));
    }
    let Some(obj) = body.as_object() else {
        return Err(ConfigError::new(
            "Invalid .ferris/ci.yaml: expected a file object, not a directory",
        ));
    };
    if obj.get("type").and_then(Value::as_str) != Some("file") {
        let kind = obj.get("type").and_then(Value::as_str).unwrap_or("unknown");
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: unsupported entry type '{kind}'"
        )));
    }
    if obj.get("encoding").and_then(Value::as_str) != Some("base64") {
        return Err(ConfigError::new(
            "Invalid .ferris/ci.yaml: expected base64 encoding",
        ));
    }
    let Some(encoded) = obj.get("content").and_then(Value::as_str) else {
        return Err(ConfigError::new(
            "Invalid .ferris/ci.yaml: missing base64 content",
        ));
    };
    let compact: String = encoded
        .chars()
        .filter(|c| !c.is_ascii_whitespace())
        .collect();
    if compact.is_empty() {
        return Err(ConfigError::new(
            "Invalid .ferris/ci.yaml: empty file or exceeds GitHub 1 MiB contents limit",
        ));
    }
    if compact.len() > MAX_CI_YAML_BYTES * 2 {
        return Err(ConfigError::new(
            "Invalid .ferris/ci.yaml: exceeds 64 KiB limit",
        ));
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(compact.as_bytes())
        .map_err(|_| ConfigError::new("Invalid .ferris/ci.yaml: malformed base64 content"))?;
    if bytes.len() > MAX_CI_YAML_BYTES {
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: decoded size {} exceeds 64 KiB limit",
            bytes.len()
        )));
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| ConfigError::new("Invalid .ferris/ci.yaml: file is not valid UTF-8"))?;
    Ok(Some(text))
}

/// Parses and validates `.ferris/ci.yaml` against `policy`, enforcing Linux
/// `arm64`-only execution, strict schema, 64 KiB total / 32 KiB per-job step
/// bounds, allowed images, reserved environment checks, and acyclic `needs`.
pub fn parse_ci_yaml(raw: &str, policy: &NativeCiPolicy) -> Result<CiConfig, ConfigError> {
    if raw.len() > MAX_CI_YAML_BYTES {
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: size {} exceeds 64 KiB limit",
            raw.len()
        )));
    }
    let parsed: RawCiConfig = serde_yaml_ng::from_str(raw)
        .map_err(|e| ConfigError::new(format!("Invalid .ferris/ci.yaml: {e}")))?;
    if parsed.version != 1 {
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: unsupported version {} (expected 1)",
            parsed.version
        )));
    }
    if let Some(platform) = parsed.platform.as_deref() {
        validate_linux_arm64_platform(platform)?;
    }
    let top_image_alias = parsed
        .image
        .as_deref()
        .unwrap_or(policy.default_image.as_str());
    let top_image_ref = policy.allowed_images.get(top_image_alias).ok_or_else(|| {
        ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: image '{top_image_alias}' is not allowed"
        ))
    })?;
    if parsed.jobs.is_empty() {
        return Err(ConfigError::new(
            "Invalid .ferris/ci.yaml: at least one job is required",
        ));
    }
    if parsed.jobs.len() > policy.max_jobs_per_run {
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: {} jobs exceed server limit {}",
            parsed.jobs.len(),
            policy.max_jobs_per_run
        )));
    }

    let mut jobs = BTreeMap::new();
    let mut seen_names = BTreeSet::new();
    for (slug, raw_job) in parsed.jobs {
        if !is_valid_slug(&slug) {
            return Err(ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: invalid job slug '{slug}'"
            )));
        }
        if let Some(platform) = raw_job.platform.as_deref() {
            validate_linux_arm64_platform(platform)?;
        }
        let name = raw_job.name.unwrap_or_else(|| slug.clone());
        validate_job_name(&name)?;
        if !seen_names.insert(name.clone()) {
            return Err(ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: duplicate job name '{name}'"
            )));
        }
        let image = match raw_job.image.as_deref() {
            Some(alias) => policy
                .allowed_images
                .get(alias)
                .ok_or_else(|| {
                    ConfigError::new(format!(
                        "Invalid .ferris/ci.yaml: job '{slug}' image '{alias}' is not allowed"
                    ))
                })?
                .clone(),
            None => top_image_ref.clone(),
        };
        if let Some(workdir) = raw_job.workdir.as_deref() {
            validate_relative_dir(workdir, "workdir", &slug)?;
        }
        if let Some(workspace) = raw_job.workspace.as_deref() {
            if !is_valid_slug(workspace) {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: job '{slug}' has invalid workspace '{workspace}'"
                )));
            }
        }
        if let Some(bazel_version) = raw_job.bazel_version.as_deref() {
            if !is_valid_bazel_version(bazel_version) {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: job '{slug}' has invalid bazel_version"
                )));
            }
        }
        validate_job_env(&slug, &raw_job.env)?;
        if raw_job.steps.is_empty() && raw_job.graph_publish.is_empty() {
            return Err(ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: job '{slug}' must declare steps or graph_publish"
            )));
        }
        for step in &raw_job.steps {
            if step.name.trim().is_empty()
                || step.name.len() > 100
                || step.name.chars().any(char::is_control)
            {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: job '{slug}' has an invalid step name"
                )));
            }
            if step.run.trim().is_empty() || step.run.contains('\0') {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: job '{slug}' step '{}' has empty or invalid run",
                    step.name
                )));
            }
        }
        for entry in &raw_job.graph_publish {
            validate_relative_dir(&entry.dir, "graph_publish.dir", &slug)?;
            if !is_valid_slug(&entry.workspace) {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: job '{slug}' graph_publish has invalid workspace '{}'",
                    entry.workspace
                )));
            }
        }
        let mounted = MountedStepsPayload {
            steps: raw_job.steps.clone(),
            graph_publish: raw_job.graph_publish.clone(),
        };
        let serialized_steps = serde_json::to_vec(&mounted).map_err(|e| {
            ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: could not serialize steps for '{slug}': {e}"
            ))
        })?;
        if serialized_steps.len() > MAX_JOB_STEPS_BYTES {
            return Err(ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: job '{slug}' steps exceed 32 KiB limit"
            )));
        }
        let timeout_secs = raw_job.timeout_secs.unwrap_or(policy.max_job_timeout_secs);
        if timeout_secs < MIN_JOB_TIMEOUT_SECS || timeout_secs > policy.max_job_timeout_secs {
            return Err(ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: job '{slug}' timeout_secs must be {}..={}",
                MIN_JOB_TIMEOUT_SECS, policy.max_job_timeout_secs
            )));
        }
        let default_pr = !raw_job.steps.is_empty();
        let on_push_default_branch = raw_job
            .on
            .and_then(|on| on.push_default_branch)
            .unwrap_or(true);
        let on_pull_request = raw_job
            .on
            .and_then(|on| on.pull_request)
            .unwrap_or(default_pr);

        let mut seen_needs = BTreeSet::new();
        for dep in &raw_job.needs {
            if dep == &slug {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: job '{slug}' cannot depend on itself"
                )));
            }
            if !seen_needs.insert(dep.clone()) {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: job '{slug}' lists duplicate need '{dep}'"
                )));
            }
        }

        jobs.insert(
            slug.clone(),
            JobSpec {
                slug,
                name,
                image,
                workdir: raw_job.workdir,
                workspace: raw_job.workspace,
                bazel_version: raw_job.bazel_version,
                env: raw_job.env,
                steps: raw_job.steps,
                resources: raw_job.resources,
                timeout_secs,
                needs: raw_job.needs,
                on_push_default_branch,
                on_pull_request,
                graph_publish: raw_job.graph_publish,
            },
        );
    }

    validate_dag(&jobs)?;

    Ok(CiConfig {
        version: parsed.version,
        jobs,
    })
}

fn validate_linux_arm64_platform(platform: &str) -> Result<(), ConfigError> {
    let normalized = platform.trim().to_ascii_lowercase();
    if matches!(normalized.as_str(), "linux" | "linux/arm64") {
        Ok(())
    } else {
        Err(ConfigError::new(format!(
            "Unsupported platform '{platform}': FerrisBuild native CI only runs linux/arm64"
        )))
    }
}

fn is_valid_slug(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && value.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

fn validate_job_name(name: &str) -> Result<(), ConfigError> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 100 || trimmed.chars().any(char::is_control) {
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: invalid job name '{name}'"
        )));
    }
    if trimmed.eq_ignore_ascii_case(CONFIG_STATUS_JOB_NAME)
        || trimmed.eq_ignore_ascii_case("approval")
    {
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: job name '{name}' is reserved"
        )));
    }
    Ok(())
}

fn validate_relative_dir(dir: &str, field: &str, slug: &str) -> Result<(), ConfigError> {
    if dir.is_empty()
        || dir.len() > 200
        || dir.starts_with('/')
        || dir.contains('\0')
        || dir.chars().any(char::is_control)
        || dir.split('/').any(|seg| seg == "..")
    {
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: job '{slug}' has invalid {field} '{dir}'"
        )));
    }
    Ok(())
}

fn is_valid_bazel_version(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'+'))
}

fn is_posix_env_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && matches!(name.as_bytes()[0], b'A'..=b'Z' | b'a'..=b'z' | b'_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn is_reserved_env_name(name: &str) -> bool {
    RESERVED_ENV_EXACT.contains(&name)
        || RESERVED_ENV_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        || matches!(
            name.to_ascii_uppercase().as_str(),
            "HTTP_PROXY" | "HTTPS_PROXY" | "ALL_PROXY" | "NO_PROXY"
        )
}

fn validate_job_env(slug: &str, env: &BTreeMap<String, String>) -> Result<(), ConfigError> {
    if env.len() > MAX_JOB_ENV_ENTRIES {
        return Err(ConfigError::new(format!(
            "Invalid .ferris/ci.yaml: job '{slug}' declares more than {MAX_JOB_ENV_ENTRIES} env vars"
        )));
    }
    for (name, value) in env {
        if !is_posix_env_name(name) {
            return Err(ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: job '{slug}' has invalid env var name '{name}'"
            )));
        }
        if is_reserved_env_name(name) {
            return Err(ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: job '{slug}' overrides reserved env var '{name}'"
            )));
        }
        if value.len() > MAX_JOB_STEPS_BYTES || value.contains('\0') {
            return Err(ConfigError::new(format!(
                "Invalid .ferris/ci.yaml: job '{slug}' env var '{name}' is too large or invalid"
            )));
        }
    }
    Ok(())
}

fn validate_dag(jobs: &BTreeMap<String, JobSpec>) -> Result<(), ConfigError> {
    let mut in_degree: BTreeMap<&str, usize> = BTreeMap::new();
    let mut dependents: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (slug, job) in jobs {
        in_degree.entry(slug.as_str()).or_insert(0);
        for dep in &job.needs {
            let Some(dep_job) = jobs.get(dep) else {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: job '{slug}' needs unknown job '{dep}'"
                )));
            };
            if job.on_pull_request && !dep_job.on_pull_request {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: PR job '{slug}' needs push-only job '{dep}'"
                )));
            }
            if job.on_push_default_branch && !dep_job.on_push_default_branch {
                return Err(ConfigError::new(format!(
                    "Invalid .ferris/ci.yaml: push job '{slug}' needs PR-only job '{dep}'"
                )));
            }
            *in_degree.entry(slug.as_str()).or_insert(0) += 1;
            dependents
                .entry(dep.as_str())
                .or_default()
                .push(slug.as_str());
        }
    }
    let mut queue: VecDeque<&str> = in_degree
        .iter()
        .filter(|(_, deg)| **deg == 0)
        .map(|(slug, _)| *slug)
        .collect();
    let mut visited = 0usize;
    while let Some(node) = queue.pop_front() {
        visited += 1;
        if let Some(children) = dependents.get(node) {
            for child in children {
                let deg = in_degree.get_mut(child).expect("child in in_degree");
                *deg -= 1;
                if *deg == 0 {
                    queue.push_back(child);
                }
            }
        }
    }
    if visited != jobs.len() {
        return Err(ConfigError::new(
            "Invalid .ferris/ci.yaml: cycle detected in job needs",
        ));
    }
    Ok(())
}
