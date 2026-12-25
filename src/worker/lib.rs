//! FerrisBuild execution worker.
//!
//! Holds a bidirectional gRPC stream to the scheduler, registers its
//! capabilities, and executes up to `MAX_CONCURRENT` [`WorkAssignment`]s at
//! once, each in its own directory
//! under `WORKDIR`: the input root is materialized from the CAS, the command
//! runs in the action's working directory with exactly the action's
//! environment, bounded by its timeout and cancellable by the server, and its
//! outputs are uploaded back to the CAS whatever the exit code. The worker's
//! container is the isolation boundary: any program, including system tools
//! such as `/bin/bash`, may run. With `FERRIS_WORKER_SANDBOX=bwrap` each action
//! also runs in a sandbox of its own (see [`process::Sandbox`]). A lost stream is re-established with jittered
//! exponential backoff (see [`connection`]). What runs when the
//! stream drops keeps running: the next registration reports it, so a new
//! leader adopts it instead of running it again, and its results follow.

use rbe_core::exec_path::{self, ExecPathError};
use rbe_core::grpc_credentials::{with_tls, BearerAuth};
use rbe_core::output_limits::{inline_output_threshold, max_capture_size};
use rbe_core::tenant::Tenant;
use rbe_core::types::DigestInfo;
use rbe_proto as proto;
use rbe_storage::cas::backends::{DiskBackend, GrpcCasBackend};
use rbe_storage::cas::{CasBackend, CasError};
use rbe_worker::action_user::{self, ActionUser, ActionUsers};
use rbe_worker::cgroup::{self, ActionCgroup, Delegation};
use rbe_worker::materializer::{MaterializedRoot, Materializer, MaterializerConfig};
use rbe_worker::output_uploader::{OutputUploader, UploaderConfig};
use rbe_worker::process::{self, Captured, ProcessSpec, Termination, DEFAULT_PATH};

use std::collections::{HashMap, VecDeque};
use std::ffi::OsStr;
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::{mpsc, oneshot};
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};

use proto::ferris::rbe::worker::worker_service_client::WorkerServiceClient;
use proto::ferris::rbe::worker::{
    server_message, worker_heartbeat, worker_message, Digest,
    ExecutionResult as ProtoExecutionResult, InputGroup as ProtoInputGroup,
    InputStats as ProtoInputStats, NetworkAccess, OutputDirectory, OutputFile, OutputSymlink,
    PhaseTimestamps, ServerMessage, WorkAssignment, WorkerCapabilities, WorkerHeartbeat,
    WorkerMessage, WorkerRegistration,
};

pub mod connection;

pub use connection::{Connection, ConnectionConfig};

/// The input counts of a materialized root as the server receives them,
/// with the age of the blob cache that served them.
fn proto_input_stats(root: &MaterializedRoot, cache_since: SystemTime) -> ProtoInputStats {
    ProtoInputStats {
        files: root.file_count as u64,
        bytes: root.input_bytes,
        cached_files: root.cached_files as u64,
        downloaded_bytes: root.bytes_downloaded,
        cache_age_secs: cache_since.elapsed().map_or(0, |age| age.as_secs()),
        groups: root
            .input_groups
            .iter()
            .map(|g| ProtoInputGroup {
                name: g.name.clone(),
                files: g.files,
                bytes: g.bytes,
            })
            .collect(),
    }
}

/// Timeout of an assignment that carries none.
const DEFAULT_ACTION_TIMEOUT: Duration = Duration::from_secs(300);

/// Interval of the connection statistics log line.
const STATS_INTERVAL: Duration = Duration::from_secs(60);

/// Default of `FERRIS_DRAIN_TIMEOUT_SECS`: under the two-minute EC2 spot
/// interruption notice, with room for the pod's grace period.
const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(90);

/// Default drain timeout for an embedded local worker, well below
/// `STOP_GRACE_TIMEOUT` (10 s) so `ferris stop` never escalates to `SIGKILL`.
pub const LOCAL_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Default of `FERRIS_WORKER_CACHE_MAX_GB`, the size budget of the local blob
/// cache in GiB.
const DEFAULT_CACHE_MAX_GB: u64 = 100;

/// Default `FERRIS_WORKER_CGROUP_RESERVE_MB`.
const DEFAULT_CGROUP_RESERVE_MB: u64 = 1024;

/// Directory of the local blob cache under `WORKDIR`.
const BLOB_CACHE_DIR: &str = "blob-cache";

/// The unbounded cache of earlier workers, in another layout; removed at
/// startup so it never counts against the volume.
const LEGACY_CACHE_DIR: &str = "cas-cache";

/// Network isolation policy of the worker (`FERRIS_WORKER_NETWORK` /
/// `RBE_WORKER_NETWORK`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerNetworkMode {
    /// Actions get network unless their platform sets `Network=off`.
    On,
    /// Actions run in an isolated network namespace unless their platform sets
    /// `Network=on`.
    Off,
    /// Actions ALWAYS run in an isolated network namespace, ignoring
    /// `Network=on`; startup fails closed if network isolation is unavailable.
    Never,
}

impl WorkerNetworkMode {
    pub fn parse(raw: Option<&str>) -> anyhow::Result<Self> {
        match raw {
            None | Some("on") => Ok(Self::On),
            Some("off") => Ok(Self::Off),
            Some("never") => Ok(Self::Never),
            Some(other) => {
                anyhow::bail!("FERRIS_WORKER_NETWORK must be on, off, or never, not {other:?}")
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::On => "on",
            Self::Off => "off",
            Self::Never => "never",
        }
    }
}

/// Per-action sandbox launcher configured for a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerSandbox {
    /// Linux bubblewrap (`bwrap`) binary path.
    Bwrap(PathBuf),
    /// macOS Seatbelt (`/usr/bin/sandbox-exec`) binary path.
    Seatbelt(PathBuf),
}

impl WorkerSandbox {
    /// Path to the underlying sandbox executable.
    pub fn executable(&self) -> &Path {
        match self {
            Self::Bwrap(path) | Self::Seatbelt(path) => path,
        }
    }

    /// Short backend name for diagnostics.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Bwrap(_) => "bwrap",
            Self::Seatbelt(_) => "sandbox-exec",
        }
    }

    /// Builds a [`process::Sandbox`] for one action rooted at `exec_dir`.
    fn for_action(&self, exec_dir: &Path, tmp_dir: &Path, user: Option<u32>) -> process::Sandbox {
        match self {
            Self::Bwrap(bwrap) => process::Sandbox::Bwrap(process::BwrapSandbox {
                bwrap: bwrap.clone(),
                writable: exec_dir.to_path_buf(),
                tmp: tmp_dir.to_path_buf(),
                user,
            }),
            Self::Seatbelt(sandbox_exec) => process::Sandbox::Seatbelt(process::SeatbeltSandbox {
                sandbox_exec: sandbox_exec.clone(),
                writable: exec_dir.to_path_buf(),
                tmp: tmp_dir.to_path_buf(),
                profile_path: exec_dir.with_extension("sb"),
            }),
        }
    }
}

/// Worker settings, constructed from the environment or explicitly by an
/// embedding caller.
pub struct ResilientWorkerConfig {
    /// `WORKER_ID`, else `HOSTNAME`, else a random `worker-<uuid>`.
    pub worker_id: String,
    /// `SERVER_ENDPOINT`: the scheduler's gRPC address.
    pub server_endpoint: String,
    /// `WORKER_TYPE`, reported at registration.
    pub worker_type: String,
    /// `CAS_ENDPOINT`: the CAS inputs are read from and outputs written to.
    pub cas_endpoint: String,
    /// `WORKER_LABELS`, comma-separated `key=value` pairs; by default the
    /// [`host_labels`] of the machine the worker runs on.
    pub labels: Vec<String>,
    /// `MAX_CONCURRENT`: executions the worker accepts at once.
    pub max_concurrent: usize,
    /// `WORKDIR`: root of the CAS cache and of every execution directory.
    pub workdir: String,
    /// `FERRIS_WORKER_TOKEN`: bearer token presented to the server and the CAS,
    /// which a server with gRPC authentication requires; none when unset.
    pub auth: BearerAuth,
    pub connection_config: ConnectionConfig,
    /// `FERRIS_DRAIN_TIMEOUT_SECS`: how long shutdown waits for running
    /// assignments before cancelling them and closing the stream.
    pub drain_timeout: Duration,
    /// `FERRIS_WORKER_CACHE_MAX_GB`: size budget of the local blob cache, in
    /// GiB; least recently used blobs are evicted past it. `0` is unbounded.
    pub cache_max_gb: u64,
    /// `FERRIS_WORKER_NETWORK`: `on` (the default), `off`, or `never`.
    pub network_mode: WorkerNetworkMode,
    /// Per-action sandbox backend (`bwrap` on Linux or `sandbox-exec` on macOS).
    pub sandbox: Option<WorkerSandbox>,
    /// `FERRIS_WORKER_CGROUPS`: `off` (the default), `auto` or `required`; see
    /// [`cgroup`].
    pub cgroups: cgroup::Mode,
    /// `FERRIS_WORKER_CGROUP_RESERVE_MB`: memory of the container kept for the
    /// worker itself, out of the actions' share.
    pub cgroup_reserve_bytes: u64,
    /// `FERRIS_WORKER_MEMORY_MB`: explicit memory budget in MiB advertised at
    /// registration, overriding cgroup / host detection when set and positive.
    pub memory_mb: Option<i32>,
    /// `FERRIS_KEEP_EXECROOT`: preserve per-action execution directories and
    /// stdio capture files after completion for debugging.
    pub keep_execroot: bool,
    /// Whether a stream drop during shutdown drain attempts to reconnect to
    /// report in-flight results (production server rollout); `false` for
    /// embedded single-process workers that must stop immediately.
    pub reconnect_on_shutdown: bool,
}

/// Explicit inputs for [`ResilientWorkerConfig::local`]; none are read from
/// process environment variables.
#[derive(Debug, Clone)]
pub struct LocalWorkerOptions {
    pub worker_id: String,
    pub grpc_port: u16,
    pub workdir: PathBuf,
    pub max_concurrent: usize,
    pub cache_max_gb: u64,
    pub network_mode: WorkerNetworkMode,
    pub sandbox: WorkerSandbox,
}

/// Structured failure reason returned by [`probe_local_sandbox`] so local mode
/// can degrade cleanly to cache + BES with an actionable diagnostic message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalSandboxFailure {
    /// `bwrap` was not found on `PATH` or at the configured override path.
    MissingBwrap { configured: Option<PathBuf> },
    /// Unprivileged user namespaces are blocked by AppArmor (Ubuntu >= 23.10)
    /// or kernel sysctl limits.
    UserNamespacesRestricted { detail: String },
    /// macOS `sandbox-exec` (Seatbelt) is missing or rejected execution.
    SeatbeltUnavailable { detail: String },
    /// The sandbox binary failed its startup probe for another reason.
    ProbeFailed {
        backend: &'static str,
        detail: String,
    },
    /// The host OS has no supported local sandbox backend.
    UnsupportedOs { os: &'static str },
}

impl fmt::Display for LocalSandboxFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingBwrap { configured: None } => write!(
                f,
                "bubblewrap (bwrap) not found on PATH; install bubblewrap (e.g. apt install bubblewrap) or set FERRIS_LOCAL_WORKER_BWRAP"
            ),
            Self::MissingBwrap {
                configured: Some(path),
            } => write!(
                f,
                "configured bwrap path {} does not exist or is not a file",
                path.display()
            ),
            Self::UserNamespacesRestricted { detail } => write!(
                f,
                "unprivileged user namespaces are blocked (on Ubuntu >= 23.10, AppArmor restricts bwrap by default); enable unprivileged userns or add an AppArmor profile for bwrap ({detail})"
            ),
            Self::SeatbeltUnavailable { detail } => {
                write!(f, "macOS sandbox-exec is unavailable ({detail})")
            }
            Self::ProbeFailed { backend, detail } => {
                write!(f, "local sandbox probe ({backend}) failed: {detail}")
            }
            Self::UnsupportedOs { os } => {
                write!(f, "local worker sandbox is not supported on OS {os}")
            }
        }
    }
}

impl std::error::Error for LocalSandboxFailure {}

/// Parses `FERRIS_WORKER_SANDBOX` for production `ferris-worker`, failing
/// closed when `bwrap` is requested but absent from `PATH`.
fn parse_sandbox_env(
    raw: Option<&str>,
    bwrap_on_path: Option<PathBuf>,
) -> anyhow::Result<Option<WorkerSandbox>> {
    match raw {
        None | Some("off") => Ok(None),
        Some("bwrap") => Ok(Some(WorkerSandbox::Bwrap(bwrap_on_path.ok_or_else(
            || anyhow::anyhow!("FERRIS_WORKER_SANDBOX=bwrap: no bwrap on PATH"),
        )?))),
        Some(other) => anyhow::bail!("FERRIS_WORKER_SANDBOX must be off or bwrap, not {other:?}"),
    }
}

impl ResilientWorkerConfig {
    /// Builds an isolated, rootless loopback worker configuration strictly
    /// from `opts`, without reading any `FERRIS_*` environment variables,
    /// bearer tokens, or cgroup settings.
    pub fn local(opts: LocalWorkerOptions) -> Self {
        let endpoint = format!("http://127.0.0.1:{}", opts.grpc_port);
        let mut labels = host_labels(std::env::consts::OS, std::env::consts::ARCH);
        labels.push(cgroups_label(false));
        Self {
            worker_id: opts.worker_id,
            server_endpoint: endpoint.clone(),
            worker_type: "default".to_string(),
            cas_endpoint: endpoint,
            labels,
            max_concurrent: opts.max_concurrent.max(1),
            workdir: opts.workdir.to_string_lossy().to_string(),
            auth: BearerAuth::default(),
            connection_config: ConnectionConfig::local(),
            drain_timeout: LOCAL_DRAIN_TIMEOUT,
            cache_max_gb: opts.cache_max_gb,
            network_mode: opts.network_mode,
            sandbox: Some(opts.sandbox),
            cgroups: cgroup::Mode::Off,
            cgroup_reserve_bytes: 0,
            memory_mb: None,
            keep_execroot: false,
            reconnect_on_shutdown: false,
        }
    }

    pub fn from_env() -> anyhow::Result<Self> {
        let worker_id = rbe_core::env::non_empty("FERRIS_WORKER_ID")
            .or_else(|| std::env::var("HOSTNAME").ok())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("worker-{}", uuid::Uuid::new_v4()));

        let connection_config = ConnectionConfig::from_env();

        let auth = BearerAuth::from_env("FERRIS_WORKER_TOKEN")
            .map_err(|e| anyhow::anyhow!("FERRIS_WORKER_TOKEN: {e}"))?;
        let network_mode =
            WorkerNetworkMode::parse(rbe_core::env::var("FERRIS_WORKER_NETWORK").ok().as_deref())?;
        let sandbox_env = rbe_core::env::var("FERRIS_WORKER_SANDBOX").ok();
        let bwrap = if sandbox_env.as_deref() == Some("bwrap") {
            find_on_path("bwrap")
        } else {
            None
        };
        let sandbox = parse_sandbox_env(sandbox_env.as_deref(), bwrap)?;

        let cgroups =
            cgroup::Mode::parse(rbe_core::env::var("FERRIS_WORKER_CGROUPS").ok().as_deref())
                .map_err(anyhow::Error::msg)?;
        let cgroup_reserve_bytes = rbe_core::env::parsed_or::<u64>(
            "FERRIS_WORKER_CGROUP_RESERVE_MB",
            DEFAULT_CGROUP_RESERVE_MB,
        ) << 20;
        let memory_mb = rbe_core::env::parsed::<i32>("FERRIS_WORKER_MEMORY_MB").filter(|&m| m > 0);
        let keep_execroot = rbe_core::env::var("FERRIS_KEEP_EXECROOT").is_ok();

        Ok(Self {
            worker_id,
            server_endpoint: rbe_core::env::var("FERRIS_SERVER_ENDPOINT")
                .unwrap_or_else(|_| "http://rbe-server:9092".to_string()),
            worker_type: rbe_core::env::var("FERRIS_WORKER_TYPE")
                .unwrap_or_else(|_| "default".to_string()),
            cas_endpoint: rbe_core::env::var("FERRIS_CAS_ENDPOINT")
                .unwrap_or_else(|_| "http://rbe-cache:9094".to_string()),
            labels: rbe_core::env::var("FERRIS_WORKER_LABELS")
                .map(|s| s.split(',').map(|s| s.to_string()).collect())
                .unwrap_or_else(|_| host_labels(std::env::consts::OS, std::env::consts::ARCH)),
            max_concurrent: rbe_core::env::parsed_or("FERRIS_MAX_CONCURRENT", 4),
            workdir: rbe_core::env::var("FERRIS_WORKDIR")
                .unwrap_or_else(|_| "/workspace".to_string()),
            auth,
            connection_config,
            drain_timeout: rbe_core::env::parsed("FERRIS_DRAIN_TIMEOUT_SECS")
                .map(Duration::from_secs)
                .unwrap_or(DEFAULT_DRAIN_TIMEOUT),
            cache_max_gb: rbe_core::env::parsed_or(
                "FERRIS_WORKER_CACHE_MAX_GB",
                DEFAULT_CACHE_MAX_GB,
            ),
            network_mode,
            sandbox,
            cgroups,
            cgroup_reserve_bytes,
            memory_mb,
            keep_execroot,
            reconnect_on_shutdown: true,
        })
    }
}

/// The first file named `name` in a directory of the worker's `PATH`, as an
/// absolute path: an action's command runs from its own working directory.
pub fn find_on_path(name: &str) -> Option<PathBuf> {
    find_in_path_list(name, std::env::var_os("PATH").as_deref()?)
}

fn find_in_path_list(name: &str, path_var: &OsStr) -> Option<PathBuf> {
    std::env::split_paths(path_var)
        .map(|dir| dir.join(name))
        .find(|path| path.is_file())
        .and_then(|path| path.canonicalize().ok())
}

/// Resolves the Linux `bwrap` binary from an explicit override path or a
/// `PATH`-style search list, returning [`LocalSandboxFailure::MissingBwrap`]
/// when unavailable.
pub fn resolve_linux_bwrap(
    bwrap_override: Option<&Path>,
    path_var: Option<&OsStr>,
) -> Result<PathBuf, LocalSandboxFailure> {
    if let Some(explicit) = bwrap_override {
        return explicit
            .is_file()
            .then(|| explicit.canonicalize().ok())
            .flatten()
            .ok_or_else(|| LocalSandboxFailure::MissingBwrap {
                configured: Some(explicit.to_path_buf()),
            });
    }
    path_var
        .and_then(|paths| find_in_path_list("bwrap", paths))
        .ok_or(LocalSandboxFailure::MissingBwrap { configured: None })
}

/// Classifies a `bwrap` startup probe failure message, separating AppArmor /
/// unprivileged user namespace blocks (e.g. Ubuntu >= 23.10) from other errors.
pub fn classify_bwrap_failure(detail: &str) -> LocalSandboxFailure {
    let trimmed = detail.trim();
    let lower = trimmed.to_ascii_lowercase();
    let uid_gid_map_denied = (lower.contains("setting up uid map")
        || lower.contains("setting up gid map"))
        && (lower.contains("permission denied") || lower.contains("operation not permitted"));
    let new_namespace_denied = lower.contains("creating new namespace failed")
        && (lower.contains("permission denied")
            || lower.contains("operation not permitted")
            || lower.contains("no space left on device"));
    if uid_gid_map_denied
        || new_namespace_denied
        || lower.contains("apparmor")
        || lower.contains("unprivileged user namespace")
    {
        LocalSandboxFailure::UserNamespacesRestricted {
            detail: trimmed.to_string(),
        }
    } else {
        LocalSandboxFailure::ProbeFailed {
            backend: "bwrap",
            detail: trimmed.to_string(),
        }
    }
}

/// Discovers and probes the platform's local sandbox backend without root
/// (`sandbox-exec` on macOS, rootless `bwrap` with `user: None` and no cgroups
/// on Linux).
pub async fn probe_local_sandbox(
    workdir: &Path,
    network_mode: WorkerNetworkMode,
    bwrap_override: Option<&Path>,
) -> Result<WorkerSandbox, LocalSandboxFailure> {
    #[cfg(target_os = "macos")]
    {
        let _ = bwrap_override;
        let path = PathBuf::from(process::DEFAULT_SANDBOX_EXEC);
        if !path.is_file() {
            return Err(LocalSandboxFailure::SeatbeltUnavailable {
                detail: format!("{} not found", path.display()),
            });
        }
        let sandbox = WorkerSandbox::Seatbelt(path);
        check_sandbox(&sandbox, workdir, None, network_mode)
            .await
            .map_err(|err| LocalSandboxFailure::SeatbeltUnavailable {
                detail: err.to_string(),
            })?;
        Ok(sandbox)
    }

    #[cfg(target_os = "linux")]
    {
        let path_var = std::env::var_os("PATH");
        let bwrap = resolve_linux_bwrap(bwrap_override, path_var.as_deref())?;
        let sandbox = WorkerSandbox::Bwrap(bwrap);
        check_sandbox(&sandbox, workdir, None, network_mode)
            .await
            .map_err(|err| classify_bwrap_failure(&err.to_string()))?;
        Ok(sandbox)
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (workdir, network_mode, bwrap_override);
        Err(LocalSandboxFailure::UnsupportedOs {
            os: std::env::consts::OS,
        })
    }
}

/// Path to the `true` utility used by startup sandbox probes (`/usr/bin/true`
/// on macOS, `/bin/true` on Linux).
const PROBE_TRUE_BIN: &str = if cfg!(target_os = "macos") {
    "/usr/bin/true"
} else {
    "/bin/true"
};

/// Runs `true` in the sandbox so a worker that cannot sandbox fails at
/// startup instead of failing every action. Under `WorkerNetworkMode::Never`
/// only the network-isolated mode is exercised.
pub async fn check_sandbox(
    sandbox: &WorkerSandbox,
    workdir: &Path,
    user: Option<u32>,
    network_mode: WorkerNetworkMode,
) -> anyhow::Result<()> {
    let dir = workdir.join("sandbox-check");
    let tmp = dir.join(".tmp");
    tokio::fs::create_dir_all(&tmp).await?;
    if let Some(user) = user {
        action_user::hand_over(&dir, user)?;
    }
    let modes: &[bool] = if network_mode == WorkerNetworkMode::Never {
        &[true]
    } else {
        &[false, true]
    };
    let mut probe_err = None;
    for &isolate_network in modes {
        let spec = ProcessSpec {
            program: PROBE_TRUE_BIN.to_string(),
            args: Vec::new(),
            env: vec![("PATH".to_string(), DEFAULT_PATH.to_string())],
            working_dir: dir.clone(),
            timeout: Duration::from_secs(30),
            isolate_network,
            sandbox: Some(sandbox.for_action(&dir, &tmp, user)),
            stdout_path: dir.with_extension("stdout"),
            stderr_path: dir.with_extension("stderr"),
            capture_limit: 64 * 1024,
            cgroup_dir: None,
            cgroup_procs: None,
        };
        match process::run(spec, std::future::pending()).await {
            Ok(outcome) if outcome.exit_code() == 0 => {}
            Ok(outcome) => {
                let stderr = outcome.stderr.read().await.unwrap_or_default();
                probe_err = Some(anyhow::anyhow!(
                    "{} cannot sandbox an action (network isolated: {isolate_network}): {}",
                    sandbox.executable().display(),
                    String::from_utf8_lossy(&stderr).trim()
                ));
                break;
            }
            Err(e) => {
                probe_err = Some(anyhow::anyhow!(
                    "{} cannot sandbox an action (network isolated: {isolate_network}): {e}",
                    sandbox.executable().display(),
                ));
                break;
            }
        }
    }
    let _ = tokio::fs::remove_dir_all(&dir).await;
    for stream in ["stdout", "stderr", "sb"] {
        let _ = tokio::fs::remove_file(dir.with_extension(stream)).await;
    }
    if let Some(err) = probe_err {
        return Err(err);
    }
    Ok(())
}

/// Runs `/bin/true` with network namespace isolation when `bwrap` is off and
/// `FERRIS_WORKER_NETWORK=never`, so the worker fails closed at startup if the
/// kernel refuses network namespaces.
pub async fn check_network_isolation(workdir: &Path) -> anyhow::Result<()> {
    let dir = workdir.join("netns-check");
    tokio::fs::create_dir_all(&dir).await?;
    let spec = ProcessSpec {
        program: PROBE_TRUE_BIN.to_string(),
        args: Vec::new(),
        env: vec![("PATH".to_string(), DEFAULT_PATH.to_string())],
        working_dir: dir.clone(),
        timeout: Duration::from_secs(30),
        isolate_network: true,
        sandbox: None,
        stdout_path: dir.with_extension("stdout"),
        stderr_path: dir.with_extension("stderr"),
        capture_limit: 64 * 1024,
        cgroup_dir: None,
        cgroup_procs: None,
    };
    let outcome = process::run(spec, std::future::pending())
        .await
        .map_err(|e| {
            anyhow::anyhow!("FERRIS_WORKER_NETWORK=never: network isolation unavailable: {e}")
        })?;
    let _ = tokio::fs::remove_dir_all(&dir).await;
    for stream in ["stdout", "stderr"] {
        let _ = tokio::fs::remove_file(dir.with_extension(stream)).await;
    }
    if outcome.exit_code() != 0 {
        anyhow::bail!(
            "FERRIS_WORKER_NETWORK=never: network isolation probe exited with {}",
            outcome.exit_code()
        );
    }
    Ok(())
}

/// The assignments this worker started and has not reported yet, kept
/// across connections: they keep running when the stream drops, the next
/// registration lists them for the leader to adopt, and their results go up
/// the next stream.
struct Executions {
    started: HashMap<String, WorkAssignment>,
    cancels: HashMap<String, oneshot::Sender<()>>,
    results_tx: mpsc::UnboundedSender<ProtoExecutionResult>,
    results_rx: mpsc::UnboundedReceiver<ProtoExecutionResult>,
    /// Results that finished while no stream could take them.
    unsent: Vec<ProtoExecutionResult>,
}

impl Executions {
    fn new() -> Self {
        let (results_tx, results_rx) = mpsc::unbounded_channel();
        Self {
            started: HashMap::new(),
            cancels: HashMap::new(),
            results_tx,
            results_rx,
            unsent: Vec::new(),
        }
    }

    fn start(&mut self, worker: &Arc<ResilientRbeWorker>, assignment: WorkAssignment) {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        self.cancels
            .insert(assignment.execution_id.clone(), cancel_tx);
        self.started
            .insert(assignment.execution_id.clone(), assignment.clone());
        let worker = worker.clone();
        let results = self.results_tx.clone();
        tokio::spawn(async move {
            let _ = results.send(worker.execute_assignment(assignment, cancel_rx).await);
        });
    }

    fn cancel(&mut self, execution_id: &str) {
        match self.cancels.remove(execution_id) {
            Some(cancel) => {
                let _ = cancel.send(());
            }
            None => debug!("Cancel for {} matches no running assignment", execution_id),
        }
    }

    /// Cancels every still-running assignment and waits up to `timeout` for
    /// their tasks to kill child process groups, delete sandbox profiles, and
    /// clean up execution directories.
    async fn cancel_all_and_wait(&mut self, timeout: Duration) {
        for (_, cancel) in self.cancels.drain() {
            let _ = cancel.send(());
        }
        if self.started.is_empty() {
            return;
        }
        let drain = async {
            while !self.started.is_empty() {
                match self.results_rx.recv().await {
                    Some(result) => {
                        self.started.remove(&result.execution_id);
                    }
                    None => break,
                }
            }
        };
        if tokio::time::timeout(timeout, drain).await.is_err() {
            warn!(
                "Timed out waiting {:?} for {} cancelled assignments to finish cleanup",
                timeout,
                self.started.len()
            );
        }
    }

    /// Marks `execution_id` reported to the leader.
    fn reported(&mut self, execution_id: &str) {
        self.started.remove(execution_id);
        self.cancels.remove(execution_id);
    }
}

type TenantCasIo = (Arc<Materializer>, Arc<OutputUploader>);

pub struct ResilientRbeWorker {
    config: ResilientWorkerConfig,
    connection: Arc<Connection>,
    cas_base: Arc<GrpcCasBackend>,
    materializer: Arc<Materializer>,
    output_uploader: Arc<OutputUploader>,
    tenant_io: tokio::sync::Mutex<HashMap<Tenant, TenantCasIo>>,
    /// Set on SIGTERM; heartbeats then report `DRAINING`.
    draining: Arc<AtomicBool>,
    /// The actions' cgroups, when `FERRIS_WORKER_CGROUPS` set them up.
    cgroups: Option<Arc<Delegation>>,
    /// The uids of the running sandboxed actions, when the worker is root.
    action_users: Option<ActionUsers>,
    /// When the blob cache directory was created: a worker restarted in
    /// the same pod keeps the cache it had.
    cache_since: SystemTime,
}

/// When `dir` was created, or now if it does not exist yet or the file
/// system does not record it.
fn created_or_now(dir: &Path) -> SystemTime {
    std::fs::metadata(dir)
        .and_then(|metadata| metadata.created())
        .unwrap_or_else(|_| SystemTime::now())
}

impl ResilientRbeWorker {
    pub async fn new(
        config: ResilientWorkerConfig,
        cgroups: Option<Arc<Delegation>>,
        action_users: Option<ActionUsers>,
    ) -> anyhow::Result<Self> {
        let connection = Arc::new(Connection::new(config.connection_config.clone()));

        let workdir = PathBuf::from(&config.workdir);
        remove_legacy_cache(workdir.join(LEGACY_CACHE_DIR));
        let cache_since = created_or_now(&workdir.join(BLOB_CACHE_DIR));
        let blob_cache = Arc::new(
            DiskBackend::with_max_size(workdir.join(BLOB_CACHE_DIR), config.cache_max_gb)
                .await?
                .without_fsync(),
        );
        warm_up_blob_cache(blob_cache.clone());

        let cas_base =
            Arc::new(GrpcCasBackend::new(&config.cas_endpoint, config.auth.clone()).await?);
        let cas_backend: Arc<dyn CasBackend> = cas_base.clone();
        let materializer = Arc::new(Materializer::new(
            cas_backend.clone(),
            blob_cache,
            MaterializerConfig::default(),
        ));
        let output_uploader = Arc::new(OutputUploader::new(cas_backend, UploaderConfig::default()));

        Ok(Self {
            config,
            connection,
            cas_base,
            materializer,
            output_uploader,
            tenant_io: tokio::sync::Mutex::new(HashMap::new()),
            draining: Arc::new(AtomicBool::new(false)),
            cgroups,
            action_users,
            cache_since,
        })
    }

    /// Materializer and output uploader scoped to `tenant_name`'s CAS
    /// namespace (and isolated local blob cache subdirectory). Empty
    /// `tenant_name` uses the default shared namespace.
    async fn cas_io_for(&self, tenant_name: &str) -> Result<TenantCasIo, String> {
        if tenant_name.is_empty() {
            return Ok((self.materializer.clone(), self.output_uploader.clone()));
        }
        let tenant = Tenant::parse(tenant_name)
            .ok_or_else(|| format!("Invalid assignment tenant {tenant_name:?}"))?;
        let mut cache = self.tenant_io.lock().await;
        if let Some(existing) = cache.get(&tenant) {
            return Ok(existing.clone());
        }
        let tenant_cache_dir = PathBuf::from(&self.config.workdir)
            .join("blob-cache-tenants")
            .join(tenant.as_str());
        let blob_cache = Arc::new(
            DiskBackend::with_max_size(tenant_cache_dir, self.config.cache_max_gb)
                .await
                .map_err(|e| format!("Failed to open blob cache for tenant {tenant}: {e}"))?
                .without_fsync(),
        );
        warm_up_blob_cache(blob_cache.clone());
        let cas: Arc<dyn CasBackend> = Arc::new(self.cas_base.with_instance_name(tenant.as_str()));
        let io = (
            Arc::new(Materializer::new(
                cas.clone(),
                blob_cache,
                MaterializerConfig::default(),
            )),
            Arc::new(OutputUploader::new(cas, UploaderConfig::default())),
        );
        cache.insert(tenant, io.clone());
        Ok(io)
    }

    /// Serves the scheduler until `max_reconnect_attempts` consecutive
    /// connections fail, or until a SIGTERM drains it.
    pub async fn run(self: &Arc<Self>) -> anyhow::Result<()> {
        let mut sigterm = signal(SignalKind::terminate())?;
        self.run_with_shutdown(
            async move {
                let _ = sigterm.recv().await;
            },
            None,
        )
        .await
    }

    /// Serves the scheduler until `shutdown` resolves or reconnection retries
    /// are exhausted. When `ready_tx` is provided, it fires once after the
    /// scheduler returns an accepted `RegistrationAck`.
    pub async fn run_with_shutdown<F>(
        self: &Arc<Self>,
        shutdown: F,
        mut ready_tx: Option<oneshot::Sender<()>>,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = ()> + Send,
    {
        info!("Worker ID: {}", self.config.worker_id);
        info!("Server: {}", self.config.server_endpoint);
        info!("CAS: {}", self.config.cas_endpoint);
        info!("Network mode: {}", self.config.network_mode.as_str());

        tokio::pin!(shutdown);
        let mut shutdown_triggered = false;
        let mut executions = Executions::new();
        let mut drain_deadline = None;

        loop {
            match self
                .connect_and_work(
                    shutdown.as_mut(),
                    &mut shutdown_triggered,
                    &mut ready_tx,
                    &mut executions,
                    &mut drain_deadline,
                )
                .await
            {
                Ok(_) => info!("Work loop completed normally"),
                Err(e) => error!("Work loop error: {}", e),
            }

            if shutdown_triggered && drain_deadline.is_none() {
                self.begin_drain(executions.started.len(), &mut drain_deadline);
            }

            if let Some(deadline) = drain_deadline {
                if executions.started.is_empty() {
                    info!("Drained, shutting down");
                    return Ok(());
                }
                if !self.config.reconnect_on_shutdown || tokio::time::Instant::now() >= deadline {
                    warn!(
                        "Stopping with {} running assignments; cancelling them before exit",
                        executions.started.len()
                    );
                    executions.cancel_all_and_wait(CANCEL_CLEANUP_TIMEOUT).await;
                    return Ok(());
                }
                info!(
                    "Stream lost while draining {} running assignments; reconnecting to report them",
                    executions.started.len()
                );
            }

            if self.connection.is_max_reconnect_exceeded() {
                self.connection
                    .record_failed("max reconnection attempts exceeded");
                return Err(anyhow::anyhow!("Max reconnection attempts exceeded"));
            }

            let delay = self.connection.begin_reconnect_attempt();
            let delay = drain_deadline.map_or(delay, |deadline| {
                delay.min(deadline.saturating_duration_since(tokio::time::Instant::now()))
            });
            info!("Reconnecting in {:?}...", delay);
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                _ = shutdown.as_mut(), if !shutdown_triggered => {
                    shutdown_triggered = true;
                    self.begin_drain(executions.started.len(), &mut drain_deadline);
                    if executions.started.is_empty() {
                        info!("Shutdown while disconnected with nothing running");
                        return Ok(());
                    }
                    if !self.config.reconnect_on_shutdown {
                        executions.cancel_all_and_wait(CANCEL_CLEANUP_TIMEOUT).await;
                        return Ok(());
                    }
                }
            }
        }
    }

    /// Starts draining: the worker reports `DRAINING` from now on, so the
    /// server stops assigning to it, and keeps running what it holds until
    /// `drain_timeout`.
    fn begin_drain(&self, running: usize, drain_deadline: &mut Option<tokio::time::Instant>) {
        info!(
            "SIGTERM: draining {} running assignments for up to {:?}",
            running, self.config.drain_timeout
        );
        self.draining.store(true, Ordering::Release);
        *drain_deadline = Some(tokio::time::Instant::now() + self.config.drain_timeout);
    }

    /// One connection: opens the stream, registers with what `executions`
    /// still runs, sends the results that waited for a stream, then serves
    /// assignments until the stream ends or fails. Assignments received but
    /// not started yet are dropped with the stream; the client resubmits them.
    ///
    /// On shutdown the worker reports `DRAINING`, so the server stops
    /// assigning to it, and keeps running what it holds until `drain_timeout`.
    /// When `reconnect_on_shutdown` is enabled, a stream lost while draining
    /// (a server rollout) is reopened to report what still runs; otherwise the
    /// worker cancels any remaining assignments and exits promptly.
    async fn connect_and_work<F>(
        self: &Arc<Self>,
        mut shutdown: Pin<&mut F>,
        shutdown_triggered: &mut bool,
        ready_tx: &mut Option<oneshot::Sender<()>>,
        executions: &mut Executions,
        drain_deadline: &mut Option<tokio::time::Instant>,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = ()> + Send,
    {
        self.connection.begin_connecting();

        let channel = tokio::select! {
            res = self.create_channel() => res.inspect_err(|e| {
                error!("Channel creation failed: {:?}", e);
            })?,
            _ = shutdown.as_mut(), if !*shutdown_triggered => {
                *shutdown_triggered = true;
                return Ok(());
            }
        };

        let mut client =
            WorkerServiceClient::with_interceptor(channel.clone(), self.config.auth.clone());
        let (tx, rx) = mpsc::channel(100);
        let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
        let mut inbound = tokio::select! {
            res = client.stream_work(outbound) => res?.into_inner(),
            _ = shutdown.as_mut(), if !*shutdown_triggered => {
                *shutdown_triggered = true;
                return Ok(());
            }
        };

        tx.send(self.registration(executions.started.values().cloned().collect()))
            .await?;
        info!(
            "Sent registration to server with {} running assignments",
            executions.started.len()
        );
        if drain_deadline.is_some() {
            tx.send(self.heartbeat()).await?;
        }
        for result in std::mem::take(&mut executions.unsent) {
            let execution_id = result.execution_id.clone();
            tx.send(result_message(result)).await?;
            executions.reported(&execution_id);
        }

        self.connection.record_connected();

        let heartbeat_handle = self.start_heartbeat(tx.clone());
        let metrics_handle = self.start_metrics_reporter();
        let this = self;
        let capacity = this.config.max_concurrent.max(1);
        let mut pending: VecDeque<WorkAssignment> = VecDeque::new();

        loop {
            if drain_deadline.is_none() {
                while executions.started.len() < capacity {
                    let Some(assignment) = pending.pop_front() else {
                        break;
                    };
                    executions.start(this, assignment);
                }
            }

            tokio::select! {
                msg = inbound.message() => {
                    match msg {
                        Ok(Some(server_msg)) => match this.handle_server_message(server_msg) {
                            Some(ServerEvent::Registered) => {
                                if let Some(tx) = ready_tx.take() {
                                    let _ = tx.send(());
                                }
                            }
                            Some(ServerEvent::Assignment(assignment)) => {
                                if drain_deadline.is_none() {
                                    pending.push_back(*assignment);
                                }
                            }
                            Some(ServerEvent::Cancel(cancelled)) => executions.cancel(&cancelled),
                            None => {}
                        },
                        Ok(None) => {
                            info!("Server closed connection gracefully");
                            this.connection
                                .record_disconnected("Server closed connection");
                            break;
                        }
                        Err(e) => {
                            this.log_stream_error(&e);
                            this.connection
                                .record_disconnected(&format!("Receive error: {}", e));
                            break;
                        }
                    }
                }

                Some(result) = executions.results_rx.recv() => {
                    let execution_id = result.execution_id.clone();
                    if let Err(unsent) = tx.send(result_message(result)).await {
                        error!("Failed to send result to server; it goes up the next stream");
                        if let Some(worker_message::Payload::Result(result)) = unsent.0.payload {
                            executions.unsent.push(result);
                        }
                        break;
                    }
                    executions.reported(&execution_id);
                }

                _ = shutdown.as_mut(), if !*shutdown_triggered => {
                    *shutdown_triggered = true;
                    pending.clear();
                    this.begin_drain(executions.started.len(), drain_deadline);
                    if tx.send(this.heartbeat()).await.is_err() {
                        break;
                    }
                    if this.config.drain_timeout.is_zero() {
                        break;
                    }
                }

                _ = sleep_until_deadline(*drain_deadline), if drain_deadline.is_some() => {
                    warn!(
                        "Drain timed out with {} running and {} queued assignments; the server requeues them",
                        executions.started.len(),
                        pending.len()
                    );
                    break;
                }
            }

            if drain_deadline.is_some() && executions.started.is_empty() && pending.is_empty() {
                break;
            }
        }

        heartbeat_handle.abort();
        metrics_handle.abort();
        if drain_deadline.is_some() {
            drop(tx);
            let close_timeout = if self.config.reconnect_on_shutdown {
                STREAM_CLOSE_TIMEOUT
            } else {
                LOCAL_STREAM_CLOSE_TIMEOUT
            };
            wait_for_server_close(&mut inbound, close_timeout).await;
        }
        Ok(())
    }

    fn registration(&self, running: Vec<WorkAssignment>) -> WorkerMessage {
        let memory_mb = reported_memory_mb(
            self.config.memory_mb,
            self.cgroups
                .as_deref()
                .and_then(Delegation::actions_memory_max),
            self.config.cgroup_reserve_bytes,
            detect_container_or_host_memory_bytes(),
        );
        WorkerMessage {
            payload: Some(worker_message::Payload::Registration(WorkerRegistration {
                worker_id: self.config.worker_id.clone(),
                worker_type: self.config.worker_type.clone(),
                labels: self.config.labels.clone(),
                capabilities: Some(WorkerCapabilities {
                    memory_mb,
                    cpu_millicores: 2000,
                    max_concurrent: self.config.max_concurrent as i32,
                }),
                running,
            })),
        }
    }

    /// Logs a receive error. HTTP/2 protocol errors also log the heartbeat
    /// period: an intermediary resets a stream idle for longer than its own
    /// timeout.
    fn log_stream_error(&self, e: &tonic::Status) {
        error!("gRPC error receiving message: {}", e);

        let message = e.to_string();
        if message.contains("h2 protocol error") || message.contains("error reading a body") {
            error!(
                "HTTP/2 protocol error: an idle timeout below the {}s heartbeat or a message over the size limit",
                self.config.connection_config.keepalive_interval_secs
            );
        }
    }

    async fn create_channel(&self) -> anyhow::Result<Channel> {
        let config = &self.config.connection_config;
        info!(
            "Creating gRPC channel to {}...",
            self.config.server_endpoint
        );

        let endpoint = tonic::transport::Endpoint::from_shared(self.config.server_endpoint.clone())
            .inspect_err(|e| error!("Failed to parse endpoint: {}", e))?
            .connect_timeout(Duration::from_secs(config.connection_timeout_secs))
            .tcp_keepalive(Some(Duration::from_secs(config.tcp_keepalive_secs)))
            .tcp_nodelay(true)
            .keep_alive_while_idle(true)
            .http2_adaptive_window(true);
        let endpoint = with_tls(endpoint)?;

        info!(
            "Channel configuration: heartbeat={}s, tcp_keepalive={}s, connect_timeout={}s",
            config.keepalive_interval_secs,
            config.tcp_keepalive_secs,
            config.connection_timeout_secs
        );

        match endpoint.connect().await {
            Ok(channel) => {
                info!("Successfully connected to gRPC server");
                Ok(channel)
            }
            Err(e) => {
                error!("Failed to connect to gRPC server: {:?}", e);
                Err(e.into())
            }
        }
    }

    /// A heartbeat carrying `DRAINING` once a SIGTERM arrived, `IDLE`
    /// otherwise (the server keeps its own slot accounting).
    fn heartbeat(&self) -> WorkerMessage {
        heartbeat_message(
            &self.config.worker_id,
            self.draining.load(Ordering::Acquire),
        )
    }

    /// Sends a heartbeat every `FERRIS_KEEPALIVE_INTERVAL_SECS` while the
    /// connection is operational, until the stream's sender closes.
    fn start_heartbeat(&self, tx: mpsc::Sender<WorkerMessage>) -> tokio::task::AbortHandle {
        let connection = self.connection.clone();
        let worker_id = self.config.worker_id.clone();
        let draining = self.draining.clone();

        tokio::spawn(async move {
            loop {
                tokio::time::sleep(connection.keepalive_interval()).await;

                if !connection.is_operational() {
                    continue;
                }

                let heartbeat = heartbeat_message(&worker_id, draining.load(Ordering::Acquire));
                if tx.send(heartbeat).await.is_err() {
                    break;
                }
            }
        })
        .abort_handle()
    }

    fn start_metrics_reporter(&self) -> tokio::task::AbortHandle {
        let connection = self.connection.clone();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(STATS_INTERVAL);
            loop {
                interval.tick().await;
                info!(
                    "Connection stats: keepalive={}s, reconnects={}",
                    connection.keepalive_interval().as_secs(),
                    connection.reconnections()
                );
            }
        })
        .abort_handle()
    }

    /// What one server message asks the run loop to do, if anything. It never
    /// waits: the loop that drains assignments is the one handling the message,
    /// so a bounded hand-off here would deadlock on a burst larger than it.
    fn handle_server_message(&self, msg: ServerMessage) -> Option<ServerEvent> {
        match msg.payload {
            Some(server_message::Payload::Ack(ack)) => {
                if ack.accepted {
                    info!("Server ACK: {}", ack.message);
                    return Some(ServerEvent::Registered);
                }
                warn!("Server rejected registration: {}", ack.message);
            }
            Some(server_message::Payload::Assignment(assignment)) => {
                info!("Received assignment: {}", assignment.execution_id);
                return Some(ServerEvent::Assignment(Box::new(assignment)));
            }
            Some(server_message::Payload::Cancel(cancel)) => {
                info!("Received cancel for execution: {}", cancel.execution_id);
                return Some(ServerEvent::Cancel(cancel.execution_id));
            }
            None => warn!("Received empty server message"),
        }
        None
    }

    /// A result for an action that could not run: `error` carries `stderr`,
    /// with exit code `-1` and no outputs.
    fn failed_result(
        &self,
        execution_id: String,
        started: Instant,
        mut timestamps: PhaseTimestamps,
        stderr: String,
    ) -> ProtoExecutionResult {
        timestamps.worker_completed_ms = now_ms();
        ProtoExecutionResult {
            execution_id,
            worker_id: self.config.worker_id.clone(),
            exit_code: -1,
            stdout: vec![],
            error: stderr.clone(),
            timed_out: false,
            stderr: stderr.into_bytes(),
            output_digests: vec![],
            output_files: vec![],
            output_directories: vec![],
            output_symlinks: vec![],
            execution_duration_ms: started.elapsed().as_millis() as i64,
            completed_at_ms: chrono::Utc::now().timestamp_millis(),
            timestamps: Some(timestamps),
            input_stats: None,
            stdout_digest: None,
            stderr_digest: None,
            missing_blobs: vec![],
            oom_kills: 0,
            memory_peak_bytes: 0,
        }
    }

    /// Runs one assignment in `WORKDIR/exec-<execution_id>` and reports its
    /// result. Infrastructure failures (execution directory, input root,
    /// spawn) surface as a failed result, never as an error that would drop
    /// the stream. Outputs are uploaded whatever the exit code, including
    /// after a timeout, but not after a cancellation.
    async fn execute_assignment(
        &self,
        assignment: WorkAssignment,
        cancel: oneshot::Receiver<()>,
    ) -> ProtoExecutionResult {
        let execution_id = assignment.execution_id.clone();
        let started = Instant::now();
        let mut timestamps = PhaseTimestamps {
            worker_start_ms: now_ms(),
            ..Default::default()
        };
        info!("Executing assignment {}", execution_id);

        let (materializer, output_uploader) = match self.cas_io_for(&assignment.tenant).await {
            Ok(io) => io,
            Err(e) => {
                return self.failed_result(execution_id, started, timestamps, e);
            }
        };

        let exec_dir = PathBuf::from(&self.config.workdir)
            .join(format!("exec-{}", execution_id.replace('/', "_")));
        if let Err(e) = tokio::fs::create_dir_all(&exec_dir).await {
            return self.failed_result(
                execution_id,
                started,
                timestamps,
                format!("Failed to create workdir: {}", e),
            );
        }

        let mut input_stats = None;
        if let Some(input_root_digest) = &assignment.input_root_digest {
            timestamps.input_fetch_start_ms = now_ms();
            let materialized = self
                .materialize_input_root(&materializer, input_root_digest, &exec_dir)
                .await;
            timestamps.input_fetch_completed_ms = now_ms();
            match materialized {
                Ok(root) => input_stats = Some(proto_input_stats(&root, self.cache_since)),
                Err((stderr, missing_blobs)) => {
                    self.cleanup_execroot(&exec_dir).await;
                    let mut result = self.failed_result(execution_id, started, timestamps, stderr);
                    result.missing_blobs = missing_blobs;
                    return result;
                }
            }
        }

        let Some(program) = assignment.command.first().cloned() else {
            self.cleanup_execroot(&exec_dir).await;
            return self.failed_result(
                execution_id,
                started,
                timestamps,
                "Empty command".to_string(),
            );
        };
        let working_dir = match prepare_working_dir(&exec_dir, &assignment).await {
            Ok(dir) => dir,
            Err(e) => {
                self.cleanup_execroot(&exec_dir).await;
                return self.failed_result(execution_id, started, timestamps, e);
            }
        };
        let (home_dir, tmp_dir) = create_sandbox_dirs(&exec_dir).await;
        let user = match self.action_user(&exec_dir).await {
            Ok(user) => user,
            Err(e) => {
                self.cleanup_execroot(&exec_dir).await;
                return self.failed_result(
                    execution_id,
                    started,
                    timestamps,
                    format!("Failed to hand the execution directory to the action's uid: {e}"),
                );
            }
        };

        let isolate_network = !network_allowed(&assignment, self.config.network_mode);
        let created = self.cgroups.as_ref().map(|cgroups| {
            cgroups.action(
                &cgroup::action_name(&execution_id),
                assignment.cpu_millicores,
                assignment.memory_bytes,
            )
        });
        let cgroup = match action_cgroup(self.config.cgroups, &execution_id, created) {
            Ok(cgroup) => cgroup,
            Err(e) => {
                self.cleanup_execroot(&exec_dir).await;
                return self.failed_result(execution_id, started, timestamps, e);
            }
        };
        let spec = ProcessSpec {
            program: program.clone(),
            args: assignment.command[1..].to_vec(),
            env: action_environment(&assignment, &home_dir, &tmp_dir),
            working_dir: working_dir.clone(),
            timeout: timeout_of(&assignment),
            isolate_network,
            sandbox: self.config.sandbox.as_ref().map(|sandbox| {
                sandbox.for_action(&exec_dir, &tmp_dir, user.as_ref().map(ActionUser::uid))
            }),
            stdout_path: exec_dir.with_extension("stdout"),
            stderr_path: exec_dir.with_extension("stderr"),
            capture_limit: max_capture_size() as u64,
            cgroup_dir: cgroup.as_ref().map(ActionCgroup::dir_fd),
            cgroup_procs: cgroup.as_ref().map(ActionCgroup::procs_fd),
        };
        timestamps.execution_start_ms = now_ms();
        let run = process::run(spec, cancelled(cancel)).await;
        timestamps.execution_completed_ms = now_ms();
        let usage = match cgroup {
            Some(cgroup) => tokio::task::spawn_blocking(move || cgroup.finish())
                .await
                .unwrap_or_default(),
            None => cgroup::Usage::default(),
        };
        if let Some(line) = usage_line(
            &usage,
            assignment.action_digest.as_ref(),
            timestamps.execution_completed_ms - timestamps.execution_start_ms,
        ) {
            info!("Assignment {} usage: {}", execution_id, line);
        }
        let mut outcome = match run {
            Ok(outcome) => outcome,
            Err(e) => {
                self.cleanup_execroot(&exec_dir).await;
                return self.failed_result(
                    execution_id,
                    started,
                    timestamps,
                    if let Some(sandbox) = &self.config.sandbox {
                        format!(
                            "Failed to start {} under {}: {}",
                            program,
                            sandbox.label(),
                            e
                        )
                    } else if isolate_network {
                        format!("Failed to start {} without network: {}", program, e)
                    } else {
                        format!("Failed to start {}: {}", program, e)
                    },
                );
            }
        };
        info!(
            "Assignment {} ended: {:?} after {:?} (spawn {:?}, wait {:?}, drain {:?}; stdout {} of {} bytes, stderr {} of {} bytes)",
            execution_id,
            outcome.termination,
            outcome.duration,
            outcome.spawn_duration,
            outcome.wait_duration,
            outcome.drain_duration,
            outcome.stdout.size,
            outcome.stdout.written,
            outcome.stderr.size,
            outcome.stderr.written
        );
        if usage.oom_kills > 0 {
            warn!(
                "Assignment {}: the OOM killer ended {} of its processes (peak {:?} bytes)",
                execution_id, usage.oom_kills, usage.memory_peak
            );
            append_notice(
                &mut outcome.stderr,
                &oom_notice(&usage, assignment.memory_bytes, self.cgroups.as_deref()),
            )
            .await;
        }
        let (stdout, stdout_digest) = self.stdio_result(&output_uploader, &outcome.stdout).await;
        let (stderr, stderr_digest) = self.stdio_result(&output_uploader, &outcome.stderr).await;

        let (output_files, output_directories, output_symlinks, upload_error) =
            match outcome.termination {
                Termination::Cancelled => (vec![], vec![], vec![], None),
                _ => {
                    timestamps.output_upload_start_ms = now_ms();
                    let uploaded = self
                        .upload_outputs(&output_uploader, &exec_dir, &working_dir, &assignment)
                        .await;
                    timestamps.output_upload_completed_ms = now_ms();
                    uploaded
                }
            };
        self.cleanup_execroot(&exec_dir).await;
        timestamps.worker_completed_ms = now_ms();

        ProtoExecutionResult {
            execution_id,
            worker_id: self.config.worker_id.clone(),
            exit_code: outcome.exit_code(),
            timed_out: outcome.termination == Termination::TimedOut,
            error: if outcome.termination == Termination::Cancelled {
                "Cancelled by the server".to_string()
            } else {
                upload_error.unwrap_or_default()
            },
            stdout,
            stderr,
            stdout_digest,
            stderr_digest,
            output_digests: vec![],
            output_files,
            output_directories,
            output_symlinks,
            execution_duration_ms: started.elapsed().as_millis() as i64,
            completed_at_ms: chrono::Utc::now().timestamp_millis(),
            timestamps: Some(timestamps),
            input_stats,
            missing_blobs: vec![],
            oom_kills: usage.oom_kills,
            memory_peak_bytes: usage.memory_peak.unwrap_or(0),
        }
    }

    /// A uid for the action about to run in `exec_dir`, which then owns it;
    /// `None` when actions run as the worker's uid.
    async fn action_user(&self, exec_dir: &Path) -> std::io::Result<Option<ActionUser>> {
        let Some(users) = &self.action_users else {
            return Ok(None);
        };
        let user = users.acquire();
        let (dir, uid) = (exec_dir.to_path_buf(), user.uid());
        tokio::task::spawn_blocking(move || action_user::hand_over(&dir, uid))
            .await
            .map_err(std::io::Error::other)??;
        Ok(Some(user))
    }

    /// Materializes the input root into `exec_dir`. The error is the stderr
    /// of the failed result, with the input the CAS no longer stores when that
    /// is why: an action never runs without all its inputs.
    async fn materialize_input_root(
        &self,
        materializer: &Materializer,
        input_root_digest: &Digest,
        exec_dir: &Path,
    ) -> Result<MaterializedRoot, (String, Vec<Digest>)> {
        let digest_info = DigestInfo::new(&input_root_digest.hash, input_root_digest.size_bytes)
            .map_err(|e| (format!("Invalid input_root_digest: {}", e), vec![]))?;

        let stats = materializer
            .materialize_directory_recursive(&digest_info, exec_dir)
            .await
            .map_err(|e| {
                let message = format!("Failed to materialize input root {}: {}", digest_info, e);
                warn!("{} in {}", message, exec_dir.display());
                let missing = match &e {
                    CasError::MissingBlob(blob) => vec![Digest {
                        hash: blob.hash_to_string(),
                        size_bytes: blob.size,
                    }],
                    _ => vec![],
                };
                (message, missing)
            })?;
        info!(
            "Materialized {} files ({} cached) and {} symlinks in {} directories",
            stats.file_count, stats.cached_files, stats.symlink_count, stats.dir_count
        );
        Ok(stats)
    }

    /// Uploads the declared outputs that exist. When any of them fails, the
    /// result carries no outputs and the reason as its error, so the action
    /// fails as an infrastructure error the client retries instead of an
    /// incomplete result the server would store in the Action Cache.
    ///
    /// The command could have replaced its working directory, or a directory
    /// above it, with a symlink; outputs are read outside the sandbox, so
    /// that fails the upload too.
    async fn upload_outputs(
        &self,
        output_uploader: &OutputUploader,
        exec_dir: &Path,
        working_dir: &Path,
        assignment: &WorkAssignment,
    ) -> (
        Vec<OutputFile>,
        Vec<OutputDirectory>,
        Vec<OutputSymlink>,
        Option<String>,
    ) {
        let uploaded = output_uploader
            .upload_outputs_beneath(
                exec_dir,
                &assignment.working_directory,
                &assignment.output_files,
                &assignment.output_directories,
            )
            .await;
        if let Some(error) = upload_failure(&uploaded.errors) {
            warn!("{} in {}", error, working_dir.display());
            return (vec![], vec![], vec![], Some(error));
        }

        let files = uploaded
            .files
            .into_iter()
            .map(|f| OutputFile {
                path: f.path,
                digest: Some(Digest {
                    hash: f.digest.hash_to_string(),
                    size_bytes: f.digest.size,
                }),
                size_bytes: f.size,
                is_executable: f.is_executable,
            })
            .collect();
        let directories = uploaded
            .directories
            .into_iter()
            .map(|d| OutputDirectory {
                path: d.path,
                tree_digest: Some(Digest {
                    hash: d.tree_digest.hash_to_string(),
                    size_bytes: d.tree_digest.size,
                }),
            })
            .collect();
        let symlinks = uploaded
            .symlinks
            .into_iter()
            .map(|s| OutputSymlink {
                path: s.path,
                target: s.target,
            })
            .collect();
        (files, directories, symlinks, None)
    }

    /// Removes `exec_dir` unless `FERRIS_KEEP_EXECROOT` is set.
    /// The bytes to send inline for one captured stream, or the digest it was
    /// stored in the CAS under when it exceeds the inline threshold, so
    /// neither the result message nor the server holds a large output. A
    /// failed upload sends the threshold's worth inline instead. The file is
    /// removed either way.
    async fn stdio_result(
        &self,
        output_uploader: &OutputUploader,
        captured: &Captured,
    ) -> (Vec<u8>, Option<Digest>) {
        let threshold = inline_output_threshold();
        let result = if captured.size <= threshold as u64 {
            (captured.read().await.unwrap_or_default(), None)
        } else {
            match output_uploader.upload_file(&captured.path).await {
                Ok(digest) => (
                    Vec::new(),
                    Some(Digest {
                        hash: digest.hash_to_string(),
                        size_bytes: digest.size,
                    }),
                ),
                Err(e) => {
                    warn!(
                        "Could not store {} in the CAS, sending its first {} bytes inline: {}",
                        captured.path.display(),
                        threshold,
                        e
                    );
                    let mut bytes = captured.read().await.unwrap_or_default();
                    bytes.truncate(threshold);
                    (bytes, None)
                }
            }
        };
        if !self.config.keep_execroot {
            let _ = tokio::fs::remove_file(&captured.path).await;
        }
        result
    }

    async fn cleanup_execroot(&self, exec_dir: &Path) {
        if self.config.keep_execroot {
            return;
        }
        if let Err(e) = self.materializer.cleanup_execroot(exec_dir).await {
            warn!("Failed to cleanup execroot: {}", e);
        }
    }
}

/// The working directory of the command, created under `exec_dir` with the
/// parent of every declared output file and every declared output
/// directory, as REAPI requires before the command runs.
///
/// The worker creates these directories outside the sandbox, so a path that
/// is not a relative path of plain names, or that crosses a symlink of the
/// input root, fails the execution instead of leading out of `exec_dir`.
async fn prepare_working_dir(
    exec_dir: &Path,
    assignment: &WorkAssignment,
) -> Result<PathBuf, String> {
    if let Some(path) = unclean_path(assignment) {
        return Err(format!(
            "Invalid path {path:?}: not a relative path of plain names"
        ));
    }
    let working_dir = working_dir(exec_dir, &assignment.working_directory);
    if !assignment.working_directory.is_empty() {
        exec_path::create_dirs_beneath(exec_dir, Path::new(&assignment.working_directory))
            .await
            .map_err(|e| format!("Failed to create the working directory: {e}"))?;
    }
    let file_parents = assignment
        .output_files
        .iter()
        .filter_map(|file| Path::new(file).parent());
    let directories = assignment.output_directories.iter().map(Path::new);
    for relative in file_parents.chain(directories) {
        match exec_path::create_dirs_beneath(&working_dir, relative).await {
            Ok(()) => {}
            Err(e @ ExecPathError::Symlink(_)) => {
                return Err(format!(
                    "Failed to create output directory {}: {e}",
                    relative.display()
                ))
            }
            Err(e) => warn!(
                "Failed to create output directory {:?}: {}",
                working_dir.join(relative),
                e
            ),
        }
    }
    Ok(working_dir)
}

/// The working directory or the first declared output that is not a
/// relative path of plain names.
fn unclean_path(assignment: &WorkAssignment) -> Option<&str> {
    std::iter::once(assignment.working_directory.as_str())
        .filter(|dir| !dir.is_empty())
        .chain(assignment.output_files.iter().map(String::as_str))
        .chain(assignment.output_directories.iter().map(String::as_str))
        .find(|path| !exec_path::is_clean_relative(path))
}

/// The `HOME` and `TMPDIR` of the command, private to its execution
/// directory so that actions never share or leak state through them.
async fn create_sandbox_dirs(exec_dir: &Path) -> (PathBuf, PathBuf) {
    let home_dir = exec_dir.join(".home");
    let tmp_dir = exec_dir.join(".tmp");
    for dir in [&home_dir, &tmp_dir] {
        if let Err(e) = tokio::fs::create_dir_all(dir).await {
            warn!("Failed to create sandbox dir {:?}: {}", dir, e);
        }
    }
    (home_dir, tmp_dir)
}

/// The `os` and `arch` labels of a host, in the vocabulary the server
/// derives from REAPI platforms (`aarch64` is `arm64`, `x86_64` is `amd64`).
/// On macOS, both `os=macos` and `os=darwin` are emitted so actions targeting
/// either REAPI `OSFamily` match the host.
pub fn host_labels(os: &str, arch: &str) -> Vec<String> {
    let arch = match arch {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    };
    let mut labels = vec![format!("os={os}")];
    if os == "macos" {
        labels.push("os=darwin".to_string());
    }
    labels.push(format!("arch={arch}"));
    labels
}

/// What an action used, as `key=value` fields to aggregate by action
/// digest (`<sha256>-<size>`, as the server sends it): `None` without a
/// cgroup, where the kernel counted nothing.
fn usage_line(usage: &cgroup::Usage, action: Option<&Digest>, wall_ms: i64) -> Option<String> {
    let cpu_usec = usage.cpu_usec?;
    Some(format!(
        "action={} wall_ms={} cpu_ms={} memory_peak_bytes={}",
        action.map_or("", |d| d.hash.as_str()),
        wall_ms,
        cpu_usec / 1000,
        usage.memory_peak.unwrap_or(0)
    ))
}

/// The label that tells whoever lists the workers whether this worker's
/// actions run in cgroups of their own, which under `auto` depends on the node.
pub fn cgroups_label(enabled: bool) -> String {
    format!("cgroups={}", if enabled { "on" } else { "off" })
}

/// A server message the run loop acts on.
enum ServerEvent {
    /// Registration accepted by the scheduler.
    Registered,
    /// Queued until a slot is free.
    Assignment(Box<WorkAssignment>),
    /// Cancels the running assignment with this execution id.
    Cancel(String),
}

/// One assignment running on this worker; up to `MAX_CONCURRENT` run at once.
fn result_message(result: ProtoExecutionResult) -> WorkerMessage {
    WorkerMessage {
        payload: Some(worker_message::Payload::Result(result)),
    }
}

/// Resolves when the server cancels the assignment. Dropping the sender
/// (the assignment finished) is not a cancellation.
async fn cancelled(cancel: oneshot::Receiver<()>) {
    if cancel.await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Accounts the blobs a previous container left in the cache, in the
/// background: until it finishes they are linkable but not yet counted
/// against the budget, so eviction only starts late, never wrongly.
fn warm_up_blob_cache(blob_cache: Arc<DiskBackend>) {
    tokio::spawn(async move {
        if let Err(e) = blob_cache.warm_up().await {
            warn!("Blob cache warm-up failed: {}", e);
        }
    });
}

/// Deletes `dir` in the background; it may hold hundreds of thousands of
/// files.
fn remove_legacy_cache(dir: PathBuf) {
    tokio::spawn(async move {
        match tokio::fs::remove_dir_all(&dir).await {
            Ok(()) => info!("Removed the legacy blob cache {}", dir.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!(
                "Could not remove the legacy blob cache {}: {}",
                dir.display(),
                e
            ),
        }
    });
}

/// A heartbeat for `worker_id`, `DRAINING` when `draining`.
fn heartbeat_message(worker_id: &str, draining: bool) -> WorkerMessage {
    let state = if draining {
        worker_heartbeat::State::Draining
    } else {
        worker_heartbeat::State::Idle
    };
    WorkerMessage {
        payload: Some(worker_message::Payload::Heartbeat(WorkerHeartbeat {
            worker_id: worker_id.to_string(),
            timestamp_ms: chrono::Utc::now().timestamp_millis(),
            state: state as i32,
            active_executions: vec![],
        })),
    }
}

/// How long a drained worker waits for the server to close the stream after
/// it closed its own half.
const STREAM_CLOSE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long an embedded local worker waits for the local server to close the
/// stream during coordinated shutdown.
const LOCAL_STREAM_CLOSE_TIMEOUT: Duration = Duration::from_millis(250);

/// How long shutdown waits for cancelled assignments to finish killing child
/// process groups and cleaning execution directories and `.sb` profiles.
const CANCEL_CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

/// Waits until the server ends `inbound`, which it does once it has read
/// everything the worker sent before closing its half: dropping the stream
/// right after the last `send` can lose the last results still buffered.
async fn wait_for_server_close(inbound: &mut tonic::Streaming<ServerMessage>, timeout: Duration) {
    let closed = async { while let Ok(Some(_)) = inbound.message().await {} };
    if tokio::time::timeout(timeout, closed).await.is_err() {
        warn!("The server did not close the stream within {:?}", timeout);
    }
}

/// Resolves at `deadline`; never when there is none.
async fn sleep_until_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// The working directory of the command: `working_directory` under the
/// execution root, or the root itself when empty.
/// The wall clock in Unix milliseconds, the unit of `PhaseTimestamps`.
fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// The error of a result whose outputs could not all be uploaded, naming the
/// first few; `None` when every one was.
fn upload_failure(errors: &[(String, String)]) -> Option<String> {
    if errors.is_empty() {
        return None;
    }
    let shown: Vec<String> = errors
        .iter()
        .take(5)
        .map(|(path, error)| format!("{path}: {error}"))
        .collect();
    let more = errors.len().saturating_sub(shown.len());
    Some(format!(
        "Failed to upload {} output(s): {}{}",
        errors.len(),
        shown.join("; "),
        if more > 0 {
            format!("; and {more} more")
        } else {
            String::new()
        }
    ))
}

fn working_dir(exec_dir: &Path, working_directory: &str) -> PathBuf {
    if working_directory.is_empty() {
        exec_dir.to_path_buf()
    } else {
        exec_dir.join(working_directory)
    }
}

/// Whether the action may use the network: `WorkerNetworkMode::Never` always
/// forbids network access even when the assignment requests `Network=on`;
/// otherwise the assignment's `Network` property overrides the worker default.
fn network_allowed(assignment: &WorkAssignment, mode: WorkerNetworkMode) -> bool {
    if mode == WorkerNetworkMode::Never {
        return false;
    }
    let by_default = mode == WorkerNetworkMode::On;
    match NetworkAccess::try_from(assignment.network) {
        Ok(NetworkAccess::NetworkOff) => false,
        Ok(NetworkAccess::NetworkOn) => true,
        Ok(NetworkAccess::NetworkWorkerDefault) | Err(_) => by_default,
    }
}

/// The assignment's timeout, or [`DEFAULT_ACTION_TIMEOUT`] when it has none.
fn timeout_of(assignment: &WorkAssignment) -> Duration {
    u64::try_from(assignment.timeout_sec)
        .ok()
        .filter(|&secs| secs > 0)
        .map_or(DEFAULT_ACTION_TIMEOUT, Duration::from_secs)
}

/// Converts a positive byte count to MiB, saturating at `i32::MAX`.
fn bytes_to_mb(bytes: u64) -> i32 {
    if bytes == 0 {
        return 0;
    }
    (bytes >> 20).clamp(1, i32::MAX as u64) as i32
}

/// Parses a cgroup v2 `memory.max` file; `"max"` or non-positive values yield `None`.
#[cfg_attr(target_os = "macos", allow(dead_code))]
fn parse_cgroup_memory_max(contents: &str) -> Option<u64> {
    let trimmed = contents.trim();
    if trimmed.is_empty() || trimmed == "max" {
        return None;
    }
    trimmed.parse::<u64>().ok().filter(|&n| n > 0)
}

/// Parses `MemTotal` from Linux `/proc/meminfo` into bytes.
#[cfg_attr(target_os = "macos", allow(dead_code))]
fn parse_meminfo_total_bytes(contents: &str) -> Option<u64> {
    for line in contents.lines() {
        let Some(rest) = line.strip_prefix("MemTotal:") else {
            continue;
        };
        let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
        return kib.checked_mul(1024).filter(|&n| n > 0);
    }
    None
}

/// Reads total physical memory via `sysctl(CTL_HW, HW_MEMSIZE)` on macOS.
#[cfg(target_os = "macos")]
fn detect_container_or_host_memory_bytes() -> Option<u64> {
    let mut mib = [libc::CTL_HW, libc::HW_MEMSIZE];
    let mut memsize: u64 = 0;
    let mut len = std::mem::size_of::<u64>();
    let rc = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as libc::c_uint,
            (&mut memsize as *mut u64).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0 && len == std::mem::size_of::<u64>() && memsize > 0).then_some(memsize)
}

/// Reads the container cgroup limit or host memory when running on Linux.
#[cfg(not(target_os = "macos"))]
fn detect_container_or_host_memory_bytes() -> Option<u64> {
    if let Ok(contents) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        if let Some(bytes) = parse_cgroup_memory_max(&contents) {
            return Some(bytes);
        }
    }
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|contents| parse_meminfo_total_bytes(&contents))
}

/// Memory in MiB advertised in `WorkerCapabilities`: explicit env override,
/// then delegated `actions/memory.max`, then container/host memory minus the
/// worker reserve, or `0` when unavailable.
fn reported_memory_mb(
    configured_mb: Option<i32>,
    actions_memory_max: Option<u64>,
    reserve_bytes: u64,
    detected_bytes: Option<u64>,
) -> i32 {
    if let Some(mb) = configured_mb.filter(|&m| m > 0) {
        return mb;
    }
    if let Some(bytes) = actions_memory_max.filter(|&b| b > 0) {
        return bytes_to_mb(bytes);
    }
    if let Some(bytes) = detected_bytes.filter(|&b| b > 0) {
        let usable = if bytes > reserve_bytes {
            bytes - reserve_bytes
        } else {
            bytes
        };
        return bytes_to_mb(usable);
    }
    0
}

/// The command's environment: `PATH`, `HOME` and `TMPDIR` defaults, each
/// replaced by the action's own value when it sets one, then every other
/// variable of the action, in its order.
fn action_environment(
    assignment: &WorkAssignment,
    home_dir: &Path,
    tmp_dir: &Path,
) -> Vec<(String, String)> {
    let mut env = vec![
        ("PATH".to_string(), DEFAULT_PATH.to_string()),
        ("HOME".to_string(), home_dir.display().to_string()),
        ("TMPDIR".to_string(), tmp_dir.display().to_string()),
    ];
    for var in &assignment.environment_variables {
        env.retain(|(name, _)| name != &var.name);
        env.push((var.name.clone(), var.value.clone()));
    }
    env
}

/// Runs the standalone `ferris-worker` process configured from `FERRIS_*`
/// environment variables.
pub async fn run_worker_from_env() -> anyhow::Result<()> {
    let subscriber = tracing_subscriber::FmtSubscriber::builder()
        .with_env_filter(
            tracing_subscriber::EnvFilter::builder()
                .with_default_directive(tracing_subscriber::filter::LevelFilter::INFO.into())
                .from_env_lossy(),
        )
        .finish();
    let _ = tracing::subscriber::set_global_default(subscriber);

    let mut config = ResilientWorkerConfig::from_env()?;
    seed_fastrand_from_worker_id(&config.worker_id);
    let action_users = config
        .sandbox
        .as_ref()
        .and_then(|_| ActionUsers::for_this_process());
    if let Some(sandbox) = &config.sandbox {
        let first_user = action_users.as_ref().map(|_| action_user::FIRST_UID);
        check_sandbox(
            sandbox,
            Path::new(&config.workdir),
            first_user,
            config.network_mode,
        )
        .await?;
        match first_user {
            Some(uid) => info!(
                "Actions run under {}, each as a uid of its own from {}",
                sandbox.executable().display(),
                uid
            ),
            None => warn!(
                "Actions run under {} as the worker's uid: one can signal the others and the worker",
                sandbox.executable().display()
            ),
        }
    } else if config.network_mode == WorkerNetworkMode::Never {
        check_network_isolation(Path::new(&config.workdir)).await?;
    }
    let cgroups = set_up_cgroups(&config)?.map(Arc::new);
    config.labels.push(cgroups_label(cgroups.is_some()));
    info!(
        "Worker {} for {} (credentials: {})",
        config.worker_id,
        config.server_endpoint,
        if config.auth.is_authenticated() {
            "bearer token"
        } else {
            "none"
        }
    );

    Arc::new(ResilientRbeWorker::new(config, cgroups, action_users).await?)
        .run()
        .await
}

/// The actions' cgroups `config` asks for: `None` when off, or when `auto`
/// and the node does not allow them.
pub fn set_up_cgroups(config: &ResilientWorkerConfig) -> anyhow::Result<Option<Delegation>> {
    if config.cgroups == cgroup::Mode::Off {
        return Ok(None);
    }
    match Delegation::setup(config.cgroup_reserve_bytes) {
        Ok(delegation) => {
            info!(
                "Actions run in cgroups of their own (shared memory limit: {})",
                delegation
                    .actions_memory_max()
                    .map_or("none".to_string(), |max| format!("{} MiB", max >> 20))
            );
            Ok(Some(delegation))
        }
        Err(e) if config.cgroups == cgroup::Mode::Auto => {
            warn!("Actions run in the worker's cgroup: {}", e);
            Ok(None)
        }
        Err(e) => Err(anyhow::anyhow!("FERRIS_WORKER_CGROUPS=required: {e}")),
    }
}

/// The cgroup an action runs in, from the attempt to `create` it: under
/// `required` an action never runs without one, so a failure fails the action
/// (a process of it could outlive its group and race the output upload).
fn action_cgroup<T>(
    mode: cgroup::Mode,
    execution_id: &str,
    created: Option<std::io::Result<T>>,
) -> Result<Option<T>, String> {
    match created {
        None => Ok(None),
        Some(Ok(cgroup)) => Ok(Some(cgroup)),
        Some(Err(e)) if mode == cgroup::Mode::Required => Err(format!(
            "FERRIS_WORKER_CGROUPS=required: creating the action's cgroup: {e}"
        )),
        Some(Err(e)) => {
            warn!("Assignment {} runs without a cgroup: {}", execution_id, e);
            Ok(None)
        }
    }
}

/// The line added to the stderr of an action the OOM killer ended in.
fn oom_notice(usage: &cgroup::Usage, memory_bytes: u64, cgroups: Option<&Delegation>) -> String {
    let peak = usage.memory_peak.map_or(String::new(), |peak| {
        format!(" after using {} MiB", peak >> 20)
    });
    let shared = cgroups
        .and_then(Delegation::actions_memory_max)
        .map(|max| format!("the running actions share {} MiB", max >> 20));
    let limit = match (memory_bytes, shared) {
        (0, None) => String::new(),
        (0, Some(shared)) => format!(" ({shared})"),
        (own, None) => format!(" (its Memory limit is {} MiB)", own >> 20),
        (own, Some(shared)) => format!(" (its Memory limit is {} MiB; {shared})", own >> 20),
    };
    format!(
        "\nFerrisBuild: the action ran out of memory and the OOM killer ended it{peak}{limit}.\n"
    )
}

/// Appends `notice` to a captured stream, past its capture limit if need be.
async fn append_notice(captured: &mut Captured, notice: &str) {
    use tokio::io::AsyncWriteExt;
    let file = tokio::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(&captured.path)
        .await;
    let written = match file {
        Ok(mut file) => file.write_all(notice.as_bytes()).await,
        Err(e) => Err(e),
    };
    match written {
        Ok(()) => {
            captured.size += notice.len() as u64;
            captured.written += notice.len() as u64;
        }
        Err(e) => warn!(
            "Cannot add the OOM notice to {}: {}",
            captured.path.display(),
            e
        ),
    }
}

/// Seeds the thread-local `fastrand` generator from a hash of `worker_id`.
///
/// Reconnection jitter then differs between workers yet is reproducible for
/// each one, so a fleet restarting at the same moment spreads its
/// reconnections instead of hitting the scheduler in lockstep.
pub fn seed_fastrand_from_worker_id(worker_id: &str) {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let mut hasher = DefaultHasher::new();
    worker_id.hash(&mut hasher);
    let seed = hasher.finish();

    fastrand::seed(seed);
    info!("Seeded fastrand with worker_id={} seed={}", worker_id, seed);
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::ferris::rbe::worker::EnvironmentVariable;

    fn assignment(env: &[(&str, &str)], timeout_sec: i32) -> WorkAssignment {
        WorkAssignment {
            environment_variables: env
                .iter()
                .map(|(name, value)| EnvironmentVariable {
                    name: name.to_string(),
                    value: value.to_string(),
                })
                .collect(),
            timeout_sec,
            ..Default::default()
        }
    }

    #[test]
    fn the_network_property_overrides_the_worker_default_except_never() {
        let with = |network: NetworkAccess| WorkAssignment {
            network: network as i32,
            ..Default::default()
        };
        assert_eq!(
            WorkerNetworkMode::parse(None).unwrap(),
            WorkerNetworkMode::On
        );
        assert_eq!(
            WorkerNetworkMode::parse(Some("on")).unwrap(),
            WorkerNetworkMode::On
        );
        assert_eq!(
            WorkerNetworkMode::parse(Some("off")).unwrap(),
            WorkerNetworkMode::Off
        );
        assert_eq!(
            WorkerNetworkMode::parse(Some("never")).unwrap(),
            WorkerNetworkMode::Never
        );
        assert!(WorkerNetworkMode::parse(Some("sometimes")).is_err());

        for (mode, by_default) in [
            (WorkerNetworkMode::On, true),
            (WorkerNetworkMode::Off, false),
        ] {
            assert!(!network_allowed(&with(NetworkAccess::NetworkOff), mode));
            assert!(network_allowed(&with(NetworkAccess::NetworkOn), mode));
            assert_eq!(
                network_allowed(&with(NetworkAccess::NetworkWorkerDefault), mode),
                by_default
            );
        }

        for access in [
            NetworkAccess::NetworkOff,
            NetworkAccess::NetworkOn,
            NetworkAccess::NetworkWorkerDefault,
        ] {
            assert!(
                !network_allowed(&with(access), WorkerNetworkMode::Never),
                "FERRIS_WORKER_NETWORK=never must forbid {access:?}"
            );
        }
    }

    #[test]
    fn the_action_environment_overrides_the_defaults_and_keeps_its_order() {
        let env = action_environment(
            &assignment(
                &[("LANG", "C.UTF-8"), ("PATH", "/custom/bin"), ("A", "1")],
                0,
            ),
            Path::new("/x/.home"),
            Path::new("/x/.tmp"),
        );
        assert_eq!(
            env,
            vec![
                ("HOME".to_string(), "/x/.home".to_string()),
                ("TMPDIR".to_string(), "/x/.tmp".to_string()),
                ("LANG".to_string(), "C.UTF-8".to_string()),
                ("PATH".to_string(), "/custom/bin".to_string()),
                ("A".to_string(), "1".to_string()),
            ]
        );
    }

    #[test]
    fn without_action_variables_the_defaults_apply() {
        let env = action_environment(&assignment(&[], 0), Path::new("/h"), Path::new("/t"));
        assert_eq!(env[0], ("PATH".to_string(), DEFAULT_PATH.to_string()));
        assert_eq!(env.len(), 3);
    }

    #[test]
    fn default_labels_describe_the_host_in_the_server_vocabulary() {
        assert_eq!(
            host_labels("linux", "aarch64"),
            vec!["os=linux", "arch=arm64"]
        );
        assert_eq!(
            host_labels("linux", "x86_64"),
            vec!["os=linux", "arch=amd64"]
        );
        assert_eq!(
            host_labels("macos", "aarch64"),
            vec!["os=macos", "os=darwin", "arch=arm64"]
        );
        assert_eq!(
            host_labels("macos", "x86_64"),
            vec!["os=macos", "os=darwin", "arch=amd64"]
        );
    }

    #[test]
    fn usage_is_logged_only_for_an_action_with_a_cgroup() {
        let action = Digest {
            hash: format!("{}-183", "ab".repeat(32)),
            size_bytes: 0,
        };
        let usage = cgroup::Usage {
            oom_kills: 0,
            memory_peak: Some(3 << 20),
            cpu_usec: Some(1_500_000),
        };
        assert_eq!(
            usage_line(&usage, Some(&action), 2000).as_deref(),
            Some(
                format!(
                    "action={} wall_ms=2000 cpu_ms=1500 memory_peak_bytes=3145728",
                    action.hash
                )
                .as_str()
            )
        );
        assert_eq!(
            usage_line(&cgroup::Usage::default(), Some(&action), 2000),
            None
        );
    }

    #[test]
    fn under_required_an_action_never_runs_without_its_cgroup() {
        let refused = || Some(Err::<(), _>(std::io::Error::other("EBUSY")));
        assert!(action_cgroup(cgroup::Mode::Required, "e", refused())
            .unwrap_err()
            .contains("EBUSY"));
        assert_eq!(action_cgroup(cgroup::Mode::Auto, "e", refused()), Ok(None));
        assert_eq!(
            action_cgroup(cgroup::Mode::Required, "e", Some(Ok(7))),
            Ok(Some(7))
        );
        assert_eq!(action_cgroup::<()>(cgroup::Mode::Off, "e", None), Ok(None));
    }

    #[test]
    fn the_cgroups_label_reports_whether_actions_got_their_own() {
        assert_eq!(cgroups_label(true), "cgroups=on");
        assert_eq!(cgroups_label(false), "cgroups=off");
    }

    #[test]
    fn upload_errors_fail_the_result_naming_the_first_outputs() {
        assert_eq!(upload_failure(&[]), None);
        assert_eq!(
            upload_failure(&[("out/a.jar".into(), "CAS rejected blob".into())]).as_deref(),
            Some("Failed to upload 1 output(s): out/a.jar: CAS rejected blob")
        );
        let many: Vec<(String, String)> = (0..7)
            .map(|i| (format!("out/{i}"), "timeout".to_string()))
            .collect();
        let error = upload_failure(&many).unwrap();
        assert!(error.starts_with("Failed to upload 7 output(s): out/0: timeout;"));
        assert!(error.ends_with("out/4: timeout; and 2 more"));
    }

    #[tokio::test]
    async fn output_parents_never_leave_the_execution_root() {
        let exec_dir = tempfile::TempDir::new().unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        std::os::unix::fs::symlink(outside.path(), exec_dir.path().join("leak")).unwrap();
        let with = |working_directory: &str, files: &[&str], dirs: &[&str]| WorkAssignment {
            working_directory: working_directory.into(),
            output_files: files.iter().map(|f| f.to_string()).collect(),
            output_directories: dirs.iter().map(|d| d.to_string()).collect(),
            ..Default::default()
        };

        let made = prepare_working_dir(
            exec_dir.path(),
            &with("pkg", &["bazel-out/bin/a.o", "top.txt"], &["gen"]),
        )
        .await
        .unwrap();
        assert_eq!(made, exec_dir.path().join("pkg"));
        assert!(made.join("bazel-out/bin").is_dir());
        assert!(made.join("gen").is_dir());

        for (working_directory, files, dirs) in [
            ("/etc", &[][..], &[][..]),
            ("", &["../exec-2/out"][..], &[][..]),
            ("", &[][..], &["/tmp/x"][..]),
            ("leak", &[][..], &[][..]),
            ("", &["leak/made/out"][..], &[][..]),
            ("", &[][..], &["leak/made"][..]),
        ] {
            let refused =
                prepare_working_dir(exec_dir.path(), &with(working_directory, files, dirs)).await;
            assert!(refused.is_err(), "{working_directory:?} {files:?} {dirs:?}");
        }
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
    }

    #[test]
    fn the_working_directory_is_relative_to_the_execution_root() {
        let root = Path::new("/work/exec-1");
        assert_eq!(working_dir(root, ""), root);
        assert_eq!(working_dir(root, "pkg/sub"), root.join("pkg/sub"));
    }

    #[test]
    fn a_missing_or_nonpositive_timeout_uses_the_default() {
        assert_eq!(timeout_of(&assignment(&[], 0)), DEFAULT_ACTION_TIMEOUT);
        assert_eq!(timeout_of(&assignment(&[], -5)), DEFAULT_ACTION_TIMEOUT);
        assert_eq!(timeout_of(&assignment(&[], 42)), Duration::from_secs(42));
    }

    #[tokio::test]
    async fn dropping_the_cancel_sender_is_not_a_cancellation() {
        let (cancel_tx, cancel_rx) = oneshot::channel();
        drop(cancel_tx);
        let fired = tokio::time::timeout(Duration::from_millis(100), cancelled(cancel_rx)).await;
        assert!(fired.is_err(), "a dropped sender must not cancel");

        let (cancel_tx, cancel_rx) = oneshot::channel();
        cancel_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), cancelled(cancel_rx))
            .await
            .expect("an explicit cancel resolves");
    }

    #[test]
    fn reported_memory_prefers_override_then_cgroup_then_detected_minus_reserve() {
        let gib = 1024_u64 * 1024 * 1024;
        assert_eq!(
            reported_memory_mb(Some(16384), Some(13 * gib), gib, Some(32 * gib)),
            16384
        );
        assert_eq!(
            reported_memory_mb(None, Some(13 * gib), gib, Some(32 * gib)),
            13 * 1024
        );
        assert_eq!(
            reported_memory_mb(None, None, gib, Some(14 * gib)),
            13 * 1024
        );
        assert_eq!(reported_memory_mb(None, None, gib, None), 0);
        assert_eq!(parse_cgroup_memory_max("max\n"), None);
        assert_eq!(parse_cgroup_memory_max("15032385536\n"), Some(15032385536));
        assert_eq!(
            parse_meminfo_total_bytes("MemTotal:       16384000 kB\nMemFree: 100 kB\n"),
            Some(16_384_000 * 1024)
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_host_memory_is_detected_via_sysctl() {
        let bytes = detect_container_or_host_memory_bytes().expect("macOS sysctl memory");
        assert!(bytes >= 256 * 1024 * 1024, "unexpected RAM: {bytes}");
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn check_sandbox_succeeds_for_seatbelt_on_macos() {
        let workdir = tempfile::tempdir().unwrap();
        let sandbox = WorkerSandbox::Seatbelt(PathBuf::from(process::DEFAULT_SANDBOX_EXEC));
        check_sandbox(&sandbox, workdir.path(), None, WorkerNetworkMode::Off)
            .await
            .unwrap();
        assert!(!workdir.path().join("sandbox-check").exists());
        assert!(!workdir.path().join("sandbox-check.sb").exists());
    }

    #[tokio::test]
    async fn run_with_shutdown_signals_ready_and_cancels_active_action_without_reconnecting() {
        use proto::ferris::rbe::worker::worker_service_server::{
            WorkerService, WorkerServiceServer,
        };
        use proto::ferris::rbe::worker::{RegistrationAck, ServerConfig};
        use std::sync::atomic::AtomicUsize;
        use tokio_stream::wrappers::ReceiverStream;

        struct MockScheduler {
            connections: Arc<AtomicUsize>,
            assignment: WorkAssignment,
            started_tx: Arc<tokio::sync::Mutex<Option<oneshot::Sender<()>>>>,
        }

        #[tonic::async_trait]
        impl WorkerService for MockScheduler {
            type StreamWorkStream = ReceiverStream<Result<ServerMessage, tonic::Status>>;

            async fn stream_work(
                &self,
                request: tonic::Request<tonic::Streaming<WorkerMessage>>,
            ) -> Result<tonic::Response<Self::StreamWorkStream>, tonic::Status> {
                self.connections.fetch_add(1, Ordering::SeqCst);
                let mut inbound = request.into_inner();
                let (tx, rx) = mpsc::channel(8);
                let assignment = self.assignment.clone();
                let started_tx = self.started_tx.clone();
                tokio::spawn(async move {
                    if let Ok(Some(first)) = inbound.message().await {
                        if matches!(
                            first.payload,
                            Some(worker_message::Payload::Registration(_))
                        ) {
                            let _ = tx
                                .send(Ok(ServerMessage {
                                    payload: Some(server_message::Payload::Ack(RegistrationAck {
                                        accepted: true,
                                        message: "ok".to_string(),
                                        config: Some(ServerConfig {
                                            cas_endpoint: String::new(),
                                            heartbeat_interval_sec: 10,
                                        }),
                                    })),
                                }))
                                .await;
                            let _ = tx
                                .send(Ok(ServerMessage {
                                    payload: Some(server_message::Payload::Assignment(assignment)),
                                }))
                                .await;
                            if let Some(signal) = started_tx.lock().await.take() {
                                let _ = signal.send(());
                            }
                        }
                    }
                    while let Ok(Some(_)) = inbound.message().await {}
                });
                Ok(tonic::Response::new(ReceiverStream::new(rx)))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let connections = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = oneshot::channel();
        let workdir = tempfile::tempdir().unwrap();
        let exec_id = "shutdown-test-1";
        let assignment = WorkAssignment {
            execution_id: exec_id.to_string(),
            command: vec![
                "/bin/sh".to_string(),
                "-c".to_string(),
                "echo started > started.flag; sleep 60".to_string(),
            ],
            timeout_sec: 60,
            ..Default::default()
        };

        let (server_stop_tx, server_stop_rx) = oneshot::channel::<()>();
        let svc = MockScheduler {
            connections: connections.clone(),
            assignment,
            started_tx: Arc::new(tokio::sync::Mutex::new(Some(started_tx))),
        };
        let server_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(WorkerServiceServer::new(svc))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = server_stop_rx.await;
                })
                .await;
        });

        let endpoint = format!("http://{addr}");
        let sandbox = if cfg!(target_os = "macos") {
            Some(WorkerSandbox::Seatbelt(PathBuf::from(
                process::DEFAULT_SANDBOX_EXEC,
            )))
        } else {
            None
        };
        let config = ResilientWorkerConfig {
            worker_id: "test-local-worker".to_string(),
            server_endpoint: endpoint.clone(),
            worker_type: "default".to_string(),
            cas_endpoint: endpoint,
            labels: host_labels(std::env::consts::OS, std::env::consts::ARCH),
            max_concurrent: 1,
            workdir: workdir.path().to_string_lossy().to_string(),
            auth: BearerAuth::default(),
            connection_config: ConnectionConfig::default(),
            drain_timeout: Duration::from_millis(150),
            cache_max_gb: 1,
            network_mode: if cfg!(target_os = "macos") {
                WorkerNetworkMode::Off
            } else {
                WorkerNetworkMode::On
            },
            sandbox,
            cgroups: cgroup::Mode::Off,
            cgroup_reserve_bytes: 0,
            memory_mb: None,
            keep_execroot: false,
            reconnect_on_shutdown: false,
        };

        let worker = Arc::new(ResilientRbeWorker::new(config, None, None).await.unwrap());
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let (ready_tx, ready_rx) = oneshot::channel::<()>();
        let worker_task = tokio::spawn({
            let worker = worker.clone();
            async move {
                worker
                    .run_with_shutdown(
                        async move {
                            let _ = shutdown_rx.await;
                        },
                        Some(ready_tx),
                    )
                    .await
            }
        });

        tokio::time::timeout(Duration::from_secs(5), ready_rx)
            .await
            .expect("worker signaled ready")
            .expect("ready channel open");
        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("scheduler dispatched assignment")
            .expect("started channel open");

        let flag_path = workdir.path().join(format!("exec-{exec_id}/started.flag"));
        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while !flag_path.exists() && Instant::now() < wait_deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(flag_path.exists(), "action did not start in exec_dir");

        let stop_started = Instant::now();
        shutdown_tx.send(()).unwrap();
        let res = tokio::time::timeout(Duration::from_secs(5), worker_task)
            .await
            .expect("worker stopped promptly")
            .expect("worker task joined");
        assert!(res.is_ok(), "worker shutdown returned error: {res:?}");
        assert!(stop_started.elapsed() < Duration::from_secs(5));
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        assert!(!workdir.path().join(format!("exec-{exec_id}")).exists());
        assert!(!workdir.path().join(format!("exec-{exec_id}.sb")).exists());

        let _ = server_stop_tx.send(());
        let _ = server_task.await;
    }

    struct EnvGuard {
        saved: Vec<(String, Option<std::ffi::OsString>)>,
    }

    impl EnvGuard {
        fn set(pairs: &[(&str, &str)]) -> Self {
            let mut saved = Vec::with_capacity(pairs.len());
            for &(key, value) in pairs {
                saved.push((key.to_string(), std::env::var_os(key)));
                std::env::set_var(key, value);
            }
            Self { saved }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (key, previous) in self.saved.drain(..).rev() {
                match previous {
                    Some(val) => std::env::set_var(&key, val),
                    None => std::env::remove_var(&key),
                }
            }
        }
    }

    #[test]
    fn local_config_sets_rootless_loopback_defaults_and_ignores_env() {
        static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _lock = ENV_LOCK.lock().unwrap();
        let _env = EnvGuard::set(&[
            ("FERRIS_WORKER_ID", "contaminated-worker"),
            ("FERRIS_SERVER_ENDPOINT", "https://remote.example:9092"),
            ("FERRIS_CAS_ENDPOINT", "https://cas.example:9094"),
            ("FERRIS_WORKER_TYPE", "gpu"),
            ("FERRIS_WORKER_LABELS", "pool=prod,os=contaminated"),
            ("FERRIS_WORKER_TOKEN", "secret-prod-token"),
            ("FERRIS_WORKER_NETWORK", "on"),
            ("FERRIS_WORKER_SANDBOX", "off"),
            ("FERRIS_WORKER_CGROUPS", "required"),
            ("FERRIS_WORKER_CGROUP_RESERVE_MB", "4096"),
            ("FERRIS_WORKER_MEMORY_MB", "99999"),
            ("FERRIS_WORKER_CACHE_MAX_GB", "500"),
            ("FERRIS_MAX_CONCURRENT", "64"),
            ("FERRIS_WORKDIR", "/contaminated"),
            ("FERRIS_DRAIN_TIMEOUT_SECS", "120"),
            ("FERRIS_KEEP_EXECROOT", "1"),
            ("FERRIS_KEEPALIVE_INTERVAL_SECS", "999"),
            ("FERRIS_MAX_RECONNECT_ATTEMPTS", "1"),
        ]);

        let sandbox = WorkerSandbox::Bwrap(PathBuf::from("/usr/bin/bwrap"));
        let cfg = ResilientWorkerConfig::local(LocalWorkerOptions {
            worker_id: "local-dev".to_string(),
            grpc_port: 19094,
            workdir: PathBuf::from("/tmp/ferris-local/worker"),
            max_concurrent: 2,
            cache_max_gb: 2,
            network_mode: WorkerNetworkMode::Off,
            sandbox: sandbox.clone(),
        });

        assert_eq!(cfg.worker_id, "local-dev");
        assert_eq!(cfg.server_endpoint, "http://127.0.0.1:19094");
        assert_eq!(cfg.cas_endpoint, "http://127.0.0.1:19094");
        assert_eq!(cfg.worker_type, "default");
        assert_eq!(cfg.max_concurrent, 2);
        assert_eq!(cfg.workdir, "/tmp/ferris-local/worker");
        assert!(!cfg.auth.is_authenticated());
        assert_eq!(cfg.cache_max_gb, 2);
        assert_eq!(cfg.network_mode, WorkerNetworkMode::Off);
        assert_eq!(cfg.sandbox, Some(sandbox));
        assert_eq!(cfg.cgroups, cgroup::Mode::Off);
        assert_eq!(cfg.cgroup_reserve_bytes, 0);
        assert_eq!(cfg.memory_mb, None);
        assert!(!cfg.keep_execroot);
        assert!(!cfg.reconnect_on_shutdown);
        assert!(cfg.drain_timeout <= Duration::from_secs(3));
        assert_eq!(cfg.connection_config.keepalive_interval_secs, 20);
        assert_eq!(cfg.connection_config.max_reconnect_attempts, 20);
        assert!(cfg.labels.contains(&"cgroups=off".to_string()));
        assert!(!cfg.labels.iter().any(|l| l.contains("contaminated")));
    }

    #[test]
    fn classify_bwrap_failure_distinguishes_apparmor_and_userns_from_other_errors() {
        for sample in [
            "/usr/bin/bwrap cannot sandbox an action (network isolated: false): bwrap: setting up uid map: Permission denied",
            "bwrap: setting up gid map: Operation not permitted",
            "bwrap: Creating new namespace failed: Permission denied",
            "bwrap: Creating new namespace failed: Operation not permitted",
            "bwrap: Creating new namespace failed: No space left on device",
            "blocked by AppArmor policy",
            "unprivileged user namespaces disabled",
        ] {
            let classified = classify_bwrap_failure(sample);
            assert!(
                matches!(classified, LocalSandboxFailure::UserNamespacesRestricted { .. }),
                "expected UserNamespacesRestricted for {sample:?}, got {classified:?}"
            );
            assert!(classified.to_string().contains("AppArmor"));
        }

        let other = classify_bwrap_failure("bwrap: Can't find source path /nonexistent");
        assert_eq!(
            other,
            LocalSandboxFailure::ProbeFailed {
                backend: "bwrap",
                detail: "bwrap: Can't find source path /nonexistent".to_string(),
            }
        );
    }

    #[test]
    fn resolve_linux_bwrap_reports_missing_path_or_override() {
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve_linux_bwrap(None, Some(empty.path().as_os_str())),
            Err(LocalSandboxFailure::MissingBwrap { configured: None })
        );
        assert_eq!(
            resolve_linux_bwrap(None, None),
            Err(LocalSandboxFailure::MissingBwrap { configured: None })
        );

        let missing_override = empty.path().join("no-such-bwrap");
        assert_eq!(
            resolve_linux_bwrap(Some(&missing_override), None),
            Err(LocalSandboxFailure::MissingBwrap {
                configured: Some(missing_override.clone()),
            })
        );

        let fake_bwrap = empty.path().join("bwrap");
        std::fs::write(&fake_bwrap, "#!/bin/sh\n").unwrap();
        let expected = fake_bwrap.canonicalize().unwrap();
        assert_eq!(
            resolve_linux_bwrap(None, Some(empty.path().as_os_str())),
            Ok(expected.clone())
        );
        assert_eq!(resolve_linux_bwrap(Some(&fake_bwrap), None), Ok(expected));
    }

    #[test]
    fn production_sandbox_env_is_fail_closed_when_bwrap_is_missing() {
        assert_eq!(parse_sandbox_env(None, None).unwrap(), None);
        assert_eq!(parse_sandbox_env(Some("off"), None).unwrap(), None);
        assert!(parse_sandbox_env(Some("bwrap"), None).is_err());
        assert_eq!(
            parse_sandbox_env(Some("bwrap"), Some(PathBuf::from("/usr/bin/bwrap"))).unwrap(),
            Some(WorkerSandbox::Bwrap(PathBuf::from("/usr/bin/bwrap")))
        );
        assert!(parse_sandbox_env(Some("seatbelt"), None).is_err());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn probe_local_sandbox_succeeds_with_seatbelt_on_macos() {
        let workdir = tempfile::tempdir().unwrap();
        let sandbox = probe_local_sandbox(workdir.path(), WorkerNetworkMode::Off, None)
            .await
            .unwrap();
        assert_eq!(
            sandbox,
            WorkerSandbox::Seatbelt(PathBuf::from(process::DEFAULT_SANDBOX_EXEC))
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn probe_local_sandbox_reports_missing_override_and_apparmor_block_on_linux() {
        use std::os::unix::fs::PermissionsExt as _;

        let workdir = tempfile::tempdir().unwrap();
        let missing = workdir.path().join("missing-bwrap");
        let err = probe_local_sandbox(workdir.path(), WorkerNetworkMode::Off, Some(&missing))
            .await
            .unwrap_err();
        assert_eq!(
            err,
            LocalSandboxFailure::MissingBwrap {
                configured: Some(missing),
            }
        );

        let fake_bwrap = workdir.path().join("fake-bwrap");
        std::fs::write(
            &fake_bwrap,
            "#!/bin/sh\necho 'bwrap: setting up uid map: Permission denied' >&2\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_bwrap, std::fs::Permissions::from_mode(0o755)).unwrap();
        let blocked =
            probe_local_sandbox(workdir.path(), WorkerNetworkMode::Off, Some(&fake_bwrap))
                .await
                .unwrap_err();
        assert!(
            matches!(
                blocked,
                LocalSandboxFailure::UserNamespacesRestricted { .. }
            ),
            "expected UserNamespacesRestricted, got {blocked:?}"
        );
        assert!(!workdir.path().join("sandbox-check").exists());
    }
}
