//! Local single-user FerrisBuild lifecycle (`start`, `stop`, `status`, `ui`,
//! `env`), state directory management, and PID-safe `flock` daemon handling.

use std::fs::{self, File, OpenOptions};
use std::io::{Read as _, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context as _};
use ferris_worker::{
    probe_local_sandbox, seed_fastrand_from_worker_id, LocalWorkerOptions, ResilientRbeWorker,
    ResilientWorkerConfig, WorkerNetworkMode, LOCAL_DRAIN_TIMEOUT,
};
use include_dir::Dir;
use serde::{Deserialize, Serialize};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::{EnvFilter, FmtSubscriber};

use rbe_server::server::{
    BoundAddrs, RbeServer, RbeServerConfig, LOCAL_CAS_MAX_SIZE_GB, LOCAL_GRPC_PORT, LOCAL_HTTP_PORT,
};

const LOCK_FILE: &str = "server.lock";
const PID_FILE: &str = "server.pid";
const STATE_FILE: &str = "state.json";
const LOG_FILE: &str = "server.log";
const DATA_DIR: &str = "data";
const WORKER_DIR: &str = "worker";
const LOCAL_WORKER_ID: &str = "local";
const DEFAULT_LOCAL_WORKER_CACHE_GB: u64 = 2;

const BAZELRC_BEGIN_MARKER: &str = "# >>> ferris local >>>";
const BAZELRC_END_MARKER: &str = "# <<< ferris local <<<";

const START_READY_TIMEOUT: Duration = Duration::from_secs(15);
const WORKER_REGISTER_TIMEOUT: Duration = Duration::from_secs(10);
const WORKER_SHUTDOWN_GRACE: Duration = Duration::from_secs(3);
const STOP_GRACE_TIMEOUT: Duration = Duration::from_secs(10);
const STOP_KILL_TIMEOUT: Duration = Duration::from_secs(2);
const POLL_INTERVAL: Duration = Duration::from_millis(25);
const HTTP_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const HTTP_PROBE_MAX_BYTES: usize = 1024 * 1024;
const LOG_TAIL_LINES: usize = 20;
const MAX_SYMLINK_DEPTH: usize = 40;

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

const START_USAGE: &str = "USAGE:
  ferris start [OPTIONS]

OPTIONS:
  --port <PORT>          Loopback gRPC port (default $FERRIS_LOCAL_PORT or 9094)
  --http-port <PORT>     Loopback HTTP/UI port (default $FERRIS_LOCAL_HTTP_PORT or 8088)
  --cache-gb <GIB>       Local CAS disk cap in GiB (default $FERRIS_LOCAL_CACHE_GB or 4)
  --dir <PATH>           State directory (default $FERRIS_LOCAL_DIR or ~/.ferris/local)
  --worker               Enable the embedded native local execution worker (default $FERRIS_LOCAL_WORKER or false)
  --worker-slots <N>     Concurrent action slots for the local worker (default $FERRIS_LOCAL_WORKER_SLOTS or min(cpus, 4))
  --foreground           Run the server in the foreground instead of daemonizing
  -h, --help             Print this help message";

const STOP_USAGE: &str = "USAGE:
  ferris stop [OPTIONS]

OPTIONS:
  --purge                Delete the local state and cache directory after stopping
  --dir <PATH>           State directory (default $FERRIS_LOCAL_DIR or ~/.ferris/local)
  -h, --help             Print this help message";

const STATUS_USAGE: &str = "USAGE:
  ferris status [OPTIONS]

OPTIONS:
  --json                 Print status as JSON
  --dir <PATH>           State directory (default $FERRIS_LOCAL_DIR or ~/.ferris/local)
  -h, --help             Print this help message";

const UI_USAGE: &str = "USAGE:
  ferris ui [OPTIONS]

OPTIONS:
  --dir <PATH>           State directory (default $FERRIS_LOCAL_DIR or ~/.ferris/local)
  -h, --help             Print this help message";

const ENV_USAGE: &str = "USAGE:
  ferris env [OPTIONS]

OPTIONS:
  --write [PATH]         Insert/update the block in PATH (default ~/.bazelrc)
  --config <NAME>        Config prefix (default ferris; writes <NAME>, <NAME>-bes and <NAME>-rbe)
  --dir <PATH>           State directory to read active ports from
  -h, --help             Print this help message";

/// Metadata persisted atomically in `<state_dir>/state.json` once the local
/// server has bound its loopback listeners (and its embedded worker has
/// registered, when enabled).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalState {
    pub pid: u32,
    pub port: u16,
    pub http_port: u16,
    pub cache_gb: u64,
    pub data_dir: String,
    pub started_at: String,
    #[serde(default)]
    pub worker_requested: bool,
    #[serde(default)]
    pub worker_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_slots: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_cache_gb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_network: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_note: Option<String>,
}

/// JSON payload printed by `ferris status --json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StatusReport {
    pub running: bool,
    pub ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grpc_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ui_url: Option<String>,
    pub dir: String,
    pub data_dir: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_gb: Option<u64>,
    pub disk_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    pub worker_requested: bool,
    pub worker_enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_slots: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_cache_gb: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_network: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_note: Option<String>,
}

/// Parsed CLI arguments for `ferris start` before merging `FERRIS_LOCAL_*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartArgs {
    pub port: Option<u16>,
    pub http_port: Option<u16>,
    pub cache_gb: Option<u64>,
    pub dir: Option<PathBuf>,
    pub worker: bool,
    pub worker_slots: Option<usize>,
    pub foreground: bool,
    pub help: bool,
}

/// Fully resolved configuration for `ferris start` using strict precedence
/// `CLI flag > FERRIS_LOCAL_* > default`, tracking which knobs were set
/// explicitly so `spawn_daemon` can reject mismatches on a running daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedStartConfig {
    pub port: u16,
    pub port_explicit: bool,
    pub http_port: u16,
    pub http_port_explicit: bool,
    pub cache_gb: u64,
    pub cache_gb_explicit: bool,
    pub dir: PathBuf,
    pub foreground: bool,
    pub worker: bool,
    pub worker_explicit: bool,
    pub worker_slots: usize,
    pub worker_slots_explicit: bool,
    pub worker_cache_gb: u64,
    pub worker_cache_gb_explicit: bool,
    pub worker_network: WorkerNetworkMode,
    pub worker_network_explicit: bool,
    pub worker_bwrap: Option<PathBuf>,
}

/// Parsed arguments for `ferris stop`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopArgs {
    pub purge: bool,
    pub dir: Option<PathBuf>,
    pub help: bool,
}

/// Parsed arguments for `ferris status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusArgs {
    pub json: bool,
    pub dir: Option<PathBuf>,
    pub help: bool,
}

/// Parsed arguments for `ferris ui`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UiArgs {
    pub dir: Option<PathBuf>,
    pub help: bool,
}

/// Parsed arguments for `ferris env`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvArgs {
    pub write: Option<Option<PathBuf>>,
    pub config: String,
    pub dir: Option<PathBuf>,
    pub help: bool,
}

fn next_value(flag: &str, iter: &mut std::slice::Iter<'_, String>) -> anyhow::Result<String> {
    iter.next()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("{flag} requires a value"))
}

fn parse_u16(flag: &str, raw: &str) -> anyhow::Result<u16> {
    raw.parse::<u16>()
        .with_context(|| format!("{flag} expects a valid port number, got {raw:?}"))
}

fn parse_u64(flag: &str, raw: &str) -> anyhow::Result<u64> {
    raw.parse::<u64>()
        .with_context(|| format!("{flag} expects a non-negative integer, got {raw:?}"))
}

fn parse_usize(flag: &str, raw: &str) -> anyhow::Result<usize> {
    raw.parse::<usize>()
        .with_context(|| format!("{flag} expects a positive integer, got {raw:?}"))
}

fn parse_bool_env(name: &str, raw: &str) -> anyhow::Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => bail!("{name} must be true/false (or 1/0), got {other:?}"),
    }
}

fn parse_worker_network_env(raw: &str) -> anyhow::Result<WorkerNetworkMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "off" => Ok(WorkerNetworkMode::Off),
        "on" => Ok(WorkerNetworkMode::On),
        "never" => Ok(WorkerNetworkMode::Never),
        other => bail!("FERRIS_LOCAL_WORKER_NETWORK must be off, on, or never, got {other:?}"),
    }
}

fn default_worker_slots() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(2)
        .clamp(1, 4)
}

/// Parses CLI flags for `ferris start`.
pub fn parse_start_args(args: &[String]) -> anyhow::Result<StartArgs> {
    let mut parsed = StartArgs {
        port: None,
        http_port: None,
        cache_gb: None,
        dir: None,
        worker: false,
        worker_slots: None,
        foreground: false,
        help: false,
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                parsed.help = true;
                return Ok(parsed);
            }
            "--port" => {
                parsed.port = Some(parse_u16("--port", &next_value("--port", &mut iter)?)?);
            }
            other if other.starts_with("--port=") => {
                parsed.port = Some(parse_u16("--port", &other["--port=".len()..])?);
            }
            "--http-port" => {
                parsed.http_port = Some(parse_u16(
                    "--http-port",
                    &next_value("--http-port", &mut iter)?,
                )?);
            }
            other if other.starts_with("--http-port=") => {
                parsed.http_port = Some(parse_u16("--http-port", &other["--http-port=".len()..])?);
            }
            "--cache-gb" => {
                parsed.cache_gb = Some(parse_u64(
                    "--cache-gb",
                    &next_value("--cache-gb", &mut iter)?,
                )?);
            }
            other if other.starts_with("--cache-gb=") => {
                parsed.cache_gb = Some(parse_u64("--cache-gb", &other["--cache-gb=".len()..])?);
            }
            "--dir" => {
                parsed.dir = Some(PathBuf::from(next_value("--dir", &mut iter)?));
            }
            other if other.starts_with("--dir=") => {
                parsed.dir = Some(PathBuf::from(&other["--dir=".len()..]));
            }
            "--worker" => parsed.worker = true,
            "--worker-slots" => {
                parsed.worker_slots = Some(parse_usize(
                    "--worker-slots",
                    &next_value("--worker-slots", &mut iter)?,
                )?);
            }
            other if other.starts_with("--worker-slots=") => {
                parsed.worker_slots = Some(parse_usize(
                    "--worker-slots",
                    &other["--worker-slots=".len()..],
                )?);
            }
            "--foreground" => parsed.foreground = true,
            other => bail!(
                "unknown start option {other:?}; usage: ferris start [--port 9094] [--http-port 8088] [--cache-gb 4] [--dir PATH] [--worker] [--worker-slots N] [--foreground]"
            ),
        }
    }
    Ok(parsed)
}

/// Resolves `StartArgs` against `FERRIS_LOCAL_*` environment variables and
/// defaults (`flag > FERRIS_LOCAL_* > default`).
pub fn resolve_start_config(
    args: &StartArgs,
    env_get: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<ResolvedStartConfig> {
    let non_empty_env = |name: &str| {
        env_get(name)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };

    let (port, port_explicit) = match args.port {
        Some(v) => (v, true),
        None => match non_empty_env("FERRIS_LOCAL_PORT") {
            Some(raw) => (parse_u16("FERRIS_LOCAL_PORT", &raw)?, true),
            None => (LOCAL_GRPC_PORT, false),
        },
    };
    let (http_port, http_port_explicit) = match args.http_port {
        Some(v) => (v, true),
        None => match non_empty_env("FERRIS_LOCAL_HTTP_PORT") {
            Some(raw) => (parse_u16("FERRIS_LOCAL_HTTP_PORT", &raw)?, true),
            None => (LOCAL_HTTP_PORT, false),
        },
    };
    let (cache_gb, cache_gb_explicit) = match args.cache_gb {
        Some(v) => (v, true),
        None => match non_empty_env("FERRIS_LOCAL_CACHE_GB") {
            Some(raw) => (parse_u64("FERRIS_LOCAL_CACHE_GB", &raw)?, true),
            None => (LOCAL_CAS_MAX_SIZE_GB, false),
        },
    };
    let dir = match &args.dir {
        Some(path) => path.clone(),
        None => match non_empty_env("FERRIS_LOCAL_DIR") {
            Some(raw) => PathBuf::from(raw),
            None => ferris_cli::store::ferris_dir().join("local"),
        },
    };
    let (worker, worker_explicit) = if args.worker {
        (true, true)
    } else if let Some(raw) = non_empty_env("FERRIS_LOCAL_WORKER") {
        (parse_bool_env("FERRIS_LOCAL_WORKER", &raw)?, true)
    } else {
        (false, false)
    };
    let (worker_slots, worker_slots_explicit) = match args.worker_slots {
        Some(v) => (v, true),
        None => match non_empty_env("FERRIS_LOCAL_WORKER_SLOTS") {
            Some(raw) => (parse_usize("FERRIS_LOCAL_WORKER_SLOTS", &raw)?, true),
            None => (default_worker_slots(), false),
        },
    };
    let (worker_cache_gb, worker_cache_gb_explicit) =
        match non_empty_env("FERRIS_LOCAL_WORKER_CACHE_GB") {
            Some(raw) => (parse_u64("FERRIS_LOCAL_WORKER_CACHE_GB", &raw)?, true),
            None => (DEFAULT_LOCAL_WORKER_CACHE_GB, false),
        };
    let (worker_network, worker_network_explicit) =
        match non_empty_env("FERRIS_LOCAL_WORKER_NETWORK") {
            Some(raw) => (parse_worker_network_env(&raw)?, true),
            None => (WorkerNetworkMode::Off, false),
        };
    let worker_bwrap = non_empty_env("FERRIS_LOCAL_WORKER_BWRAP").map(PathBuf::from);

    if port != 0 && port == http_port {
        bail!("--port ({port}) and --http-port ({http_port}) must be different");
    }
    if cache_gb == 0 {
        bail!("--cache-gb must be greater than zero");
    }
    if worker_slots == 0 {
        bail!("--worker-slots must be greater than zero");
    }
    if worker_cache_gb == 0 {
        bail!("FERRIS_LOCAL_WORKER_CACHE_GB must be greater than zero");
    }

    Ok(ResolvedStartConfig {
        port,
        port_explicit,
        http_port,
        http_port_explicit,
        cache_gb,
        cache_gb_explicit,
        dir,
        foreground: args.foreground,
        worker,
        worker_explicit,
        worker_slots,
        worker_slots_explicit,
        worker_cache_gb,
        worker_cache_gb_explicit,
        worker_network,
        worker_network_explicit,
        worker_bwrap,
    })
}

/// Parses arguments for `ferris stop`.
pub fn parse_stop_args(args: &[String]) -> anyhow::Result<StopArgs> {
    let mut parsed = StopArgs {
        purge: false,
        dir: None,
        help: false,
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                parsed.help = true;
                return Ok(parsed);
            }
            "--purge" => parsed.purge = true,
            "--dir" => parsed.dir = Some(PathBuf::from(next_value("--dir", &mut iter)?)),
            other if other.starts_with("--dir=") => {
                parsed.dir = Some(PathBuf::from(&other["--dir=".len()..]));
            }
            other => {
                bail!("unknown stop option {other:?}; usage: ferris stop [--purge] [--dir PATH]")
            }
        }
    }
    Ok(parsed)
}

/// Parses arguments for `ferris status`.
pub fn parse_status_args(args: &[String]) -> anyhow::Result<StatusArgs> {
    let mut parsed = StatusArgs {
        json: false,
        dir: None,
        help: false,
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                parsed.help = true;
                return Ok(parsed);
            }
            "--json" => parsed.json = true,
            "--dir" => parsed.dir = Some(PathBuf::from(next_value("--dir", &mut iter)?)),
            other if other.starts_with("--dir=") => {
                parsed.dir = Some(PathBuf::from(&other["--dir=".len()..]));
            }
            other => {
                bail!("unknown status option {other:?}; usage: ferris status [--json] [--dir PATH]")
            }
        }
    }
    Ok(parsed)
}

/// Parses arguments for `ferris ui`.
pub fn parse_ui_args(args: &[String]) -> anyhow::Result<UiArgs> {
    let mut parsed = UiArgs {
        dir: None,
        help: false,
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                parsed.help = true;
                return Ok(parsed);
            }
            "--dir" => parsed.dir = Some(PathBuf::from(next_value("--dir", &mut iter)?)),
            other if other.starts_with("--dir=") => {
                parsed.dir = Some(PathBuf::from(&other["--dir=".len()..]));
            }
            other => bail!("unknown ui option {other:?}; usage: ferris ui [--dir PATH]"),
        }
    }
    Ok(parsed)
}

fn is_valid_config_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

/// Parses arguments for `ferris env`.
pub fn parse_env_args(args: &[String]) -> anyhow::Result<EnvArgs> {
    let mut parsed = EnvArgs {
        write: None,
        config: "ferris".to_string(),
        dir: None,
        help: false,
    };
    let mut idx = 0;
    while idx < args.len() {
        let arg = &args[idx];
        match arg.as_str() {
            "--help" | "-h" => {
                parsed.help = true;
                return Ok(parsed);
            }
            "--write" => {
                if let Some(next) = args.get(idx + 1).filter(|val| !val.starts_with('-')) {
                    parsed.write = Some(Some(PathBuf::from(next)));
                    idx += 2;
                } else {
                    parsed.write = Some(None);
                    idx += 1;
                }
            }
            other if other.starts_with("--write=") => {
                let value = &other["--write=".len()..];
                if value.is_empty() {
                    bail!("--write= requires a non-empty path");
                }
                parsed.write = Some(Some(PathBuf::from(value)));
                idx += 1;
            }
            "--config" => {
                let value = args
                    .get(idx + 1)
                    .ok_or_else(|| anyhow::anyhow!("--config requires a value"))?;
                parsed.config = value.clone();
                idx += 2;
            }
            other if other.starts_with("--config=") => {
                parsed.config = other["--config=".len()..].to_string();
                idx += 1;
            }
            "--dir" => {
                let value = args
                    .get(idx + 1)
                    .ok_or_else(|| anyhow::anyhow!("--dir requires a value"))?;
                parsed.dir = Some(PathBuf::from(value));
                idx += 2;
            }
            other if other.starts_with("--dir=") => {
                parsed.dir = Some(PathBuf::from(&other["--dir=".len()..]));
                idx += 1;
            }
            other => bail!(
                "unknown env option {other:?}; usage: ferris env [--write [PATH]] [--config ferris] [--dir PATH]"
            ),
        }
    }
    if !is_valid_config_name(&parsed.config) {
        bail!(
            "invalid --config name {:?}: use ASCII letters, digits, '-' or '_'",
            parsed.config
        );
    }
    Ok(parsed)
}

fn home_dir() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Resolves the local state directory: `--dir`, then `$FERRIS_LOCAL_DIR`, then
/// `$HOME/.ferris/local`.
pub fn resolve_state_dir(explicit: Option<&Path>) -> PathBuf {
    if let Some(dir) = explicit {
        return dir.to_path_buf();
    }
    if let Some(from_env) = std::env::var_os("FERRIS_LOCAL_DIR").filter(|v| !v.is_empty()) {
        return PathBuf::from(from_env);
    }
    ferris_cli::store::ferris_dir().join("local")
}

fn default_bazelrc_path() -> PathBuf {
    home_dir().join(".bazelrc")
}

fn lock_path(dir: &Path) -> PathBuf {
    dir.join(LOCK_FILE)
}

fn pid_path(dir: &Path) -> PathBuf {
    dir.join(PID_FILE)
}

fn state_path(dir: &Path) -> PathBuf {
    dir.join(STATE_FILE)
}

fn log_path(dir: &Path) -> PathBuf {
    dir.join(LOG_FILE)
}

fn data_path(dir: &Path) -> PathBuf {
    dir.join(DATA_DIR)
}

fn worker_path(dir: &Path) -> PathBuf {
    dir.join(WORKER_DIR)
}

#[cfg(unix)]
fn try_lock_exclusive(path: &Path) -> anyhow::Result<Option<File>> {
    use std::os::fd::AsRawFd as _;

    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)
        .with_context(|| format!("opening lock file {}", path.display()))?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        return Ok(Some(file));
    }
    let err = std::io::Error::last_os_error();
    if err.kind() == std::io::ErrorKind::WouldBlock
        || err.raw_os_error() == Some(libc::EWOULDBLOCK)
        || err.raw_os_error() == Some(libc::EAGAIN)
    {
        return Ok(None);
    }
    Err(err).with_context(|| format!("locking {}", path.display()))
}

#[cfg(not(unix))]
fn try_lock_exclusive(path: &Path) -> anyhow::Result<Option<File>> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)
        .with_context(|| format!("opening lock file {}", path.display()))?;
    Ok(Some(file))
}

#[cfg(unix)]
fn send_signal(pid: u32, signal: libc::c_int) -> std::io::Result<()> {
    let raw_pid = i32::try_from(pid).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "PID out of i32 range")
    })?;
    if raw_pid <= 1 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "refusing to signal PID <= 1",
        ));
    }
    let rc = unsafe { libc::kill(raw_pid, signal) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn resolve_write_target(path: &Path) -> anyhow::Result<PathBuf> {
    let mut current = path.to_path_buf();
    for _ in 0..MAX_SYMLINK_DEPTH {
        let meta = match fs::symlink_metadata(&current) {
            Ok(meta) => meta,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(current),
            Err(err) => {
                return Err(err).with_context(|| format!("inspecting {}", current.display()));
            }
        };
        if !meta.file_type().is_symlink() {
            return Ok(current);
        }
        let target = fs::read_link(&current)
            .with_context(|| format!("reading symlink {}", current.display()))?;
        current = if target.is_absolute() {
            target
        } else {
            let parent = current
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            parent.join(target)
        };
    }
    bail!(
        "too many levels of symbolic links while resolving {}",
        path.display()
    )
}

#[cfg(unix)]
fn create_temp_file(tmp: &Path, restricted: bool) -> anyhow::Result<File> {
    use std::os::unix::fs::OpenOptionsExt as _;

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    if restricted {
        opts.mode(0o600);
    }
    opts.open(tmp)
        .with_context(|| format!("creating {}", tmp.display()))
}

#[cfg(not(unix))]
fn create_temp_file(tmp: &Path, _restricted: bool) -> anyhow::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(tmp)
        .with_context(|| format!("creating {}", tmp.display()))
}

fn write_file_atomic(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    let existing_perms = fs::metadata(path).ok().map(|m| m.permissions());
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("ferris");
    let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.tmp.{}.{seq}", std::process::id()));
    let write_result = (|| -> anyhow::Result<()> {
        let mut file = create_temp_file(&tmp, existing_perms.is_some())?;
        file.write_all(contents)
            .with_context(|| format!("writing {}", tmp.display()))?;
        file.sync_all()
            .with_context(|| format!("syncing {}", tmp.display()))?;
        if let Some(perms) = existing_perms {
            file.set_permissions(perms)
                .with_context(|| format!("setting permissions on {}", tmp.display()))?;
        }
        drop(file);
        fs::rename(&tmp, path)
            .with_context(|| format!("renaming {} to {}", tmp.display(), path.display()))?;
        Ok(())
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    write_result
}

fn write_state(dir: &Path, state: &LocalState) -> anyhow::Result<()> {
    let pid_text = format!("{}\n", state.pid);
    write_file_atomic(&pid_path(dir), pid_text.as_bytes())?;
    let json = serde_json::to_vec_pretty(state).context("serializing local state")?;
    write_file_atomic(&state_path(dir), &json)?;
    Ok(())
}

fn read_state(dir: &Path) -> Option<LocalState> {
    let bytes = fs::read(state_path(dir)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn read_pid_file(dir: &Path) -> Option<u32> {
    fs::read_to_string(pid_path(dir))
        .ok()
        .and_then(|raw| raw.trim().parse::<u32>().ok())
}

fn cleanup_runtime_files(dir: &Path) {
    let _ = fs::remove_file(pid_path(dir));
    let _ = fs::remove_file(state_path(dir));
}

fn probe_http_ok(port: u16, path: &str) -> bool {
    probe_http_body(port, path).is_some()
}

fn probe_http_body(port: u16, path: &str) -> Option<Vec<u8>> {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let mut stream = TcpStream::connect_timeout(&addr, HTTP_PROBE_TIMEOUT).ok()?;
    let _ = stream.set_read_timeout(Some(HTTP_PROBE_TIMEOUT));
    let _ = stream.set_write_timeout(Some(HTTP_PROBE_TIMEOUT));
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut raw = Vec::new();
    let mut limited = stream.take(HTTP_PROBE_MAX_BYTES as u64);
    limited.read_to_end(&mut raw).ok()?;
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = String::from_utf8_lossy(&raw[..split]);
    if !(head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200")) {
        return None;
    }
    Some(raw[split + 4..].to_vec())
}

fn probe_worker_registered(http_port: u16, worker_id: &str) -> bool {
    let Some(body) = probe_http_body(http_port, "/api/workers") else {
        return false;
    };
    let Ok(workers) = serde_json::from_slice::<serde_json::Value>(&body) else {
        return false;
    };
    workers.as_array().is_some_and(|list| {
        list.iter()
            .any(|w| w["worker_id"].as_str() == Some(worker_id))
    })
}

fn tail_lines(path: &Path, max_lines: usize) -> String {
    let Ok(text) = fs::read_to_string(path) else {
        return String::new();
    };
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.len().saturating_sub(max_lines);
    lines[start..].join("\n")
}

fn dir_size_bytes(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0_u64;
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            total = total.saturating_add(dir_size_bytes(&entry.path()));
        } else if meta.is_file() {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

fn ensure_safe_purge_dir(dir: &Path) -> anyhow::Result<()> {
    let canonical = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    if canonical.parent().is_none() {
        bail!("refusing to purge filesystem root {}", canonical.display());
    }
    let home = fs::canonicalize(home_dir()).unwrap_or_else(|_| home_dir());
    if home.starts_with(&canonical) {
        bail!(
            "refusing to purge {} (home directory or ancestor of {})",
            canonical.display(),
            home.display()
        );
    }
    let ferris_root = ferris_cli::store::ferris_dir();
    let ferris_root = fs::canonicalize(&ferris_root).unwrap_or(ferris_root);
    if ferris_root.starts_with(&canonical) {
        bail!(
            "refusing to purge {} (contains login credentials); point --dir at a local state subdirectory",
            canonical.display()
        );
    }
    Ok(())
}

fn write_pid_file(dir: &Path, pid: u32) -> anyhow::Result<()> {
    write_file_atomic(&pid_path(dir), format!("{pid}\n").as_bytes())
}

fn claim_foreground_lock(dir: &Path) -> anyhow::Result<File> {
    let lock = try_lock_exclusive(&lock_path(dir))?;
    let Some(lock_guard) = lock else {
        bail!("FerrisBuild is already running in {}", dir.display());
    };
    let _ = fs::remove_file(state_path(dir));
    write_pid_file(dir, std::process::id())?;
    Ok(lock_guard)
}

/// Runs `ferris start` either in `--foreground` or as a detached daemon.
pub fn cmd_start(args: &[String], ui_assets: &'static Dir<'static>) -> anyhow::Result<()> {
    let parsed = parse_start_args(args)?;
    if parsed.help {
        println!("{START_USAGE}");
        return Ok(());
    }
    let resolved = resolve_start_config(&parsed, |key| std::env::var(key).ok())?;
    if resolved.foreground {
        run_foreground(&resolved, ui_assets)
    } else {
        spawn_daemon(&resolved)
    }
}

fn check_existing_daemon_conflict(
    state: &LocalState,
    opts: &ResolvedStartConfig,
) -> anyhow::Result<()> {
    if (opts.port_explicit && opts.port != 0 && opts.port != state.port)
        || (opts.http_port_explicit && opts.http_port != 0 && opts.http_port != state.http_port)
    {
        bail!(
            "FerrisBuild is already running on gRPC 127.0.0.1:{} / HTTP 127.0.0.1:{} (pid {}); run 'ferris stop' first to change ports",
            state.port,
            state.http_port,
            state.pid
        );
    }
    if opts.cache_gb_explicit && opts.cache_gb != state.cache_gb {
        bail!(
            "FerrisBuild is already running with cache cap {} GiB (pid {}); run 'ferris stop' first to change --cache-gb",
            state.cache_gb,
            state.pid
        );
    }
    if opts.worker_explicit && opts.worker != state.worker_requested {
        let current = if state.worker_requested {
            "with local worker"
        } else {
            "without local worker"
        };
        let requested = if opts.worker {
            "with local worker"
        } else {
            "without local worker"
        };
        bail!(
            "FerrisBuild is already running {current} (pid {}); run 'ferris stop' first to start {requested}",
            state.pid
        );
    }
    if !state.worker_requested && opts.worker_slots_explicit {
        bail!(
            "FerrisBuild is already running without local worker (pid {}); run 'ferris stop' first to configure --worker-slots",
            state.pid
        );
    }
    if state.worker_requested {
        if opts.worker_slots_explicit && state.worker_slots != Some(opts.worker_slots) {
            bail!(
                "FerrisBuild is already running with {} worker slots (pid {}); run 'ferris stop' first to change --worker-slots",
                state.worker_slots.unwrap_or(0),
                state.pid
            );
        }
        if opts.worker_cache_gb_explicit && state.worker_cache_gb != Some(opts.worker_cache_gb) {
            bail!(
                "FerrisBuild is already running with worker cache {} GiB (pid {}); run 'ferris stop' first to change FERRIS_LOCAL_WORKER_CACHE_GB",
                state.worker_cache_gb.unwrap_or(0),
                state.pid
            );
        }
        if opts.worker_network_explicit
            && state.worker_network.as_deref() != Some(opts.worker_network.as_str())
        {
            bail!(
                "FerrisBuild is already running with worker network {:?} (pid {}); run 'ferris stop' first to change FERRIS_LOCAL_WORKER_NETWORK",
                state.worker_network.as_deref().unwrap_or("off"),
                state.pid
            );
        }
    }
    Ok(())
}

fn run_foreground(
    opts: &ResolvedStartConfig,
    ui_assets: &'static Dir<'static>,
) -> anyhow::Result<()> {
    let dir = &opts.dir;
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let data = data_path(dir);
    fs::create_dir_all(&data).with_context(|| format!("creating {}", data.display()))?;

    let _lock_guard = claim_foreground_lock(dir)?;

    rbe_core::types::init_global_base_instant();
    let subscriber = FmtSubscriber::builder()
        .with_env_filter(
            EnvFilter::builder()
                .with_default_directive(LevelFilter::INFO.into())
                .from_env_lossy(),
        )
        .finish();
    let _ = tracing::subscriber::set_global_default(subscriber);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("creating tokio runtime")?;

    let worker_dir = worker_path(dir);
    let state_dir = dir.clone();
    let data_dir = data.to_string_lossy().to_string();
    let opts = opts.clone();

    let result = rt.block_on(async move {
        let (probed_sandbox, worker_note) = if opts.worker {
            fs::create_dir_all(&worker_dir)
                .with_context(|| format!("creating {}", worker_dir.display()))?;
            match probe_local_sandbox(
                &worker_dir,
                opts.worker_network,
                opts.worker_bwrap.as_deref(),
            )
            .await
            {
                Ok(sandbox) => (Some(sandbox), None),
                Err(failure) => {
                    let message = failure.to_string();
                    tracing::warn!(
                        "Local worker disabled, continuing with cache + BES only: {message}"
                    );
                    eprintln!("warning: local worker disabled ({message}); continuing with cache + BES only");
                    (None, Some(message))
                }
            }
        } else {
            (None, None)
        };

        let mut config = RbeServerConfig::local(
            data.to_string_lossy(),
            opts.port,
            opts.http_port,
            opts.cache_gb,
        );
        config.exec_enabled = probed_sandbox.is_some();
        config.ui_assets = Some(ui_assets);

        let server = RbeServer::new(config)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel::<BoundAddrs>();
        let (server_shutdown_tx, server_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let mut server_task = tokio::spawn(async move {
            server
                .run_with_shutdown(
                    async move {
                        let _ = server_shutdown_rx.await;
                    },
                    Some(bound_tx),
                )
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))
        });

        let shutdown = shutdown_signal();
        tokio::pin!(shutdown);

        let addrs = tokio::select! {
            bound = bound_rx => match bound {
                Ok(addrs) => addrs,
                Err(_) => {
                    return server_task
                        .await
                        .unwrap_or_else(|e| Err(anyhow::anyhow!("server task failed: {e}")));
                }
            },
            res = &mut server_task => {
                return res.unwrap_or_else(|e| Err(anyhow::anyhow!("server task failed: {e}")));
            }
            () = &mut shutdown => {
                let _ = server_shutdown_tx.send(());
                return server_task
                    .await
                    .unwrap_or_else(|e| Err(anyhow::anyhow!("server task failed: {e}")));
            }
        };

        let build_state = |worker_enabled: bool, worker_id: Option<String>, note: Option<String>| {
            LocalState {
                pid: std::process::id(),
                port: addrs.grpc.port(),
                http_port: addrs.http.port(),
                cache_gb: opts.cache_gb,
                data_dir: data_dir.clone(),
                started_at: chrono::Utc::now().to_rfc3339(),
                worker_requested: opts.worker,
                worker_enabled,
                worker_slots: opts.worker.then_some(opts.worker_slots),
                worker_cache_gb: opts.worker.then_some(opts.worker_cache_gb),
                worker_network: opts.worker.then(|| opts.worker_network.as_str().to_string()),
                worker_id,
                worker_note: note,
            }
        };

        if let Some(sandbox) = probed_sandbox {
            let worker_id = LOCAL_WORKER_ID.to_string();
            let worker_config = ResilientWorkerConfig::local(LocalWorkerOptions {
                worker_id: worker_id.clone(),
                grpc_port: addrs.grpc.port(),
                workdir: worker_dir,
                max_concurrent: opts.worker_slots,
                cache_max_gb: opts.worker_cache_gb,
                network_mode: opts.worker_network,
                sandbox,
            });
            seed_fastrand_from_worker_id(&worker_config.worker_id);
            let worker = match ResilientRbeWorker::new(worker_config, None, None).await {
                Ok(w) => Arc::new(w),
                Err(err) => {
                    let _ = server_shutdown_tx.send(());
                    let _ = server_task.await;
                    return Err(err.context("initializing embedded local worker"));
                }
            };
            let (worker_shutdown_tx, worker_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
            let mut worker_task = tokio::spawn(async move {
                worker
                    .run_with_shutdown(
                        async move {
                            let _ = worker_shutdown_rx.await;
                        },
                        Some(ready_tx),
                    )
                    .await
            });

            let registered = tokio::select! {
                res = tokio::time::timeout(WORKER_REGISTER_TIMEOUT, ready_rx) => match res {
                    Ok(Ok(())) => true,
                    Ok(Err(_)) => {
                        tracing::error!("Embedded local worker exited before registering");
                        false
                    }
                    Err(_) => {
                        tracing::error!(
                            "Embedded local worker did not register within {:?}",
                            WORKER_REGISTER_TIMEOUT
                        );
                        false
                    }
                },
                () = &mut shutdown => {
                    let _ = worker_shutdown_tx.send(());
                    let _ = tokio::time::timeout(
                        LOCAL_DRAIN_TIMEOUT + WORKER_SHUTDOWN_GRACE,
                        &mut worker_task,
                    )
                    .await;
                    let _ = server_shutdown_tx.send(());
                    return server_task
                        .await
                        .unwrap_or_else(|e| Err(anyhow::anyhow!("server task failed: {e}")));
                }
            };
            if !registered {
                let _ = worker_shutdown_tx.send(());
                let _ = tokio::time::timeout(
                    LOCAL_DRAIN_TIMEOUT + WORKER_SHUTDOWN_GRACE,
                    &mut worker_task,
                )
                .await;
                let _ = server_shutdown_tx.send(());
                let _ = server_task.await;
                bail!("embedded local worker failed to register with local server");
            }

            let state = build_state(true, Some(worker_id), None);
            if let Err(err) = write_state(&state_dir, &state) {
                tracing::error!("Failed to write local state file: {err:#}");
            }

            return tokio::select! {
                () = &mut shutdown => {
                    let _ = worker_shutdown_tx.send(());
                    let _ = tokio::time::timeout(
                        LOCAL_DRAIN_TIMEOUT + WORKER_SHUTDOWN_GRACE,
                        &mut worker_task,
                    )
                    .await;
                    let _ = server_shutdown_tx.send(());
                    server_task
                        .await
                        .unwrap_or_else(|e| Err(anyhow::anyhow!("server task failed: {e}")))
                }
                server_res = &mut server_task => {
                    let _ = worker_shutdown_tx.send(());
                    let _ = tokio::time::timeout(
                        LOCAL_DRAIN_TIMEOUT + WORKER_SHUTDOWN_GRACE,
                        &mut worker_task,
                    )
                    .await;
                    server_res.unwrap_or_else(|e| Err(anyhow::anyhow!("server task failed: {e}")))
                }
                worker_res = &mut worker_task => {
                    let _ = server_shutdown_tx.send(());
                    let _ = server_task.await;
                    match worker_res {
                        Ok(Ok(())) => Err(anyhow::anyhow!("embedded local worker stopped unexpectedly")),
                        Ok(Err(err)) => Err(err.context("embedded local worker failed")),
                        Err(err) => Err(anyhow::anyhow!("embedded local worker task failed: {err}")),
                    }
                }
            };
        }

        let state = build_state(false, None, worker_note);
        if let Err(err) = write_state(&state_dir, &state) {
            tracing::error!("Failed to write local state file: {err:#}");
        }

        tokio::select! {
            () = &mut shutdown => {
                let _ = server_shutdown_tx.send(());
                server_task
                    .await
                    .unwrap_or_else(|e| Err(anyhow::anyhow!("server task failed: {e}")))
            }
            server_res = &mut server_task => {
                server_res.unwrap_or_else(|e| Err(anyhow::anyhow!("server task failed: {e}")))
            }
        }
    });

    if let Err(err) = &result {
        tracing::error!("{err:#}");
    }
    rt.shutdown_background();
    cleanup_runtime_files(dir);
    result
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                sigterm.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

fn print_worker_status_line(state: &LocalState) {
    if state.worker_enabled {
        let id = state.worker_id.as_deref().unwrap_or(LOCAL_WORKER_ID);
        let slots = state.worker_slots.unwrap_or(1);
        let net = state.worker_network.as_deref().unwrap_or("off");
        println!("  Worker: enabled (id {id}, {slots} slots, network {net})");
    } else if state.worker_requested {
        let note = state
            .worker_note
            .as_deref()
            .unwrap_or("sandbox unavailable; continuing with cache + BES only");
        println!("  Worker: disabled ({note})");
    }
}

fn spawn_daemon(opts: &ResolvedStartConfig) -> anyhow::Result<()> {
    let dir = &opts.dir;
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;

    if let Some(lock_guard) = try_lock_exclusive(&lock_path(dir))? {
        cleanup_runtime_files(dir);
        drop(lock_guard);
    } else {
        let state = wait_for_existing_state(dir, Duration::from_secs(3))?;
        check_existing_daemon_conflict(&state, opts)?;
        let deadline = Instant::now() + Duration::from_secs(5);
        while !probe_http_ok(state.http_port, "/readyz") && Instant::now() < deadline {
            std::thread::sleep(POLL_INTERVAL);
        }
        println!("FerrisBuild is already running (pid {})", state.pid);
        println!("  gRPC: grpc://127.0.0.1:{}", state.port);
        println!("  UI:   http://127.0.0.1:{}/", state.http_port);
        print_worker_status_line(&state);
        return Ok(());
    }

    let exe = std::env::current_exe().context("locating ferris executable")?;
    let log_file_path = log_path(dir);
    let stdout_file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&log_file_path)
        .with_context(|| format!("opening {}", log_file_path.display()))?;
    let stderr_file = stdout_file
        .try_clone()
        .with_context(|| format!("cloning log handle {}", log_file_path.display()))?;

    let mut cmd = Command::new(&exe);
    cmd.args([
        "start",
        "--foreground",
        "--port",
        &opts.port.to_string(),
        "--http-port",
        &opts.http_port.to_string(),
        "--cache-gb",
        &opts.cache_gb.to_string(),
        "--dir",
        &dir.to_string_lossy(),
    ]);
    if opts.worker {
        cmd.args(["--worker", "--worker-slots", &opts.worker_slots.to_string()]);
    }
    cmd.env("FERRIS_LOCAL_PORT", opts.port.to_string())
        .env("FERRIS_LOCAL_HTTP_PORT", opts.http_port.to_string())
        .env("FERRIS_LOCAL_CACHE_GB", opts.cache_gb.to_string())
        .env("FERRIS_LOCAL_DIR", dir)
        .env(
            "FERRIS_LOCAL_WORKER",
            if opts.worker { "true" } else { "false" },
        )
        .env("FERRIS_LOCAL_WORKER_SLOTS", opts.worker_slots.to_string())
        .env(
            "FERRIS_LOCAL_WORKER_CACHE_GB",
            opts.worker_cache_gb.to_string(),
        )
        .env("FERRIS_LOCAL_WORKER_NETWORK", opts.worker_network.as_str())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));
    if let Some(bwrap) = &opts.worker_bwrap {
        cmd.env("FERRIS_LOCAL_WORKER_BWRAP", bwrap);
    } else {
        cmd.env_remove("FERRIS_LOCAL_WORKER_BWRAP");
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("spawning {}", exe.display()))?;
    let child_pid = child.id();

    let deadline = Instant::now() + START_READY_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait().context("checking daemon startup status")? {
            let log_tail = tail_lines(&log_file_path, LOG_TAIL_LINES);
            if log_tail.is_empty() {
                bail!("FerrisBuild exited during startup ({status})");
            }
            bail!(
                "FerrisBuild exited during startup ({status})\n--- {} ---\n{log_tail}",
                log_file_path.display()
            );
        }
        if let Some(state) = read_state(dir).filter(|s| s.pid == child_pid) {
            let worker_ready = if state.worker_enabled {
                let id = state.worker_id.as_deref().unwrap_or(LOCAL_WORKER_ID);
                probe_worker_registered(state.http_port, id)
            } else {
                true
            };
            if probe_http_ok(state.http_port, "/readyz") && worker_ready {
                println!("FerrisBuild started (pid {})", state.pid);
                println!("  gRPC: grpc://127.0.0.1:{}", state.port);
                println!("  UI:   http://127.0.0.1:{}/", state.http_port);
                print_worker_status_line(&state);
                println!("  Log:  {}", log_file_path.display());
                println!();
                println!(
                    "Next: ferris env --write   (adds --config=ferris, --config=ferris-bes and --config=ferris-rbe to ~/.bazelrc)"
                );
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            let log_tail = tail_lines(&log_file_path, LOG_TAIL_LINES);
            if log_tail.is_empty() {
                bail!(
                    "FerrisBuild did not become ready within {}s",
                    START_READY_TIMEOUT.as_secs()
                );
            }
            bail!(
                "FerrisBuild did not become ready within {}s\n--- {} ---\n{log_tail}",
                START_READY_TIMEOUT.as_secs(),
                log_file_path.display()
            );
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

fn wait_for_existing_state(dir: &Path, timeout: Duration) -> anyhow::Result<LocalState> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(state) = read_state(dir) {
            return Ok(state);
        }
        if Instant::now() >= deadline {
            bail!(
                "FerrisBuild lock is held in {}, but {} was not found",
                dir.display(),
                state_path(dir).display()
            );
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// Runs `ferris stop [--purge] [--dir PATH]`.
pub fn cmd_stop(args: &[String]) -> anyhow::Result<()> {
    let opts = parse_stop_args(args)?;
    if opts.help {
        println!("{STOP_USAGE}");
        return Ok(());
    }
    let dir = resolve_state_dir(opts.dir.as_deref());
    if !dir.exists() {
        println!("FerrisBuild is not running.");
        return Ok(());
    }

    let lock_file = lock_path(&dir);
    let was_running = if lock_file.exists() {
        match try_lock_exclusive(&lock_file)? {
            Some(lock_guard) => {
                cleanup_runtime_files(&dir);
                drop(lock_guard);
                false
            }
            None => {
                stop_locked_daemon(&dir)?;
                true
            }
        }
    } else {
        cleanup_runtime_files(&dir);
        false
    };

    if opts.purge {
        ensure_safe_purge_dir(&dir)?;
        fs::remove_dir_all(&dir).with_context(|| format!("purging {}", dir.display()))?;
        if was_running {
            println!("FerrisBuild stopped and purged {}.", dir.display());
        } else {
            println!("FerrisBuild was not running; purged {}.", dir.display());
        }
    } else if was_running {
        println!("FerrisBuild stopped.");
    } else {
        println!("FerrisBuild is not running.");
    }
    Ok(())
}

#[cfg(unix)]
fn stop_locked_daemon(dir: &Path) -> anyhow::Result<()> {
    let state = read_state(dir);
    let file_pid = read_pid_file(dir);
    if let (Some(state), Some(file_pid)) = (&state, file_pid) {
        if file_pid != state.pid {
            bail!(
                "PID mismatch between state.json ({}) and server.pid ({file_pid}) in {}",
                state.pid,
                dir.display()
            );
        }
    }
    let pid = state.as_ref().map(|s| s.pid).or(file_pid).ok_or_else(|| {
        anyhow::anyhow!(
            "FerrisBuild lock is held in {}, but neither state.json nor server.pid exists",
            dir.display()
        )
    })?;
    if pid <= 1 {
        bail!(
            "refusing to signal invalid PID {pid} from {}",
            dir.display()
        );
    }

    if let Err(err) = send_signal(pid, libc::SIGTERM) {
        if err.raw_os_error() != Some(libc::ESRCH) {
            return Err(err).with_context(|| format!("sending SIGTERM to PID {pid}"));
        }
    }

    let lock_file = lock_path(dir);
    if wait_for_lock_release(&lock_file, STOP_GRACE_TIMEOUT)?.is_none() {
        if let Err(err) = send_signal(pid, libc::SIGKILL) {
            if err.raw_os_error() != Some(libc::ESRCH) {
                return Err(err).with_context(|| format!("sending SIGKILL to PID {pid}"));
            }
        }
        if wait_for_lock_release(&lock_file, STOP_KILL_TIMEOUT)?.is_none() {
            bail!("FerrisBuild (pid {pid}) did not exit after SIGKILL");
        }
    }
    cleanup_runtime_files(dir);
    Ok(())
}

#[cfg(not(unix))]
fn stop_locked_daemon(dir: &Path) -> anyhow::Result<()> {
    cleanup_runtime_files(dir);
    Ok(())
}

fn wait_for_lock_release(lock_file: &Path, timeout: Duration) -> anyhow::Result<Option<File>> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(guard) = try_lock_exclusive(lock_file)? {
            return Ok(Some(guard));
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// Inspects the local server state for `dir`.
pub fn inspect_status(dir: &Path) -> anyhow::Result<StatusReport> {
    let data = data_path(dir);
    let worker = worker_path(dir);
    let disk_bytes = dir_size_bytes(&data).saturating_add(dir_size_bytes(&worker));
    let lock_file = lock_path(dir);
    let running = if lock_file.exists() {
        try_lock_exclusive(&lock_file)?.is_none()
    } else {
        false
    };
    let state = if running { read_state(dir) } else { None };
    let ready = state
        .as_ref()
        .is_some_and(|s| probe_http_ok(s.http_port, "/readyz"));
    Ok(StatusReport {
        running,
        ready,
        pid: state.as_ref().map(|s| s.pid),
        port: state.as_ref().map(|s| s.port),
        http_port: state.as_ref().map(|s| s.http_port),
        grpc_url: state
            .as_ref()
            .map(|s| format!("grpc://127.0.0.1:{}", s.port)),
        ui_url: state
            .as_ref()
            .map(|s| format!("http://127.0.0.1:{}/", s.http_port)),
        dir: dir.display().to_string(),
        data_dir: data.display().to_string(),
        cache_gb: state.as_ref().map(|s| s.cache_gb),
        disk_bytes,
        started_at: state.as_ref().map(|s| s.started_at.clone()),
        worker_requested: state.as_ref().is_some_and(|s| s.worker_requested),
        worker_enabled: state.as_ref().is_some_and(|s| s.worker_enabled),
        worker_slots: state.as_ref().and_then(|s| s.worker_slots),
        worker_cache_gb: state.as_ref().and_then(|s| s.worker_cache_gb),
        worker_network: state.as_ref().and_then(|s| s.worker_network.clone()),
        worker_id: state.as_ref().and_then(|s| s.worker_id.clone()),
        worker_note: state.and_then(|s| s.worker_note),
    })
}

/// Runs `ferris status [--json] [--dir PATH]`.
pub fn cmd_status(args: &[String]) -> anyhow::Result<()> {
    let opts = parse_status_args(args)?;
    if opts.help {
        println!("{STATUS_USAGE}");
        return Ok(());
    }
    let dir = resolve_state_dir(opts.dir.as_deref());
    let report = inspect_status(&dir)?;
    if opts.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }
    if report.running {
        let ready_label = if report.ready { "ready" } else { "starting" };
        println!(
            "FerrisBuild: running ({ready_label}, pid {})",
            report
                .pid
                .map_or_else(|| "?".to_string(), |p| p.to_string())
        );
        if let Some(grpc) = &report.grpc_url {
            println!("  gRPC:   {grpc}");
        }
        if let Some(ui) = &report.ui_url {
            println!("  UI:     {ui}");
        }
        if report.worker_enabled {
            let id = report.worker_id.as_deref().unwrap_or(LOCAL_WORKER_ID);
            let slots = report.worker_slots.unwrap_or(1);
            let net = report.worker_network.as_deref().unwrap_or("off");
            println!("  Worker: enabled (id {id}, {slots} slots, network {net})");
        } else if report.worker_requested {
            let note = report
                .worker_note
                .as_deref()
                .unwrap_or("sandbox unavailable");
            println!("  Worker: disabled ({note})");
        } else {
            println!("  Worker: off (cache + BES only)");
        }
        if let Some(cap) = report.cache_gb {
            println!(
                "  Cache:  {:.1} MiB used (cap {} GiB)",
                report.disk_bytes as f64 / (1024.0 * 1024.0),
                cap
            );
        }
        println!("  Dir:    {}", report.dir);
    } else {
        println!("FerrisBuild: stopped");
        println!(
            "  Dir:    {} ({:.1} MiB on disk)",
            report.dir,
            report.disk_bytes as f64 / (1024.0 * 1024.0)
        );
    }
    Ok(())
}

/// Runs `ferris ui [--dir PATH]`.
pub fn cmd_ui(args: &[String]) -> anyhow::Result<()> {
    let opts = parse_ui_args(args)?;
    if opts.help {
        println!("{UI_USAGE}");
        return Ok(());
    }
    let dir = resolve_state_dir(opts.dir.as_deref());
    let report = inspect_status(&dir)?;
    if !report.running {
        bail!("FerrisBuild is not running. Run 'ferris start' first.");
    }
    let ui_url = report
        .ui_url
        .ok_or_else(|| anyhow::anyhow!("FerrisBuild is running, but state.json is missing"))?;
    println!("{ui_url}");
    open_url(&ui_url);
    Ok(())
}

fn open_url(url: &str) {
    if let Ok(custom) = std::env::var("FERRIS_BROWSER_CMD") {
        let custom = custom.trim();
        if !custom.is_empty() {
            if let Err(err) = Command::new(custom).arg(url).spawn() {
                eprintln!("(could not run {custom} to open {url}: {err})");
            }
            return;
        }
    }
    #[cfg(target_os = "macos")]
    let opener = "open";
    #[cfg(not(target_os = "macos"))]
    let opener = "xdg-open";
    if let Err(err) = Command::new(opener).arg(url).spawn() {
        eprintln!("(could not open browser automatically with {opener}: {err})");
    }
}

/// Renders the `.bazelrc` snippet defining `build:<config>` (remote cache +
/// BES), `build:<config>-bes` (BES only, without `--remote_cache`), and
/// `build:<config>-rbe` (remote execution + cache + BES, with
/// `--noremote_local_fallback`).
pub fn render_bazelrc_block(config: &str, port: u16, http_port: u16) -> String {
    format!(
        "{BAZELRC_BEGIN_MARKER}\n\
build:{config} --remote_cache=grpc://127.0.0.1:{port}\n\
build:{config} --bes_backend=grpc://127.0.0.1:{port}\n\
build:{config} --bes_results_url=http://127.0.0.1:{http_port}/builds/\n\
build:{config} --experimental_profile_include_target_label\n\
build:{config} --experimental_profile_include_primary_output\n\
\n\
build:{config}-bes --bes_backend=grpc://127.0.0.1:{port}\n\
build:{config}-bes --bes_results_url=http://127.0.0.1:{http_port}/builds/\n\
build:{config}-bes --experimental_profile_include_target_label\n\
build:{config}-bes --experimental_profile_include_primary_output\n\
\n\
build:{config}-rbe --remote_executor=grpc://127.0.0.1:{port}\n\
build:{config}-rbe --remote_cache=grpc://127.0.0.1:{port}\n\
build:{config}-rbe --bes_backend=grpc://127.0.0.1:{port}\n\
build:{config}-rbe --bes_results_url=http://127.0.0.1:{http_port}/builds/\n\
build:{config}-rbe --noremote_local_fallback\n\
build:{config}-rbe --experimental_profile_include_target_label\n\
build:{config}-rbe --experimental_profile_include_primary_output\n\
{BAZELRC_END_MARKER}\n"
    )
}

/// Inserts or replaces the FerrisBuild local block in `existing` idempotently.
pub fn upsert_bazelrc_block(existing: &str, block: &str) -> anyhow::Result<String> {
    let begin = existing.find(BAZELRC_BEGIN_MARKER);
    let end = existing.find(BAZELRC_END_MARKER);
    match (begin, end) {
        (Some(start), Some(stop)) => {
            if stop < start {
                bail!("malformed ferris local markers in .bazelrc (end appears before begin)");
            }
            let after_end = stop + BAZELRC_END_MARKER.len();
            let rest = existing[after_end..]
                .strip_prefix("\r\n")
                .or_else(|| existing[after_end..].strip_prefix('\n'))
                .unwrap_or(&existing[after_end..]);
            let mut out = String::with_capacity(existing.len() + block.len());
            out.push_str(&existing[..start]);
            out.push_str(block);
            out.push_str(rest);
            Ok(out)
        }
        (Some(_), None) | (None, Some(_)) => {
            bail!(
                "incomplete ferris local markers in .bazelrc; fix or remove the partial marker block"
            )
        }
        (None, None) => {
            let mut out = existing.to_string();
            if !out.is_empty() && !out.ends_with('\n') {
                out.push('\n');
            }
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(block);
            Ok(out)
        }
    }
}

/// Runs `ferris env [--write [PATH]] [--config ferris] [--dir PATH]`.
pub fn cmd_env(args: &[String]) -> anyhow::Result<()> {
    let opts = parse_env_args(args)?;
    if opts.help {
        println!("{ENV_USAGE}");
        return Ok(());
    }
    let dir = resolve_state_dir(opts.dir.as_deref());
    let report = inspect_status(&dir)?;
    let env_port = std::env::var("FERRIS_LOCAL_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .filter(|&p| p != 0);
    let env_http_port = std::env::var("FERRIS_LOCAL_HTTP_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .filter(|&p| p != 0);
    let port = report.port.or(env_port).unwrap_or(LOCAL_GRPC_PORT);
    let http_port = report
        .http_port
        .or(env_http_port)
        .unwrap_or(LOCAL_HTTP_PORT);
    let block = render_bazelrc_block(&opts.config, port, http_port);

    let Some(write_target) = opts.write else {
        print!("{block}");
        return Ok(());
    };
    let target_path = write_target.unwrap_or_else(default_bazelrc_path);
    let resolved_path = resolve_write_target(&target_path)?;
    let existing = match fs::read_to_string(&resolved_path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(err) => {
            return Err(err).with_context(|| format!("reading {}", resolved_path.display()));
        }
    };
    let updated = upsert_bazelrc_block(&existing, &block)?;
    write_file_atomic(&resolved_path, updated.as_bytes())?;
    println!(
        "Updated {} with --config={}, --config={}-bes and --config={}-rbe",
        target_path.display(),
        opts.config,
        opts.config,
        opts.config
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strs(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn start_arg_parsing_handles_defaults_and_validation() {
        let def_args = parse_start_args(&[]).unwrap();
        let def = resolve_start_config(&def_args, |_| None).unwrap();
        assert_eq!(def.port, LOCAL_GRPC_PORT);
        assert_eq!(def.http_port, LOCAL_HTTP_PORT);
        assert_eq!(def.cache_gb, LOCAL_CAS_MAX_SIZE_GB);
        assert!(!def.foreground);
        assert!(!def.worker);
        assert!(!def.worker_explicit);
        assert_eq!(def.worker_cache_gb, DEFAULT_LOCAL_WORKER_CACHE_GB);
        assert_eq!(def.worker_network, WorkerNetworkMode::Off);
        assert_eq!(def.worker_bwrap, None);

        let custom_args = parse_start_args(&strs(&[
            "--port=19094",
            "--http-port",
            "18088",
            "--cache-gb",
            "8",
            "--dir=/tmp/ferris-local-test",
            "--worker",
            "--worker-slots=2",
            "--foreground",
        ]))
        .unwrap();
        let custom = resolve_start_config(&custom_args, |_| None).unwrap();
        assert_eq!(custom.port, 19094);
        assert_eq!(custom.http_port, 18088);
        assert_eq!(custom.cache_gb, 8);
        assert_eq!(custom.dir, Path::new("/tmp/ferris-local-test"));
        assert!(custom.worker);
        assert!(custom.worker_explicit);
        assert_eq!(custom.worker_slots, 2);
        assert!(custom.worker_slots_explicit);
        assert!(custom.foreground);

        let same_ports =
            parse_start_args(&strs(&["--port", "9094", "--http-port", "9094"])).unwrap();
        assert!(resolve_start_config(&same_ports, |_| None).is_err());
        let zero_cache = parse_start_args(&strs(&["--cache-gb", "0"])).unwrap();
        assert!(resolve_start_config(&zero_cache, |_| None).is_err());
        let zero_slots = parse_start_args(&strs(&["--worker-slots", "0"])).unwrap();
        assert!(resolve_start_config(&zero_slots, |_| None).is_err());
        assert!(parse_start_args(&strs(&["--unknown"])).is_err());
    }

    #[test]
    fn start_config_resolves_flag_over_env_over_default_and_detects_daemon_conflicts() {
        let env_map = |key: &str| match key {
            "FERRIS_LOCAL_PORT" => Some("19094".to_string()),
            "FERRIS_LOCAL_HTTP_PORT" => Some("18088".to_string()),
            "FERRIS_LOCAL_CACHE_GB" => Some("6".to_string()),
            "FERRIS_LOCAL_DIR" => Some("/tmp/env-dir".to_string()),
            "FERRIS_LOCAL_WORKER" => Some("true".to_string()),
            "FERRIS_LOCAL_WORKER_SLOTS" => Some("3".to_string()),
            "FERRIS_LOCAL_WORKER_CACHE_GB" => Some("5".to_string()),
            "FERRIS_LOCAL_WORKER_NETWORK" => Some("never".to_string()),
            "FERRIS_LOCAL_WORKER_BWRAP" => Some("/custom/bwrap".to_string()),
            _ => None,
        };

        let from_env = resolve_start_config(&parse_start_args(&[]).unwrap(), env_map).unwrap();
        assert_eq!(from_env.port, 19094);
        assert!(from_env.port_explicit);
        assert_eq!(from_env.http_port, 18088);
        assert_eq!(from_env.cache_gb, 6);
        assert_eq!(from_env.dir, Path::new("/tmp/env-dir"));
        assert!(from_env.worker);
        assert!(from_env.worker_explicit);
        assert_eq!(from_env.worker_slots, 3);
        assert_eq!(from_env.worker_cache_gb, 5);
        assert_eq!(from_env.worker_network, WorkerNetworkMode::Never);
        assert_eq!(
            from_env.worker_bwrap.as_deref(),
            Some(Path::new("/custom/bwrap"))
        );

        let flag_wins = resolve_start_config(
            &parse_start_args(&strs(&[
                "--port",
                "19999",
                "--worker-slots",
                "1",
                "--dir",
                "/tmp/flag-dir",
            ]))
            .unwrap(),
            env_map,
        )
        .unwrap();
        assert_eq!(flag_wins.port, 19999);
        assert_eq!(flag_wins.worker_slots, 1);
        assert_eq!(flag_wins.dir, Path::new("/tmp/flag-dir"));
        assert!(flag_wins.worker);

        let running_no_worker = LocalState {
            pid: 42,
            port: 9094,
            http_port: 8088,
            cache_gb: 4,
            data_dir: "/tmp/d".to_string(),
            started_at: "2026-01-01T00:00:00Z".to_string(),
            worker_requested: false,
            worker_enabled: false,
            worker_slots: None,
            worker_cache_gb: None,
            worker_network: None,
            worker_id: None,
            worker_note: None,
        };
        let bare = resolve_start_config(&parse_start_args(&[]).unwrap(), |_| None).unwrap();
        assert!(check_existing_daemon_conflict(&running_no_worker, &bare).is_ok());

        let want_worker =
            resolve_start_config(&parse_start_args(&strs(&["--worker"])).unwrap(), |_| None)
                .unwrap();
        assert!(check_existing_daemon_conflict(&running_no_worker, &want_worker).is_err());

        let want_worker_env = resolve_start_config(&parse_start_args(&[]).unwrap(), |k| {
            (k == "FERRIS_LOCAL_WORKER").then(|| "true".to_string())
        })
        .unwrap();
        assert!(check_existing_daemon_conflict(&running_no_worker, &want_worker_env).is_err());

        let running_with_worker = LocalState {
            worker_requested: true,
            worker_enabled: true,
            worker_slots: Some(2),
            worker_cache_gb: Some(2),
            worker_network: Some("off".to_string()),
            worker_id: Some("local".to_string()),
            ..running_no_worker
        };
        let same_worker = resolve_start_config(
            &parse_start_args(&strs(&["--worker", "--worker-slots", "2"])).unwrap(),
            |_| None,
        )
        .unwrap();
        assert!(check_existing_daemon_conflict(&running_with_worker, &same_worker).is_ok());

        let diff_slots = resolve_start_config(
            &parse_start_args(&strs(&["--worker", "--worker-slots", "4"])).unwrap(),
            |_| None,
        )
        .unwrap();
        assert!(check_existing_daemon_conflict(&running_with_worker, &diff_slots).is_err());

        let diff_slots_no_flag = resolve_start_config(
            &parse_start_args(&strs(&["--worker-slots", "4"])).unwrap(),
            |_| None,
        )
        .unwrap();
        assert!(check_existing_daemon_conflict(&running_with_worker, &diff_slots_no_flag).is_err());

        let diff_cache_no_flag = resolve_start_config(&parse_start_args(&[]).unwrap(), |k| {
            (k == "FERRIS_LOCAL_WORKER_CACHE_GB").then(|| "8".to_string())
        })
        .unwrap();
        assert!(check_existing_daemon_conflict(&running_with_worker, &diff_cache_no_flag).is_err());

        let diff_net =
            resolve_start_config(&parse_start_args(&strs(&["--worker"])).unwrap(), |k| {
                (k == "FERRIS_LOCAL_WORKER_NETWORK").then(|| "on".to_string())
            })
            .unwrap();
        assert!(check_existing_daemon_conflict(&running_with_worker, &diff_net).is_err());

        let diff_net_no_flag = resolve_start_config(&parse_start_args(&[]).unwrap(), |k| {
            (k == "FERRIS_LOCAL_WORKER_NETWORK").then(|| "on".to_string())
        })
        .unwrap();
        assert!(check_existing_daemon_conflict(&running_with_worker, &diff_net_no_flag).is_err());
    }

    #[test]
    fn env_arg_parsing_handles_optional_write_path_and_config_validation() {
        let bare = parse_env_args(&[]).unwrap();
        assert_eq!(bare.write, None);
        assert_eq!(bare.config, "ferris");

        let write_default = parse_env_args(&strs(&["--write", "--config", "local"])).unwrap();
        assert_eq!(write_default.write, Some(None));
        assert_eq!(write_default.config, "local");

        let write_path = parse_env_args(&strs(&["--write", "/tmp/my.bazelrc"])).unwrap();
        assert_eq!(
            write_path.write,
            Some(Some(PathBuf::from("/tmp/my.bazelrc")))
        );

        let write_eq = parse_env_args(&strs(&["--write=/tmp/eq.bazelrc"])).unwrap();
        assert_eq!(write_eq.write, Some(Some(PathBuf::from("/tmp/eq.bazelrc"))));

        assert!(parse_env_args(&strs(&["--config", "bad name"])).is_err());
        assert!(parse_env_args(&strs(&["--config", "bad\nline"])).is_err());
        assert!(parse_env_args(&strs(&["--write="])).is_err());
    }

    #[test]
    fn bazelrc_block_renders_both_ferris_and_ferris_bes_and_upserts_idempotently() {
        let block = render_bazelrc_block("ferris", 9094, 8088);
        assert!(block.contains("build:ferris --remote_cache=grpc://127.0.0.1:9094"));
        assert!(block.contains("build:ferris --bes_backend=grpc://127.0.0.1:9094"));
        assert!(block.contains("build:ferris --bes_results_url=http://127.0.0.1:8088/builds/"));
        assert!(!block.contains("build:ferris --remote_executor"));
        assert!(block.contains("build:ferris-bes --bes_backend=grpc://127.0.0.1:9094"));
        assert!(block.contains("build:ferris-bes --bes_results_url=http://127.0.0.1:8088/builds/"));
        assert!(!block.contains("build:ferris-bes --remote_cache"));
        assert!(!block.contains("build:ferris-bes --remote_executor"));
        assert!(block.contains("build:ferris-rbe --remote_executor=grpc://127.0.0.1:9094"));
        assert!(block.contains("build:ferris-rbe --remote_cache=grpc://127.0.0.1:9094"));
        assert!(block.contains("build:ferris-rbe --bes_backend=grpc://127.0.0.1:9094"));
        assert!(block.contains("build:ferris-rbe --bes_results_url=http://127.0.0.1:8088/builds/"));
        assert!(block.contains("build:ferris-rbe --noremote_local_fallback"));

        let initial = "build --disk_cache=~/.cache/bazel\n";
        let once = upsert_bazelrc_block(initial, &block).unwrap();
        assert!(once.starts_with(initial));
        assert!(once.contains(BAZELRC_BEGIN_MARKER));
        assert!(once.contains(BAZELRC_END_MARKER));

        let updated_block = render_bazelrc_block("ferris", 19094, 18088);
        let twice = upsert_bazelrc_block(&once, &updated_block).unwrap();
        assert_eq!(twice.matches(BAZELRC_BEGIN_MARKER).count(), 1);
        assert_eq!(twice.matches(BAZELRC_END_MARKER).count(), 1);
        assert!(twice.contains("19094"));
        assert!(!twice.contains("127.0.0.1:9094"));
        assert!(twice.starts_with(initial));

        let broken = format!("{initial}{BAZELRC_BEGIN_MARKER}\nbuild:ferris --foo\n");
        assert!(upsert_bazelrc_block(&broken, &block).is_err());
    }

    #[test]
    fn safe_purge_refuses_root_home_ancestors_and_ferris_credentials_dir() {
        assert!(ensure_safe_purge_dir(Path::new("/")).is_err());
        let home = home_dir();
        assert!(ensure_safe_purge_dir(&home).is_err());
        if let Some(parent) = home.parent() {
            assert!(ensure_safe_purge_dir(parent).is_err());
        }
        assert!(ensure_safe_purge_dir(&ferris_cli::store::ferris_dir()).is_err());

        let tmp = tempfile::TempDir::new().unwrap();
        assert!(ensure_safe_purge_dir(tmp.path()).is_ok());
    }

    #[test]
    fn claim_foreground_lock_clears_stale_state_and_writes_current_pid() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        fs::write(pid_path(dir), "999999\n").unwrap();
        fs::write(
            state_path(dir),
            r#"{"pid":999999,"port":9094,"http_port":8088,"cache_gb":4,"data_dir":"/tmp","started_at":"2026-01-01T00:00:00Z"}"#,
        )
        .unwrap();

        let _lock = claim_foreground_lock(dir).unwrap();
        assert!(!state_path(dir).exists());
        assert_eq!(read_pid_file(dir), Some(std::process::id()));
        assert!(claim_foreground_lock(dir).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn stop_locked_daemon_refuses_pid_mismatch_even_when_healthz_answers_ok() {
        use std::net::TcpListener;

        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server_thread = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0_u8; 256];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
            }
        });

        let mut proc_a = Command::new("/bin/sleep").arg("30").spawn().unwrap();
        let mut proc_b = Command::new("/bin/sleep").arg("30").spawn().unwrap();
        let _lock = try_lock_exclusive(&lock_path(dir)).unwrap().unwrap();
        write_pid_file(dir, proc_a.id()).unwrap();
        fs::write(
            state_path(dir),
            format!(
                r#"{{"pid":{},"port":19994,"http_port":{port},"cache_gb":1,"data_dir":"/tmp","started_at":"2026-01-01T00:00:00Z"}}"#,
                proc_b.id()
            ),
        )
        .unwrap();

        let err = stop_locked_daemon(dir).unwrap_err();
        assert!(err.to_string().contains("PID mismatch"), "{err}");
        assert!(proc_a.try_wait().unwrap().is_none());
        assert!(proc_b.try_wait().unwrap().is_none());

        let _ = proc_a.kill();
        let _ = proc_a.wait();
        let _ = proc_b.kill();
        let _ = proc_b.wait();
        let _ = TcpStream::connect(("127.0.0.1", port));
        let _ = server_thread.join();
    }

    #[cfg(unix)]
    #[test]
    fn env_write_preserves_symlinks_chains_dangling_targets_and_permissions() {
        use std::os::unix::fs::{symlink, PermissionsExt as _};

        let tmp = tempfile::TempDir::new().unwrap();
        let state_dir = tmp.path().join("state");
        let dotfiles = tmp.path().join("dotfiles");
        let mid_dir = tmp.path().join("mid");
        let home_dir = tmp.path().join("home");
        fs::create_dir_all(&dotfiles).unwrap();
        fs::create_dir_all(&mid_dir).unwrap();
        fs::create_dir_all(&home_dir).unwrap();

        let real_direct = dotfiles.join("bazelrc.direct");
        fs::write(&real_direct, "build --color=yes\n").unwrap();
        fs::set_permissions(&real_direct, fs::Permissions::from_mode(0o600)).unwrap();
        let direct_link = home_dir.join(".bazelrc.direct");
        symlink(&real_direct, &direct_link).unwrap();

        cmd_env(&strs(&[
            "--write",
            direct_link.to_str().unwrap(),
            "--dir",
            state_dir.to_str().unwrap(),
        ]))
        .unwrap();

        assert!(
            fs::symlink_metadata(&direct_link)
                .unwrap()
                .file_type()
                .is_symlink(),
            "direct symlink must remain a symlink after env --write"
        );
        assert_eq!(fs::read_link(&direct_link).unwrap(), real_direct);
        let direct_text = fs::read_to_string(&real_direct).unwrap();
        assert!(direct_text.starts_with("build --color=yes\n"));
        assert!(direct_text.contains(BAZELRC_BEGIN_MARKER));
        assert!(direct_text.contains("build:ferris --remote_cache=grpc://127.0.0.1:9094"));
        assert_eq!(
            fs::metadata(&real_direct).unwrap().permissions().mode() & 0o777,
            0o600,
            "target file permissions must be preserved"
        );

        let real_chained = dotfiles.join("bazelrc.chained");
        fs::write(&real_chained, "build --jobs=8\n").unwrap();
        fs::set_permissions(&real_chained, fs::Permissions::from_mode(0o640)).unwrap();
        let mid_link = mid_dir.join("bazelrc.link");
        symlink(Path::new("../dotfiles/bazelrc.chained"), &mid_link).unwrap();
        let home_link = home_dir.join(".bazelrc.chained");
        symlink(Path::new("../mid/bazelrc.link"), &home_link).unwrap();

        cmd_env(&strs(&[
            "--write",
            home_link.to_str().unwrap(),
            "--dir",
            state_dir.to_str().unwrap(),
        ]))
        .unwrap();

        assert!(
            fs::symlink_metadata(&home_link)
                .unwrap()
                .file_type()
                .is_symlink(),
            "outer relative symlink must remain a symlink"
        );
        assert!(
            fs::symlink_metadata(&mid_link)
                .unwrap()
                .file_type()
                .is_symlink(),
            "intermediate relative symlink must remain a symlink"
        );
        let chained_text = fs::read_to_string(&real_chained).unwrap();
        assert!(chained_text.starts_with("build --jobs=8\n"));
        assert!(chained_text.contains(BAZELRC_BEGIN_MARKER));
        assert_eq!(
            fs::metadata(&real_chained).unwrap().permissions().mode() & 0o777,
            0o640,
            "chained target file permissions must be preserved"
        );

        let dangling_target = dotfiles.join("subdir/new.bazelrc");
        let dangling_link = home_dir.join(".bazelrc.dangling");
        symlink(Path::new("../dotfiles/subdir/new.bazelrc"), &dangling_link).unwrap();

        cmd_env(&strs(&[
            "--write",
            dangling_link.to_str().unwrap(),
            "--dir",
            state_dir.to_str().unwrap(),
        ]))
        .unwrap();

        assert!(
            fs::symlink_metadata(&dangling_link)
                .unwrap()
                .file_type()
                .is_symlink(),
            "dangling symlink must remain a symlink"
        );
        let dangling_text = fs::read_to_string(&dangling_target).unwrap();
        assert!(dangling_text.contains(BAZELRC_BEGIN_MARKER));

        let loop_a = home_dir.join("loop_a");
        let loop_b = home_dir.join("loop_b");
        symlink(&loop_b, &loop_a).unwrap();
        symlink(&loop_a, &loop_b).unwrap();
        let loop_err = resolve_write_target(&loop_a).unwrap_err();
        assert!(
            loop_err
                .to_string()
                .contains("too many levels of symbolic links"),
            "{loop_err}"
        );
    }

    #[test]
    fn subcommand_parsers_accept_help_flags() {
        assert!(parse_start_args(&strs(&["--help"])).unwrap().help);
        assert!(parse_start_args(&strs(&["-h"])).unwrap().help);
        assert!(parse_stop_args(&strs(&["--help"])).unwrap().help);
        assert!(parse_stop_args(&strs(&["-h"])).unwrap().help);
        assert!(parse_status_args(&strs(&["--help"])).unwrap().help);
        assert!(parse_status_args(&strs(&["-h"])).unwrap().help);
        assert!(parse_ui_args(&strs(&["--help"])).unwrap().help);
        assert!(parse_ui_args(&strs(&["-h"])).unwrap().help);
        assert!(parse_env_args(&strs(&["--help"])).unwrap().help);
        assert!(parse_env_args(&strs(&["-h"])).unwrap().help);
    }
}
