//! Local single-user FerrisBuild lifecycle (`start`, `stop`, `status`, `ui`,
//! `env`), state directory management, and PID-safe `flock` daemon handling.

use std::fs::{self, File, OpenOptions};
use std::io::{Read as _, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{bail, Context as _};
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

const BAZELRC_BEGIN_MARKER: &str = "# >>> ferris local >>>";
const BAZELRC_END_MARKER: &str = "# <<< ferris local <<<";

const START_READY_TIMEOUT: Duration = Duration::from_secs(15);
const STOP_GRACE_TIMEOUT: Duration = Duration::from_secs(10);
const STOP_KILL_TIMEOUT: Duration = Duration::from_secs(2);
const POLL_INTERVAL: Duration = Duration::from_millis(25);
const HTTP_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const LOG_TAIL_LINES: usize = 20;
const MAX_SYMLINK_DEPTH: usize = 40;

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

const START_USAGE: &str = "USAGE:
  ferris start [OPTIONS]

OPTIONS:
  --port <PORT>          Loopback gRPC port (default 9094)
  --http-port <PORT>     Loopback HTTP/UI port (default 8088)
  --cache-gb <GIB>       Local CAS disk cap in GiB (default 4)
  --dir <PATH>           State directory (default $FERRIS_LOCAL_DIR or ~/.ferris/local)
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
  --config <NAME>        Config prefix (default ferris; writes <NAME> and <NAME>-bes)
  --dir <PATH>           State directory to read active ports from
  -h, --help             Print this help message";

/// Metadata persisted atomically in `<state_dir>/state.json` once the local
/// server has bound its loopback listeners.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalState {
    pub pid: u32,
    pub port: u16,
    pub http_port: u16,
    pub cache_gb: u64,
    pub data_dir: String,
    pub started_at: String,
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
}

/// Parsed arguments for `ferris start`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartArgs {
    pub port: u16,
    pub port_explicit: bool,
    pub http_port: u16,
    pub http_port_explicit: bool,
    pub cache_gb: u64,
    pub dir: Option<PathBuf>,
    pub foreground: bool,
    pub help: bool,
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

/// Parses arguments for `ferris start`.
pub fn parse_start_args(args: &[String]) -> anyhow::Result<StartArgs> {
    let mut parsed = StartArgs {
        port: LOCAL_GRPC_PORT,
        port_explicit: false,
        http_port: LOCAL_HTTP_PORT,
        http_port_explicit: false,
        cache_gb: LOCAL_CAS_MAX_SIZE_GB,
        dir: None,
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
                parsed.port = parse_u16("--port", &next_value("--port", &mut iter)?)?;
                parsed.port_explicit = true;
            }
            other if other.starts_with("--port=") => {
                parsed.port = parse_u16("--port", &other["--port=".len()..])?;
                parsed.port_explicit = true;
            }
            "--http-port" => {
                parsed.http_port =
                    parse_u16("--http-port", &next_value("--http-port", &mut iter)?)?;
                parsed.http_port_explicit = true;
            }
            other if other.starts_with("--http-port=") => {
                parsed.http_port = parse_u16("--http-port", &other["--http-port=".len()..])?;
                parsed.http_port_explicit = true;
            }
            "--cache-gb" => {
                parsed.cache_gb = parse_u64("--cache-gb", &next_value("--cache-gb", &mut iter)?)?;
            }
            other if other.starts_with("--cache-gb=") => {
                parsed.cache_gb = parse_u64("--cache-gb", &other["--cache-gb=".len()..])?;
            }
            "--dir" => {
                parsed.dir = Some(PathBuf::from(next_value("--dir", &mut iter)?));
            }
            other if other.starts_with("--dir=") => {
                parsed.dir = Some(PathBuf::from(&other["--dir=".len()..]));
            }
            "--foreground" => parsed.foreground = true,
            other => bail!(
                "unknown start option {other:?}; usage: ferris start [--port 9094] [--http-port 8088] [--cache-gb 4] [--dir PATH] [--foreground]"
            ),
        }
    }
    if parsed.port != 0 && parsed.port == parsed.http_port {
        bail!(
            "--port ({}) and --http-port ({}) must be different",
            parsed.port,
            parsed.http_port
        );
    }
    if parsed.cache_gb == 0 {
        bail!("--cache-gb must be greater than zero");
    }
    Ok(parsed)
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
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let Ok(mut stream) = TcpStream::connect_timeout(&addr, HTTP_PROBE_TIMEOUT) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(HTTP_PROBE_TIMEOUT));
    let _ = stream.set_write_timeout(Some(HTTP_PROBE_TIMEOUT));
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    if stream.write_all(request.as_bytes()).is_err() {
        return false;
    }
    let mut buf = [0_u8; 64];
    let Ok(n) = stream.read(&mut buf) else {
        return false;
    };
    let head = String::from_utf8_lossy(&buf[..n]);
    head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200")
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
    let opts = parse_start_args(args)?;
    if opts.help {
        println!("{START_USAGE}");
        return Ok(());
    }
    let dir = resolve_state_dir(opts.dir.as_deref());
    if opts.foreground {
        run_foreground(&dir, &opts, ui_assets)
    } else {
        spawn_daemon(&dir, &opts)
    }
}

fn run_foreground(
    dir: &Path,
    opts: &StartArgs,
    ui_assets: &'static Dir<'static>,
) -> anyhow::Result<()> {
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

    let mut config = RbeServerConfig::local(
        data.to_string_lossy(),
        opts.port,
        opts.http_port,
        opts.cache_gb,
    );
    config.ui_assets = Some(ui_assets);

    let result = rt.block_on(async move {
        let server = RbeServer::new(config)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let (bound_tx, bound_rx) = tokio::sync::oneshot::channel::<BoundAddrs>();
        let state_dir = dir.to_path_buf();
        let data_dir = data.to_string_lossy().to_string();
        let cache_gb = opts.cache_gb;
        let state_writer = tokio::spawn(async move {
            if let Ok(addrs) = bound_rx.await {
                let state = LocalState {
                    pid: std::process::id(),
                    port: addrs.grpc.port(),
                    http_port: addrs.http.port(),
                    cache_gb,
                    data_dir,
                    started_at: chrono::Utc::now().to_rfc3339(),
                };
                if let Err(err) = write_state(&state_dir, &state) {
                    tracing::error!("Failed to write local state file: {err:#}");
                }
            }
        });
        let run_res = server
            .run_with_shutdown(shutdown_signal(), Some(bound_tx))
            .await
            .map_err(|e| anyhow::anyhow!("{e}"));
        let _ = state_writer.await;
        run_res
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

fn spawn_daemon(dir: &Path, opts: &StartArgs) -> anyhow::Result<()> {
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;

    if let Some(lock_guard) = try_lock_exclusive(&lock_path(dir))? {
        cleanup_runtime_files(dir);
        drop(lock_guard);
    } else {
        let state = wait_for_existing_state(dir, Duration::from_secs(3))?;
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
        let deadline = Instant::now() + Duration::from_secs(5);
        while !probe_http_ok(state.http_port, "/readyz") && Instant::now() < deadline {
            std::thread::sleep(POLL_INTERVAL);
        }
        println!("FerrisBuild is already running (pid {})", state.pid);
        println!("  gRPC: grpc://127.0.0.1:{}", state.port);
        println!("  UI:   http://127.0.0.1:{}/", state.http_port);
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
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::from(stdout_file))
    .stderr(Stdio::from(stderr_file));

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
            if probe_http_ok(state.http_port, "/readyz") {
                println!("FerrisBuild started (pid {})", state.pid);
                println!("  gRPC: grpc://127.0.0.1:{}", state.port);
                println!("  UI:   http://127.0.0.1:{}/", state.http_port);
                println!("  Log:  {}", log_file_path.display());
                println!();
                println!(
                    "Next: ferris env --write   (adds --config=ferris and --config=ferris-bes to ~/.bazelrc)"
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
    let disk_bytes = dir_size_bytes(&data);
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
        started_at: state.map(|s| s.started_at),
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
            println!("  gRPC:  {grpc}");
        }
        if let Some(ui) = &report.ui_url {
            println!("  UI:    {ui}");
        }
        if let Some(cap) = report.cache_gb {
            println!(
                "  Cache: {:.1} MiB used (cap {} GiB)",
                report.disk_bytes as f64 / (1024.0 * 1024.0),
                cap
            );
        }
        println!("  Dir:   {}", report.dir);
    } else {
        println!("FerrisBuild: stopped");
        println!(
            "  Dir:   {} ({:.1} MiB on disk)",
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

/// Renders the `.bazelrc` snippet defining both `build:<config>` (remote cache
/// + BES) and `build:<config>-bes` (BES only, without `--remote_cache`).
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
    let port = report.port.unwrap_or(LOCAL_GRPC_PORT);
    let http_port = report.http_port.unwrap_or(LOCAL_HTTP_PORT);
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
        "Updated {} with --config={} and --config={}-bes",
        target_path.display(),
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
        let def = parse_start_args(&[]).unwrap();
        assert_eq!(def.port, LOCAL_GRPC_PORT);
        assert_eq!(def.http_port, LOCAL_HTTP_PORT);
        assert_eq!(def.cache_gb, LOCAL_CAS_MAX_SIZE_GB);
        assert!(!def.foreground);

        let custom = parse_start_args(&strs(&[
            "--port=19094",
            "--http-port",
            "18088",
            "--cache-gb",
            "8",
            "--dir=/tmp/ferris-local-test",
            "--foreground",
        ]))
        .unwrap();
        assert_eq!(custom.port, 19094);
        assert_eq!(custom.http_port, 18088);
        assert_eq!(custom.cache_gb, 8);
        assert_eq!(
            custom.dir.as_deref(),
            Some(Path::new("/tmp/ferris-local-test"))
        );
        assert!(custom.foreground);

        assert!(parse_start_args(&strs(&["--port", "9094", "--http-port", "9094"])).is_err());
        assert!(parse_start_args(&strs(&["--cache-gb", "0"])).is_err());
        assert!(parse_start_args(&strs(&["--unknown"])).is_err());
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
        assert!(block.contains("build:ferris-bes --bes_backend=grpc://127.0.0.1:9094"));
        assert!(block.contains("build:ferris-bes --bes_results_url=http://127.0.0.1:8088/builds/"));
        assert!(!block.contains("build:ferris-bes --remote_cache"));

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
