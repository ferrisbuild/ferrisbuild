//! One-shot Unix-socket sidecar (`ferris-runner warm-helper`) and unprivileged
//! client (`ferris-runner warm-restore`) for isolated warm runners.
//!
//! `warm-helper` runs as a privileged sidecar (`UID 0`) holding the tenant's
//! read-only `warm-reader` token in a `0400` file (never in environment
//! variables or `/scratch`). It accepts at most one valid restore request on
//! `/run/ferris-warm/restore.sock` (`0660`), validates `job_type` strictly
//! against `^[a-z0-9][a-z0-9_-]{0,63}$`, ignores any caller-supplied repository
//! URL by using its own fixed tenant `repo`, atomically transitions
//! `Idle -> Restoring -> Done`, unlinks the socket immediately after the
//! single restore completes, and parks until `SIGTERM`/`SIGINT` so a
//! Kubernetes native sidecar (`restartPolicy: Always`) is never restarted into
//! `Idle`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{chown, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

/// Default Unix socket path shared between `warm-helper` and `runner`.
pub const DEFAULT_SOCKET_PATH: &str = "/run/ferris-warm/restore.sock";
/// Default root-only `0400` token file read by `warm-helper`.
pub const DEFAULT_TOKEN_FILE: &str = "/run/secrets/ferris-warm-ro/token";
const DEFAULT_SOCKET_MODE: u32 = 0o660;
const MAX_REQUEST_BYTES: usize = 4096;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(25);
const RESTORE_CLIENT_TIMEOUT: Duration = Duration::from_secs(600);

const STATE_IDLE: u8 = 0;
const STATE_RESTORING: u8 = 1;
const STATE_DONE: u8 = 2;

static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);

#[cfg(target_os = "linux")]
extern "C" fn handle_shutdown_signal(_sig: libc::c_int) {
    SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
}

#[cfg(target_os = "linux")]
fn install_shutdown_handlers() {
    SHUTDOWN_REQUESTED.store(false, Ordering::SeqCst);
    unsafe {
        libc::signal(libc::SIGTERM, handle_shutdown_signal as libc::sighandler_t);
        libc::signal(libc::SIGINT, handle_shutdown_signal as libc::sighandler_t);
    }
}

/// Request sent by `github/prepare` (`ferris-runner warm-restore`) over the
/// Unix socket. Unknown fields (such as a caller-supplied `repo`) are rejected.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    pub job_type: String,
}

/// Response returned by `warm-helper` over the Unix socket.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct RestoreResponse {
    pub code: u16,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl RestoreResponse {
    fn ok(workspace: String) -> Self {
        Self {
            code: 200,
            status: "ok".to_string(),
            workspace: Some(workspace),
            error: None,
        }
    }

    fn cold(reason: String) -> Self {
        Self {
            code: 404,
            status: "cold".to_string(),
            workspace: None,
            error: Some(reason),
        }
    }

    fn bad_request(reason: impl Into<String>) -> Self {
        Self {
            code: 400,
            status: "bad_request".to_string(),
            workspace: None,
            error: Some(reason.into()),
        }
    }

    fn conflict() -> Self {
        Self {
            code: 409,
            status: "conflict".to_string(),
            workspace: None,
            error: Some("restore already in progress or completed".to_string()),
        }
    }

    fn internal_error(reason: String) -> Self {
        Self {
            code: 500,
            status: "error".to_string(),
            workspace: None,
            error: Some(reason),
        }
    }
}

/// Outcome of the underlying restore implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WarmOutcome {
    Restored { workspace: String },
    Cold(String),
}

/// Configuration for `ferris-runner warm-helper`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HelperConfig {
    pub socket_path: PathBuf,
    pub repo: String,
    pub token_file: PathBuf,
    pub socket_mode: u32,
    pub socket_gid: Option<u32>,
    pub lazy_blocks: bool,
    pub exit_after_restore: bool,
}

/// Validates `job_type` against `^[a-z0-9][a-z0-9_-]{0,63}$`.
pub fn validate_job_type(job_type: &str) -> Result<()> {
    let bytes = job_type.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        bail!("invalid job_type {job_type:?}: expected 1..=64 characters matching ^[a-z0-9][a-z0-9_-]{{0,63}}$");
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        bail!("invalid job_type {job_type:?}: must start with lowercase ASCII letter or digit");
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
    {
        bail!("invalid job_type {job_type:?}: only lowercase ASCII letters, digits, '_' and '-' are allowed");
    }
    Ok(())
}

/// Reads the bearer token from `path`, requiring owner-only permissions
/// (`mode & 0o077 == 0`, e.g. `0400`) and non-empty trimmed content.
pub fn read_owner_only_token(path: &Path) -> Result<String> {
    let meta =
        std::fs::metadata(path).with_context(|| format!("stat token file {}", path.display()))?;
    if !meta.is_file() {
        bail!("token file {} is not a regular file", path.display());
    }
    let perms = meta.mode() & 0o777;
    if perms & 0o077 != 0 {
        bail!(
            "token file {} has mode {:04o}; expected owner-only permissions (e.g. 0400)",
            path.display(),
            perms
        );
    }
    let token = std::fs::read_to_string(path)
        .with_context(|| format!("reading token file {}", path.display()))?
        .trim()
        .to_string();
    if token.is_empty() {
        bail!("token file {} is empty", path.display());
    }
    Ok(token)
}

/// Parses CLI arguments for `ferris-runner warm-helper`.
pub fn parse_helper_args(
    args: &[String],
    env: impl Fn(&str) -> Option<String>,
) -> Result<HelperConfig> {
    let mut socket_path = env("FERRIS_WARM_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_SOCKET_PATH));
    let mut repo = env("FERRIS_WARM_REPO").or_else(|| env("REPO_URL"));
    let mut token_file = env("FERRIS_WARM_TOKEN_FILE")
        .or_else(|| env("FERRIS_CI_TOKEN_FILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_TOKEN_FILE));
    let mut socket_mode = DEFAULT_SOCKET_MODE;
    let mut socket_gid = env("FERRIS_WARM_SOCKET_GID")
        .map(|raw| {
            raw.parse::<u32>().with_context(|| {
                format!("FERRIS_WARM_SOCKET_GID must be a numeric gid, not {raw:?}")
            })
        })
        .transpose()?;
    let mut lazy_blocks = env("FERRIS_LAZY_BLOCKS").is_some_and(|raw| {
        matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    });
    let mut exit_after_restore = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--socket" => {
                let raw = args.get(i + 1).context("--socket takes a path")?;
                socket_path = PathBuf::from(raw);
                i += 2;
            }
            "--repo" => {
                let raw = args.get(i + 1).context("--repo takes a repository URL")?;
                repo = Some(raw.clone());
                i += 2;
            }
            "--token-file" => {
                let raw = args.get(i + 1).context("--token-file takes a path")?;
                token_file = PathBuf::from(raw);
                i += 2;
            }
            "--socket-mode" => {
                let raw = args
                    .get(i + 1)
                    .context("--socket-mode takes an octal mode (e.g. 0660)")?;
                socket_mode = u32::from_str_radix(raw.trim_start_matches("0o"), 8)
                    .with_context(|| format!("invalid octal --socket-mode {raw:?}"))?;
                i += 2;
            }
            "--socket-gid" => {
                let raw = args.get(i + 1).context("--socket-gid takes a numeric gid")?;
                socket_gid = Some(
                    raw.parse::<u32>()
                        .with_context(|| format!("invalid --socket-gid {raw:?}"))?,
                );
                i += 2;
            }
            "--lazy" => {
                lazy_blocks = true;
                i += 1;
            }
            "--exit-after-restore" => {
                exit_after_restore = true;
                i += 1;
            }
            other => bail!(
                "ferris-runner warm-helper does not take {other:?}; expected [--socket <PATH>] [--repo <URL>] [--token-file <PATH>] [--socket-mode <OCTAL>] [--socket-gid <GID>] [--lazy] [--exit-after-restore]"
            ),
        }
    }

    if socket_mode & 0o007 != 0 {
        bail!(
            "socket mode {:04o} must not grant world permissions",
            socket_mode
        );
    }
    let repo = repo
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .context("warm-helper requires --repo or FERRIS_WARM_REPO")?;

    Ok(HelperConfig {
        socket_path,
        repo,
        token_file,
        socket_mode,
        socket_gid,
        lazy_blocks,
        exit_after_restore,
    })
}

/// Parses CLI arguments for `ferris-runner warm-restore [--socket <PATH>] <JOB_TYPE>`.
pub fn parse_restore_args(
    args: &[String],
    env: impl Fn(&str) -> Option<String>,
) -> Result<(PathBuf, String)> {
    let mut socket_path = env("FERRIS_WARM_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_SOCKET_PATH));
    let mut positional = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--socket" => {
                let raw = args.get(i + 1).context("--socket takes a path")?;
                socket_path = PathBuf::from(raw);
                i += 2;
            }
            other if other.starts_with("--") => {
                bail!("ferris-runner warm-restore does not take {other:?}; expected [--socket <PATH>] <JOB_TYPE>");
            }
            other => {
                positional.push(other.to_string());
                i += 1;
            }
        }
    }
    let [job_type] = positional.as_slice() else {
        bail!("ferris-runner warm-restore takes [--socket <PATH>] <JOB_TYPE>");
    };
    validate_job_type(job_type)?;
    Ok((socket_path, job_type.clone()))
}

fn write_response(stream: &mut UnixStream, response: &RestoreResponse) {
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
    if let Ok(mut payload) = serde_json::to_vec(response) {
        payload.push(b'\n');
        let _ = stream.write_all(&payload);
        let _ = stream.flush();
    }
    let _ = stream.shutdown(Shutdown::Both);
}

fn read_request(stream: &mut UnixStream) -> std::result::Result<RestoreRequest, RestoreResponse> {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let mut limited = BufReader::new(stream.take((MAX_REQUEST_BYTES as u64) + 1));
    let mut line = String::new();
    match limited.read_line(&mut line) {
        Ok(0) => return Err(RestoreResponse::bad_request("empty request")),
        Ok(n) if n > MAX_REQUEST_BYTES => {
            return Err(RestoreResponse::bad_request("request exceeds 4096 bytes"));
        }
        Ok(_) => {}
        Err(e) => return Err(RestoreResponse::bad_request(format!("read error: {e}"))),
    }
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Err(RestoreResponse::bad_request("empty request"));
    }
    let req: RestoreRequest = serde_json::from_str(trimmed)
        .map_err(|e| RestoreResponse::bad_request(format!("invalid JSON request: {e}")))?;
    validate_job_type(&req.job_type).map_err(|e| RestoreResponse::bad_request(e.to_string()))?;
    Ok(req)
}

fn bind_socket(socket_path: &Path, mode: u32, gid: Option<u32>) -> Result<UnixListener> {
    if let Some(parent) = socket_path.parent() {
        if !parent.as_os_str().is_empty() {
            let created = !parent.exists();
            if created {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("creating socket directory {}", parent.display()))?;
            }
            if let Some(gid) = gid {
                chown(parent, None, Some(gid)).with_context(|| {
                    format!(
                        "setting group {gid} on socket directory {}",
                        parent.display()
                    )
                })?;
                std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o750))
                    .with_context(|| {
                        format!(
                            "setting permissions on socket directory {}",
                            parent.display()
                        )
                    })?;
            } else if created {
                std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o750))
                    .with_context(|| {
                        format!(
                            "setting permissions on socket directory {}",
                            parent.display()
                        )
                    })?;
            }
        }
    }
    if std::fs::symlink_metadata(socket_path).is_ok() {
        std::fs::remove_file(socket_path)
            .with_context(|| format!("removing stale socket {}", socket_path.display()))?;
    }
    let listener = UnixListener::bind(socket_path)
        .with_context(|| format!("binding Unix socket {}", socket_path.display()))?;
    if let Some(gid) = gid {
        chown(socket_path, None, Some(gid))
            .with_context(|| format!("setting group {gid} on {}", socket_path.display()))?;
    }
    std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(mode))
        .with_context(|| format!("setting permissions on {}", socket_path.display()))?;
    listener
        .set_nonblocking(true)
        .context("setting Unix socket nonblocking")?;
    Ok(listener)
}

/// Runs the one-shot Unix socket server until a single restore finishes (or
/// `shutdown` is triggered), then unlinks the socket immediately.
pub fn serve_one_shot<F>(
    socket_path: &Path,
    socket_mode: u32,
    socket_gid: Option<u32>,
    exit_after_restore: bool,
    restorer: F,
) -> Result<()>
where
    F: FnOnce(String) -> Result<WarmOutcome> + Send + 'static,
{
    let listener = bind_socket(socket_path, socket_mode, socket_gid)?;
    let state = Arc::new(AtomicU8::new(STATE_IDLE));
    let mut restorer = Some(restorer);
    let mut pending_restore: Option<(UnixStream, mpsc::Receiver<RestoreResponse>)> = None;

    loop {
        if let Some((mut stream, rx)) = pending_restore.take() {
            match rx.try_recv() {
                Ok(response) => {
                    state.store(STATE_DONE, Ordering::Release);
                    let _ = std::fs::remove_file(socket_path);
                    write_response(&mut stream, &response);
                    drop(listener);
                    if !exit_after_restore {
                        park_until_shutdown();
                    }
                    return Ok(());
                }
                Err(mpsc::TryRecvError::Empty) => {
                    pending_restore = Some((stream, rx));
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    state.store(STATE_DONE, Ordering::Release);
                    let _ = std::fs::remove_file(socket_path);
                    write_response(
                        &mut stream,
                        &RestoreResponse::internal_error(
                            "restore worker terminated unexpectedly".to_string(),
                        ),
                    );
                    drop(listener);
                    if !exit_after_restore {
                        park_until_shutdown();
                    }
                    return Ok(());
                }
            }
        }

        if SHUTDOWN_REQUESTED.load(Ordering::SeqCst) && pending_restore.is_none() {
            state.store(STATE_DONE, Ordering::Release);
            let _ = std::fs::remove_file(socket_path);
            return Ok(());
        }

        match listener.accept() {
            Ok((mut stream, _)) => {
                if state.load(Ordering::Acquire) != STATE_IDLE {
                    write_response(&mut stream, &RestoreResponse::conflict());
                    continue;
                }
                let req = match read_request(&mut stream) {
                    Ok(req) => req,
                    Err(err_resp) => {
                        write_response(&mut stream, &err_resp);
                        continue;
                    }
                };
                if state
                    .compare_exchange(
                        STATE_IDLE,
                        STATE_RESTORING,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_err()
                {
                    write_response(&mut stream, &RestoreResponse::conflict());
                    continue;
                }
                let Some(run_restore) = restorer.take() else {
                    state.store(STATE_DONE, Ordering::Release);
                    write_response(&mut stream, &RestoreResponse::conflict());
                    continue;
                };
                let (tx, rx) = mpsc::channel();
                std::thread::spawn(move || {
                    let response = match run_restore(req.job_type) {
                        Ok(WarmOutcome::Restored { workspace }) => RestoreResponse::ok(workspace),
                        Ok(WarmOutcome::Cold(reason)) => RestoreResponse::cold(reason),
                        Err(e) => RestoreResponse::internal_error(format!("{e:#}")),
                    };
                    let _ = tx.send(response);
                });
                pending_restore = Some((stream, rx));
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(ACCEPT_POLL_INTERVAL);
            }
            Err(e) => {
                state.store(STATE_DONE, Ordering::Release);
                let _ = std::fs::remove_file(socket_path);
                return Err(e).context("accepting connection on warm-helper socket");
            }
        }
    }
}

fn park_until_shutdown() {
    while !SHUTDOWN_REQUESTED.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Entrypoint for `ferris-runner warm-helper` on Linux.
#[cfg(target_os = "linux")]
pub fn run_helper(args: &[String]) -> Result<()> {
    let config = parse_helper_args(args, rbe_core::env::non_empty)?;
    let token = read_owner_only_token(&config.token_file)?;
    install_shutdown_handlers();
    let repo = config.repo.clone();
    let lazy = config.lazy_blocks;
    eprintln!(
        "ferris: warm-helper listening on {} for {}",
        config.socket_path.display(),
        config.repo
    );
    serve_one_shot(
        &config.socket_path,
        config.socket_mode,
        config.socket_gid,
        config.exit_after_restore,
        move |job_type| crate::job_warm::run_for_helper(&job_type, &repo, &token, lazy),
    )
}

/// Sends one restore request to `warm-helper` and returns the parsed response.
pub fn request_restore(socket_path: &Path, job_type: &str) -> Result<RestoreResponse> {
    validate_job_type(job_type)?;
    let mut stream = UnixStream::connect(socket_path)
        .with_context(|| format!("connecting to warm-helper socket {}", socket_path.display()))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    stream.set_read_timeout(Some(RESTORE_CLIENT_TIMEOUT))?;
    let mut payload = serde_json::to_vec(&RestoreRequest {
        job_type: job_type.to_string(),
    })?;
    payload.push(b'\n');
    stream.write_all(&payload)?;
    stream.flush()?;
    stream.shutdown(Shutdown::Write)?;

    let mut line = String::new();
    let mut reader = BufReader::new(stream.take((MAX_REQUEST_BYTES as u64) + 1));
    let read = reader
        .read_line(&mut line)
        .context("reading response from warm-helper")?;
    if read == 0 {
        bail!("warm-helper closed the connection without a response");
    }
    serde_json::from_str(line.trim()).context("parsing warm-helper JSON response")
}

/// Entrypoint for `ferris-runner warm-restore`.
pub fn run_restore(args: &[String]) -> Result<()> {
    let (socket_path, job_type) = parse_restore_args(args, rbe_core::env::non_empty)?;
    let response = request_restore(&socket_path, &job_type)?;
    match response.code {
        200 => {
            let workspace = response.workspace.as_deref().unwrap_or("");
            eprintln!("ferris: warm-helper restored {job_type} (workspace {workspace})");
            Ok(())
        }
        404 => {
            let reason = response
                .error
                .as_deref()
                .unwrap_or("no warm image available");
            eprintln!("ferris: {reason}; this job starts cold");
            Ok(())
        }
        code => {
            let detail = response
                .error
                .as_deref()
                .unwrap_or(response.status.as_str());
            bail!("warm-helper rejected {job_type} with {code}: {detail}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn send_raw(socket_path: &Path, payload: &str) -> RestoreResponse {
        let mut stream = UnixStream::connect(socket_path).expect("connect to socket");
        stream.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream.write_all(payload.as_bytes()).unwrap();
        stream.flush().unwrap();
        let _ = stream.shutdown(Shutdown::Write);
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).unwrap();
        serde_json::from_str(line.trim()).expect("valid JSON response")
    }

    fn wait_for_socket(path: &Path) {
        for _ in 0..200 {
            if path.exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("socket {} never appeared", path.display());
    }

    #[test]
    fn job_type_validation_enforces_strict_pattern() {
        for valid in ["a", "0", "react", "shadcn_ui", "build-123", &"a".repeat(64)] {
            assert!(validate_job_type(valid).is_ok(), "{valid:?} must be valid");
        }
        for invalid in [
            "",
            "-leading-dash",
            "_leading_under",
            "Upper",
            "has space",
            "../escape",
            "a/b",
            "job:build",
            "job.name",
            "job\n",
            &"a".repeat(65),
        ] {
            assert!(
                validate_job_type(invalid).is_err(),
                "{invalid:?} must be rejected"
            );
        }
    }

    #[test]
    fn token_file_enforces_owner_only_permissions_and_non_empty() {
        let dir = tempfile::tempdir().unwrap();
        let ok_file = dir.path().join("token");
        std::fs::write(&ok_file, "secret-token\n").unwrap();
        std::fs::set_permissions(&ok_file, std::fs::Permissions::from_mode(0o400)).unwrap();
        assert_eq!(read_owner_only_token(&ok_file).unwrap(), "secret-token");

        let loose = dir.path().join("loose");
        std::fs::write(&loose, "secret\n").unwrap();
        std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_owner_only_token(&loose).is_err());

        let group_read = dir.path().join("group");
        std::fs::write(&group_read, "secret\n").unwrap();
        std::fs::set_permissions(&group_read, std::fs::Permissions::from_mode(0o440)).unwrap();
        assert!(read_owner_only_token(&group_read).is_err());

        let empty = dir.path().join("empty");
        std::fs::write(&empty, "  \n").unwrap();
        std::fs::set_permissions(&empty, std::fs::Permissions::from_mode(0o400)).unwrap();
        assert!(read_owner_only_token(&empty).is_err());
    }

    #[test]
    fn parse_helper_args_requires_repo_and_rejects_world_socket_mode() {
        let none = |_: &str| None;
        assert!(parse_helper_args(&[], none).is_err());
        let ok = parse_helper_args(
            &[
                "--repo".into(),
                "https://github.com/org/repo".into(),
                "--socket".into(),
                "/tmp/r.sock".into(),
                "--token-file".into(),
                "/tmp/tok".into(),
                "--socket-mode".into(),
                "0660".into(),
                "--socket-gid".into(),
                "1000".into(),
                "--lazy".into(),
                "--exit-after-restore".into(),
            ],
            none,
        )
        .unwrap();
        assert_eq!(ok.repo, "https://github.com/org/repo");
        assert_eq!(ok.socket_path, PathBuf::from("/tmp/r.sock"));
        assert_eq!(ok.token_file, PathBuf::from("/tmp/tok"));
        assert_eq!(ok.socket_mode, 0o660);
        assert_eq!(ok.socket_gid, Some(1000));
        assert!(ok.lazy_blocks);
        assert!(ok.exit_after_restore);

        assert!(parse_helper_args(
            &[
                "--repo".into(),
                "https://github.com/org/repo".into(),
                "--socket-mode".into(),
                "0666".into(),
            ],
            none,
        )
        .is_err());
    }

    #[test]
    fn one_shot_server_rejects_invalid_and_concurrent_requests_and_unlinks_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("restore.sock");
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();

        let server_sock = sock.clone();
        let server = std::thread::spawn(move || {
            serve_one_shot(&server_sock, 0o660, None, true, move |job_type| {
                entered_tx.send(job_type.clone()).unwrap();
                release_rx.recv().unwrap();
                Ok(WarmOutcome::Restored {
                    workspace: format!("/scratch/{job_type}"),
                })
            })
        });

        wait_for_socket(&sock);
        let mode = std::fs::metadata(&sock).unwrap().mode() & 0o777;
        assert_eq!(mode, 0o660);

        let bad_chars = send_raw(&sock, "{\"job_type\":\"../escape\"}\n");
        assert_eq!(bad_chars.code, 400);

        let extra_field = send_raw(
            &sock,
            "{\"job_type\":\"react\",\"repo\":\"https://evil.example/repo\"}\n",
        );
        assert_eq!(extra_field.code, 400);

        let malformed = send_raw(&sock, "not json\n");
        assert_eq!(malformed.code, 400);

        let first_sock = sock.clone();
        let first_client = std::thread::spawn(move || request_restore(&first_sock, "react"));

        assert_eq!(
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            "react"
        );

        let concurrent = request_restore(&sock, "shadcn").unwrap();
        assert_eq!(concurrent.code, 409);
        assert_eq!(concurrent.status, "conflict");

        release_tx.send(()).unwrap();
        let first_resp = first_client.join().unwrap().unwrap();
        assert_eq!(first_resp.code, 200);
        assert_eq!(first_resp.status, "ok");
        assert_eq!(first_resp.workspace.as_deref(), Some("/scratch/react"));

        server.join().unwrap().unwrap();
        assert!(
            !sock.exists(),
            "restore.sock must be unlinked immediately after restore"
        );
        assert!(request_restore(&sock, "react").is_err());
    }

    #[test]
    fn cold_and_error_outcomes_still_unlink_socket() {
        for (cold, expected_code) in [(true, 404u16), (false, 500u16)] {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("restore.sock");
            let server_sock = sock.clone();
            let server = std::thread::spawn(move || {
                serve_one_shot(&server_sock, 0o660, None, true, move |job_type| {
                    if cold {
                        Ok(WarmOutcome::Cold(format!("no image for {job_type}")))
                    } else {
                        bail!("boom for {job_type}")
                    }
                })
            });
            wait_for_socket(&sock);
            let resp = request_restore(&sock, "react").unwrap();
            assert_eq!(resp.code, expected_code);
            server.join().unwrap().unwrap();
            assert!(
                !sock.exists(),
                "socket must be unlinked on code {expected_code}"
            );
        }
    }

    #[test]
    fn bind_socket_hardens_parent_dir_cleans_dangling_symlink_and_applies_gid() {
        let root = tempfile::tempdir().unwrap();

        let created_dir = root.path().join("fresh");
        let created_sock = created_dir.join("restore.sock");
        let _l1 = bind_socket(&created_sock, 0o660, None).unwrap();
        assert_eq!(
            std::fs::metadata(&created_dir).unwrap().mode() & 0o777,
            0o750
        );
        assert_eq!(
            std::fs::metadata(&created_sock).unwrap().mode() & 0o777,
            0o660
        );

        let symlink_sock = created_dir.join("dangling.sock");
        std::os::unix::fs::symlink(root.path().join("does-not-exist"), &symlink_sock).unwrap();
        assert!(std::fs::symlink_metadata(&symlink_sock).is_ok());
        assert!(!symlink_sock.exists());
        let _l2 = bind_socket(&symlink_sock, 0o660, None).unwrap();
        assert_eq!(
            std::fs::symlink_metadata(&symlink_sock).unwrap().mode() & 0o777,
            0o660
        );

        let existing_dir = root.path().join("emptydir");
        std::fs::create_dir(&existing_dir).unwrap();
        std::fs::set_permissions(&existing_dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert_eq!(
            std::fs::metadata(&existing_dir).unwrap().mode() & 0o777,
            0o777
        );
        let egid = std::fs::metadata(&existing_dir).unwrap().gid();
        let existing_sock = existing_dir.join("restore.sock");
        let _l3 = bind_socket(&existing_sock, 0o660, Some(egid)).unwrap();
        let parent_meta = std::fs::metadata(&existing_dir).unwrap();
        assert_eq!(parent_meta.mode() & 0o777, 0o750);
        assert_eq!(parent_meta.gid(), egid);
        let sock_meta = std::fs::metadata(&existing_sock).unwrap();
        assert_eq!(sock_meta.mode() & 0o777, 0o660);
        assert_eq!(sock_meta.gid(), egid);
    }
}
