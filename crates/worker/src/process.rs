//! Runs the command of one action as a child process.
//!
//! The child gets exactly the environment and working directory it is
//! given, runs in its own process group, and is bounded by a timeout and a
//! cancellation signal. Whatever ends it, the whole group is killed
//! afterwards, so a background child can neither outlive the action nor
//! hold its stdout open. With [`ProcessSpec::isolate_network`] it runs in
//! network namespace of its own, with loopback only. With
//! [`ProcessSpec::sandbox`] it runs under bubblewrap and sees only the system
//! directories and its own execution directory. Its stdout and stderr go to
//! files, of which at most [`ProcessSpec::capture_limit`] bytes each are
//! kept: memory stays flat whatever the action prints.

use std::ffi::OsString;
use std::future::Future;
use std::os::fd::RawFd;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tracing::warn;

/// `PATH` of a command whose environment does not set one.
pub const DEFAULT_PATH: &str = "/usr/local/bin:/usr/bin:/bin";

/// Default path to macOS's Seatbelt launcher.
pub const DEFAULT_SANDBOX_EXEC: &str = "/usr/bin/sandbox-exec";

/// What to run and under which conditions.
#[derive(Debug, Clone)]
pub struct ProcessSpec {
    pub program: String,
    pub args: Vec<String>,
    /// The complete environment; nothing is inherited from the worker.
    pub env: Vec<(String, String)>,
    pub working_dir: PathBuf,
    pub timeout: Duration,
    /// Run without network: only a loopback interface is visible.
    pub isolate_network: bool,
    /// Run under a per-action sandbox instead of directly in the worker's
    /// environment.
    pub sandbox: Option<Sandbox>,
    /// Where stdout and stderr are written; created or replaced.
    pub stdout_path: PathBuf,
    pub stderr_path: PathBuf,
    /// Bytes of each stream kept; the rest is read and dropped, so the
    /// process never blocks on a full pipe, and a notice closes the file.
    pub capture_limit: u64,
    /// An open descriptor of the cgroup directory to enter directly at
    /// `clone3(CLONE_INTO_CGROUP)` time; falls back to [`Self::cgroup_procs`]
    /// when `None` or unsupported by the kernel.
    pub cgroup_dir: Option<RawFd>,
    /// An open `cgroup.procs` of the cgroup the process runs in, which the
    /// child writes to before `exec`; the worker's cgroup when `None`.
    pub cgroup_procs: Option<RawFd>,
}

/// Paths an action sees read-only when they exist on the worker; a symlink is
/// reproduced as the same symlink, so merged-`/usr` layouts keep working.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const SYSTEM_PATHS: [&str; 10] = [
    "/usr", "/etc", "/opt", "/bin", "/sbin", "/lib", "/lib32", "/lib64", "/libx32", "/sys",
];

/// A per-action sandbox backend.
#[derive(Debug, Clone)]
pub enum Sandbox {
    /// Linux bubblewrap (`bwrap`) namespace sandbox.
    Bwrap(BwrapSandbox),
    /// macOS Seatbelt (`sandbox-exec`) profile sandbox.
    Seatbelt(SeatbeltSandbox),
}

/// A bubblewrap sandbox for one action: user, mount, IPC, UTS and cgroup
/// namespaces of its own, no capabilities, the [`SYSTEM_PATHS`] read-only,
/// `writable` read-write at its own path and `tmp` as `/tmp`. The rest of the
/// worker's filesystem (other executions, the blob cache, mounted secrets) is
/// not there. With [`ProcessSpec::isolate_network`] it also gets a network
/// namespace with loopback only.
///
/// `/proc` is the worker's, bound read-only: a container runtime masks parts
/// of it, and the kernel refuses a fresh procfs to a user namespace while
/// those masks exist. That is also why the PID namespace is shared: in a PID
/// namespace of its own, `/proc/<getpid()>` would name another process. The
/// action still cannot read other processes' `environ`, `mem` or `root`: they
/// live in another user namespace, where it has no capabilities. Signals do
/// not stop at a user namespace, though: with a [`BwrapSandbox::user`] of its
/// own, the action can signal neither the worker nor the other actions.
#[derive(Debug, Clone)]
pub struct BwrapSandbox {
    pub bwrap: PathBuf,
    pub writable: PathBuf,
    pub tmp: PathBuf,
    /// The uid and gid bubblewrap runs as, which the worker can only set as
    /// root; the action still sees itself as root. The worker's when `None`.
    pub user: Option<u32>,
}

impl BwrapSandbox {
    /// The bubblewrap options that precede the command.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    fn arguments(&self, isolate_network: bool, working_dir: &Path) -> Vec<OsString> {
        let mut args: Vec<OsString> = [
            "--unshare-user",
            "--unshare-ipc",
            "--unshare-uts",
            "--unshare-cgroup-try",
            "--cap-drop",
            "ALL",
            "--die-with-parent",
        ]
        .map(OsString::from)
        .into();
        if isolate_network {
            args.push("--unshare-net".into());
        }
        if self.user.is_some() {
            args.extend(["--uid", "0", "--gid", "0"].map(OsString::from));
        }
        for path in SYSTEM_PATHS {
            match std::fs::symlink_metadata(path) {
                Ok(metadata) if metadata.is_symlink() => {
                    if let Ok(target) = std::fs::read_link(path) {
                        args.extend(["--symlink".into(), target.into(), path.into()]);
                    }
                }
                Ok(_) => args.extend(["--ro-bind".into(), path.into(), path.into()]),
                Err(_) => {}
            }
        }
        args.extend(["--ro-bind", "/proc", "/proc", "--dev", "/dev", "--bind"].map(OsString::from));
        args.extend([self.tmp.clone().into(), "/tmp".into(), "--bind".into()]);
        args.extend([self.writable.clone().into(), self.writable.clone().into()]);
        args.extend(["--chdir".into(), working_dir.into(), "--".into()]);
        args
    }
}

/// A macOS Seatbelt (`/usr/bin/sandbox-exec`) sandbox for one action.
///
/// The generated profile denies operations by default, allows reads and limits
/// writes to the canonicalized `writable` execution directory, `tmp` directory,
/// and standard null devices. Network access is permitted only when
/// [`ProcessSpec::isolate_network`] is `false`. The profile written at
/// `profile_path` is removed unconditionally when the action finishes, times
/// out, is cancelled, or fails to spawn.
#[derive(Debug, Clone)]
pub struct SeatbeltSandbox {
    pub sandbox_exec: PathBuf,
    pub writable: PathBuf,
    pub tmp: PathBuf,
    pub profile_path: PathBuf,
}

impl SeatbeltSandbox {
    /// Renders the Seatbelt TinyScheme profile for canonicalized `writable`
    /// and `tmp` paths.
    pub fn render_profile(&self, isolate_network: bool) -> std::io::Result<String> {
        let canonical_writable = std::fs::canonicalize(&self.writable)?;
        let canonical_tmp = std::fs::canonicalize(&self.tmp)?;
        render_seatbelt_profile(&canonical_writable, &canonical_tmp, isolate_network)
    }

    #[cfg(target_os = "macos")]
    fn write_profile(&self, isolate_network: bool) -> std::io::Result<ProfileGuard> {
        let profile = self.render_profile(isolate_network)?;
        if let Some(parent) = self.profile_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        std::fs::write(&self.profile_path, profile)?;
        Ok(ProfileGuard(self.profile_path.clone()))
    }
}

/// Escapes `path` as a TinyScheme string literal body for Seatbelt profiles,
/// rejecting non-UTF-8 paths and control characters that could break quoting.
fn escape_seatbelt_string(path: &Path) -> std::io::Result<String> {
    let text = path.to_str().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "seatbelt path is not valid UTF-8",
        )
    })?;
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\0' | '\n' | '\r' => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "seatbelt path contains a control character",
                ));
            }
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            other => escaped.push(other),
        }
    }
    Ok(escaped)
}

/// Builds the Seatbelt profile text for already-canonicalized paths.
fn render_seatbelt_profile(
    canonical_writable: &Path,
    canonical_tmp: &Path,
    isolate_network: bool,
) -> std::io::Result<String> {
    let writable = escape_seatbelt_string(canonical_writable)?;
    let tmp = escape_seatbelt_string(canonical_tmp)?;
    let mut profile = format!(
        "(version 1)\n\
         (deny default)\n\
         (allow process*)\n\
         (allow signal (target same-sandbox))\n\
         (allow sysctl-read)\n\
         (allow file-read*)\n\
         (allow file-write*\n\
           (subpath \"{writable}\")\n\
           (subpath \"{tmp}\")\n\
           (literal \"/dev/null\")\n\
           (literal \"/dev/zero\")\n\
           (literal \"/dev/dtracehelper\"))\n\
         (allow mach-lookup)\n\
         (allow ipc-posix-shm*)\n"
    );
    if !isolate_network {
        profile.push_str("(allow network*)\n");
    }
    Ok(profile)
}

/// Removes the generated Seatbelt profile file whenever dropped.
struct ProfileGuard(PathBuf);

impl Drop for ProfileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// One output stream of the process, as kept on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Captured {
    pub path: PathBuf,
    /// Bytes in the file, the truncation notice included.
    pub size: u64,
    /// Bytes the process wrote; more than were kept when it was truncated.
    pub written: u64,
}

impl Captured {
    pub fn truncated(&self) -> bool {
        self.written > self.size
    }

    /// The kept bytes; none when the file could not be created.
    pub async fn read(&self) -> std::io::Result<Vec<u8>> {
        match tokio::fs::read(&self.path).await {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            read => read,
        }
    }
}

/// How the process ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Termination {
    Exited(i32),
    Signaled(i32),
    TimedOut,
    Cancelled,
}

/// The end of a process and everything it wrote.
#[derive(Debug)]
pub struct ProcessOutcome {
    pub termination: Termination,
    pub stdout: Captured,
    pub stderr: Captured,
    pub duration: Duration,
    pub spawn_duration: Duration,
    pub wait_duration: Duration,
    pub drain_duration: Duration,
}

impl ProcessOutcome {
    /// The exit code reported to the client: the process's own, `128 + n`
    /// for signal `n` (the shell convention Bazel also uses), and `-1` when
    /// the worker ended it.
    pub fn exit_code(&self) -> i32 {
        match self.termination {
            Termination::Exited(code) => code,
            Termination::Signaled(signal) => 128 + signal,
            Termination::TimedOut | Termination::Cancelled => -1,
        }
    }
}

/// How long the output pipes may stay open once the process group is gone:
/// a descendant that left the group (`setsid`, job control) and inherited
/// stdout or stderr keeps them open after the group is killed, and waiting
/// for their end would hold the worker slot for as long as it lives.
const STDIO_DRAIN: Duration = Duration::from_secs(5);

enum SpawnedChild {
    Tokio(tokio::process::Child),
    #[cfg(target_os = "linux")]
    Pidfd(clone_cgroup::PidfdChild),
}

impl SpawnedChild {
    fn group_id(&self) -> Option<i32> {
        match self {
            Self::Tokio(child) => child.id().and_then(|id| i32::try_from(id).ok()),
            #[cfg(target_os = "linux")]
            Self::Pidfd(child) => Some(child.pid()),
        }
    }

    async fn wait(&mut self) -> std::io::Result<ExitStatus> {
        match self {
            Self::Tokio(child) => child.wait().await,
            #[cfg(target_os = "linux")]
            Self::Pidfd(child) => child.wait().await,
        }
    }
}

struct SpawnedProcess {
    child: SpawnedChild,
    stdout: tokio::task::JoinHandle<Captured>,
    stderr: tokio::task::JoinHandle<Captured>,
    _profile_guard: Option<ProfileGuard>,
}

fn spawn_via_command(spec: &ProcessSpec) -> std::io::Result<SpawnedProcess> {
    let (mut command, profile_guard) = match &spec.sandbox {
        Some(Sandbox::Bwrap(sandbox)) => {
            #[cfg(target_os = "linux")]
            {
                let mut command = Command::new(&sandbox.bwrap);
                command
                    .args(sandbox.arguments(spec.isolate_network, &spec.working_dir))
                    .arg(&spec.program);
                if let Some(user) = sandbox.user {
                    command.uid(user).gid(user);
                }
                (command, None)
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = sandbox;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "bubblewrap sandbox is only supported on Linux",
                ));
            }
        }
        Some(Sandbox::Seatbelt(sandbox)) => {
            #[cfg(target_os = "macos")]
            {
                let guard = sandbox.write_profile(spec.isolate_network)?;
                let mut command = Command::new(&sandbox.sandbox_exec);
                command
                    .arg("-f")
                    .arg(&sandbox.profile_path)
                    .arg("--")
                    .arg(&spec.program);
                (command, Some(guard))
            }
            #[cfg(not(target_os = "macos"))]
            {
                let _ = sandbox;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "Seatbelt sandbox is only supported on macOS",
                ));
            }
        }
        None => (Command::new(&spec.program), None),
    };
    command
        .args(&spec.args)
        .env_clear()
        .envs(spec.env.iter().map(|(name, value)| (name, value)))
        .current_dir(&spec.working_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true);
    if let Some(procs) = spec.cgroup_procs {
        join_cgroup(&mut command, procs);
    }
    if spec.isolate_network && spec.sandbox.is_none() {
        isolate_network(&mut command)?;
    }
    let mut child = {
        let _starting = crate::fork_lock::starting();
        command.spawn()?
    };
    let stdout = tokio::spawn(capture(
        child.stdout.take(),
        spec.stdout_path.clone(),
        spec.capture_limit,
    ));
    let stderr = tokio::spawn(capture(
        child.stderr.take(),
        spec.stderr_path.clone(),
        spec.capture_limit,
    ));
    Ok(SpawnedProcess {
        child: SpawnedChild::Tokio(child),
        stdout,
        stderr,
        _profile_guard: profile_guard,
    })
}

fn spawn_process(spec: &ProcessSpec) -> std::io::Result<SpawnedProcess> {
    #[cfg(target_os = "linux")]
    if let Some(cgroup_dir) = spec.cgroup_dir {
        match clone_cgroup::spawn(spec, cgroup_dir) {
            Ok(mut child) => {
                let stdout = tokio::spawn(capture(
                    child.take_stdout(),
                    spec.stdout_path.clone(),
                    spec.capture_limit,
                ));
                let stderr = tokio::spawn(capture(
                    child.take_stderr(),
                    spec.stderr_path.clone(),
                    spec.capture_limit,
                ));
                return Ok(SpawnedProcess {
                    child: SpawnedChild::Pidfd(child),
                    stdout,
                    stderr,
                    _profile_guard: None,
                });
            }
            Err(clone_cgroup::SpawnError::Fallback(err)) => {
                tracing::debug!(
                    "clone3(CLONE_INTO_CGROUP) unavailable ({}), falling back to cgroup.procs",
                    err
                );
            }
            Err(clone_cgroup::SpawnError::Io(err)) => return Err(err),
        }
    }
    spawn_via_command(spec)
}

/// Runs `spec` until it exits, its timeout expires, or `cancel` resolves.
///
/// # Errors
///
/// When the process cannot be spawned (missing program, bad working
/// directory, network isolation unavailable) or waiting on it fails. Under a
/// sandbox, the sandbox launcher is what is spawned: a sandbox it cannot set
/// up, or a program missing inside it, surfaces as a non-zero exit code with
/// the launcher's reason on stderr.
pub async fn run(
    spec: ProcessSpec,
    cancel: impl Future<Output = ()>,
) -> std::io::Result<ProcessOutcome> {
    let started = Instant::now();
    let SpawnedProcess {
        mut child,
        stdout,
        stderr,
        _profile_guard,
    } = spawn_process(&spec)?;
    let spawn_duration = started.elapsed();
    let group = child.group_id();

    let wait_started = Instant::now();
    tokio::pin!(cancel);
    let termination = tokio::select! {
        status = child.wait() => termination_of(status?),
        _ = tokio::time::sleep(spec.timeout) => Termination::TimedOut,
        _ = &mut cancel => Termination::Cancelled,
    };
    kill_group(group);
    let _ = child.wait().await;
    let wait_duration = wait_started.elapsed();

    let drain_started = Instant::now();
    let drained_by = tokio::time::Instant::now() + STDIO_DRAIN;
    let stdout = collect(stdout, &spec.stdout_path, drained_by).await;
    let stderr = collect(stderr, &spec.stderr_path, drained_by).await;
    let drain_duration = drain_started.elapsed();
    Ok(ProcessOutcome {
        termination,
        stdout,
        stderr,
        duration: started.elapsed(),
        spawn_duration,
        wait_duration,
        drain_duration,
    })
}

/// What a capture task kept, waiting for it until `deadline`. A pipe still
/// open by then belongs to a descendant that escaped the process group: the
/// task is aborted and the stream is what reached the file so far.
async fn collect(
    task: tokio::task::JoinHandle<Captured>,
    path: &Path,
    deadline: tokio::time::Instant,
) -> Captured {
    let abort = task.abort_handle();
    let kept = |size: u64| Captured {
        path: path.to_path_buf(),
        size,
        written: size,
    };
    match tokio::time::timeout_at(deadline, task).await {
        Ok(Ok(captured)) => captured,
        Ok(Err(_)) => kept(0),
        Err(_) => {
            abort.abort();
            warn!(
                "{} stayed open {:?} after the action ended: a process it started left its group and kept it",
                path.display(),
                STDIO_DRAIN
            );
            kept(tokio::fs::metadata(path).await.map_or(0, |m| m.len()))
        }
    }
}

/// Starts the child in user and network namespaces of its own, with the
/// loopback interface up so it can still serve and connect on localhost.
///
/// A pod without `CAP_SYS_ADMIN` cannot unshare a network namespace alone,
/// but can inside a new user namespace. That namespace maps the worker's
/// uid and gid to themselves, so files keep their owner and permissions.
/// Between fork and exec the hook only makes system calls on buffers
/// allocated before the fork, which is what `pre_exec` requires.
#[cfg(target_os = "linux")]
fn isolate_network(command: &mut Command) -> std::io::Result<()> {
    let uid = unsafe { libc::getuid() };
    let gid = unsafe { libc::getgid() };
    let uid_map = format!("{uid} {uid} 1");
    let gid_map = format!("{gid} {gid} 1");
    unsafe {
        command.pre_exec(move || {
            if libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNET) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            write_proc_file(c"/proc/self/setgroups", b"deny")?;
            write_proc_file(c"/proc/self/uid_map", uid_map.as_bytes())?;
            write_proc_file(c"/proc/self/gid_map", gid_map.as_bytes())?;
            bring_loopback_up()
        });
    }
    Ok(())
}

/// Moves the child into the cgroup whose `cgroup.procs` is `procs` before
/// anything else runs in it, bubblewrap included. The hook only writes to a
/// descriptor opened before the fork.
#[cfg(target_os = "linux")]
fn join_cgroup(command: &mut Command, procs: RawFd) {
    unsafe {
        command.pre_exec(move || {
            if libc::write(procs, b"0".as_ptr().cast(), 1) != 1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(not(target_os = "linux"))]
fn join_cgroup(_: &mut Command, _: RawFd) {}

#[cfg(not(target_os = "linux"))]
fn isolate_network(_: &mut Command) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "network isolation needs Linux namespaces",
    ))
}

#[cfg(target_os = "linux")]
unsafe fn write_proc_file(path: &std::ffi::CStr, content: &[u8]) -> std::io::Result<()> {
    let fd = libc::open(path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC);
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let written = libc::write(fd, content.as_ptr().cast(), content.len());
    let result = if written == content.len() as isize {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    };
    libc::close(fd);
    result
}

#[cfg(target_os = "linux")]
unsafe fn bring_loopback_up() -> std::io::Result<()> {
    let fd = libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0);
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let mut request: libc::ifreq = std::mem::zeroed();
    for (slot, byte) in request.ifr_name.iter_mut().zip(b"lo") {
        *slot = *byte as libc::c_char;
    }
    let mut result = Ok(());
    if libc::ioctl(fd, libc::SIOCGIFFLAGS as _, &mut request) < 0 {
        result = Err(std::io::Error::last_os_error());
    } else {
        request.ifr_ifru.ifru_flags |= libc::IFF_UP as libc::c_short;
        if libc::ioctl(fd, libc::SIOCSIFFLAGS as _, &request) < 0 {
            result = Err(std::io::Error::last_os_error());
        }
    }
    libc::close(fd);
    result
}

/// Size of each read from a child's pipe.
const CAPTURE_CHUNK: usize = 64 * 1024;

/// Drains `pipe` into a new file at `path`, keeping its first `limit` bytes
/// and a notice of how many more it dropped. A file that cannot be written
/// stops keeping bytes, but the pipe is still drained to the end.
async fn capture(pipe: Option<impl AsyncRead + Unpin>, path: PathBuf, limit: u64) -> Captured {
    let mut file = match tokio::fs::File::create(&path).await {
        Ok(file) => Some(file),
        Err(e) => {
            warn!("Cannot capture output to {}: {}", path.display(), e);
            None
        }
    };
    let (mut kept, mut written) = (0u64, 0u64);
    if let Some(mut pipe) = pipe {
        let mut buffer = vec![0u8; CAPTURE_CHUNK];
        loop {
            let n = match pipe.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            written += n as u64;
            let room = limit.saturating_sub(kept).min(n as u64) as usize;
            if room == 0 {
                continue;
            }
            if let Some(f) = file.as_mut() {
                if let Err(e) = f.write_all(&buffer[..room]).await {
                    warn!("Stopped capturing output to {}: {}", path.display(), e);
                    file = None;
                    continue;
                }
                kept += room as u64;
            }
        }
    }
    if let Some(f) = file.as_mut() {
        if written > kept {
            let notice = format!("\n[Output truncated: kept {kept} of {written} bytes]\n");
            if f.write_all(notice.as_bytes()).await.is_ok() {
                kept += notice.len() as u64;
            }
        }
        let _ = f.flush().await;
    }
    Captured {
        path,
        size: kept,
        written,
    }
}

fn termination_of(status: ExitStatus) -> Termination {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => Termination::Exited(code),
        (None, Some(signal)) => Termination::Signaled(signal),
        (None, None) => Termination::Exited(-1),
    }
}

#[cfg(target_os = "linux")]
mod clone_cgroup {
    use super::{bring_loopback_up, write_proc_file, ProcessSpec, DEFAULT_PATH};
    use std::ffi::{CString, OsStr, OsString};
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;
    use tokio::io::unix::AsyncFd;
    use tokio::io::Interest;
    use tokio::net::unix::pipe::Receiver;

    const CLONE_PIDFD: u64 = 0x0000_1000;
    const CLONE_INTO_CGROUP: u64 = 0x0000_0002_0000_0000;

    /// Linux `struct clone_args` layout through the `cgroup` field (version 2).
    #[repr(C)]
    struct CloneArgs {
        flags: u64,
        pidfd: u64,
        child_tid: u64,
        parent_tid: u64,
        exit_signal: u64,
        stack: u64,
        stack_size: u64,
        tls: u64,
        set_tid: u64,
        set_tid_size: u64,
        cgroup: u64,
    }

    pub enum SpawnError {
        Fallback(io::Error),
        Io(io::Error),
    }

    /// Child process spawned directly into its action cgroup via `clone3` and
    /// watched via its `pidfd`.
    pub struct PidfdChild {
        pid: i32,
        pidfd: Option<AsyncFd<OwnedFd>>,
        exited: Option<ExitStatus>,
        stdout: Option<Receiver>,
        stderr: Option<Receiver>,
    }

    impl PidfdChild {
        pub fn pid(&self) -> i32 {
            self.pid
        }

        pub fn take_stdout(&mut self) -> Option<Receiver> {
            self.stdout.take()
        }

        pub fn take_stderr(&mut self) -> Option<Receiver> {
            self.stderr.take()
        }

        pub async fn wait(&mut self) -> io::Result<ExitStatus> {
            if let Some(status) = self.exited {
                return Ok(status);
            }
            let pidfd = self
                .pidfd
                .as_ref()
                .ok_or_else(|| io::Error::other("missing pidfd"))?;
            let status = reap_via_pidfd(self.pid, pidfd).await?;
            self.exited = Some(status);
            Ok(status)
        }
    }

    impl Drop for PidfdChild {
        fn drop(&mut self) {
            if self.exited.is_some() {
                return;
            }
            unsafe {
                libc::killpg(self.pid, libc::SIGKILL);
                libc::kill(self.pid, libc::SIGKILL);
            }
            let mut raw_status: libc::c_int = 0;
            if unsafe { libc::waitpid(self.pid, &mut raw_status, libc::WNOHANG) } == self.pid {
                self.exited = Some(ExitStatus::from_raw(raw_status));
                return;
            }
            if let (Some(pidfd), Ok(handle)) =
                (self.pidfd.take(), tokio::runtime::Handle::try_current())
            {
                let pid = self.pid;
                handle.spawn(async move {
                    let _ = reap_via_pidfd(pid, &pidfd).await;
                });
            }
        }
    }

    async fn reap_via_pidfd(pid: i32, pidfd: &AsyncFd<OwnedFd>) -> io::Result<ExitStatus> {
        loop {
            let mut raw_status: libc::c_int = 0;
            let waited = unsafe { libc::waitpid(pid, &mut raw_status, libc::WNOHANG) };
            if waited == pid {
                return Ok(ExitStatus::from_raw(raw_status));
            }
            if waited < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            let mut guard = pidfd.readable().await?;
            guard.clear_ready();
        }
    }

    fn cstring_bytes(bytes: &[u8]) -> io::Result<CString> {
        CString::new(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
    }

    fn pipe_cloexec() -> io::Result<(OwnedFd, OwnedFd)> {
        let mut fds = [0 as libc::c_int; 2];
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
    }

    fn open_dev_null() -> io::Result<OwnedFd> {
        let fd = unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    fn ensure_above_stdio(fd: OwnedFd) -> io::Result<OwnedFd> {
        if fd.as_raw_fd() > 2 {
            return Ok(fd);
        }
        let moved = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) };
        if moved < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { OwnedFd::from_raw_fd(moved) })
    }

    fn set_nonblocking(fd: RawFd) -> io::Result<()> {
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn resolve_candidates(program: &OsStr, env: &[(String, String)]) -> io::Result<Vec<CString>> {
        let bytes = program.as_bytes();
        if bytes.contains(&b'/') {
            return Ok(vec![cstring_bytes(bytes)?]);
        }
        let path_var = env
            .iter()
            .rev()
            .find(|(name, _)| name == "PATH")
            .map(|(_, value)| OsString::from(value))
            .or_else(|| std::env::var_os("PATH"))
            .unwrap_or_else(|| OsString::from(DEFAULT_PATH));
        let mut candidates = Vec::new();
        for dir in path_var.as_bytes().split(|&b| b == b':') {
            let mut full = Vec::with_capacity(dir.len() + 1 + bytes.len());
            if !dir.is_empty() {
                full.extend_from_slice(dir);
                full.push(b'/');
            }
            full.extend_from_slice(bytes);
            if let Ok(c) = CString::new(full) {
                candidates.push(c);
            }
        }
        if candidates.is_empty() {
            candidates.push(cstring_bytes(bytes)?);
        }
        Ok(candidates)
    }

    fn read_child_errno(err_r: RawFd) -> io::Result<Option<i32>> {
        let mut buf = [0u8; 4];
        let mut offset = 0usize;
        while offset < buf.len() {
            let n =
                unsafe { libc::read(err_r, buf[offset..].as_mut_ptr().cast(), buf.len() - offset) };
            if n == 0 {
                break;
            }
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            offset += n as usize;
        }
        if offset == 0 {
            Ok(None)
        } else if offset == buf.len() {
            Ok(Some(i32::from_ne_bytes(buf)))
        } else {
            Ok(Some(libc::EIO))
        }
    }

    fn reap_blocking(pid: i32) {
        let mut status: libc::c_int = 0;
        loop {
            let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
            if waited >= 0 || io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
    }

    unsafe fn child_errno() -> i32 {
        *libc::__errno_location()
    }

    unsafe fn fail_child(err_w: RawFd, errno: i32) -> ! {
        let bytes = errno.to_ne_bytes();
        let mut offset = 0usize;
        while offset < bytes.len() {
            let n = libc::write(err_w, bytes[offset..].as_ptr().cast(), bytes.len() - offset);
            if n > 0 {
                offset += n as usize;
            } else if n < 0 && child_errno() == libc::EINTR {
                continue;
            } else {
                break;
            }
        }
        libc::_exit(127);
    }

    unsafe fn dup2_retry(src: RawFd, dst: RawFd) -> i32 {
        loop {
            let res = libc::dup2(src, dst);
            if res >= 0 {
                return res;
            }
            if child_errno() != libc::EINTR {
                return -1;
            }
        }
    }

    /// Spawns `spec` directly inside `cgroup_dir` with `clone3(CLONE_INTO_CGROUP | CLONE_PIDFD)`.
    ///
    /// Entering the cgroup inside `copy_process` takes `cgroup_threadgroup_rwsem`
    /// only for reading and avoids the `synchronize_rcu()` stall that writing to
    /// `cgroup.procs` incurs after an idle gap.
    pub fn spawn(spec: &ProcessSpec, cgroup_dir: RawFd) -> Result<PidfdChild, SpawnError> {
        if cgroup_dir < 0 {
            return Err(SpawnError::Fallback(io::Error::from_raw_os_error(
                libc::EBADF,
            )));
        }

        let (exec_program, argv_os, user) = match &spec.sandbox {
            Some(super::Sandbox::Bwrap(sandbox)) => {
                let mut argv = vec![sandbox.bwrap.as_os_str().to_os_string()];
                argv.extend(sandbox.arguments(spec.isolate_network, &spec.working_dir));
                argv.push(OsString::from(&spec.program));
                argv.extend(spec.args.iter().map(OsString::from));
                (sandbox.bwrap.as_os_str().to_os_string(), argv, sandbox.user)
            }
            Some(super::Sandbox::Seatbelt(_)) => {
                return Err(SpawnError::Io(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "Seatbelt sandbox is only supported on macOS",
                )));
            }
            None => {
                let mut argv = Vec::with_capacity(1 + spec.args.len());
                argv.push(OsString::from(&spec.program));
                argv.extend(spec.args.iter().map(OsString::from));
                (OsString::from(&spec.program), argv, None)
            }
        };

        let candidates = resolve_candidates(&exec_program, &spec.env).map_err(SpawnError::Io)?;
        let candidate_ptrs: Vec<*const libc::c_char> =
            candidates.iter().map(|c| c.as_ptr()).collect();

        let argv_cstr: Vec<CString> = argv_os
            .iter()
            .map(|a| cstring_bytes(a.as_bytes()))
            .collect::<io::Result<_>>()
            .map_err(SpawnError::Io)?;
        let mut argv_ptrs: Vec<*const libc::c_char> =
            argv_cstr.iter().map(|c| c.as_ptr()).collect();
        argv_ptrs.push(std::ptr::null());

        let envp_cstr: Vec<CString> = spec
            .env
            .iter()
            .map(|(k, v)| cstring_bytes(format!("{k}={v}").as_bytes()))
            .collect::<io::Result<_>>()
            .map_err(SpawnError::Io)?;
        let mut envp_ptrs: Vec<*const libc::c_char> =
            envp_cstr.iter().map(|c| c.as_ptr()).collect();
        envp_ptrs.push(std::ptr::null());

        let cwd_cstr =
            cstring_bytes(spec.working_dir.as_os_str().as_bytes()).map_err(SpawnError::Io)?;

        let net_maps = if spec.isolate_network && spec.sandbox.is_none() {
            let uid = unsafe { libc::getuid() };
            let gid = unsafe { libc::getgid() };
            Some((format!("{uid} {uid} 1"), format!("{gid} {gid} 1")))
        } else {
            None
        };

        let devnull = open_dev_null().map_err(SpawnError::Io)?;
        let (stdout_r, stdout_w) = pipe_cloexec().map_err(SpawnError::Io)?;
        let (stderr_r, stderr_w) = pipe_cloexec().map_err(SpawnError::Io)?;
        let (err_r, err_w) = pipe_cloexec().map_err(SpawnError::Io)?;

        let devnull = ensure_above_stdio(devnull).map_err(SpawnError::Io)?;
        let stdout_w = ensure_above_stdio(stdout_w).map_err(SpawnError::Io)?;
        let stderr_w = ensure_above_stdio(stderr_w).map_err(SpawnError::Io)?;
        let err_w = ensure_above_stdio(err_w).map_err(SpawnError::Io)?;

        set_nonblocking(stdout_r.as_raw_fd()).map_err(SpawnError::Io)?;
        set_nonblocking(stderr_r.as_raw_fd()).map_err(SpawnError::Io)?;

        let devnull_fd = devnull.as_raw_fd();
        let stdout_w_fd = stdout_w.as_raw_fd();
        let stderr_w_fd = stderr_w.as_raw_fd();
        let err_w_fd = err_w.as_raw_fd();

        let starting = crate::fork_lock::starting();
        let mut pidfd_raw: libc::c_int = -1;
        let mut clone_args = CloneArgs {
            flags: CLONE_PIDFD | CLONE_INTO_CGROUP,
            pidfd: (&mut pidfd_raw as *mut libc::c_int) as usize as u64,
            child_tid: 0,
            parent_tid: 0,
            exit_signal: libc::SIGCHLD as u64,
            stack: 0,
            stack_size: 0,
            tls: 0,
            set_tid: 0,
            set_tid_size: 0,
            cgroup: cgroup_dir as u64,
        };

        let pid = unsafe {
            libc::syscall(
                libc::SYS_clone3,
                &mut clone_args as *mut CloneArgs,
                std::mem::size_of::<CloneArgs>(),
            )
        };

        if pid < 0 {
            drop(starting);
            let err = io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::ENOSYS | libc::EPERM | libc::EINVAL | libc::E2BIG | libc::EACCES) => {
                    Err(SpawnError::Fallback(err))
                }
                _ => Err(SpawnError::Io(err)),
            };
        }

        if pid == 0 {
            unsafe {
                if libc::setpgid(0, 0) != 0 {
                    fail_child(err_w_fd, child_errno());
                }
                libc::signal(libc::SIGPIPE, libc::SIG_DFL);
                if dup2_retry(devnull_fd, 0) < 0
                    || dup2_retry(stdout_w_fd, 1) < 0
                    || dup2_retry(stderr_w_fd, 2) < 0
                {
                    fail_child(err_w_fd, child_errno());
                }
                if libc::chdir(cwd_cstr.as_ptr()) != 0 {
                    fail_child(err_w_fd, child_errno());
                }
                if let Some(uid) = user {
                    if libc::syscall(libc::SYS_setgid, uid as libc::gid_t) != 0 {
                        fail_child(err_w_fd, child_errno());
                    }
                    if libc::syscall(libc::SYS_setuid, uid as libc::uid_t) != 0 {
                        fail_child(err_w_fd, child_errno());
                    }
                }
                if let Some((ref uid_map, ref gid_map)) = net_maps {
                    if libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNET) != 0 {
                        fail_child(err_w_fd, child_errno());
                    }
                    if let Err(e) = write_proc_file(c"/proc/self/setgroups", b"deny") {
                        fail_child(err_w_fd, e.raw_os_error().unwrap_or(libc::EIO));
                    }
                    if let Err(e) = write_proc_file(c"/proc/self/uid_map", uid_map.as_bytes()) {
                        fail_child(err_w_fd, e.raw_os_error().unwrap_or(libc::EIO));
                    }
                    if let Err(e) = write_proc_file(c"/proc/self/gid_map", gid_map.as_bytes()) {
                        fail_child(err_w_fd, e.raw_os_error().unwrap_or(libc::EIO));
                    }
                    if let Err(e) = bring_loopback_up() {
                        fail_child(err_w_fd, e.raw_os_error().unwrap_or(libc::EIO));
                    }
                }
                let mut first_eacces: Option<i32> = None;
                let mut last_err = libc::ENOENT;
                for &cand in &candidate_ptrs {
                    libc::execve(cand, argv_ptrs.as_ptr(), envp_ptrs.as_ptr());
                    let e = child_errno();
                    if candidate_ptrs.len() == 1 {
                        fail_child(err_w_fd, e);
                    }
                    match e {
                        libc::EACCES => {
                            if first_eacces.is_none() {
                                first_eacces = Some(e);
                            }
                        }
                        libc::ENOENT | libc::ENOTDIR => {
                            last_err = e;
                        }
                        other => fail_child(err_w_fd, other),
                    }
                }
                fail_child(err_w_fd, first_eacces.unwrap_or(last_err));
            }
        }

        let pid = pid as i32;
        let pidfd = unsafe { OwnedFd::from_raw_fd(pidfd_raw) };
        drop(devnull);
        drop(stdout_w);
        drop(stderr_w);
        drop(err_w);

        let child_err = read_child_errno(err_r.as_raw_fd());
        drop(err_r);
        drop(starting);

        match child_err {
            Ok(None) => {}
            Ok(Some(errno)) => {
                reap_blocking(pid);
                return Err(SpawnError::Io(io::Error::from_raw_os_error(errno)));
            }
            Err(e) => {
                unsafe {
                    libc::killpg(pid, libc::SIGKILL);
                    libc::kill(pid, libc::SIGKILL);
                }
                reap_blocking(pid);
                return Err(SpawnError::Io(e));
            }
        }

        let async_pidfd =
            match unsafe { AsyncFd::register_with_interest(pidfd, Interest::READABLE) } {
                Ok(fd) => fd,
                Err(e) => {
                    unsafe {
                        libc::killpg(pid, libc::SIGKILL);
                        libc::kill(pid, libc::SIGKILL);
                    }
                    reap_blocking(pid);
                    return Err(SpawnError::Io(e.into()));
                }
            };
        let stdout_rx = match Receiver::from_owned_fd(stdout_r) {
            Ok(rx) => rx,
            Err(e) => {
                unsafe {
                    libc::killpg(pid, libc::SIGKILL);
                    libc::kill(pid, libc::SIGKILL);
                }
                reap_blocking(pid);
                return Err(SpawnError::Io(e));
            }
        };
        let stderr_rx = match Receiver::from_owned_fd(stderr_r) {
            Ok(rx) => rx,
            Err(e) => {
                unsafe {
                    libc::killpg(pid, libc::SIGKILL);
                    libc::kill(pid, libc::SIGKILL);
                }
                reap_blocking(pid);
                return Err(SpawnError::Io(e));
            }
        };

        Ok(PidfdChild {
            pid,
            pidfd: Some(async_pidfd),
            exited: None,
            stdout: Some(stdout_rx),
            stderr: Some(stderr_rx),
        })
    }
}

/// Kills every process of the group led by the child. `killpg` takes only
/// integers and reports an unknown or already-exited group as `ESRCH`, which
/// is ignored, so the call is sound for any value.
fn kill_group(group: Option<i32>) {
    if let Some(group) = group {
        unsafe {
            libc::killpg(group, libc::SIGKILL);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::pending;

    fn bash(script: &str, timeout: Duration) -> ProcessSpec {
        ProcessSpec {
            program: "/bin/bash".to_string(),
            args: vec!["-c".to_string(), script.to_string()],
            env: vec![("PATH".to_string(), DEFAULT_PATH.to_string())],
            working_dir: std::env::temp_dir(),
            timeout,
            isolate_network: false,
            sandbox: None,
            stdout_path: scratch_file("out"),
            stderr_path: scratch_file("err"),
            capture_limit: 1 << 20,
            cgroup_dir: None,
            cgroup_procs: None,
        }
    }

    fn scratch_file(stream: &str) -> PathBuf {
        std::env::temp_dir().join(format!("process-test-{}.{stream}", uuid::Uuid::new_v4()))
    }

    const GENEROUS: Duration = Duration::from_secs(30);

    #[tokio::test]
    async fn the_exit_code_and_output_come_back() {
        let outcome = run(bash("echo out; echo err >&2; exit 3", GENEROUS), pending())
            .await
            .unwrap();
        assert_eq!(outcome.termination, Termination::Exited(3));
        assert_eq!(outcome.exit_code(), 3);
        assert_eq!(outcome.stdout.read().await.unwrap(), b"out\n");
        assert_eq!(outcome.stderr.read().await.unwrap(), b"err\n");
    }

    #[tokio::test]
    async fn the_timeout_kills_the_process_and_its_children() {
        let outcome = run(
            bash("sleep 60 & sleep 60", Duration::from_millis(200)),
            pending(),
        )
        .await
        .unwrap();
        assert_eq!(outcome.termination, Termination::TimedOut);
        assert_eq!(outcome.exit_code(), -1);
        assert!(
            outcome.duration < Duration::from_secs(10),
            "{:?}",
            outcome.duration
        );
    }

    #[tokio::test]
    async fn a_background_child_does_not_outlive_the_action() {
        let outcome = run(bash("sleep 60 & echo done", GENEROUS), pending())
            .await
            .unwrap();
        assert_eq!(outcome.termination, Termination::Exited(0));
        assert_eq!(outcome.stdout.read().await.unwrap(), b"done\n");
        assert!(
            outcome.duration < Duration::from_secs(10),
            "{:?}",
            outcome.duration
        );
    }

    #[tokio::test]
    async fn a_descendant_that_leaves_the_group_with_the_output_does_not_hold_the_slot() {
        let outcome = tokio::time::timeout(
            Duration::from_secs(20),
            run(
                bash("set -m; sleep 60 & echo started $!", GENEROUS),
                pending(),
            ),
        )
        .await
        .expect("run returns while the escaped descendant still holds stdout")
        .unwrap();

        let stdout = String::from_utf8(outcome.stdout.read().await.unwrap()).unwrap();
        let escaped: i32 = stdout
            .trim()
            .strip_prefix("started ")
            .and_then(|pid| pid.parse().ok())
            .unwrap_or_else(|| panic!("{stdout:?}"));
        unsafe {
            libc::kill(escaped, libc::SIGKILL);
        }
        assert_eq!(outcome.termination, Termination::Exited(0));
        assert!(
            outcome.duration < STDIO_DRAIN + Duration::from_secs(5),
            "{:?}",
            outcome.duration
        );
    }

    #[tokio::test]
    async fn cancellation_kills_the_process() {
        let outcome = run(
            bash("sleep 60", GENEROUS),
            tokio::time::sleep(Duration::from_millis(200)),
        )
        .await
        .unwrap();
        assert_eq!(outcome.termination, Termination::Cancelled);
        assert!(
            outcome.duration < Duration::from_secs(10),
            "{:?}",
            outcome.duration
        );
    }

    #[tokio::test]
    async fn a_signal_is_reported_as_128_plus_its_number() {
        let outcome = run(bash("kill -TERM $$", GENEROUS), pending())
            .await
            .unwrap();
        assert_eq!(outcome.termination, Termination::Signaled(libc::SIGTERM));
        assert_eq!(outcome.exit_code(), 128 + libc::SIGTERM);
    }

    #[tokio::test]
    async fn output_past_the_capture_limit_is_dropped_without_blocking_the_process() {
        let mut spec = bash("head -c 300000 /dev/zero; echo done >&2", GENEROUS);
        spec.capture_limit = 1000;

        let outcome = run(spec, pending()).await.unwrap();

        assert_eq!(outcome.termination, Termination::Exited(0));
        assert!(outcome.stdout.truncated());
        assert_eq!(outcome.stdout.written, 300_000);
        let kept = outcome.stdout.read().await.unwrap();
        assert_eq!(kept.len() as u64, outcome.stdout.size);
        assert!(kept[..1000].iter().all(|b| *b == 0));
        assert_eq!(
            &kept[1000..],
            b"\n[Output truncated: kept 1000 of 300000 bytes]\n"
        );
        assert_eq!(outcome.stderr.read().await.unwrap(), b"done\n");
        assert!(!outcome.stderr.truncated());
    }

    #[tokio::test]
    async fn the_environment_and_working_directory_are_exactly_the_given_ones() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut spec = bash("pwd; env | sort", GENEROUS);
        spec.env.push(("ONLY".to_string(), "this".to_string()));
        spec.working_dir = dir.path().to_path_buf();

        let outcome = run(spec, pending()).await.unwrap();
        let stdout = String::from_utf8(outcome.stdout.read().await.unwrap()).unwrap();
        let mut lines = stdout.lines();
        let pwd = std::fs::canonicalize(lines.next().unwrap()).unwrap();
        assert_eq!(pwd, std::fs::canonicalize(dir.path()).unwrap());
        let env: Vec<&str> = lines
            .filter(|l| !l.starts_with("PWD=") && !l.starts_with("SHLVL=") && !l.starts_with("_="))
            .collect();
        assert_eq!(env, vec!["ONLY=this", &format!("PATH={DEFAULT_PATH}")[..]]);
    }

    /// Namespaces need a privileged host (the CI pod), which a FerrisBuild
    /// worker is not; `RBE_PRIVILEGED_TESTS` opts in.
    #[cfg(target_os = "linux")]
    fn unprivileged() -> bool {
        std::env::var_os("RBE_PRIVILEGED_TESTS").is_none()
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_isolated_action_sees_only_a_working_loopback() {
        if unprivileged() {
            return;
        }
        let mut spec = bash(
            "tail -n +3 /proc/net/dev | cut -d: -f1 | tr -d ' '; cat /sys/class/net/lo/operstate /sys/class/net/lo/flags",
            GENEROUS,
        );
        spec.isolate_network = true;

        let outcome = run(spec, pending()).await.unwrap();
        let stdout = String::from_utf8(outcome.stdout.read().await.unwrap()).unwrap();
        let lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(lines[0], "lo", "{stdout}");
        assert_eq!(lines.len(), 3, "{stdout}");
        let flags = i64::from_str_radix(lines[2].trim_start_matches("0x"), 16).unwrap();
        assert_ne!(flags & i64::from(libc::IFF_UP), 0, "{stdout}");
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn network_isolation_is_refused_off_linux() {
        let mut spec = bash("true", GENEROUS);
        spec.isolate_network = true;
        assert!(run(spec, pending()).await.is_err());
    }

    /// A sandboxed `bash` with an execution directory and a sibling of it
    /// that the action must not see.
    #[cfg(target_os = "linux")]
    fn sandboxed(script: &str) -> (ProcessSpec, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        let exec = root.path().join("exec");
        std::fs::create_dir_all(exec.join(".tmp")).unwrap();
        std::fs::create_dir_all(root.path().join("other")).unwrap();
        std::fs::write(root.path().join("other/input"), "another action's").unwrap();
        let mut spec = bash(script, GENEROUS);
        spec.working_dir = exec.clone();
        spec.sandbox = Some(Sandbox::Bwrap(BwrapSandbox {
            bwrap: std::fs::canonicalize(std::env::var("RBE_TEST_BWRAP").expect("RBE_TEST_BWRAP"))
                .unwrap(),
            writable: exec.clone(),
            tmp: exec.join(".tmp"),
            user: None,
        }));
        (spec, root)
    }

    #[cfg(target_os = "linux")]
    fn set_bwrap_user(spec: &mut ProcessSpec, user: u32) {
        match spec.sandbox.as_mut() {
            Some(Sandbox::Bwrap(bwrap)) => bwrap.user = Some(user),
            other => panic!("expected bwrap sandbox, got {other:?}"),
        }
    }

    #[cfg(target_os = "linux")]
    async fn stdout_of(spec: ProcessSpec) -> String {
        let outcome = run(spec, pending()).await.unwrap();
        let stderr = String::from_utf8_lossy(&outcome.stderr.read().await.unwrap()).into_owned();
        assert_eq!(outcome.termination, Termination::Exited(0), "{stderr}");
        String::from_utf8(outcome.stdout.read().await.unwrap()).unwrap()
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_sandboxed_action_writes_only_its_execution_directory_and_tmp() {
        if unprivileged() {
            return;
        }
        let (spec, root) = sandboxed(
            "echo out > made; echo tmp > /tmp/made; pwd; \
             test -e ../other/input && echo sees-other; \
             touch /usr/made 2>/dev/null && echo wrote-usr; \
             grep CapEff /proc/self/status",
        );
        let exec = spec.working_dir.clone();

        let stdout = stdout_of(spec).await;
        assert_eq!(
            stdout,
            format!("{}\nCapEff:\t0000000000000000\n", exec.display())
        );
        assert_eq!(std::fs::read_to_string(exec.join("made")).unwrap(), "out\n");
        assert_eq!(
            std::fs::read_to_string(exec.join(".tmp/made")).unwrap(),
            "tmp\n"
        );
        assert!(root.path().join("other/input").exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_sandboxed_action_without_network_sees_only_a_working_loopback() {
        if unprivileged() {
            return;
        }
        let (mut spec, _root) = sandboxed("tail -n +3 /proc/net/dev | cut -d: -f1 | tr -d ' '");
        spec.isolate_network = true;

        assert_eq!(stdout_of(spec).await, "lo\n");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_isolated_action_cannot_reach_imds_or_external_ip() {
        if unprivileged() {
            return;
        }
        let script = r#"
for target in 169.254.169.254 1.1.1.1; do
  if (exec 3<>"/dev/tcp/${target}/80") 2>/dev/null; then
    echo "REACHED:${target}"
    exit 1
  fi
done
echo "BLOCKED"
"#;
        let (mut spec, _root) = sandboxed(script);
        spec.isolate_network = true;
        assert_eq!(stdout_of(spec).await, "BLOCKED\n");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn rootless_bwrap_runs_without_uid_mapping_or_cgroups_with_and_without_network() {
        if unprivileged() {
            return;
        }
        let caller_uid = unsafe { libc::getuid() };

        let (mut with_net, _root_net) = sandboxed(
            "id -u; echo ok > out.txt; echo tmp > /tmp/t.txt; \
             touch /usr/should-fail 2>/dev/null && echo WROTE_USR; echo DONE",
        );
        with_net.isolate_network = false;
        with_net.cgroup_dir = None;
        with_net.cgroup_procs = None;
        let exec = with_net.working_dir.clone();
        let stdout_net = stdout_of(with_net).await;
        assert_eq!(stdout_net, format!("{caller_uid}\nDONE\n"));
        assert_eq!(
            std::fs::read_to_string(exec.join("out.txt")).unwrap(),
            "ok\n"
        );
        assert_eq!(
            std::fs::read_to_string(exec.join(".tmp/t.txt")).unwrap(),
            "tmp\n"
        );

        let (mut no_net, _root_iso) = sandboxed(
            "id -u; tail -n +3 /proc/net/dev | cut -d: -f1 | tr -d ' '; \
             if (exec 3<>/dev/tcp/1.1.1.1/80) 2>/dev/null; then echo REACHED; exit 1; fi; \
             echo BLOCKED",
        );
        no_net.isolate_network = true;
        no_net.cgroup_dir = None;
        no_net.cgroup_procs = None;
        let stdout_iso = stdout_of(no_net).await;
        assert_eq!(stdout_iso, format!("{caller_uid}\nlo\nBLOCKED\n"));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_action_with_a_uid_of_its_own_signals_neither_the_worker_nor_another_action() {
        let Some(users) = crate::action_user::ActionUsers::for_this_process() else {
            return;
        };
        if unprivileged() {
            return;
        }
        let sandboxed_as = |script: &str, user: u32| {
            let (mut spec, root) = sandboxed(script);
            crate::action_user::hand_over(root.path(), user).unwrap();
            set_bwrap_user(&mut spec, user);
            (spec, root)
        };
        let (victim_user, killer_user) = (users.acquire(), users.acquire());
        let (victim, _victim_root) = sandboxed_as("sleep 3; id -u", victim_user.uid());
        let (killer, _killer_root) = sandboxed_as(
            &format!(
                "kill -TERM {} 2>/dev/null || echo refused; kill -9 -1",
                std::process::id()
            ),
            killer_user.uid(),
        );

        let victim = tokio::spawn(run(victim, pending()));
        tokio::time::sleep(Duration::from_millis(500)).await;
        let killer = run(killer, pending()).await.unwrap();
        let victim = victim.await.unwrap().unwrap();

        let output = |captured: &Captured| std::fs::read_to_string(&captured.path).unwrap();
        assert_eq!(output(&killer.stdout), "refused\n");
        assert_eq!(victim.termination, Termination::Exited(0));
        assert_eq!(output(&victim.stdout), "0\n");
    }

    #[tokio::test]
    async fn a_missing_program_is_a_spawn_error() {
        let mut spec = bash("true", GENEROUS);
        spec.program = "/does/not/exist".to_string();
        assert!(run(spec, pending()).await.is_err());
    }

    #[tokio::test]
    async fn phase_durations_are_recorded_within_total_duration() {
        let outcome = run(bash("sleep 0.02; echo hi", GENEROUS), pending())
            .await
            .unwrap();
        assert_eq!(outcome.termination, Termination::Exited(0));
        assert!(outcome.wait_duration >= Duration::from_millis(10));
        assert!(outcome.spawn_duration <= outcome.duration);
        assert!(outcome.wait_duration <= outcome.duration);
        assert!(outcome.drain_duration <= outcome.duration);
    }

    #[cfg(target_os = "linux")]
    fn test_cgroup_dir(name: &str) -> Option<(PathBuf, std::os::fd::OwnedFd)> {
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;
        let base = std::env::var_os("RBE_TEST_CGROUP_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/sys/fs/cgroup"));
        let path = base.join(name);
        std::fs::create_dir(&path).ok()?;
        let cpath = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        let fd = unsafe {
            libc::open(
                cpath.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            let _ = std::fs::remove_dir(&path);
            return None;
        }
        Some((path, unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) }))
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn invalid_cgroup_dir_falls_back_to_command_spawn() {
        let mut spec = bash("echo fallback", GENEROUS);
        spec.cgroup_dir = Some(-1);
        let outcome = run(spec, pending()).await.unwrap();
        assert_eq!(outcome.termination, Termination::Exited(0));
        assert_eq!(outcome.stdout.read().await.unwrap(), b"fallback\n");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_cgroup_action_starts_via_clone3_into_its_cgroup() {
        use std::os::fd::AsRawFd;
        if unprivileged() {
            return;
        }
        let name = format!("clone3-test-{}", uuid::Uuid::new_v4());
        let Some((cg_path, cg_fd)) = test_cgroup_dir(&name) else {
            return;
        };
        let mut spec = bash(
            "cat /proc/self/cgroup; (yes 2>/dev/null | head -n 1 >/dev/null); echo ok",
            GENEROUS,
        );
        spec.cgroup_dir = Some(cg_fd.as_raw_fd());

        let outcome = run(spec, pending()).await.unwrap();
        drop(cg_fd);
        let _ = std::fs::remove_dir(&cg_path);

        assert_eq!(outcome.termination, Termination::Exited(0));
        let stdout = String::from_utf8(outcome.stdout.read().await.unwrap()).unwrap();
        assert!(
            stdout.contains(&name),
            "expected action cgroup {name} in /proc/self/cgroup, got: {stdout:?}"
        );
        assert_eq!(stdout.lines().last(), Some("ok"), "{stdout:?}");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_sandboxed_cgroup_action_runs_isolated_and_handles_errors() {
        use std::os::fd::AsRawFd;
        if unprivileged() {
            return;
        }
        let name = format!("clone3-bwrap-{}", uuid::Uuid::new_v4());
        let Some((cg_path, cg_fd)) = test_cgroup_dir(&name) else {
            return;
        };

        let (mut spec, _root) = sandboxed("tail -n +3 /proc/net/dev | cut -d: -f1 | tr -d ' '");
        spec.isolate_network = true;
        spec.cgroup_dir = Some(cg_fd.as_raw_fd());
        let stdout = stdout_of(spec).await;
        assert_eq!(stdout, "lo\n");

        let mut missing = bash("true", GENEROUS);
        missing.program = "/does/not/exist".to_string();
        missing.cgroup_dir = Some(cg_fd.as_raw_fd());
        assert!(run(missing, pending()).await.is_err());

        let mut slow = bash("sleep 60 & sleep 60", Duration::from_millis(200));
        slow.cgroup_dir = Some(cg_fd.as_raw_fd());
        let outcome = run(slow, pending()).await.unwrap();
        assert_eq!(outcome.termination, Termination::TimedOut);

        drop(cg_fd);
        let _ = std::fs::remove_dir(&cg_path);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cgroup_action_with_an_action_user_runs_isolated_in_its_cgroup() {
        use std::os::fd::AsRawFd;
        let Some(users) = crate::action_user::ActionUsers::for_this_process() else {
            return;
        };
        if unprivileged() {
            return;
        }
        let name = format!("clone3-user-{}", uuid::Uuid::new_v4());
        let Some((cg_path, cg_fd)) = test_cgroup_dir(&name) else {
            return;
        };
        let action_user = users.acquire();
        let (mut spec, root) = sandboxed(&format!(
            "sleep 0.2; id -u; tail -n +3 /proc/net/dev | cut -d: -f1 | tr -d ' '; \
             kill -TERM {} 2>/dev/null || echo refused",
            std::process::id()
        ));
        crate::action_user::hand_over(root.path(), action_user.uid()).unwrap();
        set_bwrap_user(&mut spec, action_user.uid());
        spec.isolate_network = true;
        spec.cgroup_dir = Some(cg_fd.as_raw_fd());

        let task = tokio::spawn(stdout_of(spec));
        let mut observed_in_cgroup = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(procs) = std::fs::read_to_string(cg_path.join("cgroup.procs")) {
                if !procs.trim().is_empty() {
                    observed_in_cgroup = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let stdout = task.await.unwrap();
        drop(cg_fd);
        let _ = std::fs::remove_dir(&cg_path);

        assert!(
            observed_in_cgroup,
            "expected sandboxed action PID in {}/cgroup.procs",
            cg_path.display()
        );
        assert_eq!(stdout, "0\nlo\nrefused\n");
    }

    #[test]
    fn seatbelt_profile_escapes_paths_and_toggles_network() {
        let writable = Path::new("/private/tmp/dir \"with\" \\slash");
        let tmp = Path::new("/private/tmp/exec/.tmp");

        let isolated = render_seatbelt_profile(writable, tmp, true).unwrap();
        assert!(isolated.contains("(deny default)"));
        assert!(isolated.contains("(subpath \"/private/tmp/dir \\\"with\\\" \\\\slash\")"));
        assert!(isolated.contains("(subpath \"/private/tmp/exec/.tmp\")"));
        assert!(!isolated.contains("(allow network*)"));

        let networked = render_seatbelt_profile(writable, tmp, false).unwrap();
        assert!(networked.contains("(allow network*)"));

        let bad_newline = Path::new("/private/tmp/bad\n(allow default)");
        assert!(render_seatbelt_profile(bad_newline, tmp, true).is_err());
    }

    #[cfg(target_os = "macos")]
    fn seatbelt_sandboxed(
        script: &str,
        timeout: Duration,
    ) -> (ProcessSpec, tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        let exec = root.path().join("exec");
        let tmp = exec.join(".tmp");
        std::fs::create_dir_all(&tmp).unwrap();
        let profile_path = root.path().join("exec.sb");
        let mut spec = bash(script, timeout);
        spec.working_dir = exec.clone();
        spec.env
            .push(("TMPDIR".to_string(), tmp.display().to_string()));
        spec.sandbox = Some(Sandbox::Seatbelt(SeatbeltSandbox {
            sandbox_exec: PathBuf::from(DEFAULT_SANDBOX_EXEC),
            writable: exec,
            tmp,
            profile_path: profile_path.clone(),
        }));
        (spec, root, profile_path)
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn seatbelt_writes_only_its_execution_directory_and_tmp_and_cleans_profile() {
        let outside = tempfile::tempdir().unwrap();
        let outside_file = outside.path().join("escape.txt");
        let script = format!(
            "echo ok > made; echo tmp > \"$TMPDIR/made\"; \
             if (echo bad > \"{}\") 2>/dev/null; then echo WROTE_OUTSIDE; exit 1; fi; \
             echo BLOCKED",
            outside_file.display()
        );
        let (spec, _root, profile_path) = seatbelt_sandboxed(&script, GENEROUS);
        let exec = spec.working_dir.clone();

        let outcome = run(spec, pending()).await.unwrap();
        let stderr = String::from_utf8_lossy(&outcome.stderr.read().await.unwrap()).into_owned();
        assert_eq!(outcome.termination, Termination::Exited(0), "{stderr}");
        assert_eq!(outcome.stdout.read().await.unwrap(), b"BLOCKED\n");
        assert_eq!(std::fs::read_to_string(exec.join("made")).unwrap(), "ok\n");
        assert_eq!(
            std::fs::read_to_string(exec.join(".tmp/made")).unwrap(),
            "tmp\n"
        );
        assert!(!outside_file.exists());
        assert!(!profile_path.exists(), "Seatbelt profile file leaked");
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn seatbelt_blocks_network_when_isolated_and_allows_when_not_isolated() {
        let probe = "python3 -c \"import socket; s = socket.socket(); s.settimeout(1); s.bind(('127.0.0.1', 0)); print(s.getsockname()[1])\"";

        let (mut isolated, _root_iso, profile_iso) = seatbelt_sandboxed(probe, GENEROUS);
        isolated.isolate_network = true;
        let iso_outcome = run(isolated, pending()).await.unwrap();
        assert_ne!(iso_outcome.termination, Termination::Exited(0));
        assert!(
            !profile_iso.exists(),
            "Seatbelt profile leaked when isolated"
        );

        let (mut allowed, _root_ok, profile_ok) = seatbelt_sandboxed(probe, GENEROUS);
        allowed.isolate_network = false;
        let ok_outcome = run(allowed, pending()).await.unwrap();
        let stderr = String::from_utf8_lossy(&ok_outcome.stderr.read().await.unwrap()).into_owned();
        assert_eq!(ok_outcome.termination, Termination::Exited(0), "{stderr}");
        let port: u16 = String::from_utf8(ok_outcome.stdout.read().await.unwrap())
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(port > 0);
        assert!(!profile_ok.exists(), "Seatbelt profile leaked when allowed");
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn seatbelt_timeout_and_cancellation_kill_children_and_clean_profile() {
        let (mut timed, _root_to, profile_to) =
            seatbelt_sandboxed("sleep 60 & sleep 60", Duration::from_millis(200));
        timed.isolate_network = true;
        let to_outcome = run(timed, pending()).await.unwrap();
        assert_eq!(to_outcome.termination, Termination::TimedOut);
        assert!(to_outcome.duration < Duration::from_secs(10));
        assert!(
            !profile_to.exists(),
            "Seatbelt profile leaked after timeout"
        );

        let (mut cancelled_spec, _root_cancel, profile_cancel) =
            seatbelt_sandboxed("sleep 60", GENEROUS);
        cancelled_spec.isolate_network = true;
        let cancel_outcome = run(
            cancelled_spec,
            tokio::time::sleep(Duration::from_millis(200)),
        )
        .await
        .unwrap();
        assert_eq!(cancel_outcome.termination, Termination::Cancelled);
        assert!(cancel_outcome.duration < Duration::from_secs(10));
        assert!(
            !profile_cancel.exists(),
            "Seatbelt profile leaked after cancellation"
        );
    }
}
