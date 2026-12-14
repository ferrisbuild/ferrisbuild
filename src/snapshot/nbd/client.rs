//! Synchronous Unix-socket client for `ferris-runner nbd-daemon`.
//!
//! Uses blocking `std::os::unix::net::UnixStream` I/O so callers such as
//! `job_warm` can acquire and release mount leases without keeping background
//! Tokio threads alive across CRIU restores.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};

use super::{ControlRequest, ControlResponse, DisconnectOutcome, ImageStatus, DEFAULT_SOCKET_NAME};

const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(120);
const CONNECT_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Marker error indicating that the NBD daemon socket is absent or not listening,
/// so `job-warm` and `prefetch` may fall back to an eager image pull.
#[derive(Debug)]
pub(crate) struct DaemonUnavailable {
    socket: PathBuf,
    source: std::io::Error,
}

impl std::fmt::Display for DaemonUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "nbd daemon unavailable at {}: {}",
            self.socket.display(),
            self.source
        )
    }
}

impl std::error::Error for DaemonUnavailable {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Returns the control socket path for `central_dir`, honoring `FERRIS_NBD_SOCKET`.
pub(crate) fn socket_path(central_dir: &Path) -> PathBuf {
    rbe_core::env::non_empty("FERRIS_NBD_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|| central_dir.join(DEFAULT_SOCKET_NAME))
}

/// Result of [`Client::register`].
#[derive(Debug, Clone)]
pub(crate) struct RegisteredImage {
    pub image: String,
    pub device: PathBuf,
    pub index: u32,
    pub dump_ready: bool,
}

/// Result of [`Client::acquire`].
#[derive(Debug, Clone)]
pub(crate) struct AcquiredLease {
    pub lease_id: String,
    pub index: u32,
    pub metadata: BTreeMap<String, String>,
}

/// Synchronous client talking line-delimited JSON to `nbd-daemon`'s Unix socket.
#[derive(Debug, Clone)]
pub(crate) struct Client {
    socket: PathBuf,
}

impl Client {
    pub(crate) fn new(socket: PathBuf) -> Self {
        Self { socket }
    }

    /// Waits up to `timeout` for the daemon socket to accept connections.
    pub(crate) fn wait_until_available(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if UnixStream::connect(&self.socket).is_ok() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            std::thread::sleep(remaining.min(CONNECT_POLL_INTERVAL));
        }
    }

    fn send(
        &self,
        request: &ControlRequest,
        read_timeout: Option<Duration>,
    ) -> Result<ControlResponse> {
        let mut stream = UnixStream::connect(&self.socket).map_err(|source| {
            if matches!(
                source.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ) {
                anyhow::Error::new(DaemonUnavailable {
                    socket: self.socket.clone(),
                    source,
                })
            } else {
                anyhow::Error::new(source)
                    .context(format!("connecting to {}", self.socket.display()))
            }
        })?;
        stream.set_write_timeout(Some(DEFAULT_RPC_TIMEOUT))?;
        stream.set_read_timeout(read_timeout)?;
        let encoded = serde_json::to_string(request)?;
        stream.write_all(encoded.as_bytes())?;
        stream.write_all(b"\n")?;
        stream.flush()?;
        let _ = stream.shutdown(std::net::Shutdown::Write);
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .with_context(|| format!("reading reply from {}", self.socket.display()))?;
        if n == 0 {
            bail!(
                "nbd daemon at {} closed control socket without replying",
                self.socket.display()
            );
        }
        serde_json::from_str(line.trim()).context("parsing nbd daemon response")
    }

    pub(crate) fn register(
        &self,
        image: &str,
        wait_dump: bool,
        read_timeout: Option<Duration>,
    ) -> Result<RegisteredImage> {
        match self.send(
            &ControlRequest::Register {
                image: image.to_string(),
                manifest: None,
                wait_dump,
            },
            read_timeout,
        )? {
            ControlResponse::Registered {
                image,
                device,
                index,
                metadata: _,
                dump_ready,
            } => Ok(RegisteredImage {
                image,
                device: PathBuf::from(device),
                index,
                dump_ready,
            }),
            ControlResponse::Error { message } => bail!("nbd register {image}: {message}"),
            other => bail!("unexpected nbd register response: {other:?}"),
        }
    }

    pub(crate) fn acquire(
        &self,
        image: &str,
        holder: &str,
        ttl_secs: Option<u64>,
    ) -> Result<AcquiredLease> {
        match self.send(
            &ControlRequest::Acquire {
                image: image.to_string(),
                holder: holder.to_string(),
                ttl_secs,
                manifest: None,
            },
            Some(DEFAULT_RPC_TIMEOUT),
        )? {
            ControlResponse::Acquired {
                lease_id,
                image: _,
                device: _,
                index,
                metadata,
                dump_ready: _,
            } => Ok(AcquiredLease {
                lease_id,
                index,
                metadata,
            }),
            ControlResponse::Error { message } => bail!("nbd acquire {image}: {message}"),
            other => bail!("unexpected nbd acquire response: {other:?}"),
        }
    }

    pub(crate) fn release(&self, lease_id: &str) -> Result<bool> {
        match self.send(
            &ControlRequest::Release {
                lease_id: lease_id.to_string(),
            },
            Some(DEFAULT_RPC_TIMEOUT),
        )? {
            ControlResponse::Released { released } => Ok(released),
            ControlResponse::Error { message } => bail!("nbd release {lease_id}: {message}"),
            other => bail!("unexpected nbd release response: {other:?}"),
        }
    }

    pub(crate) fn disconnect(&self, image: &str, remove_files: bool) -> Result<DisconnectOutcome> {
        match self.send(
            &ControlRequest::Disconnect {
                image: image.to_string(),
                remove_files,
            },
            Some(DEFAULT_RPC_TIMEOUT),
        )? {
            ControlResponse::Disconnected { outcome } => match outcome.as_str() {
                "disconnected" => Ok(DisconnectOutcome::Disconnected),
                "busy" => Ok(DisconnectOutcome::Busy),
                "not_found" => Ok(DisconnectOutcome::NotFound),
                other => bail!("unexpected nbd disconnect outcome {other:?}"),
            },
            ControlResponse::Error { message } => bail!("nbd disconnect {image}: {message}"),
            other => bail!("unexpected nbd disconnect response: {other:?}"),
        }
    }

    pub(crate) fn status(&self) -> Result<Vec<ImageStatus>> {
        match self.send(&ControlRequest::Status, Some(DEFAULT_RPC_TIMEOUT))? {
            ControlResponse::Status { images } => Ok(images),
            ControlResponse::Error { message } => bail!("nbd status: {message}"),
            other => bail!("unexpected nbd status response: {other:?}"),
        }
    }

    pub(crate) fn drain(&self) -> Result<(Vec<String>, Vec<String>)> {
        match self.send(&ControlRequest::Drain, Some(DEFAULT_RPC_TIMEOUT))? {
            ControlResponse::Drained { disconnected, busy } => Ok((disconnected, busy)),
            ControlResponse::Error { message } => bail!("nbd drain: {message}"),
            other => bail!("unexpected nbd drain response: {other:?}"),
        }
    }
}

/// Releases an acquired NBD lease automatically when dropped.
pub(crate) struct LeaseGuard {
    client: Client,
    lease_id: Option<String>,
}

impl LeaseGuard {
    pub(crate) fn new(client: Client, lease_id: String) -> Self {
        Self {
            client,
            lease_id: Some(lease_id),
        }
    }

    pub(crate) fn release_now(&mut self) {
        if let Some(lease_id) = self.lease_id.take() {
            if let Err(e) = self.client.release(&lease_id) {
                eprintln!("ferris: releasing nbd lease {lease_id}: {e:#}");
            }
        }
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.release_now();
    }
}

/// CLI helper for `ferris-runner nbd-ctl` (status, drain, register, disconnect).
#[cfg(target_os = "linux")]
pub(crate) fn run_ctl(args: &[String]) -> Result<()> {
    let mut socket: Option<PathBuf> = None;
    let mut central_dir: Option<PathBuf> = None;
    let mut wait_dump = false;
    let mut remove_files = false;
    let mut positional = Vec::new();
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--socket" => {
                let value = rest.next().context("--socket takes a path")?;
                socket = Some(PathBuf::from(value));
            }
            "--dir" => {
                let value = rest.next().context("--dir takes a directory")?;
                central_dir = Some(PathBuf::from(value));
            }
            "--wait-dump" => wait_dump = true,
            "--remove-files" => remove_files = true,
            flag if flag.starts_with("--") => bail!("unknown nbd-ctl flag {flag}"),
            other => positional.push(other.to_string()),
        }
    }
    let central = central_dir
        .or_else(|| rbe_core::env::non_empty("FERRIS_CENTRAL_DIR").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("/var/lib/ferris-central"));
    let client = Client::new(socket.unwrap_or_else(|| socket_path(&central)));

    match positional.first().map(String::as_str) {
        Some("status") => {
            let images = client.status()?;
            println!("{}", serde_json::to_string_pretty(&images)?);
            Ok(())
        }
        Some("drain") => {
            let (disconnected, busy) = client.drain()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "disconnected": disconnected,
                    "busy": busy,
                }))?
            );
            Ok(())
        }
        Some("register") => {
            let image = positional
                .get(1)
                .context("ferris-runner nbd-ctl register takes an image name")?;
            let registered = client.register(image, wait_dump, None)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "image": registered.image,
                    "device": registered.device,
                    "index": registered.index,
                    "dump_ready": registered.dump_ready,
                }))?
            );
            Ok(())
        }
        Some("disconnect") => {
            let image = positional
                .get(1)
                .context("ferris-runner nbd-ctl disconnect takes an image name")?;
            let outcome = client.disconnect(image, remove_files)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "image": image,
                    "outcome": outcome.as_str(),
                }))?
            );
            Ok(())
        }
        Some(other) => bail!(
            "unknown nbd-ctl subcommand {other} (expected status, drain, register, disconnect)"
        ),
        None => {
            bail!("ferris-runner nbd-ctl expects a subcommand: status, drain, register, disconnect")
        }
    }
}
