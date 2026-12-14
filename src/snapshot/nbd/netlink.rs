//! Linux NBD Generic Netlink client (`linux/nbd-netlink.h`) and exclusive
//! device probe (`O_RDONLY | O_EXCL`).
//!
//! Message encoding and parsing are pure Rust so they compile and run unit
//! tests on every host. The actual `AF_NETLINK` syscalls and `/dev/nbdX`
//! node creation are gated on `target_os = "linux"`.

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use tokio::net::UnixStream;

pub(super) const NBD_BLOCK_SIZE_BYTES: u64 = 4096;
pub(super) const NBD_FLAG_HAS_FLAGS: u64 = 1 << 0;
pub(super) const NBD_FLAG_READ_ONLY: u64 = 1 << 1;
pub(super) const NBD_CFLAG_DESTROY_ON_DISCONNECT: u64 = 1 << 0;

const NLMSG_ERROR: u16 = 2;
const NLM_F_REQUEST: u16 = 0x01;
const NLM_F_ACK: u16 = 0x04;
const GENL_ID_CTRL: u16 = 0x10;
const CTRL_CMD_GETFAMILY: u8 = 3;
const CTRL_ATTR_FAMILY_ID: u16 = 1;
const CTRL_ATTR_FAMILY_NAME: u16 = 2;
const NLA_F_NESTED: u16 = 1 << 15;
const NLA_TYPE_MASK: u16 = !(NLA_F_NESTED | (1 << 14));

const NBD_CMD_CONNECT: u8 = 1;
const NBD_CMD_DISCONNECT: u8 = 2;
const NBD_CMD_RECONFIGURE: u8 = 3;
const NBD_CMD_STATUS: u8 = 4;

const NBD_ATTR_INDEX: u16 = 1;
const NBD_ATTR_SIZE_BYTES: u16 = 2;
const NBD_ATTR_BLOCK_SIZE_BYTES: u16 = 3;
const NBD_ATTR_TIMEOUT: u16 = 4;
const NBD_ATTR_SERVER_FLAGS: u16 = 5;
const NBD_ATTR_CLIENT_FLAGS: u16 = 6;
const NBD_ATTR_SOCKETS: u16 = 7;
const NBD_ATTR_DEAD_CONN_TIMEOUT: u16 = 8;
const NBD_ATTR_DEVICE_LIST: u16 = 9;
const NBD_ATTR_BACKEND_IDENTIFIER: u16 = 10;

const NBD_SOCK_ITEM: u16 = 1;
const NBD_SOCK_FD: u16 = 1;

const NBD_DEVICE_ITEM: u16 = 1;
const NBD_DEVICE_INDEX: u16 = 1;
const NBD_DEVICE_CONNECTED: u16 = 2;

const NLMSG_HDR_LEN: usize = 16;
const GENL_HDR_LEN: usize = 4;
const NLA_HDR_LEN: usize = 4;

/// Parameters for attaching or reconfiguring an NBD block device.
#[derive(Debug, Clone)]
pub(super) struct ConnectSpec {
    pub index: Option<u32>,
    pub size_bytes: u64,
    pub block_size_bytes: u64,
    pub request_timeout: Duration,
    pub dead_conn_timeout: Duration,
    pub identifier: String,
}

/// An attached `/dev/nbd<index>` device and the user-space half of its socket.
pub(super) struct ConnectedDevice {
    pub index: u32,
    pub path: PathBuf,
    pub stream: UnixStream,
}

/// One device reported by `NBD_CMD_STATUS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DeviceStatus {
    pub index: u32,
    pub connected: bool,
}

/// Kernel NBD control operations, abstracted for unit tests without root.
pub(super) trait NbdBackend: Send + Sync {
    /// Attaches a new read-only NBD device and returns its index, path and socket.
    fn connect(&self, spec: &ConnectSpec) -> Result<ConnectedDevice>;

    /// Replaces the socket of an existing NBD device (`NBD_CMD_RECONFIGURE`).
    fn reconfigure(&self, index: u32, spec: &ConnectSpec) -> Result<UnixStream>;

    /// Detaches `/dev/nbd<index>` (`NBD_CMD_DISCONNECT`).
    fn disconnect(&self, index: u32) -> Result<()>;

    /// Whether `device` can be opened with `O_RDONLY | O_EXCL` (`false` on `EBUSY`).
    fn probe_exclusive(&self, device: &Path) -> Result<bool>;
}

/// Opens `device` with `O_RDONLY | O_EXCL | O_CLOEXEC`. Returns `Ok(false)` on
/// `EBUSY` (still mounted in any namespace), `Ok(true)` if the open succeeds
/// or the device node no longer exists.
pub(super) fn probe_exclusive_path(device: &Path) -> Result<bool> {
    let c_path = CString::new(device.as_os_str().as_bytes())
        .with_context(|| format!("invalid device path {}", device.display()))?;
    let fd = unsafe {
        libc::open(
            c_path.as_ptr(),
            libc::O_RDONLY | libc::O_EXCL | libc::O_CLOEXEC,
        )
    };
    if fd >= 0 {
        unsafe { libc::close(fd) };
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::EBUSY) => Ok(false),
        Some(libc::ENOENT) => Ok(true),
        _ => Err(error).with_context(|| format!("probing {} with O_EXCL", device.display())),
    }
}

fn align4(len: usize) -> usize {
    (len + 3) & !3
}

/// Generic Netlink message builder.
struct MessageBuilder {
    buf: Vec<u8>,
}

impl MessageBuilder {
    fn new(msg_type: u16, flags: u16, seq: u32, cmd: u8, version: u8) -> Self {
        let mut buf = Vec::with_capacity(128);
        buf.extend_from_slice(&0u32.to_ne_bytes());
        buf.extend_from_slice(&msg_type.to_ne_bytes());
        buf.extend_from_slice(&flags.to_ne_bytes());
        buf.extend_from_slice(&seq.to_ne_bytes());
        buf.extend_from_slice(&0u32.to_ne_bytes());
        buf.push(cmd);
        buf.push(version);
        buf.extend_from_slice(&0u16.to_ne_bytes());
        Self { buf }
    }

    fn attr_bytes(&mut self, kind: u16, payload: &[u8]) {
        let len = (NLA_HDR_LEN + payload.len()) as u16;
        self.buf.extend_from_slice(&len.to_ne_bytes());
        self.buf.extend_from_slice(&kind.to_ne_bytes());
        self.buf.extend_from_slice(payload);
        let pad = align4(payload.len()) - payload.len();
        self.buf.resize(self.buf.len() + pad, 0);
    }

    fn attr_u32(&mut self, kind: u16, value: u32) {
        self.attr_bytes(kind, &value.to_ne_bytes());
    }

    fn attr_u64(&mut self, kind: u16, value: u64) {
        self.attr_bytes(kind, &value.to_ne_bytes());
    }

    fn attr_cstr(&mut self, kind: u16, text: &str) {
        let mut bytes = text.as_bytes().to_vec();
        bytes.push(0);
        self.attr_bytes(kind, &bytes);
    }

    fn attr_nested(&mut self, kind: u16, build: impl FnOnce(&mut Self)) {
        let start = self.buf.len();
        self.buf.extend_from_slice(&0u16.to_ne_bytes());
        self.buf
            .extend_from_slice(&(kind | NLA_F_NESTED).to_ne_bytes());
        build(self);
        let len = (self.buf.len() - start) as u16;
        self.buf[start..start + 2].copy_from_slice(&len.to_ne_bytes());
    }

    fn finish(mut self) -> Vec<u8> {
        let total = self.buf.len() as u32;
        self.buf[0..4].copy_from_slice(&total.to_ne_bytes());
        self.buf
    }
}

/// Iterates `(attr_type, payload)` pairs inside a netlink attribute buffer.
fn parse_attrs(mut slice: &[u8]) -> Result<Vec<(u16, &[u8])>> {
    let mut attrs = Vec::new();
    while slice.len() >= NLA_HDR_LEN {
        let len = u16::from_ne_bytes([slice[0], slice[1]]) as usize;
        let kind = u16::from_ne_bytes([slice[2], slice[3]]) & NLA_TYPE_MASK;
        if len < NLA_HDR_LEN || len > slice.len() {
            bail!("malformed netlink attribute length {len}");
        }
        attrs.push((kind, &slice[NLA_HDR_LEN..len]));
        let step = align4(len);
        if step >= slice.len() {
            break;
        }
        slice = &slice[step..];
    }
    Ok(attrs)
}

/// Builds a `CTRL_CMD_GETFAMILY` request for the `"nbd"` Generic Netlink family.
pub(super) fn build_get_family_msg(seq: u32) -> Vec<u8> {
    let mut msg = MessageBuilder::new(
        GENL_ID_CTRL,
        NLM_F_REQUEST | NLM_F_ACK,
        seq,
        CTRL_CMD_GETFAMILY,
        1,
    );
    msg.attr_cstr(CTRL_ATTR_FAMILY_NAME, "nbd");
    msg.finish()
}

/// Builds an `NBD_CMD_CONNECT` request attaching `kernel_fd` as a read-only device.
pub(super) fn build_connect_msg(
    family: u16,
    seq: u32,
    spec: &ConnectSpec,
    kernel_fd: u32,
) -> Vec<u8> {
    let mut msg = MessageBuilder::new(family, NLM_F_REQUEST | NLM_F_ACK, seq, NBD_CMD_CONNECT, 1);
    if let Some(index) = spec.index {
        msg.attr_u32(NBD_ATTR_INDEX, index);
    }
    msg.attr_u64(NBD_ATTR_SIZE_BYTES, spec.size_bytes);
    msg.attr_u64(NBD_ATTR_BLOCK_SIZE_BYTES, spec.block_size_bytes);
    if !spec.request_timeout.is_zero() {
        msg.attr_u64(NBD_ATTR_TIMEOUT, spec.request_timeout.as_secs().max(1));
    }
    msg.attr_u64(
        NBD_ATTR_SERVER_FLAGS,
        NBD_FLAG_HAS_FLAGS | NBD_FLAG_READ_ONLY,
    );
    msg.attr_u64(NBD_ATTR_CLIENT_FLAGS, NBD_CFLAG_DESTROY_ON_DISCONNECT);
    if !spec.dead_conn_timeout.is_zero() {
        msg.attr_u64(
            NBD_ATTR_DEAD_CONN_TIMEOUT,
            spec.dead_conn_timeout.as_secs().max(1),
        );
    }
    if !spec.identifier.is_empty() {
        msg.attr_cstr(NBD_ATTR_BACKEND_IDENTIFIER, &spec.identifier);
    }
    msg.attr_nested(NBD_ATTR_SOCKETS, |sockets| {
        sockets.attr_nested(NBD_SOCK_ITEM, |item| {
            item.attr_u32(NBD_SOCK_FD, kernel_fd);
        });
    });
    msg.finish()
}

/// Builds an `NBD_CMD_RECONFIGURE` request swapping in a new `kernel_fd`.
pub(super) fn build_reconfigure_msg(
    family: u16,
    seq: u32,
    index: u32,
    spec: &ConnectSpec,
    kernel_fd: u32,
) -> Vec<u8> {
    let mut msg = MessageBuilder::new(
        family,
        NLM_F_REQUEST | NLM_F_ACK,
        seq,
        NBD_CMD_RECONFIGURE,
        1,
    );
    msg.attr_u32(NBD_ATTR_INDEX, index);
    if !spec.request_timeout.is_zero() {
        msg.attr_u64(NBD_ATTR_TIMEOUT, spec.request_timeout.as_secs().max(1));
    }
    msg.attr_u64(NBD_ATTR_CLIENT_FLAGS, NBD_CFLAG_DESTROY_ON_DISCONNECT);
    if !spec.dead_conn_timeout.is_zero() {
        msg.attr_u64(
            NBD_ATTR_DEAD_CONN_TIMEOUT,
            spec.dead_conn_timeout.as_secs().max(1),
        );
    }
    if !spec.identifier.is_empty() {
        msg.attr_cstr(NBD_ATTR_BACKEND_IDENTIFIER, &spec.identifier);
    }
    msg.attr_nested(NBD_ATTR_SOCKETS, |sockets| {
        sockets.attr_nested(NBD_SOCK_ITEM, |item| {
            item.attr_u32(NBD_SOCK_FD, kernel_fd);
        });
    });
    msg.finish()
}

/// Builds an `NBD_CMD_DISCONNECT` request for `/dev/nbd<index>`.
pub(super) fn build_disconnect_msg(family: u16, seq: u32, index: u32) -> Vec<u8> {
    let mut msg = MessageBuilder::new(
        family,
        NLM_F_REQUEST | NLM_F_ACK,
        seq,
        NBD_CMD_DISCONNECT,
        1,
    );
    msg.attr_u32(NBD_ATTR_INDEX, index);
    msg.finish()
}

/// Builds an `NBD_CMD_STATUS` request for one device or all connected devices.
#[allow(dead_code)]
pub(super) fn build_status_msg(family: u16, seq: u32, index: Option<u32>) -> Vec<u8> {
    let mut msg = MessageBuilder::new(family, NLM_F_REQUEST | NLM_F_ACK, seq, NBD_CMD_STATUS, 1);
    if let Some(index) = index {
        msg.attr_u32(NBD_ATTR_INDEX, index);
    }
    msg.finish()
}

/// Decoded netlink reply frame.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ReplyMessage<'a> {
    Ack,
    Error(i32),
    Genl {
        msg_type: u16,
        cmd: u8,
        attrs: Vec<(u16, &'a [u8])>,
    },
}

/// Parses one or more netlink messages from a received datagram.
pub(super) fn parse_reply_messages(mut slice: &[u8]) -> Result<Vec<ReplyMessage<'_>>> {
    let mut out = Vec::new();
    while slice.len() >= NLMSG_HDR_LEN {
        let len = u32::from_ne_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize;
        let msg_type = u16::from_ne_bytes([slice[4], slice[5]]);
        if len < NLMSG_HDR_LEN || len > slice.len() {
            bail!("malformed netlink message length {len}");
        }
        let body = &slice[NLMSG_HDR_LEN..len];
        if msg_type == NLMSG_ERROR {
            if body.len() < 4 {
                bail!("truncated NLMSG_ERROR body");
            }
            let code = i32::from_ne_bytes([body[0], body[1], body[2], body[3]]);
            if code == 0 {
                out.push(ReplyMessage::Ack);
            } else {
                out.push(ReplyMessage::Error(-code));
            }
        } else if body.len() >= GENL_HDR_LEN {
            let cmd = body[0];
            let attrs = parse_attrs(&body[GENL_HDR_LEN..])?;
            out.push(ReplyMessage::Genl {
                msg_type,
                cmd,
                attrs,
            });
        }
        let step = align4(len);
        if step >= slice.len() {
            break;
        }
        slice = &slice[step..];
    }
    Ok(out)
}

/// Extracts `CTRL_ATTR_FAMILY_ID` from a `CTRL_CMD_GETFAMILY` reply.
pub(super) fn parse_family_id(attrs: &[(u16, &[u8])]) -> Result<u16> {
    for &(kind, value) in attrs {
        if kind == CTRL_ATTR_FAMILY_ID && value.len() == 2 {
            return Ok(u16::from_ne_bytes([value[0], value[1]]));
        }
    }
    bail!("nbd Generic Netlink family id not found in reply")
}

/// Extracts `NBD_ATTR_INDEX` from an `NBD_CMD_CONNECT` reply.
pub(super) fn parse_nbd_index(attrs: &[(u16, &[u8])]) -> Result<u32> {
    for &(kind, value) in attrs {
        if kind == NBD_ATTR_INDEX && value.len() == 4 {
            return Ok(u32::from_ne_bytes([value[0], value[1], value[2], value[3]]));
        }
    }
    bail!("NBD_ATTR_INDEX not found in NBD_CMD_CONNECT reply")
}

/// Extracts connected device entries from an `NBD_CMD_STATUS` reply.
#[allow(dead_code)]
pub(super) fn parse_device_statuses(attrs: &[(u16, &[u8])]) -> Result<Vec<DeviceStatus>> {
    let mut devices = Vec::new();
    for &(kind, list_bytes) in attrs {
        if kind != NBD_ATTR_DEVICE_LIST {
            continue;
        }
        for (item_kind, item_bytes) in parse_attrs(list_bytes)? {
            if item_kind != NBD_DEVICE_ITEM {
                continue;
            }
            let mut index = None;
            let mut connected = false;
            for (field, value) in parse_attrs(item_bytes)? {
                if field == NBD_DEVICE_INDEX && value.len() == 4 {
                    index = Some(u32::from_ne_bytes([value[0], value[1], value[2], value[3]]));
                } else if field == NBD_DEVICE_CONNECTED && !value.is_empty() {
                    connected = value[0] != 0;
                }
            }
            if let Some(index) = index {
                devices.push(DeviceStatus { index, connected });
            }
        }
    }
    Ok(devices)
}

/// Real Linux kernel NBD backend using Generic Netlink.
#[cfg(target_os = "linux")]
pub(super) struct KernelNbd {
    family: u16,
    seq: std::sync::atomic::AtomicU32,
}

#[cfg(target_os = "linux")]
impl KernelNbd {
    /// Opens a Generic Netlink socket and resolves the `"nbd"` family ID.
    pub(super) fn open() -> Result<Self> {
        use std::os::fd::AsRawFd;

        let fd = open_netlink_socket()?;
        let mut family = None;
        send_and_receive(fd.as_raw_fd(), &build_get_family_msg(1), |reply| {
            if let ReplyMessage::Genl { attrs, .. } = reply {
                family = Some(parse_family_id(&attrs)?);
            }
            Ok(())
        })
        .context("resolving nbd Generic Netlink family (is nbd.ko loaded?)")?;
        Ok(Self {
            family: family.context("kernel did not return nbd family id")?,
            seq: std::sync::atomic::AtomicU32::new(2),
        })
    }

    fn next_seq(&self) -> u32 {
        self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Queries the kernel for currently registered NBD devices.
    #[allow(dead_code)]
    pub(super) fn status(&self, index: Option<u32>) -> Result<Vec<DeviceStatus>> {
        use std::os::fd::AsRawFd;

        let fd = open_netlink_socket()?;
        let mut found = Vec::new();
        let msg = build_status_msg(self.family, self.next_seq(), index);
        send_and_receive(fd.as_raw_fd(), &msg, |reply| {
            if let ReplyMessage::Genl { attrs, .. } = reply {
                found.extend(parse_device_statuses(&attrs)?);
            }
            Ok(())
        })?;
        Ok(found)
    }
}

#[cfg(target_os = "linux")]
impl NbdBackend for KernelNbd {
    fn connect(&self, spec: &ConnectSpec) -> Result<ConnectedDevice> {
        use std::os::fd::AsRawFd;

        let (user_stream, kernel_fd) = nbd_socketpair()?;
        let nl = open_netlink_socket()?;
        let mut assigned = spec.index;
        let msg = build_connect_msg(
            self.family,
            self.next_seq(),
            spec,
            kernel_fd.as_raw_fd() as u32,
        );
        send_and_receive(nl.as_raw_fd(), &msg, |reply| {
            if let ReplyMessage::Genl { attrs, .. } = reply {
                assigned = Some(parse_nbd_index(&attrs)?);
            }
            Ok(())
        })
        .context("NBD_CMD_CONNECT failed")?;
        drop(nl);
        drop(kernel_fd);
        let index = assigned.context("kernel did not return NBD_ATTR_INDEX")?;
        let path = ensure_nbd_node(index)?;
        Ok(ConnectedDevice {
            index,
            path,
            stream: user_stream,
        })
    }

    fn reconfigure(&self, index: u32, spec: &ConnectSpec) -> Result<UnixStream> {
        use std::os::fd::AsRawFd;

        let (user_stream, kernel_fd) = nbd_socketpair()?;
        let nl = open_netlink_socket()?;
        let msg = build_reconfigure_msg(
            self.family,
            self.next_seq(),
            index,
            spec,
            kernel_fd.as_raw_fd() as u32,
        );
        send_and_receive(nl.as_raw_fd(), &msg, |_| Ok(()))
            .with_context(|| format!("NBD_CMD_RECONFIGURE for nbd{index} failed"))?;
        Ok(user_stream)
    }

    fn disconnect(&self, index: u32) -> Result<()> {
        use std::os::fd::AsRawFd;

        let nl = open_netlink_socket()?;
        let msg = build_disconnect_msg(self.family, self.next_seq(), index);
        send_and_receive(nl.as_raw_fd(), &msg, |_| Ok(()))
            .with_context(|| format!("NBD_CMD_DISCONNECT for nbd{index} failed"))
    }

    fn probe_exclusive(&self, device: &Path) -> Result<bool> {
        probe_exclusive_path(device)
    }
}

#[cfg(target_os = "linux")]
fn open_netlink_socket() -> Result<std::os::fd::OwnedFd> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    let raw = unsafe {
        libc::socket(
            libc::AF_NETLINK,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            libc::NETLINK_GENERIC,
        )
    };
    if raw < 0 {
        return Err(std::io::Error::last_os_error()).context("opening NETLINK_GENERIC socket");
    }
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut addr: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
    addr.nl_family = libc::AF_NETLINK as libc::sa_family_t;
    let bound = unsafe {
        libc::bind(
            fd.as_raw_fd(),
            (&raw const addr).cast::<libc::sockaddr>(),
            std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
        )
    };
    if bound < 0 {
        return Err(std::io::Error::last_os_error()).context("binding NETLINK_GENERIC socket");
    }
    Ok(fd)
}

#[cfg(target_os = "linux")]
fn send_and_receive(
    fd: libc::c_int,
    msg: &[u8],
    mut on_reply: impl FnMut(ReplyMessage<'_>) -> Result<()>,
) -> Result<()> {
    let mut kernel: libc::sockaddr_nl = unsafe { std::mem::zeroed() };
    kernel.nl_family = libc::AF_NETLINK as libc::sa_family_t;
    loop {
        let sent = unsafe {
            libc::sendto(
                fd,
                msg.as_ptr().cast(),
                msg.len(),
                0,
                (&raw const kernel).cast::<libc::sockaddr>(),
                std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
            )
        };
        if sent >= 0 {
            if sent as usize != msg.len() {
                bail!(
                    "short Generic Netlink send: wrote {sent} of {} bytes",
                    msg.len()
                );
            }
            break;
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err).context("sending Generic Netlink message");
    }
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        let n = loop {
            let n = unsafe { libc::recv(fd, buf.as_mut_ptr().cast(), buf.len(), 0) };
            if n >= 0 {
                break n as usize;
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err).context("receiving Generic Netlink reply");
        };
        let mut done = false;
        for reply in parse_reply_messages(&buf[..n])? {
            match reply {
                ReplyMessage::Ack => done = true,
                ReplyMessage::Error(errno) => {
                    return Err(std::io::Error::from_raw_os_error(errno).into());
                }
                other => on_reply(other)?,
            }
        }
        if done {
            return Ok(());
        }
    }
}

#[cfg(target_os = "linux")]
fn nbd_socketpair() -> Result<(UnixStream, std::os::fd::OwnedFd)> {
    use std::os::fd::{FromRawFd, OwnedFd};

    let mut fds = [-1i32; 2];
    if unsafe {
        libc::socketpair(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC,
            0,
            fds.as_mut_ptr(),
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error()).context("creating NBD socketpair");
    }
    let user_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let kernel_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    let std_stream = std::os::unix::net::UnixStream::from(user_fd);
    std_stream
        .set_nonblocking(true)
        .context("setting NBD socket non-blocking")?;
    let stream =
        UnixStream::from_std(std_stream).context("converting NBD socket to tokio UnixStream")?;
    Ok((stream, kernel_fd))
}

#[cfg(target_os = "linux")]
pub(crate) fn ensure_nbd_node(index: u32) -> Result<PathBuf> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};

    let path = PathBuf::from(format!("/dev/nbd{index}"));
    let sysfs = format!("/sys/block/nbd{index}/dev");
    let (major, minor) = match std::fs::read_to_string(&sysfs) {
        Ok(text) => {
            let (maj, min) = text
                .trim()
                .split_once(':')
                .with_context(|| format!("unexpected {sysfs}: {text}"))?;
            (maj.parse::<u32>()?, min.parse::<u32>()?)
        }
        Err(_) => (43u32, index),
    };
    let dev = ((u64::from(major) & 0xfff) << 8)
        | ((u64::from(major) & !0xfff) << 32)
        | (u64::from(minor) & 0xff)
        | ((u64::from(minor) & !0xff) << 12);
    if let Ok(meta) = std::fs::metadata(&path) {
        if meta.file_type().is_block_device() && meta.rdev() == dev {
            return Ok(path);
        }
        std::fs::remove_file(&path)?;
    }
    let c_path = CString::new(path.as_os_str().as_bytes())?;
    if unsafe { libc::mknod(c_path.as_ptr(), libc::S_IFBLK | 0o600, dev as libc::dev_t) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(error).with_context(|| format!("creating {}", path.display()));
        }
    }
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_and_parses_get_family_connect_reconfigure_disconnect_and_status() {
        let req = build_get_family_msg(7);
        let parsed = parse_reply_messages(&req).unwrap();
        assert_eq!(parsed.len(), 1);
        match &parsed[0] {
            ReplyMessage::Genl {
                msg_type,
                cmd,
                attrs,
            } => {
                assert_eq!(*msg_type, GENL_ID_CTRL);
                assert_eq!(*cmd, CTRL_CMD_GETFAMILY);
                assert_eq!(attrs, &[(CTRL_ATTR_FAMILY_NAME, b"nbd\0".as_slice())]);
            }
            other => panic!("unexpected {other:?}"),
        }

        let spec = ConnectSpec {
            index: None,
            size_bytes: 16 << 20,
            block_size_bytes: NBD_BLOCK_SIZE_BYTES,
            request_timeout: Duration::from_secs(60),
            dead_conn_timeout: Duration::from_secs(30),
            identifier: "warm/p/1".to_string(),
        };
        let connect = build_connect_msg(29, 8, &spec, 42);
        let replies = parse_reply_messages(&connect).unwrap();
        match &replies[0] {
            ReplyMessage::Genl {
                msg_type,
                cmd,
                attrs,
            } => {
                assert_eq!(*msg_type, 29);
                assert_eq!(*cmd, NBD_CMD_CONNECT);
                assert!(attrs.iter().any(|&(k, v)| k == NBD_ATTR_SIZE_BYTES
                    && u64::from_ne_bytes(v.try_into().unwrap()) == 16 << 20));
                assert!(attrs.iter().any(|&(k, v)| k == NBD_ATTR_SERVER_FLAGS
                    && u64::from_ne_bytes(v.try_into().unwrap())
                        == (NBD_FLAG_HAS_FLAGS | NBD_FLAG_READ_ONLY)));
                assert!(attrs.iter().any(|&(k, v)| k == NBD_ATTR_DEAD_CONN_TIMEOUT
                    && u64::from_ne_bytes(v.try_into().unwrap()) == 30));
                let sockets = attrs
                    .iter()
                    .find(|&&(k, _)| k == NBD_ATTR_SOCKETS)
                    .unwrap()
                    .1;
                let items = parse_attrs(sockets).unwrap();
                assert_eq!(items[0].0, NBD_SOCK_ITEM);
                let fd_attrs = parse_attrs(items[0].1).unwrap();
                assert_eq!(fd_attrs[0].0, NBD_SOCK_FD);
                assert_eq!(u32::from_ne_bytes(fd_attrs[0].1.try_into().unwrap()), 42);
            }
            other => panic!("unexpected {other:?}"),
        }

        let reconf = build_reconfigure_msg(29, 9, 3, &spec, 99);
        let replies = parse_reply_messages(&reconf).unwrap();
        match &replies[0] {
            ReplyMessage::Genl { cmd, attrs, .. } => {
                assert_eq!(*cmd, NBD_CMD_RECONFIGURE);
                assert_eq!(parse_nbd_index(attrs).unwrap(), 3);
            }
            other => panic!("unexpected {other:?}"),
        }

        let disc = build_disconnect_msg(29, 10, 3);
        let replies = parse_reply_messages(&disc).unwrap();
        match &replies[0] {
            ReplyMessage::Genl { cmd, attrs, .. } => {
                assert_eq!(*cmd, NBD_CMD_DISCONNECT);
                assert_eq!(parse_nbd_index(attrs).unwrap(), 3);
            }
            other => panic!("unexpected {other:?}"),
        }

        let mut status_reply = MessageBuilder::new(29, 0, 11, NBD_CMD_STATUS, 1);
        status_reply.attr_nested(NBD_ATTR_DEVICE_LIST, |list| {
            list.attr_nested(NBD_DEVICE_ITEM, |item| {
                item.attr_u32(NBD_DEVICE_INDEX, 2);
                item.attr_bytes(NBD_DEVICE_CONNECTED, &[1]);
            });
            list.attr_nested(NBD_DEVICE_ITEM, |item| {
                item.attr_u32(NBD_DEVICE_INDEX, 5);
                item.attr_bytes(NBD_DEVICE_CONNECTED, &[0]);
            });
        });
        let raw_status = status_reply.finish();
        let parsed_status = parse_reply_messages(&raw_status).unwrap();
        match &parsed_status[0] {
            ReplyMessage::Genl { attrs, .. } => {
                assert_eq!(
                    parse_device_statuses(attrs).unwrap(),
                    vec![
                        DeviceStatus {
                            index: 2,
                            connected: true,
                        },
                        DeviceStatus {
                            index: 5,
                            connected: false,
                        },
                    ]
                );
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn parses_ack_and_error_frames() {
        let mut ack = Vec::new();
        ack.extend_from_slice(&20u32.to_ne_bytes());
        ack.extend_from_slice(&NLMSG_ERROR.to_ne_bytes());
        ack.extend_from_slice(&0u16.to_ne_bytes());
        ack.extend_from_slice(&1u32.to_ne_bytes());
        ack.extend_from_slice(&0u32.to_ne_bytes());
        ack.extend_from_slice(&0i32.to_ne_bytes());
        assert_eq!(parse_reply_messages(&ack).unwrap(), vec![ReplyMessage::Ack]);

        let mut err = ack;
        err[16..20].copy_from_slice(&(-libc::EBUSY).to_ne_bytes());
        assert_eq!(
            parse_reply_messages(&err).unwrap(),
            vec![ReplyMessage::Error(libc::EBUSY)]
        );
    }

    #[test]
    fn probe_exclusive_handles_missing_and_existing_paths() {
        let dir = tempfile::TempDir::new().unwrap();
        let missing = dir.path().join("no-such-nbd");
        assert!(probe_exclusive_path(&missing).unwrap());
        let file = dir.path().join("fake-nbd");
        std::fs::write(&file, b"ok").unwrap();
        assert!(probe_exclusive_path(&file).unwrap());
    }
}
