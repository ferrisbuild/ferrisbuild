//! Read-only Linux NBD data socket server (`include/uapi/linux/nbd.h`).
//!
//! Reads 28-byte big-endian requests from the kernel socket, serves
//! `NBD_CMD_READ` concurrently up to a bounded in-flight limit, replies
//! `NBD_EROFS` to writes/trims, treats `NBD_CMD_FLUSH` as a no-op and
//! shuts down cleanly on `NBD_CMD_DISC` or socket EOF.

use std::future::Future;
use std::io::ErrorKind;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinSet;

pub(super) const NBD_REQUEST_MAGIC: u32 = 0x2560_9513;
pub(super) const NBD_REPLY_MAGIC: u32 = 0x6744_6698;

pub(super) const NBD_CMD_READ: u16 = 0;
pub(super) const NBD_CMD_WRITE: u16 = 1;
pub(super) const NBD_CMD_DISC: u16 = 2;
pub(super) const NBD_CMD_FLUSH: u16 = 3;
pub(super) const NBD_CMD_TRIM: u16 = 4;

pub(super) const NBD_EIO: u32 = 5;
pub(super) const NBD_EINVAL: u32 = 22;
pub(super) const NBD_EROFS: u32 = 30;

const REQUEST_BYTES: usize = 28;
const REPLY_BYTES: usize = 16;
const MAX_REQUEST_BYTES: u32 = 32 << 20;
pub(super) const DEFAULT_MAX_IN_FLIGHT: usize = 32;

/// Backing store for a read-only NBD device.
pub(super) trait BlockReader: Send + Sync + 'static {
    /// Total virtual size of the block device in bytes.
    fn size(&self) -> u64;

    /// Reads `len` bytes starting at `offset`, returning an NBD errno on error.
    fn read_at(
        &self,
        offset: u64,
        len: usize,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<Vec<u8>, u32>> + Send + '_>>;
}

/// Decoded 28-byte NBD request header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Request {
    pub flags: u16,
    pub cmd: u16,
    pub handle: u64,
    pub offset: u64,
    pub len: u32,
}

impl Request {
    pub(super) fn decode(raw: &[u8; REQUEST_BYTES]) -> Result<Self> {
        let magic = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
        if magic != NBD_REQUEST_MAGIC {
            bail!("unexpected NBD request magic 0x{magic:08x}");
        }
        Ok(Self {
            flags: u16::from_be_bytes([raw[4], raw[5]]),
            cmd: u16::from_be_bytes([raw[6], raw[7]]),
            handle: u64::from_be_bytes([
                raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
            ]),
            offset: u64::from_be_bytes([
                raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
            ]),
            len: u32::from_be_bytes([raw[24], raw[25], raw[26], raw[27]]),
        })
    }

    #[cfg(test)]
    pub(super) fn encode(&self) -> [u8; REQUEST_BYTES] {
        let mut out = [0u8; REQUEST_BYTES];
        out[0..4].copy_from_slice(&NBD_REQUEST_MAGIC.to_be_bytes());
        out[4..6].copy_from_slice(&self.flags.to_be_bytes());
        out[6..8].copy_from_slice(&self.cmd.to_be_bytes());
        out[8..16].copy_from_slice(&self.handle.to_be_bytes());
        out[16..24].copy_from_slice(&self.offset.to_be_bytes());
        out[24..28].copy_from_slice(&self.len.to_be_bytes());
        out
    }
}

struct Reply {
    handle: u64,
    error: u32,
    payload: Option<Vec<u8>>,
}

impl Reply {
    fn header(&self) -> [u8; REPLY_BYTES] {
        let mut out = [0u8; REPLY_BYTES];
        out[0..4].copy_from_slice(&NBD_REPLY_MAGIC.to_be_bytes());
        out[4..8].copy_from_slice(&self.error.to_be_bytes());
        out[8..16].copy_from_slice(&self.handle.to_be_bytes());
        out
    }
}

/// Serves one connected kernel NBD socket until `NBD_CMD_DISC`, EOF or error.
pub(super) async fn serve_connection<R: BlockReader>(
    stream: UnixStream,
    reader: Arc<R>,
    max_in_flight: usize,
) -> Result<()> {
    let max_in_flight = max_in_flight.max(1);
    let (mut rx, mut tx_stream) = stream.into_split();
    let (reply_tx, mut reply_rx) = mpsc::channel::<Reply>(max_in_flight * 2);

    let writer = tokio::spawn(async move {
        while let Some(reply) = reply_rx.recv().await {
            tx_stream
                .write_all(&reply.header())
                .await
                .context("writing NBD reply header")?;
            if let Some(payload) = reply.payload {
                tx_stream
                    .write_all(&payload)
                    .await
                    .context("writing NBD reply payload")?;
            }
        }
        anyhow::Ok(())
    });

    let permits = Arc::new(Semaphore::new(max_in_flight));
    let mut in_flight = JoinSet::new();
    let mut read_error: Option<anyhow::Error> = None;

    loop {
        while in_flight.try_join_next().is_some() {}
        let mut header = [0u8; REQUEST_BYTES];
        match rx.read_exact(&mut header).await {
            Ok(_) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
            Err(e) => {
                read_error = Some(anyhow::Error::from(e).context("reading NBD request"));
                break;
            }
        }
        let req = match Request::decode(&header) {
            Ok(req) => req,
            Err(e) => {
                read_error = Some(e);
                break;
            }
        };
        match req.cmd {
            NBD_CMD_DISC => break,
            NBD_CMD_FLUSH => {
                if reply_tx
                    .send(Reply {
                        handle: req.handle,
                        error: 0,
                        payload: None,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            NBD_CMD_WRITE => {
                if req.len > MAX_REQUEST_BYTES {
                    read_error = Some(anyhow::anyhow!(
                        "write request length {} exceeds limit",
                        req.len
                    ));
                    break;
                }
                if req.len > 0 {
                    let mut discard = vec![0u8; req.len as usize];
                    if let Err(e) = rx.read_exact(&mut discard).await {
                        read_error = Some(
                            anyhow::Error::from(e).context("draining read-only NBD write payload"),
                        );
                        break;
                    }
                }
                if reply_tx
                    .send(Reply {
                        handle: req.handle,
                        error: NBD_EROFS,
                        payload: None,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            NBD_CMD_TRIM => {
                if reply_tx
                    .send(Reply {
                        handle: req.handle,
                        error: NBD_EROFS,
                        payload: None,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            NBD_CMD_READ => {
                let end = req.offset.checked_add(u64::from(req.len));
                if req.len > MAX_REQUEST_BYTES || end.is_none_or(|end| end > reader.size()) {
                    if reply_tx
                        .send(Reply {
                            handle: req.handle,
                            error: NBD_EINVAL,
                            payload: None,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }
                let Ok(permit) = permits.clone().acquire_owned().await else {
                    break;
                };
                let reader = reader.clone();
                let reply_tx = reply_tx.clone();
                in_flight.spawn(async move {
                    let _permit = permit;
                    let reply = match reader.read_at(req.offset, req.len as usize).await {
                        Ok(data) if data.len() == req.len as usize => Reply {
                            handle: req.handle,
                            error: 0,
                            payload: Some(data),
                        },
                        Ok(_) => Reply {
                            handle: req.handle,
                            error: NBD_EIO,
                            payload: None,
                        },
                        Err(code) => Reply {
                            handle: req.handle,
                            error: code,
                            payload: None,
                        },
                    };
                    let _ = reply_tx.send(reply).await;
                });
            }
            _ => {
                if reply_tx
                    .send(Reply {
                        handle: req.handle,
                        error: NBD_EINVAL,
                        payload: None,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    }

    while in_flight.join_next().await.is_some() {}
    drop(reply_tx);
    let write_result = writer.await.context("joining NBD writer task")?;
    if let Some(err) = read_error {
        return Err(err);
    }
    write_result
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MemDevice {
        data: Vec<u8>,
        fail_offset: Option<u64>,
    }

    impl BlockReader for MemDevice {
        fn size(&self) -> u64 {
            self.data.len() as u64
        }

        fn read_at(
            &self,
            offset: u64,
            len: usize,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<Vec<u8>, u32>> + Send + '_>> {
            Box::pin(async move {
                if self.fail_offset == Some(offset) {
                    return Err(NBD_EIO);
                }
                let start = offset as usize;
                Ok(self.data[start..start + len].to_vec())
            })
        }
    }

    async fn read_reply(client: &mut UnixStream, payload_len: usize) -> (u32, u64, Vec<u8>) {
        let mut raw = [0u8; REPLY_BYTES];
        client.read_exact(&mut raw).await.unwrap();
        let magic = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
        assert_eq!(magic, NBD_REPLY_MAGIC);
        let error = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
        let handle = u64::from_be_bytes([
            raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
        ]);
        let mut data = Vec::new();
        if error == 0 && payload_len > 0 {
            data.resize(payload_len, 0);
            client.read_exact(&mut data).await.unwrap();
        }
        (error, handle, data)
    }

    #[tokio::test]
    async fn serves_reads_rejects_writes_and_handles_errors_and_disconnect() {
        let data: Vec<u8> = (0..8192u32).map(|i| (i % 251) as u8).collect();
        let device = Arc::new(MemDevice {
            data: data.clone(),
            fail_offset: Some(4096),
        });
        let (server, mut client) = UnixStream::pair().unwrap();
        let task = tokio::spawn(serve_connection(server, device, 4));

        let read_ok = Request {
            flags: 0,
            cmd: NBD_CMD_READ,
            handle: 11,
            offset: 100,
            len: 512,
        };
        client.write_all(&read_ok.encode()).await.unwrap();
        let (err, handle, payload) = read_reply(&mut client, 512).await;
        assert_eq!(err, 0);
        assert_eq!(handle, 11);
        assert_eq!(payload, data[100..612]);

        let write_req = Request {
            flags: 0,
            cmd: NBD_CMD_WRITE,
            handle: 12,
            offset: 0,
            len: 16,
        };
        client.write_all(&write_req.encode()).await.unwrap();
        client.write_all(&[0xaa; 16]).await.unwrap();
        let (err, handle, _) = read_reply(&mut client, 0).await;
        assert_eq!(err, NBD_EROFS);
        assert_eq!(handle, 12);

        let trim_req = Request {
            flags: 0,
            cmd: NBD_CMD_TRIM,
            handle: 13,
            offset: 0,
            len: 4096,
        };
        client.write_all(&trim_req.encode()).await.unwrap();
        let (err, handle, _) = read_reply(&mut client, 0).await;
        assert_eq!(err, NBD_EROFS);
        assert_eq!(handle, 13);

        let flush_req = Request {
            flags: 0,
            cmd: NBD_CMD_FLUSH,
            handle: 14,
            offset: 0,
            len: 0,
        };
        client.write_all(&flush_req.encode()).await.unwrap();
        let (err, handle, _) = read_reply(&mut client, 0).await;
        assert_eq!(err, 0);
        assert_eq!(handle, 14);

        let read_eio = Request {
            flags: 0,
            cmd: NBD_CMD_READ,
            handle: 15,
            offset: 4096,
            len: 256,
        };
        client.write_all(&read_eio.encode()).await.unwrap();
        let (err, handle, _) = read_reply(&mut client, 256).await;
        assert_eq!(err, NBD_EIO);
        assert_eq!(handle, 15);

        let read_oob = Request {
            flags: 0,
            cmd: NBD_CMD_READ,
            handle: 16,
            offset: 8000,
            len: 512,
        };
        client.write_all(&read_oob.encode()).await.unwrap();
        let (err, handle, _) = read_reply(&mut client, 512).await;
        assert_eq!(err, NBD_EINVAL);
        assert_eq!(handle, 16);

        let disc = Request {
            flags: 0,
            cmd: NBD_CMD_DISC,
            handle: 17,
            offset: 0,
            len: 0,
        };
        client.write_all(&disc.encode()).await.unwrap();
        task.await.unwrap().unwrap();
    }
}
