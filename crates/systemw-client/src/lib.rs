//! Client for the `systemw` local management API (systemw.md §5.6).
//!
//! The transport is a Unix domain socket carrying newline-delimited JSON
//! envelopes defined by [`systemw_protocol::admin`]. Both request and response
//! envelopes are version-checked; a mismatched daemon/CLI pair fails loudly
//! instead of misinterpreting fields. The scaffold implements request/response
//! for read-only operations; socket permission and `SO_PEERCRED` checks live
//! on the server side.

use std::path::Path;

use serde_json::Error as JsonError;
use systemw_protocol::admin::{
    ADMIN_PROTOCOL_VERSION, AdminFrameError, AdminRequest, AdminResponse, MAX_ADMIN_FRAME_BYTES,
    decode_response_frame, encode_request_frame,
};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

/// Client-side error.
#[derive(Debug, Error)]
pub enum ClientError {
    /// Socket connection or I/O failure.
    #[error("admin socket I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Request encoding failure.
    #[error("invalid admin request frame: {0}")]
    Encode(#[from] JsonError),
    /// Response protocol/version/framing failure.
    #[error("invalid admin response frame: {0}")]
    Decode(#[from] AdminFrameError),
    /// Peer closed the connection before answering.
    #[error("admin server closed the connection")]
    ConnectionClosed,
    /// Response frame exceeded [`MAX_ADMIN_FRAME_BYTES`].
    #[error("admin response frame exceeds {MAX_ADMIN_FRAME_BYTES} bytes")]
    FrameTooLarge,
    /// The daemon reported an application/protocol error.
    #[error("admin server error ({code}): {message}")]
    Admin {
        /// Stable error code from the daemon.
        code: String,
        /// Human-readable message.
        message: String,
    },
}

/// Connected local management API client.
pub struct AdminClient {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl AdminClient {
    /// Connects to the control socket at `path`.
    pub async fn connect(path: impl AsRef<Path>) -> Result<Self, ClientError> {
        let stream = UnixStream::connect(path).await?;
        let (reader, writer) = stream.into_split();
        Ok(Self {
            reader: BufReader::new(reader),
            writer,
        })
    }

    /// Sends one request and awaits its version-checked response.
    pub async fn request(&mut self, request: &AdminRequest) -> Result<AdminResponse, ClientError> {
        let frame = encode_request_frame(request)?;
        self.writer.write_all(&frame).await?;
        self.writer.flush().await?;
        self.read_response().await
    }

    /// Sends a request followed immediately by raw payload bytes on the same
    /// connection (used by `PutBlob` and `SecretSet`), then reads the
    /// version-checked JSON response.
    pub async fn request_with_payload(
        &mut self,
        request: &AdminRequest,
        payload: &[u8],
    ) -> Result<AdminResponse, ClientError> {
        let frame = encode_request_frame(request)?;
        self.writer.write_all(&frame).await?;
        self.writer.write_all(payload).await?;
        self.writer.flush().await?;
        self.read_response().await
    }

    /// Uploads a secret value off the JSON channel.
    pub async fn secret_set(
        &mut self,
        name: &str,
        value: &[u8],
    ) -> Result<AdminResponse, ClientError> {
        let request = AdminRequest::SecretSet {
            name: name.to_owned(),
            value_len: value.len() as u32,
        };
        self.request_with_payload(&request, value).await
    }

    /// Uploads artifact bytes and then references them in `PublishApp`.
    pub async fn put_blob(
        &mut self,
        digest: &systemw_protocol::digest::ContentDigest,
        bytes: &[u8],
    ) -> Result<AdminResponse, ClientError> {
        let request = AdminRequest::PutBlob {
            digest: digest.clone(),
            size_bytes: bytes.len() as u64,
        };
        self.request_with_payload(&request, bytes).await
    }

    async fn read_response(&mut self) -> Result<AdminResponse, ClientError> {
        let mut line = Vec::new();
        let mut limited = (&mut self.reader).take((MAX_ADMIN_FRAME_BYTES as u64).saturating_add(1));
        let read = limited.read_until(b'\n', &mut line).await?;
        if read == 0 {
            return Err(ClientError::ConnectionClosed);
        }
        if line.len() > MAX_ADMIN_FRAME_BYTES {
            return Err(ClientError::FrameTooLarge);
        }
        Ok(decode_response_frame(&line)?)
    }

    /// Sends a request and maps an `Error` response to [`ClientError::Admin`].
    pub async fn request_ok(
        &mut self,
        request: &AdminRequest,
    ) -> Result<AdminResponse, ClientError> {
        match self.request(request).await? {
            AdminResponse::Error { error } => Err(ClientError::Admin {
                code: error.code,
                message: error.message,
            }),
            other => Ok(other),
        }
    }

    /// Convenience wrapper for `Ping`.
    pub async fn ping(&mut self) -> Result<AdminResponse, ClientError> {
        self.request_ok(&AdminRequest::Ping).await
    }

    /// Convenience wrapper for `NodeStatus`.
    pub async fn node_status(&mut self) -> Result<AdminResponse, ClientError> {
        self.request_ok(&AdminRequest::NodeStatus).await
    }

    /// Protocol version this client speaks.
    pub const fn protocol_version() -> u32 {
        ADMIN_PROTOCOL_VERSION
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use systemw_protocol::admin::{decode_request_frame, encode_response_frame};
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn ping_roundtrips_with_versioned_envelopes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (r, mut w) = stream.into_split();
            let mut reader = BufReader::new(r);
            let mut line = Vec::new();
            reader.read_until(b'\n', &mut line).await.unwrap();
            let request = decode_request_frame(&line).unwrap();
            assert_eq!(request, AdminRequest::Ping);
            let response = AdminResponse::Pong {
                protocol_version: ADMIN_PROTOCOL_VERSION,
            };
            w.write_all(&encode_response_frame(&response).unwrap())
                .await
                .unwrap();
        });

        let mut client = AdminClient::connect(&path).await.unwrap();
        let response = client.ping().await.unwrap();
        assert_eq!(
            response,
            AdminResponse::Pong {
                protocol_version: ADMIN_PROTOCOL_VERSION
            }
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn version_mismatch_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (r, mut w) = stream.into_split();
            let mut reader = BufReader::new(r);
            let mut line = Vec::new();
            reader.read_until(b'\n', &mut line).await.unwrap();
            w.write_all(b"{\"admin_version\":1,\"result\":\"pong\",\"protocol_version\":1}\n")
                .await
                .unwrap();
        });

        let mut client = AdminClient::connect(&path).await.unwrap();
        let err = client.ping().await.unwrap_err();
        assert!(matches!(
            err,
            ClientError::Decode(AdminFrameError::UnsupportedVersion { .. })
        ));
        server.await.unwrap();
    }
}
