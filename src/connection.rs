use std::io::Cursor;

use anyhow::Context;
use bytes::{Buf, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::{
    bail_other,
    frame::{Error, Frame},
};

/// Initial capacity (4 KiB) for both read and write buffers.
const DEFAULT_BUF_CAPACITY: usize = 4 * 1024;

/// Default maximum permitted wire size (1 MiB) for a single RESP2 frame.
pub const DEFAULT_MAX_FRAME_SIZE: usize = 1024 * 1024;

/// Buffered async RESP2 frame transport over a [`TcpStream`].
///
/// Owns its read and write buffers so that partial reads survive future
/// cancellation (required for `tokio::select!` in Pub/Sub and shutdown) and
/// frame encoding avoids per-field syscalls.
pub struct Connection {
    stream: TcpStream,
    write_buffer: BytesMut,
    read_buffer: BytesMut,
    max_frame_size: usize,
}

impl Connection {
    /// Creates a new `Connection` wrapping `stream` with default buffer
    /// capacities and [`DEFAULT_MAX_FRAME_SIZE`].
    pub fn new(stream: TcpStream) -> Self {
        Self::with_max_frame_size(stream, DEFAULT_MAX_FRAME_SIZE)
    }

    /// Creates a new `Connection` with an explicit maximum single-frame byte
    /// limit.
    ///
    /// A single frame whose encoded wire length exceeds `max_frame_size`, or an
    /// incomplete prefix of length `>= max_frame_size`, causes [`read_frame`]
    /// to return an error.
    pub fn with_max_frame_size(stream: TcpStream, max_frame_size: usize) -> Self {
        Self {
            stream,
            write_buffer: BytesMut::with_capacity(DEFAULT_BUF_CAPACITY),
            read_buffer: BytesMut::with_capacity(DEFAULT_BUF_CAPACITY),
            max_frame_size,
        }
    }

    /// Reads and decodes the next RESP2 [`Frame`] from the connection.
    ///
    /// # Return Semantics
    /// - `Ok(Some(frame))`: A complete, valid frame of wire length
    ///   `<= max_frame_size` was decoded. Any trailing pipelined bytes remain
    ///   buffered for subsequent calls.
    /// - `Ok(None)`: The peer closed the connection cleanly on a frame boundary
    ///   (EOF with an empty `read_buf`).
    /// - `Err(_)`: Mid-frame EOF, protocol violation, frame exceeding
    ///   `max_frame_size`, or underlying socket I/O error. The connection must
    ///   be considered broken and dropped.
    ///
    /// # Cancellation Safety
    /// This method is cancel-safe. If dropped while pending (e.g., in a
    /// `tokio::select!` branch), all bytes already read from the socket remain
    /// intact in `self.read_buf` for the next call.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>, Error> {
        loop {
            if let frame @ Some(_) = self.parse_frame()? {
                return Ok(frame);
            }
            if self.read_buffer.len() >= self.max_frame_size {
                bail_other!("frame exceeds max size")
            }
            let bytes_read = self
                .stream
                .read_buf(&mut self.read_buffer)
                .await
                .context("reading stream into buffer failed")?;
            if bytes_read == 0 {
                if self.read_buffer.is_empty() {
                    return Ok(None);
                }
                bail_other!("connection was dropped mid delivery")
            }
        }
    }

    /// Encodes `frame` into the internal write buffer and flushes it completely
    /// to the underlying TCP stream.
    ///
    /// # Cancellation Safety
    /// This method is **not** cancel-safe: dropping it after a partial socket
    /// write may leave a truncated frame on the wire.
    pub async fn write_frame(&mut self, frame: &Frame) -> Result<(), Error> {
        self.write_buffer.clear();
        frame.encode(&mut self.write_buffer);
        self.stream
            .write_all_buf(&mut self.write_buffer)
            .await
            .context("writing buffer to stream failed")?;
        self.stream.flush().await.context("flushing data to stream")?;
        Ok(())
    }

    /// Attempts to validate and parse a single frame from the front of
    /// `self.read_buf` without performing I/O.
    ///
    /// - `Ok(Some(frame))`: Complete frame parsed and consumed from `read_buf`
    ///   (with wire length `<= self.max_frame_size`).
    /// - `Ok(None)`: Buffer contains an incomplete frame prefix; caller must
    ///   read more bytes.
    /// - `Err(_)`: Protocol error or complete frame exceeding `max_frame_size`.
    fn parse_frame(&mut self) -> Result<Option<Frame>, Error> {
        let mut cursor = Cursor::new(&self.read_buffer[..]);
        match Frame::check(&mut cursor) {
            Err(Error::Other(err)) => return Err(err.into()),
            Err(Error::Incomplete) => return Ok(None),
            Ok(_) => {}
        }
        let length = usize::try_from(cursor.position()).context("cursor position overflow")?;
        if self.max_frame_size < length {
            bail_other!("packet length exceeds max length")
        }
        cursor.set_position(0);
        let frame = Frame::parse(&mut cursor)?;
        // cursors from parse and check should arrive at the same location.
        debug_assert_eq!(cursor.position(), u64::try_from(length).context("failed conversion")?);
        self.read_buffer.advance(length);
        Ok(Some(frame))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    /// Spins up a loopback TCP pair and returns `(server_conn, raw_client_stream)`.
    async fn tcp_pair() -> (Connection, TcpStream) {
        tcp_pair_with_max(DEFAULT_MAX_FRAME_SIZE).await
    }

    async fn tcp_pair_with_max(max_frame_size: usize) -> (Connection, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (client, (server, _)) = tokio::try_join!(TcpStream::connect(addr), listener.accept()).unwrap();
        client.set_nodelay(true).unwrap();

        (Connection::with_max_frame_size(server, max_frame_size), client)
    }

    #[tokio::test]
    async fn read_frame_parses_command_array_and_binary_bulk() {
        let (mut conn, mut client) = tcp_pair().await;

        client.write_all(b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$5\r\nhello\r\n").await.unwrap();
        let frame = conn.read_frame().await.unwrap();
        assert_eq!(
            frame,
            Some(Frame::Array(vec![
                Frame::Bulk(Bytes::from_static(b"SET")),
                Frame::Bulk(Bytes::from_static(b"foo")),
                Frame::Bulk(Bytes::from_static(b"hello")),
            ]))
        );

        // Binary-safe bulk string containing embedded CRLF and NUL byte.
        client.write_all(b"$6\r\na\r\nb\0c\r\n").await.unwrap();
        let frame = conn.read_frame().await.unwrap();
        assert_eq!(frame, Some(Frame::Bulk(Bytes::from_static(b"a\r\nb\0c"))));
    }

    #[tokio::test]
    async fn read_frame_reassembles_byte_by_byte_fragments() {
        let (mut conn, mut client) = tcp_pair().await;

        let writer = tokio::spawn(async move {
            let wire = b"*2\r\n$4\r\nECHO\r\n$5\r\nworld\r\n";
            for &byte in wire {
                client.write_all(&[byte]).await.unwrap();
                client.flush().await.unwrap();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });

        let frame = conn.read_frame().await.unwrap();
        writer.await.unwrap();

        assert_eq!(
            frame,
            Some(Frame::Array(vec![
                Frame::Bulk(Bytes::from_static(b"ECHO")),
                Frame::Bulk(Bytes::from_static(b"world")),
            ]))
        );
    }

    #[tokio::test]
    async fn read_frame_handles_pipelined_frames_then_clean_eof() {
        let (mut conn, mut client) = tcp_pair().await;

        // Three frames coalesced into a single write, followed by clean TCP FIN.
        client.write_all(b"+PING\r\n:42\r\n$3\r\nbar\r\n").await.unwrap();
        client.shutdown().await.unwrap();

        assert_eq!(conn.read_frame().await.unwrap(), Some(Frame::Simple("PING".to_owned())));
        assert_eq!(conn.read_frame().await.unwrap(), Some(Frame::Integer(42)));
        assert_eq!(conn.read_frame().await.unwrap(), Some(Frame::Bulk(Bytes::from_static(b"bar"))));
        assert_eq!(conn.read_frame().await.unwrap(), None);
    }

    #[tokio::test]
    async fn read_frame_returns_none_on_immediate_clean_eof() {
        let (mut conn, mut client) = tcp_pair().await;
        client.shutdown().await.unwrap();

        assert_eq!(conn.read_frame().await.unwrap(), None);
    }

    #[tokio::test]
    async fn read_frame_errors_on_mid_frame_eof() {
        let (mut conn, mut client) = tcp_pair().await;

        // Truncated bulk string followed by EOF.
        client.write_all(b"$5\r\nhel").await.unwrap();
        client.shutdown().await.unwrap();

        assert!(conn.read_frame().await.is_err());
    }

    #[tokio::test]
    async fn read_frame_errors_on_protocol_violation() {
        let (mut conn, mut client) = tcp_pair().await;

        client.write_all(b"!not-resp2\r\n").await.unwrap();

        assert!(conn.read_frame().await.is_err());
    }

    #[tokio::test]
    async fn read_frame_enforces_max_size_without_breaking_pipelining() {
        // Exact limit: 16 bytes.
        let (mut conn, mut client) = tcp_pair_with_max(16).await;

        // Two pipelined frames of exactly 16 bytes each (32 bytes total > 16).
        // Both must succeed because each individual frame is <= 16 bytes.
        client.write_all(b"+1234567890123\r\n+abcdefghijklm\r\n").await.unwrap();

        assert_eq!(conn.read_frame().await.unwrap(), Some(Frame::Simple("1234567890123".to_owned())));
        assert_eq!(conn.read_frame().await.unwrap(), Some(Frame::Simple("abcdefghijklm".to_owned())));

        // A single 17-byte frame must be rejected.
        client.write_all(b"+12345678901234\r\n").await.unwrap();
        assert!(conn.read_frame().await.is_err());
    }

    #[tokio::test]
    async fn read_frame_rejects_unterminated_oversized_prefix_immediately() {
        let (mut conn, mut client) = tcp_pair_with_max(16).await;

        // 16 bytes with no CRLF, socket intentionally kept open.
        // Even 1 more byte guarantees final length >= 17 > 16, so read_frame
        // must fail immediately rather than waiting for more data.
        client.write_all(b"+123456789012345").await.unwrap();

        let res = tokio::time::timeout(Duration::from_millis(200), conn.read_frame())
            .await
            .expect("read_frame hung instead of rejecting oversized prefix");
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn read_frame_is_cancel_safe_across_select() {
        let (mut conn, mut client) = tcp_pair().await;

        // Send only the first part of an array frame.
        client.write_all(b"*2\r\n$3\r\nGET\r\n").await.unwrap();
        client.flush().await.unwrap();

        // Poll read_frame long enough for it to buffer the first half, then cancel it.
        let cancelled = tokio::select! {
            res = conn.read_frame() => panic!("unexpected completion: {res:?}"),
            () = tokio::time::sleep(Duration::from_millis(30)) => true,
        };
        assert!(cancelled);

        // Send the remaining bytes and verify the buffered prefix was preserved.
        client.write_all(b"$3\r\nkey\r\n").await.unwrap();
        client.flush().await.unwrap();

        assert_eq!(
            conn.read_frame().await.unwrap(),
            Some(Frame::Array(vec![
                Frame::Bulk(Bytes::from_static(b"GET")),
                Frame::Bulk(Bytes::from_static(b"key")),
            ]))
        );
    }

    #[tokio::test]
    async fn write_frame_encodes_and_flushes_sequence_cleanly() {
        let (mut conn, mut client) = tcp_pair().await;

        let frames = [
            Frame::Simple("OK".to_owned()),
            Frame::Error("ERR boom".to_owned()),
            Frame::Integer(-1),
            Frame::Null,
            Frame::Bulk(Bytes::from_static(b"hi\r\n")),
            Frame::Array(vec![Frame::Simple("a".to_owned()), Frame::Integer(7)]),
        ];

        for frame in &frames {
            conn.write_frame(frame).await.unwrap();
        }
        drop(conn);

        let mut raw = Vec::new();
        client.read_to_end(&mut raw).await.unwrap();
        assert_eq!(raw, b"+OK\r\n-ERR boom\r\n:-1\r\n$-1\r\n$4\r\nhi\r\n\r\n*2\r\n+a\r\n:7\r\n");
    }

    #[tokio::test]
    async fn write_frame_handles_payload_larger_than_initial_buffer() {
        let (mut conn, mut client) = tcp_pair().await;

        let payload = vec![b'x'; 128 * 1024];
        let frame = Frame::Bulk(Bytes::from(payload.clone()));

        let reader = tokio::spawn(async move {
            let mut raw = Vec::new();
            client.read_to_end(&mut raw).await.unwrap();
            raw
        });

        conn.write_frame(&frame).await.unwrap();
        drop(conn);

        let raw = reader.await.unwrap();
        assert_eq!(raw.len(), 9 + payload.len() + 2);
        assert_eq!(&raw[..9], b"$131072\r\n");
        assert_eq!(&raw[9..9 + payload.len()], payload.as_slice());
        assert_eq!(&raw[9 + payload.len()..], b"\r\n");
    }
}
