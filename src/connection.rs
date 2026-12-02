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

/// Maximum write buffer capacity allowed (8 Kib) if default is ever exceeded.
const MAX_RETAINED_WRITE_BUF_LEN: usize = 8 * 1024;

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

    /// Encodes `frame` into the internal write buffer and flushes it completely to the underlying
    /// TCP stream.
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
        self.stream
            .flush()
            .await
            .context("flushing data to stream")?;

        // ! NOTE: This could be taken care of better if we keep track of how often capacity
        // is exceeded, but ehh.
        if self.write_buffer.capacity() > MAX_RETAINED_WRITE_BUF_LEN {
            self.write_buffer = BytesMut::with_capacity(DEFAULT_BUF_CAPACITY);
        }
        Ok(())
    }

    /// Attempts to validate and parse a single frame from the front of `self.read_buf` without
    /// performing I/O.
    ///
    /// - `Ok(Some(frame))`: Complete frame parsed and consumed from `read_buf`
    ///   (with wire length `<= self.max_frame_size`).
    /// - `Ok(None)`: Buffer contains an incomplete frame prefix; caller must read more bytes.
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
        debug_assert_eq!(
            cursor.position(),
            u64::try_from(length).context("failed conversion")?
        );
        self.read_buffer.advance(length);
        Ok(Some(frame))
    }
}
