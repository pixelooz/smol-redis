use std::io::Cursor;

use anyhow::Context;
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::{bail_other, other};

/// A single RESP2 protocol Frame. A Frame is a single discrete unit of data transmitted between
/// the server and the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Simple string: `+<utf8>\r\n`
    Simple(String),
    /// Error message: `-<utf8>\r\n`
    Error(String),
    /// Signed `i64` integer: `:<i64>\r\n`
    Integer(i64),
    /// Binary Safe Bulk string: `$<len>\r\n<bytes>\r\n`
    Bulk(Bytes),
    /// Null bulk (`$-1\r\n`) or null array (`*-1\r\n`).
    /// Always encodes as `$-1\r\n`.
    Null,
    /// Recursive array of frames: `*<count>\r\n<frames>...`
    Array(Vec<Frame>),
}

#[derive(Debug)]
pub enum Error {
    /// Not enough bytes in buffer to complete a `Frame`; read more from TCP while preserving
    /// the current buffer.
    Incomplete,
    /// The wire data violates RESP2 (invalid prefix, bad UTF-8, invalid integer,
    /// negative length < -1, missing trailing CRLF, etc.).
    Other(anyhow::Error),
}

impl From<anyhow::Error> for Error {
    fn from(err: anyhow::Error) -> Self {
        Self::Other(err)
    }
}

impl Frame {
    /// Validates that a complete RESP2 frame is available starting at `src.position()`
    /// without allocating any `String`, `Vec`, or `Bytes`.
    ///
    /// # Behavior & Invariants
    /// - On `Ok(())`, `src.position()` must point to the first byte *after* the
    ///   validated frame (so pipelined frames remain untouched behind it).
    /// - On `Err(Error::Incomplete)`, more bytes are needed from TCP.
    /// - On `Err(Error::Other(_))`, the input is malformed and the connection
    ///   should be rejected.
    ///
    /// # Wire Edge Cases
    /// - `b'+'` / `b'-'`: validate the line exists (terminated by `\r\n`).
    /// - `b':'`: validate the line parses as a valid `i64`.
    /// - `b'$'`: read signed length `len`:
    ///   - `len == -1` -> valid `Null` frame (no payload follows).
    ///   - `len < -1`  -> `Error::Other`.
    ///   - `len >= 0`  -> verify `len` payload bytes exist, skip them, and verify
    ///     the next 2 bytes are literally `b"\r\n"`.
    /// - `b'*'`: read signed count `len`:
    ///   - `len == -1` -> valid `Null` frame.
    ///   - `len < -1`  -> `Error::Other`.
    ///   - `len >= 0`  -> recursively call `Frame::check(src)` `len` times.
    /// - Any other prefix byte -> `Error::Other`.
    pub fn check(src: &mut Cursor<&[u8]>) -> Result<(), Error> {
        match get_u8(src)? {
            b'+' | b'-' => _ = get_line(src)?,
            b':' => _ = get_decimal(src)?,
            b'$' => {
                match get_decimal(src)? {
                    len if len < -1 => bail_other!("invalid payload"),
                    -1 => {}
                    len if len >= 0 => {
                        skip(src, usize::try_from(len).unwrap())?;
                        return expect_crlf(src);
                    }
                    _ => unreachable!("how did we even get here?"),
                };
            }
            b'*' => match get_decimal(src)? {
                len if len < -1 => bail_other!("invalid payload"),
                -1 => {}
                len if len >= 0 => {
                    for _ in 0..len {
                        Self::check(src)?;
                    }
                }
                _ => unreachable!("how did we even get here?"),
            },
            _ => return Err(other!("unsupported type")),
        }
        Ok(())
    }

    /// Parses one complete RESP2 frame starting at `src.position()`.
    ///
    /// # Behavior & Invariants
    /// - Assumes `Frame::check` already succeeded on the same buffer (with cursor
    ///   reset to the start of the frame), though it should still return proper
    ///   `Error` variants rather than panicking.
    /// - Advances `src.position()` to the exact byte immediately following the frame.
    /// - For `Bulk`, copy the exact `len` bytes into `Bytes::copy_from_slice(...)`,
    ///   advance past the payload, and verify + consume the trailing `\r\n`.
    ///   Do NOT use `get_line` for bulk payloads because payloads may contain `\r\n`.
    pub fn parse(src: &mut Cursor<&[u8]>) -> Result<Frame, Error> {
        match get_u8(src)? {
            ident @ (b'+' | b'-') => {
                let line = get_line(src)?;
                let Ok(valid_str) = str::from_utf8(line) else {
                    bail_other!("not valid utf-8")
                };
                if ident == b'+' {
                    Ok(Frame::Simple(valid_str.into()))
                } else {
                    Ok(Frame::Error(valid_str.into()))
                }
            }
            b':' => {
                let decimal = get_decimal(src)?;
                Ok(Frame::Integer(decimal))
            }
            b'$' => match get_decimal(src)? {
                len if len < -1 => Err(other!("invalid payload")),
                -1 => Ok(Frame::Null),
                len if len >= 0 => {
                    let len = usize::try_from(len).expect("should be valid usize");
                    if src.remaining() < len {
                        return Err(Error::Incomplete);
                    }
                    let slice = &src.chunk()[..len];
                    let bulk = Bytes::copy_from_slice(slice);
                    src.advance(len);
                    expect_crlf(src)?;
                    Ok(Frame::Bulk(bulk))
                }
                _ => unreachable!("how did we even get here?"),
            },
            b'*' => match get_decimal(src)? {
                len if len < -1 => Err(other!("invalid payload")),
                -1 => Ok(Frame::Null),
                len if len >= 0 => {
                    let len = usize::try_from(len).expect("should be valid usize");
                    let mut frames = Vec::with_capacity(len);
                    for _ in 0..len {
                        frames.push(Self::parse(src)?);
                    }
                    Ok(Frame::Array(frames))
                }
                _ => unreachable!("how did we even get here?"),
            },
            _ => bail_other!("unsupported type"),
        }
    }

    /// Serializes this frame into RESP2 wire format, appending directly to `dst`.
    ///
    /// # Wire Formats
    /// - `Simple(s)`  -> `+{s}\r\n`
    /// - `Error(s)`   -> `-{s}\r\n`
    /// - `Integer(n)` -> `:{n}\r\n`
    /// - `Null`       -> `$-1\r\n`
    /// - `Bulk(b)`    -> `${b.len()}\r\n{b}\r\n`
    /// - `Array(v)`   -> `*{v.len()}\r\n` followed by `item.encode(dst)` for each item
    pub fn encode(&self, dst: &mut BytesMut) {
        match self {
            Frame::Array(frames) => {
                let len = frames.len().to_string();
                dst.put_u8(b'*');
                dst.put_slice(len.as_bytes());
                dst.put_slice(b"\r\n");
                for frame in frames {
                    frame.encode(dst);
                }
            }
            Frame::Null => dst.put_slice(b"$-1\r\n"),
            Frame::Simple(data) => {
                dst.put_u8(b'+');
                dst.put_slice(data.as_bytes());
                dst.put_slice(b"\r\n");
            }
            Frame::Error(data) => {
                dst.put_u8(b'-');
                dst.put_slice(data.as_bytes());
                dst.put_slice(b"\r\n");
            }
            Frame::Integer(data) => {
                let data = data.to_string();
                dst.put_u8(b':');
                dst.put_slice(data.as_bytes());
                dst.put_slice(b"\r\n");
            }
            Frame::Bulk(bytes) => {
                let len = bytes.len().to_string();
                dst.put_u8(b'$');
                dst.put_slice(len.as_bytes());
                dst.put_slice(b"\r\n");
                dst.put_slice(bytes);
                dst.put_slice(b"\r\n");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Private Cursor Helpers
// ---------------------------------------------------------------------------

/// Reads and consumes a single byte from `src`.
/// Returns `Error::Incomplete` if no bytes remain.
fn get_u8(src: &mut Cursor<&[u8]>) -> Result<u8, Error> {
    if !src.has_remaining() {
        return Err(Error::Incomplete);
    }
    Ok(src.get_u8())
}

/// Scans forward from `src.position()` for the next `\r\n`.
///
/// # Behavior & Invariants
/// - Returns the byte slice *excluding* `\r\n`.
/// - Advances `src` past the `\r\n` delimiter.
/// - Returns `Error::Incomplete` if `\r\n` is not found before the end of `src`.
fn get_line<'a>(src: &mut Cursor<&'a [u8]>) -> Result<&'a [u8], Error> {
    let start = usize::try_from(src.position()).context("'src' position larger than usize")?;
    let slice = src.get_ref();
    let mut idx = start;
    while idx + 1 < slice.len() {
        if slice[idx] == b'\r' && slice[idx + 1] == b'\n' {
            let line = &slice[start..idx];
            src.set_position(u64::try_from(idx + 2).expect("should literally be impossible"));
            return Ok(line);
        }
        idx += 1;
    }
    Err(Error::Incomplete)
}

/// Reads a `\r\n`-terminated ASCII base-10 signed integer (`i64`).
///
/// # Behavior & Invariants
/// - Propagates `Error::Incomplete` if the line is incomplete.
/// - Maps UTF-8 or integer parse failures into `Error::Other`.
fn get_decimal(src: &mut Cursor<&[u8]>) -> Result<i64, Error> {
    let line = get_line(src)?;
    let utf_8 = str::from_utf8(line).context("input not utf-8")?;
    utf_8
        .parse::<i64>()
        .map_err(|err| other!("not valid i64: {err}"))
}

/// Advances `src` by `n` bytes if at least `n` bytes remain; otherwise returns
/// `Error::Incomplete` without advancing.
fn skip(src: &mut Cursor<&[u8]>, n: usize) -> Result<(), Error> {
    if src.remaining() < n {
        return Err(Error::Incomplete);
    }
    src.advance(n);
    Ok(())
}

/// Verifies that the next 2 bytes in `src` are `b"\r\n"` and consumes them.
///
/// # Errors
/// - `Error::Incomplete` if fewer than 2 bytes remain.
/// - `Error::Other` if 2+ bytes remain but are not `b"\r\n"`.
fn expect_crlf(src: &mut Cursor<&[u8]>) -> Result<(), Error> {
    let slice = src.chunk();
    match slice.len() {
        0..=1 => {
            return Err(Error::Incomplete);
        }
        2.. if slice[0..2] == *b"\r\n" => {
            src.advance(2);
        }
        _ => bail_other!("expected crlf; found: {:?}", &slice[0..2]),
    }
    Ok(())
}
