use std::io::Cursor;

use anyhow::Context;
use bytes::{Buf, BufMut, Bytes, BytesMut};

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

/// Convenience macro to construct an `Error::Other` variant from a format string
/// and optional arguments (backed by `anyhow::anyhow!`).
#[macro_export]
macro_rules! other {
    ($($args:tt)+) => {
        $crate::frame::Error::Other(anyhow::anyhow!($($args)+))
    };
}

/// Convenience macro to early-return an `Err(Error::Other(...))` from the current function,
/// accepting the same formatting arguments as `other!`.
#[macro_export]
macro_rules! bail_other {
    ($($args:tt)+) => {
        return Err($crate::other!($($args)+))
    };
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
    utf_8.parse::<i64>().map_err(|err| other!("not valid i64: {err}"))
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Verifies exact RESP2 wire bytes for every variant (not just round-trip,
    /// which would hide matching bugs in both `encode` and `parse`), plus
    /// checks that `encode` appends without clobbering existing buffer data.
    #[test]
    fn encode_matches_resp2_wire_spec() {
        let max_wire = format!(":{}\r\n", i64::MAX);
        let min_wire = format!(":{}\r\n", i64::MIN);

        let cases: &[(&str, Frame, &[u8])] = &[
            ("simple", Frame::Simple("OK".into()), b"+OK\r\n"),
            ("empty simple", Frame::Simple(String::new()), b"+\r\n"),
            ("error", Frame::Error("ERR unknown command".into()), b"-ERR unknown command\r\n"),
            ("zero int", Frame::Integer(0), b":0\r\n"),
            ("positive int", Frame::Integer(42), b":42\r\n"),
            ("negative int", Frame::Integer(-2), b":-2\r\n"),
            ("i64 max", Frame::Integer(i64::MAX), max_wire.as_bytes()),
            ("i64 min", Frame::Integer(i64::MIN), min_wire.as_bytes()),
            ("null", Frame::Null, b"$-1\r\n"),
            ("empty bulk", Frame::Bulk(Bytes::new()), b"$0\r\n\r\n"),
            ("bulk", Frame::Bulk(Bytes::from_static(b"hello")), b"$5\r\nhello\r\n"),
            ("empty array", Frame::Array(vec![]), b"*0\r\n"),
            (
                "command array",
                Frame::Array(vec![
                    Frame::Bulk(Bytes::from_static(b"SET")),
                    Frame::Bulk(Bytes::from_static(b"k")),
                    Frame::Bulk(Bytes::from_static(b"v")),
                ]),
                b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n",
            ),
        ];

        for (name, frame, expected) in cases {
            let mut buf = BytesMut::new();
            frame.encode(&mut buf);
            assert_eq!(buf.as_ref(), *expected, "wire mismatch for case `{name}`");
        }

        // `encode` must append to `dst`, never overwrite existing buffered frames.
        let mut buf = BytesMut::from(&b"+FIRST\r\n"[..]);
        Frame::Simple("SECOND".into()).encode(&mut buf);
        assert_eq!(buf.as_ref(), b"+FIRST\r\n+SECOND\r\n");
    }

    /// Every variant—including boundary integers, empty payloads, and nested
    /// heterogeneous arrays—must survive `encode -> check -> parse` intact and
    /// leave the cursor at the exact end of the buffer.
    #[test]
    fn roundtrip_all_variants_and_nested_arrays() {
        let frames = [
            Frame::Simple("PONG".into()),
            Frame::Simple(String::new()),
            Frame::Error("ERR syntax".into()),
            Frame::Integer(0),
            Frame::Integer(-1),
            Frame::Integer(i64::MIN),
            Frame::Integer(i64::MAX),
            Frame::Null,
            Frame::Bulk(Bytes::new()),
            Frame::Bulk(Bytes::from_static(b"hello world")),
            Frame::Array(vec![]),
            Frame::Array(vec![
                Frame::Simple("OK".into()),
                Frame::Integer(-42),
                Frame::Null,
                Frame::Bulk(Bytes::from_static(b"a\r\nb")),
                Frame::Array(vec![Frame::Error("ERR nested".into()), Frame::Bulk(Bytes::new())]),
            ]),
        ];

        for frame in frames {
            let mut buf = BytesMut::new();
            frame.encode(&mut buf);

            let mut cursor = Cursor::new(buf.as_ref());
            Frame::check(&mut cursor).unwrap_or_else(|e| panic!("check failed for {frame:?}: {e:?}"));
            assert_eq!(
                cursor.position(),
                buf.len() as u64,
                "check did not consume exact frame length for {frame:?}"
            );

            cursor.set_position(0);
            let parsed = Frame::parse(&mut cursor).unwrap_or_else(|e| panic!("parse failed for {frame:?}: {e:?}"));
            assert_eq!(parsed, frame);
            assert_eq!(
                cursor.position(),
                buf.len() as u64,
                "parse did not consume exact frame length for {frame:?}"
            );
        }
    }

    /// RESP2 encodes null arrays as `*-1\r\n`. Both `check` and `parse` must
    /// accept it and decode to `Frame::Null`.
    #[test]
    fn null_array_parses_to_null_frame() {
        let raw = b"*-1\r\n";

        let mut cursor = Cursor::new(raw.as_slice());
        Frame::check(&mut cursor).expect("null array must pass check");
        assert_eq!(cursor.position(), raw.len() as u64);

        cursor.set_position(0);
        let frame = Frame::parse(&mut cursor).expect("null array must parse");
        assert_eq!(frame, Frame::Null);
        assert_eq!(cursor.position(), raw.len() as u64);
    }

    /// Bulk strings are length-prefixed and binary-safe: embedded `\r\n`, NUL
    /// bytes, and invalid UTF-8 sequences must pass through untouched.
    #[test]
    fn bulk_string_is_binary_safe() {
        let cases: &[(&[u8], &[u8])] = &[(b"$6\r\nab\r\ncd\r\n", b"ab\r\ncd"), (b"$4\r\n\x00\xff\r\n\r\n", b"\x00\xff\r\n")];

        for (raw, expected_payload) in cases {
            let mut cursor = Cursor::new(*raw);
            Frame::check(&mut cursor).expect("binary bulk frame must pass check");
            assert_eq!(cursor.position(), raw.len() as u64);

            cursor.set_position(0);
            let frame = Frame::parse(&mut cursor).expect("binary bulk frame must parse");
            assert_eq!(frame, Frame::Bulk(Bytes::copy_from_slice(expected_payload)));
            assert_eq!(cursor.position(), raw.len() as u64);
        }
    }

    /// Every proper prefix `0..wire.len()` of a valid frame—including a TCP
    /// split right between `\r` and `\n`—must return `Err(Error::Incomplete)`
    /// (never `Error::Other`, and never panic) in both `check` and `parse`.
    #[test]
    fn split_packet_returns_incomplete_at_every_byte_boundary() {
        let samples: &[&[u8]] = &[
            b"+OK\r\n",
            b":-12345\r\n",
            b"$-1\r\n",
            b"*-1\r\n",
            b"$6\r\nab\r\ncd\r\n",
            b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n*1\r\n:99\r\n",
        ];

        for wire in samples {
            for cut in 0..wire.len() {
                let partial = &wire[..cut];

                let check_res = Frame::check(&mut Cursor::new(partial));
                assert!(
                    matches!(check_res, Err(Error::Incomplete)),
                    "check should return Incomplete for cut={cut} on {partial:?}, got {check_res:?}"
                );

                let parse_res = Frame::parse(&mut Cursor::new(partial));
                assert!(
                    matches!(parse_res, Err(Error::Incomplete)),
                    "parse should return Incomplete for cut={cut} on {partial:?}, got {parse_res:?}"
                );
            }
        }
    }

    /// Pipelined frames sitting back-to-back in one buffer must parse
    /// sequentially starting from non-zero cursor offsets, leaving any trailing
    /// partial frame intact and reported as `Incomplete`.
    #[test]
    fn pipelined_frames_and_nonzero_cursor_offset() {
        let frames = [
            Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"PING")), Frame::Bulk(Bytes::from_static(b"hi"))]),
            Frame::Integer(7),
            Frame::Bulk(Bytes::from_static(b"ok")),
        ];

        let mut buf = BytesMut::new();
        for f in &frames {
            f.encode(&mut buf);
        }
        // Append an incomplete 4th frame right behind them.
        buf.extend_from_slice(b"$5\r\nhe");

        let mut cursor = Cursor::new(buf.as_ref());
        for expected in &frames {
            let start = cursor.position();
            Frame::check(&mut cursor).expect("complete pipelined frame must pass check");
            let end_after_check = cursor.position();
            assert!(end_after_check > start, "check must advance cursor");

            cursor.set_position(start);
            let parsed = Frame::parse(&mut cursor).expect("checked frame must parse");
            assert_eq!(&parsed, expected);
            assert_eq!(
                cursor.position(),
                end_after_check,
                "parse and check must consume the exact same number of bytes"
            );
        }

        assert!(matches!(Frame::check(&mut cursor), Err(Error::Incomplete)));
    }

    /// Structurally malformed RESP2 inputs must fail fast with `Error::Other`
    /// (never `Incomplete`) in both `check` and `parse`.
    #[test]
    fn malformed_frames_return_protocol_error() {
        let bad_inputs: &[(&str, &[u8])] = &[
            ("unknown prefix", b"?foo\r\n"),
            ("non-numeric integer", b":abc\r\n"),
            ("empty integer", b":\r\n"),
            ("integer overflow", b":99999999999999999999999999\r\n"),
            ("bulk length < -1", b"$-2\r\n"),
            ("non-numeric bulk length", b"$abc\r\n"),
            ("array length < -1", b"*-2\r\n"),
            ("non-numeric array length", b"*abc\r\n"),
            ("bulk missing trailing CRLF", b"$3\r\nabcXX"),
            ("bulk reversed LF CR", b"$3\r\nabc\n\r"),
            ("empty bulk missing trailing CRLF", b"$0\r\nXX"),
            ("malformed nested array element", b"*2\r\n+OK\r\n:bad\r\n"),
        ];

        for (name, raw) in bad_inputs {
            let check_res = Frame::check(&mut Cursor::new(*raw));
            assert!(
                matches!(check_res, Err(Error::Other(_))),
                "check should reject `{name}` ({raw:?}) with Error::Other, got {check_res:?}"
            );

            let parse_res = Frame::parse(&mut Cursor::new(*raw));
            assert!(
                matches!(parse_res, Err(Error::Other(_))),
                "parse should reject `{name}` ({raw:?}) with Error::Other, got {parse_res:?}"
            );
        }
    }

    /// Simple Strings and Errors must be valid UTF-8. Validating UTF-8 in
    /// `check` too (via `std::str::from_utf8`, which is zero-allocation) is
    /// good practice, and `parse` must always reject invalid UTF-8 bytes.
    #[test]
    fn invalid_utf8_in_simple_and_error_rejected() {
        let bad_utf8: &[&[u8]] = &[b"+\xff\xfe\r\n", b"-\xff\xfe\r\n"];

        for raw in bad_utf8 {
            let res = Frame::parse(&mut Cursor::new(*raw));
            assert!(
                matches!(res, Err(Error::Other(_))),
                "parse must reject invalid UTF-8 {raw:?}, got {res:?}"
            );
        }
    }
}
