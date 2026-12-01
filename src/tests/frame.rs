#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use bytes::{Bytes, BytesMut};

    use crate::frame::{Error, Frame};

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
