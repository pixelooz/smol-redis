#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use crate::connection::{Connection, DEFAULT_MAX_FRAME_SIZE};
    use crate::frame::Frame;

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
