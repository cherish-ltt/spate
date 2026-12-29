//! 回归测试：双向完成的流应释放 `max_concurrent_streams` 配额，且超限入站新流不被静默 ACK。
//!
//! 运行：`cargo test --test repro_stream_quota_leak`
//! 缺陷跟踪：https://github.com/cherish-ltt/spate/issues/1

mod common;

use std::time::Duration;

use spate_udp::{Connection, Endpoint, EndpointConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::timeout;

async fn pair_after_completed_stream(cid: u64) -> (Endpoint, Endpoint, Connection, Connection) {
    let cfg = EndpointConfig {
        max_concurrent_streams: 1,
        log_migrations: false,
        ..EndpointConfig::default()
    };
    let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
    let conn = client.connect(addr, cid).await.expect("client connect");

    let mut first = conn.open_stream(0).await.expect("open stream 1");
    first.write_all(b"one").await.expect("write one");
    first.finish().await.expect("finish stream 1");
    conn.flush().await.expect("flush stream 1");

    let srv_conn = server.accept().await.expect("server accept");
    let mut srv_first = srv_conn.accept_stream().await.expect("server accept stream 1");
    let mut request = Vec::new();
    srv_first.read_to_end(&mut request).await.expect("server read request");
    assert_eq!(request, b"one");
    srv_first.write_all(b"resp").await.expect("server write response");
    srv_first.finish().await.expect("server finish stream 1");
    srv_conn.flush().await.expect("server flush response");

    let mut response = Vec::new();
    first.read_to_end(&mut response).await.expect("client read response");
    assert_eq!(response, b"resp");

    (server, client, conn, srv_conn)
}

#[tokio::test]
async fn completed_stream_should_allow_next_peer_stream_to_be_accepted() {
    timeout(Duration::from_secs(15), async {
        let (_server, _client, conn, srv_conn) = pair_after_completed_stream(0xDE01).await;

        let mut second = conn.open_stream(4).await.expect("client open stream 2");
        second.write_all(b"two").await.expect("write two");
        second.finish().await.expect("finish stream 2");
        timeout(Duration::from_secs(2), conn.flush())
            .await
            .expect("flush stream 2 should not hang")
            .expect("flush stream 2 should succeed");

        let accepted = timeout(Duration::from_secs(1), srv_conn.accept_stream()).await;
        let mut srv_second =
            accepted.expect("server did not accept stream 2 within 1s").expect("connection closed");
        let mut data = Vec::new();
        srv_second.read_to_end(&mut data).await.expect("server read stream 2");
        assert_eq!(data, b"two");
    })
    .await
    .expect("completed-stream quota repro timed out");
}

#[tokio::test]
async fn completed_stream_should_release_server_side_open_stream_quota() {
    timeout(Duration::from_secs(15), async {
        let (_server, _client, _conn, srv_conn) = pair_after_completed_stream(0xDE02).await;

        let result = srv_conn.open_stream(1).await;
        assert!(
            result.is_ok(),
            "server open_stream(1) after stream 0 completed both directions: {:?}",
            result.err()
        );
    })
    .await
    .expect("completed-stream quota repro timed out");
}

#[tokio::test]
async fn default_limit_sequential_streams_exhaust_quota() {
    timeout(Duration::from_secs(30), async {
        let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
        assert_eq!(cfg.max_concurrent_streams, 256);
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xDE03).await.expect("client connect");
        let (accepted_tx, mut accepted_rx) = mpsc::unbounded_channel();

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            while let Some(mut stream) = srv_conn.accept_stream().await {
                let _ = accepted_tx.send(stream.stream_id());
                let mut data = Vec::new();
                stream.read_to_end(&mut data).await.expect("server read");
                stream.write_all(&data).await.expect("server echo");
                stream.finish().await.expect("server finish");
                srv_conn.flush().await.expect("server flush");
            }
        });

        for id in (0..256u64).map(|i| i * 4) {
            let mut stream = conn.open_stream(id).await.expect("client open sequential stream");
            stream.write_all(b"x").await.expect("write x");
            stream.finish().await.expect("finish sequential stream");
            conn.flush().await.expect("flush sequential stream");
            let mut echo = Vec::new();
            stream.read_to_end(&mut echo).await.expect("client read echo");
            assert_eq!(echo, b"x");
            let accepted_id = accepted_rx.recv().await.expect("server accept signal");
            assert_eq!(accepted_id, id);
        }

        let mut extra = conn.open_stream(256 * 4).await.expect("client open stream 257");
        extra.write_all(b"x").await.expect("write 257");
        extra.finish().await.expect("finish 257");
        timeout(Duration::from_secs(2), conn.flush())
            .await
            .expect("flush stream 257 should not hang")
            .expect("flush stream 257 should succeed");

        let accepted = timeout(Duration::from_secs(1), accepted_rx.recv()).await;
        server_task.abort();
        let _ = server_task.await;
        assert_eq!(
            accepted
                .expect("server did not accept stream 257 within 1s after 256 completed streams"),
            Some(256 * 4)
        );
    })
    .await
    .expect("default-limit repro timed out");
}

#[tokio::test]
async fn max_concurrent_streams_two_allows_new_stream_alongside_active_after_one_completes() {
    timeout(Duration::from_secs(15), async {
        let cfg = EndpointConfig {
            max_concurrent_streams: 2,
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xDE04).await.expect("client connect");

        // Stream 1 stays open (only client wrote data, neither side finished).
        let mut active = conn.open_stream(0).await.expect("open active stream 1");
        active.write_all(b"keep-open").await.expect("write stream 1");
        conn.flush().await.expect("flush stream 1");

        let srv_conn = server.accept().await.expect("server accept");
        let mut srv_active = srv_conn.accept_stream().await.expect("server accept stream 1");
        let mut buf = [0u8; 9];
        srv_active.read_exact(&mut buf).await.expect("server read stream 1");
        assert_eq!(&buf, b"keep-open");

        // Stream 2 completes both directions while stream 1 remains active.
        let mut s2 = conn.open_stream(4).await.expect("open stream 2");
        s2.write_all(b"req2").await.expect("write stream 2");
        s2.finish().await.expect("finish stream 2");
        conn.flush().await.expect("flush stream 2");

        let mut srv_s2 = srv_conn.accept_stream().await.expect("server accept stream 2");
        let mut req2 = Vec::new();
        srv_s2.read_to_end(&mut req2).await.expect("server read stream 2");
        assert_eq!(req2, b"req2");
        srv_s2.write_all(b"rsp2").await.expect("server write stream 2");
        srv_s2.finish().await.expect("server finish stream 2");
        srv_conn.flush().await.expect("server flush stream 2");

        let mut rsp2 = Vec::new();
        s2.read_to_end(&mut rsp2).await.expect("client read stream 2");
        assert_eq!(rsp2, b"rsp2");

        // Quota slot freed by stream 2 allows opening stream 3 while stream 1 is still active.
        let mut s3 = conn.open_stream(8).await.expect("open stream 3 while stream 1 active");
        s3.write_all(b"three").await.expect("write stream 3");
        s3.finish().await.expect("finish stream 3");
        conn.flush().await.expect("flush stream 3");

        let mut srv_s3 = srv_conn.accept_stream().await.expect("server accept stream 3");
        let mut req3 = Vec::new();
        srv_s3.read_to_end(&mut req3).await.expect("server read stream 3");
        assert_eq!(req3, b"three");

        // Stream 1 still works after stream 2 retired and stream 3 opened.
        active.finish().await.expect("finish stream 1");
        conn.flush().await.expect("flush stream 1 finish");
        let mut tail = Vec::new();
        srv_active.read_to_end(&mut tail).await.expect("server read stream 1 eof");
        assert!(tail.is_empty());
    })
    .await
    .expect("two-stream quota test timed out");
}

#[tokio::test]
async fn reversed_fin_order_releases_client_side_quota() {
    timeout(Duration::from_secs(15), async {
        let cfg = EndpointConfig {
            max_concurrent_streams: 1,
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xDE05).await.expect("client connect");

        let mut s1 = conn.open_stream(0).await.expect("client open stream 1");
        s1.write_all(b"ping").await.expect("client write ping");
        conn.flush().await.expect("client flush ping");

        let srv_conn = server.accept().await.expect("server accept");
        let mut srv_s1 = srv_conn.accept_stream().await.expect("server accept stream 1");
        let mut req = [0u8; 4];
        srv_s1.read_exact(&mut req).await.expect("server read ping");
        assert_eq!(&req, b"ping");

        // Reversed FIN order: server finishes first; client receives EOF and then finishes last.
        srv_s1.write_all(b"pong").await.expect("server write pong");
        srv_s1.finish().await.expect("server finish first");
        srv_conn.flush().await.expect("server flush pong");

        let mut resp = Vec::new();
        s1.read_to_end(&mut resp).await.expect("client read pong to EOF");
        assert_eq!(resp, b"pong");

        s1.finish().await.expect("client finish last");
        conn.flush().await.expect("client flush fin");

        // Client finished last, so client's local open_stream quota must now be free.
        let mut s2 = conn.open_stream(4).await.expect("client open stream 2 after reversed FIN");
        s2.write_all(b"ok").await.expect("client write stream 2");
        s2.finish().await.expect("client finish stream 2");
        conn.flush().await.expect("client flush stream 2");

        // Server accepts and completes stream 2 so the single slot is free again.
        let mut srv_s2 = srv_conn.accept_stream().await.expect("server accept stream 2");
        let mut s2_req = Vec::new();
        srv_s2.read_to_end(&mut s2_req).await.expect("server read stream 2");
        assert_eq!(s2_req, b"ok");
        srv_s2.finish().await.expect("server finish stream 2");
        srv_conn.flush().await.expect("server flush stream 2");
        let mut s2_rsp = Vec::new();
        s2.read_to_end(&mut s2_rsp).await.expect("client read stream 2 eof");
        assert!(s2_rsp.is_empty());

        // Server can also open a new stream toward the client.
        let mut srv_s3 =
            srv_conn.open_stream(1).await.expect("server open stream 1 after stream 4");
        srv_s3.write_all(b"srv").await.expect("server write stream 3");
        srv_s3.finish().await.expect("server finish stream 3");
        srv_conn.flush().await.expect("server flush stream 3");

        let mut cli_s3 = conn.accept_stream().await.expect("client accept stream 3");
        let mut s3_data = Vec::new();
        cli_s3.read_to_end(&mut s3_data).await.expect("client read stream 3");
        assert_eq!(s3_data, b"srv");
    })
    .await
    .expect("reversed FIN order quota test timed out");
}

#[tokio::test]
async fn over_limit_inbound_stream_is_not_silently_acked_and_recovers_on_slot_release() {
    timeout(Duration::from_secs(15), async {
        let server_cfg = EndpointConfig {
            max_concurrent_streams: 1,
            rto: Duration::from_millis(40),
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let client_cfg = EndpointConfig {
            max_concurrent_streams: 2,
            rto: Duration::from_millis(40),
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(server_cfg, client_cfg).await;
        let conn = client.connect(addr, 0xDE06).await.expect("client connect");

        let mut s1 = conn.open_stream(0).await.expect("client open stream 1");
        s1.write_all(b"hold-slot").await.expect("write stream 1");
        conn.flush().await.expect("flush stream 1");

        let srv_conn = server.accept().await.expect("server accept");
        let mut srv_s1 = srv_conn.accept_stream().await.expect("server accept stream 1");
        let mut req1 = [0u8; 9];
        srv_s1.read_exact(&mut req1).await.expect("server read stream 1");
        assert_eq!(&req1, b"hold-slot");

        // Server still holds stream 1 (max_concurrent_streams = 1). Client opens and sends stream 2.
        let mut s2 = conn.open_stream(4).await.expect("client open stream 2");
        s2.write_all(b"queued-two").await.expect("write stream 2");
        s2.finish().await.expect("finish stream 2");

        // Stream 2 must NOT be silently ACKed while server is at capacity.
        let flush_while_full = timeout(Duration::from_millis(120), conn.flush()).await;
        assert!(
            flush_while_full.is_err(),
            "flush() must not report Ok while server rejected stream 2 due to stream quota"
        );

        // Complete stream 1 in both directions to release the server's sole slot.
        s1.finish().await.expect("client finish stream 1");
        let mut tail = Vec::new();
        srv_s1.read_to_end(&mut tail).await.expect("server read stream 1 eof");
        srv_s1.finish().await.expect("server finish stream 1");
        srv_conn.flush().await.expect("server flush stream 1");

        // Retransmission of stream 2 now succeeds and server accepts it.
        conn.flush().await.expect("client flush succeeds after slot release");
        let mut srv_s2 = timeout(Duration::from_secs(2), srv_conn.accept_stream())
            .await
            .expect("server accept stream 2 timeout")
            .expect("server accept stream 2");
        let mut req2 = Vec::new();
        srv_s2.read_to_end(&mut req2).await.expect("server read stream 2");
        assert_eq!(req2, b"queued-two");
    })
    .await
    .expect("over-limit inbound stream recovery test timed out");
}
