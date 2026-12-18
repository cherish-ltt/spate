//! 已知缺陷最小复现：双向完成的流不会释放 `max_concurrent_streams` 配额。
//!
//! 运行：`cargo test --test repro_stream_quota_leak -- --ignored --nocapture`
//! 缺陷跟踪：https://github.com/cherish-ltt/spate/issues/1
//! 这些测试在缺陷修复前会失败，因此默认被 `#[ignore]` 排除。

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

    let mut first = conn.open_stream(1).await.expect("open stream 1");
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
#[ignore = "known defect (issue #1): completed bidirectional streams never release their max_concurrent_streams slot"]
async fn completed_stream_should_allow_next_peer_stream_to_be_accepted() {
    timeout(Duration::from_secs(15), async {
        let (_server, _client, conn, srv_conn) = pair_after_completed_stream(0xDE01).await;

        let mut second = conn.open_stream(2).await.expect("client open stream 2");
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
#[ignore = "known defect (issue #1): completed bidirectional streams never release their max_concurrent_streams slot"]
async fn completed_stream_should_release_server_side_open_stream_quota() {
    timeout(Duration::from_secs(15), async {
        let (_server, _client, _conn, srv_conn) = pair_after_completed_stream(0xDE02).await;

        let result = srv_conn.open_stream(2).await;
        assert!(
            result.is_ok(),
            "server open_stream(2) after stream 1 completed both directions: {:?}",
            result.err()
        );
    })
    .await
    .expect("completed-stream quota repro timed out");
}

#[tokio::test]
#[ignore = "known defect (issue #1): after 1024 sequential completed streams the default quota is exhausted"]
async fn default_limit_sequential_streams_exhaust_quota() {
    timeout(Duration::from_secs(30), async {
        let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
        assert_eq!(cfg.max_concurrent_streams, 1024);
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

        for id in 1..=1024u64 {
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

        let mut extra = conn.open_stream(1025).await.expect("client open stream 1025");
        extra.write_all(b"x").await.expect("write 1025");
        extra.finish().await.expect("finish 1025");
        timeout(Duration::from_secs(2), conn.flush())
            .await
            .expect("flush stream 1025 should not hang")
            .expect("flush stream 1025 should succeed");

        let accepted = timeout(Duration::from_secs(1), accepted_rx.recv()).await;
        server_task.abort();
        let _ = server_task.await;
        assert_eq!(
            accepted
                .expect("server did not accept stream 1025 within 1s after 1024 completed streams"),
            Some(1025)
        );
    })
    .await
    .expect("default-limit repro timed out");
}
