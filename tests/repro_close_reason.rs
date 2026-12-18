//! 已知缺陷最小复现：`Connection::close` 对无法编码或无法发送的 `ConnectionClose` 仍返回 `Ok(())`。
//!
//! 运行：`cargo test --test repro_close_reason -- --ignored --nocapture`
//! 缺陷跟踪：https://github.com/cherish-ltt/spate/issues/2
//! 这些测试在缺陷修复前会失败，因此默认被 `#[ignore]` 排除。

mod common;

use std::time::Duration;

use spate_udp::{Connection, Endpoint, EndpointConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

async fn connected_pair(cid: u64) -> (Endpoint, Endpoint, Connection, Connection) {
    let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
    let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
    let conn = client.connect(addr, cid).await.expect("client connect");
    let mut stream = conn.open_stream(1).await.expect("open stream 1");
    stream.write_all(b"hi").await.expect("write hi");
    conn.flush().await.expect("flush hi");

    let srv_conn = server.accept().await.expect("server accept");
    let mut srv_stream = srv_conn.accept_stream().await.expect("server accept stream 1");
    let mut buf = [0u8; 2];
    srv_stream.read_exact(&mut buf).await.expect("server read hi");
    assert_eq!(&buf, b"hi");

    (server, client, conn, srv_conn)
}

async fn assert_close_reports_failure_or_notifies_peer(cid: u64, reason_len: usize) {
    let (_server, _client, conn, srv_conn) = connected_pair(cid).await;
    let close_result = conn.close(1, vec![b'x'; reason_len]).await;
    let peer_saw_close =
        matches!(timeout(Duration::from_millis(500), srv_conn.accept_stream()).await, Ok(None));
    assert!(
        close_result.is_err() || peer_saw_close,
        "reason_len={reason_len}: close() returned {close_result:?}, local is_closed={}, \
         peer saw ConnectionClose={peer_saw_close}, peer is_closed={}",
        conn.is_closed(),
        srv_conn.is_closed()
    );
}

#[tokio::test]
#[ignore = "known defect (issue #2): close() returns Ok when the ConnectionClose datagram exceeds the 9216-byte limit"]
async fn close_with_reason_over_datagram_limit_must_not_report_success_without_notifying_peer() {
    timeout(Duration::from_secs(15), assert_close_reports_failure_or_notifies_peer(0xDE11, 9_196))
        .await
        .expect("close reason datagram-limit repro timed out");
}

#[tokio::test]
#[ignore = "known defect (issue #2): close() returns Ok when the ConnectionClose reason cannot be encoded (>65535 bytes)"]
async fn close_with_reason_over_u16_limit_must_not_report_success_without_notifying_peer() {
    timeout(Duration::from_secs(15), assert_close_reports_failure_or_notifies_peer(0xDE12, 70_000))
        .await
        .expect("close reason u16-limit repro timed out");
}
