//! 回归测试：`Connection::close` 校验 `reason` 长度上限并如实反馈 `ConnectionClose` 发送结果。
//!
//! 运行：`cargo test --test repro_close_reason`
//! 缺陷跟踪：https://github.com/cherish-ltt/spate/issues/2

mod common;

use std::io::ErrorKind;
use std::time::Duration;

use bytes::Bytes;
use spate_udp::protocol::MAX_CLOSE_REASON_LEN;
use spate_udp::{CloseInfo, Connection, Endpoint, EndpointConfig};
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
async fn close_with_reason_over_datagram_limit_must_not_report_success_without_notifying_peer() {
    timeout(Duration::from_secs(15), assert_close_reports_failure_or_notifies_peer(0xDE11, 9_196))
        .await
        .expect("close reason datagram-limit repro timed out");
}

#[tokio::test]
async fn close_with_reason_over_u16_limit_must_not_report_success_without_notifying_peer() {
    timeout(Duration::from_secs(15), assert_close_reports_failure_or_notifies_peer(0xDE12, 70_000))
        .await
        .expect("close reason u16-limit repro timed out");
}

#[tokio::test]
async fn close_with_empty_and_max_reason_delivers_to_peer() {
    timeout(Duration::from_secs(15), async {
        assert_eq!(MAX_CLOSE_REASON_LEN, 9_195);
        for (idx, reason_len) in [0usize, MAX_CLOSE_REASON_LEN].into_iter().enumerate() {
            let (_server, _client, conn, srv_conn) = connected_pair(0xDE13 + idx as u64).await;
            let res = conn.close(1, vec![b'x'; reason_len]).await;
            assert!(res.is_ok(), "reason_len={reason_len} should succeed: {res:?}");
            assert!(conn.is_closed(), "local connection should be closed for len={reason_len}");
            let accepted = timeout(Duration::from_millis(500), srv_conn.accept_stream())
                .await
                .expect("peer accept_stream should return promptly after close");
            assert!(accepted.is_none(), "peer must observe ConnectionClose for len={reason_len}");
            assert!(srv_conn.is_closed(), "peer is_closed must be true for len={reason_len}");
            let reason = Bytes::from(vec![b'x'; reason_len]);
            assert_eq!(srv_conn.closed().await, CloseInfo::Peer { error_code: 1, reason });
        }
    })
    .await
    .expect("empty/max reason close test timed out");
}

#[tokio::test]
async fn closed_wakes_all_waiters_and_preserves_first_binary_reason() {
    timeout(common::IO_TIMEOUT, async {
        let (_server, _client, conn, peer) = connected_pair(0xDE16).await;
        let (local_clone, peer_clone) = (conn.clone(), peer.clone());
        assert_eq!(conn.close_reason(), None);
        assert_eq!(peer.close_reason(), None);
        let reason = Bytes::from_static(b"\xff\0bye");
        let error_code = 0x1234;

        // 先轮询所有等待者再发起关闭，避免只测到关闭后的立即返回路径。
        let (local1, local2, remote1, remote2, sent) = tokio::join!(
            biased;
            conn.closed(),
            local_clone.closed(),
            peer.closed(),
            peer_clone.closed(),
            conn.close(error_code, reason.clone()),
        );
        sent.expect("发送关闭帧");
        assert_eq!(local1, CloseInfo::Local { error_code, reason: reason.clone() });
        assert_eq!(remote1, CloseInfo::Peer { error_code, reason });
        assert_eq!(local1, local2);
        assert_eq!(remote1, remote2);

        for (handle, first) in [(conn, local1), (peer, remote1)] {
            assert!(handle.is_closed());
            handle.close(0, Bytes::new()).await.expect("重复关闭");
            assert_eq!(handle.closed().await, first);
            assert_eq!(handle.close_reason(), Some(first));
        }
    })
    .await
    .expect("关闭未唤醒全部等待者");
}

#[tokio::test]
async fn close_rejects_oversized_reasons_and_keeps_connection_usable() {
    timeout(Duration::from_secs(15), async {
        let (_server, _client, conn, srv_conn) = connected_pair(0xDE15).await;

        for reason_len in [MAX_CLOSE_REASON_LEN + 1, 65_535, 65_536, 70_000] {
            let err = conn
                .close(1, vec![b'x'; reason_len])
                .await
                .expect_err("oversized reason must return Err");
            assert_eq!(
                err.kind(),
                ErrorKind::InvalidInput,
                "reason_len={reason_len} should return InvalidInput"
            );
            assert!(!conn.is_closed(), "rejected close must leave local connection open");
            assert_eq!(conn.close_reason(), None);
            assert!(!srv_conn.is_closed(), "rejected close must leave peer connection open");
        }

        // Subsequent valid close still works and notifies the peer.
        conn.close(1, b"ok".as_slice()).await.expect("valid close after rejected close");
        assert!(conn.is_closed());
        let accepted = timeout(Duration::from_millis(500), srv_conn.accept_stream())
            .await
            .expect("peer accept_stream timeout after valid close");
        assert!(accepted.is_none());
        assert!(srv_conn.is_closed());
    })
    .await
    .expect("oversized reason boundary test timed out");
}
