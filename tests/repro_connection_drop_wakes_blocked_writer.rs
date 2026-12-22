//! 复现测试：drop 所有 `Connection` 句柄后，因发送预算耗尽而阻塞的流写入应被唤醒并返回错误。
//!
//! 运行：`cargo test --test repro_connection_drop_wakes_blocked_writer -- --ignored`

use std::io::ErrorKind;
use std::time::Duration;

use spate_udp::{Endpoint, EndpointConfig};
use tokio::io::AsyncWriteExt;
use tokio::net::UdpSocket;
use tokio::time::timeout;

async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    match timeout(Duration::from_secs(10), async {
        while !cond() {
            tokio::task::yield_now().await;
        }
    })
    .await
    {
        Ok(()) => {},
        Err(_) => panic!("timed out waiting for {what}"),
    }
}

#[tokio::test]
#[ignore = "repro for issue #25: dropping Connection leaves a budget-blocked stream writer hung"]
async fn dropping_connection_wakes_writer_blocked_on_send_budget() {
    timeout(Duration::from_secs(10), async {
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
        let raw_addr = raw.local_addr().expect("raw addr");
        let cfg = EndpointConfig {
            global_buffer_bytes: 128 * 1024,
            send_budget_ratio: 50,
            max_connections: 1,
            max_send_buffer_bytes: 64 * 1024,
            max_conn_recv_bytes: 64 * 1024,
            idle_timeout: Some(Duration::from_secs(30)),
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
        let conn = client.connect(raw_addr, 0xE301).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        let payload = vec![0x5Au8; 256 * 1024];
        let mut task = tokio::spawn(async move { stream.write_all(&payload).await });

        wait_until(
            || conn.stats().send_buffered_bytes == 64 * 1024,
            "writer to fill the 64 KiB connection budget",
        )
        .await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!task.is_finished(), "writer must block on the full send budget");

        drop(conn);
        let err = timeout(Duration::from_secs(2), &mut task)
            .await
            .expect("blocked writer did not wake after dropping Connection")
            .expect("writer task panicked")
            .expect_err("blocked writer must fail after dropping Connection");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        client.close().await;
        drop(raw);
    })
    .await
    .expect("connection drop blocked writer repro timed out");
}
