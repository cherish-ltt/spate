//! 回归测试（Issue #25）：drop 全部 `Connection` 句柄后，因发送预算耗尽而阻塞的流写入
//! 应被唤醒并返回错误；仍持有其他句柄或连接存活时不应提前终止。
//!
//! 运行：`cargo test --test repro_connection_drop_wakes_blocked_writer`
//! 缺陷跟踪：https://github.com/cherish-ltt/spate/issues/25

use std::io::ErrorKind;
use std::time::Duration;

use spate_udp::{Connection, Endpoint, EndpointConfig, Stream};
use tokio::io::AsyncWriteExt;
use tokio::net::UdpSocket;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const SEND_BUDGET: usize = 64 * 1024;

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

fn small_budget_config() -> EndpointConfig {
    EndpointConfig {
        global_buffer_bytes: 128 * 1024,
        send_budget_ratio: 50,
        max_connections: 1,
        max_send_buffer_bytes: Some(SEND_BUDGET),
        max_conn_recv_bytes: Some(SEND_BUDGET),
        idle_timeout: Some(Duration::from_secs(30)),
        log_migrations: false,
        ..EndpointConfig::default()
    }
}

fn spawn_blocked_writer(stream: Stream) -> JoinHandle<std::io::Result<()>> {
    let payload = vec![0x5Au8; 256 * 1024];
    tokio::spawn(async move {
        let mut stream = stream;
        stream.write_all(&payload).await
    })
}

async fn wait_writer_blocked(conn: &Connection, task: &JoinHandle<std::io::Result<()>>) {
    wait_until(
        || conn.stats().send_buffered_bytes == SEND_BUDGET,
        "writer to fill the 64 KiB connection budget",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!task.is_finished(), "writer must block on the full send budget");
}

async fn expect_broken_pipe(mut task: JoinHandle<std::io::Result<()>>, what: &str) {
    let err = match timeout(Duration::from_secs(2), &mut task).await {
        Ok(Ok(Err(err))) => err,
        Ok(Ok(Ok(()))) => panic!("{what}: blocked writer unexpectedly succeeded"),
        Ok(Err(join_err)) => panic!("{what}: writer task panicked: {join_err}"),
        Err(_) => panic!("{what}: blocked writer did not wake"),
    };
    assert_eq!(err.kind(), ErrorKind::BrokenPipe);
}

#[tokio::test]
async fn dropping_connection_wakes_writer_blocked_on_send_budget() {
    timeout(Duration::from_secs(10), async {
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
        let raw_addr = raw.local_addr().expect("raw addr");
        let client =
            Endpoint::bind_with_config("127.0.0.1:0", small_budget_config()).await.expect("bind");
        let conn = client.connect(raw_addr, 0xE301).await.expect("connect");
        let stream = conn.open_stream(1).await.expect("open stream");
        let task = spawn_blocked_writer(stream);
        wait_writer_blocked(&conn, &task).await;

        drop(conn);
        expect_broken_pipe(task, "dropping Connection").await;
        client.close().await;
        drop(raw);
    })
    .await
    .expect("connection drop blocked writer repro timed out");
}

#[tokio::test]
async fn dropping_one_connection_clone_keeps_blocked_writer_alive_until_last_handle() {
    timeout(Duration::from_secs(10), async {
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
        let raw_addr = raw.local_addr().expect("raw addr");
        let client =
            Endpoint::bind_with_config("127.0.0.1:0", small_budget_config()).await.expect("bind");
        let conn = client.connect(raw_addr, 0xE302).await.expect("connect");
        let conn_keep = conn.clone();
        let stream = conn.open_stream(1).await.expect("open stream");
        let task = spawn_blocked_writer(stream);
        wait_writer_blocked(&conn, &task).await;

        drop(conn);
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!task.is_finished(), "writer must stay blocked while a Connection clone is alive");

        drop(conn_keep);
        expect_broken_pipe(task, "dropping last Connection clone").await;
        client.close().await;
        drop(raw);
    })
    .await
    .expect("connection clone drop blocked writer test timed out");
}

#[tokio::test]
async fn dropping_connection_wakes_multiple_streams_blocked_on_send_budget() {
    timeout(Duration::from_secs(10), async {
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
        let raw_addr = raw.local_addr().expect("raw addr");
        let client =
            Endpoint::bind_with_config("127.0.0.1:0", small_budget_config()).await.expect("bind");
        let conn = client.connect(raw_addr, 0xE303).await.expect("connect");
        let stream1 = conn.open_stream(1).await.expect("open stream 1");
        let stream2 = conn.open_stream(2).await.expect("open stream 2");
        let task1 = spawn_blocked_writer(stream1);
        wait_writer_blocked(&conn, &task1).await;
        let task2 = spawn_blocked_writer(stream2);
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!task2.is_finished(), "second stream writer must block on the shared send budget");

        drop(conn);
        expect_broken_pipe(task1, "dropping Connection with two blocked streams").await;
        expect_broken_pipe(task2, "dropping Connection with two blocked streams").await;
        client.close().await;
        drop(raw);
    })
    .await
    .expect("connection drop multi-stream blocked writer test timed out");
}
