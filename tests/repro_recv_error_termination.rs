//! 回归测试：接收任务因致命错误退出后应终止既有连接；重传不得刷新空闲计时。
//!
//! 运行：`cargo test --test repro_recv_error_termination`
//! 缺陷跟踪：https://github.com/cherish-ltt/spate/issues/23

use std::time::Duration;

use spate_udp::{Endpoint, EndpointConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;
use tokio::time::timeout;

fn quiet_config(idle_timeout: Duration) -> EndpointConfig {
    EndpointConfig {
        idle_timeout: Some(idle_timeout),
        ack_delay: Duration::from_millis(1),
        log_migrations: false,
        ..EndpointConfig::default()
    }
}

#[tokio::test]
async fn peer_endpoint_drop_closes_connected_client_with_periodic_writes() {
    timeout(Duration::from_secs(15), async {
        let idle_timeout = Duration::from_secs(2);
        let cfg = quiet_config(idle_timeout);
        let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
        let addr = server.local_addr().unwrap();
        let (ready_tx, ready_rx) = oneshot::channel();
        let srv_task = tokio::spawn(async move {
            let conn = server.accept().await.unwrap();
            let mut stream = conn.accept_stream().await.unwrap();
            let mut buf = [0u8; 64];
            let n = stream.read(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], b"hi");
            let _ = ready_tx.send(());
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {},
                }
            }
            (server, conn)
        });

        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
        let conn = client.connect(addr, 1).await.unwrap();
        let mut stream = conn.open_stream(0).await.unwrap();
        stream.write_all(b"hi").await.unwrap();
        conn.flush().await.unwrap();
        timeout(Duration::from_secs(2), ready_rx).await.expect("server ready").unwrap();

        // 服务端 endpoint 被 drop，监听 UDP socket 关闭。
        srv_task.abort();
        let _ = srv_task.await;

        let mut writer_stream = conn.open_stream(4).await.unwrap();
        let writer = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(100));
            loop {
                ticker.tick().await;
                if writer_stream.write_all(b"heartbeat").await.is_err() {
                    break;
                }
            }
        });

        let accepted = timeout(idle_timeout, conn.accept_stream())
            .await
            .expect("connection must close within idle_timeout after peer endpoint drop");
        assert!(accepted.is_none());
        assert!(conn.is_closed());

        let mut buf = [0u8; 8];
        let read_res = timeout(Duration::from_secs(1), stream.read(&mut buf))
            .await
            .expect("reader must observe termination");
        assert!(matches!(read_res, Ok(0) | Err(_)), "unexpected read result: {read_res:?}");

        writer.abort();
        let _ = writer.await;
    })
    .await
    .expect("peer endpoint drop repro timed out");
}

#[tokio::test]
async fn retransmissions_do_not_refresh_idle_timeout_for_silent_peer() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    timeout(Duration::from_secs(15), async {
        let idle_timeout = Duration::from_millis(300);
        let silence = Arc::new(AtomicBool::new(false));
        let silence_flag = silence.clone();
        let cfg = EndpointConfig {
            rto: Duration::from_millis(30),
            outbound_filter: Some(Arc::new(move |_, _| !silence_flag.load(Ordering::Relaxed))),
            ..quiet_config(idle_timeout)
        };
        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = server.local_addr().unwrap();
        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();

        let conn = client.connect(peer_addr, 23).await.unwrap();
        let _srv_conn = server.accept().await.unwrap();
        // 握手完成后静默丢弃后续出站包，模拟对端静默不可达（无 ICMP）。
        silence.store(true, Ordering::Relaxed);

        let mut stream = conn.open_stream(0).await.unwrap();
        stream.write_all(b"hello").await.unwrap();

        timeout(Duration::from_secs(1), async {
            loop {
                let stats = conn.stats();
                if stats.packets_retransmitted > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("expected at least one retransmission");

        let accepted = timeout(Duration::from_secs(2), conn.accept_stream())
            .await
            .expect("idle_timeout must close connection despite retransmissions");
        assert!(accepted.is_none());
        assert!(conn.is_closed());

        let mut buf = [0u8; 8];
        let read_res = timeout(Duration::from_secs(1), stream.read(&mut buf))
            .await
            .expect("reader must observe termination");
        assert!(matches!(read_res, Ok(0) | Err(_)), "unexpected read result: {read_res:?}");
        server.close().await;
    })
    .await
    .expect("retransmission idle-timeout repro timed out");
}
