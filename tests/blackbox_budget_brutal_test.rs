//! 全局动态预算与 demux 边界暴力黑盒测试：仅通过公开 API 与真实 QUIC v1 端到端连接验证
//! 多连接共享发送池、多流动态份额再平衡、阻塞写入唤醒、未知 CID 非法包过滤与关闭释放。

mod common;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use spate_udp::{Endpoint, EndpointConfig, Frame, OutboundFilter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::task::JoinHandle;
use tokio::time::timeout;

fn quiet_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    let res = timeout(Duration::from_secs(10), async {
        while !cond() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    if res.is_err() {
        panic!("timed out waiting for {what}");
    }
}

fn with_marker(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 1);
    out.push(b'x');
    out.extend_from_slice(payload);
    out
}

type ReceivedStreams = Arc<Mutex<Vec<(u64, Vec<u8>)>>>;

/// Real QUIC v1 server paired with a client `outbound_filter` allowing per-CID or per-(CID, stream)
/// pausing of 1-RTT packets while always letting TLS 1.3 handshakes complete normally.
struct GatedBudgetServer {
    addr: SocketAddr,
    paused_cids: Arc<Mutex<HashSet<u64>>>,
    paused_streams: Arc<Mutex<HashSet<(u64, u64)>>>,
    received: ReceivedStreams,
    server: Arc<Endpoint>,
    task: JoinHandle<()>,
}

impl GatedBudgetServer {
    async fn spawn() -> Self {
        let paused_cids = Arc::new(Mutex::new(HashSet::new()));
        let paused_streams = Arc::new(Mutex::new(HashSet::new()));
        let received = Arc::new(Mutex::new(Vec::new()));
        let cfg = EndpointConfig {
            global_buffer_bytes: 128 * 1024 * 1024,
            max_connections: 64,
            max_conn_recv_bytes: Some(32 * 1024 * 1024),
            ..quiet_config()
        };
        let server = Arc::new(
            Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind gated budget srv"),
        );
        let addr = server.local_addr().expect("gated budget srv addr");
        let task = tokio::spawn({
            let srv = server.clone();
            let received = received.clone();
            async move {
                while let Some(conn) = srv.accept().await {
                    let received = received.clone();
                    tokio::spawn(async move {
                        while let Some(mut stream) = conn.accept_stream().await {
                            let received = received.clone();
                            let sid = stream.stream_id();
                            tokio::spawn(async move {
                                let mut data = Vec::new();
                                if stream.read_to_end(&mut data).await.is_ok() {
                                    received.lock().unwrap().push((sid, data));
                                }
                            });
                        }
                    });
                }
            }
        });
        Self { addr, paused_cids, paused_streams, received, server, task }
    }

    fn client_filter(&self) -> OutboundFilter {
        let paused_cids = self.paused_cids.clone();
        let paused_streams = self.paused_streams.clone();
        Arc::new(move |pkt, _| {
            let cid = pkt.header.cid;
            if paused_cids.lock().unwrap().contains(&cid) {
                return false;
            }
            let ps = paused_streams.lock().unwrap();
            ps.is_empty()
                || !pkt.frames.iter().any(|f| {
                    matches!(f, Frame::Stream { stream_id, .. } if ps.contains(&(cid, *stream_id)))
                })
        })
    }

    fn pause_cid(&self, cid: u64) {
        self.paused_cids.lock().unwrap().insert(cid);
    }

    fn resume_cid(&self, cid: u64) {
        self.paused_cids.lock().unwrap().remove(&cid);
    }

    fn pause_stream(&self, cid: u64, stream_id: u64) {
        self.paused_streams.lock().unwrap().insert((cid, stream_id));
    }

    fn resume_stream(&self, cid: u64, stream_id: u64) {
        self.paused_streams.lock().unwrap().remove(&(cid, stream_id));
    }

    async fn wait_received(&self, count: usize) -> Vec<(u64, Vec<u8>)> {
        wait_until(|| self.received.lock().unwrap().len() >= count, "server to receive streams")
            .await;
        self.received.lock().unwrap().clone()
    }

    async fn close(self) {
        self.task.abort();
        self.server.close().await;
    }
}

#[tokio::test]
async fn budget_brutal_four_connections_shared_send_pool_gradual_release() {
    let srv = GatedBudgetServer::spawn().await;
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 8,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        outbound_filter: Some(srv.client_filter()),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let cids = [0xFA01_u64, 0xFA02, 0xFA03, 0xFA04];
    let payloads: Vec<Vec<u8>> =
        cids.iter().map(|&cid| common::make_payload(cid, 256 * 1024)).collect();
    let expected: Vec<Vec<u8>> = payloads.iter().map(|p| with_marker(p)).collect();

    let mut conns = Vec::new();
    for &cid in &cids {
        conns.push(client.connect(srv.addr, cid).await.expect("connect"));
        srv.pause_cid(cid);
    }
    let mut streams = Vec::new();
    for conn in &conns {
        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(b"x").await.expect("write marker");
        streams.push(stream);
    }
    for conn in &conns {
        wait_until(|| conn.stats().send_buffered_bytes >= 1, "connection to become send-active")
            .await;
    }
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    let mut tasks = Vec::new();
    for ((mut stream, payload), conn) in
        streams.into_iter().zip(payloads.into_iter()).zip(conns.iter().cloned())
    {
        tasks.push(tokio::spawn(async move {
            stream.write_all(&payload).await?;
            stream.finish().await?;
            conn.flush().await
        }));
    }

    wait_until(
        || conns.iter().all(|conn| conn.stats().send_buffered_bytes == 128 * 1024),
        "four connections to fill 128 KiB shares",
    )
    .await;
    let total: usize = conns.iter().map(|c| c.stats().send_buffered_bytes).sum();
    assert_eq!(total, 512 * 1024, "total buffered bytes must equal shared send pool");

    let mut released = Vec::new();
    for (idx, share) in [(0usize, 512 * 1024 / 3), (2usize, 512 * 1024 / 2)] {
        srv.resume_cid(cids[idx]);
        timeout(Duration::from_secs(10), &mut tasks[idx])
            .await
            .expect("release task timeout")
            .expect("release task panicked")
            .expect("release task flush");
        assert_eq!(conns[idx].stats().send_buffered_bytes, 0);
        released.push(idx);
        let remaining: Vec<usize> = (0..4).filter(|i| !released.contains(i)).collect();
        wait_until(
            || remaining.iter().all(|&i| conns[i].stats().send_buffered_bytes == share),
            "remaining connections to expand",
        )
        .await;
    }

    // Release the third connection (index 1); only index 3 remains active.
    srv.resume_cid(cids[1]);
    timeout(Duration::from_secs(10), &mut tasks[1])
        .await
        .expect("third release timeout")
        .expect("third release panicked")
        .expect("third release flush");
    assert_eq!(conns[1].stats().send_buffered_bytes, 0);
    wait_until(
        || conns[3].stats().send_buffered_bytes > 256 * 1024,
        "last connection to finish its buffered payload",
    )
    .await;

    srv.resume_cid(cids[3]);
    timeout(Duration::from_secs(10), &mut tasks[3])
        .await
        .expect("last task timeout")
        .expect("last task panicked")
        .expect("last task flush");
    assert_eq!(conns[3].stats().send_buffered_bytes, 0);

    let received = srv.wait_received(4).await;
    for exp in expected {
        assert!(received.contains(&(0, exp)), "missing expected connection payload");
    }
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn budget_brutal_multi_stream_send_shares_rebalance() {
    let srv = GatedBudgetServer::spawn().await;
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 128 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 1,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        initial_cwnd_bytes: 16 * 1024 * 1024,
        min_cwnd_bytes: 16 * 1024 * 1024,
        fast_loss_threshold: None,
        max_inflight_bytes: Some(16 * 1024 * 1024),
        outbound_filter: Some(srv.client_filter()),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xFA11_u64;
    let stream_ids = [0_u64, 4, 8, 12];
    let payloads: Vec<Vec<u8>> =
        stream_ids.iter().map(|&sid| common::make_payload(cid ^ sid, 128 * 1024)).collect();
    let expected: HashMap<u64, Vec<u8>> =
        stream_ids.iter().zip(&payloads).map(|(&sid, p)| (sid, with_marker(p))).collect();

    let conn = client.connect(srv.addr, cid).await.expect("connect");
    for &sid in &stream_ids {
        srv.pause_stream(cid, sid);
    }

    let mut streams = Vec::new();
    for sid in stream_ids {
        let mut stream = conn.open_stream(sid).await.expect("open stream");
        stream.write_all(b"x").await.expect("write marker");
        streams.push(stream);
    }
    wait_until(|| conn.stats().send_buffered_bytes >= 4, "all 4 streams active").await;

    let mut tasks = Vec::new();
    for (mut stream, payload) in streams.into_iter().zip(payloads) {
        tasks.push(tokio::spawn(async move {
            stream.write_all(&payload).await?;
            stream.finish().await?;
            Ok::<_, std::io::Error>(())
        }));
    }

    // Four active streams split the 64 KiB connection send budget (16 KiB each).
    let send_budget: usize = 64 * 1024;
    wait_until(
        || conn.stats().send_buffered_bytes == send_budget,
        "4 streams to fill the 64 KiB connection send budget",
    )
    .await;
    for t in &tasks {
        assert!(!t.is_finished(), "all 4 streams must block while paused");
    }

    // Release streams one by one; each completes and remaining streams rebalance up to 64 KiB.
    for (idx, &sid) in stream_ids.iter().enumerate() {
        srv.resume_stream(cid, sid);
        timeout(Duration::from_secs(10), &mut tasks[idx])
            .await
            .expect("stream task timeout")
            .expect("stream task panicked")
            .expect("stream task io");
        if idx + 1 < stream_ids.len() {
            wait_until(
                || conn.stats().send_buffered_bytes == send_budget,
                "remaining streams to rebalance up to full 64 KiB budget",
            )
            .await;
            assert!(conn.stats().send_buffered_bytes <= send_budget);
        }
    }

    timeout(Duration::from_secs(10), conn.flush()).await.expect("flush timeout").expect("flush");
    assert_eq!(conn.stats().send_buffered_bytes, 0);

    let received = srv.wait_received(4).await;
    let rec_map: HashMap<u64, Vec<u8>> = received.into_iter().collect();
    for (&sid, exp) in &expected {
        assert_eq!(rec_map.get(&sid), Some(exp), "stream {sid} payload mismatch");
    }
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn budget_brutal_blocked_writer_wakes_on_close() {
    let srv = GatedBudgetServer::spawn().await;
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 128 * 1024,
        send_budget_ratio: 50,
        max_connections: 1,
        max_send_buffer_bytes: Some(64 * 1024),
        max_conn_recv_bytes: Some(64 * 1024),
        outbound_filter: Some(srv.client_filter()),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xFA21_u64;
    let conn = client.connect(srv.addr, cid).await.expect("connect");
    srv.pause_cid(cid);
    let mut stream = conn.open_stream(0).await.expect("open stream");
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
    assert_eq!(conn.stats().send_buffered_bytes, 64 * 1024);
    assert!(!task.is_finished(), "writer must be blocked on the dynamic send budget");

    timeout(Duration::from_secs(5), conn.close(0, b"bye".as_slice()))
        .await
        .expect("close timeout")
        .expect("close");
    let err = timeout(Duration::from_secs(5), &mut task)
        .await
        .expect("blocked writer did not wake on close")
        .expect("writer task panicked")
        .expect_err("blocked writer must fail after close");
    assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn budget_brutal_unknown_cid_pure_ack_does_not_create_route() {
    let server_cfg = EndpointConfig {
        global_buffer_bytes: 256 * 1024,
        send_budget_ratio: 50,
        max_connections: 2,
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");

    // Short Header / non-Initial packet for an unknown CID must not create a connection.
    let mut short_garbage = vec![0x40u8; 48];
    short_garbage[1..9].copy_from_slice(&0xFB91_u64.to_be_bytes());
    raw.send_to(&short_garbage, server_addr).await.expect("raw send");
    assert!(
        timeout(Duration::from_millis(150), server.accept()).await.is_err(),
        "unknown-CID Short Header packet must not create a connection"
    );
    assert_eq!(server.stats().active_connections, 0);
    assert_eq!(server.stats().accept_backlog, 0);

    // Real QUIC client 1 connects cleanly and delivers "hello".
    let client1 =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client 1");
    let conn1 = client1.connect(server_addr, 0xFB91).await.expect("connect 1");
    let mut s1 = conn1.open_stream(0).await.expect("open s1");
    s1.write_all(b"hello").await.expect("write hello");
    let srv_conn1 = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timeout")
        .expect("valid handshake must create connection");
    let mut srv_stream1 = timeout(Duration::from_secs(2), srv_conn1.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    let mut buf = [0u8; 5];
    timeout(Duration::from_secs(2), srv_stream1.read_exact(&mut buf))
        .await
        .expect("read timeout")
        .expect("read");
    assert_eq!(&buf, b"hello");
    assert_eq!(server.stats().active_connections, 1);

    // Another unknown-CID garbage packet must not consume the remaining connection slot.
    let mut short_garbage2 = vec![0x40u8; 48];
    short_garbage2[1..9].copy_from_slice(&0xFB92_u64.to_be_bytes());
    raw.send_to(&short_garbage2, server_addr).await.expect("raw send 2");
    assert!(
        timeout(Duration::from_millis(150), server.accept()).await.is_err(),
        "second unknown-CID packet must not consume accept queue or connection slot"
    );
    assert_eq!(server.stats().active_connections, 1);
    assert_eq!(server.stats().accept_backlog, 0);

    // Real QUIC client 2 connects cleanly into the second slot and delivers "world".
    let client2 =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client 2");
    let conn2 = client2.connect(server_addr, 0xFB92).await.expect("connect 2");
    let mut s2 = conn2.open_stream(0).await.expect("open s2");
    s2.write_all(b"world").await.expect("write world");
    let srv_conn2 = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timeout")
        .expect("second valid handshake must create connection");
    let mut srv_stream2 = timeout(Duration::from_secs(2), srv_conn2.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    let mut buf2 = [0u8; 5];
    timeout(Duration::from_secs(2), srv_stream2.read_exact(&mut buf2))
        .await
        .expect("read timeout")
        .expect("read");
    assert_eq!(&buf2, b"world");
    assert_eq!(server.stats().active_connections, 2);
    client1.close().await;
    client2.close().await;
    server.close().await;
}

#[tokio::test]
async fn budget_brutal_dropped_connection_releases_shared_pool_share() {
    let srv = GatedBudgetServer::spawn().await;
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 512 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 4,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        outbound_filter: Some(srv.client_filter()),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid1 = 0xFA31_u64;
    let cid2 = 0xFA32_u64;
    let payload1 = common::make_payload(cid1, 512 * 1024);
    let payload2 = common::make_payload(cid2, 512 * 1024);
    let expected2 = with_marker(&payload2);

    let conn1 = client.connect(srv.addr, cid1).await.expect("connect 1");
    let conn2 = client.connect(srv.addr, cid2).await.expect("connect 2");
    srv.pause_cid(cid1);
    srv.pause_cid(cid2);

    let mut stream1 = conn1.open_stream(0).await.expect("open stream 1");
    let mut stream2 = conn2.open_stream(0).await.expect("open stream 2");
    stream1.write_all(b"x").await.expect("write marker 1");
    stream2.write_all(b"x").await.expect("write marker 2");
    wait_until(
        || conn1.stats().send_buffered_bytes >= 1 && conn2.stats().send_buffered_bytes >= 1,
        "both connections to become send-active",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    let c1 = conn1.clone();
    let c2 = conn2.clone();
    let p1 = payload1.clone();
    let p2 = payload2.clone();
    let task1 = tokio::spawn(async move {
        stream1.write_all(&p1).await?;
        stream1.finish().await?;
        c1.flush().await
    });
    let mut task2 = tokio::spawn(async move {
        stream2.write_all(&p2).await?;
        stream2.finish().await?;
        c2.flush().await
    });

    wait_until(
        || {
            conn1.stats().send_buffered_bytes == 128 * 1024
                && conn2.stats().send_buffered_bytes == 128 * 1024
        },
        "both connections to fill 128 KiB shares",
    )
    .await;

    task1.abort();
    let _ = task1.await;
    drop(conn1);
    wait_until(
        || conn2.stats().send_buffered_bytes == 256 * 1024,
        "surviving connection to expand after peer connection drop",
    )
    .await;

    srv.resume_cid(cid2);
    timeout(Duration::from_secs(10), &mut task2)
        .await
        .expect("surviving connection timeout")
        .expect("surviving connection panicked")
        .expect("surviving connection flush");
    assert_eq!(conn2.stats().send_buffered_bytes, 0);
    let received = srv.wait_received(1).await;
    assert!(received.contains(&(0, expected2)), "surviving connection payload mismatch");
    client.close().await;
    srv.close().await;
}
