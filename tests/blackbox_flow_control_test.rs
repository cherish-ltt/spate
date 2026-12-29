//! 流控与资源上限黑盒测试：仅通过公开 API 与真实 UDP 数据报验证接收窗口、
//! 连接级总窗口、流丢弃、发送预算与 accept 队列上限。

mod common;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use spate_udp::{Endpoint, EndpointConfig, Frame, OutboundFilter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

type ReceivedStreams = Arc<Mutex<Vec<(u64, Vec<u8>)>>>;

/// Real QUIC v1 server that accepts all connections/streams, reads them to EOF, and pairs with
/// a client `outbound_filter` allowing per-CID or per-(CID, stream_id) pausing of 1-RTT traffic.
struct GatedSendServer {
    addr: SocketAddr,
    paused_cids: Arc<Mutex<HashSet<u64>>>,
    paused_streams: Arc<Mutex<HashSet<(u64, u64)>>>,
    received: ReceivedStreams,
    server: Arc<Endpoint>,
    task: JoinHandle<()>,
}

impl GatedSendServer {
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
        let server =
            Arc::new(Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind gated srv"));
        let addr = server.local_addr().expect("gated srv addr");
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
async fn flow_control_server_not_reading_bounds_memory_and_recovers() {
    let server_cfg = EndpointConfig { max_conn_recv_bytes: Some(64 * 1024), ..quiet_config() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload = common::make_payload(0xFC01, 96 * 1024);
    let expected = payload.clone();

    let client_conn = client.connect(server_addr, 0xFC01).await.expect("connect");
    let client_obs = client_conn.clone();
    let mut stream = client_conn.open_stream(0).await.expect("open stream");
    let write_task = tokio::spawn(async move {
        stream.write_all(&payload).await?;
        stream.finish().await?;
        client_conn.flush().await
    });

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut srv_stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    wait_until(
        || srv_conn.stats().recv_buffered_bytes >= 8 * 1024,
        "server receive buffer to fill",
    )
    .await;
    let buffered = srv_conn.stats().recv_buffered_bytes;
    assert!(
        buffered <= 64 * 1024,
        "server buffered {buffered} bytes exceeds connection receive window"
    );

    let mut received = Vec::with_capacity(expected.len());
    timeout(Duration::from_secs(10), srv_stream.read_to_end(&mut received))
        .await
        .expect("server read timeout")
        .expect("server read");
    assert_eq!(received, expected);
    timeout(Duration::from_secs(10), write_task)
        .await
        .expect("client write timeout")
        .expect("client write task panicked")
        .expect("client write/flush");
    assert_eq!(client_obs.stats().send_buffered_bytes, 0);
    assert!(srv_conn.stats().recv_buffered_bytes <= 64 * 1024);
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_dropped_stream_frees_credits_and_peer_stops() {
    let server_cfg = EndpointConfig { max_conn_recv_bytes: Some(64 * 1024), ..quiet_config() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload = common::make_payload(0xFC02, 32 * 1024);

    let client_conn = client.connect(server_addr, 0xFC02).await.expect("connect");
    let client_obs = client_conn.clone();
    let client_task = tokio::spawn(async move {
        let mut stream = client_conn.open_stream(0).await?;
        stream.write_all(&payload).await?;
        let err = timeout(Duration::from_secs(5), async {
            loop {
                match stream.write(b"x").await {
                    Ok(_) => tokio::task::yield_now().await,
                    Err(err) => break err,
                }
            }
        })
        .await
        .expect("timed out waiting for STOP_SENDING");
        assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(stream.flush().await.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(stream.finish().await.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
        let mut hello = [0u8; 5];
        stream.read_exact(&mut hello).await?;
        assert_eq!(&hello, b"hello");
        Ok::<_, std::io::Error>(())
    });

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut srv_stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    srv_stream.write_all(b"hello").await.expect("server write hello");
    srv_conn.flush().await.expect("server flush hello");
    wait_until(|| srv_conn.stats().recv_buffered_bytes > 0, "server to buffer client data").await;
    assert!(srv_conn.stats().recv_buffered_bytes <= 64 * 1024);
    drop(srv_stream);
    wait_until(
        || srv_conn.stats().recv_buffered_bytes == 0,
        "dropped stream credits to be released",
    )
    .await;

    timeout(Duration::from_secs(5), client_task)
        .await
        .expect("client task timeout")
        .expect("client task panicked")
        .expect("client task");
    assert_eq!(client_obs.stats().send_buffered_bytes, 0);
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_multi_stream_independent_blocking() {
    let server_cfg = EndpointConfig { max_conn_recv_bytes: Some(256 * 1024), ..quiet_config() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload1 = common::make_payload(0xFC03, 320 * 1024);
    let payload2 = common::make_payload(0xFC04, 16 * 1024);
    let expected1 = payload1.clone();
    let expected2 = payload2.clone();

    let conn = client.connect(server_addr, 0xFC03).await.expect("connect");
    let mut s1 = conn.open_stream(0).await.expect("open stream 1");
    let mut s2 = conn.open_stream(4).await.expect("open stream 2");

    let task2 = tokio::spawn(async move {
        s2.write_all(&payload2).await?;
        s2.finish().await
    });
    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut stream2 = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    assert_eq!(stream2.stream_id(), 4);
    timeout(Duration::from_secs(5), task2)
        .await
        .expect("task 2 timeout")
        .expect("task 2 panicked")
        .expect("task 2 finish");

    let conn1 = conn.clone();
    let task1 = tokio::spawn(async move {
        s1.write_all(&payload1).await?;
        s1.finish().await?;
        conn1.flush().await
    });
    let mut stream1 = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream 1 timeout")
        .expect("server accept stream 1");
    assert_eq!(stream1.stream_id(), 0);

    // With stream 2 holding 16 KiB and connection window at 256 KiB, stream 1 blocks at the
    // connection receive window boundary until the server starts reading.
    wait_until(
        || srv_conn.stats().recv_buffered_bytes >= 256 * 1024 - 4096,
        "two active receive streams to fill the connection receive window",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(
        srv_conn.stats().recv_buffered_bytes <= 256 * 1024,
        "buffered {} exceeds 256 KiB connection window",
        srv_conn.stats().recv_buffered_bytes
    );
    assert!(!task1.is_finished(), "blocked stream 1 should not finish before being read");

    let mut got1 = Vec::new();
    timeout(Duration::from_secs(10), stream1.read_to_end(&mut got1))
        .await
        .expect("stream 1 read timeout")
        .expect("stream 1 read");
    assert_eq!(got1, expected1);
    let mut got2 = Vec::new();
    timeout(Duration::from_secs(10), stream2.read_to_end(&mut got2))
        .await
        .expect("stream 2 read timeout")
        .expect("stream 2 read");
    assert_eq!(got2, expected2);
    timeout(Duration::from_secs(10), task1)
        .await
        .expect("task 1 timeout")
        .expect("task 1 panicked")
        .expect("task 1 flush");
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_connection_window_bounds_all_streams_and_recovers() {
    let server_cfg = EndpointConfig { max_conn_recv_bytes: Some(80 * 1024), ..quiet_config() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload1 = common::make_payload(0xFC05, 48 * 1024);
    let payload2 = common::make_payload(0xFC06, 48 * 1024);
    let expected1 = payload1.clone();
    let expected2 = payload2.clone();

    let conn = client.connect(server_addr, 0xFC05).await.expect("connect");
    let mut s1 = conn.open_stream(0).await.expect("open stream 1");
    let mut s2 = conn.open_stream(4).await.expect("open stream 2");
    let conn1 = conn.clone();
    let task1 = tokio::spawn(async move {
        s1.write_all(&payload1).await?;
        s1.finish().await?;
        conn1.flush().await
    });
    let conn2 = conn.clone();
    let task2 = tokio::spawn(async move {
        s2.write_all(&payload2).await?;
        s2.finish().await?;
        conn2.flush().await
    });

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut streams = HashMap::new();
    while streams.len() < 2 {
        let stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        streams.insert(stream.stream_id(), stream);
    }
    wait_until(
        || srv_conn.stats().recv_buffered_bytes >= 75 * 1024,
        "connection receive window to buffer data",
    )
    .await;
    let buffered = srv_conn.stats().recv_buffered_bytes;
    assert!(
        buffered <= 80 * 1024,
        "connection buffered {buffered} bytes exceeds connection receive window"
    );

    let mut stream1 = streams.remove(&0).expect("stream 1");
    let mut got1 = Vec::new();
    timeout(Duration::from_secs(10), stream1.read_to_end(&mut got1))
        .await
        .expect("stream 1 read timeout")
        .expect("stream 1 read");
    assert_eq!(got1, expected1);
    let mut stream2 = streams.remove(&4).expect("stream 2");
    let mut got2 = Vec::new();
    timeout(Duration::from_secs(10), stream2.read_to_end(&mut got2))
        .await
        .expect("stream 2 read timeout")
        .expect("stream 2 read");
    assert_eq!(got2, expected2);
    timeout(Duration::from_secs(10), task1)
        .await
        .expect("task 1 timeout")
        .expect("task 1 panicked")
        .expect("task 1 flush");
    timeout(Duration::from_secs(10), task2)
        .await
        .expect("task 2 timeout")
        .expect("task 2 panicked")
        .expect("task 2 flush");
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_send_buffer_budget_blocks_and_releases_on_ack() {
    let srv = GatedSendServer::spawn().await;
    let client_cfg = EndpointConfig {
        max_send_buffer_bytes: Some(128 * 1024),
        outbound_filter: Some(srv.client_filter()),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xFC07_u64;
    let payload = common::make_payload(0xFC07, 256 * 1024);
    let expected = payload.clone();
    let conn = client.connect(srv.addr, cid).await.expect("connect");
    srv.pause_cid(cid);
    let obs = conn.clone();
    let mut stream = conn.open_stream(0).await.expect("open stream");
    let write_task = tokio::spawn(async move {
        stream.write_all(&payload).await?;
        stream.finish().await?;
        conn.flush().await
    });

    wait_until(
        || obs.stats().send_buffered_bytes >= 128 * 1024,
        "client send buffer budget to fill",
    )
    .await;
    assert_eq!(obs.stats().send_buffered_bytes, 128 * 1024);
    assert!(!write_task.is_finished(), "write must block while send budget is exhausted");

    srv.resume_cid(cid);
    timeout(Duration::from_secs(10), write_task)
        .await
        .expect("write task timeout")
        .expect("write task panicked")
        .expect("write/flush");
    let received = srv.wait_received(1).await;
    assert_eq!(received[0], (0, expected));
    assert_eq!(obs.stats().send_buffered_bytes, 0);
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn flow_control_default_send_budget_blocks_and_releases_on_ack() {
    let srv = GatedSendServer::spawn().await;
    let client_cfg =
        EndpointConfig { outbound_filter: Some(srv.client_filter()), ..quiet_config() };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xFC08_u64;
    let payload = common::make_payload(0xFC08, 5 * 1024 * 1024);
    let expected = payload.clone();
    let conn = client.connect(srv.addr, cid).await.expect("connect");
    srv.pause_cid(cid);
    let obs = conn.clone();
    let mut stream = conn.open_stream(0).await.expect("open stream");
    let write_task = tokio::spawn(async move {
        stream.write_all(&payload).await?;
        stream.finish().await?;
        conn.flush().await
    });

    wait_until(
        || obs.stats().send_buffered_bytes >= 2 * 1024 * 1024,
        "default single-stream send budget to fill",
    )
    .await;
    assert_eq!(obs.stats().send_buffered_bytes, 2 * 1024 * 1024);
    assert!(!write_task.is_finished(), "write must block while stream send budget is exhausted");

    srv.resume_cid(cid);
    timeout(Duration::from_secs(10), write_task)
        .await
        .expect("write task timeout")
        .expect("write task panicked")
        .expect("write/flush");
    let received = srv.wait_received(1).await;
    assert_eq!(received[0], (0, expected));
    assert_eq!(obs.stats().send_buffered_bytes, 0);
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn flow_control_default_conn_budget_bounds_multiple_streams() {
    let srv = GatedSendServer::spawn().await;
    let client_cfg =
        EndpointConfig { outbound_filter: Some(srv.client_filter()), ..quiet_config() };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xFC09_u64;
    let conn = client.connect(srv.addr, cid).await.expect("connect");
    srv.pause_cid(cid);
    let obs = conn.clone();
    let payload = common::make_payload(0xFC09, 5 * 1024 * 1024);
    let mut streams = Vec::new();
    for stream_id in [0u64, 4, 8] {
        streams.push(conn.open_stream(stream_id).await.expect("open stream"));
    }
    let mut tasks = Vec::new();
    for mut stream in streams {
        let data = payload.clone();
        tasks.push(tokio::spawn(async move {
            let _ = stream.write_all(&data).await;
        }));
    }
    wait_until(
        || obs.stats().send_buffered_bytes >= 2 * 1024 * 1024 - 4096,
        "default connection send budget to fill",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let buffered = obs.stats().send_buffered_bytes;
    assert!(
        (2 * 1024 * 1024 - 4096..=2 * 1024 * 1024).contains(&buffered),
        "buffered {buffered} should fill the 2 MiB default connection send budget"
    );
    for task in &tasks {
        assert!(!task.is_finished(), "writes must block while connection send budget is exhausted");
    }
    for task in tasks {
        task.abort();
    }
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn flow_control_single_stream_budget_scales_with_stream_count() {
    let srv = GatedSendServer::spawn().await;
    let client = Endpoint::bind_with_config(
        "127.0.0.1:0",
        EndpointConfig {
            max_send_buffer_bytes: Some(1024 * 1024),
            outbound_filter: Some(srv.client_filter()),
            ..quiet_config()
        },
    )
    .await
    .expect("bind client");
    let cid = 0xFC0A_u64;
    let payload = common::make_payload(0xFC0A, 2 * 1024 * 1024);
    let expected = payload.clone();
    let conn = client.connect(srv.addr, cid).await.expect("connect");
    let obs = conn.clone();

    // Pause both streams initially so stream 4's 1-byte marker stays unacked while stream 0 fills.
    srv.pause_stream(cid, 4);
    srv.pause_stream(cid, 0);
    let mut stream2 = conn.open_stream(4).await.expect("open stream 2");
    stream2.write_all(b"x").await.expect("write stream 2 marker");
    wait_until(|| obs.stats().send_buffered_bytes >= 1, "stream 2 marker buffered").await;

    let mut stream1 = conn.open_stream(0).await.expect("open stream 1");
    let conn1 = conn.clone();
    let write_task = tokio::spawn(async move {
        stream1.write_all(&payload).await?;
        stream1.finish().await?;
        conn1.flush().await
    });

    // Two active send streams split the 1 MiB connection budget to 512 KiB each.
    wait_until(
        || obs.stats().send_buffered_bytes > 512 * 1024,
        "stream 1 to cap at half the connection send budget",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(obs.stats().send_buffered_bytes, 512 * 1024 + 1);
    assert!(
        !write_task.is_finished(),
        "stream 1 must stay blocked at 512 KiB with two active streams"
    );

    // Resume stream 4 so its marker is ACKed and becomes idle; stream 0 regains the full 1 MiB.
    srv.resume_stream(cid, 4);
    wait_until(
        || obs.stats().send_buffered_bytes >= 1024 * 1024,
        "stream 1 to regain full connection budget",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(obs.stats().send_buffered_bytes, 1024 * 1024);
    assert!(!write_task.is_finished(), "stream 1 must stay blocked at the 1 MiB connection budget");

    srv.resume_stream(cid, 0);
    timeout(Duration::from_secs(10), write_task)
        .await
        .expect("stream 1 write task timeout")
        .expect("stream 1 write task panicked")
        .expect("stream 1 write/flush");
    stream2.finish().await.expect("finish stream 2");
    conn.flush().await.expect("flush stream 2");
    let received = srv.wait_received(2).await;
    assert!(received.contains(&(0, expected)));
    assert!(received.contains(&(4, b"x".to_vec())));
    assert_eq!(obs.stats().send_buffered_bytes, 0);
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn flow_control_accept_backlog_limits_and_recovers() {
    let server_cfg = EndpointConfig { max_accept_backlog: 2, max_connections: 8, ..quiet_config() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let mut clients = Vec::new();
    let mut client_conns = Vec::new();
    let mut streams = Vec::new();
    for i in 0..2u64 {
        let client =
            Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
        let conn = client.connect(server_addr, 0xFD00 + i).await.expect("connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(b"x").await.expect("write x");
        stream.finish().await.expect("finish");
        clients.push(client);
        client_conns.push(conn);
        streams.push(stream);
    }
    // Spawn the 3rd client concurrently so its Initial packets hit the full backlog and are
    // rejected until the server drains accept(), then recover via QUIC Initial PTO retransmission.
    let third_client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind 3rd client");
    let third_task = tokio::spawn(async move {
        let conn = third_client.connect(server_addr, 0xFD02).await.expect("3rd connect");
        let mut stream = conn.open_stream(0).await.expect("open 3rd stream");
        stream.write_all(b"x").await.expect("write x");
        stream.finish().await.expect("finish");
        (third_client, conn, stream)
    });
    wait_until(
        || {
            let stats = server.stats();
            stats.accept_backlog == 2
                && stats.active_connections == 2
                && stats.connections_rejected > 0
        },
        "队列满后拒绝新连接",
    )
    .await;
    assert_eq!(server.stats().connections_accepted, 2);
    assert_eq!(server.stats().accept_backlog, 2);
    assert_eq!(server.stats().active_connections, 2);

    let mut accepted = Vec::new();
    for _ in 0..2 {
        let conn = timeout(Duration::from_secs(2), server.accept())
            .await
            .expect("accept timeout")
            .expect("server accept");
        accepted.push(conn);
    }
    assert_eq!(server.stats().accept_backlog, 0);
    let third = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("timed out waiting for rejected client to retransmit")
        .expect("server accept third");
    accepted.push(third);
    let _third_handles =
        timeout(Duration::from_secs(5), third_task).await.expect("3rd task timeout").unwrap();
    assert_eq!(server.stats().active_connections, 3);
    assert_eq!(server.stats().connections_accepted, 3);
    assert!(server.stats().connections_rejected > 0);
    for conn in accepted {
        let mut stream = timeout(Duration::from_secs(5), conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        let mut data = Vec::new();
        timeout(Duration::from_secs(5), stream.read_to_end(&mut data))
            .await
            .expect("read timeout")
            .expect("read");
        assert_eq!(data, b"x");
    }
    drop((streams, client_conns, clients));
    server.close().await;
}

#[tokio::test]
async fn flow_control_shared_send_pool_across_connections_and_idle_wakeup() {
    let srv = GatedSendServer::spawn().await;
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 4,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        outbound_filter: Some(srv.client_filter()),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let cid1 = 0xFD21_u64;
    let cid2 = 0xFD22_u64;
    let payload1 = common::make_payload(0xFD21, 1024 * 1024);
    let payload2 = common::make_payload(0xFD22, 1024 * 1024);
    let mut expected1 = vec![b'x'];
    expected1.extend_from_slice(&payload1);
    let mut expected2 = vec![b'x'];
    expected2.extend_from_slice(&payload2);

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
    let task2 = tokio::spawn(async move {
        stream2.write_all(&p2).await?;
        stream2.finish().await?;
        c2.flush().await
    });

    // Two active connections split the 512 KiB send pool into 256 KiB each.
    wait_until(
        || {
            conn1.stats().send_buffered_bytes >= 256 * 1024 - 4096
                && conn2.stats().send_buffered_bytes >= 256 * 1024 - 4096
        },
        "both connections to fill their send share",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(conn1.stats().send_buffered_bytes, 256 * 1024);
    assert_eq!(conn2.stats().send_buffered_bytes, 256 * 1024);
    assert!(
        conn1.stats().send_buffered_bytes + conn2.stats().send_buffered_bytes <= 512 * 1024,
        "active connections must stay within the shared send pool"
    );

    // Releasing connection 1 frees its share; connection 2 expands to the full 512 KiB pool.
    srv.resume_cid(cid1);
    timeout(Duration::from_secs(10), task1)
        .await
        .expect("connection 1 release timeout")
        .expect("task 1 panicked")
        .expect("task 1 flush");
    assert_eq!(conn1.stats().send_buffered_bytes, 0);
    wait_until(
        || conn2.stats().send_buffered_bytes >= 512 * 1024,
        "connection 2 to wake and expand to the full send pool",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(conn2.stats().send_buffered_bytes, 512 * 1024);
    assert!(
        conn1.stats().send_buffered_bytes + conn2.stats().send_buffered_bytes <= 512 * 1024,
        "idle wakeup must stay within the shared send pool"
    );

    srv.resume_cid(cid2);
    timeout(Duration::from_secs(10), task2)
        .await
        .expect("connection 2 release timeout")
        .expect("task 2 panicked")
        .expect("task 2 flush");
    assert_eq!(conn2.stats().send_buffered_bytes, 0);
    let received = srv.wait_received(2).await;
    assert!(received.contains(&(0, expected1)));
    assert!(received.contains(&(0, expected2)));
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn flow_control_send_budget_downgrade_preserves_buffered_data() {
    let srv = GatedSendServer::spawn().await;
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 4,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        outbound_filter: Some(srv.client_filter()),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let cid1 = 0xFD31_u64;
    let cid2 = 0xFD32_u64;
    let payload1 = common::make_payload(0xFD31, 1024 * 1024);

    let conn1 = client.connect(srv.addr, cid1).await.expect("connect 1");
    let conn2 = client.connect(srv.addr, cid2).await.expect("connect 2");
    srv.pause_cid(cid1);
    srv.pause_cid(cid2);

    let mut stream1 = conn1.open_stream(0).await.expect("open stream 1");
    let c1 = conn1.clone();
    let p1 = payload1.clone();
    let task1 = tokio::spawn(async move {
        stream1.write_all(&p1).await?;
        stream1.finish().await?;
        c1.flush().await
    });

    wait_until(
        || conn1.stats().send_buffered_bytes >= 512 * 1024,
        "single active connection to fill the 512 KiB send pool",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(conn1.stats().send_buffered_bytes, 512 * 1024);
    assert!(!task1.is_finished(), "connection 1 write must block at the pool limit");

    // A second active connection halves connection 1's share while it already holds 512 KiB.
    let mut stream2 = conn2.open_stream(0).await.expect("open stream 2");
    let c2 = conn2.clone();
    let task2 = tokio::spawn(async move {
        stream2.write_all(b"y").await?;
        stream2.finish().await?;
        c2.flush().await
    });
    wait_until(|| conn2.stats().send_buffered_bytes >= 1, "connection 2 to become send-active")
        .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        conn1.stats().send_buffered_bytes,
        512 * 1024,
        "accepted data must be preserved when the dynamic share shrinks"
    );
    assert!(!task1.is_finished());

    srv.resume_cid(cid1);
    timeout(Duration::from_secs(10), task1)
        .await
        .expect("connection 1 release timeout")
        .expect("task 1 panicked")
        .expect("task 1 flush");
    assert_eq!(conn1.stats().send_buffered_bytes, 0);

    srv.resume_cid(cid2);
    timeout(Duration::from_secs(10), task2)
        .await
        .expect("connection 2 release timeout")
        .expect("task 2 panicked")
        .expect("task 2 flush");
    assert_eq!(conn2.stats().send_buffered_bytes, 0);
    let received = srv.wait_received(2).await;
    assert!(received.contains(&(0, payload1)));
    assert!(received.contains(&(0, b"y".to_vec())));
    client.close().await;
    srv.close().await;
}

#[tokio::test]
async fn flow_control_shared_recv_pool_across_connections_and_idle_wakeup() {
    let server_cfg = EndpointConfig {
        global_buffer_bytes: 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 4,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");

    let cid1 = 0xFD41_u64;
    let cid2 = 0xFD42_u64;
    let conn1 = client.connect(server_addr, cid1).await.expect("connect 1");
    let conn2 = client.connect(server_addr, cid2).await.expect("connect 2");
    let mut stream1 = conn1.open_stream(0).await.expect("open stream 1");
    let mut stream2 = conn2.open_stream(0).await.expect("open stream 2");
    stream1.write_all(b"m").await.expect("write marker 1");
    stream2.write_all(b"m").await.expect("write marker 2");

    let mut srv_conns = Vec::new();
    for _ in 0..2 {
        let srv_conn = timeout(Duration::from_secs(5), server.accept())
            .await
            .expect("accept timeout")
            .expect("server accept");
        let srv_stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        srv_conns.push((srv_conn, srv_stream));
    }
    wait_until(
        || {
            srv_conns[0].0.stats().recv_buffered_bytes >= 1
                && srv_conns[1].0.stats().recv_buffered_bytes >= 1
        },
        "both connections to become receive-active",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    let payload1 = common::make_payload(0xFD41, 1024 * 1024);
    let payload2 = common::make_payload(0xFD42, 1024 * 1024);
    let mut expected1 = vec![b'm'];
    expected1.extend_from_slice(&payload1);
    let mut expected2 = vec![b'm'];
    expected2.extend_from_slice(&payload2);
    let c1 = conn1.clone();
    let c2 = conn2.clone();
    let p1 = payload1.clone();
    let p2 = payload2.clone();
    let task1 = tokio::spawn(async move {
        stream1.write_all(&p1).await?;
        stream1.finish().await?;
        c1.flush().await
    });
    let task2 = tokio::spawn(async move {
        stream2.write_all(&p2).await?;
        stream2.finish().await?;
        c2.flush().await
    });

    // Two active receive connections split the 512 KiB receive pool into 256 KiB each.
    wait_until(
        || {
            srv_conns[0].0.stats().recv_buffered_bytes >= 256 * 1024 - 4096
                && srv_conns[1].0.stats().recv_buffered_bytes >= 256 * 1024 - 4096
        },
        "both connections to fill their receive share",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let buf1 = srv_conns[0].0.stats().recv_buffered_bytes;
    let buf2 = srv_conns[1].0.stats().recv_buffered_bytes;
    assert!(buf1 <= 256 * 1024, "connection 1 buffered {buf1} exceeds its share");
    assert!(buf2 <= 256 * 1024, "connection 2 buffered {buf2} exceeds its share");
    assert!(buf1 + buf2 <= 512 * 1024, "total receive buffering exceeds the shared pool");

    // Reading the first accepted connection frees its share; the other expands to the full 512 KiB.
    let (_srv_conn1, mut srv_stream1) = srv_conns.remove(0);
    let mut got1 = Vec::new();
    timeout(Duration::from_secs(10), srv_stream1.read_to_end(&mut got1))
        .await
        .expect("server read 1 timeout")
        .expect("server read 1");
    wait_until(
        || srv_conns[0].0.stats().recv_buffered_bytes >= 512 * 1024 - 4096,
        "connection 2 receive window to expand to the full pool",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let buf2 = srv_conns[0].0.stats().recv_buffered_bytes;
    assert!(buf2 <= 512 * 1024, "connection 2 buffered {buf2} exceeds the receive pool");

    let (_srv_conn2, mut srv_stream2) = srv_conns.remove(0);
    let mut got2 = Vec::new();
    timeout(Duration::from_secs(10), srv_stream2.read_to_end(&mut got2))
        .await
        .expect("server read 2 timeout")
        .expect("server read 2");
    let mut got = [got1, got2];
    let mut exp = [expected1, expected2];
    got.sort();
    exp.sort();
    assert_eq!(got, exp);
    timeout(Duration::from_secs(10), task1)
        .await
        .expect("task 1 timeout")
        .expect("task 1 panicked")
        .expect("task 1 flush");
    timeout(Duration::from_secs(10), task2)
        .await
        .expect("task 2 timeout")
        .expect("task 2 panicked")
        .expect("task 2 flush");
    assert_eq!(_srv_conn2.stats().recv_buffered_bytes, 0);
    server.close().await;
    client.close().await;
}
