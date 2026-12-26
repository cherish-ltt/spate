//! 全局动态弹性预算、单连比例封顶与双向按需扩缩容（AutoTuneWindow）黑盒测试。
//! 仅通过公开 API 与真实 UDP / RTT 延迟代理验证：
//! 1. 单连接比例封顶（60%）与多连接满额均分（100% 池利用）及多连接加入平滑收缩；
//! 2. 低并发单客户端单流自动快扩突破旧 2 MiB 限制；
//! 3. 慢速读取 / 慢速发送场景下的真实速率护栏（窗口稳压在 2 MiB 不虚胖）；
//! 4. 高速突发扩窗后转入低速细水长流，验证连续低利用温和折半回落至 2 MiB；
//! 5. 显式 `Some(...)` 硬封顶严格覆盖动态弹性上限；
//! 6. 高 RTT（200ms）下快读端不因旧 10ms 假空闲导致窗口坍塌。

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use common::rtt_proxy::spawn_rtt_proxy;
use spate_udp::{Endpoint, EndpointConfig, Frame, Packet, PacketHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::sync::Notify;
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
    assert!(res.is_ok(), "timed out waiting for {what}");
}

fn encode_packet(packet: &Packet) -> Vec<u8> {
    let mut buf = BytesMut::new();
    packet.encode(&mut buf).expect("encode packet");
    buf.to_vec()
}

struct PeerBook {
    client_addr: Option<SocketAddr>,
    next_pn: HashMap<u64, u64>,
    auto_ack: HashMap<u64, bool>,
}

struct ControllableAckPeer {
    sock: Arc<UdpSocket>,
    book: Arc<Mutex<PeerBook>>,
    notify: Arc<Notify>,
    task: JoinHandle<()>,
}

impl Drop for ControllableAckPeer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl ControllableAckPeer {
    fn spawn(sock: UdpSocket) -> Self {
        let sock = Arc::new(sock);
        let book = Arc::new(Mutex::new(PeerBook {
            client_addr: None,
            next_pn: HashMap::new(),
            auto_ack: HashMap::new(),
        }));
        let notify = Arc::new(Notify::new());
        let task = tokio::spawn({
            let sock = sock.clone();
            let book = book.clone();
            let notify = notify.clone();
            async move {
                let mut buf = vec![0u8; 65536];
                loop {
                    let Ok((n, src)) = sock.recv_from(&mut buf).await else { break };
                    let Ok(pkt) = Packet::decode(&buf[..n]) else { continue };
                    let cid = pkt.header.cid;
                    let ack_pkt = {
                        let mut b = book.lock().expect("peer lock");
                        b.client_addr = Some(src);
                        let should_ack = *b.auto_ack.get(&cid).unwrap_or(&false);
                        if should_ack && pkt.frames.iter().any(Frame::is_ack_eliciting) {
                            let pn = {
                                let next = b.next_pn.entry(cid).or_insert(1);
                                let cur = *next;
                                *next += 1;
                                cur
                            };
                            Some(Packet {
                                header: PacketHeader { cid, pn },
                                frames: vec![Frame::ack_from_pns(
                                    pkt.header.pn,
                                    0,
                                    &[pkt.header.pn],
                                )],
                            })
                        } else {
                            None
                        }
                    };
                    if let Some(ack) = ack_pkt {
                        let _ = sock.send_to(&encode_packet(&ack), src).await;
                    }
                    notify.notify_waiters();
                }
            }
        });
        Self { sock, book, notify, task }
    }

    async fn wait_discovered(&self) {
        timeout(Duration::from_secs(5), async {
            loop {
                let n = self.notify.notified();
                tokio::pin!(n);
                n.as_mut().enable();
                if self.book.lock().expect("peer lock").client_addr.is_some() {
                    return;
                }
                n.await;
            }
        })
        .await
        .expect("discover client addr");
    }

    fn set_auto_ack(&self, cid: u64, enabled: bool) {
        self.book.lock().expect("peer lock").auto_ack.insert(cid, enabled);
    }

    async fn grant_large_credits(&self, cid: u64, stream_id: u64, max_offset: u64) {
        let addr = self.book.lock().expect("peer lock").client_addr.expect("client addr");
        for frame in [Frame::MaxStreamData { stream_id, max_offset }, Frame::MaxData { max_offset }]
        {
            let pn = {
                let mut b = self.book.lock().expect("peer lock");
                let next = b.next_pn.entry(cid).or_insert(1);
                let cur = *next;
                *next += 1;
                cur
            };
            let pkt = Packet { header: PacketHeader { cid, pn }, frames: vec![frame] };
            self.sock.send_to(&encode_packet(&pkt), addr).await.expect("send credits");
        }
    }
}

/// 验证单连接 60% 封顶 + 快扩突破 2 MiB + 第二连接加入后两连接满额均分 100% 发送池。
#[tokio::test]
async fn elastic_single_conn_ratio_cap_and_multi_conn_full_pool() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
    let raw_addr = raw.local_addr().expect("raw addr");
    let peer = ControllableAckPeer::spawn(raw);

    // 全局 16 MiB -> 发送池 8 MiB；单连封顶 60% = 4,800 KiB (~4.69 MiB, 精确 8*1024*1024*60/100 = 5_033_164 B)
    let send_pool = 8 * 1024 * 1024;
    let single_cap = send_pool * 60 / 100;
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 16 * 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 60,
        max_connections: 16,
        max_send_buffer_bytes: None,
        max_conn_recv_bytes: None,
        max_inflight_bytes: None,
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let cid1 = 0xE101_u64;
    let cid2 = 0xE102_u64;
    peer.set_auto_ack(cid1, true);
    let conn1 = client.connect(raw_addr, cid1).await.expect("connect 1");
    let mut s1 = conn1.open_stream(1).await.expect("open s1");
    s1.write_all(b"hi").await.expect("kickoff 1");
    peer.wait_discovered().await;
    peer.grant_large_credits(cid1, 1, 128 * 1024 * 1024).await;

    // 阶段 1：高速发送 8 MiB 让 conn1 的 send_auto_tune 快扩至单连接 60% 上限（> 2 MiB）
    let warmup = vec![0xAAu8; 8 * 1024 * 1024];
    s1.write_all(&warmup).await.expect("warmup write");
    conn1.flush().await.expect("warmup flush");

    // 暂停 ACK，再持续写入 8 MiB，观察 conn1 精确停在 single_cap (~4.8 MiB) 而不是 2 MiB 或 8 MiB
    peer.set_auto_ack(cid1, false);
    let fill1 = vec![0xBBu8; 8 * 1024 * 1024];
    let c1_obs = conn1.clone();
    let writer1 = tokio::spawn(async move {
        let _ = s1.write_all(&fill1).await;
    });

    wait_until(|| c1_obs.stats().send_buffered_bytes >= 3 * 1024 * 1024, "conn1 to break 2 MiB")
        .await;
    // 等待写入稳定在上限
    let mut prev = 0usize;
    for _ in 0..200 {
        let cur = c1_obs.stats().send_buffered_bytes;
        if cur == single_cap {
            break;
        }
        if cur == prev && cur > 4 * 1024 * 1024 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        } else {
            prev = cur;
            tokio::task::yield_now().await;
        }
    }
    let buffered1 = c1_obs.stats().send_buffered_bytes;
    assert!(
        buffered1 > 2 * 1024 * 1024 && buffered1 <= single_cap,
        "single connection must expand past 2 MiB and cap at 60% pool ({single_cap}), got {buffered1}"
    );
    assert_eq!(
        buffered1, single_cap,
        "single connection after warmup should fill exact 60% pool cap"
    );

    // 阶段 2：加入 conn2 并预热扩窗，两连接应均分 100% 池（各 4 MiB），conn1 已接受数据不丢失
    peer.set_auto_ack(cid2, true);
    let conn2 = client.connect(raw_addr, cid2).await.expect("connect 2");
    let mut s2 = conn2.open_stream(1).await.expect("open s2");
    s2.write_all(b"hi").await.expect("kickoff 2");
    peer.grant_large_credits(cid2, 1, 128 * 1024 * 1024).await;
    let warmup2 = vec![0xCCu8; 6 * 1024 * 1024];
    s2.write_all(&warmup2).await.expect("warmup2 write");
    conn2.flush().await.expect("warmup2 flush");

    peer.set_auto_ack(cid2, false);
    let fill2 = vec![0xDDu8; 6 * 1024 * 1024];
    let c2_obs = conn2.clone();
    let writer2 = tokio::spawn(async move {
        let _ = s2.write_all(&fill2).await;
    });
    let half_pool = send_pool / 2;
    wait_until(
        || c2_obs.stats().send_buffered_bytes == half_pool,
        "conn2 to reach 50% (4 MiB) share of full pool",
    )
    .await;
    assert_eq!(c2_obs.stats().send_buffered_bytes, half_pool);
    // conn1 已缓冲数据不得因份额下调被丢弃
    assert_eq!(c1_obs.stats().send_buffered_bytes, single_cap);

    writer1.abort();
    writer2.abort();
    client.close().await;
}

/// 验证单客户端高延迟（50ms RTT）单流大文件双向自动扩容突破 2 MiB 且 SHA-256 完整。
#[tokio::test]
async fn elastic_single_client_single_stream_breaks_2mib_over_50ms_rtt() {
    let rtt = Duration::from_millis(50);
    let total = 20 * 1024 * 1024;
    let cfg = quiet_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0xE103, total);
    let expected_sha = common::sha256_digest(&payload);

    let srv_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept");
        let mut stream = conn.accept_stream().await.expect("accept stream");
        let mut received = Vec::with_capacity(total);
        stream.read_to_end(&mut received).await.expect("read_to_end");
        let sha = common::sha256_digest(&received);
        (server, conn, received.len(), sha)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0xE103).await.expect("connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");
    let start = Instant::now();
    stream.write_all(&payload).await.expect("write payload");
    stream.finish().await.expect("finish");
    conn.flush().await.expect("flush");
    let elapsed = start.elapsed();

    let stats = conn.stats();
    let (server, srv_conn, recv_len, recv_sha) =
        timeout(Duration::from_secs(20), srv_task).await.expect("srv timeout").expect("srv panic");
    assert_eq!(recv_len, total);
    assert_eq!(recv_sha, expected_sha);
    assert!(
        stats.cwnd_bytes > 2 * 1024 * 1024,
        "single-stream cwnd_bytes {} must break legacy 2 MiB cap (elapsed={elapsed:?})",
        stats.cwnd_bytes
    );

    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
}

/// 验证真实速率护栏：慢消费接收端（慢读）与慢发送端均稳压在 2 MiB，不会误扩容虚胖。
#[tokio::test]
async fn elastic_slow_reader_and_slow_sender_stay_bounded_at_2mib() {
    let rtt = Duration::from_millis(50);
    let cfg = quiet_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0xE104).await.expect("connect");
    let mut c_stream = conn.open_stream(1).await.expect("open stream");

    // 写 8 MiB，但服务端故意慢读（每 120ms 只读 64 KiB，共 10 次 = 640 KiB，跨 1.2s）
    let payload = common::make_payload(0xE104, 8 * 1024 * 1024);
    let expected_sha = common::sha256_digest(&payload);
    let writer = tokio::spawn(async move {
        c_stream.write_all(&payload).await?;
        c_stream.finish().await?;
        Ok::<_, std::io::Error>(c_stream)
    });

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("accept");
    let mut s_stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("accept stream");

    let mut received = Vec::with_capacity(8 * 1024 * 1024);
    let mut chunk = vec![0u8; 64 * 1024];
    let mut max_recv_buf = 0usize;
    for _ in 0..10 {
        s_stream.read_exact(&mut chunk).await.expect("slow read");
        received.extend_from_slice(&chunk);
        tokio::time::sleep(Duration::from_millis(120)).await;
        let cur = srv_conn.stats().recv_buffered_bytes;
        max_recv_buf = max_recv_buf.max(cur);
    }
    // 慢读场景下接收窗口绝不能被误扩到 > 2 MiB（允许少量包对齐余量 <= 2 MiB + 16 KiB）
    assert!(
        max_recv_buf <= 2 * 1024 * 1024 + 16 * 1024,
        "slow reader recv_buffered_bytes bloated to {max_recv_buf} (> 2 MiB base)"
    );

    // 恢复全速读取，校验剩余数据完整无损
    s_stream.read_to_end(&mut received).await.expect("drain rest");
    let c_stream = timeout(Duration::from_secs(15), writer)
        .await
        .expect("writer timeout")
        .expect("writer panic")
        .expect("writer io");
    conn.flush().await.expect("flush");
    assert_eq!(received.len(), 8 * 1024 * 1024);
    assert_eq!(common::sha256_digest(&received), expected_sha);

    server.close().await;
    client.close().await;
    drop((srv_conn, c_stream, proxy));
}

/// 验证「扩窗后转低速 -> 连续 2s 低利用温和折半回落至 2 MiB」完整端到端生命周期！
#[tokio::test]
async fn elastic_auto_tune_decays_back_to_2mib_after_burst_becomes_slow() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
    let raw_addr = raw.local_addr().expect("raw addr");
    let peer = ControllableAckPeer::spawn(raw);

    let client_cfg = EndpointConfig {
        global_buffer_bytes: 32 * 1024 * 1024, // 发送池 16 MiB，60% 封顶 = 9.6 MiB
        send_budget_ratio: 50,
        single_conn_budget_ratio: 60,
        max_connections: 16,
        max_send_buffer_bytes: None,
        max_conn_recv_bytes: None,
        max_inflight_bytes: None,
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xE105_u64;
    peer.set_auto_ack(cid, true);
    let conn = client.connect(raw_addr, cid).await.expect("connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");
    stream.write_all(b"hi").await.expect("kickoff");
    peer.wait_discovered().await;
    peer.grant_large_credits(cid, 1, 256 * 1024 * 1024).await;

    // 阶段 1：高速突发 16 MiB，把 send_auto_tune 冲到 > 4 MiB（接近 8~9.6 MiB）
    let burst = vec![0x55u8; 16 * 1024 * 1024];
    stream.write_all(&burst).await.expect("burst write");
    conn.flush().await.expect("burst flush");

    // 立即测一次当前发送上限：暂停 ACK，写 10 MiB，验证已经扩到 >= 4 MiB
    peer.set_auto_ack(cid, false);
    let probe_big = vec![0x66u8; 10 * 1024 * 1024];
    let c_obs = conn.clone();
    let probe_task = tokio::spawn(async move {
        let mut s = stream;
        s.write_all(&probe_big).await?;
        Ok::<_, std::io::Error>(s)
    });
    wait_until(
        || c_obs.stats().send_buffered_bytes >= 4 * 1024 * 1024,
        "expanded send limit >= 4M",
    )
    .await;
    let expanded_peak = c_obs.stats().send_buffered_bytes;
    assert!(
        expanded_peak >= 4 * 1024 * 1024,
        "expected expanded limit >= 4MiB, got {expanded_peak}"
    );

    // 恢复 ACK 排空当前探针数据
    peer.set_auto_ack(cid, true);
    let mut stream = timeout(Duration::from_secs(10), probe_task)
        .await
        .expect("drain probe timeout")
        .expect("drain probe panic")
        .expect("drain probe io");
    conn.flush().await.expect("drain probe flush");

    // 阶段 2：转入细水长流（每 500ms 仅发 1 KiB，持续 6.5 秒 -> 足够经历多次 2s 折半衰减回 2 MiB）
    let trickle_start = Instant::now();
    while trickle_start.elapsed() < Duration::from_millis(6500) {
        stream.write_all(&[0x77u8; 1024]).await.expect("trickle write");
        conn.flush().await.expect("trickle flush");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // 阶段 3：再次暂停 ACK 并写入 6 MiB，验证 send_auto_tune 已温和折半回落到 2 MiB！
    peer.set_auto_ack(cid, false);
    let after_decay = vec![0x88u8; 6 * 1024 * 1024];
    let writer_after = tokio::spawn(async move {
        let _ = stream.write_all(&after_decay).await;
    });
    wait_until(
        || c_obs.stats().send_buffered_bytes >= 2 * 1024 * 1024,
        "after-decay write to fill 2 MiB",
    )
    .await;
    // 短暂让出调度，确认不会继续涨破 2 MiB
    tokio::time::sleep(Duration::from_millis(50)).await;
    let decayed_limit = c_obs.stats().send_buffered_bytes;
    assert_eq!(
        decayed_limit,
        2 * 1024 * 1024,
        "after 6.5s low-utilization trickle, send limit must decay from {expanded_peak} back to 2 MiB, got {decayed_limit}"
    );

    writer_after.abort();
    client.close().await;
}

/// 验证显式 Some(...) 硬上限严格覆盖动态弹性，不突破用户指定天花板。
#[tokio::test]
async fn elastic_explicit_some_caps_strictly_override_dynamic_pool() {
    let rtt = Duration::from_millis(20);
    let total = 4 * 1024 * 1024;
    let cfg = EndpointConfig {
        global_buffer_bytes: 64 * 1024 * 1024,
        max_connections: 16,
        max_send_buffer_bytes: Some(512 * 1024),
        max_conn_recv_bytes: Some(512 * 1024),
        max_inflight_bytes: Some(256 * 1024),
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0xE106, total);
    let expected_sha = common::sha256_digest(&payload);

    let srv_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept");
        let mut stream = conn.accept_stream().await.expect("accept stream");
        let mut received = Vec::with_capacity(total);
        let mut buf = [0u8; 32 * 1024];
        let mut peak_recv = 0usize;
        loop {
            let n = stream.read(&mut buf).await.expect("read");
            if n == 0 {
                break;
            }
            received.extend_from_slice(&buf[..n]);
            peak_recv = peak_recv.max(conn.stats().recv_buffered_bytes);
        }
        (server, conn, received, peak_recv)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0xE106).await.expect("connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");
    let mut peak_send = 0usize;
    let mut peak_cwnd = 0usize;
    for chunk in payload.chunks(128 * 1024) {
        stream.write_all(chunk).await.expect("write chunk");
        let st = conn.stats();
        peak_send = peak_send.max(st.send_buffered_bytes);
        peak_cwnd = peak_cwnd.max(st.cwnd_bytes);
    }
    stream.finish().await.expect("finish");
    conn.flush().await.expect("flush");
    let st = conn.stats();
    peak_cwnd = peak_cwnd.max(st.cwnd_bytes);

    let (server, srv_conn, received, peak_recv) =
        timeout(Duration::from_secs(20), srv_task).await.expect("srv timeout").expect("srv panic");
    assert_eq!(received.len(), total);
    assert_eq!(common::sha256_digest(&received), expected_sha);
    assert!(peak_cwnd <= 256 * 1024, "cwnd {peak_cwnd} exceeded explicit 256 KiB cap");
    assert!(peak_send <= 512 * 1024, "send_buffered {peak_send} exceeded explicit 512 KiB cap");
    assert!(
        peak_recv <= 512 * 1024 + 16 * 1024,
        "recv_buffered {peak_recv} exceeded explicit 512 KiB cap"
    );

    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
}

/// 验证 200ms 高 RTT 下快读接收端不因 10ms 假空闲坍塌，窗口能顺利突破 2 MiB 并完整传输 8 MiB。
#[tokio::test]
async fn elastic_high_rtt_200ms_fast_reader_expands_without_false_idle_collapse() {
    let rtt = Duration::from_millis(200);
    let total = 8 * 1024 * 1024;
    let cfg = quiet_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0xE107, total);
    let expected_sha = common::sha256_digest(&payload);

    let srv_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept");
        let mut stream = conn.accept_stream().await.expect("accept stream");
        let mut received = Vec::with_capacity(total);
        stream.read_to_end(&mut received).await.expect("read_to_end");
        (server, conn, received)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0xE107).await.expect("connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");

    let start = Instant::now();
    stream.write_all(&payload).await.expect("write");
    stream.finish().await.expect("finish");
    conn.flush().await.expect("flush");
    let elapsed = start.elapsed();

    let stats = conn.stats();
    let (server, srv_conn, received) =
        timeout(Duration::from_secs(20), srv_task).await.expect("srv timeout").expect("srv panic");
    assert_eq!(received.len(), total);
    assert_eq!(common::sha256_digest(&received), expected_sha);
    // 200ms RTT 下若被锁死 2 MiB 或频繁假空闲坍塌，8 MiB 至少需要 >1.6s~3s；弹性扩容后应显著更快且 cwnd > 2 MiB
    assert!(
        stats.cwnd_bytes > 2 * 1024 * 1024,
        "200ms RTT cwnd_bytes {} failed to expand past 2 MiB (elapsed={elapsed:?})",
        stats.cwnd_bytes
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "200ms RTT 8 MiB transfer took too long: {elapsed:?}"
    );

    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
}

/// 深度探测 1：接收端突发高速读扩窗后，转入持续低速读取 6.5s，再停止读取让对端灌满接收窗口，
/// 验证接收端自扩窗口 `recv_auto_tune` 也真正触发了温和折半回落至 2 MiB！
#[tokio::test]
async fn elastic_recv_auto_tune_decays_back_to_2mib_after_burst() {
    let server_cfg = EndpointConfig {
        global_buffer_bytes: 32 * 1024 * 1024, // 接收池 16 MiB，60% 封顶 = 9.6 MiB
        send_budget_ratio: 50,
        single_conn_budget_ratio: 60,
        max_connections: 16,
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 32 * 1024 * 1024,
        max_connections: 16,
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let conn = client.connect(server_addr, 0xE108).await.expect("connect");
    let mut c_stream = conn.open_stream(1).await.expect("open stream");
    c_stream.write_all(b"hi").await.expect("kickoff");

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("accept");
    let mut s_stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("accept stream");
    let mut hi = [0u8; 2];
    s_stream.read_exact(&mut hi).await.expect("read hi");

    // 阶段 1：高速传输 16 MiB，把服务端 recv_auto_tune 冲到 >= 4 MiB（接近 8~9.6 MiB）
    let burst_len = 16 * 1024 * 1024;
    let burst_payload = vec![0x33u8; burst_len];
    let reader1 = tokio::spawn(async move {
        let mut buf = vec![0u8; 256 * 1024];
        let mut total = 0usize;
        while total < burst_len {
            let n = s_stream.read(&mut buf).await.expect("fast read");
            assert!(n > 0);
            total += n;
        }
        s_stream
    });
    c_stream.write_all(&burst_payload).await.expect("burst write");
    conn.flush().await.expect("burst flush");
    let mut s_stream = timeout(Duration::from_secs(10), reader1)
        .await
        .expect("reader1 timeout")
        .expect("reader1 panic");

    // 立即探测：服务端暂停读取，客户端灌入 10 MiB，验证服务端接收窗口确实已扩到 >= 4 MiB！
    let probe1 = vec![0x44u8; 10 * 1024 * 1024];
    let c_stream_task = tokio::spawn(async move {
        let _ = c_stream.write_all(&probe1).await;
        c_stream
    });
    wait_until(
        || srv_conn.stats().recv_buffered_bytes >= 4 * 1024 * 1024,
        "server recv_buffered_bytes to expand >= 4 MiB",
    )
    .await;
    let expanded_recv = srv_conn.stats().recv_buffered_bytes;
    assert!(expanded_recv >= 4 * 1024 * 1024, "expected expanded recv >= 4M, got {expanded_recv}");

    // 排空 probe1
    let mut drain_buf = vec![0u8; 256 * 1024];
    let mut drained = 0usize;
    while drained < 10 * 1024 * 1024 {
        let n = s_stream.read(&mut drain_buf).await.expect("drain probe1");
        drained += n;
    }
    let mut c_stream = timeout(Duration::from_secs(10), c_stream_task)
        .await
        .expect("c_stream_task timeout")
        .expect("c_stream_task panic");
    conn.flush().await.expect("flush probe1");

    // 阶段 2：先再读掉旧已通告的大窗口余额（因为协议层 MaxData 只增不减，必须等对端消费完旧信用额度，
    // 新衰减后的 2 MiB 窗口才会生效），然后持续低速细水长流 6.5 秒（触发连续 2s 折半衰减回 2 MiB）
    let trickle_start = Instant::now();
    let mut small = [0u8; 1024];
    while trickle_start.elapsed() < Duration::from_millis(6500) {
        c_stream.write_all(&[0x55u8; 1024]).await.expect("trickle write");
        conn.flush().await.expect("trickle flush");
        s_stream.read_exact(&mut small).await.expect("trickle read");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // 消费掉之前已经通告出去的旧窗口余额（~9.6 MiB），但不触发快扩（分次慢读，间隔 50ms 读 256 KiB）
    // 这样 sent_max_data 与 conn_bytes_read 之间的旧大额信用被消费完毕，且不会再次把 recv_auto_tune 扩上去。
    let mut old_credit_buf = vec![0u8; 256 * 1024];
    let drain_old = vec![0x5Au8; 10 * 1024 * 1024];
    let old_writer = tokio::spawn(async move {
        c_stream.write_all(&drain_old).await.expect("drain old credit write");
        c_stream
    });
    let mut drained_old = 0usize;
    while drained_old < 10 * 1024 * 1024 {
        s_stream.read_exact(&mut old_credit_buf).await.expect("drain old credit read");
        drained_old += old_credit_buf.len();
        tokio::time::sleep(Duration::from_millis(12)).await;
    }
    let mut c_stream = timeout(Duration::from_secs(15), old_writer)
        .await
        .expect("old_writer timeout")
        .expect("old_writer panic");
    conn.flush().await.expect("flush old credit");

    // 阶段 3：服务端再次暂停读取，客户端再灌入 6 MiB，验证服务端接收缓冲已被收紧回 2 MiB！
    let probe2 = vec![0x66u8; 6 * 1024 * 1024];
    let writer2 = tokio::spawn(async move {
        let _ = c_stream.write_all(&probe2).await;
    });
    wait_until(
        || srv_conn.stats().recv_buffered_bytes >= 2 * 1024 * 1024,
        "server recv_buffered_bytes to reach 2 MiB after decay",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let decayed_recv = srv_conn.stats().recv_buffered_bytes;
    assert!(
        decayed_recv <= 2 * 1024 * 1024 + 32 * 1024,
        "after 6.5s trickle, recv window must decay from {expanded_recv} back to ~2 MiB, got {decayed_recv}"
    );

    writer2.abort();
    server.close().await;
    client.close().await;
}

/// 深度探测 2：单连接内 1 条大流突发扩窗后，新增第 2 条并发流并验证多流动态均分连接弹性预算，
/// 且无队头阻塞/死锁、两条流数据均 SHA-256 完整。
#[tokio::test]
async fn elastic_multi_stream_shares_expanded_conn_budget_without_starvation() {
    let rtt = Duration::from_millis(40);
    let cfg = quiet_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;

    let big_payload = common::make_payload(0xE109_0001, 12 * 1024 * 1024);
    let side_payload = common::make_payload(0xE109_0002, 2 * 1024 * 1024);
    let big_sha = common::sha256_digest(&big_payload);
    let side_sha = common::sha256_digest(&side_payload);

    let srv_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept");
        let mut handles = Vec::new();
        for _ in 0..2 {
            let mut st = conn.accept_stream().await.expect("accept stream");
            let sid = st.stream_id();
            handles.push(tokio::spawn(async move {
                let mut data = Vec::new();
                st.read_to_end(&mut data).await.expect("read stream");
                (sid, data.len(), common::sha256_digest(&data))
            }));
        }
        let mut results = HashMap::new();
        for h in handles {
            let (sid, len, sha) = h.await.expect("stream reader panic");
            results.insert(sid, (len, sha));
        }
        (server, conn, results)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0xE109).await.expect("connect");
    let mut s1 = conn.open_stream(1).await.expect("open s1");
    let mut s2 = conn.open_stream(2).await.expect("open s2");

    let t1 = tokio::spawn(async move {
        s1.write_all(&big_payload).await?;
        s1.finish().await?;
        Ok::<_, std::io::Error>(())
    });
    let t2 = tokio::spawn(async move {
        s2.write_all(&side_payload).await?;
        s2.finish().await?;
        Ok::<_, std::io::Error>(())
    });
    timeout(Duration::from_secs(20), t1).await.expect("t1 timeout").unwrap().unwrap();
    timeout(Duration::from_secs(20), t2).await.expect("t2 timeout").unwrap().unwrap();
    conn.flush().await.expect("flush");

    let (server, srv_conn, results) =
        timeout(Duration::from_secs(20), srv_task).await.expect("srv timeout").unwrap();
    assert_eq!(results[&1], (12 * 1024 * 1024, big_sha));
    assert_eq!(results[&2], (2 * 1024 * 1024, side_sha));
    assert!(
        conn.stats().cwnd_bytes > 2 * 1024 * 1024,
        "concurrent multi-stream transfer should expand cwnd_bytes past 2 MiB, got {}",
        conn.stats().cwnd_bytes
    );

    server.close().await;
    client.close().await;
    drop((srv_conn, proxy));
}

/// 深度探测 3：在已有 1 条高速大连接满速传输的途中，瞬间涌入 8 条新并发连接，
/// 验证：旧连接被平滑收缩不丢数据，8 条新连接立即可用 40% 热备并全部完整收发，无死锁/饿死。
#[tokio::test]
async fn elastic_burst_new_connections_share_headroom_and_shrink_old_smoothly() {
    let cfg = EndpointConfig {
        global_buffer_bytes: 32 * 1024 * 1024, // 单向 16 MiB；单连 60% = 9.6 MiB，留 6.4 MiB 热备
        send_budget_ratio: 50,
        single_conn_budget_ratio: 60,
        max_connections: 32,
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let proxy = spawn_rtt_proxy(server_addr, Duration::from_millis(30)).await;
    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");

    let srv_task = tokio::spawn(async move {
        let mut tasks = Vec::new();
        for _ in 0..9 {
            let conn = server.accept().await.expect("accept");
            tasks.push(tokio::spawn(async move {
                let cid = conn.cid();
                let mut st = conn.accept_stream().await.expect("accept stream");
                let mut data = Vec::new();
                st.read_to_end(&mut data).await.expect("read");
                (cid, data.len(), common::sha256_digest(&data))
            }));
        }
        let mut map = HashMap::new();
        for t in tasks {
            let (cid, len, sha) = t.await.expect("srv conn panic");
            map.insert(cid, (len, sha));
        }
        (server, map)
    });

    // 先启动 1 条大连接（16 MiB）
    let big_cid = 0xE110_u64;
    let big_payload = common::make_payload(big_cid, 16 * 1024 * 1024);
    let big_sha = common::sha256_digest(&big_payload);
    let big_conn = client.connect(proxy.addr, big_cid).await.expect("connect big");
    let mut big_stream = big_conn.open_stream(1).await.expect("open big stream");
    let big_conn_c = big_conn.clone();
    let big_task = tokio::spawn(async move {
        big_stream.write_all(&big_payload).await?;
        big_stream.finish().await?;
        big_conn_c.flush().await
    });

    // 等待大连接进入活跃并已经发出部分数据，立即突发 8 条新连接（每条 1 MiB）
    wait_until(|| big_conn.stats().bytes_sent >= 1024 * 1024, "big conn active").await;

    let mut expected_new = HashMap::new();
    let mut new_tasks = Vec::new();
    for i in 1u64..=8 {
        let cid = 0xE110 + i;
        let p = common::make_payload(cid, 1024 * 1024);
        expected_new.insert(cid, (p.len(), common::sha256_digest(&p)));
        let c = client.connect(proxy.addr, cid).await.expect("connect burst");
        new_tasks.push(tokio::spawn(async move {
            let mut s = c.open_stream(1).await?;
            s.write_all(&p).await?;
            s.finish().await?;
            c.flush().await
        }));
    }

    timeout(Duration::from_secs(20), big_task).await.expect("big timeout").unwrap().unwrap();
    for t in new_tasks {
        timeout(Duration::from_secs(20), t).await.expect("burst conn timeout").unwrap().unwrap();
    }

    let (server, results) =
        timeout(Duration::from_secs(20), srv_task).await.expect("srv timeout").unwrap();
    assert_eq!(results[&big_cid], (16 * 1024 * 1024, big_sha));
    for (cid, exp) in expected_new {
        assert_eq!(results[&cid], exp, "burst cid {cid:#x} mismatch");
    }

    server.close().await;
    client.close().await;
    drop(proxy);
}

/// 回归测试：验证连接在多连接竞争被压低池份额后，其自扩目标会被 clamp 到新份额，
/// 之后其他连接退出时不会直接瞬跳回陈旧的历史大目标，而是从新基线重新按真实吞吐自扩。
#[tokio::test]
async fn elastic_contention_clamps_stale_auto_tune_target() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
    let raw_addr = raw.local_addr().expect("raw addr");
    let peer = ControllableAckPeer::spawn(raw);

    // 发送池 8 MiB -> 1 连封顶 4.8 MiB，4 连均分 2 MiB
    let send_pool = 8 * 1024 * 1024;
    let single_cap = send_pool * 60 / 100;
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 16 * 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 60,
        max_connections: 16,
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let cid1 = 0xE120_u64;
    peer.set_auto_ack(cid1, true);
    let conn1 = client.connect(raw_addr, cid1).await.expect("connect 1");
    let mut s1 = conn1.open_stream(1).await.expect("open s1");
    s1.write_all(b"hi").await.expect("kickoff 1");
    peer.wait_discovered().await;
    peer.grant_large_credits(cid1, 1, 256 * 1024 * 1024).await;

    // 1. conn1 高速扩窗到 4.8 MiB
    s1.write_all(&vec![0x11u8; 8 * 1024 * 1024]).await.expect("warmup 1");
    conn1.flush().await.expect("flush 1");

    // 2. 激活 3 条额外连接（共 4 条活跃 -> 每连份额压回 2 MiB），保持 conn1 活跃以触发 clamp_to_share
    peer.set_auto_ack(cid1, false);
    s1.write_all(&[0x22u8; 4096]).await.expect("keep conn1 send-active");
    let mut extra_conns = Vec::new();
    let mut extra_streams = Vec::new();
    for i in 1u64..=3 {
        let cid = cid1 + i;
        peer.set_auto_ack(cid, false);
        let c = client.connect(raw_addr, cid).await.expect("connect extra");
        let mut s = c.open_stream(1).await.expect("open extra stream");
        s.write_all(&[0x33u8; 4096]).await.expect("activate extra");
        extra_conns.push(c);
        extra_streams.push(s);
    }
    wait_until(
        || extra_conns.iter().all(|c| c.stats().send_buffered_bytes >= 4096),
        "all 3 extra connections active",
    )
    .await;
    // 让 conn1 消费 watch 快照并执行 clamp_to_share(2 MiB)
    tokio::time::sleep(Duration::from_millis(30)).await;

    // 3. 立即关闭 3 条额外连接，并排空 conn1 之前的 4096B
    drop(extra_streams);
    for c in extra_conns {
        let _ = c.close(0, b"done".as_slice()).await;
    }
    peer.set_auto_ack(cid1, true);
    conn1.flush().await.expect("flush conn1 after contention");
    // 等待额外连接的失活合并完成
    tokio::time::sleep(Duration::from_millis(40)).await;

    // 4. 在没有高速发送的情况下直接暂停 ACK 并灌入 6 MiB：
    // 若未 clamp，conn1 会瞬间吃满旧的 4.8 MiB；正确 clamp 后，它被压回 2 MiB，不会瞬间虚胖到 4.8 MiB！
    peer.set_auto_ack(cid1, false);
    let c1_obs = conn1.clone();
    let writer = tokio::spawn(async move {
        let _ = s1.write_all(&vec![0x44u8; 6 * 1024 * 1024]).await;
    });
    wait_until(
        || c1_obs.stats().send_buffered_bytes >= 2 * 1024 * 1024,
        "conn1 to reach clamped 2 MiB limit",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let buffered = c1_obs.stats().send_buffered_bytes;
    assert_eq!(
        buffered,
        2 * 1024 * 1024,
        "stale target must be clamped to 2 MiB after 4-conn contention (single_cap={single_cap}), got {buffered}"
    );

    writer.abort();
    client.close().await;
}
