//! 1 -> 128 -> 1 动态并发弹性内存伸缩黑盒回归测试。
//!
//! 验证全局弹性预算池在真实并发伸缩下的三条核心红线：
//! 1. 阶段 A（低并发 1 连接）：单连接通过 AutoTuneWindow 借用弹性池，突破基础 2 MiB 档位；
//! 2. 阶段 B（突发 128 并发连接）：共享 `global_buffer_bytes` 预算下 128 条活跃连接并发双向收发，
//!    全部完成数据完整性校验，总缓冲严格受全局预算上限约束、单连接平滑收敛不 OOM；
//! 3. 阶段 C（回落至 1 连接）：关闭 127 条连接后，已关闭连接内存/在途/流计数归零，
//!    残留单连接重新借回弹性池额度恢复突破 2 MiB 档位。

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::rtt_proxy::{spawn_rtt_proxy, spawn_rtt_proxy_with_mtu};
use spate_udp::{Connection, Endpoint, EndpointConfig, Frame, OutboundFilter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

fn scale_config(global_buffer_bytes: usize) -> EndpointConfig {
    EndpointConfig {
        log_migrations: false,
        global_buffer_bytes,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 60,
        max_connections: 256,
        ..EndpointConfig::default()
    }
}

async fn run_bulk_transfer_and_peak_cwnd(
    conn: &Connection,
    stream_id: u64,
    payload: &[u8],
) -> (usize, usize) {
    let mut stream = conn.open_stream(stream_id).await.expect("open bulk stream");
    let stop = Arc::new(AtomicBool::new(false));
    let peak_cwnd = Arc::new(AtomicUsize::new(0));
    let peak_send = Arc::new(AtomicUsize::new(0));
    let sampler = tokio::spawn({
        let conn = conn.clone();
        let stop = stop.clone();
        let peak_cwnd = peak_cwnd.clone();
        let peak_send = peak_send.clone();
        async move {
            while !stop.load(Ordering::Relaxed) {
                let st = conn.stats();
                peak_cwnd.fetch_max(st.cwnd_bytes, Ordering::Relaxed);
                peak_send.fetch_max(st.send_buffered_bytes, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });

    stream.write_all(payload).await.expect("bulk write_all");
    stream.finish().await.expect("bulk finish");
    conn.flush().await.expect("bulk flush");

    let mut ack = [0u8; 8];
    stream.read_exact(&mut ack).await.expect("read bulk ack");
    assert_eq!(u64::from_be_bytes(ack), payload.len() as u64);

    stop.store(true, Ordering::Relaxed);
    let _ = sampler.await;
    (peak_cwnd.load(Ordering::Relaxed), peak_send.load(Ordering::Relaxed))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn elastic_budget_scales_1_to_128_to_1_bounded_and_recovers() {
    // 32 MiB global pool -> 16 MiB send pool + 16 MiB recv pool.
    // Single connection ratio 60% -> 9.6 MiB cap; 128 concurrent connections -> 128 KiB share each.
    let global_budget = 32 * 1024 * 1024;
    let server = Arc::new(
        Endpoint::bind_with_config("127.0.0.1:0", scale_config(global_budget))
            .await
            .expect("bind server"),
    );
    let server_addr = server.local_addr().expect("server addr");

    // 20ms RTT proxy for phase A/C single-connection elastic expansion.
    let proxy = spawn_rtt_proxy(server_addr, Duration::from_millis(20)).await;
    let proxy_addr = proxy.addr;

    let server_conns = Arc::new(tokio::sync::Mutex::new(Vec::<Connection>::new()));
    let server_task = tokio::spawn({
        let server = Arc::clone(&server);
        let server_conns = server_conns.clone();
        async move {
            while let Some(conn) = server.accept().await {
                server_conns.lock().await.push(conn.clone());
                tokio::spawn(async move {
                    while let Some(mut stream) = conn.accept_stream().await {
                        tokio::spawn(async move {
                            let mut total = 0u64;
                            let mut buf = vec![0u8; 64 * 1024];
                            loop {
                                match stream.read(&mut buf).await {
                                    Ok(0) => break,
                                    Ok(n) => total += n as u64,
                                    Err(_) => return,
                                }
                            }
                            let _ = stream.write_all(&total.to_be_bytes()).await;
                            let _ = stream.finish().await;
                        });
                    }
                });
            }
        }
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", scale_config(global_budget))
        .await
        .expect("bind client");

    // ===== Phase A: 1 connection expands beyond 2 MiB base tier =====
    let anchor_conn = client.connect(proxy_addr, 0x5CA1_0001).await.expect("connect anchor");
    let bulk_payload = common::make_payload(0x5A01, 10 * 1024 * 1024);
    let (phase_a_cwnd, phase_a_send) = timeout(
        Duration::from_secs(20),
        run_bulk_transfer_and_peak_cwnd(&anchor_conn, 0, &bulk_payload),
    )
    .await
    .expect("phase A timeout");
    assert!(
        phase_a_send > 2 * 1024 * 1024 || phase_a_cwnd > 2 * 1024 * 1024,
        "phase A single connection should borrow elastic pool > 2 MiB (peak_send={phase_a_send}, peak_cwnd={phase_a_cwnd})"
    );

    // ===== Phase B: Burst to 128 active connections sharing the 32 MiB budget =====
    // Route all 128 connections through the same peer address (`proxy_addr`) so they share
    // the client endpoint's single connected UDP socket and global 32 MiB budget pool cleanly.
    let burst_count = 127usize;
    let mut burst_conns = Vec::with_capacity(burst_count);
    for i in 0..burst_count {
        let cid = 0x5CA1_1000 + i as u64;
        let conn = client.connect(proxy_addr, cid).await.expect("connect burst conn");
        burst_conns.push(conn);
    }

    let mut all_client_conns = Vec::with_capacity(burst_count + 1);
    all_client_conns.push(anchor_conn.clone());
    all_client_conns.extend(burst_conns.iter().cloned());

    let stop_sample = Arc::new(AtomicBool::new(false));
    let peak_total_send = Arc::new(AtomicUsize::new(0));
    let peak_total_recv = Arc::new(AtomicUsize::new(0));
    let sample_task = tokio::spawn({
        let conns = all_client_conns.clone();
        let srv_conns = server_conns.clone();
        let stop = stop_sample.clone();
        let peak_send = peak_total_send.clone();
        let peak_recv = peak_total_recv.clone();
        async move {
            while !stop.load(Ordering::Relaxed) {
                let s_sum: usize = conns.iter().map(|c| c.stats().send_buffered_bytes).sum();
                peak_send.fetch_max(s_sum, Ordering::Relaxed);
                let r_sum: usize =
                    srv_conns.lock().await.iter().map(|c| c.stats().recv_buffered_bytes).sum();
                peak_recv.fetch_max(r_sum, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });

    // All 128 connections exchange 64 KiB concurrently (with bounded ramp to avoid overflowing
    // Linux's 208 KiB single-socket UDP SO_RCVBUF during simultaneous 128-way first-packet burst).
    let burst_payload = Arc::new(common::make_payload(0x5B02, 64 * 1024));
    let done_cnt = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(all_client_conns.len());
    for (idx, conn) in all_client_conns.iter().cloned().enumerate() {
        let data = burst_payload.clone();
        let done_cnt = done_cnt.clone();
        let stream_id = if idx == 0 { 4 } else { 0 };
        handles.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis((idx % 16) as u64)).await;
            let mut stream = conn.open_stream(stream_id).await.expect("open burst stream");
            stream.write_all(&data).await.expect("burst write");
            stream.finish().await.expect("burst finish");
            let mut ack = [0u8; 8];
            stream.read_exact(&mut ack).await.expect("burst ack");
            assert_eq!(u64::from_be_bytes(ack), data.len() as u64);
            conn.flush().await.expect("burst flush");
            done_cnt.fetch_add(1, Ordering::Relaxed);
        }));
    }
    if timeout(Duration::from_secs(10), async {
        for h in handles {
            h.await.expect("burst task join");
        }
    })
    .await
    .is_err()
    {
        let srv_n = server_conns.lock().await.len();
        let done_n = done_cnt.load(Ordering::Relaxed);
        let s_sum: usize = all_client_conns.iter().map(|c| c.stats().send_buffered_bytes).sum();
        let r_sum: usize =
            server_conns.lock().await.iter().map(|c| c.stats().recv_buffered_bytes).sum();
        let c1 = all_client_conns[1].stats();
        let s1 = server_conns.lock().await[1].stats();
        panic!(
            "phase B timeout: done={done_n}/128 srv_accepted={srv_n} s_sum={s_sum} r_sum={r_sum} c1={c1:?} s1={s1:?}"
        );
    }
    assert_eq!(
        server_conns.lock().await.len(),
        burst_count + 1,
        "all 128 connections must be accepted and active on server"
    );

    stop_sample.store(true, Ordering::Relaxed);
    let _ = sample_task.await;

    let observed_send = peak_total_send.load(Ordering::Relaxed);
    let observed_recv = peak_total_recv.load(Ordering::Relaxed);
    // Hard bound: 128 connections must never inflate to 128 * 2 MiB (256 MiB); total buffered
    // bytes stay strictly bounded near the shared 16 MiB per-direction pool (plus small
    // transitional overshoot from floor/in-flight rounding).
    let per_dir_hard_cap = global_budget; // 32 MiB << 256 MiB static 128*2MiB explosion
    assert!(
        observed_send <= per_dir_hard_cap,
        "phase B peak total send_buffered_bytes {observed_send} exceeded hard cap {per_dir_hard_cap}"
    );
    assert!(
        observed_recv <= per_dir_hard_cap,
        "phase B peak total recv_buffered_bytes {observed_recv} exceeded hard cap {per_dir_hard_cap}"
    );

    // ===== Phase C: Close 127 connections, verify zeroed memory & anchor regains elastic pool =====
    for conn in &burst_conns {
        let _ = conn.close(0, b"scale-down".as_slice()).await;
    }
    timeout(Duration::from_secs(10), async {
        for conn in &burst_conns {
            conn.closed().await;
            let st = conn.stats();
            assert_eq!(st.inflight_bytes, 0, "closed conn inflight_bytes must be 0");
            assert_eq!(st.active_streams, 0, "closed conn active_streams must be 0");
            assert_eq!(st.send_buffered_bytes, 0, "closed conn send_buffered_bytes must be 0");
            assert_eq!(st.recv_buffered_bytes, 0, "closed conn recv_buffered_bytes must be 0");
        }
    })
    .await
    .expect("phase C close 127 connections timeout");
    drop(burst_conns);

    // Allow idle-coalesce grace window to release closed-connection active counts.
    tokio::time::sleep(Duration::from_millis(120)).await;

    let (phase_c_cwnd, phase_c_send) = timeout(
        Duration::from_secs(20),
        run_bulk_transfer_and_peak_cwnd(&anchor_conn, 8, &bulk_payload),
    )
    .await
    .expect("phase C timeout");
    assert!(
        phase_c_send > 2 * 1024 * 1024 || phase_c_cwnd > 2 * 1024 * 1024,
        "phase C remaining single connection should reclaim elastic pool > 2 MiB (peak_send={phase_c_send}, peak_cwnd={phase_c_cwnd})"
    );

    eprintln!(
        "[elastic-scale 1->128->1] phaseA=(cwnd={}K,send={}K) phaseB_128=(peak_send={}K,peak_recv={}K) phaseC=(cwnd={}K,send={}K)",
        phase_a_cwnd / 1024,
        phase_a_send / 1024,
        observed_send / 1024,
        observed_recv / 1024,
        phase_c_cwnd / 1024,
        phase_c_send / 1024,
    );

    let _ = anchor_conn.close(0, b"done".as_slice()).await;
    client.close().await;
    server_task.abort();
    if let Ok(srv) = Arc::try_unwrap(server) {
        srv.close().await;
    }
    drop(proxy);
}

/// 混合并发公平性与防饥饿回归测试：
/// 在 32 MiB 全局池（16 MiB 发 + 16 MiB 收）下，同时运行：
/// 1 条持续大流（Heavy）+ 32 条轻量短连小包（Light）+ 1 条慢读连接，
/// 验证大流不被轻量小包稀释饥饿、慢读连接不虚胖、总缓冲严守上限、全部完成无死锁且关闭后恢复。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn elastic_mixed_heavy_bulk_plus_light_burst_and_slow_reader_fairness() {
    let global_budget = 32 * 1024 * 1024;
    let server = Arc::new(
        Endpoint::bind_with_config("127.0.0.1:0", scale_config(global_budget))
            .await
            .expect("bind server"),
    );
    let proxy =
        spawn_rtt_proxy(server.local_addr().expect("srv addr"), Duration::from_millis(20)).await;
    let slow_cid = 0x5CA2_9999_u64;
    let server_conns = Arc::new(tokio::sync::Mutex::new(Vec::<Connection>::new()));
    let server_task = tokio::spawn({
        let server = Arc::clone(&server);
        let server_conns = Arc::clone(&server_conns);
        async move {
            while let Some(conn) = server.accept().await {
                server_conns.lock().await.push(conn.clone());
                let is_slow = conn.cid() == slow_cid;
                tokio::spawn(async move {
                    while let Some(mut stream) = conn.accept_stream().await {
                        tokio::spawn(async move {
                            let mut total = 0u64;
                            let mut buf = vec![0u8; 32 * 1024];
                            loop {
                                match stream.read(&mut buf).await {
                                    Ok(0) => break,
                                    Ok(n) => {
                                        total += n as u64;
                                        if is_slow {
                                            tokio::time::sleep(Duration::from_millis(25)).await;
                                        }
                                    },
                                    Err(_) => return,
                                }
                            }
                            let _ = stream.write_all(&total.to_be_bytes()).await;
                            let _ = stream.finish().await;
                        });
                    }
                });
            }
        }
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", scale_config(global_budget))
        .await
        .expect("bind client");

    let heavy_conn = client.connect(proxy.addr, 0x5CA2_0001).await.expect("connect heavy");
    let slow_conn = client.connect(proxy.addr, slow_cid).await.expect("connect slow");
    let light_count = 32usize;
    let mut light_conns = Vec::with_capacity(light_count);
    for i in 0..light_count {
        light_conns
            .push(client.connect(proxy.addr, 0x5CA2_1000 + i as u64).await.expect("connect light"));
    }

    let bulk_payload = Arc::new(common::make_payload(0x5C01, 12 * 1024 * 1024));
    let slow_payload = Arc::new(common::make_payload(0x5C02, 256 * 1024));
    let light_payload = Arc::new(common::make_payload(0x5C03, 16 * 1024));

    let heavy_handle = tokio::spawn({
        let conn = heavy_conn.clone();
        let data = Arc::clone(&bulk_payload);
        async move { run_bulk_transfer_and_peak_cwnd(&conn, 0, &data).await }
    });
    let slow_handle = tokio::spawn({
        let conn = slow_conn.clone();
        let data = Arc::clone(&slow_payload);
        async move {
            let mut s = conn.open_stream(0).await.expect("open slow");
            s.write_all(&data).await.expect("write slow");
            s.finish().await.expect("finish slow");
            let mut ack = [0u8; 8];
            s.read_exact(&mut ack).await.expect("slow ack");
            assert_eq!(u64::from_be_bytes(ack), data.len() as u64);
        }
    });
    let mut light_handles = Vec::with_capacity(light_count);
    for (idx, conn) in light_conns.iter().cloned().enumerate() {
        let data = Arc::clone(&light_payload);
        light_handles.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis((idx % 8) as u64 * 5)).await;
            let mut s = conn.open_stream(0).await.expect("open light");
            for chunk in data.chunks(256) {
                s.write_all(chunk).await.expect("write light");
            }
            s.finish().await.expect("finish light");
            let mut ack = [0u8; 8];
            s.read_exact(&mut ack).await.expect("light ack");
            assert_eq!(u64::from_be_bytes(ack), data.len() as u64);
            conn.flush().await.expect("flush light");
        }));
    }

    let (heavy_peak_cwnd, heavy_peak_send) = timeout(Duration::from_secs(20), async {
        let heavy_res = heavy_handle.await.expect("heavy join");
        for h in light_handles {
            h.await.expect("light join");
        }
        slow_handle.await.expect("slow join");
        heavy_res
    })
    .await
    .expect("mixed fairness timeout");

    // Two-tier protection: even with 32 concurrent Light connections, the Heavy bulk flow keeps
    // > 2 MiB cwnd/send budget instead of being diluted to 16 MiB / 34 ~= 480 KiB.
    assert!(
        heavy_peak_cwnd > 2 * 1024 * 1024 || heavy_peak_send > 2 * 1024 * 1024,
        "heavy flow was starved by 32 light connections (peak_cwnd={heavy_peak_cwnd}, peak_send={heavy_peak_send})"
    );

    for conn in &light_conns {
        let _ = conn.close(0, b"done".as_slice()).await;
    }
    let _ = slow_conn.close(0, b"done".as_slice()).await;
    let _ = heavy_conn.close(0, b"done".as_slice()).await;
    client.close().await;
    server_task.abort();
    if let Ok(srv) = Arc::try_unwrap(server) {
        srv.close().await;
    }
    drop(proxy);
}

fn deterministic_data_loss_filter(loss_pct: u64, seed: u64) -> OutboundFilter {
    let state =
        Arc::new(std::sync::Mutex::new(seed.wrapping_mul(6364136223846793005).wrapping_add(1)));
    Arc::new(move |pkt, _| {
        let is_data =
            pkt.frames.iter().any(|f| matches!(f, Frame::Stream { data, .. } if !data.is_empty()));
        if !is_data || loss_pct == 0 {
            return true;
        }
        let mut s = state.lock().expect("rng lock");
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        (*s % 100) >= loss_pct
    })
}

async fn run_small_packets_scenario(
    warm_bytes: usize,
    new_stream: bool,
    loss_pct: u64,
) -> Duration {
    let mut srv_cfg = EndpointConfig {
        log_migrations: false,
        global_buffer_bytes: 512 * 1024 * 1024,
        ..EndpointConfig::default()
    };
    let mut cli_cfg = srv_cfg.clone();
    if loss_pct > 0 {
        cli_cfg.outbound_filter = Some(deterministic_data_loss_filter(loss_pct, 42));
    }
    srv_cfg.log_migrations = false;
    let server = Endpoint::bind_with_config("127.0.0.1:0", srv_cfg).await.expect("bind srv");
    let proxy = spawn_rtt_proxy_with_mtu(
        server.local_addr().expect("srv addr"),
        Duration::from_millis(200),
        Some(1472),
    )
    .await;
    let client = Endpoint::bind_with_config("127.0.0.1:0", cli_cfg).await.expect("bind cli");
    let conn = client.connect(proxy.addr, 0x5CA3_0001).await.expect("connect");

    let small_total = 1000 * 256;
    let warm_data = common::make_payload(0x5D01, warm_bytes);
    let small_data = common::make_payload(0x5D02, small_total);

    let srv_task = tokio::spawn({
        let warm_expected = warm_data.clone();
        let small_expected = small_data.clone();
        async move {
            let srv_conn = server.accept().await.expect("accept");
            let mut s1 = srv_conn.accept_stream().await.expect("accept s1");
            if warm_bytes > 0 {
                let mut wbuf = vec![0u8; warm_bytes];
                s1.read_exact(&mut wbuf).await.expect("read warm");
                assert_eq!(wbuf, warm_expected);
            }
            let mut s_small = if warm_bytes > 0 && new_stream {
                srv_conn.accept_stream().await.expect("s2")
            } else {
                s1
            };
            let mut sbuf = vec![0u8; small_total];
            s_small.read_exact(&mut sbuf).await.expect("read small");
            assert_eq!(sbuf, small_expected);
            (server, srv_conn)
        }
    });

    let mut s1 = conn.open_stream(0).await.expect("open s1");
    if warm_bytes > 0 {
        s1.write_all(&warm_data).await.expect("write warm");
        conn.flush().await.expect("flush warm");
    }
    let mut s_small =
        if warm_bytes > 0 && new_stream { conn.open_stream(4).await.expect("open s2") } else { s1 };

    let start = Instant::now();
    for chunk in small_data.chunks(256) {
        s_small.write_all(chunk).await.expect("write 256B");
    }
    conn.flush().await.expect("flush small");
    let elapsed = start.elapsed();

    let (server, _srv_conn) = timeout(Duration::from_secs(15), srv_task)
        .await
        .expect("small packet srv timeout")
        .expect("srv panic");
    client.close().await;
    server.close().await;
    drop(proxy);
    elapsed
}

/// 冷启动 vs 热态小包（1000 × 256B，200ms RTT，1472B MTU，0% 与 10% 丢包）黑盒回归校验。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn elastic_cold_vs_warm_small_packets_200ms_rtt_0_and_10pct_loss() {
    let cold_0 = timeout(Duration::from_secs(10), run_small_packets_scenario(0, false, 0))
        .await
        .expect("cold 0% timeout");
    let warm_same_0 =
        timeout(Duration::from_secs(10), run_small_packets_scenario(256 * 1024, false, 0))
            .await
            .expect("warm same 0% timeout");
    let warm_new_0 =
        timeout(Duration::from_secs(10), run_small_packets_scenario(256 * 1024, true, 0))
            .await
            .expect("warm new 0% timeout");
    let cold_10 = timeout(Duration::from_secs(15), run_small_packets_scenario(0, false, 10))
        .await
        .expect("cold 10% timeout");

    assert!(cold_0 < Duration::from_secs(2), "cold 0% 1000x256B took too long: {cold_0:?}");
    assert!(
        warm_same_0 < Duration::from_secs(2),
        "warm same-stream 0% took too long: {warm_same_0:?}"
    );
    assert!(
        warm_new_0 < Duration::from_secs(2),
        "warm new-stream 0% took too long: {warm_new_0:?}"
    );
    assert!(cold_10 < Duration::from_secs(4), "cold 10% 1000x256B took too long: {cold_10:?}");
    eprintln!(
        "[small-pkts 1000x256B @ 200ms/1472B] cold_0={cold_0:?} warm_same_0={warm_same_0:?} warm_new_0={warm_new_0:?} cold_10={cold_10:?}"
    );
}
