mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use spate_udp::{Endpoint, EndpointConfig, Frame, OutboundFilter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

use common::rtt_proxy::{
    STANDARD_INTERNET_UDP_PAYLOAD, spawn_jitter_reorder_proxy, spawn_rtt_proxy,
    spawn_rtt_proxy_with_mtu,
};

const RTT_CASES_MS: [u64; 5] = [10, 50, 100, 200, 300];
const MESSAGE_COUNT: usize = 3;
const MESSAGE_LEN: usize = 1024;
const BULK_BYTES: usize = 128 * 1024;

fn test_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

async fn echo_once(rtt: Duration) -> (Duration, u64) {
    let cfg = test_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server local addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0x5254_5401, MESSAGE_COUNT * MESSAGE_LEN);
    let expected_len = payload.len();
    let expected = payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("server accept");
        let mut stream = conn.accept_stream().await.expect("server accept stream");
        let mut buf = vec![0u8; expected.len()];
        stream.read_exact(&mut buf).await.expect("server read payload");
        assert_eq!(buf, expected);
        stream.write_all(&buf).await.expect("server write echo");
        conn.flush().await.expect("server flush echo");
        (server, conn, buf)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0x5254_5401).await.expect("client connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");

    let start = Instant::now();
    for i in 0..MESSAGE_COUNT {
        let offset = i * MESSAGE_LEN;
        stream
            .write_all(&payload[offset..offset + MESSAGE_LEN])
            .await
            .expect("client write message");
    }
    conn.flush().await.expect("client flush");
    let mut echo = vec![0u8; expected_len];
    stream.read_exact(&mut echo).await.expect("client read echo");
    let elapsed = start.elapsed();

    assert_eq!(echo, payload);
    let stats = conn.stats();
    let (server, srv_conn, _) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task panicked");
    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
    (elapsed, stats.packets_retransmitted)
}

async fn bulk_once(rtt: Duration) -> (Duration, u64) {
    let cfg = test_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server local addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0x5254_5402, BULK_BYTES);
    let expected = payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("server accept");
        let mut stream = conn.accept_stream().await.expect("server accept stream");
        let mut received = Vec::with_capacity(BULK_BYTES);
        stream.read_to_end(&mut received).await.expect("server read bulk");
        (server, conn, received)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0x5254_5402).await.expect("client connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");

    let start = Instant::now();
    stream.write_all(&payload).await.expect("client write bulk");
    stream.finish().await.expect("client finish bulk");
    conn.flush().await.expect("client flush bulk");
    let elapsed = start.elapsed();

    let stats = conn.stats();
    let (server, srv_conn, received) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task panicked");
    assert_eq!(received, expected);
    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
    (elapsed, stats.packets_retransmitted)
}

#[tokio::test]
async fn rtt_small_message_echo_meets_latency_bounds() {
    for ms in RTT_CASES_MS {
        let rtt = Duration::from_millis(ms);
        let (elapsed, retransmitted) = echo_once(rtt).await;
        let bound = rtt + Duration::from_millis(150);
        println!("RTT {ms}ms echo: elapsed={elapsed:?}, retransmitted={retransmitted}");
        assert!(elapsed <= bound, "RTT {ms}ms echo took {elapsed:?}, expected <= {bound:?}");
        if ms == 10 {
            assert_eq!(retransmitted, 0, "RTT {ms}ms echo retransmitted {retransmitted} packets");
        } else {
            // 默认 rto = 70ms 下，高 RTT 初始阶段会激进重传以换取更快恢复；
            // 含初始 MAX_DATA/MAX_STREAM_DATA 可靠控制帧的 PTO 重传，实测峰值 30。
            assert!(retransmitted <= 40, "RTT {ms}ms echo retransmitted {retransmitted} packets");
        }
    }
}

#[tokio::test]
async fn rtt_bulk_transfer_completes_within_bounds() {
    for ms in RTT_CASES_MS {
        let rtt = Duration::from_millis(ms);
        let (elapsed, retransmitted) = bulk_once(rtt).await;
        let bound = rtt * 2 + Duration::from_millis(300);
        println!("RTT {ms}ms bulk: elapsed={elapsed:?}, retransmitted={retransmitted}");
        assert!(
            elapsed <= bound,
            "RTT {ms}ms bulk transfer took {elapsed:?}, expected <= {bound:?}"
        );
        if ms == 10 {
            assert_eq!(
                retransmitted, 0,
                "RTT {ms}ms bulk transfer retransmitted {retransmitted} packets"
            );
        } else {
            assert!(
                retransmitted <= 256,
                "RTT {ms}ms bulk transfer retransmitted {retransmitted} packets"
            );
        }
    }
}

struct PacketCapture {
    max_packet: AtomicUsize,
    max_stream_data: AtomicUsize,
}

impl PacketCapture {
    fn new() -> Arc<Self> {
        Arc::new(Self { max_packet: AtomicUsize::new(0), max_stream_data: AtomicUsize::new(0) })
    }

    fn reset(&self) {
        self.max_packet.store(0, Ordering::Relaxed);
        self.max_stream_data.store(0, Ordering::Relaxed);
    }

    fn filter(self: &Arc<Self>) -> OutboundFilter {
        let capture = self.clone();
        Arc::new(move |pkt, _| {
            if !pkt.frames.iter().any(|frame| matches!(frame, Frame::PmtuProbe { .. })) {
                capture.max_packet.fetch_max(pkt.encoded_len(), Ordering::Relaxed);
            }
            for frame in &pkt.frames {
                if let Frame::Stream { data, .. } = frame {
                    capture.max_stream_data.fetch_max(data.len(), Ordering::Relaxed);
                }
            }
            true
        })
    }
}

#[tokio::test]
async fn rtt_pmtu_warmup_merge_never_exceeds_chunk_size() {
    let rtt = Duration::from_millis(10);
    let capture = PacketCapture::new();
    let cfg = EndpointConfig {
        log_migrations: false,
        outbound_filter: Some(capture.filter()),
        ..EndpointConfig::default()
    };
    let server =
        Endpoint::bind_with_config("127.0.0.1:0", test_config()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server local addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let merged = common::make_payload(0x5254_5404, MESSAGE_COUNT * MESSAGE_LEN);
    let step_payload = common::make_payload(0x5254_5405, 4096);
    let jumbo_payload = common::make_payload(0x5254_5408, 4096);
    let expected_merged = merged.clone();
    let expected_step = step_payload.clone();
    let expected_jumbo = jumbo_payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("server accept");
        let mut stream = conn.accept_stream().await.expect("server accept stream");
        let mut warm = [0u8; 8];
        stream.read_exact(&mut warm).await.expect("server read warmup 1");
        assert_eq!(&warm, b"warmup-1");
        stream.read_exact(&mut warm).await.expect("server read warmup 2");
        assert_eq!(&warm, b"warmup-2");
        let mut merged_buf = vec![0u8; expected_merged.len()];
        stream.read_exact(&mut merged_buf).await.expect("server read merged");
        assert_eq!(merged_buf, expected_merged);
        let mut step_buf = vec![0u8; expected_step.len()];
        stream.read_exact(&mut step_buf).await.expect("server read step");
        assert_eq!(step_buf, expected_step);
        let mut jumbo_buf = vec![0u8; expected_jumbo.len()];
        stream.read_exact(&mut jumbo_buf).await.expect("server read jumbo");
        assert_eq!(jumbo_buf, expected_jumbo);
        (server, conn)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0x5254_5403).await.expect("client connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");
    stream.write_all(b"warmup-1").await.expect("client write warmup 1");
    conn.flush().await.expect("client flush warmup 1");
    stream.write_all(b"warmup-2").await.expect("client write warmup 2");
    conn.flush().await.expect("client flush warmup 2");

    capture.reset();
    for i in 0..MESSAGE_COUNT {
        let offset = i * MESSAGE_LEN;
        stream.write_all(&merged[offset..offset + MESSAGE_LEN]).await.expect("client write merged");
    }
    conn.flush().await.expect("client flush merged");
    let max_packet = capture.max_packet.load(Ordering::Relaxed);
    let max_stream = capture.max_stream_data.load(Ordering::Relaxed);
    assert!(max_packet <= 1337 + 35, "max UDP datagram {max_packet} exceeded chunk_size + 35");
    assert!(max_stream <= 1337, "max stream frame {max_stream} exceeded chunk_size");

    // Step 1 on DPLPMTUD ladder: 1437B (standard 1500B IPv4 MTU) confirmed during merged flush.
    capture.reset();
    stream.write_all(&step_payload).await.expect("client write step");
    conn.flush().await.expect("client flush step");
    assert_eq!(capture.max_stream_data.load(Ordering::Relaxed), 1437);

    // Step 2 on DPLPMTUD ladder: 4096B jumbo frame confirmed on loopback proxy.
    capture.reset();
    stream.write_all(&jumbo_payload).await.expect("client write jumbo");
    conn.flush().await.expect("client flush jumbo");
    assert_eq!(capture.max_stream_data.load(Ordering::Relaxed), 4096);

    let (server, srv_conn) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task panicked");
    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
}

#[tokio::test]
async fn rtt_tail_loss_probe_recovers_before_full_pto() {
    let rtt = Duration::from_millis(200);
    let drop_armed = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let armed = drop_armed.clone();
    let once = dropped.clone();
    let filter: OutboundFilter = Arc::new(move |pkt, _| {
        let is_lost_frame =
            pkt.frames.iter().any(|f| matches!(f, Frame::Stream { data, .. } if data.len() == 512));
        !(is_lost_frame && armed.load(Ordering::Relaxed) && !once.swap(true, Ordering::Relaxed))
    });
    let cfg = EndpointConfig {
        log_migrations: false,
        outbound_filter: Some(filter),
        ..EndpointConfig::default()
    };
    let server =
        Endpoint::bind_with_config("127.0.0.1:0", test_config()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server local addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0x5254_5407, 512);
    let expected = payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("server accept");
        let mut stream = conn.accept_stream().await.expect("server accept stream");
        let mut warm = [0u8; 4];
        stream.read_exact(&mut warm).await.expect("server read warmup");
        let mut lost = vec![0u8; expected.len()];
        stream.read_exact(&mut lost).await.expect("server read tail");
        (server, conn, warm, lost)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0x5254_5406).await.expect("client connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");
    stream.write_all(b"warm").await.expect("client write warmup");
    conn.flush().await.expect("client flush warmup");

    drop_armed.store(true, Ordering::Relaxed);
    let start = Instant::now();
    stream.write_all(&payload).await.expect("client write tail");
    conn.flush().await.expect("client flush tail");
    let elapsed = start.elapsed();
    assert!(dropped.load(Ordering::Relaxed), "tail packet was not dropped");
    assert!(conn.stats().packets_retransmitted >= 1, "tail probe was not sent");
    let bound = rtt * 3 + Duration::from_millis(150);
    println!("tail loss probe elapsed={elapsed:?}, bound={bound:?}");
    assert!(elapsed < bound, "tail loss recovery took {elapsed:?}, expected < {bound:?}");

    let (server, srv_conn, warm, lost) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task panicked");
    assert_eq!(&warm, b"warm");
    assert_eq!(lost, payload);
    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
}

const FLOW_RTT_CASES_MS: [u64; 5] = [10, 50, 100, 200, 300];
const FLOW_BULK_BYTES: usize = 256 * 1024;

#[tokio::test]
async fn rtt_flow_control_window_updates_complete_within_bounds() {
    for ms in FLOW_RTT_CASES_MS {
        let rtt = Duration::from_millis(ms);
        let cfg = EndpointConfig { max_conn_recv_bytes: Some(128 * 1024), ..test_config() };
        let server =
            Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
        let server_addr = server.local_addr().expect("server local addr");
        let proxy = spawn_rtt_proxy(server_addr, rtt).await;
        let payload = common::make_payload(0x5254_5503, FLOW_BULK_BYTES);
        let expected = payload.clone();

        let server_task = tokio::spawn(async move {
            let conn = server.accept().await.expect("server accept");
            let mut stream = conn.accept_stream().await.expect("server accept stream");
            let mut received = Vec::with_capacity(FLOW_BULK_BYTES);
            stream.read_to_end(&mut received).await.expect("server read bulk");
            (server, conn, received)
        });

        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
        let conn = client.connect(proxy.addr, 0x5254_5503).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        let start = Instant::now();
        stream.write_all(&payload).await.expect("client write bulk");
        stream.finish().await.expect("client finish bulk");
        conn.flush().await.expect("client flush bulk");
        let elapsed = start.elapsed();

        let (server, srv_conn, received) = timeout(common::IO_TIMEOUT, server_task)
            .await
            .expect("server task timed out")
            .expect("server task panicked");
        assert_eq!(received, expected, "RTT {ms}ms flow-control payload mismatch");
        let bound = rtt * 4 + Duration::from_millis(300);
        println!("RTT {ms}ms flow-control bulk: elapsed={elapsed:?}");
        assert!(
            elapsed <= bound,
            "RTT {ms}ms flow-control transfer took {elapsed:?}, expected <= {bound:?}"
        );
        server.close().await;
        client.close().await;
        drop((srv_conn, stream, proxy));
    }
}

const INTERNET_MTU_BULK_BYTES: usize = 4 * 1024 * 1024;

#[tokio::test]
async fn rtt_internet_mtu_sustained_bulk_utilizes_default_inflight_budget() {
    for (ms, min_mib_s) in [(50u64, 7.0_f64), (100u64, 4.0_f64)] {
        let rtt = Duration::from_millis(ms);
        let cfg = test_config();
        let server =
            Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
        let server_addr = server.local_addr().expect("server local addr");
        let proxy =
            spawn_rtt_proxy_with_mtu(server_addr, rtt, Some(STANDARD_INTERNET_UDP_PAYLOAD)).await;
        let payload = common::make_payload(0x5254_5600 + ms, INTERNET_MTU_BULK_BYTES);
        let expected = payload.clone();

        let server_task = tokio::spawn(async move {
            let conn = server.accept().await.expect("server accept");
            let mut stream = conn.accept_stream().await.expect("server accept stream");
            let mut received = Vec::with_capacity(INTERNET_MTU_BULK_BYTES);
            stream.read_to_end(&mut received).await.expect("server read bulk");
            (server, conn, received)
        });

        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
        let conn = client.connect(proxy.addr, 0x5254_5600 + ms).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");

        let start = Instant::now();
        stream.write_all(&payload).await.expect("client write bulk");
        stream.finish().await.expect("client finish bulk");
        conn.flush().await.expect("client flush bulk");
        let elapsed = start.elapsed();

        let stats = conn.stats();
        let (server, srv_conn, received) = timeout(common::IO_TIMEOUT, server_task)
            .await
            .expect("server task timed out")
            .expect("server task panicked");
        assert_eq!(received, expected, "RTT {ms}ms internet-MTU payload mismatch");

        let mib_s = (INTERNET_MTU_BULK_BYTES as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
        let retx_pct = if stats.packets_sent > 0 {
            (stats.packets_retransmitted as f64 / stats.packets_sent as f64) * 100.0
        } else {
            0.0
        };
        println!(
            "RTT {ms}ms internet-MTU 4MiB: elapsed={elapsed:?}, throughput={mib_s:.2} MiB/s, pkts={}, retx={} ({retx_pct:.2}%), cwnd_bytes={}",
            stats.packets_sent, stats.packets_retransmitted, stats.cwnd_bytes
        );
        assert!(
            mib_s >= min_mib_s,
            "RTT {ms}ms internet-MTU throughput {mib_s:.2} MiB/s < {min_mib_s:.2} MiB/s (cwnd_bytes={})",
            stats.cwnd_bytes
        );
        assert!(
            stats.cwnd_bytes > 512 * 1024,
            "RTT {ms}ms cwnd_bytes {} failed to grow past legacy ~334 KiB cap",
            stats.cwnd_bytes
        );
        assert_eq!(
            stats.pmtu_chunk_size, 1437,
            "RTT {ms}ms internet-MTU path must escalate to 1437B and retain it after 4096B fails"
        );
        assert!(
            retx_pct <= 10.0,
            "RTT {ms}ms internet-MTU retransmission rate {retx_pct:.2}% exceeded 10%"
        );
        server.close().await;
        client.close().await;
        drop((srv_conn, stream, proxy));
    }
}

const ELASTIC_BULK_BYTES: usize = 16 * 1024 * 1024;

#[tokio::test]
async fn rtt_single_client_elastic_pool_breaks_legacy_2mib_cap() {
    let rtt = Duration::from_millis(50);
    let cfg = test_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server local addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0x5254_5701, ELASTIC_BULK_BYTES);
    let expected = payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("server accept");
        let mut stream = conn.accept_stream().await.expect("server accept stream");
        let mut received = Vec::with_capacity(ELASTIC_BULK_BYTES);
        stream.read_to_end(&mut received).await.expect("server read elastic bulk");
        (server, conn, received)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0x5254_5701).await.expect("client connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");

    let start = Instant::now();
    stream.write_all(&payload).await.expect("client write elastic bulk");
    stream.finish().await.expect("client finish elastic bulk");
    conn.flush().await.expect("client flush elastic bulk");
    let elapsed = start.elapsed();

    let stats = conn.stats();
    let (server, srv_conn, received) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task panicked");
    assert_eq!(received, expected, "elastic 16MiB payload mismatch");

    let mib_s = (ELASTIC_BULK_BYTES as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
    println!(
        "RTT 50ms elastic 16MiB single-client: elapsed={elapsed:?}, throughput={mib_s:.2} MiB/s, cwnd_bytes={}",
        stats.cwnd_bytes
    );
    assert!(
        stats.cwnd_bytes > 2 * 1024 * 1024,
        "single-client cwnd_bytes {} failed to break legacy 2 MiB cap under default elastic pool",
        stats.cwnd_bytes
    );
    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
}

const JITTER_REORDER_BULK_BYTES: usize = 4 * 1024 * 1024;

#[tokio::test]
async fn rtt_jitter_and_reorder_keep_spurious_retransmissions_minimal() {
    let cases = [
        (
            "100ms ±5ms jitter",
            Duration::from_millis(100),
            Duration::from_millis(5),
            0u32,
            0x5254_5801,
        ),
        ("100ms 15% reorder", Duration::from_millis(100), Duration::ZERO, 15u32, 0x5254_5802),
    ];
    for (label, rtt, jitter, reorder_pct, cid) in cases {
        let cfg = test_config();
        let server =
            Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
        let server_addr = server.local_addr().expect("server local addr");
        let proxy = spawn_jitter_reorder_proxy(
            server_addr,
            rtt,
            jitter,
            reorder_pct,
            Some(STANDARD_INTERNET_UDP_PAYLOAD),
        )
        .await;
        let payload = common::make_payload(cid, JITTER_REORDER_BULK_BYTES);
        let expected = payload.clone();

        let server_task = tokio::spawn(async move {
            let conn = server.accept().await.expect("server accept");
            let mut stream = conn.accept_stream().await.expect("server accept stream");
            let mut received = Vec::with_capacity(JITTER_REORDER_BULK_BYTES);
            stream.read_to_end(&mut received).await.expect("server read jitter/reorder bulk");
            (server, conn, received)
        });

        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
        let conn = client.connect(proxy.addr, cid).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");

        stream.write_all(&payload).await.expect("client write jitter/reorder bulk");
        stream.finish().await.expect("client finish jitter/reorder bulk");
        conn.flush().await.expect("client flush jitter/reorder bulk");

        let stats = conn.stats();
        let (server, srv_conn, received) = timeout(common::IO_TIMEOUT, server_task)
            .await
            .expect("server task timed out")
            .expect("server task panicked");
        assert_eq!(received, expected, "{label}: payload mismatch");

        let retx_pct = if stats.packets_sent > 0 {
            (stats.packets_retransmitted as f64 / stats.packets_sent as f64) * 100.0
        } else {
            0.0
        };
        println!(
            "{label}: sent={}, retx={} ({retx_pct:.2}%), spurious={}, cwnd={}",
            stats.packets_sent,
            stats.packets_retransmitted,
            stats.spurious_retransmissions,
            stats.cwnd_bytes
        );
        assert!(
            retx_pct < 3.0,
            "{label}: zero-loss retransmission rate {retx_pct:.2}% exceeded 3% threshold (retx={}, sent={}, spurious={})",
            stats.packets_retransmitted,
            stats.packets_sent,
            stats.spurious_retransmissions
        );
        assert!(
            stats.cwnd_bytes >= 256 * 1024,
            "{label}: cwnd collapsed to {} bytes under pure reordering",
            stats.cwnd_bytes
        );
        server.close().await;
        client.close().await;
        drop((srv_conn, stream, proxy));
    }
}
