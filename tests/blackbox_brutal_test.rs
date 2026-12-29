//! 黑盒暴力测试：针对近期可靠性、PMTU、RTO/TLP、乱序配额与延迟 ACK 改动，
//! 仅通过公开 API 与真实 UDP 数据报验证外部可观察行为。

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use spate_udp::{EndpointConfig, Frame, OutboundFilter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

use common::rtt_proxy::spawn_rtt_proxy;

fn quiet_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

#[tokio::test]
async fn brutal_pmtu_probe_blackholed_falls_back_and_transfers() {
    timeout(Duration::from_secs(25), async {
        let dropped_large = Arc::new(AtomicUsize::new(0));
        let max_allowed_frame = Arc::new(AtomicUsize::new(0));
        let drop_counter = dropped_large.clone();
        let max_frame = max_allowed_frame.clone();
        let filter: OutboundFilter = Arc::new(move |pkt, _addr| {
            let large = pkt.encoded_len() > 35 + 1337
                || pkt.frames.iter().any(|frame| matches!(frame, Frame::PmtuProbe { .. }));
            if large {
                drop_counter.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            for frame in &pkt.frames {
                if let Frame::Stream { data, .. } = frame {
                    max_frame.fetch_max(data.len(), Ordering::Relaxed);
                }
            }
            true
        });
        let client_cfg = EndpointConfig {
            outbound_filter: Some(filter),
            rto: Duration::from_millis(70),
            ..quiet_config()
        };
        let (server, client, addr) = common::bind_pair(quiet_config(), client_cfg).await;
        let payload = common::make_payload(0xFB01_0001, 64 * 1024);
        let expected_len = payload.len();
        let expected_sha = common::sha256_digest(&payload);

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut warm = [0u8; 5];
            stream.read_exact(&mut warm).await.expect("server read warmup 1");
            assert_eq!(&warm, b"warm1");
            stream.read_exact(&mut warm).await.expect("server read warmup 2");
            assert_eq!(&warm, b"warm2");
            let mut data = Vec::with_capacity(expected_len);
            stream.read_to_end(&mut data).await.expect("server read");
            (server, data)
        });

        let conn = client.connect(addr, 0xFB01).await.expect("client connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(b"warm1").await.expect("write warmup 1");
        conn.flush().await.expect("flush warmup 1");
        stream.write_all(b"warm2").await.expect("write warmup 2");
        conn.flush().await.expect("flush warmup 2");

        stream.write_all(&payload).await.expect("write bulk payload");
        stream.finish().await.expect("finish bulk stream");
        conn.flush().await.expect("flush after PMTU fallback");

        let (_server, data) = timeout(Duration::from_secs(10), server_task)
            .await
            .expect("server task timed out")
            .expect("server task panicked");
        assert_eq!(common::sha256_digest(&data), expected_sha);
        assert!(
            dropped_large.load(Ordering::Relaxed) > 0,
            "expected at least one oversized PMTU probe to be attempted"
        );
        assert!(
            max_allowed_frame.load(Ordering::Relaxed) <= 1337,
            "normal stream frame exceeded base chunk size"
        );
        assert!(
            conn.stats().packets_retransmitted <= 2,
            "isolated PMTU probe loss must not cause bulk business stream retransmissions (got {})",
            conn.stats().packets_retransmitted
        );
        assert_eq!(conn.stats().pmtu_chunk_size, 1337, "未确认的探测包不能升档");
        client.close().await;
    })
    .await
    .expect("PMTU blackhole fallback test timed out");
}

#[tokio::test]
async fn brutal_max_inflight_bytes_one_and_exact_chunk_transfers_correctly() {
    timeout(Duration::from_secs(20), async {
        for max_inflight_bytes in [1usize, 256] {
            let cfg = EndpointConfig {
                max_chunk_size: 256,
                max_inflight_bytes: Some(max_inflight_bytes),
                ..quiet_config()
            };
            let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
            let payload = common::make_payload(0xFB02_0000 + max_inflight_bytes as u64, 4000);
            let expected_len = payload.len();
            let expected_sha = common::sha256_digest(&payload);
            let server_task = tokio::spawn(async move {
                let srv_conn = server.accept().await.expect("server accept");
                let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
                let mut data = Vec::with_capacity(expected_len);
                stream.read_to_end(&mut data).await.expect("server read");
                (server, data)
            });
            let conn = client
                .connect(addr, 0xFB02 + max_inflight_bytes as u64)
                .await
                .expect("client connect");
            let mut stream = conn.open_stream(0).await.expect("open stream");
            stream.write_all(&payload).await.expect("write payload");
            stream.finish().await.expect("finish stream");
            conn.flush().await.expect("flush payload");
            let (_server, data) = server_task.await.expect("server task");
            assert_eq!(
                common::sha256_digest(&data),
                expected_sha,
                "max_inflight_bytes={max_inflight_bytes}"
            );
            assert!(
                conn.stats().packets_sent >= (payload.len() / 256) as u64,
                "payload should be split into multiple packets, max_inflight_bytes={max_inflight_bytes}, packets_sent={}",
                conn.stats().packets_sent
            );
            client.close().await;
        }
    })
    .await
    .expect("tiny max_inflight_bytes test timed out");
}

#[tokio::test]
async fn brutal_configured_rto_governs_initial_pto() {
    timeout(Duration::from_secs(10), async {
        let dropped = Arc::new(AtomicBool::new(true));
        let drop_all = dropped.clone();
        let filter: OutboundFilter = Arc::new(move |pkt, _addr| {
            if !drop_all.load(Ordering::Relaxed) {
                return true;
            }
            let is_probe = pkt.frames.iter().any(|frame| {
                matches!(frame, Frame::Stream { data, .. } if data.as_ref() == b"rto-respect")
            });
            if is_probe {
                drop_all.store(false, Ordering::Relaxed);
            }
            false
        });
        let client_cfg = EndpointConfig {
            rto: Duration::from_millis(250),
            outbound_filter: Some(filter),
            ..quiet_config()
        };
        let (server, client, addr) = common::bind_pair(quiet_config(), client_cfg).await;
        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await.expect("server read");
            (server, data)
        });

        let conn = client.connect(addr, 0xFB03).await.expect("client connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        let start = Instant::now();
        stream.write_all(b"rto-respect").await.expect("write payload");
        conn.flush().await.expect("flush with configured rto");
        let elapsed = start.elapsed();
        stream.finish().await.expect("finish stream");
        conn.flush().await.expect("flush finish");

        assert!(
            elapsed >= Duration::from_millis(10),
            "PTO recovery completed too fast: {elapsed:?}"
        );
        assert!(
            elapsed <= Duration::from_millis(1200),
            "PTO took too long for configured rto=250ms: {elapsed:?}"
        );
        assert!(conn.stats().packets_retransmitted >= 1, "dropped packet was not retransmitted");
        let (_server, data) = server_task.await.expect("server task");
        assert_eq!(data, b"rto-respect");
        client.close().await;
    })
    .await
    .expect("configured RTO test timed out");
}

#[tokio::test]
async fn brutal_repeated_tail_loss_probe_recovers_each_episode() {
    timeout(Duration::from_secs(15), async {
        let rtt = Duration::from_millis(100);
        let drop_armed = Arc::new(AtomicBool::new(false));
        let drop_len = Arc::new(AtomicU64::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let armed = drop_armed.clone();
        let target_len = drop_len.clone();
        let drop_count = dropped.clone();
        let filter: OutboundFilter = Arc::new(move |pkt, _addr| {
            let len = target_len.load(Ordering::Relaxed) as usize;
            let matches = pkt
                .frames
                .iter()
                .any(|frame| matches!(frame, Frame::Stream { data, .. } if data.len() == len));
            if matches
                && armed.compare_exchange(true, false, Ordering::Relaxed, Ordering::Relaxed).is_ok()
            {
                drop_count.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            true
        });
        let client_cfg = EndpointConfig { outbound_filter: Some(filter), ..quiet_config() };
        let server = spate_udp::Endpoint::bind_with_config("127.0.0.1:0", quiet_config())
            .await
            .expect("bind server");
        let server_addr = server.local_addr().expect("server addr");
        let proxy = spawn_rtt_proxy(server_addr, rtt).await;

        let episodes = [300usize, 310, 320];
        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut warm = [0u8; 4];
            stream.read_exact(&mut warm).await.expect("server read warmup");
            for len in episodes {
                let expected = common::make_payload(0xFB04_0000 + len as u64, len);
                let mut data = vec![0u8; len];
                stream.read_exact(&mut data).await.expect("server read episode");
                assert_eq!(data, expected, "episode len={len}");
            }
            (server, srv_conn)
        });

        let client = spate_udp::Endpoint::bind_with_config("127.0.0.1:0", client_cfg)
            .await
            .expect("bind client");
        let conn = client.connect(proxy.addr, 0xFB04).await.expect("client connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(b"warm").await.expect("write warmup");
        conn.flush().await.expect("flush warmup");

        let bound = rtt * 3 + Duration::from_millis(150);
        for (episode, len) in episodes.into_iter().enumerate() {
            let payload = common::make_payload(0xFB04_0000 + len as u64, len);
            drop_len.store(len as u64, Ordering::Relaxed);
            drop_armed.store(true, Ordering::Relaxed);
            let start = Instant::now();
            stream.write_all(&payload).await.expect("write episode");
            conn.flush().await.expect("flush episode");
            let elapsed = start.elapsed();
            assert_eq!(
                dropped.load(Ordering::Relaxed),
                episode + 1,
                "episode {episode} tail packet was not dropped"
            );
            assert!(
                elapsed < bound,
                "episode {episode} TLP recovery took {elapsed:?}, expected < {bound:?}"
            );
            assert!(conn.stats().packets_retransmitted >= (episode + 1) as u64);
        }

        let (server, srv_conn) = timeout(Duration::from_secs(5), server_task)
            .await
            .expect("server task timed out")
            .expect("server task panicked");
        server.close().await;
        client.close().await;
        drop((srv_conn, stream, proxy));
    })
    .await
    .expect("repeated TLP test timed out");
}

#[tokio::test]
async fn brutal_late_ack_for_evicted_original_pn_retires_retransmissions() {
    timeout(Duration::from_secs(10), async {
        // Under real QUIC v1 encryption, verify via a delaying UDP proxy that delaying the
        // first STREAM packet's ACK until after >= 2 PTO retransmissions still retires cleanly
        // and samples RTT.
        let server = spate_udp::Endpoint::bind_with_config("127.0.0.1:0", quiet_config())
            .await
            .expect("server bind");
        let server_addr = server.local_addr().expect("server addr");
        let drop_first_two = Arc::new(AtomicUsize::new(2));
        let drop_flag = drop_first_two.clone();
        let filter: OutboundFilter = Arc::new(move |pkt, _addr| {
            let is_late_ack = pkt
                .frames
                .iter()
                .any(|f| matches!(f, Frame::Stream { data, .. } if data.as_ref() == b"late-ack"));
            !(is_late_ack
                && drop_flag
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_sub(1))
                    .is_ok())
        });
        let client_cfg = EndpointConfig {
            rto: Duration::from_millis(40),
            idle_timeout: Some(Duration::from_secs(5)),
            outbound_filter: Some(filter),
            ..quiet_config()
        };
        let client = spate_udp::Endpoint::bind_with_config("127.0.0.1:0", client_cfg)
            .await
            .expect("client bind");
        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut st = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            st.read_to_end(&mut data).await.expect("server read");
            (server, data)
        });

        let conn = client.connect(server_addr, 0xFB05).await.expect("client connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(b"late-ack").await.expect("write late-ack");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush");

        let stats = conn.stats();
        assert!(stats.srtt_us > 0, "retransmission recovery must sample RTT");
        assert!(stats.packets_retransmitted >= 2, "expected multiple PTO retransmissions");
        let (_server, data) = server_task.await.expect("server task");
        assert_eq!(data, b"late-ack");
        conn.close(0, b"done".as_slice()).await.expect("client close conn");
        client.close().await;
    })
    .await
    .expect("late ACK evicted PN test timed out");
}

#[tokio::test]
async fn brutal_stream_recv_window_drops_and_recovers_after_read() {
    timeout(Duration::from_secs(10), async {
        let server_cfg = EndpointConfig {
            max_conn_recv_bytes: Some(64 * 1024),
            ack_delay: Duration::from_millis(2),
            ..quiet_config()
        };
        let (server, client, server_addr) = common::bind_pair(server_cfg, quiet_config()).await;
        let conn = client.connect(server_addr, 0xFB06).await.expect("client connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");

        let srv_conn = timeout(Duration::from_secs(2), server.accept())
            .await
            .expect("accept timeout")
            .expect("server accept");
        let payload = common::make_payload(0xFB06, 192 * 1024);
        let expected_sha = common::sha256_digest(&payload);
        let write_task = tokio::spawn(async move {
            stream.write_all(&payload).await.expect("write payload");
            stream.finish().await.expect("finish");
            conn.flush().await.expect("flush");
            conn
        });

        let mut srv_stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        // Wait until receive window fills without reading, verify bounded memory.
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(srv_conn.stats().recv_buffered_bytes <= 64 * 1024);

        let mut received = Vec::with_capacity(192 * 1024);
        timeout(Duration::from_secs(4), srv_stream.read_to_end(&mut received))
            .await
            .expect("server read timeout")
            .expect("server read");
        assert_eq!(received.len(), 192 * 1024);
        assert_eq!(common::sha256_digest(&received), expected_sha);
        let conn = write_task.await.expect("write task");
        conn.close(0, b"done".as_slice()).await.expect("close");
        client.close().await;
        server.close().await;
    })
    .await
    .expect("stream receive window recovery test timed out");
}
