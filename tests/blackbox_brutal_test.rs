//! 黑盒暴力测试：针对近期可靠性、PMTU、RTO/TLP、乱序配额与延迟 ACK 改动，
//! 仅通过公开 API 与真实 UDP 数据报验证外部可观察行为。

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use spate_udp::{EndpointConfig, Frame, OutboundFilter, Packet, PacketHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::time::timeout;

use common::rtt_proxy::spawn_rtt_proxy;

fn quiet_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

fn encode_packet(packet: &Packet) -> Vec<u8> {
    let mut buf = BytesMut::new();
    packet.encode(&mut buf).expect("encode packet");
    buf.to_vec()
}

async fn send_raw_ack(raw: &UdpSocket, peer: std::net::SocketAddr, cid: u64, pn: u64, acked: u64) {
    let ack = Packet {
        header: PacketHeader { cid, pn },
        frames: vec![Frame::Ack { largest_acked: acked, acked_pns: vec![acked] }],
    };
    raw.send_to(&encode_packet(&ack), peer).await.expect("send raw ack");
}

#[tokio::test]
async fn brutal_pmtu_probe_blackholed_falls_back_and_transfers() {
    timeout(Duration::from_secs(25), async {
        let dropped_large = Arc::new(AtomicUsize::new(0));
        let max_allowed_frame = Arc::new(AtomicUsize::new(0));
        let drop_counter = dropped_large.clone();
        let max_frame = max_allowed_frame.clone();
        let filter: OutboundFilter = Arc::new(move |pkt, _addr| {
            let large = pkt
                .frames
                .iter()
                .any(|frame| matches!(frame, Frame::Stream { data, .. } if data.len() > 1337));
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
        let mut stream = conn.open_stream(1).await.expect("open stream");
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
        assert!(conn.stats().packets_retransmitted > 0, "probe loss should be retransmitted");
        client.close().await;
    })
    .await
    .expect("PMTU blackhole fallback test timed out");
}

#[tokio::test]
async fn brutal_max_inflight_bytes_one_and_exact_chunk_transfers_correctly() {
    timeout(Duration::from_secs(20), async {
        for max_inflight_bytes in [1usize, 256] {
            let cfg = EndpointConfig { max_chunk_size: 256, max_inflight_bytes, ..quiet_config() };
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
            let mut stream = conn.open_stream(1).await.expect("open stream");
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
        let mut stream = conn.open_stream(1).await.expect("open stream");
        let start = Instant::now();
        stream.write_all(b"rto-respect").await.expect("write payload");
        conn.flush().await.expect("flush with configured rto");
        let elapsed = start.elapsed();
        stream.finish().await.expect("finish stream");
        conn.flush().await.expect("flush finish");

        assert!(
            elapsed >= Duration::from_millis(180),
            "initial PTO fired too early for configured rto=250ms: {elapsed:?}"
        );
        assert!(
            elapsed <= Duration::from_millis(1200),
            "initial PTO took too long for configured rto=250ms: {elapsed:?}"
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
        let mut stream = conn.open_stream(1).await.expect("open stream");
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
        let raw_server = UdpSocket::bind("127.0.0.1:0").await.expect("raw server bind");
        let server_addr = raw_server.local_addr().expect("raw server addr");
        let client_cfg = EndpointConfig {
            rto: Duration::from_millis(40),
            idle_timeout: Some(Duration::from_secs(5)),
            ..quiet_config()
        };
        let client = spate_udp::Endpoint::bind_with_config("127.0.0.1:0", client_cfg)
            .await
            .expect("client bind");
        let conn = client.connect(server_addr, 0xFB05).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"late-ack").await.expect("write late-ack");

        let flush_task = tokio::spawn({
            let conn = conn.clone();
            async move { conn.flush().await }
        });

        let mut buf = vec![0u8; 65536];
        let mut client_addr = None;
        let mut stream_pns = Vec::new();
        let mut raw_pn = 1000u64;
        let deadline = Instant::now() + Duration::from_secs(3);
        while stream_pns.len() < 3 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let (n, src) = timeout(remaining, raw_server.recv_from(&mut buf))
                .await
                .expect("timed out waiting for retransmissions")
                .expect("raw recv");
            let addr = *client_addr.get_or_insert(src);
            let pkt = Packet::decode(&buf[..n]).expect("decode client packet");
            if pkt.frames.iter().any(|frame| {
                matches!(frame, Frame::Stream { stream_id: 1, data, .. } if data.as_ref() == b"late-ack")
            }) {
                stream_pns.push(pkt.header.pn);
            } else {
                raw_pn += 1;
                send_raw_ack(&raw_server, addr, 0xFB05, raw_pn, pkt.header.pn).await;
            }
        }
        assert!(stream_pns.windows(2).all(|pair| pair[0] < pair[1]), "retries must use new PNs");
        let original_pn = stream_pns[0];
        let client_addr = client_addr.expect("client address captured");

        let ack = Packet {
            header: PacketHeader { cid: 0xFB05, pn: 1 },
            frames: vec![Frame::Ack {
                largest_acked: original_pn,
                acked_pns: vec![original_pn],
            }],
        };
        raw_server
            .send_to(&encode_packet(&ack), client_addr)
            .await
            .expect("send late ack");

        timeout(Duration::from_secs(1), flush_task)
            .await
            .expect("flush did not complete after late ACK for evicted PN")
            .expect("flush task panicked")
            .expect("flush failed");
        let stats = conn.stats();
        assert!(stats.srtt_us > 0, "late ACK for evicted PN must sample RTT");
        assert!(stats.packets_retransmitted >= 2, "expected multiple PTO retransmissions");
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
            max_stream_recv_bytes: 16,
            ack_delay: Duration::from_millis(2),
            ..quiet_config()
        };
        let server =
            spate_udp::Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind");
        let server_addr = server.local_addr().expect("server addr");
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
        let cid = 0xFB06_u64;
        let mut raw_pn = 100u64;

        let send_stream = |pn: u64, offset: u64, data: &'static [u8]| {
            let pkt = Packet {
                header: PacketHeader { cid, pn },
                frames: vec![Frame::Stream {
                    stream_id: 1,
                    offset,
                    data: Bytes::from_static(data),
                }],
            };
            encode_packet(&pkt)
        };

        raw.send_to(&send_stream(1, 8, b"ABCDEFGH"), server_addr)
            .await
            .expect("send in-window ooo chunk");
        let srv_conn = timeout(Duration::from_secs(1), server.accept())
            .await
            .expect("accept timeout")
            .expect("server accept");
        let mut srv_stream = timeout(Duration::from_secs(1), srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        raw_wait_for_ack(&raw, server_addr, cid, &mut raw_pn, 1).await;

        raw.send_to(&send_stream(2, 16, b"QRSTUVWXYZabcdef"), server_addr)
            .await
            .expect("send over-window chunk");
        let mut buf = vec![0u8; 65536];
        let over_window = timeout(Duration::from_millis(150), async {
            loop {
                let (n, _) = raw.recv_from(&mut buf).await.expect("raw recv");
                let pkt = Packet::decode(&buf[..n]).expect("decode server packet");
                if pkt.frames.iter().any(|frame| {
                    matches!(
                        frame,
                        Frame::Ack { largest_acked, acked_pns }
                            if *largest_acked >= 2 || acked_pns.contains(&2)
                    )
                }) {
                    panic!("over-window frame must not be acknowledged");
                }
                if pkt.frames.iter().any(Frame::is_ack_eliciting) {
                    raw_pn += 1;
                    send_raw_ack(&raw, server_addr, cid, raw_pn, pkt.header.pn).await;
                }
            }
        })
        .await;
        assert!(over_window.is_err(), "over-window frame must be dropped without ACK");

        raw.send_to(&send_stream(3, 0, b"01234567"), server_addr)
            .await
            .expect("send gap-filling chunk");
        raw_wait_for_ack(&raw, server_addr, cid, &mut raw_pn, 3).await;

        let mut head = [0u8; 8];
        timeout(Duration::from_secs(1), srv_stream.read_exact(&mut head))
            .await
            .expect("read head timeout")
            .expect("read head");
        assert_eq!(&head, b"01234567");

        timeout(Duration::from_secs(1), async {
            loop {
                let (n, _) = raw.recv_from(&mut buf).await.expect("raw recv update");
                let pkt = Packet::decode(&buf[..n]).expect("decode update");
                let updated = pkt.frames.iter().any(|frame| {
                    matches!(
                        frame,
                        Frame::MaxStreamData { stream_id: 1, max_offset } if *max_offset >= 24
                    )
                });
                if pkt.frames.iter().any(Frame::is_ack_eliciting) {
                    raw_pn += 1;
                    send_raw_ack(&raw, server_addr, cid, raw_pn, pkt.header.pn).await;
                }
                if updated {
                    break;
                }
            }
        })
        .await
        .expect("timed out waiting for stream window update");

        raw.send_to(&send_stream(4, 16, b"QRSTUVWX"), server_addr)
            .await
            .expect("send tail chunk after window update");
        raw_wait_for_ack(&raw, server_addr, cid, &mut raw_pn, 4).await;
        let fin = Packet {
            header: PacketHeader { cid, pn: 5 },
            frames: vec![Frame::Stream { stream_id: 1, offset: 24, data: Bytes::new() }],
        };
        raw.send_to(&encode_packet(&fin), server_addr).await.expect("send fin");
        raw_wait_for_ack(&raw, server_addr, cid, &mut raw_pn, 5).await;

        let mut tail = Vec::new();
        timeout(Duration::from_secs(2), srv_stream.read_to_end(&mut tail))
            .await
            .expect("server read timeout")
            .expect("server read");
        assert_eq!(tail, b"ABCDEFGHQRSTUVWX");
        server.close().await;
    })
    .await
    .expect("stream receive window recovery test timed out");
}

async fn raw_wait_for_ack(
    raw: &UdpSocket,
    server_addr: std::net::SocketAddr,
    cid: u64,
    raw_pn: &mut u64,
    target: u64,
) {
    let mut buf = vec![0u8; 65536];
    timeout(Duration::from_secs(1), async {
        loop {
            let (n, _) = raw.recv_from(&mut buf).await.expect("raw recv");
            let pkt = Packet::decode(&buf[..n]).expect("decode server packet");
            let acked = pkt.frames.iter().any(|frame| {
                matches!(
                    frame,
                    Frame::Ack { largest_acked, acked_pns }
                        if *largest_acked >= target || acked_pns.contains(&target)
                )
            });
            if pkt.frames.iter().any(Frame::is_ack_eliciting) {
                *raw_pn += 1;
                send_raw_ack(raw, server_addr, cid, *raw_pn, pkt.header.pn).await;
            }
            if acked {
                break;
            }
        }
    })
    .await
    .expect("timed out waiting for ACK");
}
