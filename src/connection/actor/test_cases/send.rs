use super::*;
use crate::connection::pmtu::{
    PMTU_INTERNET_IPV4_CANDIDATE, PMTU_INTERNET_IPV6_CANDIDATE, PMTU_MAX_CANDIDATE,
    PMTU_MAX_PROBE_ATTEMPTS, PMTU_WARMUP_ACKS,
};
use crate::connection::reliability::frames_wire_len;

#[tokio::test]
async fn actor_pmtu_and_fast_retransmission_paths() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let t0 = Instant::now();
    assert_eq!(h.actor.pmtu.next_target(0, false), None);
    h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
    assert_eq!(h.actor.pmtu.next_target(0, false), Some(PMTU_INTERNET_IPV4_CANDIDATE));
    // Standard 1500B Internet candidate (<= 1437B) is allowed on non-congested lossy WAN links.
    assert_eq!(h.actor.pmtu.next_target(100, false), Some(PMTU_INTERNET_IPV4_CANDIDATE));
    assert_eq!(h.actor.pmtu.next_target(0, true), None);
    h.actor.pmtu.probe = Some((99, PMTU_INTERNET_IPV4_CANDIDATE, t0));
    assert_eq!(h.actor.pmtu.next_target(0, false), None);
    h.actor.pmtu.probe = None;
    h.actor.pmtu.chunk_size = PMTU_INTERNET_IPV4_CANDIDATE;
    assert_eq!(h.actor.pmtu.next_target(0, false), Some(4096));
    // Jumbo candidates (> 1437B) still require loss-free paths.
    assert_eq!(h.actor.pmtu.next_target(100, false), None);
    h.actor.pmtu.chunk_size = 4096;
    assert_eq!(h.actor.pmtu.next_target(0, false), Some(PMTU_MAX_CANDIDATE));

    h.actor.pmtu.probe = Some((1, 1, t0));
    h.actor.pmtu.attempts = 3;
    h.actor.pmtu.reset(4096);
    assert_eq!(h.actor.pmtu.chunk_size, 4096);
    assert_eq!(h.actor.pmtu.probe, None);
    assert_eq!(h.actor.pmtu.attempts, 0);
    assert!(!h.actor.pmtu.done);
    h.actor.config.max_chunk_size = PMTU_MAX_CANDIDATE;
    h.actor.pmtu.reset(h.actor.config.max_chunk_size);
    assert!(h.actor.pmtu.done);
    assert_eq!(h.actor.pmtu.next_target(0, false), None);

    h.actor.config.max_chunk_size = 1337;
    h.actor.pmtu.reset(h.actor.config.max_chunk_size);
    h.actor.pmtu.probe = Some((50, 4096, t0));
    let mut eofs = Vec::new();
    let peer_addr = h.actor.peer_addr;
    let ack_pkt = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::ack_from_pns(50, 0, &[50])],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
    assert_eq!(h.actor.pmtu.chunk_size, 4096);
    assert_eq!(h.actor.pmtu.probe, None);
    assert!(!h.actor.pmtu.done);

    h.actor.pmtu.probe = Some((51, PMTU_MAX_CANDIDATE, t0));
    let ack_pkt = Packet {
        header: PacketHeader { cid: 7, pn: 2 },
        frames: vec![Frame::ack_from_pns(51, 0, &[])],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
    assert_eq!(h.actor.pmtu.chunk_size, PMTU_MAX_CANDIDATE);
    assert_eq!(h.actor.metrics.snapshot().pmtu_chunk_size, PMTU_MAX_CANDIDATE);
    assert!(h.actor.pmtu.done);

    // Ack processing triggers fast retransmission of skipped packets.
    let mut h = make_actor(EndpointConfig::default()).await;
    for i in 0..5 {
        let pn = h.actor.reliability.alloc_pn();
        h.actor.reliability.on_packet_sent(
            pn,
            t0,
            vec![Frame::Stream {
                stream_id: 1,
                offset: i * 10,
                data: Bytes::from_static(b"0123456789"),
            }],
        );
    }
    let peer_addr = h.actor.peer_addr;
    let ack_pkt = Packet {
        header: PacketHeader { cid: 7, pn: 99 },
        frames: vec![Frame::ack_from_pns(5, 0, &[4])],
    };
    let mut eofs = Vec::new();
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
    assert_eq!(h.actor.metrics.snapshot().packets_retransmitted, 2);
    let _ = recv_packet(&h.peer).await;
    let _ = recv_packet(&h.peer).await;
}

#[tokio::test]
async fn actor_pmtu_separates_probe_from_normal_frames_and_backs_off() {
    let t0 = Instant::now();
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
    for _ in 0..3 {
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'x'; 1024]),
        });
    }
    // Business Stream frames always stay within chunk_size (never probe oversized Stream frames).
    let (frame, is_fin) = expect_stream_frame(h.actor.next_stream_frame(1));
    assert!(!is_fin);
    assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 1337));
    let (frame2, _) = expect_stream_frame(h.actor.next_stream_frame(1));
    assert!(matches!(frame2, Frame::Stream { data, .. } if data.len() == 1337));
    let (frame3, _) = expect_stream_frame(h.actor.next_stream_frame(1));
    assert!(matches!(frame3, Frame::Stream { data, .. } if data.len() == 398));

    // 1500B IPv4 path: confirms 1437B, then 4096B loses twice and converges cleanly at 1437B.
    let mut pmtu = PmtuState::new(1337);
    pmtu.acked_packets = PMTU_WARMUP_ACKS;
    assert_eq!(pmtu.next_target(128, false), Some(PMTU_INTERNET_IPV4_CANDIDATE));
    pmtu.record_probe_sent(1, PMTU_INTERNET_IPV4_CANDIDATE, t0);
    pmtu.on_ack(1, true, 1, (t0, Duration::from_millis(100), Some(3)));
    assert_eq!(pmtu.chunk_size, PMTU_INTERNET_IPV4_CANDIDATE);
    assert!(!pmtu.done);
    assert_eq!(pmtu.next_target(0, false), Some(4096));
    pmtu.record_probe_sent(2, 4096, t0);
    pmtu.on_probe_loss();
    assert_eq!(pmtu.next_probe_at, pmtu.acked_packets + (PMTU_WARMUP_ACKS << 1));
    assert_eq!(pmtu.next_target(0, false), None);
    pmtu.acked_packets = pmtu.next_probe_at;
    assert_eq!(pmtu.next_target(0, false), Some(4096));
    pmtu.record_probe_sent(3, 4096, t0);
    assert_eq!(pmtu.attempts, PMTU_MAX_PROBE_ATTEMPTS);
    pmtu.on_probe_loss();
    assert!(pmtu.done);
    assert_eq!(pmtu.chunk_size, PMTU_INTERNET_IPV4_CANDIDATE);
    assert_eq!(pmtu.next_target(0, false), None);

    // EMSGSIZE on 4096 after confirming 1437 immediately stops probing and retains 1437B.
    let mut pmtu2 = PmtuState::new(1337);
    pmtu2.acked_packets = PMTU_WARMUP_ACKS;
    pmtu2.record_probe_sent(1, PMTU_INTERNET_IPV4_CANDIDATE, t0);
    pmtu2.on_ack(1, true, 1, (t0, Duration::from_millis(100), Some(3)));
    assert_eq!(pmtu2.chunk_size, PMTU_INTERNET_IPV4_CANDIDATE);
    pmtu2.on_emsgsize(4096);
    assert!(pmtu2.done);
    assert_eq!(pmtu2.chunk_size, PMTU_INTERNET_IPV4_CANDIDATE);
    assert_eq!(pmtu2.probe, None);
    assert_eq!(pmtu2.next_target(0, false), None);

    // IPv6 1500B / tunnel path: EMSGSIZE on 1437B falls back to 1417B, confirms 1417B, and stops.
    let mut pmtu3 = PmtuState::new(1337);
    pmtu3.acked_packets = PMTU_WARMUP_ACKS;
    assert_eq!(pmtu3.next_target(64, false), Some(PMTU_INTERNET_IPV4_CANDIDATE));
    pmtu3.on_emsgsize(PMTU_INTERNET_IPV4_CANDIDATE);
    assert!(!pmtu3.done);
    assert_eq!(pmtu3.next_target(64, false), Some(PMTU_INTERNET_IPV6_CANDIDATE));
    pmtu3.record_probe_sent(2, PMTU_INTERNET_IPV6_CANDIDATE, t0);
    pmtu3.on_ack(2, true, 1, (t0, Duration::from_millis(100), Some(3)));
    assert_eq!(pmtu3.chunk_size, PMTU_INTERNET_IPV6_CANDIDATE);
    assert!(pmtu3.done);
    assert_eq!(pmtu3.next_target(0, false), None);

    // Reordered path (`pkt_thresh = None`) must not prematurely expire an in-flight probe on
    // packet distance before `probe_timeout` elapses, allowing a delayed ACK to confirm 1437B.
    let mut pmtu_reo = PmtuState::new(1337);
    pmtu_reo.acked_packets = PMTU_WARMUP_ACKS;
    pmtu_reo.record_probe_sent(10, PMTU_INTERNET_IPV4_CANDIDATE, t0);
    pmtu_reo.on_ack(
        25,
        false,
        5,
        (t0 + Duration::from_millis(20), Duration::from_millis(100), None),
    );
    assert!(pmtu_reo.probe.is_some(), "reordered ACK before probe_timeout must not drop probe");
    pmtu_reo.on_ack(
        26,
        true,
        1,
        (t0 + Duration::from_millis(30), Duration::from_millis(100), None),
    );
    assert_eq!(pmtu_reo.chunk_size, PMTU_INTERNET_IPV4_CANDIDATE);

    // PPPoE/VPN path (< 1480B): both 1437B and 1417B fail -> stays safely at 1337B with bounded probes.
    let mut pmtu4 = PmtuState::new(1337);
    pmtu4.acked_packets = PMTU_WARMUP_ACKS;
    pmtu4.on_emsgsize(PMTU_INTERNET_IPV4_CANDIDATE);
    assert_eq!(pmtu4.next_target(0, false), Some(PMTU_INTERNET_IPV6_CANDIDATE));
    pmtu4.on_emsgsize(PMTU_INTERNET_IPV6_CANDIDATE);
    assert!(pmtu4.done);
    assert_eq!(pmtu4.chunk_size, 1337);
    assert_eq!(pmtu4.next_target(0, false), None);
}

#[tokio::test]
async fn actor_stats_track_wire_bytes_and_minimum_rtt() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let actor = &mut h.actor;
    let mut now = Instant::now();
    for (rtt_us, expected_min) in [(1500, 1500), (800, 800), (2200, 800)] {
        let pn = actor.reliability.alloc_pn();
        let frame = Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"x") };
        actor.reliability.on_packet_sent(pn, now, vec![frame]);
        actor.sync_reliability_metrics();
        assert_eq!(actor.metrics.snapshot().inflight_bytes, 16 + 19 + 1);

        now += Duration::from_micros(rtt_us);
        actor.reliability.on_ack_received(actor.cid, pn, &[], now);
        actor.sync_reliability_metrics();
        let stats = actor.metrics.snapshot();
        assert_eq!(stats.inflight_bytes, 0);
        assert_eq!(stats.min_rtt_us, expected_min);
    }
}

#[tokio::test]
async fn actor_can_send_more_respects_max_inflight_bytes() {
    let mut h =
        make_actor(EndpointConfig { max_inflight_bytes: Some(36), ..EndpointConfig::default() })
            .await;
    assert!(h.actor.can_send_more());
    let pn = h.actor.reliability.alloc_pn();
    h.actor.reliability.on_packet_sent(
        pn,
        Instant::now(),
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"x") }],
    );
    // 16B header + 19B stream header + 1B payload = 36B == max_inflight_bytes.
    assert!(!h.actor.can_send_more());
    let _ = h.actor.reliability.on_ack_received(1, pn, &[], Instant::now());
    assert!(h.actor.can_send_more());
}

#[tokio::test]
async fn actor_coalesce_and_send_stream_cmd_paths() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let now = Instant::now();
    let _s = h.actor.add_stream(1);

    let mut q = VecDeque::from([
        Bytes::from_static(b"abcd"),
        Bytes::from_static(b"efgh"),
        Bytes::from_static(b"ijklmnop"),
    ]);
    let mut merge_slab = BytesMut::new();
    assert_eq!(&ConnectionActor::pop_stream_chunk(&mut q, &mut merge_slab, 6)[..], b"abcdef");
    assert_eq!(q.len(), 2);
    assert_eq!(&ConnectionActor::pop_stream_chunk(&mut q, &mut merge_slab, 10)[..], b"ghijklmnop");
    assert!(q.is_empty());

    let mut q2 = VecDeque::from([Bytes::from_static(b"abcdef")]);
    assert_eq!(&ConnectionActor::pop_stream_chunk(&mut q2, &mut merge_slab, 2)[..], b"ab");
    assert_eq!(&q2[0][..], b"cdef");

    h.actor
        .enqueue_write_cmd(StreamWriteCmd::Data { stream_id: 99, data: Bytes::from_static(b"x") });
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data { stream_id: 1, data: Bytes::new() });
    h.actor.enqueue_write_cmd(StreamWriteCmd::Finish { stream_id: 99 });
    h.actor.send_one_from_stream(99, now).await;

    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from_static(b"hello"),
    });
    h.actor.drain_ready_streams(now, 64).await;
    let pkt = recv_packet(&h.peer).await;
    assert!(matches!(
        &pkt.frames[0],
        Frame::Stream { stream_id: 1, offset: 0, data, .. } if &data[..] == b"hello"
    ));
    assert_eq!(h.actor.streams.get(&1).unwrap().send_offset, 5);

    h.actor.reliability.on_ack_eliciting_received(9);
    h.actor
        .enqueue_write_cmd(StreamWriteCmd::Data { stream_id: 1, data: Bytes::from_static(b"!") });
    h.actor.drain_ready_streams(now, 64).await;
    let pkt = recv_packet(&h.peer).await;
    assert!(pkt.frames.iter().any(|f| matches!(f, Frame::Ack { .. })));

    h.actor.enqueue_write_cmd(StreamWriteCmd::Finish { stream_id: 1 });
    h.actor.drain_ready_streams(now, 64).await;
    let pkt = recv_packet(&h.peer).await;
    assert!(matches!(
        &pkt.frames[0],
        Frame::Stream { offset: 6, data, .. } if data.is_empty()
    ));
    let before = h.actor.metrics.snapshot().packets_sent;
    h.actor.enqueue_write_cmd(StreamWriteCmd::Finish { stream_id: 1 });
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from_static(b"late"),
    });
    h.actor.drain_ready_streams(now, 64).await;
    assert_eq!(h.actor.metrics.snapshot().packets_sent, before);

    // Draining bulk data after warmup emits an isolated PmtuProbe without enlarging business Stream frames.
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'p'; 4096]),
    });
    h.actor.drain_ready_streams(now, 64).await;
    assert!(h.actor.pmtu.probe.is_some());
    assert_eq!(h.actor.pmtu.attempts, 1);
    let probe_pkt = recv_packet(&h.peer).await;
    assert!(matches!(probe_pkt.frames.as_slice(), [Frame::PmtuProbe { .. }]));
    let stream_pkt = recv_packet(&h.peer).await;
    assert!(matches!(
        stream_pkt.frames.first(),
        Some(Frame::Stream { data, .. }) if data.len() == 1337
    ));
}

#[tokio::test]
async fn actor_retransmission_split_and_raw_send_paths() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let now = Instant::now();
    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"ok") }],
    };
    h.actor.send_retransmission(pkt, now).await;
    assert_eq!(h.actor.metrics.snapshot().packets_retransmitted, 1);
    assert_eq!(recv_packet(&h.peer).await.header.pn, 1);

    h.actor.pmtu.chunk_size = 4;
    h.actor.config.max_chunk_size = 4;
    let retx = Packet {
        header: PacketHeader { cid: 7, pn: 50 },
        frames: vec![
            Frame::Stream { stream_id: 1, offset: 10, data: Bytes::from_static(b"abcdefghij") },
            Frame::ack_from_pns(0, 0, &[]),
        ],
    };
    h.actor.reliability.insert_inflight(
        50,
        now,
        frames_wire_len(&retx.frames),
        retx.frames.clone(),
    );
    h.actor.send_retransmission(retx, now).await;
    assert!(!h.actor.reliability.inflight_packets.contains_key(&50));
    assert_eq!(
        h.actor.reliability.inflight_bytes(),
        h.actor.reliability.inflight_packets.values().map(|(_, b, _)| *b).sum::<usize>()
    );
    for _ in 0..4 {
        let _ = recv_packet(&h.peer).await;
    }
    assert_eq!(h.actor.metrics.snapshot().packets_retransmitted, 5);

    h.actor.config.outbound_filter = Some(Arc::new(|_, _| false));
    let before = h.actor.metrics.snapshot().packets_sent;
    h.actor
        .emit_packet(
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"x") }],
            now,
        )
        .await;
    assert_eq!(h.actor.metrics.snapshot().packets_sent, before);

    h.actor.config.outbound_filter = None;
    let huge = Packet {
        header: PacketHeader { cid: 7, pn: 3 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 0,
            data: Bytes::from(vec![0u8; u16::MAX as usize + 1]),
        }],
    };
    h.actor.send_raw_packet_with_activity(&huge, now, true).await;

    h.actor.socket.connect(h.actor.peer_addr).await.unwrap();
    h.actor.is_connected = true;
    h.actor
        .send_raw_packet_with_activity(
            &Packet { header: PacketHeader { cid: 7, pn: 4 }, frames: vec![] },
            now,
            true,
        )
        .await;
    assert_eq!(recv_packet(&h.peer).await.header.pn, 4);

    for pn in 1..=130 {
        h.actor.reliability.on_ack_eliciting_received(pn);
    }
    h.actor.flush_pending_acks(now).await;
    let ack_pkt = recv_packet(&h.peer).await;
    assert!(ack_pkt.frames[0].ack_contains(1));
    assert!(ack_pkt.frames[0].ack_contains(130));
    assert!(!h.actor.reliability.has_pending_acks());
}

#[tokio::test]
async fn actor_event_driven_ack_suppresses_ooo_storm_and_coalesces_control_frames() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let peer_addr = h.actor.peer_addr;
    let make_stream_batch = |pns_offsets: &[(u64, u64)]| -> PktBatch {
        pns_offsets
            .iter()
            .map(|&(pn, offset)| {
                let pkt = Packet {
                    header: PacketHeader { cid: 7, pn },
                    frames: vec![Frame::Stream {
                        stream_id: 1,
                        offset,
                        data: Bytes::from_static(b"0123456789"),
                    }],
                };
                InboundDatagram {
                    src_addr: peer_addr,
                    socket_idx: 0,
                    connected: false,
                    datagram: encode_pkt(&pkt),
                }
            })
            .collect()
    };

    let mut ack_timer_armed = false;
    // Initial packet opens stream 1 -> pending MaxData + MaxStreamData should coalesce with ACK
    // into a single UDP packet instead of two separate packets.
    let before = h.actor.metrics.snapshot().packets_sent;
    h.actor.handle_pkt_batch(make_stream_batch(&[(1, 0)]), &mut ack_timer_armed).await;
    assert_eq!(h.actor.metrics.snapshot().packets_sent - before, 1);
    let first_reply = recv_packet(&h.peer).await;
    assert!(first_reply.frames.iter().any(|f| matches!(f, Frame::Ack { .. })));
    assert!(first_reply.frames.iter().any(|f| matches!(f, Frame::MaxData { .. })));
    assert!(first_reply.frames.iter().any(|f| matches!(f, Frame::MaxStreamData { .. })));

    // Missing offset 10 (pn=2): arrival of pn=3 (offset 20) opens an OOO gap -> immediate ACK.
    let before = h.actor.metrics.snapshot().packets_sent;
    h.actor.handle_pkt_batch(make_stream_batch(&[(3, 20)]), &mut ack_timer_armed).await;
    assert_eq!(h.actor.metrics.snapshot().packets_sent - before, 1);
    assert!(h.actor.conn_ooo_bytes > 0);
    let gap_ack = recv_packet(&h.peer).await;
    assert!(gap_ack.frames[0].ack_contains(3));

    // Subsequent small batches while OOO gap remains open must NOT trigger per-batch ACK storm
    // until ack_batch_threshold (default 8) is reached.
    let before = h.actor.metrics.snapshot().packets_sent;
    for i in 0..7u64 {
        let pn = 4 + i;
        let off = 30 + i * 10;
        h.actor.handle_pkt_batch(make_stream_batch(&[(pn, off)]), &mut ack_timer_armed).await;
    }
    assert_eq!(
        h.actor.metrics.snapshot().packets_sent - before,
        0,
        "small batches during open OOO gap must batch until threshold instead of emitting per-batch ACKs"
    );

    // 8th packet hits ack_batch_threshold -> emits one batched ACK covering all 7+1 packets.
    h.actor.handle_pkt_batch(make_stream_batch(&[(11, 100)]), &mut ack_timer_armed).await;
    assert_eq!(h.actor.metrics.snapshot().packets_sent - before, 1);
    let batch_ack = recv_packet(&h.peer).await;
    assert!(batch_ack.frames[0].ack_contains(11));

    // Duplicate already-delivered data (offset 0..10) triggers immediate ACK to stop spurious retx.
    let before = h.actor.metrics.snapshot().packets_sent;
    h.actor.handle_pkt_batch(make_stream_batch(&[(12, 0)]), &mut ack_timer_armed).await;
    assert_eq!(h.actor.metrics.snapshot().packets_sent - before, 1);
    let dup_ack = recv_packet(&h.peer).await;
    assert!(dup_ack.frames[0].ack_contains(12));

    // Filling the hole (offset 10..20) closes OOO (prev_ooo > 0 && new_ooo == 0) -> immediate ACK.
    let before = h.actor.metrics.snapshot().packets_sent;
    h.actor.handle_pkt_batch(make_stream_batch(&[(13, 10)]), &mut ack_timer_armed).await;
    assert_eq!(h.actor.conn_ooo_bytes, 0);
    assert_eq!(h.actor.metrics.snapshot().packets_sent - before, 1);
    let close_ack = recv_packet(&h.peer).await;
    assert!(close_ack.frames[0].ack_contains(13));
}

#[tokio::test]
async fn actor_tail_only_fec_marks_only_last_packet_in_batch_as_tail() {
    let cfg = EndpointConfig {
        fec_mode: crate::FecMode::TailOnly { loss_threshold_pct: 5 },
        fast_loss_threshold: None,
        ..EndpointConfig::default()
    };
    let mut h = make_actor(cfg).await;
    let now = Instant::now();
    let _s = h.actor.add_stream(1);
    // Clear initial pending control frames so drain_ready_streams takes the batched send path.
    h.actor.pending_max_data = false;
    h.actor.pending_max_stream_data.clear();
    // Simulate non-congestive loss above 5% threshold (~25%).
    h.actor.reliability.loss_ewma = 256;
    // Queue 8 full chunks (fits in one 16-packet UDP_TX_BATCH_MAX batch, leaving queue empty).
    let chunk = h.actor.pmtu.chunk_size;
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b't'; chunk * 8]),
    });
    h.actor.drain_ready_streams(now, 64).await;
    // Previously, `queue_empty` was passed as `true` for every packet in the batch, causing
    // TailOnly to emit 4 redundant parity packets (every 2 packets). With the fix, only the
    // final packet of the batch triggers a single tail XOR parity packet covering all 8 chunks.
    assert_eq!(
        h.actor.metrics.snapshot().fec_parity_sent,
        1,
        "TailOnly must emit exactly 1 parity packet for an 8-packet batch ending in empty queue"
    );
}
