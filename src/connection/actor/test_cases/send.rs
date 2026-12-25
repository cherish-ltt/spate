use super::*;
use crate::connection::pmtu::{PMTU_MAX_CANDIDATE, PMTU_MAX_PROBE_ATTEMPTS, PMTU_WARMUP_ACKS};
use crate::connection::reliability::frames_wire_len;

#[tokio::test]
async fn actor_pmtu_and_fast_retransmission_paths() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let t0 = Instant::now();
    assert_eq!(h.actor.pmtu.next_target(), None);
    h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
    assert_eq!(h.actor.pmtu.next_target(), Some(4096));
    h.actor.pmtu.probe = Some((99, 4096));
    assert_eq!(h.actor.pmtu.next_target(), None);
    h.actor.pmtu.probe = None;
    h.actor.pmtu.chunk_size = 4096;
    assert_eq!(h.actor.pmtu.next_target(), Some(PMTU_MAX_CANDIDATE));

    h.actor.pmtu.probe = Some((1, 1));
    h.actor.pmtu.attempts = 3;
    h.actor.pmtu.reset(4096);
    assert_eq!(h.actor.pmtu.chunk_size, 4096);
    assert_eq!(h.actor.pmtu.probe, None);
    assert_eq!(h.actor.pmtu.attempts, 0);
    assert!(!h.actor.pmtu.done);
    h.actor.config.max_chunk_size = PMTU_MAX_CANDIDATE;
    h.actor.pmtu.reset(h.actor.config.max_chunk_size);
    assert!(h.actor.pmtu.done);
    assert_eq!(h.actor.pmtu.next_target(), None);

    h.actor.config.max_chunk_size = 1337;
    h.actor.pmtu.reset(h.actor.config.max_chunk_size);
    h.actor.pmtu.probe = Some((50, 4096));
    let mut eofs = Vec::new();
    let peer_addr = h.actor.peer_addr;
    let ack_pkt = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Ack { largest_acked: 50, acked_pns: vec![50] }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
    assert_eq!(h.actor.pmtu.chunk_size, 4096);
    assert_eq!(h.actor.pmtu.probe, None);
    assert!(!h.actor.pmtu.done);

    h.actor.pmtu.probe = Some((51, PMTU_MAX_CANDIDATE));
    let ack_pkt = Packet {
        header: PacketHeader { cid: 7, pn: 2 },
        frames: vec![Frame::Ack { largest_acked: 51, acked_pns: vec![] }],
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
        frames: vec![Frame::Ack { largest_acked: 5, acked_pns: vec![4] }],
    };
    let mut eofs = Vec::new();
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
    assert_eq!(h.actor.metrics.snapshot().packets_retransmitted, 2);
    let _ = recv_packet(&h.peer).await;
    let _ = recv_packet(&h.peer).await;
}

#[tokio::test]
async fn actor_pmtu_separates_probe_from_normal_frames_and_backs_off() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
    for _ in 0..3 {
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'x'; 1024]),
        });
    }
    let (frame, armed_probe, is_fin) =
        expect_stream_frame(h.actor.next_stream_frame(1, h.actor.pmtu.next_target()));
    assert!(!is_fin);
    assert!(armed_probe.is_none());
    assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 1337));
    let (frame2, armed2, _) =
        expect_stream_frame(h.actor.next_stream_frame(1, h.actor.pmtu.next_target()));
    assert!(armed2.is_none());
    assert!(matches!(frame2, Frame::Stream { data, .. } if data.len() == 1337));
    let (frame3, armed3, _) =
        expect_stream_frame(h.actor.next_stream_frame(1, h.actor.pmtu.next_target()));
    assert!(armed3.is_none());
    assert!(matches!(frame3, Frame::Stream { data, .. } if data.len() == 398));

    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'p'; 4096]),
    });
    let (probe_frame, armed_probe, _) =
        expect_stream_frame(h.actor.next_stream_frame(1, h.actor.pmtu.next_target()));
    assert_eq!(armed_probe, Some(4096));
    assert!(matches!(probe_frame, Frame::Stream { data, .. } if data.len() == 4096));

    let mut pmtu = PmtuState::new(1337);
    pmtu.acked_packets = PMTU_WARMUP_ACKS;
    assert_eq!(pmtu.next_target(), Some(4096));
    pmtu.probe = Some((1, 4096));
    pmtu.attempts = 1;
    pmtu.on_probe_loss(0, false);
    assert_eq!(pmtu.next_probe_at, PMTU_WARMUP_ACKS + (PMTU_WARMUP_ACKS << 1));
    assert_eq!(pmtu.next_target(), None);
    pmtu.acked_packets = pmtu.next_probe_at;
    assert_eq!(pmtu.next_target(), Some(4096));
    pmtu.probe = Some((2, 4096));
    pmtu.attempts = PMTU_MAX_PROBE_ATTEMPTS;
    pmtu.on_probe_loss(0, false);
    assert!(pmtu.done);
    assert_eq!(pmtu.next_target(), None);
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

    // Small write coalesces to the PMTU probe target and arms a probe.
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'p'; 100]),
    });
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'p'; 3996]),
    });
    h.actor.drain_ready_streams(now, 64).await;
    assert!(h.actor.pmtu.probe.is_some());
    assert_eq!(h.actor.pmtu.attempts, 1);
    let _ = recv_packet(&h.peer).await;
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
    h.actor.pmtu.attempts = PMTU_MAX_PROBE_ATTEMPTS;
    h.actor.pmtu.probe = Some((77, 4096));
    let retx = Packet {
        header: PacketHeader { cid: 7, pn: 50 },
        frames: vec![
            Frame::Stream { stream_id: 1, offset: 10, data: Bytes::from_static(b"abcdefghij") },
            Frame::Ack { largest_acked: 0, acked_pns: vec![] },
        ],
    };
    h.actor.reliability.insert_inflight(
        50,
        now,
        frames_wire_len(&retx.frames),
        retx.frames.clone(),
    );
    h.actor.send_retransmission(retx, now).await;
    assert!(h.actor.pmtu.done);
    assert_eq!(h.actor.pmtu.probe, None);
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
    let _ = recv_packet(&h.peer).await;
    let _ = recv_packet(&h.peer).await;
}
