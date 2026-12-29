use bytes::Bytes;

use super::*;

impl ReliabilityState {
    fn on_ack_inner(
        &mut self,
        cid: u64,
        ack: (u64, &[u64]),
        now: Instant,
        adaptive: bool,
    ) -> (Vec<Packet>, usize) {
        let newly = match Frame::ack_from_pns(ack.0, 0, ack.1) {
            Frame::Ack { largest_acked, ack_delay_us, first_range, ranges, bitmap, truncated } => {
                let input = AckInput {
                    largest_acked,
                    ack_delay_us,
                    first_range,
                    ranges: &ranges,
                    bitmap,
                    truncated,
                };
                self.retire_ack_ranges(&input, now, adaptive, None).0
            },
            _ => 0,
        };
        (self.collect_fast_retransmissions(cid, now, adaptive), newly)
    }

    fn collect_initial_pto_probe(
        &mut self,
        cid: u64,
        now: Instant,
        timeout: Duration,
    ) -> Vec<Packet> {
        self.collect_expired_retransmissions_inner(cid, now, timeout, PtoMode::InitialProbe)
    }

    fn collect_pto_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        pto: Duration,
    ) -> Vec<Packet> {
        self.collect_expired_retransmissions_inner(cid, now, pto, PtoMode::Adaptive)
    }
}

#[test]
fn reliability_pn_monotonic_and_ack_not_tracked() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    let t0 = Instant::now();

    let pn1 = rel.alloc_pn();
    let pn2 = rel.alloc_pn();
    let pn3 = rel.alloc_pn();
    assert_eq!((pn1, pn2, pn3), (1, 2, 3));

    // ACK-only packet must not enter inflight_packets
    rel.on_packet_sent(pn1, t0, vec![Frame::ack_from_pns(0, 0, &[])]);
    assert_eq!(rel.inflight_len(), 0);

    // Packet with Stream + Ack enters inflight_packets
    rel.on_packet_sent(
        pn2,
        t0,
        vec![
            Frame::ack_from_pns(1, 0, &[1]),
            Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"payload") },
        ],
    );
    assert_eq!(rel.inflight_len(), 1);
}

#[test]
fn reliability_rto_extracts_only_stream_frames_with_fresh_pn() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    let t0 = Instant::now();
    let rto = Duration::from_millis(300);

    let pn1 = rel.alloc_pn();
    rel.on_packet_sent(
        pn1,
        t0,
        vec![
            Frame::ack_from_pns(5, 0, &[5]),
            Frame::Stream { stream_id: 7, offset: 12, data: Bytes::from_static(b"retransmit me") },
        ],
    );

    // Before RTO: no retransmissions
    assert!(rel.collect_rto_retransmissions(99, t0 + Duration::from_millis(299), rto).is_empty());
    assert_eq!(rel.inflight_len(), 1);

    // At RTO: old PN removed, new PN allocated, AckFrame stripped, cwnd halved
    let retx = rel.collect_rto_retransmissions(99, t0 + Duration::from_millis(300), rto);
    assert_eq!(retx.len(), 1);
    assert_eq!(retx[0].header.cid, 99);
    assert_eq!(retx[0].header.pn, 2);
    assert_eq!(
        retx[0].frames,
        vec![Frame::Stream {
            stream_id: 7,
            offset: 12,
            data: Bytes::from_static(b"retransmit me"),
        }]
    );
    assert!(!rel.inflight_packets.contains_key(&pn1));
    assert!(rel.inflight_packets.contains_key(&2));
    assert_eq!(rel.cwnd_bytes(), 8);
}

#[test]
fn reliability_fast_retransmit_and_epoch_cwnd_recovery() {
    let mut rel = ReliabilityState::new(1000, 100, 4000, Some(3));
    let t0 = Instant::now();

    for i in 0..5 {
        let pn = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            t0,
            vec![Frame::Stream {
                stream_id: 1,
                offset: i * 10,
                data: Bytes::from_static(b"0123456789"),
            }],
        );
    }
    assert_eq!(rel.inflight_len(), 5);
    // Each packet is 16B header + 19B stream header + 10B payload = 45B.
    assert_eq!(rel.inflight_bytes(), 5 * 45);

    // Packet 1 and 2 lost; ACK arrives for 4 and 5 -> largest_acked=5, threshold=3 -> pn<=2 lost
    let retx = rel.on_ack_received(55, 5, &[4], t0 + Duration::from_millis(10));
    assert_eq!(retx.len(), 2);
    assert_eq!(retx[0].header.pn, 6);
    assert_eq!(retx[1].header.pn, 7);
    // Multiple losses in same epoch halve cwnd_bytes only once:
    // cwnd_bytes 1000 + 2 * 45 = 1090, then halved once -> 545
    assert_eq!(rel.cwnd_bytes(), 545);
    assert_eq!(rel.inflight_bytes(), 3 * 45);
}

#[test]
fn reliability_ack_generation_non_destructive_and_hybrid_bitmap() {
    let mut rel = ReliabilityState::new(8, 2, 16, None);
    let t0 = Instant::now();
    assert!(rel.take_ack_frame(10).is_none());

    for pn in [3, 1, 2, 5] {
        rel.on_ack_eliciting_received_at(pn, t0);
    }
    assert_eq!(rel.pending_ack_count(), 4);

    let f1 = rel.take_ack_frame_at(10, t0 + Duration::from_micros(250)).unwrap();
    assert!(!rel.has_pending_acks());
    assert!(f1.ack_contains(5));
    assert!(!f1.ack_contains(4));
    assert!(f1.ack_contains(3));
    assert!(f1.ack_contains(2));
    assert!(f1.ack_contains(1));
    assert!(matches!(f1, Frame::Ack { largest_acked: 5, ack_delay_us: 250, .. }));

    // Non-destructive cross-batch re-reporting: receiving pn=6 still reports 1..=3 and 5..=6.
    rel.on_ack_eliciting_received_at(6, t0 + Duration::from_millis(1));
    let f2 = rel.take_ack_frame_at(10, t0 + Duration::from_millis(2)).unwrap();
    for expected in [1, 2, 3, 5, 6] {
        assert!(f2.ack_contains(expected), "expected pn {expected} to remain acknowledged");
    }
    assert!(!f2.ack_contains(4));
}

#[test]
fn reliability_adaptive_rto_and_ooo_detection() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    let configured = Duration::from_millis(300);
    assert_eq!(rel.effective_rto(configured), configured);

    let t0 = Instant::now();
    let pn1 = rel.alloc_pn();
    rel.on_packet_sent(
        pn1,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"a") }],
    );
    let pn2 = rel.alloc_pn();
    rel.on_packet_sent(
        pn2,
        t0 + Duration::from_millis(2),
        vec![Frame::Stream { stream_id: 1, offset: 1, data: Bytes::from_static(b"b") }],
    );

    rel.on_ack_received(1, pn1, &[], t0 + Duration::from_millis(4));
    let rto1 = rel.effective_rto(configured);
    assert!(rto1 >= Duration::from_millis(10) && rto1 < configured);

    rel.on_ack_received(1, pn2, &[], t0 + Duration::from_millis(6));
    assert!(rel.effective_rto(configured) < configured);

    // In-order vs out-of-order / gap detection
    assert!(!rel.on_ack_eliciting_received(1));
    assert!(!rel.on_ack_eliciting_received(2));
    assert!(rel.on_ack_eliciting_received(4)); // gap (skipped 3)
    assert!(rel.on_ack_eliciting_received(3)); // out-of-order fill
}

#[test]
fn reliability_redundant_ack_pto_and_timeout_branches() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    assert_eq!(rel.cwnd_bytes(), 16);
    assert!(rel.can_send());
    assert_eq!(rel.inflight_len(), 0);
    assert_eq!(rel.inflight_bytes(), 0);
    assert_eq!(rel.srtt(), None);
    assert_eq!(rel.inflight_packets.first_key_value().map(|(_, e)| e.sent_at), None);
    assert_eq!(
        rel.pto_timeout(Duration::from_millis(300), Duration::ZERO),
        Duration::from_millis(300)
    );
    assert_eq!(rel.take_ack_frame(16), None);
    assert_eq!(rel.take_ack_frame(0), None);

    for pn in 1..=6 {
        rel.on_ack_eliciting_received(pn);
    }
    let f = rel.take_ack_frame(16).unwrap();
    for pn in 1..=6 {
        assert!(f.ack_contains(pn));
    }
    assert_eq!(rel.take_ack_frame(16), None);

    for pn in [10, 135, 150, 300, 120] {
        rel.on_ack_eliciting_received(pn);
    }
    let f2 = rel.take_ack_frame(16).unwrap();
    for pn in [1, 2, 3, 4, 5, 6, 10, 120, 135, 150, 300] {
        assert!(f2.ack_contains(pn), "expected pn {pn} in non-destructive snapshot");
    }
    assert!(!f2.ack_contains(200));

    rel.srtt = Some(Duration::from_millis(100));
    rel.min_rtt = Some(Duration::from_millis(10));
    rel.latest_rtt = Some(Duration::from_millis(120));
    rel.rttvar = Duration::from_millis(10);
    assert!(rel.is_congested());
    rel.pto_backoff = 2;
    // base = 100 + 40 + 5 = 145ms; backoff=2 -> 145ms << 2 = 580ms (not clamped at 300ms).
    assert_eq!(
        rel.pto_timeout(Duration::from_millis(300), Duration::from_millis(5)),
        Duration::from_millis(580)
    );
    assert_eq!(rel.effective_rto(Duration::from_millis(300)), Duration::from_millis(145));
    rel.srtt = None;
    rel.pto_backoff = 1;
    assert_eq!(
        rel.pto_timeout(Duration::from_millis(300), Duration::from_millis(5)),
        Duration::from_millis(600)
    );
}

#[test]
fn reliability_initial_pto_probes_oldest_packet_only_until_rtt_sample() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    let t0 = Instant::now();
    for i in 0..4 {
        let pn = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: i * 4, data: Bytes::from_static(b"data") }],
        );
    }
    let probe =
        rel.collect_initial_pto_probe(7, t0 + Duration::from_millis(70), Duration::from_millis(70));
    assert_eq!(probe.len(), 1);
    assert_eq!(probe[0].header.pn, 5);
    assert_eq!(rel.inflight_len(), 4);
    assert_eq!(rel.pto_backoff, 1);

    // RFC 9002 §6.2.4: adaptive PTO emits at most 2 oldest probe packets, never bulk-retransmitting all.
    rel.srtt = Some(Duration::from_millis(100));
    rel.rttvar = Duration::from_millis(10);
    rel.pto_backoff = 0;
    let retx = rel.collect_pto_retransmissions(
        7,
        t0 + Duration::from_millis(200),
        Duration::from_millis(70),
    );
    assert_eq!(retx.len(), 2);
}

#[test]
fn reliability_pto_duplicate_tail_and_adaptive_cwnd_paths() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    let t0 = Instant::now();
    let pto = Duration::from_millis(50);
    assert!(rel.collect_pto_retransmissions(1, t0, pto).is_empty());
    assert!(rel.collect_rto_retransmissions(1, t0, pto).is_empty());

    let pn1 = rel.alloc_pn();
    rel.on_packet_sent(
        pn1,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"x") }],
    );
    rel.insert_inflight(999, t0, 27, vec![Frame::ack_from_pns(0, 0, &[])]);
    let retx = rel.collect_pto_retransmissions(2, t0 + pto, pto);
    assert_eq!(retx.len(), 1);
    assert_eq!(retx[0].header.pn, 2);
    assert_eq!(rel.pto_backoff, 1);
    assert!(!rel.inflight_packets.contains_key(&999));

    // No blind duplicate copies on subsequent PTOs: still emits 1 probe packet per expired slot.
    let retx2 = rel.collect_pto_retransmissions(2, t0 + pto * 2, pto);
    assert_eq!(retx2.len(), 1);
    assert_eq!(rel.pto_backoff, 2);

    rel.srtt = Some(Duration::from_millis(100));
    rel.min_rtt = Some(Duration::from_millis(10));
    let cwnd_before = rel.cwnd_bytes();
    let expired_pn = *rel.inflight_packets.keys().next().unwrap();
    let retx3 = rel.retransmit_pns_inner(3, &[expired_pn, 12345], t0 + pto * 3, (true, true));
    assert_eq!(retx3.len(), 1);
    assert_eq!(rel.cwnd_bytes(), cwnd_before);

    // Non-congested loss shrinks cwnd_bytes to 15/16 and NEVER pulls it upward toward max_cwnd_bytes.
    rel.srtt = Some(Duration::from_millis(10));
    rel.min_rtt = Some(Duration::from_millis(10));
    rel.recovery_end_pn = 0;
    rel.max_cwnd_bytes = 2 * 1024 * 1024;
    rel.min_cwnd_bytes = 16 * 1024;
    rel.cwnd_bytes = 64 * 1024;
    let pn = rel.alloc_pn();
    rel.on_packet_sent(
        pn,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"y") }],
    );
    let retx4 = rel.retransmit_pns_inner(4, &[pn], t0, (true, false));
    assert_eq!(retx4.len(), 1);
    assert_eq!(rel.cwnd_bytes(), 64 * 1024 * 15 / 16);

    // ACKing any single PN in a TLP/PTO duplicate group retires all siblings and zeros inflight_bytes.
    let mut grp = ReliabilityState::new(16 * 1024, 4 * 1024, 32 * 1024, None);
    grp.srtt = Some(Duration::from_millis(20));
    grp.rttvar = Duration::from_millis(5);
    let p1 = grp.alloc_pn();
    grp.on_packet_sent(
        p1,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"g") }],
    );
    let tlp_pkt =
        grp.collect_tail_probe(9, t0 + Duration::from_millis(50), Duration::from_millis(5));
    assert_eq!(tlp_pkt.len(), 1);
    assert_eq!(grp.inflight_len(), 2);
    assert_eq!(grp.inflight_bytes(), 2 * 36);
    let (retx_after, newly) =
        grp.on_ack_inner(9, (tlp_pkt[0].header.pn, &[]), t0 + Duration::from_millis(55), true);
    assert!(retx_after.is_empty());
    assert_eq!(newly, 1);
    assert_eq!(grp.inflight_len(), 0);
    assert_eq!(grp.inflight_bytes(), 0);
    assert!(grp.dup_group.is_empty());
    assert!(grp.group_members.is_empty());
    assert!(grp.retx_aliases.is_empty());
    assert!(grp.group_aliases.is_empty());
}

#[test]
fn reliability_late_ack_for_evicted_pn_retires_group_and_sets_srtt() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    let t0 = Instant::now();
    let pto = Duration::from_millis(50);

    let p1 = rel.alloc_pn();
    rel.on_packet_sent(
        p1,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"wan") }],
    );
    // Two PTO retransmissions evict p1 and its first retry from inflight_packets.
    let r1 = rel.collect_pto_retransmissions(7, t0 + pto, pto);
    assert_eq!(r1.len(), 1);
    let r2 = rel.collect_pto_retransmissions(7, t0 + pto * 2, pto);
    assert_eq!(r2.len(), 1);
    assert!(!rel.inflight_packets.contains_key(&p1));
    assert!(rel.retx_aliases.contains_key(&p1));

    // Late ACK arriving for the original p1 must retire active siblings and seed srtt.
    let (retx_after, newly) = rel.on_ack_inner(7, (p1, &[]), t0 + Duration::from_millis(150), true);
    assert!(retx_after.is_empty());
    assert_eq!(newly, 1);
    assert_eq!(rel.inflight_len(), 0);
    assert_eq!(rel.inflight_bytes(), 0);
    assert!(rel.dup_group.is_empty());
    assert!(rel.group_members.is_empty());
    assert!(rel.retx_aliases.is_empty());
    assert!(rel.group_aliases.is_empty());
    assert_eq!(rel.srtt(), Some(Duration::from_millis(150)));
}

#[test]
fn reliability_adaptive_ack_growth_and_time_threshold_loss() {
    let mut rel = ReliabilityState::new(1000, 200, 4000, None);
    let t0 = Instant::now();
    let p0 = rel.alloc_pn();
    rel.on_packet_sent(
        p0,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"a") }],
    );
    // 16B header + 19B stream header + 1B payload = 36B; non-congested growth = 2 * 36 = 72B.
    let (retx, newly) = rel.on_ack_inner(1, (p0, &[]), t0 + Duration::from_millis(20), true);
    assert!(retx.is_empty());
    assert_eq!(newly, 1);
    assert_eq!(rel.cwnd_bytes(), 1072);
    assert_eq!(rel.inflight_bytes(), 0);

    let p1 = rel.alloc_pn();
    rel.on_packet_sent(
        p1,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"b") }],
    );
    let p2 = rel.alloc_pn();
    rel.on_packet_sent(
        p2,
        t0 + Duration::from_millis(100),
        vec![Frame::Stream { stream_id: 1, offset: 1, data: Bytes::from_static(b"c") }],
    );
    let (retx, newly) = rel.on_ack_inner(2, (p2, &[]), t0 + Duration::from_millis(120), true);
    assert_eq!(newly, 1);
    assert_eq!(retx.len(), 1);
    let (retx, newly) = rel.on_ack_inner(2, (999, &[]), t0 + Duration::from_millis(121), true);
    assert!(retx.is_empty());
    assert_eq!(newly, 0);
}

#[test]
fn reliability_byte_cwnd_clamps_small_max_and_never_deadlocks() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 1, None);
    assert_eq!(rel.cwnd_bytes(), 1);
    // Even when cwnd_bytes < packet size, inflight_bytes == 0 always allows 1 packet.
    assert!(rel.can_send());
    let pn = rel.alloc_pn();
    rel.on_packet_sent(
        pn,
        Instant::now(),
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"hello") }],
    );
    assert_eq!(rel.inflight_bytes(), 40);
    assert!(!rel.can_send());
    let _ = rel.on_ack_received(1, pn, &[], Instant::now());
    assert_eq!(rel.inflight_bytes(), 0);
    assert_eq!(rel.cwnd_bytes(), 1);
    assert!(rel.can_send());
}

#[test]
fn reliability_tail_probe_resends_latest_packet_once_until_ack_progress() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    let t0 = Instant::now();
    assert!(rel.tlp_timeout(Duration::from_millis(5)).is_none());
    rel.srtt = Some(Duration::from_millis(100));
    rel.rttvar = Duration::from_millis(50);
    let pn1 = rel.alloc_pn();
    rel.on_packet_sent(
        pn1,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"a") }],
    );
    let pn2 = rel.alloc_pn();
    let sent2 = t0 + Duration::from_millis(10);
    rel.on_packet_sent(
        pn2,
        sent2,
        vec![Frame::Stream { stream_id: 1, offset: 1, data: Bytes::from_static(b"b") }],
    );
    let tlp = rel.tlp_timeout(Duration::from_millis(5)).expect("tlp timeout");
    assert_eq!(tlp, Duration::from_micros(205_200));
    assert!(
        rel.collect_tail_probe(9, sent2 + tlp - Duration::from_micros(1), Duration::from_millis(5))
            .is_empty()
    );
    let probe = rel.collect_tail_probe(9, sent2 + tlp, Duration::from_millis(5));
    assert_eq!(probe.len(), 1);
    assert_eq!(probe[0].header.pn, 3);
    assert!(matches!(
        &probe[0].frames[0],
        Frame::Stream { offset: 1, data, .. } if &data[..] == b"b"
    ));
    assert!(rel.inflight_packets.contains_key(&pn1));
    assert!(rel.inflight_packets.contains_key(&pn2));
    assert!(rel.tlp_probe_done);
    assert!(
        rel.collect_tail_probe(9, sent2 + Duration::from_secs(1), Duration::from_millis(5))
            .is_empty()
    );
    let _ = rel.on_ack_received(9, pn2, &[pn2], sent2 + Duration::from_millis(300));
    assert!(!rel.tlp_probe_done);
}

#[test]
fn reliability_tracks_and_retransmits_reliable_control_frames() {
    let mut rel = ReliabilityState::new(16, 4, 32, None);
    let t0 = Instant::now();
    rel.on_packet_sent(1, t0, vec![Frame::MaxData { max_offset: 100 }]);
    rel.on_packet_sent(2, t0, vec![Frame::WindowProbe { stream_id: 1 }]);
    rel.on_packet_sent(3, t0, vec![Frame::StopSending { stream_id: 2 }]);
    rel.on_packet_sent(4, t0, vec![Frame::MaxStreamData { stream_id: 1, max_offset: 50 }]);
    assert_eq!(rel.inflight_len(), 3);
    let retransmitted =
        rel.collect_rto_retransmissions(9, t0 + Duration::from_secs(1), Duration::from_millis(70));
    let frames: Vec<Frame> = retransmitted.iter().flat_map(|pkt| pkt.frames.clone()).collect();
    assert!(frames.contains(&Frame::MaxData { max_offset: 100 }));
    assert!(frames.contains(&Frame::StopSending { stream_id: 2 }));
    assert!(frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 50 }));
    assert!(!frames.iter().any(|f| matches!(f, Frame::WindowProbe { .. })));
}

#[test]
fn adaptive_cwnd_growth_guarded_when_app_limited_above_ramp() {
    let mut rel = ReliabilityState::new(1024 * 1024, 16 * 1024, 64 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    // Send only 10 KiB when cwnd is 1 MiB (inflight_before << cwnd/2) -> adaptive ACK must not inflate cwnd.
    rel.on_packet_sent(
        1,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from(vec![b'a'; 10_000]) }],
    );
    let _ = rel.on_ack_inner(1, (1, &[1]), t0 + Duration::from_millis(50), true);
    assert_eq!(rel.cwnd_bytes(), 1024 * 1024);

    // When inflight >= cwnd/2, adaptive ACK grows cwnd past 2 MiB up to dynamic max_cwnd_bytes.
    for pn in 2u64..62 {
        rel.on_packet_sent(
            pn,
            t0 + Duration::from_millis(60),
            vec![Frame::Stream {
                stream_id: 1,
                offset: pn * 10_000,
                data: Bytes::from(vec![b'b'; 10_000]),
            }],
        );
    }
    assert!(rel.inflight_bytes() >= rel.cwnd_bytes() / 2);
    let _ = rel.on_ack_inner(1, (2, &[2]), t0 + Duration::from_millis(110), true);
    assert!(rel.cwnd_bytes() > 1024 * 1024);
}

#[test]
fn rtt_denoising_ignores_stale_ooo_and_subtracts_ack_delay() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 4 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    for pn in 1..=3 {
        let _ = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            t0 + Duration::from_millis((pn - 1) * 10),
            vec![Frame::Stream {
                stream_id: 1,
                offset: pn * 10,
                data: Bytes::from_static(b"data"),
            }],
        );
    }
    // Establish min_rtt = 100ms on pn=3 (sent at t0+20ms, acked at t0+120ms, ack_delay=0).
    let ack1 = AckInput {
        largest_acked: 3,
        ack_delay_us: 0,
        first_range: 0,
        ranges: &[],
        bitmap: None,
        truncated: false,
    };
    let (newly, _) = rel.retire_ack_ranges(&ack1, t0 + Duration::from_millis(120), true, None);
    assert_eq!(newly, 1);
    assert_eq!(rel.srtt(), Some(Duration::from_millis(100)));
    assert_eq!(rel.min_rtt(), Some(Duration::from_millis(100)));

    // Late ACK arrives with largest_acked=3 (already retired!) and newly acks old pn=1 at t0+500ms.
    // Strict RFC 9002: MUST NOT pollute srtt with stale pn=1!
    let ack2 = AckInput {
        largest_acked: 3,
        ack_delay_us: 0,
        first_range: 0,
        ranges: &[AckRange { gap: 0, len: 0 }], // acknowledges pn=1
        bitmap: None,
        truncated: false,
    };
    let (newly2, _) = rel.retire_ack_ranges(&ack2, t0 + Duration::from_millis(500), true, None);
    assert_eq!(newly2, 1);
    assert_eq!(rel.srtt(), Some(Duration::from_millis(100)));

    // Newly acked pn=4 with raw_rtt=110ms and ack_delay=10ms -> adjusted_rtt=100ms (srtt unchanged).
    let pn4 = rel.alloc_pn();
    rel.on_packet_sent(
        pn4,
        t0 + Duration::from_millis(600),
        vec![Frame::Stream { stream_id: 1, offset: 40, data: Bytes::from_static(b"data") }],
    );
    let ack3 = AckInput {
        largest_acked: pn4,
        ack_delay_us: 10_000,
        first_range: 0,
        ranges: &[],
        bitmap: None,
        truncated: false,
    };
    let (newly3, _) = rel.retire_ack_ranges(&ack3, t0 + Duration::from_millis(710), true, None);
    assert_eq!(newly3, 1);
    assert_eq!(rel.srtt(), Some(Duration::from_millis(100)));
}

#[test]
fn dense_loss_ack_uses_bitmap_and_truncation_protects_older_inflight() {
    let mut rx = ReliabilityState::new(128 * 1024, 16 * 1024, 4 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    // Simulate heavy alternating loss across 600 PNs (every odd PN received -> 300 ranges).
    for pn in (1..=600).step_by(2) {
        rx.on_ack_eliciting_received_at(pn, t0);
    }
    let frame = rx.take_ack_frame_at(MAX_ACK_RANGES, t0).unwrap();
    let (largest_acked, first_range, ranges, bitmap, truncated) = match &frame {
        Frame::Ack { largest_acked, first_range, ranges, bitmap, truncated, .. } => {
            (*largest_acked, *first_range, ranges, *bitmap, *truncated)
        },
        other => panic!("expected Ack, got {other:?}"),
    };
    assert_eq!(largest_acked, 599);
    assert_eq!(first_range, 0);
    assert_eq!(ranges.len(), MAX_ACK_RANGES);
    assert!(bitmap.is_some(), "dense loss should spill into 128-bit trailing bitmap");
    assert!(truncated, "older PNs beyond 128 ranges + 128-bit bitmap should set truncated=true");
    // Verify newest PNs + bitmap region are accurately covered.
    for pn in (221..=599).step_by(2) {
        assert!(frame.ack_contains(pn), "expected pn {pn} covered");
    }

    // Sender must not declare packets older than the truncated ACK's coverage floor as lost
    // via packet-threshold before loss_delay elapses.
    let mut tx = ReliabilityState::new(128 * 1024, 16 * 1024, 4 * 1024 * 1024, Some(3));
    for pn in 1..=600 {
        let _ = tx.alloc_pn();
        tx.on_packet_sent(
            pn,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: pn * 4, data: Bytes::from_static(b"abcd") }],
        );
    }
    let ack = AckInput { largest_acked, ack_delay_us: 0, first_range, ranges, bitmap, truncated };
    tx.retire_ack_ranges(&ack, t0 + Duration::from_millis(50), true, None);
    let retx = tx.collect_fast_retransmissions(1, t0 + Duration::from_millis(50), true);
    // Packet pn=1 (below truncation floor) must still be inflight and not falsely retransmitted.
    assert!(tx.inflight_packets.contains_key(&1));
    assert!(!retx.is_empty());
}

#[test]
fn pto_exponential_backoff_not_clamped_at_base_high_rtt() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 4 * 1024 * 1024, Some(3));
    rel.srtt = Some(Duration::from_millis(200));
    rel.rttvar = Duration::from_millis(5);
    rel.min_rtt = Some(Duration::from_millis(200));
    rel.latest_rtt = Some(Duration::from_millis(200));
    let configured_rto = Duration::from_millis(70);
    let ack_delay = Duration::from_millis(2);
    // base = 200 + 20 + 2 = 222ms
    let base = Duration::from_millis(222);

    rel.pto_backoff = 0;
    assert_eq!(rel.pto_timeout(configured_rto, ack_delay), base);
    rel.pto_backoff = 1;
    assert_eq!(rel.pto_timeout(configured_rto, ack_delay), base * 2);
    rel.pto_backoff = 2;
    assert_eq!(rel.pto_timeout(configured_rto, ack_delay), base * 4);
    rel.pto_backoff = 3;
    assert_eq!(rel.pto_timeout(configured_rto, ack_delay), base * 8);
    // Even with high loss_ewma, exponential backoff must remain active.
    rel.loss_ewma = 700;
    assert_eq!(rel.pto_timeout(configured_rto, ack_delay), base * 8);
    // Bounded at 10s ceiling.
    rel.pto_backoff = 6;
    assert_eq!(rel.pto_timeout(configured_rto, ack_delay), Duration::from_secs(10));
}

#[test]
fn pto_probes_bounded_to_two_oldest_packets_no_dup_copies() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 4 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    rel.srtt = Some(Duration::from_millis(100));
    rel.rttvar = Duration::from_millis(5);
    rel.min_rtt = Some(Duration::from_millis(100));
    rel.latest_rtt = Some(Duration::from_millis(100));
    for i in 0..10u64 {
        let pn = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            t0,
            vec![Frame::Stream {
                stream_id: 1,
                offset: i * 10,
                data: Bytes::from_static(b"0123456789"),
            }],
        );
    }
    let loss_before = rel.loss_ewma;
    let probes = rel.collect_pto_retransmissions(
        1,
        t0 + Duration::from_millis(200),
        Duration::from_millis(120),
    );
    assert_eq!(probes.len(), 2, "PTO must emit at most 2 probe packets");
    // Oldest gaps (offset 0 and 10) must be probed first; remaining 8 stay untouched in-flight.
    assert!(matches!(&probes[0].frames[0], Frame::Stream { offset: 0, .. }));
    assert!(matches!(&probes[1].frames[0], Frame::Stream { offset: 10, .. }));
    assert_eq!(rel.inflight_len(), 10);
    assert_eq!(rel.loss_ewma, loss_before, "PTO probes must not inflate loss_ewma");
}

#[test]
fn spurious_loss_restores_cwnd_and_adapts_reorder_thresholds() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 4 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    // Establish baseline min_rtt = 100ms in BBRv2 via an initial ACK, then simulate
    // congestive queue buildup (latest_rtt = 180ms, srtt = 160ms) so fast loss shrinks cwnd.
    let pn0 = rel.alloc_pn();
    rel.on_packet_sent(
        pn0,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"0123456789") }],
    );
    let _ = rel.on_ack_inner(1, (pn0, &[pn0]), t0 + Duration::from_millis(100), true);

    let t1 = t0 + Duration::from_millis(120);
    let mut pns = Vec::new();
    for i in 1..=5u64 {
        let pn = rel.alloc_pn();
        pns.push(pn);
        rel.on_packet_sent(
            pn,
            t1,
            vec![Frame::Stream {
                stream_id: 1,
                offset: i * 10,
                data: Bytes::from_static(b"0123456789"),
            }],
        );
    }
    assert_eq!(rel.pkt_thresh, 3);
    assert_eq!(rel.reo_wnd_num, 1);

    // ACK for pns[3] arriving after 180ms (elevated RTT -> queue building) triggers fast loss
    // of pns[0] (pkt_thresh=3), shrinking cwnd and recording prior_cwnd_bytes.
    let (retx, _) = rel.on_ack_inner(
        1,
        (pns[3], &[pns[1], pns[2], pns[3]]),
        t1 + Duration::from_millis(180),
        true,
    );
    assert_eq!(retx.len(), 1);
    let cwnd_after_loss = rel.cwnd_bytes();
    let prior_cwnd = rel.prior_cwnd_bytes.expect("prior_cwnd saved on congestive fast loss");
    assert!(cwnd_after_loss < prior_cwnd);

    // Late ACK arrives for original pns[0] -> Spurious Loss!
    let (retx2, newly) =
        rel.on_ack_inner(1, (pns[3], &[pns[0]]), t1 + Duration::from_millis(185), true);
    assert!(retx2.is_empty());
    assert_eq!(newly, 1);
    assert_eq!(rel.spurious_losses, 1);
    assert!(rel.cwnd_bytes() >= prior_cwnd, "spurious loss must restore prior cwnd");
    assert_eq!(rel.pkt_thresh, 4, "pkt_thresh should step up on spurious loss");
    assert_eq!(rel.reo_wnd_num, 2, "reo_wnd_num should step up on spurious loss");
    assert!(rel.dup_group.is_empty());
    assert!(rel.group_members.is_empty());
    assert!(rel.retx_aliases.is_empty());
    assert!(rel.group_aliases.is_empty());
}

#[test]
fn dup_group_reverse_index_and_alias_eviction_consistency() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 4 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    // Create more than MAX_RETX_ALIASES retransmission aliases to exercise bounded eviction.
    let total = MAX_RETX_ALIASES + 64;
    for i in 0..total {
        let pn = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            t0,
            vec![Frame::Stream {
                stream_id: 1,
                offset: (i as u64) * 4,
                data: Bytes::from_static(b"abcd"),
            }],
        );
        let _ = rel.retransmit_pns_inner(1, &[pn], t0, (true, false));
    }
    assert_eq!(rel.retx_aliases.len(), MAX_RETX_ALIASES);
    let indexed_aliases: usize = rel.group_aliases.values().map(Vec::len).sum();
    assert_eq!(indexed_aliases, rel.retx_aliases.len());

    // Retire all remaining in-flight packets and verify reverse indices drain cleanly to zero.
    let all_inflight: Vec<u64> = rel.inflight_packets.keys().copied().collect();
    for pn in all_inflight {
        let _ = rel.retire_acked_pn(pn, true);
    }
    assert_eq!(rel.inflight_len(), 0);
    assert!(rel.dup_group.is_empty());
    assert!(rel.group_members.is_empty());
    assert!(rel.retx_aliases.is_empty());
    assert!(rel.group_aliases.is_empty());
}

#[test]
fn bbr_delivery_rate_estimator_feeds_pacing_rate_and_handles_app_limited() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 16 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    let payload = Bytes::from(vec![b'x'; 1337]);

    // Send 40 packets over 4ms (~54 KiB) to simulate a full-rate flight, then ACK after 100ms.
    let mut pns = Vec::new();
    for i in 0..40u64 {
        let pn = rel.alloc_pn();
        pns.push(pn);
        rel.on_packet_sent(
            pn,
            t0 + Duration::from_micros(i * 100),
            vec![Frame::Stream { stream_id: 1, offset: i * 1337, data: payload.clone() }],
        );
    }
    let _ =
        rel.on_ack_inner(1, (*pns.last().unwrap(), &pns), t0 + Duration::from_millis(100), true);

    assert!(rel.delivered_bytes >= 40 * 1337);
    assert!(rel.inflight_packets.is_empty(), "inflight_packets must drain on retirement");
    let pace = rel.pacing_rate_bps().expect("BBRv2 pacing rate must be active after ACK");
    assert!(pace > 100_000.0, "expected positive BBRv2 pacing rate, got {pace}");

    // Marking app_limited prevents low-rate app-limited samples from degrading BtlBw.
    let bw_before = rel.bbr.btl_bw_bps();
    let pn_small = rel.alloc_pn();
    rel.on_packet_sent(
        pn_small,
        t0 + Duration::from_millis(200),
        vec![Frame::Stream { stream_id: 1, offset: 60_000, data: Bytes::from_static(b"tiny") }],
    );
    rel.mark_app_limited();
    let _ = rel.on_ack_inner(1, (pn_small, &[pn_small]), t0 + Duration::from_millis(300), true);
    assert!(
        rel.bbr.btl_bw_bps() >= bw_before,
        "app-limited sample must not lower BtlBw: before={bw_before}, after={}",
        rel.bbr.btl_bw_bps()
    );
}

#[test]
fn reliability_auxiliary_maps_empty_after_full_retirement() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 16 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    let payload = Bytes::from(vec![b'm'; 1200]);

    // Send 16 packets, trigger fast-retransmission & alias creation, then retire everything.
    let mut sent_pns = Vec::new();
    for i in 0..16u64 {
        let pn = rel.alloc_pn();
        sent_pns.push(pn);
        rel.on_packet_sent(
            pn,
            t0 + Duration::from_millis(i),
            vec![Frame::Stream { stream_id: 1, offset: i * 1200, data: payload.clone() }],
        );
    }
    // ACK higher PNs [3..16] so the first 3 PNs exceed the 3-packet loss threshold.
    let acked_hi = &sent_pns[3..];
    let largest_hi = *acked_hi.last().unwrap();
    let (retx, _) =
        rel.on_ack_inner(1, (largest_hi, acked_hi), t0 + Duration::from_millis(80), true);
    assert_eq!(retx.len(), 3, "expected 3 fast-retransmitted packets");
    assert!(!rel.retx_aliases.is_empty(), "expected retx aliases to be created");

    // Reassign PNs (as drain_retx_queue does) and ACK all remaining inflight packets.
    let mut final_pns = Vec::new();
    for pkt in retx {
        let new_pn = rel.reassign_inflight_pn(pkt.header.pn, t0 + Duration::from_millis(210));
        final_pns.push(new_pn);
    }
    let largest = *final_pns.iter().max().unwrap();
    let _ = rel.on_ack_inner(1, (largest, &final_pns), t0 + Duration::from_millis(300), true);

    assert!(rel.inflight_packets.is_empty(), "inflight_packets leaked");
    assert_eq!(rel.inflight_bytes(), 0, "inflight_bytes must return to 0");
    assert!(rel.dup_group.is_empty(), "dup_group leaked");
    assert!(rel.group_members.is_empty(), "group_members leaked");
    assert!(rel.retx_aliases.is_empty(), "retx_aliases leaked");
    assert!(rel.group_aliases.is_empty(), "group_aliases leaked");
    assert!(rel.pending_retx_groups.is_empty(), "pending_retx_groups leaked");
    assert!(rel.group_extra_spans.is_empty(), "group_extra_spans leaked");
}

#[test]
fn reassign_inflight_pn_always_allocates_fresh_pn_for_rtt_unambiguity() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 16 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    let pn = rel.alloc_pn();
    rel.on_packet_sent(
        pn,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"tail-pkt") }],
    );
    // Even when `pn` is the newest PN (`pn + 1 == next_pn`), reassigning before wire
    // transmission must allocate a fresh monotonic PN so an ACK for the earlier transmission
    // cannot collide with the refreshed `sent_at` and poison `min_rtt`.
    let reassigned = rel.reassign_inflight_pn(pn, t0 + Duration::from_millis(25));
    assert!(reassigned > pn, "expected strictly newer PN, got {reassigned} <= {pn}");
    assert!(!rel.inflight_packets.contains_key(&pn));
    assert!(rel.inflight_packets.contains_key(&reassigned));
}

#[test]
fn queued_retx_single_pn_allocation_leaves_no_pn_holes_and_releases_budget_on_late_ack() {
    let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 16 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    let mut sent = Vec::new();
    for i in 0..8u64 {
        let pn = rel.alloc_pn();
        sent.push(pn);
        rel.on_packet_sent(
            pn,
            t0 + Duration::from_millis(i),
            vec![Frame::Stream {
                stream_id: 7,
                offset: i * 100,
                data: Bytes::from(vec![b'a'; 100]),
            }],
        );
    }
    let next_before_queue = rel.next_pn;
    // ACK PNs 5..=8 -> PNs 1 and 2 are queued for fast retransmission without allocating PNs yet.
    if let Frame::Ack { largest_acked, ack_delay_us, first_range, ranges, bitmap, truncated } =
        Frame::ack_from_pns(sent[7], 0, &sent[4..])
    {
        rel.retire_ack_ranges(
            &AckInput {
                largest_acked,
                ack_delay_us,
                first_range,
                ranges: &ranges,
                bitmap,
                truncated,
            },
            t0 + Duration::from_millis(80),
            true,
            None,
        );
    }
    rel.acked_stream_data.clear();
    let queued = rel.collect_fast_retx_queued(t0 + Duration::from_millis(80), true);
    assert!(queued.len() >= 2, "expected at least 2 queued retx items");
    assert_eq!(
        rel.next_pn, next_before_queue,
        "queuing retransmissions must not allocate phantom PNs"
    );

    // Late ACK arrives for sent[0] while its retransmission is still queued in `retx_queue`.
    let mut newly = 0;
    if let Frame::Ack { largest_acked, ack_delay_us, first_range, ranges, bitmap, truncated } =
        Frame::ack_from_pns(sent[7], 0, &[sent[0]])
    {
        (newly, _) = rel.retire_ack_ranges(
            &AckInput {
                largest_acked,
                ack_delay_us,
                first_range,
                ranges: &ranges,
                bitmap,
                truncated,
            },
            t0 + Duration::from_millis(85),
            true,
            None,
        );
    }
    assert_eq!(newly, 1);
    assert_eq!(
        rel.spurious_retransmissions(),
        0,
        "queued-only retx cancelled before wire send is not a spurious wire retransmission"
    );
    assert!(
        rel.acked_stream_data.contains(&(7, 0, 100)),
        "late ACK for queued retx alias must immediately release SendBudget span"
    );

    // Committing queued items: item 0 was already retired so it must return None and consume NO PN;
    // item 1 commits with a single monotonic PN == next_before_queue and refreshed sent_at.
    let mut iter = queued.into_iter();
    let first = iter.next().unwrap();
    let second = iter.next().unwrap();
    assert!(
        rel.commit_retx_send(1, first, t0 + Duration::from_millis(90)).is_none(),
        "already-retired queued retx must be skipped without consuming a PN"
    );
    assert_eq!(rel.next_pn, next_before_queue, "skipped queued retx must not advance next_pn");
    let pkt = rel
        .commit_retx_send(1, second, t0 + Duration::from_millis(90))
        .expect("active queued retx must commit");
    assert_eq!(pkt.header.pn, next_before_queue, "single PN allocation on wire send, zero holes");
    assert_eq!(rel.next_pn, next_before_queue + 1);
    let recorded_sent_at = rel.inflight_packets.get(&pkt.header.pn).unwrap().sent_at;
    assert_eq!(recorded_sent_at, t0 + Duration::from_millis(90), "sent_at refreshed on send");

    // Now late ACK arrives for sent[1] AFTER its retransmission was actually transmitted on wire:
    // this MUST count as a spurious retransmission (1).
    let mut newly2 = 0;
    if let Frame::Ack { largest_acked, ack_delay_us, first_range, ranges, bitmap, truncated } =
        Frame::ack_from_pns(sent[7], 0, &[sent[1]])
    {
        (newly2, _) = rel.retire_ack_ranges(
            &AckInput {
                largest_acked,
                ack_delay_us,
                first_range,
                ranges: &ranges,
                bitmap,
                truncated,
            },
            t0 + Duration::from_millis(95),
            true,
            None,
        );
    }
    assert_eq!(newly2, 1);
    assert_eq!(
        rel.spurious_retransmissions(),
        1,
        "late ACK after wire retransmission must increment spurious_retransmissions"
    );
}

#[test]
fn rack_dynamic_reordering_tolerates_large_gap_without_spurious_storm() {
    let mut rel = ReliabilityState::new(512 * 1024, 16 * 1024, 16 * 1024 * 1024, Some(3));
    let t0 = Instant::now();
    // Send 80 packets over 8ms at 100ms RTT.
    for i in 0..80u64 {
        let pn = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            t0 + Duration::from_micros(i * 100),
            vec![Frame::Stream {
                stream_id: 1,
                offset: i * 1000,
                data: Bytes::from(vec![b'r'; 1000]),
            }],
        );
    }
    // Establish initial RTT via PN 2 arriving slightly ahead of PN 1 (minor reordering of 1 pkt).
    let (r0, _) = rel.on_ack_inner(1, (2, &[2]), t0 + Duration::from_millis(100), true);
    assert!(r0.is_empty());
    let (r1, _) = rel.on_ack_inner(1, (2, &[1]), t0 + Duration::from_millis(102), true);
    assert!(r1.is_empty());
    assert!(rel.observed_reordering_pkts >= 1);

    // Now PN 60 arrives early (50ms RTT, simulating netem reorder/jitter gap of 57 packets > 12).
    // Because reordering is active, RACK switches to time-based loss detection and MUST NOT
    // falsely declare PNs 3..59 lost before loss_delay elapses!
    let (r2, _) = rel.on_ack_inner(1, (60, &[60]), t0 + Duration::from_millis(104), true);
    assert!(
        r2.is_empty(),
        "reordered link must not trigger packet-threshold false loss storm on 57-pkt gap, got {} retx",
        r2.len()
    );
    // Once loss_delay actually elapses, genuinely lost packets ARE recovered via RACK time_lost.
    let delay = rel.loss_delay().expect("loss_delay available");
    let retx_after_delay =
        rel.collect_fast_retransmissions(1, t0 + delay + Duration::from_millis(10), true);
    assert!(!retx_after_delay.is_empty(), "real loss must still be detected after loss_delay");
}

#[test]
fn spurious_loss_rolls_back_bbr_loss_ewma_and_inflight_hi() {
    let mut bbr = BbrState::new(512 * 1024);
    let t0 = Instant::now();
    let min_rtt = Duration::from_millis(100);
    let mut cwnd = 512 * 1024;
    let mut delivered = 0u64;
    for r in 0..4u32 {
        let now = t0 + min_rtt * (r + 1);
        let prior = delivered;
        delivered += 1_250_000;
        let sample = RateSample {
            delivered_bytes: 1_250_000,
            interval: min_rtt,
            prior_delivered: prior,
            acked_pkts: 80,
            acked_bytes: 1_250_000,
            is_app_limited: false,
            latest_rtt: Some(min_rtt),
            srtt: Some(min_rtt),
            reordering_time: Duration::ZERO,
            inflight_before: 1_250_000,
            inflight_after: 600_000,
        };
        cwnd = bbr.on_ack(
            &sample,
            AckContext {
                total_delivered: delivered,
                min_cwnd: 16 * 1024,
                max_cwnd: 16 * 1024 * 1024,
                current_cwnd: cwnd,
            },
            now,
        );
    }
    let loss_before = bbr.loss_rate();
    let mode_before = bbr.mode();
    let (shrunk, did_shrink) = bbr.on_loss(
        LossContext {
            lost_pkts: 1,
            srtt: Some(Duration::from_millis(180)),
            latest_rtt: Some(Duration::from_millis(190)),
            reordering_time: Duration::ZERO,
            inflight_before: 2_000_000,
            min_cwnd: 16 * 1024,
            max_cwnd: 16 * 1024 * 1024,
            current_cwnd: cwnd,
        },
        t0 + Duration::from_millis(550),
    );
    assert!(did_shrink);
    assert!(shrunk < cwnd);
    assert!(bbr.loss_rate() > loss_before);
    assert!(bbr.inflight_hi().is_some());

    bbr.on_spurious_loss(Some(min_rtt), 16 * 1024);
    assert!(
        (bbr.loss_rate() - loss_before).abs() < 1e-6,
        "loss_rate_ewma rollback mismatch: before={loss_before}, after={}",
        bbr.loss_rate()
    );
    assert!(bbr.inflight_hi().is_none(), "spurious loss rollback must clear false inflight_hi");
    assert_eq!(bbr.mode(), mode_before, "spurious loss rollback must restore prior BBR mode");
}

#[test]
fn recv_window_16384_tracks_high_bdp_reordering_beyond_4096() {
    let t0 = Instant::now();
    let mut rx = ReliabilityState::new(1024 * 1024, 16 * 1024, 8 * 1024 * 1024, Some(3));
    // Simulate a 500Mbps/100ms BDP window (~6000 packets) with a single hole 5500 PNs behind largest.
    for pn in 1..=6000u64 {
        if pn == 500 {
            continue;
        }
        rx.on_ack_eliciting_received_at(pn, t0);
    }
    let mut wire = Vec::new();
    assert!(rx.encode_quic_ack(t0, 1200, 3, &mut wire));
    assert!(!rx.has_pending_acks(), "untruncated ACK should clear ack_needed");

    let wire_bytes = Bytes::from(wire);
    let mut slice = wire_bytes.as_ref();
    let frame = crate::quic::frame::decode_next_frame(&wire_bytes, &mut slice)
        .expect("decode ack")
        .expect("ack frame present");
    match frame {
        crate::quic::frame::DecodedFrame::Ack { largest_acked, first_range, ranges, .. } => {
            assert_eq!(largest_acked, 6000);
            // first_range covers 501..=6000 -> length 5499
            assert_eq!(first_range, 5499);
            // one range after the single-packet gap at PN 500 covering 1..=499
            assert_eq!(ranges.len(), 1);
            assert_eq!(ranges[0].gap, 0);
            assert_eq!(ranges[0].len, 498);
        },
        other => panic!("expected ACK frame, got {other:?}"),
    }
}

#[test]
fn truncated_quic_ack_preserves_ack_needed_for_followup_confirmation() {
    let t0 = Instant::now();
    let mut rx = ReliabilityState::new(1024 * 1024, 16 * 1024, 8 * 1024 * 1024, Some(3));
    // Every even PN received across 600 PNs -> 300 disjoint ranges, which cannot fit into 64 bytes.
    for pn in (2..=600u64).step_by(2) {
        rx.on_ack_eliciting_received_at(pn, t0);
    }
    let mut small_wire = Vec::new();
    assert!(rx.encode_quic_ack(t0, 64, 3, &mut small_wire));
    assert!(
        rx.has_pending_acks(),
        "truncated QUIC ACK must preserve ack_needed so uncovered gaps keep getting confirmed"
    );

    // Once sufficient budget is available to cover all ranges without truncation, ack_needed clears.
    let mut full_wire = Vec::new();
    assert!(rx.encode_quic_ack(t0, 1200, 3, &mut full_wire));
    assert!(!rx.has_pending_acks(), "untruncated QUIC ACK must clear ack_needed");
}

fn test_stream_frame(stream_id: u64, offset: u64, data: &'static [u8]) -> Frame {
    Frame::Stream { stream_id, offset, data: Bytes::from_static(data) }
}

#[test]
fn ordered_link_3pkt_fast_retx_triggers_even_under_inflated_srtt_while_reorder_adapts() {
    let t0 = Instant::now();
    let mut rel = ReliabilityState::new(1024 * 1024, 16 * 1024, 8 * 1024 * 1024, Some(3));
    // Establish min_rtt = 100ms, then inflate srtt with a 220ms queued sample so 0.75 * srtt > 100ms.
    rel.on_packet_sent(1, t0, vec![test_stream_frame(1, 0, b"a")]);
    let ack1 = AckInput {
        largest_acked: 1,
        ack_delay_us: 0,
        first_range: 0,
        ranges: &[],
        bitmap: None,
        truncated: false,
    };
    rel.retire_ack_ranges(&ack1, t0 + Duration::from_millis(100), true, None);
    for step in 0..4u64 {
        let pn = 2 + step;
        let sent = t0 + Duration::from_millis(100 + step * 10);
        rel.on_packet_sent(pn, sent, vec![test_stream_frame(1, pn * 10, b"q")]);
        let ack = AckInput {
            largest_acked: pn,
            ack_delay_us: 0,
            first_range: 0,
            ranges: &[],
            bitmap: None,
            truncated: false,
        };
        rel.retire_ack_ranges(&ack, sent + Duration::from_millis(220), true, None);
    }
    assert!(
        rel.srtt().unwrap() > Duration::from_millis(140),
        "srtt should be inflated well above min_rtt=100ms"
    );

    // Send PNs 10..=14; PN 10 is lost, PNs 11..=13 are acked at +100ms (age = 100ms < 0.75*srtt).
    // On an ordered link (reordering_active == false), 3-pkt fast retx must fire immediately.
    let base_t = t0 + Duration::from_millis(500);
    for pn in 10..=13u64 {
        rel.on_packet_sent(pn, base_t, vec![test_stream_frame(1, pn * 10, b"d")]);
    }
    let ack_gap = AckInput {
        largest_acked: 13,
        ack_delay_us: 0,
        first_range: 2, // acks 11, 12, 13; leaves 10 unacked (gap = 3)
        ranges: &[],
        bitmap: None,
        truncated: false,
    };
    rel.retire_ack_ranges(&ack_gap, base_t + Duration::from_millis(100), true, None);
    let retx = rel.collect_fast_retx_queued(base_t + Duration::from_millis(100), true);
    assert_eq!(
        retx.len(),
        1,
        "ordered link must trigger 3-pkt fast retransmit at 1.0*min_rtt even when srtt is inflated"
    );

    // Now inject real reordering (PN 10 arrives late) and verify packet-count threshold defers
    // to time-based RACK loss detection instead of spuriously retransmitting on a 3-pkt gap.
    let late_ack = AckInput {
        largest_acked: 13,
        ack_delay_us: 0,
        first_range: 3, // retroactively acks 10 -> triggers reordering detection
        ranges: &[],
        bitmap: None,
        truncated: false,
    };
    rel.retire_ack_ranges(&late_ack, base_t + Duration::from_millis(115), true, None);
    let t2 = base_t + Duration::from_millis(200);
    for pn in 20..=23u64 {
        rel.on_packet_sent(pn, t2, vec![test_stream_frame(1, pn * 10, b"r")]);
    }
    let ack_reo = AckInput {
        largest_acked: 23,
        ack_delay_us: 0,
        first_range: 2, // acks 21..=23; 20 still in flight
        ranges: &[],
        bitmap: None,
        truncated: false,
    };
    rel.retire_ack_ranges(&ack_reo, t2 + Duration::from_millis(100), true, None);
    let retx_reo = rel.collect_fast_retx_queued(t2 + Duration::from_millis(100), true);
    assert!(
        retx_reo.is_empty(),
        "reordered link must suppress 3-pkt spurious retx until RACK loss_delay expires"
    );
}

#[test]
fn peer_max_ack_delay_caps_rtt_subtraction_and_aligns_pto() {
    let t0 = Instant::now();
    let mut rel = ReliabilityState::new(1024 * 1024, 16 * 1024, 8 * 1024 * 1024, Some(3));
    rel.set_peer_max_ack_delay(Duration::from_millis(12));
    assert_eq!(rel.peer_max_ack_delay(), Duration::from_millis(12));

    // Seed min_rtt = 100ms.
    rel.on_packet_sent(1, t0, vec![test_stream_frame(1, 0, b"a")]);
    let ack1 = AckInput {
        largest_acked: 1,
        ack_delay_us: 0,
        first_range: 0,
        ranges: &[],
        bitmap: None,
        truncated: false,
    };
    rel.retire_ack_ranges(&ack1, t0 + Duration::from_millis(100), true, None);

    // Peer reports ack_delay = 50ms on a 140ms RTT sample, but negotiated peer_max_ack_delay = 12ms.
    // RFC 9002 §5.3: ack_delay must be capped to 12ms -> adjusted_rtt = 128ms (not 100ms).
    let t1 = t0 + Duration::from_millis(110);
    rel.on_packet_sent(2, t1, vec![test_stream_frame(1, 1, b"b")]);
    let ack2 = AckInput {
        largest_acked: 2,
        ack_delay_us: 50_000,
        first_range: 0,
        ranges: &[],
        bitmap: None,
        truncated: false,
    };
    rel.retire_ack_ranges(&ack2, t1 + Duration::from_millis(140), true, None);
    assert!(
        rel.srtt().unwrap() > Duration::from_millis(100),
        "ack_delay subtraction must be capped by negotiated peer_max_ack_delay"
    );

    // PTO must include the passed peer max_ack_delay cleanly.
    let pto_small = rel.pto_timeout(Duration::from_millis(300), Duration::from_millis(5));
    let pto_large = rel.pto_timeout(Duration::from_millis(300), Duration::from_millis(40));
    assert!(
        pto_large > pto_small + Duration::from_millis(20),
        "PTO should scale with peer max_ack_delay: small={pto_small:?}, large={pto_large:?}"
    );
}
