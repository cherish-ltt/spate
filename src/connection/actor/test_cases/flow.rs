use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::super::flow::FLOW_PROBE_MAX_BACKOFF;
use super::*;
use crate::budget::{RECV_CONN_FLOOR, RECV_STREAM_FLOOR};

#[tokio::test]
async fn actor_window_growth_does_not_advertise_before_peer_consumes() {
    let cfg = EndpointConfig {
        max_conn_recv_bytes: Some(128 * 1024),
        ack_delay: Duration::from_secs(1),
        ..EndpointConfig::default()
    };
    let mut h = make_actor(cfg).await;
    let t0 = Instant::now();
    let peer_addr = h.actor.peer_addr;
    let mut eofs = Vec::new();

    let first = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 0,
            data: Bytes::from_static(b"01234567"),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&first), &mut eofs, t0).await;
    let mut stream = h.accept_rx.try_recv().unwrap();
    h.actor.flush_control_frames(t0).await;
    let adv = recv_packet(&h.peer).await;
    // Healthy initial receive window is advertised immediately on the first packet.
    assert!(adv.frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 128 * 1024 }));
    assert!(adv.frames.contains(&Frame::MaxData { max_offset: 128 * 1024 }));

    h.actor.maybe_sync_budget_activity();
    assert_eq!(h.actor.recv_conn_window, 128 * 1024);
    assert_eq!(h.actor.pop_pending_control_frame(), None);
    assert_eq!(h.actor.sent_max_data, 128 * 1024);

    let mut buf = vec![0u8; 16 * 1024];
    let rest = Packet {
        header: PacketHeader { cid: 7, pn: 2 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 8,
            data: Bytes::from(vec![b'a'; buf.len()]),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&rest), &mut eofs, t0).await;
    stream.read_exact(&mut buf).await.unwrap();
    h.actor.process_stream_credits();
    assert_eq!(
        h.actor.pop_pending_control_frame(),
        Some(Frame::MaxStreamData { stream_id: 1, max_offset: 16 * 1024 + 128 * 1024 })
    );
    assert_eq!(
        h.actor.pop_pending_control_frame(),
        Some(Frame::MaxData { max_offset: 16 * 1024 + 128 * 1024 })
    );
}

#[tokio::test]
async fn actor_recv_window_credits_and_drop_stream() {
    let cfg = EndpointConfig {
        max_conn_recv_bytes: Some(12),
        ack_delay: Duration::from_secs(1),
        ..EndpointConfig::default()
    };
    let mut h = make_actor(cfg).await;
    let t0 = Instant::now();
    let peer_addr = h.actor.peer_addr;
    let mut eofs = Vec::new();

    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 0,
            data: Bytes::from_static(b"01234567"),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&pkt), &mut eofs, t0).await;
    let mut stream = h.accept_rx.try_recv().unwrap();
    h.actor.flush_control_frames(t0).await;
    let adv = recv_packet(&h.peer).await;
    assert!(adv.frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 12 }));
    assert!(adv.frames.contains(&Frame::MaxData { max_offset: 12 }));
    assert_eq!(h.actor.streams[&1].sent_max_stream_data, 12);
    assert_eq!(h.actor.sent_max_data, 12);
    assert_eq!(h.actor.conn_unread_bytes, 8);

    let before = h.actor.reliability.pending_ack_count();
    let over = Packet {
        header: PacketHeader { cid: 7, pn: 2 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 8, data: Bytes::from_static(b"xxxxx") }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&over), &mut eofs, t0).await;
    assert_eq!(h.actor.reliability.pending_ack_count(), before);
    assert_eq!(h.actor.streams[&1].recv_end, 8);
    assert_eq!(h.actor.conn_unread_bytes, 8);

    let mut head = [0u8; 4];
    stream.read_exact(&mut head).await.unwrap();
    assert_eq!(&head, b"0123");
    h.actor.process_stream_credits();
    assert_eq!(h.actor.streams[&1].bytes_read, 4);
    assert_eq!(h.actor.conn_bytes_read, 4);
    assert_eq!(h.actor.conn_unread_bytes, 4);
    assert_eq!(
        h.actor.pop_pending_control_frame(),
        Some(Frame::MaxStreamData { stream_id: 1, max_offset: 16 })
    );
    assert_eq!(h.actor.pop_pending_control_frame(), Some(Frame::MaxData { max_offset: 16 }));

    let fill = Packet {
        header: PacketHeader { cid: 7, pn: 3 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 8, data: Bytes::from_static(b"abcd") }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&fill), &mut eofs, t0).await;
    assert_eq!(h.actor.streams[&1].recv_end, 12);
    assert_eq!(h.actor.conn_unread_bytes, 8);

    drop(stream);
    h.actor.process_dropped_streams();
    let state = h.actor.streams.get(&1).unwrap();
    assert!(state.recv_stopped);
    assert!(state.fin_queued);
    assert_eq!(state.recv_buf.ooo_bytes(), 0);
    assert_eq!(h.actor.conn_bytes_read, 12);
    assert_eq!(h.actor.conn_unread_bytes, 0);
    assert_eq!(h.actor.pop_pending_control_frame(), Some(Frame::StopSending { stream_id: 1 }));
    assert_eq!(h.actor.pop_pending_control_frame(), Some(Frame::MaxData { max_offset: 24 }));

    let after_stop = h.actor.reliability.pending_ack_count();
    let late = Packet {
        header: PacketHeader { cid: 7, pn: 4 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 12, data: Bytes::from_static(b"z") }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&late), &mut eofs, t0).await;
    assert_eq!(h.actor.streams[&1].recv_end, 12);
    assert!(h.actor.reliability.pending_ack_count() > after_stop);
}

#[tokio::test]
async fn actor_conn_window_enforced_across_streams() {
    let cfg = EndpointConfig {
        max_conn_recv_bytes: Some(12),
        ack_delay: Duration::from_secs(1),
        ..EndpointConfig::default()
    };
    let mut h = make_actor(cfg).await;
    let t0 = Instant::now();
    let peer_addr = h.actor.peer_addr;
    let mut eofs = Vec::new();

    let p1 = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 0,
            data: Bytes::from_static(b"aaaaaaaa"),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&p1), &mut eofs, t0).await;
    let mut s1 = h.accept_rx.try_recv().unwrap();
    let before = h.actor.reliability.pending_ack_count();
    let p2 = Packet {
        header: PacketHeader { cid: 7, pn: 2 },
        frames: vec![Frame::Stream {
            stream_id: 4,
            offset: 0,
            data: Bytes::from_static(b"bbbbbbbb"),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&p2), &mut eofs, t0).await;
    let _s2 = h.accept_rx.try_recv().unwrap();
    assert_eq!(h.actor.reliability.pending_ack_count(), before);
    assert_eq!(h.actor.streams[&4].recv_end, 0);
    assert_eq!(h.actor.conn_unread_bytes, 8);

    let mut head = [0u8; 4];
    s1.read_exact(&mut head).await.unwrap();
    h.actor.process_stream_credits();
    assert_eq!(h.actor.conn_bytes_read, 4);
    assert_eq!(h.actor.conn_unread_bytes, 4);
    let mut frames = Vec::new();
    while let Some(frame) = h.actor.pop_pending_control_frame() {
        frames.push(frame);
    }
    assert!(frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 16 }));
    assert!(frames.contains(&Frame::MaxStreamData { stream_id: 4, max_offset: 12 }));
    assert!(frames.contains(&Frame::MaxData { max_offset: 16 }));

    let p3 = Packet {
        header: PacketHeader { cid: 7, pn: 3 },
        frames: vec![Frame::Stream {
            stream_id: 4,
            offset: 0,
            data: Bytes::from_static(b"bbbbbbbb"),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&p3), &mut eofs, t0).await;
    assert_eq!(h.actor.streams[&4].recv_end, 8);
    assert_eq!(h.actor.conn_unread_bytes, 12);
}

#[tokio::test]
async fn actor_send_flow_control_blocks_unblocks_and_probes() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    assert_eq!(h.actor.streams[&1].peer_max_stream_data, INITIAL_PEER_STREAM_WINDOW);
    assert_eq!(h.actor.peer_max_data, INITIAL_PEER_STREAM_WINDOW);
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'x'; INITIAL_PEER_STREAM_WINDOW as usize + 1]),
    });
    let mut sent = 0usize;
    loop {
        match h.actor.next_stream_frame(1) {
            StreamSendOutcome::Frame(Frame::Stream { data, .. }, false) => {
                sent += data.len();
            },
            StreamSendOutcome::Blocked => break,
            other => panic!("unexpected outcome {other:?}"),
        }
    }
    assert_eq!(sent as u64, INITIAL_PEER_STREAM_WINDOW);
    assert!(h.actor.blocked_send_streams.contains(&1));
    assert!(h.actor.streams[&1].peer_blocked);

    let t0 = Instant::now();
    h.actor.sync_flow_probe(Some(t0), false);
    assert_eq!(
        h.actor.flow_probe_at.unwrap().saturating_duration_since(t0),
        Duration::from_millis(70)
    );
    h.actor.send_flow_probe(h.actor.flow_probe_at.unwrap()).await;
    let probe = recv_packet(&h.peer).await;
    assert_eq!(probe.frames, vec![Frame::WindowProbe { stream_id: 1 }]);
    assert_eq!(h.actor.flow_probe_backoff, Duration::from_millis(140));
    for _ in 0..12 {
        let now = h.actor.flow_probe_at.unwrap();
        h.actor.send_flow_probe(now).await;
        let _ = recv_packet(&h.peer).await;
    }
    assert_eq!(h.actor.flow_probe_backoff, FLOW_PROBE_MAX_BACKOFF);

    h.actor.handle_max_stream_data(1, INITIAL_PEER_STREAM_WINDOW + 1);
    h.actor.handle_max_data(INITIAL_PEER_STREAM_WINDOW + 1);
    assert!(h.actor.blocked_send_streams.is_empty());
    assert!(h.actor.ready_send_streams.contains(&1));
    assert_eq!(h.actor.flow_probe_at, None);
    assert_eq!(h.actor.flow_probe_backoff, Duration::ZERO);
    let (frame, is_fin) = expect_stream_frame(h.actor.next_stream_frame(1));
    assert!(!is_fin);
    assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 1));

    let mut h = make_actor(EndpointConfig::default()).await;
    let _s1 = h.actor.add_stream(1);
    let _s2 = h.actor.add_stream(2);
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'x'; INITIAL_PEER_STREAM_WINDOW as usize + 1]),
    });
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 2,
        data: Bytes::from(vec![b'y'; 100]),
    });
    loop {
        match h.actor.next_stream_frame(1) {
            StreamSendOutcome::Frame(_, false) => {},
            StreamSendOutcome::Blocked => break,
            other => panic!("unexpected outcome {other:?}"),
        }
    }
    assert!(matches!(h.actor.next_stream_frame(2), StreamSendOutcome::Blocked));
    assert!(h.actor.blocked_send_streams.contains(&1));
    assert!(h.actor.blocked_send_streams.contains(&2));

    h.actor.handle_max_data(INITIAL_PEER_STREAM_WINDOW + 200);
    assert!(h.actor.blocked_send_streams.contains(&1));
    assert!(!h.actor.blocked_send_streams.contains(&2));
    let (frame, _) = expect_stream_frame(h.actor.next_stream_frame(2));
    assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 100));

    h.actor.handle_max_stream_data(1, INITIAL_PEER_STREAM_WINDOW + 1);
    assert!(h.actor.blocked_send_streams.is_empty());
    let (frame, _) = expect_stream_frame(h.actor.next_stream_frame(1));
    assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 1));
}

#[tokio::test]
async fn actor_stop_sending_stops_writes_but_keeps_reads_and_releases_budget() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let mut stream = h.actor.add_stream(1);
    let t0 = Instant::now();
    let peer_addr = h.actor.peer_addr;
    let mut eofs = Vec::new();
    let incoming = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"hi") }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&incoming), &mut eofs, t0).await;

    let conn_flow = h.actor.conn_flow.clone();
    let stream_shared = h.actor.streams[&1].shared.clone();
    let base_conn = conn_flow.conn_budget.used();
    stream_shared.try_reserve_stream(100).unwrap();
    conn_flow.conn_budget.try_reserve(100).unwrap();
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'a'; 100]),
    });
    assert_eq!(h.actor.send_buffered_bytes, 100);
    assert_eq!(h.actor.streams[&1].send_queue.len(), 1);

    h.actor.handle_stop_sending(1);
    assert_eq!(conn_flow.conn_budget.used(), base_conn);
    assert!(stream_shared.budget.is_closed());
    assert_eq!(h.actor.send_buffered_bytes, 0);
    let state = h.actor.streams.get(&1).unwrap();
    assert!(state.send_budget.is_none());
    assert!(state.stopped_by_peer);
    assert!(state.send_queue.is_empty());
    assert!(!state.fin_queued);
    assert!(state.fin_sent);
    assert!(matches!(h.actor.next_stream_frame(1), StreamSendOutcome::Empty));

    assert_eq!(stream.write(b"x").await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(stream.flush().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(stream.finish().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    let mut buf = [0u8; 2];
    stream.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"hi");
}

#[test]
fn send_budget_releases_out_of_order_sacks_deduplicated_and_caps_at_written_end() {
    let mut budget = SendBudget {
        acked_offset: 0,
        written_end: 1000,
        acked_bytes: 0,
        acked_ranges: BTreeMap::new(),
    };
    // Out-of-order SACK releases immediately without waiting for prefix hole [0, 200).
    assert_eq!(budget.record_ack(200, 100), 100);
    assert_eq!(budget.acked_offset, 0);
    assert_eq!(budget.acked_bytes, 100);
    // Duplicate SACK on same range releases 0.
    assert_eq!(budget.record_ack(200, 100), 0);
    // Partial overlap [150, 350) covers [200, 300) already acked -> only 100 newly acked.
    assert_eq!(budget.record_ack(150, 200), 100);
    assert_eq!(budget.acked_bytes, 200);
    // Prefix [0, 100) advances acked_offset to 100.
    assert_eq!(budget.record_ack(0, 100), 100);
    assert_eq!(budget.acked_offset, 100);
    assert_eq!(budget.acked_bytes, 300);
    // Bridge [100, 150) merges with [150, 350) -> acked_offset jumps to 350, newly acked = 50.
    assert_eq!(budget.record_ack(100, 50), 50);
    assert_eq!(budget.acked_offset, 350);
    assert_eq!(budget.acked_bytes, 350);
    assert!(budget.acked_ranges.is_empty());
    // Re-acknowledging below acked_offset releases 0.
    assert_eq!(budget.record_ack(200, 100), 0);
    assert_eq!(budget.record_ack(0, 100), 0);
    // Out-of-order range [600, 700) then oversized [300, 5300) capped at written_end=1000.
    assert_eq!(budget.record_ack(600, 100), 100);
    assert_eq!(budget.record_ack(300, 5000), 550);
    assert_eq!(budget.acked_offset, 1000);
    assert_eq!(budget.acked_bytes, 1000);
    assert!(budget.is_complete());
    assert_eq!(budget.remaining_unacked(), 0);
    assert_eq!(budget.record_ack(1000, 10), 0);
}

#[tokio::test]
async fn actor_releases_send_budget_immediately_on_out_of_order_sack_without_double_release() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    let conn_flow = h.actor.conn_flow.clone();
    let stream_shared = h.actor.streams[&1].shared.clone();
    let base_conn = conn_flow.conn_budget.used();
    stream_shared.try_reserve_stream(200).unwrap();
    conn_flow.conn_budget.try_reserve(200).unwrap();
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'x'; 200]),
    });
    let t0 = Instant::now();
    h.actor.reliability.on_packet_sent(
        1,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from(vec![b'x'; 100]) }],
    );
    h.actor.reliability.on_packet_sent(
        2,
        t0,
        vec![Frame::Stream { stream_id: 1, offset: 100, data: Bytes::from(vec![b'x'; 100]) }],
    );
    // Out-of-order SACK for pn=2 immediately releases its 100B without HoL blocking on pn=1.
    let _ = h.actor.reliability.on_ack_received(7, 2, &[2], t0);
    h.actor.release_acked_send_budget();
    assert_eq!(conn_flow.conn_budget.used(), base_conn + 100);
    assert_eq!(stream_shared.budget.used(), 100);
    assert_eq!(h.actor.send_buffered_bytes, 100);
    // Prefix pn=1 arrives and releases the remaining 100B.
    let _ = h.actor.reliability.on_ack_received(7, 1, &[1], t0);
    h.actor.release_acked_send_budget();
    assert_eq!(conn_flow.conn_budget.used(), base_conn);
    assert_eq!(stream_shared.budget.used(), 0);
    assert_eq!(h.actor.send_buffered_bytes, 0);
    // Duplicate ACK for both packets releases 0.
    let _ = h.actor.reliability.on_ack_received(7, 2, &[1, 2], t0);
    h.actor.release_acked_send_budget();
    assert_eq!(conn_flow.conn_budget.used(), base_conn);
    assert_eq!(stream_shared.budget.used(), 0);
}

#[tokio::test]
async fn actor_stop_sending_releases_only_unacked_remainder_after_ooo_sack() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(5);
    let conn_flow = h.actor.conn_flow.clone();
    let stream_shared = h.actor.streams[&5].shared.clone();
    let base_conn = conn_flow.conn_budget.used();
    stream_shared.try_reserve_stream(300).unwrap();
    conn_flow.conn_budget.try_reserve(300).unwrap();
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 5,
        data: Bytes::from(vec![b'y'; 300]),
    });
    let t0 = Instant::now();
    h.actor.reliability.on_packet_sent(
        1,
        t0,
        vec![Frame::Stream { stream_id: 5, offset: 0, data: Bytes::from(vec![b'y'; 100]) }],
    );
    h.actor.reliability.on_packet_sent(
        2,
        t0,
        vec![Frame::Stream { stream_id: 5, offset: 100, data: Bytes::from(vec![b'y'; 200]) }],
    );
    // SACK pn=2 (200B) while pn=1 (100B) is still unacked.
    let _ = h.actor.reliability.on_ack_received(7, 2, &[2], t0);
    h.actor.release_acked_send_budget();
    assert_eq!(conn_flow.conn_budget.used(), base_conn + 100);
    assert_eq!(h.actor.send_buffered_bytes, 100);
    // StopSending must release exactly the remaining 100B, never double-releasing the 200B SACK.
    assert!(h.actor.handle_stop_sending(5));
    assert_eq!(conn_flow.conn_budget.used(), base_conn);
    assert_eq!(h.actor.send_buffered_bytes, 0);
}

#[tokio::test]
async fn actor_orphan_budget_releases_on_late_ack() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let s = h.actor.add_stream(9);
    h.actor.conn_flow.conn_budget.try_reserve(50).unwrap();
    h.actor.streams[&9].shared.try_reserve_stream(50).unwrap();
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 9,
        data: Bytes::from(vec![b'z'; 50]),
    });
    let st = h.actor.streams.get_mut(&9).unwrap();
    st.fin_sent = true;
    st.recv_stopped = true;
    drop(s);
    h.actor.retire_if_done(9);
    assert!(h.actor.orphan_budgets.contains_key(&9));
    let t0 = Instant::now();
    h.actor.reliability.on_packet_sent(
        10,
        t0,
        vec![Frame::Stream { stream_id: 9, offset: 0, data: Bytes::from(vec![b'z'; 50]) }],
    );
    let _ = h.actor.reliability.on_ack_received(7, 10, &[10], t0);
    h.actor.release_acked_send_budget();
    assert!(!h.actor.orphan_budgets.contains_key(&9));
    assert_eq!(h.actor.conn_flow.conn_budget.used(), 0);
    assert_eq!(h.actor.send_buffered_bytes, 0);
}

#[tokio::test]
async fn actor_stream_budget_dynamically_scales_with_active_stream_count() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s1 = h.actor.add_stream(1);
    let _s2 = h.actor.add_stream(2);
    assert_eq!(h.actor.streams[&1].shared.budget.limit(), SEND_CONN_FLOOR);

    h.actor.conn_flow.conn_budget.try_reserve(10).unwrap();
    h.actor.streams[&1].shared.try_reserve_stream(10).unwrap();
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'x'; 10]),
    });
    h.actor.maybe_sync_budget_activity();
    assert_eq!(h.actor.streams[&1].shared.budget.limit(), 2 * 1024 * 1024);

    h.actor.conn_flow.conn_budget.try_reserve(10).unwrap();
    h.actor.streams[&2].shared.try_reserve_stream(10).unwrap();
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 2,
        data: Bytes::from(vec![b'y'; 10]),
    });
    assert_eq!(h.actor.streams[&1].shared.budget.limit(), 1024 * 1024);
    assert_eq!(h.actor.streams[&2].shared.budget.limit(), 1024 * 1024);

    h.actor.handle_stop_sending(2);
    assert_eq!(h.actor.streams[&1].shared.budget.limit(), 2 * 1024 * 1024);
}

#[tokio::test]
async fn actor_stream_budget_respects_small_connection_budget() {
    let config =
        EndpointConfig { max_send_buffer_bytes: Some(128 * 1024), ..EndpointConfig::default() };
    let mut h = make_actor(config).await;
    let _s1 = h.actor.add_stream(1);
    let _s2 = h.actor.add_stream(2);
    assert_eq!(h.actor.streams[&1].shared.budget.limit(), SEND_CONN_FLOOR);
    h.actor.conn_flow.conn_budget.try_reserve(10).unwrap();
    h.actor.streams[&1].shared.try_reserve_stream(10).unwrap();
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from(vec![b'x'; 10]),
    });
    h.actor.maybe_sync_budget_activity();
    assert_eq!(h.actor.streams[&1].shared.budget.limit(), 128 * 1024);
    h.actor.conn_flow.conn_budget.try_reserve(10).unwrap();
    h.actor.streams[&2].shared.try_reserve_stream(10).unwrap();
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 2,
        data: Bytes::from(vec![b'y'; 10]),
    });
    assert_eq!(h.actor.streams[&1].shared.budget.limit(), 64 * 1024);
    assert_eq!(h.actor.streams[&2].shared.budget.limit(), 64 * 1024);
}

#[tokio::test]
async fn actor_window_probe_replies_with_reliable_limits() {
    let cfg = EndpointConfig { max_conn_recv_bytes: Some(2048), ..EndpointConfig::default() };
    let mut h = make_actor(cfg).await;
    let _s = h.actor.add_stream(1);
    let now = Instant::now();
    h.actor.flush_control_frames(now).await;
    let initial = recv_packet(&h.peer).await;
    assert!(initial.frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 2048 }));
    assert!(initial.frames.contains(&Frame::MaxData { max_offset: 2048 }));

    let before = h.actor.reliability.pending_ack_count();
    let probe = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::WindowProbe { stream_id: 1 }],
    };
    let mut eofs = Vec::new();
    let peer_addr = h.actor.peer_addr;
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&probe), &mut eofs, now).await;
    // RFC 9000 §13.2.1: STREAM_DATA_BLOCKED is ack-eliciting.
    assert!(h.actor.reliability.pending_ack_count() >= before);
    h.actor.flush_control_frames(now).await;
    let reply = recv_packet(&h.peer).await;
    assert!(reply.frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 2048 }));
    assert!(reply.frames.contains(&Frame::MaxData { max_offset: 2048 }));
}

#[tokio::test]
async fn actor_prev_span_threshold_unblocks_64k_deadlock_while_guarding_8b_probe() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let t0 = Instant::now();
    let peer_addr = h.actor.peer_addr;
    let mut eofs = Vec::new();
    // Simulate a connection whose initial advertised window was clamped to 64 KiB under contention.
    h.actor.recv_conn_window = RECV_CONN_FLOOR as u64;
    let first = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 0,
            data: Bytes::from_static(b"01234567"),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&first), &mut eofs, t0).await;
    let _stream = h.accept_rx.try_recv().unwrap();
    h.actor.flush_control_frames(t0).await;
    let adv = recv_packet(&h.peer).await;
    assert!(adv.frames.contains(&Frame::MaxData { max_offset: RECV_CONN_FLOOR as u64 }));
    assert!(
        adv.frames
            .contains(&Frame::MaxStreamData { stream_id: 1, max_offset: RECV_STREAM_FLOOR as u64 })
    );

    // Even after recv_conn_window expands to 2 MiB, an 8B probe must NOT trigger premature growth.
    h.actor.recv_conn_window = AUTO_TUNE_BASE_BYTES as u64;
    h.actor.refresh_recv_advertisements();
    assert_eq!(h.actor.pop_pending_control_frame(), None);

    // Once the peer consumes half of the advertised 64 KiB span (e.g. 40 KiB arrived while tail of
    // the first 64 KiB was lost under 10% packet loss), MaxData/MaxStreamData must advertise 2 MiB.
    let half_plus = Packet {
        header: PacketHeader { cid: 7, pn: 2 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 8,
            data: Bytes::from(vec![b'a'; 40 * 1024]),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&half_plus), &mut eofs, t0).await;
    let mut frames = Vec::new();
    while let Some(frame) = h.actor.pop_pending_control_frame() {
        frames.push(frame);
    }
    assert!(frames.contains(&Frame::MaxData { max_offset: AUTO_TUNE_BASE_BYTES as u64 }));
    assert!(
        frames.contains(&Frame::MaxStreamData {
            stream_id: 1,
            max_offset: AUTO_TUNE_BASE_BYTES as u64,
        })
    );
}

#[tokio::test]
async fn actor_fast_reader_stays_recv_active_and_discarded_stream_does_not_inflate_auto_tune() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let t0 = Instant::now();
    let peer_addr = h.actor.peer_addr;
    let mut eofs = Vec::new();

    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 0,
            data: Bytes::from(vec![b'x'; 1024]),
        }],
    };
    feed_datagram(&mut h.actor, peer_addr, encode_pkt(&pkt), &mut eofs, t0).await;
    let mut stream = h.accept_rx.try_recv().unwrap();
    // Fast reader drains all unread bytes BEFORE maybe_sync_budget_activity runs.
    let mut buf = [0u8; 1024];
    stream.read_exact(&mut buf).await.unwrap();
    h.actor.process_stream_credits();
    assert_eq!(h.actor.conn_unread_bytes, 0);
    h.actor.maybe_sync_budget_activity();
    assert!(h.actor.recv_tier.is_active(), "fast reader must still activate recv_tier");

    // Dropping a stream with a huge unread backlog must not inflate recv_auto_tune.
    h.actor.recv_conn_window = (AUTO_TUNE_BASE_BYTES * 2) as u64;
    let chunk = Bytes::from(vec![b'y'; 32 * 1024]);
    let mut stream2 = None;
    for i in 0..48u64 {
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 2 + i },
            frames: vec![Frame::Stream {
                stream_id: 4,
                offset: i * 32 * 1024,
                data: chunk.clone(),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&pkt), &mut eofs, t0).await;
        if stream2.is_none() {
            stream2 = Some(h.accept_rx.try_recv().unwrap());
        }
    }
    let before_target = h.actor.recv_auto_tune.target();
    drop(stream2);
    h.actor.process_dropped_streams();
    assert_eq!(
        h.actor.recv_auto_tune.target(),
        before_target,
        "discarded unread data must not inflate recv_auto_tune"
    );
}

#[tokio::test]
async fn sixty_five_handshaked_idle_conns_never_overcommit_recv_pool_or_revoke_max_data() {
    let config = EndpointConfig::default();
    let pool = BudgetPool::new(&config);
    let recv_pool_cap = pool.snapshot().recv_pool;
    assert_eq!(recv_pool_cap, 128 * 1024 * 1024, "default recv pool is 128 MiB");

    let sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let peer_addr = sock.local_addr().unwrap();
    let mut actors = Vec::with_capacity(65);
    let mut total_advertised: u64 = 0;

    for i in 1..=65u64 {
        let (_pkt_tx, pkt_rx) = mpsc::channel(4);
        let (hs_tx, _hs_rx) = oneshot::channel();
        let (actor, ..) = ConnectionActor::build(
            (i, peer_addr),
            ConnectionIngress {
                socket: sock.clone(),
                listen_sockets: [Some(sock.clone()), None],
                cur_socket_idx: 0,
                pkt_rx,
                recv_error: Arc::default(),
                recv_error_notify: Arc::new(tokio::sync::Notify::new()),
                batch_pool: new_batch_pool(),
                quic_role: QuicRoleInit::Client {
                    server_name: "localhost".to_owned(),
                    tls_config: default_client_tls_config(),
                    initial_dcid: ConnectionId::from_u64(i),
                    handshake_tx: hs_tx,
                },
            },
            config.clone(),
            (true, false),
            pool.clone(),
        )
        .unwrap();
        assert_eq!(actor.sent_max_data, actor.recv_reserved as u64);
        total_advertised += actor.sent_max_data;
        actors.push(actor);
    }

    assert_eq!(
        total_advertised,
        pool.recv_reserved() as u64,
        "total initial_max_data across 65 idle conns must match reserved pool credits"
    );
    assert!(
        total_advertised <= recv_pool_cap as u64,
        "65 newly handshaked connections committed {total_advertised}B > recv_pool {recv_pool_cap}B"
    );

    // RFC 9000 §4.1: shrinking recv_conn_window must NEVER revoke an already-advertised MAX_DATA.
    let first = &mut actors[0];
    let prev_max_data = first.sent_max_data;
    assert!(prev_max_data > RECV_CONN_FLOOR as u64);
    first.recv_conn_window = RECV_CONN_FLOOR as u64;
    first.reconcile_recv_reservation();
    first.pending_max_data = true;
    let frame = first.pop_pending_control_frame().unwrap();
    assert_eq!(
        frame,
        Frame::MaxData { max_offset: prev_max_data },
        "MAX_DATA must never decrease on shrink"
    );
    assert_eq!(first.sent_max_data, prev_max_data);
    assert_eq!(first.recv_reserved as u64, prev_max_data);

    // Dropping all 65 actors returns 100% of reserved credits to BudgetPool.
    drop(actors);
    assert_eq!(pool.recv_reserved(), 0, "all recv reservations must be released on drop");
}
