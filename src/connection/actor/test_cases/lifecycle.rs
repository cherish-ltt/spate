use std::sync::atomic::AtomicBool;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::protocol::MAX_CLOSE_REASON_LEN;

#[tokio::test]
async fn actor_commands_streams_flush_and_close() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let (tx, rx) = oneshot::channel();
    assert!(!h.actor.handle_cmd(ConnCmd::OpenStream { stream_id: 1, reply: tx }).await);
    let _stream = rx.await.unwrap().unwrap();
    let (tx, rx) = oneshot::channel();
    h.actor.handle_cmd(ConnCmd::OpenStream { stream_id: 1, reply: tx }).await;
    assert_eq!(rx.await.unwrap().unwrap_err().kind(), io::ErrorKind::AlreadyExists);

    h.actor.config.max_concurrent_streams = 1;
    let (tx, rx) = oneshot::channel();
    h.actor.handle_cmd(ConnCmd::OpenStream { stream_id: 2, reply: tx }).await;
    assert!(rx.await.unwrap().is_err());
    h.actor.config.max_concurrent_streams = 1024;

    let (tx, rx) = oneshot::channel();
    h.actor.handle_cmd(ConnCmd::Flush { reply: tx }).await;
    rx.await.unwrap().unwrap();

    let pn = h.actor.reliability.alloc_pn();
    h.actor.reliability.on_packet_sent(
        pn,
        Instant::now(),
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"z") }],
    );
    let (tx, rx) = oneshot::channel();
    h.actor.handle_cmd(ConnCmd::Flush { reply: tx }).await;
    assert!(!h.actor.flush_waiters.is_empty());
    h.actor.reliability.inflight_packets.clear();
    h.actor.maybe_notify_flush_waiters();
    rx.await.unwrap().unwrap();

    let (tx, rx) = oneshot::channel();
    let over_limit = h
        .actor
        .handle_cmd(ConnCmd::Close {
            error_code: 3,
            reason: Bytes::from(vec![b'x'; MAX_CLOSE_REASON_LEN + 1]),
            reply: tx,
        })
        .await;
    assert!(!over_limit);
    assert_eq!(rx.await.unwrap().unwrap_err().kind(), io::ErrorKind::InvalidInput);
    assert!(h.actor.metrics.close_reason.get().is_none());

    let pn2 = h.actor.reliability.alloc_pn();
    h.actor.reliability.on_packet_sent(
        pn2,
        Instant::now(),
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"y") }],
    );
    let (tx, rx) = oneshot::channel();
    h.actor.handle_cmd(ConnCmd::Flush { reply: tx }).await;
    h.actor.terminate_actor(CloseInfo::EndpointClosed);
    assert_eq!(rx.await.unwrap().unwrap_err().kind(), io::ErrorKind::ConnectionAborted);

    let (tx, rx) = oneshot::channel();
    let closed = h
        .actor
        .handle_cmd(ConnCmd::Close { error_code: 3, reason: Bytes::from_static(b"bye"), reply: tx })
        .await;
    assert!(closed);
    rx.await.unwrap().unwrap();
    assert_eq!(h.actor.metrics.close_reason.get(), Some(&CloseInfo::EndpointClosed));
    let pkt = recv_packet(&h.peer).await;
    assert!(matches!(pkt.frames.as_slice(), [Frame::ConnectionClose { error_code: 3, .. }]));

    let mut h_filt = make_actor(EndpointConfig {
        outbound_filter: Some(Arc::new(|_, _| false)),
        ..EndpointConfig::default()
    })
    .await;
    h_filt.actor.send_close_packet(1, Bytes::from_static(b"drop"), Instant::now()).await.unwrap();
    assert_eq!(h_filt.actor.metrics.snapshot().packets_sent, 0);

    let mut h_conn = make_actor(EndpointConfig::default()).await;
    h_conn.actor.socket.connect(h_conn.actor.peer_addr).await.unwrap();
    h_conn.actor.is_connected = true;
    h_conn.actor.send_close_packet(9, Bytes::from_static(b"conn"), Instant::now()).await.unwrap();
    assert!(matches!(
        recv_packet(&h_conn.peer).await.frames.as_slice(),
        [Frame::ConnectionClose { error_code: 9, .. }]
    ));
}

#[tokio::test]
async fn actor_migrate_socket_readers_forward_packets() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let new_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let new_addr = new_socket.local_addr().unwrap();
    let (tx, rx) = oneshot::channel();
    h.actor
        .handle_cmd(ConnCmd::MigrateSocket { new_socket: Arc::new(new_socket), reply: tx })
        .await;
    rx.await.unwrap().unwrap();
    assert!(h.actor.own_socket);
    let cid = h.actor.cid;
    let _pkt_tx = h.pkt_tx;
    let mut peer_addr_rx = h.peer_addr_rx;
    let mut accept_rx = h.accept_rx;
    let cmd_tx = h.cmd_tx;
    let handle = tokio::spawn(h.actor.run());

    // Wrong CID is ignored; valid CID stream packet is received directly via own_socket.
    h.peer
        .send_to(
            &encode_pkt(&Packet { header: PacketHeader { cid: cid + 1, pn: 1 }, frames: vec![] }),
            new_addr,
        )
        .await
        .unwrap();
    h.peer
        .send_to(
            &encode_pkt(&Packet {
                header: PacketHeader { cid, pn: 2 },
                frames: vec![Frame::Stream {
                    stream_id: 1,
                    offset: 0,
                    data: Bytes::from_static(b"hi"),
                }],
            }),
            new_addr,
        )
        .await
        .unwrap();
    let mut st =
        tokio::time::timeout(Duration::from_secs(1), accept_rx.recv()).await.unwrap().unwrap();
    let mut buf = [0u8; 2];
    st.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"hi");

    // Force failed connect so migrated socket takes the unconnected recv_buf_from branch.
    let v6_sock = UdpSocket::bind("[::1]:0").await.unwrap();
    let v6_addr = v6_sock.local_addr().unwrap();
    let (tx, rx) = oneshot::channel();
    cmd_tx.send(ConnCmd::MigrateSocket { new_socket: Arc::new(v6_sock), reply: tx }).await.unwrap();
    rx.await.unwrap().unwrap();
    let raw_v6 = UdpSocket::bind("[::1]:0").await.unwrap();
    let raw_v6_addr = raw_v6.local_addr().unwrap();
    raw_v6
        .send_to(
            &encode_pkt(&Packet {
                header: PacketHeader { cid, pn: 4 },
                frames: vec![Frame::WindowProbe { stream_id: 0 }],
            }),
            v6_addr,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), peer_addr_rx.changed()).await.unwrap().unwrap();
    assert_eq!(*peer_addr_rx.borrow(), raw_v6_addr);

    let (tx, rx) = oneshot::channel();
    cmd_tx.send(ConnCmd::Close { error_code: 0, reason: Bytes::new(), reply: tx }).await.unwrap();
    rx.await.unwrap().unwrap();
    handle.await.unwrap();
}

#[tokio::test]
async fn actor_incoming_packets_migration_streams_and_close() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let t0 = Instant::now();
    let src2: SocketAddr = "127.0.0.1:45678".parse().unwrap();
    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"hi") }],
    };
    let mut eofs = Vec::new();
    assert_eq!(
        feed_datagram(&mut h.actor, src2, Bytes::from_static(b"bad"), &mut eofs, t0).await,
        (false, false, 0)
    );
    let (saw_ooo, closed, _) =
        feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
    assert!(!closed);
    assert!(!saw_ooo);
    assert_eq!(h.actor.peer_addr, src2);
    assert_eq!(h.actor.metrics.snapshot().migrations, 1);
    assert!(h.actor.reliability.has_pending_acks());
    let mut stream = h.accept_rx.try_recv().unwrap();
    let mut buf = [0u8; 2];
    stream.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"hi");

    h.actor.closed_streams.insert(1, u64::MAX);
    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 2 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 2, data: Bytes::from_static(b"x") }],
    };
    let (_, closed, _) = feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
    assert!(!closed);

    h.actor.recv_conn_window = 1;
    let before = h.actor.reliability.pending_ack_count();
    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 3 },
        frames: vec![Frame::Stream {
            stream_id: 4,
            offset: 10,
            data: Bytes::from_static(b"toolong"),
        }],
    };
    let (saw_ooo, _, _) = feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
    assert!(!saw_ooo);
    assert_eq!(h.actor.reliability.pending_ack_count(), before);
    let s2 = h.accept_rx.try_recv().unwrap();
    drop(s2);

    h.actor.config.max_concurrent_streams = 1;
    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 4 },
        frames: vec![Frame::Stream { stream_id: 8, offset: 0, data: Bytes::from_static(b"z") }],
    };
    let (saw_ooo, _, _) = feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
    assert!(!saw_ooo);
    assert_eq!(h.actor.reliability.pending_ack_count(), before);
    assert!(h.accept_rx.try_recv().is_err());

    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 5 },
        frames: vec![Frame::ConnectionClose { error_code: 0, reason: Bytes::new() }],
    };
    let (saw_ooo, closed, _) =
        feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
    assert!(closed);
    assert!(!saw_ooo);

    h.actor.config.max_concurrent_streams = 1024;
    h.actor.recv_conn_window = 4096;
    let pkt = Packet {
        header: PacketHeader { cid: 7, pn: 6 },
        frames: vec![Frame::Stream { stream_id: 4, offset: 0, data: Bytes::from_static(b"ok") }],
    };
    feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
    assert!(h.actor.streams.get(&4).unwrap().app_tx.is_none());

    let st = h.actor.streams.get_mut(&1).unwrap();
    st.fin_sent = true;
    h.actor.retire_if_done(1);
    assert!(h.actor.streams.contains_key(&1));
    assert!(h.actor.streams.get(&1).unwrap().app_tx.is_some());
    h.actor.streams.get_mut(&1).unwrap().recv_buf.insert(2, Bytes::new());
    h.actor.retire_if_done(1);
    assert!(!h.actor.streams.contains_key(&1));
    assert!(h.actor.is_stream_closed(1));
    h.actor.retire_if_done(999);
}

#[tokio::test]
async fn peer_close_preserves_rtt_from_the_last_ack_batch() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let actor = &mut h.actor;
    let sent = Instant::now() - Duration::from_millis(10);
    let frame = Frame::MaxData { max_offset: actor.sent_max_data };
    let pn = actor.emit_packet(vec![frame], sent).await;
    let reply = Packet {
        header: PacketHeader { cid: actor.cid, pn: 1 },
        frames: vec![
            Frame::ack_from_pns(pn, 0, &[pn]),
            Frame::ConnectionClose { error_code: 0, reason: Bytes::new() },
        ],
    };
    let batch = vec![InboundDatagram {
        src_addr: actor.peer_addr,
        socket_idx: actor.cur_socket_idx,
        connected: false,
        datagram: bytes::BytesMut::from(encode_pkt(&reply).as_ref()),
    }];
    let mut ack_timer_armed = false;
    assert!(actor.handle_pkt_batch(batch, &mut ack_timer_armed).await);
    let stats = actor.metrics.snapshot();
    assert!(stats.min_rtt_us >= 10_000);
    assert_eq!(stats.min_rtt_us, stats.srtt_us);
    assert_eq!(stats.inflight_bytes, 0);
}

#[tokio::test]
async fn keep_alive_reuses_credit_samples_rtt_and_rechecks_activity() {
    let interval = Duration::from_secs(2);
    let mut h = make_actor(EndpointConfig {
        keep_alive_interval: Some(interval),
        ..EndpointConfig::default()
    })
    .await;
    let actor = &mut h.actor;
    actor.conn_bytes_read = 1234;
    actor.pending_max_data = true;
    let advertised = actor.pop_pending_control_frame().unwrap();
    let start = actor.last_activity;
    let due = start + interval;
    assert_eq!(actor.keep_alive_deadline(), Some(due));
    assert!(!actor.handle_loss_timer(due).await);
    let probe = recv_packet(&h.peer).await;
    assert_eq!(probe.frames, [advertised]);
    assert!(actor.metrics.snapshot().inflight_bytes > 0);
    assert_eq!(actor.last_activity, start);
    assert_eq!(actor.keep_alive_deadline(), None, "在途报文交由丢包恢复，不叠加探测");

    let rtt = Duration::from_millis(20);
    let pn = probe.header.pn;
    let ack = Packet {
        header: PacketHeader { cid: actor.cid, pn: 1 },
        frames: vec![Frame::ack_from_pns(pn, 0, &[pn])],
    };
    let peer = actor.peer_addr;
    feed_datagram(actor, peer, encode_pkt(&ack), &mut Vec::new(), due + rtt).await;
    assert_eq!(actor.reliability.srtt(), Some(rtt));
    assert_eq!(actor.keep_alive_deadline(), Some(due + rtt + interval));

    // 旧定时器提前唤醒时，近期 ACK 应推迟探测；两种时限均过期时优先回收。
    assert!(!actor.handle_loss_timer(due + interval).await);
    assert!(actor.handle_loss_timer(due + rtt + actor.config.idle_timeout.unwrap()).await);
    assert_eq!(actor.metrics.snapshot().packets_sent, 1);
    assert_eq!(actor.metrics.close_reason.get(), Some(&CloseInfo::IdleTimeout));
}

#[tokio::test]
async fn actor_run_loop_pto_ack_timer_and_pending_drain() {
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = peer.local_addr().unwrap();
    let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let (pkt_tx, pkt_rx) = mpsc::channel(16);
    let drop_first = Arc::new(AtomicBool::new(true));
    let df = drop_first.clone();
    let config = EndpointConfig {
        rto: Duration::from_millis(20),
        ack_delay: Duration::from_millis(10),
        ack_batch_threshold: 1000,
        outbound_filter: Some(Arc::new(move |pkt, _| {
            !(pkt.frames.iter().any(|f| matches!(f, Frame::Stream { .. }))
                && df.swap(false, Ordering::Relaxed))
        })),
        ..EndpointConfig::default()
    };
    let cid42 = ConnectionId::from_u64(42);
    let (hs_tx, _hs_rx) = oneshot::channel();
    let (
        mut actor,
        peer_addr_rx,
        cmd_tx,
        accept_stream_rx,
        accept_uni_rx,
        negotiated_alpn,
        metrics,
    ) = ConnectionActor::build(
        (42, peer_addr),
        ConnectionIngress {
            socket: socket.clone(),
            listen_sockets: [Some(socket), None],
            cur_socket_idx: 0,
            pkt_rx,
            recv_error: Arc::default(),
            recv_error_notify: Arc::new(tokio::sync::Notify::new()),
            batch_pool: new_batch_pool(),
            quic_role: QuicRoleInit::Client {
                server_name: "localhost".to_owned(),
                tls_config: default_client_tls_config(),
                initial_dcid: cid42,
                handshake_tx: hs_tx,
            },
        },
        config.clone(),
        (false, false),
        BudgetPool::new(&config),
    )
    .unwrap();
    actor.quic.install_test_1rtt_keys(cid42);
    let actor_handle = tokio::spawn(actor.run());
    let conn = Connection {
        inner: Arc::new(ConnectionInner {
            cid: 42,
            peer_addr_rx,
            cmd_tx,
            accept_stream_rx: tokio::sync::Mutex::new(accept_stream_rx),
            accept_uni_rx: tokio::sync::Mutex::new(accept_uni_rx),
            negotiated_alpn,
            metrics,
            actor_handle,
        }),
    };
    let mut stream = conn.open_stream(0).await.unwrap();
    stream.write_all(b"pto-data").await.unwrap();
    stream.finish().await.unwrap();
    let flush_conn = conn.clone();
    let flush_task = tokio::spawn(async move { flush_conn.flush().await });
    let mut acked = false;
    for ack_pn in 100u64..120 {
        let pkt = recv_packet_for(&peer, false).await;
        let is_stream = pkt.frames.iter().any(|f| matches!(f, Frame::Stream { .. }));
        let ack = Packet {
            header: PacketHeader { cid: 42, pn: ack_pn },
            frames: vec![Frame::ack_from_pns(pkt.header.pn, 0, &[pkt.header.pn])],
        };
        pkt_tx
            .send(vec![InboundDatagram {
                src_addr: peer_addr,
                socket_idx: 0,
                connected: false,
                datagram: bytes::BytesMut::from(encode_pkt_for(&ack, false).as_ref()),
            }])
            .await
            .unwrap();
        if is_stream {
            acked = true;
        }
        if acked && conn.stats().packets_retransmitted >= 1 {
            break;
        }
    }
    let res = tokio::time::timeout(Duration::from_secs(2), flush_task).await.unwrap().unwrap();
    res.unwrap();
    assert!(conn.stats().packets_retransmitted >= 1);

    let stream_pkt = Packet {
        header: PacketHeader { cid: 42, pn: 200 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"in") }],
    };
    pkt_tx
        .send(vec![InboundDatagram {
            src_addr: peer_addr,
            socket_idx: 0,
            connected: false,
            datagram: bytes::BytesMut::from(encode_pkt_for(&stream_pkt, false).as_ref()),
        }])
        .await
        .unwrap();
    let ack = recv_packet_for(&peer, false).await;
    assert!(matches!(ack.frames[0], Frame::Ack { largest_acked: 200, .. }));
    drop(conn);

    // Drain ready_send_streams at loop start then exit when cmd channel closes.
    let mut h = make_actor(EndpointConfig::default()).await;
    let _s = h.actor.add_stream(1);
    h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
        stream_id: 1,
        data: Bytes::from_static(b"drain"),
    });
    let ActorHarness { actor, peer, cmd_tx, .. } = h;
    let handle = tokio::spawn(actor.run());
    drop(cmd_tx);
    let pkt = recv_packet(&peer).await;
    assert!(matches!(pkt.frames[0], Frame::Stream { .. }));
    handle.await.unwrap();
}

#[tokio::test]
async fn actor_drop_closes_budgets_and_wakes_blocked_writer() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let mut stream = h.actor.add_stream(1);
    let conn_flow = h.actor.conn_flow.clone();
    let stream_shared = h.actor.streams[&1].shared.clone();
    let metrics = h.actor.metrics.clone();
    conn_flow.conn_budget.try_reserve(conn_flow.conn_budget.limit()).unwrap();
    stream_shared.try_reserve_stream(stream_shared.budget.limit()).unwrap();

    let pn = h.actor.reliability.alloc_pn();
    h.actor.reliability.on_packet_sent(
        pn,
        Instant::now(),
        vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"pending") }],
    );
    let (tx, mut rx) = oneshot::channel();
    h.actor.handle_cmd(ConnCmd::Flush { reply: tx }).await;
    assert!(rx.try_recv().is_err());

    let writer = tokio::spawn(async move { stream.write_all(b"blocked").await });
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!writer.is_finished(), "writer must block on exhausted budgets");

    let ActorHarness { actor, .. } = h;
    drop(actor);

    let err = tokio::time::timeout(Duration::from_secs(1), writer)
        .await
        .expect("blocked writer must wake when actor drops")
        .expect("writer task panicked")
        .expect_err("blocked writer must fail after actor drop");
    assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(rx.await.unwrap().unwrap_err().kind(), io::ErrorKind::ConnectionAborted);
    assert!(conn_flow.conn_budget.is_closed());
    assert!(stream_shared.budget.is_closed());
    assert!(stream_shared.stopped.load(Ordering::Acquire));
    assert_eq!(metrics.close_reason.get(), Some(&CloseInfo::ActorStopped));
}

#[tokio::test]
async fn dropped_first_handshake_done_retransmits_reliably_until_acked() {
    let mut h =
        make_actor(EndpointConfig { rto: Duration::from_millis(20), ..EndpointConfig::default() })
            .await;
    let actor = &mut h.actor;
    actor.is_server = true;
    actor.quic.is_server = true;
    actor.quic.handshake_done_to_send = true;
    actor.quic.handshake_done_acked = false;

    let t0 = Instant::now();
    // 1. Server sends initial 1-RTT packet carrying HANDSHAKE_DONE; simulate drop by NOT ACKing.
    actor.flush_pending_acks(t0).await;
    assert!(!actor.quic.handshake_done_to_send, "first HANDSHAKE_DONE emitted");
    assert!(!actor.quic.handshake_done_acked, "not yet ACKed");
    assert_eq!(
        actor.reliability.inflight_len(),
        1,
        "HANDSHAKE_DONE packet must be tracked inflight"
    );
    let first_pn = *actor.reliability.inflight_packets.keys().next().unwrap();
    assert!(actor.reliability.inflight_packets[&first_pn].has_handshake_done);
    // Drain the dropped UDP datagram from peer socket.
    let mut raw = [0u8; 2048];
    let _ = h.peer.recv_from(&mut raw).await.unwrap();

    // 2. PTO expires -> ReliabilityState signals handshake_done_lost -> actor retransmits it.
    let t1 = t0 + Duration::from_millis(100);
    assert!(!actor.handle_loss_timer(t1).await);
    assert!(!actor.quic.handshake_done_acked, "still awaiting ACK after retransmit");
    let mut raw2 = [0u8; 2048];
    let (n2, _) = tokio::time::timeout(Duration::from_secs(1), h.peer.recv_from(&mut raw2))
        .await
        .expect("retransmitted HANDSHAKE_DONE packet must arrive")
        .unwrap();
    assert!(n2 > 0);
    let (&second_pn, _) = actor
        .reliability
        .inflight_packets
        .iter()
        .find(|&(&pn, e)| pn > first_pn && e.has_handshake_done)
        .expect("retransmitted HANDSHAKE_DONE packet must be tracked inflight with fresh PN");

    // 3. Peer ACKs the retransmitted packet -> server marks HANDSHAKE_DONE acknowledged.
    let ack = Packet {
        header: PacketHeader { cid: actor.cid, pn: 1 },
        frames: vec![Frame::ack_from_pns(second_pn, 0, &[second_pn])],
    };
    let peer_addr = actor.peer_addr;
    feed_datagram(
        actor,
        peer_addr,
        encode_pkt(&ack),
        &mut Vec::new(),
        t1 + Duration::from_millis(5),
    )
    .await;
    assert!(actor.quic.handshake_done_acked, "ACK must confirm HANDSHAKE_DONE delivery");
    assert!(!actor.quic.has_tls_state(), "QuicTlsConn must remain released after confirmation");
}

#[tokio::test]
async fn ten_thousand_bidi_and_uni_streams_compact_closed_watermark_without_leak() {
    let mut h =
        make_actor(EndpointConfig { max_concurrent_streams: 16, ..EndpointConfig::default() })
            .await;
    let actor = &mut h.actor;

    // Open and fully retire 10,000 streams across all 4 QUIC stream ID classes (0, 1, 2, 3):
    // 2,500 client bidi (0,4,..), 2,500 server bidi (1,5,..),
    // 2,500 client uni (2,6,..), 2,500 server uni (3,7,..).
    for i in 0..2_500u64 {
        let base = i * 4;
        // 1. Client bidi & Server bidi
        for bidi_id in [base, base + 1] {
            let s = actor.add_stream(bidi_id);
            drop(s);
            let st = actor.streams.get_mut(&bidi_id).unwrap();
            st.fin_sent = true;
            st.peer_fin_seen = true;
            st.recv_stopped = true;
            st.send_budget = None;
            actor.retire_if_done(bidi_id);
        }
        // 2. Peer-initiated uni (recv-only, exercises add_recv_uni_stream without forget(send))
        let recv_uni_id = base + 2;
        let uni_rx = actor.add_recv_uni_stream(recv_uni_id);
        drop(uni_rx);
        let st = actor.streams.get_mut(&recv_uni_id).unwrap();
        st.peer_fin_seen = true;
        st.recv_stopped = true;
        actor.retire_if_done(recv_uni_id);

        // 3. Locally-initiated uni (send-only, exercises add_send_uni_stream)
        let send_uni_id = base + 3;
        let uni_tx = actor.add_send_uni_stream(send_uni_id);
        drop(uni_tx);
        let st = actor.streams.get_mut(&send_uni_id).unwrap();
        st.fin_sent = true;
        st.send_budget = None;
        actor.retire_if_done(send_uni_id);
    }

    assert!(actor.streams.is_empty(), "all 10,000 streams must be retired");
    assert_eq!(
        actor.closed_streams.len(),
        0,
        "all 10,000 settled stream IDs must be compacted into closed_watermark"
    );
    for class in 0..4usize {
        assert_eq!(actor.closed_watermark[class], 2_500 * 4 + class as u64);
        assert!(actor.is_stream_closed(class as u64));
        assert!(actor.is_stream_closed(2_499 * 4 + class as u64));
        assert!(!actor.is_stream_closed(2_500 * 4 + class as u64));
    }
}
