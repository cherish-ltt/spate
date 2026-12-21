use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use spate_udp::{Endpoint, EndpointConfig, Frame, Packet, PacketHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::sync::Barrier;
use tokio::time::timeout;

async fn ipv6_supported() -> bool {
    match UdpSocket::bind("[::]:0").await {
        Ok(_) => true,
        Err(e) if e.kind() == io::ErrorKind::AddrNotAvailable => {
            println!("skipping IPv6 test: {e}");
            false
        },
        Err(e) => panic!("unexpected IPv6 bind error: {e}"),
    }
}

fn test_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

async fn read_server_stream(srv_conn: spate_udp::Connection) -> (u64, Vec<u8>) {
    let mut stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
        .await
        .expect("accept stream timed out")
        .expect("stream accepted");
    let mut data = Vec::new();
    timeout(Duration::from_secs(2), stream.read_to_end(&mut data))
        .await
        .expect("read timed out")
        .expect("read stream");
    (srv_conn.cid(), data)
}

#[tokio::test]
async fn dual_stack_binds_same_port_and_serves_v4_and_v6_clients() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = test_config();
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone())
        .await
        .expect("dual-stack bind");
    let addrs = server.local_addrs().expect("local addrs");
    assert_eq!(addrs.len(), 2);
    assert!(addrs[0].is_ipv4());
    assert!(addrs[1].is_ipv6());
    assert_eq!(addrs[0].port(), addrs[1].port());
    assert_eq!(server.local_addr().unwrap(), addrs[0]);

    let client4 = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let client6 = Endpoint::bind_with_config("[::1]:0", cfg).await.unwrap();
    let conn4 = client4.connect(addrs[0], 101).await.unwrap();
    let conn6 = client6.connect(addrs[1], 102).await.unwrap();

    let mut s4 = conn4.open_stream(1).await.unwrap();
    s4.write_all(b"hello-v4").await.unwrap();
    s4.finish().await.unwrap();
    let mut s6 = conn6.open_stream(1).await.unwrap();
    s6.write_all(b"hello-v6").await.unwrap();
    s6.finish().await.unwrap();

    let srv_a = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept a timed out")
        .expect("connection a");
    let srv_b = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept b timed out")
        .expect("connection b");
    let (cid_a, data_a) = read_server_stream(srv_a).await;
    let (cid_b, data_b) = read_server_stream(srv_b).await;
    let received = [(cid_a, data_a), (cid_b, data_b)];
    assert!(received.contains(&(101, b"hello-v4".to_vec())));
    assert!(received.contains(&(102, b"hello-v6".to_vec())));

    conn4.flush().await.unwrap();
    conn6.flush().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn dual_stack_shares_global_max_connections_limit() {
    if !ipv6_supported().await {
        return;
    }
    let cfg =
        EndpointConfig { max_connections: 1, log_migrations: false, ..EndpointConfig::default() };
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();

    let client4 = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let client6 = Endpoint::bind_with_config("[::1]:0", cfg).await.unwrap();
    let conn4 = client4.connect(addrs[0], 201).await.unwrap();
    let mut s4 = conn4.open_stream(1).await.unwrap();
    s4.write_all(b"first").await.unwrap();
    let _srv = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("first accept timed out")
        .expect("first connection");

    let conn6 = client6.connect(addrs[1], 202).await.unwrap();
    let mut s6 = conn6.open_stream(1).await.unwrap();
    s6.write_all(b"second").await.unwrap();
    assert!(timeout(Duration::from_millis(200), server.accept()).await.is_err());
    server.close().await;
}

#[tokio::test]
async fn ipv6_only_rejects_ipv4_and_frees_ipv4_port() {
    if !ipv6_supported().await {
        return;
    }
    let server = Endpoint::bind_with_config("[::]:0", test_config()).await.unwrap();
    let server_addr = server.local_addr().unwrap();
    assert!(server_addr.is_ipv6());
    let port = server_addr.port();

    let v4_same_port = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let v4_ep = Endpoint::bind_with_config(v4_same_port, test_config()).await.unwrap();
    drop(v4_ep);

    let client4 = Endpoint::bind_with_config("127.0.0.1:0", test_config()).await.unwrap();
    let conn = client4.connect(v4_same_port, 301).await.unwrap();
    let mut s = conn.open_stream(1).await.unwrap();
    s.write_all(b"ipv4-to-v6-only").await.unwrap();
    assert!(timeout(Duration::from_millis(200), server.accept()).await.is_err());
    server.close().await;
}

#[tokio::test]
async fn invalid_listen_addresses_return_invalid_input() {
    let cases: [(&[&str], &str); 5] = [
        (&[], "at least one listen address"),
        (&["127.0.0.1:0", "127.0.0.1:0"], "at most one IPv4"),
        (&["[::1]:0", "[::1]:0"], "at most one IPv6"),
        (&["localhost:0"], "IP:port literal"),
        (&["[::ffff:127.0.0.1]:0"], "IPv4-mapped IPv6 listen address"),
    ];
    for (addrs, needle) in cases {
        let err = Endpoint::bind(addrs).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
        assert!(err.to_string().contains(needle), "unexpected error: {err}");
    }
}

#[tokio::test]
async fn connect_normalizes_ipv4_mapped_and_reports_missing_family() {
    let server = Endpoint::bind_with_config("127.0.0.1:0", test_config()).await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = Endpoint::bind_with_config("127.0.0.1:0", test_config()).await.unwrap();

    let mapped = SocketAddr::V6(std::net::SocketAddrV6::new(
        Ipv4Addr::LOCALHOST.to_ipv6_mapped(),
        server_addr.port(),
        0,
        0,
    ));
    let conn = client.connect(mapped, 401).await.unwrap();
    assert_eq!(conn.peer_addr(), server_addr);
    let mut s = conn.open_stream(1).await.unwrap();
    s.write_all(b"mapped").await.unwrap();
    s.finish().await.unwrap();
    let srv_conn = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timed out")
        .expect("connection");
    let (_, data) = read_server_stream(srv_conn).await;
    assert_eq!(data, b"mapped");
    conn.flush().await.unwrap();

    let v6_target = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 9);
    assert_eq!(
        client.connect(v6_target, 402).await.unwrap_err().kind(),
        io::ErrorKind::AddrNotAvailable
    );
    if ipv6_supported().await {
        let v6_client = Endpoint::bind_with_config("[::1]:0", test_config()).await.unwrap();
        let v4_target = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9);
        assert_eq!(
            v6_client.connect(v4_target, 403).await.unwrap_err().kind(),
            io::ErrorKind::AddrNotAvailable
        );
    }
    server.close().await;
}

#[tokio::test]
async fn cross_family_migration_updates_peer_and_ingress_socket() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = test_config();
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();
    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
    let conn = client.connect(addrs[0], 501).await.unwrap();
    let mut client_stream = conn.open_stream(1).await.unwrap();
    client_stream.write_all(b"before").await.unwrap();
    client_stream.finish().await.unwrap();
    conn.flush().await.unwrap();

    let srv_conn = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timed out")
        .expect("connection");
    let mut srv_stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
        .await
        .expect("accept stream timed out")
        .expect("stream");
    let mut before = Vec::new();
    srv_stream.read_to_end(&mut before).await.unwrap();
    assert_eq!(before, b"before");

    // A client that moves to IPv6 sends a valid packet with the same CID from a new v6 address.
    let raw_v6 = UdpSocket::bind("[::1]:0").await.unwrap();
    let new_addr = raw_v6.local_addr().unwrap();
    let mut encoded = bytes::BytesMut::new();
    Packet {
        header: PacketHeader { cid: 501, pn: 100 },
        frames: vec![Frame::Stream {
            stream_id: 2,
            offset: 0,
            data: bytes::Bytes::from_static(b"after"),
        }],
    }
    .encode(&mut encoded)
    .unwrap();
    raw_v6.send_to(&encoded, addrs[1]).await.unwrap();

    let mut srv_stream2 = timeout(Duration::from_secs(2), srv_conn.accept_stream())
        .await
        .expect("accept migrated stream timed out")
        .expect("migrated stream");
    let mut after = [0u8; 5];
    timeout(Duration::from_secs(2), srv_stream2.read_exact(&mut after))
        .await
        .expect("server read timed out")
        .unwrap();
    assert_eq!(&after, b"after");
    assert_eq!(srv_conn.peer_addr(), new_addr);
    assert!(srv_conn.stats().migrations >= 1);

    srv_stream2.write_all(b"reply-after").await.unwrap();
    let mut buf = [0u8; 2048];
    let mut got_reply = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let Ok(Ok((n, src))) = timeout(remaining, raw_v6.recv_from(&mut buf)).await else {
            break;
        };
        assert_eq!(src, addrs[1], "server reply must come from its IPv6 listen socket");
        let pkt = Packet::decode(&buf[..n]).unwrap();
        if pkt.frames.iter().any(
            |frame| matches!(frame, Frame::Stream { data, .. } if data.as_ref() == b"reply-after"),
        ) {
            got_reply = true;
            break;
        }
    }
    assert!(got_reply, "server reply did not arrive on the migrated IPv6 address");
    server.close().await;
}

#[tokio::test]
async fn same_cid_concurrent_first_arrival_creates_single_connection_and_accept() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = test_config();
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();
    let client4 = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let client6 = Endpoint::bind_with_config("[::1]:0", cfg).await.unwrap();
    let conn4 = client4.connect(addrs[0], 777).await.unwrap();
    let conn6 = client6.connect(addrs[1], 777).await.unwrap();
    let mut s4 = conn4.open_stream(1).await.unwrap();
    let mut s6 = conn6.open_stream(2).await.unwrap();
    tokio::join!(
        async {
            s4.write_all(b"from-v4").await.unwrap();
            s4.finish().await.unwrap();
        },
        async {
            s6.write_all(b"from-v6").await.unwrap();
            s6.finish().await.unwrap();
        }
    );

    let srv_conn = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timed out")
        .expect("connection");
    assert_eq!(srv_conn.cid(), 777);
    assert!(timeout(Duration::from_millis(150), server.accept()).await.is_err());

    let mut received = Vec::new();
    for _ in 0..2 {
        let mut stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
            .await
            .expect("accept stream timed out")
            .expect("stream");
        let mut data = Vec::new();
        timeout(Duration::from_secs(2), stream.read_to_end(&mut data))
            .await
            .expect("read timed out")
            .unwrap();
        received.push((stream.stream_id(), data));
    }
    received.sort_by_key(|(id, _)| *id);
    assert_eq!(received, vec![(1, b"from-v4".to_vec()), (2, b"from-v6".to_vec())]);
    server.close().await;
}

#[tokio::test]
async fn close_is_idempotent_and_releases_listen_sockets() {
    if !ipv6_supported().await {
        return;
    }
    let ep = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], test_config()).await.unwrap();
    let addrs = ep.local_addrs().unwrap();
    ep.close().await;
    ep.close().await;
    assert_eq!(ep.connect(addrs[0], 1).await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert!(ep.accept().await.is_none());

    let rebound = Endpoint::bind_with_config(addrs.as_slice(), test_config())
        .await
        .expect("close must release all listen sockets");
    drop(rebound);
    let mut rebound_after_drop = None;
    for _ in 0..100 {
        tokio::task::yield_now().await;
        if let Ok(ep) = Endpoint::bind_with_config(addrs.as_slice(), test_config()).await {
            rebound_after_drop = Some(ep);
            break;
        }
    }
    let rebound_after_drop = rebound_after_drop.expect("drop must release all listen sockets");
    rebound_after_drop.close().await;
}

#[tokio::test]
async fn dual_stack_migration_ping_pong_between_v4_and_v6() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = test_config();
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg).await.unwrap();
    let addrs = server.local_addrs().unwrap();
    let raw_v4 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let raw_v6 = UdpSocket::bind("[::1]:0").await.unwrap();
    let v4_addr = raw_v4.local_addr().unwrap();
    let v6_addr = raw_v6.local_addr().unwrap();
    let cid = 0x602_u64;

    let rounds = [
        (&raw_v4, addrs[0], addrs[0], &b"v4-first"[..], &b"ack-v4-1"[..]),
        (&raw_v6, addrs[1], addrs[1], &b"v6-second"[..], &b"ack-v6-1"[..]),
        (&raw_v4, addrs[0], addrs[0], &b"v4-third"[..], &b"ack-v4-2"[..]),
        (&raw_v6, addrs[1], addrs[1], &b"v6-fourth"[..], &b"ack-v6-2"[..]),
    ];

    let mut srv_conn = None;
    for (index, (raw, target, reply_src, payload, reply)) in rounds.into_iter().enumerate() {
        let pn = index as u64 + 1;
        let stream_id = index as u64 + 1;
        let pkt = Packet {
            header: PacketHeader { cid, pn },
            frames: vec![
                Frame::Stream { stream_id, offset: 0, data: Bytes::from_static(payload) },
                Frame::Stream { stream_id, offset: payload.len() as u64, data: Bytes::new() },
            ],
        };
        let mut encoded = BytesMut::new();
        pkt.encode(&mut encoded).unwrap();
        raw.send_to(&encoded, target).await.unwrap();
        let conn = match srv_conn.take() {
            Some(conn) => conn,
            None => timeout(Duration::from_secs(2), server.accept())
                .await
                .expect("accept timed out")
                .expect("connection"),
        };
        let mut srv_stream = timeout(Duration::from_secs(2), conn.accept_stream())
            .await
            .expect("accept stream timed out")
            .expect("stream");
        let mut data = Vec::new();
        timeout(Duration::from_secs(2), srv_stream.read_to_end(&mut data))
            .await
            .expect("server read timed out")
            .unwrap();
        assert_eq!(data, payload, "round {index}");
        let expected_peer = if index % 2 == 0 { v4_addr } else { v6_addr };
        assert_eq!(conn.peer_addr(), expected_peer, "round {index}");
        assert!(conn.stats().migrations >= index as u64, "round {index}");

        srv_stream.write_all(reply).await.unwrap();
        let mut buf = vec![0u8; 4096];
        let mut got_reply = false;
        timeout(Duration::from_secs(2), async {
            loop {
                let (n, src) = raw.recv_from(&mut buf).await.unwrap();
                assert_eq!(src, reply_src, "round {index} reply source");
                let pkt = Packet::decode(&buf[..n]).unwrap();
                if pkt.frames.iter().any(
                    |frame| matches!(frame, Frame::Stream { data, .. } if data.as_ref() == reply),
                ) {
                    got_reply = true;
                    break;
                }
            }
        })
        .await
        .expect("reply timed out");
        assert!(got_reply);
        srv_conn = Some(conn);
    }
    server.close().await;
}

#[tokio::test]
async fn dual_stack_many_raw_sockets_same_cid_creates_single_accept() {
    if !ipv6_supported().await {
        return;
    }
    const PER_FAMILY: usize = 8;
    const TOTAL: usize = PER_FAMILY * 2;
    let cfg = test_config();
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg).await.unwrap();
    let addrs = server.local_addrs().unwrap();
    let cid = 0x603_u64;
    let barrier = Arc::new(Barrier::new(TOTAL));

    let mut senders = Vec::new();
    for i in 0..TOTAL {
        let is_v6 = i >= PER_FAMILY;
        let target = addrs[usize::from(is_v6)];
        let bind_addr = if is_v6 { "[::1]:0" } else { "127.0.0.1:0" };
        let stream_id = i as u64 + 1;
        let payload = format!("raw-client-{i}").into_bytes();
        let barrier = barrier.clone();
        senders.push(tokio::spawn(async move {
            let sock = UdpSocket::bind(bind_addr).await.unwrap();
            barrier.wait().await;
            let pkt = Packet {
                header: PacketHeader { cid, pn: 1 },
                frames: vec![
                    Frame::Stream { stream_id, offset: 0, data: Bytes::copy_from_slice(&payload) },
                    Frame::Stream { stream_id, offset: payload.len() as u64, data: Bytes::new() },
                ],
            };
            let mut buf = BytesMut::new();
            pkt.encode(&mut buf).unwrap();
            sock.send_to(&buf, target).await.unwrap();
            (stream_id, payload, sock)
        }));
    }

    let srv_conn = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timed out")
        .expect("connection");
    assert_eq!(srv_conn.cid(), cid);
    assert!(timeout(Duration::from_millis(150), server.accept()).await.is_err());

    let mut received = Vec::new();
    for _ in 0..TOTAL {
        let mut stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
            .await
            .expect("accept stream timed out")
            .expect("stream");
        let mut data = Vec::new();
        timeout(Duration::from_secs(2), stream.read_to_end(&mut data))
            .await
            .expect("read timed out")
            .unwrap();
        received.push((stream.stream_id(), data));
    }
    received.sort_by_key(|(id, _)| *id);
    let mut expected: Vec<(u64, Vec<u8>)> =
        (0..TOTAL).map(|i| (i as u64 + 1, format!("raw-client-{i}").into_bytes())).collect();
    expected.sort_by_key(|(id, _)| *id);
    assert_eq!(received, expected);

    let mut keepalive = Vec::new();
    for sender in senders {
        let (_, _, sock) = sender.await.expect("sender task");
        keepalive.push(sock);
    }
    drop(keepalive);
    server.close().await;
}

#[tokio::test]
async fn dual_stack_concurrent_close_and_drop_release_sockets() {
    if !ipv6_supported().await {
        return;
    }
    let ep = Arc::new(
        Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], test_config()).await.unwrap(),
    );
    let addrs = ep.local_addrs().unwrap();
    let mut closers = Vec::new();
    for _ in 0..8 {
        let ep = ep.clone();
        closers.push(tokio::spawn(async move { ep.close().await }));
    }
    for closer in closers {
        closer.await.expect("close task");
    }
    assert_eq!(ep.connect(addrs[0], 1).await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert!(ep.accept().await.is_none());
    assert!(ep.local_addrs().unwrap().is_empty());

    for _ in 0..10 {
        let rebound = Endpoint::bind_with_config(addrs.as_slice(), test_config())
            .await
            .expect("rebind after close");
        assert_eq!(rebound.local_addrs().unwrap(), addrs);
        rebound.close().await;
    }

    let dropped = Endpoint::bind_with_config(addrs.as_slice(), test_config()).await.unwrap();
    drop(dropped);
    let mut rebound_after_drop = None;
    for _ in 0..500 {
        tokio::task::yield_now().await;
        if let Ok(ep) = Endpoint::bind_with_config(addrs.as_slice(), test_config()).await {
            rebound_after_drop = Some(ep);
            break;
        }
    }
    let rebound_after_drop = rebound_after_drop.expect("drop must release both listen sockets");
    rebound_after_drop.close().await;
}

#[tokio::test]
async fn dual_stack_bind_rollback_and_explicit_ports_and_reversed_order() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = test_config();
    let reversed = Endpoint::bind_with_config(["[::1]:0", "127.0.0.1:0"], cfg.clone())
        .await
        .expect("reversed order bind");
    let reversed_addrs = reversed.local_addrs().unwrap();
    assert_eq!(reversed_addrs.len(), 2);
    assert!(reversed_addrs[0].is_ipv4());
    assert!(reversed_addrs[1].is_ipv6());
    assert_eq!(reversed_addrs[0].port(), reversed_addrs[1].port());
    reversed.close().await;

    let (port4, port6) = loop {
        let raw4 = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let raw6 = std::net::UdpSocket::bind("[::1]:0").unwrap();
        let p4 = raw4.local_addr().unwrap().port();
        let p6 = raw6.local_addr().unwrap().port();
        drop(raw4);
        drop(raw6);
        if p4 != p6 {
            break (p4, p6);
        }
    };
    let explicit = Endpoint::bind_with_config(
        [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port4),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), port6),
        ],
        cfg.clone(),
    )
    .await
    .expect("explicit different ports bind");
    let explicit_addrs = explicit.local_addrs().unwrap();
    assert_eq!(explicit_addrs[0].port(), port4);
    assert_eq!(explicit_addrs[1].port(), port6);
    explicit.close().await;

    let occupied_v6 = UdpSocket::bind("[::1]:0").await.unwrap();
    let occupied_port = occupied_v6.local_addr().unwrap().port();
    let v4_probe = std::net::UdpSocket::bind(("127.0.0.1", occupied_port));
    if v4_probe.is_err() {
        return;
    }
    drop(v4_probe);
    let err = Endpoint::bind_with_config(
        [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), occupied_port),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), occupied_port),
        ],
        cfg,
    )
    .await
    .expect_err("conflicting explicit dual-stack bind must fail");
    assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
    let v4_free = std::net::UdpSocket::bind(("127.0.0.1", occupied_port))
        .expect("failed dual-stack bind must release the IPv4 socket");
    drop(v4_free);
    drop(occupied_v6);
}

#[tokio::test]
async fn dual_stack_releases_global_connection_slot_across_families() {
    if !ipv6_supported().await {
        return;
    }
    let cfg =
        EndpointConfig { max_connections: 1, log_migrations: false, ..EndpointConfig::default() };
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();
    let client4 = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let client6 = Endpoint::bind_with_config("[::1]:0", cfg).await.unwrap();

    let conn4 = client4.connect(addrs[0], 801).await.unwrap();
    let mut s4 = conn4.open_stream(1).await.unwrap();
    s4.write_all(b"first").await.unwrap();
    s4.finish().await.unwrap();
    conn4.flush().await.unwrap();
    let srv_conn4 = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("first accept timed out")
        .expect("first connection");
    let mut srv_s4 = timeout(Duration::from_secs(2), srv_conn4.accept_stream())
        .await
        .expect("accept first stream timed out")
        .expect("first stream");
    let mut first = [0u8; 5];
    srv_s4.read_exact(&mut first).await.unwrap();
    assert_eq!(&first, b"first");

    let conn6 = client6.connect(addrs[1], 802).await.unwrap();
    let mut s6 = conn6.open_stream(1).await.unwrap();
    s6.write_all(b"second").await.unwrap();
    s6.finish().await.unwrap();
    assert!(timeout(Duration::from_millis(150), server.accept()).await.is_err());

    conn4.close(0, b"free".as_slice()).await.unwrap();
    assert!(
        timeout(Duration::from_secs(2), srv_conn4.accept_stream())
            .await
            .expect("peer close timeout")
            .is_none()
    );
    timeout(Duration::from_secs(2), conn6.flush())
        .await
        .expect("flush after slot release timed out")
        .expect("flush after slot release failed");
    let srv_conn6 = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept after slot release timed out")
        .expect("connection after slot release");
    assert_eq!(srv_conn6.cid(), 802);
    let mut srv_s6 = timeout(Duration::from_secs(2), srv_conn6.accept_stream())
        .await
        .expect("accept second stream timed out")
        .expect("second stream");
    let mut second = Vec::new();
    srv_s6.read_to_end(&mut second).await.unwrap();
    assert_eq!(second, b"second");
    server.close().await;
}

#[tokio::test]
async fn dual_stack_wildcard_and_dual_client_mapped_connect() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = test_config();
    let server = Endpoint::bind_with_config(["0.0.0.0:0", "[::]:0"], cfg.clone())
        .await
        .expect("wildcard dual-stack bind");
    let addrs = server.local_addrs().unwrap();
    assert_eq!(addrs.len(), 2);
    assert_eq!(addrs[0].port(), addrs[1].port());
    let port = addrs[0].port();

    let dual_client = Endpoint::bind_with_config(["[::1]:0", "127.0.0.1:0"], cfg.clone())
        .await
        .expect("dual-stack client bind");
    let mapped = SocketAddr::V6(std::net::SocketAddrV6::new(
        Ipv4Addr::LOCALHOST.to_ipv6_mapped(),
        port,
        0,
        0,
    ));
    let conn4 = dual_client.connect(mapped, 811).await.unwrap();
    assert_eq!(conn4.peer_addr(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port));
    let mut s4 = conn4.open_stream(1).await.unwrap();
    s4.write_all(b"wild-v4").await.unwrap();
    s4.finish().await.unwrap();

    let client6 = Endpoint::bind_with_config("[::1]:0", cfg).await.unwrap();
    let conn6 =
        client6.connect(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), port), 812).await.unwrap();
    let mut s6 = conn6.open_stream(1).await.unwrap();
    s6.write_all(b"wild-v6").await.unwrap();
    s6.finish().await.unwrap();

    let mut received = Vec::new();
    for _ in 0..2 {
        let srv_conn = timeout(Duration::from_secs(2), server.accept())
            .await
            .expect("accept timed out")
            .expect("connection");
        let (cid, data) = read_server_stream(srv_conn).await;
        received.push((cid, data));
    }
    assert!(received.contains(&(811, b"wild-v4".to_vec())));
    assert!(received.contains(&(812, b"wild-v6".to_vec())));
    conn4.flush().await.unwrap();
    conn6.flush().await.unwrap();
    server.close().await;
}
