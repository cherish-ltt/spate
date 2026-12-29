use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use spate_udp::{Endpoint, EndpointConfig};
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

async fn read_server_stream(srv_conn: spate_udp::Connection) -> (SocketAddr, Vec<u8>) {
    let peer = srv_conn.peer_addr();
    let mut stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
        .await
        .expect("accept stream timed out")
        .expect("stream accepted");
    let mut data = Vec::new();
    timeout(Duration::from_secs(2), stream.read_to_end(&mut data))
        .await
        .expect("read timed out")
        .expect("read stream");
    (peer, data)
}

/// Transparent UDP relay that forwards a real QUIC client's datagrams to a dual-stack server
/// via either an IPv4 or an IPv6 upstream socket, toggled at runtime to exercise real encrypted
/// cross-family connection migration.
struct DualStackMigrationRelay {
    client_facing_addr: SocketAddr,
    upstream_v4_addr: SocketAddr,
    upstream_v6_addr: SocketAddr,
    use_v6: Arc<AtomicBool>,
    v6_replies: Arc<std::sync::atomic::AtomicUsize>,
    v4_replies: Arc<std::sync::atomic::AtomicUsize>,
    _task: tokio::task::JoinHandle<()>,
}

impl DualStackMigrationRelay {
    async fn start(server_v4: SocketAddr, server_v6: SocketAddr) -> Self {
        let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let up_v4 = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let up_v6 = Arc::new(UdpSocket::bind("[::1]:0").await.unwrap());
        let client_facing_addr = front.local_addr().unwrap();
        let upstream_v4_addr = up_v4.local_addr().unwrap();
        let upstream_v6_addr = up_v6.local_addr().unwrap();
        let use_v6 = Arc::new(AtomicBool::new(false));
        let v6_replies = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let v4_replies = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let use_v6_bg = use_v6.clone();
        let v4_rep_bg = v4_replies.clone();
        let v6_rep_bg = v6_replies.clone();
        let task = tokio::spawn(async move {
            let mut client_addr: Option<SocketAddr> = None;
            let mut b_front = vec![0u8; 65536];
            let mut b_v4 = vec![0u8; 65536];
            let mut b_v6 = vec![0u8; 65536];
            loop {
                tokio::select! {
                    Ok((n, src)) = front.recv_from(&mut b_front) => {
                        client_addr = Some(src);
                        if use_v6_bg.load(Ordering::Relaxed) {
                            let _ = up_v6.send_to(&b_front[..n], server_v6).await;
                        } else {
                            let _ = up_v4.send_to(&b_front[..n], server_v4).await;
                        }
                    }
                    Ok((n, src)) = up_v4.recv_from(&mut b_v4) => {
                        assert_eq!(src, server_v4, "IPv4 reply must come from server IPv4 socket");
                        v4_rep_bg.fetch_add(1, Ordering::Relaxed);
                        if let Some(dst) = client_addr {
                            let _ = front.send_to(&b_v4[..n], dst).await;
                        }
                    }
                    Ok((n, src)) = up_v6.recv_from(&mut b_v6) => {
                        assert_eq!(src, server_v6, "IPv6 reply must come from server IPv6 socket");
                        v6_rep_bg.fetch_add(1, Ordering::Relaxed);
                        if let Some(dst) = client_addr {
                            let _ = front.send_to(&b_v6[..n], dst).await;
                        }
                    }
                    else => break,
                }
            }
        });

        Self {
            client_facing_addr,
            upstream_v4_addr,
            upstream_v6_addr,
            use_v6,
            v6_replies,
            v4_replies,
            _task: task,
        }
    }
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

    let mut s4 = conn4.open_stream(0).await.unwrap();
    s4.write_all(b"hello-v4").await.unwrap();
    s4.finish().await.unwrap();
    let mut s6 = conn6.open_stream(0).await.unwrap();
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
    let (peer_a, data_a) = read_server_stream(srv_a).await;
    let (peer_b, data_b) = read_server_stream(srv_b).await;
    let received = [(peer_a.is_ipv4(), data_a), (peer_b.is_ipv4(), data_b)];
    assert!(received.contains(&(true, b"hello-v4".to_vec())));
    assert!(received.contains(&(false, b"hello-v6".to_vec())));

    conn4.flush().await.unwrap();
    conn6.flush().await.unwrap();
    server.close().await;
}

#[tokio::test]
async fn dual_stack_shares_global_max_connections_limit() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = EndpointConfig {
        max_connections: 1,
        log_migrations: false,
        handshake_timeout: Duration::from_millis(300),
        ..EndpointConfig::default()
    };
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();

    let client4 = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let client6 = Endpoint::bind_with_config("[::1]:0", cfg).await.unwrap();
    let conn4 = client4.connect(addrs[0], 201).await.unwrap();
    let mut s4 = conn4.open_stream(0).await.unwrap();
    s4.write_all(b"first").await.unwrap();
    let _srv = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("first accept timed out")
        .expect("first connection");

    let err = client6.connect(addrs[1], 202).await.expect_err("second connection must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    assert!(timeout(Duration::from_millis(150), server.accept()).await.is_err());
    server.close().await;
}

#[tokio::test]
async fn ipv6_only_rejects_ipv4_and_frees_ipv4_port() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = EndpointConfig { handshake_timeout: Duration::from_millis(300), ..test_config() };
    let server = Endpoint::bind_with_config("[::]:0", cfg.clone()).await.unwrap();
    let server_addr = server.local_addr().unwrap();
    assert!(server_addr.is_ipv6());
    let port = server_addr.port();

    let v4_same_port = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let v4_ep = Endpoint::bind_with_config(v4_same_port, cfg.clone()).await.unwrap();
    drop(v4_ep);

    let client4 = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
    assert!(client4.connect(v4_same_port, 301).await.is_err());
    assert!(timeout(Duration::from_millis(150), server.accept()).await.is_err());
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
    let mut s = conn.open_stream(0).await.unwrap();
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
    let relay = DualStackMigrationRelay::start(addrs[0], addrs[1]).await;
    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
    let conn = client.connect(relay.client_facing_addr, 501).await.unwrap();
    let mut client_stream = conn.open_stream(0).await.unwrap();
    client_stream.write_all(b"before").await.unwrap();
    client_stream.finish().await.unwrap();
    conn.flush().await.unwrap();

    let srv_conn = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timed out")
        .expect("connection");
    assert_eq!(srv_conn.peer_addr(), relay.upstream_v4_addr);
    let mut srv_stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
        .await
        .expect("accept stream timed out")
        .expect("stream");
    let mut before = Vec::new();
    srv_stream.read_to_end(&mut before).await.unwrap();
    assert_eq!(before, b"before");

    // Switch relay upstream from IPv4 to IPv6 to simulate real cross-family QUIC migration.
    relay.use_v6.store(true, Ordering::Relaxed);
    let mut client_stream2 = conn.open_stream(4).await.unwrap();
    client_stream2.write_all(b"after").await.unwrap();
    client_stream2.finish().await.unwrap();

    let mut srv_stream2 = timeout(Duration::from_secs(2), srv_conn.accept_stream())
        .await
        .expect("accept migrated stream timed out")
        .expect("migrated stream");
    let mut after = Vec::new();
    timeout(Duration::from_secs(2), srv_stream2.read_to_end(&mut after))
        .await
        .expect("server read timed out")
        .unwrap();
    assert_eq!(after, b"after");
    assert_eq!(srv_conn.peer_addr(), relay.upstream_v6_addr);
    assert!(srv_conn.stats().migrations >= 1);

    srv_stream2.write_all(b"reply-after").await.unwrap();
    srv_stream2.finish().await.unwrap();
    let mut reply = Vec::new();
    timeout(Duration::from_secs(2), client_stream2.read_to_end(&mut reply))
        .await
        .expect("client read reply timed out")
        .unwrap();
    assert_eq!(reply, b"reply-after");
    assert!(
        relay.v6_replies.load(Ordering::Relaxed) >= 1,
        "server reply must arrive via its IPv6 listen socket"
    );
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
    let (conn4, conn6) =
        tokio::join!(client4.connect(addrs[0], 777), client6.connect(addrs[1], 777));
    let conn4 = conn4.unwrap();
    let conn6 = conn6.unwrap();
    let mut s4 = conn4.open_stream(0).await.unwrap();
    let mut s6 = conn6.open_stream(4).await.unwrap();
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

    let mut received = Vec::new();
    for _ in 0..2 {
        let srv_conn = timeout(Duration::from_secs(2), server.accept())
            .await
            .expect("accept timed out")
            .expect("connection");
        let (_, data) = read_server_stream(srv_conn).await;
        received.push(data);
    }
    received.sort();
    assert_eq!(received, vec![b"from-v4".to_vec(), b"from-v6".to_vec()]);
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
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();
    let relay = DualStackMigrationRelay::start(addrs[0], addrs[1]).await;
    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
    let conn = client.connect(relay.client_facing_addr, 0x602).await.unwrap();
    let srv_conn = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timed out")
        .expect("connection");

    let rounds = [
        (false, relay.upstream_v4_addr, &b"v4-first"[..], &b"ack-v4-1"[..]),
        (true, relay.upstream_v6_addr, &b"v6-second"[..], &b"ack-v6-1"[..]),
        (false, relay.upstream_v4_addr, &b"v4-third"[..], &b"ack-v4-2"[..]),
        (true, relay.upstream_v6_addr, &b"v6-fourth"[..], &b"ack-v6-2"[..]),
    ];

    for (index, (use_v6, expected_peer, payload, reply)) in rounds.into_iter().enumerate() {
        relay.use_v6.store(use_v6, Ordering::Relaxed);
        let stream_id = (index as u64) * 4;
        let mut cli_stream = conn.open_stream(stream_id).await.unwrap();
        cli_stream.write_all(payload).await.unwrap();
        cli_stream.finish().await.unwrap();

        let mut srv_stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
            .await
            .expect("accept stream timed out")
            .expect("stream");
        let mut data = Vec::new();
        timeout(Duration::from_secs(2), srv_stream.read_to_end(&mut data))
            .await
            .expect("server read timed out")
            .unwrap();
        assert_eq!(data, payload, "round {index}");
        assert_eq!(srv_conn.peer_addr(), expected_peer, "round {index}");
        assert!(srv_conn.stats().migrations >= index as u64, "round {index}");

        srv_stream.write_all(reply).await.unwrap();
        srv_stream.finish().await.unwrap();
        let mut got = Vec::new();
        timeout(Duration::from_secs(2), cli_stream.read_to_end(&mut got))
            .await
            .expect("reply timed out")
            .unwrap();
        assert_eq!(got, reply, "round {index}");
    }
    assert!(relay.v4_replies.load(Ordering::Relaxed) >= 2);
    assert!(relay.v6_replies.load(Ordering::Relaxed) >= 2);
    server.close().await;
}

#[tokio::test]
async fn dual_stack_many_raw_sockets_same_cid_creates_single_accept() {
    if !ipv6_supported().await {
        return;
    }
    const PER_FAMILY: usize = 4;
    const TOTAL: usize = PER_FAMILY * 2;
    let cfg = test_config();
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();

    // Unauthenticated raw UDP garbage on both IPv4 and IPv6 must never trigger accept().
    let raw_v4 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let raw_v6 = UdpSocket::bind("[::1]:0").await.unwrap();
    raw_v4.send_to(b"not-a-quic-packet", addrs[0]).await.unwrap();
    raw_v6.send_to(b"not-a-quic-packet", addrs[1]).await.unwrap();
    assert!(timeout(Duration::from_millis(120), server.accept()).await.is_err());

    // Concurrent real QUIC clients across both IPv4 and IPv6 all succeed independently.
    let barrier = Arc::new(Barrier::new(TOTAL));
    let mut senders = Vec::new();
    for i in 0..TOTAL {
        let is_v6 = i >= PER_FAMILY;
        let target = addrs[usize::from(is_v6)];
        let bind_addr = if is_v6 { "[::1]:0" } else { "127.0.0.1:0" };
        let payload = format!("dual-client-{i}").into_bytes();
        let barrier = barrier.clone();
        let cfg = cfg.clone();
        senders.push(tokio::spawn(async move {
            let client = Endpoint::bind_with_config(bind_addr, cfg).await.unwrap();
            barrier.wait().await;
            let conn = client.connect(target, 0x603).await.unwrap();
            let mut s = conn.open_stream(0).await.unwrap();
            s.write_all(&payload).await.unwrap();
            s.finish().await.unwrap();
            conn.flush().await.unwrap();
            (client, conn)
        }));
    }

    let mut received = Vec::new();
    for _ in 0..TOTAL {
        let srv_conn = timeout(Duration::from_secs(4), server.accept())
            .await
            .expect("accept timed out")
            .expect("connection");
        let (_, data) = read_server_stream(srv_conn).await;
        received.push(data);
    }
    received.sort();
    let mut expected: Vec<Vec<u8>> =
        (0..TOTAL).map(|i| format!("dual-client-{i}").into_bytes()).collect();
    expected.sort();
    assert_eq!(received, expected);

    for sender in senders {
        let (client, _conn) = sender.await.expect("sender task");
        client.close().await;
    }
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
    let cfg = EndpointConfig {
        max_connections: 1,
        log_migrations: false,
        handshake_timeout: Duration::from_millis(300),
        ..EndpointConfig::default()
    };
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();
    let client4 = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let client6 = Endpoint::bind_with_config("[::1]:0", cfg).await.unwrap();

    let conn4 = client4.connect(addrs[0], 801).await.unwrap();
    let mut s4 = conn4.open_stream(0).await.unwrap();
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

    assert!(client6.connect(addrs[1], 802).await.is_err());
    assert!(timeout(Duration::from_millis(120), server.accept()).await.is_err());

    conn4.close(0, b"free".as_slice()).await.unwrap();
    assert!(
        timeout(Duration::from_secs(2), srv_conn4.accept_stream())
            .await
            .expect("peer close timeout")
            .is_none()
    );
    let conn6 = client6.connect(addrs[1], 802).await.unwrap();
    let mut s6 = conn6.open_stream(0).await.unwrap();
    s6.write_all(b"second").await.unwrap();
    s6.finish().await.unwrap();
    timeout(Duration::from_secs(2), conn6.flush())
        .await
        .expect("flush after slot release timed out")
        .expect("flush after slot release failed");
    let srv_conn6 = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept after slot release timed out")
        .expect("connection after slot release");
    assert!(srv_conn6.peer_addr().is_ipv6());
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
    let mut s4 = conn4.open_stream(0).await.unwrap();
    s4.write_all(b"wild-v4").await.unwrap();
    s4.finish().await.unwrap();

    let client6 = Endpoint::bind_with_config("[::1]:0", cfg).await.unwrap();
    let conn6 =
        client6.connect(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), port), 812).await.unwrap();
    let mut s6 = conn6.open_stream(0).await.unwrap();
    s6.write_all(b"wild-v6").await.unwrap();
    s6.finish().await.unwrap();

    let mut received = Vec::new();
    for _ in 0..2 {
        let srv_conn = timeout(Duration::from_secs(2), server.accept())
            .await
            .expect("accept timed out")
            .expect("connection");
        let (peer, data) = read_server_stream(srv_conn).await;
        received.push((peer.is_ipv4(), data));
    }
    assert!(received.contains(&(true, b"wild-v4".to_vec())));
    assert!(received.contains(&(false, b"wild-v6".to_vec())));
    conn4.flush().await.unwrap();
    conn6.flush().await.unwrap();
    server.close().await;
}
