use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use spate_udp::{Endpoint, EndpointConfig, Frame, Packet, PacketHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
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
