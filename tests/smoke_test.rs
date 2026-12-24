mod common;

use std::io::ErrorKind;
use std::time::Duration;

use spate_udp::{Endpoint, EndpointConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::time::timeout;

#[tokio::test]
async fn smoke_basic_stream_roundtrip_and_graceful_close() {
    let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
    let (server, client, server_addr) = common::bind_pair(cfg.clone(), cfg).await;

    let server_task = tokio::spawn(async move {
        let srv_conn = server.accept().await.expect("server accept");
        let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
        assert_eq!(stream.stream_id(), 7);
        let mut received = Vec::new();
        stream.read_to_end(&mut received).await.expect("server read");
        (server, srv_conn, received)
    });

    let conn = client.connect(server_addr, 0x5A17).await.expect("client connect");
    let mut stream = conn.open_stream(7).await.expect("open stream");
    stream.write_all(b"smoke payload").await.expect("write payload");
    stream.finish().await.expect("finish stream");
    conn.flush().await.expect("flush");

    let stats = conn.stats();
    assert!(stats.packets_sent > 0);
    assert!(stats.packets_received > 0);
    assert!(stats.bytes_sent >= b"smoke payload".len() as u64);
    assert!(stats.cwnd_bytes > 0);

    conn.close(0, b"done".as_slice()).await.expect("close connection");
    assert!(conn.is_closed());

    let (server, srv_conn, received) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task");
    assert_eq!(received, b"smoke payload");

    assert!(
        timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
            .await
            .expect("peer close timeout")
            .is_none()
    );
    assert!(srv_conn.is_closed());

    let mut trailing = Vec::new();
    stream.read_to_end(&mut trailing).await.expect("read trailing EOF");
    assert!(trailing.is_empty());

    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn smoke_rejects_invalid_config_and_survives_malformed_datagram() {
    let invalid = EndpointConfig { max_chunk_size: 0, ..EndpointConfig::default() };
    assert_eq!(invalid.validate().expect_err("invalid config").kind(), ErrorKind::InvalidInput);
    assert!(Endpoint::bind_with_config("127.0.0.1:0", invalid).await.is_err());

    let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
    let (server, client, server_addr) = common::bind_pair(cfg.clone(), cfg).await;

    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw socket");
    raw.send_to(b"short", server_addr).await.expect("send short datagram");
    raw.send_to(&[0u8; 15], server_addr).await.expect("send truncated header");
    let mut unknown_frame = vec![0u8; 16];
    unknown_frame.push(0x99);
    raw.send_to(&unknown_frame, server_addr).await.expect("send unknown frame");

    assert!(timeout(Duration::from_millis(150), server.accept()).await.is_err());

    let server_task = tokio::spawn(async move {
        let srv_conn = server.accept().await.expect("server accept after garbage");
        let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
        let mut data = Vec::new();
        stream.read_to_end(&mut data).await.expect("server read");
        (server, data)
    });

    let conn = client.connect(server_addr, 0x5A18).await.expect("connect after garbage");
    let mut stream = conn.open_stream(1).await.expect("open stream");
    stream.write_all(b"valid after garbage").await.expect("write");
    stream.finish().await.expect("finish");
    conn.flush().await.expect("flush");
    conn.close(0, b"ok".as_slice()).await.expect("close");

    let (_server, data) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task");
    assert_eq!(data, b"valid after garbage");

    client.close().await;
}
