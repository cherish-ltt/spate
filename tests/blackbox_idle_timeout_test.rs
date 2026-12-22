mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use spate_udp::{Endpoint, EndpointConfig, Frame, Packet, PacketHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::time::timeout;

use common::rtt_proxy::spawn_rtt_proxy;

fn timeout_config(idle_timeout: Duration) -> EndpointConfig {
    EndpointConfig {
        idle_timeout: Some(idle_timeout),
        ack_delay: Duration::from_millis(1),
        rto: Duration::from_millis(250),
        log_migrations: false,
        ..EndpointConfig::default()
    }
}

fn encode_packet(packet: &Packet) -> Vec<u8> {
    let mut buf = BytesMut::new();
    packet.encode(&mut buf).expect("encode packet");
    buf.to_vec()
}

#[tokio::test]
async fn idle_timeout_refreshed_by_continuous_echo_traffic() {
    timeout(Duration::from_secs(15), async {
        let cfg = timeout_config(Duration::from_millis(500));
        let server =
            Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
        let server_addr = server.local_addr().expect("server addr");
        let proxy = spawn_rtt_proxy(server_addr, Duration::from_millis(200)).await;
        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server stream");
            for _ in 0..4 {
                let mut buf = [0u8; 4];
                stream.read_exact(&mut buf).await.expect("server read ping");
                stream.write_all(&buf).await.expect("server echo");
                srv_conn.flush().await.expect("server flush");
            }
            (server, srv_conn, stream)
        });
        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
        let conn = client.connect(proxy.addr, 0xE201).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        for i in 0..4u8 {
            stream.write_all(&[b'p', b'i', b'n', b'g' + i]).await.expect("write ping");
            conn.flush().await.expect("flush ping");
            let mut echo = [0u8; 4];
            stream.read_exact(&mut echo).await.expect("read echo");
            assert_eq!(echo, [b'p', b'i', b'n', b'g' + i]);
        }
        assert!(
            !conn.is_closed(),
            "continuous traffic must keep connection alive past idle_timeout"
        );
        let (_server, srv_conn, _srv_stream) = timeout(common::IO_TIMEOUT, server_task)
            .await
            .expect("server task timeout")
            .expect("server task panicked");
        assert!(!srv_conn.is_closed());
        conn.close(0, b"done".as_slice()).await.expect("close");
        client.close().await;
        drop(proxy);
    })
    .await
    .expect("idle timeout refresh test timed out");
}

#[tokio::test]
async fn idle_timeout_not_refreshed_by_malformed_packets() {
    timeout(Duration::from_secs(10), async {
        let cfg = timeout_config(Duration::from_millis(300));
        let server = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind server");
        let addr = server.local_addr().expect("server addr");
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw");
        let cid = 0xE202_u64;
        let initial = Packet {
            header: PacketHeader { cid, pn: 1 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from_static(b"hi"),
            }],
        };
        raw.send_to(&encode_packet(&initial), addr).await.expect("send initial stream");
        let srv_conn = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("accept timeout")
            .expect("accept");
        let mut srv_stream = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
            .await
            .expect("stream timeout")
            .expect("stream");
        let mut hi = [0u8; 2];
        srv_stream.read_exact(&mut hi).await.expect("server read hi");
        assert_eq!(&hi, b"hi");

        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        let sender = tokio::spawn(async move {
            let mut malformed = cid.to_be_bytes().to_vec();
            malformed.extend_from_slice(&2u64.to_be_bytes());
            malformed.push(0x99);
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            while !stop_flag.load(Ordering::Relaxed) {
                ticker.tick().await;
                let _ = raw.send_to(&malformed, addr).await;
            }
        });
        let closed = timeout(Duration::from_secs(3), srv_conn.accept_stream())
            .await
            .expect("malformed packets must not keep connection alive");
        assert!(closed.is_none());
        assert!(srv_conn.is_closed());
        stop.store(true, Ordering::Relaxed);
        sender.abort();
        let _ = sender.await;
        let mut eof = [0u8; 2];
        assert_eq!(
            timeout(Duration::from_secs(1), srv_stream.read(&mut eof))
                .await
                .expect("read timeout")
                .expect("read eof"),
            0
        );
        server.close().await;
    })
    .await
    .expect("malformed packet idle test timed out");
}

#[tokio::test]
async fn idle_timeout_is_isolated_per_connection() {
    timeout(Duration::from_secs(15), async {
        let cfg = timeout_config(Duration::from_millis(300));
        let server =
            Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
        let addr = server.local_addr().expect("server addr");
        let client1 =
            Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind client1");
        let client2 = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client2");
        let conn1 = client1.connect(addr, 0xE203).await.expect("connect 1");
        let conn2 = client2.connect(addr, 0xE204).await.expect("connect 2");
        let mut stream1 = conn1.open_stream(1).await.expect("open stream1");
        let mut stream2 = conn2.open_stream(1).await.expect("open stream2");
        stream1.write_all(b"init1").await.expect("write init1");
        stream2.write_all(b"init2").await.expect("write init2");
        conn1.flush().await.expect("flush1");
        conn2.flush().await.expect("flush2");

        let mut srv_conns = HashMap::new();
        for _ in 0..2 {
            let conn = timeout(common::IO_TIMEOUT, server.accept())
                .await
                .expect("accept timeout")
                .expect("accept");
            let mut stream = timeout(common::IO_TIMEOUT, conn.accept_stream())
                .await
                .expect("stream timeout")
                .expect("stream");
            let mut buf = [0u8; 5];
            stream.read_exact(&mut buf).await.expect("server read init");
            srv_conns.insert(conn.cid(), (conn, stream, buf.to_vec()));
        }
        assert_eq!(srv_conns.get(&0xE203).expect("conn1").2, b"init1");
        assert_eq!(srv_conns.get(&0xE204).expect("conn2").2, b"init2");

        let (srv_conn1, mut srv_stream1, _) = srv_conns.remove(&0xE203).expect("conn1");
        let (srv_conn2, _srv_stream2, _) = srv_conns.remove(&0xE204).expect("conn2");
        let mut heartbeat = srv_conn1.open_stream(2).await.expect("open heartbeat stream");
        let heartbeat_task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            loop {
                ticker.tick().await;
                if heartbeat.write_all(b"hb").await.is_err() {
                    break;
                }
            }
        });

        assert!(
            timeout(Duration::from_secs(3), srv_conn2.accept_stream())
                .await
                .expect("idle connection 2 must close")
                .is_none()
        );
        assert!(srv_conn2.is_closed());
        assert!(
            timeout(Duration::from_secs(3), conn2.accept_stream())
                .await
                .expect("client connection 2 must idle-close")
                .is_none()
        );
        assert!(!srv_conn1.is_closed(), "active connection 1 must stay open");
        assert!(!conn1.is_closed(), "client connection 1 must stay open");

        stream1.write_all(b"still-alive").await.expect("write after conn2 closed");
        stream1.finish().await.expect("finish stream1");
        conn1.flush().await.expect("flush stream1");
        let mut tail = Vec::new();
        srv_stream1.read_to_end(&mut tail).await.expect("server read tail");
        assert_eq!(tail, b"still-alive");
        heartbeat_task.abort();
        let _ = heartbeat_task.await;
        conn1.close(0, b"done".as_slice()).await.expect("close1");
        client1.close().await;
        client2.close().await;
        server.close().await;
    })
    .await
    .expect("idle isolation test timed out");
}

#[tokio::test]
async fn idle_timeout_closes_migrated_connection() {
    timeout(Duration::from_secs(15), async {
        let cfg = timeout_config(Duration::from_millis(300));
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("accept");
            let mut stream = srv_conn.accept_stream().await.expect("stream");
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await.expect("read");
            (server, srv_conn, data)
        });
        let conn = client.connect(addr, 0xE205).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"before-").await.expect("write before");
        conn.flush().await.expect("flush before");
        let old_local = client.local_addr().expect("client local addr");
        let new_addr =
            conn.migrate("127.0.0.1:0".parse().expect("loopback")).await.expect("migrate");
        assert_ne!(new_addr, old_local);
        stream.write_all(b"after").await.expect("write after");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush after");

        let (_server, srv_conn, data) = timeout(common::IO_TIMEOUT, server_task)
            .await
            .expect("server task timeout")
            .expect("server task panicked");
        assert_eq!(data, b"before-after");
        assert_eq!(srv_conn.peer_addr(), new_addr);
        assert!(
            timeout(Duration::from_secs(3), conn.accept_stream())
                .await
                .expect("client must idle-close after migration")
                .is_none()
        );
        assert!(conn.is_closed());
        assert!(
            timeout(Duration::from_secs(3), srv_conn.accept_stream())
                .await
                .expect("server must idle-close after migration")
                .is_none()
        );
        assert!(srv_conn.is_closed());
        client.close().await;
    })
    .await
    .expect("migrated idle timeout test timed out");
}
