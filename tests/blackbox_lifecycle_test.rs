mod common;

use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use spate_udp::{CloseInfo, Endpoint, EndpointConfig, Frame, OutboundFilter, Packet, PacketHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::sync::oneshot;
use tokio::time::timeout;

fn quiet_config(idle_timeout: Option<Duration>) -> EndpointConfig {
    EndpointConfig {
        idle_timeout,
        ack_delay: Duration::from_millis(1),
        log_migrations: false,
        ..EndpointConfig::default()
    }
}

async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    match timeout(common::IO_TIMEOUT, async {
        while !cond() {
            tokio::task::yield_now().await;
        }
    })
    .await
    {
        Ok(()) => {},
        Err(_) => panic!("timed out waiting for {what}"),
    }
}

#[tokio::test]
async fn lifecycle_endpoint_close_terminates_active_connections_and_releases_port() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config(Some(Duration::from_secs(2)));
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xE101).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"before-close").await.expect("write before close");
        conn.flush().await.expect("flush before close");
        let mut heartbeat = conn.open_stream(2).await.expect("open heartbeat stream");

        let srv_conn = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("accept timeout")
            .expect("server accept");
        let mut srv_stream = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        let mut initial = [0u8; 12];
        srv_stream.read_exact(&mut initial).await.expect("server read before close");
        assert_eq!(&initial, b"before-close");
        assert_eq!(server.stats().active_connections, 1);

        server.close().await;

        assert!(
            timeout(Duration::from_secs(2), srv_conn.accept_stream())
                .await
                .expect("local connection did not close after endpoint close")
                .is_none()
        );
        assert!(srv_conn.is_closed());
        assert_eq!(srv_conn.closed().await, CloseInfo::EndpointClosed);
        let mut eof = [0u8; 4];
        assert_eq!(
            timeout(Duration::from_secs(1), srv_stream.read(&mut eof))
                .await
                .expect("server stream read timeout")
                .expect("read after close"),
            0
        );
        let write_err = timeout(Duration::from_secs(1), srv_stream.write(b"x"))
            .await
            .expect("server stream write timeout")
            .expect_err("write after close must fail");
        assert_eq!(write_err.kind(), ErrorKind::BrokenPipe);
        assert!(srv_conn.open_stream(2).await.is_err());
        assert!(srv_conn.flush().await.is_err());
        assert_eq!(server.stats().active_connections, 0);
        assert_eq!(server.stats().accept_backlog, 0);
        assert!(server.local_addr().is_err());
        assert!(server.local_addrs().expect("local_addrs after close").is_empty());

        let writer = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            loop {
                ticker.tick().await;
                if heartbeat.write_all(b"hb").await.is_err() {
                    break;
                }
            }
        });
        assert!(
            timeout(Duration::from_secs(5), conn.accept_stream())
                .await
                .expect("client did not observe server endpoint close")
                .is_none()
        );
        assert!(conn.is_closed());
        let read_res = timeout(Duration::from_secs(1), stream.read(&mut eof))
            .await
            .expect("client stream read timeout");
        assert!(matches!(read_res, Ok(0) | Err(_)), "unexpected client read: {read_res:?}");
        writer.abort();
        let _ = writer.await;

        let rebound = Endpoint::bind(addr).await.expect("closed endpoint port must be reusable");
        rebound.close().await;
        client.close().await;
    })
    .await
    .expect("endpoint close lifecycle test timed out");
}

#[tokio::test]
async fn lifecycle_endpoint_drop_terminates_connections_even_without_idle_timeout() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config(None);
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xE102).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"hello").await.expect("write");
        conn.flush().await.expect("flush");
        let mut heartbeat = conn.open_stream(2).await.expect("open heartbeat stream");
        let srv_conn = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("accept timeout")
            .expect("accept");
        let mut srv_stream = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
            .await
            .expect("stream timeout")
            .expect("stream");
        let mut buf = [0u8; 5];
        srv_stream.read_exact(&mut buf).await.expect("server read");
        assert_eq!(&buf, b"hello");

        drop(server);
        assert!(
            timeout(Duration::from_secs(2), srv_conn.accept_stream())
                .await
                .expect("server connection must close on endpoint drop")
                .is_none()
        );
        assert!(srv_conn.is_closed());
        assert_eq!(srv_conn.close_reason(), Some(CloseInfo::EndpointClosed));
        assert_eq!(
            timeout(Duration::from_secs(1), srv_stream.read(&mut buf))
                .await
                .expect("server read timeout")
                .expect("read after drop"),
            0
        );
        assert!(srv_stream.write(b"x").await.is_err());

        let writer = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            loop {
                ticker.tick().await;
                if heartbeat.write_all(b"hb").await.is_err() {
                    break;
                }
            }
        });
        assert!(
            timeout(Duration::from_secs(5), conn.accept_stream())
                .await
                .expect("client must close after peer endpoint drop")
                .is_none()
        );
        assert!(conn.is_closed());
        writer.abort();
        let _ = writer.await;
        client.close().await;
    })
    .await
    .expect("endpoint drop lifecycle test timed out");
}

#[tokio::test]
async fn lifecycle_fatal_recv_error_terminates_all_routes_on_endpoint() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config(None);
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let (ready_tx, ready_rx) = oneshot::channel();
        let srv_task = tokio::spawn(async move {
            let mut srv_conns = Vec::new();
            let mut srv_streams = Vec::new();
            for _ in 0..2 {
                let conn = server.accept().await.expect("server accept");
                let mut stream = conn.accept_stream().await.expect("server stream");
                let mut buf = [0u8; 1];
                stream.read_exact(&mut buf).await.expect("server read");
                srv_conns.push(conn);
                srv_streams.push(stream);
            }
            let _ = ready_tx.send(());
            for mut stream in srv_streams {
                let mut buf = [0u8; 8];
                loop {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {},
                    }
                }
            }
            (server, srv_conns)
        });
        let conn1 = client.connect(addr, 0xE10A).await.expect("connect 1");
        let conn2 = client.connect(addr, 0xE10B).await.expect("connect 2");
        let mut stream1 = conn1.open_stream(1).await.expect("stream1");
        let mut stream2 = conn2.open_stream(1).await.expect("stream2");
        let mut hb1 = conn1.open_stream(2).await.expect("heartbeat1");
        let mut hb2 = conn2.open_stream(2).await.expect("heartbeat2");
        stream1.write_all(b"a").await.expect("write a");
        stream2.write_all(b"b").await.expect("write b");
        conn1.flush().await.expect("flush1");
        conn2.flush().await.expect("flush2");
        timeout(common::IO_TIMEOUT, ready_rx)
            .await
            .expect("server ready timeout")
            .expect("server ready send");

        srv_task.abort();
        let _ = srv_task.await;

        let writer1 = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            loop {
                ticker.tick().await;
                if hb1.write_all(b"hb").await.is_err() {
                    break;
                }
            }
        });
        let writer2 = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            loop {
                ticker.tick().await;
                if hb2.write_all(b"hb").await.is_err() {
                    break;
                }
            }
        });

        let (closed1, closed2) = timeout(Duration::from_secs(5), async {
            tokio::join!(conn1.accept_stream(), conn2.accept_stream())
        })
        .await
        .expect("both connections must close after endpoint receive failure");
        assert!(closed1.is_none());
        assert!(closed2.is_none());
        assert!(conn1.is_closed());
        assert!(conn2.is_closed());
        let cause = conn1.closed().await;
        assert!(matches!(cause, CloseInfo::TransportError { .. }), "{cause:?}");
        assert_eq!(conn2.close_reason(), Some(cause));
        let mut eof = [0u8; 2];
        let r1 =
            timeout(Duration::from_secs(1), stream1.read(&mut eof)).await.expect("reader1 timeout");
        let r2 =
            timeout(Duration::from_secs(1), stream2.read(&mut eof)).await.expect("reader2 timeout");
        assert!(matches!(r1, Ok(0) | Err(_)), "unexpected reader1: {r1:?}");
        assert!(matches!(r2, Ok(0) | Err(_)), "unexpected reader2: {r2:?}");
        assert_eq!(client.stats().active_connections, 0);
        writer1.abort();
        writer2.abort();
        let _ = writer1.await;
        let _ = writer2.await;
        client.close().await;
    })
    .await
    .expect("fatal receive error multi-route test timed out");
}

#[tokio::test]
async fn lifecycle_connection_drop_closes_streams_and_allows_cid_reuse() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config(Some(Duration::from_millis(300)));
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xE103).await.expect("connect");
        let duplicate = client.connect(addr, 0xE103).await.expect_err("duplicate live CID");
        assert_eq!(duplicate.kind(), ErrorKind::AlreadyExists);
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"warm").await.expect("write warm");
        conn.flush().await.expect("flush warm");
        let srv_conn = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("accept timeout")
            .expect("accept");
        let mut srv_stream = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("accept stream");
        let mut warm = [0u8; 4];
        srv_stream.read_exact(&mut warm).await.expect("server read warm");
        assert_eq!(&warm, b"warm");

        drop(conn);
        let mut eof = [0u8; 4];
        assert_eq!(
            timeout(Duration::from_secs(2), stream.read(&mut eof))
                .await
                .expect("client stream must reach EOF on connection drop")
                .expect("read after drop"),
            0
        );
        let err = stream.write(b"x").await.expect_err("write after connection drop");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        assert!(
            timeout(Duration::from_secs(3), srv_conn.accept_stream())
                .await
                .expect("server connection must idle-close after client drop")
                .is_none()
        );
        assert!(srv_conn.is_closed());
        assert_eq!(srv_conn.closed().await, CloseInfo::IdleTimeout);
        assert_eq!(srv_conn.close_reason(), Some(CloseInfo::IdleTimeout));

        let conn2 =
            client.connect(addr, 0xE103).await.expect("same CID must be reusable after drop");
        let mut stream2 = conn2.open_stream(1).await.expect("open reused stream");
        stream2.write_all(b"reused").await.expect("write reused");
        stream2.finish().await.expect("finish reused");
        conn2.flush().await.expect("flush reused");
        let srv_conn2 = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("reaccept timeout")
            .expect("reaccept");
        assert_eq!(srv_conn2.cid(), 0xE103);
        let mut srv_stream2 = timeout(common::IO_TIMEOUT, srv_conn2.accept_stream())
            .await
            .expect("reaccept stream timeout")
            .expect("reaccept stream");
        let mut reused = Vec::new();
        srv_stream2.read_to_end(&mut reused).await.expect("server read reused");
        assert_eq!(reused, b"reused");
        conn2.close(0, b"done".as_slice()).await.expect("close");
        client.close().await;
    })
    .await
    .expect("connection drop lifecycle test timed out");
}

#[tokio::test]
async fn lifecycle_stream_finish_and_zero_length_io_contract() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = quiet_config(Some(Duration::from_secs(10)));
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xE104).await.expect("connect");
        let mut stream = conn.open_stream(42).await.expect("open stream");
        assert_eq!(stream.stream_id(), 42);
        assert_eq!(stream.write(&[]).await.expect("zero-length write"), 0);
        let mut empty = [0u8; 0];
        assert_eq!(stream.read(&mut empty).await.expect("zero-length read"), 0);
        stream.write_all(b"payload").await.expect("write payload");
        stream.finish().await.expect("finish");
        stream.finish().await.expect("second finish is idempotent");
        let err = stream.write(b"after-finish").await.expect_err("write after finish");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        stream.flush().await.expect("flush after finish");
        conn.flush().await.expect("flush payload");

        let srv_conn = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("accept timeout")
            .expect("accept");
        let mut srv_stream = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
            .await
            .expect("stream timeout")
            .expect("stream");
        assert_eq!(srv_stream.stream_id(), 42);
        let mut payload = Vec::new();
        srv_stream.read_to_end(&mut payload).await.expect("server read payload");
        assert_eq!(payload, b"payload");
        let mut eof = [0u8; 4];
        assert_eq!(srv_stream.read(&mut eof).await.expect("server read eof"), 0);
        srv_stream.write_all(b"reply").await.expect("server write reply");
        srv_stream.finish().await.expect("server finish");
        srv_conn.flush().await.expect("server flush");
        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).await.expect("client read reply");
        assert_eq!(reply, b"reply");
        conn.close(0, b"done".as_slice()).await.expect("close");
        client.close().await;
    })
    .await
    .expect("stream io contract test timed out");
}

#[tokio::test]
async fn lifecycle_flush_is_immediate_when_idle_and_wakes_on_close() {
    timeout(Duration::from_secs(15), async {
        let drop_outbound = Arc::new(AtomicBool::new(false));
        let filter_flag = drop_outbound.clone();
        let filter: OutboundFilter =
            Arc::new(move |_pkt, _addr| !filter_flag.load(Ordering::Relaxed));
        let server_cfg = quiet_config(Some(Duration::from_secs(5)));
        let client_cfg = EndpointConfig { outbound_filter: Some(filter), ..server_cfg.clone() };
        let (server, client, addr) = common::bind_pair(server_cfg, client_cfg).await;
        let conn = client.connect(addr, 0xE105).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"warm").await.expect("write warm");
        conn.flush().await.expect("flush warm");
        let srv_conn = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("accept timeout")
            .expect("accept");
        let mut srv_stream = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
            .await
            .expect("stream timeout")
            .expect("stream");
        let mut warm = [0u8; 4];
        srv_stream.read_exact(&mut warm).await.expect("server read warm");
        assert_eq!(&warm, b"warm");

        timeout(Duration::from_secs(1), conn.flush())
            .await
            .expect("idle flush timeout")
            .expect("idle flush");

        drop_outbound.store(true, Ordering::Relaxed);
        let mut unacked = conn.open_stream(2).await.expect("open unacked stream");
        // 暂不写应用数据，单独发出的 MaxStreamData 也占用在途窗口。
        wait_until(|| conn.stats().inflight_bytes > 0, "未确认的流控帧").await;
        assert_eq!(conn.stats().send_buffered_bytes, 0);
        assert_eq!(conn.stats().active_streams, 2);
        unacked.write_all(b"unacked").await.expect("write unacked");
        let flush_conn = conn.clone();
        let flush_task = tokio::spawn(async move { flush_conn.flush().await });
        wait_until(|| conn.stats().send_buffered_bytes > 0, "unacked data to be queued").await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!flush_task.is_finished(), "flush must wait for peer acknowledgement");
        conn.close(0, b"bye".as_slice()).await.expect("close");
        let flush_res = timeout(Duration::from_secs(2), flush_task)
            .await
            .expect("flush waiter must wake on close")
            .expect("flush task panicked");
        assert!(flush_res.is_err(), "pending flush must fail when connection closes");
        assert_eq!(conn.stats().active_streams, 0);
        assert_eq!(conn.stats().inflight_bytes, 0);
        assert!(conn.flush().await.is_err());
        assert!(conn.open_stream(3).await.is_err());
        assert!(conn.migrate("127.0.0.1:0".parse().expect("loopback")).await.is_err());
        conn.close(0, b"again".as_slice()).await.expect("close is idempotent");
        client.close().await;
        server.close().await;
    })
    .await
    .expect("flush semantics test timed out");
}

#[tokio::test]
async fn lifecycle_migrate_socket_directly_preserves_stream_and_updates_peer() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config(Some(Duration::from_secs(10)));
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut first = [0u8; 7];
            stream.read_exact(&mut first).await.expect("server read before migration");
            let mut second = Vec::new();
            stream.read_to_end(&mut second).await.expect("server read after migration");
            (server, srv_conn, first.to_vec(), second)
        });
        let conn = client.connect(addr, 0xE106).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"before-").await.expect("write before");
        conn.flush().await.expect("flush before");

        let new_socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind new socket");
        let new_addr = new_socket.local_addr().expect("new socket addr");
        conn.migrate_socket(new_socket).await.expect("migrate_socket");
        stream.write_all(b"after").await.expect("write after");
        stream.finish().await.expect("finish after");
        conn.flush().await.expect("flush after");

        let (_server, srv_conn, first, second) = timeout(common::IO_TIMEOUT, server_task)
            .await
            .expect("server task timeout")
            .expect("server task panicked");
        assert_eq!(first, b"before-");
        assert_eq!(second, b"after");
        assert_eq!(srv_conn.peer_addr(), new_addr);
        assert!(srv_conn.stats().migrations >= 1);
        assert_eq!(conn.peer_addr(), addr);
        assert_eq!(conn.cid(), 0xE106);
        client.close().await;
    })
    .await
    .expect("migrate_socket lifecycle test timed out");
}

#[tokio::test]
async fn lifecycle_migrate_failure_keeps_connection_usable_and_closed_migrate_errors() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config(Some(Duration::from_secs(10)));
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await.expect("server read");
            (server, srv_conn, data)
        });
        let conn = client.connect(addr, 0xE107).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"first-").await.expect("write first");
        conn.flush().await.expect("flush first");

        let blocker = UdpSocket::bind("127.0.0.1:0").await.expect("bind blocker");
        let occupied = blocker.local_addr().expect("occupied addr");
        let err = conn.migrate(occupied).await.expect_err("occupied address must fail");
        assert_eq!(err.kind(), ErrorKind::AddrInUse);

        stream.write_all(b"second").await.expect("write after failed migrate");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush after failed migrate");
        let (_server, _srv_conn, data) = timeout(common::IO_TIMEOUT, server_task)
            .await
            .expect("server task timeout")
            .expect("server task panicked");
        assert_eq!(data, b"first-second");

        conn.close(0, b"done".as_slice()).await.expect("close");
        let err = conn
            .migrate("127.0.0.1:0".parse().expect("loopback"))
            .await
            .expect_err("migrate after close");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        let late_socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind late socket");
        let err = conn.migrate_socket(late_socket).await.expect_err("migrate_socket after close");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        drop(blocker);
        client.close().await;
    })
    .await
    .expect("migrate failure recovery test timed out");
}

#[tokio::test]
async fn lifecycle_blocked_writer_wakes_when_endpoint_closes() {
    timeout(Duration::from_secs(15), async {
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
        let raw_addr = raw.local_addr().expect("raw addr");
        let cfg = EndpointConfig {
            global_buffer_bytes: 128 * 1024,
            send_budget_ratio: 50,
            max_connections: 1,
            max_send_buffer_bytes: Some(64 * 1024),
            max_conn_recv_bytes: Some(64 * 1024),
            ..quiet_config(Some(Duration::from_secs(30)))
        };
        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
        let conn = client.connect(raw_addr, 0xE108).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        let payload = vec![0x5Au8; 256 * 1024];
        let mut task = tokio::spawn(async move { stream.write_all(&payload).await });
        wait_until(|| conn.stats().send_buffered_bytes == 64 * 1024, "writer to fill send budget")
            .await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!task.is_finished(), "writer must block on full budget");
        client.close().await;
        let err = timeout(Duration::from_secs(5), &mut task)
            .await
            .expect("blocked writer did not wake on endpoint close")
            .expect("writer task panicked")
            .expect_err("blocked writer must fail after endpoint close");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        drop(raw);
    })
    .await
    .expect("endpoint close blocked writer test timed out");
}

#[tokio::test]
async fn lifecycle_blocked_writer_wakes_when_connection_drops() {
    timeout(Duration::from_secs(15), async {
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
        let raw_addr = raw.local_addr().expect("raw addr");
        let cfg = EndpointConfig {
            global_buffer_bytes: 128 * 1024,
            send_budget_ratio: 50,
            max_connections: 1,
            max_send_buffer_bytes: Some(64 * 1024),
            max_conn_recv_bytes: Some(64 * 1024),
            ..quiet_config(Some(Duration::from_secs(30)))
        };
        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
        let conn = client.connect(raw_addr, 0xE10B).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        let payload = vec![0x5Au8; 256 * 1024];
        let mut task = tokio::spawn(async move { stream.write_all(&payload).await });
        wait_until(|| conn.stats().send_buffered_bytes == 64 * 1024, "writer to fill send budget")
            .await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!task.is_finished(), "writer must block on full budget");
        drop(conn);
        let err = timeout(Duration::from_secs(2), &mut task)
            .await
            .expect("blocked writer did not wake on connection drop")
            .expect("writer task panicked")
            .expect_err("blocked writer must fail after connection drop");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        client.close().await;
        drop(raw);
    })
    .await
    .expect("connection drop blocked writer test timed out");
}

#[tokio::test]
async fn lifecycle_blocked_writer_wakes_when_endpoint_drops() {
    timeout(Duration::from_secs(15), async {
        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw peer");
        let raw_addr = raw.local_addr().expect("raw addr");
        let cfg = EndpointConfig {
            global_buffer_bytes: 128 * 1024,
            send_budget_ratio: 50,
            max_connections: 1,
            max_send_buffer_bytes: Some(64 * 1024),
            max_conn_recv_bytes: Some(64 * 1024),
            ..quiet_config(Some(Duration::from_secs(30)))
        };
        let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
        let conn = client.connect(raw_addr, 0xE10C).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        let payload = vec![0x5Au8; 256 * 1024];
        let mut task = tokio::spawn(async move { stream.write_all(&payload).await });
        wait_until(|| conn.stats().send_buffered_bytes == 64 * 1024, "writer to fill send budget")
            .await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!task.is_finished(), "writer must block on full budget");
        drop(client);
        let err = timeout(Duration::from_secs(2), &mut task)
            .await
            .expect("blocked writer did not wake on endpoint drop")
            .expect("writer task panicked")
            .expect_err("blocked writer must fail after endpoint drop");
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        drop(conn);
        drop(raw);
    })
    .await
    .expect("endpoint drop blocked writer test timed out");
}

#[tokio::test]
async fn lifecycle_stats_initial_transfer_and_closed_state() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = quiet_config(Some(Duration::from_secs(10)));
        let initial_cwnd_bytes = cfg.initial_cwnd_bytes;
        let min_cwnd_bytes = cfg.min_cwnd_bytes;
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xE109).await.expect("connect");
        let initial = conn.stats();
        assert_eq!(initial.packets_sent, 0);
        assert_eq!(initial.packets_received, 0);
        assert_eq!(initial.bytes_sent, 0);
        assert_eq!(initial.bytes_received, 0);
        assert_eq!(initial.packets_retransmitted, 0);
        assert_eq!(initial.migrations, 0);
        assert_eq!(initial.srtt_us, 0);
        assert_eq!(initial.min_rtt_us, 0);
        assert_eq!(initial.active_streams, 0);
        assert_eq!(initial.cwnd_bytes, initial_cwnd_bytes);
        assert_eq!(initial.send_buffered_bytes, 0);
        assert_eq!(initial.recv_buffered_bytes, 0);

        let payload = common::make_payload(0xE109, 8 * 1024);
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(&payload).await.expect("write payload");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush payload");
        let srv_conn = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("accept timeout")
            .expect("accept");
        let mut srv_stream = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
            .await
            .expect("stream timeout")
            .expect("stream");
        let mut received = Vec::new();
        srv_stream.read_to_end(&mut received).await.expect("server read");
        assert_eq!(received, payload);

        let active = conn.stats();
        assert!(active.packets_sent > 0);
        assert!(active.packets_received > 0);
        assert!(active.bytes_sent >= payload.len() as u64);
        assert!(active.bytes_received > 0);
        assert!(active.srtt_us > 0);
        assert!((1..=active.srtt_us).contains(&active.min_rtt_us));
        assert!(active.cwnd_bytes >= min_cwnd_bytes);
        assert_eq!(active.inflight_bytes, 0);
        assert_eq!(active.send_buffered_bytes, 0);
        assert_eq!(active.recv_buffered_bytes, 0);
        assert_eq!(server.stats().active_connections, 1);
        assert_eq!(server.stats().accept_backlog, 0);
        assert_eq!(server.stats().connections_accepted, 1);
        assert_eq!(client.stats().connections_accepted, 0);
        assert_eq!(client.stats().connections_rejected, 0);

        // 单向 FIN 后仍占用配额，双向结束后即使持有两个句柄也不再占用。
        assert_eq!(active.active_streams, 1);
        assert_eq!(srv_conn.stats().active_streams, 1);
        srv_stream.finish().await.expect("服务端结束发送");
        srv_conn.flush().await.expect("等待 FIN 确认");
        assert_eq!(conn.stats().active_streams, 0);
        assert_eq!(srv_conn.stats().active_streams, 0);
        conn.close(0, b"done".as_slice()).await.expect("close");
        assert!(conn.is_closed());
        let closed = conn.stats();
        assert_eq!(closed.send_buffered_bytes, 0);
        assert_eq!(closed.recv_buffered_bytes, 0);
        client.close().await;
    })
    .await
    .expect("stats lifecycle test timed out");
}

#[tokio::test]
async fn lifecycle_stats_pmtu_tracks_probe_ack_and_migration() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = EndpointConfig {
            max_chunk_size: 1200,
            // 每包立即回复 ACK，留足探测超时余量，避免调度抖动触发重传。
            ack_batch_threshold: 1,
            ack_delay: Duration::from_secs(1),
            ..quiet_config(None)
        };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xE10A).await.unwrap();
        assert_eq!(conn.stats().pmtu_chunk_size, 1200);
        let mut tx = conn.open_stream(1).await.unwrap();
        tx.write_all(b"open").await.unwrap();
        let peer = server.accept().await.unwrap();
        let mut rx = peer.accept_stream().await.unwrap();

        for (side, stream) in [(&conn, &mut tx), (&peer, &mut rx)] {
            for _ in 0..2 {
                stream.write_all(b"warm").await.unwrap();
                side.flush().await.unwrap();
            }
            assert_eq!(side.stats().pmtu_chunk_size, 1200);
            // First step on the DPLPMTUD ladder confirms 1500B Internet IPv4 payload (1437B).
            stream.write_all(&[42; 1600]).await.unwrap();
            side.flush().await.unwrap();
            assert_eq!(side.stats().pmtu_chunk_size, 1437);
            // Loopback path subsequently escalates to the jumbo frame step (4096B).
            stream.write_all(&[42; 4096]).await.unwrap();
            side.flush().await.unwrap();
            assert_eq!(side.stats().pmtu_chunk_size, 4096);
        }

        let new_addr = conn.migrate("127.0.0.1:0".parse().unwrap()).await.unwrap();
        assert_eq!(conn.stats().pmtu_chunk_size, 1200);
        tx.write_all(b"moved").await.unwrap();
        conn.flush().await.unwrap();
        assert_eq!(peer.peer_addr(), new_addr);
        assert_eq!(peer.stats().pmtu_chunk_size, 1200);
    })
    .await
    .expect("PMTU 升档与迁移测试超时");
}

#[test]
fn lifecycle_protocol_all_frame_variants_roundtrip() {
    let packet = Packet {
        header: PacketHeader { cid: 0x1122_3344_5566_7788, pn: 77 },
        frames: vec![
            Frame::Stream { stream_id: 1, offset: 2, data: Bytes::from_static(b"data") },
            Frame::ack_from_pns(9, 100, &[8, 9]),
            Frame::ConnectionClose { error_code: 7, reason: Bytes::from_static(b"reason") },
            Frame::MaxStreamData { stream_id: 1, max_offset: 4096 },
            Frame::MaxData { max_offset: 8192 },
            Frame::StopSending { stream_id: 1 },
            Frame::WindowProbe { stream_id: 1 },
        ],
    };
    let mut buf = BytesMut::new();
    packet.encode(&mut buf).expect("encode all frames");
    assert_eq!(buf.len(), packet.encoded_len());
    assert!(packet.is_ack_eliciting());
    assert_eq!(Packet::decode(&buf).expect("decode all frames"), packet);
    assert_eq!(
        Packet::decode_bytes(buf.clone().freeze()).expect("decode_bytes all frames"),
        packet
    );
    assert!(!Frame::ack_from_pns(1, 0, &[1]).is_reliable_control());
    assert!(Frame::MaxStreamData { stream_id: 1, max_offset: 1 }.is_reliable_control());
    assert!(Frame::MaxData { max_offset: 1 }.is_reliable_control());
    assert!(Frame::StopSending { stream_id: 1 }.is_reliable_control());
    assert!(!Frame::WindowProbe { stream_id: 1 }.is_reliable_control());
    assert!(!Frame::WindowProbe { stream_id: 1 }.is_ack_eliciting());
    assert!(!Frame::ConnectionClose { error_code: 0, reason: Bytes::new() }.is_ack_eliciting());
}
