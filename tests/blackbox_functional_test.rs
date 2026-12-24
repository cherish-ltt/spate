mod common;

use std::collections::HashMap;
use std::time::Duration;

use spate_udp::EndpointConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;
use tokio::time::timeout;

fn quiet_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

#[tokio::test]
async fn functional_bidirectional_half_close_roundtrip() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut request = Vec::new();
            stream.read_to_end(&mut request).await.expect("server read request");
            stream.write_all(b"reply:ok").await.expect("server write reply");
            stream.finish().await.expect("server finish");
            srv_conn.flush().await.expect("server flush");
            (server, request)
        });

        let conn = client.connect(addr, 0xF001).await.expect("client connect");
        let mut stream = conn.open_stream(11).await.expect("open stream");
        stream.write_all(b"request:hello").await.expect("client write");
        stream.finish().await.expect("client finish");
        conn.flush().await.expect("client flush");

        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).await.expect("client read reply");
        assert_eq!(reply, b"reply:ok");

        let (_server, request) = server_task.await.expect("server task");
        assert_eq!(request, b"request:hello");
        client.close().await;
    })
    .await
    .expect("bidirectional half-close roundtrip timed out");
}

#[tokio::test]
async fn functional_server_initiated_streams_are_bidirectional() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut hello = srv_conn.accept_stream().await.expect("server accept hello stream");
            let mut greeting = Vec::new();
            hello.read_to_end(&mut greeting).await.expect("server read greeting");
            assert_eq!(greeting, b"hello");

            let mut s101 = srv_conn.open_stream(101).await.expect("server open 101");
            let mut s102 = srv_conn.open_stream(102).await.expect("server open 102");
            let (a, b) = tokio::join!(
                s101.write_all(b"from-server-101"),
                s102.write_all(b"from-server-102")
            );
            a.expect("server write 101");
            b.expect("server write 102");
            s101.finish().await.expect("server finish 101");
            s102.finish().await.expect("server finish 102");
            srv_conn.flush().await.expect("server flush");

            let (mut r101, mut r102) = (Vec::new(), Vec::new());
            let (ra, rb) = tokio::join!(s101.read_to_end(&mut r101), s102.read_to_end(&mut r102));
            ra.expect("server read reply 101");
            rb.expect("server read reply 102");
            (srv_conn, r101, r102)
        });

        let conn = client.connect(addr, 0xF002).await.expect("client connect");
        let mut hello = conn.open_stream(1).await.expect("client open hello stream");
        hello.write_all(b"hello").await.expect("client write hello");
        hello.finish().await.expect("client finish hello");
        conn.flush().await.expect("client flush");

        let mut streams = HashMap::new();
        for _ in 0..2 {
            let stream = timeout(common::IO_TIMEOUT, conn.accept_stream())
                .await
                .expect("client accept server stream timeout")
                .expect("server stream ended unexpectedly");
            streams.insert(stream.stream_id(), stream);
        }
        assert_eq!(streams.len(), 2);

        let mut s101 = streams.remove(&101).expect("stream 101 present");
        let mut s102 = streams.remove(&102).expect("stream 102 present");
        let (mut d101, mut d102) = (Vec::new(), Vec::new());
        let (r1, r2) = tokio::join!(s101.read_to_end(&mut d101), s102.read_to_end(&mut d102));
        r1.expect("client read 101");
        r2.expect("client read 102");
        assert_eq!(d101, b"from-server-101");
        assert_eq!(d102, b"from-server-102");

        s101.write_all(b"client-ack-101").await.expect("client reply 101");
        s102.write_all(b"client-ack-102").await.expect("client reply 102");
        s101.finish().await.expect("client finish 101");
        s102.finish().await.expect("client finish 102");
        conn.flush().await.expect("client flush replies");

        let (srv_conn, r101, r102) = server_task.await.expect("server task");
        assert_eq!(r101, b"client-ack-101");
        assert_eq!(r102, b"client-ack-102");
        assert_eq!(srv_conn.cid(), 0xF002);
        client.close().await;
    })
    .await
    .expect("server-initiated stream test timed out");
}

#[tokio::test]
async fn functional_streams_do_not_head_of_line_block_each_other() {
    timeout(Duration::from_secs(30), async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let payload = common::make_payload(0x0101_0101, 512 * 1024);
        let payload_len = payload.len();
        let writer_payload = payload.clone();
        let expected_sha = common::sha256_digest(&payload);

        let (fast_done_tx, fast_done_rx) = oneshot::channel();

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let first = srv_conn.accept_stream().await.expect("accept first stream");
            let second = srv_conn.accept_stream().await.expect("accept second stream");
            let mut streams = HashMap::new();
            streams.insert(first.stream_id(), first);
            streams.insert(second.stream_id(), second);
            assert_eq!(streams.len(), 2);

            let mut blocked = streams.remove(&1).expect("blocked stream present");
            let mut fast = streams.remove(&2).expect("fast stream present");
            let mut fast_data = Vec::new();
            fast.read_to_end(&mut fast_data).await.expect("read fast stream");
            fast_done_tx.send(()).expect("signal fast stream done");
            let mut blocked_data = Vec::with_capacity(payload_len);
            blocked.read_to_end(&mut blocked_data).await.expect("read blocked stream");
            (server, fast_data, blocked_data)
        });

        let conn = client.connect(addr, 0xF003).await.expect("client connect");
        let mut large = conn.open_stream(1).await.expect("open large stream");
        let mut fast = conn.open_stream(2).await.expect("open fast stream");
        let writer = tokio::spawn(async move {
            large.write_all(&writer_payload).await.expect("write large payload");
            large.finish().await.expect("finish large stream");
        });

        fast.write_all(b"fast-path").await.expect("write fast stream");
        fast.finish().await.expect("finish fast stream");
        conn.flush().await.expect("flush");

        timeout(Duration::from_secs(2), fast_done_rx)
            .await
            .expect("fast stream was head-of-line blocked")
            .expect("fast stream signal");
        writer.await.expect("large writer task");

        let (_server, fast_data, blocked_data) = server_task.await.expect("server task");
        assert_eq!(fast_data, b"fast-path");
        assert_eq!(blocked_data.len(), payload_len);
        assert_eq!(common::sha256_digest(&blocked_data), expected_sha);
        client.close().await;
    })
    .await
    .expect("head-of-line blocking test timed out");
}

#[tokio::test]
async fn functional_stats_and_migration_api() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let initial_client_addr = client.local_addr().expect("client local addr");

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await.expect("server read");
            let peer = srv_conn.peer_addr();
            let stats = srv_conn.stats();
            (srv_conn, data, peer, stats)
        });

        let conn = client.connect(addr, 0xF004).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"before-").await.expect("write before migration");
        conn.flush().await.expect("flush before migration");

        let before = conn.stats();
        assert!(before.packets_sent > 0);
        assert!(before.packets_received > 0);
        assert!(before.bytes_sent >= 7);
        assert!(before.srtt_us > 0, "srtt should be sampled after flush: {before:?}");
        assert!(before.cwnd_bytes > 0);

        let new_addr =
            conn.migrate("127.0.0.1:0".parse().expect("loopback addr")).await.expect("migrate");
        assert_ne!(new_addr, initial_client_addr);
        assert_eq!(conn.peer_addr(), addr);

        stream.write_all(b"after").await.expect("write after migration");
        stream.finish().await.expect("finish after migration");
        conn.flush().await.expect("flush after migration");

        let (srv_conn, data, peer, srv_stats) = server_task.await.expect("server task");
        assert_eq!(data, b"before-after");
        assert_eq!(peer, new_addr);
        assert_eq!(srv_conn.peer_addr(), new_addr);
        assert!(srv_stats.migrations >= 1);
        assert!(srv_stats.bytes_received >= 12);
        assert_eq!(conn.cid(), 0xF004);
        assert_eq!(srv_conn.cid(), 0xF004);
        client.close().await;
    })
    .await
    .expect("stats and migration test timed out");
}

#[tokio::test]
async fn functional_close_notifies_peer_and_blocks_further_operations() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await.expect("server read");
            let after_close = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
                .await
                .expect("server accept_stream timeout after peer close");
            (server, srv_conn, stream, data, after_close)
        });

        let conn = client.connect(addr, 0xF005).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"close me").await.expect("write");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush");

        conn.close(42, b"bye".as_slice()).await.expect("close");
        assert!(conn.is_closed());
        assert!(conn.open_stream(2).await.is_err(), "open_stream after close must fail");
        assert!(conn.flush().await.is_err(), "flush after close must fail");

        let (_server, srv_conn, mut srv_stream, data, after_close) =
            server_task.await.expect("server task");
        assert_eq!(data, b"close me");
        assert!(after_close.is_none(), "accept_stream must yield None after peer close");
        assert!(srv_conn.is_closed());
        let mut eof_buf = [0u8; 8];
        assert_eq!(srv_stream.read(&mut eof_buf).await.expect("read after close"), 0);

        conn.close(42, b"again".as_slice()).await.expect("second close is idempotent");
        client.close().await;
    })
    .await
    .expect("close semantics test timed out");
}

#[tokio::test]
async fn functional_idle_timeout_closes_idle_connection() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = EndpointConfig {
            idle_timeout: Some(Duration::from_millis(150)),
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xF006).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"ping").await.expect("write");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush");

        let srv_conn = server.accept().await.expect("server accept");
        let mut srv_stream = srv_conn.accept_stream().await.expect("server accept stream");
        let mut data = Vec::new();
        srv_stream.read_to_end(&mut data).await.expect("server read");
        assert_eq!(data, b"ping");

        assert!(
            timeout(Duration::from_secs(5), conn.accept_stream())
                .await
                .expect("idle timeout wait")
                .is_none()
        );
        assert!(conn.is_closed());
        assert!(
            timeout(Duration::from_secs(5), srv_conn.accept_stream())
                .await
                .expect("peer idle timeout wait")
                .is_none()
        );
        assert!(srv_conn.is_closed());
    })
    .await
    .expect("idle timeout test timed out");
}

#[tokio::test]
async fn functional_idle_timeout_none_keeps_connection_usable() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = EndpointConfig {
            idle_timeout: None,
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xF007).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"a").await.expect("write a");
        conn.flush().await.expect("flush a");

        let srv_conn = server.accept().await.expect("server accept");
        let mut srv_stream = srv_conn.accept_stream().await.expect("server accept stream");
        let mut first = [0u8; 1];
        srv_stream.read_exact(&mut first).await.expect("server read a");
        assert_eq!(&first, b"a");

        let elapsed = timeout(Duration::from_millis(200), conn.accept_stream()).await;
        assert!(elapsed.is_err(), "idle_timeout=None must not close the connection");
        assert!(!conn.is_closed());
        assert!(!srv_conn.is_closed());

        stream.write_all(b"b").await.expect("write b");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush b");
        let mut rest = Vec::new();
        srv_stream.read_to_end(&mut rest).await.expect("server read b");
        assert_eq!(rest, b"b");
        client.close().await;
    })
    .await
    .expect("idle_timeout=None test timed out");
}

#[tokio::test]
async fn functional_connection_clone_shares_state() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xF008).await.expect("client connect");
        let clone = conn.clone();
        assert_eq!(clone.cid(), conn.cid());
        assert_eq!(clone.peer_addr(), conn.peer_addr());

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await.expect("server read");
            (server, data)
        });

        let mut stream = clone.open_stream(1).await.expect("open via clone");
        stream.write_all(b"via clone").await.expect("write via clone");
        stream.finish().await.expect("finish via clone");
        clone.flush().await.expect("flush via clone");

        let (_server, data) = server_task.await.expect("server task");
        assert_eq!(data, b"via clone");

        clone.close(0, b"closed via clone".as_slice()).await.expect("close via clone");
        assert!(conn.is_closed(), "closing via clone must close the shared connection");
        client.close().await;
    })
    .await
    .expect("connection clone test timed out");
}

#[tokio::test]
async fn functional_transfer_with_custom_chunk_sizes_and_cwnd_limits() {
    timeout(Duration::from_secs(30), async {
        let cases = [(1usize, 64usize), (64, 1024), (1337, 8 * 1024), (9181, 16 * 1024)];
        for (chunk_size, payload_len) in cases {
            let cfg = EndpointConfig {
                max_chunk_size: chunk_size,
                log_migrations: false,
                ..EndpointConfig::default()
            };
            let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
            let payload = common::make_payload(0xC0DE + chunk_size as u64, payload_len);
            let expected = common::sha256_digest(&payload);

            let server_task = tokio::spawn(async move {
                let srv_conn = server.accept().await.expect("server accept");
                let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
                let mut data = Vec::with_capacity(payload_len);
                stream.read_to_end(&mut data).await.expect("server read");
                (server, data)
            });

            let conn =
                client.connect(addr, 0xF100 + chunk_size as u64).await.expect("client connect");
            let mut stream = conn.open_stream(1).await.expect("open stream");
            stream.write_all(&payload).await.expect("write payload");
            stream.finish().await.expect("finish");
            conn.flush().await.expect("flush");

            let (_server, data) = server_task.await.expect("server task");
            assert_eq!(data.len(), payload_len, "chunk size {chunk_size}");
            assert_eq!(common::sha256_digest(&data), expected, "chunk size {chunk_size}");
            client.close().await;
        }

        let cfg = EndpointConfig {
            initial_cwnd_bytes: 1,
            min_cwnd_bytes: 1,
            max_inflight_bytes: Some(1),
            ack_delay: Duration::ZERO,
            fast_loss_threshold: None,
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let payload = common::make_payload(0xC0DF, 2048);
        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await.expect("server read");
            (server, data)
        });
        let conn = client.connect(addr, 0xF101).await.expect("client connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(&payload).await.expect("write payload");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush");
        let (_server, data) = server_task.await.expect("server task");
        assert_eq!(data, payload);
        client.close().await;
    })
    .await
    .expect("custom chunk/cwnd test timed out");
}

#[tokio::test]
async fn functional_transfer_respects_custom_max_inflight_bytes() {
    timeout(Duration::from_secs(20), async {
        for max_inflight_bytes in [1337usize, 4 * 1024 * 1024] {
            let cfg = EndpointConfig {
                max_inflight_bytes: Some(max_inflight_bytes),
                log_migrations: false,
                ..EndpointConfig::default()
            };
            let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
            let payload = common::make_payload(0xBEEF + max_inflight_bytes as u64, 8 * 1024);
            let expected = payload.clone();
            let server_task = tokio::spawn(async move {
                let srv_conn = server.accept().await.expect("server accept");
                let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
                let mut data = Vec::with_capacity(expected.len());
                stream.read_to_end(&mut data).await.expect("server read");
                (server, data)
            });
            let conn =
                client.connect(addr, 0xF200 + max_inflight_bytes as u64).await.expect("connect");
            let mut stream = conn.open_stream(1).await.expect("open stream");
            stream.write_all(&payload).await.expect("write payload");
            stream.finish().await.expect("finish");
            conn.flush().await.expect("flush");
            let (_server, data) = server_task.await.expect("server task");
            assert_eq!(data, payload, "max_inflight_bytes={max_inflight_bytes}");
            client.close().await;
        }
    })
    .await
    .expect("custom max_inflight_bytes test timed out");
}
