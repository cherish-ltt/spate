mod common;

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use spate_udp::{Endpoint, EndpointConfig, OutboundFilter, Packet, Stream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Barrier;
use tokio::time::timeout;

fn quiet_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

fn lossy_config(seed: u64, loss: f64) -> EndpointConfig {
    let rng = Arc::new(Mutex::new(StdRng::seed_from_u64(seed)));
    let filter: OutboundFilter = Arc::new(move |_pkt: &Packet, _addr: SocketAddr| {
        let mut guard = rng.lock().expect("loss rng lock");
        guard.gen_bool(1.0 - loss)
    });
    EndpointConfig {
        rto: Duration::from_millis(80),
        ack_delay: Duration::from_millis(2),
        outbound_filter: Some(filter),
        log_migrations: false,
        ..EndpointConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrency_multi_client_multistream_integrity() {
    timeout(Duration::from_secs(30), async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        const CLIENTS: usize = 4;
        const STREAMS_PER_CLIENT: usize = 4;
        const PAYLOAD_LEN: usize = 16 * 1024;

        let server_task = tokio::spawn(async move {
            let mut tasks = Vec::new();
            for _ in 0..CLIENTS {
                let conn = server.accept().await.expect("server accept");
                tasks.push(tokio::spawn(async move {
                    let mut ids = Vec::new();
                    for _ in 0..STREAMS_PER_CLIENT {
                        let mut stream = conn.accept_stream().await.expect("server accept stream");
                        let id = stream.stream_id();
                        let mut data = Vec::with_capacity(PAYLOAD_LEN);
                        stream.read_to_end(&mut data).await.expect("server read stream");
                        assert_eq!(data.len(), PAYLOAD_LEN, "stream {id}");
                        let expected = common::make_payload(0x1000 + id, PAYLOAD_LEN);
                        assert_eq!(common::sha256_digest(&data), common::sha256_digest(&expected));
                        ids.push(id);
                    }
                    ids
                }));
            }
            let mut all_ids = Vec::new();
            for task in tasks {
                all_ids.extend(task.await.expect("server stream task"));
            }
            all_ids.sort_unstable();
            (server, all_ids)
        });

        let mut conns = Vec::new();
        for i in 0..CLIENTS {
            conns.push(client.connect(addr, 0xC000 + i as u64).await.expect("client connect"));
        }

        let mut writers = Vec::new();
        for (i, conn) in conns.iter().enumerate() {
            let conn = conn.clone();
            writers.push(tokio::spawn(async move {
                for j in 0..STREAMS_PER_CLIENT {
                    let id = ((i * 100 + j) as u64) * 4;
                    let payload = common::make_payload(0x1000 + id, PAYLOAD_LEN);
                    let mut stream = conn.open_stream(id).await.expect("client open stream");
                    stream.write_all(&payload).await.expect("client write");
                    stream.finish().await.expect("client finish");
                }
                conn.flush().await.expect("client flush");
            }));
        }
        for writer in writers {
            writer.await.expect("writer task");
        }

        let (_server, ids) = server_task.await.expect("server task");
        let mut expected: Vec<u64> = (0..CLIENTS)
            .flat_map(|i| (0..STREAMS_PER_CLIENT).map(move |j| ((i * 100 + j) as u64) * 4))
            .collect();
        expected.sort_unstable();
        assert_eq!(ids, expected);

        for conn in &conns {
            conn.close(0, b"done".as_slice()).await.expect("close client connection");
        }
        client.close().await;
    })
    .await
    .expect("multi-client multi-stream integrity test timed out");
}

#[tokio::test]
async fn concurrency_same_stream_id_race_has_one_winner() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xD001).await.expect("client connect");
        let barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let conn = conn.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                conn.open_stream(40).await.map_err(|e| e.kind())
            }));
        }

        let mut winner: Option<Stream> = None;
        let mut rejected = 0usize;
        for handle in handles {
            match handle.await.expect("open_stream task") {
                Ok(stream) => {
                    assert!(winner.is_none(), "more than one open_stream succeeded");
                    assert_eq!(stream.stream_id(), 40);
                    winner = Some(stream);
                },
                Err(kind) => {
                    assert_eq!(kind, ErrorKind::AlreadyExists);
                    rejected += 1;
                },
            }
        }
        assert_eq!(rejected, 7);
        let mut stream = winner.expect("exactly one stream should be opened");

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut srv_stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            srv_stream.read_to_end(&mut data).await.expect("server read");
            (server, data)
        });
        stream.write_all(b"winner").await.expect("winner write");
        stream.finish().await.expect("winner finish");
        conn.flush().await.expect("flush");
        let (_server, data) = server_task.await.expect("server task");
        assert_eq!(data, b"winner");
        client.close().await;
    })
    .await
    .expect("same stream id race test timed out");
}

#[tokio::test]
async fn concurrency_concurrent_flush_waiters_all_complete() {
    timeout(Duration::from_secs(20), async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xD002).await.expect("client connect");
        let payload = common::make_payload(0xD002, 64 * 1024);
        let payload_len = payload.len();
        let expected = common::sha256_digest(&payload);

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::with_capacity(payload_len);
            stream.read_to_end(&mut data).await.expect("server read");
            (server, data)
        });

        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(&payload).await.expect("write payload");
        stream.finish().await.expect("finish");
        let mut flushes = Vec::new();
        for _ in 0..4 {
            let conn = conn.clone();
            flushes.push(tokio::spawn(async move { conn.flush().await }));
        }
        for flush in flushes {
            flush.await.expect("flush task").expect("concurrent flush should succeed");
        }

        let (_server, data) = server_task.await.expect("server task");
        assert_eq!(common::sha256_digest(&data), expected);
        client.close().await;
    })
    .await
    .expect("concurrent flush test timed out");
}

#[tokio::test]
async fn concurrency_repeated_connect_close_cycles_stay_usable() {
    timeout(Duration::from_secs(30), async {
        let cfg = quiet_config();
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;

        for i in 0..8u64 {
            let cid = 0xE000 + i;
            let conn = client.connect(addr, cid).await.expect("client connect");
            let mut stream = conn.open_stream(0).await.expect("open stream");
            let message = format!("cycle-{i}");
            stream.write_all(message.as_bytes()).await.expect("write cycle message");
            stream.finish().await.expect("finish cycle stream");
            conn.flush().await.expect("flush cycle");

            let srv_conn = timeout(common::IO_TIMEOUT, server.accept())
                .await
                .expect("accept timeout")
                .expect("server accept");
            assert_ne!(srv_conn.cid(), 0);
            let mut srv_stream = timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
                .await
                .expect("accept_stream timeout")
                .expect("server accept stream");
            let mut data = Vec::new();
            srv_stream.read_to_end(&mut data).await.expect("server read cycle");
            assert_eq!(data, message.as_bytes());
            srv_stream.write_all(b"ack").await.expect("server write ack");
            srv_stream.finish().await.expect("server finish ack");
            srv_conn.flush().await.expect("server flush ack");
            let mut ack = Vec::new();
            stream.read_to_end(&mut ack).await.expect("client read ack");
            assert_eq!(ack, b"ack");

            conn.close(0, b"cycle done".as_slice()).await.expect("close cycle connection");
            assert!(
                timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
                    .await
                    .expect("peer close timeout")
                    .is_none()
            );
            assert!(srv_conn.is_closed());
        }
        client.close().await;
    })
    .await
    .expect("repeated connect/close cycles test timed out");
}

#[tokio::test]
async fn concurrency_lossy_bidirectional_multistream_integrity() {
    timeout(Duration::from_secs(30), async {
        let (server, client, addr) =
            common::bind_pair(lossy_config(0x1001, 0.05), lossy_config(0x2002, 0.05)).await;
        const STREAMS: usize = 3;
        const PAYLOAD_LEN: usize = 8 * 1024;

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut tasks = Vec::new();
            for _ in 0..STREAMS {
                let conn = srv_conn.clone();
                tasks.push(tokio::spawn(async move {
                    let mut stream = conn.accept_stream().await.expect("server accept stream");
                    let id = stream.stream_id();
                    let mut data = Vec::with_capacity(PAYLOAD_LEN);
                    stream.read_to_end(&mut data).await.expect("server read");
                    assert_eq!(data.len(), PAYLOAD_LEN);
                    let expected = common::make_payload(0x3000 + id, PAYLOAD_LEN);
                    assert_eq!(common::sha256_digest(&data), common::sha256_digest(&expected));
                    let reply = common::make_payload(0x4000 + id, 1024);
                    stream.write_all(&reply).await.expect("server write reply");
                    stream.finish().await.expect("server finish reply");
                    (id, common::sha256_digest(&reply))
                }));
            }
            let mut replies = Vec::new();
            for task in tasks {
                replies.push(task.await.expect("server stream task"));
            }
            srv_conn.flush().await.expect("server flush");
            (server, srv_conn, replies)
        });

        let conn = client.connect(addr, 0xD003).await.expect("client connect");
        let mut writers = Vec::new();
        for idx in 0..STREAMS as u64 {
            let id = idx * 4;
            let conn = conn.clone();
            let payload = common::make_payload(0x3000 + id, PAYLOAD_LEN);
            writers.push(tokio::spawn(async move {
                let mut stream = conn.open_stream(id).await.expect("client open stream");
                stream.write_all(&payload).await.expect("client write");
                stream.finish().await.expect("client finish");
                (id, stream)
            }));
        }
        let mut streams = Vec::new();
        for writer in writers {
            streams.push(writer.await.expect("writer task"));
        }
        conn.flush().await.expect("client flush");

        let (_server, _srv_conn, replies) = server_task.await.expect("server task");
        for (id, mut stream) in streams {
            let mut reply = Vec::new();
            stream.read_to_end(&mut reply).await.expect("client read reply");
            let expected =
                replies.iter().find(|(reply_id, _)| *reply_id == id).expect("reply present");
            assert_eq!(common::sha256_digest(&reply), expected.1);
        }
        client.close().await;
    })
    .await
    .expect("lossy bidirectional multistream test timed out");
}

#[tokio::test]
async fn concurrency_max_connections_enforced_and_released_after_close() {
    timeout(Duration::from_secs(20), async {
        let server_cfg = EndpointConfig {
            max_connections: 1,
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(server_cfg, quiet_config()).await;

        let conn = client.connect(addr, 0xA001).await.expect("client connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(b"first").await.expect("write first");
        stream.finish().await.expect("finish first");
        conn.flush().await.expect("flush first");

        let srv_conn = server.accept().await.expect("server accept first");
        let mut srv_stream = srv_conn.accept_stream().await.expect("server accept stream");
        let mut first = Vec::new();
        srv_stream.read_to_end(&mut first).await.expect("server read first");
        assert_eq!(first, b"first");

        let client2 = Endpoint::bind_with_config(
            "127.0.0.1:0",
            EndpointConfig { handshake_timeout: Duration::from_millis(200), ..quiet_config() },
        )
        .await
        .expect("bind client2");
        assert!(
            client2.connect(addr, 0xA002).await.is_err(),
            "max_connections=1 must reject new CIDs while the route is alive"
        );
        assert!(
            timeout(Duration::from_millis(120), server.accept()).await.is_err(),
            "max_connections=1 must not accept while the route is alive"
        );

        assert_eq!(server.stats().connections_accepted, 1);
        assert!(server.stats().connections_rejected >= 1);
        conn.close(0, b"free slot".as_slice()).await.expect("close first connection");
        assert!(
            timeout(common::IO_TIMEOUT, srv_conn.accept_stream())
                .await
                .expect("peer close timeout")
                .is_none()
        );
        assert!(srv_conn.is_closed());

        let conn2 = client.connect(addr, 0xA002).await.expect("client connect after release");
        let mut s2 = conn2.open_stream(0).await.expect("open stream after release");
        s2.write_all(b"blocked").await.expect("write after release");
        s2.finish().await.expect("finish after release");
        conn2.flush().await.expect("flush after release");
        let accepted = timeout(common::IO_TIMEOUT, server.accept())
            .await
            .expect("accept after release timeout")
            .expect("server should accept after the closed route is purged");
        assert_eq!(server.stats().connections_accepted, 2);
        let mut accepted_stream =
            accepted.accept_stream().await.expect("accept stream after release");
        let mut blocked = [0u8; 7];
        accepted_stream.read_exact(&mut blocked).await.expect("read after release");
        assert_eq!(&blocked, b"blocked");
        client2.close().await;
        client.close().await;
    })
    .await
    .expect("max_connections test timed out");
}
