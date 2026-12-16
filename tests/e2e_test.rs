use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use slipstream::{Endpoint, EndpointConfig};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;

const STREAM_SIZE: usize = 100 * 1024; // 100 KB per stream
const HALF_SIZE: usize = STREAM_SIZE / 2;

fn make_test_payload(seed: u64, len: usize) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut data = vec![0u8; len];
    rng.fill(data.as_mut_slice());
    data
}

#[tokio::test]
async fn e2e_30pct_loss_multistream_and_connection_migration() {
    let server_cfg = EndpointConfig {
        rto: Duration::from_millis(80),
        ack_delay: Duration::from_millis(2),
        ..EndpointConfig::default()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg)
        .await
        .unwrap();
    let server_addr = server.local_addr().unwrap();

    let sent_attempts = Arc::new(AtomicU64::new(0));
    let dropped_count = Arc::new(AtomicU64::new(0));
    let rng = Arc::new(Mutex::new(StdRng::seed_from_u64(0x2026_1209)));

    let attempts_hook = sent_attempts.clone();
    let dropped_hook = dropped_count.clone();
    let client_cfg = EndpointConfig {
        rto: Duration::from_millis(80),
        ack_delay: Duration::from_millis(2),
        outbound_filter: Some(Arc::new(move |_pkt, _addr| {
            attempts_hook.fetch_add(1, Ordering::Relaxed);
            let mut guard = rng.lock().unwrap();
            if guard.gen_bool(0.30) {
                dropped_hook.fetch_add(1, Ordering::Relaxed);
                false
            } else {
                true
            }
        })),
        ..EndpointConfig::default()
    };

    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg)
        .await
        .unwrap();
    let initial_client_addr = client.local_addr().unwrap();

    let data_s1 = make_test_payload(0x1111_1111, STREAM_SIZE);
    let data_s2 = make_test_payload(0x2222_2222, STREAM_SIZE);
    let expected_sha1 = Sha256::digest(&data_s1).to_vec();
    let expected_sha2 = Sha256::digest(&data_s2).to_vec();

    let server_task = tokio::spawn(async move {
        let srv_conn = server.accept().await.expect("server accept connection");
        let mut rx_tasks = Vec::new();
        for _ in 0..2 {
            let mut stream = srv_conn
                .accept_stream()
                .await
                .expect("server accept stream");
            rx_tasks.push(tokio::spawn(async move {
                let id = stream.stream_id();
                let mut received = Vec::with_capacity(STREAM_SIZE);
                stream.read_to_end(&mut received).await.unwrap();
                let digest = Sha256::digest(&received).to_vec();
                (id, received.len(), digest)
            }));
        }

        let mut results = HashMap::new();
        for task in rx_tasks {
            let (id, len, digest) = task.await.unwrap();
            results.insert(id, (len, digest));
        }
        (srv_conn, results)
    });

    let cid = 0xCAFE_BABE_0001;
    let client_conn = client.connect(server_addr, cid).await.unwrap();
    let mut s1 = client_conn.open_stream(1).await.unwrap();
    let mut s2 = client_conn.open_stream(2).await.unwrap();

    // Phase 1: send first 50% on both streams concurrently
    let (r1, r2) = tokio::join!(
        s1.write_all(&data_s1[..HALF_SIZE]),
        s2.write_all(&data_s2[..HALF_SIZE]),
    );
    r1.unwrap();
    r2.unwrap();
    client_conn.flush().await.unwrap();

    // Connection migration: switch to a freshly bound UDP port while keeping CID
    let migrated_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let migrated_addr = migrated_socket.local_addr().unwrap();
    assert_ne!(migrated_addr.port(), initial_client_addr.port());
    client_conn.migrate_socket(migrated_socket).await.unwrap();

    // Phase 2: send remaining 50% on both streams concurrently and finish
    let (r1, r2) = tokio::join!(
        async {
            s1.write_all(&data_s1[HALF_SIZE..]).await?;
            s1.shutdown().await
        },
        async {
            s2.write_all(&data_s2[HALF_SIZE..]).await?;
            s2.shutdown().await
        }
    );
    r1.unwrap();
    r2.unwrap();
    client_conn.flush().await.unwrap();

    let (srv_conn, results) = tokio::time::timeout(Duration::from_secs(30), server_task)
        .await
        .expect("e2e transfer timed out")
        .unwrap();

    let (len1, sha1) = results.get(&1).expect("stream 1 received");
    let (len2, sha2) = results.get(&2).expect("stream 2 received");
    assert_eq!(*len1, STREAM_SIZE);
    assert_eq!(*len2, STREAM_SIZE);
    assert_eq!(*sha1, expected_sha1);
    assert_eq!(*sha2, expected_sha2);

    assert_eq!(srv_conn.peer_addr(), migrated_addr);

    let total_attempts = sent_attempts.load(Ordering::Relaxed);
    let total_dropped = dropped_count.load(Ordering::Relaxed);
    assert!(total_dropped > 0, "expected packet drops under 30% loss");
    let drop_rate = total_dropped as f64 / total_attempts as f64;
    assert!(
        (0.15..=0.45).contains(&drop_rate),
        "unexpected drop rate: {drop_rate:.3} ({total_dropped}/{total_attempts})"
    );
}

#[tokio::test]
async fn e2e_extreme_loss_30_50_70_integrity() {
    const EXTREME_SIZE: usize = 64 * 1024;

    for (rate, seed) in [(0.30, 0x3030_u64), (0.50, 0x5050_u64), (0.70, 0x7070_u64)] {
        let server_cfg = EndpointConfig {
            rto: Duration::from_millis(80),
            ack_delay: Duration::from_millis(2),
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg)
            .await
            .unwrap();
        let server_addr = server.local_addr().unwrap();

        let sent_attempts = Arc::new(AtomicU64::new(0));
        let dropped_count = Arc::new(AtomicU64::new(0));
        let rng = Arc::new(Mutex::new(StdRng::seed_from_u64(seed)));

        let attempts_hook = sent_attempts.clone();
        let dropped_hook = dropped_count.clone();
        let client_cfg = EndpointConfig {
            rto: Duration::from_millis(80),
            ack_delay: Duration::from_millis(2),
            outbound_filter: Some(Arc::new(move |_pkt, _addr| {
                attempts_hook.fetch_add(1, Ordering::Relaxed);
                let mut guard = rng.lock().unwrap();
                if guard.gen_bool(rate) {
                    dropped_hook.fetch_add(1, Ordering::Relaxed);
                    false
                } else {
                    true
                }
            })),
            ..EndpointConfig::default()
        };

        let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg)
            .await
            .unwrap();
        let payload = make_test_payload(seed, EXTREME_SIZE);
        let expected_sha = Sha256::digest(&payload).to_vec();

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.unwrap();
            let mut srv_stream = srv_conn.accept_stream().await.unwrap();
            let mut received = Vec::with_capacity(EXTREME_SIZE);
            srv_stream.read_to_end(&mut received).await.unwrap();
            (server, srv_conn, received)
        });

        let client_conn = client.connect(server_addr, seed).await.unwrap();
        let mut stream = client_conn.open_stream(1).await.unwrap();

        tokio::time::timeout(Duration::from_secs(20), async {
            stream.write_all(&payload).await.unwrap();
            stream.shutdown().await.unwrap();
            client_conn.flush().await.unwrap();
        })
        .await
        .unwrap_or_else(|_| panic!("extreme loss {rate} timed out on client"));

        let (_server, _srv_conn, received) =
            tokio::time::timeout(Duration::from_secs(20), server_task)
                .await
                .unwrap_or_else(|_| panic!("extreme loss {rate} timed out on server"))
                .unwrap();

        assert_eq!(received.len(), EXTREME_SIZE, "size mismatch at loss={rate}");
        assert_eq!(
            Sha256::digest(&received).to_vec(),
            expected_sha,
            "SHA-256 mismatch at loss={rate}"
        );

        let attempts = sent_attempts.load(Ordering::Relaxed);
        let dropped = dropped_count.load(Ordering::Relaxed);
        let observed = dropped as f64 / attempts as f64;
        assert!(
            ((rate - 0.15)..=(rate + 0.15)).contains(&observed),
            "unexpected observed drop rate {observed:.3} for target {rate} ({dropped}/{attempts})"
        );
    }
}

#[tokio::test]
async fn e2e_ooo_quota_overflow_retransmits_instead_of_truncating() {
    const SIZE: usize = 512 * 1024;

    let server_cfg = EndpointConfig {
        rto: Duration::from_millis(80),
        ack_delay: Duration::from_millis(2),
        max_stream_ooo_bytes: 64 * 1024,
        idle_timeout: Some(Duration::from_secs(2)),
        log_migrations: false,
        ..EndpointConfig::default()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg)
        .await
        .unwrap();
    let server_addr = server.local_addr().unwrap();

    let rng = Arc::new(Mutex::new(StdRng::seed_from_u64(0x0D3D_2201)));
    let client_cfg = EndpointConfig {
        rto: Duration::from_millis(80),
        ack_delay: Duration::from_millis(2),
        idle_timeout: Some(Duration::from_secs(2)),
        outbound_filter: Some(Arc::new(move |_pkt, _addr| {
            let mut guard = rng.lock().unwrap();
            !guard.gen_bool(0.30)
        })),
        ..EndpointConfig::default()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg)
        .await
        .unwrap();

    let payload = make_test_payload(0x0D3D_2201, SIZE);
    let expected_sha = Sha256::digest(&payload).to_vec();

    let server_task = tokio::spawn(async move {
        let srv_conn = server.accept().await.unwrap();
        let mut srv_stream = srv_conn.accept_stream().await.unwrap();
        let mut received = Vec::with_capacity(SIZE);
        srv_stream.read_to_end(&mut received).await.unwrap();
        (server, srv_conn, received)
    });

    let client_conn = client.connect(server_addr, 0x0D3D_2201).await.unwrap();
    let mut stream = client_conn.open_stream(1).await.unwrap();
    stream.write_all(&payload).await.unwrap();
    stream.shutdown().await.unwrap();
    client_conn.flush().await.unwrap();

    let (_server, _srv_conn, received) = tokio::time::timeout(Duration::from_secs(10), server_task)
        .await
        .expect("transfer timed out")
        .unwrap();

    assert_eq!(received.len(), SIZE);
    assert_eq!(Sha256::digest(&received).to_vec(), expected_sha);
}
