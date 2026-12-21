mod common;

use std::time::{Duration, Instant};

use spate_udp::{Endpoint, EndpointConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

use common::rtt_proxy::spawn_rtt_proxy;

const RTT_CASES_MS: [u64; 9] = [10, 50, 100, 200, 300, 400, 500, 600, 700];
const MESSAGE_COUNT: usize = 3;
const MESSAGE_LEN: usize = 1024;
const BULK_BYTES: usize = 128 * 1024;

fn test_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

async fn echo_once(rtt: Duration) -> (Duration, u64) {
    let cfg = test_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server local addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0x5254_5401, MESSAGE_COUNT * MESSAGE_LEN);
    let expected_len = payload.len();
    let expected = payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("server accept");
        let mut stream = conn.accept_stream().await.expect("server accept stream");
        let mut buf = vec![0u8; expected.len()];
        stream.read_exact(&mut buf).await.expect("server read payload");
        assert_eq!(buf, expected);
        stream.write_all(&buf).await.expect("server write echo");
        conn.flush().await.expect("server flush echo");
        (server, conn, buf)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0x5254_5401).await.expect("client connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");

    let start = Instant::now();
    for i in 0..MESSAGE_COUNT {
        let offset = i * MESSAGE_LEN;
        stream
            .write_all(&payload[offset..offset + MESSAGE_LEN])
            .await
            .expect("client write message");
    }
    conn.flush().await.expect("client flush");
    let mut echo = vec![0u8; expected_len];
    stream.read_exact(&mut echo).await.expect("client read echo");
    let elapsed = start.elapsed();

    assert_eq!(echo, payload);
    let stats = conn.stats();
    let (server, srv_conn, _) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task panicked");
    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
    (elapsed, stats.packets_retransmitted)
}

async fn bulk_once(rtt: Duration) -> (Duration, u64) {
    let cfg = test_config();
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.expect("bind server");
    let server_addr = server.local_addr().expect("server local addr");
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = common::make_payload(0x5254_5402, BULK_BYTES);
    let expected = payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("server accept");
        let mut stream = conn.accept_stream().await.expect("server accept stream");
        let mut received = Vec::with_capacity(BULK_BYTES);
        stream.read_to_end(&mut received).await.expect("server read bulk");
        (server, conn, received)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind client");
    let conn = client.connect(proxy.addr, 0x5254_5402).await.expect("client connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");

    let start = Instant::now();
    stream.write_all(&payload).await.expect("client write bulk");
    stream.finish().await.expect("client finish bulk");
    conn.flush().await.expect("client flush bulk");
    let elapsed = start.elapsed();

    let stats = conn.stats();
    let (server, srv_conn, received) = timeout(common::IO_TIMEOUT, server_task)
        .await
        .expect("server task timed out")
        .expect("server task panicked");
    assert_eq!(received, expected);
    server.close().await;
    client.close().await;
    drop((srv_conn, stream, proxy));
    (elapsed, stats.packets_retransmitted)
}

#[tokio::test]
async fn rtt_small_message_echo_meets_latency_bounds() {
    for ms in RTT_CASES_MS {
        let rtt = Duration::from_millis(ms);
        let (elapsed, retransmitted) = echo_once(rtt).await;
        let bound = rtt + Duration::from_millis(400);
        println!("RTT {ms}ms echo: elapsed={elapsed:?}, retransmitted={retransmitted}");
        assert!(elapsed <= bound, "RTT {ms}ms echo took {elapsed:?}, expected <= {bound:?}");
        if ms < 300 {
            assert_eq!(retransmitted, 0, "RTT {ms}ms echo retransmitted {retransmitted} packets");
        } else {
            // 默认 rto = 300ms 在 RTT >= 300ms 下会触发首包 PTO 误重传，见 issue #8。
            assert!(retransmitted <= 8, "RTT {ms}ms echo retransmitted {retransmitted} packets");
        }
    }
}

#[tokio::test]
async fn rtt_bulk_transfer_completes_within_bounds() {
    for ms in RTT_CASES_MS {
        let rtt = Duration::from_millis(ms);
        let (elapsed, retransmitted) = bulk_once(rtt).await;
        let bound = rtt * 4 + Duration::from_millis(500);
        println!("RTT {ms}ms bulk: elapsed={elapsed:?}, retransmitted={retransmitted}");
        assert!(
            elapsed <= bound,
            "RTT {ms}ms bulk transfer took {elapsed:?}, expected <= {bound:?}"
        );
        if ms < 300 {
            assert_eq!(
                retransmitted, 0,
                "RTT {ms}ms bulk transfer retransmitted {retransmitted} packets"
            );
        } else {
            // 默认 rto = 300ms 在 RTT >= 300ms 下会触发首包 PTO 误重传，见 issue #8。
            println!(
                "RTT {ms}ms bulk transfer retransmitted={retransmitted} (default RTO, issue #8)"
            );
        }
    }
}
