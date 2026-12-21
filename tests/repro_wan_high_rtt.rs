use std::sync::Arc;
use std::time::{Duration, Instant};

use spate_udp::Endpoint;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;

#[tokio::test]
async fn high_rtt_150ms_handshake_flush_and_64k_echo_without_pto_storm() {
    let server = Endpoint::bind("127.0.0.1:0").await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");

    // Local UDP delay proxy adding 75ms one-way delay (150ms RTT) in both directions.
    let proxy = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind proxy"));
    let proxy_addr = proxy.local_addr().expect("proxy addr");
    let one_way = Duration::from_millis(75);

    let proxy_task = tokio::spawn({
        let proxy = proxy.clone();
        async move {
            let mut client_addr = None;
            let mut buf = vec![0u8; 65536];
            loop {
                let Ok((n, from)) = proxy.recv_from(&mut buf).await else {
                    break;
                };
                let pkt = buf[..n].to_vec();
                let dst = if from == server_addr {
                    let Some(c) = client_addr else {
                        continue;
                    };
                    c
                } else {
                    client_addr = Some(from);
                    server_addr
                };
                let sock = proxy.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(one_way).await;
                    let _ = sock.send_to(&pkt, dst).await;
                });
            }
        }
    });

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept conn");
        let mut stream = conn.accept_stream().await.expect("accept stream");

        // 1. Echo initial hello
        let mut hello = [0u8; 13];
        stream.read_exact(&mut hello).await.expect("read hello");
        assert_eq!(&hello, b"\0lynn-spate/2");
        stream.write_all(&hello).await.expect("write hello");
        conn.flush().await.expect("server flush hello");

        // 2. Echo 64 KiB payload
        let mut payload = vec![0u8; 64 * 1024];
        stream.read_exact(&mut payload).await.expect("read 64k");
        stream.write_all(&payload).await.expect("write 64k");
        conn.flush().await.expect("server flush 64k");
    });

    let client = Endpoint::bind("127.0.0.1:0").await.expect("bind client");
    let conn = client.connect(proxy_addr, 4242).await.expect("connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");

    let start = Instant::now();
    tokio::time::timeout(Duration::from_secs(3), async {
        stream.write_all(b"\0lynn-spate/2").await.expect("write hello");
        conn.flush().await.expect("client flush hello");
        let mut echo = [0u8; 13];
        stream.read_exact(&mut echo).await.expect("read hello echo");
        assert_eq!(&echo, b"\0lynn-spate/2");

        let payload: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
        stream.write_all(&payload).await.expect("write 64k");
        conn.flush().await.expect("client flush 64k");
        let mut recv_buf = vec![0u8; 64 * 1024];
        stream.read_exact(&mut recv_buf).await.expect("read 64k echo");
        assert_eq!(recv_buf, payload);
    })
    .await
    .expect("150ms RTT transfer timed out");

    let elapsed = start.elapsed();
    let stats = conn.stats();
    println!(
        "150ms RTT test ok in {elapsed:?}: sent={} recv={} retx={}",
        stats.packets_sent, stats.packets_received, stats.packets_retransmitted
    );
    assert!(
        stats.packets_retransmitted <= 6,
        "expected no PTO storm over 150ms RTT, got {} retransmits",
        stats.packets_retransmitted
    );

    server_task.await.expect("server task ok");
    proxy_task.abort();
}
