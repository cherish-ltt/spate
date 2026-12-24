use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use criterion::{
    BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main,
};
use spate_udp::{Endpoint, EndpointConfig, OutboundFilter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;

#[path = "../tests/common/rtt_proxy.rs"]
mod rtt_proxy;

use rtt_proxy::{STANDARD_INTERNET_UDP_PAYLOAD, spawn_rtt_proxy, spawn_rtt_proxy_with_mtu};

const TRANSFER_BYTES: usize = 50 * 1024 * 1024; // 50 MB
const LOSS_TRANSFER_BYTES: usize = 10 * 1024 * 1024; // 10 MB
const RTT_CASES_MS: [u64; 5] = [10, 50, 100, 200, 300];
const RTT_ECHO_BYTES: usize = 3 * 1024;
const RTT_BULK_BYTES: usize = 128 * 1024;
const RTT_INTERNET_MTU_BULK_BYTES: usize = 4 * 1024 * 1024;
const RTT_INTERNET_MTU_CASES_MS: [u64; 2] = [50, 100];
const RTT_LARGE_INTERNET_MTU_BYTES: usize = 16 * 1024 * 1024;

/// Lock-free xorshift64* packet-drop filter for deterministic loss benchmarks.
fn make_loss_filter(loss_rate: f64, seed: u64) -> OutboundFilter {
    let state = Arc::new(AtomicU64::new(seed.max(1)));
    let threshold = (loss_rate * (u64::MAX as f64)) as u64;
    Arc::new(move |_pkt, _addr| {
        let mut cur = state.load(Ordering::Relaxed);
        let next = loop {
            let mut x = if cur == 0 { 0x9E37_79B9_7F4A_7C15 } else { cur };
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            match state.compare_exchange_weak(cur, x, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break x.wrapping_mul(0x2545_F491_4F6C_DD1D),
                Err(actual) => cur = actual,
            }
        };
        next >= threshold
    })
}

async fn transfer_stream(payload: Arc<Vec<u8>>, loss_rate: f64, seed: u64) -> usize {
    let expected_len = payload.len();
    let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();

    let client_cfg = if loss_rate > 0.0 {
        EndpointConfig {
            outbound_filter: Some(make_loss_filter(loss_rate, seed)),
            ..EndpointConfig::default()
        }
    } else {
        EndpointConfig::default()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.unwrap();

    let server_task = tokio::spawn(async move {
        let srv_conn = server.accept().await.unwrap();
        let mut srv_stream = srv_conn.accept_stream().await.unwrap();
        let mut total = 0usize;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = srv_stream.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            total += n;
        }
        (server, srv_conn, total)
    });

    let client_conn = client.connect(server_addr, 0x50_0000).await.unwrap();
    let mut client_stream = client_conn.open_stream(1).await.unwrap();
    client_stream.write_all(&payload).await.unwrap();
    client_stream.finish().await.unwrap();
    client_conn.flush().await.unwrap();

    let (_server, _srv_conn, received) = server_task.await.unwrap();
    assert_eq!(received, expected_len);
    received
}

fn bench_single_stream_50mb(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();

    let payload = Arc::new(vec![0xABu8; TRANSFER_BYTES]);

    let mut group = c.benchmark_group("spate_throughput");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(TRANSFER_BYTES as u64));
    group.bench_function("single_stream_50mb_loopback", |b| {
        b.iter(|| {
            let data = payload.clone();
            rt.block_on(transfer_stream(data, 0.0, 1))
        });
    });
    group.finish();
}

fn bench_loss_scenarios(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();

    let iter_counter = AtomicU64::new(1);

    let scenarios = [
        ("0.1pct", 0.001, LOSS_TRANSFER_BYTES),
        ("1pct", 0.01, LOSS_TRANSFER_BYTES),
        ("5pct", 0.05, LOSS_TRANSFER_BYTES),
        ("10pct", 0.10, LOSS_TRANSFER_BYTES),
        ("30pct", 0.30, LOSS_TRANSFER_BYTES),
        ("50pct", 0.50, LOSS_TRANSFER_BYTES),
        ("70pct", 0.70, LOSS_TRANSFER_BYTES),
    ];

    let mut group = c.benchmark_group("spate_loss_throughput");
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(5));

    for (label, loss_rate, transfer_bytes) in scenarios {
        let payload = Arc::new(vec![0xCDu8; transfer_bytes]);
        group.throughput(Throughput::Bytes(transfer_bytes as u64));
        group.bench_with_input(BenchmarkId::from_parameter(label), &loss_rate, |b, &rate| {
            b.iter(|| {
                let seed = iter_counter
                    .fetch_add(1, Ordering::Relaxed)
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    | 1;
                let data = payload.clone();
                rt.block_on(transfer_stream(data, rate, seed))
            });
        });
    }

    group.finish();
}

async fn rtt_echo_once(rtt: Duration) -> usize {
    let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = vec![0x5Au8; RTT_ECHO_BYTES];
    let server_payload = payload.clone();
    let (done_tx, done_rx) = oneshot::channel();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.unwrap();
        let mut stream = conn.accept_stream().await.unwrap();
        let mut buf = vec![0u8; server_payload.len()];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf, server_payload);
        stream.write_all(&buf).await.unwrap();
        let _ = done_rx.await;
        (server, conn)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
    let conn = client.connect(proxy.addr, 0x5254_5403).await.unwrap();
    let mut stream = conn.open_stream(1).await.unwrap();
    for chunk in payload.chunks(1024) {
        stream.write_all(chunk).await.unwrap();
    }
    conn.flush().await.unwrap();
    let mut echo = vec![0u8; payload.len()];
    stream.read_exact(&mut echo).await.unwrap();
    assert_eq!(echo, payload);

    let _ = done_tx.send(());
    let (_server, _srv_conn) = server_task.await.unwrap();
    client.close().await;
    drop((stream, conn, proxy));
    echo.len()
}

async fn rtt_bulk_once(rtt: Duration) -> usize {
    let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let proxy = spawn_rtt_proxy(server_addr, rtt).await;
    let payload = vec![0x3Cu8; RTT_BULK_BYTES];
    let expected = payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.unwrap();
        let mut stream = conn.accept_stream().await.unwrap();
        let mut received = Vec::with_capacity(RTT_BULK_BYTES);
        stream.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, expected);
        (server, conn)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
    let conn = client.connect(proxy.addr, 0x5254_5404).await.unwrap();
    let mut stream = conn.open_stream(1).await.unwrap();
    stream.write_all(&payload).await.unwrap();
    stream.finish().await.unwrap();
    conn.flush().await.unwrap();

    let (_server, _srv_conn) = server_task.await.unwrap();
    client.close().await;
    drop((stream, conn, proxy));
    payload.len()
}

async fn rtt_internet_mtu_bulk_once(rtt: Duration, total_bytes: usize) -> usize {
    let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let proxy =
        spawn_rtt_proxy_with_mtu(server_addr, rtt, Some(STANDARD_INTERNET_UDP_PAYLOAD)).await;
    let payload = vec![0x3Du8; total_bytes];
    let expected_len = payload.len();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.unwrap();
        let mut stream = conn.accept_stream().await.unwrap();
        let mut total = 0usize;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            total += n;
        }
        assert_eq!(total, expected_len);
        (server, conn)
    });

    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
    let conn = client.connect(proxy.addr, 0x5254_5405).await.unwrap();
    let mut stream = conn.open_stream(1).await.unwrap();
    stream.write_all(&payload).await.unwrap();
    stream.finish().await.unwrap();
    conn.flush().await.unwrap();

    let (_server, _srv_conn) = server_task.await.unwrap();
    client.close().await;
    drop((stream, conn, proxy));
    payload.len()
}

fn bench_rtt_scenarios(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();

    let mut latency = c.benchmark_group("spate_rtt_latency");
    latency.sample_size(10);
    latency.warm_up_time(Duration::from_millis(100));
    latency.measurement_time(Duration::from_secs(1));
    for ms in RTT_CASES_MS {
        latency.bench_with_input(BenchmarkId::from_parameter(format!("{ms}ms")), &ms, |b, &ms| {
            b.iter(|| rt.block_on(rtt_echo_once(Duration::from_millis(ms))))
        });
    }
    latency.finish();

    let mut bulk = c.benchmark_group("spate_rtt_throughput");
    bulk.sample_size(10);
    bulk.warm_up_time(Duration::from_millis(100));
    bulk.measurement_time(Duration::from_secs(1));
    bulk.throughput(Throughput::Bytes(RTT_BULK_BYTES as u64));
    for ms in RTT_CASES_MS {
        bulk.bench_with_input(BenchmarkId::from_parameter(format!("{ms}ms")), &ms, |b, &ms| {
            b.iter(|| rt.block_on(rtt_bulk_once(Duration::from_millis(ms))))
        });
    }
    bulk.finish();

    let mut internet_bulk = c.benchmark_group("spate_rtt_internet_mtu_throughput");
    internet_bulk.sample_size(10);
    internet_bulk.warm_up_time(Duration::from_millis(200));
    internet_bulk.measurement_time(Duration::from_secs(3));
    internet_bulk.throughput(Throughput::Bytes(RTT_INTERNET_MTU_BULK_BYTES as u64));
    for ms in RTT_INTERNET_MTU_CASES_MS {
        internet_bulk.bench_with_input(
            BenchmarkId::from_parameter(format!("{ms}ms")),
            &ms,
            |b, &ms| {
                b.iter(|| {
                    rt.block_on(rtt_internet_mtu_bulk_once(
                        Duration::from_millis(ms),
                        RTT_INTERNET_MTU_BULK_BYTES,
                    ))
                })
            },
        );
    }
    internet_bulk.finish();

    let mut large_bulk = c.benchmark_group("spate_rtt_large_throughput");
    large_bulk.sample_size(10);
    large_bulk.warm_up_time(Duration::from_millis(200));
    large_bulk.measurement_time(Duration::from_secs(3));
    large_bulk.throughput(Throughput::Bytes(RTT_LARGE_INTERNET_MTU_BYTES as u64));
    for ms in RTT_CASES_MS {
        large_bulk.bench_with_input(
            BenchmarkId::from_parameter(format!("{ms}ms")),
            &ms,
            |b, &ms| {
                b.iter(|| {
                    rt.block_on(rtt_internet_mtu_bulk_once(
                        Duration::from_millis(ms),
                        RTT_LARGE_INTERNET_MTU_BYTES,
                    ))
                })
            },
        );
    }
    large_bulk.finish();
}

criterion_group!(benches, bench_single_stream_50mb, bench_loss_scenarios, bench_rtt_scenarios);
criterion_main!(benches);
