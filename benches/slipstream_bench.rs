use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use slipstream::{Endpoint, EndpointConfig, OutboundFilter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TRANSFER_BYTES: usize = 50 * 1024 * 1024; // 50 MB
const LOSS_TRANSFER_BYTES: usize = 10 * 1024 * 1024; // 10 MB
const EXTREME_LOSS_TRANSFER_BYTES: usize = 1024 * 1024; // 1 MB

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
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg)
        .await
        .unwrap();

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
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    let payload = Arc::new(vec![0xABu8; TRANSFER_BYTES]);

    let mut group = c.benchmark_group("slipstream_throughput");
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

fn run_loss_group(
    c: &mut Criterion,
    group_name: &str,
    transfer_bytes: usize,
    scenarios: &[(&str, f64)],
) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    let payload = Arc::new(vec![0xCDu8; transfer_bytes]);
    let iter_counter = AtomicU64::new(1);

    let mut group = c.benchmark_group(group_name);
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(5));
    group.throughput(Throughput::Bytes(transfer_bytes as u64));

    for &(label, loss_rate) in scenarios {
        group.bench_with_input(
            BenchmarkId::from_parameter(label),
            &loss_rate,
            |b, &rate| {
                b.iter(|| {
                    let seed = iter_counter
                        .fetch_add(1, Ordering::Relaxed)
                        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                        | 1;
                    let data = payload.clone();
                    rt.block_on(transfer_stream(data, rate, seed))
                });
            },
        );
    }

    group.finish();
}

fn bench_loss_scenarios(c: &mut Criterion) {
    let scenarios = [
        ("0.1pct", 0.001),
        ("1pct", 0.01),
        ("5pct", 0.05),
        ("10pct", 0.10),
    ];
    run_loss_group(
        c,
        "slipstream_loss_throughput",
        LOSS_TRANSFER_BYTES,
        &scenarios,
    );
}

fn bench_extreme_loss_scenarios(c: &mut Criterion) {
    let scenarios = [("30pct", 0.30), ("50pct", 0.50), ("70pct", 0.70)];
    run_loss_group(
        c,
        "slipstream_extreme_loss_throughput",
        EXTREME_LOSS_TRANSFER_BYTES,
        &scenarios,
    );
}

criterion_group!(
    benches,
    bench_single_stream_50mb,
    bench_loss_scenarios,
    bench_extreme_loss_scenarios
);
criterion_main!(benches);
