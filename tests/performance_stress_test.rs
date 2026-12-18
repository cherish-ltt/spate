//! 限时阶梯压力测试（`#[ignore]`，需显式运行）：
//! `cargo test --test performance_stress_test -- --ignored --nocapture`
//!
//! 预算：预热 10s + 基准 20s + 阶梯 4×15s（并发 4/16/64/128）+ 恢复 10s = 100s；
//! 整个测试由 120s 硬超时强制终止。全程仅使用本地回环地址，无外部依赖。

mod common;

use std::time::{Duration, Instant};

use spate_udp::{EndpointConfig, Stream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

const WARMUP: Duration = Duration::from_secs(10);
const BASELINE: Duration = Duration::from_secs(20);
const LADDER_CONCURRENCY: [usize; 4] = [4, 16, 64, 128];
const STEP: Duration = Duration::from_secs(15);
const RECOVERY: Duration = Duration::from_secs(10);
const HARD_LIMIT: Duration = Duration::from_secs(120);

const STREAMS: usize = 128;
const REQ_LEN: usize = 64;
const SAMPLE_EVERY: u64 = 16;
const OP_TIMEOUT: Duration = Duration::from_secs(5);

struct WorkerOutcome {
    ops: u64,
    errors: u64,
    samples_us: Vec<u32>,
}

struct StageResult {
    name: String,
    concurrency: usize,
    elapsed: Duration,
    ops: u64,
    errors: u64,
    samples_us: Vec<u32>,
    rss_start_kb: Option<u64>,
    rss_end_kb: Option<u64>,
    cpu_start_s: Option<f64>,
    cpu_end_s: Option<f64>,
}

impl StageResult {
    fn report(&self) {
        let elapsed_s = self.elapsed.as_secs_f64().max(f64::EPSILON);
        let ops_per_sec = self.ops as f64 / elapsed_s;
        let mib_per_sec = ops_per_sec * (REQ_LEN * 2) as f64 / 1_048_576.0;
        let total = self.ops + self.errors;
        let success_pct = if total == 0 { 0.0 } else { self.ops as f64 * 100.0 / total as f64 };
        let p50 = percentile(&self.samples_us, 0.50);
        let p95 = percentile(&self.samples_us, 0.95);
        let p99 = percentile(&self.samples_us, 0.99);
        let max = self.samples_us.last().copied().unwrap_or(0);
        let rss = match (self.rss_start_kb, self.rss_end_kb) {
            (Some(a), Some(b)) => format!("{a}..{b} KiB"),
            _ => "n/a".to_string(),
        };
        let cpu = match (self.cpu_start_s, self.cpu_end_s) {
            (Some(a), Some(b)) => {
                format!("{:.2}s ({:.0}% of wall)", b - a, (b - a) / elapsed_s * 100.0)
            },
            _ => "n/a".to_string(),
        };
        println!(
            "[{}] concurrency={} elapsed={:.2}s ops={} errors={} success={:.2}% ops/s={:.0} \
             payload={:.2} MiB/s (双向合计) latency_us: p50={} p95={} p99={} max={} \
             samples={} rss={} cpu={}",
            self.name,
            self.concurrency,
            self.elapsed.as_secs_f64(),
            self.ops,
            self.errors,
            success_pct,
            ops_per_sec,
            mib_per_sec,
            p50,
            p95,
            p99,
            max,
            self.samples_us.len(),
            rss,
            cpu
        );
    }
}

fn percentile(sorted: &[u32], p: f64) -> u32 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((sorted.len() as f64) * p).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

fn process_metrics() -> Option<(u64, f64)> {
    let pid = std::process::id().to_string();
    let output =
        std::process::Command::new("ps").args(["-o", "rss=,time=", "-p", &pid]).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let mut fields = text.split_whitespace();
    let rss_kb = fields.next()?.parse::<u64>().ok()?;
    let cpu_time = fields.next()?;
    let mut cpu_secs = 0.0_f64;
    for part in cpu_time.split(':') {
        cpu_secs = cpu_secs * 60.0 + part.parse::<f64>().ok()?;
    }
    Some((rss_kb, cpu_secs))
}

async fn echo_worker(
    mut stream: Stream,
    deadline: Instant,
    worker_id: u64,
) -> (Stream, WorkerOutcome) {
    let mut buf = [0u8; REQ_LEN];
    let mut payload = [0u8; REQ_LEN];
    let mut ops = 0u64;
    let mut errors = 0u64;
    let mut samples_us = Vec::new();
    let mut seq = 0u64;

    while Instant::now() < deadline {
        for (i, byte) in payload.iter_mut().enumerate() {
            *byte = (worker_id as u32)
                .wrapping_mul(31)
                .wrapping_add((seq as u32).wrapping_mul(17))
                .wrapping_add(i as u32) as u8;
        }
        let started = Instant::now();
        let op = timeout(OP_TIMEOUT, async {
            stream.write_all(&payload).await?;
            stream.read_exact(&mut buf).await
        })
        .await;
        let latency_us = started.elapsed().as_micros().min(u32::MAX as u128) as u32;
        match op {
            Ok(Ok(_)) if buf == payload => {
                ops += 1;
                if seq.is_multiple_of(SAMPLE_EVERY) {
                    samples_us.push(latency_us);
                }
            },
            Ok(Ok(_)) | Ok(Err(_)) | Err(_) => {
                errors += 1;
                break;
            },
        }
        seq += 1;
    }
    (stream, WorkerOutcome { ops, errors, samples_us })
}

async fn run_stage(
    name: String,
    pool: &mut Vec<Stream>,
    concurrency: usize,
    duration: Duration,
) -> StageResult {
    let metrics_start = process_metrics();
    let start = Instant::now();
    let deadline = start + duration;

    let active: Vec<Stream> = pool.drain(..concurrency).collect();
    let mut tasks = Vec::with_capacity(concurrency);
    for (index, stream) in active.into_iter().enumerate() {
        tasks.push(tokio::spawn(echo_worker(stream, deadline, index as u64 + 1)));
    }

    let mut ops = 0u64;
    let mut errors = 0u64;
    let mut samples_us = Vec::new();
    for task in tasks {
        let (stream, outcome) = task.await.expect("stress worker panicked");
        pool.push(stream);
        ops += outcome.ops;
        errors += outcome.errors;
        samples_us.extend(outcome.samples_us);
    }
    let elapsed = start.elapsed();
    let metrics_end = process_metrics();
    samples_us.sort_unstable();

    StageResult {
        name,
        concurrency,
        elapsed,
        ops,
        errors,
        samples_us,
        rss_start_kb: metrics_start.map(|m| m.0),
        rss_end_kb: metrics_end.map(|m| m.0),
        cpu_start_s: metrics_start.map(|m| m.1),
        cpu_end_s: metrics_end.map(|m| m.1),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "限时压测，需显式运行：cargo test --test performance_stress_test -- --ignored --nocapture"]
async fn limited_ladder_stress_echo() {
    let test_start = Instant::now();
    let run = async {
        println!(
            "stress environment: os={} arch={} logical_cpus={} profile=dev",
            std::env::consts::OS,
            std::env::consts::ARCH,
            std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        );

        let cfg = EndpointConfig {
            idle_timeout: None,
            log_migrations: false,
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0x57E55).await.expect("stress client connect");

        let setup_start = Instant::now();
        let init = [0x5Au8; REQ_LEN];
        let mut streams = Vec::with_capacity(STREAMS);
        for id in 1..=STREAMS as u64 {
            let mut stream = conn.open_stream(id).await.expect("open stress stream");
            stream.write_all(&init).await.expect("write init payload");
            streams.push(stream);
        }
        conn.flush().await.expect("flush init payloads");

        let srv_conn = server.accept().await.expect("server accept stress connection");
        let mut echo_tasks = Vec::with_capacity(STREAMS);
        for _ in 0..STREAMS {
            let mut stream = srv_conn.accept_stream().await.expect("server accept stress stream");
            echo_tasks.push(tokio::spawn(async move {
                let mut buf = [0u8; REQ_LEN];
                loop {
                    if stream.read_exact(&mut buf).await.is_err() {
                        break;
                    }
                    if stream.write_all(&buf).await.is_err() {
                        break;
                    }
                }
            }));
        }
        for stream in &mut streams {
            let mut buf = [0u8; REQ_LEN];
            stream.read_exact(&mut buf).await.expect("read init echo");
            assert_eq!(buf, init, "init echo mismatch");
        }
        println!("setup: {:.2}s ({} echo streams)", setup_start.elapsed().as_secs_f64(), STREAMS);

        let mut results = Vec::new();
        let warmup = run_stage("warmup".to_string(), &mut streams, 1, WARMUP).await;
        warmup.report();
        results.push(warmup);

        let baseline = run_stage("baseline".to_string(), &mut streams, 1, BASELINE).await;
        baseline.report();
        let baseline_ops = baseline.ops;
        results.push(baseline);

        for concurrency in LADDER_CONCURRENCY {
            let stage =
                run_stage(format!("ladder-{concurrency}"), &mut streams, concurrency, STEP).await;
            stage.report();
            results.push(stage);
        }

        let recovery = run_stage("recovery".to_string(), &mut streams, 1, RECOVERY).await;
        recovery.report();
        let recovery_ops = recovery.ops;
        results.push(recovery);

        let total_errors: u64 = results.iter().map(|r| r.errors).sum();
        let total_ops: u64 = results.iter().map(|r| r.ops).sum();
        println!(
            "summary: stages={} total_ops={} total_errors={} measured_phase_seconds={:.2}",
            results.len(),
            total_ops,
            total_errors,
            results.iter().map(|r| r.elapsed.as_secs_f64()).sum::<f64>()
        );

        for task in echo_tasks {
            task.abort();
        }
        let _ = conn.close(0, b"stress complete".as_slice()).await;
        (baseline_ops, recovery_ops, total_errors)
    };

    let (baseline_ops, recovery_ops, total_errors) =
        timeout(HARD_LIMIT, run).await.expect("stress test exceeded the 120s hard limit");

    println!(
        "total_wall_seconds={:.2} (hard limit 120s, phase budget 100s)",
        test_start.elapsed().as_secs_f64()
    );
    assert!(baseline_ops > 0, "baseline produced no completed round trips");
    assert!(recovery_ops > 0, "recovery produced no completed round trips");
    assert_eq!(total_errors, 0, "stress observed {total_errors} echo/timeout errors");
}
