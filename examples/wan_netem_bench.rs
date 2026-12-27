use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use spate_udp::{Connection, ConnectionStats, Endpoint, EndpointConfig, FecMode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DEFAULT_CHUNK_BYTES: usize = 64 * 1024;
const DEFAULT_TIMEOUT_SECS: u64 = 90;
const DEFAULT_SEED: u64 = 0x5A17_C0DE_2026_0001;
const SAMPLE_INTERVAL: Duration = Duration::from_millis(25);
const STD_MTU_CHUNK: f64 = 1337.0;

struct ServerArgs {
    bind: String,
    conns: usize,
    timeout: Duration,
    global_buffer_mb: Option<usize>,
}

struct ClientArgs {
    connect: SocketAddr,
    bytes: u64,
    duration: Option<Duration>,
    chunk_bytes: usize,
    seed: u64,
    conns: usize,
    timeout: Duration,
    global_buffer_mb: Option<usize>,
}

struct PeakSampler {
    stop: Arc<AtomicBool>,
    peak_send_buf: Arc<AtomicUsize>,
    peak_recv_buf: Arc<AtomicUsize>,
    peak_cwnd: Arc<AtomicUsize>,
    peak_inflight: Arc<AtomicUsize>,
    handle: tokio::task::JoinHandle<()>,
}

struct PeakSnapshot {
    peak_send_buffered_bytes: usize,
    peak_recv_buffered_bytes: usize,
    peak_cwnd_bytes: usize,
    peak_inflight_bytes: usize,
}

#[derive(Default)]
struct ProcMem {
    vm_hwm_kib: u64,
    vm_rss_kib: u64,
}

impl PeakSampler {
    fn start(conn: Connection) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let peak_send_buf = Arc::new(AtomicUsize::new(0));
        let peak_recv_buf = Arc::new(AtomicUsize::new(0));
        let peak_cwnd = Arc::new(AtomicUsize::new(0));
        let peak_inflight = Arc::new(AtomicUsize::new(0));
        let s = Arc::clone(&stop);
        let ps = Arc::clone(&peak_send_buf);
        let pr = Arc::clone(&peak_recv_buf);
        let pc = Arc::clone(&peak_cwnd);
        let pi = Arc::clone(&peak_inflight);

        let handle = tokio::spawn(async move {
            while !s.load(Ordering::Relaxed) {
                let st = conn.stats();
                ps.fetch_max(st.send_buffered_bytes, Ordering::Relaxed);
                pr.fetch_max(st.recv_buffered_bytes, Ordering::Relaxed);
                pc.fetch_max(st.cwnd_bytes, Ordering::Relaxed);
                pi.fetch_max(st.inflight_bytes, Ordering::Relaxed);
                tokio::time::sleep(SAMPLE_INTERVAL).await;
            }
        });

        Self { stop, peak_send_buf, peak_recv_buf, peak_cwnd, peak_inflight, handle }
    }

    async fn finish(self) -> PeakSnapshot {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.handle.await;
        PeakSnapshot {
            peak_send_buffered_bytes: self.peak_send_buf.load(Ordering::Relaxed),
            peak_recv_buffered_bytes: self.peak_recv_buf.load(Ordering::Relaxed),
            peak_cwnd_bytes: self.peak_cwnd.load(Ordering::Relaxed),
            peak_inflight_bytes: self.peak_inflight.load(Ordering::Relaxed),
        }
    }
}

fn read_proc_mem() -> ProcMem {
    #[cfg(target_os = "linux")]
    {
        let mut mem = ProcMem::default();
        if let Ok(content) = std::fs::read_to_string("/proc/self/status") {
            for line in content.lines() {
                if let Some(rest) = line.strip_prefix("VmHWM:") {
                    mem.vm_hwm_kib = parse_kib_field(rest);
                } else if let Some(rest) = line.strip_prefix("VmRSS:") {
                    mem.vm_rss_kib = parse_kib_field(rest);
                }
            }
        }
        mem
    }
    #[cfg(not(target_os = "linux"))]
    {
        ProcMem::default()
    }
}

#[cfg(target_os = "linux")]
fn parse_kib_field(field: &str) -> u64 {
    field.split_whitespace().next().and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
}

fn fill_xorshift(state: &mut u64, buf: &mut [u8]) {
    let mut x = *state;
    let (chunks, rem) = buf.as_chunks_mut::<8>();
    for chunk in chunks {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let out = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
        *chunk = out.to_le_bytes();
    }
    if !rem.is_empty() {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let out = x.wrapping_mul(0x2545_F491_4F6C_DD1D).to_le_bytes();
        rem.copy_from_slice(&out[..rem.len()]);
    }
    *state = x;
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn default_bench_config(global_buffer_mb: Option<usize>) -> EndpointConfig {
    let fec_mode = match std::env::var("SPATE_FEC_MODE").ok().as_deref() {
        Some("adaptive") => FecMode::adaptive_default(),
        Some("adaptive-k4") => FecMode::Adaptive { loss_threshold_pct: 10, group_size: 4 },
        Some("adaptive-k6") => FecMode::Adaptive { loss_threshold_pct: 10, group_size: 6 },
        Some("adaptive-k10") => FecMode::Adaptive { loss_threshold_pct: 10, group_size: 10 },
        Some("tail") => FecMode::TailOnly { loss_threshold_pct: 10 },
        _ => FecMode::Off,
    };
    let mut cfg = EndpointConfig { log_migrations: false, fec_mode, ..EndpointConfig::default() };
    if let Some(mb) = global_buffer_mb {
        cfg.global_buffer_bytes = mb.max(1).saturating_mul(1024 * 1024);
    }
    cfg
}

fn print_server_json(app_bytes: u64, digest: &[u8], stats: &ConnectionStats, peaks: &PeakSnapshot) {
    let mem = read_proc_mem();
    println!(
        "SERVER_JSON {{\"app_bytes\":{},\"sha256\":\"{}\",\"packets_sent\":{},\"packets_recv\":{},\"wire_bytes_sent\":{},\"wire_bytes_recv\":{},\"retransmissions\":{},\"spurious_retransmissions\":{},\"fec_parity_sent\":{},\"fec_recovered\":{},\"final_cwnd_bytes\":{},\"srtt_ms\":{:.3},\"min_rtt_ms\":{:.3},\"pmtu_chunk_size\":{},\"send_buffered_bytes\":{},\"recv_buffered_bytes\":{},\"peak_recv_buffered_bytes\":{},\"peak_cwnd_bytes\":{},\"peak_inflight_bytes\":{},\"vm_hwm_kib\":{},\"vm_rss_kib\":{}}}",
        app_bytes,
        hex_encode(digest),
        stats.packets_sent,
        stats.packets_received,
        stats.bytes_sent,
        stats.bytes_received,
        stats.packets_retransmitted,
        stats.spurious_retransmissions,
        stats.fec_parity_sent,
        stats.fec_recovered,
        stats.cwnd_bytes,
        stats.srtt_us as f64 / 1000.0,
        stats.min_rtt_us as f64 / 1000.0,
        stats.pmtu_chunk_size,
        stats.send_buffered_bytes,
        stats.recv_buffered_bytes,
        peaks.peak_recv_buffered_bytes,
        peaks.peak_cwnd_bytes,
        peaks.peak_inflight_bytes,
        mem.vm_hwm_kib,
        mem.vm_rss_kib,
    );
    let _ = std::io::stdout().flush();
}

fn print_client_json(
    app_bytes: u64,
    elapsed: Duration,
    digest: &[u8],
    stats: &ConnectionStats,
    peaks: &PeakSnapshot,
) {
    let mem = read_proc_mem();
    let secs = elapsed.as_secs_f64().max(1e-9);
    let goodput_mib_s = (app_bytes as f64 / 1_048_576.0) / secs;
    let goodput_mbps = (app_bytes as f64 * 8.0 / 1_000_000.0) / secs;
    let retx_rate = if stats.packets_sent > 0 {
        stats.packets_retransmitted as f64 / stats.packets_sent as f64
    } else {
        0.0
    };
    let wire_overhead_ratio =
        if app_bytes > 0 { stats.bytes_sent as f64 / app_bytes as f64 } else { 0.0 };
    let est_data_pkts = (app_bytes as f64 / STD_MTU_CHUNK).ceil().max(1.0);
    let pkt_amplification = stats.packets_sent as f64 / est_data_pkts;

    println!(
        "CLIENT_JSON {{\"app_bytes\":{},\"elapsed_ms\":{:.3},\"goodput_mib_s\":{:.4},\"goodput_mbps\":{:.4},\"sha256\":\"{}\",\"sha256_verified\":true,\"packets_sent\":{},\"packets_recv\":{},\"wire_bytes_sent\":{},\"wire_bytes_recv\":{},\"retransmissions\":{},\"spurious_retransmissions\":{},\"retransmission_rate\":{:.6},\"fec_parity_sent\":{},\"fec_recovered\":{},\"wire_overhead_ratio\":{:.6},\"pkt_amplification\":{:.4},\"final_cwnd_bytes\":{},\"peak_cwnd_bytes\":{},\"peak_inflight_bytes\":{},\"srtt_ms\":{:.3},\"min_rtt_ms\":{:.3},\"pmtu_chunk_size\":{},\"send_buffered_bytes\":{},\"recv_buffered_bytes\":{},\"peak_send_buffered_bytes\":{},\"vm_hwm_kib\":{},\"vm_rss_kib\":{}}}",
        app_bytes,
        secs * 1000.0,
        goodput_mib_s,
        goodput_mbps,
        hex_encode(digest),
        stats.packets_sent,
        stats.packets_received,
        stats.bytes_sent,
        stats.bytes_received,
        stats.packets_retransmitted,
        stats.spurious_retransmissions,
        retx_rate,
        stats.fec_parity_sent,
        stats.fec_recovered,
        wire_overhead_ratio,
        pkt_amplification,
        stats.cwnd_bytes,
        peaks.peak_cwnd_bytes,
        peaks.peak_inflight_bytes,
        stats.srtt_us as f64 / 1000.0,
        stats.min_rtt_us as f64 / 1000.0,
        stats.pmtu_chunk_size,
        stats.send_buffered_bytes,
        stats.recv_buffered_bytes,
        peaks.peak_send_buffered_bytes,
        mem.vm_hwm_kib,
        mem.vm_rss_kib,
    );
    let _ = std::io::stdout().flush();
}

async fn handle_server_conn(
    conn: Connection,
) -> Result<(u64, [u8; 32], ConnectionStats, PeakSnapshot), Box<dyn std::error::Error + Send + Sync>>
{
    let mut stream = conn.accept_stream().await.ok_or("accept_stream returned None")?;
    let sampler = PeakSampler::start(conn.clone());

    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; DEFAULT_CHUNK_BYTES];
    let mut total: u64 = 0;
    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    let digest: [u8; 32] = hasher.finalize().into();
    let stats = conn.stats();
    let peaks = sampler.finish().await;

    stream.write_all(&digest).await?;
    stream.finish().await?;
    let _ = tokio::time::timeout(Duration::from_secs(15), conn.closed()).await;
    Ok((total, digest, stats, peaks))
}

async fn run_server(args: ServerArgs) -> Result<(), Box<dyn std::error::Error>> {
    let server =
        Endpoint::bind_with_config(args.bind.as_str(), default_bench_config(args.global_buffer_mb))
            .await?;
    let local = server.local_addr()?;
    println!("READY {local}");
    std::io::stdout().flush()?;

    let res = tokio::time::timeout(args.timeout, async {
        if args.conns <= 1 {
            let conn = server.accept().await.ok_or("server accept returned None")?;
            let mut stream = conn.accept_stream().await.ok_or("accept_stream returned None")?;
            let sampler = PeakSampler::start(conn.clone());

            let mut hasher = Sha256::new();
            let mut buf = vec![0u8; DEFAULT_CHUNK_BYTES];
            let mut total: u64 = 0;
            loop {
                let n = stream.read(&mut buf).await?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                total += n as u64;
            }
            let digest = hasher.finalize();
            let stats = conn.stats();
            let peaks = sampler.finish().await;

            stream.write_all(&digest).await?;
            stream.finish().await?;
            print_server_json(total, &digest, &stats, &peaks);

            // Wait for the client to verify the digest and close the connection. Under 20%
            // bidirectional loss, flushing the 32B digest + final ACKs can take several RTTs,
            // so wait on conn.closed() (bounded by a generous timeout) instead of closing early.
            let _ = tokio::time::timeout(Duration::from_secs(15), conn.closed()).await;
            return Ok::<(), Box<dyn std::error::Error>>(());
        }

        let mut handles = Vec::with_capacity(args.conns);
        for _ in 0..args.conns {
            let conn = server.accept().await.ok_or("server accept returned None")?;
            handles.push(tokio::spawn(handle_server_conn(conn)));
        }
        let mut total_bytes = 0u64;
        let mut agg_stats = ConnectionStats::default();
        let mut agg_peaks = PeakSnapshot {
            peak_send_buffered_bytes: 0,
            peak_recv_buffered_bytes: 0,
            peak_cwnd_bytes: 0,
            peak_inflight_bytes: 0,
        };
        let mut last_digest = [0u8; 32];
        for h in handles {
            let (bytes, digest, st, pk) =
                h.await.map_err(|e| format!("join error: {e}"))?.map_err(|e| e.to_string())?;
            total_bytes += bytes;
            last_digest = digest;
            agg_stats.packets_sent += st.packets_sent;
            agg_stats.packets_received += st.packets_received;
            agg_stats.bytes_sent += st.bytes_sent;
            agg_stats.bytes_received += st.bytes_received;
            agg_stats.packets_retransmitted += st.packets_retransmitted;
            agg_stats.spurious_retransmissions += st.spurious_retransmissions;
            agg_stats.fec_parity_sent += st.fec_parity_sent;
            agg_stats.fec_recovered += st.fec_recovered;
            agg_stats.cwnd_bytes += st.cwnd_bytes;
            agg_stats.srtt_us = agg_stats.srtt_us.max(st.srtt_us);
            agg_stats.min_rtt_us = agg_stats.min_rtt_us.max(st.min_rtt_us);
            agg_stats.pmtu_chunk_size = st.pmtu_chunk_size;
            agg_peaks.peak_recv_buffered_bytes += pk.peak_recv_buffered_bytes;
            agg_peaks.peak_cwnd_bytes += pk.peak_cwnd_bytes;
            agg_peaks.peak_inflight_bytes += pk.peak_inflight_bytes;
        }
        print_server_json(total_bytes, &last_digest, &agg_stats, &agg_peaks);
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await;

    server.close().await;
    match res {
        Ok(inner) => inner,
        Err(_) => Err(format!("server timed out after {}s", args.timeout.as_secs()).into()),
    }
}

async fn send_payload(
    stream: &mut spate_udp::Stream,
    args: &ClientArgs,
    hasher: &mut Sha256,
) -> std::io::Result<u64> {
    let mut state = args.seed.max(1);
    let mut buf = vec![0u8; args.chunk_bytes.max(1)];
    let mut sent: u64 = 0;

    if let Some(dur) = args.duration {
        let deadline = Instant::now() + dur;
        loop {
            fill_xorshift(&mut state, &mut buf);
            hasher.update(&buf);
            stream.write_all(&buf).await?;
            sent += buf.len() as u64;
            if Instant::now() >= deadline {
                break;
            }
        }
    } else {
        let mut remaining = args.bytes;
        while remaining > 0 {
            let to_send = (remaining as usize).min(buf.len());
            fill_xorshift(&mut state, &mut buf[..to_send]);
            hasher.update(&buf[..to_send]);
            stream.write_all(&buf[..to_send]).await?;
            remaining -= to_send as u64;
            sent += to_send as u64;
        }
    }
    Ok(sent)
}

async fn run_client(args: ClientArgs) -> Result<(), Box<dyn std::error::Error>> {
    let bind_addr = if args.connect.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
    let client = Arc::new(
        Endpoint::bind_with_config(bind_addr, default_bench_config(args.global_buffer_mb)).await?,
    );

    let res = tokio::time::timeout(args.timeout, async {
        if args.conns <= 1 {
            let conn = client.connect(args.connect, 0xB00C_0001).await?;
            let mut stream = conn.open_stream(1).await?;
            let sampler = PeakSampler::start(conn.clone());

            let mut hasher = Sha256::new();
            let start = Instant::now();
            let sent_bytes = send_payload(&mut stream, &args, &mut hasher).await?;
            stream.finish().await?;
            conn.flush().await?;
            let elapsed = start.elapsed();

            let stats = conn.stats();
            let peaks = sampler.finish().await;
            let expected_digest = hasher.finalize();

            let mut remote_digest = [0u8; 32];
            stream.read_exact(&mut remote_digest).await?;
            if remote_digest != expected_digest.as_slice() {
                return Err(format!(
                    "SHA-256 mismatch: expected {}, got {}",
                    hex_encode(&expected_digest),
                    hex_encode(&remote_digest),
                )
                .into());
            }

            print_client_json(sent_bytes, elapsed, &expected_digest, &stats, &peaks);
            let _ = conn.close(0, b"done".as_slice()).await;
            return Ok::<(), Box<dyn std::error::Error>>(());
        }

        let start = Instant::now();
        let mut handles = Vec::with_capacity(args.conns);
        for idx in 0..args.conns {
            let cli = Arc::clone(&client);
            let connect = args.connect;
            let bytes = args.bytes;
            let duration = args.duration;
            let chunk_bytes = args.chunk_bytes;
            let seed = args.seed.wrapping_add(idx as u64);
            let timeout = args.timeout;
            handles.push(tokio::spawn(async move {
                let conn = cli.connect(connect, 0xB00C_0001 + idx as u64).await?;
                let mut stream = conn.open_stream(1).await?;
                let sampler = PeakSampler::start(conn.clone());
                let mut hasher = Sha256::new();
                let sub_args = ClientArgs {
                    connect,
                    bytes,
                    duration,
                    chunk_bytes,
                    seed,
                    conns: 1,
                    timeout,
                    global_buffer_mb: None,
                };
                let sent_bytes = send_payload(&mut stream, &sub_args, &mut hasher).await?;
                stream.finish().await?;
                conn.flush().await?;
                let stats = conn.stats();
                let peaks = sampler.finish().await;
                let expected_digest: [u8; 32] = hasher.finalize().into();
                let mut remote_digest = [0u8; 32];
                stream.read_exact(&mut remote_digest).await?;
                if remote_digest != expected_digest {
                    return Err::<_, Box<dyn std::error::Error + Send + Sync>>(
                        format!("SHA-256 mismatch on conn {idx}").into(),
                    );
                }
                let _ = conn.close(0, b"done".as_slice()).await;
                Ok((sent_bytes, expected_digest, stats, peaks))
            }));
        }
        let mut total_sent = 0u64;
        let mut agg_stats = ConnectionStats::default();
        let mut agg_peaks = PeakSnapshot {
            peak_send_buffered_bytes: 0,
            peak_recv_buffered_bytes: 0,
            peak_cwnd_bytes: 0,
            peak_inflight_bytes: 0,
        };
        let mut last_digest = [0u8; 32];
        for h in handles {
            let (sent_bytes, digest, st, pk) =
                h.await.map_err(|e| format!("join error: {e}"))?.map_err(|e| e.to_string())?;
            total_sent += sent_bytes;
            last_digest = digest;
            agg_stats.packets_sent += st.packets_sent;
            agg_stats.packets_received += st.packets_received;
            agg_stats.bytes_sent += st.bytes_sent;
            agg_stats.bytes_received += st.bytes_received;
            agg_stats.packets_retransmitted += st.packets_retransmitted;
            agg_stats.spurious_retransmissions += st.spurious_retransmissions;
            agg_stats.fec_parity_sent += st.fec_parity_sent;
            agg_stats.fec_recovered += st.fec_recovered;
            agg_stats.cwnd_bytes += st.cwnd_bytes;
            agg_stats.srtt_us = agg_stats.srtt_us.max(st.srtt_us);
            agg_stats.min_rtt_us = agg_stats.min_rtt_us.max(st.min_rtt_us);
            agg_stats.pmtu_chunk_size = st.pmtu_chunk_size;
            agg_peaks.peak_send_buffered_bytes += pk.peak_send_buffered_bytes;
            agg_peaks.peak_cwnd_bytes += pk.peak_cwnd_bytes;
            agg_peaks.peak_inflight_bytes += pk.peak_inflight_bytes;
        }
        let elapsed = start.elapsed();
        print_client_json(total_sent, elapsed, &last_digest, &agg_stats, &agg_peaks);
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await;

    client.close().await;
    match res {
        Ok(inner) => inner,
        Err(_) => Err(format!("client timed out after {}s", args.timeout.as_secs()).into()),
    }
}

fn parse_server_args(args: &[String]) -> Result<ServerArgs, String> {
    let mut bind = String::from("0.0.0.0:9000");
    let mut conns = 1usize;
    let mut timeout_secs = DEFAULT_TIMEOUT_SECS;
    let mut global_buffer_mb = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--bind" if i + 1 < args.len() => {
                bind = args[i + 1].clone();
                i += 2;
            },
            "--conns" if i + 1 < args.len() => {
                conns = args[i + 1].parse().map_err(|_| "invalid --conns")?;
                i += 2;
            },
            "--timeout-secs" if i + 1 < args.len() => {
                timeout_secs = args[i + 1].parse().map_err(|_| "invalid --timeout-secs")?;
                i += 2;
            },
            "--global-buffer-mb" if i + 1 < args.len() => {
                global_buffer_mb =
                    Some(args[i + 1].parse().map_err(|_| "invalid --global-buffer-mb")?);
                i += 2;
            },
            other => return Err(format!("unknown server arg: {other}")),
        }
    }
    Ok(ServerArgs {
        bind,
        conns: conns.max(1),
        timeout: Duration::from_secs(timeout_secs),
        global_buffer_mb,
    })
}

fn parse_client_args(args: &[String]) -> Result<ClientArgs, String> {
    let mut connect: Option<SocketAddr> = None;
    let mut bytes: u64 = 4 * 1024 * 1024;
    let mut duration: Option<Duration> = None;
    let mut chunk_bytes = DEFAULT_CHUNK_BYTES;
    let mut seed = DEFAULT_SEED;
    let mut conns = 1usize;
    let mut timeout_secs = DEFAULT_TIMEOUT_SECS;
    let mut global_buffer_mb = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--connect" if i + 1 < args.len() => {
                connect = Some(args[i + 1].parse().map_err(|_| "invalid --connect")?);
                i += 2;
            },
            "--bytes" if i + 1 < args.len() => {
                bytes = args[i + 1].parse().map_err(|_| "invalid --bytes")?;
                i += 2;
            },
            "--duration-secs" if i + 1 < args.len() => {
                let secs: f64 = args[i + 1].parse().map_err(|_| "invalid --duration-secs")?;
                if secs <= 0.0 || !secs.is_finite() {
                    return Err("--duration-secs must be positive".into());
                }
                duration = Some(Duration::from_secs_f64(secs));
                i += 2;
            },
            "--chunk-bytes" if i + 1 < args.len() => {
                chunk_bytes = args[i + 1].parse().map_err(|_| "invalid --chunk-bytes")?;
                i += 2;
            },
            "--seed" if i + 1 < args.len() => {
                seed = args[i + 1].parse().map_err(|_| "invalid --seed")?;
                i += 2;
            },
            "--conns" if i + 1 < args.len() => {
                conns = args[i + 1].parse().map_err(|_| "invalid --conns")?;
                i += 2;
            },
            "--timeout-secs" if i + 1 < args.len() => {
                timeout_secs = args[i + 1].parse().map_err(|_| "invalid --timeout-secs")?;
                i += 2;
            },
            "--global-buffer-mb" if i + 1 < args.len() => {
                global_buffer_mb =
                    Some(args[i + 1].parse().map_err(|_| "invalid --global-buffer-mb")?);
                i += 2;
            },
            other => return Err(format!("unknown client arg: {other}")),
        }
    }
    let connect = connect.ok_or("missing --connect <IP:PORT>")?;
    Ok(ClientArgs {
        connect,
        bytes,
        duration,
        chunk_bytes,
        seed,
        conns: conns.max(1),
        timeout: Duration::from_secs(timeout_secs),
        global_buffer_mb,
    })
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let role = args.get(1).map(String::as_str).unwrap_or("");
    let result = match role {
        "server" => match parse_server_args(&args[2..]) {
            Ok(cfg) => run_server(cfg).await,
            Err(e) => Err(e.into()),
        },
        "client" => match parse_client_args(&args[2..]) {
            Ok(cfg) => run_client(cfg).await,
            Err(e) => Err(e.into()),
        },
        _ => {
            Err("usage: wan_netem_bench <server --bind ADDR | client --connect ADDR (--bytes N | --duration-secs S)>"
                .into())
        },
    };
    if let Err(err) = result {
        eprintln!("wan_netem_bench error: {err}");
        std::process::exit(1);
    }
}
