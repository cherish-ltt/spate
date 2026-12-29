use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};
use spate_udp::quic::{
    DEFAULT_ALPN_H3, DEFAULT_ALPN_SPATE, build_client_config_with_roots,
    build_server_config_from_der,
};
use spate_udp::{Connection, ConnectionStats, Endpoint, EndpointConfig, FecMode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Barrier;

const DEFAULT_CHUNK_BYTES: usize = 64 * 1024;
const DEFAULT_TIMEOUT_SECS: u64 = 90;
const DEFAULT_SEED: u64 = 0x5A17_C0DE_2026_0001;
const SAMPLE_INTERVAL: Duration = Duration::from_millis(25);
const FALLBACK_MTU_CHUNK: f64 = 1337.0;
const BASE_CID: u64 = 0xB00C_0001;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MsgMode {
    Cold,
    WarmSame,
    WarmNew,
}

impl MsgMode {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "cold" => Ok(Self::Cold),
            "warm_same" => Ok(Self::WarmSame),
            "warm_new" => Ok(Self::WarmNew),
            other => {
                Err(format!("invalid --msg-mode '{other}' (expected cold|warm_same|warm_new)"))
            },
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Cold => "cold",
            Self::WarmSame => "warm_same",
            Self::WarmNew => "warm_new",
        }
    }
}

struct ServerArgs {
    bind: String,
    conns: usize,
    bytes: u64,
    msg_iters: usize,
    msg_mode: MsgMode,
    timeout: Duration,
    global_buffer_mb: Option<usize>,
    tls_cert_out: Option<PathBuf>,
}

struct ClientArgs {
    connect: SocketAddr,
    bytes: u64,
    duration: Option<Duration>,
    chunk_bytes: usize,
    seed: u64,
    conns: usize,
    msg_iters: usize,
    msg_mode: MsgMode,
    timeout: Duration,
    global_buffer_mb: Option<usize>,
    tls_cert_in: Option<PathBuf>,
}

struct PeakSampler {
    stop: Arc<AtomicBool>,
    peak_send_buf: Arc<AtomicUsize>,
    peak_recv_buf: Arc<AtomicUsize>,
    peak_cwnd: Arc<AtomicUsize>,
    peak_inflight: Arc<AtomicUsize>,
    handle: tokio::task::JoinHandle<()>,
}

#[derive(Default, Clone, Copy)]
struct PeakSnapshot {
    peak_send_buffered_bytes: usize,
    peak_recv_buffered_bytes: usize,
    peak_cwnd_bytes: usize,
    peak_inflight_bytes: usize,
}

#[derive(Default, Clone, Copy)]
struct ProcMem {
    vm_hwm_kib: u64,
    vm_rss_kib: u64,
}

#[derive(Default, Clone, Copy)]
struct CpuStamp {
    user_us: u64,
    sys_us: u64,
}

#[derive(Default, Clone, Copy)]
struct CpuDelta {
    user_ms: f64,
    sys_ms: f64,
    cpu_pct: f64,
    cpu_ms_per_mib: f64,
}

#[derive(Clone, Copy)]
struct LatencyStats {
    msg_iters: usize,
    msg_mode: MsgMode,
    p50_ms: f64,
    p95_ms: f64,
    max_ms: f64,
    min_ms: f64,
    mean_ms: f64,
}

struct ClientReport {
    app_bytes: u64,
    elapsed: Duration,
    digest: [u8; 32],
    stats: ConnectionStats,
    peaks: PeakSnapshot,
    cpu: CpuDelta,
    conns: usize,
    jain_fairness_index: f64,
    min_conn_goodput_mib_s: f64,
    max_conn_goodput_mib_s: f64,
    latency: Option<LatencyStats>,
}

struct ServerReport {
    app_bytes: u64,
    elapsed: Duration,
    digest: [u8; 32],
    stats: ConnectionStats,
    peaks: PeakSnapshot,
    cpu: CpuDelta,
    conns: usize,
}

impl PeakSampler {
    fn start(conns: Vec<Connection>) -> Self {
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
                let mut sum_send = 0usize;
                let mut sum_recv = 0usize;
                let mut sum_cwnd = 0usize;
                let mut sum_inflight = 0usize;
                for c in &conns {
                    let st = c.stats();
                    sum_send = sum_send.saturating_add(st.send_buffered_bytes);
                    sum_recv = sum_recv.saturating_add(st.recv_buffered_bytes);
                    sum_cwnd = sum_cwnd.saturating_add(st.cwnd_bytes);
                    sum_inflight = sum_inflight.saturating_add(st.inflight_bytes);
                }
                ps.fetch_max(sum_send, Ordering::Relaxed);
                pr.fetch_max(sum_recv, Ordering::Relaxed);
                pc.fetch_max(sum_cwnd, Ordering::Relaxed);
                pi.fetch_max(sum_inflight, Ordering::Relaxed);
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

fn read_cpu_stamp() -> CpuStamp {
    #[cfg(unix)]
    {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: `getrusage` initializes `usage` when returning 0.
        let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
        if rc == 0 {
            // SAFETY: `getrusage` succeeded.
            let u = unsafe { usage.assume_init() };
            let user_us =
                (u.ru_utime.tv_sec.max(0) as u64) * 1_000_000 + (u.ru_utime.tv_usec.max(0) as u64);
            let sys_us =
                (u.ru_stime.tv_sec.max(0) as u64) * 1_000_000 + (u.ru_stime.tv_usec.max(0) as u64);
            return CpuStamp { user_us, sys_us };
        }
        CpuStamp::default()
    }
    #[cfg(not(unix))]
    {
        CpuStamp::default()
    }
}

fn compute_cpu_delta(
    start: CpuStamp,
    end: CpuStamp,
    elapsed: Duration,
    app_bytes: u64,
) -> CpuDelta {
    let user_ms = end.user_us.saturating_sub(start.user_us) as f64 / 1000.0;
    let sys_ms = end.sys_us.saturating_sub(start.sys_us) as f64 / 1000.0;
    let total_cpu_ms = user_ms + sys_ms;
    let elapsed_ms = (elapsed.as_secs_f64() * 1000.0).max(1e-6);
    let cpu_pct = total_cpu_ms / elapsed_ms * 100.0;
    let mib = app_bytes as f64 / 1_048_576.0;
    let cpu_ms_per_mib = if mib > 0.0 { total_cpu_ms / mib } else { 0.0 };
    CpuDelta { user_ms, sys_ms, cpu_pct, cpu_ms_per_mib }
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

fn combine_cid_digests(entries: &mut [(u64, u64, [u8; 32])]) -> [u8; 32] {
    // QUIC v1 endpoints choose independent local SCIDs; sort by (bytes, digest) so client and
    // server compute an identical order-independent aggregate digest across concurrent connections.
    entries.sort_by_key(|(_, bytes, digest)| (*bytes, *digest));
    let mut hasher = Sha256::new();
    for (_, bytes, digest) in entries.iter() {
        hasher.update(bytes.to_le_bytes());
        hasher.update(digest);
    }
    hasher.finalize().into()
}

fn accumulate_stats(agg: &mut ConnectionStats, st: &ConnectionStats) {
    agg.packets_sent += st.packets_sent;
    agg.packets_received += st.packets_received;
    agg.bytes_sent += st.bytes_sent;
    agg.bytes_received += st.bytes_received;
    agg.packets_retransmitted += st.packets_retransmitted;
    agg.spurious_retransmissions += st.spurious_retransmissions;
    agg.fec_parity_sent += st.fec_parity_sent;
    agg.fec_recovered += st.fec_recovered;
    agg.cwnd_bytes += st.cwnd_bytes;
    agg.srtt_us = agg.srtt_us.max(st.srtt_us);
    if st.min_rtt_us > 0 {
        agg.min_rtt_us =
            if agg.min_rtt_us == 0 { st.min_rtt_us } else { agg.min_rtt_us.min(st.min_rtt_us) };
    }
    if st.pmtu_chunk_size > 0 {
        agg.pmtu_chunk_size = st.pmtu_chunk_size;
    }
    agg.send_buffered_bytes += st.send_buffered_bytes;
    agg.recv_buffered_bytes += st.recv_buffered_bytes;
}

fn compute_jain_fairness(goodputs: &[f64]) -> (f64, f64, f64) {
    if goodputs.is_empty() {
        return (1.0, 0.0, 0.0);
    }
    let n = goodputs.len() as f64;
    let sum: f64 = goodputs.iter().sum();
    let sum_sq: f64 = goodputs.iter().map(|v| v * v).sum();
    let jfi = if sum_sq > 0.0 { (sum * sum) / (n * sum_sq) } else { 1.0 };
    let min_v = goodputs.iter().copied().fold(f64::INFINITY, f64::min);
    let max_v = goodputs.iter().copied().fold(0.0_f64, f64::max);
    (jfi, min_v, max_v)
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let pos = p.clamp(0.0, 1.0) * (sorted.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    let frac = pos - lo as f64;
    sorted[lo] * (1.0 - frac) + sorted[hi] * frac
}

fn summarize_latencies(mut samples: Vec<f64>, mode: MsgMode) -> LatencyStats {
    samples.sort_by(|a, b| a.total_cmp(b));
    let n = samples.len();
    let mean_ms = if n > 0 { samples.iter().sum::<f64>() / n as f64 } else { 0.0 };
    LatencyStats {
        msg_iters: n,
        msg_mode: mode,
        p50_ms: percentile_sorted(&samples, 0.50),
        p95_ms: percentile_sorted(&samples, 0.95),
        max_ms: samples.last().copied().unwrap_or(0.0),
        min_ms: samples.first().copied().unwrap_or(0.0),
        mean_ms,
    }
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

fn bench_server_config(
    global_buffer_mb: Option<usize>,
    tls_cert_out: Option<&PathBuf>,
) -> Result<EndpointConfig, Box<dyn std::error::Error>> {
    let mut cfg = default_bench_config(global_buffer_mb);
    if let Some(cert_path) = tls_cert_out {
        let certified = rcgen::generate_simple_self_signed(vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
            "::1".to_owned(),
        ])?;
        let cert_der: CertificateDer<'static> = certified.cert.der().clone().into_owned();
        let key_der = certified.key_pair.serialize_der();
        std::fs::write(cert_path, cert_der.as_ref())?;
        let alpn = vec![DEFAULT_ALPN_SPATE.to_vec(), DEFAULT_ALPN_H3.to_vec()];
        cfg.server_tls = Some(build_server_config_from_der(
            vec![cert_der],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der)),
            alpn,
        )?);
    }
    Ok(cfg)
}

fn bench_client_config(
    global_buffer_mb: Option<usize>,
    tls_cert_in: Option<&PathBuf>,
) -> Result<EndpointConfig, Box<dyn std::error::Error>> {
    let mut cfg = default_bench_config(global_buffer_mb);
    if let Some(cert_path) = tls_cert_in {
        let cert_der = CertificateDer::from(std::fs::read(cert_path)?);
        let alpn = vec![DEFAULT_ALPN_SPATE.to_vec(), DEFAULT_ALPN_H3.to_vec()];
        cfg.client_tls =
            Some(build_client_config_with_roots(std::slice::from_ref(&cert_der), alpn)?);
    }
    Ok(cfg)
}

fn print_server_json(rep: &ServerReport) {
    let mem = read_proc_mem();
    let secs = rep.elapsed.as_secs_f64().max(1e-9);
    let tx_kpps = rep.stats.packets_sent as f64 / secs / 1000.0;
    let rx_kpps = rep.stats.packets_received as f64 / secs / 1000.0;
    let bidir_kpps = tx_kpps + rx_kpps;
    println!(
        "SERVER_JSON {{\"app_bytes\":{},\"elapsed_ms\":{:.3},\"conns\":{},\"sha256\":\"{}\",\"packets_sent\":{},\"packets_recv\":{},\"tx_kpps\":{:.3},\"rx_kpps\":{:.3},\"bidir_kpps\":{:.3},\"wire_bytes_sent\":{},\"wire_bytes_recv\":{},\"retransmissions\":{},\"spurious_retransmissions\":{},\"fec_parity_sent\":{},\"fec_recovered\":{},\"final_cwnd_bytes\":{},\"srtt_ms\":{:.3},\"min_rtt_ms\":{:.3},\"pmtu_chunk_size\":{},\"send_buffered_bytes\":{},\"recv_buffered_bytes\":{},\"peak_recv_buffered_bytes\":{},\"peak_cwnd_bytes\":{},\"peak_inflight_bytes\":{},\"vm_hwm_kib\":{},\"vm_rss_kib\":{},\"cpu_user_ms\":{:.3},\"cpu_sys_ms\":{:.3},\"cpu_pct\":{:.2},\"cpu_ms_per_mib\":{:.4}}}",
        rep.app_bytes,
        secs * 1000.0,
        rep.conns,
        hex_encode(&rep.digest),
        rep.stats.packets_sent,
        rep.stats.packets_received,
        tx_kpps,
        rx_kpps,
        bidir_kpps,
        rep.stats.bytes_sent,
        rep.stats.bytes_received,
        rep.stats.packets_retransmitted,
        rep.stats.spurious_retransmissions,
        rep.stats.fec_parity_sent,
        rep.stats.fec_recovered,
        rep.stats.cwnd_bytes,
        rep.stats.srtt_us as f64 / 1000.0,
        rep.stats.min_rtt_us as f64 / 1000.0,
        rep.stats.pmtu_chunk_size,
        rep.stats.send_buffered_bytes,
        rep.stats.recv_buffered_bytes,
        rep.peaks.peak_recv_buffered_bytes,
        rep.peaks.peak_cwnd_bytes,
        rep.peaks.peak_inflight_bytes,
        mem.vm_hwm_kib,
        mem.vm_rss_kib,
        rep.cpu.user_ms,
        rep.cpu.sys_ms,
        rep.cpu.cpu_pct,
        rep.cpu.cpu_ms_per_mib,
    );
    let _ = std::io::stdout().flush();
}

fn print_client_json(rep: &ClientReport) {
    let mem = read_proc_mem();
    let secs = rep.elapsed.as_secs_f64().max(1e-9);
    let goodput_mib_s = (rep.app_bytes as f64 / 1_048_576.0) / secs;
    let goodput_mbps = (rep.app_bytes as f64 * 8.0 / 1_000_000.0) / secs;
    let retx_rate = if rep.stats.packets_sent > 0 {
        rep.stats.packets_retransmitted as f64 / rep.stats.packets_sent as f64
    } else {
        0.0
    };
    let wire_overhead_ratio =
        if rep.app_bytes > 0 { rep.stats.bytes_sent as f64 / rep.app_bytes as f64 } else { 0.0 };
    let mtu_chunk = if rep.stats.pmtu_chunk_size > 0 {
        rep.stats.pmtu_chunk_size as f64
    } else {
        FALLBACK_MTU_CHUNK
    };
    let est_data_pkts = (rep.app_bytes as f64 / mtu_chunk).ceil().max(1.0);
    let pkt_amplification = rep.stats.packets_sent as f64 / est_data_pkts;
    let tx_kpps = rep.stats.packets_sent as f64 / secs / 1000.0;
    let rx_kpps = rep.stats.packets_received as f64 / secs / 1000.0;
    let bidir_kpps = tx_kpps + rx_kpps;
    let latency_fields = match rep.latency {
        Some(lat) => format!(
            ",\"msg_iters\":{},\"msg_mode\":\"{}\",\"p50_ms\":{:.3},\"p95_ms\":{:.3},\"max_ms\":{:.3},\"min_ms\":{:.3},\"mean_ms\":{:.3}",
            lat.msg_iters,
            lat.msg_mode.as_str(),
            lat.p50_ms,
            lat.p95_ms,
            lat.max_ms,
            lat.min_ms,
            lat.mean_ms
        ),
        None => String::new(),
    };

    println!(
        "CLIENT_JSON {{\"app_bytes\":{},\"elapsed_ms\":{:.3},\"conns\":{},\"goodput_mib_s\":{:.4},\"goodput_mbps\":{:.4},\"jain_fairness_index\":{:.6},\"min_conn_goodput_mib_s\":{:.4},\"max_conn_goodput_mib_s\":{:.4},\"sha256\":\"{}\",\"sha256_verified\":true,\"packets_sent\":{},\"packets_recv\":{},\"tx_kpps\":{:.3},\"rx_kpps\":{:.3},\"bidir_kpps\":{:.3},\"wire_bytes_sent\":{},\"wire_bytes_recv\":{},\"retransmissions\":{},\"spurious_retransmissions\":{},\"retransmission_rate\":{:.6},\"fec_parity_sent\":{},\"fec_recovered\":{},\"wire_overhead_ratio\":{:.6},\"pkt_amplification\":{:.4},\"final_cwnd_bytes\":{},\"peak_cwnd_bytes\":{},\"peak_inflight_bytes\":{},\"srtt_ms\":{:.3},\"min_rtt_ms\":{:.3},\"pmtu_chunk_size\":{},\"send_buffered_bytes\":{},\"recv_buffered_bytes\":{},\"peak_send_buffered_bytes\":{},\"vm_hwm_kib\":{},\"vm_rss_kib\":{},\"cpu_user_ms\":{:.3},\"cpu_sys_ms\":{:.3},\"cpu_pct\":{:.2},\"cpu_ms_per_mib\":{:.4}{}}}",
        rep.app_bytes,
        secs * 1000.0,
        rep.conns,
        goodput_mib_s,
        goodput_mbps,
        rep.jain_fairness_index,
        rep.min_conn_goodput_mib_s,
        rep.max_conn_goodput_mib_s,
        hex_encode(&rep.digest),
        rep.stats.packets_sent,
        rep.stats.packets_received,
        tx_kpps,
        rx_kpps,
        bidir_kpps,
        rep.stats.bytes_sent,
        rep.stats.bytes_received,
        rep.stats.packets_retransmitted,
        rep.stats.spurious_retransmissions,
        retx_rate,
        rep.stats.fec_parity_sent,
        rep.stats.fec_recovered,
        wire_overhead_ratio,
        pkt_amplification,
        rep.stats.cwnd_bytes,
        rep.peaks.peak_cwnd_bytes,
        rep.peaks.peak_inflight_bytes,
        rep.stats.srtt_us as f64 / 1000.0,
        rep.stats.min_rtt_us as f64 / 1000.0,
        rep.stats.pmtu_chunk_size,
        rep.stats.send_buffered_bytes,
        rep.stats.recv_buffered_bytes,
        rep.peaks.peak_send_buffered_bytes,
        mem.vm_hwm_kib,
        mem.vm_rss_kib,
        rep.cpu.user_ms,
        rep.cpu.sys_ms,
        rep.cpu.cpu_pct,
        rep.cpu.cpu_ms_per_mib,
        latency_fields,
    );
    let _ = std::io::stdout().flush();
}

async fn read_stream_and_hash(stream: &mut spate_udp::Stream) -> std::io::Result<(u64, [u8; 32])> {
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
    Ok((total, hasher.finalize().into()))
}

async fn handle_server_stream_conn(
    conn: Connection,
) -> Result<(u64, u64, [u8; 32], ConnectionStats), Box<dyn std::error::Error + Send + Sync>> {
    let cid = conn.cid();
    let mut stream = conn.accept_stream().await.ok_or("accept_stream returned None")?;
    let (total, digest) = read_stream_and_hash(&mut stream).await?;
    let stats = conn.stats();
    stream.write_all(&digest).await?;
    let _ = stream.finish().await;
    let _ = tokio::time::timeout(Duration::from_secs(15), conn.closed()).await;
    Ok((cid, total, digest, stats))
}

async fn run_server_msg_mode(
    server: &Endpoint,
    args: &ServerArgs,
) -> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();
    let cpu_start = read_cpu_stamp();
    let mut agg_stats = ConnectionStats::default();
    let mut combined = Sha256::new();
    let mut total_bytes = 0u64;
    let mut peaks = PeakSnapshot::default();

    match args.msg_mode {
        MsgMode::Cold => {
            for _ in 0..args.msg_iters {
                let conn = server.accept().await.ok_or("server accept returned None")?;
                let mut stream = conn.accept_stream().await.ok_or("accept_stream returned None")?;
                let (bytes, digest) = read_stream_and_hash(&mut stream).await?;
                total_bytes += bytes;
                combined.update(digest);
                stream.write_all(&digest).await?;
                stream.finish().await?;
                let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
                let st = conn.stats();
                peaks.peak_recv_buffered_bytes =
                    peaks.peak_recv_buffered_bytes.max(st.recv_buffered_bytes);
                peaks.peak_cwnd_bytes = peaks.peak_cwnd_bytes.max(st.cwnd_bytes);
                peaks.peak_inflight_bytes = peaks.peak_inflight_bytes.max(st.inflight_bytes);
                accumulate_stats(&mut agg_stats, &st);
            }
        },
        MsgMode::WarmSame => {
            let conn = server.accept().await.ok_or("server accept returned None")?;
            let sampler = PeakSampler::start(vec![conn.clone()]);
            let mut stream = conn.accept_stream().await.ok_or("accept_stream returned None")?;
            let msg_len = args.bytes as usize;
            let mut buf = vec![0u8; msg_len];
            // 1 warmup round + msg_iters measured rounds.
            for idx in 0..=args.msg_iters {
                stream.read_exact(&mut buf).await?;
                let digest: [u8; 32] = Sha256::digest(&buf).into();
                if idx > 0 {
                    total_bytes += msg_len as u64;
                    combined.update(digest);
                }
                stream.write_all(&digest).await?;
                if idx == args.msg_iters {
                    let _ = stream.finish().await;
                }
            }
            agg_stats = conn.stats();
            peaks = sampler.finish().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
        },
        MsgMode::WarmNew => {
            let conn = server.accept().await.ok_or("server accept returned None")?;
            let sampler = PeakSampler::start(vec![conn.clone()]);
            // 1 warmup stream + msg_iters measured streams.
            for idx in 0..=args.msg_iters {
                let mut stream = conn.accept_stream().await.ok_or("accept_stream returned None")?;
                let (bytes, digest) = read_stream_and_hash(&mut stream).await?;
                if idx > 0 {
                    total_bytes += bytes;
                    combined.update(digest);
                }
                stream.write_all(&digest).await?;
                stream.finish().await?;
            }
            agg_stats = conn.stats();
            peaks = sampler.finish().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
        },
    }

    let elapsed = start.elapsed();
    let cpu = compute_cpu_delta(cpu_start, read_cpu_stamp(), elapsed, total_bytes);
    let digest: [u8; 32] = combined.finalize().into();
    print_server_json(&ServerReport {
        app_bytes: total_bytes,
        elapsed,
        digest,
        stats: agg_stats,
        peaks,
        cpu,
        conns: 1,
    });
    Ok(())
}

async fn run_server(args: ServerArgs) -> Result<(), Box<dyn std::error::Error>> {
    let cfg = bench_server_config(args.global_buffer_mb, args.tls_cert_out.as_ref())?;
    let server = Endpoint::bind_with_config(args.bind.as_str(), cfg).await?;
    let local = server.local_addr()?;
    println!("READY {local}");
    std::io::stdout().flush()?;

    let res = tokio::time::timeout(args.timeout, async {
        if args.msg_iters > 0 {
            return run_server_msg_mode(&server, &args).await;
        }
        let mut conns = Vec::with_capacity(args.conns);
        for _ in 0..args.conns {
            let conn = server.accept().await.ok_or("server accept returned None")?;
            conns.push(conn);
        }
        let sampler = PeakSampler::start(conns.clone());
        let start = Instant::now();
        let cpu_start = read_cpu_stamp();

        let mut handles = Vec::with_capacity(conns.len());
        for conn in conns {
            handles.push(tokio::spawn(handle_server_stream_conn(conn)));
        }

        let mut total_bytes = 0u64;
        let mut agg_stats = ConnectionStats::default();
        let mut cid_digests = Vec::with_capacity(handles.len());
        for h in handles {
            let (cid, bytes, digest, st) =
                h.await.map_err(|e| format!("join error: {e}"))?.map_err(|e| e.to_string())?;
            total_bytes += bytes;
            cid_digests.push((cid, bytes, digest));
            accumulate_stats(&mut agg_stats, &st);
        }
        let elapsed = start.elapsed();
        let cpu = compute_cpu_delta(cpu_start, read_cpu_stamp(), elapsed, total_bytes);
        let peaks = sampler.finish().await;
        let digest =
            if args.conns <= 1 { cid_digests[0].2 } else { combine_cid_digests(&mut cid_digests) };
        print_server_json(&ServerReport {
            app_bytes: total_bytes,
            elapsed,
            digest,
            stats: agg_stats,
            peaks,
            cpu,
            conns: args.conns,
        });
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await;

    server.close().await;
    match res {
        Ok(inner) => inner,
        Err(_) => Err(format!("server timed out after {}s", args.timeout.as_secs()).into()),
    }
}

#[derive(Clone, Copy)]
struct SendSpec {
    bytes: u64,
    duration: Option<Duration>,
    chunk_bytes: usize,
    seed: u64,
}

async fn send_payload(
    stream: &mut spate_udp::Stream,
    spec: SendSpec,
    hasher: &mut Sha256,
) -> std::io::Result<u64> {
    let mut state = spec.seed.max(1);
    let mut buf = vec![0u8; spec.chunk_bytes.max(1)];
    let mut sent: u64 = 0;

    if let Some(dur) = spec.duration {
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
        let mut remaining = spec.bytes;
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

async fn run_client_msg_mode(
    client: &Endpoint,
    args: &ClientArgs,
) -> Result<(), Box<dyn std::error::Error>> {
    let msg_len = args.bytes as usize;
    let mut payload = vec![0u8; msg_len];
    let mut state = args.seed.max(1);
    let mut latencies_ms = Vec::with_capacity(args.msg_iters);
    let mut combined = Sha256::new();
    let mut agg_stats = ConnectionStats::default();
    let mut total_bytes = 0u64;
    let mut peaks = PeakSnapshot::default();
    let overall_start = Instant::now();
    let cpu_start = read_cpu_stamp();

    match args.msg_mode {
        MsgMode::Cold => {
            for idx in 0..args.msg_iters {
                fill_xorshift(&mut state, &mut payload);
                let expected: [u8; 32] = Sha256::digest(&payload).into();
                let t0 = Instant::now();
                let conn = client.connect(args.connect, BASE_CID + idx as u64).await?;
                let mut stream = conn.open_stream(0).await?;
                stream.write_all(&payload).await?;
                stream.finish().await?;
                let mut remote = [0u8; 32];
                stream.read_exact(&mut remote).await?;
                let iter_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if remote != expected {
                    return Err(format!("SHA-256 mismatch on cold iter {idx}").into());
                }
                latencies_ms.push(iter_ms);
                total_bytes += msg_len as u64;
                combined.update(expected);
                let st = conn.stats();
                peaks.peak_send_buffered_bytes =
                    peaks.peak_send_buffered_bytes.max(st.send_buffered_bytes);
                peaks.peak_cwnd_bytes = peaks.peak_cwnd_bytes.max(st.cwnd_bytes);
                peaks.peak_inflight_bytes = peaks.peak_inflight_bytes.max(st.inflight_bytes);
                accumulate_stats(&mut agg_stats, &st);
                let _ = conn.close(0, b"done".as_slice()).await;
            }
        },
        MsgMode::WarmSame => {
            let conn = client.connect(args.connect, BASE_CID).await?;
            let sampler = PeakSampler::start(vec![conn.clone()]);
            let mut stream = conn.open_stream(0).await?;
            for idx in 0..=args.msg_iters {
                fill_xorshift(&mut state, &mut payload);
                let expected: [u8; 32] = Sha256::digest(&payload).into();
                let t0 = Instant::now();
                stream.write_all(&payload).await?;
                let mut remote = [0u8; 32];
                stream.read_exact(&mut remote).await?;
                let iter_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if remote != expected {
                    return Err(format!("SHA-256 mismatch on warm_same iter {idx}").into());
                }
                if idx > 0 {
                    latencies_ms.push(iter_ms);
                    total_bytes += msg_len as u64;
                    combined.update(expected);
                }
            }
            agg_stats = conn.stats();
            peaks = sampler.finish().await;
            let _ = stream.finish().await;
            let _ = conn.close(0, b"done".as_slice()).await;
        },
        MsgMode::WarmNew => {
            let conn = client.connect(args.connect, BASE_CID).await?;
            let sampler = PeakSampler::start(vec![conn.clone()]);
            for idx in 0..=args.msg_iters {
                fill_xorshift(&mut state, &mut payload);
                let expected: [u8; 32] = Sha256::digest(&payload).into();
                let t0 = Instant::now();
                let mut stream = conn.open_stream((idx as u64) * 4).await?;
                stream.write_all(&payload).await?;
                stream.finish().await?;
                let mut remote = [0u8; 32];
                stream.read_exact(&mut remote).await?;
                let iter_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if remote != expected {
                    return Err(format!("SHA-256 mismatch on warm_new iter {idx}").into());
                }
                if idx > 0 {
                    latencies_ms.push(iter_ms);
                    total_bytes += msg_len as u64;
                    combined.update(expected);
                }
            }
            agg_stats = conn.stats();
            peaks = sampler.finish().await;
            let _ = conn.close(0, b"done".as_slice()).await;
        },
    }

    let elapsed = overall_start.elapsed();
    let cpu = compute_cpu_delta(cpu_start, read_cpu_stamp(), elapsed, total_bytes);
    let latency = summarize_latencies(latencies_ms, args.msg_mode);
    let goodput_mib_s = (total_bytes as f64 / 1_048_576.0) / elapsed.as_secs_f64().max(1e-9);
    print_client_json(&ClientReport {
        app_bytes: total_bytes,
        elapsed,
        digest: combined.finalize().into(),
        stats: agg_stats,
        peaks,
        cpu,
        conns: 1,
        jain_fairness_index: 1.0,
        min_conn_goodput_mib_s: goodput_mib_s,
        max_conn_goodput_mib_s: goodput_mib_s,
        latency: Some(latency),
    });
    Ok(())
}

async fn run_client(args: ClientArgs) -> Result<(), Box<dyn std::error::Error>> {
    let bind_addr = if args.connect.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
    let cfg = bench_client_config(args.global_buffer_mb, args.tls_cert_in.as_ref())?;
    let client = Arc::new(Endpoint::bind_with_config(bind_addr, cfg).await?);

    let res = tokio::time::timeout(args.timeout, async {
        if args.msg_iters > 0 {
            return run_client_msg_mode(&client, &args).await;
        }

        // Establish all connections & streams before starting the transfer timer.
        let mut conn_streams = Vec::with_capacity(args.conns);
        let mut conns = Vec::with_capacity(args.conns);
        for idx in 0..args.conns {
            let cid = BASE_CID + idx as u64;
            let conn = client.connect(args.connect, cid).await?;
            let stream = conn.open_stream(0).await?;
            conns.push(conn.clone());
            conn_streams.push((cid, conn, stream));
        }

        let sampler = PeakSampler::start(conns);
        let start_barrier = Arc::new(Barrier::new(args.conns + 1));
        let done_barrier = Arc::new(Barrier::new(args.conns + 1));

        let mut handles = Vec::with_capacity(args.conns);
        for (idx, (cid, conn, mut stream)) in conn_streams.into_iter().enumerate() {
            let sb = Arc::clone(&start_barrier);
            let db = Arc::clone(&done_barrier);
            let spec = SendSpec {
                bytes: args.bytes,
                duration: args.duration,
                chunk_bytes: args.chunk_bytes,
                seed: args.seed.wrapping_add(idx as u64),
            };
            handles.push(tokio::spawn(async move {
                let mut hasher = Sha256::new();
                sb.wait().await;
                let t0 = Instant::now();
                let sent_bytes = send_payload(&mut stream, spec, &mut hasher).await?;
                stream.finish().await?;
                conn.flush().await?;
                let conn_elapsed = t0.elapsed();
                let stats = conn.stats();
                db.wait().await;

                let expected_digest: [u8; 32] = hasher.finalize().into();
                let mut remote_digest = [0u8; 32];
                stream.read_exact(&mut remote_digest).await?;
                if remote_digest != expected_digest {
                    return Err::<_, Box<dyn std::error::Error + Send + Sync>>(
                        format!(
                            "SHA-256 mismatch on cid {cid:#x}: expected {}, got {}",
                            hex_encode(&expected_digest),
                            hex_encode(&remote_digest),
                        )
                        .into(),
                    );
                }
                let _ = conn.close(0, b"done".as_slice()).await;
                Ok((cid, sent_bytes, conn_elapsed, expected_digest, stats))
            }));
        }

        // Synchronized start -> wait until slowest connection finishes flush().
        start_barrier.wait().await;
        let start = Instant::now();
        let cpu_start = read_cpu_stamp();
        done_barrier.wait().await;
        let elapsed = start.elapsed();
        let cpu_end = read_cpu_stamp();
        let peaks = sampler.finish().await;

        let mut total_sent = 0u64;
        let mut agg_stats = ConnectionStats::default();
        let mut cid_digests = Vec::with_capacity(args.conns);
        let mut conn_goodputs = Vec::with_capacity(args.conns);
        for h in handles {
            let (cid, sent_bytes, conn_elapsed, digest, st) =
                h.await.map_err(|e| format!("join error: {e}"))?.map_err(|e| e.to_string())?;
            total_sent += sent_bytes;
            cid_digests.push((cid, sent_bytes, digest));
            let c_mib_s = (sent_bytes as f64 / 1_048_576.0) / conn_elapsed.as_secs_f64().max(1e-9);
            conn_goodputs.push(c_mib_s);
            accumulate_stats(&mut agg_stats, &st);
        }

        let cpu = compute_cpu_delta(cpu_start, cpu_end, elapsed, total_sent);
        let (jfi, min_gp, max_gp) = compute_jain_fairness(&conn_goodputs);
        let digest =
            if args.conns <= 1 { cid_digests[0].2 } else { combine_cid_digests(&mut cid_digests) };
        print_client_json(&ClientReport {
            app_bytes: total_sent,
            elapsed,
            digest,
            stats: agg_stats,
            peaks,
            cpu,
            conns: args.conns,
            jain_fairness_index: jfi,
            min_conn_goodput_mib_s: min_gp,
            max_conn_goodput_mib_s: max_gp,
            latency: None,
        });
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
    let mut bytes: u64 = 4096;
    let mut msg_iters = 0usize;
    let mut msg_mode = MsgMode::Cold;
    let mut timeout_secs = DEFAULT_TIMEOUT_SECS;
    let mut global_buffer_mb = None;
    let mut tls_cert_out = None;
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
            "--bytes" if i + 1 < args.len() => {
                bytes = args[i + 1].parse().map_err(|_| "invalid --bytes")?;
                i += 2;
            },
            "--msg-iters" if i + 1 < args.len() => {
                msg_iters = args[i + 1].parse().map_err(|_| "invalid --msg-iters")?;
                i += 2;
            },
            "--msg-mode" if i + 1 < args.len() => {
                msg_mode = MsgMode::parse(&args[i + 1])?;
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
            "--tls-cert-out" if i + 1 < args.len() => {
                tls_cert_out = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            },
            other => return Err(format!("unknown server arg: {other}")),
        }
    }
    Ok(ServerArgs {
        bind,
        conns: conns.max(1),
        bytes,
        msg_iters,
        msg_mode,
        timeout: Duration::from_secs(timeout_secs),
        global_buffer_mb,
        tls_cert_out,
    })
}

fn parse_client_args(args: &[String]) -> Result<ClientArgs, String> {
    let mut connect: Option<SocketAddr> = None;
    let mut bytes: u64 = 4 * 1024 * 1024;
    let mut duration: Option<Duration> = None;
    let mut chunk_bytes = DEFAULT_CHUNK_BYTES;
    let mut seed = DEFAULT_SEED;
    let mut conns = 1usize;
    let mut msg_iters = 0usize;
    let mut msg_mode = MsgMode::Cold;
    let mut timeout_secs = DEFAULT_TIMEOUT_SECS;
    let mut global_buffer_mb = None;
    let mut tls_cert_in = None;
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
            "--msg-iters" if i + 1 < args.len() => {
                msg_iters = args[i + 1].parse().map_err(|_| "invalid --msg-iters")?;
                i += 2;
            },
            "--msg-mode" if i + 1 < args.len() => {
                msg_mode = MsgMode::parse(&args[i + 1])?;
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
            "--tls-cert-in" if i + 1 < args.len() => {
                tls_cert_in = Some(PathBuf::from(&args[i + 1]));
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
        msg_iters,
        msg_mode,
        timeout: Duration::from_secs(timeout_secs),
        global_buffer_mb,
        tls_cert_in,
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
