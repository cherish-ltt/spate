use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use rustls_pki_types::CertificateDer;
use spate_udp::quic::{
    DEFAULT_ALPN_H3, DEFAULT_ALPN_SPATE, build_client_config_with_roots, default_dev_cert_der,
};
use spate_udp::{Endpoint, EndpointConfig, Frame, OutboundFilter};
use tokio::io::AsyncWriteExt;
use tokio::time::sleep;

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn decode_hex(hex: &str) -> Vec<u8> {
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let s = std::str::from_utf8(pair).unwrap();
        out.push(u8::from_str_radix(s, 16).unwrap());
    }
    out
}

fn drop_large_stream_frames() -> OutboundFilter {
    Arc::new(|pkt, _addr| {
        !pkt.frames.iter().any(|f| matches!(f, Frame::Stream { data, .. } if data.len() > 32))
    })
}

fn rss_bytes(pid: u32) -> u64 {
    let out = Command::new("ps").args(["-o", "rss=", "-p", &pid.to_string()]).output().unwrap();
    String::from_utf8_lossy(&out.stdout).trim().parse::<u64>().unwrap() * 1024
}

async fn run_server(inflight: usize, max_cwnd: usize, chunk: usize, mode: &str, streams: usize) {
    let default_cfg = mode.starts_with("default_");
    let recv_mode = matches!(mode, "default_recv" | "default_recv_multi");
    let flood = !matches!(mode, "idle" | "default_recv" | "default_recv_multi");
    let config = if default_cfg {
        EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
    } else {
        let cwnd_bytes = max_cwnd.saturating_mul(chunk).max(1);
        EndpointConfig {
            max_chunk_size: chunk,
            initial_cwnd_bytes: cwnd_bytes.min(inflight),
            max_inflight_bytes: Some(inflight.min(cwnd_bytes)),
            idle_timeout: None,
            log_migrations: false,
            rto: Duration::from_millis(1000),
            outbound_filter: (mode == "blackhole").then(drop_large_stream_frames),
            ..EndpointConfig::default()
        }
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", config).await.unwrap();
    let addr = server.local_addr().unwrap();
    let cert_hex = encode_hex(default_dev_cert_der().as_ref());
    println!("PORT {} CERT {}", addr.port(), cert_hex);
    use std::io::Write;
    std::io::stdout().flush().unwrap();
    let mut kept = Vec::new();
    loop {
        let Some(conn) = server.accept().await else { break };
        kept.push(tokio::spawn(async move {
            if recv_mode {
                let mut held = Vec::new();
                for _ in 0..streams {
                    let Some(stream) = conn.accept_stream().await else { return };
                    held.push(stream);
                }
                let _keep = (conn, held);
                std::future::pending::<()>().await;
                return;
            }
            if flood {
                let flood_buf = vec![0xABu8; 256 * 1024];
                let mut senders = Vec::new();
                for _ in 0..streams {
                    let Some(mut stream) = conn.accept_stream().await else { return };
                    let buf = flood_buf.clone();
                    senders.push(tokio::spawn(async move {
                        loop {
                            if stream.write_all(&buf).await.is_err() {
                                break;
                            }
                        }
                    }));
                }
                let _keep = (conn, senders);
                std::future::pending::<()>().await;
            } else {
                let Some(mut stream) = conn.accept_stream().await else { return };
                let mut sink = [0u8; 64];
                use tokio::io::AsyncReadExt;
                let _ = stream.read(&mut sink).await;
                let _keep = (conn, stream);
                std::future::pending::<()>().await;
            }
        }));
    }
}

struct Scenario {
    name: &'static str,
    inflight: usize,
    max_cwnd: usize,
    chunk: usize,
    mode: &'static str,
    streams: usize,
}

async fn measure(scenario: &Scenario, conns: usize) -> (u64, u64) {
    let exe = std::env::current_exe().unwrap();
    let mut child: Child = Command::new(exe)
        .args([
            "server",
            &scenario.inflight.to_string(),
            &scenario.max_cwnd.to_string(),
            &scenario.chunk.to_string(),
            scenario.mode,
            &scenario.streams.to_string(),
        ])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let mut port_line = String::new();
    {
        use std::io::BufRead;
        let stdout = child.stdout.take().unwrap();
        let mut reader = std::io::BufReader::new(stdout);
        reader.read_line(&mut port_line).unwrap();
    }
    let mut parts = port_line.split_whitespace();
    assert_eq!(parts.next(), Some("PORT"));
    let port: u16 = parts.next().unwrap().parse().unwrap();
    assert_eq!(parts.next(), Some("CERT"));
    let cert_der = CertificateDer::from(decode_hex(parts.next().unwrap()));
    let client_tls = build_client_config_with_roots(
        std::slice::from_ref(&cert_der),
        vec![DEFAULT_ALPN_SPATE.to_vec(), DEFAULT_ALPN_H3.to_vec()],
    )
    .unwrap();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let base = rss_bytes(pid);

    let client_cfg = EndpointConfig {
        max_chunk_size: scenario.chunk,
        idle_timeout: None,
        log_migrations: false,
        client_tls: Some(client_tls),
        ..EndpointConfig::default()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.unwrap();
    let live =
        matches!(scenario.mode, "live" | "default_live" | "default_send" | "default_send_multi");
    let recv_flood = matches!(scenario.mode, "default_recv" | "default_recv_multi");
    let stream_count = scenario.streams;
    let mut handles = Vec::new();
    for i in 0..conns {
        let conn = client.connect(addr, 0xA000 + i as u64).await.unwrap();
        handles.push(tokio::spawn(async move {
            let mut held = Vec::new();
            for _ in 0..stream_count {
                let mut stream = conn.open_bi().await.unwrap();
                stream.write_all(b"x").await.unwrap();
                if recv_flood {
                    let buf = vec![0xCDu8; 256 * 1024];
                    let mut writer = stream;
                    tokio::spawn(async move {
                        loop {
                            if writer.write_all(&buf).await.is_err() {
                                break;
                            }
                        }
                    });
                    continue;
                }
                stream.finish().await.unwrap();
                if live {
                    use tokio::io::AsyncReadExt;
                    tokio::spawn(async move {
                        let mut sink = [0u8; 64 * 1024];
                        while stream.read(&mut sink).await.is_ok_and(|n| n > 0) {}
                    });
                    continue;
                }
                held.push(stream);
            }
            let _keep = (conn, held);
            std::future::pending::<()>().await;
        }));
    }
    // Wait for server to see all connections and fill windows.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    let mut samples = Vec::new();
    while tokio::time::Instant::now() < deadline {
        sleep(Duration::from_millis(500)).await;
        let r = rss_bytes(pid);
        samples.push(r);
        if samples.len() >= 6 {
            let n = samples.len();
            let last = samples[n - 1] as f64;
            let prev = samples[n - 3] as f64;
            if (last - prev).abs() / prev.max(1.0) < 0.01 {
                break;
            }
        }
    }
    let peak = *samples.iter().max().unwrap_or(&base);
    let _ = child.kill();
    let _ = child.wait();
    for h in handles {
        h.abort();
    }
    client.close().await;
    (base, peak)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("server") {
        let inflight: usize = args[2].parse().unwrap();
        let max_cwnd: usize = args[3].parse().unwrap();
        let chunk: usize = args[4].parse().unwrap();
        let streams: usize = args.get(6).and_then(|v| v.parse().ok()).unwrap_or(1);
        run_server(inflight, max_cwnd, chunk, &args[5], streams).await;
        return;
    }
    let conns: usize = std::env::var("PROBE_CONNS").ok().and_then(|v| v.parse().ok()).unwrap_or(64);
    let scenarios = [
        Scenario {
            name: "idle baseline cwnd=512 chunk=9181",
            inflight: 2 << 20,
            max_cwnd: 512,
            chunk: 9181,
            mode: "idle",
            streams: 1,
        },
        Scenario {
            name: "blackhole 512KiB inflight cwnd=512 chunk=9181",
            inflight: 512 << 10,
            max_cwnd: 512,
            chunk: 9181,
            mode: "blackhole",
            streams: 1,
        },
        Scenario {
            name: "blackhole 2MiB inflight cwnd=512 chunk=9181",
            inflight: 2 << 20,
            max_cwnd: 512,
            chunk: 9181,
            mode: "blackhole",
            streams: 1,
        },
        Scenario {
            name: "live 512KiB inflight cwnd=512 chunk=9181",
            inflight: 512 << 10,
            max_cwnd: 512,
            chunk: 9181,
            mode: "live",
            streams: 1,
        },
        Scenario {
            name: "live 2MiB inflight cwnd=512 chunk=9181",
            inflight: 2 << 20,
            max_cwnd: 512,
            chunk: 9181,
            mode: "live",
            streams: 1,
        },
        Scenario {
            name: "live 2MiB inflight cwnd=128 chunk=9181",
            inflight: 2 << 20,
            max_cwnd: 128,
            chunk: 9181,
            mode: "live",
            streams: 1,
        },
        Scenario {
            name: "live 2MiB inflight cwnd=128 chunk=1337",
            inflight: 2 << 20,
            max_cwnd: 128,
            chunk: 1337,
            mode: "live",
            streams: 1,
        },
        Scenario {
            name: "default config live",
            inflight: 2 << 20,
            max_cwnd: 128,
            chunk: 1337,
            mode: "default_live",
            streams: 1,
        },
        Scenario {
            name: "default send 1 stream",
            inflight: 2 << 20,
            max_cwnd: 128,
            chunk: 1337,
            mode: "default_send",
            streams: 1,
        },
        Scenario {
            name: "default send 4 streams",
            inflight: 2 << 20,
            max_cwnd: 128,
            chunk: 1337,
            mode: "default_send_multi",
            streams: 4,
        },
        Scenario {
            name: "default recv 1 stream",
            inflight: 2 << 20,
            max_cwnd: 128,
            chunk: 1337,
            mode: "default_recv",
            streams: 1,
        },
        Scenario {
            name: "default recv 4 streams",
            inflight: 2 << 20,
            max_cwnd: 128,
            chunk: 1337,
            mode: "default_recv_multi",
            streams: 4,
        },
    ];
    let filter = std::env::var("PROBE_FILTER").unwrap_or_default();
    println!("conns={conns}");
    for s in &scenarios {
        if !filter.is_empty() && !s.name.contains(&filter) {
            continue;
        }
        let (base, peak) = measure(s, conns).await;
        let delta = peak.saturating_sub(base);
        println!(
            "{:<48} base={:>6.1}MiB peak={:>7.1}MiB delta={:>7.1}MiB per_conn={:>6.2}MiB",
            s.name,
            base as f64 / 1048576.0,
            peak as f64 / 1048576.0,
            delta as f64 / 1048576.0,
            delta as f64 / 1048576.0 / conns as f64
        );
    }
}
