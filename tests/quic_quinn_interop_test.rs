//! Real bidirectional RFC 9000 / RFC 9001 QUIC v1 interoperability test suite between Spate
//! and unmodified `quinn`, plus TLS security negative checks, weak-network proxy verification,
//! connection migration (`PATH_CHALLENGE` / `PATH_RESPONSE`), and default-path wire sniffer.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::RngCore;
use rand::SeedableRng;
use rand::rngs::StdRng;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::time::timeout;

use spate_udp::quic::{build_client_config_with_roots, build_server_config_from_der};
use spate_udp::{Endpoint, EndpointConfig};

const INTEROP_ALPN: &[u8] = b"spate";

fn generate_self_signed_cert(sans: &[&str]) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let certified = rcgen::generate_simple_self_signed(
        sans.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
    )
    .expect("generate self-signed cert");
    let cert_der = certified.cert.der().clone().into_owned();
    let key_der =
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der()));
    (cert_der, key_der)
}

fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize().into()
}

fn deterministic_payload(seed: u64, len: usize) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut buf = vec![0u8; len];
    rng.fill_bytes(&mut buf);
    buf
}

fn make_quinn_server_config(
    cert: CertificateDer<'static>,
    key: PrivateKeyDer<'static>,
    alpn: Vec<Vec<u8>>,
) -> quinn::ServerConfig {
    let mut rustls_cfg = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .expect("TLS 1.3")
    .with_no_client_auth()
    .with_single_cert(vec![cert], key)
    .expect("server cert");
    rustls_cfg.alpn_protocols = alpn;
    let quic_crypto = quinn::crypto::rustls::QuicServerConfig::try_from(rustls_cfg)
        .expect("quinn QuicServerConfig");
    let mut server_cfg = quinn::ServerConfig::with_crypto(Arc::new(quic_crypto));
    let mut transport = quinn::TransportConfig::default();
    transport.max_idle_timeout(Some(Duration::from_secs(30).try_into().unwrap()));
    server_cfg.transport_config(Arc::new(transport));
    server_cfg
}

fn make_quinn_client_config(
    root_cert: CertificateDer<'static>,
    alpn: Vec<Vec<u8>>,
) -> quinn::ClientConfig {
    let mut roots = RootCertStore::empty();
    roots.add(root_cert).expect("add root cert");
    let mut rustls_cfg = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .expect("TLS 1.3")
    .with_root_certificates(roots)
    .with_no_client_auth();
    rustls_cfg.alpn_protocols = alpn;
    let quic_crypto = quinn::crypto::rustls::QuicClientConfig::try_from(rustls_cfg)
        .expect("quinn QuicClientConfig");
    let mut client_cfg = quinn::ClientConfig::new(Arc::new(quic_crypto));
    let mut transport = quinn::TransportConfig::default();
    transport.max_idle_timeout(Some(Duration::from_secs(30).try_into().unwrap()));
    client_cfg.transport_config(Arc::new(transport));
    client_cfg
}

type CapturedPackets = Arc<Mutex<Vec<(bool, Vec<u8>)>>>;

/// Spawns a UDP proxy between client and server with configurable one-way delay, MTU clamp,
/// deterministic packet loss, and optional packet capture.
async fn spawn_udp_proxy(
    server_addr: SocketAddr,
    one_way_delay: Duration,
    mtu_limit: usize,
    loss_rate: f64,
    captured: Option<CapturedPackets>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let client_facing = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind proxy client"));
    let server_facing = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind proxy server"));
    let proxy_addr = client_facing.local_addr().expect("proxy addr");
    let last_client_addr: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));

    let cf_in = client_facing.clone();
    let sf_out = server_facing.clone();
    let lca_in = last_client_addr.clone();
    let cap_in = captured.clone();
    let c2s = tokio::spawn(async move {
        let mut rng = StdRng::seed_from_u64(0xC250_0001);
        let mut buf = vec![0u8; 65535];
        while let Ok((n, src)) = cf_in.recv_from(&mut buf).await {
            *lca_in.lock().unwrap() = Some(src);
            if n > mtu_limit {
                continue;
            }
            if loss_rate > 0.0 && (rng.next_u32() as f64 / u32::MAX as f64) < loss_rate {
                continue;
            }
            let pkt = buf[..n].to_vec();
            if let Some(cap) = &cap_in {
                cap.lock().unwrap().push((true, pkt.clone()));
            }
            let sf = sf_out.clone();
            if one_way_delay.is_zero() {
                let _ = sf.send_to(&pkt, server_addr).await;
            } else {
                tokio::spawn(async move {
                    tokio::time::sleep(one_way_delay).await;
                    let _ = sf.send_to(&pkt, server_addr).await;
                });
            }
        }
    });

    let sf_in = server_facing;
    let cf_out = client_facing;
    let lca_out = last_client_addr;
    let cap_out = captured;
    let s2c = tokio::spawn(async move {
        let mut rng = StdRng::seed_from_u64(0x52C0_0002);
        let mut buf = vec![0u8; 65535];
        while let Ok((n, _src)) = sf_in.recv_from(&mut buf).await {
            let Some(dst) = *lca_out.lock().unwrap() else {
                continue;
            };
            if n > mtu_limit {
                continue;
            }
            if loss_rate > 0.0 && (rng.next_u32() as f64 / u32::MAX as f64) < loss_rate {
                continue;
            }
            let pkt = buf[..n].to_vec();
            if let Some(cap) = &cap_out {
                cap.lock().unwrap().push((false, pkt.clone()));
            }
            let cf = cf_out.clone();
            if one_way_delay.is_zero() {
                let _ = cf.send_to(&pkt, dst).await;
            } else {
                tokio::spawn(async move {
                    tokio::time::sleep(one_way_delay).await;
                    let _ = cf.send_to(&pkt, dst).await;
                });
            }
        }
    });

    let handle = tokio::spawn(async move {
        let _ = tokio::join!(c2s, s2c);
    });
    (proxy_addr, handle)
}

fn shannon_entropy(data: &[u8]) -> f64 {
    if data.is_empty() {
        return 0.0;
    }
    let mut counts = [0u64; 256];
    for &b in data {
        counts[b as usize] += 1;
    }
    let len = data.len() as f64;
    let mut entropy = 0.0f64;
    for &c in &counts {
        if c > 0 {
            let p = c as f64 / len;
            entropy -= p * p.log2();
        }
    }
    entropy
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spate_client_to_quinn_server_interop() {
    let (cert, key) = generate_self_signed_cert(&["localhost"]);
    let quinn_server_cfg = make_quinn_server_config(cert.clone(), key, vec![INTEROP_ALPN.to_vec()]);
    let quinn_ep = quinn::Endpoint::server(quinn_server_cfg, "127.0.0.1:0".parse().unwrap())
        .expect("quinn server bind");
    let server_addr = quinn_ep.local_addr().unwrap();

    let small_payload = deterministic_payload(101, 64);
    let large_payload = deterministic_payload(202, 4 * 1024 * 1024);
    let uni_payload = deterministic_payload(303, 16 * 1024);
    let expected_small_hash = sha256_bytes(&small_payload);
    let expected_large_hash = sha256_bytes(&large_payload);
    let expected_uni_hash = sha256_bytes(&uni_payload);

    let server_task = tokio::spawn(async move {
        let incoming = timeout(Duration::from_secs(10), quinn_ep.accept())
            .await
            .expect("quinn accept timeout")
            .expect("incoming");
        let conn = timeout(Duration::from_secs(10), incoming)
            .await
            .expect("quinn handshake timeout")
            .expect("quinn handshake");

        // Echo 2 bidirectional streams concurrently.
        let mut bi_tasks = Vec::new();
        for _ in 0..2 {
            let (mut send, mut recv) = timeout(Duration::from_secs(10), conn.accept_bi())
                .await
                .expect("accept_bi timeout")
                .expect("accept_bi");
            bi_tasks.push(tokio::spawn(async move {
                let data = recv.read_to_end(8 * 1024 * 1024).await.expect("read bi");
                send.write_all(&data).await.expect("write bi");
                send.finish().expect("finish bi");
                let _ = send.stopped().await;
            }));
        }

        // Accept 1 unidirectional stream from Spate client and verify SHA-256.
        let mut uni_recv = timeout(Duration::from_secs(10), conn.accept_uni())
            .await
            .expect("accept_uni timeout")
            .expect("accept_uni");
        let uni_data = uni_recv.read_to_end(1024 * 1024).await.expect("read uni");
        assert_eq!(sha256_bytes(&uni_data), expected_uni_hash, "uni SHA-256 mismatch");

        for t in bi_tasks {
            t.await.expect("bi echo task");
        }
        // Wait for peer CONNECTION_CLOSE.
        let _ = timeout(Duration::from_secs(5), conn.closed()).await;
    });

    let client_tls = build_client_config_with_roots(&[cert], vec![INTEROP_ALPN.to_vec()])
        .expect("spate client tls");
    let cfg = EndpointConfig {
        client_tls: Some(client_tls),
        alpn_protocols: vec![INTEROP_ALPN.to_vec()],
        ..EndpointConfig::default()
    };
    let client_ep = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("spate bind");
    let conn = timeout(
        Duration::from_secs(10),
        client_ep.connect_with_server_name(server_addr, "localhost"),
    )
    .await
    .expect("spate connect timeout")
    .expect("spate connect");
    assert_eq!(conn.alpn_protocol().as_deref(), Some(INTEROP_ALPN));

    // Stream 1: 64B small bi stream
    let (mut r1, mut s1) = conn.open_bi().await.expect("open_bi 1").into_split();
    // Stream 2: 4 MiB large bi stream
    let (mut r2, mut s2) = conn.open_bi().await.expect("open_bi 2").into_split();
    // Stream 3: uni stream
    let mut u1 = conn.open_uni().await.expect("open_uni");

    let t1 = tokio::spawn(async move {
        s1.write_all(&small_payload).await.expect("write small");
        s1.shutdown().await.expect("shutdown small");
        let mut out = Vec::new();
        r1.read_to_end(&mut out).await.expect("read small");
        assert_eq!(out.len(), 64);
        assert_eq!(sha256_bytes(&out), expected_small_hash);
    });

    let t2 = tokio::spawn(async move {
        s2.write_all(&large_payload).await.expect("write large");
        s2.shutdown().await.expect("shutdown large");
        let mut out = Vec::with_capacity(4 * 1024 * 1024);
        r2.read_to_end(&mut out).await.expect("read large");
        assert_eq!(out.len(), 4 * 1024 * 1024);
        assert_eq!(sha256_bytes(&out), expected_large_hash);
    });

    let t3 = tokio::spawn(async move {
        u1.write_all(&uni_payload).await.expect("write uni");
        u1.shutdown().await.expect("shutdown uni");
    });

    timeout(Duration::from_secs(30), async {
        t1.await.expect("t1");
        t2.await.expect("t2");
        t3.await.expect("t3");
    })
    .await
    .expect("transfer timeout");

    conn.flush().await.expect("flush");
    conn.close(0, b"done".as_slice()).await.expect("close");
    timeout(Duration::from_secs(10), server_task)
        .await
        .expect("server join timeout")
        .expect("server task");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quinn_client_to_spate_server_interop() {
    let (cert, key_der) = generate_self_signed_cert(&["localhost"]);
    let server_tls =
        build_server_config_from_der(vec![cert.clone()], key_der, vec![INTEROP_ALPN.to_vec()])
            .expect("spate server tls");
    let cfg = EndpointConfig {
        server_tls: Some(server_tls),
        alpn_protocols: vec![INTEROP_ALPN.to_vec()],
        ..EndpointConfig::default()
    };
    let spate_ep = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("spate server bind");
    let server_addr = spate_ep.local_addr().unwrap();

    let small_payload = deterministic_payload(404, 64);
    let large_payload = deterministic_payload(505, 4 * 1024 * 1024);
    let uni_payload = deterministic_payload(606, 16 * 1024);
    let expected_small_hash = sha256_bytes(&small_payload);
    let expected_large_hash = sha256_bytes(&large_payload);
    let expected_uni_hash = sha256_bytes(&uni_payload);

    let server_task = tokio::spawn(async move {
        let conn = timeout(Duration::from_secs(10), spate_ep.accept())
            .await
            .expect("spate accept timeout")
            .expect("spate accept");
        assert_eq!(conn.alpn_protocol().as_deref(), Some(INTEROP_ALPN));

        let mut bi_tasks = Vec::new();
        for _ in 0..2 {
            let (mut recv, mut send) = timeout(Duration::from_secs(10), conn.accept_bi())
                .await
                .expect("spate accept_bi timeout")
                .expect("spate accept_bi")
                .into_split();
            bi_tasks.push(tokio::spawn(async move {
                let mut data = Vec::new();
                recv.read_to_end(&mut data).await.expect("spate read bi");
                send.write_all(&data).await.expect("spate write bi");
                send.shutdown().await.expect("spate shutdown bi");
            }));
        }

        let mut uni_recv = timeout(Duration::from_secs(10), conn.accept_uni())
            .await
            .expect("spate accept_uni timeout")
            .expect("spate accept_uni");
        let mut uni_data = Vec::new();
        uni_recv.read_to_end(&mut uni_data).await.expect("spate read uni");
        assert_eq!(sha256_bytes(&uni_data), expected_uni_hash, "spate uni SHA-256 mismatch");

        for t in bi_tasks {
            t.await.expect("spate bi echo");
        }
        conn.flush().await.expect("spate flush");
        let _ = timeout(Duration::from_secs(5), conn.closed()).await;
    });

    let quinn_client_cfg = make_quinn_client_config(cert, vec![INTEROP_ALPN.to_vec()]);
    let mut quinn_ep =
        quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).expect("quinn client");
    quinn_ep.set_default_client_config(quinn_client_cfg);

    let conn = timeout(
        Duration::from_secs(10),
        quinn_ep.connect(server_addr, "localhost").expect("quinn connect start"),
    )
    .await
    .expect("quinn connect timeout")
    .expect("quinn connect");

    let (mut s1, mut r1) = conn.open_bi().await.expect("quinn open_bi 1");
    let (mut s2, mut r2) = conn.open_bi().await.expect("quinn open_bi 2");
    let mut u1 = conn.open_uni().await.expect("quinn open_uni");

    let t1 = tokio::spawn(async move {
        s1.write_all(&small_payload).await.expect("write small");
        s1.finish().expect("finish small");
        let out = r1.read_to_end(1024).await.expect("read small");
        assert_eq!(out.len(), 64);
        assert_eq!(sha256_bytes(&out), expected_small_hash);
    });

    let t2 = tokio::spawn(async move {
        s2.write_all(&large_payload).await.expect("write large");
        s2.finish().expect("finish large");
        let out = r2.read_to_end(8 * 1024 * 1024).await.expect("read large");
        assert_eq!(out.len(), 4 * 1024 * 1024);
        assert_eq!(sha256_bytes(&out), expected_large_hash);
    });

    let t3 = tokio::spawn(async move {
        u1.write_all(&uni_payload).await.expect("write uni");
        u1.finish().expect("finish uni");
    });

    timeout(Duration::from_secs(30), async {
        t1.await.expect("t1");
        t2.await.expect("t2");
        t3.await.expect("t3");
    })
    .await
    .expect("transfer timeout");

    conn.close(0u32.into(), b"done");
    quinn_ep.wait_idle().await;
    timeout(Duration::from_secs(10), server_task)
        .await
        .expect("server join timeout")
        .expect("server task");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_security_negative_checks() {
    // 1. Untrusted CA: server uses cert A, client trusts only cert B.
    let (cert_a, key_a) = generate_self_signed_cert(&["localhost"]);
    let (cert_b, _) = generate_self_signed_cert(&["localhost"]);

    let quinn_server_cfg =
        make_quinn_server_config(cert_a.clone(), key_a, vec![INTEROP_ALPN.to_vec()]);
    let quinn_ep = quinn::Endpoint::server(quinn_server_cfg, "127.0.0.1:0".parse().unwrap())
        .expect("quinn server");
    let server_addr = quinn_ep.local_addr().unwrap();

    // Case 1: Untrusted cert
    let cfg = EndpointConfig {
        client_tls: Some(
            build_client_config_with_roots(&[cert_b], vec![INTEROP_ALPN.to_vec()])
                .expect("client tls"),
        ),
        handshake_timeout: Duration::from_secs(3),
        ..EndpointConfig::default()
    };
    let client_ep = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind");
    let err = client_ep
        .connect_with_server_name(server_addr, "localhost")
        .await
        .expect_err("untrusted cert MUST fail handshake");
    assert!(
        matches!(
            err.kind(),
            std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::InvalidData
        ),
        "unexpected error for untrusted cert: {err:?}"
    );

    // Case 2: Wrong SNI / hostname mismatch
    let cfg2 = EndpointConfig {
        client_tls: Some(
            build_client_config_with_roots(
                std::slice::from_ref(&cert_a),
                vec![INTEROP_ALPN.to_vec()],
            )
            .expect("client tls"),
        ),
        handshake_timeout: Duration::from_secs(3),
        ..EndpointConfig::default()
    };
    let client_ep2 = Endpoint::bind_with_config("127.0.0.1:0", cfg2).await.expect("bind");
    let err2 = client_ep2
        .connect_with_server_name(server_addr, "wrong.example.com")
        .await
        .expect_err("wrong SNI MUST fail handshake");
    assert!(
        matches!(
            err2.kind(),
            std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::InvalidData
        ),
        "unexpected error for wrong SNI: {err2:?}"
    );

    // Case 3: ALPN mismatch (server supports "spate", client only offers "h3")
    let cfg3 = EndpointConfig {
        client_tls: Some(
            build_client_config_with_roots(&[cert_a], vec![b"h3".to_vec()]).expect("client tls"),
        ),
        handshake_timeout: Duration::from_secs(3),
        ..EndpointConfig::default()
    };
    let client_ep3 = Endpoint::bind_with_config("127.0.0.1:0", cfg3).await.expect("bind");
    let err3 = client_ep3
        .connect_with_server_name(server_addr, "localhost")
        .await
        .expect_err("ALPN mismatch MUST fail handshake");
    assert!(
        matches!(
            err3.kind(),
            std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::InvalidData
        ),
        "unexpected error for ALPN mismatch: {err3:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn weak_net_proxy_interop() {
    // 50ms RTT (25ms one-way), 1472B MTU, 5% packet loss.
    let (cert, key) = generate_self_signed_cert(&["localhost"]);
    let quinn_server_cfg = make_quinn_server_config(cert.clone(), key, vec![INTEROP_ALPN.to_vec()]);
    let quinn_ep = quinn::Endpoint::server(quinn_server_cfg, "127.0.0.1:0".parse().unwrap())
        .expect("quinn server");
    let server_addr = quinn_ep.local_addr().unwrap();

    let (proxy_addr, proxy_handle) =
        spawn_udp_proxy(server_addr, Duration::from_millis(25), 1472, 0.05, None).await;

    let payload = deterministic_payload(707, 256 * 1024);
    let expected_hash = sha256_bytes(&payload);

    let server_task = tokio::spawn(async move {
        let incoming = timeout(Duration::from_secs(15), quinn_ep.accept())
            .await
            .expect("accept timeout")
            .expect("incoming");
        let conn =
            timeout(Duration::from_secs(15), incoming).await.expect("hs timeout").expect("hs");
        let (mut send, mut recv) = timeout(Duration::from_secs(15), conn.accept_bi())
            .await
            .expect("accept_bi timeout")
            .expect("accept_bi");
        let data = recv.read_to_end(1024 * 1024).await.expect("read");
        send.write_all(&data).await.expect("write");
        send.finish().expect("finish");
        let _ = timeout(Duration::from_secs(10), send.stopped()).await;
    });

    let cfg = EndpointConfig {
        client_tls: Some(
            build_client_config_with_roots(&[cert], vec![INTEROP_ALPN.to_vec()])
                .expect("client tls"),
        ),
        ..EndpointConfig::default()
    };
    let client_ep = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("bind");
    let conn = timeout(
        Duration::from_secs(15),
        client_ep.connect_with_server_name(proxy_addr, "localhost"),
    )
    .await
    .expect("connect timeout")
    .expect("connect");

    let (mut recv, mut send) = conn.open_bi().await.expect("open_bi").into_split();
    send.write_all(&payload).await.expect("write");
    send.shutdown().await.expect("shutdown");
    let mut out = Vec::with_capacity(payload.len());
    timeout(Duration::from_secs(30), recv.read_to_end(&mut out))
        .await
        .expect("read timeout")
        .expect("read");
    assert_eq!(out.len(), payload.len());
    assert_eq!(sha256_bytes(&out), expected_hash);

    conn.close(0, b"done".as_slice()).await.expect("close");
    let _ = timeout(Duration::from_secs(10), server_task).await;
    proxy_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connection_migration_interop() {
    // quinn Client -> Spate Server: client migrates to a new local UDP socket mid-connection,
    // triggering PATH_CHALLENGE / PATH_RESPONSE and continuing stream transfer seamlessly.
    let (cert, key_der) = generate_self_signed_cert(&["localhost"]);
    let server_tls =
        build_server_config_from_der(vec![cert.clone()], key_der, vec![INTEROP_ALPN.to_vec()])
            .expect("server tls");
    let cfg = EndpointConfig { server_tls: Some(server_tls), ..EndpointConfig::default() };
    let spate_ep = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.expect("spate bind");
    let server_addr = spate_ep.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let conn = timeout(Duration::from_secs(10), spate_ep.accept())
            .await
            .expect("accept timeout")
            .expect("accept");
        for _ in 0..2 {
            let (mut recv, mut send) = timeout(Duration::from_secs(10), conn.accept_bi())
                .await
                .expect("accept_bi timeout")
                .expect("accept_bi")
                .into_split();
            let mut data = Vec::new();
            recv.read_to_end(&mut data).await.expect("read");
            send.write_all(&data).await.expect("write");
            send.shutdown().await.expect("shutdown");
        }
        conn.flush().await.expect("flush");
    });

    let quinn_client_cfg = make_quinn_client_config(cert, vec![INTEROP_ALPN.to_vec()]);
    let mut quinn_ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).expect("quinn");
    quinn_ep.set_default_client_config(quinn_client_cfg);
    let old_addr = quinn_ep.local_addr().unwrap();

    let conn =
        timeout(Duration::from_secs(10), quinn_ep.connect(server_addr, "localhost").unwrap())
            .await
            .expect("connect timeout")
            .expect("connect");

    // Stream 1 before migration
    let (mut s1, mut r1) = conn.open_bi().await.expect("open_bi 1");
    s1.write_all(b"before-migration").await.expect("write 1");
    s1.finish().expect("finish 1");
    let out1 = r1.read_to_end(1024).await.expect("read 1");
    assert_eq!(out1, b"before-migration");

    // Migrate quinn endpoint to a brand-new local UDP port
    let new_std_sock = std::net::UdpSocket::bind("127.0.0.1:0").expect("new sock");
    let new_addr = new_std_sock.local_addr().unwrap();
    assert_ne!(old_addr.port(), new_addr.port());
    quinn_ep.rebind(new_std_sock).expect("quinn rebind");

    // Stream 2 after migration (Spate server detects address change and runs PATH_CHALLENGE/RESPONSE)
    let payload2 = deterministic_payload(808, 64 * 1024);
    let expected_hash2 = sha256_bytes(&payload2);
    let (mut s2, mut r2) = conn.open_bi().await.expect("open_bi 2");
    s2.write_all(&payload2).await.expect("write 2");
    s2.finish().expect("finish 2");
    let out2 = timeout(Duration::from_secs(10), r2.read_to_end(256 * 1024))
        .await
        .expect("read 2 timeout")
        .expect("read 2");
    assert_eq!(sha256_bytes(&out2), expected_hash2);

    conn.close(0u32.into(), b"migrated-ok");
    let _ = timeout(Duration::from_secs(10), server_task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spate_to_spate_default_wire_sniffer() {
    // Verifies that Spate <-> Spate default path uses genuine RFC 9000/9001 QUIC v1 wire format
    // (Client Initial Long Header Version 0x00000001 >= 1200B, encrypted 1-RTT Short Header with
    // Shannon entropy > 7.8 bits/byte and no plaintext leakage).
    let server_ep = Endpoint::bind("127.0.0.1:0").await.expect("spate server");
    let server_addr = server_ep.local_addr().unwrap();

    let captured: CapturedPackets = Arc::new(Mutex::new(Vec::new()));
    let (proxy_addr, proxy_handle) =
        spawn_udp_proxy(server_addr, Duration::ZERO, 65535, 0.0, Some(captured.clone())).await;

    let marker = b"SPATE_PLAINTEXT_CANARY_DO_NOT_LEAK_0123456789ABCDEF";
    let mut payload = Vec::with_capacity(64 * 1024);
    while payload.len() < 64 * 1024 {
        payload.extend_from_slice(marker);
    }
    let expected_hash = sha256_bytes(&payload);

    let server_task = tokio::spawn(async move {
        let conn = timeout(Duration::from_secs(10), server_ep.accept())
            .await
            .expect("accept timeout")
            .expect("accept");
        let (mut recv, mut send) = conn.accept_bi().await.expect("accept_bi").into_split();
        let mut data = Vec::new();
        recv.read_to_end(&mut data).await.expect("read");
        send.write_all(&data).await.expect("write");
        send.shutdown().await.expect("shutdown");
        let _ = conn.flush().await;
    });

    let client_ep = Endpoint::bind("127.0.0.1:0").await.expect("spate client");
    let conn = timeout(Duration::from_secs(10), client_ep.connect(proxy_addr, 0x51A7_E001))
        .await
        .expect("connect timeout")
        .expect("connect");
    let (mut recv, mut send) = conn.open_bi().await.expect("open_bi").into_split();
    send.write_all(&payload).await.expect("write");
    send.shutdown().await.expect("shutdown");
    let mut out = Vec::new();
    recv.read_to_end(&mut out).await.expect("read");
    assert_eq!(sha256_bytes(&out), expected_hash);
    conn.flush().await.expect("flush");
    conn.close(0, b"done".as_slice()).await.expect("close");
    let _ = timeout(Duration::from_secs(10), server_task).await;
    proxy_handle.abort();

    let pkts = captured.lock().unwrap();
    assert!(!pkts.is_empty(), "must capture UDP packets");

    // 1. First client-to-server datagram MUST be RFC 9000 QUIC v1 Initial Long Header >= 1200B.
    let first_c2s =
        pkts.iter().find(|(is_c2s, _)| *is_c2s).map(|(_, p)| p).expect("first c2s packet");
    assert!(
        first_c2s.len() >= 1200,
        "Client Initial datagram must be >= 1200B, got {}",
        first_c2s.len()
    );
    assert_ne!(first_c2s[0] & 0x80, 0, "First packet must be QUIC Long Header");
    assert_eq!(
        u32::from_be_bytes(first_c2s[1..5].try_into().unwrap()),
        0x0000_0001,
        "QUIC version must be 0x00000001 (RFC 9000 v1)"
    );

    // 2. Collect 1-RTT Short Header packets (first bit 0, fixed bit 1 => (b0 & 0xC0) == 0x40).
    let mut short_ciphertext = Vec::new();
    for (_, p) in pkts.iter() {
        assert!(
            !p.windows(marker.len()).any(|w| w == marker),
            "Plaintext canary leaked on the wire!"
        );
        if p.len() > 20 && (p[0] & 0xC0) == 0x40 {
            short_ciphertext.extend_from_slice(&p[12..]);
        }
    }
    assert!(
        short_ciphertext.len() >= 32 * 1024,
        "expected >= 32 KiB of 1-RTT Short Header ciphertext, got {}",
        short_ciphertext.len()
    );
    let entropy = shannon_entropy(&short_ciphertext);
    assert!(
        entropy > 7.8,
        "1-RTT ciphertext Shannon entropy must be > 7.8 bits/byte, got {entropy:.4}"
    );
}
