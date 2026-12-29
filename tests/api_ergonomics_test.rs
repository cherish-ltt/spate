use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use spate_udp::{
    CertificateDer, DEFAULT_ALPN_H3, DEFAULT_ALPN_SPATE, Endpoint, EndpointConfig, FecMode,
    PrivateKeyDer, PrivatePkcs8KeyDer, TlsClientConfig, TlsServerConfig,
    build_client_config_with_roots, build_server_config_from_der, default_client_tls_config,
    default_dev_cert_der, default_server_tls_config,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn generate_test_cert(san: &str) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let certified =
        rcgen::generate_simple_self_signed(vec![san.to_owned()]).expect("generate test cert");
    let cert_der: CertificateDer<'static> = certified.cert.der().clone().into_owned();
    let key_der =
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der()));
    (cert_der, key_der)
}

#[test]
fn endpoint_config_presets_are_valid_and_bounded() {
    let default_cfg = EndpointConfig::default();
    let wan = EndpointConfig::wan_default();
    assert!(wan.validate().is_ok());
    assert_eq!(wan.global_buffer_bytes, default_cfg.global_buffer_bytes);
    assert_eq!(wan.ack_delay, default_cfg.ack_delay);
    assert_eq!(wan.initial_cwnd_bytes, default_cfg.initial_cwnd_bytes);

    let low_lat = EndpointConfig::low_latency();
    assert!(low_lat.validate().is_ok());
    assert!(low_lat.ack_delay < wan.ack_delay);
    assert!(low_lat.ack_batch_threshold < wan.ack_batch_threshold);
    assert_eq!(low_lat.fast_loss_threshold, Some(3));
    assert!(low_lat.keep_alive_interval.is_some());
    assert_eq!(low_lat.global_buffer_bytes, 256 * 1024 * 1024);

    let high_tput = EndpointConfig::high_throughput();
    assert!(high_tput.validate().is_ok());
    assert!(high_tput.initial_cwnd_bytes > wan.initial_cwnd_bytes);
    assert_eq!(high_tput.global_buffer_bytes, 512 * 1024 * 1024);
    assert_eq!(high_tput.single_conn_budget_ratio, 80);

    let constrained_16m = EndpointConfig::memory_constrained(16 * 1024 * 1024);
    assert!(constrained_16m.validate().is_ok());
    assert_eq!(constrained_16m.global_buffer_bytes, 16 * 1024 * 1024);
    assert_eq!(constrained_16m.max_connections, 128);
    assert_eq!(constrained_16m.max_concurrent_streams, 64);

    let constrained_min = EndpointConfig::memory_constrained(128 * 1024);
    assert!(constrained_min.validate().is_ok());
    assert_eq!(constrained_min.max_connections, 1);

    let constrained_too_small = EndpointConfig::memory_constrained(64 * 1024);
    assert_eq!(constrained_too_small.validate().unwrap_err().kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn endpoint_config_fluent_builders_update_fields_and_validate() {
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_clone = seen.clone();
    let srv_tls: Arc<TlsServerConfig> = default_server_tls_config();
    let cli_tls: Arc<TlsClientConfig> = default_client_tls_config();

    let cfg = EndpointConfig::wan_default()
        .with_alpn_protocols([DEFAULT_ALPN_SPATE, DEFAULT_ALPN_H3])
        .with_server_tls(srv_tls)
        .with_client_tls(cli_tls)
        .with_server_name("svc.internal")
        .with_global_buffer_bytes(64 * 1024 * 1024)
        .with_max_connections(128)
        .with_max_concurrent_streams(32)
        .with_max_accept_backlog(64)
        .with_max_conn_recv_bytes(Some(4 * 1024 * 1024))
        .with_max_send_buffer_bytes(Some(4 * 1024 * 1024))
        .with_max_inflight_bytes(Some(2 * 1024 * 1024))
        .with_idle_timeout(Some(Duration::from_secs(20)))
        .with_keep_alive_interval(Some(Duration::from_secs(5)))
        .with_handshake_timeout(Duration::from_secs(8))
        .with_fec_mode(FecMode::Off)
        .with_log_migrations(true)
        .with_outbound_filter(Arc::new(move |_, _| {
            seen_clone.fetch_add(1, Ordering::Relaxed);
            true
        }));

    assert!(cfg.validate().is_ok());
    assert_eq!(cfg.alpn_protocols, vec![b"spate".to_vec(), b"h3".to_vec()]);
    assert!(cfg.server_tls.is_some());
    assert!(cfg.client_tls.is_some());
    assert_eq!(cfg.server_name, "svc.internal");
    assert_eq!(cfg.global_buffer_bytes, 64 * 1024 * 1024);
    assert_eq!(cfg.max_connections, 128);
    assert_eq!(cfg.max_concurrent_streams, 32);
    assert_eq!(cfg.max_accept_backlog, 64);
    assert_eq!(cfg.max_conn_recv_bytes, Some(4 * 1024 * 1024));
    assert_eq!(cfg.max_send_buffer_bytes, Some(4 * 1024 * 1024));
    assert_eq!(cfg.max_inflight_bytes, Some(2 * 1024 * 1024));
    assert_eq!(cfg.idle_timeout, Some(Duration::from_secs(20)));
    assert_eq!(cfg.keep_alive_interval, Some(Duration::from_secs(5)));
    assert_eq!(cfg.handshake_timeout, Duration::from_secs(8));
    assert_eq!(cfg.fec_mode, FecMode::Off);
    assert!(cfg.log_migrations);
    assert!(cfg.outbound_filter.is_some());
    assert_eq!(seen.load(Ordering::Relaxed), 0);

    let zero_hs = EndpointConfig::wan_default().with_handshake_timeout(Duration::ZERO);
    assert_eq!(zero_hs.validate().unwrap_err().kind(), io::ErrorKind::InvalidInput);
}

#[tokio::test]
async fn endpoint_zero_magic_id_client_server_bi_and_uni_roundtrip() {
    let server = Endpoint::server("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = Endpoint::client().await.unwrap();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept conn");
        let mut bi = conn.accept_bi().await.expect("accept bi");
        let mut bi_req = Vec::new();
        bi.read_to_end(&mut bi_req).await.unwrap();
        bi.write_all(b"bi-reply").await.unwrap();
        bi.finish().await.unwrap();

        let mut uni = conn.accept_uni().await.expect("accept uni");
        let mut uni_msg = Vec::new();
        uni.read_to_end(&mut uni_msg).await.unwrap();

        conn.flush().await.unwrap();
        (server, conn, bi_req, uni_msg)
    });

    let conn = client.connect_addr(server_addr).await.unwrap();
    let mut bi = conn.open_bi().await.unwrap();
    bi.write_all(b"bi-hello").await.unwrap();
    bi.finish().await.unwrap();
    let mut bi_reply = Vec::new();
    bi.read_to_end(&mut bi_reply).await.unwrap();
    assert_eq!(bi_reply, b"bi-reply");

    let mut uni = conn.open_uni().await.unwrap();
    uni.write_all(b"uni-event").await.unwrap();
    uni.finish().await.unwrap();
    conn.flush().await.unwrap();
    conn.close(0, b"done".as_slice()).await.unwrap();
    client.close().await;

    let (server, _srv_conn, bi_req, uni_msg) = server_task.await.unwrap();
    assert_eq!(bi_req, b"bi-hello");
    assert_eq!(uni_msg, b"uni-event");
    server.close().await;
}

#[tokio::test]
async fn production_der_tls_helpers_enforce_trust_and_alpn() {
    let (cert, key) = generate_test_cert("api.spate.test");
    let (other_cert, _) = generate_test_cert("other.spate.test");

    // 1. One-call Endpoint::server_with_cert_der + Endpoint::client_with_root_certs_der
    let server =
        Endpoint::server_with_cert_der("127.0.0.1:0", vec![cert.clone()], key).await.unwrap();
    let server_addr = server.local_addr().unwrap();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept tls conn");
        let mut stream = conn.accept_bi().await.expect("accept bi");
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        (server, conn, buf)
    });

    // Untrusted root must fail strict TLS 1.3 verification
    let bad_client =
        Endpoint::client_with_root_certs_der(&[other_cert], "api.spate.test").await.unwrap();
    assert!(bad_client.connect_addr(server_addr).await.is_err());
    bad_client.close().await;

    // Trusted root + matching SNI succeeds
    let client =
        Endpoint::client_with_root_certs_der(std::slice::from_ref(&cert), "api.spate.test")
            .await
            .unwrap();
    let conn = client.connect_addr(server_addr).await.unwrap();
    assert_eq!(conn.alpn_protocol().as_deref(), Some(DEFAULT_ALPN_SPATE));
    let mut stream = conn.open_bi().await.unwrap();
    stream.write_all(b"tls-verified").await.unwrap();
    stream.finish().await.unwrap();
    conn.flush().await.unwrap();
    conn.close(0, b"ok".as_slice()).await.unwrap();
    client.close().await;

    let (server, _srv_conn, received) = server_task.await.unwrap();
    assert_eq!(received, b"tls-verified");
    server.close().await;
}

#[tokio::test]
async fn presets_with_builder_der_tls_and_custom_alpn_end_to_end() {
    let (cert, key) = generate_test_cert("rpc.spate.test");
    let server_cfg = EndpointConfig::memory_constrained(8 * 1024 * 1024)
        .with_alpn_protocols([b"spate-rpc-v1"])
        .with_server_cert_der(vec![cert.clone()], key)
        .unwrap();
    let client_cfg = EndpointConfig::low_latency()
        .with_alpn_protocols([b"spate-rpc-v1"])
        .with_server_name("rpc.spate.test")
        .with_client_root_certs_der(&[cert])
        .unwrap();

    let server = Endpoint::server_with_config("127.0.0.1:0", server_cfg).await.unwrap();
    let server_addr = server.local_addr().unwrap();
    let client = Endpoint::client_with_config(client_cfg).await.unwrap();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept");
        assert_eq!(conn.alpn_protocol().as_deref(), Some(b"spate-rpc-v1".as_slice()));
        let mut s = conn.accept_bi().await.expect("accept bi");
        let mut buf = Vec::new();
        s.read_to_end(&mut buf).await.unwrap();
        (server, conn, buf)
    });

    let conn = client.connect_addr(server_addr).await.unwrap();
    assert_eq!(conn.alpn_protocol().as_deref(), Some(b"spate-rpc-v1".as_slice()));
    let mut s = conn.open_bi().await.unwrap();
    s.write_all(b"preset-payload").await.unwrap();
    s.finish().await.unwrap();
    conn.flush().await.unwrap();
    conn.close(0, b"done".as_slice()).await.unwrap();
    client.close().await;

    let (server, _srv_conn, received) = server_task.await.unwrap();
    assert_eq!(received, b"preset-payload");
    server.close().await;
}

#[test]
fn crate_root_tls_reexports_build_valid_configs() {
    let dev_cert = default_dev_cert_der();
    let client_tls =
        build_client_config_with_roots(std::slice::from_ref(&dev_cert), vec![b"h3".to_vec()])
            .unwrap();
    assert_eq!(client_tls.alpn_protocols, vec![b"h3".to_vec()]);

    let (cert, key) = generate_test_cert("reexport.test");
    let server_tls =
        build_server_config_from_der(vec![cert], key, vec![b"custom".to_vec()]).unwrap();
    assert_eq!(server_tls.alpn_protocols, vec![b"custom".to_vec()]);
}
