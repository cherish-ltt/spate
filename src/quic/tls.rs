//! TLS 1.3 configuration helpers for QUIC v1 using `rustls` with `aws-lc-rs` hardware acceleration.

use std::io;
use std::sync::{Arc, LazyLock};

use rustls::crypto::CryptoProvider;
use rustls::crypto::aws_lc_rs::cipher_suite;
use rustls::version::TLS13;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

/// Default ALPN protocol identifier advertised by Spate endpoints.
pub const DEFAULT_ALPN_SPATE: &[u8] = b"spate";
/// Standard HTTP/3 ALPN protocol identifier.
pub const DEFAULT_ALPN_H3: &[u8] = b"h3";

/// Process-wide `CryptoProvider` with `TLS13_AES_128_GCM_SHA256` prioritized for hardware AES-NI /
/// ARMv8 Crypto acceleration on 1-RTT data paths.
pub(crate) fn quic_crypto_provider() -> Arc<CryptoProvider> {
    static PROVIDER: LazyLock<Arc<CryptoProvider>> = LazyLock::new(|| {
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        provider.cipher_suites = vec![
            cipher_suite::TLS13_AES_128_GCM_SHA256,
            cipher_suite::TLS13_AES_256_GCM_SHA384,
            cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
        ];
        Arc::new(provider)
    });
    PROVIDER.clone()
}

struct DefaultCertMaterial {
    cert_der: CertificateDer<'static>,
    key_der: Vec<u8>,
    server_config: Arc<ServerConfig>,
    client_config: Arc<ClientConfig>,
}

/// Lazily generated process-wide self-signed development certificate and TLS configs so
/// `Endpoint::bind` / `Endpoint::connect` remain zero-config and fast in tests and benchmarks.
static DEFAULT_TLS: LazyLock<DefaultCertMaterial> = LazyLock::new(|| {
    let certified = rcgen::generate_simple_self_signed(vec![
        "localhost".to_owned(),
        "127.0.0.1".to_owned(),
        "::1".to_owned(),
    ])
    .expect("generate default self-signed cert");
    let cert_der: CertificateDer<'static> = certified.cert.der().clone().into_owned();
    let key_der = certified.key_pair.serialize_der();
    let alpn = vec![DEFAULT_ALPN_SPATE.to_vec(), DEFAULT_ALPN_H3.to_vec()];
    let server_config = build_server_config_from_der(
        vec![cert_der.clone()],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der.clone())),
        alpn.clone(),
    )
    .expect("build default server TLS config");
    let client_config = build_client_config_with_roots(std::slice::from_ref(&cert_der), alpn)
        .expect("build default client TLS config");
    DefaultCertMaterial { cert_der, key_der, server_config, client_config }
});

/// Returns the DER-encoded self-signed development certificate used by
/// [`default_server_tls_config`] and [`default_client_tls_config`] in this process.
pub fn default_dev_cert_der() -> CertificateDer<'static> {
    DEFAULT_TLS.cert_der.clone()
}

/// Returns the process-wide default development [`ServerConfig`] (self-signed, ALPN `["spate", "h3"]`).
pub fn default_server_tls_config() -> Arc<ServerConfig> {
    DEFAULT_TLS.server_config.clone()
}

/// Returns the process-wide default development [`ClientConfig`] trusting the built-in self-signed
/// certificate (strict certificate verification enabled, ALPN `["spate", "h3"]`).
pub fn default_client_tls_config() -> Arc<ClientConfig> {
    DEFAULT_TLS.client_config.clone()
}

/// Builds a TLS 1.3 QUIC [`ServerConfig`] from DER-encoded certificate chain and private key.
pub fn build_server_config_from_der(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    alpn_protocols: Vec<Vec<u8>>,
) -> io::Result<Arc<ServerConfig>> {
    let mut cfg = ServerConfig::builder_with_provider(quic_crypto_provider())
        .with_protocol_versions(&[&TLS13])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    cfg.alpn_protocols = alpn_protocols;
    Ok(Arc::new(cfg))
}

/// Builds a TLS 1.3 QUIC [`ClientConfig`] trusting the provided root CA / self-signed certificates.
pub fn build_client_config_with_roots(
    roots: &[CertificateDer<'_>],
    alpn_protocols: Vec<Vec<u8>>,
) -> io::Result<Arc<ClientConfig>> {
    let mut store = RootCertStore::empty();
    for cert in roots {
        store
            .add(cert.clone().into_owned())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    }
    let mut cfg = ClientConfig::builder_with_provider(quic_crypto_provider())
        .with_protocol_versions(&[&TLS13])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?
        .with_root_certificates(store)
        .with_no_client_auth();
    cfg.alpn_protocols = alpn_protocols;
    Ok(Arc::new(cfg))
}

/// Builds a default server config with custom ALPN list using the process-wide dev certificate.
pub(crate) fn default_server_tls_with_alpn(alpn: Vec<Vec<u8>>) -> io::Result<Arc<ServerConfig>> {
    if alpn.len() == 2 && alpn[0] == DEFAULT_ALPN_SPATE && alpn[1] == DEFAULT_ALPN_H3 {
        return Ok(default_server_tls_config());
    }
    build_server_config_from_der(
        vec![DEFAULT_TLS.cert_der.clone()],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(DEFAULT_TLS.key_der.clone())),
        alpn,
    )
}

/// Builds a default client config with custom ALPN list trusting the process-wide dev certificate.
pub(crate) fn default_client_tls_with_alpn(alpn: Vec<Vec<u8>>) -> io::Result<Arc<ClientConfig>> {
    if alpn.len() == 2 && alpn[0] == DEFAULT_ALPN_SPATE && alpn[1] == DEFAULT_ALPN_H3 {
        return Ok(default_client_tls_config());
    }
    build_client_config_with_roots(std::slice::from_ref(&DEFAULT_TLS.cert_der), alpn)
}
