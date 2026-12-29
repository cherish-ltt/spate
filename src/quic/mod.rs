//! Standard QUIC v1 (RFC 9000 / RFC 9001) wire format, transport parameters, TLS 1.3 handshake,
//! and packet protection primitives built on `rustls::quic`.

pub(crate) mod crypto_space;
pub(crate) mod frame;
pub(crate) mod packet;
pub(crate) mod tls;
pub(crate) mod transport_params;
pub(crate) mod varint;

pub use tls::{
    DEFAULT_ALPN_H3, DEFAULT_ALPN_SPATE, build_client_config_with_roots,
    build_server_config_from_der, default_client_tls_config, default_dev_cert_der,
    default_server_tls_config,
};
