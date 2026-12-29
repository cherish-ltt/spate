//! High-throughput, zero-copy standard **QUIC v1**
//! ([RFC 9000](https://www.rfc-editor.org/rfc/rfc9000),
//! [RFC 9001](https://www.rfc-editor.org/rfc/rfc9001),
//! [RFC 9002](https://www.rfc-editor.org/rfc/rfc9002)) reliable UDP stream transport library
//! built on [`tokio`].
//!
//! `spate-udp` speaks standard QUIC v1 with mandatory **TLS 1.3** encryption (`rustls` +
//! `aws-lc-rs` hardware-accelerated AEAD and Header Protection) and interoperates bidirectionally
//! with standard QUIC implementations such as `quinn`. Under the hood it pairs **BBRv2**
//! congestion control, RFC 8899 DPLPMTUD, cross-platform batched UDP I/O, and a **bounded elastic
//! global memory pool** (`global_buffer_bytes`) to keep tail latency and memory usage predictable
//! from single-connection high-BDP transfers to high-concurrency services.
//!
//! # Key Capabilities
//!
//! - **Standard QUIC v1 & TLS 1.3**: Full RFC 9000 / 9001 / 9002 wire format, ALPN negotiation,
//!   1-RTT key updates, and `quinn` interoperability. Zero-config development self-signed
//!   certificates work out of the box, while production DER certificate helpers
//!   ([`Endpoint::server_with_cert_der`], [`Endpoint::client_with_root_certs_der`],
//!   [`EndpointConfig::with_server_cert_der`], [`EndpointConfig::with_client_root_certs_der`])
//!   remove `rustls` boilerplate.
//! - **BBRv2 Congestion Control & Adaptive Recovery**: Monotonic packet numbers with EWMA
//!   RTT/RTO estimation, RACK-TLP fast loss detection, lazy PTO timers, and pacing.
//! - **Multiplexed Bi/Uni Streams**: Open RFC 9000 streams without manual stream-ID math via
//!   [`Connection::open_bi`] / [`Connection::open_uni`] and accept them via
//!   [`Connection::accept_bi`] / [`Connection::accept_uni`]. Each [`Stream`] implements
//!   [`tokio::io::AsyncRead`] and [`tokio::io::AsyncWrite`] and splits cleanly via
//!   [`Stream::into_split`].
//! - **Bounded Elastic Memory Pool & Presets**: [`EndpointConfig`] enforces a strict global
//!   `global_buffer_bytes` budget shared dynamically across active connections, with ready-to-use
//!   presets ([`EndpointConfig::wan_default`], [`EndpointConfig::low_latency`],
//!   [`EndpointConfig::high_throughput`], [`EndpointConfig::memory_constrained`]) and fluent
//!   `with_*` builders.
//! - **RFC 8899 DPLPMTUD & Connected-UDP Fast Path**: Starts safely within standard Internet MTUs
//!   and probes upward when supported by the path; client-only endpoints connect their UDP socket
//!   on the first outbound connection to bypass per-packet kernel route lookups.
//! - **Connection Migration & Lock-Free Telemetry**: Client sockets can migrate mid-connection
//!   via [`Connection::migrate`] alongside lock-free [`ConnectionStats`] and [`EndpointStats`].
//!
//! # Quick Start
//!
//! Start a QUIC v1 server with [`Endpoint::server`] and a client with [`Endpoint::client`],
//! connect via [`Endpoint::connect_addr`], and open a bidirectional stream with
//! [`Connection::open_bi`]—no manual connection IDs or stream-ID bit math required. Keep the
//! server endpoint and connection alive until the client's [`Connection::flush`] completes so
//! delayed acknowledgements are not dropped prematurely:
//!
//! ```rust
//! use spate_udp::Endpoint;
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let server = Endpoint::server("127.0.0.1:0").await?;
//!     let server_addr = server.local_addr()?;
//!
//!     let server_task = tokio::spawn(async move {
//!         let conn = server.accept().await.expect("accept connection");
//!         let mut stream = conn.accept_bi().await.expect("accept stream");
//!         let mut buf = Vec::new();
//!         stream.read_to_end(&mut buf).await.unwrap();
//!         (server, conn, stream, buf)
//!     });
//!
//!     let client = Endpoint::client().await?;
//!     let conn = client.connect_addr(server_addr).await?;
//!     let mut stream = conn.open_bi().await?;
//!     stream.write_all(b"hello spate").await?;
//!     stream.finish().await?;
//!     conn.flush().await?;
//!     conn.close(0, b"done".as_slice()).await?;
//!     client.close().await;
//!
//!     let (server, _srv_conn, _srv_stream, received) = server_task.await.unwrap();
//!     assert_eq!(received, b"hello spate");
//!     server.close().await;
//!     Ok(())
//! }
//! ```
//!
//! > **Single-peer client note**: On a client-only [`Endpoint`], the first outbound connection
//! > connects the underlying socket directly to that remote peer for maximum throughput. If a
//! > client needs to talk to multiple distinct remote servers simultaneously, create a separate
//! > [`Endpoint`] per remote peer.
//!
//! # Presets, Fluent Builder & Production TLS
//!
//! Pick a workload preset ([`EndpointConfig::wan_default`], [`EndpointConfig::low_latency`],
//! [`EndpointConfig::high_throughput`], or [`EndpointConfig::memory_constrained`]) and refine it
//! with fluent `with_*` builders. For production deployments, supply DER certificates directly
//! via [`EndpointConfig::with_server_cert_der`] / [`EndpointConfig::with_client_root_certs_der`]
//! or the one-call [`Endpoint::server_with_cert_der`] / [`Endpoint::client_with_root_certs_der`]
//! constructors:
//!
//! ```rust
//! use std::time::Duration;
//!
//! use spate_udp::{Endpoint, EndpointConfig, default_dev_cert_der};
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let server_cfg = EndpointConfig::low_latency()
//!         .with_alpn_protocols([b"my-rpc"])
//!         .with_idle_timeout(Some(Duration::from_secs(15)))
//!         .with_keep_alive_interval(Some(Duration::from_secs(5)));
//!     let client_cfg = EndpointConfig::low_latency()
//!         .with_alpn_protocols([b"my-rpc"])
//!         .with_server_name("localhost")
//!         .with_client_root_certs_der(&[default_dev_cert_der()])?;
//!
//!     let server = Endpoint::server_with_config("127.0.0.1:0", server_cfg).await?;
//!     let server_addr = server.local_addr()?;
//!     let client = Endpoint::client_with_config(client_cfg).await?;
//!
//!     let server_task = tokio::spawn(async move {
//!         let conn = server.accept().await.expect("accept connection");
//!         assert_eq!(conn.alpn_protocol().as_deref(), Some(b"my-rpc".as_slice()));
//!         let mut uni = conn.accept_uni().await.expect("accept uni stream");
//!         let mut buf = Vec::new();
//!         uni.read_to_end(&mut buf).await.unwrap();
//!         (server, conn, buf)
//!     });
//!
//!     let conn = client.connect_addr(server_addr).await?;
//!     assert_eq!(conn.alpn_protocol().as_deref(), Some(b"my-rpc".as_slice()));
//!     let mut send = conn.open_uni().await?;
//!     send.write_all(b"rpc-event").await?;
//!     send.finish().await?;
//!     conn.flush().await?;
//!     conn.close(0, b"ok".as_slice()).await?;
//!     client.close().await;
//!
//!     let (server, _srv_conn, received) = server_task.await.unwrap();
//!     assert_eq!(received, b"rpc-event");
//!     server.close().await;
//!     Ok(())
//! }
//! ```
//!
//! # 同一条流的并发读写
//!
//! [`Stream::into_split`] 按读、写顺序返回 [`RecvStream`] 和 [`SendStream`]，可分别移到
//! 不同任务，不需要用互斥锁包裹整条流。丢弃读半部会请求对端停止发送；丢弃写半部
//! 会自动补发 FIN。显式调用 [`SendStream::finish`] 可检查提交错误，等待对端确认
//! 则用 [`Connection::flush`]。使用半部期间仍需持有连接和端点。
//!
//! ```rust
//! use spate_udp::{Endpoint, RecvStream, SendStream};
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> std::io::Result<()> {
//!     let server = Endpoint::server("127.0.0.1:0").await?;
//!     let client = Endpoint::client().await?;
//!     let conn = client.connect_addr(server.local_addr()?).await?;
//!     let (mut recv, mut send): (RecvStream, SendStream) = conn.open_bi().await?.into_split();
//!     let writer = tokio::spawn(async move {
//!         send.write_all(b"ping").await?;
//!         send.finish().await
//!     });
//!
//!     let peer = server.accept().await.unwrap();
//!     let mut stream = peer.accept_bi().await.unwrap();
//!     let mut reply = Vec::new();
//!     let echo = async {
//!         let mut request = Vec::new();
//!         stream.read_to_end(&mut request).await?;
//!         stream.write_all(&request).await?;
//!         stream.finish().await
//!     };
//!     tokio::try_join!(recv.read_to_end(&mut reply), echo)?;
//!     writer.await.unwrap()?;
//!     tokio::try_join!(conn.flush(), peer.flush())?;
//!     assert_eq!(reply, b"ping");
//!     Ok(())
//! }
//! ```
//!
//! # Custom Configuration & Multiplexed Streams
//!
//! Tune transport limits with [`EndpointConfig`], open multiple concurrent streams on a single
//! connection via [`Connection::open_bi`], and inspect real-time metrics via [`Connection::stats`]:
//!
//! ```rust
//! use std::time::Duration;
//!
//! use spate_udp::{CloseInfo, Endpoint, EndpointConfig};
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let cfg = EndpointConfig::wan_default()
//!         .with_idle_timeout(Some(Duration::from_secs(10)))
//!         .with_keep_alive_interval(Some(Duration::from_secs(3)))
//!         .with_max_concurrent_streams(64);
//!
//!     let server = Endpoint::server_with_config("127.0.0.1:0", cfg.clone()).await?;
//!     let server_addr = server.local_addr()?;
//!     let client = Endpoint::client_with_config(cfg).await?;
//!
//!     let server_task = tokio::spawn(async move {
//!         let srv_conn = server.accept().await.expect("accept connection");
//!         let mut out = Vec::new();
//!         let mut streams = Vec::new();
//!         for _ in 0..2 {
//!             let mut stream = srv_conn.accept_bi().await.expect("accept stream");
//!             let mut data = Vec::new();
//!             stream.read_to_end(&mut data).await.unwrap();
//!             out.push((stream.stream_id(), data));
//!             streams.push(stream);
//!         }
//!         out.sort_by_key(|(id, _)| *id);
//!         (server, srv_conn, streams, out)
//!     });
//!
//!     let conn = client.connect_addr(server_addr).await?;
//!     let mut s1 = conn.open_bi().await?;
//!     let mut s2 = conn.open_bi().await?;
//!     let (id1, id2) = (s1.stream_id(), s2.stream_id());
//!
//!     let (r1, r2) = tokio::join!(s1.write_all(b"stream-one"), s2.write_all(b"stream-two"));
//!     r1?;
//!     r2?;
//!     s1.finish().await?;
//!     s2.finish().await?;
//!     conn.flush().await?;
//!
//!     let stats = conn.stats();
//!     assert!(stats.packets_sent > 0);
//!     assert!(stats.bytes_sent > 0);
//!
//!     assert_eq!(conn.close_reason(), None);
//!     conn.close(0, b"ok".as_slice()).await?;
//!     let info = tokio::time::timeout(Duration::from_secs(2), conn.closed()).await.unwrap();
//!     assert!(matches!(info, CloseInfo::Local { error_code: 0, .. }));
//!     assert_eq!(conn.close_reason(), Some(info));
//!     client.close().await;
//!
//!     let (server, _srv_conn, _srv_streams, results) = server_task.await.unwrap();
//!     assert_eq!(
//!         results,
//!         vec![(id1, b"stream-one".to_vec()), (id2, b"stream-two".to_vec())]
//!     );
//!     server.close().await;
//!     Ok(())
//! }
//! ```
//!
//! # Connection Migration
//!
//! A client can switch its local UDP socket mid-stream with [`Connection::migrate`], and the
//! server seamlessly updates its peer address:
//!
//! ```rust
//! use spate_udp::{Endpoint, EndpointConfig};
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let cfg = EndpointConfig::wan_default().with_log_migrations(false);
//!     let server = Endpoint::server_with_config("127.0.0.1:0", cfg.clone()).await?;
//!     let server_addr = server.local_addr()?;
//!     let client = Endpoint::client_with_config(cfg).await?;
//!
//!     let server_task = tokio::spawn(async move {
//!         let srv_conn = server.accept().await.expect("accept connection");
//!         let mut stream = srv_conn.accept_bi().await.expect("accept stream");
//!         let mut data = Vec::new();
//!         stream.read_to_end(&mut data).await.unwrap();
//!         let peer = srv_conn.peer_addr();
//!         let migrations = srv_conn.stats().migrations;
//!         (server, srv_conn, stream, data, peer, migrations)
//!     });
//!
//!     let conn = client.connect_addr(server_addr).await?;
//!     let mut stream = conn.open_bi().await?;
//!     stream.write_all(b"before-").await?;
//!     conn.flush().await?;
//!
//!     let new_addr = conn.migrate("127.0.0.1:0".parse().unwrap()).await?;
//!     stream.write_all(b"after-migration").await?;
//!     stream.finish().await?;
//!     conn.flush().await?;
//!     conn.close(0, b"migrated".as_slice()).await?;
//!     client.close().await;
//!
//!     let (server, _srv_conn, _srv_stream, received, observed_peer, migrations) =
//!         server_task.await.unwrap();
//!     assert_eq!(received, b"before-after-migration");
//!     assert_eq!(observed_peer, new_addr);
//!     assert!(migrations >= 1);
//!     server.close().await;
//!     Ok(())
//! }
//! ```
//!
//! # Application Framing, Queues, and Backpressure
//!
//! [`Stream`] is a raw byte stream, not a message transport. Data read from it is delivered as
//! transport chunks; read boundaries may merge or split application messages, so applications
//! must implement their own framing (for example, length-prefixed frames).
//!
//! Receive flow control is byte-based and advances as soon as bytes are read from a [`Stream`].
//! Spate cannot observe downstream application queues: reading data into a bounded queue and then
//! dropping messages when it is full causes permanent loss because the transport bytes were
//! already acknowledged and the receive window was already advanced. To apply real backpressure,
//! stop reading from the stream while the downstream queue is full (await queue capacity before
//! reading the next frame). For many tiny messages, batch them into larger frames on the sender or
//! add application-level per-message credits; byte-based windows do not bound message chunk count.

mod budget;
/// Connection actor, reliability/congestion state machine ([`ReliabilityState`](connection::ReliabilityState)),
/// [`Connection`], and [`ConnectionStats`].
pub mod connection;
/// UDP demultiplexer, [`Endpoint`], [`EndpointConfig`], and [`OutboundFilter`].
pub mod endpoint;
/// Zero-copy binary wire codec ([`Packet`], [`PacketHeader`], [`Frame`], and [`ProtocolError`]).
pub mod protocol;
/// Standard QUIC v1 (RFC 9000 / RFC 9001) wire engine and TLS 1.3 helpers.
pub mod quic;
/// 双向流 [`Stream`]、自有读写半部 [`RecvStream`] / [`SendStream`] 和乱序重组缓冲
/// [`StreamRecvBuffer`](stream::StreamRecvBuffer)。
pub mod stream;
mod udp_batch;

pub use connection::{CloseInfo, Connection, ConnectionStats, FecMode};
pub use endpoint::{Endpoint, EndpointConfig, EndpointStats, OutboundFilter};
pub use protocol::{Frame, Packet, PacketHeader, ProtocolError};
pub use quic::{
    DEFAULT_ALPN_H3, DEFAULT_ALPN_SPATE, build_client_config_with_roots,
    build_server_config_from_der, default_client_tls_config, default_dev_cert_der,
    default_server_tls_config,
};
pub use rustls::{ClientConfig as TlsClientConfig, ServerConfig as TlsServerConfig};
pub use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
pub use stream::{RecvStream, SendStream, Stream};
