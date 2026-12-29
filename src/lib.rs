//! High-throughput, zero-copy reliable UDP stream transport library inspired by QUIC
//! ([RFC 9000](https://www.rfc-editor.org/rfc/rfc9000) and
//! [RFC 9002](https://www.rfc-editor.org/rfc/rfc9002)), built on [`tokio`].
//!
//! `spate-udp` keeps QUIC's core transport reliability and multiplexing primitives while omitting
//! TLS 1.3 handshake and variable-length integer encoding overhead for trusted low-latency
//! workloads such as internal RPC, telemetry pipelines, and real-time state sync.
//!
//! # Key Capabilities
//!
//! - **Monotonic Packet Numbers & Adaptive Recovery**: Strictly increasing packet numbers avoid
//!   retransmission ambiguity, paired with EWMA RTT/RTO estimation, dynamic lazy PTO timers,
//!   time- and packet-threshold fast loss detection, and non-congestive window retention.
//! - **Multiplexed Reliable Streams**: Multiple independent [`Stream`] instances share a single
//!   [`Connection`] and implement [`tokio::io::AsyncRead`] and [`tokio::io::AsyncWrite`] without
//!   cross-stream head-of-line blocking.
//! - **Zero-Copy Framing & Out-of-Order Reassembly**: Hand-written [`bytes`]-backed wire encoding
//!   and `BTreeMap<u64, Bytes>` stream reassembly with per-stream and per-connection byte receive
//!   windows and backpressure.
//! - **RFC 8899 DPLPMTUD**: Starts safely within standard Internet MTUs (`max_chunk_size = 1337`
//!   by default) and probes upward to `4096` / `9181` bytes when supported by the path.
//! - **Connected-UDP Client Fast Path**: First outbound [`Endpoint::connect`] connects the client
//!   UDP socket to bypass per-packet kernel route lookups.
//! - **CID-Based Connection Migration & Telemetry**: 64-bit connection IDs survive client address
//!   or socket changes via [`Connection::migrate`], alongside lock-free [`ConnectionStats`] /
//!   [`EndpointStats`].
//!
//! # Quick Start
//!
//! Bind a server and client [`Endpoint`], establish a [`Connection`] over loopback UDP, stream
//! data on stream `1`, and flush before closing. Keep the server endpoint and connection alive
//! until the client's `flush()` completes; dropping them aborts the connection actor and can drop
//! delayed acknowledgements before the client observes them:
//!
//! ```rust
//! use spate_udp::Endpoint;
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let server = Endpoint::bind("127.0.0.1:0").await?;
//!     let server_addr = server.local_addr()?;
//!
//!     let server_task = tokio::spawn(async move {
//!         let conn = server.accept().await.expect("accept connection");
//!         let mut stream = conn.accept_stream().await.expect("accept stream");
//!         let mut buf = Vec::new();
//!         stream.read_to_end(&mut buf).await.unwrap();
//!         (server, conn, stream, buf)
//!     });
//!
//!     let client = Endpoint::bind("127.0.0.1:0").await?;
//!     let conn = client.connect(server_addr, 1001).await?;
//!     let mut stream = conn.open_stream(0).await?;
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
//! > **Single-peer client note**: On a client-only [`Endpoint`], the first [`Endpoint::connect`]
//! > connects the underlying socket directly to that remote peer for maximum throughput. If a
//! > client needs to talk to multiple distinct remote servers simultaneously, create a separate
//! > [`Endpoint`] per remote peer.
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
//!     let server = Endpoint::bind("127.0.0.1:0").await?;
//!     let client = Endpoint::bind("127.0.0.1:0").await?;
//!     let conn = client.connect(server.local_addr()?, 1002).await?;
//!     let (mut recv, mut send): (RecvStream, SendStream) = conn.open_stream(0).await?.into_split();
//!     let writer = tokio::spawn(async move {
//!         send.write_all(b"ping").await?;
//!         send.finish().await
//!     });
//!
//!     let peer = server.accept().await.unwrap();
//!     let mut stream = peer.accept_stream().await.unwrap();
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
//! connection, and inspect real-time metrics via [`Connection::stats`]:
//!
//! ```rust
//! use std::time::Duration;
//!
//! use spate_udp::{CloseInfo, Endpoint, EndpointConfig};
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let cfg = EndpointConfig {
//!         max_chunk_size: 1337,
//!         idle_timeout: Some(Duration::from_secs(10)),
//!         keep_alive_interval: Some(Duration::from_secs(3)),
//!         log_migrations: false,
//!         ..EndpointConfig::default()
//!     };
//!
//!     let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await?;
//!     let server_addr = server.local_addr()?;
//!     let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await?;
//!
//!     let server_task = tokio::spawn(async move {
//!         let srv_conn = server.accept().await.expect("accept connection");
//!         let mut out = Vec::new();
//!         let mut streams = Vec::new();
//!         for _ in 0..2 {
//!             let mut stream = srv_conn.accept_stream().await.expect("accept stream");
//!             let mut data = Vec::new();
//!             stream.read_to_end(&mut data).await.unwrap();
//!             out.push((stream.stream_id(), data));
//!             streams.push(stream);
//!         }
//!         out.sort_by_key(|(id, _)| *id);
//!         (server, srv_conn, streams, out)
//!     });
//!
//!     let conn = client.connect(server_addr, 2002).await?;
//!     let mut s1 = conn.open_stream(0).await?;
//!     let mut s2 = conn.open_stream(4).await?;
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
//!         vec![(0, b"stream-one".to_vec()), (4, b"stream-two".to_vec())]
//!     );
//!     server.close().await;
//!     Ok(())
//! }
//! ```
//!
//! # Connection Migration
//!
//! A client can switch its local UDP socket mid-stream with [`Connection::migrate`] (keeping the
//! same 64-bit `CID`), and the server seamlessly updates its peer address:
//!
//! ```rust
//! use spate_udp::{Endpoint, EndpointConfig};
//! use tokio::io::{AsyncReadExt, AsyncWriteExt};
//!
//! #[tokio::main]
//! async fn main() -> std::io::Result<()> {
//!     let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
//!     let server = Endpoint::bind_with_config("127.0.0.1:0", cfg.clone()).await?;
//!     let server_addr = server.local_addr()?;
//!     let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await?;
//!
//!     let server_task = tokio::spawn(async move {
//!         let srv_conn = server.accept().await.expect("accept connection");
//!         let mut stream = srv_conn.accept_stream().await.expect("accept stream");
//!         let mut data = Vec::new();
//!         stream.read_to_end(&mut data).await.unwrap();
//!         let peer = srv_conn.peer_addr();
//!         let migrations = srv_conn.stats().migrations;
//!         (server, srv_conn, stream, data, peer, migrations)
//!     });
//!
//!     let conn = client.connect(server_addr, 3003).await?;
//!     let mut stream = conn.open_stream(0).await?;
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
pub use stream::{RecvStream, SendStream, Stream};
