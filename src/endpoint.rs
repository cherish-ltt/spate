use std::cell::RefCell;
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;

use bytes::BytesMut;
use rustc_hash::FxHashMap;
use rustls::{ClientConfig, ServerConfig};
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::budget::{BudgetPool, RECV_CONN_FLOOR, SEND_CONN_FLOOR, broken_pipe, pool_split};
use crate::connection::{Connection, ConnectionIngress, FecMode, QuicRoleInit, spawn_connection};
use crate::protocol::{MAX_DATAGRAM_SIZE, Packet};
use crate::quic::packet::{
    self as qpkt, ConnectionId, LOCAL_CID_LEN, MIN_INITIAL_DATAGRAM_LEN, PacketType,
};
use crate::quic::tls::{
    DEFAULT_ALPN_H3, DEFAULT_ALPN_SPATE, build_client_config_with_roots,
    build_server_config_from_der, default_client_tls_with_alpn, default_server_tls_with_alpn,
};
use crate::udp_batch::{RxSlab, try_recv_batch};

const DEMUX_CONN_CHANNEL_CAP: usize = 128;
const DEMUX_SLAB_INIT: usize = 64 * 1024;
const DEMUX_SLAB_MAX: usize = 256 * 1024;
const BATCH_POOL_CAP: usize = 32;
const TLS_BATCH_POOL_CAP: usize = 8;
const PACKET_OVERHEAD_BYTES: usize = 16 + 1 + 8 + 8 + 2; // PacketHeader(16) + StreamFrameHdr(19)
const DUAL_STACK_ZERO_PORT_ATTEMPTS: usize = 5;
pub(crate) const OWN_SOCKET_IDX: u8 = u8::MAX;
const RECV_BATCH_SLICE_CAP: usize = 64;

/// One inbound datagram paired with the listen-socket slot index that received it.
///
/// Carries a uniquely owned [`BytesMut`] sliced directly from `RxSlab` so 1-RTT Short Header
/// packets are decrypted strictly in-place with zero intermediate copy.
pub(crate) struct InboundDatagram {
    pub(crate) src_addr: SocketAddr,
    pub(crate) socket_idx: u8,
    pub(crate) connected: bool,
    pub(crate) datagram: BytesMut,
}

pub(crate) type PktBatch = Vec<InboundDatagram>;

thread_local! {
    static TLS_BATCH_POOL: RefCell<Vec<PktBatch>> = const { RefCell::new(Vec::new()) };
}

/// Lock-free batch-recycling handle shared between [`DemuxRouter`] and connection actors.
///
/// - Demux-routed server connections hold a bounded lock-free `mpsc::Sender<PktBatch>` that
///   returns drained batches directly to `DemuxRouter` without cross-connection `Mutex` contention
///   or cross-thread pool starvation.
/// - Dedicated-socket (`own_socket`) client connections and tests leave `return_tx == None` and
///   recycle purely through the thread-local `TLS_BATCH_POOL` (zero locks, zero atomics).
#[derive(Clone, Default)]
pub(crate) struct BatchPool {
    return_tx: Option<mpsc::Sender<PktBatch>>,
}

#[cfg(test)]
#[inline]
pub(crate) fn new_batch_pool() -> BatchPool {
    BatchPool { return_tx: None }
}

#[inline]
fn new_demux_batch_pool() -> (BatchPool, mpsc::Receiver<PktBatch>) {
    let (tx, rx) = mpsc::channel(BATCH_POOL_CAP);
    (BatchPool { return_tx: Some(tx) }, rx)
}

#[inline]
pub(crate) fn take_pkt_batch(_pool: &BatchPool) -> PktBatch {
    TLS_BATCH_POOL.with(|cell| cell.borrow_mut().pop()).unwrap_or_else(|| Vec::with_capacity(8))
}

#[inline]
pub(crate) fn recycle_pkt_batch(pool: &BatchPool, mut batch: PktBatch) {
    batch.clear();
    if batch.capacity() > 128 {
        return;
    }
    if let Some(tx) = &pool.return_tx {
        let _ = tx.try_send(batch);
    } else {
        TLS_BATCH_POOL.with(|cell| {
            let mut local = cell.borrow_mut();
            if local.len() < TLS_BATCH_POOL_CAP {
                local.push(batch);
            }
        });
    }
}

/// Conversion trait for listen addresses accepted by [`Endpoint::bind`] and
/// [`Endpoint::bind_with_config`].
pub trait IntoBindAddrs {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>>;
}

macro_rules! bind_addrs_via {
    ($($ty:ty),+ => |$x:ident| $body:expr) => {
        $(impl IntoBindAddrs for $ty {
            fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
                let $x = self;
                $body
            }
        })+
    };
}

bind_addrs_via!(SocketAddr => |a| Ok(vec![a]));
bind_addrs_via!(SocketAddrV4, SocketAddrV6 => |a| Ok(vec![SocketAddr::from(a)]));
bind_addrs_via!((IpAddr, u16) => |a| Ok(vec![SocketAddr::new(a.0, a.1)]));
bind_addrs_via!((Ipv4Addr, u16), (Ipv6Addr, u16) => |a| Ok(vec![SocketAddr::new(a.0.into(), a.1)]));
bind_addrs_via!((&str, u16) => |a| a.0.parse::<IpAddr>().map(|ip| vec![SocketAddr::new(ip, a.1)]).map_err(|_| invalid_listen_addr(a.0)));
bind_addrs_via!((String, u16) => |a| (a.0.as_str(), a.1).into_bind_addrs());
bind_addrs_via!(&str => |s| s.parse::<SocketAddr>().map(|a| vec![a]).map_err(|_| invalid_listen_addr(s)));
bind_addrs_via!(String => |s| s.as_str().into_bind_addrs());

fn collect_bind_addrs<T: IntoBindAddrs>(
    iter: impl IntoIterator<Item = T>,
) -> io::Result<Vec<SocketAddr>> {
    iter.into_iter().try_fold(Vec::new(), |mut acc, item| {
        acc.extend(item.into_bind_addrs()?);
        Ok(acc)
    })
}

impl<T: IntoBindAddrs> IntoBindAddrs for Vec<T> {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        collect_bind_addrs(self)
    }
}

impl<T: IntoBindAddrs + Clone> IntoBindAddrs for &[T] {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        collect_bind_addrs(self.iter().cloned())
    }
}

impl<T: IntoBindAddrs + Clone, const N: usize> IntoBindAddrs for [T; N] {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        self.as_slice().into_bind_addrs()
    }
}

fn invalid_input(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg.into())
}

fn invalid_listen_addr(input: &str) -> io::Error {
    invalid_input(format!("listen address must be an IP:port literal: {input}"))
}

/// Optional outbound packet hook invoked immediately before `UdpSocket::send_to`.
/// Returning `false` simulates dropping the packet on the wire.
pub type OutboundFilter = Arc<dyn Fn(&Packet, SocketAddr) -> bool + Send + Sync>;

/// Tuning and production safety parameters for [`Endpoint`] and its connections.
#[derive(Clone)]
pub struct EndpointConfig {
    pub max_chunk_size: usize,
    pub rto: Duration,
    pub ack_delay: Duration,
    pub ack_batch_threshold: usize,
    pub initial_cwnd_bytes: usize,
    pub min_cwnd_bytes: usize,
    /// Optional explicit per-connection in-flight byte / congestion-window ceiling.
    ///
    /// When `None` (default), the congestion-window ceiling tracks each connection's dynamic send
    /// pool share automatically so low-concurrency links can utilize idle pool capacity.
    pub max_inflight_bytes: Option<usize>,
    pub fast_loss_threshold: Option<u64>,
    pub max_connections: usize,
    pub max_concurrent_streams: usize,
    /// Global send + receive buffer budget shared dynamically across active connections.
    ///
    /// Split into a send pool (`global_buffer_bytes * send_budget_ratio / 100`) and a receive
    /// pool (the remainder); each pool is divided equally among active connections, with a single
    /// connection capped by `single_conn_budget_ratio` of its pool.
    pub global_buffer_bytes: usize,
    /// Percentage (1..=99) of `global_buffer_bytes` reserved for the send pool.
    pub send_budget_ratio: u8,
    /// Maximum percentage (1..=100) of a unidirectional pool a single connection may claim.
    ///
    /// Defaults to `60`, leaving 40% headroom for sudden new connections while allowing `>= 2`
    /// active connections to utilize 100% of the pool.
    pub single_conn_budget_ratio: u8,
    /// Optional explicit per-connection receive window cap.
    ///
    /// When `None` (default), receive windows auto-tune from `2 MiB` up to the connection's
    /// dynamic pool share (`pool * single_conn_budget_ratio / 100` for a single connection).
    /// Byte-based, not message-based: it does not bound the number of buffered application
    /// messages or transport chunks. Applications with bounded downstream queues should stop
    /// reading when the queue is full.
    pub max_conn_recv_bytes: Option<usize>,
    /// Optional explicit per-connection send buffer cap.
    ///
    /// When `None` (default), send buffers auto-tune from `2 MiB` up to the connection's dynamic
    /// pool share. Writes wait asynchronously when this budget is exhausted; contiguous
    /// acknowledgements release budget, and `StopSending` or connection termination releases
    /// remaining budget.
    pub max_send_buffer_bytes: Option<usize>,
    /// Capacity of the endpoint `accept()` queue.
    ///
    /// When full, first packets of new connections are dropped without creating a route or actor.
    pub max_accept_backlog: usize,
    /// 连接空闲时限（默认 30 秒），`None` 关闭本端的空闲回收。
    pub idle_timeout: Option<Duration>,
    /// 可选的空闲保活间隔（默认 `None`）。须为正值且短于已配置的 `idle_timeout`。
    /// 仅在无可靠报文在途时重发当前 `MaxData` 通告；探测本身不延长本端空闲时限。
    pub keep_alive_interval: Option<Duration>,
    /// Systematic XOR FEC redundancy mode (defaults to [`FecMode::Off`]).
    pub fec_mode: FecMode,
    pub log_migrations: bool,
    pub outbound_filter: Option<OutboundFilter>,
    /// Optional custom TLS 1.3 [`ServerConfig`] for inbound QUIC connections.
    /// When `None`, uses Spate's built-in process-wide self-signed development certificate.
    pub server_tls: Option<Arc<ServerConfig>>,
    /// Optional custom TLS 1.3 [`ClientConfig`] for outbound QUIC connections.
    /// When `None`, trusts Spate's built-in process-wide self-signed development certificate.
    pub client_tls: Option<Arc<ClientConfig>>,
    /// ALPN protocols advertised when using the default built-in TLS configs (defaults to
    /// `["spate", "h3"]`). Ignored when custom `server_tls` / `client_tls` is supplied.
    pub alpn_protocols: Vec<Vec<u8>>,
    /// Default TLS SNI server name used by [`Endpoint::connect`] (defaults to `"localhost"`).
    pub server_name: String,
    /// Timeout for completing the QUIC TLS 1.3 handshake in [`Endpoint::connect`].
    pub handshake_timeout: Duration,
}

impl fmt::Debug for EndpointConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EndpointConfig")
            .field("max_chunk_size", &self.max_chunk_size)
            .field("has_outbound_filter", &self.outbound_filter.is_some())
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

impl Default for EndpointConfig {
    fn default() -> Self {
        Self {
            max_chunk_size: 1337,
            rto: Duration::from_millis(70),
            ack_delay: Duration::from_millis(5),
            ack_batch_threshold: 8,
            initial_cwnd_bytes: 128 * 1024,
            min_cwnd_bytes: 16 * 1024,
            max_inflight_bytes: None,
            fast_loss_threshold: Some(3),
            max_connections: 1_024,
            max_concurrent_streams: 256,
            global_buffer_bytes: 256 * 1024 * 1024,
            send_budget_ratio: 50,
            single_conn_budget_ratio: 60,
            max_conn_recv_bytes: None,
            max_send_buffer_bytes: None,
            max_accept_backlog: 1_024,
            idle_timeout: Some(Duration::from_secs(30)),
            keep_alive_interval: None,
            fec_mode: FecMode::Off,
            log_migrations: false,
            outbound_filter: None,
            server_tls: None,
            client_tls: None,
            alpn_protocols: vec![DEFAULT_ALPN_SPATE.to_vec(), DEFAULT_ALPN_H3.to_vec()],
            server_name: "localhost".to_owned(),
            handshake_timeout: Duration::from_secs(10),
        }
    }
}

impl EndpointConfig {
    /// Standard balanced preset for general WAN and Internet workloads (equivalent to [`Default::default`]).
    ///
    /// Keeps the bounded `256 MiB` global send/receive memory pool, standard QUIC v1 + TLS 1.3,
    /// and BBRv2 congestion control.
    pub fn wan_default() -> Self {
        Self::default()
    }

    /// Low-latency preset tuned for short streams, RPC, and interactive workloads.
    ///
    /// Tightens `ack_delay` (`1 ms`), `ack_batch_threshold` (`2`), and base `rto` (`50 ms`) while
    /// enabling a `10 s` keep-alive interval within the `30 s` idle timeout. Retains standard
    /// `fast_loss_threshold = Some(3)` and the bounded `256 MiB` global memory pool to avoid
    /// spurious retransmissions and unbounded memory growth.
    pub fn low_latency() -> Self {
        Self {
            rto: Duration::from_millis(50),
            ack_delay: Duration::from_millis(1),
            ack_batch_threshold: 2,
            keep_alive_interval: Some(Duration::from_secs(10)),
            ..Self::default()
        }
    }

    /// High-throughput preset tuned for high-BDP bulk transfers and dedicated links.
    ///
    /// Raises `initial_cwnd_bytes` (`256 KiB`), `global_buffer_bytes` (`512 MiB` bounded cap),
    /// `single_conn_budget_ratio` (`80%`), and ACK coalescing (`ack_batch_threshold = 16`,
    /// `ack_delay = 10 ms`) while preserving strict global memory bounds.
    pub fn high_throughput() -> Self {
        Self {
            ack_delay: Duration::from_millis(10),
            ack_batch_threshold: 16,
            initial_cwnd_bytes: 256 * 1024,
            global_buffer_bytes: 512 * 1024 * 1024,
            single_conn_budget_ratio: 80,
            ..Self::default()
        }
    }

    /// Memory-constrained preset capping the shared send + receive pool to `global_buffer_bytes`.
    ///
    /// Automatically derives a safe `max_connections` ceiling (up to `256`) that fits within
    /// `global_buffer_bytes` (each connection requires at least `64 KiB` per direction, so any
    /// budget `>= 128 KiB` passes [`Self::validate`] out of the box), trims `max_accept_backlog`,
    /// `max_concurrent_streams` (`64`), `initial_cwnd_bytes` (`64 KiB`), and
    /// `single_conn_budget_ratio` (`50%`).
    pub fn memory_constrained(global_buffer_bytes: usize) -> Self {
        let half = global_buffer_bytes / 2;
        let max_by_budget = (half / SEND_CONN_FLOOR).min(half / RECV_CONN_FLOOR);
        let max_connections = max_by_budget.clamp(1, 256);
        Self {
            initial_cwnd_bytes: 64 * 1024,
            max_connections,
            max_concurrent_streams: 64,
            global_buffer_bytes,
            single_conn_budget_ratio: 50,
            max_accept_backlog: max_connections.min(128),
            ..Self::default()
        }
    }

    /// Sets the ALPN protocol list advertised when using the built-in development TLS configs or
    /// the [`Self::with_server_cert_der`] / [`Self::with_client_root_certs_der`] helpers.
    pub fn with_alpn(mut self, alpn: impl IntoIterator<Item = impl Into<Vec<u8>>>) -> Self {
        self.alpn_protocols = alpn.into_iter().map(Into::into).collect();
        self
    }

    /// Alias for [`Self::with_alpn`], matching the [`Self::alpn_protocols`] field name.
    pub fn with_alpn_protocols(self, alpn: impl IntoIterator<Item = impl Into<Vec<u8>>>) -> Self {
        self.with_alpn(alpn)
    }

    /// Configures a custom TLS 1.3 [`ServerConfig`] for inbound QUIC v1 connections.
    pub fn with_server_tls(mut self, tls: Arc<ServerConfig>) -> Self {
        self.server_tls = Some(tls);
        self
    }

    /// Configures a custom TLS 1.3 [`ClientConfig`] for outbound QUIC v1 connections.
    pub fn with_client_tls(mut self, tls: Arc<ClientConfig>) -> Self {
        self.client_tls = Some(tls);
        self
    }

    /// Builds and installs a TLS 1.3 QUIC [`ServerConfig`] directly from a DER certificate chain
    /// and private key, inheriting this config's current [`Self::alpn_protocols`].
    pub fn with_server_cert_der(
        mut self,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> io::Result<Self> {
        let tls = build_server_config_from_der(certs, key, self.alpn_protocols.clone())?;
        self.server_tls = Some(tls);
        Ok(self)
    }

    /// Builds and installs a TLS 1.3 QUIC [`ClientConfig`] trusting the provided DER root CA or
    /// self-signed certificates, inheriting this config's current [`Self::alpn_protocols`].
    pub fn with_client_root_certs_der(mut self, roots: &[CertificateDer<'_>]) -> io::Result<Self> {
        let tls = build_client_config_with_roots(roots, self.alpn_protocols.clone())?;
        self.client_tls = Some(tls);
        Ok(self)
    }

    /// Sets the default TLS SNI server name used by [`Endpoint::connect`] and
    /// [`Endpoint::connect_addr`].
    pub fn with_server_name(mut self, server_name: impl Into<String>) -> Self {
        self.server_name = server_name.into();
        self
    }

    /// Sets the global bounded send + receive buffer pool size in bytes.
    pub fn with_global_buffer_bytes(mut self, bytes: usize) -> Self {
        self.global_buffer_bytes = bytes;
        self
    }

    /// Sets the maximum number of concurrent active connections accepted by the endpoint.
    pub fn with_max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections;
        self
    }

    /// Sets the maximum number of concurrent streams permitted per connection.
    pub fn with_max_concurrent_streams(mut self, max_concurrent_streams: usize) -> Self {
        self.max_concurrent_streams = max_concurrent_streams;
        self
    }

    /// Sets the capacity of the endpoint's inbound `accept()` queue.
    pub fn with_max_accept_backlog(mut self, max_accept_backlog: usize) -> Self {
        self.max_accept_backlog = max_accept_backlog;
        self
    }

    /// Sets an explicit per-connection receive buffer cap (`None` enables dynamic pool sharing).
    pub fn with_max_conn_recv_bytes(mut self, cap: Option<usize>) -> Self {
        self.max_conn_recv_bytes = cap;
        self
    }

    /// Sets an explicit per-connection send buffer cap (`None` enables dynamic pool sharing).
    pub fn with_max_send_buffer_bytes(mut self, cap: Option<usize>) -> Self {
        self.max_send_buffer_bytes = cap;
        self
    }

    /// Sets an explicit per-connection in-flight / congestion-window ceiling (`None` tracks pool share).
    pub fn with_max_inflight_bytes(mut self, cap: Option<usize>) -> Self {
        self.max_inflight_bytes = cap;
        self
    }

    /// Sets the connection idle timeout (`None` disables local idle expiry).
    pub fn with_idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Sets the optional keep-alive interval for idle connections.
    pub fn with_keep_alive_interval(mut self, interval: Option<Duration>) -> Self {
        self.keep_alive_interval = interval;
        self
    }

    /// Sets the timeout for completing the QUIC TLS 1.3 handshake in [`Endpoint::connect`] and
    /// [`Endpoint::connect_addr`].
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Sets the systematic XOR FEC redundancy mode.
    pub fn with_fec_mode(mut self, fec_mode: FecMode) -> Self {
        self.fec_mode = fec_mode;
        self
    }

    /// Enables or disables migration diagnostic logging.
    pub fn with_log_migrations(mut self, enabled: bool) -> Self {
        self.log_migrations = enabled;
        self
    }

    /// Installs an optional outbound packet filter hook (primarily for fault-injection tests).
    pub fn with_outbound_filter(mut self, filter: OutboundFilter) -> Self {
        self.outbound_filter = Some(filter);
        self
    }

    /// Validates configuration invariants before binding a socket.
    pub fn validate(&self) -> io::Result<()> {
        let max_payload = MAX_DATAGRAM_SIZE - PACKET_OVERHEAD_BYTES;
        if !(1..=max_payload).contains(&self.max_chunk_size) {
            return Err(invalid_input(format!("max_chunk_size must be in 1..={max_payload}")));
        }
        if self.initial_cwnd_bytes == 0
            || self.min_cwnd_bytes == 0
            || self.rto.is_zero()
            || self.max_inflight_bytes == Some(0)
            || self.ack_batch_threshold == 0
            || self.max_connections == 0
            || self.max_concurrent_streams == 0
            || self.global_buffer_bytes == 0
            || !(1..=99).contains(&self.send_budget_ratio)
            || !(1..=100).contains(&self.single_conn_budget_ratio)
            || self.max_conn_recv_bytes == Some(0)
            || self.max_send_buffer_bytes == Some(0)
            || self.max_accept_backlog == 0
            || self.idle_timeout.is_some_and(|d| d.is_zero())
            || self.handshake_timeout.is_zero()
            || !self.fec_mode.is_valid()
        {
            return Err(invalid_input("invalid endpoint configuration limit"));
        }
        if let Some(interval) = self.keep_alive_interval
            && (interval.is_zero() || self.idle_timeout.is_some_and(|timeout| interval >= timeout))
        {
            return Err(invalid_input(
                "keep_alive_interval must be positive and less than idle_timeout when set",
            ));
        }
        if self.max_send_buffer_bytes.is_some_and(|v| v < SEND_CONN_FLOOR)
            || self.max_conn_recv_bytes.is_some_and(|v| v < RECV_CONN_FLOOR)
        {
            return Err(invalid_input("per-connection send/receive cap must be at least 64 KiB"));
        }
        let (send_pool, recv_pool) = pool_split(self);
        if send_pool < self.max_connections.saturating_mul(SEND_CONN_FLOOR)
            || recv_pool < self.max_connections.saturating_mul(RECV_CONN_FLOOR)
        {
            return Err(invalid_input(
                "global_buffer_bytes split must cover max_connections * 64 KiB per side",
            ));
        }
        Ok(())
    }
}

enum DemuxCmd {
    RegisterClient {
        cid: u64,
        peer_addr: SocketAddr,
        server_name: String,
        reply: oneshot::Sender<io::Result<(Connection, oneshot::Receiver<io::Result<()>>)>>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

/// [`Endpoint::stats`] 返回的无锁快照。各字段独立采样，解构时请使用 `..`。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct EndpointStats {
    pub active_connections: usize,
    pub accept_backlog: usize,
    /// 累计获准进入 `accept` 队列的入站连接数，不含本端主动建立的连接。
    pub connections_accepted: u64,
    /// 因连接或 `accept` 队列满而拒绝的新连接尝试次数。同一 CID 重试可多次计入。
    pub connections_rejected: u64,
}

#[derive(Default)]
struct EndpointMetrics {
    active_connections: AtomicUsize,
    accept_backlog: AtomicUsize,
    connections_accepted: AtomicU64,
    connections_rejected: AtomicU64,
}

impl EndpointMetrics {
    fn snapshot(&self) -> EndpointStats {
        EndpointStats {
            active_connections: self.active_connections.load(Ordering::Relaxed),
            accept_backlog: self.accept_backlog.load(Ordering::Relaxed),
            connections_accepted: self.connections_accepted.load(Ordering::Relaxed),
            connections_rejected: self.connections_rejected.load(Ordering::Relaxed),
        }
    }
}

/// UDP endpoint owning one IPv4 and/or one IPv6 listen socket and multiplexing
/// QUIC v1 connections by local `CID`.
pub struct Endpoint {
    sockets: StdMutex<Vec<(Arc<UdpSocket>, bool)>>,
    cmd_tx: mpsc::Sender<DemuxCmd>,
    accept_rx: Mutex<mpsc::Receiver<Connection>>,
    metrics: Arc<EndpointMetrics>,
    default_server_name: String,
    handshake_timeout: Duration,
    next_auto_cid: AtomicU64,
    demux_handle: JoinHandle<()>,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.demux_handle.abort();
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let addrs: Vec<SocketAddr> =
            self.lock_sockets().iter().filter_map(|(sock, _)| sock.local_addr().ok()).collect();
        f.debug_struct("Endpoint").field("local_addrs", &addrs).finish()
    }
}

impl Endpoint {
    fn lock_sockets(&self) -> std::sync::MutexGuard<'_, Vec<(Arc<UdpSocket>, bool)>> {
        self.sockets.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Binds a new endpoint to one or more listen addresses with the default
    /// [`EndpointConfig`].
    pub async fn bind(addrs: impl IntoBindAddrs) -> io::Result<Self> {
        Self::bind_with_config(addrs, EndpointConfig::default()).await
    }

    /// Creates a zero-config client [`Endpoint`] bound to an ephemeral IPv4 port (`0.0.0.0:0`).
    ///
    /// # Examples
    /// ```no_run
    /// # async fn example() -> std::io::Result<()> {
    /// use spate_udp::Endpoint;
    ///
    /// let server = Endpoint::server("127.0.0.1:0").await?;
    /// let client = Endpoint::client().await?;
    /// let _conn = client.connect_addr(server.local_addr()?).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn client() -> io::Result<Self> {
        Self::bind("0.0.0.0:0").await
    }

    /// Creates a client [`Endpoint`] bound to an ephemeral IPv4 port (`0.0.0.0:0`) with a custom
    /// [`EndpointConfig`].
    pub async fn client_with_config(config: EndpointConfig) -> io::Result<Self> {
        Self::bind_with_config("0.0.0.0:0", config).await
    }

    /// Creates a client [`Endpoint`] bound to an ephemeral IPv4 port (`0.0.0.0:0`) that verifies
    /// server certificates against the provided DER root CA / self-signed certificates and uses
    /// `server_name` as its default TLS SNI.
    pub async fn client_with_root_certs_der(
        roots: &[CertificateDer<'_>],
        server_name: impl Into<String>,
    ) -> io::Result<Self> {
        let config = EndpointConfig::wan_default()
            .with_server_name(server_name)
            .with_client_root_certs_der(roots)?;
        Self::client_with_config(config).await
    }

    /// Binds a server [`Endpoint`] to `addrs` with the default [`EndpointConfig`].
    pub async fn server(addrs: impl IntoBindAddrs) -> io::Result<Self> {
        Self::bind(addrs).await
    }

    /// Binds a server [`Endpoint`] to `addrs` with a custom [`EndpointConfig`].
    pub async fn server_with_config(
        addrs: impl IntoBindAddrs,
        config: EndpointConfig,
    ) -> io::Result<Self> {
        Self::bind_with_config(addrs, config).await
    }

    /// Binds a production TLS 1.3 QUIC v1 server [`Endpoint`] to `addrs` using the provided DER
    /// certificate chain and private key with default ALPN (`["spate", "h3"]`).
    pub async fn server_with_cert_der(
        addrs: impl IntoBindAddrs,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> io::Result<Self> {
        let config = EndpointConfig::wan_default().with_server_cert_der(certs, key)?;
        Self::bind_with_config(addrs, config).await
    }

    /// Binds a new endpoint to one or more listen addresses with a custom
    /// [`EndpointConfig`].
    pub async fn bind_with_config(
        addrs: impl IntoBindAddrs,
        config: EndpointConfig,
    ) -> io::Result<Self> {
        config.validate()?;
        let (v4, v6) = validate_listen_addrs(addrs.into_bind_addrs()?)?;
        let slots = bind_listen_sockets_with(v4, v6, bind_udp_socket)?;
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (accept_tx, accept_rx) = mpsc::channel(config.max_accept_backlog);
        let metrics = Arc::new(EndpointMetrics::default());
        let budget = BudgetPool::new(&config);
        let default_server_name = config.server_name.clone();
        let handshake_timeout = config.handshake_timeout;
        let router = DemuxRouter::new(slots.clone(), accept_tx, config, metrics.clone(), budget)?;
        let demux_handle = tokio::spawn(run_demux(router, cmd_rx, metrics.clone()));
        Ok(Self {
            sockets: StdMutex::new(slots),
            cmd_tx,
            accept_rx: Mutex::new(accept_rx),
            metrics,
            default_server_name,
            handshake_timeout,
            next_auto_cid: AtomicU64::new(0x5A17_0000_0000_0001),
            demux_handle,
        })
    }

    /// Returns a single local listen address: the IPv4 address when present,
    /// otherwise the IPv6 address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.lock_sockets().first().ok_or_else(|| broken_pipe("endpoint closed"))?.0.local_addr()
    }

    /// Returns all actual local listen addresses, IPv4 first and IPv6 second.
    pub fn local_addrs(&self) -> io::Result<Vec<SocketAddr>> {
        self.lock_sockets().iter().map(|(sock, _)| sock.local_addr()).collect()
    }

    /// Creates an outbound QUIC v1 [`Connection`] associated with `cid` targeting `addr` and
    /// awaits completion of the TLS 1.3 handshake.
    pub async fn connect(&self, addr: SocketAddr, cid: u64) -> io::Result<Connection> {
        let server_name = self.default_server_name.clone();
        self.connect_inner(addr, cid, server_name).await
    }

    /// Creates an outbound QUIC v1 [`Connection`] targeting `addr` with an automatically assigned
    /// local CID and the endpoint's default TLS SNI `server_name`.
    pub async fn connect_addr(&self, addr: SocketAddr) -> io::Result<Connection> {
        let cid = self.next_auto_cid.fetch_add(1, Ordering::Relaxed);
        let server_name = self.default_server_name.clone();
        self.connect_inner(addr, cid, server_name).await
    }

    /// Creates an outbound QUIC v1 [`Connection`] targeting `addr` with an explicit TLS SNI
    /// `server_name` and an automatically assigned local CID, awaiting TLS 1.3 handshake completion.
    pub async fn connect_with_server_name(
        &self,
        addr: SocketAddr,
        server_name: &str,
    ) -> io::Result<Connection> {
        let cid = self.next_auto_cid.fetch_add(1, Ordering::Relaxed);
        self.connect_inner(addr, cid, server_name.to_owned()).await
    }

    async fn connect_inner(
        &self,
        addr: SocketAddr,
        cid: u64,
        server_name: String,
    ) -> io::Result<Connection> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DemuxCmd::RegisterClient { cid, peer_addr: addr, server_name, reply })
            .await
            .map_err(|_| broken_pipe("endpoint closed"))?;
        let (conn, hs_rx) = rx.await.map_err(|_| broken_pipe("demux task stopped"))??;
        match tokio::time::timeout(self.handshake_timeout, hs_rx).await {
            Ok(Ok(Ok(()))) => Ok(conn),
            Ok(Ok(Err(e))) => {
                drop(conn);
                Err(e)
            },
            Ok(Err(_)) => {
                drop(conn);
                Err(io::Error::new(io::ErrorKind::ConnectionAborted, "handshake aborted"))
            },
            Err(_) => {
                drop(conn);
                Err(io::Error::new(io::ErrorKind::TimedOut, "QUIC TLS handshake timed out"))
            },
        }
    }

    /// Accepts the next inbound [`Connection`] discovered by the demultiplexer.
    pub async fn accept(&self) -> Option<Connection> {
        let conn = self.accept_rx.lock().await.recv().await;
        if conn.is_some() {
            self.metrics.accept_backlog.fetch_sub(1, Ordering::Relaxed);
        }
        conn
    }

    /// Returns a lock-free snapshot of endpoint-level telemetry counters.
    pub fn stats(&self) -> EndpointStats {
        self.metrics.snapshot()
    }

    /// Gracefully stops all listen sockets and the UDP demultiplexer loop.
    pub async fn close(&self) {
        let (reply, rx) = oneshot::channel();
        if self.cmd_tx.send(DemuxCmd::Shutdown { reply }).await.is_ok() {
            let _ = rx.await;
        }
        self.lock_sockets().clear();
    }
}

fn validate_listen_addrs(
    addrs: Vec<SocketAddr>,
) -> io::Result<(Option<SocketAddr>, Option<SocketAddr>)> {
    if addrs.is_empty() {
        return Err(invalid_input("at least one listen address is required"));
    }
    let (mut v4, mut v6) = (None, None);
    for addr in addrs {
        match addr {
            SocketAddr::V4(_) => {
                if v4.replace(addr).is_some() {
                    return Err(invalid_input("at most one IPv4 listen address is allowed"));
                }
            },
            SocketAddr::V6(v6_addr) => {
                if v6_addr.ip().to_ipv4_mapped().is_some() {
                    return Err(invalid_input(format!(
                        "IPv4-mapped IPv6 listen address is not allowed: {addr}"
                    )));
                }
                if v6.replace(addr).is_some() {
                    return Err(invalid_input("at most one IPv6 listen address is allowed"));
                }
            },
        }
    }
    Ok((v4, v6))
}

const UDP_SOCKET_BUFFER_TARGET: usize = 2 * 1024 * 1024;

#[cfg(any(target_os = "linux", target_os = "android"))]
fn set_dont_fragment(socket: &Socket, is_v6: bool) {
    use std::os::fd::AsRawFd;
    let (level, optname, val) = if is_v6 {
        (libc::IPPROTO_IPV6, libc::IPV6_MTU_DISCOVER, libc::IPV6_PMTUDISC_DO)
    } else {
        (libc::IPPROTO_IP, libc::IP_MTU_DISCOVER, libc::IP_PMTUDISC_DO)
    };
    // SAFETY: `socket` owns a valid UDP fd and `val` is a stack `c_int` of exact option size.
    unsafe {
        let _ = libc::setsockopt(
            socket.as_raw_fd(),
            level,
            optname,
            (&raw const val).cast::<libc::c_void>(),
            std::mem::size_of_val(&val) as libc::socklen_t,
        );
    }
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
fn set_dont_fragment(socket: &Socket, is_v6: bool) {
    use std::os::fd::AsRawFd;
    let (level, optname) = if is_v6 {
        (libc::IPPROTO_IPV6, libc::IPV6_DONTFRAG)
    } else {
        (libc::IPPROTO_IP, libc::IP_DONTFRAG)
    };
    let val: libc::c_int = 1;
    // SAFETY: `socket` owns a valid UDP fd and `val` is a stack `c_int` of exact option size.
    unsafe {
        let _ = libc::setsockopt(
            socket.as_raw_fd(),
            level,
            optname,
            (&raw const val).cast::<libc::c_void>(),
            std::mem::size_of_val(&val) as libc::socklen_t,
        );
    }
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
)))]
fn set_dont_fragment(_socket: &Socket, _is_v6: bool) {}

pub(crate) fn bind_udp_socket(addr: SocketAddr) -> io::Result<UdpSocket> {
    let domain = if addr.is_ipv4() { Domain::IPV4 } else { Domain::IPV6 };
    let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    set_dont_fragment(&socket, addr.is_ipv6());
    let _ = socket.set_recv_buffer_size(UDP_SOCKET_BUFFER_TARGET);
    let _ = socket.set_send_buffer_size(UDP_SOCKET_BUFFER_TARGET);
    socket.bind(&SockAddr::from(addr))?;
    socket.set_nonblocking(true)?;
    UdpSocket::from_std(socket.into())
}

fn bind_listen_sockets_with<F>(
    v4: Option<SocketAddr>,
    v6: Option<SocketAddr>,
    mut bind: F,
) -> io::Result<Vec<(Arc<UdpSocket>, bool)>>
where
    F: FnMut(SocketAddr) -> io::Result<UdpSocket>,
{
    let (mut a4, mut a6) = match (v4, v6) {
        (None, None) => return Err(invalid_input("at least one listen address is required")),
        (Some(a), None) => return Ok(vec![(Arc::new(bind(a)?), false)]),
        (None, Some(a)) => return Ok(vec![(Arc::new(bind(a)?), true)]),
        (Some(a4), Some(a6)) => (a4, a6),
    };
    if a4.port() == 0 && a6.port() == 0 {
        let mut last_err = None;
        for _ in 0..DUAL_STACK_ZERO_PORT_ATTEMPTS {
            let s4 = bind(a4)?;
            a6.set_port(s4.local_addr()?.port());
            match bind(a6) {
                Ok(s6) => return Ok(vec![(Arc::new(s4), false), (Arc::new(s6), true)]),
                Err(e) if e.kind() == io::ErrorKind::AddrInUse => last_err = Some(e),
                Err(e) => return Err(e),
            }
        }
        return Err(last_err.expect("at least one bind attempt"));
    }
    let (s4, s6) = if a4.port() == 0 && a6.port() != 0 {
        let s6 = bind(a6)?;
        a4.set_port(s6.local_addr()?.port());
        (bind(a4)?, s6)
    } else {
        let s4 = bind(a4)?;
        if a6.port() == 0 {
            a6.set_port(s4.local_addr()?.port());
        }
        (s4, bind(a6)?)
    };
    Ok(vec![(Arc::new(s4), false), (Arc::new(s6), true)])
}

struct DemuxRouter {
    sockets: Vec<(Arc<UdpSocket>, bool)>,
    connected_peers: [Option<SocketAddr>; 2],
    has_accepted_inbound: [bool; 2],
    accept_tx: mpsc::Sender<Connection>,
    config: EndpointConfig,
    server_tls: Arc<ServerConfig>,
    client_tls: Arc<ClientConfig>,
    routes: FxHashMap<u64, mpsc::Sender<PktBatch>>,
    initial_routes: FxHashMap<ConnectionId, u64>,
    next_server_cid: u64,
    recv_error: Arc<OnceLock<io::ErrorKind>>,
    recv_error_notify: Arc<Notify>,
    pending_batches: FxHashMap<u64, (mpsc::Sender<PktBatch>, PktBatch)>,
    batch_pool: BatchPool,
    free_batches: Vec<PktBatch>,
    recycle_rx: mpsc::Receiver<PktBatch>,
    metrics: Arc<EndpointMetrics>,
    budget: Arc<BudgetPool>,
}

impl DemuxRouter {
    fn new(
        sockets: Vec<(Arc<UdpSocket>, bool)>,
        accept_tx: mpsc::Sender<Connection>,
        config: EndpointConfig,
        metrics: Arc<EndpointMetrics>,
        budget: Arc<BudgetPool>,
    ) -> io::Result<Self> {
        let server_tls = match config.server_tls.clone() {
            Some(cfg) => cfg,
            None => default_server_tls_with_alpn(config.alpn_protocols.clone())?,
        };
        let client_tls = match config.client_tls.clone() {
            Some(cfg) => cfg,
            None => default_client_tls_with_alpn(config.alpn_protocols.clone())?,
        };
        let (batch_pool, recycle_rx) = new_demux_batch_pool();
        Ok(Self {
            sockets,
            connected_peers: [None, None],
            has_accepted_inbound: [false, false],
            accept_tx,
            config,
            server_tls,
            client_tls,
            routes: FxHashMap::default(),
            initial_routes: FxHashMap::default(),
            next_server_cid: 0x9000_0000_0000_0001,
            recv_error: Arc::default(),
            recv_error_notify: Arc::new(Notify::new()),
            pending_batches: FxHashMap::default(),
            batch_pool,
            free_batches: Vec::with_capacity(BATCH_POOL_CAP),
            recycle_rx,
            metrics,
            budget,
        })
    }

    #[inline]
    fn take_batch(&mut self) -> PktBatch {
        if let Some(batch) = self.free_batches.pop() {
            return batch;
        }
        if let Ok(batch) = self.recycle_rx.try_recv() {
            return batch;
        }
        Vec::with_capacity(8)
    }

    #[inline]
    fn recycle_batch(&mut self, mut batch: PktBatch) {
        batch.clear();
        if batch.capacity() <= 128 && self.free_batches.len() < BATCH_POOL_CAP {
            self.free_batches.push(batch);
        }
    }

    fn listen_pair(&self) -> [Option<Arc<UdpSocket>>; 2] {
        [self.sockets.first().map(|s| s.0.clone()), self.sockets.get(1).map(|s| s.0.clone())]
    }

    fn sync_active_connections(&self) {
        self.metrics.active_connections.store(self.routes.len(), Ordering::Relaxed);
    }

    #[inline]
    fn inbound_datagram(
        &self,
        socket_idx: usize,
        src_addr: SocketAddr,
        datagram: BytesMut,
    ) -> InboundDatagram {
        InboundDatagram {
            src_addr,
            socket_idx: socket_idx as u8,
            connected: self.connected_peers[socket_idx] == Some(src_addr),
            datagram,
        }
    }

    fn flush(&mut self) {
        if self.pending_batches.is_empty() {
            return;
        }
        let mut closed_any = false;
        let mut drained = std::mem::take(&mut self.pending_batches);
        for (cid, (tx, batch)) in drained.drain() {
            if batch.is_empty() {
                self.recycle_batch(batch);
                continue;
            }
            if let Err(err) = tx.try_send(batch) {
                match err {
                    mpsc::error::TrySendError::Closed(b) => {
                        self.routes.remove(&cid);
                        closed_any = true;
                        self.recycle_batch(b);
                    },
                    mpsc::error::TrySendError::Full(b) => self.recycle_batch(b),
                }
            }
        }
        self.pending_batches = drained;
        if closed_any {
            self.sync_active_connections();
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn open_route(
        &mut self,
        cid: u64,
        peer_addr: SocketAddr,
        socket_idx: usize,
        role: (bool, bool),
        quic_role: QuicRoleInit,
    ) -> io::Result<(mpsc::Sender<PktBatch>, Connection)> {
        let (pkt_tx, pkt_rx) = mpsc::channel(DEMUX_CONN_CHANNEL_CAP);
        let ingress = ConnectionIngress {
            socket: self.sockets[socket_idx].0.clone(),
            listen_sockets: self.listen_pair(),
            cur_socket_idx: socket_idx as u8,
            pkt_rx,
            recv_error: self.recv_error.clone(),
            recv_error_notify: self.recv_error_notify.clone(),
            batch_pool: self.batch_pool.clone(),
            quic_role,
        };
        let conn = spawn_connection(
            (cid, peer_addr),
            ingress,
            self.config.clone(),
            role,
            self.budget.clone(),
        )?;
        self.routes.insert(cid, pkt_tx.clone());
        self.sync_active_connections();
        Ok((pkt_tx, conn))
    }

    /// Generates a process-wide unique 8-byte Initial DCID for client handshakes so concurrent
    /// endpoints or reconnects with the same local `cid` never collide on the server's
    /// `initial_routes` map (RFC 9000 §7.2).
    fn next_initial_dcid(&mut self, local_cid: u64) -> ConnectionId {
        static GLOBAL_DCID_SEQ: AtomicU64 = AtomicU64::new(0x243F_6A88_85A3_08D3);
        let seq = GLOBAL_DCID_SEQ.fetch_add(1, Ordering::Relaxed);
        // SplitMix64 finalizer guarantees collision-free, well-distributed 64-bit DCIDs.
        let mut z = seq.wrapping_add(local_cid.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        ConnectionId::from_u64(z.max(1))
    }

    fn alloc_server_cid(&mut self, preferred: Option<u64>) -> u64 {
        if let Some(p) = preferred
            && !self.routes.contains_key(&p)
        {
            return p;
        }
        loop {
            let cid = self.next_server_cid;
            self.next_server_cid = self.next_server_cid.wrapping_add(1).max(1);
            if !self.routes.contains_key(&cid) {
                return cid;
            }
        }
    }

    fn dispatch(&mut self, socket_idx: usize, src_addr: SocketAddr, datagram: BytesMut) -> bool {
        let Some((dcid, is_initial)) = qpkt::peek_demux_header(&datagram) else {
            return false;
        };
        // Resolve local 8-byte route key either directly from 8B DCID or via initial_routes map.
        let resolved_cid = dcid
            .as_u64()
            .filter(|k| self.routes.contains_key(k))
            .or_else(|| self.initial_routes.get(&dcid).copied());

        if let Some(cid) = resolved_cid {
            if self.pending_batches.contains_key(&cid) {
                let entry = self.inbound_datagram(socket_idx, src_addr, datagram);
                let mut closed = false;
                let mut overflow: Option<(mpsc::Sender<PktBatch>, PktBatch)> = None;
                if let Some((tx, batch)) = self.pending_batches.get_mut(&cid) {
                    batch.push(entry);
                    if batch.len() >= RECV_BATCH_SLICE_CAP {
                        let full = std::mem::take(batch);
                        overflow = Some((tx.clone(), full));
                    }
                }
                if let Some((tx, full_batch)) = overflow {
                    let next_batch = self.take_batch();
                    if let Some((_, batch)) = self.pending_batches.get_mut(&cid) {
                        *batch = next_batch;
                    }
                    if let Err(err) = tx.try_send(full_batch) {
                        match err {
                            mpsc::error::TrySendError::Closed(b) => {
                                closed = true;
                                self.recycle_batch(b);
                            },
                            mpsc::error::TrySendError::Full(b) => {
                                self.recycle_batch(b);
                            },
                        }
                    }
                }
                if closed {
                    self.pending_batches.remove(&cid);
                    self.routes.remove(&cid);
                    self.initial_routes.retain(|_, &mut v| v != cid);
                    self.sync_active_connections();
                }
                return false;
            }
            if let Some(tx) = self.routes.get(&cid) {
                if !tx.is_closed() {
                    let tx = tx.clone();
                    let mut batch = self.take_batch();
                    batch.push(self.inbound_datagram(socket_idx, src_addr, datagram));
                    self.pending_batches.insert(cid, (tx, batch));
                    return false;
                }
                self.routes.remove(&cid);
                self.initial_routes.retain(|_, &mut v| v != cid);
                self.sync_active_connections();
            }
        }

        // Only valid QUIC v1 Client Initial datagrams >= 1200B may create new server connections.
        if !is_initial || datagram.len() < MIN_INITIAL_DATAGRAM_LEN {
            return false;
        }
        if self.connected_peers[socket_idx].is_some() {
            return false;
        }
        let Some(hdr) = qpkt::parse_packet_header(&datagram, LOCAL_CID_LEN) else {
            return false;
        };
        if hdr.pkt_type != PacketType::Initial {
            return false;
        }
        if self.routes.len() >= self.config.max_connections {
            self.routes.retain(|_, tx| !tx.is_closed());
            self.initial_routes.retain(|_, v| self.routes.contains_key(v));
            self.sync_active_connections();
            if self.routes.len() >= self.config.max_connections {
                self.metrics.connections_rejected.fetch_add(1, Ordering::Relaxed);
                return false;
            }
        }
        let permit = match self.accept_tx.clone().try_reserve_owned() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.connections_rejected.fetch_add(1, Ordering::Relaxed);
                return false;
            },
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        };

        let local_cid = self.alloc_server_cid(hdr.dcid.as_u64());
        let (hs_tx, hs_rx) = oneshot::channel();
        let quic_role = QuicRoleInit::Server {
            client_scid: hdr.scid,
            original_dcid: hdr.dcid,
            tls_config: self.server_tls.clone(),
            handshake_tx: hs_tx,
        };
        let connected = self.connected_peers[socket_idx] == Some(src_addr);
        let Ok((pkt_tx, conn)) =
            self.open_route(local_cid, src_addr, socket_idx, (true, connected), quic_role)
        else {
            return false;
        };
        if hdr.dcid.as_u64() != Some(local_cid) {
            self.initial_routes.insert(hdr.dcid, local_cid);
        }
        let mut batch = self.take_batch();
        batch.push(self.inbound_datagram(socket_idx, src_addr, datagram));
        let _ = pkt_tx.try_send(batch);
        let metrics = self.metrics.clone();
        let hs_timeout = self.config.handshake_timeout;
        tokio::spawn(async move {
            match tokio::time::timeout(hs_timeout, hs_rx).await {
                Ok(Ok(Ok(()))) => {
                    metrics.connections_accepted.fetch_add(1, Ordering::Relaxed);
                    metrics.accept_backlog.fetch_add(1, Ordering::Relaxed);
                    permit.send(conn);
                },
                _ => {
                    drop(conn);
                },
            }
        });
        self.has_accepted_inbound[socket_idx] = true;
        true
    }

    async fn register_client(
        &mut self,
        cid: u64,
        peer_addr: SocketAddr,
        server_name: String,
    ) -> io::Result<(Connection, oneshot::Receiver<io::Result<()>>)> {
        if self.routes.get(&cid).is_some_and(|tx| !tx.is_closed()) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("CID {cid} already registered on endpoint"),
            ));
        }
        let peer_addr = normalize_peer_addr(peer_addr);
        let want_v6 = peer_addr.is_ipv6();
        let Some(socket_idx) = self.sockets.iter().position(|(_, is_v6)| *is_v6 == want_v6) else {
            let family = if want_v6 { "IPv6" } else { "IPv4" };
            return Err(io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                format!("endpoint has no {family} listen socket for {peer_addr}"),
            ));
        };
        if !self.has_accepted_inbound[socket_idx]
            && self.routes.is_empty()
            && self.sockets[socket_idx].0.connect(peer_addr).await.is_ok()
        {
            self.connected_peers[socket_idx] = Some(peer_addr);
        }
        let is_connected = self.connected_peers[socket_idx] == Some(peer_addr);
        let (hs_tx, hs_rx) = oneshot::channel();
        let initial_dcid = self.next_initial_dcid(cid);
        let quic_role = QuicRoleInit::Client {
            server_name,
            tls_config: self.client_tls.clone(),
            initial_dcid,
            handshake_tx: hs_tx,
        };
        let (_, conn) =
            self.open_route(cid, peer_addr, socket_idx, (false, is_connected), quic_role)?;
        Ok((conn, hs_rx))
    }

    fn drain_slot(&mut self, idx: usize, sock: &UdpSocket, rx: &mut RxSlab, src: SocketAddr) {
        drain_slab_burst(sock, rx, self.connected_peers[idx], src, |addr, dg| {
            self.dispatch(idx, addr, dg);
        });
        self.flush();
    }
}

fn normalize_peer_addr(addr: SocketAddr) -> SocketAddr {
    if let SocketAddr::V6(v6) = addr
        && let Some(ip) = v6.ip().to_ipv4_mapped()
    {
        SocketAddr::new(IpAddr::V4(ip), v6.port())
    } else {
        addr
    }
}

#[inline]
fn ensure_slab(slab: &mut BytesMut) {
    if slab.capacity() < MAX_DATAGRAM_SIZE {
        let cap = if slab.capacity() == 0 { DEMUX_SLAB_INIT } else { DEMUX_SLAB_MAX };
        *slab = BytesMut::with_capacity(cap);
    }
}

pub(crate) async fn recv_datagram_into_slab(
    socket: &UdpSocket,
    slab: &mut BytesMut,
    connected_peer: Option<SocketAddr>,
) -> io::Result<SocketAddr> {
    ensure_slab(slab);
    match connected_peer {
        Some(peer) => socket.recv_buf(slab).await.map(|_| peer),
        None => Ok(socket.recv_buf_from(slab).await?.1),
    }
}

#[cfg(test)]
pub(crate) fn try_recv_datagram_into_slab(
    socket: &UdpSocket,
    slab: &mut BytesMut,
    connected_peer: Option<SocketAddr>,
) -> io::Result<SocketAddr> {
    ensure_slab(slab);
    match connected_peer {
        Some(peer) => socket.try_recv_buf(slab).map(|_| peer),
        None => Ok(socket.try_recv_buf_from(slab)?.1),
    }
}

pub(crate) fn drain_slab_burst(
    socket: &UdpSocket,
    rx: &mut RxSlab,
    connected_peer: Option<SocketAddr>,
    src_addr: SocketAddr,
    mut on_datagram: impl FnMut(SocketAddr, BytesMut),
) {
    let first = rx.slab.split();
    if first.len() > crate::udp_batch::RX_DEFAULT_STRIDE {
        rx.ensure_stride(MAX_DATAGRAM_SIZE);
    }
    on_datagram(src_addr, first);
    let mut rem = 127usize;
    while rem > 0 {
        match try_recv_batch(socket, rx, connected_peer, rem, &mut on_datagram) {
            Ok(0) | Err(_) => break,
            Ok(n) => rem = rem.saturating_sub(n),
        }
    }
}

async fn recv_slot(
    slot: Option<&Arc<UdpSocket>>,
    slab: &mut BytesMut,
    connected: Option<SocketAddr>,
) -> io::Result<SocketAddr> {
    match slot {
        Some(sock) => recv_datagram_into_slab(sock, slab, connected).await,
        None => std::future::pending().await,
    }
}

async fn run_demux(
    mut router: DemuxRouter,
    mut cmd_rx: mpsc::Receiver<DemuxCmd>,
    metrics: Arc<EndpointMetrics>,
) {
    let [s0, s1] = router.listen_pair();
    let recv_error_notify = router.recv_error_notify.clone();
    let (mut rx0, mut rx1) = (RxSlab::new(), RxSlab::new());

    let outcome = loop {
        if let Some(&kind) = router.recv_error.get() {
            break Err(kind);
        }
        let [c0, c1] = router.connected_peers;
        tokio::select! {
            res0 = recv_slot(s0.as_ref(), &mut rx0.slab, c0), if s0.is_some() => {
                let src = match res0 { Ok(src) => src, Err(e) => break Err(e.kind()) };
                if let Some(sock) = s0.as_ref() {
                    router.drain_slot(0, sock, &mut rx0, src);
                }
            }
            res1 = recv_slot(s1.as_ref(), &mut rx1.slab, c1), if s1.is_some() => {
                let src = match res1 { Ok(src) => src, Err(e) => break Err(e.kind()) };
                if let Some(sock) = s1.as_ref() {
                    router.drain_slot(1, sock, &mut rx1, src);
                }
            }
            () = recv_error_notify.notified() => {
                if let Some(&kind) = router.recv_error.get() {
                    break Err(kind);
                }
            }
            maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                None => break Ok(None),
                Some(DemuxCmd::Shutdown { reply }) => break Ok(Some(reply)),
                Some(DemuxCmd::RegisterClient { cid, peer_addr, server_name, reply }) => {
                    router.flush();
                    let res = router.register_client(cid, peer_addr, server_name).await;
                    let _ = reply.send(res);
                }
            }
        }
    };
    // 先记录致命接收错误并清零活跃连接数，再释放所有路由；这样任一连接观测到 pkt_rx 关闭时，
    // active_connections 已为 0 且 recv_error 已就绪。正常 close/drop 不写入错误。
    if let Err(kind) = outcome {
        let _ = router.recv_error.set(kind);
    }
    metrics.active_connections.store(0, Ordering::Release);
    drop((s0, s1, router));
    if let Ok(Some(reply)) = outcome {
        let _ = reply.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn bind_listen_sockets(
        v4: Option<SocketAddr>,
        v6: Option<SocketAddr>,
    ) -> io::Result<Vec<(Arc<UdpSocket>, bool)>> {
        bind_listen_sockets_with(v4, v6, bind_udp_socket)
    }

    #[tokio::test]
    async fn endpoint_routes_multiple_cids_and_ignores_corrupted_datagrams() {
        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        assert!(!format!("{server:?}").is_empty());
        assert!(!format!("{:?}", EndpointConfig::default()).is_empty());

        // Send malformed UDP datagrams directly to the server socket; must not crash demux.
        let raw_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        raw_sock.send_to(b"short", server_addr).await.unwrap();
        raw_sock.send_to(&[0u8; 17], server_addr).await.unwrap();

        let client = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let conn1 = client.connect(server_addr, 1001).await.unwrap();
        let conn2 = client.connect(server_addr, 1002).await.unwrap();
        assert_eq!(conn1.cid(), 1001);
        assert_eq!(conn2.cid(), 1002);
        assert_eq!(conn1.peer_addr(), server_addr);
        assert!(!format!("{conn1:?}").is_empty());

        // Duplicate CID registration returns AlreadyExists
        assert_eq!(
            client.connect(server_addr, 1001).await.unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );

        let mut s1_tx = conn1.open_stream(0).await.unwrap();
        // Opening duplicate stream ID returns AlreadyExists
        assert_eq!(conn1.open_stream(0).await.unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        let mut s2_tx = conn2.open_stream(0).await.unwrap();

        s1_tx.write_all(b"msg-for-1001").await.unwrap();
        s1_tx.finish().await.unwrap();
        s2_tx.write_all(b"msg-for-1002").await.unwrap();
        s2_tx.finish().await.unwrap();

        let srv_c1 = server.accept().await.unwrap();
        let srv_c2 = server.accept().await.unwrap();

        let mut received = Vec::new();
        let mut srv_conns = Vec::new();
        for srv_conn in [srv_c1, srv_c2] {
            let mut st = srv_conn.accept_stream().await.unwrap();
            let mut buf = Vec::new();
            st.read_to_end(&mut buf).await.unwrap();
            received.push(buf);
            srv_conns.push(srv_conn);
        }
        received.sort();
        assert_eq!(received, vec![b"msg-for-1001".to_vec(), b"msg-for-1002".to_vec()]);
        assert_ne!(srv_conns[0].cid(), srv_conns[1].cid());

        conn1.flush().await.unwrap();
        conn2.flush().await.unwrap();
        server.close().await;
        assert!(server.accept().await.is_none());
        drop(srv_conns);
    }

    #[tokio::test]
    async fn connection_migrate_helper_switches_port() {
        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let old_client_addr = client.local_addr().unwrap();

        let conn = client.connect(server_addr, 777).await.unwrap();
        let mut s = conn.open_stream(0).await.unwrap();
        s.write_all(b"before-migrate").await.unwrap();
        conn.flush().await.unwrap();

        let srv_conn = server.accept().await.unwrap();
        assert_eq!(srv_conn.peer_addr(), old_client_addr);

        let new_addr = conn.migrate("127.0.0.1:0".parse().unwrap()).await.unwrap();
        assert_ne!(new_addr.port(), old_client_addr.port());

        s.write_all(b"-after-migrate").await.unwrap();
        s.finish().await.unwrap();
        conn.flush().await.unwrap();

        let mut srv_s = srv_conn.accept_stream().await.unwrap();
        let mut out = Vec::new();
        srv_s.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, b"before-migrate-after-migrate");
        assert_eq!(srv_conn.peer_addr(), new_addr);
        assert!(conn.stats().migrations >= 1 || srv_conn.stats().migrations >= 1);
    }

    #[tokio::test]
    async fn config_validation_and_max_connections_limit() {
        let defaults = EndpointConfig::default();
        assert_eq!(defaults.max_chunk_size, 1337);
        assert_eq!(defaults.rto, Duration::from_millis(70));
        assert_eq!(defaults.ack_delay, Duration::from_millis(5));
        assert_eq!(defaults.ack_batch_threshold, 8);
        assert_eq!(defaults.initial_cwnd_bytes, 128 * 1024);
        assert_eq!(defaults.min_cwnd_bytes, 16 * 1024);
        assert_eq!(defaults.max_inflight_bytes, None);
        assert_eq!(defaults.fast_loss_threshold, Some(3));
        assert_eq!(defaults.max_connections, 1_024);
        assert_eq!(defaults.max_concurrent_streams, 256);
        assert_eq!(defaults.global_buffer_bytes, 256 * 1024 * 1024);
        assert_eq!(defaults.send_budget_ratio, 50);
        assert_eq!(defaults.single_conn_budget_ratio, 60);
        assert_eq!(defaults.max_conn_recv_bytes, None);
        assert_eq!(defaults.max_send_buffer_bytes, None);
        assert_eq!(defaults.max_accept_backlog, 1_024);
        assert_eq!(defaults.idle_timeout, Some(Duration::from_secs(30)));
        assert!(!defaults.log_migrations);
        assert!(defaults.outbound_filter.is_none());
        let invalid_cases = [
            EndpointConfig { max_chunk_size: 0, ..EndpointConfig::default() },
            EndpointConfig { initial_cwnd_bytes: 0, ..EndpointConfig::default() },
            EndpointConfig { min_cwnd_bytes: 0, ..EndpointConfig::default() },
            EndpointConfig { rto: Duration::ZERO, ..EndpointConfig::default() },
            EndpointConfig { max_inflight_bytes: Some(0), ..EndpointConfig::default() },
            EndpointConfig { ack_batch_threshold: 0, ..EndpointConfig::default() },
            EndpointConfig { max_connections: 0, ..EndpointConfig::default() },
            EndpointConfig { global_buffer_bytes: 0, ..EndpointConfig::default() },
            EndpointConfig { send_budget_ratio: 0, ..EndpointConfig::default() },
            EndpointConfig { send_budget_ratio: 100, ..EndpointConfig::default() },
            EndpointConfig { single_conn_budget_ratio: 0, ..EndpointConfig::default() },
            EndpointConfig { single_conn_budget_ratio: 101, ..EndpointConfig::default() },
            EndpointConfig {
                max_send_buffer_bytes: Some(64 * 1024 - 1),
                ..EndpointConfig::default()
            },
            EndpointConfig {
                max_conn_recv_bytes: Some(64 * 1024 - 1),
                ..EndpointConfig::default()
            },
            EndpointConfig { global_buffer_bytes: 1024 * 1024, ..EndpointConfig::default() },
            EndpointConfig { idle_timeout: Some(Duration::ZERO), ..EndpointConfig::default() },
        ];
        for cfg in invalid_cases {
            assert_eq!(cfg.validate().unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }

        // Server allows at most 1 active connection
        let server = Endpoint::bind_with_config(
            "127.0.0.1:0",
            EndpointConfig { max_connections: 1, ..EndpointConfig::default() },
        )
        .await
        .unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind_with_config(
            "127.0.0.1:0",
            EndpointConfig {
                handshake_timeout: Duration::from_millis(200),
                ..EndpointConfig::default()
            },
        )
        .await
        .unwrap();

        let c1 = client.connect(server_addr, 1).await.unwrap();
        let mut s1 = c1.open_stream(0).await.unwrap();
        s1.write_all(b"ok").await.unwrap();
        c1.flush().await.unwrap();
        let _srv1 = server.accept().await.unwrap();

        // Second CID exceeds max_connections=1 and is dropped by demux, so handshake times out.
        assert!(client.connect(server_addr, 2).await.is_err());
        assert!(tokio::time::timeout(Duration::from_millis(120), server.accept()).await.is_err());
    }

    #[tokio::test]
    async fn config_validation_bounds_and_bind_errors() {
        let too_large = EndpointConfig {
            max_chunk_size: MAX_DATAGRAM_SIZE - PACKET_OVERHEAD_BYTES + 1,
            ..EndpointConfig::default()
        };
        let err = too_large.validate().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("max_chunk_size must be in 1..="));

        let bad_cwnd = EndpointConfig { min_cwnd_bytes: 0, ..EndpointConfig::default() };
        assert_eq!(bad_cwnd.validate().unwrap_err().kind(), io::ErrorKind::InvalidInput);
        // Tightening max_inflight_bytes alone remains valid and clamps cwnd at runtime.
        let tiny_inflight =
            EndpointConfig { max_inflight_bytes: Some(1337), ..EndpointConfig::default() };
        assert!(tiny_inflight.validate().is_ok());
        for cfg in [
            EndpointConfig { max_concurrent_streams: 0, ..EndpointConfig::default() },
            EndpointConfig { global_buffer_bytes: 0, ..EndpointConfig::default() },
            EndpointConfig { send_budget_ratio: 0, ..EndpointConfig::default() },
            EndpointConfig { single_conn_budget_ratio: 0, ..EndpointConfig::default() },
            EndpointConfig { single_conn_budget_ratio: 101, ..EndpointConfig::default() },
            EndpointConfig { max_conn_recv_bytes: Some(0), ..EndpointConfig::default() },
            EndpointConfig { max_send_buffer_bytes: Some(0), ..EndpointConfig::default() },
            EndpointConfig { max_accept_backlog: 0, ..EndpointConfig::default() },
        ] {
            assert_eq!(cfg.validate().unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
        assert!(Endpoint::bind_with_config("127.0.0.1:0", bad_cwnd).await.is_err());
    }

    fn fake_initial_datagram(dcid: u64, scid: u64, len: usize) -> BytesMut {
        let mut buf = Vec::with_capacity(len.max(1200));
        // Long Header Initial (type=0x00), fixed bit=1, pn_len=2 => 0xc1
        buf.push(0xc1);
        buf.extend_from_slice(&crate::quic::packet::QUIC_VERSION_1.to_be_bytes());
        buf.push(8);
        buf.extend_from_slice(&dcid.to_be_bytes());
        buf.push(8);
        buf.extend_from_slice(&scid.to_be_bytes());
        buf.push(0); // token len = 0
        let payload_len = len.saturating_sub(buf.len() + 2).max(20);
        crate::quic::varint::encode_vec(payload_len as u64, &mut buf);
        buf.resize(buf.len() + payload_len, 0);
        BytesMut::from(buf.as_slice())
    }

    #[tokio::test]
    async fn dispatch_datagram_routes_and_limits() {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let (accept_tx, _accept_rx) = mpsc::channel(4);
        let config = EndpointConfig { max_connections: 1, ..EndpointConfig::default() };
        let metrics = Arc::new(EndpointMetrics::default());
        let mut router = DemuxRouter::new(
            vec![(socket.clone(), false)],
            accept_tx,
            config.clone(),
            metrics,
            BudgetPool::new(&config),
        )
        .unwrap();
        let src: SocketAddr = "127.0.0.1:40000".parse().unwrap();

        assert!(!router.dispatch(0, src, BytesMut::from(&b"bad"[..])));
        // Short Initial (< 1200B) is rejected per RFC 9000 §14.1.
        assert!(!router.dispatch(0, src, fake_initial_datagram(42, 100, 200)));

        let datagram = fake_initial_datagram(42, 100, 1200);

        // Closed route is removed and a new connection route is created.
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        router.routes.insert(42, tx);
        assert!(router.dispatch(0, src, datagram.clone()));
        assert!(router.routes.contains_key(&42));

        // Open route with free capacity consumes the datagram without accepting a new connection.
        let (tx, mut rx) = mpsc::channel(1);
        router.routes.insert(42, tx);
        assert!(!router.dispatch(0, src, datagram.clone()));
        assert!(!router.dispatch(0, src, datagram.clone()));
        router.flush();
        assert_eq!(rx.try_recv().unwrap().len(), 2);

        // Closed route detected during flush removes route.
        let (tx, rx2) = mpsc::channel(1);
        router.routes.insert(42, tx);
        assert!(!router.dispatch(0, src, datagram.clone()));
        drop(rx2);
        router.flush();
        assert!(!router.routes.contains_key(&42));

        // Full route drops the datagram on flush.
        let (tx, _rx) = mpsc::channel(1);
        tx.try_send(vec![InboundDatagram {
            src_addr: src,
            socket_idx: 0,
            connected: false,
            datagram: datagram.clone(),
        }])
        .unwrap();
        router.routes.insert(42, tx);
        assert!(!router.dispatch(0, src, datagram.clone()));
        router.flush();

        // max_connections reached while an open route remains.
        let (tx2, _rx2) = mpsc::channel(1);
        router.routes.insert(43, tx2);
        let dg99 = fake_initial_datagram(99, 101, 1200);
        assert_eq!(router.metrics.snapshot().connections_rejected, 0);
        assert!(!router.dispatch(0, src, dg99.clone()));
        assert_eq!(router.metrics.snapshot().connections_rejected, 1);

        // Closed routes are purged before enforcing the connection limit.
        router.routes.clear();
        let (tx3, rx3) = mpsc::channel(1);
        drop(rx3);
        router.routes.insert(43, tx3);
        assert!(router.dispatch(0, src, dg99));
        assert!(router.routes.contains_key(&99));
    }

    #[tokio::test]
    async fn connected_client_socket_rejects_late_control_packet_inbound_route_and_allows_cid_reuse()
     {
        let server_ep = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = server_ep.local_addr().unwrap();
        let client_ep = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client_ep.local_addr().unwrap();

        let cid = 0xE103u64;
        let conn = client_ep.connect(peer_addr, cid).await.unwrap();
        let server_conn = server_ep.accept().await.unwrap();
        drop(conn);
        // 等待 ConnectionActor 退出并关闭对应路由通道。
        tokio::time::sleep(Duration::from_millis(20)).await;

        // 服务端（connected_peer）发来迟到控制包，应触发清理已关闭路由且不被误 accept。
        let _ = server_conn.close(0, b"late".as_slice()).await;
        // 同时向纯客户端 socket 发送未知来源的 Initial 包，不能被误 accept 成入站路由。
        let stray = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        stray.send_to(&fake_initial_datagram(cid, 0xABCD, 1200), client_addr).await.unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while client_ep.metrics.snapshot().active_connections != 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "closed client route should be purged without accepting late packets"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let snap = client_ep.metrics.snapshot();
        assert_eq!(snap.connections_accepted, 0);
        assert_eq!(snap.active_connections, 0);

        // 同 CID 必须能够立即重新 connect 复用。
        let reused = client_ep
            .connect(peer_addr, cid)
            .await
            .expect("same CID must be reusable after late packets on connected client");
        assert_eq!(reused.cid(), cid);
        drop(reused);
        client_ep.close().await;
        server_ep.close().await;
    }

    async fn try_recv_ready(
        sock: &UdpSocket,
        slab: &mut BytesMut,
        connected_peer: Option<SocketAddr>,
    ) -> SocketAddr {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                sock.readable().await.unwrap();
                match try_recv_datagram_into_slab(sock, slab, connected_peer) {
                    Ok(addr) => return addr,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => panic!("unexpected recv error: {e}"),
                }
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn recv_and_try_recv_datagram_connected_and_unconnected() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let mut slab = BytesMut::with_capacity(64);

        client.send_to(b"abc", server_addr).await.unwrap();
        assert_eq!(recv_datagram_into_slab(&server, &mut slab, None).await.unwrap(), client_addr);
        assert_eq!(&slab[..], b"abc");
        slab.clear();
        assert!(try_recv_datagram_into_slab(&server, &mut slab, None).is_err());

        client.send_to(b"def", server_addr).await.unwrap();
        assert_eq!(try_recv_ready(&server, &mut slab, None).await, client_addr);
        assert_eq!(&slab[..], b"def");
        slab.clear();

        let conn_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        conn_sock.connect(client_addr).await.unwrap();
        let conn_addr = conn_sock.local_addr().unwrap();
        client.send_to(b"ghi", conn_addr).await.unwrap();
        assert_eq!(
            recv_datagram_into_slab(&conn_sock, &mut slab, Some(client_addr)).await.unwrap(),
            client_addr
        );
        assert_eq!(&slab[..], b"ghi");
        slab.clear();
        assert!(try_recv_datagram_into_slab(&conn_sock, &mut slab, Some(client_addr)).is_err());

        client.send_to(b"jkl", conn_addr).await.unwrap();
        assert_eq!(try_recv_ready(&conn_sock, &mut slab, Some(client_addr)).await, client_addr);
        assert_eq!(&slab[..], b"jkl");
    }

    #[tokio::test]
    async fn endpoint_connect_after_close_and_batch_receive() {
        let ep = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let ep_addr = ep.local_addr().unwrap();
        ep.close().await;
        assert_eq!(ep.connect(ep_addr, 1).await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);

        // Exercise batched datagram draining in run_demux with a real QUIC v1 connection.
        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let c = client.connect(server_addr, 900).await.unwrap();
        let mut tx = c.open_bi().await.unwrap();
        tx.write_all(b"batch-hello").await.unwrap();
        tx.finish().await.unwrap();
        let conn = server.accept().await.unwrap();
        let mut rx = conn.accept_stream().await.unwrap();
        let mut got = Vec::new();
        rx.read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"batch-hello");
        c.flush().await.unwrap();
        client.close().await;
        server.close().await;
    }

    async fn ipv6_supported() -> bool {
        match UdpSocket::bind("[::]:0").await {
            Ok(_) => true,
            Err(e) if e.kind() == io::ErrorKind::AddrNotAvailable => {
                println!("skipping IPv6 test: {e}");
                false
            },
            Err(e) => panic!("unexpected IPv6 bind error: {e}"),
        }
    }

    #[tokio::test]
    async fn bind_addrs_validation_rejects_invalid_inputs() {
        let empty = Endpoint::bind(Vec::<SocketAddr>::new()).await.unwrap_err();
        assert_eq!(empty.kind(), io::ErrorKind::InvalidInput);
        assert!(empty.to_string().contains("at least one listen address"));

        for (addrs, needle) in [
            (vec!["127.0.0.1:0", "127.0.0.1:0"], "at most one IPv4"),
            (vec!["127.0.0.1:0", "127.0.0.2:0"], "at most one IPv4"),
            (vec!["[::1]:0", "[::1]:0"], "at most one IPv6"),
            (vec!["localhost:0"], "IP:port literal"),
            (vec!["not-an-address"], "IP:port literal"),
            (vec!["[::ffff:127.0.0.1]:0"], "IPv4-mapped IPv6 listen address"),
        ] {
            let err = Endpoint::bind(addrs).await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
            assert!(err.to_string().contains(needle), "unexpected error: {err}");
        }
    }

    #[tokio::test]
    async fn bind_addrs_accepts_single_and_collection_forms() {
        let single_str = Endpoint::bind("127.0.0.1:0").await.unwrap();
        assert_eq!(single_str.local_addrs().unwrap().len(), 1);
        single_str.close().await;

        let single_string = Endpoint::bind(String::from("127.0.0.1:0")).await.unwrap();
        single_string.close().await;

        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let single_addr = Endpoint::bind(addr).await.unwrap();
        single_addr.close().await;

        let slice_ep = Endpoint::bind(&["127.0.0.1:0"][..]).await.unwrap();
        slice_ep.close().await;

        let tuple_ep = Endpoint::bind(("127.0.0.1", 0)).await.unwrap();
        tuple_ep.close().await;

        let ip_tuple_ep = Endpoint::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).await.unwrap();
        ip_tuple_ep.close().await;

        let domain_tuple = Endpoint::bind(("localhost", 0)).await.unwrap_err();
        assert_eq!(domain_tuple.kind(), io::ErrorKind::InvalidInput);
        assert!(domain_tuple.to_string().contains("IP:port literal"));

        let vec_ep = Endpoint::bind(vec![String::from("127.0.0.1:0")]).await.unwrap();
        vec_ep.close().await;

        assert!(vec_ep.local_addrs().unwrap().is_empty());
        assert_eq!(vec_ep.local_addr().unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(
            vec_ep.connect("127.0.0.1:1".parse().unwrap(), 1).await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test]
    async fn dual_stack_zero_ports_coordinate_and_retry() {
        if !ipv6_supported().await {
            return;
        }
        let bound = bind_listen_sockets(
            Some("127.0.0.1:0".parse().unwrap()),
            Some("[::1]:0".parse().unwrap()),
        )
        .unwrap();
        assert_eq!(bound.len(), 2);
        assert!(!bound[0].1);
        assert!(bound[1].1);
        let v4_port = bound[0].0.local_addr().unwrap().port();
        let v6_port = bound[1].0.local_addr().unwrap().port();
        assert_ne!(v4_port, 0);
        assert_eq!(v4_port, v6_port);
        drop(bound);

        // Success on the fifth (last allowed) attempt.
        let attempts = Arc::new(StdMutex::new(0usize));
        let v6_calls = Arc::new(StdMutex::new(0usize));
        let attempts_clone = attempts.clone();
        let v6_clone = v6_calls.clone();
        let bound = bind_listen_sockets_with(
            Some("127.0.0.1:0".parse().unwrap()),
            Some("[::1]:0".parse().unwrap()),
            move |addr| {
                *attempts_clone.lock().unwrap() += 1;
                if addr.is_ipv6() {
                    let mut calls = v6_clone.lock().unwrap();
                    *calls += 1;
                    if *calls < 5 {
                        return Err(io::Error::new(io::ErrorKind::AddrInUse, "simulated conflict"));
                    }
                }
                let socket = std::net::UdpSocket::bind(addr)?;
                socket.set_nonblocking(true)?;
                UdpSocket::from_std(socket)
            },
        )
        .unwrap();
        assert_eq!(*attempts.lock().unwrap(), 10);
        assert_eq!(*v6_calls.lock().unwrap(), 5);
        assert_eq!(
            bound[0].0.local_addr().unwrap().port(),
            bound[1].0.local_addr().unwrap().port()
        );
        drop(bound);
    }

    #[tokio::test]
    async fn bind_listen_sockets_rolls_back_and_preserves_errors() {
        // Exhausting all 5 attempts returns the last AddrInUse and frees IPv4 sockets.
        let ports = Arc::new(StdMutex::new(Vec::new()));
        let ports_clone = ports.clone();
        let v6_calls = Arc::new(StdMutex::new(0usize));
        let v6_clone = v6_calls.clone();
        let err = bind_listen_sockets_with(
            Some("127.0.0.1:0".parse().unwrap()),
            Some("[::1]:0".parse().unwrap()),
            move |addr| {
                if addr.is_ipv4() {
                    let socket = std::net::UdpSocket::bind(addr)?;
                    ports_clone.lock().unwrap().push(socket.local_addr()?.port());
                    socket.set_nonblocking(true)?;
                    UdpSocket::from_std(socket)
                } else {
                    *v6_clone.lock().unwrap() += 1;
                    Err(io::Error::new(io::ErrorKind::AddrInUse, "simulated conflict"))
                }
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
        assert_eq!(*v6_calls.lock().unwrap(), 5);
        assert_eq!(ports.lock().unwrap().len(), 5);
        for &port in ports.lock().unwrap().iter() {
            std::net::UdpSocket::bind(("127.0.0.1", port)).unwrap();
        }

        // Non-AddrInUse errors are not retried and keep their original kind.
        let ports = Arc::new(StdMutex::new(Vec::new()));
        let ports_clone = ports.clone();
        let v6_calls = Arc::new(StdMutex::new(0usize));
        let v6_clone = v6_calls.clone();
        let err = bind_listen_sockets_with(
            Some("127.0.0.1:0".parse().unwrap()),
            Some("[::1]:0".parse().unwrap()),
            move |addr| {
                if addr.is_ipv4() {
                    let socket = std::net::UdpSocket::bind(addr)?;
                    ports_clone.lock().unwrap().push(socket.local_addr()?.port());
                    socket.set_nonblocking(true)?;
                    UdpSocket::from_std(socket)
                } else {
                    *v6_clone.lock().unwrap() += 1;
                    Err(io::Error::new(io::ErrorKind::PermissionDenied, "denied"))
                }
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(*v6_calls.lock().unwrap(), 1);
        for &port in ports.lock().unwrap().iter() {
            std::net::UdpSocket::bind(("127.0.0.1", port)).unwrap();
        }

        // One zero port binds the explicit family first, then reuses its port without retry.
        let explicit_v4 = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = explicit_v4.local_addr().unwrap().port();
        drop(explicit_v4);
        let order = Arc::new(StdMutex::new(Vec::new()));
        let order_clone = order.clone();
        let bound = bind_listen_sockets_with(
            Some(SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), port)),
            Some("[::1]:0".parse().unwrap()),
            move |addr| {
                order_clone.lock().unwrap().push(addr);
                let socket = std::net::UdpSocket::bind(addr)?;
                socket.set_nonblocking(true)?;
                UdpSocket::from_std(socket)
            },
        )
        .unwrap();
        assert_eq!(bound[0].0.local_addr().unwrap().port(), port);
        assert_eq!(bound[1].0.local_addr().unwrap().port(), port);
        let order = order.lock().unwrap();
        assert!(order[0].is_ipv4());
        assert_eq!(order[0].port(), port);
        assert!(order[1].is_ipv6());
        assert_eq!(order[1].port(), port);
        drop(order);
        drop(bound);

        // Explicit conflict rolls back the first socket without retry.
        let occupied_v6 = bind_udp_socket("[::1]:0".parse().unwrap()).unwrap();
        let port = occupied_v6.local_addr().unwrap().port();
        let v4_probe = std::net::UdpSocket::bind(("127.0.0.1", port));
        if v4_probe.is_ok() {
            drop(v4_probe);
            let err = bind_listen_sockets(
                Some(SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), port)),
                Some(SocketAddr::new(IpAddr::V6(std::net::Ipv6Addr::LOCALHOST), port)),
            )
            .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
            std::net::UdpSocket::bind(("127.0.0.1", port)).unwrap();
        }
        drop(occupied_v6);
    }

    #[tokio::test]
    async fn local_addrs_order_and_ipv4_mapped_peer_normalization() {
        if !ipv6_supported().await {
            return;
        }
        let dual = Endpoint::bind(["127.0.0.1:0", "[::1]:0"]).await.unwrap();
        let addrs = dual.local_addrs().unwrap();
        assert_eq!(addrs.len(), 2);
        assert!(addrs[0].is_ipv4());
        assert!(addrs[1].is_ipv6());
        assert_eq!(addrs[0].port(), addrs[1].port());
        assert_eq!(dual.local_addr().unwrap(), addrs[0]);
        let debug = format!("{dual:?}");
        assert!(debug.contains(&addrs[0].to_string()));
        assert!(debug.contains(&addrs[1].to_string()));

        let v6_only = Endpoint::bind("[::1]:0").await.unwrap();
        let v6_addr = v6_only.local_addr().unwrap();
        assert!(v6_addr.is_ipv6());
        assert_eq!(v6_only.local_addrs().unwrap(), vec![v6_addr]);
        assert_eq!(
            v6_only.connect("127.0.0.1:9".parse().unwrap(), 1).await.unwrap_err().kind(),
            io::ErrorKind::AddrNotAvailable
        );

        let v4_only = Endpoint::bind("127.0.0.1:0").await.unwrap();
        assert_eq!(
            v4_only.connect("[::1]:9".parse().unwrap(), 1).await.unwrap_err().kind(),
            io::ErrorKind::AddrNotAvailable
        );

        let mapped = normalize_peer_addr("[::ffff:127.0.0.1]:1234".parse().unwrap());
        assert_eq!(mapped, "127.0.0.1:1234".parse::<SocketAddr>().unwrap());
        assert_eq!(
            normalize_peer_addr("[::1]:1234".parse().unwrap()),
            "[::1]:1234".parse::<SocketAddr>().unwrap()
        );

        dual.close().await;
        dual.close().await;
        v6_only.close().await;
        v4_only.close().await;
    }

    #[tokio::test]
    async fn ergonomic_client_server_and_config_builders() {
        let cfg = EndpointConfig::default()
            .with_alpn([b"custom-proto".as_slice()])
            .with_server_name("localhost")
            .with_global_buffer_bytes(128 * 1024 * 1024)
            .with_idle_timeout(Some(Duration::from_secs(15)))
            .with_keep_alive_interval(Some(Duration::from_secs(5)));
        assert_eq!(cfg.alpn_protocols, vec![b"custom-proto".to_vec()]);
        assert_eq!(cfg.server_name, "localhost");
        assert_eq!(cfg.global_buffer_bytes, 128 * 1024 * 1024);
        assert_eq!(cfg.idle_timeout, Some(Duration::from_secs(15)));
        assert_eq!(cfg.keep_alive_interval, Some(Duration::from_secs(5)));
        cfg.validate().unwrap();

        let server = Endpoint::server("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();
        let client = Endpoint::client().await.unwrap();
        let (c_res, s_res) = tokio::join!(client.connect_addr(addr), server.accept());
        let c_conn = c_res.unwrap();
        let s_conn = s_res.unwrap();
        assert_eq!(c_conn.alpn_protocol().as_deref(), Some(b"spate".as_slice()));
        let _ = c_conn.close(0, b"ok".as_slice()).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), s_conn.closed()).await;
        client.close().await;
        server.close().await;
    }

    #[tokio::test]
    async fn dispatch_accept_backlog_rejects_new_connection_without_route() {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let (accept_tx, mut accept_rx) = mpsc::channel(1);
        let config =
            EndpointConfig { max_connections: 4, max_accept_backlog: 1, ..Default::default() };
        let metrics = Arc::new(EndpointMetrics::default());
        let mut router = DemuxRouter::new(
            vec![(socket.clone(), false)],
            accept_tx,
            config.clone(),
            metrics.clone(),
            BudgetPool::new(&config),
        )
        .unwrap();
        let src: SocketAddr = "127.0.0.1:40001".parse().unwrap();
        let datagram = |cid: u64| fake_initial_datagram(cid, cid + 1000, 1200);

        assert!(router.dispatch(0, src, datagram(42)));
        assert_eq!(router.routes.len(), 1);
        assert_eq!(metrics.snapshot().active_connections, 1);

        // 队列已满时，非 Initial（如 1-RTT Short Header）未知 CID 不计入拒绝；Initial 重试单独计数。
        let mut short_pkt = vec![0x41u8];
        short_pkt.extend_from_slice(&43u64.to_be_bytes());
        short_pkt.resize(32, 0);
        assert!(!router.dispatch(0, src, BytesMut::from(short_pkt.as_slice())));
        assert_eq!(metrics.snapshot().connections_rejected, 0);
        for attempts in 1..=2 {
            assert!(!router.dispatch(0, src, datagram(43)));
            assert_eq!(metrics.snapshot().connections_rejected, attempts);
        }
        assert_eq!(router.routes.len(), 1);
        assert!(!router.routes.contains_key(&43));
        assert_eq!(metrics.snapshot().active_connections, 1);

        // 关闭 accept_rx 后不应接受新连接。
        accept_rx.close();
        assert!(!router.dispatch(0, src, datagram(44)));
        assert_eq!(metrics.snapshot().connections_rejected, 2);
    }

    #[test]
    fn batch_pool_recycles_lock_free_for_both_demux_and_thread_local() {
        // Demux path: recycled batch returns through lock-free mpsc channel to the router.
        let (demux_pool, mut rx) = new_demux_batch_pool();
        let batch = Vec::with_capacity(16);
        let ptr = batch.as_ptr();
        recycle_pkt_batch(&demux_pool, batch);
        let recycled = rx.try_recv().expect("demux pool must receive recycled batch");
        assert_eq!(recycled.as_ptr(), ptr);
        assert!(recycled.is_empty());

        // Oversized batch (> 128 capacity) is dropped rather than retained.
        let huge = Vec::with_capacity(256);
        recycle_pkt_batch(&demux_pool, huge);
        assert!(rx.try_recv().is_err(), "oversized batch must not be pooled");

        // Thread-local path (`own_socket` clients): recycles in TLS without locks or channels.
        let tls_pool = new_batch_pool();
        let b2 = Vec::with_capacity(24);
        let ptr2 = b2.as_ptr();
        recycle_pkt_batch(&tls_pool, b2);
        let taken = take_pkt_batch(&tls_pool);
        assert_eq!(taken.as_ptr(), ptr2);
        assert_eq!(taken.capacity(), 24);
    }
}
