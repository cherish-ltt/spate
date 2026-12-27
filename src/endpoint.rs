use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rustc_hash::FxHashMap;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::budget::{BudgetPool, RECV_CONN_FLOOR, SEND_CONN_FLOOR, broken_pipe, pool_split};
use crate::connection::{Connection, ConnectionIngress, FecMode, spawn_connection};
use crate::protocol::{MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN, Packet};
use crate::udp_batch::{RxSlab, try_recv_batch};

const DEMUX_CONN_CHANNEL_CAP: usize = 128;
const DEMUX_SLAB_INIT: usize = 64 * 1024;
const DEMUX_SLAB_MAX: usize = 256 * 1024;
const BATCH_POOL_CAP: usize = 64;
const PACKET_OVERHEAD_BYTES: usize = 16 + 1 + 8 + 8 + 2; // PacketHeader(16) + StreamFrameHdr(19)
const DUAL_STACK_ZERO_PORT_ATTEMPTS: usize = 5;
pub(crate) const OWN_SOCKET_IDX: u8 = u8::MAX;
const RECV_BATCH_SLICE_CAP: usize = 64;

/// One inbound datagram paired with the listen-socket slot index that received it.
pub(crate) struct InboundDatagram {
    pub(crate) src_addr: SocketAddr,
    pub(crate) socket_idx: u8,
    pub(crate) connected: bool,
    pub(crate) datagram: Bytes,
}

pub(crate) type PktBatch = Vec<InboundDatagram>;
pub(crate) type BatchPool = Arc<StdMutex<Vec<PktBatch>>>;

#[inline]
pub(crate) fn new_batch_pool() -> BatchPool {
    Arc::new(StdMutex::new(Vec::with_capacity(BATCH_POOL_CAP)))
}

#[inline]
pub(crate) fn take_pkt_batch(pool: &BatchPool) -> PktBatch {
    pool.try_lock().ok().and_then(|mut g| g.pop()).unwrap_or_else(|| Vec::with_capacity(8))
}

#[inline]
pub(crate) fn recycle_pkt_batch(pool: &BatchPool, mut batch: PktBatch) {
    batch.clear();
    if batch.capacity() <= 128
        && let Ok(mut g) = pool.try_lock()
        && g.len() < BATCH_POOL_CAP
    {
        g.push(batch);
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
}

impl fmt::Debug for EndpointConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EndpointConfig")
            .field("max_chunk_size", &self.max_chunk_size)
            .field("has_outbound_filter", &self.outbound_filter.is_some())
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
        }
    }
}

impl EndpointConfig {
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
        reply: oneshot::Sender<io::Result<Connection>>,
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
/// connections by `CID`.
pub struct Endpoint {
    sockets: StdMutex<Vec<(Arc<UdpSocket>, bool)>>,
    cmd_tx: mpsc::Sender<DemuxCmd>,
    accept_rx: Mutex<mpsc::Receiver<Connection>>,
    metrics: Arc<EndpointMetrics>,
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
        let router = DemuxRouter::new(slots.clone(), accept_tx, config, metrics.clone(), budget);
        let demux_handle = tokio::spawn(run_demux(router, cmd_rx, metrics.clone()));
        Ok(Self {
            sockets: StdMutex::new(slots),
            cmd_tx,
            accept_rx: Mutex::new(accept_rx),
            metrics,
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

    /// Creates an outbound [`Connection`] associated with `cid` targeting `addr`.
    pub async fn connect(&self, addr: SocketAddr, cid: u64) -> io::Result<Connection> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DemuxCmd::RegisterClient { cid, peer_addr: addr, reply })
            .await
            .map_err(|_| broken_pipe("endpoint closed"))?;
        rx.await.map_err(|_| broken_pipe("demux task stopped"))?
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
    routes: FxHashMap<u64, mpsc::Sender<PktBatch>>,
    recv_error: Arc<OnceLock<io::ErrorKind>>,
    recv_error_notify: Arc<Notify>,
    pending_batches: FxHashMap<u64, (mpsc::Sender<PktBatch>, PktBatch)>,
    batch_pool: BatchPool,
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
    ) -> Self {
        Self {
            sockets,
            connected_peers: [None, None],
            has_accepted_inbound: [false, false],
            accept_tx,
            config,
            routes: FxHashMap::default(),
            recv_error: Arc::default(),
            recv_error_notify: Arc::new(Notify::new()),
            pending_batches: FxHashMap::default(),
            batch_pool: new_batch_pool(),
            metrics,
            budget,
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
        datagram: Bytes,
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
        for (cid, (tx, batch)) in self.pending_batches.drain() {
            if batch.is_empty() {
                recycle_pkt_batch(&self.batch_pool, batch);
                continue;
            }
            if let Err(err) = tx.try_send(batch) {
                match err {
                    mpsc::error::TrySendError::Closed(b) => {
                        self.routes.remove(&cid);
                        closed_any = true;
                        recycle_pkt_batch(&self.batch_pool, b);
                    },
                    mpsc::error::TrySendError::Full(b) => recycle_pkt_batch(&self.batch_pool, b),
                }
            }
        }
        if closed_any {
            self.sync_active_connections();
        }
    }

    fn open_route(
        &mut self,
        cid: u64,
        peer_addr: SocketAddr,
        socket_idx: usize,
        role: (bool, bool),
    ) -> (mpsc::Sender<PktBatch>, Connection) {
        let (pkt_tx, pkt_rx) = mpsc::channel(DEMUX_CONN_CHANNEL_CAP);
        let ingress = ConnectionIngress {
            socket: self.sockets[socket_idx].0.clone(),
            listen_sockets: self.listen_pair(),
            cur_socket_idx: socket_idx as u8,
            pkt_rx,
            recv_error: self.recv_error.clone(),
            recv_error_notify: self.recv_error_notify.clone(),
            batch_pool: self.batch_pool.clone(),
        };
        let conn = spawn_connection(
            (cid, peer_addr),
            ingress,
            self.config.clone(),
            role,
            self.budget.clone(),
        );
        self.routes.insert(cid, pkt_tx.clone());
        self.sync_active_connections();
        (pkt_tx, conn)
    }

    fn dispatch(&mut self, socket_idx: usize, src_addr: SocketAddr, datagram: Bytes) -> bool {
        if datagram.len() < PACKET_HEADER_LEN {
            return false;
        }
        let cid = u64::from_be_bytes(datagram[0..8].try_into().expect("8-byte header prefix"));
        if self.pending_batches.contains_key(&cid) {
            let entry = self.inbound_datagram(socket_idx, src_addr, datagram);
            let mut closed = false;
            if let Some((tx, batch)) = self.pending_batches.get_mut(&cid) {
                batch.push(entry);
                if batch.len() >= RECV_BATCH_SLICE_CAP {
                    let full_batch = std::mem::replace(batch, take_pkt_batch(&self.batch_pool));
                    if let Err(err) = tx.try_send(full_batch) {
                        match err {
                            mpsc::error::TrySendError::Closed(b) => {
                                closed = true;
                                recycle_pkt_batch(&self.batch_pool, b);
                            },
                            mpsc::error::TrySendError::Full(b) => {
                                recycle_pkt_batch(&self.batch_pool, b);
                            },
                        }
                    }
                }
            }
            if closed {
                self.pending_batches.remove(&cid);
                self.routes.remove(&cid);
                self.sync_active_connections();
            }
            return false;
        }
        if let Some(tx) = self.routes.get(&cid) {
            if !tx.is_closed() {
                let tx = tx.clone();
                let mut batch = take_pkt_batch(&self.batch_pool);
                batch.push(self.inbound_datagram(socket_idx, src_addr, datagram));
                self.pending_batches.insert(cid, (tx, batch));
                return false;
            }
            self.routes.remove(&cid);
            self.sync_active_connections();
        }
        // 已作为纯客户端 connect(peer_addr) 的 socket 不再为未知或已关闭的 CID 创建入站路由，
        // 避免连接 drop 后对端迟到/PTO 重传的控制帧被误 accept 成幽灵入站连接阻塞同 CID 复用。
        if self.connected_peers[socket_idx].is_some() {
            return false;
        }
        let Ok(false) = Packet::validate_scan(&datagram) else {
            return false;
        };
        if self.routes.len() >= self.config.max_connections {
            self.routes.retain(|_, tx| !tx.is_closed());
            self.sync_active_connections();
            if self.routes.len() >= self.config.max_connections {
                self.metrics.connections_rejected.fetch_add(1, Ordering::Relaxed);
                return false;
            }
        }
        // 仅在新 CID 通过校验后预留队列位置，确保在唤醒 accept() 前即可提交计数，无需回滚。
        let permit = match self.accept_tx.clone().try_reserve_owned() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.connections_rejected.fetch_add(1, Ordering::Relaxed);
                return false;
            },
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        };
        let connected = self.connected_peers[socket_idx] == Some(src_addr);
        let (pkt_tx, conn) = self.open_route(cid, src_addr, socket_idx, (true, connected));
        let mut batch = take_pkt_batch(&self.batch_pool);
        batch.push(self.inbound_datagram(socket_idx, src_addr, datagram));
        let _ = pkt_tx.try_send(batch);
        self.metrics.connections_accepted.fetch_add(1, Ordering::Relaxed);
        self.metrics.accept_backlog.fetch_add(1, Ordering::Relaxed);
        permit.send(conn);
        self.has_accepted_inbound[socket_idx] = true;
        true
    }

    async fn register_client(&mut self, cid: u64, peer_addr: SocketAddr) -> io::Result<Connection> {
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
        let (_, conn) = self.open_route(cid, peer_addr, socket_idx, (false, is_connected));
        Ok(conn)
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
    mut on_datagram: impl FnMut(SocketAddr, Bytes),
) {
    on_datagram(src_addr, rx.slab.split().freeze());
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
                Some(DemuxCmd::RegisterClient { cid, peer_addr, reply }) => {
                    router.flush();
                    let res = router.register_client(cid, peer_addr).await;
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

        let mut s1_tx = conn1.open_stream(1).await.unwrap();
        // Opening duplicate stream ID returns AlreadyExists
        assert_eq!(conn1.open_stream(1).await.unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        let mut s2_tx = conn2.open_stream(1).await.unwrap();

        s1_tx.write_all(b"msg-for-1001").await.unwrap();
        s1_tx.finish().await.unwrap();
        s2_tx.write_all(b"msg-for-1002").await.unwrap();
        s2_tx.finish().await.unwrap();

        let srv_c1 = server.accept().await.unwrap();
        let srv_c2 = server.accept().await.unwrap();

        let mut received = FxHashMap::default();
        let mut srv_conns = Vec::new();
        for srv_conn in [srv_c1, srv_c2] {
            let mut st = srv_conn.accept_stream().await.unwrap();
            let mut buf = Vec::new();
            st.read_to_end(&mut buf).await.unwrap();
            received.insert(srv_conn.cid(), buf);
            srv_conns.push(srv_conn);
        }

        assert_eq!(received.get(&1001).unwrap(), b"msg-for-1001");
        assert_eq!(received.get(&1002).unwrap(), b"msg-for-1002");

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
        let mut s = conn.open_stream(1).await.unwrap();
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
        let client = Endpoint::bind("127.0.0.1:0").await.unwrap();

        let c1 = client.connect(server_addr, 1).await.unwrap();
        let mut s1 = c1.open_stream(1).await.unwrap();
        s1.write_all(b"ok").await.unwrap();
        c1.flush().await.unwrap();
        let _srv1 = server.accept().await.unwrap();

        // Second CID exceeds max_connections=1 and is dropped by demux
        let c2 = client.connect(server_addr, 2).await.unwrap();
        let mut s2 = c2.open_stream(1).await.unwrap();
        s2.write_all(b"rejected").await.unwrap();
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

    #[tokio::test]
    async fn dispatch_datagram_routes_and_limits() {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let (accept_tx, mut accept_rx) = mpsc::channel(4);
        let config = EndpointConfig { max_connections: 1, ..EndpointConfig::default() };
        let metrics = Arc::new(EndpointMetrics::default());
        let mut router = DemuxRouter::new(
            vec![(socket.clone(), false)],
            accept_tx,
            config.clone(),
            metrics,
            BudgetPool::new(&config),
        );
        let src: SocketAddr = "127.0.0.1:40000".parse().unwrap();

        assert!(!router.dispatch(0, src, bytes::Bytes::from_static(b"bad")));

        let mut buf = BytesMut::new();
        Packet { header: crate::protocol::PacketHeader { cid: 42, pn: 1 }, frames: vec![] }
            .encode(&mut buf)
            .unwrap();
        let datagram = bytes::Bytes::from(buf.to_vec());
        let mut bad_frame = buf.clone();
        bad_frame.extend_from_slice(&[0x99]);
        assert!(!router.dispatch(0, src, bad_frame.freeze()));

        // Closed route is removed and a new connection is created.
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        router.routes.insert(42, tx);
        assert!(router.dispatch(0, src, datagram.clone()));
        assert!(accept_rx.try_recv().is_ok());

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
        let mut buf99 = BytesMut::new();
        Packet { header: crate::protocol::PacketHeader { cid: 99, pn: 1 }, frames: vec![] }
            .encode(&mut buf99)
            .unwrap();
        let dg99 = buf99.freeze();
        // 畸形包、已有路由上的数据及路由通道满都不是接入拒绝。
        assert_eq!(router.metrics.snapshot().connections_accepted, 1);
        assert_eq!(router.metrics.snapshot().connections_rejected, 0);
        assert!(!router.dispatch(0, src, dg99.clone()));
        assert_eq!(router.metrics.snapshot().connections_rejected, 1);

        // Closed routes are purged before enforcing the connection limit.
        router.routes.clear();
        let (tx3, rx3) = mpsc::channel(1);
        drop(rx3);
        router.routes.insert(43, tx3);
        assert!(router.dispatch(0, src, dg99));
        assert!(accept_rx.try_recv().is_ok());
    }

    #[tokio::test]
    async fn connected_client_socket_rejects_late_control_packet_inbound_route_and_allows_cid_reuse()
     {
        let peer_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_sock.local_addr().unwrap();
        let client_ep = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client_ep.local_addr().unwrap();

        let cid = 0xE103u64;
        let conn = client_ep.connect(peer_addr, cid).await.unwrap();
        drop(conn);
        // 等待 ConnectionActor 退出并关闭对应路由通道。
        tokio::time::sleep(Duration::from_millis(20)).await;

        // 模拟对端在客户端 drop 后迟到/PTO 重传的 MaxStreamData 与 MaxData 控制包。
        for (pn, frame) in [
            (
                10u64,
                crate::protocol::Frame::MaxStreamData { stream_id: 1, max_offset: 2 * 1024 * 1024 },
            ),
            (11u64, crate::protocol::Frame::MaxData { max_offset: 4 * 1024 * 1024 }),
        ] {
            let mut buf = BytesMut::new();
            Packet { header: crate::protocol::PacketHeader { cid, pn }, frames: vec![frame] }
                .encode(&mut buf)
                .unwrap();
            peer_sock.send_to(&buf, client_addr).await.unwrap();
        }
        // 等待 demux 消化完上述控制包并将旧路由清理为 0。
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while client_ep.metrics.snapshot().active_connections != 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "closed client route should be purged without accepting late control packets"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // 纯客户端已 connect 的 socket 不应把上述控制包误 accept 成新的入站路由。
        let snap = client_ep.metrics.snapshot();
        assert_eq!(snap.connections_accepted, 0);
        assert_eq!(snap.active_connections, 0);

        // 同 CID 必须能够立即重新 connect 复用。
        let reused = client_ep
            .connect(peer_addr, cid)
            .await
            .expect("same CID must be reusable after late control packets on connected client");
        assert_eq!(reused.cid(), cid);
        drop(reused);
        client_ep.close().await;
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

        // Exercise batched datagram draining in run_demux.
        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let raw = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut buf = BytesMut::new();
        Packet { header: crate::protocol::PacketHeader { cid: 900, pn: 1 }, frames: vec![] }
            .encode(&mut buf)
            .unwrap();
        for _ in 0..3 {
            raw.send_to(&buf, server_addr).await.unwrap();
        }
        let conn = server.accept().await.unwrap();
        assert_eq!(conn.cid(), 900);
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
        );
        let src: SocketAddr = "127.0.0.1:40001".parse().unwrap();
        let datagram = |cid: u64| {
            let mut buf = BytesMut::new();
            Packet { header: crate::protocol::PacketHeader { cid, pn: 1 }, frames: vec![] }
                .encode(&mut buf)
                .unwrap();
            bytes::Bytes::from(buf.to_vec())
        };

        assert!(router.dispatch(0, src, datagram(42)));
        assert_eq!(router.routes.len(), 1);
        assert_eq!(metrics.snapshot().active_connections, 1);
        assert_eq!(metrics.snapshot().accept_backlog, 1);

        // 队列已满时，未知 CID 的纯 ACK 不计入拒绝；同一 CID 的每次接入重试单独计数。
        let mut ack = BytesMut::new();
        Packet {
            header: crate::protocol::PacketHeader { cid: 43, pn: 1 },
            frames: vec![crate::protocol::Frame::ack_from_pns(1, 0, &[])],
        }
        .encode(&mut ack)
        .unwrap();
        assert!(!router.dispatch(0, src, ack.freeze()));
        assert_eq!(metrics.snapshot().connections_rejected, 0);
        for attempts in 1..=2 {
            assert!(!router.dispatch(0, src, datagram(43)));
            assert_eq!(metrics.snapshot().connections_rejected, attempts);
        }
        assert_eq!(router.routes.len(), 1);
        assert!(!router.routes.contains_key(&43));
        assert_eq!(metrics.snapshot().active_connections, 1);
        assert_eq!(metrics.snapshot().accept_backlog, 1);
        assert_eq!(metrics.snapshot().connections_accepted, 1);

        let _first = accept_rx.try_recv().unwrap();
        metrics.accept_backlog.fetch_sub(1, Ordering::Relaxed);
        assert!(router.dispatch(0, src, datagram(43)));
        assert_eq!(router.routes.len(), 2);
        assert_eq!(metrics.snapshot().active_connections, 2);
        assert_eq!(metrics.snapshot().accept_backlog, 1);
        assert_eq!(metrics.snapshot().connections_accepted, 2);

        accept_rx.close();
        assert!(!router.dispatch(0, src, datagram(44)));
        assert_eq!(metrics.snapshot().connections_rejected, 2);
        assert_eq!(metrics.snapshot().connections_accepted, 2);
    }
}
