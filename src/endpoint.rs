use std::collections::HashMap;
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::budget::{BudgetPool, RECV_CONN_FLOOR, SEND_CONN_FLOOR, pool_split};
use crate::connection::{Connection, spawn_connection};
use crate::protocol::{Frame, MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN, Packet};

const DEMUX_CONN_CHANNEL_CAP: usize = 128;
const DEMUX_PKT_CHANNEL_CAP: usize = 1024;
const DEMUX_PKT_BATCH_SIZE: usize = 64;
const DEMUX_SLAB_CAP: usize = 1024 * 1024;
const PACKET_OVERHEAD_BYTES: usize = 16 + 1 + 8 + 8 + 2; // PacketHeader(16) + StreamFrameHdr(19)
const DUAL_STACK_ZERO_PORT_ATTEMPTS: usize = 5;

/// One inbound datagram paired with the endpoint listen socket that received it.
pub(crate) struct InboundDatagram {
    pub(crate) src_addr: SocketAddr,
    pub(crate) socket: Arc<UdpSocket>,
    pub(crate) connected: bool,
    pub(crate) datagram: Bytes,
}

pub(crate) type PktBatch = Vec<InboundDatagram>;

/// Conversion trait for listen addresses accepted by [`Endpoint::bind`] and
/// [`Endpoint::bind_with_config`].
pub trait IntoBindAddrs {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>>;
}

impl IntoBindAddrs for SocketAddr {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![self])
    }
}

impl IntoBindAddrs for SocketAddrV4 {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::V4(self)])
    }
}

impl IntoBindAddrs for SocketAddrV6 {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::V6(self)])
    }
}

impl IntoBindAddrs for (IpAddr, u16) {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(self.0, self.1)])
    }
}

impl IntoBindAddrs for (Ipv4Addr, u16) {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(IpAddr::V4(self.0), self.1)])
    }
}

impl IntoBindAddrs for (Ipv6Addr, u16) {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        Ok(vec![SocketAddr::new(IpAddr::V6(self.0), self.1)])
    }
}

impl IntoBindAddrs for (&str, u16) {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        let ip = self.0.parse::<IpAddr>().map_err(|_| invalid_listen_addr(self.0))?;
        Ok(vec![SocketAddr::new(ip, self.1)])
    }
}

impl IntoBindAddrs for (String, u16) {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        (self.0.as_str(), self.1).into_bind_addrs()
    }
}

impl IntoBindAddrs for &str {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        let addr = self.parse::<SocketAddr>().map_err(|_| invalid_listen_addr(self))?;
        Ok(vec![addr])
    }
}

impl IntoBindAddrs for String {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        self.as_str().into_bind_addrs()
    }
}

impl<T: IntoBindAddrs> IntoBindAddrs for Vec<T> {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        let mut addrs = Vec::new();
        for item in self {
            addrs.extend(item.into_bind_addrs()?);
        }
        Ok(addrs)
    }
}

impl<T: IntoBindAddrs + Clone> IntoBindAddrs for &[T] {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        let mut addrs = Vec::new();
        for item in self {
            addrs.extend((*item).clone().into_bind_addrs()?);
        }
        Ok(addrs)
    }
}

impl<T: IntoBindAddrs, const N: usize> IntoBindAddrs for [T; N] {
    fn into_bind_addrs(self) -> io::Result<Vec<SocketAddr>> {
        let mut addrs = Vec::new();
        for item in self {
            addrs.extend(item.into_bind_addrs()?);
        }
        Ok(addrs)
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
    pub initial_cwnd: usize,
    pub min_cwnd: usize,
    pub max_cwnd: usize,
    pub max_inflight_bytes: usize,
    pub fast_loss_threshold: Option<u64>,
    pub max_connections: usize,
    pub max_concurrent_streams: usize,
    /// Global send + receive buffer budget shared dynamically across active connections.
    ///
    /// Split into a send pool (`global_buffer_bytes * send_budget_ratio / 100`) and a receive
    /// pool (the remainder); each pool is divided equally among connections active on that side.
    pub global_buffer_bytes: usize,
    /// Percentage (1..=99) of `global_buffer_bytes` reserved for the send pool.
    pub send_budget_ratio: u8,
    /// Maximum receive window per connection (per-connection cap for the dynamic receive share).
    ///
    /// Byte-based, not message-based: it does not bound the number of buffered application
    /// messages or transport chunks. Applications with bounded downstream queues should stop
    /// reading when the queue is full.
    pub max_conn_recv_bytes: usize,
    /// Maximum queued plus unacknowledged outbound bytes per connection (per-connection cap
    /// for the dynamic send share).
    ///
    /// Writes wait asynchronously when this budget is exhausted; contiguous acknowledgements
    /// release budget, and `StopSending` or connection termination releases remaining budget.
    pub max_send_buffer_bytes: usize,
    /// Capacity of the endpoint `accept()` queue.
    ///
    /// When full, first packets of new connections are dropped without creating a route or actor.
    pub max_accept_backlog: usize,
    pub idle_timeout: Option<Duration>,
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
            initial_cwnd: 64,
            min_cwnd: 8,
            max_cwnd: 128,
            max_inflight_bytes: 2 * 1024 * 1024,
            fast_loss_threshold: Some(3),
            max_connections: 1_024,
            max_concurrent_streams: 1_024,
            global_buffer_bytes: 1024 * 1024 * 1024,
            send_budget_ratio: 50,
            max_conn_recv_bytes: 4 * 1024 * 1024,
            max_send_buffer_bytes: 4 * 1024 * 1024,
            max_accept_backlog: 1_024,
            idle_timeout: Some(Duration::from_secs(30)),
            log_migrations: true,
            outbound_filter: None,
        }
    }
}

impl EndpointConfig {
    /// Validates configuration invariants before binding a socket.
    pub fn validate(&self) -> io::Result<()> {
        let max_payload = MAX_DATAGRAM_SIZE - PACKET_OVERHEAD_BYTES;
        let err = |msg: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, msg));
        if !(1..=max_payload).contains(&self.max_chunk_size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("max_chunk_size must be in 1..={max_payload}"),
            ));
        }
        if self.min_cwnd == 0
            || self.max_cwnd < self.min_cwnd
            || self.rto.is_zero()
            || self.max_inflight_bytes == 0
            || self.ack_batch_threshold == 0
            || self.max_connections == 0
            || self.max_concurrent_streams == 0
            || self.global_buffer_bytes == 0
            || !(1..=99).contains(&self.send_budget_ratio)
            || self.max_conn_recv_bytes == 0
            || self.max_send_buffer_bytes == 0
            || self.max_accept_backlog == 0
            || self.idle_timeout.is_some_and(|d| d.is_zero())
        {
            return err("invalid endpoint configuration limit");
        }
        if self.max_send_buffer_bytes < SEND_CONN_FLOOR
            || self.max_conn_recv_bytes < RECV_CONN_FLOOR
        {
            return err("per-connection send/receive cap must be at least 64 KiB");
        }
        let (send_pool, recv_pool) = pool_split(self);
        let floor_total = self.max_connections.saturating_mul(SEND_CONN_FLOOR);
        if send_pool < floor_total
            || recv_pool < self.max_connections.saturating_mul(RECV_CONN_FLOOR)
        {
            return err("global_buffer_bytes split must cover max_connections * 64 KiB per side");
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

#[derive(Clone)]
struct ListenSocket {
    socket: Arc<UdpSocket>,
    is_v6: bool,
    connected_peer: Arc<RwLock<Option<SocketAddr>>>,
}

/// Snapshot of endpoint-level telemetry counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EndpointStats {
    pub active_connections: usize,
    pub accept_backlog: usize,
}

#[derive(Default)]
struct EndpointMetrics {
    active_connections: AtomicUsize,
    accept_backlog: AtomicUsize,
}

impl EndpointMetrics {
    fn snapshot(&self) -> EndpointStats {
        EndpointStats {
            active_connections: self.active_connections.load(Ordering::Relaxed),
            accept_backlog: self.accept_backlog.load(Ordering::Relaxed),
        }
    }
}

/// UDP endpoint owning one IPv4 and/or one IPv6 listen socket and multiplexing
/// connections by `CID`.
pub struct Endpoint {
    sockets: StdMutex<Vec<ListenSocket>>,
    cmd_tx: mpsc::Sender<DemuxCmd>,
    accept_rx: Mutex<mpsc::Receiver<Connection>>,
    metrics: Arc<EndpointMetrics>,
    demux_handle: JoinHandle<()>,
    recv_handles: StdMutex<Vec<JoinHandle<()>>>,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.demux_handle.abort();
        let handles =
            std::mem::take(&mut *self.recv_handles.lock().unwrap_or_else(|e| e.into_inner()));
        for handle in handles {
            handle.abort();
        }
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let addrs: Vec<SocketAddr> = self
            .sockets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|slot| slot.socket.local_addr().ok())
            .collect();
        f.debug_struct("Endpoint").field("local_addrs", &addrs).finish()
    }
}

impl Endpoint {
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
        let bound = bind_listen_sockets(v4, v6)?;
        let slots: Vec<ListenSocket> = bound
            .into_iter()
            .map(|(socket, is_v6)| ListenSocket {
                socket,
                is_v6,
                connected_peer: Arc::new(RwLock::new(None)),
            })
            .collect();
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (accept_tx, accept_rx) = mpsc::channel(config.max_accept_backlog);
        let metrics = Arc::new(EndpointMetrics::default());
        let (pkt_tx, pkt_rx) = mpsc::channel(DEMUX_PKT_CHANNEL_CAP / DEMUX_PKT_BATCH_SIZE);
        let recv_handles = slots
            .iter()
            .enumerate()
            .map(|(idx, slot)| {
                tokio::spawn(run_socket_recv(
                    slot.socket.clone(),
                    idx,
                    slot.connected_peer.clone(),
                    pkt_tx.clone(),
                ))
            })
            .collect();
        drop(pkt_tx);
        let budget = BudgetPool::new(&config);
        let router = DemuxRouter::new(slots.clone(), accept_tx, config, metrics.clone(), budget);
        let demux_handle = tokio::spawn(run_demux(router, cmd_rx, pkt_rx, metrics.clone()));
        Ok(Self {
            sockets: StdMutex::new(slots),
            cmd_tx,
            accept_rx: Mutex::new(accept_rx),
            metrics,
            demux_handle,
            recv_handles: StdMutex::new(recv_handles),
        })
    }

    /// Returns a single local listen address: the IPv4 address when present,
    /// otherwise the IPv6 address.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        let guard = self.sockets.lock().unwrap_or_else(|e| e.into_inner());
        let slot = guard
            .first()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "endpoint closed"))?;
        slot.socket.local_addr()
    }

    /// Returns all actual local listen addresses, IPv4 first and IPv6 second.
    pub fn local_addrs(&self) -> io::Result<Vec<SocketAddr>> {
        let guard = self.sockets.lock().unwrap_or_else(|e| e.into_inner());
        guard.iter().map(|slot| slot.socket.local_addr()).collect()
    }

    /// Creates an outbound [`Connection`] associated with `cid` targeting `addr`.
    pub async fn connect(&self, addr: SocketAddr, cid: u64) -> io::Result<Connection> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DemuxCmd::RegisterClient { cid, peer_addr: addr, reply })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "endpoint closed"))?;
        rx.await.map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "demux task stopped"))?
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
        let handles =
            std::mem::take(&mut *self.recv_handles.lock().unwrap_or_else(|e| e.into_inner()));
        for handle in handles {
            handle.abort();
            let _ = handle.await;
        }
        self.sockets.lock().unwrap_or_else(|e| e.into_inner()).clear();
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

fn bind_udp_socket(addr: SocketAddr) -> io::Result<UdpSocket> {
    let domain = if addr.is_ipv4() { Domain::IPV4 } else { Domain::IPV6 };
    let socket = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    if addr.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    socket.bind(&SockAddr::from(addr))?;
    socket.set_nonblocking(true)?;
    let std_socket: std::net::UdpSocket = socket.into();
    UdpSocket::from_std(std_socket)
}

fn bind_listen_sockets(
    v4: Option<SocketAddr>,
    v6: Option<SocketAddr>,
) -> io::Result<Vec<(Arc<UdpSocket>, bool)>> {
    bind_listen_sockets_with(v4, v6, bind_udp_socket)
}

fn bind_listen_sockets_with<F>(
    v4: Option<SocketAddr>,
    v6: Option<SocketAddr>,
    mut bind: F,
) -> io::Result<Vec<(Arc<UdpSocket>, bool)>>
where
    F: FnMut(SocketAddr) -> io::Result<UdpSocket>,
{
    match (v4, v6) {
        (None, None) => Err(invalid_input("at least one listen address is required")),
        (Some(addr), None) => Ok(vec![(Arc::new(bind(addr)?), false)]),
        (None, Some(addr)) => Ok(vec![(Arc::new(bind(addr)?), true)]),
        (Some(v4_addr), Some(v6_addr)) => {
            let v4_zero = v4_addr.port() == 0;
            let v6_zero = v6_addr.port() == 0;
            if v4_zero && v6_zero {
                let mut last_err = None;
                for _ in 0..DUAL_STACK_ZERO_PORT_ATTEMPTS {
                    let s4 = bind(v4_addr)?;
                    let port = s4.local_addr()?.port();
                    let mut addr6 = v6_addr;
                    addr6.set_port(port);
                    match bind(addr6) {
                        Ok(s6) => return Ok(vec![(Arc::new(s4), false), (Arc::new(s6), true)]),
                        Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                            drop(s4);
                            last_err = Some(e);
                        },
                        Err(e) => {
                            drop(s4);
                            return Err(e);
                        },
                    }
                }
                Err(last_err.expect("at least one bind attempt"))
            } else if v4_zero {
                let s6 = bind(v6_addr)?;
                let port = s6.local_addr()?.port();
                let mut addr4 = v4_addr;
                addr4.set_port(port);
                match bind(addr4) {
                    Ok(s4) => Ok(vec![(Arc::new(s4), false), (Arc::new(s6), true)]),
                    Err(e) => {
                        drop(s6);
                        Err(e)
                    },
                }
            } else if v6_zero {
                let s4 = bind(v4_addr)?;
                let port = s4.local_addr()?.port();
                let mut addr6 = v6_addr;
                addr6.set_port(port);
                match bind(addr6) {
                    Ok(s6) => Ok(vec![(Arc::new(s4), false), (Arc::new(s6), true)]),
                    Err(e) => {
                        drop(s4);
                        Err(e)
                    },
                }
            } else {
                let s4 = bind(v4_addr)?;
                match bind(v6_addr) {
                    Ok(s6) => Ok(vec![(Arc::new(s4), false), (Arc::new(s6), true)]),
                    Err(e) => {
                        drop(s4);
                        Err(e)
                    },
                }
            }
        },
    }
}

struct DemuxPacket {
    socket_idx: usize,
    src_addr: SocketAddr,
    datagram: Bytes,
}

struct DemuxRouter {
    sockets: Vec<ListenSocket>,
    has_accepted_inbound: Vec<bool>,
    accept_tx: mpsc::Sender<Connection>,
    config: EndpointConfig,
    routes: HashMap<u64, mpsc::Sender<PktBatch>>,
    pending: Option<(u64, mpsc::Sender<PktBatch>, PktBatch)>,
    metrics: Arc<EndpointMetrics>,
    budget: Arc<BudgetPool>,
}

impl DemuxRouter {
    fn new(
        sockets: Vec<ListenSocket>,
        accept_tx: mpsc::Sender<Connection>,
        config: EndpointConfig,
        metrics: Arc<EndpointMetrics>,
        budget: Arc<BudgetPool>,
    ) -> Self {
        let has_accepted_inbound = vec![false; sockets.len()];
        Self {
            sockets,
            has_accepted_inbound,
            accept_tx,
            config,
            routes: HashMap::new(),
            pending: None,
            metrics,
            budget,
        }
    }

    fn sync_active_connections(&self) {
        self.metrics.active_connections.store(self.routes.len(), Ordering::Relaxed);
    }

    fn connected_peer(&self, socket_idx: usize) -> Option<SocketAddr> {
        *self.sockets[socket_idx].connected_peer.read().unwrap_or_else(|e| e.into_inner())
    }

    fn set_connected_peer(&self, socket_idx: usize, peer: Option<SocketAddr>) {
        *self.sockets[socket_idx].connected_peer.write().unwrap_or_else(|e| e.into_inner()) = peer;
    }

    fn inbound_datagram(
        &self,
        socket_idx: usize,
        src_addr: SocketAddr,
        datagram: Bytes,
    ) -> InboundDatagram {
        InboundDatagram {
            src_addr,
            socket: self.sockets[socket_idx].socket.clone(),
            connected: self.connected_peer(socket_idx) == Some(src_addr),
            datagram,
        }
    }

    fn flush(&mut self) {
        if let Some((cid, tx, batch)) = self.pending.take()
            && let Err(mpsc::error::TrySendError::Closed(_)) = tx.try_send(batch)
        {
            self.routes.remove(&cid);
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
        let conn = spawn_connection(
            (cid, peer_addr),
            (self.sockets[socket_idx].socket.clone(), pkt_rx),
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
        if self.pending.as_ref().is_some_and(|(pcid, _, _)| *pcid == cid) {
            let entry = self.inbound_datagram(socket_idx, src_addr, datagram);
            if let Some((_, _, batch)) = self.pending.as_mut() {
                batch.push(entry);
            }
            return false;
        }
        if let Some(tx) = self.routes.get(&cid) {
            if !tx.is_closed() {
                let tx = tx.clone();
                self.flush();
                let entry = self.inbound_datagram(socket_idx, src_addr, datagram);
                let mut batch = Vec::with_capacity(DEMUX_PKT_BATCH_SIZE);
                batch.push(entry);
                self.pending = Some((cid, tx, batch));
                return false;
            }
            self.routes.remove(&cid);
        }
        if Packet::validate_bytes(&datagram).is_err() {
            return false;
        }
        let Ok(packet) = Packet::decode(&datagram) else {
            return false;
        };
        if !packet.frames.is_empty()
            && packet.frames.iter().all(|frame| matches!(frame, Frame::Ack { .. }))
        {
            return false;
        }
        if self.routes.len() >= self.config.max_connections {
            self.routes.retain(|_, tx| !tx.is_closed());
            self.sync_active_connections();
            if self.routes.len() >= self.config.max_connections {
                return false;
            }
        }
        if self.accept_tx.is_closed() || self.accept_tx.capacity() == 0 {
            return false;
        }
        let connected = self.connected_peer(socket_idx) == Some(src_addr);
        let (pkt_tx, conn) = self.open_route(cid, src_addr, socket_idx, (true, connected));
        let entry = self.inbound_datagram(socket_idx, src_addr, datagram);
        let _ = pkt_tx.try_send(vec![entry]);
        self.metrics.accept_backlog.fetch_add(1, Ordering::Relaxed);
        if self.accept_tx.try_send(conn).is_err() {
            self.metrics.accept_backlog.fetch_sub(1, Ordering::Relaxed);
            self.routes.remove(&cid);
            self.sync_active_connections();
            return false;
        }
        self.has_accepted_inbound[socket_idx] = true;
        true
    }

    fn handle_packet(&mut self, packet: DemuxPacket) {
        self.dispatch(packet.socket_idx, packet.src_addr, packet.datagram);
    }

    fn select_socket(&self, peer_addr: SocketAddr) -> Option<usize> {
        let want_v6 = peer_addr.is_ipv6();
        self.sockets.iter().position(|slot| slot.is_v6 == want_v6)
    }

    async fn register_client(&mut self, cid: u64, peer_addr: SocketAddr) -> io::Result<Connection> {
        if self.routes.get(&cid).is_some_and(|tx| !tx.is_closed()) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("CID {cid} already registered on endpoint"),
            ));
        }
        let peer_addr = normalize_peer_addr(peer_addr);
        let Some(socket_idx) = self.select_socket(peer_addr) else {
            let family = if peer_addr.is_ipv4() { "IPv4" } else { "IPv6" };
            return Err(io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                format!("endpoint has no {family} listen socket for {peer_addr}"),
            ));
        };
        if !self.has_accepted_inbound[socket_idx]
            && self.routes.is_empty()
            && self.sockets[socket_idx].socket.connect(peer_addr).await.is_ok()
        {
            self.set_connected_peer(socket_idx, Some(peer_addr));
        }
        let is_connected = self.connected_peer(socket_idx) == Some(peer_addr);
        let (_, conn) = self.open_route(cid, peer_addr, socket_idx, (false, is_connected));
        Ok(conn)
    }
}

fn normalize_peer_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
            Some(ip) => SocketAddr::new(IpAddr::V4(ip), v6.port()),
            None => addr,
        },
        SocketAddr::V4(_) => addr,
    }
}

async fn run_socket_recv(
    socket: Arc<UdpSocket>,
    socket_idx: usize,
    connected_peer: Arc<RwLock<Option<SocketAddr>>>,
    pkt_tx: mpsc::Sender<Vec<DemuxPacket>>,
) {
    let mut slab = BytesMut::with_capacity(DEMUX_SLAB_CAP);
    let mut burst = Vec::with_capacity(DEMUX_PKT_BATCH_SIZE);
    loop {
        let connected = *connected_peer.read().unwrap_or_else(|e| e.into_inner());
        let Ok(src_addr) = recv_datagram_into_slab(&socket, &mut slab, connected).await else {
            break;
        };
        burst.clear();
        drain_slab_burst(&socket, &mut slab, connected, src_addr, |addr, dg| {
            burst.push(DemuxPacket { socket_idx, src_addr: addr, datagram: dg });
        });
        let batch = std::mem::replace(&mut burst, Vec::with_capacity(DEMUX_PKT_BATCH_SIZE));
        if pkt_tx.send(batch).await.is_err() {
            return;
        }
    }
}

#[inline]
fn ensure_slab(slab: &mut BytesMut) {
    if slab.capacity() < MAX_DATAGRAM_SIZE {
        *slab = BytesMut::with_capacity(DEMUX_SLAB_CAP);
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
    slab: &mut BytesMut,
    connected_peer: Option<SocketAddr>,
    mut src_addr: SocketAddr,
    mut on_datagram: impl FnMut(SocketAddr, Bytes),
) {
    for i in 0..64 {
        on_datagram(src_addr, slab.split().freeze());
        if i == 63 {
            break;
        }
        match try_recv_datagram_into_slab(socket, slab, connected_peer) {
            Ok(addr) => src_addr = addr,
            Err(_) => break,
        }
    }
}

async fn run_demux(
    mut router: DemuxRouter,
    mut cmd_rx: mpsc::Receiver<DemuxCmd>,
    mut pkt_rx: mpsc::Receiver<Vec<DemuxPacket>>,
    metrics: Arc<EndpointMetrics>,
) {
    let mut pkt_closed = false;
    let mut shutdown_reply = None;

    loop {
        tokio::select! {
            maybe_pkt = pkt_rx.recv(), if !pkt_closed => {
                let Some(batch) = maybe_pkt else {
                    pkt_closed = true;
                    continue;
                };
                for pkt in batch {
                    router.handle_packet(pkt);
                }
                router.flush();
                for _ in 0..15 {
                    match pkt_rx.try_recv() {
                        Ok(batch) => {
                            for pkt in batch {
                                router.handle_packet(pkt);
                            }
                            router.flush();
                        },
                        Err(_) => break,
                    }
                }
            }
            maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                None => break,
                Some(DemuxCmd::Shutdown { reply }) => {
                    shutdown_reply = Some(reply);
                    break;
                }
                Some(DemuxCmd::RegisterClient { cid, peer_addr, reply }) => {
                    router.flush();
                    let res = router.register_client(cid, peer_addr).await;
                    let _ = reply.send(res);
                }
            }
        }
    }
    drop(router);
    metrics.active_connections.store(0, Ordering::Relaxed);
    if let Some(reply) = shutdown_reply {
        let _ = reply.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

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

        let mut received = HashMap::new();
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
        assert_eq!(defaults.rto, Duration::from_millis(70));
        assert_eq!(defaults.max_inflight_bytes, 2 * 1024 * 1024);
        assert_eq!(defaults.max_connections, 1_024);
        assert_eq!(defaults.global_buffer_bytes, 1024 * 1024 * 1024);
        assert_eq!(defaults.send_budget_ratio, 50);
        assert_eq!(defaults.max_conn_recv_bytes, 4 * 1024 * 1024);
        assert_eq!(defaults.max_send_buffer_bytes, 4 * 1024 * 1024);
        assert_eq!(defaults.max_accept_backlog, 1_024);
        let invalid_cases = [
            EndpointConfig { max_chunk_size: 0, ..EndpointConfig::default() },
            EndpointConfig { min_cwnd: 0, ..EndpointConfig::default() },
            EndpointConfig { rto: Duration::ZERO, ..EndpointConfig::default() },
            EndpointConfig { max_inflight_bytes: 0, ..EndpointConfig::default() },
            EndpointConfig { ack_batch_threshold: 0, ..EndpointConfig::default() },
            EndpointConfig { max_connections: 0, ..EndpointConfig::default() },
            EndpointConfig { global_buffer_bytes: 0, ..EndpointConfig::default() },
            EndpointConfig { send_budget_ratio: 0, ..EndpointConfig::default() },
            EndpointConfig { send_budget_ratio: 100, ..EndpointConfig::default() },
            EndpointConfig { max_send_buffer_bytes: 64 * 1024 - 1, ..EndpointConfig::default() },
            EndpointConfig { max_conn_recv_bytes: 64 * 1024 - 1, ..EndpointConfig::default() },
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

        let bad_cwnd = EndpointConfig { min_cwnd: 10, max_cwnd: 5, ..EndpointConfig::default() };
        assert_eq!(bad_cwnd.validate().unwrap_err().kind(), io::ErrorKind::InvalidInput);
        for cfg in [
            EndpointConfig { max_concurrent_streams: 0, ..EndpointConfig::default() },
            EndpointConfig { global_buffer_bytes: 0, ..EndpointConfig::default() },
            EndpointConfig { send_budget_ratio: 0, ..EndpointConfig::default() },
            EndpointConfig { max_conn_recv_bytes: 0, ..EndpointConfig::default() },
            EndpointConfig { max_send_buffer_bytes: 0, ..EndpointConfig::default() },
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
            vec![ListenSocket {
                socket: socket.clone(),
                is_v6: false,
                connected_peer: Arc::new(RwLock::new(None)),
            }],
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
            socket: socket.clone(),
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
        assert!(!router.dispatch(0, src, dg99.clone()));

        // Closed routes are purged before enforcing the connection limit.
        router.routes.clear();
        let (tx3, rx3) = mpsc::channel(1);
        drop(rx3);
        router.routes.insert(43, tx3);
        assert!(router.dispatch(0, src, dg99));
        assert!(accept_rx.try_recv().is_ok());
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
            vec![ListenSocket {
                socket: socket.clone(),
                is_v6: false,
                connected_peer: Arc::new(RwLock::new(None)),
            }],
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

        assert!(!router.dispatch(0, src, datagram(43)));
        assert_eq!(router.routes.len(), 1);
        assert!(!router.routes.contains_key(&43));
        assert_eq!(metrics.snapshot().active_connections, 1);
        assert_eq!(metrics.snapshot().accept_backlog, 1);

        let _first = accept_rx.try_recv().unwrap();
        metrics.accept_backlog.fetch_sub(1, Ordering::Relaxed);
        assert!(router.dispatch(0, src, datagram(43)));
        assert_eq!(router.routes.len(), 2);
        assert_eq!(metrics.snapshot().active_connections, 2);
        assert_eq!(metrics.snapshot().accept_backlog, 1);
    }
}
