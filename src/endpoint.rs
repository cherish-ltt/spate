use std::collections::HashMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::net::{ToSocketAddrs, UdpSocket};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::connection::{Connection, SpawnConfig, spawn_connection};
use crate::protocol::{MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN, Packet};

const DEMUX_CONN_CHANNEL_CAP: usize = 128;
const PACKET_OVERHEAD_BYTES: usize = 16 + 1 + 8 + 8 + 2; // PacketHeader(16) + StreamFrameHdr(19)

pub(crate) type PktBatch = Vec<(SocketAddr, Bytes)>;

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
    pub fast_loss_threshold: Option<u64>,
    pub max_connections: usize,
    pub max_concurrent_streams: usize,
    pub max_stream_ooo_bytes: usize,
    pub idle_timeout: Option<Duration>,
    pub log_migrations: bool,
    pub outbound_filter: Option<OutboundFilter>,
}

impl fmt::Debug for EndpointConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EndpointConfig")
            .field("max_chunk_size", &self.max_chunk_size)
            .field("rto", &self.rto)
            .field("ack_delay", &self.ack_delay)
            .field("ack_batch_threshold", &self.ack_batch_threshold)
            .field("initial_cwnd", &self.initial_cwnd)
            .field("min_cwnd", &self.min_cwnd)
            .field("max_cwnd", &self.max_cwnd)
            .field("fast_loss_threshold", &self.fast_loss_threshold)
            .field("max_connections", &self.max_connections)
            .field("max_concurrent_streams", &self.max_concurrent_streams)
            .field("max_stream_ooo_bytes", &self.max_stream_ooo_bytes)
            .field("idle_timeout", &self.idle_timeout)
            .field("log_migrations", &self.log_migrations)
            .field("has_outbound_filter", &self.outbound_filter.is_some())
            .finish()
    }
}

impl Default for EndpointConfig {
    fn default() -> Self {
        Self {
            max_chunk_size: 1337,
            rto: Duration::from_millis(300),
            ack_delay: Duration::from_millis(5),
            ack_batch_threshold: 8,
            initial_cwnd: 64,
            min_cwnd: 8,
            max_cwnd: 128,
            fast_loss_threshold: Some(3),
            max_connections: 10_000,
            max_concurrent_streams: 1_024,
            max_stream_ooo_bytes: 4 * 1024 * 1024,
            idle_timeout: Some(Duration::from_secs(30)),
            log_migrations: true,
            outbound_filter: None,
        }
    }
}

impl EndpointConfig {
    /// Validates configuration invariants before binding a socket.
    pub fn validate(&self) -> io::Result<()> {
        if self.max_chunk_size == 0
            || self.max_chunk_size + PACKET_OVERHEAD_BYTES > MAX_DATAGRAM_SIZE
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "max_chunk_size must be in 1..={}",
                    MAX_DATAGRAM_SIZE - PACKET_OVERHEAD_BYTES
                ),
            ));
        }
        let check = |ok: bool, msg: &'static str| {
            if ok { Ok(()) } else { Err(io::Error::new(io::ErrorKind::InvalidInput, msg)) }
        };
        check(
            self.min_cwnd > 0 && self.max_cwnd >= self.min_cwnd,
            "cwnd bounds require 0 < min_cwnd <= max_cwnd",
        )?;
        check(!self.rto.is_zero(), "rto must be greater than zero")?;
        check(self.ack_batch_threshold > 0, "ack_batch_threshold must be greater than zero")?;
        check(
            self.max_connections > 0
                && self.max_concurrent_streams > 0
                && self.max_stream_ooo_bytes > 0,
            "connection, stream, and OOO memory limits must be greater than zero",
        )?;
        check(
            !self.idle_timeout.is_some_and(|d| d.is_zero()),
            "idle_timeout must be greater than zero when enabled",
        )?;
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

/// UDP endpoint owning a single socket and multiplexing connections by `CID`.
pub struct Endpoint {
    socket: Arc<UdpSocket>,
    cmd_tx: mpsc::Sender<DemuxCmd>,
    accept_rx: Mutex<mpsc::UnboundedReceiver<Connection>>,
    demux_handle: JoinHandle<()>,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.demux_handle.abort();
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint").field("local_addr", &self.socket.local_addr()).finish()
    }
}

impl Endpoint {
    /// Binds a new endpoint to `addr` with the default [`EndpointConfig`].
    pub async fn bind(addr: impl ToSocketAddrs) -> io::Result<Self> {
        Self::bind_with_config(addr, EndpointConfig::default()).await
    }

    /// Binds a new endpoint to `addr` with a custom [`EndpointConfig`].
    pub async fn bind_with_config(
        addr: impl ToSocketAddrs,
        config: EndpointConfig,
    ) -> io::Result<Self> {
        config.validate()?;
        let socket = Arc::new(UdpSocket::bind(addr).await?);
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (accept_tx, accept_rx) = mpsc::unbounded_channel();

        let demux_handle = tokio::spawn(run_demux(socket.clone(), cmd_rx, accept_tx, config));

        Ok(Self { socket, cmd_tx, accept_rx: Mutex::new(accept_rx), demux_handle })
    }

    /// Returns the local socket address this endpoint is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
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
        let mut rx = self.accept_rx.lock().await;
        rx.recv().await
    }

    /// Gracefully stops the endpoint's UDP demultiplexer loop.
    pub async fn close(&self) {
        let (reply, rx) = oneshot::channel();
        if self.cmd_tx.send(DemuxCmd::Shutdown { reply }).await.is_ok() {
            let _ = rx.await;
        }
    }
}

struct DemuxContext<'a> {
    socket: &'a Arc<UdpSocket>,
    accept_tx: &'a mpsc::UnboundedSender<Connection>,
    config: &'a EndpointConfig,
}

#[derive(Default)]
struct DemuxRouter {
    routes: HashMap<u64, mpsc::Sender<PktBatch>>,
    last_route: Option<(u64, mpsc::Sender<PktBatch>)>,
    pending: Option<(u64, mpsc::Sender<PktBatch>, PktBatch)>,
}

impl DemuxRouter {
    fn flush(&mut self) {
        let Some((cid, tx, batch)) = self.pending.take() else {
            return;
        };
        if let Err(mpsc::error::TrySendError::Closed(_)) = tx.try_send(batch) {
            self.routes.remove(&cid);
            if self.last_route.as_ref().is_some_and(|(lcid, _)| *lcid == cid) {
                self.last_route = None;
            }
        }
    }

    fn queue_or_flush(&mut self, cid: u64, tx: mpsc::Sender<PktBatch>, item: (SocketAddr, Bytes)) {
        self.flush();
        self.last_route = Some((cid, tx.clone()));
        self.pending = Some((cid, tx, vec![item]));
    }

    fn dispatch(&mut self, src_addr: SocketAddr, datagram: Bytes, ctx: &DemuxContext<'_>) -> bool {
        if datagram.len() < PACKET_HEADER_LEN {
            return false;
        }
        let cid = u64::from_be_bytes(datagram[0..8].try_into().expect("8-byte header prefix"));
        if let Some((pcid, _, batch)) = self.pending.as_mut()
            && *pcid == cid
        {
            batch.push((src_addr, datagram));
            return false;
        }
        if let Some((lcid, tx)) = self.last_route.as_ref()
            && *lcid == cid
            && !tx.is_closed()
        {
            let tx = tx.clone();
            self.queue_or_flush(cid, tx, (src_addr, datagram));
            return false;
        }
        if let Some(tx) = self.routes.get(&cid) {
            if !tx.is_closed() {
                let tx = tx.clone();
                self.queue_or_flush(cid, tx, (src_addr, datagram));
                return false;
            }
            self.routes.remove(&cid);
        }
        if Packet::validate_bytes(&datagram).is_err() {
            return false;
        }
        if self.routes.len() >= ctx.config.max_connections {
            self.routes.retain(|_, tx| !tx.is_closed());
            if self.routes.len() >= ctx.config.max_connections {
                return false;
            }
        }
        let (pkt_tx, pkt_rx) = mpsc::channel(DEMUX_CONN_CHANNEL_CAP);
        let conn = spawn_connection(SpawnConfig {
            cid,
            socket: ctx.socket.clone(),
            peer_addr: src_addr,
            pkt_rx,
            pkt_tx_self: pkt_tx.clone(),
            config: ctx.config.clone(),
            is_server: true,
            is_connected: false,
        });
        let _ = pkt_tx.try_send(vec![(src_addr, datagram)]);
        self.routes.insert(cid, pkt_tx.clone());
        self.last_route = Some((cid, pkt_tx));
        let _ = ctx.accept_tx.send(conn);
        true
    }
}

pub(crate) async fn recv_datagram_into_slab(
    socket: &UdpSocket,
    slab: &mut BytesMut,
    connected_peer: Option<SocketAddr>,
) -> io::Result<SocketAddr> {
    Ok(match connected_peer {
        Some(peer) => {
            socket.recv_buf(slab).await?;
            peer
        },
        None => socket.recv_buf_from(slab).await?.1,
    })
}

pub(crate) fn try_recv_datagram_into_slab(
    socket: &UdpSocket,
    slab: &mut BytesMut,
    connected_peer: Option<SocketAddr>,
) -> io::Result<SocketAddr> {
    Ok(match connected_peer {
        Some(peer) => {
            socket.try_recv_buf(slab)?;
            peer
        },
        None => socket.try_recv_buf_from(slab)?.1,
    })
}

async fn run_demux(
    socket: Arc<UdpSocket>,
    mut cmd_rx: mpsc::Receiver<DemuxCmd>,
    accept_tx: mpsc::UnboundedSender<Connection>,
    config: EndpointConfig,
) {
    const DEMUX_SLAB_CAP: usize = 256 * 1024;
    let mut router = DemuxRouter::default();
    let mut slab = BytesMut::with_capacity(DEMUX_SLAB_CAP);
    let mut connected_peer: Option<SocketAddr> = None;
    let mut has_accepted_inbound = false;
    let demux_ctx = DemuxContext { socket: &socket, accept_tx: &accept_tx, config: &config };

    loop {
        if slab.capacity() < MAX_DATAGRAM_SIZE {
            slab = BytesMut::with_capacity(DEMUX_SLAB_CAP);
        }
        tokio::select! {
            recv_res = recv_datagram_into_slab(&socket, &mut slab, connected_peer) => {
                let Ok(mut src_addr) = recv_res else { break; };
                for i in 0..64 {
                    let datagram = slab.split().freeze();
                    has_accepted_inbound |= router.dispatch(src_addr, datagram, &demux_ctx);
                    if i == 63 { break; }
                    if slab.capacity() < MAX_DATAGRAM_SIZE {
                        slab = BytesMut::with_capacity(DEMUX_SLAB_CAP);
                    }
                    match try_recv_datagram_into_slab(&socket, &mut slab, connected_peer) {
                        Ok(addr) => src_addr = addr,
                        Err(_) => break,
                    }
                }
                router.flush();
            }

            maybe_cmd = cmd_rx.recv() => {
                let Some(cmd) = maybe_cmd else { break; };
                match cmd {
                    DemuxCmd::RegisterClient { cid, peer_addr, reply } => {
                        if router.routes.get(&cid).is_some_and(|tx| !tx.is_closed()) {
                            let _ = reply.send(Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("CID {cid} already registered on endpoint"))));
                            continue;
                        }
                        if !has_accepted_inbound && router.routes.is_empty() && socket.connect(peer_addr).await.is_ok() {
                            connected_peer = Some(peer_addr);
                        }
                        let is_connected = connected_peer == Some(peer_addr);
                        let (pkt_tx, pkt_rx) = mpsc::channel(DEMUX_CONN_CHANNEL_CAP);
                        let conn = spawn_connection(SpawnConfig {
                            cid,
                            socket: socket.clone(),
                            peer_addr,
                            pkt_rx,
                            pkt_tx_self: pkt_tx.clone(),
                            config: config.clone(),
                            is_server: false,
                            is_connected,
                        });
                        router.routes.insert(cid, pkt_tx.clone());
                        router.last_route = Some((cid, pkt_tx));
                        let _ = reply.send(Ok(conn));
                    }
                    DemuxCmd::Shutdown { reply } => {
                        let _ = reply.send(());
                        break;
                    }
                }
            }
        }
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
        for srv_conn in [srv_c1, srv_c2] {
            let mut st = srv_conn.accept_stream().await.unwrap();
            let mut buf = Vec::new();
            st.read_to_end(&mut buf).await.unwrap();
            received.insert(srv_conn.cid(), buf);
        }

        assert_eq!(received.get(&1001).unwrap(), b"msg-for-1001");
        assert_eq!(received.get(&1002).unwrap(), b"msg-for-1002");

        conn1.flush().await.unwrap();
        conn2.flush().await.unwrap();
        server.close().await;
        assert!(server.accept().await.is_none());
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
        let invalid_cases = [
            EndpointConfig { max_chunk_size: 0, ..EndpointConfig::default() },
            EndpointConfig { min_cwnd: 0, ..EndpointConfig::default() },
            EndpointConfig { rto: Duration::ZERO, ..EndpointConfig::default() },
            EndpointConfig { ack_batch_threshold: 0, ..EndpointConfig::default() },
            EndpointConfig { max_connections: 0, ..EndpointConfig::default() },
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
            EndpointConfig { max_stream_ooo_bytes: 0, ..EndpointConfig::default() },
        ] {
            assert_eq!(cfg.validate().unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
        assert!(Endpoint::bind_with_config("127.0.0.1:0", bad_cwnd).await.is_err());
    }

    #[tokio::test]
    async fn dispatch_datagram_routes_and_limits() {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let (accept_tx, mut accept_rx) = mpsc::unbounded_channel();
        let config = EndpointConfig { max_connections: 1, ..EndpointConfig::default() };
        let ctx = DemuxContext { socket: &socket, accept_tx: &accept_tx, config: &config };
        let mut router = DemuxRouter::default();
        let src: SocketAddr = "127.0.0.1:40000".parse().unwrap();

        assert!(!router.dispatch(src, bytes::Bytes::from_static(b"bad"), &ctx));

        let mut buf = BytesMut::new();
        Packet { header: crate::protocol::PacketHeader { cid: 42, pn: 1 }, frames: vec![] }
            .encode(&mut buf)
            .unwrap();
        let datagram = bytes::Bytes::from(buf.to_vec());
        let mut bad_frame = buf.clone();
        bad_frame.extend_from_slice(&[0x99]);
        assert!(!router.dispatch(src, bad_frame.freeze(), &ctx));

        // Closed route is removed and a new connection is created.
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        router.routes.insert(42, tx);
        assert!(router.dispatch(src, datagram.clone(), &ctx));
        assert!(accept_rx.try_recv().is_ok());

        // Open route with free capacity consumes the datagram without accepting a new connection.
        let (tx, mut rx) = mpsc::channel(1);
        router.routes.insert(42, tx);
        router.last_route = None;
        assert!(!router.dispatch(src, datagram.clone(), &ctx));
        assert!(!router.dispatch(src, datagram.clone(), &ctx));
        router.flush();
        assert_eq!(rx.try_recv().unwrap().len(), 2);

        // Closed route detected during flush removes route & clears last_route.
        let (tx, rx2) = mpsc::channel(1);
        router.routes.insert(42, tx);
        router.last_route = None;
        assert!(!router.dispatch(src, datagram.clone(), &ctx));
        drop(rx2);
        router.flush();
        assert!(!router.routes.contains_key(&42));
        assert!(router.last_route.is_none());

        // Full route drops the datagram on flush.
        let (tx, _rx) = mpsc::channel(1);
        tx.try_send(vec![(src, datagram.clone())]).unwrap();
        router.routes.insert(42, tx);
        assert!(!router.dispatch(src, datagram.clone(), &ctx));
        router.flush();

        // max_connections reached while an open route remains.
        let (tx2, _rx2) = mpsc::channel(1);
        router.routes.insert(43, tx2);
        let mut buf99 = BytesMut::new();
        Packet { header: crate::protocol::PacketHeader { cid: 99, pn: 1 }, frames: vec![] }
            .encode(&mut buf99)
            .unwrap();
        let dg99 = buf99.freeze();
        assert!(!router.dispatch(src, dg99.clone(), &ctx));

        // Closed routes are purged before enforcing the connection limit.
        router.routes.clear();
        let (tx3, rx3) = mpsc::channel(1);
        drop(rx3);
        router.routes.insert(43, tx3);
        assert!(router.dispatch(src, dg99, &ctx));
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
}
