use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{self, MissedTickBehavior};

use crate::endpoint::EndpointConfig;
use crate::protocol::{Frame, MAX_DATAGRAM_SIZE, Packet, PacketHeader};
use crate::stream::{Stream, StreamRecvBuffer, StreamWriteCmd};

const MAX_ACK_PNS_PER_FRAME: usize = 256;
const WRITE_CHANNEL_CAPACITY: usize = 256;

/// Pure deterministic reliability, congestion-window, and ACK state machine.
#[derive(Debug)]
pub struct ReliabilityState {
    next_pn: u64,
    pub inflight_packets: BTreeMap<u64, (Instant, Vec<Frame>)>,
    pending_acks: BTreeSet<u64>,
    largest_received_pn: u64,
    largest_acked_pn: u64,
    recovery_end_pn: u64,
    cwnd: usize,
    min_cwnd: usize,
    max_cwnd: usize,
    fast_loss_threshold: Option<u64>,
    srtt: Option<Duration>,
    rttvar: Duration,
}

impl ReliabilityState {
    /// Creates a new reliability state machine with the specified window and loss parameters.
    pub fn new(
        initial_cwnd: usize,
        min_cwnd: usize,
        max_cwnd: usize,
        fast_loss_threshold: Option<u64>,
    ) -> Self {
        let min_cwnd = min_cwnd.max(1);
        let max_cwnd = max_cwnd.max(min_cwnd);
        let cwnd = initial_cwnd.clamp(min_cwnd, max_cwnd);
        Self {
            next_pn: 1,
            inflight_packets: BTreeMap::new(),
            pending_acks: BTreeSet::new(),
            largest_received_pn: 0,
            largest_acked_pn: 0,
            recovery_end_pn: 0,
            cwnd,
            min_cwnd,
            max_cwnd,
            fast_loss_threshold,
            srtt: None,
            rttvar: Duration::ZERO,
        }
    }

    /// Allocates a strictly monotonically increasing packet number (never reused).
    pub fn alloc_pn(&mut self) -> u64 {
        let pn = self.next_pn;
        self.next_pn += 1;
        pn
    }

    /// Returns the current congestion window (in packets).
    pub fn cwnd(&self) -> usize {
        self.cwnd
    }

    /// Returns the number of currently unacknowledged ack-eliciting packets.
    pub fn inflight_len(&self) -> usize {
        self.inflight_packets.len()
    }

    /// Returns `true` if the congestion window allows sending another ack-eliciting packet.
    pub fn can_send(&self) -> bool {
        self.inflight_packets.len() < self.cwnd
    }

    /// Returns `true` if there are unacknowledged received packet numbers waiting to be sent.
    pub fn has_pending_acks(&self) -> bool {
        !self.pending_acks.is_empty()
    }

    /// Returns the number of queued received packet numbers pending acknowledgment.
    pub fn pending_ack_count(&self) -> usize {
        self.pending_acks.len()
    }

    /// Records a sent packet into `inflight_packets` if and only if it carries at least one `Frame::Stream`.
    pub fn on_packet_sent(&mut self, pn: u64, now: Instant, frames: Vec<Frame>) {
        let has_stream = frames.iter().any(|f| matches!(f, Frame::Stream { .. }));
        if has_stream {
            self.inflight_packets.insert(pn, (now, frames));
        }
    }

    /// Records receipt of an ack-eliciting packet number and returns `true` if a gap or reordering was detected.
    pub fn on_ack_eliciting_received(&mut self, pn: u64) -> bool {
        let is_ooo_or_gap = self.largest_received_pn > 0 && pn != self.largest_received_pn + 1;
        self.pending_acks.insert(pn);
        if pn > self.largest_received_pn {
            self.largest_received_pn = pn;
        }
        is_ooo_or_gap
    }

    fn update_rtt(&mut self, sample: Duration) {
        match self.srtt {
            None => {
                self.srtt = Some(sample);
                self.rttvar = sample / 2;
            }
            Some(srtt) => {
                let abs_diff = srtt.abs_diff(sample);
                self.rttvar = (self.rttvar.saturating_mul(3) + abs_diff) / 4;
                self.srtt = Some((srtt.saturating_mul(7) + sample) / 8);
            }
        }
    }

    /// Computes an RFC 9002 style adaptive RTO bounded below `configured_rto`.
    pub fn effective_rto(&self, configured_rto: Duration) -> Duration {
        let Some(srtt) = self.srtt else {
            return configured_rto;
        };
        let rto = srtt
            .saturating_add(self.rttvar.saturating_mul(4))
            .saturating_add(Duration::from_millis(5));
        let floor = Duration::from_millis(10).min(configured_rto);
        rto.clamp(floor, configured_rto)
    }

    /// Drains up to `max_pns` packet numbers into a [`Frame::Ack`], or returns `None` if empty.
    pub fn take_ack_frame(&mut self, max_pns: usize) -> Option<Frame> {
        if self.pending_acks.is_empty() || max_pns == 0 {
            return None;
        }
        let mut acked_pns = Vec::with_capacity(self.pending_acks.len().min(max_pns));
        while acked_pns.len() < max_pns {
            let Some(pn) = self.pending_acks.pop_last() else {
                break;
            };
            acked_pns.push(pn);
        }
        acked_pns.reverse();
        Some(Frame::Ack {
            largest_acked: self.largest_received_pn,
            acked_pns,
        })
    }

    /// Processes an incoming `Ack` frame, retires acknowledged packets, grows `cwnd`,
    /// and triggers packet-threshold fast retransmission for skipped packets when configured.
    pub fn on_ack_received(
        &mut self,
        cid: u64,
        largest_acked: u64,
        acked_pns: &[u64],
        now: Instant,
    ) -> Vec<Packet> {
        if largest_acked > self.largest_acked_pn {
            self.largest_acked_pn = largest_acked;
        }

        let mut newly_acked = 0usize;
        if let Some((sent_at, _)) = self.inflight_packets.remove(&largest_acked) {
            self.update_rtt(now.saturating_duration_since(sent_at));
            newly_acked += 1;
        }
        for &pn in acked_pns {
            if self.inflight_packets.remove(&pn).is_some() {
                newly_acked += 1;
            }
        }

        if newly_acked > 0 && self.cwnd < self.max_cwnd {
            self.cwnd = (self.cwnd + newly_acked).min(self.max_cwnd);
        }

        let Some(threshold) = self.fast_loss_threshold else {
            return Vec::new();
        };

        let lost_pns: Vec<u64> = self
            .inflight_packets
            .keys()
            .copied()
            .filter(|&pn| pn.saturating_add(threshold) <= self.largest_acked_pn)
            .collect();

        if lost_pns.is_empty() {
            return Vec::new();
        }

        self.retransmit_pns(cid, &lost_pns, now)
    }

    /// Scans `inflight_packets` for packets older than `rto`, extracts only their `Frame::Stream`s,
    /// and wraps them in new packets with fresh monotonically increasing PNs.
    pub fn collect_rto_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        rto: Duration,
    ) -> Vec<Packet> {
        let expired_pns: Vec<u64> = self
            .inflight_packets
            .iter()
            .filter_map(|(&pn, (sent_at, _))| {
                if now.saturating_duration_since(*sent_at) >= rto {
                    Some(pn)
                } else {
                    None
                }
            })
            .collect();

        if expired_pns.is_empty() {
            return Vec::new();
        }

        self.retransmit_pns(cid, &expired_pns, now)
    }

    fn retransmit_pns(&mut self, cid: u64, lost_pns: &[u64], now: Instant) -> Vec<Packet> {
        let mut packets = Vec::with_capacity(lost_pns.len());
        let mut entered_recovery = false;

        for &old_pn in lost_pns {
            let Some((_, frames)) = self.inflight_packets.remove(&old_pn) else {
                continue;
            };
            if old_pn > self.recovery_end_pn {
                entered_recovery = true;
            }
            let stream_frames: Vec<Frame> = frames
                .into_iter()
                .filter(|f| matches!(f, Frame::Stream { .. }))
                .collect();
            if stream_frames.is_empty() {
                continue;
            }

            let new_pn = self.alloc_pn();
            self.inflight_packets
                .insert(new_pn, (now, stream_frames.clone()));
            packets.push(Packet {
                header: PacketHeader { cid, pn: new_pn },
                frames: stream_frames,
            });
        }

        if entered_recovery {
            self.cwnd = (self.cwnd / 2).max(self.min_cwnd);
            self.recovery_end_pn = self.next_pn.saturating_sub(1);
        }

        packets
    }
}

struct StreamState {
    send_offset: u64,
    fin_sent: bool,
    recv_buf: StreamRecvBuffer,
    app_tx: Option<mpsc::UnboundedSender<Bytes>>,
}

impl StreamState {
    fn new(app_tx: mpsc::UnboundedSender<Bytes>) -> Self {
        Self {
            send_offset: 0,
            fin_sent: false,
            recv_buf: StreamRecvBuffer::new(),
            app_tx: Some(app_tx),
        }
    }
}

enum ConnCmd {
    OpenStream {
        stream_id: u64,
        reply: oneshot::Sender<io::Result<Stream>>,
    },
    MigrateSocket {
        new_socket: Arc<UdpSocket>,
        reply: oneshot::Sender<io::Result<()>>,
    },
    Flush {
        reply: oneshot::Sender<io::Result<()>>,
    },
}

struct ConnectionInner {
    cid: u64,
    peer_addr_rx: watch::Receiver<SocketAddr>,
    cmd_tx: mpsc::Sender<ConnCmd>,
    accept_stream_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Stream>>,
    actor_handle: JoinHandle<()>,
}

impl Drop for ConnectionInner {
    fn drop(&mut self) {
        self.actor_handle.abort();
    }
}

/// A logical QUIC-like connection identified by its `CID`, supporting stream multiplexing and migration.
#[derive(Clone)]
pub struct Connection {
    inner: Arc<ConnectionInner>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("cid", &self.inner.cid)
            .field("peer_addr", &self.peer_addr())
            .finish()
    }
}

impl Connection {
    /// Returns this connection's unique identifier (`CID`).
    pub fn cid(&self) -> u64 {
        self.inner.cid
    }

    /// Returns the most recently observed remote socket address for this connection.
    pub fn peer_addr(&self) -> SocketAddr {
        *self.inner.peer_addr_rx.borrow()
    }

    /// Opens a new bidirectional stream with the given `stream_id`.
    pub async fn open_stream(&self, stream_id: u64) -> io::Result<Stream> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.inner
            .cmd_tx
            .send(ConnCmd::OpenStream {
                stream_id,
                reply: reply_tx,
            })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "connection closed"))?;
        reply_rx
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "connection actor stopped"))?
    }

    /// Accepts the next incoming peer-initiated stream, or returns `None` when the connection closes.
    pub async fn accept_stream(&self) -> Option<Stream> {
        let mut rx = self.inner.accept_stream_rx.lock().await;
        rx.recv().await
    }

    /// Switches the client's local UDP socket to `new_socket` while keeping the same `CID`.
    pub async fn migrate_socket(&self, new_socket: UdpSocket) -> io::Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.inner
            .cmd_tx
            .send(ConnCmd::MigrateSocket {
                new_socket: Arc::new(new_socket),
                reply: reply_tx,
            })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "connection closed"))?;
        reply_rx
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "connection actor stopped"))?
    }

    /// Binds a new local UDP socket at `bind_addr` and migrates this connection to it.
    pub async fn migrate(&self, bind_addr: SocketAddr) -> io::Result<SocketAddr> {
        let new_socket = UdpSocket::bind(bind_addr).await?;
        let new_local_addr = new_socket.local_addr()?;
        self.migrate_socket(new_socket).await?;
        Ok(new_local_addr)
    }

    /// Waits until all queued outbound stream data and finishes have been acknowledged by the peer.
    pub async fn flush(&self) -> io::Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.inner
            .cmd_tx
            .send(ConnCmd::Flush { reply: reply_tx })
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "connection closed"))?;
        reply_rx
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "connection actor stopped"))?
    }
}

pub(crate) fn spawn_client_connection(
    cid: u64,
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
    pkt_rx: mpsc::Receiver<(SocketAddr, Packet)>,
    pkt_tx_self: mpsc::Sender<(SocketAddr, Packet)>,
    config: EndpointConfig,
) -> Connection {
    spawn_connection_actor(
        cid,
        socket,
        peer_addr,
        pkt_rx,
        pkt_tx_self,
        config,
        false,
    )
}

pub(crate) fn spawn_server_connection(
    cid: u64,
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
    pkt_rx: mpsc::Receiver<(SocketAddr, Packet)>,
    pkt_tx_self: mpsc::Sender<(SocketAddr, Packet)>,
    config: EndpointConfig,
) -> Connection {
    spawn_connection_actor(
        cid,
        socket,
        peer_addr,
        pkt_rx,
        pkt_tx_self,
        config,
        true,
    )
}

fn spawn_connection_actor(
    cid: u64,
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
    pkt_rx: mpsc::Receiver<(SocketAddr, Packet)>,
    pkt_tx_self: mpsc::Sender<(SocketAddr, Packet)>,
    config: EndpointConfig,
    is_server: bool,
) -> Connection {
    let (peer_addr_tx, peer_addr_rx) = watch::channel(peer_addr);
    let (cmd_tx, cmd_rx) = mpsc::channel(64);
    let (write_tx, write_rx) = mpsc::channel(WRITE_CHANNEL_CAPACITY);
    let (accept_stream_tx, accept_stream_rx) = mpsc::unbounded_channel();

    let actor = ConnectionActor {
        cid,
        socket,
        peer_addr,
        peer_addr_tx,
        pkt_rx,
        pkt_tx_self,
        cmd_rx,
        write_tx,
        write_rx,
        accept_stream_tx,
        reliability: ReliabilityState::new(
            config.initial_cwnd,
            config.min_cwnd,
            config.max_cwnd,
            config.fast_loss_threshold,
        ),
        streams: HashMap::new(),
        send_buf: BytesMut::with_capacity(MAX_DATAGRAM_SIZE),
        migrated_reader: None,
        flush_waiters: Vec::new(),
        config,
        is_server,
    };

    let actor_handle = tokio::spawn(actor.run());
    Connection {
        inner: Arc::new(ConnectionInner {
            cid,
            peer_addr_rx,
            cmd_tx,
            accept_stream_rx: tokio::sync::Mutex::new(accept_stream_rx),
            actor_handle,
        }),
    }
}

struct ConnectionActor {
    cid: u64,
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
    peer_addr_tx: watch::Sender<SocketAddr>,
    pkt_rx: mpsc::Receiver<(SocketAddr, Packet)>,
    pkt_tx_self: mpsc::Sender<(SocketAddr, Packet)>,
    cmd_rx: mpsc::Receiver<ConnCmd>,
    write_tx: mpsc::Sender<StreamWriteCmd>,
    write_rx: mpsc::Receiver<StreamWriteCmd>,
    accept_stream_tx: mpsc::UnboundedSender<Stream>,
    reliability: ReliabilityState,
    streams: HashMap<u64, StreamState>,
    send_buf: BytesMut,
    migrated_reader: Option<JoinHandle<()>>,
    flush_waiters: Vec<oneshot::Sender<io::Result<()>>>,
    config: EndpointConfig,
    is_server: bool,
}

impl Drop for ConnectionActor {
    fn drop(&mut self) {
        if let Some(handle) = self.migrated_reader.take() {
            handle.abort();
        }
    }
}

impl ConnectionActor {
    async fn run(mut self) {
        let rto_tick = Duration::from_millis(5).min(self.config.rto.max(Duration::from_millis(1)));
        let mut rto_interval = time::interval(rto_tick);
        rto_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        let ack_delay = self.config.ack_delay;
        let ack_timer = time::sleep(ack_delay);
        tokio::pin!(ack_timer);
        let mut ack_timer_armed = false;

        loop {
            if !self.reliability.has_pending_acks() {
                ack_timer_armed = false;
            } else if !ack_timer_armed {
                ack_timer.as_mut().reset(time::Instant::now() + ack_delay);
                ack_timer_armed = true;
            }

            tokio::select! {
                biased;

                maybe_pkt = self.pkt_rx.recv() => {
                    let Some((src_addr, pkt)) = maybe_pkt else {
                        break;
                    };
                    let mut eof_streams = Vec::new();
                    let mut saw_ooo = self
                        .handle_incoming_packet(src_addr, pkt, &mut eof_streams)
                        .await;
                    for _ in 0..31 {
                        match self.pkt_rx.try_recv() {
                            Ok((src_addr, pkt)) => {
                                saw_ooo |= self
                                    .handle_incoming_packet(src_addr, pkt, &mut eof_streams)
                                    .await;
                            }
                            Err(_) => break,
                        }
                    }
                    if !eof_streams.is_empty()
                        || saw_ooo
                        || self.reliability.pending_ack_count() >= self.config.ack_batch_threshold
                    {
                        self.flush_pending_acks().await;
                        ack_timer_armed = false;
                    }
                    for sid in eof_streams {
                        if let Some(state) = self.streams.get_mut(&sid) {
                            state.app_tx = None;
                        }
                    }
                    self.maybe_notify_flush_waiters();
                }

                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        break;
                    };
                    self.handle_cmd(cmd);
                }

                Some(write_cmd) = self.write_rx.recv(), if self.reliability.can_send() => {
                    self.send_stream_cmd(write_cmd).await;
                    let budget = self.config.max_cwnd.min(32);
                    for _ in 1..budget {
                        if !self.reliability.can_send() {
                            break;
                        }
                        match self.write_rx.try_recv() {
                            Ok(cmd) => self.send_stream_cmd(cmd).await,
                            Err(_) => break,
                        }
                    }
                    self.maybe_notify_flush_waiters();
                }

                _ = &mut ack_timer, if ack_timer_armed => {
                    self.flush_pending_acks().await;
                    ack_timer_armed = false;
                }

                _ = rto_interval.tick() => {
                    if self.reliability.inflight_len() == 0 {
                        continue;
                    }
                    let now = Instant::now();
                    let rto = self.reliability.effective_rto(self.config.rto);
                    let retransmissions = self.reliability.collect_rto_retransmissions(
                        self.cid,
                        now,
                        rto,
                    );
                    for pkt in retransmissions {
                        self.send_raw_packet(&pkt).await;
                    }
                }
            }
        }
    }

    fn handle_cmd(&mut self, cmd: ConnCmd) {
        match cmd {
            ConnCmd::OpenStream { stream_id, reply } => {
                if self.streams.contains_key(&stream_id) {
                    let _ = reply.send(Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("stream {stream_id} already exists"),
                    )));
                    return;
                }
                let (app_tx, app_rx) = mpsc::unbounded_channel();
                self.streams.insert(stream_id, StreamState::new(app_tx));
                let stream = Stream::new(
                    stream_id,
                    app_rx,
                    self.write_tx.clone(),
                    self.config.max_chunk_size,
                );
                let _ = reply.send(Ok(stream));
            }
            ConnCmd::MigrateSocket { new_socket, reply } => {
                self.socket = new_socket.clone();
                if let Some(prev) = self.migrated_reader.take() {
                    prev.abort();
                }
                let cid = self.cid;
                let pkt_tx = self.pkt_tx_self.clone();
                self.migrated_reader = Some(tokio::spawn(async move {
                    let mut slab = BytesMut::with_capacity(64 * 1024);
                    loop {
                        if slab.capacity() < MAX_DATAGRAM_SIZE {
                            slab = BytesMut::with_capacity(64 * 1024);
                        }
                        match new_socket.recv_buf_from(&mut slab).await {
                            Ok((_, src_addr)) => {
                                let datagram = slab.split().freeze();
                                if let Ok(pkt) = Packet::decode_bytes(datagram)
                                    && pkt.header.cid == cid
                                {
                                    let _ = pkt_tx.send((src_addr, pkt)).await;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }));
                let _ = reply.send(Ok(()));
            }
            ConnCmd::Flush { reply } => {
                if self.reliability.inflight_len() == 0 && self.write_rx.is_empty() {
                    let _ = reply.send(Ok(()));
                } else {
                    self.flush_waiters.push(reply);
                }
            }
        }
    }

    async fn handle_incoming_packet(
        &mut self,
        src_addr: SocketAddr,
        pkt: Packet,
        eof_streams: &mut Vec<u64>,
    ) -> bool {
        if src_addr != self.peer_addr {
            let old_addr = self.peer_addr;
            self.peer_addr = src_addr;
            let _ = self.peer_addr_tx.send(src_addr);
            if self.is_server {
                println!(
                    "Client migration detected! CID={} {} -> {}",
                    self.cid, old_addr, src_addr
                );
            }
        }

        let is_ack_eliciting = pkt.is_ack_eliciting();
        let pn = pkt.header.pn;
        let now = Instant::now();

        for frame in pkt.frames {
            match frame {
                Frame::Ack {
                    largest_acked,
                    acked_pns,
                } => {
                    let fast_retransmits = self.reliability.on_ack_received(
                        self.cid,
                        largest_acked,
                        &acked_pns,
                        now,
                    );
                    for retransmit in fast_retransmits {
                        self.send_raw_packet(&retransmit).await;
                    }
                }
                Frame::Stream {
                    stream_id,
                    offset,
                    data,
                } => {
                    if self.handle_stream_frame(stream_id, offset, data) {
                        eof_streams.push(stream_id);
                    }
                }
            }
        }

        if is_ack_eliciting {
            self.reliability.on_ack_eliciting_received(pn)
        } else {
            false
        }
    }

    fn handle_stream_frame(&mut self, stream_id: u64, offset: u64, data: Bytes) -> bool {
        if !self.streams.contains_key(&stream_id) {
            let (app_tx, app_rx) = mpsc::unbounded_channel();
            self.streams.insert(stream_id, StreamState::new(app_tx));
            let stream = Stream::new(
                stream_id,
                app_rx,
                self.write_tx.clone(),
                self.config.max_chunk_size,
            );
            let _ = self.accept_stream_tx.send(stream);
        }

        let Some(state) = self.streams.get_mut(&stream_id) else {
            return false;
        };

        state.recv_buf.insert(offset, data);
        while let Some(ready) = state.recv_buf.pop_ready() {
            if let Some(tx) = state.app_tx.as_ref()
                && tx.send(ready).is_err()
            {
                state.app_tx = None;
                break;
            }
        }
        state.recv_buf.is_eof()
    }

    async fn send_stream_cmd(&mut self, cmd: StreamWriteCmd) {
        let frame = match cmd {
            StreamWriteCmd::Data { stream_id, data } => {
                let Some(state) = self.streams.get_mut(&stream_id) else {
                    return;
                };
                if state.fin_sent {
                    return;
                }
                let offset = state.send_offset;
                state.send_offset += data.len() as u64;
                Frame::Stream {
                    stream_id,
                    offset,
                    data,
                }
            }
            StreamWriteCmd::Finish { stream_id } => {
                let Some(state) = self.streams.get_mut(&stream_id) else {
                    return;
                };
                if state.fin_sent {
                    return;
                }
                state.fin_sent = true;
                Frame::Stream {
                    stream_id,
                    offset: state.send_offset,
                    data: Bytes::new(),
                }
            }
        };

        let mut frames = Vec::with_capacity(2);
        frames.push(frame);
        if let Some(ack_frame) = self.reliability.take_ack_frame(MAX_ACK_PNS_PER_FRAME) {
            frames.push(ack_frame);
        }

        let pn = self.reliability.alloc_pn();
        let pkt = Packet {
            header: PacketHeader { cid: self.cid, pn },
            frames,
        };
        let now = Instant::now();
        self.reliability.on_packet_sent(pn, now, pkt.frames.clone());
        self.send_raw_packet(&pkt).await;
    }

    async fn flush_pending_acks(&mut self) {
        while let Some(ack_frame) = self.reliability.take_ack_frame(MAX_ACK_PNS_PER_FRAME) {
            let pn = self.reliability.alloc_pn();
            let pkt = Packet {
                header: PacketHeader { cid: self.cid, pn },
                frames: vec![ack_frame],
            };
            self.send_raw_packet(&pkt).await;
        }
    }

    async fn send_raw_packet(&mut self, pkt: &Packet) {
        self.send_buf.clear();
        if pkt.encode(&mut self.send_buf).is_err() {
            return;
        }
        if let Some(filter) = &self.config.outbound_filter
            && !filter(pkt, self.peer_addr)
        {
            return;
        }
        match self.socket.try_send_to(&self.send_buf, self.peer_addr) {
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let _ = self.socket.send_to(&self.send_buf, self.peer_addr).await;
            }
            Err(_) => {}
        }
    }

    fn maybe_notify_flush_waiters(&mut self) {
        if self.reliability.inflight_len() == 0 && self.write_rx.is_empty() {
            for waiter in self.flush_waiters.drain(..) {
                let _ = waiter.send(Ok(()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reliability_pn_monotonic_and_ack_not_tracked() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let t0 = Instant::now();

        let pn1 = rel.alloc_pn();
        let pn2 = rel.alloc_pn();
        let pn3 = rel.alloc_pn();
        assert_eq!((pn1, pn2, pn3), (1, 2, 3));

        // ACK-only packet must not enter inflight_packets
        rel.on_packet_sent(
            pn1,
            t0,
            vec![Frame::Ack {
                largest_acked: 0,
                acked_pns: vec![],
            }],
        );
        assert_eq!(rel.inflight_len(), 0);

        // Packet with Stream + Ack enters inflight_packets
        rel.on_packet_sent(
            pn2,
            t0,
            vec![
                Frame::Ack {
                    largest_acked: 1,
                    acked_pns: vec![1],
                },
                Frame::Stream {
                    stream_id: 1,
                    offset: 0,
                    data: Bytes::from_static(b"payload"),
                },
            ],
        );
        assert_eq!(rel.inflight_len(), 1);
    }

    #[test]
    fn reliability_rto_extracts_only_stream_frames_with_fresh_pn() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let t0 = Instant::now();
        let rto = Duration::from_millis(300);

        let pn1 = rel.alloc_pn();
        rel.on_packet_sent(
            pn1,
            t0,
            vec![
                Frame::Ack {
                    largest_acked: 5,
                    acked_pns: vec![5],
                },
                Frame::Stream {
                    stream_id: 7,
                    offset: 12,
                    data: Bytes::from_static(b"retransmit me"),
                },
            ],
        );

        // Before RTO: no retransmissions
        assert!(
            rel.collect_rto_retransmissions(99, t0 + Duration::from_millis(299), rto)
                .is_empty()
        );
        assert_eq!(rel.inflight_len(), 1);

        // At RTO: old PN removed, new PN allocated, AckFrame stripped, cwnd halved
        let retx = rel.collect_rto_retransmissions(99, t0 + Duration::from_millis(300), rto);
        assert_eq!(retx.len(), 1);
        assert_eq!(retx[0].header.cid, 99);
        assert_eq!(retx[0].header.pn, 2);
        assert_eq!(
            retx[0].frames,
            vec![Frame::Stream {
                stream_id: 7,
                offset: 12,
                data: Bytes::from_static(b"retransmit me"),
            }]
        );
        assert!(!rel.inflight_packets.contains_key(&pn1));
        assert!(rel.inflight_packets.contains_key(&2));
        assert_eq!(rel.cwnd(), 8);
    }

    #[test]
    fn reliability_fast_retransmit_and_epoch_cwnd_recovery() {
        let mut rel = ReliabilityState::new(16, 4, 32, Some(3));
        let t0 = Instant::now();

        for i in 0..5 {
            let pn = rel.alloc_pn();
            rel.on_packet_sent(
                pn,
                t0,
                vec![Frame::Stream {
                    stream_id: 1,
                    offset: i * 10,
                    data: Bytes::from_static(b"0123456789"),
                }],
            );
        }
        assert_eq!(rel.inflight_len(), 5);

        // Packet 1 and 2 lost; ACK arrives for 4 and 5 -> largest_acked=5, threshold=3 -> pn<=2 lost
        let retx = rel.on_ack_received(55, 5, &[4], t0 + Duration::from_millis(10));
        assert_eq!(retx.len(), 2);
        assert_eq!(retx[0].header.pn, 6);
        assert_eq!(retx[1].header.pn, 7);
        // Multiple losses in same epoch halve cwnd only once:
        // cwnd 16 + 2 newly acked = 18, then halved once -> 9
        assert_eq!(rel.cwnd(), 9);
    }

    #[test]
    fn reliability_ack_generation_batches_and_caps() {
        let mut rel = ReliabilityState::new(8, 2, 16, None);
        assert!(rel.take_ack_frame(10).is_none());

        for pn in [3, 1, 2, 5] {
            rel.on_ack_eliciting_received(pn);
        }
        assert_eq!(rel.pending_ack_count(), 4);

        let f1 = rel.take_ack_frame(2).unwrap();
        assert_eq!(
            f1,
            Frame::Ack {
                largest_acked: 5,
                acked_pns: vec![3, 5],
            }
        );
        let f2 = rel.take_ack_frame(10).unwrap();
        assert_eq!(
            f2,
            Frame::Ack {
                largest_acked: 5,
                acked_pns: vec![1, 2],
            }
        );
        assert!(!rel.has_pending_acks());
    }

    #[test]
    fn reliability_adaptive_rto_and_ooo_detection() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let configured = Duration::from_millis(300);
        assert_eq!(rel.effective_rto(configured), configured);

        let t0 = Instant::now();
        let pn1 = rel.alloc_pn();
        rel.on_packet_sent(
            pn1,
            t0,
            vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from_static(b"a"),
            }],
        );
        let pn2 = rel.alloc_pn();
        rel.on_packet_sent(
            pn2,
            t0 + Duration::from_millis(2),
            vec![Frame::Stream {
                stream_id: 1,
                offset: 1,
                data: Bytes::from_static(b"b"),
            }],
        );

        rel.on_ack_received(1, pn1, &[], t0 + Duration::from_millis(4));
        let rto1 = rel.effective_rto(configured);
        assert!(rto1 >= Duration::from_millis(10) && rto1 < configured);

        rel.on_ack_received(1, pn2, &[], t0 + Duration::from_millis(6));
        assert!(rel.effective_rto(configured) < configured);

        // In-order vs out-of-order / gap detection
        assert!(!rel.on_ack_eliciting_received(1));
        assert!(!rel.on_ack_eliciting_received(2));
        assert!(rel.on_ack_eliciting_received(4)); // gap (skipped 3)
        assert!(rel.on_ack_eliciting_received(3)); // out-of-order fill
    }
}
