use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time;

use crate::endpoint::EndpointConfig;
use crate::protocol::{Frame, MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN, Packet, PacketHeader};
use crate::stream::{Stream, StreamRecvBuffer, StreamWriteCmd};

const MAX_ACK_PNS_PER_FRAME: usize = 128;
const WRITE_CHANNEL_CAPACITY: usize = 512;
const PMTU_PROBE_CANDIDATES: [usize; 2] = [4096, 8960];
const PMTU_WARMUP_ACKS: u64 = 32;
const PMTU_MAX_PROBE_ATTEMPTS: u8 = 8;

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
    latest_rtt: Option<Duration>,
    min_rtt: Option<Duration>,
    rttvar: Duration,
    pto_backoff: u32,
    recent_acks: VecDeque<u64>,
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
            latest_rtt: None,
            min_rtt: None,
            rttvar: Duration::ZERO,
            pto_backoff: 0,
            recent_acks: VecDeque::with_capacity(64),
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
        let is_ooo_or_gap = (self.largest_received_pn == 0 && pn > 1)
            || (self.largest_received_pn > 0 && pn != self.largest_received_pn + 1);
        self.pending_acks.insert(pn);
        if self.recent_acks.back() != Some(&pn) {
            if self.recent_acks.len() == 64 {
                self.recent_acks.pop_front();
            }
            self.recent_acks.push_back(pn);
        }
        if pn > self.largest_received_pn {
            self.largest_received_pn = pn;
        }
        is_ooo_or_gap
    }

    fn update_rtt(&mut self, sample: Duration) {
        self.latest_rtt = Some(sample);
        self.min_rtt = Some(self.min_rtt.map_or(sample, |m| m.min(sample)));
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

    /// Returns the smoothed RTT estimate if at least one RTT sample has been observed.
    pub fn srtt(&self) -> Option<Duration> {
        self.srtt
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

    pub(crate) fn take_ack_frame_with_redundancy(&mut self, max_pns: usize) -> Option<Frame> {
        let Some(Frame::Ack {
            largest_acked,
            mut acked_pns,
        }) = self.take_ack_frame(max_pns)
        else {
            return None;
        };

        let pad_limit = max_pns.min(16);
        if acked_pns.len() < pad_limit
            && self.pending_acks.is_empty()
            && !self.recent_acks.is_empty()
        {
            let initial_len = acked_pns.len();
            for &pn in self.recent_acks.iter().rev() {
                if acked_pns.len() >= pad_limit {
                    break;
                }
                if !acked_pns.contains(&pn) {
                    acked_pns.push(pn);
                }
            }
            if acked_pns.len() > initial_len {
                acked_pns.sort_unstable();
            }
        }

        Some(Frame::Ack {
            largest_acked,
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

        if self
            .inflight_packets
            .first_key_value()
            .is_none_or(|(&pn, _)| pn.saturating_add(threshold) > self.largest_acked_pn)
        {
            return Vec::new();
        }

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

    pub(crate) fn on_ack_received_fast(
        &mut self,
        cid: u64,
        largest_acked: u64,
        acked_pns: &[u64],
        now: Instant,
    ) -> (Vec<Packet>, usize) {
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

        if newly_acked > 0 {
            self.pto_backoff = 0;
            if self.cwnd < self.max_cwnd {
                let growth = if self.is_congested() {
                    newly_acked
                } else {
                    newly_acked * 2
                };
                self.cwnd = (self.cwnd + growth).min(self.max_cwnd);
            }
        }

        let loss_delay = self.srtt.map(|srtt| {
            let max_rtt = srtt.max(self.latest_rtt.unwrap_or(srtt));
            (max_rtt + max_rtt / 8).max(Duration::from_millis(1))
        });

        let Some((&first_pn, &(first_sent_at, _))) = self.inflight_packets.first_key_value()
        else {
            return (Vec::new(), newly_acked);
        };
        let fast_triggered = self
            .fast_loss_threshold
            .is_some_and(|t| first_pn.saturating_add(t) <= self.largest_acked_pn);
        let time_triggered = first_pn < self.largest_acked_pn
            && loss_delay
                .is_some_and(|d| now.saturating_duration_since(first_sent_at) >= d);
        if !fast_triggered && !time_triggered {
            return (Vec::new(), newly_acked);
        }

        let lost_pns: Vec<u64> = self
            .inflight_packets
            .iter()
            .filter(|&(pn, (sent_at, _))| {
                self.fast_loss_threshold
                    .is_some_and(|t| pn.saturating_add(t) <= self.largest_acked_pn)
                    || (*pn < self.largest_acked_pn
                        && loss_delay
                            .is_some_and(|d| now.saturating_duration_since(*sent_at) >= d))
            })
            .map(|(&pn, _)| pn)
            .collect();

        if lost_pns.is_empty() {
            return (Vec::new(), newly_acked);
        }

        (
            self.retransmit_pns_adaptive(cid, &lost_pns, now, false),
            newly_acked,
        )
    }

    fn is_congested(&self) -> bool {
        let (Some(srtt), Some(min_rtt)) = (self.srtt, self.min_rtt) else {
            return false;
        };
        srtt > min_rtt.saturating_mul(2) + Duration::from_millis(2)
    }

    pub(crate) fn earliest_inflight_sent_at(&self) -> Option<Instant> {
        self.inflight_packets
            .first_key_value()
            .map(|(_, (sent_at, _))| *sent_at)
    }

    pub(crate) fn pto_timeout(&self, configured_rto: Duration) -> Duration {
        if let Some(srtt) = self.srtt {
            let base = srtt
                .saturating_add(self.rttvar.saturating_mul(4).max(Duration::from_micros(500)))
                .saturating_add(Duration::from_micros(500));
            let max_shift = if self.is_congested() { 6 } else { 2 };
            let shift = self.pto_backoff.min(max_shift);
            let backed = base.saturating_mul(1u32 << shift);
            let floor = Duration::from_millis(1).min(configured_rto);
            backed.clamp(floor, configured_rto)
        } else {
            let shift = self.pto_backoff.min(4);
            configured_rto
                .min(Duration::from_millis(15))
                .saturating_mul(1u32 << shift)
                .min(configured_rto)
        }
    }

    pub(crate) fn collect_pto_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        pto: Duration,
    ) -> Vec<Packet> {
        let expired_pns: Vec<u64> = self
            .inflight_packets
            .iter()
            .filter_map(|(&pn, (sent_at, _))| {
                if now.saturating_duration_since(*sent_at) >= pto {
                    Some(pn)
                } else {
                    None
                }
            })
            .collect();

        if expired_pns.is_empty() {
            return Vec::new();
        }

        let duplicate_tail = !self.is_congested() && self.pto_backoff >= 1 && expired_pns.len() <= 2;
        self.pto_backoff = self.pto_backoff.saturating_add(1).min(6);
        let mut packets = self.retransmit_pns_adaptive(cid, &expired_pns, now, true);
        if duplicate_tail {
            let mut duplicates = Vec::with_capacity(packets.len());
            for pkt in &packets {
                let new_pn = self.alloc_pn();
                self.inflight_packets
                    .insert(new_pn, (now, pkt.frames.clone()));
                duplicates.push(Packet {
                    header: PacketHeader { cid, pn: new_pn },
                    frames: pkt.frames.clone(),
                });
            }
            packets.extend(duplicates);
        }
        packets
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

    fn retransmit_pns_adaptive(
        &mut self,
        cid: u64,
        lost_pns: &[u64],
        now: Instant,
        is_pto: bool,
    ) -> Vec<Packet> {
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

        if entered_recovery && !is_pto {
            if self.is_congested() {
                self.cwnd = (self.cwnd / 2).max(self.min_cwnd);
            } else {
                self.cwnd = (self.cwnd * 3 / 4).max((self.max_cwnd / 2).max(self.min_cwnd));
            }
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
    fn new(app_tx: mpsc::UnboundedSender<Bytes>, max_ooo_bytes: usize) -> Self {
        Self {
            send_offset: 0,
            fin_sent: false,
            recv_buf: StreamRecvBuffer::with_max_ooo_bytes(max_ooo_bytes),
            app_tx: Some(app_tx),
        }
    }
}

/// Snapshot of real-time connection telemetry counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConnectionStats {
    pub packets_sent: u64,
    pub packets_received: u64,
    pub bytes_sent: u64,
    pub bytes_received: u64,
    pub packets_retransmitted: u64,
    pub migrations: u64,
    pub srtt_us: u64,
    pub cwnd: usize,
}

#[derive(Default)]
struct ConnectionMetrics {
    packets_sent: AtomicU64,
    packets_received: AtomicU64,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
    packets_retransmitted: AtomicU64,
    migrations: AtomicU64,
    srtt_us: AtomicU64,
    cwnd: AtomicUsize,
    closed: AtomicBool,
}

impl ConnectionMetrics {
    fn snapshot(&self) -> ConnectionStats {
        ConnectionStats {
            packets_sent: self.packets_sent.load(Ordering::Relaxed),
            packets_received: self.packets_received.load(Ordering::Relaxed),
            bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            bytes_received: self.bytes_received.load(Ordering::Relaxed),
            packets_retransmitted: self.packets_retransmitted.load(Ordering::Relaxed),
            migrations: self.migrations.load(Ordering::Relaxed),
            srtt_us: self.srtt_us.load(Ordering::Relaxed),
            cwnd: self.cwnd.load(Ordering::Relaxed),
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
    Close {
        error_code: u16,
        reason: Bytes,
        reply: oneshot::Sender<()>,
    },
}

struct ConnectionInner {
    cid: u64,
    peer_addr_rx: watch::Receiver<SocketAddr>,
    cmd_tx: mpsc::Sender<ConnCmd>,
    accept_stream_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Stream>>,
    metrics: Arc<ConnectionMetrics>,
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

    /// Returns a lock-free snapshot of real-time connection metrics.
    pub fn stats(&self) -> ConnectionStats {
        self.inner.metrics.snapshot()
    }

    /// Returns `true` if the connection has been closed locally, by the peer, or due to idle timeout.
    pub fn is_closed(&self) -> bool {
        self.inner.metrics.closed.load(Ordering::Acquire) || self.inner.actor_handle.is_finished()
    }

    /// Gracefully closes the connection by sending a `ConnectionClose` frame to the peer.
    pub async fn close(&self, error_code: u16, reason: impl Into<Bytes>) -> io::Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .inner
            .cmd_tx
            .send(ConnCmd::Close {
                error_code,
                reason: reason.into(),
                reply: reply_tx,
            })
            .await
            .is_ok()
        {
            let _ = reply_rx.await;
        }
        Ok(())
    }
}

pub(crate) fn spawn_client_connection(
    cid: u64,
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
    pkt_rx: mpsc::Receiver<(SocketAddr, Packet)>,
    pkt_tx_self: mpsc::Sender<(SocketAddr, Packet)>,
    config: EndpointConfig,
    is_connected: bool,
) -> Connection {
    spawn_connection_actor(
        cid,
        socket,
        peer_addr,
        pkt_rx,
        pkt_tx_self,
        config,
        false,
        is_connected,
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
        false,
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
    is_connected: bool,
) -> Connection {
    let (peer_addr_tx, peer_addr_rx) = watch::channel(peer_addr);
    let (cmd_tx, cmd_rx) = mpsc::channel(64);
    let (write_tx, write_rx) = mpsc::channel(WRITE_CHANNEL_CAPACITY);
    let (accept_stream_tx, accept_stream_rx) = mpsc::unbounded_channel();
    let metrics = Arc::new(ConnectionMetrics::default());
    metrics.cwnd.store(config.initial_cwnd, Ordering::Relaxed);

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
        closed_streams: HashSet::new(),
        send_buf: BytesMut::with_capacity(MAX_DATAGRAM_SIZE),
        migrated_reader: None,
        flush_waiters: Vec::new(),
        metrics: metrics.clone(),
        last_activity: Instant::now(),
        effective_chunk_size: Arc::new(AtomicUsize::new(config.max_chunk_size.max(1))),
        pmtu_acked_packets: 0,
        pmtu_stage: 0,
        pmtu_probe: None,
        pmtu_attempts: 0,
        pmtu_done: config.max_chunk_size >= PMTU_PROBE_CANDIDATES[PMTU_PROBE_CANDIDATES.len() - 1],
        pending_write_cmds: VecDeque::new(),
        config,
        is_server,
        is_connected,
    };

    let actor_handle = tokio::spawn(actor.run());
    Connection {
        inner: Arc::new(ConnectionInner {
            cid,
            peer_addr_rx,
            cmd_tx,
            accept_stream_rx: tokio::sync::Mutex::new(accept_stream_rx),
            metrics,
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
    closed_streams: HashSet<u64>,
    send_buf: BytesMut,
    migrated_reader: Option<JoinHandle<()>>,
    flush_waiters: Vec<oneshot::Sender<io::Result<()>>>,
    metrics: Arc<ConnectionMetrics>,
    last_activity: Instant,
    effective_chunk_size: Arc<AtomicUsize>,
    pmtu_acked_packets: u64,
    pmtu_stage: usize,
    pmtu_probe: Option<(u64, usize)>,
    pmtu_attempts: u8,
    pmtu_done: bool,
    pending_write_cmds: VecDeque<StreamWriteCmd>,
    config: EndpointConfig,
    is_server: bool,
    is_connected: bool,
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
        let ack_delay = self.config.ack_delay;
        let ack_timer = time::sleep(ack_delay);
        tokio::pin!(ack_timer);
        let mut ack_timer_armed = false;

        let loss_timer = time::sleep(Duration::from_secs(3600));
        tokio::pin!(loss_timer);
        let mut armed_loss_deadline: Option<Instant> = None;

        loop {
            let mut drained_pending = false;
            while !self.pending_write_cmds.is_empty() && self.reliability.can_send() {
                let cmd = self.pending_write_cmds.pop_front().expect("checked non-empty");
                self.send_stream_cmd(cmd, Instant::now()).await;
                drained_pending = true;
            }
            if drained_pending {
                self.sync_reliability_metrics();
                self.maybe_notify_flush_waiters();
            }

            if !self.reliability.has_pending_acks() {
                ack_timer_armed = false;
            } else if !ack_timer_armed {
                ack_timer.as_mut().reset(time::Instant::now() + ack_delay);
                ack_timer_armed = true;
            }

            let pto_deadline = self
                .reliability
                .earliest_inflight_sent_at()
                .map(|sent_at| sent_at + self.reliability.pto_timeout(self.config.rto));
            let idle_deadline = self.config.idle_timeout.map(|t| self.last_activity + t);
            let next_deadline = match (pto_deadline, idle_deadline) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            match next_deadline {
                Some(deadline) => {
                    let should_reset = match armed_loss_deadline {
                        None => true,
                        Some(armed) => {
                            armed.saturating_duration_since(deadline) > Duration::from_micros(100)
                        }
                    };
                    if should_reset {
                        let rem = deadline.saturating_duration_since(Instant::now());
                        loss_timer.as_mut().reset(time::Instant::now() + rem);
                        armed_loss_deadline = Some(deadline);
                    }
                }
                None => {
                    armed_loss_deadline = None;
                }
            }
            let loss_timer_armed = armed_loss_deadline.is_some();

            tokio::select! {
                biased;

                maybe_pkt = self.pkt_rx.recv() => {
                    let Some((src_addr, pkt)) = maybe_pkt else {
                        break;
                    };
                    let mut eof_streams = Vec::new();
                    let mut saw_ooo = false;
                    let mut peer_closed = false;
                    let now = Instant::now();

                    let (ooo, closed) = self
                        .handle_incoming_packet(src_addr, pkt, &mut eof_streams, now)
                        .await;
                    saw_ooo |= ooo;
                    peer_closed |= closed;

                    if !peer_closed {
                        for _ in 0..63 {
                            match self.pkt_rx.try_recv() {
                                Ok((src_addr, pkt)) => {
                                    let (ooo, closed) = self
                                        .handle_incoming_packet(
                                            src_addr,
                                            pkt,
                                            &mut eof_streams,
                                            now,
                                        )
                                        .await;
                                    saw_ooo |= ooo;
                                    peer_closed |= closed;
                                    if peer_closed {
                                        break;
                                    }
                                }
                                Err(_) => break,
                            }
                        }
                    }
                    let has_ooo = self.streams.values().any(|s| s.recv_buf.ooo_bytes() > 0);
                    if !peer_closed
                        && (!eof_streams.is_empty()
                            || saw_ooo
                            || has_ooo
                            || self.reliability.pending_ack_count() >= self.config.ack_batch_threshold)
                    {
                        self.flush_pending_acks(now).await;
                        ack_timer_armed = false;
                    }
                    for sid in eof_streams {
                        self.retire_if_done(sid);
                    }
                    self.sync_reliability_metrics();
                    self.maybe_notify_flush_waiters();
                    if peer_closed {
                        self.terminate_actor();
                        break;
                    }
                }

                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        break;
                    };
                    if self.handle_cmd(cmd).await {
                        break;
                    }
                }

                Some(write_cmd) = self.write_rx.recv(), if self.reliability.can_send() && self.pending_write_cmds.is_empty() => {
                    let now = Instant::now();
                    self.send_stream_cmd(write_cmd, now).await;
                    let budget = self.config.max_cwnd;
                    for _ in 1..budget {
                        if !self.reliability.can_send() || !self.pending_write_cmds.is_empty() {
                            break;
                        }
                        match self.write_rx.try_recv() {
                            Ok(cmd) => self.send_stream_cmd(cmd, now).await,
                            Err(_) => break,
                        }
                    }
                    self.sync_reliability_metrics();
                    self.maybe_notify_flush_waiters();
                }

                _ = &mut ack_timer, if ack_timer_armed => {
                    let now = Instant::now();
                    self.flush_pending_acks(now).await;
                    ack_timer_armed = false;
                }

                _ = &mut loss_timer, if loss_timer_armed => {
                    armed_loss_deadline = None;
                    let now = Instant::now();
                    if let Some(timeout) = self.config.idle_timeout
                        && now.saturating_duration_since(self.last_activity) >= timeout
                    {
                        self.terminate_actor();
                        break;
                    }
                    if self.reliability.inflight_len() > 0 {
                        let pto = self.reliability.pto_timeout(self.config.rto);
                        let retransmissions = self.reliability.collect_pto_retransmissions(
                            self.cid,
                            now,
                            pto,
                        );
                        for pkt in retransmissions {
                            self.send_retransmission(pkt, now).await;
                        }
                        self.sync_reliability_metrics();
                    }
                }
            }
        }
    }

    async fn handle_cmd(&mut self, cmd: ConnCmd) -> bool {
        match cmd {
            ConnCmd::OpenStream { stream_id, reply } => {
                if self.streams.contains_key(&stream_id)
                    || self.closed_streams.contains(&stream_id)
                {
                    let _ = reply.send(Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("stream {stream_id} already exists"),
                    )));
                    return false;
                }
                if self.streams.len() >= self.config.max_concurrent_streams {
                    let _ = reply.send(Err(io::Error::other("max concurrent streams exceeded")));
                    return false;
                }
                let (app_tx, app_rx) = mpsc::unbounded_channel();
                self.streams.insert(
                    stream_id,
                    StreamState::new(app_tx, self.config.max_stream_ooo_bytes),
                );
                let stream = Stream::with_shared_chunk_size(
                    stream_id,
                    app_rx,
                    self.write_tx.clone(),
                    self.effective_chunk_size.clone(),
                );
                let _ = reply.send(Ok(stream));
                false
            }
            ConnCmd::MigrateSocket { new_socket, reply } => {
                let connected = new_socket.connect(self.peer_addr).await.is_ok();
                self.is_connected = connected;
                self.socket = new_socket.clone();
                if let Some(prev) = self.migrated_reader.take() {
                    prev.abort();
                }
                let cid = self.cid;
                let peer_addr = self.peer_addr;
                let pkt_tx = self.pkt_tx_self.clone();
                self.migrated_reader = Some(tokio::spawn(async move {
                    let mut slab = BytesMut::with_capacity(64 * 1024);
                    loop {
                        if slab.capacity() < MAX_DATAGRAM_SIZE {
                            slab = BytesMut::with_capacity(64 * 1024);
                        }
                        let recv_res = if connected {
                            new_socket.recv_buf(&mut slab).await.map(|_| peer_addr)
                        } else {
                            new_socket.recv_buf_from(&mut slab).await.map(|(_, addr)| addr)
                        };
                        match recv_res {
                            Ok(src_addr) => {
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
                self.reset_pmtu();
                let _ = reply.send(Ok(()));
                false
            }
            ConnCmd::Flush { reply } => {
                if self.reliability.inflight_len() == 0
                    && self.write_rx.is_empty()
                    && self.pending_write_cmds.is_empty()
                {
                    let _ = reply.send(Ok(()));
                } else {
                    self.flush_waiters.push(reply);
                }
                false
            }
            ConnCmd::Close {
                error_code,
                reason,
                reply,
            } => {
                let pn = self.reliability.alloc_pn();
                let pkt = Packet {
                    header: PacketHeader { cid: self.cid, pn },
                    frames: vec![Frame::ConnectionClose { error_code, reason }],
                };
                let now = Instant::now();
                self.send_raw_packet(&pkt, now).await;
                self.terminate_actor();
                let _ = reply.send(());
                true
            }
        }
    }

    async fn handle_incoming_packet(
        &mut self,
        src_addr: SocketAddr,
        pkt: Packet,
        eof_streams: &mut Vec<u64>,
        now: Instant,
    ) -> (bool, bool) {
        self.last_activity = now;
        self.metrics.packets_received.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .bytes_received
            .fetch_add(pkt.encoded_len() as u64, Ordering::Relaxed);

        if src_addr != self.peer_addr {
            let old_addr = self.peer_addr;
            self.peer_addr = src_addr;
            let _ = self.peer_addr_tx.send(src_addr);
            self.metrics.migrations.fetch_add(1, Ordering::Relaxed);
            self.reset_pmtu();
            if self.is_server && self.config.log_migrations {
                println!(
                    "Client migration detected! CID={} {} -> {}",
                    self.cid, old_addr, src_addr
                );
            }
        }

        let is_ack_eliciting = pkt.is_ack_eliciting();
        let pn = pkt.header.pn;
        let mut peer_closed = false;
        let mut data_dropped = false;

        for frame in pkt.frames {
            match frame {
                Frame::Ack {
                    largest_acked,
                    acked_pns,
                } => {
                    let probe_acked = self.pmtu_probe.is_some_and(|(probe_pn, _)| {
                        largest_acked == probe_pn || acked_pns.contains(&probe_pn)
                    });
                    let (fast_retransmits, newly_acked) = self.reliability.on_ack_received_fast(
                        self.cid,
                        largest_acked,
                        &acked_pns,
                        now,
                    );
                    self.pmtu_acked_packets = self
                        .pmtu_acked_packets
                        .saturating_add(newly_acked as u64);
                    if probe_acked
                        && let Some((_, target)) = self.pmtu_probe.take()
                    {
                        self.effective_chunk_size.store(target, Ordering::Relaxed);
                        self.pmtu_attempts = 0;
                        self.pmtu_stage += 1;
                        while self.pmtu_stage < PMTU_PROBE_CANDIDATES.len()
                            && PMTU_PROBE_CANDIDATES[self.pmtu_stage] <= target
                        {
                            self.pmtu_stage += 1;
                        }
                        if self.pmtu_stage >= PMTU_PROBE_CANDIDATES.len() {
                            self.pmtu_done = true;
                        }
                    }
                    for retransmit in fast_retransmits {
                        self.send_retransmission(retransmit, now).await;
                    }
                }
                Frame::Stream {
                    stream_id,
                    offset,
                    data,
                } => {
                    let (eof, dropped) = self.handle_stream_frame(stream_id, offset, data);
                    if eof {
                        eof_streams.push(stream_id);
                    }
                    data_dropped |= dropped;
                }
                Frame::ConnectionClose { .. } => {
                    peer_closed = true;
                }
            }
        }

        let saw_ooo = if is_ack_eliciting && !peer_closed && !data_dropped {
            self.reliability.on_ack_eliciting_received(pn)
        } else {
            false
        };
        (saw_ooo, peer_closed)
    }

    fn handle_stream_frame(&mut self, stream_id: u64, offset: u64, data: Bytes) -> (bool, bool) {
        if self.closed_streams.contains(&stream_id) {
            return (false, false);
        }
        if !self.streams.contains_key(&stream_id) {
            if self.streams.len() >= self.config.max_concurrent_streams {
                return (false, false);
            }
            let (app_tx, app_rx) = mpsc::unbounded_channel();
            self.streams.insert(
                stream_id,
                StreamState::new(app_tx, self.config.max_stream_ooo_bytes),
            );
            let stream = Stream::with_shared_chunk_size(
                stream_id,
                app_rx,
                self.write_tx.clone(),
                self.effective_chunk_size.clone(),
            );
            let _ = self.accept_stream_tx.send(stream);
        }

        let Some(state) = self.streams.get_mut(&stream_id) else {
            return (false, false);
        };

        let (_, dropped) = state.recv_buf.insert_tracked(offset, data);
        while let Some(ready) = state.recv_buf.pop_ready() {
            if let Some(tx) = state.app_tx.as_ref()
                && tx.send(ready).is_err()
            {
                state.app_tx = None;
                break;
            }
        }
        (state.recv_buf.is_eof(), dropped)
    }

    fn retire_if_done(&mut self, stream_id: u64) {
        let should_remove = if let Some(state) = self.streams.get_mut(&stream_id) {
            state.app_tx = None;
            state.fin_sent && state.recv_buf.is_eof()
        } else {
            false
        };
        if should_remove {
            self.streams.remove(&stream_id);
            self.closed_streams.insert(stream_id);
        }
    }

    fn next_pmtu_target(&mut self) -> Option<usize> {
        while self.pmtu_stage < PMTU_PROBE_CANDIDATES.len()
            && PMTU_PROBE_CANDIDATES[self.pmtu_stage] <= self.config.max_chunk_size
        {
            self.pmtu_stage += 1;
        }
        if self.pmtu_done
            || self.pmtu_probe.is_some()
            || self.pmtu_acked_packets < PMTU_WARMUP_ACKS
            || self.pmtu_stage >= PMTU_PROBE_CANDIDATES.len()
        {
            return None;
        }
        let target = PMTU_PROBE_CANDIDATES[self.pmtu_stage]
            .min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 19);
        Some(target)
    }

    fn reset_pmtu(&mut self) {
        self.effective_chunk_size
            .store(self.config.max_chunk_size.max(1), Ordering::Relaxed);
        self.pmtu_stage = 0;
        self.pmtu_probe = None;
        self.pmtu_attempts = 0;
        self.pmtu_done =
            self.config.max_chunk_size >= PMTU_PROBE_CANDIDATES[PMTU_PROBE_CANDIDATES.len() - 1];
    }

    fn coalesce_write_data(
        &mut self,
        stream_id: u64,
        initial: Bytes,
        target: usize,
    ) -> (Bytes, bool) {
        let mut merged = BytesMut::with_capacity(target.max(initial.len()));
        let mut remaining = target;
        let take = remaining.min(initial.len());
        merged.extend_from_slice(&initial[..take]);
        remaining -= take;

        let mut deferred: VecDeque<StreamWriteCmd> = VecDeque::new();
        if initial.len() > take {
            deferred.push_back(StreamWriteCmd::Data {
                stream_id,
                data: initial.slice(take..),
            });
        }

        while remaining > 0 {
            let next = if let Some(cmd) = self.pending_write_cmds.pop_front() {
                cmd
            } else {
                match self.write_rx.try_recv() {
                    Ok(cmd) => cmd,
                    Err(_) => break,
                }
            };
            match next {
                StreamWriteCmd::Data {
                    stream_id: sid,
                    data,
                } if sid == stream_id => {
                    let take = remaining.min(data.len());
                    merged.extend_from_slice(&data[..take]);
                    remaining -= take;
                    if data.len() > take {
                        deferred.push_back(StreamWriteCmd::Data {
                            stream_id,
                            data: data.slice(take..),
                        });
                    }
                }
                other => deferred.push_back(other),
            }
        }

        if !deferred.is_empty() {
            deferred.append(&mut self.pending_write_cmds);
            self.pending_write_cmds = deferred;
        }

        (merged.freeze(), remaining == 0)
    }

    async fn send_stream_cmd(&mut self, cmd: StreamWriteCmd, now: Instant) {
        let (frame, probe_target) = match cmd {
            StreamWriteCmd::Data { stream_id, data } => {
                if !self
                    .streams
                    .get(&stream_id)
                    .is_some_and(|state| !state.fin_sent)
                {
                    return;
                }
                let mut data = data;
                let mut probe_target = None;
                if let Some(target) = self.next_pmtu_target()
                    && data.len() < target
                {
                    let (merged, reached_target) =
                        self.coalesce_write_data(stream_id, data, target);
                    data = merged;
                    if reached_target {
                        probe_target = Some(target);
                    }
                }
                let Some(state) = self.streams.get_mut(&stream_id) else {
                    return;
                };
                if state.fin_sent {
                    return;
                }
                let offset = state.send_offset;
                state.send_offset += data.len() as u64;
                (
                    Frame::Stream {
                        stream_id,
                        offset,
                        data,
                    },
                    probe_target,
                )
            }
            StreamWriteCmd::Finish { stream_id } => {
                let Some(state) = self.streams.get_mut(&stream_id) else {
                    return;
                };
                if state.fin_sent {
                    return;
                }
                state.fin_sent = true;
                (
                    Frame::Stream {
                        stream_id,
                        offset: state.send_offset,
                        data: Bytes::new(),
                    },
                    None,
                )
            }
        };

        self.send_stream_frame_packet(frame, probe_target, now).await;
    }

    async fn send_stream_frame_packet(
        &mut self,
        frame: Frame,
        probe_target: Option<usize>,
        now: Instant,
    ) {
        let data_len = match &frame {
            Frame::Stream { data, .. } => data.len(),
            _ => 0,
        };
        let mut frames = Vec::with_capacity(2);
        let max_udp_payload = (PACKET_HEADER_LEN
            + 19
            + self
                .effective_chunk_size
                .load(Ordering::Relaxed)
                .max(data_len))
        .min(MAX_DATAGRAM_SIZE);
        let used = PACKET_HEADER_LEN + frame.encoded_len();
        frames.push(frame);
        let avail = max_udp_payload.saturating_sub(used);
        if avail >= 19 {
            let max_pns = ((avail - 11) / 8).min(MAX_ACK_PNS_PER_FRAME);
            if let Some(ack_frame) = self.reliability.take_ack_frame_with_redundancy(max_pns) {
                frames.push(ack_frame);
            }
        }

        let pn = self.reliability.alloc_pn();
        if let Some(target) = probe_target {
            self.pmtu_probe = Some((pn, target));
            self.pmtu_attempts = self.pmtu_attempts.saturating_add(1);
        }
        let pkt = Packet {
            header: PacketHeader { cid: self.cid, pn },
            frames,
        };
        self.send_raw_packet(&pkt, now).await;
        self.reliability.on_packet_sent(pn, now, pkt.frames);
    }

    async fn send_retransmission(&mut self, retransmit: Packet, now: Instant) {
        let base = self.effective_chunk_size.load(Ordering::Relaxed).max(1);
        let oversized = retransmit
            .frames
            .iter()
            .any(|f| matches!(f, Frame::Stream { data, .. } if data.len() > base));
        if !oversized {
            self.metrics
                .packets_retransmitted
                .fetch_add(1, Ordering::Relaxed);
            self.send_raw_packet(&retransmit, now).await;
            return;
        }

        let retransmit_pn = retransmit.header.pn;
        self.reliability.inflight_packets.remove(&retransmit_pn);
        self.pmtu_probe = None;
        if self.pmtu_attempts >= PMTU_MAX_PROBE_ATTEMPTS {
            self.pmtu_done = true;
        }
        let split_size = self.config.max_chunk_size.max(1);
        for frame in retransmit.frames {
            match frame {
                Frame::Stream {
                    stream_id,
                    offset,
                    data,
                } if data.len() > base => {
                    let mut start = 0;
                    while start < data.len() {
                        let end = (start + split_size).min(data.len());
                        let frame = Frame::Stream {
                            stream_id,
                            offset: offset + start as u64,
                            data: data.slice(start..end),
                        };
                        let pn = self.reliability.alloc_pn();
                        let pkt = Packet {
                            header: PacketHeader { cid: self.cid, pn },
                            frames: vec![frame],
                        };
                        self.metrics
                            .packets_retransmitted
                            .fetch_add(1, Ordering::Relaxed);
                        self.send_raw_packet(&pkt, now).await;
                        self.reliability.on_packet_sent(pn, now, pkt.frames);
                        start = end;
                    }
                }
                other => {
                    let pn = self.reliability.alloc_pn();
                    let pkt = Packet {
                        header: PacketHeader { cid: self.cid, pn },
                        frames: vec![other],
                    };
                    self.metrics
                        .packets_retransmitted
                        .fetch_add(1, Ordering::Relaxed);
                    self.send_raw_packet(&pkt, now).await;
                    self.reliability.on_packet_sent(pn, now, pkt.frames);
                }
            }
        }
    }

    async fn flush_pending_acks(&mut self, now: Instant) {
        while let Some(ack_frame) = self
            .reliability
            .take_ack_frame_with_redundancy(MAX_ACK_PNS_PER_FRAME)
        {
            let pn = self.reliability.alloc_pn();
            let pkt = Packet {
                header: PacketHeader { cid: self.cid, pn },
                frames: vec![ack_frame],
            };
            self.send_raw_packet(&pkt, now).await;
        }
    }

    async fn send_raw_packet(&mut self, pkt: &Packet, now: Instant) {
        self.send_buf.clear();
        if pkt.encode(&mut self.send_buf).is_err() {
            return;
        }
        if let Some(filter) = &self.config.outbound_filter
            && !filter(pkt, self.peer_addr)
        {
            return;
        }
        let sent = if self.is_connected {
            match self.socket.try_send(&self.send_buf) {
                Ok(_) => true,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.socket.send(&self.send_buf).await.is_ok()
                }
                Err(_) => false,
            }
        } else {
            match self.socket.try_send_to(&self.send_buf, self.peer_addr) {
                Ok(_) => true,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.socket
                        .send_to(&self.send_buf, self.peer_addr)
                        .await
                        .is_ok()
                }
                Err(_) => false,
            }
        };
        if sent {
            self.last_activity = now;
            self.metrics.packets_sent.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .bytes_sent
                .fetch_add(self.send_buf.len() as u64, Ordering::Relaxed);
        }
    }

    fn sync_reliability_metrics(&self) {
        self.metrics
            .cwnd
            .store(self.reliability.cwnd(), Ordering::Relaxed);
        if let Some(srtt) = self.reliability.srtt() {
            self.metrics
                .srtt_us
                .store(srtt.as_micros() as u64, Ordering::Relaxed);
        }
    }

    fn terminate_actor(&mut self) {
        self.metrics.closed.store(true, Ordering::Release);
        for waiter in self.flush_waiters.drain(..) {
            let _ = waiter.send(Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "connection closed",
            )));
        }
        for (_, state) in self.streams.iter_mut() {
            state.app_tx = None;
        }
    }

    fn maybe_notify_flush_waiters(&mut self) {
        if self.reliability.inflight_len() == 0
            && self.write_rx.is_empty()
            && self.pending_write_cmds.is_empty()
        {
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

    #[tokio::test]
    async fn connection_close_notifies_peer_and_stats_track_traffic() {
        use crate::endpoint::Endpoint;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind("127.0.0.1:0").await.unwrap();

        let conn = client.connect(server_addr, 9001).await.unwrap();
        let mut s = conn.open_stream(1).await.unwrap();
        s.write_all(b"hello stats").await.unwrap();
        conn.flush().await.unwrap();

        let srv_conn = server.accept().await.unwrap();
        let mut srv_s = srv_conn.accept_stream().await.unwrap();
        let mut buf = [0u8; 11];
        srv_s.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello stats");

        let client_stats = conn.stats();
        let server_stats = srv_conn.stats();
        assert!(client_stats.packets_sent >= 1);
        assert!(client_stats.bytes_sent >= 11);
        assert!(server_stats.packets_received >= 1);
        assert!(server_stats.bytes_received >= 11);
        assert!(client_stats.cwnd > 0);
        assert!(!conn.is_closed());
        assert!(!srv_conn.is_closed());

        conn.close(0, Bytes::from_static(b"done")).await.unwrap();
        assert!(conn.is_closed());

        // Peer receives ConnectionClose and closes its stream/actor
        let mut eof = [0u8; 4];
        assert_eq!(srv_s.read(&mut eof).await.unwrap(), 0);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(srv_conn.is_closed());
    }

    #[tokio::test]
    async fn idle_timeout_and_max_concurrent_streams_enforced() {
        use crate::endpoint::Endpoint;

        let server = Endpoint::bind_with_config(
            "127.0.0.1:0",
            EndpointConfig {
                idle_timeout: Some(Duration::from_millis(60)),
                max_concurrent_streams: 2,
                ..EndpointConfig::default()
            },
        )
        .await
        .unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind_with_config(
            "127.0.0.1:0",
            EndpointConfig {
                idle_timeout: Some(Duration::from_millis(60)),
                max_concurrent_streams: 2,
                ..EndpointConfig::default()
            },
        )
        .await
        .unwrap();

        let conn = client.connect(server_addr, 9002).await.unwrap();
        let _s1 = conn.open_stream(1).await.unwrap();
        let _s2 = conn.open_stream(2).await.unwrap();
        assert!(conn.open_stream(3).await.is_err());

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(conn.is_closed());
    }
}
