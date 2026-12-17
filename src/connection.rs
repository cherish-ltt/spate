use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time;

use crate::endpoint::{
    EndpointConfig, PktBatch, recv_datagram_into_slab, try_recv_datagram_into_slab,
};
use crate::protocol::{
    FRAME_TYPE_ACK, FRAME_TYPE_CONNECTION_CLOSE, FRAME_TYPE_STREAM, Frame, MAX_DATAGRAM_SIZE,
    PACKET_HEADER_LEN, Packet, PacketHeader,
};
use crate::stream::{Stream, StreamRecvBuffer, StreamWriteCmd};

const MAX_ACK_PNS_PER_FRAME: usize = 128;
const WRITE_CHANNEL_CAPACITY: usize = 32;
const PMTU_MAX_CANDIDATE: usize = MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 19;
const PMTU_PROBE_CANDIDATES: [usize; 2] = [4096, PMTU_MAX_CANDIDATE];
const PMTU_WARMUP_ACKS: u64 = 4;
const PMTU_MAX_PROBE_ATTEMPTS: u8 = 8;

fn broken_pipe(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, msg)
}

/// Pure deterministic reliability, congestion-window, and ACK state machine.
#[derive(Debug, Default)]
pub struct ReliabilityState {
    next_pn: u64,
    pub inflight_packets: BTreeMap<u64, (Instant, Vec<Frame>)>,
    pending_mask: u128,
    received_mask: u128,
    pending_overflow: BTreeSet<u64>,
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
    loss_ewma: u32,
    pn_to_group: HashMap<u64, u64>,
    group_to_pns: HashMap<u64, Vec<u64>>,
}

struct RecoveryCtx {
    now: Instant,
    adaptive: bool,
    is_pto: bool,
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
        Self {
            next_pn: 1,
            cwnd: initial_cwnd.clamp(min_cwnd, max_cwnd),
            min_cwnd,
            max_cwnd,
            fast_loss_threshold,
            ..Self::default()
        }
    }

    pub fn alloc_pn(&mut self) -> u64 {
        let pn = self.next_pn;
        self.next_pn += 1;
        pn
    }
    pub fn cwnd(&self) -> usize {
        self.cwnd
    }
    pub fn inflight_len(&self) -> usize {
        self.inflight_packets.len()
    }
    pub fn can_send(&self) -> bool {
        self.inflight_packets.len() < self.cwnd
    }
    pub fn has_pending_acks(&self) -> bool {
        self.pending_mask != 0 || !self.pending_overflow.is_empty()
    }
    pub fn pending_ack_count(&self) -> usize {
        self.pending_mask.count_ones() as usize + self.pending_overflow.len()
    }

    /// Records a sent packet into `inflight_packets` if and only if it carries at least one `Frame::Stream`.
    pub fn on_packet_sent(&mut self, pn: u64, now: Instant, frames: Vec<Frame>) {
        if frames.iter().any(|f| matches!(f, Frame::Stream { .. })) {
            self.inflight_packets.insert(pn, (now, frames));
        }
    }

    fn spill_mask_to_overflow(&mut self, mut mask: u128, old_largest: u64, base_offset: u64) {
        while mask != 0 {
            let bit = mask.trailing_zeros() as u64;
            if let Some(pn) = old_largest.checked_sub(base_offset + bit) {
                self.pending_overflow.insert(pn);
            }
            mask &= mask - 1;
        }
    }

    /// Records receipt of an ack-eliciting packet number and returns `true` if a gap or reordering was detected.
    pub fn on_ack_eliciting_received(&mut self, pn: u64) -> bool {
        let is_ooo_or_gap =
            if self.largest_received_pn == 0 { pn > 1 } else { pn != self.largest_received_pn + 1 };
        if self.received_mask == 0 {
            self.pending_mask = 1;
            self.received_mask = 1;
            self.largest_received_pn = pn;
        } else if pn > self.largest_received_pn {
            let shift = pn - self.largest_received_pn;
            if shift >= 128 {
                self.spill_mask_to_overflow(self.pending_mask, self.largest_received_pn, 0);
                self.pending_mask = 1;
                self.received_mask = 1;
            } else {
                let s = shift as u32;
                self.spill_mask_to_overflow(
                    self.pending_mask >> (128 - s),
                    self.largest_received_pn,
                    128 - shift,
                );
                self.pending_mask = (self.pending_mask << s) | 1;
                self.received_mask = (self.received_mask << s) | 1;
            }
            self.largest_received_pn = pn;
        } else {
            let diff = self.largest_received_pn - pn;
            if diff < 128 {
                let bit = 1u128 << diff;
                self.pending_mask |= bit;
                self.received_mask |= bit;
            } else {
                self.pending_overflow.insert(pn);
            }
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
            },
            Some(srtt) => {
                self.rttvar = (self.rttvar.saturating_mul(3) + srtt.abs_diff(sample)) / 4;
                self.srtt = Some((srtt.saturating_mul(7) + sample) / 8);
            },
        }
    }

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
        rto.clamp(Duration::from_millis(10).min(configured_rto), configured_rto)
    }

    fn drain_ack_pns(&mut self, out: &mut [u64], max_pns: usize, redundant: bool) -> usize {
        let limit = max_pns.min(out.len());
        let mut count = 0usize;
        let mut included_mask = 0u128;
        while count < limit && self.pending_mask != 0 {
            let k = self.pending_mask.trailing_zeros();
            self.pending_mask &= self.pending_mask - 1;
            included_mask |= 1u128 << k;
            out[count] = self.largest_received_pn - k as u64;
            count += 1;
        }
        while count < limit {
            let Some(pn) = self.pending_overflow.pop_last() else {
                break;
            };
            out[count] = pn;
            count += 1;
        }
        if count == 0 {
            return 0;
        }
        out[..count].reverse();
        let pad_limit = limit.min(16);
        if redundant && count < pad_limit && !self.has_pending_acks() {
            let mut extra = self.received_mask & !included_mask;
            while count < pad_limit && extra != 0 {
                let k = extra.trailing_zeros();
                extra &= extra - 1;
                if let Some(pn) = self.largest_received_pn.checked_sub(k as u64) {
                    out[count] = pn;
                    count += 1;
                }
            }
            out[..count].sort_unstable();
        }
        count
    }

    fn take_ack_inner(&mut self, max_pns: usize, redundant: bool) -> Option<Frame> {
        if !self.has_pending_acks() || max_pns == 0 {
            return None;
        }
        let acked_pns = if max_pns <= MAX_ACK_PNS_PER_FRAME {
            let mut buf = [0u64; MAX_ACK_PNS_PER_FRAME];
            let n = self.drain_ack_pns(&mut buf, max_pns, redundant);
            buf[..n].to_vec()
        } else {
            let mut vec = vec![0u64; max_pns.min(self.pending_ack_count().max(16))];
            let n = self.drain_ack_pns(&mut vec, max_pns, redundant);
            vec.truncate(n);
            vec
        };
        Some(Frame::Ack { largest_acked: self.largest_received_pn, acked_pns })
    }

    /// Drains up to `max_pns` packet numbers into a [`Frame::Ack`], or returns `None` if empty.
    pub fn take_ack_frame(&mut self, max_pns: usize) -> Option<Frame> {
        self.take_ack_inner(max_pns, false)
    }

    pub(crate) fn take_ack_frame_with_redundancy(&mut self, max_pns: usize) -> Option<Frame> {
        self.take_ack_inner(max_pns, true)
    }

    pub(crate) fn encode_ack_into(&mut self, buf: &mut BytesMut, max_pns: usize) -> bool {
        let mut pns = [0u64; MAX_ACK_PNS_PER_FRAME];
        let n = self.drain_ack_pns(&mut pns, max_pns.min(MAX_ACK_PNS_PER_FRAME), true);
        if n == 0 {
            return false;
        }
        buf.reserve(11 + n * 8);
        buf.put_u8(FRAME_TYPE_ACK);
        buf.put_u64(self.largest_received_pn);
        buf.put_u16(n as u16);
        for &pn in &pns[..n] {
            buf.put_u64(pn);
        }
        true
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
        self.on_ack_inner(
            cid,
            largest_acked,
            acked_pns,
            RecoveryCtx { now, adaptive: false, is_pto: false },
        )
        .0
    }

    pub(crate) fn on_ack_received_fast(
        &mut self,
        cid: u64,
        largest_acked: u64,
        acked_pns: &[u64],
        now: Instant,
    ) -> (Vec<Packet>, usize) {
        self.on_ack_inner(
            cid,
            largest_acked,
            acked_pns,
            RecoveryCtx { now, adaptive: true, is_pto: false },
        )
    }

    fn retire_acked_pn(&mut self, pn: u64) -> Option<Instant> {
        let (sent_at, _) = self.inflight_packets.remove(&pn)?;
        if let Some(group_id) = self.pn_to_group.remove(&pn)
            && let Some(siblings) = self.group_to_pns.remove(&group_id)
        {
            for sib in siblings {
                if sib != pn {
                    self.pn_to_group.remove(&sib);
                    self.inflight_packets.remove(&sib);
                }
            }
        }
        Some(sent_at)
    }

    fn register_group_pn(&mut self, group_id: u64, pn: u64) {
        self.pn_to_group.insert(pn, group_id);
        self.group_to_pns.entry(group_id).or_default().push(pn);
    }

    pub(crate) fn link_group_pair(&mut self, primary_pn: u64, dup_pn: u64) {
        let gid = self.pn_to_group.get(&primary_pn).copied().unwrap_or(primary_pn);
        if !self.pn_to_group.contains_key(&primary_pn) {
            self.register_group_pn(gid, primary_pn);
        }
        self.register_group_pn(gid, dup_pn);
    }

    pub(crate) fn loss_ewma(&self) -> u32 {
        self.loss_ewma
    }

    pub(crate) fn tail_redundancy(&self) -> usize {
        if self.is_congested() {
            return 0;
        }
        if self.loss_ewma > 550 {
            2
        } else if self.loss_ewma > 250 {
            1
        } else {
            0
        }
    }

    fn on_ack_inner(
        &mut self,
        cid: u64,
        largest_acked: u64,
        acked_pns: &[u64],
        ctx: RecoveryCtx,
    ) -> (Vec<Packet>, usize) {
        let RecoveryCtx { now, adaptive, .. } = ctx;
        if largest_acked > self.largest_acked_pn {
            self.largest_acked_pn = largest_acked;
        }
        let mut newly_acked = 0usize;
        let rtt_sample = self.retire_acked_pn(largest_acked).map(|sent_at| {
            newly_acked += 1;
            (largest_acked, sent_at)
        });
        let mut fallback_sample: Option<(u64, Instant)> = None;
        for &pn in acked_pns {
            if let Some(sent_at) = self.retire_acked_pn(pn) {
                newly_acked += 1;
                if rtt_sample.is_none() && fallback_sample.is_none_or(|(best_pn, _)| pn > best_pn) {
                    fallback_sample = Some((pn, sent_at));
                }
            }
        }
        if let Some((_, sent_at)) = rtt_sample.or(fallback_sample) {
            self.update_rtt(now.saturating_duration_since(sent_at));
        }
        if newly_acked > 0 {
            for _ in 0..newly_acked.min(16) {
                self.loss_ewma = (self.loss_ewma * 31) >> 5;
            }
            if adaptive {
                self.pto_backoff = 0;
            }
            if self.cwnd < self.max_cwnd {
                let growth =
                    if adaptive && !self.is_congested() { newly_acked * 2 } else { newly_acked };
                self.cwnd = (self.cwnd + growth).min(self.max_cwnd);
            }
        }
        let loss_delay = adaptive
            .then(|| {
                self.srtt.map(|srtt| {
                    let max_rtt = srtt.max(self.latest_rtt.unwrap_or(srtt));
                    (max_rtt + max_rtt / 8).max(Duration::from_micros(250))
                })
            })
            .flatten();
        let Some((&first_pn, &(first_sent_at, _))) = self.inflight_packets.first_key_value() else {
            return (Vec::new(), newly_acked);
        };
        let fast_triggered = self
            .fast_loss_threshold
            .is_some_and(|t| first_pn.saturating_add(t) <= self.largest_acked_pn);
        let time_triggered = adaptive
            && first_pn < self.largest_acked_pn
            && loss_delay.is_some_and(|d| now.saturating_duration_since(first_sent_at) >= d);
        if !fast_triggered && !time_triggered {
            return (Vec::new(), newly_acked);
        }
        let lost_pns: Vec<u64> = self
            .inflight_packets
            .iter()
            .filter(|&(pn, (sent_at, _))| {
                self.fast_loss_threshold
                    .is_some_and(|t| pn.saturating_add(t) <= self.largest_acked_pn)
                    || (adaptive
                        && *pn < self.largest_acked_pn
                        && loss_delay.is_some_and(|d| now.saturating_duration_since(*sent_at) >= d))
            })
            .map(|(&pn, _)| pn)
            .collect();
        if lost_pns.is_empty() {
            return (Vec::new(), newly_acked);
        }
        (
            self.retransmit_pns_inner(cid, &lost_pns, RecoveryCtx { now, adaptive, is_pto: false }),
            newly_acked,
        )
    }

    fn is_congested(&self) -> bool {
        match (self.srtt, self.min_rtt) {
            (Some(srtt), Some(min_rtt)) => {
                srtt > min_rtt.saturating_mul(2) + Duration::from_millis(2)
            },
            _ => false,
        }
    }

    pub(crate) fn earliest_inflight_sent_at(&self) -> Option<Instant> {
        self.inflight_packets.first_key_value().map(|(_, (sent_at, _))| *sent_at)
    }

    pub(crate) fn pto_timeout(&self, configured_rto: Duration) -> Duration {
        if let Some(srtt) = self.srtt {
            let base = srtt
                .saturating_add(self.rttvar.saturating_mul(4).max(Duration::from_micros(200)))
                .saturating_add(Duration::from_micros(200));
            let shift = self.pto_backoff.min(if self.is_congested() { 6 } else { 1 });
            let floor = Duration::from_micros(400).min(configured_rto);
            base.saturating_mul(1u32 << shift).clamp(floor, configured_rto)
        } else {
            configured_rto
                .min(Duration::from_millis(3))
                .saturating_mul(1u32 << self.pto_backoff.min(4))
                .min(configured_rto)
        }
    }

    fn collect_expired_pns(&self, now: Instant, timeout: Duration) -> Vec<u64> {
        self.inflight_packets
            .iter()
            .filter(|(_, (sent_at, _))| now.saturating_duration_since(*sent_at) >= timeout)
            .map(|(&pn, _)| pn)
            .collect()
    }

    pub(crate) fn collect_pto_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        pto: Duration,
    ) -> Vec<Packet> {
        let expired = self.collect_expired_pns(now, pto);
        if expired.is_empty() {
            return Vec::new();
        }
        let extra_copies = if self.is_congested() || expired.len() > 8 {
            0
        } else if self.loss_ewma > 600 {
            3
        } else if self.loss_ewma > 400 {
            2
        } else if self.pto_backoff >= 1 || self.loss_ewma > 180 {
            1
        } else {
            0
        };
        self.pto_backoff = self.pto_backoff.saturating_add(1).min(6);
        let mut packets = self.retransmit_pns_inner(
            cid,
            &expired,
            RecoveryCtx { now, adaptive: true, is_pto: true },
        );
        if extra_copies > 0 {
            let base_count = packets.len();
            for idx in 0..base_count {
                let primary_pn = packets[idx].header.pn;
                let frames = packets[idx].frames.clone();
                for _ in 0..extra_copies {
                    let dup_pn = self.alloc_pn();
                    self.inflight_packets.insert(dup_pn, (now, frames.clone()));
                    self.link_group_pair(primary_pn, dup_pn);
                    packets.push(Packet {
                        header: PacketHeader { cid, pn: dup_pn },
                        frames: frames.clone(),
                    });
                }
            }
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
        let expired = self.collect_expired_pns(now, rto);
        if expired.is_empty() {
            Vec::new()
        } else {
            self.retransmit_pns_inner(
                cid,
                &expired,
                RecoveryCtx { now, adaptive: false, is_pto: false },
            )
        }
    }

    fn retransmit_pns_inner(
        &mut self,
        cid: u64,
        lost_pns: &[u64],
        ctx: RecoveryCtx,
    ) -> Vec<Packet> {
        let RecoveryCtx { now, adaptive, is_pto } = ctx;
        let mut packets = Vec::with_capacity(lost_pns.len());
        let mut seen_groups = Vec::new();
        let mut entered_recovery = false;
        for &old_pn in lost_pns {
            let existing_gid = self.pn_to_group.remove(&old_pn);
            if let Some(gid) = existing_gid {
                if let Some(pns) = self.group_to_pns.get_mut(&gid) {
                    pns.retain(|&p| p != old_pn);
                    if pns.is_empty() {
                        self.group_to_pns.remove(&gid);
                    }
                }
                if seen_groups.contains(&gid) {
                    self.inflight_packets.remove(&old_pn);
                    continue;
                }
                seen_groups.push(gid);
            }
            let Some((_, frames)) = self.inflight_packets.remove(&old_pn) else {
                continue;
            };
            entered_recovery |= old_pn > self.recovery_end_pn;
            let stream_frames: Vec<Frame> =
                frames.into_iter().filter(|f| matches!(f, Frame::Stream { .. })).collect();
            if stream_frames.is_empty() {
                continue;
            }
            let new_pn = self.alloc_pn();
            self.inflight_packets.insert(new_pn, (now, stream_frames.clone()));
            if let Some(gid) = existing_gid {
                self.register_group_pn(gid, new_pn);
            }
            packets
                .push(Packet { header: PacketHeader { cid, pn: new_pn }, frames: stream_frames });
        }
        if adaptive && !packets.is_empty() {
            for _ in 0..packets.len().min(16) {
                self.loss_ewma = ((self.loss_ewma * 31) + 1024) >> 5;
            }
        }
        if entered_recovery && !(adaptive && is_pto) {
            self.cwnd = if adaptive && !self.is_congested() {
                (self.cwnd * 15 / 16).max((self.max_cwnd * 3 / 4).max(self.min_cwnd))
            } else {
                (self.cwnd / 2).max(self.min_cwnd)
            };
            self.recovery_end_pn = self.next_pn.saturating_sub(1);
        }
        packets
    }
}

struct StreamState {
    send_offset: u64,
    fin_sent: bool,
    send_queue: VecDeque<Bytes>,
    fin_queued: bool,
    in_ready_queue: bool,
    recv_buf: StreamRecvBuffer,
    app_tx: Option<mpsc::UnboundedSender<Bytes>>,
}

impl StreamState {
    fn new(app_tx: mpsc::UnboundedSender<Bytes>, max_ooo_bytes: usize) -> Self {
        Self {
            send_offset: 0,
            fin_sent: false,
            send_queue: VecDeque::new(),
            fin_queued: false,
            in_ready_queue: false,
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
    OpenStream { stream_id: u64, reply: oneshot::Sender<io::Result<Stream>> },
    MigrateSocket { new_socket: Arc<UdpSocket>, reply: oneshot::Sender<io::Result<()>> },
    Flush { reply: oneshot::Sender<io::Result<()>> },
    Close { error_code: u16, reason: Bytes, reply: oneshot::Sender<io::Result<()>> },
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

    async fn request<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<io::Result<T>>) -> ConnCmd,
    ) -> io::Result<T> {
        let (tx, rx) = oneshot::channel();
        self.inner.cmd_tx.send(build(tx)).await.map_err(|_| broken_pipe("connection closed"))?;
        rx.await.map_err(|_| broken_pipe("connection actor stopped"))?
    }

    /// Opens a new bidirectional stream with the given `stream_id`.
    pub async fn open_stream(&self, stream_id: u64) -> io::Result<Stream> {
        self.request(|reply| ConnCmd::OpenStream { stream_id, reply }).await
    }

    /// Accepts the next incoming peer-initiated stream, or returns `None` when the connection closes.
    pub async fn accept_stream(&self) -> Option<Stream> {
        self.inner.accept_stream_rx.lock().await.recv().await
    }

    /// Switches the client's local UDP socket to `new_socket` while keeping the same `CID`.
    pub async fn migrate_socket(&self, new_socket: UdpSocket) -> io::Result<()> {
        self.request(|reply| ConnCmd::MigrateSocket { new_socket: Arc::new(new_socket), reply })
            .await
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
        self.request(|reply| ConnCmd::Flush { reply }).await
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
        let _ =
            self.request(|reply| ConnCmd::Close { error_code, reason: reason.into(), reply }).await;
        Ok(())
    }
}

pub(crate) struct SpawnConfig {
    pub(crate) cid: u64,
    pub(crate) socket: Arc<UdpSocket>,
    pub(crate) peer_addr: SocketAddr,
    pub(crate) pkt_rx: mpsc::Receiver<PktBatch>,
    pub(crate) pkt_tx_self: mpsc::Sender<PktBatch>,
    pub(crate) config: EndpointConfig,
    pub(crate) is_server: bool,
    pub(crate) is_connected: bool,
}

pub(crate) fn spawn_connection(
    SpawnConfig {
        cid,
        socket,
        peer_addr,
        pkt_rx,
        pkt_tx_self,
        config,
        is_server,
        is_connected,
    }: SpawnConfig,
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
        effective_chunk_size: config.max_chunk_size.max(1),
        pmtu_acked_packets: 0,
        pmtu_stage: 0,
        pmtu_probe: None,
        pmtu_attempts: 0,
        pmtu_done: config.max_chunk_size >= PMTU_MAX_CANDIDATE,
        ready_send_streams: VecDeque::new(),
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
    pkt_rx: mpsc::Receiver<PktBatch>,
    pkt_tx_self: mpsc::Sender<PktBatch>,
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
    effective_chunk_size: usize,
    pmtu_acked_packets: u64,
    pmtu_stage: usize,
    pmtu_probe: Option<(u64, usize)>,
    pmtu_attempts: u8,
    pmtu_done: bool,
    ready_send_streams: VecDeque<u64>,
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
            if !self.ready_send_streams.is_empty() && self.reliability.can_send() {
                self.drain_ready_streams(Instant::now(), 16).await;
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
            let next_deadline = pto_deadline.into_iter().chain(idle_deadline).min();
            if let Some(deadline) = next_deadline {
                let should_reset = armed_loss_deadline.is_none_or(|armed| {
                    armed.saturating_duration_since(deadline) > Duration::from_micros(100)
                });
                if should_reset {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    loss_timer.as_mut().reset(time::Instant::now() + rem);
                    armed_loss_deadline = Some(deadline);
                }
            } else {
                armed_loss_deadline = None;
            }
            let loss_timer_armed = armed_loss_deadline.is_some();

            tokio::select! {
                biased;

                maybe_batch = self.pkt_rx.recv() => {
                    let Some(batch) = maybe_batch else { break; };
                    let mut eof_streams = Vec::new();
                    let mut saw_ooo = false;
                    let mut peer_closed = false;
                    let now = Instant::now();
                    let mut pending = Some(batch);
                    let mut handled = 0usize;
                    while handled < 128 {
                        let Some(batch) = pending.take().or_else(|| self.pkt_rx.try_recv().ok()) else { break; };
                        for (addr, datagram) in batch {
                            let (ooo, closed) = self.handle_incoming_datagram(addr, datagram, &mut eof_streams, now).await;
                            saw_ooo |= ooo;
                            peer_closed |= closed;
                            handled += 1;
                            if peer_closed { break; }
                        }
                        if peer_closed { break; }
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
                    for sid in eof_streams { self.retire_if_done(sid); }
                    self.sync_reliability_metrics();
                    self.maybe_notify_flush_waiters();
                    if peer_closed {
                        self.terminate_actor();
                        break;
                    }
                }

                _ = tokio::task::yield_now(), if !self.ready_send_streams.is_empty() && self.reliability.can_send() => {}

                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else { break; };
                    if self.handle_cmd(cmd).await { break; }
                }

                Some(write_cmd) = self.write_rx.recv(), if self.reliability.can_send() && self.ready_send_streams.is_empty() => {
                    self.enqueue_write_cmd(write_cmd);
                    while let Ok(cmd) = self.write_rx.try_recv() {
                        self.enqueue_write_cmd(cmd);
                    }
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
                        let retransmissions = self.reliability.collect_pto_retransmissions(self.cid, now, pto);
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
                if self.streams.contains_key(&stream_id) || self.closed_streams.contains(&stream_id)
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
                let stream = self.add_stream(stream_id);
                let _ = reply.send(Ok(stream));
                false
            },
            ConnCmd::MigrateSocket { new_socket, reply } => {
                let connected = new_socket.connect(self.peer_addr).await.is_ok();
                self.is_connected = connected;
                self.socket = new_socket.clone();
                if let Some(prev) = self.migrated_reader.take() {
                    prev.abort();
                }
                let (cid, peer_addr, pkt_tx) = (self.cid, self.peer_addr, self.pkt_tx_self.clone());
                self.migrated_reader = Some(tokio::spawn(async move {
                    let mut slab = BytesMut::with_capacity(64 * 1024);
                    let peer_opt = connected.then_some(peer_addr);
                    loop {
                        if slab.capacity() < MAX_DATAGRAM_SIZE {
                            slab = BytesMut::with_capacity(64 * 1024);
                        }
                        let Ok(mut src_addr) =
                            recv_datagram_into_slab(&new_socket, &mut slab, peer_opt).await
                        else {
                            break;
                        };
                        let mut batch = Vec::new();
                        for i in 0..64 {
                            let datagram = slab.split().freeze();
                            if datagram.len() >= PACKET_HEADER_LEN
                                && u64::from_be_bytes(
                                    datagram[0..8].try_into().expect("8-byte header"),
                                ) == cid
                            {
                                batch.push((src_addr, datagram));
                            }
                            if i == 63 {
                                break;
                            }
                            if slab.capacity() < MAX_DATAGRAM_SIZE {
                                slab = BytesMut::with_capacity(64 * 1024);
                            }
                            match try_recv_datagram_into_slab(&new_socket, &mut slab, peer_opt) {
                                Ok(addr) => src_addr = addr,
                                Err(_) => break,
                            }
                        }
                        if !batch.is_empty() && pkt_tx.send(batch).await.is_err() {
                            break;
                        }
                    }
                }));
                self.reset_pmtu();
                let _ = reply.send(Ok(()));
                false
            },
            ConnCmd::Flush { reply } => {
                if self.is_flushed() {
                    let _ = reply.send(Ok(()));
                } else {
                    self.flush_waiters.push(reply);
                }
                false
            },
            ConnCmd::Close { error_code, reason, reply } => {
                let now = Instant::now();
                self.emit_packet(vec![Frame::ConnectionClose { error_code, reason }], now).await;
                self.terminate_actor();
                let _ = reply.send(Ok(()));
                true
            },
        }
    }

    fn add_stream(&mut self, stream_id: u64) -> Stream {
        let (app_tx, app_rx) = mpsc::unbounded_channel();
        self.streams.insert(stream_id, StreamState::new(app_tx, self.config.max_stream_ooo_bytes));
        Stream::new(stream_id, app_rx, self.write_tx.clone())
    }

    fn maybe_record_migration(&mut self, src_addr: SocketAddr) {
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
    }

    async fn process_ack(&mut self, largest_acked: u64, acked_pns: &[u64], now: Instant) {
        let probe_acked = self.pmtu_probe.is_some_and(|(probe_pn, _)| {
            largest_acked == probe_pn || acked_pns.contains(&probe_pn)
        });
        let (fast_retransmits, newly_acked) =
            self.reliability.on_ack_received_fast(self.cid, largest_acked, acked_pns, now);
        self.pmtu_acked_packets = self.pmtu_acked_packets.saturating_add(newly_acked as u64);
        if probe_acked && let Some((_, target)) = self.pmtu_probe.take() {
            self.effective_chunk_size = target;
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

    async fn decode_and_handle_ack(
        &mut self,
        buf: &mut Bytes,
        largest_acked: u64,
        count: usize,
        now: Instant,
    ) {
        let mut stack_pns = [0u64; MAX_ACK_PNS_PER_FRAME];
        let mut heap_pns = Vec::new();
        let acked_pns: &[u64] = if count <= MAX_ACK_PNS_PER_FRAME {
            for slot in &mut stack_pns[..count] {
                *slot = buf.get_u64();
            }
            &stack_pns[..count]
        } else {
            heap_pns.reserve_exact(count);
            for _ in 0..count {
                heap_pns.push(buf.get_u64());
            }
            &heap_pns
        };
        self.process_ack(largest_acked, acked_pns, now).await;
    }

    async fn handle_incoming_datagram(
        &mut self,
        src_addr: SocketAddr,
        mut buf: Bytes,
        eof_streams: &mut Vec<u64>,
        now: Instant,
    ) -> (bool, bool) {
        if Packet::validate_bytes(&buf).is_err() {
            return (false, false);
        }
        self.last_activity = now;
        self.metrics.packets_received.fetch_add(1, Ordering::Relaxed);
        self.metrics.bytes_received.fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.maybe_record_migration(src_addr);

        let _cid = buf.get_u64();
        let pn = buf.get_u64();
        let (mut is_ack_eliciting, mut peer_closed, mut data_dropped) = (false, false, false);
        while buf.has_remaining() {
            match buf.get_u8() {
                FRAME_TYPE_STREAM => {
                    is_ack_eliciting = true;
                    let stream_id = buf.get_u64();
                    let offset = buf.get_u64();
                    let len = buf.get_u16() as usize;
                    let (eof, dropped) =
                        self.handle_stream_frame(stream_id, offset, buf.split_to(len));
                    if eof {
                        eof_streams.push(stream_id);
                    }
                    data_dropped |= dropped;
                },
                FRAME_TYPE_ACK => {
                    let largest_acked = buf.get_u64();
                    let count = buf.get_u16() as usize;
                    self.decode_and_handle_ack(&mut buf, largest_acked, count, now).await;
                },
                FRAME_TYPE_CONNECTION_CLOSE => {
                    buf.advance(2);
                    let len = buf.get_u16() as usize;
                    buf.advance(len);
                    peer_closed = true;
                },
                _ => break,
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
        let state = if let Some(state) = self.streams.get_mut(&stream_id) {
            state
        } else {
            if self.closed_streams.contains(&stream_id)
                || self.streams.len() >= self.config.max_concurrent_streams
            {
                return (false, false);
            }
            let stream = self.add_stream(stream_id);
            let _ = self.accept_stream_tx.send(stream);
            let Some(state) = self.streams.get_mut(&stream_id) else {
                return (false, false);
            };
            state
        };
        if state.recv_buf.try_deliver_in_order(offset, data.len()) {
            if let Some(tx) = state.app_tx.as_ref()
                && tx.send(data).is_err()
            {
                state.app_tx = None;
            }
            return (state.recv_buf.is_eof(), false);
        }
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
        let done = self.streams.get_mut(&stream_id).is_some_and(|state| {
            state.app_tx = None;
            state.fin_sent && state.recv_buf.is_eof()
        });
        if done {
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
        let target =
            PMTU_PROBE_CANDIDATES[self.pmtu_stage].min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 19);
        Some(target)
    }

    fn reset_pmtu(&mut self) {
        self.effective_chunk_size = self.config.max_chunk_size.max(1);
        self.pmtu_stage = 0;
        self.pmtu_probe = None;
        self.pmtu_attempts = 0;
        self.pmtu_done = self.config.max_chunk_size >= PMTU_MAX_CANDIDATE;
    }

    fn enqueue_write_cmd(&mut self, cmd: StreamWriteCmd) {
        let (stream_id, data, finish) = match cmd {
            StreamWriteCmd::Data { stream_id, data } if !data.is_empty() => {
                (stream_id, Some(data), false)
            },
            StreamWriteCmd::Finish { stream_id } => (stream_id, None, true),
            StreamWriteCmd::Data { .. } => return,
        };
        let Some(state) = self.streams.get_mut(&stream_id) else {
            return;
        };
        if state.fin_sent || state.fin_queued {
            return;
        }
        if let Some(chunk) = data {
            state.send_queue.push_back(chunk);
        }
        if finish {
            state.fin_queued = true;
        }
        if !state.in_ready_queue {
            state.in_ready_queue = true;
            self.ready_send_streams.push_back(stream_id);
        }
    }

    fn pop_stream_chunk(queue: &mut VecDeque<Bytes>, limit: usize) -> Bytes {
        let mut front = queue.pop_front().expect("send_queue non-empty");
        if front.len() > limit {
            let rest = front.split_off(limit);
            queue.push_front(rest);
            return front;
        }
        if front.len() == limit || queue.is_empty() {
            return front;
        }
        let mut merged = BytesMut::with_capacity(limit);
        merged.extend_from_slice(&front);
        while merged.len() < limit {
            let Some(next) = queue.pop_front() else {
                break;
            };
            let need = limit - merged.len();
            if next.len() > need {
                merged.extend_from_slice(&next[..need]);
                queue.push_front(next.slice(need..));
                break;
            }
            merged.extend_from_slice(&next);
        }
        merged.freeze()
    }

    async fn drain_ready_streams(&mut self, now: Instant, budget: usize) {
        for _ in 0..budget {
            if !self.reliability.can_send() {
                break;
            }
            let Some(stream_id) = self.ready_send_streams.pop_front() else {
                break;
            };
            self.send_one_from_stream(stream_id, now).await;
        }
    }

    async fn send_one_from_stream(&mut self, stream_id: u64, now: Instant) {
        let probe_target = self.next_pmtu_target();
        let (frame, armed_probe) = {
            let Some(state) = self.streams.get_mut(&stream_id) else {
                return;
            };
            if !state.send_queue.is_empty() && !state.fin_sent {
                let limit = probe_target.unwrap_or(self.effective_chunk_size).max(1);
                let data = Self::pop_stream_chunk(&mut state.send_queue, limit);
                let armed_probe = probe_target.filter(|&t| data.len() == t);
                let offset = state.send_offset;
                state.send_offset += data.len() as u64;
                let more = !state.send_queue.is_empty() || state.fin_queued;
                state.in_ready_queue = more;
                if more {
                    self.ready_send_streams.push_back(stream_id);
                }
                (Frame::Stream { stream_id, offset, data }, armed_probe)
            } else if state.fin_queued && !state.fin_sent {
                state.fin_sent = true;
                state.in_ready_queue = false;
                (Frame::Stream { stream_id, offset: state.send_offset, data: Bytes::new() }, None)
            } else {
                state.in_ready_queue = false;
                return;
            }
        };
        self.send_stream_frame_packet(frame, armed_probe, now).await;
    }

    async fn send_stream_frame_packet(
        &mut self,
        frame: Frame,
        probe_target: Option<usize>,
        now: Instant,
    ) {
        let is_fin = matches!(&frame, Frame::Stream { data, .. } if data.is_empty());
        let is_tail =
            is_fin || (self.ready_send_streams.is_empty() && self.reliability.inflight_len() <= 4);
        let tail_copies =
            if is_tail && probe_target.is_none() { self.reliability.tail_redundancy() } else { 0 };
        let tail_frame = (tail_copies > 0).then(|| frame.clone());
        let data_len = match &frame {
            Frame::Stream { data, .. } => data.len(),
            _ => 0,
        };
        let max_udp_payload = (PACKET_HEADER_LEN + 19 + self.effective_chunk_size.max(data_len))
            .min(MAX_DATAGRAM_SIZE);
        let avail = max_udp_payload.saturating_sub(PACKET_HEADER_LEN + frame.encoded_len());
        let pn = if self.config.outbound_filter.is_none()
            && let Frame::Stream { stream_id, offset, data } = frame
        {
            if data.len() > u16::MAX as usize {
                return;
            }
            let pn = self.reliability.alloc_pn();
            self.send_buf.clear();
            self.send_buf.reserve(PACKET_HEADER_LEN + 19 + data.len());
            self.send_buf.put_u64(self.cid);
            self.send_buf.put_u64(pn);
            self.send_buf.put_u8(FRAME_TYPE_STREAM);
            self.send_buf.put_u64(stream_id);
            self.send_buf.put_u64(offset);
            self.send_buf.put_u16(data.len() as u16);
            self.send_buf.put_slice(&data);
            if avail >= 19 {
                let max_pns = ((avail - 11) / 8).min(MAX_ACK_PNS_PER_FRAME);
                self.reliability.encode_ack_into(&mut self.send_buf, max_pns);
            }
            self.send_buf_wire(now).await;
            self.reliability
                .inflight_packets
                .insert(pn, (now, vec![Frame::Stream { stream_id, offset, data }]));
            pn
        } else {
            let mut frames = Vec::with_capacity(2);
            frames.push(frame);
            if avail >= 19 {
                let max_pns = ((avail - 11) / 8).min(MAX_ACK_PNS_PER_FRAME);
                if let Some(ack_frame) = self.reliability.take_ack_frame_with_redundancy(max_pns) {
                    frames.push(ack_frame);
                }
            }
            self.emit_packet(frames, now).await
        };
        if let Some(dup_frame) = tail_frame {
            for _ in 0..tail_copies {
                let dup_pn = self.emit_packet(vec![dup_frame.clone()], now).await;
                self.reliability.link_group_pair(pn, dup_pn);
            }
        }
        if let Some(target) = probe_target {
            self.pmtu_probe = Some((pn, target));
            self.pmtu_attempts = self.pmtu_attempts.saturating_add(1);
        }
    }

    async fn send_retransmission(&mut self, retransmit: Packet, now: Instant) {
        let base = self.effective_chunk_size.max(1);
        let oversized = retransmit
            .frames
            .iter()
            .any(|f| matches!(f, Frame::Stream { data, .. } if data.len() > base));
        if !oversized {
            self.metrics.packets_retransmitted.fetch_add(1, Ordering::Relaxed);
            self.send_raw_packet(&retransmit, now).await;
            return;
        }
        let retransmit_pn = retransmit.header.pn;
        self.reliability.inflight_packets.remove(&retransmit_pn);
        self.pmtu_probe = None;
        let max_attempts =
            if self.reliability.loss_ewma() >= 180 && !self.reliability.is_congested() {
                32
            } else {
                PMTU_MAX_PROBE_ATTEMPTS
            };
        if self.pmtu_attempts >= max_attempts {
            self.pmtu_done = true;
        }
        let split_size = self.config.max_chunk_size.max(1);
        for frame in retransmit.frames {
            match frame {
                Frame::Stream { stream_id, offset, data } if data.len() > base => {
                    let mut start = 0;
                    while start < data.len() {
                        let end = (start + split_size).min(data.len());
                        let frame = Frame::Stream {
                            stream_id,
                            offset: offset + start as u64,
                            data: data.slice(start..end),
                        };
                        self.emit_retransmit(vec![frame], now).await;
                        start = end;
                    }
                },
                other => self.emit_retransmit(vec![other], now).await,
            }
        }
    }

    async fn emit_retransmit(&mut self, frames: Vec<Frame>, now: Instant) {
        self.metrics.packets_retransmitted.fetch_add(1, Ordering::Relaxed);
        self.emit_packet(frames, now).await;
    }

    async fn emit_packet(&mut self, frames: Vec<Frame>, now: Instant) -> u64 {
        let pn = self.reliability.alloc_pn();
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        self.send_raw_packet(&pkt, now).await;
        self.reliability.on_packet_sent(pn, now, pkt.frames);
        pn
    }

    async fn flush_pending_acks(&mut self, now: Instant) {
        if self.config.outbound_filter.is_none() {
            while self.reliability.has_pending_acks() {
                let pn = self.reliability.alloc_pn();
                self.send_buf.clear();
                self.send_buf.put_u64(self.cid);
                self.send_buf.put_u64(pn);
                if !self.reliability.encode_ack_into(&mut self.send_buf, MAX_ACK_PNS_PER_FRAME) {
                    break;
                }
                self.send_buf_wire(now).await;
            }
            return;
        }
        while let Some(ack_frame) =
            self.reliability.take_ack_frame_with_redundancy(MAX_ACK_PNS_PER_FRAME)
        {
            self.emit_packet(vec![ack_frame], now).await;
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
        self.send_buf_wire(now).await;
    }

    async fn send_buf_wire(&mut self, now: Instant) {
        let sent = if self.is_connected {
            match self.socket.try_send(&self.send_buf) {
                Ok(_) => true,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.socket.send(&self.send_buf).await.is_ok()
                },
                Err(_) => false,
            }
        } else {
            match self.socket.try_send_to(&self.send_buf, self.peer_addr) {
                Ok(_) => true,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.socket.send_to(&self.send_buf, self.peer_addr).await.is_ok()
                },
                Err(_) => false,
            }
        };
        if sent {
            self.last_activity = now;
            self.metrics.packets_sent.fetch_add(1, Ordering::Relaxed);
            self.metrics.bytes_sent.fetch_add(self.send_buf.len() as u64, Ordering::Relaxed);
        }
    }

    fn sync_reliability_metrics(&self) {
        self.metrics.cwnd.store(self.reliability.cwnd(), Ordering::Relaxed);
        if let Some(srtt) = self.reliability.srtt() {
            self.metrics.srtt_us.store(srtt.as_micros() as u64, Ordering::Relaxed);
        }
    }

    fn is_flushed(&self) -> bool {
        self.reliability.inflight_len() == 0
            && self.write_rx.is_empty()
            && self.ready_send_streams.is_empty()
    }

    fn terminate_actor(&mut self) {
        self.metrics.closed.store(true, Ordering::Release);
        for waiter in self.flush_waiters.drain(..) {
            let _ = waiter
                .send(Err(io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")));
        }
        for state in self.streams.values_mut() {
            state.app_tx = None;
        }
    }

    fn maybe_notify_flush_waiters(&mut self) {
        if self.is_flushed() {
            for waiter in self.flush_waiters.drain(..) {
                let _ = waiter.send(Ok(()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn reliability_pn_monotonic_and_ack_not_tracked() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let t0 = Instant::now();

        let pn1 = rel.alloc_pn();
        let pn2 = rel.alloc_pn();
        let pn3 = rel.alloc_pn();
        assert_eq!((pn1, pn2, pn3), (1, 2, 3));

        // ACK-only packet must not enter inflight_packets
        rel.on_packet_sent(pn1, t0, vec![Frame::Ack { largest_acked: 0, acked_pns: vec![] }]);
        assert_eq!(rel.inflight_len(), 0);

        // Packet with Stream + Ack enters inflight_packets
        rel.on_packet_sent(
            pn2,
            t0,
            vec![
                Frame::Ack { largest_acked: 1, acked_pns: vec![1] },
                Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"payload") },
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
                Frame::Ack { largest_acked: 5, acked_pns: vec![5] },
                Frame::Stream {
                    stream_id: 7,
                    offset: 12,
                    data: Bytes::from_static(b"retransmit me"),
                },
            ],
        );

        // Before RTO: no retransmissions
        assert!(
            rel.collect_rto_retransmissions(99, t0 + Duration::from_millis(299), rto).is_empty()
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
        assert_eq!(f1, Frame::Ack { largest_acked: 5, acked_pns: vec![3, 5] });
        let f2 = rel.take_ack_frame(10).unwrap();
        assert_eq!(f2, Frame::Ack { largest_acked: 5, acked_pns: vec![1, 2] });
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
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"a") }],
        );
        let pn2 = rel.alloc_pn();
        rel.on_packet_sent(
            pn2,
            t0 + Duration::from_millis(2),
            vec![Frame::Stream { stream_id: 1, offset: 1, data: Bytes::from_static(b"b") }],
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

    struct ActorHarness {
        actor: ConnectionActor,
        peer: UdpSocket,
        cmd_tx: mpsc::Sender<ConnCmd>,
        accept_rx: mpsc::UnboundedReceiver<Stream>,
    }

    async fn make_actor(config: EndpointConfig) -> ActorHarness {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer.local_addr().unwrap();
        let (pkt_tx, pkt_rx) = mpsc::channel(16);
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let (write_tx, write_rx) = mpsc::channel(16);
        let (accept_tx, accept_rx) = mpsc::unbounded_channel();
        let (peer_addr_tx, _peer_addr_rx) = watch::channel(peer_addr);
        let metrics = Arc::new(ConnectionMetrics::default());
        let actor = ConnectionActor {
            cid: 7,
            socket,
            peer_addr,
            peer_addr_tx,
            pkt_rx,
            pkt_tx_self: pkt_tx.clone(),
            cmd_rx,
            write_tx,
            write_rx,
            accept_stream_tx: accept_tx,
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
            metrics,
            last_activity: Instant::now(),
            effective_chunk_size: config.max_chunk_size.max(1),
            pmtu_acked_packets: 0,
            pmtu_stage: 0,
            pmtu_probe: None,
            pmtu_attempts: 0,
            pmtu_done: config.max_chunk_size >= PMTU_MAX_CANDIDATE,
            ready_send_streams: VecDeque::new(),
            config,
            is_server: true,
            is_connected: false,
        };
        ActorHarness { actor, peer, cmd_tx, accept_rx }
    }

    fn encode_pkt(pkt: &Packet) -> Bytes {
        let mut buf = BytesMut::new();
        pkt.encode(&mut buf).unwrap();
        buf.freeze()
    }

    async fn recv_packet(sock: &UdpSocket) -> Packet {
        let mut buf = [0u8; MAX_DATAGRAM_SIZE];
        let (n, _) = tokio::time::timeout(Duration::from_secs(1), sock.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        Packet::decode(&buf[..n]).unwrap()
    }

    #[test]
    fn reliability_redundant_ack_pto_and_timeout_branches() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        assert_eq!(rel.cwnd(), 16);
        assert!(rel.can_send());
        assert_eq!(rel.inflight_len(), 0);
        assert_eq!(rel.srtt(), None);
        assert_eq!(rel.earliest_inflight_sent_at(), None);
        assert_eq!(rel.pto_timeout(Duration::from_millis(300)), Duration::from_millis(3));
        assert_eq!(rel.take_ack_frame_with_redundancy(16), None);
        assert_eq!(rel.take_ack_frame(0), None);

        for pn in 1..=6 {
            rel.on_ack_eliciting_received(pn);
        }
        assert!(rel.take_ack_frame(2).is_some());
        assert_eq!(
            rel.take_ack_frame_with_redundancy(16),
            Some(Frame::Ack { largest_acked: 6, acked_pns: vec![1, 2, 3, 4, 5, 6] })
        );
        assert_eq!(rel.take_ack_frame_with_redundancy(16), None);

        rel.srtt = Some(Duration::from_millis(100));
        rel.min_rtt = Some(Duration::from_millis(10));
        rel.latest_rtt = Some(Duration::from_millis(120));
        rel.rttvar = Duration::from_millis(10);
        assert!(rel.is_congested());
        rel.pto_backoff = 2;
        assert!(rel.pto_timeout(Duration::from_millis(300)) <= Duration::from_millis(300));
        assert_eq!(rel.effective_rto(Duration::from_millis(300)), Duration::from_millis(145));
        rel.srtt = None;
        rel.pto_backoff = 1;
        assert_eq!(rel.pto_timeout(Duration::from_millis(300)), Duration::from_millis(6));
    }

    #[test]
    fn reliability_pto_duplicate_tail_and_adaptive_cwnd_paths() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let t0 = Instant::now();
        let pto = Duration::from_millis(50);
        assert!(rel.collect_pto_retransmissions(1, t0, pto).is_empty());
        assert!(rel.collect_rto_retransmissions(1, t0, pto).is_empty());

        let pn1 = rel.alloc_pn();
        rel.on_packet_sent(
            pn1,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"x") }],
        );
        rel.inflight_packets
            .insert(999, (t0, vec![Frame::Ack { largest_acked: 0, acked_pns: vec![] }]));
        let retx = rel.collect_pto_retransmissions(2, t0 + pto, pto);
        assert_eq!(retx.len(), 1);
        assert_eq!(retx[0].header.pn, 2);
        assert_eq!(rel.pto_backoff, 1);
        assert!(!rel.inflight_packets.contains_key(&999));

        let retx2 = rel.collect_pto_retransmissions(2, t0 + pto * 2, pto);
        assert_eq!(retx2.len(), 2);
        assert_eq!(rel.pto_backoff, 2);

        rel.srtt = Some(Duration::from_millis(100));
        rel.min_rtt = Some(Duration::from_millis(10));
        let cwnd_before = rel.cwnd();
        let expired_pn = *rel.inflight_packets.keys().next().unwrap();
        let retx3 = rel.retransmit_pns_inner(
            3,
            &[expired_pn, 12345],
            RecoveryCtx { now: t0 + pto * 3, adaptive: true, is_pto: true },
        );
        assert_eq!(retx3.len(), 1);
        assert_eq!(rel.cwnd(), cwnd_before);

        rel.srtt = Some(Duration::from_millis(10));
        rel.min_rtt = Some(Duration::from_millis(10));
        rel.recovery_end_pn = 0;
        rel.max_cwnd = 16;
        rel.cwnd = 16;
        let pn = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"y") }],
        );
        let retx4 = rel.retransmit_pns_inner(
            4,
            &[pn],
            RecoveryCtx { now: t0, adaptive: true, is_pto: false },
        );
        assert_eq!(retx4.len(), 1);
        assert_eq!(rel.cwnd(), 15);

        // ACKing any single PN in a duplicate group retires all siblings and avoids amplification.
        let mut grp = ReliabilityState::new(16, 4, 32, None);
        let p1 = grp.alloc_pn();
        grp.on_packet_sent(
            p1,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"g") }],
        );
        let first = grp.collect_pto_retransmissions(9, t0 + pto, pto);
        assert_eq!(first.len(), 1);
        let dup_retx = grp.collect_pto_retransmissions(9, t0 + pto * 2, pto);
        assert_eq!(dup_retx.len(), 2);
        assert_eq!(grp.inflight_len(), 2);
        let (retx_after, newly) = grp.on_ack_received_fast(
            9,
            dup_retx[1].header.pn,
            &[],
            t0 + pto * 2 + Duration::from_millis(1),
        );
        assert!(retx_after.is_empty());
        assert_eq!(newly, 1);
        assert_eq!(grp.inflight_len(), 0);
        assert!(grp.pn_to_group.is_empty());
        assert!(grp.group_to_pns.is_empty());
    }

    #[test]
    fn reliability_adaptive_ack_growth_and_time_threshold_loss() {
        let mut rel = ReliabilityState::new(8, 4, 32, None);
        let t0 = Instant::now();
        let p0 = rel.alloc_pn();
        rel.on_packet_sent(
            p0,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"a") }],
        );
        let (retx, newly) = rel.on_ack_received_fast(1, p0, &[], t0 + Duration::from_millis(20));
        assert!(retx.is_empty());
        assert_eq!(newly, 1);
        assert_eq!(rel.cwnd(), 10);

        let p1 = rel.alloc_pn();
        rel.on_packet_sent(
            p1,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"b") }],
        );
        let p2 = rel.alloc_pn();
        rel.on_packet_sent(
            p2,
            t0 + Duration::from_millis(100),
            vec![Frame::Stream { stream_id: 1, offset: 1, data: Bytes::from_static(b"c") }],
        );
        let (retx, newly) = rel.on_ack_received_fast(2, p2, &[], t0 + Duration::from_millis(120));
        assert_eq!(newly, 1);
        assert_eq!(retx.len(), 1);
        let (retx, newly) = rel.on_ack_received_fast(2, 999, &[], t0 + Duration::from_millis(121));
        assert!(retx.is_empty());
        assert_eq!(newly, 0);
    }

    #[tokio::test]
    async fn actor_commands_streams_flush_and_close() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let (tx, rx) = oneshot::channel();
        assert!(!h.actor.handle_cmd(ConnCmd::OpenStream { stream_id: 1, reply: tx }).await);
        let _stream = rx.await.unwrap().unwrap();
        let (tx, rx) = oneshot::channel();
        h.actor.handle_cmd(ConnCmd::OpenStream { stream_id: 1, reply: tx }).await;
        assert_eq!(rx.await.unwrap().unwrap_err().kind(), io::ErrorKind::AlreadyExists);

        h.actor.config.max_concurrent_streams = 1;
        let (tx, rx) = oneshot::channel();
        h.actor.handle_cmd(ConnCmd::OpenStream { stream_id: 2, reply: tx }).await;
        assert!(rx.await.unwrap().is_err());
        h.actor.config.max_concurrent_streams = 1024;

        let (tx, rx) = oneshot::channel();
        h.actor.handle_cmd(ConnCmd::Flush { reply: tx }).await;
        rx.await.unwrap().unwrap();

        let pn = h.actor.reliability.alloc_pn();
        h.actor.reliability.on_packet_sent(
            pn,
            Instant::now(),
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"z") }],
        );
        let (tx, rx) = oneshot::channel();
        h.actor.handle_cmd(ConnCmd::Flush { reply: tx }).await;
        assert!(!h.actor.flush_waiters.is_empty());
        h.actor.reliability.inflight_packets.clear();
        h.actor.maybe_notify_flush_waiters();
        rx.await.unwrap().unwrap();

        let pn2 = h.actor.reliability.alloc_pn();
        h.actor.reliability.on_packet_sent(
            pn2,
            Instant::now(),
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"y") }],
        );
        let (tx, rx) = oneshot::channel();
        h.actor.handle_cmd(ConnCmd::Flush { reply: tx }).await;
        h.actor.terminate_actor();
        assert_eq!(rx.await.unwrap().unwrap_err().kind(), io::ErrorKind::ConnectionAborted);

        let (tx, rx) = oneshot::channel();
        let closed = h
            .actor
            .handle_cmd(ConnCmd::Close {
                error_code: 3,
                reason: Bytes::from_static(b"bye"),
                reply: tx,
            })
            .await;
        assert!(closed);
        rx.await.unwrap().unwrap();
        assert!(h.actor.metrics.closed.load(Ordering::Acquire));
        let pkt = recv_packet(&h.peer).await;
        assert!(matches!(pkt.frames.as_slice(), [Frame::ConnectionClose { error_code: 3, .. }]));
    }

    #[tokio::test]
    async fn actor_migrate_socket_readers_forward_packets() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let new_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let new_addr = new_socket.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        h.actor
            .handle_cmd(ConnCmd::MigrateSocket { new_socket: Arc::new(new_socket), reply: tx })
            .await;
        rx.await.unwrap().unwrap();
        assert!(h.actor.migrated_reader.is_some());

        let mut buf = BytesMut::new();
        Packet { header: PacketHeader { cid: h.actor.cid, pn: 1 }, frames: vec![] }
            .encode(&mut buf)
            .unwrap();
        h.peer.send_to(&buf, new_addr).await.unwrap();
        let (addr, pkt) = tokio::time::timeout(Duration::from_secs(1), async {
            let batch = h.actor.pkt_rx.recv().await.unwrap();
            let (addr, dg) = batch.into_iter().next().unwrap();
            (addr, Packet::decode_bytes(dg).unwrap())
        })
        .await
        .unwrap();
        assert_eq!(pkt.header.cid, h.actor.cid);
        assert_eq!(addr, h.actor.peer_addr);

        let mut bad = BytesMut::new();
        Packet { header: PacketHeader { cid: h.actor.cid + 1, pn: 2 }, frames: vec![] }
            .encode(&mut bad)
            .unwrap();
        h.peer.send_to(&bad, new_addr).await.unwrap();
        let mut good2 = BytesMut::new();
        Packet { header: PacketHeader { cid: h.actor.cid, pn: 3 }, frames: vec![] }
            .encode(&mut good2)
            .unwrap();
        h.peer.send_to(&good2, new_addr).await.unwrap();
        let (_, pkt2) = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let batch = h.actor.pkt_rx.recv().await.unwrap();
                if let Some((addr, dg)) = batch.into_iter().next() {
                    return (addr, Packet::decode_bytes(dg).unwrap());
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(pkt2.header.pn, 3);

        // Force a failed connect so the reader takes the recv_buf_from branch.
        h.actor.peer_addr = "[::1]:9".parse().unwrap();
        let new_socket2 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let new_addr2 = new_socket2.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        h.actor
            .handle_cmd(ConnCmd::MigrateSocket { new_socket: Arc::new(new_socket2), reply: tx })
            .await;
        rx.await.unwrap().unwrap();
        let raw = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let raw_addr = raw.local_addr().unwrap();
        let mut pkt3_buf = BytesMut::new();
        Packet { header: PacketHeader { cid: h.actor.cid, pn: 4 }, frames: vec![] }
            .encode(&mut pkt3_buf)
            .unwrap();
        raw.send_to(&pkt3_buf, new_addr2).await.unwrap();
        let (addr, pkt3) = tokio::time::timeout(Duration::from_secs(1), async {
            let batch = h.actor.pkt_rx.recv().await.unwrap();
            let (addr, dg) = batch.into_iter().next().unwrap();
            (addr, Packet::decode_bytes(dg).unwrap())
        })
        .await
        .unwrap();
        assert_eq!(pkt3.header.pn, 4);
        assert_eq!(addr, raw_addr);
    }

    #[tokio::test]
    async fn actor_incoming_packets_migration_streams_and_close() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let t0 = Instant::now();
        let src2: SocketAddr = "127.0.0.1:45678".parse().unwrap();
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from_static(b"hi"),
            }],
        };
        let mut eofs = Vec::new();
        assert_eq!(
            h.actor.handle_incoming_datagram(src2, Bytes::from_static(b"bad"), &mut eofs, t0).await,
            (false, false)
        );
        let (saw_ooo, closed) =
            h.actor.handle_incoming_datagram(src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(!closed);
        assert!(!saw_ooo);
        assert_eq!(h.actor.peer_addr, src2);
        assert_eq!(h.actor.metrics.migrations.load(Ordering::Relaxed), 1);
        assert!(h.actor.reliability.has_pending_acks());
        let mut stream = h.accept_rx.try_recv().unwrap();
        let mut buf = [0u8; 2];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hi");

        h.actor.closed_streams.insert(1);
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 2 },
            frames: vec![Frame::Stream { stream_id: 1, offset: 2, data: Bytes::from_static(b"x") }],
        };
        let (_, closed) =
            h.actor.handle_incoming_datagram(src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(!closed);

        h.actor.config.max_stream_ooo_bytes = 1;
        let before = h.actor.reliability.pending_ack_count();
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 3 },
            frames: vec![Frame::Stream {
                stream_id: 2,
                offset: 10,
                data: Bytes::from_static(b"toolong"),
            }],
        };
        let (saw_ooo, _) =
            h.actor.handle_incoming_datagram(src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(!saw_ooo);
        assert_eq!(h.actor.reliability.pending_ack_count(), before);
        let s2 = h.accept_rx.try_recv().unwrap();
        drop(s2);

        h.actor.config.max_concurrent_streams = 1;
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 4 },
            frames: vec![Frame::Stream { stream_id: 3, offset: 0, data: Bytes::from_static(b"z") }],
        };
        h.actor.handle_incoming_datagram(src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(h.accept_rx.try_recv().is_err());

        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 5 },
            frames: vec![Frame::ConnectionClose { error_code: 0, reason: Bytes::new() }],
        };
        let (saw_ooo, closed) =
            h.actor.handle_incoming_datagram(src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(closed);
        assert!(!saw_ooo);

        h.actor.config.max_concurrent_streams = 1024;
        h.actor.config.max_stream_ooo_bytes = 4096;
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 6 },
            frames: vec![Frame::Stream {
                stream_id: 2,
                offset: 0,
                data: Bytes::from_static(b"ok"),
            }],
        };
        h.actor.handle_incoming_datagram(src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(h.actor.streams.get(&2).unwrap().app_tx.is_none());

        let st = h.actor.streams.get_mut(&1).unwrap();
        st.fin_sent = true;
        st.recv_buf.insert(2, Bytes::new());
        h.actor.retire_if_done(1);
        assert!(!h.actor.streams.contains_key(&1));
        assert!(h.actor.closed_streams.contains(&1));
        h.actor.retire_if_done(999);
    }

    #[tokio::test]
    async fn actor_pmtu_and_fast_retransmission_paths() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let t0 = Instant::now();
        assert_eq!(h.actor.next_pmtu_target(), None);
        h.actor.pmtu_acked_packets = PMTU_WARMUP_ACKS;
        assert_eq!(h.actor.next_pmtu_target(), Some(4096));
        h.actor.pmtu_probe = Some((99, 4096));
        assert_eq!(h.actor.next_pmtu_target(), None);
        h.actor.pmtu_probe = None;
        h.actor.config.max_chunk_size = 4096;
        h.actor.pmtu_stage = 0;
        assert_eq!(h.actor.next_pmtu_target(), Some(PMTU_MAX_CANDIDATE));

        h.actor.pmtu_probe = Some((1, 1));
        h.actor.pmtu_attempts = 3;
        h.actor.reset_pmtu();
        assert_eq!(h.actor.effective_chunk_size, 4096);
        assert_eq!(h.actor.pmtu_stage, 0);
        assert_eq!(h.actor.pmtu_probe, None);
        assert_eq!(h.actor.pmtu_attempts, 0);
        assert!(!h.actor.pmtu_done);
        h.actor.config.max_chunk_size = PMTU_MAX_CANDIDATE;
        h.actor.reset_pmtu();
        assert!(h.actor.pmtu_done);
        assert_eq!(h.actor.next_pmtu_target(), None);

        h.actor.config.max_chunk_size = 1337;
        h.actor.reset_pmtu();
        h.actor.pmtu_probe = Some((50, 4096));
        h.actor.pmtu_stage = 0;
        let mut eofs = Vec::new();
        let ack_pkt = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::Ack { largest_acked: 50, acked_pns: vec![50] }],
        };
        h.actor
            .handle_incoming_datagram(h.actor.peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0)
            .await;
        assert_eq!(h.actor.effective_chunk_size, 4096);
        assert_eq!(h.actor.pmtu_stage, 1);
        assert_eq!(h.actor.pmtu_probe, None);
        assert!(!h.actor.pmtu_done);

        h.actor.pmtu_stage = 0;
        h.actor.pmtu_probe = Some((51, PMTU_MAX_CANDIDATE));
        let ack_pkt = Packet {
            header: PacketHeader { cid: 7, pn: 2 },
            frames: vec![Frame::Ack { largest_acked: 51, acked_pns: vec![] }],
        };
        h.actor
            .handle_incoming_datagram(h.actor.peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0)
            .await;
        assert_eq!(h.actor.effective_chunk_size, PMTU_MAX_CANDIDATE);
        assert_eq!(h.actor.pmtu_stage, 2);
        assert!(h.actor.pmtu_done);

        // Ack processing triggers fast retransmission of skipped packets.
        let mut h = make_actor(EndpointConfig::default()).await;
        for i in 0..5 {
            let pn = h.actor.reliability.alloc_pn();
            h.actor.reliability.on_packet_sent(
                pn,
                t0,
                vec![Frame::Stream {
                    stream_id: 1,
                    offset: i * 10,
                    data: Bytes::from_static(b"0123456789"),
                }],
            );
        }
        let peer_addr = h.actor.peer_addr;
        let ack_pkt = Packet {
            header: PacketHeader { cid: 7, pn: 99 },
            frames: vec![Frame::Ack { largest_acked: 5, acked_pns: vec![4] }],
        };
        let mut eofs = Vec::new();
        h.actor.handle_incoming_datagram(peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
        assert_eq!(h.actor.metrics.packets_retransmitted.load(Ordering::Relaxed), 2);
        let _ = recv_packet(&h.peer).await;
        let _ = recv_packet(&h.peer).await;
    }

    #[tokio::test]
    async fn actor_coalesce_and_send_stream_cmd_paths() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let now = Instant::now();
        let _s = h.actor.add_stream(1);

        let mut q = VecDeque::from([
            Bytes::from_static(b"abcd"),
            Bytes::from_static(b"efgh"),
            Bytes::from_static(b"ijklmnop"),
        ]);
        assert_eq!(&ConnectionActor::pop_stream_chunk(&mut q, 6)[..], b"abcdef");
        assert_eq!(q.len(), 2);
        assert_eq!(&ConnectionActor::pop_stream_chunk(&mut q, 10)[..], b"ghijklmnop");
        assert!(q.is_empty());

        let mut q2 = VecDeque::from([Bytes::from_static(b"abcdef")]);
        assert_eq!(&ConnectionActor::pop_stream_chunk(&mut q2, 2)[..], b"ab");
        assert_eq!(&q2[0][..], b"cdef");

        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 99,
            data: Bytes::from_static(b"x"),
        });
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data { stream_id: 1, data: Bytes::new() });
        h.actor.enqueue_write_cmd(StreamWriteCmd::Finish { stream_id: 99 });
        h.actor.send_one_from_stream(99, now).await;

        let mut h = make_actor(EndpointConfig::default()).await;
        let _s = h.actor.add_stream(1);
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from_static(b"hello"),
        });
        h.actor.drain_ready_streams(now, 64).await;
        let pkt = recv_packet(&h.peer).await;
        assert!(matches!(
            &pkt.frames[0],
            Frame::Stream { stream_id: 1, offset: 0, data, .. } if &data[..] == b"hello"
        ));
        assert_eq!(h.actor.streams.get(&1).unwrap().send_offset, 5);

        h.actor.reliability.on_ack_eliciting_received(9);
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from_static(b"!"),
        });
        h.actor.drain_ready_streams(now, 64).await;
        let pkt = recv_packet(&h.peer).await;
        assert!(pkt.frames.iter().any(|f| matches!(f, Frame::Ack { .. })));

        h.actor.enqueue_write_cmd(StreamWriteCmd::Finish { stream_id: 1 });
        h.actor.drain_ready_streams(now, 64).await;
        let pkt = recv_packet(&h.peer).await;
        assert!(matches!(
            &pkt.frames[0],
            Frame::Stream { offset: 6, data, .. } if data.is_empty()
        ));
        let before = h.actor.metrics.packets_sent.load(Ordering::Relaxed);
        h.actor.enqueue_write_cmd(StreamWriteCmd::Finish { stream_id: 1 });
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from_static(b"late"),
        });
        h.actor.drain_ready_streams(now, 64).await;
        assert_eq!(h.actor.metrics.packets_sent.load(Ordering::Relaxed), before);

        // Small write coalesces to the PMTU probe target and arms a probe.
        let mut h = make_actor(EndpointConfig::default()).await;
        let _s = h.actor.add_stream(1);
        h.actor.pmtu_acked_packets = PMTU_WARMUP_ACKS;
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'p'; 100]),
        });
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'p'; 3996]),
        });
        h.actor.drain_ready_streams(now, 64).await;
        assert!(h.actor.pmtu_probe.is_some());
        assert_eq!(h.actor.pmtu_attempts, 1);
        let _ = recv_packet(&h.peer).await;
    }

    #[tokio::test]
    async fn actor_retransmission_split_and_raw_send_paths() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let now = Instant::now();
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from_static(b"ok"),
            }],
        };
        h.actor.send_retransmission(pkt, now).await;
        assert_eq!(h.actor.metrics.packets_retransmitted.load(Ordering::Relaxed), 1);
        assert_eq!(recv_packet(&h.peer).await.header.pn, 1);

        h.actor.effective_chunk_size = 4;
        h.actor.config.max_chunk_size = 4;
        h.actor.pmtu_attempts = PMTU_MAX_PROBE_ATTEMPTS;
        h.actor.pmtu_probe = Some((77, 4096));
        let retx = Packet {
            header: PacketHeader { cid: 7, pn: 50 },
            frames: vec![
                Frame::Stream { stream_id: 1, offset: 10, data: Bytes::from_static(b"abcdefghij") },
                Frame::Ack { largest_acked: 0, acked_pns: vec![] },
            ],
        };
        h.actor.reliability.inflight_packets.insert(50, (now, retx.frames.clone()));
        h.actor.send_retransmission(retx, now).await;
        assert!(h.actor.pmtu_done);
        assert_eq!(h.actor.pmtu_probe, None);
        assert!(!h.actor.reliability.inflight_packets.contains_key(&50));
        for _ in 0..4 {
            let _ = recv_packet(&h.peer).await;
        }
        assert_eq!(h.actor.metrics.packets_retransmitted.load(Ordering::Relaxed), 5);

        h.actor.config.outbound_filter = Some(Arc::new(|_, _| false));
        let before = h.actor.metrics.packets_sent.load(Ordering::Relaxed);
        h.actor
            .emit_packet(
                vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"x") }],
                now,
            )
            .await;
        assert_eq!(h.actor.metrics.packets_sent.load(Ordering::Relaxed), before);

        h.actor.config.outbound_filter = None;
        let huge = Packet {
            header: PacketHeader { cid: 7, pn: 3 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from(vec![0u8; u16::MAX as usize + 1]),
            }],
        };
        h.actor.send_raw_packet(&huge, now).await;

        h.actor.socket.connect(h.actor.peer_addr).await.unwrap();
        h.actor.is_connected = true;
        h.actor
            .send_raw_packet(
                &Packet { header: PacketHeader { cid: 7, pn: 4 }, frames: vec![] },
                now,
            )
            .await;
        assert_eq!(recv_packet(&h.peer).await.header.pn, 4);

        for pn in 1..=130 {
            h.actor.reliability.on_ack_eliciting_received(pn);
        }
        h.actor.flush_pending_acks(now).await;
        let _ = recv_packet(&h.peer).await;
        let _ = recv_packet(&h.peer).await;
    }

    #[tokio::test]
    async fn actor_run_loop_pto_ack_timer_and_pending_drain() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer.local_addr().unwrap();
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let (pkt_tx, pkt_rx) = mpsc::channel(16);
        let drop_first = Arc::new(AtomicBool::new(true));
        let df = drop_first.clone();
        let config = EndpointConfig {
            rto: Duration::from_millis(20),
            ack_delay: Duration::from_millis(10),
            ack_batch_threshold: 1000,
            outbound_filter: Some(Arc::new(move |pkt, _| {
                !(pkt.frames.iter().any(|f| matches!(f, Frame::Stream { .. }))
                    && df.swap(false, Ordering::Relaxed))
            })),
            ..EndpointConfig::default()
        };
        let conn = spawn_connection(SpawnConfig {
            cid: 42,
            socket,
            peer_addr,
            pkt_rx,
            pkt_tx_self: pkt_tx.clone(),
            config,
            is_server: false,
            is_connected: false,
        });
        let mut stream = conn.open_stream(1).await.unwrap();
        stream.write_all(b"pto-data").await.unwrap();
        stream.finish().await.unwrap();
        let flush_conn = conn.clone();
        let flush_task = tokio::spawn(async move { flush_conn.flush().await });
        let mut acked = false;
        for _ in 0..10 {
            let pkt = recv_packet(&peer).await;
            if pkt.frames.iter().any(|f| matches!(f, Frame::Stream { .. })) {
                let ack = Packet {
                    header: PacketHeader { cid: 42, pn: 100 },
                    frames: vec![Frame::Ack {
                        largest_acked: pkt.header.pn,
                        acked_pns: vec![pkt.header.pn],
                    }],
                };
                pkt_tx.send(vec![(peer_addr, encode_pkt(&ack))]).await.unwrap();
                acked = true;
            }
            if acked && conn.stats().packets_retransmitted >= 1 {
                break;
            }
        }
        let res = tokio::time::timeout(Duration::from_secs(2), flush_task).await.unwrap().unwrap();
        res.unwrap();
        assert!(conn.stats().packets_retransmitted >= 1);

        let stream_pkt = Packet {
            header: PacketHeader { cid: 42, pn: 200 },
            frames: vec![Frame::Stream {
                stream_id: 2,
                offset: 0,
                data: Bytes::from_static(b"in"),
            }],
        };
        pkt_tx.send(vec![(peer_addr, encode_pkt(&stream_pkt))]).await.unwrap();
        let ack = recv_packet(&peer).await;
        assert!(matches!(ack.frames[0], Frame::Ack { largest_acked: 200, .. }));
        drop(conn);

        // Drain ready_send_streams at loop start then exit when cmd channel closes.
        let mut h = make_actor(EndpointConfig::default()).await;
        let _s = h.actor.add_stream(1);
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from_static(b"drain"),
        });
        let ActorHarness { actor, peer, cmd_tx, .. } = h;
        let handle = tokio::spawn(actor.run());
        drop(cmd_tx);
        let pkt = recv_packet(&peer).await;
        assert!(matches!(pkt.frames[0], Frame::Stream { .. }));
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn connection_closed_and_migrate_error_paths() {
        use crate::endpoint::Endpoint;

        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let conn = client.connect(server_addr, 123).await.unwrap();
        conn.close(0, Bytes::new()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(conn.is_closed());
        assert_eq!(conn.open_stream(1).await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(conn.flush().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert!(conn.accept_stream().await.is_none());
        conn.close(0, Bytes::new()).await.unwrap();

        let dup = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dup_addr = dup.local_addr().unwrap();
        assert_eq!(conn.migrate(dup_addr).await.unwrap_err().kind(), io::ErrorKind::AddrInUse);
        let tmp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let free_addr = tmp.local_addr().unwrap();
        drop(tmp);
        assert_eq!(conn.migrate(free_addr).await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);

        let stats = conn.stats();
        let copy = stats;
        assert_eq!(copy, stats.clone());
        assert!(!format!("{stats:?}").is_empty());
    }
}
