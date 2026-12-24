use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use rustc_hash::{FxHashMap, FxHashSet};
use socket2::{SockAddr, SockRef};
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time;

use crate::budget::{
    AUTO_TUNE_BASE_BYTES, AUTO_TUNE_DECAY_INTERVAL, AUTO_TUNE_DECAY_STREAK, BudgetPool,
    BudgetSnapshot, INITIAL_PEER_CONN_WINDOW, INITIAL_PEER_STREAM_WINDOW, RECV_CONN_FLOOR,
    RECV_STREAM_FLOOR, SEND_CONN_FLOOR, broken_pipe, conn_pool_share, idle_coalesce_delay,
};
use crate::endpoint::{
    BatchPool, EndpointConfig, InboundDatagram, OWN_SOCKET_IDX, PktBatch, drain_slab_burst,
    recv_datagram_into_slab, recycle_pkt_batch, take_pkt_batch,
};
use crate::protocol::{
    FRAME_TYPE_ACK, FRAME_TYPE_CONNECTION_CLOSE, FRAME_TYPE_MAX_DATA, FRAME_TYPE_MAX_STREAM_DATA,
    FRAME_TYPE_STOP_SENDING, FRAME_TYPE_STREAM, FRAME_TYPE_WINDOW_PROBE, Frame,
    MAX_CLOSE_REASON_LEN, MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN, Packet, PacketHeader,
};
use crate::stream::{
    ConnFlowShared, Stream, StreamRecvBuffer, StreamShared, StreamWriteCmd, stream_send_limit,
};
use crate::udp_batch::{BatchSendItem, RxSlab, UDP_TX_BATCH_MAX, try_send_batch};

const MAX_ACK_PNS_PER_FRAME: usize = 128;
const MAX_RETX_ALIASES: usize = 4096;
const WRITE_CHANNEL_CAPACITY: usize = 8;
const FLOW_PROBE_MAX_BACKOFF: Duration = Duration::from_secs(5);
const PACING_BURST_BYTES: usize = 32 * 1024;
const PACING_MIN_SRTT: Duration = Duration::from_millis(1);
const PMTU_MAX_CANDIDATE: usize = MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 19;
const PMTU_PROBE_CANDIDATES: [usize; 2] = [4096, PMTU_MAX_CANDIDATE];
const PMTU_WARMUP_ACKS: u64 = 2;
const PMTU_MAX_PROBE_ATTEMPTS: u8 = 8;
const PMTU_PROBE_BACKOFF_MAX_SHIFT: u32 = 4;

fn insert_sorted(values: &mut Vec<u64>, value: u64) {
    if values.last().is_none_or(|&last| last < value) {
        values.push(value);
    } else if let Err(pos) = values.binary_search(&value) {
        values.insert(pos, value);
    }
}

fn validate_close_reason(reason: &[u8]) -> io::Result<()> {
    (reason.len() <= MAX_CLOSE_REASON_LEN).then_some(()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("close reason too long: {} bytes (max {MAX_CLOSE_REASON_LEN})", reason.len()),
        )
    })
}

#[inline]
fn stream_wire_header(pkt: PacketHeader, stream_id: u64, offset: u64, len: u16) -> [u8; 35] {
    let mut hdr = [0u8; 35];
    hdr[0..8].copy_from_slice(&pkt.cid.to_be_bytes());
    hdr[8..16].copy_from_slice(&pkt.pn.to_be_bytes());
    hdr[16] = FRAME_TYPE_STREAM;
    hdr[17..25].copy_from_slice(&stream_id.to_be_bytes());
    hdr[25..33].copy_from_slice(&offset.to_be_bytes());
    hdr[33..35].copy_from_slice(&len.to_be_bytes());
    hdr
}

#[inline]
fn put_ack_wire(out: &mut [u8], largest_acked: u64, acked_pns: &[u64]) -> usize {
    out[0] = FRAME_TYPE_ACK;
    out[1..9].copy_from_slice(&largest_acked.to_be_bytes());
    out[9..11].copy_from_slice(&(acked_pns.len() as u16).to_be_bytes());
    for (i, &pn) in acked_pns.iter().enumerate() {
        let pos = 11 + i * 8;
        out[pos..pos + 8].copy_from_slice(&pn.to_be_bytes());
    }
    11 + acked_pns.len() * 8
}

#[derive(Debug)]
struct BytePacer {
    tokens: f64,
    last_refill: Instant,
}

impl BytePacer {
    fn new(now: Instant) -> Self {
        Self { tokens: PACING_BURST_BYTES as f64, last_refill: now }
    }

    #[inline]
    fn rate_bps(srtt: Option<Duration>, cwnd_bytes: usize) -> Option<f64> {
        let srtt = srtt.filter(|&s| s >= PACING_MIN_SRTT)?;
        let rate = (cwnd_bytes as f64 / srtt.as_secs_f64()) * 1.25;
        (rate > 1.0).then_some(rate)
    }

    #[inline]
    fn refill(&mut self, now: Instant, rate_bps: f64, burst: usize) {
        let dt = now.saturating_duration_since(self.last_refill).as_secs_f64();
        if dt > 0.0 {
            self.tokens = (self.tokens + dt * rate_bps).min(burst as f64);
            self.last_refill = now;
        }
    }

    #[inline]
    fn ready(&mut self, now: Instant, srtt: Option<Duration>, cwnd_bytes: usize) -> bool {
        let Some(rate) = Self::rate_bps(srtt, cwnd_bytes) else {
            return true;
        };
        self.refill(now, rate, PACING_BURST_BYTES);
        self.tokens >= 1.0
    }

    #[inline]
    fn on_sent(&mut self, now: Instant, bytes: usize, srtt: Option<Duration>, cwnd_bytes: usize) {
        let Some(rate) = Self::rate_bps(srtt, cwnd_bytes) else {
            self.last_refill = now;
            return;
        };
        self.refill(now, rate, PACING_BURST_BYTES);
        self.tokens -= bytes as f64;
    }

    #[inline]
    fn next_ready_at(
        &mut self,
        now: Instant,
        srtt: Option<Duration>,
        cwnd_bytes: usize,
    ) -> Option<Instant> {
        let rate = Self::rate_bps(srtt, cwnd_bytes)?;
        self.refill(now, rate, PACING_BURST_BYTES);
        if self.tokens >= 1.0 {
            return None;
        }
        let deficit = 1.0 - self.tokens;
        Some(now + Duration::from_secs_f64((deficit / rate).max(0.000_05)))
    }
}

#[derive(Debug)]
struct AutoTuneWindow {
    target: usize,
    sample_bytes: usize,
    sample_start: Instant,
    decay_bytes: usize,
    decay_start: Instant,
    low_streak: u8,
}

impl AutoTuneWindow {
    fn new(now: Instant) -> Self {
        Self {
            target: AUTO_TUNE_BASE_BYTES,
            sample_bytes: 0,
            sample_start: now,
            decay_bytes: 0,
            decay_start: now,
            low_streak: 0,
        }
    }

    #[inline]
    fn target(&self) -> usize {
        self.target
    }

    /// Event-driven fast expansion guarded by per-RTT real throughput: expands only when real
    /// bytes processed within one RTT window reach at least half the current target.
    fn record_progress(
        &mut self,
        bytes: usize,
        now: Instant,
        rtt: Option<Duration>,
        pool_share: usize,
    ) -> bool {
        if bytes == 0 {
            return false;
        }
        let sample_window = rtt.unwrap_or(Duration::from_millis(10)).max(Duration::from_millis(10));
        if now.saturating_duration_since(self.sample_start) > sample_window.saturating_mul(2) {
            self.sample_bytes = 0;
            self.sample_start = now;
        }
        self.sample_bytes = self.sample_bytes.saturating_add(bytes);
        self.decay_bytes = self.decay_bytes.saturating_add(bytes);
        let eff = self.target.min(pool_share).max(1);
        if self.sample_bytes >= eff / 2 && self.target < pool_share {
            self.target = self.target.saturating_mul(2).min(pool_share).max(AUTO_TUNE_BASE_BYTES);
            self.sample_bytes = 0;
            self.sample_start = now;
            self.low_streak = 0;
            return true;
        }
        false
    }

    /// Clamps `target` down to `pool_share` (while keeping at least `AUTO_TUNE_BASE_BYTES`) so a
    /// connection shrunk by peer contention cannot retain an inflated target above its current share.
    fn clamp_to_share(&mut self, pool_share: usize) {
        let cap = pool_share.max(AUTO_TUNE_BASE_BYTES);
        if self.target > cap {
            self.target = cap;
        }
    }

    /// Gentle decay: checks every 1s; two consecutive low-utilization periods halve `target`
    /// back down toward `AUTO_TUNE_BASE_BYTES`.
    fn maybe_decay(&mut self, now: Instant, rtt: Option<Duration>) -> bool {
        if self.target <= AUTO_TUNE_BASE_BYTES {
            self.decay_bytes = 0;
            self.decay_start = now;
            self.low_streak = 0;
            return false;
        }
        let elapsed = now.saturating_duration_since(self.decay_start);
        if elapsed < AUTO_TUNE_DECAY_INTERVAL {
            return false;
        }
        let rtt_secs = rtt.map_or(0.01, |d| d.as_secs_f64()).max(0.01);
        let per_rtt_bytes = (self.decay_bytes as f64) * (rtt_secs / elapsed.as_secs_f64());
        self.decay_bytes = 0;
        self.decay_start = now;
        if per_rtt_bytes < (self.target as f64) * 0.25 {
            self.low_streak = self.low_streak.saturating_add(1);
            if self.low_streak >= AUTO_TUNE_DECAY_STREAK {
                self.target = (self.target / 2).max(AUTO_TUNE_BASE_BYTES);
                self.low_streak = 0;
                return true;
            }
        } else {
            self.low_streak = 0;
        }
        false
    }

    #[inline]
    fn next_decay_at(&self) -> Option<Instant> {
        (self.target > AUTO_TUNE_BASE_BYTES).then_some(self.decay_start + AUTO_TUNE_DECAY_INTERVAL)
    }
}

#[derive(Debug)]
struct PmtuState {
    chunk_size: usize,
    acked_packets: u64,
    next_probe_at: u64,
    probe: Option<(u64, usize)>,
    attempts: u8,
    done: bool,
}

impl PmtuState {
    fn new(base: usize) -> Self {
        Self {
            chunk_size: base.max(1),
            acked_packets: 0,
            next_probe_at: 0,
            probe: None,
            attempts: 0,
            done: base >= PMTU_MAX_CANDIDATE,
        }
    }

    fn reset(&mut self, base: usize) {
        *self = Self { acked_packets: self.acked_packets, ..Self::new(base) };
    }

    #[inline]
    fn next_target(&self) -> Option<usize> {
        (!self.done
            && self.probe.is_none()
            && self.acked_packets >= PMTU_WARMUP_ACKS
            && self.acked_packets >= self.next_probe_at)
            .then(|| PMTU_PROBE_CANDIDATES.into_iter().find(|&c| c > self.chunk_size))
            .flatten()
    }

    #[inline]
    fn on_ack(&mut self, largest_acked: u64, acked_pns: &[u64], newly_acked: usize) {
        self.acked_packets = self.acked_packets.saturating_add(newly_acked as u64);
        if let Some((pn, target)) = self.probe
            && (largest_acked == pn || acked_pns.contains(&pn))
        {
            self.probe = None;
            self.chunk_size = target;
            self.attempts = 0;
            self.next_probe_at = 0;
            self.done |= target >= PMTU_MAX_CANDIDATE;
        }
    }

    fn on_probe_loss(&mut self, loss_ewma: u32, congested: bool) {
        self.probe = None;
        if self.attempts
            >= if loss_ewma >= 180 && !congested { 32 } else { PMTU_MAX_PROBE_ATTEMPTS }
        {
            self.done = true;
            return;
        }
        let shift = self.attempts.min(PMTU_PROBE_BACKOFF_MAX_SHIFT as u8) as u32;
        self.next_probe_at = self.acked_packets.saturating_add(PMTU_WARMUP_ACKS << shift);
    }
}

#[derive(Clone, Copy)]
enum PtoMode {
    Rto,
    Adaptive,
    InitialProbe,
}

/// Pure deterministic reliability, congestion-window, and ACK state machine.
#[derive(Debug, Default)]
pub struct ReliabilityState {
    next_pn: u64,
    pub inflight_packets: BTreeMap<u64, (Instant, usize, Vec<Frame>)>,
    inflight_bytes: usize,
    pending_mask: u128,
    pending_overflow: Vec<u64>,
    recent_mask: u128,
    largest_received_pn: u64,
    largest_acked_pn: u64,
    recovery_end_pn: u64,
    cwnd_bytes: usize,
    min_cwnd_bytes: usize,
    max_cwnd_bytes: usize,
    fast_loss_threshold: Option<u64>,
    srtt: Option<Duration>,
    latest_rtt: Option<Duration>,
    min_rtt: Option<Duration>,
    rttvar: Duration,
    pto_backoff: u32,
    tlp_probe_done: bool,
    loss_ewma: u32,
    dup_group: FxHashMap<u64, u64>,
    retx_aliases: FxHashMap<u64, (u64, Instant, usize)>,
    acked_stream_data: Vec<(u64, u64, u64)>,
    frame_pool: Vec<Vec<Frame>>,
    scan_scratch: Vec<u64>,
    group_scratch: Vec<u64>,
}

fn frames_wire_len(frames: &[Frame]) -> usize {
    PACKET_HEADER_LEN + frames.iter().map(Frame::encoded_len).sum::<usize>()
}

impl ReliabilityState {
    /// Creates a new reliability state machine with byte-based congestion window parameters.
    pub fn new(
        initial_cwnd_bytes: usize,
        min_cwnd_bytes: usize,
        max_cwnd_bytes: usize,
        fast_loss_threshold: Option<u64>,
    ) -> Self {
        let max_cwnd_bytes = max_cwnd_bytes.max(1);
        let min_cwnd_bytes = min_cwnd_bytes.clamp(1, max_cwnd_bytes);
        Self {
            next_pn: 1,
            cwnd_bytes: initial_cwnd_bytes.clamp(min_cwnd_bytes, max_cwnd_bytes),
            min_cwnd_bytes,
            max_cwnd_bytes,
            fast_loss_threshold,
            ..Self::default()
        }
    }

    pub fn alloc_pn(&mut self) -> u64 {
        let pn = self.next_pn;
        self.next_pn += 1;
        pn
    }
    pub fn set_max_cwnd_bytes(&mut self, max_cwnd_bytes: usize) {
        let max_cwnd_bytes = max_cwnd_bytes.max(1);
        self.max_cwnd_bytes = max_cwnd_bytes;
        self.cwnd_bytes =
            self.cwnd_bytes.clamp(self.min_cwnd_bytes.min(max_cwnd_bytes), max_cwnd_bytes);
    }

    pub fn cwnd_bytes(&self) -> usize {
        self.cwnd_bytes
    }
    pub fn inflight_len(&self) -> usize {
        self.inflight_packets.len()
    }
    pub fn inflight_bytes(&self) -> usize {
        self.inflight_bytes
    }
    pub fn can_send(&self) -> bool {
        self.inflight_bytes == 0 || self.inflight_bytes < self.cwnd_bytes
    }
    #[inline]
    pub fn has_pending_acks(&self) -> bool {
        self.pending_mask != 0 || !self.pending_overflow.is_empty()
    }
    #[inline]
    pub fn pending_ack_count(&self) -> usize {
        self.pending_mask.count_ones() as usize + self.pending_overflow.len()
    }
    pub fn srtt(&self) -> Option<Duration> {
        self.srtt
    }

    #[inline]
    pub(crate) fn insert_inflight(
        &mut self,
        pn: u64,
        now: Instant,
        wire_bytes: usize,
        frames: Vec<Frame>,
    ) {
        if let Some((_, old_bytes, old_frames)) =
            self.inflight_packets.insert(pn, (now, wire_bytes, frames))
        {
            self.inflight_bytes = self.inflight_bytes.saturating_sub(old_bytes);
            self.recycle_frame_vec(old_frames);
        }
        self.inflight_bytes = self.inflight_bytes.saturating_add(wire_bytes);
    }

    #[inline]
    pub(crate) fn remove_inflight(&mut self, pn: u64) -> Option<(Instant, usize, Vec<Frame>)> {
        let entry = self.inflight_packets.remove(&pn)?;
        self.inflight_bytes = self.inflight_bytes.saturating_sub(entry.1);
        Some(entry)
    }

    /// Records a sent packet into `inflight_packets` if and only if it carries at least one
    /// ack-eliciting frame.
    pub fn on_packet_sent(&mut self, pn: u64, now: Instant, frames: Vec<Frame>) {
        if frames.iter().any(|f| f.is_ack_eliciting()) {
            let wire_bytes = frames_wire_len(&frames);
            self.insert_inflight(pn, now, wire_bytes, frames);
        } else {
            self.recycle_frame_vec(frames);
        }
    }

    #[inline]
    pub(crate) fn frame_vec(&mut self) -> Vec<Frame> {
        self.frame_pool.pop().unwrap_or_default()
    }

    #[inline]
    pub(crate) fn recycle_frame_vec(&mut self, mut frames: Vec<Frame>) {
        if self.frame_pool.len() < 512 {
            frames.clear();
            self.frame_pool.push(frames);
        }
    }

    #[cold]
    fn spill_pending_mask(&mut self, shift: u64) {
        let base = 128u64.saturating_sub(shift);
        let mut evict = self.pending_mask.checked_shr(base as u32).unwrap_or(0);
        while evict != 0 {
            let d = base + evict.trailing_zeros() as u64;
            evict &= evict - 1;
            insert_sorted(&mut self.pending_overflow, self.largest_received_pn - d);
        }
        self.pending_mask = if shift >= 128 { 0 } else { self.pending_mask << shift };
    }

    /// Records receipt of an ack-eliciting packet number and returns `true` if a gap or reordering was detected.
    #[inline]
    pub fn on_ack_eliciting_received(&mut self, pn: u64) -> bool {
        let ooo =
            if self.largest_received_pn == 0 { pn > 1 } else { pn != self.largest_received_pn + 1 };
        if self.recent_mask == 0 {
            self.largest_received_pn = pn;
            self.recent_mask = 1;
            self.pending_mask = 1;
        } else if pn > self.largest_received_pn {
            let shift = pn - self.largest_received_pn;
            if self.pending_mask != 0 {
                if shift < 128 && (self.pending_mask >> (128 - shift)) == 0 {
                    self.pending_mask <<= shift;
                } else {
                    self.spill_pending_mask(shift);
                }
            }
            self.pending_mask |= 1;
            self.recent_mask = if shift >= 128 { 1 } else { (self.recent_mask << shift) | 1 };
            self.largest_received_pn = pn;
        } else {
            let diff = self.largest_received_pn - pn;
            if diff < 128 {
                let bit = 1u128 << diff;
                self.recent_mask |= bit;
                self.pending_mask |= bit;
            } else {
                insert_sorted(&mut self.pending_overflow, pn);
            }
        }
        ooo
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

    /// Computes an RFC 9002 style adaptive RTO bounded below `configured_rto`.
    pub fn effective_rto(&self, configured_rto: Duration) -> Duration {
        let Some(srtt) = self.srtt else {
            return configured_rto;
        };
        (srtt + self.rttvar.saturating_mul(4) + Duration::from_millis(5))
            .clamp(Duration::from_millis(10).min(configured_rto), configured_rto)
    }

    pub(crate) fn take_ack_pns_slice(
        &mut self,
        max_pns: usize,
        redundant: bool,
        out: &mut [u64],
    ) -> Option<(u64, usize)> {
        if max_pns == 0 || !self.has_pending_acks() || out.is_empty() {
            return None;
        }
        let largest = self.largest_received_pn;
        let cap = max_pns.min(out.len());
        let (mut count, mut taken_mask) = (0usize, 0u128);
        while self.pending_mask != 0 && count < cap {
            let d = self.pending_mask.trailing_zeros();
            let bit = 1u128 << d;
            self.pending_mask ^= bit;
            taken_mask |= bit;
            out[count] = largest - d as u64;
            count += 1;
        }
        while count < cap
            && let Some(pn) = self.pending_overflow.pop()
        {
            out[count] = pn;
            count += 1;
        }
        out[..count].reverse();
        if redundant && count < max_pns.min(16) && !self.has_pending_acks() {
            let limit = max_pns.min(16).min(out.len());
            let mut rem = self.recent_mask & !taken_mask;
            while rem != 0 && count < limit {
                let d = rem.trailing_zeros() as u64;
                rem &= rem - 1;
                out[count] = largest - d;
                count += 1;
            }
            out[..count].sort_unstable();
        }
        Some((largest, count))
    }

    /// Drains up to `max_pns` packet numbers into a [`Frame::Ack`], or returns `None` if empty.
    pub fn take_ack_frame(&mut self, max_pns: usize) -> Option<Frame> {
        let mut scratch = [0u64; MAX_ACK_PNS_PER_FRAME];
        let (largest_acked, count) = self.take_ack_pns_slice(max_pns, false, &mut scratch)?;
        Some(Frame::Ack { largest_acked, acked_pns: scratch[..count].to_vec() })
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
        self.retire_ack_frame((largest_acked, acked_pns), now, false);
        self.collect_fast_retransmissions(cid, now, false)
    }

    #[inline]
    fn retire_acked_pn(&mut self, pn: u64) -> Option<(Instant, usize)> {
        let (sent_at, wire_bytes, retired_frames) = if let Some((sent_at, wire_bytes, mut frames)) =
            self.remove_inflight(pn)
        {
            if !self.dup_group.is_empty()
                && let Some(gid) = self.dup_group.remove(&pn)
            {
                self.remove_dup_group(gid, &mut frames, false);
            }
            (sent_at, wire_bytes, frames)
        } else if let Some((gid, orig_sent_at, orig_wire_bytes)) = self.retx_aliases.remove(&pn) {
            let mut frames = self.frame_vec();
            self.remove_dup_group(gid, &mut frames, true);
            (orig_sent_at, orig_wire_bytes, frames)
        } else {
            return None;
        };
        for frame in &retired_frames {
            if let Frame::Stream { stream_id, offset, data } = frame
                && !data.is_empty()
            {
                self.acked_stream_data.push((*stream_id, *offset, data.len() as u64));
            }
        }
        self.recycle_frame_vec(retired_frames);
        Some((sent_at, wire_bytes))
    }

    /// Retires all siblings in duplicate group `gid`. Sibling frames are copies of the primary
    /// frames, so only the alias path (whose primary frames were moved on retransmission) needs to
    /// collect one sibling's frames for send-budget accounting.
    fn remove_dup_group(
        &mut self,
        gid: u64,
        retired_frames: &mut Vec<Frame>,
        collect_frames: bool,
    ) {
        let mut siblings = std::mem::take(&mut self.group_scratch);
        siblings.clear();
        siblings.extend(self.dup_group.iter().filter(|&(_, &g)| g == gid).map(|(&pn, _)| pn));
        let mut collected = !collect_frames;
        for sib in siblings.drain(..) {
            self.dup_group.remove(&sib);
            if let Some((_, _, mut frames)) = self.remove_inflight(sib) {
                if !collected {
                    retired_frames.append(&mut frames);
                    collected = true;
                }
                self.recycle_frame_vec(frames);
            }
        }
        siblings.clear();
        self.group_scratch = siblings;
        if !self.retx_aliases.is_empty() {
            self.retx_aliases.retain(|_, (g, _, _)| *g != gid);
        }
    }

    fn retire_ack_frame(
        &mut self,
        (largest_acked, acked_pns): (u64, &[u64]),
        now: Instant,
        adaptive: bool,
    ) -> usize {
        self.largest_acked_pn = self.largest_acked_pn.max(largest_acked);
        let inflight_before = self.inflight_bytes;
        let (mut newly_acked, mut acked_bytes, mut best) = (0usize, 0usize, None::<(u64, Instant)>);
        for pn in std::iter::once(largest_acked)
            .chain(acked_pns.iter().copied().filter(|&pn| pn != largest_acked))
        {
            if let Some((s, bytes)) = self.retire_acked_pn(pn) {
                newly_acked += 1;
                acked_bytes = acked_bytes.saturating_add(bytes);
                if pn == largest_acked || best.is_none_or(|(b, _)| b != largest_acked && pn > b) {
                    best = Some((pn, s));
                }
            }
        }
        if let Some((_, sent_at)) = best {
            self.update_rtt(now.saturating_duration_since(sent_at));
        }
        // Guardrail: in adaptive mode, avoid over-growing cwnd when congested or when an
        // application-limited slow flow is barely using its window (above initial ramp-up).
        let cwnd_utilized =
            !adaptive || self.cwnd_bytes <= 256 * 1024 || inflight_before >= self.cwnd_bytes / 2;
        if newly_acked > 0 {
            (0..newly_acked.min(16)).for_each(|_| self.loss_ewma = (self.loss_ewma * 31) >> 5);
            self.pto_backoff *= u32::from(!adaptive);
            self.tlp_probe_done = false;
            if cwnd_utilized {
                let growth = if adaptive && !self.is_congested() {
                    if self.cwnd_bytes < AUTO_TUNE_BASE_BYTES {
                        acked_bytes.saturating_mul(2)
                    } else {
                        // Above 2 MiB base, transition from exponential 3x/RTT to gentle
                        // congestion-avoidance growth (~+1 MSS/RTT equivalent) so breaking past
                        // 2 MiB does not burst-overflow kernel UDP receive buffers on WAN links.
                        (acked_bytes / 4).max(1)
                    }
                } else {
                    acked_bytes
                };
                self.cwnd_bytes = self.cwnd_bytes.saturating_add(growth).min(self.max_cwnd_bytes);
            }
        }
        newly_acked
    }

    fn collect_fast_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        adaptive: bool,
    ) -> Vec<Packet> {
        let loss_delay = adaptive.then_some(self.srtt).flatten().map(|s| {
            let m = s.max(self.latest_rtt.unwrap_or(s));
            (m + m / 8).max(Duration::from_micros(250))
        });
        let is_lost = |pn: u64, sent_at: Instant| {
            self.fast_loss_threshold.is_some_and(|t| pn.saturating_add(t) <= self.largest_acked_pn)
                || (adaptive
                    && pn < self.largest_acked_pn
                    && loss_delay.is_some_and(|d| now.saturating_duration_since(sent_at) >= d))
        };
        if !self
            .inflight_packets
            .first_key_value()
            .is_some_and(|(&pn, &(sent_at, _, _))| is_lost(pn, sent_at))
        {
            return Vec::new();
        }
        let mut lost_pns = std::mem::take(&mut self.scan_scratch);
        lost_pns.clear();
        lost_pns.extend(
            self.inflight_packets
                .iter()
                .filter(|&(&pn, &(sent_at, _, _))| is_lost(pn, sent_at))
                .map(|(&pn, _)| pn),
        );
        let fast_extra = match (adaptive && !self.is_congested(), lost_pns.len(), self.loss_ewma) {
            (true, 1..=8, 601..) => 2,
            (true, 1..=16, 481..) => 1,
            _ => 0,
        };
        let packets = self.retransmit_pns_inner(cid, &lost_pns, now, (adaptive, false, fast_extra));
        lost_pns.clear();
        self.scan_scratch = lost_pns;
        packets
    }

    fn is_congested(&self) -> bool {
        matches!((self.srtt, self.min_rtt), (Some(s), Some(m)) if s > m.saturating_mul(2) + Duration::from_millis(2))
    }

    pub(crate) fn pto_timeout(&self, configured_rto: Duration, ack_delay: Duration) -> Duration {
        let Some(srtt) = self.srtt else {
            let max_initial_pto = Duration::from_secs(5).max(configured_rto);
            return configured_rto
                .saturating_mul(1u32 << self.pto_backoff.min(4))
                .min(max_initial_pto);
        };
        let base = srtt
            + self.rttvar.saturating_mul(4).max(Duration::from_micros(200))
            + ack_delay
            + Duration::from_micros(200);
        let shift = if !self.is_congested() && self.loss_ewma > 400 {
            0
        } else {
            self.pto_backoff.min(if self.is_congested() { 6 } else { 1 })
        };
        let min_pto = Duration::from_micros(300).min(configured_rto);
        let max_pto = configured_rto.max(base).min(Duration::from_secs(10).max(configured_rto));
        base.saturating_mul(1u32 << shift).clamp(min_pto, max_pto)
    }

    pub(crate) fn tlp_timeout(&self, ack_delay: Duration) -> Option<Duration> {
        let srtt = self.srtt?;
        Some(srtt + self.rttvar.saturating_mul(2) + ack_delay + Duration::from_micros(200))
    }

    pub(crate) fn collect_tail_probe(
        &mut self,
        cid: u64,
        now: Instant,
        ack_delay: Duration,
    ) -> Vec<Packet> {
        if self.tlp_probe_done {
            return Vec::new();
        }
        let Some(tlp) = self.tlp_timeout(ack_delay) else {
            return Vec::new();
        };
        let Some((&tail_pn, &(sent_at, _, _))) = self.inflight_packets.last_key_value() else {
            return Vec::new();
        };
        if now.saturating_duration_since(sent_at) < tlp {
            return Vec::new();
        }
        let mut stream_frames = self.frame_vec();
        if let Some((_, _, frames)) = self.inflight_packets.get(&tail_pn) {
            stream_frames.extend(frames.iter().filter(|f| f.is_ack_eliciting()).cloned());
        }
        self.tlp_probe_done = true;
        if stream_frames.is_empty() {
            self.recycle_frame_vec(stream_frames);
            return Vec::new();
        }
        let new_pn = self.alloc_pn();
        let mut inflight_frames = self.frame_vec();
        inflight_frames.extend(stream_frames.iter().cloned());
        let wire_bytes = frames_wire_len(&inflight_frames);
        self.insert_inflight(new_pn, now, wire_bytes, inflight_frames);
        let gid = *self.dup_group.entry(tail_pn).or_insert(tail_pn);
        self.dup_group.insert(new_pn, gid);
        vec![Packet { header: PacketHeader { cid, pn: new_pn }, frames: stream_frames }]
    }

    /// Scans `inflight_packets` for packets older than `rto`, extracts only their `Frame::Stream`s,
    /// and wraps them in new packets with fresh monotonically increasing PNs.
    pub fn collect_rto_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        rto: Duration,
    ) -> Vec<Packet> {
        self.collect_expired_retransmissions_inner(cid, now, rto, PtoMode::Rto)
    }

    fn collect_expired_retransmissions_inner(
        &mut self,
        cid: u64,
        now: Instant,
        timeout: Duration,
        mode: PtoMode,
    ) -> Vec<Packet> {
        let mut expired = std::mem::take(&mut self.scan_scratch);
        expired.clear();
        expired.extend(
            self.inflight_packets
                .iter()
                .filter(|(_, (sent_at, _, _))| now.saturating_duration_since(*sent_at) >= timeout)
                .map(|(&pn, _)| pn),
        );
        if expired.is_empty() {
            self.scan_scratch = expired;
            return Vec::new();
        }
        if matches!(mode, PtoMode::InitialProbe) {
            expired.truncate(1);
        }
        let adaptive_pto = !matches!(mode, PtoMode::Rto);
        let extra = if adaptive_pto {
            let extra = match (self.is_congested() || expired.len() > 16, self.loss_ewma) {
                (true, _) => 0,
                (false, 551..) => 3,
                (false, 351..) => 2,
                (false, l) if self.pto_backoff >= 1 || l > 180 => 1,
                _ => 0,
            };
            self.pto_backoff = self.pto_backoff.saturating_add(1).min(6);
            extra
        } else {
            0
        };
        let packets =
            self.retransmit_pns_inner(cid, &expired, now, (adaptive_pto, adaptive_pto, extra));
        expired.clear();
        self.scan_scratch = expired;
        self.tlp_probe_done |= !packets.is_empty();
        packets
    }

    fn retransmit_pns_inner(
        &mut self,
        cid: u64,
        lost_pns: &[u64],
        now: Instant,
        (adaptive, is_pto, extra): (bool, bool, usize),
    ) -> Vec<Packet> {
        if lost_pns.is_empty() {
            return Vec::new();
        }
        let mut packets = Vec::with_capacity(lost_pns.len() * (1 + extra));
        let mut seen_groups = std::mem::take(&mut self.group_scratch);
        seen_groups.clear();
        let mut entered_recovery = false;
        for &old_pn in lost_pns {
            let Some((old_sent_at, old_wire_bytes, mut frames)) = self.remove_inflight(old_pn)
            else {
                continue;
            };
            let existing_gid = self.dup_group.remove(&old_pn);
            let gid = existing_gid.unwrap_or(old_pn);
            let has_reliable = frames.iter().any(|f| f.is_ack_eliciting());
            if has_reliable && self.retx_aliases.len() < MAX_RETX_ALIASES {
                self.retx_aliases.insert(old_pn, (gid, old_sent_at, old_wire_bytes));
            }
            if let Some(g) = existing_gid
                && seen_groups.contains(&g)
            {
                self.recycle_frame_vec(frames);
                continue;
            }
            seen_groups.push(gid);
            entered_recovery |= old_pn > self.recovery_end_pn;
            frames.retain(|f| f.is_ack_eliciting());
            if frames.is_empty() {
                self.recycle_frame_vec(frames);
                continue;
            }
            let wire_bytes = frames_wire_len(&frames);
            for copy in 0..=extra {
                let new_pn = self.alloc_pn();
                let mut packet_frames = self.frame_vec();
                packet_frames.extend(frames.iter().cloned());
                let inflight_frames = if copy == extra {
                    std::mem::take(&mut frames)
                } else {
                    let mut inflight_frames = self.frame_vec();
                    inflight_frames.extend(frames.iter().cloned());
                    inflight_frames
                };
                self.insert_inflight(new_pn, now, wire_bytes, inflight_frames);
                self.dup_group.insert(new_pn, gid);
                packets.push(Packet {
                    header: PacketHeader { cid, pn: new_pn },
                    frames: packet_frames,
                });
            }
        }
        seen_groups.clear();
        self.group_scratch = seen_groups;
        if adaptive && !packets.is_empty() {
            (0..packets.len().min(16))
                .for_each(|_| self.loss_ewma = ((self.loss_ewma * 31) + 1024) >> 5);
        }
        if entered_recovery && !(adaptive && is_pto) {
            self.cwnd_bytes = if adaptive && !self.is_congested() {
                (self.cwnd_bytes * 15 / 16).max(self.min_cwnd_bytes)
            } else {
                (self.cwnd_bytes / 2).max(self.min_cwnd_bytes)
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
    queued_bytes: usize,
    fin_queued: bool,
    in_ready_queue: bool,
    recv_buf: StreamRecvBuffer,
    app_tx: Option<mpsc::UnboundedSender<Bytes>>,
    recv_end: u64,
    bytes_read: u64,
    adv_read: u64,
    sent_max_stream_data: u64,
    recv_stopped: bool,
    peer_fin_seen: bool,
    peer_max_stream_data: u64,
    peer_blocked: bool,
    stopped_by_peer: bool,
    send_budget: Option<SendBudget>,
    shared: Arc<StreamShared>,
}

impl StreamState {
    fn new(app_tx: mpsc::UnboundedSender<Bytes>, shared: Arc<StreamShared>) -> Self {
        Self {
            send_offset: 0,
            fin_sent: false,
            send_queue: VecDeque::new(),
            queued_bytes: 0,
            fin_queued: false,
            in_ready_queue: false,
            recv_buf: StreamRecvBuffer::new(),
            app_tx: Some(app_tx),
            recv_end: 0,
            bytes_read: 0,
            adv_read: 0,
            sent_max_stream_data: 0,
            recv_stopped: false,
            peer_fin_seen: false,
            peer_max_stream_data: INITIAL_PEER_STREAM_WINDOW,
            peer_blocked: false,
            stopped_by_peer: false,
            send_budget: Some(SendBudget::default()),
            shared,
        }
    }

    #[inline]
    fn enqueue_ready(&mut self, stream_id: u64, ready: &mut VecDeque<u64>) {
        if !self.in_ready_queue && (!self.send_queue.is_empty() || self.fin_queued) {
            self.in_ready_queue = true;
            ready.push_back(stream_id);
        }
    }
}

#[derive(Default)]
struct SendBudget {
    acked_offset: u64,
    written_end: u64,
    acked_ranges: BTreeMap<u64, u64>,
}

impl SendBudget {
    fn record_ack(&mut self, offset: u64, len: u64) -> u64 {
        let end = offset.saturating_add(len).min(self.written_end);
        if end <= offset || end <= self.acked_offset {
            return 0;
        }
        let (old, mut start, mut finish) = (self.acked_offset, offset.max(self.acked_offset), end);
        while let Some((&k, &re)) =
            self.acked_ranges.range(..=finish).rev().find(|&(_, &re)| re >= start)
        {
            self.acked_ranges.remove(&k);
            start = start.min(k);
            finish = finish.max(re);
        }
        if start == self.acked_offset {
            self.acked_offset = finish;
            while self.acked_ranges.first_key_value().is_some_and(|(&k, _)| k <= self.acked_offset)
            {
                if let Some((_, re)) = self.acked_ranges.pop_first() {
                    self.acked_offset = self.acked_offset.max(re);
                }
            }
        } else {
            self.acked_ranges.insert(start, finish);
        }
        self.acked_offset - old
    }
}

struct PendingTx {
    pn: u64,
    stream_id: u64,
    offset: u64,
    data: Bytes,
    header: [u8; 35],
    is_fin: bool,
}

#[derive(Debug)]
enum StreamSendOutcome {
    Frame(Frame, Option<usize>, bool),
    Blocked,
    Empty,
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
    pub cwnd_bytes: usize,
    /// Bytes currently counted against the connection send buffer budget: accepted but not yet
    /// contiguously acknowledged by the peer.
    pub send_buffered_bytes: usize,
    /// Unread bytes currently buffered inside Spate for this connection.
    ///
    /// This counts payload bytes not yet read from [`Stream`] handles; it does not include
    /// downstream application queues and does not count buffered message chunks.
    pub recv_buffered_bytes: usize,
}

#[derive(Default)]
struct ConnectionMetrics {
    pkts_sent: AtomicU64,
    pkts_recv: AtomicU64,
    bytes_sent: AtomicU64,
    bytes_recv: AtomicU64,
    retx: AtomicU64,
    migrations: AtomicU64,
    srtt_us: AtomicU64,
    cwnd_bytes: AtomicUsize,
    closed: AtomicBool,
    send_buffered: AtomicUsize,
    recv_buffered: AtomicUsize,
}

impl ConnectionMetrics {
    fn snapshot(&self) -> ConnectionStats {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        ConnectionStats {
            packets_sent: l(&self.pkts_sent),
            packets_received: l(&self.pkts_recv),
            bytes_sent: l(&self.bytes_sent),
            bytes_received: l(&self.bytes_recv),
            packets_retransmitted: l(&self.retx),
            migrations: l(&self.migrations),
            srtt_us: l(&self.srtt_us),
            cwnd_bytes: self.cwnd_bytes.load(Ordering::Relaxed),
            send_buffered_bytes: self.send_buffered.load(Ordering::Relaxed),
            recv_buffered_bytes: self.recv_buffered.load(Ordering::Relaxed),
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
        f.debug_struct("Connection").field("cid", &self.inner.cid).finish_non_exhaustive()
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
    ///
    /// Reads are a raw byte stream without application message boundaries; see [`Stream`] for
    /// framing, backpressure, and downstream queue caveats.
    pub async fn open_stream(&self, stream_id: u64) -> io::Result<Stream> {
        self.request(|reply| ConnCmd::OpenStream { stream_id, reply }).await
    }

    /// Accepts the next incoming peer-initiated stream, or returns `None` when the connection closes.
    ///
    /// Reads are a raw byte stream without application message boundaries; see [`Stream`] for
    /// framing, backpressure, and downstream queue caveats.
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
    ///
    /// This waits for peer acknowledgement, not just for handing data to the local UDP socket.
    /// Applications sending multiple messages should write them all first and call `flush` once.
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
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if `reason` exceeds [`MAX_CLOSE_REASON_LEN`] bytes
    /// (`9195` bytes), leaving the connection open. Calling `close` on an already-closed
    /// connection is idempotent and returns `Ok(())`.
    pub async fn close(&self, error_code: u16, reason: impl Into<Bytes>) -> io::Result<()> {
        let reason = reason.into();
        validate_close_reason(&reason)?;
        let (reply, rx) = oneshot::channel();
        if self.inner.cmd_tx.send(ConnCmd::Close { error_code, reason, reply }).await.is_ok()
            && let Ok(res) = rx.await
        {
            return res;
        }
        Ok(())
    }
}

pub(crate) struct ConnectionIngress {
    pub(crate) socket: Arc<UdpSocket>,
    pub(crate) listen_sockets: [Option<Arc<UdpSocket>>; 2],
    pub(crate) cur_socket_idx: u8,
    pub(crate) pkt_rx: mpsc::Receiver<PktBatch>,
    pub(crate) batch_pool: BatchPool,
}

type BuiltActor = (
    ConnectionActor,
    watch::Receiver<SocketAddr>,
    mpsc::Sender<ConnCmd>,
    mpsc::UnboundedReceiver<Stream>,
    Arc<ConnectionMetrics>,
);

pub(crate) fn spawn_connection(
    addr: (u64, SocketAddr),
    ingress: ConnectionIngress,
    config: EndpointConfig,
    flags: (bool, bool),
    budget: Arc<BudgetPool>,
) -> Connection {
    let (actor, peer_addr_rx, cmd_tx, rx, metrics) =
        ConnectionActor::build(addr, ingress, config, flags, budget);
    let inner = ConnectionInner {
        cid: addr.0,
        peer_addr_rx,
        cmd_tx,
        accept_stream_rx: tokio::sync::Mutex::new(rx),
        metrics,
        actor_handle: tokio::spawn(actor.run()),
    };
    Connection { inner: Arc::new(inner) }
}

fn sync_activity_side(
    active: &mut bool,
    idle_at: &mut Option<Instant>,
    now_active: bool,
    now: Instant,
    coalesce: Duration,
) -> i8 {
    if now_active {
        *idle_at = None;
        if !*active {
            *active = true;
            return 1;
        }
        0
    } else if *active {
        match *idle_at {
            None => *idle_at = Some(now + coalesce),
            Some(at) if now >= at => {
                *idle_at = None;
                *active = false;
                return -1;
            },
            Some(_) => {},
        }
        0
    } else {
        0
    }
}

struct ConnectionActor {
    cid: u64,
    socket: Arc<UdpSocket>,
    listen_sockets: [Option<Arc<UdpSocket>>; 2],
    cur_socket_idx: u8,
    peer_addr: SocketAddr,
    peer_sockaddr: SockAddr,
    peer_addr_tx: watch::Sender<SocketAddr>,
    pkt_rx: mpsc::Receiver<PktBatch>,
    batch_pool: BatchPool,
    cmd_rx: mpsc::Receiver<ConnCmd>,
    write_tx: mpsc::Sender<StreamWriteCmd>,
    write_rx: mpsc::Receiver<StreamWriteCmd>,
    accept_stream_tx: mpsc::UnboundedSender<Stream>,
    reliability: ReliabilityState,
    streams: FxHashMap<u64, StreamState>,
    closed_streams: FxHashSet<u64>,
    send_buf: BytesMut,
    merge_slab: BytesMut,
    tx_batch: Vec<PendingTx>,
    eof_scratch: Vec<u64>,
    recv_rx: RxSlab,
    own_socket: bool,
    flush_waiters: Vec<oneshot::Sender<io::Result<()>>>,
    metrics: Arc<ConnectionMetrics>,
    last_activity: Instant,
    pmtu: PmtuState,
    ready_send_streams: VecDeque<u64>,
    pending_max_stream_data: BTreeSet<u64>,
    pending_stop_sending: BTreeSet<u64>,
    pending_max_data: bool,
    sent_max_data: u64,
    conn_adv_read: u64,
    conn_bytes_recvd: u64,
    conn_bytes_read: u64,
    conn_unread_bytes: usize,
    conn_ooo_bytes: usize,
    conn_data_sent: u64,
    peer_max_data: u64,
    blocked_send_streams: BTreeSet<u64>,
    flow_probe_at: Option<Instant>,
    flow_probe_backoff: Duration,
    conn_flow: Arc<ConnFlowShared>,
    orphan_budgets: FxHashMap<u64, SendBudget>,
    send_buffered_bytes: usize,
    send_active: bool,
    recv_active: bool,
    send_idle_at: Option<Instant>,
    recv_idle_at: Option<Instant>,
    send_auto_tune: AutoTuneWindow,
    recv_auto_tune: AutoTuneWindow,
    active_recv_streams: usize,
    recv_conn_window: u64,
    budget_pool: Arc<BudgetPool>,
    budget_rx: watch::Receiver<BudgetSnapshot>,
    stream_send_limit: usize,
    retired_recv_credits: FxHashMap<u64, (Arc<StreamShared>, usize)>,
    pacer: BytePacer,
    config: EndpointConfig,
    is_server: bool,
    is_connected: bool,
}

impl Drop for ConnectionActor {
    fn drop(&mut self) {
        self.terminate_actor();
        self.budget_pool.set_active(
            if self.send_active { -1 } else { 0 },
            if self.recv_active { -1 } else { 0 },
        );
    }
}

impl ConnectionActor {
    fn build(
        (cid, peer_addr): (u64, SocketAddr),
        ingress: ConnectionIngress,
        config: EndpointConfig,
        (is_server, is_connected): (bool, bool),
        budget_pool: Arc<BudgetPool>,
    ) -> BuiltActor {
        let ConnectionIngress { socket, listen_sockets, cur_socket_idx, pkt_rx, batch_pool } =
            ingress;
        let (peer_addr_tx, peer_addr_rx) = watch::channel(peer_addr);
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (write_tx, write_rx) = mpsc::channel(WRITE_CHANNEL_CAPACITY);
        let (accept_stream_tx, accept_stream_rx) = mpsc::unbounded_channel();
        let metrics = Arc::new(ConnectionMetrics::default());
        let now = Instant::now();
        let initial_send_limit =
            config.max_send_buffer_bytes.map_or(SEND_CONN_FLOOR, |c| SEND_CONN_FLOOR.min(c)).max(1);
        let initial_recv_window =
            config.max_conn_recv_bytes.map_or(RECV_CONN_FLOOR, |c| RECV_CONN_FLOOR.min(c)).max(1)
                as u64;
        let initial_max_cwnd = config.max_inflight_bytes.unwrap_or(AUTO_TUNE_BASE_BYTES);
        let reliability = ReliabilityState::new(
            config.initial_cwnd_bytes,
            config.min_cwnd_bytes,
            initial_max_cwnd,
            config.fast_loss_threshold,
        );
        metrics.cwnd_bytes.store(reliability.cwnd_bytes(), Ordering::Relaxed);
        let budget_rx = budget_pool.subscribe();
        let actor = Self {
            cid,
            socket,
            listen_sockets,
            cur_socket_idx,
            peer_addr,
            peer_sockaddr: SockAddr::from(peer_addr),
            peer_addr_tx,
            pkt_rx,
            batch_pool,
            cmd_rx,
            write_tx,
            write_rx,
            accept_stream_tx,
            reliability,
            streams: FxHashMap::default(),
            closed_streams: FxHashSet::default(),
            send_buf: BytesMut::new(),
            merge_slab: BytesMut::new(),
            tx_batch: Vec::new(),
            eof_scratch: Vec::new(),
            recv_rx: RxSlab::new(),
            own_socket: false,
            flush_waiters: Vec::new(),
            metrics: metrics.clone(),
            last_activity: now,
            pmtu: PmtuState::new(config.max_chunk_size),
            ready_send_streams: VecDeque::new(),
            pending_max_stream_data: BTreeSet::new(),
            pending_stop_sending: BTreeSet::new(),
            pending_max_data: true,
            sent_max_data: 0,
            conn_adv_read: 0,
            conn_bytes_recvd: 0,
            conn_bytes_read: 0,
            conn_unread_bytes: 0,
            conn_ooo_bytes: 0,
            conn_data_sent: 0,
            peer_max_data: INITIAL_PEER_CONN_WINDOW,
            blocked_send_streams: BTreeSet::new(),
            flow_probe_at: None,
            flow_probe_backoff: Duration::ZERO,
            conn_flow: ConnFlowShared::new(initial_send_limit),
            orphan_budgets: FxHashMap::default(),
            send_buffered_bytes: 0,
            send_active: false,
            recv_active: false,
            send_idle_at: None,
            recv_idle_at: None,
            send_auto_tune: AutoTuneWindow::new(now),
            recv_auto_tune: AutoTuneWindow::new(now),
            active_recv_streams: 0,
            recv_conn_window: initial_recv_window,
            budget_pool,
            budget_rx,
            stream_send_limit: stream_send_limit(initial_send_limit, 0),
            retired_recv_credits: FxHashMap::default(),
            pacer: BytePacer::new(now),
            config,
            is_server,
            is_connected,
        };
        (actor, peer_addr_rx, cmd_tx, accept_stream_rx, metrics)
    }

    #[inline]
    fn can_send_more(&self) -> bool {
        self.reliability.can_send()
    }

    #[inline]
    fn can_pace_send(&mut self, now: Instant) -> bool {
        self.reliability.inflight_bytes() == 0
            || self.pacer.ready(now, self.reliability.srtt(), self.reliability.cwnd_bytes())
    }

    #[inline]
    fn pacing_deadline(&mut self, now: Instant) -> Option<Instant> {
        if self.ready_send_streams.is_empty() || !self.can_send_more() {
            return None;
        }
        self.pacer.next_ready_at(now, self.reliability.srtt(), self.reliability.cwnd_bytes())
    }

    fn sync_flow_metrics(&self) {
        self.metrics.send_buffered.store(self.send_buffered_bytes, Ordering::Relaxed);
        self.metrics.recv_buffered.store(self.conn_unread_bytes, Ordering::Relaxed);
    }

    fn release_conn_budget(&self, bytes: usize) {
        if bytes > 0 && !self.conn_flow.conn_budget.is_closed() {
            self.conn_flow.conn_budget.release(bytes);
        }
    }

    fn recv_stream_window(&self, active_streams: usize) -> u64 {
        let floor = (RECV_STREAM_FLOOR as u64).min(self.recv_conn_window.max(1));
        let share = self.recv_conn_window / (active_streams.max(1) as u64);
        share.max(floor).max(1)
    }

    fn refresh_recv_advertisements(&mut self) {
        let conn_window = self.recv_conn_window;
        let conn_threshold = (conn_window / 8).max(1);
        let new_conn_limit = self.conn_bytes_read.saturating_add(conn_window);
        if new_conn_limit > self.sent_max_data
            && (self.conn_bytes_recvd >= self.sent_max_data
                || self.conn_bytes_read.saturating_sub(self.conn_adv_read) >= conn_threshold)
        {
            self.pending_max_data = true;
        }
        let stream_window = self.recv_stream_window(self.active_recv_streams);
        let stream_threshold = (stream_window / 8).max(1);
        for (&stream_id, state) in &self.streams {
            if !state.recv_stopped
                && state.bytes_read.saturating_add(stream_window) > state.sent_max_stream_data
                && (state.recv_end >= state.sent_max_stream_data
                    || state.bytes_read.saturating_sub(state.adv_read) >= stream_threshold)
            {
                self.pending_max_stream_data.insert(stream_id);
            }
        }
    }

    fn credit_connection_window(&mut self, freed: u64) {
        if freed == 0 {
            return;
        }
        let now = Instant::now();
        self.conn_bytes_read = self.conn_bytes_read.saturating_add(freed);
        self.conn_unread_bytes = self.conn_unread_bytes.saturating_sub(freed as usize);
        let recv_share = self.recv_pool_share();
        let expanded = self.recv_auto_tune.record_progress(
            freed as usize,
            now,
            self.reliability.srtt(),
            recv_share,
        );
        let decayed = self.recv_auto_tune.maybe_decay(now, self.reliability.srtt());
        if expanded || decayed {
            self.apply_budget_snapshot();
        }
        self.refresh_recv_advertisements();
        self.sync_flow_metrics();
    }

    fn pop_pending_control_frame(&mut self) -> Option<Frame> {
        loop {
            if let Some(stream_id) = self.pending_max_stream_data.pop_first() {
                let window = self.recv_stream_window(self.active_recv_streams);
                if let Some(state) = self.streams.get_mut(&stream_id) {
                    let limit =
                        state.sent_max_stream_data.max(state.bytes_read.saturating_add(window));
                    state.sent_max_stream_data = limit;
                    state.adv_read = state.bytes_read;
                    return Some(Frame::MaxStreamData { stream_id, max_offset: limit });
                }
                continue;
            }
            if let Some(stream_id) = self.pending_stop_sending.pop_first() {
                return Some(Frame::StopSending { stream_id });
            }
            if self.pending_max_data {
                self.pending_max_data = false;
                let limit = self
                    .sent_max_data
                    .max(self.conn_bytes_read.saturating_add(self.recv_conn_window));
                self.sent_max_data = limit;
                self.conn_adv_read = self.conn_bytes_read;
                return Some(Frame::MaxData { max_offset: limit });
            }
            return None;
        }
    }

    async fn flush_control_frames(&mut self, now: Instant) {
        if self.pending_max_stream_data.is_empty()
            && self.pending_stop_sending.is_empty()
            && !self.pending_max_data
        {
            return;
        }
        let budget = (19 + self.pmtu.chunk_size.max(1)).min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN);
        let mut frames = self.reliability.frame_vec();
        let mut used = 0usize;
        while let Some(frame) = self.pop_pending_control_frame() {
            let len = frame.encoded_len();
            if !frames.is_empty() && used + len > budget {
                let batch = std::mem::replace(&mut frames, self.reliability.frame_vec());
                self.emit_control_batch(batch, now).await;
                used = 0;
            }
            used += len;
            frames.push(frame);
        }
        if frames.is_empty() {
            self.reliability.recycle_frame_vec(frames);
        } else {
            self.emit_control_batch(frames, now).await;
        }
    }

    async fn emit_control_batch(&mut self, frames: Vec<Frame>, now: Instant) {
        let pn = self.reliability.alloc_pn();
        if self.filter_allows_pkt(pn, &frames, &[]) {
            let mut wire = [0u8; MAX_DATAGRAM_SIZE];
            wire[..8].copy_from_slice(&self.cid.to_be_bytes());
            wire[8..16].copy_from_slice(&pn.to_be_bytes());
            let mut pos = 16usize;
            for ctrl in &frames {
                pos += ctrl.put_control_wire(&mut wire[pos..]);
            }
            self.send_slice_raw(&wire[..pos], now, true).await;
        }
        self.reliability.on_packet_sent(pn, now, frames);
    }

    fn process_stream_credits(&mut self) {
        self.conn_flow.credits_dirty.store(false, Ordering::Release);
        let mut freed_total: u64 = 0;
        let mut became_idle = 0usize;
        for state in self.streams.values_mut() {
            if state.recv_stopped {
                continue;
            }
            let pending = state.shared.read_credits.swap(0, Ordering::AcqRel);
            if pending == 0 {
                continue;
            }
            let before_unread = state.recv_end.saturating_sub(state.bytes_read);
            state.bytes_read = state.bytes_read.saturating_add(pending);
            let after_unread = state.recv_end.saturating_sub(state.bytes_read);
            if before_unread > 0 && after_unread == 0 {
                became_idle += 1;
            }
            freed_total = freed_total.saturating_add(pending);
        }
        self.active_recv_streams = self.active_recv_streams.saturating_sub(became_idle);
        if !self.retired_recv_credits.is_empty() {
            freed_total = freed_total.saturating_add(self.reap_retired_credits());
        }
        self.credit_connection_window(freed_total);
    }

    fn reap_retired_credits(&mut self) -> u64 {
        let (mut freed, mut became_idle) = (0u64, 0usize);
        self.retired_recv_credits.retain(|_, (shared, unread)| {
            let pending = shared.read_credits.swap(0, Ordering::AcqRel) as usize;
            let mut released = pending.min(*unread);
            *unread -= released;
            if shared.handle_dropped.load(Ordering::Acquire) > 0 {
                released = released.saturating_add(*unread);
                *unread = 0;
            }
            freed = freed.saturating_add(released as u64);
            became_idle += usize::from(*unread == 0);
            *unread > 0
        });
        self.active_recv_streams = self.active_recv_streams.saturating_sub(became_idle);
        freed
    }

    fn process_dropped_streams(&mut self) {
        self.drain_write_cmds(None);
        let chan_empty = self.write_rx.is_empty();
        let ids: Vec<u64> = self
            .streams
            .iter()
            .filter_map(|(&id, state)| {
                let ds = state.shared.handle_dropped.load(Ordering::Acquire);
                (ds > 0
                    && (!state.recv_stopped || (ds == 2 && !state.fin_sent && !state.fin_queued)))
                    .then_some(id)
            })
            .collect();
        let mut deferred = false;
        for stream_id in ids {
            deferred |= self.stop_receiving_stream(stream_id, chan_empty);
            self.retire_if_done(stream_id);
        }
        if deferred {
            self.conn_flow.dropped_dirty.store(true, Ordering::Release);
        }
        if !self.retired_recv_credits.is_empty() {
            self.process_stream_credits();
        }
        self.update_stream_limits();
    }

    fn stop_receiving_stream(&mut self, stream_id: u64, chan_empty: bool) -> bool {
        let Some(state) = self.streams.get_mut(&stream_id) else {
            return false;
        };
        let ds = state.shared.handle_dropped.load(Ordering::Acquire);
        let mut unread = 0usize;
        if !state.recv_stopped {
            unread = state.recv_end.saturating_sub(state.bytes_read) as usize;
            self.active_recv_streams =
                self.active_recv_streams.saturating_sub(usize::from(unread > 0));
            state.bytes_read = state.recv_end;
            state.recv_stopped = true;
            let cleared_ooo = state.recv_buf.ooo_bytes();
            state.recv_buf.clear();
            state.app_tx = None;
            self.conn_ooo_bytes = self.conn_ooo_bytes.saturating_sub(cleared_ooo);
            self.pending_max_stream_data.remove(&stream_id);
            self.pending_stop_sending.insert(stream_id);
        }
        let mut deferred = false;
        if ds == 2 && !state.fin_sent && !state.fin_queued {
            if chan_empty {
                state.fin_queued = true;
                state.enqueue_ready(stream_id, &mut self.ready_send_streams);
                state.shared.handle_dropped.store(1, Ordering::Release);
            } else {
                deferred = true;
            }
        }
        self.credit_connection_window(unread as u64);
        deferred
    }

    fn record_stream_ack(&mut self, stream_id: u64, offset: u64, len: u64) -> usize {
        if let Some(state) = self.streams.get_mut(&stream_id) {
            return state
                .send_budget
                .as_mut()
                .map_or(0, |budget| budget.record_ack(offset, len) as usize);
        }
        if let Some(budget) = self.orphan_budgets.get_mut(&stream_id) {
            let delta = budget.record_ack(offset, len) as usize;
            if budget.acked_offset >= budget.written_end {
                self.orphan_budgets.remove(&stream_id);
            }
            return delta;
        }
        0
    }

    fn release_acked_send_budget(&mut self) {
        let mut acked = std::mem::take(&mut self.reliability.acked_stream_data);
        if acked.is_empty() {
            self.reliability.acked_stream_data = acked;
            return;
        }
        acked.sort_unstable_by_key(|&(sid, off, _)| (sid, off));
        let (mut freed_total, mut cur) = (0usize, None::<(u64, usize)>);
        let flush_sid = |streams: &FxHashMap<u64, StreamState>, (sid, delta): (u64, usize)| {
            if delta > 0
                && let Some(st) = streams.get(&sid)
                && !st.shared.budget.is_closed()
            {
                st.shared.release_stream(delta);
            }
        };
        for &(sid, off, len) in &acked {
            let delta = self.record_stream_ack(sid, off, len);
            freed_total += delta;
            match &mut cur {
                Some((csid, acc)) if *csid == sid => *acc += delta,
                Some(prev) => {
                    flush_sid(&self.streams, *prev);
                    *prev = (sid, delta);
                },
                None => cur = Some((sid, delta)),
            }
        }
        if let Some(last) = cur {
            flush_sid(&self.streams, last);
        }
        acked.clear();
        self.reliability.acked_stream_data = acked;
        if freed_total > 0 {
            self.release_conn_budget(freed_total);
            self.send_buffered_bytes = self.send_buffered_bytes.saturating_sub(freed_total);
            let send_share = self.send_pool_share();
            if self.send_auto_tune.record_progress(
                freed_total,
                Instant::now(),
                self.reliability.srtt(),
                send_share,
            ) {
                self.apply_budget_snapshot();
            }
            self.update_stream_limits();
            self.sync_flow_metrics();
        }
    }

    fn handle_max_stream_data(&mut self, stream_id: u64, max_offset: u64) {
        let Some(state) = self.streams.get_mut(&stream_id) else {
            return;
        };
        if max_offset <= state.peer_max_stream_data {
            return;
        }
        state.peer_max_stream_data = max_offset;
        if state.peer_blocked {
            state.peer_blocked = false;
            self.blocked_send_streams.remove(&stream_id);
            state.enqueue_ready(stream_id, &mut self.ready_send_streams);
        }
        self.sync_flow_probe(None, true);
    }

    fn handle_max_data(&mut self, max_offset: u64) {
        if max_offset <= self.peer_max_data {
            return;
        }
        self.peer_max_data = max_offset;
        let (streams, ready) = (&mut self.streams, &mut self.ready_send_streams);
        self.blocked_send_streams.retain(|&stream_id| {
            let Some(state) = streams.get_mut(&stream_id) else {
                return false;
            };
            if state.peer_max_stream_data <= state.send_offset {
                return true;
            }
            state.peer_blocked = false;
            state.enqueue_ready(stream_id, ready);
            false
        });
        self.sync_flow_probe(None, true);
    }

    fn handle_stop_sending(&mut self, stream_id: u64) {
        let Some(state) = self.streams.get_mut(&stream_id) else {
            return;
        };
        if state.stopped_by_peer {
            return;
        }
        state.stopped_by_peer = true;
        state.shared.stopped.store(true, Ordering::Release);
        state.shared.close_stream_budget();
        state.send_queue.clear();
        state.queued_bytes = 0;
        state.peer_blocked = false;
        state.fin_queued = false;
        state.fin_sent = true;
        state.in_ready_queue = false;
        let remaining =
            state.send_budget.take().map_or(0, |b| b.written_end.saturating_sub(b.acked_offset))
                as usize;
        self.ready_send_streams.retain(|&id| id != stream_id);
        self.blocked_send_streams.remove(&stream_id);
        if remaining > 0 {
            self.release_conn_budget(remaining);
            self.send_buffered_bytes = self.send_buffered_bytes.saturating_sub(remaining);
        }
        self.update_stream_limits();
        self.sync_flow_metrics();
        self.sync_flow_probe(None, false);
    }

    fn handle_window_probe(&mut self, stream_id: u64) {
        self.process_stream_credits();
        if self.streams.contains_key(&stream_id) {
            self.pending_max_stream_data.insert(stream_id);
        }
        self.pending_max_data = true;
    }

    fn sync_flow_probe(&mut self, now: Option<Instant>, reset: bool) {
        if self.blocked_send_streams.is_empty() {
            self.flow_probe_at = None;
            self.flow_probe_backoff = Duration::ZERO;
        } else if reset || self.flow_probe_at.is_none() {
            let initial = self
                .reliability
                .pto_timeout(self.config.rto, self.config.ack_delay)
                .min(FLOW_PROBE_MAX_BACKOFF);
            self.flow_probe_backoff = initial;
            self.flow_probe_at = Some(now.unwrap_or_else(Instant::now) + initial);
        }
    }

    async fn send_flow_probe(&mut self, now: Instant) {
        let Some(stream_id) = self.blocked_send_streams.iter().next().copied() else {
            self.sync_flow_probe(None, false);
            return;
        };
        self.emit_single_frame(Frame::WindowProbe { stream_id }, now, false).await;
        let next = self
            .flow_probe_backoff
            .saturating_mul(2)
            .min(FLOW_PROBE_MAX_BACKOFF)
            .max(Duration::from_millis(1));
        self.flow_probe_backoff = next;
        self.flow_probe_at = Some(now + next);
    }

    async fn handle_pkt_batch(&mut self, batch: PktBatch, ack_timer_armed: &mut bool) -> bool {
        let mut eof_streams = std::mem::take(&mut self.eof_scratch);
        eof_streams.clear();
        let (mut saw_ooo, mut saw_ack, mut peer_closed, mut pending, mut handled) =
            (false, false, false, Some(batch), 0usize);
        let (mut recv_pkts, mut recv_bytes) = (0u64, 0u64);
        let now = Instant::now();
        while handled < 128
            && let Some(mut batch) = pending.take().or_else(|| self.pkt_rx.try_recv().ok())
        {
            for inbound in batch.drain(..) {
                let (ooo, closed, ack, valid) =
                    self.handle_incoming_datagram(inbound, &mut eof_streams, now);
                recv_pkts += u64::from(valid > 0);
                recv_bytes += valid as u64;
                saw_ooo |= ooo;
                saw_ack |= ack;
                handled += 1;
                if closed {
                    peer_closed = true;
                    break;
                }
            }
            recycle_pkt_batch(&self.batch_pool, batch);
            if peer_closed {
                break;
            }
        }
        if recv_pkts > 0 {
            self.metrics.pkts_recv.fetch_add(recv_pkts, Ordering::Relaxed);
            self.metrics.bytes_recv.fetch_add(recv_bytes, Ordering::Relaxed);
        }
        if peer_closed {
            self.terminate_actor();
        } else {
            if saw_ack {
                self.finish_batch_acks(now).await;
            }
            if !eof_streams.is_empty()
                || saw_ooo
                || self.conn_ooo_bytes > 0
                || self.reliability.pending_ack_count() >= self.config.ack_batch_threshold
            {
                self.flush_pending_acks(now).await;
                *ack_timer_armed = false;
            }
        }
        for &sid in &eof_streams {
            self.retire_if_done(sid);
        }
        eof_streams.clear();
        self.eof_scratch = eof_streams;
        self.flush_control_frames(now).await;
        self.sync_flow_metrics();
        self.sync_reliability_metrics();
        self.maybe_notify_flush_waiters();
        peer_closed
    }

    async fn handle_loss_timer(&mut self) -> bool {
        let now = Instant::now();
        if let Some(deadline) = self.flow_probe_at
            && now >= deadline
        {
            self.send_flow_probe(now).await;
        }
        if let Some(timeout) = self.config.idle_timeout
            && now.saturating_duration_since(self.last_activity) >= timeout
        {
            self.terminate_actor();
            return true;
        }
        if self.reliability.inflight_len() > 0 {
            let ack_delay = self.config.ack_delay;
            let pto = self.reliability.pto_timeout(self.config.rto, ack_delay);
            let mode = if self.reliability.srtt().is_none() {
                PtoMode::InitialProbe
            } else {
                PtoMode::Adaptive
            };
            let retransmit =
                self.reliability.collect_expired_retransmissions_inner(self.cid, now, pto, mode);
            let pkts = if retransmit.is_empty() {
                self.reliability.collect_tail_probe(self.cid, now, ack_delay)
            } else {
                retransmit
            };
            self.send_retransmissions_batch(pkts, now).await;
            self.sync_reliability_metrics();
        }
        false
    }

    fn drain_write_cmds(&mut self, first: Option<StreamWriteCmd>) {
        let mut any = first.is_some_and(|cmd| self.enqueue_write_cmd_inner(cmd));
        while let Ok(write_cmd) = self.write_rx.try_recv() {
            any |= self.enqueue_write_cmd_inner(write_cmd);
        }
        if any {
            self.update_stream_limits();
            self.sync_flow_metrics();
        }
    }

    fn process_stream_signals(&mut self) -> bool {
        let credits = self.conn_flow.credits_dirty.swap(false, Ordering::AcqRel);
        if credits {
            self.process_stream_credits();
        }
        let dropped = self.conn_flow.dropped_dirty.swap(false, Ordering::AcqRel);
        if dropped {
            self.process_dropped_streams();
        }
        if credits || dropped {
            self.sync_flow_metrics();
        }
        credits || dropped
    }

    async fn drain_cmds(&mut self, first: Option<ConnCmd>) -> (bool, usize) {
        let (mut cur, mut opened) = (first, 0usize);
        while let Some(cmd) = cur.take().or_else(|| self.cmd_rx.try_recv().ok()) {
            opened += usize::from(matches!(cmd, ConnCmd::OpenStream { .. }));
            if self.handle_cmd(cmd).await {
                return (true, opened);
            }
        }
        (false, opened)
    }

    async fn run(mut self) {
        let ack_delay = self.config.ack_delay;
        let ack_timer = time::sleep(ack_delay);
        tokio::pin!(ack_timer);
        let mut ack_timer_armed = false;
        let loss_timer = time::sleep(Duration::from_secs(3600));
        tokio::pin!(loss_timer);
        let mut armed_loss_deadline: Option<Instant> = None;
        let mut budget_rx = self.budget_rx.clone();
        let conn_flow = self.conn_flow.clone();

        loop {
            while let Ok(batch) = self.pkt_rx.try_recv() {
                if self.handle_pkt_batch(batch, &mut ack_timer_armed).await {
                    return;
                }
            }
            if self.drain_cmds(None).await.0 {
                return;
            }
            self.drain_write_cmds(None);
            self.process_stream_signals();
            let send_now = Instant::now();
            if !self.ready_send_streams.is_empty()
                && self.can_send_more()
                && self.can_pace_send(send_now)
            {
                self.drain_ready_streams(send_now, 32).await;
                self.sync_reliability_metrics();
                self.maybe_notify_flush_waiters();
            }
            let now = Instant::now();
            self.maybe_sync_budget_activity();
            self.maybe_decay_auto_tune(now);
            self.flush_control_frames(now).await;
            self.sync_flow_probe(Some(now), false);

            ack_timer_armed &= self.reliability.has_pending_acks();
            if self.reliability.has_pending_acks() && !ack_timer_armed {
                ack_timer.as_mut().reset(time::Instant::from_std(now + ack_delay));
                ack_timer_armed = true;
            }

            let ack_delay = self.config.ack_delay;
            let pacing_deadline = self.pacing_deadline(now);
            let pto_deadline =
                self.reliability.inflight_packets.first_key_value().map(|(_, (t, _, _))| {
                    *t + self.reliability.pto_timeout(self.config.rto, ack_delay)
                });
            let tlp_deadline = if self.reliability.tlp_probe_done {
                None
            } else {
                self.reliability.tlp_timeout(ack_delay).and_then(|tlp| {
                    self.reliability
                        .inflight_packets
                        .last_key_value()
                        .map(|(_, (t, _, _))| *t + tlp)
                })
            };
            let next_deadline = pacing_deadline
                .into_iter()
                .chain(pto_deadline)
                .chain(tlp_deadline)
                .chain(self.config.idle_timeout.map(|t| self.last_activity + t))
                .chain(self.flow_probe_at)
                .chain(self.send_idle_at)
                .chain(self.recv_idle_at)
                .chain(self.send_auto_tune.next_decay_at())
                .chain(self.recv_auto_tune.next_decay_at())
                .min();
            if let Some(d) = next_deadline
                && armed_loss_deadline
                    .is_none_or(|a| a.saturating_duration_since(d) > Duration::from_micros(100))
            {
                loss_timer
                    .as_mut()
                    .reset(time::Instant::from_std(now + d.saturating_duration_since(now)));
            }
            armed_loss_deadline = next_deadline;

            let notified = conn_flow.credit_notify.notified();
            tokio::pin!(notified);

            tokio::select! {
                biased;

                maybe_batch = self.pkt_rx.recv() => {
                    let Some(batch) = maybe_batch else {
                        self.terminate_actor();
                        break;
                    };
                    if self.handle_pkt_batch(batch, &mut ack_timer_armed).await { break; }
                }
                recv_res = recv_datagram_into_slab(
                    &self.socket,
                    &mut self.recv_rx.slab,
                    self.is_connected.then_some(self.peer_addr),
                ), if self.own_socket => {
                    let Ok(src_addr) = recv_res else {
                        self.own_socket = false;
                        continue;
                    };
                    let batch = self.collect_own_batch(src_addr);
                    if !batch.is_empty() && self.handle_pkt_batch(batch, &mut ack_timer_armed).await {
                        break;
                    }
                }
                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else { break; };
                    let (stop, opened) = self.drain_cmds(Some(cmd)).await;
                    if stop { break; }
                    if opened >= 2 { tokio::task::yield_now().await; }
                }
                _ = &mut ack_timer, if ack_timer_armed => {
                    self.flush_pending_acks(Instant::now()).await;
                    ack_timer_armed = false;
                }
                _ = &mut loss_timer, if armed_loss_deadline.is_some() => {
                    armed_loss_deadline = None;
                    if self.handle_loss_timer().await { break; }
                }
                Some(write_cmd) = self.write_rx.recv() => {
                    self.drain_write_cmds(Some(write_cmd));
                }
                changed = budget_rx.changed() => {
                    if changed.is_ok() {
                        self.apply_budget_snapshot();
                        self.flush_control_frames(Instant::now()).await;
                    }
                }
                _ = &mut notified => {
                    self.drain_write_cmds(None);
                    if self.process_stream_signals() {
                        self.flush_control_frames(Instant::now()).await;
                    }
                }
                _ = tokio::task::yield_now(), if !self.ready_send_streams.is_empty() && self.can_send_more() && pacing_deadline.is_none() => {}
            }
        }
    }

    fn collect_own_batch(&mut self, src_addr: SocketAddr) -> PktBatch {
        let cid_bytes = self.cid.to_be_bytes();
        let socket = self.socket.clone();
        let connected = self.is_connected;
        let mut batch = take_pkt_batch(&self.batch_pool);
        drain_slab_burst(
            &socket,
            &mut self.recv_rx,
            connected.then_some(self.peer_addr),
            src_addr,
            |addr, dg| {
                if dg.len() >= PACKET_HEADER_LEN && dg[..8] == cid_bytes {
                    batch.push(InboundDatagram {
                        src_addr: addr,
                        socket_idx: OWN_SOCKET_IDX,
                        connected,
                        datagram: dg,
                    });
                }
            },
        );
        batch
    }

    async fn handle_cmd(&mut self, cmd: ConnCmd) -> bool {
        match cmd {
            ConnCmd::OpenStream { stream_id, reply } => {
                let res = if self.streams.contains_key(&stream_id)
                    || self.closed_streams.contains(&stream_id)
                {
                    Err(io::Error::new(io::ErrorKind::AlreadyExists, "stream already exists"))
                } else if self.streams.len() >= self.config.max_concurrent_streams {
                    Err(io::Error::other("max concurrent streams exceeded"))
                } else {
                    Ok(self.add_stream(stream_id))
                };
                let _ = reply.send(res);
            },
            ConnCmd::MigrateSocket { new_socket, reply } => {
                self.is_connected = new_socket.connect(self.peer_addr).await.is_ok();
                self.own_socket = true;
                self.socket = new_socket;
                self.pmtu.reset(self.config.max_chunk_size);
                let _ = reply.send(Ok(()));
            },
            ConnCmd::Flush { reply } => {
                if self.is_flushed() {
                    let _ = reply.send(Ok(()));
                } else {
                    self.flush_waiters.push(reply);
                }
            },
            ConnCmd::Close { error_code, reason, reply } => {
                let res =
                    Box::pin(self.send_close_packet(error_code, reason, Instant::now())).await;
                let ok = res.is_ok();
                if ok {
                    self.terminate_actor();
                }
                let _ = reply.send(res);
                return ok;
            },
        }
        false
    }

    fn update_stream_limits(&mut self) {
        let limit =
            stream_send_limit(self.conn_flow.conn_budget.limit(), self.conn_flow.active_streams());
        if limit != self.stream_send_limit {
            self.stream_send_limit = limit;
            for state in self.streams.values() {
                state.shared.budget.set_limit(limit);
            }
        }
    }

    fn send_pool_share(&self) -> usize {
        let s = self.budget_pool.snapshot();
        conn_pool_share(
            self.send_active,
            (s.send_pool, s.send_active_conns, s.single_conn_ratio),
            SEND_CONN_FLOOR,
            self.config.max_send_buffer_bytes,
        )
    }

    fn recv_pool_share(&self) -> usize {
        let s = self.budget_pool.snapshot();
        conn_pool_share(
            self.recv_active,
            (s.recv_pool, s.recv_active_conns, s.single_conn_ratio),
            RECV_CONN_FLOOR,
            self.config.max_conn_recv_bytes,
        )
    }

    fn maybe_decay_auto_tune(&mut self, now: Instant) {
        let srtt = self.reliability.srtt();
        let decayed =
            self.send_auto_tune.maybe_decay(now, srtt) | self.recv_auto_tune.maybe_decay(now, srtt);
        if decayed {
            self.apply_budget_snapshot();
        }
    }

    fn apply_budget_snapshot(&mut self) {
        let send_share = self.send_pool_share();
        if self.send_active {
            self.send_auto_tune.clamp_to_share(send_share);
        }
        let send_limit = if self.send_active {
            send_share.min(self.send_auto_tune.target()).max(1)
        } else {
            send_share
        };
        self.conn_flow.conn_budget.set_limit(send_limit);
        let max_cwnd = match self.config.max_inflight_bytes {
            Some(cap) => cap,
            None if self.send_active => send_limit,
            None => send_limit.max(AUTO_TUNE_BASE_BYTES),
        };
        self.reliability.set_max_cwnd_bytes(max_cwnd);

        let recv_share = self.recv_pool_share();
        if self.recv_active {
            self.recv_auto_tune.clamp_to_share(recv_share);
        }
        let recv_window = if self.recv_active {
            recv_share.min(self.recv_auto_tune.target()).max(1)
        } else {
            recv_share
        } as u64;
        let changed = self.recv_conn_window != recv_window;
        self.recv_conn_window = recv_window;
        self.update_stream_limits();
        if changed {
            self.refresh_recv_advertisements();
        }
    }

    fn maybe_sync_budget_activity(&mut self) {
        let now = Instant::now();
        let conn_budget = &self.conn_flow.conn_budget;
        let send_now = !conn_budget.is_closed() && conn_budget.used() > 0;
        let recv_now = self.conn_unread_bytes > 0;
        let coalesce = idle_coalesce_delay(self.reliability.srtt());
        let send_delta = sync_activity_side(
            &mut self.send_active,
            &mut self.send_idle_at,
            send_now,
            now,
            coalesce,
        );
        let recv_delta = sync_activity_side(
            &mut self.recv_active,
            &mut self.recv_idle_at,
            recv_now,
            now,
            coalesce,
        );
        if send_delta != 0 || recv_delta != 0 {
            self.budget_pool.set_active(send_delta, recv_delta);
            self.apply_budget_snapshot();
        }
    }

    fn add_stream(&mut self, stream_id: u64) -> Stream {
        let (app_tx, app_rx) = mpsc::unbounded_channel();
        self.update_stream_limits();
        let shared = StreamShared::new(self.stream_send_limit, self.conn_flow.clone());
        self.streams.insert(stream_id, StreamState::new(app_tx, shared.clone()));
        self.pending_max_stream_data.insert(stream_id);
        Stream::new(stream_id, app_rx, self.write_tx.clone(), shared)
    }

    fn update_peer_route(&mut self, socket_idx: u8, connected: bool, src_addr: SocketAddr) {
        if !self.own_socket {
            if socket_idx != self.cur_socket_idx
                && let Some(Some(sock)) = self.listen_sockets.get(socket_idx as usize)
            {
                self.socket = sock.clone();
                self.cur_socket_idx = socket_idx;
            }
            self.is_connected = connected;
        }
        if src_addr != self.peer_addr {
            let old_addr = self.peer_addr;
            self.peer_addr = src_addr;
            self.peer_sockaddr = SockAddr::from(src_addr);
            let _ = self.peer_addr_tx.send(src_addr);
            self.metrics.migrations.fetch_add(1, Ordering::Relaxed);
            self.pmtu.reset(self.config.max_chunk_size);
            if self.is_server && self.config.log_migrations {
                println!("Client migration detected! CID={} {old_addr} -> {src_addr}", self.cid);
            }
        }
    }

    fn retire_ack_bytes(&mut self, buf: &mut Bytes, now: Instant) {
        let (largest_acked, count) = (buf.get_u64(), buf.get_u16() as usize);
        let (mut stack, mut heap) = ([0u64; MAX_ACK_PNS_PER_FRAME], Vec::new());
        let acked_pns = if count <= MAX_ACK_PNS_PER_FRAME {
            stack[..count].fill_with(|| buf.get_u64());
            &stack[..count]
        } else {
            heap.extend((0..count).map(|_| buf.get_u64()));
            &heap
        };
        let newly = self.reliability.retire_ack_frame((largest_acked, acked_pns), now, true);
        self.pmtu.on_ack(largest_acked, acked_pns, newly);
    }

    async fn finish_batch_acks(&mut self, now: Instant) {
        self.release_acked_send_budget();
        let pkts = self.reliability.collect_fast_retransmissions(self.cid, now, true);
        self.send_retransmissions_batch(pkts, now).await;
    }

    fn handle_incoming_datagram(
        &mut self,
        inbound: InboundDatagram,
        eof_streams: &mut Vec<u64>,
        now: Instant,
    ) -> (bool, bool, bool, usize) {
        let InboundDatagram { src_addr, socket_idx, connected, datagram: mut buf } = inbound;
        let dg_len = buf.len();
        // Single-pass zero-rescan fast path for single-frame Stream datagrams (most bulk traffic).
        if dg_len >= 35 && buf[16] == FRAME_TYPE_STREAM {
            let flen = u16::from_be_bytes([buf[33], buf[34]]) as usize;
            if dg_len == 35 + flen {
                self.last_activity = now;
                let pn = u64::from_be_bytes(buf[8..16].try_into().expect("8B"));
                let stream_id = u64::from_be_bytes(buf[17..25].try_into().expect("8B"));
                let offset = u64::from_be_bytes(buf[25..33].try_into().expect("8B"));
                buf.advance(35);
                let (eof, dropped) = self.handle_stream_frame(stream_id, offset, buf);
                if eof {
                    eof_streams.push(stream_id);
                }
                if pn >= self.reliability.largest_received_pn {
                    self.update_peer_route(socket_idx, connected, src_addr);
                }
                let saw_ooo = !dropped && self.reliability.on_ack_eliciting_received(pn);
                return (saw_ooo, false, false, dg_len);
            }
        }
        let Ok(ack_only) = Packet::validate_scan(&buf) else {
            return (false, false, false, 0);
        };
        self.last_activity = now;
        let (_cid, pn) = (buf.get_u64(), buf.get_u64());
        let (mut is_ack_eliciting, mut peer_closed, mut data_dropped, mut saw_ack) =
            (false, false, false, false);
        while buf.has_remaining() {
            match buf.get_u8() {
                FRAME_TYPE_STREAM => {
                    is_ack_eliciting = true;
                    let (stream_id, offset, len) =
                        (buf.get_u64(), buf.get_u64(), buf.get_u16() as usize);
                    let (eof, dropped) =
                        self.handle_stream_frame(stream_id, offset, buf.split_to(len));
                    if eof {
                        eof_streams.push(stream_id);
                    }
                    data_dropped |= dropped;
                },
                FRAME_TYPE_ACK => {
                    saw_ack = true;
                    self.retire_ack_bytes(&mut buf, now);
                },
                FRAME_TYPE_CONNECTION_CLOSE => {
                    let (_, len) = (buf.get_u16(), buf.get_u16() as usize);
                    buf.advance(len);
                    peer_closed = true;
                },
                FRAME_TYPE_MAX_STREAM_DATA => {
                    is_ack_eliciting = true;
                    let (stream_id, max_offset) = (buf.get_u64(), buf.get_u64());
                    self.handle_max_stream_data(stream_id, max_offset);
                },
                FRAME_TYPE_MAX_DATA => {
                    is_ack_eliciting = true;
                    let max_offset = buf.get_u64();
                    self.handle_max_data(max_offset);
                },
                FRAME_TYPE_STOP_SENDING => {
                    is_ack_eliciting = true;
                    let stream_id = buf.get_u64();
                    self.handle_stop_sending(stream_id);
                },
                FRAME_TYPE_WINDOW_PROBE => {
                    let stream_id = buf.get_u64();
                    self.handle_window_probe(stream_id);
                },
                _ => break,
            }
        }
        if !ack_only && pn >= self.reliability.largest_received_pn {
            self.update_peer_route(socket_idx, connected, src_addr);
        }
        let saw_ooo = is_ack_eliciting
            && !peer_closed
            && !data_dropped
            && self.reliability.on_ack_eliciting_received(pn);
        (saw_ooo, peer_closed, saw_ack, dg_len)
    }

    fn handle_stream_frame(&mut self, stream_id: u64, offset: u64, data: Bytes) -> (bool, bool) {
        if !self.streams.contains_key(&stream_id) {
            if self.closed_streams.contains(&stream_id) {
                return (false, false);
            }
            if self.streams.len() >= self.config.max_concurrent_streams {
                return (false, true);
            }
            let stream = self.add_stream(stream_id);
            let _ = self.accept_stream_tx.send(stream);
        }
        let Some(end) = offset.checked_add(data.len() as u64) else {
            return (false, true);
        };
        let (eof, peer_filled_window) = {
            let state = self.streams.get_mut(&stream_id).expect("stream present");
            let (stream_end, bytes_read, recv_stopped) =
                (state.recv_end, state.bytes_read, state.recv_stopped);
            if recv_stopped {
                if data.is_empty() {
                    state.peer_fin_seen = true;
                }
                return (state.recv_buf.is_eof() || state.peer_fin_seen, false);
            }
            let stream_unread = stream_end.saturating_sub(bytes_read);
            let active = if stream_unread == 0 {
                self.active_recv_streams + 1
            } else {
                self.active_recv_streams.max(1)
            };
            let stream_window = ((RECV_STREAM_FLOOR as u64).min(self.recv_conn_window.max(1)))
                .max(self.recv_conn_window / (active as u64))
                .max(1);
            let conn_limit =
                self.sent_max_data.max(self.conn_bytes_read.saturating_add(self.recv_conn_window));
            let new_bytes = end.saturating_sub(stream_end);
            let stream_limit =
                state.sent_max_stream_data.max(bytes_read.saturating_add(stream_window));
            if end > stream_limit || self.conn_bytes_recvd.saturating_add(new_bytes) > conn_limit {
                return (false, true);
            }
            if new_bytes > 0 {
                if stream_unread == 0 {
                    self.active_recv_streams += 1;
                }
                state.recv_end = end;
                self.conn_bytes_recvd = self.conn_bytes_recvd.saturating_add(new_bytes);
                self.conn_unread_bytes = self.conn_unread_bytes.saturating_add(new_bytes as usize);
            }
            if data.is_empty() {
                state.peer_fin_seen = true;
            }
            let prev_ooo = state.recv_buf.ooo_bytes();
            let in_order = if state.recv_buf.try_deliver_in_order(offset, data.len()) {
                Some(data)
            } else {
                state.recv_buf.insert(offset, data);
                None
            };
            for ready in
                in_order.into_iter().chain(std::iter::from_fn(|| state.recv_buf.pop_ready()))
            {
                if state.app_tx.as_ref().is_some_and(|tx| tx.send(ready).is_err()) {
                    state.app_tx = None;
                    break;
                }
            }
            let new_ooo = state.recv_buf.ooo_bytes();
            let eof = state.recv_buf.is_eof();
            let peer_filled_window =
                self.conn_bytes_recvd >= self.sent_max_data || end >= state.sent_max_stream_data;
            self.conn_ooo_bytes =
                self.conn_ooo_bytes.saturating_add(new_ooo).saturating_sub(prev_ooo);
            (eof, new_bytes > 0 && peer_filled_window)
        };
        if peer_filled_window {
            self.refresh_recv_advertisements();
        }
        (eof, false)
    }

    fn retire_if_done(&mut self, stream_id: u64) {
        let done = self.streams.get_mut(&stream_id).is_some_and(|state| {
            let recv_done = state.recv_buf.is_eof() || state.recv_stopped;
            if recv_done {
                state.app_tx = None;
                state.fin_sent
            } else {
                false
            }
        });
        if !done {
            return;
        }
        let Some(mut state) = self.streams.remove(&stream_id) else {
            return;
        };
        self.conn_ooo_bytes = self.conn_ooo_bytes.saturating_sub(state.recv_buf.ooo_bytes());
        self.closed_streams.insert(stream_id);
        self.ready_send_streams.retain(|&id| id != stream_id);
        self.blocked_send_streams.remove(&stream_id);
        self.pending_max_stream_data.remove(&stream_id);
        state.shared.close_stream_budget();
        let unread = state.recv_end.saturating_sub(state.bytes_read) as usize;
        if unread > 0 {
            self.retired_recv_credits.insert(stream_id, (state.shared, unread));
        }
        if let Some(budget) = state.send_budget.take()
            && budget.acked_offset < budget.written_end
        {
            self.orphan_budgets.insert(stream_id, budget);
        }
        self.update_stream_limits();
        self.refresh_recv_advertisements();
        self.sync_flow_probe(None, false);
        self.sync_flow_metrics();
    }

    fn enqueue_write_cmd_inner(&mut self, cmd: StreamWriteCmd) -> bool {
        let (stream_id, data, finish) = match cmd {
            StreamWriteCmd::Data { stream_id, data } if !data.is_empty() => {
                (stream_id, Some(data), false)
            },
            StreamWriteCmd::Finish { stream_id } => (stream_id, None, true),
            StreamWriteCmd::Data { .. } => return false,
        };
        let Some(state) = self
            .streams
            .get_mut(&stream_id)
            .filter(|s| !s.stopped_by_peer && !s.fin_sent && !s.fin_queued)
        else {
            if let Some(chunk) = data {
                self.release_conn_budget(chunk.len());
            }
            return false;
        };
        if let Some(chunk) = data {
            let len = chunk.len();
            state.queued_bytes += len;
            state.send_queue.push_back(chunk);
            if let Some(budget) = &mut state.send_budget {
                budget.written_end = budget.written_end.saturating_add(len as u64);
            }
            self.send_buffered_bytes = self.send_buffered_bytes.saturating_add(len);
        }
        state.fin_queued |= finish;
        state.enqueue_ready(stream_id, &mut self.ready_send_streams);
        true
    }

    fn pop_stream_chunk(
        queue: &mut VecDeque<Bytes>,
        merge_slab: &mut BytesMut,
        limit: usize,
    ) -> Bytes {
        let mut front = queue.pop_front().expect("send_queue non-empty");
        if front.len() >= limit || queue.is_empty() {
            if front.len() > limit {
                queue.push_front(front.split_off(limit));
            }
            return front;
        }
        if merge_slab.capacity() < limit {
            *merge_slab = BytesMut::with_capacity(limit.max(16 * 1024));
        }
        merge_slab.extend_from_slice(&front);
        while merge_slab.len() < limit
            && let Some(next) = queue.pop_front()
        {
            let need = limit - merge_slab.len();
            if next.len() > need {
                merge_slab.extend_from_slice(&next[..need]);
                queue.push_front(next.slice(need..));
                break;
            }
            merge_slab.extend_from_slice(&next);
        }
        merge_slab.split().freeze()
    }

    async fn drain_ready_streams(&mut self, now: Instant, budget: usize) {
        if !self.pending_max_stream_data.is_empty()
            || !self.pending_stop_sending.is_empty()
            || self.pending_max_data
            || self.reliability.has_pending_acks()
            || self.pmtu.next_target().is_some()
        {
            for _ in 0..budget {
                if !self.can_send_more() || !self.can_pace_send(now) {
                    break;
                }
                let Some(stream_id) = self.ready_send_streams.pop_front() else { break };
                self.send_one_from_stream(stream_id, now).await;
            }
            return;
        }
        self.drain_ready_streams_batched(now, budget).await;
    }

    async fn drain_ready_streams_batched(&mut self, now: Instant, budget: usize) {
        let mut queued = std::mem::take(&mut self.tx_batch);
        queued.clear();
        let mut inflight_add = 0usize;
        let cwnd = self.reliability.cwnd_bytes();
        let srtt = self.reliability.srtt();
        let max_frames_bytes =
            (19 + self.pmtu.chunk_size).min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN);

        for _ in 0..budget.min(UDP_TX_BATCH_MAX) {
            let cur_inflight = self.reliability.inflight_bytes() + inflight_add;
            if cur_inflight > 0 && cur_inflight >= cwnd {
                break;
            }
            if cur_inflight > 0 && !self.pacer.ready(now, srtt, cwnd) {
                break;
            }
            let Some(stream_id) = self.ready_send_streams.pop_front() else { break };
            let (frame, armed_probe, is_fin) =
                match self.next_stream_frame_capped(stream_id, self.pmtu.next_target(), usize::MAX)
                {
                    StreamSendOutcome::Frame(f, p, fin) => (f, p, fin),
                    StreamSendOutcome::Blocked => {
                        self.sync_flow_probe(Some(now), false);
                        continue;
                    },
                    StreamSendOutcome::Empty => continue,
                };
            // Coalesce tiny multi-stream frames or handle PMTU probe via existing single-packet path.
            if armed_probe.is_some()
                || (!self.ready_send_streams.is_empty()
                    && frame.encoded_len() + 20 <= max_frames_bytes)
            {
                self.flush_tx_batch(&mut queued, now).await;
                if armed_probe.is_none()
                    && !self.ready_send_streams.is_empty()
                    && frame.encoded_len() + 20 <= max_frames_bytes
                {
                    self.send_coalesced_streams((stream_id, frame, is_fin), max_frames_bytes, now)
                        .await;
                } else {
                    self.send_stream_frame_packet(frame, armed_probe, now).await;
                    if is_fin {
                        self.retire_if_done(stream_id);
                    }
                }
                inflight_add = 0;
                continue;
            }
            let Frame::Stream { stream_id: sid, offset, data } = frame else { continue };
            let pn = self.reliability.alloc_pn();
            let header = stream_wire_header(
                PacketHeader { cid: self.cid, pn },
                sid,
                offset,
                data.len() as u16,
            );
            let wire_len = 35 + data.len();
            inflight_add += wire_len;
            self.pacer.on_sent(now, wire_len, srtt, cwnd);
            queued.push(PendingTx { pn, stream_id: sid, offset, data, header, is_fin });
        }

        if queued.is_empty() {
            self.tx_batch = queued;
            return;
        }
        let is_tail = queued.last().is_some_and(|p| p.is_fin)
            || (self.ready_send_streams.is_empty()
                && self.reliability.inflight_len() + queued.len() <= 12);
        let tail_copies = self.tail_dup_copies(is_tail);
        let tail_info = (tail_copies > 0).then(|| {
            let last = queued.last().expect("non-empty");
            (last.pn, last.stream_id, last.offset, last.data.clone())
        });
        self.flush_tx_batch(&mut queued, now).await;
        self.tx_batch = queued;
        if let Some((primary_pn, sid, off, payload)) = tail_info {
            self.emit_tail_dups((primary_pn, sid, off), &payload, tail_copies, now).await;
        }
    }

    async fn flush_tx_batch(&mut self, queued: &mut Vec<PendingTx>, now: Instant) {
        if queued.is_empty() {
            return;
        }
        let mut send_indices = [0usize; UDP_TX_BATCH_MAX];
        let mut send_count = 0usize;
        if self.config.outbound_filter.is_some() {
            for (i, p) in queued.iter().enumerate() {
                let frame = Frame::Stream {
                    stream_id: p.stream_id,
                    offset: p.offset,
                    data: p.data.clone(),
                };
                if self.filter_allows_pkt(p.pn, std::slice::from_ref(&frame), &[]) {
                    send_indices[send_count] = i;
                    send_count += 1;
                }
            }
        } else {
            for (i, slot) in send_indices[..queued.len()].iter_mut().enumerate() {
                *slot = i;
            }
            send_count = queued.len();
        }
        let mut idx = 0usize;
        let (mut pkts_sent, mut bytes_sent) = (0u64, 0u64);
        let mut items = [BatchSendItem { header: [0u8; 35], payload: &[] }; UDP_TX_BATCH_MAX];
        while idx < send_count {
            let n_rem = (send_count - idx).min(UDP_TX_BATCH_MAX);
            for (slot, &qi) in items[..n_rem].iter_mut().zip(&send_indices[idx..idx + n_rem]) {
                let p = &queued[qi];
                *slot = BatchSendItem { header: p.header, payload: &p.data };
            }
            match try_send_batch(
                &self.socket,
                &self.peer_sockaddr,
                self.is_connected,
                &items[..n_rem],
            ) {
                Ok(n) if n > 0 => {
                    for &qi in &send_indices[idx..idx + n] {
                        pkts_sent += 1;
                        bytes_sent += (35 + queued[qi].data.len()) as u64;
                    }
                    idx += n;
                },
                Ok(_) => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if self.socket.writable().await.is_err() {
                        break;
                    }
                },
                Err(_) => break,
            }
        }
        if pkts_sent > 0 {
            self.last_activity = now;
            self.metrics.pkts_sent.fetch_add(pkts_sent, Ordering::Relaxed);
            self.metrics.bytes_sent.fetch_add(bytes_sent, Ordering::Relaxed);
        }
        for p in queued.drain(..) {
            let wire_len = 35 + p.data.len();
            let mut frames = self.reliability.frame_vec();
            frames.push(Frame::Stream { stream_id: p.stream_id, offset: p.offset, data: p.data });
            self.reliability.insert_inflight(p.pn, now, wire_len, frames);
            if p.is_fin {
                self.retire_if_done(p.stream_id);
            }
        }
    }

    fn next_stream_frame_capped(
        &mut self,
        stream_id: u64,
        probe_target: Option<usize>,
        max_data_cap: usize,
    ) -> StreamSendOutcome {
        let Some(state) = self.streams.get_mut(&stream_id) else {
            return StreamSendOutcome::Empty;
        };
        if !state.stopped_by_peer && !state.send_queue.is_empty() && !state.fin_sent {
            let stream_avail = state.peer_max_stream_data.saturating_sub(state.send_offset);
            let conn_avail = self.peer_max_data.saturating_sub(self.conn_data_sent);
            let avail = stream_avail.min(conn_avail);
            if avail == 0 {
                state.peer_blocked = true;
                state.in_ready_queue = false;
                self.blocked_send_streams.insert(stream_id);
                return StreamSendOutcome::Blocked;
            }
            let probe_target = probe_target.filter(|&t| state.queued_bytes >= t);
            let limit = probe_target.unwrap_or(self.pmtu.chunk_size).max(1);
            let limit = limit.min(avail as usize).min(max_data_cap).max(1);
            let data = Self::pop_stream_chunk(&mut state.send_queue, &mut self.merge_slab, limit);
            state.queued_bytes = state.queued_bytes.saturating_sub(data.len());
            let armed_probe = probe_target.filter(|&t| data.len() == t);
            let offset = state.send_offset;
            state.send_offset += data.len() as u64;
            self.conn_data_sent = self.conn_data_sent.saturating_add(data.len() as u64);
            state.in_ready_queue = false;
            state.enqueue_ready(stream_id, &mut self.ready_send_streams);
            StreamSendOutcome::Frame(Frame::Stream { stream_id, offset, data }, armed_probe, false)
        } else if state.fin_queued && !state.fin_sent {
            state.fin_queued = false;
            state.fin_sent = true;
            state.in_ready_queue = false;
            let frame = Frame::Stream { stream_id, offset: state.send_offset, data: Bytes::new() };
            StreamSendOutcome::Frame(frame, None, true)
        } else {
            state.in_ready_queue = false;
            StreamSendOutcome::Empty
        }
    }

    #[inline]
    fn tail_dup_copies(&self, allow_tail: bool) -> usize {
        if allow_tail && !self.reliability.is_congested() {
            usize::from(self.reliability.loss_ewma > 580)
                + usize::from(self.reliability.loss_ewma > 420)
                + usize::from(self.reliability.loss_ewma > 220)
        } else {
            0
        }
    }

    async fn send_one_from_stream(&mut self, stream_id: u64, now: Instant) {
        let (frame, armed_probe, is_fin) =
            match self.next_stream_frame_capped(stream_id, self.pmtu.next_target(), usize::MAX) {
                StreamSendOutcome::Frame(f, p, fin) => (f, p, fin),
                StreamSendOutcome::Blocked => {
                    self.sync_flow_probe(Some(now), false);
                    return;
                },
                StreamSendOutcome::Empty => return,
            };
        let max_frames_bytes =
            (19 + self.pmtu.chunk_size).min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN);
        if armed_probe.is_none()
            && !self.ready_send_streams.is_empty()
            && frame.encoded_len() + 20 <= max_frames_bytes
        {
            self.send_coalesced_streams((stream_id, frame, is_fin), max_frames_bytes, now).await;
            return;
        }
        self.send_stream_frame_packet(frame, armed_probe, now).await;
        if is_fin {
            self.retire_if_done(stream_id);
        }
    }

    async fn send_coalesced_streams(
        &mut self,
        (first_sid, first_frame, first_fin): (u64, Frame, bool),
        max_frames_bytes: usize,
        now: Instant,
    ) {
        let mut frames = self.reliability.frame_vec();
        let mut fin_sids = [0u64; 128];
        let mut fin_cnt = 0usize;
        let mut used = first_frame.encoded_len();
        frames.push(first_frame);
        if first_fin {
            fin_sids[0] = first_sid;
            fin_cnt = 1;
        }
        while used + 20 <= max_frames_bytes && frames.len() < 128 {
            let Some(sid) = self.ready_send_streams.pop_front() else { break };
            let cap = max_frames_bytes - used - 19;
            match self.next_stream_frame_capped(sid, None, cap) {
                StreamSendOutcome::Frame(f, _, is_fin) => {
                    used += f.encoded_len();
                    frames.push(f);
                    if is_fin && fin_cnt < fin_sids.len() {
                        fin_sids[fin_cnt] = sid;
                        fin_cnt += 1;
                    }
                },
                StreamSendOutcome::Blocked => self.sync_flow_probe(Some(now), false),
                StreamSendOutcome::Empty => {},
            }
        }
        let is_tail = fin_cnt > 0
            || (self.ready_send_streams.is_empty() && self.reliability.inflight_len() <= 12);
        let tail_copies = self.tail_dup_copies(is_tail);
        self.emit_coalesced_fast(frames, (max_frames_bytes, used, tail_copies), now).await;
        for &sid in &fin_sids[..fin_cnt] {
            self.retire_if_done(sid);
        }
    }

    async fn emit_coalesced_fast(
        &mut self,
        mut frames: Vec<Frame>,
        (max_frames_bytes, used, tail_copies): (usize, usize, usize),
        now: Instant,
    ) {
        let pn = self.reliability.alloc_pn();
        let mut wire = [0u8; MAX_DATAGRAM_SIZE];
        wire[..8].copy_from_slice(&self.cid.to_be_bytes());
        wire[8..16].copy_from_slice(&pn.to_be_bytes());
        let mut pos = 16usize;
        for f in &frames {
            if let Frame::Stream { stream_id, offset, data } = f {
                let hdr = stream_wire_header(
                    PacketHeader { cid: 0, pn: 0 },
                    *stream_id,
                    *offset,
                    data.len() as u16,
                );
                wire[pos..pos + 19].copy_from_slice(&hdr[16..]);
                wire[pos + 19..pos + 19 + data.len()].copy_from_slice(data);
                pos += 19 + data.len();
            }
        }
        let stream_frames_cnt = frames.len();
        let tlen = self.build_stream_trailer(
            max_frames_bytes.saturating_sub(used),
            &mut wire[pos..],
            &mut frames,
        );
        if self.filter_allows_pkt(pn, &frames[..stream_frames_cnt], &wire[pos..pos + tlen]) {
            self.send_slice_raw(&wire[..pos + tlen], now, true).await;
        }
        for _ in 0..tail_copies {
            let dup_pn = self.reliability.alloc_pn();
            if self.filter_allows_pkt(dup_pn, &frames[..stream_frames_cnt], &[]) {
                wire[8..16].copy_from_slice(&dup_pn.to_be_bytes());
                self.send_slice_raw(&wire[..pos], now, true).await;
            }
            self.register_tail_dup((pn, dup_pn), now, pos, &frames[..stream_frames_cnt]);
        }
        self.reliability.insert_inflight(pn, now, pos + tlen, frames);
    }

    fn register_tail_dup(
        &mut self,
        (primary_pn, dup_pn): (u64, u64),
        now: Instant,
        wire_bytes: usize,
        frames: &[Frame],
    ) {
        let mut df = self.reliability.frame_vec();
        df.extend_from_slice(frames);
        self.reliability.insert_inflight(dup_pn, now, wire_bytes, df);
        let gid = *self.reliability.dup_group.entry(primary_pn).or_insert(primary_pn);
        self.reliability.dup_group.insert(dup_pn, gid);
    }

    fn build_stream_trailer(
        &mut self,
        avail: usize,
        out: &mut [u8],
        inflight: &mut Vec<Frame>,
    ) -> usize {
        let cap_bytes = avail.min(out.len());
        let mut tlen = 0usize;
        if cap_bytes >= 19 {
            let mut pns = [0u64; MAX_ACK_PNS_PER_FRAME];
            let cap = ((cap_bytes - 11) / 8).min(MAX_ACK_PNS_PER_FRAME);
            if let Some((lg, cnt)) = self.reliability.take_ack_pns_slice(cap, true, &mut pns) {
                tlen += put_ack_wire(&mut out[tlen..], lg, &pns[..cnt]);
            }
        }
        while cap_bytes.saturating_sub(tlen) >= 17
            && let Some(ctrl) = self.pop_pending_control_frame()
        {
            tlen += ctrl.put_control_wire(&mut out[tlen..]);
            if ctrl.is_ack_eliciting() {
                inflight.push(ctrl);
            }
        }
        tlen
    }

    async fn send_stream_frame_packet(
        &mut self,
        frame: Frame,
        probe_target: Option<usize>,
        now: Instant,
    ) {
        let Frame::Stream { stream_id: sid, offset: off, data } = frame else {
            return;
        };
        let is_tail = data.is_empty()
            || (self.ready_send_streams.is_empty() && self.reliability.inflight_len() <= 12);
        let tail_copies = self.tail_dup_copies(is_tail && probe_target.is_none());
        let max_udp = (35 + self.pmtu.chunk_size.max(data.len())).min(MAX_DATAGRAM_SIZE);
        let pn = self.reliability.alloc_pn();
        let hdr =
            stream_wire_header(PacketHeader { cid: self.cid, pn }, sid, off, data.len() as u16);
        let mut inflight = self.reliability.frame_vec();
        let mut trailer = [0u8; 2048];
        let tlen = self.build_stream_trailer(
            max_udp.saturating_sub(35 + data.len()),
            &mut trailer,
            &mut inflight,
        );
        let dlen = data.len();
        inflight.insert(0, Frame::Stream { stream_id: sid, offset: off, data });
        if self.filter_allows_pkt(pn, &inflight[..1], &trailer[..tlen]) {
            let Frame::Stream { data: ref payload, .. } = inflight[0] else { return };
            let iov = [IoSlice::new(&hdr), IoSlice::new(payload), IoSlice::new(&trailer[..tlen])];
            self.send_iov_wire(
                if tlen == 0 { &iov[..2] } else { &iov[..] },
                (35 + dlen + tlen, true),
                now,
            )
            .await;
        }
        if tail_copies > 0 {
            let Frame::Stream { data: payload, .. } = inflight[0].clone() else { return };
            self.emit_tail_dups((pn, sid, off), &payload, tail_copies, now).await;
        }
        self.reliability.insert_inflight(pn, now, 35 + dlen + tlen, inflight);
        if let Some(target) = probe_target {
            self.pmtu.probe = Some((pn, target));
            self.pmtu.attempts = self.pmtu.attempts.saturating_add(1);
        }
    }

    async fn emit_tail_dups(
        &mut self,
        (primary_pn, sid, off): (u64, u64, u64),
        data: &Bytes,
        copies: usize,
        now: Instant,
    ) {
        for _ in 0..copies {
            let dup_pn = self.reliability.alloc_pn();
            let frame = Frame::Stream { stream_id: sid, offset: off, data: data.clone() };
            if self.filter_allows_pkt(dup_pn, std::slice::from_ref(&frame), &[]) {
                let hdr = stream_wire_header(
                    PacketHeader { cid: self.cid, pn: dup_pn },
                    sid,
                    off,
                    data.len() as u16,
                );
                let iov = [IoSlice::new(&hdr), IoSlice::new(data)];
                self.send_iov_wire(&iov, (35 + data.len(), true), now).await;
            }
            self.register_tail_dup(
                (primary_pn, dup_pn),
                now,
                35 + data.len(),
                std::slice::from_ref(&frame),
            );
        }
    }

    async fn send_retransmissions_batch(&mut self, pkts: Vec<Packet>, now: Instant) {
        if pkts.is_empty() {
            return;
        }
        let base = self.pmtu.chunk_size.max(1);
        let mut batch_pkts: Vec<Packet> = Vec::new();
        for pkt in pkts {
            let single_fits = matches!(
                pkt.frames.as_slice(),
                [Frame::Stream { data, .. }] if data.len() <= base && data.len() <= u16::MAX as usize
            );
            if single_fits {
                let allowed =
                    self.config.outbound_filter.as_ref().is_none_or(|f| f(&pkt, self.peer_addr));
                self.metrics.retx.fetch_add(1, Ordering::Relaxed);
                if allowed {
                    batch_pkts.push(pkt);
                    if batch_pkts.len() == UDP_TX_BATCH_MAX {
                        self.flush_retx_batch(&mut batch_pkts, now).await;
                    }
                } else {
                    self.reliability.recycle_frame_vec(pkt.frames);
                }
            } else {
                self.flush_retx_batch(&mut batch_pkts, now).await;
                self.send_retransmission(pkt, now).await;
            }
        }
        self.flush_retx_batch(&mut batch_pkts, now).await;
    }

    async fn flush_retx_batch(&mut self, batch: &mut Vec<Packet>, now: Instant) {
        if batch.is_empty() {
            return;
        }
        let mut idx = 0usize;
        let total = batch.len();
        let (mut pkts_sent, mut bytes_sent) = (0u64, 0u64);
        let mut items = [BatchSendItem { header: [0u8; 35], payload: &[] }; UDP_TX_BATCH_MAX];
        let srtt = self.reliability.srtt();
        let cwnd = self.reliability.cwnd_bytes();
        while idx < total {
            let n_rem = (total - idx).min(UDP_TX_BATCH_MAX);
            for (slot, pkt) in items[..n_rem].iter_mut().zip(&batch[idx..idx + n_rem]) {
                if let [Frame::Stream { stream_id, offset, data }] = pkt.frames.as_slice() {
                    *slot = BatchSendItem {
                        header: stream_wire_header(
                            pkt.header,
                            *stream_id,
                            *offset,
                            data.len() as u16,
                        ),
                        payload: data,
                    };
                }
            }
            match try_send_batch(
                &self.socket,
                &self.peer_sockaddr,
                self.is_connected,
                &items[..n_rem],
            ) {
                Ok(n) if n > 0 => {
                    for item in &items[..n] {
                        let wire_len = 35 + item.payload.len();
                        self.pacer.on_sent(now, wire_len, srtt, cwnd);
                        pkts_sent += 1;
                        bytes_sent += wire_len as u64;
                    }
                    idx += n;
                },
                Ok(_) => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if self.socket.writable().await.is_err() {
                        break;
                    }
                },
                Err(_) => break,
            }
        }
        if pkts_sent > 0 {
            self.metrics.pkts_sent.fetch_add(pkts_sent, Ordering::Relaxed);
            self.metrics.bytes_sent.fetch_add(bytes_sent, Ordering::Relaxed);
        }
        for pkt in batch.drain(..) {
            self.reliability.recycle_frame_vec(pkt.frames);
        }
    }

    async fn send_retransmission(&mut self, retransmit: Packet, now: Instant) {
        let base = self.pmtu.chunk_size.max(1);
        if !retransmit
            .frames
            .iter()
            .any(|f| matches!(f, Frame::Stream { data, .. } if data.len() > base))
        {
            self.metrics.retx.fetch_add(1, Ordering::Relaxed);
            self.send_raw_packet_with_activity(&retransmit, now, false).await;
            self.reliability.recycle_frame_vec(retransmit.frames);
            return;
        }
        if let Some((_, _, frames)) = self.reliability.remove_inflight(retransmit.header.pn) {
            self.reliability.recycle_frame_vec(frames);
        }
        self.pmtu.on_probe_loss(self.reliability.loss_ewma, self.reliability.is_congested());
        let split = self.config.max_chunk_size.max(1);
        for frame in retransmit.frames {
            match frame {
                Frame::Stream { stream_id, offset, data } if data.len() > base => {
                    for start in (0..data.len()).step_by(split) {
                        let end = (start + split).min(data.len());
                        let f = Frame::Stream {
                            stream_id,
                            offset: offset + start as u64,
                            data: data.slice(start..end),
                        };
                        self.emit_single_frame(f, now, true).await;
                    }
                },
                other => self.emit_single_frame(other, now, true).await,
            }
        }
    }

    async fn emit_single_frame(&mut self, frame: Frame, now: Instant, count_retx: bool) {
        if count_retx {
            self.metrics.retx.fetch_add(1, Ordering::Relaxed);
        }
        let mut frames = self.reliability.frame_vec();
        frames.push(frame);
        let pn = self.reliability.alloc_pn();
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        self.send_raw_packet_with_activity(&pkt, now, false).await;
        self.reliability.on_packet_sent(pn, now, pkt.frames);
    }

    #[cold]
    #[inline(never)]
    async fn send_close_packet(
        &mut self,
        error_code: u16,
        reason: Bytes,
        now: Instant,
    ) -> io::Result<()> {
        validate_close_reason(&reason)?;
        let pn = self.reliability.alloc_pn();
        let pkt = Packet {
            header: PacketHeader { cid: self.cid, pn },
            frames: vec![Frame::ConnectionClose { error_code, reason }],
        };
        if self.config.outbound_filter.as_ref().is_some_and(|f| !f(&pkt, self.peer_addr)) {
            return Ok(());
        }
        self.send_buf.clear();
        pkt.encode(&mut self.send_buf).expect("validated close packet encodes");
        drop(pkt);
        if self.is_connected {
            self.socket.send(&self.send_buf).await?;
        } else {
            self.socket.send_to(&self.send_buf, self.peer_addr).await?;
        }
        self.record_wire_sent(self.send_buf.len(), now, true);
        Ok(())
    }

    async fn flush_pending_acks(&mut self, now: Instant) {
        let mut scratch = [0u64; MAX_ACK_PNS_PER_FRAME];
        while let Some((largest_acked, count)) =
            self.reliability.take_ack_pns_slice(MAX_ACK_PNS_PER_FRAME, true, &mut scratch)
        {
            let pn = self.reliability.alloc_pn();
            let mut wire = [0u8; PACKET_HEADER_LEN + 11 + MAX_ACK_PNS_PER_FRAME * 8];
            wire[..8].copy_from_slice(&self.cid.to_be_bytes());
            wire[8..16].copy_from_slice(&pn.to_be_bytes());
            let total = 16 + put_ack_wire(&mut wire[16..], largest_acked, &scratch[..count]);
            if self.filter_allows_pkt(pn, &[], &wire[16..total]) {
                self.send_slice_raw(&wire[..total], now, false).await;
            }
        }
    }

    async fn send_raw_packet_with_activity(
        &mut self,
        pkt: &Packet,
        now: Instant,
        refresh_activity: bool,
    ) {
        if self.config.outbound_filter.as_ref().is_some_and(|f| !f(pkt, self.peer_addr)) {
            return;
        }
        if let [Frame::Stream { stream_id, offset, data }] = pkt.frames.as_slice()
            && data.len() <= u16::MAX as usize
        {
            let hdr = stream_wire_header(pkt.header, *stream_id, *offset, data.len() as u16);
            let iov = [IoSlice::new(&hdr), IoSlice::new(data)];
            self.send_iov_wire(&iov, (35 + data.len(), refresh_activity), now).await;
            return;
        }
        let mut buf = std::mem::take(&mut self.send_buf);
        buf.clear();
        if pkt.encode(&mut buf).is_ok() {
            self.send_slice_raw(&buf, now, refresh_activity).await;
        }
        self.send_buf = buf;
    }

    fn record_wire_sent(&mut self, wire_len: usize, now: Instant, refresh_activity: bool) {
        if refresh_activity {
            self.last_activity = now;
        }
        self.pacer.on_sent(now, wire_len, self.reliability.srtt(), self.reliability.cwnd_bytes());
        self.metrics.pkts_sent.fetch_add(1, Ordering::Relaxed);
        self.metrics.bytes_sent.fetch_add(wire_len as u64, Ordering::Relaxed);
    }

    fn filter_allows_pkt(&mut self, pn: u64, head: &[Frame], trailer: &[u8]) -> bool {
        if self.config.outbound_filter.is_none() {
            return true;
        }
        let mut frames = self.reliability.frame_vec();
        frames.extend_from_slice(head);
        if !trailer.is_empty() {
            let mut tmp = BytesMut::with_capacity(16 + trailer.len());
            tmp.extend_from_slice(&[0u8; 16]);
            tmp.extend_from_slice(trailer);
            if let Ok(t) = Packet::decode_bytes(tmp.freeze()) {
                frames.extend(t.frames);
            }
        }
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        let ok = self.config.outbound_filter.as_ref().is_none_or(|f| f(&pkt, self.peer_addr));
        self.reliability.recycle_frame_vec(pkt.frames);
        ok
    }

    async fn send_iov_wire(
        &mut self,
        iov: &[IoSlice<'_>],
        (wire_len, refresh_activity): (usize, bool),
        now: Instant,
    ) {
        let (is_conn, peer_sa, socket) = (self.is_connected, &self.peer_sockaddr, &self.socket);
        let send_op = || {
            let sr = SockRef::from(socket);
            if is_conn { sr.send_vectored(iov) } else { sr.send_to_vectored(iov, peer_sa) }
        };
        let ok = match socket.try_io(Interest::WRITABLE, send_op) {
            Ok(_) => true,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                socket.async_io(Interest::WRITABLE, send_op).await.is_ok()
            },
            Err(_) => false,
        };
        if ok {
            self.record_wire_sent(wire_len, now, refresh_activity);
        }
    }

    async fn send_slice_raw(&mut self, wire: &[u8], now: Instant, refresh_activity: bool) {
        let res = if self.is_connected {
            self.socket.try_send(wire)
        } else {
            self.socket.try_send_to(wire, self.peer_addr)
        };
        let ok = match res {
            Ok(_) => true,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if self.is_connected {
                    self.socket.send(wire).await.is_ok()
                } else {
                    self.socket.send_to(wire, self.peer_addr).await.is_ok()
                }
            },
            Err(_) => false,
        };
        if ok {
            self.record_wire_sent(wire.len(), now, refresh_activity);
        }
    }

    fn sync_reliability_metrics(&self) {
        self.metrics.cwnd_bytes.store(self.reliability.cwnd_bytes(), Ordering::Relaxed);
        if let Some(srtt) = self.reliability.srtt() {
            self.metrics.srtt_us.store(srtt.as_micros() as u64, Ordering::Relaxed);
        }
        self.sync_flow_metrics();
    }

    fn is_flushed(&self) -> bool {
        self.reliability.inflight_len() == 0
            && self.write_rx.is_empty()
            && self.ready_send_streams.is_empty()
            && self.blocked_send_streams.is_empty()
            && self.streams.values().all(|s| s.send_queue.is_empty() && !s.fin_queued)
    }

    fn terminate_actor(&mut self) {
        self.metrics.closed.store(true, Ordering::Release);
        for waiter in self.flush_waiters.drain(..) {
            let _ = waiter
                .send(Err(io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")));
        }
        self.conn_flow.conn_budget.close();
        for state in self.streams.values_mut() {
            state.app_tx = None;
            state.shared.stopped.store(true, Ordering::Release);
            state.shared.close_stream_budget();
        }
        self.sync_flow_metrics();
    }

    fn maybe_notify_flush_waiters(&mut self) {
        if self.flush_waiters.is_empty() || !self.is_flushed() {
            return;
        }
        self.flush_waiters.drain(..).for_each(|w| {
            let _ = w.send(Ok(()));
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::endpoint::new_batch_pool;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    impl ReliabilityState {
        pub(crate) fn take_ack_frame_with_redundancy(&mut self, max_pns: usize) -> Option<Frame> {
            let mut scratch = [0u64; MAX_ACK_PNS_PER_FRAME];
            let (largest_acked, count) = self.take_ack_pns_slice(max_pns, true, &mut scratch)?;
            Some(Frame::Ack { largest_acked, acked_pns: scratch[..count].to_vec() })
        }

        fn on_ack_inner(
            &mut self,
            cid: u64,
            ack: (u64, &[u64]),
            now: Instant,
            adaptive: bool,
        ) -> (Vec<Packet>, usize) {
            let newly = self.retire_ack_frame(ack, now, adaptive);
            (self.collect_fast_retransmissions(cid, now, adaptive), newly)
        }

        fn collect_initial_pto_probe(
            &mut self,
            cid: u64,
            now: Instant,
            timeout: Duration,
        ) -> Vec<Packet> {
            self.collect_expired_retransmissions_inner(cid, now, timeout, PtoMode::InitialProbe)
        }

        fn collect_pto_retransmissions(
            &mut self,
            cid: u64,
            now: Instant,
            pto: Duration,
        ) -> Vec<Packet> {
            self.collect_expired_retransmissions_inner(cid, now, pto, PtoMode::Adaptive)
        }
    }

    impl ConnectionActor {
        fn enqueue_write_cmd(&mut self, cmd: StreamWriteCmd) {
            if self.enqueue_write_cmd_inner(cmd) {
                self.update_stream_limits();
                self.sync_flow_metrics();
            }
        }

        fn next_stream_frame(
            &mut self,
            stream_id: u64,
            probe_target: Option<usize>,
        ) -> StreamSendOutcome {
            self.next_stream_frame_capped(stream_id, probe_target, usize::MAX)
        }

        async fn emit_packet(&mut self, frames: Vec<Frame>, now: Instant) -> u64 {
            let pn = self.reliability.alloc_pn();
            let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
            self.send_raw_packet_with_activity(&pkt, now, true).await;
            self.reliability.on_packet_sent(pn, now, pkt.frames);
            pn
        }
    }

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
        assert_eq!(rel.cwnd_bytes(), 8);
    }

    #[test]
    fn reliability_fast_retransmit_and_epoch_cwnd_recovery() {
        let mut rel = ReliabilityState::new(1000, 100, 4000, Some(3));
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
        // Each packet is 16B header + 19B stream header + 10B payload = 45B.
        assert_eq!(rel.inflight_bytes(), 5 * 45);

        // Packet 1 and 2 lost; ACK arrives for 4 and 5 -> largest_acked=5, threshold=3 -> pn<=2 lost
        let retx = rel.on_ack_received(55, 5, &[4], t0 + Duration::from_millis(10));
        assert_eq!(retx.len(), 2);
        assert_eq!(retx[0].header.pn, 6);
        assert_eq!(retx[1].header.pn, 7);
        // Multiple losses in same epoch halve cwnd_bytes only once:
        // cwnd_bytes 1000 + 2 * 45 = 1090, then halved once -> 545
        assert_eq!(rel.cwnd_bytes(), 545);
        assert_eq!(rel.inflight_bytes(), 3 * 45);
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
        assert!(client_stats.cwnd_bytes > 0);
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
        pkt_tx: mpsc::Sender<PktBatch>,
        cmd_tx: mpsc::Sender<ConnCmd>,
        accept_rx: mpsc::UnboundedReceiver<Stream>,
        peer_addr_rx: watch::Receiver<SocketAddr>,
    }

    async fn make_actor(config: EndpointConfig) -> ActorHarness {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer.local_addr().unwrap();
        let (pkt_tx, pkt_rx) = mpsc::channel(16);
        let budget_pool = BudgetPool::new(&config);
        let ingress = ConnectionIngress {
            listen_sockets: [Some(socket.clone()), None],
            cur_socket_idx: 0,
            socket,
            pkt_rx,
            batch_pool: new_batch_pool(),
        };
        let (actor, peer_addr_rx, cmd_tx, accept_rx, _) =
            ConnectionActor::build((7, peer_addr), ingress, config, (true, false), budget_pool);
        ActorHarness { actor, peer, pkt_tx, cmd_tx, accept_rx, peer_addr_rx }
    }

    fn expect_stream_frame(outcome: StreamSendOutcome) -> (Frame, Option<usize>, bool) {
        match outcome {
            StreamSendOutcome::Frame(frame, armed, is_fin) => (frame, armed, is_fin),
            StreamSendOutcome::Blocked | StreamSendOutcome::Empty => {
                panic!("expected stream frame")
            },
        }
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

    async fn feed_datagram(
        actor: &mut ConnectionActor,
        src_addr: SocketAddr,
        datagram: Bytes,
        eof_streams: &mut Vec<u64>,
        now: Instant,
    ) -> (bool, bool, usize) {
        let inbound = InboundDatagram {
            src_addr,
            socket_idx: actor.cur_socket_idx,
            connected: actor.is_connected,
            datagram,
        };
        let (ooo, closed, saw_ack, valid) =
            actor.handle_incoming_datagram(inbound, eof_streams, now);
        if saw_ack && !closed {
            actor.finish_batch_acks(now).await;
        }
        (ooo, closed, valid)
    }

    #[test]
    fn reliability_redundant_ack_pto_and_timeout_branches() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        assert_eq!(rel.cwnd_bytes(), 16);
        assert!(rel.can_send());
        assert_eq!(rel.inflight_len(), 0);
        assert_eq!(rel.inflight_bytes(), 0);
        assert_eq!(rel.srtt(), None);
        assert_eq!(rel.inflight_packets.first_key_value().map(|(_, (t, _, _))| *t), None);
        assert_eq!(
            rel.pto_timeout(Duration::from_millis(300), Duration::ZERO),
            Duration::from_millis(300)
        );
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

        rel.on_ack_eliciting_received(10);
        rel.on_ack_eliciting_received(135);
        rel.on_ack_eliciting_received(150);
        rel.on_ack_eliciting_received(300);
        rel.on_ack_eliciting_received(120);
        assert_eq!(
            rel.take_ack_frame(16),
            Some(Frame::Ack { largest_acked: 300, acked_pns: vec![10, 120, 135, 150, 300] })
        );

        rel.srtt = Some(Duration::from_millis(100));
        rel.min_rtt = Some(Duration::from_millis(10));
        rel.latest_rtt = Some(Duration::from_millis(120));
        rel.rttvar = Duration::from_millis(10);
        assert!(rel.is_congested());
        rel.pto_backoff = 2;
        assert!(
            rel.pto_timeout(Duration::from_millis(300), Duration::from_millis(5))
                <= Duration::from_millis(300)
        );
        assert_eq!(rel.effective_rto(Duration::from_millis(300)), Duration::from_millis(145));
        rel.srtt = None;
        rel.pto_backoff = 1;
        assert_eq!(
            rel.pto_timeout(Duration::from_millis(300), Duration::from_millis(5)),
            Duration::from_millis(600)
        );
    }

    #[test]
    fn reliability_initial_pto_probes_oldest_packet_only_until_rtt_sample() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let t0 = Instant::now();
        for i in 0..4 {
            let pn = rel.alloc_pn();
            rel.on_packet_sent(
                pn,
                t0,
                vec![Frame::Stream {
                    stream_id: 1,
                    offset: i * 4,
                    data: Bytes::from_static(b"data"),
                }],
            );
        }
        let probe = rel.collect_initial_pto_probe(
            7,
            t0 + Duration::from_millis(70),
            Duration::from_millis(70),
        );
        assert_eq!(probe.len(), 1);
        assert_eq!(probe[0].header.pn, 5);
        assert_eq!(rel.inflight_len(), 4);
        assert_eq!(rel.pto_backoff, 1);

        rel.srtt = Some(Duration::from_millis(100));
        rel.rttvar = Duration::from_millis(10);
        rel.pto_backoff = 0;
        let retx = rel.collect_pto_retransmissions(
            7,
            t0 + Duration::from_millis(200),
            Duration::from_millis(70),
        );
        assert!(retx.len() >= 3);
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
        rel.insert_inflight(999, t0, 27, vec![Frame::Ack { largest_acked: 0, acked_pns: vec![] }]);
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
        let cwnd_before = rel.cwnd_bytes();
        let expired_pn = *rel.inflight_packets.keys().next().unwrap();
        let retx3 =
            rel.retransmit_pns_inner(3, &[expired_pn, 12345], t0 + pto * 3, (true, true, 0));
        assert_eq!(retx3.len(), 1);
        assert_eq!(rel.cwnd_bytes(), cwnd_before);

        // Non-congested loss shrinks cwnd_bytes to 15/16 and NEVER pulls it upward toward max_cwnd_bytes.
        rel.srtt = Some(Duration::from_millis(10));
        rel.min_rtt = Some(Duration::from_millis(10));
        rel.recovery_end_pn = 0;
        rel.max_cwnd_bytes = 2 * 1024 * 1024;
        rel.min_cwnd_bytes = 16 * 1024;
        rel.cwnd_bytes = 64 * 1024;
        let pn = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"y") }],
        );
        let retx4 = rel.retransmit_pns_inner(4, &[pn], t0, (true, false, 0));
        assert_eq!(retx4.len(), 1);
        assert_eq!(rel.cwnd_bytes(), 64 * 1024 * 15 / 16);

        // ACKing any single PN in a duplicate group retires all siblings and zeros inflight_bytes.
        let mut grp = ReliabilityState::new(16 * 1024, 4 * 1024, 32 * 1024, None);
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
        assert_eq!(grp.inflight_bytes(), 2 * 36);
        let (retx_after, newly) = grp.on_ack_inner(
            9,
            (dup_retx[1].header.pn, &[]),
            t0 + pto * 2 + Duration::from_millis(1),
            true,
        );
        assert!(retx_after.is_empty());
        assert_eq!(newly, 1);
        assert_eq!(grp.inflight_len(), 0);
        assert_eq!(grp.inflight_bytes(), 0);
        assert!(grp.dup_group.is_empty());
        assert!(grp.retx_aliases.is_empty());
    }

    #[test]
    fn reliability_late_ack_for_evicted_pn_retires_group_and_sets_srtt() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let t0 = Instant::now();
        let pto = Duration::from_millis(50);

        let p1 = rel.alloc_pn();
        rel.on_packet_sent(
            p1,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"wan") }],
        );
        // Two PTO retransmissions evict p1 and its first retry from inflight_packets.
        let r1 = rel.collect_pto_retransmissions(7, t0 + pto, pto);
        assert_eq!(r1.len(), 1);
        let r2 = rel.collect_pto_retransmissions(7, t0 + pto * 2, pto);
        assert_eq!(r2.len(), 2);
        assert!(!rel.inflight_packets.contains_key(&p1));
        assert!(rel.retx_aliases.contains_key(&p1));

        // Late ACK arriving for the original p1 must retire active siblings and seed srtt.
        let (retx_after, newly) =
            rel.on_ack_inner(7, (p1, &[]), t0 + Duration::from_millis(150), true);
        assert!(retx_after.is_empty());
        assert_eq!(newly, 1);
        assert_eq!(rel.inflight_len(), 0);
        assert_eq!(rel.inflight_bytes(), 0);
        assert!(rel.dup_group.is_empty());
        assert!(rel.retx_aliases.is_empty());
        assert_eq!(rel.srtt(), Some(Duration::from_millis(150)));
    }

    #[test]
    fn reliability_adaptive_ack_growth_and_time_threshold_loss() {
        let mut rel = ReliabilityState::new(1000, 200, 4000, None);
        let t0 = Instant::now();
        let p0 = rel.alloc_pn();
        rel.on_packet_sent(
            p0,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"a") }],
        );
        // 16B header + 19B stream header + 1B payload = 36B; non-congested growth = 2 * 36 = 72B.
        let (retx, newly) = rel.on_ack_inner(1, (p0, &[]), t0 + Duration::from_millis(20), true);
        assert!(retx.is_empty());
        assert_eq!(newly, 1);
        assert_eq!(rel.cwnd_bytes(), 1072);
        assert_eq!(rel.inflight_bytes(), 0);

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
        let (retx, newly) = rel.on_ack_inner(2, (p2, &[]), t0 + Duration::from_millis(120), true);
        assert_eq!(newly, 1);
        assert_eq!(retx.len(), 1);
        let (retx, newly) = rel.on_ack_inner(2, (999, &[]), t0 + Duration::from_millis(121), true);
        assert!(retx.is_empty());
        assert_eq!(newly, 0);
    }

    #[test]
    fn reliability_byte_cwnd_clamps_small_max_and_never_deadlocks() {
        let mut rel = ReliabilityState::new(128 * 1024, 16 * 1024, 1, None);
        assert_eq!(rel.cwnd_bytes(), 1);
        // Even when cwnd_bytes < packet size, inflight_bytes == 0 always allows 1 packet.
        assert!(rel.can_send());
        let pn = rel.alloc_pn();
        rel.on_packet_sent(
            pn,
            Instant::now(),
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"hello") }],
        );
        assert_eq!(rel.inflight_bytes(), 40);
        assert!(!rel.can_send());
        let _ = rel.on_ack_received(1, pn, &[], Instant::now());
        assert_eq!(rel.inflight_bytes(), 0);
        assert_eq!(rel.cwnd_bytes(), 1);
        assert!(rel.can_send());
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

        let (tx, rx) = oneshot::channel();
        let over_limit = h
            .actor
            .handle_cmd(ConnCmd::Close {
                error_code: 3,
                reason: Bytes::from(vec![b'x'; MAX_CLOSE_REASON_LEN + 1]),
                reply: tx,
            })
            .await;
        assert!(!over_limit);
        assert_eq!(rx.await.unwrap().unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert!(!h.actor.metrics.closed.load(Ordering::Acquire));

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

        let mut h_filt = make_actor(EndpointConfig {
            outbound_filter: Some(Arc::new(|_, _| false)),
            ..EndpointConfig::default()
        })
        .await;
        h_filt
            .actor
            .send_close_packet(1, Bytes::from_static(b"drop"), Instant::now())
            .await
            .unwrap();
        assert_eq!(h_filt.actor.metrics.snapshot().packets_sent, 0);

        let mut h_conn = make_actor(EndpointConfig::default()).await;
        h_conn.actor.socket.connect(h_conn.actor.peer_addr).await.unwrap();
        h_conn.actor.is_connected = true;
        h_conn
            .actor
            .send_close_packet(9, Bytes::from_static(b"conn"), Instant::now())
            .await
            .unwrap();
        assert!(matches!(
            recv_packet(&h_conn.peer).await.frames.as_slice(),
            [Frame::ConnectionClose { error_code: 9, .. }]
        ));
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
        assert!(h.actor.own_socket);
        let cid = h.actor.cid;
        let _pkt_tx = h.pkt_tx;
        let mut peer_addr_rx = h.peer_addr_rx;
        let mut accept_rx = h.accept_rx;
        let cmd_tx = h.cmd_tx;
        let handle = tokio::spawn(h.actor.run());

        // Wrong CID is ignored; valid CID stream packet is received directly via own_socket.
        h.peer
            .send_to(
                &encode_pkt(&Packet {
                    header: PacketHeader { cid: cid + 1, pn: 1 },
                    frames: vec![],
                }),
                new_addr,
            )
            .await
            .unwrap();
        h.peer
            .send_to(
                &encode_pkt(&Packet {
                    header: PacketHeader { cid, pn: 2 },
                    frames: vec![Frame::Stream {
                        stream_id: 1,
                        offset: 0,
                        data: Bytes::from_static(b"hi"),
                    }],
                }),
                new_addr,
            )
            .await
            .unwrap();
        let mut st =
            tokio::time::timeout(Duration::from_secs(1), accept_rx.recv()).await.unwrap().unwrap();
        let mut buf = [0u8; 2];
        st.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hi");

        // Force failed connect so migrated socket takes the unconnected recv_buf_from branch.
        let v6_sock = UdpSocket::bind("[::1]:0").await.unwrap();
        let v6_addr = v6_sock.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        cmd_tx
            .send(ConnCmd::MigrateSocket { new_socket: Arc::new(v6_sock), reply: tx })
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
        let raw_v6 = UdpSocket::bind("[::1]:0").await.unwrap();
        let raw_v6_addr = raw_v6.local_addr().unwrap();
        raw_v6
            .send_to(
                &encode_pkt(&Packet { header: PacketHeader { cid, pn: 4 }, frames: vec![] }),
                v6_addr,
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), peer_addr_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*peer_addr_rx.borrow(), raw_v6_addr);

        let (tx, rx) = oneshot::channel();
        cmd_tx
            .send(ConnCmd::Close { error_code: 0, reason: Bytes::new(), reply: tx })
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
        handle.await.unwrap();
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
            feed_datagram(&mut h.actor, src2, Bytes::from_static(b"bad"), &mut eofs, t0).await,
            (false, false, 0)
        );
        let (saw_ooo, closed, _) =
            feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(!closed);
        assert!(!saw_ooo);
        assert_eq!(h.actor.peer_addr, src2);
        assert_eq!(h.actor.metrics.snapshot().migrations, 1);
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
        let (_, closed, _) =
            feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(!closed);

        h.actor.recv_conn_window = 1;
        let before = h.actor.reliability.pending_ack_count();
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 3 },
            frames: vec![Frame::Stream {
                stream_id: 2,
                offset: 10,
                data: Bytes::from_static(b"toolong"),
            }],
        };
        let (saw_ooo, _, _) =
            feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(!saw_ooo);
        assert_eq!(h.actor.reliability.pending_ack_count(), before);
        let s2 = h.accept_rx.try_recv().unwrap();
        drop(s2);

        h.actor.config.max_concurrent_streams = 1;
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 4 },
            frames: vec![Frame::Stream { stream_id: 3, offset: 0, data: Bytes::from_static(b"z") }],
        };
        let (saw_ooo, _, _) =
            feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(!saw_ooo);
        assert_eq!(h.actor.reliability.pending_ack_count(), before);
        assert!(h.accept_rx.try_recv().is_err());

        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 5 },
            frames: vec![Frame::ConnectionClose { error_code: 0, reason: Bytes::new() }],
        };
        let (saw_ooo, closed, _) =
            feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(closed);
        assert!(!saw_ooo);

        h.actor.config.max_concurrent_streams = 1024;
        h.actor.recv_conn_window = 4096;
        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 6 },
            frames: vec![Frame::Stream {
                stream_id: 2,
                offset: 0,
                data: Bytes::from_static(b"ok"),
            }],
        };
        feed_datagram(&mut h.actor, src2, encode_pkt(&pkt), &mut eofs, t0).await;
        assert!(h.actor.streams.get(&2).unwrap().app_tx.is_none());

        let st = h.actor.streams.get_mut(&1).unwrap();
        st.fin_sent = true;
        h.actor.retire_if_done(1);
        assert!(h.actor.streams.contains_key(&1));
        assert!(h.actor.streams.get(&1).unwrap().app_tx.is_some());
        h.actor.streams.get_mut(&1).unwrap().recv_buf.insert(2, Bytes::new());
        h.actor.retire_if_done(1);
        assert!(!h.actor.streams.contains_key(&1));
        assert!(h.actor.closed_streams.contains(&1));
        h.actor.retire_if_done(999);
    }

    #[tokio::test]
    async fn actor_pmtu_and_fast_retransmission_paths() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let t0 = Instant::now();
        assert_eq!(h.actor.pmtu.next_target(), None);
        h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
        assert_eq!(h.actor.pmtu.next_target(), Some(4096));
        h.actor.pmtu.probe = Some((99, 4096));
        assert_eq!(h.actor.pmtu.next_target(), None);
        h.actor.pmtu.probe = None;
        h.actor.pmtu.chunk_size = 4096;
        assert_eq!(h.actor.pmtu.next_target(), Some(PMTU_MAX_CANDIDATE));

        h.actor.pmtu.probe = Some((1, 1));
        h.actor.pmtu.attempts = 3;
        h.actor.pmtu.reset(4096);
        assert_eq!(h.actor.pmtu.chunk_size, 4096);
        assert_eq!(h.actor.pmtu.probe, None);
        assert_eq!(h.actor.pmtu.attempts, 0);
        assert!(!h.actor.pmtu.done);
        h.actor.config.max_chunk_size = PMTU_MAX_CANDIDATE;
        h.actor.pmtu.reset(h.actor.config.max_chunk_size);
        assert!(h.actor.pmtu.done);
        assert_eq!(h.actor.pmtu.next_target(), None);

        h.actor.config.max_chunk_size = 1337;
        h.actor.pmtu.reset(h.actor.config.max_chunk_size);
        h.actor.pmtu.probe = Some((50, 4096));
        let mut eofs = Vec::new();
        let peer_addr = h.actor.peer_addr;
        let ack_pkt = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::Ack { largest_acked: 50, acked_pns: vec![50] }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
        assert_eq!(h.actor.pmtu.chunk_size, 4096);
        assert_eq!(h.actor.pmtu.probe, None);
        assert!(!h.actor.pmtu.done);

        h.actor.pmtu.probe = Some((51, PMTU_MAX_CANDIDATE));
        let ack_pkt = Packet {
            header: PacketHeader { cid: 7, pn: 2 },
            frames: vec![Frame::Ack { largest_acked: 51, acked_pns: vec![] }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
        assert_eq!(h.actor.pmtu.chunk_size, PMTU_MAX_CANDIDATE);
        assert!(h.actor.pmtu.done);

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
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&ack_pkt), &mut eofs, t0).await;
        assert_eq!(h.actor.metrics.snapshot().packets_retransmitted, 2);
        let _ = recv_packet(&h.peer).await;
        let _ = recv_packet(&h.peer).await;
    }

    #[tokio::test]
    async fn actor_pmtu_separates_probe_from_normal_frames_and_backs_off() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let _s = h.actor.add_stream(1);
        h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
        for _ in 0..3 {
            h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
                stream_id: 1,
                data: Bytes::from(vec![b'x'; 1024]),
            });
        }
        let (frame, armed_probe, is_fin) =
            expect_stream_frame(h.actor.next_stream_frame(1, h.actor.pmtu.next_target()));
        assert!(!is_fin);
        assert!(armed_probe.is_none());
        assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 1337));
        let (frame2, armed2, _) =
            expect_stream_frame(h.actor.next_stream_frame(1, h.actor.pmtu.next_target()));
        assert!(armed2.is_none());
        assert!(matches!(frame2, Frame::Stream { data, .. } if data.len() == 1337));
        let (frame3, armed3, _) =
            expect_stream_frame(h.actor.next_stream_frame(1, h.actor.pmtu.next_target()));
        assert!(armed3.is_none());
        assert!(matches!(frame3, Frame::Stream { data, .. } if data.len() == 398));

        let mut h = make_actor(EndpointConfig::default()).await;
        let _s = h.actor.add_stream(1);
        h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'p'; 4096]),
        });
        let (probe_frame, armed_probe, _) =
            expect_stream_frame(h.actor.next_stream_frame(1, h.actor.pmtu.next_target()));
        assert_eq!(armed_probe, Some(4096));
        assert!(matches!(probe_frame, Frame::Stream { data, .. } if data.len() == 4096));

        let mut pmtu = PmtuState::new(1337);
        pmtu.acked_packets = PMTU_WARMUP_ACKS;
        assert_eq!(pmtu.next_target(), Some(4096));
        pmtu.probe = Some((1, 4096));
        pmtu.attempts = 1;
        pmtu.on_probe_loss(0, false);
        assert_eq!(pmtu.next_probe_at, PMTU_WARMUP_ACKS + (PMTU_WARMUP_ACKS << 1));
        assert_eq!(pmtu.next_target(), None);
        pmtu.acked_packets = pmtu.next_probe_at;
        assert_eq!(pmtu.next_target(), Some(4096));
        pmtu.probe = Some((2, 4096));
        pmtu.attempts = PMTU_MAX_PROBE_ATTEMPTS;
        pmtu.on_probe_loss(0, false);
        assert!(pmtu.done);
        assert_eq!(pmtu.next_target(), None);
    }

    #[test]
    fn reliability_tail_probe_resends_latest_packet_once_until_ack_progress() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let t0 = Instant::now();
        assert!(rel.tlp_timeout(Duration::from_millis(5)).is_none());
        rel.srtt = Some(Duration::from_millis(100));
        rel.rttvar = Duration::from_millis(50);
        let pn1 = rel.alloc_pn();
        rel.on_packet_sent(
            pn1,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"a") }],
        );
        let pn2 = rel.alloc_pn();
        let sent2 = t0 + Duration::from_millis(10);
        rel.on_packet_sent(
            pn2,
            sent2,
            vec![Frame::Stream { stream_id: 1, offset: 1, data: Bytes::from_static(b"b") }],
        );
        let tlp = rel.tlp_timeout(Duration::from_millis(5)).expect("tlp timeout");
        assert_eq!(tlp, Duration::from_micros(205_200));
        assert!(
            rel.collect_tail_probe(
                9,
                sent2 + tlp - Duration::from_micros(1),
                Duration::from_millis(5)
            )
            .is_empty()
        );
        let probe = rel.collect_tail_probe(9, sent2 + tlp, Duration::from_millis(5));
        assert_eq!(probe.len(), 1);
        assert_eq!(probe[0].header.pn, 3);
        assert!(matches!(
            &probe[0].frames[0],
            Frame::Stream { offset: 1, data, .. } if &data[..] == b"b"
        ));
        assert!(rel.inflight_packets.contains_key(&pn1));
        assert!(rel.inflight_packets.contains_key(&pn2));
        assert!(rel.tlp_probe_done);
        assert!(
            rel.collect_tail_probe(9, sent2 + Duration::from_secs(1), Duration::from_millis(5))
                .is_empty()
        );
        let _ = rel.on_ack_received(9, pn2, &[pn2], sent2 + Duration::from_millis(300));
        assert!(!rel.tlp_probe_done);
    }

    #[tokio::test]
    async fn actor_can_send_more_respects_max_inflight_bytes() {
        let mut h = make_actor(EndpointConfig {
            max_inflight_bytes: Some(36),
            ..EndpointConfig::default()
        })
        .await;
        assert!(h.actor.can_send_more());
        let pn = h.actor.reliability.alloc_pn();
        h.actor.reliability.on_packet_sent(
            pn,
            Instant::now(),
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"x") }],
        );
        // 16B header + 19B stream header + 1B payload = 36B == max_inflight_bytes.
        assert!(!h.actor.can_send_more());
        let _ = h.actor.reliability.on_ack_received(1, pn, &[], Instant::now());
        assert!(h.actor.can_send_more());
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
        let mut merge_slab = BytesMut::new();
        assert_eq!(&ConnectionActor::pop_stream_chunk(&mut q, &mut merge_slab, 6)[..], b"abcdef");
        assert_eq!(q.len(), 2);
        assert_eq!(
            &ConnectionActor::pop_stream_chunk(&mut q, &mut merge_slab, 10)[..],
            b"ghijklmnop"
        );
        assert!(q.is_empty());

        let mut q2 = VecDeque::from([Bytes::from_static(b"abcdef")]);
        assert_eq!(&ConnectionActor::pop_stream_chunk(&mut q2, &mut merge_slab, 2)[..], b"ab");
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
        let before = h.actor.metrics.snapshot().packets_sent;
        h.actor.enqueue_write_cmd(StreamWriteCmd::Finish { stream_id: 1 });
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from_static(b"late"),
        });
        h.actor.drain_ready_streams(now, 64).await;
        assert_eq!(h.actor.metrics.snapshot().packets_sent, before);

        // Small write coalesces to the PMTU probe target and arms a probe.
        let mut h = make_actor(EndpointConfig::default()).await;
        let _s = h.actor.add_stream(1);
        h.actor.pmtu.acked_packets = PMTU_WARMUP_ACKS;
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'p'; 100]),
        });
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'p'; 3996]),
        });
        h.actor.drain_ready_streams(now, 64).await;
        assert!(h.actor.pmtu.probe.is_some());
        assert_eq!(h.actor.pmtu.attempts, 1);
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
        assert_eq!(h.actor.metrics.snapshot().packets_retransmitted, 1);
        assert_eq!(recv_packet(&h.peer).await.header.pn, 1);

        h.actor.pmtu.chunk_size = 4;
        h.actor.config.max_chunk_size = 4;
        h.actor.pmtu.attempts = PMTU_MAX_PROBE_ATTEMPTS;
        h.actor.pmtu.probe = Some((77, 4096));
        let retx = Packet {
            header: PacketHeader { cid: 7, pn: 50 },
            frames: vec![
                Frame::Stream { stream_id: 1, offset: 10, data: Bytes::from_static(b"abcdefghij") },
                Frame::Ack { largest_acked: 0, acked_pns: vec![] },
            ],
        };
        h.actor.reliability.insert_inflight(
            50,
            now,
            frames_wire_len(&retx.frames),
            retx.frames.clone(),
        );
        h.actor.send_retransmission(retx, now).await;
        assert!(h.actor.pmtu.done);
        assert_eq!(h.actor.pmtu.probe, None);
        assert!(!h.actor.reliability.inflight_packets.contains_key(&50));
        assert_eq!(
            h.actor.reliability.inflight_bytes(),
            h.actor.reliability.inflight_packets.values().map(|(_, b, _)| *b).sum::<usize>()
        );
        for _ in 0..4 {
            let _ = recv_packet(&h.peer).await;
        }
        assert_eq!(h.actor.metrics.snapshot().packets_retransmitted, 5);

        h.actor.config.outbound_filter = Some(Arc::new(|_, _| false));
        let before = h.actor.metrics.snapshot().packets_sent;
        h.actor
            .emit_packet(
                vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"x") }],
                now,
            )
            .await;
        assert_eq!(h.actor.metrics.snapshot().packets_sent, before);

        h.actor.config.outbound_filter = None;
        let huge = Packet {
            header: PacketHeader { cid: 7, pn: 3 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from(vec![0u8; u16::MAX as usize + 1]),
            }],
        };
        h.actor.send_raw_packet_with_activity(&huge, now, true).await;

        h.actor.socket.connect(h.actor.peer_addr).await.unwrap();
        h.actor.is_connected = true;
        h.actor
            .send_raw_packet_with_activity(
                &Packet { header: PacketHeader { cid: 7, pn: 4 }, frames: vec![] },
                now,
                true,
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
        let conn = spawn_connection(
            (42, peer_addr),
            ConnectionIngress {
                socket: socket.clone(),
                listen_sockets: [Some(socket), None],
                cur_socket_idx: 0,
                pkt_rx,
                batch_pool: new_batch_pool(),
            },
            config.clone(),
            (false, false),
            BudgetPool::new(&config),
        );
        let mut stream = conn.open_stream(1).await.unwrap();
        stream.write_all(b"pto-data").await.unwrap();
        stream.finish().await.unwrap();
        let flush_conn = conn.clone();
        let flush_task = tokio::spawn(async move { flush_conn.flush().await });
        let mut acked = false;
        for _ in 0..20 {
            let pkt = recv_packet(&peer).await;
            let is_stream = pkt.frames.iter().any(|f| matches!(f, Frame::Stream { .. }));
            let ack = Packet {
                header: PacketHeader { cid: 42, pn: 100 },
                frames: vec![Frame::Ack {
                    largest_acked: pkt.header.pn,
                    acked_pns: vec![pkt.header.pn],
                }],
            };
            pkt_tx
                .send(vec![InboundDatagram {
                    src_addr: peer_addr,
                    socket_idx: 0,
                    connected: false,
                    datagram: encode_pkt(&ack),
                }])
                .await
                .unwrap();
            if is_stream {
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
        pkt_tx
            .send(vec![InboundDatagram {
                src_addr: peer_addr,
                socket_idx: 0,
                connected: false,
                datagram: encode_pkt(&stream_pkt),
            }])
            .await
            .unwrap();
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
    async fn actor_drop_closes_budgets_and_wakes_blocked_writer() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let mut stream = h.actor.add_stream(1);
        let conn_flow = h.actor.conn_flow.clone();
        let stream_shared = h.actor.streams[&1].shared.clone();
        let metrics = h.actor.metrics.clone();
        conn_flow.conn_budget.try_reserve(conn_flow.conn_budget.limit()).unwrap();
        stream_shared.try_reserve_stream(stream_shared.budget.limit()).unwrap();

        let pn = h.actor.reliability.alloc_pn();
        h.actor.reliability.on_packet_sent(
            pn,
            Instant::now(),
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"pending") }],
        );
        let (tx, mut rx) = oneshot::channel();
        h.actor.handle_cmd(ConnCmd::Flush { reply: tx }).await;
        assert!(rx.try_recv().is_err());

        let writer = tokio::spawn(async move { stream.write_all(b"blocked").await });
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(!writer.is_finished(), "writer must block on exhausted budgets");

        let ActorHarness { actor, .. } = h;
        drop(actor);

        let err = tokio::time::timeout(Duration::from_secs(1), writer)
            .await
            .expect("blocked writer must wake when actor drops")
            .expect("writer task panicked")
            .expect_err("blocked writer must fail after actor drop");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(rx.await.unwrap().unwrap_err().kind(), io::ErrorKind::ConnectionAborted);
        assert!(conn_flow.conn_budget.is_closed());
        assert!(stream_shared.budget.is_closed());
        assert!(stream_shared.stopped.load(Ordering::Acquire));
        assert!(metrics.closed.load(Ordering::Acquire));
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

    #[tokio::test]
    async fn actor_window_growth_does_not_advertise_before_peer_consumes() {
        let cfg = EndpointConfig {
            max_conn_recv_bytes: Some(128 * 1024),
            ack_delay: Duration::from_secs(1),
            ..EndpointConfig::default()
        };
        let mut h = make_actor(cfg).await;
        let t0 = Instant::now();
        let peer_addr = h.actor.peer_addr;
        let mut eofs = Vec::new();

        let first = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from_static(b"01234567"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&first), &mut eofs, t0).await;
        let mut stream = h.accept_rx.try_recv().unwrap();
        h.actor.flush_control_frames(t0).await;
        let adv = recv_packet(&h.peer).await;
        assert!(adv.frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 64 * 1024 }));
        assert!(adv.frames.contains(&Frame::MaxData { max_offset: 64 * 1024 }));

        h.actor.maybe_sync_budget_activity();
        assert_eq!(h.actor.recv_conn_window, 128 * 1024);
        assert_eq!(h.actor.pop_pending_control_frame(), None);
        assert_eq!(h.actor.sent_max_data, 64 * 1024);

        let mut buf = vec![0u8; 16 * 1024];
        let rest = Packet {
            header: PacketHeader { cid: 7, pn: 2 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 8,
                data: Bytes::from(vec![b'a'; buf.len()]),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&rest), &mut eofs, t0).await;
        stream.read_exact(&mut buf).await.unwrap();
        h.actor.process_stream_credits();
        assert_eq!(
            h.actor.pop_pending_control_frame(),
            Some(Frame::MaxStreamData { stream_id: 1, max_offset: 16 * 1024 + 128 * 1024 })
        );
        assert_eq!(
            h.actor.pop_pending_control_frame(),
            Some(Frame::MaxData { max_offset: 16 * 1024 + 128 * 1024 })
        );
    }

    #[tokio::test]
    async fn actor_recv_window_credits_and_drop_stream() {
        let cfg = EndpointConfig {
            max_conn_recv_bytes: Some(12),
            ack_delay: Duration::from_secs(1),
            ..EndpointConfig::default()
        };
        let mut h = make_actor(cfg).await;
        let t0 = Instant::now();
        let peer_addr = h.actor.peer_addr;
        let mut eofs = Vec::new();

        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from_static(b"01234567"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&pkt), &mut eofs, t0).await;
        let mut stream = h.accept_rx.try_recv().unwrap();
        h.actor.flush_control_frames(t0).await;
        let adv = recv_packet(&h.peer).await;
        assert!(adv.frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 12 }));
        assert!(adv.frames.contains(&Frame::MaxData { max_offset: 12 }));
        assert_eq!(h.actor.streams[&1].sent_max_stream_data, 12);
        assert_eq!(h.actor.sent_max_data, 12);
        assert_eq!(h.actor.conn_unread_bytes, 8);

        let before = h.actor.reliability.pending_ack_count();
        let over = Packet {
            header: PacketHeader { cid: 7, pn: 2 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 8,
                data: Bytes::from_static(b"xxxxx"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&over), &mut eofs, t0).await;
        assert_eq!(h.actor.reliability.pending_ack_count(), before);
        assert_eq!(h.actor.streams[&1].recv_end, 8);
        assert_eq!(h.actor.conn_unread_bytes, 8);

        let mut head = [0u8; 4];
        stream.read_exact(&mut head).await.unwrap();
        assert_eq!(&head, b"0123");
        h.actor.process_stream_credits();
        assert_eq!(h.actor.streams[&1].bytes_read, 4);
        assert_eq!(h.actor.conn_bytes_read, 4);
        assert_eq!(h.actor.conn_unread_bytes, 4);
        assert_eq!(
            h.actor.pop_pending_control_frame(),
            Some(Frame::MaxStreamData { stream_id: 1, max_offset: 16 })
        );
        assert_eq!(h.actor.pop_pending_control_frame(), Some(Frame::MaxData { max_offset: 16 }));

        let fill = Packet {
            header: PacketHeader { cid: 7, pn: 3 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 8,
                data: Bytes::from_static(b"abcd"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&fill), &mut eofs, t0).await;
        assert_eq!(h.actor.streams[&1].recv_end, 12);
        assert_eq!(h.actor.conn_unread_bytes, 8);

        drop(stream);
        h.actor.process_dropped_streams();
        let state = h.actor.streams.get(&1).unwrap();
        assert!(state.recv_stopped);
        assert!(state.fin_queued);
        assert_eq!(state.recv_buf.ooo_bytes(), 0);
        assert_eq!(h.actor.conn_bytes_read, 12);
        assert_eq!(h.actor.conn_unread_bytes, 0);
        assert_eq!(h.actor.pop_pending_control_frame(), Some(Frame::StopSending { stream_id: 1 }));
        assert_eq!(h.actor.pop_pending_control_frame(), Some(Frame::MaxData { max_offset: 24 }));

        let after_stop = h.actor.reliability.pending_ack_count();
        let late = Packet {
            header: PacketHeader { cid: 7, pn: 4 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 12,
                data: Bytes::from_static(b"z"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&late), &mut eofs, t0).await;
        assert_eq!(h.actor.streams[&1].recv_end, 12);
        assert!(h.actor.reliability.pending_ack_count() > after_stop);
    }

    #[tokio::test]
    async fn actor_conn_window_enforced_across_streams() {
        let cfg = EndpointConfig {
            max_conn_recv_bytes: Some(12),
            ack_delay: Duration::from_secs(1),
            ..EndpointConfig::default()
        };
        let mut h = make_actor(cfg).await;
        let t0 = Instant::now();
        let peer_addr = h.actor.peer_addr;
        let mut eofs = Vec::new();

        let p1 = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from_static(b"aaaaaaaa"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&p1), &mut eofs, t0).await;
        let mut s1 = h.accept_rx.try_recv().unwrap();
        let before = h.actor.reliability.pending_ack_count();
        let p2 = Packet {
            header: PacketHeader { cid: 7, pn: 2 },
            frames: vec![Frame::Stream {
                stream_id: 2,
                offset: 0,
                data: Bytes::from_static(b"bbbbbbbb"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&p2), &mut eofs, t0).await;
        let _s2 = h.accept_rx.try_recv().unwrap();
        assert_eq!(h.actor.reliability.pending_ack_count(), before);
        assert_eq!(h.actor.streams[&2].recv_end, 0);
        assert_eq!(h.actor.conn_unread_bytes, 8);

        let mut head = [0u8; 4];
        s1.read_exact(&mut head).await.unwrap();
        h.actor.process_stream_credits();
        assert_eq!(h.actor.conn_bytes_read, 4);
        assert_eq!(h.actor.conn_unread_bytes, 4);
        let mut frames = Vec::new();
        while let Some(frame) = h.actor.pop_pending_control_frame() {
            frames.push(frame);
        }
        assert!(frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 16 }));
        assert!(frames.contains(&Frame::MaxStreamData { stream_id: 2, max_offset: 12 }));
        assert!(frames.contains(&Frame::MaxData { max_offset: 16 }));

        let p3 = Packet {
            header: PacketHeader { cid: 7, pn: 3 },
            frames: vec![Frame::Stream {
                stream_id: 2,
                offset: 0,
                data: Bytes::from_static(b"bbbbbbbb"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&p3), &mut eofs, t0).await;
        assert_eq!(h.actor.streams[&2].recv_end, 8);
        assert_eq!(h.actor.conn_unread_bytes, 12);
    }

    #[tokio::test]
    async fn actor_send_flow_control_blocks_unblocks_and_probes() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let _s = h.actor.add_stream(1);
        assert_eq!(h.actor.streams[&1].peer_max_stream_data, INITIAL_PEER_STREAM_WINDOW);
        assert_eq!(h.actor.peer_max_data, INITIAL_PEER_STREAM_WINDOW);
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'x'; INITIAL_PEER_STREAM_WINDOW as usize + 1]),
        });
        let mut sent = 0usize;
        loop {
            match h.actor.next_stream_frame(1, None) {
                StreamSendOutcome::Frame(Frame::Stream { data, .. }, _, false) => {
                    sent += data.len();
                },
                StreamSendOutcome::Blocked => break,
                other => panic!("unexpected outcome {other:?}"),
            }
        }
        assert_eq!(sent as u64, INITIAL_PEER_STREAM_WINDOW);
        assert!(h.actor.blocked_send_streams.contains(&1));
        assert!(h.actor.streams[&1].peer_blocked);

        let t0 = Instant::now();
        h.actor.sync_flow_probe(Some(t0), false);
        assert_eq!(
            h.actor.flow_probe_at.unwrap().saturating_duration_since(t0),
            Duration::from_millis(70)
        );
        h.actor.send_flow_probe(h.actor.flow_probe_at.unwrap()).await;
        let probe = recv_packet(&h.peer).await;
        assert_eq!(probe.frames, vec![Frame::WindowProbe { stream_id: 1 }]);
        assert_eq!(h.actor.flow_probe_backoff, Duration::from_millis(140));
        for _ in 0..12 {
            let now = h.actor.flow_probe_at.unwrap();
            h.actor.send_flow_probe(now).await;
            let _ = recv_packet(&h.peer).await;
        }
        assert_eq!(h.actor.flow_probe_backoff, FLOW_PROBE_MAX_BACKOFF);

        h.actor.handle_max_stream_data(1, INITIAL_PEER_STREAM_WINDOW + 1);
        h.actor.handle_max_data(INITIAL_PEER_STREAM_WINDOW + 1);
        assert!(h.actor.blocked_send_streams.is_empty());
        assert!(h.actor.ready_send_streams.contains(&1));
        assert_eq!(h.actor.flow_probe_at, None);
        assert_eq!(h.actor.flow_probe_backoff, Duration::ZERO);
        let (frame, _, is_fin) = expect_stream_frame(h.actor.next_stream_frame(1, None));
        assert!(!is_fin);
        assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 1));

        let mut h = make_actor(EndpointConfig::default()).await;
        let _s1 = h.actor.add_stream(1);
        let _s2 = h.actor.add_stream(2);
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'x'; INITIAL_PEER_STREAM_WINDOW as usize + 1]),
        });
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 2,
            data: Bytes::from(vec![b'y'; 100]),
        });
        loop {
            match h.actor.next_stream_frame(1, None) {
                StreamSendOutcome::Frame(_, _, false) => {},
                StreamSendOutcome::Blocked => break,
                other => panic!("unexpected outcome {other:?}"),
            }
        }
        assert!(matches!(h.actor.next_stream_frame(2, None), StreamSendOutcome::Blocked));
        assert!(h.actor.blocked_send_streams.contains(&1));
        assert!(h.actor.blocked_send_streams.contains(&2));

        h.actor.handle_max_data(INITIAL_PEER_STREAM_WINDOW + 200);
        assert!(h.actor.blocked_send_streams.contains(&1));
        assert!(!h.actor.blocked_send_streams.contains(&2));
        let (frame, _, _) = expect_stream_frame(h.actor.next_stream_frame(2, None));
        assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 100));

        h.actor.handle_max_stream_data(1, INITIAL_PEER_STREAM_WINDOW + 1);
        assert!(h.actor.blocked_send_streams.is_empty());
        let (frame, _, _) = expect_stream_frame(h.actor.next_stream_frame(1, None));
        assert!(matches!(frame, Frame::Stream { data, .. } if data.len() == 1));
    }

    #[tokio::test]
    async fn actor_stop_sending_stops_writes_but_keeps_reads_and_releases_budget() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let mut stream = h.actor.add_stream(1);
        let t0 = Instant::now();
        let peer_addr = h.actor.peer_addr;
        let mut eofs = Vec::new();
        let incoming = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from_static(b"hi"),
            }],
        };
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&incoming), &mut eofs, t0).await;

        let conn_flow = h.actor.conn_flow.clone();
        let stream_shared = h.actor.streams[&1].shared.clone();
        let base_conn = conn_flow.conn_budget.used();
        stream_shared.try_reserve_stream(100).unwrap();
        conn_flow.conn_budget.try_reserve(100).unwrap();
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'a'; 100]),
        });
        assert_eq!(h.actor.send_buffered_bytes, 100);
        assert_eq!(h.actor.streams[&1].send_queue.len(), 1);

        h.actor.handle_stop_sending(1);
        assert_eq!(conn_flow.conn_budget.used(), base_conn);
        assert!(stream_shared.budget.is_closed());
        assert_eq!(h.actor.send_buffered_bytes, 0);
        let state = h.actor.streams.get(&1).unwrap();
        assert!(state.send_budget.is_none());
        assert!(state.stopped_by_peer);
        assert!(state.send_queue.is_empty());
        assert!(!state.fin_queued);
        assert!(state.fin_sent);
        assert!(matches!(h.actor.next_stream_frame(1, None), StreamSendOutcome::Empty));

        assert_eq!(stream.write(b"x").await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(stream.flush().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(stream.finish().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        let mut buf = [0u8; 2];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hi");
    }

    #[test]
    fn send_budget_merges_contiguous_acks_and_caps_at_written_end() {
        let mut budget =
            SendBudget { acked_offset: 0, written_end: 1000, acked_ranges: BTreeMap::new() };
        assert_eq!(budget.record_ack(200, 100), 0);
        assert_eq!(budget.record_ack(0, 100), 100);
        assert_eq!(budget.acked_offset, 100);
        assert_eq!(budget.record_ack(100, 100), 200);
        assert_eq!(budget.acked_offset, 300);
        assert_eq!(budget.record_ack(200, 100), 0);
        assert_eq!(budget.record_ack(0, 100), 0);
        assert_eq!(budget.record_ack(300, 5000), 700);
        assert_eq!(budget.acked_offset, 1000);
        assert_eq!(budget.record_ack(1000, 10), 0);
    }

    #[tokio::test]
    async fn actor_releases_send_budget_once_per_contiguous_ack() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let _s = h.actor.add_stream(1);
        let conn_flow = h.actor.conn_flow.clone();
        let stream_shared = h.actor.streams[&1].shared.clone();
        let base_conn = conn_flow.conn_budget.used();
        stream_shared.try_reserve_stream(200).unwrap();
        conn_flow.conn_budget.try_reserve(200).unwrap();
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'x'; 200]),
        });
        let t0 = Instant::now();
        h.actor.reliability.on_packet_sent(
            1,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from(vec![b'x'; 100]) }],
        );
        h.actor.reliability.on_packet_sent(
            2,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 100, data: Bytes::from(vec![b'x'; 100]) }],
        );
        let _ = h.actor.reliability.on_ack_received(7, 2, &[2], t0);
        h.actor.release_acked_send_budget();
        assert_eq!(conn_flow.conn_budget.used(), base_conn + 200);
        assert_eq!(stream_shared.budget.used(), 200);
        let _ = h.actor.reliability.on_ack_received(7, 1, &[1], t0);
        h.actor.release_acked_send_budget();
        assert_eq!(conn_flow.conn_budget.used(), base_conn);
        assert_eq!(stream_shared.budget.used(), 0);
        assert_eq!(h.actor.send_buffered_bytes, 0);
        let _ = h.actor.reliability.on_ack_received(7, 2, &[1, 2], t0);
        h.actor.release_acked_send_budget();
        assert_eq!(conn_flow.conn_budget.used(), base_conn);
        assert_eq!(stream_shared.budget.used(), 0);
    }

    #[tokio::test]
    async fn actor_orphan_budget_releases_on_late_ack() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let s = h.actor.add_stream(9);
        h.actor.conn_flow.conn_budget.try_reserve(50).unwrap();
        h.actor.streams[&9].shared.try_reserve_stream(50).unwrap();
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 9,
            data: Bytes::from(vec![b'z'; 50]),
        });
        let st = h.actor.streams.get_mut(&9).unwrap();
        st.fin_sent = true;
        st.recv_stopped = true;
        drop(s);
        h.actor.retire_if_done(9);
        assert!(h.actor.orphan_budgets.contains_key(&9));
        let t0 = Instant::now();
        h.actor.reliability.on_packet_sent(
            10,
            t0,
            vec![Frame::Stream { stream_id: 9, offset: 0, data: Bytes::from(vec![b'z'; 50]) }],
        );
        let _ = h.actor.reliability.on_ack_received(7, 10, &[10], t0);
        h.actor.release_acked_send_budget();
        assert!(!h.actor.orphan_budgets.contains_key(&9));
        assert_eq!(h.actor.conn_flow.conn_budget.used(), 0);
        assert_eq!(h.actor.send_buffered_bytes, 0);
    }

    #[tokio::test]
    async fn actor_stream_budget_dynamically_scales_with_active_stream_count() {
        let mut h = make_actor(EndpointConfig::default()).await;
        let _s1 = h.actor.add_stream(1);
        let _s2 = h.actor.add_stream(2);
        assert_eq!(h.actor.streams[&1].shared.budget.limit(), SEND_CONN_FLOOR);

        h.actor.conn_flow.conn_budget.try_reserve(10).unwrap();
        h.actor.streams[&1].shared.try_reserve_stream(10).unwrap();
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'x'; 10]),
        });
        h.actor.maybe_sync_budget_activity();
        assert_eq!(h.actor.streams[&1].shared.budget.limit(), 2 * 1024 * 1024);

        h.actor.conn_flow.conn_budget.try_reserve(10).unwrap();
        h.actor.streams[&2].shared.try_reserve_stream(10).unwrap();
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 2,
            data: Bytes::from(vec![b'y'; 10]),
        });
        assert_eq!(h.actor.streams[&1].shared.budget.limit(), 1024 * 1024);
        assert_eq!(h.actor.streams[&2].shared.budget.limit(), 1024 * 1024);

        h.actor.handle_stop_sending(2);
        assert_eq!(h.actor.streams[&1].shared.budget.limit(), 2 * 1024 * 1024);
    }

    #[tokio::test]
    async fn actor_stream_budget_respects_small_connection_budget() {
        let config =
            EndpointConfig { max_send_buffer_bytes: Some(128 * 1024), ..EndpointConfig::default() };
        let mut h = make_actor(config).await;
        let _s1 = h.actor.add_stream(1);
        let _s2 = h.actor.add_stream(2);
        assert_eq!(h.actor.streams[&1].shared.budget.limit(), SEND_CONN_FLOOR);
        h.actor.conn_flow.conn_budget.try_reserve(10).unwrap();
        h.actor.streams[&1].shared.try_reserve_stream(10).unwrap();
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 1,
            data: Bytes::from(vec![b'x'; 10]),
        });
        h.actor.maybe_sync_budget_activity();
        assert_eq!(h.actor.streams[&1].shared.budget.limit(), 128 * 1024);
        h.actor.conn_flow.conn_budget.try_reserve(10).unwrap();
        h.actor.streams[&2].shared.try_reserve_stream(10).unwrap();
        h.actor.enqueue_write_cmd(StreamWriteCmd::Data {
            stream_id: 2,
            data: Bytes::from(vec![b'y'; 10]),
        });
        assert_eq!(h.actor.streams[&1].shared.budget.limit(), 64 * 1024);
        assert_eq!(h.actor.streams[&2].shared.budget.limit(), 64 * 1024);
    }

    #[test]
    fn reliability_tracks_and_retransmits_reliable_control_frames() {
        let mut rel = ReliabilityState::new(16, 4, 32, None);
        let t0 = Instant::now();
        rel.on_packet_sent(1, t0, vec![Frame::MaxData { max_offset: 100 }]);
        rel.on_packet_sent(2, t0, vec![Frame::WindowProbe { stream_id: 1 }]);
        rel.on_packet_sent(3, t0, vec![Frame::StopSending { stream_id: 2 }]);
        rel.on_packet_sent(4, t0, vec![Frame::MaxStreamData { stream_id: 1, max_offset: 50 }]);
        assert_eq!(rel.inflight_len(), 3);
        let retransmitted = rel.collect_pto_retransmissions(
            9,
            t0 + Duration::from_secs(1),
            Duration::from_millis(70),
        );
        let frames: Vec<Frame> = retransmitted.iter().flat_map(|pkt| pkt.frames.clone()).collect();
        assert!(frames.contains(&Frame::MaxData { max_offset: 100 }));
        assert!(frames.contains(&Frame::StopSending { stream_id: 2 }));
        assert!(frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 50 }));
        assert!(!frames.iter().any(|f| matches!(f, Frame::WindowProbe { .. })));
    }

    #[tokio::test]
    async fn actor_window_probe_replies_with_reliable_limits() {
        let cfg = EndpointConfig { max_conn_recv_bytes: Some(2048), ..EndpointConfig::default() };
        let mut h = make_actor(cfg).await;
        let _s = h.actor.add_stream(1);
        let now = Instant::now();
        h.actor.flush_control_frames(now).await;
        let initial = recv_packet(&h.peer).await;
        assert!(initial.frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 2048 }));
        assert!(initial.frames.contains(&Frame::MaxData { max_offset: 2048 }));

        let before = h.actor.reliability.pending_ack_count();
        let probe = Packet {
            header: PacketHeader { cid: 7, pn: 1 },
            frames: vec![Frame::WindowProbe { stream_id: 1 }],
        };
        let mut eofs = Vec::new();
        let peer_addr = h.actor.peer_addr;
        feed_datagram(&mut h.actor, peer_addr, encode_pkt(&probe), &mut eofs, now).await;
        assert_eq!(h.actor.reliability.pending_ack_count(), before);
        h.actor.flush_control_frames(now).await;
        let reply = recv_packet(&h.peer).await;
        assert!(reply.frames.contains(&Frame::MaxStreamData { stream_id: 1, max_offset: 2048 }));
        assert!(reply.frames.contains(&Frame::MaxData { max_offset: 2048 }));
    }

    #[test]
    fn auto_tune_fast_expand_slow_decay_and_slow_rate_guard() {
        let t0 = Instant::now();
        let rtt = Some(Duration::from_millis(100));
        let share = 76 * 1024 * 1024;
        let mut at = AutoTuneWindow::new(t0);
        assert_eq!(at.target(), AUTO_TUNE_BASE_BYTES);
        assert!(at.next_decay_at().is_none());

        // Slow rate: < 50% of 2 MiB across separate 2*RTT windows must not expand.
        assert!(!at.record_progress(512 * 1024, t0, rtt, share));
        assert!(!at.record_progress(512 * 1024, t0 + Duration::from_millis(250), rtt, share));
        assert_eq!(at.target(), AUTO_TUNE_BASE_BYTES);

        // Fast rate: >= 50% of 2 MiB within one RTT doubles target -> 4 MiB -> 8 MiB.
        assert!(at.record_progress(1024 * 1024, t0 + Duration::from_millis(300), rtt, share));
        assert_eq!(at.target(), 4 * 1024 * 1024);
        assert!(at.next_decay_at().is_some());
        assert!(at.record_progress(2 * 1024 * 1024, t0 + Duration::from_millis(350), rtt, share));
        assert_eq!(at.target(), 8 * 1024 * 1024);

        // Gentle decay: 1s low-utilization is streak 1 (no shrink yet); 2nd 1s halves 8 MiB -> 4 MiB.
        assert!(!at.maybe_decay(t0 + Duration::from_millis(1400), rtt));
        assert_eq!(at.target(), 8 * 1024 * 1024);
        assert!(at.maybe_decay(t0 + Duration::from_millis(2500), rtt));
        assert_eq!(at.target(), 4 * 1024 * 1024);
        assert!(!at.maybe_decay(t0 + Duration::from_millis(3600), rtt));
        assert!(at.maybe_decay(t0 + Duration::from_millis(4700), rtt));
        assert_eq!(at.target(), AUTO_TUNE_BASE_BYTES);
        assert!(at.next_decay_at().is_none());
    }

    #[test]
    fn adaptive_cwnd_growth_guarded_when_app_limited_above_ramp() {
        let mut rel = ReliabilityState::new(1024 * 1024, 16 * 1024, 64 * 1024 * 1024, Some(3));
        let t0 = Instant::now();
        // Send only 10 KiB when cwnd is 1 MiB (inflight_before << cwnd/2) -> adaptive ACK must not inflate cwnd.
        rel.on_packet_sent(
            1,
            t0,
            vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from(vec![b'a'; 10_000]) }],
        );
        let _ = rel.retire_ack_frame((1, &[1]), t0 + Duration::from_millis(50), true);
        assert_eq!(rel.cwnd_bytes(), 1024 * 1024);

        // When inflight >= cwnd/2, adaptive ACK grows cwnd past 2 MiB up to dynamic max_cwnd_bytes.
        for pn in 2u64..62 {
            rel.on_packet_sent(
                pn,
                t0 + Duration::from_millis(60),
                vec![Frame::Stream {
                    stream_id: 1,
                    offset: pn * 10_000,
                    data: Bytes::from(vec![b'b'; 10_000]),
                }],
            );
        }
        assert!(rel.inflight_bytes() >= rel.cwnd_bytes() / 2);
        let _ = rel.retire_ack_frame((2, &[2]), t0 + Duration::from_millis(110), true);
        assert!(rel.cwnd_bytes() > 1024 * 1024);
    }
}
