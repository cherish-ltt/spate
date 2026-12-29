use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rustc_hash::FxHashMap;

use super::bbr::{AckContext, BbrState, LossContext, RateSample};
use crate::budget::AUTO_TUNE_BASE_BYTES;
use crate::protocol::{
    ACK_FLAG_HAS_BITMAP, ACK_FLAG_TRUNCATED, AckRange, FRAME_TYPE_ACK, Frame, PACKET_HEADER_LEN,
    Packet, PacketHeader, put_varint_slice, varint_len,
};

pub(super) const MAX_ACK_RANGES: usize = 128;
const MAX_QUIC_ACK_RANGES: usize = 512;
const RECV_WINDOW_WORDS: usize = 256;
const RECV_WINDOW_BITS: usize = RECV_WINDOW_WORDS * 64; // 16384 PNs
const DEFAULT_PEER_MAX_ACK_DELAY: Duration = Duration::from_millis(25);
const MAX_PEER_MAX_ACK_DELAY: Duration = Duration::from_millis(16_383);
const MAX_RETX_ALIASES: usize = 4096;
const DEFAULT_PKT_THRESH: u64 = 3;
const MAX_REORDER_PKT_THRESH: u64 = 4096;
const REORDER_DECAY_ACK_INTERVAL: u64 = 512;
const MAX_REO_TIME_CAP: Duration = Duration::from_millis(250);
const REO_RTT_MAX_CAP: Duration = Duration::from_secs(2);
const INITIAL_REO_WND_NUM: u32 = 1; // srtt * 1 / 8
const MAX_REO_WND_NUM: u32 = 4; // srtt * 4 / 8 = srtt / 2
const MAX_PTO_PROBES: usize = 2;

/// A retransmission payload queued for paced transmission, awaiting single PN allocation at
/// actual wire send time so queued packets never create phantom PN holes.
#[derive(Debug)]
pub(super) struct QueuedRetx {
    pub(super) gid: u64,
    pub(super) frames: Vec<Frame>,
}

#[derive(Clone, Copy, Debug)]
struct SendMeta {
    delivered_at_send: u64,
    delivered_time_at_send: Instant,
    first_sent_time: Instant,
    untruncate_seq: u64,
    is_app_limited: bool,
}

#[derive(Clone, Copy, Debug)]
struct RetxAlias {
    gid: u64,
    sent_at: Instant,
    wire_bytes: usize,
    from_loss: bool,
    has_handshake_done: bool,
    meta: Option<SendMeta>,
    /// Fast-path single stream span `(stream_id, offset, len)` so late ACKs arriving while a
    /// retransmission is still queued in `retx_queue` still release `SendBudget` immediately.
    stream_span: Option<(u64, u64, u32)>,
}

/// Compact inline storage for in-flight packet frames: avoids a heap `Vec<Frame>` allocation for
/// the common single-STREAM-frame 1-RTT data packet (~99% of traffic).
#[derive(Debug, Clone)]
pub enum InflightFrames {
    SingleStream { stream_id: u64, offset: u64, data: Bytes },
    Multi(Vec<Frame>),
    Empty,
}

impl InflightFrames {
    #[inline]
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty) || matches!(self, Self::Multi(v) if v.is_empty())
    }

    #[inline]
    fn has_ack_eliciting(&self) -> bool {
        match self {
            Self::SingleStream { .. } => true,
            Self::Multi(v) => v.iter().any(Frame::is_ack_eliciting),
            Self::Empty => false,
        }
    }

    #[inline]
    fn push_acked_stream_spans(&self, out: &mut Vec<(u64, u64, u64)>) {
        match self {
            Self::SingleStream { stream_id, offset, data } => {
                if !data.is_empty() {
                    out.push((*stream_id, *offset, data.len() as u64));
                }
            },
            Self::Multi(v) => {
                for frame in v {
                    if let Frame::Stream { stream_id, offset, data } = frame
                        && !data.is_empty()
                    {
                        out.push((*stream_id, *offset, data.len() as u64));
                    }
                }
            },
            Self::Empty => {},
        }
    }

    fn into_ack_eliciting_vec(self, pool: &mut Vec<Vec<Frame>>) -> Vec<Frame> {
        match self {
            Self::SingleStream { stream_id, offset, data } => {
                let mut v = pool.pop().unwrap_or_default();
                v.push(Frame::Stream { stream_id, offset, data });
                v
            },
            Self::Multi(mut v) => {
                v.retain(Frame::is_ack_eliciting);
                v
            },
            Self::Empty => Vec::new(),
        }
    }

    fn clone_ack_eliciting_into(&self, out: &mut Vec<Frame>) {
        match self {
            Self::SingleStream { stream_id, offset, data } => {
                out.push(Frame::Stream {
                    stream_id: *stream_id,
                    offset: *offset,
                    data: data.clone(),
                });
            },
            Self::Multi(v) => {
                out.extend(v.iter().filter(|f| f.is_ack_eliciting()).cloned());
            },
            Self::Empty => {},
        }
    }
}

/// Unified in-flight packet record combining wire metadata, BBR rate-sample metadata, and inline
/// frame storage in a single `BTreeMap` entry (eliminates the parallel `send_meta` `FxHashMap`).
#[derive(Debug, Clone)]
pub struct InflightEntry {
    pub sent_at: Instant,
    pub wire_bytes: usize,
    pub frames: InflightFrames,
    meta: SendMeta,
    pub(crate) has_handshake_done: bool,
}

#[derive(Clone, Copy)]
pub(super) enum PtoMode {
    Rto,
    Adaptive,
    InitialProbe,
}

/// Fixed-size 16384-bit sliding reception window (zero heap allocation, 2 KiB inline).
/// Bit `i` (`0..16384`) represents packet number `largest - i`.
#[derive(Debug)]
struct RecvPnWindow {
    largest: u64,
    has_any: bool,
    words: [u64; RECV_WINDOW_WORDS],
}

impl Default for RecvPnWindow {
    fn default() -> Self {
        Self { largest: 0, has_any: false, words: [0; RECV_WINDOW_WORDS] }
    }
}

struct AckSnapshot {
    largest: u64,
    first_range: u64,
    range_cnt: usize,
    bitmap: Option<(u64, u128)>,
    truncated: bool,
}

impl RecvPnWindow {
    #[inline]
    fn shift_left(&mut self, shift: u64) {
        if shift == 1 {
            let mut carry = 0u64;
            for w in &mut self.words {
                let next_carry = *w >> 63;
                *w = (*w << 1) | carry;
                carry = next_carry;
            }
            return;
        }
        if shift >= RECV_WINDOW_BITS as u64 {
            self.words = [0; RECV_WINDOW_WORDS];
            return;
        }
        let word_shift = (shift / 64) as usize;
        let bit_shift = (shift % 64) as u32;
        for i in (0..RECV_WINDOW_WORDS).rev() {
            if i < word_shift {
                self.words[i] = 0;
            } else {
                let src = i - word_shift;
                let mut v = self.words[src] << bit_shift;
                if bit_shift != 0 && src > 0 {
                    v |= self.words[src - 1] >> (64 - bit_shift);
                }
                self.words[i] = v;
            }
        }
    }

    /// Inserts `pn` into the window and returns `true` if `pn` advanced `largest`.
    #[inline]
    fn insert(&mut self, pn: u64) -> bool {
        if !self.has_any {
            self.has_any = true;
            self.largest = pn;
            self.words = [0; RECV_WINDOW_WORDS];
            self.words[0] = 1;
            return true;
        }
        if pn > self.largest {
            let shift = pn - self.largest;
            self.shift_left(shift);
            self.words[0] |= 1;
            self.largest = pn;
            return true;
        }
        let diff = (self.largest - pn) as usize;
        if diff < RECV_WINDOW_BITS {
            self.words[diff / 64] |= 1u64 << (diff % 64);
        }
        false
    }

    #[inline]
    fn count_ones_from(&self, start: usize) -> usize {
        let mut pos = start;
        while pos < RECV_WINDOW_BITS {
            let w = self.words[pos / 64] >> (pos % 64);
            let avail = 64 - (pos % 64);
            let ones = (w.trailing_ones() as usize).min(avail);
            pos += ones;
            if ones < avail {
                break;
            }
        }
        pos - start
    }

    #[inline]
    fn count_zeros_from(&self, start: usize) -> usize {
        let mut pos = start;
        while pos < RECV_WINDOW_BITS {
            let w = self.words[pos / 64] >> (pos % 64);
            let avail = 64 - (pos % 64);
            let zeros = (w.trailing_zeros() as usize).min(avail);
            pos += zeros;
            if zeros < avail {
                break;
            }
        }
        pos - start
    }

    #[inline]
    fn extract_u128_from(&self, start: usize) -> u128 {
        let mut bits = 0u128;
        let end = (start + 128).min(RECV_WINDOW_BITS);
        for pos in start..end {
            if ((self.words[pos / 64] >> (pos % 64)) & 1) != 0 {
                bits |= 1u128 << (pos - start);
            }
        }
        bits
    }

    #[inline]
    fn has_any_from(&self, start: usize) -> bool {
        if start >= RECV_WINDOW_BITS {
            return false;
        }
        let first_word = start / 64;
        if (self.words[first_word] >> (start % 64)) != 0 {
            return true;
        }
        self.words[first_word + 1..].iter().any(|&w| w != 0)
    }

    /// Extracts a non-destructive hybrid Range + optional 128-bit Bitmap ACK snapshot.
    fn build_snapshot(
        &self,
        max_ranges: usize,
        max_bytes: usize,
        ack_delay_us: u64,
        ranges_out: &mut [AckRange; MAX_ACK_RANGES],
    ) -> Option<AckSnapshot> {
        if !self.has_any {
            return None;
        }
        let largest = self.largest;
        let ones = self.count_ones_from(0);
        let first_range = (ones.saturating_sub(1)) as u64;
        let header_len =
            2 + varint_len(largest) + varint_len(ack_delay_us) + varint_len(first_range) + 1;
        if header_len > max_bytes {
            return None;
        }
        let mut used = header_len;
        let mut pos = ones;
        let mut range_cnt = 0usize;
        let mut bitmap = None;
        let mut truncated = false;
        let cap_ranges = max_ranges.min(MAX_ACK_RANGES);

        while pos < RECV_WINDOW_BITS {
            let zeros = self.count_zeros_from(pos);
            if pos + zeros >= RECV_WINDOW_BITS {
                break;
            }
            let gap = (zeros - 1) as u64;
            let next_pos = pos + zeros;
            let run = self.count_ones_from(next_pos);
            let len = (run - 1) as u64;
            let pair_len = varint_len(gap) + varint_len(len);
            if range_cnt < cap_ranges && used + pair_len <= max_bytes {
                ranges_out[range_cnt] = AckRange { gap, len };
                range_cnt += 1;
                used += pair_len;
                pos = next_pos + run;
            } else {
                let bm_len = varint_len(gap) + 16;
                if used + bm_len <= max_bytes {
                    let bits = self.extract_u128_from(next_pos);
                    bitmap = Some((gap, bits));
                    truncated = self.has_any_from(next_pos + 128);
                } else {
                    truncated = true;
                }
                break;
            }
        }
        Some(AckSnapshot { largest, first_range, range_cnt, bitmap, truncated })
    }

    /// Extracts a non-destructive RFC 9000 §19.3 `ACK (0x02)` snapshot using exact QUIC VarInt
    /// length accounting (`crate::quic::varint::encoded_len`), filling up to `MAX_QUIC_ACK_RANGES`
    /// ranges within `max_bytes`. Returns `(largest, first_range, range_cnt, truncated)`.
    fn build_quic_snapshot(
        &self,
        max_bytes: usize,
        ack_delay_encoded: u64,
        ranges_out: &mut [AckRange; MAX_QUIC_ACK_RANGES],
    ) -> Option<(u64, u64, usize, bool)> {
        if !self.has_any {
            return None;
        }
        let largest = self.largest;
        let ones = self.count_ones_from(0);
        let first_range = (ones.saturating_sub(1)) as u64;
        // Frame type (1B) + largest_acked + ack_delay + range_count + first_range
        let base_header = 1
            + crate::quic::varint::encoded_len(largest)
            + crate::quic::varint::encoded_len(ack_delay_encoded)
            + crate::quic::varint::encoded_len(first_range);
        if base_header + 1 > max_bytes {
            return None;
        }
        let mut used = base_header;
        let mut pos = ones;
        let mut range_cnt = 0usize;
        let mut truncated = false;

        while pos < RECV_WINDOW_BITS {
            let zeros = self.count_zeros_from(pos);
            if pos + zeros >= RECV_WINDOW_BITS {
                break;
            }
            if range_cnt >= MAX_QUIC_ACK_RANGES {
                truncated = true;
                break;
            }
            let gap = (zeros - 1) as u64;
            let next_pos = pos + zeros;
            let run = self.count_ones_from(next_pos);
            let len = (run - 1) as u64;
            let pair_len =
                crate::quic::varint::encoded_len(gap) + crate::quic::varint::encoded_len(len);
            let next_cnt_len = crate::quic::varint::encoded_len((range_cnt + 1) as u64);
            if used + next_cnt_len + pair_len <= max_bytes {
                ranges_out[range_cnt] = AckRange { gap, len };
                range_cnt += 1;
                used += pair_len;
                pos = next_pos + run;
            } else {
                truncated = true;
                break;
            }
        }
        Some((largest, first_range, range_cnt, truncated))
    }
}

/// Decoded ACK frame metadata passed into `ReliabilityState::retire_ack_ranges`.
pub(super) struct AckInput<'a> {
    pub(super) largest_acked: u64,
    pub(super) ack_delay_us: u64,
    pub(super) first_range: u64,
    pub(super) ranges: &'a [AckRange],
    pub(super) bitmap: Option<(u64, u128)>,
    pub(super) truncated: bool,
}

/// Pure deterministic reliability, congestion-window, and ACK state machine.
#[derive(Debug, Default)]
pub struct ReliabilityState {
    next_pn: u64,
    pub inflight_packets: BTreeMap<u64, InflightEntry>,
    inflight_bytes: usize,
    handshake_done_acked: bool,
    handshake_done_lost: bool,
    recv_window: RecvPnWindow,
    largest_received_at: Option<Instant>,
    ack_needed: bool,
    ack_eliciting_since_ack: usize,
    pub(super) largest_received_pn: u64,
    largest_acked_pn: u64,
    ack_coverage_floor: u64,
    untruncate_seq: u64,
    recovery_end_pn: u64,
    cwnd_bytes: usize,
    min_cwnd_bytes: usize,
    max_cwnd_bytes: usize,
    prior_cwnd_bytes: Option<usize>,
    fast_loss_threshold: Option<u64>,
    pkt_thresh: u64,
    reo_wnd_num: u32,
    observed_reordering_pkts: u64,
    observed_reordering_time: Duration,
    observed_reordered_rtt: Duration,
    latest_reordered_rtt: Option<Duration>,
    largest_acked_sent_at: Option<Instant>,
    largest_acked_at: Option<Instant>,
    peer_ack_delay_est: Duration,
    peer_max_ack_delay: Duration,
    fast_lane_ack_pending: bool,
    clean_acks_since_reorder: u64,
    spurious_losses: u64,
    srtt: Option<Duration>,
    latest_rtt: Option<Duration>,
    min_rtt: Option<Duration>,
    rttvar: Duration,
    pto_backoff: u32,
    pub(super) tlp_probe_done: bool,
    pub(super) loss_ewma: u32,
    pub(super) dup_group: FxHashMap<u64, u64>,
    group_members: FxHashMap<u64, Vec<u64>>,
    retx_aliases: BTreeMap<u64, RetxAlias>,
    group_aliases: FxHashMap<u64, Vec<u64>>,
    pending_retx_groups: FxHashMap<u64, u32>,
    group_extra_spans: FxHashMap<u64, Vec<(u64, u64, u64)>>,
    pub(super) acked_stream_data: Vec<(u64, u64, u64)>,
    delivered_bytes: u64,
    delivered_time: Option<Instant>,
    first_sent_time: Option<Instant>,
    app_limited_until: u64,
    bbr: BbrState,
    frame_pool: Vec<Vec<Frame>>,
    scan_scratch: Vec<u64>,
    group_scratch: Vec<u64>,
}

pub(super) fn frames_wire_len(frames: &[Frame]) -> usize {
    PACKET_HEADER_LEN + frames.iter().map(Frame::encoded_len).sum::<usize>()
}

#[derive(Default)]
struct AckRetireAcc {
    newly_acked: usize,
    acked_bytes: usize,
    largest_sent_at: Option<Instant>,
    best_sample: Option<(Instant, SendMeta)>,
    max_reorder_gap: u64,
    max_reorder_time: Duration,
    max_reordered_rtt: Duration,
    saw_spurious_loss: bool,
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
        let cwnd_bytes = initial_cwnd_bytes.clamp(min_cwnd_bytes, max_cwnd_bytes);
        let pkt_thresh =
            fast_loss_threshold.unwrap_or(DEFAULT_PKT_THRESH).clamp(1, MAX_REORDER_PKT_THRESH);
        Self {
            next_pn: 1,
            cwnd_bytes,
            min_cwnd_bytes,
            max_cwnd_bytes,
            fast_loss_threshold,
            pkt_thresh,
            reo_wnd_num: INITIAL_REO_WND_NUM,
            peer_max_ack_delay: DEFAULT_PEER_MAX_ACK_DELAY,
            bbr: BbrState::new(cwnd_bytes),
            ..Self::default()
        }
    }

    /// Updates the peer's advertised `max_ack_delay` transport parameter (RFC 9000 §18.2).
    #[inline]
    pub(crate) fn set_peer_max_ack_delay(&mut self, max_ack_delay: Duration) {
        self.peer_max_ack_delay = max_ack_delay.min(MAX_PEER_MAX_ACK_DELAY);
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn peer_max_ack_delay(&self) -> Duration {
        self.peer_max_ack_delay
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
        self.ack_needed
    }
    #[inline]
    pub fn pending_ack_count(&self) -> usize {
        self.ack_eliciting_since_ack
    }
    pub fn srtt(&self) -> Option<Duration> {
        self.srtt
    }
    pub(super) fn min_rtt(&self) -> Option<Duration> {
        self.min_rtt
    }
    #[inline]
    pub fn spurious_retransmissions(&self) -> u64 {
        self.spurious_losses
    }
    /// Returns the packet-distance threshold for declaring an isolated PMTU probe lost on ACK.
    /// When path reordering is active, returns `None` so probes wait for `probe_timeout` instead
    /// of falsely failing under jitter/reordering.
    #[inline]
    pub(super) fn pmtu_probe_pkt_thresh(&self) -> Option<u64> {
        if self.reordering_active() { None } else { self.effective_pkt_thresh() }
    }
    #[inline]
    pub(super) fn effective_pkt_thresh(&self) -> Option<u64> {
        let base = self.fast_loss_threshold?;
        let mut thresh = self.pkt_thresh.max(base);
        if self.observed_reordering_pkts > 0 {
            let dyn_thresh = self
                .observed_reordering_pkts
                .saturating_add(self.observed_reordering_pkts / 2)
                .saturating_add(4);
            thresh = thresh.max(dyn_thresh);
        }
        Some(thresh.min(MAX_REORDER_PKT_THRESH))
    }
    #[inline]
    pub(super) fn pacing_rate_bps(&self) -> Option<f64> {
        self.fast_loss_threshold.and_then(|_| self.bbr.pacing_rate_bps())
    }
    /// Observed non-congestive loss rate (0.0..=1.0), returning 0.0 while bottleneck queuing
    /// is detected so adaptive FEC never amplifies congestive loss.
    #[allow(dead_code)]
    #[inline]
    pub(super) fn non_congested_loss_rate(&self) -> f64 {
        if self.fast_loss_threshold.is_some() {
            if self.bbr.is_non_congested(self.srtt) { self.bbr.loss_rate() } else { 0.0 }
        } else if !self.is_congested() {
            (self.loss_ewma as f64) / 1024.0
        } else {
            0.0
        }
    }
    #[inline]
    pub(super) fn mark_app_limited(&mut self) {
        let until = self.delivered_bytes.saturating_add(self.inflight_bytes as u64);
        if until > self.delivered_bytes {
            self.app_limited_until = until;
        }
    }

    #[inline]
    fn snapshot_send_meta(&mut self, now: Instant) -> SendMeta {
        if self.inflight_bytes == 0 {
            self.first_sent_time = Some(now);
            self.delivered_time = Some(now);
        }
        SendMeta {
            delivered_at_send: self.delivered_bytes,
            delivered_time_at_send: self.delivered_time.unwrap_or(now),
            first_sent_time: self.first_sent_time.unwrap_or(now),
            untruncate_seq: self.untruncate_seq,
            is_app_limited: self.app_limited_until > self.delivered_bytes,
        }
    }

    #[inline]
    pub(crate) fn take_handshake_done_acked(&mut self) -> bool {
        std::mem::take(&mut self.handshake_done_acked)
    }

    #[inline]
    pub(crate) fn take_handshake_done_lost(&mut self) -> bool {
        std::mem::take(&mut self.handshake_done_lost)
    }

    /// Shrinks high-water internal containers when the connection becomes Idle so transient
    /// bursts do not leave peak capacity pinned across idle connections.
    pub(crate) fn shrink_idle(&mut self) {
        if self.inflight_packets.is_empty() {
            self.dup_group.shrink_to(0);
            self.group_members.shrink_to(0);
            self.group_aliases.shrink_to(0);
            self.pending_retx_groups.shrink_to(0);
            self.group_extra_spans.shrink_to(0);
        }
        if self.acked_stream_data.is_empty() {
            self.acked_stream_data.shrink_to(0);
        }
        self.frame_pool.clear();
        self.frame_pool.shrink_to(0);
        self.scan_scratch.clear();
        self.scan_scratch.shrink_to(0);
        self.group_scratch.clear();
        self.group_scratch.shrink_to(0);
    }

    #[inline]
    fn recycle_inflight_frames(&mut self, frames: InflightFrames) {
        if let InflightFrames::Multi(v) = frames {
            self.recycle_frame_vec(v);
        }
    }

    #[inline]
    fn insert_inflight_entry(&mut self, pn: u64, entry: InflightEntry) {
        let wire_bytes = entry.wire_bytes;
        if let Some(old) = self.inflight_packets.insert(pn, entry) {
            self.inflight_bytes = self.inflight_bytes.saturating_sub(old.wire_bytes);
            self.recycle_inflight_frames(old.frames);
        }
        self.inflight_bytes = self.inflight_bytes.saturating_add(wire_bytes);
    }

    /// Zero-allocation fast path for inserting a single-STREAM-frame 1-RTT packet.
    #[inline]
    pub(crate) fn insert_inflight_single_stream(
        &mut self,
        pn: u64,
        now: Instant,
        wire_bytes: usize,
        stream: (u64, u64, Bytes),
    ) {
        let (stream_id, offset, data) = stream;
        let meta = self.snapshot_send_meta(now);
        self.insert_inflight_entry(
            pn,
            InflightEntry {
                sent_at: now,
                wire_bytes,
                frames: InflightFrames::SingleStream { stream_id, offset, data },
                meta,
                has_handshake_done: false,
            },
        );
    }

    /// Inserts an in-flight packet carrying arbitrary frames and optional `HANDSHAKE_DONE` marker.
    #[inline]
    pub(crate) fn insert_inflight_with_handshake_done(
        &mut self,
        pn: u64,
        now: Instant,
        wire_bytes: usize,
        payload: (Vec<Frame>, bool),
    ) {
        let (mut frames, has_handshake_done) = payload;
        let meta = self.snapshot_send_meta(now);
        let inflight_frames = if frames.is_empty() {
            self.recycle_frame_vec(frames);
            InflightFrames::Empty
        } else if frames.len() == 1 {
            match frames.pop() {
                Some(Frame::Stream { stream_id, offset, data }) => {
                    self.recycle_frame_vec(frames);
                    InflightFrames::SingleStream { stream_id, offset, data }
                },
                Some(other) => {
                    frames.push(other);
                    InflightFrames::Multi(frames)
                },
                None => InflightFrames::Empty,
            }
        } else {
            InflightFrames::Multi(frames)
        };
        self.insert_inflight_entry(
            pn,
            InflightEntry {
                sent_at: now,
                wire_bytes,
                frames: inflight_frames,
                meta,
                has_handshake_done,
            },
        );
    }

    #[inline]
    pub(crate) fn insert_inflight(
        &mut self,
        pn: u64,
        now: Instant,
        wire_bytes: usize,
        frames: Vec<Frame>,
    ) {
        self.insert_inflight_with_handshake_done(pn, now, wire_bytes, (frames, false));
    }

    #[inline]
    fn remove_inflight_entry(&mut self, pn: u64) -> Option<InflightEntry> {
        let entry = self.inflight_packets.remove(&pn)?;
        self.inflight_bytes = self.inflight_bytes.saturating_sub(entry.wire_bytes);
        Some(entry)
    }

    #[inline]
    pub(crate) fn remove_inflight(&mut self, pn: u64) -> Option<(Instant, usize, Vec<Frame>)> {
        let entry = self.remove_inflight_entry(pn)?;
        let frames = match entry.frames {
            InflightFrames::SingleStream { stream_id, offset, data } => {
                let mut v = self.frame_vec();
                v.push(Frame::Stream { stream_id, offset, data });
                v
            },
            InflightFrames::Multi(v) => v,
            InflightFrames::Empty => Vec::new(),
        };
        Some((entry.sent_at, entry.wire_bytes, frames))
    }

    /// Reassigns an in-flight retransmission's PN to the newest monotonic PN right before
    /// wire transmission (keeping its duplicate group and `sent_at` accurate).
    #[cfg(test)]
    pub(crate) fn reassign_inflight_pn(&mut self, old_pn: u64, now: Instant) -> u64 {
        let Some(entry) = self.remove_inflight_entry(old_pn) else {
            return old_pn;
        };
        let gid = self.unlink_dup_member(old_pn).unwrap_or(old_pn);
        let new_pn = self.alloc_pn();
        let meta = self.snapshot_send_meta(now);
        self.insert_inflight_entry(
            new_pn,
            InflightEntry {
                sent_at: now,
                wire_bytes: entry.wire_bytes,
                frames: entry.frames,
                meta,
                has_handshake_done: entry.has_handshake_done,
            },
        );
        self.link_dup_member(new_pn, gid);
        new_pn
    }

    /// Commits a queued retransmission right at wire send time: allocates a single monotonic PN,
    /// records it in `inflight_packets` with accurate `sent_at = now`, and links it to its
    /// duplicate group. Returns `None` (without consuming a PN) if the group was already retired
    /// by a late ACK while waiting in `retx_queue`.
    pub(super) fn commit_retx_send(
        &mut self,
        cid: u64,
        item: QueuedRetx,
        now: Instant,
    ) -> Option<Packet> {
        let QueuedRetx { gid, frames } = item;
        let still_active = match self.pending_retx_groups.get_mut(&gid) {
            Some(cnt) if *cnt > 1 => {
                *cnt -= 1;
                true
            },
            Some(_) => {
                self.pending_retx_groups.remove(&gid);
                true
            },
            None => false,
        };
        if !still_active || frames.is_empty() {
            self.recycle_frame_vec(frames);
            return None;
        }
        let wire_bytes = frames_wire_len(&frames);
        let new_pn = self.alloc_pn();
        let mut packet_frames = self.frame_vec();
        packet_frames.extend(frames.iter().cloned());
        self.insert_inflight(new_pn, now, wire_bytes, frames);
        self.link_dup_member(new_pn, gid);
        Some(Packet { header: PacketHeader { cid, pn: new_pn }, frames: packet_frames })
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

    /// Records receipt of an ack-eliciting packet number at `now` and returns `true` if a gap or
    /// reordering was detected.
    #[inline]
    pub fn on_ack_eliciting_received_at(&mut self, pn: u64, now: Instant) -> bool {
        let ooo =
            if !self.recv_window.has_any { pn > 1 } else { pn != self.largest_received_pn + 1 };
        if self.recv_window.insert(pn) {
            self.largest_received_pn = pn;
            self.largest_received_at = Some(now);
        }
        self.ack_needed = true;
        self.ack_eliciting_since_ack = self.ack_eliciting_since_ack.saturating_add(1);
        ooo
    }

    /// Records receipt of a non-ack-eliciting packet (e.g. ACK-only 1-RTT packet) into the
    /// receive window so `largest_received_pn` stays monotonic for PN reconstruction and the
    /// peer's ACK ranges remain gap-free (RFC 9000 §12.3), WITHOUT setting `ack_needed = true`
    /// or distorting `largest_received_at` when an ack-eliciting packet is awaiting ACK.
    #[inline]
    pub(crate) fn on_non_ack_eliciting_received_at(&mut self, pn: u64, now: Instant) {
        if self.recv_window.insert(pn) {
            self.largest_received_pn = pn;
            if !self.ack_needed {
                self.largest_received_at = Some(now);
            }
        }
    }

    #[inline]
    pub(crate) fn largest_acked_pn_opt(&self) -> Option<u64> {
        (self.largest_acked_pn > 0).then_some(self.largest_acked_pn)
    }

    #[inline]
    pub(crate) fn largest_received_pn_opt(&self) -> Option<u64> {
        self.recv_window.has_any.then_some(self.largest_received_pn)
    }

    /// Seeds initial SRTT / min_rtt from the QUIC handshake RTT sample so 1-RTT packets start
    /// with an accurate RTO/PTO estimate instead of firing premature initial PTO probes.
    /// Does not set `min_rtt` below a single potentially-reordered handshake sample if multiple
    /// handshake samples arrive, and starts with a conservative `rttvar = rtt / 2` (RFC 9002 §5.3).
    pub(crate) fn seed_handshake_rtt(&mut self, rtt: Duration) {
        if rtt > Duration::ZERO && self.srtt.is_none() {
            self.update_rtt(rtt, Duration::ZERO);
        }
    }

    /// Records receipt of an ack-eliciting packet number using `Instant::now()`.
    #[inline]
    pub fn on_ack_eliciting_received(&mut self, pn: u64) -> bool {
        self.on_ack_eliciting_received_at(pn, Instant::now())
    }

    fn update_rtt(&mut self, raw_rtt: Duration, ack_delay: Duration) {
        self.latest_rtt = Some(raw_rtt);
        let min_rtt = self.min_rtt.map_or(raw_rtt, |m| m.min(raw_rtt));
        self.min_rtt = Some(min_rtt);
        // RFC 9002 §5.3: subtract peer ack_delay only to the extent that adjusted_rtt >= min_rtt.
        let adjusted = raw_rtt.saturating_sub(ack_delay.min(raw_rtt.saturating_sub(min_rtt)));
        match self.srtt {
            None => {
                self.srtt = Some(adjusted);
                self.rttvar = adjusted / 2;
            },
            Some(srtt) => {
                self.rttvar = (self.rttvar.saturating_mul(3) + srtt.abs_diff(adjusted)) / 4;
                self.srtt = Some((srtt.saturating_mul(7) + adjusted) / 8);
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

    /// Encodes a non-destructive ACK frame snapshot directly into `out` without heap allocation,
    /// returning the number of bytes written. Resets `ack_needed` without clearing `recv_window`.
    #[allow(dead_code)]
    pub(crate) fn encode_ack_wire(
        &mut self,
        now: Instant,
        max_bytes: usize,
        out: &mut [u8],
    ) -> Option<usize> {
        if !self.ack_needed || max_bytes == 0 || out.is_empty() {
            return None;
        }
        let budget = max_bytes.min(out.len());
        let ack_delay_us = self.largest_received_at.map_or(0, |t| {
            now.saturating_duration_since(t).as_micros().min(u32::MAX as u128) as u64
        });
        let mut ranges = [AckRange { gap: 0, len: 0 }; MAX_ACK_RANGES];
        let AckSnapshot { largest, first_range, range_cnt, bitmap, truncated } =
            self.recv_window.build_snapshot(MAX_ACK_RANGES, budget, ack_delay_us, &mut ranges)?;
        if !truncated {
            self.ack_needed = false;
        }
        self.ack_eliciting_since_ack = 0;

        let mut flags = 0u8;
        if bitmap.is_some() {
            flags |= ACK_FLAG_HAS_BITMAP;
        }
        if truncated {
            flags |= ACK_FLAG_TRUNCATED;
        }
        out[0] = FRAME_TYPE_ACK;
        out[1] = flags;
        let mut pos = 2;
        pos += put_varint_slice(largest, &mut out[pos..]);
        pos += put_varint_slice(ack_delay_us, &mut out[pos..]);
        pos += put_varint_slice(first_range, &mut out[pos..]);
        out[pos] = range_cnt as u8;
        pos += 1;
        for r in &ranges[..range_cnt] {
            pos += put_varint_slice(r.gap, &mut out[pos..]);
            pos += put_varint_slice(r.len, &mut out[pos..]);
        }
        if let Some((bgap, bits)) = bitmap {
            pos += put_varint_slice(bgap, &mut out[pos..]);
            out[pos..pos + 16].copy_from_slice(&bits.to_be_bytes());
            pos += 16;
        }
        Some(pos)
    }

    /// Encodes a standard RFC 9000 §19.3 `ACK (0x02)` frame directly into `out` from the 16384-bit
    /// receive window without heap allocation. Returns `true` if an ACK frame was written.
    /// If the ACK ranges were truncated by `max_bytes` or `MAX_QUIC_ACK_RANGES`, `ack_needed` is
    /// preserved so subsequent ACKs continue confirming uncovered gaps.
    pub(crate) fn encode_quic_ack(
        &mut self,
        now: Instant,
        max_bytes: usize,
        ack_delay_exponent: u8,
        out: &mut Vec<u8>,
    ) -> bool {
        if !self.ack_needed || max_bytes < 8 {
            return false;
        }
        let ack_delay_us = self.largest_received_at.map_or(0, |t| {
            now.saturating_duration_since(t).as_micros().min(u32::MAX as u128) as u64
        });
        let ack_delay_encoded = ack_delay_us >> ack_delay_exponent.min(20);
        let mut ranges = [AckRange { gap: 0, len: 0 }; MAX_QUIC_ACK_RANGES];
        let Some((largest, first_range, range_cnt, truncated)) =
            self.recv_window.build_quic_snapshot(max_bytes, ack_delay_encoded, &mut ranges)
        else {
            return false;
        };
        if !truncated {
            self.ack_needed = false;
        }
        self.ack_eliciting_since_ack = 0;
        crate::quic::frame::encode_ack(
            out,
            largest,
            ack_delay_encoded,
            first_range,
            &ranges[..range_cnt],
        );
        true
    }

    /// Produces a non-destructive [`Frame::Ack`] snapshot covering up to `max_ranges` ranges
    /// (plus an optional 128-bit trailing bitmap) if new ack-eliciting packets have arrived.
    pub fn take_ack_frame(&mut self, max_ranges: usize) -> Option<Frame> {
        self.take_ack_frame_at(max_ranges, Instant::now())
    }

    /// Produces a non-destructive [`Frame::Ack`] snapshot with explicit timestamp `now`.
    pub fn take_ack_frame_at(&mut self, max_ranges: usize, now: Instant) -> Option<Frame> {
        if !self.ack_needed || max_ranges == 0 {
            return None;
        }
        let ack_delay_us = self.largest_received_at.map_or(0, |t| {
            now.saturating_duration_since(t).as_micros().min(u32::MAX as u128) as u64
        });
        let mut ranges = [AckRange { gap: 0, len: 0 }; MAX_ACK_RANGES];
        let AckSnapshot { largest: largest_acked, first_range, range_cnt, bitmap, truncated } =
            self.recv_window.build_snapshot(max_ranges, usize::MAX, ack_delay_us, &mut ranges)?;
        if !truncated {
            self.ack_needed = false;
        }
        self.ack_eliciting_since_ack = 0;
        Some(Frame::Ack {
            largest_acked,
            ack_delay_us,
            first_range,
            ranges: ranges[..range_cnt].to_vec(),
            bitmap,
            truncated,
        })
    }

    /// Processes an incoming `Ack` frame (given `largest_acked` and `acked_pns`), retires
    /// acknowledged packets, updates RTT/cwnd, and triggers fast retransmissions.
    pub fn on_ack_received(
        &mut self,
        cid: u64,
        largest_acked: u64,
        acked_pns: &[u64],
        now: Instant,
    ) -> Vec<Packet> {
        if let Frame::Ack { largest_acked, ack_delay_us, first_range, ranges, bitmap, truncated } =
            Frame::ack_from_pns(largest_acked, 0, acked_pns)
        {
            let ack = AckInput {
                largest_acked,
                ack_delay_us,
                first_range,
                ranges: &ranges,
                bitmap,
                truncated,
            };
            self.retire_ack_ranges(&ack, now, false, None);
        }
        self.collect_fast_retransmissions(cid, now, false)
    }

    #[inline]
    fn link_dup_member(&mut self, pn: u64, gid: u64) {
        if let Some(prev_gid) = self.dup_group.insert(pn, gid)
            && prev_gid != gid
        {
            self.unlink_group_member_only(prev_gid, pn);
        }
        let members = self.group_members.entry(gid).or_default();
        if !members.contains(&pn) {
            members.push(pn);
        }
    }

    #[inline]
    fn unlink_group_member_only(&mut self, gid: u64, pn: u64) {
        if let Some(members) = self.group_members.get_mut(&gid) {
            if let Some(pos) = members.iter().position(|&x| x == pn) {
                members.swap_remove(pos);
            }
            if members.is_empty() {
                self.group_members.remove(&gid);
            }
        }
    }

    #[inline]
    fn unlink_dup_member(&mut self, pn: u64) -> Option<u64> {
        let gid = self.dup_group.remove(&pn)?;
        self.unlink_group_member_only(gid, pn);
        Some(gid)
    }

    #[inline]
    fn unlink_group_alias_only(&mut self, gid: u64, alias_pn: u64) {
        if let Some(aliases) = self.group_aliases.get_mut(&gid) {
            if let Some(pos) = aliases.iter().position(|&x| x == alias_pn) {
                aliases.swap_remove(pos);
            }
            if aliases.is_empty() {
                self.group_aliases.remove(&gid);
                self.group_extra_spans.remove(&gid);
            }
        }
    }

    #[inline]
    fn insert_retx_alias(&mut self, old_pn: u64, alias: RetxAlias) {
        while self.retx_aliases.len() >= MAX_RETX_ALIASES {
            let Some((evicted_pn, evicted)) = self.retx_aliases.pop_first() else {
                break;
            };
            self.unlink_group_alias_only(evicted.gid, evicted_pn);
        }
        if let Some(prev) = self.retx_aliases.insert(old_pn, alias)
            && prev.gid != alias.gid
        {
            self.unlink_group_alias_only(prev.gid, old_pn);
        }
        let aliases = self.group_aliases.entry(alias.gid).or_default();
        if !aliases.contains(&old_pn) {
            aliases.push(old_pn);
        }
    }

    #[inline]
    fn on_spurious_loss(&mut self, was_transmitted: bool) {
        if was_transmitted {
            self.spurious_losses = self.spurious_losses.saturating_add(1);
        }
        if let Some(prior_cwnd) = self.prior_cwnd_bytes.take() {
            self.cwnd_bytes = self.cwnd_bytes.max(prior_cwnd).min(self.max_cwnd_bytes);
        }
        if self.fast_loss_threshold.is_some() {
            self.pkt_thresh = self.pkt_thresh.saturating_add(1).min(MAX_REORDER_PKT_THRESH);
            self.bbr.on_spurious_loss(self.srtt, self.min_cwnd_bytes);
        }
        self.reo_wnd_num = self.reo_wnd_num.saturating_add(1).min(MAX_REO_WND_NUM);
        // Undo one false loss step (~32 in Q10 scale) symmetrically.
        self.loss_ewma = self.loss_ewma.saturating_sub(32);
    }

    #[inline]
    fn retire_acked_pn(
        &mut self,
        pn: u64,
        adaptive: bool,
    ) -> Option<(Instant, usize, Option<SendMeta>, bool)> {
        let mut retired_from_alias = None;
        let mut was_spurious_loss = false;
        let (sent_at, wire_bytes, retired_frames, meta, has_hd) = if let Some(entry) =
            self.remove_inflight_entry(pn)
        {
            let mut frames = entry.frames;
            let mut has_hd = entry.has_handshake_done;
            if let Some(gid) = self.unlink_dup_member(pn) {
                let (_, sib_hd) = self.remove_dup_group(gid, &mut frames, false);
                has_hd |= sib_hd;
            }
            (entry.sent_at, entry.wire_bytes, frames, Some(entry.meta), has_hd)
        } else {
            let alias = self.retx_aliases.remove(&pn)?;
            self.unlink_group_alias_only(alias.gid, pn);
            let extra_spans = self.group_extra_spans.remove(&alias.gid);
            let mut frames = InflightFrames::Empty;
            let (had_inflight_retx, sib_hd) = self.remove_dup_group(alias.gid, &mut frames, true);
            if adaptive && alias.from_loss {
                was_spurious_loss = true;
                self.on_spurious_loss(had_inflight_retx);
            }
            retired_from_alias = Some((alias.stream_span, extra_spans));
            (alias.sent_at, alias.wire_bytes, frames, alias.meta, alias.has_handshake_done | sib_hd)
        };
        if has_hd {
            self.handshake_done_acked = true;
        }
        if !retired_frames.is_empty() {
            retired_frames.push_acked_stream_spans(&mut self.acked_stream_data);
        } else if let Some((span, extra_spans)) = retired_from_alias {
            // The retransmission was still queued in `retx_queue` (not yet in `inflight_packets`)
            // when the late ACK for `old_pn` arrived; release SendBudget immediately from alias metadata.
            if let Some((sid, off, len)) = span {
                self.acked_stream_data.push((sid, off, u64::from(len)));
            }
            if let Some(spans) = extra_spans {
                self.acked_stream_data.extend(spans);
            }
        }
        self.recycle_inflight_frames(retired_frames);
        Some((sent_at, wire_bytes, meta, was_spurious_loss))
    }

    /// Retires all siblings and aliases in duplicate group `gid` in O(k) via reverse indices.
    /// Returns `(had_inflight_sibling, any_sibling_had_handshake_done)`.
    fn remove_dup_group(
        &mut self,
        gid: u64,
        retired_frames: &mut InflightFrames,
        collect_frames: bool,
    ) -> (bool, bool) {
        self.pending_retx_groups.remove(&gid);
        self.group_extra_spans.remove(&gid);
        let mut collected = !collect_frames;
        let mut removed_inflight = false;
        let mut any_hd = false;
        if let Some(members) = self.group_members.remove(&gid) {
            for sib in members {
                self.dup_group.remove(&sib);
                if let Some(entry) = self.remove_inflight_entry(sib) {
                    removed_inflight = true;
                    any_hd |= entry.has_handshake_done;
                    if !collected && !entry.frames.is_empty() {
                        let prev = std::mem::replace(retired_frames, entry.frames);
                        self.recycle_inflight_frames(prev);
                        collected = true;
                    } else {
                        self.recycle_inflight_frames(entry.frames);
                    }
                }
            }
        }
        if let Some(aliases) = self.group_aliases.remove(&gid) {
            for alias_pn in aliases {
                if let Some(a) = self.retx_aliases.remove(&alias_pn) {
                    any_hd |= a.has_handshake_done;
                }
            }
        }
        (removed_inflight, any_hd)
    }

    #[inline]
    fn update_best_sample(
        best: &mut Option<(Instant, SendMeta)>,
        sent_at: Instant,
        meta: Option<SendMeta>,
    ) {
        let Some(m) = meta else {
            return;
        };
        let replace = match best {
            None => true,
            Some((prev_sent, prev)) => {
                m.delivered_at_send > prev.delivered_at_send
                    || (m.delivered_at_send == prev.delivered_at_send && sent_at >= *prev_sent)
            },
        };
        if replace {
            *best = Some((sent_at, m));
        }
    }

    #[inline]
    fn record_acked_reorder(
        pn: u64,
        sent_at: Instant,
        now: Instant,
        prev_largest: (u64, Option<Instant>, Option<Instant>),
        acc: &mut AckRetireAcc,
    ) {
        let (prev_largest_pn, prev_largest_sent_at, prev_largest_acked_at) = prev_largest;
        if prev_largest_pn > 0 && pn < prev_largest_pn {
            let gap = prev_largest_pn - pn;
            acc.max_reorder_gap = acc.max_reorder_gap.max(gap);
            let xmit_gap = prev_largest_sent_at
                .map_or(Duration::ZERO, |t| t.saturating_duration_since(sent_at));
            let ack_gap =
                prev_largest_acked_at.map_or(Duration::ZERO, |t| now.saturating_duration_since(t));
            acc.max_reorder_time = acc.max_reorder_time.max(xmit_gap.saturating_add(ack_gap));
            acc.max_reordered_rtt =
                acc.max_reordered_rtt.max(now.saturating_duration_since(sent_at));
        }
    }

    /// Retires all in-flight packets and aliases in `[low..=high]`.
    fn retire_pn_range(
        &mut self,
        range: std::ops::RangeInclusive<u64>,
        (largest_acked, adaptive, now, prev_floor): (u64, bool, Instant, u64),
        prev_largest: (u64, Option<Instant>, Option<Instant>),
        acc: &mut AckRetireAcc,
    ) {
        let (low, high) = (*range.start(), *range.end());
        let mut scratch = std::mem::take(&mut self.scan_scratch);
        scratch.clear();
        if let Some((&first_in, _)) = self.inflight_packets.first_key_value()
            && high >= first_in
        {
            scratch.extend(self.inflight_packets.range(low..=high).map(|(&pn, _)| pn));
        }
        if let Some((&first_al, _)) = self.retx_aliases.first_key_value()
            && high >= first_al
        {
            scratch.extend(self.retx_aliases.range(low..=high).map(|(&pn, _)| pn));
        }
        for pn in scratch.drain(..) {
            if let Some((sent_at, bytes, meta, was_spurious)) = self.retire_acked_pn(pn, adaptive) {
                acc.newly_acked += 1;
                acc.acked_bytes = acc.acked_bytes.saturating_add(bytes);
                acc.saw_spurious_loss |= was_spurious;
                if pn == largest_acked && acc.largest_sent_at.is_none() {
                    acc.largest_sent_at = Some(sent_at);
                }
                // Only treat packets above the previous ACK truncation floor as true path
                // reordering; packets below `prev_floor` were hidden by ACK_FLAG_TRUNCATED.
                if adaptive && pn >= prev_floor {
                    Self::record_acked_reorder(pn, sent_at, now, prev_largest, acc);
                }
                Self::update_best_sample(&mut acc.best_sample, sent_at, meta);
            }
        }
        self.scan_scratch = scratch;
    }

    /// Retires packets acknowledged by a compact hybrid Range + Bitmap ACK frame.
    /// Returns `(newly_acked_count, probe_acked)`.
    pub(super) fn retire_ack_ranges(
        &mut self,
        ack: &AckInput<'_>,
        now: Instant,
        adaptive: bool,
        probe_pn: Option<u64>,
    ) -> (usize, bool) {
        let largest_acked = ack.largest_acked;
        let prev_largest_pn = self.largest_acked_pn;
        let prev_largest = (prev_largest_pn, self.largest_acked_sent_at, self.largest_acked_at);
        let prev_floor = self.ack_coverage_floor;
        let is_new_largest = largest_acked >= prev_largest_pn;
        self.largest_acked_pn = prev_largest_pn.max(largest_acked);
        if ack.ack_delay_us > 0 {
            let sample_delay = Duration::from_micros(ack.ack_delay_us).min(self.peer_max_ack_delay);
            self.peer_ack_delay_est = if self.peer_ack_delay_est.is_zero() {
                sample_delay
            } else {
                (self.peer_ack_delay_est.saturating_mul(7) + sample_delay) / 8
            };
        }
        let inflight_before = self.inflight_bytes;
        let mut acc = AckRetireAcc::default();
        let mut probe_acked = false;

        let min_tracked_pn = match (
            self.inflight_packets.first_key_value().map(|(&pn, _)| pn),
            self.retx_aliases.first_key_value().map(|(&pn, _)| pn),
        ) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };

        let mut low = largest_acked.saturating_sub(ack.first_range);
        if probe_pn.is_some_and(|p| p >= low && p <= largest_acked) {
            probe_acked = true;
        }
        if min_tracked_pn.is_some_and(|min_pn| largest_acked >= min_pn) {
            self.retire_pn_range(
                low..=largest_acked,
                (largest_acked, adaptive, now, prev_floor),
                prev_largest,
                &mut acc,
            );
        }

        for r in ack.ranges {
            let Some(high) = low.checked_sub(r.gap.saturating_add(2)) else {
                break;
            };
            low = high.saturating_sub(r.len);
            if probe_pn.is_some_and(|p| p >= low && p <= high) {
                probe_acked = true;
            }
            if min_tracked_pn.is_some_and(|min_pn| high >= min_pn) {
                self.retire_pn_range(
                    low..=high,
                    (largest_acked, adaptive, now, prev_floor),
                    prev_largest,
                    &mut acc,
                );
            } else if !ack.truncated && probe_pn.is_none() {
                break;
            }
        }

        let mut lowest_covered = low;
        if let Some((bgap, mut bits)) = ack.bitmap
            && let Some(top) = low.checked_sub(bgap.saturating_add(2))
        {
            lowest_covered = top.saturating_sub(127);
            while bits != 0 {
                let d = bits.trailing_zeros() as u64;
                bits &= bits - 1;
                if let Some(pn) = top.checked_sub(d) {
                    if probe_pn == Some(pn) {
                        probe_acked = true;
                    }
                    if let Some((sent_at, bytes, meta, was_spurious)) =
                        self.retire_acked_pn(pn, adaptive)
                    {
                        acc.newly_acked += 1;
                        acc.acked_bytes = acc.acked_bytes.saturating_add(bytes);
                        acc.saw_spurious_loss |= was_spurious;
                        if pn == largest_acked && acc.largest_sent_at.is_none() {
                            acc.largest_sent_at = Some(sent_at);
                        }
                        if adaptive && pn >= prev_floor {
                            Self::record_acked_reorder(pn, sent_at, now, prev_largest, &mut acc);
                        }
                        Self::update_best_sample(&mut acc.best_sample, sent_at, meta);
                    }
                }
            }
        }

        if is_new_largest {
            let next_floor = if ack.truncated { lowest_covered } else { 0 };
            self.ack_coverage_floor = next_floor;
            if prev_floor > 0 && next_floor == 0 {
                self.untruncate_seq = self.untruncate_seq.wrapping_add(1);
            }
        }

        // Strict RFC 9002: only update RTT when `largest_acked` itself was newly acknowledged.
        if let Some(sent_at) = acc.largest_sent_at {
            let raw_rtt = now.saturating_duration_since(sent_at);
            // Detect a genuine bimodal reorder fast-lane arrival: `raw_rtt` plunging well below
            // the previously established physical propagation `min_rtt` cannot happen from queue
            // draining on an ordered link (where `raw_rtt >= min_rtt`).
            if adaptive
                && self
                    .min_rtt
                    .is_some_and(|prev_min| raw_rtt.saturating_mul(4) < prev_min.saturating_mul(3))
            {
                self.fast_lane_ack_pending = true;
            }
            let capped_ack_delay =
                Duration::from_micros(ack.ack_delay_us).min(self.peer_max_ack_delay);
            self.update_rtt(raw_rtt, capped_ack_delay);
            if is_new_largest {
                self.largest_acked_sent_at = Some(sent_at);
                self.largest_acked_at = Some(now);
            }
        }

        let (newly_acked, acked_bytes) = (acc.newly_acked, acc.acked_bytes);
        if adaptive {
            let newly_spurious = acc.saw_spurious_loss;
            if acc.max_reorder_gap > 0 || newly_spurious {
                self.observed_reordering_pkts = self
                    .observed_reordering_pkts
                    .max(acc.max_reorder_gap)
                    .min(MAX_REORDER_PKT_THRESH);
                let max_reo_time = self.srtt.map_or(MAX_REO_TIME_CAP, |s| {
                    s.saturating_mul(2).max(Duration::from_millis(50)).min(MAX_REO_TIME_CAP)
                });
                self.observed_reordering_time =
                    self.observed_reordering_time.max(acc.max_reorder_time).min(max_reo_time);
                let max_reo_rtt = self.srtt.map_or(Duration::from_secs(1), |s| {
                    s.saturating_mul(8).max(Duration::from_millis(500)).min(REO_RTT_MAX_CAP)
                });
                let mut reo_rtt_sample = acc.max_reordered_rtt;
                if newly_spurious {
                    let floor =
                        self.loss_delay().unwrap_or(Duration::ZERO) + Duration::from_millis(10);
                    reo_rtt_sample = reo_rtt_sample.max(floor);
                }
                if !reo_rtt_sample.is_zero() {
                    let clamped = reo_rtt_sample.min(max_reo_rtt);
                    self.observed_reordered_rtt = self.observed_reordered_rtt.max(clamped);
                    if !acc.max_reordered_rtt.is_zero() {
                        let sample = acc.max_reordered_rtt.min(max_reo_rtt);
                        self.latest_reordered_rtt = Some(match self.latest_reordered_rtt {
                            None => sample,
                            Some(prev) => (prev.saturating_mul(3) + sample) / 4,
                        });
                    }
                }
                self.clean_acks_since_reorder = 0;
            } else if newly_acked > 0 && self.reordering_active() {
                // Decay reordering state after sustained clean ACKs without reordering or spurious
                // loss (do not gate on `inflight_packets` gaps, since random-loss links always have
                // transient gaps in flight).
                self.clean_acks_since_reorder =
                    self.clean_acks_since_reorder.saturating_add(newly_acked as u64);
                if self.clean_acks_since_reorder >= REORDER_DECAY_ACK_INTERVAL {
                    self.clean_acks_since_reorder = 0;
                    self.observed_reordering_pkts /= 2;
                    self.observed_reordering_time /= 2;
                    self.observed_reordered_rtt /= 2;
                    if self.observed_reordering_pkts == 0 {
                        self.observed_reordering_time = Duration::ZERO;
                        self.observed_reordered_rtt = Duration::ZERO;
                        self.latest_reordered_rtt = None;
                        let base = self.fast_loss_threshold.unwrap_or(DEFAULT_PKT_THRESH);
                        self.pkt_thresh = self.pkt_thresh.saturating_sub(1).max(base);
                    }
                }
            }
        }

        if newly_acked > 0 {
            self.delivered_bytes = self.delivered_bytes.saturating_add(acked_bytes as u64);
            self.delivered_time = Some(now);
            if let Some((best_sent_at, _)) = acc.best_sample {
                self.first_sent_time = Some(best_sent_at);
            }
            if self.delivered_bytes >= self.app_limited_until {
                self.app_limited_until = 0;
            }
            (0..newly_acked.min(16)).for_each(|_| self.loss_ewma = (self.loss_ewma * 31) >> 5);
            self.pto_backoff *= u32::from(!adaptive);
            self.tlp_probe_done = false;

            if adaptive && self.fast_loss_threshold.is_some() {
                let (delivered, interval, prior_delivered, is_app_limited) =
                    if let Some((sent_at, meta)) = acc.best_sample {
                        let del = if meta.untruncate_seq == self.untruncate_seq {
                            self.delivered_bytes.saturating_sub(meta.delivered_at_send)
                        } else {
                            // An ACK untruncation burst retired previously hidden packets between
                            // send and ACK; skip the distorted bw sample while still advancing rounds.
                            0
                        };
                        let send_elapsed = sent_at.saturating_duration_since(meta.first_sent_time);
                        let ack_elapsed =
                            now.saturating_duration_since(meta.delivered_time_at_send);
                        let sample_interval = send_elapsed.max(ack_elapsed);
                        (del, sample_interval, meta.delivered_at_send, meta.is_app_limited)
                    } else {
                        (0, Duration::ZERO, self.delivered_bytes, false)
                    };
                // Under bimodal reordering (e.g. early fast packets pulling `srtt` down to 50ms
                // while delayed packets queue at the bottleneck for 200ms+), expose the smoothed
                // delayed-path RTT to BBR's queue detector (`reordering_time` discounts the pure
                // reordering spread so only real bottleneck queuing triggers Startup exit / Drain).
                let bbr_latest_rtt = match (self.latest_rtt, self.latest_reordered_rtt) {
                    (Some(l), Some(r)) if self.reordering_active() => Some(l.max(r)),
                    (l, _) => l,
                };
                let bbr_srtt = match (self.srtt, self.latest_reordered_rtt) {
                    (Some(s), Some(r)) if self.reordering_active() => Some(s.max(r)),
                    (s, _) => s,
                };
                let bbr_reordering_time = match self.min_rtt {
                    Some(m) => self.observed_reordering_time.min(m),
                    None => self.observed_reordering_time,
                };
                let sample = RateSample {
                    delivered_bytes: delivered,
                    interval,
                    prior_delivered,
                    acked_pkts: newly_acked,
                    acked_bytes,
                    is_app_limited,
                    latest_rtt: bbr_latest_rtt,
                    srtt: bbr_srtt,
                    reordering_time: bbr_reordering_time,
                    inflight_before,
                    inflight_after: self.inflight_bytes,
                };
                let restored_cwnd = acc.saw_spurious_loss.then_some(self.cwnd_bytes);
                self.cwnd_bytes = self.bbr.on_ack(
                    &sample,
                    AckContext {
                        total_delivered: self.delivered_bytes,
                        min_cwnd: self.min_cwnd_bytes,
                        max_cwnd: self.max_cwnd_bytes,
                        current_cwnd: self.cwnd_bytes,
                    },
                    now,
                );
                if let Some(restored) = restored_cwnd {
                    self.cwnd_bytes = self.cwnd_bytes.max(restored).min(self.max_cwnd_bytes);
                }
            } else {
                let cwnd_utilized = !adaptive
                    || self.cwnd_bytes <= 256 * 1024
                    || inflight_before >= self.cwnd_bytes / 2;
                if cwnd_utilized {
                    let growth = if adaptive && !self.is_congested() {
                        if self.cwnd_bytes < AUTO_TUNE_BASE_BYTES {
                            acked_bytes.saturating_mul(2)
                        } else {
                            (acked_bytes / 2).max(1)
                        }
                    } else {
                        acked_bytes
                    };
                    self.cwnd_bytes =
                        self.cwnd_bytes.saturating_add(growth).min(self.max_cwnd_bytes);
                }
            }
        }
        (newly_acked, probe_acked)
    }

    #[inline]
    fn reordering_active(&self) -> bool {
        self.observed_reordering_pkts > 0
            || !self.observed_reordering_time.is_zero()
            || !self.observed_reordered_rtt.is_zero()
    }

    #[inline]
    fn loss_delay_with_floor(&self, reo_rtt_override: Option<Duration>) -> Option<Duration> {
        let srtt = self.srtt?;
        let max_rtt = srtt.max(self.latest_rtt.unwrap_or(srtt));
        let base_reo_wnd = srtt.saturating_mul(self.reo_wnd_num) / 8;
        if self.reordering_active() || reo_rtt_override.is_some() {
            let ack_pad = self.peer_ack_delay_est.max(Duration::from_millis(5));
            let jitter_margin =
                self.observed_reordering_time + self.observed_reordering_time / 4 + ack_pad;
            let cap =
                max_rtt.saturating_mul(2).max(Duration::from_millis(50)).min(MAX_REO_TIME_CAP);
            let reo_wnd = base_reo_wnd.max(jitter_margin.min(cap));
            let by_srtt = max_rtt + reo_wnd;
            let reo_rtt = reo_rtt_override
                .map_or(self.observed_reordered_rtt, |r| self.observed_reordered_rtt.max(r));
            let by_reo_rtt = if !reo_rtt.is_zero() {
                reo_rtt + (reo_rtt / 8).min(Duration::from_millis(25)) + ack_pad
            } else {
                Duration::ZERO
            };
            Some(by_srtt.max(by_reo_rtt).max(Duration::from_millis(1)))
        } else {
            Some((max_rtt + base_reo_wnd).max(Duration::from_millis(1)))
        }
    }

    #[inline]
    pub(crate) fn loss_delay(&self) -> Option<Duration> {
        self.loss_delay_with_floor(None)
    }

    /// Returns the earliest RACK time-based loss deadline for in-flight packets with
    /// `pn < largest_acked_pn` (RFC 9002 §6.2.1).
    pub(crate) fn next_loss_time(&self) -> Option<Instant> {
        let delay = self.loss_delay()?;
        if self.largest_acked_pn == 0 {
            return None;
        }
        let floor = self.ack_coverage_floor;
        let in_window = self
            .inflight_packets
            .range(floor..self.largest_acked_pn)
            .next()
            .map(|(_, e)| e.sent_at + delay);
        if floor == 0 {
            return in_window;
        }
        let truncated_delay = delay.saturating_mul(2);
        let below_floor = self
            .inflight_packets
            .range(..floor.min(self.largest_acked_pn))
            .next()
            .map(|(_, e)| e.sent_at + truncated_delay);
        match (in_window, below_floor) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub(super) fn collect_fast_retx_queued(
        &mut self,
        now: Instant,
        adaptive: bool,
    ) -> Vec<QueuedRetx> {
        let fast_lane_ack = adaptive && std::mem::take(&mut self.fast_lane_ack_pending);
        if self.largest_acked_pn == 0
            || self
                .inflight_packets
                .first_key_value()
                .is_none_or(|(&first_pn, _)| first_pn >= self.largest_acked_pn)
        {
            return Vec::new();
        }
        let loss_delay = if adaptive { self.loss_delay() } else { None };
        let floor = self.ack_coverage_floor;
        // RFC 8985 §6.1 / RFC 9002 §6.1:
        // - Ordered links (no reordering observed) use standard 3-packet fast retransmit.
        //   Guard only against sub-propagation fast-lane arrivals (`min_rtt * 5 / 8`) rather than
        //   `0.75 * srtt`, which falsely stalls ordered-link fast retx whenever queuing inflates `srtt`.
        // - Once real path reordering is observed (or a genuine sub-`min_rtt` fast-lane sample just
        //   arrived) and RACK `loss_delay` is available, switch to bandwidth-invariant time-based
        //   loss detection to prevent reordering storms.
        let min_age_for_pkt_loss =
            if adaptive { self.min_rtt.map(|m| m.saturating_mul(5) / 8) } else { None };
        let pkt_thresh =
            if adaptive && (self.reordering_active() || fast_lane_ack) && loss_delay.is_some() {
                None
            } else {
                self.effective_pkt_thresh()
            };
        let is_lost = |pn: u64, sent_at: Instant| {
            let pkt_lost = pn >= floor
                && pkt_thresh.is_some_and(|t| pn.saturating_add(t) <= self.largest_acked_pn)
                && min_age_for_pkt_loss
                    .is_none_or(|min_age| now.saturating_duration_since(sent_at) >= min_age);
            // Packets below `ack_coverage_floor` were truncated out of the latest ACK frame;
            // allow `2 * loss_delay` before declaring time-based loss so transient reorder
            // fragmentation resolves without spurious retx while real losses never deadlock.
            let time_lost = adaptive
                && pn < self.largest_acked_pn
                && loss_delay.is_some_and(|d| {
                    let threshold = if pn < floor { d.saturating_mul(2) } else { d };
                    now.saturating_duration_since(sent_at) >= threshold
                });
            pkt_lost || time_lost
        };
        let mut lost_pns = std::mem::take(&mut self.scan_scratch);
        lost_pns.clear();
        // `inflight_packets` is a BTreeMap keyed by PN, so scanning `..largest_acked_pn` naturally
        // visits only eligible packets oldest-first (skipping all newer in-flight packets >= largest_acked_pn).
        lost_pns.extend(
            self.inflight_packets
                .range(..self.largest_acked_pn)
                .filter(|&(&pn, e)| is_lost(pn, e.sent_at))
                .map(|(&pn, _)| pn),
        );
        if lost_pns.is_empty() {
            self.scan_scratch = lost_pns;
            return Vec::new();
        }
        let queued = self.queue_retransmissions_inner(&lost_pns, now, (adaptive, false));
        lost_pns.clear();
        self.scan_scratch = lost_pns;
        queued
    }

    pub(super) fn collect_fast_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        adaptive: bool,
    ) -> Vec<Packet> {
        let queued = self.collect_fast_retx_queued(now, adaptive);
        queued.into_iter().filter_map(|item| self.commit_retx_send(cid, item, now)).collect()
    }

    pub(super) fn is_congested(&self) -> bool {
        if self.fast_loss_threshold.is_some() {
            return self.bbr.is_queue_building(
                self.srtt,
                self.latest_rtt,
                self.observed_reordering_time,
            );
        }
        matches!(
            (self.latest_rtt, self.srtt, self.min_rtt),
            (Some(l), Some(s), Some(m))
                if l > m.saturating_mul(2) + Duration::from_millis(2)
                    && s > m.saturating_mul(2) + Duration::from_millis(2)
        )
    }

    pub(crate) fn pto_timeout(&self, configured_rto: Duration, ack_delay: Duration) -> Duration {
        let Some(srtt) = self.srtt else {
            let max_initial_pto = Duration::from_secs(5).max(configured_rto);
            return configured_rto
                .saturating_mul(1u32 << self.pto_backoff.min(4))
                .min(max_initial_pto);
        };
        let eff_srtt = if self.reordering_active() {
            self.latest_reordered_rtt.map_or(srtt, |r| srtt.max(r).min(srtt.saturating_mul(3)))
        } else {
            srtt
        };
        // RFC 9002 §6.2.1: PTO = smoothed_rtt + max(4 * rttvar, kGranularity) + max_ack_delay
        // Also respect `peer_max_ack_delay` floored by our own estimate so a peer advertising a
        // very small `max_ack_delay` (e.g. 2ms under scheduling jitter) does not trigger spurious
        // PTOs on 0%-loss links.
        let eff_ack_delay = ack_delay.max(self.peer_ack_delay_est);
        let base =
            eff_srtt + self.rttvar.saturating_mul(4).max(Duration::from_millis(1)) + eff_ack_delay;
        let shift = self.pto_backoff.min(6);
        let min_pto = Duration::from_micros(300).min(configured_rto);
        let max_pto = Duration::from_secs(10).max(configured_rto).max(base);
        base.saturating_mul(1u32 << shift).clamp(min_pto, max_pto)
    }

    pub(crate) fn tlp_timeout(&self, ack_delay: Duration) -> Option<Duration> {
        let srtt = self.srtt?;
        let eff_srtt = if self.reordering_active() {
            self.latest_reordered_rtt.map_or(srtt, |r| srtt.max(r).min(srtt.saturating_mul(3)))
        } else {
            srtt
        };
        let eff_ack_delay = ack_delay.max(self.peer_ack_delay_est);
        Some(eff_srtt + self.rttvar.saturating_mul(2) + eff_ack_delay + Duration::from_micros(200))
    }

    pub(super) fn collect_tail_probe_queued(
        &mut self,
        now: Instant,
        ack_delay: Duration,
    ) -> Option<QueuedRetx> {
        if self.tlp_probe_done {
            return None;
        }
        let tlp = self.tlp_timeout(ack_delay)?;
        let (&tail_pn, entry) = self.inflight_packets.last_key_value()?;
        let sent_at = entry.sent_at;
        let has_hd = entry.has_handshake_done;
        if now.saturating_duration_since(sent_at) < tlp {
            return None;
        }
        if has_hd {
            self.handshake_done_lost = true;
        }
        let mut stream_frames = self.frame_vec();
        if let Some(entry) = self.inflight_packets.get(&tail_pn) {
            entry.frames.clone_ack_eliciting_into(&mut stream_frames);
        }
        self.tlp_probe_done = true;
        if stream_frames.is_empty() {
            self.recycle_frame_vec(stream_frames);
            return None;
        }
        let gid = self.dup_group.get(&tail_pn).copied().unwrap_or(tail_pn);
        self.link_dup_member(tail_pn, gid);
        *self.pending_retx_groups.entry(gid).or_insert(0) += 1;
        Some(QueuedRetx { gid, frames: stream_frames })
    }

    #[cfg(test)]
    pub(crate) fn collect_tail_probe(
        &mut self,
        cid: u64,
        now: Instant,
        ack_delay: Duration,
    ) -> Vec<Packet> {
        self.collect_tail_probe_queued(now, ack_delay)
            .and_then(|item| self.commit_retx_send(cid, item, now))
            .into_iter()
            .collect()
    }

    /// Scans `inflight_packets` for packets older than `rto`, extracts only their ack-eliciting
    /// frames, and wraps them in new packets with fresh monotonically increasing PNs.
    pub fn collect_rto_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        rto: Duration,
    ) -> Vec<Packet> {
        self.collect_expired_retransmissions_inner(cid, now, rto, PtoMode::Rto)
    }

    pub(super) fn collect_expired_retx_queued(
        &mut self,
        now: Instant,
        timeout: Duration,
        mode: PtoMode,
    ) -> Vec<QueuedRetx> {
        let limit = match mode {
            PtoMode::InitialProbe => 1,
            // RFC 9002 §6.2.4: PTO emits at most 1-2 probe packets (oldest gaps first),
            // never bulk-retransmitting the entire in-flight window.
            PtoMode::Adaptive => MAX_PTO_PROBES,
            PtoMode::Rto => usize::MAX,
        };
        let mut expired = std::mem::take(&mut self.scan_scratch);
        expired.clear();
        expired.extend(
            self.inflight_packets
                .iter()
                .filter(|(_, e)| now.saturating_duration_since(e.sent_at) >= timeout)
                .map(|(&pn, _)| pn)
                .take(limit),
        );
        if expired.is_empty() {
            self.scan_scratch = expired;
            return Vec::new();
        }
        let adaptive_pto = !matches!(mode, PtoMode::Rto);
        if adaptive_pto {
            self.pto_backoff = self.pto_backoff.saturating_add(1).min(6);
        }
        let queued = self.queue_retransmissions_inner(&expired, now, (adaptive_pto, adaptive_pto));
        expired.clear();
        self.scan_scratch = expired;
        self.tlp_probe_done |= !queued.is_empty();
        queued
    }

    pub(super) fn collect_expired_retransmissions_inner(
        &mut self,
        cid: u64,
        now: Instant,
        timeout: Duration,
        mode: PtoMode,
    ) -> Vec<Packet> {
        let queued = self.collect_expired_retx_queued(now, timeout, mode);
        queued.into_iter().filter_map(|item| self.commit_retx_send(cid, item, now)).collect()
    }

    fn queue_retransmissions_inner(
        &mut self,
        lost_pns: &[u64],
        now: Instant,
        (adaptive, is_pto): (bool, bool),
    ) -> Vec<QueuedRetx> {
        if lost_pns.is_empty() {
            return Vec::new();
        }
        let inflight_before_loss = self.inflight_bytes;
        let mut queued = Vec::with_capacity(lost_pns.len());
        let mut seen_groups = std::mem::take(&mut self.group_scratch);
        seen_groups.clear();
        let mut entered_recovery = false;
        let mut unique_losses = 0usize;
        for &old_pn in lost_pns {
            let Some(entry) = self.remove_inflight_entry(old_pn) else {
                continue;
            };
            let (old_sent_at, old_wire_bytes, old_meta, has_hd) =
                (entry.sent_at, entry.wire_bytes, Some(entry.meta), entry.has_handshake_done);
            if has_hd {
                self.handshake_done_lost = true;
            }
            let existing_gid = self.unlink_dup_member(old_pn);
            let gid = existing_gid.unwrap_or(old_pn);
            let has_reliable = entry.frames.has_ack_eliciting();
            if has_reliable || has_hd {
                let mut stream_span = None;
                let mut extra_spans: Option<Vec<(u64, u64, u64)>> = None;
                match &entry.frames {
                    InflightFrames::SingleStream { stream_id, offset, data } => {
                        if !data.is_empty() && data.len() <= u32::MAX as usize {
                            stream_span = Some((*stream_id, *offset, data.len() as u32));
                        } else if !data.is_empty() {
                            extra_spans.get_or_insert_with(Vec::new).push((
                                *stream_id,
                                *offset,
                                data.len() as u64,
                            ));
                        }
                    },
                    InflightFrames::Multi(v) => {
                        for frame in v {
                            if let Frame::Stream { stream_id, offset, data } = frame
                                && !data.is_empty()
                            {
                                if stream_span.is_none() && data.len() <= u32::MAX as usize {
                                    stream_span = Some((*stream_id, *offset, data.len() as u32));
                                } else {
                                    extra_spans.get_or_insert_with(Vec::new).push((
                                        *stream_id,
                                        *offset,
                                        data.len() as u64,
                                    ));
                                }
                            }
                        }
                    },
                    InflightFrames::Empty => {},
                }
                if let Some(spans) = extra_spans {
                    self.group_extra_spans.entry(gid).or_default().extend(spans);
                }
                self.insert_retx_alias(
                    old_pn,
                    RetxAlias {
                        gid,
                        sent_at: old_sent_at,
                        wire_bytes: old_wire_bytes,
                        from_loss: !is_pto,
                        has_handshake_done: has_hd,
                        meta: old_meta,
                        stream_span,
                    },
                );
            }
            if let Some(g) = existing_gid
                && seen_groups.contains(&g)
            {
                self.recycle_inflight_frames(entry.frames);
                continue;
            }
            seen_groups.push(gid);
            entered_recovery |= old_pn > self.recovery_end_pn;
            let frames = entry.frames.into_ack_eliciting_vec(&mut self.frame_pool);
            if frames.is_empty() {
                self.recycle_frame_vec(frames);
                continue;
            }
            unique_losses += 1;
            *self.pending_retx_groups.entry(gid).or_insert(0) += 1;
            queued.push(QueuedRetx { gid, frames });
        }
        seen_groups.clear();
        self.group_scratch = seen_groups;
        // Update loss_ewma strictly on real non-PTO loss events (unique lost packets, no dup inflation).
        if adaptive && !is_pto && unique_losses > 0 {
            (0..unique_losses.min(16))
                .for_each(|_| self.loss_ewma = ((self.loss_ewma * 31) + 1024) >> 5);
        }
        if adaptive && self.fast_loss_threshold.is_some() {
            if !is_pto && unique_losses > 0 {
                if entered_recovery {
                    let (next_cwnd, did_shrink) = self.bbr.on_loss(
                        LossContext {
                            lost_pkts: unique_losses,
                            srtt: self.srtt,
                            latest_rtt: self.latest_rtt,
                            reordering_time: self.observed_reordering_time,
                            inflight_before: inflight_before_loss,
                            min_cwnd: self.min_cwnd_bytes,
                            max_cwnd: self.max_cwnd_bytes,
                            current_cwnd: self.cwnd_bytes,
                        },
                        now,
                    );
                    if did_shrink {
                        self.prior_cwnd_bytes = Some(
                            self.prior_cwnd_bytes
                                .map_or(self.cwnd_bytes, |p| p.max(self.cwnd_bytes)),
                        );
                        self.cwnd_bytes = next_cwnd;
                    }
                    self.recovery_end_pn = self.next_pn.saturating_sub(1);
                } else {
                    self.bbr.record_loss(unique_losses);
                }
            }
        } else if entered_recovery && !(adaptive && is_pto) {
            if adaptive {
                self.prior_cwnd_bytes =
                    Some(self.prior_cwnd_bytes.map_or(self.cwnd_bytes, |p| p.max(self.cwnd_bytes)));
            }
            self.cwnd_bytes = if adaptive && !self.is_congested() {
                (self.cwnd_bytes * 15 / 16).max(self.min_cwnd_bytes)
            } else {
                (self.cwnd_bytes / 2).max(self.min_cwnd_bytes)
            };
            self.recovery_end_pn = self.next_pn.saturating_sub(1);
        }
        queued
    }

    #[cfg(test)]
    fn retransmit_pns_inner(
        &mut self,
        cid: u64,
        lost_pns: &[u64],
        now: Instant,
        flags: (bool, bool),
    ) -> Vec<Packet> {
        let queued = self.queue_retransmissions_inner(lost_pns, now, flags);
        queued.into_iter().filter_map(|item| self.commit_retx_send(cid, item, now)).collect()
    }
}

#[cfg(test)]
mod test_cases;
