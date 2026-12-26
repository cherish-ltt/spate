use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;

use super::bbr::{AckContext, BbrState, LossContext, RateSample};
use crate::budget::AUTO_TUNE_BASE_BYTES;
use crate::protocol::{
    ACK_FLAG_HAS_BITMAP, ACK_FLAG_TRUNCATED, AckRange, FRAME_TYPE_ACK, Frame, PACKET_HEADER_LEN,
    Packet, PacketHeader, put_varint_slice, varint_len,
};

pub(super) const MAX_ACK_RANGES: usize = 128;
const RECV_WINDOW_WORDS: usize = 16;
const RECV_WINDOW_BITS: usize = RECV_WINDOW_WORDS * 64; // 1024 PNs
const MAX_RETX_ALIASES: usize = 4096;
const DEFAULT_PKT_THRESH: u64 = 3;
const MAX_PKT_THRESH: u64 = 12;
const INITIAL_REO_WND_NUM: u32 = 1; // srtt * 1 / 8
const MAX_REO_WND_NUM: u32 = 4; // srtt * 4 / 8 = srtt / 2
const MAX_PTO_PROBES: usize = 2;

#[derive(Clone, Copy, Debug)]
struct SendMeta {
    delivered_at_send: u64,
    delivered_time_at_send: Instant,
    first_sent_time: Instant,
    is_app_limited: bool,
}

#[derive(Clone, Copy, Debug)]
struct RetxAlias {
    gid: u64,
    sent_at: Instant,
    wire_bytes: usize,
    from_loss: bool,
    meta: Option<SendMeta>,
}

#[derive(Clone, Copy)]
pub(super) enum PtoMode {
    Rto,
    Adaptive,
    InitialProbe,
}

/// Fixed-size 1024-bit sliding reception window (zero heap allocation).
/// Bit `i` (`0..1024`) represents packet number `largest - i`.
#[derive(Debug, Default)]
struct RecvPnWindow {
    largest: u64,
    has_any: bool,
    words: [u64; RECV_WINDOW_WORDS],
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
    pub inflight_packets: BTreeMap<u64, (Instant, usize, Vec<Frame>)>,
    inflight_bytes: usize,
    recv_window: RecvPnWindow,
    largest_received_at: Option<Instant>,
    ack_needed: bool,
    ack_eliciting_since_ack: usize,
    pub(super) largest_received_pn: u64,
    largest_acked_pn: u64,
    ack_coverage_floor: u64,
    recovery_end_pn: u64,
    cwnd_bytes: usize,
    min_cwnd_bytes: usize,
    max_cwnd_bytes: usize,
    prior_cwnd_bytes: Option<usize>,
    fast_loss_threshold: Option<u64>,
    pkt_thresh: u64,
    reo_wnd_num: u32,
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
    pub(super) acked_stream_data: Vec<(u64, u64, u64)>,
    delivered_bytes: u64,
    delivered_time: Option<Instant>,
    first_sent_time: Option<Instant>,
    app_limited_until: u64,
    send_meta: FxHashMap<u64, SendMeta>,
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
        let pkt_thresh = fast_loss_threshold.unwrap_or(DEFAULT_PKT_THRESH).clamp(1, MAX_PKT_THRESH);
        Self {
            next_pn: 1,
            cwnd_bytes,
            min_cwnd_bytes,
            max_cwnd_bytes,
            fast_loss_threshold,
            pkt_thresh,
            reo_wnd_num: INITIAL_REO_WND_NUM,
            bbr: BbrState::new(cwnd_bytes),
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
    pub(super) fn pacing_rate_bps(&self) -> Option<f64> {
        self.fast_loss_threshold.and_then(|_| self.bbr.pacing_rate_bps())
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
            is_app_limited: self.app_limited_until > self.delivered_bytes,
        }
    }

    #[inline]
    pub(crate) fn insert_inflight(
        &mut self,
        pn: u64,
        now: Instant,
        wire_bytes: usize,
        frames: Vec<Frame>,
    ) {
        let meta = self.snapshot_send_meta(now);
        if let Some((_, old_bytes, old_frames)) =
            self.inflight_packets.insert(pn, (now, wire_bytes, frames))
        {
            self.inflight_bytes = self.inflight_bytes.saturating_sub(old_bytes);
            self.recycle_frame_vec(old_frames);
        }
        self.send_meta.insert(pn, meta);
        self.inflight_bytes = self.inflight_bytes.saturating_add(wire_bytes);
    }

    #[inline]
    fn remove_inflight_with_meta(
        &mut self,
        pn: u64,
    ) -> Option<(Instant, usize, Vec<Frame>, Option<SendMeta>)> {
        let entry = self.inflight_packets.remove(&pn)?;
        self.inflight_bytes = self.inflight_bytes.saturating_sub(entry.1);
        let meta = self.send_meta.remove(&pn);
        Some((entry.0, entry.1, entry.2, meta))
    }

    #[inline]
    pub(crate) fn remove_inflight(&mut self, pn: u64) -> Option<(Instant, usize, Vec<Frame>)> {
        let (sent_at, bytes, frames, _) = self.remove_inflight_with_meta(pn)?;
        Some((sent_at, bytes, frames))
    }

    /// Reassigns an in-flight retransmission's PN to the newest monotonic PN right before
    /// wire transmission (keeping its duplicate group and `sent_at` accurate). If `old_pn` is
    /// already the newest PN, only refreshes `sent_at`.
    pub(crate) fn reassign_inflight_pn(&mut self, old_pn: u64, now: Instant) -> u64 {
        if old_pn + 1 == self.next_pn {
            if let Some((sent_at, _, _)) = self.inflight_packets.get_mut(&old_pn) {
                *sent_at = now;
                let meta = SendMeta {
                    delivered_at_send: self.delivered_bytes,
                    delivered_time_at_send: self.delivered_time.unwrap_or(now),
                    first_sent_time: self.first_sent_time.unwrap_or(now),
                    is_app_limited: self.app_limited_until > self.delivered_bytes,
                };
                self.send_meta.insert(old_pn, meta);
            }
            return old_pn;
        }
        let Some((_, wire_bytes, frames)) = self.remove_inflight(old_pn) else {
            return old_pn;
        };
        let gid = self.unlink_dup_member(old_pn).unwrap_or(old_pn);
        let new_pn = self.alloc_pn();
        self.insert_inflight(new_pn, now, wire_bytes, frames);
        self.link_dup_member(new_pn, gid);
        new_pn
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
            if self.largest_received_pn == 0 { pn > 1 } else { pn != self.largest_received_pn + 1 };
        if self.recv_window.insert(pn) {
            self.largest_received_pn = pn;
            self.largest_received_at = Some(now);
        }
        self.ack_needed = true;
        self.ack_eliciting_since_ack = self.ack_eliciting_since_ack.saturating_add(1);
        ooo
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
        self.ack_needed = false;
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
        self.ack_needed = false;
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
    fn on_spurious_loss(&mut self) {
        self.spurious_losses = self.spurious_losses.saturating_add(1);
        if let Some(prior_cwnd) = self.prior_cwnd_bytes.take() {
            self.cwnd_bytes = self.cwnd_bytes.max(prior_cwnd).min(self.max_cwnd_bytes);
        }
        if self.fast_loss_threshold.is_some() {
            self.pkt_thresh = self.pkt_thresh.saturating_add(1).min(MAX_PKT_THRESH);
            self.bbr.on_spurious_loss();
        }
        self.reo_wnd_num = self.reo_wnd_num.saturating_add(1).min(MAX_REO_WND_NUM);
        // Decay loss_ewma to counteract the false loss penalty.
        self.loss_ewma = (self.loss_ewma * 31) >> 5;
    }

    #[inline]
    fn retire_acked_pn(
        &mut self,
        pn: u64,
        adaptive: bool,
    ) -> Option<(Instant, usize, Option<SendMeta>)> {
        let (sent_at, wire_bytes, retired_frames, meta) =
            if let Some((sent_at, wire_bytes, mut frames, meta)) =
                self.remove_inflight_with_meta(pn)
            {
                if let Some(gid) = self.unlink_dup_member(pn) {
                    self.remove_dup_group(gid, &mut frames, false);
                }
                (sent_at, wire_bytes, frames, meta)
            } else {
                let alias = self.retx_aliases.remove(&pn)?;
                self.unlink_group_alias_only(alias.gid, pn);
                if adaptive && alias.from_loss {
                    self.on_spurious_loss();
                }
                let mut frames = self.frame_vec();
                self.remove_dup_group(alias.gid, &mut frames, true);
                (alias.sent_at, alias.wire_bytes, frames, alias.meta)
            };
        for frame in &retired_frames {
            if let Frame::Stream { stream_id, offset, data } = frame
                && !data.is_empty()
            {
                self.acked_stream_data.push((*stream_id, *offset, data.len() as u64));
            }
        }
        self.recycle_frame_vec(retired_frames);
        Some((sent_at, wire_bytes, meta))
    }

    /// Retires all siblings and aliases in duplicate group `gid` in O(k) via reverse indices.
    fn remove_dup_group(
        &mut self,
        gid: u64,
        retired_frames: &mut Vec<Frame>,
        collect_frames: bool,
    ) {
        let mut collected = !collect_frames;
        if let Some(members) = self.group_members.remove(&gid) {
            for sib in members {
                self.dup_group.remove(&sib);
                if let Some((_, _, mut frames)) = self.remove_inflight(sib) {
                    if !collected {
                        retired_frames.append(&mut frames);
                        collected = true;
                    }
                    self.recycle_frame_vec(frames);
                }
            }
        }
        if let Some(aliases) = self.group_aliases.remove(&gid) {
            for alias_pn in aliases {
                self.retx_aliases.remove(&alias_pn);
            }
        }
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

    /// Retires all in-flight packets and aliases in `[low..=high]`.
    fn retire_pn_range(
        &mut self,
        range: std::ops::RangeInclusive<u64>,
        (largest_acked, adaptive): (u64, bool),
        acc: &mut AckRetireAcc,
    ) {
        let (low, high) = (*range.start(), *range.end());
        let mut scratch = std::mem::take(&mut self.scan_scratch);
        scratch.clear();
        scratch.extend(self.inflight_packets.range(low..=high).map(|(&pn, _)| pn));
        if !self.retx_aliases.is_empty() {
            scratch.extend(self.retx_aliases.range(low..=high).map(|(&pn, _)| pn));
        }
        for pn in scratch.drain(..) {
            if let Some((sent_at, bytes, meta)) = self.retire_acked_pn(pn, adaptive) {
                acc.newly_acked += 1;
                acc.acked_bytes = acc.acked_bytes.saturating_add(bytes);
                if pn == largest_acked && acc.largest_sent_at.is_none() {
                    acc.largest_sent_at = Some(sent_at);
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
        let is_new_largest = largest_acked >= self.largest_acked_pn;
        self.largest_acked_pn = self.largest_acked_pn.max(largest_acked);
        let inflight_before = self.inflight_bytes;
        let spurious_before = self.spurious_losses;
        let mut acc = AckRetireAcc::default();
        let mut probe_acked = false;

        let mut low = largest_acked.saturating_sub(ack.first_range);
        if probe_pn.is_some_and(|p| p >= low && p <= largest_acked) {
            probe_acked = true;
        }
        self.retire_pn_range(low..=largest_acked, (largest_acked, adaptive), &mut acc);

        for r in ack.ranges {
            let Some(high) = low.checked_sub(r.gap.saturating_add(2)) else {
                break;
            };
            low = high.saturating_sub(r.len);
            if probe_pn.is_some_and(|p| p >= low && p <= high) {
                probe_acked = true;
            }
            self.retire_pn_range(low..=high, (largest_acked, adaptive), &mut acc);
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
                    if let Some((sent_at, bytes, meta)) = self.retire_acked_pn(pn, adaptive) {
                        acc.newly_acked += 1;
                        acc.acked_bytes = acc.acked_bytes.saturating_add(bytes);
                        if pn == largest_acked && acc.largest_sent_at.is_none() {
                            acc.largest_sent_at = Some(sent_at);
                        }
                        Self::update_best_sample(&mut acc.best_sample, sent_at, meta);
                    }
                }
            }
        }

        if is_new_largest {
            self.ack_coverage_floor = if ack.truncated { lowest_covered } else { 0 };
        }

        // Strict RFC 9002: only update RTT when `largest_acked` itself was newly acknowledged.
        if let Some(sent_at) = acc.largest_sent_at {
            let raw_rtt = now.saturating_duration_since(sent_at);
            self.update_rtt(raw_rtt, Duration::from_micros(ack.ack_delay_us));
        }

        let (newly_acked, acked_bytes) = (acc.newly_acked, acc.acked_bytes);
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
                        let del = self.delivered_bytes.saturating_sub(meta.delivered_at_send);
                        let send_elapsed = sent_at.saturating_duration_since(meta.first_sent_time);
                        let ack_elapsed =
                            now.saturating_duration_since(meta.delivered_time_at_send);
                        (
                            del,
                            send_elapsed.max(ack_elapsed),
                            meta.delivered_at_send,
                            meta.is_app_limited,
                        )
                    } else {
                        (0, Duration::ZERO, self.delivered_bytes, false)
                    };
                let sample = RateSample {
                    delivered_bytes: delivered,
                    interval,
                    prior_delivered,
                    acked_pkts: newly_acked,
                    acked_bytes,
                    is_app_limited,
                    latest_rtt: self.latest_rtt,
                    srtt: self.srtt,
                    inflight_before,
                    inflight_after: self.inflight_bytes,
                };
                let restored_cwnd =
                    (self.spurious_losses > spurious_before).then_some(self.cwnd_bytes);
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
    pub(crate) fn loss_delay(&self) -> Option<Duration> {
        let srtt = self.srtt?;
        let max_rtt = srtt.max(self.latest_rtt.unwrap_or(srtt));
        let reo_wnd = srtt.saturating_mul(self.reo_wnd_num) / 8;
        Some((max_rtt + reo_wnd).max(Duration::from_millis(1)))
    }

    /// Returns the earliest RACK time-based loss deadline for in-flight packets with
    /// `pn < largest_acked_pn` (RFC 9002 §6.2.1).
    pub(crate) fn next_loss_time(&self) -> Option<Instant> {
        let delay = self.loss_delay()?;
        if self.largest_acked_pn == 0 {
            return None;
        }
        self.inflight_packets
            .range(..self.largest_acked_pn)
            .next()
            .map(|(_, (sent_at, _, _))| *sent_at + delay)
    }

    pub(super) fn collect_fast_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        adaptive: bool,
    ) -> Vec<Packet> {
        let loss_delay = if adaptive { self.loss_delay() } else { None };
        let floor = self.ack_coverage_floor;
        let pkt_thresh = self.fast_loss_threshold.map(|_| self.pkt_thresh);
        let is_lost = |pn: u64, sent_at: Instant| {
            let pkt_lost = pn >= floor
                && pkt_thresh.is_some_and(|t| pn.saturating_add(t) <= self.largest_acked_pn);
            let time_lost = adaptive
                && pn < self.largest_acked_pn
                && loss_delay.is_some_and(|d| now.saturating_duration_since(sent_at) >= d);
            pkt_lost || time_lost
        };
        let mut lost_pns = std::mem::take(&mut self.scan_scratch);
        lost_pns.clear();
        // `inflight_packets` is a BTreeMap keyed by PN, so `lost_pns` is naturally ordered
        // oldest-first (earliest stream gap first) to minimize HoL blocking.
        lost_pns.extend(
            self.inflight_packets
                .iter()
                .filter(|&(&pn, &(sent_at, _, _))| is_lost(pn, sent_at))
                .map(|(&pn, _)| pn),
        );
        if lost_pns.is_empty() {
            self.scan_scratch = lost_pns;
            return Vec::new();
        }
        let packets = self.retransmit_pns_inner(cid, &lost_pns, now, (adaptive, false));
        lost_pns.clear();
        self.scan_scratch = lost_pns;
        packets
    }

    pub(super) fn is_congested(&self) -> bool {
        if self.fast_loss_threshold.is_some() {
            return self.bbr.is_queue_building(self.srtt, self.latest_rtt);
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
        // RFC 9002 §6.2.1: PTO = smoothed_rtt + max(4 * rttvar, kGranularity) + max_ack_delay
        let base = srtt + self.rttvar.saturating_mul(4).max(Duration::from_millis(1)) + ack_delay;
        let shift = self.pto_backoff.min(6);
        let min_pto = Duration::from_micros(300).min(configured_rto);
        let max_pto = Duration::from_secs(10).max(configured_rto).max(base);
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
        let gid = self.dup_group.get(&tail_pn).copied().unwrap_or(tail_pn);
        self.link_dup_member(tail_pn, gid);
        self.link_dup_member(new_pn, gid);
        vec![Packet { header: PacketHeader { cid, pn: new_pn }, frames: stream_frames }]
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

    pub(super) fn collect_expired_retransmissions_inner(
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
        match mode {
            PtoMode::InitialProbe => expired.truncate(1),
            // RFC 9002 §6.2.4: PTO emits at most 1-2 probe packets (oldest gaps first),
            // never bulk-retransmitting the entire in-flight window.
            PtoMode::Adaptive => expired.truncate(MAX_PTO_PROBES),
            PtoMode::Rto => {},
        }
        let adaptive_pto = !matches!(mode, PtoMode::Rto);
        if adaptive_pto {
            self.pto_backoff = self.pto_backoff.saturating_add(1).min(6);
        }
        let packets = self.retransmit_pns_inner(cid, &expired, now, (adaptive_pto, adaptive_pto));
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
        (adaptive, is_pto): (bool, bool),
    ) -> Vec<Packet> {
        if lost_pns.is_empty() {
            return Vec::new();
        }
        let inflight_before_loss = self.inflight_bytes;
        let mut packets = Vec::with_capacity(lost_pns.len());
        let mut seen_groups = std::mem::take(&mut self.group_scratch);
        seen_groups.clear();
        let mut entered_recovery = false;
        let mut unique_losses = 0usize;
        for &old_pn in lost_pns {
            let Some((old_sent_at, old_wire_bytes, mut frames, old_meta)) =
                self.remove_inflight_with_meta(old_pn)
            else {
                continue;
            };
            let existing_gid = self.unlink_dup_member(old_pn);
            let gid = existing_gid.unwrap_or(old_pn);
            let has_reliable = frames.iter().any(|f| f.is_ack_eliciting());
            if has_reliable {
                self.insert_retx_alias(
                    old_pn,
                    RetxAlias {
                        gid,
                        sent_at: old_sent_at,
                        wire_bytes: old_wire_bytes,
                        from_loss: !is_pto,
                        meta: old_meta,
                    },
                );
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
            unique_losses += 1;
            let wire_bytes = frames_wire_len(&frames);
            let new_pn = self.alloc_pn();
            let mut packet_frames = self.frame_vec();
            packet_frames.extend(frames.iter().cloned());
            self.insert_inflight(new_pn, now, wire_bytes, frames);
            self.link_dup_member(new_pn, gid);
            packets
                .push(Packet { header: PacketHeader { cid, pn: new_pn }, frames: packet_frames });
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
                            inflight_before: inflight_before_loss,
                            min_cwnd: self.min_cwnd_bytes,
                            max_cwnd: self.max_cwnd_bytes,
                            current_cwnd: self.cwnd_bytes,
                        },
                        now,
                    );
                    if did_shrink {
                        self.prior_cwnd_bytes = Some(self.cwnd_bytes);
                        self.cwnd_bytes = next_cwnd;
                    }
                    self.recovery_end_pn = self.next_pn.saturating_sub(1);
                } else {
                    self.bbr.record_loss(unique_losses);
                }
            }
        } else if entered_recovery && !(adaptive && is_pto) {
            if adaptive {
                self.prior_cwnd_bytes = Some(self.cwnd_bytes);
            }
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

#[cfg(test)]
mod test_cases;
