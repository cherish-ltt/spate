use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;

use crate::budget::AUTO_TUNE_BASE_BYTES;
use crate::protocol::{
    ACK_FLAG_HAS_BITMAP, ACK_FLAG_TRUNCATED, AckRange, FRAME_TYPE_ACK, Frame, PACKET_HEADER_LEN,
    Packet, PacketHeader, put_varint_slice, varint_len,
};

pub(super) const MAX_ACK_RANGES: usize = 128;
const RECV_WINDOW_WORDS: usize = 16;
const RECV_WINDOW_BITS: usize = RECV_WINDOW_WORDS * 64; // 1024 PNs
const MAX_RETX_ALIASES: usize = 4096;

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
    fast_loss_threshold: Option<u64>,
    srtt: Option<Duration>,
    latest_rtt: Option<Duration>,
    min_rtt: Option<Duration>,
    rttvar: Duration,
    pto_backoff: u32,
    pub(super) tlp_probe_done: bool,
    pub(super) loss_ewma: u32,
    pub(super) dup_group: FxHashMap<u64, u64>,
    retx_aliases: FxHashMap<u64, (u64, Instant, usize)>,
    pub(super) acked_stream_data: Vec<(u64, u64, u64)>,
    frame_pool: Vec<Vec<Frame>>,
    scan_scratch: Vec<u64>,
    group_scratch: Vec<u64>,
}

pub(super) fn frames_wire_len(frames: &[Frame]) -> usize {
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
        let Frame::Ack { largest_acked, ack_delay_us, first_range, ranges, bitmap, truncated } =
            Frame::ack_from_pns(largest_acked, 0, acked_pns)
        else {
            unreachable!()
        };
        let ack = AckInput {
            largest_acked,
            ack_delay_us,
            first_range,
            ranges: &ranges,
            bitmap,
            truncated,
        };
        self.retire_ack_ranges(&ack, now, false, None);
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

    /// Retires all siblings in duplicate group `gid`.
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

    /// Retires all in-flight packets and aliases in `[low..=high]`.
    fn retire_pn_range(
        &mut self,
        range: std::ops::RangeInclusive<u64>,
        largest_acked: u64,
        largest_sent_at: &mut Option<Instant>,
        stats: &mut (usize, usize),
    ) {
        let (low, high) = (*range.start(), *range.end());
        let mut scratch = std::mem::take(&mut self.scan_scratch);
        scratch.clear();
        scratch.extend(self.inflight_packets.range(low..=high).map(|(&pn, _)| pn));
        if !self.retx_aliases.is_empty() {
            if high.saturating_sub(low) <= 16 {
                for pn in low..=high {
                    if self.retx_aliases.contains_key(&pn) {
                        scratch.push(pn);
                    }
                }
            } else {
                scratch.extend(
                    self.retx_aliases.keys().copied().filter(|&pn| pn >= low && pn <= high),
                );
            }
        }
        for pn in scratch.drain(..) {
            if let Some((sent_at, bytes)) = self.retire_acked_pn(pn) {
                stats.0 += 1;
                stats.1 = stats.1.saturating_add(bytes);
                if pn == largest_acked && largest_sent_at.is_none() {
                    *largest_sent_at = Some(sent_at);
                }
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
        let mut stats = (0usize, 0usize); // (newly_acked, acked_bytes)
        let mut largest_sent_at = None::<Instant>;
        let mut probe_acked = false;

        let mut low = largest_acked.saturating_sub(ack.first_range);
        if probe_pn.is_some_and(|p| p >= low && p <= largest_acked) {
            probe_acked = true;
        }
        self.retire_pn_range(low..=largest_acked, largest_acked, &mut largest_sent_at, &mut stats);

        for r in ack.ranges {
            let Some(high) = low.checked_sub(r.gap.saturating_add(2)) else {
                break;
            };
            low = high.saturating_sub(r.len);
            if probe_pn.is_some_and(|p| p >= low && p <= high) {
                probe_acked = true;
            }
            self.retire_pn_range(low..=high, largest_acked, &mut largest_sent_at, &mut stats);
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
                    if let Some((sent_at, bytes)) = self.retire_acked_pn(pn) {
                        stats.0 += 1;
                        stats.1 = stats.1.saturating_add(bytes);
                        if pn == largest_acked && largest_sent_at.is_none() {
                            largest_sent_at = Some(sent_at);
                        }
                    }
                }
            }
        }

        if is_new_largest {
            self.ack_coverage_floor = if ack.truncated { lowest_covered } else { 0 };
        }

        // Strict RFC 9002: only update RTT when `largest_acked` itself was newly acknowledged.
        if let Some(sent_at) = largest_sent_at {
            let raw_rtt = now.saturating_duration_since(sent_at);
            self.update_rtt(raw_rtt, Duration::from_micros(ack.ack_delay_us));
        }

        let (newly_acked, acked_bytes) = stats;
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
                        (acked_bytes / 4).max(1)
                    }
                } else {
                    acked_bytes
                };
                self.cwnd_bytes = self.cwnd_bytes.saturating_add(growth).min(self.max_cwnd_bytes);
            }
        }
        (newly_acked, probe_acked)
    }

    pub(super) fn collect_fast_retransmissions(
        &mut self,
        cid: u64,
        now: Instant,
        adaptive: bool,
    ) -> Vec<Packet> {
        let loss_delay = adaptive.then_some(self.srtt).flatten().map(|s| {
            let m = s.max(self.latest_rtt.unwrap_or(s));
            (m + m / 8).max(Duration::from_micros(250))
        });
        let floor = self.ack_coverage_floor;
        let is_lost = |pn: u64, sent_at: Instant| {
            let pkt_lost = pn >= floor
                && self
                    .fast_loss_threshold
                    .is_some_and(|t| pn.saturating_add(t) <= self.largest_acked_pn);
            let time_lost = adaptive
                && pn < self.largest_acked_pn
                && loss_delay.is_some_and(|d| now.saturating_duration_since(sent_at) >= d);
            pkt_lost || time_lost
        };
        let mut lost_pns = std::mem::take(&mut self.scan_scratch);
        lost_pns.clear();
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
        // Only send extra redundant copies on fast retransmission when loss is genuinely severe
        // and the path is not congested; avoid wasting wire bandwidth at low/moderate loss.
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

    pub(super) fn is_congested(&self) -> bool {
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

#[cfg(test)]
mod test_cases;
