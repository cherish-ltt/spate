use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use rustc_hash::FxHashMap;

use crate::budget::AUTO_TUNE_BASE_BYTES;
use crate::protocol::{Frame, PACKET_HEADER_LEN, Packet, PacketHeader};

pub(super) const MAX_ACK_PNS_PER_FRAME: usize = 128;
const MAX_RETX_ALIASES: usize = 4096;

fn insert_sorted(values: &mut Vec<u64>, value: u64) {
    if values.last().is_none_or(|&last| last < value) {
        values.push(value);
    } else if let Err(pos) = values.binary_search(&value) {
        values.insert(pos, value);
    }
}

#[derive(Clone, Copy)]
pub(super) enum PtoMode {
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
    pub(super) largest_received_pn: u64,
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
        self.pending_mask != 0 || !self.pending_overflow.is_empty()
    }
    #[inline]
    pub fn pending_ack_count(&self) -> usize {
        self.pending_mask.count_ones() as usize + self.pending_overflow.len()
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

    pub(super) fn retire_ack_frame(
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

    pub(super) fn is_congested(&self) -> bool {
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
