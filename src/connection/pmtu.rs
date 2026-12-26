use std::time::{Duration, Instant};

use crate::protocol::{MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN};

pub(super) const PMTU_MAX_CANDIDATE: usize = MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 19;
const PMTU_PROBE_CANDIDATES: [usize; 2] = [4096, PMTU_MAX_CANDIDATE];
pub(super) const PMTU_WARMUP_ACKS: u64 = 2;
pub(super) const PMTU_MAX_PROBE_ATTEMPTS: u8 = 2;
const PMTU_PROBE_BACKOFF_MAX_SHIFT: u32 = 3;

#[derive(Debug)]
pub(super) struct PmtuState {
    pub(super) chunk_size: usize,
    pub(super) acked_packets: u64,
    pub(super) next_probe_at: u64,
    /// In-flight isolated PMTU probe: `(probe_pn, target_chunk_size, sent_at)`.
    pub(super) probe: Option<(u64, usize, Instant)>,
    pub(super) attempts: u8,
    pub(super) done: bool,
}

impl PmtuState {
    pub(super) fn new(base: usize) -> Self {
        Self {
            chunk_size: base.max(1),
            acked_packets: 0,
            next_probe_at: 0,
            probe: None,
            attempts: 0,
            done: base >= PMTU_MAX_CANDIDATE,
        }
    }

    pub(super) fn reset(&mut self, base: usize) {
        *self = Self { acked_packets: self.acked_packets, ..Self::new(base) };
    }

    /// Returns the next probe target chunk size only when the path is loss-free and uncongested.
    #[inline]
    pub(super) fn next_target(&self, loss_ewma: u32, congested: bool) -> Option<usize> {
        (!self.done
            && self.probe.is_none()
            && loss_ewma == 0
            && !congested
            && self.acked_packets >= PMTU_WARMUP_ACKS
            && self.acked_packets >= self.next_probe_at)
            .then(|| PMTU_PROBE_CANDIDATES.into_iter().find(|&c| c > self.chunk_size))
            .flatten()
    }

    /// Returns the `Frame::PmtuProbe { padding }` length needed to match the wire size of a
    /// `Frame::Stream` carrying `target_chunk_size` bytes (`16 + 19 + target = 16 + 3 + padding`).
    #[inline]
    pub(super) fn probe_padding_for(target_chunk_size: usize) -> u16 {
        (target_chunk_size + 16).min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 3) as u16
    }

    #[inline]
    pub(super) fn record_probe_sent(&mut self, pn: u64, target: usize, now: Instant) {
        self.probe = Some((pn, target, now));
        self.attempts = self.attempts.saturating_add(1);
    }

    /// Immediately stops probing when the OS rejects the oversized datagram with `EMSGSIZE` (DF bit).
    #[inline]
    pub(super) fn on_emsgsize(&mut self) {
        self.probe = None;
        self.done = true;
    }

    /// Updates PMTU state on an incoming ACK; `probe_acked` indicates whether the active probe PN
    /// was acknowledged in this ACK frame.
    #[inline]
    pub(super) fn on_ack(
        &mut self,
        largest_acked: u64,
        probe_acked: bool,
        newly_acked: usize,
        timing: (Instant, Duration),
    ) {
        let (now, probe_timeout) = timing;
        self.acked_packets = self.acked_packets.saturating_add(newly_acked as u64);
        let Some((pn, target, sent_at)) = self.probe else {
            return;
        };
        if probe_acked {
            self.probe = None;
            self.chunk_size = target;
            self.attempts = 0;
            self.next_probe_at = 0;
            self.done |= target >= PMTU_MAX_CANDIDATE;
        } else if pn.saturating_add(3) <= largest_acked
            || now.saturating_duration_since(sent_at) >= probe_timeout
        {
            self.on_probe_loss();
        }
    }

    /// Quietly expires an unacknowledged isolated probe on timer tick without affecting congestion
    /// control or `loss_ewma`.
    #[inline]
    pub(super) fn check_timeout(&mut self, now: Instant, probe_timeout: Duration) {
        if let Some((_, _, sent_at)) = self.probe
            && now.saturating_duration_since(sent_at) >= probe_timeout
        {
            self.on_probe_loss();
        }
    }

    pub(super) fn on_probe_loss(&mut self) {
        self.probe = None;
        if self.attempts >= PMTU_MAX_PROBE_ATTEMPTS {
            self.done = true;
            return;
        }
        let shift = self.attempts.min(PMTU_PROBE_BACKOFF_MAX_SHIFT as u8) as u32;
        self.next_probe_at = self.acked_packets.saturating_add(PMTU_WARMUP_ACKS << shift);
    }
}
