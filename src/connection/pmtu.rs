use std::time::{Duration, Instant};

use crate::protocol::{MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN};

/// Standard IPv6 1500B Internet MTU chunk payload (`1500 - 40 IPv6 - 8 UDP - 35 Spate = 1417B`).
pub(super) const PMTU_INTERNET_IPV6_CANDIDATE: usize = 1417;
/// Standard IPv4 1500B Internet MTU chunk payload (`1500 - 20 IPv4 - 8 UDP - 35 Spate = 1437B`).
pub(super) const PMTU_INTERNET_IPV4_CANDIDATE: usize = 1437;
pub(super) const PMTU_MAX_CANDIDATE: usize = MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 19;
/// Escalation ladder: try standard 1500B IPv4 first (falling back to 1417B on failure for IPv6 /
/// 1480B tunnels), then jumbo frames for loopback/LAN paths.
const PMTU_PROBE_CANDIDATES: [usize; 3] = [PMTU_INTERNET_IPV4_CANDIDATE, 4096, PMTU_MAX_CANDIDATE];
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
    /// Lowest candidate chunk size known to be unreachable on the current path (via `EMSGSIZE` or
    /// exhausted probe attempts). Prevents re-probing sizes `>= ceiling` while allowing fallback
    /// probes below it (e.g. `1437` failing -> fallback to `1417`).
    pub(super) failed_ceiling: usize,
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
            failed_ceiling: usize::MAX,
            done: base >= PMTU_MAX_CANDIDATE,
        }
    }

    pub(super) fn reset(&mut self, base: usize) {
        *self = Self { acked_packets: self.acked_packets, ..Self::new(base) };
    }

    #[inline]
    fn next_candidate(&self) -> Option<usize> {
        if let Some(c) = PMTU_PROBE_CANDIDATES
            .into_iter()
            .find(|&c| c > self.chunk_size && c < self.failed_ceiling)
        {
            return Some(c);
        }
        // If 1437B failed (e.g. IPv6 1500B MTU or tunnel overhead), fall back once to 1417B.
        if self.chunk_size < PMTU_INTERNET_IPV6_CANDIDATE
            && PMTU_INTERNET_IPV6_CANDIDATE < self.failed_ceiling
        {
            return Some(PMTU_INTERNET_IPV6_CANDIDATE);
        }
        None
    }

    /// Returns the next probe target chunk size when probing is eligible.
    ///
    /// Standard 1500B Internet MTU candidates (`<= 1437B`) are allowed on non-congested lossy WAN
    /// links within the bounded attempt cap so random packet loss does not lock the path at 1337B.
    /// Jumbo candidates (`> 1437B`) still require `loss_ewma == 0 && !congested`.
    #[inline]
    pub(super) fn next_target(&self, loss_ewma: u32, congested: bool) -> Option<usize> {
        if self.done
            || self.probe.is_some()
            || congested
            || self.acked_packets < PMTU_WARMUP_ACKS
            || self.acked_packets < self.next_probe_at
        {
            return None;
        }
        let target = self.next_candidate()?;
        if target > PMTU_INTERNET_IPV4_CANDIDATE && loss_ewma != 0 {
            return None;
        }
        Some(target)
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

    /// Records an unreachable ceiling when the OS rejects `target` with `EMSGSIZE` (DF bit).
    /// Immediately stops probing if no smaller unprobed candidate remains (e.g. `4096` rejected
    /// after confirming `1437`), or falls back to `1417` if `1437` was rejected.
    #[inline]
    pub(super) fn on_emsgsize(&mut self, target: usize) {
        self.probe = None;
        self.attempts = 0;
        self.next_probe_at = 0;
        self.failed_ceiling = self.failed_ceiling.min(target);
        self.done = self.next_candidate().is_none();
    }

    /// Updates PMTU state on an incoming ACK; `probe_acked` indicates whether the active probe PN
    /// was acknowledged in this ACK frame.
    ///
    /// Uses `pkt_thresh` (from RACK reordering tracking; `None` when reordering is active and
    /// time-based detection governs) plus `probe_timeout` so reordered/jittered paths never
    /// falsely declare an in-flight probe lost before its ACK arrives.
    #[inline]
    pub(super) fn on_ack(
        &mut self,
        largest_acked: u64,
        probe_acked: bool,
        newly_acked: usize,
        timing: (Instant, Duration, Option<u64>),
    ) {
        let (now, probe_timeout, pkt_thresh) = timing;
        self.acked_packets = self.acked_packets.saturating_add(newly_acked as u64);
        let Some((pn, target, sent_at)) = self.probe else {
            return;
        };
        if probe_acked {
            self.probe = None;
            self.chunk_size = target;
            self.attempts = 0;
            self.next_probe_at = 0;
            self.done = self.next_candidate().is_none();
        } else if pkt_thresh.is_some_and(|t| pn.saturating_add(t) <= largest_acked)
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
        let failed_target = self.probe.take().map(|(_, target, _)| target);
        if self.attempts >= PMTU_MAX_PROBE_ATTEMPTS {
            if let Some(target) = failed_target {
                self.failed_ceiling = self.failed_ceiling.min(target);
            }
            self.attempts = 0;
            self.next_probe_at = 0;
            self.done = self.next_candidate().is_none();
            return;
        }
        let shift = self.attempts.min(PMTU_PROBE_BACKOFF_MAX_SHIFT as u8) as u32;
        self.next_probe_at = self.acked_packets.saturating_add(PMTU_WARMUP_ACKS << shift);
    }
}
