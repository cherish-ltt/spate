use crate::protocol::{MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN};

pub(super) const PMTU_MAX_CANDIDATE: usize = MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 19;
const PMTU_PROBE_CANDIDATES: [usize; 2] = [4096, PMTU_MAX_CANDIDATE];
pub(super) const PMTU_WARMUP_ACKS: u64 = 2;
pub(super) const PMTU_MAX_PROBE_ATTEMPTS: u8 = 8;
const PMTU_PROBE_BACKOFF_MAX_SHIFT: u32 = 4;

#[derive(Debug)]
pub(super) struct PmtuState {
    pub(super) chunk_size: usize,
    pub(super) acked_packets: u64,
    pub(super) next_probe_at: u64,
    pub(super) probe: Option<(u64, usize)>,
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

    #[inline]
    pub(super) fn next_target(&self) -> Option<usize> {
        (!self.done
            && self.probe.is_none()
            && self.acked_packets >= PMTU_WARMUP_ACKS
            && self.acked_packets >= self.next_probe_at)
            .then(|| PMTU_PROBE_CANDIDATES.into_iter().find(|&c| c > self.chunk_size))
            .flatten()
    }

    #[inline]
    pub(super) fn on_ack(&mut self, largest_acked: u64, acked_pns: &[u64], newly_acked: usize) {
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

    pub(super) fn on_probe_loss(&mut self, loss_ewma: u32, congested: bool) {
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
