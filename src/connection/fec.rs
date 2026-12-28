#![allow(dead_code)]

use std::collections::BTreeMap;

use bytes::Bytes;

/// Default maximum number of active FEC decode groups retained per connection.
/// Each group holds at most `k <= 16` source packets (~22 KiB), so 16 groups cap
/// per-connection FEC decode memory at ~350 KiB strictly.
const MAX_DECODE_GROUPS: usize = 16;

/// Maximum source packets per XOR FEC group.
pub(crate) const MAX_FEC_GROUP_K: u8 = 16;

/// Minimum source packets per XOR FEC group.
pub(crate) const MIN_FEC_GROUP_K: u8 = 2;

/// Systematic XOR FEC operating mode configured on [`crate::EndpointConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FecMode {
    /// Disable FEC completely (0% redundancy overhead).
    #[default]
    Off,
    /// Dynamically enable systematic XOR parity (`k` source packets + 1 XOR repair packet) only
    /// when non-congestive random loss meets or exceeds `loss_threshold_pct` (default 10%).
    /// Strictly disabled under 1%–5% loss or when bottleneck queuing is detected.
    Adaptive {
        /// Minimum observed loss rate percentage (`1..=50`) to activate XOR parity emission.
        loss_threshold_pct: u8,
        /// Number of source packets per XOR block (`2..=16`, e.g. 8).
        group_size: u8,
    },
    /// Emit a protective XOR repair packet only on stream tail / FIN boundaries when loss is
    /// elevated, avoiding steady-state bulk redundancy while cutting tail-loss latency.
    TailOnly {
        /// Minimum observed loss rate percentage (`1..=50`) to emit tail parity.
        loss_threshold_pct: u8,
    },
}

impl FecMode {
    /// Recommended adaptive XOR FEC preset: activates at `>= 10%` non-congestive loss with
    /// `k = 8` source packets per parity packet (+12.5% nominal overhead when active, 0% below).
    pub const fn adaptive_default() -> Self {
        Self::Adaptive { loss_threshold_pct: 10, group_size: 8 }
    }

    /// Validates mode parameters.
    pub(crate) fn is_valid(self) -> bool {
        match self {
            Self::Off => true,
            Self::Adaptive { loss_threshold_pct, group_size } => {
                (1..=50).contains(&loss_threshold_pct)
                    && (MIN_FEC_GROUP_K..=MAX_FEC_GROUP_K).contains(&group_size)
            },
            Self::TailOnly { loss_threshold_pct } => (1..=50).contains(&loss_threshold_pct),
        }
    }
}

/// Wire payload of a `Frame::FecParity` (`0x09`) frame: systematic XOR parity over a contiguous
/// block of `k` single-stream packets starting at `base_pn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FecParityBlock {
    pub(crate) base_pn: u64,
    pub(crate) group_k: u8,
    pub(crate) stream_id: u64,
    pub(crate) xor_offset: u64,
    pub(crate) xor_len: u16,
    pub(crate) parity_data: Bytes,
}

/// Recovered single-stream frame reconstructed from a received XOR parity block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecoveredStream {
    pub(crate) pn: u64,
    pub(crate) stream_id: u64,
    pub(crate) offset: u64,
    pub(crate) data: Bytes,
}

/// Sender-side bounded systematic XOR encoder (zero per-packet heap allocation; reuses one buffer).
#[derive(Debug, Default)]
pub(crate) struct FecEncoder {
    base_pn: u64,
    stream_id: u64,
    count: u8,
    target_k: u8,
    xor_offset: u64,
    xor_len: u16,
    xor_buf: Vec<u8>,
}

/// Source packet descriptor passed to [`FecEncoder::push_source`].
pub(crate) struct FecSource<'a> {
    pub(crate) pn: u64,
    pub(crate) stream_id: u64,
    pub(crate) offset: u64,
    pub(crate) data: &'a [u8],
}

impl FecEncoder {
    /// Resets any partially accumulated block without emitting parity.
    #[inline]
    pub(crate) fn reset(&mut self) {
        self.count = 0;
        self.xor_offset = 0;
        self.xor_len = 0;
        self.xor_buf.clear();
    }

    /// Feeds one newly sent single-stream data packet into the current XOR block. When
    /// `count == target_k` (or `flush_tail` is true with `count >= 2`), returns the finished
    /// [`FecParityBlock`] and resets the accumulator.
    pub(crate) fn push_source(
        &mut self,
        src: FecSource<'_>,
        target_k: u8,
        flush_tail: bool,
    ) -> Option<FecParityBlock> {
        let target_k = target_k.clamp(MIN_FEC_GROUP_K, MAX_FEC_GROUP_K);
        // Contiguous PN + same stream required for compact XOR header.
        if self.count == 0
            || self.stream_id != src.stream_id
            || src.pn != self.base_pn + u64::from(self.count)
            || self.target_k != target_k
        {
            self.base_pn = src.pn;
            self.stream_id = src.stream_id;
            self.count = 0;
            self.target_k = target_k;
            self.xor_offset = 0;
            self.xor_len = 0;
            self.xor_buf.clear();
        }
        self.xor_offset ^= src.offset;
        self.xor_len ^= src.data.len() as u16;
        if src.data.len() > self.xor_buf.len() {
            self.xor_buf.resize(src.data.len(), 0);
        }
        xor_into(&mut self.xor_buf[..src.data.len()], src.data);
        self.count += 1;

        if self.count >= self.target_k || (flush_tail && self.count >= MIN_FEC_GROUP_K) {
            let block = FecParityBlock {
                base_pn: self.base_pn,
                group_k: self.count,
                stream_id: self.stream_id,
                xor_offset: self.xor_offset,
                xor_len: self.xor_len,
                parity_data: Bytes::copy_from_slice(&self.xor_buf),
            };
            self.reset();
            return Some(block);
        }
        None
    }
}

#[derive(Debug)]
struct DecodeGroup {
    base_pn: u64,
    group_k: u8,
    stream_id: u64,
    /// Bit `i` (`0..group_k`) is 1 if source packet `base_pn + i` has been XORed in.
    received_mask: u16,
    received_count: u8,
    has_parity: bool,
    /// Running XOR of all received source packets (and parity once received).
    xor_offset: u64,
    xor_len: u16,
    xor_buf: Vec<u8>,
}

impl DecodeGroup {
    fn new(base_pn: u64, group_k: u8, stream_id: u64) -> Self {
        Self {
            base_pn,
            group_k,
            stream_id,
            received_mask: 0,
            received_count: 0,
            has_parity: false,
            xor_offset: 0,
            xor_len: 0,
            xor_buf: Vec::new(),
        }
    }

    fn record_source(&mut self, pn: u64, offset: u64, data: &[u8]) {
        if pn < self.base_pn {
            return;
        }
        let idx = (pn - self.base_pn) as usize;
        if idx >= usize::from(self.group_k) {
            return;
        }
        let bit = 1u16 << idx;
        if (self.received_mask & bit) != 0 {
            return;
        }
        self.received_mask |= bit;
        self.received_count += 1;
        self.xor_offset ^= offset;
        self.xor_len ^= data.len() as u16;
        if data.len() > self.xor_buf.len() {
            self.xor_buf.resize(data.len(), 0);
        }
        xor_into(&mut self.xor_buf[..data.len()], data);
    }

    fn record_parity(&mut self, block: &FecParityBlock) {
        if self.has_parity {
            return;
        }
        self.has_parity = true;
        self.xor_offset ^= block.xor_offset;
        self.xor_len ^= block.xor_len;
        if block.parity_data.len() > self.xor_buf.len() {
            self.xor_buf.resize(block.parity_data.len(), 0);
        }
        xor_into(&mut self.xor_buf[..block.parity_data.len()], &block.parity_data);
    }

    /// Returns `Some(RecoveredStream)` if exactly one source packet is missing and parity is present.
    fn try_recover(&self) -> Option<RecoveredStream> {
        if !self.has_parity || self.received_count + 1 != self.group_k {
            return None;
        }
        let full_mask = (1u16 << self.group_k) - 1;
        let missing = full_mask & !self.received_mask;
        if missing.count_ones() != 1 {
            return None;
        }
        let missing_idx = missing.trailing_zeros() as u64;
        let recovered_len = usize::from(self.xor_len);
        if recovered_len > self.xor_buf.len() {
            return None;
        }
        Some(RecoveredStream {
            pn: self.base_pn + missing_idx,
            stream_id: self.stream_id,
            offset: self.xor_offset,
            data: Bytes::copy_from_slice(&self.xor_buf[..recovered_len]),
        })
    }

    #[inline]
    fn is_complete(&self) -> bool {
        self.received_count >= self.group_k
    }
}

/// Receiver-side strictly bounded XOR FEC decoder.
///
/// Retains at most `MAX_DECODE_GROUPS` active groups and a bounded recent-source ring
/// (`MAX_RECENT_SOURCES = 64`, ~88 KiB max) so source packets arriving before their parity
/// packet can immediately reconstruct a single missing packet in O(1) without unbounded memory.
#[derive(Debug, Default)]
pub(crate) struct FecDecoder {
    /// Active parity groups keyed by `base_pn`.
    groups: BTreeMap<u64, DecodeGroup>,
    /// Bounded cache of recently received source packets `(stream_id, offset, data)` keyed by PN.
    recent_sources: BTreeMap<u64, (u64, u64, Bytes)>,
    /// Set to `true` once any `Frame::FecParity` is observed from the peer.
    peer_sent_parity: bool,
}

const MAX_RECENT_SOURCES: usize = 64;

impl FecDecoder {
    /// Returns `true` if the decoder should cache source packets (either local FEC is enabled or
    /// the peer has emitted at least one parity packet on this connection).
    #[inline]
    pub(crate) fn has_active_or_enabled(&self, mode: FecMode) -> bool {
        self.peer_sent_parity || !matches!(mode, FecMode::Off)
    }
    /// Records an arriving single-stream source packet and attempts recovery on any waiting group.
    pub(crate) fn on_source(
        &mut self,
        pn: u64,
        stream_id: u64,
        offset: u64,
        data: &Bytes,
    ) -> Option<RecoveredStream> {
        // Store in bounded recent-source window for upcoming parity frames.
        if self.recent_sources.len() >= MAX_RECENT_SOURCES {
            self.recent_sources.pop_first();
        }
        self.recent_sources.insert(pn, (stream_id, offset, data.clone()));

        // Check if an existing parity group covers `pn` (at most 1 group since blocks are disjoint).
        let target_base = self
            .groups
            .range(..=pn)
            .next_back()
            .filter(|&(&base, g)| pn < base + u64::from(g.group_k) && g.stream_id == stream_id)
            .map(|(&base, _)| base);

        let base = target_base?;
        let recovered = {
            let group = self.groups.get_mut(&base)?;
            group.record_source(pn, offset, data);
            if group.is_complete() { None } else { group.try_recover() }
        };
        if recovered.is_some() || self.groups.get(&base).is_some_and(DecodeGroup::is_complete) {
            self.groups.remove(&base);
        }
        recovered
    }

    /// Processes an arriving [`FecParityBlock`], folding in any already-received source packets
    /// from `recent_sources`. Immediately recovers if exactly 1 packet is missing, drops if all
    /// `k` packets already arrived, or stores in `groups` (bounded to `MAX_DECODE_GROUPS`).
    pub(crate) fn on_parity(&mut self, block: FecParityBlock) -> Option<RecoveredStream> {
        self.peer_sent_parity = true;
        if !(MIN_FEC_GROUP_K..=MAX_FEC_GROUP_K).contains(&block.group_k) {
            return None;
        }
        let end_pn = block.base_pn.saturating_add(u64::from(block.group_k));
        let mut group = DecodeGroup::new(block.base_pn, block.group_k, block.stream_id);
        for (&pn, (sid, off, data)) in self.recent_sources.range(block.base_pn..end_pn) {
            if *sid == block.stream_id {
                group.record_source(pn, *off, data);
            }
        }
        if group.is_complete() {
            return None;
        }
        group.record_parity(&block);
        if let Some(rec) = group.try_recover() {
            // Also cache recovered packet in case another group/query touches it, then drop group.
            if self.recent_sources.len() >= MAX_RECENT_SOURCES {
                self.recent_sources.pop_first();
            }
            self.recent_sources.insert(rec.pn, (rec.stream_id, rec.offset, rec.data.clone()));
            return Some(rec);
        }
        while self.groups.len() >= MAX_DECODE_GROUPS {
            self.groups.pop_first();
        }
        self.groups.insert(block.base_pn, group);
        None
    }
}

#[inline]
fn xor_into(dst: &mut [u8], src: &[u8]) {
    let n = dst.len().min(src.len());
    let (d_chunks, d_rem) = dst[..n].as_chunks_mut::<8>();
    let (s_chunks, s_rem) = src[..n].as_chunks::<8>();
    for (dc, sc) in d_chunks.iter_mut().zip(s_chunks.iter()) {
        let v = u64::from_ne_bytes(*dc) ^ u64::from_ne_bytes(*sc);
        *dc = v.to_ne_bytes();
    }
    for (d, s) in d_rem.iter_mut().zip(s_rem.iter()) {
        *d ^= *s;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xor_fec_recovers_single_missing_packet_of_varying_lengths() {
        let mut enc = FecEncoder::default();
        let mut dec = FecDecoder::default();
        let payloads: [Bytes; 4] = [
            Bytes::from_static(b"hello world 0000"),
            Bytes::from_static(b"second packet with longer payload 11111111"),
            Bytes::from_static(b"short"),
            Bytes::from_static(b"fourth packet 333333333333"),
        ];
        let mut offsets = [0u64; 4];
        let mut cur = 0u64;
        for (i, p) in payloads.iter().enumerate() {
            offsets[i] = cur;
            cur += p.len() as u64;
        }

        let mut parity = None;
        for i in 0..4 {
            let p = enc.push_source(
                FecSource {
                    pn: 10 + i as u64,
                    stream_id: 7,
                    offset: offsets[i],
                    data: &payloads[i],
                },
                4,
                false,
            );
            if i < 3 {
                assert!(p.is_none());
            } else {
                parity = p;
            }
        }
        let parity = parity.expect("parity emitted at k=4");

        // Drop packet index 1 (pn=11); deliver 10, 12, 13 then parity.
        assert!(dec.on_source(10, 7, offsets[0], &payloads[0]).is_none());
        assert!(dec.on_source(12, 7, offsets[2], &payloads[2]).is_none());
        assert!(dec.on_source(13, 7, offsets[3], &payloads[3]).is_none());
        let rec = dec.on_parity(parity).expect("must recover dropped packet 11");
        assert_eq!(rec.pn, 11);
        assert_eq!(rec.stream_id, 7);
        assert_eq!(rec.offset, offsets[1]);
        assert_eq!(rec.data, payloads[1]);
        assert!(dec.groups.is_empty());
    }

    #[test]
    fn xor_fec_recovers_when_parity_arrives_before_last_source() {
        let mut enc = FecEncoder::default();
        let mut dec = FecDecoder::default();
        let p0 = Bytes::from_static(b"alpha-000");
        let p1 = Bytes::from_static(b"beta-111111");
        let p2 = Bytes::from_static(b"gamma-22");
        assert!(
            enc.push_source(FecSource { pn: 1, stream_id: 1, offset: 0, data: &p0 }, 3, false)
                .is_none()
        );
        assert!(
            enc.push_source(FecSource { pn: 2, stream_id: 1, offset: 9, data: &p1 }, 3, false)
                .is_none()
        );
        let parity = enc
            .push_source(FecSource { pn: 3, stream_id: 1, offset: 20, data: &p2 }, 3, false)
            .unwrap();

        // Deliver p0, then parity (two still missing), then p2 -> should recover p1!
        assert!(dec.on_source(1, 1, 0, &p0).is_none());
        assert!(dec.on_parity(parity).is_none());
        let rec = dec.on_source(3, 1, 20, &p2).expect("must recover p1 upon p2 arrival");
        assert_eq!(rec.pn, 2);
        assert_eq!(rec.offset, 9);
        assert_eq!(rec.data, p1);
        assert!(dec.groups.is_empty());
    }
}
