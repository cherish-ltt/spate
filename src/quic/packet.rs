//! RFC 9000 §17 & RFC 9001 §5 QUIC v1 packet headers, PN truncation/reconstruction, coalesced
//! datagram splitting, and in-place AEAD + Header Protection.

use rustls::quic::{DirectionalKeys, HeaderProtectionKey, PacketKey};

use super::varint;

/// Standard QUIC version 1 (RFC 9000).
pub(crate) const QUIC_VERSION_1: u32 = 0x0000_0001;

/// Minimum UDP payload length required for a Client Initial datagram (RFC 9000 §14.1).
pub(crate) const MIN_INITIAL_DATAGRAM_LEN: usize = 1200;

/// Maximum QUIC Connection ID length in RFC 9000 §17.2.
pub(crate) const MAX_CID_LEN: usize = 20;

/// Local Connection ID length used by Spate endpoints (8 bytes = `u64` big-endian).
pub(crate) const LOCAL_CID_LEN: usize = 8;

/// Stack-allocated QUIC Connection ID (`0..=20` bytes, zero heap allocation).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ConnectionId {
    len: u8,
    bytes: [u8; MAX_CID_LEN],
}

impl ConnectionId {
    pub(crate) const EMPTY: Self = Self { len: 0, bytes: [0u8; MAX_CID_LEN] };

    #[inline]
    pub(crate) fn from_u64(cid: u64) -> Self {
        let mut bytes = [0u8; MAX_CID_LEN];
        bytes[..8].copy_from_slice(&cid.to_be_bytes());
        Self { len: 8, bytes }
    }

    #[inline]
    pub(crate) fn from_slice(src: &[u8]) -> Option<Self> {
        if src.len() > MAX_CID_LEN {
            return None;
        }
        let mut bytes = [0u8; MAX_CID_LEN];
        bytes[..src.len()].copy_from_slice(src);
        Some(Self { len: src.len() as u8, bytes })
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len as usize
    }

    #[inline]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }

    #[inline]
    pub(crate) fn as_u64(&self) -> Option<u64> {
        if self.len == 8 {
            Some(u64::from_be_bytes(self.bytes[..8].try_into().expect("8B")))
        } else {
            None
        }
    }
}

impl std::fmt::Debug for ConnectionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cid(")?;
        for b in self.as_bytes() {
            write!(f, "{b:02x}")?;
        }
        write!(f, ")")
    }
}

/// QUIC v1 packet encryption level / type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PacketType {
    Initial,
    ZeroRtt,
    Handshake,
    Retry,
    Short,
}

/// Unprotected packet header parsed before Header Protection removal.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ParsedHeader {
    pub(crate) pkt_type: PacketType,
    #[allow(dead_code)]
    pub(crate) version: u32,
    pub(crate) dcid: ConnectionId,
    pub(crate) scid: ConnectionId,
    /// Offset of the Packet Number field from the start of the packet slice.
    pub(crate) pn_offset: usize,
    /// Total length of this QUIC packet within the UDP datagram (for coalesced packet splitting).
    pub(crate) total_len: usize,
}

/// Extracts the destination CID and whether the packet is a Client Initial from a raw UDP datagram
/// for fast demultiplexing in `Endpoint`.
#[inline]
pub(crate) fn peek_demux_header(datagram: &[u8]) -> Option<(ConnectionId, bool)> {
    let &first = datagram.first()?;
    if first & 0x80 != 0 {
        // Long header: 1B flags + 4B version + 1B dcid_len + dcid
        if datagram.len() < 7 {
            return None;
        }
        let version = u32::from_be_bytes([datagram[1], datagram[2], datagram[3], datagram[4]]);
        if version != QUIC_VERSION_1 {
            return None;
        }
        let dcid_len = datagram[5] as usize;
        if dcid_len > MAX_CID_LEN || datagram.len() < 6 + dcid_len {
            return None;
        }
        let dcid = ConnectionId::from_slice(&datagram[6..6 + dcid_len])?;
        let is_initial = (first & 0x30) == 0x00;
        Some((dcid, is_initial))
    } else {
        // Short header (1-RTT): fixed bit (0x40) must be set; local CID is always 8 bytes.
        if first & 0x40 == 0 || datagram.len() < 1 + LOCAL_CID_LEN + 20 {
            return None;
        }
        let dcid = ConnectionId::from_slice(&datagram[1..1 + LOCAL_CID_LEN])?;
        Some((dcid, false))
    }
}

/// Parses a single QUIC packet header starting at `buf[0]`, returning its metadata and total length
/// (supporting coalesced packets in one UDP datagram).
pub(crate) fn parse_packet_header(buf: &[u8], local_cid_len: usize) -> Option<ParsedHeader> {
    let &first = buf.first()?;
    if first & 0x80 != 0 {
        // Long Header (RFC 9000 §17.2)
        if buf.len() < 7 || (first & 0x40) == 0 {
            return None;
        }
        let version = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]);
        if version != QUIC_VERSION_1 {
            return None;
        }
        let pkt_type = match (first >> 4) & 0x03 {
            0 => PacketType::Initial,
            1 => PacketType::ZeroRtt,
            2 => PacketType::Handshake,
            3 => PacketType::Retry,
            _ => unreachable!(),
        };
        let dcid_len = buf[5] as usize;
        if dcid_len > MAX_CID_LEN || buf.len() < 6 + dcid_len + 1 {
            return None;
        }
        let dcid = ConnectionId::from_slice(&buf[6..6 + dcid_len])?;
        let scid_pos = 6 + dcid_len;
        let scid_len = buf[scid_pos] as usize;
        if scid_len > MAX_CID_LEN || buf.len() < scid_pos + 1 + scid_len {
            return None;
        }
        let scid = ConnectionId::from_slice(&buf[scid_pos + 1..scid_pos + 1 + scid_len])?;
        let mut cursor = &buf[scid_pos + 1 + scid_len..];
        if pkt_type == PacketType::Retry {
            return Some(ParsedHeader {
                pkt_type,
                version,
                dcid,
                scid,
                pn_offset: buf.len(),
                total_len: buf.len(),
            });
        }
        if pkt_type == PacketType::Initial {
            let token_len = varint::decode_slice(&mut cursor)? as usize;
            if cursor.len() < token_len {
                return None;
            }
            cursor = &cursor[token_len..];
        }
        let payload_len = varint::decode_slice(&mut cursor)? as usize;
        if cursor.len() < payload_len {
            return None;
        }
        let pn_offset = buf.len() - cursor.len();
        let total_len = pn_offset + payload_len;
        Some(ParsedHeader { pkt_type, version, dcid, scid, pn_offset, total_len })
    } else {
        // Short Header (1-RTT, RFC 9000 §17.3): consumes the remainder of the UDP datagram.
        if (first & 0x40) == 0 || buf.len() < 1 + local_cid_len {
            return None;
        }
        let dcid = ConnectionId::from_slice(&buf[1..1 + local_cid_len])?;
        Some(ParsedHeader {
            pkt_type: PacketType::Short,
            version: QUIC_VERSION_1,
            dcid,
            scid: ConnectionId::EMPTY,
            pn_offset: 1 + local_cid_len,
            total_len: buf.len(),
        })
    }
}

/// Computes the compact Packet Number encoded length (`2` or `4` bytes) per RFC 9000 §17.1.
#[inline]
pub(crate) const fn encoded_pn_len(full_pn: u64, largest_acked: Option<u64>) -> usize {
    let num_unacked = match largest_acked {
        Some(la) => full_pn.saturating_sub(la).saturating_add(1),
        None => full_pn.saturating_add(1),
    };
    if num_unacked < (1 << 15) { 2 } else { 4 }
}

/// Reconstructs the full 62-bit Packet Number from a truncated PN (RFC 9000 Appendix A.3).
#[inline]
pub(crate) fn decode_pn(largest_pn: Option<u64>, truncated_pn: u32, pn_len: usize) -> u64 {
    let pn_nbits = (pn_len as u32) * 8;
    let expected_pn = largest_pn.map_or(0, |l| l.saturating_add(1));
    let pn_win = 1u64 << pn_nbits;
    let pn_hwin = pn_win / 2;
    let pn_mask = pn_win - 1;
    let candidate = (expected_pn & !pn_mask) | u64::from(truncated_pn);
    if candidate.saturating_add(pn_hwin) <= expected_pn && candidate < (1u64 << 62) - pn_win {
        candidate + pn_win
    } else if candidate > expected_pn.saturating_add(pn_hwin) && candidate >= pn_win {
        candidate - pn_win
    } else {
        candidate
    }
}

#[inline]
fn write_truncated_pn(pn: u64, pn_len: usize, out: &mut [u8]) {
    let be = pn.to_be_bytes();
    out[..pn_len].copy_from_slice(&be[8 - pn_len..8]);
}

#[inline]
fn read_truncated_pn(bytes: &[u8]) -> u32 {
    let mut val = 0u32;
    for &b in bytes {
        val = (val << 8) | u32::from(b);
    }
    val
}

/// Removes Header Protection in place and returns `(full_pn, key_phase, payload_offset, tag_len)`.
pub(crate) fn unprotect_header_in_place(
    pkt: &mut [u8],
    pn_offset: usize,
    largest_pn: Option<u64>,
    keys: &DirectionalKeys,
) -> Option<(u64, bool, usize, usize)> {
    let tag_len = keys.packet.tag_len();
    let sample_len = keys.header.sample_len();
    let sample_offset = pn_offset.checked_add(4)?;
    if pkt.len() < sample_offset + sample_len {
        return None;
    }
    let mut sample = [0u8; 32];
    sample[..sample_len].copy_from_slice(&pkt[sample_offset..sample_offset + sample_len]);

    let (before_pn, from_pn) = pkt.split_at_mut(pn_offset);
    let first = &mut before_pn[0];
    let pn_avail = from_pn.len().min(4);
    keys.header.decrypt_in_place(&sample[..sample_len], first, &mut from_pn[..pn_avail]).ok()?;

    let first_val = *first;
    let is_long = first_val & 0x80 != 0;
    let reserved_mask = if is_long { 0x0c } else { 0x18 };
    if first_val & reserved_mask != 0 {
        return None;
    }
    let key_phase = !is_long && (first_val & 0x04 != 0);
    let pn_len = ((first_val & 0x03) + 1) as usize;
    let payload_offset = pn_offset + pn_len;
    if pkt.len() < payload_offset + tag_len {
        return None;
    }
    let truncated_pn = read_truncated_pn(&pkt[pn_offset..payload_offset]);
    let full_pn = decode_pn(largest_pn, truncated_pn, pn_len);
    Some((full_pn, key_phase, payload_offset, tag_len))
}

/// Removes Header Protection and decrypts a QUIC packet in place.
///
/// Returns `(full_pn, key_phase, payload_range)` where `pkt[payload_range]` is the decrypted
/// QUIC frame plaintext.
pub(crate) fn decrypt_packet_in_place(
    pkt: &mut [u8],
    pn_offset: usize,
    largest_pn: Option<u64>,
    keys: &DirectionalKeys,
) -> Option<(u64, bool, std::ops::Range<usize>)> {
    let (full_pn, key_phase, payload_offset, _) =
        unprotect_header_in_place(pkt, pn_offset, largest_pn, keys)?;
    let (header, payload_and_tag) = pkt.split_at_mut(payload_offset);
    let plaintext = keys.packet.decrypt_in_place(full_pn, header, payload_and_tag).ok()?;
    let pt_len = plaintext.len();
    Some((full_pn, key_phase, payload_offset..payload_offset + pt_len))
}

/// Encrypts a Long Header packet (Initial or Handshake) into `out`, appending the protected wire
/// bytes (including AEAD tag and Header Protection) and returning the number of bytes written.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encrypt_long_packet(
    out: &mut Vec<u8>,
    pkt_type: PacketType,
    dcid: ConnectionId,
    scid: ConnectionId,
    pn: u64,
    largest_acked: Option<u64>,
    plaintext: &[u8],
    min_total_len: usize,
    pkt_key: &dyn PacketKey,
    hp_key: &dyn HeaderProtectionKey,
) -> usize {
    let start = out.len();
    let tag_len = pkt_key.tag_len();
    let pn_len = encoded_pn_len(pn, largest_acked);
    let type_bits: u8 = match pkt_type {
        PacketType::Initial => 0x00,
        PacketType::ZeroRtt => 0x10,
        PacketType::Handshake => 0x20,
        _ => unreachable!("invalid long packet type"),
    };
    let first = 0xc0 | type_bits | ((pn_len - 1) as u8);

    // Header prefix before Length field.
    out.push(first);
    out.extend_from_slice(&QUIC_VERSION_1.to_be_bytes());
    out.push(dcid.len() as u8);
    out.extend_from_slice(dcid.as_bytes());
    out.push(scid.len() as u8);
    out.extend_from_slice(scid.as_bytes());
    if pkt_type == PacketType::Initial {
        // Empty token
        out.push(0);
    }

    // Ensure HP sample availability: pn_len + padded_pt_len >= 4 (so pn_len + pt + tag >= 20).
    let mut pad_len = 4usize.saturating_sub(pn_len + plaintext.len());
    // Compute header size with 2-byte length varint (covers up to 16383 bytes) to pad Client Initial.
    let prefix_len = out.len() - start;
    let payload_len_base = pn_len + plaintext.len() + pad_len + tag_len;
    let len_varint_sz = varint::encoded_len(payload_len_base as u64);
    let current_total = prefix_len + len_varint_sz + payload_len_base;
    if min_total_len > current_total {
        let extra = min_total_len - current_total;
        // Adjust if length varint grows from 1B to 2B.
        let new_payload_base = payload_len_base + extra;
        let new_len_varint_sz = varint::encoded_len(new_payload_base as u64);
        let growth = new_len_varint_sz - len_varint_sz;
        pad_len += extra.saturating_sub(growth);
    }

    let final_payload_len = pn_len + plaintext.len() + pad_len + tag_len;
    varint::encode_vec(final_payload_len as u64, out);
    let pn_offset = out.len() - start;
    let pn_pos = out.len();
    out.resize(pn_pos + pn_len, 0);
    write_truncated_pn(pn, pn_len, &mut out[pn_pos..pn_pos + pn_len]);

    let payload_start = out.len();
    out.extend_from_slice(plaintext);
    if pad_len > 0 {
        out.resize(out.len() + pad_len, 0);
    }
    let tag_pos = out.len();
    out.resize(tag_pos + tag_len, 0);

    // AEAD encrypt in place over plaintext+padding.
    let pkt_slice = &mut out[start..];
    let header_len = payload_start - start;
    let (header, rest) = pkt_slice.split_at_mut(header_len);
    let (ct, tag_slot) = rest.split_at_mut(plaintext.len() + pad_len);
    let tag = pkt_key.encrypt_in_place(pn, header, ct).expect("QUIC AEAD encrypt");
    tag_slot.copy_from_slice(tag.as_ref());

    // Header Protection.
    apply_header_protection(pkt_slice, pn_offset, pn_len, hp_key);
    out.len() - start
}

/// Encrypts a 1-RTT Short Header packet directly in place inside `out[start..]` where the caller
/// writes frames into `out` starting at `payload_start` (after `write_short_header_prefix`), or
/// encrypts `plaintext` directly into `out`.
///
/// Returns the total encoded packet byte length.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encrypt_short_packet(
    out: &mut Vec<u8>,
    dcid: ConnectionId,
    pn: u64,
    largest_acked: Option<u64>,
    key_phase: bool,
    plaintext: &[u8],
    pkt_key: &dyn PacketKey,
    hp_key: &dyn HeaderProtectionKey,
) -> usize {
    let start = out.len();
    let tag_len = pkt_key.tag_len();
    let pn_len = encoded_pn_len(pn, largest_acked);
    let first = 0x40 | (u8::from(key_phase) << 2) | ((pn_len - 1) as u8);

    out.push(first);
    out.extend_from_slice(dcid.as_bytes());
    let pn_offset = out.len() - start;
    let pn_pos = out.len();
    out.resize(pn_pos + pn_len, 0);
    write_truncated_pn(pn, pn_len, &mut out[pn_pos..pn_pos + pn_len]);

    let pad_len = 4usize.saturating_sub(pn_len + plaintext.len());
    let payload_start = out.len();
    out.extend_from_slice(plaintext);
    if pad_len > 0 {
        out.resize(out.len() + pad_len, 0);
    }
    let tag_pos = out.len();
    out.resize(tag_pos + tag_len, 0);

    let pkt_slice = &mut out[start..];
    let header_len = payload_start - start;
    let (header, rest) = pkt_slice.split_at_mut(header_len);
    let (ct, tag_slot) = rest.split_at_mut(plaintext.len() + pad_len);
    let tag = pkt_key.encrypt_in_place(pn, header, ct).expect("QUIC 1-RTT AEAD encrypt");
    tag_slot.copy_from_slice(tag.as_ref());

    apply_header_protection(pkt_slice, pn_offset, pn_len, hp_key);
    out.len() - start
}

/// Reserves a Short Header prefix in `out` so callers can serialize frames directly into `out`
/// without an intermediate buffer, then call [`seal_short_packet_in_place`].
#[inline]
pub(crate) fn begin_short_packet(
    out: &mut Vec<u8>,
    dcid: ConnectionId,
    pn: u64,
    largest_acked: Option<u64>,
    key_phase: bool,
) -> (usize, usize, usize) {
    let start = out.len();
    let pn_len = encoded_pn_len(pn, largest_acked);
    let first = 0x40 | (u8::from(key_phase) << 2) | ((pn_len - 1) as u8);
    out.push(first);
    out.extend_from_slice(dcid.as_bytes());
    let pn_offset = out.len() - start;
    let pn_pos = out.len();
    out.resize(pn_pos + pn_len, 0);
    write_truncated_pn(pn, pn_len, &mut out[pn_pos..pn_pos + pn_len]);
    (start, pn_offset, pn_len)
}

/// Seals a Short Header packet whose frames were written directly after [`begin_short_packet`].
#[allow(clippy::too_many_arguments)]
#[inline]
pub(crate) fn seal_short_packet_in_place(
    out: &mut Vec<u8>,
    start: usize,
    pn_offset: usize,
    pn_len: usize,
    pn: u64,
    pkt_key: &dyn PacketKey,
    hp_key: &dyn HeaderProtectionKey,
) -> usize {
    let header_len = pn_offset + pn_len;
    let pt_len_raw = out.len() - start - header_len;
    let pad_len = 4usize.saturating_sub(pn_len + pt_len_raw);
    if pad_len > 0 {
        out.resize(out.len() + pad_len, 0);
    }
    let pt_len = pt_len_raw + pad_len;
    let tag_len = pkt_key.tag_len();
    out.resize(out.len() + tag_len, 0);

    let pkt_slice = &mut out[start..];
    let (header, rest) = pkt_slice.split_at_mut(header_len);
    let (ct, tag_slot) = rest.split_at_mut(pt_len);
    let tag = pkt_key.encrypt_in_place(pn, header, ct).expect("QUIC 1-RTT AEAD seal");
    tag_slot.copy_from_slice(tag.as_ref());

    apply_header_protection(pkt_slice, pn_offset, pn_len, hp_key);
    out.len() - start
}

#[inline]
fn apply_header_protection(
    pkt_slice: &mut [u8],
    pn_offset: usize,
    pn_len: usize,
    hp_key: &dyn HeaderProtectionKey,
) {
    let sample_len = hp_key.sample_len();
    let sample_offset = pn_offset + 4;
    let mut sample = [0u8; 32];
    sample[..sample_len].copy_from_slice(&pkt_slice[sample_offset..sample_offset + sample_len]);
    let (before_pn, from_pn) = pkt_slice.split_at_mut(pn_offset);
    hp_key
        .encrypt_in_place(&sample[..sample_len], &mut before_pn[0], &mut from_pn[..pn_len])
        .expect("QUIC header protection");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pn_decode_rfc9000_appendix_a_example() {
        // RFC 9000 Appendix A.3 example: largest_pn = 0xa82f30ea, truncated 2B = 0x9b32 -> 0xa82f9b32.
        assert_eq!(decode_pn(Some(0xa82f_30ea), 0x9b32, 2), 0xa82f_9b32);
        assert_eq!(decode_pn(None, 0, 2), 0);
        assert_eq!(decode_pn(Some(0), 1, 2), 1);
    }
}
