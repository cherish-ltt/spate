use std::fmt;

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Fixed packet header size in bytes: `CID (8 bytes) + PN (8 bytes)`.
pub const PACKET_HEADER_LEN: usize = 16;

/// Frame type identifier for [`Frame::Stream`].
pub const FRAME_TYPE_STREAM: u8 = 0x01;

/// Frame type identifier for [`Frame::Ack`].
pub const FRAME_TYPE_ACK: u8 = 0x02;

/// Frame type identifier for [`Frame::ConnectionClose`].
pub const FRAME_TYPE_CONNECTION_CLOSE: u8 = 0x03;

/// Frame type identifier for [`Frame::MaxStreamData`].
pub const FRAME_TYPE_MAX_STREAM_DATA: u8 = 0x04;

/// Frame type identifier for [`Frame::MaxData`].
pub const FRAME_TYPE_MAX_DATA: u8 = 0x05;

/// Frame type identifier for [`Frame::StopSending`].
pub const FRAME_TYPE_STOP_SENDING: u8 = 0x06;

/// Frame type identifier for [`Frame::WindowProbe`].
pub const FRAME_TYPE_WINDOW_PROBE: u8 = 0x07;

/// Frame type identifier for [`Frame::PmtuProbe`].
pub const FRAME_TYPE_PMTU_PROBE: u8 = 0x08;

/// Frame type identifier for [`Frame::FecParity`].
pub const FRAME_TYPE_FEC_PARITY: u8 = 0x09;

/// Flag bit in [`Frame::Ack`] indicating a trailing 128-bit dense bitmap is present.
pub const ACK_FLAG_HAS_BITMAP: u8 = 0x01;

/// Flag bit in [`Frame::Ack`] indicating older received PNs were truncated from the frame.
pub const ACK_FLAG_TRUNCATED: u8 = 0x02;

/// Maximum UDP datagram payload size safe for macOS loopback (`net.inet.udp.maxdgram = 9216`).
pub const MAX_DATAGRAM_SIZE: usize = 9216;

/// Maximum byte length of a [`Frame::ConnectionClose`] `reason` payload that fits in a single
/// [`MAX_DATAGRAM_SIZE`] UDP datagram (`9216 - 16 - 5 = 9195` bytes).
pub const MAX_CLOSE_REASON_LEN: usize = MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 5;

/// Maximum encoded byte length of a 64-bit unsigned LEB128 varint.
pub const MAX_VARINT_LEN: usize = 10;

/// Returns the unsigned LEB128 encoded byte length of `v`.
#[inline]
pub(crate) const fn varint_len(mut v: u64) -> usize {
    let mut len = 1;
    while v >= 0x80 {
        v >>= 7;
        len += 1;
    }
    len
}

/// Encodes `v` as unsigned LEB128 into `out` and returns the number of bytes written.
#[allow(dead_code)]
#[inline]
pub(crate) fn put_varint_slice(mut v: u64, out: &mut [u8]) -> usize {
    let mut i = 0;
    while v >= 0x80 {
        out[i] = (v as u8 & 0x7f) | 0x80;
        v >>= 7;
        i += 1;
    }
    out[i] = v as u8;
    i + 1
}

/// Encodes `v` as unsigned LEB128 into `buf`.
#[inline]
pub(crate) fn put_varint(mut v: u64, buf: &mut BytesMut) {
    while v >= 0x80 {
        buf.put_u8((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    buf.put_u8(v as u8);
}

/// Decodes an unsigned LEB128 varint from `buf`, advancing `buf` past the decoded bytes.
#[inline]
pub(crate) fn decode_varint_slice(buf: &mut &[u8]) -> Result<u64, ProtocolError> {
    let mut value = 0u64;
    let mut shift = 0u32;
    for i in 0..MAX_VARINT_LEN {
        let &byte = buf.get(i).ok_or(ProtocolError::TruncatedFrame)?;
        let low = u64::from(byte & 0x7f);
        if i == 9 && low > 1 {
            return Err(ProtocolError::TruncatedFrame);
        }
        value |= low << shift;
        if byte & 0x80 == 0 {
            if i > 0 && byte == 0 {
                return Err(ProtocolError::TruncatedFrame);
            }
            *buf = &buf[i + 1..];
            return Ok(value);
        }
        shift += 7;
    }
    Err(ProtocolError::TruncatedFrame)
}

/// Decodes an unsigned LEB128 varint from a pre-validated `Bytes` buffer.
#[inline]
pub(crate) fn get_varint_bytes(buf: &mut Bytes) -> u64 {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = buf.get_u8();
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
}

/// Errors produced during binary packet encoding or decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    /// Datagram was shorter than the 16-byte packet header.
    TruncatedHeader,
    /// A frame header or payload was truncated before its declared length.
    TruncatedFrame,
    /// Encountered an unrecognized frame type tag.
    UnknownFrameType(u8),
    /// A `Frame::Stream` or `Frame::ConnectionClose` payload exceeded `u16::MAX` bytes.
    PayloadTooLarge(usize),
    /// A `Frame::Ack` contained more than `u8::MAX` additional ranges.
    TooManyAckedPns(usize),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TruncatedHeader => {
                write!(f, "packet shorter than {PACKET_HEADER_LEN}-byte header")
            },
            Self::TruncatedFrame => f.write_str("truncated frame in packet"),
            Self::UnknownFrameType(ty) => write!(f, "unknown frame type: 0x{ty:02x}"),
            Self::PayloadTooLarge(n) => {
                write!(f, "stream frame payload too large: {n} bytes (max {})", u16::MAX)
            },
            Self::TooManyAckedPns(n) => {
                write!(f, "too many ack ranges: {n} (max {})", u8::MAX)
            },
        }
    }
}

impl std::error::Error for ProtocolError {}

/// 16-byte connection and packet header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketHeader {
    pub cid: u64,
    pub pn: u64,
}

/// A single `(gap, len)` pair in a compact [`Frame::Ack`], following RFC 9000 semantics:
/// `gap` is the number of missing packet numbers minus 1 between the previous range's low bound
/// and this range's high bound; `len` is the number of acknowledged packet numbers minus 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AckRange {
    pub gap: u64,
    pub len: u64,
}

/// Protocol frames carried inside a [`Packet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Stream payload frame (`0x01`). An empty `data` slice encodes FIN at `offset`.
    Stream { stream_id: u64, offset: u64, data: Bytes },
    /// Compact hybrid Range + optional 128-bit Bitmap acknowledgment frame (`0x02`).
    Ack {
        largest_acked: u64,
        /// Microseconds elapsed between receiving `largest_acked` and emitting this ACK.
        ack_delay_us: u64,
        /// Number of contiguous acknowledged PNs below `largest_acked` (`[largest - first_range ..= largest]`).
        first_range: u64,
        /// Additional `(gap, len)` ranges below `first_range`, ordered from newest to oldest.
        ranges: Vec<AckRange>,
        /// Optional trailing 128-bit dense bitmap: `(gap, bits)`.
        /// `top = prev_low - gap - 2`; bit `i` (`0..128`) acknowledges `top - i`.
        bitmap: Option<(u64, u128)>,
        /// `true` if older received PNs in the receiver's window could not fit in this frame.
        truncated: bool,
    },
    /// Graceful connection termination frame (`0x03`).
    ConnectionClose { error_code: u16, reason: Bytes },
    /// Per-stream absolute receive limit advertised by the receiver (`0x04`).
    MaxStreamData { stream_id: u64, max_offset: u64 },
    /// Connection-wide absolute receive limit advertised by the receiver (`0x05`).
    MaxData { max_offset: u64 },
    /// Receiver request to stop sending on a stream (`0x06`).
    StopSending { stream_id: u64 },
    /// Sender query for the peer's current receive limits (`0x07`).
    WindowProbe { stream_id: u64 },
    /// Isolated DPLPMTUD probe frame (`0x08`) carrying `padding` zero bytes; ack-eliciting but
    /// carries no application data and never consumes flow-control credit.
    PmtuProbe { padding: u16 },
    /// Systematic XOR FEC parity frame (`0x09`) covering `group_k` consecutive single-stream
    /// packets starting at `base_pn`. Non-ack-eliciting and never retransmitted.
    FecParity {
        base_pn: u64,
        group_k: u8,
        stream_id: u64,
        xor_offset: u64,
        xor_len: u16,
        parity_data: Bytes,
    },
}

/// A complete spate UDP packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    pub header: PacketHeader,
    pub frames: Vec<Frame>,
}

impl Frame {
    /// Constructs a compact [`Frame::Ack`] from `largest_acked`, `ack_delay_us`, and an arbitrary
    /// slice of acknowledged packet numbers (automatically deduplicated and sorted).
    pub fn ack_from_pns(largest_acked: u64, ack_delay_us: u64, pns: &[u64]) -> Self {
        let mut sorted: Vec<u64> = pns.iter().copied().filter(|&p| p <= largest_acked).collect();
        sorted.push(largest_acked);
        sorted.sort_unstable();
        sorted.dedup();
        let mut i = sorted.len() - 1;
        let mut cur_low = sorted[i];
        while i > 0 && sorted[i - 1] + 1 == cur_low {
            i -= 1;
            cur_low = sorted[i];
        }
        let first_range = largest_acked - cur_low;
        let mut ranges = Vec::new();
        while i > 0 {
            let prev_low = cur_low;
            i -= 1;
            let high = sorted[i];
            let mut low = high;
            while i > 0 && sorted[i - 1] + 1 == low {
                i -= 1;
                low = sorted[i];
            }
            let gap = prev_low - high - 2;
            let len = high - low;
            ranges.push(AckRange { gap, len });
            cur_low = low;
        }
        Self::Ack {
            largest_acked,
            ack_delay_us,
            first_range,
            ranges,
            bitmap: None,
            truncated: false,
        }
    }

    /// Returns `true` if `self` is a [`Frame::Ack`] that acknowledges `target_pn`.
    pub fn ack_contains(&self, target_pn: u64) -> bool {
        let Self::Ack { largest_acked, first_range, ranges, bitmap, .. } = self else {
            return false;
        };
        if target_pn > *largest_acked {
            return false;
        }
        let mut low = largest_acked.saturating_sub(*first_range);
        if target_pn >= low {
            return true;
        }
        for r in ranges {
            let Some(high) = low.checked_sub(r.gap.saturating_add(2)) else {
                return false;
            };
            low = high.saturating_sub(r.len);
            if target_pn <= high && target_pn >= low {
                return true;
            }
            if target_pn > high {
                return false;
            }
        }
        if let Some((bgap, bits)) = *bitmap
            && let Some(top) = low.checked_sub(bgap.saturating_add(2))
            && target_pn <= top
        {
            let diff = top - target_pn;
            return diff < 128 && ((bits >> diff) & 1) != 0;
        }
        false
    }

    #[inline]
    pub(crate) fn put_control_wire(&self, out: &mut [u8]) -> usize {
        let (ty, a, b) = match *self {
            Self::MaxStreamData { stream_id, max_offset } => {
                (FRAME_TYPE_MAX_STREAM_DATA, stream_id, Some(max_offset))
            },
            Self::MaxData { max_offset } => (FRAME_TYPE_MAX_DATA, max_offset, None),
            Self::StopSending { stream_id } => (FRAME_TYPE_STOP_SENDING, stream_id, None),
            Self::WindowProbe { stream_id } => (FRAME_TYPE_WINDOW_PROBE, stream_id, None),
            _ => return 0,
        };
        out[0] = ty;
        out[1..9].copy_from_slice(&a.to_be_bytes());
        b.map_or(9, |v| {
            out[9..17].copy_from_slice(&v.to_be_bytes());
            17
        })
    }

    /// Returns the serialized byte length of this frame.
    pub fn encoded_len(&self) -> usize {
        match self {
            Frame::Stream { data, .. } => 19 + data.len(),
            Frame::Ack { largest_acked, ack_delay_us, first_range, ranges, bitmap, .. } => {
                let mut len = 2
                    + varint_len(*largest_acked)
                    + varint_len(*ack_delay_us)
                    + varint_len(*first_range)
                    + 1;
                for r in ranges {
                    len += varint_len(r.gap) + varint_len(r.len);
                }
                if let Some((bgap, _)) = bitmap {
                    len += varint_len(*bgap) + 16;
                }
                len
            },
            Frame::ConnectionClose { reason, .. } => 5 + reason.len(),
            Frame::MaxStreamData { .. } => 17,
            Frame::MaxData { .. } => 9,
            Frame::StopSending { .. } => 9,
            Frame::WindowProbe { .. } => 9,
            Frame::PmtuProbe { padding } => 3 + *padding as usize,
            Frame::FecParity { parity_data, .. } => 30 + parity_data.len(),
        }
    }

    /// Returns `true` for reliable control frames that require acknowledgment.
    pub fn is_reliable_control(&self) -> bool {
        matches!(
            self,
            Frame::MaxStreamData { .. } | Frame::MaxData { .. } | Frame::StopSending { .. }
        )
    }

    /// Returns `true` if this frame is ack-eliciting (`Stream`, `PmtuProbe`, or reliable control).
    pub fn is_ack_eliciting(&self) -> bool {
        matches!(self, Frame::Stream { .. } | Frame::PmtuProbe { .. }) || self.is_reliable_control()
    }
}

impl Packet {
    /// Returns the total serialized byte length of this packet.
    pub fn encoded_len(&self) -> usize {
        PACKET_HEADER_LEN + self.frames.iter().map(Frame::encoded_len).sum::<usize>()
    }

    /// Returns `true` if this packet contains at least one ack-eliciting frame.
    pub fn is_ack_eliciting(&self) -> bool {
        self.frames.iter().any(Frame::is_ack_eliciting)
    }

    /// Encodes the packet in big-endian TLV format into `buf`.
    pub fn encode(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        let start = buf.len();
        buf.reserve(self.encoded_len());
        buf.put_u64(self.header.cid);
        buf.put_u64(self.header.pn);
        for frame in &self.frames {
            match frame {
                Frame::Stream { stream_id, offset, data } => {
                    let Ok(len) = u16::try_from(data.len()) else {
                        buf.truncate(start);
                        return Err(ProtocolError::PayloadTooLarge(data.len()));
                    };
                    buf.put_u8(FRAME_TYPE_STREAM);
                    buf.put_u64(*stream_id);
                    buf.put_u64(*offset);
                    buf.put_u16(len);
                    buf.put_slice(data);
                },
                Frame::Ack {
                    largest_acked,
                    ack_delay_us,
                    first_range,
                    ranges,
                    bitmap,
                    truncated,
                } => {
                    let Ok(count) = u8::try_from(ranges.len()) else {
                        buf.truncate(start);
                        return Err(ProtocolError::TooManyAckedPns(ranges.len()));
                    };
                    let mut flags = 0u8;
                    if bitmap.is_some() {
                        flags |= ACK_FLAG_HAS_BITMAP;
                    }
                    if *truncated {
                        flags |= ACK_FLAG_TRUNCATED;
                    }
                    buf.put_u8(FRAME_TYPE_ACK);
                    buf.put_u8(flags);
                    put_varint(*largest_acked, buf);
                    put_varint(*ack_delay_us, buf);
                    put_varint(*first_range, buf);
                    buf.put_u8(count);
                    for r in ranges {
                        put_varint(r.gap, buf);
                        put_varint(r.len, buf);
                    }
                    if let Some((bgap, bits)) = bitmap {
                        put_varint(*bgap, buf);
                        buf.put_u128(*bits);
                    }
                },
                Frame::ConnectionClose { error_code, reason } => {
                    let Ok(len) = u16::try_from(reason.len()) else {
                        buf.truncate(start);
                        return Err(ProtocolError::PayloadTooLarge(reason.len()));
                    };
                    buf.put_u8(FRAME_TYPE_CONNECTION_CLOSE);
                    buf.put_u16(*error_code);
                    buf.put_u16(len);
                    buf.put_slice(reason);
                },
                Frame::PmtuProbe { padding } => {
                    buf.put_u8(FRAME_TYPE_PMTU_PROBE);
                    buf.put_u16(*padding);
                    buf.put_bytes(0, *padding as usize);
                },
                Frame::FecParity {
                    base_pn,
                    group_k,
                    stream_id,
                    xor_offset,
                    xor_len,
                    parity_data,
                } => {
                    let Ok(len) = u16::try_from(parity_data.len()) else {
                        buf.truncate(start);
                        return Err(ProtocolError::PayloadTooLarge(parity_data.len()));
                    };
                    buf.put_u8(FRAME_TYPE_FEC_PARITY);
                    buf.put_u64(*base_pn);
                    buf.put_u8(*group_k);
                    buf.put_u64(*stream_id);
                    buf.put_u64(*xor_offset);
                    buf.put_u16(*xor_len);
                    buf.put_u16(len);
                    buf.put_slice(parity_data);
                },
                other => {
                    let mut tmp = [0u8; 17];
                    let n = other.put_control_wire(&mut tmp);
                    buf.put_slice(&tmp[..n]);
                },
            }
        }
        Ok(())
    }

    /// Zero-copy decodes a packet from an owned `Bytes` buffer.
    pub fn decode_bytes(mut buf: Bytes) -> Result<Self, ProtocolError> {
        Self::validate_scan(&buf)?;
        let (cid, pn) = (buf.get_u64(), buf.get_u64());
        let mut frames = Vec::new();
        while buf.has_remaining() {
            frames.push(match buf.get_u8() {
                FRAME_TYPE_STREAM => {
                    let (stream_id, offset, len) =
                        (buf.get_u64(), buf.get_u64(), buf.get_u16() as usize);
                    Frame::Stream { stream_id, offset, data: buf.split_to(len) }
                },
                FRAME_TYPE_ACK => decode_ack_frame(&mut buf),
                FRAME_TYPE_CONNECTION_CLOSE => {
                    let (error_code, len) = (buf.get_u16(), buf.get_u16() as usize);
                    Frame::ConnectionClose { error_code, reason: buf.split_to(len) }
                },
                FRAME_TYPE_MAX_STREAM_DATA => {
                    Frame::MaxStreamData { stream_id: buf.get_u64(), max_offset: buf.get_u64() }
                },
                FRAME_TYPE_MAX_DATA => Frame::MaxData { max_offset: buf.get_u64() },
                FRAME_TYPE_STOP_SENDING => Frame::StopSending { stream_id: buf.get_u64() },
                FRAME_TYPE_WINDOW_PROBE => Frame::WindowProbe { stream_id: buf.get_u64() },
                FRAME_TYPE_PMTU_PROBE => {
                    let padding = buf.get_u16();
                    buf.advance(padding as usize);
                    Frame::PmtuProbe { padding }
                },
                FRAME_TYPE_FEC_PARITY => {
                    let base_pn = buf.get_u64();
                    let group_k = buf.get_u8();
                    let stream_id = buf.get_u64();
                    let xor_offset = buf.get_u64();
                    let xor_len = buf.get_u16();
                    let plen = buf.get_u16() as usize;
                    Frame::FecParity {
                        base_pn,
                        group_k,
                        stream_id,
                        xor_offset,
                        xor_len,
                        parity_data: buf.split_to(plen),
                    }
                },
                other => return Err(ProtocolError::UnknownFrameType(other)),
            });
        }
        Ok(Packet { header: PacketHeader { cid, pn }, frames })
    }

    /// Validates wire framing bounds without heap allocation and reports if non-empty ACK-only.
    pub(crate) fn validate_scan(mut buf: &[u8]) -> Result<bool, ProtocolError> {
        if buf.len() < PACKET_HEADER_LEN {
            return Err(ProtocolError::TruncatedHeader);
        }
        buf = &buf[PACKET_HEADER_LEN..];
        let mut ack_only = !buf.is_empty();
        let u16_at = |b: &[u8], i: usize| -> Result<usize, ProtocolError> {
            b.get(i..i + 2)
                .map(|s| u16::from_be_bytes([s[0], s[1]]) as usize)
                .ok_or(ProtocolError::TruncatedFrame)
        };
        while let Some((&ty, mut rest)) = buf.split_first() {
            ack_only &= ty == FRAME_TYPE_ACK;
            match ty {
                FRAME_TYPE_STREAM => {
                    let skip = 18 + u16_at(rest, 16)?;
                    buf = rest.get(skip..).ok_or(ProtocolError::TruncatedFrame)?;
                },
                FRAME_TYPE_ACK => {
                    validate_ack_slice(&mut rest)?;
                    buf = rest;
                },
                FRAME_TYPE_CONNECTION_CLOSE => {
                    let skip = 4 + u16_at(rest, 2)?;
                    buf = rest.get(skip..).ok_or(ProtocolError::TruncatedFrame)?;
                },
                FRAME_TYPE_MAX_STREAM_DATA => {
                    buf = rest.get(16..).ok_or(ProtocolError::TruncatedFrame)?;
                },
                FRAME_TYPE_MAX_DATA | FRAME_TYPE_STOP_SENDING | FRAME_TYPE_WINDOW_PROBE => {
                    buf = rest.get(8..).ok_or(ProtocolError::TruncatedFrame)?;
                },
                FRAME_TYPE_PMTU_PROBE => {
                    let skip = 2 + u16_at(rest, 0)?;
                    let pad = rest.get(2..skip).ok_or(ProtocolError::TruncatedFrame)?;
                    if pad.iter().any(|&b| b != 0) {
                        return Err(ProtocolError::TruncatedFrame);
                    }
                    buf = &rest[skip..];
                },
                FRAME_TYPE_FEC_PARITY => {
                    let skip = 29 + u16_at(rest, 27)?;
                    buf = rest.get(skip..).ok_or(ProtocolError::TruncatedFrame)?;
                },
                other => return Err(ProtocolError::UnknownFrameType(other)),
            }
        }
        Ok(ack_only)
    }

    /// Decodes a packet from a byte slice without panicking on malformed input.
    pub fn decode(buf: &[u8]) -> Result<Self, ProtocolError> {
        Self::decode_bytes(Bytes::copy_from_slice(buf))
    }
}

fn validate_ack_slice(rest: &mut &[u8]) -> Result<(), ProtocolError> {
    let (&flags, mut cur) = rest.split_first().ok_or(ProtocolError::TruncatedFrame)?;
    if flags & !(ACK_FLAG_HAS_BITMAP | ACK_FLAG_TRUNCATED) != 0 {
        return Err(ProtocolError::TruncatedFrame);
    }
    let _largest = decode_varint_slice(&mut cur)?;
    let _delay = decode_varint_slice(&mut cur)?;
    let _first_range = decode_varint_slice(&mut cur)?;
    let (&count, mut cur) = cur.split_first().ok_or(ProtocolError::TruncatedFrame)?;
    for _ in 0..count {
        let _gap = decode_varint_slice(&mut cur)?;
        let _len = decode_varint_slice(&mut cur)?;
    }
    if (flags & ACK_FLAG_HAS_BITMAP) != 0 {
        let _bgap = decode_varint_slice(&mut cur)?;
        cur = cur.get(16..).ok_or(ProtocolError::TruncatedFrame)?;
    }
    *rest = cur;
    Ok(())
}

fn decode_ack_frame(buf: &mut Bytes) -> Frame {
    let flags = buf.get_u8();
    let largest_acked = get_varint_bytes(buf);
    let ack_delay_us = get_varint_bytes(buf);
    let first_range = get_varint_bytes(buf);
    let count = buf.get_u8() as usize;
    let mut ranges = Vec::with_capacity(count);
    for _ in 0..count {
        let gap = get_varint_bytes(buf);
        let len = get_varint_bytes(buf);
        ranges.push(AckRange { gap, len });
    }
    let bitmap = if (flags & ACK_FLAG_HAS_BITMAP) != 0 {
        let bgap = get_varint_bytes(buf);
        let bits = buf.get_u128();
        Some((bgap, bits))
    } else {
        None
    };
    Frame::Ack {
        largest_acked,
        ack_delay_us,
        first_range,
        ranges,
        bitmap,
        truncated: (flags & ACK_FLAG_TRUNCATED) != 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Packet {
        pub(crate) fn validate_bytes(buf: &[u8]) -> Result<(), ProtocolError> {
            Self::validate_scan(buf).map(|_| ())
        }
    }

    #[test]
    fn roundtrip_mixed_frames_and_wire_layout() {
        let pkt = Packet {
            header: PacketHeader { cid: 0x0102_0304_0506_0708, pn: 42 },
            frames: vec![
                Frame::ack_from_pns(41, 1500, &[39, 40, 41]),
                Frame::Stream {
                    stream_id: 7,
                    offset: 1024,
                    data: Bytes::from_static(b"hello spate"),
                },
                Frame::Stream { stream_id: 7, offset: 1038, data: Bytes::new() },
            ],
        };

        let mut buf = BytesMut::new();
        pkt.encode(&mut buf).unwrap();

        assert_eq!(buf.len(), pkt.encoded_len());
        assert!(pkt.is_ack_eliciting());
        assert_eq!(&buf[0..8], &0x0102_0304_0506_0708u64.to_be_bytes());
        assert_eq!(&buf[8..16], &42u64.to_be_bytes());
        assert_eq!(buf[16], FRAME_TYPE_ACK);

        let decoded = Packet::decode(&buf).unwrap();
        assert_eq!(decoded, pkt);

        let decoded_zero_copy = Packet::decode_bytes(buf.freeze()).unwrap();
        assert_eq!(decoded_zero_copy, pkt);
    }

    #[test]
    fn ack_hybrid_range_bitmap_and_pmtu_probe_roundtrip() {
        let ack = Frame::Ack {
            largest_acked: 500,
            ack_delay_us: 4321,
            first_range: 10,
            ranges: vec![AckRange { gap: 0, len: 4 }, AckRange { gap: 2, len: 1 }],
            bitmap: Some((1, 0b1010_0101u128)),
            truncated: true,
        };
        assert!(ack.ack_contains(500));
        assert!(ack.ack_contains(490));
        assert!(!ack.ack_contains(489));
        assert!(ack.ack_contains(488));
        assert!(ack.ack_contains(484));
        assert!(!ack.ack_contains(483));
        assert!(ack.ack_contains(480));
        assert!(ack.ack_contains(479));
        // bitmap top = 479 - 1 - 2 = 476; bits 0, 2, 5, 7 set => 476, 474, 471, 469
        assert!(ack.ack_contains(476));
        assert!(!ack.ack_contains(475));
        assert!(ack.ack_contains(474));
        assert!(ack.ack_contains(471));
        assert!(ack.ack_contains(469));

        let pkt = Packet {
            header: PacketHeader { cid: 7, pn: 8 },
            frames: vec![ack, Frame::PmtuProbe { padding: 1200 }],
        };
        assert!(pkt.is_ack_eliciting());
        let mut buf = BytesMut::new();
        pkt.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), pkt.encoded_len());
        assert_eq!(Packet::decode(&buf).unwrap(), pkt);
        assert_eq!(Packet::decode_bytes(buf.freeze()).unwrap(), pkt);
    }

    #[test]
    fn ack_only_and_empty_packets() {
        let ack_pkt = Packet {
            header: PacketHeader { cid: 1, pn: 2 },
            frames: vec![Frame::ack_from_pns(10, 0, &[])],
        };
        assert!(!ack_pkt.is_ack_eliciting());
        let mut buf = BytesMut::new();
        ack_pkt.encode(&mut buf).unwrap();
        assert_eq!(Packet::decode(&buf).unwrap(), ack_pkt);

        let empty_pkt = Packet { header: PacketHeader { cid: 9, pn: 0 }, frames: vec![] };
        assert!(!empty_pkt.is_ack_eliciting());
        buf.clear();
        empty_pkt.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), PACKET_HEADER_LEN);
        assert_eq!(Packet::decode(&buf).unwrap(), empty_pkt);
    }

    #[test]
    fn decode_corrupted_inputs_never_panic() {
        assert_eq!(Packet::decode(&[]), Err(ProtocolError::TruncatedHeader));
        assert_eq!(Packet::validate_bytes(&[]), Err(ProtocolError::TruncatedHeader));
        for len in 1..PACKET_HEADER_LEN {
            let short = vec![0u8; len];
            assert_eq!(Packet::decode(&short), Err(ProtocolError::TruncatedHeader));
            assert_eq!(Packet::validate_bytes(&short), Err(ProtocolError::TruncatedHeader));
        }

        let mut bad_type = vec![0u8; PACKET_HEADER_LEN];
        bad_type.push(0x99);
        assert_eq!(Packet::decode(&bad_type), Err(ProtocolError::UnknownFrameType(0x99)));
        assert_eq!(Packet::validate_bytes(&bad_type), Err(ProtocolError::UnknownFrameType(0x99)));

        let mut trunc_stream_hdr = vec![0u8; PACKET_HEADER_LEN];
        trunc_stream_hdr.push(FRAME_TYPE_STREAM);
        trunc_stream_hdr.extend_from_slice(&[0u8; 17]);
        assert_eq!(Packet::decode(&trunc_stream_hdr), Err(ProtocolError::TruncatedFrame));
        assert_eq!(Packet::validate_bytes(&trunc_stream_hdr), Err(ProtocolError::TruncatedFrame));

        let mut trunc_stream_data = BytesMut::new();
        trunc_stream_data.put_u64(1);
        trunc_stream_data.put_u64(1);
        trunc_stream_data.put_u8(FRAME_TYPE_STREAM);
        trunc_stream_data.put_u64(1);
        trunc_stream_data.put_u64(0);
        trunc_stream_data.put_u16(10);
        trunc_stream_data.put_slice(b"abcd");
        assert_eq!(Packet::decode(&trunc_stream_data), Err(ProtocolError::TruncatedFrame));

        // Truncated ack frame (missing fields)
        let mut trunc_ack_hdr = vec![0u8; PACKET_HEADER_LEN];
        trunc_ack_hdr.push(FRAME_TYPE_ACK);
        trunc_ack_hdr.push(0); // flags only
        assert_eq!(Packet::decode(&trunc_ack_hdr), Err(ProtocolError::TruncatedFrame));

        // Truncated ack ranges (count = 5, no range bytes)
        let mut trunc_ack_ranges = BytesMut::new();
        trunc_ack_ranges.put_u64(1);
        trunc_ack_ranges.put_u64(1);
        trunc_ack_ranges.put_u8(FRAME_TYPE_ACK);
        trunc_ack_ranges.put_u8(0);
        put_varint(100, &mut trunc_ack_ranges);
        put_varint(0, &mut trunc_ack_ranges);
        put_varint(0, &mut trunc_ack_ranges);
        trunc_ack_ranges.put_u8(5);
        assert_eq!(Packet::decode(&trunc_ack_ranges), Err(ProtocolError::TruncatedFrame));

        // Truncated ack bitmap (has_bitmap flag set, missing 16B bitmap)
        let mut trunc_ack_bm = BytesMut::new();
        trunc_ack_bm.put_u64(1);
        trunc_ack_bm.put_u64(1);
        trunc_ack_bm.put_u8(FRAME_TYPE_ACK);
        trunc_ack_bm.put_u8(ACK_FLAG_HAS_BITMAP);
        put_varint(100, &mut trunc_ack_bm);
        put_varint(0, &mut trunc_ack_bm);
        put_varint(0, &mut trunc_ack_bm);
        trunc_ack_bm.put_u8(0);
        put_varint(0, &mut trunc_ack_bm);
        trunc_ack_bm.put_slice(&[0u8; 8]);
        assert_eq!(Packet::decode(&trunc_ack_bm), Err(ProtocolError::TruncatedFrame));

        // Truncated PMTU probe
        let mut trunc_probe = BytesMut::new();
        trunc_probe.put_u64(1);
        trunc_probe.put_u64(1);
        trunc_probe.put_u8(FRAME_TYPE_PMTU_PROBE);
        trunc_probe.put_u16(100);
        trunc_probe.put_slice(&[0u8; 10]);
        assert_eq!(Packet::decode(&trunc_probe), Err(ProtocolError::TruncatedFrame));

        let mut trunc_fec = BytesMut::new();
        trunc_fec.put_u64(1);
        trunc_fec.put_u64(1);
        trunc_fec.put_u8(FRAME_TYPE_FEC_PARITY);
        trunc_fec.put_slice(&[0u8; 20]);
        assert_eq!(Packet::decode(&trunc_fec), Err(ProtocolError::TruncatedFrame));
    }

    #[test]
    fn fec_parity_roundtrip_and_non_ack_eliciting() {
        let frame = Frame::FecParity {
            base_pn: 91,
            group_k: 8,
            stream_id: 1,
            xor_offset: 12345,
            xor_len: 3,
            parity_data: Bytes::from_static(b"xyz"),
        };
        assert!(!frame.is_ack_eliciting());
        assert!(!frame.is_reliable_control());
        let pkt = Packet { header: PacketHeader { cid: 42, pn: 99 }, frames: vec![frame] };
        let mut buf = BytesMut::new();
        pkt.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), pkt.encoded_len());
        let decoded = Packet::decode_bytes(buf.freeze()).unwrap();
        assert_eq!(decoded, pkt);
    }

    #[test]
    fn encode_rejects_oversized_frames_and_formats_errors() {
        let too_big_stream = Packet {
            header: PacketHeader { cid: 1, pn: 1 },
            frames: vec![Frame::Stream {
                stream_id: 1,
                offset: 0,
                data: Bytes::from(vec![0u8; u16::MAX as usize + 1]),
            }],
        };
        let mut buf = BytesMut::new();
        assert_eq!(
            too_big_stream.encode(&mut buf),
            Err(ProtocolError::PayloadTooLarge(u16::MAX as usize + 1))
        );

        let too_many_acks = Packet {
            header: PacketHeader { cid: 1, pn: 1 },
            frames: vec![Frame::Ack {
                largest_acked: 1000,
                ack_delay_us: 0,
                first_range: 0,
                ranges: vec![AckRange { gap: 0, len: 0 }; u8::MAX as usize + 1],
                bitmap: None,
                truncated: false,
            }],
        };
        assert_eq!(
            too_many_acks.encode(&mut buf),
            Err(ProtocolError::TooManyAckedPns(u8::MAX as usize + 1))
        );

        let errors = [
            ProtocolError::TruncatedHeader,
            ProtocolError::TruncatedFrame,
            ProtocolError::UnknownFrameType(0xfe),
            ProtocolError::PayloadTooLarge(70_000),
            ProtocolError::TooManyAckedPns(300),
        ];
        for err in errors {
            assert!(!err.to_string().is_empty());
        }
    }

    #[test]
    fn connection_close_roundtrip_and_bounds() {
        let pkt = Packet {
            header: PacketHeader { cid: 77, pn: 99 },
            frames: vec![Frame::ConnectionClose {
                error_code: 0x0102,
                reason: Bytes::from_static(b"graceful shutdown"),
            }],
        };
        assert!(!pkt.is_ack_eliciting());
        let mut buf = BytesMut::new();
        pkt.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), pkt.encoded_len());
        assert_eq!(Packet::decode(&buf).unwrap(), pkt);

        let mut trunc_hdr = vec![0u8; PACKET_HEADER_LEN];
        trunc_hdr.push(FRAME_TYPE_CONNECTION_CLOSE);
        trunc_hdr.extend_from_slice(&[0u8; 3]);
        assert_eq!(Packet::decode(&trunc_hdr), Err(ProtocolError::TruncatedFrame));

        let mut trunc_reason = BytesMut::new();
        trunc_reason.put_u64(1);
        trunc_reason.put_u64(1);
        trunc_reason.put_u8(FRAME_TYPE_CONNECTION_CLOSE);
        trunc_reason.put_u16(0);
        trunc_reason.put_u16(10);
        trunc_reason.put_slice(b"abc");
        assert_eq!(Packet::decode(&trunc_reason), Err(ProtocolError::TruncatedFrame));

        let too_long = Packet {
            header: PacketHeader { cid: 1, pn: 1 },
            frames: vec![Frame::ConnectionClose {
                error_code: 1,
                reason: Bytes::from(vec![b'x'; u16::MAX as usize + 1]),
            }],
        };
        buf.clear();
        assert_eq!(
            too_long.encode(&mut buf),
            Err(ProtocolError::PayloadTooLarge(u16::MAX as usize + 1))
        );

        assert_eq!(MAX_CLOSE_REASON_LEN, 9195);
        let max_close_pkt = Packet {
            header: PacketHeader { cid: 1, pn: 1 },
            frames: vec![Frame::ConnectionClose {
                error_code: 1,
                reason: Bytes::from(vec![b'x'; MAX_CLOSE_REASON_LEN]),
            }],
        };
        buf.clear();
        max_close_pkt.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), MAX_DATAGRAM_SIZE);
    }

    #[test]
    fn frame_lengths_multi_frame_roundtrip_and_error_trait() {
        let frames = vec![
            Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"abc") },
            Frame::ack_from_pns(9, 250, &[7, 8, 9]),
            Frame::ConnectionClose { error_code: 3, reason: Bytes::from_static(b"bye") },
        ];
        for frame in &frames {
            assert!(frame.encoded_len() >= 3);
        }
        let pkt = Packet { header: PacketHeader { cid: 5, pn: 6 }, frames };
        let mut buf = BytesMut::new();
        pkt.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), pkt.encoded_len());
        assert_eq!(Packet::decode_bytes(buf.freeze()).unwrap(), pkt);

        let mut close_buf = BytesMut::new();
        Packet {
            header: PacketHeader { cid: 1, pn: 2 },
            frames: vec![Frame::ConnectionClose { error_code: 7, reason: Bytes::new() }],
        }
        .encode(&mut close_buf)
        .unwrap();
        let decoded = Packet::decode(&close_buf).unwrap();
        assert_eq!(
            decoded.frames,
            vec![Frame::ConnectionClose { error_code: 7, reason: Bytes::new() }]
        );

        let err: &dyn std::error::Error = &ProtocolError::TruncatedHeader;
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn flow_control_control_frames_roundtrip_and_ack_semantics() {
        let frames = vec![
            Frame::MaxStreamData { stream_id: 9, max_offset: 4 * 1024 * 1024 },
            Frame::MaxData { max_offset: 16 * 1024 * 1024 },
            Frame::StopSending { stream_id: 3 },
            Frame::WindowProbe { stream_id: 5 },
        ];
        assert_eq!(frames[0].encoded_len(), 17);
        assert_eq!(frames[1].encoded_len(), 9);
        assert_eq!(frames[2].encoded_len(), 9);
        assert_eq!(frames[3].encoded_len(), 9);
        assert!(frames[0].is_reliable_control());
        assert!(frames[1].is_reliable_control());
        assert!(frames[2].is_reliable_control());
        assert!(!frames[3].is_reliable_control());
        assert!(frames[0].is_ack_eliciting());
        assert!(frames[1].is_ack_eliciting());
        assert!(frames[2].is_ack_eliciting());
        assert!(!frames[3].is_ack_eliciting());

        let pkt = Packet { header: PacketHeader { cid: 11, pn: 22 }, frames: frames.clone() };
        let mut buf = BytesMut::new();
        pkt.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), pkt.encoded_len());
        assert!(pkt.is_ack_eliciting());
        assert_eq!(Packet::decode(&buf).unwrap(), pkt);
        assert_eq!(Packet::decode_bytes(buf.freeze()).unwrap(), pkt);
    }
}
