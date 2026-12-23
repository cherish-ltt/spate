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

/// Maximum UDP datagram payload size safe for macOS loopback (`net.inet.udp.maxdgram = 9216`).
pub const MAX_DATAGRAM_SIZE: usize = 9216;

/// Maximum byte length of a [`Frame::ConnectionClose`] `reason` payload that fits in a single
/// [`MAX_DATAGRAM_SIZE`] UDP datagram (`9216 - 16 - 5 = 9195` bytes).
pub const MAX_CLOSE_REASON_LEN: usize = MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN - 5;

/// Errors produced during binary packet encoding or decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    /// Datagram was shorter than the 16-byte packet header.
    TruncatedHeader,
    /// A frame header or payload was truncated before its declared length.
    TruncatedFrame,
    /// Encountered an unrecognized frame type tag.
    UnknownFrameType(u8),
    /// A `Frame::Stream` payload exceeded `u16::MAX` bytes.
    PayloadTooLarge(usize),
    /// A `Frame::Ack` contained more than `u16::MAX` acknowledged packet numbers.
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
                write!(f, "too many acked packet numbers: {n} (max {})", u16::MAX)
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

/// Protocol frames carried inside a [`Packet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Stream payload frame (`0x01`). An empty `data` slice encodes FIN at `offset`.
    Stream { stream_id: u64, offset: u64, data: Bytes },
    /// Packet acknowledgment frame (`0x02`).
    Ack { largest_acked: u64, acked_pns: Vec<u64> },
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
}

/// A complete spate UDP packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    pub header: PacketHeader,
    pub frames: Vec<Frame>,
}

impl Frame {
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
            Frame::Ack { acked_pns, .. } => 11 + acked_pns.len() * 8,
            Frame::ConnectionClose { reason, .. } => 5 + reason.len(),
            Frame::MaxStreamData { .. } => 17,
            Frame::MaxData { .. } => 9,
            Frame::StopSending { .. } => 9,
            Frame::WindowProbe { .. } => 9,
        }
    }

    /// Returns `true` for reliable control frames that require acknowledgment.
    pub fn is_reliable_control(&self) -> bool {
        matches!(
            self,
            Frame::MaxStreamData { .. } | Frame::MaxData { .. } | Frame::StopSending { .. }
        )
    }

    /// Returns `true` if this frame is ack-eliciting (`Stream` or reliable control frame).
    pub fn is_ack_eliciting(&self) -> bool {
        matches!(self, Frame::Stream { .. }) || self.is_reliable_control()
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
                Frame::Ack { largest_acked, acked_pns } => {
                    let Ok(count) = u16::try_from(acked_pns.len()) else {
                        buf.truncate(start);
                        return Err(ProtocolError::TooManyAckedPns(acked_pns.len()));
                    };
                    buf.put_u8(FRAME_TYPE_ACK);
                    buf.put_u64(*largest_acked);
                    buf.put_u16(count);
                    acked_pns.iter().for_each(|&pn| buf.put_u64(pn));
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
                FRAME_TYPE_ACK => {
                    let (largest_acked, count) = (buf.get_u64(), buf.get_u16() as usize);
                    Frame::Ack {
                        largest_acked,
                        acked_pns: (0..count).map(|_| buf.get_u64()).collect(),
                    }
                },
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
        while let Some((&ty, rest)) = buf.split_first() {
            ack_only &= ty == FRAME_TYPE_ACK;
            let skip = match ty {
                FRAME_TYPE_STREAM => 18 + u16_at(rest, 16)?,
                FRAME_TYPE_ACK => 10 + u16_at(rest, 8)? * 8,
                FRAME_TYPE_CONNECTION_CLOSE => 4 + u16_at(rest, 2)?,
                FRAME_TYPE_MAX_STREAM_DATA => 16,
                FRAME_TYPE_MAX_DATA | FRAME_TYPE_STOP_SENDING | FRAME_TYPE_WINDOW_PROBE => 8,
                other => return Err(ProtocolError::UnknownFrameType(other)),
            };
            buf = rest.get(skip..).ok_or(ProtocolError::TruncatedFrame)?;
        }
        Ok(ack_only)
    }

    /// Decodes a packet from a byte slice without panicking on malformed input.
    pub fn decode(buf: &[u8]) -> Result<Self, ProtocolError> {
        Self::decode_bytes(Bytes::copy_from_slice(buf))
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
                Frame::Ack { largest_acked: 41, acked_pns: vec![39, 40, 41] },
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
    fn ack_only_and_empty_packets() {
        let ack_pkt = Packet {
            header: PacketHeader { cid: 1, pn: 2 },
            frames: vec![Frame::Ack { largest_acked: 10, acked_pns: vec![] }],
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
        // Empty and short headers
        assert_eq!(Packet::decode(&[]), Err(ProtocolError::TruncatedHeader));
        assert_eq!(Packet::validate_bytes(&[]), Err(ProtocolError::TruncatedHeader));
        for len in 1..PACKET_HEADER_LEN {
            let short = vec![0u8; len];
            assert_eq!(Packet::decode(&short), Err(ProtocolError::TruncatedHeader));
            assert_eq!(Packet::validate_bytes(&short), Err(ProtocolError::TruncatedHeader));
        }

        // Unknown frame type
        let mut bad_type = vec![0u8; PACKET_HEADER_LEN];
        bad_type.push(0x99);
        assert_eq!(Packet::decode(&bad_type), Err(ProtocolError::UnknownFrameType(0x99)));
        assert_eq!(Packet::validate_bytes(&bad_type), Err(ProtocolError::UnknownFrameType(0x99)));

        // Truncated stream frame header (< 18 bytes after type)
        let mut trunc_stream_hdr = vec![0u8; PACKET_HEADER_LEN];
        trunc_stream_hdr.push(FRAME_TYPE_STREAM);
        trunc_stream_hdr.extend_from_slice(&[0u8; 17]);
        assert_eq!(Packet::decode(&trunc_stream_hdr), Err(ProtocolError::TruncatedFrame));
        assert_eq!(Packet::validate_bytes(&trunc_stream_hdr), Err(ProtocolError::TruncatedFrame));

        // Truncated stream payload (declares 10 bytes, only 4 provided)
        let mut trunc_stream_data = BytesMut::new();
        trunc_stream_data.put_u64(1);
        trunc_stream_data.put_u64(1);
        trunc_stream_data.put_u8(FRAME_TYPE_STREAM);
        trunc_stream_data.put_u64(1);
        trunc_stream_data.put_u64(0);
        trunc_stream_data.put_u16(10);
        trunc_stream_data.put_slice(b"abcd");
        assert_eq!(Packet::decode(&trunc_stream_data), Err(ProtocolError::TruncatedFrame));

        // Truncated ack frame header (< 10 bytes after type)
        let mut trunc_ack_hdr = vec![0u8; PACKET_HEADER_LEN];
        trunc_ack_hdr.push(FRAME_TYPE_ACK);
        trunc_ack_hdr.extend_from_slice(&[0u8; 9]);
        assert_eq!(Packet::decode(&trunc_ack_hdr), Err(ProtocolError::TruncatedFrame));

        // Truncated ack PNs (count = u16::MAX, no PNs following)
        let mut trunc_ack_pns = BytesMut::new();
        trunc_ack_pns.put_u64(1);
        trunc_ack_pns.put_u64(1);
        trunc_ack_pns.put_u8(FRAME_TYPE_ACK);
        trunc_ack_pns.put_u64(100);
        trunc_ack_pns.put_u16(u16::MAX);
        assert_eq!(Packet::decode(&trunc_ack_pns), Err(ProtocolError::TruncatedFrame));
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
                largest_acked: 100,
                acked_pns: vec![1; u16::MAX as usize + 1],
            }],
        };
        assert_eq!(
            too_many_acks.encode(&mut buf),
            Err(ProtocolError::TooManyAckedPns(u16::MAX as usize + 1))
        );

        // Exercise Display implementations
        let errors = [
            ProtocolError::TruncatedHeader,
            ProtocolError::TruncatedFrame,
            ProtocolError::UnknownFrameType(0xfe),
            ProtocolError::PayloadTooLarge(70_000),
            ProtocolError::TooManyAckedPns(70_000),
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

        // Truncated header (< 4 bytes after type)
        let mut trunc_hdr = vec![0u8; PACKET_HEADER_LEN];
        trunc_hdr.push(FRAME_TYPE_CONNECTION_CLOSE);
        trunc_hdr.extend_from_slice(&[0u8; 3]);
        assert_eq!(Packet::decode(&trunc_hdr), Err(ProtocolError::TruncatedFrame));

        // Truncated reason payload
        let mut trunc_reason = BytesMut::new();
        trunc_reason.put_u64(1);
        trunc_reason.put_u64(1);
        trunc_reason.put_u8(FRAME_TYPE_CONNECTION_CLOSE);
        trunc_reason.put_u16(0);
        trunc_reason.put_u16(10);
        trunc_reason.put_slice(b"abc");
        assert_eq!(Packet::decode(&trunc_reason), Err(ProtocolError::TruncatedFrame));

        // Oversized reason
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
            Frame::Ack { largest_acked: 9, acked_pns: vec![7, 8, 9] },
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

        let probe_only = Packet {
            header: PacketHeader { cid: 11, pn: 23 },
            frames: vec![Frame::WindowProbe { stream_id: 5 }],
        };
        assert!(!probe_only.is_ack_eliciting());
        let mut probe_buf = BytesMut::new();
        probe_only.encode(&mut probe_buf).unwrap();
        assert_eq!(Packet::decode(&probe_buf).unwrap(), probe_only);

        for frame in &frames {
            let single =
                Packet { header: PacketHeader { cid: 1, pn: 1 }, frames: vec![frame.clone()] };
            let mut encoded = BytesMut::new();
            single.encode(&mut encoded).unwrap();
            for cut in PACKET_HEADER_LEN + 1..encoded.len() {
                assert_eq!(
                    Packet::decode(&encoded[..cut]),
                    Err(ProtocolError::TruncatedFrame),
                    "frame {frame:?} cut={cut}"
                );
            }
        }
    }
}
