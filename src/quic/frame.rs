//! RFC 9000 §19 standard QUIC v1 frame encoder and zero-copy decoder.

use bytes::Bytes;

use super::varint;
use crate::protocol::AckRange;

pub(crate) const FRAME_PADDING: u64 = 0x00;
pub(crate) const FRAME_PING: u64 = 0x01;
pub(crate) const FRAME_ACK: u64 = 0x02;
pub(crate) const FRAME_ACK_ECN: u64 = 0x03;
pub(crate) const FRAME_RESET_STREAM: u64 = 0x04;
pub(crate) const FRAME_STOP_SENDING: u64 = 0x05;
pub(crate) const FRAME_CRYPTO: u64 = 0x06;
pub(crate) const FRAME_NEW_TOKEN: u64 = 0x07;
pub(crate) const FRAME_STREAM_MIN: u64 = 0x08;
pub(crate) const FRAME_STREAM_MAX: u64 = 0x0f;
pub(crate) const FRAME_MAX_DATA: u64 = 0x10;
pub(crate) const FRAME_MAX_STREAM_DATA: u64 = 0x11;
pub(crate) const FRAME_MAX_STREAMS_BIDI: u64 = 0x12;
pub(crate) const FRAME_MAX_STREAMS_UNI: u64 = 0x13;
pub(crate) const FRAME_DATA_BLOCKED: u64 = 0x14;
pub(crate) const FRAME_STREAM_DATA_BLOCKED: u64 = 0x15;
pub(crate) const FRAME_STREAMS_BLOCKED_BIDI: u64 = 0x16;
pub(crate) const FRAME_STREAMS_BLOCKED_UNI: u64 = 0x17;
pub(crate) const FRAME_NEW_CONNECTION_ID: u64 = 0x18;
pub(crate) const FRAME_RETIRE_CONNECTION_ID: u64 = 0x19;
pub(crate) const FRAME_PATH_CHALLENGE: u64 = 0x1a;
pub(crate) const FRAME_PATH_RESPONSE: u64 = 0x1b;
pub(crate) const FRAME_CONNECTION_CLOSE_TRANSPORT: u64 = 0x1c;
pub(crate) const FRAME_CONNECTION_CLOSE_APP: u64 = 0x1d;
pub(crate) const FRAME_HANDSHAKE_DONE: u64 = 0x1e;

pub(crate) const STREAM_FLAG_FIN: u8 = 0x01;
pub(crate) const STREAM_FLAG_LEN: u8 = 0x02;
pub(crate) const STREAM_FLAG_OFF: u8 = 0x04;

/// Decoded standard QUIC v1 frame borrowing from the decrypted packet slice.
#[allow(dead_code)]
#[derive(Debug)]
pub(crate) enum DecodedFrame<'a> {
    Padding,
    Ping,
    Ack { largest_acked: u64, ack_delay_encoded: u64, first_range: u64, ranges: Vec<AckRange> },
    ResetStream { stream_id: u64, app_error_code: u64, final_size: u64 },
    StopSending { stream_id: u64, app_error_code: u64 },
    Crypto { offset: u64, data: &'a [u8] },
    NewToken,
    Stream { stream_id: u64, offset: u64, fin: bool, data_offset_in_buf: usize, data_len: usize },
    MaxData(u64),
    MaxStreamData { stream_id: u64, max_data: u64 },
    MaxStreams { bidi: bool, max_streams: u64 },
    DataBlocked(u64),
    StreamDataBlocked { stream_id: u64, limit: u64 },
    StreamsBlocked { bidi: bool, limit: u64 },
    NewConnectionId { seq: u64, retire_prior_to: u64, cid: &'a [u8], reset_token: [u8; 16] },
    RetireConnectionId(u64),
    PathChallenge([u8; 8]),
    PathResponse([u8; 8]),
    ConnectionClose { is_app: bool, error_code: u64, reason: &'a [u8] },
    HandshakeDone,
}

impl DecodedFrame<'_> {
    #[inline]
    pub(crate) fn is_ack_eliciting(&self) -> bool {
        !matches!(self, Self::Padding | Self::Ack { .. } | Self::ConnectionClose { .. })
    }
}

/// Decodes one standard QUIC v1 frame from `cursor` (which is a sub-slice of `full_buf`),
/// advancing `cursor`. Returns `Ok(None)` if `cursor` is empty.
pub(crate) fn decode_next_frame<'a>(
    full_buf: &'a [u8],
    cursor: &mut &'a [u8],
) -> Result<Option<DecodedFrame<'a>>, ()> {
    if cursor.is_empty() {
        return Ok(None);
    }
    let frame_type = varint::decode_slice(cursor).ok_or(())?;
    let frame = match frame_type {
        FRAME_PADDING => {
            // Skip contiguous PADDING bytes in one pass.
            let non_zero = cursor.iter().position(|&b| b != 0).unwrap_or(cursor.len());
            *cursor = &cursor[non_zero..];
            DecodedFrame::Padding
        },
        FRAME_PING => DecodedFrame::Ping,
        FRAME_ACK | FRAME_ACK_ECN => {
            let largest_acked = varint::decode_slice(cursor).ok_or(())?;
            let ack_delay_encoded = varint::decode_slice(cursor).ok_or(())?;
            let range_count = varint::decode_slice(cursor).ok_or(())? as usize;
            let first_range = varint::decode_slice(cursor).ok_or(())?;
            if range_count > 1024 {
                return Err(());
            }
            let mut ranges = Vec::with_capacity(range_count.min(64));
            for _ in 0..range_count {
                let gap = varint::decode_slice(cursor).ok_or(())?;
                let len = varint::decode_slice(cursor).ok_or(())?;
                ranges.push(AckRange { gap, len });
            }
            if frame_type == FRAME_ACK_ECN {
                let _ect0 = varint::decode_slice(cursor).ok_or(())?;
                let _ect1 = varint::decode_slice(cursor).ok_or(())?;
                let _ce = varint::decode_slice(cursor).ok_or(())?;
            }
            DecodedFrame::Ack { largest_acked, ack_delay_encoded, first_range, ranges }
        },
        FRAME_RESET_STREAM => {
            let stream_id = varint::decode_slice(cursor).ok_or(())?;
            let app_error_code = varint::decode_slice(cursor).ok_or(())?;
            let final_size = varint::decode_slice(cursor).ok_or(())?;
            DecodedFrame::ResetStream { stream_id, app_error_code, final_size }
        },
        FRAME_STOP_SENDING => {
            let stream_id = varint::decode_slice(cursor).ok_or(())?;
            let app_error_code = varint::decode_slice(cursor).ok_or(())?;
            DecodedFrame::StopSending { stream_id, app_error_code }
        },
        FRAME_CRYPTO => {
            let offset = varint::decode_slice(cursor).ok_or(())?;
            let len = varint::decode_slice(cursor).ok_or(())? as usize;
            if cursor.len() < len {
                return Err(());
            }
            let (data, rest) = cursor.split_at(len);
            *cursor = rest;
            DecodedFrame::Crypto { offset, data }
        },
        FRAME_NEW_TOKEN => {
            let len = varint::decode_slice(cursor).ok_or(())? as usize;
            if cursor.len() < len {
                return Err(());
            }
            *cursor = &cursor[len..];
            DecodedFrame::NewToken
        },
        FRAME_STREAM_MIN..=FRAME_STREAM_MAX => {
            let flags = frame_type as u8;
            let stream_id = varint::decode_slice(cursor).ok_or(())?;
            let offset = if flags & STREAM_FLAG_OFF != 0 {
                varint::decode_slice(cursor).ok_or(())?
            } else {
                0
            };
            let len = if flags & STREAM_FLAG_LEN != 0 {
                varint::decode_slice(cursor).ok_or(())? as usize
            } else {
                cursor.len()
            };
            if cursor.len() < len {
                return Err(());
            }
            let data_offset_in_buf =
                (cursor.as_ptr() as usize).saturating_sub(full_buf.as_ptr() as usize);
            *cursor = &cursor[len..];
            DecodedFrame::Stream {
                stream_id,
                offset,
                fin: flags & STREAM_FLAG_FIN != 0,
                data_offset_in_buf,
                data_len: len,
            }
        },
        FRAME_MAX_DATA => DecodedFrame::MaxData(varint::decode_slice(cursor).ok_or(())?),
        FRAME_MAX_STREAM_DATA => {
            let stream_id = varint::decode_slice(cursor).ok_or(())?;
            let max_data = varint::decode_slice(cursor).ok_or(())?;
            DecodedFrame::MaxStreamData { stream_id, max_data }
        },
        FRAME_MAX_STREAMS_BIDI | FRAME_MAX_STREAMS_UNI => {
            let max_streams = varint::decode_slice(cursor).ok_or(())?;
            DecodedFrame::MaxStreams { bidi: frame_type == FRAME_MAX_STREAMS_BIDI, max_streams }
        },
        FRAME_DATA_BLOCKED => DecodedFrame::DataBlocked(varint::decode_slice(cursor).ok_or(())?),
        FRAME_STREAM_DATA_BLOCKED => {
            let stream_id = varint::decode_slice(cursor).ok_or(())?;
            let limit = varint::decode_slice(cursor).ok_or(())?;
            DecodedFrame::StreamDataBlocked { stream_id, limit }
        },
        FRAME_STREAMS_BLOCKED_BIDI | FRAME_STREAMS_BLOCKED_UNI => {
            let limit = varint::decode_slice(cursor).ok_or(())?;
            DecodedFrame::StreamsBlocked { bidi: frame_type == FRAME_STREAMS_BLOCKED_BIDI, limit }
        },
        FRAME_NEW_CONNECTION_ID => {
            let seq = varint::decode_slice(cursor).ok_or(())?;
            let retire_prior_to = varint::decode_slice(cursor).ok_or(())?;
            let cid_len = *cursor.first().ok_or(())? as usize;
            *cursor = &cursor[1..];
            if cursor.len() < cid_len + 16 {
                return Err(());
            }
            let (cid, rest) = cursor.split_at(cid_len);
            let mut reset_token = [0u8; 16];
            reset_token.copy_from_slice(&rest[..16]);
            *cursor = &rest[16..];
            DecodedFrame::NewConnectionId { seq, retire_prior_to, cid, reset_token }
        },
        FRAME_RETIRE_CONNECTION_ID => {
            DecodedFrame::RetireConnectionId(varint::decode_slice(cursor).ok_or(())?)
        },
        FRAME_PATH_CHALLENGE => {
            if cursor.len() < 8 {
                return Err(());
            }
            let mut data = [0u8; 8];
            data.copy_from_slice(&cursor[..8]);
            *cursor = &cursor[8..];
            DecodedFrame::PathChallenge(data)
        },
        FRAME_PATH_RESPONSE => {
            if cursor.len() < 8 {
                return Err(());
            }
            let mut data = [0u8; 8];
            data.copy_from_slice(&cursor[..8]);
            *cursor = &cursor[8..];
            DecodedFrame::PathResponse(data)
        },
        FRAME_CONNECTION_CLOSE_TRANSPORT => {
            let error_code = varint::decode_slice(cursor).ok_or(())?;
            let _frame_type = varint::decode_slice(cursor).ok_or(())?;
            let reason_len = varint::decode_slice(cursor).ok_or(())? as usize;
            if cursor.len() < reason_len {
                return Err(());
            }
            let (reason, rest) = cursor.split_at(reason_len);
            *cursor = rest;
            DecodedFrame::ConnectionClose { is_app: false, error_code, reason }
        },
        FRAME_CONNECTION_CLOSE_APP => {
            let error_code = varint::decode_slice(cursor).ok_or(())?;
            let reason_len = varint::decode_slice(cursor).ok_or(())? as usize;
            if cursor.len() < reason_len {
                return Err(());
            }
            let (reason, rest) = cursor.split_at(reason_len);
            *cursor = rest;
            DecodedFrame::ConnectionClose { is_app: true, error_code, reason }
        },
        FRAME_HANDSHAKE_DONE => DecodedFrame::HandshakeDone,
        _ => return Err(()),
    };
    Ok(Some(frame))
}

/// Appends a standard QUIC `CRYPTO` frame (0x06) to `out`.
#[inline]
pub(crate) fn encode_crypto(out: &mut Vec<u8>, offset: u64, data: &[u8]) {
    out.push(FRAME_CRYPTO as u8);
    varint::encode_vec(offset, out);
    varint::encode_vec(data.len() as u64, out);
    out.extend_from_slice(data);
}

/// Appends a standard QUIC `STREAM` frame (`0x08..=0x0f`) to `out`.
/// When `include_len` is `false` (single/trailing frame in packet), omits the LEN field to save
/// 1–2 bytes on the 1-RTT hot path.
#[allow(clippy::too_many_arguments)]
#[inline]
pub(crate) fn encode_stream(
    out: &mut Vec<u8>,
    stream_id: u64,
    offset: u64,
    data: &[u8],
    fin: bool,
    include_len: bool,
) {
    let mut ty = FRAME_STREAM_MIN as u8;
    if offset > 0 {
        ty |= STREAM_FLAG_OFF;
    }
    if include_len {
        ty |= STREAM_FLAG_LEN;
    }
    if fin {
        ty |= STREAM_FLAG_FIN;
    }
    out.push(ty);
    varint::encode_vec(stream_id, out);
    if offset > 0 {
        varint::encode_vec(offset, out);
    }
    if include_len {
        varint::encode_vec(data.len() as u64, out);
    }
    out.extend_from_slice(data);
}

/// Appends a standard QUIC `ACK` frame (`0x02`) to `out`.
#[inline]
pub(crate) fn encode_ack(
    out: &mut Vec<u8>,
    largest_acked: u64,
    ack_delay_encoded: u64,
    first_range: u64,
    ranges: &[AckRange],
) {
    out.push(FRAME_ACK as u8);
    varint::encode_vec(largest_acked, out);
    varint::encode_vec(ack_delay_encoded, out);
    varint::encode_vec(ranges.len() as u64, out);
    varint::encode_vec(first_range, out);
    for r in ranges {
        varint::encode_vec(r.gap, out);
        varint::encode_vec(r.len, out);
    }
}

#[inline]
pub(crate) fn encode_max_data(out: &mut Vec<u8>, max_data: u64) {
    out.push(FRAME_MAX_DATA as u8);
    varint::encode_vec(max_data, out);
}

#[inline]
pub(crate) fn encode_max_stream_data(out: &mut Vec<u8>, stream_id: u64, max_data: u64) {
    out.push(FRAME_MAX_STREAM_DATA as u8);
    varint::encode_vec(stream_id, out);
    varint::encode_vec(max_data, out);
}

#[inline]
pub(crate) fn encode_max_streams(out: &mut Vec<u8>, bidi: bool, max_streams: u64) {
    out.push(if bidi { FRAME_MAX_STREAMS_BIDI as u8 } else { FRAME_MAX_STREAMS_UNI as u8 });
    varint::encode_vec(max_streams, out);
}

#[inline]
pub(crate) fn encode_stop_sending(out: &mut Vec<u8>, stream_id: u64, error_code: u64) {
    out.push(FRAME_STOP_SENDING as u8);
    varint::encode_vec(stream_id, out);
    varint::encode_vec(error_code, out);
}

#[allow(dead_code)]
#[inline]
pub(crate) fn encode_reset_stream(
    out: &mut Vec<u8>,
    stream_id: u64,
    error_code: u64,
    final_size: u64,
) {
    out.push(FRAME_RESET_STREAM as u8);
    varint::encode_vec(stream_id, out);
    varint::encode_vec(error_code, out);
    varint::encode_vec(final_size, out);
}

#[allow(dead_code)]
#[inline]
pub(crate) fn encode_data_blocked(out: &mut Vec<u8>, limit: u64) {
    out.push(FRAME_DATA_BLOCKED as u8);
    varint::encode_vec(limit, out);
}

#[inline]
pub(crate) fn encode_stream_data_blocked(out: &mut Vec<u8>, stream_id: u64, limit: u64) {
    out.push(FRAME_STREAM_DATA_BLOCKED as u8);
    varint::encode_vec(stream_id, out);
    varint::encode_vec(limit, out);
}

#[inline]
pub(crate) fn encode_ping(out: &mut Vec<u8>) {
    out.push(FRAME_PING as u8);
}

#[inline]
pub(crate) fn encode_path_challenge(out: &mut Vec<u8>, token: [u8; 8]) {
    out.push(FRAME_PATH_CHALLENGE as u8);
    out.extend_from_slice(&token);
}

#[inline]
pub(crate) fn encode_path_response(out: &mut Vec<u8>, token: [u8; 8]) {
    out.push(FRAME_PATH_RESPONSE as u8);
    out.extend_from_slice(&token);
}

#[inline]
pub(crate) fn encode_handshake_done(out: &mut Vec<u8>) {
    out.push(FRAME_HANDSHAKE_DONE as u8);
}

#[inline]
pub(crate) fn encode_connection_close_app(out: &mut Vec<u8>, error_code: u64, reason: &[u8]) {
    out.push(FRAME_CONNECTION_CLOSE_APP as u8);
    varint::encode_vec(error_code, out);
    varint::encode_vec(reason.len() as u64, out);
    out.extend_from_slice(reason);
}

#[inline]
pub(crate) fn encode_connection_close_transport(
    out: &mut Vec<u8>,
    error_code: u64,
    frame_type: u64,
    reason: &[u8],
) {
    out.push(FRAME_CONNECTION_CLOSE_TRANSPORT as u8);
    varint::encode_vec(error_code, out);
    varint::encode_vec(frame_type, out);
    varint::encode_vec(reason.len() as u64, out);
    out.extend_from_slice(reason);
}

/// Returns the exact encoded header length (in bytes) of a QUIC `STREAM` frame (`0x08..=0x0f`).
#[allow(dead_code)]
#[inline]
pub(crate) const fn stream_frame_header_len(
    stream_id: u64,
    offset: u64,
    data_len: usize,
    include_len: bool,
) -> usize {
    let mut len = 1 + varint::encoded_len(stream_id);
    if offset > 0 {
        len += varint::encoded_len(offset);
    }
    if include_len {
        len += varint::encoded_len(data_len as u64);
    }
    len
}

/// Returns the maximum `STREAM` payload byte length that fits inside `frame_budget` bytes of
/// 1-RTT plaintext, accounting for exact VarInt lengths of `stream_id`, `offset` (including
/// 8-byte VarInt offsets `>= 1 GiB`), and optional `len`.
#[allow(dead_code)]
#[inline]
pub(crate) const fn max_stream_data_in_budget(
    frame_budget: usize,
    stream_id: u64,
    offset: u64,
    include_len: bool,
) -> usize {
    let mut base = 1 + varint::encoded_len(stream_id);
    if offset > 0 {
        base += varint::encoded_len(offset);
    }
    if frame_budget <= base {
        return 0;
    }
    let rem = frame_budget - base;
    if !include_len {
        return rem;
    }
    // Account for the VarInt length field itself growing across 1B/2B/4B/8B boundaries.
    if rem <= 1 {
        0
    } else if rem - 1 < (1 << 6) {
        rem - 1
    } else if rem < (1 << 6) + 2 {
        (1 << 6) - 1
    } else if rem - 2 < (1 << 14) {
        rem - 2
    } else if rem < (1 << 14) + 4 {
        (1 << 14) - 1
    } else if rem - 4 < (1 << 30) {
        rem - 4
    } else if rem < (1 << 30) + 8 {
        (1 << 30) - 1
    } else {
        rem - 8
    }
}

/// Slices a `Bytes` buffer cleanly for a decoded `STREAM` frame without copying.
#[inline]
pub(crate) fn slice_stream_bytes(pkt_bytes: &Bytes, offset_in_buf: usize, len: usize) -> Bytes {
    pkt_bytes.slice(offset_in_buf..offset_in_buf + len)
}
