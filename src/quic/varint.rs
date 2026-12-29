//! RFC 9000 §16 QUIC variable-length integer (VarInt) codec.

use bytes::{BufMut, BytesMut};

/// Maximum value representable by a QUIC variable-length integer (`2^62 - 1`).
pub(crate) const MAX_VARINT: u64 = (1u64 << 62) - 1;

/// Returns the encoded byte length (`1`, `2`, `4`, or `8`) of a QUIC VarInt.
#[inline]
pub(crate) const fn encoded_len(v: u64) -> usize {
    if v < (1 << 6) {
        1
    } else if v < (1 << 14) {
        2
    } else if v < (1 << 30) {
        4
    } else {
        8
    }
}

/// Encodes `v` (clamped to `MAX_VARINT`) into `out`, returning bytes written.
#[inline]
pub(crate) fn encode_slice(v: u64, out: &mut [u8]) -> usize {
    let v = v.min(MAX_VARINT);
    if v < (1 << 6) {
        out[0] = v as u8;
        1
    } else if v < (1 << 14) {
        let bytes = ((v as u16) | 0x4000).to_be_bytes();
        out[..2].copy_from_slice(&bytes);
        2
    } else if v < (1 << 30) {
        let bytes = ((v as u32) | 0x8000_0000).to_be_bytes();
        out[..4].copy_from_slice(&bytes);
        4
    } else {
        let bytes = (v | 0xc000_0000_0000_0000).to_be_bytes();
        out[..8].copy_from_slice(&bytes);
        8
    }
}

/// Encodes `v` (clamped to `MAX_VARINT`) into `buf`.
#[allow(dead_code)]
#[inline]
pub(crate) fn encode_buf(v: u64, buf: &mut BytesMut) {
    let mut tmp = [0u8; 8];
    let n = encode_slice(v, &mut tmp);
    buf.put_slice(&tmp[..n]);
}

/// Encodes `v` (clamped to `MAX_VARINT`) into `vec`.
#[inline]
pub(crate) fn encode_vec(v: u64, vec: &mut Vec<u8>) {
    let mut tmp = [0u8; 8];
    let n = encode_slice(v, &mut tmp);
    vec.extend_from_slice(&tmp[..n]);
}

/// Decodes a QUIC VarInt from `input`, advancing the slice. Returns `None` if truncated.
#[inline]
pub(crate) fn decode_slice(input: &mut &[u8]) -> Option<u64> {
    let &first = input.first()?;
    let len = 1usize << (first >> 6);
    if input.len() < len {
        return None;
    }
    let val = match len {
        1 => u64::from(first & 0x3f),
        2 => u64::from(u16::from_be_bytes([first & 0x3f, input[1]])),
        4 => u64::from(u32::from_be_bytes([first & 0x3f, input[1], input[2], input[3]])),
        8 => u64::from_be_bytes([
            first & 0x3f,
            input[1],
            input[2],
            input[3],
            input[4],
            input[5],
            input[6],
            input[7],
        ]),
        _ => unreachable!(),
    };
    *input = &input[len..];
    Some(val)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_rfc9000_vectors() {
        let cases = [
            (0u64, &[0x00u8][..]),
            (37, &[0x25]),
            (15_293, &[0x7b, 0xbd]),
            (494_878_333, &[0x9d, 0x7f, 0x3e, 0x7d]),
            (151_288_809_941_952_652, &[0xc2, 0x19, 0x7c, 0x5e, 0xff, 0x14, 0xe8, 0x8c]),
            (MAX_VARINT, &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]),
        ];
        for (val, expected) in cases {
            let mut out = [0u8; 8];
            let n = encode_slice(val, &mut out);
            assert_eq!(&out[..n], expected);
            assert_eq!(encoded_len(val), expected.len());
            let mut slice = &out[..n];
            assert_eq!(decode_slice(&mut slice), Some(val));
            assert!(slice.is_empty());
        }
    }
}
