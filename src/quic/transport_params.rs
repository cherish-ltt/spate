//! RFC 9000 §18 QUIC Transport Parameters encoding and decoding.

use super::packet::ConnectionId;
use super::varint;

const TP_ORIGINAL_DESTINATION_CONNECTION_ID: u64 = 0x00;
const TP_MAX_IDLE_TIMEOUT: u64 = 0x01;
const TP_MAX_UDP_PAYLOAD_SIZE: u64 = 0x03;
const TP_INITIAL_MAX_DATA: u64 = 0x04;
const TP_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL: u64 = 0x05;
const TP_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE: u64 = 0x06;
const TP_INITIAL_MAX_STREAM_DATA_UNI: u64 = 0x07;
const TP_INITIAL_MAX_STREAMS_BIDI: u64 = 0x08;
const TP_INITIAL_MAX_STREAMS_UNI: u64 = 0x09;
const TP_ACK_DELAY_EXPONENT: u64 = 0x0a;
const TP_MAX_ACK_DELAY: u64 = 0x0b;
const TP_ACTIVE_CONNECTION_ID_LIMIT: u64 = 0x0e;
const TP_INITIAL_SOURCE_CONNECTION_ID: u64 = 0x0f;

/// Decoded or locally advertised QUIC v1 transport parameters (RFC 9000 §18.2).
#[derive(Debug, Clone)]
pub(crate) struct TransportParameters {
    pub(crate) original_destination_connection_id: Option<ConnectionId>,
    pub(crate) initial_source_connection_id: Option<ConnectionId>,
    pub(crate) max_idle_timeout_ms: u64,
    pub(crate) max_udp_payload_size: u64,
    pub(crate) initial_max_data: u64,
    pub(crate) initial_max_stream_data_bidi_local: u64,
    pub(crate) initial_max_stream_data_bidi_remote: u64,
    pub(crate) initial_max_stream_data_uni: u64,
    pub(crate) initial_max_streams_bidi: u64,
    pub(crate) initial_max_streams_uni: u64,
    pub(crate) ack_delay_exponent: u8,
    pub(crate) max_ack_delay_ms: u64,
    pub(crate) active_connection_id_limit: u64,
}

impl Default for TransportParameters {
    fn default() -> Self {
        Self {
            original_destination_connection_id: None,
            initial_source_connection_id: None,
            max_idle_timeout_ms: 30_000,
            max_udp_payload_size: 65_527,
            initial_max_data: 0,
            initial_max_stream_data_bidi_local: 0,
            initial_max_stream_data_bidi_remote: 0,
            initial_max_stream_data_uni: 0,
            initial_max_streams_bidi: 0,
            initial_max_streams_uni: 0,
            ack_delay_exponent: 3,
            max_ack_delay_ms: 25,
            active_connection_id_limit: 2,
        }
    }
}

fn push_varint_param(out: &mut Vec<u8>, id: u64, val: u64) {
    varint::encode_vec(id, out);
    varint::encode_vec(varint::encoded_len(val) as u64, out);
    varint::encode_vec(val, out);
}

fn push_cid_param(out: &mut Vec<u8>, id: u64, cid: ConnectionId) {
    varint::encode_vec(id, out);
    varint::encode_vec(cid.len() as u64, out);
    out.extend_from_slice(cid.as_bytes());
}

impl TransportParameters {
    /// Encodes transport parameters into the TLS `quic_transport_parameters` extension payload.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(96);
        if let Some(odcid) = self.original_destination_connection_id {
            push_cid_param(&mut out, TP_ORIGINAL_DESTINATION_CONNECTION_ID, odcid);
        }
        if let Some(scid) = self.initial_source_connection_id {
            push_cid_param(&mut out, TP_INITIAL_SOURCE_CONNECTION_ID, scid);
        }
        if self.max_idle_timeout_ms > 0 {
            push_varint_param(&mut out, TP_MAX_IDLE_TIMEOUT, self.max_idle_timeout_ms);
        }
        push_varint_param(&mut out, TP_MAX_UDP_PAYLOAD_SIZE, self.max_udp_payload_size.max(1200));
        push_varint_param(&mut out, TP_INITIAL_MAX_DATA, self.initial_max_data);
        push_varint_param(
            &mut out,
            TP_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL,
            self.initial_max_stream_data_bidi_local,
        );
        push_varint_param(
            &mut out,
            TP_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE,
            self.initial_max_stream_data_bidi_remote,
        );
        push_varint_param(
            &mut out,
            TP_INITIAL_MAX_STREAM_DATA_UNI,
            self.initial_max_stream_data_uni,
        );
        push_varint_param(&mut out, TP_INITIAL_MAX_STREAMS_BIDI, self.initial_max_streams_bidi);
        push_varint_param(&mut out, TP_INITIAL_MAX_STREAMS_UNI, self.initial_max_streams_uni);
        push_varint_param(&mut out, TP_ACK_DELAY_EXPONENT, u64::from(self.ack_delay_exponent));
        push_varint_param(&mut out, TP_MAX_ACK_DELAY, self.max_ack_delay_ms);
        push_varint_param(
            &mut out,
            TP_ACTIVE_CONNECTION_ID_LIMIT,
            self.active_connection_id_limit.max(2),
        );
        out
    }

    /// Decodes peer transport parameters, silently ignoring unknown extension parameters per RFC 9000 §18.1.
    pub(crate) fn decode(mut input: &[u8]) -> Option<Self> {
        let mut tp = Self::default();
        while !input.is_empty() {
            let id = varint::decode_slice(&mut input)?;
            let len = varint::decode_slice(&mut input)? as usize;
            if input.len() < len {
                return None;
            }
            let (mut val_slice, rest) = input.split_at(len);
            input = rest;
            match id {
                TP_ORIGINAL_DESTINATION_CONNECTION_ID => {
                    tp.original_destination_connection_id = ConnectionId::from_slice(val_slice);
                },
                TP_INITIAL_SOURCE_CONNECTION_ID => {
                    tp.initial_source_connection_id = ConnectionId::from_slice(val_slice);
                },
                TP_MAX_IDLE_TIMEOUT => {
                    tp.max_idle_timeout_ms = varint::decode_slice(&mut val_slice)?;
                },
                TP_MAX_UDP_PAYLOAD_SIZE => {
                    tp.max_udp_payload_size = varint::decode_slice(&mut val_slice)?;
                },
                TP_INITIAL_MAX_DATA => {
                    tp.initial_max_data = varint::decode_slice(&mut val_slice)?;
                },
                TP_INITIAL_MAX_STREAM_DATA_BIDI_LOCAL => {
                    tp.initial_max_stream_data_bidi_local = varint::decode_slice(&mut val_slice)?;
                },
                TP_INITIAL_MAX_STREAM_DATA_BIDI_REMOTE => {
                    tp.initial_max_stream_data_bidi_remote = varint::decode_slice(&mut val_slice)?;
                },
                TP_INITIAL_MAX_STREAM_DATA_UNI => {
                    tp.initial_max_stream_data_uni = varint::decode_slice(&mut val_slice)?;
                },
                TP_INITIAL_MAX_STREAMS_BIDI => {
                    tp.initial_max_streams_bidi = varint::decode_slice(&mut val_slice)?;
                },
                TP_INITIAL_MAX_STREAMS_UNI => {
                    tp.initial_max_streams_uni = varint::decode_slice(&mut val_slice)?;
                },
                TP_ACK_DELAY_EXPONENT => {
                    let exp = varint::decode_slice(&mut val_slice)?;
                    if exp > 20 {
                        return None;
                    }
                    tp.ack_delay_exponent = exp as u8;
                },
                TP_MAX_ACK_DELAY => {
                    tp.max_ack_delay_ms = varint::decode_slice(&mut val_slice)?;
                },
                TP_ACTIVE_CONNECTION_ID_LIMIT => {
                    tp.active_connection_id_limit = varint::decode_slice(&mut val_slice)?;
                },
                _ => {
                    // RFC 9000 §18.1: unknown transport parameters MUST be ignored.
                },
            }
        }
        Some(tp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_params_roundtrip_and_unknown_ignored() {
        let orig = TransportParameters {
            original_destination_connection_id: Some(ConnectionId::from_u64(0x1122_3344_5566_7788)),
            initial_source_connection_id: Some(ConnectionId::from_u64(0x8877_6655_4433_2211)),
            max_idle_timeout_ms: 30_000,
            max_udp_payload_size: 9216,
            initial_max_data: 2 * 1024 * 1024,
            initial_max_stream_data_bidi_local: 1024 * 1024,
            initial_max_stream_data_bidi_remote: 1024 * 1024,
            initial_max_stream_data_uni: 1024 * 1024,
            initial_max_streams_bidi: 256,
            initial_max_streams_uni: 256,
            ack_delay_exponent: 3,
            max_ack_delay_ms: 25,
            active_connection_id_limit: 4,
        };
        let mut wire = orig.encode();
        // Append an unknown grease parameter (0x2ab2, len 2, [0xde, 0xad]).
        varint::encode_vec(0x2ab2, &mut wire);
        varint::encode_vec(2, &mut wire);
        wire.extend_from_slice(&[0xde, 0xad]);

        let decoded = TransportParameters::decode(&wire).expect("decode params");
        assert_eq!(
            decoded.original_destination_connection_id,
            orig.original_destination_connection_id
        );
        assert_eq!(decoded.initial_source_connection_id, orig.initial_source_connection_id);
        assert_eq!(decoded.initial_max_data, orig.initial_max_data);
        assert_eq!(decoded.initial_max_streams_bidi, orig.initial_max_streams_bidi);
        assert_eq!(decoded.ack_delay_exponent, 3);
    }
}
