//! QUIC v1 encryption levels (Initial, Handshake, ApplicationData 1-RTT), TLS 1.3 handshake state
//! machine wrapper around `rustls::quic::Connection`, CRYPTO stream reassembly, and Initial /
//! Handshake PTO retransmission + anti-amplification tracking.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;
use rustls::quic::{
    ClientConnection as QuicTlsClient, Connection as QuicTlsConn, KeyChange, Keys, PacketKey,
    Secrets, ServerConnection as QuicTlsServer, Space as QuicSpace, Version,
};
use rustls::{ClientConfig, ServerConfig, Side};
use rustls_pki_types::ServerName;

use super::frame;
use super::packet::{
    self, ConnectionId, MIN_INITIAL_DATAGRAM_LEN, PacketType, decrypt_packet_in_place,
    encrypt_long_packet,
};
use super::transport_params::TransportParameters;
use crate::protocol::AckRange;

const INITIAL_PTO_BASE: Duration = Duration::from_millis(200);
const MAX_CRYPTO_CHUNK: usize = 1050;

/// Ordered reassembly buffer for a single encryption level's `CRYPTO` stream (RFC 9000 §7.5).
#[derive(Default)]
struct CryptoRecvBuf {
    next_offset: u64,
    chunks: BTreeMap<u64, Vec<u8>>,
}

impl CryptoRecvBuf {
    fn insert(&mut self, offset: u64, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let end = offset.saturating_add(data.len() as u64);
        if end <= self.next_offset {
            return;
        }
        let (adj_off, adj_data) = if offset < self.next_offset {
            let skip = (self.next_offset - offset) as usize;
            (self.next_offset, &data[skip..])
        } else {
            (offset, data)
        };
        self.chunks
            .entry(adj_off)
            .and_modify(|existing| {
                if adj_data.len() > existing.len() {
                    *existing = adj_data.to_vec();
                }
            })
            .or_insert_with(|| adj_data.to_vec());
    }

    fn drain_contiguous(&mut self, out: &mut Vec<u8>) {
        out.clear();
        while let Some((&off, _)) = self.chunks.first_key_value() {
            if off > self.next_offset {
                break;
            }
            let (_, data) = self.chunks.pop_first().expect("present");
            let end = off + data.len() as u64;
            if end > self.next_offset {
                let skip = (self.next_offset - off) as usize;
                out.extend_from_slice(&data[skip..]);
                self.next_offset = end;
            }
        }
    }
}

/// Lightweight per-level Initial / Handshake packet number space.
#[derive(Default)]
struct HandshakePnSpace {
    next_pn: u64,
    largest_acked: Option<u64>,
    largest_recv_pn: Option<u64>,
    received_pns: BTreeSet<u64>,
    ack_needed: bool,
    /// Full outgoing CRYPTO byte stream for this level (freed on space discard).
    crypto_send_buf: Vec<u8>,
    crypto_sent_offset: usize,
    /// In-flight ack-eliciting packets: `pn -> (sent_at, crypto_offset, crypto_len)`.
    inflight: BTreeMap<u64, (Instant, usize, usize)>,
}

impl HandshakePnSpace {
    fn record_received(&mut self, pn: u64, ack_eliciting: bool) {
        self.received_pns.insert(pn);
        self.largest_recv_pn = Some(self.largest_recv_pn.map_or(pn, |l| l.max(pn)));
        if ack_eliciting {
            self.ack_needed = true;
        }
    }

    fn encode_ack(&mut self, out: &mut Vec<u8>) -> bool {
        let Some(&largest) = self.received_pns.last() else {
            return false;
        };
        let mut iter = self.received_pns.iter().rev().copied();
        let mut prev = iter.next().expect("non-empty");
        let mut first_range = 0u64;
        let mut ranges: Vec<AckRange> = Vec::new();
        let mut in_first = true;
        let mut cur_gap = 0u64;
        let mut cur_len = 0u64;

        for pn in iter {
            if pn + 1 == prev {
                if in_first {
                    first_range += 1;
                } else {
                    cur_len += 1;
                }
            } else {
                if !in_first {
                    ranges.push(AckRange { gap: cur_gap, len: cur_len });
                    if ranges.len() >= 32 {
                        break;
                    }
                }
                in_first = false;
                // RFC 9000 §19.3.1: gap = (prev - pn - 2)
                cur_gap = prev - pn - 2;
                cur_len = 0;
            }
            prev = pn;
        }
        if !in_first && ranges.len() < 32 {
            ranges.push(AckRange { gap: cur_gap, len: cur_len });
        }
        frame::encode_ack(out, largest, 0, first_range, &ranges);
        self.ack_needed = false;
        true
    }

    fn on_ack(
        &mut self,
        largest_acked: u64,
        first_range: u64,
        ranges: &[AckRange],
    ) -> Option<Instant> {
        self.largest_acked =
            Some(self.largest_acked.map_or(largest_acked, |l| l.max(largest_acked)));
        let mut sample_sent_at = None;
        let mut acked_spans: Vec<(usize, usize)> = Vec::new();
        let mut retire_range = |low: u64, high: u64| {
            let pns: Vec<u64> = self.inflight.range(low..=high).map(|(&pn, _)| pn).collect();
            for pn in pns {
                if let Some((sent_at, off, len)) = self.inflight.remove(&pn) {
                    if pn == largest_acked {
                        sample_sent_at = Some(sent_at);
                    }
                    if len > 0 {
                        acked_spans.push((off, off + len));
                    }
                }
            }
        };
        let mut smallest = largest_acked.saturating_sub(first_range);
        retire_range(smallest, largest_acked);
        for r in ranges {
            if smallest < r.gap + 2 {
                break;
            }
            let high = smallest - r.gap - 2;
            let low = high.saturating_sub(r.len);
            retire_range(low, high);
            smallest = low;
        }
        // Retire earlier lost-packet entries whose CRYPTO byte span was already acknowledged via a
        // later PTO retransmission so stale packet numbers do not keep firing redundant PTOs.
        if !acked_spans.is_empty() {
            self.inflight.retain(|_, (_, off, len)| {
                if *len == 0 {
                    return true;
                }
                let end = *off + *len;
                !acked_spans.iter().any(|&(a_off, a_end)| *off >= a_off && end <= a_end)
            });
        }
        sample_sent_at
    }

    fn clear(&mut self) {
        self.received_pns.clear();
        self.crypto_send_buf.clear();
        self.crypto_send_buf.shrink_to_fit();
        self.inflight.clear();
        self.ack_needed = false;
    }
}

/// Complete QUIC v1 cryptographic & handshake engine owned by each `ConnectionActor`.
pub(crate) struct QuicCryptoEngine {
    pub(crate) is_server: bool,
    pub(crate) local_cid: ConnectionId,
    pub(crate) peer_cid: ConnectionId,
    #[allow(dead_code)]
    pub(crate) original_dcid: ConnectionId,
    pub(crate) peer_cid_updated: bool,
    pub(crate) handshake_complete: bool,
    pub(crate) handshake_confirmed: bool,
    pub(crate) peer_params: Option<TransportParameters>,
    pub(crate) alpn: Option<Vec<u8>>,
    pub(crate) tls_alert: Option<u8>,

    tls: Option<Box<QuicTlsConn>>,
    /// Current encryption level for outgoing `write_hs` bytes.
    write_level: PacketType,

    initial_keys: Option<Keys>,
    handshake_keys: Option<Keys>,
    pub(crate) app_keys: Option<Keys>,
    pub(crate) prev_remote_app_key: Option<Box<dyn PacketKey>>,
    next_app_secrets: Option<Secrets>,
    pub(crate) key_phase: bool,

    initial_recv: CryptoRecvBuf,
    handshake_recv: CryptoRecvBuf,
    app_recv: CryptoRecvBuf,

    initial_space: HandshakePnSpace,
    handshake_space: HandshakePnSpace,

    /// Server anti-amplification (RFC 9000 §8.1): before peer address is validated, server cannot
    /// send more than 3× the bytes received from the client.
    pub(crate) address_validated: bool,
    pub(crate) bytes_recvd_before_validated: usize,
    pub(crate) bytes_sent_before_validated: usize,
    pub(crate) handshake_pto_backoff: u32,
    pub(crate) last_handshake_pto: Option<Instant>,
    pub(crate) created_at: Instant,
    pub(crate) handshake_done_to_send: bool,
    /// RFC 9000 §13.3: tracks whether `HANDSHAKE_DONE` has been acknowledged by the peer (server)
    /// or received from the server (client).
    pub(crate) handshake_done_acked: bool,
}

fn initial_keys_for(odcid: ConnectionId, is_server: bool) -> Keys {
    let suite = TLS13_AES_128_GCM_SHA256.tls13().expect("TLS 1.3 AES-128-GCM suite");
    let alg = suite.quic.expect("QUIC algorithm for AES-128-GCM");
    let side = if is_server { Side::Server } else { Side::Client };
    Keys::initial(Version::V1, suite, alg, odcid.as_bytes(), side)
}

impl QuicCryptoEngine {
    /// Creates a client-side QUIC v1 crypto engine and queues the initial TLS ClientHello.
    pub(crate) fn new_client(
        local_cid: ConnectionId,
        initial_dcid: ConnectionId,
        server_name: &str,
        tls_config: Arc<ClientConfig>,
        local_params: &TransportParameters,
    ) -> io::Result<Self> {
        let sni = ServerName::try_from(server_name.to_owned()).map_err(|e| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("invalid server name: {e}"))
        })?;
        let params_wire = local_params.encode();
        let tls_client =
            QuicTlsClient::new(tls_config, Version::V1, sni, params_wire).map_err(|e| {
                io::Error::new(io::ErrorKind::InvalidInput, format!("TLS init error: {e}"))
            })?;
        let initial_keys = initial_keys_for(initial_dcid, false);
        let mut engine = Self {
            is_server: false,
            local_cid,
            peer_cid: initial_dcid,
            original_dcid: initial_dcid,
            peer_cid_updated: false,
            handshake_complete: false,
            handshake_confirmed: false,
            peer_params: None,
            alpn: None,
            tls_alert: None,
            tls: Some(Box::new(QuicTlsConn::Client(tls_client))),
            write_level: PacketType::Initial,
            initial_keys: Some(initial_keys),
            handshake_keys: None,
            app_keys: None,
            prev_remote_app_key: None,
            next_app_secrets: None,
            key_phase: false,
            initial_recv: CryptoRecvBuf::default(),
            handshake_recv: CryptoRecvBuf::default(),
            app_recv: CryptoRecvBuf::default(),
            initial_space: HandshakePnSpace::default(),
            handshake_space: HandshakePnSpace::default(),
            address_validated: true,
            bytes_recvd_before_validated: 0,
            bytes_sent_before_validated: 0,
            handshake_pto_backoff: 0,
            last_handshake_pto: None,
            created_at: Instant::now(),
            handshake_done_to_send: false,
            handshake_done_acked: false,
        };
        engine.drain_tls_write_hs();
        Ok(engine)
    }

    /// Creates a server-side QUIC v1 crypto engine for an incoming Client Initial.
    pub(crate) fn new_server(
        local_cid: ConnectionId,
        client_scid: ConnectionId,
        original_dcid: ConnectionId,
        tls_config: Arc<ServerConfig>,
        local_params: &TransportParameters,
    ) -> io::Result<Self> {
        let params_wire = local_params.encode();
        let tls_server = QuicTlsServer::new(tls_config, Version::V1, params_wire).map_err(|e| {
            io::Error::new(io::ErrorKind::InvalidInput, format!("TLS init error: {e}"))
        })?;
        let initial_keys = initial_keys_for(original_dcid, true);
        Ok(Self {
            is_server: true,
            local_cid,
            peer_cid: client_scid,
            original_dcid,
            peer_cid_updated: true,
            handshake_complete: false,
            handshake_confirmed: false,
            peer_params: None,
            alpn: None,
            tls_alert: None,
            tls: Some(Box::new(QuicTlsConn::Server(tls_server))),
            write_level: PacketType::Initial,
            initial_keys: Some(initial_keys),
            handshake_keys: None,
            app_keys: None,
            prev_remote_app_key: None,
            next_app_secrets: None,
            key_phase: false,
            initial_recv: CryptoRecvBuf::default(),
            handshake_recv: CryptoRecvBuf::default(),
            app_recv: CryptoRecvBuf::default(),
            initial_space: HandshakePnSpace::default(),
            handshake_space: HandshakePnSpace::default(),
            address_validated: false,
            bytes_recvd_before_validated: 0,
            bytes_sent_before_validated: 0,
            handshake_pto_backoff: 0,
            last_handshake_pto: None,
            created_at: Instant::now(),
            handshake_done_to_send: false,
            handshake_done_acked: false,
        })
    }

    /// Returns whether 1-RTT ApplicationData keys are installed and ready for use.
    #[inline]
    pub(crate) fn has_app_keys(&self) -> bool {
        self.app_keys.is_some()
    }

    /// Records bytes received from peer for server anti-amplification accounting.
    #[inline]
    pub(crate) fn record_udp_bytes_received(&mut self, len: usize) {
        if !self.address_validated {
            self.bytes_recvd_before_validated =
                self.bytes_recvd_before_validated.saturating_add(len);
        }
    }

    /// Returns remaining bytes server is allowed to transmit before address validation.
    #[inline]
    fn anti_amplification_budget(&self) -> usize {
        if self.address_validated {
            usize::MAX
        } else {
            self.bytes_recvd_before_validated
                .saturating_mul(3)
                .saturating_sub(self.bytes_sent_before_validated)
        }
    }

    /// Drains all pending TLS handshake flight bytes from `rustls::quic::Connection::write_hs`
    /// into the appropriate level's CRYPTO send buffer, installing Handshake and 1-RTT keys as
    /// `KeyChange` events are emitted.
    fn drain_tls_write_hs(&mut self) {
        let Some(tls) = self.tls.as_mut() else {
            return;
        };
        let mut tmp = Vec::new();
        loop {
            tmp.clear();
            let key_change = tls.write_hs(&mut tmp);
            if !tmp.is_empty() {
                match self.write_level {
                    PacketType::Initial => {
                        self.initial_space.crypto_send_buf.extend_from_slice(&tmp)
                    },
                    PacketType::Handshake => {
                        self.handshake_space.crypto_send_buf.extend_from_slice(&tmp)
                    },
                    _ => {
                        // Post-handshake NewSessionTicket bytes are handled at 1-RTT level if needed.
                    },
                }
            }
            match key_change {
                Some(KeyChange::Handshake { keys }) => {
                    self.handshake_keys = Some(keys);
                    self.write_level = PacketType::Handshake;
                },
                Some(KeyChange::OneRtt { keys, next }) => {
                    self.app_keys = Some(keys);
                    self.next_app_secrets = Some(next);
                    self.write_level = PacketType::Short;
                },
                None => break,
            }
        }
        self.check_handshake_completion();
    }

    fn check_handshake_completion(&mut self) {
        let Some(tls) = self.tls.as_ref() else {
            return;
        };
        if self.peer_params.is_none()
            && let Some(raw) = tls.quic_transport_parameters()
        {
            self.peer_params = TransportParameters::decode(raw);
        }
        if self.alpn.is_none()
            && let Some(proto) = tls.alpn_protocol()
        {
            self.alpn = Some(proto.to_vec());
        }
        if !self.handshake_complete && !tls.is_handshaking() && self.app_keys.is_some() {
            self.handshake_complete = true;
            if self.is_server {
                self.handshake_confirmed = true;
                self.handshake_done_to_send = true;
                self.discard_initial_space();
                // Keep handshake keys until client Handshake ACK is sent or 1-RTT packet arrives.
            }
        }
    }

    /// Drops the rustls TLS handshake state once the handshake is confirmed, all negotiated
    /// parameters (`alpn`, `peer_params`, `next_app_secrets`) have been extracted, and Handshake
    /// keys are no longer needed. 1-RTT Key Updates (RFC 9001 §6) rely solely on `next_app_secrets`.
    pub(crate) fn try_release_tls(&mut self) {
        if self.handshake_confirmed
            && self.handshake_complete
            && self.app_keys.is_some()
            && self.next_app_secrets.is_some()
            && self.handshake_keys.is_none()
        {
            self.tls = None;
            self.app_recv.chunks.clear();
        }
    }

    #[cfg(test)]
    pub(crate) fn has_tls_state(&self) -> bool {
        self.tls.is_some()
    }

    /// Installs deterministic pre-derived 1-RTT packet keys (unit tests only) so `ConnectionActor`
    /// white-box tests can feed and decode 1-RTT Short Header packets directly without running a
    /// live UDP TLS 1.3 handshake.
    #[cfg(test)]
    pub(crate) fn install_test_1rtt_keys(&mut self, seed_cid: ConnectionId) {
        let keys = initial_keys_for(seed_cid, self.is_server);
        self.app_keys = Some(keys);
        self.handshake_complete = true;
        self.handshake_confirmed = true;
        self.handshake_done_to_send = false;
        self.handshake_done_acked = true;
        self.address_validated = true;
        self.discard_initial_space();
        self.discard_handshake_space();
        self.tls = None;
    }

    #[cfg(test)]
    pub(crate) fn test_peer_keys(seed_cid: ConnectionId, actor_is_server: bool) -> Keys {
        initial_keys_for(seed_cid, !actor_is_server)
    }

    pub(crate) fn discard_initial_space(&mut self) {
        self.initial_keys = None;
        self.initial_space.clear();
        self.initial_recv.chunks.clear();
    }

    pub(crate) fn discard_handshake_space(&mut self) {
        self.handshake_keys = None;
        self.handshake_space.clear();
        self.handshake_recv.chunks.clear();
    }

    /// Marks the handshake confirmed on the client upon receiving `HANDSHAKE_DONE` (RFC 9001 §4.1.2)
    /// and immediately releases Initial/Handshake keys and rustls handshake state to minimize RSS.
    pub(crate) fn on_handshake_done(&mut self) {
        if !self.is_server && self.handshake_complete {
            self.handshake_confirmed = true;
            self.handshake_done_acked = true;
            self.discard_initial_space();
            self.discard_handshake_space();
            self.try_release_tls();
        }
    }

    /// Marks `HANDSHAKE_DONE` acknowledged by the client on the server (RFC 9000 §13.3).
    pub(crate) fn on_handshake_done_acked(&mut self) {
        if self.is_server {
            self.handshake_done_acked = true;
            self.handshake_done_to_send = false;
            self.discard_handshake_space();
            self.try_release_tls();
        }
    }

    /// Re-arms `HANDSHAKE_DONE` transmission when the packet carrying it is declared lost or PTO fires.
    pub(crate) fn on_handshake_done_lost(&mut self) {
        if self.is_server && self.handshake_complete && !self.handshake_done_acked {
            self.handshake_done_to_send = true;
        }
    }

    /// Decrypts a 1-RTT Short Header packet in place, transparently supporting RFC 9001 §6
    /// Key Phase updates (including reordered packets from the previous key phase).
    pub(crate) fn decrypt_short_in_place(
        &mut self,
        pkt: &mut [u8],
        pn_offset: usize,
        largest_pn: Option<u64>,
    ) -> Option<(u64, std::ops::Range<usize>)> {
        let app_keys = self.app_keys.as_mut()?;
        let (pn, key_phase, payload_offset, tag_len) =
            packet::unprotect_header_in_place(pkt, pn_offset, largest_pn, &app_keys.remote)?;
        if pkt.len() < payload_offset + tag_len {
            return None;
        }
        if key_phase == self.key_phase {
            let (header, payload_and_tag) = pkt.split_at_mut(payload_offset);
            let pt_len =
                app_keys.remote.packet.decrypt_in_place(pn, header, payload_and_tag).ok()?.len();
            if self.is_server && self.handshake_confirmed && self.handshake_keys.is_some() {
                self.discard_handshake_space();
                self.try_release_tls();
            }
            return Some((pn, payload_offset..payload_offset + pt_len));
        }
        // Key phase bit differs: first try previous remote key for reordered packets.
        if let Some(prev_key) = self.prev_remote_app_key.as_ref() {
            let (header, payload_and_tag) = pkt.split_at_mut(payload_offset);
            if let Ok(pt) = prev_key.decrypt_in_place(pn, header, payload_and_tag) {
                let pt_len = pt.len();
                return Some((pn, payload_offset..payload_offset + pt_len));
            }
        }
        // Otherwise peer initiated a RFC 9001 §6 Key Update: derive next packet key set and verify.
        let mut next_secrets = self.next_app_secrets.clone()?;
        let next_keys = next_secrets.next_packet_keys();
        let (header, payload_and_tag) = pkt.split_at_mut(payload_offset);
        let pt_len = next_keys.remote.decrypt_in_place(pn, header, payload_and_tag).ok()?.len();
        // Authenticated! Commit the key update for both local and remote directions.
        let old_remote = std::mem::replace(&mut app_keys.remote.packet, next_keys.remote);
        app_keys.local.packet = next_keys.local;
        self.prev_remote_app_key = Some(old_remote);
        self.next_app_secrets = Some(next_secrets);
        self.key_phase = key_phase;
        Some((pn, payload_offset..payload_offset + pt_len))
    }

    /// Feeds post-handshake 1-RTT CRYPTO frames (e.g. TLS 1.3 NewSessionTicket) into rustls.
    /// Once `tls` has been released after handshake confirmation, post-handshake session tickets
    /// are safely ignored since 0-RTT ticket storage is not used.
    pub(crate) fn on_app_crypto(&mut self, offset: u64, data: &[u8]) -> Result<(), String> {
        if self.tls.is_none() {
            return Ok(());
        }
        self.app_recv.insert(offset, data);
        let mut contiguous = Vec::new();
        self.app_recv.drain_contiguous(&mut contiguous);
        if !contiguous.is_empty()
            && let Some(tls) = self.tls.as_mut()
        {
            if let Err(e) = tls.read_hs_in_space(&contiguous, QuicSpace::ApplicationData) {
                self.tls_alert = tls.alert().map(u8::from);
                return Err(e.to_string());
            }
            self.drain_tls_write_hs();
        }
        Ok(())
    }

    /// Processes an incoming Initial or Handshake packet.
    ///
    /// Returns:
    /// - `Ok((rtt_sample, peer_close))` on success (or silently ignored if keys not yet/no longer available)
    /// - `Err(msg)` on fatal TLS handshake error (with `self.tls_alert` populated).
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    pub(crate) fn handle_handshake_packet(
        &mut self,
        pkt: &mut [u8],
        pkt_type: PacketType,
        scid: ConnectionId,
        pn_offset: usize,
        now: Instant,
    ) -> Result<(Option<Duration>, Option<(u64, Vec<u8>)>), String> {
        let (keys, largest_pn) = match pkt_type {
            PacketType::Initial => {
                let Some(k) = self.initial_keys.as_ref() else {
                    return Ok((None, None));
                };
                (&k.remote, self.initial_space.largest_recv_pn)
            },
            PacketType::Handshake => {
                let Some(k) = self.handshake_keys.as_ref() else {
                    return Ok((None, None));
                };
                (&k.remote, self.handshake_space.largest_recv_pn)
            },
            _ => return Ok((None, None)),
        };

        let Some((pn, _kp, pt_range)) = decrypt_packet_in_place(pkt, pn_offset, largest_pn, keys)
        else {
            return Ok((None, None));
        };

        // Reset handshake PTO backoff whenever we make forward progress receiving handshake packets.
        self.handshake_pto_backoff = 0;

        // Client updates peer DCID from the first valid Server Initial packet (RFC 9000 §7.2).
        if !self.is_server && !self.peer_cid_updated && pkt_type == PacketType::Initial {
            self.peer_cid = scid;
            self.peer_cid_updated = true;
        }
        // Server validates client address upon decrypting any Handshake packet (RFC 9000 §8.1).
        if self.is_server && pkt_type == PacketType::Handshake {
            self.address_validated = true;
            self.discard_initial_space();
        }

        let plaintext = &pkt[pt_range];
        let mut cursor = plaintext;
        let mut ack_eliciting = false;
        let mut rtt_sample = None;
        let mut peer_close = None;
        let mut got_crypto = false;

        while let Ok(Some(f)) = frame::decode_next_frame(plaintext, &mut cursor) {
            ack_eliciting |= f.is_ack_eliciting();
            match f {
                frame::DecodedFrame::Crypto { offset, data } => {
                    got_crypto = true;
                    match pkt_type {
                        PacketType::Initial => self.initial_recv.insert(offset, data),
                        PacketType::Handshake => self.handshake_recv.insert(offset, data),
                        _ => {},
                    }
                },
                frame::DecodedFrame::Ack { largest_acked, first_range, ranges, .. } => {
                    let space = match pkt_type {
                        PacketType::Initial => &mut self.initial_space,
                        PacketType::Handshake => &mut self.handshake_space,
                        _ => continue,
                    };
                    if let Some(sent_at) = space.on_ack(largest_acked, first_range, &ranges) {
                        rtt_sample = Some(now.saturating_duration_since(sent_at));
                    }
                },
                frame::DecodedFrame::ConnectionClose { error_code, reason, .. } => {
                    peer_close = Some((error_code, reason.to_vec()));
                },
                _ => {},
            }
        }

        match pkt_type {
            PacketType::Initial => self.initial_space.record_received(pn, ack_eliciting),
            PacketType::Handshake => self.handshake_space.record_received(pn, ack_eliciting),
            _ => {},
        }

        if got_crypto {
            let mut contiguous = Vec::new();
            match pkt_type {
                PacketType::Initial => self.initial_recv.drain_contiguous(&mut contiguous),
                PacketType::Handshake => self.handshake_recv.drain_contiguous(&mut contiguous),
                _ => {},
            }
            if !contiguous.is_empty()
                && let Some(tls) = self.tls.as_mut()
            {
                let space = match pkt_type {
                    PacketType::Initial => QuicSpace::Initial,
                    PacketType::Handshake => QuicSpace::Handshake,
                    _ => QuicSpace::ApplicationData,
                };
                if let Err(e) = tls.read_hs_in_space(&contiguous, space) {
                    self.tls_alert = tls.alert().map(u8::from);
                    return Err(e.to_string());
                }
                self.drain_tls_write_hs();
                // Client discards Initial keys as soon as Handshake keys are used to send Handshake.
                if !self.is_server
                    && self.handshake_keys.is_some()
                    && self.handshake_space.crypto_sent_offset > 0
                {
                    self.discard_initial_space();
                }
            }
        }

        // If a server receives a client's duplicate Initial packet (e.g. client PTO because our
        // Server Initial or Server Handshake was dropped), proactively re-send our Initial/Handshake
        // flight immediately (bounded by the newly replenished 3x anti-amplification budget)
        // instead of stalling on stale inflight state.
        // Only reset `crypto_sent_offset` when we have already sent the full buffer so we never
        // discard partially-sent progress while anti-amplification budget is being replenished.
        if self.is_server && pkt_type == PacketType::Initial && !self.handshake_complete {
            let is_duplicate_initial = !got_crypto
                || (self.initial_recv.next_offset > 0 && self.initial_space.crypto_sent_offset > 0);
            if is_duplicate_initial {
                if self.initial_space.crypto_sent_offset >= self.initial_space.crypto_send_buf.len()
                    && !self.initial_space.crypto_send_buf.is_empty()
                {
                    self.initial_space.crypto_sent_offset = 0;
                }
                if !self.handshake_space.crypto_send_buf.is_empty()
                    && self.handshake_space.crypto_sent_offset
                        >= self.handshake_space.crypto_send_buf.len()
                {
                    self.handshake_space.crypto_sent_offset = 0;
                }
            }
        }
        // Similarly, if a server receives a Handshake ACK/PING from the client while the handshake
        // is still incomplete (meaning one of our Server Handshake CRYPTO chunks was lost), reset
        // any completed Handshake send offset so `build_handshake_datagrams` immediately resends
        // the missing flight without waiting for another PTO cycle.
        if self.is_server
            && pkt_type == PacketType::Handshake
            && !self.handshake_complete
            && !got_crypto
            && !self.handshake_space.crypto_send_buf.is_empty()
            && self.handshake_space.crypto_sent_offset >= self.handshake_space.crypto_send_buf.len()
        {
            self.handshake_space.crypto_sent_offset = 0;
        }

        Ok((rtt_sample, peer_close))
    }

    /// Builds one or more coalesced UDP datagrams carrying pending Initial / Handshake CRYPTO & ACK
    /// frames. Client Initial datagrams are padded to `>= 1200` bytes (RFC 9000 §14.1).
    pub(crate) fn build_handshake_datagrams(&mut self, now: Instant) -> Vec<Vec<u8>> {
        let mut datagrams: Vec<Vec<u8>> = Vec::new();
        let mut current = Vec::new();
        let mut budget = self.anti_amplification_budget();

        // 1. Initial space packets (loop so multi-packet Initial flights, e.g. PQ X25519MLKEM768
        // ClientHello > 1050 bytes, are fully transmitted in one flight).
        while let Some(init_keys) = self.initial_keys.as_ref() {
            let need_crypto =
                self.initial_space.crypto_sent_offset < self.initial_space.crypto_send_buf.len();
            if !need_crypto && !self.initial_space.ack_needed {
                break;
            }
            let mut pt = Vec::with_capacity(256);
            let mut ack_eliciting = false;
            let mut crypto_span = None;
            let mut ack_encoded = false;
            if self.initial_space.ack_needed {
                ack_encoded = self.initial_space.encode_ack(&mut pt);
            }
            if need_crypto {
                let off = self.initial_space.crypto_sent_offset;
                let max_chunk = if self.is_server {
                    budget.saturating_sub(pt.len() + 80).min(MAX_CRYPTO_CHUNK)
                } else {
                    MAX_CRYPTO_CHUNK
                };
                let rem = self.initial_space.crypto_send_buf.len() - off;
                let take = rem.min(max_chunk);
                if take > 0 {
                    frame::encode_crypto(
                        &mut pt,
                        off as u64,
                        &self.initial_space.crypto_send_buf[off..off + take],
                    );
                    ack_eliciting = true;
                    crypto_span = Some((off, take));
                }
            }
            if !pt.is_empty() && budget >= pt.len() + 64 {
                if let Some((_, take)) = crypto_span {
                    self.initial_space.crypto_sent_offset += take;
                }
                let pn = self.initial_space.next_pn;
                self.initial_space.next_pn += 1;
                // Client Initial datagram must be >= 1200 bytes.
                let min_len = if !self.is_server { MIN_INITIAL_DATAGRAM_LEN } else { 0 };
                let written = encrypt_long_packet(
                    &mut current,
                    PacketType::Initial,
                    self.peer_cid,
                    self.local_cid,
                    pn,
                    self.initial_space.largest_acked,
                    &pt,
                    min_len,
                    init_keys.local.packet.as_ref(),
                    init_keys.local.header.as_ref(),
                );
                if ack_eliciting {
                    let (off, len) = crypto_span.unwrap_or((0, 0));
                    self.initial_space.inflight.insert(pn, (now, off, len));
                }
                if !self.address_validated {
                    self.bytes_sent_before_validated += written;
                    budget = budget.saturating_sub(written);
                }
                // If client padded to 1200B, emit as standalone datagram.
                if current.len() >= MIN_INITIAL_DATAGRAM_LEN {
                    datagrams.push(std::mem::take(&mut current));
                }
                if self.initial_space.crypto_sent_offset >= self.initial_space.crypto_send_buf.len()
                    && !self.initial_space.ack_needed
                {
                    break;
                }
            } else {
                if ack_encoded {
                    // Could not transmit due to anti-amplification budget; preserve ack_needed.
                    self.initial_space.ack_needed = true;
                }
                break;
            }
        }

        // 2. Handshake space packets (can coalesce with Server Initial or split across datagrams).
        while let Some(hs_keys) = self.handshake_keys.as_ref() {
            let need_crypto = self.handshake_space.crypto_sent_offset
                < self.handshake_space.crypto_send_buf.len();
            if !need_crypto && !self.handshake_space.ack_needed {
                break;
            }
            let max_dg = 1200usize;
            if current.len() + 120 > max_dg {
                datagrams.push(std::mem::take(&mut current));
            }
            let room_in_dg = max_dg.saturating_sub(current.len());
            let allowed = room_in_dg.min(budget);
            if allowed < 80 {
                break;
            }
            let mut pt = Vec::with_capacity(allowed);
            let mut ack_eliciting = false;
            let mut crypto_span = None;
            if self.handshake_space.ack_needed {
                self.handshake_space.encode_ack(&mut pt);
            }
            if need_crypto {
                let off = self.handshake_space.crypto_sent_offset;
                let max_chunk = allowed.saturating_sub(pt.len() + 64).min(MAX_CRYPTO_CHUNK);
                let rem = self.handshake_space.crypto_send_buf.len() - off;
                let take = rem.min(max_chunk);
                if take > 0 {
                    frame::encode_crypto(
                        &mut pt,
                        off as u64,
                        &self.handshake_space.crypto_send_buf[off..off + take],
                    );
                    self.handshake_space.crypto_sent_offset += take;
                    ack_eliciting = true;
                    crypto_span = Some((off, take));
                }
            }
            if pt.is_empty() {
                break;
            }
            let pn = self.handshake_space.next_pn;
            self.handshake_space.next_pn += 1;
            let written = encrypt_long_packet(
                &mut current,
                PacketType::Handshake,
                self.peer_cid,
                self.local_cid,
                pn,
                self.handshake_space.largest_acked,
                &pt,
                0,
                hs_keys.local.packet.as_ref(),
                hs_keys.local.header.as_ref(),
            );
            if ack_eliciting {
                let (off, len) = crypto_span.unwrap_or((0, 0));
                self.handshake_space.inflight.insert(pn, (now, off, len));
            }
            if !self.address_validated {
                self.bytes_sent_before_validated += written;
                budget = budget.saturating_sub(written);
            }
            // Client discards Initial keys only once Handshake CRYPTO is actually sent (RFC 9001 §4.9.1),
            // NOT on a pure Handshake ACK, so we can still respond to Server Initial retransmissions.
            if !self.is_server && crypto_span.is_some() && self.initial_keys.is_some() {
                self.discard_initial_space();
            }
            if !need_crypto && !self.handshake_space.ack_needed {
                break;
            }
        }

        if !current.is_empty() {
            datagrams.push(current);
        }
        datagrams
    }

    /// Returns the next handshake PTO deadline if any Initial/Handshake packets are unacknowledged,
    /// or RFC 9002 §6.2.2.1 client anti-deadlock PTO while the handshake is still incomplete.
    pub(crate) fn handshake_pto_deadline(&self, srtt: Option<Duration>) -> Option<Instant> {
        if self.handshake_confirmed {
            return None;
        }
        // RFC 9000 §8.1: a server whose anti-amplification budget is exhausted must not spin its
        // PTO timer every tick; it will wake immediately as soon as the client sends another
        // datagram (replenishing 3x budget) or validates its address.
        if self.is_server && !self.address_validated && self.anti_amplification_budget() < 200 {
            return None;
        }
        let earliest = self
            .initial_space
            .inflight
            .last_key_value()
            .map(|(_, (t, _, _))| *t)
            .into_iter()
            .chain(self.handshake_space.inflight.last_key_value().map(|(_, (t, _, _))| *t))
            .min()
            .or_else(|| {
                // RFC 9002 §6.2.2.1: client arms anti-deadlock PTO when handshake is incomplete
                // even if no packets remain in flight (e.g. Server Initial ACKed Client Initial
                // while Server Handshake was lost and server is blocked by anti-amplification).
                // Server also arms PTO if Handshake CRYPTO is still unacked or handshake is incomplete.
                if !self.handshake_complete {
                    Some(self.last_handshake_pto.unwrap_or(self.created_at))
                } else {
                    None
                }
            })?;
        // Cap handshake PTO at max(srtt * 2, 450ms) so high-RTT (300ms) + 20% loss WAN
        // handshakes neither prematurely spam probes nor stall beyond handshake_timeout.
        let base = srtt.map_or(INITIAL_PTO_BASE, |r| (r + (r / 2)).max(Duration::from_millis(60)));
        let mult = 1u32 << self.handshake_pto_backoff.min(2);
        let cap =
            srtt.map_or(Duration::from_millis(500), |r| (r * 2).max(Duration::from_millis(450)));
        let pto = (base * mult).min(cap);
        let anchor = self.last_handshake_pto.map_or(earliest, |last| earliest.max(last));
        Some(anchor + pto)
    }

    /// Retransmits unacknowledged Initial / Handshake CRYPTO frames on PTO expiry.
    pub(crate) fn on_handshake_pto(&mut self, now: Instant) -> Vec<Vec<u8>> {
        self.handshake_pto_backoff = self.handshake_pto_backoff.saturating_add(1).min(4);
        self.last_handshake_pto = Some(now);
        // Only the server is blocked by anti-amplification before address validation; once
        // Client Handshake arrives, `address_validated` becomes true. If Initial/Handshake
        // CRYPTO was partially held back by anti-amplification and client sends a new 1200B
        // Initial probe, `build_handshake_datagrams` will immediately flush remaining unsent bytes.
        let mut datagrams = self.build_handshake_datagrams(now);
        let mut budget = self.anti_amplification_budget();

        // RFC 9000 §14.1 / §8.1: Initial CRYPTO retransmission.
        // Retransmit all unacknowledged Initial CRYPTO spans (critical for multi-packet PQ
        // ClientHello / ServerHello flights > MAX_CRYPTO_CHUNK), or fall back to full buffer
        // when client hasn't received Server Initial yet.
        if let Some(init_keys) = self.initial_keys.as_ref()
            && !self.initial_space.crypto_send_buf.is_empty()
            && (!self.initial_space.inflight.is_empty()
                || (!self.is_server && !self.peer_cid_updated))
        {
            let mut spans: Vec<(usize, usize)> = self
                .initial_space
                .inflight
                .values()
                .filter(|(_, _, len)| *len > 0)
                .map(|(_, off, len)| (*off, *len))
                .collect();
            spans.sort_unstable();
            spans.dedup();
            if spans.is_empty() && !self.handshake_complete {
                let mut off = 0usize;
                while off < self.initial_space.crypto_send_buf.len() {
                    let take =
                        (self.initial_space.crypto_send_buf.len() - off).min(MAX_CRYPTO_CHUNK);
                    spans.push((off, take));
                    off += take;
                }
            }
            for (off, len) in spans {
                if budget < len + 80 {
                    break;
                }
                let mut pt = Vec::new();
                if self.initial_space.largest_recv_pn.is_some() {
                    self.initial_space.encode_ack(&mut pt);
                }
                frame::encode_crypto(
                    &mut pt,
                    off as u64,
                    &self.initial_space.crypto_send_buf[off..off + len],
                );
                let pn = self.initial_space.next_pn;
                self.initial_space.next_pn += 1;
                let mut dg = Vec::new();
                let min_len = if !self.is_server { MIN_INITIAL_DATAGRAM_LEN } else { 0 };
                let written = encrypt_long_packet(
                    &mut dg,
                    PacketType::Initial,
                    self.peer_cid,
                    self.local_cid,
                    pn,
                    self.initial_space.largest_acked,
                    &pt,
                    min_len,
                    init_keys.local.packet.as_ref(),
                    init_keys.local.header.as_ref(),
                );
                self.initial_space.inflight.insert(pn, (now, off, len));
                if !self.address_validated {
                    self.bytes_sent_before_validated += written;
                    budget = budget.saturating_sub(written);
                }
                datagrams.push(dg);
            }
        }

        if let Some(hs_keys) = self.handshake_keys.as_ref()
            && !self.handshake_space.crypto_send_buf.is_empty()
        {
            // Collect unique unacked Handshake CRYPTO spans from inflight, OR if inflight was
            // cleared by an ACK for a later packet while earlier CRYPTO bytes were lost (or
            // retransmission span was dropped), fall back to retransmitting the whole buffer
            // in chunks when the peer still hasn't completed the handshake.
            let mut spans: Vec<(usize, usize)> = self
                .handshake_space
                .inflight
                .values()
                .filter(|(_, _, len)| *len > 0)
                .map(|(_, off, len)| (*off, *len))
                .collect();
            spans.sort_unstable();
            spans.dedup();
            if spans.is_empty() && !self.handshake_complete {
                let mut off = 0usize;
                while off < self.handshake_space.crypto_send_buf.len() {
                    let take =
                        (self.handshake_space.crypto_send_buf.len() - off).min(MAX_CRYPTO_CHUNK);
                    spans.push((off, take));
                    off += take;
                }
            }
            for (off, len) in spans {
                if budget < len + 80 {
                    break;
                }
                let mut pt = Vec::new();
                if self.handshake_space.largest_recv_pn.is_some() {
                    self.handshake_space.encode_ack(&mut pt);
                }
                frame::encode_crypto(
                    &mut pt,
                    off as u64,
                    &self.handshake_space.crypto_send_buf[off..off + len],
                );
                let pn = self.handshake_space.next_pn;
                self.handshake_space.next_pn += 1;
                let mut dg = Vec::new();
                let written = encrypt_long_packet(
                    &mut dg,
                    PacketType::Handshake,
                    self.peer_cid,
                    self.local_cid,
                    pn,
                    self.handshake_space.largest_acked,
                    &pt,
                    0,
                    hs_keys.local.packet.as_ref(),
                    hs_keys.local.header.as_ref(),
                );
                self.handshake_space.inflight.insert(pn, (now, off, len));
                if !self.address_validated {
                    self.bytes_sent_before_validated += written;
                    budget = budget.saturating_sub(written);
                }
                datagrams.push(dg);
            }
        }

        // RFC 9002 §6.2.2.1: client anti-deadlock probe when handshake is still incomplete and no
        // CRYPTO packets were retransmitted above. Sending a 1200B Initial PING unblocks a server
        // stalled by anti-amplification and elicits retransmission of lost Server Handshake.
        if datagrams.is_empty() && !self.is_server && !self.handshake_complete {
            // If we already have Handshake keys (Server Initial arrived, waiting for remaining
            // Server Handshake chunks), prefer sending a Handshake PING/ACK so the server validates
            // our address (RFC 9000 §8.1), lifts its 3x anti-amplification cap, and immediately
            // retransmits its Handshake flight; also send a 1200B Initial PING if Initial keys are
            // still available in case the server needs more anti-amplification budget first.
            if let Some(hs_keys) = self.handshake_keys.as_ref() {
                let mut pt = Vec::new();
                if self.handshake_space.largest_recv_pn.is_some() {
                    self.handshake_space.encode_ack(&mut pt);
                }
                frame::encode_ping(&mut pt);
                let pn = self.handshake_space.next_pn;
                self.handshake_space.next_pn += 1;
                let mut dg = Vec::new();
                encrypt_long_packet(
                    &mut dg,
                    PacketType::Handshake,
                    self.peer_cid,
                    self.local_cid,
                    pn,
                    self.handshake_space.largest_acked,
                    &pt,
                    0,
                    hs_keys.local.packet.as_ref(),
                    hs_keys.local.header.as_ref(),
                );
                datagrams.push(dg);
            }
            if let Some(init_keys) = self.initial_keys.as_ref() {
                let mut pt = Vec::new();
                if self.initial_space.largest_recv_pn.is_some() {
                    self.initial_space.encode_ack(&mut pt);
                }
                frame::encode_ping(&mut pt);
                let pn = self.initial_space.next_pn;
                self.initial_space.next_pn += 1;
                let mut dg = Vec::new();
                encrypt_long_packet(
                    &mut dg,
                    PacketType::Initial,
                    self.peer_cid,
                    self.local_cid,
                    pn,
                    self.initial_space.largest_acked,
                    &pt,
                    MIN_INITIAL_DATAGRAM_LEN,
                    init_keys.local.packet.as_ref(),
                    init_keys.local.header.as_ref(),
                );
                datagrams.push(dg);
            }
        }
        // RFC 9000 §8.1: if server still has unacked Handshake packets while anti-amplification
        // budget was replenished by a client probe, `on_handshake_pto` already retransmitted them;
        // also re-trigger if handshake_done_to_send was lost (server handshake confirmation).
        if self.is_server && self.handshake_complete && !self.handshake_confirmed {
            self.handshake_done_to_send = true;
        }
        datagrams
    }

    /// Builds a `CONNECTION_CLOSE` packet encrypted at the highest currently available level
    /// (1-RTT if ready, else Handshake, else Initial).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_close_packet(
        &mut self,
        is_app: bool,
        error_code: u64,
        reason: &[u8],
        app_pn: u64,
        app_largest_acked: Option<u64>,
    ) -> Option<Vec<u8>> {
        let mut pt = Vec::with_capacity(reason.len() + 16);
        // RFC 9000 §10.2.3: Application close (0x1d) cannot be sent in Initial/Handshake packets.
        let use_app_level = self.app_keys.is_some();
        if is_app && use_app_level {
            frame::encode_connection_close_app(&mut pt, error_code, reason);
        } else {
            frame::encode_connection_close_transport(&mut pt, error_code, 0, reason);
        }
        let mut out = Vec::with_capacity(pt.len() + 64);
        if let Some(keys) = self.app_keys.as_ref() {
            packet::encrypt_short_packet(
                &mut out,
                self.peer_cid,
                app_pn,
                app_largest_acked,
                self.key_phase,
                &pt,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            Some(out)
        } else if let Some(keys) = self.handshake_keys.as_ref() {
            let pn = self.handshake_space.next_pn;
            self.handshake_space.next_pn += 1;
            encrypt_long_packet(
                &mut out,
                PacketType::Handshake,
                self.peer_cid,
                self.local_cid,
                pn,
                self.handshake_space.largest_acked,
                &pt,
                0,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            Some(out)
        } else if let Some(keys) = self.initial_keys.as_ref() {
            let pn = self.initial_space.next_pn;
            self.initial_space.next_pn += 1;
            encrypt_long_packet(
                &mut out,
                PacketType::Initial,
                self.peer_cid,
                self.local_cid,
                pn,
                self.initial_space.largest_acked,
                &pt,
                0,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            Some(out)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quic::packet::{LOCAL_CID_LEN, parse_packet_header};
    use crate::quic::tls::{default_client_tls_config, default_server_tls_config};

    fn run_lossy_handshake(seed: u64, loss_pct: u64) -> Result<usize, String> {
        let mut rng = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let mut drop_pkt = || -> bool {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            (rng % 100) < loss_pct
        };
        let init_dcid = ConnectionId::from_u64(0x1111_2222_3333_4444);
        let client_scid = ConnectionId::from_u64(0xAAAA_BBBB_CCCC_DDDD);
        let server_scid = init_dcid;
        let tp_cli = TransportParameters::default();
        let tp_srv = TransportParameters {
            original_destination_connection_id: Some(init_dcid),
            initial_source_connection_id: Some(server_scid),
            ..TransportParameters::default()
        };
        let mut cli = QuicCryptoEngine::new_client(
            client_scid,
            init_dcid,
            "localhost",
            default_client_tls_config(),
            &tp_cli,
        )
        .unwrap();
        let mut srv: Option<QuicCryptoEngine> = None;

        let mut now = Instant::now();
        let mut c2s: Vec<Vec<u8>> = cli.build_handshake_datagrams(now);
        let mut s2c: Vec<Vec<u8>> = Vec::new();

        for step in 0..100 {
            now += Duration::from_millis(80);
            // Deliver c2s
            for mut dg in std::mem::take(&mut c2s) {
                if drop_pkt() {
                    continue;
                }
                if srv.is_none() {
                    if let Some(h) = parse_packet_header(&dg, LOCAL_CID_LEN)
                        && h.pkt_type == PacketType::Initial
                        && dg.len() >= MIN_INITIAL_DATAGRAM_LEN
                    {
                        srv = Some(
                            QuicCryptoEngine::new_server(
                                server_scid,
                                h.scid,
                                h.dcid,
                                default_server_tls_config(),
                                &tp_srv,
                            )
                            .unwrap(),
                        );
                    } else {
                        continue;
                    }
                }
                let s = srv.as_mut().unwrap();
                s.record_udp_bytes_received(dg.len());
                let mut off = 0;
                while off < dg.len() {
                    if dg[off] == 0 {
                        break;
                    }
                    let Some(h) = parse_packet_header(&dg[off..], LOCAL_CID_LEN) else { break };
                    let end = off + h.total_len;
                    if matches!(h.pkt_type, PacketType::Initial | PacketType::Handshake) {
                        s.handle_handshake_packet(
                            &mut dg[off..end],
                            h.pkt_type,
                            h.scid,
                            h.pn_offset,
                            now,
                        )?;
                    }
                    off = end;
                }
                s2c.extend(s.build_handshake_datagrams(now));
            }
            // Deliver s2c
            for mut dg in std::mem::take(&mut s2c) {
                if drop_pkt() {
                    continue;
                }
                cli.record_udp_bytes_received(dg.len());
                let mut off = 0;
                while off < dg.len() {
                    if dg[off] == 0 {
                        break;
                    }
                    let Some(h) = parse_packet_header(&dg[off..], LOCAL_CID_LEN) else { break };
                    let end = off + h.total_len;
                    if matches!(h.pkt_type, PacketType::Initial | PacketType::Handshake) {
                        cli.handle_handshake_packet(
                            &mut dg[off..end],
                            h.pkt_type,
                            h.scid,
                            h.pn_offset,
                            now,
                        )?;
                    }
                    off = end;
                }
                c2s.extend(cli.build_handshake_datagrams(now));
            }
            if cli.handshake_complete && srv.as_ref().is_some_and(|s| s.handshake_complete) {
                return Ok(step);
            }
            // Trigger PTO if due
            if let Some(d) = cli.handshake_pto_deadline(None)
                && now >= d
            {
                c2s.extend(cli.on_handshake_pto(now));
            }
            if let Some(s) = srv.as_mut()
                && let Some(d) = s.handshake_pto_deadline(None)
                && now >= d
            {
                s2c.extend(s.on_handshake_pto(now));
            }
        }
        Err(format!(
            "seed={seed} stalled: cli(complete={}, peer_cid_upd={}, init_keys={}, hs_keys={}, init_inf={}, hs_inf={}, init_recv={}, hs_recv={}, init_send={}/{}, hs_send={}/{}, init_lrecv={:?}) srv={:?}",
            cli.handshake_complete,
            cli.peer_cid_updated,
            cli.initial_keys.is_some(),
            cli.handshake_keys.is_some(),
            cli.initial_space.inflight.len(),
            cli.handshake_space.inflight.len(),
            cli.initial_recv.next_offset,
            cli.handshake_recv.next_offset,
            cli.initial_space.crypto_sent_offset,
            cli.initial_space.crypto_send_buf.len(),
            cli.handshake_space.crypto_sent_offset,
            cli.handshake_space.crypto_send_buf.len(),
            cli.initial_space.largest_recv_pn,
            srv.as_ref().map(|s| (
                s.handshake_complete,
                s.address_validated,
                s.anti_amplification_budget(),
                s.initial_keys.is_some(),
                s.handshake_keys.is_some(),
                s.initial_recv.next_offset,
                s.initial_space.largest_recv_pn,
                s.initial_space.crypto_sent_offset,
                s.initial_space.crypto_send_buf.len(),
                s.handshake_space.crypto_sent_offset,
                s.handshake_space.crypto_send_buf.len(),
            ))
        ))
    }

    #[test]
    fn lossy_handshake_recovers_under_30pct_random_loss() {
        for seed in 1..=200 {
            if let Err(e) = run_lossy_handshake(seed, 30) {
                panic!("handshake failed under 30% loss: {e}");
            }
        }
    }

    #[test]
    fn targeted_single_packet_drop_always_recovers() {
        // Deterministically drop each of the first 12 datagrams (covering multi-packet PQ
        // ClientHello Initial chunk #2, ServerHello Initial chunk #2, and Server/Client Handshake).
        for drop_idx in 0..12usize {
            let init_dcid = ConnectionId::from_u64(0x1111_2222_3333_4444);
            let client_scid = ConnectionId::from_u64(0xAAAA_BBBB_CCCC_DDDD);
            let server_scid = init_dcid;
            let tp_cli = TransportParameters::default();
            let tp_srv = TransportParameters {
                original_destination_connection_id: Some(init_dcid),
                initial_source_connection_id: Some(server_scid),
                ..TransportParameters::default()
            };
            let mut cli = QuicCryptoEngine::new_client(
                client_scid,
                init_dcid,
                "localhost",
                default_client_tls_config(),
                &tp_cli,
            )
            .unwrap();
            let mut srv: Option<QuicCryptoEngine> = None;
            let mut now = Instant::now();
            let mut c2s = cli.build_handshake_datagrams(now);
            let mut s2c: Vec<Vec<u8>> = Vec::new();
            let mut seen = 0usize;
            let mut done = false;

            for _ in 0..40 {
                now += Duration::from_millis(80);
                for mut dg in std::mem::take(&mut c2s) {
                    let cur = seen;
                    seen += 1;
                    if cur == drop_idx {
                        continue;
                    }
                    if srv.is_none() {
                        if let Some(h) = parse_packet_header(&dg, LOCAL_CID_LEN)
                            && h.pkt_type == PacketType::Initial
                            && dg.len() >= MIN_INITIAL_DATAGRAM_LEN
                        {
                            srv = Some(
                                QuicCryptoEngine::new_server(
                                    server_scid,
                                    h.scid,
                                    h.dcid,
                                    default_server_tls_config(),
                                    &tp_srv,
                                )
                                .unwrap(),
                            );
                        } else {
                            continue;
                        }
                    }
                    let s = srv.as_mut().unwrap();
                    s.record_udp_bytes_received(dg.len());
                    let mut off = 0;
                    while off < dg.len() && dg[off] != 0 {
                        let Some(h) = parse_packet_header(&dg[off..], LOCAL_CID_LEN) else { break };
                        let end = off + h.total_len;
                        if matches!(h.pkt_type, PacketType::Initial | PacketType::Handshake) {
                            s.handle_handshake_packet(
                                &mut dg[off..end],
                                h.pkt_type,
                                h.scid,
                                h.pn_offset,
                                now,
                            )
                            .unwrap();
                        }
                        off = end;
                    }
                    s2c.extend(s.build_handshake_datagrams(now));
                }
                for mut dg in std::mem::take(&mut s2c) {
                    let cur = seen;
                    seen += 1;
                    if cur == drop_idx {
                        continue;
                    }
                    cli.record_udp_bytes_received(dg.len());
                    let mut off = 0;
                    while off < dg.len() && dg[off] != 0 {
                        let Some(h) = parse_packet_header(&dg[off..], LOCAL_CID_LEN) else { break };
                        let end = off + h.total_len;
                        if matches!(h.pkt_type, PacketType::Initial | PacketType::Handshake) {
                            cli.handle_handshake_packet(
                                &mut dg[off..end],
                                h.pkt_type,
                                h.scid,
                                h.pn_offset,
                                now,
                            )
                            .unwrap();
                        }
                        off = end;
                    }
                    c2s.extend(cli.build_handshake_datagrams(now));
                }
                if cli.handshake_complete && srv.as_ref().is_some_and(|s| s.handshake_complete) {
                    done = true;
                    break;
                }
                if let Some(d) = cli.handshake_pto_deadline(None)
                    && now >= d
                {
                    c2s.extend(cli.on_handshake_pto(now));
                }
                if let Some(s) = srv.as_mut()
                    && let Some(d) = s.handshake_pto_deadline(None)
                    && now >= d
                {
                    s2c.extend(s.on_handshake_pto(now));
                }
            }
            assert!(done, "handshake failed when dropping datagram #{drop_idx}");
        }
    }

    #[test]
    fn tls_released_after_confirmation_and_1rtt_key_phase_rotation_works() {
        let init_dcid = ConnectionId::from_u64(0x1111_2222_3333_4444);
        let client_scid = ConnectionId::from_u64(0xAAAA_BBBB_CCCC_DDDD);
        let server_scid = init_dcid;
        let tp_cli = TransportParameters::default();
        let tp_srv = TransportParameters {
            original_destination_connection_id: Some(init_dcid),
            initial_source_connection_id: Some(server_scid),
            ..TransportParameters::default()
        };
        let mut cli = QuicCryptoEngine::new_client(
            client_scid,
            init_dcid,
            "localhost",
            default_client_tls_config(),
            &tp_cli,
        )
        .unwrap();
        let mut srv: Option<QuicCryptoEngine> = None;
        let mut now = Instant::now();
        let mut c2s = cli.build_handshake_datagrams(now);
        let mut s2c: Vec<Vec<u8>> = Vec::new();

        for _ in 0..20 {
            now += Duration::from_millis(20);
            for mut dg in std::mem::take(&mut c2s) {
                let mut off = 0;
                while off < dg.len() && dg[off] != 0 {
                    let Some(h) = parse_packet_header(&dg[off..], LOCAL_CID_LEN) else { break };
                    let end = off + h.total_len;
                    if srv.is_none() && h.pkt_type == PacketType::Initial {
                        srv = Some(
                            QuicCryptoEngine::new_server(
                                server_scid,
                                h.scid,
                                h.dcid,
                                default_server_tls_config(),
                                &tp_srv,
                            )
                            .unwrap(),
                        );
                    }
                    if let Some(s) = srv.as_mut() {
                        if off == 0 {
                            s.record_udp_bytes_received(dg.len());
                        }
                        if matches!(h.pkt_type, PacketType::Initial | PacketType::Handshake) {
                            s.handle_handshake_packet(
                                &mut dg[off..end],
                                h.pkt_type,
                                h.scid,
                                h.pn_offset,
                                now,
                            )
                            .unwrap();
                        }
                    }
                    off = end;
                }
                if let Some(s) = srv.as_mut() {
                    s2c.extend(s.build_handshake_datagrams(now));
                }
            }
            for mut dg in std::mem::take(&mut s2c) {
                let mut off = 0;
                while off < dg.len() && dg[off] != 0 {
                    let Some(h) = parse_packet_header(&dg[off..], LOCAL_CID_LEN) else { break };
                    let end = off + h.total_len;
                    if matches!(h.pkt_type, PacketType::Initial | PacketType::Handshake) {
                        cli.handle_handshake_packet(
                            &mut dg[off..end],
                            h.pkt_type,
                            h.scid,
                            h.pn_offset,
                            now,
                        )
                        .unwrap();
                    }
                    off = end;
                }
                c2s.extend(cli.build_handshake_datagrams(now));
            }
            if cli.handshake_complete && srv.as_ref().is_some_and(|s| s.handshake_complete) {
                break;
            }
        }
        let mut srv = srv.expect("server initialized");
        assert!(cli.handshake_complete && srv.handshake_complete);
        assert!(srv.handshake_done_to_send);

        // Confirm handshake on client (upon receiving HANDSHAKE_DONE) and on server (upon ACK).
        cli.on_handshake_done();
        srv.on_handshake_done_acked();
        assert!(!cli.has_tls_state(), "client must release QuicTlsConn after confirmation");
        assert!(!srv.has_tls_state(), "server must release QuicTlsConn after HANDSHAKE_DONE ACK");

        // Rotate 1-RTT Key Phase (RFC 9001 §6) AFTER tls is None on both peers.
        assert!(!cli.key_phase && !srv.key_phase);
        let next_cli = cli.next_app_secrets.as_mut().expect("next_app_secrets").next_packet_keys();
        cli.app_keys.as_mut().unwrap().local.packet = next_cli.local;
        cli.app_keys.as_mut().unwrap().remote.packet = next_cli.remote;
        cli.key_phase = !cli.key_phase;
        assert!(cli.key_phase);

        let mut pkt = Vec::new();
        let keys = cli.app_keys.as_ref().unwrap();
        packet::encrypt_short_packet(
            &mut pkt,
            cli.peer_cid,
            10,
            Some(9),
            cli.key_phase,
            b"phase-1-hello",
            keys.local.packet.as_ref(),
            keys.local.header.as_ref(),
        );
        let (pn, range) = srv
            .decrypt_short_in_place(&mut pkt, 1 + LOCAL_CID_LEN, Some(9))
            .expect("server decrypt phase 1");
        assert_eq!(pn, 10);
        assert_eq!(&pkt[range], b"phase-1-hello");
        assert!(srv.key_phase, "server must rotate to remote key phase 1 without QuicTlsConn");

        // Server replies under the rotated key phase and client decrypts cleanly.
        let mut reply = Vec::new();
        let skeys = srv.app_keys.as_ref().unwrap();
        packet::encrypt_short_packet(
            &mut reply,
            srv.peer_cid,
            20,
            Some(19),
            srv.key_phase,
            b"phase-1-reply",
            skeys.local.packet.as_ref(),
            skeys.local.header.as_ref(),
        );
        let (rpn, rrange) = cli
            .decrypt_short_in_place(&mut reply, 1 + LOCAL_CID_LEN, Some(19))
            .expect("client decrypt phase 1 reply");
        assert_eq!(rpn, 20);
        assert_eq!(&reply[rrange], b"phase-1-reply");
    }
}
