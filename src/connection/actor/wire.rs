use std::io;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::Bytes;

use super::ConnectionActor;
use crate::connection::handle::validate_close_reason;
use crate::connection::pmtu::PmtuState;
use crate::protocol::{Frame, MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN, Packet, PacketHeader};
use crate::quic::frame as qframe;
use crate::quic::packet as qpkt;
use crate::udp_batch::{BatchSendItem, UDP_TX_BATCH_MAX, try_send_batch};

/// Maximum single ACK frame wire size.
pub(super) const MAX_ACK_WIRE_LEN: usize = 1200;

/// Conservative 1-RTT overhead (Short Header 11B + Stream Frame header ~8B + 16B AEAD Tag = 35B).
pub(super) const QUIC_1RTT_OVERHEAD: usize = 35;

/// Worst-case QUIC 1-RTT Short Header (1B flags + 8B DCID + 4B PN) + 16B AEAD tag = 29B.
pub(super) const QUIC_1RTT_HDR_AND_TAG_MAX: usize = 1 + 8 + 4 + 16;

/// Returns the maximum QUIC 1-RTT plaintext frame budget that fits within the current PMTU
/// (`chunk_size + QUIC_1RTT_OVERHEAD`, capped at `MAX_DATAGRAM_SIZE`) after adding Short Header
/// and 16B AEAD tag.
#[inline]
pub(super) fn max_1rtt_frames_budget(chunk_size: usize) -> usize {
    (chunk_size + QUIC_1RTT_OVERHEAD)
        .min(MAX_DATAGRAM_SIZE)
        .saturating_sub(QUIC_1RTT_HDR_AND_TAG_MAX)
}

#[cfg(unix)]
#[inline]
fn is_emsgsize(err: &io::Error) -> bool {
    err.raw_os_error() == Some(libc::EMSGSIZE)
}

#[cfg(not(unix))]
#[inline]
fn is_emsgsize(_err: &io::Error) -> bool {
    false
}

/// Encodes an internal Spate [`Frame`] into standard RFC 9000 QUIC v1 wire bytes in `out`.
pub(super) fn encode_frame_quic(frame: &Frame, include_stream_len: bool, out: &mut Vec<u8>) {
    match frame {
        Frame::Stream { stream_id, offset, data } => {
            let fin = data.is_empty();
            qframe::encode_stream(out, *stream_id, *offset, data, fin, include_stream_len);
        },
        Frame::MaxData { max_offset } => qframe::encode_max_data(out, *max_offset),
        Frame::MaxStreamData { stream_id, max_offset } => {
            qframe::encode_max_stream_data(out, *stream_id, *max_offset);
        },
        Frame::StopSending { stream_id } => qframe::encode_stop_sending(out, *stream_id, 0),
        Frame::WindowProbe { stream_id } => {
            // Stream 0 is a valid RFC 9000 §2.1 client-initiated bidirectional stream ID; always
            // emit STREAM_DATA_BLOCKED so stream 0 receives MAX_STREAM_DATA as well as MAX_DATA.
            qframe::encode_stream_data_blocked(out, *stream_id, 0);
        },
        Frame::ConnectionClose { error_code, reason } => {
            qframe::encode_connection_close_app(out, u64::from(*error_code), reason);
        },
        Frame::PmtuProbe { padding } => {
            qframe::encode_ping(out);
            let pad = (*padding as usize).min(MAX_DATAGRAM_SIZE.saturating_sub(out.len() + 32));
            out.resize(out.len() + pad, 0);
        },
        Frame::Ack { largest_acked, ack_delay_us, first_range, ranges, .. } => {
            qframe::encode_ack(out, *largest_acked, *ack_delay_us, *first_range, ranges);
        },
        Frame::FecParity { .. } => {
            // Non-standard FEC frames are never emitted on standard QUIC v1 wire.
        },
    }
}

impl ConnectionActor {
    #[inline]
    pub(super) fn record_transport_send_error(&mut self, err: &io::Error) {
        if self.is_connected
            && matches!(err.kind(), io::ErrorKind::ConnectionRefused)
            && self.metrics.pkts_recv.load(Ordering::Relaxed) > 0
        {
            let kind = err.kind();
            self.fatal_transport_error = Some(kind);
            if !self.own_socket {
                let _ = self.recv_error.set(kind);
                self.recv_error_notify.notify_one();
            }
        }
    }

    /// Sends all pending Initial / Handshake QUIC datagrams produced by `self.quic`.
    pub(super) async fn flush_handshake_datagrams(&mut self, now: Instant) {
        let datagrams = self.quic.build_handshake_datagrams(now);
        for dg in datagrams {
            self.send_slice_raw(&dg, now, true).await;
        }
    }

    /// Sends a single 1-RTT packet carrying `PATH_CHALLENGE` (used right after client migration).
    pub(super) async fn send_path_challenge(&mut self, token: [u8; 8], now: Instant) {
        if !self.quic.has_app_keys() {
            return;
        }
        let pn = self.reliability.alloc_pn();
        let mut wire = std::mem::take(&mut self.wire_scratch);
        wire.clear();
        let (start, pn_off, pn_len) = qpkt::begin_short_packet(
            &mut wire,
            self.quic.peer_cid,
            pn,
            self.reliability.largest_acked_pn_opt(),
            self.quic.key_phase,
        );
        qframe::encode_path_challenge(&mut wire, token);
        if let Some(keys) = self.quic.app_keys.as_ref() {
            qpkt::seal_short_packet_in_place(
                &mut wire,
                start,
                pn_off,
                pn_len,
                pn,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            self.send_slice_raw(&wire, now, true).await;
        }
        self.wire_scratch = wire;
    }

    /// Sends one or more `MAX_STREAMS` (0x12 / 0x13) frames in a single 1-RTT packet.
    pub(super) async fn send_max_streams_frames(&mut self, updates: &[(bool, u64)], now: Instant) {
        if !self.quic.has_app_keys() || updates.is_empty() {
            return;
        }
        let pn = self.reliability.alloc_pn();
        let mut wire = std::mem::take(&mut self.wire_scratch);
        wire.clear();
        let (start, pn_off, pn_len) = qpkt::begin_short_packet(
            &mut wire,
            self.quic.peer_cid,
            pn,
            self.reliability.largest_acked_pn_opt(),
            self.quic.key_phase,
        );
        for &(bidi, limit) in updates {
            qframe::encode_max_streams(&mut wire, bidi, limit);
        }
        if let Some(keys) = self.quic.app_keys.as_ref() {
            qpkt::seal_short_packet_in_place(
                &mut wire,
                start,
                pn_off,
                pn_len,
                pn,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            self.send_slice_raw(&wire, now, true).await;
        }
        self.wire_scratch = wire;
    }

    pub(super) async fn emit_control_batch(&mut self, frames: Vec<Frame>, now: Instant) {
        if !self.quic.has_app_keys() {
            self.reliability.recycle_frame_vec(frames);
            return;
        }
        let pn = self.reliability.alloc_pn();
        if self.filter_allows_pkt(pn, &frames) {
            let mut wire = std::mem::take(&mut self.wire_scratch);
            wire.clear();
            let (start, pn_off, pn_len) = qpkt::begin_short_packet(
                &mut wire,
                self.quic.peer_cid,
                pn,
                self.reliability.largest_acked_pn_opt(),
                self.quic.key_phase,
            );
            for ctrl in &frames {
                encode_frame_quic(ctrl, true, &mut wire);
            }
            if let Some(keys) = self.quic.app_keys.as_ref() {
                qpkt::seal_short_packet_in_place(
                    &mut wire,
                    start,
                    pn_off,
                    pn_len,
                    pn,
                    keys.local.packet.as_ref(),
                    keys.local.header.as_ref(),
                );
                self.send_slice_raw(&wire, now, true).await;
            }
            self.wire_scratch = wire;
        }
        self.reliability.on_packet_sent(pn, now, frames);
    }

    pub(super) async fn send_batch_wire(&mut self, items: &[BatchSendItem<'_>]) -> (u64, u64) {
        let mut idx = 0usize;
        let total = items.len();
        let (mut pkts_sent, mut bytes_sent) = (0u64, 0u64);
        while idx < total {
            let n_rem = (total - idx).min(UDP_TX_BATCH_MAX);
            match try_send_batch(
                &self.socket,
                &self.peer_sockaddr,
                self.is_connected,
                &items[idx..idx + n_rem],
            ) {
                Ok(n) if n > 0 => {
                    for item in &items[idx..idx + n] {
                        pkts_sent += 1;
                        bytes_sent += item.0.len() as u64;
                    }
                    idx += n;
                },
                Ok(_) => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if self.socket.writable().await.is_err() {
                        break;
                    }
                },
                Err(e) => {
                    self.record_transport_send_error(&e);
                    break;
                },
            }
        }
        (pkts_sent, bytes_sent)
    }

    pub(super) async fn emit_single_frame(&mut self, frame: Frame, now: Instant, count_retx: bool) {
        if !self.quic.has_app_keys() {
            return;
        }
        if count_retx {
            self.metrics.retx.fetch_add(1, Ordering::Relaxed);
        }
        let mut frames = self.reliability.frame_vec();
        frames.push(frame);
        let pn = self.reliability.alloc_pn();
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        self.send_raw_packet_with_activity(&pkt, now, false).await;
        self.reliability.on_packet_sent(pn, now, pkt.frames);
    }

    #[cold]
    #[inline(never)]
    pub(super) async fn send_close_packet(
        &mut self,
        error_code: u16,
        reason: Bytes,
        now: Instant,
    ) -> io::Result<()> {
        validate_close_reason(&reason)?;
        let pn = self.reliability.alloc_pn();
        let pkt = Packet {
            header: PacketHeader { cid: self.cid, pn },
            frames: vec![Frame::ConnectionClose { error_code, reason: reason.clone() }],
        };
        if self.config.outbound_filter.as_ref().is_some_and(|f| !f(&pkt, self.peer_addr)) {
            return Ok(());
        }
        drop(pkt);
        let Some(wire) = self.quic.build_close_packet(
            true,
            u64::from(error_code),
            &reason,
            pn,
            self.reliability.largest_acked_pn_opt(),
        ) else {
            return Ok(());
        };
        if self.is_connected {
            self.socket.send(&wire).await?;
        } else {
            self.socket.send_to(&wire, self.peer_addr).await?;
        }
        self.record_wire_sent(wire.len(), now, true);
        // Send 2 non-blocking redundant copies so single-packet WAN loss (e.g. 5–20%) does not
        // strand the peer waiting for idle/close timeout after an immediate actor shutdown.
        for _ in 0..2 {
            let res = if self.is_connected {
                self.socket.try_send(&wire)
            } else {
                self.socket.try_send_to(&wire, self.peer_addr)
            };
            if res.is_ok() {
                self.record_wire_sent(wire.len(), now, true);
            } else {
                break;
            }
        }
        Ok(())
    }

    /// Sends a transport-level `CONNECTION_CLOSE (0x1c)` (used for TLS / protocol errors).
    #[cold]
    pub(super) async fn send_transport_close(
        &mut self,
        error_code: u64,
        reason: &[u8],
        now: Instant,
    ) {
        let pn = self.reliability.alloc_pn();
        if let Some(wire) = self.quic.build_close_packet(
            false,
            error_code,
            reason,
            pn,
            self.reliability.largest_acked_pn_opt(),
        ) {
            self.send_slice_raw(&wire, now, false).await;
        }
    }

    pub(super) async fn flush_pending_acks(&mut self, now: Instant) {
        if !self.quic.has_app_keys() {
            return;
        }
        let has_extra_quic =
            self.quic.handshake_done_to_send || !self.pending_path_responses.is_empty();
        if !self.reliability.has_pending_acks() && !has_extra_quic {
            return;
        }
        let max_udp = (self.pmtu.chunk_size + QUIC_1RTT_OVERHEAD)
            .clamp(qpkt::MIN_INITIAL_DATAGRAM_LEN, MAX_DATAGRAM_SIZE);
        let max_payload = max_udp.saturating_sub(QUIC_1RTT_HDR_AND_TAG_MAX);
        let max_ack = max_payload.min(MAX_ACK_WIRE_LEN);
        let mut wire = std::mem::take(&mut self.wire_scratch);
        wire.clear();
        let pn = self.reliability.alloc_pn();
        let (start, pn_off, pn_len) = qpkt::begin_short_packet(
            &mut wire,
            self.quic.peer_cid,
            pn,
            self.reliability.largest_acked_pn_opt(),
            self.quic.key_phase,
        );
        let wrote_ack =
            self.reliability.encode_quic_ack(now, max_ack, self.local_ack_delay_exp, &mut wire);
        let mut ack_eliciting = false;
        let mut wrote_handshake_done = false;
        if self.quic.handshake_done_to_send {
            qframe::encode_handshake_done(&mut wire);
            self.quic.handshake_done_to_send = false;
            wrote_handshake_done = true;
            ack_eliciting = true;
        }
        while let Some(token) = self.pending_path_responses.pop() {
            qframe::encode_path_response(&mut wire, token);
            ack_eliciting = true;
        }
        let mut reliable_ctrl = self.reliability.frame_vec();
        let max_pt_end = max_udp.saturating_sub(16);
        while max_pt_end.saturating_sub(wire.len()) >= 20
            && let Some(ctrl) = self.pop_pending_control_frame()
        {
            encode_frame_quic(&ctrl, true, &mut wire);
            if ctrl.is_ack_eliciting() {
                reliable_ctrl.push(ctrl);
                ack_eliciting = true;
            }
        }
        if !wrote_ack && !ack_eliciting {
            self.wire_scratch = wire;
            self.reliability.recycle_frame_vec(reliable_ctrl);
            return;
        }
        let mut wire_len = wire.len() + 16;
        if self.filter_allows_pkt(pn, &reliable_ctrl)
            && let Some(keys) = self.quic.app_keys.as_ref()
        {
            wire_len = qpkt::seal_short_packet_in_place(
                &mut wire,
                start,
                pn_off,
                pn_len,
                pn,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            self.send_slice_raw(&wire, now, ack_eliciting).await;
        }
        self.wire_scratch = wire;
        if !reliable_ctrl.is_empty() || wrote_handshake_done {
            self.reliability.insert_inflight_with_handshake_done(
                pn,
                now,
                wire_len,
                (reliable_ctrl, wrote_handshake_done),
            );
            self.sync_inflight_bytes();
        } else {
            self.reliability.recycle_frame_vec(reliable_ctrl);
        }
    }

    /// Emits an isolated standard QUIC DPLPMTUD probe (`PING + PADDING`) if eligible.
    pub(super) async fn maybe_send_pmtu_probe(&mut self, now: Instant) {
        if !self.quic.has_app_keys() {
            return;
        }
        let Some(target) =
            self.pmtu.next_target(self.reliability.loss_ewma, self.reliability.is_congested())
        else {
            return;
        };
        if self.reliability.cwnd_bytes() < target {
            return;
        }
        let padding = PmtuState::probe_padding_for(target);
        let pn = self.reliability.alloc_pn();
        let frame = Frame::PmtuProbe { padding };
        if !self.filter_allows_pkt(pn, std::slice::from_ref(&frame)) {
            self.pmtu.record_probe_sent(pn, target, now);
            return;
        }
        let target_total = (PACKET_HEADER_LEN + 3 + padding as usize).min(MAX_DATAGRAM_SIZE);
        let mut wire = std::mem::take(&mut self.wire_scratch);
        wire.clear();
        let (start, pn_off, pn_len) = qpkt::begin_short_packet(
            &mut wire,
            self.quic.peer_cid,
            pn,
            self.reliability.largest_acked_pn_opt(),
            self.quic.key_phase,
        );
        qframe::encode_ping(&mut wire);
        let pad_target = target_total.saturating_sub(16);
        if wire.len() < pad_target {
            wire.resize(pad_target, 0);
        }
        if let Some(keys) = self.quic.app_keys.as_ref() {
            qpkt::seal_short_packet_in_place(
                &mut wire,
                start,
                pn_off,
                pn_len,
                pn,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            let total = wire.len();
            let res = if self.is_connected {
                self.socket.try_send(&wire)
            } else {
                self.socket.try_send_to(&wire, self.peer_addr)
            };
            match res {
                Ok(_) => {
                    self.record_wire_sent(total, now, false);
                    self.pmtu.record_probe_sent(pn, target, now);
                },
                Err(ref e) if is_emsgsize(e) => {
                    self.pmtu.on_emsgsize(target);
                },
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    let res2 = if self.is_connected {
                        self.socket.send(&wire).await
                    } else {
                        self.socket.send_to(&wire, self.peer_addr).await
                    };
                    match res2 {
                        Ok(_) => {
                            self.record_wire_sent(total, now, false);
                            self.pmtu.record_probe_sent(pn, target, now);
                        },
                        Err(ref e2) if is_emsgsize(e2) => self.pmtu.on_emsgsize(target),
                        Err(e2) => self.record_transport_send_error(&e2),
                    }
                },
                Err(e) => self.record_transport_send_error(&e),
            }
        }
        self.wire_scratch = wire;
    }

    pub(super) async fn send_raw_packet_with_activity(
        &mut self,
        pkt: &Packet,
        now: Instant,
        refresh_activity: bool,
    ) {
        if !self.quic.has_app_keys() {
            return;
        }
        if self.config.outbound_filter.as_ref().is_some_and(|f| !f(pkt, self.peer_addr)) {
            return;
        }
        let pn = pkt.header.pn;
        let mut wire = std::mem::take(&mut self.wire_scratch);
        wire.clear();
        let (start, pn_off, pn_len) = qpkt::begin_short_packet(
            &mut wire,
            self.quic.peer_cid,
            pn,
            self.reliability.largest_acked_pn_opt(),
            self.quic.key_phase,
        );
        let last_idx = pkt.frames.len().saturating_sub(1);
        for (idx, f) in pkt.frames.iter().enumerate() {
            encode_frame_quic(f, idx != last_idx, &mut wire);
        }
        if let Some(keys) = self.quic.app_keys.as_ref() {
            qpkt::seal_short_packet_in_place(
                &mut wire,
                start,
                pn_off,
                pn_len,
                pn,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            self.send_slice_raw(&wire, now, refresh_activity).await;
        }
        self.wire_scratch = wire;
    }

    fn record_wire_sent(&mut self, wire_len: usize, now: Instant, refresh_activity: bool) {
        if refresh_activity {
            self.last_activity = now;
        }
        let pacing = self.pacing_params();
        self.pacer.on_sent(now, wire_len, pacing);
        self.metrics.pkts_sent.fetch_add(1, Ordering::Relaxed);
        self.metrics.bytes_sent.fetch_add(wire_len as u64, Ordering::Relaxed);
    }

    pub(super) fn filter_allows_pkt(&mut self, pn: u64, head: &[Frame]) -> bool {
        if self.config.outbound_filter.is_none() {
            return true;
        }
        let mut frames = self.reliability.frame_vec();
        frames.extend_from_slice(head);
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        let ok = self.config.outbound_filter.as_ref().is_none_or(|f| f(&pkt, self.peer_addr));
        self.reliability.recycle_frame_vec(pkt.frames);
        ok
    }

    pub(super) async fn send_slice_raw(
        &mut self,
        wire: &[u8],
        now: Instant,
        refresh_activity: bool,
    ) {
        let res = if self.is_connected {
            self.socket.try_send(wire)
        } else {
            self.socket.try_send_to(wire, self.peer_addr)
        };
        let send_res = match res {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if self.is_connected {
                    self.socket.send(wire).await.map(|_| ())
                } else {
                    self.socket.send_to(wire, self.peer_addr).await.map(|_| ())
                }
            },
            Err(e) => Err(e),
        };
        match send_res {
            Ok(()) => self.record_wire_sent(wire.len(), now, refresh_activity),
            Err(e) => self.record_transport_send_error(&e),
        }
    }
}
