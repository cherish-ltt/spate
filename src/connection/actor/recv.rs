use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::Bytes;
use socket2::SockAddr;

use super::{CloseInfo, ConnectionActor};
use crate::budget::{RECV_CONN_FLOOR, RECV_STREAM_FLOOR};
use crate::connection::reliability::AckInput;
use crate::endpoint::{
    BatchPool, InboundDatagram, OWN_SOCKET_IDX, PktBatch, drain_slab_burst, recycle_pkt_batch,
    take_pkt_batch,
};
use crate::protocol::AckRange;
use crate::quic::frame as qframe;
use crate::quic::packet::{self as qpkt, LOCAL_CID_LEN, PacketType};

impl ConnectionActor {
    pub(super) async fn handle_pkt_batch(
        &mut self,
        batch: PktBatch,
        ack_timer_armed: &mut bool,
    ) -> bool {
        let mut eof_streams = std::mem::take(&mut self.eof_scratch);
        eof_streams.clear();
        let prev_conn_ooo = self.conn_ooo_bytes;
        let (mut saw_dup_data, mut saw_ack, mut saw_pn_ooo, mut pending, mut handled) =
            (false, false, false, Some(batch), 0usize);
        let mut peer_close = None;
        let mut tls_fail: Option<(u64, String)> = None;
        let (mut recv_pkts, mut recv_bytes) = (0u64, 0u64);
        let now = Instant::now();
        while handled < 128
            && let Some(mut batch) = pending.take().or_else(|| self.pkt_rx.try_recv().ok())
        {
            for inbound in batch.drain(..) {
                let (dup_data, ack, pn_ooo, valid, tls_err) =
                    self.handle_incoming_datagram(inbound, &mut eof_streams, &mut peer_close, now);
                recv_pkts += u64::from(valid > 0);
                recv_bytes += valid as u64;
                saw_dup_data |= dup_data;
                saw_ack |= ack;
                saw_pn_ooo |= pn_ooo;
                handled += 1;
                if let Some(err) = tls_err {
                    tls_fail = Some(err);
                    break;
                }
                if peer_close.is_some() {
                    break;
                }
            }
            if !self.own_socket {
                recycle_pkt_batch(&self.batch_pool, batch);
            } else {
                recycle_pkt_batch(&BatchPool::default(), batch);
            }
            if peer_close.is_some() || tls_fail.is_some() {
                break;
            }
        }
        if recv_pkts > 0 {
            self.metrics.pkts_recv.fetch_add(recv_pkts, Ordering::Relaxed);
            self.metrics.bytes_recv.fetch_add(recv_bytes, Ordering::Relaxed);
        }
        if let Some((code, msg)) = tls_fail {
            self.send_transport_close(code, msg.as_bytes(), now).await;
            self.fail_handshake(io::Error::new(io::ErrorKind::InvalidData, msg.clone()));
            self.terminate_actor(CloseInfo::Local {
                error_code: code.min(u64::from(u16::MAX)) as u16,
                reason: Bytes::from(msg),
            });
            return true;
        }
        if let Some(info) = peer_close {
            if saw_ack {
                self.sync_reliability_metrics();
            }
            let err_msg = match &info {
                CloseInfo::Peer { error_code, reason } => {
                    format!(
                        "peer closed connection (code={error_code}): {}",
                        String::from_utf8_lossy(reason)
                    )
                },
                _ => "connection closed during handshake".to_owned(),
            };
            self.fail_handshake(io::Error::new(io::ErrorKind::ConnectionAborted, err_msg));
            self.terminate_actor(info);
            return true;
        }

        // Flush any newly generated Initial / Handshake packets immediately.
        self.flush_handshake_datagrams(now).await;
        // Apply peer transport parameters & notify handshake completion once 1-RTT is ready.
        self.maybe_complete_handshake(now).await;

        if saw_ack {
            self.finish_batch_acks(now).await;
        }
        if self.sent_max_data > 0 {
            self.maybe_sync_budget_activity();
        }
        let ooo_opened = prev_conn_ooo == 0 && self.conn_ooo_bytes > 0;
        let ooo_closed = prev_conn_ooo > 0 && self.conn_ooo_bytes == 0;
        let ack_thresh = self.effective_ack_batch_threshold(saw_pn_ooo);
        // Note: `conn_bytes_recvd` is only used to lower the initial ACK threshold during
        // active data reception, so pure handshake packets without stream data still respect
        // `ack_delay`.
        if !eof_streams.is_empty()
            || ooo_opened
            || ooo_closed
            || saw_dup_data
            || self.quic.handshake_done_to_send
            || !self.pending_path_responses.is_empty()
            || self.reliability.pending_ack_count() >= ack_thresh
        {
            self.flush_pending_acks(now).await;
            *ack_timer_armed = false;
        }
        for &sid in &eof_streams {
            self.retire_if_done(sid);
        }
        eof_streams.clear();
        self.eof_scratch = eof_streams;
        self.flush_control_frames(now).await;
        self.sync_reliability_metrics();
        self.maybe_notify_flush_waiters();
        false
    }

    #[inline]
    fn effective_ack_batch_threshold(&self, saw_pn_ooo: bool) -> usize {
        let base = self.config.ack_batch_threshold.max(1);
        if saw_pn_ooo {
            return base.min(2);
        }
        if self.conn_ooo_bytes > 0 {
            return base;
        }
        if self.conn_bytes_recvd > 0 && self.conn_bytes_recvd < 256 * 1024 {
            return base.min(2);
        }
        if self.recv_conn_window >= 8 * 1024 * 1024 { base.max(16) } else { base }
    }

    pub(super) fn collect_own_batch(&mut self, src_addr: SocketAddr) -> PktBatch {
        let local_cid = self.quic.local_cid;
        let socket = self.socket.clone();
        let connected = self.is_connected;
        let mut batch = take_pkt_batch(&self.batch_pool);
        drain_slab_burst(
            &socket,
            &mut self.recv_rx,
            connected.then_some(self.peer_addr),
            src_addr,
            |addr, dg| {
                if let Some((dcid, _)) = qpkt::peek_demux_header(&dg)
                    && dcid == local_cid
                {
                    batch.push(InboundDatagram {
                        src_addr: addr,
                        socket_idx: OWN_SOCKET_IDX,
                        connected,
                        datagram: dg,
                    });
                }
            },
        );
        batch
    }

    fn update_peer_route(&mut self, socket_idx: u8, connected: bool, src_addr: SocketAddr) {
        if !self.own_socket {
            if socket_idx != self.cur_socket_idx
                && let Some(Some(sock)) = self.listen_sockets.get(socket_idx as usize)
            {
                self.socket = sock.clone();
                self.cur_socket_idx = socket_idx;
            }
            self.is_connected = connected;
        }
        if src_addr != self.peer_addr {
            let old_addr = self.peer_addr;
            self.peer_addr = src_addr;
            self.peer_sockaddr = SockAddr::from(src_addr);
            let _ = self.peer_addr_tx.send(src_addr);
            self.metrics.migrations.fetch_add(1, Ordering::Relaxed);
            self.reset_pmtu();
            if self.is_server && self.config.log_migrations {
                println!("Client migration detected! CID={} {old_addr} -> {src_addr}", self.cid);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn retire_quic_ack(
        &mut self,
        largest_acked: u64,
        ack_delay_encoded: u64,
        first_range: u64,
        ranges: &[AckRange],
        now: Instant,
    ) {
        let ack_delay_us =
            ack_delay_encoded.checked_shl(u32::from(self.peer_ack_delay_exp)).unwrap_or(u64::MAX);
        let ack = AckInput {
            largest_acked,
            ack_delay_us,
            first_range,
            ranges,
            bitmap: None,
            truncated: false,
        };
        let probe_pn = self.pmtu.probe.map(|(pn, _, _)| pn);
        let (newly, probe_acked) = self.reliability.retire_ack_ranges(&ack, now, true, probe_pn);
        if self.reliability.take_handshake_done_acked() {
            self.quic.on_handshake_done_acked();
            if self.send_buffered_bytes == 0 && self.reliability.inflight_len() == 0 {
                self.wire_scratch = Vec::new();
            }
        }
        let previous = self.pmtu.chunk_size;
        let probe_timeout = self.reliability.pto_timeout(self.config.rto, self.peer_max_ack_delay);
        let probe_pkt_thresh = self.reliability.pmtu_probe_pkt_thresh();
        self.pmtu.on_ack(largest_acked, probe_acked, newly, (now, probe_timeout, probe_pkt_thresh));
        if self.pmtu.chunk_size != previous {
            self.metrics.pmtu_chunk_size.store(self.pmtu.chunk_size, Ordering::Relaxed);
        }
    }

    pub(super) async fn finish_batch_acks(&mut self, now: Instant) {
        self.release_acked_send_budget();
        let pkts = self.reliability.collect_fast_retx_queued(now, true);
        if self.reliability.take_handshake_done_lost() {
            self.quic.on_handshake_done_lost();
            self.flush_pending_acks(now).await;
        }
        if !pkts.is_empty() {
            self.retx_queue.extend(pkts);
            self.drain_retx_queue(now, 64, false).await;
        }
        if self.retx_queue.is_empty()
            && !self.ready_send_streams.is_empty()
            && self.can_send_more()
            && self.can_pace_send(now)
        {
            self.drain_ready_streams(now, 64).await;
        }
    }

    /// Decodes a standard RFC 9000 §19.3 `ACK` (`0x02` / `0x03`) frame directly into a reusable
    /// scratch buffer (`ack_ranges_scratch`), bypassing the per-packet `Vec<AckRange>` allocation
    /// in `qframe::decode_next_frame`.
    #[inline]
    fn decode_ack_into_scratch(
        cursor: &mut &[u8],
        frame_type: u64,
        out_ranges: &mut Vec<AckRange>,
    ) -> Result<(u64, u64, u64), ()> {
        use crate::quic::varint;
        let largest_acked = varint::decode_slice(cursor).ok_or(())?;
        let ack_delay_encoded = varint::decode_slice(cursor).ok_or(())?;
        let range_count = varint::decode_slice(cursor).ok_or(())? as usize;
        let first_range = varint::decode_slice(cursor).ok_or(())?;
        if range_count > 1024 {
            return Err(());
        }
        out_ranges.clear();
        for _ in 0..range_count {
            let gap = varint::decode_slice(cursor).ok_or(())?;
            let len = varint::decode_slice(cursor).ok_or(())?;
            out_ranges.push(AckRange { gap, len });
        }
        if frame_type == qframe::FRAME_ACK_ECN {
            let _ect0 = varint::decode_slice(cursor).ok_or(())?;
            let _ect1 = varint::decode_slice(cursor).ok_or(())?;
            let _ce = varint::decode_slice(cursor).ok_or(())?;
        }
        Ok((largest_acked, ack_delay_encoded, first_range))
    }

    /// Processes a single incoming UDP datagram which may contain one or more coalesced QUIC v1
    /// packets (Initial, Handshake, and/or 1-RTT Short Header).
    pub(super) fn handle_incoming_datagram(
        &mut self,
        inbound: InboundDatagram,
        eof_streams: &mut Vec<u64>,
        peer_close: &mut Option<CloseInfo>,
        now: Instant,
    ) -> (bool, bool, bool, usize, Option<(u64, String)>) {
        let InboundDatagram { src_addr, socket_idx, connected, datagram: mut work } = inbound;
        let dg_len = work.len();
        if dg_len == 0 {
            return (false, false, false, 0, None);
        }
        self.quic.record_udp_bytes_received(dg_len);

        let mut offset = 0usize;
        let mut saw_dup = false;
        let mut saw_ack = false;
        let mut saw_pn_ooo = false;
        let mut any_valid = false;

        while offset < work.len() {
            let rem = &work[offset..];
            // Coalesced datagram trailing zero-padding (RFC 9000 §12.2).
            if rem.first() == Some(&0) {
                break;
            }
            let Some(hdr) = qpkt::parse_packet_header(rem, LOCAL_CID_LEN) else {
                break;
            };
            let pkt_end = offset + hdr.total_len;
            match hdr.pkt_type {
                PacketType::Initial | PacketType::Handshake => {
                    match self.quic.handle_handshake_packet(
                        &mut work[offset..pkt_end],
                        hdr.pkt_type,
                        hdr.scid,
                        hdr.pn_offset,
                        now,
                    ) {
                        Ok((rtt_sample, close_opt)) => {
                            any_valid = true;
                            self.last_activity = now;
                            if let Some(rtt) = rtt_sample {
                                self.reliability.seed_handshake_rtt(rtt);
                            }
                            if let Some((code, reason)) = close_opt {
                                peer_close.get_or_insert_with(|| CloseInfo::Peer {
                                    error_code: code.min(u64::from(u16::MAX)) as u16,
                                    reason: Bytes::from(reason),
                                });
                                return (saw_dup, saw_ack, saw_pn_ooo, dg_len, None);
                            }
                        },
                        Err(msg) => {
                            // RFC 9001 §4.8: TLS alert code mapped into CRYPTO_ERROR (0x0100 + alert).
                            let code = 0x0100u64 + u64::from(self.quic.tls_alert.unwrap_or(80));
                            return (saw_dup, saw_ack, saw_pn_ooo, dg_len, Some((code, msg)));
                        },
                    }
                },
                PacketType::Short => {
                    let largest_pn = self.reliability.largest_received_pn_opt();
                    let Some((pn, pt_range)) = self.quic.decrypt_short_in_place(
                        &mut work[offset..pkt_end],
                        hdr.pn_offset,
                        largest_pn,
                    ) else {
                        break;
                    };
                    any_valid = true;
                    // Short Header packets extend to the end of the UDP datagram (RFC 9000 §12.2);
                    // freeze `work` directly on the common offset==0 path to skip atomic refcount split.
                    let (frozen, pt_abs) = if offset == 0 && pkt_end == work.len() {
                        (work.freeze(), pt_range)
                    } else {
                        let tail = work.split_off(offset).freeze();
                        (tail, pt_range)
                    };
                    let pt_slice = &frozen[pt_abs];
                    let mut cursor = pt_slice;
                    let mut is_ack_eliciting = false;
                    let mut data_dropped = false;
                    let mut ack_only = true;
                    let mut saw_path_challenge = false;
                    let mut saw_non_dup_handshake_done = false;
                    let already_confirmed = self.quic.handshake_confirmed;

                    while !cursor.is_empty() {
                        // Fast zero-allocation path for 1-RTT ACK / ACK_ECN frames: bypasses
                        // `DecodedFrame::Ack`'s per-frame `Vec<AckRange>` heap allocation by
                        // decoding directly into `self.ack_ranges_scratch`.
                        let first_byte = cursor[0];
                        if first_byte == qframe::FRAME_ACK as u8
                            || first_byte == qframe::FRAME_ACK_ECN as u8
                        {
                            cursor = &cursor[1..];
                            let mut ack_ranges = std::mem::take(&mut self.ack_ranges_scratch);
                            let decoded = Self::decode_ack_into_scratch(
                                &mut cursor,
                                u64::from(first_byte),
                                &mut ack_ranges,
                            );
                            if let Ok((largest_acked, ack_delay_encoded, first_range)) = decoded {
                                saw_non_dup_handshake_done = true;
                                saw_ack = true;
                                self.retire_quic_ack(
                                    largest_acked,
                                    ack_delay_encoded,
                                    first_range,
                                    &ack_ranges,
                                    now,
                                );
                                ack_ranges.clear();
                                if ack_ranges.capacity() <= 64 {
                                    self.ack_ranges_scratch = ack_ranges;
                                }
                                continue;
                            }
                            ack_ranges.clear();
                            if ack_ranges.capacity() <= 64 {
                                self.ack_ranges_scratch = ack_ranges;
                            }
                            break;
                        }
                        let Ok(Some(frame)) = qframe::decode_next_frame(&frozen, &mut cursor)
                        else {
                            break;
                        };
                        if frame.is_ack_eliciting() {
                            is_ack_eliciting = true;
                        }
                        if !matches!(
                            frame,
                            qframe::DecodedFrame::Ack { .. } | qframe::DecodedFrame::Padding
                        ) {
                            ack_only = false;
                        }
                        if !matches!(
                            frame,
                            qframe::DecodedFrame::HandshakeDone | qframe::DecodedFrame::Padding
                        ) || !already_confirmed
                        {
                            saw_non_dup_handshake_done = true;
                        }
                        match frame {
                            qframe::DecodedFrame::Padding
                            | qframe::DecodedFrame::Ping
                            | qframe::DecodedFrame::NewToken
                            | qframe::DecodedFrame::NewConnectionId { .. }
                            | qframe::DecodedFrame::RetireConnectionId(_)
                            | qframe::DecodedFrame::StreamsBlocked { .. } => {},
                            qframe::DecodedFrame::DataBlocked(_) => {
                                self.pending_max_data = true;
                            },
                            qframe::DecodedFrame::StreamDataBlocked { stream_id, .. } => {
                                self.handle_window_probe(stream_id);
                            },
                            qframe::DecodedFrame::Ack {
                                largest_acked,
                                ack_delay_encoded,
                                first_range,
                                ranges,
                            } => {
                                saw_ack = true;
                                self.retire_quic_ack(
                                    largest_acked,
                                    ack_delay_encoded,
                                    first_range,
                                    &ranges,
                                    now,
                                );
                            },
                            qframe::DecodedFrame::Stream {
                                stream_id,
                                offset: soff,
                                fin,
                                data_offset_in_buf,
                                data_len,
                            } => {
                                let payload = qframe::slice_stream_bytes(
                                    &frozen,
                                    data_offset_in_buf,
                                    data_len,
                                );
                                if data_len > 0 {
                                    let (eof, dropped, dup_data) = self
                                        .handle_stream_frame(stream_id, soff, payload, false, now);
                                    if eof {
                                        eof_streams.push(stream_id);
                                    }
                                    data_dropped |= dropped;
                                    saw_dup |= dup_data;
                                }
                                if fin {
                                    let (eof, dropped, dup_data) = self.handle_stream_frame(
                                        stream_id,
                                        soff.saturating_add(data_len as u64),
                                        Bytes::new(),
                                        true,
                                        now,
                                    );
                                    if eof {
                                        eof_streams.push(stream_id);
                                    }
                                    data_dropped |= dropped;
                                    saw_dup |= dup_data;
                                }
                            },
                            qframe::DecodedFrame::MaxData(max_offset) => {
                                self.handle_max_data(max_offset);
                            },
                            qframe::DecodedFrame::MaxStreamData { stream_id, max_data } => {
                                self.handle_max_stream_data(stream_id, max_data);
                            },
                            qframe::DecodedFrame::MaxStreams { bidi, max_streams } => {
                                if bidi {
                                    self.peer_max_streams_bidi =
                                        self.peer_max_streams_bidi.max(max_streams);
                                } else {
                                    self.peer_max_streams_uni =
                                        self.peer_max_streams_uni.max(max_streams);
                                }
                            },
                            qframe::DecodedFrame::StopSending { stream_id, .. } => {
                                data_dropped |= !self.handle_stop_sending(stream_id);
                            },
                            qframe::DecodedFrame::ResetStream { stream_id, final_size, .. } => {
                                let (eof, _, _) = self.handle_stream_frame(
                                    stream_id,
                                    final_size,
                                    Bytes::new(),
                                    true,
                                    now,
                                );
                                if eof {
                                    eof_streams.push(stream_id);
                                }
                            },
                            qframe::DecodedFrame::Crypto { offset: coff, data } => {
                                if let Err(msg) = self.quic.on_app_crypto(coff, data) {
                                    let code =
                                        0x0100u64 + u64::from(self.quic.tls_alert.unwrap_or(80));
                                    return (
                                        saw_dup,
                                        saw_ack,
                                        saw_pn_ooo,
                                        dg_len,
                                        Some((code, msg)),
                                    );
                                }
                            },
                            qframe::DecodedFrame::PathChallenge(token) => {
                                saw_path_challenge = true;
                                self.pending_path_responses.push(token);
                            },
                            qframe::DecodedFrame::PathResponse(token) => {
                                if self.pending_path_challenge == Some(token) {
                                    self.pending_path_challenge = None;
                                }
                            },
                            qframe::DecodedFrame::HandshakeDone => {
                                self.quic.on_handshake_done();
                            },
                            qframe::DecodedFrame::ConnectionClose {
                                error_code, reason, ..
                            } => {
                                peer_close.get_or_insert_with(|| CloseInfo::Peer {
                                    error_code: error_code.min(u64::from(u16::MAX)) as u16,
                                    reason: Bytes::copy_from_slice(reason),
                                });
                            },
                        }
                    }

                    if saw_non_dup_handshake_done {
                        self.last_activity = now;
                    }
                    if (!ack_only || saw_path_challenge)
                        && pn >= self.reliability.largest_received_pn
                    {
                        self.update_peer_route(socket_idx, connected, src_addr);
                    }
                    if peer_close.is_none() && !data_dropped {
                        if is_ack_eliciting {
                            saw_pn_ooo |= self.reliability.on_ack_eliciting_received_at(pn, now);
                        } else {
                            self.reliability.on_non_ack_eliciting_received_at(pn, now);
                        }
                    }
                    // Short header always terminates the datagram (RFC 9000 §12.2).
                    break;
                },
                PacketType::ZeroRtt | PacketType::Retry => {},
            }
            offset = pkt_end;
        }

        (saw_dup, saw_ack, saw_pn_ooo, if any_valid { dg_len } else { 0 }, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_stream_frame(
        &mut self,
        stream_id: u64,
        offset: u64,
        data: Bytes,
        fin: bool,
        now: Instant,
    ) -> (bool, bool, bool) {
        let Some(end) = offset.checked_add(data.len() as u64) else {
            return (false, true, false);
        };
        let is_uni = (stream_id & 0x02) != 0;
        if !self.streams.contains_key(&stream_id) {
            if self.is_stream_closed(stream_id) {
                self.credit_discarded_data(stream_id, end);
                return (false, false, true);
            }
            if self.streams.len() >= self.config.max_concurrent_streams {
                return (false, true, false);
            }
            if is_uni {
                let recv = self.add_recv_uni_stream(stream_id);
                let _ = self.accept_uni_tx.send(recv);
            } else {
                let stream = self.add_stream(stream_id);
                let _ = self.accept_stream_tx.send(stream);
            }
        }
        let (eof, peer_filled_window, ooo_added, dup_data) = {
            let state = self.streams.get_mut(&stream_id).expect("stream present");
            let (stream_end, bytes_read, recv_stopped) =
                (state.recv_end, state.bytes_read, state.recv_stopped);
            if recv_stopped {
                if fin {
                    state.peer_fin_seen = true;
                }
                let eof = state.recv_buf.is_eof() || state.peer_fin_seen;
                self.credit_discarded_data(stream_id, end);
                return (eof, false, false);
            }
            let stream_unread = stream_end.saturating_sub(bytes_read);
            let active = if stream_unread == 0 {
                self.active_recv_streams + 1
            } else {
                self.active_recv_streams.max(1)
            };
            let stream_window = ((RECV_STREAM_FLOOR as u64).min(self.recv_conn_window.max(1)))
                .max(self.recv_conn_window / (active as u64))
                .max(1);
            let conn_limit =
                self.sent_max_data.max(self.conn_bytes_read.saturating_add(self.recv_conn_window));
            let new_bytes = end.saturating_sub(stream_end);
            let stream_limit =
                state.sent_max_stream_data.max(bytes_read.saturating_add(stream_window));
            if end > stream_limit || self.conn_bytes_recvd.saturating_add(new_bytes) > conn_limit {
                return (false, true, false);
            }
            if new_bytes > 0 {
                if stream_unread == 0 {
                    self.active_recv_streams += 1;
                }
                state.recv_end = end;
                self.conn_bytes_recvd = self.conn_bytes_recvd.saturating_add(new_bytes);
                self.conn_unread_bytes = self.conn_unread_bytes.saturating_add(new_bytes as usize);
                self.recv_activity_seen = true;
            }
            if fin {
                state.peer_fin_seen = true;
            }
            let prev_ooo = state.recv_buf.ooo_bytes();
            let dup_data = !data.is_empty() && end <= state.recv_buf.next_offset();
            let in_order = if !fin && data.is_empty() {
                None
            } else if state.recv_buf.try_deliver_in_order(offset, data.len()) {
                Some(data)
            } else {
                state.recv_buf.insert(offset, data);
                None
            };
            for ready in
                in_order.into_iter().chain(std::iter::from_fn(|| state.recv_buf.pop_ready()))
            {
                if state.app_tx.as_ref().is_some_and(|tx| tx.send(ready).is_err()) {
                    state.app_tx = None;
                    break;
                }
            }
            let new_ooo = state.recv_buf.ooo_bytes();
            let eof = state.recv_buf.is_eof();
            let conn_prev_span =
                self.sent_max_data.saturating_sub(self.conn_adv_read).max(RECV_CONN_FLOOR as u64);
            let stream_prev_span = state
                .sent_max_stream_data
                .saturating_sub(state.adv_read)
                .max(RECV_STREAM_FLOOR as u64);
            let peer_filled_window = self.conn_bytes_recvd
                >= self.sent_max_data.saturating_sub(conn_prev_span / 2)
                || end >= state.sent_max_stream_data.saturating_sub(stream_prev_span / 2);
            let ooo_added = new_ooo.saturating_sub(prev_ooo);
            self.conn_ooo_bytes =
                self.conn_ooo_bytes.saturating_add(new_ooo).saturating_sub(prev_ooo);
            (eof, new_bytes > 0 && peer_filled_window, ooo_added, dup_data)
        };
        if peer_filled_window {
            self.refresh_recv_advertisements();
        }
        let in_order_slack = ((self.recv_conn_window as usize) / 4).max(64 * 1024);
        if ooo_added > 0
            && self.conn_bytes_read > 0
            && self.conn_unread_bytes.saturating_sub(self.conn_ooo_bytes) <= in_order_slack
        {
            let recv_share = self.recv_pool_share();
            let expanded = self.recv_auto_tune.record_progress(
                ooo_added,
                now,
                self.reliability.srtt(),
                recv_share,
            ) || self.recv_auto_tune.record_pressure_expand(
                self.conn_ooo_bytes,
                now,
                recv_share,
            );
            if expanded {
                self.apply_budget_snapshot();
            }
        }
        (eof, false, dup_data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_ack_into_scratch_reuses_buffer_and_handles_ack_and_ecn() {
        let mut wire = Vec::new();
        let expected = [AckRange { gap: 1, len: 3 }, AckRange { gap: 0, len: 7 }];
        qframe::encode_ack(&mut wire, 100, 42, 5, &expected);

        let mut scratch = Vec::with_capacity(8);
        let ptr_before = scratch.as_ptr();
        let cap_before = scratch.capacity();

        // Standard ACK (0x02)
        let mut cursor = &wire[1..];
        let (largest, delay, first) =
            ConnectionActor::decode_ack_into_scratch(&mut cursor, qframe::FRAME_ACK, &mut scratch)
                .unwrap();
        assert_eq!((largest, delay, first), (100, 42, 5));
        assert_eq!(scratch, expected);
        assert!(cursor.is_empty());
        assert_eq!(scratch.as_ptr(), ptr_before, "scratch Vec must be reused without reallocation");
        assert_eq!(scratch.capacity(), cap_before);

        // ACK_ECN (0x03) with 3 ECN varint counters appended
        let mut ecn_wire = wire.clone();
        ecn_wire[0] = qframe::FRAME_ACK_ECN as u8;
        ecn_wire.extend_from_slice(&[1, 2, 3]);
        let mut cursor = &ecn_wire[1..];
        let (largest, delay, first) = ConnectionActor::decode_ack_into_scratch(
            &mut cursor,
            qframe::FRAME_ACK_ECN,
            &mut scratch,
        )
        .unwrap();
        assert_eq!((largest, delay, first), (100, 42, 5));
        assert_eq!(scratch, expected);
        assert!(cursor.is_empty());
        assert_eq!(scratch.as_ptr(), ptr_before, "ACK_ECN decode must also reuse scratch Vec");
    }
}
