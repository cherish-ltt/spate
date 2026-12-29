use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use socket2::SockAddr;

use super::{CloseInfo, ConnectionActor};
use crate::budget::{RECV_CONN_FLOOR, RECV_STREAM_FLOOR};
use crate::connection::reliability::AckInput;
use crate::endpoint::{
    InboundDatagram, OWN_SOCKET_IDX, PktBatch, drain_slab_burst, recycle_pkt_batch, take_pkt_batch,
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
        let (mut saw_dup_data, mut saw_ack, mut pending, mut handled) =
            (false, false, Some(batch), 0usize);
        let mut peer_close = None;
        let mut tls_fail: Option<(u64, String)> = None;
        let (mut recv_pkts, mut recv_bytes) = (0u64, 0u64);
        let now = Instant::now();
        while handled < 128
            && let Some(mut batch) = pending.take().or_else(|| self.pkt_rx.try_recv().ok())
        {
            for inbound in batch.drain(..) {
                let (dup_data, ack, valid, tls_err) =
                    self.handle_incoming_datagram(inbound, &mut eof_streams, &mut peer_close, now);
                recv_pkts += u64::from(valid > 0);
                recv_bytes += valid as u64;
                saw_dup_data |= dup_data;
                saw_ack |= ack;
                handled += 1;
                if let Some(err) = tls_err {
                    tls_fail = Some(err);
                    break;
                }
                if peer_close.is_some() {
                    break;
                }
            }
            recycle_pkt_batch(&self.batch_pool, batch);
            if peer_close.is_some() || tls_fail.is_some() {
                break;
            }
        }
        if recv_pkts > 0 {
            self.last_activity = now;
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
        let ack_thresh = self.effective_ack_batch_threshold();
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
    fn effective_ack_batch_threshold(&self) -> usize {
        let base = self.config.ack_batch_threshold.max(1);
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
        let previous = self.pmtu.chunk_size;
        let probe_timeout = self.reliability.pto_timeout(self.config.rto, self.config.ack_delay);
        let probe_pkt_thresh = self.reliability.pmtu_probe_pkt_thresh();
        self.pmtu.on_ack(largest_acked, probe_acked, newly, (now, probe_timeout, probe_pkt_thresh));
        if self.pmtu.chunk_size != previous {
            self.metrics.pmtu_chunk_size.store(self.pmtu.chunk_size, Ordering::Relaxed);
        }
    }

    pub(super) async fn finish_batch_acks(&mut self, now: Instant) {
        self.release_acked_send_budget();
        let pkts = self.reliability.collect_fast_retx_queued(now, true);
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

    /// Processes a single incoming UDP datagram which may contain one or more coalesced QUIC v1
    /// packets (Initial, Handshake, and/or 1-RTT Short Header).
    pub(super) fn handle_incoming_datagram(
        &mut self,
        inbound: InboundDatagram,
        eof_streams: &mut Vec<u64>,
        peer_close: &mut Option<CloseInfo>,
        now: Instant,
    ) -> (bool, bool, usize, Option<(u64, String)>) {
        let InboundDatagram { src_addr, socket_idx, connected, datagram } = inbound;
        let dg_len = datagram.len();
        if dg_len == 0 {
            return (false, false, 0, None);
        }
        self.quic.record_udp_bytes_received(dg_len);

        // Copy into a reusable BytesMut slab for in-place decryption; split & freeze so
        // STREAM payloads slice zero-copy out of the decrypted buffer without per-packet malloc.
        if self.decrypt_slab.capacity() < dg_len {
            self.decrypt_slab = BytesMut::with_capacity((64 * 1024).max(dg_len));
        }
        self.decrypt_slab.extend_from_slice(&datagram);
        let mut work = self.decrypt_slab.split();

        let mut offset = 0usize;
        let mut saw_dup = false;
        let mut saw_ack = false;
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
                                return (saw_dup, saw_ack, dg_len, None);
                            }
                        },
                        Err(msg) => {
                            // RFC 9001 §4.8: TLS alert code mapped into CRYPTO_ERROR (0x0100 + alert).
                            let code = 0x0100u64 + u64::from(self.quic.tls_alert.unwrap_or(80));
                            return (saw_dup, saw_ack, dg_len, Some((code, msg)));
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
                    self.last_activity = now;
                    let frozen = work.split_to(pkt_end).freeze();
                    let pt_abs = (offset + pt_range.start)..(offset + pt_range.end);
                    let pt_slice = &frozen[pt_abs.clone()];
                    let mut cursor = pt_slice;
                    let mut is_ack_eliciting = false;
                    let mut data_dropped = false;
                    let mut ack_only = true;
                    let mut saw_path_challenge = false;

                    while let Ok(Some(frame)) = qframe::decode_next_frame(&frozen, &mut cursor) {
                        if frame.is_ack_eliciting() {
                            is_ack_eliciting = true;
                        }
                        if !matches!(
                            frame,
                            qframe::DecodedFrame::Ack { .. } | qframe::DecodedFrame::Padding
                        ) {
                            ack_only = false;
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
                                    return (saw_dup, saw_ack, dg_len, Some((code, msg)));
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

                    if (!ack_only || saw_path_challenge)
                        && pn >= self.reliability.largest_received_pn
                    {
                        self.update_peer_route(socket_idx, connected, src_addr);
                    }
                    if peer_close.is_none() && !data_dropped {
                        if is_ack_eliciting {
                            self.reliability.on_ack_eliciting_received_at(pn, now);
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

        (saw_dup, saw_ack, if any_valid { dg_len } else { 0 }, None)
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
            if self.closed_streams.contains_key(&stream_id) {
                self.credit_discarded_data(stream_id, end);
                return (false, false, true);
            }
            if self.streams.len() >= self.config.max_concurrent_streams {
                return (false, true, false);
            }
            let stream = self.add_stream(stream_id);
            if is_uni {
                let (recv, send) = stream.into_split();
                // Peer-initiated unidirectional stream has no local send side; forget `send`
                // without running its Drop (which would set `fin_pending` and emit a bogus
                // zero-length STREAM FIN frame on a peer-initiated uni stream!).
                std::mem::forget(send);
                if let Some(st) = self.streams.get_mut(&stream_id) {
                    st.fin_sent = true;
                }
                let _ = self.accept_uni_tx.send(recv);
            } else {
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
