use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::{Buf, Bytes};
use socket2::SockAddr;

use super::{CloseInfo, ConnectionActor};
use crate::budget::{RECV_CONN_FLOOR, RECV_STREAM_FLOOR};
use crate::connection::fec::{FecParityBlock, RecoveredStream};
use crate::connection::reliability::{AckInput, MAX_ACK_RANGES};
use crate::endpoint::{
    InboundDatagram, OWN_SOCKET_IDX, PktBatch, drain_slab_burst, recycle_pkt_batch, take_pkt_batch,
};
use crate::protocol::{
    ACK_FLAG_HAS_BITMAP, ACK_FLAG_TRUNCATED, AckRange, FRAME_TYPE_ACK, FRAME_TYPE_CONNECTION_CLOSE,
    FRAME_TYPE_FEC_PARITY, FRAME_TYPE_MAX_DATA, FRAME_TYPE_MAX_STREAM_DATA, FRAME_TYPE_PMTU_PROBE,
    FRAME_TYPE_STOP_SENDING, FRAME_TYPE_STREAM, FRAME_TYPE_WINDOW_PROBE, PACKET_HEADER_LEN, Packet,
    get_varint_bytes,
};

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
        let (mut recv_pkts, mut recv_bytes) = (0u64, 0u64);
        let now = Instant::now();
        while handled < 128
            && let Some(mut batch) = pending.take().or_else(|| self.pkt_rx.try_recv().ok())
        {
            for inbound in batch.drain(..) {
                let (dup_data, ack, valid) =
                    self.handle_incoming_datagram(inbound, &mut eof_streams, &mut peer_close, now);
                recv_pkts += u64::from(valid > 0);
                recv_bytes += valid as u64;
                saw_dup_data |= dup_data;
                saw_ack |= ack;
                handled += 1;
                if peer_close.is_some() {
                    break;
                }
            }
            recycle_pkt_batch(&self.batch_pool, batch);
            if peer_close.is_some() {
                break;
            }
        }
        if recv_pkts > 0 {
            self.metrics.pkts_recv.fetch_add(recv_pkts, Ordering::Relaxed);
            self.metrics.bytes_recv.fetch_add(recv_bytes, Ordering::Relaxed);
        }
        if let Some(info) = peer_close {
            // 先发布末批 ACK 已采集的 RTT，再通知关闭；不再启动重传。
            if saw_ack {
                self.sync_reliability_metrics();
            }
            self.terminate_actor(info);
            return true;
        }
        if saw_ack {
            self.finish_batch_acks(now).await;
        }
        // Once the initial conservative window has been advertised (`sent_max_data > 0`), sync
        // receive activity before flushing ACKs/control frames so fast readers never fall back to
        // `recv_active = false` while preserving `initial_recv_window` on the very first 1B packet.
        if self.sent_max_data > 0 {
            self.maybe_sync_budget_activity();
        }
        // Event-driven ACK pacing: avoid per-batch ACK storms during loss/reordering while
        // immediately acknowledging critical state transitions (EOF, OOO gap open/close,
        // duplicate already-delivered data signaling peer spurious retx, or batch threshold).
        let ooo_opened = prev_conn_ooo == 0 && self.conn_ooo_bytes > 0;
        let ooo_closed = prev_conn_ooo > 0 && self.conn_ooo_bytes == 0;
        let ack_thresh = self.effective_ack_batch_threshold();
        if !eof_streams.is_empty()
            || ooo_opened
            || ooo_closed
            || saw_dup_data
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

    /// Adaptive ACK batching threshold: preserves `config.ack_batch_threshold` at normal rates
    /// and scales mildly (up to 16) when the receive window is auto-tuned for high-BDP links,
    /// keeping reverse ACK rate bounded without delaying fast loss recovery.
    #[inline]
    fn effective_ack_batch_threshold(&self) -> usize {
        let base = self.config.ack_batch_threshold.max(1);
        if self.recv_conn_window >= 8 * 1024 * 1024 { base.max(16) } else { base }
    }

    pub(super) fn collect_own_batch(&mut self, src_addr: SocketAddr) -> PktBatch {
        let cid_bytes = self.cid.to_be_bytes();
        let socket = self.socket.clone();
        let connected = self.is_connected;
        let mut batch = take_pkt_batch(&self.batch_pool);
        drain_slab_burst(
            &socket,
            &mut self.recv_rx,
            connected.then_some(self.peer_addr),
            src_addr,
            |addr, dg| {
                if dg.len() >= PACKET_HEADER_LEN && dg[..8] == cid_bytes {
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

    fn retire_ack_bytes(&mut self, buf: &mut Bytes, now: Instant) {
        let flags = buf.get_u8();
        let largest_acked = get_varint_bytes(buf);
        let ack_delay_us = get_varint_bytes(buf);
        let first_range = get_varint_bytes(buf);
        let count = buf.get_u8() as usize;
        let mut stack = [AckRange { gap: 0, len: 0 }; MAX_ACK_RANGES];
        let mut heap = Vec::new();
        let ranges: &[AckRange] = if count <= MAX_ACK_RANGES {
            for slot in &mut stack[..count] {
                *slot = AckRange { gap: get_varint_bytes(buf), len: get_varint_bytes(buf) };
            }
            &stack[..count]
        } else {
            heap.reserve(count);
            for _ in 0..count {
                heap.push(AckRange { gap: get_varint_bytes(buf), len: get_varint_bytes(buf) });
            }
            &heap
        };
        let bitmap = if (flags & ACK_FLAG_HAS_BITMAP) != 0 {
            let bgap = get_varint_bytes(buf);
            let bits = buf.get_u128();
            Some((bgap, bits))
        } else {
            None
        };
        let ack = AckInput {
            largest_acked,
            ack_delay_us,
            first_range,
            ranges,
            bitmap,
            truncated: (flags & ACK_FLAG_TRUNCATED) != 0,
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
        // Immediately fill freed cwnd/budget slots in the same ACK batch rather than
        // waiting for the next select loop iteration.
        if self.retx_queue.is_empty()
            && !self.ready_send_streams.is_empty()
            && self.can_send_more()
            && self.can_pace_send(now)
        {
            self.drain_ready_streams(now, 64).await;
        }
    }

    pub(super) fn handle_incoming_datagram(
        &mut self,
        inbound: InboundDatagram,
        eof_streams: &mut Vec<u64>,
        peer_close: &mut Option<CloseInfo>,
        now: Instant,
    ) -> (bool, bool, usize) {
        let InboundDatagram { src_addr, socket_idx, connected, datagram: mut buf } = inbound;
        let dg_len = buf.len();
        // Single-pass zero-rescan fast path for single-frame Stream datagrams (most bulk traffic).
        if dg_len >= 35 && buf[16] == FRAME_TYPE_STREAM {
            let flen = u16::from_be_bytes([buf[33], buf[34]]) as usize;
            if dg_len == 35 + flen {
                self.last_activity = now;
                let pn = u64::from_be_bytes(buf[8..16].try_into().expect("8B"));
                let stream_id = u64::from_be_bytes(buf[17..25].try_into().expect("8B"));
                let offset = u64::from_be_bytes(buf[25..33].try_into().expect("8B"));
                buf.advance(35);
                let fec_recovered = if self.fec_decoder.has_active_or_enabled(self.config.fec_mode)
                {
                    self.fec_decoder.on_source(pn, stream_id, offset, &buf)
                } else {
                    None
                };
                let (eof, dropped, dup_data) =
                    self.handle_stream_frame(stream_id, offset, buf, now);
                if eof {
                    eof_streams.push(stream_id);
                }
                if pn >= self.reliability.largest_received_pn {
                    self.update_peer_route(socket_idx, connected, src_addr);
                }
                if !dropped {
                    self.reliability.on_ack_eliciting_received_at(pn, now);
                }
                let mut saw_dup = dup_data;
                if let Some(rec) = fec_recovered {
                    saw_dup |= self.deliver_fec_recovered(rec, eof_streams, now);
                }
                return (saw_dup, false, dg_len);
            }
        }
        let Ok(ack_only) = Packet::validate_scan(&buf) else {
            return (false, false, 0);
        };
        self.last_activity = now;
        let (_cid, pn) = (buf.get_u64(), buf.get_u64());
        let (mut is_ack_eliciting, mut data_dropped, mut saw_ack, mut saw_dup) =
            (false, false, false, false);
        while buf.has_remaining() {
            match buf.get_u8() {
                FRAME_TYPE_STREAM => {
                    is_ack_eliciting = true;
                    let (stream_id, offset, len) =
                        (buf.get_u64(), buf.get_u64(), buf.get_u16() as usize);
                    let (eof, dropped, dup_data) =
                        self.handle_stream_frame(stream_id, offset, buf.split_to(len), now);
                    if eof {
                        eof_streams.push(stream_id);
                    }
                    data_dropped |= dropped;
                    saw_dup |= dup_data;
                },
                FRAME_TYPE_ACK => {
                    saw_ack = true;
                    self.retire_ack_bytes(&mut buf, now);
                },
                FRAME_TYPE_CONNECTION_CLOSE => {
                    let (error_code, len) = (buf.get_u16(), buf.get_u16() as usize);
                    // 仅复制首个原因，避免关闭后的句柄长期持有整块接收 slab。
                    peer_close.get_or_insert_with(|| CloseInfo::Peer {
                        error_code,
                        reason: Bytes::copy_from_slice(&buf[..len]),
                    });
                    buf.advance(len);
                },
                FRAME_TYPE_MAX_STREAM_DATA => {
                    is_ack_eliciting = true;
                    let (stream_id, max_offset) = (buf.get_u64(), buf.get_u64());
                    self.handle_max_stream_data(stream_id, max_offset);
                },
                FRAME_TYPE_MAX_DATA => {
                    is_ack_eliciting = true;
                    let max_offset = buf.get_u64();
                    self.handle_max_data(max_offset);
                },
                FRAME_TYPE_STOP_SENDING => {
                    is_ack_eliciting = true;
                    let stream_id = buf.get_u64();
                    data_dropped |= !self.handle_stop_sending(stream_id);
                },
                FRAME_TYPE_WINDOW_PROBE => {
                    let stream_id = buf.get_u64();
                    self.handle_window_probe(stream_id);
                },
                FRAME_TYPE_PMTU_PROBE => {
                    is_ack_eliciting = true;
                    let padding = buf.get_u16() as usize;
                    buf.advance(padding);
                },
                FRAME_TYPE_FEC_PARITY => {
                    let base_pn = buf.get_u64();
                    let group_k = buf.get_u8();
                    let stream_id = buf.get_u64();
                    let xor_offset = buf.get_u64();
                    let xor_len = buf.get_u16();
                    let plen = buf.get_u16() as usize;
                    let block = FecParityBlock {
                        base_pn,
                        group_k,
                        stream_id,
                        xor_offset,
                        xor_len,
                        parity_data: buf.split_to(plen),
                    };
                    if let Some(rec) = self.fec_decoder.on_parity(block) {
                        self.deliver_fec_recovered(rec, eof_streams, now);
                    }
                },
                _ => break,
            }
        }
        if !ack_only && pn >= self.reliability.largest_received_pn {
            self.update_peer_route(socket_idx, connected, src_addr);
        }
        if is_ack_eliciting && peer_close.is_none() && !data_dropped {
            self.reliability.on_ack_eliciting_received_at(pn, now);
        }
        (saw_dup, saw_ack, dg_len)
    }

    fn deliver_fec_recovered(
        &mut self,
        rec: RecoveredStream,
        eof_streams: &mut Vec<u64>,
        now: Instant,
    ) -> bool {
        let (eof, dropped, dup_data) =
            self.handle_stream_frame(rec.stream_id, rec.offset, rec.data, now);
        if eof {
            eof_streams.push(rec.stream_id);
        }
        if !dropped {
            self.metrics.fec_recovered.fetch_add(1, Ordering::Relaxed);
            self.reliability.on_ack_eliciting_received_at(rec.pn, now);
            return dup_data;
        }
        false
    }

    fn handle_stream_frame(
        &mut self,
        stream_id: u64,
        offset: u64,
        data: Bytes,
        now: Instant,
    ) -> (bool, bool, bool) {
        let Some(end) = offset.checked_add(data.len() as u64) else {
            return (false, true, false);
        };
        if !self.streams.contains_key(&stream_id) {
            if self.closed_streams.contains_key(&stream_id) {
                self.credit_discarded_data(stream_id, end);
                return (false, false, true);
            }
            if self.streams.len() >= self.config.max_concurrent_streams {
                return (false, true, false);
            }
            let stream = self.add_stream(stream_id);
            let _ = self.accept_stream_tx.send(stream);
        }
        let (eof, peer_filled_window, ooo_added, dup_data) = {
            let state = self.streams.get_mut(&stream_id).expect("stream present");
            let (stream_end, bytes_read, recv_stopped) =
                (state.recv_end, state.bytes_read, state.recv_stopped);
            if recv_stopped {
                if data.is_empty() {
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
            if data.is_empty() {
                state.peer_fin_seen = true;
            }
            let prev_ooo = state.recv_buf.ooo_bytes();
            let dup_data = !data.is_empty() && end <= state.recv_buf.next_offset();
            let in_order = if state.recv_buf.try_deliver_in_order(offset, data.len()) {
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
        // When a fast reader has already drained all contiguous bytes (no unread backlog) and
        // OOO bytes are accumulating under high-RTT random packet loss, let recv_auto_tune expand
        // from incoming OOO throughput so peer_max_data doesn't HoL-stall while slow readers
        // (unread > ooo) remain strictly bounded at 2 MiB.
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
