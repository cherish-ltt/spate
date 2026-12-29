use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::{Bytes, BytesMut};

use super::ConnectionActor;
use super::wire::{
    MAX_ACK_WIRE_LEN, QUIC_1RTT_OVERHEAD, encode_frame_quic, max_1rtt_frames_budget,
};
use crate::protocol::{Frame, MAX_DATAGRAM_SIZE, Packet};
use crate::quic::frame as qframe;
use crate::quic::packet as qpkt;
use crate::stream::StreamWriteCmd;
use crate::udp_batch::{BatchSendItem, UDP_TX_BATCH_MAX};

/// Per-batch encrypted transmit slab cap (64 KiB: holds ~44 standard 1500B MTU packets or ~7
/// loopback 9216B jumbo packets per `sendmmsg` batch, avoiding 576 KiB–1 MiB per-connection pinning).
const TX_SLAB_BATCH_BYTE_CAP: usize = 64 * 1024;
const TX_SLAB_MAX_RETAIN: usize = TX_SLAB_BATCH_BYTE_CAP + MAX_DATAGRAM_SIZE;

thread_local! {
    static TLS_TX_SLAB: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

#[inline]
fn take_tx_slab() -> Vec<u8> {
    let mut slab = TLS_TX_SLAB.with(RefCell::take);
    slab.clear();
    slab
}

#[inline]
fn return_tx_slab(mut slab: Vec<u8>) {
    slab.clear();
    if slab.capacity() <= TX_SLAB_MAX_RETAIN {
        TLS_TX_SLAB.with(|cell| {
            let mut slot = cell.borrow_mut();
            if slot.capacity() < slab.capacity() {
                *slot = slab;
            }
        });
    }
}

pub(super) struct PendingTx {
    pn: u64,
    stream_id: u64,
    offset: u64,
    data: Bytes,
    is_fin: bool,
    slab_range: std::ops::Range<usize>,
}

#[derive(Debug)]
pub(super) enum StreamSendOutcome {
    Frame(Frame, bool),
    Blocked,
    Empty,
}

impl ConnectionActor {
    pub(super) fn enqueue_write_cmd_inner(&mut self, cmd: StreamWriteCmd) -> bool {
        let (stream_id, data, finish) = match cmd {
            StreamWriteCmd::Data { stream_id, data } if !data.is_empty() => {
                (stream_id, Some(data), false)
            },
            StreamWriteCmd::Finish { stream_id } => (stream_id, None, true),
            StreamWriteCmd::Data { .. } => return false,
        };
        let Some(state) = self
            .streams
            .get_mut(&stream_id)
            .filter(|s| !s.stopped_by_peer && !s.fin_sent && !s.fin_queued)
        else {
            if let Some(chunk) = data {
                self.release_conn_budget(chunk.len());
            }
            return false;
        };
        if let Some(chunk) = data {
            let len = chunk.len();
            state.queued_bytes += len;
            state.send_queue.push_back(chunk);
            if let Some(budget) = &mut state.send_budget {
                budget.written_end = budget.written_end.saturating_add(len as u64);
            }
            self.send_buffered_bytes = self.send_buffered_bytes.saturating_add(len);
        }
        state.fin_queued |= finish;
        state.enqueue_ready(stream_id, &mut self.ready_send_streams);
        true
    }

    pub(super) fn pop_stream_chunk(
        queue: &mut VecDeque<Bytes>,
        merge_slab: &mut BytesMut,
        limit: usize,
    ) -> Bytes {
        let mut front = queue.pop_front().expect("send_queue non-empty");
        if front.len() >= limit || queue.is_empty() {
            if front.len() > limit {
                queue.push_front(front.split_off(limit));
            }
            return front;
        }
        if merge_slab.capacity() < limit {
            // Allocate exact `limit` bytes (or a small 16 KiB slab only when multiple chunks fit)
            // so a 9181B Jumbo merge never pins an unused ~7 KiB tail inside a 16 KiB BytesMut.
            let cap = if limit * 2 <= 16 * 1024 { 16 * 1024 } else { limit };
            *merge_slab = BytesMut::with_capacity(cap);
        }
        merge_slab.extend_from_slice(&front);
        while merge_slab.len() < limit
            && let Some(next) = queue.pop_front()
        {
            let need = limit - merge_slab.len();
            if next.len() > need {
                merge_slab.extend_from_slice(&next[..need]);
                queue.push_front(next.slice(need..));
                break;
            }
            merge_slab.extend_from_slice(&next);
        }
        merge_slab.split().freeze()
    }

    pub(super) async fn drain_ready_streams(&mut self, now: Instant, budget: usize) {
        if !self.quic.has_app_keys() {
            return;
        }
        if self
            .ready_send_streams
            .front()
            .and_then(|sid| self.streams.get(sid))
            .is_some_and(|s| s.queued_bytes >= self.pmtu.chunk_size)
        {
            self.maybe_send_pmtu_probe(now).await;
        }
        if !self.pending_max_stream_data.is_empty()
            || !self.pending_stop_sending.is_empty()
            || self.pending_max_data
            || self.reliability.has_pending_acks()
            || self.quic.handshake_done_to_send
            || !self.pending_path_responses.is_empty()
        {
            if let Some(stream_id) = self.ready_send_streams.pop_front() {
                self.send_one_from_stream(stream_id, now).await;
            }
            if budget <= 1 || !self.can_send_more() || !self.can_pace_send(now) {
                return;
            }
            self.drain_ready_streams_batched(now, budget - 1).await;
            return;
        }
        let mut rem = budget;
        while rem > 0 {
            let sent = self.drain_ready_streams_batched(now, rem).await;
            if sent == 0 || self.ready_send_streams.is_empty() || !self.can_send_more() {
                break;
            }
            rem = rem.saturating_sub(sent);
            if !self.can_pace_send(now) {
                break;
            }
        }
    }

    async fn drain_ready_streams_batched(&mut self, now: Instant, budget: usize) -> usize {
        if !self.quic.has_app_keys() {
            return 0;
        }
        let mut queued = std::mem::take(&mut self.tx_batch);
        queued.clear();
        let mut tx_slab = take_tx_slab();
        let pkt_est = self.pmtu.chunk_size + 48;
        let max_pkts_by_bytes = (TX_SLAB_BATCH_BYTE_CAP / pkt_est.max(1)).max(1);
        let batch_cap = budget.min(UDP_TX_BATCH_MAX).min(max_pkts_by_bytes);
        let want_cap = (batch_cap.min(16) * pkt_est).min(TX_SLAB_MAX_RETAIN);
        if !self.ready_send_streams.is_empty() && tx_slab.capacity() < pkt_est {
            tx_slab.reserve(want_cap.max(pkt_est));
        }

        let mut inflight_add = 0usize;
        let pacing = self.pacing_params();
        let cwnd = pacing.cwnd_bytes;
        let max_frames_bytes = max_1rtt_frames_budget(self.pmtu.chunk_size);
        let mut produced = 0usize;

        for _ in 0..batch_cap {
            if !queued.is_empty() && tx_slab.len().saturating_add(pkt_est) > TX_SLAB_BATCH_BYTE_CAP
            {
                self.flush_tx_batch(&mut queued, &tx_slab, now).await;
                tx_slab.clear();
                inflight_add = 0;
            }
            let cur_inflight = self.reliability.inflight_bytes() + inflight_add;
            if cur_inflight > 0 && cur_inflight >= cwnd {
                break;
            }
            if cur_inflight > 0 && !self.pacer.ready(now, pacing) {
                break;
            }
            let Some(stream_id) = self.ready_send_streams.pop_front() else { break };
            let (frame, is_fin) = match self.next_stream_frame_capped(stream_id, usize::MAX) {
                StreamSendOutcome::Frame(f, fin) => (f, fin),
                StreamSendOutcome::Blocked => {
                    self.sync_flow_probe(Some(now), false);
                    continue;
                },
                StreamSendOutcome::Empty => continue,
            };
            // Coalesce tiny multi-stream frames via single-packet path.
            if !self.ready_send_streams.is_empty() && frame.encoded_len() + 20 <= max_frames_bytes {
                self.flush_tx_batch(&mut queued, &tx_slab, now).await;
                self.send_coalesced_streams((stream_id, frame, is_fin), max_frames_bytes, now)
                    .await;
                produced += 1;
                tx_slab.clear();
                inflight_add = 0;
                continue;
            }
            let Frame::Stream { stream_id: sid, offset, data } = frame else { continue };
            let pn = self.reliability.alloc_pn();
            let Some(keys) = self.quic.app_keys.as_ref() else { break };
            let (start, pn_off, pn_len) = qpkt::begin_short_packet(
                &mut tx_slab,
                self.quic.peer_cid,
                pn,
                self.reliability.largest_acked_pn_opt(),
                self.quic.key_phase,
            );
            qframe::encode_stream(&mut tx_slab, sid, offset, &data, is_fin, false);
            let wire_len = qpkt::seal_short_packet_in_place(
                &mut tx_slab,
                start,
                pn_off,
                pn_len,
                pn,
                keys.local.packet.as_ref(),
                keys.local.header.as_ref(),
            );
            let end = start + wire_len;
            inflight_add += wire_len;
            produced += 1;
            self.pacer.on_sent(now, wire_len, pacing);
            queued.push(PendingTx {
                pn,
                stream_id: sid,
                offset,
                data,
                is_fin,
                slab_range: start..end,
            });
        }

        if queued.is_empty() {
            return_tx_slab(tx_slab);
            self.tx_batch = queued;
            return produced;
        }
        self.flush_tx_batch(&mut queued, &tx_slab, now).await;
        return_tx_slab(tx_slab);
        self.tx_batch = queued;
        produced
    }

    async fn flush_tx_batch(&mut self, queued: &mut Vec<PendingTx>, tx_slab: &[u8], now: Instant) {
        if queued.is_empty() {
            return;
        }
        let mut items = [BatchSendItem(&[]); UDP_TX_BATCH_MAX];
        let mut send_count = 0usize;
        if self.config.outbound_filter.is_some() {
            let mut allowed = [false; UDP_TX_BATCH_MAX];
            for (i, p) in queued.iter().enumerate() {
                let frame = Frame::Stream {
                    stream_id: p.stream_id,
                    offset: p.offset,
                    data: p.data.clone(),
                };
                allowed[i] = self.filter_allows_pkt(p.pn, std::slice::from_ref(&frame));
            }
            for (i, p) in queued.iter().enumerate() {
                if allowed[i] {
                    items[send_count] = BatchSendItem(&tx_slab[p.slab_range.clone()]);
                    send_count += 1;
                }
            }
        } else {
            for (slot, p) in items[..queued.len()].iter_mut().zip(queued.iter()) {
                *slot = BatchSendItem(&tx_slab[p.slab_range.clone()]);
            }
            send_count = queued.len();
        }
        let (pkts_sent, bytes_sent) = self.send_batch_wire(&items[..send_count]).await;
        if pkts_sent > 0 {
            self.last_activity = now;
            self.metrics.pkts_sent.fetch_add(pkts_sent, Ordering::Relaxed);
            self.metrics.bytes_sent.fetch_add(bytes_sent, Ordering::Relaxed);
        }
        if self.fatal_transport_error.is_some() {
            queued.clear();
            return;
        }
        for p in queued.drain(..) {
            let wire_len = p.slab_range.len();
            self.reliability.insert_inflight_single_stream(
                p.pn,
                now,
                wire_len,
                (p.stream_id, p.offset, p.data),
            );
            if p.is_fin {
                self.retire_if_done(p.stream_id);
            }
        }
    }

    pub(super) fn next_stream_frame_capped(
        &mut self,
        stream_id: u64,
        max_data_cap: usize,
    ) -> StreamSendOutcome {
        let Some(state) = self.streams.get_mut(&stream_id) else {
            return StreamSendOutcome::Empty;
        };
        if !state.stopped_by_peer && !state.send_queue.is_empty() && !state.fin_sent {
            let stream_avail = state.peer_max_stream_data.saturating_sub(state.send_offset);
            let conn_avail = self.peer_max_data.saturating_sub(self.conn_data_sent);
            let avail = stream_avail.min(conn_avail);
            if avail == 0 {
                state.peer_blocked = true;
                state.in_ready_queue = false;
                self.blocked_send_streams.insert(stream_id);
                return StreamSendOutcome::Blocked;
            }
            let limit = self.pmtu.chunk_size.max(1).min(avail as usize).min(max_data_cap).max(1);
            let data = Self::pop_stream_chunk(&mut state.send_queue, &mut self.merge_slab, limit);
            state.queued_bytes = state.queued_bytes.saturating_sub(data.len());
            let offset = state.send_offset;
            state.send_offset += data.len() as u64;
            self.conn_data_sent = self.conn_data_sent.saturating_add(data.len() as u64);
            state.in_ready_queue = false;
            state.enqueue_ready(stream_id, &mut self.ready_send_streams);
            StreamSendOutcome::Frame(Frame::Stream { stream_id, offset, data }, false)
        } else if state.fin_queued && !state.fin_sent {
            state.fin_queued = false;
            state.fin_sent = true;
            state.in_ready_queue = false;
            let frame = Frame::Stream { stream_id, offset: state.send_offset, data: Bytes::new() };
            StreamSendOutcome::Frame(frame, true)
        } else {
            state.in_ready_queue = false;
            StreamSendOutcome::Empty
        }
    }

    pub(super) async fn send_one_from_stream(&mut self, stream_id: u64, now: Instant) {
        let (frame, is_fin) = match self.next_stream_frame_capped(stream_id, usize::MAX) {
            StreamSendOutcome::Frame(f, fin) => (f, fin),
            StreamSendOutcome::Blocked => {
                self.sync_flow_probe(Some(now), false);
                return;
            },
            StreamSendOutcome::Empty => return,
        };
        let max_frames_bytes = max_1rtt_frames_budget(self.pmtu.chunk_size);
        if !self.ready_send_streams.is_empty() && frame.encoded_len() + 20 <= max_frames_bytes {
            self.send_coalesced_streams((stream_id, frame, is_fin), max_frames_bytes, now).await;
            return;
        }
        self.send_stream_frame_packet(frame, now).await;
        if is_fin {
            self.retire_if_done(stream_id);
        }
    }

    async fn send_coalesced_streams(
        &mut self,
        (first_sid, first_frame, first_fin): (u64, Frame, bool),
        max_frames_bytes: usize,
        now: Instant,
    ) {
        let mut frames = self.reliability.frame_vec();
        let mut fin_sids = [0u64; 128];
        let mut fin_cnt = 0usize;
        let mut used = first_frame.encoded_len();
        frames.push(first_frame);
        if first_fin {
            fin_sids[0] = first_sid;
            fin_cnt = 1;
        }
        while used + 20 <= max_frames_bytes && frames.len() < 128 {
            let Some(sid) = self.ready_send_streams.pop_front() else { break };
            let cap = max_frames_bytes - used - 19;
            match self.next_stream_frame_capped(sid, cap) {
                StreamSendOutcome::Frame(f, is_fin) => {
                    used += f.encoded_len();
                    frames.push(f);
                    if is_fin && fin_cnt < fin_sids.len() {
                        fin_sids[fin_cnt] = sid;
                        fin_cnt += 1;
                    }
                },
                StreamSendOutcome::Blocked => self.sync_flow_probe(Some(now), false),
                StreamSendOutcome::Empty => {},
            }
        }
        self.emit_coalesced_fast(frames, now).await;
        for &sid in &fin_sids[..fin_cnt] {
            self.retire_if_done(sid);
        }
    }

    async fn emit_coalesced_fast(&mut self, mut frames: Vec<Frame>, now: Instant) {
        if !self.quic.has_app_keys() {
            self.reliability.recycle_frame_vec(frames);
            return;
        }
        let pn = self.reliability.alloc_pn();
        let mut wire = std::mem::take(&mut self.wire_scratch);
        wire.clear();
        let max_udp = (self.pmtu.chunk_size + QUIC_1RTT_OVERHEAD).min(MAX_DATAGRAM_SIZE);
        let (start, pn_off, pn_len) = qpkt::begin_short_packet(
            &mut wire,
            self.quic.peer_cid,
            pn,
            self.reliability.largest_acked_pn_opt(),
            self.quic.key_phase,
        );
        for f in &frames {
            encode_frame_quic(f, true, &mut wire);
        }
        let avail = max_udp.saturating_sub(wire.len() + 16);
        let wrote_hd = self.append_quic_trailer(avail, &mut wire, &mut frames, now);
        let mut wire_len = wire.len() + 16;
        if self.filter_allows_pkt(pn, &frames)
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
            self.send_slice_raw(&wire, now, true).await;
        }
        self.wire_scratch = wire;
        self.reliability.insert_inflight_with_handshake_done(pn, now, wire_len, (frames, wrote_hd));
    }

    fn append_quic_trailer(
        &mut self,
        avail: usize,
        out: &mut Vec<u8>,
        inflight: &mut Vec<Frame>,
        now: Instant,
    ) -> bool {
        let start_len = out.len();
        if avail >= 16 {
            let _ = self.reliability.encode_quic_ack(
                now,
                avail.min(MAX_ACK_WIRE_LEN),
                self.local_ack_delay_exp,
                out,
            );
        }
        let mut wrote_handshake_done = false;
        if self.quic.handshake_done_to_send && avail.saturating_sub(out.len() - start_len) >= 1 {
            qframe::encode_handshake_done(out);
            self.quic.handshake_done_to_send = false;
            wrote_handshake_done = true;
        }
        while avail.saturating_sub(out.len() - start_len) >= 9
            && let Some(token) = self.pending_path_responses.pop()
        {
            qframe::encode_path_response(out, token);
        }
        while avail.saturating_sub(out.len() - start_len) >= 20
            && let Some(ctrl) = self.pop_pending_control_frame()
        {
            encode_frame_quic(&ctrl, true, out);
            if ctrl.is_ack_eliciting() {
                inflight.push(ctrl);
            }
        }
        wrote_handshake_done
    }

    async fn send_stream_frame_packet(&mut self, frame: Frame, now: Instant) {
        if !self.quic.has_app_keys() {
            return;
        }
        let Frame::Stream { stream_id: sid, offset: off, data } = frame else {
            return;
        };
        let is_fin = data.is_empty();
        let max_udp =
            (QUIC_1RTT_OVERHEAD + self.pmtu.chunk_size.max(data.len())).min(MAX_DATAGRAM_SIZE);
        let pn = self.reliability.alloc_pn();
        let mut inflight = self.reliability.frame_vec();
        let mut wire = std::mem::take(&mut self.wire_scratch);
        wire.clear();
        let (start, pn_off, pn_len) = qpkt::begin_short_packet(
            &mut wire,
            self.quic.peer_cid,
            pn,
            self.reliability.largest_acked_pn_opt(),
            self.quic.key_phase,
        );
        // Reserve trailer room when pending ACKs or control frames exist; omit LEN if no trailer.
        let want_trailer = self.reliability.has_pending_acks()
            || !self.pending_max_stream_data.is_empty()
            || !self.pending_stop_sending.is_empty()
            || self.pending_max_data
            || self.quic.handshake_done_to_send
            || !self.pending_path_responses.is_empty();
        qframe::encode_stream(&mut wire, sid, off, &data, is_fin, want_trailer);
        let wrote_hd = if want_trailer {
            let avail = max_udp.saturating_sub(wire.len() + 16);
            self.append_quic_trailer(avail, &mut wire, &mut inflight, now)
        } else {
            false
        };
        inflight.insert(0, Frame::Stream { stream_id: sid, offset: off, data });
        let mut wire_len = wire.len() + 16;
        if self.filter_allows_pkt(pn, &inflight)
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
            self.send_slice_raw(&wire, now, true).await;
        }
        self.wire_scratch = wire;
        self.reliability.insert_inflight_with_handshake_done(
            pn,
            now,
            wire_len,
            (inflight, wrote_hd),
        );
    }

    /// Drains the high-priority retransmission queue through the unified `BytePacer`.
    pub(super) async fn drain_retx_queue(
        &mut self,
        now: Instant,
        budget: usize,
        bypass_pacer: bool,
    ) {
        if self.retx_queue.is_empty() || budget == 0 || !self.quic.has_app_keys() {
            return;
        }
        let base = self.pmtu.chunk_size.max(1);
        let pacing = self.pacing_params();
        let limit = budget.min(UDP_TX_BATCH_MAX);
        let mut batch_pkts: Vec<(Packet, std::ops::Range<usize>)> = Vec::new();
        let mut tx_slab = take_tx_slab();
        let mut sent = 0usize;

        while sent < limit && self.fatal_transport_error.is_none() {
            if !bypass_pacer && !self.pacer.ready(now, pacing) {
                break;
            }
            let Some(item) = self.retx_queue.pop_front() else {
                break;
            };
            let Some(pkt) = self.reliability.commit_retx_send(self.cid, item, now) else {
                continue;
            };
            sent += 1;
            let single_fits = matches!(
                pkt.frames.as_slice(),
                [Frame::Stream { data, .. }] if data.len() <= base && data.len() <= u16::MAX as usize
            );
            if single_fits {
                let allowed =
                    self.config.outbound_filter.as_ref().is_none_or(|f| f(&pkt, self.peer_addr));
                self.metrics.retx.fetch_add(1, Ordering::Relaxed);
                if allowed {
                    if let ([Frame::Stream { stream_id, offset, data }], Some(keys)) =
                        (pkt.frames.as_slice(), self.quic.app_keys.as_ref())
                    {
                        let pn = pkt.header.pn;
                        let (start, pn_off, pn_len) = qpkt::begin_short_packet(
                            &mut tx_slab,
                            self.quic.peer_cid,
                            pn,
                            self.reliability.largest_acked_pn_opt(),
                            self.quic.key_phase,
                        );
                        qframe::encode_stream(
                            &mut tx_slab,
                            *stream_id,
                            *offset,
                            data,
                            data.is_empty(),
                            false,
                        );
                        let wire_len = qpkt::seal_short_packet_in_place(
                            &mut tx_slab,
                            start,
                            pn_off,
                            pn_len,
                            pn,
                            keys.local.packet.as_ref(),
                            keys.local.header.as_ref(),
                        );
                        self.pacer.on_sent(now, wire_len, pacing);
                        batch_pkts.push((pkt, start..start + wire_len));
                        if batch_pkts.len() == UDP_TX_BATCH_MAX
                            || tx_slab.len().saturating_add(base + 48) > TX_SLAB_BATCH_BYTE_CAP
                        {
                            self.flush_retx_batch(&mut batch_pkts, &tx_slab).await;
                            tx_slab.clear();
                        }
                    } else {
                        self.reliability.recycle_frame_vec(pkt.frames);
                    }
                } else {
                    self.reliability.recycle_frame_vec(pkt.frames);
                }
            } else {
                self.flush_retx_batch(&mut batch_pkts, &tx_slab).await;
                tx_slab.clear();
                if self.fatal_transport_error.is_some() {
                    self.reliability.recycle_frame_vec(pkt.frames);
                    break;
                }
                self.send_retransmission(pkt, now).await;
            }
        }
        self.flush_retx_batch(&mut batch_pkts, &tx_slab).await;
        return_tx_slab(tx_slab);
    }

    async fn flush_retx_batch(
        &mut self,
        batch: &mut Vec<(Packet, std::ops::Range<usize>)>,
        tx_slab: &[u8],
    ) {
        if batch.is_empty() {
            return;
        }
        let mut items = [BatchSendItem(&[]); UDP_TX_BATCH_MAX];
        for (slot, (_, range)) in items[..batch.len()].iter_mut().zip(batch.iter()) {
            *slot = BatchSendItem(&tx_slab[range.clone()]);
        }
        let (pkts_sent, bytes_sent) = self.send_batch_wire(&items[..batch.len()]).await;
        if pkts_sent > 0 {
            self.metrics.pkts_sent.fetch_add(pkts_sent, Ordering::Relaxed);
            self.metrics.bytes_sent.fetch_add(bytes_sent, Ordering::Relaxed);
        }
        for (pkt, _) in batch.drain(..) {
            self.reliability.recycle_frame_vec(pkt.frames);
        }
    }

    pub(super) async fn send_retransmission(&mut self, retransmit: Packet, now: Instant) {
        let base = self.pmtu.chunk_size.max(1);
        let max_frames = max_1rtt_frames_budget(base);
        let total_frames_len: usize = retransmit.frames.iter().map(Frame::encoded_len).sum();
        let needs_split = retransmit
            .frames
            .iter()
            .any(|f| matches!(f, Frame::Stream { data, .. } if data.len() > base))
            || (retransmit.frames.len() > 1 && total_frames_len > max_frames);
        if !needs_split {
            self.metrics.retx.fetch_add(1, Ordering::Relaxed);
            self.send_raw_packet_with_activity(&retransmit, now, false).await;
            self.reliability.recycle_frame_vec(retransmit.frames);
            return;
        }
        if let Some((_, _, frames)) = self.reliability.remove_inflight(retransmit.header.pn) {
            self.reliability.recycle_frame_vec(frames);
        }
        let split = self.config.max_chunk_size.max(1);
        for frame in retransmit.frames {
            match frame {
                Frame::Stream { stream_id, offset, data } if data.len() > base => {
                    for start in (0..data.len()).step_by(split) {
                        let end = (start + split).min(data.len());
                        let f = Frame::Stream {
                            stream_id,
                            offset: offset + start as u64,
                            data: data.slice(start..end),
                        };
                        self.emit_single_frame(f, now, true).await;
                    }
                },
                other => self.emit_single_frame(other, now, true).await,
            }
        }
    }
}
