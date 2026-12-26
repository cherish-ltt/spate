use std::collections::VecDeque;
use std::io::IoSlice;
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::{Bytes, BytesMut};

use super::ConnectionActor;
use super::wire::{MAX_ACK_WIRE_LEN, stream_wire_header};
use crate::connection::fec::{FecMode, FecParityBlock, FecSource, MAX_FEC_GROUP_K};
use crate::protocol::{Frame, MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN, Packet, PacketHeader};
use crate::stream::StreamWriteCmd;
use crate::udp_batch::{BatchSendItem, UDP_TX_BATCH_MAX};

pub(super) struct PendingTx {
    pn: u64,
    stream_id: u64,
    offset: u64,
    data: Bytes,
    header: [u8; 35],
    is_fin: bool,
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
            *merge_slab = BytesMut::with_capacity(limit.max(16 * 1024));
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
        if self
            .ready_send_streams
            .front()
            .and_then(|sid| self.streams.get(sid))
            .is_some_and(|s| s.queued_bytes >= self.pmtu.chunk_size)
        {
            self.maybe_send_pmtu_probe(now).await;
        }
        // Drain pending ACK/control frames once before entering the batched data loop so
        // normal bulk data still takes the sendmmsg batch path instead of falling back to
        // single-packet syscalls whenever an ACK is pending.
        if !self.pending_max_stream_data.is_empty()
            || !self.pending_stop_sending.is_empty()
            || self.pending_max_data
            || self.reliability.has_pending_acks()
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
        self.drain_ready_streams_batched(now, budget).await;
    }

    async fn drain_ready_streams_batched(&mut self, now: Instant, budget: usize) {
        let mut queued = std::mem::take(&mut self.tx_batch);
        queued.clear();
        let mut inflight_add = 0usize;
        let pacing = self.pacing_params();
        let cwnd = pacing.cwnd_bytes;
        let max_frames_bytes =
            (19 + self.pmtu.chunk_size).min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN);

        for _ in 0..budget.min(UDP_TX_BATCH_MAX) {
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
                self.flush_tx_batch(&mut queued, now).await;
                self.send_coalesced_streams((stream_id, frame, is_fin), max_frames_bytes, now)
                    .await;
                inflight_add = 0;
                continue;
            }
            let Frame::Stream { stream_id: sid, offset, data } = frame else { continue };
            let pn = self.reliability.alloc_pn();
            let header = stream_wire_header(
                PacketHeader { cid: self.cid, pn },
                sid,
                offset,
                data.len() as u16,
            );
            let wire_len = 35 + data.len();
            inflight_add += wire_len;
            self.pacer.on_sent(now, wire_len, pacing);
            queued.push(PendingTx { pn, stream_id: sid, offset, data, header, is_fin });
        }

        if queued.is_empty() {
            self.tx_batch = queued;
            return;
        }
        self.flush_tx_batch(&mut queued, now).await;
        self.tx_batch = queued;
    }

    async fn flush_tx_batch(&mut self, queued: &mut Vec<PendingTx>, now: Instant) {
        if queued.is_empty() {
            return;
        }
        let mut items = [BatchSendItem { header: [0u8; 35], payload: &[] }; UDP_TX_BATCH_MAX];
        let mut send_count = 0usize;
        if self.config.outbound_filter.is_some() {
            let mut allowed = [false; UDP_TX_BATCH_MAX];
            for (i, p) in queued.iter().enumerate() {
                let frame = Frame::Stream {
                    stream_id: p.stream_id,
                    offset: p.offset,
                    data: p.data.clone(),
                };
                allowed[i] = self.filter_allows_pkt(p.pn, std::slice::from_ref(&frame), &[]);
            }
            for (i, p) in queued.iter().enumerate() {
                if allowed[i] {
                    items[send_count] = BatchSendItem { header: p.header, payload: &p.data };
                    send_count += 1;
                }
            }
        } else {
            for (slot, p) in items[..queued.len()].iter_mut().zip(queued.iter()) {
                *slot = BatchSendItem { header: p.header, payload: &p.data };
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
        let mut parity_blocks: Vec<FecParityBlock> = Vec::new();
        let fec_mode = self.config.fec_mode;
        let fec_active_loss = if matches!(fec_mode, FecMode::Off) {
            0.0
        } else {
            self.reliability.non_congested_loss_rate()
        };
        for p in queued.drain(..) {
            let wire_len = 35 + p.data.len();
            if let Some(block) = self.maybe_feed_fec(
                fec_mode,
                fec_active_loss,
                &p,
                self.ready_send_streams.is_empty(),
            ) {
                parity_blocks.push(block);
            }
            let mut frames = self.reliability.frame_vec();
            frames.push(Frame::Stream { stream_id: p.stream_id, offset: p.offset, data: p.data });
            self.reliability.insert_inflight(p.pn, now, wire_len, frames);
            if p.is_fin {
                self.retire_if_done(p.stream_id);
            }
        }
        for block in parity_blocks {
            self.emit_fec_parity(block, now).await;
        }
    }

    fn maybe_feed_fec(
        &mut self,
        mode: FecMode,
        non_congested_loss: f64,
        pkt: &PendingTx,
        queue_empty: bool,
    ) -> Option<FecParityBlock> {
        if pkt.data.is_empty() {
            return None;
        }
        let src =
            FecSource { pn: pkt.pn, stream_id: pkt.stream_id, offset: pkt.offset, data: &pkt.data };
        match mode {
            FecMode::Off => None,
            FecMode::Adaptive { loss_threshold_pct, group_size } => {
                let threshold = f64::from(loss_threshold_pct) / 100.0;
                if non_congested_loss < threshold {
                    self.fec_encoder.reset();
                    return None;
                }
                let flush_tail = pkt.is_fin || queue_empty;
                self.fec_encoder.push_source(src, group_size, flush_tail)
            },
            FecMode::TailOnly { loss_threshold_pct } => {
                let threshold = f64::from(loss_threshold_pct) / 100.0;
                if non_congested_loss < threshold {
                    self.fec_encoder.reset();
                    return None;
                }
                if pkt.is_fin || queue_empty {
                    self.fec_encoder.push_source(src, MAX_FEC_GROUP_K, true)
                } else {
                    let _ = self.fec_encoder.push_source(src, MAX_FEC_GROUP_K, false);
                    None
                }
            },
        }
    }

    async fn emit_fec_parity(&mut self, block: FecParityBlock, now: Instant) {
        let pacing = self.pacing_params();
        let pn = self.reliability.alloc_pn();
        let frame = Frame::FecParity {
            base_pn: block.base_pn,
            group_k: block.group_k,
            stream_id: block.stream_id,
            xor_offset: block.xor_offset,
            xor_len: block.xor_len,
            parity_data: block.parity_data,
        };
        let wire_len = PACKET_HEADER_LEN + frame.encoded_len();
        let mut frames = self.reliability.frame_vec();
        frames.push(frame);
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        self.pacer.on_sent(now, wire_len, pacing);
        self.send_raw_packet_with_activity(&pkt, now, false).await;
        self.metrics.fec_parity_sent.fetch_add(1, Ordering::Relaxed);
        self.reliability.recycle_frame_vec(pkt.frames);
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
        let max_frames_bytes =
            (19 + self.pmtu.chunk_size).min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN);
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
        self.emit_coalesced_fast(frames, (max_frames_bytes, used), now).await;
        for &sid in &fin_sids[..fin_cnt] {
            self.retire_if_done(sid);
        }
    }

    async fn emit_coalesced_fast(
        &mut self,
        mut frames: Vec<Frame>,
        (max_frames_bytes, used): (usize, usize),
        now: Instant,
    ) {
        let pn = self.reliability.alloc_pn();
        let mut wire = [0u8; MAX_DATAGRAM_SIZE];
        wire[..8].copy_from_slice(&self.cid.to_be_bytes());
        wire[8..16].copy_from_slice(&pn.to_be_bytes());
        let mut pos = 16usize;
        for f in &frames {
            if let Frame::Stream { stream_id, offset, data } = f {
                let hdr = stream_wire_header(
                    PacketHeader { cid: 0, pn: 0 },
                    *stream_id,
                    *offset,
                    data.len() as u16,
                );
                wire[pos..pos + 19].copy_from_slice(&hdr[16..]);
                wire[pos + 19..pos + 19 + data.len()].copy_from_slice(data);
                pos += 19 + data.len();
            }
        }
        let stream_frames_cnt = frames.len();
        let tlen = self.build_stream_trailer(
            max_frames_bytes.saturating_sub(used),
            &mut wire[pos..],
            &mut frames,
            now,
        );
        if self.filter_allows_pkt(pn, &frames[..stream_frames_cnt], &wire[pos..pos + tlen]) {
            self.send_slice_raw(&wire[..pos + tlen], now, true).await;
        }
        self.reliability.insert_inflight(pn, now, pos + tlen, frames);
    }

    fn build_stream_trailer(
        &mut self,
        avail: usize,
        out: &mut [u8],
        inflight: &mut Vec<Frame>,
        now: Instant,
    ) -> usize {
        let cap_bytes = avail.min(out.len());
        let mut tlen = 0usize;
        if cap_bytes >= 16
            && let Some(n) =
                self.reliability.encode_ack_wire(now, cap_bytes.min(MAX_ACK_WIRE_LEN), out)
        {
            tlen += n;
        }
        while cap_bytes.saturating_sub(tlen) >= 17
            && let Some(ctrl) = self.pop_pending_control_frame()
        {
            tlen += ctrl.put_control_wire(&mut out[tlen..]);
            if ctrl.is_ack_eliciting() {
                inflight.push(ctrl);
            }
        }
        tlen
    }

    async fn send_stream_frame_packet(&mut self, frame: Frame, now: Instant) {
        let Frame::Stream { stream_id: sid, offset: off, data } = frame else {
            return;
        };
        let max_udp = (35 + self.pmtu.chunk_size.max(data.len())).min(MAX_DATAGRAM_SIZE);
        let pn = self.reliability.alloc_pn();
        let hdr =
            stream_wire_header(PacketHeader { cid: self.cid, pn }, sid, off, data.len() as u16);
        let mut inflight = self.reliability.frame_vec();
        let mut trailer = [0u8; 2048];
        let tlen = self.build_stream_trailer(
            max_udp.saturating_sub(35 + data.len()),
            &mut trailer,
            &mut inflight,
            now,
        );
        let dlen = data.len();
        inflight.insert(0, Frame::Stream { stream_id: sid, offset: off, data });
        if self.filter_allows_pkt(pn, &inflight[..1], &trailer[..tlen]) {
            let Frame::Stream { data: ref payload, .. } = inflight[0] else { return };
            let iov = [IoSlice::new(&hdr), IoSlice::new(payload), IoSlice::new(&trailer[..tlen])];
            self.send_iov_wire(
                if tlen == 0 { &iov[..2] } else { &iov[..] },
                (35 + dlen + tlen, true),
                now,
            )
            .await;
        }
        self.reliability.insert_inflight(pn, now, 35 + dlen + tlen, inflight);
    }

    /// Drains the high-priority retransmission queue through the unified `BytePacer`.
    /// When `bypass_pacer` is true (bounded to 1-2 PTO/TLP probes), skips the pacer gate
    /// to prevent stop-and-wait deadlock while still accounting tokens via `pacer.on_sent`.
    pub(super) async fn drain_retx_queue(
        &mut self,
        now: Instant,
        budget: usize,
        bypass_pacer: bool,
    ) {
        if self.retx_queue.is_empty() || budget == 0 {
            return;
        }
        let base = self.pmtu.chunk_size.max(1);
        let pacing = self.pacing_params();
        let limit = budget.min(UDP_TX_BATCH_MAX);
        let mut batch_pkts: Vec<Packet> = Vec::new();
        let mut sent = 0usize;

        while sent < limit && self.fatal_transport_error.is_none() {
            if !bypass_pacer && !self.pacer.ready(now, pacing) {
                break;
            }
            let Some(mut pkt) = self.retx_queue.pop_front() else {
                break;
            };
            // Skip packets already retired (e.g. acknowledged via alias/sibling while queued).
            if !self.reliability.inflight_packets.contains_key(&pkt.header.pn) {
                self.reliability.recycle_frame_vec(pkt.frames);
                continue;
            }
            // Assign a fresh PN right at wire transmission time so packets that waited in
            // `retx_queue` are not falsely declared lost by ACK-gap thresholds while queued.
            pkt.header.pn = self.reliability.reassign_inflight_pn(pkt.header.pn, now);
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
                    let wire_len = match pkt.frames.as_slice() {
                        [Frame::Stream { data, .. }] => 35 + data.len(),
                        _ => 0,
                    };
                    self.pacer.on_sent(now, wire_len, pacing);
                    batch_pkts.push(pkt);
                    if batch_pkts.len() == UDP_TX_BATCH_MAX {
                        self.flush_retx_batch(&mut batch_pkts, now).await;
                    }
                } else {
                    self.reliability.recycle_frame_vec(pkt.frames);
                }
            } else {
                self.flush_retx_batch(&mut batch_pkts, now).await;
                if self.fatal_transport_error.is_some() {
                    self.reliability.recycle_frame_vec(pkt.frames);
                    break;
                }
                self.send_retransmission(pkt, now).await;
            }
        }
        self.flush_retx_batch(&mut batch_pkts, now).await;
    }

    async fn flush_retx_batch(&mut self, batch: &mut Vec<Packet>, _now: Instant) {
        if batch.is_empty() {
            return;
        }
        let mut items = [BatchSendItem { header: [0u8; 35], payload: &[] }; UDP_TX_BATCH_MAX];
        let mut count = 0usize;
        for pkt in batch.iter() {
            if let [Frame::Stream { stream_id, offset, data }] = pkt.frames.as_slice() {
                items[count] = BatchSendItem {
                    header: stream_wire_header(pkt.header, *stream_id, *offset, data.len() as u16),
                    payload: data,
                };
                count += 1;
            }
        }
        let (pkts_sent, bytes_sent) = self.send_batch_wire(&items[..count]).await;
        if pkts_sent > 0 {
            self.metrics.pkts_sent.fetch_add(pkts_sent, Ordering::Relaxed);
            self.metrics.bytes_sent.fetch_add(bytes_sent, Ordering::Relaxed);
        }
        for pkt in batch.drain(..) {
            self.reliability.recycle_frame_vec(pkt.frames);
        }
    }

    pub(super) async fn send_retransmission(&mut self, retransmit: Packet, now: Instant) {
        let base = self.pmtu.chunk_size.max(1);
        if !retransmit
            .frames
            .iter()
            .any(|f| matches!(f, Frame::Stream { data, .. } if data.len() > base))
        {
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
