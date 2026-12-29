use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use rustc_hash::FxHashMap;

use super::wire::max_1rtt_frames_budget;
use super::{ConnectionActor, StreamState};
use crate::budget::{
    AUTO_TUNE_BASE_BYTES, ActivityTier, LIGHT_CONN_RESERVE_BYTES, RECV_CONN_FLOOR,
    RECV_STREAM_FLOOR, SEND_CONN_FLOOR, conn_pool_share, idle_coalesce_delay,
};
use crate::protocol::Frame;
use crate::stream::{StreamWriteCmd, stream_send_limit};

pub(super) const FLOW_PROBE_MAX_BACKOFF: Duration = Duration::from_secs(5);

fn sync_tier_side(
    tier: &mut ActivityTier,
    idle_at: &mut Option<Instant>,
    desired: ActivityTier,
    now: Instant,
    coalesce: Duration,
) -> (ActivityTier, ActivityTier) {
    let prev = *tier;
    if desired.is_active() {
        *idle_at = None;
        let next = if prev == ActivityTier::Heavy || desired == ActivityTier::Heavy {
            ActivityTier::Heavy
        } else {
            ActivityTier::Light
        };
        *tier = next;
        (prev, next)
    } else if prev.is_active() {
        match *idle_at {
            None => *idle_at = Some(now + coalesce),
            Some(at) if now >= at => {
                *idle_at = None;
                *tier = ActivityTier::Idle;
                return (prev, ActivityTier::Idle);
            },
            Some(_) => {},
        }
        (prev, prev)
    } else {
        (prev, prev)
    }
}

pub(super) fn initial_recv_window(
    snap: crate::budget::BudgetSnapshot,
    max_conn_recv_bytes: Option<usize>,
) -> usize {
    let cap = max_conn_recv_bytes.unwrap_or(usize::MAX);
    let share = conn_pool_share(
        ActivityTier::Light,
        (
            snap.recv_pool,
            snap.recv_light_conns.saturating_add(1),
            snap.recv_heavy_conns,
            snap.single_conn_ratio,
        ),
        RECV_CONN_FLOOR,
        max_conn_recv_bytes,
    );
    let floor = RECV_CONN_FLOOR.min(cap);
    (snap.recv_pool / 4).min(share).min(AUTO_TUNE_BASE_BYTES).max(floor).min(cap).max(1)
}

impl ConnectionActor {
    pub(super) fn sync_flow_metrics(&self) {
        self.metrics.send_buffered.store(self.send_buffered_bytes, Ordering::Relaxed);
        self.metrics.recv_buffered.store(self.conn_unread_bytes, Ordering::Relaxed);
    }

    pub(super) fn release_conn_budget(&self, bytes: usize) {
        if bytes > 0 && !self.conn_flow.conn_budget.is_closed() {
            self.conn_flow.conn_budget.release(bytes);
        }
    }

    fn recv_stream_window(&self, active_streams: usize) -> u64 {
        let floor = (RECV_STREAM_FLOOR as u64).min(self.recv_conn_window.max(1));
        let share = self.recv_conn_window / (active_streams.max(1) as u64);
        share.max(floor).max(1)
    }

    /// Reconciles this connection's reserved receive credits with `BudgetPool` before any
    /// `MAX_DATA` advertisement:
    /// - When target window grows, reserves additional bytes from `BudgetPool` first (capped by
    ///   remaining pool capacity).
    /// - When target window shrinks or application reads drain credit, releases only excess
    ///   bytes above `max(target, sent_max_data - conn_bytes_read)` — never revoking an already
    ///   advertised `MAX_DATA` (RFC 9000 §4.1).
    pub(super) fn reconcile_recv_reservation(&mut self) {
        let outstanding = self.sent_max_data.saturating_sub(self.conn_bytes_read) as usize;
        let target = self.recv_conn_window as usize;
        let keep = target.max(outstanding);
        if self.recv_reserved > keep {
            let excess = self.recv_reserved - keep;
            self.budget_pool.release_recv(excess);
            self.recv_reserved = keep;
        } else if self.recv_reserved < target {
            let need = target - self.recv_reserved;
            let granted = self.budget_pool.reserve_recv_up_to(need);
            self.recv_reserved += granted;
        }
    }

    fn refresh_conn_advertisement(&mut self) {
        self.reconcile_recv_reservation();
        let conn_window = self.recv_conn_window.min(self.recv_reserved as u64);
        let prev_span =
            self.sent_max_data.saturating_sub(self.conn_adv_read).max(RECV_CONN_FLOOR as u64);
        let conn_threshold = (conn_window / 8).min(prev_span / 4).max(1);
        let new_conn_limit = self.conn_bytes_read.saturating_add(conn_window);
        let half_consumed = self.sent_max_data > 0
            && self.conn_bytes_recvd >= self.sent_max_data.saturating_sub(prev_span / 2);
        let window_grew = self.conn_bytes_read > 0
            && new_conn_limit.saturating_sub(self.sent_max_data) >= conn_threshold
            && (conn_window > AUTO_TUNE_BASE_BYTES as u64 || conn_window > prev_span);
        if new_conn_limit > self.sent_max_data
            && (self.sent_max_data == 0
                || self.conn_bytes_recvd >= self.sent_max_data
                || half_consumed
                || window_grew
                || self.conn_bytes_read.saturating_sub(self.conn_adv_read) >= conn_threshold)
        {
            self.pending_max_data = true;
        }
    }

    pub(super) fn refresh_recv_advertisements(&mut self) {
        self.refresh_conn_advertisement();
        let stream_window = self.recv_stream_window(self.active_recv_streams);
        for (&stream_id, state) in &self.streams {
            let prev_span = state
                .sent_max_stream_data
                .saturating_sub(state.adv_read)
                .max(RECV_STREAM_FLOOR as u64);
            let stream_threshold = (stream_window / 8).min(prev_span / 4).max(1);
            let new_stream_limit = state.bytes_read.saturating_add(stream_window);
            let half_consumed = state.sent_max_stream_data > 0
                && state.recv_end >= state.sent_max_stream_data.saturating_sub(prev_span / 2);
            let window_grew = state.bytes_read > 0
                && new_stream_limit.saturating_sub(state.sent_max_stream_data) >= stream_threshold
                && (self.recv_conn_window > AUTO_TUNE_BASE_BYTES as u64
                    || stream_window > prev_span);
            if !state.recv_stopped
                && new_stream_limit > state.sent_max_stream_data
                && (state.recv_end >= state.sent_max_stream_data
                    || half_consumed
                    || window_grew
                    || state.bytes_read.saturating_sub(state.adv_read) >= stream_threshold)
            {
                self.pending_max_stream_data.insert(stream_id);
            }
        }
    }

    /// 对端发送在途数据时已扣减连接信用。即使读半部已经丢弃，也要按最高偏移
    /// 结算一次，但不能把它算入缓冲或扣减其他流的未读字节。
    pub(super) fn credit_discarded_data(&mut self, stream_id: u64, end: u64) {
        let credited = match self.streams.get_mut(&stream_id) {
            Some(state) => &mut state.bytes_read,
            None => {
                if stream_id < self.closed_watermark[(stream_id & 3) as usize] {
                    // Compacted closed stream already saw FIN (`credited == u64::MAX`).
                    return;
                }
                self.closed_streams.get_mut(&stream_id).expect("retired stream")
            },
        };
        let delta = end.saturating_sub(*credited);
        let limit =
            self.sent_max_data.max(self.conn_bytes_read.saturating_add(self.recv_conn_window));
        if delta == 0 || delta > limit.saturating_sub(self.conn_bytes_recvd) {
            return;
        }
        *credited = end;
        self.conn_bytes_recvd += delta;
        self.conn_bytes_read += delta;
        self.refresh_conn_advertisement();
    }

    fn credit_connection_window(&mut self, freed: u64, consumed: u64) {
        if freed == 0 {
            return;
        }
        let now = Instant::now();
        self.conn_bytes_read = self.conn_bytes_read.saturating_add(freed);
        self.conn_unread_bytes = self.conn_unread_bytes.saturating_sub(freed as usize);
        if consumed > 0 {
            let recv_share = self.recv_pool_share();
            let expanded = self.recv_auto_tune.record_progress(
                consumed as usize,
                now,
                self.reliability.srtt(),
                recv_share,
            );
            let decayed = self.recv_auto_tune.maybe_decay(
                now,
                self.reliability.srtt(),
                self.conn_unread_bytes,
            );
            if expanded || decayed {
                self.apply_budget_snapshot();
            }
        }
        self.refresh_recv_advertisements();
        self.sync_flow_metrics();
    }

    pub(super) fn pop_pending_control_frame(&mut self) -> Option<Frame> {
        loop {
            if let Some(stream_id) = self.pending_max_stream_data.pop_first() {
                let window = self.recv_stream_window(self.active_recv_streams);
                if let Some(state) = self.streams.get_mut(&stream_id) {
                    let limit =
                        state.sent_max_stream_data.max(state.bytes_read.saturating_add(window));
                    state.sent_max_stream_data = limit;
                    state.adv_read = state.bytes_read;
                    return Some(Frame::MaxStreamData { stream_id, max_offset: limit });
                }
                continue;
            }
            if let Some(stream_id) = self.pending_stop_sending.pop_first() {
                return Some(Frame::StopSending { stream_id });
            }
            if self.pending_max_data {
                self.pending_max_data = false;
                self.reconcile_recv_reservation();
                let effective_window = self.recv_conn_window.min(self.recv_reserved as u64);
                let limit =
                    self.sent_max_data.max(self.conn_bytes_read.saturating_add(effective_window));
                self.sent_max_data = limit;
                self.conn_adv_read = self.conn_bytes_read;
                return Some(Frame::MaxData { max_offset: limit });
            }
            return None;
        }
    }

    pub(super) async fn flush_control_frames(&mut self, now: Instant) {
        if !self.quic.has_app_keys() {
            return;
        }
        if self.pending_max_stream_data.is_empty()
            && self.pending_stop_sending.is_empty()
            && !self.pending_max_data
            && !self.pending_max_streams_bidi
            && !self.pending_max_streams_uni
        {
            return;
        }
        if self.pending_max_streams_bidi || self.pending_max_streams_uni {
            let mut frames = Vec::new();
            if self.pending_max_streams_bidi {
                self.pending_max_streams_bidi = false;
                frames.push((true, self.local_max_streams_bidi));
            }
            if self.pending_max_streams_uni {
                self.pending_max_streams_uni = false;
                frames.push((false, self.local_max_streams_uni));
            }
            self.send_max_streams_frames(&frames, now).await;
        }
        if self.pending_max_stream_data.is_empty()
            && self.pending_stop_sending.is_empty()
            && !self.pending_max_data
        {
            return;
        }
        // Coalesce pending ACK + control frames into a single UDP packet whenever an ACK is
        // already pending, eliminating split pure-ACK + standalone-control packets.
        if self.reliability.has_pending_acks() {
            self.flush_pending_acks(now).await;
            if self.pending_max_stream_data.is_empty()
                && self.pending_stop_sending.is_empty()
                && !self.pending_max_data
            {
                return;
            }
        }
        let budget = max_1rtt_frames_budget(self.pmtu.chunk_size.max(1)).max(256);
        let mut frames = self.reliability.frame_vec();
        let mut used = 0usize;
        while let Some(frame) = self.pop_pending_control_frame() {
            let len = frame.encoded_len();
            if !frames.is_empty() && used + len > budget {
                let batch = std::mem::replace(&mut frames, self.reliability.frame_vec());
                self.emit_control_batch(batch, now).await;
                used = 0;
            }
            used += len;
            frames.push(frame);
        }
        if frames.is_empty() {
            self.reliability.recycle_frame_vec(frames);
        } else {
            self.emit_control_batch(frames, now).await;
        }
        // 只发送可靠控制帧时可能没有后续数据批次。
        self.sync_inflight_bytes();
    }

    pub(super) fn process_stream_credits(&mut self) {
        self.conn_flow.credits_dirty.store(false, Ordering::Release);
        let mut freed_total: u64 = 0;
        let mut became_idle = 0usize;
        for state in self.streams.values_mut() {
            if state.recv_stopped {
                continue;
            }
            let pending = state.shared.read_credits.swap(0, Ordering::AcqRel);
            if pending == 0 {
                continue;
            }
            let before_unread = state.recv_end.saturating_sub(state.bytes_read);
            state.bytes_read = state.bytes_read.saturating_add(pending);
            let after_unread = state.recv_end.saturating_sub(state.bytes_read);
            if before_unread > 0 && after_unread == 0 {
                became_idle += 1;
            }
            freed_total = freed_total.saturating_add(pending);
        }
        self.active_recv_streams = self.active_recv_streams.saturating_sub(became_idle);
        let mut consumed_total = freed_total;
        if !self.retired_recv_credits.is_empty() {
            let (retired_freed, retired_consumed) = self.reap_retired_credits();
            freed_total = freed_total.saturating_add(retired_freed);
            consumed_total = consumed_total.saturating_add(retired_consumed);
        }
        self.credit_connection_window(freed_total, consumed_total);
    }

    fn reap_retired_credits(&mut self) -> (u64, u64) {
        let (mut freed, mut consumed, mut became_idle) = (0u64, 0u64, 0usize);
        self.retired_recv_credits.retain(|_, (shared, unread)| {
            let pending = shared.read_credits.swap(0, Ordering::AcqRel) as usize;
            let app_read = pending.min(*unread);
            *unread -= app_read;
            let mut released = app_read;
            if shared.recv_dropped.load(Ordering::Acquire) {
                released = released.saturating_add(*unread);
                *unread = 0;
            }
            freed = freed.saturating_add(released as u64);
            consumed = consumed.saturating_add(app_read as u64);
            became_idle += usize::from(*unread == 0);
            *unread > 0
        });
        self.active_recv_streams = self.active_recv_streams.saturating_sub(became_idle);
        (freed, consumed)
    }

    pub(super) fn process_dropped_streams(&mut self) {
        let drops: Vec<_> = self
            .streams
            .iter()
            .filter_map(|(&id, state)| {
                let stop = !state.recv_stopped && state.shared.recv_dropped.load(Ordering::Acquire);
                let fin = !state.fin_sent
                    && !state.fin_queued
                    && state.shared.fin_pending.load(Ordering::Acquire);
                (stop || fin).then_some((id, stop, fin))
            })
            .collect();
        // 必须先观察补发请求，再排空通道：同一写半部在发布请求前已提交全部数据。
        // 此后其他流重新填满通道，也不必再推迟这条流的 FIN。
        self.drain_write_cmds(None);
        for (stream_id, stop, fin) in drops {
            if fin {
                self.enqueue_write_cmd_inner(StreamWriteCmd::Finish { stream_id });
            }
            if stop {
                self.stop_receiving_stream(stream_id);
                self.retire_if_done(stream_id);
            }
        }
        if !self.retired_recv_credits.is_empty() {
            self.process_stream_credits();
        }
        self.update_stream_limits();
    }

    fn stop_receiving_stream(&mut self, stream_id: u64) {
        let Some(state) = self.streams.get_mut(&stream_id) else {
            return;
        };
        let unread = state.recv_end.saturating_sub(state.bytes_read);
        self.active_recv_streams = self.active_recv_streams.saturating_sub(usize::from(unread > 0));
        state.bytes_read = state.recv_end;
        state.recv_stopped = true;
        self.conn_ooo_bytes = self.conn_ooo_bytes.saturating_sub(state.recv_buf.ooo_bytes());
        state.recv_buf.clear();
        state.app_tx = None;
        self.pending_max_stream_data.remove(&stream_id);
        self.pending_stop_sending.insert(stream_id);
        self.credit_connection_window(unread, 0);
    }

    fn record_stream_ack(&mut self, stream_id: u64, offset: u64, len: u64) -> usize {
        if let Some(state) = self.streams.get_mut(&stream_id) {
            return state
                .send_budget
                .as_mut()
                .map_or(0, |budget| budget.record_ack(offset, len) as usize);
        }
        if let Some(budget) = self.orphan_budgets.get_mut(&stream_id) {
            let delta = budget.record_ack(offset, len) as usize;
            if budget.is_complete() {
                self.orphan_budgets.remove(&stream_id);
            }
            return delta;
        }
        0
    }

    pub(super) fn release_acked_send_budget(&mut self) {
        let mut acked = std::mem::take(&mut self.reliability.acked_stream_data);
        if acked.is_empty() {
            self.reliability.acked_stream_data = acked;
            return;
        }
        acked.sort_unstable_by_key(|&(sid, off, _)| (sid, off));
        let (mut freed_total, mut cur) = (0usize, None::<(u64, usize)>);
        let flush_sid = |streams: &FxHashMap<u64, StreamState>, (sid, delta): (u64, usize)| {
            if delta > 0
                && let Some(st) = streams.get(&sid)
                && !st.shared.budget.is_closed()
            {
                st.shared.release_stream(delta);
            }
        };
        for &(sid, off, len) in &acked {
            let delta = self.record_stream_ack(sid, off, len);
            freed_total += delta;
            match &mut cur {
                Some((csid, acc)) if *csid == sid => *acc += delta,
                Some(prev) => {
                    flush_sid(&self.streams, *prev);
                    *prev = (sid, delta);
                },
                None => cur = Some((sid, delta)),
            }
        }
        if let Some(last) = cur {
            flush_sid(&self.streams, last);
        }
        acked.clear();
        self.reliability.acked_stream_data = acked;
        if freed_total > 0 {
            self.release_conn_budget(freed_total);
            self.send_buffered_bytes = self.send_buffered_bytes.saturating_sub(freed_total);
            // Drive send-side auto-tune strictly from deduplicated newly acknowledged bytes
            // (including out-of-order SACKs via `SendBudget::record_ack`) so retransmissions and
            // duplicate ACKs never inflate the effective throughput sample.
            let send_share = self.send_pool_share();
            if self.send_auto_tune.record_progress(
                freed_total,
                Instant::now(),
                self.reliability.srtt(),
                send_share,
            ) {
                self.apply_budget_snapshot();
            }
            self.update_stream_limits();
            self.sync_flow_metrics();
        }
    }

    pub(super) fn handle_max_stream_data(&mut self, stream_id: u64, max_offset: u64) {
        let Some(state) = self.streams.get_mut(&stream_id) else {
            return;
        };
        if max_offset <= state.peer_max_stream_data {
            return;
        }
        state.peer_max_stream_data = max_offset;
        if state.peer_blocked {
            state.peer_blocked = false;
            self.blocked_send_streams.remove(&stream_id);
            state.enqueue_ready(stream_id, &mut self.ready_send_streams);
        }
        self.sync_flow_probe(None, true);
    }

    pub(super) fn handle_max_data(&mut self, max_offset: u64) {
        if max_offset <= self.peer_max_data {
            return;
        }
        self.peer_max_data = max_offset;
        let (streams, ready) = (&mut self.streams, &mut self.ready_send_streams);
        self.blocked_send_streams.retain(|&stream_id| {
            let Some(state) = streams.get_mut(&stream_id) else {
                return false;
            };
            if state.peer_max_stream_data <= state.send_offset {
                return true;
            }
            state.peer_blocked = false;
            state.enqueue_ready(stream_id, ready);
            false
        });
        self.sync_flow_probe(None, true);
    }

    /// 返回是否可以确认该控制帧。对端可在第一次写入前就丢弃读半部。
    pub(super) fn handle_stop_sending(&mut self, stream_id: u64) -> bool {
        let Some(state) = self.streams.get_mut(&stream_id) else {
            if self.is_stream_closed(stream_id) {
                return true;
            }
            // 不提前创建可 accept 的流。暂存有上限，满时不静默 ACK 新请求。
            if self.early_peer_stops.len() >= self.config.max_concurrent_streams {
                return self.early_peer_stops.contains(&stream_id);
            }
            self.early_peer_stops.insert(stream_id);
            return true;
        };
        if state.stopped_by_peer {
            return true;
        }
        state.stopped_by_peer = true;
        state.shared.stopped.store(true, Ordering::Release);
        state.shared.close_stream_budget();
        state.send_queue.clear();
        state.queued_bytes = 0;
        state.peer_blocked = false;
        state.fin_queued = false;
        state.fin_sent = true;
        state.in_ready_queue = false;
        let remaining = state.send_budget.take().map_or(0, |b| b.remaining_unacked()) as usize;
        self.ready_send_streams.retain(|&id| id != stream_id);
        self.blocked_send_streams.remove(&stream_id);
        if remaining > 0 {
            self.release_conn_budget(remaining);
            self.send_buffered_bytes = self.send_buffered_bytes.saturating_sub(remaining);
        }
        self.update_stream_limits();
        self.sync_flow_metrics();
        self.sync_flow_probe(None, false);
        // StopSending 也能结束最后一个方向，此时不会再有 FIN 触发退役。
        self.retire_if_done(stream_id);
        true
    }

    pub(super) fn handle_window_probe(&mut self, stream_id: u64) {
        self.process_stream_credits();
        if self.streams.get(&stream_id).is_some_and(|state| !state.recv_stopped) {
            self.pending_max_stream_data.insert(stream_id);
        }
        self.pending_max_data = true;
    }

    pub(super) fn sync_flow_probe(&mut self, now: Option<Instant>, reset: bool) {
        if self.blocked_send_streams.is_empty() {
            self.flow_probe_at = None;
            self.flow_probe_backoff = Duration::ZERO;
        } else if reset || self.flow_probe_at.is_none() {
            let initial = self
                .reliability
                .pto_timeout(self.config.rto, self.peer_max_ack_delay)
                .min(FLOW_PROBE_MAX_BACKOFF);
            self.flow_probe_backoff = initial;
            self.flow_probe_at = Some(now.unwrap_or_else(Instant::now) + initial);
        }
    }

    pub(super) async fn send_flow_probe(&mut self, now: Instant) {
        let Some(stream_id) = self.blocked_send_streams.iter().next().copied() else {
            self.sync_flow_probe(None, false);
            return;
        };
        self.emit_single_frame(Frame::WindowProbe { stream_id }, now, false).await;
        let next = self
            .flow_probe_backoff
            .saturating_mul(2)
            .min(FLOW_PROBE_MAX_BACKOFF)
            .max(Duration::from_millis(1));
        self.flow_probe_backoff = next;
        self.flow_probe_at = Some(now + next);
    }

    pub(super) fn update_stream_limits(&mut self) {
        let limit =
            stream_send_limit(self.conn_flow.conn_budget.limit(), self.conn_flow.active_streams());
        if limit != self.stream_send_limit {
            self.stream_send_limit = limit;
            for state in self.streams.values() {
                state.shared.budget.set_limit(limit);
            }
        }
    }

    fn send_pool_share(&self) -> usize {
        let s = self.budget_pool.snapshot();
        conn_pool_share(
            self.send_tier,
            (s.send_pool, s.send_light_conns, s.send_heavy_conns, s.single_conn_ratio),
            SEND_CONN_FLOOR,
            self.config.max_send_buffer_bytes,
        )
    }

    pub(super) fn recv_pool_share(&self) -> usize {
        let s = self.budget_pool.snapshot();
        conn_pool_share(
            self.recv_tier,
            (s.recv_pool, s.recv_light_conns, s.recv_heavy_conns, s.single_conn_ratio),
            RECV_CONN_FLOOR,
            self.config.max_conn_recv_bytes,
        )
    }

    pub(super) fn maybe_decay_auto_tune(&mut self, now: Instant) {
        let srtt = self.reliability.srtt();
        let decayed = self.send_auto_tune.maybe_decay(now, srtt, self.send_buffered_bytes)
            | self.recv_auto_tune.maybe_decay(now, srtt, self.conn_unread_bytes);
        if decayed {
            self.apply_budget_snapshot();
        }
    }

    pub(super) fn apply_budget_snapshot(&mut self) {
        let send_active = self.send_tier.is_active();
        let send_share = self.send_pool_share();
        if send_active {
            self.send_auto_tune.clamp_to_share(send_share);
        }
        let send_limit = if send_active {
            send_share.min(self.send_auto_tune.target()).max(1)
        } else {
            send_share
        };
        self.conn_flow.conn_budget.set_limit(send_limit);
        let max_cwnd = match self.config.max_inflight_bytes {
            Some(cap) => cap,
            None if send_active => send_limit,
            None => send_limit.max(AUTO_TUNE_BASE_BYTES),
        };
        self.reliability.set_max_cwnd_bytes(max_cwnd);

        let recv_active = self.recv_tier.is_active();
        let recv_share = self.recv_pool_share();
        if recv_active {
            self.recv_auto_tune.clamp_to_share(recv_share);
        }
        let recv_window = if recv_active {
            recv_share.min(self.recv_auto_tune.target()).max(1)
        } else if self.conn_bytes_recvd == 0 {
            initial_recv_window(self.budget_pool.snapshot(), self.config.max_conn_recv_bytes)
        } else {
            recv_share
        } as u64;
        let changed = self.recv_conn_window != recv_window;
        self.recv_conn_window = recv_window;
        self.update_stream_limits();
        if recv_active || self.conn_bytes_recvd == 0 || self.conn_unread_bytes > 0 {
            self.reconcile_recv_reservation();
            if changed
                || (self.recv_reserved as u64)
                    > self.sent_max_data.saturating_sub(self.conn_bytes_read)
            {
                self.refresh_recv_advertisements();
            }
        }
    }

    pub(super) fn maybe_sync_budget_activity(&mut self) {
        let now = Instant::now();
        let conn_budget = &self.conn_flow.conn_budget;
        let send_used = conn_budget.used();
        let send_now = !conn_budget.is_closed() && send_used > 0;
        let heavy_thresh = LIGHT_CONN_RESERVE_BYTES * 3 / 4;
        let desired_send = if !send_now {
            ActivityTier::Idle
        } else if send_used >= heavy_thresh
            || !self.blocked_send_streams.is_empty()
            || self.send_auto_tune.target() > AUTO_TUNE_BASE_BYTES
        {
            ActivityTier::Heavy
        } else {
            ActivityTier::Light
        };

        let recv_now = self.conn_unread_bytes > 0 || std::mem::take(&mut self.recv_activity_seen);
        if recv_now && !self.recv_tier.is_active() {
            self.recv_active_base_bytes = self.conn_bytes_recvd;
        }
        let desired_recv = if !recv_now {
            ActivityTier::Idle
        } else if self.conn_unread_bytes >= heavy_thresh
            || self.recv_auto_tune.target() > AUTO_TUNE_BASE_BYTES
            || self.conn_bytes_recvd.saturating_sub(self.recv_active_base_bytes)
                >= LIGHT_CONN_RESERVE_BYTES as u64
        {
            ActivityTier::Heavy
        } else {
            ActivityTier::Light
        };

        let coalesce = idle_coalesce_delay(self.reliability.srtt());
        let send_tr = sync_tier_side(
            &mut self.send_tier,
            &mut self.send_idle_at,
            desired_send,
            now,
            coalesce,
        );
        let recv_tr = sync_tier_side(
            &mut self.recv_tier,
            &mut self.recv_idle_at,
            desired_recv,
            now,
            coalesce,
        );
        if send_tr.0 != send_tr.1 || recv_tr.0 != recv_tr.1 {
            let recv_became_idle = recv_tr.0.is_active()
                && recv_tr.1 == ActivityTier::Idle
                && self.conn_unread_bytes == 0;
            if recv_became_idle {
                let release = std::mem::take(&mut self.recv_reserved);
                self.budget_pool.release_recv(release);
            }
            self.budget_pool.set_tiers(send_tr, recv_tr);
            if !recv_became_idle {
                self.apply_budget_snapshot();
            } else {
                // Still sync send-side budget if send tier changed, without re-reserving recv.
                let send_active = self.send_tier.is_active();
                let send_share = self.send_pool_share();
                if send_active {
                    self.send_auto_tune.clamp_to_share(send_share);
                }
                let send_limit = if send_active {
                    send_share.min(self.send_auto_tune.target()).max(1)
                } else {
                    send_share
                };
                self.conn_flow.conn_budget.set_limit(send_limit);
                self.update_stream_limits();
            }
            if send_tr.1 == ActivityTier::Idle
                && self.send_buffered_bytes == 0
                && self.reliability.inflight_len() == 0
            {
                self.merge_slab = BytesMut::new();
                self.wire_scratch = Vec::new();
                self.tx_batch = Vec::new();
                self.reliability.shrink_idle();
                if self.retx_queue.is_empty() {
                    self.retx_queue.shrink_to(0);
                }
                if self.ready_send_streams.is_empty() {
                    self.ready_send_streams.shrink_to(0);
                }
            }
            if recv_tr.1 == ActivityTier::Idle && self.conn_unread_bytes == 0 {
                self.eof_scratch = Vec::new();
                self.recv_rx.clear_and_release();
                if self.closed_streams.is_empty() {
                    self.closed_streams.shrink_to(0);
                }
                if self.send_tier == ActivityTier::Idle
                    && self.send_buffered_bytes == 0
                    && self.reliability.inflight_len() == 0
                {
                    self.merge_slab = BytesMut::new();
                    self.wire_scratch = Vec::new();
                    self.tx_batch = Vec::new();
                    self.reliability.shrink_idle();
                }
            }
        }
    }
}
