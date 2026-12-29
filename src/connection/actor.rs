use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use rustc_hash::FxHashMap;
use socket2::SockAddr;
use tokio::net::UdpSocket;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time;

use self::send::PendingTx;
use super::auto_tune::AutoTuneWindow;
use super::handle::{
    CloseInfo, ConnCmd, Connection, ConnectionIngress, ConnectionInner, ConnectionMetrics,
    QuicRoleInit,
};
use super::pacer::{BytePacer, PacingParams};
use super::pmtu::PmtuState;
use super::reliability::{PtoMode, QueuedRetx, ReliabilityState};
use crate::budget::{
    AUTO_TUNE_BASE_BYTES, ActivityTier, BudgetPool, BudgetSnapshot, INITIAL_PEER_CONN_WINDOW,
    INITIAL_PEER_STREAM_WINDOW, RECV_CONN_FLOOR, SEND_CONN_FLOOR,
};
use crate::endpoint::{BatchPool, EndpointConfig, PktBatch, recv_datagram_into_slab};
use crate::protocol::{AckRange, Frame, MAX_DATAGRAM_SIZE};
use crate::quic::crypto_space::QuicCryptoEngine;
use crate::quic::packet::ConnectionId;
use crate::quic::transport_params::TransportParameters;
use crate::stream::{
    ConnFlowShared, RecvStream, SendStream, Stream, StreamRecvBuffer, StreamShared, StreamWriteCmd,
    stream_send_limit,
};
use crate::udp_batch::RxSlab;

mod flow;
mod recv;
mod send;
mod wire;

const WRITE_CHANNEL_CAPACITY: usize = 64;

struct StreamState {
    send_offset: u64,
    fin_sent: bool,
    send_queue: VecDeque<Bytes>,
    queued_bytes: usize,
    fin_queued: bool,
    in_ready_queue: bool,
    recv_buf: StreamRecvBuffer,
    app_tx: Option<mpsc::UnboundedSender<Bytes>>,
    recv_end: u64,
    bytes_read: u64,
    adv_read: u64,
    sent_max_stream_data: u64,
    recv_stopped: bool,
    peer_fin_seen: bool,
    peer_max_stream_data: u64,
    peer_blocked: bool,
    stopped_by_peer: bool,
    send_budget: Option<SendBudget>,
    shared: Arc<StreamShared>,
}

impl StreamState {
    fn new(app_tx: Option<mpsc::UnboundedSender<Bytes>>, shared: Arc<StreamShared>) -> Self {
        Self {
            send_offset: 0,
            fin_sent: false,
            send_queue: VecDeque::new(),
            queued_bytes: 0,
            fin_queued: false,
            in_ready_queue: false,
            recv_buf: StreamRecvBuffer::new(),
            app_tx,
            recv_end: 0,
            bytes_read: 0,
            adv_read: 0,
            sent_max_stream_data: 0,
            recv_stopped: false,
            peer_fin_seen: false,
            peer_max_stream_data: INITIAL_PEER_STREAM_WINDOW,
            peer_blocked: false,
            stopped_by_peer: false,
            send_budget: Some(SendBudget::default()),
            shared,
        }
    }

    #[inline]
    fn enqueue_ready(&mut self, stream_id: u64, ready: &mut VecDeque<u64>) {
        if !self.in_ready_queue && (!self.send_queue.is_empty() || self.fin_queued) {
            self.in_ready_queue = true;
            ready.push_back(stream_id);
        }
    }
}

#[derive(Default)]
struct SendBudget {
    acked_offset: u64,
    written_end: u64,
    acked_bytes: u64,
    acked_ranges: BTreeMap<u64, u64>,
}

impl SendBudget {
    #[inline]
    fn remaining_unacked(&self) -> u64 {
        self.written_end.saturating_sub(self.acked_bytes)
    }

    #[inline]
    fn is_complete(&self) -> bool {
        self.acked_bytes >= self.written_end
    }

    /// Records an acknowledged byte range `[offset, offset + len)` and immediately returns the
    /// exact number of newly acknowledged (deduplicated) bytes, even when out-of-order SACKs sit
    /// behind an earlier gap. Total returned bytes are strictly bounded by `written_end`.
    fn record_ack(&mut self, offset: u64, len: u64) -> u64 {
        let end = offset.saturating_add(len).min(self.written_end);
        if end <= offset || end <= self.acked_offset {
            return 0;
        }
        let req_start = offset.max(self.acked_offset);
        let req_end = end;
        let (mut start, mut finish) = (req_start, req_end);
        let mut already_acked = 0u64;
        while let Some((&k, &re)) =
            self.acked_ranges.range(..=finish).rev().find(|&(_, &re)| re >= start)
        {
            self.acked_ranges.remove(&k);
            let ov_start = req_start.max(k);
            let ov_end = req_end.min(re);
            if ov_end > ov_start {
                already_acked += ov_end - ov_start;
            }
            start = start.min(k);
            finish = finish.max(re);
        }
        let newly_acked = (req_end - req_start).saturating_sub(already_acked);
        self.acked_bytes = self.acked_bytes.saturating_add(newly_acked);
        if start == self.acked_offset {
            self.acked_offset = finish;
            while self.acked_ranges.first_key_value().is_some_and(|(&k, _)| k <= self.acked_offset)
            {
                if let Some((_, re)) = self.acked_ranges.pop_first() {
                    self.acked_offset = self.acked_offset.max(re);
                }
            }
        } else {
            self.acked_ranges.insert(start, finish);
        }
        newly_acked
    }
}

type BuiltActor = (
    ConnectionActor,
    watch::Receiver<SocketAddr>,
    mpsc::Sender<ConnCmd>,
    mpsc::UnboundedReceiver<Stream>,
    mpsc::UnboundedReceiver<RecvStream>,
    Arc<OnceLock<Vec<u8>>>,
    Arc<ConnectionMetrics>,
);

pub(crate) fn spawn_connection(
    addr: (u64, SocketAddr),
    ingress: ConnectionIngress,
    config: EndpointConfig,
    flags: (bool, bool),
    budget: Arc<BudgetPool>,
) -> io::Result<Connection> {
    let (actor, peer_addr_rx, cmd_tx, rx, uni_rx, negotiated_alpn, metrics) =
        ConnectionActor::build(addr, ingress, config, flags, budget)?;
    let inner = ConnectionInner {
        cid: addr.0,
        peer_addr_rx,
        cmd_tx,
        accept_stream_rx: tokio::sync::Mutex::new(rx),
        accept_uni_rx: tokio::sync::Mutex::new(uni_rx),
        negotiated_alpn,
        metrics,
        actor_handle: tokio::spawn(actor.run()),
    };
    Ok(Connection { inner: Arc::new(inner) })
}

struct ConnectionActor {
    cid: u64,
    quic: QuicCryptoEngine,
    handshake_tx: Option<oneshot::Sender<io::Result<()>>>,
    negotiated_alpn: Arc<OnceLock<Vec<u8>>>,
    local_ack_delay_exp: u8,
    local_initial_stream_data: u64,
    peer_ack_delay_exp: u8,
    peer_max_ack_delay: Duration,
    peer_initial_stream_data_bidi_local: u64,
    peer_initial_stream_data_bidi_remote: u64,
    peer_initial_stream_data_uni: u64,
    peer_max_streams_bidi: u64,
    peer_max_streams_uni: u64,
    local_max_streams_bidi: u64,
    local_max_streams_uni: u64,
    pending_max_streams_bidi: bool,
    pending_max_streams_uni: bool,
    next_local_bidi_id: u64,
    next_local_uni_id: u64,
    pending_path_responses: Vec<[u8; 8]>,
    pending_path_challenge: Option<[u8; 8]>,
    socket: Arc<UdpSocket>,
    listen_sockets: [Option<Arc<UdpSocket>>; 2],
    cur_socket_idx: u8,
    peer_addr: SocketAddr,
    peer_sockaddr: SockAddr,
    peer_addr_tx: watch::Sender<SocketAddr>,
    pkt_rx: mpsc::Receiver<PktBatch>,
    recv_error: Arc<OnceLock<io::ErrorKind>>,
    recv_error_notify: Arc<Notify>,
    fatal_transport_error: Option<io::ErrorKind>,
    batch_pool: BatchPool,
    cmd_rx: mpsc::Receiver<ConnCmd>,
    write_tx: mpsc::Sender<StreamWriteCmd>,
    write_rx: mpsc::Receiver<StreamWriteCmd>,
    accept_stream_tx: mpsc::UnboundedSender<Stream>,
    accept_uni_tx: mpsc::UnboundedSender<RecvStream>,
    reliability: ReliabilityState,
    streams: FxHashMap<u64, StreamState>,
    // 每类流（stream_id & 3）连续已完全结清（credited == u64::MAX）的低水位线，避免万次开关流无限增长。
    closed_watermark: [u64; 4],
    // 仅记录高于水位线或仍待结算迟到数据的已退役流 ID → 已归还连接信用的末偏移。
    closed_streams: FxHashMap<u64, u64>,
    wire_scratch: Vec<u8>,
    merge_slab: BytesMut,
    tx_batch: Vec<PendingTx>,
    eof_scratch: Vec<u64>,
    ack_ranges_scratch: Vec<AckRange>,
    recv_rx: RxSlab,
    own_socket: bool,
    flush_waiters: Vec<oneshot::Sender<io::Result<()>>>,
    metrics: Arc<ConnectionMetrics>,
    last_activity: Instant,
    pmtu: PmtuState,
    retx_queue: VecDeque<QueuedRetx>,
    ready_send_streams: VecDeque<u64>,
    pending_max_stream_data: BTreeSet<u64>,
    pending_stop_sending: BTreeSet<u64>,
    early_peer_stops: BTreeSet<u64>,
    pending_max_data: bool,
    sent_max_data: u64,
    conn_adv_read: u64,
    conn_bytes_recvd: u64,
    conn_bytes_read: u64,
    conn_unread_bytes: usize,
    conn_ooo_bytes: usize,
    conn_data_sent: u64,
    peer_max_data: u64,
    blocked_send_streams: BTreeSet<u64>,
    flow_probe_at: Option<Instant>,
    flow_probe_backoff: Duration,
    conn_flow: Arc<ConnFlowShared>,
    orphan_budgets: FxHashMap<u64, SendBudget>,
    send_buffered_bytes: usize,
    send_tier: ActivityTier,
    recv_tier: ActivityTier,
    recv_activity_seen: bool,
    recv_active_base_bytes: u64,
    send_idle_at: Option<Instant>,
    recv_idle_at: Option<Instant>,
    send_auto_tune: AutoTuneWindow,
    recv_auto_tune: AutoTuneWindow,
    active_recv_streams: usize,
    recv_conn_window: u64,
    recv_reserved: usize,
    budget_pool: Arc<BudgetPool>,
    budget_rx: watch::Receiver<BudgetSnapshot>,
    stream_send_limit: usize,
    retired_recv_credits: FxHashMap<u64, (Arc<StreamShared>, usize)>,
    pacer: BytePacer,
    config: EndpointConfig,
    is_server: bool,
    is_connected: bool,
}

impl Drop for ConnectionActor {
    fn drop(&mut self) {
        self.terminate_actor(CloseInfo::ActorStopped);
        self.budget_pool
            .set_tiers((self.send_tier, ActivityTier::Idle), (self.recv_tier, ActivityTier::Idle));
        let reserved = std::mem::take(&mut self.recv_reserved);
        self.budget_pool.release_recv(reserved);
    }
}

impl ConnectionActor {
    fn build(
        (cid, peer_addr): (u64, SocketAddr),
        ingress: ConnectionIngress,
        config: EndpointConfig,
        (is_server, is_connected): (bool, bool),
        budget_pool: Arc<BudgetPool>,
    ) -> io::Result<BuiltActor> {
        let ConnectionIngress {
            socket,
            listen_sockets,
            cur_socket_idx,
            pkt_rx,
            recv_error,
            recv_error_notify,
            batch_pool,
            quic_role,
        } = ingress;
        let (peer_addr_tx, peer_addr_rx) = watch::channel(peer_addr);
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (write_tx, write_rx) = mpsc::channel(WRITE_CHANNEL_CAPACITY);
        let (accept_stream_tx, accept_stream_rx) = mpsc::unbounded_channel();
        let (accept_uni_tx, accept_uni_rx) = mpsc::unbounded_channel();
        let negotiated_alpn = Arc::new(OnceLock::new());
        let metrics = Arc::new(ConnectionMetrics::default());
        let now = Instant::now();
        let initial_send_limit =
            config.max_send_buffer_bytes.map_or(SEND_CONN_FLOOR, |c| SEND_CONN_FLOOR.min(c)).max(1);
        let snap = budget_pool.snapshot();
        let avail = budget_pool.recv_available();
        let desired_init = flow::initial_recv_window(snap, config.max_conn_recv_bytes)
            .min(avail.saturating_div(2).max(RECV_CONN_FLOOR.min(avail)));
        let recv_reserved = budget_pool.reserve_recv_up_to(desired_init);
        let initial_recv_window = recv_reserved as u64;
        let local_cid = ConnectionId::from_u64(cid);
        let local_ack_delay_exp = 3u8;
        let local_max_streams = config.max_concurrent_streams as u64;
        let (quic, handshake_tx) = match quic_role {
            QuicRoleInit::Client { server_name, tls_config, initial_dcid, handshake_tx } => {
                let tp = TransportParameters {
                    original_destination_connection_id: None,
                    initial_source_connection_id: Some(local_cid),
                    max_idle_timeout_ms: config.idle_timeout.map_or(0, |d| d.as_millis() as u64),
                    max_udp_payload_size: MAX_DATAGRAM_SIZE as u64,
                    initial_max_data: initial_recv_window,
                    initial_max_stream_data_bidi_local: initial_recv_window,
                    initial_max_stream_data_bidi_remote: initial_recv_window,
                    initial_max_stream_data_uni: initial_recv_window,
                    initial_max_streams_bidi: local_max_streams,
                    initial_max_streams_uni: local_max_streams,
                    ack_delay_exponent: local_ack_delay_exp,
                    max_ack_delay_ms: config.ack_delay.as_millis().max(1) as u64,
                    active_connection_id_limit: 4,
                };
                let eng = QuicCryptoEngine::new_client(
                    local_cid,
                    initial_dcid,
                    &server_name,
                    tls_config,
                    &tp,
                )?;
                (eng, Some(handshake_tx))
            },
            QuicRoleInit::Server { client_scid, original_dcid, tls_config, handshake_tx } => {
                let tp = TransportParameters {
                    original_destination_connection_id: Some(original_dcid),
                    initial_source_connection_id: Some(local_cid),
                    max_idle_timeout_ms: config.idle_timeout.map_or(0, |d| d.as_millis() as u64),
                    max_udp_payload_size: MAX_DATAGRAM_SIZE as u64,
                    initial_max_data: initial_recv_window,
                    initial_max_stream_data_bidi_local: initial_recv_window,
                    initial_max_stream_data_bidi_remote: initial_recv_window,
                    initial_max_stream_data_uni: initial_recv_window,
                    initial_max_streams_bidi: local_max_streams,
                    initial_max_streams_uni: local_max_streams,
                    ack_delay_exponent: local_ack_delay_exp,
                    max_ack_delay_ms: config.ack_delay.as_millis().max(1) as u64,
                    active_connection_id_limit: 4,
                };
                let eng = QuicCryptoEngine::new_server(
                    local_cid,
                    client_scid,
                    original_dcid,
                    tls_config,
                    &tp,
                )?;
                (eng, Some(handshake_tx))
            },
        };
        let initial_max_cwnd = config.max_inflight_bytes.unwrap_or(AUTO_TUNE_BASE_BYTES);
        let mut reliability = ReliabilityState::new(
            config.initial_cwnd_bytes,
            config.min_cwnd_bytes,
            initial_max_cwnd,
            config.fast_loss_threshold,
        );
        let initial_peer_max_ack_delay = config.ack_delay;
        reliability.set_peer_max_ack_delay(initial_peer_max_ack_delay);
        let pmtu = PmtuState::new(config.max_chunk_size);
        metrics.cwnd_bytes.store(reliability.cwnd_bytes(), Ordering::Relaxed);
        metrics.pmtu_chunk_size.store(pmtu.chunk_size, Ordering::Relaxed);
        let budget_rx = budget_pool.subscribe();
        let mut recv_rx = RxSlab::new();
        if config.max_chunk_size + 64 > crate::udp_batch::RX_DEFAULT_STRIDE {
            recv_rx.ensure_stride(config.max_chunk_size + 64);
        }
        let actor = Self {
            cid,
            quic,
            handshake_tx,
            negotiated_alpn: negotiated_alpn.clone(),
            local_ack_delay_exp,
            local_initial_stream_data: initial_recv_window,
            peer_ack_delay_exp: 3,
            peer_max_ack_delay: initial_peer_max_ack_delay,
            peer_initial_stream_data_bidi_local: INITIAL_PEER_STREAM_WINDOW,
            peer_initial_stream_data_bidi_remote: INITIAL_PEER_STREAM_WINDOW,
            peer_initial_stream_data_uni: INITIAL_PEER_STREAM_WINDOW,
            peer_max_streams_bidi: local_max_streams,
            peer_max_streams_uni: local_max_streams,
            local_max_streams_bidi: local_max_streams,
            local_max_streams_uni: local_max_streams,
            pending_max_streams_bidi: false,
            pending_max_streams_uni: false,
            next_local_bidi_id: u64::from(is_server),
            next_local_uni_id: if is_server { 3 } else { 2 },
            pending_path_responses: Vec::new(),
            pending_path_challenge: None,
            socket,
            listen_sockets,
            cur_socket_idx,
            peer_addr,
            peer_sockaddr: SockAddr::from(peer_addr),
            peer_addr_tx,
            pkt_rx,
            recv_error,
            recv_error_notify,
            fatal_transport_error: None,
            batch_pool,
            cmd_rx,
            write_tx,
            write_rx,
            accept_stream_tx,
            accept_uni_tx,
            reliability,
            streams: FxHashMap::default(),
            closed_watermark: [0, 1, 2, 3],
            closed_streams: FxHashMap::default(),
            wire_scratch: Vec::new(),
            merge_slab: BytesMut::new(),
            tx_batch: Vec::new(),
            eof_scratch: Vec::new(),
            ack_ranges_scratch: Vec::new(),
            recv_rx,
            own_socket: false,
            flush_waiters: Vec::new(),
            metrics: metrics.clone(),
            last_activity: now,
            pmtu,
            retx_queue: VecDeque::new(),
            ready_send_streams: VecDeque::new(),
            pending_max_stream_data: BTreeSet::new(),
            pending_stop_sending: BTreeSet::new(),
            early_peer_stops: BTreeSet::new(),
            pending_max_data: false,
            sent_max_data: initial_recv_window,
            conn_adv_read: 0,
            conn_bytes_recvd: 0,
            conn_bytes_read: 0,
            conn_unread_bytes: 0,
            conn_ooo_bytes: 0,
            conn_data_sent: 0,
            peer_max_data: INITIAL_PEER_CONN_WINDOW,
            blocked_send_streams: BTreeSet::new(),
            flow_probe_at: None,
            flow_probe_backoff: Duration::ZERO,
            conn_flow: ConnFlowShared::new(initial_send_limit),
            orphan_budgets: FxHashMap::default(),
            send_buffered_bytes: 0,
            send_tier: ActivityTier::Idle,
            recv_tier: ActivityTier::Idle,
            recv_activity_seen: false,
            recv_active_base_bytes: 0,
            send_idle_at: None,
            recv_idle_at: None,
            send_auto_tune: AutoTuneWindow::new(now),
            recv_auto_tune: AutoTuneWindow::new(now),
            active_recv_streams: 0,
            recv_conn_window: initial_recv_window,
            recv_reserved,
            budget_pool,
            budget_rx,
            stream_send_limit: stream_send_limit(initial_send_limit, 0),
            retired_recv_credits: FxHashMap::default(),
            pacer: BytePacer::new(now),
            config,
            is_server,
            is_connected,
        };
        Ok((actor, peer_addr_rx, cmd_tx, accept_stream_rx, accept_uni_rx, negotiated_alpn, metrics))
    }

    pub(super) fn fail_handshake(&mut self, err: io::Error) {
        if let Some(tx) = self.handshake_tx.take() {
            let _ = tx.send(Err(err));
        }
    }

    pub(super) async fn maybe_complete_handshake(&mut self, now: Instant) {
        if !self.quic.handshake_complete {
            return;
        }
        if let Some(alpn) = self.quic.alpn.as_ref() {
            let _ = self.negotiated_alpn.set(alpn.clone());
        }
        if let Some(tx) = self.handshake_tx.take() {
            if let Some(tp) = self.quic.peer_params.take() {
                if tp.initial_max_data > 0 {
                    self.peer_max_data = tp.initial_max_data;
                }
                self.peer_initial_stream_data_bidi_local = tp.initial_max_stream_data_bidi_local;
                self.peer_initial_stream_data_bidi_remote = tp.initial_max_stream_data_bidi_remote;
                self.peer_initial_stream_data_uni = tp.initial_max_stream_data_uni;
                self.peer_ack_delay_exp = tp.ack_delay_exponent;
                self.peer_max_ack_delay = Duration::from_millis(tp.max_ack_delay_ms.min(16_383));
                self.reliability.set_peer_max_ack_delay(self.peer_max_ack_delay);
                if tp.initial_max_streams_bidi > 0 {
                    self.peer_max_streams_bidi = tp.initial_max_streams_bidi;
                }
                if tp.initial_max_streams_uni > 0 {
                    self.peer_max_streams_uni = tp.initial_max_streams_uni;
                }
                // Update any streams opened before handshake completed.
                for (&sid, st) in &mut self.streams {
                    let peer_init = Self::peer_initial_stream_limit(
                        sid,
                        self.is_server,
                        self.peer_initial_stream_data_bidi_local,
                        self.peer_initial_stream_data_bidi_remote,
                        self.peer_initial_stream_data_uni,
                    );
                    if peer_init > 0 {
                        st.peer_max_stream_data = peer_init;
                    }
                }
            }
            if self.quic.handshake_done_to_send {
                self.flush_pending_acks(now).await;
            }
            let _ = tx.send(Ok(()));
        }
    }

    #[inline]
    fn peer_initial_stream_limit(
        stream_id: u64,
        is_server: bool,
        bidi_local: u64,
        bidi_remote: u64,
        uni: u64,
    ) -> u64 {
        let is_uni = (stream_id & 0x02) != 0;
        if is_uni {
            return uni;
        }
        let locally_initiated = ((stream_id & 0x01) == 1) == is_server;
        // RFC 9000 §18.2: peer's `bidi_remote` limits streams WE initiate;
        // peer's `bidi_local` limits streams PEER initiated.
        if locally_initiated { bidi_remote } else { bidi_local }
    }

    #[inline]
    fn can_send_more(&self) -> bool {
        self.reliability.can_send()
    }

    #[inline]
    pub(super) fn pacing_params(&self) -> PacingParams {
        PacingParams {
            explicit_rate_bps: self.reliability.pacing_rate_bps(),
            srtt: self.reliability.srtt(),
            cwnd_bytes: self.reliability.cwnd_bytes(),
        }
    }

    #[inline]
    fn can_pace_send(&mut self, now: Instant) -> bool {
        self.reliability.inflight_bytes() == 0 || self.pacer.ready(now, self.pacing_params())
    }

    #[inline]
    fn pacing_deadline(&mut self, now: Instant) -> Option<Instant> {
        let has_work = !self.retx_queue.is_empty()
            || (!self.ready_send_streams.is_empty() && self.can_send_more());
        if !has_work {
            return None;
        }
        self.pacer.next_ready_at(now, self.pacing_params())
    }

    fn keep_alive_deadline(&self) -> Option<Instant> {
        let interval = self.config.keep_alive_interval?;
        // 在途可靠帧本就会触发 ACK 和 PTO，静默对端也只保留一轮保活探测。
        if self.reliability.inflight_len() != 0 {
            return None;
        }
        self.last_activity.checked_add(interval)
    }

    async fn handle_loss_timer(&mut self, now: Instant) -> bool {
        if let Some(hs_pto) = self.quic.handshake_pto_deadline(self.reliability.srtt())
            && now >= hs_pto
        {
            let dgs = self.quic.on_handshake_pto(now);
            for dg in dgs {
                self.send_slice_raw(&dg, now, false).await;
            }
        }
        if let Some(deadline) = self.flow_probe_at
            && now >= deadline
        {
            self.send_flow_probe(now).await;
        }
        if self.quic.handshake_complete
            && let Some(timeout) = self.config.idle_timeout
            && now.saturating_duration_since(self.last_activity) >= timeout
        {
            self.terminate_actor(CloseInfo::IdleTimeout);
            return true;
        }
        if self.reliability.inflight_len() > 0 {
            let peer_ack_delay = self.peer_max_ack_delay;
            let pto = self.reliability.pto_timeout(self.config.rto, peer_ack_delay);
            self.pmtu.check_timeout(now, pto);
            let has_srtt = self.reliability.srtt().is_some();
            // 1. Standard RFC 9002 RACK time-based loss detection for pn < largest_acked.
            if has_srtt {
                let fast_retx = self.reliability.collect_fast_retx_queued(now, true);
                if !fast_retx.is_empty() {
                    self.retx_queue.extend(fast_retx);
                    self.drain_retx_queue(now, 32, false).await;
                    self.sync_reliability_metrics();
                    return false;
                }
            }
            // 2. PTO probe (bounded to 1-2 oldest packets with bounded pacer exemption).
            // RFC 9002 §6.2.1: once srtt is known, arm PTO relative to the last ack-eliciting
            // packet so normal in-flight queuing never causes spurious bulk PTO bursts.
            let pto_anchor = if has_srtt {
                self.reliability.inflight_packets.last_key_value().map(|(_, e)| e.sent_at)
            } else {
                self.reliability.inflight_packets.first_key_value().map(|(_, e)| e.sent_at)
            };
            let pto_expired = pto_anchor.is_some_and(|t| now.saturating_duration_since(t) >= pto);
            if pto_expired {
                let mode = if has_srtt { PtoMode::Adaptive } else { PtoMode::InitialProbe };
                let probes = self.reliability.collect_expired_retx_queued(now, pto, mode);
                if self.reliability.take_handshake_done_lost() {
                    self.quic.on_handshake_done_lost();
                    self.flush_pending_acks(now).await;
                }
                if !probes.is_empty() {
                    let count = probes.len().min(2);
                    self.retx_queue.extend(probes);
                    self.drain_retx_queue(now, count, true).await;
                }
            } else if has_srtt {
                // 3. TLP single tail probe when idle at tail before PTO expires.
                let tlp_probe = self.reliability.collect_tail_probe_queued(now, peer_ack_delay);
                if self.reliability.take_handshake_done_lost() {
                    self.quic.on_handshake_done_lost();
                    self.flush_pending_acks(now).await;
                }
                if let Some(tlp_probe) = tlp_probe {
                    self.retx_queue.push_back(tlp_probe);
                    self.drain_retx_queue(now, 1, true).await;
                }
            }
            self.sync_reliability_metrics();
        } else if self.keep_alive_deadline().is_some_and(|deadline| now >= deadline) {
            // 复用已通告的上限，不增加流控信用。仅收到回包才为本次探测续期。
            self.emit_single_frame(Frame::MaxData { max_offset: self.sent_max_data }, now, false)
                .await;
            self.sync_inflight_bytes();
        }
        false
    }

    fn drain_write_cmds(&mut self, first: Option<StreamWriteCmd>) {
        let mut any = first.is_some_and(|cmd| self.enqueue_write_cmd_inner(cmd));
        while let Ok(write_cmd) = self.write_rx.try_recv() {
            any |= self.enqueue_write_cmd_inner(write_cmd);
        }
        if any {
            if self.send_tier != ActivityTier::Heavy {
                self.maybe_sync_budget_activity();
            }
            self.update_stream_limits();
            self.sync_flow_metrics();
        }
    }

    fn process_stream_signals(&mut self) -> bool {
        let credits = self.conn_flow.credits_dirty.swap(false, Ordering::AcqRel);
        if credits {
            self.process_stream_credits();
        }
        let dropped = self.conn_flow.dropped_dirty.swap(false, Ordering::AcqRel);
        if dropped {
            self.process_dropped_streams();
        }
        if credits || dropped {
            self.sync_flow_metrics();
        }
        credits || dropped
    }

    async fn drain_cmds(&mut self, first: Option<ConnCmd>) -> (bool, usize) {
        let (mut cur, mut opened) = (first, 0usize);
        while let Some(cmd) = cur.take().or_else(|| self.cmd_rx.try_recv().ok()) {
            opened += usize::from(matches!(cmd, ConnCmd::OpenStream { .. }));
            if self.handle_cmd(cmd).await {
                return (true, opened);
            }
        }
        (false, opened)
    }

    async fn run(mut self) {
        // Client initiates the TLS 1.3 QUIC handshake immediately on spawn.
        if !self.is_server {
            self.flush_handshake_datagrams(Instant::now()).await;
        }
        let ack_delay = self.config.ack_delay;
        let ack_timer = time::sleep(ack_delay);
        tokio::pin!(ack_timer);
        let mut ack_timer_armed = false;
        let loss_timer = time::sleep(Duration::from_secs(3600));
        tokio::pin!(loss_timer);
        let mut armed_loss_deadline: Option<Instant> = None;
        let mut budget_rx = self.budget_rx.clone();
        let conn_flow = self.conn_flow.clone();

        loop {
            if let Some(kind) = self.fatal_transport_error {
                if !self.own_socket {
                    // Wait for run_demux to drop routes and zero active_connections first.
                    while self.pkt_rx.recv().await.is_some() {}
                }
                self.terminate_actor(CloseInfo::TransportError { kind });
                return;
            }
            while let Ok(batch) = self.pkt_rx.try_recv() {
                if self.handle_pkt_batch(batch, &mut ack_timer_armed).await {
                    return;
                }
            }
            if self.drain_cmds(None).await.0 {
                return;
            }
            self.drain_write_cmds(None);
            self.process_stream_signals();
            let send_now = Instant::now();
            if !self.retx_queue.is_empty() {
                self.drain_retx_queue(send_now, 64, false).await;
                self.sync_reliability_metrics();
            }
            if self.retx_queue.is_empty()
                && !self.ready_send_streams.is_empty()
                && self.can_send_more()
                && self.can_pace_send(send_now)
            {
                self.drain_ready_streams(send_now, 128).await;
                self.sync_reliability_metrics();
                self.maybe_notify_flush_waiters();
            }
            if self.retx_queue.is_empty()
                && self.ready_send_streams.is_empty()
                && self.blocked_send_streams.is_empty()
                && self.reliability.inflight_bytes() > 0
                && self.can_send_more()
            {
                self.reliability.mark_app_limited();
            }
            let now = Instant::now();
            self.maybe_sync_budget_activity();
            self.maybe_decay_auto_tune(now);
            self.flush_control_frames(now).await;
            self.sync_flow_probe(Some(now), false);

            ack_timer_armed &= self.reliability.has_pending_acks();
            if self.reliability.has_pending_acks() && !ack_timer_armed {
                let effective_ack_delay = if self.conn_ooo_bytes > 0 {
                    ack_delay.min(Duration::from_millis(2))
                } else {
                    ack_delay
                };
                ack_timer.as_mut().reset(time::Instant::from_std(now + effective_ack_delay));
                ack_timer_armed = true;
            }

            let peer_ack_delay = self.peer_max_ack_delay;
            let pacing_deadline = self.pacing_deadline(now);
            let loss_time_deadline = self.reliability.next_loss_time();
            let pto_anchor = if self.reliability.srtt().is_some() {
                self.reliability.inflight_packets.last_key_value().map(|(_, e)| e.sent_at)
            } else {
                self.reliability.inflight_packets.first_key_value().map(|(_, e)| e.sent_at)
            };
            let pto_deadline = pto_anchor
                .map(|t| t + self.reliability.pto_timeout(self.config.rto, peer_ack_delay));
            let tlp_deadline = if self.reliability.tlp_probe_done {
                None
            } else {
                self.reliability.tlp_timeout(peer_ack_delay).and_then(|tlp| {
                    self.reliability.inflight_packets.last_key_value().map(|(_, e)| e.sent_at + tlp)
                })
            };
            let next_deadline = pacing_deadline
                .into_iter()
                .chain(self.quic.handshake_pto_deadline(self.reliability.srtt()))
                .chain(loss_time_deadline)
                .chain(pto_deadline)
                .chain(tlp_deadline)
                .chain(
                    self.quic
                        .handshake_complete
                        .then_some(self.config.idle_timeout)
                        .flatten()
                        .and_then(|t| self.last_activity.checked_add(t)),
                )
                .chain(self.keep_alive_deadline())
                .chain(self.flow_probe_at)
                .chain(self.send_idle_at)
                .chain(self.recv_idle_at)
                .chain(self.send_auto_tune.next_decay_at())
                .chain(self.recv_auto_tune.next_decay_at())
                .min();
            if let Some(d) = next_deadline {
                let rearm = match armed_loss_deadline {
                    None => true,
                    Some(a) => {
                        let diff = if a >= d { a - d } else { d - a };
                        diff > Duration::from_micros(100)
                    },
                };
                if rearm {
                    loss_timer
                        .as_mut()
                        .reset(time::Instant::from_std(now + d.saturating_duration_since(now)));
                    armed_loss_deadline = Some(d);
                }
            } else {
                armed_loss_deadline = None;
            }

            let notified = conn_flow.credit_notify.notified();
            tokio::pin!(notified);

            tokio::select! {
                biased;

                maybe_batch = self.pkt_rx.recv() => {
                    let Some(batch) = maybe_batch else {
                        let info = match self.recv_error.get() {
                            Some(&kind) => CloseInfo::TransportError { kind },
                            None => CloseInfo::EndpointClosed,
                        };
                        self.terminate_actor(info);
                        break;
                    };
                    if self.handle_pkt_batch(batch, &mut ack_timer_armed).await { break; }
                }
                recv_res = recv_datagram_into_slab(
                    &self.socket,
                    &mut self.recv_rx.slab,
                    self.is_connected.then_some(self.peer_addr),
                ), if self.own_socket => {
                    let Ok(src_addr) = recv_res else {
                        self.own_socket = false;
                        continue;
                    };
                    let batch = self.collect_own_batch(src_addr);
                    if !batch.is_empty() && self.handle_pkt_batch(batch, &mut ack_timer_armed).await {
                        break;
                    }
                }
                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else { break; };
                    let (stop, opened) = self.drain_cmds(Some(cmd)).await;
                    if stop { break; }
                    if opened >= 2 { tokio::task::yield_now().await; }
                }
                _ = &mut ack_timer, if ack_timer_armed => {
                    self.flush_pending_acks(Instant::now()).await;
                    ack_timer_armed = false;
                }
                _ = &mut loss_timer, if armed_loss_deadline.is_some() => {
                    armed_loss_deadline = None;
                    if self.handle_loss_timer(Instant::now()).await { break; }
                }
                Some(write_cmd) = self.write_rx.recv() => {
                    self.drain_write_cmds(Some(write_cmd));
                }
                changed = budget_rx.changed() => {
                    if changed.is_ok() {
                        self.apply_budget_snapshot();
                        self.flush_control_frames(Instant::now()).await;
                    }
                }
                _ = &mut notified => {
                    self.drain_write_cmds(None);
                    if self.process_stream_signals() {
                        self.flush_control_frames(Instant::now()).await;
                    }
                }
                _ = tokio::task::yield_now(), if (!self.retx_queue.is_empty() || (!self.ready_send_streams.is_empty() && self.can_send_more())) && pacing_deadline.is_none() => {}
            }
        }
    }

    async fn handle_cmd(&mut self, cmd: ConnCmd) -> bool {
        match cmd {
            ConnCmd::OpenStream { stream_id, reply } => {
                let initiator_matches = ((stream_id & 1) == 1) == self.is_server;
                let res = if !initiator_matches {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "stream_id {stream_id} violates RFC 9000 §2.1 initiator parity for {}",
                            if self.is_server { "server" } else { "client" }
                        ),
                    ))
                } else if self.streams.contains_key(&stream_id) || self.is_stream_closed(stream_id)
                {
                    Err(io::Error::new(io::ErrorKind::AlreadyExists, "stream already exists"))
                } else if self.streams.len() >= self.config.max_concurrent_streams {
                    Err(io::Error::other("max concurrent streams exceeded"))
                } else {
                    Ok(self.add_stream(stream_id))
                };
                let _ = reply.send(res);
            },
            ConnCmd::OpenBi { reply } => {
                while self.streams.contains_key(&self.next_local_bidi_id)
                    || self.is_stream_closed(self.next_local_bidi_id)
                {
                    self.next_local_bidi_id = self.next_local_bidi_id.saturating_add(4);
                }
                let res = if self.streams.len() >= self.config.max_concurrent_streams {
                    Err(io::Error::other("max concurrent streams exceeded"))
                } else {
                    let sid = self.next_local_bidi_id;
                    self.next_local_bidi_id = self.next_local_bidi_id.saturating_add(4);
                    Ok(self.add_stream(sid))
                };
                let _ = reply.send(res);
            },
            ConnCmd::OpenUni { reply } => {
                while self.streams.contains_key(&self.next_local_uni_id)
                    || self.is_stream_closed(self.next_local_uni_id)
                {
                    self.next_local_uni_id = self.next_local_uni_id.saturating_add(4);
                }
                let res = if self.streams.len() >= self.config.max_concurrent_streams {
                    Err(io::Error::other("max concurrent streams exceeded"))
                } else {
                    let sid = self.next_local_uni_id;
                    self.next_local_uni_id = self.next_local_uni_id.saturating_add(4);
                    Ok(self.add_send_uni_stream(sid))
                };
                let _ = reply.send(res);
            },
            ConnCmd::MigrateSocket { new_socket, reply } => {
                self.is_connected = new_socket.connect(self.peer_addr).await.is_ok();
                self.own_socket = true;
                self.socket = new_socket;
                self.reset_pmtu();
                let token = (self.cid
                    ^ self.reliability.largest_acked_pn_opt().unwrap_or(1)
                    ^ (Instant::now().elapsed().as_nanos() as u64))
                    .to_be_bytes();
                self.pending_path_challenge = Some(token);
                self.send_path_challenge(token, Instant::now()).await;
                let _ = reply.send(Ok(()));
            },
            ConnCmd::Flush { reply } => {
                // 命令通道可能先于 Drop 通知被轮询，不能让 flush 越过补发的 FIN。
                if self.conn_flow.dropped_dirty.load(Ordering::Acquire) {
                    self.process_stream_signals();
                }
                if self.is_flushed() {
                    let _ = reply.send(Ok(()));
                } else {
                    self.flush_waiters.push(reply);
                }
            },
            ConnCmd::Close { error_code, reason, reply } => {
                let res =
                    Box::pin(self.send_close_packet(error_code, reason.clone(), Instant::now()))
                        .await;
                let ok = res.is_ok();
                if ok {
                    self.terminate_actor(CloseInfo::Local { error_code, reason });
                }
                let _ = reply.send(res);
                return ok;
            },
        }
        false
    }

    #[inline]
    pub(super) fn is_stream_closed(&self, stream_id: u64) -> bool {
        let class = (stream_id & 3) as usize;
        stream_id < self.closed_watermark[class] || self.closed_streams.contains_key(&stream_id)
    }

    fn record_closed_stream(&mut self, stream_id: u64, credited: u64) {
        let class = (stream_id & 3) as usize;
        if stream_id < self.closed_watermark[class] {
            return;
        }
        if credited == u64::MAX && stream_id == self.closed_watermark[class] {
            self.closed_watermark[class] = self.closed_watermark[class].saturating_add(4);
        } else {
            self.closed_streams.insert(stream_id, credited);
        }
        while self.closed_streams.get(&self.closed_watermark[class]).copied() == Some(u64::MAX) {
            self.closed_streams.remove(&self.closed_watermark[class]);
            self.closed_watermark[class] = self.closed_watermark[class].saturating_add(4);
        }
    }

    fn insert_stream_state(&mut self, stream_id: u64, mut st: StreamState) {
        // Per RFC 9000 §4.1, every newly opened stream starts with the peer's initial_max_stream_data
        // advertised during the handshake (`local_initial_stream_data`), NOT the current dynamic
        // `recv_conn_window`! If `recv_conn_window` has grown above `local_initial_stream_data`,
        // mark `pending_max_stream_data` so the peer receives a MAX_STREAM_DATA upgrade immediately.
        if self.sent_max_data > 0 {
            st.sent_max_stream_data = self.local_initial_stream_data;
            if self.recv_conn_window > self.local_initial_stream_data && !st.recv_stopped {
                self.pending_max_stream_data.insert(stream_id);
            }
        } else if !st.recv_stopped {
            self.pending_max_stream_data.insert(stream_id);
        }
        let peer_init = Self::peer_initial_stream_limit(
            stream_id,
            self.is_server,
            self.peer_initial_stream_data_bidi_local,
            self.peer_initial_stream_data_bidi_remote,
            self.peer_initial_stream_data_uni,
        );
        if peer_init > 0 {
            st.peer_max_stream_data = peer_init;
        }
        self.streams.insert(stream_id, st);
        self.metrics.active_streams.store(self.streams.len(), Ordering::Relaxed);
        if self.early_peer_stops.remove(&stream_id) {
            self.handle_stop_sending(stream_id);
        }
    }

    fn add_stream(&mut self, stream_id: u64) -> Stream {
        let (app_tx, app_rx) = mpsc::unbounded_channel();
        self.update_stream_limits();
        let shared = StreamShared::new(stream_id, self.stream_send_limit, self.conn_flow.clone());
        let st = StreamState::new(Some(app_tx), shared.clone());
        self.insert_stream_state(stream_id, st);
        Stream::new(app_rx, self.write_tx.clone(), shared)
    }

    /// Creates a peer-initiated unidirectional receive-only stream without constructing a
    /// `SendStream` handle (eliminates `std::mem::forget(send)` and its `Arc<StreamShared>` leak).
    pub(super) fn add_recv_uni_stream(&mut self, stream_id: u64) -> RecvStream {
        let (app_tx, app_rx) = mpsc::unbounded_channel();
        self.update_stream_limits();
        let shared = StreamShared::new(stream_id, self.stream_send_limit, self.conn_flow.clone());
        let mut st = StreamState::new(Some(app_tx), shared.clone());
        st.fin_sent = true;
        st.send_budget = None;
        self.insert_stream_state(stream_id, st);
        RecvStream::new_recv_only(app_rx, shared)
    }

    /// Creates a locally-initiated unidirectional send-only stream without allocating an unused
    /// receive channel or `RecvStream`.
    fn add_send_uni_stream(&mut self, stream_id: u64) -> SendStream {
        self.update_stream_limits();
        let shared = StreamShared::new(stream_id, self.stream_send_limit, self.conn_flow.clone());
        let mut st = StreamState::new(None, shared.clone());
        st.recv_stopped = true;
        st.peer_fin_seen = true;
        self.insert_stream_state(stream_id, st);
        SendStream::new_send_only(self.write_tx.clone(), shared)
    }

    fn retire_if_done(&mut self, stream_id: u64) {
        let done = self.streams.get_mut(&stream_id).is_some_and(|state| {
            let recv_done = state.recv_buf.is_eof() || state.recv_stopped;
            if recv_done {
                state.app_tx = None;
                state.fin_sent
            } else {
                false
            }
        });
        if !done {
            return;
        }
        let Some(mut state) = self.streams.remove(&stream_id) else {
            return;
        };
        self.metrics.active_streams.store(self.streams.len(), Ordering::Relaxed);
        self.conn_ooo_bytes = self.conn_ooo_bytes.saturating_sub(state.recv_buf.ooo_bytes());
        let credited =
            if state.recv_stopped && !state.peer_fin_seen { state.bytes_read } else { u64::MAX };
        self.record_closed_stream(stream_id, credited);
        let peer_initiated = ((stream_id & 1) == 1) != self.is_server;
        if peer_initiated {
            if (stream_id & 2) != 0 {
                self.local_max_streams_uni = self.local_max_streams_uni.saturating_add(1);
                self.pending_max_streams_uni = true;
            } else {
                self.local_max_streams_bidi = self.local_max_streams_bidi.saturating_add(1);
                self.pending_max_streams_bidi = true;
            }
        }
        self.ready_send_streams.retain(|&id| id != stream_id);
        self.blocked_send_streams.remove(&stream_id);
        self.pending_max_stream_data.remove(&stream_id);
        state.shared.close_stream_budget();
        let unread = state.recv_end.saturating_sub(state.bytes_read) as usize;
        if unread > 0 {
            self.retired_recv_credits.insert(stream_id, (state.shared, unread));
        }
        if let Some(budget) = state.send_budget.take()
            && !budget.is_complete()
        {
            self.orphan_budgets.insert(stream_id, budget);
        }
        self.update_stream_limits();
        self.refresh_recv_advertisements();
        self.sync_flow_probe(None, false);
        self.sync_flow_metrics();
    }

    fn reset_pmtu(&mut self) {
        self.pmtu.reset(self.config.max_chunk_size);
        self.metrics.pmtu_chunk_size.store(self.pmtu.chunk_size, Ordering::Relaxed);
    }

    fn sync_inflight_bytes(&self) {
        self.metrics.inflight_bytes.store(self.reliability.inflight_bytes(), Ordering::Relaxed);
    }

    fn sync_reliability_metrics(&self) {
        self.sync_inflight_bytes();
        self.metrics.cwnd_bytes.store(self.reliability.cwnd_bytes(), Ordering::Relaxed);
        self.metrics
            .spurious_retx
            .store(self.reliability.spurious_retransmissions(), Ordering::Relaxed);
        if let Some(srtt) = self.reliability.srtt() {
            self.metrics.srtt_us.store(srtt.as_micros() as u64, Ordering::Relaxed);
        }
        if let Some(min_rtt) = self.reliability.min_rtt() {
            self.metrics.min_rtt_us.store(min_rtt.as_micros() as u64, Ordering::Relaxed);
        }
        self.sync_flow_metrics();
    }

    fn is_flushed(&self) -> bool {
        self.reliability.inflight_len() == 0
            && self.retx_queue.is_empty()
            && self.write_rx.is_empty()
            && self.pending_stop_sending.is_empty()
            && self.ready_send_streams.is_empty()
            && self.blocked_send_streams.is_empty()
            && self.streams.values().all(|s| s.send_queue.is_empty() && !s.fin_queued)
    }

    fn terminate_actor(&mut self, info: CloseInfo) {
        // 正常结束后还会执行 Drop；首次关闭才发布原因并释放资源。
        if self.metrics.close_reason.set(info).is_err() {
            return;
        }
        self.fail_handshake(io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed"));
        for waiter in self.flush_waiters.drain(..) {
            let _ = waiter
                .send(Err(io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")));
        }
        self.conn_flow.conn_budget.close();
        for state in self.streams.values_mut() {
            state.app_tx = None;
            state.shared.stopped.store(true, Ordering::Release);
            state.shared.close_stream_budget();
        }
        self.sync_flow_metrics();
        self.metrics.close_notify.notify_waiters();
    }

    fn maybe_notify_flush_waiters(&mut self) {
        if self.flush_waiters.is_empty() || !self.is_flushed() {
            return;
        }
        self.flush_waiters.drain(..).for_each(|w| {
            let _ = w.send(Ok(()));
        });
    }
}

#[cfg(test)]
mod test_cases;
