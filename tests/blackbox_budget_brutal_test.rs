//! 全局动态预算与 demux 边界暴力黑盒测试：仅通过公开 API 与真实 UDP 数据报验证
//! 多连接共享发送池、多流动态份额再平衡、阻塞写入唤醒、未知 CID 纯 ACK 过滤与关闭释放。

mod common;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use spate_udp::{Connection, Endpoint, EndpointConfig, Frame, Packet, PacketHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::timeout;

fn quiet_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    let res = timeout(Duration::from_secs(10), async {
        while !cond() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    if res.is_err() {
        panic!("timed out waiting for {what}");
    }
}

fn encode_packet(packet: &Packet) -> Vec<u8> {
    let mut buf = BytesMut::new();
    packet.encode(&mut buf).expect("encode packet");
    buf.to_vec()
}

struct StreamRecord {
    expected: Vec<u8>,
    data: Vec<u8>,
    seen: Vec<bool>,
    acked: Vec<bool>,
    filled: usize,
    acked_bytes: u64,
    max_end: u64,
    saw_fin: bool,
}

impl StreamRecord {
    fn new(expected: Vec<u8>) -> Self {
        let len = expected.len();
        Self {
            expected,
            data: vec![0u8; len],
            seen: vec![false; len],
            acked: vec![false; len],
            filled: 0,
            acked_bytes: 0,
            max_end: 0,
            saw_fin: false,
        }
    }

    fn complete(&self) -> bool {
        self.filled == self.expected.len() && self.saw_fin
    }
}

type StreamRange = (u64, usize, usize);

struct PeerState {
    client_addr: Option<SocketAddr>,
    discovered: bool,
    next_pn: HashMap<u64, u64>,
    streams: HashMap<(u64, u64), StreamRecord>,
    pkt_ranges: HashMap<(u64, u64), Vec<StreamRange>>,
    pending_control: HashMap<u64, Vec<u64>>,
    pending_stream: HashMap<(u64, u64), Vec<u64>>,
    auto_ack: HashSet<(u64, u64)>,
}

impl PeerState {
    fn new(expected: HashMap<(u64, u64), Vec<u8>>) -> Self {
        let streams =
            expected.into_iter().map(|(key, bytes)| (key, StreamRecord::new(bytes))).collect();
        Self {
            client_addr: None,
            discovered: false,
            next_pn: HashMap::new(),
            streams,
            pkt_ranges: HashMap::new(),
            pending_control: HashMap::new(),
            pending_stream: HashMap::new(),
            auto_ack: HashSet::new(),
        }
    }

    fn alloc_pn(&mut self, cid: u64) -> u64 {
        let next = self.next_pn.entry(cid).or_insert(1);
        let pn = *next;
        *next += 1;
        pn
    }

    fn record(&mut self, packet: &Packet) -> Vec<u64> {
        let cid = packet.header.cid;
        let pn = packet.header.pn;
        let mut stream_ids = Vec::new();
        for frame in &packet.frames {
            let Frame::Stream { stream_id, offset, data } = frame else {
                continue;
            };
            if !stream_ids.contains(stream_id) {
                stream_ids.push(*stream_id);
            }
            let Some(record) = self.streams.get_mut(&(cid, *stream_id)) else {
                continue;
            };
            if data.is_empty() {
                record.saw_fin = true;
                continue;
            }
            let start = *offset as usize;
            let end = start + data.len();
            assert!(end <= record.data.len(), "cid {cid} stream {stream_id} frame out of bounds");
            record.max_end = record.max_end.max(*offset + data.len() as u64);
            record.data[start..end].copy_from_slice(data);
            for flag in &mut record.seen[start..end] {
                if !*flag {
                    *flag = true;
                    record.filled += 1;
                }
            }
            self.pkt_ranges.entry((cid, pn)).or_default().push((*stream_id, start, end));
        }
        if packet.frames.iter().any(Frame::is_ack_eliciting) {
            if stream_ids.is_empty() {
                self.pending_control.entry(cid).or_default().push(pn);
            } else {
                for &stream_id in &stream_ids {
                    self.pending_stream.entry((cid, stream_id)).or_default().push(pn);
                }
            }
        }
        stream_ids
    }

    fn ack_packets(&mut self, cid: u64, mut pns: Vec<u64>) -> Vec<Packet> {
        if pns.is_empty() {
            return Vec::new();
        }
        pns.sort_unstable();
        pns.dedup();
        for &pn in &pns {
            if let Some(ranges) = self.pkt_ranges.get(&(cid, pn)) {
                for &(stream_id, start, end) in ranges {
                    if let Some(record) = self.streams.get_mut(&(cid, stream_id)) {
                        for flag in &mut record.acked[start..end] {
                            if !*flag {
                                *flag = true;
                                record.acked_bytes += 1;
                            }
                        }
                    }
                }
            }
        }
        let mut packets = Vec::new();
        for chunk in pns.chunks(128) {
            let largest = *chunk.iter().max().expect("non-empty chunk");
            let pn = self.alloc_pn(cid);
            packets.push(Packet {
                header: PacketHeader { cid, pn },
                frames: vec![Frame::ack_from_pns(largest, 0, chunk)],
            });
        }
        packets
    }

    fn max_end(&self, cid: u64, stream_id: u64) -> u64 {
        self.streams.get(&(cid, stream_id)).map_or(0, |record| record.max_end)
    }

    fn unacked_end(&self, cid: u64, stream_id: u64) -> u64 {
        self.streams
            .get(&(cid, stream_id))
            .map_or(0, |record| record.max_end.saturating_sub(record.acked_bytes))
    }

    fn is_complete(&self, cid: u64, stream_id: u64) -> bool {
        self.streams.get(&(cid, stream_id)).is_some_and(StreamRecord::complete)
    }

    fn summary(&self) -> String {
        let mut streams: Vec<String> = self
            .streams
            .iter()
            .map(|(&(cid, stream_id), record)| {
                format!(
                    "{cid:#x}/{stream_id}: {}/{} max_end={} fin={}",
                    record.filled,
                    record.expected.len(),
                    record.max_end,
                    record.saw_fin
                )
            })
            .collect();
        streams.sort();
        let pending_stream: usize = self.pending_stream.values().map(Vec::len).sum();
        let mut pending_keys: Vec<String> = self
            .pending_stream
            .iter()
            .map(|(&(cid, stream_id), pns)| format!("{cid:#x}/{stream_id}:{}", pns.len()))
            .collect();
        pending_keys.sort();
        format!(
            "streams=[{}] pending_control={} pending_stream={pending_stream} pending=[{}] auto_ack={:?}",
            streams.join(", "),
            self.pending_control.values().map(Vec::len).sum::<usize>(),
            pending_keys.join(", "),
            self.auto_ack
        )
    }
}

async fn peer_recv_loop(sock: Arc<UdpSocket>, state: Arc<Mutex<PeerState>>, notify: Arc<Notify>) {
    let mut buf = vec![0u8; 65536];
    loop {
        let Ok((n, src)) = sock.recv_from(&mut buf).await else {
            break;
        };
        let packet = Packet::decode(&buf[..n]).expect("decode client packet");
        let cid = packet.header.cid;
        let packets = {
            let mut st = state.lock().expect("peer state");
            st.client_addr.get_or_insert(src);
            if !packet.frames.is_empty() {
                st.discovered = true;
            }
            let stream_ids = st.record(&packet);
            let mut out = Vec::new();
            if let Some(pns) = st.pending_control.remove(&cid) {
                out.extend(st.ack_packets(cid, pns));
            }
            for stream_id in stream_ids {
                if st.auto_ack.contains(&(cid, stream_id))
                    && let Some(pns) = st.pending_stream.remove(&(cid, stream_id))
                {
                    out.extend(st.ack_packets(cid, pns));
                }
            }
            out
        };
        for packet in packets {
            let bytes = encode_packet(&packet);
            sock.send_to(&bytes, src).await.expect("raw send");
        }
        notify.notify_waiters();
        tokio::task::yield_now().await;
    }
}

struct RawBudgetPeer {
    sock: Arc<UdpSocket>,
    state: Arc<Mutex<PeerState>>,
    notify: Arc<Notify>,
    task: JoinHandle<()>,
}

impl Drop for RawBudgetPeer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl RawBudgetPeer {
    fn new(sock: UdpSocket, expected: HashMap<(u64, u64), Vec<u8>>) -> Self {
        let sock = Arc::new(sock);
        let state = Arc::new(Mutex::new(PeerState::new(expected)));
        let notify = Arc::new(Notify::new());
        let task = tokio::spawn(peer_recv_loop(sock.clone(), state.clone(), notify.clone()));
        Self { sock, state, notify, task }
    }

    async fn discover(&self) {
        let res = timeout(Duration::from_secs(10), async {
            loop {
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let ready = self.state.lock().expect("peer state").discovered;
                if ready {
                    return;
                }
                notified.await;
            }
        })
        .await;
        assert!(res.is_ok(), "timed out discovering client");
    }

    async fn send_packet(&self, cid: u64, frame: Frame) {
        let (packet, addr) = {
            let mut st = self.state.lock().expect("peer state");
            let addr = st.client_addr.expect("discovered client addr");
            let pn = st.alloc_pn(cid);
            (Packet { header: PacketHeader { cid, pn }, frames: vec![frame] }, addr)
        };
        let bytes = encode_packet(&packet);
        self.sock.send_to(&bytes, addr).await.expect("raw send");
    }

    async fn send_frame(&self, cid: u64, frame: Frame) {
        self.send_packet(cid, frame).await;
    }

    async fn send_credits(&self, cid: u64, streams: &[u64], max_offset: u64) {
        for &stream_id in streams {
            self.send_frame(cid, Frame::MaxStreamData { stream_id, max_offset }).await;
        }
        self.send_frame(cid, Frame::MaxData { max_offset }).await;
    }

    async fn ack_stream(&self, cid: u64, stream_id: u64) {
        let (packets, addr) = {
            let mut st = self.state.lock().expect("peer state");
            let addr = st.client_addr.expect("discovered client addr");
            let mut pns = st.pending_control.remove(&cid).unwrap_or_default();
            pns.extend(st.pending_stream.remove(&(cid, stream_id)).unwrap_or_default());
            (st.ack_packets(cid, pns), addr)
        };
        for packet in packets {
            let bytes = encode_packet(&packet);
            self.sock.send_to(&bytes, addr).await.expect("raw send");
        }
    }

    async fn enable_auto_ack(&self, cid: u64, stream_id: u64) {
        self.state.lock().expect("peer state").auto_ack.insert((cid, stream_id));
        self.ack_stream(cid, stream_id).await;
    }

    async fn wait_state(&self, mut cond: impl FnMut(&PeerState) -> bool, what: &str) {
        let res = timeout(Duration::from_secs(10), async {
            loop {
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let ready = {
                    let st = self.state.lock().expect("peer state");
                    cond(&st)
                };
                if ready {
                    return;
                }
                notified.await;
            }
        })
        .await;
        if res.is_err() {
            let st = self.state.lock().expect("peer state");
            panic!("timed out waiting for {what}: {}", st.summary());
        }
    }

    async fn wait_state_conn(
        &self,
        conn: &Connection,
        mut cond: impl FnMut(&PeerState) -> bool,
        what: &str,
    ) {
        let res = timeout(Duration::from_secs(10), async {
            loop {
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let ready = {
                    let st = self.state.lock().expect("peer state");
                    cond(&st)
                };
                if ready {
                    return;
                }
                notified.await;
            }
        })
        .await;
        if res.is_err() {
            let st = self.state.lock().expect("peer state");
            let stats = conn.stats();
            panic!(
                "timed out waiting for {what}: send_buffered={} pkts_sent={} pkts_recv={} retx={} cwnd_bytes={} {}",
                stats.send_buffered_bytes,
                stats.packets_sent,
                stats.packets_received,
                stats.packets_retransmitted,
                stats.cwnd_bytes,
                st.summary()
            );
        }
    }

    fn max_end(&self, cid: u64, stream_id: u64) -> u64 {
        self.state.lock().expect("peer state").max_end(cid, stream_id)
    }

    fn unacked_end(&self, cid: u64, stream_id: u64) -> u64 {
        self.state.lock().expect("peer state").unacked_end(cid, stream_id)
    }

    fn is_complete(&self, cid: u64, stream_id: u64) -> bool {
        self.state.lock().expect("peer state").is_complete(cid, stream_id)
    }

    fn assert_complete(&self, cid: u64, stream_id: u64) {
        let st = self.state.lock().expect("peer state");
        let record = st.streams.get(&(cid, stream_id)).expect("stream record");
        assert!(record.complete(), "cid {cid} stream {stream_id} incomplete");
        assert_eq!(record.data, record.expected, "cid {cid} stream {stream_id} payload mismatch");
    }

    async fn flush_connection(&self, cid: u64, stream_ids: &[u64], conn: &Connection) {
        for &stream_id in stream_ids {
            self.enable_auto_ack(cid, stream_id).await;
        }
        timeout(Duration::from_secs(10), conn.flush())
            .await
            .expect("flush timeout")
            .expect("flush failed");
    }
}

fn with_marker(payload: &[u8]) -> Vec<u8> {
    let mut expected = vec![b'x'];
    expected.extend_from_slice(payload);
    expected
}

#[tokio::test]
async fn budget_brutal_four_connections_shared_send_pool_gradual_release() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 8,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let cids = [0xFA01_u64, 0xFA02, 0xFA03, 0xFA04];
    let payloads: Vec<Vec<u8>> =
        cids.iter().map(|&cid| common::make_payload(cid, 256 * 1024)).collect();
    let mut expected = HashMap::new();
    for (&cid, payload) in cids.iter().zip(&payloads) {
        expected.insert((cid, 1), with_marker(payload));
    }
    let peer = RawBudgetPeer::new(raw, expected);

    let mut conns = Vec::new();
    for &cid in &cids {
        conns.push(client.connect(raw_addr, cid).await.expect("connect"));
    }
    peer.discover().await;
    let mut streams = Vec::new();
    for conn in &conns {
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"x").await.expect("write marker");
        streams.push(stream);
    }
    for conn in &conns {
        wait_until(|| conn.stats().send_buffered_bytes >= 1, "connection to become send-active")
            .await;
    }
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    let mut tasks = Vec::new();
    for ((mut stream, payload), conn) in
        streams.into_iter().zip(payloads.into_iter()).zip(conns.iter().cloned())
    {
        tasks.push(tokio::spawn(async move {
            stream.write_all(&payload).await?;
            stream.finish().await?;
            conn.flush().await
        }));
    }

    wait_until(
        || conns.iter().all(|conn| conn.stats().send_buffered_bytes == 128 * 1024),
        "four connections to fill 128 KiB shares",
    )
    .await;
    let total: usize = conns.iter().map(|c| c.stats().send_buffered_bytes).sum();
    assert_eq!(total, 512 * 1024, "total buffered bytes must equal shared send pool");

    let mut released = Vec::new();
    for (idx, share) in [(0usize, 512 * 1024 / 3), (2usize, 512 * 1024 / 2)] {
        let cid = cids[idx];
        peer.send_credits(cid, &[1], 8 * 1024 * 1024).await;
        peer.enable_auto_ack(cid, 1).await;
        peer.wait_state(|p| p.is_complete(cid, 1), "released connection to complete").await;
        wait_until(
            || conns[idx].stats().send_buffered_bytes == 0,
            "released connection budget release",
        )
        .await;
        timeout(Duration::from_secs(10), &mut tasks[idx])
            .await
            .expect("release task timeout")
            .expect("release task panicked")
            .expect("release task flush");
        assert_eq!(conns[idx].stats().send_buffered_bytes, 0);
        peer.assert_complete(cid, 1);
        released.push(idx);
        let remaining: Vec<usize> = (0..4).filter(|i| !released.contains(i)).collect();
        wait_until(
            || remaining.iter().all(|&i| conns[i].stats().send_buffered_bytes == share),
            "remaining connections to expand",
        )
        .await;
    }

    // Release the third connection (index 1); only index 3 remains active.
    let cid = cids[1];
    peer.send_credits(cid, &[1], 8 * 1024 * 1024).await;
    peer.enable_auto_ack(cid, 1).await;
    peer.wait_state(|p| p.is_complete(cid, 1), "third connection to complete").await;
    wait_until(|| conns[1].stats().send_buffered_bytes == 0, "third connection budget release")
        .await;
    timeout(Duration::from_secs(10), &mut tasks[1])
        .await
        .expect("third release timeout")
        .expect("third release panicked")
        .expect("third release flush");
    assert_eq!(conns[1].stats().send_buffered_bytes, 0);
    peer.assert_complete(cid, 1);
    wait_until(
        || conns[3].stats().send_buffered_bytes > 256 * 1024,
        "last connection to finish its buffered payload",
    )
    .await;

    let last_cid = cids[3];
    peer.send_credits(last_cid, &[1], 8 * 1024 * 1024).await;
    peer.enable_auto_ack(last_cid, 1).await;
    peer.wait_state(|p| p.is_complete(last_cid, 1), "last connection to complete").await;
    wait_until(|| conns[3].stats().send_buffered_bytes == 0, "last connection budget release")
        .await;
    timeout(Duration::from_secs(10), &mut tasks[3])
        .await
        .expect("last task timeout")
        .expect("last task panicked")
        .expect("last task flush");
    peer.assert_complete(last_cid, 1);
    assert_eq!(conns[3].stats().send_buffered_bytes, 0);
    client.close().await;
}

#[tokio::test]
async fn budget_brutal_multi_stream_send_shares_rebalance() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 128 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 1,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        initial_cwnd_bytes: 16 * 1024 * 1024,
        min_cwnd_bytes: 16 * 1024 * 1024,
        fast_loss_threshold: None,
        max_inflight_bytes: Some(16 * 1024 * 1024),
        ack_delay: Duration::from_millis(500),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xFA11_u64;
    let stream_ids = [1_u64, 2, 3, 4];
    let payloads: Vec<Vec<u8>> =
        stream_ids.iter().map(|&sid| common::make_payload(cid ^ sid, 128 * 1024)).collect();
    let mut expected = HashMap::new();
    for (&sid, payload) in stream_ids.iter().zip(&payloads) {
        expected.insert((cid, sid), with_marker(payload));
    }
    let peer = RawBudgetPeer::new(raw, expected);
    let conn = client.connect(raw_addr, cid).await.expect("connect");
    peer.discover().await;

    let mut streams = Vec::new();
    for sid in stream_ids {
        let mut stream = conn.open_stream(sid).await.expect("open stream");
        stream.write_all(b"x").await.expect("write marker");
        streams.push(stream);
    }
    peer.send_credits(cid, &stream_ids, 8 * 1024 * 1024).await;
    let mut tasks = Vec::new();
    for (mut stream, payload) in streams.into_iter().zip(payloads) {
        tasks.push(tokio::spawn(async move {
            stream.write_all(&payload).await?;
            stream.finish().await?;
            Ok::<_, std::io::Error>(stream)
        }));
    }

    // Four active streams split the 64 KiB connection send budget into 16 KiB each.
    let send_budget: usize = 64 * 1024;
    let send_budget_u64 = send_budget as u64;
    let first_share = send_budget_u64 / 4;
    peer.wait_state(
        |p| stream_ids.iter().all(|&sid| p.max_end(cid, sid) >= first_share),
        "all streams to reach 16 KiB share",
    )
    .await;
    for &sid in &stream_ids {
        assert_eq!(peer.max_end(cid, sid), first_share);
    }
    assert!(conn.stats().send_buffered_bytes <= send_budget);

    let transitions = [(0usize, send_budget_u64 / 3), (1usize, send_budget_u64 / 2)];
    for (idx, share) in transitions {
        let released = stream_ids[idx];
        let watcher = stream_ids[idx + 1];
        peer.enable_auto_ack(cid, released).await;
        peer.wait_state_conn(
            &conn,
            |p| p.is_complete(cid, released) && p.max_end(cid, watcher) >= share,
            "released stream to complete and peers to expand",
        )
        .await;
        assert!(peer.is_complete(cid, released));
        for &sid in &stream_ids[idx + 1..] {
            peer.wait_state(
                |p| p.unacked_end(cid, sid) >= share,
                "remaining streams to fill new share",
            )
            .await;
            assert_eq!(peer.unacked_end(cid, sid), share);
        }
        assert!(conn.stats().send_buffered_bytes <= send_budget);
    }

    // Release stream 3; stream 4 regains the full 64 KiB connection budget and finishes.
    let released = stream_ids[2];
    let last = stream_ids[3];
    peer.enable_auto_ack(cid, released).await;
    peer.wait_state_conn(
        &conn,
        |p| p.is_complete(cid, released) && p.unacked_end(cid, last) >= send_budget_u64,
        "stream 3 completion and stream 4 full budget",
    )
    .await;
    assert!(peer.is_complete(cid, released));
    assert_eq!(peer.unacked_end(cid, last), send_budget_u64);
    assert!(conn.stats().send_buffered_bytes <= send_budget);

    peer.enable_auto_ack(cid, last).await;
    peer.wait_state(|p| p.is_complete(cid, last), "stream 4 completion").await;
    wait_until(|| conn.stats().send_buffered_bytes == 0, "last stream budget release").await;
    timeout(Duration::from_secs(10), async {
        for task in tasks {
            task.await.expect("stream task panicked").expect("stream task");
        }
    })
    .await
    .expect("stream tasks timeout");
    peer.flush_connection(cid, &stream_ids, &conn).await;
    for sid in stream_ids {
        peer.assert_complete(cid, sid);
    }
    client.close().await;
}

#[tokio::test]
async fn budget_brutal_blocked_writer_wakes_on_close() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 128 * 1024,
        send_budget_ratio: 50,
        max_connections: 1,
        max_send_buffer_bytes: Some(64 * 1024),
        max_conn_recv_bytes: Some(64 * 1024),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let conn = client.connect(raw_addr, 0xFA21).await.expect("connect");
    let mut stream = conn.open_stream(1).await.expect("open stream");
    let payload = vec![0x5Au8; 256 * 1024];
    let mut task = tokio::spawn(async move { stream.write_all(&payload).await });

    wait_until(
        || conn.stats().send_buffered_bytes == 64 * 1024,
        "writer to fill the 64 KiB connection budget",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(conn.stats().send_buffered_bytes, 64 * 1024);
    assert!(!task.is_finished(), "writer must be blocked on the dynamic send budget");

    timeout(Duration::from_secs(5), conn.close(0, b"bye".as_slice()))
        .await
        .expect("close timeout")
        .expect("close");
    let err = timeout(Duration::from_secs(5), &mut task)
        .await
        .expect("blocked writer did not wake on close")
        .expect("writer task panicked")
        .expect_err("blocked writer must fail after close");
    assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);
    client.close().await;
}

#[tokio::test]
async fn budget_brutal_unknown_cid_pure_ack_does_not_create_route() {
    let server_cfg = EndpointConfig {
        global_buffer_bytes: 256 * 1024,
        send_budget_ratio: 50,
        max_connections: 2,
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let send = |packet: &Packet| {
        let bytes = encode_packet(packet);
        let raw = &raw;
        async move {
            raw.send_to(&bytes, server_addr).await.expect("raw send");
        }
    };

    let pure_ack = Packet {
        header: PacketHeader { cid: 0xFB91, pn: 1 },
        frames: vec![Frame::ack_from_pns(0, 0, &[0])],
    };
    send(&pure_ack).await;
    assert!(
        timeout(Duration::from_millis(150), server.accept()).await.is_err(),
        "pure ACK for unknown CID must not create a connection"
    );
    assert_eq!(server.stats().active_connections, 0);
    assert_eq!(server.stats().accept_backlog, 0);

    let mixed = Packet {
        header: PacketHeader { cid: 0xFB91, pn: 2 },
        frames: vec![
            Frame::ack_from_pns(0, 0, &[0]),
            Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"hello") },
        ],
    };
    send(&mixed).await;
    let srv_conn1 = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timeout")
        .expect("mixed packet must create connection");
    let mut srv_stream1 = timeout(Duration::from_secs(2), srv_conn1.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    let mut buf = [0u8; 5];
    timeout(Duration::from_secs(2), srv_stream1.read_exact(&mut buf))
        .await
        .expect("read timeout")
        .expect("read");
    assert_eq!(&buf, b"hello");
    assert_eq!(server.stats().active_connections, 1);

    let pure_ack_other = Packet {
        header: PacketHeader { cid: 0xFB92, pn: 1 },
        frames: vec![Frame::ack_from_pns(5, 0, &[5])],
    };
    send(&pure_ack_other).await;
    assert!(
        timeout(Duration::from_millis(150), server.accept()).await.is_err(),
        "second pure ACK must not consume accept queue or connection slot"
    );
    assert_eq!(server.stats().active_connections, 1);
    assert_eq!(server.stats().accept_backlog, 0);

    let data_other = Packet {
        header: PacketHeader { cid: 0xFB92, pn: 2 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"world") }],
    };
    send(&data_other).await;
    let srv_conn2 = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timeout")
        .expect("data packet must create second connection");
    let mut srv_stream2 = timeout(Duration::from_secs(2), srv_conn2.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    let mut buf2 = [0u8; 5];
    timeout(Duration::from_secs(2), srv_stream2.read_exact(&mut buf2))
        .await
        .expect("read timeout")
        .expect("read");
    assert_eq!(&buf2, b"world");
    assert_eq!(server.stats().active_connections, 2);
    server.close().await;
}

#[tokio::test]
async fn budget_brutal_dropped_connection_releases_shared_pool_share() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 512 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 4,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid1 = 0xFA31_u64;
    let cid2 = 0xFA32_u64;
    let payload1 = common::make_payload(cid1, 512 * 1024);
    let payload2 = common::make_payload(cid2, 512 * 1024);
    let mut expected = HashMap::new();
    expected.insert((cid1, 1), with_marker(&payload1));
    expected.insert((cid2, 1), with_marker(&payload2));
    let peer = RawBudgetPeer::new(raw, expected);

    let conn1 = client.connect(raw_addr, cid1).await.expect("connect 1");
    let conn2 = client.connect(raw_addr, cid2).await.expect("connect 2");
    peer.discover().await;
    let mut stream1 = conn1.open_stream(1).await.expect("open stream 1");
    let mut stream2 = conn2.open_stream(1).await.expect("open stream 2");
    stream1.write_all(b"x").await.expect("write marker 1");
    stream2.write_all(b"x").await.expect("write marker 2");
    wait_until(
        || conn1.stats().send_buffered_bytes >= 1 && conn2.stats().send_buffered_bytes >= 1,
        "both connections to become send-active",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    let c1 = conn1.clone();
    let c2 = conn2.clone();
    let p1 = payload1.clone();
    let p2 = payload2.clone();
    let task1 = tokio::spawn(async move {
        stream1.write_all(&p1).await?;
        stream1.finish().await?;
        c1.flush().await
    });
    let mut task2 = tokio::spawn(async move {
        stream2.write_all(&p2).await?;
        stream2.finish().await?;
        c2.flush().await
    });

    wait_until(
        || {
            conn1.stats().send_buffered_bytes == 128 * 1024
                && conn2.stats().send_buffered_bytes == 128 * 1024
        },
        "both connections to fill 128 KiB shares",
    )
    .await;

    task1.abort();
    let _ = task1.await;
    drop(conn1);
    wait_until(
        || conn2.stats().send_buffered_bytes == 256 * 1024,
        "surviving connection to expand after peer connection drop",
    )
    .await;

    peer.send_credits(cid2, &[1], 8 * 1024 * 1024).await;
    peer.enable_auto_ack(cid2, 1).await;
    peer.wait_state(|p| p.is_complete(cid2, 1), "surviving connection to complete").await;
    wait_until(|| conn2.stats().send_buffered_bytes == 0, "surviving connection budget release")
        .await;
    timeout(Duration::from_secs(10), &mut task2)
        .await
        .expect("task 2 timeout")
        .expect("task 2 panicked")
        .expect("task 2 flush");
    peer.assert_complete(cid2, 1);
    client.close().await;
}
