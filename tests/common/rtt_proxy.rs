use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

pub struct RttProxy {
    pub addr: SocketAddr,
    handle: JoinHandle<()>,
}

impl Drop for RttProxy {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub const STANDARD_INTERNET_UDP_PAYLOAD: usize = 1472;

pub async fn spawn_rtt_proxy(server_addr: SocketAddr, rtt: Duration) -> RttProxy {
    spawn_rtt_proxy_with_mtu(server_addr, rtt, None).await
}

async fn run_fifo_lane(
    socket: Arc<UdpSocket>,
    mut rx: mpsc::UnboundedReceiver<(Instant, SocketAddr, Vec<u8>)>,
) {
    let mut queue: VecDeque<(Instant, SocketAddr, Vec<u8>)> = VecDeque::new();
    let timer = tokio::time::sleep(Duration::from_secs(3600));
    tokio::pin!(timer);
    loop {
        let now = Instant::now();
        while let Some((release_at, _, _)) = queue.front() {
            if *release_at > now {
                break;
            }
            if let Some((_, dst, pkt)) = queue.pop_front() {
                let _ = socket.send_to(&pkt, dst).await;
            }
        }
        if let Some((next_at, _, _)) = queue.front() {
            timer.as_mut().reset(tokio::time::Instant::from_std(*next_at));
            tokio::select! {
                biased;
                _ = &mut timer => {}
                item = rx.recv() => {
                    let Some(item) = item else { break; };
                    queue.push_back(item);
                    while let Ok(more) = rx.try_recv() {
                        queue.push_back(more);
                    }
                }
            }
        } else {
            let Some(item) = rx.recv().await else {
                break;
            };
            queue.push_back(item);
            while let Ok(more) = rx.try_recv() {
                queue.push_back(more);
            }
        }
    }
}

pub async fn spawn_rtt_proxy_with_mtu(
    server_addr: SocketAddr,
    rtt: Duration,
    max_udp_payload: Option<usize>,
) -> RttProxy {
    let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind RTT proxy"));
    let addr = socket.local_addr().expect("read RTT proxy address");
    let one_way = rtt / 2;
    let (c2s_tx, c2s_rx) = mpsc::unbounded_channel();
    let (s2c_tx, s2c_rx) = mpsc::unbounded_channel();
    let c2s_handle = tokio::spawn(run_fifo_lane(socket.clone(), c2s_rx));
    let s2c_handle = tokio::spawn(run_fifo_lane(socket.clone(), s2c_rx));
    let handle = tokio::spawn(async move {
        let mut client_addr = None;
        let mut buf = vec![0u8; 65536];
        loop {
            let Ok((n, from)) = socket.recv_from(&mut buf).await else {
                break;
            };
            if max_udp_payload.is_some_and(|limit| n > limit) {
                continue;
            }
            let release_at = Instant::now() + one_way;
            let packet = buf[..n].to_vec();
            if from == server_addr {
                if let Some(client) = client_addr {
                    let _ = s2c_tx.send((release_at, client, packet));
                }
            } else {
                client_addr = Some(from);
                let _ = c2s_tx.send((release_at, server_addr, packet));
            }
        }
        c2s_handle.abort();
        s2c_handle.abort();
    });
    RttProxy { addr, handle }
}

#[derive(Eq, PartialEq)]
struct TimedDatagram {
    release_at: Instant,
    seq: u64,
    dst: SocketAddr,
    pkt: Vec<u8>,
}

impl Ord for TimedDatagram {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.release_at.cmp(&other.release_at).then_with(|| self.seq.cmp(&other.seq))
    }
}

impl PartialOrd for TimedDatagram {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

async fn run_reordering_lane(
    socket: Arc<UdpSocket>,
    mut rx: mpsc::UnboundedReceiver<TimedDatagram>,
) {
    let mut heap: BinaryHeap<Reverse<TimedDatagram>> = BinaryHeap::new();
    let timer = tokio::time::sleep(Duration::from_secs(3600));
    tokio::pin!(timer);
    loop {
        let now = Instant::now();
        while let Some(Reverse(top)) = heap.peek() {
            if top.release_at > now {
                break;
            }
            if let Some(Reverse(item)) = heap.pop() {
                let _ = socket.send_to(&item.pkt, item.dst).await;
            }
        }
        if let Some(Reverse(top)) = heap.peek() {
            timer.as_mut().reset(tokio::time::Instant::from_std(top.release_at));
            tokio::select! {
                biased;
                _ = &mut timer => {}
                item = rx.recv() => {
                    let Some(item) = item else { break; };
                    heap.push(Reverse(item));
                    while let Ok(more) = rx.try_recv() {
                        heap.push(Reverse(more));
                    }
                }
            }
        } else {
            let Some(item) = rx.recv().await else {
                break;
            };
            heap.push(Reverse(item));
            while let Ok(more) = rx.try_recv() {
                heap.push(Reverse(more));
            }
        }
    }
}

/// Spawns a deterministic RTT + jitter/reordering UDP proxy with optional MTU drop enforcement.
///
/// - `jitter_ms > 0`: adds deterministic ±`jitter_ms` uniform-like jitter to both directions,
///   producing real packet reordering across the min-heap lane.
/// - `reorder_pct > 0`: skips the forward `one_way` delay on `reorder_pct`% of client->server
///   packets (matching Linux `tc netem delay Xms reorder P%`), creating bimodal RTT reordering.
#[allow(dead_code)]
pub async fn spawn_jitter_reorder_proxy(
    server_addr: SocketAddr,
    rtt: Duration,
    jitter: Duration,
    reorder_pct: u32,
    max_udp_payload: Option<usize>,
) -> RttProxy {
    let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind jitter/reorder proxy"));
    let addr = socket.local_addr().expect("read jitter/reorder proxy address");
    let one_way = rtt / 2;
    let (c2s_tx, c2s_rx) = mpsc::unbounded_channel();
    let (s2c_tx, s2c_rx) = mpsc::unbounded_channel();
    let c2s_handle = tokio::spawn(run_reordering_lane(socket.clone(), c2s_rx));
    let s2c_handle = tokio::spawn(run_reordering_lane(socket.clone(), s2c_rx));
    let handle = tokio::spawn(async move {
        let mut client_addr = None;
        let mut buf = vec![0u8; 65536];
        let mut rng: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut seq: u64 = 0;
        let next_rand = |state: &mut u64| -> u64 {
            let mut x = *state;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *state = x;
            x
        };
        let jitter_us = jitter.as_micros() as u64;
        loop {
            let Ok((n, from)) = socket.recv_from(&mut buf).await else {
                break;
            };
            if max_udp_payload.is_some_and(|limit| n > limit) {
                continue;
            }
            seq = seq.wrapping_add(1);
            let now = Instant::now();
            let packet = buf[..n].to_vec();
            let r = next_rand(&mut rng);
            if from == server_addr {
                if let Some(client) = client_addr {
                    let delay = if jitter_us > 0 {
                        let span = jitter_us.saturating_mul(2).saturating_add(1);
                        let delta = r % span;
                        one_way
                            .saturating_add(Duration::from_micros(delta))
                            .saturating_sub(Duration::from_micros(jitter_us))
                    } else {
                        one_way
                    };
                    let _ = s2c_tx.send(TimedDatagram {
                        release_at: now + delay,
                        seq,
                        dst: client,
                        pkt: packet,
                    });
                }
            } else {
                client_addr = Some(from);
                let delay = if reorder_pct > 0 && ((r % 100) as u32) < reorder_pct {
                    Duration::ZERO
                } else if jitter_us > 0 {
                    let span = jitter_us.saturating_mul(2).saturating_add(1);
                    let delta = (r >> 8) % span;
                    one_way
                        .saturating_add(Duration::from_micros(delta))
                        .saturating_sub(Duration::from_micros(jitter_us))
                } else {
                    one_way
                };
                let _ = c2s_tx.send(TimedDatagram {
                    release_at: now + delay,
                    seq,
                    dst: server_addr,
                    pkt: packet,
                });
            }
        }
        c2s_handle.abort();
        s2c_handle.abort();
    });
    RttProxy { addr, handle }
}
