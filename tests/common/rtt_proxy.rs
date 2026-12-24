use std::collections::VecDeque;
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
