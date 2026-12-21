use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::UdpSocket;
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

pub async fn spawn_rtt_proxy(server_addr: SocketAddr, rtt: Duration) -> RttProxy {
    let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("bind RTT proxy"));
    let addr = socket.local_addr().expect("read RTT proxy address");
    let one_way = rtt / 2;
    let handle = tokio::spawn(async move {
        let mut client_addr = None;
        let mut buf = vec![0u8; 65536];
        loop {
            let Ok((n, from)) = socket.recv_from(&mut buf).await else {
                break;
            };
            let packet = buf[..n].to_vec();
            let dst = if from == server_addr {
                let Some(client) = client_addr else {
                    continue;
                };
                client
            } else {
                client_addr = Some(from);
                server_addr
            };
            let socket = socket.clone();
            tokio::spawn(async move {
                tokio::time::sleep(one_way).await;
                let _ = socket.send_to(&packet, dst).await;
            });
        }
    });
    RttProxy { addr, handle }
}
