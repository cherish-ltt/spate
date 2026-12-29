use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use rustls::{ClientConfig, ServerConfig};
use tokio::net::UdpSocket;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::budget::broken_pipe;
use crate::endpoint::{BatchPool, PktBatch};
use crate::protocol::MAX_CLOSE_REASON_LEN;
use crate::quic::packet::ConnectionId;
use crate::stream::{RecvStream, SendStream, Stream};

pub(super) fn validate_close_reason(reason: &[u8]) -> io::Result<()> {
    (reason.len() <= MAX_CLOSE_REASON_LEN).then_some(()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("close reason too long: {} bytes (max {MAX_CLOSE_REASON_LEN})", reason.len()),
        )
    })
}

/// 本端观察到的首个关闭原因。`reason` 保留原始字节，不要求是 UTF-8。
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseInfo {
    /// 本端成功执行了 [`Connection::close`]，不代表对端已收到关闭帧。
    Local { error_code: u16, reason: Bytes },
    /// 收到对端的 `ConnectionClose` 帧。
    Peer { error_code: u16, reason: Bytes },
    /// 超过本端配置的空闲时限。
    IdleTimeout,
    /// 本端的 [`Endpoint`](crate::Endpoint) 被关闭或丢弃。
    EndpointClosed,
    /// UDP 接收任务因致命 I/O 错误退出。
    TransportError { kind: io::ErrorKind },
    /// 连接任务被取消或异常退出，未能报告更具体的原因。
    ActorStopped,
}

/// [`Connection::stats`] 返回的无锁快照。各字段独立采样，解构时请使用 `..`。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionStats {
    pub packets_sent: u64,
    pub packets_received: u64,
    pub bytes_sent: u64,
    pub bytes_received: u64,
    pub packets_retransmitted: u64,
    pub migrations: u64,
    pub srtt_us: u64,
    /// 连接建立以来最小的 RTT 样本（微秒），尚无样本时为 0。
    pub min_rtt_us: u64,
    pub cwnd_bytes: usize,
    /// 可靠性层当前跟踪的在途字节，包含协议头、可靠控制帧和未确认的副本。
    pub inflight_bytes: usize,
    /// 当前占用并发配额的双向流数，包括仅一侧结束的流。
    pub active_streams: usize,
    /// 当前路径已生效的流数据分块上限（字节），不含包头、帧头或未确认的探测目标。
    pub pmtu_chunk_size: usize,
    /// Bytes currently counted against the connection send buffer budget: accepted but not yet
    /// acknowledged by the peer.
    pub send_buffered_bytes: usize,
    /// Unread bytes currently buffered inside Spate for this connection.
    ///
    /// This counts payload bytes not yet read from [`Stream`] handles; it does not include
    /// downstream application queues and does not count buffered message chunks.
    pub recv_buffered_bytes: usize,
    /// Number of systematic XOR FEC parity packets transmitted on this connection.
    pub fec_parity_sent: u64,
    /// Number of lost stream packets reconstructed via systematic XOR FEC on this connection.
    pub fec_recovered: u64,
    /// Number of confirmed spurious retransmissions (late ACK received for an original packet
    /// after it had already been declared lost).
    pub spurious_retransmissions: u64,
}

#[derive(Default)]
pub(super) struct ConnectionMetrics {
    pub(super) pkts_sent: AtomicU64,
    pub(super) pkts_recv: AtomicU64,
    pub(super) bytes_sent: AtomicU64,
    pub(super) bytes_recv: AtomicU64,
    pub(super) retx: AtomicU64,
    pub(super) migrations: AtomicU64,
    pub(super) srtt_us: AtomicU64,
    pub(super) cwnd_bytes: AtomicUsize,
    pub(super) inflight_bytes: AtomicUsize,
    pub(super) send_buffered: AtomicUsize,
    pub(super) recv_buffered: AtomicUsize,
    pub(super) min_rtt_us: AtomicU64,
    pub(super) active_streams: AtomicUsize,
    pub(super) pmtu_chunk_size: AtomicUsize,
    pub(super) fec_parity_sent: AtomicU64,
    pub(super) fec_recovered: AtomicU64,
    pub(super) spurious_retx: AtomicU64,
    pub(super) close_reason: OnceLock<CloseInfo>,
    pub(super) close_notify: Notify,
}

impl ConnectionMetrics {
    pub(super) fn snapshot(&self) -> ConnectionStats {
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        // 对端关闭时 Actor 可能还在收尾最后一批报文，已关闭的连接不再占用流和在途配额。
        let closed = self.close_reason.get().is_some();
        let live = |a: &AtomicUsize| if closed { 0 } else { a.load(Ordering::Relaxed) };
        ConnectionStats {
            packets_sent: l(&self.pkts_sent),
            packets_received: l(&self.pkts_recv),
            bytes_sent: l(&self.bytes_sent),
            bytes_received: l(&self.bytes_recv),
            packets_retransmitted: l(&self.retx),
            migrations: l(&self.migrations),
            srtt_us: l(&self.srtt_us),
            min_rtt_us: l(&self.min_rtt_us),
            cwnd_bytes: self.cwnd_bytes.load(Ordering::Relaxed),
            inflight_bytes: live(&self.inflight_bytes),
            active_streams: live(&self.active_streams),
            pmtu_chunk_size: self.pmtu_chunk_size.load(Ordering::Relaxed),
            send_buffered_bytes: self.send_buffered.load(Ordering::Relaxed),
            recv_buffered_bytes: self.recv_buffered.load(Ordering::Relaxed),
            fec_parity_sent: l(&self.fec_parity_sent),
            fec_recovered: l(&self.fec_recovered),
            spurious_retransmissions: l(&self.spurious_retx),
        }
    }
}

pub(super) enum ConnCmd {
    OpenStream { stream_id: u64, reply: oneshot::Sender<io::Result<Stream>> },
    OpenBi { reply: oneshot::Sender<io::Result<Stream>> },
    OpenUni { reply: oneshot::Sender<io::Result<SendStream>> },
    MigrateSocket { new_socket: Arc<UdpSocket>, reply: oneshot::Sender<io::Result<()>> },
    Flush { reply: oneshot::Sender<io::Result<()>> },
    Close { error_code: u16, reason: Bytes, reply: oneshot::Sender<io::Result<()>> },
}

pub(super) struct ConnectionInner {
    pub(super) cid: u64,
    pub(super) peer_addr_rx: watch::Receiver<SocketAddr>,
    pub(super) cmd_tx: mpsc::Sender<ConnCmd>,
    pub(super) accept_stream_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Stream>>,
    pub(super) accept_uni_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<RecvStream>>,
    pub(super) negotiated_alpn: Arc<OnceLock<Vec<u8>>>,
    pub(super) metrics: Arc<ConnectionMetrics>,
    pub(super) actor_handle: JoinHandle<()>,
}

impl Drop for ConnectionInner {
    fn drop(&mut self) {
        self.actor_handle.abort();
    }
}

/// A standard QUIC v1 (RFC 9000 / RFC 9001) connection supporting TLS 1.3 encryption,
/// multiplexed bidirectional/unidirectional streams, and address migration.
#[derive(Clone)]
pub struct Connection {
    pub(super) inner: Arc<ConnectionInner>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection").field("cid", &self.inner.cid).finish_non_exhaustive()
    }
}

impl Connection {
    /// Returns this connection's unique identifier (`CID`).
    pub fn cid(&self) -> u64 {
        self.inner.cid
    }

    /// Returns the most recently observed remote socket address for this connection.
    pub fn peer_addr(&self) -> SocketAddr {
        *self.inner.peer_addr_rx.borrow()
    }

    async fn request<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<io::Result<T>>) -> ConnCmd,
    ) -> io::Result<T> {
        let (tx, rx) = oneshot::channel();
        self.inner.cmd_tx.send(build(tx)).await.map_err(|_| broken_pipe("connection closed"))?;
        rx.await.map_err(|_| broken_pipe("connection actor stopped"))?
    }

    /// Opens a new bidirectional stream with an explicit RFC 9000 `stream_id`.
    ///
    /// Most callers should prefer [`Self::open_bi`] or [`Self::open_uni`], which automatically
    /// allocate the next valid locally-initiated stream ID without manual bit math.
    ///
    /// Reads are a raw byte stream without application message boundaries; see [`Stream`] for
    /// framing, backpressure, and downstream queue caveats.
    pub async fn open_stream(&self, stream_id: u64) -> io::Result<Stream> {
        self.request(|reply| ConnCmd::OpenStream { stream_id, reply }).await
    }

    /// Opens the next locally-initiated bidirectional QUIC stream (`0, 4, 8...` for clients,
    /// `1, 5, 9...` for servers).
    pub async fn open_bi(&self) -> io::Result<Stream> {
        self.request(|reply| ConnCmd::OpenBi { reply }).await
    }

    /// Opens the next locally-initiated unidirectional QUIC stream (`2, 6, 10...` for clients,
    /// `3, 7, 11...` for servers).
    pub async fn open_uni(&self) -> io::Result<SendStream> {
        self.request(|reply| ConnCmd::OpenUni { reply }).await
    }

    /// Accepts the next incoming peer-initiated bidirectional stream, or returns `None` when the
    /// connection closes.
    pub async fn accept_stream(&self) -> Option<Stream> {
        self.inner.accept_stream_rx.lock().await.recv().await
    }

    /// Alias for [`Self::accept_stream`]: accepts the next peer-initiated bidirectional stream.
    pub async fn accept_bi(&self) -> Option<Stream> {
        self.accept_stream().await
    }

    /// Accepts the next incoming peer-initiated unidirectional stream, or returns `None` when the
    /// connection closes.
    pub async fn accept_uni(&self) -> Option<RecvStream> {
        self.inner.accept_uni_rx.lock().await.recv().await
    }

    /// Returns the TLS 1.3 ALPN protocol negotiated during the QUIC handshake, if any.
    pub fn alpn_protocol(&self) -> Option<Vec<u8>> {
        self.inner.negotiated_alpn.get().cloned()
    }

    /// Switches the client's local UDP socket to `new_socket` while keeping the same `CID`.
    pub async fn migrate_socket(&self, new_socket: UdpSocket) -> io::Result<()> {
        self.request(|reply| ConnCmd::MigrateSocket { new_socket: Arc::new(new_socket), reply })
            .await
    }

    /// Binds a new local UDP socket at `bind_addr` and migrates this connection to it.
    pub async fn migrate(&self, bind_addr: SocketAddr) -> io::Result<SocketAddr> {
        let new_socket = crate::endpoint::bind_udp_socket(bind_addr)?;
        let new_local_addr = new_socket.local_addr()?;
        self.migrate_socket(new_socket).await?;
        Ok(new_local_addr)
    }

    /// Waits until all queued outbound stream data and finishes have been acknowledged by the peer.
    ///
    /// This waits for peer acknowledgement, not just for handing data to the local UDP socket.
    /// Applications sending multiple messages should write them all first and call `flush` once.
    pub async fn flush(&self) -> io::Result<()> {
        self.request(|reply| ConnCmd::Flush { reply }).await
    }

    /// Returns a lock-free snapshot of real-time connection metrics.
    pub fn stats(&self) -> ConnectionStats {
        self.inner.metrics.snapshot()
    }

    /// 连接是否已经关闭。关闭后可用 [`Self::close_reason`] 查询原因。
    pub fn is_closed(&self) -> bool {
        self.inner.metrics.close_reason.get().is_some()
    }

    /// 非阻塞查询首次关闭的原因；连接尚未关闭时返回 `None`。
    pub fn close_reason(&self) -> Option<CloseInfo> {
        self.inner.metrics.close_reason.get().cloned()
    }

    /// 等待连接关闭。所有句柄和等待者共享同一结果，关闭后调用会立即返回。
    /// 取消等待不影响连接或其他等待者。
    pub async fn closed(&self) -> CloseInfo {
        loop {
            // 先订阅再检查，避免恰在检查和挂起之间错过 notify_waiters。
            let notified = self.inner.metrics.close_notify.notified();
            if let Some(info) = self.close_reason() {
                return info;
            }
            notified.await;
        }
    }

    /// Gracefully closes the connection by sending a `ConnectionClose` frame to the peer.
    ///
    /// Returns [`io::ErrorKind::InvalidInput`] if `reason` exceeds [`MAX_CLOSE_REASON_LEN`] bytes
    /// (`9195` bytes), leaving the connection open. Calling `close` on an already-closed
    /// connection is idempotent and returns `Ok(())`.
    pub async fn close(&self, error_code: u16, reason: impl Into<Bytes>) -> io::Result<()> {
        let reason = reason.into();
        validate_close_reason(&reason)?;
        let (reply, rx) = oneshot::channel();
        if self.inner.cmd_tx.send(ConnCmd::Close { error_code, reason, reply }).await.is_ok()
            && let Ok(res) = rx.await
        {
            return res;
        }
        Ok(())
    }
}

pub(crate) enum QuicRoleInit {
    Client {
        server_name: String,
        tls_config: Arc<ClientConfig>,
        initial_dcid: ConnectionId,
        handshake_tx: oneshot::Sender<io::Result<()>>,
    },
    Server {
        client_scid: ConnectionId,
        original_dcid: ConnectionId,
        tls_config: Arc<ServerConfig>,
        handshake_tx: oneshot::Sender<io::Result<()>>,
    },
}

pub(crate) struct ConnectionIngress {
    pub(crate) socket: Arc<UdpSocket>,
    pub(crate) listen_sockets: [Option<Arc<UdpSocket>>; 2],
    pub(crate) cur_socket_idx: u8,
    pub(crate) pkt_rx: mpsc::Receiver<PktBatch>,
    pub(crate) recv_error: Arc<OnceLock<io::ErrorKind>>,
    pub(crate) recv_error_notify: Arc<Notify>,
    pub(crate) batch_pool: BatchPool,
    pub(crate) quic_role: QuicRoleInit,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::endpoint::EndpointConfig;

    #[tokio::test]
    async fn connection_close_notifies_peer_and_stats_track_traffic() {
        use crate::endpoint::Endpoint;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind("127.0.0.1:0").await.unwrap();

        let conn = client.connect(server_addr, 9001).await.unwrap();
        let mut s = conn.open_stream(0).await.unwrap();
        s.write_all(b"hello stats").await.unwrap();
        conn.flush().await.unwrap();

        let srv_conn = server.accept().await.unwrap();
        let mut srv_s = srv_conn.accept_stream().await.unwrap();
        let mut buf = [0u8; 11];
        srv_s.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello stats");

        let client_stats = conn.stats();
        let server_stats = srv_conn.stats();
        assert!(client_stats.packets_sent >= 1);
        assert!(client_stats.bytes_sent >= 11);
        assert!(server_stats.packets_received >= 1);
        assert!(server_stats.bytes_received >= 11);
        assert!(client_stats.cwnd_bytes > 0);
        assert!(!conn.is_closed());
        assert!(!srv_conn.is_closed());

        conn.close(0, Bytes::from_static(b"done")).await.unwrap();
        assert!(conn.is_closed());

        // Peer receives ConnectionClose and closes its stream/actor
        let mut eof = [0u8; 4];
        assert_eq!(srv_s.read(&mut eof).await.unwrap(), 0);
        let closed = tokio::time::timeout(Duration::from_secs(2), srv_conn.closed()).await.unwrap();
        assert_eq!(closed, CloseInfo::Peer { error_code: 0, reason: Bytes::from_static(b"done") });
        assert!(srv_conn.is_closed());
    }

    #[tokio::test]
    async fn idle_timeout_and_max_concurrent_streams_enforced() {
        use crate::endpoint::Endpoint;

        let server = Endpoint::bind_with_config(
            "127.0.0.1:0",
            EndpointConfig {
                idle_timeout: Some(Duration::from_millis(60)),
                max_concurrent_streams: 2,
                ..EndpointConfig::default()
            },
        )
        .await
        .unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind_with_config(
            "127.0.0.1:0",
            EndpointConfig {
                idle_timeout: Some(Duration::from_millis(60)),
                max_concurrent_streams: 2,
                ..EndpointConfig::default()
            },
        )
        .await
        .unwrap();

        let conn = client.connect(server_addr, 9002).await.unwrap();
        let _s1 = conn.open_stream(0).await.unwrap();
        let _s2 = conn.open_stream(4).await.unwrap();
        assert!(conn.open_stream(8).await.is_err());

        let closed = tokio::time::timeout(Duration::from_secs(2), conn.closed()).await.unwrap();
        assert_eq!(closed, CloseInfo::IdleTimeout);
        assert!(conn.is_closed());
    }

    #[tokio::test]
    async fn connection_closed_and_migrate_error_paths() {
        use crate::endpoint::Endpoint;

        let server = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let client = Endpoint::bind("127.0.0.1:0").await.unwrap();
        let conn = client.connect(server_addr, 123).await.unwrap();
        conn.close(0, Bytes::new()).await.unwrap();
        assert_eq!(
            conn.close_reason(),
            Some(CloseInfo::Local { error_code: 0, reason: Bytes::new() })
        );
        assert!(conn.is_closed());
        assert_eq!(conn.open_stream(1).await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(conn.flush().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert!(conn.accept_stream().await.is_none());
        conn.close(0, Bytes::new()).await.unwrap();

        let dup = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let dup_addr = dup.local_addr().unwrap();
        assert_eq!(conn.migrate(dup_addr).await.unwrap_err().kind(), io::ErrorKind::AddrInUse);
        let tmp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let free_addr = tmp.local_addr().unwrap();
        drop(tmp);
        assert_eq!(conn.migrate(free_addr).await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);

        let stats = conn.stats();
        let copy = stats;
        assert_eq!(copy, stats.clone());
        assert!(!format!("{stats:?}").is_empty());
    }
}
