//! 单端启用保活：空闲连接仍可传输，失联连接仍能回收。

mod common;

use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use spate_udp::{CloseInfo, Endpoint, EndpointConfig, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::timeout;

const IDLE: Duration = Duration::from_millis(400);
const INTERVAL: Duration = Duration::from_millis(80);

#[tokio::test]
async fn keep_alive_must_be_positive_and_shorter_than_idle_timeout() {
    assert_eq!(EndpointConfig::default().keep_alive_interval, None);
    for interval in [Duration::ZERO, IDLE, IDLE * 2] {
        let cfg = EndpointConfig {
            idle_timeout: Some(IDLE),
            keep_alive_interval: Some(interval),
            ..EndpointConfig::default()
        };
        assert_eq!(cfg.validate().unwrap_err().kind(), ErrorKind::InvalidInput);
        let err = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }
}

#[tokio::test]
async fn one_sided_max_data_keeps_both_ends_usable_without_application_traffic() {
    timeout(common::IO_TIMEOUT, async {
        for idle_timeout in [Some(IDLE), None] {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let client_cfg = EndpointConfig {
                idle_timeout,
                keep_alive_interval: Some(INTERVAL),
                outbound_filter: Some(Arc::new(move |pkt, _| {
                    if let [Frame::MaxData { max_offset }] = pkt.frames.as_slice() {
                        let _ = tx.send((Instant::now(), pkt.header.pn, *max_offset));
                    }
                    true
                })),
                ..EndpointConfig::default()
            };
            let server_cfg =
                EndpointConfig { idle_timeout: Some(IDLE), ..EndpointConfig::default() };
            let (server, client, addr) = common::bind_pair(server_cfg, client_cfg).await;
            let conn = client.connect(addr, 0xE301).await.unwrap();
            let peer = server.accept().await.unwrap();
            let (start, mut previous_pn, credit) = rx.recv().await.expect("初始窗口通告");
            assert!(credit > 0);

            // 由实际发包事件驱动，直至跨过两个空闲时限，期间不打开任何流。
            loop {
                let (sent, pn, offset) = tokio::select! {
                    packet = rx.recv() => packet.expect("保活探测"),
                    info = conn.closed() => panic!("客户端提前关闭：{info:?}"),
                    info = peer.closed() => panic!("服务端提前关闭：{info:?}"),
                };
                assert!(pn > previous_pn);
                assert_eq!(offset, credit);
                previous_pn = pn;
                if sent.duration_since(start) >= IDLE * 2 {
                    break;
                }
            }
            conn.flush().await.expect("保活获得确认");
            assert!(conn.stats().srtt_us > 0);
            assert_eq!(conn.close_reason(), None);
            assert_eq!(peer.close_reason(), None);

            let mut stream = conn.open_stream(7).await.unwrap();
            stream.write_all(b"after idle").await.unwrap();
            conn.flush().await.unwrap();
            let mut incoming = peer.accept_stream().await.unwrap();
            assert_eq!(incoming.stream_id(), 7);
            let mut data = [0; 10];
            incoming.read_exact(&mut data).await.unwrap();
            assert_eq!(&data, b"after idle");
        }
    })
    .await
    .expect("保活后传输超时");
}

#[tokio::test]
async fn unanswered_keep_alive_and_retransmissions_cannot_prevent_idle_timeout() {
    timeout(common::IO_TIMEOUT, async {
        let silent = Arc::new(AtomicBool::new(false));
        let muted = silent.clone();
        let server_cfg = EndpointConfig {
            idle_timeout: None,
            outbound_filter: Some(Arc::new(move |_, _| !muted.load(Ordering::Relaxed))),
            ..EndpointConfig::default()
        };
        let client_cfg = EndpointConfig {
            idle_timeout: Some(IDLE),
            keep_alive_interval: Some(INTERVAL),
            ..EndpointConfig::default()
        };
        let (server, client, addr) = common::bind_pair(server_cfg, client_cfg).await;
        let conn = client.connect(addr, 0xE302).await.unwrap();
        let peer = server.accept().await.unwrap();
        conn.flush().await.unwrap();
        peer.flush().await.unwrap();
        let before = conn.stats();
        silent.store(true, Ordering::Relaxed);

        assert_eq!(conn.closed().await, CloseInfo::IdleTimeout);
        assert_eq!(conn.close_reason(), Some(CloseInfo::IdleTimeout));
        let after = conn.stats();
        assert!(after.packets_sent > before.packets_sent);
        assert!(after.packets_retransmitted > before.packets_retransmitted);
    })
    .await
    .expect("静默对端下保活不应让本端无限续期");
}
