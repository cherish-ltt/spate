//! 通过公开 API 和真实 UDP 连接验证同一条流的两个独立方向。

mod common;

use std::io::ErrorKind::BrokenPipe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use spate_udp::{EndpointConfig, Frame, RecvStream, SendStream, Stream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;
use tokio::time::timeout;

const WINDOW: usize = 64 * 1024;

fn config() -> EndpointConfig {
    EndpointConfig {
        max_concurrent_streams: 1,
        max_conn_recv_bytes: Some(WINDOW),
        max_send_buffer_bytes: Some(WINDOW),
        ..EndpointConfig::default()
    }
}

async fn exchange(stream: Stream, bytes: Vec<u8>) -> Vec<u8> {
    let id = stream.stream_id();
    let (mut recv, mut send): (RecvStream, SendStream) = stream.into_split();
    assert_eq!((recv.stream_id(), send.stream_id()), (id, id));
    let writer = tokio::spawn(async move {
        send.write_all(&bytes).await.unwrap();
        send.finish().await.unwrap();
    });
    let reader = tokio::spawn(async move {
        let mut received = Vec::new();
        recv.read_to_end(&mut received).await.unwrap();
        received
    });
    writer.await.unwrap();
    reader.await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_full_duplex_across_tasks_exceeds_both_windows() {
    timeout(common::IO_TIMEOUT, async {
        let (server, client, addr) = common::bind_pair(config(), config()).await;
        let conn = client.connect(addr, 41).await.unwrap();
        let stream = conn.open_stream(1).await.unwrap();
        let request = common::make_payload(1, 4 * WINDOW + 7);
        let response = common::make_payload(2, 3 * WINDOW + 3);
        let (reply, (peer, received)) = tokio::join!(exchange(stream, request.clone()), async {
            let peer = server.accept().await.unwrap();
            let stream = peer.accept_stream().await.unwrap();
            let received = exchange(stream, response.clone()).await;
            (peer, received)
        });
        assert_eq!(received, request);
        assert_eq!(reply, response);
        tokio::try_join!(conn.flush(), peer.flush()).unwrap();
        assert_eq!(conn.stats().send_buffered_bytes, 0);
        assert_eq!(peer.stats().send_buffered_bytes, 0);
    })
    .await
    .expect("双向传输在窗口耗尽后未恢复");
}

#[tokio::test]
async fn dropping_recv_unblocks_peer_writer_and_allows_reply() {
    timeout(common::IO_TIMEOUT, async {
        let (server, client, addr) = common::bind_pair(config(), config()).await;
        let conn = client.connect(addr, 42).await.unwrap();
        let (mut recv, mut send) = conn.open_stream(1).await.unwrap().into_split();
        // 第一窗填满对端，第二窗占满本端发送预算，下一次写入必须等待。
        send.write_all(&vec![1; 2 * WINDOW]).await.unwrap();
        let peer = server.accept().await.unwrap();
        let (peer_recv, mut peer_send) = peer.accept_stream().await.unwrap().into_split();
        while peer.stats().recv_buffered_bytes != WINDOW
            || conn.stats().send_buffered_bytes != WINDOW
        {
            tokio::task::yield_now().await;
        }
        {
            let blocked = send.write(b"!");
            tokio::pin!(blocked);
            tokio::select! {
                biased;
                result = &mut blocked => panic!("窗口已满，写入却完成：{result:?}"),
                () = std::future::ready(()) => {},
            }
            drop(peer_recv);
            assert_eq!(blocked.await.unwrap_err().kind(), BrokenPipe);
        }
        assert_eq!(send.flush().await.unwrap_err().kind(), BrokenPipe);
        assert_eq!(send.finish().await.unwrap_err().kind(), BrokenPipe);
        assert_eq!(peer.stats().recv_buffered_bytes, 0);
        assert_eq!(conn.stats().send_buffered_bytes, 0);
        assert!(peer.open_stream(2).await.is_err());
        peer_send.write_all(b"reply").await.unwrap();
        peer_send.finish().await.unwrap();
        let mut reply = Vec::new();
        recv.read_to_end(&mut reply).await.unwrap();
        assert_eq!(reply, b"reply");
        peer.flush().await.unwrap();
        let _next = peer.open_stream(2).await.expect("单流配额应已归还");
    })
    .await
    .expect("读半部丢弃后，对端写入未唤醒或反向传输未完成");
}

#[tokio::test]
async fn dropping_send_delivers_fin_and_preserves_unread_reply() {
    timeout(common::IO_TIMEOUT, async {
        let (server, client, addr) = common::bind_pair(config(), config()).await;
        let conn = client.connect(addr, 43).await.unwrap();
        let (mut recv, mut send) = conn.open_stream(1).await.unwrap().into_split();
        send.write_all(b"request").await.unwrap();
        drop(send);
        conn.flush().await.unwrap();
        let peer = server.accept().await.unwrap();
        let mut stream = peer.accept_stream().await.unwrap();
        let mut request = Vec::new();
        stream.read_to_end(&mut request).await.unwrap();
        assert_eq!(request, b"request");
        assert!(conn.open_stream(2).await.is_err());

        stream.write_all(b"response").await.unwrap();
        stream.finish().await.unwrap();
        peer.flush().await.unwrap();
        let _next = conn.open_stream(2).await.expect("双向 FIN 已释放槽位");
        assert_eq!(conn.stats().recv_buffered_bytes, 8);
        let mut reply = vec![0];
        recv.read_exact(&mut reply).await.unwrap();
        while conn.stats().recv_buffered_bytes == 8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(conn.stats().recv_buffered_bytes, 7);
        recv.read_to_end(&mut reply).await.unwrap();
        assert_eq!(reply, b"response");
        while conn.stats().recv_buffered_bytes != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("写半部丢弃后未收到 FIN 或未读完响应");
}

#[tokio::test]
async fn dropping_recv_before_first_write_stops_only_the_peer_sender() {
    timeout(common::IO_TIMEOUT, async {
        let (server, client, addr) = common::bind_pair(config(), config()).await;
        let conn = client.connect(addr, 44).await.unwrap();
        let (recv, mut send) = conn.open_stream(1).await.unwrap().into_split();
        drop(recv);
        // 先让 StopSending 单独到达，不能依赖它与首个数据帧合包。
        conn.flush().await.unwrap();
        send.write_all(b"one-way").await.unwrap();
        drop(send);
        conn.flush().await.unwrap();
        let peer = server.accept().await.unwrap();
        let mut stream = peer.accept_stream().await.unwrap();
        assert_eq!(stream.write(b"unexpected").await.unwrap_err().kind(), BrokenPipe);
        let mut data = Vec::new();
        stream.read_to_end(&mut data).await.unwrap();
        assert_eq!(data, b"one-way");
        let mut next = conn.open_stream(2).await.unwrap();
        next.write_all(b"next").await.unwrap();
        next.finish().await.unwrap();
        conn.flush().await.unwrap();
        let mut next_peer = peer.accept_stream().await.unwrap();
        let mut bytes = Vec::new();
        next_peer.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, b"next");
    })
    .await
    .expect("两半丢弃后未恢复并发配额");
}

#[tokio::test]
async fn late_data_after_recv_drop_does_not_exhaust_next_stream_window() {
    timeout(common::IO_TIMEOUT, async {
        // 第一条流的响应已用尽发送信用，但在读半部丢弃前没有一帧到达。
        let sent = Arc::new(Notify::new());
        let hold = Arc::new(AtomicBool::new(true));
        let mut cfg = config();
        cfg.max_inflight_bytes = Some(4 * WINDOW);
        cfg.outbound_filter = Some(Arc::new({
            let (sent, hold) = (sent.clone(), hold.clone());
            move |pkt, _| {
                for frame in &pkt.frames {
                    if let Frame::Stream { stream_id: 1, offset, data } = frame
                        && hold.load(Ordering::Acquire)
                    {
                        if *offset as usize + data.len() == WINDOW {
                            sent.notify_one();
                        }
                        return false;
                    }
                }
                true
            }
        }));
        let (server, client, addr) = common::bind_pair(cfg, config()).await;
        let conn = client.connect(addr, 45).await.unwrap();
        let (recv, mut send) = conn.open_stream(1).await.unwrap().into_split();
        send.write_all(b"request").await.unwrap();
        drop(send);
        conn.flush().await.unwrap();
        let peer = server.accept().await.unwrap();
        let mut first = peer.accept_stream().await.unwrap();
        first.write_all(&vec![1; WINDOW]).await.unwrap();
        sent.notified().await;
        drop(recv);
        conn.flush().await.unwrap();
        assert_eq!(first.flush().await.unwrap_err().kind(), BrokenPipe);
        hold.store(false, Ordering::Release);
        peer.flush().await.unwrap();
        assert_eq!(conn.stats().recv_buffered_bytes, 0);

        let mut next = peer.open_stream(2).await.unwrap();
        next.write_all(b"still writable").await.unwrap();
        next.finish().await.unwrap();
        let flushed = timeout(std::time::Duration::from_secs(2), peer.flush()).await;
        assert!(
            matches!(flushed, Ok(Ok(()))),
            "下一条流未确认：{flushed:?}，发送端：{:?}，接收端：{:?}",
            peer.stats(),
            conn.stats()
        );
        let mut second = conn.accept_stream().await.unwrap();
        let mut data = Vec::new();
        second.read_to_end(&mut data).await.unwrap();
        assert_eq!(data, b"still writable");
    })
    .await
    .expect("迟到的在途数据耗尽了下一条流的连接窗口");
}
