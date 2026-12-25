use std::pin::Pin;
use std::task::{Context, Waker};

use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::*;

async fn pending_write() -> (ActorHarness, Stream) {
    let mut h = make_actor(EndpointConfig::default()).await;
    let mut stream = h.actor.add_stream(1);
    for i in 0..WRITE_CHANNEL_CAPACITY {
        stream.write_all(&[i as u8]).await.unwrap();
    }
    let mut cx = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut stream).poll_write(&mut cx, b"pending").is_pending());
    (h, stream)
}

#[tokio::test]
async fn cancelled_write_on_full_channel_does_not_leak_budget() {
    let (h, stream) = pending_write().await;
    drop(stream);
    assert_eq!(h.actor.conn_flow.conn_budget.used(), WRITE_CHANNEL_CAPACITY);
    assert_eq!(h.actor.streams[&1].shared.budget.used(), WRITE_CHANNEL_CAPACITY);
}

#[tokio::test]
async fn full_channel_defers_only_fin_until_committed_data_is_drained() {
    let (mut h, stream) = pending_write().await;
    let (recv, send) = stream.into_split();
    drop(send);
    assert!(h.actor.process_stream_signals());
    assert!(!h.actor.streams[&1].recv_stopped);
    assert!(h.actor.pending_stop_sending.is_empty());
    assert_eq!(h.actor.conn_flow.conn_budget.used(), WRITE_CHANNEL_CAPACITY);
    let (frame, _, _) = expect_stream_frame(h.actor.next_stream_frame(1, None));
    let expected: Vec<_> = (0..WRITE_CHANNEL_CAPACITY as u8).collect();
    assert_eq!(frame, Frame::Stream { stream_id: 1, offset: 0, data: expected.into() });
    let (fin, _, _) = expect_stream_frame(h.actor.next_stream_frame(1, None));
    assert_eq!(
        fin,
        Frame::Stream { stream_id: 1, offset: WRITE_CHANNEL_CAPACITY as u64, data: Bytes::new() }
    );
    assert!(matches!(h.actor.next_stream_frame(1, None), StreamSendOutcome::Empty));
    drop(recv);
    assert!(h.actor.process_stream_signals());
    assert!(h.actor.streams.is_empty());
    assert!(h.actor.pending_stop_sending.contains(&1));
}

#[tokio::test]
async fn flush_observes_both_drops_when_other_writers_reserved_all_slots() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let (recv, send) = h.actor.add_stream(1).into_split();
    // 其他写方已预约全部槽位但尚未提交，队列为空，FIN 只能走补发路径。
    let permits: Vec<_> =
        (0..WRITE_CHANNEL_CAPACITY).map(|_| h.actor.write_tx.try_reserve().unwrap()).collect();
    drop(recv);
    drop(send);
    drop(permits);
    assert!(h.actor.write_rx.is_empty());

    let (reply, mut result) = oneshot::channel();
    h.actor.handle_cmd(ConnCmd::Flush { reply }).await;
    assert!(matches!(result.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    assert!(h.actor.streams[&1].recv_stopped);
    let (fin, _, _) = expect_stream_frame(h.actor.next_stream_frame(1, None));
    assert_eq!(fin, Frame::Stream { stream_id: 1, offset: 0, data: Bytes::new() });
    h.actor.retire_if_done(1);
    assert!(h.actor.streams.is_empty());
    assert!(!h.actor.is_flushed());
    assert_eq!(h.actor.pop_pending_control_frame(), Some(Frame::StopSending { stream_id: 1 }));
}

#[tokio::test]
async fn split_preserves_partial_read_and_allows_shorter_write_after_cancellation() {
    let (mut h, mut stream) = pending_write().await;
    let peer = h.actor.peer_addr;
    let packet = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"abc") }],
    };
    feed_datagram(&mut h.actor, peer, encode_pkt(&packet), &mut Vec::new(), Instant::now()).await;
    let mut first = [0];
    stream.read_exact(&mut first).await.unwrap();
    assert_eq!(&first, b"a");
    let (mut recv, mut send) = stream.into_split();
    let mut rest = [0; 2];
    recv.read_exact(&mut rest).await.unwrap();
    assert_eq!(&rest, b"bc");
    h.actor.drain_write_cmds(None);
    assert_eq!(send.write(b"z").await.unwrap(), 1);
    send.finish().await.unwrap();
    send.shutdown().await.unwrap();
    assert_eq!(send.write(b"!").await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    drop(send);
    assert!(
        matches!(h.actor.write_rx.try_recv(), Ok(StreamWriteCmd::Data { data, .. }) if data == b"z"[..])
    );
    assert!(matches!(h.actor.write_rx.try_recv(), Ok(StreamWriteCmd::Finish { stream_id: 1 })));
    assert!(h.actor.write_rx.is_empty());
    assert_eq!(h.actor.conn_flow.conn_budget.used(), WRITE_CHANNEL_CAPACITY + 1);
}

#[tokio::test]
async fn splitting_a_finished_stream_does_not_send_a_second_fin() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let mut stream = h.actor.add_stream(7);
    stream.finish().await.unwrap();
    let (recv, mut send) = stream.into_split();
    assert!(format!("{recv:?}").contains("stream_id: 7"));
    assert!(format!("{send:?}").contains("stream_id: 7"));
    send.finish().await.unwrap();
    drop(send);
    assert!(matches!(h.actor.write_rx.try_recv(), Ok(StreamWriteCmd::Finish { stream_id: 7 })));
    assert!(h.actor.write_rx.is_empty());
    assert!(!h.actor.process_stream_signals());
}

#[tokio::test]
async fn early_peer_stops_are_bounded_and_do_not_open_streams() {
    let mut h =
        make_actor(EndpointConfig { max_concurrent_streams: 1, ..Default::default() }).await;
    assert!(h.actor.handle_stop_sending(1));
    assert!(h.actor.handle_stop_sending(1));
    assert!(!h.actor.handle_stop_sending(2));
    assert!(h.actor.streams.is_empty());
    assert!(h.accept_rx.is_empty());
    let (recv, mut send) = h.actor.add_stream(1).into_split();
    assert_eq!(send.finish().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert!(h.actor.early_peer_stops.is_empty());
    drop(recv);
    h.actor.process_stream_signals();
    assert!(h.actor.streams.is_empty());
    assert!(h.actor.handle_stop_sending(1));
    assert!(h.actor.handle_stop_sending(2));
}

#[tokio::test]
async fn peer_stop_after_recv_drop_retires_without_another_fin() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let (recv, _send) = h.actor.add_stream(1).into_split();
    drop(recv);
    h.actor.process_stream_signals();
    assert!(!h.actor.streams[&1].fin_queued);
    assert!(!h.actor.streams[&1].shared.budget.is_closed());
    assert!(h.actor.handle_stop_sending(1));
    assert!(h.actor.streams.is_empty());
    assert!(h.actor.closed_streams.contains_key(&1));
}

#[tokio::test]
async fn discarded_ranges_credit_only_new_bytes_across_retirement() {
    let mut h = make_actor(EndpointConfig::default()).await;
    let (recv, _send) = h.actor.add_stream(1).into_split();
    let _other = h.actor.add_stream(2);
    drop(recv);
    h.actor.process_stream_signals();
    let peer = h.actor.peer_addr;
    for (pn, stream_id, offset) in [(1, 2, 0), (2, 1, 2), (3, 1, 0), (4, 1, 3)] {
        let packet = Packet {
            header: PacketHeader { cid: 7, pn },
            frames: vec![Frame::Stream { stream_id, offset, data: Bytes::from_static(b"ab") }],
        };
        feed_datagram(&mut h.actor, peer, encode_pkt(&packet), &mut Vec::new(), Instant::now())
            .await;
        if pn == 2 {
            assert!(h.actor.handle_stop_sending(1));
            assert!(!h.actor.streams.contains_key(&1));
        }
    }
    assert_eq!(h.actor.conn_bytes_recvd, 7);
    assert_eq!(h.actor.conn_bytes_read, 5);
    assert_eq!(h.actor.conn_unread_bytes, 2);
    assert_eq!(h.actor.active_recv_streams, 1);
    assert_eq!(h.actor.conn_ooo_bytes, 0);
}
