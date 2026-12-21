//! 流控与资源上限黑盒测试：仅通过公开 API 与真实 UDP 数据报验证接收窗口、
//! 连接级总窗口、流丢弃、发送预算与 accept 队列上限。

mod common;

use std::collections::HashMap;
use std::time::Duration;

use bytes::BytesMut;
use spate_udp::{Endpoint, EndpointConfig, Frame, Packet, PacketHeader};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::time::timeout;

fn quiet_config() -> EndpointConfig {
    EndpointConfig { log_migrations: false, ..EndpointConfig::default() }
}

async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    let res = timeout(Duration::from_secs(5), async {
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

#[tokio::test]
async fn flow_control_server_not_reading_bounds_memory_and_recovers() {
    let server_cfg = EndpointConfig {
        max_stream_recv_bytes: 16 * 1024,
        max_conn_recv_bytes: 32 * 1024,
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload = common::make_payload(0xFC01, 96 * 1024);
    let expected = payload.clone();

    let client_conn = client.connect(server_addr, 0xFC01).await.expect("connect");
    let client_obs = client_conn.clone();
    let mut stream = client_conn.open_stream(1).await.expect("open stream");
    let write_task = tokio::spawn(async move {
        stream.write_all(&payload).await?;
        stream.finish().await?;
        client_conn.flush().await
    });

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut srv_stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    wait_until(
        || srv_conn.stats().recv_buffered_bytes >= 8 * 1024,
        "server receive buffer to fill",
    )
    .await;
    let buffered = srv_conn.stats().recv_buffered_bytes;
    assert!(
        buffered <= 16 * 1024,
        "server buffered {buffered} bytes exceeds stream receive window"
    );

    let mut received = Vec::with_capacity(expected.len());
    timeout(Duration::from_secs(10), srv_stream.read_to_end(&mut received))
        .await
        .expect("server read timeout")
        .expect("server read");
    assert_eq!(received, expected);
    timeout(Duration::from_secs(10), write_task)
        .await
        .expect("client write timeout")
        .expect("client write task panicked")
        .expect("client write/flush");
    assert_eq!(client_obs.stats().send_buffered_bytes, 0);
    assert!(srv_conn.stats().recv_buffered_bytes <= 16 * 1024);
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_dropped_stream_frees_credits_and_peer_stops() {
    let server_cfg = EndpointConfig {
        max_stream_recv_bytes: 8 * 1024,
        max_conn_recv_bytes: 16 * 1024,
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload = common::make_payload(0xFC02, 32 * 1024);

    let client_conn = client.connect(server_addr, 0xFC02).await.expect("connect");
    let client_obs = client_conn.clone();
    let client_task = tokio::spawn(async move {
        let mut stream = client_conn.open_stream(1).await?;
        stream.write_all(&payload).await?;
        let err = timeout(Duration::from_secs(5), async {
            loop {
                match stream.write(b"x").await {
                    Ok(_) => tokio::task::yield_now().await,
                    Err(err) => break err,
                }
            }
        })
        .await
        .expect("timed out waiting for STOP_SENDING");
        assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(stream.flush().await.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(stream.finish().await.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
        let mut hello = [0u8; 5];
        stream.read_exact(&mut hello).await?;
        assert_eq!(&hello, b"hello");
        Ok::<_, std::io::Error>(())
    });

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut srv_stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    srv_stream.write_all(b"hello").await.expect("server write hello");
    srv_conn.flush().await.expect("server flush hello");
    wait_until(|| srv_conn.stats().recv_buffered_bytes > 0, "server to buffer client data").await;
    assert!(srv_conn.stats().recv_buffered_bytes <= 8 * 1024);
    drop(srv_stream);
    wait_until(
        || srv_conn.stats().recv_buffered_bytes == 0,
        "dropped stream credits to be released",
    )
    .await;

    timeout(Duration::from_secs(5), client_task)
        .await
        .expect("client task timeout")
        .expect("client task panicked")
        .expect("client task");
    assert_eq!(client_obs.stats().send_buffered_bytes, 0);
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_multi_stream_independent_blocking() {
    let server_cfg = EndpointConfig {
        max_stream_recv_bytes: 8 * 1024,
        max_conn_recv_bytes: 256 * 1024,
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload1 = common::make_payload(0xFC03, 96 * 1024);
    let payload2 = common::make_payload(0xFC04, 16 * 1024);
    let expected1 = payload1.clone();
    let expected2 = payload2.clone();

    let conn = client.connect(server_addr, 0xFC03).await.expect("connect");
    let mut s1 = conn.open_stream(1).await.expect("open stream 1");
    let mut s2 = conn.open_stream(2).await.expect("open stream 2");
    let conn1 = conn.clone();
    let task1 = tokio::spawn(async move {
        s1.write_all(&payload1).await?;
        s1.finish().await?;
        conn1.flush().await
    });
    let task2 = tokio::spawn(async move {
        s2.write_all(&payload2).await?;
        s2.finish().await
    });

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut streams = HashMap::new();
    while streams.len() < 2 {
        let stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        streams.insert(stream.stream_id(), stream);
    }
    let mut stream2 = streams.remove(&2).expect("stream 2");
    let mut got2 = Vec::new();
    timeout(Duration::from_secs(5), stream2.read_to_end(&mut got2))
        .await
        .expect("stream 2 read timeout")
        .expect("stream 2 read");
    assert_eq!(got2, expected2);
    timeout(Duration::from_secs(5), task2)
        .await
        .expect("task 2 timeout")
        .expect("task 2 panicked")
        .expect("task 2 finish");
    assert!(!task1.is_finished(), "blocked stream 1 should not finish before being read");

    let mut stream1 = streams.remove(&1).expect("stream 1");
    let mut got1 = Vec::new();
    timeout(Duration::from_secs(10), stream1.read_to_end(&mut got1))
        .await
        .expect("stream 1 read timeout")
        .expect("stream 1 read");
    assert_eq!(got1, expected1);
    timeout(Duration::from_secs(10), task1)
        .await
        .expect("task 1 timeout")
        .expect("task 1 panicked")
        .expect("task 1 flush");
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_connection_window_bounds_all_streams_and_recovers() {
    let server_cfg = EndpointConfig {
        max_stream_recv_bytes: 64 * 1024,
        max_conn_recv_bytes: 80 * 1024,
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload1 = common::make_payload(0xFC05, 48 * 1024);
    let payload2 = common::make_payload(0xFC06, 48 * 1024);
    let expected1 = payload1.clone();
    let expected2 = payload2.clone();

    let conn = client.connect(server_addr, 0xFC05).await.expect("connect");
    let mut s1 = conn.open_stream(1).await.expect("open stream 1");
    let mut s2 = conn.open_stream(2).await.expect("open stream 2");
    let conn1 = conn.clone();
    let task1 = tokio::spawn(async move {
        s1.write_all(&payload1).await?;
        s1.finish().await?;
        conn1.flush().await
    });
    let conn2 = conn.clone();
    let task2 = tokio::spawn(async move {
        s2.write_all(&payload2).await?;
        s2.finish().await?;
        conn2.flush().await
    });

    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut streams = HashMap::new();
    while streams.len() < 2 {
        let stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        streams.insert(stream.stream_id(), stream);
    }
    wait_until(
        || srv_conn.stats().recv_buffered_bytes >= 75 * 1024,
        "connection receive window to buffer data",
    )
    .await;
    let buffered = srv_conn.stats().recv_buffered_bytes;
    assert!(
        buffered <= 80 * 1024,
        "connection buffered {buffered} bytes exceeds connection receive window"
    );

    let mut stream1 = streams.remove(&1).expect("stream 1");
    let mut got1 = Vec::new();
    timeout(Duration::from_secs(10), stream1.read_to_end(&mut got1))
        .await
        .expect("stream 1 read timeout")
        .expect("stream 1 read");
    assert_eq!(got1, expected1);
    let mut stream2 = streams.remove(&2).expect("stream 2");
    let mut got2 = Vec::new();
    timeout(Duration::from_secs(10), stream2.read_to_end(&mut got2))
        .await
        .expect("stream 2 read timeout")
        .expect("stream 2 read");
    assert_eq!(got2, expected2);
    timeout(Duration::from_secs(10), task1)
        .await
        .expect("task 1 timeout")
        .expect("task 1 panicked")
        .expect("task 1 flush");
    timeout(Duration::from_secs(10), task2)
        .await
        .expect("task 2 timeout")
        .expect("task 2 panicked")
        .expect("task 2 flush");
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_send_buffer_budget_blocks_and_releases_on_ack() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client_cfg = EndpointConfig { max_send_buffer_bytes: 128 * 1024, ..quiet_config() };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xFC07_u64;
    let payload = common::make_payload(0xFC07, 256 * 1024);
    let expected = payload.clone();
    let conn = client.connect(raw_addr, cid).await.expect("connect");
    let obs = conn.clone();
    let mut stream = conn.open_stream(1).await.expect("open stream");
    let write_task = tokio::spawn(async move {
        stream.write_all(&payload).await?;
        stream.finish().await?;
        conn.flush().await
    });

    let mut buf = vec![0u8; 65536];
    let mut client_addr = None;
    let mut raw_pn = 1u64;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while client_addr.is_none() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let (n, src) = timeout(remaining, raw.recv_from(&mut buf))
            .await
            .expect("timed out waiting for client control frame")
            .expect("raw recv");
        let pkt = Packet::decode(&buf[..n]).expect("decode client packet");
        if !pkt.frames.is_empty() {
            client_addr = Some(src);
        }
    }
    let client_addr = client_addr.unwrap();
    for frame in [
        Frame::MaxStreamData { stream_id: 1, max_offset: 1024 * 1024 },
        Frame::MaxData { max_offset: 1024 * 1024 },
    ] {
        let pkt = Packet { header: PacketHeader { cid, pn: raw_pn }, frames: vec![frame] };
        raw_pn += 1;
        raw.send_to(&encode_packet(&pkt), client_addr).await.expect("send credit");
    }

    wait_until(
        || obs.stats().send_buffered_bytes >= 128 * 1024,
        "client send buffer budget to fill",
    )
    .await;
    assert_eq!(obs.stats().send_buffered_bytes, 128 * 1024);
    assert!(!write_task.is_finished(), "write must block while send budget is exhausted");

    let mut received = vec![0u8; expected.len()];
    let mut filled = 0usize;
    let mut saw_fin = false;
    let mut pending_pns = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !saw_fin || filled < expected.len() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let (n, src) = timeout(remaining, raw.recv_from(&mut buf))
            .await
            .expect("timed out waiting for client data")
            .expect("raw recv");
        assert_eq!(src, client_addr);
        let pkt = Packet::decode(&buf[..n]).expect("decode client packet");
        pending_pns.push(pkt.header.pn);
        for frame in &pkt.frames {
            if let Frame::Stream { stream_id: 1, offset, data } = frame {
                if data.is_empty() {
                    saw_fin = true;
                } else {
                    let start = *offset as usize;
                    received[start..start + data.len()].copy_from_slice(data);
                    filled += data.len();
                }
            }
        }
        if pending_pns.len() >= 64
            || (filled >= 128 * 1024 && obs.stats().send_buffered_bytes < 128 * 1024)
        {
            let largest = *pending_pns.iter().max().unwrap();
            let ack = Packet {
                header: PacketHeader { cid, pn: raw_pn },
                frames: vec![Frame::Ack { largest_acked: largest, acked_pns: pending_pns.clone() }],
            };
            raw_pn += 1;
            raw.send_to(&encode_packet(&ack), client_addr).await.expect("send raw ack");
            pending_pns.clear();
        }
    }
    if !pending_pns.is_empty() {
        let largest = *pending_pns.iter().max().unwrap();
        let ack = Packet {
            header: PacketHeader { cid, pn: raw_pn },
            frames: vec![Frame::Ack { largest_acked: largest, acked_pns: pending_pns.clone() }],
        };
        raw.send_to(&encode_packet(&ack), client_addr).await.expect("send final raw ack");
    }
    timeout(Duration::from_secs(5), write_task)
        .await
        .expect("write task timeout")
        .expect("write task panicked")
        .expect("write/flush");
    assert_eq!(received, expected);
    assert_eq!(obs.stats().send_buffered_bytes, 0);
    client.close().await;
}

#[tokio::test]
async fn flow_control_accept_backlog_limits_and_recovers() {
    let server_cfg = EndpointConfig { max_accept_backlog: 2, max_connections: 8, ..quiet_config() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let mut clients = Vec::new();
    let mut client_conns = Vec::new();
    let mut streams = Vec::new();
    for i in 0..3u64 {
        let client =
            Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
        let conn = client.connect(server_addr, 0xFD00 + i).await.expect("connect");
        let mut stream = conn.open_stream(1).await.expect("open stream");
        stream.write_all(b"x").await.expect("write x");
        stream.finish().await.expect("finish");
        clients.push(client);
        client_conns.push(conn);
        streams.push(stream);
    }
    wait_until(
        || server.stats().accept_backlog == 2 && server.stats().active_connections == 2,
        "accept backlog to fill",
    )
    .await;
    assert_eq!(server.stats().accept_backlog, 2);
    assert_eq!(server.stats().active_connections, 2);

    let mut accepted = Vec::new();
    for _ in 0..2 {
        let conn = timeout(Duration::from_secs(2), server.accept())
            .await
            .expect("accept timeout")
            .expect("server accept");
        accepted.push(conn);
    }
    assert_eq!(server.stats().accept_backlog, 0);
    let third = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("timed out waiting for rejected client to retransmit")
        .expect("server accept third");
    accepted.push(third);
    assert_eq!(server.stats().active_connections, 3);
    for conn in accepted {
        let mut stream = timeout(Duration::from_secs(5), conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        let mut data = Vec::new();
        timeout(Duration::from_secs(5), stream.read_to_end(&mut data))
            .await
            .expect("read timeout")
            .expect("read");
        assert_eq!(data, b"x");
    }
    drop((streams, client_conns, clients));
    server.close().await;
}
