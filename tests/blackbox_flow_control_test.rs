//! 流控与资源上限黑盒测试：仅通过公开 API 与真实 UDP 数据报验证接收窗口、
//! 连接级总窗口、流丢弃、发送预算与 accept 队列上限。

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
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

fn record_stream_frames(
    packet: &Packet,
    received: &mut [u8],
    seen: &mut [bool],
    filled: &mut usize,
    saw_fin: &mut bool,
) {
    for frame in &packet.frames {
        if let Frame::Stream { stream_id: 1, offset, data } = frame {
            if data.is_empty() {
                *saw_fin = true;
            } else {
                let start = *offset as usize;
                let end = start + data.len();
                assert!(end <= received.len(), "stream frame out of bounds");
                received[start..end].copy_from_slice(data);
                for flag in &mut seen[start..end] {
                    if !*flag {
                        *flag = true;
                        *filled += 1;
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn flow_control_server_not_reading_bounds_memory_and_recovers() {
    let server_cfg = EndpointConfig { max_conn_recv_bytes: Some(64 * 1024), ..quiet_config() };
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
        buffered <= 64 * 1024,
        "server buffered {buffered} bytes exceeds connection receive window"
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
    assert!(srv_conn.stats().recv_buffered_bytes <= 64 * 1024);
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_dropped_stream_frees_credits_and_peer_stops() {
    let server_cfg = EndpointConfig { max_conn_recv_bytes: Some(64 * 1024), ..quiet_config() };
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
    assert!(srv_conn.stats().recv_buffered_bytes <= 64 * 1024);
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
    let server_cfg = EndpointConfig { max_conn_recv_bytes: Some(256 * 1024), ..quiet_config() };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let payload1 = common::make_payload(0xFC03, 192 * 1024);
    let payload2 = common::make_payload(0xFC04, 16 * 1024);
    let expected1 = payload1.clone();
    let expected2 = payload2.clone();

    let conn = client.connect(server_addr, 0xFC03).await.expect("connect");
    let mut s1 = conn.open_stream(1).await.expect("open stream 1");
    let mut s2 = conn.open_stream(2).await.expect("open stream 2");

    let task2 = tokio::spawn(async move {
        s2.write_all(&payload2).await?;
        s2.finish().await
    });
    let srv_conn = timeout(Duration::from_secs(5), server.accept())
        .await
        .expect("accept timeout")
        .expect("server accept");
    let mut stream2 = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream timeout")
        .expect("server accept stream");
    assert_eq!(stream2.stream_id(), 2);
    timeout(Duration::from_secs(5), task2)
        .await
        .expect("task 2 timeout")
        .expect("task 2 panicked")
        .expect("task 2 finish");

    let conn1 = conn.clone();
    let task1 = tokio::spawn(async move {
        s1.write_all(&payload1).await?;
        s1.finish().await?;
        conn1.flush().await
    });
    let mut stream1 = timeout(Duration::from_secs(5), srv_conn.accept_stream())
        .await
        .expect("accept stream 1 timeout")
        .expect("server accept stream 1");
    assert_eq!(stream1.stream_id(), 1);

    // With both receive streams active, the 256 KiB connection window splits to 128 KiB each.
    wait_until(
        || srv_conn.stats().recv_buffered_bytes >= 144 * 1024,
        "two active receive streams to fill their per-stream shares",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(srv_conn.stats().recv_buffered_bytes, 144 * 1024);
    assert!(!task1.is_finished(), "blocked stream 1 should not finish before being read");

    let mut got1 = Vec::new();
    timeout(Duration::from_secs(10), stream1.read_to_end(&mut got1))
        .await
        .expect("stream 1 read timeout")
        .expect("stream 1 read");
    assert_eq!(got1, expected1);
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
    server.close().await;
    client.close().await;
}

#[tokio::test]
async fn flow_control_connection_window_bounds_all_streams_and_recovers() {
    let server_cfg = EndpointConfig { max_conn_recv_bytes: Some(80 * 1024), ..quiet_config() };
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
    let client_cfg = EndpointConfig { max_send_buffer_bytes: Some(128 * 1024), ..quiet_config() };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");
    let cid = 0xFC07_u64;
    let payload = common::make_payload(0xFC07, 256 * 1024);
    let expected = payload.clone();
    let conn = client.connect(raw_addr, cid).await.expect("connect");
    let obs = conn.clone();
    let mut stream = conn.open_stream(1).await.expect("open stream");
    let mut write_task = tokio::spawn(async move {
        stream.write_all(&payload).await?;
        stream.finish().await?;
        conn.flush().await
    });

    let mut buf = vec![0u8; 65536];
    let mut received = vec![0u8; expected.len()];
    let mut seen = vec![false; expected.len()];
    let mut filled = 0usize;
    let mut saw_fin = false;
    let mut pending_pns = Vec::new();
    let mut raw_pn = 1u64;
    let mut client_addr = None;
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
            pending_pns.push(pkt.header.pn);
            record_stream_frames(&pkt, &mut received, &mut seen, &mut filled, &mut saw_fin);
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

    loop {
        tokio::select! {
            recv = raw.recv_from(&mut buf) => {
                let (n, src) = recv.expect("raw recv");
                assert_eq!(src, client_addr);
                let pkt = Packet::decode(&buf[..n]).expect("decode client packet");
                pending_pns.push(pkt.header.pn);
                record_stream_frames(&pkt, &mut received, &mut seen, &mut filled, &mut saw_fin);
                if !pending_pns.is_empty() {
                    let largest = *pending_pns.iter().max().expect("pending pn");
                    let ack = Packet {
                        header: PacketHeader { cid, pn: raw_pn },
                        frames: vec![Frame::Ack {
                            largest_acked: largest,
                            acked_pns: std::mem::take(&mut pending_pns),
                        }],
                    };
                    raw_pn += 1;
                    raw.send_to(&encode_packet(&ack), client_addr).await.expect("send raw ack");
                }
            }
            res = &mut write_task => {
                res.expect("write task panicked").expect("write/flush");
                break;
            }
        }
    }
    assert!(saw_fin, "client FIN was not received");
    assert_eq!(filled, expected.len());
    assert_eq!(received, expected);
    assert_eq!(obs.stats().send_buffered_bytes, 0);
    client.close().await;
}

#[tokio::test]
async fn flow_control_default_send_budget_blocks_and_releases_on_ack() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let cid = 0xFC08_u64;
    let payload = common::make_payload(0xFC08, 5 * 1024 * 1024);
    let expected = payload.clone();
    let conn = client.connect(raw_addr, cid).await.expect("connect");
    let obs = conn.clone();
    let mut stream = conn.open_stream(1).await.expect("open stream");
    let mut write_task = tokio::spawn(async move {
        stream.write_all(&payload).await?;
        stream.finish().await?;
        conn.flush().await
    });

    let mut buf = vec![0u8; 65536];
    let mut received = vec![0u8; expected.len()];
    let mut seen = vec![false; expected.len()];
    let mut filled = 0usize;
    let mut saw_fin = false;
    let mut pending_pns = Vec::new();
    let mut raw_pn = 1u64;
    let mut client_addr = None;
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
            pending_pns.push(pkt.header.pn);
            record_stream_frames(&pkt, &mut received, &mut seen, &mut filled, &mut saw_fin);
        }
    }
    let client_addr = client_addr.unwrap();
    for frame in [
        Frame::MaxStreamData { stream_id: 1, max_offset: 8 * 1024 * 1024 },
        Frame::MaxData { max_offset: 8 * 1024 * 1024 },
    ] {
        let pkt = Packet { header: PacketHeader { cid, pn: raw_pn }, frames: vec![frame] };
        raw_pn += 1;
        raw.send_to(&encode_packet(&pkt), client_addr).await.expect("send credit");
    }

    wait_until(
        || obs.stats().send_buffered_bytes >= 2 * 1024 * 1024,
        "default single-stream send budget to fill",
    )
    .await;
    assert_eq!(obs.stats().send_buffered_bytes, 2 * 1024 * 1024);
    assert!(!write_task.is_finished(), "write must block while stream send budget is exhausted");

    loop {
        tokio::select! {
            recv = raw.recv_from(&mut buf) => {
                let (n, src) = recv.expect("raw recv");
                assert_eq!(src, client_addr);
                let pkt = Packet::decode(&buf[..n]).expect("decode client packet");
                pending_pns.push(pkt.header.pn);
                record_stream_frames(&pkt, &mut received, &mut seen, &mut filled, &mut saw_fin);
                if !pending_pns.is_empty() {
                    let largest = *pending_pns.iter().max().expect("pending pn");
                    let ack = Packet {
                        header: PacketHeader { cid, pn: raw_pn },
                        frames: vec![Frame::Ack {
                            largest_acked: largest,
                            acked_pns: std::mem::take(&mut pending_pns),
                        }],
                    };
                    raw_pn += 1;
                    raw.send_to(&encode_packet(&ack), client_addr).await.expect("send raw ack");
                }
            }
            res = &mut write_task => {
                res.expect("write task panicked").expect("write/flush");
                break;
            }
        }
    }
    assert!(saw_fin, "client FIN was not received");
    assert_eq!(filled, expected.len());
    assert_eq!(received, expected);
    assert_eq!(obs.stats().send_buffered_bytes, 0);
    client.close().await;
}

#[tokio::test]
async fn flow_control_default_conn_budget_bounds_multiple_streams() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");
    let conn = client.connect(raw_addr, 0xFC09).await.expect("connect");
    let obs = conn.clone();
    let payload = common::make_payload(0xFC09, 5 * 1024 * 1024);
    let mut streams = Vec::new();
    for stream_id in 1..=3u64 {
        streams.push(conn.open_stream(stream_id).await.expect("open stream"));
    }
    let mut tasks = Vec::new();
    for mut stream in streams {
        let data = payload.clone();
        tasks.push(tokio::spawn(async move {
            let _ = stream.write_all(&data).await;
        }));
    }
    wait_until(
        || obs.stats().send_buffered_bytes >= 2 * 1024 * 1024 - 4096,
        "default connection send budget to fill",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let buffered = obs.stats().send_buffered_bytes;
    assert!(
        (2 * 1024 * 1024 - 4096..=2 * 1024 * 1024).contains(&buffered),
        "buffered {buffered} should fill the 2 MiB default connection send budget"
    );
    for task in &tasks {
        assert!(!task.is_finished(), "writes must block while connection send budget is exhausted");
    }
    for task in tasks {
        task.abort();
    }
    client.close().await;
}

#[tokio::test]
async fn flow_control_single_stream_budget_scales_with_stream_count() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client = Endpoint::bind_with_config(
        "127.0.0.1:0",
        EndpointConfig { max_send_buffer_bytes: Some(1024 * 1024), ..quiet_config() },
    )
    .await
    .expect("bind client");
    let cid = 0xFC0A_u64;
    let payload = common::make_payload(0xFC0A, 2 * 1024 * 1024);
    let expected = payload.clone();
    let conn = client.connect(raw_addr, cid).await.expect("connect");
    let obs = conn.clone();

    // Activate stream 2 with one byte so the connection counts two active send streams.
    let mut stream2 = conn.open_stream(2).await.expect("open stream 2");
    stream2.write_all(b"x").await.expect("write stream 2 marker");
    let mut buf = vec![0u8; 65536];
    let mut client_addr = None;
    let mut stream2_pn = None;
    let mut raw_pn = 1u64;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while client_addr.is_none() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let (n, src) = timeout(remaining, raw.recv_from(&mut buf))
            .await
            .expect("timed out waiting for stream 2 frame")
            .expect("raw recv");
        let pkt = Packet::decode(&buf[..n]).expect("decode client packet");
        if pkt.frames.iter().any(|frame| {
            matches!(frame, Frame::Stream { stream_id: 2, offset: 0, data } if data.as_ref() == b"x")
        }) {
            client_addr = Some(src);
            stream2_pn = Some(pkt.header.pn);
        }
    }
    let client_addr = client_addr.unwrap();
    for frame in [
        Frame::MaxStreamData { stream_id: 1, max_offset: 8 * 1024 * 1024 },
        Frame::MaxData { max_offset: 8 * 1024 * 1024 },
        Frame::MaxStreamData { stream_id: 2, max_offset: 8 * 1024 * 1024 },
    ] {
        let pkt = Packet { header: PacketHeader { cid, pn: raw_pn }, frames: vec![frame] };
        raw_pn += 1;
        raw.send_to(&encode_packet(&pkt), client_addr).await.expect("send credit");
    }

    let mut stream1 = conn.open_stream(1).await.expect("open stream 1");
    let conn1 = conn.clone();
    let mut write_task = tokio::spawn(async move {
        stream1.write_all(&payload).await?;
        stream1.finish().await?;
        conn1.flush().await
    });

    // Two active send streams split the 1 MiB connection budget to 512 KiB each.
    wait_until(
        || obs.stats().send_buffered_bytes > 512 * 1024,
        "stream 1 to cap at half the connection send budget",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(obs.stats().send_buffered_bytes, 512 * 1024 + 1);
    assert!(
        !write_task.is_finished(),
        "stream 1 must stay blocked at 512 KiB with two active streams"
    );

    // ACK stream 2's marker so it becomes idle and stream 1 regains the full 1 MiB budget.
    let ack = Packet {
        header: PacketHeader { cid, pn: raw_pn },
        frames: vec![Frame::Ack {
            largest_acked: stream2_pn.expect("stream 2 pn"),
            acked_pns: vec![stream2_pn.expect("stream 2 pn")],
        }],
    };
    raw_pn += 1;
    raw.send_to(&encode_packet(&ack), client_addr).await.expect("ack stream 2 marker");

    wait_until(
        || obs.stats().send_buffered_bytes >= 1024 * 1024,
        "stream 1 to regain full connection budget",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(obs.stats().send_buffered_bytes, 1024 * 1024);
    assert!(!write_task.is_finished(), "stream 1 must stay blocked at the 1 MiB connection budget");

    let mut received = vec![0u8; expected.len()];
    let mut seen = vec![false; expected.len()];
    let mut filled = 0usize;
    let mut saw_fin = false;
    timeout(Duration::from_secs(10), async {
        loop {
            tokio::select! {
                biased;
                res = &mut write_task => {
                    res.expect("stream 1 write task panicked").expect("stream 1 write/flush");
                    break;
                }
                recv = raw.recv_from(&mut buf) => {
                    let (n, src) = recv.expect("raw recv");
                    assert_eq!(src, client_addr);
                    let pkt = Packet::decode(&buf[..n]).expect("decode client packet");
                    record_stream_frames(&pkt, &mut received, &mut seen, &mut filled, &mut saw_fin);
                    let ack = Packet {
                        header: PacketHeader { cid, pn: raw_pn },
                        frames: vec![Frame::Ack {
                            largest_acked: pkt.header.pn,
                            acked_pns: vec![pkt.header.pn],
                        }],
                    };
                    raw_pn += 1;
                    raw.send_to(&encode_packet(&ack), client_addr).await.expect("send raw ack");
                }
            }
        }
    })
    .await
    .expect("timed out draining stream 1 data");
    assert!(saw_fin, "stream 1 FIN was not received");
    assert_eq!(filled, expected.len());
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
        || {
            let stats = server.stats();
            stats.accept_backlog == 2
                && stats.active_connections == 2
                && stats.connections_rejected > 0
        },
        "队列满后拒绝新连接",
    )
    .await;
    assert_eq!(server.stats().connections_accepted, 2);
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
    assert_eq!(server.stats().connections_accepted, 3);
    assert!(server.stats().connections_rejected > 0);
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

struct RawPeerStream {
    expected: Vec<u8>,
    data: Vec<u8>,
    seen: Vec<bool>,
    filled: usize,
    saw_fin: bool,
    pending_pns: Vec<u64>,
}

struct RawSendPeer {
    sock: UdpSocket,
    client_addr: Option<SocketAddr>,
    next_pn: HashMap<u64, u64>,
    streams: HashMap<u64, RawPeerStream>,
    buf: Vec<u8>,
}

impl RawSendPeer {
    fn new(sock: UdpSocket, expected: HashMap<u64, Vec<u8>>) -> Self {
        let streams = expected
            .into_iter()
            .map(|(cid, expected)| {
                let len = expected.len();
                (
                    cid,
                    RawPeerStream {
                        expected,
                        data: vec![0u8; len],
                        seen: vec![false; len],
                        filled: 0,
                        saw_fin: false,
                        pending_pns: Vec::new(),
                    },
                )
            })
            .collect();
        Self { sock, client_addr: None, next_pn: HashMap::new(), streams, buf: vec![0u8; 65536] }
    }

    fn record(&mut self, packet: &Packet) {
        let Some(stream) = self.streams.get_mut(&packet.header.cid) else {
            return;
        };
        if packet.frames.iter().any(Frame::is_ack_eliciting) {
            stream.pending_pns.push(packet.header.pn);
        }
        for frame in &packet.frames {
            let Frame::Stream { stream_id: 1, offset, data } = frame else {
                continue;
            };
            if data.is_empty() {
                stream.saw_fin = true;
                continue;
            }
            let start = *offset as usize;
            let end = start + data.len();
            assert!(end <= stream.data.len(), "stream frame out of bounds");
            stream.data[start..end].copy_from_slice(data);
            for flag in &mut stream.seen[start..end] {
                if !*flag {
                    *flag = true;
                    stream.filled += 1;
                }
            }
        }
    }

    async fn recv(&mut self) -> (SocketAddr, Packet) {
        let (n, src) = timeout(Duration::from_secs(10), self.sock.recv_from(&mut self.buf))
            .await
            .expect("raw recv timeout")
            .expect("raw recv");
        let packet = Packet::decode(&self.buf[..n]).expect("decode client packet");
        self.record(&packet);
        (src, packet)
    }

    async fn discover(&mut self) {
        loop {
            let (src, packet) = self.recv().await;
            if self.client_addr.is_none() {
                self.client_addr = Some(src);
            }
            if !packet.frames.is_empty() {
                return;
            }
        }
    }

    async fn send_frame(&mut self, cid: u64, frame: Frame) {
        let next = self.next_pn.entry(cid).or_insert(1);
        let pn = *next;
        *next += 1;
        let packet = Packet { header: PacketHeader { cid, pn }, frames: vec![frame] };
        let bytes = encode_packet(&packet);
        self.sock
            .send_to(&bytes, self.client_addr.expect("discovered client addr"))
            .await
            .expect("raw send");
    }

    async fn send_credits(&mut self, cid: u64, max_offset: u64) {
        self.send_frame(cid, Frame::MaxStreamData { stream_id: 1, max_offset }).await;
        self.send_frame(cid, Frame::MaxData { max_offset }).await;
    }

    async fn ack(&mut self, cid: u64) {
        let Some(stream) = self.streams.get_mut(&cid) else {
            return;
        };
        if stream.pending_pns.is_empty() {
            return;
        }
        let pns = std::mem::take(&mut stream.pending_pns);
        let largest = *pns.iter().max().expect("pending pns");
        self.send_frame(cid, Frame::Ack { largest_acked: largest, acked_pns: pns }).await;
    }

    fn assert_complete(&self, cid: u64) {
        let stream = self.streams.get(&cid).expect("stream state");
        assert_eq!(stream.filled, stream.expected.len(), "cid {cid} missing bytes");
        assert!(stream.saw_fin, "cid {cid} missing FIN");
        assert_eq!(stream.data, stream.expected, "cid {cid} payload mismatch");
    }
}

#[tokio::test]
async fn flow_control_shared_send_pool_across_connections_and_idle_wakeup() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 4,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let cid1 = 0xFD21_u64;
    let cid2 = 0xFD22_u64;
    let payload1 = common::make_payload(0xFD21, 1024 * 1024);
    let payload2 = common::make_payload(0xFD22, 1024 * 1024);
    let mut expected1 = vec![b'x'];
    expected1.extend_from_slice(&payload1);
    let mut expected2 = vec![b'x'];
    expected2.extend_from_slice(&payload2);
    let mut peer = RawSendPeer::new(raw, HashMap::from([(cid1, expected1), (cid2, expected2)]));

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
    let mut task1 = tokio::spawn(async move {
        stream1.write_all(&p1).await?;
        stream1.finish().await?;
        c1.flush().await
    });
    let mut task2 = tokio::spawn(async move {
        stream2.write_all(&p2).await?;
        stream2.finish().await?;
        c2.flush().await
    });

    // Two active connections split the 512 KiB send pool into 256 KiB each.
    wait_until(
        || {
            conn1.stats().send_buffered_bytes >= 256 * 1024 - 4096
                && conn2.stats().send_buffered_bytes >= 256 * 1024 - 4096
        },
        "both connections to fill their send share",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(conn1.stats().send_buffered_bytes, 256 * 1024);
    assert_eq!(conn2.stats().send_buffered_bytes, 256 * 1024);
    assert!(
        conn1.stats().send_buffered_bytes + conn2.stats().send_buffered_bytes <= 512 * 1024,
        "active connections must stay within the shared send pool"
    );

    // Releasing connection 1 frees its share; connection 2 expands to the full 512 KiB pool.
    peer.send_credits(cid1, 8 * 1024 * 1024).await;
    timeout(Duration::from_secs(10), async {
        loop {
            peer.ack(cid1).await;
            tokio::select! {
                res = &mut task1 => {
                    res.expect("task 1 panicked").expect("task 1 flush");
                    break;
                }
                (_, _) = peer.recv() => {}
            }
        }
    })
    .await
    .expect("connection 1 release timeout");
    assert_eq!(conn1.stats().send_buffered_bytes, 0);
    wait_until(
        || conn2.stats().send_buffered_bytes >= 512 * 1024,
        "connection 2 to wake and expand to the full send pool",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(conn2.stats().send_buffered_bytes, 512 * 1024);
    assert!(
        conn1.stats().send_buffered_bytes + conn2.stats().send_buffered_bytes <= 512 * 1024,
        "idle wakeup must stay within the shared send pool"
    );

    peer.send_credits(cid2, 8 * 1024 * 1024).await;
    timeout(Duration::from_secs(10), async {
        loop {
            peer.ack(cid2).await;
            tokio::select! {
                res = &mut task2 => {
                    res.expect("task 2 panicked").expect("task 2 flush");
                    break;
                }
                (_, _) = peer.recv() => {}
            }
        }
    })
    .await
    .expect("connection 2 release timeout");
    assert_eq!(conn2.stats().send_buffered_bytes, 0);
    peer.assert_complete(cid1);
    peer.assert_complete(cid2);
    client.close().await;
}

#[tokio::test]
async fn flow_control_send_budget_downgrade_preserves_buffered_data() {
    let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw bind");
    let raw_addr = raw.local_addr().expect("raw addr");
    let client_cfg = EndpointConfig {
        global_buffer_bytes: 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 4,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        ..quiet_config()
    };
    let client = Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client");

    let cid1 = 0xFD31_u64;
    let cid2 = 0xFD32_u64;
    let payload1 = common::make_payload(0xFD31, 1024 * 1024);
    let mut peer =
        RawSendPeer::new(raw, HashMap::from([(cid1, payload1.clone()), (cid2, b"y".to_vec())]));

    let conn1 = client.connect(raw_addr, cid1).await.expect("connect 1");
    peer.discover().await;
    let mut stream1 = conn1.open_stream(1).await.expect("open stream 1");
    let c1 = conn1.clone();
    let p1 = payload1.clone();
    let mut task1 = tokio::spawn(async move {
        stream1.write_all(&p1).await?;
        stream1.finish().await?;
        c1.flush().await
    });

    wait_until(
        || conn1.stats().send_buffered_bytes >= 512 * 1024,
        "single active connection to fill the 512 KiB send pool",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(conn1.stats().send_buffered_bytes, 512 * 1024);
    assert!(!task1.is_finished(), "connection 1 write must block at the pool limit");

    // A second active connection halves connection 1's share while it already holds 512 KiB.
    let conn2 = client.connect(raw_addr, cid2).await.expect("connect 2");
    let mut stream2 = conn2.open_stream(1).await.expect("open stream 2");
    let c2 = conn2.clone();
    let mut task2 = tokio::spawn(async move {
        stream2.write_all(b"y").await?;
        stream2.finish().await?;
        c2.flush().await
    });
    wait_until(|| conn2.stats().send_buffered_bytes >= 1, "connection 2 to become send-active")
        .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        conn1.stats().send_buffered_bytes,
        512 * 1024,
        "accepted data must be preserved when the dynamic share shrinks"
    );
    assert!(!task1.is_finished());

    peer.send_credits(cid1, 8 * 1024 * 1024).await;
    timeout(Duration::from_secs(10), async {
        loop {
            peer.ack(cid1).await;
            tokio::select! {
                res = &mut task1 => {
                    res.expect("task 1 panicked").expect("task 1 flush");
                    break;
                }
                (_, _) = peer.recv() => {}
            }
        }
    })
    .await
    .expect("connection 1 release timeout");
    assert_eq!(conn1.stats().send_buffered_bytes, 0);
    peer.assert_complete(cid1);

    peer.send_credits(cid2, 8 * 1024 * 1024).await;
    timeout(Duration::from_secs(10), async {
        loop {
            peer.ack(cid2).await;
            tokio::select! {
                res = &mut task2 => {
                    res.expect("task 2 panicked").expect("task 2 flush");
                    break;
                }
                (_, _) = peer.recv() => {}
            }
        }
    })
    .await
    .expect("connection 2 release timeout");
    assert_eq!(conn2.stats().send_buffered_bytes, 0);
    peer.assert_complete(cid2);
    client.close().await;
}

#[tokio::test]
async fn flow_control_shared_recv_pool_across_connections_and_idle_wakeup() {
    let server_cfg = EndpointConfig {
        global_buffer_bytes: 1024 * 1024,
        send_budget_ratio: 50,
        single_conn_budget_ratio: 100,
        max_connections: 4,
        max_send_buffer_bytes: Some(4 * 1024 * 1024),
        max_conn_recv_bytes: Some(4 * 1024 * 1024),
        ..quiet_config()
    };
    let server = Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", quiet_config()).await.expect("bind client");

    let cid1 = 0xFD41_u64;
    let cid2 = 0xFD42_u64;
    let conn1 = client.connect(server_addr, cid1).await.expect("connect 1");
    let conn2 = client.connect(server_addr, cid2).await.expect("connect 2");
    let mut stream1 = conn1.open_stream(1).await.expect("open stream 1");
    let mut stream2 = conn2.open_stream(1).await.expect("open stream 2");
    stream1.write_all(b"m").await.expect("write marker 1");
    stream2.write_all(b"m").await.expect("write marker 2");

    let mut srv_conns = HashMap::new();
    for _ in 0..2 {
        let srv_conn = timeout(Duration::from_secs(5), server.accept())
            .await
            .expect("accept timeout")
            .expect("server accept");
        let srv_stream = timeout(Duration::from_secs(5), srv_conn.accept_stream())
            .await
            .expect("accept stream timeout")
            .expect("server accept stream");
        srv_conns.insert(srv_conn.cid(), (srv_conn, srv_stream));
    }
    wait_until(
        || {
            srv_conns[&cid1].0.stats().recv_buffered_bytes >= 1
                && srv_conns[&cid2].0.stats().recv_buffered_bytes >= 1
        },
        "both connections to become receive-active",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    let payload1 = common::make_payload(0xFD41, 1024 * 1024);
    let payload2 = common::make_payload(0xFD42, 1024 * 1024);
    let mut expected1 = vec![b'm'];
    expected1.extend_from_slice(&payload1);
    let mut expected2 = vec![b'm'];
    expected2.extend_from_slice(&payload2);
    let c1 = conn1.clone();
    let c2 = conn2.clone();
    let p1 = payload1.clone();
    let p2 = payload2.clone();
    let task1 = tokio::spawn(async move {
        stream1.write_all(&p1).await?;
        stream1.finish().await?;
        c1.flush().await
    });
    let task2 = tokio::spawn(async move {
        stream2.write_all(&p2).await?;
        stream2.finish().await?;
        c2.flush().await
    });

    // Two active receive connections split the 512 KiB receive pool into 256 KiB each.
    wait_until(
        || {
            srv_conns[&cid1].0.stats().recv_buffered_bytes >= 256 * 1024 - 4096
                && srv_conns[&cid2].0.stats().recv_buffered_bytes >= 256 * 1024 - 4096
        },
        "both connections to fill their receive share",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let buf1 = srv_conns[&cid1].0.stats().recv_buffered_bytes;
    let buf2 = srv_conns[&cid2].0.stats().recv_buffered_bytes;
    assert!(buf1 <= 256 * 1024, "connection 1 buffered {buf1} exceeds its share");
    assert!(buf2 <= 256 * 1024, "connection 2 buffered {buf2} exceeds its share");
    assert!(buf1 + buf2 <= 512 * 1024, "total receive buffering exceeds the shared pool");

    // Reading connection 1 frees its share; connection 2 expands to the full 512 KiB pool.
    let (_srv_conn1, mut srv_stream1) = srv_conns.remove(&cid1).expect("server conn 1");
    let mut got1 = Vec::new();
    timeout(Duration::from_secs(10), srv_stream1.read_to_end(&mut got1))
        .await
        .expect("server read 1 timeout")
        .expect("server read 1");
    assert_eq!(got1, expected1);
    timeout(Duration::from_secs(10), task1)
        .await
        .expect("task 1 timeout")
        .expect("task 1 panicked")
        .expect("task 1 flush");
    wait_until(
        || srv_conns[&cid2].0.stats().recv_buffered_bytes >= 512 * 1024 - 4096,
        "connection 2 receive window to expand to the full pool",
    )
    .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let buf2 = srv_conns[&cid2].0.stats().recv_buffered_bytes;
    assert!(buf2 <= 512 * 1024, "connection 2 buffered {buf2} exceeds the receive pool");

    let (_srv_conn2, mut srv_stream2) = srv_conns.remove(&cid2).expect("server conn 2");
    let mut got2 = Vec::new();
    timeout(Duration::from_secs(10), srv_stream2.read_to_end(&mut got2))
        .await
        .expect("server read 2 timeout")
        .expect("server read 2");
    assert_eq!(got2, expected2);
    timeout(Duration::from_secs(10), task2)
        .await
        .expect("task 2 timeout")
        .expect("task 2 panicked")
        .expect("task 2 flush");
    assert_eq!(_srv_conn2.stats().recv_buffered_bytes, 0);
    server.close().await;
    client.close().await;
}
