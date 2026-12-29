mod common;

use std::io::ErrorKind;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use spate_udp::protocol::{
    FRAME_TYPE_ACK, FRAME_TYPE_CONNECTION_CLOSE, FRAME_TYPE_STREAM, MAX_DATAGRAM_SIZE,
    PACKET_HEADER_LEN,
};
use spate_udp::stream::StreamRecvBuffer;
use spate_udp::{Endpoint, EndpointConfig, Frame, Packet, PacketHeader, ProtocolError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::time::timeout;

#[tokio::test]
async fn boundary_config_validation_matrix_and_bind_errors() {
    let valid = [
        EndpointConfig::default(),
        EndpointConfig { max_chunk_size: 1, ..EndpointConfig::default() },
        EndpointConfig { max_chunk_size: MAX_DATAGRAM_SIZE - 35, ..EndpointConfig::default() },
        EndpointConfig {
            initial_cwnd_bytes: 1,
            min_cwnd_bytes: 1,
            max_inflight_bytes: Some(1),
            ..EndpointConfig::default()
        },
        EndpointConfig { rto: Duration::from_nanos(1), ..EndpointConfig::default() },
        EndpointConfig { ack_delay: Duration::ZERO, ..EndpointConfig::default() },
        EndpointConfig { fast_loss_threshold: None, ..EndpointConfig::default() },
        EndpointConfig { idle_timeout: None, ..EndpointConfig::default() },
    ];
    for cfg in valid {
        cfg.validate().expect("boundary config should be valid");
    }

    let invalid = [
        EndpointConfig { max_chunk_size: 0, ..EndpointConfig::default() },
        EndpointConfig { max_chunk_size: MAX_DATAGRAM_SIZE - 34, ..EndpointConfig::default() },
        EndpointConfig { initial_cwnd_bytes: 0, ..EndpointConfig::default() },
        EndpointConfig { min_cwnd_bytes: 0, ..EndpointConfig::default() },
        EndpointConfig { max_inflight_bytes: Some(0), ..EndpointConfig::default() },
        EndpointConfig { rto: Duration::ZERO, ..EndpointConfig::default() },
        EndpointConfig { ack_batch_threshold: 0, ..EndpointConfig::default() },
        EndpointConfig { max_connections: 0, ..EndpointConfig::default() },
        EndpointConfig { max_concurrent_streams: 0, ..EndpointConfig::default() },
        EndpointConfig { global_buffer_bytes: 0, ..EndpointConfig::default() },
        EndpointConfig { send_budget_ratio: 0, ..EndpointConfig::default() },
        EndpointConfig { send_budget_ratio: 100, ..EndpointConfig::default() },
        EndpointConfig { single_conn_budget_ratio: 0, ..EndpointConfig::default() },
        EndpointConfig { single_conn_budget_ratio: 101, ..EndpointConfig::default() },
        EndpointConfig { max_send_buffer_bytes: Some(64 * 1024 - 1), ..EndpointConfig::default() },
        EndpointConfig { max_conn_recv_bytes: Some(64 * 1024 - 1), ..EndpointConfig::default() },
        EndpointConfig { global_buffer_bytes: 1024 * 1024, ..EndpointConfig::default() },
        EndpointConfig { max_conn_recv_bytes: Some(0), ..EndpointConfig::default() },
        EndpointConfig { max_send_buffer_bytes: Some(0), ..EndpointConfig::default() },
        EndpointConfig { max_accept_backlog: 0, ..EndpointConfig::default() },
        EndpointConfig { idle_timeout: Some(Duration::ZERO), ..EndpointConfig::default() },
    ];
    for cfg in invalid {
        assert_eq!(
            cfg.validate().expect_err("invalid config must be rejected").kind(),
            ErrorKind::InvalidInput
        );
        let bind = Endpoint::bind_with_config("127.0.0.1:0", cfg).await;
        assert_eq!(
            bind.expect_err("invalid config must fail bind").kind(),
            ErrorKind::InvalidInput
        );
    }

    assert!(Endpoint::bind("this is not a socket address").await.is_err());

    let first = Endpoint::bind("127.0.0.1:0").await.expect("first bind");
    let occupied = first.local_addr().expect("first local addr");
    assert_ne!(occupied.port(), 0);
    let second = Endpoint::bind(occupied).await;
    assert_eq!(second.expect_err("duplicate bind must fail").kind(), ErrorKind::AddrInUse);

    let wildcard = Endpoint::bind("0.0.0.0:0").await.expect("wildcard bind");
    assert_ne!(wildcard.local_addr().expect("wildcard local addr").port(), 0);
}

#[tokio::test]
async fn boundary_dynamic_budget_exact_thresholds() {
    let base = EndpointConfig {
        max_connections: 1,
        global_buffer_bytes: 128 * 1024,
        send_budget_ratio: 50,
        max_send_buffer_bytes: Some(64 * 1024),
        max_conn_recv_bytes: Some(64 * 1024),
        ..EndpointConfig::default()
    };
    base.validate().expect("exact 64 KiB per-pool floor must be valid");
    let ep =
        Endpoint::bind_with_config("127.0.0.1:0", base.clone()).await.expect("bind exact floor");
    ep.close().await;

    let below = EndpointConfig { global_buffer_bytes: 128 * 1024 - 1, ..base.clone() };
    assert_eq!(
        below.validate().expect_err("one byte below pool floor").kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Endpoint::bind_with_config("127.0.0.1:0", below)
            .await
            .expect_err("one byte below pool floor bind")
            .kind(),
        ErrorKind::InvalidInput
    );

    let ratio1 =
        EndpointConfig { global_buffer_bytes: 6_553_600, send_budget_ratio: 1, ..base.clone() };
    ratio1.validate().expect("ratio 1 with exact send pool floor must be valid");
    let ep = Endpoint::bind_with_config("127.0.0.1:0", ratio1).await.expect("bind ratio 1");
    ep.close().await;

    let ratio1_below =
        EndpointConfig { global_buffer_bytes: 6_553_599, send_budget_ratio: 1, ..base.clone() };
    assert_eq!(
        ratio1_below.validate().expect_err("ratio 1 below send pool floor").kind(),
        ErrorKind::InvalidInput
    );

    let ratio99 =
        EndpointConfig { global_buffer_bytes: 6_553_600, send_budget_ratio: 99, ..base.clone() };
    ratio99.validate().expect("ratio 99 with exact receive pool floor must be valid");
    let ep = Endpoint::bind_with_config("127.0.0.1:0", ratio99).await.expect("bind ratio 99");
    ep.close().await;

    let default_floor = EndpointConfig {
        max_connections: 1024,
        global_buffer_bytes: 128 * 1024 * 1024,
        ..EndpointConfig::default()
    };
    default_floor.validate().expect("default 1024-connection pool floor must be valid");
    let ep =
        Endpoint::bind_with_config("127.0.0.1:0", default_floor).await.expect("bind default floor");
    ep.close().await;

    let default_floor_below = EndpointConfig {
        max_connections: 1024,
        global_buffer_bytes: 128 * 1024 * 1024 - 1,
        ..EndpointConfig::default()
    };
    assert_eq!(
        default_floor_below.validate().expect_err("below default 1024-connection floor").kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn boundary_protocol_roundtrip_extreme_fields() {
    let max_stream = Packet {
        header: PacketHeader { cid: u64::MAX, pn: u64::MAX },
        frames: vec![
            Frame::Stream {
                stream_id: u64::MAX,
                offset: u64::MAX,
                data: Bytes::from(vec![0xAB; u16::MAX as usize]),
            },
            Frame::ack_from_pns(u64::MAX, 123, &[0, 1, u64::MAX]),
            Frame::ConnectionClose {
                error_code: u16::MAX,
                reason: Bytes::from(vec![b'r'; u16::MAX as usize]),
            },
        ],
    };
    let mut buf = BytesMut::new();
    max_stream.encode(&mut buf).expect("encode extreme packet");
    assert_eq!(buf.len(), max_stream.encoded_len());
    assert_eq!(Packet::decode(&buf).expect("decode extreme packet"), max_stream);
    assert_eq!(Packet::decode_bytes(buf.clone().freeze()).expect("decode_bytes"), max_stream);
    assert!(max_stream.is_ack_eliciting());

    let empty = Packet { header: PacketHeader { cid: 0, pn: 0 }, frames: vec![] };
    let mut empty_buf = BytesMut::new();
    empty.encode(&mut empty_buf).expect("encode empty packet");
    assert_eq!(empty_buf.len(), PACKET_HEADER_LEN);
    assert_eq!(Packet::decode(&empty_buf).expect("decode empty packet"), empty);
    assert!(!empty.is_ack_eliciting());

    let fin_only = Packet {
        header: PacketHeader { cid: 1, pn: 1 },
        frames: vec![Frame::Stream { stream_id: 1, offset: 0, data: Bytes::new() }],
    };
    assert!(fin_only.is_ack_eliciting());

    let control_only = Packet {
        header: PacketHeader { cid: 1, pn: 2 },
        frames: vec![
            Frame::ack_from_pns(0, 0, &[]),
            Frame::ConnectionClose { error_code: 0, reason: Bytes::new() },
        ],
    };
    assert!(!control_only.is_ack_eliciting());
    let mut control_buf = BytesMut::new();
    control_only.encode(&mut control_buf).expect("encode control packet");
    assert_eq!(Packet::decode(&control_buf).expect("decode control packet"), control_only);

    assert_eq!(FRAME_TYPE_STREAM, 1);
    assert_eq!(FRAME_TYPE_ACK, 2);
    assert_eq!(FRAME_TYPE_CONNECTION_CLOSE, 3);
}

#[test]
fn boundary_protocol_rejects_truncation_and_oversized_frames() {
    let packet = Packet {
        header: PacketHeader { cid: 0x0102_0304_0506_0708, pn: 9 },
        frames: vec![Frame::Stream {
            stream_id: 3,
            offset: 4,
            data: Bytes::from_static(b"abcdef"),
        }],
    };
    let mut buf = BytesMut::new();
    packet.encode(&mut buf).expect("encode valid packet");
    let wire = buf.to_vec();

    for len in 0..PACKET_HEADER_LEN {
        assert_eq!(Packet::decode(&wire[..len]), Err(ProtocolError::TruncatedHeader));
    }
    assert_eq!(
        Packet::decode(&wire[..PACKET_HEADER_LEN]).expect("header only"),
        Packet { header: packet.header, frames: vec![] }
    );
    for len in PACKET_HEADER_LEN + 1..wire.len() {
        assert_eq!(Packet::decode(&wire[..len]), Err(ProtocolError::TruncatedFrame), "len={len}");
    }

    let mut unknown = vec![0u8; PACKET_HEADER_LEN];
    unknown.push(0x99);
    assert_eq!(Packet::decode(&unknown), Err(ProtocolError::UnknownFrameType(0x99)));

    let mut truncated_ack = vec![0u8; PACKET_HEADER_LEN];
    truncated_ack.push(FRAME_TYPE_ACK);
    truncated_ack.extend_from_slice(&[0u8; 3]);
    assert_eq!(Packet::decode(&truncated_ack), Err(ProtocolError::TruncatedFrame));

    let mut truncated_close = vec![0u8; PACKET_HEADER_LEN];
    truncated_close.push(FRAME_TYPE_CONNECTION_CLOSE);
    truncated_close.extend_from_slice(&[0u8; 3]);
    assert_eq!(Packet::decode(&truncated_close), Err(ProtocolError::TruncatedFrame));

    let mut huge_stream = BytesMut::new();
    huge_stream.extend_from_slice(&[0u8; PACKET_HEADER_LEN]);
    huge_stream.extend_from_slice(&[FRAME_TYPE_STREAM]);
    huge_stream.extend_from_slice(&1u64.to_be_bytes());
    huge_stream.extend_from_slice(&0u64.to_be_bytes());
    huge_stream.extend_from_slice(&u16::MAX.to_be_bytes());
    huge_stream.extend_from_slice(b"tiny");
    assert_eq!(Packet::decode(&huge_stream), Err(ProtocolError::TruncatedFrame));

    let oversized_stream = Packet {
        header: PacketHeader { cid: 1, pn: 1 },
        frames: vec![Frame::Stream {
            stream_id: 1,
            offset: 0,
            data: Bytes::from(vec![0u8; u16::MAX as usize + 1]),
        }],
    };
    let mut rollback = BytesMut::from(&b"prefix"[..]);
    assert_eq!(
        oversized_stream.encode(&mut rollback),
        Err(ProtocolError::PayloadTooLarge(u16::MAX as usize + 1))
    );
    assert_eq!(&rollback[..], b"prefix");

    let oversized_acks = Packet {
        header: PacketHeader { cid: 1, pn: 1 },
        frames: vec![Frame::Ack {
            largest_acked: 1000,
            ack_delay_us: 0,
            first_range: 0,
            ranges: vec![spate_udp::protocol::AckRange { gap: 0, len: 0 }; u8::MAX as usize + 1],
            bitmap: None,
            truncated: false,
        }],
    };
    assert_eq!(
        oversized_acks.encode(&mut BytesMut::new()),
        Err(ProtocolError::TooManyAckedPns(u8::MAX as usize + 1))
    );

    let oversized_close = Packet {
        header: PacketHeader { cid: 1, pn: 1 },
        frames: vec![Frame::ConnectionClose {
            error_code: 1,
            reason: Bytes::from(vec![b'x'; u16::MAX as usize + 1]),
        }],
    };
    assert_eq!(
        oversized_close.encode(&mut BytesMut::new()),
        Err(ProtocolError::PayloadTooLarge(u16::MAX as usize + 1))
    );

    for err in [
        ProtocolError::TruncatedHeader,
        ProtocolError::TruncatedFrame,
        ProtocolError::UnknownFrameType(0xfe),
        ProtocolError::PayloadTooLarge(70_000),
        ProtocolError::TooManyAckedPns(70_000),
    ] {
        assert!(!err.to_string().is_empty());
    }
}

#[test]
fn boundary_protocol_fuzz_decode_never_panics_and_roundtrips() {
    let mut rng = StdRng::seed_from_u64(0xF00D_BEEF);
    for _ in 0..2000 {
        let len = rng.gen_range(0..=96);
        let bytes: Vec<u8> = (0..len).map(|_| rng.r#gen()).collect();
        if let Ok(packet) = Packet::decode(&bytes) {
            let mut reencoded = BytesMut::new();
            packet.encode(&mut reencoded).expect("decoded packet must re-encode");
            assert_eq!(Packet::decode(&reencoded).expect("re-decoded packet"), packet);
            assert_eq!(&reencoded[..], &bytes[..]);
        }
    }

    let base = Packet {
        header: PacketHeader { cid: 7, pn: 1 },
        frames: vec![
            Frame::Stream { stream_id: 1, offset: 0, data: Bytes::from_static(b"fuzz") },
            Frame::ack_from_pns(1, 0, &[1]),
        ],
    };
    let mut encoded = BytesMut::new();
    base.encode(&mut encoded).expect("encode base packet");
    let original = encoded.to_vec();
    for _ in 0..500 {
        let mut mutated = original.clone();
        let index = rng.gen_range(0..mutated.len());
        mutated[index] ^= 1 << rng.gen_range(0..8);
        if let Ok(packet) = Packet::decode(&mutated) {
            let mut reencoded = BytesMut::new();
            packet.encode(&mut reencoded).expect("mutated packet must re-encode");
            assert_eq!(Packet::decode(&reencoded).expect("re-decoded mutated"), packet);
        }
    }
}

#[tokio::test]
async fn boundary_invalid_udp_datagrams_do_not_disturb_live_connection() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let client_addr = client.local_addr().expect("client local addr");
        let cid = 0xB001_u64;

        let conn = client.connect(addr, cid).await.expect("client connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(b"ok").await.expect("write ok");
        conn.flush().await.expect("flush ok");

        let srv_conn = server.accept().await.expect("server accept");
        let mut srv_stream = srv_conn.accept_stream().await.expect("server accept stream");
        let mut first = [0u8; 2];
        srv_stream.read_exact(&mut first).await.expect("server read ok");
        assert_eq!(&first, b"ok");

        let raw = UdpSocket::bind("127.0.0.1:0").await.expect("raw socket");
        let mut unknown_frame = cid.to_be_bytes().to_vec();
        unknown_frame.extend_from_slice(&2u64.to_be_bytes());
        unknown_frame.push(0x99);
        raw.send_to(&unknown_frame, addr).await.expect("send unknown frame");

        let mut truncated_frame = cid.to_be_bytes().to_vec();
        truncated_frame.extend_from_slice(&3u64.to_be_bytes());
        truncated_frame.push(FRAME_TYPE_STREAM);
        truncated_frame.extend_from_slice(&[0u8; 17]);
        raw.send_to(&truncated_frame, addr).await.expect("send truncated frame");

        let mut zero_len_frame = cid.to_be_bytes().to_vec();
        zero_len_frame.extend_from_slice(&4u64.to_be_bytes());
        zero_len_frame.extend_from_slice(&[FRAME_TYPE_STREAM, 0, 0, 0, 0, 0, 0, 0, 1]);
        zero_len_frame.extend_from_slice(&[0u8; 8]);
        zero_len_frame.extend_from_slice(&10u16.to_be_bytes());
        raw.send_to(&zero_len_frame, addr).await.expect("send declared-len frame");

        stream.write_all(b"-still-alive").await.expect("write after garbage");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush after garbage");

        let mut rest = Vec::new();
        srv_stream.read_to_end(&mut rest).await.expect("server read after garbage");
        assert_eq!(rest, b"-still-alive");
        assert_eq!(srv_conn.peer_addr(), client_addr, "invalid datagrams must not migrate peer");
        client.close().await;
    })
    .await
    .expect("invalid datagram robustness test timed out");
}

#[tokio::test]
async fn boundary_extreme_stream_ids_and_duplicate_stream_errors() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xB002).await.expect("client connect");

        let mut low = conn.open_stream(0).await.expect("open stream id 0");
        let mut high = conn.open_stream((1u64 << 62) - 4).await.expect("open stream id u64::MAX");
        assert_eq!(low.stream_id(), 0);
        assert_eq!(high.stream_id(), (1u64 << 62) - 4);
        let duplicate = conn.open_stream(0).await.expect_err("duplicate stream id must fail");
        assert_eq!(duplicate.kind(), ErrorKind::AlreadyExists);

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut streams = std::collections::HashMap::new();
            for _ in 0..2 {
                let stream = srv_conn.accept_stream().await.expect("server accept stream");
                streams.insert(stream.stream_id(), stream);
            }
            let mut low = streams.remove(&0).expect("stream id 0 arrived");
            let mut high = streams.remove(&((1u64 << 62) - 4)).expect("stream id u64::MAX arrived");
            let (mut low_data, mut high_data) = (Vec::new(), Vec::new());
            let (a, b) =
                tokio::join!(low.read_to_end(&mut low_data), high.read_to_end(&mut high_data));
            a.expect("read stream 0");
            b.expect("read stream u64::MAX");
            (server, low_data, high_data)
        });

        low.write_all(b"zero").await.expect("write stream 0");
        low.finish().await.expect("finish stream 0");
        high.write_all(b"max").await.expect("write stream u64::MAX");
        high.finish().await.expect("finish stream u64::MAX");
        conn.flush().await.expect("flush");

        let (_server, low_data, high_data) = server_task.await.expect("server task");
        assert_eq!(low_data, b"zero");
        assert_eq!(high_data, b"max");
        client.close().await;
    })
    .await
    .expect("extreme stream id test timed out");
}

#[tokio::test]
async fn boundary_stream_read_write_and_eof_edges() {
    timeout(common::IO_TIMEOUT, async {
        let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let conn = client.connect(addr, 0xB003).await.expect("client connect");

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await.expect("server read stream 1");
            stream.finish().await.expect("server finish stream 1 without payload");
            let mut empty_stream = srv_conn.accept_stream().await.expect("server accept stream 2");
            let mut empty_data = Vec::new();
            empty_stream.read_to_end(&mut empty_data).await.expect("server read stream 2");
            empty_stream.finish().await.expect("server finish stream 2");
            srv_conn.flush().await.expect("server flush stream 2");
            (server, data, empty_data)
        });

        let mut stream = conn.open_stream(0).await.expect("open stream 1");
        assert_eq!(stream.write(&[]).await.expect("empty write"), 0);
        let mut zero_buf = [];
        assert_eq!(stream.read(&mut zero_buf).await.expect("zero-length read"), 0);
        stream.write_all(b"edges").await.expect("write edges");
        stream.finish().await.expect("first finish");
        stream.finish().await.expect("second finish is idempotent");
        let write_err =
            stream.write(b"after-finish").await.expect_err("write after finish must fail");
        assert_eq!(write_err.kind(), ErrorKind::BrokenPipe);
        conn.flush().await.expect("flush stream 1");

        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).await.expect("client read EOF stream 1");
        assert!(reply.is_empty());
        let mut eof_buf = [0u8; 4];
        assert_eq!(stream.read(&mut eof_buf).await.expect("read after EOF"), 0);

        let mut empty_stream = conn.open_stream(4).await.expect("open stream 2");
        empty_stream.finish().await.expect("finish empty stream 2");
        conn.flush().await.expect("flush stream 2");
        let mut empty_reply = Vec::new();
        empty_stream.read_to_end(&mut empty_reply).await.expect("client read empty EOF");
        assert!(empty_reply.is_empty());

        let (_server, data, empty_data) = server_task.await.expect("server task");
        assert_eq!(data, b"edges");
        assert!(empty_data.is_empty());
        client.close().await;
    })
    .await
    .expect("stream read/write edge test timed out");
}

#[tokio::test]
async fn boundary_large_payload_and_backpressure_integrity() {
    timeout(Duration::from_secs(20), async {
        let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
        let (server, client, addr) = common::bind_pair(cfg.clone(), cfg).await;
        let payload = common::make_payload(0xB004_B004, 1024 * 1024);
        let payload_len = payload.len();
        let expected = common::sha256_digest(&payload);

        let server_task = tokio::spawn(async move {
            let srv_conn = server.accept().await.expect("server accept");
            let mut stream = srv_conn.accept_stream().await.expect("server accept stream");
            let mut data = Vec::with_capacity(payload_len);
            stream.read_to_end(&mut data).await.expect("server read");
            (server, data)
        });

        let conn = client.connect(addr, 0xB004).await.expect("client connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        stream.write_all(&payload).await.expect("write 1 MiB");
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush 1 MiB");

        let (_server, data) = server_task.await.expect("server task");
        assert_eq!(data.len(), payload_len);
        assert_eq!(common::sha256_digest(&data), expected);
        client.close().await;
    })
    .await
    .expect("large payload test timed out");
}

#[tokio::test]
async fn boundary_endpoint_close_is_idempotent_and_blocks_new_work() {
    let ep = Endpoint::bind("127.0.0.1:0").await.expect("bind endpoint");
    let addr = ep.local_addr().expect("local addr");
    ep.close().await;
    ep.close().await;
    assert!(ep.accept().await.is_none());
    assert_eq!(
        ep.connect(addr, 1).await.expect_err("connect after close").kind(),
        ErrorKind::BrokenPipe
    );
}

#[test]
fn boundary_stream_recv_buffer_overlapping_inserts_match_model() {
    const TOTAL: usize = 512;
    let expected: Vec<u8> = (0..TOTAL).map(|i| (i * 37 + 11) as u8).collect();
    let mut buf = StreamRecvBuffer::new();
    let mut delivered = Vec::new();
    let mut rng = StdRng::seed_from_u64(0xBEEF_CAFE);

    for _ in 0..2000 {
        let offset = rng.gen_range(0..TOTAL);
        let max_len = (TOTAL - offset).min(64);
        let len = rng.gen_range(1..=max_len);
        buf.insert(offset as u64, Bytes::copy_from_slice(&expected[offset..offset + len]));
        while let Some(chunk) = buf.pop_ready() {
            delivered.extend_from_slice(&chunk);
        }
        assert_eq!(delivered.len(), buf.next_offset() as usize);
        assert_eq!(&delivered[..], &expected[..delivered.len()]);
        assert!(delivered.len() <= TOTAL);
    }

    buf.insert(0, Bytes::copy_from_slice(&expected));
    while let Some(chunk) = buf.pop_ready() {
        delivered.extend_from_slice(&chunk);
    }
    assert_eq!(delivered, expected);
    assert_eq!(buf.next_offset() as usize, TOTAL);
    assert_eq!(buf.ooo_bytes(), 0);
    assert!(!buf.is_eof());
    buf.insert(TOTAL as u64, Bytes::new());
    assert!(buf.is_eof());
}

#[test]
fn boundary_stream_recv_buffer_clear_and_eof_edges() {
    let mut cleared = StreamRecvBuffer::new();
    assert_eq!(cleared.insert(1, Bytes::from_static(b"x")), 0);
    assert_eq!(cleared.ooo_bytes(), 1);
    assert_eq!(cleared.insert(0, Bytes::from_static(b"ab")), 2);
    assert_eq!(cleared.next_offset(), 2);
    assert_eq!(cleared.ooo_bytes(), 0);
    assert_eq!(cleared.pop_ready().expect("in-order chunk").as_ref(), b"ab");
    assert!(cleared.pop_ready().is_none());

    let mut fin_first = StreamRecvBuffer::new();
    assert_eq!(fin_first.insert(3, Bytes::new()), 0);
    assert!(!fin_first.is_eof());
    assert_eq!(fin_first.insert(0, Bytes::from_static(b"abc")), 3);
    assert!(!fin_first.is_eof());
    assert_eq!(fin_first.pop_ready().expect("chunk").as_ref(), b"abc");
    assert!(fin_first.is_eof());
    assert_eq!(fin_first.insert(1, Bytes::new()), 0);
    assert!(fin_first.is_eof());
    assert_eq!(fin_first.insert(0, Bytes::from_static(b"old")), 0);
    assert_eq!(fin_first.next_offset(), 3);

    let mut exact = StreamRecvBuffer::new();
    assert_eq!(exact.insert(4, Bytes::from_static(b"tail")), 0);
    assert_eq!(exact.ooo_bytes(), 4);
    assert_eq!(exact.insert(8, Bytes::from_static(b"x")), 0);
    assert_eq!(exact.ooo_bytes(), 5);
    assert_eq!(exact.insert(0, Bytes::from_static(b"head")), 9);
    assert_eq!(exact.next_offset(), 9);
    assert_eq!(exact.ooo_bytes(), 0);
    assert_eq!(exact.pop_ready().expect("head chunk").as_ref(), b"head");
    assert_eq!(exact.pop_ready().expect("tail chunk").as_ref(), b"tail");
    assert_eq!(exact.pop_ready().expect("tail extra").as_ref(), b"x");
}
