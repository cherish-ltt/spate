use super::send::StreamSendOutcome;
use super::wire::encode_frame_quic;
use super::*;
use crate::endpoint::{InboundDatagram, new_batch_pool};
use crate::protocol::{Frame, MAX_DATAGRAM_SIZE, Packet, PacketHeader};
use crate::quic::crypto_space::QuicCryptoEngine;
use crate::quic::frame as qframe;
use crate::quic::packet::{self as qpkt, ConnectionId, LOCAL_CID_LEN};
use crate::quic::tls::{default_client_tls_config, default_server_tls_config};

mod flow;
mod lifecycle;
mod send;
mod split;

impl ConnectionActor {
    fn enqueue_write_cmd(&mut self, cmd: StreamWriteCmd) {
        if self.enqueue_write_cmd_inner(cmd) {
            self.update_stream_limits();
            self.sync_flow_metrics();
        }
    }

    fn next_stream_frame(&mut self, stream_id: u64) -> StreamSendOutcome {
        self.next_stream_frame_capped(stream_id, usize::MAX)
    }

    async fn emit_packet(&mut self, frames: Vec<Frame>, now: Instant) -> u64 {
        let pn = self.reliability.alloc_pn();
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        self.send_raw_packet_with_activity(&pkt, now, true).await;
        self.reliability.on_packet_sent(pn, now, pkt.frames);
        pn
    }
}

struct ActorHarness {
    actor: ConnectionActor,
    peer: UdpSocket,
    pkt_tx: mpsc::Sender<PktBatch>,
    cmd_tx: mpsc::Sender<ConnCmd>,
    accept_rx: mpsc::UnboundedReceiver<Stream>,
    peer_addr_rx: watch::Receiver<SocketAddr>,
}

async fn make_actor(config: EndpointConfig) -> ActorHarness {
    let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = peer.local_addr().unwrap();
    let (pkt_tx, pkt_rx) = mpsc::channel(16);
    let budget_pool = BudgetPool::new(&config);
    let (hs_tx, _hs_rx) = oneshot::channel();
    let cid = ConnectionId::from_u64(7);
    let ingress = ConnectionIngress {
        listen_sockets: [Some(socket.clone()), None],
        cur_socket_idx: 0,
        socket,
        pkt_rx,
        recv_error: Arc::default(),
        recv_error_notify: Arc::new(tokio::sync::Notify::new()),
        batch_pool: new_batch_pool(),
        quic_role: QuicRoleInit::Server {
            client_scid: cid,
            original_dcid: cid,
            tls_config: default_server_tls_config(),
            handshake_tx: hs_tx,
        },
    };
    let (mut actor, peer_addr_rx, cmd_tx, accept_rx, _accept_uni_rx, _alpn, _) =
        ConnectionActor::build((7, peer_addr), ingress, config, (true, false), budget_pool)
            .unwrap();
    actor.quic.install_test_1rtt_keys(cid);
    // Test harness exercises flow-control advertisement from a clean 0 baseline (matching
    // pre-handshake unit-test assumptions where first stream triggers MaxData/MaxStreamData).
    actor.sent_max_data = 0;
    actor.pending_max_data = true;
    ActorHarness { actor, peer, pkt_tx, cmd_tx, accept_rx, peer_addr_rx }
}

fn expect_stream_frame(outcome: StreamSendOutcome) -> (Frame, bool) {
    match outcome {
        StreamSendOutcome::Frame(frame, is_fin) => (frame, is_fin),
        StreamSendOutcome::Blocked | StreamSendOutcome::Empty => {
            panic!("expected stream frame")
        },
    }
}

fn encode_pkt_for(pkt: &Packet, actor_is_server: bool) -> Bytes {
    let cid = ConnectionId::from_u64(pkt.header.cid);
    let keys = QuicCryptoEngine::test_peer_keys(cid, actor_is_server);
    let mut pt = Vec::new();
    for f in &pkt.frames {
        encode_frame_quic(f, true, &mut pt);
    }
    let mut out = Vec::new();
    qpkt::encrypt_short_packet(
        &mut out,
        cid,
        pkt.header.pn,
        None,
        false,
        &pt,
        keys.local.packet.as_ref(),
        keys.local.header.as_ref(),
    );
    Bytes::from(out)
}

fn encode_pkt(pkt: &Packet) -> Bytes {
    encode_pkt_for(pkt, true)
}

async fn recv_packet_for(sock: &UdpSocket, actor_is_server: bool) -> Packet {
    let mut buf = [0u8; MAX_DATAGRAM_SIZE];
    let (n, _) = tokio::time::timeout(Duration::from_secs(1), sock.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let hdr = qpkt::parse_packet_header(&buf[..n], LOCAL_CID_LEN).expect("valid QUIC short header");
    let cid = hdr.dcid;
    let keys = QuicCryptoEngine::test_peer_keys(cid, actor_is_server);
    let (pn, _kp, pt_range) =
        qpkt::decrypt_packet_in_place(&mut buf[..n], hdr.pn_offset, None, &keys.remote)
            .expect("decrypt 1-RTT packet");
    let frozen = Bytes::copy_from_slice(&buf[..n]);
    let mut cursor = &frozen[pt_range];
    let mut frames = Vec::new();
    while let Ok(Some(f)) = qframe::decode_next_frame(&frozen, &mut cursor) {
        match f {
            qframe::DecodedFrame::Stream {
                stream_id,
                offset,
                fin,
                data_offset_in_buf,
                data_len,
            } => {
                let data = qframe::slice_stream_bytes(&frozen, data_offset_in_buf, data_len);
                if data_len > 0 {
                    frames.push(Frame::Stream { stream_id, offset, data });
                }
                if fin {
                    frames.push(Frame::Stream {
                        stream_id,
                        offset: offset + data_len as u64,
                        data: Bytes::new(),
                    });
                }
            },
            qframe::DecodedFrame::Ack { largest_acked, ack_delay_encoded, first_range, ranges } => {
                frames.push(Frame::Ack {
                    largest_acked,
                    ack_delay_us: ack_delay_encoded << 3,
                    first_range,
                    ranges,
                    bitmap: None,
                    truncated: false,
                });
            },
            qframe::DecodedFrame::MaxData(max_offset) => frames.push(Frame::MaxData { max_offset }),
            qframe::DecodedFrame::MaxStreamData { stream_id, max_data } => {
                frames.push(Frame::MaxStreamData { stream_id, max_offset: max_data });
            },
            qframe::DecodedFrame::StopSending { stream_id, .. } => {
                frames.push(Frame::StopSending { stream_id });
            },
            qframe::DecodedFrame::ConnectionClose { error_code, reason, .. } => {
                frames.push(Frame::ConnectionClose {
                    error_code: error_code as u16,
                    reason: Bytes::copy_from_slice(reason),
                });
            },
            qframe::DecodedFrame::Ping => {
                frames.push(Frame::WindowProbe { stream_id: 0 });
            },
            qframe::DecodedFrame::DataBlocked(_) => {
                frames.push(Frame::WindowProbe { stream_id: 0 });
            },
            qframe::DecodedFrame::StreamDataBlocked { stream_id, .. } => {
                frames.push(Frame::WindowProbe { stream_id });
            },
            _ => {},
        }
    }
    Packet { header: PacketHeader { cid: cid.as_u64().unwrap_or(0), pn }, frames }
}

async fn recv_packet(sock: &UdpSocket) -> Packet {
    recv_packet_for(sock, true).await
}

async fn feed_datagram(
    actor: &mut ConnectionActor,
    src_addr: SocketAddr,
    datagram: Bytes,
    eof_streams: &mut Vec<u64>,
    now: Instant,
) -> (bool, bool, usize) {
    let inbound = InboundDatagram {
        src_addr,
        socket_idx: actor.cur_socket_idx,
        connected: actor.is_connected,
        datagram: BytesMut::from(datagram.as_ref()),
    };
    let mut peer_close = None;
    let (dup, saw_ack, _pn_ooo, valid, _tls_err) =
        actor.handle_incoming_datagram(inbound, eof_streams, &mut peer_close, now);
    if saw_ack && peer_close.is_none() {
        actor.finish_batch_acks(now).await;
    }
    (dup, peer_close.is_some(), valid)
}
