use super::send::StreamSendOutcome;
use super::*;
use crate::endpoint::{InboundDatagram, new_batch_pool};
use crate::protocol::{Frame, MAX_DATAGRAM_SIZE, Packet, PacketHeader};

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

    fn next_stream_frame(
        &mut self,
        stream_id: u64,
        probe_target: Option<usize>,
    ) -> StreamSendOutcome {
        self.next_stream_frame_capped(stream_id, probe_target, usize::MAX)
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
    let ingress = ConnectionIngress {
        listen_sockets: [Some(socket.clone()), None],
        cur_socket_idx: 0,
        socket,
        pkt_rx,
        recv_error: Arc::default(),
        batch_pool: new_batch_pool(),
    };
    let (actor, peer_addr_rx, cmd_tx, accept_rx, _) =
        ConnectionActor::build((7, peer_addr), ingress, config, (true, false), budget_pool);
    ActorHarness { actor, peer, pkt_tx, cmd_tx, accept_rx, peer_addr_rx }
}

fn expect_stream_frame(outcome: StreamSendOutcome) -> (Frame, Option<usize>, bool) {
    match outcome {
        StreamSendOutcome::Frame(frame, armed, is_fin) => (frame, armed, is_fin),
        StreamSendOutcome::Blocked | StreamSendOutcome::Empty => {
            panic!("expected stream frame")
        },
    }
}

fn encode_pkt(pkt: &Packet) -> Bytes {
    let mut buf = BytesMut::new();
    pkt.encode(&mut buf).unwrap();
    buf.freeze()
}

async fn recv_packet(sock: &UdpSocket) -> Packet {
    let mut buf = [0u8; MAX_DATAGRAM_SIZE];
    let (n, _) = tokio::time::timeout(Duration::from_secs(1), sock.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    Packet::decode(&buf[..n]).unwrap()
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
        datagram,
    };
    let mut peer_close = None;
    let (ooo, saw_ack, valid) =
        actor.handle_incoming_datagram(inbound, eof_streams, &mut peer_close, now);
    if saw_ack && peer_close.is_none() {
        actor.finish_batch_acks(now).await;
    }
    (ooo, peer_close.is_some(), valid)
}
