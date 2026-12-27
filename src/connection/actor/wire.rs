use std::io::{self, IoSlice};
use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use socket2::SockRef;
use tokio::io::Interest;

use super::ConnectionActor;
use crate::connection::handle::validate_close_reason;
use crate::connection::pmtu::PmtuState;
use crate::protocol::{
    FRAME_TYPE_PMTU_PROBE, FRAME_TYPE_STREAM, Frame, MAX_DATAGRAM_SIZE, PACKET_HEADER_LEN, Packet,
    PacketHeader,
};
use crate::udp_batch::{BatchSendItem, UDP_TX_BATCH_MAX, try_send_batch};

/// Maximum single ACK frame wire size (header + up to 64 varint ranges + 128-bit bitmap).
pub(super) const MAX_ACK_WIRE_LEN: usize = 1200;

#[cfg(unix)]
#[inline]
fn is_emsgsize(err: &io::Error) -> bool {
    err.raw_os_error() == Some(libc::EMSGSIZE)
}

#[cfg(not(unix))]
#[inline]
fn is_emsgsize(_err: &io::Error) -> bool {
    false
}

#[inline]
pub(super) fn stream_wire_header(
    pkt: PacketHeader,
    stream_id: u64,
    offset: u64,
    len: u16,
) -> [u8; 35] {
    let mut hdr = [0u8; 35];
    hdr[0..8].copy_from_slice(&pkt.cid.to_be_bytes());
    hdr[8..16].copy_from_slice(&pkt.pn.to_be_bytes());
    hdr[16] = FRAME_TYPE_STREAM;
    hdr[17..25].copy_from_slice(&stream_id.to_be_bytes());
    hdr[25..33].copy_from_slice(&offset.to_be_bytes());
    hdr[33..35].copy_from_slice(&len.to_be_bytes());
    hdr
}

impl ConnectionActor {
    #[inline]
    fn record_transport_send_error(&mut self, err: &io::Error) {
        // On Linux, sending on a connected UDP socket consumes the kernel's queued ICMP
        // `ECONNREFUSED` (`SO_ERROR`), which would otherwise prevent `run_demux`'s `recv`
        // from observing the fatal error. Propagate it only after the peer has previously
        // communicated (`pkts_recv > 0`) or during active transport recovery, so initial
        // pre-handshake writes (e.g., to an unreachable port before any peer response)
        // preserve existing non-fatal behavior until `run_demux` or caller timeout handles it.
        if self.is_connected
            && matches!(err.kind(), io::ErrorKind::ConnectionRefused)
            && self.metrics.pkts_recv.load(Ordering::Relaxed) > 0
        {
            let kind = err.kind();
            self.fatal_transport_error = Some(kind);
            if !self.own_socket {
                let _ = self.recv_error.set(kind);
                self.recv_error_notify.notify_one();
            }
        }
    }

    pub(super) async fn emit_control_batch(&mut self, frames: Vec<Frame>, now: Instant) {
        let pn = self.reliability.alloc_pn();
        if self.filter_allows_pkt(pn, &frames, &[]) {
            let mut wire = [0u8; MAX_DATAGRAM_SIZE];
            wire[..8].copy_from_slice(&self.cid.to_be_bytes());
            wire[8..16].copy_from_slice(&pn.to_be_bytes());
            let mut pos = 16usize;
            for ctrl in &frames {
                pos += ctrl.put_control_wire(&mut wire[pos..]);
            }
            self.send_slice_raw(&wire[..pos], now, true).await;
        }
        self.reliability.on_packet_sent(pn, now, frames);
    }

    pub(super) async fn send_batch_wire(&mut self, items: &[BatchSendItem<'_>]) -> (u64, u64) {
        let mut idx = 0usize;
        let total = items.len();
        let (mut pkts_sent, mut bytes_sent) = (0u64, 0u64);
        while idx < total {
            let n_rem = (total - idx).min(UDP_TX_BATCH_MAX);
            match try_send_batch(
                &self.socket,
                &self.peer_sockaddr,
                self.is_connected,
                &items[idx..idx + n_rem],
            ) {
                Ok(n) if n > 0 => {
                    for item in &items[idx..idx + n] {
                        pkts_sent += 1;
                        bytes_sent += (35 + item.payload.len()) as u64;
                    }
                    idx += n;
                },
                Ok(_) => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if self.socket.writable().await.is_err() {
                        break;
                    }
                },
                Err(e) => {
                    self.record_transport_send_error(&e);
                    break;
                },
            }
        }
        (pkts_sent, bytes_sent)
    }

    pub(super) async fn emit_single_frame(&mut self, frame: Frame, now: Instant, count_retx: bool) {
        if count_retx {
            self.metrics.retx.fetch_add(1, Ordering::Relaxed);
        }
        let mut frames = self.reliability.frame_vec();
        frames.push(frame);
        let pn = self.reliability.alloc_pn();
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        self.send_raw_packet_with_activity(&pkt, now, false).await;
        self.reliability.on_packet_sent(pn, now, pkt.frames);
    }

    #[cold]
    #[inline(never)]
    pub(super) async fn send_close_packet(
        &mut self,
        error_code: u16,
        reason: Bytes,
        now: Instant,
    ) -> io::Result<()> {
        validate_close_reason(&reason)?;
        let pn = self.reliability.alloc_pn();
        let pkt = Packet {
            header: PacketHeader { cid: self.cid, pn },
            frames: vec![Frame::ConnectionClose { error_code, reason }],
        };
        if self.config.outbound_filter.as_ref().is_some_and(|f| !f(&pkt, self.peer_addr)) {
            return Ok(());
        }
        self.send_buf.clear();
        pkt.encode(&mut self.send_buf).expect("validated close packet encodes");
        drop(pkt);
        if self.is_connected {
            self.socket.send(&self.send_buf).await?;
        } else {
            self.socket.send_to(&self.send_buf, self.peer_addr).await?;
        }
        self.record_wire_sent(self.send_buf.len(), now, true);
        Ok(())
    }

    pub(super) async fn flush_pending_acks(&mut self, now: Instant) {
        let max_payload = (self.pmtu.chunk_size + 19).min(MAX_DATAGRAM_SIZE - PACKET_HEADER_LEN);
        let max_ack = max_payload.min(MAX_ACK_WIRE_LEN);
        let mut wire = [0u8; MAX_DATAGRAM_SIZE];
        let Some(ack_len) = self.reliability.encode_ack_wire(now, max_ack, &mut wire[16..]) else {
            return;
        };
        let mut pos = 16 + ack_len;
        let max_total = PACKET_HEADER_LEN + max_payload;
        let mut reliable_ctrl = self.reliability.frame_vec();
        while max_total.saturating_sub(pos) >= 17
            && let Some(ctrl) = self.pop_pending_control_frame()
        {
            pos += ctrl.put_control_wire(&mut wire[pos..]);
            if ctrl.is_ack_eliciting() {
                reliable_ctrl.push(ctrl);
            }
        }
        let pn = self.reliability.alloc_pn();
        wire[..8].copy_from_slice(&self.cid.to_be_bytes());
        wire[8..16].copy_from_slice(&pn.to_be_bytes());
        let has_reliable = !reliable_ctrl.is_empty();
        if self.filter_allows_pkt(pn, &[], &wire[16..pos]) {
            self.send_slice_raw(&wire[..pos], now, has_reliable).await;
        }
        if has_reliable {
            self.reliability.on_packet_sent(pn, now, reliable_ctrl);
            self.sync_inflight_bytes();
        } else {
            self.reliability.recycle_frame_vec(reliable_ctrl);
        }
    }

    /// Emits an isolated non-business `Frame::PmtuProbe` packet if PMTU probing is eligible.
    /// Never enters `inflight_packets`, never triggers retransmission, and immediately stops
    /// probing if the OS rejects the datagram with `EMSGSIZE` (DF bit set).
    pub(super) async fn maybe_send_pmtu_probe(&mut self, now: Instant) {
        let Some(target) =
            self.pmtu.next_target(self.reliability.loss_ewma, self.reliability.is_congested())
        else {
            return;
        };
        if self.reliability.cwnd_bytes() < target {
            return;
        }
        let padding = PmtuState::probe_padding_for(target);
        let total = PACKET_HEADER_LEN + 3 + padding as usize;
        let pn = self.reliability.alloc_pn();
        let frame = Frame::PmtuProbe { padding };
        if !self.filter_allows_pkt(pn, std::slice::from_ref(&frame), &[]) {
            self.pmtu.record_probe_sent(pn, target, now);
            return;
        }
        let mut wire = [0u8; MAX_DATAGRAM_SIZE];
        wire[..8].copy_from_slice(&self.cid.to_be_bytes());
        wire[8..16].copy_from_slice(&pn.to_be_bytes());
        wire[16] = FRAME_TYPE_PMTU_PROBE;
        wire[17..19].copy_from_slice(&padding.to_be_bytes());
        let res = if self.is_connected {
            self.socket.try_send(&wire[..total])
        } else {
            self.socket.try_send_to(&wire[..total], self.peer_addr)
        };
        match res {
            Ok(_) => {
                self.record_wire_sent(total, now, false);
                self.pmtu.record_probe_sent(pn, target, now);
            },
            Err(ref e) if is_emsgsize(e) => {
                self.pmtu.on_emsgsize(target);
            },
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let res2 = if self.is_connected {
                    self.socket.send(&wire[..total]).await
                } else {
                    self.socket.send_to(&wire[..total], self.peer_addr).await
                };
                match res2 {
                    Ok(_) => {
                        self.record_wire_sent(total, now, false);
                        self.pmtu.record_probe_sent(pn, target, now);
                    },
                    Err(ref e2) if is_emsgsize(e2) => self.pmtu.on_emsgsize(target),
                    Err(e2) => self.record_transport_send_error(&e2),
                }
            },
            Err(e) => self.record_transport_send_error(&e),
        }
    }

    pub(super) async fn send_raw_packet_with_activity(
        &mut self,
        pkt: &Packet,
        now: Instant,
        refresh_activity: bool,
    ) {
        if self.config.outbound_filter.as_ref().is_some_and(|f| !f(pkt, self.peer_addr)) {
            return;
        }
        if let [Frame::Stream { stream_id, offset, data }] = pkt.frames.as_slice()
            && data.len() <= u16::MAX as usize
        {
            let hdr = stream_wire_header(pkt.header, *stream_id, *offset, data.len() as u16);
            let iov = [IoSlice::new(&hdr), IoSlice::new(data)];
            self.send_iov_wire(&iov, (35 + data.len(), refresh_activity), now).await;
            return;
        }
        let mut buf = std::mem::take(&mut self.send_buf);
        buf.clear();
        if pkt.encode(&mut buf).is_ok() {
            self.send_slice_raw(&buf, now, refresh_activity).await;
        }
        self.send_buf = buf;
    }

    fn record_wire_sent(&mut self, wire_len: usize, now: Instant, refresh_activity: bool) {
        if refresh_activity {
            self.last_activity = now;
        }
        let pacing = self.pacing_params();
        self.pacer.on_sent(now, wire_len, pacing);
        self.metrics.pkts_sent.fetch_add(1, Ordering::Relaxed);
        self.metrics.bytes_sent.fetch_add(wire_len as u64, Ordering::Relaxed);
    }

    pub(super) fn filter_allows_pkt(&mut self, pn: u64, head: &[Frame], trailer: &[u8]) -> bool {
        if self.config.outbound_filter.is_none() {
            return true;
        }
        let mut frames = self.reliability.frame_vec();
        frames.extend_from_slice(head);
        if !trailer.is_empty() {
            let mut tmp = BytesMut::with_capacity(16 + trailer.len());
            tmp.extend_from_slice(&[0u8; 16]);
            tmp.extend_from_slice(trailer);
            if let Ok(t) = Packet::decode_bytes(tmp.freeze()) {
                frames.extend(t.frames);
            }
        }
        let pkt = Packet { header: PacketHeader { cid: self.cid, pn }, frames };
        let ok = self.config.outbound_filter.as_ref().is_none_or(|f| f(&pkt, self.peer_addr));
        self.reliability.recycle_frame_vec(pkt.frames);
        ok
    }

    pub(super) async fn send_iov_wire(
        &mut self,
        iov: &[IoSlice<'_>],
        (wire_len, refresh_activity): (usize, bool),
        now: Instant,
    ) {
        let (is_conn, peer_sa, socket) = (self.is_connected, &self.peer_sockaddr, &self.socket);
        let send_op = || {
            let sr = SockRef::from(socket);
            if is_conn { sr.send_vectored(iov) } else { sr.send_to_vectored(iov, peer_sa) }
        };
        let send_res = match socket.try_io(Interest::WRITABLE, send_op) {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                socket.async_io(Interest::WRITABLE, send_op).await.map(|_| ())
            },
            Err(e) => Err(e),
        };
        match send_res {
            Ok(()) => self.record_wire_sent(wire_len, now, refresh_activity),
            Err(e) => self.record_transport_send_error(&e),
        }
    }

    pub(super) async fn send_slice_raw(
        &mut self,
        wire: &[u8],
        now: Instant,
        refresh_activity: bool,
    ) {
        let res = if self.is_connected {
            self.socket.try_send(wire)
        } else {
            self.socket.try_send_to(wire, self.peer_addr)
        };
        let send_res = match res {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if self.is_connected {
                    self.socket.send(wire).await.map(|_| ())
                } else {
                    self.socket.send_to(wire, self.peer_addr).await.map(|_| ())
                }
            },
            Err(e) => Err(e),
        };
        match send_res {
            Ok(()) => self.record_wire_sent(wire.len(), now, refresh_activity),
            Err(e) => self.record_transport_send_error(&e),
        }
    }
}
