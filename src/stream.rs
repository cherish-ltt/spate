use std::collections::{BTreeMap, VecDeque, btree_map::Entry};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::mpsc::{self, OwnedPermit, error::TrySendError};

/// Outgoing commands sent from a [`Stream`] handle to its owning Connection actor.
#[derive(Debug)]
pub(crate) enum StreamWriteCmd {
    Data { stream_id: u64, data: Bytes },
    Finish { stream_id: u64 },
}

const DEFAULT_MAX_OOO_BYTES: usize = 4 * 1024 * 1024;
const STREAM_WRITE_BLOCK: usize = 64 * 1024;

fn broken_pipe(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, msg)
}

/// Per-stream reassembly buffer handling out-of-order and overlapping byte ranges.
#[derive(Debug)]
pub struct StreamRecvBuffer {
    next_offset: u64,
    ooo_buffer: BTreeMap<u64, Bytes>,
    ooo_bytes: usize,
    max_ooo_bytes: usize,
    ready: VecDeque<Bytes>,
    fin_offset: Option<u64>,
}

impl Default for StreamRecvBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamRecvBuffer {
    /// Creates an empty receive buffer starting at offset 0 with the default OOO byte quota.
    pub fn new() -> Self {
        Self::with_max_ooo_bytes(DEFAULT_MAX_OOO_BYTES)
    }

    /// Creates an empty receive buffer enforcing a per-stream out-of-order byte cap.
    pub fn with_max_ooo_bytes(max_ooo_bytes: usize) -> Self {
        Self {
            next_offset: 0,
            ooo_buffer: BTreeMap::new(),
            ooo_bytes: 0,
            max_ooo_bytes,
            ready: VecDeque::new(),
            fin_offset: None,
        }
    }

    /// Returns the number of bytes currently buffered out of order.
    pub fn ooo_bytes(&self) -> usize {
        self.ooo_bytes
    }

    /// Returns the next contiguous byte offset expected by the application.
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Returns `true` when all bytes up to the FIN offset have been delivered and queued data is empty.
    pub fn is_eof(&self) -> bool {
        self.ready.is_empty() && self.fin_offset.is_some_and(|fin| self.next_offset >= fin)
    }

    /// Pops the next contiguous chunk ready for delivery to the application.
    pub fn pop_ready(&mut self) -> Option<Bytes> {
        self.ready.pop_front()
    }

    pub(crate) fn try_deliver_in_order(&mut self, offset: u64, len: usize) -> bool {
        if self.ooo_buffer.is_empty()
            && self.ready.is_empty()
            && offset == self.next_offset
            && len > 0
        {
            self.next_offset += len as u64;
            true
        } else {
            false
        }
    }

    /// Inserts a received `(offset, data)` frame into the reassembly buffer.
    ///
    /// An empty `data` slice indicates FIN at `offset`.
    /// Returns the number of newly contiguous bytes appended to the ready queue.
    pub fn insert(&mut self, offset: u64, data: Bytes) -> usize {
        self.insert_tracked(offset, data).0
    }

    /// Inserts a frame and reports whether out-of-order bytes were rejected due to the memory quota.
    pub(crate) fn insert_tracked(&mut self, offset: u64, data: Bytes) -> (usize, bool) {
        if data.is_empty() {
            self.fin_offset = Some(match self.fin_offset {
                Some(prev) => prev.min(offset),
                None => offset,
            });
            return (0, false);
        }

        let end = offset.saturating_add(data.len() as u64);
        if end <= self.next_offset {
            // Fully duplicate old bytes.
            return (0, false);
        }

        // Trim any already-delivered prefix when partially overlapping `next_offset`.
        let (adj_offset, adj_data) = if offset < self.next_offset {
            let trim = (self.next_offset - offset) as usize;
            (self.next_offset, data.slice(trim..))
        } else {
            (offset, data)
        };

        if adj_offset == self.next_offset {
            let mut delivered = adj_data.len();
            self.next_offset += delivered as u64;
            self.ready.push_back(adj_data);
            delivered += self.drain_contiguous();
            return (delivered, false);
        }

        // Out-of-order chunk: store in BTreeMap within memory quota, keeping the longer slice on collision.
        let entry = self.ooo_buffer.entry(adj_offset);
        let old_len = match &entry {
            Entry::Occupied(e) => e.get().len(),
            Entry::Vacant(_) => 0,
        };
        if old_len >= adj_data.len() {
            return (0, false);
        }
        let delta = adj_data.len() - old_len;
        if self.ooo_bytes.saturating_add(delta) > self.max_ooo_bytes {
            return (0, true);
        }
        self.ooo_bytes += delta;
        match entry {
            Entry::Occupied(mut e) => {
                e.insert(adj_data);
            },
            Entry::Vacant(e) => {
                e.insert(adj_data);
            },
        }
        (0, false)
    }

    fn drain_contiguous(&mut self) -> usize {
        let mut delivered = 0;
        while let Some((&chunk_off, _)) = self.ooo_buffer.first_key_value() {
            if chunk_off > self.next_offset {
                break;
            }
            let chunk = self.ooo_buffer.remove(&chunk_off).expect("first_key_value entry exists");
            self.ooo_bytes -= chunk.len();
            let chunk_end = chunk_off.saturating_add(chunk.len() as u64);
            if chunk_end <= self.next_offset {
                continue;
            }
            let trim = (self.next_offset - chunk_off) as usize;
            let bytes = chunk.slice(trim..);
            let len = bytes.len();
            self.next_offset += len as u64;
            self.ready.push_back(bytes);
            delivered += len;
        }
        delivered
    }
}

type ReserveFuture = Pin<
    Box<
        dyn Future<Output = Result<OwnedPermit<StreamWriteCmd>, mpsc::error::SendError<()>>> + Send,
    >,
>;

/// Bidirectional multiplexed QUIC-like stream implementing [`AsyncRead`] and [`AsyncWrite`].
pub struct Stream {
    stream_id: u64,
    rx: mpsc::UnboundedReceiver<Bytes>,
    read_buf: Bytes,
    write_tx: mpsc::Sender<StreamWriteCmd>,
    reserve_fut: Option<ReserveFuture>,
    write_slab: BytesMut,
    write_block_size: usize,
    shutdown_sent: bool,
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stream")
            .field("stream_id", &self.stream_id)
            .field("read_buf_len", &self.read_buf.len())
            .field("write_block_size", &self.write_block_size)
            .field("shutdown_sent", &self.shutdown_sent)
            .finish()
    }
}

impl Stream {
    pub(crate) fn new(
        stream_id: u64,
        rx: mpsc::UnboundedReceiver<Bytes>,
        write_tx: mpsc::Sender<StreamWriteCmd>,
    ) -> Self {
        Self::with_write_block_size(stream_id, rx, write_tx, STREAM_WRITE_BLOCK)
    }

    pub(crate) fn with_write_block_size(
        stream_id: u64,
        rx: mpsc::UnboundedReceiver<Bytes>,
        write_tx: mpsc::Sender<StreamWriteCmd>,
        write_block_size: usize,
    ) -> Self {
        Self {
            stream_id,
            rx,
            read_buf: Bytes::new(),
            write_tx,
            reserve_fut: None,
            write_slab: BytesMut::new(),
            write_block_size: write_block_size.max(1),
            shutdown_sent: false,
        }
    }

    fn alloc_write_chunk(write_slab: &mut BytesMut, src: &[u8]) -> Bytes {
        if write_slab.capacity() < src.len() {
            let cap = (src.len().saturating_mul(4)).max(STREAM_WRITE_BLOCK * 4);
            *write_slab = BytesMut::with_capacity(cap);
        }
        write_slab.extend_from_slice(src);
        write_slab.split().freeze()
    }

    /// Returns this stream's unique identifier within the connection.
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    /// Gracefully finishes the write half of this stream (sends a FIN).
    pub async fn finish(&mut self) -> io::Result<()> {
        self.shutdown().await
    }

    fn poll_reserve_permit(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<OwnedPermit<StreamWriteCmd>>> {
        loop {
            if let Some(fut) = self.reserve_fut.as_mut() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(permit)) => {
                        self.reserve_fut = None;
                        return Poll::Ready(Ok(permit));
                    },
                    Poll::Ready(Err(_)) => {
                        self.reserve_fut = None;
                        return Poll::Ready(Err(broken_pipe("connection closed")));
                    },
                    Poll::Pending => return Poll::Pending,
                }
            }
            match self.write_tx.clone().try_reserve_owned() {
                Ok(permit) => return Poll::Ready(Ok(permit)),
                Err(TrySendError::Full(tx)) => {
                    self.reserve_fut = Some(Box::pin(tx.reserve_owned()))
                },
                Err(TrySendError::Closed(_)) => {
                    return Poll::Ready(Err(broken_pipe("connection closed")));
                },
            }
        }
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut copied = 0usize;
        while buf.remaining() > 0 {
            if self.read_buf.is_empty() {
                let next = if copied == 0 {
                    match self.rx.poll_recv(cx) {
                        Poll::Ready(Some(chunk)) => chunk,
                        Poll::Ready(None) => return Poll::Ready(Ok(())),
                        Poll::Pending => return Poll::Pending,
                    }
                } else {
                    match self.rx.try_recv() {
                        Ok(chunk) => chunk,
                        Err(_) => break,
                    }
                };
                if next.is_empty() {
                    continue;
                }
                self.read_buf = next;
            }
            let n = buf.remaining().min(self.read_buf.len());
            buf.put_slice(&self.read_buf[..n]);
            self.read_buf.advance(n);
            copied += n;
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.shutdown_sent {
            return Poll::Ready(Err(broken_pipe("stream already finished")));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let chunk_len = buf.len().min(this.write_block_size);
        let stream_id = this.stream_id;
        if this.reserve_fut.is_none() {
            match this.write_tx.try_reserve() {
                Ok(permit) => {
                    let data = Self::alloc_write_chunk(&mut this.write_slab, &buf[..chunk_len]);
                    permit.send(StreamWriteCmd::Data { stream_id, data });
                    return Poll::Ready(Ok(chunk_len));
                },
                Err(TrySendError::Closed(())) => {
                    return Poll::Ready(Err(broken_pipe("connection closed")));
                },
                Err(TrySendError::Full(())) => {},
            }
        }
        let permit = match this.poll_reserve_permit(cx) {
            Poll::Ready(Ok(permit)) => permit,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Pending => return Poll::Pending,
        };
        let data = Self::alloc_write_chunk(&mut this.write_slab, &buf[..chunk_len]);
        permit.send(StreamWriteCmd::Data { stream_id, data });
        Poll::Ready(Ok(chunk_len))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.write_tx.is_closed() {
            return Poll::Ready(Err(broken_pipe("connection closed")));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.shutdown_sent {
            return Poll::Ready(Ok(()));
        }
        let permit = match self.poll_reserve_permit(cx) {
            Poll::Ready(Ok(permit)) => permit,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Pending => return Poll::Pending,
        };
        let stream_id = self.stream_id;
        permit.send(StreamWriteCmd::Finish { stream_id });
        self.shutdown_sent = true;
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    fn collect_ready(buf: &mut StreamRecvBuffer) -> Vec<u8> {
        let mut out = Vec::new();
        while let Some(chunk) = buf.pop_ready() {
            out.extend_from_slice(&chunk);
        }
        out
    }

    #[test]
    fn recv_buffer_in_order_and_out_of_order_reassembly() {
        let mut buf = StreamRecvBuffer::new();

        // Out-of-order arrivals with gaps
        assert_eq!(buf.insert(10, Bytes::from_static(b"efgh")), 0);
        assert_eq!(buf.insert(5, Bytes::from_static(b"12345")), 0);
        assert!(buf.pop_ready().is_none());

        // Fill first gap [0..5) -> unlocks [0..14) continuously
        assert_eq!(buf.insert(0, Bytes::from_static(b"abcde")), 14);
        assert_eq!(buf.next_offset(), 14);
        assert_eq!(collect_ready(&mut buf), b"abcde12345efgh");

        // Separate gapped case: [10..14) stays buffered while [0..4) is delivered
        let mut gapped = StreamRecvBuffer::new();
        assert_eq!(gapped.insert(10, Bytes::from_static(b"tail")), 0);
        assert_eq!(gapped.insert(0, Bytes::from_static(b"head")), 4);
        assert_eq!(gapped.next_offset(), 4);
        assert_eq!(collect_ready(&mut gapped), b"head");

        assert_eq!(gapped.insert(4, Bytes::from_static(b"middle")), 10);
        assert_eq!(gapped.next_offset(), 14);
        assert_eq!(
            collect_ready(&mut gapped),
            b"middle".iter().chain(b"tail".iter()).copied().collect::<Vec<u8>>()
        );
    }

    #[test]
    fn recv_buffer_duplicates_and_overlapping_ranges() {
        let mut buf = StreamRecvBuffer::new();
        assert_eq!(buf.insert(0, Bytes::from_static(b"hello ")), 6);

        // Complete duplicate behind next_offset
        assert_eq!(buf.insert(0, Bytes::from_static(b"hello")), 0);

        // Partial overlap with next_offset (offset 3..11 -> "lo world")
        assert_eq!(buf.insert(3, Bytes::from_static(b"lo world")), 5);
        assert_eq!(buf.next_offset(), 11);

        // Out-of-order collisions at same offset (shorter then longer, then shorter ignored)
        assert_eq!(buf.insert(15, Bytes::from_static(b"XY")), 0);
        assert_eq!(buf.insert(15, Bytes::from_static(b"XYZ!")), 0);
        assert_eq!(buf.insert(15, Bytes::from_static(b"X")), 0);

        // Overlapping OOO entry starting at 13 ("ABXY" overlaps 15..17)
        assert_eq!(buf.insert(13, Bytes::from_static(b"ABX")), 0);
        // Entirely redundant OOO entry inside [11..15) bridge
        assert_eq!(buf.insert(11, Bytes::from_static(b"____")), 8);
        assert_eq!(buf.next_offset(), 19);
        assert_eq!(collect_ready(&mut buf), b"hello world____XYZ!");
    }

    #[test]
    fn recv_buffer_fin_in_order_and_out_of_order() {
        let mut buf = StreamRecvBuffer::new();
        // Early FIN arrives before data
        assert_eq!(buf.insert(5, Bytes::new()), 0);
        assert!(!buf.is_eof());

        assert_eq!(buf.insert(0, Bytes::from_static(b"12345")), 5);
        // Not EOF yet while ready queue still has unread bytes
        assert!(!buf.is_eof());
        assert_eq!(collect_ready(&mut buf), b"12345");
        assert!(buf.is_eof());
    }

    #[tokio::test]
    async fn stream_async_read_write_and_backpressure() {
        let (app_tx, app_rx) = mpsc::unbounded_channel();
        // Tiny capacity = 1 to exercise async reserve_owned backpressure
        let (write_tx, mut write_rx) = mpsc::channel(1);
        let mut stream = Stream::with_write_block_size(42, app_rx, write_tx, 4);
        assert_eq!(stream.stream_id(), 42);
        assert!(!format!("{stream:?}").is_empty());

        // Partial reads across small user buffer
        app_tx.send(Bytes::new()).unwrap();
        app_tx.send(Bytes::from_static(b"abcdef")).unwrap();
        drop(app_tx);

        let mut small = [0u8; 2];
        assert_eq!(stream.read(&mut small).await.unwrap(), 2);
        assert_eq!(&small, b"ab");
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b"cdef");

        // Multi-chunk write under backpressure
        let writer = tokio::spawn(async move {
            stream.write_all(b"0123456789").await.unwrap();
            stream.flush().await.unwrap();
            stream.finish().await.unwrap();
            // Second finish is a no-op
            stream.finish().await.unwrap();
            // Writing after finish fails
            assert!(stream.write_all(b"x").await.is_err());
        });

        let mut collected = Vec::new();
        let mut saw_finish = false;
        while let Some(cmd) = write_rx.recv().await {
            match cmd {
                StreamWriteCmd::Data { stream_id, data } => {
                    assert_eq!(stream_id, 42);
                    assert!(data.len() <= 4);
                    collected.extend_from_slice(&data);
                },
                StreamWriteCmd::Finish { stream_id } => {
                    assert_eq!(stream_id, 42);
                    saw_finish = true;
                },
            }
        }
        writer.await.unwrap();
        assert_eq!(collected, b"0123456789");
        assert!(saw_finish);
    }

    #[tokio::test]
    async fn stream_closed_channel_returns_broken_pipe() {
        let (_app_tx, app_rx) = mpsc::unbounded_channel();
        let (write_tx, write_rx) = mpsc::channel(1);
        drop(write_rx);
        let mut stream = Stream::new(1, app_rx, write_tx);

        assert_eq!(stream.write(b"abc").await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(stream.flush().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(stream.finish().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn recv_buffer_enforces_max_ooo_bytes() {
        let mut buf = StreamRecvBuffer::with_max_ooo_bytes(8);
        // Fits within 8-byte cap
        assert_eq!(buf.insert(4, Bytes::from_static(b"1234")), 0);
        assert_eq!(buf.ooo_bytes(), 4);
        // Would exceed 8-byte cap (4 + 6 > 8), dropped safely
        assert_eq!(buf.insert(10, Bytes::from_static(b"567890")), 0);
        assert_eq!(buf.ooo_bytes(), 4);
        // Exact remaining capacity (4 + 4 == 8) accepted
        assert_eq!(buf.insert(8, Bytes::from_static(b"abcd")), 0);
        assert_eq!(buf.ooo_bytes(), 8);

        // Filling initial gap drains everything and frees OOO budget
        assert_eq!(buf.insert(0, Bytes::from_static(b"0000")), 12);
        assert_eq!(buf.ooo_bytes(), 0);
        assert_eq!(collect_ready(&mut buf), b"00001234abcd");
    }

    #[test]
    fn recv_buffer_default_fin_overlap_collision_and_quota() {
        let mut buf = StreamRecvBuffer::default();
        assert_eq!(buf.ooo_bytes(), 0);
        assert_eq!(buf.next_offset(), 0);
        assert!(!buf.is_eof());

        // Repeated FIN keeps the minimum offset; duplicate and overlapping data are trimmed.
        assert_eq!(buf.insert(10, Bytes::new()), 0);
        assert_eq!(buf.insert(4, Bytes::new()), 0);
        assert_eq!(buf.insert(0, Bytes::from_static(b"abcdefghij")), 10);
        assert!(!buf.is_eof());
        assert_eq!(collect_ready(&mut buf), b"abcdefghij");
        assert!(buf.is_eof());
        assert_eq!(buf.insert(0, Bytes::from_static(b"old")), 0);
        assert_eq!(buf.insert(8, Bytes::from_static(b"ijXY")), 2);
        assert_eq!(buf.next_offset(), 12);
        assert_eq!(collect_ready(&mut buf), b"XY");

        // OOO collision keeps the longer slice (Vacant then Occupied).
        let mut collision = StreamRecvBuffer::new();
        assert_eq!(collision.insert(4, Bytes::from_static(b"ab")), 0);
        assert_eq!(collision.insert(4, Bytes::from_static(b"abcd")), 0);
        assert_eq!(collision.insert(4, Bytes::from_static(b"a")), 0);
        assert_eq!(collision.ooo_bytes(), 4);

        // Quota rejection reports dropped=true; draining skips fully covered OOO chunks.
        let mut limited = StreamRecvBuffer::with_max_ooo_bytes(4);
        assert_eq!(limited.insert(4, Bytes::from_static(b"ab")), 0);
        assert_eq!(limited.insert_tracked(4, Bytes::from_static(b"abcdef")), (0, true));
        assert_eq!(limited.insert_tracked(4, Bytes::from_static(b"a")), (0, false));
        assert_eq!(limited.insert(0, Bytes::from_static(b"012345")), 6);
        assert_eq!(limited.ooo_bytes(), 0);
        assert_eq!(limited.next_offset(), 6);
    }

    #[test]
    fn stream_poll_read_write_edge_cases() {
        let (app_tx, app_rx) = mpsc::unbounded_channel();
        let (write_tx, mut write_rx) = mpsc::channel(1);
        let mut stream = Stream::with_write_block_size(7, app_rx, write_tx, 16);
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);

        // Zero-length read completes immediately.
        let mut empty = [0u8; 0];
        let mut rb = ReadBuf::new(&mut empty);
        assert!(matches!(Pin::new(&mut stream).poll_read(&mut cx, &mut rb), Poll::Ready(Ok(()))));

        // Pending read when no chunk is queued; empty chunk is skipped.
        let mut buf = [0u8; 4];
        let mut rb = ReadBuf::new(&mut buf);
        assert!(matches!(Pin::new(&mut stream).poll_read(&mut cx, &mut rb), Poll::Pending));
        app_tx.send(Bytes::new()).unwrap();
        app_tx.send(Bytes::from_static(b"ok")).unwrap();
        let mut rb = ReadBuf::new(&mut buf);
        assert!(matches!(Pin::new(&mut stream).poll_read(&mut cx, &mut rb), Poll::Ready(Ok(()))));
        assert_eq!(rb.filled(), b"ok");

        // Empty write returns 0.
        assert!(matches!(Pin::new(&mut stream).poll_write(&mut cx, b""), Poll::Ready(Ok(0))));

        // Fill the channel, then exercise reserve_fut Pending -> Ready(Ok) -> Ready(Err).
        assert!(matches!(Pin::new(&mut stream).poll_write(&mut cx, b"aaaa"), Poll::Ready(Ok(4))));
        assert!(matches!(Pin::new(&mut stream).poll_write(&mut cx, b"bbbb"), Poll::Pending));
        let _ = write_rx.try_recv().unwrap();
        assert!(matches!(Pin::new(&mut stream).poll_write(&mut cx, b"cccc"), Poll::Ready(Ok(4))));
        assert!(matches!(Pin::new(&mut stream).poll_write(&mut cx, b"dddd"), Poll::Pending));
        drop(write_rx);
        let err = match Pin::new(&mut stream).poll_write(&mut cx, b"eeee") {
            Poll::Ready(Err(err)) => err,
            other => panic!("expected Ready(Err), got {other:?}"),
        };
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);

        // EOF after sender closes.
        drop(app_tx);
        let mut rb = ReadBuf::new(&mut buf);
        assert!(matches!(Pin::new(&mut stream).poll_read(&mut cx, &mut rb), Poll::Ready(Ok(()))));
        assert_eq!(rb.filled().len(), 0);
    }
}
