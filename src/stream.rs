use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::mpsc::{self, OwnedPermit, error::TrySendError};
use tokio::sync::{Notify, Semaphore, TryAcquireError};

/// Outgoing commands sent from a [`Stream`] handle to its owning Connection actor.
#[derive(Debug)]
pub(crate) enum StreamWriteCmd {
    Data { stream_id: u64, data: Bytes },
    Finish { stream_id: u64 },
}

const STREAM_WRITE_BLOCK: usize = 256 * 1024;

fn broken_pipe(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, msg)
}

/// Shared flow-control handles between a [`Stream`] handle and its connection actor.
#[derive(Clone)]
pub(crate) struct StreamFlowControl {
    pub(crate) stream_budget: Arc<StreamSendBudget>,
    pub(crate) conn_budget: Arc<Semaphore>,
    pub(crate) chunk_limit: usize,
    pub(crate) stopped: Arc<AtomicBool>,
    pub(crate) read_credits: Arc<AtomicU64>,
    pub(crate) handle_dropped: Arc<AtomicBool>,
    pub(crate) credit_notify: Arc<Notify>,
}

/// Per-stream send budget with a dynamically adjustable byte limit.
///
/// The connection actor updates the limit as active stream count changes (single stream uses
/// the full connection budget; multiple streams are capped at the per-stream sub-budget).
#[derive(Debug)]
pub(crate) struct StreamSendBudget {
    used: AtomicUsize,
    limit: AtomicUsize,
    closed: AtomicBool,
    notify: Notify,
}

impl StreamSendBudget {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            limit: AtomicUsize::new(limit.max(1)),
            closed: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    pub(crate) fn try_reserve(&self, bytes: usize) -> Result<(), BudgetError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(BudgetError::Closed);
        }
        loop {
            let used = self.used.load(Ordering::Acquire);
            let limit = self.limit.load(Ordering::Acquire);
            if used.saturating_add(bytes) > limit {
                return Err(BudgetError::Full);
            }
            if self
                .used
                .compare_exchange_weak(used, used + bytes, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                if self.closed.load(Ordering::Acquire) {
                    self.release(bytes);
                    return Err(BudgetError::Closed);
                }
                return Ok(());
            }
        }
    }

    pub(crate) fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let _ = self.used.try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
            Some(used.saturating_sub(bytes))
        });
        self.notify.notify_waiters();
    }

    pub(crate) fn set_limit(&self, limit: usize) {
        self.limit.store(limit.max(1), Ordering::Release);
        self.notify.notify_waiters();
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
    }
}

/// Per-stream reassembly buffer handling out-of-order and overlapping byte ranges.
///
/// The buffer stores transport byte ranges only; application message boundaries are not
/// preserved and contiguous ranges may be yielded as separate chunks.
#[derive(Debug)]
pub struct StreamRecvBuffer {
    next_offset: u64,
    ooo_buffer: BTreeMap<u64, Bytes>,
    ooo_bytes: usize,
    ready: VecDeque<Bytes>,
    fin_offset: Option<u64>,
}

impl Default for StreamRecvBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamRecvBuffer {
    /// Creates an empty receive buffer starting at offset 0.
    pub fn new() -> Self {
        Self {
            next_offset: 0,
            ooo_buffer: BTreeMap::new(),
            ooo_bytes: 0,
            ready: VecDeque::new(),
            fin_offset: None,
        }
    }

    pub fn ooo_bytes(&self) -> usize {
        self.ooo_bytes
    }
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }
    pub fn is_eof(&self) -> bool {
        self.ready.is_empty() && self.fin_offset.is_some_and(|fin| self.next_offset >= fin)
    }
    pub fn pop_ready(&mut self) -> Option<Bytes> {
        self.ready.pop_front()
    }

    /// Drops all buffered out-of-order and ready data.
    pub(crate) fn clear(&mut self) {
        self.ooo_buffer.clear();
        self.ooo_bytes = 0;
        self.ready.clear();
    }

    pub(crate) fn try_deliver_in_order(&mut self, offset: u64, len: usize) -> bool {
        let ok = self.ooo_buffer.is_empty()
            && self.ready.is_empty()
            && offset == self.next_offset
            && len > 0;
        self.next_offset += (ok as u64) * len as u64;
        ok
    }

    /// Inserts a received `(offset, data)` frame into the reassembly buffer.
    pub fn insert(&mut self, offset: u64, data: Bytes) -> usize {
        if data.is_empty() {
            self.fin_offset = Some(self.fin_offset.map_or(offset, |prev| prev.min(offset)));
            return 0;
        }
        if offset.saturating_add(data.len() as u64) <= self.next_offset {
            return 0;
        }
        let (adj_offset, adj_data) = if offset < self.next_offset {
            (self.next_offset, data.slice((self.next_offset - offset) as usize..))
        } else {
            (offset, data)
        };
        if adj_offset == self.next_offset {
            let start = self.next_offset;
            self.next_offset += adj_data.len() as u64;
            self.ready.push_back(adj_data);
            while self.ooo_buffer.first_key_value().is_some_and(|(&off, _)| off <= self.next_offset)
            {
                let (off, chunk) = self.ooo_buffer.pop_first().expect("entry exists");
                self.ooo_bytes -= chunk.len();
                if off.saturating_add(chunk.len() as u64) > self.next_offset {
                    let bytes = chunk.slice((self.next_offset - off) as usize..);
                    self.next_offset += bytes.len() as u64;
                    self.ready.push_back(bytes);
                }
            }
            return (self.next_offset - start) as usize;
        }
        let old_len = self.ooo_buffer.get(&adj_offset).map_or(0, Bytes::len);
        if old_len >= adj_data.len() {
            return 0;
        }
        self.ooo_bytes += adj_data.len() - old_len;
        self.ooo_buffer.insert(adj_offset, adj_data);
        0
    }
}

type ReserveFut = Pin<
    Box<
        dyn Future<Output = Result<OwnedPermit<StreamWriteCmd>, mpsc::error::SendError<()>>> + Send,
    >,
>;

type BudgetFut = Pin<Box<dyn Future<Output = Result<(), ()>> + Send>>;

#[derive(Debug)]
pub(crate) enum BudgetError {
    Full,
    Closed,
}

fn try_acquire_budgets(
    stream_budget: &StreamSendBudget,
    conn_budget: &Semaphore,
    bytes: u32,
) -> Result<(), BudgetError> {
    stream_budget.try_reserve(bytes as usize)?;
    match conn_budget.try_acquire_many(bytes) {
        Ok(cp) => {
            cp.forget();
            Ok(())
        },
        Err(TryAcquireError::NoPermits) => {
            stream_budget.release(bytes as usize);
            Err(BudgetError::Full)
        },
        Err(TryAcquireError::Closed) => {
            stream_budget.release(bytes as usize);
            Err(BudgetError::Closed)
        },
    }
}

struct StreamReservation {
    budget: Arc<StreamSendBudget>,
    bytes: usize,
}

impl StreamReservation {
    fn forget(self) {
        std::mem::forget(self);
    }
}

impl Drop for StreamReservation {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

async fn acquire_budgets(
    stream_budget: Arc<StreamSendBudget>,
    conn_budget: Arc<Semaphore>,
    bytes: u32,
) -> Result<(), ()> {
    loop {
        let notified = stream_budget.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        match stream_budget.try_reserve(bytes as usize) {
            Ok(()) => break,
            Err(BudgetError::Closed) => return Err(()),
            Err(BudgetError::Full) => notified.await,
        }
    }
    let reservation = StreamReservation { budget: stream_budget, bytes: bytes as usize };
    match conn_budget.clone().acquire_many_owned(bytes).await {
        Ok(permit) => {
            permit.forget();
            reservation.forget();
            Ok(())
        },
        Err(_) => Err(()),
    }
}

/// Bidirectional multiplexed QUIC-like stream implementing [`AsyncRead`] and [`AsyncWrite`].
///
/// # Byte-stream semantics and backpressure
///
/// A [`Stream`] is a raw byte stream: data read from it is delivered as transport chunk [`Bytes`],
/// not framed application messages. One `poll_read`/`read` may merge multiple transport chunks or
/// split a single chunk; applications must implement their own framing (for example,
/// length-prefixed frames) and must not rely on read boundaries matching message boundaries.
///
/// Receive flow control is byte-based and is returned to the peer as soon as bytes are read out
/// of this stream. Spate has no visibility into downstream queues: if the application reads data
/// into its own bounded queue and then drops messages when that queue is full, those messages are
/// permanently lost from the peer's perspective because the transport bytes were already
/// acknowledged and the receive window was already advanced.
///
/// To apply real backpressure, keep a bounded downstream queue and stop reading from this stream
/// while it is full (for example, await `send().await` or `reserve().await` before reading the
/// next application frame). For many tiny application messages, also consider batching them into
/// larger frames on the sender or using application-level per-message credits: the byte-based
/// receive window (`max_stream_recv_bytes` / `max_conn_recv_bytes`) does not bound the number of
/// buffered message chunks.
pub struct Stream {
    stream_id: u64,
    rx: mpsc::UnboundedReceiver<Bytes>,
    read_buf: Bytes,
    write_tx: mpsc::Sender<StreamWriteCmd>,
    reserve_fut: Option<ReserveFut>,
    budget_fut: Option<BudgetFut>,
    budget_acquired: bool,
    write_slab: BytesMut,
    write_block_size: usize,
    shutdown_sent: bool,
    flow: StreamFlowControl,
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.flow.handle_dropped.store(true, Ordering::Release);
        self.flow.credit_notify.notify_one();
        self.flow.stream_budget.close();
    }
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stream").field("stream_id", &self.stream_id).finish_non_exhaustive()
    }
}

impl Stream {
    pub(crate) fn new(
        stream_id: u64,
        rx: mpsc::UnboundedReceiver<Bytes>,
        write_tx: mpsc::Sender<StreamWriteCmd>,
        flow: StreamFlowControl,
    ) -> Self {
        Self {
            stream_id,
            rx,
            read_buf: Bytes::new(),
            write_tx,
            reserve_fut: None,
            budget_fut: None,
            budget_acquired: false,
            write_slab: BytesMut::new(),
            write_block_size: STREAM_WRITE_BLOCK,
            shutdown_sent: false,
            flow,
        }
    }

    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    pub async fn finish(&mut self) -> io::Result<()> {
        self.shutdown().await
    }

    fn poll_send_cmd(
        &mut self,
        cx: &mut Context<'_>,
        make_cmd: impl FnOnce(&mut BytesMut) -> StreamWriteCmd,
    ) -> Poll<io::Result<()>> {
        if self.reserve_fut.is_none() {
            match self.write_tx.try_reserve() {
                Ok(permit) => {
                    permit.send(make_cmd(&mut self.write_slab));
                    return Poll::Ready(Ok(()));
                },
                Err(TrySendError::Full(())) => {
                    self.reserve_fut = Some(Box::pin(self.write_tx.clone().reserve_owned()));
                },
                Err(TrySendError::Closed(())) => {
                    return Poll::Ready(Err(broken_pipe("connection closed")));
                },
            }
        }
        let res = std::task::ready!(self.reserve_fut.as_mut().expect("fut").as_mut().poll(cx));
        self.reserve_fut = None;
        Poll::Ready(
            res.map(|p| {
                let _ = p.send(make_cmd(&mut self.write_slab));
            })
            .map_err(|_| broken_pipe("connection closed")),
        )
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut copied = 0usize;
        while buf.remaining() > 0 {
            if self.read_buf.is_empty() {
                let next = match (copied, self.rx.try_recv()) {
                    (_, Ok(chunk)) => chunk,
                    (0, _) => match std::task::ready!(self.rx.poll_recv(cx)) {
                        Some(chunk) => chunk,
                        None => return Poll::Ready(Ok(())),
                    },
                    _ => break,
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
        if copied > 0 {
            self.flow.read_credits.fetch_add(copied as u64, Ordering::Relaxed);
            self.flow.credit_notify.notify_one();
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.flow.stopped.load(Ordering::Acquire) {
            return Poll::Ready(Err(broken_pipe("stream stopped by peer")));
        }
        if self.shutdown_sent {
            return Poll::Ready(Err(broken_pipe("stream already finished")));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let chunk_len = buf.len().min(self.write_block_size).min(self.flow.chunk_limit);
        let bytes = chunk_len as u32;
        if !self.budget_acquired {
            match try_acquire_budgets(&self.flow.stream_budget, &self.flow.conn_budget, bytes) {
                Ok(()) => self.budget_acquired = true,
                Err(BudgetError::Closed) => {
                    return Poll::Ready(Err(broken_pipe("stream or connection closed")));
                },
                Err(BudgetError::Full) => {
                    if self.budget_fut.is_none() {
                        self.budget_fut = Some(Box::pin(acquire_budgets(
                            self.flow.stream_budget.clone(),
                            self.flow.conn_budget.clone(),
                            bytes,
                        )));
                    }
                    let res =
                        std::task::ready!(self.budget_fut.as_mut().expect("fut").as_mut().poll(cx));
                    self.budget_fut = None;
                    match res {
                        Ok(()) => self.budget_acquired = true,
                        Err(()) => {
                            return Poll::Ready(Err(broken_pipe("stream or connection closed")));
                        },
                    }
                },
            }
        }
        let stream_id = self.stream_id;
        let res = self.poll_send_cmd(cx, |slab| {
            if slab.capacity() < chunk_len {
                *slab = BytesMut::with_capacity(chunk_len);
            }
            slab.extend_from_slice(&buf[..chunk_len]);
            StreamWriteCmd::Data { stream_id, data: slab.split().freeze() }
        });
        match res {
            Poll::Ready(Ok(())) => {
                self.budget_acquired = false;
                Poll::Ready(Ok(chunk_len))
            },
            Poll::Ready(Err(err)) => {
                self.budget_acquired = false;
                Poll::Ready(Err(err))
            },
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(if self.flow.stopped.load(Ordering::Acquire) {
            Err(broken_pipe("stream stopped by peer"))
        } else if self.write_tx.is_closed() {
            Err(broken_pipe("connection closed"))
        } else {
            Ok(())
        })
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.flow.stopped.load(Ordering::Acquire) {
            return Poll::Ready(Err(broken_pipe("stream stopped by peer")));
        }
        if self.shutdown_sent {
            return Poll::Ready(Ok(()));
        }
        let stream_id = self.stream_id;
        let res = self.poll_send_cmd(cx, |_| StreamWriteCmd::Finish { stream_id });
        if matches!(res, Poll::Ready(Ok(()))) {
            self.shutdown_sent = true;
        }
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    fn test_flow() -> StreamFlowControl {
        StreamFlowControl {
            stream_budget: Arc::new(StreamSendBudget::new(4 * 1024 * 1024)),
            conn_budget: Arc::new(Semaphore::new(4 * 1024 * 1024)),
            chunk_limit: 4 * 1024 * 1024,
            stopped: Arc::new(AtomicBool::new(false)),
            read_credits: Arc::new(AtomicU64::new(0)),
            handle_dropped: Arc::new(AtomicBool::new(false)),
            credit_notify: Arc::new(Notify::new()),
        }
    }

    impl Stream {
        pub(crate) fn with_write_block_size(
            stream_id: u64,
            rx: mpsc::UnboundedReceiver<Bytes>,
            write_tx: mpsc::Sender<StreamWriteCmd>,
            write_block_size: usize,
        ) -> Self {
            let mut s = Self::new(stream_id, rx, write_tx, test_flow());
            s.write_block_size = write_block_size.max(1);
            s
        }
    }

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
        let mut stream = Stream::new(1, app_rx, write_tx, test_flow());

        assert_eq!(stream.write(b"abc").await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(stream.flush().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(stream.finish().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn recv_buffer_clear_and_overlapping_ooo() {
        let mut buf = StreamRecvBuffer::new();
        assert_eq!(buf.insert(4, Bytes::from_static(b"ab")), 0);
        assert_eq!(buf.insert(4, Bytes::from_static(b"abcdef")), 0);
        assert_eq!(buf.insert(4, Bytes::from_static(b"a")), 0);
        assert_eq!(buf.ooo_bytes(), 6);
        buf.clear();
        assert_eq!(buf.ooo_bytes(), 0);
        assert!(buf.pop_ready().is_none());
        assert_eq!(buf.insert(0, Bytes::from_static(b"012345")), 6);
        assert_eq!(buf.next_offset(), 6);
    }

    #[test]
    fn recv_buffer_default_fin_overlap_collision() {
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

    #[tokio::test]
    async fn stream_read_credits_stopped_flag_and_drop_signal() {
        let flow = test_flow();
        let credits = flow.read_credits.clone();
        let handle_dropped = flow.handle_dropped.clone();
        let stopped = flow.stopped.clone();
        let stream_budget = flow.stream_budget.clone();
        let notify = flow.credit_notify.clone();
        let (app_tx, app_rx) = mpsc::unbounded_channel();
        let (write_tx, _write_rx) = mpsc::channel(4);
        let mut stream = Stream::new(1, app_rx, write_tx, flow);
        app_tx.send(Bytes::from_static(b"hello")).unwrap();

        let mut first = [0u8; 3];
        stream.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"hel");
        assert_eq!(credits.load(Ordering::Relaxed), 3);
        let notified = notify.notified();
        tokio::pin!(notified);
        assert!(
            notified.as_mut().poll(&mut Context::from_waker(std::task::Waker::noop())).is_ready()
        );

        stopped.store(true, Ordering::Release);
        assert_eq!(stream.write(b"x").await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(stream.flush().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(stream.finish().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        let mut rest = [0u8; 2];
        stream.read_exact(&mut rest).await.unwrap();
        assert_eq!(&rest, b"lo");
        assert_eq!(credits.load(Ordering::Relaxed), 5);

        drop(stream);
        assert!(handle_dropped.load(Ordering::Acquire));
        assert!(stream_budget.is_closed());
        drop(app_tx);
    }

    #[test]
    fn stream_send_budget_dynamic_limit_and_release() {
        let budget = StreamSendBudget::new(1024);
        assert_eq!(budget.used(), 0);
        assert_eq!(budget.limit(), 1024);
        budget.try_reserve(1024).unwrap();
        assert_eq!(budget.used(), 1024);
        assert!(matches!(budget.try_reserve(1), Err(BudgetError::Full)));

        budget.set_limit(512);
        assert_eq!(budget.limit(), 512);
        budget.release(512);
        assert_eq!(budget.used(), 512);
        assert!(matches!(budget.try_reserve(1), Err(BudgetError::Full)));

        budget.set_limit(1024);
        budget.try_reserve(512).unwrap();
        assert_eq!(budget.used(), 1024);
        budget.release(2048);
        assert_eq!(budget.used(), 0);
        budget.close();
        assert!(budget.is_closed());
        assert!(matches!(budget.try_reserve(1), Err(BudgetError::Closed)));
    }
}
