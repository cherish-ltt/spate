//! Platform-accelerated batch UDP send/recv helpers (`sendmsg_x`/`recvmsg_x` on macOS,
//! `UDP_SEGMENT` GSO + `sendmmsg`/`recvmmsg` on Linux, single-datagram fallback elsewhere).

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::BytesMut;
use socket2::SockAddr;
use tokio::net::UdpSocket;

pub(crate) const UDP_TX_BATCH_MAX: usize = 64;
pub(crate) const UDP_RX_BATCH_MAX: usize = 64;
/// Default per-datagram stride for `recvmmsg`/`recvmsg_x` scratch buffers (covers standard 1500B
/// Internet MTU with headroom; automatically promotes to `MAX_DATAGRAM_SIZE` on Jumbo PMTU).
pub(crate) const RX_DEFAULT_STRIDE: usize = 2048;

/// Conservative IPv6 + UDP header allowance subtracted from the 65535B IP datagram cap for a
/// single Linux `UDP_SEGMENT` GSO `sendmsg` call (`65535 - 48 = 65487B`).
#[allow(dead_code)]
pub(crate) const UDP_GSO_MAX_TOTAL_BYTES: usize = 65_535 - 48;

/// Maximum logical datagrams merged into a single Linux `UDP_SEGMENT` GSO `sendmsg` call.
/// Linux enforces `UDP_MAX_SEGMENTS = 64`; capping at 8 segments (~11.5 KiB per GSO super-skb at
/// 1472B MTU) delivers the bulk of `UDP_SEGMENT` syscall/qdisc/route-lookup savings on 0ms/500M
/// links while bounding correlated burst drop granularity in `tc netem` and shallow-queue qdiscs.
#[allow(dead_code)]
pub(crate) const UDP_GSO_MAX_SEGMENTS: usize = 8;

/// Process-wide runtime latch indicating whether Linux `UDP_SEGMENT` (GSO) is enabled.
/// Starts `true` and permanently flips to `false` on the first kernel/NIC rejection
/// (`EIO`, `EINVAL`, `ENOPROTOOPT`, `EMSGSIZE`, `EOPNOTSUPP`) so subsequent sends skip GSO
/// without repeated error syscalls.
static UDP_GSO_ENABLED: AtomicBool = AtomicBool::new(true);

/// Returns whether runtime UDP GSO is currently enabled.
#[allow(dead_code)]
#[inline]
pub(crate) fn udp_gso_enabled() -> bool {
    UDP_GSO_ENABLED.load(Ordering::Relaxed)
}

/// Permanently disables runtime UDP GSO after a kernel/NIC incompatibility error.
#[allow(dead_code)]
#[inline]
pub(crate) fn disable_udp_gso() {
    UDP_GSO_ENABLED.store(false, Ordering::Relaxed);
}

/// One planned run of contiguous items from a `BatchSendItem` slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GsoRun {
    /// Start index in `items`.
    pub(crate) start: usize,
    /// Number of logical packets in this run (`>= 2` when GSO is eligible, `1` otherwise).
    pub(crate) count: usize,
    /// Per-segment byte size passed to `UDP_SEGMENT` (`0` means non-GSO / send via `sendmmsg`).
    pub(crate) segment_size: u16,
    /// Total payload bytes across all packets in this run.
    pub(crate) total_bytes: usize,
    /// Whether all slices in this run are physically contiguous in memory (zero-copy single iovec).
    pub(crate) physically_contiguous: bool,
}

/// Computes the maximal leading GSO-compatible run starting at `items[start]`.
///
/// Linux `UDP_SEGMENT` kernel contract:
/// - All packets in the run target the same destination (guaranteed per `try_send_batch` call).
/// - Packets `0..k-1` have strictly identical wire length `seg_size` (`1..=u16::MAX`).
/// - The final packet `k-1` has length `1..=seg_size` (a shorter tail terminates the run).
/// - Total bytes `<= max_total_bytes` (`65535 - IP/UDP hdr`) and segment count `<= max_segments`.
///
/// If at least 2 packets satisfy the contract, returns `GsoRun { count >= 2, segment_size > 0, .. }`.
/// Otherwise returns a single-packet non-GSO run (`count == 1, segment_size == 0`).
#[allow(dead_code)]
pub(crate) fn plan_gso_run(
    items: &[BatchSendItem<'_>],
    start: usize,
    max_segments: usize,
    max_total_bytes: usize,
) -> GsoRun {
    let first = items[start].0;
    let seg_len = first.len();
    let max_segs = max_segments.clamp(1, UDP_GSO_MAX_SEGMENTS);
    if seg_len == 0
        || seg_len > u16::MAX as usize
        || seg_len > max_total_bytes
        || max_segs < 2
        || start + 1 >= items.len()
    {
        return GsoRun {
            start,
            count: 1,
            segment_size: 0,
            total_bytes: seg_len,
            physically_contiguous: true,
        };
    }

    let mut count = 1usize;
    let mut total_bytes = seg_len;
    let mut contiguous = true;
    let mut prev_end = (first.as_ptr() as usize).wrapping_add(seg_len);

    for item in &items[start + 1..] {
        if count >= max_segs {
            break;
        }
        let len = item.0.len();
        if len == 0 || len > seg_len {
            break;
        }
        if total_bytes.saturating_add(len) > max_total_bytes {
            break;
        }
        if (item.0.as_ptr() as usize) != prev_end {
            contiguous = false;
        }
        prev_end = (item.0.as_ptr() as usize).wrapping_add(len);
        total_bytes += len;
        count += 1;
        // A shorter tail packet is valid only as the last segment of a GSO train.
        if len < seg_len {
            break;
        }
    }

    if count >= 2 {
        GsoRun {
            start,
            count,
            segment_size: seg_len as u16,
            total_bytes,
            physically_contiguous: contiguous,
        }
    } else {
        GsoRun {
            start,
            count: 1,
            segment_size: 0,
            total_bytes: seg_len,
            physically_contiguous: true,
        }
    }
}

/// Returns whether a `sendmsg(UDP_SEGMENT)` `io::Error` indicates kernel/NIC GSO incompatibility
/// that should trigger permanent runtime fallback to `sendmmsg`.
#[allow(dead_code)]
#[cfg(unix)]
#[inline]
pub(crate) fn is_gso_fallback_error(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::EIO | libc::EINVAL | libc::ENOPROTOOPT | libc::EMSGSIZE | libc::EOPNOTSUPP)
    )
}

/// Portable helper for testing GSO dispatch + atomic fallback semantics across all platforms.
///
/// Executes GSO runs via `try_send_gso` while `gso_enabled` is `true`; if `try_send_gso` returns
/// a fallback-triggering error, flips `gso_enabled` to `false` and transparently resends the
/// remaining packets via `try_send_fallback`. Always returns the number of logical packets sent.
#[allow(dead_code)]
pub(crate) fn dispatch_batch_with_gso_fallback<FGso, FFallback, FShouldFallback>(
    items: &[BatchSendItem<'_>],
    gso_enabled: &AtomicBool,
    mut try_send_gso: FGso,
    mut try_send_fallback: FFallback,
    should_fallback: FShouldFallback,
) -> io::Result<usize>
where
    FGso: FnMut(&[BatchSendItem<'_>], GsoRun) -> io::Result<()>,
    FFallback: FnMut(&[BatchSendItem<'_>]) -> io::Result<usize>,
    FShouldFallback: Fn(&io::Error) -> bool,
{
    let total = items.len().min(UDP_TX_BATCH_MAX);
    if total == 0 {
        return Ok(0);
    }
    if !gso_enabled.load(Ordering::Relaxed) {
        return try_send_fallback(&items[..total]);
    }

    let mut sent = 0usize;
    while sent < total {
        if !gso_enabled.load(Ordering::Relaxed) {
            match try_send_fallback(&items[sent..total]) {
                Ok(n) => {
                    sent += n;
                    break;
                },
                Err(e) if sent == 0 => return Err(e),
                Err(_) => break,
            }
        }

        let run =
            plan_gso_run(&items[..total], sent, UDP_GSO_MAX_SEGMENTS, UDP_GSO_MAX_TOTAL_BYTES);
        if run.segment_size > 0 {
            match try_send_gso(&items[run.start..run.start + run.count], run) {
                Ok(()) => {
                    sent += run.count;
                },
                Err(e) if should_fallback(&e) => {
                    gso_enabled.store(false, Ordering::Relaxed);
                    match try_send_fallback(&items[sent..total]) {
                        Ok(n) => {
                            sent += n;
                            break;
                        },
                        Err(fe) if sent == 0 => return Err(fe),
                        Err(_) => break,
                    }
                },
                Err(e) if sent == 0 => return Err(e),
                Err(_) => break,
            }
        } else {
            // Coalesce consecutive non-GSO packets into a single `sendmmsg` call until the next
            // GSO-eligible run begins.
            let mut end = sent + 1;
            while end < total {
                let next_run = plan_gso_run(
                    &items[..total],
                    end,
                    UDP_GSO_MAX_SEGMENTS,
                    UDP_GSO_MAX_TOTAL_BYTES,
                );
                if next_run.segment_size > 0 {
                    break;
                }
                end += 1;
            }
            let expected = end - sent;
            match try_send_fallback(&items[sent..end]) {
                Ok(n) => {
                    sent += n;
                    if n < expected {
                        break;
                    }
                },
                Err(e) if sent == 0 => return Err(e),
                Err(_) => break,
            }
        }
    }
    Ok(sent)
}

/// Reusable slab + batch scratch buffer for UDP receives so unread slices never pin oversized
/// stride-padded slabs in memory (avoids up to 6.7x memory amplification on 1337B MTU).
pub(crate) struct RxSlab {
    pub(crate) slab: BytesMut,
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "linux",
        target_os = "android"
    ))]
    scratch: Vec<u8>,
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "linux",
        target_os = "android"
    ))]
    stride: usize,
}

impl Default for RxSlab {
    fn default() -> Self {
        Self::new()
    }
}

impl RxSlab {
    pub(crate) fn new() -> Self {
        Self {
            slab: BytesMut::new(),
            #[cfg(any(
                target_os = "macos",
                target_os = "ios",
                target_os = "freebsd",
                target_os = "linux",
                target_os = "android"
            ))]
            scratch: Vec::new(),
            #[cfg(any(
                target_os = "macos",
                target_os = "ios",
                target_os = "freebsd",
                target_os = "linux",
                target_os = "android"
            ))]
            stride: RX_DEFAULT_STRIDE,
        }
    }

    /// Raises the receive stride (lazily, without allocating until the next batch recv) to
    /// accommodate larger active PMTU datagrams, capped at `MAX_DATAGRAM_SIZE`.
    #[inline]
    pub(crate) fn ensure_stride(&mut self, min_stride: usize) {
        #[cfg(any(
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "linux",
            target_os = "android"
        ))]
        {
            self.stride = self.stride.max(min_stride).min(crate::protocol::MAX_DATAGRAM_SIZE);
        }
        #[cfg(not(any(
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "linux",
            target_os = "android"
        )))]
        {
            let _ = min_stride;
        }
    }

    /// Releases all backing scratch and slab allocations when a connection becomes Idle.
    pub(crate) fn clear_and_release(&mut self) {
        self.slab = BytesMut::new();
        #[cfg(any(
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "linux",
            target_os = "android"
        ))]
        {
            self.scratch = Vec::new();
            self.stride = RX_DEFAULT_STRIDE;
        }
    }

    #[inline]
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "linux",
        target_os = "android"
    ))]
    fn scratch_mut(&mut self, count: usize) -> (&mut BytesMut, &mut [u8], usize) {
        let stride = self.stride;
        let need = count * stride;
        if self.scratch.len() < need {
            self.scratch.resize(need, 0);
        }
        (&mut self.slab, &mut self.scratch[..need], stride)
    }
}

/// One outbound packet represented by a contiguous encrypted QUIC datagram slice.
#[derive(Clone, Copy)]
pub(crate) struct BatchSendItem<'a>(pub(crate) &'a [u8]);

/// Sends a batch of packets over `socket` using the fastest available platform primitive.
/// Returns the number of packets successfully handed to the kernel (stops on first error/WouldBlock).
pub(crate) fn try_send_batch(
    socket: &UdpSocket,
    peer_sa: &SockAddr,
    is_connected: bool,
    items: &[BatchSendItem<'_>],
) -> io::Result<usize> {
    if items.is_empty() {
        return Ok(0);
    }
    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    {
        unix_batch::try_send_batch_bsd(socket, peer_sa, is_connected, items)
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        unix_batch::try_send_batch_linux(socket, peer_sa, is_connected, items)
    }
    #[cfg(not(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "linux",
        target_os = "android"
    )))]
    {
        fallback_try_send_batch(socket, peer_sa, is_connected, items)
    }
}

/// Receives up to `UDP_RX_BATCH_MAX` datagrams in a single syscall into `rx`, invoking
/// `on_datagram` for each received datagram. Returns the number of datagrams received.
pub(crate) fn try_recv_batch(
    socket: &UdpSocket,
    rx: &mut RxSlab,
    connected_peer: Option<SocketAddr>,
    max_pkts: usize,
    on_datagram: impl FnMut(SocketAddr, BytesMut),
) -> io::Result<usize> {
    let cap = max_pkts.min(UDP_RX_BATCH_MAX);
    if cap == 0 {
        return Ok(0);
    }
    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    {
        unix_batch::try_recv_batch_bsd(socket, rx, connected_peer, cap, on_datagram)
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        unix_batch::try_recv_batch_linux(socket, rx, connected_peer, cap, on_datagram)
    }
    #[cfg(not(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "linux",
        target_os = "android"
    )))]
    {
        fallback_try_recv_batch(socket, &mut rx.slab, connected_peer, cap, on_datagram)
    }
}

#[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "linux",
    target_os = "android"
)))]
fn fallback_try_send_batch(
    socket: &UdpSocket,
    peer_sa: &SockAddr,
    is_connected: bool,
    items: &[BatchSendItem<'_>],
) -> io::Result<usize> {
    use socket2::SockRef;
    use std::io::IoSlice;
    use tokio::io::Interest;

    let mut sent = 0usize;
    for item in items {
        let iov = [IoSlice::new(item.0)];
        let res = socket.try_io(Interest::WRITABLE, || {
            let sr = SockRef::from(socket);
            if is_connected { sr.send_vectored(&iov) } else { sr.send_to_vectored(&iov, peer_sa) }
        });
        match res {
            Ok(_) => sent += 1,
            Err(e) if sent == 0 => return Err(e),
            Err(_) => break,
        }
    }
    Ok(sent)
}

#[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "linux",
    target_os = "android"
)))]
fn fallback_try_recv_batch(
    socket: &UdpSocket,
    slab: &mut BytesMut,
    connected_peer: Option<SocketAddr>,
    cap: usize,
    mut on_datagram: impl FnMut(SocketAddr, BytesMut),
) -> io::Result<usize> {
    let mut recvd = 0usize;
    for _ in 0..cap {
        if slab.capacity() < MAX_DATAGRAM_SIZE {
            *slab = BytesMut::with_capacity(256 * 1024);
        }
        let res = match connected_peer {
            Some(peer) => socket.try_recv_buf(slab).map(|_| peer),
            None => socket.try_recv_buf_from(slab).map(|(_, a)| a),
        };
        match res {
            Ok(addr) => {
                on_datagram(addr, slab.split());
                recvd += 1;
            },
            Err(e) if recvd == 0 => return Err(e),
            Err(_) => break,
        }
    }
    Ok(recvd)
}

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "linux",
    target_os = "android"
))]
mod unix_batch {
    use std::io;
    use std::mem::MaybeUninit;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
    use std::os::fd::AsRawFd;

    use bytes::BytesMut;
    use socket2::SockAddr;
    use tokio::io::Interest;
    use tokio::net::UdpSocket;

    use super::{BatchSendItem, RxSlab, UDP_RX_BATCH_MAX, UDP_TX_BATCH_MAX};
    use crate::protocol::MAX_DATAGRAM_SIZE;

    const COMPACT_SLAB_CAP: usize = 256 * 1024;

    #[inline]
    pub(crate) fn copy_compact(slab: &mut BytesMut, src: &[u8]) -> BytesMut {
        if slab.capacity() < src.len() {
            *slab = BytesMut::with_capacity(COMPACT_SLAB_CAP.max(src.len()));
        }
        slab.extend_from_slice(src);
        slab.split()
    }

    /// Converts a raw `sockaddr_storage` filled by the kernel into a Rust `SocketAddr`.
    #[inline]
    unsafe fn sockaddr_to_std(storage: &libc::sockaddr_storage) -> Option<SocketAddr> {
        match storage.ss_family as libc::c_int {
            libc::AF_INET => {
                let sa = unsafe { &*(storage as *const _ as *const libc::sockaddr_in) };
                let ip = Ipv4Addr::from(u32::from_be(sa.sin_addr.s_addr));
                let port = u16::from_be(sa.sin_port);
                Some(SocketAddr::V4(SocketAddrV4::new(ip, port)))
            },
            libc::AF_INET6 => {
                let sa = unsafe { &*(storage as *const _ as *const libc::sockaddr_in6) };
                let ip = Ipv6Addr::from(sa.sin6_addr.s6_addr);
                let port = u16::from_be(sa.sin6_port);
                Some(SocketAddr::V6(SocketAddrV6::new(
                    ip,
                    port,
                    sa.sin6_flowinfo,
                    sa.sin6_scope_id,
                )))
            },
            _ => None,
        }
    }

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    #[repr(C)]
    struct MsghdrX {
        msg_name: *mut libc::c_void,
        msg_namelen: libc::socklen_t,
        msg_iov: *mut libc::iovec,
        msg_iovlen: libc::c_int,
        msg_control: *mut libc::c_void,
        msg_controllen: libc::socklen_t,
        msg_flags: libc::c_int,
        msg_datalen: usize,
    }

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    unsafe extern "C" {
        fn sendmsg_x(
            s: libc::c_int,
            msgp: *const MsghdrX,
            cnt: libc::c_uint,
            flags: libc::c_int,
        ) -> isize;
        fn recvmsg_x(
            s: libc::c_int,
            msgp: *mut MsghdrX,
            cnt: libc::c_uint,
            flags: libc::c_int,
        ) -> isize;
    }

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    pub(super) fn try_send_batch_bsd(
        socket: &UdpSocket,
        peer_sa: &SockAddr,
        is_connected: bool,
        items: &[BatchSendItem<'_>],
    ) -> io::Result<usize> {
        let count = items.len().min(UDP_TX_BATCH_MAX);
        let mut iovs =
            [libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 }; UDP_TX_BATCH_MAX];
        let mut msgs: [MaybeUninit<MsghdrX>; UDP_TX_BATCH_MAX] =
            [const { MaybeUninit::uninit() }; UDP_TX_BATCH_MAX];
        let (name_ptr, name_len) = if is_connected {
            (std::ptr::null_mut(), 0)
        } else {
            (peer_sa.as_ptr() as *mut libc::c_void, peer_sa.len())
        };
        for (i, item) in items[..count].iter().enumerate() {
            iovs[i] = libc::iovec {
                iov_base: item.0.as_ptr() as *mut libc::c_void,
                iov_len: item.0.len(),
            };
            msgs[i].write(MsghdrX {
                msg_name: name_ptr,
                msg_namelen: name_len,
                msg_iov: &mut iovs[i] as *mut libc::iovec,
                msg_iovlen: 1,
                msg_control: std::ptr::null_mut(),
                msg_controllen: 0,
                msg_flags: 0,
                msg_datalen: 0,
            });
        }
        let fd = socket.as_raw_fd();
        socket.try_io(Interest::WRITABLE, || {
            let ret =
                unsafe { sendmsg_x(fd, msgs.as_ptr() as *const MsghdrX, count as libc::c_uint, 0) };
            if ret < 0 { Err(io::Error::last_os_error()) } else { Ok(ret as usize) }
        })
    }

    #[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
    pub(super) fn try_recv_batch_bsd(
        socket: &UdpSocket,
        rx: &mut RxSlab,
        connected_peer: Option<SocketAddr>,
        cap: usize,
        mut on_datagram: impl FnMut(SocketAddr, BytesMut),
    ) -> io::Result<usize> {
        let count = cap.min(UDP_RX_BATCH_MAX);
        let (slab, raw, stride) = rx.scratch_mut(count);
        let base_ptr = raw.as_mut_ptr();
        let mut addrs: [MaybeUninit<libc::sockaddr_storage>; UDP_RX_BATCH_MAX] =
            [const { MaybeUninit::uninit() }; UDP_RX_BATCH_MAX];
        let mut iovs: [MaybeUninit<libc::iovec>; UDP_RX_BATCH_MAX] =
            [const { MaybeUninit::uninit() }; UDP_RX_BATCH_MAX];
        let mut msgs: [MaybeUninit<MsghdrX>; UDP_RX_BATCH_MAX] =
            [const { MaybeUninit::uninit() }; UDP_RX_BATCH_MAX];
        let addr_len = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        for i in 0..count {
            iovs[i].write(libc::iovec {
                iov_base: unsafe { base_ptr.add(i * stride) as *mut libc::c_void },
                iov_len: stride,
            });
            let (name_ptr, namelen) = if connected_peer.is_some() {
                (std::ptr::null_mut(), 0)
            } else {
                (addrs[i].as_mut_ptr() as *mut libc::c_void, addr_len)
            };
            msgs[i].write(MsghdrX {
                msg_name: name_ptr,
                msg_namelen: namelen,
                msg_iov: iovs[i].as_mut_ptr(),
                msg_iovlen: 1,
                msg_control: std::ptr::null_mut(),
                msg_controllen: 0,
                msg_flags: 0,
                msg_datalen: 0,
            });
        }
        let fd = socket.as_raw_fd();
        let n = socket.try_io(Interest::READABLE, || {
            let ret = unsafe {
                recvmsg_x(
                    fd,
                    msgs.as_mut_ptr() as *mut MsghdrX,
                    count as libc::c_uint,
                    libc::MSG_DONTWAIT,
                )
            };
            if ret < 0 { Err(io::Error::last_os_error()) } else { Ok(ret as usize) }
        })?;
        let mut saw_trunc = false;
        // Compactly copy each received datagram into `slab` so unread `Bytes` carry zero slack.
        for i in 0..n {
            let hdr = unsafe { msgs[i].assume_init_ref() };
            if (hdr.msg_flags & libc::MSG_TRUNC) != 0 {
                saw_trunc = true;
                continue;
            }
            let datalen = hdr.msg_datalen.min(stride);
            let addr = match connected_peer {
                Some(peer) => Some(peer),
                None => unsafe { sockaddr_to_std(addrs[i].assume_init_ref()) },
            };
            if let Some(src) = addr {
                let start = i * stride;
                let dg = copy_compact(slab, &raw[start..start + datalen]);
                on_datagram(src, dg);
            }
        }
        if saw_trunc {
            rx.ensure_stride(MAX_DATAGRAM_SIZE);
        }
        Ok(n)
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn sendmmsg_linux(
        socket: &UdpSocket,
        peer_sa: &SockAddr,
        is_connected: bool,
        items: &[BatchSendItem<'_>],
    ) -> io::Result<usize> {
        let count = items.len().min(UDP_TX_BATCH_MAX);
        if count == 0 {
            return Ok(0);
        }
        let mut iovs =
            [libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 }; UDP_TX_BATCH_MAX];
        let mut msgs: [libc::mmsghdr; UDP_TX_BATCH_MAX] = unsafe { std::mem::zeroed() };
        let (name_ptr, name_len) = if is_connected {
            (std::ptr::null_mut(), 0)
        } else {
            (peer_sa.as_ptr() as *mut libc::c_void, peer_sa.len())
        };
        for (i, item) in items[..count].iter().enumerate() {
            iovs[i] = libc::iovec {
                iov_base: item.0.as_ptr() as *mut libc::c_void,
                iov_len: item.0.len(),
            };
            msgs[i].msg_hdr.msg_name = name_ptr;
            msgs[i].msg_hdr.msg_namelen = name_len;
            msgs[i].msg_hdr.msg_iov = &mut iovs[i] as *mut libc::iovec;
            msgs[i].msg_hdr.msg_iovlen = 1;
        }
        let fd = socket.as_raw_fd();
        socket.try_io(Interest::WRITABLE, || {
            let ret = unsafe {
                libc::sendmmsg(fd, msgs.as_mut_ptr(), count as libc::c_uint, libc::MSG_DONTWAIT)
            };
            if ret < 0 { Err(io::Error::last_os_error()) } else { Ok(ret as usize) }
        })
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn sendmsg_gso_linux(
        socket: &UdpSocket,
        peer_sa: &SockAddr,
        is_connected: bool,
        run_items: &[BatchSendItem<'_>],
        run: super::GsoRun,
    ) -> io::Result<()> {
        // Linux UAPI: SOL_UDP = 17, UDP_SEGMENT = 103 (kernel >= 4.18).
        const SOL_UDP: libc::c_int = libc::SOL_UDP;
        const UDP_SEGMENT: libc::c_int = 103;

        let mut iovs = [libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 };
            super::UDP_GSO_MAX_SEGMENTS];
        let iov_len = if run.physically_contiguous {
            iovs[0] = libc::iovec {
                iov_base: run_items[0].0.as_ptr() as *mut libc::c_void,
                iov_len: run.total_bytes,
            };
            1
        } else {
            for (slot, item) in iovs[..run_items.len()].iter_mut().zip(run_items.iter()) {
                *slot = libc::iovec {
                    iov_base: item.0.as_ptr() as *mut libc::c_void,
                    iov_len: item.0.len(),
                };
            }
            run_items.len()
        };

        // Properly aligned control buffer for one `u16` `UDP_SEGMENT` cmsg.
        #[repr(C)]
        union CmsgSpace {
            _align: libc::cmsghdr,
            buf: [u8; 64],
        }
        let mut cmsg_space = CmsgSpace { buf: [0u8; 64] };
        let cmsg_space_len =
            unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as libc::c_uint) };
        debug_assert!((cmsg_space_len as usize) <= 64);

        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        if !is_connected {
            msg.msg_name = peer_sa.as_ptr() as *mut libc::c_void;
            msg.msg_namelen = peer_sa.len();
        }
        msg.msg_iov = iovs.as_mut_ptr();
        msg.msg_iovlen = iov_len as _;
        msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() as *mut libc::c_void };
        msg.msg_controllen = cmsg_space_len as _;

        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            debug_assert!(!cmsg.is_null());
            (*cmsg).cmsg_level = SOL_UDP;
            (*cmsg).cmsg_type = UDP_SEGMENT;
            (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<u16>() as libc::c_uint) as _;
            std::ptr::write_unaligned(libc::CMSG_DATA(cmsg) as *mut u16, run.segment_size);
        }

        let fd = socket.as_raw_fd();
        socket.try_io(Interest::WRITABLE, || {
            let ret = unsafe { libc::sendmsg(fd, &msg, libc::MSG_DONTWAIT) };
            if ret < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
        })
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(super) fn try_send_batch_linux(
        socket: &UdpSocket,
        peer_sa: &SockAddr,
        is_connected: bool,
        items: &[BatchSendItem<'_>],
    ) -> io::Result<usize> {
        super::dispatch_batch_with_gso_fallback(
            items,
            &super::UDP_GSO_ENABLED,
            |run_items, run| sendmsg_gso_linux(socket, peer_sa, is_connected, run_items, run),
            |fallback_items| sendmmsg_linux(socket, peer_sa, is_connected, fallback_items),
            super::is_gso_fallback_error,
        )
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(super) fn try_recv_batch_linux(
        socket: &UdpSocket,
        rx: &mut RxSlab,
        connected_peer: Option<SocketAddr>,
        cap: usize,
        mut on_datagram: impl FnMut(SocketAddr, BytesMut),
    ) -> io::Result<usize> {
        let count = cap.min(UDP_RX_BATCH_MAX);
        let (slab, raw, stride) = rx.scratch_mut(count);
        let base_ptr = raw.as_mut_ptr();
        let mut addrs: [MaybeUninit<libc::sockaddr_storage>; UDP_RX_BATCH_MAX] =
            [const { MaybeUninit::uninit() }; UDP_RX_BATCH_MAX];
        let mut iovs: [libc::iovec; UDP_RX_BATCH_MAX] = unsafe { std::mem::zeroed() };
        let mut msgs: [libc::mmsghdr; UDP_RX_BATCH_MAX] = unsafe { std::mem::zeroed() };
        let addr_len = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        for i in 0..count {
            iovs[i] = libc::iovec {
                iov_base: unsafe { base_ptr.add(i * stride) as *mut libc::c_void },
                iov_len: stride,
            };
            if connected_peer.is_none() {
                msgs[i].msg_hdr.msg_name = addrs[i].as_mut_ptr() as *mut libc::c_void;
                msgs[i].msg_hdr.msg_namelen = addr_len;
            }
            msgs[i].msg_hdr.msg_iov = &mut iovs[i] as *mut libc::iovec;
            msgs[i].msg_hdr.msg_iovlen = 1;
        }
        let fd = socket.as_raw_fd();
        let n = socket.try_io(Interest::READABLE, || {
            let ret = unsafe {
                libc::recvmmsg(
                    fd,
                    msgs.as_mut_ptr(),
                    count as libc::c_uint,
                    libc::MSG_DONTWAIT,
                    std::ptr::null_mut(),
                )
            };
            if ret < 0 { Err(io::Error::last_os_error()) } else { Ok(ret as usize) }
        })?;
        let mut saw_trunc = false;
        for i in 0..n {
            if (msgs[i].msg_hdr.msg_flags & libc::MSG_TRUNC) != 0 {
                saw_trunc = true;
                continue;
            }
            let datalen = (msgs[i].msg_len as usize).min(stride);
            let addr = match connected_peer {
                Some(peer) => Some(peer),
                None => unsafe { sockaddr_to_std(addrs[i].assume_init_ref()) },
            };
            if let Some(src) = addr {
                let start = i * stride;
                let dg = copy_compact(slab, &raw[start..start + datalen]);
                on_datagram(src, dg);
            }
        }
        if saw_trunc {
            rx.ensure_stride(MAX_DATAGRAM_SIZE);
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_gso_run_contiguous_equal_and_shorter_tail() {
        // 3 equal 1400B packets + 1 shorter 500B tail + 1 following 1400B packet inside one slab.
        let slab = vec![0x42u8; 1400 * 4 + 500];
        let items = [
            BatchSendItem(&slab[0..1400]),
            BatchSendItem(&slab[1400..2800]),
            BatchSendItem(&slab[2800..4200]),
            BatchSendItem(&slab[4200..4700]),
            BatchSendItem(&slab[4700..6100]),
        ];

        let run0 = plan_gso_run(&items, 0, UDP_GSO_MAX_SEGMENTS, UDP_GSO_MAX_TOTAL_BYTES);
        assert_eq!(run0.start, 0);
        assert_eq!(run0.count, 4);
        assert_eq!(run0.segment_size, 1400);
        assert_eq!(run0.total_bytes, 4700);
        assert!(run0.physically_contiguous);

        // Trailing single packet cannot form a GSO run.
        let run1 = plan_gso_run(&items, 4, UDP_GSO_MAX_SEGMENTS, UDP_GSO_MAX_TOTAL_BYTES);
        assert_eq!(run1.start, 4);
        assert_eq!(run1.count, 1);
        assert_eq!(run1.segment_size, 0);
    }

    #[test]
    fn plan_gso_run_splits_on_longer_packet_and_detects_non_contiguous() {
        let a = vec![1u8; 1000];
        let b = vec![2u8; 1000];
        let c = vec![3u8; 1400];
        let items = [BatchSendItem(&a), BatchSendItem(&b), BatchSendItem(&c)];

        let run = plan_gso_run(&items, 0, UDP_GSO_MAX_SEGMENTS, UDP_GSO_MAX_TOTAL_BYTES);
        assert_eq!(run.count, 2);
        assert_eq!(run.segment_size, 1000);
        assert_eq!(run.total_bytes, 2000);
        // Separate heap allocations are not guaranteed contiguous; verify run still plans 2 segs.
        let expected_contig = (a.as_ptr() as usize).wrapping_add(a.len()) == (b.as_ptr() as usize);
        assert_eq!(run.physically_contiguous, expected_contig);

        // Starting with short packet followed by longer packet -> single non-GSO packet.
        let short_first = [BatchSendItem(&a[..500]), BatchSendItem(&c)];
        let run_short =
            plan_gso_run(&short_first, 0, UDP_GSO_MAX_SEGMENTS, UDP_GSO_MAX_TOTAL_BYTES);
        assert_eq!(run_short.count, 1);
        assert_eq!(run_short.segment_size, 0);
    }

    #[test]
    fn plan_gso_run_enforces_max_segments_and_total_bytes_cap() {
        let slab = vec![0x7fu8; 1472 * 50];
        let items: Vec<BatchSendItem<'_>> =
            (0..50).map(|i| BatchSendItem(&slab[i * 1472..(i + 1) * 1472])).collect();

        // Default cap: UDP_GSO_MAX_SEGMENTS (8 segments, 8 * 1472 = 11776 <= 65487).
        let run = plan_gso_run(&items, 0, UDP_GSO_MAX_SEGMENTS, UDP_GSO_MAX_TOTAL_BYTES);
        assert_eq!(run.count, UDP_GSO_MAX_SEGMENTS);
        assert_eq!(run.segment_size, 1472);
        assert_eq!(run.total_bytes, UDP_GSO_MAX_SEGMENTS * 1472);
        assert!(run.total_bytes <= UDP_GSO_MAX_TOTAL_BYTES);
        assert!(run.physically_contiguous);

        // Explicit 44-segment cap check (still bounded by UDP_GSO_MAX_SEGMENTS).
        let run_clamped = plan_gso_run(&items, 0, 44, UDP_GSO_MAX_TOTAL_BYTES);
        assert_eq!(run_clamped.count, UDP_GSO_MAX_SEGMENTS);

        // Tighter byte cap: 4000 bytes -> max 2 packets of 1472B.
        let run_capped = plan_gso_run(&items, 0, UDP_GSO_MAX_SEGMENTS, 4000);
        assert_eq!(run_capped.count, 2);
        assert_eq!(run_capped.total_bytes, 2944);

        // Jumbo 9180B packets: 65487 / 9180 = 7 segments max (< UDP_GSO_MAX_SEGMENTS).
        let jumbo = vec![0x55u8; 9180 * 10];
        let jumbo_items: Vec<BatchSendItem<'_>> =
            (0..10).map(|i| BatchSendItem(&jumbo[i * 9180..(i + 1) * 9180])).collect();
        let run_jumbo =
            plan_gso_run(&jumbo_items, 0, UDP_GSO_MAX_SEGMENTS, UDP_GSO_MAX_TOTAL_BYTES);
        assert_eq!(run_jumbo.count, 7);
        assert_eq!(run_jumbo.total_bytes, 7 * 9180);
        assert!(run_jumbo.total_bytes <= UDP_GSO_MAX_TOTAL_BYTES);
    }

    #[test]
    fn dispatch_gso_fallback_latches_and_preserves_logical_packet_count() {
        let slab = vec![0x11u8; 1400 * 5];
        let items = [
            BatchSendItem(&slab[0..1400]),
            BatchSendItem(&slab[1400..2800]),
            BatchSendItem(&slab[2800..4200]),
            BatchSendItem(&slab[4200..5600]),
            BatchSendItem(&slab[5600..7000]),
        ];

        let enabled = AtomicBool::new(true);
        let mut gso_calls = 0usize;
        let mut fallback_calls = 0usize;
        let mut fallback_pkts = 0usize;

        // First call: GSO fails with EIO -> disables GSO and resends all 5 via fallback.
        let sent1 = dispatch_batch_with_gso_fallback(
            &items,
            &enabled,
            |_run_items, _run| {
                gso_calls += 1;
                Err(io::Error::from_raw_os_error(libc::EIO))
            },
            |fb_items| {
                fallback_calls += 1;
                fallback_pkts += fb_items.len();
                Ok(fb_items.len())
            },
            |e| e.raw_os_error() == Some(libc::EIO),
        )
        .expect("fallback should succeed");

        assert_eq!(sent1, 5);
        assert_eq!(gso_calls, 1);
        assert_eq!(fallback_calls, 1);
        assert_eq!(fallback_pkts, 5);
        assert!(!enabled.load(Ordering::Relaxed));

        // Second call: GSO is already latched off, goes straight to fallback with 0 GSO calls.
        let sent2 = dispatch_batch_with_gso_fallback(
            &items,
            &enabled,
            |_run_items, _run| {
                gso_calls += 1;
                Ok(())
            },
            |fb_items| {
                fallback_calls += 1;
                fallback_pkts += fb_items.len();
                Ok(fb_items.len())
            },
            |e| e.raw_os_error() == Some(libc::EIO),
        )
        .expect("second call should succeed");

        assert_eq!(sent2, 5);
        assert_eq!(gso_calls, 1);
        assert_eq!(fallback_calls, 2);
        assert_eq!(fallback_pkts, 10);
    }

    #[test]
    fn dispatch_gso_mixed_runs_and_partial_wouldblock_counts_logical_packets() {
        // Layout: [100B (isolated), 1400B, 1400B, 500B (GSO run of 3), 1400B, 1400B (GSO run of 2)]
        let mut slab = Vec::new();
        let r0 = 0..100;
        slab.resize(100, 0);
        let r1 = 100..1500;
        slab.resize(1500, 1);
        let r2 = 1500..2900;
        slab.resize(2900, 2);
        let r3 = 2900..3400;
        slab.resize(3400, 3);
        let r4 = 3400..4800;
        slab.resize(4800, 4);
        let r5 = 4800..6200;
        slab.resize(6200, 5);

        let items = [
            BatchSendItem(&slab[r0]),
            BatchSendItem(&slab[r1]),
            BatchSendItem(&slab[r2]),
            BatchSendItem(&slab[r3]),
            BatchSendItem(&slab[r4]),
            BatchSendItem(&slab[r5]),
        ];

        let enabled = AtomicBool::new(true);
        let mut gso_runs = Vec::new();
        let mut fb_lens = Vec::new();

        // Simulate WouldBlock on the second GSO run: should return 1 + 3 = 4 logical packets sent,
        // without disabling GSO.
        let sent = dispatch_batch_with_gso_fallback(
            &items,
            &enabled,
            |_run_items, run| {
                if gso_runs.is_empty() {
                    gso_runs.push((run.start, run.count, run.segment_size));
                    Ok(())
                } else {
                    Err(io::Error::from(io::ErrorKind::WouldBlock))
                }
            },
            |fb_items| {
                fb_lens.push(fb_items.len());
                Ok(fb_items.len())
            },
            |e| matches!(e.raw_os_error(), Some(libc::EIO | libc::EINVAL)),
        )
        .expect("partial send should return Ok(4)");

        assert_eq!(sent, 4);
        assert_eq!(fb_lens, vec![1]);
        assert_eq!(gso_runs, vec![(1, 3, 1400)]);
        assert!(enabled.load(Ordering::Relaxed));
    }
}
