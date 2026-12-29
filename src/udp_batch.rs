//! Platform-accelerated batch UDP send/recv helpers (`sendmsg_x`/`recvmsg_x` on macOS,
//! `sendmmsg`/`recvmmsg` on Linux, single-datagram fallback elsewhere).

use std::io;
use std::net::SocketAddr;

use bytes::BytesMut;
use socket2::SockAddr;
use tokio::net::UdpSocket;

pub(crate) const UDP_TX_BATCH_MAX: usize = 64;
pub(crate) const UDP_RX_BATCH_MAX: usize = 64;
/// Default per-datagram stride for `recvmmsg`/`recvmsg_x` scratch buffers (covers standard 1500B
/// Internet MTU with headroom; automatically promotes to `MAX_DATAGRAM_SIZE` on Jumbo PMTU).
pub(crate) const RX_DEFAULT_STRIDE: usize = 2048;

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
    pub(super) fn try_send_batch_linux(
        socket: &UdpSocket,
        peer_sa: &SockAddr,
        is_connected: bool,
        items: &[BatchSendItem<'_>],
    ) -> io::Result<usize> {
        let count = items.len().min(UDP_TX_BATCH_MAX);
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
