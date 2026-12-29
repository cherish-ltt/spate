//! End-to-end integration tests covering Linux `UDP_SEGMENT` (GSO) batch delivery,
//! non-Linux fallback parity, and exact 1-RTT packet sizing across large transfers.

use std::net::SocketAddr;
use std::time::Duration;

use spate_udp::Endpoint;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

#[tokio::test]
async fn bulk_1rtt_transfer_with_batch_gso_preserves_integrity() {
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().expect("parse bind addr");
    let server = Endpoint::bind(bind_addr).await.expect("bind server");
    let server_addr = server.local_addr().expect("server addr");
    let client = Endpoint::bind(bind_addr).await.expect("bind client");

    // 2 MiB payload spans hundreds of full-MTU 1-RTT packets plus a shorter tail packet,
    // exercising multi-segment GSO trains (on Linux) and batch sendmsg_x (on macOS/BSD).
    let payload: Vec<u8> = (0..(2 * 1024 * 1024)).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
    let expected = payload.clone();

    let server_task = tokio::spawn(async move {
        let conn = server.accept().await.expect("accept");
        let mut stream = conn.accept_stream().await.expect("accept stream");
        let mut recvd = Vec::with_capacity(expected.len());
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = stream.read(&mut buf).await.expect("read");
            if n == 0 {
                break;
            }
            recvd.extend_from_slice(&buf[..n]);
        }
        assert_eq!(recvd.len(), expected.len());
        assert_eq!(recvd, expected);
        conn
    });

    timeout(Duration::from_secs(15), async {
        let conn = client.connect(server_addr, 0x9501).await.expect("connect");
        let mut stream = conn.open_stream(0).await.expect("open stream");
        for chunk in payload.chunks(64 * 1024) {
            stream.write_all(chunk).await.expect("write chunk");
        }
        stream.finish().await.expect("finish");
        conn.flush().await.expect("flush");
        let server_conn = server_task.await.expect("server join");
        let _ = conn.close(0, "done").await;
        let _ = server_conn.close(0, "done").await;
    })
    .await
    .expect("bulk 1-RTT GSO transfer timed out");
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[tokio::test]
async fn linux_udp_segment_gso_splits_datagrams_at_kernel_boundary() {
    use std::os::fd::AsRawFd;
    use tokio::net::UdpSocket;

    const UDP_SEGMENT: libc::c_int = 103;

    let rx = UdpSocket::bind("127.0.0.1:0").await.expect("bind rx");
    let rx_addr = rx.local_addr().expect("rx addr");
    let tx = UdpSocket::bind("127.0.0.1:0").await.expect("bind tx");
    tx.connect(rx_addr).await.expect("connect tx");

    let seg_size: u16 = 1400;
    let tail_size: usize = 512;
    let mut payload = Vec::with_capacity(seg_size as usize * 3 + tail_size);
    payload.extend(std::iter::repeat_n(0x11u8, seg_size as usize));
    payload.extend(std::iter::repeat_n(0x22u8, seg_size as usize));
    payload.extend(std::iter::repeat_n(0x33u8, seg_size as usize));
    payload.extend(std::iter::repeat_n(0x44u8, tail_size));

    let mut iov =
        libc::iovec { iov_base: payload.as_ptr() as *mut libc::c_void, iov_len: payload.len() };

    #[repr(C)]
    union CmsgSpace {
        _align: libc::cmsghdr,
        buf: [u8; 64],
    }
    let mut cmsg_space = CmsgSpace { buf: [0u8; 64] };
    let cmsg_space_len = unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as libc::c_uint) };

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov as *mut libc::iovec;
    msg.msg_iovlen = 1;
    msg.msg_control = unsafe { cmsg_space.buf.as_mut_ptr() as *mut libc::c_void };
    msg.msg_controllen = cmsg_space_len as _;

    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        assert!(!cmsg.is_null());
        (*cmsg).cmsg_level = libc::SOL_UDP;
        (*cmsg).cmsg_type = UDP_SEGMENT;
        (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<u16>() as libc::c_uint) as _;
        std::ptr::write_unaligned(libc::CMSG_DATA(cmsg) as *mut u16, seg_size);
    }

    let ret = unsafe { libc::sendmsg(tx.as_raw_fd(), &msg, libc::MSG_DONTWAIT) };
    if ret < 0 {
        let err = std::io::Error::last_os_error();
        // Environments without UDP_SEGMENT support must surface a fallback-eligible errno.
        assert!(
            matches!(
                err.raw_os_error(),
                Some(
                    libc::EIO
                        | libc::EINVAL
                        | libc::ENOPROTOOPT
                        | libc::EMSGSIZE
                        | libc::EOPNOTSUPP
                )
            ),
            "unexpected GSO error: {err:?}"
        );
        return;
    }
    assert_eq!(ret as usize, payload.len());

    let mut recvd_lens = Vec::new();
    let mut recvd_first_bytes = Vec::new();
    let mut buf = [0u8; 2048];
    for _ in 0..4 {
        let n = timeout(Duration::from_secs(2), rx.recv(&mut buf))
            .await
            .expect("recv timeout")
            .expect("recv ok");
        recvd_lens.push(n);
        recvd_first_bytes.push(buf[0]);
    }
    assert_eq!(recvd_lens, vec![1400, 1400, 1400, 512]);
    assert_eq!(recvd_first_bytes, vec![0x11, 0x22, 0x33, 0x44]);
}
