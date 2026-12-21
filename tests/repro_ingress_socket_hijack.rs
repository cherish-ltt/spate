//! Issue #11 回归测试：双栈连接收到来自另一地址族监听 socket 的非法报文时，
//! 不得切换 ingress socket 或影响后续合法回包。
//!
//! 运行：`cargo test --test repro_ingress_socket_hijack -- --nocapture`
//! 缺陷跟踪：https://github.com/cherish-ltt/spate/issues/11

use std::io;
use std::time::Duration;

use spate_udp::{Endpoint, EndpointConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tokio::time::timeout;

async fn ipv6_supported() -> bool {
    match UdpSocket::bind("[::]:0").await {
        Ok(_) => true,
        Err(e) if e.kind() == io::ErrorKind::AddrNotAvailable => {
            println!("skipping IPv6 test: {e}");
            false
        },
        Err(e) => panic!("unexpected IPv6 bind error: {e}"),
    }
}

#[tokio::test]
async fn invalid_datagram_on_other_family_socket_does_not_hijack_ingress() {
    if !ipv6_supported().await {
        return;
    }
    let cfg = EndpointConfig { log_migrations: false, ..EndpointConfig::default() };
    let server = Endpoint::bind_with_config(["127.0.0.1:0", "[::1]:0"], cfg.clone()).await.unwrap();
    let addrs = server.local_addrs().unwrap();
    let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await.unwrap();
    let cid = 0x601_u64;
    let conn = client.connect(addrs[0], cid).await.unwrap();
    let mut client_stream = conn.open_stream(1).await.unwrap();
    client_stream.write_all(b"before").await.unwrap();
    conn.flush().await.unwrap();

    let srv_conn = timeout(Duration::from_secs(2), server.accept())
        .await
        .expect("accept timed out")
        .expect("connection");
    let mut srv_stream = timeout(Duration::from_secs(2), srv_conn.accept_stream())
        .await
        .expect("accept stream timed out")
        .expect("stream");
    let mut before = [0u8; 6];
    srv_stream.read_exact(&mut before).await.unwrap();
    assert_eq!(&before, b"before");
    let original_peer = srv_conn.peer_addr();

    let raw_v6 = UdpSocket::bind("[::1]:0").await.unwrap();
    let mut malformed = cid.to_be_bytes().to_vec();
    malformed.extend_from_slice(&99u64.to_be_bytes());
    malformed.push(0x99);
    raw_v6.send_to(&malformed, addrs[1]).await.unwrap();
    assert!(
        timeout(Duration::from_millis(100), srv_conn.accept_stream()).await.is_err(),
        "malformed datagram must not create a stream"
    );

    assert_eq!(srv_conn.peer_addr(), original_peer, "invalid datagram must not change peer_addr");

    srv_stream.write_all(b"after").await.unwrap();
    let mut after = [0u8; 5];
    timeout(Duration::from_secs(2), client_stream.read_exact(&mut after))
        .await
        .expect("client reply timed out after malformed cross-socket datagram")
        .unwrap();
    assert_eq!(&after, b"after");
    server.close().await;
}
