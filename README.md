# Slipstream

**Slipstream** 是一个基于 Rust 与 Tokio 的高性能、零拷贝可靠 UDP 流传输库。其核心传输机制主要参考 **QUIC（RFC 9000 / RFC 9002）** 设计，裁剪了 TLS 1.3 握手与 VarInt 变长编码开销，专注于高吞吐低延迟的内部服务通信、RPC、游戏状态同步与可信专线传输。

## 核心特性（参考 QUIC 设计）

- **可靠 UDP 与消除重传歧义**：Packet Number（`PN`）严格单调递增且永不复用，配合 RFC 9002 风格 EWMA RTT/RTO 自适应重传与包序号阈值快速重传。
- **Stream 多路复用（消除队头阻塞）**：单连接内并发多条独立 `Stream`（实现 `tokio::io::AsyncRead` / `AsyncWrite`），单条流乱序仅影响自身重组缓冲区。
- **CID 无状态连接迁移**：基于 64 位 Connection ID（`CID`）路由，客户端切换端口或网络后服务端自动更新对端地址，传输无缝继续。
- **零拷贝与生产级防护**：基于 `bytes::Bytes` / `BytesMut` 手工二进制编解码，提供连接/流并发限额、乱序缓冲区内存配额、空闲超时、`ConnectionClose` 优雅关闭与无锁原子指标 `ConnectionStats`。

## 快速上手

在 `Cargo.toml` 中引入：

```toml
[dependencies]
slipstream = "0.1"
tokio = { version = "1", features = ["full"] }
```

最小客户端 / 服务端示例：

```rust
use slipstream::Endpoint;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let server = Endpoint::bind("127.0.0.1:0").await?;
    let server_addr = server.local_addr()?;

    let srv_task = tokio::spawn(async move {
        let conn = server.accept().await.unwrap();
        let mut stream = conn.accept_stream().await.unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        buf
    });

    let client = Endpoint::bind("127.0.0.1:0").await?;
    let conn = client.connect(server_addr, 1001).await?;
    let mut stream = conn.open_stream(1).await?;
    stream.write_all(b"hello slipstream").await?;
    stream.finish().await?;
    conn.flush().await?;
    conn.close(0, b"done".as_slice()).await?;

    assert_eq!(srv_task.await.unwrap(), b"hello slipstream");
    Ok(())
}
```

## 性能概览（默认 1400 MTU，`64/128` 窗口，macOS 本地回环）

| 场景 | 传输量 | 平均耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| :--- | :--- | :--- | :--- | :--- |
| 无丢包基准 | 50 MiB | 378.37 ms | **132.15 MiB/s** | ~1,109 Mbps |
| `0.1%` 丢包 | 10 MiB | 77.10 ms | **129.70 MiB/s** | ~1,088 Mbps |
| `1%` 丢包 | 10 MiB | 75.81 ms | **131.92 MiB/s** | ~1,107 Mbps |
| `5%` 丢包 | 10 MiB | 78.27 ms | **127.77 MiB/s** | ~1,072 Mbps |
| `10%` 丢包 | 10 MiB | 83.29 ms | **120.06 MiB/s** | ~1,007 Mbps |
| `30%` 丢包 | 10 MiB | 182.95 ms | **54.66 MiB/s** | ~459 Mbps |
| `50%` 丢包 | 5 MiB | 304.99 ms | **16.39 MiB/s** | ~138 Mbps |
| `70%` 丢包 | 1 MiB | 680.71 ms | **1.47 MiB/s** | ~12.3 Mbps |

## 补充文档

- [docs/protocol.md](docs/protocol.md) — 线缆协议格式、帧定义及与 QUIC（RFC 9000）的对照说明
- [docs/architecture.md](docs/architecture.md) — 并发架构、可靠性状态机与连接迁移流程
- [docs/production-guide.md](docs/production-guide.md) — 生产配置项、DoS 资源限额、监控指标与系统调优
- [docs/benchmarks.md](docs/benchmarks.md) — 基准测试复现方法、全量实测数据与调优演进
