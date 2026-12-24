<div align="center">
<img src="docs/logo.png" alt="Spate logo" width="280"/>
<p>
  <a href="https://github.com/cherish-ltt/spate/actions/workflows/rust-ci.yml">
    <img src="https://img.shields.io/github/actions/workflow/status/cherish-ltt/spate/rust-ci.yml?branch=main" alt="Build Status"/>
  </a>
  <a href="https://crates.io/crates/spate-udp">
    <img src="https://img.shields.io/crates/v/spate-udp.svg" alt="crates.io version"/>
  </a>
  <a href="https://docs.rs/spate-udp">
    <img src="https://docs.rs/spate-udp/badge.svg" alt="documentation"/>
  </a>
  <a href="https://github.com/cherish-ltt/lynn_tcp/blob/main/LICENSE-MIT">
    <img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg" alt="license: MIT OR Apache-2.0"/>
  </a>
  <a href="https://www.rust-lang.org">
    <img src="https://img.shields.io/badge/rust-1.100.1+-orange.svg" alt="rust version"/>
  </a>
</p>
</div>

# Spate

**Spate** 是一个基于 Rust 与 Tokio 的高性能、零拷贝可靠 UDP 流传输库。其核心传输机制主要参考 **QUIC（RFC 9000 / RFC 9002）** 设计，裁剪了 TLS 1.3 握手与 VarInt 变长编码开销，专注于高吞吐低延迟的内部服务通信、RPC、游戏状态同步与可信专线传输。

## 核心特性（参考 QUIC 设计）

- **可靠 UDP 与消除重传歧义**：Packet Number（`PN`）严格单调递增且永不复用，配合 RFC 9002 风格 EWMA RTT/RTO 自适应重传（默认激进 `rto = 70ms`，允许以更多流量换取更快恢复）、时间阈值丢包检测与包序号阈值快速重传。
- **Stream 多路复用（消除队头阻塞）**：单连接内并发多条独立 `Stream`（实现 `tokio::io::AsyncRead` / `AsyncWrite`），单条流乱序仅影响自身重组缓冲区；乱序缓冲使用 `BTreeMap<u64, Bytes>` 零拷贝存储。
- **Connected UDP 快速路径**：客户端单对端首次 `connect()` 后自动关联对应监听地址族的 `UdpSocket::connect()`，通过 `try_send` / `recv_buf` 跳过逐包内核路由查找；服务端保持无连接收发以支持多客户端与连接迁移。
- **IPv4 / IPv6 双栈统一监听**：单个 `Endpoint` 可同时监听一个 IPv4 与一个 IPv6 地址（如 `Endpoint::bind(["127.0.0.1:0", "[::1]:0"])`），共用连接表、`accept` 队列与限额；IPv6 监听强制 `IPV6_V6ONLY=1`，回包走收到报文的 ingress socket，支持跨地址族迁移。详见 [docs/production-guide.md](docs/production-guide.md)。
- **RFC 8899 DPLPMTUD**：基于标准 `Stream` 帧探测路径 MTU，默认 `1337B` 安全起步，路径支持时自动升至 `4096 / 9181B`；普通数据帧严格不超过当前安全分片，探测失败按已确认包数指数退避并拆片回退，连接迁移时重置。
- **高丢包快恢复**：动态惰性 PTO 定时器、约 `2×RTT` 的 Tail Loss Probe、冗余 ACK 历史、非拥塞随机丢包下温和收敛 `cwnd` 与尾部冗余；单连接在途字节上限 `max_inflight_bytes` 默认 `None`（随动态发送缓冲自动弹性突破，亦可显式设硬封顶）。
- **CID 无状态连接迁移**：基于 64 位 Connection ID（`CID`）路由，客户端切换端口或网络后服务端自动更新对端地址与 ingress socket，传输无缝继续。
- **全局动态弹性流控与内存有界**：`global_buffer_bytes`（默认 `256 MiB`）按 `send_budget_ratio`（默认 `50%`）拆分为发送池与接收池，多连接按活跃连接数满额均分，单连接最高占单向池 `single_conn_budget_ratio`（默认 `60%`，保留 `40%` 突发热备）；每连接 `max_send_buffer_bytes` / `max_conn_recv_bytes` / `max_inflight_bytes` 默认均为 `None`（收发双向从 `2 MiB` 起步按真实吞吐快扩慢缩，单连接/单流在低并发下可自动突破至池子 `60%` 上限，慢连接自动压在 `2 MiB` 且连续低利用温和折半回落，保底 `64 KiB`；需要强控单连接上限时可显式传 `Some(...)`）。连接内每流按活跃流数均分连接预算与接收窗口（发送流保底 `16 KiB`，接收流保底 `64 KiB`，单条活跃流独享连接 `100%`）。失活宽限期随链路 RTT 自适应（`max(10ms, 2×srtt)`，上限 `1.5s`）；配合可靠 `MaxStreamData`/`MaxData`/`StopSending` 控制帧与 `WindowProbe` 零窗口探测，超窗帧严格丢弃且不回 ACK，由发送端可靠重传恢复。配合 `max_accept_backlog`（默认 `1024`）、`max_connections = 1024` 与 `max_concurrent_streams`（默认 `256`），避免慢消费者或无人 `accept` 时内存无界增长。线协议扩展不兼容旧版对端。
- **零拷贝与生产级防护**：基于 `bytes::Bytes` / `BytesMut` 手工二进制编解码，提供连接/流并发限额、动态接收窗口与发送预算、空闲超时、`ConnectionClose` 优雅关闭与无锁原子指标 `ConnectionStats` / `EndpointStats`；超窗帧丢弃且不回 ACK，由发送端可靠重传恢复。

## 构建与运行

```bash
cargo build
cargo test
cargo test --test blackbox_rtt_test -- --nocapture
cargo bench --bench spate_bench
```

## 快速上手

在 `Cargo.toml` 中引入：

```toml
[dependencies]
spate-udp = "0.2"
tokio = { version = "1", features = ["full"] }
```

最小客户端 / 服务端示例：

```rust
use spate_udp::Endpoint;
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
    stream.write_all(b"hello spate").await?;
    stream.finish().await?;
    conn.flush().await?;
    conn.close(0, b"done".as_slice()).await?;

    assert_eq!(srv_task.await.unwrap(), b"hello spate");
    Ok(())
}
```

## 性能概览（10–700ms RTT 延迟代理实测，Apple M1 Pro macOS）

性能验收与后续更新以带 RTT 的实测结果为主。以下为当前默认配置（`max_chunk_size = 1337` + RFC 8899 DPLPMTUD、按字节拥塞窗口 `initial_cwnd_bytes = 128 KiB` / `min_cwnd_bytes = 16 KiB` + 轻量 `BytePacer`、`global_buffer_bytes = 256 MiB` 按 `50%` 拆分为发送/接收池、单连 `60%` 封顶、每连接收发与在途预算默认 `None` 从 `2 MiB` 起步双向按需自扩）的 release 基准实测（每档 10 samples，本地保序 FIFO UDP 延迟代理按 `RTT / 2` 双向注入；详见 [docs/benchmarks.md](docs/benchmarks.md) 第 10–11 节）：

| RTT | `spate_rtt_latency` 中位耗时（3×1KB 回显） | `spate_rtt_throughput` 中位耗时（128 KiB 单向） | `spate_rtt_throughput` 吞吐 |
| ---: | ---: | ---: | ---: |
| 10ms | 16.21 ms | 37.65 ms | 3.32 MiB/s |
| 50ms | 58.33 ms | 123.11 ms | 1.02 MiB/s |
| 100ms | 108.74 ms | 224.93 ms | 569.1 KiB/s |
| 200ms | 206.97 ms | 438.74 ms | 291.7 KiB/s |
| 300ms | 308.70 ms | 646.28 ms | 198.1 KiB/s |
| 400ms | 407.41 ms | 862.70 ms | 148.4 KiB/s |
| 500ms | 508.40 ms | 1.0683 s | 119.8 KiB/s |
| 600ms | 609.76 ms | 1.2801 s | 100.0 KiB/s |
| 700ms | 709.38 ms | 1.4884 s | 86.0 KiB/s |

大载荷与公网 1500B MTU 持续传输实测（同机默认配置）：

| 场景 | 中位耗时 | 吞吐量 | 备注 |
| :--- | ---: | ---: | :--- |
| 公网 1500B MTU（`1472B` UDP 载荷）4 MiB @ 50ms RTT | 410.53 ms | **9.74 MiB/s** | `spate_rtt_internet_mtu_throughput`（10 samples） |
| 公网 1500B MTU（`1472B` UDP 载荷）4 MiB @ 100ms RTT | 762.66 ms | **5.24 MiB/s** | 10 次连续实测重传率 `0.54%–4.36%`（中位 `0.66%`） |
| 单客户端单流 16 MiB @ 50ms RTT（默认弹性池） | ~540–590 ms | **27.07–29.79 MiB/s** | `cwnd_bytes` 自动扩至 `5.9–8.4 MiB`，突破旧 `2 MiB` 上限 |

> 注：RTT 基准每次迭代包含本地端点创建/关闭与 PMTU 状态推进，不等同于真实公网表现；高 RTT 吞吐档受本地调度与初始重传随机性影响，单次运行间存在一定波动。完整方法、Linux（OrbStack）公网 MTU 对照、多路复用、每连接内存与全量回归数据见 [docs/benchmarks.md](docs/benchmarks.md)。

<details>
<summary>0 RTT 本地回环吞吐（历史参考，非主要验收）</summary>

历史默认配置（`max_chunk_size = 1337` + RFC 8899 DPLPMTUD，`64/256` 窗口）在 Apple M1 Pro macOS 本地回环的 release 基准实测（测试时系统负载偏高，丢包档波动较大，仅作参考）：

| 场景 | 传输量 | 平均耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| :--- | :--- | :--- | :--- | :--- |
| 无丢包基准 | 50 MiB | 35.21 ms | **1,419.8 MiB/s (`1.39 GiB/s`)** | ~11,358 Mbps |
| `0.1%` 丢包 | 10 MiB | 7.62 ms | **1,312.7 MiB/s (`1.28 GiB/s`)** | ~10,502 Mbps |
| `1%` 丢包 | 10 MiB | 8.16 ms | **1,225.9 MiB/s (`1.20 GiB/s`)** | ~9,807 Mbps |
| `5%` 丢包 | 10 MiB | 9.67 ms | **1,034.3 MiB/s (`1.01 GiB/s`)** | ~8,274 Mbps |
| `10%` 丢包 | 10 MiB | 13.25 ms | **754.9 MiB/s** | ~6,039 Mbps |
| `30%` 丢包 | 10 MiB | 25.12 ms | **398.1 MiB/s** | ~3,185 Mbps |
| `50%` 丢包 | 5 MiB | 18.01 ms | **277.7 MiB/s** | ~2,222 Mbps |
| `70%` 丢包 | 1 MiB | 24.32 ms | **41.1 MiB/s** | ~329 Mbps |

</details>

## 补充文档

- [docs/protocol.md](docs/protocol.md) — 线缆协议格式、帧定义及与 QUIC（RFC 9000）的对照说明
- [docs/architecture.md](docs/architecture.md) — 并发架构、可靠性状态机与连接迁移流程
- [docs/production-guide.md](docs/production-guide.md) — 生产配置项、DoS 资源限额、监控指标与系统调优
- [docs/benchmarks.md](docs/benchmarks.md) — 基准测试复现方法、全量实测数据与调优演进
- [docs/blackbox-testing.md](docs/blackbox-testing.md) — 黑盒测试覆盖矩阵、缺陷复现与限时阶梯压测实测

<details>
<summary>版本更新日志</summary>

- [docs/update/unreleased.md](docs/update/unreleased.md) — 未发布改动记录
- [docs/update/v0.2.2026122315.md](docs/update/v0.2.2026122315.md) — 版本更新日志与发版说明（`v0.2.2026122315`）
- [docs/update/v0.2.2026122208.md](docs/update/v0.2.2026122208.md) — 版本更新日志与发版说明（`v0.2.2026122208`）
- [docs/update/v0.2.202612220710.md](docs/update/v0.2.202612220710.md) — 版本更新日志与发版说明（`v0.2.202612220710`）
- [docs/update/v0.2.2026122207.md](docs/update/v0.2.2026122207.md) — 版本更新日志与发版说明（`v0.2.2026122207`）
- [docs/update/v0.1.2026122109.md](docs/update/v0.1.2026122109.md) — 版本更新日志与发版说明（`v0.1.2026122109`）
- [docs/update/v0.1.2026122000.md](docs/update/v0.1.2026122000.md) — 版本更新日志与发版说明（`v0.1.2026122000`）
- [docs/update/v0.1.2026121818.md](docs/update/v0.1.2026121818.md) — 版本更新日志与发版说明（`v0.1.2026121818`）
- [docs/update/v0.1.2026121809.md](docs/update/v0.1.2026121809.md) — 版本更新日志与发版说明（`v0.1.2026121809`）
- [docs/update/v0.1.2026121723.md](docs/update/v0.1.2026121723.md) — 版本更新日志与发版说明（`v0.1.2026121723`）

</details>

## 贡献指南

请遵循 [AGENTS.md](AGENTS.md) 中的开发规范、提交格式与验证流程。

## 许可证

本项目采用 [MIT](LICENSE-MIT) 或 [Apache-2.0](LICENSE-APACHE) 双重许可证授权。

------

<div align="center">
  <p>Built with ❤️ by the Spate team</p>
</div>