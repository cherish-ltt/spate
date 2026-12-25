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
    <img src="https://img.shields.io/badge/rust-1.101.0+-orange.svg" alt="Rust 1.101.0+"/>
  </a>
</p>
</div>

# Spate

**Spate** 是一个基于 Rust 与 Tokio 的高性能、零拷贝可靠 UDP 流传输库。其核心传输机制主要参考 **QUIC（RFC 9000 / RFC 9002）** 设计，裁剪了 TLS 1.3 握手与 VarInt 变长编码开销，专注于高吞吐低延迟的内部服务通信、RPC、游戏状态同步与可信专线传输。

## 核心特性（参考 QUIC 设计）

- **可靠 UDP 与消除重传歧义**：Packet Number（`PN`）严格单调递增且永不复用，配合 RFC 9002 风格 EWMA RTT/RTO 自适应重传（默认激进 `rto = 70ms`，允许以更多流量换取更快恢复）、时间阈值丢包检测与包序号阈值快速重传。
- **Stream 多路复用与全双工读写**：单连接内并发多条独立 `Stream`（实现 `tokio::io::AsyncRead` / `AsyncWrite`），乱序只影响本流的 `BTreeMap<u64, Bytes>` 重组缓冲。`let (recv, send) = stream.into_split();` 可将同一条流的读写交给不同任务，无需额外的互斥锁；[关闭语义](docs/architecture.md)按方向独立。
- **Connected UDP 快速路径**：客户端单对端首次 `connect()` 后自动关联对应监听地址族的 `UdpSocket::connect()`，通过 `try_send` / `recv_buf` 跳过逐包内核路由查找；服务端保持无连接收发以支持多客户端与连接迁移。
- **IPv4 / IPv6 双栈统一监听**：单个 `Endpoint` 可同时监听一个 IPv4 与一个 IPv6 地址（如 `Endpoint::bind(["127.0.0.1:0", "[::1]:0"])`），共用连接表、`accept` 队列与限额；IPv6 监听强制 `IPV6_V6ONLY=1`，回包走收到报文的 ingress socket，支持跨地址族迁移。详见 [docs/production-guide.md](docs/production-guide.md)。
- **RFC 8899 DPLPMTUD**：基于标准 `Stream` 帧探测路径 MTU，默认 `1337B` 安全起步，路径支持时自动升至 `4096 / 9181B`；普通数据帧严格不超过当前安全分片，探测失败按已确认包数指数退避并拆片回退，连接迁移时重置。
- **高丢包快恢复**：动态惰性 PTO 定时器、约 `2×RTT` 的 Tail Loss Probe、冗余 ACK 历史、非拥塞随机丢包下温和收敛 `cwnd` 与尾部冗余；单连接在途字节上限 `max_inflight_bytes` 默认 `None`（随动态发送缓冲自动弹性突破，亦可显式设硬封顶）。
- **CID 无状态连接迁移**：基于 64 位 Connection ID（`CID`）路由，客户端切换端口或网络后服务端自动更新对端地址与 ingress socket，传输无缝继续。
- **空闲保活与关闭通知**：`keep_alive_interval` 默认关闭，单端开启即可复用 `v0.3.x` 的 `MaxData` 探测对端。多个任务可用 `conn.closed().await` 等待关闭，或用 `conn.close_reason()` 查询首次关闭原因。见[配置与诊断示例](docs/production-guide.md#空闲保活与关闭诊断)。
- **全局动态弹性流控与内存有界**：`global_buffer_bytes`（默认 `256 MiB`）按 `send_budget_ratio`（默认 `50%`）拆分为发送池与接收池，多连接按活跃连接数满额均分，单连接最高占单向池 `single_conn_budget_ratio`（默认 `60%`，保留 `40%` 突发热备）；每连接 `max_send_buffer_bytes` / `max_conn_recv_bytes` / `max_inflight_bytes` 默认均为 `None`（收发双向从 `2 MiB` 起步按真实吞吐快扩慢缩，单连接/单流在低并发下可自动突破至池子 `60%` 上限，慢连接自动压在 `2 MiB` 且连续低利用温和折半回落，保底 `64 KiB`；需要强控单连接上限时可显式传 `Some(...)`）。连接内每流按活跃流数均分连接预算与接收窗口（发送流保底 `16 KiB`，接收流保底 `64 KiB`，单条活跃流独享连接 `100%`）。失活宽限期随链路 RTT 自适应（`max(10ms, 2×srtt)`，上限 `1.5s`）；配合可靠 `MaxStreamData`/`MaxData`/`StopSending` 控制帧与 `WindowProbe` 零窗口探测，超窗帧严格丢弃且不回 ACK，由发送端可靠重传恢复。配合 `max_accept_backlog`（默认 `1024`）、`max_connections = 1024` 与 `max_concurrent_streams`（默认 `256`），避免慢消费者或无人 `accept` 时内存无界增长。要求对端支持上述流控帧。
- **零拷贝与生产级防护**：基于 `bytes::Bytes` / `BytesMut` 手工二进制编解码，提供连接/流并发限额、动态接收窗口与发送预算、空闲超时和 `ConnectionClose` 优雅关闭；超窗帧丢弃且不回 ACK，由发送端可靠重传恢复。
- **[无锁遥测](docs/production-guide.md#3-实时遥测)**：`ConnectionStats` 可查看活跃流数、在途字节、当前分块上限和最小 RTT；`EndpointStats` 可查看入站连接准入数与因容量不足被拒的尝试次数。

## 构建与运行

当前源码最低支持 Rust `1.101.0`（edition 2024）。仓库通过 `rust-toolchain.toml` 固定该版本，与 CI 和发布工作流一致。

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
spate-udp = "0.3"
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

## 性能概览（10–300ms RTT 延迟代理实测，Apple M1 Pro macOS）

性能验收与后续更新以带 RTT 的实测结果为主（统一覆盖 `10 / 50 / 100 / 200 / 300ms`）。下表为 macOS 既有实测，Rust `1.101.0` 的隔离 Linux 对照见[工具链与函数级优化评估](docs/benchmarks.md#28-rust-工具链与函数级优化)。保活默认关闭时，Linux 10ms、16 MiB 大流的独占复测耗时中位数变化为 +1.29%；初测波动及复核口径见[基准报告 §2.5](docs/benchmarks.md#25-连接保活与关闭通知对照)。测试使用默认配置和 release 构建，每档取 10 个样本，由本地保序 FIFO UDP 延迟代理按 `RTT / 2` 双向注入延迟。

### 大载荷持续传输（`spate_rtt_large_throughput`，16 MiB 单流，公网 1500B MTU / `1472B` UDP 载荷）

| RTT | 中位耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| ---: | ---: | ---: | ---: |
| 10ms | 246.75 ms | **64.84 MiB/s** | ~519 Mbps |
| 50ms | 629.54 ms | **25.42 MiB/s** | ~203 Mbps |
| 100ms | 1.2120 s | **13.20 MiB/s** | ~106 Mbps |
| 200ms | 2.3365 s | **6.85 MiB/s** | ~54.8 Mbps |
| 300ms | 3.4471 s | **4.64 MiB/s** | ~37.1 Mbps |

### 短流延迟与冷启动吞吐（`spate_rtt_latency` / `spate_rtt_throughput`）

| RTT | `spate_rtt_latency` 中位耗时（3×1KB 回显） | `spate_rtt_throughput` 中位耗时（128 KiB 单向） | `spate_rtt_throughput` 吞吐 |
| ---: | ---: | ---: | ---: |
| 10ms | 17.47 ms | 39.04 ms | 3.20 MiB/s |
| 50ms | 61.68 ms | 123.62 ms | 1.01 MiB/s |
| 100ms | 107.81 ms | 232.55 ms | 550.4 KiB/s |
| 200ms | 207.98 ms | 439.28 ms | 291.4 KiB/s |
| 300ms | 309.20 ms | 649.61 ms | 197.0 KiB/s |

> 注：每次基准迭代均包含本地端点创建/关闭与冷启动慢开始，不等同于真实公网表现；短流 `128 KiB` 耗时受冷连接 `~2×RTT` 物理下限约束，弹性扩容收益主要体现在 `16 MiB` 大载荷持续传输组。完整方法、Linux（OrbStack）公网 MTU 对照、每连接内存与全量测试覆盖矩阵见 [docs/benchmarks.md](docs/benchmarks.md)。

<details>
<summary>0 RTT 本地回环吞吐（参考，非主要验收）</summary>

当前默认配置（`max_chunk_size = 1337` + RFC 8899 DPLPMTUD、按字节拥塞窗口 + 全局动态弹性池）在 Apple M1 Pro macOS 本地回环的 release 基准实测（10 samples，仅作参考）：

| 场景 | 传输量 | 中位耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| :--- | :--- | :--- | :--- | :--- |
| 无丢包基准 | 50 MiB | 24.49 ms | **2,041.3 MiB/s (`1.99 GiB/s`)** | ~16,331 Mbps |
| `0.1%` 丢包 | 10 MiB | 5.85 ms | **1,708.5 MiB/s (`1.67 GiB/s`)** | ~13,668 Mbps |
| `1%` 丢包 | 10 MiB | 6.34 ms | **1,577.8 MiB/s (`1.54 GiB/s`)** | ~12,622 Mbps |
| `5%` 丢包 | 10 MiB | 7.30 ms | **1,369.6 MiB/s (`1.34 GiB/s`)** | ~10,957 Mbps |
| `10%` 丢包 | 10 MiB | 8.20 ms | **1,219.7 MiB/s (`1.19 GiB/s`)** | ~9,757 Mbps |
| `30%` 丢包 | 10 MiB | 12.30 ms | **813.2 MiB/s** | ~6,505 Mbps |
| `50%` 丢包 | 10 MiB | 12.22 ms | **818.2 MiB/s** | ~6,546 Mbps |
| `70%` 丢包 | 10 MiB | 16.70 ms | **599.0 MiB/s** | ~4,792 Mbps |

</details>

## 补充文档

- [docs/protocol.md](docs/protocol.md) — 线缆协议格式、帧定义及与 QUIC（RFC 9000）的对照说明
- [docs/architecture.md](docs/architecture.md) — 并发架构、连接模块分工、可靠性状态机与连接迁移流程
- [docs/production-guide.md](docs/production-guide.md) — 生产配置项、DoS 资源限额、监控指标与系统调优
- [docs/benchmarks.md](docs/benchmarks.md) — 基准测试复现方法、全量实测数据与调优演进
- [docs/blackbox-testing.md](docs/blackbox-testing.md) — 黑盒测试覆盖矩阵、缺陷复现与限时阶梯压测实测

<details>
<summary>版本更新日志</summary>

- [docs/update/unreleased.md](docs/update/unreleased.md) — 未发布改动记录
- [docs/update/v0.3.2026122406.md](docs/update/v0.3.2026122406.md) — 版本更新日志与发版说明（`v0.3.2026122406`）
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