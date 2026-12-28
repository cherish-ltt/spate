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
  <a href="https://github.com/cherish-ltt/spate/blob/main/LICENSE-MIT">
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

- **可靠 UDP 与精准丢包恢复**：Packet Number（`PN`）严格单调递增且永不复用，配合混合 Range + 128-bit Bitmap 非破坏性 ACK、RFC 9002 §5.3 去噪 RTT 采样、RACK-TLP 与 Spurious Loss 自适应乱序容忍及重传 Pacing 化，消除重传歧义与伪重传放大。
- **Stream 多路复用与全双工读写**：单连接内并发多条独立 `Stream`（实现 `tokio::io::AsyncRead` / `AsyncWrite`），乱序仅影响本流重组缓冲。`let (recv, send) = stream.into_split();` 可将同一条流的读写交给不同任务，无需额外互斥锁，[关闭语义](docs/architecture.md)按方向独立。
- **Connected UDP 快速路径与按 CID 聚批路由**：客户端单对端首次 `connect()` 后自动启用对应地址族的 `UdpSocket::connect()` 快速收发；服务端由 `DemuxRouter` 按 `CID` 聚批路由，配合跨平台批量 UDP 收发降低多连接唤醒与锁竞争。
- **IPv4 / IPv6 双栈统一监听**：单个 `Endpoint` 可同时监听一个 IPv4 与一个 IPv6 地址（如 `Endpoint::bind(["127.0.0.1:0", "[::1]:0"])`），共用连接表、`accept` 队列与限额；IPv6 强制 `IPV6_V6ONLY=1`，回包走 ingress socket，支持跨地址族迁移。详见 [docs/production-guide.md](docs/production-guide.md#双栈监听ipv4--ipv6)。
- **DF 位隔离 + 独立 DPLPMTUD**：UDP Socket 自动设置 DF 位防止路径分片雪崩；默认 `1337B` 起步，通过独立非业务 `Frame::PmtuProbe` 试探路径 MTU（公网 1500B 自动升至 `1437B` / 隧道兜底 `1417B`，巨帧路径支持 `4096 / 9181B`），探测丢包不污染业务拥塞状态，迁移时重置。
- **BBRv2 拥塞控制、统一 `BytePacer` 与可选有界 XOR FEC**：BBRv2 带宽-延迟积拥塞控制兼顾广域网随机丢包抗萎缩与浅队列尾丢保护，配合统一 `BytePacer` 平滑发包；内置内存严格有界的系统码 XOR FEC（`EndpointConfig::fec_mode`），默认 `FecMode::Off`（零冗余），支持按需开启 `Adaptive` / `TailOnly`。
- **CID 无状态连接迁移**：基于 64 位 Connection ID（`CID`）路由，客户端切换端口或网络后服务端自动更新对端地址与 ingress socket，传输无缝继续。
- **空闲保活与关闭通知**：`keep_alive_interval` 默认关闭，单端开启即可复用可靠 `MaxData` 探测对端；支持多任务等待 `conn.closed().await` 或通过 `conn.close_reason()` 查询首次关闭原因。见[配置与诊断示例](docs/production-guide.md#空闲保活与关闭诊断)。
- **全局动态弹性流控与内存有界**：全局收发缓冲池（默认 `256 MiB`）内置 Light/Heavy 两级防饥饿核算与双向自适应窗口（`AutoTuneWindow`），低并发自动弹性扩窗、高并发平滑回落，发送侧支持非连续 SACK 即时释放预算，配合连接数、并发流数与 `accept` 队列限额确保内存严格有界。详见 [docs/architecture.md](docs/architecture.md) 与 [docs/production-guide.md](docs/production-guide.md)。
- **零拷贝与[无锁遥测](docs/production-guide.md#3-实时遥测)**：基于 `bytes::Bytes` / `BytesMut` 手工二进制编解码；`ConnectionStats` 与 `EndpointStats` 无锁暴露活跃流、在途字节、PMTU、RTT、假重传、FEC 及连接准入/拒绝统计。

## 构建与运行

当前源码最低支持 Rust `1.101.0`（edition 2024）。仓库通过 `rust-toolchain.toml` 固定该版本，与 CI 和发布工作流一致。

> **协议兼容性提示**：`v0.4.x` 线协议（`Frame::Ack`、`Frame::PmtuProbe`、`Frame::FecParity`）不与 `v0.3.x` 互通，升级时请双端同步更新，详见 [docs/protocol.md](docs/protocol.md) 与 [docs/update/v0.4.2026122706.md](docs/update/v0.4.2026122706.md#1-升级与兼容性)。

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
spate-udp = "0.4"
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

## 性能概览（10–300ms RTT，隔离 Linux 实测）

以下数据在 Apple M1 Pro 上的 OrbStack Debian 13（arm64、4 vCPU、独立网络命名空间）中实测，Rust `1.101.0`，默认配置（BBRv2 + 统一 Pacing + 非连续 SACK + Light/Heavy 弹性池 + `FecMode::Off`）。

### 广域网弱网 `tc netem` 实测摘要（MTU 1500B，3 轮中位数）

独立 `ip netns` + veth `MTU = 1500B` 不可分片路径 + 双向 `tc netem` 限速，全量 SHA-256 校验通过：

| 链路标尺与场景 | Goodput / 延迟 | 重传率 / 丢包比 | 双向字节放大 / 备注 |
| :--- | ---: | :--- | :--- |
| 100 Mbps 12 档矩阵 GeoMean（100–200ms × 1%–20%） | **9.211 MiB/s**（77.27 Mbps） | 均值 `9.33%`（全 12 档 `0.99x–1.02x`） | `1.147x`，全 12 档稳升 `1437B` MTU |
| 500 Mbps `100ms / 0%` 与 `5%` 丢包（`lim=50000`） | **51.17 / 48.93 MiB/s** | `0.00%` / `5.01%`（`1.00x`） | `1.025x` / `1.085x`，单 Endpoint 4 连接聚合 **51.31 MiB/s** |
| 100 Mbps 抖动 / 乱序（`±5ms jitter` / `15% reorder`，0% 丢包） | **10.65 / 10.74 MiB/s** | `0.04%` / `0.10%` | `1.027x` / `1.036x` |
| 公网浅队列瓶颈（`500M lim=2000` / `100M lim=150`，0% 丢包） | **43.57 / 3.48 MiB/s** | `8.56%` / `10.40%` | `1.123x` / `1.159x`，峰值 RSS `32.7 / 7.5 MiB` |
| 200ms RTT 50 MiB 大包（`0%/1%/5%/10%` 丢包） | **9.61 / 9.12 / 8.57 / 8.39 MiB/s** | `0.01% / 1.00% / 5.07% / 9.90%` | 客户端峰值 RSS **14.2–21.9 MiB** |
| 200ms RTT `1000 × 256B` 冷启动小包（`0%/1%/5%/10%` 丢包） | **474.6 / 642.7 / 882.2 / 876.7 ms** | `0.77% / 1.20% / 5.88% / 9.65%` | 客户端峰值 RSS `4.4 MiB` |

完整广域网矩阵、浅队列梯度、高低并发弹性伸缩及可选 XOR FEC 实测见 [docs/benchmarks.md §2](docs/benchmarks.md#2-广域网弱网-tc-netem-实测orbstack-debian-13mtu-1500b)。

### 16 MiB 单流持续传输（Criterion 基准，公网 1500B MTU）

每档取 10 个样本的中位耗时，包含端点创建、传输和关闭。本地 UDP 延迟代理双向各延迟 `RTT / 2`，4 MiB 和 16 MiB 组将 UDP 载荷限制为 `1472 B`（对应 IPv4 MTU 1500 B）。

| RTT (ms) | 中位耗时 (ms) | 吞吐 (MiB/s) | 速率 (Mbps) |
| ---: | ---: | ---: | ---: |
| 10 | 293.76 | 54.47 | 456.89 |
| 50 | 633.03 | 25.28 | 212.03 |
| 100 | 1059.37 | 15.10 | 126.70 |
| 200 | 1833.40 | 8.73 | 73.21 |
| 300 | 2751.66 | 5.82 | 48.78 |

### 短流延迟、冷启动吞吐与 4 MiB 公网 MTU

| RTT (ms) | 3 KiB 回显 (ms) | 128 KiB (ms) | 128 KiB (MiB/s) | 4 MiB (ms) | 4 MiB (MiB/s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 13.67 | 27.89 | 4.482 | — | — |
| 50 | 53.82 | 110.59 | 1.130 | 402.86 | 9.93 |
| 100 | 103.95 | 217.61 | 0.574 | 665.74 | 6.01 |
| 200 | 203.94 | 429.05 | 0.291 | — | — |
| 300 | 304.43 | 638.70 | 0.196 | — | — |

4 MiB 组仅测 50/100ms。完整 Criterion 基准、带 RTT 黑盒测试、内存探针与复现命令见[性能基准与验证报告](docs/benchmarks.md)。

<details>
<summary>0 RTT 本地回环吞吐（参考，非主要验收）</summary>

同一隔离 Linux 环境，不注入延迟；丢包率由客户端出站过滤器模拟，无丢包（50 MiB）与丢包组（10 MiB）传输量不同。默认配置以广域网有效吞吐与受控 Pacing / 浅队列保护为优先（不采用盲目多副本冗余），0 RTT 回环结果仅作参考。

| 丢包率 | 传输量 (MiB) | 中位耗时 (ms) | 吞吐 (MiB/s) | 速率 (Mbps) |
| ---: | ---: | ---: | ---: | ---: |
| 0% | 50 | 45.886 | 1089.65 | 9140.65 |
| 0.1% | 10 | 5.460 | 1831.43 | 15363.11 |
| 1% | 10 | 7.698 | 1299.10 | 10897.63 |
| 5% | 10 | 12.677 | 788.86 | 6617.44 |
| 10% | 10 | 15.767 | 634.22 | 5320.21 |
| 30% | 10 | 96.604 | 103.52 | 868.35 |
| 50% | 10 | 263.882 | 37.90 | 317.89 |
| 70% | 10 | 2616.620 | 3.82 | 32.06 |

</details>

## 补充文档

- [docs/protocol.md](docs/protocol.md) — 线缆协议格式、帧定义及与 QUIC（RFC 9000）的对照说明
- [docs/architecture.md](docs/architecture.md) — 并发架构、连接模块分工、可靠性状态机与连接迁移流程
- [docs/production-guide.md](docs/production-guide.md) — 生产配置项、DoS 资源限额、监控指标与系统调优
- [docs/benchmarks.md](docs/benchmarks.md) — 当前版本全量基准实测数据、测试环境与复现命令
- [docs/blackbox-testing.md](docs/blackbox-testing.md) — 黑盒测试覆盖矩阵、缺陷回归与限时阶梯压测实测

<details>
<summary>版本更新日志</summary>

- [docs/update/unreleased.md](docs/update/unreleased.md) — 未发布改动记录
- [docs/update/v0.4.2026122716.md](docs/update/v0.4.2026122716.md) — RACK-TLP 乱序/抖动容忍、事件驱动 ACK 节流与流控帧合并、1500B DPLPMTUD 阶梯探测、BBRv2 浅队列尾丢治理与假重传遥测
- [docs/update/v0.4.2026122706.md](docs/update/v0.4.2026122706.md) — BBRv2 拥塞控制、统一 Pacing、混合 ACK、非连续 SACK、可选 XOR FEC 与按 CID 聚批路由（含线协议不兼容升级说明）
- [docs/update/v0.3.2026122516.md](docs/update/v0.3.2026122516.md) — 批量 UDP、流拆分、遥测、保活与关闭通知（含 Rust 源码兼容性说明）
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
