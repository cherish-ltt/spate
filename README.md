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

**Spate** 是一个基于 Rust 与 Tokio 的高性能、零拷贝可靠 UDP 流传输库，默认线协议完全兼容标准 **QUIC v1（RFC 9000 / RFC 9001 / RFC 9002）**，基于 `rustls::quic`（`aws-lc-rs` 硬件加速）提供 TLS 1.3 加密与与标准 `quinn` 库的双向真实互通，同时在 1-RTT 应用数据空间完整保留自研 BBRv2、RACK-TLP、弹性防饥饿内存池与批量 UDP 收发内核。

## 核心特性（标准 QUIC v1 + 自研高性能传输内核）

- **标准 QUIC v1 线协议与 `quinn` 双向互通**：完整实现 RFC 9000 / RFC 9001 Long/Short Header、TLS 1.3 QUIC 握手（默认内置开发自签名证书与 `["spate", "h3"]` ALPN，提供 `Endpoint::server_with_cert_der` / `Endpoint::client_with_root_certs_der` 便捷 DER 证书构造及自定义 `rustls` 配置）、Coalesced Packets、Initial ≥ 1200B 填充、服务端 3× 防放大、1-RTT 零拷贝原地加解密与 `PATH_CHALLENGE`/`PATH_RESPONSE` 路径验证，默认 `cargo test` 包含 `Spate ↔ quinn` 双向真实互通与 Wire Sniffer 测试。
- **可靠 UDP 与精准丢包恢复**：Packet Number（`PN`）严格单调递增且永不复用，配合 `RecvPnWindow = 16384`、标准 RFC 9000 `ACK`（单帧最多 512 ranges + 零分配解码与动态触发）、RFC 9002 §5.3 去噪 RTT 采样、RACK-TLP / 3-pkt 快重传与 Spurious Loss 自适应乱序容忍，消除重传歧义与伪重传放大。
- **Stream 多路复用与全双工读写**：单连接内并发多条独立 `Stream`（遵循 RFC 9000 §2.1 双向/单向流 ID 规则，支持 `open_bi()` / `open_uni()` / `accept_bi()` / `accept_uni()` 与 `tokio::io::AsyncRead` / `AsyncWrite`），乱序仅影响本流重组缓冲。`let (recv, send) = stream.into_split();` 可将同一条流的读写交给不同任务，无需额外互斥锁，[关闭语义](docs/architecture.md)按方向独立。
- **Connected UDP 快速路径、Linux GSO 与无锁批处理**：客户端单对端首次 `connect()` 后自动启用对应地址族的 `UdpSocket::connect()` 快速收发；Linux 自动启用 `UDP_SEGMENT` (GSO) 批量发送并在不支持时平滑降级；服务端由 `DemuxRouter` 按 `CID` 聚批路由，配合无锁 `BatchPool` 降低多连接唤醒与锁竞争。
- **IPv4 / IPv6 双栈统一监听**：单个 `Endpoint` 可同时监听一个 IPv4 与一个 IPv6 地址（如 `Endpoint::bind(["127.0.0.1:0", "[::1]:0"])`），共用连接表、`accept` 队列与限额；IPv6 强制 `IPV6_V6ONLY=1`，回包走 ingress socket，支持跨地址族迁移。详见 [docs/production-guide.md](docs/production-guide.md#双栈监听ipv4--ipv6)。
- **DF 位隔离 + 独立 DPLPMTUD**：UDP Socket 自动设置 DF 位防止路径分片雪崩；默认 `1337B` 起步，通过独立非业务 `Frame::PmtuProbe` 试探路径 MTU（公网 1500B 自动升至 `1437B` / 隧道兜底 `1417B`，巨帧路径支持 `4096 / 9181B`），探测丢包不污染业务拥塞状态，迁移时重置。
- **BBRv2 拥塞控制、统一 `BytePacer` 与可选有界 XOR FEC**：BBRv2 带宽-延迟积拥塞控制兼顾广域网随机丢包抗萎缩与浅队列尾丢削峰保护，配合统一 `BytePacer` 平滑发包；内置内存严格有界的系统码 XOR FEC（`EndpointConfig::fec_mode`），默认 `FecMode::Off`（零冗余），支持按需开启 `Adaptive` / `TailOnly`。
- **CID 无状态连接迁移**：基于 64 位 Connection ID（`CID`）路由，客户端切换端口或网络后服务端自动更新对端地址与 ingress socket，传输无缝继续。
- **空闲保活与关闭通知**：`keep_alive_interval` 默认关闭，单端开启即可复用可靠 `MaxData` 探测对端；支持多任务等待 `conn.closed().await` 或通过 `conn.close_reason()` 查询首次关闭原因。见[配置与诊断示例](docs/production-guide.md#空闲保活与关闭诊断)。
- **场景预设、全局动态弹性流控与内存有界**：`EndpointConfig` 提供 `wan_default()` / `low_latency()` / `high_throughput()` / `memory_constrained()` 预设与链式 `with_*` Builder；全局收发缓冲池（默认 `256 MiB`）内置先预留再授信、Light/Heavy 两级防饥饿核算与双向自适应窗口（`AutoTuneWindow`），配合连接数、并发流数与 `accept` 队列限额确保内存严格有界。详见 [docs/architecture.md](docs/architecture.md) 与 [docs/production-guide.md](docs/production-guide.md)。
- **零拷贝与[无锁遥测](docs/production-guide.md#3-实时遥测)**：基于 `bytes::Bytes` / `BytesMut` 手工二进制编解码；`ConnectionStats` 与 `EndpointStats` 无锁暴露活跃流、在途字节、PMTU、RTT、假重传、FEC 及连接准入/拒绝统计。

## 构建与运行

当前源码最低支持 Rust `1.101.0`（edition 2024）。仓库通过 `rust-toolchain.toml` 固定该版本，与 CI 和发布工作流一致。

> **协议兼容性提示**：`v0.4.x` 线协议（`Frame::Ack`、`Frame::PmtuProbe`、`Frame::FecParity`）不与 `v0.3.x` 互通，升级时请双端同步更新，详见 [docs/protocol.md](docs/protocol.md) 与 [docs/update/v0.4.2026122706.md](docs/update/v0.4.2026122706.md#1-升级与兼容性)。

```bash
cargo build
cargo test
cargo test --test quic_quinn_interop_test -- --nocapture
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
    let server = Endpoint::server("127.0.0.1:0").await?;
    let server_addr = server.local_addr()?;

    let srv_task = tokio::spawn(async move {
        let conn = server.accept().await.unwrap();
        let mut stream = conn.accept_bi().await.unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        buf
    });

    let client = Endpoint::client().await?;
    let conn = client.connect_addr(server_addr).await?;
    let mut stream = conn.open_bi().await?;
    stream.write_all(b"hello spate").await?;
    stream.finish().await?;
    conn.flush().await?;
    conn.close(0, b"done".as_slice()).await?;

    assert_eq!(srv_task.await.unwrap(), b"hello spate");
    Ok(())
}
```

## 性能概览（10–300ms RTT，隔离 Linux 实测）

以下数据在 Apple M1 Pro 上的 OrbStack Debian 13（`7.3.7-orbstack` arm64、4 vCPU、独立网络命名空间）中实测，Rust `1.101.0`，默认配置（标准 QUIC v1 TLS 1.3 全加密 + BBRv2 + 统一 Pacing + 非连续 SACK + Light/Heavy 弹性池 + `FecMode::Off`）。

### 广域网弱网 `tc netem` 四层正交实测摘要（MTU 1500B，3 轮中位数）

独立 `ip netns` + veth `MTU = 1500B` 不可分片路径 + 双向 `tc netem` / `tbf` 限速，全量 SHA-256 校验通过：

| 链路标尺与场景 | Goodput / 延迟 | 重传率 / 丢包比 | 双向字节放大 / 备注 |
| :--- | ---: | :--- | :--- |
| Layer A · 100 Mbps 26 档矩阵 GeoMean（10–300ms × 0–20%） | **8.986 MiB/s**（75.38 Mbps） | 均值 `6.34%`（非零丢包 `0.95x–1.12x`） | 均值 `1.116x`；`100ms/20%/bidir` 达 **9.39 MiB/s**，`300ms/20%` 达 **7.12 MiB/s** |
| Layer B1 · 短流冷热 P50（`1KB / 4KB / 64KB`，`100ms / 0%`，20 轮） | **212.2 / 213.0 / 240.9 ms**（冷，含 1-RTT TLS）<br>**101.8 / 102.1 / 114.3 ms**（热复用） | `0.00%`（0% 丢包冷/热零假重传） | 客户端峰值 RSS `6.2–7.0 MiB`；64KB 5% 热复用 P50 `121.9ms` |
| Layer B2 · 载荷爬升（`1M / 16M` 100M/100ms、`64M` 500M/100ms，0%–5%） | **2.69 / 9.30 / 30.43 MiB/s** | `0.00%–5.44%` | `64M` 500M/100ms/5% 达 **32.04 MiB/s**，200ms/5% 达 **22.21 MiB/s** |
| Layer C1 · 抖动 / 乱序 / 突发（`100ms ±10ms` / `ro15%` / `5% corr25%`） | **10.45 / 10.32 / 10.11 MiB/s** | `0.02%` / `0.08%` / `0.24%` | `tbf latency 20ms + distribution normal` |
| Layer C2 · 浅队列瓶颈（`100M lim=850/250/150`、`500M lim=2000`） | **10.42 / 10.42 / 9.99 / 40.11 MiB/s** | `0.00%` / `0.81%` / `3.18%` / `0.00%` | 浅队列零/低重传削峰，峰值 RSS `17.4–64.3 MiB` |
| Layer C3 · 500 Mbps 多连接并发（`100ms / 1%`，`1 / 4 / 8 conns`） | **43.73 / 51.17 / 52.92 MiB/s** | `0.99%` / `1.01%` / `1.02%` | 4/8 连接 Jain's Fairness **`0.993 / 0.989`**；64 连接实时收发 `3.47 MiB/conn` |

完整四层正交矩阵、双版本滚动对照与复现命令见 [docs/benchmarks.md §2](docs/benchmarks.md#2-标准真实弱网四层正交矩阵实测orbstack-debian-13mtu-1500b)。

### 16 MiB 单流持续传输（Criterion 基准，公网 1500B MTU）

每档取 10 个样本的中位耗时，包含端点创建、传输和关闭。本地 UDP 延迟代理双向各延迟 `RTT / 2`，4 MiB 和 16 MiB 组将 UDP 载荷限制为 `1472 B`（对应 IPv4 MTU 1500 B）。

| RTT (ms) | 中位耗时 (ms) | 吞吐 (MiB/s) | 速率 (Mbps) |
| ---: | ---: | ---: | ---: |
| 10 | 459.19 | 34.84 | 292.30 |
| 50 | 664.12 | 24.09 | 202.10 |
| 100 | 1126.66 | 14.20 | 119.13 |
| 200 | 2012.89 | 7.95 | 66.68 |
| 300 | 2878.09 | 5.56 | 46.63 |

### 短流延迟、冷启动吞吐与 4 MiB 公网 MTU

| RTT (ms) | 3 KiB 回显 (ms) | 128 KiB (ms) | 128 KiB (MiB/s) | 4 MiB (ms) | 4 MiB (MiB/s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 15.05 | 31.46 | 3.973 | — | — |
| 50 | 59.21 | 112.22 | 1.114 | 403.24 | 9.92 |
| 100 | 107.84 | 217.70 | 0.574 | 672.74 | 5.95 |
| 200 | 207.01 | 429.59 | 0.291 | — | — |
| 300 | 305.45 | 641.68 | 0.195 | — | — |

4 MiB 组仅测 50/100ms。完整 Criterion 基准、带 RTT 黑盒测试、内存探针与复现命令见[性能基准与验证报告](docs/benchmarks.md)。

<details>
<summary>0ms RTT / 0 抖动极限参考（非主要验收）</summary>

同一 OrbStack Debian 13 隔离环境，不注入延迟、0 抖动。默认配置以广域网有效吞吐与受控 Pacing / 浅队列保护为优先，0ms 极限结果仅作参考。

**1. 隔离 `ip netns` veth `MTU 1500B` 不限速极限（`--mode loopback-limit`，3s × 3 中位数）**

| 场景 (`0ms/丢包/连接数`) | Goodput (MiB/s) | 折合 Gbps | 双向 `kpps` | CPU-ms/MiB (C/S) | 重传率 | 双向 `wire/app` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `0ms/0%/1c` | **231.67** | 1.943 | 172.5 | `4.61 / 3.89` | `0.73%` | `1.031x` |
| `0ms/0.1%/1c` | **225.25** | 1.890 | 167.2 | `4.71 / 3.93` | `1.28%` | `1.037x` |
| `0ms/1%/1c` | **228.89** | 1.920 | 171.3 | `4.70 / 4.05` | `1.60%` | `1.041x` |
| `0ms/5%/1c` | **204.67** | 1.717 | 160.7 | `5.06 / 4.32` | `5.39%` | `1.086x` |
| `0ms/10%/1c` | **184.03** | 1.544 | 152.1 | `5.12 / 4.28` | `10.24%` | `1.147x` |
| `0ms/20%/1c` | **107.16** | 0.899 | 100.7 | `5.79 / 4.73` | `20.01%` | `1.306x` |
| `0ms/0%/4c` | **217.30** | 1.823 | 161.9 | `4.88 / 4.33` | `0.12%` | `1.025x` |
| `0ms/5%/4c` | **211.20** | 1.772 | 166.9 | `5.07 / 4.33` | `5.69%` | `1.090x` |

**2. Criterion 0ms 回环微基准（统一 `16 MiB`，10 samples 中位数）**

| 丢包率 | 传输量 (MiB) | 中位耗时 (ms) | 吞吐 (MiB/s) | 速率 (Mbps) |
| ---: | ---: | ---: | ---: | ---: |
| 0% | 16 | 9.815 | 1630.09 | 13674.22 |
| 0.1% | 16 | 10.322 | 1550.06 | 13002.83 |
| 1% | 16 | 13.810 | 1158.55 | 9718.60 |
| 5% | 16 | 23.974 | 667.40 | 5598.58 |
| 10% | 16 | 29.656 | 539.53 | 4525.88 |
| 20% | 16 | 44.668 | 358.20 | 3004.79 |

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
- [docs/update/v0.5.2026122910.md](docs/update/v0.5.2026122910.md) — 标准 QUIC v1 / TLS 1.3 全面升级与 `quinn` 双向互通、Linux GSO 与无锁批处理、BBRv2 浅队列削峰、每连接内存瘦身及公开 API 场景预设（含线协议不兼容升级说明）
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
