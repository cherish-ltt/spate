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

- **可靠 UDP 与精准丢包恢复**：Packet Number（`PN`）严格单调递增且永不复用，配合混合 Range + 128-bit Bitmap 非破坏性 ACK 与显式 `ack_delay_us`、RFC 9002 §5.3 去噪 RTT 采样、RACK-TLP + Spurious Loss 自适应乱序容忍及重传 Pacing 化，消除重传歧义与伪重传放大。
- **Stream 多路复用与全双工读写**：单连接内并发多条独立 `Stream`（实现 `tokio::io::AsyncRead` / `AsyncWrite`），乱序只影响本流的 `BTreeMap<u64, Bytes>` 重组缓冲。`let (recv, send) = stream.into_split();` 可将同一条流的读写交给不同任务，无需额外的互斥锁；[关闭语义](docs/architecture.md)按方向独立。
- **Connected UDP 快速路径与按 CID 聚批路由**：客户端单对端首次 `connect()` 后自动关联对应监听地址族的 `UdpSocket::connect()`，通过 `try_send` / `recv_buf` 跳过逐包内核路由查找；服务端保持无连接收发并由 `DemuxRouter` 按 `CID` 聚批路由（单连接满 64 包提前投递、轮末统一刷新），降低多连接交错到包时的唤醒与锁竞争。
- **IPv4 / IPv6 双栈统一监听**：单个 `Endpoint` 可同时监听一个 IPv4 与一个 IPv6 地址（如 `Endpoint::bind(["127.0.0.1:0", "[::1]:0"])`），共用连接表、`accept` 队列与限额；IPv6 监听强制 `IPV6_V6ONLY=1`，回包走收到报文的 ingress socket，支持跨地址族迁移。详见 [docs/production-guide.md](docs/production-guide.md)。
- **DF 位隔离 + 独立 `Frame::PmtuProbe` DPLPMTUD**：UDP Socket 自动设置 DF 位（Linux/Android `IP_PMTUDISC_DO` / `IPV6_MTU_DISCOVER`，macOS/BSD `IP_DONTFRAG` / `IPV6_DONTFRAG`）防止路径分片雪崩；默认 `1337B` 安全起步，通过独立非业务 `Frame::PmtuProbe` 探测帧试探路径 MTU（公网 1500B 自动阶梯升至 `1437B` / 隧道兜底 `1417B`，巨帧路径支持 `4096 / 9181B`，遇 `EMSGSIZE` 上界收敛且零回退，探测丢包不计入丢包率与拥塞降窗），连接迁移时重置。
- **BBRv2 拥塞控制、统一 `BytePacer` 与可选有界 XOR FEC**：采用 BBRv2 带宽-延迟积拥塞控制（抗随机丢包不萎缩，队列抬升即时排空防 Bufferbloat，并针对公网 `< 1×BDP` 浅队列瓶颈抑制尾丢风暴）与统一 `BytePacer` 速率管线（驱动全路径新包与重传包及批量发送）；单连接在途字节上限 `max_inflight_bytes` 默认 `None`（随动态发送缓冲弹性突破，亦可显式设硬封顶）。内置内存严格有界的系统码 XOR FEC（`EndpointConfig::fec_mode`），默认 `FecMode::Off`（零冗余开销），支持按需开启 `Adaptive` / `TailOnly` 以改善高丢包短流尾延迟。
- **CID 无状态连接迁移**：基于 64 位 Connection ID（`CID`）路由，客户端切换端口或网络后服务端自动更新对端地址与 ingress socket，传输无缝继续。
- **空闲保活与关闭通知**：`keep_alive_interval` 默认关闭，单端开启即可复用可靠 `MaxData` 探测对端。多个任务可用 `conn.closed().await` 等待关闭，或用 `conn.close_reason()` 查询首次关闭原因。见[配置与诊断示例](docs/production-guide.md#空闲保活与关闭诊断)。
- **全局动态弹性流控与内存有界**：`global_buffer_bytes`（默认 `256 MiB`）按 `send_budget_ratio`（默认 `50%`）拆分为发送池与接收池，引入 Light/Heavy 两级防饥饿池核算（当重载大流与大量轻载短连并存时，轻载连接保底 `256 KiB`，重载连接共享剩余大池；低并发或满载时自动退化为全员均分，总预算严格 `<= global_buffer_bytes`），单连接最高占单向池 `single_conn_budget_ratio`（默认 `60%`，保留 `40%` 突发热备）；每连接 `max_send_buffer_bytes` / `max_conn_recv_bytes` / `max_inflight_bytes` 默认均为 `None`（收发双向从 `2 MiB` 起步按真实吞吐快扩慢缩，内置 `[0.20, 0.25)` 滞回死区与缩容冷却消除稳态窗口震荡，单连接/单流在低并发下可自动突破至池子 `60%` 上限，慢连接自动压在 `2 MiB` 且连续低利用温和折半回落，保底 `64 KiB`；需要强控单连接上限时可显式传 `Some(...)`）。发送侧支持非连续 SACK 区间即时去重释放预算，彻底解除高 RTT 随机丢包下的发送侧队头阻塞。连接内每流按活跃流数均分连接预算与接收窗口（发送流保底 `16 KiB`，接收流保底 `64 KiB`，单条活跃流独享连接 `100%`）。失活宽限期随链路 RTT 自适应（`max(10ms, 2×srtt)`，上限 `1.5s`）；配合可靠 `MaxStreamData`/`MaxData`/`StopSending` 控制帧与 `WindowProbe` 零窗口探测，超窗帧严格丢弃且不回 ACK，由发送端可靠重传恢复。配合 `max_accept_backlog`（默认 `1024`）、`max_connections = 1024` 与 `max_concurrent_streams`（默认 `256`），避免慢消费者或无人 `accept` 时内存无界增长。要求对端支持上述流控帧。
- **零拷贝与生产级防护**：基于 `bytes::Bytes` / `BytesMut` 手工二进制编解码，提供连接/流并发限额、动态接收窗口与发送预算、空闲超时和 `ConnectionClose` 优雅关闭；超窗帧丢弃且不回 ACK，由发送端可靠重传恢复。
- **[无锁遥测](docs/production-guide.md#3-实时遥测)**：`ConnectionStats` 可查看活跃流数、在途字节、当前分块上限、最小 RTT、假重传计数（`spurious_retransmissions`）及 FEC 统计（`fec_parity_sent`、`fec_recovered`）；`EndpointStats` 可查看入站连接准入数与因容量不足被拒的尝试次数。

## 构建与运行

当前源码最低支持 Rust `1.101.0`（edition 2024）。仓库通过 `rust-toolchain.toml` 固定该版本，与 CI 和发布工作流一致。

> **升级提示**：`v0.4.x` 升级了线协议（`Frame::Ack`、`Frame::PmtuProbe`、`Frame::FecParity`），不与 `v0.3.x` 互通，请双端同步升级；同时新增 `EndpointConfig::fec_mode`、`FecMode` 与 `ConnectionStats::{fec_parity_sent, fec_recovered}`，详见 [docs/update/v0.4.2026122706.md](docs/update/v0.4.2026122706.md#1-升级与兼容性)。从早期 `0.3.x` 升级至 `v0.3.2026122516` 的源码迁移说明见 [docs/update/v0.3.2026122516.md](docs/update/v0.3.2026122516.md#1-升级与兼容性)。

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

### 广域网弱网 `tc netem` 实测摘要（100–200ms RTT × 1%–20% 丢包）

在 OrbStack Debian 13（arm64、4 vCPU、`ip netns` + veth `MTU = 1500B` 不可分片路径 + 双向 `tc netem` 限速，3 轮中位数，全量 SHA-256 校验）下，`v0.4.2026122706`（基于 `acf7e70`，BBRv2 + 统一 Pacing + 非连续 SACK + 按 CID 聚批路由，默认 `FecMode::Off`）相对 `v0.3.2026122516` 原始基线的 12 档矩阵汇总：

| 链路标尺与场景 | 原始基线 | `v0.4.2026122706` | 提升幅度 | 平均重传 / 丢包比 |
| :--- | ---: | ---: | ---: | :--- |
| 100 Mbps 12 档 GeoMean | 6.938 MiB/s | **9.576 MiB/s**（Stage 6 `9.640`） | **+38.0%–38.9%** | `9.34%`（全 12 档 `0.97x–1.03x`） |
| 500 Mbps 12 档 GeoMean（`--queue-limit 50000`） | 9.280 MiB/s | **43.425 MiB/s**（364.28 Mbps） | **4.68x** | `9.35%`（全 12 档 `0.99x–1.01x`） |
| 500 Mbps `100ms/1%/data` | 20.471 MiB/s | **50.840 MiB/s**（426.48 Mbps） | **2.48x** | `1.01%`（`1.01x`） |
| 500 Mbps `200ms/10%/bidir` / `200ms/20%/data` | 5.197 / 4.197 MiB/s | **39.794 / 29.934 MiB/s** | **7.66x / 7.13x** | `10.01%` / `19.99%`（`1.00x`） |
| 500 Mbps 单 Endpoint 1 / 4 / 8 并发连接聚合 | — | **49.87 / 51.31 / 51.22 MiB/s** | 逼近 500 Mbps 线速 | `1.01%–1.03%` |

完整 12 档明细、演进轨迹与自适应 XOR FEC A/B 实测结论见 [docs/benchmarks.md](docs/benchmarks.md#211-stage-17-广域网-tc-netem-弱网优化演进与双标尺对比)。

> **最新发版效率与浅队列优化（`v0.4.2026122716`，较 `v0.4.2026122706` 同配置复测）**：
> - **发包效率逼近物理极限**：100 Mbps 12 档每 MiB 双向总包再降 **`-16.5%`～`-19.8%`**（服务端反向 ACK 降 **`-72.5%`～`-78.6%`**），全场景 1500B MTU 稳升 `1437B` 零分片，双向字节放大降至 **`1.147x`**（`Retx/Loss = 0.98x–1.03x`），Goodput 持平（`-0.50%`）；500 Mbps 5% 丢包双向总包降 **`-20.3%`**（`49.83 MiB/s`）。
> - **抖动 / 乱序假重传清零级压制**：0% 丢包 `±2ms`～`±10ms jitter` 与 `1%`～`15% reorder` 假重传率由 `20.7%–61.3%` 降至 **`0.00%–0.71%`**，Goodput 提升 **`+28%`～`+931%`**（`500M ±5ms jitter` 由 `28.06` 升至 **`52.05 MiB/s`**）。
> - **公网浅队列尾丢风暴治理**：`< 1×BDP` 浅队列（`100M lim=80–300` / `500M lim=400–2000`）重传率由 `39.6%–66.4%` 压降至 **`8.6%–17.5%`**（总包降 `-39%`～`-68%`），Goodput 同步提升 `+2.0%`～`+15.1%`。完整对比数据见 [docs/benchmarks.md §2.12](docs/benchmarks.md#212-弱网发包效率与浅队列优化全量同配置对比2b22352--69b6a29stage-14)。

> **最新主干动态扩缩容、流控与防饥饿优化（`main@438bd45`，较 `v0.4.2026122716` 复测）**：
> - **大包峰值内存大降且守住吞吐/重传红线**：`200ms RTT × 0%/1%/5%/10%` 50 MiB 大包实测 Goodput `9.612 / 9.122 / 8.572 / 8.385 MiB/s`（重传率精准贴合 `0.01% / 1.00% / 5.07% / 9.90%`），客户端峰值 RSS 由 `39.6–47.6 MiB` 压降至 **`14.2–21.9 MiB`**（降幅 **`-54%`～`-64%`**）；100 Mbps 12 档 WAN 矩阵复测 GeoMean **`9.211 MiB/s`**（相对原始基线 `+32.8%`，均值重传 `9.33%`、双向放大 `1.147x`），`500M lim=2000` 浅队列达 **`43.574 MiB/s`**（重传 `8.56%`），`100M ±5ms jitter` / `15% reorder` 分别达 **`10.646 / 10.736 MiB/s`**（重传 `0.04% / 0.10%`）。
> - **冷/热态小包与稳态防抖显著改善**：消除 `AutoTuneWindow` 在 `128–1024 KiB/RTT` 稳态下的 `2↔4 MiB` 极限环震荡（12s 切换 `11–12 次 → 0–1 次`）；`200ms RTT × 1472B MTU` 下 `1000 × 256B` 冷启动实测中位耗时 `0%/1%/5%/10%` 丢包为 **`474.6 / 642.7 / 882.2 / 876.7 ms`**（`5%/10%` 丢包尾延迟较 `7b16f1e` 最高下降 **`-46%`**），Light/Heavy 两级防饥饿池守住 `1 → 128 → 1` 与大流 + 32 轻连并发公平性。完整数据见 [docs/benchmarks.md §2.13](docs/benchmarks.md#213-大小包动态扩缩容稳态防抖与高低并发优化全量复测438bd45)。

### 16 MiB 单流持续传输（`main@438bd45` Criterion 基准）

`main@438bd45`（在 `v0.4.2026122716` 基础上合入 PR #54）在 Apple M1 Pro 上的 OrbStack Debian 13（arm64、4 vCPU、独立网络命名空间）中实测，Rust `1.101.0`，默认配置（BBRv2 + 统一 Pacing + 非连续 SACK + Light/Heavy 弹性池 + `FecMode::Off`）。每档取 10 个样本的中位耗时，包含端点创建、传输和关闭。UDP 代理双向各延迟 `RTT / 2`，4 MiB 和 16 MiB 组将 UDP 载荷限制为 1472 B，模拟 IPv4 MTU 1500 B。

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

4 MiB 组仅测 50/100ms。以上为模拟链路数据，完整 `main@438bd45` / `v0.4` 实测、冷热小包与高低并发验证、内存探针及历史对照见[基准报告](docs/benchmarks.md)。

<details>
<summary>0 RTT 本地回环吞吐（参考，非主要验收）</summary>

同一 Linux 环境（`main@438bd45`），不注入延迟。丢包率由客户端出站过滤器模拟；无丢包和丢包组的传输量不同。v0.4 禁用 0 RTT 无效多副本盲发并采用受控 Pacing 与浅队列尾丢保护，本地极高人为丢包（30%–70%）下的回环速率低于早期版本，但真实广域网 100/500 Mbps 弱网有效吞吐全面大幅领先且重传率收敛至物理丢包率的 `~1.00x`。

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
- [docs/benchmarks.md](docs/benchmarks.md) — 基准测试复现方法、全量实测数据与调优演进
- [docs/blackbox-testing.md](docs/blackbox-testing.md) — 黑盒测试覆盖矩阵、缺陷复现与限时阶梯压测实测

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