# 性能基准与验证报告

> **验收口径**：性能优化与验收以**带 RTT 链路场景（`10 / 50 / 100 / 200 / 300ms`）**为主要依据；0 RTT 本地回环吞吐仅作参考记录（详见 `AGENTS.md` 11.7、11.9）。历史版本的阶段性对比数据已归档至各 `docs/update/v*.md` 更新日志，本文仅保留**当前默认配置下的最新实测成绩、核心方法与复现命令**。

## 1. 测试环境与当前默认配置

- **本机环境**：Apple M1 Pro（arm64）、macOS、`rustc 1.100.1`、Tokio 多线程运行时、`release` / `bench` profile。
- **默认传输配置**：
  - `max_chunk_size = 1337`（安全起步）+ RFC 8899 DPLPMTUD（支持巨帧路径自动升至 `4096 / 9181B`）；
  - 按字节拥塞窗口：`initial_cwnd_bytes = 128 KiB`、`min_cwnd_bytes = 16 KiB` + 轻量 `BytePacer`（`32 KiB` 突发，`srtt < 1ms` 自动绕过）；
  - 全局动态弹性预算：`global_buffer_bytes = 256 MiB` 按 `send_budget_ratio = 50%` 拆分收发池，`single_conn_budget_ratio = 60%` 单连封顶（留 `40%` 突发热备），`max_send_buffer_bytes` / `max_conn_recv_bytes` / `max_inflight_bytes` 默认均为 `None`（`2 MiB` 起步，双向按需快扩慢缩，保底 `64 KiB`）；
  - 激进快速恢复：默认 `rto = 70ms`，RTT 自适应失活宽限 `clamp(10ms, 1.5s, 2 × srtt)`。
- **延迟代理**：`tests/common/rtt_proxy.rs` 保序 FIFO 本地 UDP 延迟代理，按 `RTT / 2` 双向注入延迟；公网 MTU 场景强制限制 UDP 载荷 ≤ `1472B`（对应标准 1500B IPv4 MTU）。

## 2. 带 RTT Criterion 基准实测（10–300ms，release，10 samples）

### 2.1 公网 1500B MTU 大载荷持续传输（`spate_rtt_large_throughput`，16 MiB 单流）

单客户端单流传输 `16 MiB`，延迟代理限制 `1472B` UDP 载荷，直观体现按字节窗口 + 轻量 Pacing + 双向弹性扩容突破旧 `2 MiB` 上限的持续吞吐：

| RTT | 中位耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| ---: | ---: | ---: | ---: |
| 10ms | 246.75 ms | **64.84 MiB/s** | ~519 Mbps |
| 50ms | 629.54 ms | **25.42 MiB/s** | ~203 Mbps |
| 100ms | 1.2120 s | **13.20 MiB/s** | ~106 Mbps |
| 200ms | 2.3365 s | **6.85 MiB/s** | ~54.8 Mbps |
| 300ms | 3.4471 s | **4.64 MiB/s** | ~37.1 Mbps |

### 2.2 短流延迟、冷启动吞吐与公网 MTU 4 MiB（`spate_rtt_latency` / `spate_rtt_throughput` / `spate_rtt_internet_mtu_throughput`）

| RTT | `spate_rtt_latency` 中位耗时（3×1KB 回显） | `spate_rtt_throughput` 中位耗时（128 KiB 单向） | `spate_rtt_throughput` 吞吐 | `spate_rtt_internet_mtu_throughput`（4 MiB，1472B 载荷） |
| ---: | ---: | ---: | ---: | ---: |
| 10ms | 17.47 ms | 39.04 ms | 3.20 MiB/s | — |
| 50ms | 61.68 ms | 123.62 ms | 1.01 MiB/s | **9.48 MiB/s**（`421.79 ms`） |
| 100ms | 107.81 ms | 232.55 ms | 550.4 KiB/s | **5.08 MiB/s**（`786.95 ms`） |
| 200ms | 207.98 ms | 439.28 ms | 291.4 KiB/s | — |
| 300ms | 309.20 ms | 649.61 ms | 197.0 KiB/s | — |

> 注：每次迭代均包含本地端点创建/关闭与冷启动慢开始；`128 KiB` 短流受初始 `128 KiB` 窗口 + 包头产生的 `~2 × RTT` 物理下限约束（实测达理论 2 RTT 极限的 `89%–94%`），不触达 `2 MiB` 弹性扩容阈值。

### 2.3 Linux 公网 1500B MTU 环境对照（OrbStack Debian13 arm64，默认 `rmem_default = 224 KiB`）

用于验证内核 UDP 缓冲远小于 macOS 时的公网 MTU 表现（同保序 FIFO 代理 + `1472B` 载荷上限，release 构建）：

| 场景 | 旧版（按包上限 `max_cwnd=256` ≈ `334 KiB`） | 新版（按字节窗口 + 32 KiB Pacing + 2 MiB 套接字缓冲） | 提升幅度 |
| :--- | ---: | ---: | :--- |
| 公网 1500B MTU 4 MiB @ 50ms RTT | `3.94 MiB/s`（重传 `13.96%`） | **`7.74–8.45 MiB/s`**（重传 **`0.76%–3.42%`**） | 吞吐 **`+96% ~ +114%`** |
| 公网 1500B MTU 4 MiB @ 100ms RTT | `2.12 MiB/s`（重传 `15.17%`） | **`5.01–5.20 MiB/s`**（重传 **`0.66%–3.12%`**） | 吞吐 **`+136% ~ +145%`** |

### 2.4 连接模块拆分前后对照（OrbStack Debian 13 arm64）

在同一台 Linux 虚拟机上对照 `6b6df8e` 与 `e275537`，使用相同的 `spate_bench` 和默认配置。下表为拆分前 → 拆分后的耗时中位数（ms），不与 macOS 主表作横向比较。

| RTT | `spate_rtt_latency` | `spate_rtt_throughput`（128 KiB） | `spate_rtt_large_throughput`（16 MiB，公网 MTU） |
| ---: | ---: | ---: | ---: |
| 10ms | 16.22 → 16.89 | 33.55 → 33.18 | 690.27 → 655.97 |
| 50ms | 55.45 → 54.88 | 115.94 → 115.33 | 1398.97 → 1368.87 |
| 100ms | 105.66 → 106.19 | 223.75 → 222.57 | 1706.34 → 1736.96 |
| 200ms | 205.76 → 205.70 | 432.45 → 433.31 | 2483.12 → 2501.42 |
| 300ms | 304.80 → 304.39 | 643.60 → 644.17 | 3395.14 → 3382.29 |

每项先测 10 个样本。对波动较大或首轮报回退的场景（16 MiB 的 10/50/200ms、4 MiB 的 50ms），另按 `ABBA BAAB` 顺序交叉复测，A 为拆分前，B 为拆分后；这些场景采用每版 4 轮共 40 个独立样本的中位数。4 MiB 公网 MTU 的 50/100ms 分别为 `523.54 → 501.97` / `756.15 → 756.89` ms。16 MiB 的 10ms 首轮为 `525.04 → 814.64` ms，交叉复测后耗时差为 `-4.97%`（折算吞吐 `+5.23%`）。方向反转，不能据此认定存在稳定的性能增益或回退。

`blackbox_rtt_test` 在 Linux 默认测试配置下 7/7 通过。额外的 release 串行测试中，50ms 单连接弹性窗口用例曾在 `cwnd_bytes = 1973274` 时未达到 `> 2 MiB` 的断言。单独交替复测各 32 次，拆分前后分别有 5 次和 8 次未达标，吞吐中位数为 `12.41 → 12.19 MiB/s`。该用例不限制公网 MTU，与表中的 16 MiB 基准不同。默认并发的 release 套件复测 7/7 通过，未修改断言、网络参数或收发逻辑。

### 2.5 连接保活与关闭通知对照

2026-12-25，在 OrbStack Debian 13 arm64（4 CPU、独立网络命名空间、Rust 1.100.1）对照主干 `77e63c6` → `03032c8`。两版均用默认配置，**未开启保活**，因此测的是新增能力对默认路径的影响，不是探测流量开销。两版使用同一 Criterion 基准和延迟代理，以下为 `sample.json` 中各样本 `times / iters` 的中位数（ms）；吞吐按固定载荷除以中位耗时折算。

| RTT | `spate_rtt_latency` | `spate_rtt_throughput`（128 KiB） | `spate_rtt_large_throughput`（16 MiB，UDP ≤ 1472B） | 16 MiB 吞吐变化 |
| ---: | ---: | ---: | ---: | ---: |
| 10ms | 14.92 → 15.34 | 33.47 → 34.13 | 613.32 → 759.88 | **−19.29%** |
| 50ms | 56.48 → 56.36 | 121.81 → 118.47 | 1232.19 → 1278.33 | −3.61% |
| 100ms | 106.09 → 107.23 | 225.68 → 226.52 | 1597.06 → 1658.09 | −3.68% |
| 200ms | 207.63 → 207.02 | 434.09 → 431.71 | 2433.95 → 2363.75 | +2.97% |
| 300ms | 306.25 → 306.26 | 647.64 → 643.94 | 3346.87 → 3373.27 | −0.78% |

每项每版先取 10 个样本。10ms 三组另按 `ABBA BAAB` 交叉复测（A 主干，B 新版），计入首轮后每组每版共 50 个样本，不剔除慢轮次。16 MiB 首轮及四轮对照分别为 `482.39 → 545.90`、`581.30 → 633.45`、`679.69 → 759.88`、`795.90 → 849.21`、`543.56 → 908.20` ms。绝对耗时波动较大，但五轮方向一致，汇总耗时 **+23.90%**，吞吐 **26.09 → 21.06 MiB/s**，超出 `AGENTS.md` §11.9 的 5% 范围；其余 14 项在范围内。

另试过合并活动时限、减少每批 EOF 缓冲操作，在独立的 10ms 交叉对照中，16 MiB 为 `557.35 → 996.35` ms（每版 40 个样本，吞吐 −44.06%）。该实验已撤销，不并入上表。**尚未确定退化原因，性能验收待维护者确认**；未放宽断言或修改默认传输参数。

## 3. 带 RTT 黑盒测试实测

### 3.1 macOS 既有记录（`tests/blackbox_rtt_test.rs`，7/7 通过，2.14s）

默认配置、`cargo test --test blackbox_rtt_test -- --nocapture` 实测数据：

| RTT | 3×1KB 回显耗时（重传包） | 128 KiB 批量耗时（重传包） | 256 KiB 流控窗口更新耗时 | 专项场景实测 |
| ---: | :--- | :--- | :--- | :--- |
| 10ms | 13.77 ms（0） | 28.28 ms（0） | 41.73 ms | PMTU 预热合并 ≤ `chunk_size + 35`，探测升至 `4096B` |
| 50ms | 54.27 ms（0） | 110.96 ms（0） | 167.53 ms | 4 MiB 公网 MTU：`10.46 MiB/s`（`0.63%` 重传）；16 MiB 单连弹性：`24.72 MiB/s`（`cwnd = 4.66 MiB`） |
| 100ms | 104.37 ms（1） | 217.59 ms（1） | 323.08 ms | 4 MiB 公网 MTU：`5.24 MiB/s`（`0.92%` 重传） |
| 200ms | 203.91 ms（3） | 431.31 ms（3） | 636.60 ms | 尾包丢失 TLP 恢复：`631.56 ms`（上限 `750 ms`） |
| 300ms | 306.11 ms（5） | 650.45 ms（5） | 957.92 ms | — |

### 3.2 Linux 连接生命周期改动对照

与 §2.5 相同的隔离环境，使用默认测试配置而非 release 基准。首次单独运行 `blackbox_rtt_test`，主干 7/7，新版 6/7：50ms 16 MiB 弹性窗口终值 `1965624 B`，未达到 `> 2 MiB`（该场景**不限制**公网 MTU）。随后交叉运行完整套件 `ABBA BAAB`，两版各 4 轮，每轮 7/7。仅这四对的耗时中位数如下（主干 → 新版，ms）：

| RTT | 回显 | 128 KiB | 256 KiB 流控 |
| ---: | ---: | ---: | ---: |
| 10ms | 14.14 → 17.29 | 32.23 → 32.43 | 46.68 → 47.43 |
| 50ms | 55.74 → 56.15 | 118.04 → 114.18 | 174.71 → 176.12 |
| 100ms | 104.77 → 104.65 | 223.40 → 226.56 | 328.58 → 326.40 |
| 200ms | 205.14 → 205.85 | 435.77 → 435.31 | 646.06 → 641.46 |
| 300ms | 306.90 → 303.38 | 641.04 → 641.79 | 951.81 → 951.41 |

交叉复测中，两版回显与 128 KiB 的重传数均依次为 `0/0/1/3/5`，200ms 尾包恢复中位数 `644.14 → 650.25` ms（上限 `750ms`）。新版公网 MTU 4 MiB 在 50/100ms 下分别为 `8.15–8.51` / `5.19–5.29` MiB/s，重传率 `0.76%` / `0.66%–2.52%`；50ms 16 MiB 弹性窗口终值 `2177792–2374962 B`。10ms 回显在这四对黑盒中也有波动，不能用交叉复测通过替代全量结果或 §2.5 的性能验收。

全量运行仍出现失败：Linux `--no-fail-fast` 中 `blackbox_rtt_test` 为 5/7，10ms 批量传输重传 1 包（预期 0），50ms 公网 MTU 4 MiB 为 `6.07 MiB/s`（要求 `≥ 7.00`）。其余套件见 §6。

## 4. 0 RTT 本地回环吞吐（参考，非主要验收）

`cargo bench --bench spate_bench -- "spate_throughput|spate_loss_throughput" --sample-size 10`（10 samples，Apple M1 Pro macOS release，无锁 `AtomicU64` xorshift64* 确定性丢包过滤，跨平台批量 UDP 收发 + 热路径零分配优化后）：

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

> 相比 `v0.3.2026122406` 基线，引入跨平台批量 UDP 收发（macOS `sendmsg_x`/`recvmsg_x`、Linux `sendmmsg`/`recvmmsg`）、单帧 `Stream` 单遍零重扫直通解析、批量重传及写/合包 slab 复用后，0 RTT 无丢包与 0.1%–70% 丢包吞吐整体提升 **`+22% ~ +55%`**（无丢包 `1.30 → 1.99 GiB/s`，5% 丢包 `0.86 → 1.34 GiB/s`，50% 丢包 `656 → 818 MiB/s`，70% 丢包 `491 → 599 MiB/s`）；2 万次 64B 小包写入分配次数下降 **`69.5%`**。

## 5. 每连接内存开销实测（`examples/inflight_mem_probe.rs`，64 连接，release）

通过独立子进程观测 RSS 增量（`base = 2.6 MiB`，64 条并发连接）：

| 场景 | 峰值 RSS | 总增量 | 每连接内存 |
| :--- | ---: | ---: | ---: |
| 空闲连接基线（`idle baseline`） | 5.9 MiB | 3.3 MiB | **0.05 MiB** |
| 默认配置正常实时收发（`default config live`） | 236.1 MiB | 233.5 MiB | **3.65 MiB** |
| 默认配置单向发送 1 流（`default send 1 stream`） | 233.9 MiB | 231.4 MiB | **3.61 MiB** |
| 默认配置单向发送 4 流（`default send 4 streams`） | 358.4 MiB | 355.8 MiB | **5.56 MiB** |
| 默认配置单向接收 1 流 / 4 流（`default recv`） | 138.3 / 138.6 MiB | 135.7 / 136.0 MiB | **2.12 / 2.13 MiB** |
| 黑洞在途限额 512 KiB / 2 MiB（`blackhole`） | 193.1 / 194.1 MiB | 190.5 / 191.6 MiB | **2.98 / 2.99 MiB** |

## 6. 测试套件与代码覆盖率

- **macOS 全量测试**：`cargo test --workspace --all-features --no-fail-fast` 共 **200 passed, 0 failed, 1 ignored**（72 个单元测试、125 个集成测试、3 个 doctest 通过；限时压测默认忽略）。
- **Linux 全量测试**：同一套件在 §2.5 的虚拟机中为 **197 passed, 3 failed, 1 ignored**，除 §3.2 两项外，`blackbox_elastic_budget_test` 的突发连接用例超时。此前默认遇错停止的一轮还出现单流和多流 `cwnd_bytes` 未超过 2 MiB（分别为 `1998690`、`2097152`）。主干 `77e63c6` 独立运行弹性套件也出现多流 `2097152` 和突发超时；这不能解释全部失败。
- **行覆盖率**：macOS `cargo llvm-cov --fail-under-lines 80 --summary-only` 报告 **98.08%**（6807 行中 131 行未覆盖，含单元测试），通过 80% 门槛。LLVM 提示 `54 functions have mismatched data`；`--dump` 去重为 `next_offset`、`accept_stream`、`migrate`、`finish`、`Endpoint::close` 这 5 个既有符号的零哈希记录，报告值需结合此告警解读。

| 测试套件 | 用例数 | 默认运行 | 覆盖重点 |
| :--- | ---: | :--- | :--- |
| 单元测试（`src/`） | 72 | 是 | 协议编解码、重组缓冲、预算池分配/宽限期、可靠状态机、保活时限与 RTT 采样、`AutoTuneWindow`、双栈绑定 |
| `tests/smoke_test.rs` | 2 | 是 | 基础收发与优雅关闭、非法配置与畸形包容错 |
| `tests/blackbox_functional_test.rs` | 10 | 是 | 双向半关闭、多流独立、统计与迁移、空闲超时、自定义分片与在途上限 |
| `tests/blackbox_boundary_test.rs` | 12 | 是 | 配置校验边界矩阵、协议极端字段与 2500 轮确定性 fuzz、缓冲重叠模型校验 |
| `tests/blackbox_concurrency_test.rs` | 6 | 是 | 多客户端多流并发、同 stream ID 竞态、并发 flush、连接上限与丢包并发 |
| `tests/blackbox_flow_control_test.rs` | 12 | 是 | 不读内存有界、丢弃流、多流与连接总窗口、共享收发池重平衡、accept 队列 |
| `tests/blackbox_rtt_test.rs` | 7 | 是 | 10–300ms RTT 回显/批量/流控、PMTU 预热、200ms TLP、公网 MTU 4 MiB、50ms 单连 16 MiB 弹性突破 |
| `tests/blackbox_elastic_budget_test.rs` | 10 | 是 | 单连 60% 封顶、多连均分与突发新连平滑收缩、收发双向快扩与折半衰减、慢读护栏、显式 `Some` 覆盖、200ms 高 RTT 稳定、竞争防陈旧目标瞬跳 |
| `tests/blackbox_dualstack_test.rs` | 14 | 是 | IPv4+IPv6 双栈绑定/回滚、`IPV6_V6ONLY`、跨族迁移、同 CID 并发首包、共享连接限额 |
| `tests/blackbox_brutal_test.rs` | 6 | 是 | PMTU 黑洞回退、极小窗口、配置 RTO、连续 TLP、淘汰 PN 延迟 ACK、超窗丢弃恢复 |
| `tests/blackbox_budget_brutal_test.rs` | 5 | 是 | 4 连接/4 流动态份额重平衡、关闭/drop 唤醒阻塞写、未知 CID 纯 ACK 过滤 |
| `tests/blackbox_lifecycle_test.rs` | 13 | 是 | `Endpoint`/`Connection` 关闭与 drop 传播、空闲与致命接收错误的关闭原因、迁移失败恢复、帧全变体往返 |
| `tests/blackbox_idle_timeout_test.rs` | 4 | 是 | 持续流量续期、畸形包不续期、连接间隔离、迁移后空闲关闭 |
| `tests/blackbox_keep_alive_test.rs` | 3 | 是 | 间隔校验、单端保活跨过两次空闲时限后传输、静默对端下仍能回收 |
| `tests/e2e_test.rs` + 6 个专项 `repro_*.rs` | 21 | 是 | 30%–70% 丢包+迁移 SHA-256、150ms WAN RTT、并发等待与二进制关闭原因及 Issue #1/#2/#11/#23/#25 回归 |
| `tests/performance_stress_test.rs` | 1 | `#[ignore]` | 100s 限时 64B 回显阶梯压测（1→4→16→64→128→1 并发，完整说明见 [blackbox-testing.md](blackbox-testing.md)） |

## 7. 复现命令

```bash
# 全量测试（含所有默认黑盒与回归测试）与覆盖率检查
cargo test --workspace --all-features
cargo test --doc --all-features
cargo llvm-cov --fail-under-lines 80 --summary-only

# 保活与关闭通知
cargo test --test blackbox_keep_alive_test --test blackbox_lifecycle_test --test repro_close_reason

# 带 RTT 黑盒测试（10–300ms）与动态弹性扩缩容黑盒测试
cargo test --test blackbox_rtt_test -- --nocapture
cargo test --test blackbox_elastic_budget_test -- --nocapture

# Criterion 基准：16 MiB 公网 MTU 大载荷（10–300ms）、短流 RTT、0 RTT 吞吐与丢包
cargo bench --bench spate_bench -- "spate_rtt_large_throughput" --sample-size 10
cargo bench --bench spate_bench -- "spate_rtt" --sample-size 10
cargo bench --bench spate_bench -- "spate_throughput|spate_loss_throughput" --sample-size 10

# 每连接内存探针（release，独立子进程测量 RSS；支持 PROBE_CONNS / PROBE_FILTER）
cargo run --release --example inflight_mem_probe

# 限时阶梯压力测试（约 100 秒，需显式开启）
cargo test --test performance_stress_test -- --ignored --nocapture --test-threads=1
```
