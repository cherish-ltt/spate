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

另试过合并活动时限、减少每批 EOF 缓冲操作，在独立的 10ms 交叉对照中，16 MiB 为 `557.35 → 996.35` ms（每版 40 个样本，吞吐 −44.06%）。该实验已撤销，不并入上表。

**独占空载 Linux 复核：未发现默认路径有稳定的性能回退。** 在同一规格的 OrbStack 虚拟机上，从空载开始，单独对照 `77e63c6` 与 `03032c8` 的 `spate_rtt_large_throughput/10ms`（16 MiB，UDP ≤ 1472B）。交叉运行 4 对（AB、BA 各两对），每版 4 轮、每轮 10 个样本。以下按复核记录汇总每轮 Criterion 耗时点估计，**不是**把每版 40 个原始样本合并取中位数。

- 耗时均值 `688.27 → 669.26 ms`（−2.76%，折合 `23.25 → 23.91 MiB/s`），中位数 `646.41 → 654.76 ms`（+1.29%），均在 5% 内。
- 同一主干从首轮 `534.98 ms` 变为末轮 `925.29 ms`（约 +73%）；新版相对主干的四对耗时变化为 `−1.39% / −2.24% / +13.36% / −16.78%`，方向并不一致。

默认 `keep_alive_interval = None` 时不安排探测，单帧 `Stream` 快路径也不复制关闭原因。结合源码和上述复测，§11.9 复核将初测异常归因于虚拟机在持续高负载下的时序漂移。保留原功能实现，未放宽断言或修改默认传输参数。

### 2.6 Stream 读写分离前后对照（OrbStack Debian 13 arm64）

A 为 `77e63c6`，B 为 `75ee0ac` 的实现。使用同一台 4 vCPU 虚拟机、Rust 1.100.1、默认配置和 FIFO UDP 延迟代理。现有 Criterion 基准仍使用**未拆分的 `Stream`**，用于检查原有读写路径，不代表拆分接口的加速比。下表为每次迭代耗时中位数（ms，`sample.json` 中每个样本的 `times / iters`，A → B）。

| RTT | `spate_rtt_latency` | `spate_rtt_throughput`（128 KiB） | `spate_rtt_large_throughput`（16 MiB，公网 MTU） |
| ---: | ---: | ---: | ---: |
| 10ms | 16.56 → 16.27 | 34.57 → 32.93 | 548.60 → 511.32 |
| 50ms | 56.12 → 55.46 | 117.09 → 117.00 | 1276.25 → 1318.92 |
| 100ms | 104.98 → 106.68 | 222.16 → 226.81 | 1642.10 → 1632.03 |
| 200ms | 204.88 → 208.26 | 430.07 → 435.81 | 2470.25 → 2530.10 |
| 300ms | 305.63 → 306.69 | 645.14 → 640.81 | 3251.40 → 3250.76 |

- 每档先测 10 个样本。回显和 128 KiB 的 10/50ms、16 MiB 的 10/50/100ms、4 MiB 的 50ms 以及 0 RTT 另按 `ABBA BAAB` 交错复测，以上档位使用复测每版 40 个样本，其余使用首轮。4 MiB 公网 MTU 的 50/100ms 为 `487.68 → 480.95` / `760.80 → 777.12` ms；0 RTT 50 MiB 为 `22.27 → 22.80` ms，仅供参考。
- 最大耗时增幅为 16 MiB、50ms 的 `+3.34%`（吞吐 `-3.24%`）。**16 MiB、10ms 波动超过 5% 且方向反转**：首轮 `535.00 → 656.98` ms（`+22.80%`），交错复测 `-6.80%`（吞吐 `+7.29%`）。复测单样本范围分别为 `283–1149` / `327–1192` ms。把首轮也计入所有复测档位（各 50 样本），该档变为 `548.60 → 563.55` ms（`+2.72%`），也是此口径最大耗时增幅。不能据此认定有稳定加速或退化。

`blackbox_rtt_test` 初次两版均 7/7 通过。另按 `ABBA BAAB` 交错跑 4 组默认并发套件，每版共 16 轮。下表为含失败轮次的实测中位数（ms），未修改现有断言。

| RTT | 3 KiB 回显 | 128 KiB 单向 | 256 KiB 窗口更新 |
| ---: | ---: | ---: | ---: |
| 10ms | 16.01 → 15.85 | 33.37 → 33.12 | 49.00 → 47.45 |
| 50ms | 54.71 → 55.56 | 116.77 → 117.14 | 171.56 → 173.42 |
| 100ms | 105.02 → 107.52 | 222.10 → 225.00 | 329.03 → 333.97 |
| 200ms | 205.99 → 206.48 | 433.22 → 434.56 | 646.47 → 640.64 |
| 300ms | 305.31 → 304.71 | 642.43 → 644.42 | 950.85 → 953.14 |

- 200ms 尾包恢复 `644.31 → 638.56` ms，上限 `750ms`。50ms 无 MTU 限制的 16 MiB 弹性吞吐 `12.895 → 12.255 MiB/s`。4 MiB 公网 MTU 的 50/100ms 分别为 `8.465 → 8.145` / `5.24 → 5.14 MiB/s`，重传率中位数分别为 `0.76% → 0.76%` / `0.66% → 0.66%`。
- **重复运行并非全绿**：A 有 4/16 轮失败（3 次弹性 `cwnd` 未超过 2 MiB、1 次 50ms 吞吐 `6.65 < 7 MiB/s`）；B 有 2/16 轮失败（50ms 吞吐 `6.78 < 7 MiB/s`、100ms 重传 `11.71% > 10%` 各一次）。两版均有一轮在 50ms 断言处中止该用例，故 4 MiB 的 100ms 各有 15 个观测值。未观察到数据不一致；单次阈值越界仍需关注。
- **拆分本身**：临时分配探针在单线程 Tokio、release 下预先打开两组各 100 条流并预留结果容器，计数窗口中不执行 I/O、等待或析构半部。全局分配器记录 `tokio::io::split` 100 次分配，`Stream::into_split` 0 次。另用两个进程互换新旧客户端与服务端，旧版整流显式 `finish()`，新版写半部 Drop，两个方向均逐字节验证 262151 B 请求、196611 B 响应、EOF 和连接 `flush()`。此项只验证常规收发，不代表旧端支持首帧前的停止请求。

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

交叉复测中，两版回显与 128 KiB 的重传数均依次为 `0/0/1/3/5`，200ms 尾包恢复中位数 `644.14 → 650.25` ms（上限 `750ms`）。新版公网 MTU 4 MiB 在 50/100ms 下分别为 `8.15–8.51` / `5.19–5.29` MiB/s，重传率 `0.76%` / `0.66%–2.52%`；50ms 16 MiB 弹性窗口终值 `2177792–2374962 B`。10ms 回显在这四对黑盒中也有波动。

**独占空载复核**：`03032c8` 独立运行 `blackbox_rtt_test` 为 **7/7（4.69s）**。这与 §2.5 默认路径复核结论一致，但不代表 Linux 全量通过。同步流读写分离前，Linux 全量 `--no-fail-fast` 中该套件为 5/7，10ms 批量传输重传 1 包（预期 0），50ms 公网 MTU 4 MiB 为 `6.07 MiB/s`（要求 `≥ 7.00`）。

**同步 `ce8b53b` 后**，组合版独立运行 7/7（4.71s）：50/100ms 公网 MTU 4 MiB 为 `8.62 / 5.28 MiB/s`，重传率 `0.76% / 1.41%`；200ms 尾包恢复 `656.53ms`。全量运行为 6/7，50ms 吞吐未达标（§6）。追加 `ABBA` 对照时每轮先跑弹性套件再跑 RTT，主干首轮 7/7，组合版两轮为 5/7、6/7（两轮单连接窗口未突破 2 MiB，首轮 50ms 吞吐 `6.86 MiB/s`）。最后一轮主干 RTT 达到整组 105s 时限，未计为通过；不据此作成对性能推断。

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

**组合版 `5070fff`**（主干 `ce8b53b` 的流读写分离 + 连接生命周期改动）：`cargo test --workspace --all-features --no-fail-fast` 默认运行 80 个单元测试、130 个集成测试和 4 个 doctest；限时压测默认忽略。两平台的保活、关闭原因、生命周期与流拆分四个集成套件均为 26/26。

- **macOS**：全量复跑 **214 passed, 0 failed, 1 ignored**；单独 `cargo test --doc --all-features` 4/4，不重复计数。首次全量 213 通过、1 失败、1 忽略，100ms 公网 MTU 4 MiB 重传 `663/3803 = 17.43%`；提交钩子另一次在 50ms 测得 `1035/4173 = 24.80%`，均超过 `10%`。使用同一组合版测试程序与主干按 `ABBA BAAB` 交叉验证时，双方各 4 轮均为 7/7。50ms 重传率在两版均不超过 `0.63%`，100ms 主干为 `0.54%–8.16%`、组合版为 `0.66%–4.21%`。
- **覆盖率**：macOS `cargo llvm-cov --fail-under-lines 80 --summary-only` 通过，行 **98.13%**（7048 行中 132 行未覆盖，含单元测试），函数 `98.71%`，区域 `97.95%`。LLVM 提示 `63 functions have mismatched data`。额外的并行 `--dump` 诊断触发 `SIGTRAP`，以 `--dump --num-threads=1` 重读同一份数据，结果一致；告警涉及 6 个符号的零哈希记录，不以覆盖率微小差异判断优劣。
- **隔离 Linux**：**212 passed, 2 failed, 1 ignored**。多流 `cwnd_bytes = 2097152` 未超过 2 MiB，50ms 公网 MTU 4 MiB 吞吐 `6.76 MiB/s` 低于 `7.00`。独立 RTT 套件与追加对照见 §3.2。另按 `ABBA` 交叉复测弹性套件，主干两轮各 8/10，组合版两轮各 7/10；两版都出现单流或多流未突破 2 MiB、突发连接超时。

**同步前的分项记录**（不计入上面的总数）：

- **连接生命周期（§2.5）**：macOS 全量 200 通过、0 失败、1 忽略，行覆盖率 98.08%（6807 行中 131 行未覆盖，54 条 LLVM 告警涉及 5 个符号）。Linux 全量 **197 通过、3 失败、1 忽略**，除 §3.2 的两项外，弹性套件突发连接超时。此前遇错停止的一轮还出现单流和多流窗口未超过 2 MiB（`1998690`、`2097152`）；主干 `77e63c6` 也出现多流 `2097152` 和突发超时。
- **独占空载 Linux 复核**：交替运行 `blackbox_elastic_budget_test` 三轮，主干 `77e63c6` 为 `7/10、7/10、8/10`，连接生命周期版为 `8/10、7/10、7/10`，合计均为 **22/30**。两版复现同一组单流、多流窗口边界及突发连接超时，未发现本次改动特有的失败。结合 §2.5 的时序漂移与 §3.2 的独立 RTT 结果，保留功能实现和原测试门槛。
- **流读写分离（§2.6）**：macOS 全量 209 通过、0 失败、1 忽略，行覆盖率 98.13%（6958 行中 130 行未覆盖）、函数 `98.69%`、区域 `97.96%`，17 条 LLVM 告警。一次插桩运行中，4 MiB 公网 MTU、100ms RTT 重传 `395/3535 = 11.17%`，超过 `10%`。用当时的主干和拆分版以相同插桩配置按 `ABBA BAAB` 交错复测两组，每版 8 轮均为 7/7；该档重传率中位数 `0.66% → 0.60%`、最高 `4.99% → 4.59%`。完整覆盖率复跑通过，未放宽断言或排除场景。

| 测试套件 | 用例数 | 默认运行 | 覆盖重点 |
| :--- | ---: | :--- | :--- |
| 单元测试（`src/`） | 80 | 是 | 协议编解码、重组缓冲、预算池、可靠状态机、保活时限与 RTT 采样、`AutoTuneWindow`、双栈绑定、拆分时的取消写入、满通道补 FIN 和信用去重 |
| 文档测试（`src/lib.rs`） | 4 | 是 | 公开 API 示例，含空闲保活、关闭通知、同流跨任务写入和并发接收 |
| `tests/smoke_test.rs` | 2 | 是 | 基础收发与优雅关闭、非法配置与畸形包容错 |
| `tests/blackbox_functional_test.rs` | 10 | 是 | 双向半关闭、多流独立、统计与迁移、空闲超时、自定义分片与在途上限 |
| `tests/blackbox_boundary_test.rs` | 12 | 是 | 配置校验边界矩阵、协议极端字段与 2500 轮确定性 fuzz、缓冲重叠模型校验 |
| `tests/blackbox_concurrency_test.rs` | 6 | 是 | 多客户端多流并发、同 stream ID 竞态、并发 flush、连接上限与丢包并发 |
| `tests/blackbox_flow_control_test.rs` | 12 | 是 | 不读内存有界、丢弃流、多流与连接总窗口、共享收发池重平衡、accept 队列 |
| `tests/blackbox_stream_split_test.rs` | 5 | 是 | 跨任务全双工、满窗丢弃读半部后反向回包、自动 FIN 后读完响应、首帧前停止发送、整窗迟到后下一条流恢复 |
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

# 流拆分：Actor 单元回归及真实 UDP 黑盒
cargo test --lib connection::actor::test_cases::split
cargo test --test blackbox_stream_split_test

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
