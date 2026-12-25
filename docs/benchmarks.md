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

### 2.5 Stream 读写分离前后对照（OrbStack Debian 13 arm64）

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

### 2.6 无锁遥测前后对照（OrbStack Debian 13 arm64，4 逻辑核）

对照 `77e63c6`（A）与 `68c0308` 的遥测实现（B），使用同一 Rust 1.100.1 工具链、默认配置与 FIFO 延迟代理。下表为 `spate_rtt_` 全部 17 项的**首轮**耗时中位数（A → B，ms，每版 10 个样本）。4 MiB 和 16 MiB 场景均限制 UDP 载荷为 1472 字节。

| RTT | 回显 | 128 KiB | 4 MiB 公网 MTU | 16 MiB 公网 MTU |
| ---: | ---: | ---: | ---: | ---: |
| 10ms | 23.44 → 15.86 | 32.74 → 31.90 | — | 991.04 → 1000.66 |
| 50ms | 61.80 → 54.29 | 114.34 → 115.56 | 492.36 → 485.97 | 1386.25 → 1520.92 |
| 100ms | 103.75 → 104.37 | 219.59 → 218.18 | 866.52 → 759.66 | 1636.50 → 1675.75 |
| 200ms | 203.10 → 204.53 | 428.31 → 433.11 | — | 2468.33 → 2444.72 |
| 300ms | 304.08 → 303.95 | 639.27 → 643.43 | — | 3244.35 → 3162.02 |

对波动较大的场景按 `ABBA BAAB` 交叉复测，16 MiB 的两个档位再按 `BAAB ABBA` 反向复测。每轮 10 个样本，将 Criterion `sample.json` 中各样本的 `times / iters` 按版本汇总取中位数，不剔除离群值。下表只统计交叉复测，不混入首轮。

| 场景 | 样本数/版 | 耗时中位数（A → B，ms） | 耗时变化 |
| :--- | ---: | ---: | ---: |
| 10ms 回显 | 40 | 16.20 → 16.73 | +3.27% |
| 50ms 回显 | 40 | 55.59 → 55.92 | +0.60% |
| 100ms 4 MiB | 40 | 764.75 → 767.95 | +0.42% |
| 10ms 16 MiB | 80 | 590.87 → 491.87 | −16.75% |
| 50ms 16 MiB | 80 | 1283.61 → 1267.39 | −1.26% |

- 50ms 16 MiB 首轮耗时 **+9.72%**，正、反序分别为 −11.59% 和 +2.99%；合并首轮共 90 个样本/版为 −0.60%。未稳定复现超过 5% 的回退。
- 10ms 16 MiB 交叉复测折算吞吐 **+20.13%**，超出 5% 波动范围。仅 A 的各轮中位数就分布在 441.42–1095.37ms，不能据此认定遥测带来加速，需维护者复核。
- Linux `blackbox_rtt_test` 首轮两版均 7/7。回显和 128 KiB 分别交叉复测 32 次/版，全部通过；10/50/100/200/300ms 各档耗时中位数差异均小于 1.4%，最大重传包数分别为 0/0/1/3/5。
- **额外复测失败**：完整套件各追加 4 轮，A 有 1 轮的 50ms 单连接弹性窗口未超过 2 MiB，B 均通过。单独交叉运行 `rtt_single_client_elastic_pool_breaks_legacy_2mib_cap` 各 32 次，A 有 6 次、B 有 7 次未通过 `cwnd_bytes > 2 MiB`，数据校验均通过。含失败样本的吞吐中位数为 `12.55 → 12.805 MiB/s`。该场景不限制公网 MTU，与上表不同；未改断言或传输参数。

## 3. 带 RTT 黑盒测试实测（`tests/blackbox_rtt_test.rs`，7/7 通过，2.14s）

默认配置、`cargo test --test blackbox_rtt_test -- --nocapture` 实测数据：

| RTT | 3×1KB 回显耗时（重传包） | 128 KiB 批量耗时（重传包） | 256 KiB 流控窗口更新耗时 | 专项场景实测 |
| ---: | :--- | :--- | :--- | :--- |
| 10ms | 13.77 ms（0） | 28.28 ms（0） | 41.73 ms | PMTU 预热合并 ≤ `chunk_size + 35`，探测升至 `4096B` |
| 50ms | 54.27 ms（0） | 110.96 ms（0） | 167.53 ms | 4 MiB 公网 MTU：`10.46 MiB/s`（`0.63%` 重传）；16 MiB 单连弹性：`24.72 MiB/s`（`cwnd = 4.66 MiB`） |
| 100ms | 104.37 ms（1） | 217.59 ms（1） | 323.08 ms | 4 MiB 公网 MTU：`5.24 MiB/s`（`0.92%` 重传） |
| 200ms | 203.91 ms（3） | 431.31 ms（3） | 636.60 ms | 尾包丢失 TLP 恢复：`631.56 ms`（上限 `750 ms`） |
| 300ms | 306.11 ms（5） | 650.45 ms（5） | 957.92 ms | — |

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

**流拆分与遥测合并验证**（`ce8b53b` + PR #35）：macOS arm64 上 `cargo test --workspace --all-features` 共 **211 passed, 0 failed, 1 ignored**（80 个单元测试、127 个集成测试、4 个 doctest；限时阶梯压测默认忽略）。`cargo llvm-cov --summary-only --fail-under-lines 80` 行覆盖率 **98.18%**（7040 行中 128 行未覆盖），LLVM 提示 `36 functions have mismatched data`。

OrbStack Debian 13 arm64 额外对照（A 为 `ce8b53b`，B 为合并候选，测试配置与断言不变）：

- 默认并发全量复测中，B 三轮分别失败 3、1、1 项，曾出现 50ms 公网 MTU 吞吐 `6.36 < 7 MiB/s`、窗口未超过 2 MiB 和 `burst conn timeout`。最后一轮 A、B 分别为 205 通过 / 4 失败、210 通过 / 1 失败，均另有 1 个忽略。B 的 RTT 套件 7/7 通过，剩余失败为突发连接超时。串行全量测试两版也都复现突发连接超时和多流窗口未超过 2 MiB。
- 仅对弹性预算与 RTT 套件按 `ABBA BAAB` 交叉复测，各 4 轮。突发连接超时 A/B 为 3/4、4/4 轮，多流窗口未达标 3/4、1/4 轮。RTT 套件分别有 3 轮、1 轮未通过；B 的失败轮出现 10ms 批量重传 50 包、50ms 公网 MTU 重传率 10.24% 和单连接窗口未达标。单独交错复测 128 KiB 传输，两版均 8/8 通过，10ms 均无重传。样本不足以判断失败概率变化。

**各分支合并前的独立实测**（不计入上方汇总）：

- **流拆分单项验证（PR #34）**：`cargo test --workspace --all-features` 共 **209 passed, 0 failed, 1 ignored**（79 个单元测试、126 个集成测试及 4 个 doctest 通过；限时压测默认忽略）。单独复跑的 `cargo test --doc --all-features` 4/4 通过，不重复计数。
- **行覆盖率**：macOS 上 `cargo llvm-cov --fail-under-lines 80 --summary-only` 复测通过，行 **98.13%**（6958 行中 130 行未覆盖）、函数 `98.69%`、区域 `97.96%`，含 `src/` 下的单元测试。LLVM 提示 `17 functions have mismatched data`，独立构建的主线也有同类警告；不以覆盖率微小差异判断优劣。
- **流拆分插桩时的 RTT 波动**：一次覆盖率运行中，4 MiB 公网 MTU、100ms RTT 重传 `395/3535 = 11.17%`，超出原有 `10%` 上限。用主线和本次相同插桩配置的 RTT 测试程序按 `ABBA BAAB` 交错复测两组，每版 8 轮均为 7/7；该档重传率中位数 `0.66% → 0.60%`、最高 `4.99% → 4.59%`。完整覆盖率复跑通过，未放宽断言或排除场景。
- **遥测单项验证（PR #35）**：`68c0308` 在 macOS arm64 上运行 `cargo test --workspace --all-features` 共 **197 passed, 0 failed, 1 ignored**（72 个单元测试、122 个集成测试、3 个 doctest；未单独运行默认忽略的限时压测）。Linux arm64 首次在 `blackbox_elastic_budget_test` 出现两项失败，使用 `--no-fail-fast` 完整复测得到相同的 197 通过、1 忽略。两版对照仍可复现多流窗口未超过 2 MiB 和突发连接超时，见[黑盒测试报告第 1 节](blackbox-testing.md)。
- **行覆盖率**：`cargo llvm-cov --fail-under-lines 80 --summary-only` 报告 **98.12%**（6799 行中 128 行未覆盖），通过 80% 门槛。LLVM 同时提示 `49 functions have mismatched data`，不据此解读与拆分后 98.09% 的微小差异。
- **快照大小**：Linux arm64 下用 `size_of` 对照，`ConnectionStats` 从 80 增至 112 字节，`EndpointStats` 从 16 增至 32 字节。这是按值返回的结构体大小，不是连接 RSS 增量或稳定 ABI 承诺。

| 测试套件 | 用例数 | 默认运行 | 覆盖重点 |
| :--- | ---: | :--- | :--- |
| 单元测试（`src/`） | 80 | 是 | 协议编解码、重组缓冲、预算池、可靠性状态机、`AutoTuneWindow`、双栈绑定、取消写入、满通道补 FIN、信用去重、在途字节与最小 RTT、端点准入计数 |
| 文档测试（`src/lib.rs`） | 4 | 是 | 公开 API 示例，含同流跨任务写入和并发接收 |
| `tests/smoke_test.rs` | 2 | 是 | 基础收发与优雅关闭、非法配置与畸形包容错 |
| `tests/blackbox_functional_test.rs` | 10 | 是 | 双向半关闭、多流独立、统计与迁移、空闲超时、自定义分片与在途上限 |
| `tests/blackbox_boundary_test.rs` | 12 | 是 | 配置校验边界矩阵、协议极端字段与 2500 轮确定性 fuzz、缓冲重叠模型校验 |
| `tests/blackbox_concurrency_test.rs` | 6 | 是 | 多客户端多流并发、同 stream ID 竞态、并发 flush、连接限额拒绝与恢复计数、丢包并发 |
| `tests/blackbox_flow_control_test.rs` | 12 | 是 | 不读内存有界、丢弃流、多流与连接总窗口、共享收发池重平衡、accept 队列满时的拒绝与恢复计数 |
| `tests/blackbox_stream_split_test.rs` | 5 | 是 | 跨任务全双工、满窗丢弃读半部后反向回包、自动 FIN 后读完响应、首帧前停止发送、整窗迟到后下一条流恢复 |
| `tests/blackbox_rtt_test.rs` | 7 | 是 | 10–300ms RTT 回显/批量/流控、PMTU 预热、200ms TLP、公网 MTU 4 MiB、50ms 单连 16 MiB 弹性突破 |
| `tests/blackbox_elastic_budget_test.rs` | 10 | 是 | 单连 60% 封顶、多连均分与突发新连平滑收缩、收发双向快扩与折半衰减、慢读护栏、显式 `Some` 覆盖、200ms 高 RTT 稳定、竞争防陈旧目标瞬跳 |
| `tests/blackbox_dualstack_test.rs` | 14 | 是 | IPv4+IPv6 双栈绑定/回滚、`IPV6_V6ONLY`、跨族迁移、同 CID 并发首包、共享连接限额 |
| `tests/blackbox_brutal_test.rs` | 6 | 是 | PMTU 黑洞回退、极小窗口、配置 RTO、连续 TLP、淘汰 PN 延迟 ACK、超窗丢弃恢复 |
| `tests/blackbox_budget_brutal_test.rs` | 5 | 是 | 4 连接/4 流动态份额重平衡、关闭/drop 唤醒阻塞写、未知 CID 纯 ACK 过滤 |
| `tests/blackbox_lifecycle_test.rs` | 14 | 是 | 关闭与 drop 传播、致命接收错误、迁移失败恢复、活跃流与在途字节、PMTU 探测确认及双端迁移重置、帧全变体往返 |
| `tests/blackbox_idle_timeout_test.rs` | 4 | 是 | 持续流量续期、畸形包不续期、连接间隔离、迁移后空闲关闭 |
| `tests/e2e_test.rs` + 6 个专项 `repro_*.rs` | 20 | 是 | 30%–70% 丢包+迁移 SHA-256、150ms WAN RTT 及 Issue #1/#2/#11/#23/#25 回归 |
| `tests/performance_stress_test.rs` | 1 | `#[ignore]` | 100s 限时 64B 回显阶梯压测（1→4→16→64→128→1 并发，完整说明见 [blackbox-testing.md](blackbox-testing.md)） |

## 7. 复现命令

```bash
# 全量测试（含所有默认黑盒与回归测试）与覆盖率检查
cargo test --workspace --all-features
cargo test --doc --all-features
cargo llvm-cov --fail-under-lines 80 --summary-only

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
