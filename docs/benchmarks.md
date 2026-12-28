# 性能基准与验证报告

> **验收口径**：以 `10 / 50 / 100 / 200 / 300ms` RTT 与隔离 Linux `tc netem` 广域网弱网实测为主，0 RTT 本地回环仅作参考。本报告仅记录当前版本的实测数据与复现方法；历史版本变更与演进对比见 [docs/update/](update/unreleased.md)。

## 1. 测试环境与当前默认配置

- **环境与工具链**：Rust `1.101.0`（edition 2024），Criterion 使用 `bench` profile 与 Tokio 多线程运行时。Linux 实测环境为 Apple M1 Pro 上的 OrbStack Debian 13（`7.2.12-orbstack` arm64、4 vCPU、独立网络命名空间 `unshare -Urn` / `ip netns`，内核默认 `rmem_default = 229376 B`）；另附 Apple M1 Pro macOS 27.2.0 arm64 的全量测试、覆盖率与内存探针实测。不同系统的 UDP 栈与调度机制不同，跨平台表格不直接混比。
- **统计口径**：两条完整 Criterion 基准命令共 17 项 RTT、8 项 0 RTT 回环，每项 10 个样本。对 `sample.json` 的每组 `times / iters` 取中位数，不剔除离群值。按传输量除以未舍入的中位耗时计算应用吞吐，`1 MiB/s = 8.388608 Mbps`，不含协议头或重传流量。
- **默认传输配置**：
  - `max_chunk_size = 1337`（安全起步）+ DF 位隔离 + 独立非业务 `Frame::PmtuProbe` DPLPMTUD（公网 1500B MTU 自动阶梯升至 `1437B` / IPv6 隧道兜底 `1417B` 并具备上界收敛，巨帧路径支持 `4096 / 9181B`，遇 `EMSGSIZE` 立即收敛停止且零回退）；
  - BBRv2 带宽-延迟积拥塞控制（`initial_cwnd_bytes = 128 KiB`、`min_cwnd_bytes = 16 KiB`；仅在 `blocked_send_streams.is_empty()` 时标记 `app_limited` 避免流控阻塞污染带宽估计；含浅队列 `< 1×BDP` 轮次尾丢检测与 `Cruise` 因果弹性自愈）+ 统一 `BytePacer`（`PACING_MAX_BURST_BYTES = 256 KiB` 线性自适应，`srtt < 1ms` 自动绕过）+ 批量 UDP 收发（批上限 64）；
  - 混合 Range + 128-bit Bitmap 非破坏性 ACK（`RecvPnWindow` 1024-bit 滑动窗口，事件驱动 ACK 节流并与流控帧同包合并）+ RFC 9002 §5.3 去噪 RTT + RACK-TLP / Spurious Loss 自适应乱序恢复（单次发送取号消除 PN 空洞）+ 重传 Pacing 化；
  - 全局动态弹性预算：`global_buffer_bytes = 256 MiB` 按 `send_budget_ratio = 50%` 拆分收发池，内置 **Light/Heavy 两级防饥饿池核算**（`LIGHT_CONN_RESERVE_BYTES = 256 KiB`，轻载与重载并存时保护大流不被稀释，低并发或满载退化为全员均分，总预算严格 `<= global_buffer_bytes`），`single_conn_budget_ratio = 60%` 单连封顶（留 `40%` 突发热备），`max_send_buffer_bytes` / `max_conn_recv_bytes` / `max_inflight_bytes` 默认均为 `None`（`2 MiB` 起步，双向 `AutoTuneWindow` 引入 `[0.20, 0.25)` 滞回死区、缩容冷却期与 `srtt == None` 100ms 采样窗下限，保底 `64 KiB`；初始对端流控窗维持 `64 KiB`，接收端按 `prev_span` 阈值消除 `[16 KiB, 64 KiB)` 扩窗死锁区，写命令通道容量 `WRITE_CHANNEL_CAPACITY = 64` 且首写即激活发送预算）；发送侧支持非连续 SACK 区间即时去重释放预算；
  - 恢复与可选 FEC：默认 `rto = 70ms`（PTO 指数退避）、RTT 自适应失活宽限 `clamp(10ms, 1.5s, 2 × srtt)`、`fec_mode = FecMode::Off`（0% 冗余，按需可开启 `Adaptive` / `TailOnly`）。
- **延迟代理**：`tests/common/rtt_proxy.rs` 保序 FIFO 本地 UDP 延迟代理，按 `RTT / 2` 双向注入延迟；公网 MTU 场景强制限制 UDP 载荷 ≤ `1472B`（对应标准 1500B IPv4 MTU）。

## 2. 广域网弱网 `tc netem` 实测（OrbStack Debian 13，MTU 1500B）

使用独立 `ip netns` + veth pair（`MTU = 1500B`，`tc clsact u32` 静默丢弃 `MF=1` IPv4 分片以还原公网不可分片路径，双向 `tc netem` 限速与延迟注入，静态 ARP，全量 SHA-256 端到端校验），通过 `./scripts/orb_wan_bench.sh`（`release`、`--example wan_netem_bench`）采集 3 轮中位数。延迟为双向对称 `RTT / 2`；`data` 场景仅数据方向注入丢包，`bidir` 场景双向同率丢包；持续推流场景每轮推流 `5s` 后 `finish()` + `flush()`。

### 2.1 标准 100 Mbps 12 档矩阵

- **全矩阵几何平均有效吞吐 (`geomean_goodput_mib_s`)**：**`9.211 MiB/s`**（`77.27 Mbps`；`data` 8 档 `9.268 MiB/s`，`bidir` 4 档 `9.098 MiB/s`）；
- **发包效率与内存表现**：全矩阵平均重传率 **`9.33%`**（全 12 档 `Retx/Loss = 0.99x–1.02x`），平均双向字节放大 **`1.147x`**，全 12 档 `pmtu_chunk_size` 均稳升至 `1437B` 且零分片；200ms 档客户端峰值 RSS 稳定在 **`15.9–28.1 MiB`**，发送缓冲峰值 `4.00–16.00 MiB`。

| 场景 (RTT/丢包/方向) | Goodput 中位数 (min–max) | 折合 Mbps | 重传率 `retx/sent` (vs 丢包倍数) | 双向总包/MiB (`tot/MiB`) | 双向字节放大 `wire/app` | 峰值 RSS C/S | 峰值缓冲 Send/Recv |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `100ms/1%/data` | **10.375 MiB/s** (10.202–10.385) | 87.03 | `1.00%` (`1.00x`) | `780.6` | `1.040x` | `10.4 / 9.9 MiB` | `4.00 / 4.50 MiB` |
| `100ms/5%/data` | **10.058 MiB/s** (9.938–10.130) | 84.37 | `5.05%` (`1.01x`) | `811.2` | `1.090x` | `16.9 / 12.1 MiB` | `8.00 / 5.11 MiB` |
| `100ms/10%/data` | **9.950 MiB/s** (9.899–10.066) | 83.47 | `9.93%` (`0.99x`) | `855.4` | `1.149x` | `17.9 / 12.1 MiB` | `8.00 / 5.93 MiB` |
| `100ms/20%/data` | **9.622 MiB/s** (9.471–9.641) | 80.71 | `19.86%` (`0.99x`) | `956.3` | `1.291x` | `18.6 / 16.5 MiB` | `8.00 / 9.64 MiB` |
| `200ms/1%/data` | **9.195 MiB/s** (9.175–9.204) | 77.13 | `1.02%` (`1.02x`) | `779.8` | `1.040x` | `15.9 / 12.0 MiB` | `8.00 / 6.57 MiB` |
| `200ms/5%/data` | **8.932 MiB/s** (8.869–9.010) | 74.93 | `5.12%` (`1.02x`) | `813.1` | `1.091x` | `17.7 / 17.1 MiB` | `8.00 / 9.86 MiB` |
| `200ms/10%/data` | **8.386 MiB/s** (8.248–8.468) | 70.35 | `9.91%` (`0.99x`) | `854.8` | `1.149x` | `18.9 / 20.3 MiB` | `8.00 / 11.79 MiB` |
| `200ms/20%/data` | **7.908 MiB/s** (7.827–8.066) | 66.34 | `19.96%` (`1.00x`) | `971.3` | `1.293x` | `22.3 / 24.8 MiB` | `8.00 / 17.47 MiB` |
| `100ms/5%/bidir` | **10.205 MiB/s** (10.204–10.286) | 85.60 | `5.05%` (`1.01x`) | `810.4` | `1.090x` | `17.1 / 11.7 MiB` | `8.00 / 5.30 MiB` |
| `100ms/20%/bidir` | **9.465 MiB/s** (8.775–9.480) | 79.39 | `20.02%` (`1.00x`) | `956.7` | `1.293x` | `18.2 / 16.1 MiB` | `8.00 / 8.74 MiB` |
| `200ms/5%/bidir` | **8.803 MiB/s** (8.509–8.832) | 73.85 | `4.99%` (`1.00x`) | `812.7` | `1.090x` | `17.5 / 15.5 MiB` | `8.00 / 9.35 MiB` |
| `200ms/10%/bidir` | **8.060 MiB/s** (7.636–8.664) | 67.61 | `10.06%` (`1.01x`) | `857.2` | `1.151x` | `28.1 / 23.6 MiB` | `16.00 / 15.16 MiB` |
| **12 档汇总** | **GeoMean `9.211 MiB/s`** | **77.27** | **均值 `9.33%`** | — | **均值 `1.147x`** | 有界稳定 | 有界稳定 |

### 2.2 500 Mbps 高带宽、抖动、乱序与浅队列瓶颈

#### 高带宽、抖动、乱序与典型浅队列（RTT = 100ms，5s × 3 轮中位数）

| 场景（MTU 1500B） | Goodput 中位数 (min–max) | 折合 Mbps | 重传率 (`spur`) | 双向总包/MiB (`tot/MiB`) | 双向字节放大 `wire/app` | 峰值 RSS C/S | 峰值缓冲 Send/Recv |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `500M 0% loss (lim=50000)` | **51.172 MiB/s** (51.157–51.243) | 429.26 | `0.00%` (`0`) | `754.8` | `1.025x` | `43.3 / 6.6 MiB` | `32.00 / 0.20 MiB` |
| `500M 5% loss (lim=50000)` | **48.925 MiB/s** (48.447–49.018) | 410.41 | `5.01%` (`0`) | `792.4` | `1.085x` | `59.4 / 52.9 MiB` | `32.00 / 43.96 MiB` |
| `100M ±5ms jitter (0% loss)` | **10.646 MiB/s** (10.589–10.676) | 89.30 | `0.04%` (`18`) | `772.6` | `1.027x` | `14.2 / 6.9 MiB` | `8.00 / 0.48 MiB` |
| `100M 15% reorder (0% loss)` | **10.736 MiB/s** (10.723–10.748) | 90.06 | `0.10%` (`42`) | `792.3` | `1.036x` | `7.6 / 7.0 MiB` | `2.00 / 1.64 MiB` |
| `100M lim=150`（`< 0.5×BDP`） | **3.478 MiB/s** (3.442–3.478) | 29.17 | `10.40%` (`0`) | `909.5` | `1.159x` | `7.5 / 6.7 MiB` | `2.00 / 1.70 MiB` |
| `500M lim=2000`（`< 1×BDP`） | **43.574 MiB/s** (41.830–44.318) | 365.52 | `8.56%` (`0`) | `825.3` | `1.123x` | `32.7 / 33.3 MiB` | `16.00 / 27.64 MiB` |

#### 补充抖动、乱序与浅队列梯度（RTT = 100ms，0% 随机丢包，MTU 1500B）

| 场景 | Goodput 中位数 | 重传率 | 双向总包/MiB (`tot/MiB`) | 双向字节放大 `wire/app` | 峰值 RSS C/S |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `100M ±2ms jitter` | **10.582 MiB/s** | `0.00%` | `769.7` | `1.026x` | `22.1 / 6.2 MiB` |
| `100M ±10ms jitter` | **10.683 MiB/s** | `0.07%` | `768.4` | `1.028x` | `22.3 / 7.4 MiB` |
| `100M 1% reorder` | **9.651 MiB/s** | `0.10%` | `770.5` | `1.027x` | `14.1 / 7.7 MiB` |
| `500M ±5ms jitter` | **52.049 MiB/s** | `0.71%` | `757.6` | `1.036x` | `88.8 / 9.3 MiB` |
| `100M lim=1000`（深队参考） | **10.270 MiB/s** | `3.16%` | `784.9` | `1.060x` | `22.9 / 7.4 MiB` |
| `100M lim=300`（`< 1×BDP`） | **6.536 MiB/s** | `13.21%` | `886.4` | `1.185x` | `15.2 / 8.7 MiB` |
| `100M lim=80`（极浅队列） | **1.763 MiB/s** | `17.54%` | `960.9` | `1.262x` | `7.4 / 6.9 MiB` |
| `500M lim=800`（`< 0.4×BDP`） | **18.061 MiB/s** | `12.79%` | `853.5` | `1.177x` | `26.9 / 16.4 MiB` |
| `500M lim=400`（极浅队列） | **8.846 MiB/s** | `10.70%` | `835.5` | `1.150x` | `15.1 / 10.4 MiB` |

#### 500 Mbps 12 档弱网矩阵（`--rate-mbps 500 --queue-limit 50000 --rounds 3 --duration-secs 5`）

| 场景 (RTT/丢包/方向) | Goodput 中位数 | 折合 Mbps | 重传率 (vs 丢包倍数) |
| :--- | ---: | ---: | ---: |
| `100ms/1%/data` | **50.840 MiB/s** | 426.48 | `1.01%` (`1.01x`) |
| `100ms/5%/data` | **49.568 MiB/s** | 415.81 | `5.03%` (`1.01x`) |
| `100ms/10%/data` | **47.720 MiB/s** | 400.31 | `9.95%` (`0.99x`) |
| `100ms/20%/data` | **44.767 MiB/s** | 375.53 | `20.04%` (`1.00x`) |
| `200ms/1%/data` | **44.396 MiB/s** | 372.42 | `1.01%` (`1.01x`) |
| `200ms/5%/data` | **43.050 MiB/s** | 361.13 | `4.99%` (`1.00x`) |
| `200ms/10%/data` | **40.130 MiB/s** | 336.63 | `10.03%` (`1.00x`) |
| `200ms/20%/data` | **29.934 MiB/s** | 251.11 | `19.99%` (`1.00x`) |
| `100ms/5%/bidir` | **49.449 MiB/s** | 414.81 | `4.99%` (`1.00x`) |
| `100ms/20%/bidir` | **44.252 MiB/s** | 371.22 | `20.10%` (`1.01x`) |
| `200ms/5%/bidir` | **41.779 MiB/s** | 350.46 | `5.06%` (`1.01x`) |
| `200ms/10%/bidir` | **39.794 MiB/s** | 333.81 | `10.01%` (`1.00x`) |
| **全矩阵 GeoMean** | **43.425 MiB/s** | **364.28** | 平均 `9.35%` / 放大 `1.170x` |

#### 单 Endpoint 多连接并发扩展性（500 Mbps / 100ms / 1% / data）

使用 `examples/wan_netem_bench.rs` 的 `--conns N` 单 Endpoint 多连接模式实测（`DemuxRouter` 按 `CID` 聚批路由）：

| 并发连接数 | 聚合 Goodput | 折合 Mbps | 重传率 | Client CPU / RSS | Server CPU / RSS |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 conn | **`49.866 MiB/s`** | `418.3 Mbps` | `1.01%` | `48.6%` / `85.2 MiB` | `32.2%` / `30.7 MiB` |
| 4 conns | **`51.310 MiB/s`** | `430.4 Mbps` | `1.03%` | `61.7%` / `90.5 MiB` | `43.0%` / `27.9 MiB` |
| 8 conns | **`51.224 MiB/s`** | `429.7 Mbps` | `1.02%` | `65.5%` / `90.1 MiB` | `45.7%` / `28.6 MiB` |

### 2.3 200ms RTT 大包（50 MiB）与冷/热态小包（1000 × 256B）

#### 200ms RTT 50 MiB 大包传输（100 Mbps，MTU 1500B，3 轮中位数）

| 场景 (`200ms/data`, 50 MiB) | Goodput 中位数 (min–max) | 重传率 | 客户端峰值 RSS | 双向放大 `wire/app` |
| :--- | ---: | ---: | ---: | ---: |
| `0%` loss | **9.612 MiB/s** (9.556–9.614) | `0.01%` | `14.2 MiB` | `1.026x` |
| `1%` loss | **9.122 MiB/s** (8.992–9.134) | `1.00%` | `17.1 MiB` | `1.039x` |
| `5%` loss | **8.572 MiB/s** (8.380–8.639) | `5.07%` | `18.3 MiB` | `1.091x` |
| `10%` loss | **8.385 MiB/s** (8.329–8.529) | `9.90%` | `21.9 MiB` | `1.149x` |

#### `1000 × 256B` 冷启动小包 `tc netem` 实测（200ms RTT，100 Mbps，512 MiB 全局池，3 轮中位数）

命令参数：`wan_netem_bench --bytes 256000 --chunk-bytes 256 --global-buffer-mb 512`，全量 SHA-256 校验通过。

| 丢包档 (`200ms/data`) | 完成耗时中位数 (min–max) | 有效吞吐 | 总发包 `cli` (重传) | 重传率 | 双向放大 `wire/app` | 客户端峰值 RSS |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `0%` loss | **474.6 ms** (472.8–474.8) | `0.515 MiB/s` | `259` (`2`) | `0.77%` | `1.041x` | `4.4 MiB` |
| `1%` loss | **642.7 ms** (476.3–655.5) | `0.380 MiB/s` | `251` (`3`) | `1.20%` | `1.045x` | `4.4 MiB` |
| `5%` loss | **882.2 ms** (688.2–1077.7) | `0.277 MiB/s` | `253` (`16`) | `5.88%` | `1.099x` | `4.4 MiB` |
| `10%` loss | **876.7 ms** (868.1–882.8) | `0.279 MiB/s` | `241` (`25`) | `9.65%` | `1.136x` | `4.4 MiB` |

- **冷/热态与换流黑盒实测**（`blackbox_elastic_scale_test::elastic_cold_vs_warm_small_packets_200ms_rtt_0_and_10pct_loss`，200ms RTT × 1472B MTU）：
  - macOS：`cold_0 = 481.4 ms`、`warm_same_0 = 282.3 ms`、`warm_new_0 = 467.0 ms`、`cold_10 = 884.2 ms`；
  - OrbStack Debian 13：`cold_0 = 477.6 ms`、`warm_same_0 = 277.2 ms`、`warm_new_0 = 459.7 ms`、`cold_10 = 1080.8 ms`。

### 2.4 稳态防抖、高低并发扩缩容与可选 XOR FEC 说明

- **`AutoTuneWindow` 稳态防抖**（`connection::auto_tune::tests::auto_tune_zero_oscillation_across_steady_rates_128_to_1024_kib_per_rtt`）：12 秒稳态模拟下，`128 / 256 / 512 / 768 KiB/RTT` 档位窗口切换次数为 **`0 次`**；`1024 KiB/RTT` 仅首次扩容至 4 MiB（**`1 次`** 切换）后稳定不回落。
- **`1 → 128 → 1` 动态并发扩缩容**（`blackbox_elastic_scale_test::elastic_budget_scales_1_to_128_to_1_bounded_and_recovers`）：
  - macOS：`phaseA=(cwnd=7513K, send=4664K)` → `phaseB_128=(peak_send=8192K, peak_recv=3083K)`（严格 `<= 16 MiB` 单向池）→ `phaseC=(cwnd=7419K, send=4245K)` 完整恢复；
  - OrbStack Debian 13：`phaseA=(cwnd=2481K, send=3908K)` → `phaseB_128=(peak_send=8192K, peak_recv=2885K)` → `phaseC=(cwnd=4096K, send=4096K)`。
- **混合并发防饥饿**（`blackbox_elastic_scale_test::elastic_mixed_heavy_bulk_plus_light_burst_and_slow_reader_fairness`）：32 MiB 全局池（16 MiB 发 + 16 MiB 收）下同时运行 1 条 12 MiB 重载大流 + 32 条 256B 轻量短连 + 1 条慢读连接，大流稳定维持 `> 2 MiB` 窗口（未被稀释至 `16 MiB / 34 ≈ 480 KiB`），全部连接零死锁完成且总缓冲严守上限。
- **可选系统码 XOR FEC 选型说明（默认 `FecMode::Off`）**：
  - 100 Mbps 12 档持续大流下，开启 `Adaptive { loss_threshold_pct: 10, group_size: 8 }` 时校验包带宽占用导致全矩阵 GeoMean 净降 `-6.9%`（`9.640 → 8.978 MiB/s`，双向放大 `1.168x → 1.198x`）；500 Mbps `200ms/data` 10%/20% 丢包下净降 `-18.5%`；
  - 高丢包短流（`100 Mbps / 200ms / 20%`，256 KiB，5 轮）下，完成时间中位数 / 最大值由 `Off` 的 `1115.3 / 1502.2 ms` 缩短至 `Adaptive` `1078.4 / 1151.4 ms`、`TailOnly` `933.6 / 1104.9 ms`；
  - **结论**：带宽受限/持续大流场景默认关闭 XOR FEC（`EndpointConfig::fec_mode = FecMode::Off`，0% 冗余、零额外内存）；高丢包、延迟敏感短流可按需显式开启 `Adaptive` 或 `TailOnly`（解码器单连接硬封顶 16 组 + 64 源包）。

## 3. 带 RTT Criterion 基准实测（10–300ms，release，10 samples）

以下在 OrbStack Debian 13 隔离网络命名空间空载串行采集（Rust `1.101.0`，`sample.json` 中位数）。每次迭代包含端点创建、传输和关闭；UDP 代理双向各延迟 `RTT / 2`，4 MiB 与 16 MiB 组将 UDP 载荷限制为 1472 B（对应 IPv4 MTU 1500 B）。

### 3.1 公网 1500B MTU 大载荷持续传输（`spate_rtt_large_throughput`，16 MiB 单流）

| RTT (ms) | 中位耗时 (ms) | 吞吐 (MiB/s) | 速率 (Mbps) |
| ---: | ---: | ---: | ---: |
| 10 | 293.76 | **54.47** | 456.89 |
| 50 | 633.03 | **25.28** | 212.03 |
| 100 | 1059.37 | **15.10** | 126.70 |
| 200 | 1833.40 | **8.73** | 73.21 |
| 300 | 2751.66 | **5.82** | 48.78 |

### 3.2 短流延迟、冷启动吞吐与 4 MiB 公网 MTU

覆盖基准组：`spate_rtt_latency`（3 KiB 回显）、`spate_rtt_throughput`（128 KiB 冷启动）、`spate_rtt_internet_mtu_throughput`（4 MiB 公网 MTU，仅定义 50/100ms 两档）。

| RTT (ms) | 3 KiB 回显 (ms) | 128 KiB (ms) | 128 KiB (MiB/s) | 4 MiB (ms) | 4 MiB (MiB/s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | **13.67** | **27.89** | **4.482** | — | — |
| 50 | **53.82** | **110.59** | **1.130** | 402.86 | 9.93 |
| 100 | **103.95** | **217.61** | **0.574** | 665.74 | **6.01** |
| 200 | **203.94** | **429.05** | **0.291** | — | — |
| 300 | **304.43** | **638.70** | **0.196** | — | — |

## 4. 带 RTT 黑盒测试实测（`tests/blackbox_rtt_test.rs`）

与 Criterion 不同，黑盒用例在指定收发操作前后计时，校验数据完整性、时延上限与重传阈值。

**macOS 27.2.0 arm64**（Apple M1 Pro，Rust `1.101.0`）：`cargo test --test blackbox_rtt_test -- --nocapture` 独立运行 **8/8 通过（2.15s）**。

| RTT | 3 KiB 回显耗时（重传包） | 128 KiB 批量耗时（重传包） | 256 KiB 流控窗口更新耗时 | 专项场景实测 |
| ---: | :--- | :--- | :--- | :--- |
| 10ms | 15.77 ms（0） | 29.92 ms（0） | 47.42 ms | PMTU 预热合并 ≤ `chunk_size + 35`，探测升至 `4096B` |
| 50ms | 55.28 ms（0） | 112.38 ms（0） | 167.26 ms | 4 MiB 公网 MTU：`13.77 MiB/s`（`0.00%` 重传，`cwnd = 3.42 MiB`）；16 MiB 单连弹性：`39.83 MiB/s`（`cwnd = 8.00 MiB`） |
| 100ms | 105.97 ms（1） | 217.46 ms（1） | 325.02 ms | 4 MiB 公网 MTU：`7.03 MiB/s`（`0.03%` 重传，`cwnd = 3.19 MiB`）；`±5ms jitter`：`0.27%`（`spurious=7`）；`15% reorder`：`0.97%`（`spurious=29`） |
| 200ms | 205.86 ms（2） | 433.46 ms（2） | 637.07 ms | 尾包丢失 TLP 恢复：`629.25 ms`（上限 `750 ms`） |
| 300ms | 307.67 ms（3） | 643.02 ms（3） | 963.07 ms | — |

**隔离 Linux**（OrbStack Debian 13 arm64、4 vCPU、`unshare -Urn`）：全量测试中 `blackbox_rtt_test` **8/8 通过（4.41s）**；串行 `cargo test --test blackbox_rtt_test -- --nocapture --test-threads=1` **8/8 通过（8.72s）**（注：4 vCPU 并发抢占下 `100ms 15% reorder` 存在偶发略超 3% 阈值的调度抖动，串行及空载全量稳定通过）。

| RTT | 3 KiB 回显耗时（重传包） | 128 KiB 批量耗时（重传包） | 256 KiB 流控窗口更新耗时 | 专项场景实测 |
| ---: | :--- | :--- | :--- | :--- |
| 10ms | 14.96 ms（0） | 26.38 ms（0） | 47.26 ms | PMTU 预热合并通过 |
| 50ms | 61.68 ms（0） | 109.79 ms（0） | 171.95 ms | 4 MiB 公网 MTU：`11.44 MiB/s`（`2.25%` 重传，`cwnd = 3.11 MiB`）；16 MiB 单连弹性：`24.22 MiB/s`（`cwnd = 8.00 MiB`） |
| 100ms | 111.31 ms（1） | 218.09 ms（1） | 324.29 ms | 4 MiB 公网 MTU：`6.27 MiB/s`（`1.37%` 重传，`cwnd = 3.17 MiB`）；`±5ms jitter`：`0.27%`（`spurious=7`）；`15% reorder`：`2.89%`（`spurious=29`） |
| 200ms | 207.50 ms（2） | 430.86 ms（2） | 637.57 ms | 尾包丢失 TLP 恢复：`625.63 ms`（上限 `750 ms`） |
| 300ms | 306.38 ms（3） | 645.94 ms（3） | 952.68 ms | — |

## 5. 0 RTT 本地回环吞吐（参考，非主要验收）

同一 OrbStack Debian 13 隔离网络命名空间环境，回环不注入延迟。`spate_throughput` 无丢包传输 50 MiB；`spate_loss_throughput` 通过客户端出站 xorshift64* 过滤器模拟丢包，每次传输 10 MiB。当前默认传输策略以真实广域网有效吞吐与浅队列尾丢保护为优先（不采用盲目多副本冗余发包），因此 0 RTT 极端人工丢包（30%–70%）速率仅作回环参考。

| 丢包率 | 传输量 (MiB) | 中位耗时 (ms) | 吞吐 (MiB/s) | 速率 (Mbps) |
| ---: | ---: | ---: | ---: | ---: |
| 0% | 50 | 45.886 | 1089.65 | 9140.65 |
| 0.1% | 10 | 5.460 | **1831.43** | 15363.11 |
| 1% | 10 | 7.698 | 1299.10 | 10897.63 |
| 5% | 10 | 12.677 | **788.86** | 6617.44 |
| 10% | 10 | 15.767 | 634.22 | 5320.21 |
| 30% | 10 | 96.604 | 103.52 | 868.35 |
| 50% | 10 | 263.882 | 37.90 | 317.89 |
| 70% | 10 | 2616.620 | 3.82 | 32.06 |

## 6. 每连接内存开销实测（`examples/inflight_mem_probe.rs`，64 连接，release）

通过独立子进程观测 64 条并发连接的 RSS 增量，整体严格受 `global_buffer_bytes = 256 MiB` 有界约束。

### 6.1 OrbStack Debian 13 Linux（arm64，4 vCPU，`base = 2.8 MiB`）

| 场景 | 峰值 RSS | 总增量 | 每连接内存 |
| :--- | ---: | ---: | ---: |
| 空闲连接基线（`idle baseline`） | 6.0 MiB | 3.2 MiB | **0.05 MiB** |
| 默认配置正常实时收发（`default config live`） | 235.6 MiB | 232.8 MiB | **3.64 MiB** |
| 默认配置单向发送 1 流（`default send 1 stream`） | 236.0 MiB | 233.2 MiB | **3.64 MiB** |
| 默认配置单向发送 4 流（`default send 4 streams`） | 294.2 MiB | 291.4 MiB | **4.55 MiB** |
| 默认配置单向接收 1 流 / 4 流（`default recv`） | 140.4 / 140.7 MiB | 137.6 / 137.8 MiB | **2.15 / 2.15 MiB** |
| 黑洞在途限额 512 KiB / 2 MiB（`blackhole`） | 173.4 / 185.5 MiB | 170.6 / 182.6 MiB | **2.67 / 2.85 MiB** |
| 实时收发 512 KiB / 2 MiB（`live cwnd=512 chunk=9181`） | 213.8 / 231.3 MiB | 210.9 / 228.5 MiB | **3.30 / 3.57 MiB** |
| 实时收发 2 MiB（`live cwnd=128 chunk=9181 / 1337`） | 236.5 / 222.2 MiB | 233.7 / 219.4 MiB | **3.65 / 3.43 MiB** |

### 6.2 macOS 27.2.0 arm64（Apple M1 Pro，`base = 2.5 MiB`）

| 场景 | 峰值 RSS | 总增量 | 每连接内存 |
| :--- | ---: | ---: | ---: |
| 空闲连接基线（`idle baseline`） | 6.4 MiB | 3.9 MiB | **0.06 MiB** |
| 默认配置正常实时收发（`default config live`） | 316.0 MiB | 313.5 MiB | **4.90 MiB** |
| 默认配置单向发送 1 流（`default send 1 stream`） | 317.7 MiB | 315.2 MiB | **4.93 MiB** |
| 默认配置单向发送 4 流（`default send 4 streams`） | 282.9 MiB | 280.3 MiB | **4.38 MiB** |
| 默认配置单向接收 1 流 / 4 流（`default recv`） | 141.3 / 140.8 MiB | 138.8 / 138.3 MiB | **2.17 / 2.16 MiB** |
| 黑洞在途限额 512 KiB / 2 MiB（`blackhole`） | 172.9 / 187.0 MiB | 170.4 / 184.5 MiB | **2.66 / 2.88 MiB** |
| 实时收发 512 KiB / 2 MiB（`live cwnd=512 chunk=9181`） | 309.6 / 318.1 MiB | 307.1 / 315.5 MiB | **4.80 / 4.93 MiB** |
| 实时收发 2 MiB（`live cwnd=128 chunk=9181 / 1337`） | 309.9 / 290.5 MiB | 307.4 / 288.0 MiB | **4.80 / 4.50 MiB** |

## 7. 测试套件与代码覆盖率

- **macOS 27.2.0 arm64**（Rust `1.101.0`）：
  - `cargo fmt --all -- --check`、全目标 Clippy（`-D warnings`）与 `cargo test --workspace --all-features --no-fail-fast` 全部一次通过：**251 通过、0 失败、1 默认忽略**（112 单元、135 集成、4 文档；限时压测默认忽略）。独立运行 `cargo test --doc --all-features` `4/4`、`blackbox_rtt_test` `8/8`（`2.15s`）、`blackbox_elastic_budget_test` `10/10`（`7.36s`）、`blackbox_elastic_scale_test` `3/3`（`3.12s`），均不重复计数。
  - `cargo llvm-cov --fail-under-lines 80 --summary-only`：行覆盖率 **96.15%**（10802 行中 416 行未覆盖），函数 **98.13%**（804 中 15 未覆盖），区域 **96.21%**（LLVM 提示 `89 functions have mismatched data`）。
- **OrbStack Debian 13 Linux（arm64、4 vCPU、`unshare -Urn`）**：
  - `cargo test --workspace --all-features --no-fail-fast` 全量一次通过：**251 通过、0 失败、1 默认忽略**（112 单元、135 集成、4 文档），其中 `blackbox_rtt_test` `8/8`（`4.41s`）、`blackbox_elastic_budget_test` `10/10`（`11.66s`）、`blackbox_elastic_scale_test` `3/3`（`3.29s`）。（注：独立高争抢并发运行中 4 vCPU VM 上仍偶发 `15% reorder` 或多流 2 MiB 窗口的时序抖动，空载全量与全部 WAN `tc netem` 实测均一次通过且全量 SHA-256 零错误。）

| 测试套件 | 用例数 | 默认运行 | 覆盖重点 |
| :--- | ---: | :--- | :--- |
| 单元测试（`src/`） | 112 | 是 | 协议编解码（含 Range+Bitmap ACK、`PmtuProbe`、`FecParity`）、重组缓冲、预算池（含 Light/Heavy 两级防饥饿池核算与总上限守恒）、BBRv2（含浅队列尾丢与因果弹性自愈）与 `BytePacer`、可靠性状态机（RACK-TLP / 乱序容忍 / Spurious Loss 闭环回滚 / 单次取号消 PN 空洞 / $O(k)$ 退役索引）、事件驱动 ACK 节流与流控帧合并、PMTU 1500B 阶梯探测与上界收敛、`SendBudget` 非连续 SACK 释放、接收端快读保活与 `[16 KiB, 64 KiB)` 扩窗死锁区消除、`AutoTuneWindow`（含 `128..1024 KiB/RTT` 稳态防抖滞回与 `srtt == None` 100ms 窗下限）、XOR FEC（含 `TailOnly` 批量尾标）、双栈绑定、客户端防迟到控制帧误建入站路由与按 CID 聚批路由、取消写入、满通道补 FIN、保活与端点准入计数 |
| 文档测试（`src/lib.rs`） | 4 | 是 | 公开 API 示例，含空闲保活、关闭通知、同流跨任务写入和并发接收 |
| `tests/smoke_test.rs` | 2 | 是 | 基础收发与优雅关闭、非法配置与畸形包容错 |
| `tests/blackbox_functional_test.rs` | 10 | 是 | 双向半关闭、多流独立、统计与迁移、空闲超时、自定义分片与在途上限 |
| `tests/blackbox_boundary_test.rs` | 12 | 是 | 配置校验边界矩阵、协议极端字段与 2500 轮确定性 fuzz、缓冲重叠模型校验 |
| `tests/blackbox_concurrency_test.rs` | 6 | 是 | 多客户端多流并发、同 stream ID 竞态、并发 flush、连接限额拒绝与恢复计数、丢包并发 |
| `tests/blackbox_flow_control_test.rs` | 12 | 是 | 不读内存有界、丢弃流、多流与连接总窗口、共享收发池重平衡、accept 队列满时的拒绝与恢复计数 |
| `tests/blackbox_stream_split_test.rs` | 5 | 是 | 跨任务全双工、满窗丢弃读半部后反向回包、自动 FIN 后读完响应、首帧前停止发送、整窗迟到后下一条流恢复 |
| `tests/blackbox_rtt_test.rs` | 8 | 是 | 10–300ms RTT 回显/批量/流控、PMTU 预热与 `1437B` 公网 MTU 升档、200ms TLP、公网 MTU 4 MiB、50ms 单连 16 MiB 弹性突破、100ms 抖动/乱序低假重传回归 |
| `tests/blackbox_elastic_budget_test.rs` | 10 | 是 | 单连 60% 封顶、多连均分与突发新连平滑收缩、收发双向快扩与折半衰减、慢读护栏、显式 `Some` 覆盖、200ms 高 RTT 稳定、竞争防陈旧目标瞬跳 |
| `tests/blackbox_elastic_scale_test.rs` | 3 | 是 | `1 → 128 → 1` 动态并发弹性伸缩回归、1 大流 + 32 轻连 + 慢读混合防饥饿公平性回归、200ms RTT/1472B MTU 下 `1000 × 256B` 冷/热态小包（0%/10% 丢包）回归 |
| `tests/blackbox_dualstack_test.rs` | 14 | 是 | IPv4+IPv6 双栈绑定/回滚、`IPV6_V6ONLY`、跨族迁移、同 CID 并发首包、共享连接限额 |
| `tests/blackbox_brutal_test.rs` | 6 | 是 | PMTU 黑洞回退、极小窗口、配置 RTO、连续 TLP、淘汰 PN 延迟 ACK、超窗丢弃恢复 |
| `tests/blackbox_budget_brutal_test.rs` | 5 | 是 | 4 连接/4 流动态份额重平衡、关闭/drop 唤醒阻塞写、未知 CID 纯 ACK 过滤 |
| `tests/blackbox_lifecycle_test.rs` | 14 | 是 | 关闭与 drop 传播、空闲及致命接收错误的关闭原因、迁移失败恢复、活跃流与在途字节、PMTU 探测确认及双端迁移重置、帧全变体往返 |
| `tests/blackbox_idle_timeout_test.rs` | 4 | 是 | 持续流量续期、畸形包不续期、连接间隔离、迁移后空闲关闭 |
| `tests/blackbox_keep_alive_test.rs` | 3 | 是 | 间隔校验、单端保活跨过两次空闲时限后传输、静默对端下仍能回收 |
| `tests/e2e_test.rs` + 6 个专项 `repro_*.rs` | 21 | 是 | 30%–70% 丢包+迁移 SHA-256、150ms WAN RTT、并发等待与二进制关闭原因及 Issue #1/#2/#11/#23/#25 回归 |
| `tests/performance_stress_test.rs` | 1 | `#[ignore]` | 100s 限时 64B 回显阶梯压测（1→4→16→64→128→1 并发，完整说明见 [blackbox-testing.md](blackbox-testing.md#5-限时阶梯压力测试)） |

## 8. 复现命令

```bash
# 全量测试（含所有默认黑盒与回归测试）与覆盖率检查
cargo test --workspace --all-features
cargo test --doc --all-features
cargo llvm-cov --fail-under-lines 80 --summary-only

# 保活与关闭通知：含在途字节与关闭末批 RTT 的 Actor 单元回归
cargo test --lib connection::actor::test_cases::lifecycle
cargo test --test blackbox_keep_alive_test --test blackbox_lifecycle_test --test repro_close_reason

# 流拆分：Actor 单元回归及真实 UDP 黑盒
cargo test --lib connection::actor::test_cases::split
cargo test --test blackbox_stream_split_test

# 带 RTT 黑盒测试（10–300ms）与动态弹性扩缩容黑盒测试（含 1->128->1 并发回归）
cargo test --test blackbox_rtt_test -- --nocapture
cargo test --test blackbox_elastic_budget_test -- --nocapture
cargo test --test blackbox_elastic_scale_test -- --nocapture

# Criterion 基准：16 MiB 公网 MTU 大载荷（10–300ms）、短流 RTT、0 RTT 吞吐与丢包
cargo bench --bench spate_bench -- "spate_rtt_large_throughput" --sample-size 10
cargo bench --bench spate_bench -- "spate_rtt" --sample-size 10
cargo bench --bench spate_bench -- "spate_throughput|spate_loss_throughput" --sample-size 10

# 每连接内存探针（release，独立子进程测量 RSS；支持 PROBE_CONNS / PROBE_FILTER）
cargo run --release --example inflight_mem_probe

# 限时阶梯压力测试（约 100 秒，需显式开启）
cargo test --test performance_stress_test -- --ignored --nocapture --test-threads=1

# OrbStack Debian 13 隔离 tc netem 广域网弱网基准（8+4 矩阵，默认 100Mbps 限速，3 轮重复）
./scripts/orb_wan_bench.sh --mode matrix --rate-mbps 100 --rounds 3 --duration-secs 5 --json-out /tmp/wan_current.json --compare docs/wan_baseline_main.json
# 500 Mbps 高带宽 12 档矩阵（--rate-mbps > 100 时默认队列自动放大至 >= 50000）与多连接并发扩展性压测
./scripts/orb_wan_bench.sh --mode matrix --rate-mbps 500 --queue-limit 50000 --rounds 3 --duration-secs 5
./scripts/orb_wan_bench.sh --mode single --rtt 100 --loss 1 --loss-dir data --rate-mbps 500 --queue-limit 50000 --conns 4 --rounds 3 --duration-secs 5
# 不限速对照模式（--rate-mbps 0）或快速单档验证（例如 200ms RTT × 10% 双向丢包）
./scripts/orb_wan_bench.sh --mode single --rtt 200 --loss 10 --loss-dir bidir --rate-mbps 100 --rounds 3 --duration-secs 5
# 抖动 / 乱序与浅队列瓶颈专项验证（0% 物理随机丢包）
./scripts/orb_wan_bench.sh --mode single --rtt 100 --loss 0 --jitter-ms 5 --rate-mbps 100 --rounds 3 --duration-secs 5
./scripts/orb_wan_bench.sh --mode single --rtt 100 --loss 0 --reorder-pct 15 --rate-mbps 100 --rounds 3 --duration-secs 5
./scripts/orb_wan_bench.sh --mode single --rtt 100 --loss 0 --queue-limit 150 --rate-mbps 100 --rounds 3 --duration-secs 5
./scripts/orb_wan_bench.sh --mode single --rtt 100 --loss 0 --queue-limit 2000 --rate-mbps 500 --rounds 3 --duration-secs 5
# 200ms RTT 50 MiB 大包与 1000×256B 小包复测（examples/wan_netem_bench.rs 支持 --chunk-bytes 256 --global-buffer-mb 512）
./scripts/orb_wan_bench.sh --mode single --rtt 200 --loss 10 --loss-dir data --rate-mbps 100 --bytes 52428800 --rounds 3
```
