# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.3.2026122516`。

## 变更记录

- **基准工具与基线**：新增 OrbStack Debian 13 隔离广域网弱网基准二进制 `examples/wan_netem_bench.rs` 与一键执行脚本 `scripts/orb_wan_bench.sh`（独立 `ip netns` + veth `MTU=1500B` + `tc clsact u32` 非分片公网路径校验 + 双向 `tc netem rate` 瓶颈限速与 `limit` 队列配置 + `EXIT/INT/TERM` 零污染清理，覆盖 8 档单向丢包 + 4 档双向丢包对照、SHA-256 校验、`/proc/self/status` VmHWM 峰值 RSS、全矩阵几何平均有效吞吐、双向总字节放大比与 `--compare` 基线对比），并在 `docs/wan_baseline_main.json` 与 `docs/benchmarks.md` 锁定基于 `v0.3.2026122516`（Rust `1.101.0`）的 100 Mbps 瓶颈主干基线（不修改 `src/` 核心传输逻辑）。
- **协议核心升级（Stage 2 止血优化，GITHUB-30）**：
  - **PMTU DF 位保护与独立非业务探测**：Linux/Android 为 UDP Socket（含 `Connection::migrate`）设置 `IP_MTU_DISCOVER=IP_PMTUDISC_DO` / `IPV6_MTU_DISCOVER=IPV6_PMTUDISC_DO`，macOS/BSD 设置 `IP_DONTFRAG` / `IPV6_DONTFRAG`；新增独立非业务 `Frame::PmtuProbe` 探测帧（最多 2 次，遇 `EMSGSIZE` 立刻停止），不再使用业务 `Frame::Stream` 试探 4096B/9181B，探测丢失不计入 `loss_ewma` 且不触发拥塞降窗。
  - **混合 Range + 128-bit Bitmap 非破坏性 ACK 与显式 `ack_delay_us`**：升级 `Frame::Ack` 线协议为无符号规范 LEB128 编码的 `largest_acked + ack_delay_us + first_range + AckRange[] + 可选 128-bit Bitmap + truncated`；接收端维护零堆分配 1024-bit 滑动窗口 `RecvPnWindow` 实现跨批非破坏性重报，发送端对截断边界外包实施丢包误判保护。
  - **严格 RFC 9002 §5.3 RTT 采样去噪**：仅当 `largest_acked` 本身首次被确认时计算 `raw_rtt`，并扣除 `ack_delay`（下界为 `min_rtt`）更新 `srtt`/`rttvar`，严禁回退使用历史旧包。
  - **优化建连初始接收窗口通告**：在严格保留全局/单连接内存上限及弹性动态分配/回收机制的前提下，建连初期按弹性池配额通告健康初始接收窗口（低并发单连最高 `2 MiB`，小池/高并发严格受限），同步修订 `AGENTS.md` §11.8 广域网降重传优先原则。
- **协议核心升级（Stage 3 止血第二刀，GITHUB-32）**：
  - **修复 `pto_timeout` 退避钳制 Bug 与 RFC 9002 §6.2.4 探针规范**：修正高 RTT 下 `max_pto` 被 `base` 锁死导致 `pto_backoff` 失效的缺陷，按 `srtt + max(4*rttvar, 1ms) + ack_delay` 结合 `1 << pto_backoff.min(6)`（上限 `max(10s, configured_rto, base)`）真正指数退避；PTO 锚定最新已发在途包并仅发最早 1–2 个探针（不再整窗重发），配合标准 RACK `next_loss_time` 定时器。
  - **切除多副本盲发与 `loss_ewma` 自激**：移除快速重传 `fast_extra`、PTO `extra` 与发送热路径 `tail_dup_copies` 盲目多副本复制；`loss_ewma` 仅按真实非 PTO 唯一丢包事件更新。
  - **Spurious Loss 检测与自适应乱序容忍**：记录近期快速重传原 PN，收到迟到 ACK 判定为 Spurious Loss 时恢复当轮误降的 `cwnd`、衰减 `loss_ewma`，并动态上调 `pkt_thresh`（`3→12`）与 `reo_wnd`（`srtt/8 → srtt/2`）。
  - **$O(k)$ 退役反向索引**：新增 `group_members` / `group_aliases` 反向索引并将 `retx_aliases` 改为有界 `BTreeMap`（淘汰最老 PN 时同步维护反向索引），彻底消除 `remove_dup_group` 的 $O(N)$ 双表全扫描瓶颈。
  - **重传 Pacing 化与批量发包协同**：新增高优先级 `retx_queue`，重传包优先于新数据并经统一 `BytePacer` 平滑发送（PTO/TLP 保留 1–2 包有界豁免，实际发包时重分配单调 PN 防排队假判丢）；同时修复有待发 ACK 时旁路 `drain_ready_streams_batched` 的单包退化。
- **拥塞控制与 Pacing 升级（Stage 4 吞吐核心突破，GITHUB-33）**：
  - **BBRv2 带宽-延迟积拥塞控制与 Delivery Rate 估算器**：新增独立模块 `src/connection/bbr.rs`，基于 `SendMeta` 递交率快照（`delivered_bytes` / `delivered_time` / `first_sent_time` / `is_app_limited`）与 3 槽窗口最大值滤波估算瓶颈带宽 `max_bw` 与最小传播时延 `min_rtt`，实现 `Startup → Drain → ProbeBw(Cruise/Refill/Up/Down) → ProbeRtt` 状态机，彻底替代原有丢包乘性减窗混合拥塞控制。
  - **抗随机丢包不萎缩与防 Bufferbloat 双重机制**：追踪包级 `loss_rate_ewma`，在非拥塞态（`srtt` 贴近 `min_rtt`）下对 `Startup`/`Cruise`/`Refill`/`Up` 施加有界 `1 / (1 - p)`（封顶 `1.35x`）发送率补偿与弹性 `cwnd` 裕度，避免 5%–20% 随机丢包下带宽自衰减；一旦检测到拥塞排队抬升（`srtt` 或 `latest_rtt` 显著偏离 `min_rtt`），立刻切入 `ProbeBw::Down`（`0.75x` 排空队列）并设立/动态收敛 `inflight_hi`，守住 100 Mbps 链路低队列时延。
  - **统一 `BytePacer` 速率管线**：升级 `src/connection/pacer.rs` 优先接收 BBRv2 `pacing_rate_bps`（冷启动/固定窗口回退 `cwnd / srtt * 1.25`），并将单次发包突发额度动态适配至 `(rate * 4ms).clamp(16 KiB, 64 KiB)`，平滑驱动全路径新包与重传包及 `sendmmsg` 批量发送。
  - **高丢包乱序感知的弹性流控协同**：在严格维持全局/单连接内存上限、慢读者/慢发者 `2 MiB` 封顶及动态回收不变的前提下，由新确认总字节（含 SACK）与快读者乱序净增字节驱动 `AutoTuneWindow`，消除高 RTT 高丢包下的 HoL 假停滞；在 OrbStack Debian 13 100 Mbps 12 场景 3 轮基准中，全矩阵几何平均有效吞吐由基线 `6.938 MiB/s`（Stage 3 `7.202 MiB/s`）跃升至 **`8.651 MiB/s`**（`+24.69%`），全场景平均重传率 `9.32%`（重传/物理丢包比全部落在 `0.97x–1.04x`）。
- **发送预算解耦与高 RTT 窗口协同（Stage 5，GITHUB-34）**：
  - **`SendBudget` 非连续 SACK 即时去重释放**：改造 `SendBudget::record_ack` 在 `[offset, offset + len)` 区间首次被确认时（无论是否与 `acked_offset` 连续）立即精确返回去重后的新增确认字节数并释放发送侧流/连接预算与 `send_buffered_bytes`，同时以 `acked_bytes` 严格约束累计释放永不超过 `written_end` 且 `StopSending` / `orphan_budgets` 仅释放剩余未确认字节，彻底解除高 RTT 随机丢包下的发送侧队头阻塞（HoL Stall）。
  - **接收流控窗口扩容即时通告与高 RTT 防误缩容**：快读者触发 `AutoTuneWindow` 扩容（含乱序压力扩容 `record_pressure_expand` 与窗口占比放宽至 `recv_conn_window / 4` 的快读者识别）后立即主动通告 `MaxData` / `MaxStreamData`（初始未读或未超 `2 MiB` 时仍严格保守通告，慢读者严格守住 `2 MiB` 上限）；`AutoTuneWindow::maybe_decay` 在活跃缓冲仍占当前窗口 `>= 1/4` 时跳过误缩容，消除高 RTT 丢包下的窗口锯齿抖动。
  - **BBRv2 Startup 非拥塞爬升协同**：在 `Startup` 且 `is_non_congested` 时按 `2x acked_bytes` 匹配 `STARTUP_PACING_GAIN = 2.89` 的爬升斜率（仍严格受 `max_cwnd` 与 `queue_building` 保护），缩短 `200ms` 高 RTT 冷启动耗时。
  - **全口径内存边界与 `1 → 128 → 1` 动态并发弹性回归**：补充 `ReliabilityState` 退役后全辅助表归零单测与 `tests/blackbox_elastic_scale_test.rs`（`1 → 128 → 1` 并发弹性压测回归）；在 OrbStack Debian 13 100 Mbps 12 场景 3 轮同口径基准中，全矩阵几何平均有效吞吐由 Stage 4 的 `8.651 MiB/s` 进一步推升至 **`9.531 MiB/s`**（较原始基线 `6.938 MiB/s` 提升 **`+37.38%`**，其中 `200ms/20%/data` 由 `5.835 → 8.636 MiB/s`、`+123.8%` vs 基线），平均重传率 `9.32%`（全 12 档 `0.98x–1.04x`）。
- **高带宽 500 Mbps 同口径验证、双向高丢包抖动收口与可选自适应 XOR FEC（Stage 6，GITHUB-35）**：
  - **修复 `reassign_inflight_pn` 同 PN 重刷 `sent_at` 导致的虚假 `min_rtt` 污染与 `100ms/20%/bidir` 抖动**：移除 `old_pn + 1 == next_pn` 时原地覆盖 `sent_at` 的捷径，确保重传包在发往线缆前始终分配严格单调的新 PN，杜绝旧次发射 ACK 命中刷新后时间戳导致的 `min_rtt` 虚低（如 100ms 链路误测为 79.8ms）及 BBR 假排队退避；在 OrbStack Debian 13 100 Mbps 基准中，`100ms/20%/bidir` 3 轮中位数由 `8.650 MiB/s`（`7.777–9.570`）收敛至 **`9.488 MiB/s`**（`9.391–9.707`，10 轮验证中位 `9.520 MiB/s`、`min_rtt` 稳定 `99.6–100.5ms`），全矩阵 12 档 GeoMean 刷新至 **`9.640 MiB/s`**（较原始基线 `6.938 MiB/s` **`+38.94%`**）。
  - **500 Mbps 高带宽广域网同口径 12 档矩阵对比**：在 OrbStack Debian 13 `rate=500Mbps` 下，全矩阵 GeoMean 由原始基线 `e28c1eb` 的 `9.280 MiB/s` 跃升至 **`24.678 MiB/s`**（**`2.66x`**，其中 `bidir` 4 档 **`3.02x`**、`200ms/20%/data` **`5.78x`**、`200ms/10%/bidir` **`5.51x`**）。
  - **受控自适应轻量系统码 XOR FEC（`Frame::FecParity` / `EndpointConfig::fec_mode`）与实测 Go/No-Go 结论**：新增内存严格有界（单连接解码窗口封顶 16 组 + 64 源包缓存）的 `FecMode`（`Off` / `Adaptive { loss_threshold_pct, group_size }` / `TailOnly { loss_threshold_pct }`）及 `ConnectionStats::{fec_parity_sent, fec_recovered}` 遥测；严格 A/B 实测表明，在 100 Mbps 与 500 Mbps 持续大流下，XOR FEC 虽可将 20% 丢包 ARQ 重传率压降至 `16.5%–16.8%`（单轮恢复 1200–4100+ 丢包），但带宽挤占使总 Goodput 净下降 `-6.9%`（100M GeoMean）至 `-18.5%`（500M 20% 丢包），而在 200ms/20% 256 KiB 短流中可缩短 P99 尾延迟（`1502ms → 1151ms`）；遵循 No-Go 门禁默认设为 `FecMode::Off`（0% 冗余开销），保留为按场景显式可选配置能力。

