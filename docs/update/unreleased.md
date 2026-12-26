# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.3.2026122516`。

## 变更记录

- **基准工具与基线**：新增 OrbStack Debian 13 隔离广域网弱网基准二进制 `examples/wan_netem_bench.rs` 与一键执行脚本 `scripts/orb_wan_bench.sh`（独立 `ip netns` + veth `MTU=1500B` + `tc clsact u32` 非分片公网路径校验 + 双向 `tc netem rate` 瓶颈限速与 `limit` 队列配置 + `EXIT/INT/TERM` 零污染清理，覆盖 8 档单向丢包 + 4 档双向丢包对照、SHA-256 校验、`/proc/self/status` VmHWM 峰值 RSS、全矩阵几何平均有效吞吐、双向总字节放大比与 `--compare` 基线对比），并在 `docs/wan_baseline_main.json` 与 `docs/benchmarks.md` 锁定基于 `v0.3.2026122516`（Rust `1.101.0`）的 100 Mbps 瓶颈主干基线（不修改 `src/` 核心传输逻辑）。
- **协议核心升级（Stage 2 止血优化，GITHUB-30）**：
  - **PMTU DF 位保护与独立非业务探测**：Linux/Android 为 UDP Socket（含 `Connection::migrate`）设置 `IP_MTU_DISCOVER=IP_PMTUDISC_DO` / `IPV6_MTU_DISCOVER=IPV6_PMTUDISC_DO`，macOS/BSD 设置 `IP_DONTFRAG` / `IPV6_DONTFRAG`；新增独立非业务 `Frame::PmtuProbe` 探测帧（最多 2 次，遇 `EMSGSIZE` 立刻停止），不再使用业务 `Frame::Stream` 试探 4096B/9181B，探测丢失不计入 `loss_ewma` 且不触发拥塞降窗。
  - **混合 Range + 128-bit Bitmap 非破坏性 ACK 与显式 `ack_delay_us`**：升级 `Frame::Ack` 线协议为无符号规范 LEB128 编码的 `largest_acked + ack_delay_us + first_range + AckRange[] + 可选 128-bit Bitmap + truncated`；接收端维护零堆分配 1024-bit 滑动窗口 `RecvPnWindow` 实现跨批非破坏性重报，发送端对截断边界外包实施丢包误判保护。
  - **严格 RFC 9002 §5.3 RTT 采样去噪**：仅当 `largest_acked` 本身首次被确认时计算 `raw_rtt`，并扣除 `ack_delay`（下界为 `min_rtt`）更新 `srtt`/`rttvar`，严禁回退使用历史旧包。
  - **优化建连初始接收窗口通告**：在严格保留全局/单连接内存上限及弹性动态分配/回收机制的前提下，建连初期按弹性池配额通告健康初始接收窗口（低并发单连最高 `2 MiB`，小池/高并发严格受限），同步修订 `AGENTS.md` §11.8 广域网降重传优先原则。
