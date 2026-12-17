# 性能基准与验证报告

## 1. 测试与基准复现命令

```bash
# 运行全部单元测试与端到端测试（含 30% 丢包 + 双并发流 + 连接迁移 SHA-256 校验）
cargo test

# 运行代码覆盖率检查（要求 >= 80%）
cargo llvm-cov --fail-under-lines 80

# 运行 Criterion 吞吐基准测试（0%、0.1%、1%、5%、10%、30%、50%、70% 丢包）
cargo bench --bench spate_bench
```

## 2. 实测数据（`max_chunk_size = 1337` + RFC 8899 DPLPMTUD，`64/128` 窗口）

测试环境：Apple M1 Pro、macOS localhost (`127.0.0.1` loopback)、Tokio 多线程运行时、`benches/spate_bench.rs`（默认 `max_chunk_size = 1337` 安全起步 + 2 阶段 DPLPMTUD `4096 → 9181`、`initial_cwnd = 64`、`max_cwnd = 128`；`0%` 场景单次传输 `50 MiB`，丢包模拟场景通过无锁 `AtomicU64` xorshift64* 过滤单次传输 `10 MiB`）。

以下为分支 `opt/v2-architecture-collapse` 实测数据（测量时系统平均负载 `19.11 13.25 9.82`）：

| 基准项 | 传输量 | 基线耗时 (`main`) | 基线吞吐 (`main`) | 优化后耗时 (`opt/v2`) | 优化后吞吐 (`opt/v2`) | 折合速率 (`Mbps`) | 对比提升 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `spate_throughput/single_stream_50mb_loopback` | 50 MiB | 43.65 ms | 1,145.45 MiB/s (`1.12 GiB/s`) | 42.70 ms | **1,170.94 MiB/s (`1.14 GiB/s`)** | ~9,823 Mbps | 1.02x |
| `spate_loss_throughput/0.1pct` | 10 MiB | 11.09 ms | 901.63 MiB/s | 8.93 ms | **1,119.44 MiB/s (`1.09 GiB/s`)** | ~9,391 Mbps | 1.24x |
| `spate_loss_throughput/1pct` | 10 MiB | 14.83 ms | 674.30 MiB/s | 9.12 ms | **1,097.11 MiB/s (`1.07 GiB/s`)** | ~9,203 Mbps | 1.63x |
| `spate_loss_throughput/5pct` | 10 MiB | 13.82 ms | 723.41 MiB/s | 9.96 ms | **1,004.40 MiB/s** | ~8,426 Mbps | 1.39x |
| `spate_loss_throughput/10pct` | 10 MiB | 17.29 ms | 578.33 MiB/s | 10.28 ms | **972.58 MiB/s** | ~8,159 Mbps | 1.68x |
| `spate_loss_throughput/30pct` | 10 MiB | 20.02 ms | 499.46 MiB/s | 11.35 ms | **880.84 MiB/s** | ~7,389 Mbps | 1.76x |
| `spate_loss_throughput/50pct` | 5 MiB | 15.99 ms | 312.71 MiB/s | 8.28 ms | **604.12 MiB/s** | ~5,068 Mbps | 1.93x |
| `spate_loss_throughput/70pct` | 1 MiB | 51.85 ms | 19.29 MiB/s | 8.23 ms | **121.55 MiB/s** | ~1,020 Mbps | **6.30x** |

> 注：在同机低负载下，`opt/v2-extreme-loss-recovery`（`99cb980`）实测 `0%` 可达 `34.31 ms`（`1.42 GiB/s`）、`30%` 可达 `1.04 GiB/s`、`50%` 可达 `709.43 MiB/s`、`70%` 可达 `137.86 MiB/s`。

## 3. 性能演进历程

1. **初始基线**（4 KiB 分片 + 静态 300ms RTO）：无丢包 369.90 MiB/s；5% 丢包 121.79 MiB/s；10% 丢包 64.91 MiB/s。
2. **第 1 轮调优**（8 KiB 载荷 + UDP `try_send_to` / `try_recv_buf_from` 批量收发）：无丢包跃升至 701.78 MiB/s（+88.9%）。
3. **第 2 轮调优**（乱序/空洞即时 ACK + RFC 9002 EWMA 自适应 RTO）：5% 丢包由 144.25 跃升至 571.75 MiB/s（+296%），10% 丢包由 77.35 跃升至 456.19 MiB/s（+490%）。
4. **第 3 轮调优**（发包零克隆 Move + 256 KiB `write_slab` + `try_reserve()` 通道快路径）：10% 丢包进一步提升至 517.55 MiB/s。
5. **生产通用默认收敛**（面向公网/云服务器普遍 1400–1500 MTU，默认收敛至 `max_chunk_size = 1337` 与 `64/128` 窗口，并限制 ACK 帧不超 MTU）：在 0%–10% 丢包下均稳定维持 **120.06 – 132.15 MiB/s（~1.01 – 1.11 Gbps）**，兼顾零 IP 分片安全与千兆级抗丢包吞吐。
6. **第 4 轮调优（内核路径与零拷贝）**：客户端单对端 Connected UDP（`send`/`recv_buf`）+ 64 包突发排空 + `BTreeMap<u64, Bytes>` 零拷贝乱序缓冲，无丢包由 `132.08` 提升至 `240.47 MiB/s`（+82%）。
7. **第 5 轮调优（高丢包快恢复）**：惰性动态 PTO 定时器替代 5ms 轮询、RFC 9002 时间阈值丢包检测、OOO 即时 ACK + 冗余 ACK 历史、非拥塞随机丢包 `cwnd` 保持，`30%` 升至 `211.22 MiB/s`、`50%` 升至 `158.00 MiB/s`、`70%` 升至 `19.74 MiB/s`。
8. **第 6 轮调优（RFC 8899 DPLPMTUD + 尾包恢复 + OOO 背压与代码精简）**：修复 OOO 配额满载误 ACK 截断，并整合 DPLPMTUD，使全场景达到 `main` 基线水平（`1,145.45 MiB/s` 无丢包，`499.46 MiB/s` @ 30%，`19.29 MiB/s` @ 70%）。
9. **第 7 轮深度优化（`opt/v2` 四阶段流水线零分配与架构坍缩）**：
   - **流写入与 2 阶段 DPLPMTUD 流水线**：将写入分块收敛至 `64 KiB`（每流独立 `send_queue` + 按当前 `pmtu.chunk_size` 实时切片）、移除逐包 `Arc<AtomicUsize>` 计数、`Stream::poll_read` 多分片合并读出、4 ACK 快速预热试探 `4096 → 9181` 并在 `StreamRecvBuffer::try_deliver_in_order` 走顺序零缓冲快路径。
   - **零分配热路径与 `u128` 滑动位图**：`Packet::validate_bytes` 无堆分配校验证、解复用按 `CID` 聚合 `PktBatch` 投递、按帧流式解析 ACK（栈数组免 `Vec`）、`u128` 位掩码滑动追踪接收窗口与 16 包发送突发预算控制。
   - **极端丢包恢复增强**：引入 `loss_ewma` 损耗估算、同组冗余尾包 `dup_group` 联动确认防放大、亚毫秒 PTO（最低 `400 us` / 未测 RTT 封顶 `3 ms`）与 `250 us` 时间丢包阈值、非拥塞轻量降窗及丢包感知探测上限（高丢包允许 32 次试探）。
   - **架构坍缩与统一发包路径**：去除重复直接编码分支与冗余路由缓存，统一 `emit_packet`、`DemuxRouter::open_route` 与 `ConnectionMetrics` 紧凑数组指标，生产非注释有效代码行数由优化峰值 `2,370` 行压缩至 **`1,980` 行**（低于 `main` 基线 `1,984` 行）。

## 4. 质量与覆盖率

- 单元测试：39/39 通过
- 端到端测试 (`tests/e2e_test.rs`)：3/3 通过（含 OOO 配额溢出不截断回归测试 `e2e_ooo_quota_overflow_retransmits_instead_of_truncating`、30% 丢包 + 双并发流 + 连接迁移 SHA-256 校验及极端丢包完整性校验）
- 文档测试 (`doctest`)：3/3 通过
- 代码行覆盖率：实测 **98.97%**（`2972/3003` 行，区域覆盖率 `98.94%`，函数覆盖率 `98.58%`，`cargo llvm-cov --fail-under-lines 80` 通过）
