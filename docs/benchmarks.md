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

以下为 `v0.1.2026121809`（`e005202`）相对上一发布版本 `v0.1.2026121723`（`990200e`）的同机实测对比数据：

| 基准项 | 传输量 | 基线耗时 (`v0.1.2026121723`) | 基线吞吐 (`v0.1.2026121723`) | 优化后耗时 (`v0.1.2026121809`) | 优化后吞吐 (`v0.1.2026121809`) | 折合速率 (`Mbps`) | 对比提升 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `spate_throughput/single_stream_50mb_loopback` | 50 MiB | 69.31 ms | 721.44 MiB/s | 37.56 ms | **1,331.20 MiB/s (`1.30 GiB/s`)** | ~11,167 Mbps | **1.85x** |
| `spate_loss_throughput/0.1pct` | 10 MiB | 8.81 ms | 1,134.9 MiB/s (`1.11 GiB/s`) | 8.42 ms | **1,187.12 MiB/s (`1.16 GiB/s`)** | ~9,958 Mbps | 1.05x |
| `spate_loss_throughput/1pct` | 10 MiB | 9.21 ms | 1,086.3 MiB/s (`1.06 GiB/s`) | 8.37 ms | **1,195.01 MiB/s (`1.17 GiB/s`)** | ~10,024 Mbps | 1.10x |
| `spate_loss_throughput/5pct` | 10 MiB | 9.59 ms | 1,042.6 MiB/s (`1.02 GiB/s`) | 8.78 ms | **1,138.38 MiB/s (`1.11 GiB/s`)** | ~9,549 Mbps | 1.09x |
| `spate_loss_throughput/10pct` | 10 MiB | 13.21 ms | 756.86 MiB/s | 9.32 ms | **1,073.36 MiB/s (`1.05 GiB/s`)** | ~9,004 Mbps | **1.42x** |
| `spate_loss_throughput/30pct` | 10 MiB | 15.69 ms | 637.31 MiB/s | 10.33 ms | **968.40 MiB/s** | ~8,124 Mbps | **1.52x** |
| `spate_loss_throughput/50pct` | 5 MiB | 7.42 ms | 673.74 MiB/s | 6.54 ms | **765.01 MiB/s** | ~6,417 Mbps | 1.14x |
| `spate_loss_throughput/70pct` | 1 MiB | 7.70 ms | 129.94 MiB/s | 3.88 ms | **257.46 MiB/s** | ~2,160 Mbps | **1.98x** |

> 注：macOS 本地回环默认 `net.inet.udp.recvspace = 786,896B`；引入 `512 KiB` 字节感知在途上限后，彻底消除了 0% 场景下 50 MiB 突发抖动（`47.96 .. 121.78 ms` 收敛至 `37.40 .. 37.73 ms`），`70%` 丢包较 `v0.1.2026121723` 再提升 **1.98x**（较初版 `opt/v2` 前 `main` 基线 `51.85 ms` 累计提升 **13.35x**）。

## 3. 性能演进历程

1. **初始基线**（4 KiB 分片 + 静态 300ms RTO）：无丢包 369.90 MiB/s；5% 丢包 121.79 MiB/s；10% 丢包 64.91 MiB/s。
2. **第 1 轮调优**（8 KiB 载荷 + UDP `try_send_to` / `try_recv_buf_from` 批量收发）：无丢包跃升至 701.78 MiB/s（+88.9%）。
3. **第 2 轮调优**（乱序/空洞即时 ACK + RFC 9002 EWMA 自适应 RTO）：5% 丢包由 144.25 跃升至 571.75 MiB/s（+296%），10% 丢包由 77.35 跃升至 456.19 MiB/s（+490%）。
4. **第 3 轮调优**（发包零克隆 Move + 256 KiB `write_slab` + `try_reserve()` 通道快路径）：10% 丢包进一步提升至 517.55 MiB/s。
5. **生产通用默认收敛**（面向公网/云服务器普遍 1400–1500 MTU，默认收敛至 `max_chunk_size = 1337` 与 `64/128` 窗口，并限制 ACK 帧不超 MTU）：在 0%–10% 丢包下均稳定维持 **120.06 – 132.15 MiB/s（~1.01 – 1.11 Gbps）**，兼顾零 IP 分片安全与千兆级抗丢包吞吐。
6. **第 4 轮调优（内核路径与零拷贝）**：客户端单对端 Connected UDP（`send`/`recv_buf`）+ 64 包突发排空 + `BTreeMap<u64, Bytes>` 零拷贝乱序缓冲，无丢包由 `132.08` 提升至 `240.47 MiB/s`（+82%）。
7. **第 5 轮调优（高丢包快恢复）**：惰性动态 PTO 定时器替代 5ms 轮询、RFC 9002 时间阈值丢包检测、OOO 即时 ACK + 冗余 ACK 历史、非拥塞随机丢包 `cwnd` 保持，`30%` 升至 `211.22 MiB/s`、`50%` 升至 `158.00 MiB/s`、`70%` 升至 `19.74 MiB/s`。
8. **第 6 轮调优（RFC 8899 DPLPMTUD + 尾包恢复 + OOO 背压与代码精简）**：修复 OOO 配额满载误 ACK 截断，并整合 DPLPMTUD，使全场景达到 `v0.1.2026121723` 前基线水平。
9. **第 7 轮深度优化（`v0.1.2026121723` 四阶段流水线零分配与架构坍缩）**：`64 KiB` 流写分块 + `u128` 滑动位图 + `loss_ewma` 尾包冗余，70% 丢包跃升至 `129.94 MiB/s`。
10. **第 8 轮深度优化（`v0.1.2026121809` 字节感知节流、热路径零分配与高丢包冗余升级）**：
    - **字节感知节流与直连迁移收包**：`512 KiB` 在途字节上限 + 32 包发送突发 + `pkt_rx` pre-drain 消除回环接收队列尾丢包抖动；移除 `migrated_reader` 子任务改由 `ConnectionActor` 直接读取迁移套接字；扩大 `DEMUX_SLAB_CAP = 1 MiB` 与 `STREAM_WRITE_BLOCK = 256 KiB`（`WRITE_CHANNEL_CAPACITY = 8`）。
    - **零分配热路径与状态机隔离**：单帧 `Frame::Stream` 单遍直通快路径、`ack_scratch` 无堆分配直接 ACK 编码、收发原子指标按批更新，并将 `handle_ack_bytes` 保持为独立子 `async fn` 避免 `1 KiB` 栈数组膨胀主路径 Future 状态机。
    - **高丢包快速恢复与架构精简**：`2` ACK DPLPMTUD 预热、非拥塞快重传冗余（`1–2` 份）、PTO 冗余上限放宽至 `16` 个过期包、尾包判定放宽至 `inflight_len <= 12`（最多 3 份副本）、紧凑 `pto_timeout`（`300 us` 下限 / `2 ms` 初始封顶 / 高损不倍增）；同时消除 `DemuxContext`、`SpawnConfig`、`STAT_*` 常量与中间 `Vec` 分配，全场景吞吐创下 **1.30 GiB/s（0%）** 与 **257.46 MiB/s（70%）** 新高。

## 4. 质量与覆盖率

- 单元测试：39/39 通过
- 端到端测试 (`tests/e2e_test.rs`)：3/3 通过（含 OOO 配额溢出不截断回归测试 `e2e_ooo_quota_overflow_retransmits_instead_of_truncating`、30% 丢包 + 双并发流 + 连接迁移 SHA-256 校验及极端丢包完整性校验）
- 文档测试 (`doctest`)：3/3 通过
- 代码行覆盖率：实测 **98.61%**（`2982/3024` 行，区域覆盖率 `98.56%`，函数覆盖率 `98.61%`，`cargo llvm-cov --fail-under-lines 80` 通过）
