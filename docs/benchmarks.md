# 性能基准与验证报告

## 1. 测试与基准复现命令

```bash
# 运行全部单元测试与端到端测试（含 30% 丢包 + 双并发流 + 连接迁移 SHA-256 校验）
cargo test

# 运行代码覆盖率检查（要求 >= 80%）
cargo llvm-cov --fail-under-lines 80

# 运行 Criterion 吞吐基准测试（0%、0.1%、1%、5%、10% 丢包）
cargo bench --bench slipstream_bench
```

## 2. 实测数据（`max_chunk_size = 1337` + RFC 8899 DPLPMTUD，`64/128` 窗口）

测试环境：Apple M1 Pro、macOS localhost (`127.0.0.1` loopback)、Tokio 多线程运行时、`benches/slipstream_bench.rs`（默认 `max_chunk_size = 1337` 安全起步 + RFC 8899 DPLPMTUD `4096 → 8960`、`initial_cwnd = 64`、`max_cwnd = 128`；`0%` 场景单次传输 `50 MiB`，丢包模拟场景通过无锁 `AtomicU64` xorshift64* 过滤单次传输 `10 MiB`）。

| 基准项 | 传输量 | 平均耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| :--- | :--- | :--- | :--- | :--- |
| `slipstream_throughput/single_stream_50mb_loopback` | 50 MiB | 43.21 ms | **1,157.12 MiB/s (`1.13 GiB/s`)** | ~9,707 Mbps |
| `slipstream_loss_throughput/0.1pct` | 10 MiB | 11.29 ms | **885.69 MiB/s** | ~7,430 Mbps |
| `slipstream_loss_throughput/1pct` | 10 MiB | 14.55 ms | **687.14 MiB/s** | ~5,764 Mbps |
| `slipstream_loss_throughput/5pct` | 10 MiB | 11.99 ms | **834.05 MiB/s** | ~6,997 Mbps |
| `slipstream_loss_throughput/10pct` | 10 MiB | 12.73 ms | **785.72 MiB/s** | ~6,591 Mbps |
| `slipstream_loss_throughput/30pct` | 10 MiB | 15.04 ms | **665.07 MiB/s** | ~5,579 Mbps |
| `slipstream_loss_throughput/50pct` | 5 MiB | 16.09 ms | **310.76 MiB/s** | ~2,607 Mbps |
| `slipstream_loss_throughput/70pct` | 1 MiB | 56.17 ms | **17.80 MiB/s** | ~149 Mbps |

> **同 VPC 巨帧模式参考（`max_chunk_size = 8192`，`cwnd = 48/64`）**：若部署环境全链路支持 9000+ 巨帧（Jumbo Frames），单流吞吐可达 **695.27 MiB/s**（无丢包）与 **463.36 MiB/s**（10% 丢包）。

## 3. 性能演进历程

1. **初始基线**（4 KiB 分片 + 静态 300ms RTO）：无丢包 369.90 MiB/s；5% 丢包 121.79 MiB/s；10% 丢包 64.91 MiB/s。
2. **第 1 轮调优**（8 KiB 载荷 + UDP `try_send_to` / `try_recv_buf_from` 批量收发）：无丢包跃升至 701.78 MiB/s（+88.9%）。
3. **第 2 轮调优**（乱序/空洞即时 ACK + RFC 9002 EWMA 自适应 RTO）：5% 丢包由 144.25 跃升至 571.75 MiB/s（+296%），10% 丢包由 77.35 跃升至 456.19 MiB/s（+490%）。
4. **第 3 轮调优**（发包零克隆 Move + 256 KiB `write_slab` + `try_reserve()` 通道快路径）：10% 丢包进一步提升至 517.55 MiB/s。
5. **生产通用默认收敛**（面向公网/云服务器普遍 1400–1500 MTU，默认收敛至 `max_chunk_size = 1337` 与 `64/128` 窗口，并限制 ACK 帧不超 MTU）：在 0%–10% 丢包下均稳定维持 **120.06 – 132.15 MiB/s（~1.01 – 1.11 Gbps）**，兼顾零 IP 分片安全与千兆级抗丢包吞吐。
6. **第 4 轮调优（内核路径与零拷贝）**：客户端单对端 Connected UDP（`send`/`recv_buf`）+ 64 包突发排空 + `BTreeMap<u64, Bytes>` 零拷贝乱序缓冲，无丢包由 `132.08` 提升至 `240.47 MiB/s`（+82%）。
7. **第 5 轮调优（高丢包快恢复）**：惰性动态 PTO 定时器替代 5ms 轮询、RFC 9002 时间阈值丢包检测、OOO 即时 ACK + 冗余 ACK 历史、非拥塞随机丢包 `cwnd` 保持，`30%` 升至 `211.22 MiB/s`、`50%` 升至 `158.00 MiB/s`、`70%` 升至 `19.74 MiB/s`。
8. **第 6 轮调优（RFC 8899 DPLPMTUD + 尾包恢复 + OOO 背压与代码精简）**：32 ACK 预热后安全试探 `4096 → 8960`（失败拆分回基础块）、非拥塞尾部双份 PTO、修复 OOO 4 MiB 配额满载误 ACK 截断，并合并去重可靠状态机与公共辅助路径；全场景达 **1,157.12 MiB/s（无丢包）**、**665.07 MiB/s（30% 丢包）**、**310.76 MiB/s（50% 丢包）**、**17.80 MiB/s（70% 丢包）**。

## 4. 质量与覆盖率

- 单元测试：21/21 通过
- 端到端测试 (`tests/e2e_test.rs`)：3/3 通过（新增 `e2e_ooo_quota_overflow_retransmits_instead_of_truncating` 验证 OOO 配额满载不截断；另含 30% 丢包 + 双并发流 + 连接迁移 SHA-256 校验及极端丢包完整性校验）
- 代码行覆盖率：本次重构后未重新运行 `cargo llvm-cov`；历史 `main` 基线为 **95.75%**（1871/1954 行）
