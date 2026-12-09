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

## 2. 默认配置实测数据 (`1400 MTU` / `64/128` 窗口)

测试环境：macOS localhost (`127.0.0.1`)、Tokio 多线程运行时、`benches/slipstream_bench.rs`（默认 `max_chunk_size = 1337`、`initial_cwnd = 64`、`max_cwnd = 128`；`0%` 场景单次传输 `50 MiB`，丢包模拟场景通过无锁 `AtomicU64` xorshift64* 过滤单次传输 `10 MiB`）。

| 基准项 | 传输量 | 中位耗时 | 平均吞吐 (`MiB/s`) | 折合速率 (`Mbps`) |
| :--- | :--- | :--- | :--- | :--- |
| `slipstream_throughput/single_stream_50mb_loopback` | 50 MiB | 378.37 ms | **132.15 MiB/s** | ~1,109 Mbps |
| `slipstream_loss_throughput/0.1pct` | 10 MiB | 77.10 ms | **129.70 MiB/s** | ~1,088 Mbps |
| `slipstream_loss_throughput/1pct` | 10 MiB | 75.81 ms | **131.92 MiB/s** | ~1,107 Mbps |
| `slipstream_loss_throughput/5pct` | 10 MiB | 78.27 ms | **127.77 MiB/s** | ~1,072 Mbps |
| `slipstream_loss_throughput/10pct` | 10 MiB | 83.29 ms | **120.06 MiB/s** | ~1,007 Mbps |
| `slipstream_extreme_loss_throughput/30pct` | 1 MiB | 34.04 ms | **29.38 MiB/s** | ~246 Mbps |
| `slipstream_extreme_loss_throughput/50pct` | 1 MiB | 92.47 ms | **10.81 MiB/s** | ~91 Mbps |
| `slipstream_extreme_loss_throughput/70pct` | 1 MiB | 820.29 ms | **1.22 MiB/s** | ~10.2 Mbps |

> **同 VPC 巨帧模式参考（`max_chunk_size = 8192`，`cwnd = 48/64`）**：若部署环境全链路支持 9000+ 巨帧（Jumbo Frames），单流吞吐可达 **695.27 MiB/s**（无丢包）与 **463.36 MiB/s**（10% 丢包）。

## 3. 性能演进历程

1. **初始基线**（4 KiB 分片 + 静态 300ms RTO）：无丢包 369.90 MiB/s；5% 丢包 121.79 MiB/s；10% 丢包 64.91 MiB/s。
2. **第 1 轮调优**（8 KiB 载荷 + UDP `try_send_to` / `try_recv_buf_from` 批量收发）：无丢包跃升至 701.78 MiB/s（+88.9%）。
3. **第 2 轮调优**（乱序/空洞即时 ACK + RFC 9002 EWMA 自适应 RTO）：5% 丢包由 144.25 跃升至 571.75 MiB/s（+296%），10% 丢包由 77.35 跃升至 456.19 MiB/s（+490%）。
4. **第 3 轮调优**（发包零克隆 Move + 256 KiB `write_slab` + `try_reserve()` 通道快路径）：10% 丢包进一步提升至 517.55 MiB/s。
5. **生产通用默认收敛**（面向公网/云服务器普遍 1400–1500 MTU，默认收敛至 `max_chunk_size = 1337` 与 `64/128` 窗口，并限制 ACK 帧不超 MTU）：在 0%–10% 丢包下均稳定维持 **120.06 – 132.15 MiB/s（~1.01 – 1.11 Gbps）**，兼顾零 IP 分片安全与千兆级抗丢包吞吐。

## 4. 质量与覆盖率

- 单元测试：21/21 通过
- 端到端测试 (`tests/e2e_test.rs`)：2/2 通过（含 30% 丢包 + 双并发流 + 连接迁移 SHA-256 校验，以及 30%/50%/70% 极端丢包 100% 完整性校验）
- 代码行覆盖率 (`cargo llvm-cov --fail-under-lines 80`)：**95.75%**（1871/1954 行）
