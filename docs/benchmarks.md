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

## 2. 最新基准测试实测数据

测试环境：macOS localhost (`127.0.0.1`)、Tokio 多线程运行时、`benches/slipstream_bench.rs`（`0%` 场景单次传输 `50 MiB`，丢包模拟场景通过无锁 `AtomicU64` xorshift64* 过滤单次传输 `10 MiB`）。

| 基准项 | 传输量 | 中位耗时 | 平均吞吐 (`MiB/s`) | 折合速率 (`Mbps`) |
| :--- | :--- | :--- | :--- | :--- |
| `slipstream_throughput/single_stream_50mb_loopback` | 50 MiB | 71.914 ms | **695.27 MiB/s** | ~5,832 Mbps |
| `slipstream_loss_throughput/0.1pct` | 10 MiB | 14.209 ms | **703.76 MiB/s** | ~5,903 Mbps |
| `slipstream_loss_throughput/1pct` | 10 MiB | 14.135 ms | **707.44 MiB/s** | ~5,934 Mbps |
| `slipstream_loss_throughput/5pct` | 10 MiB | 18.076 ms | **553.21 MiB/s** | ~4,641 Mbps |
| `slipstream_loss_throughput/10pct` | 10 MiB | 21.582 ms | **463.36 MiB/s** | ~3,887 Mbps |

## 3. 性能演进历程

1. **初始基线**（4 KiB 分片 + 静态 300ms RTO）：无丢包 369.90 MiB/s；5% 丢包 121.79 MiB/s；10% 丢包 64.91 MiB/s。
2. **第 1 轮调优**（8 KiB 安全载荷 + UDP `try_send_to` / `try_recv_buf_from` 批量收发）：无丢包跃升至 701.78 MiB/s（+88.9%）。
3. **第 2 轮调优**（乱序/空洞即时 ACK + RFC 9002 EWMA 自适应 RTO）：5% 丢包由 144.25 跃升至 571.75 MiB/s（+296%），10% 丢包由 77.35 跃升至 456.19 MiB/s（+490%）。
4. **第 3 轮调优**（发包零克隆 Move + 256 KiB `write_slab` + `try_reserve()` 通道快路径）：10% 丢包进一步提升至 517.55 MiB/s；加入全套生产级资源限额与 `ConnectionStats` 后仍保持 463–707 MiB/s，无明显开销退化。

## 4. 质量与覆盖率

- 单元测试：21/21 通过
- 端到端测试 (`tests/e2e_test.rs`)：1/1 通过（30% 随机丢包 + 2 并发流 100 KiB + 主动切换本地端口迁移 + SHA-256 100% 校验）
- 代码行覆盖率 (`cargo llvm-cov --fail-under-lines 80`)：**95.74%**（1865/1948 行）
