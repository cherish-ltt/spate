# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.2.2026122315`。

## 变更记录

- **统一 50% / 70% 丢包基准传输量为 10 MiB（commit `980f5d5`）**：
  - 将 `benches/spate_bench.rs` 中 `spate_loss_throughput` 的 `50pct`（原 `5 MiB`）与 `70pct`（原 `1 MiB`）统一改为 `10 MiB` 传输量，实测吞吐提升至 **`629.4 MiB/s`**（`15.89 ms`）与 **`491.4 MiB/s`**（`20.35 ms`），同步更新 `README.md` 与 `docs/benchmarks.md`。

- **新增 16 MiB 公网 MTU 大载荷 RTT 基准组并统一 RTT 测试档位为 10–300ms（commit `2570f3f`）**：
  - 将 `benches/spate_bench.rs`、`tests/blackbox_rtt_test.rs` 及 `AGENTS.md` 中的 RTT 测试档位统一调整为 `10 / 50 / 100 / 200 / 300ms`（移除 `400–700ms` 档位）。
  - 在 `benches/spate_bench.rs` 新增长期基准组 `spate_rtt_large_throughput`（16 MiB 单流、公网 1500B MTU / `1472B` UDP 载荷、10–300ms RTT），实测吞吐 `63.39 / 23.99 / 12.87 / 6.81 / 4.57 MiB/s`，并同步更新 `README.md` 性能概览与 `docs/benchmarks.md`。

- **全局动态弹性预算与按需自扩（commit `b952137`、`79ef1ee`、`e2cf15d`）**：
  - 将 `EndpointConfig` 的 `max_send_buffer_bytes`、`max_conn_recv_bytes`、`max_inflight_bytes` 重构为 `Option<usize>`（默认 `None` 自动弹性；`Some(n)` 硬封顶），新增 `single_conn_budget_ratio: u8`（默认 `60`，范围 `1..=100`），保持默认 `global_buffer_bytes = 256 MiB`、`send_budget_ratio = 50`。
  - 预算池（`src/budget.rs`）采用「多连接满额均分 `pool / n` + 单连接 `60%` 封顶（留 `40%` 突发热备）」算法，失活合并宽限期升级为 RTT 自适应 `clamp(10ms, 1.5s, 2 × srtt)`。
  - `ConnectionActor` 新增收发双向 `AutoTuneWindow`（`2 MiB` 起步，单 RTT 真实吞吐达当前窗口 `50%` 时事件驱动快扩，连续 `2 × 1s` 低于 `25%` 温和折半回落至 `2 MiB`），在途拥塞窗口上限随连接动态发送限额联动，并在 `ReliabilityState::retire_ack_frame` 增加真实在途利用率护栏防止慢链路虚胖 `cwnd`。
  - 修复黑盒测试暴露的 3 处扩缩容边界缺陷（commit `79ef1ee`）：① `cwnd_bytes >= 2 MiB` 后由指数 `3x/RTT` 切换为温和增长 `(acked_bytes / 4).max(1)`，消除 100ms 公网 MTU 突发溢队列导致的重传率飙升（`11.91% → 0.54%–1.35%`）；② 多连接竞争压低池份额时同步 `clamp_to_share` 收紧 `AutoTuneWindow::target`，防止旧连接在竞争结束后瞬跳回陈旧历史大目标；③ 接收消费路径 `credit_connection_window` 同步检查 `maybe_decay`，确保低速读路径及时收缩目标窗口。
  - 新增 `tests/blackbox_elastic_budget_test.rs`（10 个黑盒回归测试）与 `tests/blackbox_rtt_test.rs` 单客户端 50ms RTT 16 MiB 弹性突破测试（实测 `27.07–29.79 MiB/s`、`cwnd_bytes` 突破至 `5.9–8.4 MiB`），全面覆盖单连 60% 封顶、多连均分与平滑收缩、收发双向快扩与折半衰减、慢读/慢发护栏、显式 `Some` 硬封顶、200ms 高 RTT 稳定与竞争防瞬跳。

- **拥塞窗口重构为按字节管理与轻量 Pacing（Issue #29，commit `f7f0f7e`、`10f69a6`）**：
  - `ReliabilityState` 底层彻底改为按整包实际发送字节管理拥塞窗口（`cwnd_bytes` / `inflight_bytes`），解决标准公网 MTU（1500B / `1337B` 载荷）下旧版 `max_cwnd = 256` 将在途窗口锁死在 `~334 KiB` 的问题；同步将 `EndpointConfig` 切换为纯字节配置（`initial_cwnd_bytes = 128 KiB`、`min_cwnd_bytes = 16 KiB`、上限统一为 `max_inflight_bytes = 2 MiB`，移除 `max_cwnd`），`ConnectionStats` 改为 `cwnd_bytes`，小 `max_inflight_bytes` 运行时自动钳制并保留 `inflight_bytes == 0` 放行防死锁。
  - 修复 `retransmit_pns_inner` 中非拥塞丢包恢复的 `.max(self.max_cwnd * 3 / 4)` 反向拉升隐患，改为 `(cwnd_bytes * 15 / 16).max(min_cwnd_bytes)`。
  - 新增轻量级字节令牌桶 Pacing（`BytePacer`，按 `cwnd_bytes / srtt * 1.25` 平滑发送、`32 KiB` 突发上限、`srtt < 1ms` 自动绕过）并在 `bind_udp_socket` 尝试申请 `2 MiB` 内核收发缓冲，在 OrbStack Debian13 Linux 环境下将 50ms/100ms 公网 MTU 4 MiB 传输重传率从 `63.14%` 降至 `0.66%–3.12%`，吞吐提升至 `8.26–8.45 MiB/s`（50ms）与 `5.01–5.20 MiB/s`（100ms）。
  - 将 `tests/common/rtt_proxy.rs` 升级为保序 FIFO 延迟代理并支持可选 MTU 上限（`1472B`），在 `tests/blackbox_rtt_test.rs` 新增 4 MiB 公网 MTU 持续传输回归测试（共 6 个测试），并在 `benches/spate_bench.rs` 新增 `spate_rtt_internet_mtu_throughput` 基准组。
