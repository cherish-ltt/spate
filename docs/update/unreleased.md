# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.4.2026122706`。

## 变更记录

- `docs`：基于 `v0.4.2026122706`（`600fde7`）在 OrbStack Debian 13 隔离网络命名空间与 macOS arm64 上补齐全量 Criterion RTT/0 RTT 基准（25 项）、每连接内存探针（`inflight_mem_probe`，64 连接）、带 RTT 黑盒测试、全量测试/覆盖率及 100s 限时阶梯压测实测，替换 `README.md`、`docs/benchmarks.md` 与 `docs/blackbox-testing.md` 中的旧 `v0.3` 基准数据（`2b22352`）。
- `perf`：重构 RACK-TLP 乱序/抖动容忍机制、修复重传队列双重 `alloc_pn()` 造成的 PN 空洞、完善假重传（`spurious_retransmissions`）统计与 BBRv2/EWMA 闭环回滚，并在 `examples/wan_netem_bench.rs` 与 `scripts/orb_wan_bench.sh` 中补齐双端总包数、假重传计数与 `--jitter-ms`/`--reorder-pct` 参数（GITHUB-41，`b7ce429`）。OrbStack Debian 13 实测下，0% 物理丢包轻度抖动/乱序（`±2ms`–`±10ms jitter`、`1%`–`15% reorder`、`500m ±5ms jitter`）假重传率由 `20.84%–40.88%` 降至 `0.04%–1.11%`，`15% reorder` Goodput 由 `1.29 MiB/s` 提升至 `10.75 MiB/s`（`+733%`），标准 100 Mbps 12 场景矩阵几何平均 Goodput 保持 `9.537 MiB/s`（相对 Stage 7 `9.576 MiB/s` `-0.41%`，无回退）。
- `perf`：消除丢包/乱序态下接收端反向纯 ACK 风暴（移除 `conn_ooo_bytes > 0` 与逐包 `saw_ooo` 的无条件每批立即 ACK，改为精准事件驱动：EOF、OOO 空洞开启/闭合、重复已交付数据与高 BDP 自适应批阈值，并为 OOO 态设置 `2ms` `ack_delay` 上限）、将挂起的 `MaxData`/`MaxStreamData`/`StopSending` 流控帧与 `flush_pending_acks` 单包合并捎带，并修复 `FecMode::TailOnly` 批量发送时的整批 `is_tail` 误标缺陷（GITHUB-42）。OrbStack Debian 13 实测下，100 Mbps 12 场景矩阵反向发包量净降 `72.3%–79.5%`、双向总发包量净降 `10.1%–16.1%`（几何平均 Goodput `9.461 → 9.527 MiB/s`，`+0.71%`）；500 Mbps 5% 丢包与 `±5ms` 抖动反向发包量净降 `83.6%–85.6%`，双向总发包量净降 `11.5%–14.7%` 且 Goodput 持平或微涨。
