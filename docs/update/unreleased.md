# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.4.2026122716`。

## 变更记录

- **性能优化（弹性扩缩容、流控与防饥饿，PR #54，commit `438bd45`）**：
  - 修复发送端被对端流控窗口阻塞时误标 BBR `app_limited` 的问题（新增 `blocked_send_streams.is_empty()` 校验）。
  - 修复接收端 `recv_active` 活跃时序反转、快读失活与 `[16 KiB, 64 KiB)` 扩窗死锁区，隔离丢弃流回收与重传字节对双向 `AutoTuneWindow` 的虚假拉升。
  - 为 `AutoTuneWindow` 引入 `[0.20, 0.25)` 滞回死区、缩容冷却期及 `srtt == None` 100ms 采样窗下限，消除稳态传输下的窗口极限环震荡。
  - 将 `WRITE_CHANNEL_CAPACITY` 从 `8` 调整至 `64` 并支持首写即激活发送预算，提升小包冷/热态写通道吞吐与合包灵敏度。
  - 为全局 `BudgetPool` 引入 Light/Heavy 两级防饥饿池核算（轻载连接保底 `256 KiB`，重载连接共享大池，满载自动退化全员均分，总预算严格 `<= global_buffer_bytes`）。
  - 修复 `examples/wan_netem_bench.rs` 小包参数下限（`chunk_bytes.max(1)`）并补充 `--global-buffer-mb` 选项；新增高/低并发混合负载、防抖及冷/热态小包黑盒回归测试（全量基准与架构文档同步随后续文档 PR 更新）。
