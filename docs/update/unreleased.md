# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.2.2026122208`。

## 变更记录

- **测试**：修复 `tests/blackbox_budget_brutal_test.rs::budget_brutal_multi_stream_send_shares_rebalance` 在 Linux CI 的 10 秒超时抖动：测试发送预算收敛到 64 KiB，避免 PTO 重传突发超过 Linux 默认 UDP 接收缓冲；固定测试用 cwnd 为 2048 并关闭 `fast_loss_threshold`，避免选择性 ACK 触发拥塞窗口收缩后阻塞释放流；对端任务主动让出调度并补充超时诊断。本地连续 2000 次通过，`cargo test --workspace --all-features`（177 passed, 1 ignored）、fmt、Clippy 与 main CI 均通过（commit `d1e6b37`）。
