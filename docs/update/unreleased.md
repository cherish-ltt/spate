# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.2.2026122207`。

## 变更记录

- **测试**：基于 Issue #23 发版后下游反馈补充全面黑盒测试：新增 `tests/blackbox_lifecycle_test.rs`（11 个用例，覆盖 endpoint close/drop 终止活跃连接与端口释放、致命接收错误终止全部路由（含 `idle_timeout=None` 多路由场景）、connection drop 后流 EOF/写错误与同 CID 复用、stream finish/零长度读写契约、空闲 flush 与关闭唤醒、`migrate_socket` 直调、迁移失败恢复与关闭后迁移报错、endpoint close 唤醒预算阻塞写、stats 初值与关闭状态、全部协议帧变体往返）与 `tests/blackbox_idle_timeout_test.rs`（4 个用例，覆盖 200ms RTT 持续往返流量刷新空闲计时、畸形报文不刷新空闲计时、连接间空闲超时隔离、迁移后空闲超时关闭）；全量 `cargo test --workspace --all-features` **171 passed / 2 ignored**，`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features -- -D warnings` 与 `cargo llvm-cov --workspace --all-features --summary-only --fail-under-lines 80 -- --test-threads=1`（行覆盖率 97.69%）通过；同步更新 `docs/benchmarks.md` 与 `docs/blackbox-testing.md`（commit `6fd56cd`）。
- **缺陷（Issue #25，已修复）**：`ConnectionActor::drop` 统一调用 `terminate_actor()`，关闭 `send_budget_conn` 与全部流 `stream_budget` 并唤醒等待者，使 drop/abort 与 `Connection::close()`、`Endpoint::close()` 终止语义一致；启用并扩展 `tests/repro_connection_drop_wakes_blocked_writer.rs` 至 3 个回归用例，`tests/blackbox_lifecycle_test.rs` 增至 13 个用例，新增单元测试 `actor_drop_closes_budgets_and_wakes_blocked_writer`；全量 `cargo test --workspace --all-features` **177 passed / 1 ignored**，行覆盖率 97.71%（commit `558ad75`）。
