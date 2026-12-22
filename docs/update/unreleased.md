# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.2.2026122206`。

## 变更记录

- **修复（Issue #23）**：接收任务因 `ECONNREFUSED` 等致命错误退出时向 demux 发送 `RecvMsg::Fatal`，demux 退出并释放全部路由，连接 actor 在 `pkt_rx` 关闭时调用 `terminate_actor()` 并退出，读端得到 EOF/错误；发送路径区分是否刷新活动，重传、纯 ACK 与流控探测不再刷新 `last_activity`，仅新应用/控制数据与入站报文刷新，修复服务端 endpoint drop 后周期写入连接永不触发 `idle_timeout` 的问题。新增默认回归测试 `tests/repro_recv_error_termination.rs`（2 个用例，修复前 2/2 失败、修复后 2/2 通过），同步更新 `docs/benchmarks.md` 与 `docs/blackbox-testing.md`；全量 `cargo test --workspace --all-features` **156 passed / 1 ignored**，`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features -- -D warnings` 与 `cargo llvm-cov --workspace --all-features --summary-only --fail-under-lines 80`（行覆盖率 97.66%）通过（commit `00e0628`）。
