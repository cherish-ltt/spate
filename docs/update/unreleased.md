# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.2.202612220710`。

## 变更记录

- **默认配置**：将默认配置调整为均衡内存性能档：`max_cwnd` `128 → 256`、`max_concurrent_streams` `1_024 → 256`、`global_buffer_bytes` `1 GiB → 256 MiB`、`max_send_buffer_bytes` / `max_conn_recv_bytes` `4 MiB → 2 MiB`、`log_migrations` `true → false`；其余默认值保持不变（`max_chunk_size = 1337`、`rto = 70ms`、`ack_delay = 5ms`、`ack_batch_threshold = 8`、`initial_cwnd = 64`、`min_cwnd = 8`、`max_inflight_bytes = 2 MiB`、`max_connections = 1024`、`send_budget_ratio = 50`、`max_accept_backlog = 1024`、`idle_timeout = 30s`）。同步更新默认配置单元测试断言、流控默认预算测试（4 MiB → 2 MiB）与流配额默认上限测试（1024 → 256）；release 内存探针实测 1024 连接发送侧总增量约 `1.0–1.6 GiB`（原 `1.50–1.72 GiB`）、接收侧约 `0.6 GiB`（原 `0.79–1.38 GiB`），1 MiB 单向传输在 10/50/100/300ms RTT 中位耗时约 `44.9 / 174.4 / 362.6 / 949.6 ms`（原约 `57–59 / 260.6 / 468 / 1241 ms`）；`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features -- -D warnings`、`cargo test --workspace --all-features`（177 passed, 1 ignored）、`tests/blackbox_rtt_test.rs`（5/5）通过（commit `45f28ae`）。
- **文档**：同步 `README.md`、`docs/production-guide.md` 与 `docs/benchmarks.md` 的新默认配置说明、性能概览及第 8 节当前默认配置实测（含内存探针、RTT 基准/黑盒与丢包同条件 A/B 核验数据）；历史章节保留并注明对应历史默认配置（commit `753788c`）。
- **测试**：将 `tests/blackbox_budget_brutal_test.rs` 的原始 UDP 对端改为后台持续收包并按流选择性 ACK，等待改为事件驱动，消除高负载/Linux 默认 UDP 缓冲下多流预算重平衡测试 10 秒超时抖动；测试场景与断言保持不变。本地连续 100 次运行通过，`cargo test --workspace --all-features`（177 passed, 1 ignored）、fmt、Clippy 均通过（commit `f208379`）。
