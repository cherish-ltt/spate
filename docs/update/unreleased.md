# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.1.2026122109`。

## 变更记录

- **性能（Issue #13）**：默认发送缓冲预算由每连接 `4 MiB` / 每流 `2 MiB` 调整为每连接 `1 MiB` / 每流 `512 KiB`（每流实际取 `min(512 KiB, max_send_buffer_bytes)`）；修正后探针实测默认配置满载每连接内存由约 `3.01 MiB` 降至 `1.16 MiB`（`-61%`），RTT 基准 10–700ms 全档波动 ≤5%，`blackbox_rtt_test` 5/5 阈值不变；新增默认每流/每连接发送预算黑盒测试（`blackbox_flow_control_test.rs` 6→8），同步更新 `README.md`、`docs/architecture.md`、`docs/production-guide.md`、`docs/benchmarks.md`（含内存基准与 RTT 对比）与 `docs/blackbox-testing.md`（commit `a9d0229`）。
- **工具**：修正 `examples/inflight_mem_probe.rs` 在空闲/非写入场景也每连接分配 `256 KiB` `flood_buf` 的探针自身内存偏差，并新增默认配置满载场景（`default config live`）；修正后空闲连接实测约 `0.04–0.05 MiB/连接`（commit `a9d0229`）。
- **规范**：新增 `AGENTS.md` 11.9「RTT 优先的性能验收与内存取舍原则」，明确性能验收以 10–700ms RTT 场景为主、0 RTT 本地回环吞吐仅作记录，并要求 `README.md` 性能概览以 RTT 实测为主表；`README.md` 性能概览改为 10–700ms RTT 基准主表，原 0 RTT 本地回环吞吐表折叠保留；`docs/benchmarks.md` 补充验收口径说明（commit `a9d0229`）。
- **文档**：修正 `src/lib.rs` 三个 doctest 示例中服务端在客户端 `flush()` 完成前关闭 Endpoint/释放 Connection 的生命周期竞态，避免延迟 ACK 丢失导致 `ConnectionRefused`（commit `bd23376`）。
- **测试**：修复发送预算黑盒测试原始 UDP 对端丢弃首包及提前停止 ACK 导致的 CI 超时竞态，改为完整记录首包、对重传数据去重并持续 ACK 直至写任务完成（commit `d5f8cde`）。
- **文档**：为 `Stream`、`StreamRecvBuffer`、`EndpointConfig` 流控字段、`Connection::open_stream`/`accept_stream` 与 `ConnectionStats` 增加 rustdoc 注释，明确字节流无业务帧边界、读取即归还窗口、下游队列丢弃不可恢复及有界队列/批量帧/消息额度建议（commit `ae45918`）。
- **功能（Issue #15）**：新增接收侧每流/每连接双层流控与线协议控制帧 `MaxStreamData(0x04)`、`MaxData(0x05)`、`StopSending(0x06)`、`WindowProbe(0x07)`；可靠控制帧纳入在途跟踪与 PTO/RTO 重发，`WindowProbe` 不可靠；超窗 `Stream` 帧丢弃且不回 ACK，`poll_read` 归还额度并按 1/8 阈值或窗口用满后立即更新；丢弃 `Stream` 句柄释放未读额度、清缓存并发送 `StopSending`；发送端以 `64 KiB` 保守初始额度按流独立阻塞，支持零窗口探测（自适应 PTO 起步、指数退避上限 `5s`），收到 `StopSending` 后停止发送并让后续 `write`/`flush`/`finish` 返回 `BrokenPipe`（不兼容旧版对端；commit `511f323`）。
- **功能（Issue #14）**：新增每连接发送缓冲预算 `max_send_buffer_bytes`（默认 `4 MiB`，每流子预算 `2 MiB`），按连续 ACK 偏移归还，重传/副本不重复计账；`accept` 队列改为有界通道 `max_accept_backlog`（默认 `1024`），满则丢弃新连接首包且不创建路由/Actor；`max_connections` 默认由 `10_000` 降为 `1_024`；移除 `max_stream_ooo_bytes`，新增 `max_stream_recv_bytes`（`4 MiB`）、`max_conn_recv_bytes`（`16 MiB`）、`max_send_buffer_bytes`、`max_accept_backlog` 配置及零值校验；`ConnectionStats` 新增 `send_buffered_bytes`/`recv_buffered_bytes`，新增 `EndpointStats { active_connections, accept_backlog }` 与 `Endpoint::stats()`；写 slab 改为按实际写入大小按需分配，不再为活跃写流固定预分配至少 `512 KiB`（commit `511f323`）。
- **测试与文档**：新增 `tests/blackbox_flow_control_test.rs`（6 个测试），扩展 `tests/blackbox_rtt_test.rs` 至 5 个测试（新增 10–700ms 流控窗口更新 RTT 场景），重写 `tests/blackbox_brutal_test.rs` 接收窗口丢弃与恢复场景并适配可靠控制帧 ACK；更新 `docs/protocol.md`、`docs/architecture.md`、`docs/production-guide.md`、`docs/benchmarks.md`（含 RTT 阈值调整实测依据与测试计数）、`docs/blackbox-testing.md` 与 `README.md`；全量 `cargo test --workspace --all-features` 137 passed / 1 ignored，`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features -- -D warnings` 与 `cargo llvm-cov --workspace --all-features --summary-only --fail-under-lines 80`（行覆盖率 97.10%）通过（commit `511f323`、`4b75c23`）。
- **工具**：新增 `examples/inflight_mem_probe.rs`，以独立子进程测量服务端在途窗口满载高并发场景的 RSS，对比 512 KiB 与 2 MiB 在途上限、不同 cwnd/chunk 及有无 ACK 回流（commit `399724e`）。
- **修复**：双栈连接仅在报文通过快速路径结构检查或 `Packet::validate_bytes` 校验后才切换 ingress socket，非法跨族报文不再修改 `socket`/`is_connected`/`peer_addr`，修复 Issue #11 回包超时问题（commit `5bdd5e0`）。
- **测试**：新增 Issue #11 默认回归测试 `tests/repro_ingress_socket_hijack.rs`、暴力黑盒测试 `tests/blackbox_brutal_test.rs`（6 个），并将 `tests/blackbox_dualstack_test.rs` 扩展至 14 个测试，同步更新 `docs/benchmarks.md` 与 `docs/blackbox-testing.md`（commit `5bdd5e0`）。
- **功能**：支持单个 `Endpoint` 同时监听 IPv4 与 IPv6 地址并统一承载同一服务（多地址 `bind`/`bind_with_config`、`local_addrs`、显式 `IPV6_V6ONLY=1`、双栈端口 0 协调与重试、共享连接表/限额/accept、按 ingress socket 回包与跨族迁移、`connect` IPv4-mapped 规范化与 `AddrNotAvailable`），引入 `socket2` 并新增 `tests/blackbox_dualstack_test.rs`（8 个测试）及相关文档更新（commit `5b040d8`）。
- **文档**：`README.md` 中的版本更新日志链接改为 `<details>` 折叠展示（commit `a960e04`）。
- **规范**：`AGENTS.md` 更新 README 与版本更新记录规范，未发布改动统一记录到 `docs/update/unreleased.md`，发版时统一消费（commit `a960e04`）。
- **规范**：`docs/update/unreleased.md` 改动条目必须附带对应 commit hash，写入 `AGENTS.md` 11.4（commit `7e19e96`）。
