# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.1.2026122109`。

## 变更记录

- **工具**：新增 `examples/inflight_mem_probe.rs`，以独立子进程测量服务端在途窗口满载高并发场景的 RSS，对比 512 KiB 与 2 MiB 在途上限、不同 cwnd/chunk 及有无 ACK 回流（commit `399724e`）。
- **修复**：双栈连接仅在报文通过快速路径结构检查或 `Packet::validate_bytes` 校验后才切换 ingress socket，非法跨族报文不再修改 `socket`/`is_connected`/`peer_addr`，修复 Issue #11 回包超时问题（commit `5bdd5e0`）。
- **测试**：新增 Issue #11 默认回归测试 `tests/repro_ingress_socket_hijack.rs`、暴力黑盒测试 `tests/blackbox_brutal_test.rs`（6 个），并将 `tests/blackbox_dualstack_test.rs` 扩展至 14 个测试，同步更新 `docs/benchmarks.md` 与 `docs/blackbox-testing.md`（commit `5bdd5e0`）。
- **功能**：支持单个 `Endpoint` 同时监听 IPv4 与 IPv6 地址并统一承载同一服务（多地址 `bind`/`bind_with_config`、`local_addrs`、显式 `IPV6_V6ONLY=1`、双栈端口 0 协调与重试、共享连接表/限额/accept、按 ingress socket 回包与跨族迁移、`connect` IPv4-mapped 规范化与 `AddrNotAvailable`），引入 `socket2` 并新增 `tests/blackbox_dualstack_test.rs`（8 个测试）及相关文档更新（commit `5b040d8`）。
- **文档**：`README.md` 中的版本更新日志链接改为 `<details>` 折叠展示（commit `a960e04`）。
- **规范**：`AGENTS.md` 更新 README 与版本更新记录规范，未发布改动统一记录到 `docs/update/unreleased.md`，发版时统一消费（commit `a960e04`）。
- **规范**：`docs/update/unreleased.md` 改动条目必须附带对应 commit hash，写入 `AGENTS.md` 11.4（commit `7e19e96`）。
