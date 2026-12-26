# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.3.2026122516`。

## 变更记录

- **基准工具与基线**：新增 OrbStack Debian 13 隔离广域网弱网基准二进制 `examples/wan_netem_bench.rs` 与一键执行脚本 `scripts/orb_wan_bench.sh`（独立 `ip netns` + veth `MTU=1500B` + `tc clsact u32` 非分片公网路径校验 + 双向 `tc netem rate` 瓶颈限速与 `limit` 队列配置 + `EXIT/INT/TERM` 零污染清理，覆盖 8 档单向丢包 + 4 档双向丢包对照、SHA-256 校验、`/proc/self/status` VmHWM 峰值 RSS、全矩阵几何平均有效吞吐、双向总字节放大比与 `--compare` 基线对比），并在 `docs/wan_baseline_main.json` 与 `docs/benchmarks.md` 锁定基于 `v0.3.2026122516`（Rust `1.101.0`）的 100 Mbps 瓶颈主干基线（不修改 `src/` 核心传输逻辑）。
