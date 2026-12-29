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
- **文档规范固化与常驻文档当前态重构（GITHUB-51，commits `e10398d`、`7b54dee`）**：
  - 在 `AGENTS.md` §11.1 与 §11.9 固化“现状优先、原地替换（Current-State Only）”、“README 精简原则”、“职责分层”及 PR 审查一票打回红线，明确版本对比与变更历史统一归位 `docs/update/`。
  - 清理 `README.md` 堆积的阶段性战报引用块与历史版本对比列，收紧核心特性描述，原地更新为当前态精简性能摘要表。
  - 将 `docs/benchmarks.md` 从 651 行重构精简至 306 行，移除全部按 Stage/commit 追加的历史流水账小节与对比列，按稳定主题维度重组保留当前版本全量实测数据与复现命令。
  - 同步清理 `docs/blackbox-testing.md`、`docs/protocol.md`、`docs/architecture.md`、`docs/production-guide.md` 中的历史过渡表述并修正全部内部交叉引用锚点。
- **基准体系重构（标准真实弱网四层正交 + 0ms 极限矩阵与全量实测，GITHUB-52 / GITHUB-54 / GITHUB-53，PR #57 commit `cd2d127`）**：
  - 修复 `scripts/orb_wan_bench.sh` 小数丢包种子崩溃、参数透传缺失、`0ms` `tc netem delay` 异常及 `tbf` 双层深缓冲污染；升级 `examples/wan_netem_bench.rs` 支持同步多连接计时、按 CID 独立 SHA-256、动态 PMTU 放大比、CPU/kpps/ΔRTT/Jain's Fairness 与单进程连续短流迭代（`--msg-iters`）。
  - 实现 `--profile quick|standard`、`--mode loopback-limit`、`--rotate` 与 `--render-md` 工具链；将 `benches/spate_bench.rs` 0ms 基准统一为 `16 MiB` × `0/0.1/1/5/10/20%` 6 档；在 `AGENTS.md` §11.1 / §11.9 / §11.10 固化标准矩阵与双版本滚动对照规则。
  - 在 OrbStack Debian 13（`7.3.7-orbstack` arm64）完成 `--profile standard` 全量 97 档 / 219 轮实测（全量 SHA-256 通过）、对齐后 Criterion 基准与 64 连接内存探针实测；移除过时 `docs/wan_baseline_main.json`，落库瘦身双槽位 `docs/bench_results/{previous,latest}.json`（`4.7 KB` / `26.1 KB`），按双版本滚动规则更新 `docs/benchmarks.md` 并原地精简更新 `README.md`（仅最新 1 次摘要）。
- **标准 QUIC v1 协议兼容、`quinn` 双向真实互通与性能/内存优化（GITHUB-55 / GITHUB-57 / GITHUB-58 / GITHUB-82，PR #59 commit `7a00c16`、PR #60 commit `ba1dd02`、PR #61 commit `66ecec6`）**：
  - 在 `AGENTS.md` §11.11 固化标准 QUIC v1 唯一默认主路径、`quinn` 双向互通测试、Wire Sniffer 防造假与 `-5%` 性能不退化红线（PR #59，`7a00c16`）。
  - 基于 `rustls::quic`（`aws-lc-rs` 硬件加速）实现 RFC 9000 / RFC 9001 标准 QUIC v1 线协议与状态机，保留 1-RTT 自研 BBRv2、RACK-TLP、弹性防饥饿内存池与批量 UDP 收发；新增 `tests/quic_quinn_interop_test.rs`（6 项默认运行测试，覆盖 `Spate ↔ quinn` 双向多流 SHA-256、TLS 负向安全拒连、弱网代理、NAT 迁移与 Wire Sniffer）及 512 ranges QUIC ACK 精确长度编码（PR #60，`ba1dd02`）。
  - 实现 1-RTT `BytesMut` 零拷贝原地解密与 128 包发送批量化、修复 `examples/inflight_mem_probe.rs` 跨进程自签证书验签与偶数流 ID、新增 `CONNECTION_CLOSE` 3× 冗余发包消除 5% 丢包 5 秒尾延迟、完善握手后 Handshake 密钥释放与空闲缓冲缩容，并补充 `Endpoint::client()` / `Endpoint::server()` / `Endpoint::connect_addr()` 与 `EndpointConfig` 链式构造器（PR #61，`66ecec6`）。
  - 完成 `main@66ecec6` 全量 97 档 `--profile standard` 实测（Layer A GeoMean `9.126 MiB/s`，vs 明文基线 `-0.15%`；原 12 档 `8.919 MiB/s`，`+0.46%`；B1 0% 丢包冷/热重传率降至 `0.00%`，5% 丢包冷启动 Max 由 `5002ms` 降至 `501–1197ms`）与 64 并发内存探针实测，并按双版本滚动规范同步 `docs/bench_results/{previous,latest}.json`、`docs/benchmarks.md` 与 `README.md`。

