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
  - 完成 `main@66ecec6` 全量 97 档 `--profile standard` 实测（Layer A GeoMean `9.126 MiB/s`；原 12 档 `8.919 MiB/s`；B1 0% 丢包冷/热重传率降至 `0.00%`，5% 丢包冷启动 Max 由 `5002ms` 降至 `501–1197ms`）与 64 并发内存探针实测，并按双版本滚动规范同步 `docs/bench_results/{previous,latest}.json`、`docs/benchmarks.md` 与 `README.md`（PR #62，`2154e24`）。
- **API 易用性增强与文档对齐（PR #63，commit `804f1b6`）**：
  - 为 `EndpointConfig` 补充场景预设（`wan_default()`、`low_latency()`、`high_throughput()`、`memory_constrained(global_buffer_bytes)`）与链式 `with_*` Builder 方法及 `validate()` 校验，保持全部既有字段向后兼容。
  - 新增 DER 证书便捷构造入口（`Endpoint::server_with_cert_der`、`Endpoint::client_with_root_certs_der`、`EndpointConfig::with_server_cert_der`、`EndpointConfig::with_client_root_certs_der`），简化标准 QUIC v1 / TLS 1.3 接入。
  - 更新 `src/lib.rs` 顶层文档与 Quick Start 示例，新增 `tests/api_ergonomics_test.rs`（6 项黑盒测试）。
- **每连接内存布局优化与握手可靠确认（PR #64，commit `8db2238`）**：
  - 将发送侧在途双表合一并优化每连接内部数据结构与缓冲布局，收紧“先预留再授信”全局弹性池核算，64 并发实时收发 RSS 压降至 `3.47 MiB/conn`。
  - 完善服务端 `HANDSHAKE_DONE` 可靠发送与重传确认逻辑。
- **BBRv2 浅队列削峰、AutoTune 滑窗与 Pacer 突发控制（PR #65，commit `2c4bbf5`）**：
  - 优化 BBRv2 高 BDP 爬升与浅队列丢包削峰响应，改进 `AutoTuneWindow` 滑窗采样与 `BytePacer` 突发上限控制，浅队列 `lim250/lim150` 有效吞吐显著提升且重传率大幅下降。
- **可靠恢复热路径升级（PR #66，commit `15bebce`）**：
  - 将 `RecvPnWindow` 扩大至 `16384`、引入动态 ACK 触发与合并策略，修复 3-pkt 快速重传判定边界并对齐 RFC 9002 PTO 退避计算。
- **Linux `UDP_SEGMENT` (GSO) 批量发送与精确 1-RTT MTU 预算（PR #67，commit `08a815e`）**：
  - 在 Linux 平台实现 `UDP_SEGMENT`（GSO）批量发送与不支持时的自动平滑降级，精确核算标准 QUIC v1 1-RTT MTU 载荷预算；新增 `tests/udp_gso_test.rs`。
- **无锁化 `BatchPool`、零分配 ACK 帧解码与 500M/5% Startup 协同修复（PR #68，commit `4e7786e`）**：
  - 将 `Endpoint` 收发路径 `BatchPool` 升级为无锁池化复用，实现接收路径零分配 `ACK` 帧解码，并修复高 BDP 5% 丢包下 BBRv2 Startup 协同退化。
- **BBRv2 浅队列弹性检测与 Cruise 松绑修复及全量 97 档基准双版本同步（GITHUB-97，commit `8c2d93b`）**：
  - 将 `SHALLOW_LOSS_THRESH` 调至 `0.32`、`SHALLOW_MIN_ROUND_PKTS` 调至 `64`、弹性检测样本与降幅门槛收紧至 `r_tot >= 48` 且 `>= 40%` 相对降幅（或 `< 8%`），消除 20% 高随机丢包下的弹性误判锁窗；将 Cruise 非浅队列平 RTT 松绑条件扩展覆盖 `1%` 随机丢包（`loss_rate_ewma > 0.005 && loss_in_round`）并新增 2 项 BBR 单元测试。
  - 完成 `8c2d93b` 全量 97 档 `--profile standard --rotate` 实测（97/97 SHA-256 全绿，Layer A 26 档 GeoMean `8.986 MiB/s`，原 12 档 `8.874 MiB/s`，`lim250/lim150` 达 `10.42 / 9.99 MiB/s`，Layer D `0ms/0%/1c` 达 `231.67 MiB/s`）与 64 连接内存探针复核（`default live 3.47 MiB/conn`），并按双版本滚动规范同步 `docs/bench_results/{previous,latest}.json`、`docs/benchmarks.md` 与 `README.md`（PR #69，`521d58c`）。
- **重审并修订性能基线与回退红线规范（`AGENTS.md §11.11`）**：
  - 废除原 `AGENTS.md §11.11` 中永久锚定历史明文基线的条款并清理 `docs/benchmarks.md`、`docs/update/unreleased.md` 中的明文基线引用；明确禁止一切文档引用明文基线，改以“当前 `main` 分支同环境实测 + 文档记录既有 QUIC v1 基准取最高值”作为动态基线（常规 5% 回退红线，重大优化收益引发的局部权衡回退经充分实测披露与评审后可接受）。

