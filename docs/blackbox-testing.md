# 黑盒测试报告（`spate-udp`）

本文记录当前主干（`main@438bd45`，基于 `v0.4.2026122716` 合入大小包动态扩缩容、稳态防抖与高低并发防饥饿优化 PR #54）的全量黑盒测试覆盖、缺陷回归，并保留 `v0.4.2026122706` 限时阶梯压测及关键历史对照记录。完整基准与历史阶段对比见[基准与验证报告](benchmarks.md)。

## 1. 测试概况

| 项目 | 值 |
| :--- | :--- |
| 被测版本 | `main@438bd45`（基于 `v0.4.2026122716`，含 BBRv2 浅队列保护、DPLPMTUD 1500B 阶梯探测、RACK-TLP 乱序容忍、Light/Heavy 两级防饥饿池、`AutoTuneWindow` 滞回冷却、冷/热小包与混合并发回归） |
| 测试环境 | Apple M1 Pro（8 逻辑核），macOS 27.2.0 arm64；OrbStack Debian 13（`7.2.12-orbstack` arm64，4 vCPU，独立网络命名空间 `unshare -Urn`） |
| 工具链 | `rustc 1.101.0` / `cargo 1.101.0`，edition 2024，dev profile（opt-level 1） |
| 网络 | 本地回环 `127.0.0.1:0` / `[::1]:0`，真实 UDP 套接字，无 mock 服务（广域网 `tc netem` 实测见 [benchmarks.md §2.11–§2.13](benchmarks.md#213-大小包动态扩缩容稳态防抖与高低并发优化全量复测438bd45)） |
| 外部接口 | `Endpoint`、`EndpointConfig`、`FecMode`、`Connection`、`CloseInfo`、`Stream`、`RecvStream`、`SendStream`、`ConnectionStats`、`EndpointStats`、`Frame`、`AckRange`、`Packet`、`PacketHeader`、`ProtocolError`、`OutboundFilter`、`stream::StreamRecvBuffer` |
| macOS | 全量一次通过 **251 通过，0 失败，1 忽略**：112 单元 + 135 集成（其中 `blackbox_*` 112）+ 4 doctest；限时阶梯压测（`--ignored`，`v0.4.2026122706` 实测）1/1 通过（7 阶段、7,477,970 次回显、0 错误） |
| Linux | 全量一次通过 **251 通过，0 失败，1 忽略**（112 单元 + 135 集成 + 4 doctest），含 RTT 8/8（4.41s）、弹性预算 10/10（11.66s）、`1 → 128 → 1` 与混合防饥饿/冷热小包 3/3（3.29s） |
| 覆盖率 | macOS 行覆盖率 **96.15%**（10802 行中 416 行未覆盖）、函数 **98.13%**（804 中 15 未覆盖）、区域 **96.21%**，通过 80% 门槛（LLVM 报告 89 条函数数据不匹配告警） |

> **历史阶段记录（`v0.3` 时期）**：早期 `v0.3` 流读写分离、无锁遥测、保活与 `v0.3.2026122406` 混合互通对照及 Linux 窗口波动复核记录保留在 [benchmarks.md §2.4–§2.9 / §3.2 / §6](benchmarks.md) 与 [v0.3.2026122516 更新日志](update/v0.3.2026122516.md)；`v0.4` 升级了线协议（不与 `v0.3.x` 互通），且在 `v0.4` 上上述 Linux RTT/弹性预算全量测试已一次全绿。

## 2. 测试文件与运行命令

| 文件 | 用例数 | 默认运行 | 内容 |
| :--- | ---: | :--- | :--- |
| [`tests/common/mod.rs`](../tests/common/mod.rs) | — | — | 共享辅助：`bind_pair`、`make_payload`、`sha256_digest`、`IO_TIMEOUT` |
| [`tests/smoke_test.rs`](../tests/smoke_test.rs) | 2 | 是 | 基础流往返 + 优雅关闭；非法配置 + 畸形 UDP 后仍可用 |
| [`tests/blackbox_functional_test.rs`](../tests/blackbox_functional_test.rs) | 10 | 是 | 正常功能与状态流程（含自定义 `max_inflight_bytes` 小/大窗口传输） |
| [`tests/blackbox_boundary_test.rs`](../tests/blackbox_boundary_test.rs) | 12 | 是 | 边界、畸形输入、协议编解码、乱序缓冲、动态预算精确阈值校验（`max_connections` 与 `send_budget_ratio` 边界） |
| [`tests/blackbox_concurrency_test.rs`](../tests/blackbox_concurrency_test.rs) | 6 | 是 | 并发竞争、丢包、连接限额 |
| [`tests/blackbox_flow_control_test.rs`](../tests/blackbox_flow_control_test.rs) | 12 | 是 | Issue #14/#15/#19：服务端不读内存有界并恢复读取完整；丢弃流释放额度并对端停发；多流独立阻塞；连接级总窗口约束全部流；发送缓冲预算 128 KiB 阻塞与 ACK 释放；默认单流发送预算 2 MiB 阻塞与 ACK 释放；默认每连接发送预算 2 MiB 约束多流；单流 1 MiB 与第二流加入回落每流 512 KiB 动态升降级；两连接共享 512 KiB 发送池（各 256 KiB）并在空闲释放后唤醒扩容至 512 KiB；发送份额下调保留已接受数据；两连接共享 512 KiB 接收池（各 256 KiB）并在空闲释放后扩容至 512 KiB；accept 队列满拒绝新连接并恢复 |
| [`tests/blackbox_stream_split_test.rs`](../tests/blackbox_stream_split_test.rs) | 5 | 是 | `max_concurrent_streams = 1`、64 KiB 收发上限下的跨任务双向传输、满窗丢弃读半部唤醒写方、写半部自动 FIN 后读响应、首帧前停止发送、整窗迟到后新流恢复 |
| [`tests/blackbox_rtt_test.rs`](../tests/blackbox_rtt_test.rs) | 8 | 是 | 10/50/100/200/300ms 回显、128 KiB 单向传输、256 KiB 流控窗口更新、PMTU 预热合并与 `1437B` 公网 MTU 升档、200ms 尾包恢复、4 MiB 公网 MTU、50ms 单连接 16 MiB 弹性窗口、100ms 抖动/乱序低假重传回归 |
| [`tests/blackbox_elastic_budget_test.rs`](../tests/blackbox_elastic_budget_test.rs) | 10 | 是 | 单连接封顶、多连接重平衡、收发窗口快扩慢缩、显式上限、慢读与高 RTT |
| [`tests/blackbox_elastic_scale_test.rs`](../tests/blackbox_elastic_scale_test.rs) | 3 | 是 | `1 → 128 → 1` 动态并发弹性伸缩、1 大流 + 32 轻连 + 慢读混合防饥饿公平性、200ms RTT/1472B MTU 下 `1000 × 256B` 冷/热态小包（0%/10% 丢包）回归 |
| [`tests/blackbox_dualstack_test.rs`](../tests/blackbox_dualstack_test.rs) | 14 | 是 | Issue #7：IPv4+IPv6 双栈同端口/通配/显式端口/反向入参、跨 socket 共享限额与关闭后跨族释放槽位、仅 IPv6 拒收 IPv4、非法监听地址与冲突回滚、IPv4-mapped 规范化与 `AddrNotAvailable`、跨族 ping-pong 迁移 ingress socket、同 CID 双 socket 及 16 原始 socket 并发只 accept 一次、并发 close/循环重绑/Drop 释放 |
| [`tests/blackbox_brutal_test.rs`](../tests/blackbox_brutal_test.rs) | 6 | 是 | 近期可靠性暴力场景：PMTU 探测全丢回退与普通帧不超 chunk_size；`max_inflight_bytes=1/256`；`rto=250ms` 初始 PTO；100ms RTT 连续 3 轮 Tail Loss Probe；延迟 ACK 旧 PN 回收与 RTT 采样；接收窗口内乱序可重组、超窗丢弃不回 ACK、读后 `MaxStreamData` 更新并恢复 |
| [`tests/blackbox_budget_brutal_test.rs`](../tests/blackbox_budget_brutal_test.rs) | 5 | 是 | Issue #19 动态预算暴力场景：4 连接共享发送池逐连接释放份额重平衡；单连接 4 流共享发送池逐流释放份额重平衡；64 KiB 发送预算阻塞写入后关闭连接唤醒返回 `BrokenPipe`；未知 CID 纯 ACK 不创建路由/连接槽，`Ack+Stream` 与纯 Stream 正常建连；两连接共享发送池中 abort/drop 连接释放份额后另一连接扩容并完成数据传输 |
| [`tests/blackbox_lifecycle_test.rs`](../tests/blackbox_lifecycle_test.rs) | 14 | 是 | endpoint close/drop 终止活跃连接并释放端口；致命接收错误终止全部路由；connection drop 后流 EOF/写错误与同 CID 复用；stream finish 幂等、零长度读写与写后报错；空闲 flush 与关闭唤醒；`migrate_socket` 直调；迁移失败恢复；预算阻塞写唤醒；stats 初值、半关闭与回收、控制帧在途字节、PMTU 探测确认和迁移重置；全部协议帧变体往返 |
| [`tests/blackbox_idle_timeout_test.rs`](../tests/blackbox_idle_timeout_test.rs) | 4 | 是 | 持续往返流量刷新空闲计时（200ms RTT 延迟代理）；畸形报文不刷新空闲计时；连接间空闲超时隔离；迁移后空闲超时关闭 |
| [`tests/blackbox_keep_alive_test.rs`](../tests/blackbox_keep_alive_test.rs) | 3 | 是 | 校验间隔、单端保活跨两次空闲时限后可再开流、无回包时即使重传也能超时回收 |
| [`tests/e2e_test.rs`](../tests/e2e_test.rs) | 3 | 是 | 丢包下完整传输与迁移 |
| [`tests/repro_wan_high_rtt.rs`](../tests/repro_wan_high_rtt.rs) | 1 | 是 | 150ms WAN RTT 传输 |
| [`tests/repro_stream_quota_leak.rs`](../tests/repro_stream_quota_leak.rs) | 6 | 是 | 缺陷 #1 回归测试（双向 FIN 释放配额、双顺序与超限抑制静默 ACK） |
| [`tests/repro_close_reason.rs`](../tests/repro_close_reason.rs) | 5 | 是 | 缺陷 #2 的 4 项长度边界回归；多等待者、二进制原因、重复关闭和事后查询 |
| [`tests/repro_ingress_socket_hijack.rs`](../tests/repro_ingress_socket_hijack.rs) | 1 | 是 | 缺陷 #11 回归：跨地址族非法报文不得劫持 ingress socket，后续合法回包正常送达 |
| [`tests/repro_recv_error_termination.rs`](../tests/repro_recv_error_termination.rs) | 2 | 是 | 缺陷 #23 回归：服务端 endpoint drop 后周期写入连接在 `idle_timeout` 内关闭并通知读端；静默对端下重传不刷新 `last_activity`，`idle_timeout` 仍触发关闭 |
| [`tests/repro_connection_drop_wakes_blocked_writer.rs`](../tests/repro_connection_drop_wakes_blocked_writer.rs) | 3 | 是 | 缺陷 #25 回归：drop 全部 `Connection` 唤醒发送预算阻塞写入；部分 clone drop 保持阻塞直到最后一个句柄释放；多流共享预算同时唤醒 |
| [`tests/performance_stress_test.rs`](../tests/performance_stress_test.rs) | 1 | `#[ignore]` | 限时阶梯压力测试（约 100s） |

```bash
# 默认套件：112 单元 + 2 smoke + 112 blackbox + 3 e2e + 18 repro + 4 doctest = 251；另有 1 项限时压测默认忽略
cargo test --workspace --all-features --no-fail-fast

# 单独验证六项遥测指标
cargo test --test blackbox_lifecycle_test --test blackbox_concurrency_test \
  --test blackbox_flow_control_test --test blackbox_brutal_test -- \
  lifecycle_stats_ lifecycle_flush_ concurrency_max_connections_ flow_control_accept_backlog_ brutal_pmtu_

# Linux 弹性预算失败复核（可追加 --test-threads=1 对照串行执行）
cargo test --test blackbox_elastic_budget_test -- elastic_multi_stream_ elastic_burst_new_connections_ --nocapture

# 各黑盒套件
cargo test --test smoke_test
cargo test --test blackbox_functional_test
cargo test --test blackbox_boundary_test
cargo test --test blackbox_concurrency_test
cargo test --test blackbox_flow_control_test -- --nocapture
cargo test --test blackbox_stream_split_test
cargo test --test blackbox_rtt_test -- --nocapture
cargo test --test blackbox_elastic_budget_test
cargo test --test blackbox_elastic_scale_test
cargo test --test blackbox_dualstack_test
cargo test --test blackbox_brutal_test -- --nocapture --test-threads=1
cargo test --test blackbox_budget_brutal_test -- --nocapture --test-threads=1
cargo test --test blackbox_lifecycle_test -- --test-threads=1
cargo test --test blackbox_idle_timeout_test -- --test-threads=1
cargo test --test blackbox_keep_alive_test

# Issue #1 并发流配额回归测试（已默认启用）
cargo test --test repro_stream_quota_leak

# Issue #2 关闭原因边界回归测试（已默认启用）
cargo test --test repro_close_reason

# Issue #11 双栈跨族非法报文回归测试（已默认启用）
cargo test --test repro_ingress_socket_hijack -- --nocapture --test-threads=1

# Issue #23 接收任务退出终止传播与重传不刷新空闲计时回归测试（已默认启用）
cargo test --test repro_recv_error_termination -- --nocapture

# Issue #25 Connection drop 唤醒预算阻塞写回归测试（已默认启用）
cargo test --test repro_connection_drop_wakes_blocked_writer -- --nocapture --test-threads=1

# 限时阶梯压测（约 100s，硬超时 120s）
cargo test --test performance_stress_test -- --ignored --nocapture --test-threads=1

# 覆盖率（要求 >= 80%）
cargo llvm-cov --workspace --all-features --summary-only --fail-under-lines 80
```

测试等待均使用 `tokio::time::timeout` 或 channel 事件，未使用固定 `sleep` 等待就绪；常规测试绑定 `127.0.0.1:0`，双栈测试绑定 `127.0.0.1:0` 与 `[::1]:0`（不支持 IPv6 时显式跳过），无外部副作用。

## 3. 覆盖矩阵

### 3.1 按测试类型

| 测试类型 | 覆盖情况 | 未覆盖 | 结果 |
| :--- | :--- | :--- | :--- |
| 冒烟测试 | 2/2 | 无 | PASS |
| 正常功能 | 10/10 | 无 | PASS |
| 异常及边界 | 12/12 | 无 | PASS |
| 业务流程 | 双向半关闭、服务端发起流、close 通知、idle_timeout、迁移 + 统计 | — | PASS |
| 生命周期与迁移 | 14/14（endpoint close/drop、connection drop、CID 复用、stream 契约、flush、migrate_socket、失败恢复、阻塞写唤醒、stats、PMTU 与协议帧） | — | PASS |
| RTT / 动态弹性预算与伸缩 | macOS 与 Linux 全量均一次通过（RTT 8/8、弹性预算 10/10、`1 → 128 → 1` + 混合防饥饿 + 冷/热小包 3/3） | — | PASS |
| 空闲超时语义 | 4/4（持续流量刷新、畸形报文不刷新、连接隔离、迁移后超时） | — | PASS |
| 保活与关闭通知 | 保活 3/3；本端、对端各两个等待者和事后查询；空闲、端点关闭、跨路由致命接收错误的原因 | 未验证真实 NAT 映射时限 | PASS |
| 并发及稳定性 | 6/6（另有双栈并发与多源同 CID 竞争 14/14） | 长时间稳定性（>100s） | PASS |
| 双栈监听与跨族路由 | 14/14 | 同族多监听地址（设计不支持） | PASS |
| 流控与资源上限 | 12/12 | 真实慢消费者跨主机场景 | PASS |
| 流读写分离 | 5/5（并发双向传输、独立半关闭、迟到数据与配额回收） | — | PASS |
| 近期可靠性暴力场景 | 6/6 | 真实公网路径丢包/乱序 | PASS |
| 动态预算暴力场景 | 5/5 | 真实跨主机并发连接 | PASS |
| 缺陷回归（已修复） | 16/16（Issue #1 6 + #2 4 + #11 1 + #23 2 + #25 3） | — | PASS |
| 性能及限时压力 | 1/1（7 阶段，100.13s，`v0.4.2026122706` 实测） | 多连接、跨主机 | PASS |

### 3.2 按功能领域

| 功能领域 | 已覆盖场景 | 未覆盖 / 备注 | 结果 |
| :--- | :--- | :--- | :--- |
| Endpoint 与配置校验 | 默认/自定义配置绑定、`local_addr`、`validate` 非法组合矩阵、`AddrInUse`、Endpoint close 幂等并拒绝新工作、Endpoint close/drop 终止活跃连接与释放端口、关闭后 `local_addr` 报错/`local_addrs` 为空、双栈监听地址校验/通配/显式端口冲突回滚/反向入参顺序 | 同族多监听地址（设计不支持） | PASS |
| 双栈监听与跨族路由 | 双栈同端口与通配服务、`local_addrs` 顺序、跨 socket 共享 `max_connections` 与关闭后跨族释放槽位、仅 IPv6 拒收 IPv4、IPv4-mapped 规范化与 `AddrNotAvailable`、同 CID 双 socket/16 原始 socket 并发只 accept 一次、跨族 ping-pong 迁移、并发 close/循环重绑/Drop 释放、非法跨族报文不劫持 ingress socket（#11 已修复） | 同族多监听地址（设计不支持） | PASS |
| 连接建立与状态 | `connect`/`accept`、`Connection::clone` 共享状态、`is_closed`、close 通知并阻断后续操作、重复 connect/close 循环、重复 CID 返回 `AlreadyExists`、`max_connections` 上限与关闭后回收、接收任务致命错误终止全部路由/连接并通知读端（#23 已修复；多路由与 `idle_timeout=None` 场景已覆盖）、connection drop 后流 EOF/写错误与同 CID 复用、Connection drop 与 Endpoint drop 唤醒发送预算阻塞写（#25 已修复） | — | PASS |
| 空闲超时 | `idle_timeout` 超时关闭、`idle_timeout: None` 保持连接可用、对端 endpoint drop 后周期写入连接在 `idle_timeout` 内关闭、静默对端下重传不刷新空闲计时（#23 已修复）、持续往返流量刷新空闲计时、畸形报文不刷新空闲计时、连接间空闲超时隔离、迁移后空闲超时关闭 | 超时与迁移组合已覆盖 | PASS |
| 流生命周期 | `open_stream`/`accept_stream`、服务端发起流、双向半关闭、极端/重复 `stream_id`、同 id 竞争仅 1 成功、完成后配额回收与超限抑制 ACK（#1 已修复）、`finish` 幂等、零长度读写、写后 `finish` 返回 `BrokenPipe` | — | PASS |
| 流数据传输与流控 | `max_chunk_size` 1/64/1337/9181 + `initial_cwnd=1`、1 MiB 大包、读写 EOF 边界、backpressure；服务端不读时内存有界、丢弃流释放额度、多流独立阻塞、连接级总窗口、发送缓冲预算、单流与多流动态升降级、全局发送/接收池多连接共享与空闲唤醒、发送份额下调不丢数据、配置校验、accept 队列上限、多连接/多流共享池份额重平衡、阻塞写入关闭/endpoint close/Connection drop/Endpoint drop 唤醒、未知 CID 纯 ACK 过滤、Drop 释放共享份额（#14/#15/#19/#25） | 真实跨主机慢消费者 | PASS |
| 多路复用 | 4 客户端 × 4 流 × 16 KiB 完整性、无队头阻塞、5% 丢包 3 流完整性 | — | PASS |
| 丢包与可靠性 | 5% 丢包完整性；30%/50%/70% 丢包与接收窗口溢出重传（既有 e2e）；PMTU 探测包全丢回退、`max_inflight_bytes=1/256`、`rto=250ms` 初始 PTO、连续 3 轮 TLP、延迟 ACK 旧 PN 回收、超窗丢弃不回 ACK 与读后窗口更新恢复 | 真实跨网络丢包/乱序 | PASS |
| 无锁遥测 | 单向 FIN 保留流、双向结束回收、可靠控制帧占用在途字节、最小 RTT 采样、PMTU 探测全丢保持 1337、探测确认及迁移 `1200 → 4096 → 1200`；连接或队列满时拒绝计数增长、恢复后准入数增长，主动连接不计入 | 字段不保证跨指标同时采样 | PASS |
| 连接迁移与统计 | `stats()` 初值与关闭状态、`migrate()` 后数据连续、`peer_addr`/`migrations` 更新；e2e 迁移（既有）；`migrate_socket` 直接调用；迁移失败保持连接可用；关闭后迁移返回 `BrokenPipe`；跨族 v4↔v6 多次迁移与回包源地址验证；非法跨族报文不改变 `peer_addr`/ingress（#11 已修复） | — | PASS |
| 协议编解码 | `Frame`/`Packet` 极端字段 roundtrip、全部帧变体 roundtrip、截断/超长帧拒绝、2000 + 500 次确定性 fuzz | 覆盖率引导 fuzz | PASS |
| 乱序重组 | `StreamRecvBuffer` 重叠插入模型 fuzz（2000 轮）、EOF 边界；真实 UDP 窗口内乱序重组、超窗丢弃不 ACK、读后窗口更新与恢复 | — | PASS |
| 并发竞争 | 同 stream id 竞争、并发 flush、connect/close 循环、多客户端多流、双栈 8 任务并发 close | 超大规模并发 | PASS |
| 限时压力 | 7 阶段 64B 回显阶梯压测（并发 1 → 4 → 16 → 64 → 128 → 1，`v0.4.2026122706` 实测） | 多连接、跨主机、长时间稳定 | PASS |
| 高 RTT 延迟与吞吐 | 10/50/100/200/300ms RTT（单向延迟 RTT/2）下的回显、128 KiB 单向传输和 256 KiB 流控窗口更新；PMTU 合并、TLP 与配置 RTO、4 MiB 公网 MTU、16 MiB 弹性窗口、100ms 抖动/乱序低假重传及 200ms 冷/热小包 | 真实公网路径未测（广域网 `tc netem` 弱网实测见 `benchmarks.md §2.11–§2.13`） | macOS 8/8；Linux 8/8 |

### 3.3 尚未覆盖的场景

- 跨主机/公网路径、真实网络丢包/乱序、路径 MTU 变化与 DPLPMTUD 真实探测（本地延迟代理覆盖 10–300ms RTT）。
- Windows；同族多监听地址（设计不支持）。
- 超过 100s 的长时间稳定性、超过 128 并发流/单连接的规模压力。
- 缺陷 #11 已修复并纳入默认回归套件，未覆盖真实网络下的跨族异常报文组合。
- 缺陷 #23 已修复并纳入默认回归套件，在 macOS 与隔离 Linux 回环验证了致命接收错误的多路由传播，未覆盖 Windows 的 UDP 错误上报差异与真实公网路径。
- 缺陷 #25（drop `Connection` 后预算阻塞写未唤醒）已修复并纳入默认回归套件，仅在本地回环验证。
- 覆盖率引导的模糊测试（仅确定性随机用例）。

## 4. 已确认缺陷

### 缺陷 #1：双向完成的流不释放 `max_concurrent_streams` 配额（已修复）

- **类型 / 优先级**：Bug / P1
- **Issue**：https://github.com/cherish-ltt/spate/issues/1
- **回归**：`tests/repro_stream_quota_leak.rs` 的 6 个测试（已移除 `#[ignore]` 默认执行，6/6 通过）
  - `completed_stream_should_allow_next_peer_stream_to_be_accepted`
  - `completed_stream_should_release_server_side_open_stream_quota`
  - `default_limit_sequential_streams_exhaust_quota`
  - `max_concurrent_streams_two_allows_new_stream_alongside_active_after_one_completes`
  - `reversed_fin_order_releases_client_side_quota`
  - `over_limit_inbound_stream_is_not_silently_acked_and_recovers_on_slot_release`
- **原现象**：`max_concurrent_streams=1` 时，双向 FIN 均完成后服务端配额未释放：`srv_conn.open_stream(2)` 报 `max concurrent streams exceeded`；客户端新流可开、`flush()` 返回 `Ok`，但服务端 `accept_stream()` 永不返回（新流被静默丢弃）。默认上限 1024 下，连续 1024 条顺序双向流后第 1025 条被静默丢弃。
- **修复**：`retire_if_done` 仅在 `recv_buf.is_eof()` 时清理 `app_tx` 并在双向完成后移除流释放配额；`send_one_from_stream` 发送 FIN 后同步触发 `retire_if_done`；`handle_stream_frame` 对超限入站新流返回 `dropped = true` 以抑制静默 ACK，待槽位释放后通过重传恢复。

### 缺陷 #2：`Connection::close` 对超长 reason 返回 `Ok` 但 `ConnectionClose` 未送达对端（已修复）

- **类型 / 优先级**：Bug / P3
- **Issue**：https://github.com/cherish-ltt/spate/issues/2
- **回归**：`tests/repro_close_reason.rs` 默认 5/5 通过，前 4 个为原长度回归，第 5 个验证关闭通知。
  - `close_with_reason_over_datagram_limit_must_not_report_success_without_notifying_peer`
  - `close_with_reason_over_u16_limit_must_not_report_success_without_notifying_peer`
  - `close_with_empty_and_max_reason_delivers_to_peer`
  - `close_rejects_oversized_reasons_and_keeps_connection_usable`
  - `closed_wakes_all_waiters_and_preserves_first_binary_reason`
- **原现象**：`reason` 长度 0/9000/9195 正常送达；9196、10000、65535、70000 时 `close()` 返回 `Ok(())`、本地 `is_closed()==true`，但对端 300ms 内未收到 `ConnectionClose`、`is_closed()==false`。9195 = `9216 - 16 - 5` 为单包上限。
- **修复**：新增 `MAX_CLOSE_REASON_LEN`（9195 字节），在 `Connection::close` 入口及 `ConnectionActor::send_close_packet` 校验长度超限返回 `InvalidInput`（保持连接打开以便重试）；仅在 `ConnectionClose` 实际发送成功后才终止 actor 并返回 `Ok(())`，同时保留已关闭连接重复 `close()` 的幂等 `Ok(())` 契约。

### 缺陷 #11：双栈非法报文跨地址族到达劫持 ingress socket（已修复）

- **类型 / 优先级**：Bug / P2
- **Issue**：https://github.com/cherish-ltt/spate/issues/11
- **回归**：`tests/repro_ingress_socket_hijack.rs` 的 1 个测试（已移除 `#[ignore]` 默认执行，1/1 通过）
- **原现象**：双栈服务端 IPv4 连接收到来自 IPv6 监听 socket 的非法报文（携带相同 CID、未知帧类型 `0x99`）后，`srv_conn.peer_addr()` 保持原 IPv4 地址不变，但服务端后续合法回包超时，客户端 `read_exact` 在 2 秒内收不到数据。
- **预期行为**：非法报文不得修改连接状态，不得切换 `peer_addr` 与 ingress socket；服务端后续回包仍应通过原 IPv4 监听 socket 发往原客户端。
- **根因（代码证据）**：`DemuxRouter::dispatch` 对已存在 CID 路由直接投递；`ConnectionActor::handle_pkt_batch` 在 `handle_incoming_datagram` 校验合法性之前就执行 `self.socket = socket; self.is_connected = connected;`，校验失败后 ingress socket 已变为另一协议族，后续 `send_to(self.peer_addr)` 跨族发送失败。
- **修复**：新增 `ConnectionActor::apply_ingress`，仅在报文通过快速路径结构检查或 `Packet::validate_bytes` 校验后更新 `socket` 与 `is_connected`；非法报文直接返回，不修改 ingress socket、`peer_addr` 或迁移状态。
- **状态**：已修复，回归测试默认运行并通过。

### 缺陷 #23：接收任务错误退出不终止连接且重传刷新空闲计时（已修复）

- **类型 / 优先级**：Bug / P1
- **Issue**：https://github.com/cherish-ltt/spate/issues/23
- **回归**：`tests/repro_recv_error_termination.rs` 的 2 个测试（默认执行，2/2 通过）
  - `peer_endpoint_drop_closes_connected_client_with_periodic_writes`
  - `retransmissions_do_not_refresh_idle_timeout_for_silent_peer`
- **原现象**：服务端 `Endpoint` 被 drop 后，connected client 若保持周期写入，`Connection::is_closed()` 长期为 `false`，`packets_received` 停止增长而 `packets_sent` 因重传持续增长，`idle_timeout` 永不触发，读端也收不到 EOF/错误；无写入时 `idle_timeout` 仍可正常关闭。
- **根因**：`run_socket_recv` 在 `ECONNREFUSED` 等接收错误时直接退出，`run_demux` 仅停止读包并继续持有 `routes`，既有连接 actor 的 `pkt_rx` 不关闭；同时 `send_buf_wire` 在每次成功发送后刷新 `last_activity`，重传（及 ACK/流控探测）持续重置空闲计时。
- **修复**：`run_demux` 遇致命接收错误后记录 `io::ErrorKind` 并释放全部路由。连接 Actor 在 `pkt_rx` 关闭时报告 `CloseInfo::TransportError` 并退出，读端得到 EOF/错误；仅新应用/控制数据与有效入站报文刷新 `last_activity`，发送重传、纯 ACK、流控探测或保活探测不刷新空闲计时。
- **状态**：已修复，回归测试默认运行并通过（修复前两用例均失败，修复后 2/2 通过）。

### 缺陷 #25：drop Connection 后发送预算阻塞写永不唤醒（已修复）

- **类型 / 优先级**：Bug / P2
- **Issue**：https://github.com/cherish-ltt/spate/issues/25
- **回归**：`tests/repro_connection_drop_wakes_blocked_writer.rs` 的 3 个测试（已移除 `#[ignore]` 默认执行，3/3 通过）
  - `dropping_connection_wakes_writer_blocked_on_send_budget`
  - `dropping_one_connection_clone_keeps_blocked_writer_alive_until_last_handle`
  - `dropping_connection_wakes_multiple_streams_blocked_on_send_budget`
- **原现象**：配置 `max_send_buffer_bytes = 64 KiB`，流写入 256 KiB 数据并在发送预算耗尽后阻塞；此时 drop 全部 `Connection` 句柄，阻塞写入任务在 2 秒（乃至长期）内不会被唤醒，`timeout` 返回 `Elapsed`，而不是返回连接终止错误。对照 `Connection::close()` 与 `Endpoint::close()` 均可唤醒阻塞写并返回 `BrokenPipe`。
- **预期行为**：drop 最后一个 `Connection` 句柄后，连接 actor 终止，关联 `Stream` 的阻塞写入应尽快被唤醒并返回错误（如 `BrokenPipe`）。
- **根因（代码证据）**：`ConnectionInner::drop` 仅 `abort` actor；`ConnectionActor::drop` 只递减 `budget_pool` 活跃计数，未关闭 `send_budget_conn` 与各流 `send_budgets` 的 `ByteBudget`；`StreamFlowControl` 持有 `Arc<ByteBudget>`，预算对象保持 `closed == false`；`src/stream.rs` 的 `wait_for_budget` 仅等待预算 `Notify`，不监听连接/写通道终止。
- **修复**：`ConnectionActor::drop` 统一调用 `terminate_actor()`，关闭连接与各流预算、设置流停止标志、记录首次关闭原因并唤醒 flush 与关闭等待者，使 drop/abort 与 `Connection::close()`、`Endpoint::close()` 终止语义一致；新增单元测试 `actor_drop_closes_budgets_and_wakes_blocked_writer` 与 2 个生命周期黑盒用例（Connection drop / Endpoint drop）。
- **状态**：已修复，回归测试默认运行并通过。

## 5. 限时阶梯压力测试

### 5.1 方法

- 文件：`tests/performance_stress_test.rs`，单测试 `limited_ladder_stress_echo`，`#[ignore]`，4 线程 Tokio 多线程运行时。
- 负载：1 条连接、128 条常驻回显流；每次 64B 确定性负载的 `write_all` → `read_exact` → 逐字节比较。
- 阶段：预热 10s（并发 1）→ 基准 20s（并发 1）→ 阶梯 4×15s（并发 4/16/64/128）→ 恢复 10s（并发 1），合计 100s；外层 `tokio::time::timeout(120s)` 硬超时。
- 指标：ops/s、双向 payload MiB/s、延迟样本（每 16 次采样一次，微秒）、成功率、进程 RSS（`ps -o rss=`）、进程 CPU 时间（`ps -o time=`）。
- 实测耗时：**单轮 100.13s**（阶段合计 100.00s）；累计执行 1 轮 100.13s（预算 ≤10 分钟）。以下为 `v0.4.2026122706`（`600fde7`）最新实测。

### 5.2 实测结果

环境：Apple M1 Pro 8 逻辑核，macOS 27.2.1，Rust `1.101.0`，dev profile（opt-level 1），`cargo test --test performance_stress_test -- --ignored --nocapture --test-threads=1`。

| 阶段 | 并发 | 耗时 | ops | ops/s | 双向 MiB/s | p50 µs | p95 µs | p99 µs | max µs | 成功率 | RSS (KiB) | 进程 CPU 时间（占墙钟） |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 预热 | 1 | 10.00s | 263,994 | 26,399 | 3.22 | 30 | 66 | 108 | 52,586 | 100% | 10,224 → 12,464 | 7.99s（80%） |
| 基准 | 1 | 20.00s | 364,604 | 18,230 | 2.23 | 52 | 94 | 131 | 3,266 | 100% | 12,464 → 10,896 | 16.16s（81%） |
| 阶梯-4 | 4 | 15.00s | 509,458 | 33,964 | 4.15 | 113 | 176 | 216 | 23,721 | 100% | 10,896 → 7,536 | 26.92s（179%） |
| 阶梯-16 | 16 | 15.00s | 1,283,401 | 85,558 | 10.44 | 167 | 265 | 483 | 70,120 | 100% | 7,536 → 9,936 | 32.42s（216%） |
| 阶梯-64 | 64 | 15.00s | 2,330,351 | 155,321 | 18.96 | 371 | 567 | 922 | 79,265 | 100% | 9,936 → 17,584 | 42.13s（281%） |
| 阶梯-128 | 128 | 15.00s | 2,577,035 | 171,793 | 20.97 | 714 | 948 | 1,167 | 79,492 | 100% | 17,584 → 22,192 | 46.02s（307%） |
| 恢复 | 1 | 10.00s | 149,127 | 14,913 | 1.82 | 59 | 106 | 150 | 20,166 | 100% | 22,192 → 22,192 | 8.28s（83%） |

合计：**7,477,970 次回显，0 错误，成功率 100%**，阶段合计 100.00s，总墙钟 100.13s。

### 5.3 趋势与观察

- **扩展性（对比 `v0.3` 大幅跃升）**：并发 1 → 4 → 16 → 64 → 128 时吞吐持续攀升（18,230 → 33,964 → 85,558 → 155,321 → 171,793 ops/s），128 并发较 `v0.3.2026122406`（73,094 ops/s）提升 **`2.35x`**，合计回显数由 `4,424,723` 增至 **`7,477,970`**（`+69.0%`）。
- **延迟**：并发 1 基准 p50 52µs / p99 131µs；并发 128 时 p50 714µs / p99 1,167µs（较 `v0.3` 的 p50 1,698µs / p99 3,122µs 分别降低 `58%` / `63%`）。
- **恢复**：恢复阶段（并发 1）p50 59µs / p99 150µs，0 错误，延迟快速回落至基准水平附近。
- **资源**：进程 CPU 时间从基准 81% 墙钟升至 128 并发 307% 墙钟；RSS 峰值仅 **22,192 KiB（约 21.7 MiB）**，较 `v0.3` 峰值 149,280 KiB（145.8 MiB）大幅降低 **`85%`**，全程内存占用平稳有界。
- **与单向吞吐基准口径区分**：`docs/benchmarks.md` 的 50 MiB 单向大块吞吐（`v0.4` 1,508.31 MiB/s）与本测试的 64B 请求-响应回显负载模型不同，**不可直接比较**；本压测仅用于观察并发扩展与恢复趋势，不设合格阈值。
- **结论**：7 阶段 0 错误、数据逐次校验一致、高并发扩展与内存控制显著优于 `v0.3`；未发现新的性能缺陷。

## 6. 审查限制与待验证

- 第 5 节的压测为 macOS 本地回环 dev profile（opt-level 1）单轮实测，用于观测高并发回显扩展与恢复趋势，不能直接等同于 release 构建或跨主机公网性能。其他覆盖限制见第 3.3 节。
- 带 RTT 黑盒测试通过本地 UDP 延迟代理注入 10–300ms RTT（单向延迟 `RTT / 2`），不等同于真实公网链路（真实 Linux `ip netns` + `tc netem` 弱网实测见 [基准报告 §2.11](benchmarks.md#211-stage-17-广域网-tc-netem-弱网优化演进与双标尺对比)）。默认 `rto = 70ms` 下高 RTT 档的初始重传属预期（见 [issue #8](https://github.com/cherish-ltt/spate/issues/8)）。
- 已报告的缺陷 #1、#2、#11、#23 与 #25 均已修复，对应回归测试已移除 `#[ignore]` 并纳入默认测试套件。
