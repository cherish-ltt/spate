# 黑盒测试报告（`spate-udp`）

本文记录流读写分离、无锁遥测、空闲保活与关闭通知的组合测试，并保留各自的对照结果。完整统计见[基准与验证报告](benchmarks.md#6-测试套件与代码覆盖率)。第 5 节的历史阶梯压测不计入本轮测试；已发布版本的按字节窗口与弹性预算实测见 [v0.3.2026122406 更新日志](update/v0.3.2026122406.md)。

## 1. 测试概况

| 项目 | 值 |
| :--- | :--- |
| 被测版本 | 组合版 `eb57375`（主干 `48b54df` + 连接生命周期改动）；保活对照 `77e63c6` → `03032c8`，另与 `v0.3.2026122406` 混合互通 |
| 测试环境 | macOS 27.2.1 arm64；OrbStack Debian 13 arm64，4 CPU，独立网络命名空间 |
| 工具链 | `rustc 1.100.1` / `cargo 1.100.1`，edition 2024，dev profile（opt-level 1） |
| 网络 | 本地回环 `127.0.0.1:0` / `[::1]:0`，真实 UDP 套接字，无 mock 服务 |
| 外部接口 | `Endpoint`、`EndpointConfig`、`Connection`、`CloseInfo`、`Stream`、`RecvStream`、`SendStream`、`ConnectionStats`、`EndpointStats`、`Frame`、`Packet`、`PacketHeader`、`ProtocolError`、`OutboundFilter`、`stream::StreamRecvBuffer` |
| macOS | 全量复跑 **217 通过，0 失败，1 忽略**：82 单元 + 131 集成（其中 `blackbox_*` 108）+ 4 doctest。首次全量 100ms 公网 MTU 4 MiB 重传率 `11.10%` 超过 `10%`；单独对照主干和组合版均为 7/7 |
| Linux | 全量 **217 通过，0 失败，1 忽略**，含 RTT 7/7、弹性预算 10/10。此前轮次的失败和复测条件见[基准报告 §3.2](benchmarks.md#32-linux-连接生命周期改动对照)和[§6](benchmarks.md#6-测试套件与代码覆盖率) |
| 覆盖率 | macOS 行覆盖率 **98.21%**，通过 80% 门槛；LLVM 报告 82 条函数数据不匹配告警，去重为 7 个符号 |

**混合版本互通（同步流读写分离前的一次性验证）**：在隔离 Linux 网络中，以 `v0.3.2026122406` 标签源码为旧端。双方 `idle_timeout = 400ms`，仅新版设置 `keep_alive_interval = 80ms`。新版作客户端/服务端分别空闲 `812ms` / `887ms`，初始通告后观察到 9 / 10 个 25B `MaxData`，连接上限始终为 65536 字节。随后双向传输均成功；旧端发起关闭时新版收到 `0x1234` 与原始字节 `00 ff 80`，新版发起关闭时旧端能观察到关闭。

**无锁遥测单项对照**（`77e63c6` → `68c0308`，不含流读写分离与连接生命周期改动）：macOS 197 通过、0 失败、1 忽略，含 72 个单元测试、122 个集成测试（`blackbox_*` 100、smoke 2、e2e 3、专项回归 17）和 3 个 doctest；行覆盖率 98.12%，LLVM 提示 `49 functions have mismatched data`。Linux 定向回归 8/8、RTT 首轮 7/7。首次全量运行在弹性预算套件失败 2 项并中止；增加 `--no-fail-fast` 后完整复测为 197 通过、0 失败、1 忽略。

**Linux 失败复核**：主线（A）和遥测版（B）均沿用各用例原有的配置和断言。以下为额外交叉复测的失败次数，不计入上面的全量结果。

| 用例 | `77e63c6` | `68c0308` | 失败表现 |
| :--- | ---: | ---: | :--- |
| 50ms 单连接（`blackbox_rtt_test`） | 6/32 | 7/32 | 数据完整，`cwnd_bytes` 未超过 2 MiB，详见[基准报告第 2.7 节](benchmarks.md#27-无锁遥测前后对照orbstack-debian-13-arm644-逻辑核) |
| 40ms 多流（`blackbox_elastic_budget_test`） | 2/4 | 4/4 | 两条流长度、摘要校验通过，但 `cwnd_bytes = 2097152`，未严格超过 2 MiB |
| 30ms 突发连接（同上） | 4/4 | 4/4 | 等待新增连接任务时触发 `burst conn timeout`（20s） |

后两项同时筛选、按 `ABBA BAAB` 顺序运行；另串行各跑一次，两版突发连接均超时，多流仅遥测版未达标。两个失败点在主线也能复现；小样本不足以判断遥测对触发概率的影响。未修改门槛或忽略失败。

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
| [`tests/blackbox_rtt_test.rs`](../tests/blackbox_rtt_test.rs) | 7 | 是 | 10/50/100/200/300ms 回显、128 KiB 单向传输、256 KiB 流控窗口更新、PMTU 预热合并、200ms 尾包恢复、4 MiB 公网 MTU、50ms 单连接 16 MiB 弹性窗口 |
| [`tests/blackbox_elastic_budget_test.rs`](../tests/blackbox_elastic_budget_test.rs) | 10 | 是 | 单连接封顶、多连接重平衡、收发窗口快扩慢缩、显式上限、慢读与高 RTT |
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
# 默认套件：82 单元 + 2 smoke + 108 blackbox + 3 e2e + 18 repro + 4 doctest = 217；另有 1 项限时压测默认忽略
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
| RTT / 动态弹性预算 | macOS 复跑和 Linux 全量均为 7/7、10/10 | 重传、窗口和超时波动见第 1 节 | 本轮通过，存在波动 |
| 空闲超时语义 | 4/4（持续流量刷新、畸形报文不刷新、连接隔离、迁移后超时） | — | PASS |
| 保活与关闭通知 | 保活 3/3；本端、对端各两个等待者和事后查询；空闲、端点关闭、跨路由致命接收错误的原因 | 未验证真实 NAT 映射时限 | PASS |
| 并发及稳定性 | 6/6（另有双栈并发与多源同 CID 竞争 14/14） | 长时间稳定性（>100s） | PASS |
| 双栈监听与跨族路由 | 14/14 | 同族多监听地址（设计不支持） | PASS |
| 流控与资源上限 | 12/12 | 真实慢消费者跨主机场景 | PASS |
| 流读写分离 | 5/5（并发双向传输、独立半关闭、迟到数据与配额回收） | — | PASS |
| 近期可靠性暴力场景 | 6/6 | 真实公网路径丢包/乱序 | PASS |
| 动态预算暴力场景 | 5/5 | 真实跨主机并发连接 | PASS |
| 缺陷回归（已修复） | 16/16（Issue #1 6 + #2 4 + #11 1 + #23 2 + #25 3） | — | PASS |
| 性能及限时压力 | 1/1（7 阶段，100.12s，历史实测） | 多连接、跨主机 | PASS |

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
| 限时压力 | 7 阶段 64B 回显阶梯压测（并发 1 → 4 → 16 → 64 → 128 → 1，历史实测） | 多连接、跨主机、长时间稳定 | PASS |
| 高 RTT 延迟与吞吐 | 10/50/100/200/300ms RTT（单向延迟 RTT/2）下的回显、128 KiB 单向传输和 256 KiB 流控窗口更新；PMTU 合并、TLP 与配置 RTO、4 MiB 公网 MTU 和 16 MiB 弹性窗口 | 真实公网路径与真实网络丢包/乱序未测 | macOS 首次 6/7、复跑 7/7；Linux 7/7 |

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
- 历史实测耗时：**单轮 100.12s**（阶段合计 100.01s）；累计执行 1 轮 100.12s（预算 ≤10 分钟）。以下数据沿用 `v0.3.2026122406` 报告，当前组合版未重跑限时阶梯压测。

### 5.2 实测结果

环境：Apple M1 Pro 8 逻辑核，macOS 27.2.1，dev profile，`cargo test --test performance_stress_test -- --ignored --nocapture --test-threads=1`。

| 阶段 | 并发 | 耗时 | ops | ops/s | 双向 MiB/s | p50 µs | p95 µs | p99 µs | max µs | 成功率 | RSS (KiB) | 进程 CPU 时间（占墙钟） |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 预热 | 1 | 10.00s | 220,828 | 22,083 | 2.70 | 36 | 83 | 161 | 3,440 | 100% | 8,880 → 10,672 | 8.10s（81%） |
| 基准 | 1 | 20.00s | 410,147 | 20,507 | 2.50 | 40 | 94 | 178 | 4,620 | 100% | 10,704 → 9,760 | 15.75s（79%） |
| 阶梯-4 | 4 | 15.00s | 633,526 | 42,235 | 5.16 | 81 | 181 | 281 | 2,492 | 100% | 9,776 → 14,912 | 25.36s（169%） |
| 阶梯-16 | 16 | 15.00s | 776,161 | 51,731 | 6.31 | 249 | 591 | 1,090 | 43,723 | 100% | 14,928 → 32,528 | 29.13s（194%） |
| 阶梯-64 | 64 | 15.00s | 1,055,574 | 70,368 | 8.59 | 852 | 1,406 | 1,937 | 24,752 | 100% | 32,544 → 102,064 | 38.11s（254%） |
| 阶梯-128 | 128 | 15.00s | 1,096,512 | 73,094 | 8.92 | 1,698 | 2,491 | 3,122 | 50,370 | 100% | 101,904 → 149,280 | 39.85s（266%） |
| 恢复 | 1 | 10.00s | 231,975 | 23,197 | 2.83 | 37 | 74 | 146 | 38,482 | 100% | 149,296 → 108,832 | 8.37s（84%） |

合计：**4,424,723 次回显，0 错误，成功率 100%**，阶段合计 100.01s，总墙钟 100.12s。

### 5.3 趋势与观察

- **扩展性**：并发 1 → 4 → 16 → 64 时吞吐持续上升（20,507 → 42,235 → 51,731 → 70,368 ops/s）；64 → 128 仅 +3.9%（73,094 ops/s），p99 从 1,937µs 升至 3,122µs（+61%），说明在该负载模型下约 64 并发接近饱和拐点。
- **延迟**：并发 1 时 p50 40µs / p99 178µs；并发 128 时 p50 1,698µs / p99 3,122µs。最大值 50,370µs 出现在 128 并发阶段。
- **恢复**：恢复阶段（并发 1）23,197 ops/s，较基准 20,507 ops/s +13.1%，p99 146µs（基准 178µs），负载解除后性能恢复至基准或更好。
- **资源**：进程 CPU 时间从基准 79% 墙钟升至 128 并发 266% 墙钟；RSS 峰值 149,280 KiB（约 145.8 MiB），恢复后 108,832 KiB（约 106.3 MiB），未回落到基准起点的 10,704 KiB。该现象为单轮观测，未观察到持续增长，尚不能判定为泄漏（可能是分配器高水位保留）。
- **与历史基线对比**：`docs/benchmarks.md` 的 50 MiB 单向大块吞吐（1,331.20 MiB/s）与本测试的 64B 请求-响应回显负载模型不同，**不可直接比较**；本压测仅用于观察并发扩展与恢复趋势，不设合格阈值。
- **结论**：7 阶段 0 错误、数据逐次校验一致、恢复良好；未发现新的性能缺陷。

## 6. 审查限制与待验证

- 第 5 节的压测为 macOS 本地回环 dev profile（opt-level 1）单轮历史观测，不能代表当前组合版、release 构建或生产网络性能。其他覆盖限制见第 3.3 节。
- 带 RTT 黑盒测试通过本地 UDP 延迟代理注入 10–300ms RTT（单向延迟 `RTT / 2`），不等同于真实公网链路。默认 `rto = 70ms` 下高 RTT 档的初始重传属预期（见 [issue #8](https://github.com/cherish-ltt/spate/issues/8)），不适用于此前 Linux 全量测试中 10ms 档的重传失败。
- 保活默认关闭时，10ms 公网 MTU 16 MiB 初测吞吐下降 19.29%。独占空载复核中，四轮耗时均值变化 −2.76%、中位数变化 +1.29%；观察到虚拟机在持续负载下的时序漂移，未发现稳定的代码性能回退。此结论不替代黑盒测试的逐项结果，详见[基准报告 §2.5](benchmarks.md#25-连接保活与关闭通知对照)。
- 已报告的缺陷 #1、#2、#11、#23 与 #25 均已修复，对应回归测试已移除 `#[ignore]` 并纳入默认测试套件。
