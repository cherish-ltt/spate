# 性能基准与验证报告

## 1. 测试与基准复现命令

```bash
# 运行全部单元测试与端到端测试（含 30% 丢包 + 双并发流 + 连接迁移 SHA-256 校验）
cargo test

# 运行代码覆盖率检查（要求 >= 80%）
cargo llvm-cov --fail-under-lines 80

# 运行 Criterion 吞吐基准测试（0%、0.1%、1%、5%、10%、30%、50%、70% 丢包 + 10–300ms RTT 延迟/短流吞吐/公网 MTU 4 MiB & 16 MiB 大载荷吞吐组）
cargo bench --bench spate_bench

# 单独运行 16 MiB 公网 1500B MTU 大载荷 RTT 吞吐基准（10 / 50 / 100 / 200 / 300ms）
cargo bench --bench spate_bench -- "spate_rtt_large_throughput" --sample-size 10

# 运行新增黑盒测试（冒烟 / 功能 / 边界 / 并发 / 流控 / 带 RTT / 双栈 / 暴力 / 动态预算暴力 / 动态弹性扩缩容 / 生命周期 / 空闲超时）
cargo test --test smoke_test --test blackbox_functional_test --test blackbox_boundary_test --test blackbox_concurrency_test --test blackbox_flow_control_test --test blackbox_rtt_test --test blackbox_dualstack_test --test blackbox_brutal_test --test blackbox_budget_brutal_test --test blackbox_elastic_budget_test --test blackbox_lifecycle_test --test blackbox_idle_timeout_test

# 单独运行全局动态弹性预算与扩缩容黑盒测试（10 个测试：单连 60% 封顶 / 多连均分 / 50ms & 200ms RTT 扩窗 / 收发折半衰减 / 慢读护栏 / 显式 Some 覆盖 / 多流共享 / 突发新连平滑收缩 / 竞争后防陈旧目标瞬跳）
cargo test --test blackbox_elastic_budget_test -- --nocapture

# 单独运行带 RTT 黑盒测试（10 / 50 / 100 / 200 / 300ms，查看实测耗时）
cargo test --test blackbox_rtt_test -- --nocapture

# 单独运行暴力黑盒测试（PMTU 黑洞回退 / 极小在途上限 / RTO / 连续 TLP / 延迟 ACK / 接收窗口丢弃与恢复）
cargo test --test blackbox_brutal_test -- --nocapture --test-threads=1

# 单独运行动态预算暴力黑盒测试（多连接/多流份额重平衡 / 阻塞写入关闭唤醒 / 未知 CID 纯 ACK 过滤 / 连接释放回收共享份额）
cargo test --test blackbox_budget_brutal_test -- --nocapture --test-threads=1

# 单独运行流控黑盒测试（不读内存有界 / 丢弃流 / 多流独立阻塞 / 连接总窗口 / 发送预算 / 单流与多流动态升降级 / 共享发送池与接收池 / 发送降级不丢数据 / accept 队列）
cargo test --test blackbox_flow_control_test -- --nocapture

# 运行每连接内存探针（release，独立子进程测量 RSS，含空闲基线、默认配置发送/接收单流与 4 流场景；可用 PROBE_CONNS / PROBE_FILTER 调整连接数与场景过滤）
cargo run --release --example inflight_mem_probe

# Issue #1 并发流配额回归测试（已默认启用，6 个测试）
cargo test --test repro_stream_quota_leak

# Issue #2 关闭原因边界与送达回归测试（已默认启用，4 个测试）
cargo test --test repro_close_reason

# Issue #11 跨族非法报文劫持 ingress socket 回归测试（已默认启用，1 个测试）
cargo test --test repro_ingress_socket_hijack -- --nocapture --test-threads=1

# Issue #23 接收任务退出终止传播与重传不刷新空闲计时回归测试（已默认启用，2 个测试）
cargo test --test repro_recv_error_termination -- --nocapture

# Issue #25 回归测试（已默认启用，3 个测试）：drop Connection 唤醒发送预算阻塞写入
cargo test --test repro_connection_drop_wakes_blocked_writer -- --nocapture --test-threads=1

# 限时阶梯压力测试（约 100 秒，120 秒硬超时）
cargo test --test performance_stress_test -- --ignored --nocapture --test-threads=1
```

## 2. 实测数据（`max_chunk_size = 1337` + RFC 8899 DPLPMTUD，`64/128` 窗口）

> 注：本节为历史版本实测，当时默认配置为 `max_cwnd = 128`、`global_buffer_bytes = 1 GiB`、每连接发送/接收上限 `4 MiB`；当前默认配置（均衡甜点档）的实测数据见第 8 节。

> 验收口径：性能优化与验收以带 RTT 的链路场景（10–700ms）为主要依据，0 RTT 本地回环吞吐仅作参考记录，不作为主要验收红线（详见 `AGENTS.md` 11.9 与第 6 节 RTT 实测）。

测试环境：Apple M1 Pro、macOS localhost (`127.0.0.1` loopback)、Tokio 多线程运行时、`benches/spate_bench.rs`（默认 `max_chunk_size = 1337` 安全起步 + 2 阶段 DPLPMTUD `4096 → 9181`、`initial_cwnd = 64`、`max_cwnd = 128`；`0%` 场景单次传输 `50 MiB`，丢包模拟场景通过无锁 `AtomicU64` xorshift64* 过滤单次传输 `10 MiB`）。

以下为 `v0.1.2026121809`（`e005202`）相对上一发布版本 `v0.1.2026121723`（`990200e`）的同机实测对比数据：

| 基准项 | 传输量 | 基线耗时 (`v0.1.2026121723`) | 基线吞吐 (`v0.1.2026121723`) | 优化后耗时 (`v0.1.2026121809`) | 优化后吞吐 (`v0.1.2026121809`) | 折合速率 (`Mbps`) | 对比提升 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `spate_throughput/single_stream_50mb_loopback` | 50 MiB | 69.31 ms | 721.44 MiB/s | 37.56 ms | **1,331.20 MiB/s (`1.30 GiB/s`)** | ~11,167 Mbps | **1.85x** |
| `spate_loss_throughput/0.1pct` | 10 MiB | 8.81 ms | 1,134.9 MiB/s (`1.11 GiB/s`) | 8.42 ms | **1,187.12 MiB/s (`1.16 GiB/s`)** | ~9,958 Mbps | 1.05x |
| `spate_loss_throughput/1pct` | 10 MiB | 9.21 ms | 1,086.3 MiB/s (`1.06 GiB/s`) | 8.37 ms | **1,195.01 MiB/s (`1.17 GiB/s`)** | ~10,024 Mbps | 1.10x |
| `spate_loss_throughput/5pct` | 10 MiB | 9.59 ms | 1,042.6 MiB/s (`1.02 GiB/s`) | 8.78 ms | **1,138.38 MiB/s (`1.11 GiB/s`)** | ~9,549 Mbps | 1.09x |
| `spate_loss_throughput/10pct` | 10 MiB | 13.21 ms | 756.86 MiB/s | 9.32 ms | **1,073.36 MiB/s (`1.05 GiB/s`)** | ~9,004 Mbps | **1.42x** |
| `spate_loss_throughput/30pct` | 10 MiB | 15.69 ms | 637.31 MiB/s | 10.33 ms | **968.40 MiB/s** | ~8,124 Mbps | **1.52x** |
| `spate_loss_throughput/50pct` | 5 MiB | 7.42 ms | 673.74 MiB/s | 6.54 ms | **765.01 MiB/s** | ~6,417 Mbps | 1.14x |
| `spate_loss_throughput/70pct` | 1 MiB | 7.70 ms | 129.94 MiB/s | 3.88 ms | **257.46 MiB/s** | ~2,160 Mbps | **1.98x** |

> 注：macOS 本地回环默认 `net.inet.udp.recvspace = 786,896B`；引入 `512 KiB` 字节感知在途上限后，彻底消除了 0% 场景下 50 MiB 突发抖动（`47.96 .. 121.78 ms` 收敛至 `37.40 .. 37.73 ms`），`70%` 丢包较 `v0.1.2026121723` 再提升 **1.98x**（较初版 `opt/v2` 前 `main` 基线 `51.85 ms` 累计提升 **13.35x**）。

## 3. 性能演进历程

1. **初始基线**（4 KiB 分片 + 静态 300ms RTO）：无丢包 369.90 MiB/s；5% 丢包 121.79 MiB/s；10% 丢包 64.91 MiB/s。
2. **第 1 轮调优**（8 KiB 载荷 + UDP `try_send_to` / `try_recv_buf_from` 批量收发）：无丢包跃升至 701.78 MiB/s（+88.9%）。
3. **第 2 轮调优**（乱序/空洞即时 ACK + RFC 9002 EWMA 自适应 RTO）：5% 丢包由 144.25 跃升至 571.75 MiB/s（+296%），10% 丢包由 77.35 跃升至 456.19 MiB/s（+490%）。
4. **第 3 轮调优**（发包零克隆 Move + 256 KiB `write_slab` + `try_reserve()` 通道快路径）：10% 丢包进一步提升至 517.55 MiB/s。
5. **生产通用默认收敛**（面向公网/云服务器普遍 1400–1500 MTU，默认收敛至 `max_chunk_size = 1337` 与 `64/128` 窗口，并限制 ACK 帧不超 MTU）：在 0%–10% 丢包下均稳定维持 **120.06 – 132.15 MiB/s（~1.01 – 1.11 Gbps）**，兼顾零 IP 分片安全与千兆级抗丢包吞吐。
6. **第 4 轮调优（内核路径与零拷贝）**：客户端单对端 Connected UDP（`send`/`recv_buf`）+ 64 包突发排空 + `BTreeMap<u64, Bytes>` 零拷贝乱序缓冲，无丢包由 `132.08` 提升至 `240.47 MiB/s`（+82%）。
7. **第 5 轮调优（高丢包快恢复）**：惰性动态 PTO 定时器替代 5ms 轮询、RFC 9002 时间阈值丢包检测、OOO 即时 ACK + 冗余 ACK 历史、非拥塞随机丢包 `cwnd` 保持，`30%` 升至 `211.22 MiB/s`、`50%` 升至 `158.00 MiB/s`、`70%` 升至 `19.74 MiB/s`。
8. **第 6 轮调优（RFC 8899 DPLPMTUD + 尾包恢复 + OOO 背压与代码精简）**：修复 OOO 配额满载误 ACK 截断，并整合 DPLPMTUD，使全场景达到 `v0.1.2026121723` 前基线水平。
9. **第 7 轮深度优化（`v0.1.2026121723` 四阶段流水线零分配与架构坍缩）**：`64 KiB` 流写分块 + `u128` 滑动位图 + `loss_ewma` 尾包冗余，70% 丢包跃升至 `129.94 MiB/s`。
10. **第 8 轮深度优化（`v0.1.2026121809` 字节感知节流、热路径零分配与高丢包冗余升级）**：
    - **字节感知节流与直连迁移收包**：`512 KiB` 在途字节上限 + 32 包发送突发 + `pkt_rx` pre-drain 消除回环接收队列尾丢包抖动；移除 `migrated_reader` 子任务改由 `ConnectionActor` 直接读取迁移套接字；扩大 `DEMUX_SLAB_CAP = 1 MiB` 与 `STREAM_WRITE_BLOCK = 256 KiB`（`WRITE_CHANNEL_CAPACITY = 8`）。
    - **零分配热路径与状态机隔离**：单帧 `Frame::Stream` 单遍直通快路径、`ack_scratch` 无堆分配直接 ACK 编码、收发原子指标按批更新，并将 `handle_ack_bytes` 保持为独立子 `async fn` 避免 `1 KiB` 栈数组膨胀主路径 Future 状态机。
    - **高丢包快速恢复与架构精简**：`2` ACK DPLPMTUD 预热、非拥塞快重传冗余（`1–2` 份）、PTO 冗余上限放宽至 `16` 个过期包、尾包判定放宽至 `inflight_len <= 12`（最多 3 份副本）、紧凑 `pto_timeout`（`300 us` 下限 / `2 ms` 初始封顶 / 高损不倍增）；同时消除 `DemuxContext`、`SpawnConfig`、`STAT_*` 常量与中间 `Vec` 分配，全场景吞吐创下 **1.30 GiB/s（0%）** 与 **257.46 MiB/s（70%）** 新高。

## 4. 质量与覆盖率

- 单元测试：70/70 通过（含弹性预算池比例封顶与 RTT 自适应宽限期、`AutoTuneWindow` 快扩慢缩、自适应 `cwnd` 真实在途利用率护栏及孤儿流延迟 ACK 预算释放单测）
- 端到端测试 (`tests/e2e_test.rs`)：3/3 通过（含接收窗口溢出重传恢复回归测试 `e2e_recv_window_overflow_retransmits_instead_of_truncating`、30% 丢包 + 双并发流 + 连接迁移 SHA-256 校验及极端丢包完整性校验）
- 新增黑盒测试：`tests/smoke_test.rs` 2/2、`tests/blackbox_functional_test.rs` 10/10、`tests/blackbox_boundary_test.rs` 12/12、`tests/blackbox_concurrency_test.rs` 6/6、`tests/blackbox_flow_control_test.rs` 12/12、`tests/blackbox_rtt_test.rs` 7/7（含 50/100ms 公网 MTU 4 MiB 与 50ms 单客户端弹性突破 16 MiB 回归）、`tests/blackbox_dualstack_test.rs` 14/14、`tests/blackbox_brutal_test.rs` 6/6、`tests/blackbox_budget_brutal_test.rs` 5/5、`tests/blackbox_lifecycle_test.rs` 13/13、`tests/blackbox_idle_timeout_test.rs` 4/4，共 **91/91 通过**
- 既有高 RTT 回归测试：`tests/repro_wan_high_rtt.rs` **1/1 通过**（150ms RTT）
- Issue #1 回归测试（已移除 `#[ignore]` 默认运行）：`tests/repro_stream_quota_leak.rs` **6/6 通过**
- Issue #2 回归测试（已移除 `#[ignore]` 默认运行）：`tests/repro_close_reason.rs` **4/4 通过**
- Issue #11 回归测试（已移除 `#[ignore]` 默认运行）：`tests/repro_ingress_socket_hijack.rs` **1/1 通过**
- Issue #23 回归测试（已移除 `#[ignore]` 默认运行）：`tests/repro_recv_error_termination.rs` **2/2 通过**
- Issue #25 回归测试（已移除 `#[ignore]` 默认运行）：`tests/repro_connection_drop_wakes_blocked_writer.rs` **3/3 通过**
- 限时阶梯压力测试（`#[ignore]`）：`tests/performance_stress_test.rs` 1/1 通过（100.12s，0 错误，历史实测；本次未重跑）
- 文档测试 (`doctest`)：3/3 通过
- 代码行覆盖率：实测 **98.18%**（`6372` 行中未覆盖 `116` 行，区域覆盖率 `97.94%`，函数覆盖率 `98.91%`，`cargo llvm-cov --workspace --all-features --summary-only --fail-under-lines 80 -- --test-threads=1` 通过）

默认 `cargo test --workspace --all-features`：**185 passed, 1 ignored**（70 单元 + 2 smoke + 10 functional + 12 boundary + 6 concurrency + 12 flow-control + 7 RTT + 14 dualstack + 6 brutal + 5 budget_brutal + 13 lifecycle + 4 idle_timeout + 3 e2e + 1 既有 150ms RTT 回归 + 6 Issue #1 回归 + 4 Issue #2 回归 + 1 Issue #11 回归 + 2 Issue #23 回归 + 3 Issue #25 回归 + 3 doctest；仅 `performance_stress_test` 1 个 `#[ignore]`）。

## 5. 黑盒测试与限时阶梯压测（`v0.1.2026122109`，基线 commit `24865e5`）

完整覆盖矩阵、缺陷复现与限制见 [docs/blackbox-testing.md](blackbox-testing.md)。测试环境：Apple M1 Pro（8 逻辑核，16 GiB）、macOS 27.2.1（26B131，arm64）、`rustc 1.100.1`、dev profile、本地回环。

### 5.1 新增黑盒场景枚举

| 文件 | 数量 | 默认运行 | 覆盖场景 |
| :--- | ---: | :--- | :--- |
| `tests/smoke_test.rs` | 2 | 是 | 基础流往返 + 优雅关闭；非法配置 + 畸形 UDP 后连接仍可用 |
| `tests/blackbox_functional_test.rs` | 10 | 是 | 双向半关闭、服务端发起流、无 HOL 阻塞、stats + migrate、close 通知并阻断后续操作、idle_timeout 开启/关闭、Connection clone 共享状态、chunk_size 1/64/1337/9181 + cwnd=1、自定义 `max_inflight_bytes` 小/大窗口传输 |
| `tests/blackbox_boundary_test.rs` | 12 | 是 | 配置校验矩阵（含 `global_buffer_bytes` 零值、`send_budget_ratio` 0/100、`max_conn_recv_bytes`/`max_send_buffer_bytes` 小于 64 KiB、总预算不足覆盖 `max_connections × 64 KiB`、`max_accept_backlog` 零值）+ AddrInUse、协议极端字段往返、截断/超长帧拒绝、2000 + 500 次确定性 fuzz、非法 UDP 不扰动活连接、stream_id 0/u64::MAX/重复 id、读写 EOF 边界、1 MiB 大包、Endpoint close 幂等、StreamRecvBuffer 重叠插入模型 fuzz（2000 轮）+ EOF 边界 |
| `tests/blackbox_concurrency_test.rs` | 6 | 是 | 4 客户端 × 4 流 × 16 KiB 完整性、同 stream id 8 任务竞争仅 1 成功、4 个并发 flush、8 轮 connect/close、5% 丢包 3 流完整性、max_connections=1 拒绝新 CID 及关闭后路由回收 |
| `tests/blackbox_flow_control_test.rs` | 12 | 是 | 服务端不读时接收内存有界且恢复读取完整；丢弃流释放额度并对端停发；多流额度独立阻塞与恢复；连接级总窗口约束全部流并恢复；发送缓冲预算 128 KiB 阻塞与 ACK 释放；默认单流发送预算 4 MiB 阻塞与 ACK 释放；默认每连接发送预算 4 MiB 约束多流；单流 1 MiB → 第二流加入回落每流 512 KiB 动态升降级；两连接共享 512 KiB 发送池（各 256 KiB）→ 释放后空闲连接回落、活跃连接扩容至 512 KiB；发送份额下调保留已接受数据；两连接共享 512 KiB 接收池（各 256 KiB）→ 释放后扩容至 512 KiB；accept 队列满拒绝新连接并恢复 |
| `tests/blackbox_rtt_test.rs` | 5 | 是 | 10/50/100/200/270/300/400/500/540/600/700ms RTT 延迟代理下的 3×1KB 回显与 128 KiB 单向传输延迟/完整性/重传检查；PMTU 预热后合并发送不超 `chunk_size + 35` 且探测仍可升级；200ms RTT 尾部丢包 Tail Loss Probe 早于完整 PTO 恢复；10–700ms RTT 下 256 KiB 流控窗口更新传输完整性与延迟上限检查 |
| `tests/blackbox_dualstack_test.rs` | 14 | 是 | IPv4+IPv6 双栈同端口/通配/显式端口/反向入参绑定与 `local_addrs` 顺序；跨 socket 共享 `max_connections` 及关闭后跨族释放槽位；仅 IPv6 监听拒收 IPv4 且释放 IPv4 端口；非法监听地址 `InvalidInput` 与显式端口冲突回滚；IPv4-mapped `connect` 规范化与缺失地址族 `AddrNotAvailable`；跨地址族来回 ping-pong 迁移更新 `peer_addr` 与 ingress socket；同 CID 双 socket 并发及 16 个原始 UDP socket 并发首包只建一个连接只 accept 一次；8 任务并发 `close` 幂等、循环重绑与 `Drop` 释放监听 socket |
| `tests/blackbox_brutal_test.rs` | 6 | 是 | PMTU 探测包全丢时回退到基础分片并保持普通帧不超过 `chunk_size`；`max_inflight_bytes=1/256` 极小窗口完整传输；`rto=250ms` 下初始 PTO 不被提前触发；100ms RTT 连续 3 轮尾包丢失 Tail Loss Probe 恢复；延迟 ACK 针对已被淘汰的原始 PN 仍能回收重传组并采样 RTT；接收窗口内乱序可重组、超窗帧丢弃不回 ACK、读后发送 `MaxStreamData` 更新并恢复尾部/FIN |
| `tests/blackbox_budget_brutal_test.rs` | 5 | 是 | Issue #19 动态预算暴力：4 连接共享发送池逐连接释放份额重平衡；单连接 4 流共享发送池逐流释放份额重平衡；64 KiB 发送预算阻塞写入后关闭连接唤醒返回 `BrokenPipe`；未知 CID 纯 ACK 不创建路由/连接槽且 `Ack+Stream`/纯 Stream 正常建连；两连接共享发送池中 abort/drop 连接释放份额后另一连接扩容并完成数据传输 |
| `tests/blackbox_lifecycle_test.rs` | 13 | 是 | endpoint close/drop 终止活跃连接并释放端口、致命接收错误终止全部路由（`idle_timeout=None`）、connection drop 后流 EOF/写错误与同 CID 复用、stream finish/零长度读写契约、空闲 flush 与关闭唤醒、`migrate_socket` 直调、迁移失败保持连接可用与关闭后迁移报错、endpoint close 唤醒预算阻塞写、Connection drop 与 Endpoint drop 唤醒预算阻塞写、stats 初值与关闭状态、全部协议帧变体往返 |
| `tests/blackbox_idle_timeout_test.rs` | 4 | 是 | 持续往返流量刷新空闲计时（200ms RTT 延迟代理）、畸形报文不刷新空闲计时、连接间空闲超时隔离、迁移后空闲超时关闭 |
| `tests/repro_stream_quota_leak.rs` | 6 | 是 | Issue #1 回归：双向完成释放配额（双侧 FIN 顺序）、活跃流共存及超限不静默 ACK 重传恢复 |
| `tests/repro_close_reason.rs` | 4 | 是 | Issue #2 回归：reason 边界 0 / 9195（送达）与 9196 / 65535 / 65536 / 70000（返回 `InvalidInput` 且保持连接可用） |
| `tests/repro_ingress_socket_hijack.rs` | 1 | 是 | Issue #11 回归：双栈连接收到另一地址族监听 socket 的非法报文后，不切换 `peer_addr`/ingress socket，后续合法回包正常送达 |
| `tests/repro_recv_error_termination.rs` | 2 | 是 | Issue #23 回归：服务端 endpoint drop 后周期写入的 connected client 在 `idle_timeout` 内关闭且读端得到终止信号；静默对端下重传不刷新 `last_activity`，`idle_timeout` 仍触发关闭 |
| `tests/repro_connection_drop_wakes_blocked_writer.rs` | 3 | 是 | Issue #25 回归：drop 全部 `Connection` 唤醒发送预算阻塞写入、部分 clone drop 不提前终止、多流共享预算同时唤醒 |
| `tests/performance_stress_test.rs` | 1 | `#[ignore]` | 7 阶段 64B 回显阶梯压测：预热 10s → 基准 20s → 阶梯 4×15s（并发 4/16/64/128）→ 恢复 10s |

### 5.2 已确认缺陷与回归说明

| Issue | 优先级 | 摘要 | 复现测试 | 修复后验证 |
| :--- | :--- | :--- | :--- | :--- |
| [#1](https://github.com/cherish-ltt/spate/issues/1) | P1 | 双向完成的流不释放 `max_concurrent_streams` 配额，后续新流被静默丢弃 | `tests/repro_stream_quota_leak.rs`（6 个） | **已修复**：`cargo test --test repro_stream_quota_leak` 6/6 通过 |
| [#2](https://github.com/cherish-ltt/spate/issues/2) | P3 | `Connection::close` 对超长 reason 返回 `Ok` 但 `ConnectionClose` 未送达对端 | `tests/repro_close_reason.rs`（4 个） | **已修复**：`cargo test --test repro_close_reason` 4/4 通过 |
| [#7](https://github.com/cherish-ltt/spate/issues/7) | P2 | 单个 `Endpoint` 仅支持单个监听地址，双栈需拆分为多个端点 | `tests/blackbox_dualstack_test.rs`（14 个）+ 单元测试（监听地址校验、端口 0 协调/重试/回滚、`local_addrs` 与 IPv4-mapped 规范化） | **已实现**：单 `Endpoint` 支持 IPv4+IPv6 双栈统一监听，`IPV6_V6ONLY=1`，共享连接表/限额/accept，按 ingress socket 回包并支持跨族迁移；已随 `v0.2.2026122207` 发布 |
| [#8](https://github.com/cherish-ltt/spate/issues/8) | P1 | PMTU 探测目标被当作普通合并上限导致超 MTU 大包；默认初始 RTO 过保守；尾部丢包恢复慢；在途上限硬编码 | `tests/blackbox_rtt_test.rs`（PMTU 合并、Tail Loss Probe、11 档 RTT）+ `tests/blackbox_brutal_test.rs`（PMTU 黑洞回退、配置 RTO、连续 TLP、延迟 ACK 旧 PN、极小在途上限）+ `tests/blackbox_functional_test.rs`（`max_inflight_bytes`） | **已修复（Spate 侧）**：PMTU 探测与普通发送严格分离并指数退避；默认 `rto = 70ms`、PTO 计入 `ack_delay`、新增约 `2×RTT` 的 Tail Loss Probe；`max_inflight_bytes` 默认 `2 MiB` 可配置；`lynn_tcp#116` 下游逐帧 flush 不在本仓库修改 |
| [#11](https://github.com/cherish-ltt/spate/issues/11) | P2 | 双栈连接收到来自另一地址族监听 socket 的非法报文时，在校验前切换 ingress socket，导致后续合法回包超时 | `tests/repro_ingress_socket_hijack.rs`（1 个） | **已修复**：仅在报文通过快速路径结构检查或 `Packet::validate_bytes` 校验后切换 ingress socket，`cargo test --test repro_ingress_socket_hijack` 1/1 通过 |
| [#23](https://github.com/cherish-ltt/spate/issues/23) | P1 | 接收任务因 `ECONNREFUSED` 等错误退出后 demux 不终止既有连接；重传发送刷新 `last_activity`，对端关闭后周期写入连接永不触发 `idle_timeout` | `tests/repro_recv_error_termination.rs`（2 个） | **已修复**：接收任务发送致命错误信号使 demux 退出并释放全部路由，连接 actor 终止并通知读端；重传、ACK 与流控探测不再刷新 `last_activity`，`cargo test --test repro_recv_error_termination` 2/2 通过 |
| [#25](https://github.com/cherish-ltt/spate/issues/25) | P2 | drop 全部 `Connection` 句柄后，因发送预算耗尽阻塞的 `Stream` 写入永不唤醒 | `tests/repro_connection_drop_wakes_blocked_writer.rs`（3 个） | **已修复**：`ConnectionActor::drop` 调用 `terminate_actor()` 关闭连接与流发送预算并唤醒等待者，`cargo test --test repro_connection_drop_wakes_blocked_writer` 3/3 通过 |

### 5.3 限时阶梯压测实测（dev profile，单轮 100.12s，0 错误；历史实测，本次未重跑）

| 阶段 | 并发 | ops/s | 双向 MiB/s | p50 µs | p95 µs | p99 µs | 成功率 | RSS (KiB) | CPU 占墙钟 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 预热 10s | 1 | 22,083 | 2.70 | 36 | 83 | 161 | 100% | 8,880 → 10,672 | 81% |
| 基准 20s | 1 | 20,507 | 2.50 | 40 | 94 | 178 | 100% | 10,704 → 9,760 | 79% |
| 阶梯 15s | 4 | 42,235 | 5.16 | 81 | 181 | 281 | 100% | 9,776 → 14,912 | 169% |
| 阶梯 15s | 16 | 51,731 | 6.31 | 249 | 591 | 1,090 | 100% | 14,928 → 32,528 | 194% |
| 阶梯 15s | 64 | 70,368 | 8.59 | 852 | 1,406 | 1,937 | 100% | 32,544 → 102,064 | 254% |
| 阶梯 15s | 128 | 73,094 | 8.92 | 1,698 | 2,491 | 3,122 | 100% | 101,904 → 149,280 | 266% |
| 恢复 10s | 1 | 23,197 | 2.83 | 37 | 74 | 146 | 100% | 149,296 → 108,832 | 84% |

合计 4,424,723 次回显，0 错误。64 → 128 并发吞吐仅 +3.9% 而 p99 +61%，约 64 并发为饱和拐点；恢复阶段吞吐较基准 +13.1%。本测试为 64B 请求-响应回显模型（单连接 128 条常驻流），与上表单向 50 MiB 大块吞吐不可直接比较，仅作并发扩展与恢复趋势观测，不设合格阈值。

## 6. 带 RTT 性能与黑盒测试（10ms–700ms）

### 6.1 方法与场景

- 延迟注入：`tests/common/rtt_proxy.rs` 在本地回环上启动 UDP 延迟代理，按 `RTT / 2` 双向延迟转发报文；测试覆盖 `10ms`、`50ms`、`100ms`、`200ms`、`270ms`、`300ms`、`400ms`、`500ms`、`540ms`、`600ms`、`700ms` RTT 共 11 档（`270ms`/`540ms` 对应 issue #8 现场场景）。
  - 分段依据：10ms 代表同可用区/低延迟内网；50ms、100ms 代表同城或跨可用区；200ms、270ms、300ms 代表跨地域/高延迟云；400–700ms（含 540ms）代表跨洋或极端高延迟链路。150ms 由既有 `tests/repro_wan_high_rtt.rs` 单独覆盖。
- 黑盒测试：`tests/blackbox_rtt_test.rs`（5 个默认测试），使用默认 `EndpointConfig`（仅关闭 `log_migrations`，默认 `rto = 70ms`、`max_inflight_bytes = 2 MiB`）：
  - `rtt_small_message_echo_meets_latency_bounds`：连续发送 3 条 1KB 消息并回显，校验数据一致性与回显耗时上限 `RTT + 150ms`；10ms 档要求 0 重传，其余档校验重传数上限（`<= 40`，因新增初始 `MaxData`/`MaxStreamData` 可靠控制帧的 PTO 重传，实测峰值 7；阈值保留历史峰值 30 余量）。
  - `rtt_bulk_transfer_completes_within_bounds`：单向传输 128 KiB 并 `finish` + `flush`，校验数据完整性、耗时上限 `2 × RTT + 300ms`；10ms 档要求 0 重传，其余档校验重传数上限（`<= 256`）。
  - `rtt_pmtu_warmup_merge_never_exceeds_chunk_size`：2 次 ACK 预热后连续写 3×1KB 单次 flush，断言非探测 UDP 数据报不超过 `chunk_size + 35 = 1372B`、流帧载荷不超过 `1337B`；随后队列凑满 `4096B` 时触发探测包并升级分片。
  - `rtt_tail_loss_probe_recovers_before_full_pto`：200ms RTT 下先建立 RTT 样本，再丢弃 512B 尾包首次发送，验证 Tail Loss Probe 触发且恢复耗时 `< 3 × RTT + 150ms`（实测约 634ms，完整 PTO 路径约 825ms）。
  - `rtt_flow_control_window_updates_complete_within_bounds`：服务端配置 `max_conn_recv_bytes = 128 KiB`（动态接收窗口上限，单活跃连接时接收池/上限取其值），单向传输 256 KiB 并 `finish` + `flush`，校验数据完整性、多次 `MaxStreamData`/`MaxData` 窗口更新可完成传输且耗时上限 `4 × RTT + 300ms`（10/50/100/200/300/400/500/600/700ms 共 9 档）。
- 基准测试：`benches/spate_bench.rs` 的 `spate_rtt_latency`（3×1KB 回显）与 `spate_rtt_throughput`（128 KiB 单向传输，吞吐按字节计）两组保持 10–700ms 共 9 档 RTT，每档 10 个样本、目标测量时间 1s。

### 6.2 黑盒测试实测（dev profile，`cargo test --test blackbox_rtt_test -- --nocapture --test-threads=1`）

| RTT | 3×1KB 回显耗时 | 回显重传 | 128 KiB 传输耗时 | 传输重传 |
| ---: | ---: | ---: | ---: | ---: |
| 10ms | 15.04 ms | 0 | 32.07 ms | 0 |
| 50ms | 56.11 ms | 0 | 118.44 ms | 0 |
| 100ms | 107.58 ms | 1 | 215.04 ms | 1 |
| 200ms | 209.65 ms | 3 | 415.46 ms | 3 |
| 270ms | 275.00 ms | 3 | 555.27 ms | 3 |
| 300ms | 304.12 ms | 5 | 616.93 ms | 5 |
| 400ms | 405.87 ms | 5 | 833.19 ms | 5 |
| 500ms | 503.39 ms | 5 | 1015.06 ms | 5 |
| 540ms | 546.45 ms | 5 | 1109.94 ms | 7 |
| 600ms | 614.26 ms | 7 | 1217.71 ms | 7 |
| 700ms | 707.69 ms | 7 | 1436.30 ms | 7 |

> 注：默认 `rto = 70ms` 采用性能优先取向；首轮 PTO 在尚无 RTT 样本时仅探测最旧过期包，高 RTT 档重传由历史 `64–192`（传输）/`3–15`（回显）降至 `1–7`；重传数随调度与分片合并略有波动，测试保留 10ms 档 0 重传断言，其余档校验延迟上限、完整性与重传上限。Tail Loss Probe 实测：`200ms` RTT 下丢弃尾包后约 `645ms` 完成恢复（断言上限 `750ms`）。

流控 RTT 实测（`rtt_flow_control_window_updates_complete_within_bounds`，dev profile，`--nocapture --test-threads=1`）：

| RTT | 256 KiB 流控传输耗时 | 上限 (`4 × RTT + 300ms`) |
| ---: | ---: | ---: |
| 10ms | 53.52 ms | 340 ms |
| 50ms | 175.32 ms | 500 ms |
| 100ms | 345.06 ms | 700 ms |
| 200ms | 625.58 ms | 1.10 s |
| 300ms | 928.72 ms | 1.50 s |
| 400ms | 1.227 s | 1.90 s |
| 500ms | 1.526 s | 2.30 s |
| 600ms | 1.822 s | 2.70 s |
| 700ms | 2.125 s | 3.10 s |

> 阈值调整实测依据：新增可靠控制帧后，回显测试重传数由峰值 15 升至实测 30（0/5/15/30），阈值由 `<= 15` 调至 `<= 40`；`tests/repro_wan_high_rtt.rs` 在 150ms RTT 下实测重传数为 3，阈值由 `<= 2` 调至 `<= 6`；流控 RTT 测试采用 `4 × RTT + 300ms` 上限，实测最大耗时 `2.125s`（700ms 档）仍留有约 1s 余量，覆盖多轮窗口更新往返延迟且不掩盖退化。

### 6.3 RTT 基准实测（Criterion，release bench profile，10 samples）

| RTT | `spate_rtt_latency` 中位耗时 | `spate_rtt_throughput` 中位耗时 | `spate_rtt_throughput` 吞吐 |
| ---: | ---: | ---: | ---: |
| 10ms | 19.43 ms | 42.31 ms | 2.95 MiB/s |
| 50ms | 64.05 ms | 159.00 ms | 805.0 KiB/s |
| 100ms | 108.37 ms | 305.89 ms | 408.6 KiB/s |
| 200ms | 207.58 ms | 507.56 ms | 252.2 KiB/s |
| 300ms | 308.57 ms | 687.23 ms | 186.3 KiB/s |
| 400ms | 408.39 ms | 944.02 ms | 135.6 KiB/s |
| 500ms | 506.42 ms | 1.4235 s | 89.9 KiB/s |
| 600ms | 606.93 ms | 1.4628 s | 87.5 KiB/s |
| 700ms | 708.74 ms | 1.7065 s | 75.0 KiB/s |

> 注：基准每次迭代包含本地端点创建/关闭与 PMTU 状态推进，数值为本地延迟代理下的实测结果，不等同于真实公网表现；延迟代理本身用 `tokio::time::sleep` 模拟链路延迟，不属于等待事件就绪。高 RTT 档受默认 `rto = 70ms` 激进初始重传影响，重复流量增加使 500–700ms 档吞吐略低于 `v0.1.2026122000` 记录值，属于已确认的流量换恢复速度取舍。

### 6.3.1 内存优化轮次 RTT 基准对比（Issue #13，基线 vs 优化后）

测试环境：Apple M1 Pro、macOS 27.2（arm64）、release bench profile、10 samples、本地 UDP 延迟代理按 `RTT / 2` 注入；优化后默认发送缓冲预算为每连接 `1 MiB` / 每流 `512 KiB`。以下为同机同配置下优化前（基线 `b1e61e6`）与优化后（R2）中位耗时对比，波动均在 5% 阈值以内（耗时越小越好）：

| RTT | `spate_rtt_latency` 基线 | 优化后 | 波动 | `spate_rtt_throughput` 基线 | 优化后 | 波动 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10ms | 17.40 ms | 17.40 ms | 0.0% | 46.06 ms | 40.40 ms | -12.3% |
| 50ms | 59.47 ms | 58.15 ms | -2.2% | 128.72 ms | 130.96 ms | +1.7% |
| 100ms | 108.52 ms | 105.83 ms | -2.5% | 276.07 ms | 277.77 ms | +0.6% |
| 200ms | 206.79 ms | 206.90 ms | +0.1% | 422.67 ms | 428.61 ms | +1.4% |
| 300ms | 308.02 ms | 306.99 ms | -0.3% | 625.19 ms | 643.59 ms | +2.9% |
| 400ms | 407.11 ms | 412.26 ms | +1.3% | 833.45 ms | 826.22 ms | -0.9% |
| 500ms | 506.55 ms | 507.95 ms | +0.3% | 1018.10 ms | 1034.98 ms | +1.7% |
| 600ms | 610.54 ms | 606.96 ms | -0.6% | 1223.11 ms | 1226.50 ms | +0.3% |
| 700ms | 708.47 ms | 709.93 ms | +0.2% | 1427.31 ms | 1425.75 ms | -0.1% |

RTT 黑盒测试 `tests/blackbox_rtt_test.rs` 5/5 通过，所有延迟上限、完整性、重传阈值保持不变。

### 6.3.2 单流发送预算自动升级重测（R3，默认单流 1 MiB / 多流每流 512 KiB）

测试环境：Apple M1 Pro、macOS 27.2（arm64）、release bench profile、10 samples、本地 UDP 延迟代理按 `RTT / 2` 注入；默认发送缓冲预算每连接 `1 MiB`，连接内仅 1 个活跃流时该流自动使用全部 `1 MiB`，出现第 2 个流时所有流回落为 `512 KiB`，流数回到 1 时再升级。以下为同机同配置下 R2 基线（`a9d0229`）与 R3 中位耗时对比（耗时越小越好）：

| RTT | `spate_rtt_latency` R2 基线 | R3 | 波动 | `spate_rtt_throughput` R2 基线 | R3 | 波动 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10ms | 17.40 ms | 17.44 ms | +0.2% | 40.40 ms | 41.82 ms | +3.5% |
| 50ms | 58.15 ms | 57.54 ms | -1.1% | 130.96 ms | 150.92 ms | +15.2% |
| 100ms | 105.83 ms | 106.93 ms | +1.0% | 277.77 ms | 230.50 ms | -17.0% |
| 200ms | 206.90 ms | 207.57 ms | +0.3% | 428.61 ms | 440.09 ms | +2.7% |
| 300ms | 306.99 ms | 309.89 ms | +0.9% | 643.59 ms | 648.18 ms | +0.7% |
| 400ms | 412.26 ms | 407.15 ms | -1.2% | 826.22 ms | 856.71 ms | +3.7% |
| 500ms | 507.95 ms | 506.81 ms | -0.2% | 1.0350 s | 1.2760 s | +23.3% |
| 600ms | 606.96 ms | 606.92 ms | -0.0% | 1.2265 s | 1.4033 s | +14.4% |
| 700ms | 709.93 ms | 707.21 ms | -0.4% | 1.4258 s | 1.9133 s | +34.2% |

- `spate_rtt_latency` 全档波动 `-1.2% .. +0.9%`，均在 5% 阈值内。
- `spate_rtt_throughput` 的 128 KiB 单流写入低于旧 `512 KiB` 每流上限，不触及发送预算阻塞路径；两次完整重测自身同档位波动也达到 10–30%（如 700ms 分别为 `1.775 s`、`1.913 s`），且测试机同时存在背景负载（load average 3.3–5.1），属于测量噪声。按 `AGENTS.md` 11.9 给出同状态 A/B 实测依据（单档重测，当前 R3 vs 基线 `a9d0229`）：
  - `100ms` 吞吐：R3 中位 `240.14 ms`（区间 `217.33–272.20 ms`），基线 `260.86 ms`（`227.75–294.87 ms`）；
  - `700ms` 吞吐：R3 中位 `1.6335 s`（`1.4213–1.8481 s`），基线 `1.6290 s`（`1.4173–1.8423 s`），差异 `+0.3%`；
  - 两次 A/B 区间重叠，未发现本次改动引起的 RTT 性能退化。
- R3 基线默认套件：**146 passed, 1 ignored**（62 单元 + 2 smoke + 10 functional + 11 boundary + 6 concurrency + 12 flow-control + 5 RTT + 14 dualstack + 6 brutal + 3 e2e + 1 既有 150ms RTT 回归 + 6 Issue #1 回归 + 4 Issue #2 回归 + 1 Issue #11 回归 + 3 doctest）；`tests/blackbox_rtt_test.rs` 5/5 通过，延迟上限、完整性、重传阈值保持不变。

### 6.3.3 全局动态流控预算重测（Issue #19，R4）

测试环境：Apple M1 Pro、macOS 27.2（arm64）、release bench profile、10 samples、本地 UDP 延迟代理按 `RTT / 2` 注入；默认 `global_buffer_bytes = 1 GiB`、`send_budget_ratio = 50`、`max_send_buffer_bytes = 4 MiB`、`max_conn_recv_bytes = 4 MiB`，发送/接收池按活跃连接数动态均分，每连接保底 `64 KiB`，连接内每流按活跃流数均分。以下为同机同时段基线（`HEAD` = `05ab894`）与优化后中位耗时对比（耗时越小越好）：

| RTT | `spate_rtt_latency` 基线 | 优化后 | 波动 | `spate_rtt_throughput` 基线 | 优化后 | 波动 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10ms | 19.81 ms | 18.37 ms | -7.3% | 42.85 ms | 40.49 ms | -5.5% |
| 50ms | 59.46 ms | 61.46 ms | +3.4% | 150.10 ms | 142.93 ms | -4.8% |
| 100ms | 108.79 ms | 107.05 ms | -1.6% | 252.85 ms | 269.45 ms | +6.6% |
| 200ms | 209.99 ms | 206.38 ms | -1.7% | 480.18 ms | 449.43 ms | -6.4% |
| 300ms | 308.65 ms | 308.64 ms | 0.0% | 714.27 ms | 668.17 ms | -6.5% |
| 400ms | 407.45 ms | 406.13 ms | -0.3% | 1024.4 ms | 860.65 ms | -16.0% |
| 500ms | 507.29 ms | 505.67 ms | -0.3% | 1120.4 ms | 1117.2 ms | -0.3% |
| 600ms | 610.17 ms | 608.17 ms | -0.3% | 1280.7 ms | 1339.9 ms | +4.6% |
| 700ms | 709.93 ms | 707.35 ms | -0.4% | 1570.0 ms | 1564.0 ms | -0.4% |

- `spate_rtt_latency` 全档波动 `-7.3% .. +3.4%`，均在 5% 阈值内；10ms 档基线值偏高来自同次运行噪声，修复窗口通告前曾稳定多出约 `2.3–2.7ms`（详见下条）。
- 窗口通告优化：激活后动态窗口从 `64 KiB` 增长时不再立刻重发可靠 `MaxData`/`MaxStreamData`，改为仅在对端填满当前通告窗口，或已读字节达到当前窗口 `1/8` 阈值时才更新；避免小消息回显路径多出可靠控制帧导致 `flush` 额外等待其 ACK。
- `spate_rtt_throughput` 128 KiB 单流写入高于初始 `64 KiB` 信用，需要窗口更新；单次运行受背景负载（load average `6.3–11.5`）影响，同机基线自身 400ms 档区间为 `902.40 ms–1.1462 s`，优化后为 `816.26 ms–943.67 ms`，区间重叠。按 `AGENTS.md` 11.9 补充 400ms 交替 A/B 三轮（当前 vs 基线）：中位耗时分别为 `1.0648 s / 980.82 ms / 986.93 ms` 与 `816.21 ms / 981.74 ms / 943.23 ms`，第 2 轮基本持平（`-0.1%`），第 3 轮 `+4.6%`，三轮中位数 `986.93 ms` vs `943.23 ms`（`+4.6%`），在 5% 阈值内；另 R3 记录 400ms 基线为 `856.71 ms`，本次 `860.65 ms`（`+0.5%`）。100/200/300ms 单次差异同样处于基线区间波动范围内，未发现系统性退化。
- 当前默认套件：**153 passed, 1 ignored**（63 单元 + 2 smoke + 10 functional + 12 boundary + 6 concurrency + 12 flow-control + 5 RTT + 14 dualstack + 6 brutal + 5 budget_brutal + 3 e2e + 1 既有 150ms RTT 回归 + 6 Issue #1 回归 + 4 Issue #2 回归 + 1 Issue #11 回归 + 3 doctest）；`tests/blackbox_rtt_test.rs` 5/5 通过，延迟上限、完整性、重传阈值保持不变；`cargo llvm-cov --workspace --all-features --summary-only --fail-under-lines 80 -- --test-threads=1` 行覆盖率 **97.26%**。
- 新增 `tests/blackbox_budget_brutal_test.rs` 5 个动态预算暴力测试与 `boundary_dynamic_budget_exact_thresholds` 精确阈值测试，覆盖多连接/多流共享池份额重平衡、阻塞写入关闭唤醒、未知 CID 纯 ACK 过滤、连接 abort/drop 释放共享份额与配置边界；连续 10 轮运行 5/5 通过，全量套件通过。

### 6.3.4 预算调度修复与热路径零分配优化（已发布 `v0.2.2026122207`，opt 分支）

测试环境：Apple M1 Pro（8 逻辑核，16 GiB）、macOS 27.2（arm64）、release profile、本地回环；同机系统负载较高（后台 load average 约 6–10），对比均在同一时段使用同一测量工具（`/tmp/spate-bench`，50 MiB 单流 / 10 MiB 丢包 / 128 KiB RTT bulk；配置与默认值完全一致，未调整任何窗口、缓冲区、并发或超时参数）。

#### 0 RTT 本地回环（50 MiB，3 次实测）

| 轮次 | `main`（`3e9bd5e`） | opt（`a180e48`） | 备注 |
| :--- | :--- | :--- | :--- |
| 1 | `134.86 ms / 370.8 MiB/s`，retx `0`，allocs `28,707`，RSS `68,928 KiB` | `82.25 ms / 607.9 MiB/s`，retx `37`，allocs `3,335`，RSS `69,120 KiB` | 基线快路径仍受 64 KiB 窗口停滞影响 |
| 2 | `1720.33 ms / 29.1 MiB/s`，retx `12,024`，allocs `58,788`，RSS `78,512 KiB` | `54.59 ms / 916.0 MiB/s`，retx `88`，allocs `3,980`，RSS `69,680 KiB` | 基线慢路径 cwnd 跌至 15 |
| 3 | `131.01 ms / 381.6 MiB/s`，retx `0`，allocs `28,990`，RSS `80,752 KiB` | `53.93 ms / 927.1 MiB/s`，retx `105`，allocs `3,833`，RSS `69,840 KiB` | |
| 中位 | `134.86 ms / 370.8 MiB/s` | `54.59 ms / 916.0 MiB/s` | 耗时 `-59.5%`（`2.47x`），吞吐 `+147%` |
| 分配/内存 | allocs 中位 `28,990`，RSS 中位 `78,512 KiB` | allocs 中位 `3,833`（`-86.8%`），RSS 中位 `69,680 KiB`（`-11.2%`） | 单次分配字节约 `106.7 MiB`（主要为应用负载与接收 Slab，与基线基本持平） |

> 说明：`main` 的 `Criterion` 历史中位为 `6.90 s / 7.24 MiB/s`（慢路径偶发），修复后稳定在约 `54 ms / 900+ MiB/s`；本轮未提高任何配置参数，收益来自消除 `select!` 分支饥饿、窗口通告单调性与热路径分配/通道跳数。

#### 丢包场景（单次 10 MiB，1 MiB@70%）

| 丢包率 | `main` 耗时 / 吞吐 / retx | opt 耗时 / 吞吐 / retx | 变化 |
| ---: | :--- | :--- | :--- |
| 0.1% | `35.05 ms / 285.3 MiB/s / 1` | `15.08 ms / 663.2 MiB/s / 10` | 耗时 `-57%`；低损档 retx 增加来自激进默认尾包/PTO 策略，符合 `AGENTS.md` 11.8 |
| 1% | `21.11 ms / 473.7 MiB/s / 17` | `12.34 ms / 810.5 MiB/s / 30` | 耗时 `-42%` |
| 5% | `157.53 ms / 63.5 MiB/s / 2,075` | `19.65 ms / 509.0 MiB/s / 85` | 耗时 `-87.5%`，retx `-95.9%` |
| 10% | `13.07 ms / 765.3 MiB/s / 153` | `12.61 ms / 793.1 MiB/s / 165` | 持平 |
| 30% | `12.79 ms / 781.9 MiB/s / 599` | `15.50 ms / 645.2 MiB/s / 701` | 单次波动区间内（同机重复运行 opt 约 `12.2–20.9 ms`） |
| 50% | `13.56 ms / 368.6 MiB/s / 713` | `8.61 ms / 580.8 MiB/s / 756` | 耗时 `-36%` |
| 70% | `4.24 ms / 235.9 MiB/s / 806` | `4.53 ms / 220.6 MiB/s / 806` | 持平（波动区间内） |

#### 10–700ms RTT 延迟代理（3×1KB 回显，单次实测）

| RTT | `main` 耗时 | opt 耗时 | 变化 |
| ---: | ---: | ---: | ---: |
| 10ms | 12.48 ms | 12.77 ms | +2.3% |
| 50ms | 53.26 ms | 52.20 ms | -2.0% |
| 100ms | 103.51 ms | 103.13 ms | -0.4% |
| 200ms | 204.39 ms | 203.58 ms | -0.4% |
| 300ms | 305.58 ms | 306.49 ms | +0.3% |
| 400ms | 405.26 ms | 408.54 ms | +0.8% |
| 500ms | 503.12 ms | 506.86 ms | +0.7% |
| 600ms | 604.00 ms | 603.69 ms | -0.1% |
| 700ms | 707.90 ms | 704.27 ms | -0.5% |

- 128 KiB 单向 `rtt_bulk` 单次运行受本地调度与初始重传随机性影响，同机基线与 opt 均出现 10–30% 波动（opt 各档耗时约 `53–2117 ms`，基线约 `38–1821 ms`）；未调整任何 RTT 阈值，`tests/blackbox_rtt_test.rs` 5/5 通过，默认参数保持 `rto = 70ms`、`max_inflight_bytes = 2 MiB`。
- 全量 `cargo test --workspace --all-features` **153 passed / 1 ignored**；`cargo fmt --all -- --check` 与 `cargo clippy --workspace --all-targets --all-features -- -D warnings` 通过；`cargo llvm-cov --workspace --all-features --no-report -- --test-threads=1` + `cargo llvm-cov report --summary-only --fail-under-lines 80` 行覆盖率 **97.64%**（`connection.rs` 98.15%、`endpoint.rs` 96.08%、`stream.rs` 96.79%、`protocol.rs` 99.71%、`budget.rs` 92.86%）。说明：默认并行 `llvm-cov` 下 `tests/blackbox_budget_brutal_test.rs` 的 `budget_brutal_multi_stream_send_shares_rebalance` 存在既有 10s 超时抖动（`main` 基线同样可复现，单线程或普通 `cargo test` 稳定通过），因此覆盖率采集使用单线程执行，未修改测试阈值；该抖动已在 commit `4732895` 中修复（原始对端刻意不 ACK 非释放流，高负载下超过 `rto` 后激进 PTO 副本占满测试端 `512` 包 `cwnd` 并阻塞最后流 1 字节与 FIN；测试端调整为 `initial_cwnd = max_cwnd = 2048`、`max_inflight_bytes = 16 MiB` 以隔离 PTO 副本，对端行为与全部断言保持不变，高负载 8 核竞争循环 300 次通过）。

#### Criterion 仓库基准（`cargo bench --bench spate_bench`，10 样本）

| 场景 | 中位耗时 | 中位吞吐 | 相对上次保存基线（`main`） |
| :--- | ---: | ---: | :--- |
| `spate_throughput/single_stream_50mb_loopback` | `46.011 ms` | `1.0612 GiB/s` | 耗时 `-99.356%`，吞吐 `+15420%`（`6.90 s → 46 ms`，`150x`） |
| `spate_loss_throughput/0.1pct` | `8.7691 ms` | `1.1136 GiB/s` | — |
| `spate_loss_throughput/1pct` | `7.7178 ms` | `1.2653 GiB/s` | — |
| `spate_loss_throughput/5pct` | `8.9882 ms` | `1.0865 GiB/s` | — |
| `spate_loss_throughput/10pct` | `12.292 ms` | `813.56 MiB/s` | — |
| `spate_loss_throughput/30pct` | `13.821 ms` | `723.55 MiB/s` | — |
| `spate_loss_throughput/50pct` | `10.339 ms` | `483.63 MiB/s` | — |
| `spate_loss_throughput/70pct` | `9.7772 ms` | `102.28 MiB/s` | — |
| `spate_rtt_latency/10ms..700ms` | `17.214 / 57.159 / 109.56 / 209.42 / 308.12 / 408.00 / 506.86 / 607.49 / 707.87 ms` | — | 波动 `-7.0% .. +2.3%`（10ms 与 50ms 改善，其余在统计噪声内） |
| `spate_rtt_throughput/10ms..700ms` | `45.428 / 134.95 / 227.58 / 457.45 / 742.99 / 945.22 / 1.1704 s / 1.3396 s / 1.4874 s` | `2.75 MiB/s / 948 KiB/s / 562 KiB/s / 280 KiB/s / 172 KiB/s / 135 KiB/s / 109 KiB/s / 95.5 KiB/s / 86.1 KiB/s` | 全部 `p > 0.05`，无显著退化 |

> 说明：Criterion 的 `change` 对比为仓库 `target/criterion` 中上次保存的 `main` 基线；`spate_loss_throughput` 与 `spate_rtt_throughput` 为优化前已存在的基准场景，场景枚举与测试计数未变。

### 6.3.5 高 RTT 首轮 PTO 抑制与热路径零分配优化（已发布 `v0.2.2026122207`，opt/ack-hotpath）

测试环境：Apple M1 Pro（8 逻辑核，16 GiB）、macOS 27.2（arm64）；release bench profile 与 dev profile 均为同机同配置（未修改任何默认窗口、缓冲、并发或超时参数），背景负载较高（load average 约 4–6）。基线为 `main` 的 `a9bef10`，优化分支 `opt/ack-hotpath` 包含提交 `458cc26`、`c5ee813`、`8da8b88`、`103fe53`。

#### 10–700ms RTT 黑盒测试对比（`tests/blackbox_rtt_test.rs`，5/5 通过，阈值未放宽）

| RTT | 128 KiB 传输重传（基线 → 优化后） | 3×1KB 回显重传（基线 → 优化后） | 传输耗时（基线 → 优化后） |
| ---: | ---: | ---: | ---: |
| 10ms | 0 → 0 | 0 → 0 | 29.20 ms → 32.07 ms |
| 50ms | 0 → 0 | 0 → 0 | 111.75 ms → 118.44 ms |
| 100ms | 64 → 1 | 3 → 1 | 214.74 ms → 215.04 ms |
| 200ms | 64 → 3 | 3 → 3 | 427.39 ms → 415.46 ms |
| 270ms | 64 → 3 | 9 → 3 | 563.39 ms → 555.27 ms |
| 300ms | 128 → 5 | 9 → 5 | 618.13 ms → 616.93 ms |
| 400ms | 128 → 5 | 9 → 5 | 817.06 ms → 833.19 ms |
| 500ms | 192 → 5 | 15 → 5 | 1021.42 ms → 1015.06 ms |
| 540ms | 192 → 7 | 15 → 5 | 1095.67 ms → 1109.94 ms |
| 600ms | 192 → 7 | 15 → 7 | 1216.51 ms → 1217.71 ms |
| 700ms | 192 → 7 | 15 → 7 | 1415.01 ms → 1436.30 ms |

> 注：基线重传列取自 6.2 历史实测表；10ms/50ms 传输耗时与 400ms/540ms/700ms 传输耗时差异处于本地延迟代理与背景负载波动范围内（同一测试重复运行自身波动约 5–15%），延迟上限、完整性断言与 10ms 零重传断言保持不变。256 KiB 流控传输 9 档耗时 `53.52/175.32/345.06/625.58/928.72/1.227/1.526/1.822/2.125 s`，全部低于 `4 × RTT + 300ms` 上限。

#### 0 RTT 50 MiB 单流回环分配与内存（临时计数分配器压测工具，交替运行）

| 轮次 | 基线 `a9bef10`（中位耗时 / 分配次数 / 峰值存活） | 优化后 `opt/ack-hotpath` | 变化 |
| :--- | :--- | :--- | :--- |
| 1 | `45.05 ms / 4,344 / 58.82 MiB` | `48.45 ms / 3,401 / 58.90 MiB` | 分配 `-21.7%`，耗时在噪声区间 |
| 2 | `45.28 ms / 4,875 / 59.05 MiB` | `47.43 ms / 3,320 / 58.97 MiB` | 分配 `-31.9%`，耗时在噪声区间 |
| 另一时段 | `5,189–6,078` 次分配 | `3,251–3,397` 次分配 | 分配约 `-35%..-44%` |

> 说明：回环耗时受同机高背景负载影响显著（同一二进制多次运行中位波动可达 10–20%），未观察到稳定的回环耗时提升或退化；分配次数下降来自 ACK 预算零分配合并、重复组线性回收、`FxHashMap` 替换与每连接 `1 KiB` `ack_scratch` 移除（改为栈上暂存），峰值存活内存持平（`ack_scratch` 释放的 `1 KiB/连接` 小于测量噪声）。

#### Criterion RTT 基准（`cargo bench --bench spate_bench -- "spate_rtt"`，10 样本）

| RTT | `spate_rtt_latency` 中位耗时 | `spate_rtt_throughput` 中位耗时 | 吞吐相对上次保存基线变化（`p` 值） |
| ---: | ---: | ---: | ---: |
| 10ms | 18.48 ms | 42.50 ms | `-9.89%`（`p = 0.10`） |
| 50ms | 60.35 ms | 153.24 ms | `+11.16%`（`p = 0.22`） |
| 100ms | 107.53 ms | 271.96 ms | `+14.34%`（`p = 0.16`） |
| 200ms | 208.53 ms | 519.48 ms | `+13.44%`（`p = 0.19`） |
| 300ms | 307.20 ms | 712.03 ms | `+4.14%`（`p = 0.74`） |
| 400ms | 410.75 ms | 1.0241 s | `+8.53%`（`p = 0.42`） |
| 500ms | 509.41 ms | 1.2201 s | `+13.70%`（`p = 0.17`） |
| 600ms | 607.65 ms | 1.4623 s | `-3.89%`（`p = 0.81`） |
| 700ms | 709.21 ms | 1.4872 s | `-8.99%`（`p = 0.23`） |

> 说明：`spate_rtt_latency` 9 档中位耗时与基线表（6.3）基本一致（差异在统计噪声内）；`spate_rtt_throughput` 全部 `p > 0.05`，区间与基线重叠，无统计显著退化。全量 `cargo test --workspace --all-features` **154 passed / 1 ignored**（单元 64 + 集成/黑盒 + doctest 3），`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features -- -D warnings` 通过；`cargo llvm-cov --workspace --all-features --summary-only --fail-under-lines 80 -- --test-threads=1` 行覆盖率 **97.65%**（`connection.rs` 98.23%、`endpoint.rs` 95.82%、`stream.rs` 96.79%、`protocol.rs` 99.71%、`budget.rs` 92.86%）。

### 6.4 测试结论

1. **小消息延迟符合预期**：10–700ms RTT（含 270ms/540ms）下 3×1KB 回显耗时基本等于 `1 × RTT + 3–15ms`，未出现此前约 2 秒级延迟放大；PMTU 探测与普通发送已严格分离，预热后 3×1KB 合并发送不产生超过 `chunk_size + 35` 的数据报。
2. **激进默认 RTO 与 Tail Loss Probe 生效**：默认 `rto = 70ms` 下 10/50ms 档保持 0 重传，100ms+ 档按预期产生初始重传以换取更快恢复；PTO 计算已计入 `ack_delay`，约 `2×RTT` 触发的 Tail Loss Probe 使尾部丢包恢复明显早于完整 PTO 路径。
3. **中等负载耗时符合窗口模型**：128 KiB 单向传输在 10–700ms RTT 下耗时约 29–1415ms，高 RTT 档约为 2 个 RTT，符合 `initial_cwnd = 64`、`max_cwnd = 128` 与 `max_chunk_size = 1337` 的窗口增长模型。
4. **在途上限已可配置**：`max_inflight_bytes` 默认由 `512 KiB` 提升至 `2 MiB` 并开放配置与合法性校验；128 KiB 基准吞吐仍随 RTT 近似按 `1 / RTT` 下降，高延迟大带宽场景可按 BDP 调大该上限并评估 `max_connections` 内存占用。
5. **回归防护已建立**：黑盒测试与基准覆盖 10–700ms 共 11 档 RTT，并新增 PMTU 合并、Tail Loss Probe、`max_inflight_bytes` 与流控窗口更新 RTT 回归用例；默认 `cargo test` 已包含带 RTT 黑盒测试，后续改动需按 `AGENTS.md` 11.7/11.8 执行。

## 7. 每连接内存基准（Issue #13 / #19）

### 7.1 方法与复现

- 工具：`examples/inflight_mem_probe.rs`，以独立子进程启动服务端并用 `ps -o rss=` 采样 RSS，对比连接建立前基线与满载峰值，输出每连接内存增量（默认 `64` 连接，可用 `PROBE_CONNS` 调整）。
- 复现命令：`cargo run --release --example inflight_mem_probe`。
- 口径修正：修正前探针在每次 accept 时无条件分配 `256 KiB` `flood_buf` 并移入连接任务，空闲场景每连接约 `0.25 MiB` 实为探针自身占用；已改为仅在实际写入模式分配，并新增默认配置场景（`default config live`）。下表同时保留修正前后数据。

### 7.2 实测数据（64 连接、release、本地回环）

| 场景 | 修正前基线（`main` + 修正前探针） | 修正后基线（`b1e61e6`） | R2（1 MiB / 512 KiB） | R3（单流 1 MiB / 多流 512 KiB） | 相对修正后基线 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 空闲连接 | 0.30 MiB | 0.05 MiB | 0.04 MiB | 0.05 MiB | 0%（探针修正为主） |
| blackhole 512 KiB inflight | 2.73 MiB | 2.62 MiB | 1.26 MiB | 1.68 MiB | -36% |
| blackhole 2 MiB inflight | 2.80 MiB | 2.84 MiB | 1.22 MiB | 1.75 MiB | -38% |
| live 512 KiB inflight | 3.00 MiB | 2.89 MiB | 1.14 MiB | 1.65 MiB | -43% |
| live 2 MiB inflight | 3.02 MiB | 3.09 MiB | 1.10 MiB | 1.71 MiB | -45% |
| live 2 MiB cwnd=128 chunk=9181 | 2.94 MiB | 2.93 MiB | 1.06 MiB | 1.81 MiB | -38% |
| live 2 MiB cwnd=128 chunk=1337 | 2.98 MiB | 2.88 MiB | 1.14 MiB | 1.68 MiB | -42% |
| default config live | — | 3.01 MiB | 1.16 MiB | 1.68 MiB | -44% |

- R2 将默认 `max_send_buffer_bytes` 从 `4 MiB` 降为 `1 MiB`、每流子预算从 `2 MiB` 降为 `512 KiB`；同机 RTT 基准对比见 6.3.1，全部档位波动在 5% 以内。
- R3 将单流默认子预算升级为连接预算 `1 MiB`（多流回落 `512 KiB`，流数回到 1 时恢复），支持动态升降级；探针每连接为单流写入，因此 live/blackhole 场景每连接内存较 R2 上升约 `0.4–0.7 MiB`（单流可用满 `1 MiB` 发送预算），空闲连接不变；多流场景每流回落 `512 KiB` 且连接总预算仍为 `1 MiB`，发送侧总占用不增加。同机 RTT 基准对比见 6.3.2。
- R1（写块 `256 KiB → 64 KiB`、写通道 `8 → 32`、移除 `write_slab` 精确分配）实测内存无实质改善且 RTT 基准 50/100ms 吞吐出现超阈值波动，已回退丢弃，不包含在最终改动中。
- R3 时按默认 `max_connections = 1024` 估算：满载发送侧每连接约 `1.6–1.8 MiB`（单流大块写入），总内存约 `1.6–1.8 GiB`；Issue #19 引入全局动态预算后的新默认值与多连接实测见 7.3。

### 7.3 全局动态预算内存实测（Issue #19，R4）

- 方法：release 构建 `examples/inflight_mem_probe.rs`，服务端使用默认配置，`PROBE_CONNS=64` 运行全部 12 个场景；另用 `PROBE_FILTER=default` 分别在 `PROBE_CONNS=1/128/256/512/1024` 下运行默认配置发送/接收单流与 4 流场景。
- 说明：RSS 包含每连接固定开销、探针自身每流 `256 KiB` 写缓冲与分配器保留内存，实测约为逻辑发送/接收预算的 `1.5–1.9×`；`global_buffer_bytes` 约束的是逻辑缓冲预算，不是进程 RSS 硬上限。固定比例拆分下发送池与接收池不跨池借用。

64 连接全场景（每连接 MiB）：

| 场景 | 空闲 | blackhole 512 KiB | blackhole 2 MiB | live 512 KiB | live 2 MiB | live 2 MiB cwnd=128 9181 | live 2 MiB cwnd=128 1337 | default config live | default send 1 流 | default send 4 流 | default recv 1 流 | default recv 4 流 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R4（64 连接） | 0.05 | 4.71 | 4.90 | 6.00 | 6.74 | 5.99 | 6.60 | 6.61 | 6.98 | 8.28 | 4.19 | 5.46 |

默认配置场景随连接数变化（每连接 MiB，括号内为服务端总增量 GiB）：

| 连接数 | default send 1 流 | default send 4 流 | default recv 1 流 | default recv 4 流 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 17.17 (0.02) | 17.91 (0.02) | 4.53 (0.00) | 9.53 (0.01) |
| 128 | 6.48 (0.81) | 6.79 (0.85) | 3.89 (0.49) | 3.92 (0.49) |
| 256 | 3.82 (0.95) | 4.25 (1.06) | 1.68 (0.42) | 1.79 (0.45) |
| 512 | 2.18 (1.09) | 2.17 (1.08) | 0.84 (0.42) | 0.59 (0.30) |
| 1024 | 0.88 (0.88) | 0.85 (0.85) | 0.39 (0.39) | 0.41 (0.41) |

- 随活跃连接数增加，每连接份额由 `4 MiB` 上限逐步收缩到 `512 KiB`（1024 连接，发送池 `512 MiB / 1024`）；1024 连接时发送侧实测总增量约 `0.85–0.88 GiB`、接收侧约 `0.39–0.41 GiB`，未随 `max_send_buffer_bytes = 4 MiB` 线性膨胀到 `4 GiB`。
- 单连接场景每连接内存较高（约 `17 MiB`），原因是单连接可用满 `4 MiB` 发送上限，叠加探针 `256 KiB` 写缓冲、重传副本与高吞吐下分配器保留；连接数上升后总额受全局预算约束。
- 默认 `max_connections = 1024` 下，逻辑发送池与接收池各 `512 MiB`，按实测 `1.5–1.9×` RSS 系数估算总占用约 `1.6–1.9 GiB`；高并发场景应结合 `global_buffer_bytes`、`send_budget_ratio` 与每连接上限评估实际 RSS。

## 8. 当前默认配置实测（均衡甜点档，`v0.2.2026122208`）

### 8.1 默认配置变更与测试环境

本次默认配置调整为：`max_cwnd = 256`、`max_concurrent_streams = 256`、`global_buffer_bytes = 256 MiB`、`max_send_buffer_bytes = 2 MiB`、`max_conn_recv_bytes = 2 MiB`、`log_migrations = false`；其余默认值保持不变（`max_chunk_size = 1337`、`rto = 70ms`、`ack_delay = 5ms`、`ack_batch_threshold = 8`、`initial_cwnd = 64`、`min_cwnd = 8`、`max_inflight_bytes = 2 MiB`、`max_connections = 1024`、`send_budget_ratio = 50`、`max_accept_backlog = 1024`、`idle_timeout = 30s`）。

测试环境：Apple M1 Pro（8 逻辑核，16 GiB）、macOS 27.2（arm64）、release 构建；测试时系统负载偏高（load average 约 10），RTT 与回环结果存在明显波动。内存探针为 `examples/inflight_mem_probe.rs`（独立子进程 RSS 采样）；RTT/丢包基准为 `cargo bench --bench spate_bench`（本地 UDP 延迟代理按 `RTT / 2` 注入）；黑盒测试为 `cargo test --test blackbox_rtt_test -- --nocapture`。

### 8.2 内存实测

`PROBE_CONNS=64` 全场景（每连接 MiB）：

| 场景 | 空闲 | blackhole 512 KiB | blackhole 2 MiB | live 512 KiB | live 2 MiB | live 2 MiB cwnd=128 9181 | live 2 MiB cwnd=128 1337 | default config live | default send 1 流 | default send 4 流 | default recv 1 流 | default recv 4 流 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 新默认（64 连接） | 0.05 | 2.93 | 2.99 | 3.44 | 3.58 | 3.42 | 3.53 | 3.54 | 3.53 | 4.70 | 2.11 | 2.12 |

`PROBE_FILTER=default PROBE_CONNS=1024`（每连接 MiB，括号内为服务端总增量 GiB）：

| 连接数 | default config live | default send 1 流 | default send 4 流 | default recv 1 流 | default recv 4 流 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1024 | 0.98 (1.00) | 1.05 (1.07) | 1.55 (1.59) | 0.63 (0.65) | 0.62 (0.64) |

说明：探针 RSS 包含每连接固定开销、探针自身每流 `256 KiB` 写缓冲、重传副本与分配器保留；1024 连接 `send 4 流` 中探针自身写缓冲即占约 `0.75 GiB`。使用共享写缓冲的独立交叉测量（剔除探针每流缓冲）结果如下：

| 场景 | 原默认（同环境） | 新默认（探针口径） | 新默认（共享缓冲交叉测量） |
| :--- | ---: | ---: | ---: |
| 64 连接发送（1 流 / 4 流） | 5.86–6.26 MiB/连接 | 3.53 / 4.70 MiB/连接 | 3.77–4.20 / 3.77 MiB/连接 |
| 64 连接接收（1 流 / 4 流） | 4.14–4.17 MiB/连接 | 2.11 / 2.12 MiB/连接 | 2.11–2.13 / 2.13 MiB/连接 |
| 1024 连接发送（1 流 / 4 流） | 1.47–1.68 MiB/连接（1.50–1.72 GiB） | 1.05 / 1.55 MiB/连接（1.07 / 1.59 GiB） | 0.73–0.74 MiB/连接（0.75–0.76 GiB） |
| 1024 连接接收（1 流 / 4 流） | 0.77–1.35 MiB/连接（0.79–1.38 GiB） | 0.63 / 0.62 MiB/连接（0.65 / 0.64 GiB） | 0.53 MiB/连接（0.54 GiB） |
| 单连接发送 / 接收 | 21.73 / 4.59 MiB | — | 16.56 / 2.55 MiB |
| 单连接 256 活跃发送流 | 35.61 MiB（默认上限 1024 时） | — | 29.52 MiB |

结论：新默认配置在 1024 连接满载下发送侧内存较原默认降低约 50%–57%，接收侧降低约 20%–61%；64 连接下发送/接收每连接占用降低约 30%–49%；单连接 256 活跃流场景降低约 17%。

### 8.3 RTT 基准与黑盒测试

Criterion 实测中位值（`cargo bench --bench spate_bench`，每档 10 samples）：

| RTT | `spate_rtt_latency` 中位耗时 | `spate_rtt_throughput` 中位耗时 | `spate_rtt_throughput` 吞吐 |
| ---: | ---: | ---: | ---: |
| 10ms | 20.83 ms | 42.87 ms | 2.92 MiB/s |
| 50ms | 60.53 ms | 149.21 ms | 857.9 KiB/s |
| 100ms | 113.41 ms | 243.85 ms | 524.9 KiB/s |
| 200ms | 210.94 ms | 544.16 ms | 235.2 KiB/s |
| 300ms | 309.50 ms | 780.04 ms | 164.1 KiB/s |
| 400ms | 414.05 ms | 940.54 ms | 136.1 KiB/s |
| 500ms | 517.07 ms | 1.3793 s | 92.8 KiB/s |
| 600ms | 626.08 ms | 1.3437 s | 95.3 KiB/s |
| 700ms | 715.49 ms | 1.6293 s | 78.6 KiB/s |

- 全部 9 档 `spate_rtt_throughput` 与历史保存基线的 Criterion 对比均 `p > 0.05`，无统计显著退化；测试期间系统高负载导致单次波动较大。
- `blackbox_rtt_test` 5/5 通过：10ms 回显/128 KiB 批量均 0 重传（13.88 ms / 29.14 ms）；100ms 回显 104.13 ms（1 重传）、批量 213.76 ms（1 重传）；300ms 回显 305.41 ms（5 重传）、批量 615.70 ms（5 重传）；700ms 回显 705.99 ms（7 重传）、批量 1.4258 s（7 重传）；10–700ms 流控窗口更新传输完整且满足延迟上限；Tail Loss Probe 恢复 642.53 ms（上限 750 ms）。
- 同条件独立脚本对比（1 MiB 单向传输，单线程运行时）：新默认 10/50/100/300ms RTT 中位耗时 44.9 / 174.4 / 362.6 / 949.6 ms，原默认同环境约 57–59 / 260.6 / 468 / 1241 ms，中高 RTT 吞吐提升约 22%–33%；128 KiB @700ms 为 1416.8 ms 对 1414.6 ms，持平；回显延迟在波动范围内。

### 8.4 丢包吞吐与同条件 A/B 核验

Criterion 丢包吞吐实测（当前高负载环境）：`0.1%` 1,281.9 MiB/s、`1%` 1,197.2 MiB/s、`5%` 1,010.1 MiB/s、`10%` 754.9 MiB/s、`30%` 398.1 MiB/s、`50%` 277.7 MiB/s、`70%` 41.1 MiB/s。该结果低于历史低负载环境记录，因此补充同条件交替 A/B 核验（临时脚本，回环 10/5/1 MiB，固定种子，3 轮交替）：

| 丢包率 | 原默认（同条件） | 新默认（同条件） |
| ---: | ---: | ---: |
| 30% | 243.7–495.3 MiB/s | 232.8–270.5 MiB/s |
| 50% | 139.3–198.6 MiB/s | 109.7–170.1 MiB/s |
| 70% | 42.0–69.2 MiB/s | 28.0–59.4 MiB/s |

同条件对比差异处于高负载波动范围内；在同一新缓冲配置下，`max_cwnd = 256` 相比 `max_cwnd = 128` 的丢包恢复吞吐更高（如 30% 约 653 对 444 MiB/s）。未发现由默认配置调整引起的确定性丢包退化。

### 8.5 结论与验证状态

- 新默认配置显著降低 64/1024 连接与单连接内存占用，同时提升中高 RTT 吞吐；RTT 黑盒测试 10–700ms 全部通过，Criterion RTT 组无统计显著退化。
- 全量验证通过：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features -- -D warnings`、`cargo test --workspace --all-features`、`cargo test --test blackbox_rtt_test -- --nocapture`、release 内存探针与 `cargo bench --bench spate_bench`。
- 限制：测试期间系统负载偏高，高丢包与高 RTT 吞吐波动较大；高带宽高延迟大文件或高并发场景仍可按需显式调大 `global_buffer_bytes`、`max_send_buffer_bytes`、`max_conn_recv_bytes` 与 `max_cwnd`。

## 9. 四方向深度优化与结构减负实测（已发布 `v0.2.2026122315`，PR #28 squash `7e11e2e`）

### 9.1 优化范围与配置一致性

在完全冻结 `EndpointConfig::default()` 全部默认参数及 `src/budget.rs` 全部初始保底阈值（`64 KiB` / `16 KiB`）的前提下，完成四方向渐进优化与结构精简（commits `67ff10e`..`c5cd451`）：

1. **聚集零拷贝发送与多流 MTU 打包**：`SockRef::send_vectored` / `send_to_vectored` 消除单流与重传包的用户态 `BytesMut` 载荷拷贝；`Stream` 引入按需 `1 KiB` 小包写 slab 与 `handle_dropped: AtomicU8` FIFO FIN 同步；`ConnectionActor` 支持多流 `Frame::Stream` 聚合进单 UDP 数据报及多控制帧尾部捎带。
2. **Endpoint 单跳无锁分用与批次池**：合并 `run_socket_recv` 与 `run_demux` 为单跳任务，移除 `DemuxPacket` 中转通道与逐包 `Arc<UdpSocket>` 克隆；引入自适应收包 Slab（`64 KiB` 起步、突发渐进至 `256 KiB`、空闲回缩）与有界 `BatchPool`。
3. **双 `u128` 寄存器位图 ACK 与批次合并快重传**：以 `recent_mask: u128` + `pending_mask: u128`（辅以冷溢出 `pending_overflow`）替代 `VecDeque<u64>` 与 `Vec<u64>`，单数据报多个 `Frame::Ack` 先聚合退休再做单次快重传扫描。
4. **同步原语内聚、零分配首包校验与结构减负**：合并 `ConnFlowShared` / `StreamShared` 并内嵌 `SendBudget`（孤儿流转入 `orphan_budgets`）；引入零堆分配 `Packet::validate_scan` 统一首包过滤与入站校验；统一 `Frame::put_control_wire` 与出站路径，生产代码有效行数由 `4,082` 净降至 `4,073`（原始行数 `4,737` → `4,725`）。

### 9.2 Criterion RTT 基准对比（`cargo bench --bench spate_bench -- "spate_rtt"`，10 samples）

| RTT | `spate_rtt_latency` 基线（第 8.3 节） | 优化后中位耗时 | 变化 | `spate_rtt_throughput` 基线耗时（吞吐） | 优化后中位耗时（吞吐） | 变化 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10ms | 20.83 ms | **17.58 ms** | `-27.3%` (`p=0.01`) | 42.87 ms (2.92 MiB/s) | **40.60 ms (3.08 MiB/s)** | `-8.8%` |
| 50ms | 60.53 ms | **58.35 ms** | `-3.6%` | 149.21 ms (857.9 KiB/s) | **134.92 ms (948.7 KiB/s)** | `-9.6%` |
| 100ms | 113.41 ms | **105.73 ms** | `-6.8%` (`p=0.01`) | 243.85 ms (524.9 KiB/s) | 265.16 ms (482.7 KiB/s) | `+8.7%` (`p=0.40`，噪声内) |
| 200ms | 210.94 ms | **208.11 ms** | `-1.3%` | 544.16 ms (235.2 KiB/s) | **419.38 ms (305.2 KiB/s)** | `-22.9%` (`p=0.00`) |
| 300ms | 309.50 ms | **304.95 ms** | `-1.5%` | 780.04 ms (164.1 KiB/s) | **653.72 ms (195.8 KiB/s)** | `-16.2%` (`p=0.04`) |
| 400ms | 414.05 ms | **411.20 ms** | `-0.7%` | 940.54 ms (136.1 KiB/s) | **901.03 ms (142.1 KiB/s)** | `-4.2%` |
| 500ms | 517.07 ms | **506.98 ms** | `-2.0%` (`p=0.00`) | 1.3793 s (92.8 KiB/s) | **1.1713 s (109.3 KiB/s)** | `-15.1%` |
| 600ms | 626.08 ms | **606.95 ms** | `-3.1%` (`p=0.00`) | 1.3437 s (95.3 KiB/s) | **1.2199 s (104.9 KiB/s)** | `-9.2%` |
| 700ms | 715.49 ms | **706.43 ms** | `-1.3%` | 1.6293 s (78.6 KiB/s) | **1.4921 s (85.8 KiB/s)** | `-8.4%` |

- `tests/blackbox_rtt_test.rs` 5/5 全部通过且未修改任何阈值：10/50ms 回显与 128 KiB 批量保持 0 重传（`14.12 / 55.31 ms` 与 `28.98 / 109.77 ms`），100–700ms 重传 `1–7` 包，200ms Tail Loss Probe 恢复 `649.38 ms`（上限 `750 ms`），256 KiB 流控窗口更新 9 档耗时 `69.70 ms .. 2.128 s` 全部远低于上限。

### 9.3 多路复用、高并发与每连接内存对比（同机同默认配置）

| 场景 / 指标 | 基线（`main` `a00e052`） | 优化后（`c5cd451`） | 变化幅度 |
| :--- | :--- | :--- | :--- |
| `RPC_128_64B`（128 并发流 64B 回显） | `59,335 ops/s`，`p50=2,144 µs`，`p99=3,039 µs`，`7.8 allocs/op`，`2.18 pkts/op` | **`191,026 ops/s`**，`p50=664 µs`，`p99=1,017 µs`，**`2.0 allocs/op`**，**`0.34 pkts/op`** | 吞吐 **`3.22x`**，p50 `-69.0%`，分配 `-74.4%`，包数 `-84.4%` |
| `RTT mux128x64B`（10 / 50 / 100 / 300 / 700ms） | `31.37 / 147.59 / 374.62 / 616.05 / 1441.19 ms`（`447–610 pkts`） | **`13.23 / 64.16 / 116.53 / 625.43 / 724.10 ms`**（**`34–129 pkts`**） | 10/50/100/700ms 提速 **`2.0x–3.2x`**，发包数 `-79%..-92%` |
| `MULTI_16Cx4Sx256K`（16 连接 × 4 流 = 16 MiB） | `43.51 ms (367.7 MiB/s)`，`20,109 allocs`，`peak_heap=48.20 MiB` | **`39.80 ms (402.0 MiB/s)`**，**`8,974 allocs`**，**`peak_heap=31.12 MiB`** | 分配 **`-55.4%`**，峰值堆 **`-35.4%`**，吞吐 `+9.3%` |
| `LOOPBACK_50MB`（0 RTT 参考） | `40.31 ms (1240.3 MiB/s)`，`5,086 allocs`，`peak_heap=5.43 MiB` | `41.79 ms (1196.5 MiB/s)`，**`2,508 allocs`**，**`peak_heap=4.80 MiB`** | 分配 **`-50.7%`**，峰值堆 **`-11.6%`**，耗时噪声内 |

`examples/inflight_mem_probe.rs`（64 连接，release，每连接 MiB）：

| 场景 | 空闲 | blackhole 512 KiB | blackhole 2 MiB | live 512 KiB | live 2 MiB | default config live | default send 1 流 | default send 4 流 | default recv 1 流 | default recv 4 流 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `main`（`a00e052`） | 0.06 | 2.91 | 2.91 | 3.31 | 3.45 | 3.50 | 3.53 | 4.71 | 2.15 | 2.13 |
| 优化后（`c5cd451`） | **0.05** | **2.91** | **2.92** | **3.18** | **3.33** | **3.41** | **3.36** | **4.02** | **2.13** | **2.13** |

## 10. 按字节拥塞窗口与公网 1500B MTU 实测（Issue #29）

### 10.1 改动摘要

- 拥塞窗口底层彻底改为按整包实际发送字节管理（`initial_cwnd_bytes = 128 KiB`、`min_cwnd_bytes = 16 KiB`、上限统一为 `max_inflight_bytes = 2 MiB`，移除 `max_cwnd`），`ConnectionStats` 改为 `cwnd_bytes`。
- 修复非拥塞丢包恢复反向拉升窗口的问题，改为 `(cwnd_bytes * 15 / 16).max(min_cwnd_bytes)`。
- 新增轻量级字节令牌桶 Pacing（`BytePacer`，`32 KiB` 突发、`cwnd_bytes / srtt * 1.25`、`srtt < 1ms` 自动绕过）并在 `bind_udp_socket` 尝试申请 `2 MiB` 内核收发缓冲。
- `tests/common/rtt_proxy.rs` 升级为保序 FIFO 延迟代理并支持可选 `1472B` UDP 载荷上限；`tests/blackbox_rtt_test.rs` 新增 `rtt_internet_mtu_sustained_bulk_utilizes_default_inflight_budget`（共 6 个测试）；`benches/spate_bench.rs` 新增 `spate_rtt_internet_mtu_throughput`（4 MiB @ 50ms / 100ms）。

### 10.2 OrbStack Debian13（Linux arm64，默认 `rmem_default = 224 KiB`）同条件 A/B 实测对照

同环境复用保序 FIFO 延迟代理 + `1472B` UDP 载荷上限（模拟标准公网 1500B MTU），`release` 构建：

| 场景 | 旧版（`main` `da41176`，`max_cwnd=256`） | 新版（按字节窗口 + 32 KiB Pacing + 2 MiB 缓冲） | 变化 |
| :--- | ---: | ---: | :--- |
| 公网 1500B MTU 4 MiB @ 50ms RTT | `3.94 MiB/s`（`1.015 s`，重传 `13.96%` / 508 包，窗口封顶 `250` 包 ≈ `326 KiB`） | **`7.74–8.45 MiB/s`**（`473–517 ms`，重传 **`0.76%–3.42%`** / 24–111 包，`cwnd_bytes = 2 MiB`） | 吞吐 **`+96% ~ +114%`**，重传率大幅下降 |
| 公网 1500B MTU 4 MiB @ 100ms RTT | `2.12 MiB/s`（`1.891 s`，重传 `15.17%` / 561 包，窗口封顶 `256` 包 ≈ `334 KiB`） | **`5.01–5.20 MiB/s`**（`769–798 ms`，重传 **`0.66%–3.12%`** / 21–101 包，`cwnd_bytes = 2 MiB`） | 吞吐 **`+136% ~ +145%`**，重传率大幅下降 |
| 128 KiB 批量 @ 10ms / 50ms / 100ms RTT | `29.08 / 112.50 / 213.99 ms`（重传 `0 / 0 / 1`） | `32.75 / 115.38 / 222.01 ms`（重传 `0 / 0 / 1`） | 基本持平（同重传数） |
| 128 KiB 批量 @ 300ms / 500ms / 700ms RTT | `614.75 / 1015.77 / 1419.21 ms`（重传 `5 / 5 / 7`） | `644.80 / 1068.63 / 1487.64 ms`（重传 `5 / 5 / 7`） | 约 `+4.8%` 耗时（受 `32 KiB` 平滑发包节拍影响，均远低于上限） |

> 注：中途仅放开字节窗口但未加 Pacing / 套接字缓冲优化时，Linux 默认 `224 KiB` UDP 接收队列在 50ms 4 MiB 下被突发打爆（吞吐跌至 `3.57 MiB/s`，重传率 `63.14%`）；加入 `32 KiB` 字节令牌桶 Pacing 与 `2 MiB` 套接字缓冲后彻底消除突发雪崩。

- 同环境全量 `tests/blackbox_rtt_test.rs` 6/6 通过：10/50ms 回显与 128 KiB 批量均 0 重传，100–700ms 重传 `1–7` 包，200ms Tail Loss Probe 恢复 `639.77 ms`（上限 `750 ms`），10–700ms 256 KiB 流控窗口更新全部通过。
- 宿主机全量验证：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --all-features -- -D warnings`、`cargo test --workspace --all-features`（180 passed / 1 ignored）、`cargo test --doc --all-features`（3 passed）全部通过。

## 11. 全局动态弹性预算与双向按需自扩实测

同机（Apple M1 Pro macOS，10 samples，release）对比旧基线 `main`（`fbff00a`，固定 2 MiB 硬上限）与新版（`Option<usize>` 默认 `None`、单连 60% 封顶、2 MiB 起步快扩慢缩、RTT 自适应失活宽限期）：

| 基准项 | 旧版（`main` `fbff00a` / 第 9.2 节） | 新版（动态弹性预算） | 变化 |
| :--- | ---: | ---: | :--- |
| `spate_rtt_latency` 10 / 50 / 100ms | `17.58 / 58.35 / 105.73 ms` | **`16.47 / 58.22 / 106.57 ms`** | `-6.3% / -0.2% / +0.8%` |
| `spate_rtt_latency` 200 / 400 / 700ms | `208.11 / 411.20 / 706.43 ms` | **`208.94 / 407.88 / 707.95 ms`** | `+0.4% / -0.8% / +0.2%` |
| `spate_rtt_throughput` 10 / 50 / 100ms（128 KiB） | `3.08 MiB/s / 948.7 KiB/s / 482.7 KiB/s` | **`3.27 MiB/s / 1.01 MiB/s / 568.4 KiB/s`** | `+5.6% / +8.8% / +17.7%` |
| `spate_rtt_throughput` 200 / 500 / 700ms（128 KiB） | `305.2 / 109.3 / 85.8 KiB/s` | **`294.8 / 119.8 / 86.2 KiB/s`** | `-3.4% / +9.6% / +0.5%` |
| `spate_rtt_internet_mtu_throughput` 50ms（4 MiB） | `9.15 MiB/s`（`437.07 ms`） | **`9.31 MiB/s`**（`429.61 ms`） | `+1.7%`（噪声内） |
| `spate_rtt_internet_mtu_throughput` 100ms（4 MiB） | `5.05 MiB/s`（`792.25 ms`） | `4.93 MiB/s`（`811.24 ms`） | `-2.3%`（噪声内） |
| 单客户端 16 MiB @ 50ms RTT（黑盒回归） | 被硬锁死在 `max_inflight/send/recv = 2 MiB` | **`27.07–29.79 MiB/s`**，`cwnd_bytes` 突破至 **`5.9–8.4 MiB`** | 解除 `2 MiB` 锁死 |

- 配套新增 `tests/blackbox_elastic_budget_test.rs`（10 个黑盒回归测试），叠加 `tests/blackbox_rtt_test.rs`（7 个测试）及全量套件共计 **195 passed / 1 ignored**；100ms 公网 MTU 4 MiB 连续 10 次实测重传率稳定在 `0.54%–4.36%`（中位 `0.66%`）。

### 11.1 公网 1500B MTU 大载荷 RTT 吞吐长期基准（`spate_rtt_large_throughput`，16 MiB，10–300ms）

全量 RTT 基准与黑盒测试档位统一收拢为 `10 / 50 / 100 / 200 / 300ms`（不再测 `400–700ms`），并新增 `spate_rtt_large_throughput`（单客户端单流 `16 MiB`，延迟代理限制 `1472B` UDP 载荷以模拟标准公网 1500B MTU，10 samples，Apple M1 Pro macOS release）：

| RTT | 中位耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| ---: | ---: | ---: | ---: |
| 10ms | 252.41 ms | **63.39 MiB/s** | ~507 Mbps |
| 50ms | 666.95 ms | **23.99 MiB/s** | ~192 Mbps |
| 100ms | 1.2436 s | **12.87 MiB/s** | ~103 Mbps |
| 200ms | 2.3502 s | **6.81 MiB/s** | ~54.5 Mbps |
| 300ms | 3.4986 s | **4.57 MiB/s** | ~36.6 Mbps |

