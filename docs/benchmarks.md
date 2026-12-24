# 性能基准与验证报告

> **验收口径**：性能优化与验收以**带 RTT 链路场景（`10 / 50 / 100 / 200 / 300ms`）**为主要依据；0 RTT 本地回环吞吐仅作参考记录（详见 `AGENTS.md` 11.7、11.9）。历史版本的阶段性对比数据已归档至各 `docs/update/v*.md` 更新日志，本文仅保留**当前默认配置下的最新实测成绩、核心方法与复现命令**。

## 1. 测试环境与当前默认配置

- **本机环境**：Apple M1 Pro（arm64）、macOS、`rustc 1.100.1`、Tokio 多线程运行时、`release` / `bench` profile。
- **默认传输配置**：
  - `max_chunk_size = 1337`（安全起步）+ RFC 8899 DPLPMTUD（支持巨帧路径自动升至 `4096 / 9181B`）；
  - 按字节拥塞窗口：`initial_cwnd_bytes = 128 KiB`、`min_cwnd_bytes = 16 KiB` + 轻量 `BytePacer`（`32 KiB` 突发，`srtt < 1ms` 自动绕过）；
  - 全局动态弹性预算：`global_buffer_bytes = 256 MiB` 按 `send_budget_ratio = 50%` 拆分收发池，`single_conn_budget_ratio = 60%` 单连封顶（留 `40%` 突发热备），`max_send_buffer_bytes` / `max_conn_recv_bytes` / `max_inflight_bytes` 默认均为 `None`（`2 MiB` 起步，双向按需快扩慢缩，保底 `64 KiB`）；
  - 激进快速恢复：默认 `rto = 70ms`，RTT 自适应失活宽限 `clamp(10ms, 1.5s, 2 × srtt)`。
- **延迟代理**：`tests/common/rtt_proxy.rs` 保序 FIFO 本地 UDP 延迟代理，按 `RTT / 2` 双向注入延迟；公网 MTU 场景强制限制 UDP 载荷 ≤ `1472B`（对应标准 1500B IPv4 MTU）。

## 2. 带 RTT Criterion 基准实测（10–300ms，release，10 samples）

### 2.1 公网 1500B MTU 大载荷持续传输（`spate_rtt_large_throughput`，16 MiB 单流）

单客户端单流传输 `16 MiB`，延迟代理限制 `1472B` UDP 载荷，直观体现按字节窗口 + 轻量 Pacing + 双向弹性扩容突破旧 `2 MiB` 上限的持续吞吐：

| RTT | 中位耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| ---: | ---: | ---: | ---: |
| 10ms | 252.41 ms | **63.39 MiB/s** | ~507 Mbps |
| 50ms | 666.95 ms | **23.99 MiB/s** | ~192 Mbps |
| 100ms | 1.2436 s | **12.87 MiB/s** | ~103 Mbps |
| 200ms | 2.3502 s | **6.81 MiB/s** | ~54.5 Mbps |
| 300ms | 3.4986 s | **4.57 MiB/s** | ~36.6 Mbps |

### 2.2 短流延迟、冷启动吞吐与公网 MTU 4 MiB（`spate_rtt_latency` / `spate_rtt_throughput` / `spate_rtt_internet_mtu_throughput`）

| RTT | `spate_rtt_latency` 中位耗时（3×1KB 回显） | `spate_rtt_throughput` 中位耗时（128 KiB 单向） | `spate_rtt_throughput` 吞吐 | `spate_rtt_internet_mtu_throughput`（4 MiB，1472B 载荷） |
| ---: | ---: | ---: | ---: | ---: |
| 10ms | 16.21 ms | 37.65 ms | 3.32 MiB/s | — |
| 50ms | 58.33 ms | 123.11 ms | 1.02 MiB/s | **9.74 MiB/s**（`410.53 ms`） |
| 100ms | 108.74 ms | 224.93 ms | 569.1 KiB/s | **5.24 MiB/s**（`762.66 ms`） |
| 200ms | 206.97 ms | 438.74 ms | 291.7 KiB/s | — |
| 300ms | 308.70 ms | 646.28 ms | 198.1 KiB/s | — |

> 注：每次迭代均包含本地端点创建/关闭与冷启动慢开始；`128 KiB` 短流受初始 `128 KiB` 窗口 + 包头产生的 `~2 × RTT` 物理下限约束（实测达理论 2 RTT 极限的 `89%–94%`），不触达 `2 MiB` 弹性扩容阈值。

### 2.3 Linux 公网 1500B MTU 环境对照（OrbStack Debian13 arm64，默认 `rmem_default = 224 KiB`）

用于验证内核 UDP 缓冲远小于 macOS 时的公网 MTU 表现（同保序 FIFO 代理 + `1472B` 载荷上限，release 构建）：

| 场景 | 旧版（按包上限 `max_cwnd=256` ≈ `334 KiB`） | 新版（按字节窗口 + 32 KiB Pacing + 2 MiB 套接字缓冲） | 提升幅度 |
| :--- | ---: | ---: | :--- |
| 公网 1500B MTU 4 MiB @ 50ms RTT | `3.94 MiB/s`（重传 `13.96%`） | **`7.74–8.45 MiB/s`**（重传 **`0.76%–3.42%`**） | 吞吐 **`+96% ~ +114%`** |
| 公网 1500B MTU 4 MiB @ 100ms RTT | `2.12 MiB/s`（重传 `15.17%`） | **`5.01–5.20 MiB/s`**（重传 **`0.66%–3.12%`**） | 吞吐 **`+136% ~ +145%`** |

## 3. 带 RTT 黑盒测试实测（`tests/blackbox_rtt_test.rs`，7/7 通过，2.16s）

默认配置、`cargo test --test blackbox_rtt_test -- --nocapture` 实测数据：

| RTT | 3×1KB 回显耗时（重传包） | 128 KiB 批量耗时（重传包） | 256 KiB 流控窗口更新耗时 | 专项场景实测 |
| ---: | :--- | :--- | :--- | :--- |
| 10ms | 13.93 ms（0） | 28.59 ms（0） | 43.59 ms | PMTU 预热合并 ≤ `chunk_size + 35`，探测升至 `4096B` |
| 50ms | 54.46 ms（0） | 111.25 ms（0） | 165.18 ms | 4 MiB 公网 MTU：`12.08 MiB/s`（`0.51%` 重传）；16 MiB 单连弹性：`25.07 MiB/s`（`cwnd = 4.51 MiB`） |
| 100ms | 102.70 ms（1） | 218.30 ms（1） | 322.77 ms | 4 MiB 公网 MTU：`6.21 MiB/s`（10 次连测重传 `0.54%–4.36%`，中位 `0.66%`） |
| 200ms | 203.20 ms（3） | 431.11 ms（3） | 655.53 ms | 尾包丢失 TLP 恢复：`633.14 ms`（上限 `750 ms`） |
| 300ms | 302.77 ms（5） | 654.34 ms（5） | 962.28 ms | — |

## 4. 0 RTT 本地回环吞吐（参考，非主要验收）

`cargo bench --bench spate_bench -- "spate_throughput|spate_loss_throughput" --sample-size 10`（10 samples，Apple M1 Pro macOS release，无锁 `AtomicU64` xorshift64* 确定性丢包过滤）：

| 场景 | 传输量 | 中位耗时 | 吞吐量 (`MiB/s`) | 折合速率 (`Mbps`) |
| :--- | :--- | :--- | :--- | :--- |
| 无丢包基准 | 50 MiB | 37.63 ms | **1,328.8 MiB/s (`1.30 GiB/s`)** | ~10,631 Mbps |
| `0.1%` 丢包 | 10 MiB | 8.19 ms | **1,221.2 MiB/s (`1.19 GiB/s`)** | ~9,770 Mbps |
| `1%` 丢包 | 10 MiB | 8.45 ms | **1,183.4 MiB/s (`1.16 GiB/s`)** | ~9,468 Mbps |
| `5%` 丢包 | 10 MiB | 9.81 ms | **1,019.5 MiB/s (`1.00 GiB/s`)** | ~8,156 Mbps |
| `10%` 丢包 | 10 MiB | 11.93 ms | **838.3 MiB/s** | ~6,707 Mbps |
| `30%` 丢包 | 10 MiB | 14.36 ms | **696.2 MiB/s** | ~5,570 Mbps |
| `50%` 丢包 | 10 MiB | 15.89 ms | **629.4 MiB/s** | ~5,035 Mbps |
| `70%` 丢包 | 10 MiB | 20.35 ms | **491.4 MiB/s** | ~3,931 Mbps |

> 相比历史版本，30% / 50% / 70% 极端高丢包下吞吐显著提升（`398 → 696`、`278 → 629`、`41 → 491 MiB/s`；且 50%/70% 统一改为 `10 MiB` 消除小包建连占比失真）。

## 5. 每连接内存开销实测（`examples/inflight_mem_probe.rs`，64 连接，release）

通过独立子进程观测 RSS 增量（`base = 2.5 MiB`，64 条并发连接）：

| 场景 | 峰值 RSS | 总增量 | 每连接内存 |
| :--- | ---: | ---: | ---: |
| 空闲连接基线（`idle baseline`） | 5.5 MiB | 3.0 MiB | **0.05 MiB** |
| 默认配置正常实时收发（`default config live`） | 225.4 MiB | 222.8 MiB | **3.48 MiB** |
| 默认配置单向发送 1 流（`default send 1 stream`） | 242.3 MiB | 239.8 MiB | **3.75 MiB** |
| 默认配置单向发送 4 流（`default send 4 streams`） | 361.9 MiB | 359.4 MiB | **5.61 MiB** |
| 默认配置单向接收 1 流 / 4 流（`default recv`） | 138.3 / 138.5 MiB | 135.7 / 135.9 MiB | **2.12 MiB** |
| 黑洞在途限额 512 KiB / 2 MiB（`blackhole`） | 194.1 / 192.8 MiB | 191.5 / 190.2 MiB | **2.99 / 2.97 MiB** |

## 6. 测试套件与代码覆盖率

- **全量默认测试**：`cargo test --workspace --all-features` 共 **195 passed, 0 failed, 1 ignored**（另含 **3/3 doctest**）。
- **行覆盖率**：`cargo llvm-cov --fail-under-lines 80 --summary-only` 实测 **98.22%**（区域 `97.99%`、函数 `98.91%`）。

| 测试套件 | 用例数 | 默认运行 | 覆盖重点 |
| :--- | ---: | :--- | :--- |
| 单元测试（`src/`） | 71 | 是 | 协议编解码、重组缓冲、预算池分配/宽限期、可靠状态机、`AutoTuneWindow`、双栈绑定 |
| `tests/smoke_test.rs` | 2 | 是 | 基础收发与优雅关闭、非法配置与畸形包容错 |
| `tests/blackbox_functional_test.rs` | 10 | 是 | 双向半关闭、多流独立、统计与迁移、空闲超时、自定义分片与在途上限 |
| `tests/blackbox_boundary_test.rs` | 12 | 是 | 配置校验边界矩阵、协议极端字段与 2500 轮确定性 fuzz、缓冲重叠模型校验 |
| `tests/blackbox_concurrency_test.rs` | 6 | 是 | 多客户端多流并发、同 stream ID 竞态、并发 flush、连接上限与丢包并发 |
| `tests/blackbox_flow_control_test.rs` | 12 | 是 | 不读内存有界、丢弃流、多流与连接总窗口、共享收发池重平衡、accept 队列 |
| `tests/blackbox_rtt_test.rs` | 7 | 是 | 10–300ms RTT 回显/批量/流控、PMTU 预热、200ms TLP、公网 MTU 4 MiB、50ms 单连 16 MiB 弹性突破 |
| `tests/blackbox_elastic_budget_test.rs` | 10 | 是 | 单连 60% 封顶、多连均分与突发新连平滑收缩、收发双向快扩与折半衰减、慢读护栏、显式 `Some` 覆盖、200ms 高 RTT 稳定、竞争防陈旧目标瞬跳 |
| `tests/blackbox_dualstack_test.rs` | 14 | 是 | IPv4+IPv6 双栈绑定/回滚、`IPV6_V6ONLY`、跨族迁移、同 CID 并发首包、共享连接限额 |
| `tests/blackbox_brutal_test.rs` | 6 | 是 | PMTU 黑洞回退、极小窗口、配置 RTO、连续 TLP、淘汰 PN 延迟 ACK、超窗丢弃恢复 |
| `tests/blackbox_budget_brutal_test.rs` | 5 | 是 | 4 连接/4 流动态份额重平衡、关闭/drop 唤醒阻塞写、未知 CID 纯 ACK 过滤 |
| `tests/blackbox_lifecycle_test.rs` | 13 | 是 | `Endpoint`/`Connection` 关闭与 drop 传播、致命接收错误终止、迁移失败恢复、帧全变体往返 |
| `tests/blackbox_idle_timeout_test.rs` | 4 | 是 | 持续流量续期、畸形包不续期、连接间隔离、迁移后空闲关闭 |
| `tests/e2e_test.rs` + 6 个专项 `repro_*.rs` | 20 | 是 | 30%–70% 丢包+迁移 SHA-256、150ms WAN RTT 及 Issue #1/#2/#11/#23/#25 回归 |
| `tests/performance_stress_test.rs` | 1 | `#[ignore]` | 100s 限时 64B 回显阶梯压测（1→4→16→64→128→1 并发，完整说明见 [blackbox-testing.md](blackbox-testing.md)） |

## 7. 复现命令

```bash
# 全量测试（含所有默认黑盒与回归测试）与覆盖率检查
cargo test --workspace --all-features
cargo test --doc --all-features
cargo llvm-cov --fail-under-lines 80 --summary-only

# 带 RTT 黑盒测试（10–300ms）与动态弹性扩缩容黑盒测试
cargo test --test blackbox_rtt_test -- --nocapture
cargo test --test blackbox_elastic_budget_test -- --nocapture

# Criterion 基准：16 MiB 公网 MTU 大载荷（10–300ms）、短流 RTT、0 RTT 吞吐与丢包
cargo bench --bench spate_bench -- "spate_rtt_large_throughput" --sample-size 10
cargo bench --bench spate_bench -- "spate_rtt" --sample-size 10
cargo bench --bench spate_bench -- "spate_throughput|spate_loss_throughput" --sample-size 10

# 每连接内存探针（release，独立子进程测量 RSS；支持 PROBE_CONNS / PROBE_FILTER）
cargo run --release --example inflight_mem_probe

# 限时阶梯压力测试（约 100 秒，需显式开启）
cargo test --test performance_stress_test -- --ignored --nocapture --test-threads=1
```
