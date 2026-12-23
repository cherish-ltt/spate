# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.2.2026122208`。

## 变更记录

- **测试**：修复 `tests/blackbox_budget_brutal_test.rs::budget_brutal_multi_stream_send_shares_rebalance` 在 Linux CI 的 10 秒超时抖动：测试发送预算收敛到 64 KiB，避免 PTO 重传突发超过 Linux 默认 UDP 接收缓冲；固定测试用 cwnd 为 2048 并关闭 `fast_loss_threshold`，避免选择性 ACK 触发拥塞窗口收缩后阻塞释放流；对端任务主动让出调度并补充超时诊断。本地连续 2000 次通过，`cargo test --workspace --all-features`（177 passed, 1 ignored）、fmt、Clippy 与 main CI 均通过（commit `d1e6b37`）。
- **性能与重构**：完成出站零拷贝聚集发送与多流 MTU 打包、Endpoint 单跳无锁分用与自适应收包 Slab、`u128` 寄存器位图 ACK 与批次合并快重传、同步原语内聚及零分配入站扫描重构（未修改任何默认配置参数）：
  - 出站路径采用 `SockRef::send_vectored` / `send_to_vectored` 零拷贝聚集发送、按需 `1 KiB` 小包写 slab、多流 `Frame::Stream` 单数据报聚合与多控制帧尾部捎带，修复流提前 `drop` 时的 FIFO FIN 竞态（commits `67ff10e`, `1cf1680`, `9c11e79`）。
  - 接收路径合并 `run_socket_recv` 与 `run_demux` 为单跳无锁任务，引入 `64 KiB -> 256 KiB` 自适应收包 Slab、有界 `BatchPool` 与轻量 `socket_idx` 索引，消除中间通道与逐包 `Arc<UdpSocket>` 克隆（commits `d3ba009`, `b980508`）。
  - 可靠性状态机以 `recent_mask: u128` + `pending_mask: u128` 替代双端队列与待发 `Vec<u64>`，合并单批次多 `Frame::Ack` 的快重传扫描（commits `0b3bdba`, `cec2cf3`）。
  - 内聚 `ConnFlowShared` 与 `StreamShared` 并内嵌 `SendBudget`（补充 `actor_orphan_budget_releases_on_late_ack` 单测，总计 `178 passed, 1 ignored`），引入零分配 `Packet::validate_scan` 统一首包过滤与入站扫描，统一 `Frame::put_control_wire` 控制帧编码并精简冗余包装，生产有效代码由 `4,082` 行净降至 `4,073` 行，行覆盖率 `98.21%`；同配置下 128 流 RPC 吞吐提升 `3.22x`（`59.3k -> 191.0k ops/s`，分配 `-74.4%`），10–700ms RTT 128 流多路复用延迟降低 `2.0x–3.2x`，64 连接 4 流发送每连接内存由 `4.71 MiB` 降至 `4.02 MiB`（commits `b85ee28`, `0518d2d`, `c5cd451`）。
