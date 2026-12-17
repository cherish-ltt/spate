# 核心架构与机制

Spate 采用 **单 Socket 无锁解复用器 + Per-Connection Actor 模型**，所有连接状态与流重组均在各自独立的 Tokio Task 内部闭环处理，热路径上不存在跨连接锁竞争。

## 1. 整体数据流

- **UDP Demultiplexer (`src/endpoint.rs`)**：
  - `Endpoint` 持有单个 `UdpSocket`，在事件循环内使用 256 KiB `BytesMut` Slab 接收数据报，每次唤醒通过 `drain_slab_burst` 批量排空最多 64 个就绪报文。
  - 客户端单对端首个 `connect()` 自动关联底层 `UdpSocket::connect()`，收发走 `try_send` / `recv_buf` 快路径；服务端保持无连接 `recv_buf_from` / `try_send_to` 以支持多客户端及连接迁移。
  - 在 `DemuxRouter::dispatch` 内仅读取包头 8 字节 `CID` 与做无堆分配的 `Packet::validate_bytes` 边界检查，按 `CID` 将同批数据报聚合为 `PktBatch = Vec<(SocketAddr, Bytes)>` 投递，未知 `CID` 通过共享的 `open_route` 在未超出 `max_connections` 时创建服务端 `ConnectionActor` 并推入 `accept()` 队列。
- **Connection Actor (`src/connection.rs`)**：
  - 独享 `ReliabilityState`、`PmtuState`、`HashMap<u64, StreamState>`、统一 `emit_packet` 编码缓冲区 `send_buf` 与最近活跃时间戳 `last_activity`。
  - 通过 `tokio::select!` 统一驱动批量收包（单轮最多 128 包）、16 包突发预算的流发射 (`drain_ready_streams`)、控制命令、流写入（受 `cwnd` 背压控制）、延迟 ACK 定时器与惰性动态最早过期 `loss_timer`。
  - 接收路径直接在切片上逐帧解码（`Frame::Ack` 小于等于 128 个 PN 时使用栈数组），避免中间 `Vec<Frame>` 分配；顺序流数据通过 `StreamRecvBuffer::try_deliver_in_order` 零缓冲直推应用通道。
- **Stream Multiplexer (`src/stream.rs`)**：
  - 对上层暴露实现 `AsyncRead` / `AsyncWrite` 的 `Stream` 句柄，支持单次 `poll_read` 多分片合并读出。
  - 发送侧使用 `64 KiB` 写分块（按 `4x`  slab 容量预分配），通过 `write_tx.try_reserve()` 走无 `Arc` 克隆快路径，在发送时按当前 `PmtuState` 实际切片并由 `ConnectionActor` 按流队列动态合并或拆片。
  - 接收侧 `StreamRecvBuffer` 使用 `BTreeMap<u64, Bytes>` 零拷贝存储乱序分片（按 `pop_first` 连续弹出），通过 `insert_tracked` 在 OOO 配额超限时拒绝对丢弃包回传 ACK。

## 2. 可靠性与恢复机制 (`ReliabilityState` 与 `PmtuState`)

1. **在途跟踪与组联动确认**：`inflight_packets: BTreeMap<u64, (Instant, Vec<Frame>)>` 仅记录包含 `Frame::Stream` 的包；冗余发射的尾包与 PTO 副本通过单映射 `dup_group: HashMap<u64, u64>` 关联同一组 ID，任意副本获确认即联动退役整组，避免虚假重传与流量放大。
2. **`u128` 滑动窗口 ACK 与高丢包恢复**：
   - 使用 `pending_mask` / `received_mask`（`u128` 位图 + `pending_overflow` 溢出兜底）O(1) 记录收包与补齐历史 ACK；
   - 结合 `loss_ewma` 损耗跟踪与时间阈值（最低 `250 us`）及包序差快速重传，采用亚毫秒级 `pto_timeout`（已测 RTT 最低 `400 us` / 未测封顶 `3 ms`）与分级冗余发送，在非拥塞随机丢包下温和收敛 `cwnd`（保持 ≥ `3/4 max_cwnd`）。
3. **自适应 RTO**：基于 RFC 9002 EWMA 更新 `srtt` 与 `rttvar`，计算 `effective_rto`（范围 `[10ms, config.rto]`），超时后仅提取丢失包中的 `Frame::Stream` 赋予全新 `PN` 重发。
4. **2 阶段 DPLPMTUD (`PmtuState`)**：经过 `4` 次 ACK 预热后安全试探 `4096 → 9181` 字节载荷（支持巨帧回环）；低丢包最多 8 次、高丢包非拥塞场景允许最多 32 次探测，失败则按基础 `max_chunk_size` 拆片回退，连接迁移时自动重置。

## 3. 连接迁移时序

```mermaid
sequenceDiagram
    participant C as Client ("CID = 1001")
    participant S as Server Endpoint ("UDP Demux")
    participant A as Server ConnectionActor

    C->>S: Packet(PN=1, Stream) from 127.0.0.1:50001
    S->>A: Route CID=1001, peer=50001
    A-->>C: Packet(PN=1, Ack=1) to 127.0.0.1:50001

    Note over C: Client calls migrate_socket() -> new port 50002
    C->>S: Packet(PN=2, Stream) from 127.0.0.1:50002
    S->>A: Forward (127.0.0.1:50002, Packet)
    Note over A: Detect src_addr != peer_addr, update peer_addr=50002
    A-->>C: Packet(PN=2, Ack=2) to 127.0.0.1:50002
```

检测到客户端地址迁移后，服务端除更新 `peer_addr` 外还会自动重置 DPLPMTUD 探测状态，重新从安全基础块起步。
