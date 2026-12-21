# 核心架构与机制

Spate 采用 **单 Socket 无锁解复用器 + Per-Connection Actor 模型**，所有连接状态与流重组均在各自独立的 Tokio Task 内部闭环处理，热路径上不存在跨连接锁竞争。

## 1. 整体数据流

- **UDP Demultiplexer (`src/endpoint.rs`)**：
  - `Endpoint` 持有单个 `UdpSocket`，在事件循环内使用 `1 MiB` `BytesMut` Slab 接收数据报，每次唤醒通过 `drain_slab_burst` 批量排空最多 64 个就绪报文。
  - 客户端单对端首个 `connect()` 自动关联底层 `UdpSocket::connect()`，收发走 `try_send` / `recv_buf` 快路径；服务端保持无连接 `recv_buf_from` / `try_send_to` 以支持多客户端及连接迁移。
  - `DemuxRouter` 直接持有 socket、accept 通道与配置，在 `dispatch` 内仅读取包头 8 字节 `CID` 与做无堆分配的 `Packet::validate_bytes` 边界检查，按 `CID` 将同批数据报聚合为 `PktBatch = Vec<(SocketAddr, Bytes)>` 投递；未知 `CID` 通过 `open_route` 在未超出 `max_connections` 时创建服务端 `ConnectionActor` 并推入 `accept()` 队列。
- **Connection Actor (`src/connection.rs`)**：
  - 独享 `ReliabilityState`、`PmtuState`、`HashMap<u64, StreamState>`、统一 `send_buf` 编码缓冲区、可复用 `ack_scratch` 及最近活跃时间戳 `last_activity`。
  - 通过 `tokio::select!` 统一驱动批量收包（单轮最多 128 包 + 循环前 `pkt_rx` pre-drain）、迁移套接字直收（`own_socket` 直接在 Actor 内读取新 `UdpSocket`，无需额外转发任务）、`max_inflight_bytes`（默认 `2 MiB`，可配置）字节感知在途上限约束下的 32 包突发流发射（`drain_ready_streams`）、控制命令、流写入、延迟 ACK 定时器与惰性动态最早过期 `loss_timer`。
  - 接收路径对单帧 `Frame::Stream` 走单遍校验直通快路径并零拷贝切片（保留 OOO 配额超限拒发 ACK 背压）；`handle_ack_bytes` 独立为子 `async fn` 将 `[0u64; 128]`（1 KiB）栈数组与主流收包 Future 状态机隔离；纯 ACK 发包在无 `outbound_filter` 时复用 `ack_scratch` 零堆分配直写 `send_buf`，收发指标按批累加提交 `ConnectionMetrics`。
- **Stream Multiplexer (`src/stream.rs`)**：
  - 对上层暴露实现 `AsyncRead` / `AsyncWrite` 的 `Stream` 句柄，支持单次 `poll_read` 多分片合并读出。
  - 发送侧使用 `256 KiB` 写分块（按 `2x` slab 容量预分配，配合 `WRITE_CHANNEL_CAPACITY = 8` 保持 `2 MiB` 写入配额并减少 4 倍通道投递），通过 `write_tx.try_reserve()` 走无 `Arc` 克隆快路径，在发送时按当前 `PmtuState` 实际切片并由 `ConnectionActor` 按流队列动态合并或拆片。
  - 接收侧 `StreamRecvBuffer` 使用 `BTreeMap<u64, Bytes>` 零拷贝存储乱序分片（按 `pop_first` 连续弹出），通过 `insert_tracked` 在 OOO 配额超限时拒绝对丢弃包回传 ACK。

## 2. 可靠性与恢复机制 (`ReliabilityState` 与 `PmtuState`)

1. **在途跟踪与组联动确认**：`inflight_packets: BTreeMap<u64, (Instant, Vec<Frame>)>` 仅记录包含 `Frame::Stream` 的包；冗余发射的尾包与副本通过单映射 `dup_group: HashMap<u64, u64>` 关联同一组 ID，任意副本获确认即联动退役整组，避免虚假重传与流量放大。
2. **`u128` 滑动窗口 ACK 与高丢包恢复**：
   - 使用 `pending_mask` / `received_mask`（`u128` 位图 + `pending_overflow` 溢出兜底）O(1) 记录收包与补齐历史 ACK；
   - 结合 `loss_ewma` 损耗跟踪、时间阈值（最低 `250 us`）及包序差快速重传，采用紧凑型 `pto_timeout`（已测 RTT 下限 `300 us` / 未测 RTT 时尊重配置 `rto`（默认 `70 ms`）并按指数退避 / PTO 基数计入 `ack_delay` / 非拥塞 `loss_ewma > 400` 时保持 `shift = 0` 不倍增）与分级冗余发送（快重传 `1–2` 份、PTO 冗余上限放宽至 `16` 个过期包、尾包判定放宽至 `inflight_len <= 12` 最多 3 份副本），在非拥塞随机丢包下温和收敛 `cwnd`（保持 ≥ `3/4 max_cwnd`）。
3. **自适应 RTO 与 Tail Loss Probe**：基于 RFC 9002 EWMA 更新 `srtt` 与 `rttvar`，计算 `effective_rto`（范围 `[10ms, config.rto]`），超时后仅提取丢失包中的 `Frame::Stream` 赋予全新 `PN` 重发；已测得 RTT 后在约 `2×RTT`（`srtt + 2×rttvar + ack_delay`）时提前补发最新在途尾包（保留原件并建立重复组，不推迟完整 PTO，不增加退避），缩短尾部丢包恢复时间。
4. **2 阶段 DPLPMTUD (`PmtuState`)**：经过 `2` 次 ACK 预热后安全试探 `4096 → 9181` 字节载荷（支持巨帧回环）；普通数据帧严格不超过当前 `pmtu.chunk_size`，只有发送队列凑满探测目标时才发送并登记探测包；低丢包最多 8 次、高丢包非拥塞场景允许最多 32 次探测，失败后按已确认包数指数退避，达到上限则终止并按基础 `max_chunk_size` 拆片回退，连接迁移时自动重置。
5. **`flush()` 语义**：`Connection::flush()` 等待全部已入队流数据及 FIN 被对端 ACK（而非仅写入本地 UDP 套接字）；应用层连续发送多条消息时应先全部写入再统一调用 `flush()`。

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
