# 核心架构与机制

Slipstream 采用 **单 Socket 无锁解复用器 + Per-Connection Actor 模型**，所有连接状态与流重组均在各自独立的 Tokio Task 内部闭环处理，热路径上不存在跨连接锁竞争。

## 1. 整体数据流

- **UDP Demultiplexer (`src/endpoint.rs`)**：
  - `Endpoint` 持有单个 `UdpSocket`，在一个事件循环内使用 256 KiB `BytesMut` Slab 接收数据报，并在每次唤醒后通过 `try_recv_buf_from()` 批量排空最多 15 个就绪报文。
  - 通过 `Packet::decode_bytes(slab.split().freeze())` 零拷贝切分载荷，依据 `CID` 在任务独享的 `HashMap<u64, mpsc::Sender>` 中路由：
    - 已知 `CID`：通过 `try_send` 无阻塞投递给对应 `ConnectionActor`；
    - 未知 `CID`：在未超出 `max_connections` 限额时自动创建服务端 `ConnectionActor` 并推入 `accept()` 队列。
- **Connection Actor (`src/connection.rs`)**：
  - 独享 `ReliabilityState`、`HashMap<u64, StreamState>`、发送缓冲区 `send_buf` 与最近活跃时间戳 `last_activity`。
  - 通过 `tokio::select!` 统一驱动数据包接收、控制命令、流写入（受 `cwnd` 背压控制）、延迟 ACK 定时器与 5ms 周期自适应 RTO 检查。
- **Stream Multiplexer (`src/stream.rs`)**：
  - 对上层暴露实现 `AsyncRead` / `AsyncWrite` 的 `Stream` 句柄。
  - 发送侧使用 256 KiB `write_slab: BytesMut` 切分写入数据块，优先走无 `Arc` 克隆的 `write_tx.try_reserve()` 快路径。
  - 接收侧 `StreamRecvBuffer` 使用 `BTreeMap<u64, Vec<u8>>` 缓存乱序到达的数据分片，处理重复区间与部分重叠裁剪，仅将连续字节投递给上层应用。

## 2. 可靠性与恢复机制 (`ReliabilityState`)

1. **在途跟踪**：`inflight_packets: BTreeMap<u64, (Instant, Vec<Frame>)>` 仅记录包含 `Frame::Stream` 的包；纯 `Ack` 或 `ConnectionClose` 包不进入重传队列。
2. **乱序即时 ACK 与快速重传**：
   - 顺序包按 `ack_batch_threshold` / `ack_delay` 批量确认；
   - 检测到乱序或序号跳变时立即冲刷 ACK；发送端在包号差距达到 `fast_loss_threshold`（默认 3）时立即重传并每轮恢复期最多减半一次 `cwnd`。
3. **自适应 RTO**：基于 RFC 9002 EWMA 更新 `srtt` 与 `rttvar`，计算 `effective_rto`（范围 `[10ms, config.rto]`），超时后仅提取丢失包中的 `Frame::Stream` 赋予全新 `PN` 重发。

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
