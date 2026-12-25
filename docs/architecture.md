# 核心架构与机制

Spate 采用 **多 Socket 独立接收 + 中央无锁解复用器 + Per-Connection Actor 模型**，所有连接状态与流重组均在各自独立的 Tokio Task 内部闭环处理，热路径上不存在跨连接锁竞争。

## 1. 整体数据流

- **UDP Demultiplexer (`src/endpoint.rs`)**：
  - `Endpoint` 最多持有 1 个 IPv4 与 1 个 IPv6 `UdpSocket`（总数至少 1 个）。IPv6 socket 在 `bind` 前通过 `socket2` 显式设置 `IPV6_V6ONLY=1`；双栈端口 `0` 自动协调为同一端口，第二族 `AddrInUse` 时最多重试 5 次（含首次），其他错误直接整体回滚并保留原始 `io::ErrorKind`。
  - 每个监听 socket 由独立接收任务/事件循环持续读取，使用 `RxSlab`（`BytesMut` Slab + 独立批量接收 scratch）接收数据报，每次唤醒通过 `drain_slab_burst` 调用 `src/udp_batch.rs` 的跨平台批量接收接口（macOS/BSD `recvmsg_x`、Linux/Android `recvmmsg`、其他平台单包回退）批量排空最多 64 个就绪报文，紧凑拷贝入 slab 以避免小 MTU 下的固定 stride 内存放大，再按 `CID` 聚合为 `PktBatch` 刷新投递；两族接收互不饿死。
  - 客户端单对端首个 `connect()` 自动关联目标地址族对应的监听 socket 的 `UdpSocket::connect()`，收发走 `try_send` / `recv_buf` 快路径；`connected_peer` 与“是否已有入站”状态按监听 socket 独立维护，服务端保持无连接 `recv_buf_from` / `try_send_to` 以支持多客户端及连接迁移。`connect` 目标为 IPv4-mapped IPv6 地址时自动规范化为 IPv4；无匹配地址族监听返回 `AddrNotAvailable`。
  - `DemuxRouter` 独占连接表、`accept` 队列发送端与配置。`dispatch` 读取包头 8 字节 `CID` 作为唯一路由键，与监听地址和地址族无关。同一 CID 跨 socket 并发首次到达也只创建一个连接、只投递一次 `accept`。已有路由按 `PktBatch = Vec<InboundDatagram>` 聚合投递，不触发新连接计数。
  - 未知 `CID` 先经 `Packet::validate_scan` 排除畸形报文和纯 ACK，再检查 `max_connections` 并用 `try_reserve_owned` 非阻塞预留 `accept` 队列位置（容量 `max_accept_backlog`，默认 `1024`）。任一限额已满则 `connections_rejected` 加一；队列关闭不计为容量拒绝。只有预留成功才通过 `open_route` 创建路由和 Actor，在唤醒 `accept()` 前递增 `connections_accepted` 与 `accept_backlog`。应用取走连接只扣减 `accept_backlog`。`Endpoint::stats()` 同时提供路由数 `active_connections`。
- **Connection Actor (`src/connection/`)**：
  - `mod.rs` 仅声明私有子模块，重导出原有公开类型及供端点使用的 `ConnectionIngress` 和 `spawn_connection`。`handle.rs` 定义 `Connection`、`ConnectionStats`、内部指标、命令与入站通道；`actor.rs` 负责 `spawn_connection`、连接状态和事件循环。`actor/recv.rs` 处理收包与路由更新，`actor/flow.rs` 管理流控与预算，`actor/send.rs` 调度流数据和重传，`actor/wire.rs` 组装报文并调用 UDP 发送接口。这些文件实现的是同一个 `ConnectionActor`，不增加任务或通道。
  - `reliability.rs` 维护 `ReliabilityState` 的在途包、ACK、拥塞窗口和丢包恢复；`pacer.rs`、`auto_tune.rs`、`pmtu.rs` 分别维护发送节奏、弹性窗口和路径 MTU 探测状态。`Connection`、`ConnectionStats`、`CloseInfo` 同时从 `spate_udp::connection` 和 crate 根导出，`ReliabilityState` 从 `spate_udp::connection` 导出。
  - **关闭通知**：`handle.rs` 中的共享 `ConnectionMetrics` 用 `OnceLock<CloseInfo>` 保存首次原因，`closed()` 在检查原因前先订阅 `Notify`，避免错过广播。Actor 退出时由 `terminate_actor` 统一释放预算、结束流和唤醒等待者；正常退出后的 `Drop` 不覆盖原因。`run_demux` 若因接收错误退出，先把 `io::ErrorKind` 记入端点各路由共享的 `OnceLock`，再释放路由，Actor 据此区分传输错误与正常端点关闭。
  - 每个 Actor 独享上述状态、`FxHashMap<u64, StreamState>`、`send_buf` 编码缓冲区、可复用的帧 `Vec` 对象池及最近活跃时间戳 `last_activity`；ACK 流额度释放、接收窗口通告、流丢弃与发送限额更新均复用 actor 内临时缓冲或脏标记合并，避免每 ACK/每读取分配与全流扫描。
  - 连接记录最近一次收到报文的 ingress socket 与对应 `connected` 状态，回包始终通过该 socket 发出以保证源地址与协议族正确；跨监听地址（含 IPv4/IPv6 之间）迁移时同步更新 `peer_addr` 与 ingress socket。`Connection::migrate` / `migrate_socket` 继续使用连接自有 socket（`own_socket`），不受 Endpoint 监听集合限制。
  - 通过 `tokio::select!` 统一驱动批量收包（单轮最多 128 包 + 循环前 `pkt_rx` pre-drain）、迁移套接字直收（`own_socket` 直接在 Actor 内读取新 `UdpSocket`，无需额外转发任务）、按字节拥塞窗口与 `BytePacer` 约束下的 32 包批量流发射（`drain_ready_streams_batched` + `send_batch_wire`，经 `src/udp_batch.rs` 的 `sendmsg_x` / `sendmmsg` 批量发送，支持 `outbound_filter` 批量过滤与重传批量发射 `send_retransmissions_batch`）、控制命令、流写入、延迟 ACK 定时器与惰性动态最早过期 `loss_timer`。
  - 接收路径对单帧 `Frame::Stream` 走单遍零重扫直通快路径并零拷贝切片，与乱序路径统一执行单流/连接接收窗口校验（超窗丢弃且不回 ACK）；连接内复用 `tx_batch`、`merge_slab`、`eof_scratch` 及帧 `Vec` 对象池，避免高频收发与合包分配，收发指标按批累加提交 `ConnectionMetrics`。
  - `Connection::stats()` 独立读取原子字段。`inflight_bytes` 与 `min_rtt_us` 复用 `ReliabilityState`，随收发及丢包恢复批次发布；只发送可靠控制帧时也更新在途字节。`active_streams` 在流表插入和移除时取表长，`pmtu_chunk_size` 在初始化、探测确认升档和迁移重置时更新。连接关闭后，快照将活跃流和在途字节显示为零。
  - **流控与全局弹性预算**：每流维护 `recv_end`、`bytes_read`、`adv_read`、`sent_max_stream_data`，每连接维护 `conn_bytes_recvd`、`conn_bytes_read`、`conn_adv_read`、`sent_max_data` 与当前动态窗口 `recv_conn_window`。全局共享预算池（`src/budget.rs`，无独立协调任务：原子活跃连接计数 + `watch` 快照广播）按 `global_buffer_bytes * send_budget_ratio / 100` 拆分发送池与接收池；多连接按活跃连接数满额均分，单连接受 `single_conn_budget_ratio`（默认 `60%`）封顶留出突发热备（同时尊重可选 `max_send_buffer_bytes` / `max_conn_recv_bytes` 显式硬封顶，保底 `64 KiB`）。收发两侧均内置 `AutoTuneWindow`（`2 MiB` 起步，单 RTT 内真实吞吐达当前窗口一半时事件驱动翻倍直冲动态池份额，每 1 秒采样连续 2 秒低于 `1/4` 时温和折半回落至 `2 MiB`）；在途拥塞窗口上限在 `max_inflight_bytes = None` 时跟随连接当前动态发送限额自动联动，同时在 `adaptive` 模式下加入真实在途利用率护栏防止无丢包慢链路虚胖 `cwnd`。失活合并宽限期随 `srtt` 自适应（`clamp(10ms, 1.5s, 2 × srtt)`），消除高 RTT 下接收端快读导致的假空闲窗口震荡。连接内每流窗口/发送预算按活跃流数均分（单条活跃流独享 `100%`），超窗帧丢弃且不回 ACK。
- **Stream Multiplexer (`src/stream.rs`)**：
  - `Stream` 持有 `RecvStream`（`AsyncRead`）与 `SendStream`（`AsyncWrite`），未拆分时直接转发给对应半部。`Stream::into_split(self)` 按读、写顺序移出二者，可分别交给独立任务；不复制数据、不新建通道或任务、不引入读写互斥锁。两半共用原有的 `Arc<StreamShared>`，`stream_id()` 相同；每个方向只有一个所有者，不支持克隆或 `reunite`。
  - 读半部独占 `rx` 和未读完的 `read_buf`，支持单次 `poll_read` 合并多分片，通过 `read_credits` 原子累计归还接收窗口。写半部独占 `write_tx`、等待状态、写 slab 和结束标记；拆分不重置已读位置、背压或已提交的 FIN。
  - 发送侧使用 `256 KiB` 写分块（`<= 2048B` 小写复用 `16 KiB` 写 slab，大块按实际写入大小按需分配，不再为活跃写流固定预分配至少 512 KiB），通过 `write_tx.try_reserve()` 走无 `Arc` 克隆快路径，在发送时按当前 `PmtuState` 实际切片并由 `ConnectionActor` 复用 `merge_slab` 按流队列动态合并或拆片。连接与每流发送预算由可动态改限额的 `ByteBudget`（原子已用/限额 + `Notify`）控制：连接预算按活跃发送连接均分发送池并 clamp 到 `[64 KiB, max_send_buffer_bytes]`；每流上限按连接当前限额 / 活跃发送流数均分（保底 `min(16 KiB, conn_limit)`）；流活跃状态通过共享 `SendActivityTracker` 在预算从 0 变为已用/归零时同步维护，避免异步命令延迟造成份额过配。写入块长度按 `min(buf, write_block_size, stream_remaining, conn_remaining)` 动态裁剪，预算不足时等待限额/释放变化后重试；限额下调不会丢弃已接受数据，仅阻塞后续写入直到已用额度降到新上限以下。按“已接受但尚未被连续确认的应用字节”计账，ACK 按流偏移合并推进连续确认位置后归还，重传与副本不重复扣减/归还。
  - 丢弃 `RecvStream` 只停止接收：释放本地读缓冲，通知 Actor 清空重组缓存、归还未读额度并发送可靠 `StopSending`，不关闭本端发送预算。对端收到后释放待发预算，后续写入、刷新和结束返回 `BrokenPipe`，仍可接收反向数据。
  - `SendStream::finish()` 与 `shutdown()` 都提交一次 FIN，不等待网络确认。丢弃写半部时，若尚未结束则沿用同一命令通道补发 FIN；若通道已满，Actor 在观察到补发请求后先排空已提交的写命令，再排入 FIN，避免截断。未提交的写入不占用预算；已提交的字节仍由 ACK 或对端停止发送通知结算。
  - 若对端先丢弃读半部、再写入第一批数据，`StopSending` 可能早于首个 `Stream` 帧。Actor 只暂存对应 ID，不提前触发 `accept_stream()`；建流时应用停止状态。暂存数量受 `max_concurrent_streams` 限制，超限的新请求不回 ACK，等待重传。
  - 丢弃整个 `Stream` 等同于丢弃两个半部。接收完成（EOF 或主动停止）且发送完成（FIN 已发出或对端要求停止）后，Actor 回收 `max_concurrent_streams` 槽位；已交给应用的未读字节仍占接收额度，直到读出或丢弃读半部。
  - 停止接收后，迟到的在途帧不再交付，但对端已扣减连接信用。Actor 按最高偏移只结算新增部分，同时推进连接累计接收和已读字节，不改动其他流的未读量。退役 ID 记录附带一个 `u64` 偏移，避免重传重复归还或下一条流因信用耗尽而阻塞，不保留已丢弃的数据。以上均复用现有帧，不改变线协议。
  - 接收侧 `StreamRecvBuffer` 使用 `BTreeMap<u64, Bytes>` 零拷贝存储乱序分片（按 `pop_first` 连续弹出），不再设置独立乱序配额，由单流/连接接收窗口统一约束。

## 2. 可靠性与恢复机制 (`ReliabilityState` 与 `PmtuState`)

1. **在途跟踪与组联动确认**：`inflight_packets: BTreeMap<u64, (Instant, usize, Vec<Frame>)>` 按包号记录发送时间、线上字节数和帧列表，仅跟踪包含 ack-eliciting 帧（`Stream` 与可靠控制帧 `MaxStreamData`/`MaxData`/`StopSending`）的包；`WindowProbe`、`Ack`、`ConnectionClose` 不纳入。冗余发射的尾包与副本通过单映射 `dup_group: FxHashMap<u64, u64>` 关联同一组 ID，任意副本获确认即联动退役整组，避免虚假重传与流量放大。可靠控制帧随包一起由 PTO/RTO 重发；流数据 ACK 按流偏移合并推进连续确认位置，用于归还发送缓冲预算。
2. **有序 ACK 队列与高丢包恢复**：
   - `pending_mask` 和 `recent_mask` 以最大已收包号为基准，用两个 `u128` 位图记录最近 128 个包号的待确认状态和冗余 ACK 历史。超出位图范围的待确认包号保存在有序的 `pending_overflow` 中；位图仅供内部管理，线上 ACK 仍逐个列出包号；
   - 结合 `loss_ewma` 损耗跟踪、时间阈值（最低 `250 us`）及包序差快速重传，采用紧凑型 `pto_timeout`（已测 RTT 下限 `300 us` / 未测 RTT 时尊重配置 `rto`（默认 `70 ms`）并按指数退避 / PTO 基数计入 `ack_delay` / 非拥塞 `loss_ewma > 400` 时保持 `shift = 0` 不倍增）与分级冗余发送（快重传 `1–2` 份、PTO 冗余上限放宽至 `16` 个过期包、尾包判定放宽至 `inflight_len <= 12` 最多 3 份副本），在非拥塞随机丢包下温和收敛 `cwnd`（保持 ≥ `3/4 max_cwnd`）。
3. **自适应 RTO 与 Tail Loss Probe**：基于 RFC 9002 EWMA 更新 `srtt` 与 `rttvar`，计算 `effective_rto`（范围 `[10ms, config.rto]`），超时后提取丢失包中的 `Frame::Stream` 和可靠控制帧，赋予全新 `PN` 重发；已测得 RTT 后在约 `2×RTT`（`srtt + 2×rttvar + ack_delay`）时提前补发最新在途尾包（保留原件并建立重复组，不推迟完整 PTO，不增加退避），缩短尾部丢包恢复时间。
4. **2 阶段 DPLPMTUD (`PmtuState`)**：经过 `2` 次 ACK 预热后安全试探 `4096 → 9181` 字节载荷（支持巨帧回环）；普通数据帧严格不超过当前 `pmtu.chunk_size`，只有发送队列凑满探测目标时才发送并登记探测包；低丢包最多 8 次、高丢包非拥塞场景允许最多 32 次探测，失败后按已确认包数指数退避，达到上限则终止并按基础 `max_chunk_size` 拆片回退，连接迁移时自动重置。
5. **空闲保活**：`keep_alive_interval` 默认关闭。开启后，Actor 仅在无可靠帧在途时把 `last_activity + interval` 加入 `loss_timer` 的候选时限，无额外任务或周期扫描。唤醒时重新检查活动和在途状态，空闲超时优先于保活。探测用 `emit_single_frame` 发送当前 `sent_max_data`，不触发窗口更新或本端续期；ACK 仍走正常的 RTT 采样与退役流程。
6. **`flush()` 语义**：`Connection::flush()` 等待全部已入队流数据及 FIN 被对端 ACK（而非仅写入本地 UDP 套接字），也会等待当前在途的可靠控制帧，包括保活；应用层连续发送多条消息时应先全部写入再统一调用 `flush()`。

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

检测到客户端地址迁移后，服务端除更新 `peer_addr` 外还会更新连接的 ingress socket（回包改由对应监听 socket 发出），并自动重置 DPLPMTUD 探测状态，重新从安全基础块起步。
