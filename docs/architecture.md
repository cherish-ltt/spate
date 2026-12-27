# 核心架构与机制

Spate 采用 **多 Socket 独立接收 + 中央无锁解复用器 + Per-Connection Actor 模型**，所有连接状态与流重组均在各自独立的 Tokio Task 内部闭环处理，热路径上不存在跨连接锁竞争。

## 1. 整体数据流

- **UDP Demultiplexer (`src/endpoint.rs`)**：
  - `Endpoint` 最多持有 1 个 IPv4 与 1 个 IPv6 `UdpSocket`（总数至少 1 个）。IPv6 socket 在 `bind` 前通过 `socket2` 显式设置 `IPV6_V6ONLY=1`；双栈端口 `0` 自动协调为同一端口，第二族 `AddrInUse` 时最多重试 5 次（含首次），其他错误直接整体回滚并保留原始 `io::ErrorKind`。
  - 每个监听 socket 由独立接收任务/事件循环持续读取，使用 `RxSlab`（`BytesMut` Slab + 独立批量接收 scratch）接收数据报，每次唤醒通过 `drain_slab_burst` 调用 `src/udp_batch.rs` 的跨平台批量接收接口（macOS/BSD `recvmsg_x`、Linux/Android `recvmmsg`、其他平台单包回退，`UDP_RX_BATCH_MAX = 64`）批量排空最多 128 个就绪报文，紧凑拷贝入 slab 以避免小 MTU 下的固定 stride 内存放大，再由 `DemuxRouter` 按 `CID` 索引的 `pending_batches` 聚批路由（单连接满 `64` 包提前投递、轮末统一 `flush`），消除多连接交错到包时的逐包 channel 唤醒与锁竞争；两族接收互不饿死。
  - 客户端单对端首个 `connect()` 自动关联目标地址族对应的监听 socket 的 `UdpSocket::connect()`，收发走 `try_send` / `recv_buf` 快路径；`connected_peer` 与“是否已有入站”状态按监听 socket 独立维护，服务端保持无连接 `recv_buf_from` / `try_send_to` 以支持多客户端及连接迁移。`connect` 目标为 IPv4-mapped IPv6 地址时自动规范化为 IPv4；无匹配地址族监听返回 `AddrNotAvailable`。
  - `DemuxRouter` 独占连接表、`accept` 队列发送端与配置。`dispatch` 读取包头 8 字节 `CID` 作为唯一路由键，与监听地址和地址族无关。同一 CID 跨 socket 并发首次到达也只创建一个连接、只投递一次 `accept`。已有路由按 `PktBatch = Vec<InboundDatagram>` 聚合投递，不触发新连接计数。
  - 未知 `CID` 先经 `Packet::validate_scan` 排除畸形报文和纯 ACK，再检查 `max_connections` 并用 `try_reserve_owned` 非阻塞预留 `accept` 队列位置（容量 `max_accept_backlog`，默认 `1024`）。任一限额已满则 `connections_rejected` 加一；队列关闭不计为容量拒绝。只有预留成功才通过 `open_route` 创建路由和 Actor，在唤醒 `accept()` 前递增 `connections_accepted` 与 `accept_backlog`。应用取走连接只扣减 `accept_backlog`。`Endpoint::stats()` 同时提供路由数 `active_connections`。
- **Connection Actor (`src/connection/`)**：
  - `mod.rs` 仅声明私有子模块，重导出原有公开类型及供端点使用的 `ConnectionIngress` 和 `spawn_connection`。`handle.rs` 定义 `Connection`、`ConnectionStats`、内部指标、命令与入站通道；`actor.rs` 负责 `spawn_connection`、连接状态和事件循环。`actor/recv.rs` 处理收包与路由更新，`actor/flow.rs` 管理流控与预算，`actor/send.rs` 调度流数据和重传，`actor/wire.rs` 组装报文并调用 UDP 发送接口。这些文件实现的是同一个 `ConnectionActor`，不增加任务或通道。
  - `reliability.rs` 维护 `ReliabilityState` 的在途包、ACK、RACK-TLP 丢包检测、Spurious Loss 检测与 $O(k)$ 退役索引；`bbr.rs` 实现 BBRv2 带宽-延迟积拥塞控制与 Delivery Rate 估算器；`pacer.rs`、`auto_tune.rs`、`pmtu.rs`、`fec.rs` 分别维护统一 `BytePacer` 速率管线、弹性窗口、DF 位 + `Frame::PmtuProbe` 路径 MTU 探测与可选有界系统码 XOR FEC。`Connection`、`ConnectionStats`、`CloseInfo` 同时从 `spate_udp::connection` 和 crate 根导出，`ReliabilityState` 从 `spate_udp::connection` 导出。
  - **关闭通知**：`handle.rs` 中的共享 `ConnectionMetrics` 用 `OnceLock<CloseInfo>` 保存首次原因，`closed()` 在检查原因前先订阅 `Notify`，避免错过广播。Actor 退出时由 `terminate_actor` 统一释放预算、结束流和唤醒等待者；正常退出后的 `Drop` 不覆盖原因。`run_demux` 若因接收错误退出，先把 `io::ErrorKind` 记入端点各路由共享的 `OnceLock`，再释放路由，Actor 据此区分传输错误与正常端点关闭。
  - 每个 Actor 独享上述状态、`FxHashMap<u64, StreamState>`、`send_buf` 编码缓冲区、可复用的帧 `Vec` 对象池及最近活跃时间戳 `last_activity`；ACK 流额度释放、接收窗口通告、流丢弃与发送限额更新均复用 actor 内临时缓冲或脏标记合并，避免每 ACK/每读取分配与全流扫描。
  - 连接记录最近一次收到报文的 ingress socket 与对应 `connected` 状态，回包始终通过该 socket 发出以保证源地址与协议族正确；跨监听地址（含 IPv4/IPv6 之间）迁移时同步更新 `peer_addr` 与 ingress socket。`Connection::migrate` / `migrate_socket` 继续使用连接自有 socket（`own_socket`），不受 Endpoint 监听集合限制。
  - 通过 `tokio::select!` 统一驱动批量收包（单轮最多 128 包 + 循环前 `pkt_rx` pre-drain）、迁移套接字直收（`own_socket` 直接在 Actor 内读取新 `UdpSocket`，无需额外转发任务）、BBRv2 与统一 `BytePacer`（`PACING_MAX_BURST_BYTES = 256 KiB`）约束下的高优先级重传排空（`drain_retx_queue`，单批最多 64 包）与批量流发射（`drain_ready_streams_batched` + `send_batch_wire`，`UDP_TX_BATCH_MAX = 64`，经 `src/udp_batch.rs` 的 `sendmsg_x` / `sendmmsg` 批量发送，支持 `outbound_filter` 批量过滤）、控制命令、流写入、延迟 ACK 定时器与惰性动态最早过期 `loss_timer`。
  - 接收路径对单帧 `Frame::Stream` 走单遍零重扫直通快路径并零拷贝切片，与乱序路径统一执行单流/连接接收窗口校验（超窗丢弃且不回 ACK）；连接内复用 `tx_batch`、`merge_slab`、`eof_scratch` 及帧 `Vec` 对象池，避免高频收发与合包分配，收发指标按批累加提交 `ConnectionMetrics`。
  - `Connection::stats()` 独立读取原子字段。`inflight_bytes` 与 `min_rtt_us` 复用 `ReliabilityState`，随收发及丢包恢复批次发布；只发送可靠控制帧时也更新在途字节。`active_streams` 在流表插入和移除时取表长，`pmtu_chunk_size` 在初始化、探测确认升档和迁移重置时更新，`spurious_retransmissions` 在迟到 ACK 确认假重传时累加，`fec_parity_sent` / `fec_recovered` 在开启 FEC 时累计更新。连接关闭后，快照将活跃流和在途字节显示为零。
  - **流控与全局弹性预算**：每流维护 `recv_end`、`bytes_read`、`adv_read`、`sent_max_stream_data`，每连接维护 `conn_bytes_recvd`、`conn_bytes_read`、`conn_adv_read`、`sent_max_data` 与当前动态窗口 `recv_conn_window`。全局共享预算池（`src/budget.rs`，无独立协调任务：原子活跃连接计数 + `watch` 快照广播）按 `global_buffer_bytes * send_budget_ratio / 100` 拆分发送池与接收池，采用 **Light/Heavy 两级防饥饿池核算**（`ActivityTier { Idle, Light, Heavy }`、`LIGHT_CONN_RESERVE_BYTES = 256 KiB`：当存在 Heavy 连接且均分额度落在 `(256 KiB, 2 MiB)` 区间时，Light 连接预扣 `256 KiB`、Heavy 连接共享剩余大池；低并发 `>= 2 MiB` 或满载 `<= 256 KiB` 时自动退化为全员均分，总预算严格 `<= global_buffer_bytes`），单连接受 `single_conn_budget_ratio`（默认 `60%`）封顶留出突发热备（同时尊重可选 `max_send_buffer_bytes` / `max_conn_recv_bytes` 显式硬封顶，保底 `64 KiB`）。收发两侧均内置 `AutoTuneWindow`（`2 MiB` 起步，单 RTT 采样窗 `>= 0.50 × eff` 触发快扩至动态池份额，`< 0.20 × target` 且低利用连续 2 秒温和折半回落并附带 `2 × sample_window.max(200ms)` 冷却期，形成 `[0.20, 0.25)` 滞回死区消除稳态极限环震荡；`srtt == None` 时采样窗下限 `100ms`；丢弃流回收与重传字节均不计入有效进度以防虚胖）；在途拥塞窗口上限在 `max_inflight_bytes = None` 时跟随连接当前动态发送限额自动联动。接收端在收到有效流数据时即记录 `recv_activity_seen` 并在控制帧刷新前同步预算活跃态，通告增量阈值采用 `(window / 8).min(prev_span / 4).max(1)` 并结合半窗消费触发更新，消除 `[16 KiB, 64 KiB)` 扩窗死锁区（同时保持默认 `INITIAL_PEER_CONN_WINDOW` / `INITIAL_PEER_STREAM_WINDOW = 64 KiB` 不变）；发送端仅在 `blocked_send_streams.is_empty()` 时才标记 BBR `app_limited`，避免流控受限污染带宽估计。失活合并宽限期随 `srtt` 自适应（`clamp(10ms, 1.5s, 2 × srtt)`），消除高 RTT 下接收端快读导致的假空闲窗口震荡。连接内每流窗口/发送预算按活跃流数均分（单条活跃流独享 `100%`），超窗帧丢弃且不回 ACK。
- **Stream Multiplexer (`src/stream.rs`)**：
  - `Stream` 持有 `RecvStream`（`AsyncRead`）与 `SendStream`（`AsyncWrite`），未拆分时直接转发给对应半部。`Stream::into_split(self)` 按读、写顺序移出二者，可分别交给独立任务；不复制数据、不新建通道或任务、不引入读写互斥锁。两半共用原有的 `Arc<StreamShared>`，`stream_id()` 相同；每个方向只有一个所有者，不支持克隆或 `reunite`。
  - 读半部独占 `rx` 和未读完的 `read_buf`，支持单次 `poll_read` 合并多分片，通过 `read_credits` 原子累计归还接收窗口。写半部独占 `write_tx`、等待状态、写 slab 和结束标记；拆分不重置已读位置、背压或已提交的 FIN。
  - 发送侧使用 `256 KiB` 写分块（`<= 2048B` 小写复用 `16 KiB` 写 slab，大块按实际写入大小按需分配，不再为活跃写流固定预分配至少 512 KiB），写命令通道容量 `WRITE_CHANNEL_CAPACITY = 64` 并在首写时即激活发送预算，通过 `write_tx.try_reserve()` 走无 `Arc` 克隆快路径，在发送时按当前 `PmtuState` 实际切片并由 `ConnectionActor` 复用 `merge_slab` 按流队列动态合并或拆片。连接与每流发送预算由可动态改限额的 `ByteBudget`（原子已用/限额 + `Notify`）控制：连接预算按活跃发送连接均分发送池并 clamp 到 `[64 KiB, max_send_buffer_bytes]`；每流上限按连接当前限额 / 活跃发送流数均分（保底 `min(16 KiB, conn_limit)`）；流活跃状态通过共享 `SendActivityTracker` 在预算从 0 变为已用/归零时同步维护，避免异步命令延迟造成份额过配。写入块长度按 `min(buf, write_block_size, stream_remaining, conn_remaining)` 动态裁剪，预算不足时等待限额/释放变化后重试；限额下调不会丢弃已接受数据，仅阻塞后续写入直到已用额度降到新上限以下。按“已接受但尚未确认的应用字节”计账，`SendBudget::record_ack` 支持非连续 SACK 区间首次确认时即精确去重释放预算（以 `acked_bytes <= written_end` 严格约束不超额释放，`StopSending` / `orphan_budgets` 仅释放剩余未确认字节），彻底解除高 RTT 随机丢包下的发送侧队头阻塞，重传不重复扣减/归还。
  - 丢弃 `RecvStream` 只停止接收：释放本地读缓冲，通知 Actor 清空重组缓存、归还未读额度并发送可靠 `StopSending`，不关闭本端发送预算。对端收到后释放待发预算，后续写入、刷新和结束返回 `BrokenPipe`，仍可接收反向数据。
  - `SendStream::finish()` 与 `shutdown()` 都提交一次 FIN，不等待网络确认。丢弃写半部时，若尚未结束则沿用同一命令通道补发 FIN；若通道已满，Actor 在观察到补发请求后先排空已提交的写命令，再排入 FIN，避免截断。未提交的写入不占用预算；已提交的字节仍由 ACK 或对端停止发送通知结算。
  - 若对端先丢弃读半部、再写入第一批数据，`StopSending` 可能早于首个 `Stream` 帧。Actor 只暂存对应 ID，不提前触发 `accept_stream()`；建流时应用停止状态。暂存数量受 `max_concurrent_streams` 限制，超限的新请求不回 ACK，等待重传。
  - 丢弃整个 `Stream` 等同于丢弃两个半部。接收完成（EOF 或主动停止）且发送完成（FIN 已发出或对端要求停止）后，Actor 回收 `max_concurrent_streams` 槽位；已交给应用的未读字节仍占接收额度，直到读出或丢弃读半部。
  - 停止接收后，迟到的在途帧不再交付，但对端已扣减连接信用。Actor 按最高偏移只结算新增部分，同时推进连接累计接收和已读字节，不改动其他流的未读量。退役 ID 记录附带一个 `u64` 偏移，避免重传重复归还或下一条流因信用耗尽而阻塞，不保留已丢弃的数据。以上均复用现有帧，不改变线协议。
  - 接收侧 `StreamRecvBuffer` 使用 `BTreeMap<u64, Bytes>` 零拷贝存储乱序分片（按 `pop_first` 连续弹出），不再设置独立乱序配额，由单流/连接接收窗口统一约束。

## 2. 可靠性与恢复机制 (`ReliabilityState`、`BbrState` 与 `PmtuState`)

1. **在途跟踪与 $O(k)$ 组联动退役**：`inflight_packets` 按严格单调 `PN` 记录发送时间、线上字节数、BBR 递交率快照（`SendMeta`）和帧列表，仅跟踪包含 ack-eliciting 帧（`Stream`、可靠控制帧 `MaxStreamData`/`MaxData`/`StopSending` 及独立 `PmtuProbe`）的包；`WindowProbe`、`Ack`、`ConnectionClose`、`FecParity` 不纳入。通过 `group_members` / `group_aliases` 反向索引与有界 `BTreeMap` `retx_aliases` 实现 $O(k)$ 组联动退役，彻底消除全表扫描。重传包发往线缆前始终通过 `reassign_inflight_pn` 分配全新单调 `PN`，杜绝旧包迟到 ACK 污染 `min_rtt`。
2. **混合 Range + 128-bit Bitmap 非破坏性 ACK 与 RFC 9002 去噪 RTT**：
   - 接收端维护零堆分配 1024-bit 滑动窗口 `RecvPnWindow`，输出无符号规范 LEB128 编码的混合 Range + 可选 128-bit Bitmap `Frame::Ack` 及显式 `ack_delay_us` 与 `truncated` 标志，支持跨批非破坏性重报，发送端对截断边界外包实施丢包误判保护；
   - 严格遵循 RFC 9002 §5.3：仅当 `largest_acked` 本身首次被确认时计算 `raw_rtt`，并扣除 `ack_delay_us`（下界为 `min_rtt`）更新 `srtt`/`rttvar`，绝不回退使用历史旧包。
3. **RACK-TLP、Spurious Loss 自适应乱序与重传 Pacing 化**：
   - 结合包序阈值与时间阈值（`next_loss_time`）检测丢包，移除盲目多副本复制；`pto_timeout` 按 `srtt + max(4*rttvar, 1ms) + ack_delay` 与 `1 << pto_backoff.min(6)` 真正指数退避，PTO 仅发最早 1–2 个探针；
   - 记录近期快速重传原 PN，收到迟到 ACK 判定为 Spurious Loss 时恢复误降窗口、衰减 `loss_ewma` 并动态放宽 `pkt_thresh`（`3→12`）与 `reo_wnd`（`srtt/8 → srtt/2`）；
   - 丢包重传进入高优先级 `retx_queue`，优先于新数据并经统一 `BytePacer` 平滑发送（PTO/TLP 保留 1–2 包有界豁免）。
4. **BBRv2 拥塞控制与统一 `BytePacer`**：`src/connection/bbr.rs` 通过 3 槽窗口最大值滤波估算瓶颈带宽 `max_bw` 与 `min_rtt`，驱动 `Startup → Drain → ProbeBw(Cruise/Refill/Up/Down) → ProbeRtt` 状态机：深队列非拥塞随机丢包下施加有界 `1 / (1 - p)`（封顶 `1.35x`）发送率补偿防止带宽萎缩；观测到队列抬升或单轮高尾丢率（`< 1×BDP` 浅队列瓶颈 `shallow_bounded`）时，以真实交付字节收敛 `inflight_hi` 与 `pacing_rate`、关闭超发补偿并配合 `Cruise` 因果弹性自愈校验防误锁。`BytePacer` 优先采用 BBRv2 `pacing_rate_bps`，突发额度动态适配 `(rate * 4ms).clamp(16 KiB, 256 KiB)`。
5. **DF 位隔离 + 独立 `Frame::PmtuProbe` DPLPMTUD (`PmtuState`)**：UDP Socket 自动启用 DF 位（`IP_PMTUDISC_DO` / `IP_DONTFRAG`），仅使用独立非业务 `Frame::PmtuProbe` 按公网与巨帧阶梯试探 `1437B`（IPv6/隧道兜底 `1417B`）→ `4096B` → `9181B`（遇 `EMSGSIZE` 或超时耗尽以 `failed_ceiling` 收敛，稳固保持已确认档位且零回退，探测丢失感知 RACK 乱序窗口且不计入 `loss_ewma` 与拥塞降窗），连接迁移时自动重置。
6. **可选有界系统码 XOR FEC (`src/connection/fec.rs`)**：默认 `FecMode::Off`（零冗余、零额外内存）；显式配置 `Adaptive` / `TailOnly` 时按 `Frame::FecParity` 发出校验包，接收解码器硬封顶单连接 16 组 + 64 源包。
7. **空闲保活**：`keep_alive_interval` 默认关闭。开启后，Actor 仅在无可靠帧在途时把 `last_activity + interval` 加入 `loss_timer` 的候选时限，无额外任务或周期扫描。唤醒时重新检查活动和在途状态，空闲超时优先于保活。探测用 `emit_single_frame` 发送当前 `sent_max_data`，不触发窗口更新或本端续期；ACK 仍走正常的 RTT 采样与退役流程。
8. **`flush()` 语义**：`Connection::flush()` 等待全部已入队流数据及 FIN 被对端 ACK（而非仅写入本地 UDP 套接字），也会等待当前在途的可靠控制帧，包括保活；应用层连续发送多条消息时应先全部写入再统一调用 `flush()`。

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
