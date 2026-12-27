# 协议格式与 QUIC 对照说明

Spate 采用大端序定长包头 + TLV（Type-Length-Value）帧结构，完全基于 `bytes`（`Bytes` / `BytesMut`）手工编解码，避免宏派生序列化引入的拷贝与内存开销。

## 1. Packet 格式

每个 UDP 数据报承载一个 `Packet`，由固定 16 字节包头与一个或多个 `Frame` 组成：

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Connection ID (64)                     |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Packet Number (64)                     |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           Frames (*)                        ...
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

- `CID (u64)`：连接唯一标识，用于无锁解复用路由及跨端口/网络迁移。
- `PN (u64)`：单调递增包序号（从 `1` 开始），**重传时绝对不复用旧 `PN`**，从而彻底消除重传二义性（Retransmission Ambiguity）。

## 2. Frame 定义

| Type ID | 帧名称 | 字段结构（大端序） | 用途 |
| :--- | :--- | :--- | :--- |
| `0x01` | `Stream` | `stream_id(u64)` + `offset(u64)` + `length(u16)` + `data([u8; length])` | 承载流数据；`length == 0` 表示对应 `offset` 的 `FIN` 结束标记 |
| `0x02` | `Ack` | 无符号规范 LEB128：`largest_acked` + `ack_delay_us` + `first_range` + `AckRange[]` + 可选 128-bit `bitmap` + `truncated` | 混合 Range + 128-bit Bitmap 非破坏性确认与显式 ACK 延迟通告（接收端 1024-bit 滑动窗口 `RecvPnWindow`） |
| `0x03` | `ConnectionClose` | `error_code(u16)` + `reason_len(u16)` + `reason([u8; reason_len])` | 终止连接并附带错误码与原始诊断字节；为装入单个 UDP 数据报，`Connection::close` 限制 `reason.len() <= MAX_CLOSE_REASON_LEN`（`9195` 字节 = `9216 - 16 - 5`），超限返回 `InvalidInput` |
| `0x04` | `MaxStreamData` | `stream_id(u64)` + `max_offset(u64)` | 可靠控制帧：通告单流接收窗口上限（绝对字节偏移），仅接受单调增大值；需 ACK 并由 PTO/RTO 重发 |
| `0x05` | `MaxData` | `max_offset(u64)` | 可靠控制帧：通告连接级接收窗口上限（绝对字节偏移），仅接受单调增大值；需 ACK 并由 PTO/RTO 重发 |
| `0x06` | `StopSending` | `stream_id(u64)` | 可靠控制帧：通知对端停止向该流发送数据；需 ACK 并由 PTO/RTO 重发 |
| `0x07` | `WindowProbe` | `stream_id(u64)` | 不可靠探测帧：请求对端回复当前流/连接接收窗口上限（以可靠控制帧回复）；不触发 ACK，不纳入重传 |
| `0x08` | `PmtuProbe` | `padding_len(u16)` + `zeros([0u8; padding_len])` | 独立 DPLPMTUD 探测帧（触发 ACK，不携带业务数据、不占用流控信用） |
| `0x09` | `FecParity` | `base_pn(u64)` + `group_k(u8)` + `stream_id(u64)` + `xor_offset(u64)` + `xor_len(u16)` + `parity_len(u16)` + `parity_data([u8; parity_len])` | 可选系统码 XOR FEC 校验帧（覆盖连续 `group_k` 个单流源包）；不触发 ACK、不重传，默认关闭（`EndpointConfig::fec_mode = FecMode::Off`） |

解码器 `Packet::decode_bytes` 对截断包头、未知帧类型、非规范 LEB128 编码、载荷长度与 ACK 范围越界均进行显式边界检查，安全返回 `Err(ProtocolError)`，绝不 panic。

### 2.1 ACK 触发与可靠控制帧语义

- 触发 ACK 的帧（ack-eliciting）：`Stream`、可靠控制帧 `MaxStreamData`、`MaxData`、`StopSending` 以及独立探测帧 `PmtuProbe`；可靠控制帧与 `Stream` 数据一样纳入在途跟踪，丢包后由 PTO/RTO 重发并在 ACK 到达后退役；`PmtuProbe` 丢失不计入丢包率且不触发拥塞降窗。
- 不触发 ACK 的帧：`Ack`、`WindowProbe`、`ConnectionClose`、`FecParity`；仅含这些帧的数据报不会触发 ACK 回包，也不进入重传跟踪。
- 接收窗口与流控（要求对端已支持 `0x04`–`0x07` 流控帧）：
  - 每流与每连接分别维护绝对字节上限 `max_offset = bytes_read + 当前接收窗口`；连接窗口按 `global_buffer_bytes` 拆分出的接收池在活跃接收连接间均分并 clamp 到 `[64 KiB, max_conn_recv_bytes]`，每流窗口再按连接窗口在活跃接收流间均分（保底 `64 KiB`）。建连初期接收端按弹性池配额通告健康初始接收窗口（低并发单连最高 `2 MiB`，小池/高并发严格受限，保底 `64 KiB`）；快读者触发 `AutoTuneWindow` 扩容后立即主动通告新的 `MaxData`/`MaxStreamData`（初始未读或未超 `2 MiB` 时仍保守通告，慢读者严格守住 `2 MiB` 上限），常规读取则在累计已读达窗口 `1/8` 或对端接近满窗时更新。对端发送端仍以 `64 KiB` 保守初始信用起步，收到 `MaxStreamData`/`MaxData` 后单调扩展。
  - 接收端对 `Stream` 帧统一执行窗口校验（快速路径与乱序路径一致）：`end = offset + len`，`new_bytes = end.saturating_sub(recv_end)`；超出当前单流或连接窗口时丢弃该帧且不回 ACK，由发送端重传恢复。动态份额下调时已缓冲未读数据保留，后续超窗帧丢弃等待重传。
  - `Stream::into_split()` 仅拆分本端所有权，不改变帧格式。丢弃 `RecvStream` 时释放未读额度、清空接收缓存并发送 `StopSending`；迟到的在途数据仍 ACK，但不再交付，仅按新增偏移归还连接信用。丢弃 `SendStream` 时在已提交数据之后补发 FIN。丢弃完整 `Stream` 同时关闭两个方向。
  - `StopSending` 可能早于首个 `Stream` 帧到达。接收方暂存停止发送请求，待建流时生效，不提前交付流；暂存 ID 达到 `max_concurrent_streams` 时对新增请求不回 ACK，等待重传。旧实现会忽略未知流 ID 的 `StopSending`，依赖首帧前停止发送时需升级接收该控制帧的一端。
  - 发送端以保守初始额度 `64 KiB`（每流与每连接）起步，收到 `MaxStreamData`/`MaxData` 后单调扩展；额度为 0 时按流独立阻塞，并通过不可靠 `WindowProbe`（初始间隔为自适应 PTO，指数退避上限 `5s`，收到额度更新后清零）探测零窗口，避免死锁。
  - 收到 `StopSending` 后丢弃待发队列、释放发送缓冲预算并标记发送侧停止；后续 `write`/`flush`/`finish` 返回 `BrokenPipe`，`poll_read` 仍可读完已接收数据；对端发送侧停止不要求再发送 FIN。

### 2.2 空闲保活与关闭通知（兼容 `v0.3.x`）

保活无需协商，也不增加 `Ping` 或其他帧类型。启用 `keep_alive_interval` 后，连接空闲达到间隔且没有可靠帧在途时，用新 `PN` 发送单个 `MaxData { max_offset: sent_max_data }`，UDP 载荷共 `25B`（`16B` 包头 + `1B` 类型 + `8B` 上限）。这是对**已通告绝对上限**的重复声明，不重新计算窗口、不累加信用。与 `WindowProbe` 不同，重复的 `MaxData` 仍触发 ACK，适用既有延迟 ACK、RTT 采样、尾包探测和 PTO/RTO 重传规则。

收到有效探测的一方刷新空闲计时，发送方在收到 ACK 等有效报文时刷新。探测及其重传不刷新发送方的空闲计时，在途期间也不逐间隔叠加新探测。若保活与本端空闲超时同时到期，优先回收连接。

`ConnectionClose` 的编码和不重传语义不变。收端在整包校验后保留首个关闭帧的 `error_code` 和原始 `reason`，由 `CloseInfo::Peer` 暴露。`CloseInfo::Local` 仅代表本端已关闭，不是对端送达确认；其他关闭来源也只是本端诊断信息，不增加线上错误码。

## 3. 与 QUIC（RFC 9000 / RFC 9002）的对照取舍

| 特性维度 | QUIC (RFC 9000/9002) | Spate | 取舍原因 |
| :--- | :--- | :--- | :--- |
| 单调递增 PN | 支持，重传分配新 PN | 完全一致 | 保证 RTT 采样准确，避免 Karn 算法歧义 |
| 基于 CID 的连接迁移 | 支持 | 完全一致 | 客户端切网/切端口时服务端自动更新 `peer_addr` |
| 独立流偏移重组 | 支持 | 完全一致 | 消除 TCP 式跨流队头阻塞（HOL Blocking） |
| 拥塞与丢包恢复 | RFC 9002 EWMA + 丢包恢复 | **BBRv2 + RACK-TLP + Spurious Loss 自适应乱序** | 广域网随机丢包下抗带宽萎缩，同时在排队抬升时即时排空防 Bufferbloat |
| DPLPMTUD（RFC 8899） | 支持路径 MTU 探测 | **DF 位隔离 + 独立 `Frame::PmtuProbe` 试探 `1437/1417 → 4096/9181B`** | 避免 IP 分片雪崩；遇 `EMSGSIZE` 以 `failed_ceiling` 收敛零回退，探测丢包不污染业务流控/拥塞状态，迁移时重置 |
| TLS 1.3 加密与握手 | 强制 1-RTT/0-RTT 握手 | **刻意省略** | 面向可信内网/专线/上层已加密场景，消除加解密 CPU 与握手延迟 |
| VarInt 变长整数 | 1/2/4/8 字节编码 | **包头/Stream 定长 u64/u16，`Ack` 帧用规范 LEB128** | 兼顾数据热路径极简对齐解码与密集丢包下的紧凑非破坏性 ACK 编码 |
