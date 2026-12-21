# 生产配置与运维指南

## 1. `EndpointConfig` 参数说明

`Endpoint::bind_with_config(addrs, config)` 会在绑定端口前自动调用 `config.validate()` 检查参数合法性：

| 字段 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `max_chunk_size` | `1337` | 单帧最大流载荷字节数（默认对齐 1400B IPv4 MTU：`1337 + 35B(协议头) + 28B(IP/UDP) = 1400B`，作为公网安全起步与探测失败回退基准；上限受 `9216 - 35 = 9181` 约束；长流由 RFC 8899 DPLPMTUD 自动升至 `4096 → 8960`） |
| `rto` | `70 ms` | 初始 RTO 与自适应 RTO 上限；未测出 RTT 前按该值指数退避，测得 RTT 后使用计入 `ack_delay` 的自适应 PTO 并配合约 `2×RTT` 的 Tail Loss Probe |
| `ack_delay` | `5 ms` | 延迟 ACK 合并定时器，同时计入已测 RTT 后的 PTO 基数 |
| `ack_batch_threshold` | `8` | 累计待确认包数达到阈值后立即发送 ACK |
| `initial_cwnd` | `64` | 初始拥塞窗口（包数） |
| `min_cwnd` | `8` | 拥塞恢复下限窗口（包数） |
| `max_cwnd` | `128` | 最大在途包窗口（按基础 `1337B` 计 `128 * 1337B ≈ 167 KiB`；开启 DPLPMTUD 后实际在途字节随探测载荷增大，在公网/容器/跨区网络下兼顾吞吐与排队可控） |
| `max_inflight_bytes` | `2 MiB` | 单连接在途字节上限（必须大于 0）；高延迟大带宽链路可按“带宽 × RTT”调大，结合 `max_connections` 评估内存占用 |
| `fast_loss_threshold` | `Some(3)` | 包序号跳跃快速重传阈值；设为 `None` 可关闭 |
| `max_connections` | `1_024` | 单 `Endpoint` 允许的最大活跃连接数（防新 CID 洪泛耗尽内存） |
| `max_concurrent_streams` | `1_024` | 单连接同时活跃的最大双向流数量 |
| `max_stream_recv_bytes` | `4 MiB` | 单流接收窗口上限（`bytes_read + 该值`），超窗帧丢弃且不回 ACK |
| `max_conn_recv_bytes` | `16 MiB` | 连接级总接收窗口上限（所有流共享，`conn_bytes_read + 该值`） |
| `max_send_buffer_bytes` | `1 MiB` | 单连接发送缓冲预算（写入通道排队 + 各流待发队列 + 未确认在途数据）；连接内仅 1 个活跃流时该流自动使用全部连接预算，多流时每流子预算回落为 `min(512 KiB, max_send_buffer_bytes)`；高带宽高延迟大文件场景可按 BDP 显式调大 |
| `max_accept_backlog` | `1_024` | `accept()` 等待队列容量；队列满时丢弃新连接首包且不创建路由/Actor |
| `idle_timeout` | `Some(30s)` | 连接空闲超时自动回收；`None` 表示关闭 |
| `log_migrations` | `true` | 服务端检测到客户端地址迁移时是否在标准输出打印日志 |
| `outbound_filter` | `None` | 发包前拦截钩子，可用于故障/丢包注入测试 |

### 客户端单播说明

客户端单 `Endpoint` 首次 `connect()` 且无服务端入站时，会自动对目标地址族对应的监听 socket 执行 `connect()` 加速单播收发；`connected_peer` 与“是否已有入站”状态按监听 socket 独立维护，连接路由表仍全局共享。单个客户端 `Endpoint` 仍不承诺同时连接多个不同对端；若需连接多个不同服务端地址，请为不同服务端创建独立 `Endpoint`。

### 双栈监听（IPv4 + IPv6）

- **绑定方式**：`Endpoint::bind` / `bind_with_config` 同时接受单个地址与地址集合（如 `"127.0.0.1:0"`、`["127.0.0.1:0", "[::1]:0"]`、切片或 `Vec`）。每个地址族最多 1 个地址，地址总数至少为 1；空列表、同族超过 1 个（含重复）、非 `ip:port` 字面量（域名不做解析）、IPv4-mapped IPv6 监听地址（如 `[::ffff:0.0.0.0]:port`）均返回 `InvalidInput`。保留 `SocketAddrV6` 的 `scope_id`。
- **`IPV6_V6ONLY` 行为**：所有 IPv6 监听 socket 在 `bind` 前显式设置 `IPV6_V6ONLY=1`，不依赖平台默认值。仅监听 `[::]:port` 时也只服务 IPv6，不接收 IPv4 流量；需要同时服务 IPv4 时必须显式提供 IPv4 监听地址。两族监听同一端口时各自只接收对应地址族，避免 IPv4-mapped 报文重复接收。
- **端口 0 协调**：
  - 双栈且两族端口均为 `0`：IPv4 先绑定并由系统分配端口，IPv6 使用同一端口；若 IPv6 返回 `AddrInUse`，关闭已绑定 socket 并换新系统端口重试，最多尝试 5 次（含首次）；达到上限返回最后一次 `AddrInUse` 且无残留监听；其他错误不重试。
  - 仅一族端口为 `0`：先绑定显式端口一族，另一族使用同一端口；失败直接回滚不重试。
  - 两族均显式指定端口：按指定值绑定，允许相同或不同；失败直接回滚不重试。
  - 单地址端口 `0` 由系统分配。
- **统一服务语义**：所有监听地址共用同一个连接表、`CID` 路由、`accept` 队列、`EndpointConfig`、`max_connections`、`max_concurrent_streams` 与统计；路由键仅为 `CID`，不包含本地监听地址或地址族。同一 `CID` 从任意监听 socket（含跨 IPv4/IPv6）并发首次到达也只创建一个连接、只投递一次 `accept`。不额外承诺跨 socket 的全局到达顺序。
- **收发与迁移**：连接记录最近一次收包使用的 ingress socket，回包通过该 socket 发出；允许跨监听地址（含 IPv4/IPv6 之间）迁移，收到合法迁移报文后同步更新 `peer_addr` 与 ingress socket。沿用“最后到达的合法报文来源地址生效”的迁移语义，不新增地址验证或加密。`Connection::migrate` / `migrate_socket` 行为不变（使用连接自有 socket，不要求属于监听地址集合）。
- **地址查询**：`local_addr()` 保持返回单个地址：有 IPv4 返回 IPv4，否则返回 IPv6；新增 `local_addrs() -> io::Result<Vec<SocketAddr>>` 返回全部实际监听地址，固定 IPv4 在前、IPv6 在后（端口为 `0` 时返回系统分配后的端口）；`Debug` 输出全部监听地址。
- **客户端 `connect`**：从监听地址集合中选择与目标地址族匹配的本地 socket；不存在匹配地址族时返回 `AddrNotAvailable` 并说明缺少的地址族监听。目标为 IPv4-mapped IPv6（如 `::ffff:192.0.2.1`）时自动规范化为对应 IPv4 地址，按 IPv4 选择本地 socket，`peer_addr()` 返回规范化后的 IPv4 地址。
- **关闭与释放**：`Endpoint::close` 关闭全部监听 socket 接收与 demux 任务且保持幂等，关闭后 `connect` 返回 `BrokenPipe`；`Drop` 释放全部监听 socket。绑定失败时关闭已绑定 socket 并保留原始 `io::ErrorKind`，不降级为单栈运行。
- **兼容性变化**：旧调用传入域名（如 `"localhost:0"`）现在会被拒绝并返回 `InvalidInput`；`connect` 的 IPv4-mapped 目标会被规范化为 IPv4 地址。
- **限制**：不承诺同一地址族监听多个地址、每监听地址独立配置/路由/限额；不引入 `SO_REUSEPORT`、每监听地址独立统计或回调；不修改线协议，保持与旧版本对端互通。

## 2. 安全防护与资源回收

- **连接数与 accept 队列限额**：`run_demux` 在创建新连接前先清理已关闭通道的失效路由；若仍达到 `max_connections`，直接丢弃新连接首包。`accept()` 队列为有界通道（容量 `max_accept_backlog`），队列满或 `accept` 端关闭时丢弃新连接首包且不创建路由/Actor，避免无人消费 `accept` 时连接对象无限堆积。
- **并发流与接收窗口内存防护**：双向 `finish()` 均已完成的流会立即释放 `max_concurrent_streams` 配额（本地 `open_stream` 超限返回错误；对端超出 `max_concurrent_streams` 的新建流帧会被丢弃且不回传 ACK，避免静默确认并允许空位释放后由重传恢复）。接收侧采用每流 `max_stream_recv_bytes` + 每连接 `max_conn_recv_bytes` 双层窗口：超窗 `Stream` 帧（含乱序）直接丢弃且不回 ACK，由发送端可靠重传恢复；应用 `poll_read` 归还额度，达到窗口 `1/8` 或窗口曾被用满后读走任意字节时立即发送 `MaxStreamData`/`MaxData` 更新。丢弃 `Stream` 句柄时立即释放未读额度、清空缓存并发送可靠 `StopSending`，对端停止该流发送并释放发送预算。发送端以保守初始额度 `64 KiB`（每流与每连接）起步，零额度流独立阻塞并通过不可靠 `WindowProbe`（自适应 PTO 起步、指数退避上限 `5s`）探测恢复。
- **发送缓冲预算**：每连接 `max_send_buffer_bytes`（默认 `1 MiB`）约束写入通道排队、各流待发队列与未确认在途数据；每流子预算动态升降级：连接内仅 1 个活跃流时该流使用全部连接预算（`max_send_buffer_bytes`），出现第 2 个流时所有流上限回落为 `min(512 KiB, max_send_buffer_bytes)`，流数回到 1 时再升级（已接受数据继续发送，新写入在已用额度降到上限以下前阻塞）。ACK 按流偏移合并推进连续确认位置后归还预算，重传/副本不重复计账。写入在预算不足时异步等待，收到 `StopSending` 或连接终止时释放剩余预算并让后续写入返回 `BrokenPipe`。
- **每连接内存估算**：修正探针自身缓冲后的实测（64 连接、release、回环、jumbo 9181B）显示，空闲连接约 `0.05 MiB/连接`，默认配置单流持续满载写入约 `1.65–1.81 MiB/连接`（单流自动使用 `1 MiB` 发送预算 + 固定开销），对端不回 ACK 的满载场景约 `1.68–1.75 MiB/连接`。按默认 `max_connections = 1024` 估算，满载发送侧内存约 `1.6–1.8 GiB`（多流时每流回落 `512 KiB` 且连接总预算仍为 `1 MiB`，发送侧总占用不增加）；接收侧最坏占用另受 `max_conn_recv_bytes`（默认 `16 MiB`，仅实际缓冲数据时计入）约束。需要更高单连接吞吐或高带宽高延迟大文件传输时，请显式调大 `max_send_buffer_bytes` 并同步评估 `max_connections × 每连接内存`。
- **优雅关闭与空闲回收**：调用 `conn.close(error_code, reason)` 会发送 `ConnectionClose`（`0x03`）帧通知对端立即退出；`reason` 上限为 `MAX_CLOSE_REASON_LEN`（`9195` 字节），超限时返回 `InvalidInput` 且保持原连接打开以便重试，底层发送失败时如实返回 `io::Error`，对已关闭连接重复调用则幂等返回 `Ok(())`；超过 `idle_timeout` 无任何收发活动的连接会由惰性动态 `loss_timer` 自动回收，释放任务与通道资源。

## 3. 实时遥测 (`ConnectionStats`)

调用 `conn.stats()` 可零锁获取实时原子计数器快照：

- `packets_sent` / `packets_received`
- `bytes_sent` / `bytes_received`
- `packets_retransmitted`
- `migrations`
- `srtt_us`（平滑 RTT，微秒）
- `cwnd`（当前拥塞窗口）
- `send_buffered_bytes`（当前占用发送缓冲预算的字节数：已接受但尚未连续确认）
- `recv_buffered_bytes`（当前已接收但应用尚未读取的字节数）

同时可通过 `conn.is_closed()` 查询连接是否已关闭；调用 `endpoint.stats()` 获取 `EndpointStats { active_connections, accept_backlog }` 端点级快照；通过 `endpoint.close().await` 优雅停止端点解复用循环。

> **`Connection::flush()` 语义**：等待全部已入队流数据及 FIN 被对端 ACK（不是仅把数据写入本机 UDP 套接字）。连续发送多条消息时应先全部写入，再统一调用一次 `flush()`；逐条 `write + flush` 会退化为逐条等待 RTT。

## 4. 云服务器 MTU 与内核 UDP 调优建议

- **MTU 选型**：
  - **公网、跨地域专线、容器 Overlay（VXLAN/Flannel）或 PPPoE/VPN 链路**：实际路径 MTU 常在 `1400–1450` 字节，若单包超过路径 MTU 将触发 IP 分片（任意分片丢失即导致整包作废）。默认 `max_chunk_size = 1337` 可保证 IPv4 总包长 `<= 1400B`，免分片通用最稳妥（若走纯 IPv6 公网可收紧至 `1317`）；长流在路径支持时由 RFC 8899 DPLPMTUD 自动升至 `4096 → 8960`，若中间链路丢弃大包则自动拆分重传回 `max_chunk_size` 并停止继续上探，连接迁移自动重置。
  - **同 VPC 内网高速传输**：Linux 云主机网卡 MTU（如 `eth0`）本身可通过 `ip link set dev eth0 mtu <val>` 调整，主流云厂商（AWS Jumbo Frames 9001、阿里云/腾讯云 VPC 内网 1500 或部分支持巨帧实例）在确认全路径支持巨帧后，默认由 DPLPMTUD 自动试探至 `8960` 获取吞吐提升，也可手动将 `max_chunk_size` 调大至 `8192` 固定大包发送。
- **UDP 缓冲区调优**：若在生产高并发或大 `max_chunk_size` 场景下进一步增大 `max_cwnd`，建议适当调大系统 UDP 接收缓冲区以避免内核队列溢出丢包：

- **macOS**：检查 `sysctl net.inet.udp.recvspace` 与 `net.inet.udp.maxdgram`。
- **Linux**：调整 `net.core.rmem_max`、`net.core.rmem_default`、`net.core.wmem_max` 与 `net.core.netdev_max_backlog`。
