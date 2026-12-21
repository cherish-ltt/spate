# 生产配置与运维指南

## 1. `EndpointConfig` 参数说明

`Endpoint::bind_with_config(addr, config)` 会在绑定端口前自动调用 `config.validate()` 检查参数合法性：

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
| `max_connections` | `10_000` | 单 `Endpoint` 允许的最大活跃连接数（防新 CID 洪泛耗尽内存） |
| `max_concurrent_streams` | `1_024` | 单连接同时活跃的最大双向流数量 |
| `max_stream_ooo_bytes` | `4 MiB` | 单流乱序缓冲 `StreamRecvBuffer` 最大内存配额 |
| `idle_timeout` | `Some(30s)` | 连接空闲超时自动回收；`None` 表示关闭 |
| `log_migrations` | `true` | 服务端检测到客户端地址迁移时是否在标准输出打印日志 |
| `outbound_filter` | `None` | 发包前拦截钩子，可用于故障/丢包注入测试 |

### 客户端单播说明

客户端单 `Endpoint` 首次 `connect()` 且无服务端入站时，会自动对底层 socket 执行 `connect()` 加速单播收发；若需连接多个不同服务端地址，请为不同服务端创建独立 `Endpoint`。

## 2. 安全防护与资源回收

- **连接数限额**：`run_demux` 在创建新连接前先清理已关闭通道的失效路由；若仍达到 `max_connections`，直接丢弃新连接首包。
- **并发流与乱序内存防护**：双向 `finish()` 均已完成的流会立即释放 `max_concurrent_streams` 配额（本地 `open_stream` 超限返回错误；对端超出 `max_concurrent_streams` 的新建流帧会被丢弃且不回传 ACK，避免静默确认并允许空位释放后由重传恢复）；单流乱序缓冲达到 `max_stream_ooo_bytes` 时丢弃超限乱序分片且不再回传 ACK，形成真实接收窗口背压，缺口补齐后由发送端可靠重传恢复，确保大流量高丢包不截断。
- **优雅关闭与空闲回收**：调用 `conn.close(error_code, reason)` 会发送 `ConnectionClose`（`0x03`）帧通知对端立即退出；`reason` 上限为 `MAX_CLOSE_REASON_LEN`（`9195` 字节），超限时返回 `InvalidInput` 且保持原连接打开以便重试，底层发送失败时如实返回 `io::Error`，对已关闭连接重复调用则幂等返回 `Ok(())`；超过 `idle_timeout` 无任何收发活动的连接会由惰性动态 `loss_timer` 自动回收，释放任务与通道资源。

## 3. 实时遥测 (`ConnectionStats`)

调用 `conn.stats()` 可零锁获取实时原子计数器快照：

- `packets_sent` / `packets_received`
- `bytes_sent` / `bytes_received`
- `packets_retransmitted`
- `migrations`
- `srtt_us`（平滑 RTT，微秒）
- `cwnd`（当前拥塞窗口）

同时可通过 `conn.is_closed()` 查询连接是否已关闭，通过 `endpoint.close().await` 优雅停止端点解复用循环。

> **`Connection::flush()` 语义**：等待全部已入队流数据及 FIN 被对端 ACK（不是仅把数据写入本机 UDP 套接字）。连续发送多条消息时应先全部写入，再统一调用一次 `flush()`；逐条 `write + flush` 会退化为逐条等待 RTT。

## 4. 云服务器 MTU 与内核 UDP 调优建议

- **MTU 选型**：
  - **公网、跨地域专线、容器 Overlay（VXLAN/Flannel）或 PPPoE/VPN 链路**：实际路径 MTU 常在 `1400–1450` 字节，若单包超过路径 MTU 将触发 IP 分片（任意分片丢失即导致整包作废）。默认 `max_chunk_size = 1337` 可保证 IPv4 总包长 `<= 1400B`，免分片通用最稳妥（若走纯 IPv6 公网可收紧至 `1317`）；长流在路径支持时由 RFC 8899 DPLPMTUD 自动升至 `4096 → 8960`，若中间链路丢弃大包则自动拆分重传回 `max_chunk_size` 并停止继续上探，连接迁移自动重置。
  - **同 VPC 内网高速传输**：Linux 云主机网卡 MTU（如 `eth0`）本身可通过 `ip link set dev eth0 mtu <val>` 调整，主流云厂商（AWS Jumbo Frames 9001、阿里云/腾讯云 VPC 内网 1500 或部分支持巨帧实例）在确认全路径支持巨帧后，默认由 DPLPMTUD 自动试探至 `8960` 获取吞吐提升，也可手动将 `max_chunk_size` 调大至 `8192` 固定大包发送。
- **UDP 缓冲区调优**：若在生产高并发或大 `max_chunk_size` 场景下进一步增大 `max_cwnd`，建议适当调大系统 UDP 接收缓冲区以避免内核队列溢出丢包：

- **macOS**：检查 `sysctl net.inet.udp.recvspace` 与 `net.inet.udp.maxdgram`。
- **Linux**：调整 `net.core.rmem_max`、`net.core.rmem_default`、`net.core.wmem_max` 与 `net.core.netdev_max_backlog`。
