# 生产配置与运维指南

## 1. `EndpointConfig` 参数说明

`Endpoint::bind_with_config(addr, config)` 会在绑定端口前自动调用 `config.validate()` 检查参数合法性：

| 字段 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `max_chunk_size` | `8192` | 单帧最大流载荷字节数（须满足 `> 0` 且加上 35 字节头开销 `<= 9216`） |
| `rto` | `300 ms` | RTO 上限；有 RTT 样本后实际使用自适应 RTO |
| `ack_delay` | `5 ms` | 延迟 ACK 合并定时器 |
| `ack_batch_threshold` | `8` | 累计待确认包数达到阈值后立即发送 ACK |
| `initial_cwnd` | `48` | 初始拥塞窗口（包数） |
| `min_cwnd` | `8` | 拥塞恢复下限窗口（包数） |
| `max_cwnd` | `64` | 最大在途包窗口（`64 * 8 KiB = 512 KiB`） |
| `fast_loss_threshold` | `Some(3)` | 包序号跳跃快速重传阈值；设为 `None` 可关闭 |
| `max_connections` | `10_000` | 单 `Endpoint` 允许的最大活跃连接数（防新 CID 洪泛耗尽内存） |
| `max_concurrent_streams` | `1_024` | 单连接同时活跃的最大双向流数量 |
| `max_stream_ooo_bytes` | `4 MiB` | 单流乱序缓冲 `StreamRecvBuffer` 最大内存配额 |
| `idle_timeout` | `Some(30s)` | 连接空闲超时自动回收；`None` 表示关闭 |
| `log_migrations` | `true` | 服务端检测到客户端地址迁移时是否在标准输出打印日志 |
| `outbound_filter` | `None` | 发包前拦截钩子，可用于故障/丢包注入测试 |

## 2. 安全防护与资源回收

- **连接数限额**：`run_demux` 在创建新连接前先清理已关闭通道的失效路由；若仍达到 `max_connections`，直接丢弃新连接首包。
- **并发流与乱序内存防护**：单连接超出 `max_concurrent_streams` 时拒绝创建新流；单流乱序缓冲达到 `max_stream_ooo_bytes` 时安全丢弃超限乱序分片，待缺口补齐后再通过可靠重传恢复。
- **优雅关闭与空闲回收**：调用 `conn.close(error_code, reason)` 会发送 `ConnectionClose`（`0x03`）帧通知对端立即退出；超过 `idle_timeout` 无任何收发活动的连接会在 RTO 检查周期内自动回收，释放任务与通道资源。

## 3. 实时遥测 (`ConnectionStats`)

调用 `conn.stats()` 可零锁获取实时原子计数器快照：

- `packets_sent` / `packets_received`
- `bytes_sent` / `bytes_received`
- `packets_retransmitted`
- `migrations`
- `srtt_us`（平滑 RTT，微秒）
- `cwnd`（当前拥塞窗口）

同时可通过 `conn.is_closed()` 查询连接是否已关闭，通过 `endpoint.close().await` 优雅停止端点解复用循环。

## 4. 操作系统 UDP 缓冲区调优建议

若在生产高并发场景下进一步增大 `max_cwnd`（例如 `> 128`），建议适当调大系统 UDP 接收缓冲区以避免内核队列溢出丢包：

- **macOS**：检查 `sysctl net.inet.udp.recvspace` 与 `net.inet.udp.maxdgram`。
- **Linux**：调整 `net.core.rmem_max`、`net.core.rmem_default`、`net.core.wmem_max` 与 `net.core.netdev_max_backlog`。
