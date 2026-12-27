# 生产配置与运维指南

## 1. `EndpointConfig` 参数说明

`Endpoint::bind_with_config(addrs, config)` 会在绑定端口前自动调用 `config.validate()` 检查参数合法性：

| 字段 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `max_chunk_size` | `1337` | 单帧流载荷的起始和探测失败重传分块大小（字节）。默认对齐 IPv4 MTU：`1337 + 35B(协议头) + 28B(IP/UDP) = 1400B`，配置上限 `9216 - 35 = 9181`。路径支持时由 DPLPMTUD 按阶梯升至 `1437B`（IPv6/隧道兜底 `1417B`）→ `4096B` → `9181B`，实际值见 `pmtu_chunk_size` |
| `rto` | `70 ms` | 初始 RTO 与自适应 RTO 上限；未测出 RTT 前按该值指数退避，测得 RTT 后使用计入 `ack_delay` 的自适应 PTO 并配合约 `2×RTT` 的 Tail Loss Probe |
| `ack_delay` | `5 ms` | 延迟 ACK 合并定时器，同时计入已测 RTT 后的 PTO 基数 |
| `ack_batch_threshold` | `8` | 累计待确认包数达到阈值后立即发送 ACK |
| `initial_cwnd_bytes` | `128 KiB` | 初始拥塞窗口（字节，按整包实际发送字节计）；若大于 `max_inflight_bytes` 则运行时自动钳制 |
| `min_cwnd_bytes` | `16 KiB` | 拥塞恢复下限窗口（字节）；若大于 `max_inflight_bytes` 则运行时自动钳制 |
| `max_inflight_bytes` | `None` | 可选的单连接在途字节上限兼最大拥塞窗口；默认 `None` 时自动跟随当前连接动态发送限额弹性突破（低并发下突破 2 MiB，高并发按池份额收缩）；显式传 `Some(n)`（`n > 0`）则强硬封顶 |
| `fast_loss_threshold` | `Some(3)` | 包序号跳跃快速重传阈值；设为 `None` 可关闭 |
| `max_connections` | `1_024` | 单 `Endpoint` 允许的最大活跃连接数（防新 CID 洪泛耗尽内存） |
| `max_concurrent_streams` | `256` | 单连接同时活跃的最大双向流数量 |
| `global_buffer_bytes` | `256 MiB` | 全局发送 + 接收缓冲预算，按 `send_budget_ratio` 拆分为发送池与接收池；内置 Light/Heavy 两级防饥饿池核算（轻载连接保底 `256 KiB`，重载大流共享剩余大池，低并发或满载自动退化全员均分），单连接最高受 `single_conn_budget_ratio` 封顶；校验要求两池各自至少覆盖 `max_connections × 64 KiB` |
| `send_budget_ratio` | `50` | 发送池占 `global_buffer_bytes` 的百分比（`1..=99`），其余为接收池；固定拆分不跨池借用 |
| `single_conn_budget_ratio` | `60` | 单个活跃连接最多允许占单向池的百分比（`1..=100`，默认 `60`）；留出 `40%` 突发热备给随时涌入的新连接，从 `2` 个连接起即可吃满 `100%` 池子 |
| `max_conn_recv_bytes` | `None` | 可选的单连接接收窗口硬上限（`Some(n)` 时要求 `>= 64 KiB`）；默认 `None` 时由 `2 MiB` 起步按真实单 RTT 读取速率事件驱动快扩至动态池份额（单连最高 `60%` 池），内置 `[0.20, 0.25)` 滞回死区与缩容冷却（低利用连续 2 秒温和折半回落），保底 `64 KiB`；连接内每流按活跃接收流均分（单流独享 `100%`，保底 `64 KiB`） |
| `max_send_buffer_bytes` | `None` | 可选的单连接发送缓冲硬上限（`Some(n)` 时要求 `>= 64 KiB`）；默认 `None` 时由 `2 MiB` 起步按真实去重确认/在途速率快扩至动态池份额（单连最高 `60%` 池），内置 `[0.20, 0.25)` 滞回死区与缩容冷却（低利用连续 2 秒温和折半回落），保底 `64 KiB`；连接内每流按活跃发送流均分（单流独享 `100%`，保底 `min(16 KiB, 连接限额)`） |
| `max_accept_backlog` | `1_024` | `accept()` 等待队列容量；队列满时丢弃新连接首包且不创建路由/Actor |
| `idle_timeout` | `Some(30s)` | 连接空闲超时自动回收；`None` 仅关闭本端的空闲回收 |
| `keep_alive_interval` | `None` | 空闲保活间隔，默认不发探测。启用时须为正值；若设有 `idle_timeout`，还必须严格小于该时限，否则 `validate()` 和绑定均返回 `InvalidInput` |
| `fec_mode` | `FecMode::Off` | 可选系统码 XOR FEC 策略：`Off`（默认，零冗余零额外内存）、`Adaptive { loss_threshold_pct, group_size }` 或 `TailOnly { loss_threshold_pct }`（单连接解码器硬封顶 16 组 + 64 源包，推荐仅在高丢包短流/非带宽受限场景按需启用） |
| `log_migrations` | `false` | 服务端检测到客户端地址迁移时是否在标准输出打印日志 |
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
- **并发流与动态接收窗口防护**：双向 `finish()` 均已完成的流会立即释放 `max_concurrent_streams` 配额（本地 `open_stream` 超限返回错误；对端超出 `max_concurrent_streams` 的新建流帧会被丢弃且不回传 ACK，避免静默确认并允许空位释放后由重传恢复）。接收侧由全局共享预算池（原子活跃连接计数 + `watch` 快照，无独立协调任务）按 Light/Heavy 两级防饥饿策略分配接收池，连接窗口 clamp 到 `[64 KiB, max_conn_recv_bytes]`，连接内每流窗口按活跃接收流均分并保底 `64 KiB`；空闲连接立即回落 `64 KiB` 保底，激活时原子更新快照立即生效，失活经 RTT 自适应宽限期（`clamp(10ms, 1.5s, 2 × srtt)`）合并重算。超窗 `Stream` 帧（含乱序）按当前窗口严格判定并直接丢弃且不回 ACK，由发送端可靠重传恢复；已缓冲未读数据永不丢弃。应用 `poll_read` 归还额度；基于上次通告跨度 `prev_span` 按 `(window / 8).min(prev_span / 4).max(1)` 与半窗消费条件触发 `MaxStreamData`/`MaxData` 更新，消除 `[16 KiB, 64 KiB)` 扩窗死锁区，且在未消费前不因窗口自然增长盲目提前通告。丢弃 `Stream` 或拆分后的 `RecvStream` 会释放未读额度、清空接收缓存并发送可靠 `StopSending`，对端停止该流发送并释放发送预算（丢弃流回收不虚假拉升 `AutoTuneWindow`）。仅丢弃 `SendStream` 会在已提交数据之后补发 FIN，不释放仍可读取的响应；需要确认发送结果时，先显式 `finish()` 再等待 `Connection::flush()`。发送端以保守初始额度 `64 KiB`（每流与每连接）起步，与接收侧 `64 KiB` 保底联动，初始信用内数据不会被动态窗口拒绝；零额度流独立阻塞并通过不可靠 `WindowProbe`（自适应 PTO 起步、指数退避上限 `5s`）探测恢复。
- **动态发送缓冲预算**：连接预算由发送池按活跃发送连接（已用发送预算 > 0）均分并 clamp 到 `[64 KiB, max_send_buffer_bytes]`，每流上限按连接当前限额 / 活跃发送流数均分（保底 `min(16 KiB, conn_limit)`），活跃发送流在预算 0↔已用转换时同步计数；写入块按剩余额度动态裁剪。限额下调不会丢弃已接受数据，仅阻塞新写入直到已用额度降到新上限以下；`SendBudget` 支持非连续 SACK 区间首次确认时即精确去重归还预算（解除高 RTT 丢包下的发送侧队头阻塞），重传不重复计账；写入在预算不足时异步等待，收到 `StopSending` 或连接终止时释放剩余预算并让后续写入返回 `BrokenPipe`。发送/接收池按固定比例拆分，单向大流量场景另一半池保持空闲，不跨池借用。
- **每连接内存估算**：release 探针实测（回环，`PROBE_CONNS` 可调，测试时系统负载偏高）显示，空闲连接约 `0.05 MiB/连接`；64 连接默认配置下发送侧满载约 `3.5–4.7 MiB/连接`（单流约 `3.5 MiB`，4 流含探针自身每流 `256 KiB` 写缓冲约 `4.7 MiB`），接收侧不读约 `2.1 MiB/连接`；1024 连接时每连接份额收缩至 `128 KiB`（发送池 `128 MiB / 1024`），发送侧约 `1.0–1.5 MiB/连接`（总增量约 `1.0–1.6 GiB`），接收侧约 `0.6 MiB/连接`（总增量约 `0.6 GiB`）。上述探针 RSS 含每连接固定开销、探针每流 `256 KiB` 写缓冲、重传副本与分配器保留；去除探针缓冲后的独立交叉测量约 `0.72–0.77 GiB` 发送、`0.54 GiB` 接收（1024 连接）。`global_buffer_bytes` 约束逻辑发送/接收预算（默认各 `128 MiB`），不是进程 RSS 硬上限；固定比例拆分不跨池借用，高并发场景可调小 `global_buffer_bytes`、`max_send_buffer_bytes` 或 `max_conn_recv_bytes` 控制实际占用，高带宽高延迟大文件传输则反向显式调大并同步评估 RSS。

### 空闲保活与关闭诊断

需要跨越长时间的业务空闲期时，可只在一端开启保活。假设双方空闲时限均为 30 秒，`server_addr` 是本地服务端地址，客户端异步函数中可以这样写：

```rust
use std::time::Duration;
use spate_udp::{CloseInfo, Endpoint, EndpointConfig};

let cfg = EndpointConfig {
    idle_timeout: Some(Duration::from_secs(30)),
    keep_alive_interval: Some(Duration::from_secs(10)),
    ..EndpointConfig::default()
};
let client = Endpoint::bind_with_config("127.0.0.1:0", cfg).await?;
let conn = client.connect(server_addr, 1001).await?;

// 业务任务可持有 conn 的克隆；等待期间须保持端点存活。
match conn.closed().await {
    CloseInfo::Peer { error_code, reason } => {
        eprintln!("对端关闭：错误码 {error_code}，原因长度 {} 字节", reason.len());
    }
    CloseInfo::IdleTimeout => eprintln!("本端空闲超时"),
    CloseInfo::TransportError { kind } => eprintln!("接收失败：{kind:?}"),
    _ => {} // CloseInfo 为非穷尽枚举
}
```

- **选取间隔**：配置只校验本端时限，不协商对端参数。应比两端较短的时限提前足够多，给 RTT、延迟 ACK、调度抖动和丢包恢复留出余量。`idle_timeout: None` 也可配合正间隔使用，但对端静默时本端不会因空闲自动回收，应用需自行设定退出条件。
- **续期条件**：正常收发推迟探测；有可靠帧在途时由现有丢包恢复机制处理。空闲时重发上一次 `MaxData`，不增加流控额度。对端收到探测、本端收到 ACK 后各自刷新活动时间。单向发出探测、纯 ACK 或重传均不为发送方续期；因此没有回包时仍可触发本端超时。保活不是对端业务健康检查。
- **观察关闭**：`conn.close_reason()` 在关闭前返回 `None`，关闭后返回 `Some(CloseInfo)`。所有克隆及并发的 `closed().await` 等待者都得到同一首次原因，事后等待立即返回；取消等待不影响连接。`Local` / `Peer` 保存 `u16` 错误码和原始 `Bytes`，不要求 UTF-8。`EndpointClosed` 表示本端端点关闭或丢弃，`TransportError` 保留端点接收任务退出的 I/O 错误种类，`ActorStopped` 是连接任务意外停止的兜底。
- **主动关闭**：需要确认数据已送达时，先 `conn.flush().await?`，再 `conn.close(error_code, reason).await?`。关闭帧本身不等 ACK；`Local` 不保证对端已经收到。`reason` 最多 `MAX_CLOSE_REASON_LEN`（`9195` 字节），超限返回 `InvalidInput`，发送失败返回 `io::Error`，两者均不会发布 `Local`。合法的重复关闭幂等，不覆盖首次原因。

升级时，使用 `..EndpointConfig::default()` 构造配置无需改动；手写全字段字面量需补齐 `keep_alive_interval: None` 与 `fec_mode: FecMode::Off`，穷举解构需补新字段或 `..`。注意 `v0.4.x` 已升级[线协议](protocol.md)（`Frame::Ack`、`Frame::PmtuProbe`、`Frame::FecParity`），不与 `v0.3.x` 互通，详见 [docs/update/v0.4.2026122706.md](update/v0.4.2026122706.md#1-升级与兼容性) 与 [docs/update/v0.4.2026122716.md](update/v0.4.2026122716.md#1-升级与兼容性)。

## 3. 实时遥测

`conn.stats()` 和 `endpoint.stats()` 无锁读取各自的原子快照。指标按收发批次或状态变化更新，**各字段独立采样**，并发时不保证来自同一时刻。用它们观察趋势，不要用多个读数代替配额检查或同步信号。

### 连接：`ConnectionStats`

| 字段 | 统计口径 |
| :--- | :--- |
| `packets_sent` / `packets_received`、`bytes_sent` / `bytes_received` | 累计收发包数、字节数 |
| `packets_retransmitted` / `migrations` | 累计重传包数、检测到的对端地址迁移次数 |
| `srtt_us` / `min_rtt_us` | 平滑 RTT / 连接建立以来的最小 RTT 样本，单位微秒；尚无样本时为 `0`。迁移不重置最小值 |
| `active_streams` | 当前占用 `max_concurrent_streams` 配额的双向流数。包含本端和对端发起的流；仅一侧结束仍占用配额，双向结束并回收后不再计数 |
| `cwnd_bytes` / `inflight_bytes` | 当前拥塞窗口 / 可靠性层跟踪的在途字节。后者计入协议头、可靠控制帧和仍在途的副本，不计纯 ACK |
| `send_buffered_bytes` / `recv_buffered_bytes` | 发送预算中的应用字节（已接受但尚未确认，支持非连续 SACK 区间精确去重释放，重传不重复扣减）/ 已接收但应用尚未读取的字节 |
| `pmtu_chunk_size` | 当前普通 `Stream` 帧的载荷上限（字节），不含包头、帧头。起始为 `max_chunk_size`，探测得到 ACK 才升档；本端迁移或检测到对端地址变化时恢复配置值 |
| `fec_parity_sent` / `fec_recovered` | 累计发送的系统码 XOR FEC 校验包数 / 通过 FEC 重建恢复的丢包数（`fec_mode = FecMode::Off` 时恒为 `0`） |
| `spurious_retransmissions` | 累计已确认的假重传包数（原包被判丢重传后又收到原始 `PN` 的迟到 ACK） |

例如，刚打开流、只发出了可靠流控帧时，`send_buffered_bytes` 可以为 `0` 而 `inflight_bytes` 大于 `0`。单个保活 `MaxData` 在确认前也计入 `25` 个在途字节，不占应用发送预算。当 `conn.is_closed()` 为真时，再读取的 `active_streams` 和 `inflight_bytes` 均为 `0`；累计计数和关闭前最后一批 ACK 更新的 RTT 仍可查询。

### 端点：`EndpointStats`

| 字段 | 统计口径 |
| :--- | :--- |
| `active_connections` / `accept_backlog` | 当前连接路由数（含主动连接）/ 等待应用 `accept()` 的入站连接数 |
| `connections_accepted` | 累计获准进入 `accept` 队列的入站连接数。入队时计数，不等应用取出；主动 `connect()` 和已有路由上的后续报文不计入 |
| `connections_rejected` | 累计因 `max_connections` 或 `max_accept_backlog` 已满而拒绝的新入站尝试次数。每个符合接入条件的数据报最多计一次，同一未知 CID 重试可多次计入 |

畸形报文、未知 CID 的纯 ACK、已有路由投递失败或因 `accept` 接收端关闭而丢弃的报文不计为容量拒绝。若 `connections_rejected` 持续增长，先看 `accept_backlog` 是否接近上限、应用能否及时取走连接，再看 `active_connections` 是否已满。拒绝增量不是去重后的客户端数。`endpoint.close().await` 可停止端点解复用循环。

### 下游迁移（Rust 源码不兼容）

两个快照均标记 `#[non_exhaustive]`，`v0.4.x` 新增了 `ConnectionStats::{fec_parity_sent, fec_recovered, spurious_retransmissions}` 与 `EndpointConfig::fec_mode` 并升级了线协议（见 [docs/update/v0.4.2026122706.md](update/v0.4.2026122706.md#1-升级与兼容性) 与 [docs/update/v0.4.2026122716.md](update/v0.4.2026122716.md#1-升级与兼容性)）。直接读取字段的代码无需修改；外部 crate 不能再用结构体字面量构造快照（包括 `..Default::default()`）。实际数据用 `stats()` 获取，测试占位值用 `ConnectionStats::default()` 或 `EndpointStats::default()` 创建，解构时保留 `..`，例如 `let ConnectionStats { active_streams, .. } = conn.stats();`。

> **`Connection::flush()` 语义**：等待全部已入队流数据、FIN 以及当前在途的可靠控制帧（包括保活）被对端 ACK，不是仅把数据写入本机 UDP 套接字。连续发送多条消息时应先全部写入，再统一调用一次 `flush()`；逐条 `write + flush` 会退化为逐条等待 RTT。

## 4. 云服务器 MTU 与内核 UDP 调优建议

- **MTU 选型**：
  - **公网、跨地域专线、容器 Overlay（VXLAN/Flannel）或 PPPoE/VPN 链路**：实际路径 MTU 常在 `1400–1500` 字节，若单包超过路径 MTU 将触发 IP 分片（任意分片丢失即导致整包作废）。默认 `max_chunk_size = 1337` 可保证 IPv4 总包长 `<= 1400B`，免分片通用最稳妥（若走纯 IPv6 公网可收紧至 `1317`）；长流在路径支持时由 RFC 8899 DPLPMTUD 逐级试探 `1437B`（IPv6/隧道兜底 `1417B`）→ `4096B` → `9181B`。探测丢包或遇 `EMSGSIZE` 时通过 `failed_ceiling` 收敛并保持在已确认档位且不回退，后续探测按已确认包数退避，达到尝试上限后停止。
  - **同 VPC 内网高速传输**：应区分网卡 MTU 与流载荷。`9181` 字节是协议允许的最大探测载荷，另有 `35` 字节协议头和 IP/UDP 头，不保证所有巨帧链路都能无分片承载。手动调大 `max_chunk_size` 前应确认全路径支持对应包长。
- **UDP 缓冲区调优**：Spate 在绑定监听 socket 时会自动尝试申请 `2 MiB` 内核收发缓冲（系统上限不足时静默降级）并配合字节级 Pacing 平滑发包；若在生产高并发或超大 `max_inflight_bytes` 场景下仍观测到内核丢包，建议适当调大系统 UDP 接收缓冲区：

- **macOS**：检查 `sysctl net.inet.udp.recvspace` 与 `net.inet.udp.maxdgram`。
- **Linux**：调整 `net.core.rmem_max`、`net.core.rmem_default`、`net.core.wmem_max` 与 `net.core.netdev_max_backlog`。
