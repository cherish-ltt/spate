# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.3.2026122406`。

## 变更记录

- **构建要求**：最低支持的 Rust 版本（MSRV）由 `1.100.1` 提升至 `1.101.0`，同步仓库工具链、Clippy、CI 与发布工作流。下游构建新版前需升级编译器。本项未改变 API、线协议或运行参数（commit `3b60c05`）。

- **函数级优化评估**：对照 10–300ms RTT、公网 MTU 大流、0 RTT 回环及二进制指令段。`#[optimize(speed)]` 未改变所测 Linux 指令段，`#[optimize(size)]` 未稳定缩小产物且 10ms 大流吞吐下降，均未合入。见[基准对照](../benchmarks.md#28-rust-工具链与函数级优化)与[测试及覆盖率](../benchmarks.md#6-测试套件与代码覆盖率)（commit `44c23b3`）。

- **关闭通知**：新增 `Connection::closed().await`、`Connection::close_reason()` 和非穷尽枚举 `CloseInfo`。同一连接的多个等待者和事后查询共享首次关闭原因；区分本端/对端关闭（保留错误码与原始原因字节）、空闲超时、端点关闭、致命接收错误与任务异常停止。关闭后仍可查询末批 ACK 更新的 RTT（PR #36，commit `1e59906`，原提交 `439a59e`、`f58426a`、`eb57375`）。

- **空闲保活**：新增 `EndpointConfig::keep_alive_interval`，默认 `None`。只在空闲且无可靠帧在途时重发已通告的 `MaxData`，不扩窗，兼容 `v0.3.x` 线协议。间隔须为正且短于已配置的 `idle_timeout`；探测和重传本身不延长本端空闲时限。下游全字段字面量或穷举解构需适配新字段。默认关闭保活时，10ms RTT、16 MiB 公网 MTU 的独占复测耗时中位数变化 +1.29%，未发现稳定回退。每个探测计入 `inflight_bytes`，不占用应用发送预算。见[生产指南](../production-guide.md#空闲保活与关闭诊断)、[性能对照](../benchmarks.md#25-连接保活与关闭通知对照)与[组合测试](../benchmarks.md#6-测试套件与代码覆盖率)（PR #36，commit `1e59906`，原提交 `03032c8`、`f58426a`、`5070fff`、`0bdde16`、`eb57375`）。

- **无锁遥测（Rust 源码破坏性变更）**：`ConnectionStats` 新增 `active_streams`、`inflight_bytes`、`pmtu_chunk_size`、`min_rtt_us`，`EndpointStats` 新增 `connections_accepted`、`connections_rejected`，分别累计入站准入数和容量不足时的拒绝尝试次数。两个快照均标记 `#[non_exhaustive]`：外部 crate 请改用 `stats()` 或 `Default` 构造，解构时加 `..`；字段读取方式和线协议不变。补充流回收、在途与 RTT、PMTU 探测和迁移、接入限额的单元与黑盒验证。详见[统计口径与迁移](../production-guide.md#3-实时遥测)及 [RTT 对照](../benchmarks.md)（PR #35，commit `48b54df`，原实现 `68c0308`）。

- **流读写分离**：新增 `Stream::into_split(self) -> (RecvStream, SendStream)`，两半可移交不同任务，拆分不分配内存、不增加读写互斥锁。丢弃读半部释放未读额度并请求对端停止发送；丢弃写半部在已提交数据后自动补发 FIN，显式 `finish()` 可检查提交错误。保留原 `Stream` API、帧格式与默认参数（PR #34，commit `ce8b53b`，原实现 `75ee0ac`）。

- **半关闭与流控回归**：修复写通道满时取消写入占用预算、首帧前的 `StopSending` 被忽略、迟到数据占尽连接窗口及双向结束后配额未释放的问题。新增 8 个单元回归、5 个真实 UDP 黑盒用例与 1 个可运行示例；[实测与复现](../benchmarks.md)（PR #34，commit `ce8b53b`，原提交 `75ee0ac`、`3d1face`、`750e37a`）。

- **内部重构**：将 `src/connection.rs` 拆分到 `src/connection/`，分离连接句柄、可靠性状态机、发送节奏、弹性窗口、路径 MTU 探测及 Actor 的收发与流控实现。保留原有公开导出、线协议、默认参数和 39 个连接单元测试（PR #33，commit `77e63c6`，原实现 `e275537`）。

- **性能优化**：新增跨平台批量 UDP 收发模块 `src/udp_batch.rs`（macOS/BSD `sendmsg_x`/`recvmsg_x`、Linux/Android `sendmmsg`/`recvmmsg`、其他平台单包回退），配套独立 `RxSlab` 接收 scratch 紧凑拷贝避免小 MTU 内存放大，统一收拢 `send_batch_wire` 批量发送内核；优化单帧 `Frame::Stream` 单遍零重扫直通解析、批量重传发射、`Stream` 16 KiB 小块写入 slab（覆盖 `<= 2 KiB`）及连接级合包/发送批/EOF 缓冲复用。0 RTT 无丢包与 0.1%–70% 丢包吞吐提升 `+22% ~ +55%`，50ms RTT 16 MiB 公网 MTU 吞吐提升 `+7.5%`，2 万次 64B 小包写入分配次数减少 `69.5%`，64 连接默认内存峰值基本持平（PR #32，commit `2c9b405`）。
