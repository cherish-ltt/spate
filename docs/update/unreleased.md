# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.3.2026122406`。

## 变更记录

- **无锁遥测（Rust 源码破坏性变更）**：`ConnectionStats` 新增 `active_streams`、`inflight_bytes`、`pmtu_chunk_size`、`min_rtt_us`，`EndpointStats` 新增 `connections_accepted`、`connections_rejected`，分别累计入站准入数和容量不足时的拒绝尝试次数。两个快照均标记 `#[non_exhaustive]`：外部 crate 请改用 `stats()` 或 `Default` 构造，解构时加 `..`；字段读取方式和线协议不变。补充流回收、在途与 RTT、PMTU 探测和迁移、接入限额的单元与黑盒验证。详见[统计口径与迁移](../production-guide.md#3-实时遥测)及 [RTT 对照](../benchmarks.md)（PR #35，commit `68c0308`）。

- **流读写分离**：新增 `Stream::into_split(self) -> (RecvStream, SendStream)`，两半可移交不同任务，拆分不分配内存、不增加读写互斥锁。丢弃读半部释放未读额度并请求对端停止发送；丢弃写半部在已提交数据后自动补发 FIN，显式 `finish()` 可检查提交错误。保留原 `Stream` API、帧格式与默认参数（PR #34，commit `ce8b53b`，原实现 `75ee0ac`）。

- **半关闭与流控回归**：修复写通道满时取消写入占用预算、首帧前的 `StopSending` 被忽略、迟到数据占尽连接窗口及双向结束后配额未释放的问题。新增 8 个单元回归、5 个真实 UDP 黑盒用例与 1 个可运行示例；[实测与复现](../benchmarks.md)（PR #34，commit `ce8b53b`，原提交 `75ee0ac`、`3d1face`、`750e37a`）。

- **内部重构**：将 `src/connection.rs` 拆分到 `src/connection/`，分离连接句柄、可靠性状态机、发送节奏、弹性窗口、路径 MTU 探测及 Actor 的收发与流控实现。保留原有公开导出、线协议、默认参数和 39 个连接单元测试（commit `e275537`）。

- **性能优化**：新增跨平台批量 UDP 收发模块 `src/udp_batch.rs`（macOS/BSD `sendmsg_x`/`recvmsg_x`、Linux/Android `sendmmsg`/`recvmmsg`、其他平台单包回退），配套独立 `RxSlab` 接收 scratch 紧凑拷贝避免小 MTU 内存放大，统一收拢 `send_batch_wire` 批量发送内核；优化单帧 `Frame::Stream` 单遍零重扫直通解析、批量重传发射、`Stream` 16 KiB 小块写入 slab（覆盖 `<= 2 KiB`）及连接级合包/发送批/EOF 缓冲复用。0 RTT 无丢包与 0.1%–70% 丢包吞吐提升 `+22% ~ +55%`，50ms RTT 16 MiB 公网 MTU 吞吐提升 `+7.5%`，2 万次 64B 小包写入分配次数减少 `69.5%`，64 连接默认内存峰值基本持平（PR #32，commit `2c9b405`）。
