# 未发布改动

> 本文件统一记录尚未发版的改动；每次发布新版本时，将本文件内容整理并入对应 `docs/update/v<版本号>.md`，随后清空本文件。当前已发布版本：`v0.3.2026122406`。

## 变更记录

- **内部重构**：将 `src/connection.rs` 拆分到 `src/connection/`，分离连接句柄、可靠性状态机、发送节奏、弹性窗口、路径 MTU 探测及 Actor 的收发与流控实现。保留原有公开导出、线协议、默认参数和 39 个连接单元测试（commit `e275537`）。

- **性能优化**：新增跨平台批量 UDP 收发模块 `src/udp_batch.rs`（macOS/BSD `sendmsg_x`/`recvmsg_x`、Linux/Android `sendmmsg`/`recvmmsg`、其他平台单包回退），配套独立 `RxSlab` 接收 scratch 紧凑拷贝避免小 MTU 内存放大，统一收拢 `send_batch_wire` 批量发送内核；优化单帧 `Frame::Stream` 单遍零重扫直通解析、批量重传发射、`Stream` 16 KiB 小块写入 slab（覆盖 `<= 2 KiB`）及连接级合包/发送批/EOF 缓冲复用。0 RTT 无丢包与 0.1%–70% 丢包吞吐提升 `+22% ~ +55%`，50ms RTT 16 MiB 公网 MTU 吞吐提升 `+7.5%`，2 万次 64B 小包写入分配次数减少 `69.5%`，64 连接默认内存峰值基本持平（PR #32，commit `2c9b405`）。
