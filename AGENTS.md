# AGENTS.md

本文件定义了本项目的 Rust 开发规范与自动化流程。所有贡献者必须严格遵守，并在每次修改代码后及时更新本文件（如有新增规范或调整）。

---

## 1. Git 提交规范

- **范围**：每次提交应独立且完整地对应一个逻辑变更（如单一功能点、缺陷修复或配置调整），禁止混合多个不相关改动；按功能批次顺序组织，单次提交代码变动量建议控制在 300 行以内(仅建议，非强制，可适当突破)，避免大批量改动挤在同一条提交信息中。
- **格式**：`<type>: <中文描述>`
- **常用 type**：
  - `feat` – 新功能
  - `fix` – 修复 bug
  - `docs` – 文档更新
  - `style` – 代码格式（不影响逻辑）
  - `refactor` – 重构
  - `perf` – 性能优化
  - `test` – 测试相关
  - `build` – 构建系统或外部依赖变更
  - `ci` – CI 配置变更
  - `chore` – 杂项（如工具、配置等）
  - `revert` – 回退提交

示例：`feat: 添加用户登录接口`

---

## 2. Rust CI 标准（GitHub Actions）

确保 `.github/workflows/rust-ci.yml` 存在，内容如下：

```yaml
name: Rust CI

on:
  push:
    branches: [ "main", "master" ]
    paths:
      - "**.rs"
      - "**.proto"
      - "**/Cargo.toml"
      - "**/Cargo.lock"
      - ".rustfmt.toml"
      - ".clippy.toml"
      - "rust-toolchain.toml"
      - ".github/workflows/rust-ci.yml"
  pull_request:
    branches: [ "main", "master" ]
    paths:
      - "**.rs"
      - "**.proto"
      - "**/Cargo.toml"
      - "**/Cargo.lock"
      - ".rustfmt.toml"
      - ".clippy.toml"
      - "rust-toolchain.toml"
      - ".github/workflows/rust-ci.yml"

env:
  CARGO_TERM_COLOR: always

concurrency:
  group: ${{ github.workflow }}-${{ github.ref }}
  cancel-in-progress: true

jobs:
  check:
    name: Check & Test
    runs-on: ubuntu-latest
    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Install Rust toolchain
        uses: dtolnay/rust-toolchain@master
        with:
          toolchain: "1.101.0"
          components: rustfmt, clippy

      - name: Show rustup info
        run: rustup show

      - name: Cache Cargo dependencies
        uses: Swatinem/rust-cache@v2

      - name: Check formatting
        run: cargo fmt --all -- --check

      - name: Run Clippy (lints)
        run: cargo clippy --workspace --all-targets --all-features -- -D warnings

      - name: Check (fast compile)
        run: cargo check --workspace --all-features --verbose

      - name: Build the project
        run: cargo build --workspace --all-features --verbose

      - name: Run tests
        run: cargo test --workspace --all-features --verbose
```

---

## 3. Cargo.toml 配置

- 必须包含完整的包元数据（满足可发布到 [crates.io](https://crates.io) 的要求），例如：
  - `name`、`version`、`edition`、`authors`、`description`、`license`、`repository` 等。
- 依赖项必须**归类**，使用 `#` 注释说明每组依赖的用途。
- **版本与特性约束（区分库 crate 与应用 crate）**：
  - **可发布库 crate（`[lib]`）**：`[dependencies]` **必须**使用 SemVer 兼容约束（如 `bytes = "1.12.2"`），禁止使用 `=` 锁死具体版本（避免与下游产生版本冲突，确定性构建由 `Cargo.lock` 保障）；且 **禁止** 开启 `features = ["full"]` 等全量特性，必须收敛为最小必需特性集（如测试/基准才需要的 `rt-multi-thread` 等特性应放入 `[dev-dependencies]`）。
  - **终端应用 / 二进制 crate（`[[bin]]`）**：可使用 `version = "=x.y.z"` 锁定具体版本。
- 使用 `edition = "2024"` 以及环境中的 Rust 版本，例如：`rust-version = "1.101.0"`。

示例结构（库 crate）：

```toml
[package]
name = "my_crate"
version = "0.1.0"
edition = "2024"
rust-version = "1.101.0"
authors = ["Your Name <email@example.com>"]
description = "A short description"
license = "MIT OR Apache-2.0"
repository = "https://github.com/your/repo"

# 核心依赖
[dependencies]
# 序列化
serde = { version = "1.0.210", features = ["derive"] }

# 异步运行时与网络 I/O（最小必需特性集）
tokio = { version = "1.54.1", features = ["io-util", "macros", "net", "rt", "sync", "time"] }

# 开发依赖
[dev-dependencies]
# 测试与基准所需多线程运行时
tokio = { version = "1.54.1", features = ["rt-multi-thread"] }
# 基准测试
criterion = { version = "0.5.1" }

# 编译优化配置
[profile.dev]
opt-level = 1
[profile.dev.package."*"]
opt-level = 3
```

---

## 4. 代码格式化（.rustfmt.toml）

项目根目录必须包含 `.rustfmt.toml`，内容如下：

```toml
edition = "2024"
style_edition = "2024"
max_width = 100
use_small_heuristics = "Max"
tab_spaces = 4
reorder_imports = true
reorder_modules = true
newline_style = "Auto"
match_block_trailing_comma = true
merge_derives = false
use_field_init_shorthand = true
```

- 当 `rust-toolchain.toml` 锁定的是 `stable` 工具链（如 `1.101.0`）时，`.rustfmt.toml` **禁止**包含仅限 `nightly` 通道的选项（例如 `group_imports`、`imports_granularity` 等）。
- 所有代码必须通过 `cargo fmt --all -- --check` 检查，且不得产生任何警告。

---

## 5. Clippy 配置（.clippy.toml）

项目根目录必须包含 `.clippy.toml`，内容如下：

```toml
# ── Clippy Configuration ──
cognitive-complexity-threshold = 15
too-many-arguments-threshold = 5
too-many-lines-threshold = 30
allow-unwrap-in-tests = true
msrv = "1.101.0"
```

所有代码必须通过 `cargo clippy --all-targets -- -D warnings` 检查，无警告。

---

## 6. rust-toolchain 配置（rust-toolchain.toml）

项目根目录必须包含 `rust-toolchain.toml`，内容如下：

```toml
[toolchain]
channel = "1.101.0"
```

---

## 7. README.md

- 每次完成任务后需及时更新 `README.md`，至少包含：
  - 项目简介
  - 构建与运行说明
  - 主要功能或使用示例
  - 贡献指南（引用本 AGENTS.md）

---

## 8. .gitignore

必须排除以下内容（示例）：

```
# Rust
/target/
**/*.rs.bk
*.pdb

# macOS
.DS_Store

# IDE
.vscode/
.idea/
*.swp
```

---

## 9. 项目结构

- **使用DDD+洋葱结构，严格遵循此结构开发(非强制或必须)**
- **禁止单`mod.rs`文件写入大量代码，代码较多时候将代码拆分到更小的带具体名称的代码文件中(如 utils.rs)**
- **保持单代码文件简洁和更细致的 crate 划分以加速增量编译**
- `src/connection/mod.rs` 仅用于模块声明和重导出；事件循环在 `actor.rs`，收包、流控、发送调度与报文发送分别在 `actor/` 下维护（见[连接模块分工](docs/architecture.md)）。
- `Stream` 与 `into_split()` 共用 `RecvStream` / `SendStream` 的读写和关闭实现；调整流生命周期时须同时验证整流、独立半关闭、满通道与配额回收。
- 扩展 `ConnectionStats` / `EndpointStats` 时复用现有状态，按批次或状态变化更新原子指标，保持 `stats()` 无锁，并同步[统计口径与兼容性说明](docs/production-guide.md#3-实时遥测)。

---

## 10. 通用原则

- **保持本文件（AGENTS.md）更新**：每次修正代码或引入新规范后，请同步更新此文档。
- **所有变更**必须通过 CI 检查（格式、lint、构建、测试）。
- **版本锁定**：工具链与开发环境保持同步，当前固定为 Rust `1.101.0`，也是最低支持版本（MSRV）。升级时同步 `rust-toolchain.toml`、`Cargo.toml`、`.clippy.toml`、CI、发布工作流及 README。
- **遵循设计**：改动必须遵循原有结构设计，不得私自添加和修改，除非用户发出明确重构指令。
- **后续开发追加 AGENTS.md 内容**：写入对应追加章节。
- **测试**：编写单元测试，如果已经安装`cargo-llvm-cov`则检测测试覆盖率>=80%。
- **隐私**：任何文件/代码/图片/视频，应注意避免隐私泄露。(只关注项目文件本身，不关注 git 等外部工具)
- **git hooks**：如有`.pre-commit-config.yaml`则自动完成钩子检查建议内容

---

**本文件是项目的“开发宪法”，所有 pull request 和代码审查均应参照其内容。**

## 11. 其他追加内容

### 11.1 README 及附加文档内容更新规则

- **现状优先、原地替换（Current-State Only）**：
  - `README.md`（及未来可能新增的 `README*.md`）与常驻技术/基准文档（`docs/benchmarks.md`、`docs/protocol.md`、`docs/architecture.md`、`docs/production-guide.md`、`docs/blackbox-testing.md`）**只描述当前版本的能力、架构与最新实测数据**。
  - 每次优化或版本更新时，必须**原地替换**原有旧数据与旧结论；**严禁**以 `> **最新 xxx 优化（较 vX.Y / main@xxxx 复测）**`、`Stage 1–N`、`§2.12 (commit1 → commit2)` 等形式不断追加阶段性战报引用块、历史版本对比列或按提交堆砌的流水账小节。
- **README 精简原则**：
  - `README.md` 保持精简、清晰、结构稳定，一般情况下不大修整体框架，只包含：项目定位、精简的核心特性列表、构建与运行、快速上手、精简的当前态核心性能摘要表（带 RTT 主表 + `<details>` 折叠的 0 RTT 参考表）、补充文档索引（含 `<details><summary>版本更新日志</summary> ... </details>` 折叠列表）、贡献指南与许可证。
  - **禁止**在 `README.md` 堆砌冗长的内部实现参数流水账、内部 Stage 编号、commit hash 对比、临时调优叙事或“较上一版提升 +xx%”引用块；详细机制与完整数据统一以链接引导至 `docs/` 专项文档。
- **职责分层清晰**：
  - `README.md`：项目门面与当前态精简总览；
  - `docs/benchmarks.md`、`docs/blackbox-testing.md`、`docs/protocol.md`、`docs/architecture.md`、`docs/production-guide.md`：当前版本的完整技术说明、完整基准数据、测试环境与复现命令，按稳定主题维度组织，**禁止**按 Stage / commit 不断往后追加历史流水账；
  - `docs/update/unreleased.md` 与 `docs/update/v<版本号>.md`：唯一承接“相较于上一版本做了什么改动、对应 commit hash 及历史版本演进对比”的载体。
- **强约束审查项**：
  - 后续所有 PR 审查（含 `pr-review-merge`）若发现往 `README*` 或 `docs/` 常驻文档追加“较 xxx 提升了 xxx / main@xxx 战报 / Stage N 演进块”或历史版本对比列，**一律打回整改**。

### 11.2 crates.io 发布工作流规范

- `.github/workflows/cargo-publish.yml` 中的工具链安装方式必须与 `.github/workflows/rust-ci.yml` 保持一致，统一使用 `dtolnay/rust-toolchain@master` 配合 `with: toolchain: "1.101.0"`（避免直接引用失效或非标准版本 tag）。
- 发布命令**必须**使用干净的 `cargo publish`，禁止附带 `--allow-dirty`，防止 CI 打包未跟踪或未提交文件。

### 11.3 异步测试确定性与文档同步规范

- **禁止**在异步网络/I/O 测试中使用固定时长 `tokio::time::sleep(...)` 等待事件就绪（在高负载或 CI 调度抖动下易出现竞态失败）；必须改用事件驱动等待机制（如先清空就绪状态后调用 `socket.readable().await` + `timeout`、channel 信号或显式通知）。
- 连接生命周期回归通过有超时保护的 `Connection::closed()` 或实际收发事件等待状态变化。保活既要验证正常对端跨过空闲时限仍可传输，也要验证对端静默时探测和重传不会阻止本端回收。
- 每次增删基准测试场景（`benches/`）或新增端到端/回归测试（`tests/`）时，必须同步更新 `docs/benchmarks.md` 等对应文档的场景枚举、测试计数与回归说明，确保文档与实际代码完全一致。

### 11.4 版本更新记录规范

- 未发布版本的改动统一记录在 `docs/update/unreleased.md`，按条目累积，不单独创建版本文件；每次产生尚未发版的改动时都应同步更新该文件。
- `unreleased.md` 中的每条改动记录必须附带对应 commit hash（短哈希或完整哈希均可，如 `（commit a960e04）`）；同一改动有后续补充提交时，应更新或追加对应哈希。
- 每次发布新版本时，必须将 `docs/update/unreleased.md` 中的内容整理并入对应版本号的 `v<x.x.x>.md`（或 `<x.x.x>.md`）更新日志（如 [docs/update/v0.1.2026121723.md](docs/update/v0.1.2026121723.md)），完整记录主要变更、实测性能基准与测试覆盖率结果及兼容性说明；随后清空 `unreleased.md`（保留标题与说明骨架）并更新其中标注的当前已发布版本。
- 发布新版本后，必须在 `README.md` 补充文档的折叠更新日志列表中保留新版本日志入口链接。

### 11.5 版本号格式规范

- 项目版本号统一采用 `v<major>.<minor>.<YYYYMMDDHH>` 格式（例如 `v0.1.2026121809`，对应 `Cargo.toml` 中的 `0.1.2026121809`），其中末位 10 位时间戳严格按 **UTC 时间** 编码：
  - `2026`（4 位）：年（UTC）
  - `12`（2 位）：月（UTC，`01`–`12`）
  - `18`（2 位）：日（UTC，`01`–`31`）
  - `09`（2 位）：时（UTC，24 小时制 `00`–`23`）
- 若同一 UTC 小时已存在发布版本（如 `v0.2.2026122207`），则在该 10 位时间戳后追加 2 位 UTC 分钟，采用 `v<major>.<minor>.<YYYYMMDDHHMM>` 格式（例如 `v0.2.202612220710`，对应 `Cargo.toml` 中的 `0.2.202612220710`）：
  - `10`（2 位）：分钟（UTC，`00`–`59`），仅在对应小时版本已存在时追加

### 11.6 发布标签（Tag）规范

- 发布版本打 Git Tag 时，**必须**使用附注标签（`git tag -a v<版本号> -m "..."`），禁止使用无描述的轻量标签。
- 标签内容须包含简短的版本介绍：首行写 `Release v<版本号>: <简短主题>`，正文以精简要点列出核心变更、实测指标与验证状态（可参照 `v0.1.2026121723`、`v0.1.2026121809`）。

### 11.7 高 RTT 性能与黑盒测试规范

- **禁止**仅以本地回环 0 RTT 测试作为性能/延迟验收依据；任何涉及发送调度、ACK、PTO/RTO、拥塞窗口、PMTU、乱序重组或重传路径的改动，必须通过带 RTT 的黑盒测试或基准测试。
- 带 RTT 测试必须至少覆盖 `10ms`、`50ms`、`100ms`、`200ms`、`300ms` RTT（单向延迟按 `RTT / 2` 注入，使用本地 UDP 延迟代理），并校验数据完整性、延迟上限、吞吐/窗口行为与异常重传。
- 延迟代理自身使用 `tokio::time::sleep` 模拟链路延迟不属于“等待事件就绪”；测试等待数据/事件仍必须使用 `tokio::time::timeout` 或事件驱动机制，禁止用固定 `sleep` 等待连接或数据就绪。
- 默认测试套件必须包含带 RTT 黑盒测试（`tests/blackbox_rtt_test.rs`）；`benches/spate_bench.rs` 的 RTT 基准组（`spate_rtt_latency`、`spate_rtt_throughput`、`spate_rtt_large_throughput`）必须保持可运行。
- 不得通过放宽断言阈值、删除 RTT 场景或改为 `#[ignore]` 来掩盖高 RTT 性能退化；确需调整阈值时，必须在 PR/提交说明与 `docs/benchmarks.md` 中给出实测依据。

### 11.8 性能优先与流量取舍原则（广域网修订）

- Spate 的核心目标是为上层应用提供更快速的网络协议；在可靠性、数据完整性与安全性不降级的前提下，优先追求**广域网带宽受限链路下的真实有效吞吐（Goodput）与低恢复延迟**。
- **广域网带宽受限场景下，降重传与去无效放大优先于盲目冗余发包**：当瓶颈带宽有限且存在真实丢包（1%–20%）时，无意义的重复发包、伪重传或分片雪崩会直接侵占有效带宽并放大队列抖动；只有在实测证明净 Goodput 提升且双向字节放大比可控的前提下，才允许使用适度冗余（如极端高丢包尾包探测）。
- 评估性能改动时应综合考察有效吞吐（Goodput）、重传率（`retx/sent` 与丢包率倍数）、双向总字节放大比（`wire/app`）及恢复延迟；不得以牺牲广域网有效吞吐或引入无界资源增长为代价保留历史激进参数。
- 如需调整默认参数或传输机制，应给出带 RTT 延迟代理及 OrbStack Linux 广域网 `tc netem` 弱网矩阵的同口径实测依据，并同步更新文档。

### 11.9 RTT 优先的性能验收与内存取舍原则

- 性能优化与验收以带 RTT 的链路场景（`10ms`、`50ms`、`100ms`、`200ms`、`300ms` RTT，单向延迟按 `RTT / 2` 注入）为主要依据；0 RTT 本地回环吞吐仅作记录，不作为主要验收红线。
- 禁止以追求 0 RTT 回环吞吐为由牺牲每连接内存占用或 RTT 场景延迟/吞吐；涉及内存占用、发送缓冲、排队调度、写块粒度或默认参数的改动，必须在 `docs/benchmarks.md` 原地更新 10–300ms RTT 最新实测数据（含 `blackbox_rtt_test` 与 `spate_rtt_latency`/`spate_rtt_throughput`/`spate_rtt_large_throughput`），版本间变化对比统一记入 `docs/update/unreleased.md` 与 PR 描述。
- 带 RTT 黑盒测试的延迟上限、完整性、重传阈值不得放宽；RTT 基准中位耗时/吞吐波动应控制在 5% 以内，超出需回退或给出实测依据并经维护者确认。
- 高并发/多连接场景默认配置应优先控制每连接内存，使默认 `max_connections` 下的总内存可估算、可承受；高带宽高延迟大文件场景通过显式调大发送缓冲/在途预算实现。
- `README.md` 的性能概览以带 RTT 的实测结果为主表并作为后续更新重点；0 RTT 本地回环吞吐表保留但折叠展示（`<details>`），不作为主要验收与宣传指标。

### 11.10 公网 MTU / 网络条件模拟环境测试规范

- 涉及公网 MTU（如 1500B / UDP 载荷 ≤ 1472B）吞吐、重传率、发包节奏（Pacing）或内核 UDP 缓冲交互的实测验证，**优先在隔离的模拟环境（如本地虚拟机 / 容器 / OrbStack Linux 环境等）中执行**，避免依赖本机回环巨帧或污染宿主机网络状态。
- 若当前环境确实找不到可用的隔离模拟环境，**必须先向用户询问**是否同意直接在当前环境进行模拟测试；经用户同意后方可执行，且**测试结束后必须将当前环境完整恢复至测试前原样**（不残留临时网络规则、sysctl 参数、临时目录或构建产物）。
