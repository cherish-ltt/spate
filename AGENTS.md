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

- **文档数据留存分层规则**：
  - **`README.md`（及若存在的 `README*.md`，当前无 `README_zh.md` 不凭空新建）**：严格 Current-State Only，**仅保留最新 1 次核心基准结果**（带 RTT 真实弱网主表 + `<details>` 折叠的 0ms 极限参考表），每次更新必须原地替换；**严禁**出现历史版本对比列、涨跌幅引用块或 Stage 战报。
  - **`docs/benchmarks.md`（唯一允许 2 版滚动对照的常驻基准文档）**：实行 **“上一次（Previous）+ 最新（Latest）”2 版滚动对照窗口**：
    - 顶部放置双版本元信息栏（`Previous` vs `Latest`：Git SHA、时间、内核、Rust 版本、硬件环境）；
    - 正文展示本次 **Latest** 完整四层正交矩阵 + 0ms 极限矩阵 + Criterion + 内存探针 + 测试套件表，核心列（Goodput / 延迟 / 重传率）内联显示 `vs Previous` 的 `Δ`；
    - 文末通过 `<details><summary>上一次完整基准快照（Previous: ...）</summary>` 保留上一版完整快照；
    - 再次更新时自动淘汰更早历史，**严禁**堆积第 3 版或按 Stage / commit 不断往后追加流水账；
    - 跨拓扑、跨环境或口径不一致项**严禁**强算 `Δ%`，必须显式标注 `新增` 或 `口径变更`；
    - 结构化基准双槽位瘦身 JSON 统一落库于 `docs/bench_results/{previous,latest}.json`（仅保留 `meta + aggregate + summary`，剥离逐轮 `rounds` 原始数组，单文件 `< 30 KB`），仅在 `--profile standard` 全量 SHA-256 校验通过后由 `--rotate docs/bench_results` 自动轮转（`quick` 或失败严禁轮转）。
  - **其余常驻技术文档（`docs/protocol.md`、`docs/architecture.md`、`docs/production-guide.md`、`docs/blackbox-testing.md`）**：严格 Current-State Only，只描述当前版本的能力与架构，每次更新原地替换。
  - **演进归档（`docs/update/unreleased.md` 与 `docs/update/v<版本号>.md`）**：唯一承接长周期版本演进记录、逐条改动摘要与对应 commit hash 的载体。
- **README 精简原则**：
  - `README.md` 保持精简、清晰、结构稳定，一般情况下不大修整体框架，只包含：项目定位、精简的核心特性列表、构建与运行、快速上手、精简的当前态核心性能摘要表（带 RTT 主表 + `<details>` 折叠的 0ms 极限参考表）、补充文档索引（含 `<details><summary>版本更新日志</summary> ... </details>` 折叠列表）、贡献指南与许可证。
  - **禁止**在 `README.md` 堆砌冗长的内部实现参数流水账、内部 Stage 编号、commit hash 对比、临时调优叙事或“较上一版提升 +xx%”引用块；详细机制与完整数据统一以链接引导至 `docs/` 专项文档。
- **强约束审查项**：
  - 后续所有 PR 审查（含 `pr-review-merge`）若发现往 `README*` 或非 `docs/benchmarks.md` 的常驻文档追加历史版本对比列/战报，或在 `docs/benchmarks.md` 堆积第 3 版历史/按 Stage 追加流水账/对异构口径强算 `Δ%`，**一律打回整改**。

### 11.2 crates.io 发布工作流规范

- `.github/workflows/cargo-publish.yml` 中的工具链安装方式必须与 `.github/workflows/rust-ci.yml` 保持一致，统一使用 `dtolnay/rust-toolchain@master` 配合 `with: toolchain: "1.101.0"`（避免直接引用失效或非标准版本 tag）。
- 发布命令**必须**使用干净的 `cargo publish`，禁止附带 `--allow-dirty`，防止 CI 打包未跟踪或未提交文件。

### 11.3 异步测试确定性与文档同步规范

- **禁止**在异步网络/I/O 测试中使用固定时长 `tokio::time::sleep(...)` 等待事件就绪（在高负载或 CI 调度抖动下易出现竞态失败）；必须改用事件驱动等待机制（如先清空就绪状态后调用 `socket.readable().await` + `timeout`、channel 信号或显式通知）。
- 连接生命周期回归通过有超时保护的 `Connection::closed()` 或实际收发事件等待状态变化。保活既要验证正常对端跨过空闲时限仍可传输，也要验证对端静默时探测和重传不会阻止本端回收。
- 每次增删基准测试场景（`benches/`、`scripts/orb_wan_bench.sh`、`examples/wan_netem_bench.rs`）或新增端到端/回归测试（`tests/`）时，必须同步更新 `docs/benchmarks.md`、`AGENTS.md` 等对应文档的场景枚举、测试计数与复现命令，确保文档与实际代码完全一致。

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

### 11.6 发布标签（Tag）与禁止创建 GitHub Release 规范

- 发布版本打 Git Tag 时，**必须**使用附注标签（`git tag -a v<版本号> -m "..."`），禁止使用无描述的轻量标签。
- 标签内容须包含简短的版本介绍：首行写 `Release v<版本号>: <简短主题>`，正文以精简要点列出核心变更、实测指标与验证状态（可参照 `v0.1.2026121723`、`v0.1.2026121809`）。
- **仅发布 Git Tag，严禁创建 GitHub Release**：发版流程在合并版本提交后仅需推送符合上述规范的附注 Git Tag（用于触发 `.github/workflows/cargo-publish.yml` 自动发布至 crates.io），**禁止**调用 `gh release create` 或在 GitHub 网页/API 额外创建 GitHub Release（除非维护者当次明确要求）。

### 11.7 高 RTT 性能与黑盒测试规范

- **禁止**仅以本地回环 0 RTT 测试作为性能/延迟验收依据；任何涉及发送调度、ACK、PTO/RTO、拥塞窗口、PMTU、乱序重组或重传路径的改动，必须通过带 RTT 的黑盒测试或基准测试。
- 带 RTT 测试必须至少覆盖 `10ms`、`50ms`、`100ms`、`200ms`、`300ms` RTT（单向延迟按 `RTT / 2` 注入，使用本地 UDP 延迟代理），并校验数据完整性、延迟上限、吞吐/窗口行为与异常重传。
- 延迟代理自身使用 `tokio::time::sleep` 模拟链路延迟不属于“等待事件就绪”；测试等待数据/事件仍必须使用 `tokio::time::timeout` 或事件驱动机制，禁止用固定 `sleep` 等待连接或数据就绪。
- 默认测试套件必须包含带 RTT 黑盒测试（`tests/blackbox_rtt_test.rs`）；`benches/spate_bench.rs` 的 RTT 基准组（`spate_rtt_latency`、`spate_rtt_throughput`、`spate_rtt_internet_mtu_throughput`、`spate_rtt_large_throughput`，共 17 项）及统一 `16 MiB` 的 0ms 回环基准组（`spate_throughput` + `spate_loss_throughput` 6 档 `0% / 0.1% / 1% / 5% / 10% / 20%`）必须保持可运行。
- 不得通过放宽断言阈值、删除 RTT 场景或改为 `#[ignore]` 来掩盖高 RTT 性能退化；确需调整阈值时，必须在 PR/提交说明与 `docs/benchmarks.md` 中给出实测依据。

### 11.8 性能优先与流量取舍原则（广域网修订）

- Spate 的核心目标是为上层应用提供更快速的网络协议；在可靠性、数据完整性与安全性不降级的前提下，优先追求**广域网带宽受限链路下的真实有效吞吐（Goodput）与低恢复延迟**。
- **广域网带宽受限场景下，降重传与去无效放大优先于盲目冗余发包**：当瓶颈带宽有限且存在真实丢包（1%–20%）时，无意义的重复发包、伪重传或分片雪崩会直接侵占有效带宽并放大队列抖动；只有在实测证明净 Goodput 提升且双向字节放大比可控的前提下，才允许使用适度冗余（如极端高丢包尾包探测）。
- 评估性能改动时应综合考察有效吞吐（Goodput）、重传率（`retx/sent` 与丢包率倍数）、双向总字节放大比（`wire/app`）及恢复延迟；不得以牺牲广域网有效吞吐或引入无界资源增长为代价保留历史激进参数。
- 如需调整默认参数或传输机制，应给出带 RTT 延迟代理及 OrbStack Linux 广域网 `tc netem` 弱网矩阵的同口径实测依据，并同步更新文档。

### 11.9 RTT 优先的性能验收与内存取舍原则

- 性能优化与验收以**标准真实弱网四层正交矩阵**（OrbStack Debian 13 `ip netns` + veth `MTU 1500B` + `tc netem`，覆盖 `10/50/100/200/300ms` RTT、`0–20%` 丢包、`1KB–64M` 载荷、抖动/乱序/突发、浅队列与多连接公平性）与本地带 RTT 延迟代理测试为主要依据；**0ms RTT / 0 抖动极限矩阵**（`--mode loopback-limit` 与 Criterion `16 MiB` 6 档）作为非主要验收记录，不作为主要验收红线。
- 禁止以追求 0ms 极限吞吐为由牺牲每连接内存占用或真实弱网延迟/吞吐；涉及内存占用、发送缓冲、排队调度、写块粒度或默认参数的改动，必须按 `§11.1` 双版本滚动窗口规则更新 `docs/bench_results/{previous,latest}.json` 与 `docs/benchmarks.md`（Latest 主表内联 `Δ` + 折叠 Previous 快照），并在 `README.md` 仅原地替换最新 1 次精简摘要，长周期演进记录同步至 `docs/update/unreleased.md`。
- 带 RTT 黑盒测试的延迟上限、完整性、重传阈值不得放宽；RTT 基准中位耗时/吞吐波动应控制在 5% 以内，超出需回退或给出实测依据并经维护者确认。
- 高并发/多连接场景默认配置应优先控制每连接内存，使默认 `max_connections` 下的总内存可估算、可承受（配合 `examples/inflight_mem_probe.rs` 64 连接 RSS 护栏）；高带宽高延迟大文件场景通过显式调大发送缓冲/在途预算实现。
- `README.md` 的性能概览以带 RTT 真实弱网实测结果为主表并作为后续更新重点；0ms 极限表保留但折叠展示（`<details>`），不作为主要验收与宣传指标。

### 11.10 标准真实弱网 + 0ms 极限 Bench 矩阵与隔离环境测试规范

- **测试环境要求**：
  - 涉及公网 MTU（`1500B` / UDP 载荷 ≤ `1472B`）、弱网吞吐、重传率、发包节奏（Pacing）、抖动/乱序、浅队列或内核 UDP 缓冲交互的实测验证，**必须在隔离的 Linux 模拟环境（标准为 OrbStack Debian 13，`ip netns` + veth `MTU 1500B` + `tc clsact` 丢弃 IPv4 `MF=1` 分片 + 双向 `tc netem` + 全量 SHA-256 校验）中执行**，避免依赖本机回环巨帧或污染宿主机网络状态。
  - 若当前环境确实找不到可用的隔离模拟环境，**必须先向用户询问**是否同意直接在当前环境进行模拟测试；经用户同意后方可执行，且**测试结束后必须将当前环境完整恢复至测试前原样**（不残留临时网络规则、sysctl 参数、临时目录或构建产物）。
- **标准四层正交矩阵 + 0ms 极限矩阵（统一入口：`scripts/orb_wan_bench.sh` + `examples/wan_netem_bench.rs`）**：
  - **Layer A（核心 WAN 稳态矩阵，26 档，`100 Mbps`、MTU `1500B`、`limit=10000`、0 抖动、单连接）**：
    - `data`（22 档）：`100ms` & `200ms` 全 6 档丢包（`0 / 0.1 / 1 / 5 / 10 / 20%`，`duration=5s`）= 12 档；`10 / 50ms` 关键 3 档（`0 / 1 / 10%`，`duration=3s`）+ `300ms` 4 档（`0 / 1 / 10 / 20%`，`duration=5s`）= 10 档；
    - `bidir`（4 档，`duration=5s`）：`100ms/5%`、`100ms/20%`、`200ms/5%`、`200ms/10%`；
    - 汇总指标同时输出 `full_geomean_goodput_mib_s` 与向后兼容原 12 档的 `legacy_12_geomean_goodput_mib_s`。
  - **Layer B（载荷梯度矩阵，覆盖 `1KB / 4KB / 64KB / 1M / 16M / 64M`）**：
    - **B1 短流冷热延迟**：`1KB / 4KB / 64KB` 在 `100ms & 200ms × 0% / 5%`（`100 Mbps`），单进程连续迭代 `--msg-iters 20`，分别测 `cold` / `warm_same` / `warm_new`，主看 `P50 / P95 / Max (ms)`、重传率与 RSS；
    - **B2 窗口爬升与大文件**：`1 MiB` & `16 MiB` 在 `100 Mbps / 100ms × 0% / 1% / 5% / 10%`（8 档 × 3 轮）；`64 MiB` 专用于 `500 Mbps / 100ms & 200ms × 0% / 5%`（`limit=50000`，4 档 × 3 轮）。
  - **Layer C（真实弱网关键专项）**：
    - **C1 抖动 / 乱序 / 突发**（`100 Mbps`，启用抖动/乱序时采用 `tbf latency 20ms + child netem` 避免双层深缓冲污染，抖动显式使用 `distribution normal`，并含同拓扑零扰动对照 `100ms/0%`）：`50ms ±5ms (0%)`、`100ms ±10ms (0% & 1%)`、`200ms ±20ms (0%)`、纯乱序 `100ms/0% reorder 5% & 15%`、突发相关丢包 `100ms/5% loss 25%`；
    - **C2 浅队列 / BDP 瓶颈**（`100ms/0%`）：`100Mbps lim=850 (~1×BDP)`、`100Mbps lim=250 (~0.3×BDP)`、`100Mbps lim=150`、`500Mbps lim=2000 (~0.48×BDP)`；
    - **C3 多连接并发与公平性**：`500Mbps / 100ms / 1% / data` 下 `1 / 4 / 8 conns`，报聚合 Goodput、Jain's Fairness Index、最慢流吞吐、两端 CPU 与峰值 RSS（并配合 `examples/inflight_mem_probe.rs` 验证 64 连接 RSS 上限）。
  - **Layer D（非主要验收：0ms RTT / 0 抖动极限矩阵，双轨对齐）**：
    - **主载体（`--mode loopback-limit`）**：隔离 `ip netns` veth、`MTU 1500B`、跳过 `delay` 参数、0 jitter、`--rate-mbps 0`、`duration=3s × 3`、`64 KiB/写`，单连接 6 档丢包（`0 / 0.1 / 1 / 5 / 10 / 20%`）+ 4 连接 2 档（`0% / 5%`）= 8 档；
    - **辅助微基准（`benches/spate_bench.rs`）**：`spate_throughput` 与 `spate_loss_throughput` 统一 `16 MiB` 载荷、覆盖 `0% / 0.1% / 1% / 5% / 10% / 20%` 6 档。
- **标准入口命令与验收指标口径**：
  - 日常 PR 快速回归（~2–3 分钟，1 轮，禁止 `--rotate`）：`./scripts/orb_wan_bench.sh --profile quick`
  - 全量标准矩阵实测并轮转双槽位 JSON（3 轮中位数，全量 SHA-256）：`./scripts/orb_wan_bench.sh --profile standard --rotate docs/bench_results`
  - 独立 0ms 极限矩阵：`./scripts/orb_wan_bench.sh --mode loopback-limit`
  - 离线渲染双版本对照 Markdown：`./scripts/orb_wan_bench.sh --render-md docs/bench_results/previous.json docs/bench_results/latest.json`
  - Criterion 微基准：`cargo bench --bench spate_bench -- "spate_rtt" --sample-size 10`、`cargo bench --bench spate_bench -- "spate_throughput|spate_loss_throughput" --sample-size 10`
  - 64 连接内存探针：`cargo run --release --example inflight_mem_probe`
  - 核心验收指标：唯一场景键 `scenario_id`（含 `suite / topology / rate / queue_limit / rtt / loss / dir / jitter / reorder / payload / conns`）、Goodput（`MiB/s` & `Mbps`）、短流 `P50 / P95 / Max (ms)`、`retx/sent` 与丢包倍数（`0%` 记 `N/A`）、单/双向 `wire/app`、基于实际 `pmtu_chunk_size` 的 `pkt_amplification`、双向 `kpps`、两端 CPU% 与 `cpu_ms_per_mib`、`ΔRTT = srtt_ms - rtt_ms`、多连接 Jain's Fairness Index 与最慢流吞吐、峰值 RSS（`VmHWM`）与同刻总缓冲峰值、`spurious_retransmissions`、按 CID 逐连接独立校验的 SHA-256。

### 11.11 标准 QUIC（RFC 9000 / RFC 9001）兼容、`quinn` 真实互通与性能不退化红线

- **1. 标准 QUIC v1 唯一默认主路径（零旁路 / 零伪装）**：
  - Spate 线协议必须 100% 兼容标准 QUIC v1（RFC 9000 / RFC 9001 / RFC 9002）。默认通信主路径即直接运行标准 QUIC v1 Long/Short Header、TLS 1.3 加密握手与密钥调度（`Initial` / `Handshake` / `1-RTT` 包号空间）、Header Protection、标准 VarInt 与标准帧格式（含 `PADDING`、`PING`、`ACK`、`CRYPTO`、`STREAM`、`MAX_DATA`、`MAX_STREAM_DATA`、`MAX_STREAMS`、`PATH_CHALLENGE`、`PATH_RESPONSE`、`CONNECTION_CLOSE`、`HANDSHAKE_DONE` 等）以及标准 Transport Parameters。
  - 支持配置标准 ALPN（如 `"h3"` 或自定义应用协议）以具备标准 QUIC 线特征；同时须严格区分传输层兼容与 HTTP/3 应用协议——仅配置自有 ALPN 不等同于实现 HTTP/3，若对外宣称支持 `h3` 须另行通过 RFC 9114 控制流、`SETTINGS` 与真实请求/响应验证，且不得虚构或承诺运营商 QoS 绕过效果。
  - **严禁双轨旁路或伪装外壳**：禁止保留“Spate 自互通走明文/私有协议、仅遇到 `quinn` 时才切换 QUIC”的双轨作弊路径，禁止通过 feature flag 或隐藏开关绕过标准 QUIC 跑基准测试；基准测试、默认连接与跨库互通必须使用同一套标准 QUIC v1 正式协议栈。
- **2. `quinn` 双向真实互通强制自动化测试（纳入默认 `cargo test`，严禁 `#[ignore]`）**：
  - 默认测试套件必须包含 `tests/quic_quinn_interop_test.rs`，在 `[dev-dependencies]` 中引入**未修改的标准 `quinn` 库**（禁止对 `quinn` 打本地补丁迁就非标准行为），纳入 `cargo test --workspace --all-features` 默认执行，**严禁**标记 `#[ignore]` 或在 CI 中跳过。
  - 必须双向覆盖 **`Spate Client ↔ quinn Server`** 与 **`quinn Client ↔ Spate Server`** 两个方向，并至少自动化验证以下场景：
    - **TLS 1.3 握手与负向校验**：正常证书链校验通过、错误证书 / 不信任 CA 必须拒连；ALPN 匹配通过、ALPN 不匹配必须拒连；
    - **多流并发读写与完整性校验**：并发多条双向/单向流（同时覆盖小包与跨流控窗口的大流）收发，逐流校验长度与 SHA-256 摘要；
    - **流控与连接生命周期**：半关闭（`FIN`）、流控背压（`MAX_DATA` / `MAX_STREAM_DATA`）及 `CONNECTION_CLOSE` 错误码与 reason 准确传递；
    - **弱网代理跨库传输**：挂载 `tests/common/rtt_proxy.rs`（注入 RTT + 丢包 + `1472B` MTU 约束）完成 `Spate ↔ quinn` 双向大数据传输与 SHA-256 校验；
    - **连接迁移互通**：客户端切换本地 UDP 端口/socket 迁移后，触发并完成标准 `PATH_CHALLENGE` / `PATH_RESPONSE` 路径验证，不断流完成传输。
- **3. 原始 UDP 线报文真伪审计（Wire Sniffer Anti-Cheat）**：
  - 针对**默认 `Spate ↔ Spate` 通信路径**，必须包含纳入默认测试套件（严禁 `#[ignore]`）的自动化原始 UDP 抓包审计测试，在代理/拦截层直接对真实 UDP 线报文做结构与密文断言：
    - **Client Initial 包（RFC 9000 §17.2 & §14.1）**：必须为 Long Header（首字节 `bit 7 = 1`）、Fixed Bit 置 `1`（`bit 6 = 1`）、Version 字段精确等于 QUIC v1 `0x00000001`，且包含 Client Initial 的首个 UDP 数据报总载荷 `≥ 1200B`；
    - **1-RTT 稳态应用包（RFC 9000 §17.3）**：必须为 1-RTT Short Header（首字节 `bit 7 = 0`、`bit 6 = 1`），且载荷为真实 TLS 1.3 AEAD 密文而非明文业务帧（审计须验证无明文业务特征串、具备高熵密文特征如香农熵 `> 7.8 bits/byte`，并结合端侧已认证 1-RTT `STREAM` 事件交叉核实）。
- **4. 性能基线与回退红线（严禁引用明文基线，以当前 `main` + 文档记录最高值为准）**：
  - **禁止一切明文基线**：任何文档（`AGENTS.md`、`README.md`、`docs/` 等）、PR 说明、基准对比与验收门禁，**一律禁止**引用或锚定历史明文版本（如早期非 QUIC 明文协议提交 `cd2d127` / `ac74661`）的吞吐、重传、放大比或内存数值作为红线或对比基线；历史明文数据已永久作废。
  - **动态滚动基线判定规则**：每轮性能验收基线必须按以下方式确定——
    1. 先在隔离 Linux 相同环境与配置下，基于**当前 `main` 分支最新提交**实测一次完整基准数据；
    2. 同时结合仓库文档（`docs/benchmarks.md` 与 `docs/bench_results/{previous,latest}.json`）记录的既有标准 QUIC v1 基准数据，**取两者中较优者（最高值：吞吐取更高、重传/放大比/内存取更低）作为本轮对比基线**；
    3. 严禁不同 GSO/GRO 卸载状态或不同测试环境混比，必须明确记录隔离 Linux 实测时的实际硬件、内核与卸载状态。
  - **5% 回退红线与重大收益权衡例外**：
    - 常规改动在核心验收矩阵（Layer A / B2 / C）及关键单档上的有效吞吐、重传率与每连接内存相对上述动态基线**不得回退超过 5%**（基线为真零重传的 `0%` 丢包档不得放宽为异常非零重传）；
    - **可接受的权衡例外**：若某项改动带来了**重大且可量化的性能/内存/可靠性进步**（例如浅队列吞吐翻倍、高并发内存大幅压降、极限吞吐大幅跃升等），由此引发局部非核心档位或次要指标出现小幅回退时，**允许在明确披露实测前后对比数据、说明根因与收益/代价权衡后，经评审确认放行**，不搞僵化一刀切。
  - **诚实计时与统计口径**：
    - `Connection::flush()` 及基准传输终点计时**必须等待对端实际 ACK 确认**，严禁退化为本地发送缓冲入队即返回；
    - Layer B1 短流首次无票据冷连接（1-RTT TLS 1.3 握手）受 RFC 9001 §4 物理下界（`≥ 2×RTT`：1 RTT 建连握手 + 1 RTT 应用往返）约束，**必须保留真冷连原始计时口径如实测报**，并单独列报 `0-RTT` 会话恢复与 `warm_same` / `warm_new` 稳态数据；**严禁**通过隐藏预热、偷换会话票据、扣除握手耗时或切回非 QUIC 路径来伪造冷连绿灯；
    - 重传率统计必须基于实际重发的数据/控制报文计数，严禁以丢包估计值替代真实重传统计。
  - **64 连接内存探针与全局有界内存池护栏**：
    - 必须保留 `global_buffer_bytes = 256 MiB` 全局动态弹性预算池与单连接封顶约束（先预留再授信；缩容仅停止新增授信，不得违反 RFC 9000 §4.1 撤回已通告的 `MAX_DATA`）；
    - 每连接内存（`examples/inflight_mem_probe.rs`，64 连接 release）同样遵循上述动态基线规则（对照当前 `main` 实测与 `docs/benchmarks.md` 记录的 QUIC v1 最优值），不得出现每连接内存与峰值 RSS 失控退化。
- **5. 文档规范与双版本滚动对照**：
  - 严格遵守 `§11.1` 文档留存分层规则：`README.md` 仅展示最新 1 次核心基准结果（原地替换，严禁历史对比列或 Stage 战报）；`docs/benchmarks.md` 仅保留 `Previous` vs `Latest` 2 版滚动对照窗口，严禁堆积第 3 版历史；`docs/bench_results/{previous,latest}.json` 仅在 `--profile standard` 全量 97 档 SHA-256 校验与上述门禁核查通过后方可由 `--rotate` 轮转（`--profile quick` 或失败严禁轮转）。

