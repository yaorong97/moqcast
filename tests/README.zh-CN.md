# 测试入口与分层

[English](README.md) · **简体中文** · [文档导航](../docs/zh-CN/README.md)

以下命令从仓库根目录执行。测试用例归属于被测组件；本目录保存共享运行器、
跨端编排、弱网实现、共享测试向量及测试基础设施自身的回归测试。

仓库级测试资产统一放在 `tests/`：`fixtures/` 保存跨语言共享样例，运行器负责启动进程、
构建程序、施加弱网和收集报告。组件内部用例继续跟随 Rust crate 或 Web package；
CI 总检查、构建和发布脚本保留在 `scripts/`，通过本目录的入口执行测试。

## 一键与统一入口

使用 Python 3.10 或更高版本，在仓库根目录执行。建议显式指定 `quick`，以兼容不同版本的 Python 参数解析器。

```sh
# quick 集合包含 Python 工具回归 + 核心 Rust 单元/集成 + Web 构建/类型检查/测试。
python3 tests/runtest.py quick

# 扩展到 CLI、Relay、跨端互通和媒体网络测试，需要完整 Linux 工具链。check 另行执行。
python3 tests/runtest.py all

# 先看执行哪些测试；不检查依赖、不创建目录、不执行命令。
python3 tests/runtest.py all --dry-run

# 也可选择多个测试集合，重复选择会自动去重。
python3 tests/runtest.py rust cli
python3 tests/runtest.py interop
python3 tests/runtest.py e2e --client web
python3 tests/runtest.py weak --client native --backend netem --repeats 3
python3 tests/runtest.py relay --duration 30
python3 tests/runtest.py check
```

| 集合 | 实际执行 | 运行条件 |
|---|---|---|
| `quick` | `infra`、`rust`、`web` | Rust、符合[工作区要求](../package.json)的 Node.js、npm；无需 GStreamer |
| `all` | `quick` + CLI + Relay 探针/小规模压测 + CLI/Web 双向冒烟 + Native/Web 正常网络 E2E 与弱网矩阵 | Linux 及下列全部工具链 |
| `infra` | 测试工具自身的回归 | Python；Linux 专属用例在其他平台跳过 |
| `rust` | workspace 中除 CLI 外的 Rust 测试，包括 HTTP/WS/QUIC 回环集成 | Rust；允许本机监听端口 |
| `web` | 协议生成、SDK 类型检查、两个 Web 应用构建及 SDK/Demo 测试 | Rust、符合[工作区要求](../package.json)的 Node.js、npm |
| `cli` | CLI 单元和配置测试 | GStreamer 开发库；macOS 必要时自动加载 `macos-env.sh` |
| `interop` | 启动本地服务，用 H.264 + Opus 跑 Web → CLI 和 CLI → Web，每个方向覆盖首次发布和同房间重发 | Linux、Rust、符合[工作区要求](../package.json)的 Node.js、npm、支持 H.264 的 Chromium、GStreamer 开发库和媒体插件 |
| `e2e` / `e2e-web` / `e2e-native` | 自动构建并启动本机服务，运行 `clear` 健康网络场景 | 默认 Web；Native 需要 Linux 和 GStreamer 媒体插件 |
| `weak` / `weak-web` / `weak-native` | 自动构建并启动本机服务，运行现有弱网矩阵 | 默认 Web、UDP 后端、每场景一次；可选 netem 和重复次数 |
| `relay` | 自动启动独立回环 Relay，执行 MOQT 内部探针和两种小规模压测 | Rust；使用 release 构建，默认每种压测 10 秒 |
| `check` | [本地检查脚本](../scripts/ci/check.sh)，包含格式、Clippy、协议漂移和 release 构建等检查 | 本地完整检查，不启动 Docker 容器 |

运行器调用原有脚本和组件测试，不复制测试实现。Web 集合自动执行 `npm ci` 和协议生成，
浏览器测试会安装锁定版本 Playwright 对应的 Chromium；使用 `--chromium /absolute/path`
可指定已有浏览器。Linux 的浏览器系统依赖和 GStreamer 插件需提前安装。
netem 还要求 `unshare`、`ip`、`tc`、`ethtool` 及可用的非特权 user/network namespace。

`all` 包含 Linux 专属测试，在 macOS 上会明确报错；可按平台显式选择多个集合。
默认 UDP 下的 Web 矩阵不含需要端点隔离的 `downlink400`，该场景需使用 `--backend netem`。
`#[ignore]` 的可选媒体插件测试、人工 CLI/Web 冒烟、真实摄像头验收
仍按平台文档单独执行；小规模压测结果不代表容量基线。

每次执行创建 `.local/test-output/suite-<UTC 时间>-<随机后缀>/`，含总览 `summary.json`、各集合日志及
专项原始报告，也可用 `--output` 指定一个尚不存在的目录。独立集合失败后继续执行其余集合，
最终任意失败或中断都会返回非零状态；缺少必需工具或平台不支持时会在执行前报错，
不会把未执行的测试算作通过。Ctrl-C 会停止当前进程组并保留部分结果。
本机媒体测试共用固定服务端口，应串行运行；运行器自身也按集合顺序执行。

`interop` 使用模拟摄像头和麦克风，无需真实采集设备。GStreamer 需提供
`videotestsrc`、`audiotestsrc`、`x264enc`、`h264parse`、`avdec_h264`、`opusenc` 和 `opusdec` 等元素。
重发时会启动新的观看端，验证同一房间可重新订阅，不覆盖原观看端的自动恢复。
CLI 观看端验证媒体持续进入 GStreamer 播放管线，使用 `fakesink`，不验证实际音画输出。
四个场景的结果和日志保存在报告目录的 `interop/` 下。

## 测试归属

| 类别 | 位置 | 入口与条件 | 默认 CI |
|---|---|---|---|
| Rust 单元与组件集成 | `crates/**/src/`、`crates/**/tests/`、`services/**/src/` | `cargo test --locked --workspace --exclude moqcast-cli`，包含 HTTP/WS/QUIC 回环测试 | 是 |
| CLI 单元与配置集成 | `apps/cli/src/`、`apps/cli/tests/` | `cargo test --locked -p moqcast-cli`，需要 GStreamer 开发库 | 否，手动运行 |
| Web SDK 与 Demo 单元/组件 | `packages/web-sdk/test/`、`apps/web-demo/test/unit/` | `npm ci && npm test`，需要 Rust 协议生成工具与 符合[工作区要求](../package.json)的 Node.js | 是 |
| 契约与跨语言一致性 | `tests/fixtures/`、SDK `test/protocol-types.ts` | Rust/Web 测试读取共享向量；`npm run build` 检查类型兼容 | 是 |
| 测试基础设施回归 | `tests/infra/` | `sh tests/runners/test-infra.sh`，Python 3.10+；部分用例仅 Linux | 是 |
| 浏览器延迟 E2E | `apps/web-demo/test/e2e/` | `sh tests/runners/latency-e2e.sh`，需要 Playwright/Chromium 和运行中的服务 | 否，手动运行 |
| Native 延迟与弱网 | 本目录 `runners/`、`weak-network/` | 见下文；真实 Native 媒体需要 Linux、CLI 和 GStreamer 插件 | 否，手动运行 |
| Relay 队列/QUIC 压测 | `tools/relay-bench/` | 见[队列压测](../docs/zh-CN/testing/relay-queue-bench.md)和[QUIC 压测](../docs/zh-CN/testing/relay-e2e-bench.md) | 否，手动运行 |
| 内部 MOQT 探针 | `tools/relay-bench/src/bin/moqt-interop.rs` | 见[传输验证](../docs/zh-CN/testing/moqt-interoperability.md)，需要本地 Relay | 否，手动运行 |
| CLI/Web 自动冒烟 | `runners/cli-web-smoke.py`、`apps/web-demo/test/e2e/cli-web-peer.mjs` | `python3 tests/runtest.py interop`，自动启动本地服务 | 否，手动运行 |
| CLI/Web 人工冒烟 | 本目录 `smoke/cli-web-smoke.sh` | `sh tests/smoke/cli-web-smoke.sh watch-web` 或 `publish-web`，需要人工操作与服务 | 否，人工操作 |

`npm test` 运行普通 `*.test.mjs`，不包含浏览器 E2E。`cargo test` 不执行压测二进制；
CLI 中标记 `#[ignore]` 的媒体插件测试也需要按平台文档显式执行。

## 本目录职责

```text
tests/
├── README.md       # 英文测试指南
├── README.zh-CN.md # 中文测试指南
├── runtest.py     # 统一入口：选择集合、准备依赖、汇总日志与结果
├── fixtures/      # Rust/Web 共用的协议与行为样例
├── runners/       # 共享 Web 启动器、Web/Native E2E 驱动及合成媒体配置
├── weak-network/  # UDP/netem 实现、单次/矩阵编排、定时场景
├── support/       # Native 样本分析工具
├── infra/         # 分析器、配置覆盖、调度及失败清理的回归测试
└── smoke/         # 人工 CLI/Web 冒烟入口
```

新增组件单测放组件内部；共用测试向量放 `tests/fixtures/`；测试工具自身的用例放
本目录 `infra/`。Rust 白盒集成可保留在私有测试模块中，不必为了目录统一暴露内部接口。

## 常用入口

```sh
# 本地完整检查，CLI 测试需手动运行。
python3 tests/runtest.py check

# 只验证测试基础设施；不启动真实服务、不修改网络。
sh tests/runners/test-infra.sh

# SDK/Demo 快速回归。
npm test

# 已启动服务的健康网络浏览器测试。
MOQCAST_WEB_URL=http://127.0.0.1:5173 sh tests/runners/latency-e2e.sh
```

浏览器依赖和服务准备见[延迟自动化](../docs/zh-CN/testing/latency-automation.md#运行准备)。
也可在仓库根目录用 `python3 -m unittest discover -s tests/infra -p 'test_*.py' -v` 运行测试工具的回归用例。
macOS 会跳过 Linux 调度、网络命名空间及 Native 驱动用例；Linux CI 运行完整集合。

GitHub Actions 的 [CI](../.github/workflows/ci.yml) 在 PR 和推送到 `main`、`feature/**`、
`fix/**`、`chore/**` 时执行 `verify` 源码检查和 `images` 镜像验证。后者启动四个容器，检查 Relay 和 Signaling 的健康状态、Signaling 就绪状态、两个前端的首页、运行时配置和目录查询代理。
CLI、浏览器 E2E、弱网、MOQT 探针和压测均通过本地命令手动运行，
目前没有对应的专项工作流或定时测试任务。报告和日志保存在执行测试的机器上。

## 如何选择弱网入口

| 入口 | 被测服务 | 适用场景 | 平台与权限 |
|---|---|---|---|
| `runners/latency-e2e.sh` / `latency-e2e-native.sh` | 已运行的本地或远端服务 | 自己提供 apply/clear hook，驱动采样和恢复判定 | Web 可跨平台；Native 仅 Linux |
| `weak-network/linux-weak-network-e2e.sh` | 已运行的本地 Compose 或远端服务 | 按 `scenarios/*.steps` 定时改变上下行；同一 namespace 内客户端共享整形链路 | Linux，使用 sudo 配置 veth/NAT |
| `weak-network/udp-weak-network-e2e.py` | 自动启动独立的本机 Relay/Signaling/客户端 | 单场景回归，支持 `--backend udp` 和 `--backend netem` | Native 仅 Linux；netem 需要私有 user/network namespace |
| `weak-network/weak-network-matrix.py` | 每个用例自动启动本机服务 | 串行遍历场景、控制模式与重复次数，生成汇总 | 与单场景入口相同 |

`udp-weak-network-e2e.py` 为兼容现有命令保留名字；选择 `--backend netem` 时不使用 UDP 代理。
两套编排分别服务于“已有部署”和“自包含本机回归”，应明确选择。

UDP 代理适合低权限回归，内核 netem 用于整形基线。两者的同名场景表示相同测试意图，
不保证相同网络分布：尤其 `burst` 在 UDP 后端是每 1500ms 丢弃 200ms 数据包，在
netem 后端使用 Gilbert-Elliott 模型。`scenarios/*.steps` 还包含独立的分阶段参数。
比较报告时必须保留后端与实际场景参数，不把三套定义当成同一条性能基线。

```sh
cargo build --locked -p moqcast-cli -p moqcast-relay -p moqcast-signaling --bins
python3 tests/weak-network/weak-network-matrix.py \
  --client native --backend udp --scenarios clear rate400 loss3 blackout \
  --modes enforced --repeats 3 --output .local/test-output/native-matrix
```

完整场景、Web 慢观看者隔离及判定门槛见[延迟自动化](../docs/zh-CN/testing/latency-automation.md)。
Web 指标包含 Canvas 绘制和音频播放时钟；Native 默认使用 `fakesink`，主要验证接收连续性
与新鲜度，两者不能按同一端到端显示延迟比较。内部 MOQT 探针也不证明与独立实现互操作。

## 结果与产物

E2E 和弱网测试的默认产物归档到根目录 `.local/test-output/`，已被 Git 忽略：

- Web 健康网络默认 `.local/test-output/latency-e2e/`，Native 默认 `.local/test-output/native-latency/`；
- 弱网编排生成独立目录，矩阵和单次本机入口要求 `--output` 指定的新目录；
- 使用 `MOQCAST_LATENCY_OUTPUT_DIR` 可以显式覆盖 E2E 输出位置；
- 需要留存的结果连同版本、命令和失败信息整理到 `docs/zh-CN/testing/results/`。

旧 Web 输出目录 `apps/web-demo/artifacts/` 仍被忽略；新默认目录不依赖调用时的工作目录。
