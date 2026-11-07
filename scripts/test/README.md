# 测试入口与分层

以下命令从仓库根目录执行。测试用例归属于被测组件；本目录保存共享运行器、
跨端编排、弱网实现及测试基础设施自身的回归测试。

## 测试归属

| 类别 | 位置 | 入口与条件 | 默认 CI |
|---|---|---|---|
| Rust 单元与组件集成 | `crates/**/src/`、`crates/**/tests/` | `cargo test --locked --workspace --exclude moqcast-cli`，包含 HTTP/WS/QUIC 回环测试 | 是 |
| CLI 单元与配置集成 | `apps/cli/src/`、`apps/cli/tests/` | `cargo test --locked -p moqcast-cli`，需要 GStreamer 开发库 | 否，手动运行 |
| Web SDK 与 Demo 单元/组件 | `packages/web-sdk/test/`、`apps/web-demo/test/unit/` | `npm ci && npm test`，需要 Rust 协议生成工具与 Node.js 20+ | 是 |
| 契约与跨语言一致性 | `tests/fixtures/`、SDK `test/protocol-types.ts` | Rust/Web 测试读取共享向量；`npm run build` 检查类型兼容 | 是 |
| Android JVM 单元 | `apps/android/sdk/src/test/` | `gradle -p apps/android :moqcast-sdk:testDebugUnitTest -x buildAndroidNative`，需要 Android 工具链 | 否，手动运行 |
| 测试基础设施回归 | `scripts/test/tests/` | `sh scripts/test/runners/test-infra.sh`，Python 3.10+；部分用例仅 Linux | 是 |
| 浏览器延迟 E2E | `apps/web-demo/test/e2e/` | `sh scripts/test/runners/latency-e2e.sh`，需要 Playwright/Chromium 和运行中的服务 | 否，手动运行 |
| Native 延迟与弱网 | 本目录 `runners/`、`weak-network/` | 见下文；真实 Native 媒体需要 Linux、CLI 和 GStreamer 插件 | 否，手动运行 |
| Relay 队列/QUIC 压测 | `tools/relay-bench/` | 见[队列压测](../../docs/testing/relay-queue-bench.md)和[QUIC 压测](../../docs/testing/relay-e2e-bench.md) | 否，手动运行 |
| 内部 MOQT 探针 | `tools/relay-bench/src/bin/moqt-interop.rs` | 见[传输验证](../../docs/testing/moqt-interoperability.md)，需要本地 Relay | 否，手动运行 |
| CLI/Web 人工冒烟 | 本目录 `smoke/cli-web-smoke.sh` | `sh scripts/test/smoke/cli-web-smoke.sh watch-web` 或 `publish-web`，需要人工操作与服务 | 否，人工操作 |

`npm test` 运行普通 `*.test.mjs`，不包含浏览器 E2E。`cargo test` 不执行压测二进制；
CLI 中标记 `#[ignore]` 的媒体插件测试也需要按平台文档显式执行。
JVM fake-native 测试不验证 JNI、摄像头、硬件编解码或真机行为。

## 本目录职责

```text
scripts/test/
├── runners/       # 共享 Web 启动器、Web/Native E2E 驱动及合成媒体配置
├── weak-network/  # UDP/netem 实现、单次/矩阵编排、定时场景
├── support/       # Native 样本分析工具
├── tests/         # 分析器、配置覆盖、调度及失败清理的回归测试
└── smoke/         # 人工 CLI/Web 冒烟入口
```

新增组件单测放组件内部；共用测试向量放 `tests/fixtures/`；测试工具自身的用例放
本目录 `tests/`。Rust 白盒集成可保留在私有测试模块中，不必为了目录统一暴露内部接口。

## 常用入口

```sh
# 与默认 CI 的通用任务一致；CLI 和 Android 测试需手动运行。
sh scripts/ci/check.sh

# 只验证测试基础设施；不启动真实服务、不修改网络。
sh scripts/test/runners/test-infra.sh

# SDK/Demo 快速回归。
npm test

# 已启动服务的健康网络浏览器测试。
MOQCAST_WEB_URL=http://127.0.0.1:5173 sh scripts/test/runners/latency-e2e.sh
```

浏览器依赖和服务准备见[延迟自动化](../../docs/testing/latency-automation.md#运行准备)。
Python 测试入口与当前工作目录无关，也可通过
`python3 -m unittest discover -s scripts/test -p 'test_*.py' -v` 发现。
macOS 会跳过 Linux 调度、网络命名空间及 Native 驱动用例；Linux CI 运行完整集合。

GitHub Actions 的 [CI](../../.github/workflows/ci.yml) 在 PR 和推送到 `main`、`feature/**`、
`fix/**`、`chore/**` 时执行通用检查及服务端镜像构建检查。
CLI、Android JVM、浏览器 E2E、弱网、MOQT 探针和压测均通过本地命令手动运行，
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
python3 scripts/test/weak-network/weak-network-matrix.py \
  --client native --backend udp --scenarios clear rate400 loss3 blackout \
  --modes enforced --repeats 3 --output .test/native-matrix
```

完整场景、Web 慢观看者隔离及判定门槛见[延迟自动化](../../docs/testing/latency-automation.md)。
Web 指标包含 Canvas 绘制和音频播放时钟；Native 默认使用 `fakesink`，主要验证接收连续性
与新鲜度，两者不能按同一端到端显示延迟比较。内部 MOQT 探针也不证明与独立实现互操作。

## 结果与产物

E2E 和弱网测试的默认产物归档到根目录 `.test/`，已被 Git 忽略：

- Web 健康网络默认 `.test/latency-e2e/`，Native 默认 `.test/native-latency/`；
- 弱网编排生成独立目录，矩阵和单次本机入口要求 `--output` 指定的新目录；
- 使用 `MOQCAST_LATENCY_OUTPUT_DIR` 可以显式覆盖 E2E 输出位置；
- 需要留存的结果连同版本、命令和失败信息整理到 `docs/testing/results/`。

旧 Web 输出目录 `apps/web-demo/artifacts/` 仍被忽略；新默认目录不依赖调用时的工作目录。
