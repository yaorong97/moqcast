# 仓库结构与开发命令

最后更新：2026-11-18。

## 顶层职责

| 目录 | 放置内容 |
|---|---|
| `apps/` | Web Demo、管理后台与 CLI 平台应用 |
| `crates/` | Rust 公共库；通用基础组件、共享领域、传输编解码、原生客户端 |
| `services/` | 后端服务；Signaling 控制面与 Relay 媒体数据面 |
| `packages/` | 浏览器 SDK 等可复用前端包 |
| `schemas/` | 版本化机器可读协议；生成与手写资产的规则见其 README |
| `tools/` | 有独立构建清单的开发工具，例如 Rust Schema 导出器 |
| `scripts/ci/` | 全仓检查入口 |
| `tests/` | 仓库级测试入口、共享运行器、跨端及弱网编排、测试向量和工具回归 |
| `scripts/release/` | 版本、打包与发布脚本 |
| `deploy/` | 公网部署配置；根目录 Compose 保留最短本地启动入口 |
| `tests/fixtures/` | Rust 与 Web 共用的测试向量 |
| `docs/` | 英文文档入口和协议规范原文 |
| `docs/zh-CN/` | 中文文档，包括架构、协议解释、部署、平台、测试方法与规划 |

`target/`、`node_modules/`、`dist/` 和 SDK 的 `src/generated/` 属于构建产物。
仓库根目录 `.local/` 用于运行产物，整个目录不入库，也不进入 Docker 构建上下文：

```text
.local/
├── certs/         # 本地 Relay 证书与私钥
├── logs/          # Compose 挂载的服务日志
├── data/          # 本地 Compose 的 Signaling 数据
└── test-output/   # 测试报告与产物
```

## 组件内部边界

Rust 模块统一采用同名文件组织：有子模块时使用 `media.rs + media/`，入口文件声明
子模块并按需导出；没有子模块时只保留 `logging.rs`，需要拆分时再增加同名目录。
测试模块也遵循此规则，`lib.rs`、`main.rs` 与二进制入口保持各自职责。

- Web SDK：`session/`、`signaling/`、`transport/`、`publisher/`、`subscriber/`；`index.ts`
  为公开入口，`client.ts` 保留兼容导出。`protocol/` 从生成协议派生类型并处理边界转换，
  `media/audio-payload.ts` 和 `transport/stats.ts` 分别拥有音频封装与统计适配。
  内部模块直接引用所属实现或 `types.ts`，不绕公共入口。
- Web Demo：`app/`、`session/`、`media/`、`observability/`、`ui/`；`main.ts` 负责组装。
  `media/codecs/` 按音视频编码/解码管理资源，`media/publisher/` 管理拥塞与码率适配，
  `media/transport/` 管理独立音频订阅与连接统计；原 controller 保留协调入口。
  `observability/relay-stats.ts` 拥有 Relay 统计拉取与独立状态，track catalog 仅保存目录数据。
  `ui/ui-renderer.ts` 协调页面状态和事件；页面模板、客户端指标和 Relay 统计各有独立视图模块。
- Relay：`stats.rs` 记录计数并组装快照，`stats/http.rs` 提供 HTTP 接口、鉴权与服务启动。
- Signaling：`room.rs`、`events.rs`、`session/`、`catalog/`、`signaling/`、`adaptation/`、`admin/`、`relay/`。
  `main.rs` 负责组装，`state.rs` 定义共享依赖。`relay/` 获取证书指纹及管理 API 与自适应控制共用的统计数据。
  内部模块不对其他 crate 暴露。
- 原生客户端：`media.rs` 保留媒体描述，`sender.rs`、`jitter.rs`、`reconnect.rs`、
  `audio_payload.rs` 分别管理发送决策、重排缓冲、重连和音频封装；`session/` 与 `transport/` 分别按发布/订阅拆分，
  `signaling/messages.rs` 独立处理事件模型和 wire 转换。公开导出仍由 `lib.rs` 统一提供。
- `moqcast-base`：供 Rust 客户端与服务端按需使用的公共基础组件，不包含 MOQT 或媒体业务逻辑。
  当前日志实现在 `src/logging.rs`，调用入口为 `moqcast_base::logging::init_logging`。
  该 crate 不依赖 `moqcast-core`、`moqcast-transport` 或具体应用；后续基础能力按职责新增模块。
- Rust 协议与客户端层的公共依赖方向为 `moqcast-core <- moqcast-transport <- moqcast-client <- 平台应用`。
  Signaling 和 Relay 按需直接依赖公共层；服务之间通过协议交互。
- `moqcast-transport` 内部：`moqt/` 拥有 draft-23 控制消息、namespace、object 和
  opaque object framing；`media/object.rs` 只负责应用媒体对象与标准 object 的映射，
  以及 subgroup/datagram 转换。`moqt/` 不解释媒体头、QoE 时间戳或 codec 字节。
  共享错误、endpoint 与请求描述留在 `transport.rs`；业务 namespace 映射由上层负责。
- Web Demo 依赖 Web SDK，SDK 不依赖 Demo；通过 npm workspace 和包导出解析，不维护额外源码 alias。

## 构建与检查

从仓库根目录执行，需要 Node.js 20.19+（20.x）、22.13+（22.x）或 24+，以及项目 Rust 工具链。CI 使用 Node.js 22：

```bash
npm ci
npm run build
npm test
```

`npm run build` 和 `npm test` 会先从 Rust 更新 Schema 并生成 Web 协议代码。
`npm run build:web` 只检查 SDK 和构建两个 Web 应用，要求生成产物已经存在。
各包共享根目录 `tsconfig.base.json`，所有 npm 依赖由根目录 `package-lock.json` 锁定。

Web Demo、Admin Console 和 Web SDK 的手写 TypeScript 和 JavaScript 都纳入 ESLint 与 Prettier 检查，
包括测试和 worklet；自动生成的 SDK 协议和构建产物不参与检查。

```bash
npm run generate:protocol  # 首次运行类型感知 lint 前需要生成 SDK 协议
npm run lint
npm run format:check
npm run format            # 写回格式
```

共享 TypeScript 配置的 `strict` 已禁止隐式 `any`；ESLint 还检查宽松相等、数组 `for...in`、
外部 `any` 的不安全使用以及漏处理的 Promise。时延、比例等浮点结果的比较应根据单位明确容差，
在相应算法的测试中覆盖边界；整数计数、枚举值和哨兵值可以继续用严格相等。

单独运行一个包时，先执行一次协议生成：

```bash
npm run generate:protocol
npm test --workspace @moqcast/web-sdk
npm run test:media --workspace @moqcast/web-demo
npm run dev --workspace @moqcast/web-demo
npm run dev --workspace @moqcast/admin-console
```

`npm run check`（或 `sh scripts/ci/check.sh`）执行本地完整检查，包含 Rust 格式、测试、
检查、服务端 release 构建，以及 Python 测试基础设施回归、npm 安装、协议漂移检查、Web lint、格式检查、构建和测试。
CI 的 `verify` 保留源码检查、SDK 类型检查和测试，`images` 在构建四个镜像时完成服务端 release 编译和前端打包，并启动容器做冒烟测试。
GStreamer CLI 单测需按平台文档手动运行，不纳入当前 CI。
平台构建方法见 [Linux](../platforms/linux.md)和 [macOS](../platforms/macos.md)，
通用用法见 [MoqCast CLI](../../../apps/cli/README.zh-CN.md)。

Docker 的 Web 构建从已提交的 Schema 生成 SDK，不要求在 Node 构建镜像中安装 Rust。

## 测试归属

SDK 的协议、发布订阅与速率控制测试位于 `packages/web-sdk/test/`；Demo 的状态、
采集编解码、播放和 controller 测试位于 `apps/web-demo/test/unit/`；浏览器延迟
E2E 位于 `apps/web-demo/test/e2e/`，延迟统计和样本分析等测试支持代码位于
`apps/web-demo/test/support/`。
测试文件按被测能力命名：

- SDK：`publisher.test.mjs`、`standard-endpoints.test.mjs`、`moqt-standard.test.mjs`、`rate-control.test.mjs`、
  `transport-stats.test.mjs`、`relay-stats.test.mjs`、`protocol.test.mjs`。
  `protocol-types.ts` 随 SDK 构建检查生成类型派生、类型谓词与调用方兼容约定。
- Demo：`unit/` 按音频采集与播放、视频缓冲与帧率控制、编解码、发送、媒体传输、信令和生命周期拆分；
  `unit/relay-stats.test.mjs` 覆盖独立观测状态，`unit/latency-metrics.test.mjs` 覆盖延迟统计。
- `npm test` 自动发现包内全部 `*.test.mjs`，不包含浏览器 E2E；`test:media` 显式选择 Demo 媒体与生命周期用例，
  延迟统计仍可通过 `test:latency-metrics` 单独运行。

共享启动器 `tests/runners/run-web-tests.mjs` 递归发现包内 `*.test.mjs`，在临时目录编译、
执行后清理，并根据脚本位置确定仓库根目录，不依赖调用时的工作目录。

`tests/` 按职责分为 `fixtures/`、`runners/`、`weak-network/`、`support/`、`infra/` 和 `smoke/`；
`support/` 保存分析工具，`infra/` 保存这些工具与运行器自身的回归测试。
`python3 tests/runtest.py quick` 运行工具回归、核心 Rust 与 Web 测试。
`all` 还会运行 CLI、Relay、跨端互通和媒体网络测试，需要完整 Linux 工具链。单独运行 `check` 可调用本地 CI 检查脚本。
详细分层、平台条件及命令见 [测试入口说明](../../../tests/README.zh-CN.md)。

Rust 传输层的媒体边界测试位于 `crates/moqcast-transport/tests/media_wire.rs`，覆盖
标准 object 的 stream/datagram/FETCH 转换、优先级映射，以及 MOQT 原样传递 opaque
载荷的职责划分；各模块原有单元测试随实现归属放置。

浏览器延迟 E2E、Linux/Web 互操作与 netem 测试需要运行中的服务及对应平台条件，
通过 `tests/` 显式启动，不混入单元测试入口。
