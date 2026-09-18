# 开发指南

最后更新：2026-09-18。

## 基础工具

- Rust 1.88，包含 `rustfmt` 和 `clippy`；
- Node.js 22 用于与 CI 保持一致，Web SDK 最低要求 Node.js 20；
- Docker Engine 和 Docker Compose plugin；
- Linux 客户端需要 GStreamer development packages；
- Android 需要 JDK 17、SDK 35、NDK `23.2.8568313` 和 CMake `3.22.1`。

首次安装前端依赖：

```bash
npm --prefix packages/web-sdk ci
npm --prefix apps/web-demo ci
npm --prefix apps/admin-console ci
```

## 最短本地启动

```bash
docker compose up --build
```

默认入口：

- Web Demo：`http://127.0.0.1:5173`；
- Admin Console：`http://127.0.0.1:5174`；
- Signaling health：`http://127.0.0.1:8080/healthz`；
- Relay health：`http://127.0.0.1:4444/healthz`。

本地 Compose 会挂载 `dev-certs/`、`logs/` 和 Signaling registry volume。停止容器不会
自动删除这些状态；只有显式删除 volume 才会清空 registry。

## 分进程启动

```bash
cargo run -p moqcast-signaling --bin moqcast-signaling-server
cargo run -p moqcast-relay --bin moqcast-relay-node
npm --prefix apps/web-demo run dev
npm --prefix apps/admin-console run dev
```

四条命令应在独立终端运行。直接启动 Rust 服务时使用默认 localhost 地址和开发
证书；自定义端点、origin 或 secret 时参照 [配置参考](configuration.md)。

## 常用检查

```bash
cargo fmt --check
cargo test --workspace --exclude moqcast-linux
cargo check --workspace --exclude moqcast-linux
cargo clippy -p moqcast-core -p moqcast-signaling -p moqcast-relay --all-targets -- -D warnings
npm --prefix apps/web-demo run build
npm --prefix apps/web-demo run test:media
npm --prefix apps/web-demo run test:latency-metrics
npm --prefix apps/admin-console run build
```

CI 的完整等价入口是：

```bash
sh scripts/release/ci-check.sh
```

CI 在 Ubuntu 24.04 上执行 Rust format/test/check、服务端 release build、协议生成一致性
检查和两个前端 build。Linux 客户端依赖系统 GStreamer，因此不在通用 workspace CI
中编译；它由 Ubuntu `.deb` release job 覆盖。

## 修改协议

Rust DTO 是信令和 Relay stats JSON 的唯一来源。修改 `moqcast-core::protocol` 后执行：

```bash
npm --prefix packages/web-sdk ci
./scripts/generate-web-protocol.sh
git diff -- schemas/protocol/v1 packages/web-sdk/src/generated
```

应提交 `schemas/protocol/v1` 的变化。`packages/web-sdk/src/generated` 是本地生成目录，
不提交。随后至少运行：

```bash
cargo test --workspace --exclude moqcast-linux
npm --prefix apps/web-demo run build
```

改变 wire 字段、默认策略或版本时，还必须更新 [兼容性](compatibility.md)及对应协议
文档。只重构 Rust 内部组合结构、保持 flattened JSON 不变时，不提升 schema version。

## 平台开发

- Web SDK API 和示例见 [Web SDK](web-sdk.md)；
- Web 内部职责见 [Web 架构](web-architecture.md)；
- Linux 构建和 TOML 配置见 [Linux 客户端](platforms/linux.md)；
- Android 构建见 [Android 客户端](platforms/android.md)。

## 端到端测试

健康网络、弱网、恢复和 stream/datagram A/B 测试见
[延迟自动化](testing/latency-automation.md)。测试结果保存到 `docs/testing/results/` 时，
必须记录 commit、浏览器、部署拓扑和网络模型，不能只保留结论。
