# MOQT 传输互操作验证

## 本地探针能验证什么

`tools/relay-bench/src/bin/moqt-interop.rs` 是 **MoqCast 内部传输探针**。它通过真实的本机回环 WebTransport 连接访问 MoqCast Relay，两端使用仓库内的 draft-23 编解码器。它还运行实际的 `NativeClient` 发布与订阅往返，确认收到 PUBLISH 和 SUBSCRIBE 成功响应后仍能传输对象。

探针不依赖特定媒体载荷格式、音视频编解码器、信令服务、公网端点或外部仓库代码。它验证内部实现的一致性，不能作为与独立实现互操作的证明。

在一个终端中构建并启动本地 Relay：

```sh
cargo build -p moqcast-relay -p moqcast-relay-bench --bin moqcast-relay-node --bin moqt-interop
./target/debug/moqcast-relay-node \
  --addr 127.0.0.1:4543 --stats-addr 127.0.0.1:4544 \
  --cert-pem .local/certs/moqcast-relay.cert.pem \
  --key-pem .local/certs/moqcast-relay.key.pem
```

在另一个终端中运行探针：

```sh
./target/debug/moqt-interop --relay https://127.0.0.1:4543/moq --insecure
```

测试结束后停止 Relay。`--insecure` 仅用于本地测试，会禁用 TLS 证书校验。探针在连接前拒绝非回环端点，因此应使用回环 IP 地址而非主机名；Relay URL 不能含有凭据或查询参数。

两个会话均声明支持 `moqt-23`，并在 CONNECT 后验证标准 SETUP。上游 `wtransport 0.7.1` 不提供 CONNECT 响应头访问接口，因此 NativeClient 和探针无法直接验证响应中的 `wt-protocol`。Relay 仍会返回该响应头；浏览器 SDK 通过 WebTransport API 检查选定协议。不支持的协议声明、格式错误的声明和缺少声明的连接均会被拒绝，不会降级为兼容协议。

### 授权

默认使用本地开发凭据，对应业务命名空间 `tenant/interop-local/room/transport-probe/publisher/opaque-probe`。可使用 `--tenant`、`--room` 和 `--publisher` 指定已获授权的会话范围。

如果本地 Relay 要求签名凭据，通过 `MOQCAST_INTEROP_PUBLISHER_TOKEN` 和 `MOQCAST_INTEROP_SUBSCRIBER_TOKEN` 提供已有凭据。探针不会打印这些值、生成签名凭据或扩大授权范围。

探针会发布不透明测试轨道、在独立连接上发送非法请求 ID，并保留 129 个待处理请求以检查会话准入上限，因此应在独立的本地测试会话中运行。

### 断言与报告

失败时探针返回非零退出码，并输出一份 JSON 报告。`passed` 只列出已完成的断言，`failed` 记录首个失败或超时。报告固定包含 `independent_interoperability: false` 和 `external_end_to_end: "deferred_not_executed"`。

覆盖内容包括：

- 协议声明准入、标准 SETUP，以及拒绝不支持的协议声明。
- NativeClient 在发布和订阅成功响应之后继续传输对象。
- 非 UTF-8 轨道名、不透明轨道属性和对象属性。
- 同一子组流中的多个对象、分片输入、稀疏对象 ID、空的正常载荷、终止状态，以及组、子组、优先级和别名元数据；逐字节比较载荷和属性，不进行媒体解码。
- 不透明数据报转发和别名改写。
- 独立 FETCH、SUBSCRIBE 初始 fill、请求 ID、缓存正常对象的字节与元数据、明确标记未知缓存缺口，以及响应流和数据流的 FIN。FETCH 没有对象状态字段；已知最后对象之后使用 End of Group / End of Track 指示符，其他确定不存在的范围使用 NonExistent。
- 未授权命名空间访问、订阅者发布、奇数请求 ID 和重复请求 ID。
- 取消请求流之后继续使用会话。取消小型 FETCH 时，数据可能已进入发送缓冲区，因此此项不证明传输一定在数据发出前中断。
- 实际 Relay 的 128 个并发请求准入上限，以及本地编解码器的载荷大小和增量缓冲区边界。此项不属于进程内存或性能基准测试。

读取、传输和取消观察都有超时限制；接收字节量也有独立于编解码器的上限。整套探针的超时为 90 秒，每个请求负责自己的取消清理，测试返回时关闭会话。

## SDK 与客户端行为

Native 和浏览器客户端始终声明并建立 `moqt-23`，没有协议配置切换或降级路径。SDK 发送标准 MOQT 对象，不透明载荷原样到达应用，由应用负责解释。

Relay 只接受标准协议声明。不支持或缺少声明的连接会在建立 WebTransport 会话时被拒绝。

## 规范与测试向量

编解码器以 [draft-ietf-moq-transport-23](https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.txt) 为依据。参考文本的 SHA-256 为 `d02aa279326b524113cbb622571f241e54b28cfcd3421f97d38ad13b0eed0fe7`。

相关源码和测试制品：

- [`crates/moqcast-transport/src/moqt.rs`](../../crates/moqcast-transport/src/moqt.rs)：文件末尾包含标准线协议向量和有内存边界的增量解析测试。
- [`crates/moqcast-transport/src/moqt/protocol.rs`](../../crates/moqcast-transport/src/moqt/protocol.rs)：带类型的控制消息和业务授权命名空间适配。
- [`services/relay/src/moqt/tests/mod.rs`](../../services/relay/src/moqt/tests/mod.rs)：缓存、生命周期和真实回环连接测试，由 `moqt.rs` 作为私有测试子模块加载。
- [`packages/web-sdk/test/moqt-standard.test.mjs`](../../packages/web-sdk/test/moqt-standard.test.mjs)：Web 编解码器的线协议向量测试。
- [`tools/relay-bench/src/bin/moqt-interop.rs`](../../tools/relay-bench/src/bin/moqt-interop.rs)：实际本地 Relay 探针。

本文记录验证步骤和覆盖范围，不表示已经执行了某次测试。实际运行后，应将带日期的输出另行记录到 `docs/testing/results/`，包括失败结果。

## 尚未验证的范围

本地探针成功表示内部回环通信一致，不能证明整个草案的完全符合性、生产可用性或与独立实现的互操作。探针没有覆盖每种控制消息、参数组合、线协议标志、数据报丢失模式、浏览器实现和缓存策略。

其他 `moq` 实现可能采用以发现为中心的发布流程，不支持此探针使用的单轨道 PUBLISH 工作流。仅启动其 Relay 或交换 SETUP 不足以证明发布到订阅的端到端互操作。独立验证需要适配其发现和发布流程，匹配草案与协议协商，使用已授权命名空间，并比较端到端不透明字节和元数据，包括 FETCH 和取消行为。

**外部端到端验证尚未执行。** 本地验证流程不包含其他实现的构建运行、外部代码下载执行或公网端点测试。独立结果应另行记录准确的实现版本、命令、适配行为和实际结果。
