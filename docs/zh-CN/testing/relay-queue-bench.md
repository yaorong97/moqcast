# Relay 队列压测

`relay-queue-bench` 在进程内压测当前 Relay 的 `Registry::ingest()`、有界对象缓存和
订阅事件队列。服务端与工具链接同一个 `moqcast-relay` 库；`bench` feature 只提供
合成发布初始化、消费和快照适配，不复制队列实现。订阅注册、注销和入队均走生产代码。
不需要启动 Relay、Signaling 或设备。

```sh
cargo run --release -p moqcast-relay-bench --bin relay-queue-bench -- \
  --duration-seconds 30 --fps 30 --payload-bytes 120000 \
  --subscribers 100 --slow-subscribers 10 \
  --subscriber-delay-ms 1000 --keyframe-interval 30 \
  --output /tmp/relay-queue.json
```

报告为 JSON，同时输出到 stdout；`--output` 可省略。所有订阅者在计时前注册，
发布者使用单个 track，按 FPS 构造对象。`keyframe-interval` 决定 group 边界及 priority：
关键帧为 32，delta 为 128。payload 为指定长度的合成字节，不含媒体编码。

快消费者收到对象后立即释放队列深度，慢消费者额外等待 `subscriber-delay-ms`。
延迟不模拟网络 writer 持有对象期间的所有成本；真实传输表现使用
[Relay QUIC 压测](relay-e2e-bench.md)验证。

## 容量保护场景

当前生产队列每订阅者最多 256 个事件、内部字节预算 1 MiB。内部预算包含对象开销，
不是纯 payload 容量。超过预算或事件队列无法接收时，Relay 丢弃触发对象并移除
listener；之前已经入队的对象仍可被该消费者读取。其后的对象不会再投递给该 listener。

- 正常消费：`--slow-subscribers 0`，检查全部消费者跟上输入速率；
- 慢消费者字节上限：使用上面的 120000-byte payload 和 1000ms 延迟；
- 事件数上限：使用小 payload、高 FPS，例如 `--payload-bytes 1 --fps 1000`，
  配合一个 1000ms 延迟的消费者；
- 非 delta 保护：设置 `--keyframe-interval 1`，触发丢弃后应计入 `dropped_non_delta`；
- 超大对象：设置 `--payload-bytes 1048576`，对象加内部开销后会超过队列预算。

是否发生保护取决于实际生成与消费速率，测试时先确认 `publisher_fps` 接近 `target_fps`。
缓存与队列都按当前生产代码的固定上限运行，工具不另设更宽松的队列。

## 对象守恒与停止

发布截止后通知所有消费者停止，并等待任务返回。消费者不自动排空队列。
工具在所有任务停止后统计积压，包括已被 Relay 移除的 listener 尚未消费的对象，
随后释放它们。每次成功接收及其 delivered 计数之间没有 await。

两个等式都应成立：

```text
objects_sent × subscribers =
  objects_delivered + objects_dropped + queued_objects_at_stop
  + not_offered_after_close_objects

enqueued_objects = objects_delivered + queued_objects_at_stop
```

- `objects_dropped` 来自生产 registry 的累计计数，等于 delta 与非 delta 丢弃数之和；
- `not_offered_after_close_objects` 只统计 listener 已被移除之后的投递机会，
  触发关闭那次对象计入 dropped，不重复计算；
- `closed_subscribers` 是生产慢消费者保护触发的移除数；
- `active_listeners_at_stop` 不包含已移除的 listener，仍有积压的已关闭队列也计入
  `queued_objects_at_stop` / `queued_payload_bytes_at_stop`；
- `unaccounted_objects` 与 `enqueue_counter_difference` 是上述等式的差额，
  应均为 0，否则工具以非零状态退出。

积压字节是各消费者视图的 payload 字节之和，不代表唯一 payload 的内存占用。
`cached_objects` 和 `cache_budget_bytes` 单独描述 track 缓存，不能与消费者积压相加
作为进程 RSS。对象缓存与多个消费者以 `Arc` 共享 payload。

## 耗时与吞吐

`registry_ingest` 包括 registry mutex 等待、Location 校验、fanout、入队、容量保护、
统计更新和缓存维护，不包括测量前的 payload/对象构造，也不包括 wire 编码或网络。
所以它是当前 ingest 路径的微基准，不能单独归因于锁或 mpsc。

`publisher_schedule_lateness` 是构造对象前相对计划发送时刻的延迟，反映发生器调度落后。
两个直方图都使用固定内存的对数桶，`p50/p95/p99_upper_us` 是微秒桶上界，
`max_us` 和 `mean_us` 使用实际样本；没有样本时为 null。

吞吐按发布窗口计算，不含消费者停止和报告生成耗时。`payload_mbps` 是合成输入速率；
fast/slow 的每订阅者 FPS 按完整发布窗口平均，提前断开会拉低该值，无该类订阅者时为 null。

本工具不覆盖 QUIC、MOQT 编解码、stream FIN/reset、FETCH 或解码恢复。
旧共享 cursor 队列的报告与当前独立订阅队列不属于同一实现，不能直接比较为性能回归。
