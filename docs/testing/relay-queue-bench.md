# Relay 队列压测

工具直接复用 Relay MediaQueue，单 track、多消费者，不包含 MOQT 编码、
ReplayCache、QUIC、解码器和网络带宽测试。payload_mbps 是合成输入速率。

```sh
cargo run --release -p moqcast-relay-bench --bin relay-queue-bench -- \
  --duration-seconds 30 --fps 30 --payload-bytes 120000 \
  --subscribers 100 --slow-subscribers 10 \
  --subscriber-delay-ms 1000 --keyframe-interval 30
```

将 keyframe-interval 改为 1，可验证没有 delta 可淘汰时的容量保护和关闭路径。

计数应满足：

```text
objects_sent × subscribers =
objects_delivered + objects_dropped + queued_objects
+ abandoned_on_close_objects + not_offered_after_close_objects
```

- abandoned_on_close_objects：cursor 关闭时仍保留、尚未消费的对象交付次数。
- not_offered_after_close_objects：cursor 关闭后不再参与的投递次数，包含触发关闭那次 push 的新对象。
- unaccounted_objects：上式差额，正常应为 0；保留负值以暴露重复计数。
- drop_counter_difference：push 丢弃计数与 cursor 丢弃计数之差，正常为 0。
- queued_objects / queued_bytes：未关闭消费者的积压视图之和，不能当作共享队列实际内存。
- fast/slow_delivered_fps：每类消费者按完整测试窗口平均的交付 FPS，
  提前关闭会拉低该值，不代表连接存活期间的消费速度。
- queue_push_*：push 完整调用耗时，含锁等待、淘汰和通知，不含构造 payload，
  不能据此单独归因 Mutex。
- publisher_schedule_lateness_*：开始构造对象时相对计划发送时刻的延迟，
  可发现平均 FPS 掩盖的追赶突发。
- *_p50/p95/p99_upper_us：固定内存、以 2 为底的直方图桶上界（微秒），
  是近似分位数；max_us / mean_us 使用实际采样值。

消费者停止并 join 后才汇总快照；结束时未消费的对象记为积压，不自动排空。
