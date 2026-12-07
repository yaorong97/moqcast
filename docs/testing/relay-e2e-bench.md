# Relay QUIC 压测

此工具直接连接已经启动的 Relay，不依赖 Signaling、摄像头或 GStreamer。
使用合成视频对象、真实 WebTransport/MOQT 握手，每个可靠视频对象独占一个 uni stream，写完后发送 FIN。
接收端验证完整对象及正常 FIN 后才计入接收量，不接受在一条 live stream 上串联完整 subgroup header。
复用 transport 编解码与增量解析器，独立生成固定负载，不启用客户端自适应降码率。
旧版长期 stream 的报告与当前逐对象 stream 的开流、发送耗时及资源指标不能直接作为同口径基线比较。

启动开发 Relay（另一个终端）：

宿主机直接运行前，先按[服务端部署说明](../deployment/server.md#运行时配置)将 local YAML 中的容器路径改为宿主机路径。

```sh
cargo run --release --bin moqcast-relay-node -- -c deploy/config/moqcast-relay.local.yaml
```

开始压测：

```sh
cargo run --release -p moqcast-relay-bench --bin relay-e2e-bench -- \
  --relay https://127.0.0.1:4443/moq --insecure \
  --duration-seconds 30 --fps 30 --payload-bytes 120000 \
  --subscribers 10 --keyframe-interval 30 --drain-seconds 3 \
  --output /tmp/relay-e2e.json
```

默认使用系统证书校验；仅本地自签测试使用 --insecure。
如果 Relay 配置了媒体 token 密钥，在测试进程设置
MOQCAST_BENCH_TOKEN_SECRET 为相同密钥。否则使用开发 token。
每次运行生成独立房间，避免与其他发布者冲突。

排空窗口结束后，工具停止接收统计，明确关闭全部订阅连接和发布连接，
并并发等待本地 endpoint 退出，最多 5 秒。此步骤不计入发布窗口的 CPU 和网络统计，
也不延长媒体接收截止时间。JSON 的 `shutdown.connections_closed` 是已发起关闭的连接数，
`shutdown.endpoints_closed` 是关闭的独立 endpoint 数（含发布端），
`shutdown.local_endpoints_idle` 表示本地 QUIC endpoint 是否在期限内完成关闭，
不代表 Relay 的注册表已完成回收。

连续压测时，先重启一次新编译的 Relay，清除旧版本残留的订阅任务，
之后复用同一个 Relay 进程跑多轮。每轮结束后检查 Relay `/stats` 的
`active_subscribers` 和 `active_publishers` 是否回到测试前的值；
独占测试服务时两者应归零。RSS 可能受分配器缓存影响，不能单凭 RSS 判断泄漏。


慢读测试增加：
```text
--slow-subscribers 2 --subscriber-delay-ms 200
```
参数表示收到每个对象后暂停读取；QUIC 自身仍可能缓冲，不能等同于链路限速。
同机测试会让 Relay 与负载发生器争用 CPU。建议逐步增加连接数，
容量测试将工具部署到另一台机器。启动阶段串行建连，不用于测建连峰值。

JSON 报告包括每个订阅者的接收量、首次收到帧的时间、延迟分位数、
重复/乱序计数、协议错误、stream 错误及 stream 数量。
`first_sequence` 是第一个完成的对象序号，`last_sequence` 是收到的最大序号。
`sequence_gap_objects` 统计从序号 0 到最大已收序号之间尚未填补的缺口；
迟到的有效对象会计入接收数并填补缺口，重复对象不会再次计入。
`delivery` 汇总截至排空期限仍缺失的对象、乱序、重复、协议解析错误和流读取错误，
并按照错误码细分对端发送的 RESET_STREAM。
发布端与接收端在同一测试进程，延迟使用该进程单调时钟，不使用 Relay 时钟。
延迟包含发布端对象构造、编码、网络、Relay 和接收解析，不包含真实视频编解码。
分位数是 1ms 桶的下界，60000ms 桶含所有更大的延迟；没有样本时为 null。

objects_sent 表示发布端对象 stream 的 write_all 和 finish 成功，不代表 Relay 已确认接收。
missing_at_deadline 包含 Relay 淘汰、网络故障和截止时仍在途的数据，
不能直接解释为 UDP 丢包率。接收速率包含 drain 窗口，不能直接除以发布时长
当作稳态出口带宽。payload 是共享的合成内容，不模拟真实关键帧大小分布。

当前只测视频可靠 stream，不覆盖音频 datagram、joining FETCH、
真实解码恢复；请结合 Relay stats 与系统监控。

每个订阅者串行读流。接收延迟在完整对象的 FIN 通过校验后采样，
乱序按完成读取的顺序计算。

默认保留媒体的交付时限（普通帧 350 ms、关键帧 1000 ms）。
发生拥塞时，Relay 可能在超过时限后重置流。可在相同负载下追加
`--delivery-timeout-ms 0` 做传输对照，观察不使用媒体时限时能否在排空窗口内交付；
此对照不用于评估默认实时媒体策略。进程退出码只检查发布成功且收到媒体，
验收完整交付时应检查 `delivery.missing_at_deadline` 和 `delivery.stream_errors`。

## 订阅端 endpoint 池

`--subscriber-endpoints 0`（默认）维持每个订阅者独立 endpoint，方便对比旧报告。
设置为 1、4、8 等正数时，订阅连接按轮询分配到指定数量的 endpoint；
每个 endpoint 复用一个 UDP socket，发布者仍使用独立 endpoint。
连接、加密状态和媒体 stream 仍然彼此独立，只减少压测端的 endpoint/socket 开销。
池大小不能超过订阅者数。JSON 的 `subscriber_endpoints` 为实际数量，
`subscriber_endpoint_mode` 标识默认模式或共享池。

同机测试先对比 0、1、4、8；单个 endpoint 也可能因集中收包而成为瓶颈。
保持 Relay、负载、排空时间一致，每组重复运行，先关闭 perf 避免采样干扰。
例如测试 600 个订阅者（将 PID 替换为实际 Relay 进程）：

```sh
cargo build --release -p moqcast-relay-bench --bin relay-e2e-bench

for endpoints in 0 1 4 8; do
  target/release/relay-e2e-bench \
    --relay https://127.0.0.1:4443/moq --insecure \
    --duration-seconds 30 --fps 30 --payload-bytes 120000 \
    --subscribers 600 --subscriber-endpoints "$endpoints" \
    --keyframe-interval 30 --drain-seconds 3 \
    --relay-pid 12345 --network-interface lo \
    --output "/tmp/relay-e2e600-endpoints-${endpoints}.json"
done
```

比较发送目标完成率、接收缺口、P99 延迟，以及发生器/Relay CPU。
若发生器 CPU 明显降低、发送更稳定，才说明复用对这组负载有帮助。
若 UDP `RcvbufErrors` 随共享连接数明显上升，用 `ss -unapm` 的 `skmem` 中
`d` 字段检查哪个进程的 socket 在丢包，再比较更大的池（如 32）和每订阅者独立 socket。

## 发布端与系统资源指标

新增参数：
- --relay-pid PID：仅采集本机可见的 Relay PID；远程 Relay 需在远端独立监控。
- --network-interface lo：Linux 本地回环测试；跨机时填写实际出口接口，如 eth0。

例如在原命令末尾追加：
```text
--relay-pid 12345 --network-interface lo
```

请将 12345 替换为实际 Relay 进程 PID。

报告新增：
- target_fps / target_objects / target_fps_achievement_percent：目标速率与完成比例。
- publisher_write_latency：每个对象从开流、write_all 到 finish 的完整发送耗时，包含开流等待、背压及调度；
  包括失败或超时的尝试，不等于对端 ACK 或独立的 Relay 耗时。
- publisher_encode_latency：MOQT 编码耗时，不含构造原始 payload。
- publisher_schedule_lateness：相对目标发送时间的落后量，持续过载时可能累积。
- 上述分位数使用固定内存对数直方图，*_upper_us 为桶上界；
  mean_us / max_us 为实际样本值。单位均为微秒。
- resources.load_generator / relay：发布窗口 CPU 平均值、起止 RSS、
  每秒采样 RSS 峰值。CPU 100% 表示占用一个核心，多线程可超过 100%。
- user_cpu_percent_one_core / system_cpu_percent_one_core：分别为进程用户态/内核态 CPU，
  两者相加等于 cpu_percent_one_core；不含全部系统软中断开销。
- resources.network：指定本地接口的收发字节增量与 Mbps，包含其他进程流量，
  不是该测试专属流量；不要相加回环接口的 RX/TX 作为单向吞吐。
- resources.network 的 rx_packets / tx_packets、rx_drops / tx_drops：接口包数与丢弃增量。
- resources.udp_namespace.counters：Linux `/proc/net/snmp` UDP 计数增量，
  包含 InErrors、RcvbufErrors、SndbufErrors 等；覆盖发生器所在网络命名空间的全部 UDP，
  同机 Relay 仅在同一命名空间时纳入。InErrors 与 RcvbufErrors 等有重叠，不能直接相加。
- Linux /proc 不可用、未配置参数或进程已退出时，相应值为 null。
  采样峰值可能漏掉一秒内的短暂内存峰值。

测试时应分别看压测进程和 Relay 的 CPU，避免把发生器饱和当作 Relay 上限。

## QUIC 指标

默认每秒采集一次 Quinn 连接统计，建连完成后建立计数基线，发布结束时停止采样。
窗口边界存在采样启动/停止开销，不包含此前累计的建连计数或后续排空阶段。
每次采样会读取每个连接的统计，增加少量观测开销；RTT/cwnd 极值仅为采样值。
`quic.publisher` 是发布者连接，`quic.connections` 包含发布者及各订阅者，
`quic.subscriber_counters_total` 汇总订阅连接的计数增量。

- counters：UDP 收发字节/报文、Quinn I/O 操作数、ACK 帧、发送包丢失及拥塞事件。
  `lost_packets` / `lost_bytes` 是本地发送端判定的丢失，不能作为准确重传量。
- rtt_sampled_mean_ms / rtt_sampled_max_ms / rtt_end_ms：采样 RTT。
- cwnd_min_bytes / cwnd_max_bytes / cwnd_end_bytes、mtu_end_bytes：本地发送端拥塞窗口和 MTU。
- tx/rx_data_blocked_frames、tx/rx_stream_data_blocked_frames：连接/stream 流控阻塞提示帧。
  rx 表示收到对端报告，tx 表示本地报告；零提示帧不代表没有背压。
- udp_tx/rx_datagrams_per_quinn_io：报文数与 Quinn I/O 操作数之比，
  不能直接当作系统调用批量大小，也不能单凭此值判断 GSO/GRO 是否启用。

这些是压测端视角：发布连接的 cwnd/loss 描述发布者到 Relay 的发送；
订阅连接的 cwnd/loss 描述订阅者本地的 ACK/控制发送，不是 Relay 的媒体发送窗口。
订阅连接收到的 rx_*_blocked_frames 可提示 Relay 受接收窗口限制，
但完整定位 Relay 出口的拥塞/发送等待仍需 Relay 侧统计或 perf。

## 线程热点与 CPU 调用栈

Linux 默认每秒扫描本机进程线程 CPU，在 resources.load_generator_threads 和
resources.relay_threads 中输出 CPU 排名前 32 的线程（100% = 一核）。
包含 TID、线程名、CPU 平均占用；线程名相同可用 TID 区分。
短命线程可能在两次扫描之间消失，因此线程合计不保证等于进程 CPU。
没有 Relay PID 时只采集压测进程。

在原命令追加：

```text
--perf-dir /tmp/moqcast-perf
```

工具会为压测进程和指定的 Relay PID 各启动一个 perf record，
99Hz cpu-clock 事件、DWARF 调用栈。输出到独立带 UUID 的子目录，
避免覆盖旧结果。录制覆盖发布及排空窗口，启动/停止存在边界误差；
资源 CPU 平均值仍只覆盖发布窗口。采样本身会增加开销，
应与不开启 perf 的相同负载做对照。

cpu_profiles 输出录制状态、退出码、日志和目录。
需要本机已安装 perf 且有采样权限。工具不会提权或修改
perf_event_paranoid；失败不阻断压测，请检查 success 和 log。

查看记录（替换路径）：

```sh
perf report --stdio -i /tmp/moqcast-perf/relay-PID-UUID/perf.data
perf script -i /tmp/moqcast-perf/relay-PID-UUID/perf.data > /tmp/relay.perf-script
```

perf.data 是火焰图的原始采样数据，不是 SVG。
如已安装 FlameGraph 脚本，可继续转换：

```sh
stackcollapse-perf.pl /tmp/relay.perf-script > /tmp/relay.folded
flamegraph.pl /tmp/relay.folded > /tmp/relay.svg
```

需要更完整的符号时，Relay 和工具都用以下环境变量重新构建，
再启动新构建的 Relay：

```sh
CARGO_PROFILE_RELEASE_DEBUG=1 cargo build --release \
  -p moqcast-relay --bin moqcast-relay-node \
  -p moqcast-relay-bench --bin relay-e2e-bench
```
