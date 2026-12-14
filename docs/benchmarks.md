# 性能测试

以下命令在项目根目录运行。

## Google Benchmark 微基准

默认关闭。开启后优先查找系统的 Google Benchmark 1.7+（Debian 可安装 `libbenchmark-dev`），缺失时下载 v1.8.3。离线配置可追加 `-DFETCHCONTENT_SOURCE_DIR_BENCHMARK=/path/to/benchmark`。

```sh
cmake -S . -B build/bench -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF -DEDGEMQ_BENCHMARKS=ON
cmake --build build/bench --target broker_bench
./build/bench/broker_bench --benchmark_repetitions=5 --benchmark_report_aggregates_only=true
```

`EncodeHeader` 和 `DecodeHeader` 的参数是 MQTT 剩余长度，覆盖 1 至 4 字节的变长编码，计时不含负载复制。
`MatchTopic` 的参数是精确订阅数，另含两条通配符订阅。每轮重复查找同一个主题，预先校验三条命中。计时排除建树、网络 I/O 和消息投递，不能换算成 Broker 端到端吞吐量。

## Reactor 吞吐量实验

```sh
cmake -S . -B build/perf -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF
cmake --build build/perf --target throughput
./build/perf/throughput 2>build/perf/results.csv
```

[原始 64 组记录](../benchmarks/results/reactor-macos-arm64.csv)来自 macOS arm64 的 Release 构建。8 对生产者和消费者、每对独立主题、64 字节载荷、QoS 1 发布与 QoS 0 订阅、窗口 32。每轮预热后校验 131072 条消息的 PUBACK、交付内容和顺序。每种配置 8 轮轮换顺序，下表为中位数，单位为已交付消息/秒。

| 分配方式 | 单 Reactor | 1 个 worker | 2 个 worker | 4 个 worker |
| --- | ---: | ---: | ---: | ---: |
| alternating，依次分配发布端和订阅端 | 287428 | 287007 | 576627 | 570629 |
| paired，每对固定到同一线程 | 295055 | 296721 | 296273 | 289697 |

使用 Unix socketpair 和真实 MQTT 状态机，排除了建连、TCP、TLS、持久化及主循环定时任务。跨线程投递会在目标写缓冲中累积数据，目标线程随后批量 flush；同线程路径直接尝试写入。跨线程配置的增益可能来自写入合并，不能据此证明并行协议处理带来加速。共享状态锁仍会串行化分发。4 线程跨线程模式最低一轮仅 217139 条/秒，需在目标 Linux 环境复测。
