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

该实验使用 Unix socketpair 和真实 MQTT 状态机。8 对发布者和订阅者分别使用独立主题，载荷 64 字节，发布 QoS 1，订阅 QoS 0，窗口 32。每个配置预热后逐字节校验 131072 条消息的 PUBACK、交付内容和顺序。每种配置运行 8 轮，轮换顺序。比较时按 placement 和 workers 分组取中位数。建连、TCP、TLS、持久化和主循环定时任务都在计时范围之外。

- `paired` 把每对发布者和订阅者分配到同一线程。
- `alternating` 按发布者、订阅者交替分配。只有 2 和 4 个 Worker 时才跨线程。
- `--trace-packets` 开启逐包格式化，基准仍把 stdout 重定向到 /dev/null。对比旧版本时使用此参数可单独观察批量发送带来的收益。

```sh
./build/perf/throughput --trace-packets 2>build/perf/traced.csv
```

[早期版本记录](../benchmarks/results/reactor-macos-arm64.csv)来自同线程按字段写出的实现。当前版本按批刷新下行消息和确认包，默认关闭逐包日志。普通发布可并行查订阅树，跨线程交付通过目标 Worker 的有界队列完成。双 Worker 的 `alternating` 将所有发布者放在同一线程，`paired` 则把发布者分摊给两个线程。比较这两组结果时，需要同时考虑发布端负载分布和跨线程投递成本。

## TCP 回环验证

使用独立 Broker 进程和单对客户端，默认单 Reactor，可用 `--io-threads N` 指定 Worker 数，每批 32 条消息，先预热，再校验 1024 批的全部交付字节和 PUBACK。计时包含 Python 客户端收发与校验，不含报文构造、TLS、持久化和建连。脚本复用 `bench_compare.py` 的启动逻辑，在本机临时端口运行，请在隔离的测试环境执行。

```sh
cmake --build build/perf --target mqtt-broker
python3 benchmarks/verified_tcp.py build/perf/mqtt-broker >build/perf/tcp.csv
python3 benchmarks/verified_tcp.py --io-threads 2 build/perf/mqtt-broker >build/perf/tcp-2.csv
```

可以传入多个版本的可执行文件路径，脚本会逐轮反转顺序。例如运行 `python3 benchmarks/verified_tcp.py --rounds 6 build/before/mqtt-broker build/perf/mqtt-broker`。使用 `--window 1` 可检查低并发时的表现。
