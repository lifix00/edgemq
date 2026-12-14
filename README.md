# MQTT Broker

## 构建与运行

Broker 使用 C++20 实现，源码位于 `cpp/`。Linux 使用 epoll，macOS 使用 poll。
默认使用单 Reactor。可通过 `--io-threads N` 开启多 Reactor，后台线程独立写入已序列化的状态快照。
保留原命令行参数和状态文件格式。首次迁移请用状态文件副本验证，两个进程应使用各自的状态文件。

需要 CMake 3.20+、支持 C++20 的编译器、Ninja 和 OpenSSL 开发包。
使用 MacPorts 时可在配置命令追加 `-DOPENSSL_ROOT_DIR=/opt/local`。

```sh
cmake -S . -B build/cpp -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build/cpp
ctest --test-dir build/cpp --output-on-failure
./build/cpp/mqtt-broker --port 1883 --state-file build/cpp/broker.state
```

也可以用 `make` 构建，运行 `make test` 执行 CTest 和 Python 测试（需 uv 和 Python 3.13+）。

### 多 Reactor 和连接管理

`--io-threads 0`（默认）在主循环中处理连接。取值 1–32 时，主循环监听、轮询分配连接并驱动定时任务。每个工作线程独立等待 epoll/poll，并通过非阻塞 socketpair 唤醒。跨线程投递先写入目标连接的有界缓冲，由目标线程 flush。每次注册分配独立 Channel ID，回收后忽略旧事件。退出时先停止工作线程，再由主线程处理遗嘱、发送缓冲和最终快照。

`BrokerState` 持有连接表、会话索引、订阅树和保留消息。事件处理与定时任务共享互斥锁，等待 I/O 时释放锁。协议处理和收发临界区仍会串行执行，尚未验证多核吞吐收益。配置、TLS 上下文、指标和持久化服务仍按进程共享，每个进程运行一个 Broker。

### 完整服务联调（Docker Compose）

需要 Docker Compose v2、OpenSSL 和能拉取镜像的网络。在仓库根目录运行以下命令。脚本创建本地实验环境，模拟站每 8 秒切换 58.5°C 和 35°C。只有模拟站使用合成数据，后端连接实际的 MySQL 8.4、InfluxDB 2.7 和 Grafana。

```sh
sh deploy/lab.sh up
```

脚本首次运行生成 `deploy/.env`，该文件已被 Git 和 Docker 构建上下文排除。请保留此文件与对应数据卷。网关、Broker 和数据库仅在 Compose 网络内通信。Grafana 只映射到 [本机 33080 端口](http://127.0.0.1:33080/d/edgemq-station01)，账号为 `admin`，密码取自 `GRAFANA_PASSWORD`。此配置使用实验环境初始化令牌，部署到共享环境前需为 Grafana 单独设置只读令牌。

监控端提交 SQLite 后确认 MQTT 消息，两个独立进程分别同步到 MySQL 和 InfluxDB。MySQL 数据库 `ems` 包含 `stations`、`telemetry`、`alarms` 三张表。每个高温样本有一条告警记录。同步使用站点和毫秒时间戳去重，远端提交后才写本地回执。InfluxDB 保存时序指标，Grafana 自动加载 8 个面板。

验收程序从启动时刻开始等待新数据，检查 MySQL 正常和高温样本及关联告警、InfluxDB 对应时间戳和温度、Grafana 八个面板的实际查询结果。仅看到容器启动不算通过。成功时输出 `"verified": true`，超时返回非零退出码。

```sh
sh deploy/lab.sh verify  # 再次验证新样本
sh deploy/lab.sh logs    # 近期日志
sh deploy/lab.sh down    # 停止并保留数据卷
```

### MySQL 短时故障实验

仅在可中断的实验环境执行 `python3 deploy/recovery.py`。脚本会停止 Compose 中的 mysql，观察至少 8 个新样本和两种温度状态，至少 5 个样本需收到 InfluxDB 导出确认。随后启动 MySQL，等待两路回执并逐条核对故障窗口的 MySQL 时间戳、温度、告警标志和告警记录。恢复耗时从启动命令返回算起，包括等待两路回执和查询的时间。

脚本通过 finally 尝试重启 MySQL。若宿主机断电或进程被强制终止，可用 `docker compose --env-file deploy/.env -f deploy/compose.yaml start mysql` 恢复。该实验仅验证已写入 SQLite 的样本，不覆盖网关断网或本地磁盘故障。

### Reactor 吞吐量实验

```sh
cmake -S . -B build/perf -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF
cmake --build build/perf --target throughput
./build/perf/throughput 2>build/perf/results.csv
```

[原始 64 组记录](bench/results/reactor-macos-arm64.csv)来自 macOS arm64 的 Release 构建。8 对生产者和消费者、每对独立主题、64 字节载荷、QoS 1 发布与 QoS 0 订阅、窗口 32。每轮预热后校验 131072 条消息的 PUBACK、交付内容和顺序。每种配置 8 轮轮换顺序，下表为中位数，单位为已交付消息/秒。

| 分配方式 | 单 Reactor | 1 个 worker | 2 个 worker | 4 个 worker |
| --- | ---: | ---: | ---: | ---: |
| alternating，依次分配发布端和订阅端 | 287428 | 287007 | 576627 | 570629 |
| paired，每对固定到同一线程 | 295055 | 296721 | 296273 | 289697 |

使用 Unix socketpair 和真实 MQTT 状态机，排除了建连、TCP、TLS、持久化及主循环定时任务。跨线程投递会在目标写缓冲中累积数据，目标线程随后批量 flush；同线程路径直接尝试写入。跨线程配置的增益可能来自写入合并，不能据此证明并行协议处理带来加速。共享状态锁仍会串行化分发。4 线程跨线程模式最低一轮仅 217139 条/秒，需在目标 Linux 环境复测。

### EMS 本地演示

在项目根目录完成上面的编译后，分别在四个终端执行以下四条命令。演示使用明文、无认证的本地测试环境。Broker 监听所有 IPv4 接口，请在隔离网络中运行。

```sh
./build/cpp/mqtt-broker --port 1883 --io-threads 2 --state-file build/cpp/ems.state
python3 ems/simulator.py --temperature 58.5
uv run --no-project --with 'paho-mqtt>=2,<3' python ems/monitor.py monitor --db build/ems.sqlite
./build/cpp/ems-gateway 127.0.0.1 1502 127.0.0.1 1883
```

网关每轮建立短连接，完成后间隔 2 秒再采集。追加 `--once` 可单次运行。演示固定站点 station01，只启动一个网关。Modbus TCP 单元 1，功能码 03，从地址 0 读取 7 个大端寄存器。以下映射仅适用于本仓库的模拟站。

| 地址 | 字段 | 类型 | 单位/每计数 |
| --- | --- | --- | --- |
| 0 | voltage | u16 | 0.1 V |
| 1 | current | i16 | 0.1 A |
| 2 | temperature | i16 | 0.1 °C |
| 3 | soc | u16 | 0.1% |
| 4 | soh | u16 | 0.1% |
| 5 | power | i16 | 0.1 kW |
| 6 | frequency | u16 | 0.01 Hz |

网关发布 `ems/station01/telemetry`（JSON）和 `ems/station01/alarm`（温度 ≥55°C 为 `high_temperature`，否则为 `normal`）。两者均为 QoS 1 保留消息。监控端订阅遥测，按毫秒时间戳去重，提交 SQLite 后确认有效消息。停止模拟器超过 7 秒可观察离线提示。以 `--temperature 35` 重启模拟器可验证恢复。该阈值仅供演示。网关没有持久化重发队列，网络中断期间可能丢失采样。

```sh
python3 ems/monitor.py report --db build/ems.sqlite
python3 -m unittest ems.test_monitor
```

报表按本地日期显示样本数、最高温度、平均 SOC 和告警样本数。可选的 InfluxDB 2 导出需要提前配置环境变量 `INFLUX_URL`、`INFLUX_ORG`、`INFLUX_BUCKET` 和 `INFLUX_TOKEN`，使用具有目标桶写权限的令牌。执行下列命令可持续同步；每批最多 500 行，收到 HTTP 204 后标记已导出。

```sh
while true; do python3 ems/monitor.py export --db build/ems.sqlite; sleep 5; done
```

在 Grafana 中导入 `ems/grafana.json`，选择已配置的 InfluxDB Flux 数据源，将 Bucket 变量改成实际桶名（默认 ems）。看板覆盖 7 项遥测和高温告警。

### GoogleTest 与 pytest

CMake 优先使用已安装的 GoogleTest 1.12 或更高版本（Debian 可安装 `libgtest-dev`），找不到时通过 FetchContent 下载固定版本。离线构建可在配置时传入 `-DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=/path/to/googletest`，指向包含顶层 CMakeLists.txt 的源码目录。仅编译服务端可用 `-DBUILD_TESTING=OFF`。

CTest 自动发现 GoogleTest 用例，测试使用本地 socketpair 和临时状态文件。

```sh
./build/cpp/broker_tests --gtest_list_tests
./build/cpp/broker_tests --gtest_filter='MqttCodec.*'
ctest --test-dir build/cpp --output-on-failure
```

运行完整 TCP 集成测试需要可绑定回环地址的环境、pytest 和 openssl 命令。

```sh
export BROKER_BIN="$PWD/build/cpp/mqtt-broker"
export EMS_GATEWAY="$PWD/build/cpp/ems-gateway"
BROKER_IO_THREADS=0 uv run --no-install-project python -m pytest tests/ -q
BROKER_IO_THREADS=2 uv run --no-install-project python -m pytest tests/ -q
```

### Google Benchmark 微基准

默认关闭。开启后优先查找系统的 Google Benchmark 1.7+（Debian 可安装 `libbenchmark-dev`），缺失时下载 v1.8.3。离线配置可追加 `-DFETCHCONTENT_SOURCE_DIR_BENCHMARK=/path/to/benchmark`。

```sh
cmake -S . -B build/bench -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF -DEDGEMQ_BENCHMARKS=ON
cmake --build build/bench --target broker_bench
./build/bench/broker_bench --benchmark_repetitions=5 --benchmark_report_aggregates_only=true
```

`EncodeHeader` 和 `DecodeHeader` 的参数是 MQTT 剩余长度，覆盖 1 至 4 字节的变长编码，计时不含负载复制。
`MatchTopic` 的参数是精确订阅数，另含两条通配符订阅。每轮重复查找同一个主题，预先校验三条命中。计时排除建树、网络 I/O 和消息投递，不能换算成 Broker 端到端吞吐量。

### C++ 源码导航

- `cpp/broker/codec.cpp` 负责编解码 MQTT 固定头，区分半包、非法报文和已完整的固定头。
- `cpp/net/` 管理套接字所有权和就绪事件。
- `cpp/broker/server.cpp` 处理监听、事件分发、定时任务和优雅退出。
- `cpp/broker/connection.cpp` 管理 TLS、缓冲区和背压。
- `cpp/broker/mqtt.cpp` 解析报文并驱动协议状态机。
- `cpp/broker/session.cpp`、`subscription.cpp` 和 `topic_trie.cpp` 管理会话与路由。
- `cpp/broker/persistence.cpp` 合并快照并在退出前同步写入最终状态。

## 运行配置

默认状态文件为 `mqtt-broker.state`；传 `--state-file ""` 可关闭持久化。

```bash
# 持久化到指定文件
./build/cpp/mqtt-broker --port 1883 --state-file data/broker.state

# TLS：所有连接走 TLS，不回落到明文
./build/cpp/mqtt-broker --port 8883 --tls-cert cert.pem --tls-key key.pem

# 认证 + ACL
./build/cpp/mqtt-broker --port 1883 --username alice --password secret --acl-file acl.txt
```

完整参数见 `./build/cpp/mqtt-broker --help`。

## 能力

| 模块 | 支持 |
| --- | --- |
| 协议 | MQTT 3.1.1，QoS 0/1/2，Retained，Will，Keepalive，PING |
| 会话 | `clean_session=0`，订阅恢复，离线队列，packet id 管理，inflight 重传 |
| 可靠性 | ACK 超时、最大重传次数、持久会话 TTL 过期 |
| 网络 | 非阻塞 accept/read/write，动态缓冲，EPOLLOUT 背压，SIGTERM 优雅退出 |
| 安全 | TLS 1.2+，用户名/密码认证，发布/订阅/Will 的 topic ACL |
| 运维 | `SIGUSR1` 统计、周期指标、资源上限、状态文件原子落盘 |
| 质量 | pytest 集成测试、ASan/UBSan、GitHub Actions |
