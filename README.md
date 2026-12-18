# MQTT Broker

## 项目结构

| 目录 | 内容 |
| --- | --- |
| `apps/` | mqtt-broker 和 ems-gateway 的程序入口 |
| `include/edgemq/` | 按 broker、net、ems 模块组织的 C++ 头文件 |
| `src/` | 与头文件目录对应的实现 |
| `tests/unit/` | C++ 单元测试（GoogleTest） |
| `tests/integration/` | MQTT 和网关集成测试（pytest） |
| `benchmarks/` | C++ 基准、Python 压测脚本及 results 中的历史数据 |
| `ems/` | Python 模拟站、监控和同步工具 |
| `deploy/` | Docker 镜像、Compose 配置和联调脚本 |
| `docs/` | [EMS 演示与服务联调](docs/ems.md) 和 [性能测试](docs/benchmarks.md) |
| `build/` | 本地构建产物，Git 忽略此目录 |

## 状态与所有权

每个 `BrokerServer` 持有一个 `BrokerState`。配置、ACL、TLS 上下文、Poller 和快照写入线程按实例管理。信号处理仍属于整个进程。

- `SessionManager` 管理会话创建、恢复、接管与过期。`Session` 维护待确认消息、离线队列和 Packet ID。
- `SubscriptionManager` 用一个链表持有订阅，Trie 与会话只保留索引。修改订阅或回收资源需要路由写锁。
- `PersistenceService` 在路由写锁下生成快照。后台线程只接收序列化后的字节，正常停机时同步确认最后一次写入。
- 跨线程投递按路由锁、目标会话锁、工作线程收件箱锁的顺序加锁。QoS 0 的只读路由可以跳过会话锁。

## 连接处理

- `net/TcpConnection` 持有套接字，`TlsStream` 处理 TLS 握手和非阻塞读写重试。可单独构建 `tcp_transport`。
- `broker/MqttConnection` 管理收发缓冲、背压和事件注册。`MqttContext` 保存认证身份、会话绑定、遗嘱与保活时间。只有完整处理的 MQTT 控制报文才刷新保活时间。
- `BrokerWorker` 在所属线程操作套接字。跨线程投递先进入 `ConnectionInbox`，由接收方合并到发送缓冲。
- `ConnectionManager` 维护在线连接和延迟回收队列。工作线程可在路由读锁下标记连接失效，实际摘链和释放需要写锁。切换锁后必须按通道 ID 重新查找连接。

## 构建与运行

Broker 使用 C++20 实现。Linux 使用 epoll，macOS 使用 poll。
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

`--io-threads 0`（默认）在主循环中处理连接。取值 1–32 时，主循环监听、轮询分配连接并驱动定时任务。每个 Worker 独立等待 epoll/poll，负责所属连接的 socket、TLS 和收发缓冲。退出时先停止所有 Worker，再由主线程接收剩余投递、处理遗嘱、排空缓冲并保存最终快照。

多 Worker 共享路由读写锁。非保留 QoS 0/1 发布、PINGREQ、PUBACK、PUBREC 和 PUBCOMP 可以在读锁下并行处理。修改目标会话的未确认事务或离线队列时，额外锁定该会话。连接接管、订阅变更、保留消息、入站 QoS 2 发布和快照等操作仍使用写锁。切换锁时按 Channel ID 重新查找连接，防止旧事件误投给复用文件描述符的新连接。流量计数按 Worker 累加，输出统计时汇总。

同一批输入中，下行 PUBLISH 和确认包按连接合并刷新。跨线程投递使用有界多生产者队列，连续发往同一连接的 QoS 0 报文最多合并 4 KiB，批次结束立即入队。QoS 1/2 报文在目标会话锁内入队。队列从空变为非空时通过 socketpair 唤醒目标 Worker。暂存、已入队和待写字节共用每个连接的写缓冲上限，超限的整包投递失败并计入丢弃统计。

## 运行配置

默认关闭逐包处理日志，保留错误、连接事件和统计。调试时加 `--trace-packets`，其中会包含主题名。性能测试请记录是否开启此选项。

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

## GoogleTest 与 pytest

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

## C++ 源码导航

- `src/broker/codec.cpp` 负责编解码 MQTT 固定头，区分半包、非法报文和已完整的固定头。
- `src/net/` 管理套接字所有权和就绪事件。
- `src/broker/server.cpp` 处理监听、事件分发、定时任务和优雅退出。
- `src/broker/connection.cpp` 管理 TLS、缓冲区和背压。
- `src/broker/mqtt.cpp` 解析报文并驱动协议状态机。
- `src/broker/session.cpp`、`subscription.cpp` 和 `topic_trie.cpp` 管理会话与路由。
- `src/broker/persistence.cpp` 合并快照并在退出前同步写入最终状态。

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
