# EMS 演示与服务联调

## EMS 本地演示

按 [README](../README.md) 在项目根目录完成编译后，分别在四个终端执行以下四条命令。演示使用明文、无认证的本地测试环境。Broker 监听所有 IPv4 接口，请在隔离网络中运行。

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

## 完整服务联调（Docker Compose）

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

## MySQL 短时故障实验

仅在可中断的实验环境执行 `python3 deploy/recovery.py`。脚本会停止 Compose 中的 mysql，观察至少 8 个新样本和两种温度状态，至少 5 个样本需收到 InfluxDB 导出确认。随后启动 MySQL，等待两路回执并逐条核对故障窗口的 MySQL 时间戳、温度、告警标志和告警记录。恢复耗时从启动命令返回算起，包括等待两路回执和查询的时间。

脚本通过 finally 尝试重启 MySQL。若宿主机断电或进程被强制终止，可用 `docker compose --env-file deploy/.env -f deploy/compose.yaml start mysql` 恢复。该实验仅验证已写入 SQLite 的样本，不覆盖网关断网或本地磁盘故障。
