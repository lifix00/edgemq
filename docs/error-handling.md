# 错误处理约定

EdgeMQ 不引入自定义 `Result<T>` 框架或 `std::expected`，按调用边界区分错误处理方式：

| 场景 | 约定 |
| --- | --- |
| 启动阶段资源创建（socket、epoll、event loop） | 抛出 `std::system_error`，由 `main` / `BrokerServer::run` 统一捕获并以非零码退出 |
| 网络运行时失败（read/write/accept/wait） | 使用 `errno`、`ReadResult`、`Status` 或 `-1` 返回，不抛异常 |
| 非法 MQTT 报文 / 协议错误 | 返回 `-1` 断开连接；可回复 CONNACK/SUBACK 时先发送拒绝码 |
| 背压、缓冲区上限、表项上限 | 返回 `false` / `nullptr` / `-1`，由调用方丢弃或关闭连接 |
| 运行路径内存不足 | 捕获 `std::bad_alloc` 并返回失败；不承诺事务级恢复，但保持已有容器/状态不变量 |
| 后台线程不可恢复错误 | 记录到 `stderr`，设置 `BrokerState::failed`（或持久化 `g_dirty`），通知主循环退出 |

约定：

- Reactor/Worker 回调、持久化后台线程的入口都捕获 `std::exception` 与未知异常，避免 `std::terminate()`。
- 持久化后台线程发生不可恢复异常时设置 `BrokerState::failed` 通知主循环退出，并退化为同步写入；`persistence_shutdown()` 返回最终快照写入结果，失败时 `BrokerServer::run()` 返回非零退出码。
- API 返回值只表达业务/协议结果；错误原因以日志与 `errno`/错误码表达。
- 不为了统一风格引入异常包装、协程或额外的错误返回模板。
