#pragma once
#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection_manager.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/subscription.hpp"
#include "edgemq/net/poller.hpp"
#include "edgemq/net/tcp_connection.hpp"
#include <atomic>
#include <cassert>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>

namespace edgemq {

// 每个事件循环只写自己的计数器。汇总时持有路由写锁，
// 连同已经停止的事件循环留下的计数一起读取。
struct alignas(64) TrafficCounters {
    unsigned long long received{}, sent{}, dropped{}, bytesIn{}, bytesOut{};
};

struct BrokerRuntime {
    // 工作线程或快照写入线程报告不可恢复的错误，主循环据此退出。
    std::atomic<bool> failed{false};
    // 所有工作线程退出后才置位。主线程接管剩余输出，不再跨线程投递。
    bool draining{};
};

struct BrokerMetrics {
    unsigned long long accepted{}, closed{};
    TrafficCounters mainTraffic;
    // 工作线程长期持有自己的计数器引用，追加新节点不能使旧引用失效。
    std::list<TrafficCounters> workerTraffic;
};

struct BrokerSecurity {
    AccessControl acl;
    TlsContext tls;
};

// 每个 BrokerServer 拥有一份共享状态。工作线程借用同一份状态，才能跨线程匹配订阅。
// 持有路由读锁时，通道、会话和订阅树节点不会被回收。
// 增删这些对象、修改订阅或保留消息、生成一致的快照都需要写锁。
// 同时需要多把锁时，依次获取路由锁、单个目标会话的投递锁、单个工作线程的收件箱锁。
struct BrokerState {
    std::shared_mutex mutex;
    BrokerRuntime runtime;
    BrokerMetrics metrics;
    BrokerConfig config;
    BrokerSecurity security;
    Poller poller; // 主循环始终监听新连接。未启用工作线程时，它也监听客户端。

    // 成员按声明顺序构造。会话管理器借用订阅索引，因此订阅索引要先构造。
    // 析构顺序相反，连接管理器最先销毁，此时会话和其他业务组件仍然有效。
    // *this 引用当前 BrokerState。持久化服务要读写多个业务模块，连接管理器要为新连接绑定所属实例。
    // 中间三个模块只借用配置和快照变更标记，会话管理器还要在删除会话时清理订阅。
    PersistenceService persistence{*this};
    SubscriptionManager subscriptions{config, persistence.changes()};
    SessionManager sessions{config, persistence.changes(), subscriptions};
    RetainedStore retained{config, persistence.changes()};
    ConnectionManager connections{*this};
};

// 作用域内的流量计入当前线程对应的计数器，退出时恢复上一个计数器。
class TrafficScope {
    inline static thread_local TrafficCounters *current_{};
    TrafficCounters *previous_ = current_;

  public:
    explicit TrafficScope(TrafficCounters &counters) { current_ = &counters; }
    TrafficScope(const TrafficScope &) = delete;
    ~TrafficScope() { current_ = previous_; }
    static TrafficCounters &traffic() {
        assert(current_);
        return *current_;
    }
};
} // edgemq 命名空间
