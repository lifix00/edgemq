#pragma once
#include "edgemq/clock.hpp"
#include "edgemq/net/socket.hpp"
#include <atomic>
#include <memory>
namespace edgemq {
struct BrokerState;
class MqttConnection;
// 增删活动连接和回收内存都需要路由写锁。
// 持读锁时只能标记连接待回收，重复标记无效，不能直接释放内存。
class ConnectionManager {
    BrokerState &state;
    std::unique_ptr<MqttConnection> activeHead_;
    std::atomic<MqttConnection *> retiredHead_{};
    void destroy(MqttConnection *);

  public:
    explicit ConnectionManager(BrokerState &owner);
    ~ConnectionManager();
    MqttConnection *create(Socket socket);
    void retire(MqttConnection *);
    void reclaimRetired();
    bool hasRetired() const { return retiredHead_.load(std::memory_order_acquire) != nullptr; }
    void expireIdleClients(TimePoint now);
    MqttConnection *first() const { return activeHead_.get(); }
    MqttConnection *next(MqttConnection *) const;
};
} // edgemq 命名空间
