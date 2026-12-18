#pragma once
#include "edgemq/clock.hpp"
#include "edgemq/net/poller.hpp"
#include "edgemq/net/socket.hpp"
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <mutex>
#include <span>
#include <stop_token>
#include <thread>
#include <unordered_map>
#include <vector>

namespace edgemq {
class BrokerWorker;
struct BrokerState;
class MqttConnection;
struct WorkerChannel {
    BrokerWorker *owner{};
    uintptr_t id{};
};

class Timer {
    TimePoint last_;

  public:
    explicit Timer(TimePoint now) : last_(now) {}
    bool due(TimePoint now, std::chrono::milliseconds period) {
        if (period <= std::chrono::milliseconds::zero() || now - last_ < period)
            return false;
        last_ = now;
        return true;
    }
};

// 注册和移除通道须持有路由写锁。处理事件时，在读锁下按通道 ID 查找连接。
// 释放锁后，原连接可能已被回收，重新加锁后必须再次查找。
class BrokerWorker {
    BrokerState &state_;
    Poller poller_;
    Socket wakeupReader_{-1}, wakeupWriter_{-1};
    std::unordered_map<uintptr_t, MqttConnection *> channels_;
    uintptr_t nextChannelId_{1};
    std::thread::id ownerThread_;
    std::mutex inboxMutex_;
    std::vector<uintptr_t> pendingChannels_, readyChannels_;
    // 成员按声明的逆序析构。线程放在最后，确保它先于收件箱等资源析构。
    // 正常停机时通过 stop() 请求退出，并用 wake() 唤醒等待中的线程。
    std::jthread thread_;
    void drainInbox();
    void wake();
    void run(std::stop_token stop);
    bool enqueue(MqttConnection &, std::initializer_list<std::span<const uint8_t>>, size_t);

  public:
    explicit BrokerWorker(BrokerState &);
    ~BrokerWorker();
    void stop();
    void attach(MqttConnection &);
    void detach(MqttConnection &);
    MqttConnection *lookup(uintptr_t id) const;
    using Parts = std::initializer_list<std::span<const uint8_t>>;
    bool post(MqttConnection &, Parts parts);
    bool postReserved(MqttConnection &, std::span<const uint8_t> bytes);
    bool collect(MqttConnection &, bool dequeue = false);
    bool update(MqttConnection &, uint32_t flags);
    bool isOwner() const { return ownerThread_ == std::this_thread::get_id(); }
};
} // edgemq 命名空间
