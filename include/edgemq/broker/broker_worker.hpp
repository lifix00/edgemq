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

// Registration and removal require the routing write lock. Consumers resolve
// channel IDs under a routing read lock, never raw pointers across lock changes.
class BrokerWorker {
    BrokerState &state_;
    Poller poller_;
    Socket wakeupReader_{-1}, wakeupWriter_{-1};
    std::unordered_map<uintptr_t, MqttConnection *> channels_;
    uintptr_t nextChannelId_{1};
    std::thread::id ownerThread_;
    std::mutex inboxMutex_;
    std::vector<uintptr_t> pendingChannels_, readyChannels_;
    // Declared last so it is destroyed first (reverse declaration order);
    // stop()/wake() still provide explicit shutdown before other members.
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
} // namespace edgemq
