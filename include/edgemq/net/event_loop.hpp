#pragma once
#include "edgemq/net/poller.hpp"
#include "edgemq/net/socket.hpp"
#include <atomic>
#include <thread>
#include <unordered_map>
#include <chrono>
#include <mutex>
#include <span>
#include <vector>
#include <initializer_list>

struct BrokerState;
struct TcpConnection;

namespace edgemq {
class EventLoop;
struct Channel {
    EventLoop *owner{};
    uintptr_t id{};
};

class Timer {
    uint64_t last_;
public:
    explicit Timer(uint64_t now) : last_(now) {}
    bool due(uint64_t now, uint64_t period) {
        if (!period || now - last_ < period) return false;
        last_ = now;
        return true;
    }
};

// Registration and removal require the routing write lock. Consumers resolve
// channel IDs under a routing read lock, never raw pointers across lock changes.
class EventLoop {
    BrokerState& state_;
    Poller poller_;
    Socket reader_{-1}, writer_{-1};
    std::unordered_map<uintptr_t, TcpConnection*> channels_;
    uintptr_t next_{1};
    std::atomic<bool> stopping_{false};
    std::thread thread_;
    std::thread::id owner_;
    std::mutex inboxMutex_;
    std::vector<uintptr_t> pending_, ready_;
    void drainInbox();
    void wake();
    void run();
    bool enqueue(TcpConnection&, std::initializer_list<std::span<const uint8_t>>, size_t);
public:
    explicit EventLoop(BrokerState&);
    ~EventLoop();
    void stop();
    void attach(TcpConnection&);
    void detach(TcpConnection&);
    TcpConnection *lookup(uintptr_t id) const;
    using Parts = std::initializer_list<std::span<const uint8_t>>;
    bool post(TcpConnection&, Parts parts);
    bool postReserved(TcpConnection&, std::span<const uint8_t> bytes);
    bool collect(TcpConnection&, bool dequeue = false);
    bool update(TcpConnection&, uint32_t flags);
    bool isOwner() const { return owner_ == std::this_thread::get_id(); }
};
}
