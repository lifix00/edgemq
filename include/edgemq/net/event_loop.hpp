#pragma once
#include "edgemq/net/poller.hpp"
#include "edgemq/net/socket.hpp"
#include <atomic>
#include <thread>
#include <unordered_map>
#include <chrono>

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

// Channel table changes and dispatch are serialized by BrokerState::mutex.
// Only the wait itself runs outside the lock. IDs protect queued events from fd reuse.
class EventLoop {
    BrokerState& state_;
    Poller poller_;
    Socket reader_{-1}, writer_{-1};
    std::unordered_map<uintptr_t, TcpConnection*> channels_;
    uintptr_t next_{1};
    std::atomic<bool> stopping_{false};
    std::thread thread_;
    std::thread::id owner_;
    void wake();
    void run();
public:
    explicit EventLoop(BrokerState&);
    ~EventLoop();
    void stop();
    void attach(TcpConnection&);
    void detach(TcpConnection&);
    bool update(TcpConnection&, uint32_t flags);
    bool isOwner() const { return owner_ == std::this_thread::get_id(); }
};
}
