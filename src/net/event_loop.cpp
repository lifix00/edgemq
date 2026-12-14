#include "edgemq/net/event_loop.hpp"
#include "edgemq/broker/server.hpp"
#include "edgemq/broker/connection.hpp"
#include <system_error>
#include <sys/socket.h>

namespace edgemq {
EventLoop::EventLoop(BrokerState& state) : state_(state) {
    int pair[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) < 0)
        throw std::system_error(errno, std::generic_category(), "reactor wakeup");
    reader_ = Socket(pair[0]);
    writer_ = Socket(pair[1]);
    reader_.setNonBlocking(true);
    writer_.setNonBlocking(true);
    if (!poller_.watch(reader_.fd(), nullptr, Poller::Read))
        throw std::system_error(errno, std::generic_category(), "watch wakeup");
    thread_ = std::thread(&EventLoop::run, this);
    owner_ = thread_.get_id();
}

void EventLoop::wake() {
    // A full nonblocking socket already has a pending notification.
    while (write(writer_.fd(), "w", 1) < 0 && errno == EINTR) {}
}

void EventLoop::stop() {
    if (stopping_.exchange(true)) return;
    wake();
    if (thread_.joinable()) thread_.join();
}
EventLoop::~EventLoop() { stop(); }

void EventLoop::attach(TcpConnection& c) {
    c.channel = {this, next_++};
    channels_.emplace(c.channel.id, &c);
    connection_update_events(&c);
}

void EventLoop::detach(TcpConnection& c) {
    channels_.erase(c.channel.id);
    poller_.remove(c.fd);
    c.channel = {};
    wake();
}

bool EventLoop::update(TcpConnection& c, uint32_t flags) {
    bool ok = poller_.watch(c.fd, reinterpret_cast<void*>(c.channel.id),
                            flags, c.epoll_events != 0);
    wake();
    return ok;
}

void EventLoop::run() {
    StateScope scope(state_);
    Poller::Event events[64];
    while (!stopping_) {
        int n = poller_.wait(events, 64, 200);
        if (n < 0) {
            if (errno == EINTR) continue;
            state_.failed = true;
            return;
        }
        std::lock_guard lock(state_.mutex);
        for (int i = 0; i < n; ++i) {
            auto id = reinterpret_cast<uintptr_t>(events[i].data.ptr);
            if (!id) {
                char buf[256];
                while (read(reader_.fd(), buf, sizeof buf) > 0) {}
                continue;
            }
            auto entry = channels_.find(id);
            if (entry == channels_.end()) continue;
            events[i].data.ptr = entry->second;
            BrokerServer::dispatchClient(events[i]);
        }
        connection_reap_dead();
    }
}
}
