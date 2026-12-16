#include "edgemq/net/event_loop.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/server.hpp"
#include <cstdio>
#include <cstring>
#include <exception>
#include <sys/socket.h>
#include <system_error>

namespace edgemq {
EventLoop::EventLoop(BrokerState &state) : state_(state) {
    int pair[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) < 0)
        throw std::system_error(errno, std::generic_category(), "reactor wakeup");
    reader_ = Socket(pair[0]);
    writer_ = Socket(pair[1]);
    reader_.setNonBlocking(true);
    writer_.setNonBlocking(true);
    if (!poller_.watch(reader_.fd(), nullptr, Poller::Read))
        throw std::system_error(errno, std::generic_category(), "watch wakeup");
    thread_ = std::jthread([this](std::stop_token stop) {
        try {
            run(std::move(stop));
        } catch (const std::exception &error) {
            fprintf(stderr, "worker thread failed: %s\n", error.what());
            state_.failed = true;
        } catch (...) {
            fprintf(stderr, "worker thread failed: unknown exception\n");
            state_.failed = true;
        }
    });
    owner_ = thread_.get_id();
}

void EventLoop::wake() {
    // A full nonblocking socket already has a pending notification.
    while (write(writer_.fd(), "w", 1) < 0 && errno == EINTR) {
    }
}

TcpConnection *EventLoop::lookup(uintptr_t id) const {
    auto it = channels_.find(id);
    return it == channels_.end() || it->second->dead ? nullptr : it->second;
}

// Multiple producers append whole frames under a short lock. One ID per channel
// is sufficient, regardless of how many publishers target the same subscriber.
bool EventLoop::post(TcpConnection &c, Parts parts) {
    size_t total = 0;
    for (auto part : parts) {
        if (part.size() > g_config.max_write_buffer - total)
            return false;
        total += part.size();
    }
    return c.charge(total) && enqueue(c, parts, total);
}

bool EventLoop::postReserved(TcpConnection &c, std::span<const uint8_t> bytes) {
    return enqueue(c, {bytes}, bytes.size());
}

bool EventLoop::enqueue(TcpConnection &c, Parts parts, size_t total) {
    bool notify = false;
    {
        std::lock_guard lock(inboxMutex_);
        if (c.dead || !c.inbox.reserveTail(total, g_config.max_write_buffer)) {
            c.queuedBytes.fetch_sub(total, std::memory_order_relaxed);
            return false;
        }
        if (!c.inboxQueued) {
            notify = pending_.empty();
            try {
                pending_.push_back(c.channel.id);
            } catch (const std::bad_alloc &) {
                c.queuedBytes.fetch_sub(total, std::memory_order_relaxed);
                return false;
            }
            c.inboxQueued = true;
        }
        for (auto part : parts) {
            if (!part.empty())
                std::memcpy(c.inbox.tail(), part.data(), part.size());
            c.inbox.commit(part.size());
        }
        c.hasInbox.store(true, std::memory_order_release);
    }
    if (notify)
        wake();
    return true;
}

// Only the owner (or the main thread after all joins) transfers bytes to output.
bool EventLoop::collect(TcpConnection &c, bool dequeue) {
    std::lock_guard lock(inboxMutex_);
    if (dequeue)
        c.inboxQueued = false;
    if (c.inbox.size()) {
        if (!c.output.size()) {
            std::swap(c.output, c.inbox);
        } else {
            if (!c.output.append(c.inbox.data(), c.inbox.size(), g_config.max_write_buffer)) {
                connection_mark_dead(&c);
                return false;
            }
            c.inbox.consume(c.inbox.size());
        }
    }
    c.hasInbox.store(false, std::memory_order_release);
    return true;
}

void EventLoop::drainInbox() {
    {
        std::lock_guard lock(inboxMutex_);
        ready_.swap(pending_);
    }
    for (auto id : ready_) {
        auto *c = lookup(id);
        if (c && collect(*c, true) && c->output.size() && c->flush() < 0)
            connection_mark_dead(c);
    }
    ready_.clear();
}

void EventLoop::stop() {
    thread_.request_stop();
    wake();
    if (thread_.joinable())
        thread_.join();
}

EventLoop::~EventLoop() {
    stop();
}

void EventLoop::attach(TcpConnection &c) {
    c.channel = {this, next_++};
    channels_.emplace(c.channel.id, &c);
    connection_update_events(&c);
}

void EventLoop::detach(TcpConnection &c) {
    // Exclusive routing lock excludes post(), drainInbox() and channel reuse.
    if (c.inboxQueued)
        std::erase(pending_, c.channel.id);
    channels_.erase(c.channel.id);
    poller_.remove(c.fd());
    c.channel = {};
    if (!isOwner())
        wake();
}

bool EventLoop::update(TcpConnection &c, uint32_t flags) {
    bool ok =
        poller_.watch(c.fd(), reinterpret_cast<void *>(c.channel.id), flags, c.epoll_events != 0);
    if (ok && !isOwner())
        wake();
    return ok;
}

void EventLoop::run(std::stop_token stop) {
    std::unique_lock init(state_.mutex);
    StateScope scope(state_, &state_.workerTraffic.emplace_back());
    init.unlock();
    Poller::Event events[64];
    while (!stop.stop_requested()) {
        int n = poller_.wait(events, 64, 200);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            state_.failed = true;
            return;
        }
        {
            std::shared_lock read(state_.mutex);
            for (int i = 0; i < n; ++i) {
                auto id = reinterpret_cast<uintptr_t>(events[i].data.ptr);
                if (!id) {
                    char buf[256];
                    while (::read(reader_.fd(), buf, sizeof buf) > 0) {
                    }
                    continue;
                }
                auto *c = lookup(id);
                if (!c)
                    continue;
                events[i].data.ptr = c;
                BrokerServer::dispatchClient(events[i], &read);
            }
            // Drain even if a saturated poll result omitted the wake descriptor.
            // Reading the wake first prevents losing a concurrent notification.
            drainInbox();
        }
        if (state_.deadHead.load(std::memory_order_acquire)) {
            std::lock_guard write(state_.mutex);
            connection_reap_dead();
        }
    }
}
} // namespace edgemq
