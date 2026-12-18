#include "edgemq/broker/broker_worker.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/server.hpp"
#include <cstdio>
#include <cstring>
#include <exception>
#include <sys/socket.h>
#include <system_error>

namespace edgemq {
BrokerWorker::BrokerWorker(BrokerState &state) : state_(state) {
    int pair[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) < 0)
        throw std::system_error(errno, std::generic_category(), "reactor wakeup");
    wakeupReader_ = Socket(pair[0]);
    wakeupWriter_ = Socket(pair[1]);
    wakeupReader_.setNonBlocking(true);
    wakeupWriter_.setNonBlocking(true);
    if (!poller_.watch(wakeupReader_.fd(), nullptr, Poller::Read))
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
    ownerThread_ = thread_.get_id();
}

void BrokerWorker::wake() {
    // A full nonblocking socket already has a pending notification.
    while (write(wakeupWriter_.fd(), "w", 1) < 0 && errno == EINTR) {
    }
}

MqttConnection *BrokerWorker::lookup(uintptr_t id) const {
    auto it = channels_.find(id);
    return it == channels_.end() || it->second->retired() ? nullptr : it->second;
}

// Multiple producers append whole frames under a short lock. One ID per channel
// is sufficient, regardless of how many publishers target the same subscriber.
bool BrokerWorker::post(MqttConnection &connection, Parts parts) {
    size_t total = 0;
    for (auto part : parts) {
        if (part.size() > state_.config.max_write_buffer - total)
            return false;
        total += part.size();
    }
    return connection.reserveQueuedBytes(total) && enqueue(connection, parts, total);
}

bool BrokerWorker::postReserved(MqttConnection &connection, std::span<const uint8_t> bytes) {
    return enqueue(connection, {bytes}, bytes.size());
}

bool BrokerWorker::enqueue(MqttConnection &connection, Parts parts, size_t total) {
    bool notify = false;
    {
        std::lock_guard lock(inboxMutex_);
        if (connection.retired() ||
            !connection.inbox_.reserve(total, state_.config.max_write_buffer)) {
            connection.queuedBytes_.fetch_sub(total, std::memory_order_relaxed);
            return false;
        }
        if (!connection.inbox_.scheduled()) {
            notify = pendingChannels_.empty();
            try {
                pendingChannels_.push_back(connection.channel_.id);
            } catch (const std::bad_alloc &) {
                connection.queuedBytes_.fetch_sub(total, std::memory_order_relaxed);
                return false;
            }
        }
        connection.inbox_.append(parts);
    }
    if (notify)
        wake();
    return true;
}

// Only the owner (or the main thread after all joins) transfers bytes to output.
bool BrokerWorker::collect(MqttConnection &connection, bool dequeue) {
    std::lock_guard lock(inboxMutex_);
    if (connection.inbox_.drain(connection.output_, state_.config.max_write_buffer, dequeue))
        return true;
    state_.connections.retire(&connection);
    return false;
}
void ConnectionInbox::append(BrokerWorker::Parts parts) {
    for (auto part : parts) {
        if (!part.empty())
            std::memcpy(queuedFrames_.tail(), part.data(), part.size());
        queuedFrames_.commit(part.size());
    }
    scheduled_ = true;
    hasFrames_.store(true, std::memory_order_release);
}
bool ConnectionInbox::drain(Buffer &output, size_t limit, bool dequeue) {
    if (dequeue)
        scheduled_ = false;
    if (queuedFrames_.size()) {
        if (!output.size())
            std::swap(output, queuedFrames_);
        else {
            if (!output.append(queuedFrames_.data(), queuedFrames_.size(), limit))
                return false;
            queuedFrames_.consume(queuedFrames_.size());
        }
    }
    hasFrames_.store(false, std::memory_order_release);
    return true;
}
void BrokerWorker::drainInbox() {
    {
        std::lock_guard lock(inboxMutex_);
        readyChannels_.swap(pendingChannels_);
    }
    for (auto id : readyChannels_) {
        auto *connection = lookup(id);
        if (connection && collect(*connection, true) && connection->pendingOutput() &&
            connection->flush() < 0)
            state_.connections.retire(connection);
    }
    readyChannels_.clear();
}

void BrokerWorker::stop() {
    thread_.request_stop();
    wake();
    if (thread_.joinable())
        thread_.join();
}

BrokerWorker::~BrokerWorker() {
    stop();
}

void BrokerWorker::attach(MqttConnection &connection) {
    connection.channel_ = {this, nextChannelId_++};
    channels_.emplace(connection.channel_.id, &connection);
    connection.updateInterest();
}

void BrokerWorker::detach(MqttConnection &connection) {
    // Exclusive routing lock excludes post(), drainInbox() and channel reuse.
    if (connection.inbox_.scheduled())
        std::erase(pendingChannels_, connection.channel_.id);
    channels_.erase(connection.channel_.id);
    poller_.remove(connection.fd());
    connection.channel_ = {};
    if (!isOwner())
        wake();
}

bool BrokerWorker::update(MqttConnection &connection, uint32_t flags) {
    bool ok = poller_.watch(connection.fd(), reinterpret_cast<void *>(connection.channel_.id),
                            flags, connection.registeredEvents_ != 0);
    if (ok && !isOwner())
        wake();
    return ok;
}

void BrokerWorker::run(std::stop_token stop) {
    std::unique_lock init(state_.mutex);
    TrafficScope scope(state_.workerTraffic.emplace_back());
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
                    while (::read(wakeupReader_.fd(), buf, sizeof buf) > 0) {
                    }
                    continue;
                }
                auto *connection = lookup(id);
                if (!connection)
                    continue;
                events[i].data.ptr = connection;
                BrokerServer::dispatchClient(events[i], &read);
            }
            // Drain even if a saturated poll result omitted the wake descriptor.
            // Reading the wake first prevents losing a concurrent notification.
            drainInbox();
        }
        if (state_.connections.hasRetired()) {
            std::lock_guard write(state_.mutex);
            state_.connections.reclaimRetired();
        }
    }
}
} // namespace edgemq
