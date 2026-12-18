#include "edgemq/broker/connection_manager.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include <cstdio>
#include <memory>
#include <new>
namespace edgemq {
ConnectionManager::ConnectionManager(BrokerState &owner) : state(owner) {
}
// Exceptional teardown runs after workers join. Do not publish Wills from a destructor.
ConnectionManager::~ConnectionManager() {
    // Iterative teardown avoids recursion for large connection counts.
    while (activeHead_) {
        auto current = std::move(activeHead_);
        activeHead_ = std::move(current->links_.next);
    }
}
MqttConnection *ConnectionManager::create(edgemq::Socket socket) {
    constexpr size_t initialBufferBytes = 4096;
    auto connection = std::unique_ptr<MqttConnection>(new (std::nothrow)
                                                          MqttConnection(state, std::move(socket)));
    if (!connection ||
        !connection->input_.reserveTail(initialBufferBytes, state.config.max_read_buffer) ||
        !connection->output_.reserveTail(initialBufferBytes, state.config.max_write_buffer) ||
        !connection->transport_.initialize(state.tls.get()))
        return nullptr;
    if (activeHead_)
        activeHead_->links_.previous = connection.get();
    connection->links_.next = std::move(activeHead_);
    activeHead_ = std::move(connection);
    ++state.accepted;
    return activeHead_.get();
}

MqttConnection *ConnectionManager::next(MqttConnection *connection) const {
    return connection ? connection->links_.next.get() : nullptr;
}
void ConnectionManager::destroy(MqttConnection *connection) {
    if (!connection)
        return;

    // Keep the object alive through session cleanup and Will delivery.
    auto *previous = connection->links_.previous;
    auto &link = previous ? previous->links_.next : activeHead_;
    auto retiring = std::move(link);
    link = std::move(retiring->links_.next);
    if (link)
        link->links_.previous = previous;
    // 会话可能比连接活得更久（clean_session=0）
    Session *s = connection->protocol().session();
    if (s) {
        s->releaseForClose();
        if (s->clean())
            state.sessions.remove(s);
        else
            s->markOffline();
    }

    // 异常断开时发布 Will；正常 DISCONNECT 已提前 clear
    publishWill(connection);

    ++state.closed;
}

// Workers only retire the channel. Unregister and free with exclusive access,
// after every reader of this generation has left its dispatch scope.
void ConnectionManager::retire(MqttConnection *connection) {
    if (!connection || &connection->broker() != &state || connection->retired_.exchange(true))
        return;
    auto &head = retiredHead_;
    connection->links_.nextRetired = head.load(std::memory_order_relaxed);
    while (!head.compare_exchange_weak(connection->links_.nextRetired, connection,
                                       std::memory_order_release, std::memory_order_relaxed)) {
    }
}

void ConnectionManager::reclaimRetired() {
    auto &head = retiredHead_;
    while (auto *list = head.exchange(nullptr, std::memory_order_acquire)) {
        MqttConnection *fifo = nullptr;
        while (list) {
            auto *next = list->links_.nextRetired;
            list->links_.nextRetired = fifo;
            fifo = list;
            list = next;
        }
        while (fifo) {
            auto *connection = fifo;
            fifo = connection->links_.nextRetired;
            if (connection->channel_.owner)
                connection->channel_.owner->detach(*connection);
            else
                state.poller.remove(connection->fd());
            destroy(connection);
        }
    }
}

void ConnectionManager::expireIdleClients(edgemq::TimePoint now) {
    for (MqttConnection *connection = activeHead_.get(); connection;
         connection = next(connection)) {
        if (!connection->retired() && connection->protocol().keepAliveExpired(now)) {
            printf("fd=%d keepalive timeout after %u s\n", connection->fd(),
                   connection->protocol().keepAliveSeconds);
            retire(connection);
        }
    }
}
} // namespace edgemq
