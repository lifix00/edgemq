#include "edgemq/broker/session.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/broker/subscription.hpp"

#include <chrono>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <memory>
#include <new>
#include <string>

namespace edgemq {

edgemq::WallTimePoint wallNow() {
    return edgemq::WallClock::now();
}

namespace {

bool storeMessage(StoredMessage &out, std::string_view topic,
                  std::span<const std::uint8_t> payload) try {
    if (topic.empty())
        out.topic.clear();
    else
        out.topic.assign(topic.data(), topic.size());
    if (payload.empty())
        out.payload.clear();
    else
        out.payload.assign(payload.begin(), payload.end());
    return true;
} catch (const std::bad_alloc &) {
    return false;
}

} // 匿名命名空间

Session *SessionManager::find(std::string_view client_id) const {
    auto it = entries.find(client_id);
    return it == entries.end() ? nullptr : it->second.get();
}

void Session::touch() {
    owner_.touch(this);
}
void SessionManager::touch(Session *s) {
    if (!s)
        return;
    s->activitySequence_ = ++sequence;
    // 临时会话不进入快照。持久会话离线时也要保存过期时间的起点。
    if (!s->cleanSession_)
        changes_.markDirty();
}

int SessionManager::persistentCount() const {
    int n = 0;
    for (const auto &[id, session] : entries) {
        (void)id;
        if (!session->cleanSession_)
            n++;
    }
    return n;
}

int SessionManager::evictOldest() {
    Session *victim = nullptr;
    for (const auto &[id, session] : entries) {
        (void)id;
        Session *s = session.get();
        if (s->cleanSession_ || s->connection())
            continue;
        if (!victim || s->activitySequence_ < victim->activitySequence_)
            victim = s;
    }
    if (!victim)
        return -1;

    printf("evict offline session '%s' (max_sessions=%d)\n", victim->clientId_,
           config_.max_sessions);
    remove(victim);
    return 0;
}

Session *SessionManager::create(std::string_view client_id, bool clean_session,
                                std::uint16_t keep_alive) {
    if (client_id.size() >= MaxClientIdLen || entries.contains(client_id))
        return nullptr;

    if (!clean_session && !changes_.loading() && config_.max_sessions > 0) {
        while (persistentCount() >= config_.max_sessions) {
            if (evictOldest() < 0) {
                fprintf(stderr, "session limit reached (%d), reject '%.*s'\n",
                        config_.max_sessions, static_cast<int>(client_id.size()),
                        client_id.data());
                return nullptr;
            }
        }
    }

    auto s = std::unique_ptr<Session>(new (std::nothrow) Session(*this));
    if (!s)
        return nullptr;

    if (!client_id.empty())
        memcpy(s->clientId_, client_id.data(), client_id.size());
    s->clientId_[client_id.size()] = '\0';
    s->cleanSession_ = clean_session;
    s->keepAliveSeconds_ = keep_alive;
    s->nextPacketId_ = 1;

    auto *raw = s.get();
    try {
        const auto [it, inserted] = entries.emplace(std::string(client_id), std::move(s));
        (void)it;
        if (!inserted)
            return nullptr;
    } catch (const std::bad_alloc &) {
        return nullptr;
    }
    touch(raw);
    return raw;
}

SessionManager::ConnectResult SessionManager::connect(MqttConnection &connection,
                                                      const char *clientId, bool clean,
                                                      std::uint16_t keepAlive) {
    if (&connection.broker().sessions != this || connection.protocol().connected())
        return {};
    Session *s = find(clientId);
    bool session_present = false;

    if (s) {
        // 同一客户端标识只能有一个在线连接。先解除旧连接的绑定，避免旧连接回收时误将新会话标记为离线。
        if (s->connection()) {
            MqttConnection *old = s->connection();
            s->releaseForClose();
            printf("fd=%d takeover client_id='%s' from fd=%d\n", connection.fd(), clientId,
                   old->fd());
            connection.broker().connections.retire(old);
        }

        // 只要新旧任一方要求清理会话，就丢弃旧状态。只有双方都使用持久会话才能续接。
        if (s->cleanSession_ || clean) {
            remove(s);
            s = nullptr;
        } else {
            session_present = true;
        }
    }

    if (!s) {
        s = create(clientId, clean, keepAlive);
        if (!s)
            return {};
    } else {
        s->keepAliveSeconds_ = keepAlive;
        s->cleanSession_ = clean;
    }

    s->attach(connection);
    return {s, session_present};
}
void Session::attach(MqttConnection &connection) {
    assert(!connection_ && !connection.protocol().session());
    connection_ = &connection;
    connection.protocol().bindSession(*this);
    offlineSince_ = {};
    touch();
}
void Session::releaseForClose() {
    if (!connection_)
        return;
    connection_->protocol().releaseSessionForClose();
    connection_ = nullptr;
}
void Session::detach() {
    if (!connection_)
        return;
    connection_->protocol().detachSession();
    connection_ = nullptr;
    markOffline();
}
void Session::markOffline() {
    if (connection_)
        return;
    offlineSince_ = wallNow();
    touch();
}
void SessionManager::remove(Session *s) {
    if (!s || &s->owner_ != this)
        return;

    s->detach();
    subscriptions_.removeAll(s);

    if (!s->cleanSession_)
        changes_.markDirty();

    auto it = entries.find(std::string_view(s->clientId_));
    if (it != entries.end())
        entries.erase(it);
}

void SessionManager::clear() {
    while (!entries.empty())
        remove(entries.begin()->second.get());
}

void SessionManager::expireOffline(edgemq::WallTimePoint now_ms) {
    if (config_.session_expiry <= std::chrono::milliseconds::zero())
        return;

    for (auto it = entries.begin(); it != entries.end();) {
        auto next = std::next(it);
        Session *s = it->second.get();
        if (!s->cleanSession_ && !s->connection() && s->offlineSince_ != edgemq::WallTimePoint{} &&
            now_ms >= s->offlineSince_ &&
            now_ms - s->offlineSince_ >= config_.session_expiry) {
            const auto offline_ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(now_ms - s->offlineSince_)
                    .count();
            printf("expire offline session '%s' (offline %lld ms)\n", s->clientId_,
                   static_cast<long long>(offline_ms));
            remove(s);
        }
        it = next;
    }
}

// ==== 报文标识符与等待确认的消息 ====

std::uint16_t Session::allocatePacketId() {
    if (inflight_.size() >= MaxInflight)
        return 0;

    // 报文标识符在 1 到 65535 之间循环，跳过仍被 inflight_ 占用的编号
    for (std::uint32_t i = 0; i < 65535; i++) {
        if (nextPacketId_ == 0)
            nextPacketId_ = 1;

        std::uint16_t pid = nextPacketId_;
        nextPacketId_ = (pid == 65535) ? 1 : static_cast<std::uint16_t>(pid + 1);

        if (!findInflight(pid))
            return pid;
    }
    return 0;
}

InflightEntry *Session::findInflight(std::uint16_t packet_id) {
    return inflight_.find(packet_id);
}

InflightEntry *Session::addInflight(std::uint16_t packet_id, QoS qos, bool retain,
                                    std::string_view topic, std::span<const std::uint8_t> payload) {
    auto *slot = inflight_.insert(packet_id);
    if (!slot)
        return nullptr;
    if (!storeMessage(*slot, topic, payload)) {
        inflight_.erase(packet_id);
        return nullptr;
    }
    slot->qos = qos;
    // QoS1 等 PUBACK；QoS2 先等 PUBREC，收到 PUBREC 后转 WAIT_PUBCOMP。
    slot->state = qos == QoS::ExactlyOnce ? InflightState::WaitPubRec : InflightState::WaitPubAck;
    slot->retain = retain;
    slot->last_sent = edgemq::SteadyClock::now();
    slot->first_sent = slot->last_sent;
    slot->retry_count = 0;
    touch();
    return slot;
}

int Session::removeInflight(std::uint16_t packet_id) {
    if (!inflight_.erase(packet_id))
        return 0;
    touch();
    return 1;
}

// ==== 入站 QoS2 ====

IncomingQoS2Entry *Session::findIncoming(std::uint16_t packet_id) {
    return incomingQos2_.find(packet_id);
}

IncomingQoS2Entry *Session::addIncoming(std::uint16_t packet_id, bool retain,
                                        std::string_view topic,
                                        std::span<const std::uint8_t> payload) {
    auto *slot = incomingQos2_.insert(packet_id);
    if (!slot)
        return nullptr;
    if (!storeMessage(*slot, topic, payload)) {
        incomingQos2_.erase(packet_id);
        return nullptr;
    }
    slot->retain = retain;
    touch();
    return slot;
}

int Session::removeIncoming(std::uint16_t packet_id) {
    if (!incomingQos2_.erase(packet_id))
        return 0;
    touch();
    return 1;
}

// ==== 离线队列 ====

int Session::enqueue(std::string_view topic, std::span<const std::uint8_t> payload, QoS qos,
                     bool retain) {
    if (offlineQueue_.size() >= MaxQueuedMessages)
        return -1;

    QueuedMessage message;
    message.qos = qos;
    message.retain = retain;
    if (!storeMessage(message, topic, payload))
        return -1;
    try {
        offlineQueue_.push_back(std::move(message));
    } catch (const std::bad_alloc &) {
        return -1;
    }
    touch();
    return 0;
}

InflightEntry *Session::promoteQueued() {
    if (offlineQueue_.empty())
        return nullptr;
    auto id = allocatePacketId();
    if (!id)
        return nullptr;
    const auto &message = offlineQueue_.front();
    auto *entry = addInflight(id, message.qos, message.retain, message.topic, message.payload);
    if (entry)
        offlineQueue_.pop_front();
    return entry;
}
QueuedMessage *Session::frontQueued() {
    return offlineQueue_.empty() ? nullptr : &offlineQueue_.front();
}

} // edgemq 命名空间
