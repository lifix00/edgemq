#include "edgemq/broker/session.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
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

edgemq::WallTimePoint session_wall_now() {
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

} // namespace

void session_store_init() {
    brokerState().sessions.entries.clear();
}

Session *SessionManager::find(std::string_view client_id) const {
    auto it = entries.find(client_id);
    return it == entries.end() ? nullptr : it->second.get();
}

Session *session_find(std::string_view client_id) {
    return brokerState().sessions.find(client_id);
}

void session_touch(Session *s) {
    if (!s)
        return;
    s->last_active_seq = ++brokerState().sessions.sequence;
    // clean session 不进入快照。持久会话离线时也要保存过期时间的起点。
    if (!s->clean_session)
        persistence_save();
}

int session_persistent_count() {
    int n = 0;
    for (const auto &[id, session] : brokerState().sessions.entries) {
        (void)id;
        if (!session->clean_session)
            n++;
    }
    return n;
}

static int evict_oldest_offline_session() {
    Session *victim = nullptr;
    for (const auto &[id, session] : brokerState().sessions.entries) {
        (void)id;
        Session *s = session.get();
        if (s->clean_session || s->conn)
            continue;
        if (!victim || s->last_active_seq < victim->last_active_seq)
            victim = s;
    }
    if (!victim)
        return -1;

    printf("evict offline session '%s' (max_sessions=%d)\n", victim->client_id,
           g_config.max_sessions);
    session_destroy(victim);
    return 0;
}

Session *session_create(std::string_view client_id, bool clean_session, std::uint16_t keep_alive) {
    if (client_id.size() >= MaxClientIdLen)
        return nullptr;

    if (!clean_session && !persistence_is_loading() && g_config.max_sessions > 0) {
        while (session_persistent_count() >= g_config.max_sessions) {
            if (evict_oldest_offline_session() < 0) {
                fprintf(stderr, "session limit reached (%d), reject '%.*s'\n",
                        g_config.max_sessions, static_cast<int>(client_id.size()),
                        client_id.data());
                return nullptr;
            }
        }
    }

    auto s = std::unique_ptr<Session>(new (std::nothrow) Session{});
    if (!s)
        return nullptr;

    if (!client_id.empty())
        memcpy(s->client_id, client_id.data(), client_id.size());
    s->client_id[client_id.size()] = '\0';
    s->clean_session = clean_session;
    s->keep_alive = keep_alive;
    s->next_packet_id = 1;

    auto *raw = s.get();
    try {
        const auto [it, inserted] =
            brokerState().sessions.entries.emplace(std::string(client_id), std::move(s));
        (void)it;
        if (!inserted)
            return nullptr;
    } catch (const std::bad_alloc &) {
        return nullptr;
    }
    session_touch(raw);
    return raw;
}

void session_attach(Session *s, TcpConnection *c) {
    s->conn = c;
    c->session = s;
    c->state = ConnectionState::Connected;
    s->offline_since = {};
    session_touch(s);
}

void session_mark_offline(Session *s) {
    if (!s || s->conn)
        return;
    s->offline_since = session_wall_now();
    session_touch(s);
}

void session_detach(Session *s) {
    if (!s || !s->conn)
        return;
    TcpConnection *c = s->conn;
    s->conn = nullptr;
    c->session = nullptr;
    c->state = ConnectionState::Connecting;
    session_mark_offline(s);
}

void session_destroy(Session *s) {
    if (!s)
        return;

    session_detach(s);
    subscription_remove_all(s);
    session_inflight_clear(s);
    session_queue_clear(s);
    session_incoming_qos2_clear(s);

    if (!s->clean_session)
        persistence_save();
    auto &entries = brokerState().sessions.entries;
    auto it = entries.find(std::string_view(s->client_id));
    if (it != entries.end())
        entries.erase(it);
}

void session_clear_all() {
    auto &entries = brokerState().sessions.entries;
    while (!entries.empty())
        session_destroy(entries.begin()->second.get());
}

void session_expire_offline(edgemq::WallTimePoint now_ms) {
    if (g_config.session_expiry <= std::chrono::milliseconds::zero())
        return;

    auto &entries = brokerState().sessions.entries;
    for (auto it = entries.begin(); it != entries.end();) {
        auto next = std::next(it);
        Session *s = it->second.get();
        if (!s->clean_session && !s->conn && s->offline_since != edgemq::WallTimePoint{} &&
            now_ms >= s->offline_since && now_ms - s->offline_since >= g_config.session_expiry) {
            const auto offline_ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(now_ms - s->offline_since)
                    .count();
            printf("expire offline session '%s' (offline %lld ms)\n", s->client_id,
                   static_cast<long long>(offline_ms));
            session_destroy(s);
        }
        it = next;
    }
}

// ==== packet id / inflight ====

std::uint16_t session_alloc_packet_id(Session *s) {
    if (s->inflight.size() >= MaxInflight)
        return 0;

    // packet id 1..65535 循环，跳过仍被 inflight 占用的编号
    for (std::uint32_t i = 0; i < 65535; i++) {
        if (s->next_packet_id == 0)
            s->next_packet_id = 1;

        std::uint16_t pid = s->next_packet_id;
        s->next_packet_id = (pid == 65535) ? 1 : static_cast<std::uint16_t>(pid + 1);

        if (!session_inflight_find(s, pid))
            return pid;
    }
    return 0;
}

InflightEntry *session_inflight_find(Session *s, std::uint16_t packet_id) {
    return s->inflight.find(packet_id);
}

InflightEntry *session_inflight_add(Session *s, std::uint16_t packet_id, QoS qos, bool retain,
                                    std::string_view topic, std::span<const std::uint8_t> payload) {
    auto *slot = s->inflight.insert(packet_id);
    if (!slot)
        return nullptr;
    if (!storeMessage(*slot, topic, payload)) {
        s->inflight.erase(packet_id);
        return nullptr;
    }
    slot->qos = qos;
    // QoS1 等 PUBACK；QoS2 先等 PUBREC，收到 PUBREC 后转 WAIT_PUBCOMP。
    slot->state = qos == QoS::ExactlyOnce ? InflightState::WaitPubRec : InflightState::WaitPubAck;
    slot->retain = retain;
    slot->last_sent = edgemq::SteadyClock::now();
    slot->first_sent = slot->last_sent;
    slot->retry_count = 0;
    session_touch(s);
    return slot;
}

int session_inflight_remove(Session *s, std::uint16_t packet_id) {
    if (!s->inflight.erase(packet_id))
        return 0;
    session_touch(s);
    return 1;
}

void session_inflight_clear(Session *s) {
    s->inflight.clear();
}

// ==== 入站 QoS2 ====

IncomingQoS2Entry *session_incoming_qos2_find(Session *s, std::uint16_t packet_id) {
    return s->incoming_qos2.find(packet_id);
}

IncomingQoS2Entry *session_incoming_qos2_add(Session *s, std::uint16_t packet_id, bool retain,
                                             std::string_view topic,
                                             std::span<const std::uint8_t> payload) {
    auto *slot = s->incoming_qos2.insert(packet_id);
    if (!slot)
        return nullptr;
    if (!storeMessage(*slot, topic, payload)) {
        s->incoming_qos2.erase(packet_id);
        return nullptr;
    }
    slot->retain = retain;
    session_touch(s);
    return slot;
}

int session_incoming_qos2_remove(Session *s, std::uint16_t packet_id) {
    if (!s->incoming_qos2.erase(packet_id))
        return 0;
    session_touch(s);
    return 1;
}

void session_incoming_qos2_clear(Session *s) {
    s->incoming_qos2.clear();
}

// ==== 离线队列 ====

int session_queue_push(Session *s, std::string_view topic, std::span<const std::uint8_t> payload,
                       QoS qos, bool retain) {
    if (s->offline_queue.size() >= MaxQueuedMessages)
        return -1;

    QueuedMessage message;
    message.qos = qos;
    message.retain = retain;
    if (!storeMessage(message, topic, payload))
        return -1;
    try {
        s->offline_queue.push_back(std::move(message));
    } catch (const std::bad_alloc &) {
        return -1;
    }
    session_touch(s);
    return 0;
}

QueuedMessage *session_queue_peek(Session *s) {
    return s->offline_queue.empty() ? nullptr : &s->offline_queue.front();
}

void session_queue_pop(Session *s) {
    if (s->offline_queue.empty())
        return;
    s->offline_queue.pop_front();
    session_touch(s);
}

void session_queue_clear(Session *s) {
    s->offline_queue.clear();
}

} // namespace edgemq
