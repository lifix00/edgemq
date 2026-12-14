#include "edgemq/broker/state.hpp"
#include <new>
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/subscription.hpp"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

uint64_t session_wall_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

static unsigned session_hash(const char *client_id) {
    unsigned h = 5381;
    while (*client_id)
        h = ((h << 5) + h) ^ (unsigned char)*client_id++;
    return h % SessionManager::bucketCount;
}

bool StoredMessage::copy_message(const char *name, size_t name_size,
                                 const uint8_t *data, size_t data_size) {
    auto key = std::unique_ptr<char[]>(new (std::nothrow) char[name_size]);
    auto body = std::unique_ptr<uint8_t[]>(new (std::nothrow) uint8_t[data_size]);
    if (!key || !body) return false;
    if (name_size) memcpy(key.get(), name, name_size);
    if (data_size) memcpy(body.get(), data, data_size);
    topic = std::move(key);
    payload = std::move(body);
    topic_len = name_size;
    payload_len = data_size;
    return true;
}

void session_store_init(void) {
    memset(brokerState().sessions.buckets, 0, sizeof(brokerState().sessions.buckets));
}

session_t *SessionManager::find(const char *client_id) const {
    if (!client_id)
        return nullptr;
    unsigned b = session_hash(client_id);
    for (session_t *s = buckets[b]; s; s = s->hash_next) {
        if (strcmp(s->client_id, client_id) == 0)
            return s;
    }
    return nullptr;
}

session_t *session_find(const char *client_id) { return brokerState().sessions.find(client_id); }

void session_touch(session_t *s) {
    if (s)
        s->last_active_seq = ++brokerState().sessions.sequence;
}

int session_persistent_count(void) {
    int n = 0;
    for (session_t *s = session_first(); s; s = session_next(s)) {
        if (!s->clean_session)
            n++;
    }
    return n;
}

static int evict_oldest_offline_session(void) {
    session_t *victim = nullptr;
    for (session_t *s = session_first(); s; s = session_next(s)) {
        if (s->clean_session || s->conn)
            continue;
        if (!victim || s->last_active_seq < victim->last_active_seq)
            victim = s;
    }
    if (!victim)
        return -1;

    printf("evict offline session '%s' (max_sessions=%d)\n",
           victim->client_id, g_config.max_sessions);
    session_destroy(victim);
    return 0;
}

session_t *session_create(const char *client_id, uint8_t clean_session,
                          uint16_t keep_alive) {
    if (!client_id || strlen(client_id) >= MAX_CLIENT_ID_LEN)
        return nullptr;

    if (clean_session == 0 && !persistence_is_loading() &&
        g_config.max_sessions > 0) {
        while (session_persistent_count() >= g_config.max_sessions) {
            if (evict_oldest_offline_session() < 0) {
                fprintf(stderr,
                        "session limit reached (%d), reject '%s'\n",
                        g_config.max_sessions, client_id);
                return nullptr;
            }
        }
    }

    session_t *s = new (std::nothrow) session_t{};
    if (!s)
        return nullptr;

    snprintf(s->client_id, sizeof(s->client_id), "%s", client_id);
    s->clean_session = clean_session;
    s->keep_alive = keep_alive;
    s->next_packet_id = 1;
    s->last_active_seq = ++brokerState().sessions.sequence;

    unsigned b = session_hash(s->client_id);
    s->hash_next = brokerState().sessions.buckets[b];
    brokerState().sessions.buckets[b] = s;
    persistence_save();
    return s;
}

void session_attach(session_t *s, connection_t *c) {
    s->conn = c;
    c->session = s;
    c->state = CONN_STATE_CONNECTED;
    s->offline_since_ms = 0;
    session_touch(s);
    persistence_save();
}

void session_mark_offline(session_t *s) {
    if (!s || s->conn)
        return;
    s->offline_since_ms = session_wall_now_ms();
    session_touch(s);
}

void session_detach(session_t *s) {
    if (!s || !s->conn)
        return;
    connection_t *c = s->conn;
    s->conn = nullptr;
    c->session = nullptr;
    c->state = CONN_STATE_CONNECTING;
    session_mark_offline(s);
}

void session_destroy(session_t *s) {
    if (!s)
        return;

    session_detach(s);
    subscription_remove_all(s);
    session_inflight_clear(s);
    session_queue_clear(s);
    session_incoming_qos2_clear(s);

    unsigned b = session_hash(s->client_id);
    session_t **pp = &brokerState().sessions.buckets[b];
    while (*pp) {
        if (*pp == s) {
            *pp = s->hash_next;
            break;
        }
        pp = &(*pp)->hash_next;
    }
    delete s;
    persistence_save();
}

session_t *SessionManager::first(void) const {
    for (unsigned i = 0; i < SessionManager::bucketCount; i++) {
        if (buckets[i])
            return buckets[i];
    }
    return nullptr;
}

session_t *session_first(void) { return brokerState().sessions.first(); }

session_t *SessionManager::next(session_t *s) const {
    if (!s)
        return nullptr;
    if (s->hash_next)
        return s->hash_next;

    unsigned b = session_hash(s->client_id);
    for (unsigned i = b + 1; i < SessionManager::bucketCount; i++) {
        if (buckets[i])
            return buckets[i];
    }
    return nullptr;
}

session_t *session_next(session_t *s) { return brokerState().sessions.next(s); }

void session_clear_all(void) {
    session_t *s = session_first();
    while (s) {
        session_t *next = session_next(s);
        session_destroy(s);
        s = next;
    }
}

void session_expire_offline(uint64_t now_ms) {
    if (g_config.session_expiry_ms <= 0)
        return;

    uint64_t ttl = (uint64_t)g_config.session_expiry_ms;
    session_t *s = session_first();
    while (s) {
        // session_destroy() 会释放 s，先算好 next
        session_t *next = session_next(s);
        if (!s->clean_session && !s->conn && s->offline_since_ms != 0 &&
            now_ms >= s->offline_since_ms &&
            now_ms - s->offline_since_ms >= ttl) {
            printf("expire offline session '%s' (offline %llu ms)\n",
                   s->client_id,
                   (unsigned long long)(now_ms - s->offline_since_ms));
            session_destroy(s);
        }
        s = next;
    }
}

// ==== packet id / inflight ====

uint16_t session_alloc_packet_id(session_t *s) {
    if (s->inflight_count >= MAX_INFLIGHT)
        return 0;

    // packet id 1..65535 循环，跳过仍被 inflight 占用的编号
    for (uint32_t i = 0; i < 65535; i++) {
        if (s->next_packet_id == 0)
            s->next_packet_id = 1;

        uint16_t pid = s->next_packet_id;
        s->next_packet_id = (pid == 65535) ? 1 : (uint16_t)(pid + 1);

        if (!session_inflight_find(s, pid))
            return pid;
    }
    return 0;
}

inflight_entry_t *session_inflight_find(session_t *s, uint16_t packet_id) {
    for (int i = 0; i < MAX_INFLIGHT; i++) {
        if (s->inflight[i].in_use && s->inflight[i].packet_id == packet_id)
            return &s->inflight[i];
    }
    return nullptr;
}

inflight_entry_t *session_inflight_add(session_t *s, uint16_t packet_id,
                                       uint8_t qos, uint8_t retain,
                                       const char *topic, size_t topic_len,
                                       const uint8_t *payload,
                                       size_t payload_len) {
    if (s->inflight_count >= MAX_INFLIGHT)
        return nullptr;

    inflight_entry_t *slot = nullptr;
    for (int i = 0; i < MAX_INFLIGHT; i++) {
        if (!s->inflight[i].in_use) {
            slot = &s->inflight[i];
            break;
        }
    }
    if (!slot)
        return nullptr;

    if (!slot->copy_message(topic, topic_len, payload, payload_len))
        return nullptr;
    slot->packet_id = packet_id;
    slot->in_use = 1;
    slot->qos = qos;
    // QoS1 等 PUBACK；QoS2 先等 PUBREC，收到 PUBREC 后转 WAIT_PUBCOMP。
    slot->state = (qos == 2) ? INFLIGHT_WAIT_PUBREC : INFLIGHT_WAIT_PUBACK;
    slot->retain = retain;
    slot->last_sent_ms = connection_now_ms();
    slot->first_sent_ms = slot->last_sent_ms;
    slot->retry_count = 0;
    s->inflight_count++;
    session_touch(s);
    persistence_save();
    return slot;
}

int session_inflight_remove(session_t *s, uint16_t packet_id) {
    inflight_entry_t *e = session_inflight_find(s, packet_id);
    if (!e)
        return 0;

    *e = {};
    s->inflight_count--;
    session_touch(s);
    persistence_save();
    return 1;
}

void session_inflight_clear(session_t *s) {
    for (int i = 0; i < MAX_INFLIGHT; i++) {
        if (s->inflight[i].in_use) {
            s->inflight[i] = {};
        }
    }
    s->inflight_count = 0;
}

// ==== 入站 QoS2 ====

incoming_qos2_entry_t *session_incoming_qos2_find(session_t *s,
                                                  uint16_t packet_id) {
    for (int i = 0; i < MAX_INCOMING_QOS2; i++) {
        if (s->incoming_qos2[i].in_use &&
            s->incoming_qos2[i].packet_id == packet_id)
            return &s->incoming_qos2[i];
    }
    return nullptr;
}

incoming_qos2_entry_t *session_incoming_qos2_add(
    session_t *s, uint16_t packet_id, uint8_t retain, const char *topic,
    size_t topic_len, const uint8_t *payload, size_t payload_len) {
    if (s->incoming_qos2_count >= MAX_INCOMING_QOS2)
        return nullptr;

    incoming_qos2_entry_t *slot = nullptr;
    for (int i = 0; i < MAX_INCOMING_QOS2; i++) {
        if (!s->incoming_qos2[i].in_use) {
            slot = &s->incoming_qos2[i];
            break;
        }
    }
    if (!slot)
        return nullptr;

    if (!slot->copy_message(topic, topic_len, payload, payload_len))
        return nullptr;
    slot->packet_id = packet_id;
    slot->in_use = 1;
    slot->retain = retain;
    s->incoming_qos2_count++;
    session_touch(s);
    persistence_save();
    return slot;
}

int session_incoming_qos2_remove(session_t *s, uint16_t packet_id) {
    incoming_qos2_entry_t *e = session_incoming_qos2_find(s, packet_id);
    if (!e)
        return 0;

    *e = {};
    s->incoming_qos2_count--;
    session_touch(s);
    persistence_save();
    return 1;
}

void session_incoming_qos2_clear(session_t *s) {
    for (int i = 0; i < MAX_INCOMING_QOS2; i++) {
        if (s->incoming_qos2[i].in_use) {
            s->incoming_qos2[i] = {};
        }
    }
    s->incoming_qos2_count = 0;
}

// ==== 离线队列 ====

int session_queue_push(session_t *s, const char *topic, size_t topic_len,
                       const uint8_t *payload, size_t payload_len, uint8_t qos,
                       uint8_t retain) {
    if (s->queue_count >= MAX_QUEUED_MESSAGES)
        return -1;

    queued_message_t *q = new (std::nothrow) queued_message_t{};
    if (!q)
        return -1;

    if (!q->copy_message(topic, topic_len, payload, payload_len)) {
        delete q;
        return -1;
    }
    q->qos = qos;
    q->retain = retain;
    q->next = nullptr;

    if (s->queue_tail)
        s->queue_tail->next = q;
    else
        s->queue_head = q;
    s->queue_tail = q;
    s->queue_count++;
    session_touch(s);
    persistence_save();
    return 0;
}

queued_message_t *session_queue_peek(session_t *s) { return s->queue_head; }

void session_queue_pop(session_t *s) {
    queued_message_t *q = s->queue_head;
    if (!q)
        return;

    s->queue_head = q->next;
    if (!s->queue_head)
        s->queue_tail = nullptr;
    s->queue_count--;

    delete q;

    session_touch(s);
    persistence_save();
}

void session_queue_clear(session_t *s) {
    queued_message_t *q = s->queue_head;
    while (q) {
        queued_message_t *next = q->next;
        delete q;
        q = next;
    }
    s->queue_head = nullptr;
    s->queue_tail = nullptr;
    s->queue_count = 0;
}
