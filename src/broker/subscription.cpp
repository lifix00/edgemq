#include "edgemq/broker/subscription.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/broker/topic_trie.hpp"

#include <cstdio>
#include <cstring>
#include <memory>
#include <new>
#include <string>

namespace edgemq {

// ==== 初始化/遍历 ====

void subscription_init() {
    brokerState().trie.topic_trie_init();
    brokerState().head = nullptr;
    brokerState().tail = nullptr;
    brokerState().count = 0;
}

Subscription *subscription_first() {
    return brokerState().head;
}

Subscription *subscription_next(Subscription *s) {
    return s ? s->next : nullptr;
}

Subscription *subscription_session_first(Session *s) {
    return s ? s->subscriptions : nullptr;
}

Subscription *subscription_session_next(Subscription *s) {
    return s ? s->session_next : nullptr;
}

int subscription_count() {
    return brokerState().count;
}

// ==== 添加/删除 ====

int subscription_add(Session *sess, std::string_view filter, QoS qos) {
    if (!sess)
        return -1;

    const size_t len = filter.size();
    if (len == 0 || len >= MaxFilterLen)
        return -1;
    // trie 接口保持 C 字符串；订阅不是热路径，构造临时 key 即可。
    const std::string key(filter);
    TopicNode *node = brokerState().trie.topic_trie_find(key.c_str());
    if (node) {
        for (Subscription *s = node->subscribers; s; s = s->node_next) {
            if (s->session == sess) {
                s->qos = qos;
                session_touch(sess);
                return 0;
            }
        }
    }

    if (!persistence_is_loading() && g_config.max_subscriptions > 0 &&
        sess->subscription_count >= static_cast<size_t>(g_config.max_subscriptions)) {
        fprintf(stderr, "session '%s' subscription limit reached (%d)\n", sess->client_id,
                g_config.max_subscriptions);
        return -1;
    }

    auto s = std::unique_ptr<Subscription>(new (std::nothrow) Subscription{});
    if (!s)
        return -1;
    memcpy(s->topic_filter, filter.data(), len);
    s->topic_filter[len] = '\0';
    s->session = sess;
    s->qos = qos;

    if (!node) {
        node = brokerState().trie.topic_trie_find_or_create(key.c_str());
        if (!node)
            return -1;
    }
    s->node = node;

    // 挂到 trie 节点的订阅者链表
    s->node_next = node->subscribers;
    node->subscribers = s.get();

    // 挂到全局链表尾部（顺序稳定，便于持久化）
    s->prev = brokerState().tail;
    s->next = nullptr;
    if (brokerState().tail)
        brokerState().tail->next = s.get();
    else
        brokerState().head = s.get();
    brokerState().tail = s.get();

    // 挂到会话的订阅链表头部
    s->session_next = sess->subscriptions;
    s->session_prev = nullptr;
    if (sess->subscriptions)
        sess->subscriptions->session_prev = s.get();
    sess->subscriptions = s.get();
    sess->subscription_count++;

    brokerState().count++;
    session_touch(sess);
    s.release();
    return 0;
}

// 从三个链表和 trie 中摘除一条订阅，并回收空节点；不 delete victim
static void detach_subscription(Subscription *victim) {
    Session *sess = victim->session;
    TopicNode *node = victim->node;

    if (node) {
        Subscription **pp = &node->subscribers;
        while (*pp && *pp != victim)
            pp = &(*pp)->node_next;
        if (*pp)
            *pp = victim->node_next;
    }

    if (victim->prev)
        victim->prev->next = victim->next;
    else
        brokerState().head = victim->next;
    if (victim->next)
        victim->next->prev = victim->prev;
    else
        brokerState().tail = victim->prev;

    if (sess) {
        if (victim->session_prev)
            victim->session_prev->session_next = victim->session_next;
        else
            sess->subscriptions = victim->session_next;
        if (victim->session_next)
            victim->session_next->session_prev = victim->session_prev;
        if (sess->subscription_count > 0)
            sess->subscription_count--;
    }

    if (brokerState().count > 0)
        brokerState().count--;
    if (node)
        brokerState().trie.topic_trie_prune(node);
}

void subscription_remove_all(Session *sess) {
    if (!sess)
        return;

    while (sess->subscriptions) {
        Subscription *victim = sess->subscriptions;
        detach_subscription(victim);
        delete victim;
    }
    sess->subscription_count = 0;
    if (!sess->clean_session)
        persistence_save();
}

int subscription_remove(Session *sess, std::string_view filter) {
    if (!sess || filter.empty())
        return 0;

    const std::string key(filter);
    TopicNode *node = brokerState().trie.topic_trie_find(key.c_str());
    if (!node)
        return 0;

    Subscription *victim = nullptr;
    for (Subscription *s = node->subscribers; s; s = s->node_next) {
        if (s->session == sess) {
            victim = s;
            break;
        }
    }
    if (!victim)
        return 0;

    detach_subscription(victim);
    delete victim;
    session_touch(sess);
    return 1;
}

// ==== filter 校验与字符串匹配（retained 仍在使用）====

bool topic_filter_valid(std::string_view filter) {
    if (filter.empty())
        return false;

    const size_t len = filter.size();
    for (size_t i = 0; i < len; i++) {
        if (filter[i] == '#') {
            // # 必须是最后一个字符
            if (i != len - 1)
                return false;
            // # 独占一层， 前一个符号是 '/' 或者不存在
            if (i > 0 && filter[i - 1] != '/')
                return false;
        } else if (filter[i] == '+') {
            // + 必须独占一层，前一个字符是'/'或开头，后一个字符是'/'或结尾
            if (i > 0 && filter[i - 1] != '/')
                return false;
            if (i + 1 < len && filter[i + 1] != '/')
                return false;
        }
    }
    return true;
}

bool topic_matches(std::string_view filter, std::string_view topic) {
    // 按 '/' 分层；空字符串可能是“没有下一层”，也可能是“空层”（如 "a/"）。
    struct LevelCursor {
        std::string_view rest;
        bool has_level{true};

        std::string_view level() const {
            if (rest.empty())
                return {};
            const size_t slash = rest.find('/');
            return rest.substr(0, slash == std::string_view::npos ? rest.size() : slash);
        }
        void advance() {
            if (!has_level)
                return;
            const size_t slash = rest.find('/');
            if (slash == std::string_view::npos) {
                rest = {};
                has_level = false;
            } else {
                rest.remove_prefix(slash + 1);
            }
        }
    };

    LevelCursor f{filter};
    LevelCursor t{topic};

    for (;;) {
        if (!f.has_level)
            return !t.has_level;

        const std::string_view flevel = f.level();
        if (flevel == "#")
            return f.rest.size() == 1; // # 必须是最后一层
        if (!t.has_level)
            return false;

        const std::string_view tlevel = t.level();
        if (flevel != "+" && flevel != tlevel)
            return false;

        f.advance();
        t.advance();
    }
}

// ==== 投递 ====

int subscription_deliver_to_session(Session *sess, std::string_view topic,
                                    std::span<const std::uint8_t> payload, QoS qos, bool retain) {
    // QoS 0 only reads routing state. Other deliveries mutate inflight/offline state.
    std::unique_lock delivery(sess->deliveryMutex, std::defer_lock);
    if (qos != QoS::AtMostOnce)
        delivery.lock();
    TcpConnection *c = sess->conn;
    // 离线（或已被接管、等待回收）的会话：QoS0 丢弃，QoS1/QoS2 持久会话入队
    if (!c || c->dead) {
        if (qos != QoS::AtMostOnce && !sess->clean_session) {
            if (session_queue_push(sess, topic, payload, qos, retain) == 0)
                return 1;
            fprintf(stderr, "session '%s' offline queue full, drop message\n", sess->client_id);
        }
        metrics_message_dropped();
        return 0;
    }

    if (qos == QoS::AtMostOnce) {
        if (mqtt_send_publish(c, {topic, payload, qos, retain, false, 0}) < 0) {
            metrics_message_dropped();
            return 0;
        }
        metrics_message_sent();
        return 1;
    }

    // QoS1/QoS2：为会话分配 packet id，登记 inflight 后发送。
    // 本函数只负责发送，不等待确认；PUBACK/PUBREC/PUBCOMP 由 mqtt.cpp
    // 的 handle_* 处理，超时重传由 mqtt_retransmit_all 负责。
    std::uint16_t packet_id = session_alloc_packet_id(sess);
    if (packet_id == 0) {
        fprintf(stderr, "fd=%d inflight table full, drop qos%u msg\n", c->fd(), wireValue(qos));
        metrics_message_dropped();
        return 0;
    }

    InflightEntry *e = session_inflight_add(sess, packet_id, qos, retain, topic, payload);
    if (!e) {
        fprintf(stderr, "fd=%d out of memory for inflight msg\n", c->fd());
        metrics_message_dropped();
        return 0;
    }

    if (mqtt_send_publish(c, {e->topic, e->payload, qos, retain, false, packet_id}) < 0) {
        session_inflight_remove(sess, packet_id);
        metrics_message_dropped();
        return 0;
    }
    metrics_message_sent();
    return 1;
}

namespace {
struct DeliverContext {
    std::string_view topic; // 完整 topic，投递时使用（不能用匹配游标）
    std::span<const std::uint8_t> payload;
    QoS qos;
    bool retain;
};

int deliver_subscribers(Subscription *subs, const DeliverContext *ctx) {
    int delivered = 0;
    for (Subscription *sub = subs; sub; sub = sub->node_next) {
        // 投递 QoS = min(pub_qos, sub_qos)
        const QoS deliver_qos = ctx->qos < sub->qos ? ctx->qos : sub->qos;
        delivered += subscription_deliver_to_session(sub->session, ctx->topic, ctx->payload,
                                                     deliver_qos, ctx->retain);
    }
    return delivered;
}

int deliver_subscribers_cb(Subscription *subs, void *ctx) {
    return deliver_subscribers(subs, static_cast<const DeliverContext *>(ctx));
}
} // namespace

int subscription_deliver(std::string_view topic, std::span<const std::uint8_t> payload, QoS qos,
                         bool retain) {
    (void)retain; // 转发给已有订阅者时，RETAIN 一律为 0（MQTT 3.1.1）
    if (topic.empty())
        return 0;

    DeliverContext ctx{topic, payload, qos, false};
    return brokerState().trie.topic_trie_match(topic.data(), topic.size(), deliver_subscribers_cb,
                                               &ctx);
}

} // namespace edgemq
