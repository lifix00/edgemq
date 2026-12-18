#include "edgemq/broker/subscription.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/broker/topic_trie.hpp"

#include <cstdio>
#include <cstring>
#include <memory>
#include <new>
#include <string>

namespace edgemq {

int SubscriptionManager::add(Session *sess, std::string_view filter, QoS qos) {
    if (!sess || &sess->owner_ != &state.sessions)
        return -1;

    const size_t len = filter.size();
    if (len == 0 || len >= MaxFilterLen)
        return -1;

    TopicNode *node = trie_.find(filter);
    if (node) {
        for (Subscription *s = node->subscribers; s; s = s->nextInTopic) {
            if (s->session == sess) {
                s->qos = qos;
                sess->touch();
                return 0;
            }
        }
    }

    if (!state.persistence.loading() && state.config.max_subscriptions > 0 &&
        sess->subscriptionCount_ >= static_cast<size_t>(state.config.max_subscriptions)) {
        fprintf(stderr, "session '%s' subscription limit reached (%d)\n", sess->clientId(),
                state.config.max_subscriptions);
        return -1;
    }

    try {
        entries_.emplace_back();
    } catch (const std::bad_alloc &) {
        return -1;
    }
    auto *s = &entries_.back();
    s->position = std::prev(entries_.end());
    memcpy(s->topicFilter, filter.data(), len);
    s->topicFilter[len] = '\0';
    s->session = sess;
    s->qos = qos;

    if (!node) {
        node = trie_.findOrCreate(filter);
        if (!node) {
            entries_.pop_back();
            return -1;
        }
    }
    s->node = node;

    // 挂到 trie 节点的订阅者链表
    s->nextInTopic = node->subscribers;
    node->subscribers = s;

    // 挂到会话的订阅链表头部
    s->nextInSession = sess->firstSubscription_;
    s->previousInSession = nullptr;
    if (sess->firstSubscription_)
        sess->firstSubscription_->previousInSession = s;
    sess->firstSubscription_ = s;
    sess->subscriptionCount_++;

    sess->touch();

    return 0;
}

void SubscriptionManager::erase(Subscription *victim) {
    Session *sess = victim->session;
    TopicNode *node = victim->node;

    if (node) {
        Subscription **pp = &node->subscribers;
        while (*pp && *pp != victim)
            pp = &(*pp)->nextInTopic;
        if (*pp)
            *pp = victim->nextInTopic;
    }

    if (sess) {
        if (victim->previousInSession)
            victim->previousInSession->nextInSession = victim->nextInSession;
        else
            sess->firstSubscription_ = victim->nextInSession;
        if (victim->nextInSession)
            victim->nextInSession->previousInSession = victim->previousInSession;
        if (sess->subscriptionCount_ > 0)
            sess->subscriptionCount_--;
    }

    entries_.erase(victim->position);
    if (node)
        trie_.prune(node);
}

void SubscriptionManager::removeAll(Session *sess) {
    if (!sess || &sess->owner_ != &state.sessions)
        return;

    while (sess->firstSubscription_) {
        Subscription *victim = sess->firstSubscription_;
        erase(victim);
    }
    sess->subscriptionCount_ = 0;
    if (!sess->clean())
        state.persistence.markDirty();
}

int SubscriptionManager::remove(Session *sess, std::string_view filter) {
    if (!sess || &sess->owner_ != &state.sessions || filter.empty())
        return 0;

    TopicNode *node = trie_.find(filter);
    if (!node)
        return 0;

    Subscription *victim = nullptr;
    for (Subscription *s = node->subscribers; s; s = s->nextInTopic) {
        if (s->session == sess) {
            victim = s;
            break;
        }
    }
    if (!victim)
        return 0;

    erase(victim);

    sess->touch();
    return 1;
}

// ==== filter 校验与字符串匹配（retained 仍在使用）====

bool validTopicFilter(std::string_view filter) {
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

bool topicMatches(std::string_view filter, std::string_view topic) {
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

int deliverToSession(Session *sess, std::string_view topic, std::span<const std::uint8_t> payload,
                     QoS qos, bool retain) {
    // QoS 0 only reads routing state. Other deliveries mutate inflight/offline state.
    std::unique_lock<std::mutex> delivery;
    if (qos != QoS::AtMostOnce)
        delivery = sess->lockDelivery();
    MqttConnection *connection = sess->connection();
    // 离线（或已被接管、等待回收）的会话：QoS0 丢弃，QoS1/QoS2 持久会话入队
    if (!connection || connection->retired()) {
        if (qos != QoS::AtMostOnce && !sess->clean()) {
            if (sess->enqueue(topic, payload, qos, retain) == 0)
                return 1;
            fprintf(stderr, "session '%s' offline queue full, drop message\n", sess->clientId());
        }
        countDropped();
        return 0;
    }

    if (qos == QoS::AtMostOnce) {
        if (sendPublish(connection, {topic, payload, qos, retain, false, 0}) < 0) {
            countDropped();
            return 0;
        }
        countSent();
        return 1;
    }

    // QoS1/QoS2：为会话分配 packet id，登记 inflight 后发送。
    // 本函数只负责发送，不等待确认；PUBACK/PUBREC/PUBCOMP 由 mqtt.cpp
    // 的 handle_* 处理，超时重传由 retryMessages 负责。
    std::uint16_t packet_id = sess->allocatePacketId();
    if (packet_id == 0) {
        fprintf(stderr, "fd=%d inflight table full, drop qos%u msg\n", connection->fd(),
                wireValue(qos));
        countDropped();
        return 0;
    }

    InflightEntry *e = sess->addInflight(packet_id, qos, retain, topic, payload);
    if (!e) {
        fprintf(stderr, "fd=%d out of memory for inflight msg\n", connection->fd());
        countDropped();
        return 0;
    }

    if (sendPublish(connection, {e->topic, e->payload, qos, retain, false, packet_id}) < 0) {
        sess->removeInflight(packet_id);
        countDropped();
        return 0;
    }
    countSent();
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
    for (Subscription *sub = subs; sub; sub = sub->nextInTopic) {
        // 投递 QoS = min(pub_qos, sub_qos)
        const QoS deliver_qos = ctx->qos < sub->qos ? ctx->qos : sub->qos;
        delivered +=
            deliverToSession(sub->session, ctx->topic, ctx->payload, deliver_qos, ctx->retain);
    }
    return delivered;
}

int deliver_subscribers_cb(Subscription *subs, void *ctx) {
    return deliver_subscribers(subs, static_cast<const DeliverContext *>(ctx));
}
} // namespace

int SubscriptionManager::deliver(std::string_view topic, std::span<const std::uint8_t> payload,
                                 QoS qos) {
    if (topic.empty())
        return 0;

    DeliverContext ctx{topic, payload, qos, false};
    return trie_.match(topic.data(), topic.size(), deliver_subscribers_cb, &ctx);
}

} // namespace edgemq
