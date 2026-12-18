#pragma once

#include "edgemq/broker/session.hpp"
#include "edgemq/broker/topic_trie.hpp"
#include <cstddef>
#include <list>
#include <span>
#include <string_view>

namespace edgemq {

inline constexpr std::size_t MaxFilterLen = 256;

struct TopicNode;

// 一条订阅 = (session, filter, qos)。
// 链表拥有订阅对象。会话和主题树各自维护索引，索引只引用对象，不负责释放。
struct Subscription {
    char topicFilter[MaxFilterLen]{};
    Session *session{};
    QoS qos{};
    TopicNode *node{}; // 所属 trie 节点，删除时无需重新查找路径

    std::list<Subscription>::iterator position;
    Subscription *nextInTopic{};
    Subscription *nextInSession{};
    Subscription *previousInSession{};
};

class SubscriptionManager {
    const BrokerConfig &config_;
    PersistenceChanges &changes_;
    TopicTrie trie_;
    std::list<Subscription> entries_;
    void erase(Subscription *);

  public:
    SubscriptionManager(const BrokerConfig &config, PersistenceChanges &changes)
        : config_(config), changes_(changes) {}
    int add(Session *, std::string_view, QoS);
    int remove(Session *, std::string_view);
    void removeAll(Session *);
    int deliver(std::string_view, std::span<const std::uint8_t>, QoS);
    int count() const { return static_cast<int>(entries_.size()); }
};
// 把一条消息投递给单个会话。
// 在线直接发送；离线且 clean_session=0 的会话在 QoS1/QoS2 时入队。
// 返回 1 成功，0 丢弃/失败
int deliverToSession(Session *sess, std::string_view topic, std::span<const std::uint8_t> payload,
                     QoS qos, bool retain);

// ==== 工具函数 ====

// 主题匹配（filter 与 topic 都按长度处理，不依赖 NUL 结尾）
bool topicMatches(std::string_view filter, std::string_view topic);

// filter 合法性检查（订阅的时候调用）
bool validTopicFilter(std::string_view filter);

} // edgemq 命名空间
