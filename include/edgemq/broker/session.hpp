#pragma once

#include "edgemq/clock.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace edgemq {

class MqttConnection;
struct Subscription;

inline constexpr std::size_t MaxInflight = 1024;
inline constexpr std::size_t MaxQueuedMessages = 1024;
inline constexpr std::size_t MaxIncomingQoS2 = 1024;
inline constexpr std::size_t MaxClientIdLen = 128;

enum class QoS : std::uint8_t {
    AtMostOnce = 0,
    AtLeastOnce = 1,
    ExactlyOnce = 2,
};

inline constexpr std::uint8_t wireValue(QoS qos) noexcept {
    return static_cast<std::uint8_t>(qos);
}
inline constexpr bool validQoS(std::uint8_t value) noexcept {
    return value <= 2;
}
inline constexpr QoS qosFromWire(std::uint8_t value) noexcept {
    return static_cast<QoS>(value);
}

// 出站消息当前处于 QoS1/QoS2 握手的哪个阶段。
// 持久化文件中按 1 字节保存，取值顺序不能改变。
enum class InflightState : std::uint8_t {
    WaitPubAck = 0, // QoS1：等待 PUBACK
    WaitPubRec, // QoS2：已发 PUBLISH，等待 PUBREC
    WaitPubComp, // QoS2：已发 PUBREL，等待 PUBCOMP
};

static_assert(sizeof(InflightState) == 1);

// 拥有型消息：离线队列、inflight、retained 保存独立副本。
struct StoredMessage {
    std::string topic;
    std::vector<std::uint8_t> payload;
};

// 一条已发送、等待确认的 QoS1/QoS2 消息
struct InflightEntry : StoredMessage {
    std::uint16_t packet_id{};
    QoS qos{};
    InflightState state{InflightState::WaitPubAck};
    bool retain{};
    edgemq::TimePoint last_sent{}; // 上次发送时间，用于重传间隔
    edgemq::TimePoint first_sent{}; // 首次发送时间，用于 ACK 超时
    std::uint32_t retry_count{}; // 已重传次数，用于最大重试出口
};

// 收到的 QoS2 PUBLISH：等 PUBREL 期间保存，保证只投递一次
struct IncomingQoS2Entry : StoredMessage {
    std::uint16_t packet_id{};
    bool retain{};
};

// 离线会话排队等待发送的 QoS1/QoS2 消息
struct QueuedMessage : StoredMessage {
    QoS qos{};
    bool retain{};
};

// 只为活跃事务分配空间。链表保持原发送顺序，索引支持按报文 ID 确认。
// 不能按 ID 排序：65535 后会回绕到 1。
template <class Entry, size_t Limit> class PendingPackets {
    std::list<Entry> ordered_;
    std::unordered_map<uint16_t, typename std::list<Entry>::iterator> index_;

  public:
    // 索引保存链表迭代器；默认拷贝不会重建索引，且移动后也不保证有效。
    // 当前项目不使用拷贝/移动，直接禁用可维持内部不变量。
    PendingPackets() = default;
    PendingPackets(const PendingPackets &) = delete;
    PendingPackets &operator=(const PendingPackets &) = delete;
    PendingPackets(PendingPackets &&) = delete;
    PendingPackets &operator=(PendingPackets &&) = delete;

    auto begin() { return ordered_.begin(); }
    auto end() { return ordered_.end(); }
    auto begin() const { return ordered_.begin(); }
    auto end() const { return ordered_.end(); }
    size_t size() const { return ordered_.size(); }
    Entry *find(uint16_t id) {
        auto it = index_.find(id);
        return it == index_.end() ? nullptr : &*it->second;
    }
    Entry *insert(uint16_t id) {
        if (!id || size() >= Limit)
            return nullptr;
        try {
            auto [it, added] = index_.try_emplace(id);
            if (!added)
                return nullptr;
            try {
                it->second = ordered_.emplace(ordered_.end());
            } catch (const std::bad_alloc &) {
                index_.erase(it);
                return nullptr;
            }
            it->second->packet_id = id;
            return &*it->second;
        } catch (const std::bad_alloc &) {
            return nullptr;
        }
    }
    bool erase(uint16_t id) {
        auto it = index_.find(id);
        if (it == index_.end())
            return false;
        ordered_.erase(it->second);
        index_.erase(it);
        return true;
    }
    void clear() {
        index_.clear();
        ordered_.clear();
    }
};

// 会话：clean_session=false 时在连接断开后继续存在。
// 订阅、inflight、离线队列都归属于会话，而不是某一次连接。
class SessionManager;
class Session {
    SessionManager &owner_;
    MqttConnection *connection_{};
    std::mutex deliveryMutex_;

  public:
    explicit Session(SessionManager &owner) : owner_(owner) {}
    MqttConnection *connection() const { return connection_; }
    [[nodiscard]] auto lockDelivery() { return std::unique_lock(deliveryMutex_); }
    void attach(MqttConnection &);
    void detach();
    void releaseForClose();
    void markOffline();
    void touch();

  private:
    friend class SessionManager;
    friend class SubscriptionManager;
    char clientId_[MaxClientIdLen]{};
    bool cleanSession_{};
    std::uint16_t keepAliveSeconds_{};

    std::uint16_t nextPacketId_{1};
    PendingPackets<InflightEntry, MaxInflight> inflight_;

    // 空队列零堆分配，元素地址稳定；离线会话大量存在时不承担 deque 的块开销。
    std::list<QueuedMessage> offlineQueue_;

    PendingPackets<IncomingQoS2Entry, MaxIncomingQoS2> incomingQos2_;

    // SubscriptionManager 持有订阅，以下为会话内索引：
    // firstSubscription_ 是该会话的订阅链表头，subscriptionCount_ 用于 O(1) 上限检查。
    Subscription *firstSubscription_{};
    std::size_t subscriptionCount_{};

    std::uint64_t activitySequence_{}; // LRU 淘汰用（单调递增序号）
    edgemq::WallTimePoint offlineSince_{}; // 离线起始时间（wall clock），默认值 = 在线
  public:
    const char *clientId() const { return clientId_; }
    bool clean() const { return cleanSession_; }
    auto keepAlive() const { return keepAliveSeconds_; }
    auto offlineSince() const { return offlineSince_; }
    auto nextPacketId() const { return nextPacketId_; }
    void restorePacketId(std::uint16_t id) { nextPacketId_ = id ? id : 1; }
    void restoreOfflineSince(WallTimePoint time) { offlineSince_ = time; }
    auto subscriptionCount() const { return subscriptionCount_; }
    const Subscription *firstSubscription() const { return firstSubscription_; }
    auto pendingDeliveries() {
        return std::ranges::subrange(inflight_.begin(), inflight_.end(), inflight_.size());
    }
    const auto &incomingPackets() const { return incomingQos2_; }
    const auto &queuedMessages() const { return offlineQueue_; }
    InflightEntry *promoteQueued();
    // ==== 出站 QoS1/2：Packet ID 与未确认消息 ====
    std::uint16_t allocatePacketId();
    InflightEntry *findInflight(std::uint16_t packet_id);
    InflightEntry *addInflight(std::uint16_t packet_id, QoS qos, bool retain,
                               std::string_view topic, std::span<const std::uint8_t> payload);
    int removeInflight(std::uint16_t packet_id);

    // ==== 入站 QoS2 ====
    IncomingQoS2Entry *findIncoming(std::uint16_t packet_id);
    IncomingQoS2Entry *addIncoming(std::uint16_t packet_id, bool retain, std::string_view topic,
                                   std::span<const std::uint8_t> payload);
    int removeIncoming(std::uint16_t packet_id);

    // ==== 离线队列 ====
    int enqueue(std::string_view topic, std::span<const std::uint8_t> payload, QoS qos,
                bool retain);
    QueuedMessage *frontQueued();
};
WallTimePoint wallNow();
// 透明哈希：find(string_view) 不再为每次查找构造临时 std::string。
struct StringHash {
    using is_transparent = void;
    std::size_t operator()(std::string_view value) const noexcept {
        return std::hash<std::string_view>{}(value);
    }
    std::size_t operator()(const std::string &value) const noexcept {
        return operator()(std::string_view(value));
    }
    std::size_t operator()(const char *value) const noexcept {
        return operator()(std::string_view(value));
    }
};

struct BrokerConfig;
class PersistenceChanges;
class SubscriptionManager;
class SessionManager {
    const BrokerConfig &config_;
    PersistenceChanges &changes_;
    SubscriptionManager &subscriptions_;
    std::unordered_map<std::string, std::unique_ptr<Session>, StringHash, std::equal_to<>> entries;
    std::atomic<std::uint64_t> sequence{};
    std::uint32_t nextClientId_{};
    friend class Session;
    void touch(Session *);
    int evictOldest();

  public:
    SessionManager(const BrokerConfig &config, PersistenceChanges &changes,
                   SubscriptionManager &subscriptions)
        : config_(config), changes_(changes), subscriptions_(subscriptions) {}
    bool uses(const SubscriptionManager &index) const { return &subscriptions_ == &index; }
    auto begin() const { return entries.begin(); }
    auto end() const { return entries.end(); }
    std::uint32_t nextClientId() { return ++nextClientId_; }
    struct ConnectResult {
        Session *session{};
        bool resumed{};
    };
    ConnectResult connect(MqttConnection &, const char *clientId, bool clean,
                          std::uint16_t keepAlive);
    Session *find(std::string_view id) const;
    Session *create(std::string_view id, bool clean, std::uint16_t keepAlive);
    void remove(Session *);
    void clear();

    int persistentCount() const;
    void expireOffline(WallTimePoint now);
};
} // edgemq 命名空间
