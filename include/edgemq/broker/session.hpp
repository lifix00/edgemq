#pragma once

#include "edgemq/clock.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace edgemq {

struct TcpConnection;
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
struct Session {
    char client_id[MaxClientIdLen]{};
    bool clean_session{};
    std::uint16_t keep_alive{};

    TcpConnection *conn{}; // nullptr 表示当前离线

    // Concurrent publishers may update the same outbound QoS state.
    std::mutex deliveryMutex;
    std::uint16_t next_packet_id{1};
    PendingPackets<InflightEntry, MaxInflight> inflight;

    // 空队列零堆分配，元素地址稳定；离线会话大量存在时不承担 deque 的块开销。
    std::list<QueuedMessage> offline_queue;

    PendingPackets<IncomingQoS2Entry, MaxIncomingQoS2> incoming_qos2;

    // 订阅归属于会话，由 subscription.cpp 维护这两个字段：
    // subscriptions 是该会话的订阅链表头，subscription_count 用于 O(1) 上限检查。
    Subscription *subscriptions{};
    std::size_t subscription_count{};

    std::uint64_t last_active_seq{}; // LRU 淘汰用（单调递增序号）
    edgemq::WallTimePoint offline_since{}; // 离线起始时间（wall clock），默认值 = 在线
};

// ==== 会话表 ====
void session_store_init();
Session *session_find(std::string_view client_id);
Session *session_create(std::string_view client_id, bool clean_session, std::uint16_t keep_alive);
void session_destroy(Session *s);

void session_attach(Session *s, TcpConnection *c);
void session_detach(Session *s);
void session_mark_offline(Session *s);

void session_clear_all();
// 更新活跃顺序，并为持久会话请求快照。
void session_touch(Session *s);
int session_persistent_count();

// 会话过期：wall clock，供持久化和离线扫描使用
edgemq::WallTimePoint session_wall_now();
void session_expire_offline(edgemq::WallTimePoint now);

// ==== 出站 QoS1：packet id 与 inflight ====
std::uint16_t session_alloc_packet_id(Session *s);
InflightEntry *session_inflight_find(Session *s, std::uint16_t packet_id);
InflightEntry *session_inflight_add(Session *s, std::uint16_t packet_id, QoS qos, bool retain,
                                    std::string_view topic, std::span<const std::uint8_t> payload);
int session_inflight_remove(Session *s, std::uint16_t packet_id);
void session_inflight_clear(Session *s);

// ==== 入站 QoS2 ====
IncomingQoS2Entry *session_incoming_qos2_find(Session *s, std::uint16_t packet_id);
IncomingQoS2Entry *session_incoming_qos2_add(Session *s, std::uint16_t packet_id, bool retain,
                                             std::string_view topic,
                                             std::span<const std::uint8_t> payload);
int session_incoming_qos2_remove(Session *s, std::uint16_t packet_id);
void session_incoming_qos2_clear(Session *s);

// ==== 离线队列 ====
int session_queue_push(Session *s, std::string_view topic, std::span<const std::uint8_t> payload,
                       QoS qos, bool retain);
QueuedMessage *session_queue_peek(Session *s);
void session_queue_pop(Session *s);
void session_queue_clear(Session *s);

} // namespace edgemq
