#ifndef SESSION_H
#define SESSION_H

#include <list>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <stddef.h>
#include <stdint.h>

#define MAX_INFLIGHT         1024
#define MAX_QUEUED_MESSAGES  1024
#define MAX_INCOMING_QOS2    1024
#define MAX_CLIENT_ID_LEN    128

struct TcpConnection;
using connection_t = TcpConnection;

struct subscription;

// 出站消息当前处于 QoS1/QoS2 握手的哪个阶段。
// 状态实际存放在 inflight_entry_t.state（uint8_t）里：
// 每个会话最多 1024 条 inflight，用 uint8_t 而不是 enum 可以省内存，
// 也正好对应持久化文件里的 1 字节状态。
enum {
    INFLIGHT_WAIT_PUBACK = 0,  // QoS1：等待 PUBACK
    INFLIGHT_WAIT_PUBREC,      // QoS2：已发 PUBLISH，等待 PUBREC
    INFLIGHT_WAIT_PUBCOMP,     // QoS2：已发 PUBREL，等待 PUBCOMP
};

struct StoredMessage {
    std::unique_ptr<char[]> topic;
    size_t topic_len{};
    std::unique_ptr<uint8_t[]> payload;
    size_t payload_len{};

    bool copy_message(const char *name, size_t name_size,
                      const uint8_t *data, size_t data_size);
};

// 一条已发送、等待确认的 QoS1/QoS2 消息
struct inflight_entry : StoredMessage {
    uint16_t packet_id;
    uint8_t  qos;
    uint8_t  state;
    uint8_t  retain;
    uint64_t last_sent_ms;   // 上次发送时间，用于重传间隔
    uint64_t first_sent_ms;  // 首次发送时间，用于 ACK 超时
    uint32_t retry_count;    // 已重传次数，用于最大重试出口

    // 保存消息副本，PUBACK 丢失或重连时才能重传
};
using inflight_entry_t = inflight_entry;

// 收到的 QoS2 PUBLISH：等 PUBREL 期间保存，保证只投递一次
struct incoming_qos2_entry : StoredMessage {
    uint16_t packet_id;
    uint8_t  retain;
};
using incoming_qos2_entry_t = incoming_qos2_entry;

// 离线会话排队等待发送的 QoS1/QoS2 消息
struct queued_message : StoredMessage {
    uint8_t  qos;
    uint8_t  retain;
    struct queued_message *next;
};
using queued_message_t = queued_message;

// 只为活跃事务分配空间。链表保持原发送顺序，索引支持按报文 ID 确认。
// 不能按 ID 排序：65535 后会回绕到 1。
template<class Entry, size_t Limit>
class PendingPackets {
    std::list<Entry> ordered_;
    std::unordered_map<uint16_t, typename std::list<Entry>::iterator> index_;

public:
    auto begin() { return ordered_.begin(); }
    auto end() { return ordered_.end(); }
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
            } catch (const std::bad_alloc&) {
                index_.erase(it);
                return nullptr;
            }
            it->second->packet_id = id;
            return &*it->second;
        } catch (const std::bad_alloc&) {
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

// 会话：clean_session=0 时在连接断开后继续存在。
// 订阅、inflight、离线队列都归属于会话，而不是某一次连接。
typedef struct session {
    char     client_id[MAX_CLIENT_ID_LEN];
    uint8_t  clean_session;
    uint16_t keep_alive;

    connection_t *conn; // nullptr 表示当前离线

    // Concurrent publishers may update the same outbound QoS state.
    std::mutex deliveryMutex;
    uint16_t next_packet_id;
    PendingPackets<inflight_entry_t, MAX_INFLIGHT> inflight;

    queued_message_t *queue_head;
    queued_message_t *queue_tail;
    int queue_count;

    PendingPackets<incoming_qos2_entry_t, MAX_INCOMING_QOS2> incoming_qos2;

    // 订阅归属于会话，由 subscription.cpp 维护这两个字段：
    // subscriptions 是该会话的订阅链表头，subscription_count 用于 O(1) 上限检查。
    struct subscription *subscriptions;
    size_t subscription_count;

    uint64_t last_active_seq; // LRU 淘汰用（单调递增序号）
    uint64_t offline_since_ms; // 离线起始时间（wall clock），0 = 在线

    struct session *hash_next; // 会话表桶内链
} session_t;

// ==== 会话表 ====
void session_store_init(void);
session_t *session_find(const char *client_id);
session_t *session_create(const char *client_id, uint8_t clean_session,
                          uint16_t keep_alive);
void session_destroy(session_t *s);

void session_attach(session_t *s, connection_t *c);
void session_detach(session_t *s);
void session_mark_offline(session_t *s);

session_t *session_first(void);
session_t *session_next(session_t *s);
void session_clear_all(void);
// 更新活跃顺序，并为持久会话请求快照。
void session_touch(session_t *s);
int session_persistent_count(void);

// 会话过期：wall clock 毫秒，供持久化和离线扫描使用
uint64_t session_wall_now_ms(void);
void session_expire_offline(uint64_t now_ms);

// ==== 出站 QoS1：packet id 与 inflight ====
uint16_t session_alloc_packet_id(session_t *s);
inflight_entry_t *session_inflight_find(session_t *s, uint16_t packet_id);
inflight_entry_t *session_inflight_add(session_t *s, uint16_t packet_id,
                                       uint8_t qos, uint8_t retain,
                                       const char *topic, size_t topic_len,
                                       const uint8_t *payload,
                                       size_t payload_len);
int session_inflight_remove(session_t *s, uint16_t packet_id);
void session_inflight_clear(session_t *s);

// ==== 入站 QoS2 ====
incoming_qos2_entry_t *session_incoming_qos2_find(session_t *s,
                                                  uint16_t packet_id);
incoming_qos2_entry_t *session_incoming_qos2_add(
    session_t *s, uint16_t packet_id, uint8_t retain, const char *topic,
    size_t topic_len, const uint8_t *payload, size_t payload_len);
int session_incoming_qos2_remove(session_t *s, uint16_t packet_id);
void session_incoming_qos2_clear(session_t *s);

// ==== 离线队列 ====
int session_queue_push(session_t *s, const char *topic, size_t topic_len,
                       const uint8_t *payload, size_t payload_len, uint8_t qos,
                       uint8_t retain);
queued_message_t *session_queue_peek(session_t *s);
void session_queue_pop(session_t *s);
void session_queue_clear(session_t *s);

#endif
