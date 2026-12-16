#pragma once
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/topic_trie.hpp"
#include <mutex>
#include <shared_mutex>
#include <atomic>
#include <cassert>

struct SessionManager {
    static constexpr unsigned bucketCount = 64;
    session_t *buckets[bucketCount]{};
    std::atomic<uint64_t> sequence{};
    session_t *find(const char *id) const;
    session_t *first() const;
    session_t *next(session_t *session) const;
};

// Only the corresponding event loop writes a shard. The stats snapshot reads
// all shards under the routing write lock, including those of stopped loops.
struct alignas(64) TrafficCounters {
    unsigned long long received{}, sent{}, dropped{}, bytesIn{}, bytesOut{};
};

// Readers pin channels, sessions and the routing trie. Changes to their lifetime,
// subscriptions, retained state and snapshots take exclusive ownership.
// Lock order: routing -> one destination session -> one worker inbox.
struct BrokerState {
    std::shared_mutex mutex;
    std::atomic<bool> failed{false};
    bool draining{};
    unsigned long long accepted{}, closed{};
    TrafficCounters mainTraffic;
    std::list<TrafficCounters> workerTraffic;
    SessionManager sessions;
    std::list<RetainedMessage> retained;
    TcpConnection *connections{};
    std::atomic<TcpConnection *> deadHead{};
    TopicTrie trie;
    subscription *head{}, *tail{};
    int count{};
};

class StateScope {
    inline static thread_local BrokerState *active_ = nullptr;
    inline static thread_local TrafficCounters *traffic_ = nullptr;
    BrokerState *previous_ = active_;
    TrafficCounters *previousTraffic_ = traffic_;
public:
    explicit StateScope(BrokerState& state, TrafficCounters *traffic = nullptr) {
        active_ = &state;
        traffic_ = traffic ? traffic : &state.mainTraffic;
    }
    static TrafficCounters& traffic() { assert(traffic_); return *traffic_; }
    StateScope(const StateScope&) = delete;
    ~StateScope() { active_ = previous_; traffic_ = previousTraffic_; }
    static BrokerState& current() { assert(active_); return *active_; }
};
inline BrokerState& brokerState() { return StateScope::current(); }
