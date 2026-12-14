#pragma once
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/topic_trie.hpp"
#include <mutex>
#include <atomic>
#include <cassert>

struct SessionManager {
    static constexpr unsigned bucketCount = 64;
    session_t *buckets[bucketCount]{};
    uint64_t sequence{};
    session_t *find(const char *id) const;
    session_t *first() const;
    session_t *next(session_t *session) const;
};

// One server owns the routing state. Every dispatch holds the same mutex.
struct BrokerState {
    std::mutex mutex;
    std::atomic<bool> failed{false};
    bool draining{};
    SessionManager sessions;
    std::list<RetainedMessage> retained;
    TcpConnection *connections{};
    TopicTrie trie;
    subscription *head{}, *tail{};
    int count{};
};

class StateScope {
    inline static thread_local BrokerState *active_ = nullptr;
    BrokerState *previous_;
public:
    explicit StateScope(BrokerState& state) : previous_(active_) { active_ = &state; }
    StateScope(const StateScope&) = delete;
    ~StateScope() { active_ = previous_; }
    static BrokerState& current() { assert(active_); return *active_; }
};
inline BrokerState& brokerState() { return StateScope::current(); }
