#pragma once
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/topic_trie.hpp"
#include <atomic>
#include <cassert>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>

namespace edgemq {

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

struct SessionManager {
    std::unordered_map<std::string, std::unique_ptr<Session>, StringHash, std::equal_to<>> entries;
    std::atomic<std::uint64_t> sequence{};

    Session *find(std::string_view id) const;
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
    Subscription *head{}, *tail{};
    int count{};
};

class StateScope {
    inline static thread_local BrokerState *active_ = nullptr;
    inline static thread_local TrafficCounters *traffic_ = nullptr;
    BrokerState *previous_ = active_;
    TrafficCounters *previousTraffic_ = traffic_;

  public:
    explicit StateScope(BrokerState &state, TrafficCounters *traffic = nullptr) {
        active_ = &state;
        traffic_ = traffic ? traffic : &state.mainTraffic;
    }
    static TrafficCounters &traffic() {
        assert(traffic_);
        return *traffic_;
    }
    StateScope(const StateScope &) = delete;
    ~StateScope() {
        active_ = previous_;
        traffic_ = previousTraffic_;
    }
    static BrokerState &current() {
        assert(active_);
        return *active_;
    }
};
inline BrokerState &brokerState() {
    return StateScope::current();
}

} // namespace edgemq
