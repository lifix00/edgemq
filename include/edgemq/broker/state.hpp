#pragma once
#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection_manager.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/subscription.hpp"
#include "edgemq/net/poller.hpp"
#include "edgemq/net/tcp_connection.hpp"
#include <atomic>
#include <cassert>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>

namespace edgemq {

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
    BrokerConfig config;
    AccessControl acl;
    TlsContext tls;
    Poller poller;
    PersistenceService persistence{*this};
    SubscriptionManager subscriptions{*this};
    SessionManager sessions{*this};
    RetainedStore retained{*this};
    ConnectionManager connections{*this};
};

// Per-thread counters only. Routing and state ownership are explicit.
class TrafficScope {
    inline static thread_local TrafficCounters *current_{};
    TrafficCounters *previous_ = current_;

  public:
    explicit TrafficScope(TrafficCounters &counters) { current_ = &counters; }
    TrafficScope(const TrafficScope &) = delete;
    ~TrafficScope() { current_ = previous_; }
    static TrafficCounters &traffic() {
        assert(current_);
        return *current_;
    }
};
} // namespace edgemq
