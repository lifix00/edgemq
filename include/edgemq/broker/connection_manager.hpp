#pragma once
#include "edgemq/clock.hpp"
#include "edgemq/net/socket.hpp"
#include <atomic>
#include <memory>
namespace edgemq {
struct BrokerState;
class MqttConnection;
// The routing write lock protects active membership and reclamation.
// Readers may retire a connection once, but never release its storage.
class ConnectionManager {
    BrokerState &state;
    std::unique_ptr<MqttConnection> activeHead_;
    std::atomic<MqttConnection *> retiredHead_{};
    void destroy(MqttConnection *);

  public:
    explicit ConnectionManager(BrokerState &owner);
    ~ConnectionManager();
    MqttConnection *create(Socket socket);
    void retire(MqttConnection *);
    void reclaimRetired();
    bool hasRetired() const { return retiredHead_.load(std::memory_order_acquire) != nullptr; }
    void expireIdleClients(TimePoint now);
    MqttConnection *first() const { return activeHead_.get(); }
    MqttConnection *next(MqttConnection *) const;
};
} // namespace edgemq
