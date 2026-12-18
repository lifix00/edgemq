#pragma once
#include "edgemq/broker/session.hpp"
#include <list>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace edgemq {

struct RetainedMessage {
    std::string topic;
    std::vector<std::uint8_t> payload;
    QoS qos{};
};

class RetainedStore {
    const BrokerConfig &config_;
    PersistenceChanges &changes_;
    std::list<RetainedMessage> messages_;

  public:
    RetainedStore(const BrokerConfig &config, PersistenceChanges &changes)
        : config_(config), changes_(changes) {}
    int store(std::string_view topic, std::span<const std::uint8_t> payload, QoS qos);
    int deliver(Session *, std::string_view filter, QoS granted);
    const auto &messages() const { return messages_; }
    int count() const { return static_cast<int>(messages_.size()); }
    void clear() { messages_.clear(); }
};
} // edgemq 命名空间
