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

void retained_init();
int retained_store(std::string_view topic, std::span<const std::uint8_t> payload, QoS qos);
int retained_deliver(Session *sess, std::string_view filter, QoS granted_qos);
const std::list<RetainedMessage> &retained_messages();
int retained_count();
void retained_clear_all();

} // namespace edgemq
