#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/broker/subscription.hpp"
#include <algorithm>

namespace edgemq {

int RetainedStore::store(std::string_view topic, std::span<const std::uint8_t> payload,
                         QoS qos) try {
    auto old = std::find_if(messages_.begin(), messages_.end(),
                            [topic](const auto &m) { return m.topic == topic; });
    // Allocate before mutating the existing entry, even at the capacity limit.
    if (!payload.empty())
        messages_.push_back({std::string(topic), {payload.begin(), payload.end()}, qos});
    if (old != messages_.end())
        messages_.erase(old);
    if (!state.persistence.loading() && state.config.max_retained > 0) {
        while (count() > state.config.max_retained)
            messages_.pop_front();
    }
    state.persistence.markDirty();
    return 0;
} catch (const std::bad_alloc &) {
    return -1;
}

int RetainedStore::deliver(Session *sess, std::string_view filter, QoS granted_qos) {
    int delivered = 0;
    for (const auto &m : messages_) {
        if (topicMatches(filter, m.topic))
            delivered +=
                deliverToSession(sess, m.topic, m.payload, std::min(m.qos, granted_qos), true);
    }
    return delivered;
}

} // namespace edgemq
