#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/broker/subscription.hpp"
#include <algorithm>

namespace edgemq {

namespace {
// Oldest first, including on disk. Replacing a topic makes it newest.
auto &messages() {
    return brokerState().retained;
}
} // namespace

void retained_init() {
    messages().clear();
}
void retained_clear_all() {
    messages().clear();
}
int retained_count() {
    return static_cast<int>(messages().size());
}
const std::list<RetainedMessage> &retained_messages() {
    return messages();
}

int retained_store(std::string_view topic, std::span<const std::uint8_t> payload, QoS qos) try {
    auto old = std::find_if(messages().begin(), messages().end(),
                            [topic](const auto &m) { return m.topic == topic; });
    // Allocate before mutating the existing entry, even at the capacity limit.
    if (!payload.empty())
        messages().push_back({std::string(topic), {payload.begin(), payload.end()}, qos});
    if (old != messages().end())
        messages().erase(old);
    if (!persistence_is_loading() && g_config.max_retained > 0) {
        while (retained_count() > g_config.max_retained)
            messages().pop_front();
    }
    persistence_save();
    return 0;
} catch (const std::bad_alloc &) {
    return -1;
}

int retained_deliver(Session *sess, std::string_view filter, QoS granted_qos) {
    int delivered = 0;
    for (const auto &m : messages()) {
        if (topic_matches(filter, m.topic))
            delivered += subscription_deliver_to_session(sess, m.topic, m.payload,
                                                         std::min(m.qos, granted_qos), true);
    }
    return delivered;
}

} // namespace edgemq
