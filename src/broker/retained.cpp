#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/subscription.hpp"
#include <algorithm>
#include <string_view>

namespace {
// Oldest first, including on disk. Replacing a topic makes it newest.
auto& messages() { return brokerState().retained; }
}

void retained_init() { messages().clear(); }
void retained_clear_all() { messages().clear(); }
int retained_count() { return static_cast<int>(messages().size()); }
const std::list<RetainedMessage>& retained_messages() { return messages(); }

int retained_store(const char *topic, size_t topic_len, const uint8_t *payload,
                   size_t payload_len, uint8_t qos) try {
    const std::string_view key(topic, topic_len);
    auto old = std::find_if(messages().begin(), messages().end(),
                            [key](const auto& m) { return m.topic == key; });
    // Allocate before mutating the existing entry, even at the capacity limit.
    if (payload_len)
        messages().push_back({std::string(key), {payload, payload + payload_len}, qos});
    if (old != messages().end()) messages().erase(old);
    if (!persistence_is_loading() && g_config.max_retained > 0) {
        while (retained_count() > g_config.max_retained) messages().pop_front();
    }
    persistence_save();
    return 0;
} catch (const std::bad_alloc&) {
    return -1;
}

int retained_deliver(session_t *sess, const char *filter, uint8_t granted_qos) {
    int delivered = 0;
    for (const auto& m : messages()) {
        if (topic_matches(filter, m.topic.c_str()))
            delivered += subscription_deliver_to_session(
                sess, m.topic.data(), m.topic.size(), m.payload.data(), m.payload.size(),
                std::min(m.qos, granted_qos), 1);
    }
    return delivered;
}
