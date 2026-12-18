#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/subscription.hpp"
#include <algorithm>

namespace edgemq {

int RetainedStore::store(std::string_view topic, std::span<const std::uint8_t> payload,
                         QoS qos) try {
    auto old = std::find_if(messages_.begin(), messages_.end(),
                            [topic](const auto &m) { return m.topic == topic; });
    // 先分配新消息再删除旧值，即使已达容量上限，分配失败也能保留原值。
    if (!payload.empty())
        messages_.push_back({std::string(topic), {payload.begin(), payload.end()}, qos});
    if (old != messages_.end())
        messages_.erase(old);
    if (!changes_.loading() && config_.max_retained > 0) {
        while (count() > config_.max_retained)
            messages_.pop_front();
    }
    changes_.markDirty();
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

} // edgemq 命名空间
