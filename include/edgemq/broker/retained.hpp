#pragma once
#include "edgemq/broker/session.hpp"
#include <list>
#include <string>
#include <vector>

struct RetainedMessage {
    std::string topic;
    std::vector<uint8_t> payload;
    uint8_t qos;
};

void retained_init();
int retained_store(const char *topic, size_t topic_len, const uint8_t *payload,
                   size_t payload_len, uint8_t qos);
int retained_deliver(session_t *sess, const char *filter, uint8_t granted_qos);
const std::list<RetainedMessage>& retained_messages();
int retained_count();
void retained_clear_all();
