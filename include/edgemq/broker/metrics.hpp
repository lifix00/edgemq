#pragma once

#include "edgemq/broker/state.hpp"
#include <stddef.h>

namespace edgemq {

void metrics_connection_opened(void);
void metrics_connection_closed(void);
inline void metrics_message_received(void) {
    ++StateScope::traffic().received;
}
inline void metrics_message_sent(void) {
    ++StateScope::traffic().sent;
}
inline void metrics_message_dropped(void) {
    ++StateScope::traffic().dropped;
}
inline void metrics_bytes_in(size_t n) {
    StateScope::traffic().bytesIn += n;
}
inline void metrics_bytes_out(size_t n) {
    StateScope::traffic().bytesOut += n;
}

// 打印一行运行统计并 flush stdout
void metrics_dump(void);

} // namespace edgemq
