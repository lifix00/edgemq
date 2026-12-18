#pragma once

#include "edgemq/broker/state.hpp"
#include <stddef.h>

namespace edgemq {

inline void countReceived(void) {
    ++TrafficScope::traffic().received;
}
inline void countSent(void) {
    ++TrafficScope::traffic().sent;
}
inline void countDropped(void) {
    ++TrafficScope::traffic().dropped;
}
inline void countBytesIn(size_t n) {
    TrafficScope::traffic().bytesIn += n;
}
inline void countBytesOut(size_t n) {
    TrafficScope::traffic().bytesOut += n;
}

// 打印一行运行统计并 flush stdout
void dumpMetrics(const BrokerState &state);

} // namespace edgemq
