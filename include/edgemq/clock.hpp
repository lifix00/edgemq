#pragma once

#include <chrono>

namespace edgemq {

// Monotonic clock for timeouts, keepalive, retransmission and timers.
using SteadyClock = std::chrono::steady_clock;
// Wall clock for values persisted across restarts (offline session expiry).
using WallClock = std::chrono::system_clock;

using TimePoint = SteadyClock::time_point;
using WallTimePoint = WallClock::time_point;

inline constexpr std::chrono::milliseconds DefaultTick{200};

} // namespace edgemq
