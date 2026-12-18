#pragma once

#include <chrono>

namespace edgemq {

// 超时、保活、重传和定时任务使用单调时钟，避免系统时间调整影响间隔计算。
using SteadyClock = std::chrono::steady_clock;
// 离线时间要写入快照，重启后仍需计算会话是否过期，因此使用系统时钟。
using WallClock = std::chrono::system_clock;

using TimePoint = SteadyClock::time_point;
using WallTimePoint = WallClock::time_point;

inline constexpr std::chrono::milliseconds DefaultTick{200};

} // edgemq 命名空间
