#pragma once
#include <cstdint>
#include <string>
#include <span>

namespace ems {
struct Sample {
    double voltage, current, temperature, soc, soh, power, frequency;
    std::string json() const;
};
Sample decode(std::span<const uint8_t> frame, uint16_t transaction);
Sample acquire(int fd, uint16_t transaction);
void publish(int fd, const Sample& sample);
}
