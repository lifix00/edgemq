#include "edgemq/broker/codec.hpp"

namespace edgemq::codec {
Decoded decode(std::span<const std::uint8_t> input) noexcept {
    if (input.empty()) return {Status::incomplete};
    const auto type = static_cast<std::uint8_t>(input.front() >> 4);
    if (type == 0 || type == 15) return {Status::invalid};
    const auto flags = static_cast<std::uint8_t>(input.front() & 0x0f);
    std::uint32_t value = 0;
    for (std::size_t i = 1; i <= 4; ++i) {
        if (i >= input.size()) return {Status::incomplete};
        const auto byte = input[i];
        value |= (byte & 0x7fu) << (7 * (i - 1));
        if (!(byte & 0x80))
            return {Status::ready, {type, flags, value, i + 1, i + 1 + value}};
    }
    // A continuation bit in the fourth byte cannot be completed legally.
    return {Status::invalid};
}

std::optional<Encoded> encode(std::uint8_t first, std::size_t remaining) noexcept {
    if (remaining > maxRemainingLength || first < 0x10 || first >= 0xf0)
        return std::nullopt;
    Encoded result;
    result.bytes[result.size++] = first;
    do {
        auto byte = static_cast<std::uint8_t>(remaining & 0x7f);
        remaining >>= 7;
        if (remaining) byte |= 0x80;
        result.bytes[result.size++] = byte;
    } while (remaining);
    return result;
}
}
