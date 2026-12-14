#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

namespace edgemq::codec {
inline constexpr std::size_t maxRemainingLength = 268435455;

struct FixedHeader {
    std::uint8_t type;
    std::uint8_t flags;
    std::uint32_t remaining_length;
    std::size_t header_len;
    std::size_t total_len;
};

enum class Status { incomplete, invalid, ready };

struct Decoded {
    Status status;
    FixedHeader header{};
};

struct Encoded {
    std::array<std::uint8_t, 5> bytes{};
    std::size_t size{};
};

// Ready means only the header is complete. The caller must still check total_len.
[[nodiscard]] Decoded decode(std::span<const std::uint8_t> input) noexcept;
[[nodiscard]] std::optional<Encoded> encode(std::uint8_t first,
                                            std::size_t remaining) noexcept;
}
