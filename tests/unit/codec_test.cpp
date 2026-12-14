#include "edgemq/broker/codec.hpp"
#include <gtest/gtest.h>

namespace {
using namespace edgemq::codec;

TEST(MqttCodec, WaitsForEveryIncompletePrefix) {
    const uint8_t bytes[]{0x32, 0xff, 0xff, 0xff, 0x7f};
    for (size_t n = 0; n < sizeof(bytes); ++n)
        EXPECT_EQ(decode({bytes, n}).status, Status::incomplete);
}

TEST(MqttCodec, DecodesMultiByteRemainingLength) {
    const uint8_t packet[]{0x32, 0x80, 0x01};
    const auto [status, header] = decode(packet);
    ASSERT_EQ(status, Status::ready);
    EXPECT_EQ(header.type, 3);
    EXPECT_EQ(header.flags, 2);
    EXPECT_EQ(header.remaining_length, 128u);
    EXPECT_EQ(header.total_len, 131u);
}

TEST(MqttCodec, RejectsReservedPacketTypes) {
    for (uint8_t type : {0x00, 0xf0}) {
        const uint8_t packet[]{type, 0};
        EXPECT_EQ(decode(packet).status, Status::invalid);
        EXPECT_FALSE(encode(type, 0));
    }
}

TEST(MqttCodec, RejectsFourthContinuationImmediately) {
    const uint8_t packet[]{0x30, 0x80, 0x80, 0x80, 0x80};
    EXPECT_EQ(decode(packet).status, Status::invalid);
}

TEST(MqttCodec, RejectsOversizedLengthBeforeNarrowing) {
    EXPECT_FALSE(encode(0x30, maxRemainingLength + 1));
    EXPECT_FALSE(encode(0x30, SIZE_MAX));
}

TEST(MqttCodec, RoundTripsEveryLengthBoundary) {
    for (size_t n : {0, 127, 128, 16383, 16384, 2097151, 2097152, 268435455}) {
        SCOPED_TRACE(n);
        const auto encoded = encode(0x30, n);
        ASSERT_TRUE(encoded);
        EXPECT_EQ(encoded->size, 2u + (n >= 128) + (n >= 16384) + (n >= 2097152));
        const auto [status, header] = decode({encoded->bytes.data(), encoded->size});
        ASSERT_EQ(status, Status::ready);
        EXPECT_EQ(header.remaining_length, n);
        EXPECT_EQ(header.total_len, n + encoded->size);
    }
}
}
