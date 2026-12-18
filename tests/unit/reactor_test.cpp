#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/server.hpp"
#include "edgemq/broker/subscription.hpp"
#include "edgemq/ems/gateway.hpp"
#include <gtest/gtest.h>
#include <poll.h>
#include <shared_mutex>
#include <sys/socket.h>

using namespace edgemq;

TEST(BufferTest, ReusesPrefixAndRejectsOverflow) {
    Buffer b;
    ASSERT_TRUE(b.append("abcd", 4, 5));
    b.consume(3);
    ASSERT_TRUE(b.append("efgh", 4, 5));
    EXPECT_FALSE(b.append("i", 1, 5));
    EXPECT_FALSE(b.reserveTail(SIZE_MAX, 5));
    EXPECT_EQ(std::string_view(b.data(), b.size()), "defgh");
}

TEST(TimerTest, SkipsMissedPeriodsAndHonorsDisabledTimer) {
    using namespace std::chrono_literals;
    const auto base = TimePoint{100ms};
    Timer t(base);
    EXPECT_FALSE(t.due(base + 1ms, 0ms));
    EXPECT_FALSE(t.due(base + 9ms, 10ms));
    EXPECT_TRUE(t.due(base + 10ms, 10ms));
    EXPECT_TRUE(t.due(base + 89ms, 10ms));
    EXPECT_FALSE(t.due(base + 90ms, 10ms));
}

TEST(RoutingTest, IndependentSessionAndTrieInstances) {
    BrokerState a, b;
    auto *session = a.sessions.create("station", true, 0);
    ASSERT_NE(session, nullptr);
    ASSERT_EQ(a.subscriptions.add(session, "ems/+", QoS::AtMostOnce), 0);
    EXPECT_EQ(b.sessions.find("station"), nullptr);
    EXPECT_EQ(b.subscriptions.count(), 0);
    EXPECT_EQ(a.subscriptions.count(), 1);
    a.sessions.clear();
    EXPECT_EQ(a.subscriptions.count(), 0);
}

namespace {
struct TwoLoops : testing::Test {
    BrokerState state;
    TrafficScope scope{state.metrics.mainTraffic};
    BrokerWorker first{state}, second{state};
    Socket sub{-1}, pub{-1};

    void registerPeer(BrokerWorker &loop, Socket &peer) {
        int pair[2];
        ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
        peer = Socket(pair[0]);
        Socket server(pair[1]);
        server.setNonBlocking(true);
        {
            std::lock_guard lock(state.mutex);
            auto *c = state.connections.create(std::move(server));
            ASSERT_TRUE(c);

            loop.attach(*c);
        }
    }
    void attach(BrokerWorker &loop, Socket &peer, uint8_t id) {
        ASSERT_NO_FATAL_FAILURE(registerPeer(loop, peer));
        exchangePacket(peer, {0x10, 13, 0, 4, 'M', 'Q', 'T', 'T', 4, 2, 0, 60, 0, 1, id},
                       {0x20, 2, 0, 0});
    }
    void exchangePacket(Socket &peer, std::initializer_list<uint8_t> request,
                        std::initializer_list<uint8_t> response) {
        if (request.size())
            ASSERT_EQ(write(peer.fd(), request.begin(), request.size()), (ssize_t)request.size());
        for (auto byte : response) {
            pollfd p{peer.fd(), POLLIN, 0};
            ASSERT_EQ(poll(&p, 1, 1000), 1);
            uint8_t actual;
            ASSERT_EQ(read(peer.fd(), &actual, 1), 1);
            ASSERT_EQ(actual, byte);
        }
    }
    void TearDown() override {
        first.stop();
        second.stop();
        for (auto *c = state.connections.first(); c; c = state.connections.next(c))
            state.connections.retire(c);
        state.connections.reclaimRetired();
        state.sessions.clear();
    }
};

TEST_F(TwoLoops, IndependentPublishAndDeliveryProgressUnderRoutingReadLock) {

    ASSERT_NO_FATAL_FAILURE(attach(first, sub, 's'));
    ASSERT_NO_FATAL_FAILURE(attach(second, pub, 'p'));
    ASSERT_NO_FATAL_FAILURE(exchangePacket(sub, {0x82, 6, 0, 1, 0, 1, 'a', 0}, {0x90, 3, 0, 1, 0}));

    // Another reader must not exclude either the publisher or the subscriber.
    std::shared_lock reader(state.mutex);
    ASSERT_NO_FATAL_FAILURE(exchangePacket(pub, {0x32, 6, 0, 1, 'a', 0, 1, 'x'}, {0x40, 2, 0, 1}));
    ASSERT_NO_FATAL_FAILURE(exchangePacket(sub, {}, {0x30, 4, 0, 1, 'a', 'x'}));
}

TEST_F(TwoLoops, ForeignDeliveryIsBoundedAndDoesNotTouchTheOwnerBuffer) {

    ASSERT_NO_FATAL_FAILURE(attach(first, sub, 's'));
    std::lock_guard lock(state.mutex);
    auto *c = state.sessions.find("s")->connection();
    state.config.max_write_buffer = 6;
    const uint8_t value = 'x';
    ASSERT_EQ(sendPublish(
                  c, {"a", std::span<const uint8_t>{&value, 1}, QoS::AtMostOnce, false, false, 0}),
              0);
    EXPECT_EQ(c->pendingOutput(), 0u);
    EXPECT_LT(sendPublish(
                  c, {"a", std::span<const uint8_t>{&value, 1}, QoS::AtMostOnce, false, false, 0}),
              0);
}

TEST_F(TwoLoops, RetiredInboxCannotReachReplacementChannel) {

    ASSERT_NO_FATAL_FAILURE(attach(first, sub, 's'));
    {
        std::lock_guard lock(state.mutex);
        auto *c = state.sessions.find("s")->connection();
        const auto id = c->channel().id;
        const uint8_t value = 'x';
        ASSERT_EQ(sendPublish(c, {"a", std::span<const uint8_t>{&value, 1}, QoS::AtMostOnce, false,
                                  false, 0}),
                  0);
        state.connections.retire(c);
        state.connections.reclaimRetired();
        EXPECT_EQ(first.lookup(id), nullptr);
    }
    ASSERT_NO_FATAL_FAILURE(attach(first, sub, 's'));
    ASSERT_NO_FATAL_FAILURE(exchangePacket(sub, {0xc0, 0}, {0xd0, 0}));
}

TEST_F(TwoLoops, CleanTakeoverDiscardsConcurrentSubscription) {
    ASSERT_NO_FATAL_FAILURE(attach(first, sub, 's'));
    ASSERT_NO_FATAL_FAILURE(registerPeer(second, pub));
    {
        // Both packets need exclusive dispatch. Neither can commit until we unlock.
        std::shared_lock reader(state.mutex);
        ASSERT_NO_FATAL_FAILURE(exchangePacket(sub, {0x82, 6, 0, 1, 0, 1, 'a', 0}, {}));
        ASSERT_NO_FATAL_FAILURE(
            exchangePacket(pub, {0x10, 13, 0, 4, 'M', 'Q', 'T', 'T', 4, 2, 0, 60, 0, 1, 's'}, {}));
    }
    ASSERT_NO_FATAL_FAILURE(exchangePacket(pub, {}, {0x20, 2, 0, 0}));
    ASSERT_NO_FATAL_FAILURE(exchangePacket(pub, {0xc0, 0}, {0xd0, 0}));
    std::shared_lock reader(state.mutex);
    EXPECT_EQ(state.subscriptions.count(), 0);
}

TEST_F(TwoLoops, MixedQosAndControlPacketsPreserveDeliveryOrder) {

    ASSERT_NO_FATAL_FAILURE(attach(first, sub, 's'));
    ASSERT_NO_FATAL_FAILURE(attach(second, pub, 'p'));
    ASSERT_NO_FATAL_FAILURE(exchangePacket(sub, {0x82, 6, 0, 1, 0, 1, 'a', 1}, {0x90, 3, 0, 1, 1}));
    // A staged QoS 0 delivery precedes a session-locked QoS 1, then a
    // retained publish forces the dispatch to revalidate the channel ID.
    ASSERT_NO_FATAL_FAILURE(exchangePacket(pub,
                                           {0x30, 4,   0,    1, 'a', 'x', 0x32, 6, 0, 1,   'a',  0,
                                            7,    'y', 0x33, 6, 0,   1,   'a',  0, 8, 'z', 0xc0, 0},
                                           {0x40, 2, 0, 7, 0x40, 2, 0, 8, 0xd0, 0}));
    ASSERT_NO_FATAL_FAILURE(
        exchangePacket(sub, {}, {0x30, 4, 0,   1,    'a', 'x', 0x32, 6,   0, 1, 'a',
                                 0,    1, 'y', 0x32, 6,   0,   1,    'a', 0, 2, 'z'}));
}

TEST_F(TwoLoops, OrderedCrossThreadDelivery) {

    ASSERT_NO_FATAL_FAILURE(attach(first, sub, 's'));
    ASSERT_NO_FATAL_FAILURE(attach(second, pub, 'p'));
    ASSERT_NO_FATAL_FAILURE(exchangePacket(sub, {0x82, 6, 0, 1, 0, 1, 'a', 0}, {0x90, 3, 0, 1, 0}));
    for (uint8_t i = 1; i <= 20; ++i)
        ASSERT_NO_FATAL_FAILURE(
            exchangePacket(pub, {0x32, 6, 0, 1, 'a', 0, i, i}, {0x40, 2, 0, i}));
    for (uint8_t i = 1; i <= 20; ++i)
        ASSERT_NO_FATAL_FAILURE(exchangePacket(sub, {}, {0x30, 4, 0, 1, 'a', i}));
}
} // namespace

TEST(Gateway, ChecksModbusEnvelopeAndDecodesSignedRegisters) {
    uint8_t frame[]{0,   1, 0,  0, 0,  17, 1,   3,   14,  20, 0,  255,
                    131, 2, 73, 3, 12, 3,  197, 255, 192, 19, 136};
    auto s = ems::decode(frame, 1);
    EXPECT_DOUBLE_EQ(s.temperature, 58.5);
    EXPECT_DOUBLE_EQ(s.current, -12.5);
    EXPECT_DOUBLE_EQ(s.power, -6.4);
    EXPECT_DOUBLE_EQ(s.frequency, 50);
    EXPECT_THROW(ems::decode(frame, 2), std::runtime_error);
    frame[15] = 4;
    EXPECT_THROW(ems::decode(frame, 1), std::runtime_error);
}

TEST_F(TwoLoops, ModbusToBrokerWithRetainedAlarm) {

    int pair[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
    Socket source(pair[0]), device(pair[1]);
    uint8_t response[]{0,   1, 0,  0, 0,  17, 1,   3,   14,  20, 0,  255,
                       131, 2, 73, 3, 12, 3,  197, 255, 192, 19, 136};
    ASSERT_EQ(write(device.fd(), response, sizeof response), 23);
    auto sample = ems::acquire(source.fd(), 1);
    uint8_t request[12];
    ASSERT_EQ(read(device.fd(), request, 12), 12);
    EXPECT_EQ(request[7], 3);
    EXPECT_EQ(request[11], 7);
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
    pub = Socket(pair[0]);
    Socket server(pair[1]);
    server.setNonBlocking(true);
    {
        std::lock_guard lock(state.mutex);
        auto *c = state.connections.create(std::move(server));
        ASSERT_TRUE(c);

        second.attach(*c);
    }
    timeval timeout{2, 0};
    ASSERT_EQ(setsockopt(pub.fd(), SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout), 0);
    ASSERT_NO_THROW(ems::publish(pub.fd(), sample));
    std::lock_guard lock(state.mutex);
    ASSERT_EQ(state.retained.count(), 2);
    const auto &alarm = state.retained.messages().back();
    EXPECT_EQ(alarm.topic, "ems/station01/alarm");
    EXPECT_EQ(std::string(alarm.payload.begin(), alarm.payload.end()), "high_temperature");
    state.retained.clear();
}

TEST(TcpConnectionTest, PlainStreamWorksWithoutBrokerState) {
    int pair[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
    Socket peer(pair[0]);
    Socket server(pair[1]);
    server.setNonBlocking(true);
    TcpConnection stream(std::move(server));
    ASSERT_TRUE(stream.initialize());
    ASSERT_TRUE(stream.ready());
    char byte{};
    EXPECT_EQ(stream.read(&byte, 1), -1);
    EXPECT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK);
    ASSERT_EQ(write(peer.fd(), "a", 1), 1);
    ASSERT_EQ(stream.read(&byte, 1), 1);
    EXPECT_EQ(byte, 'a');
    ASSERT_EQ(stream.write("b", 1), 1);
    ASSERT_EQ(read(peer.fd(), &byte, 1), 1);
    EXPECT_EQ(byte, 'b');
}

TEST(ConnectionManagerTest, DoubleRetirementPreservesOtherConnections) {
    BrokerState state;
    TrafficScope scope(state.metrics.mainTraffic);

    auto &connections = state.connections;
    auto *first = connections.create(Socket::createTcp());
    auto *second = connections.create(Socket::createTcp());
    auto *third = connections.create(Socket::createTcp());
    ASSERT_TRUE(first && second && third);
    connections.retire(second);
    connections.retire(second);
    connections.reclaimRetired();
    EXPECT_EQ(connections.first(), third);
    EXPECT_EQ(connections.next(third), first);
    EXPECT_FALSE(connections.hasRetired());
    connections.retire(first);
    connections.retire(third);
    connections.reclaimRetired();
    EXPECT_EQ(connections.first(), nullptr);
}

TEST(RoutingTest, SeparateBrokerLimitsAndSubscriptionOwnership) {
    BrokerState first, second;
    first.config.max_subscriptions = 1;
    auto *a = first.sessions.create("client", false, 30);
    auto *b = second.sessions.create("client", false, 30);
    ASSERT_TRUE(a && b);
    EXPECT_LT(second.subscriptions.add(a, "foreign", QoS::AtMostOnce), 0);
    ASSERT_EQ(first.subscriptions.add(a, "a", QoS::AtMostOnce), 0);
    EXPECT_EQ(first.subscriptions.add(a, "a", QoS::AtLeastOnce), 0);
    EXPECT_LT(first.subscriptions.add(a, "b", QoS::AtMostOnce), 0);
    ASSERT_EQ(second.subscriptions.add(b, "a", QoS::AtMostOnce), 0);
    ASSERT_EQ(second.subscriptions.add(b, "b", QoS::AtMostOnce), 0);
    EXPECT_EQ(first.subscriptions.remove(a, "a"), 1);
    EXPECT_EQ(first.subscriptions.count(), 0);
    EXPECT_EQ(second.subscriptions.count(), 2);
    second.sessions.remove(b);
    EXPECT_EQ(second.subscriptions.count(), 0);
}

TEST(ConnectionManagerTest, ScopeExitClosesUnreclaimedSockets) {
    int pair[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
    Socket peer(pair[0]);
    peer.setNonBlocking(true);
    {
        BrokerState state;
        auto *client = state.connections.create(Socket(pair[1]));
        ASSERT_NE(client, nullptr);
        state.connections.retire(client);
    }
    char byte;
    EXPECT_EQ(read(peer.fd(), &byte, 1), 0);
}
