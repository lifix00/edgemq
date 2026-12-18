#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/server.hpp"
#include "edgemq/broker/subscription.hpp"
#include "edgemq/net/poller.hpp"
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <type_traits>
#include <unistd.h>
#include <vector>

using namespace edgemq;
namespace {
TEST(SessionOwnership, RejectsForeignSubscriptionsAndClearsLocalIndex) {
    BrokerConfig config{};
    PersistenceChanges changes;
    SubscriptionManager local(config, changes);
    SubscriptionManager foreign(config, changes);
    SessionManager sessions(config, changes, local);
    auto *session = sessions.create("client", false, 30);
    ASSERT_NE(session, nullptr);
    ASSERT_EQ(local.add(session, "a", QoS::AtMostOnce), 0);
    EXPECT_LT(foreign.add(session, "a", QoS::AtMostOnce), 0);
    EXPECT_EQ(foreign.remove(session, "a"), 0);
    foreign.removeAll(session);
    EXPECT_EQ(local.count(), 1);
    EXPECT_EQ(foreign.count(), 0);
    sessions.remove(session);
    EXPECT_EQ(local.count(), 0);
}

class BrokerTest : public ::testing::Test {
  protected:
    BrokerState state;
    TrafficScope scope{state.metrics.mainTraffic};
    void SetUp() override {}

    void TearDown() override {
        if (hasFile) {
            state.persistence.shutdown();
            state.persistence.open(nullptr);
            unlink(path);
        }
        state.sessions.clear();
        state.retained.clear();
    }

    char path[64] = "broker-state-XXXXXX";
    bool hasFile = false;
};

struct Client {
    BrokerState &state;
    explicit Client(BrokerState &owner) : state(owner) {}
    Socket peer{-1};
    MqttConnection *conn{};
    void openSocket(int type) {
        int pair[2];
        ASSERT_TRUE(socketpair(AF_UNIX, type, 0, pair) == 0);
        peer = Socket(pair[0]);
        Socket server(pair[1]);
        server.setNonBlocking(true);
        conn = state.connections.create(std::move(server));
        ASSERT_TRUE(conn);

        conn->updateInterest();
    }
    void connect(uint8_t id) {
        ASSERT_NO_FATAL_FAILURE(openSocket(SOCK_STREAM));
        ASSERT_NO_FATAL_FAILURE(send({0x10, 13, 0, 4, 'M'}));
        ASSERT_TRUE(conn->input().size() == 5);
        ASSERT_NO_FATAL_FAILURE(send({'Q', 'T', 'T', 4, 2, 0, 60, 0, 1, id}));
        ASSERT_NO_FATAL_FAILURE(expect({0x20, 2, 0, 0}));
    }
    void send(std::initializer_list<uint8_t> data) {
        ASSERT_TRUE(write(peer.fd(), data.begin(), data.size()) ==
                    static_cast<ssize_t>(data.size()));
        Poller::Event events[4];
        int n = state.poller.wait(events, 4, 500);
        bool readable = false;
        for (int i = 0; i < n; ++i)
            if (events[i].data.ptr == conn && (events[i].events & Poller::Read))
                readable = true;
        ASSERT_TRUE(readable);
        for (int i = 0; i < n; ++i)
            BrokerServer::dispatchClient(events[i]);
        ASSERT_TRUE(!conn->retired());
    }
    void expect(std::initializer_list<uint8_t> bytes) {
        ASSERT_TRUE(conn->flush() >= 0);
        for (auto expected : bytes) {
            pollfd pfd{peer.fd(), POLLIN, 0};
            ASSERT_EQ(::poll(&pfd, 1, 500), 1);
            uint8_t actual;
            ASSERT_EQ(read(peer.fd(), &actual, 1), 1);
            ASSERT_EQ(actual, expected);
        }
    }
    ~Client() {
        state.connections.retire(conn);
        state.connections.reclaimRetired();
    }
};

TEST_F(BrokerTest, FlushesOneOrderedBatchPerSubscriberEvenWithIncompleteTail) {
    Client pub(state), subs[2]{Client(state), Client(state)};
    ASSERT_NO_FATAL_FAILURE(pub.connect('p'));
    // Datagram sockets preserve write boundaries at the receiving end.
    for (int i = 0; i < 2; ++i) {
        ASSERT_NO_FATAL_FAILURE(subs[i].openSocket(SOCK_DGRAM));
        auto *session = state.sessions.create(i ? "a" : "b", 1, 0);
        ASSERT_NE(session, nullptr);
        session->attach(*subs[i].conn);
        ASSERT_GE(state.subscriptions.add(session, "t", QoS::AtMostOnce), 0);
    }
    ASSERT_NO_FATAL_FAILURE(pub.send({0x30, 4, 0, 1, 't', 'x', 0x30, 4, 0, 1, 't', 'y', 0x30}));
    const std::array<uint8_t, 12> expected{0x30, 4, 0, 1, 't', 'x', 0x30, 4, 0, 1, 't', 'y'};
    for (auto &sub : subs) {
        std::array<uint8_t, 13> got{};
        ASSERT_EQ(recv(sub.peer.fd(), got.data(), got.size(), MSG_DONTWAIT), 12);
        EXPECT_TRUE(std::equal(expected.begin(), expected.end(), got.begin()));
    }
    ASSERT_NO_FATAL_FAILURE(pub.send({3, 0, 1, 't'}));
    for (auto &sub : subs) {
        std::array<uint8_t, 5> got{};
        ASSERT_EQ(recv(sub.peer.fd(), got.data(), got.size(), MSG_DONTWAIT), 5);
        EXPECT_EQ(got, (std::array<uint8_t, 5>{0x30, 3, 0, 1, 't'}));
    }
}

TEST_F(BrokerTest, BatchesOrderedAcknowledgementsAndFlushesBeforeIncompleteTail) {
    Client pub(state);
    ASSERT_NO_FATAL_FAILURE(pub.openSocket(SOCK_DGRAM));
    auto *session = state.sessions.create("publisher", 1, 0);
    ASSERT_NE(session, nullptr);
    session->attach(*pub.conn);
    ASSERT_NO_FATAL_FAILURE(pub.send({0x32, 5,    0, 1, 't', 0,   7, 0x32, 5,    0, 1, 't', 1,
                                      2,    0x34, 5, 0, 1,   't', 0, 9,    0x62, 2, 0, 9,   0x32}));
    const std::array<uint8_t, 16> expected{0x40, 2, 0, 7, 0x40, 2, 1, 2,
                                           0x50, 2, 0, 9, 0x70, 2, 0, 9};
    std::array<uint8_t, 16> got{};
    ASSERT_EQ(recv(pub.peer.fd(), got.data(), got.size(), MSG_DONTWAIT), 16);
    EXPECT_EQ(got, expected);
    ASSERT_NO_FATAL_FAILURE(pub.send({5, 0, 1, 't', 0, 11}));
    ASSERT_EQ(recv(pub.peer.fd(), got.data(), got.size(), MSG_DONTWAIT), 4);
    EXPECT_EQ(got[3], 11);
}

TEST_F(BrokerTest, MakesRoomForPubackWhenPublishingToSelf) {
    Client client(state);
    ASSERT_NO_FATAL_FAILURE(client.connect('s'));
    ASSERT_NO_FATAL_FAILURE(client.send({0x82, 6, 0, 1, 0, 1, 't', 0}));
    ASSERT_NO_FATAL_FAILURE(client.expect({0x90, 3, 0, 1, 0}));
    // A six-byte delivery and four-byte PUBACK fit individually, not together.
    state.config.max_write_buffer = 8;
    ASSERT_NO_FATAL_FAILURE(client.send({0x32, 6, 0, 1, 't', 0, 5, 'x'}));
    ASSERT_NO_FATAL_FAILURE(client.expect({0x30, 4, 0, 1, 't', 'x', 0x40, 2, 0, 5}));
}

TEST_F(BrokerTest, RetriesOutstandingMessagesInSendOrderAfterAnAckAndIdWrap) {
    Client sub(state);
    ASSERT_NO_FATAL_FAILURE(sub.connect('s'));
    auto *session = sub.conn->protocol().session();
    session->restorePacketId(65534);
    for (uint16_t id : {65534, 65535, 1}) {
        ASSERT_EQ(session->allocatePacketId(), id);
        ASSERT_TRUE(session->addInflight(id, QoS::AtLeastOnce, false, "t", {}));
        if (id == 65535)
            ASSERT_TRUE(session->removeInflight(65534));
    }
    retryMessages(state,
                  SteadyClock::now() + state.config.qos_retry + std::chrono::milliseconds(1));
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x3a, 5, 0, 1, 't', 255, 255, 0x3a, 5, 0, 1, 't', 0, 1}));
}

TEST_F(BrokerTest, PendingPacketLimitsAreIndependentAndSlotsCanBeReused) {
    auto *s = state.sessions.create("pending", 1, 0);
    ASSERT_NE(s, nullptr);
    for (int id = 1; id <= static_cast<int>(MaxInflight); ++id)
        ASSERT_TRUE(s->addInflight(id, QoS::AtLeastOnce, false, "a", {}));
    for (int id = 1; id <= static_cast<int>(MaxIncomingQoS2); ++id)
        ASSERT_TRUE(s->addIncoming(id, false, "b", {}));
    EXPECT_EQ(s->allocatePacketId(), 0);
    EXPECT_FALSE(s->addIncoming(5000, false, "b", {}));
    ASSERT_TRUE(s->removeInflight(4));
    ASSERT_TRUE(s->removeIncoming(3));
    EXPECT_EQ(s->allocatePacketId(), 4);
    EXPECT_TRUE(s->addIncoming(5000, false, "b", {}));
    EXPECT_TRUE(s->findInflight(3));
    EXPECT_TRUE(s->findIncoming(4));
}

TEST_F(BrokerTest, DrainsPubackBeforeClosingAfterBackpressure) {
    Client pub(state);
    ASSERT_NO_FATAL_FAILURE(pub.connect('p'));
    std::array<uint8_t, 4096> pad{};
    size_t pending = 0;
    for (;;) {
        auto n = write(pub.conn->fd(), pad.data(), pad.size());
        if (n < 0) {
            ASSERT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK);
            break;
        }
        ASSERT_GT(n, 0);
        pending += n;
    }

    ASSERT_NO_FATAL_FAILURE(pub.send({0x32, 5, 0, 1, 't', 0, 9, 0xe0, 0}));
    while (pending) {
        auto n = recv(pub.peer.fd(), pad.data(), std::min(pending, pad.size()), MSG_DONTWAIT);
        ASSERT_GT(n, 0);
        pending -= n;
    }
    Poller::Event event;
    ASSERT_EQ(state.poller.wait(&event, 1, 500), 1);
    BrokerServer::dispatchClient(event);
    ASSERT_TRUE(pub.conn->retired());
    ASSERT_EQ(recv(pub.peer.fd(), pad.data(), pad.size(), MSG_DONTWAIT), 4);
    EXPECT_EQ(pad[0], 0x40);
    EXPECT_EQ(pad[3], 9);
}

TEST_F(BrokerTest, OnlyPersistentSessionChangesRequestSnapshots) {
    int fd = mkstemp(path);
    ASSERT_GE(fd, 0);
    close(fd);
    unlink(path);
    hasFile = true;
    state.persistence.open(path);
    auto *clean = state.sessions.create("clean", 1, 0);
    ASSERT_TRUE(clean);
    ASSERT_EQ(state.subscriptions.add(clean, "s", QoS::AtLeastOnce), 0);
    ASSERT_TRUE(clean->addInflight(2, QoS::AtLeastOnce, false, "s", {}));
    state.sessions.remove(clean);
    EXPECT_FALSE(state.persistence.dirty());

    auto *durable = state.sessions.create("durable", 0, 0);
    ASSERT_TRUE(durable);
    EXPECT_TRUE(state.persistence.dirty());
    state.persistence.tick(SteadyClock::now() + std::chrono::seconds(1));
    ASSERT_FALSE(state.persistence.dirty());
    durable->markOffline();
    EXPECT_TRUE(state.persistence.dirty());
}

TEST_F(BrokerTest, RejectedPublishLeavesNoPartialPacketOnWire) {
    Client sub(state);
    ASSERT_NO_FATAL_FAILURE(sub.connect('s'));
    state.config.max_write_buffer = 4096;
    const std::vector<uint8_t> large(4097, 'x');
    EXPECT_LT(sendPublish(sub.conn, {"a", large, QoS::AtMostOnce, false, false, 0}), 0);
    ASSERT_EQ(sendPublish(sub.conn, {"b", {}, QoS::AtMostOnce, false, false, 0}), 0);
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x30, 3, 0, 1, 'b'}));
}

TEST_F(BrokerTest, RoutesWildcardQoS1AndQoS2AfterFragmentedConnect) {
    Client sub(state), pub(state);
    ASSERT_NO_FATAL_FAILURE(sub.connect('s'));
    ASSERT_NO_FATAL_FAILURE(pub.connect('p'));
    ASSERT_NO_FATAL_FAILURE(sub.send({0x82, 8, 0, 1, 0, 3, 'a', '/', '+', 0}));
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x90, 3, 0, 1, 0}));
    ASSERT_NO_FATAL_FAILURE(pub.send({0x32, 8, 0, 3, 'a', '/', 'b', 0, 5, 'x', 0xc0, 0}));
    ASSERT_NO_FATAL_FAILURE(pub.expect({0x40, 2, 0, 5, 0xd0, 0}));
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x30, 6, 0, 3, 'a', '/', 'b', 'x'}));
    ASSERT_NO_FATAL_FAILURE(pub.send({0x34, 8, 0, 3, 'a', '/', 'b', 0, 6, 'y'}));
    ASSERT_NO_FATAL_FAILURE(pub.expect({0x50, 2, 0, 6}));
    ASSERT_NO_FATAL_FAILURE(pub.send({0x62, 2, 0, 6}));
    ASSERT_NO_FATAL_FAILURE(pub.expect({0x70, 2, 0, 6}));
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x30, 6, 0, 3, 'a', '/', 'b', 'y'}));
}

TEST_F(BrokerTest, RestoresRetainedQueueAndQoS2State) {
    int fd = mkstemp(path);
    ASSERT_TRUE(fd >= 0);
    hasFile = true;
    close(fd);
    unlink(path);
    state.persistence.open(path);
    state.config.max_retained = 1;
    uint8_t data[] = {0, 42};
    ASSERT_TRUE(state.retained.store("a", std::span<const uint8_t>{data, 1}, QoS::AtMostOnce) == 0);
    state.persistence.tick(TimePoint{std::chrono::milliseconds{100}});
    ASSERT_TRUE(state.retained.store("a", std::span<const uint8_t>{data, 2}, QoS::AtLeastOnce) ==
                0);
    ASSERT_TRUE(state.retained.count() == 1);
    auto *session = state.sessions.create("sensor", 0, 60);
    ASSERT_TRUE(session);
    ASSERT_TRUE(session->enqueue("a", std::span<const uint8_t>{data, 2}, QoS::AtLeastOnce, false) ==
                0);
    ASSERT_TRUE(
        session->addInflight(11, QoS::ExactlyOnce, false, "a", std::span<const uint8_t>{data, 2}));
    ASSERT_TRUE(session->addIncoming(12, false, "a", std::span<const uint8_t>{data, 2}));
    state.persistence.tick(TimePoint{std::chrono::milliseconds{200}});
    state.persistence.shutdown();
    state.retained.clear();
    state.sessions.clear();
    state.persistence.open(path);
    session = state.sessions.find("sensor");
    ASSERT_TRUE(session && session->queuedMessages().size() == 1);
    ASSERT_TRUE(session->frontQueued()->payload[1] == 42);
    ASSERT_TRUE(session->findInflight(11));
    ASSERT_TRUE(session->findIncoming(12));
    ASSERT_TRUE(state.retained.count() == 1);
    const auto &m = state.retained.messages().front();
    ASSERT_TRUE(m.topic == "a" && m.payload.size() == 2 && m.payload[1] == 42 &&
                m.qos == QoS::AtLeastOnce);
}

TEST_F(BrokerTest, ReplacingRetainedAtCapacityKeepsOtherTopics) {
    state.config.max_retained = 2;
    const uint8_t value = 42;
    ASSERT_EQ(state.retained.store("a", std::span<const uint8_t>{&value, 1}, QoS::AtMostOnce), 0);
    ASSERT_EQ(state.retained.store("b", std::span<const uint8_t>{&value, 1}, QoS::AtMostOnce), 0);
    ASSERT_EQ(state.retained.store("b", std::span<const uint8_t>{&value, 1}, QoS::AtLeastOnce), 0);
    ASSERT_EQ(state.retained.count(), 2);
    EXPECT_EQ(state.retained.messages().front().topic, "a");
    EXPECT_EQ(state.retained.messages().back().qos, QoS::AtLeastOnce);
}
} // namespace

TEST(PendingPacketsTest, RejectsCopyMoveAndHandlesBoundaries) {
    using Packets = PendingPackets<InflightEntry, 3>;
    static_assert(!std::is_copy_constructible_v<Packets>);
    static_assert(!std::is_copy_assignable_v<Packets>);
    static_assert(!std::is_move_constructible_v<Packets>);
    static_assert(!std::is_move_assignable_v<Packets>);

    Packets packets;
    EXPECT_EQ(packets.size(), 0u);
    EXPECT_EQ(packets.find(1), nullptr);
    EXPECT_EQ(packets.insert(0), nullptr);

    auto *first = packets.insert(1);
    auto *second = packets.insert(2);
    auto *third = packets.insert(3);
    ASSERT_TRUE(first && second && third);
    first->topic = "one";
    second->topic = "two";
    third->topic = "three";
    EXPECT_EQ(packets.insert(1), nullptr); // duplicate id
    EXPECT_EQ(packets.insert(4), nullptr); // limit
    EXPECT_EQ(packets.find(1)->topic, "one");
    EXPECT_EQ(packets.find(3)->topic, "three");

    ASSERT_TRUE(packets.erase(2));
    EXPECT_EQ(packets.find(2), nullptr);
    EXPECT_EQ(packets.size(), 2u);
    auto it = packets.begin();
    ASSERT_NE(it, packets.end());
    EXPECT_EQ(it->packet_id, 1);
    ++it;
    ASSERT_NE(it, packets.end());
    EXPECT_EQ(it->packet_id, 3);

    auto *replacement = packets.insert(2);
    ASSERT_TRUE(replacement);
    replacement->topic = "two-again";
    EXPECT_EQ(packets.find(2)->topic, "two-again");
    EXPECT_EQ(packets.size(), 3u);

    packets.clear();
    EXPECT_EQ(packets.size(), 0u);
    EXPECT_EQ(packets.find(1), nullptr);
    EXPECT_EQ(packets.find(2), nullptr);
}

namespace {
std::vector<uint8_t> makeConnect(std::string_view client_id, std::string_view trailing = {}) {
    std::vector<uint8_t> body;
    const auto appendString = [&body](std::string_view value) {
        body.push_back(static_cast<uint8_t>(value.size() >> 8));
        body.push_back(static_cast<uint8_t>(value.size() & 0xff));
        body.insert(body.end(), value.begin(), value.end());
    };
    appendString("MQTT");
    body.push_back(4);
    body.push_back(0x02); // clean session
    body.push_back(0);
    body.push_back(60);
    appendString(client_id);
    body.insert(body.end(), trailing.begin(), trailing.end());
    return body;
}

std::vector<uint8_t> makePublish(std::string_view topic, std::span<const uint8_t> payload = {},
                                 uint8_t flags = 0) {
    std::vector<uint8_t> body;
    body.push_back(static_cast<uint8_t>(topic.size() >> 8));
    body.push_back(static_cast<uint8_t>(topic.size() & 0xff));
    body.insert(body.end(), topic.begin(), topic.end());
    body.insert(body.end(), payload.begin(), payload.end());
    (void)flags;
    return body;
}
} // namespace

TEST(MqttUtf8Test, ValidatesWellFormedStringsAndRejectsNul) {
    EXPECT_TRUE(validMqttUtf8(""));
    EXPECT_TRUE(validMqttUtf8("audit-client"));
    EXPECT_TRUE(validMqttUtf8("sensors/\xE6\xB8\xA9\xE5\xBA\xA6"));
    EXPECT_TRUE(validMqttUtf8("\xF0\x9F\x98\x80")); // U+1F600
    EXPECT_FALSE(validMqttUtf8(std::string_view("a\0b", 3)));
    EXPECT_FALSE(validMqttUtf8(std::string_view("\0", 1)));
    EXPECT_FALSE(validMqttUtf8("\xFF"));
    EXPECT_FALSE(validMqttUtf8("\xC0\x80")); // overlong NUL
    EXPECT_FALSE(validMqttUtf8("\xC2")); // truncated
    EXPECT_FALSE(validMqttUtf8("\xE0\x80\x80")); // overlong
    EXPECT_FALSE(validMqttUtf8("\xED\xA0\x80")); // UTF-16 surrogate
    EXPECT_FALSE(validMqttUtf8("\xF4\x90\x80\x80")); // > U+10FFFF
}

TEST(MqttProtocolTest, DecodeConnectRejectsInvalidStringsAndTrailingData) {
    EXPECT_TRUE(decodeConnect(makeConnect("valid")));
    EXPECT_FALSE(decodeConnect(makeConnect(std::string_view("bad\0id", 6))));
    EXPECT_FALSE(decodeConnect(makeConnect("\xED\xA0\x80")));
    EXPECT_TRUE(decodeConnect(makeConnect("valid", std::string_view("", 0))));
    EXPECT_FALSE(decodeConnect(makeConnect("valid", std::string_view("\0", 1))));
}

TEST(MqttProtocolTest, DecodePublishValidatesTopicButAllowsBinaryPayload) {
    const std::string_view topic = "a/b";
    const uint8_t payload[]{0x00, 0xff, 0xc0};
    const auto packet = makePublish(topic, payload);
    const auto valid = decodePublish(packet, 0);
    ASSERT_TRUE(valid);
    EXPECT_EQ(valid->topic, topic);
    EXPECT_EQ(valid->payload.size(), sizeof(payload));

    EXPECT_FALSE(decodePublish(makePublish(std::string_view("a\0b", 3)), 0));
    EXPECT_FALSE(decodePublish(makePublish("\xC0\x80"), 0));
    EXPECT_FALSE(decodePublish(makePublish("a/#"), 0));
    EXPECT_FALSE(decodePublish(makePublish("a/+"), 0));
    EXPECT_FALSE(decodePublish(makePublish(""), 0));
}

namespace {
bool aclAllows(const char *rule, std::string_view value, bool subscribe) {
    char path[] = "/tmp/edgemq-acl-XXXXXX";
    const int fd = mkstemp(path);
    if (fd < 0)
        return false;
    const std::string content = std::string("user alice\ntopic readwrite ") + rule + "\n";
    const ssize_t written = write(fd, content.data(), content.size());
    close(fd);
    AccessControl acl;
    bool allowed = false;
    if (written == static_cast<ssize_t>(content.size()) && acl.load(path)) {
        allowed =
            subscribe ? acl.canSubscribe("alice", value) == 1 : acl.canPublish("alice", value) == 1;
    }

    unlink(path);
    return allowed;
}
} // namespace

TEST(AclTest, FilterCoversDistinguishesTrailingEmptyLevels) {
    EXPECT_TRUE(aclAllows("a/", "a/", true));
    EXPECT_FALSE(aclAllows("a/", "a", true));
    EXPECT_FALSE(aclAllows("a/", "a//", true));
    EXPECT_FALSE(aclAllows("a", "a/", true));
    EXPECT_TRUE(aclAllows("a", "a", true));
    EXPECT_TRUE(aclAllows("a/+", "a/", true));
    EXPECT_FALSE(aclAllows("a/+", "a", true));
    EXPECT_FALSE(aclAllows("a/+", "a//", true));
    EXPECT_TRUE(aclAllows("a/#", "a", true));
    EXPECT_TRUE(aclAllows("a/#", "a//", true));
    EXPECT_TRUE(aclAllows("a/#", "a/b", true));
    EXPECT_FALSE(aclAllows("a/", "#", true));
    EXPECT_FALSE(aclAllows("a/+", "a/#", true));
}

TEST(AclTest, PublishRuleAlsoDistinguishesTrailingEmptyLevels) {
    EXPECT_TRUE(aclAllows("a/", "a/", false));
    EXPECT_FALSE(aclAllows("a/", "a", false));
    EXPECT_FALSE(aclAllows("a", "a/", false));
    EXPECT_TRUE(aclAllows("a/+", "a/", false));
    EXPECT_TRUE(aclAllows("a/#", "a", false));
}

TEST(TopicMatchTest, DistinguishesLevelsIncludingTrailingEmpty) {
    EXPECT_TRUE(topicMatches("a/", "a/"));
    EXPECT_FALSE(topicMatches("a/", "a"));
    EXPECT_FALSE(topicMatches("a", "a/"));
    EXPECT_TRUE(topicMatches("a/+", "a/"));
    EXPECT_FALSE(topicMatches("a/+", "a"));
    EXPECT_TRUE(topicMatches("a/#", "a"));
    EXPECT_TRUE(topicMatches("a/#", "a//"));
    EXPECT_TRUE(topicMatches("sport/+/score", "sport//score"));
    EXPECT_TRUE(topicMatches("+/+", "/b"));
    EXPECT_TRUE(topicMatches("+/+", "a/"));
    EXPECT_FALSE(topicMatches("a//b", "a/b"));
    EXPECT_TRUE(topicMatches("a//b", "a//b"));
}

TEST(PersistenceTest, ShutdownReportsFinalWriteFailure) {
    BrokerState state;
    TrafficScope scope{state.metrics.mainTraffic};
    state.persistence.open("/nonexistent-edgemq-dir/state.bin");
    EXPECT_FALSE(state.persistence.shutdown());
    state.persistence.open(nullptr);
}

TEST_F(BrokerTest, KeepAliveUsesCompletePacketsAndExactHalfSeconds) {
    using namespace std::chrono_literals;
    Client client(state);
    ASSERT_NO_FATAL_FAILURE(client.connect('k'));
    auto &protocol = client.conn->protocol();
    protocol.keepAliveSeconds = 1;
    const auto connectedAt = protocol.lastPacketTime();
    ASSERT_NO_FATAL_FAILURE(client.send({0xc0}));
    EXPECT_EQ(protocol.lastPacketTime(), connectedAt);
    EXPECT_FALSE(protocol.keepAliveExpired(connectedAt + 1499ms));
    EXPECT_TRUE(protocol.keepAliveExpired(connectedAt + 1500ms));
    ASSERT_NO_FATAL_FAILURE(client.send({0}));
    ASSERT_NO_FATAL_FAILURE(client.expect({0xd0, 0}));
    EXPECT_GE(protocol.lastPacketTime(), connectedAt);
    protocol.keepAliveSeconds = 0;
    EXPECT_FALSE(protocol.keepAliveExpired(connectedAt + 24h));
}
