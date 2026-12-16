#include "edgemq/broker/server.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/net/poller.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/subscription.hpp"
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <vector>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>

using namespace edgemq;
namespace {
class BrokerTest : public ::testing::Test {
protected:
    BrokerState state;
    StateScope scope{state};
    void SetUp() override {
        config_defaults();
        session_store_init();
        subscription_init();
        retained_init();
    }

    void TearDown() override {
        if (hasFile) {
            persistence_shutdown();
            persistence_init(nullptr);
            unlink(path);
        }
        session_clear_all();
        retained_clear_all();
    }

    char path[64] = "broker-state-XXXXXX";
    bool hasFile = false;
};

struct Client {
    Socket peer{-1};
    connection_t *conn{};
    void openSocket(int type) {
        int pair[2];
        ASSERT_TRUE(socketpair(AF_UNIX, type, 0, pair) == 0);
        peer = Socket(pair[0]);
        Socket server(pair[1]);
        server.setNonBlocking(true);
        conn = connection_create(std::move(server));
        ASSERT_TRUE(conn);
        metrics_connection_opened();
        connection_update_events(conn);
    }
    void connect(uint8_t id) {
        ASSERT_NO_FATAL_FAILURE(openSocket(SOCK_STREAM));
        ASSERT_NO_FATAL_FAILURE(send({0x10, 13, 0, 4, 'M'}));
        ASSERT_TRUE(conn->input.size() == 5);
        ASSERT_NO_FATAL_FAILURE(send({'Q','T','T',4,2,0,60,0,1,id}));
        ASSERT_NO_FATAL_FAILURE(expect({0x20,2,0,0}));
    }
    void send(std::initializer_list<uint8_t> data) {
        ASSERT_TRUE(write(peer.fd(), data.begin(), data.size()) == static_cast<ssize_t>(data.size()));
        Poller::Event events[4];
        int n = reactor().wait(events, 4, 500);
        bool readable = false;
        for (int i = 0; i < n; ++i)
            if (events[i].data.ptr == conn && (events[i].events & Poller::Read)) readable = true;
        ASSERT_TRUE(readable);
        for (int i = 0; i < n; ++i) BrokerServer::dispatchClient(events[i]);
        ASSERT_TRUE(!conn->dead);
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
        connection_mark_dead(conn);
        connection_reap_dead();
    }
};

TEST_F(BrokerTest, FlushesOneOrderedBatchPerSubscriberEvenWithIncompleteTail) {
    Client pub, subs[2];
    ASSERT_NO_FATAL_FAILURE(pub.connect('p'));
    // Datagram sockets preserve write boundaries at the receiving end.
    for (int i = 0; i < 2; ++i) {
        ASSERT_NO_FATAL_FAILURE(subs[i].openSocket(SOCK_DGRAM));
        auto *session = session_create(i ? "a" : "b", 1, 0);
        ASSERT_NE(session, nullptr);
        session_attach(session, subs[i].conn);
        ASSERT_GE(subscription_add(session, "t", 0), 0);
    }
    ASSERT_NO_FATAL_FAILURE(pub.send({0x30,4,0,1,'t','x', 0x30,4,0,1,'t','y', 0x30}));
    const std::array<uint8_t, 12> expected{0x30,4,0,1,'t','x', 0x30,4,0,1,'t','y'};
    for (auto& sub : subs) {
        std::array<uint8_t, 13> got{};
        ASSERT_EQ(recv(sub.peer.fd(), got.data(), got.size(), MSG_DONTWAIT), 12);
        EXPECT_TRUE(std::equal(expected.begin(), expected.end(), got.begin()));
    }
    ASSERT_NO_FATAL_FAILURE(pub.send({3,0,1,'t'}));
    for (auto& sub : subs) {
        std::array<uint8_t, 5> got{};
        ASSERT_EQ(recv(sub.peer.fd(), got.data(), got.size(), MSG_DONTWAIT), 5);
        EXPECT_EQ(got, (std::array<uint8_t, 5>{0x30,3,0,1,'t'}));
    }
}

TEST_F(BrokerTest, BatchesOrderedAcknowledgementsAndFlushesBeforeIncompleteTail) {
    Client pub;
    ASSERT_NO_FATAL_FAILURE(pub.openSocket(SOCK_DGRAM));
    auto *session = session_create("publisher", 1, 0);
    ASSERT_NE(session, nullptr);
    session_attach(session, pub.conn);
    ASSERT_NO_FATAL_FAILURE(pub.send({0x32,5,0,1,'t',0,7, 0x32,5,0,1,'t',1,2,
                                      0x34,5,0,1,'t',0,9, 0x62,2,0,9, 0x32}));
    const std::array<uint8_t, 16> expected{
        0x40,2,0,7, 0x40,2,1,2, 0x50,2,0,9, 0x70,2,0,9};
    std::array<uint8_t, 16> got{};
    ASSERT_EQ(recv(pub.peer.fd(), got.data(), got.size(), MSG_DONTWAIT), 16);
    EXPECT_EQ(got, expected);
    ASSERT_NO_FATAL_FAILURE(pub.send({5,0,1,'t',0,11}));
    ASSERT_EQ(recv(pub.peer.fd(), got.data(), got.size(), MSG_DONTWAIT), 4);
    EXPECT_EQ(got[3], 11);
}

TEST_F(BrokerTest, MakesRoomForPubackWhenPublishingToSelf) {
    Client client;
    ASSERT_NO_FATAL_FAILURE(client.connect('s'));
    ASSERT_NO_FATAL_FAILURE(client.send({0x82,6,0,1,0,1,'t',0}));
    ASSERT_NO_FATAL_FAILURE(client.expect({0x90,3,0,1,0}));
    // A six-byte delivery and four-byte PUBACK fit individually, not together.
    g_config.max_write_buffer = 8;
    ASSERT_NO_FATAL_FAILURE(client.send({0x32,6,0,1,'t',0,5,'x'}));
    ASSERT_NO_FATAL_FAILURE(client.expect({0x30,4,0,1,'t','x', 0x40,2,0,5}));
}

TEST_F(BrokerTest, RetriesOutstandingMessagesInSendOrderAfterAnAckAndIdWrap) {
    Client sub;
    ASSERT_NO_FATAL_FAILURE(sub.connect('s'));
    auto *session = sub.conn->session;
    session->next_packet_id = 65534;
    for (uint16_t id : {65534, 65535, 1}) {
        ASSERT_EQ(session_alloc_packet_id(session), id);
        ASSERT_TRUE(session_inflight_add(session, id, 1, 0, "t", 1, nullptr, 0));
        if (id == 65535)
            ASSERT_TRUE(session_inflight_remove(session, 65534));
    }
    mqtt_retransmit_all(connection_now_ms() + g_config.qos_retry_ms + 1);
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x3a,5,0,1,'t',255,255, 0x3a,5,0,1,'t',0,1}));
}

TEST_F(BrokerTest, PendingPacketLimitsAreIndependentAndSlotsCanBeReused) {
    auto *s = session_create("pending", 1, 0);
    ASSERT_NE(s, nullptr);
    for (int id = 1; id <= MAX_INFLIGHT; ++id)
        ASSERT_TRUE(session_inflight_add(s, id, 1, 0, "a", 1, nullptr, 0));
    for (int id = 1; id <= MAX_INCOMING_QOS2; ++id)
        ASSERT_TRUE(session_incoming_qos2_add(s, id, 0, "b", 1, nullptr, 0));
    EXPECT_EQ(session_alloc_packet_id(s), 0);
    EXPECT_FALSE(session_incoming_qos2_add(s, 5000, 0, "b", 1, nullptr, 0));
    ASSERT_TRUE(session_inflight_remove(s, 4));
    ASSERT_TRUE(session_incoming_qos2_remove(s, 3));
    EXPECT_EQ(session_alloc_packet_id(s), 4);
    EXPECT_TRUE(session_incoming_qos2_add(s, 5000, 0, "b", 1, nullptr, 0));
    EXPECT_TRUE(session_inflight_find(s, 3));
    EXPECT_TRUE(session_incoming_qos2_find(s, 4));
}

TEST_F(BrokerTest, DrainsPubackBeforeClosingAfterBackpressure) {
    Client pub;
    ASSERT_NO_FATAL_FAILURE(pub.connect('p'));
    std::array<uint8_t, 4096> pad{};
    size_t pending = 0;
    for (;;) {
        auto n = write(pub.conn->fd, pad.data(), pad.size());
        if (n < 0) {
            ASSERT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK);
            break;
        }
        ASSERT_GT(n, 0);
        pending += n;
    }

    ASSERT_NO_FATAL_FAILURE(pub.send({0x32,5,0,1,'t',0,9, 0xe0,0}));
    while (pending) {
        auto n = recv(pub.peer.fd(), pad.data(), std::min(pending, pad.size()), MSG_DONTWAIT);
        ASSERT_GT(n, 0);
        pending -= n;
    }
    Poller::Event event;
    ASSERT_EQ(reactor().wait(&event, 1, 500), 1);
    BrokerServer::dispatchClient(event);
    ASSERT_TRUE(pub.conn->dead);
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
    persistence_init(path);
    auto *clean = session_create("clean", 1, 0);
    ASSERT_TRUE(clean);
    ASSERT_EQ(subscription_add(clean, "s", 1), 0);
    ASSERT_TRUE(session_inflight_add(clean, 2, 1, 0, "s", 1, nullptr, 0));
    session_destroy(clean);
    EXPECT_FALSE(persistence_is_dirty());

    auto *durable = session_create("durable", 0, 0);
    ASSERT_TRUE(durable);
    EXPECT_TRUE(persistence_is_dirty());
    persistence_tick(connection_now_ms() + 1000);
    ASSERT_FALSE(persistence_is_dirty());
    session_mark_offline(durable);
    EXPECT_TRUE(persistence_is_dirty());
}

TEST_F(BrokerTest, RejectedPublishLeavesNoPartialPacketOnWire) {
    Client sub;
    ASSERT_NO_FATAL_FAILURE(sub.connect('s'));
    g_config.max_write_buffer = 4096;
    const std::vector<uint8_t> large(4097, 'x');
    EXPECT_LT(mqtt_send_publish_qos0(sub.conn, "a", 1, large.data(), large.size(), 0, 0), 0);
    ASSERT_EQ(mqtt_send_publish_qos0(sub.conn, "b", 1, nullptr, 0, 0, 0), 0);
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x30,3,0,1,'b'}));
}

TEST_F(BrokerTest, RoutesWildcardQoS1AndQoS2AfterFragmentedConnect) {
    Client sub, pub;
    ASSERT_NO_FATAL_FAILURE(sub.connect('s'));
    ASSERT_NO_FATAL_FAILURE(pub.connect('p'));
    ASSERT_NO_FATAL_FAILURE(sub.send({0x82,8,0,1,0,3,'a','/','+',0}));
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x90,3,0,1,0}));
    ASSERT_NO_FATAL_FAILURE(pub.send({0x32,8,0,3,'a','/','b',0,5,'x',0xc0,0}));
    ASSERT_NO_FATAL_FAILURE(pub.expect({0x40,2,0,5,0xd0,0}));
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x30,6,0,3,'a','/','b','x'}));
    ASSERT_NO_FATAL_FAILURE(pub.send({0x34,8,0,3,'a','/','b',0,6,'y'}));
    ASSERT_NO_FATAL_FAILURE(pub.expect({0x50,2,0,6}));
    ASSERT_NO_FATAL_FAILURE(pub.send({0x62,2,0,6}));
    ASSERT_NO_FATAL_FAILURE(pub.expect({0x70,2,0,6}));
    ASSERT_NO_FATAL_FAILURE(sub.expect({0x30,6,0,3,'a','/','b','y'}));
}

TEST_F(BrokerTest, RestoresRetainedQueueAndQoS2State) {
    int fd = mkstemp(path);
    ASSERT_TRUE(fd >= 0);
    hasFile = true;
    close(fd);
    unlink(path);
    persistence_init(path);
    g_config.max_retained = 1;
    uint8_t data[] = {0,42};
    ASSERT_TRUE(retained_store("a",1,data,1,0) == 0);
    persistence_tick(100);
    ASSERT_TRUE(retained_store("a",1,data,2,1) == 0);
    ASSERT_TRUE(retained_count() == 1);
    auto *session = session_create("sensor", 0, 60);
    ASSERT_TRUE(session);
    ASSERT_TRUE(session_queue_push(session, "a", 1, data, 2, 1, 0) == 0);
    ASSERT_TRUE(session_inflight_add(session, 11, 2, 0, "a", 1, data, 2));
    ASSERT_TRUE(session_incoming_qos2_add(session, 12, 0, "a", 1, data, 2));
    persistence_tick(200);
    persistence_shutdown();
    retained_clear_all();
    session_clear_all();
    persistence_init(path);
    session = session_find("sensor");
    ASSERT_TRUE(session && session->queue_count == 1);
    ASSERT_TRUE(session_queue_peek(session)->payload[1] == 42);
    ASSERT_TRUE(session_inflight_find(session, 11));
    ASSERT_TRUE(session_incoming_qos2_find(session, 12));
    ASSERT_TRUE(retained_count() == 1);
    const auto& m = retained_messages().front();
    ASSERT_TRUE(m.topic == "a" && m.payload.size() == 2 && m.payload[1] == 42 && m.qos == 1);
}

TEST_F(BrokerTest, ReplacingRetainedAtCapacityKeepsOtherTopics) {
    g_config.max_retained = 2;
    const uint8_t value = 42;
    ASSERT_EQ(retained_store("a", 1, &value, 1, 0), 0);
    ASSERT_EQ(retained_store("b", 1, &value, 1, 0), 0);
    ASSERT_EQ(retained_store("b", 1, &value, 1, 1), 0);
    ASSERT_EQ(retained_count(), 2);
    EXPECT_EQ(retained_messages().front().topic, "a");
    EXPECT_EQ(retained_messages().back().qos, 1);
}
} // namespace
