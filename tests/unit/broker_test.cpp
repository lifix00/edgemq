#include "edgemq/broker/server.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/net/poller.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/subscription.hpp"
#include <cstdio>
#include <cstdlib>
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
    void connect(uint8_t id) {
        int pair[2];
        ASSERT_TRUE(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
        peer = Socket(pair[0]);
        Socket server(pair[1]);
        server.setNonBlocking(true);
        conn = connection_create(std::move(server));
        ASSERT_TRUE(conn);
        metrics_connection_opened();
        connection_update_events(conn);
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
