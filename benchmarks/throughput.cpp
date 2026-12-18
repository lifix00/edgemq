// Preconnected QoS1 producers, one QoS0 subscriber per topic. Verify every byte.
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/server.hpp"
#include "edgemq/broker/subscription.hpp"
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <sys/socket.h>

using namespace edgemq;
using Clock = std::chrono::steady_clock;
using Bytes = std::vector<uint8_t>;
constexpr int pairs = 8, window = 32, batches = 512;
void check(bool ok) {
    if (!ok) {
        perror("benchmark failed: transport or packet mismatch");
        std::abort();
    }
}
void sendBytes(int fd, const Bytes &bytes) {
    for (size_t i = 0; i < bytes.size();) {
        auto n = write(fd, bytes.data() + i, bytes.size() - i);
        if (n < 0 && errno == EINTR)
            continue;
        check(n > 0);
        i += n;
    }
}
void expect(int fd, const Bytes &bytes) {
    std::array<uint8_t, 4096> buf{};
    check(bytes.size() <= buf.size());
    for (size_t i = 0; i < bytes.size();) {
        auto n = read(fd, buf.data() + i, bytes.size() - i);
        if (n < 0 && errno == EINTR)
            continue;
        check(n > 0);
        i += n;
    }
    check(std::equal(bytes.begin(), bytes.end(), buf.begin()));
}

struct Stream {
    Socket pub{-1}, sub{-1};
    Bytes requests, deliveries, acks;
    void batch(int index) {
        for (int i = 0; i < window; ++i)
            requests[i * 71 + 7] = deliveries[i * 69 + 5] = static_cast<uint8_t>(index);
        sendBytes(pub.fd(), requests);
        expect(pub.fd(), acks);
        expect(sub.fd(), deliveries);
    }
};

double run(int workers, bool split, bool trace) {
    BrokerState state;
    TrafficScope active(state.metrics.mainTraffic);
    state.config.trace_packets = trace;
    std::vector<std::unique_ptr<BrokerWorker>> loops;
    for (int i = 0; i < workers; ++i)
        loops.emplace_back(std::make_unique<BrokerWorker>(state));
    std::array<Stream, pairs> streams;
    auto attach = [&](int i) {
        int fds[2];
        check(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
        Socket peer(fds[0]), server(fds[1]);
        timeval timeout{5, 0};
        check(setsockopt(peer.fd(), SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout) == 0);
        server.setNonBlocking(true);
        std::lock_guard lock(state.mutex);
        auto *c = state.connections.create(std::move(server));
        check(c);

        if (workers)
            loops[i % workers]->attach(*c);
        else
            c->updateInterest();
        return peer;
    };
    for (int i = 0; i < pairs; ++i) {
        streams[i].pub = attach(split ? 2 * i : i);
        streams[i].sub = attach(split ? 2 * i + 1 : i);
    }
    std::atomic<bool> done{};
    std::thread single;
    if (!workers)
        single = std::thread([&] {
            TrafficScope scope(state.metrics.mainTraffic);
            while (!done) {
                Poller::Event events[64];
                int n = state.poller.wait(events, 64, 20);
                if (n < 0 && errno == EINTR)
                    continue;
                check(n >= 0);
                std::lock_guard lock(state.mutex);
                for (int i = 0; i < n; ++i)
                    BrokerServer::dispatchClient(events[i]);
                state.connections.reclaimRetired();
            }
        });
    uint8_t id = 'A';
    for (auto &stream : streams) {
        for (int fd : {stream.pub.fd(), stream.sub.fd()}) {
            sendBytes(fd, {0x10, 13, 0, 4, 'M', 'Q', 'T', 'T', 4, 2, 0, 60, 0, 1, id++});
            expect(fd, {0x20, 2, 0, 0});
        }
        uint8_t topic = id;
        sendBytes(stream.sub.fd(), {0x82, 6, 0, 1, 0, 1, topic, 0});
        expect(stream.sub.fd(), {0x90, 3, 0, 1, 0});
        for (uint8_t i = 1; i <= window; ++i) {
            auto &r = stream.requests;
            auto &d = stream.deliveries;
            r.insert(r.end(), {0x32, 69, 0, 1, topic, 0, i});
            d.insert(d.end(), {0x30, 67, 0, 1, topic});
            r.insert(r.end(), 64, i);
            d.insert(d.end(), 64, i);
            stream.acks.insert(stream.acks.end(), {0x40, 2, 0, i});
        }
    }
    std::atomic<int> ready{};
    std::promise<void> start;
    auto gate = start.get_future().share();
    std::vector<std::thread> clients;
    for (auto &s : streams)
        clients.emplace_back([&s, &ready, gate] {
            for (int i = 0; i < 8; ++i)
                s.batch(i);
            ++ready;
            gate.wait();
            for (int i = 0; i < batches; ++i)
                s.batch(i);
        });
    while (ready < pairs)
        std::this_thread::yield();
    auto begin = Clock::now();
    start.set_value();
    for (auto &client : clients)
        client.join();
    double elapsed = std::chrono::duration<double>(Clock::now() - begin).count();
    done = true;
    if (single.joinable())
        single.join();
    for (auto &loop : loops)
        loop->stop();
    for (auto *c = state.connections.first(); c; c = state.connections.next(c))
        state.connections.retire(c);
    state.connections.reclaimRetired();
    check(!state.runtime.failed && !state.connections.first());
    return pairs * window * batches / elapsed;
}
int main(int argc, char **argv) {
    check(std::freopen("/dev/null", "w", stdout) != nullptr);
    bool trace = false;
    if (argc == 2 && std::strcmp(argv[1], "--trace-packets") == 0)
        trace = true;
    else if (argc != 1) {
        fprintf(stderr, "usage: %s [--trace-packets]\n", argv[0]);
        return 2;
    }
    constexpr int modes[]{0, 1, 2, 4};
    fprintf(stderr, "round,placement,workers,verified_messages_per_second\n");
    for (int round = 0; round < 8; ++round)
        for (int i = 0; i < 8; ++i) {
            bool split = (i + round) % 2;
            int mode = modes[(i / 2 + round) % 4];
            fprintf(stderr, "%d,%s,%d,%.1f\n", round + 1, split ? "alternating" : "paired", mode,
                    run(mode, split, trace));
        }
}
