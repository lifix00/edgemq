#pragma once
#include "edgemq/broker/state.hpp"
#include "edgemq/net/event_loop.hpp"
#include <vector>
#include <memory>
#include "edgemq/net/socket.hpp"
#include "edgemq/net/poller.hpp"

namespace edgemq {
class BrokerServer {
public:
    int run(int port, const char *state_path);
    // Workers hold a read lock while dispatching and revalidate IDs after upgrades.
    using RoutingRead = std::shared_lock<std::shared_mutex>;
    static void dispatchClient(const Poller::Event& event, RoutingRead *read = nullptr);
private:
    BrokerState state;
    std::vector<std::unique_ptr<EventLoop>> workers;
    size_t nextWorker{};
    Socket listener{-1};
    void acceptReady();
    void shutdown();
};
}
