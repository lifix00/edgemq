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
    // Connection reclamation is deferred until all ready events are dispatched.
    static void dispatchClient(const Poller::Event& event);
private:
    BrokerState state;
    std::vector<std::unique_ptr<EventLoop>> workers;
    size_t nextWorker{};
    Socket listener{-1};
    void acceptReady();
    void shutdown();
};
}
