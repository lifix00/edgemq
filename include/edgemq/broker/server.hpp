#pragma once
#include "edgemq/broker/broker_worker.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/net/poller.hpp"
#include "edgemq/net/socket.hpp"
#include <memory>
#include <vector>

namespace edgemq {
class BrokerServer {
  public:
    ~BrokerServer();
    int run(int port, const char *state_path, BrokerConfig config);
    // 工作线程在路由读锁下分发事件。切换到写锁后，必须按通道 ID 重新查找连接。
    using RoutingRead = std::shared_lock<std::shared_mutex>;
    static void dispatchClient(const Poller::Event &event, RoutingRead *read = nullptr);

  private:
    // 工作线程借用 state。按逆序析构时，所有工作线程对象都先于 state 销毁。
    BrokerState state;
    std::vector<std::unique_ptr<BrokerWorker>> workers;
    size_t nextWorker{}; // 按轮询顺序分配新连接，已分配的连接由所属线程持续处理。
    Socket listener{-1};
    void acceptReady();
    void stopWorkers();
    bool shutdown();
};
} // edgemq 命名空间
