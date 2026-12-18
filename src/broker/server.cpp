#include "edgemq/broker/server.hpp"
#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/subscription.hpp"
#include "edgemq/clock.hpp"
#include "edgemq/net/poller.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <signal.h>
#include <sys/socket.h>
#include <system_error>
#include <thread>
#include <unistd.h>

constexpr int MAX_EVENTS = 64;
namespace edgemq {

static_assert(std::atomic<bool>::is_always_lock_free);
static std::atomic<bool> shutdownRequested{false};
static std::atomic<bool> statsRequested{false};

static void requestShutdown(int sig) {
    (void)sig;
    shutdownRequested = 1;
}

static void requestStats(int sig) {
    (void)sig;
    statsRequested = 1;
}

BrokerServer::~BrokerServer() {
    // 异常退出时，尚未结束的工作线程仍可能向其他线程投递消息，必须等它们全部退出再销毁对象。
    stopWorkers();
}

void BrokerServer::stopWorkers() {
    for (auto &worker : workers)
        worker->stop();
}

// 停止接收新连接，按需发布遗嘱，尽量发完缓冲数据，再统一关闭连接
bool BrokerServer::shutdown() {
    printf("shutting down...\n");

    state.poller.remove(listener.fd());
    listener = edgemq::Socket(-1);

    // 所有工作线程均已退出。先收取最后一批跨线程消息，再发布遗嘱，保持投递顺序。
    for (auto *connection = state.connections.first(); connection;
         connection = state.connections.next(connection))
        if (connection->channel().owner && !connection->retired())
            connection->channel().owner->collect(*connection, true);

    // 是否真正发布由 publishWill 判断：
    // 只有 CONNECT 成功且 Will 尚未被正常 DISCONNECT 清除的连接才会发布。
    for (MqttConnection *connection = state.connections.first(); connection;
         connection = state.connections.next(connection))
        publishWill(connection);

    const auto deadline = SteadyClock::now() + std::chrono::seconds(1);
    for (;;) {
        int pending = 0;
        for (MqttConnection *connection = state.connections.first(); connection;
             connection = state.connections.next(connection)) {
            if (connection->retired())
                continue;
            if (connection->pendingOutput()) {
                if (connection->flush() < 0)
                    continue;
                if (connection->pendingOutput())
                    pending = 1;
            }
        }
        if (!pending || SteadyClock::now() >= deadline)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    for (MqttConnection *connection = state.connections.first(); connection;
         connection = state.connections.next(connection))
        state.connections.retire(connection);
    state.connections.reclaimRetired();
    return state.persistence.shutdown();
}

// 处理一个连接上的 Poller::Read：先读 socket，再解析已缓冲的 MQTT 报文
static void finishRead(MqttConnection *connection, ReadResult readResult,
                       DispatchResult dispatchResult) {
    if (dispatchResult == DispatchResult::Close || connection->closing()) {
        if (connection->pendingOutput() && !connection->retired()) {
            connection->closeAfterFlush();
            return;
        }
    } else if (readResult == ReadResult::Limit && !connection->input().space()) {
        fprintf(stderr, "fd=%d read buffer limit reached, closing\n", connection->fd());
    } else if (readResult != ReadResult::Eof && readResult != ReadResult::Error &&
               (!connection->pendingOutput() || connection->flush() >= 0)) {
        return;
    }
    printf("fd=%d connection closed\n", connection->fd());
    connection->broker().connections.retire(connection);
}

static void handleConnectionRead(MqttConnection *connection, BrokerServer::RoutingRead *read) {
    auto readResult = connection->receive();
    auto dispatchResult =
        processPackets(connection, read ? RoutingAccess::Shared : RoutingAccess::Exclusive);
    if (dispatchResult != DispatchResult::NeedsWriteLock) {
        finishRead(connection, readResult, dispatchResult);
        return;
    }

    // 释放读锁后，另一个客户端可能接管会话并使旧连接被回收。
    // 切换锁期间工作线程和路由锁仍有效，因此只保存通道标识，取得写锁后重新查找连接。
    const auto channel = connection->channel();
    read->unlock();
    {
        std::lock_guard write(*read->mutex());
        if (auto *live = channel.owner->lookup(channel.id))
            finishRead(live, readResult, processPackets(live, RoutingAccess::Exclusive));
    }
    read->lock();
}

void BrokerServer::acceptReady() {
    for (int accepted = 0; accepted < 64; ++accepted) {
        struct sockaddr_in clientAddress;
        edgemq::Socket client(-1);
        try {
            client = listener.accept(&clientAddress);
            if (client.fd() < 0)
                break;
            client.setNonBlocking(true);
        } catch (const std::system_error &error) {
            if (error.code().value() == EINTR)
                continue;
            fprintf(stderr, "%s\n", error.what());
            break;
        }
        int client_fd = client.fd();
        auto *connection = state.connections.create(std::move(client));
        if (!connection)
            continue;

        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &clientAddress.sin_addr, ip, sizeof(ip));
        printf("Accepted %s:%d (fd=%d)\n", ip, ntohs(clientAddress.sin_port), client_fd);

        if (workers.empty())
            connection->updateInterest();
        else
            workers[nextWorker++ % workers.size()]->attach(*connection);
    }
}

void BrokerServer::dispatchClient(const Poller::Event &event, RoutingRead *read) {
    // ---- 普通连接 ----
    auto *connection = static_cast<MqttConnection *>(event.data.ptr);
    if (connection->retired())
        return; // 已标记立即关闭，等本批事件处理完统一回收

    // 先读完可读数据，避免 DISCONNECT 和 EOF/HUP 同时到达时
    // 直接按异常断开处理，错误地发布 Will
    if ((event.events & Poller::Read) && !connection->closing()) {
        handleConnectionRead(connection, read);
        return;
    }

    if (event.events & (Poller::Error | Poller::Hangup)) {
        printf("fd=%d error/hup, closing\n", connection->fd());
        connection->broker().connections.retire(connection);
        return;
    }

    // TLS 关闭期间，SSL_write 可能要求先等套接字可读再重试。
    if ((event.events & Poller::Write) ||
        (connection->closing() && (event.events & Poller::Read))) {
        if (connection->flush() < 0) {
            connection->broker().connections.retire(connection);
            return;
        }
        if (!connection->closing() && connection->retryReadOnWrite()) {
            // SSL_read 之前需要先写（如 KeyUpdate），写完后重试读
            handleConnectionRead(connection, read);
            return;
        }
        if (connection->closing() && !connection->pendingOutput()) {
            printf("fd=%d connection closed (graceful)\n", connection->fd());
            connection->broker().connections.retire(connection);
        }
    }
}

int BrokerServer::run(int port, const char *state_path, BrokerConfig config) {
    state.config = config;
    if (!state.security.acl.load(config.acl_file) ||
        state.security.tls.configure(config.tls_cert, config.tls_key) < 0)
        return 1;
    TrafficScope scope(state.metrics.mainTraffic);
    int result = 0;
    shutdownRequested = false;
    statsRequested = false;
    signal(SIGPIPE, SIG_IGN); // 忽略 write 到关闭的 socket 触发的 SIGPIPE
    signal(SIGTERM, requestShutdown);
    signal(SIGINT, requestShutdown);
    signal(SIGUSR1, requestStats);

    listener = edgemq::Socket::createTcp();
    listener.setReuseAddr(true);
    listener.setNonBlocking(true);
    listener.bind(port);
    listener.listen();
    int listen_fd = listener.fd();
    if (!state.poller.watch(listen_fd, this, Poller::Read)) {
        perror("register listener");
        return 1;
    }
    state.persistence.open(state_path);
    printf("Broker listening on port %d (fd=%d, %s%s)\n", port, listen_fd,
           state.security.tls.get() ? "TLS" : "plaintext", state.security.acl.enabled() ? ", ACL" : "");

    for (int i = 0; i < state.config.io_threads; ++i)
        workers.push_back(std::make_unique<BrokerWorker>(state));
    Poller::Event events[MAX_EVENTS];
    const auto start = SteadyClock::now();
    Timer keepalive(start);
    Timer retry(start);
    Timer stats(start);
    Timer expiry(start);
    while (!shutdownRequested) {
        // 有工作线程或快照待写时，主循环最多等待 50 毫秒就检查一次后台状态。
        // 等待事件期间不持有路由锁，工作线程仍可处理客户端报文。
        int timeout_ms = !workers.empty() || state.persistence.dirty() ? 50 : 200;
        int n = state.poller.wait(events, MAX_EVENTS, timeout_ms);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            perror("poller wait");
            result = 1;
            break;
        }

        // 监听事件用 this 作标记。单线程模式下，其他事件直接携带连接指针。
        // 整批处理完再回收，避免后续事件引用已释放的连接。
        std::lock_guard guard(state.mutex);
        if (state.runtime.failed) {
            result = 1;
            break;
        }
        for (int i = 0; i < n; i++) {
            if (events[i].data.ptr == this)
                acceptReady();
            else
                dispatchClient(events[i]);
        }

        // 先检查保活超时，再统一回收待关闭的连接并按需发布遗嘱
        const auto now = SteadyClock::now();
        if (keepalive.due(now, std::chrono::milliseconds(50)))
            state.connections.expireIdleClients(now);
        state.connections.reclaimRetired();

        // 每秒扫描一次离线持久会话；使用系统时间判断重启前离线的会话是否过期
        if (expiry.due(now, std::chrono::seconds(1))) {
            state.sessions.expireOffline(wallNow());
        }

        if (statsRequested.exchange(false)) {
            dumpMetrics(state);
        }
        if (state.config.stats_interval > std::chrono::milliseconds::zero() &&
            stats.due(now, state.config.stats_interval)) {
            dumpMetrics(state);
        }

        if (retry.due(now, std::chrono::milliseconds(200))) {
            retryMessages(state, now);
        }

        // 合并保留消息和会话的变更，把快照交给后台写入线程。
        state.persistence.tick(now);
    }

    // 等待工作线程退出时不能持有路由锁，否则尚在等待该锁的线程无法结束。
    stopWorkers();
    state.runtime.draining = true;
    if (!shutdown())
        result = 1;
    workers.clear();
    state.sessions.clear();
    state.retained.clear();

    printf("broker stopped\n");
    return result;
}
} // edgemq 命名空间
