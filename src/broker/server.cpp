#include "edgemq/broker/server.hpp"
#include "edgemq/broker/acl.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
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
static std::atomic<bool> g_shutdown{false};
static std::atomic<bool> g_stats_requested{false};

static void handle_shutdown_signal(int sig) {
    (void)sig;
    g_shutdown = 1;
}

static void handle_stats_signal(int sig) {
    (void)sig;
    g_stats_requested = 1;
}

// 停止 accept，发布所有在线连接的 Will，尽量 flush 已缓冲数据，再统一关闭
bool BrokerServer::shutdown() {
    printf("shutting down...\n");

    reactor().remove(listener.fd());
    listener = edgemq::Socket(-1);

    // All worker threads have joined. Drain their last posts before sending Wills.
    for (auto *c = connection_first(); c; c = connection_next(c))
        if (c->channel.owner && !c->dead)
            c->channel.owner->collect(*c, true);

    // 是否真正发布由 mqtt_publish_will 判断：
    // 只有 CONNECT 成功且 Will 尚未被正常 DISCONNECT 清除的连接才会发布。
    for (TcpConnection *c = connection_first(); c; c = connection_next(c))
        mqtt_publish_will(c);

    const auto deadline = SteadyClock::now() + std::chrono::seconds(1);
    for (;;) {
        int pending = 0;
        for (TcpConnection *c = connection_first(); c; c = connection_next(c)) {
            if (c->dead)
                continue;
            if (c->output.size()) {
                if (c->flush() < 0)
                    continue;
                if (c->output.size())
                    pending = 1;
            }
        }
        if (!pending || SteadyClock::now() >= deadline)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    for (TcpConnection *c = connection_first(); c; c = connection_next(c))
        connection_mark_dead(c);
    connection_reap_dead();
    return persistence_shutdown();
}

// 处理一个连接上的 Poller::Read：先读 socket，再解析已缓冲的 MQTT 报文
static void finishRead(TcpConnection *c, ReadResult rr, int rc) {
    if (rc < 0 || c->want_close) {
        if (c->output.size() && !c->dead) {
            // 批次末尾可能遇到背压。排空已接受的确认包后必须真正关闭。
            c->want_close = true;
            connection_update_events(c);
            return;
        }
        goto close_conn;
    }
    // 扩容到上限后仍然塞满，且协议层也消费不出完整报文：放弃
    if (rr == ReadResult::Limit && !c->input.space()) {
        fprintf(stderr, "fd=%d read buffer limit reached, closing\n", c->fd());
        goto close_conn;
    }
    if (rr == ReadResult::Eof || rr == ReadResult::Error)
        goto close_conn;
    if (c->output.size() && c->flush() < 0)
        goto close_conn;
    return;

close_conn:
    printf("fd=%d connection closed\n", c->fd());
    connection_mark_dead(c);
}

static void handleConnectionRead(TcpConnection *c, BrokerServer::RoutingRead *read) {
    auto rr = c->receive();
    int rc = mqtt_process(c, read != nullptr);
    if (rc != NeedsExclusive) {
        finishRead(c, rr, rc);
        return;
    }

    // No pointers survive the lock transition. A takeover may have retired
    // this channel, or the kernel may already have reused its file descriptor.
    const auto channel = c->channel;
    read->unlock();
    {
        std::lock_guard write(brokerState().mutex);
        if (auto *live = channel.owner->lookup(channel.id))
            finishRead(live, rr, mqtt_process(live));
    }
    read->lock();
}

void BrokerServer::acceptReady() {
    for (int accepted = 0; accepted < 64; ++accepted) {
        struct sockaddr_in ca;
        edgemq::Socket client(-1);
        try {
            client = listener.accept(&ca);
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
        auto *c = connection_create(std::move(client));
        if (!c)
            continue;
        metrics_connection_opened();

        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &ca.sin_addr, ip, sizeof(ip));
        printf("Accepted %s:%d (fd=%d)\n", ip, ntohs(ca.sin_port), client_fd);

        if (workers.empty())
            connection_update_events(c);
        else
            workers[nextWorker++ % workers.size()]->attach(*c);
    }
}

void BrokerServer::dispatchClient(const Poller::Event &event, RoutingRead *read) {
    // ---- 普通连接 ----
    auto *c = static_cast<TcpConnection *>(event.data.ptr);
    if (c->dead)
        return; // 已标记立即关闭，等本批事件处理完统一回收

    // 先读完可读数据，避免 DISCONNECT 和 EOF/HUP 同时到达时
    // 直接按异常断开处理，错误地发布 Will
    if ((event.events & Poller::Read) && !c->want_close) {
        handleConnectionRead(c, read);
        return;
    }

    if (event.events & (Poller::Error | Poller::Hangup)) {
        printf("fd=%d error/hup, closing\n", c->fd());
        connection_mark_dead(c);
        return;
    }

    if (event.events & Poller::Write) {
        if (c->flush() < 0) {
            connection_mark_dead(c);
            return;
        }
        if (c->tls_read_wants_write) {
            // SSL_read 之前需要先写（如 KeyUpdate），写完后重试读
            c->tls_read_wants_write = false;
            handleConnectionRead(c, read);
            return;
        }
        if (c->want_close && !c->output.size()) {
            printf("fd=%d connection closed (graceful)\n", c->fd());
            connection_mark_dead(c);
        }
    }
}

int BrokerServer::run(int port, const char *state_path) {
    StateScope scope(state);
    int result = 0;
    signal(SIGPIPE, SIG_IGN); // 忽略 write 到关闭的 socket 触发的 SIGPIPE
    signal(SIGTERM, handle_shutdown_signal);
    signal(SIGINT, handle_shutdown_signal);
    signal(SIGUSR1, handle_stats_signal);

    session_store_init();
    subscription_init();
    retained_init();
    listener = edgemq::Socket::createTcp();
    listener.setReuseAddr(true);
    listener.setNonBlocking(true);
    listener.bind(port);
    listener.listen();
    int listen_fd = listener.fd();
    if (!reactor().watch(listen_fd, this, Poller::Read)) {
        perror("register listener");
        return 1;
    }
    persistence_init(state_path);
    printf("Broker listening on port %d (fd=%d, %s%s)\n", port, listen_fd,
           connection_tls_enabled() ? "TLS" : "plaintext", acl_enabled() ? ", ACL" : "");

    for (int i = 0; i < g_config.io_threads; ++i)
        workers.push_back(std::make_unique<EventLoop>(state));
    Poller::Event events[MAX_EVENTS];
    const auto start = SteadyClock::now();
    Timer keepalive(start);
    Timer retry(start);
    Timer stats(start);
    Timer expiry(start);
    while (!g_shutdown) {
        // 有未落盘修改时缩短超时，让合并窗口尽快生效；否则 200ms
        // 用于驱动 QoS1 超时重传。
        int timeout_ms = !workers.empty() || persistence_is_dirty() ? 50 : 200;
        int n = reactor().wait(events, MAX_EVENTS, timeout_ms);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            perror("poller wait");
            result = 1;
            break;
        }

        std::lock_guard guard(state.mutex);
        if (state.failed) {
            result = 1;
            break;
        }
        for (int i = 0; i < n; i++) {
            if (events[i].data.ptr == this)
                acceptReady();
            else
                dispatchClient(events[i]);
        }

        // 先检查 Keep Alive 超时，再统一回收 dead 连接（含 Will 发布）
        const auto now = SteadyClock::now();
        if (keepalive.due(now, std::chrono::milliseconds(50)))
            connection_check_keepalive(now);
        connection_reap_dead();

        // 每秒扫描一次离线持久会话；用 wall clock 判断跨重启的过期时间
        if (expiry.due(now, std::chrono::seconds(1))) {
            session_expire_offline(session_wall_now());
        }

        if (g_stats_requested.exchange(false)) {
            metrics_dump();
        }
        if (g_config.stats_interval > std::chrono::milliseconds::zero() &&
            stats.due(now, g_config.stats_interval)) {
            metrics_dump();
        }

        if (retry.due(now, std::chrono::milliseconds(200))) {
            mqtt_retransmit_all(now);
        }

        // 合并本轮的 retained/session 修改，把快照交给后台 writer。
        persistence_tick(now);
    }

    for (auto &worker : workers)
        worker->stop();
    state.draining = true;
    if (!shutdown())
        result = 1;
    workers.clear();
    session_clear_all();
    retained_clear_all();
    connection_tls_cleanup();
    acl_cleanup();
    printf("broker stopped\n");
    return result;
}
} // namespace edgemq
