#pragma once

#include "edgemq/broker/session.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/clock.hpp"
#include "edgemq/net/buffer.hpp"
#include "edgemq/net/event_loop.hpp"
#include "edgemq/net/socket.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>

struct ssl_st;

namespace edgemq {

inline constexpr std::size_t InitialReadBufferSize = 4096;
inline constexpr std::size_t InitialWriteBufferSize = 4096;
inline constexpr std::size_t MaxUsernameLen = 128;

struct SslDeleter {
    void operator()(ssl_st *ssl) const noexcept;
};

// MQTT 连接协议状态：CONNECT 是否已经成功处理
enum class ConnectionState : std::uint8_t {
    Connecting = 0, // TCP 已连上，但还没有成功处理 CONNECT；此时只允许 CONNECT 包
    Connected, // CONNECT 已接受，session 已绑定，其他报文才允许处理
};

// 当前连接在 CONNECT 中登记的 Will；连接关闭时需要发布
struct WillMessage : StoredMessage {
    QoS qos{};
    bool retain{};
};

enum class ReadResult : std::uint8_t {
    Ok = 0, // 读到数据或 EAGAIN，缓冲中可能有待解析报文
    Eof, // 对端关闭
    Error, // read 出错
    Limit, // 读缓冲达到上限且已满
};

struct TcpConnection {
    edgemq::Channel channel{};
    edgemq::Socket socket{-1};

    // TLS：ssl 为 nullptr 表示明文；握手完成后才处理 MQTT
    std::unique_ptr<ssl_st, SslDeleter> ssl;
    bool tls_handshake_done{true};
    std::size_t tls_write_retry_size{}; // 重试同一段明文，不能把新追加的批次算进去
    bool tls_want_write{false}; // 握手/SSL_write 当前需要可写事件
    bool tls_read_wants_write{false}; // SSL_read 遇到重协商/KeyUpdate，需要先写

    // input/output and TLS belong to the channel owner. Only EventLoop accesses
    // the MPSC inbox. queuedBytes includes staged frames, inbox and output.
    edgemq::Buffer input, output, inbox;
    std::atomic<std::size_t> queuedBytes{};
    std::atomic<bool> hasInbox{};
    bool inboxQueued{};
    bool charge(std::size_t bytes);
    bool foreign() const {
        return channel.owner && !channel.owner->isOwner() && !brokerState().draining;
    }
    // 仅在一次 mqtt_process 内有效，连接在事件分发完成后才回收。
    TcpConnection *next_flush{};
    bool flush_pending{};
    ReadResult receive();
    int flush();
    bool reserveOutput(std::size_t n);
    int send(const void *data, std::size_t n);
    std::uint32_t epoll_events{};

    Session *session{}; // CONNECT 成功后指向会话；离线会话由会话表持有
    ConnectionState state{ConnectionState::Connecting};

    // CONNECT 成功后确定的授权身份；未启用认证时为 "anonymous"
    char username[MaxUsernameLen]{};

    // 当前连接的 Keep Alive（秒），0 表示关闭
    std::uint16_t keep_alive{};
    edgemq::TimePoint last_rx{edgemq::SteadyClock::now()}; // 最后一次收到任何字节的时间

    // 当前连接的 Will（属于本次连接，不属于持久会话）
    WillMessage will;

    // 所有连接组成的双向链表，供定时任务（如 QoS1 重传）遍历
    TcpConnection *prev{};
    TcpConnection *next{};
    TcpConnection *next_dead{};

    std::atomic<bool> dead{}; // 已被新连接接管，等本轮事件处理完再回收
    bool want_close{}; // flush 完再关闭

    [[nodiscard]] int fd() const noexcept { return socket.fd(); }
};

// TLS 初始化/清理；cert/key 都为空表示明文
int connection_tls_init(const char *cert, const char *key);
void connection_tls_cleanup();
bool connection_tls_enabled();

TcpConnection *connection_create(edgemq::Socket socket);
int connection_get_fd(TcpConnection *c);
void connection_update_events(TcpConnection *c);
void connection_request_close(TcpConnection *c);

// 释放 Will；正常 DISCONNECT 时调用，避免连接销毁时误发布
void connection_clear_will(TcpConnection *c);

// 标记连接立即关闭：不再 flush，等本批事件处理完后由 connection_reap_dead 回收
void connection_mark_dead(TcpConnection *c);

// 独占路由锁时回收失效连接。单 Reactor 必须先处理完本轮事件数组。
void connection_reap_dead();

// 检查 Keep Alive 超时，超时的连接标记为 dead，等待统一回收
void connection_check_keepalive(edgemq::TimePoint now);

// 遍历所有连接
TcpConnection *connection_first();
TcpConnection *connection_next(TcpConnection *c);

} // namespace edgemq
