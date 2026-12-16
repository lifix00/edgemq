#include "edgemq/broker/connection.hpp"
#include "edgemq/broker/codec.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include "edgemq/broker/mqtt.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/clock.hpp"
#include "edgemq/net/poller.hpp"

#include <openssl/err.h>
#include <openssl/ssl.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <memory>
#include <new>
#include <unistd.h>

namespace edgemq {

using edgemq::Poller;
using edgemq::reactor;

namespace {
// 单次 Poller::Read 最多读几轮，避免持续有数据时把读缓冲撑到上限；
// 剩余数据由 level-triggered epoll 下一轮继续处理。
constexpr int MaxReadsPerCall = 4;

using SslCtxPtr = std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)>;

// TLS 上下文；非 nullptr 时所有新连接都走 TLS。
SslCtxPtr g_tls_ctx{nullptr, &SSL_CTX_free};

int tls_no_passwd(char *buf, int size, int rwflag, void *userdata) {
    (void)buf;
    (void)size;
    (void)rwflag;
    (void)userdata;
    // 不交互式询问密码；加密私钥请先解密或使用无密码 key。
    return 0;
}

void tls_log_errors(const char *what) {
    unsigned long err;
    int had_error = 0;
    while ((err = ERR_get_error()) != 0) {
        char buf[256];
        ERR_error_string_n(err, buf, sizeof(buf));
        fprintf(stderr, "%s: %s\n", what, buf);
        had_error = 1;
    }
    if (!had_error)
        fprintf(stderr, "%s\n", what);
}
} // namespace

void SslDeleter::operator()(ssl_st *ssl) const noexcept {
    SSL_free(ssl);
}

int connection_tls_init(const char *cert, const char *key) {
    if (!cert && !key)
        return 0;
    if (!cert || !key) {
        fprintf(stderr, "TLS requires both --tls-cert and --tls-key\n");
        return -1;
    }

    OPENSSL_init_ssl(0, nullptr);
    SslCtxPtr ctx{SSL_CTX_new(TLS_server_method()), &SSL_CTX_free};
    if (!ctx) {
        tls_log_errors("SSL_CTX_new");
        return -1;
    }

    SSL_CTX_set_min_proto_version(ctx.get(), TLS1_2_VERSION);
    long tls_opts = SSL_OP_NO_COMPRESSION | SSL_OP_CIPHER_SERVER_PREFERENCE;
#ifdef SSL_OP_NO_RENEGOTIATION
    tls_opts |= SSL_OP_NO_RENEGOTIATION;
#endif
    SSL_CTX_set_options(ctx.get(), tls_opts);
    SSL_CTX_set_mode(ctx.get(),
                     SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    SSL_CTX_set_default_passwd_cb(ctx.get(), tls_no_passwd);

    if (SSL_CTX_use_certificate_chain_file(ctx.get(), cert) != 1) {
        tls_log_errors("load TLS certificate");
        return -1;
    }
    if (SSL_CTX_use_PrivateKey_file(ctx.get(), key, SSL_FILETYPE_PEM) != 1) {
        tls_log_errors("load TLS private key");
        return -1;
    }
    if (SSL_CTX_check_private_key(ctx.get()) != 1) {
        tls_log_errors("TLS certificate/private key mismatch");
        return -1;
    }

    g_tls_ctx = std::move(ctx);
    return 0;
}

void connection_tls_cleanup() {
    g_tls_ctx.reset();
}

bool connection_tls_enabled() {
    return g_tls_ctx != nullptr;
}

TcpConnection *connection_create(edgemq::Socket socket) {
    const int fd = socket.fd();
    // 保留 nothrow：创建失败以空指针返回，与调用方错误处理一致。
    auto c = std::unique_ptr<TcpConnection>(new (std::nothrow) TcpConnection{});
    if (!c)
        return nullptr;

    c->socket = std::move(socket);
    if (!c->input.reserveTail(InitialReadBufferSize, g_config.max_read_buffer) ||
        !c->output.reserveTail(InitialWriteBufferSize, g_config.max_write_buffer))
        return nullptr;
    c->last_rx = edgemq::SteadyClock::now();

    // 默认明文；启用 TLS 时在这里创建 SSL 对象并进入握手状态。
    if (g_tls_ctx) {
        c->ssl.reset(SSL_new(g_tls_ctx.get()));
        if (!c->ssl || SSL_set_fd(c->ssl.get(), fd) != 1)
            return nullptr;
        SSL_set_accept_state(c->ssl.get());
        c->tls_handshake_done = false;
    }

    c->next = brokerState().connections;
    if (brokerState().connections)
        brokerState().connections->prev = c.get();
    auto *raw = c.release();
    brokerState().connections = raw;
    return raw;
}

TcpConnection *connection_first() {
    return brokerState().connections;
}

TcpConnection *connection_next(TcpConnection *c) {
    return c ? c->next : nullptr;
}

void connection_clear_will(TcpConnection *c) {
    if (!c)
        return;
    c->will = {};
}

void connection_request_close(TcpConnection *c) {
    if (c->want_close)
        return;
    c->want_close = true;
    // 立即尝试 flush；如果发完了，flush 内部会把事件摘到只剩 Poller::Read
    c->flush();
}

static void connection_destroy(TcpConnection *c) {
    if (!c)
        return;

    // 从全局链表摘除
    if (c->prev)
        c->prev->next = c->next;
    else
        brokerState().connections = c->next;
    if (c->next)
        c->next->prev = c->prev;

    // 会话可能比连接活得更久（clean_session=0）
    Session *s = c->session;
    c->session = nullptr;
    if (s) {
        s->conn = nullptr;
        if (s->clean_session)
            session_destroy(s);
        else
            session_mark_offline(s);
    }

    // 异常断开时发布 Will；正常 DISCONNECT 已提前 clear
    mqtt_publish_will(c);
    connection_clear_will(c);

    if (c->ssl) {
        // 非阻塞连接上只尽力发送 close_notify，不等待对端确认。
        SSL_shutdown(c->ssl.get());
    }

    delete c;
    metrics_connection_closed();
}

// Workers only retire the channel. Unregister and free with exclusive access,
// after every reader of this generation has left its dispatch scope.
void connection_mark_dead(TcpConnection *c) {
    if (!c || c->dead.exchange(true))
        return;
    auto &head = brokerState().deadHead;
    c->next_dead = head.load(std::memory_order_relaxed);
    while (!head.compare_exchange_weak(c->next_dead, c, std::memory_order_release,
                                       std::memory_order_relaxed)) {
    }
}

void connection_reap_dead() {
    auto &head = brokerState().deadHead;
    while (auto *list = head.exchange(nullptr, std::memory_order_acquire)) {
        TcpConnection *fifo = nullptr;
        while (list) {
            auto *next = list->next_dead;
            list->next_dead = fifo;
            fifo = list;
            list = next;
        }
        while (fifo) {
            auto *c = fifo;
            fifo = c->next_dead;
            if (c->channel.owner)
                c->channel.owner->detach(*c);
            else
                reactor().remove(c->fd());
            connection_destroy(c);
        }
    }
}

void connection_check_keepalive(edgemq::TimePoint now) {
    for (TcpConnection *c = brokerState().connections; c; c = c->next) {
        if (c->dead || c->state != ConnectionState::Connected || c->keep_alive == 0)
            continue;

        // MQTT 3.1.1：1.5 倍 Keep Alive 内没有收到任何报文则断开
        const auto limit = std::chrono::seconds(c->keep_alive) * 3 / 2;
        if (now - c->last_rx > limit) {
            printf("fd=%d keepalive timeout after %u s\n", c->fd(), c->keep_alive);
            connection_mark_dead(c);
        }
    }
}

static int connection_tls_handshake(TcpConnection *c) {
    if (!c->ssl || c->tls_handshake_done)
        return 0;

    ERR_clear_error();
    int ret = SSL_accept(c->ssl.get());
    if (ret == 1) {
        c->tls_handshake_done = true;
        c->tls_want_write = false;
        connection_update_events(c);
        return 0;
    }

    int err = SSL_get_error(c->ssl.get(), ret);
    if (err == SSL_ERROR_WANT_READ) {
        c->tls_want_write = false;
        connection_update_events(c);
        return 0;
    }
    if (err == SSL_ERROR_WANT_WRITE) {
        c->tls_want_write = true;
        connection_update_events(c);
        return 0;
    }

    fprintf(stderr, "fd=%d TLS handshake failed\n", c->fd());
    tls_log_errors("TLS handshake");
    return -1;
}

ReadResult TcpConnection::receive() {
    auto *c = this;
    if (c->ssl && !c->tls_handshake_done) {
        if (connection_tls_handshake(c) < 0)
            return ReadResult::Error;
        if (!c->tls_handshake_done)
            return ReadResult::Ok;
    }

    for (int reads = 0; reads < MaxReadsPerCall; reads++) {
        // 读缓冲末尾没有空间时，先把未消费的前缀搬走；只有搬完仍满才扩容。
        if (!c->input.space()) {
            c->input.compact();
            if (!c->input.space()) {
                // 缓冲里如果已经有一条完整报文，先返回让主循环解析，
                // 不要因为“读得太快”而继续扩容。
                const auto [status, hdr] = edgemq::codec::decode(
                    {reinterpret_cast<const uint8_t *>(c->input.data()), c->input.size()});
                if (status == edgemq::codec::Status::invalid ||
                    (status == edgemq::codec::Status::ready && hdr.total_len <= c->input.size()))
                    return ReadResult::Ok;
                if (!c->input.reserveTail(1, g_config.max_read_buffer))
                    return ReadResult::Limit;
            }
        }

        ssize_t n;
        if (c->ssl) {
            ERR_clear_error();
            int r = SSL_read(c->ssl.get(), c->input.tail(), (int)(c->input.space()));
            if (r > 0) {
                n = r;
                if (c->tls_read_wants_write) {
                    c->tls_read_wants_write = false;
                }
                if (c->tls_want_write) {
                    c->tls_want_write = false;
                    connection_update_events(c);
                }
            } else {
                int err = SSL_get_error(c->ssl.get(), r);
                if (err == SSL_ERROR_WANT_READ)
                    return ReadResult::Ok;
                if (err == SSL_ERROR_WANT_WRITE) {
                    c->tls_read_wants_write = true;
                    c->tls_want_write = true;
                    connection_update_events(c);
                    return ReadResult::Ok;
                }
                if (err == SSL_ERROR_ZERO_RETURN)
                    return ReadResult::Eof;
                if (err == SSL_ERROR_SYSCALL && r == 0)
                    return ReadResult::Eof;
                fprintf(stderr, "fd=%d TLS read failed\n", c->fd());
                tls_log_errors("TLS read");
                return ReadResult::Error;
            }
        } else {
            n = ::read(c->fd(), c->input.tail(), c->input.space());
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK)
                    return ReadResult::Ok;
                if (errno == EINTR)
                    continue;
                perror("read");
                return ReadResult::Error;
            }
            if (n == 0)
                return ReadResult::Eof;
        }

        c->input.commit(n);
        c->last_rx = edgemq::SteadyClock::now();
        metrics_bytes_in((size_t)n);
    }
    return ReadResult::Ok;
}

int connection_get_fd(TcpConnection *c) {
    return c->fd();
}

// 自动根据 wbuf 是否有未发送的数据，动态注册/取消 Poller::Write
// 如果写缓冲区中有未发送的数据，要修改注册这个连接绑定Poller::Read |
// Poller::Write，让内核通知可以发送;
// 如果写缓冲区中无未发送的数据，要修改注册这个连接绑定Poller::Read，就算可以发数据也不要通知。
void connection_update_events(TcpConnection *c) {
    uint32_t ev = Poller::Read;
    if (c->want_close && !c->ssl && c->output.size())
        ev = 0; // 排空期间不再接收新的明文报文
    if (c->output.size() || c->tls_want_write) {
        ev |= Poller::Write; // 写缓冲未清空，或 TLS 握手/写入需要可写事件
    }
    if (ev == c->epoll_events)
        return;

    if (c->dead)
        return;
    bool ok = c->channel.owner ? c->channel.owner->update(*c, ev)
                               : reactor().watch(c->fd(), c, ev, c->epoll_events != 0);
    if (!ok) {
        connection_mark_dead(c);
        return;
    }
    c->epoll_events = ev;
}

// 尽量把 wbuf 里未发数据写完
int TcpConnection::flush() {
    if (dead)
        return -1;
    if (foreign())
        return -1;
    auto *c = this;
    if (c->ssl && !c->tls_handshake_done) {
        if (connection_tls_handshake(c) < 0)
            return -1;
        if (!c->tls_handshake_done)
            return 0;
    }

    while (c->output.size()) {
        ssize_t n;
        if (c->ssl) {
            ERR_clear_error();
            if (!c->tls_write_retry_size)
                c->tls_write_retry_size = c->output.size();
            int r = SSL_write(c->ssl.get(), c->output.data(),
                              static_cast<int>(c->tls_write_retry_size));
            if (r > 0) {
                c->tls_write_retry_size = 0;
                n = r;
                c->tls_want_write = false;
            } else {
                int err = SSL_get_error(c->ssl.get(), r);
                if (err == SSL_ERROR_WANT_WRITE) {
                    // 内核写缓冲满，等 Poller::Write
                    c->tls_want_write = true;
                    connection_update_events(c);
                    return 0;
                }
                if (err == SSL_ERROR_WANT_READ) {
                    // TLS 重协商/KeyUpdate 需要先读；Poller::Read 一直开着
                    c->tls_want_write = false;
                    connection_update_events(c);
                    return 0;
                }
                fprintf(stderr, "fd=%d TLS write failed\n", c->fd());
                tls_log_errors("TLS write");
                return -1;
            }
        } else {
            n = write(c->fd(), c->output.data(), c->output.size());
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    // 内核缓冲满，等 Poller::Write
                    connection_update_events(c);
                    return 0;
                }
                if (errno == EINTR)
                    continue;
                return -1;
            }
            if (n == 0) {
                // n == 0 不会发生在 write 上，保险起见
                return -1;
            }
        }

        c->output.consume(n);
        if (channel.owner)
            queuedBytes.fetch_sub(n, std::memory_order_relaxed);
        metrics_bytes_out((size_t)n);
    }

    // 全发完，重置
    c->tls_want_write = false;
    connection_update_events(c); // 顺便取消 Poller::Write
    return 0;
}

bool TcpConnection::charge(size_t n) {
    const size_t limit = g_config.max_write_buffer;
    auto used = queuedBytes.load(std::memory_order_relaxed);
    do {
        if (n > limit || used > limit - n)
            return false;
    } while (!queuedBytes.compare_exchange_weak(used, used + n, std::memory_order_relaxed));
    return true;
}

bool TcpConnection::reserveOutput(size_t n) {
    const size_t limit = g_config.max_write_buffer;
    if (dead || n > limit || foreign())
        return false;
    if (channel.owner) {
        // Do not let a local delivery overtake already posted messages.
        if (hasInbox.load(std::memory_order_acquire) && !channel.owner->collect(*this))
            return false;
        if (!charge(n) && (flush() < 0 || !charge(n)))
            return false;
        if (output.reserveTail(n, limit))
            return true;
        queuedBytes.fetch_sub(n, std::memory_order_relaxed);
        return false;
    }
    if (output.size() > limit - n && flush() < 0)
        return false;
    return output.reserveTail(n, limit);
}

int TcpConnection::send(const void *data, size_t n) {
    if (!reserveOutput(n))
        return -1;
    if (n)
        memcpy(output.tail(), data, n);
    output.commit(n);
    return flush();
}

} // namespace edgemq
