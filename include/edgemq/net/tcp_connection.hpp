#pragma once
#include "edgemq/net/socket.hpp"
#include <cstddef>
#include <memory>
#include <sys/types.h>
#include <utility>
struct ssl_st;
struct ssl_ctx_st;
namespace edgemq {
struct SslDeleter {
    void operator()(ssl_st *) const noexcept;
};

class TlsContext {
    struct Deleter {
        void operator()(ssl_ctx_st *) const noexcept;
    };
    std::unique_ptr<ssl_ctx_st, Deleter> context_;

  public:
    int configure(const char *cert, const char *key);
    ssl_ctx_st *get() const { return context_.get(); }
};
class TlsStream {
    std::unique_ptr<ssl_st, SslDeleter> handle_;
    bool handshakeComplete_{};
    bool handshakeNeedsWrite_{};
    bool readNeedsWrite_{};
    bool writeNeedsRead_{};
    std::size_t retryLength_{};

  public:
    bool attach(int fd, ssl_ctx_st *context);
    ~TlsStream();
    bool active() const { return bool(handle_); }
    bool ready() const { return !active() || handshakeComplete_; }
    bool needsWrite() const { return handshakeNeedsWrite_ || readNeedsWrite_; }
    bool waitingForRead() const { return writeNeedsRead_; }
    bool retryReadOnWrite() const { return readNeedsWrite_; }
    bool handshake();
    ssize_t read(char *destination, size_t capacity);
    ssize_t write(const char *data, size_t length);
};

// Owner-thread byte stream. A negative result uses errno, including EAGAIN for TLS.
class TcpConnection {
    Socket socket_;
    TlsStream tls_;

  public:
    explicit TcpConnection(Socket socket) : socket_(std::move(socket)) {}
    int fd() const { return socket_.fd(); }
    bool initialize(ssl_ctx_st *context = nullptr) { return tls_.attach(fd(), context); }
    bool handshake() { return tls_.handshake(); }
    bool ready() const { return tls_.ready(); }
    bool encrypted() const { return tls_.active(); }
    bool retryReadOnWrite() const { return tls_.retryReadOnWrite(); }
    bool needsWrite(bool pendingOutput) const {
        return tls_.needsWrite() || (pendingOutput && ready() && !tls_.waitingForRead());
    }
    ssize_t read(char *destination, size_t capacity);
    ssize_t write(const char *data, size_t length);
};
} // namespace edgemq
