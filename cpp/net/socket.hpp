#pragma once

#include <unistd.h>
#include <cstdint>
#include <netinet/in.h>
#include <utility>

namespace edgemq {

// Takes exclusive ownership of an open descriptor. -1 means empty.
class Socket {
public:
    static Socket createTcp();
    void bind(std::uint16_t port) const;
    void listen(int backlog = 128) const;
    Socket accept(sockaddr_in *peer = nullptr) const;
    void setNonBlocking(bool enabled) const;
    void setReuseAddr(bool enabled) const;
    explicit Socket(int fd) noexcept : fd_(fd) {}

    ~Socket() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;

    Socket(Socket&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

    Socket& operator=(Socket&& other) noexcept {
        Socket incoming(std::move(other));
        std::swap(fd_, incoming.fd_);
        return *this;
    }

    [[nodiscard]] int fd() const noexcept { return fd_; }

private:
    int fd_;
};

} // namespace edgemq
