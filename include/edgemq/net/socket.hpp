#pragma once

#include "edgemq/net/unique_fd.hpp"
#include <cstdint>
#include <netinet/in.h>

namespace edgemq {

// Owns an IPv4 TCP socket. -1 means empty. Movement follows UniqueFd (Rule of Zero).
class Socket {
  public:
    explicit Socket(int fd = -1) noexcept : fd_(fd) {}

    static Socket createTcp();
    void bind(std::uint16_t port) const;
    void listen(int backlog = 128) const;
    Socket accept(sockaddr_in *peer = nullptr) const;
    void setNonBlocking(bool enabled) const;
    void setReuseAddr(bool enabled) const;

    [[nodiscard]] int fd() const noexcept { return fd_.get(); }

  private:
    UniqueFd fd_;
};

} // namespace edgemq
