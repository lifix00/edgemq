#pragma once

#include "edgemq/net/unique_fd.hpp"
#include <cstdint>
#include <netinet/in.h>

namespace edgemq {

// 独占一个 IPv4 TCP 套接字，-1 表示空。成员 UniqueFd 负责移动时转移所有权。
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

} // edgemq 命名空间
