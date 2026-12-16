#include "edgemq/net/socket.hpp"
#include <fcntl.h>
#include <sys/socket.h>
#include <system_error>

namespace edgemq {
namespace {
int checked(int result, const char *operation) {
    if (result < 0)
        throw std::system_error(errno, std::generic_category(), operation);
    return result;
}
} // namespace

Socket Socket::createTcp() {
    Socket s(checked(::socket(AF_INET, SOCK_STREAM, 0), "socket"));
    checked(fcntl(s.fd(), F_SETFD, FD_CLOEXEC), "FD_CLOEXEC");
    return s;
}

void Socket::bind(std::uint16_t port) const {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    checked(::bind(fd_.get(), reinterpret_cast<sockaddr *>(&addr), sizeof(addr)), "bind");
}

void Socket::listen(int backlog) const {
    checked(::listen(fd_.get(), backlog), "listen");
}

Socket Socket::accept(sockaddr_in *peer) const {
    socklen_t len = sizeof(sockaddr_in);
    int fd = ::accept(fd_.get(), reinterpret_cast<sockaddr *>(peer), peer ? &len : nullptr);
    if (fd < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        return Socket(-1);
    Socket client(checked(fd, "accept"));
    checked(fcntl(fd, F_SETFD, FD_CLOEXEC), "FD_CLOEXEC");
    return client;
}

void Socket::setNonBlocking(bool enabled) const {
    int flags = checked(fcntl(fd_.get(), F_GETFL), "F_GETFL");
    checked(fcntl(fd_.get(), F_SETFL, enabled ? flags | O_NONBLOCK : flags & ~O_NONBLOCK),
            "F_SETFL");
}

void Socket::setReuseAddr(bool enabled) const {
    int value = enabled;
    checked(setsockopt(fd_.get(), SOL_SOCKET, SO_REUSEADDR, &value, sizeof(value)), "SO_REUSEADDR");
}
} // namespace edgemq
