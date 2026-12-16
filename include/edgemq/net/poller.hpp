#pragma once
#include "edgemq/net/unique_fd.hpp"
#include <cstdint>
#ifdef __linux__
#include <sys/epoll.h>
#else
#include <mutex>
#include <poll.h>
#include <unordered_map>
#include <vector>
#endif

namespace edgemq {
class Poller {
  public:
#ifdef __linux__
    using Event = epoll_event;
    static constexpr auto Read = EPOLLIN, Write = EPOLLOUT, Error = EPOLLERR, Hangup = EPOLLHUP;
#else
    struct Event {
        int events;
        struct {
            void *ptr;
        } data;
    };
    static constexpr int Read = POLLIN, Write = POLLOUT, Error = POLLERR, Hangup = POLLHUP;
#endif
    Poller();
    bool watch(int fd, void *owner, uint32_t flags, bool modify = false);
    void remove(int fd);
    int wait(Event *out, int capacity, int timeout);

  private:
#ifdef __linux__
    UniqueFd fd_;
#else
    std::unordered_map<int, Event> interests_;
    std::mutex mutex_;
    bool changed_{true};
    std::vector<Event> owners_;
    std::vector<pollfd> pending_;
#endif
};
Poller &reactor();
} // namespace edgemq
