#include "edgemq/net/poller.hpp"
#include <cerrno>
#include <system_error>
#include <unistd.h>

namespace edgemq {
Poller &reactor() {
    static Poller instance;
    return instance;
}
#ifdef __linux__
Poller::Poller() : fd_(epoll_create1(EPOLL_CLOEXEC)) {
    if (fd_.get() < 0)
        throw std::system_error(errno, std::generic_category(), "epoll_create1");
}
bool Poller::watch(int fd, void *owner, uint32_t flags, bool modify) {
    Event event{};
    event.events = flags;
    event.data.ptr = owner;
    return epoll_ctl(fd_.get(), modify ? EPOLL_CTL_MOD : EPOLL_CTL_ADD, fd, &event) == 0;
}
void Poller::remove(int fd) {
    epoll_ctl(fd_.get(), EPOLL_CTL_DEL, fd, nullptr);
}
int Poller::wait(Event *out, int capacity, int timeout) {
    return epoll_wait(fd_.get(), out, capacity, timeout);
}
#else
Poller::Poller() = default;
bool Poller::watch(int fd, void *owner, uint32_t flags, bool) {
    std::lock_guard lock(mutex_);
    changed_ = true;
    interests_[fd] = {static_cast<int>(flags), {owner}};
    return true;
}
void Poller::remove(int fd) {
    std::lock_guard lock(mutex_);
    if (interests_.erase(fd))
        changed_ = true;
}
int Poller::wait(Event *out, int capacity, int timeout) {
    std::unique_lock lock(mutex_);
    // poll 只更新 revents。监听集合没变时复用本线程上一次的快照。
    if (changed_) {
        owners_.clear();
        pending_.clear();
        for (auto &[fd, event] : interests_) {
            owners_.push_back(event);
            pending_.push_back({fd, static_cast<short>(event.events), 0});
        }
        changed_ = false;
    }
    lock.unlock();
    int ready = poll(pending_.data(), pending_.size(), timeout);
    if (ready <= 0)
        return ready;
    int count = 0;
    for (auto &item : pending_) {
        if (!item.revents)
            continue;
        out[count++] = {item.revents, owners_[&item - pending_.data()].data};
        if (count == capacity)
            break;
    }
    return count;
}
#endif
} // namespace edgemq
