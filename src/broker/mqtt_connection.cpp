#include "edgemq/broker/mqtt_connection.hpp"
#include "edgemq/broker/codec.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/metrics.hpp"
#include <cerrno>
#include <cstdio>
#include <cstring>
namespace edgemq {
constexpr int MaxReadsPerCall = 4;
bool MqttConnection::onOtherWorker() const {
    return channel_.owner && !channel_.owner->isOwner() && !state_.draining;
}
bool MqttConnection::advanceHandshake() {
    if (!transport_.handshake())
        return false;
    updateInterest();
    return !retired();
}
void MqttConnection::closeAfterFlush() {
    if (closing_)
        return;
    closing_ = true;
    if (flush() < 0 || !pendingOutput())
        state_.connections.retire(this);
    else
        updateInterest();
}
ReadResult MqttConnection::receive() {
    if (!transport_.ready()) {
        if (!advanceHandshake())
            return ReadResult::Error;
        if (!transport_.ready())
            return ReadResult::Ok;
    }

    for (int reads = 0; reads < MaxReadsPerCall; reads++) {
        // 读缓冲末尾没有空间时，先把未消费的前缀搬走；只有搬完仍满才扩容。
        if (!input_.space()) {
            input_.compact();
            if (!input_.space()) {
                // 缓冲里如果已经有一条完整报文，先返回让主循环解析，
                // 不要因为“读得太快”而继续扩容。
                const auto [status, hdr] = edgemq::codec::decode(
                    {reinterpret_cast<const uint8_t *>(input_.data()), input_.size()});
                if (status == edgemq::codec::Status::invalid ||
                    (status == edgemq::codec::Status::ready && hdr.total_len <= input_.size()))
                    return ReadResult::Ok;
                if (!input_.reserveTail(1, state_.config.max_read_buffer))
                    return ReadResult::Limit;
            }
        }

        const auto n = transport_.read(input_.tail(), input_.space());
        if (transport_.encrypted())
            updateInterest();
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                return ReadResult::Ok;
            if (errno == EINTR)
                continue;
            return ReadResult::Error;
        }
        if (!n)
            return ReadResult::Eof;
        input_.commit(n);

        countBytesIn((size_t)n);
    }
    return ReadResult::Ok;
}

void MqttConnection::updateInterest() {
    uint32_t events = Poller::Read;
    if (closing_ && transport_.needsWrite(output_.size()))
        events = 0;
    if (transport_.needsWrite(output_.size()))
        events |= Poller::Write;
    if (events == registeredEvents_ || retired())
        return;
    bool ok = channel_.owner ? channel_.owner->update(*this, events)
                             : state_.poller.watch(fd(), this, events, registeredEvents_ != 0);
    if (!ok) {
        state_.connections.retire(this);
        return;
    }
    registeredEvents_ = events;
}
int MqttConnection::flush() {
    if (retired())
        return -1;
    if (onOtherWorker())
        return -1;
    if (!transport_.ready()) {
        if (!advanceHandshake())
            return -1;
        if (!transport_.ready())
            return 0;
    }

    while (output_.size()) {
        auto n = transport_.write(output_.data(), output_.size());
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                updateInterest();
                return 0;
            }
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (!n)
            return -1;
        output_.consume(n);
        if (channel_.owner)
            queuedBytes_.fetch_sub(n, std::memory_order_relaxed);
        countBytesOut((size_t)n);
    }

    updateInterest(); // 顺便取消 Poller::Write
    return 0;
}

bool MqttConnection::reserveQueuedBytes(size_t n) {
    const size_t limit = state_.config.max_write_buffer;
    auto used = queuedBytes_.load(std::memory_order_relaxed);
    do {
        if (n > limit || used > limit - n)
            return false;
    } while (!queuedBytes_.compare_exchange_weak(used, used + n, std::memory_order_relaxed));
    return true;
}

bool MqttConnection::reserveOutput(size_t n) {
    const size_t limit = state_.config.max_write_buffer;
    if (retired() || n > limit || onOtherWorker())
        return false;
    if (channel_.owner) {
        // Do not let a local delivery overtake already posted messages.
        if (inbox_.pending() && !channel_.owner->collect(*this))
            return false;
        if (!reserveQueuedBytes(n) && (flush() < 0 || !reserveQueuedBytes(n)))
            return false;
        if (output_.reserveTail(n, limit))
            return true;
        queuedBytes_.fetch_sub(n, std::memory_order_relaxed);
        return false;
    }
    if (output_.size() > limit - n && flush() < 0)
        return false;
    return output_.reserveTail(n, limit);
}

int MqttConnection::send(const void *data, size_t n) {
    if (!reserveOutput(n))
        return -1;
    if (n)
        memcpy(output_.tail(), data, n);
    output_.commit(n);
    return flush();
}

} // namespace edgemq
