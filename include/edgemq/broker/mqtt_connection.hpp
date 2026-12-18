#pragma once
#include "edgemq/broker/broker_worker.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/net/buffer.hpp"
#include "edgemq/net/tcp_connection.hpp"
#include <atomic>
#include <chrono>
#include <memory>
#include <utility>

namespace edgemq {
struct BrokerState;
inline constexpr std::size_t MaxUsernameLen = 128;
struct WillMessage : StoredMessage {
    QoS qos{};
    bool retain{};
};
enum class ReadResult : std::uint8_t { Ok, Eof, Error, Limit };

class MqttContext {
    friend class MqttConnection;
    TimePoint lastCompletePacket_{SteadyClock::now()};
    Session *boundSession_{};
    bool accepted_{};

  public:
    Session *session() const { return boundSession_; }
    bool connected() const { return accepted_; }

  private:
    friend class Session;
    void bindSession(Session &session) {
        boundSession_ = &session;
        accepted_ = true;
    }
    void detachSession() {
        boundSession_ = nullptr;
        accepted_ = false;
    }
    // 接管时只解除旧连接与会话的绑定，保留已接受标志，以便关闭旧连接时仍能发布遗嘱。
    Session *releaseSessionForClose() { return std::exchange(boundSession_, nullptr); }

  public:
    TimePoint lastPacketTime() const { return lastCompletePacket_; }

    char authenticatedUser[MaxUsernameLen]{};
    WillMessage will;
    std::uint16_t keepAliveSeconds{};

    bool keepAliveExpired(TimePoint now) const {
        return accepted_ && keepAliveSeconds &&
               now - lastCompletePacket_ >= std::chrono::milliseconds(1500) * keepAliveSeconds;
    }
};

// 投递方持有工作线程的收件箱锁。所属线程可直接调用 pending() 判断是否有数据。
class ConnectionInbox {
    Buffer queuedFrames_;
    // 提前取走数据后，通道 ID 可能还在待处理队列里。此时有排队记录，但没有待取数据。
    std::atomic<bool> hasFrames_{};
    bool scheduled_{}; // 只有消费对应的队列记录时才清除，防止同一通道重复入队。

  public:
    bool pending() const { return hasFrames_.load(std::memory_order_acquire); }
    bool scheduled() const { return scheduled_; }
    bool reserve(size_t bytes, size_t limit) { return queuedFrames_.reserveTail(bytes, limit); }
    void append(BrokerWorker::Parts parts);
    bool drain(Buffer &output, size_t limit, bool dequeue);
};

class MqttConnection {
    friend class ConnectionManager;
    friend class BrokerWorker;
    BrokerState &state_;
    explicit MqttConnection(BrokerState &state, Socket socket)
        : state_(state), transport_(std::move(socket)) {}
    TcpConnection transport_;
    WorkerChannel channel_;
    Buffer input_, output_;
    ConnectionInbox inbox_;
    // 发送额度覆盖三个位置的字节，分别是批次暂存区、跨线程收件箱和连接输出缓冲区。
    std::atomic<size_t> queuedBytes_{};
    std::uint32_t registeredEvents_{};
    // closing_ 允许发完剩余响应，retired_ 表示停止分发事件、等待统一回收。
    std::atomic<bool> retired_{};
    bool closing_{};
    struct RegistryLinks {
        MqttConnection *previous{}, *nextRetired{};
        std::unique_ptr<MqttConnection> next;
    } links_;
    MqttConnection *nextFlush_{};
    bool flushScheduled_{};
    bool advanceHandshake();
    MqttContext protocol_;

  public:
    BrokerState &broker() const { return state_; }
    MqttContext &protocol() { return protocol_; }
    int fd() const { return transport_.fd(); }
    WorkerChannel channel() const { return channel_; }
    bool retired() const { return retired_.load(); }
    bool closing() const { return closing_; }
    bool retryReadOnWrite() const { return transport_.retryReadOnWrite(); }
    bool onOtherWorker() const;
    void closeAfterFlush();
    void updateInterest();
    void scheduleFlush(MqttConnection *&head) {
        if (flushScheduled_)
            return;
        flushScheduled_ = true;
        nextFlush_ = head;
        head = this;
    }
    MqttConnection *takeNextFlush() {
        flushScheduled_ = false;
        return std::exchange(nextFlush_, nullptr);
    }
    bool reserveQueuedBytes(size_t bytes);
    ReadResult receive();
    int flush();
    int send(const void *data, size_t bytes);
    size_t pendingOutput() const { return output_.size(); }
    const Buffer &input() const { return input_; }
    void consumePacket(size_t length, TimePoint now) {
        input_.consume(length);
        protocol_.lastCompletePacket_ = now;
    }
    bool reserveOutput(size_t bytes);
    char *outputTail() { return output_.tail(); }
    void commitOutput(size_t bytes) { output_.commit(bytes); }
};
} // edgemq 命名空间
