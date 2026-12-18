#include "edgemq/broker/persistence.hpp"
#include "edgemq/broker/config.hpp"
#include "edgemq/broker/retained.hpp"
#include "edgemq/broker/session.hpp"
#include "edgemq/broker/state.hpp"
#include "edgemq/broker/subscription.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <vector>

namespace edgemq {

namespace {

constexpr std::string_view StateMagic{"MQTTSN1\n"};
constexpr std::uint32_t StateVersion = 2;
constexpr std::size_t MaxBlobLen = 16u * 1024u * 1024u;
constexpr std::uint32_t MaxRecords = 1000000u;
constexpr std::size_t MaxPathLen = 4096;
// 合并窗口：短时间内的多次状态修改只生成一份快照。
constexpr std::chrono::milliseconds PersistenceCoalesce{50};

// ==== 拥有型文件指针 ====
struct FileCloser {
    void operator()(std::FILE *file) const noexcept {
        if (file)
            std::fclose(file);
    }
};
using FilePtr = std::unique_ptr<std::FILE, FileCloser>;

// ==== 序列化（内存） ====
class Writer {
    std::vector<std::uint8_t> bytes_;
    bool ok_{true};

  public:
    bool ok() const { return ok_; }

    void bytes(std::span<const std::uint8_t> data) {
        if (!ok_)
            return;
        bytes_.insert(bytes_.end(), data.begin(), data.end());
    }
    void u8(std::uint8_t value) {
        if (ok_)
            bytes_.push_back(value);
    }
    void u16(std::uint16_t value) {
        if (!ok_)
            return;
        bytes_.push_back(static_cast<std::uint8_t>(value >> 8));
        bytes_.push_back(static_cast<std::uint8_t>(value & 0xff));
    }
    void u32(std::uint32_t value) {
        if (!ok_)
            return;
        for (int shift = 24; shift >= 0; shift -= 8)
            bytes_.push_back(static_cast<std::uint8_t>(value >> shift));
    }
    void u64(std::uint64_t value) {
        if (!ok_)
            return;
        for (int shift = 56; shift >= 0; shift -= 8)
            bytes_.push_back(static_cast<std::uint8_t>(value >> shift));
    }
    void blob(std::string_view data) {
        blob(std::span<const std::uint8_t>{reinterpret_cast<const std::uint8_t *>(data.data()),
                                           data.size()});
    }
    void blob(std::span<const std::uint8_t> data) {
        if (!ok_)
            return;
        if (data.size() > MaxBlobLen) {
            ok_ = false;
            return;
        }
        u32(static_cast<std::uint32_t>(data.size()));
        bytes(data);
    }
    std::vector<std::uint8_t> take() { return std::move(bytes_); }
};

// ==== 反序列化 ====
bool readExact(std::FILE *file, void *dst, std::size_t n) {
    return n == 0 || std::fread(dst, 1, n, file) == n;
}

std::optional<std::uint8_t> readU8(std::FILE *file) {
    const int c = std::fgetc(file);
    if (c == EOF)
        return std::nullopt;
    return static_cast<std::uint8_t>(c);
}

std::optional<std::uint16_t> readU16(std::FILE *file) {
    std::uint8_t b[2];
    if (!readExact(file, b, sizeof b))
        return std::nullopt;
    return static_cast<std::uint16_t>((b[0] << 8) | b[1]);
}

std::optional<std::uint32_t> readU32(std::FILE *file) {
    std::uint8_t b[4];
    if (!readExact(file, b, sizeof b))
        return std::nullopt;
    return (static_cast<std::uint32_t>(b[0]) << 24) | (static_cast<std::uint32_t>(b[1]) << 16) |
           (static_cast<std::uint32_t>(b[2]) << 8) | static_cast<std::uint32_t>(b[3]);
}

std::optional<std::uint64_t> readU64(std::FILE *file) {
    std::uint8_t b[8];
    if (!readExact(file, b, sizeof b))
        return std::nullopt;
    std::uint64_t value = 0;
    for (std::uint8_t byte : b)
        value = (value << 8) | byte;
    return value;
}

std::optional<std::vector<std::uint8_t>> readBlob(std::FILE *file) {
    auto len = readU32(file);
    if (!len || *len > MaxBlobLen)
        return std::nullopt;
    try {
        std::vector<std::uint8_t> data(*len);
        if (*len && !readExact(file, data.data(), *len))
            return std::nullopt;
        return data;
    } catch (const std::bad_alloc &) {
        return std::nullopt;
    }
}

std::optional<std::string> readString(std::FILE *file, std::size_t capacity) {
    auto data = readBlob(file);
    if (!data || data->size() >= capacity)
        return std::nullopt;
    if (!data->empty() && std::memchr(data->data(), '\0', data->size()) != nullptr)
        return std::nullopt;
    return std::string(data->begin(), data->end());
}

std::string_view viewOf(const std::vector<std::uint8_t> &bytes) {
    if (bytes.empty())
        return {};
    return {reinterpret_cast<const char *>(bytes.data()), bytes.size()};
}

std::span<const std::uint8_t> spanOf(const std::vector<std::uint8_t> &bytes) {
    return {bytes.data(), bytes.size()};
}

// ==== 保存 ====

void saveRetained(BrokerState &state, Writer &out) {
    out.u32(static_cast<std::uint32_t>(state.retained.count()));
    for (const auto &m : state.retained.messages()) {
        out.blob(m.topic);
        out.blob(m.payload);
        out.u8(wireValue(m.qos));
    }
}

void saveSessions(BrokerState &state, Writer &out) {
    out.u32(static_cast<std::uint32_t>(state.sessions.persistentCount()));

    for (const auto &[client_id, session] : state.sessions) {
        (void)client_id;
        Session *s = session.get();
        if (s->clean())
            continue;

        const auto offline_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    s->offlineSince().time_since_epoch())
                                    .count();
        out.blob(std::string_view(s->clientId()));
        out.u16(s->keepAlive());
        out.u16(s->nextPacketId());
        out.u64(static_cast<std::uint64_t>(offline_ms));

        out.u32(static_cast<std::uint32_t>(s->subscriptionCount()));
        for (const Subscription *sub = s->firstSubscription(); sub; sub = sub->nextInSession) {
            out.blob(std::string_view(sub->topicFilter));
            out.u8(wireValue(sub->qos));
        }

        out.u32(static_cast<std::uint32_t>(s->pendingDeliveries().size()));
        for (const auto &e : s->pendingDeliveries()) {
            out.u16(e.packet_id);
            out.u8(wireValue(e.qos));
            out.u8(static_cast<std::uint8_t>(e.state));
            out.u8(e.retain ? 1 : 0);
            out.blob(e.topic);
            out.blob(e.payload);
        }

        out.u32(static_cast<std::uint32_t>(s->queuedMessages().size()));
        for (const auto &q : s->queuedMessages()) {
            out.blob(q.topic);
            out.blob(q.payload);
            out.u8(wireValue(q.qos));
            out.u8(q.retain ? 1 : 0);
        }

        out.u32(static_cast<std::uint32_t>(s->incomingPackets().size()));
        for (const auto &in : s->incomingPackets()) {
            out.u16(in.packet_id);
            out.u8(in.retain ? 1 : 0);
            out.blob(in.topic);
            out.blob(in.payload);
        }
    }
}

// 把当前状态序列化到一块连续内存。这个函数只在主线程调用，
// 因此读取 session/trie 时不需要额外加锁；后台线程只接触这块
// 已经构建完成的只读快照。
std::optional<std::vector<std::uint8_t>> buildSnapshot(BrokerState &state) noexcept try {
    Writer out;
    out.bytes({reinterpret_cast<const std::uint8_t *>(StateMagic.data()), StateMagic.size()});
    out.u32(StateVersion);
    saveRetained(state, out);
    saveSessions(state, out);
    if (!out.ok())
        return std::nullopt;
    return out.take();
} catch (const std::bad_alloc &) {
    return std::nullopt;
}

// 原子写入一块已经序列化好的状态。只做磁盘 I/O，不读取全局状态，
// 因此可以被后台线程安全调用。
int writeSnapshotFile(const std::string &path_, const std::vector<std::uint8_t> &data) noexcept {
    try {
        const std::string tmp = path_ + ".tmp";
        FilePtr file(std::fopen(tmp.c_str(), "wb"));
        if (!file) {
            perror("open state tmp");
            return -1;
        }

        bool ok =
            data.empty() || std::fwrite(data.data(), 1, data.size(), file.get()) == data.size();
        if (ok && std::fflush(file.get()) != 0)
            ok = false;
        if (ok && ::fsync(fileno(file.get())) != 0)
            ok = false;
        // 写路径必须显式检查 fclose 返回值，不能只依赖 RAII 析构。
        if (std::fclose(file.release()) != 0)
            ok = false;

        if (!ok) {
            fprintf(stderr, "failed to write state file '%s'\n", path_.c_str());
            ::unlink(tmp.c_str());
            return -1;
        }
        if (std::rename(tmp.c_str(), path_.c_str()) < 0) {
            perror("rename state");
            ::unlink(tmp.c_str());
            return -1;
        }
        return 0;
    } catch (const std::exception &error) {
        fprintf(stderr, "failed to write state file '%s': %s\n", path_.c_str(), error.what());
        return -1;
    } catch (...) {
        fprintf(stderr, "failed to write state file '%s': unknown exception\n", path_.c_str());
        return -1;
    }
}

bool persistenceWriteNow(BrokerState &state, const std::string &path_) {
    auto snapshot = buildSnapshot(state);
    if (!snapshot) {
        fprintf(stderr, "failed to serialize state\n");
        return false;
    }
    return writeSnapshotFile(path_, *snapshot) == 0;
}

} // 匿名命名空间

// 主线程在路由写锁下生成完整快照。后台线程只写序列化后的字节，无需遍历正在变化的会话。
class PersistenceService::SnapshotWriter {
    const std::string &path_;
    std::atomic<bool> &dirty_;

  public:
    explicit SnapshotWriter(PersistenceService &service)
        : path_(service.path_), dirty_(service.changes_.dirty_) {}

  private:
    std::mutex mutex_;
    std::condition_variable_any ready_;
    std::vector<std::uint8_t> pending_;
    bool has_pending_ = false;
    std::atomic<bool> failed_{false};
    BrokerState *state_ = nullptr;
    std::jthread worker_;

    void fail(const char *reason) noexcept {
        fprintf(stderr, "persistence writer failed: %s\n", reason);
        failed_ = true;
        dirty_ = true;
        if (state_)
            state_->runtime.failed = true;
    }

    void run(std::stop_token stop) noexcept {
        try {
            for (;;) {
                std::unique_lock lock(mutex_);
                ready_.wait(lock, stop, [this] { return has_pending_; });
                if (!has_pending_)
                    return;
                auto data = std::move(pending_);
                pending_.clear();
                has_pending_ = false;
                lock.unlock();
                if (writeSnapshotFile(path_, data) < 0)
                    dirty_ = true;
            }
        } catch (const std::exception &error) {
            fail(error.what());
        } catch (...) {
            fail("unknown exception");
        }
    }

  public:
    void start(BrokerState &state) {
        state_ = &state;
        failed_ = false;
        try {
            worker_ = std::jthread([this](std::stop_token stop) { run(std::move(stop)); });
        } catch (const std::system_error &e) {
            fprintf(stderr, "Synchronous persistence: %s\n", e.what());
        }
    }

    void submit(std::vector<std::uint8_t> snapshot) {
        if (failed_.load() || !worker_.joinable()) {
            if (writeSnapshotFile(path_, snapshot) < 0)
                dirty_ = true;
            return;
        }
        {
            std::lock_guard lock(mutex_);
            // 快照包含全部持久状态，新快照可直接覆盖尚未开始写入的旧快照。
            // 正在写入的数据已移到写入线程的局部变量中，不受覆盖影响。
            pending_ = std::move(snapshot);
            has_pending_ = true;
        }
        ready_.notify_one();
    }

    void stop() {
        if (!worker_.joinable())
            return;
        worker_.request_stop();
        ready_.notify_all();
        worker_.join();
        std::lock_guard lock(mutex_);
        pending_.clear();
        has_pending_ = false;
    }

    ~SnapshotWriter() { stop(); }
};
PersistenceService::PersistenceService(BrokerState &owner)
    : state(owner), writer_(std::make_unique<SnapshotWriter>(*this)) {
}
PersistenceService::~PersistenceService() = default;
namespace {

// ==== 加载 ====

bool loadRetained(BrokerState &state, std::FILE *file) {
    auto count = readU32(file);
    if (!count || *count > MaxRecords)
        return false;

    for (std::uint32_t i = 0; i < *count; i++) {
        auto topic = readBlob(file);
        auto payload = readBlob(file);
        auto qos = readU8(file);
        if (!topic || !payload || !qos || !validQoS(*qos))
            return false;
        if (state.retained.store(viewOf(*topic), spanOf(*payload), qosFromWire(*qos)) < 0)
            return false;
    }
    return true;
}

bool loadSessions(BrokerState &state, std::FILE *file, std::uint32_t version) {
    auto count = readU32(file);
    if (!count || *count > MaxRecords)
        return false;

    for (std::uint32_t i = 0; i < *count; i++) {
        auto client_id = readString(file, MaxClientIdLen);
        auto keep_alive = readU16(file);
        auto next_packet_id = readU16(file);
        if (!client_id || !keep_alive || !next_packet_id)
            return false;
        std::uint64_t offline_since_ms = 0;
        if (version >= 2) {
            auto value = readU64(file);
            if (!value)
                return false;
            offline_since_ms = *value;
        }

        Session *s = state.sessions.create(*client_id, false, *keep_alive);
        if (!s)
            return false;
        s->restorePacketId(*next_packet_id);
        // 旧格式没有这个字段；保存时在线（0）的会话重启后从当前时刻开始计时。
        s->restoreOfflineSince(
            offline_since_ms ? edgemq::WallTimePoint{std::chrono::milliseconds{offline_since_ms}}
                             : edgemq::WallClock::now());

        auto sub_count = readU32(file);
        if (!sub_count || *sub_count > MaxRecords)
            return false;
        for (std::uint32_t j = 0; j < *sub_count; j++) {
            auto filter = readString(file, MaxFilterLen);
            auto qos = readU8(file);
            if (!filter || !qos || !validQoS(*qos))
                return false;
            if (state.subscriptions.add(s, *filter, qosFromWire(*qos)) < 0)
                return false;
        }

        auto inflight_count = readU32(file);
        if (!inflight_count || *inflight_count > MaxInflight)
            return false;
        for (std::uint32_t j = 0; j < *inflight_count; j++) {
            auto packet_id = readU16(file);
            auto qos = readU8(file);
            auto state = readU8(file);
            auto retain = readU8(file);
            auto topic = readBlob(file);
            auto payload = readBlob(file);
            if (!packet_id || !qos || !state || !retain || !topic || !payload)
                return false;

            const bool state_ok =
                (*qos == 1 && *state == static_cast<std::uint8_t>(InflightState::WaitPubAck)) ||
                (*qos == 2 && (*state == static_cast<std::uint8_t>(InflightState::WaitPubRec) ||
                               *state == static_cast<std::uint8_t>(InflightState::WaitPubComp)));
            if (*packet_id == 0 || !state_ok)
                return false;

            InflightEntry *e = s->addInflight(*packet_id, qosFromWire(*qos), *retain != 0,
                                              viewOf(*topic), spanOf(*payload));
            if (!e)
                return false;
            e->state = static_cast<InflightState>(*state);
        }

        auto queue_count = readU32(file);
        if (!queue_count || *queue_count > MaxQueuedMessages)
            return false;
        for (std::uint32_t j = 0; j < *queue_count; j++) {
            auto topic = readBlob(file);
            auto payload = readBlob(file);
            auto qos = readU8(file);
            auto retain = readU8(file);
            if (!topic || !payload || !qos || !retain || *qos < 1 || *qos > 2)
                return false;
            if (s->enqueue(viewOf(*topic), spanOf(*payload), qosFromWire(*qos), *retain != 0) < 0)
                return false;
        }

        auto incoming_count = readU32(file);
        if (!incoming_count || *incoming_count > MaxIncomingQoS2)
            return false;
        for (std::uint32_t j = 0; j < *incoming_count; j++) {
            auto packet_id = readU16(file);
            auto retain = readU8(file);
            auto topic = readBlob(file);
            auto payload = readBlob(file);
            if (!packet_id || !retain || !topic || !payload || *packet_id == 0)
                return false;

            IncomingQoS2Entry *in =
                s->addIncoming(*packet_id, *retain != 0, viewOf(*topic), spanOf(*payload));
            if (!in)
                return false;
        }
    }
    return true;
}

bool loadState(BrokerState &state, std::FILE *file) {
    char magic[8];
    if (!readExact(file, magic, sizeof magic) ||
        std::memcmp(magic, StateMagic.data(), sizeof magic) != 0)
        return false;
    auto version = readU32(file);
    if (!version || (*version != 1 && *version != StateVersion))
        return false;
    return loadRetained(state, file) && loadSessions(state, file, *version);
}

} // 匿名命名空间

bool PersistenceService::dirty() const {
    return changes_.enabled_ && !changes_.loading_ && changes_.dirty_.load();
}

// 主循环定期调用：合并短时间内的多次修改，生成一份快照并交给
// 后台线程。序列化仍在主线程完成，保证读到的是一致状态；fsync
// 和文件写入不在主线程执行。
void PersistenceService::tick(edgemq::TimePoint now) {
    if (!dirty())
        return;
    if (lastSnapshot_ && now - *lastSnapshot_ < PersistenceCoalesce)
        return;

    auto snapshot = buildSnapshot(state);
    if (!snapshot) {
        fprintf(stderr, "failed to serialize state\n");
        return;
    }
    lastSnapshot_ = now;
    changes_.dirty_ = false;
    writer_->submit(std::move(*snapshot));
}

// 停止后台线程，并同步写入最终状态。只在 Broker 正常退出时调用。
bool PersistenceService::shutdown() {
    if (!changes_.enabled_)
        return true;

    writer_->stop();
    // 后台线程已经停止，主线程直接写最后一份完整状态。
    const bool ok = persistenceWriteNow(state, path_);
    changes_.dirty_ = !ok;
    return ok;
}

void PersistenceService::open(const char *path) {
    writer_->stop();
    changes_.enabled_ = false;
    changes_.loading_ = false;
    path_.clear();
    changes_.dirty_ = false;
    lastSnapshot_.reset();

    if (!path || !*path)
        return;
    if (std::strlen(path) >= MaxPathLen - 5) {
        fprintf(stderr, "state path too long, persistence disabled\n");
        return;
    }
    path_ = path;
    changes_.enabled_ = true;
    changes_.loading_ = true;

    FilePtr file(std::fopen(path_.c_str(), "rb"));
    if (!file) {
        changes_.loading_ = false;
        if (errno != ENOENT)
            perror("open state");
    } else {
        bool loaded = false;
        try {
            loaded = loadState(state, file.get());
        } catch (const std::bad_alloc &) {
            loaded = false;
        }
        file.reset();

        if (!loaded) {
            fprintf(stderr, "state file '%s' is corrupt, starting empty\n", path_.c_str());
            state.sessions.clear();
            state.retained.clear();
            changes_.loading_ = false;
            // 启动后台线程前先写回一个合法的空状态。
            persistenceWriteNow(state, path_);
        } else {
            changes_.loading_ = false;
        }
    }

    writer_->start(state);
}

} // edgemq 命名空间
