#pragma once
#include "edgemq/clock.hpp"
#include <atomic>
#include <memory>
#include <optional>
#include <string>
namespace edgemq {
struct BrokerState;
class PersistenceService {
    class SnapshotWriter;
    BrokerState &state;
    std::string path_;
    bool enabled_{}, loading_{};
    std::atomic<bool> dirty_{};
    std::optional<TimePoint> lastSnapshot_;
    std::unique_ptr<SnapshotWriter> writer_;

  public:
    explicit PersistenceService(BrokerState &);
    ~PersistenceService();
    void open(const char *path);
    void markDirty();
    void tick(TimePoint now);
    bool dirty() const;
    bool loading() const { return loading_; }
    bool shutdown();
};
} // namespace edgemq
