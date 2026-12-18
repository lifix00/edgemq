#pragma once
#include "edgemq/clock.hpp"
#include <atomic>
#include <memory>
#include <optional>
#include <string>
namespace edgemq {
struct BrokerState;
// 业务模块只需判断是否正在恢复快照，以及标记哪些修改需要在下次快照中保存。
class PersistenceChanges {
    friend class PersistenceService;
    bool enabled_{}, loading_{};
    std::atomic<bool> dirty_{};

  public:
    bool loading() const { return loading_; }
    void markDirty() {
        if (enabled_ && !loading_)
            dirty_ = true;
    }
};

class PersistenceService {
    class SnapshotWriter;
    BrokerState &state;
    std::string path_;
    PersistenceChanges changes_;
    std::optional<TimePoint> lastSnapshot_;
    std::unique_ptr<SnapshotWriter> writer_;

  public:
    explicit PersistenceService(BrokerState &);
    ~PersistenceService();
    void open(const char *path);
    PersistenceChanges &changes() { return changes_; }
    void tick(TimePoint now);
    bool dirty() const;
    bool shutdown();
};
} // edgemq 命名空间
