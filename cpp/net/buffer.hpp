#pragma once
#include <algorithm>
#include <cassert>
#include <cstring>
#include <vector>

namespace edgemq {
class Buffer {
    std::vector<char> bytes_;
    size_t begin_{}, end_{};
public:
    size_t size() const { return end_ - begin_; }
    size_t space() const { return bytes_.size() - end_; }
    const char* data() const { return bytes_.data() + begin_; }
    char* tail() { return bytes_.data() + end_; }
    void commit(size_t n) { assert(n <= space()); end_ += n; }
    void consume(size_t n) {
        assert(n <= size());
        begin_ += n;
        if (begin_ == end_) begin_ = end_ = 0;
    }
    void compact() {
        if (!begin_) return;
        std::memmove(bytes_.data(), data(), size());
        end_ -= begin_;
        begin_ = 0;
    }
    bool reserveTail(size_t extra, size_t limit) {
        if (size() > limit || extra > limit - size()) return false;
        if (space() >= extra) return true;
        compact();
        if (space() >= extra) return true;
        auto cap = bytes_.size();
        const auto target = std::max(end_ + extra, cap > limit / 2 ? limit : cap * 2);
        if (target > bytes_.max_size()) return false;
        try { bytes_.resize(target); }
        catch (const std::bad_alloc&) { return false; }
        return true;
    }
    bool append(const void* src, size_t n, size_t limit) {
        if (!reserveTail(n, limit)) return false;
        if (n) std::memcpy(tail(), src, n);
        commit(n);
        return true;
    }
};
}
