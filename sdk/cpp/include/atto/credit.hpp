#pragma once
#include <cstdint>
#include <limits>

namespace atto {
// Single-owner cumulative byte-credit window; no concurrent access.
class Credit {
    const std::uint64_t window_;
    std::uint64_t sent_ = 0, acked_ = 0;
    bool closed_ = false;
public:
    explicit Credit(std::uint64_t window) : window_(window) {}
    bool reserve(std::uint64_t n) {
        if (closed_ || n == 0 || n > window_ - outstanding()
            || n > std::numeric_limits<std::uint64_t>::max() - sent_) return false;
        sent_ += n;
        return true;
    }
    bool ack(std::uint64_t offset) {
        if (closed_ || offset < acked_ || offset > sent_) return false;
        acked_ = offset;
        return true;
    }
    void close() { closed_ = true; }
    std::uint64_t outstanding() const { return sent_ - acked_; }
};
}
