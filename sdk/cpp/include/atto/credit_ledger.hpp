#pragma once
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

namespace atto {
// Host-only, single serialized owner. Handles are not wire credentials.
// Closing retains the slot and outstanding charge until trusted disposal.
class CreditLedger final {
public:
    enum class Direction : unsigned { Forward, Reverse };
private:
    using U = std::uint64_t;
    using Key = std::pair<Direction, U>;
    struct Token {};
public:
    class Handle {
        friend class CreditLedger;
        Key key_;
        std::weak_ptr<const Token> token_;
        Handle(Key key, const std::shared_ptr<const Token>& token) : key_(key), token_(token) {}
    public:
        Handle(const Handle&) = default;
        Handle& operator=(const Handle&) = default;
    };
private:
    struct Stream {
        std::shared_ptr<const Token> token;
        U window, sent = 0, acked = 0;
        bool closing = false;
        std::size_t pins = 0;
        U outstanding() const { return sent - acked; }
    };
    std::map<Key, Stream> streams_;
    struct Receipt { Handle handle; U bytes; };
    std::map<U, Receipt> pins_;
    U physical_bytes_ = 0;
    U next_pin_ = 0;
    const std::size_t max_streams_;
    const U max_bytes_;
    U used_ = 0;
    bool poisoned_ = false;
    Stream* resolve(const Handle& h) {
        const auto i = streams_.find(h.key_);
        if (i == streams_.end() || i->second.token != h.token_.lock()) return nullptr;
        return &i->second;
    }
public:
    class Pin {
        friend class CreditLedger;
        Handle handle_;
        U id_;
        Pin(const Handle& h, U id) : handle_(h), id_(id) {}
    public:
        Pin(const Pin&) = default;
        Pin& operator=(const Pin&) = default;
    };
    static constexpr std::size_t max_physical_pins = 65536;
    static constexpr U max_common_budget = std::numeric_limits<U>::max() >> 1;
    CreditLedger(std::size_t max_streams, U max_bytes) : max_streams_(max_streams), max_bytes_(max_bytes) {
        if (max_streams == 0 || max_streams > 65536 || max_bytes > max_common_budget)
            throw std::invalid_argument("credit limits");
    }
    CreditLedger(const CreditLedger&) = delete;
    CreditLedger& operator=(const CreditLedger&) = delete;
    CreditLedger(CreditLedger&&) = delete;
    CreditLedger& operator=(CreditLedger&&) = delete;
    std::optional<Handle> open(Direction d, U id, U window) {
        const Key key{d,id};
        if (poisoned_ || (d != Direction::Forward && d != Direction::Reverse) || id == 0 || window > max_bytes_
                || streams_.size() >= max_streams_ || streams_.contains(key)) return std::nullopt;
        auto token = std::make_shared<const Token>();
        streams_.emplace(key, Stream{token, window});
        return Handle(key, token);
    }
    bool reserve(const Handle& h, U n) {
        auto* s = resolve(h);
        if (!s || poisoned_ || s->closing || n == 0 || n > s->window - s->outstanding()
                || n > max_bytes_ - used_ || n > std::numeric_limits<U>::max() - s->sent) return false;
        s->sent += n; used_ += n; return true;
    }
    bool ack(const Handle& h, U offset) {
        auto* s = resolve(h);
        if (!s || poisoned_ || s->closing || offset < s->acked || offset > s->sent) return false;
        used_ -= offset - s->acked; s->acked = offset; return true;
    }
    bool begin_close(const Handle& h) {
        auto* s = resolve(h);
        if (!s) return false;
        s->closing = true; return true;
    }
    std::optional<Pin> pin_physical(const Handle& h) {
        auto* s = resolve(h);
        if (!s || poisoned_ || s->closing || pins_.size() >= max_physical_pins || next_pin_ == std::numeric_limits<U>::max()) return std::nullopt;
        const U id = next_pin_ + 1;
        pins_.emplace(id, Receipt{h, 0});
        next_pin_ = id; ++s->pins;
        return Pin(h, id);
    }
    // Atomic under the serialized owner; no dispatch on failure. Allocation
    // of the receipt precedes arithmetic mutation (strong exception guarantee).
    std::optional<Pin> admit_send(const Handle& h, U n) {
        auto* s = resolve(h);
        if (!s || poisoned_ || s->closing || n == 0 || n > s->window - s->outstanding()
                || n > max_bytes_ - used_ || n > max_bytes_ - physical_bytes_ || n > std::numeric_limits<U>::max() - s->sent
                || pins_.size() >= max_physical_pins || next_pin_ == std::numeric_limits<U>::max()) return std::nullopt;
        const U id = next_pin_ + 1;
        pins_.emplace(id, Receipt{h, n});
        next_pin_ = id; ++s->pins;
        s->sent += n; used_ += n; physical_bytes_ += n;
        return Pin(h, id);
    }
    bool settle_physical(const Pin& p) {
        auto* s = resolve(p.handle_);
        auto i = pins_.find(p.id_);
        if (!s || i == pins_.end() || resolve(i->second.handle) != s || i->second.bytes != 0) return false;
        pins_.erase(i); --s->pins; return true;
    }
    // Trusted callback after the buffer is no longer physically retained.
    bool finish_send(const Pin& p, U written, bool success) {
        auto* s = resolve(p.handle_);
        auto i = pins_.find(p.id_);
        if (!s || i == pins_.end() || resolve(i->second.handle) != s || i->second.bytes == 0
                || written > i->second.bytes || (success && written != i->second.bytes)) return false;
        if (!success) s->closing = true;
        physical_bytes_ -= i->second.bytes;
        pins_.erase(i); --s->pins; return true;
    }
    // Terminal fencing does not release any charges.
    void poison_session() { poisoned_ = true; }
    bool is_poisoned() const { return poisoned_; }
    bool finish_framed_send(const Pin& p, U written, bool success) {
        if (!finish_send(p, written, success)) return false;
        if (!success) poison_session();
        return true;
    }
    U physical_bytes() const { return physical_bytes_; }
    // Trusted transport owner calls this only after actual disposal.
    bool retire_after_disposal(const Handle& h) {
        auto* s = resolve(h);
        if (!s || (!s->closing && !poisoned_) || s->pins != 0) return false;
        used_ -= s->outstanding(); streams_.erase(h.key_); return true;
    }
    U outstanding() const { return used_; }
    std::size_t size() const { return streams_.size(); }
};
}
