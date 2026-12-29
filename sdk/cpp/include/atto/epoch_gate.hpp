#pragma once
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

namespace atto {
// Trusted process-local barrier for one scope. No remote authentication or
// durable fencing is supplied by this class. Hold permits through completion.
class PublicationGate {
    struct Token { const std::int64_t next; };
    struct State {
        std::mutex mu;
        std::int64_t epoch;
        const int capacity;
        int active=0;
        std::shared_ptr<const Token> pending;
        State(std::int64_t e,int c):epoch(e),capacity(c) {}
    };
    const std::shared_ptr<State> s;
public:
    class Permit {
        friend class PublicationGate;
        std::shared_ptr<State> owner;
        explicit Permit(std::shared_ptr<State> p):owner(std::move(p)) {}
    public:
        Permit(const Permit&)=delete;
        Permit& operator=(const Permit&)=delete;
        Permit(Permit&&) noexcept=default;
        Permit& operator=(Permit&& other) {
            if(this!=&other){close();owner=std::move(other.owner);}
            return *this;
        }
        ~Permit(){close();}
        // One owner; do not concurrently operate on the same Permit object.
        void close(){
            if(!owner)return;
            auto p=std::move(owner);
            std::lock_guard lock(p->mu);
            --p->active;
        }
    };
    class Transition {
        friend class PublicationGate;
        std::shared_ptr<const Token> token;
        explicit Transition(std::shared_ptr<const Token> t):token(std::move(t)) {}
    public:
        Transition()=default;
    };
    PublicationGate(std::int64_t epoch,int capacity):s(std::make_shared<State>(epoch,capacity)) {
        if(epoch<=0||capacity<=0)throw std::invalid_argument("invalid gate configuration");
    }
    std::optional<Permit> try_acquire(std::int64_t epoch) const {
        std::lock_guard lock(s->mu);
        if(s->pending||epoch!=s->epoch||s->active>=s->capacity)return std::nullopt;
        ++s->active;
        return Permit(s);
    }
    std::optional<Transition> begin_transition(std::int64_t next) const {
        std::lock_guard lock(s->mu);
        if(s->pending||next<=s->epoch)return std::nullopt;
        s->pending=std::make_shared<Token>(Token{next});
        return Transition(s->pending);
    }
    bool is_drained(const Transition& t) const {
        std::lock_guard lock(s->mu);
        return t.token&&s->pending==t.token&&s->active==0;
    }
    bool activate(const Transition& t,std::int64_t observed) const {
        std::lock_guard lock(s->mu);
        if(!t.token||s->pending!=t.token||s->active!=0||observed!=t.token->next)return false;
        s->epoch=t.token->next;
        s->pending.reset();
        return true;
    }
    std::pair<std::int64_t,int> snapshot() const {
        std::lock_guard lock(s->mu);
        return {s->epoch,s->active};
    }
};
}
