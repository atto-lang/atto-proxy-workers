package proxy

import "sync"

// PublicationGate is a trusted process-local, single-scope drain barrier.
// Copies share state. The supervisor must confirm a durable destination fence
// before activation; the gate does not authenticate remote observations.
type PublicationGate struct{ state *publicationState }
type publicationState struct {
	mu               sync.Mutex
	epoch            int64
	active, capacity int
	pending          *transitionState
}
type transitionState struct{ next int64 }
type PublicationTransition struct{ state *transitionState }
type permitState struct {
	gate   *publicationState
	closed bool // protected by gate.mu
}

// PublicationPermit copies share a single idempotent release.
type PublicationPermit struct{ state *permitState }

func NewPublicationGate(epoch int64, capacity int) *PublicationGate {
	if epoch <= 0 || capacity <= 0 {
		return nil
	}
	return &PublicationGate{&publicationState{epoch: epoch, capacity: capacity}}
}
func (g *PublicationGate) TryAcquire(epoch int64) *PublicationPermit {
	if g == nil || g.state == nil {
		return nil
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil || epoch != s.epoch || s.active >= s.capacity {
		return nil
	}
	p := &PublicationPermit{&permitState{gate: s}}
	s.active++
	return p
}
func (p *PublicationPermit) Close() {
	if p == nil || p.state == nil {
		return
	}
	q := p.state
	s := q.gate
	s.mu.Lock()
	defer s.mu.Unlock()
	if !q.closed {
		q.closed = true
		s.active--
	}
}
func (g *PublicationGate) BeginTransition(next int64) *PublicationTransition {
	if g == nil || g.state == nil {
		return nil
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != nil || next <= s.epoch {
		return nil
	}
	s.pending = &transitionState{next}
	return &PublicationTransition{s.pending}
}
func (g *PublicationGate) IsDrained(t *PublicationTransition) bool {
	if g == nil || g.state == nil || t == nil || t.state == nil {
		return false
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pending == t.state && s.active == 0
}

// Activate is trusted-host-only. No forced drain or cancellation on ambiguity.
func (g *PublicationGate) Activate(t *PublicationTransition, observedEpoch int64) bool {
	if g == nil || g.state == nil || t == nil || t.state == nil {
		return false
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending != t.state || s.active != 0 || observedEpoch != t.state.next {
		return false
	}
	s.epoch = t.state.next
	s.pending = nil
	return true
}
func (g *PublicationGate) Snapshot() (int64, int) {
	if g == nil || g.state == nil {
		return 0, 0
	}
	s := g.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.epoch, s.active
}
