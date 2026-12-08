package proxy

// Ledger serializes logical stream credit through a single trusted owner.
// Handles are host capabilities, never decoded from network input.
type Direction uint8

const (
	Forward Direction = iota
	Reverse
)

type key struct {
	direction Direction
	id        uint64
}
type Handle struct {
	key        key
	owner      *Ledger
	generation uint64
}
type stream struct {
	handle  Handle
	credit  *Credit
	closing bool
	pins    uint32
}

// Pin is an opaque receipt for one trusted physical operation.
type Pin struct {
	handle Handle
	id     uint64
}

const MaxCommonBudget uint64 = (1 << 63) - 1
const MaxPhysicalPins = 65536

type physicalReceipt struct {
	handle Handle
	bytes  uint64 // zero for control-only pins
}

type Ledger struct {
	self                                *Ledger
	streams                             map[key]*stream
	maxStreams                          int
	maxBytes, used, generation, nextPin uint64
	pins                                map[uint64]physicalReceipt
	physicalBytes                       uint64
	poisoned                            bool
}

func NewLedger(maxStreams int, maxBytes uint64) *Ledger {
	if maxStreams < 1 || maxStreams > 65536 || maxBytes > MaxCommonBudget {
		return nil
	}
	l := &Ledger{streams: make(map[key]*stream), pins: make(map[uint64]physicalReceipt), maxStreams: maxStreams, maxBytes: maxBytes}
	l.self = l
	return l
}
func (l *Ledger) Open(d Direction, id, window uint64) (Handle, bool) {
	k := key{d, id}
	if l == nil || l.self != l || l.poisoned || d > Reverse || id == 0 || window > l.maxBytes || len(l.streams) >= l.maxStreams || l.streams[k] != nil || l.generation == ^uint64(0) {
		return Handle{}, false
	}
	l.generation++
	h := Handle{k, l, l.generation}
	l.streams[k] = &stream{handle: h, credit: NewCredit(window)}
	return h, true
}
func (l *Ledger) resolve(h Handle) *stream {
	if l == nil || l.self != l {
		return nil
	}
	s := l.streams[h.key]
	if s == nil || s.handle != h {
		return nil
	}
	return s
}
func (l *Ledger) Reserve(h Handle, n uint64) bool {
	s := l.resolve(h)
	if s == nil || l.poisoned || s.closing || n > l.maxBytes-l.used || !s.credit.Reserve(n) {
		return false
	}
	l.used += n
	return true
}
func (l *Ledger) Ack(h Handle, offset uint64) bool {
	s := l.resolve(h)
	if s == nil || l.poisoned || s.closing {
		return false
	}
	before := s.credit.Outstanding()
	if !s.credit.Ack(offset) {
		return false
	}
	l.used -= before - s.credit.Outstanding()
	return true
}

// BeginClose rejects new operations without releasing retained bytes or the slot.
func (l *Ledger) BeginClose(h Handle) bool {
	s := l.resolve(h)
	if s == nil {
		return false
	}
	s.closing = true
	return true
}

// PinPhysical registers a physical operation before dispatch. Serialize with close.
func (l *Ledger) PinPhysical(h Handle) (Pin, bool) {
	s := l.resolve(h)
	if s == nil || l.poisoned || s.closing || len(l.pins) >= MaxPhysicalPins || l.nextPin == ^uint64(0) {
		return Pin{}, false
	}
	l.nextPin++
	l.pins[l.nextPin] = physicalReceipt{handle: h}
	s.pins++
	return Pin{h, l.nextPin}, true
}

// AdmitSend atomically reserves logical bytes and issues a physical-operation pin.
// The serialized owner must dispatch only after success. Failed dispatch must
// close the stream and settle the pin only after actual physical quiescence.
// Rejection leaves all counters and receipt identities unchanged.
func (l *Ledger) AdmitSend(h Handle, n uint64) (Pin, bool) {
	s := l.resolve(h)
	if s == nil || l.poisoned || s.closing || n == 0 || n > s.credit.window-s.credit.Outstanding() ||
		n > l.maxBytes-l.used || n > l.maxBytes-l.physicalBytes || n > ^uint64(0)-s.credit.sent || len(l.pins) >= MaxPhysicalPins || l.nextPin == ^uint64(0) {
		return Pin{}, false
	}
	id := l.nextPin + 1
	l.pins[id] = physicalReceipt{handle: h, bytes: n}
	l.nextPin = id
	s.pins++
	s.credit.sent += n
	l.used += n
	l.physicalBytes += n
	return Pin{h, id}, true
}

// SettlePhysical consumes only zero-byte control pins; valid while closing.
func (l *Ledger) SettlePhysical(p Pin) bool {
	s := l.resolve(p.handle)
	if s == nil {
		return false
	}
	r, ok := l.pins[p.id]
	if p.id == 0 || !ok || r.handle != p.handle || r.bytes != 0 {
		return false
	}
	delete(l.pins, p.id)
	s.pins--
	return true
}

// FinishSend consumes a charged receipt only after the trusted transport returns
// ownership of the payload. A short or failed write fences the stream before
// releasing physical capacity. A malformed result cannot consume a receipt.
func (l *Ledger) FinishSend(p Pin, written uint64, success bool) bool {
	s := l.resolve(p.handle)
	if s == nil {
		return false
	}
	r, ok := l.pins[p.id]
	if !ok || r.handle != p.handle || r.bytes == 0 || written > r.bytes || (success && written != r.bytes) {
		return false
	}
	if !success {
		s.closing = true
	}
	l.physicalBytes -= r.bytes
	delete(l.pins, p.id)
	s.pins--
	return true
}

// PoisonSession terminally fences the shared transport without releasing debt.
func (l *Ledger) PoisonSession() bool {
	if l == nil || l.self != l {
		return false
	}
	l.poisoned = true
	return true
}
func (l *Ledger) IsPoisoned() bool { return l != nil && l.self == l && l.poisoned }

// FinishFramedSend is serialized by the trusted owner; failure fences the session.
func (l *Ledger) FinishFramedSend(p Pin, written uint64, success bool) bool {
	if !l.FinishSend(p, written, success) {
		return false
	}
	if !success {
		l.PoisonSession()
	}
	return true
}
func (l *Ledger) PhysicalBytes() uint64 { return l.physicalBytes }

// Trusted owner must confirm actual disposal before invoking this method.
func (l *Ledger) RetireAfterDisposal(h Handle) bool {
	s := l.resolve(h)
	if s == nil || (!s.closing && !l.poisoned) || s.pins != 0 {
		return false
	}
	l.used -= s.credit.Outstanding()
	delete(l.streams, h.key)
	return true
}
func (l *Ledger) Outstanding() uint64 { return l.used }
