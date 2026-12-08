package proxy

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
)

var ErrFramedBusy = errors.New("framed session writer busy")
var ErrFramedRejected = errors.New("framed session admission rejected")

// FramedSession owns a connected byte stream. Only trusted host code may open
// streams or apply authenticated ACKs. The caller transfers exclusive ownership
// of conn and must not mutate payload until TrySend returns. No queued writes.
// Logical/physical quotas cover payload bytes; one four-byte header is extra.
// This adapter does not authenticate the peer or interpret inbound payloads.
type FramedSession struct {
	self           *FramedSession
	mu             sync.Mutex
	conn           net.Conn
	ledger         *Ledger
	completed      map[Handle]uint64
	auth           *ackAuth
	busy           bool
	reading        bool
	closeOnce      sync.Once
	closeErr       error
	closeConfirmed bool
}

func NewFramedSession(conn net.Conn, maxStreams int, maxBytes uint64) *FramedSession {
	l := NewLedger(maxStreams, maxBytes)
	if conn == nil || l == nil {
		return nil
	}
	s := &FramedSession{conn: conn, ledger: l, completed: make(map[Handle]uint64)}
	s.self = s
	return s
}
func (s *FramedSession) Open(d Direction, id, window uint64) (Handle, bool) {
	if s == nil || s.self != s {
		return Handle{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.auth != nil {
		return Handle{}, false
	}
	h, ok := s.ledger.Open(d, id, window)
	if ok {
		s.completed[h] = 0
	}
	return h, ok
}
func (s *FramedSession) Ack(h Handle, offset uint64) bool {
	if s == nil || s.self != s {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// A trusted receiver must retry any ACK arriving before Write returns.
	if s.auth != nil {
		return false
	}
	upper, ok := s.completed[h]
	return ok && offset <= upper && s.ledger.Ack(h, offset)
}
func (s *FramedSession) Outstanding() (uint64, uint64, bool) {
	if s == nil || s.self != s {
		return 0, 0, true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ledger.Outstanding(), s.ledger.PhysicalBytes(), s.ledger.IsPoisoned()
}

// Close fences admission before closing the connection. net.Conn.Close must
// unblock concurrent writes. A failed Close does not authorize retirement.
func (s *FramedSession) Close() error {
	if s == nil || s.self != s {
		return ErrFramedRejected
	}
	s.mu.Lock()
	s.ledger.PoisonSession()
	s.mu.Unlock()
	s.closeOnce.Do(func() {
		err := s.conn.Close()
		s.mu.Lock()
		s.closeErr = err
		s.closeConfirmed = err == nil
		s.mu.Unlock()
	})
	return s.closeErr
}

// Retire is deliberately session-close-only: successful physical close and
// zero outstanding pins are required. This is not per-stream half-close.
func (s *FramedSession) Retire(h Handle) bool {
	if s == nil || s.self != s {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closeConfirmed || s.reading || !s.ledger.RetireAfterDisposal(h) {
		return false
	}
	delete(s.completed, h)
	if s.auth != nil {
		for r, bound := range s.auth.routes {
			if bound == h {
				delete(s.auth.routes, r)
				break
			}
		}
	}
	return true
}

// TrySend has one writer per session: no waiting queue and no interleaved
// header/payload writes. No monitor is held across blocking I/O. Any short or
// failed write terminally fences the session before another send can enter.
func (s *FramedSession) TrySend(h Handle, payload []byte) error {
	if s == nil || s.self != s {
		return ErrFramedRejected
	}
	if len(payload) == 0 || len(payload) > MaxFrame {
		return ErrFramedRejected
	}
	s.mu.Lock()
	if s.ledger.IsPoisoned() {
		s.mu.Unlock()
		return ErrFramedRejected
	}
	if s.busy {
		s.mu.Unlock()
		return ErrFramedBusy
	}
	p, ok := s.ledger.AdmitSend(h, uint64(len(payload)))
	if !ok {
		s.mu.Unlock()
		return ErrFramedRejected
	}
	s.busy = true
	s.mu.Unlock()
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	_, err := writeStrict(s.conn, header[:])
	written := 0
	if err == nil {
		written, err = writeStrict(s.conn, payload)
	}
	s.mu.Lock()
	// A valid receipt must settle. If an internal invariant fails, fail closed
	// and retain the charge rather than inventing a successful settlement.
	if !s.ledger.FinishFramedSend(p, uint64(written), err == nil) {
		s.ledger.PoisonSession()
		err = errors.New("framed receipt invariant")
	}
	if err == nil {
		s.completed[h] += uint64(len(payload))
	}
	s.busy = false
	s.mu.Unlock()
	if err != nil {
		_ = s.Close()
	}
	return err
}

func writeStrict(w io.Writer, b []byte) (int, error) {
	n, err := w.Write(b)
	if n < 0 || n > len(b) {
		return 0, errors.New("invalid writer count")
	}
	if err != nil {
		return n, err
	}
	if n != len(b) {
		return n, io.ErrShortWrite
	}
	return n, nil
}
