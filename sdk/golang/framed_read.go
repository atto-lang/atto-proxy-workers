package proxy

import (
	"encoding/binary"
	"errors"
	"io"
)

var ErrFramedReadBusy = errors.New("framed session reader busy")
var ErrFramedLength = errors.New("frame exceeds inbound buffer or protocol limit")

// TryReadInto reads one frame into exclusively borrowed caller storage.
// No body allocation or internal queue. On any read failure the whole session
// is fenced; the caller must discard dst contents. The caller authenticates
// and interprets payloads separately. Socket deadlines are owner policy.
func (s *FramedSession) TryReadInto(dst []byte) (int, error) {
	if s == nil || s.self != s || len(dst) == 0 {
		return 0, ErrFramedRejected
	}
	s.mu.Lock()
	if s.ledger.IsPoisoned() {
		s.mu.Unlock()
		return 0, ErrFramedRejected
	}
	if s.reading {
		s.mu.Unlock()
		return 0, ErrFramedReadBusy
	}
	s.reading = true
	s.mu.Unlock()
	var h [4]byte
	_, err := io.ReadFull(s.conn, h[:])
	n := 0
	if err == nil {
		size := binary.BigEndian.Uint32(h[:])
		if size == 0 || size > MaxFrame || uint64(size) > uint64(len(dst)) {
			err = ErrFramedLength
		} else {
			n, err = io.ReadFull(s.conn, dst[:int(size)])
		}
	}
	s.mu.Lock()
	// Close racing a successful read invalidates delivery.
	if err == nil && s.ledger.IsPoisoned() {
		err = ErrFramedRejected
	}
	if err != nil {
		s.ledger.PoisonSession()
	}
	s.reading = false
	s.mu.Unlock()
	if err != nil {
		_ = s.Close()
		return 0, err
	}
	return n, nil
}
