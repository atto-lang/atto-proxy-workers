package proxy

import (
	"encoding/binary"
	"errors"
	"os"
	"time"
)

var ErrFramedReadBusy = errors.New("framed session reader busy")
var ErrFramedLength = errors.New("frame exceeds inbound buffer or protocol limit")

// TryReadInto reads one frame into exclusively borrowed caller storage.
// No body allocation or internal queue. On any read failure the whole session
// is fenced; the caller must discard dst contents. The caller authenticates
// and interprets payloads separately. Socket deadlines are owner policy.
func (s *FramedSession) TryReadInto(dst []byte) (int, error) {
	return s.readFrame(dst, time.Time{})
}

// TryReadIntoUntil uses a single absolute local monotonic deadline across header
// and payload. Caller owns dst through return; discard it on error.
func (s *FramedSession) TryReadIntoUntil(dst []byte, deadline time.Time) (int, error) {
	if deadline.IsZero() {
		return 0, ErrFramedRejected
	}
	return s.readFrame(dst, deadline)
}
func (s *FramedSession) readFrame(dst []byte, deadline time.Time) (int, error) {
	if s == nil || s.self != s || len(dst) == 0 {
		return 0, ErrFramedRejected
	}
	s.mu.Lock()
	if s.ledger.IsPoisoned() {
		s.mu.Unlock()
		return 0, ErrFramedRejected
	}
	if deadlineExpired(deadline) {
		s.mu.Unlock()
		return 0, os.ErrDeadlineExceeded
	}
	if s.reading {
		s.mu.Unlock()
		return 0, ErrFramedReadBusy
	}
	s.reading = true
	s.mu.Unlock()
	var h [4]byte
	var err error
	if !deadline.IsZero() {
		err = s.conn.SetReadDeadline(deadline)
	}
	if err == nil {
		_, err = readBefore(s.conn, h[:], deadline)
	}
	n := 0
	if err == nil {
		size := binary.BigEndian.Uint32(h[:])
		if size == 0 || size > MaxFrame || uint64(size) > uint64(len(dst)) {
			err = ErrFramedLength
		} else {
			n, err = readBefore(s.conn, dst[:int(size)], deadline)
		}
	}
	if err == nil && !deadline.IsZero() {
		err = s.conn.SetReadDeadline(time.Time{})
	}
	s.mu.Lock()
	if err == nil && deadlineExpired(deadline) {
		err = os.ErrDeadlineExceeded
	}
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
