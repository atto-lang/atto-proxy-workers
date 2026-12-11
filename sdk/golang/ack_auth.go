package proxy

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
)

// ACK v1: domain[8], session[16], direction[1], stream ID[8], incarnation[8],
// offset[8], HMAC-SHA256[32]. Big endian. Peer negotiation supplies fresh
// session identity and a dedicated 32-byte secret, never wire-supplied keys.
const AckEnvelopeSize = 81
const ackDomain = "ATTOACK1"

type ackRoute struct {
	direction       Direction
	id, incarnation uint64
}
type ackAuth struct {
	session [16]byte
	secret  [32]byte
	high    uint64
	routes  map[ackRoute]Handle
}

func (s *FramedSession) EnableAckAuth(session [16]byte, secret [32]byte) bool {
	if s == nil || s.self != s || session == [16]byte{} || secret == [32]byte{} {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.auth != nil || len(s.completed) != 0 || s.ledger.IsPoisoned() {
		return false
	}
	s.auth = &ackAuth{session: session, secret: secret, routes: make(map[ackRoute]Handle)}
	return true
}

// Host supplies a negotiated, strictly increasing session-wide incarnation.
func (s *FramedSession) OpenAuthenticated(d Direction, id, window, incarnation uint64) (Handle, bool) {
	if s == nil || s.self != s {
		return Handle{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.auth
	if a == nil || incarnation <= a.high {
		return Handle{}, false
	}
	h, ok := s.ledger.Open(d, id, window)
	if !ok {
		return Handle{}, false
	}
	a.high = incarnation
	a.routes[ackRoute{d, id, incarnation}] = h
	s.completed[h] = 0
	return h, true
}

// Only fixed-size, MAC-verified envelopes for the expected session reach credit accounting.
// The caller must exclusively own frame until return. Invalid frames have no effect.
func (s *FramedSession) AckEnvelope(frame []byte) bool {
	if s == nil || s.self != s || len(frame) != AckEnvelopeSize {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.auth
	if a == nil || s.ledger.IsPoisoned() || string(frame[:8]) != ackDomain || !hmac.Equal(frame[8:24], a.session[:]) || frame[24] > 1 {
		return false
	}
	mac := hmac.New(sha256.New, a.secret[:])
	mac.Write(frame[:49])
	if !hmac.Equal(mac.Sum(nil), frame[49:]) {
		return false
	}
	r := ackRoute{Direction(frame[24]), binary.BigEndian.Uint64(frame[25:33]), binary.BigEndian.Uint64(frame[33:41])}
	h, ok := a.routes[r]
	if !ok {
		return false
	}
	offset := binary.BigEndian.Uint64(frame[41:49])
	upper, ok := s.completed[h]
	return ok && offset <= upper && s.ledger.Ack(h, offset)
}
