package proxy

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net"
	"testing"
)

func envelope(session [16]byte, secret [32]byte, d byte, id, inc, off uint64) []byte {
	b := make([]byte, AckEnvelopeSize)
	copy(b, "ATTOACK1")
	copy(b[8:24], session[:])
	b[24] = d
	binary.BigEndian.PutUint64(b[25:], id)
	binary.BigEndian.PutUint64(b[33:], inc)
	binary.BigEndian.PutUint64(b[41:], off)
	m := hmac.New(sha256.New, secret[:])
	m.Write(b[:49])
	copy(b[49:], m.Sum(nil))
	return b
}
func TestAuthAck(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	s := NewFramedSession(a, 2, 8)
	session := [16]byte{1}
	secret := [32]byte{2}
	if !s.EnableAckAuth(session, secret) || s.EnableAckAuth(session, secret) {
		t.Fatal("enable")
	}
	if _, ok := s.Open(Forward, 1, 8); ok {
		t.Fatal("raw open")
	}
	h, ok := s.OpenAuthenticated(Forward, 1, 8, 1)
	if !ok {
		t.Fatal("open")
	}
	j, ok := s.OpenAuthenticated(Reverse, 1, 8, 2)
	if !ok {
		t.Fatal("reverse")
	}
	if _, ok = s.OpenAuthenticated(Reverse, 2, 1, 1); ok {
		t.Fatal("inc replay")
	}
	good := envelope(session, secret, 0, 1, 1, 3)
	if s.AckEnvelope(good) || s.Ack(h, 0) {
		t.Fatal("premature/raw ack")
	}
	done := make(chan error, 1)
	go func() { done <- s.TrySend(h, []byte{1, 2, 3}) }()
	var header [4]byte
	if _, e := io.ReadFull(b, header[:]); e != nil || binary.BigEndian.Uint32(header[:]) != 3 {
		t.Fatal("header", e)
	}
	if s.AckEnvelope(good) {
		t.Fatal("ACK while admitted write blocked")
	}
	if _, e := io.ReadFull(b, make([]byte, 3)); e != nil {
		t.Fatal(e)
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	for i := range good {
		for bit := 0; bit < 8; bit++ {
			m := append([]byte(nil), good...)
			m[i] ^= 1 << bit
			if s.AckEnvelope(m) {
				t.Fatal("bit mutation", i, bit)
			}
		}
	}
	for n := 0; n < len(good); n++ {
		if s.AckEnvelope(good[:n]) {
			t.Fatal("truncation")
		}
	}
	if s.AckEnvelope(append(append([]byte(nil), good...), 0)) {
		t.Fatal("trailing")
	}
	for _, v := range [][]byte{envelope([16]byte{9}, secret, 0, 1, 1, 3), envelope(session, [32]byte{9}, 0, 1, 1, 3), envelope(session, secret, 1, 1, 1, 3), envelope(session, secret, 0, 1, 2, 3), envelope(session, secret, 0, 2, 1, 3), envelope(session, secret, 0, 1, 1, 4), envelope(session, secret, 0, 1, 1, ^uint64(0))} {
		if s.AckEnvelope(v) {
			t.Fatal("wrong binding/offset")
		}
	}
	if u, p, _ := s.Outstanding(); u != 3 || p != 0 {
		t.Fatal("rejected frame mutated debt", u, p)
	}
	wireDone := make(chan error, 1)
	go func() { wireDone <- WriteFrame(b, good) }()
	received := make([]byte, AckEnvelopeSize)
	if n, e := s.TryReadInto(received); e != nil || n != AckEnvelopeSize {
		t.Fatal(n, e)
	}
	if e := <-wireDone; e != nil {
		t.Fatal(e)
	}
	if !s.AckEnvelope(received) || !s.AckEnvelope(good) || s.AckEnvelope(envelope(session, secret, 0, 1, 1, 2)) {
		t.Fatal("monotone ack")
	}
	if u, _, _ := s.Outstanding(); u != 0 {
		t.Fatal("credit")
	}
	s.Close()
	if s.AckEnvelope(good) || !s.Retire(h) || !s.Retire(j) {
		t.Fatal("closed")
	}
}
func TestAckWireVector(t *testing.T) {
	b := envelope([16]byte{1}, [32]byte{2}, 0, 1, 1, 3)
	if hex.EncodeToString(b) != "4154544f41434b3101000000000000000000000000000000000000000000000001000000000000000100000000000000037d70ca4409b849b21ed9faebb80c31e96c127c393b21d7e44d46c11271573afa" {
		t.Fatal("wire vector")
	}
}
func TestAckAuthLateEnable(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	s := NewFramedSession(a, 1, 8)
	s.Open(Forward, 1, 8)
	if s.EnableAckAuth([16]byte{1}, [32]byte{2}) {
		t.Fatal("late enable")
	}
}
