package proxy

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func pipeSession(t *testing.T) (*FramedSession, net.Conn, Handle, Handle) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })
	d := time.Now().Add(3 * time.Second)
	a.SetDeadline(d)
	b.SetDeadline(d)
	s := NewFramedSession(a, 2, 16)
	h, _ := s.Open(Forward, 1, 8)
	j, _ := s.Open(Reverse, 1, 8)
	return s, b, h, j
}
func TestFramedAdapterBusyAndComplete(t *testing.T) {
	s, r, a, b := pipeSession(t)
	done := make(chan error, 1)
	go func() { done <- s.TrySend(a, []byte("abcd")) }()
	var header [4]byte
	if _, e := io.ReadFull(r, header[:]); e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(header[:], []byte{0, 0, 0, 4}) {
		t.Fatal(header)
	}
	if !errors.Is(s.TrySend(b, []byte("xy")), ErrFramedBusy) {
		t.Fatal("interleaving admitted")
	}
	u, p, z := s.Outstanding()
	if u != 4 || p != 4 || z {
		t.Fatal(u, p, z)
	}
	if s.Ack(a, 4) {
		t.Fatal("premature ack")
	}
	u, p, z = s.Outstanding()
	if u != 4 || p != 4 || z {
		t.Fatal(u, p, z)
	}
	buf := make([]byte, 4)
	if _, e := io.ReadFull(r, buf); e != nil || string(buf) != "abcd" {
		t.Fatal(e, buf)
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if !s.Ack(a, 4) || s.Ack(a, 5) || s.Ack(a, 3) {
		t.Fatal("completed offset gate")
	}
	go func() { done <- s.TrySend(b, []byte("xy")) }()
	if v, e := ReadFrame(r); e != nil || string(v) != "xy" {
		t.Fatal(e, v)
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if e := s.Close(); e != nil || !s.Retire(a) || !s.Retire(b) {
		t.Fatal("close")
	}
	if u, p, z := s.Outstanding(); u != 0 || p != 0 || !z {
		t.Fatal(u, p, z)
	}
}
func TestFramedAdapterPartial(t *testing.T) {
	for _, n := range []int{1, 4, 6} {
		s, r, a, b := pipeSession(t)
		done := make(chan error, 1)
		go func() { done <- s.TrySend(a, []byte("abcd")) }()
		if _, e := io.ReadFull(r, make([]byte, n)); e != nil {
			t.Fatal(e)
		}
		if e := s.Close(); e != nil {
			t.Fatal(e)
		}
		if e := <-done; e == nil {
			t.Fatal("partial success")
		}
		if u, p, z := s.Outstanding(); u != 4 || p != 0 || !z {
			t.Fatal(n, u, p, z)
		}
		if !errors.Is(s.TrySend(b, []byte("xy")), ErrFramedRejected) || s.Ack(a, 4) {
			t.Fatal("poison bypass")
		}
		if !s.Retire(a) || !s.Retire(b) || s.Retire(a) {
			t.Fatal("retire")
		}
	}
}

// Close failure must retain logical debt even after Write returns.
type badClose struct{ net.Conn }

func (c badClose) Close() error { _ = c.Conn.Close(); return io.ErrClosedPipe }
func TestFramedAdapterCloseFailure(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	s := NewFramedSession(badClose{a}, 1, 8)
	h, _ := s.Open(Forward, 1, 8)
	d := time.Now().Add(3 * time.Second)
	a.SetDeadline(d)
	b.SetDeadline(d)
	done := make(chan error, 1)
	go func() { done <- s.TrySend(h, []byte("abcd")) }()
	if _, e := ReadFrame(b); e != nil {
		t.Fatal(e)
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if e := s.Close(); e == nil || s.Retire(h) {
		t.Fatal("unconfirmed close reclaimed")
	}
	if u, p, z := s.Outstanding(); u != 4 || p != 0 || !z {
		t.Fatal(u, p, z)
	}
}

func TestFramedAdapterIdentity(t *testing.T) {
	s, _, h, _ := pipeSession(t)
	// Simulate a copied owner without copying an already-used mutex.
	copy := &FramedSession{self: s, conn: s.conn, ledger: s.ledger}
	if _, ok := copy.Open(Forward, 2, 1); ok || copy.Ack(h, 0) || copy.Retire(h) || copy.Close() == nil || copy.TrySend(h, []byte{1}) == nil {
		t.Fatal("copied owner")
	}
	if _, _, z := s.Outstanding(); z {
		t.Fatal("foreign close")
	}
}

// A connection may return Close before the blocked Write caller unwinds.
// The pin must prevent retirement until the actual write callback returns.
type delayedWrite struct {
	net.Conn
	entered, release chan struct{}
}

func (c delayedWrite) Write(b []byte) (int, error) {
	close(c.entered)
	<-c.release
	return 0, io.ErrClosedPipe
}
func TestFramedAdapterCloseBeforeCallback(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := delayedWrite{a, make(chan struct{}), make(chan struct{})}
	s := NewFramedSession(c, 1, 8)
	h, _ := s.Open(Forward, 1, 8)
	done := make(chan error, 1)
	go func() { done <- s.TrySend(h, []byte("abcd")) }()
	<-c.entered
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	if s.Retire(h) {
		t.Fatal("early retirement")
	}
	if u, p, z := s.Outstanding(); u != 4 || p != 4 || !z {
		t.Fatal(u, p, z)
	}
	close(c.release)
	if e := <-done; e == nil {
		t.Fatal("expected failure")
	}
	if !s.Retire(h) {
		t.Fatal("retirement blocked")
	}
}
