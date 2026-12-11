package proxy

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestInboundValidAndExclusive(t *testing.T) {
	s, peer, a, _ := pipeSession(t)
	dst := make([]byte, 8)
	done := make(chan error, 1)
	go func() {
		n, e := s.TryReadInto(dst)
		if e == nil && n != 3 {
			e = errors.New("bad length")
		}
		done <- e
	}()
	// First header byte consumed proves the reader is active.
	if _, e := peer.Write([]byte{0}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.TryReadInto(make([]byte, 8)); !errors.Is(e, ErrFramedReadBusy) {
		t.Fatal(e)
	}
	if _, e := peer.Write([]byte{0, 0, 3, 1, 2, 3}); e != nil {
		t.Fatal(e)
	}
	if e := <-done; e != nil || !bytes.Equal(dst[:3], []byte{1, 2, 3}) {
		t.Fatal(e, dst)
	}
	if e := s.Close(); e != nil || !s.Retire(a) {
		t.Fatal("close")
	}
}
func TestInboundInvalidLengths(t *testing.T) {
	for _, n := range []uint32{0, 9, MaxFrame + 1, ^uint32(0)} {
		s, peer, a, b := pipeSession(t)
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], n)
		done := make(chan error, 1)
		go func() { _, e := s.TryReadInto(make([]byte, 8)); done <- e }()
		if _, e := peer.Write(hdr[:]); e != nil {
			t.Fatal(e)
		}
		if e := <-done; !errors.Is(e, ErrFramedLength) {
			t.Fatal(n, e)
		}
		if _, _, z := s.Outstanding(); !z || s.Ack(a, 0) || s.TrySend(b, []byte{1}) == nil {
			t.Fatal("not fenced")
		}
		if !s.Retire(a) || !s.Retire(b) {
			t.Fatal("retire")
		}
	}
}
func TestInboundTruncated(t *testing.T) {
	for _, prefix := range [][]byte{{0}, {0, 0, 0, 3, 1}} {
		s, peer, a, _ := pipeSession(t)
		done := make(chan error, 1)
		go func() {
			n, e := s.TryReadInto(make([]byte, 8))
			if n != 0 {
				e = nil
			}
			done <- e
		}()
		if _, e := peer.Write(prefix); e != nil {
			t.Fatal(e)
		}
		peer.Close()
		if e := <-done; e == nil {
			t.Fatal("truncated accepted")
		}
		if !s.Retire(a) {
			t.Fatal("retire")
		}
	}
}

// A trusted conn can report Close before its Read caller returns.
type heldRead struct {
	net.Conn
	entered, release chan struct{}
}

func (c heldRead) Read(b []byte) (int, error) {
	close(c.entered)
	<-c.release
	return 0, io.ErrClosedPipe
}
func TestInboundCloseBeforeCallback(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := heldRead{a, make(chan struct{}), make(chan struct{})}
	s := NewFramedSession(c, 1, 8)
	h, _ := s.Open(Forward, 1, 8)
	done := make(chan error, 1)
	go func() { _, e := s.TryReadInto(make([]byte, 8)); done <- e }()
	select {
	case <-c.entered:
	case <-time.After(time.Second):
		t.Fatal("no reader")
	}
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	if s.Retire(h) {
		t.Fatal("retired while reader active")
	}
	close(c.release)
	if e := <-done; e == nil || !s.Retire(h) {
		t.Fatal(e)
	}
}

// A successful late callback must not deliver after terminal poison.
type lateRead struct {
	net.Conn
	entered, release chan struct{}
	header           bool
}

func (c *lateRead) Read(b []byte) (int, error) {
	if !c.header {
		c.header = true
		close(c.entered)
		<-c.release
		return copy(b, []byte{0, 0, 0, 1}), nil
	}
	return copy(b, []byte{42}), nil
}
func TestInboundLateSuccess(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := &lateRead{Conn: a, entered: make(chan struct{}), release: make(chan struct{})}
	s := NewFramedSession(c, 1, 8)
	h, _ := s.Open(Forward, 1, 8)
	done := make(chan error, 1)
	go func() {
		n, e := s.TryReadInto(make([]byte, 8))
		if n != 0 {
			e = nil
		}
		done <- e
	}()
	select {
	case <-c.entered:
	case <-time.After(time.Second):
		t.Fatal("no reader")
	}
	if e := s.Close(); e != nil || s.Retire(h) {
		t.Fatal("close fence")
	}
	close(c.release)
	if e := <-done; !errors.Is(e, ErrFramedRejected) || !s.Retire(h) {
		t.Fatal(e)
	}
}
func TestInboundDeadline(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	defer a.Close()
	s := NewFramedSession(a, 1, 8)
	h, _ := s.Open(Forward, 1, 8)
	if e := a.SetReadDeadline(time.Now().Add(-time.Second)); e != nil {
		t.Fatal(e)
	}
	n, e := s.TryReadInto(make([]byte, 8))
	var ne net.Error
	if n != 0 || !errors.As(e, &ne) || !ne.Timeout() || !s.Retire(h) {
		t.Fatal(n, e)
	}
}
func TestInboundFullDuplex(t *testing.T) {
	s, peer, a, _ := pipeSession(t)
	dst := make([]byte, 8)
	rd := make(chan error, 1)
	wr := make(chan error, 1)
	go func() {
		n, e := s.TryReadInto(dst)
		if e == nil && n != 2 {
			e = errors.New("bad read length")
		}
		rd <- e
	}()
	go func() { wr <- s.TrySend(a, []byte{7, 8}) }()
	sent := make(chan error, 1)
	go func() { sent <- WriteFrame(peer, []byte{9, 10}) }()
	if p, e := ReadFrame(peer); e != nil || !bytes.Equal(p, []byte{7, 8}) {
		t.Fatal(p, e)
	}
	if e := <-sent; e != nil {
		t.Fatal(e)
	}
	if e := <-wr; e != nil {
		t.Fatal(e)
	}
	if e := <-rd; e != nil || !bytes.Equal(dst[:2], []byte{9, 10}) {
		t.Fatal(e, dst)
	}
	if !s.Ack(a, 2) || s.Close() != nil || !s.Retire(a) {
		t.Fatal("settle")
	}
}
