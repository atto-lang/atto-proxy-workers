package proxy

import (
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

func deadlineSession(t *testing.T, wrap func(net.Conn) net.Conn) (*FramedSession, net.Conn, Handle) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })
	if err := b.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if wrap != nil {
		a = wrap(a)
	}
	s := NewFramedSession(a, 1, 8)
	h, ok := s.Open(Forward, 1, 8)
	if !ok {
		t.Fatal("open")
	}
	return s, b, h
}

func deadlineState(t *testing.T, s *FramedSession, h Handle, debt, physical, completed uint64, poison bool) {
	t.Helper()
	u, p, z := s.Outstanding()
	s.mu.Lock()
	c := s.completed[h]
	s.mu.Unlock()
	if u != debt || p != physical || z != poison || c != completed {
		t.Fatalf("state %d %d %d %v", u, p, c, z)
	}
}

func TestDeadlinePreAdmission(t *testing.T) {
	s, _, h := deadlineSession(t, nil)
	d := time.Now().Add(-time.Second)
	if !errors.Is(s.TrySendUntil(h, []byte{1}, d), os.ErrDeadlineExceeded) {
		t.Fatal("expired send")
	}
	if n, err := s.TryReadIntoUntil(make([]byte, 8), d); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(n, err)
	}
	if !errors.Is(s.TrySendUntil(h, []byte{1}, time.Time{}), ErrFramedRejected) {
		t.Fatal("zero deadline")
	}
	if n, err := s.TryReadIntoUntil(make([]byte, 8), time.Time{}); n != 0 || !errors.Is(err, ErrFramedRejected) {
		t.Fatal(n, err)
	}
	deadlineState(t, s, h, 0, 0, 0, false)
}

type deadlineSpy struct {
	net.Conn
	mu                 sync.Mutex
	rd, wr             []time.Time
	failSet, failClear bool
}

func (c *deadlineSpy) set(d time.Time, read bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if read {
		c.rd = append(c.rd, d)
	} else {
		c.wr = append(c.wr, d)
	}
	if (!d.IsZero() && c.failSet) || (d.IsZero() && c.failClear) {
		return io.ErrClosedPipe
	}
	if read {
		return c.Conn.SetReadDeadline(d)
	}
	return c.Conn.SetWriteDeadline(d)
}
func (c *deadlineSpy) SetReadDeadline(d time.Time) error  { return c.set(d, true) }
func (c *deadlineSpy) SetWriteDeadline(d time.Time) error { return c.set(d, false) }

func TestDeadlineFullDuplexAndClear(t *testing.T) {
	var spy *deadlineSpy
	s, peer, h := deadlineSession(t, func(c net.Conn) net.Conn { spy = &deadlineSpy{Conn: c}; return spy })
	d := time.Now().Add(time.Second)
	wr := make(chan error, 1)
	rd := make(chan error, 1)
	peerwr := make(chan error, 1)
	go func() { wr <- s.TrySendUntil(h, []byte{1, 2, 3}, d) }()
	go func() {
		n, e := s.TryReadIntoUntil(make([]byte, 8), d)
		if e == nil && n != 2 {
			e = io.ErrUnexpectedEOF
		}
		rd <- e
	}()
	go func() { peerwr <- WriteFrame(peer, []byte{4, 5}) }()
	if p, e := ReadFrame(peer); e != nil || len(p) != 3 {
		t.Fatal(p, e)
	}
	for _, ch := range []chan error{wr, rd, peerwr} {
		if e := <-ch; e != nil {
			t.Fatal(e)
		}
	}
	spy.mu.Lock()
	defer spy.mu.Unlock()
	for _, v := range [][]time.Time{spy.rd, spy.wr} {
		if len(v) != 2 || !v[0].Equal(d) || !v[1].IsZero() {
			t.Fatal(v)
		}
	}
	deadlineState(t, s, h, 3, 0, 3, false)
	if !s.Ack(h, 3) {
		t.Fatal("ack")
	}
}

func TestDeadlineActualTimeouts(t *testing.T) {
	for _, send := range []bool{false, true} {
		s, _, h := deadlineSession(t, nil)
		d := time.Now().Add(5 * time.Millisecond)
		var err error
		if send {
			err = s.TrySendUntil(h, []byte{1, 2, 3}, d)
		} else {
			n, e := s.TryReadIntoUntil(make([]byte, 8), d)
			err = e
			if n != 0 {
				t.Fatal(n)
			}
		}
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
		debt := uint64(0)
		if send {
			debt = 3
		}
		deadlineState(t, s, h, debt, 0, 0, true)
		if !s.Retire(h) {
			t.Fatal("retire")
		}
	}
}

// Hold an otherwise successful deadline-clear callback, after all frame bytes
// have crossed the actual pipe. Close or expiry must suppress publication.
type heldDeadlineClear struct {
	net.Conn
	entered, release chan struct{}
}

func (c *heldDeadlineClear) SetWriteDeadline(d time.Time) error {
	if d.IsZero() {
		close(c.entered)
		<-c.release
		return nil
	}
	return c.Conn.SetWriteDeadline(d)
}
func (c *heldDeadlineClear) SetReadDeadline(d time.Time) error {
	if d.IsZero() {
		close(c.entered)
		<-c.release
		return nil
	}
	return c.Conn.SetReadDeadline(d)
}
func TestDeadlineLateCompletion(t *testing.T) {
	for _, send := range []bool{false, true} {
		for _, closeEarly := range []bool{false, true} {
			var held *heldDeadlineClear
			s, peer, h := deadlineSession(t, func(c net.Conn) net.Conn {
				held = &heldDeadlineClear{c, make(chan struct{}), make(chan struct{})}
				return held
			})
			d := time.Now().Add(50 * time.Millisecond)
			if closeEarly {
				d = time.Now().Add(time.Second)
			}
			done := make(chan error, 1)
			if send {
				go func() { done <- s.TrySendUntil(h, []byte{1, 2, 3}, d) }()
				if _, e := ReadFrame(peer); e != nil {
					t.Fatal(e)
				}
			} else {
				go func() {
					n, e := s.TryReadIntoUntil(make([]byte, 8), d)
					if n != 0 {
						e = errors.New("late frame delivered")
					}
					done <- e
				}()
				if e := WriteFrame(peer, []byte{1, 2, 3}); e != nil {
					t.Fatal(e)
				}
			}
			select {
			case <-held.entered:
			case <-time.After(time.Second):
				t.Fatal("not held")
			}
			if send {
				if e := s.TrySendUntil(h, []byte{1}, time.Now().Add(time.Second)); !errors.Is(e, ErrFramedBusy) {
					t.Fatal("deadline ownership", e)
				}
			} else {
				if _, e := s.TryReadIntoUntil(make([]byte, 8), time.Now().Add(time.Second)); !errors.Is(e, ErrFramedReadBusy) {
					t.Fatal("deadline ownership", e)
				}
			}
			if closeEarly {
				if e := s.Close(); e != nil {
					t.Fatal(e)
				}
				if s.Retire(h) {
					t.Fatal("retired active operation")
				}
			} else {
				time.Sleep(time.Until(d) + time.Millisecond)
			}
			if send {
				if s.Ack(h, 3) {
					t.Fatal("premature ack")
				}
				if _, p, _ := s.Outstanding(); p != 3 {
					t.Fatal("lost physical pin")
				}
			}
			close(held.release)
			e := <-done
			if closeEarly {
				if !errors.Is(e, ErrFramedRejected) {
					t.Fatal(e)
				}
			} else if !errors.Is(e, os.ErrDeadlineExceeded) {
				t.Fatal(e)
			}
			debt := uint64(0)
			if send {
				debt = 3
			}
			deadlineState(t, s, h, debt, 0, 0, true)
			if !s.Retire(h) {
				t.Fatal("retire")
			}
		}
	}
}

func TestDeadlineSetterFailure(t *testing.T) {
	for _, send := range []bool{false, true} {
		for _, clear := range []bool{false, true} {
			s, peer, h := deadlineSession(t, func(c net.Conn) net.Conn { return &deadlineSpy{Conn: c, failSet: !clear, failClear: clear} })
			done := make(chan error, 1)
			d := time.Now().Add(time.Second)
			if send {
				go func() { done <- s.TrySendUntil(h, []byte{1, 2, 3}, d) }()
				if clear {
					if _, e := ReadFrame(peer); e != nil {
						t.Fatal(e)
					}
				}
			} else {
				go func() {
					n, e := s.TryReadIntoUntil(make([]byte, 8), d)
					if n != 0 {
						e = errors.New("delivered")
					}
					done <- e
				}()
				if clear {
					if e := WriteFrame(peer, []byte{1, 2, 3}); e != nil {
						t.Fatal(e)
					}
				}
			}
			if e := <-done; !errors.Is(e, io.ErrClosedPipe) {
				t.Fatal(e)
			}
			debt := uint64(0)
			if send {
				debt = 3
			}
			deadlineState(t, s, h, debt, 0, 0, true)
			if !s.Retire(h) {
				t.Fatal("retire")
			}
		}
	}
}

// Legacy send must also reject successful I/O returned after a session close.
type heldLegacyWrite struct {
	net.Conn
	calls            int
	entered, release chan struct{}
}

func (c *heldLegacyWrite) Write(p []byte) (int, error) {
	n, e := c.Conn.Write(p)
	c.calls++
	if c.calls == 2 {
		close(c.entered)
		<-c.release
	}
	return n, e
}
func TestDeadlineLegacyLateWrite(t *testing.T) {
	var held *heldLegacyWrite
	s, peer, h := deadlineSession(t, func(c net.Conn) net.Conn {
		held = &heldLegacyWrite{Conn: c, entered: make(chan struct{}), release: make(chan struct{})}
		return held
	})
	done := make(chan error, 1)
	go func() { done <- s.TrySend(h, []byte{1, 2, 3}) }()
	if _, e := ReadFrame(peer); e != nil {
		t.Fatal(e)
	}
	select {
	case <-held.entered:
	case <-time.After(time.Second):
		t.Fatal("not held")
	}
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	if s.Retire(h) {
		t.Fatal("early retirement")
	}
	close(held.release)
	if e := <-done; !errors.Is(e, ErrFramedRejected) {
		t.Fatal(e)
	}
	deadlineState(t, s, h, 3, 0, 0, true)
	if !s.Retire(h) {
		t.Fatal("retire")
	}
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }
func TestDeadlineReadProgress(t *testing.T) {
	d := time.Now().Add(time.Second)
	p := make([]byte, 8)
	calls := 0
	n, e := readBefore(readFunc(func(b []byte) (int, error) { calls++; b[0] = byte(calls); return 1, nil }), p, d)
	if n != 8 || e != nil || calls != 8 || p[7] != 8 {
		t.Fatal(n, e, calls, p)
	}
	for _, k := range []int{-1, 9, 0} {
		n, e = readBefore(readFunc(func([]byte) (int, error) { return k, nil }), p, d)
		if n != 0 || e == nil || (k == 0 && !errors.Is(e, io.ErrNoProgress)) {
			t.Fatal(k, n, e)
		}
	}
}
