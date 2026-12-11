package proxy

import (
	"io"
	"net"
	"testing"
	"time"
)

func TestSessionPoison(t *testing.T) {
	const count = 248832
	checks := 0
	for code := 0; code < count; code++ {
		l := NewLedger(2, 2)
		a, _ := l.Open(Forward, 1, 1)
		b, _ := l.Open(Reverse, 1, 1)
		hs := [2]Handle{a, b}
		p, _ := l.AdmitSend(a, 1)
		q, _ := l.AdmitSend(b, 1)
		ps := [2]Pin{p, q}
		live := [2]bool{true, true}
		pending := [2]bool{true, true}
		acked := [2]bool{}
		poison := false
		x := code
		for step := 0; step < 5; step++ {
			op := x % 12
			x /= 12
			i := op / 6
			k := op % 6
			var want, got bool
			switch k {
			case 0:
				want = true
				got = l.PoisonSession()
				poison = true
			case 1:
				want = false
				got = l.FinishFramedSend(ps[i], 2, false)
			case 2:
				want = pending[i]
				got = l.FinishFramedSend(ps[i], 1, true)
				if want {
					pending[i] = false
				}
			case 3:
				want = pending[i]
				got = l.FinishFramedSend(ps[i], 0, false)
				if want {
					pending[i] = false
					poison = true
				}
			case 4:
				want = live[i] && !poison
				got = l.Ack(hs[i], 1)
				if want {
					acked[i] = true
				}
			case 5:
				want = live[i] && poison && !pending[i]
				got = l.RetireAfterDisposal(hs[i])
				if want {
					live[i] = false
				}
			}
			var logical, physical uint64
			for z := 0; z < 2; z++ {
				if live[z] && !acked[z] {
					logical++
				}
				if pending[z] {
					physical++
				}
			}
			if got != want || l.Outstanding() != logical || l.PhysicalBytes() != physical || l.IsPoisoned() != poison {
				t.Fatalf("history %d step %d", code, step)
			}
			checks++
		}
	}
	t.Logf("%d histories %d transitions", count, checks)
}
func TestSessionFenceBoundary(t *testing.T) {
	l := NewLedger(3, 4)
	a, _ := l.Open(Forward, 1, 4)
	b, _ := l.Open(Reverse, 1, 4)
	p, _ := l.AdmitSend(a, 1)
	q, _ := l.AdmitSend(b, 1)
	ctrl, _ := l.PinPhysical(b)
	if l.FinishFramedSend(p, 2, false) || l.IsPoisoned() {
		t.Fatal("invalid completion")
	}
	if !l.FinishFramedSend(p, 0, false) || !l.IsPoisoned() || l.PhysicalBytes() != 1 || l.Outstanding() != 2 {
		t.Fatal("fence debt")
	}
	if _, ok := l.Open(Forward, 2, 1); ok {
		t.Fatal("open")
	}
	if _, ok := l.PinPhysical(b); ok {
		t.Fatal("pin")
	}
	if _, ok := l.AdmitSend(b, 1); ok {
		t.Fatal("admit")
	}
	if l.Reserve(b, 1) || l.Ack(b, 1) || l.RetireAfterDisposal(b) {
		t.Fatal("sibling fence")
	}
	if !l.RetireAfterDisposal(a) || !l.FinishFramedSend(q, 1, true) || l.RetireAfterDisposal(b) || !l.SettlePhysical(ctrl) || !l.RetireAfterDisposal(b) || !l.IsPoisoned() || l.Outstanding() != 0 || l.PhysicalBytes() != 0 {
		t.Fatal("drain")
	}
	if _, ok := l.Open(Forward, 1, 1); ok {
		t.Fatal("reopen")
	}
}

// Two actual writes on one byte stream. A partial frame must fence the sibling
// and preserve its charge until the sibling write returns too.
func TestSharedPipePoison(t *testing.T) {
	l := NewLedger(3, 8)
	a, _ := l.Open(Forward, 1, 4)
	b, _ := l.Open(Reverse, 1, 4)
	p, _ := l.AdmitSend(a, 4)
	q, _ := l.AdmitSend(b, 4)
	writer, reader := net.Pipe()
	defer writer.Close()
	defer reader.Close()
	deadline := time.Now().Add(3 * time.Second)
	if writer.SetDeadline(deadline) != nil || reader.SetDeadline(deadline) != nil {
		t.Fatal("deadline")
	}
	type result struct {
		n   int
		err error
	}
	first := make(chan result, 1)
	second := make(chan result, 1)
	go func() { n, e := writer.Write([]byte{0, 0, 0, 4}); first <- result{n, e} }()
	buf := make([]byte, 2)
	if _, e := io.ReadFull(reader, buf); e != nil {
		t.Fatal(e)
	}
	go func() { n, e := writer.Write([]byte{0, 0, 0, 4}); second <- result{n, e} }()
	if e := writer.Close(); e != nil {
		t.Fatal(e)
	}
	r := <-first
	if r.n != 2 || r.err == nil {
		t.Fatalf("first %+v", r)
	}
	if !l.FinishFramedSend(p, uint64(r.n), false) || !l.IsPoisoned() || l.PhysicalBytes() != 4 || l.Outstanding() != 8 || l.RetireAfterDisposal(b) {
		t.Fatal("sibling charge lost")
	}
	if _, ok := l.AdmitSend(b, 1); ok {
		t.Fatal("sibling send")
	}
	if _, ok := l.Open(Forward, 2, 1); ok {
		t.Fatal("session reused")
	}
	r = <-second
	if r.n != 0 || r.err == nil {
		t.Fatalf("second %+v", r)
	}
	if !l.FinishFramedSend(q, uint64(r.n), false) || !l.RetireAfterDisposal(a) || !l.RetireAfterDisposal(b) || l.Outstanding() != 0 || l.PhysicalBytes() != 0 {
		t.Fatal("drain failed")
	}
}
