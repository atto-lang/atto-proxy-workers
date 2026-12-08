package proxy

import (
	"math"
	"sync"
	"testing"
)

func TestPublicationHistories(t *testing.T) {
	for h := 0; h < 100000; h++ {
		code := h
		g := NewPublicationGate(1, 2)
		foreign := NewPublicationGate(1, 2).BeginTransition(2)
		var ticket *PublicationTransition
		var slots [2]*PublicationPermit
		var held [2]bool
		epoch, target, live := int64(1), int64(0), 0
		for i := 0; i < 5; i++ {
			a := code % 10
			code /= 10
			switch {
			case a < 4:
				slot := a % 2
				writer := int64(1 + a/2)
				if !held[slot] {
					want := target == 0 && writer == epoch && live < 2
					slots[slot] = g.TryAcquire(writer)
					if (slots[slot] != nil) != want {
						t.Fatal(h, i, "acquire")
					}
					if want {
						held[slot] = true
						live++
					}
				}
			case a < 6:
				slot := a - 4
				if slots[slot] != nil {
					copy := *slots[slot]
					copy.Close()
					slots[slot].Close()
				}
				if held[slot] {
					held[slot] = false
					live--
				}
			case a < 8:
				next := int64(a - 4)
				want := target == 0 && next > epoch
				got := g.BeginTransition(next)
				if (got != nil) != want {
					t.Fatal(h, i, "begin")
				}
				if want {
					ticket = got
					target = next
				}
			default:
				want := a == 8 && target != 0 && live == 0
				if g.IsDrained(ticket) != (target != 0 && live == 0) {
					t.Fatal(h, i, "drain")
				}
				use := ticket
				if a == 9 {
					use = foreign
				}
				if g.Activate(use, target) != want {
					t.Fatal(h, i, "activate")
				}
				if want {
					epoch = target
					target = 0
				}
			}
			e, n := g.Snapshot()
			if e != epoch || n != live {
				t.Fatal(h, i, "state")
			}
		}
	}
	t.Log("PASS histories=100000 transitions=500000")
}
func TestPublicationRaces(t *testing.T) {
	for i := 0; i < 128; i++ {
		g := NewPublicationGate(1, 1)
		start := make(chan struct{})
		var w sync.WaitGroup
		w.Add(2)
		var p *PublicationPermit
		var ticket *PublicationTransition
		go func() { defer w.Done(); <-start; p = g.TryAcquire(1) }()
		go func() { defer w.Done(); <-start; ticket = g.BeginTransition(2) }()
		close(start)
		w.Wait()
		if ticket == nil || g.TryAcquire(1) != nil || g.TryAcquire(2) != nil {
			t.Fatal("admission")
		}
		if p != nil {
			if g.IsDrained(ticket) || g.Activate(ticket, 2) {
				t.Fatal("early activation")
			}
			copy := *p
			copy.Close()
			p.Close()
		}
		if !g.IsDrained(ticket) || g.Activate(ticket, 1) || g.Activate(ticket, 3) || !g.Activate(ticket, 2) || g.Activate(ticket, 2) || g.TryAcquire(1) != nil {
			t.Fatal("transition")
		}
		p = g.TryAcquire(2)
		if p == nil || g.TryAcquire(2) != nil {
			t.Fatal("capacity")
		}
		p.Close()
		e, n := g.Snapshot()
		if e != 2 || n != 0 {
			t.Fatal("final state")
		}
	}
	end := NewPublicationGate(math.MaxInt64, 1)
	if end.BeginTransition(math.MaxInt64) != nil || end.BeginTransition(math.MinInt64) != nil {
		t.Fatal("exhaustion")
	}
	var zero PublicationGate
	if zero.TryAcquire(1) != nil || zero.BeginTransition(2) != nil || zero.Activate(nil, 2) {
		t.Fatal("zero")
	}
	t.Log("PASS concurrent_races=128")
}
