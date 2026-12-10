package proxy

import (
	"math/big"
	"math/rand"
	"testing"
)

// Independent arbitrary-precision oracle: recompute global charge, never
// perform unsigned subtraction until checking the corresponding inequality.
func TestLedgerBoundaryOracle(t *testing.T) {
	type entry struct {
		active, closing   bool
		serial            uint64
		sent, ack, window *big.Int
	}
	const max = ^uint64(0)
	vals := []uint64{0, 1, 2, 3, 7, 1<<63 - 1, 1 << 63, max - 1, max}
	rng := rand.New(rand.NewSource(2601210))
	comparisons := 0
	for trial := 0; trial < 2048; trial++ {
		budget := vals[trial%len(vals)]
		l := NewLedger(2, budget)
		foreign := NewLedger(2, budget)
		var slots [2]entry
		var handles [2]Handle
		var stale [2]Handle
		var foreignHandles [2]Handle
		var seq uint64
		for i := 0; i < 2; i++ {
			foreignHandles[i], _ = foreign.Open(Direction(i), 1, 0)
		}
		for step := 0; step < 64; step++ {
			i := rng.Intn(2)
			op := rng.Intn(7)
			amount := vals[rng.Intn(len(vals))]
			e := &slots[i]
			v := new(big.Int).SetUint64(amount)
			total := func() *big.Int {
				x := new(big.Int)
				for j := range slots {
					s := &slots[j]
					if s.active {
						x.Add(x, new(big.Int).Sub(s.sent, s.ack))
					}
				}
				return x
			}
			before := total()
			cap := new(big.Int).SetUint64(budget)
			var got, want bool
			switch op {
			case 0:
				want = !e.active && amount <= budget
				var h Handle
				h, got = l.Open(Direction(i), 1, amount)
				if want {
					seq++
					if h.generation != seq {
						t.Fatalf("fresh generation %d expected %d", h.generation, seq)
					}
					stale[i] = handles[i]
					handles[i] = h
					*e = entry{active: true, serial: seq, sent: new(big.Int), ack: new(big.Int), window: v}
				}
			case 1:
				if e.active && !e.closing && amount != 0 {
					local := new(big.Int).Add(new(big.Int).Sub(e.sent, e.ack), v)
					next := new(big.Int).Add(e.sent, v)
					want = local.Cmp(e.window) <= 0 && new(big.Int).Add(before, v).Cmp(cap) <= 0 && next.BitLen() <= 64
				}
				got = l.Reserve(handles[i], amount)
				if want {
					e.sent.Add(e.sent, v)
				}
			case 2:
				want = e.active && !e.closing && v.Cmp(e.ack) >= 0 && v.Cmp(e.sent) <= 0
				got = l.Ack(handles[i], amount)
				if want {
					e.ack.Set(v)
				}
			case 3:
				want = e.active
				got = l.BeginClose(handles[i])
				if want {
					e.closing = true
				}
			case 4:
				want = e.active && e.closing
				got = l.RetireAfterDisposal(handles[i])
				if want {
					e.active = false
				}
			case 5:
				got = l.Reserve(stale[i], amount)
			case 6:
				got = l.Ack(foreignHandles[i], amount)
			}
			if got != want || total().Cmp(new(big.Int).SetUint64(l.Outstanding())) != 0 {
				t.Fatalf("trial %d step %d op %d got %v/%d want %v/%s", trial, step, op, got, l.Outstanding(), want, total())
			}
			comparisons++
		}
	}
	t.Logf("2048 histories, %d arbitrary-precision oracle comparisons", comparisons)
}

func TestLedgerUnsignedExhaustionAndReuse(t *testing.T) {
	const max = ^uint64(0)
	l := NewLedger(2, max)
	a, _ := l.Open(Forward, 1, max)
	b, _ := l.Open(Reverse, 1, max)
	if !l.Reserve(a, max) || l.Reserve(b, 1) || !l.Ack(a, max-1) || !l.Reserve(b, max-1) || l.Reserve(a, 1) || l.Outstanding() != max {
		t.Fatal("unsigned aggregate or serial overflow")
	}
	if !l.BeginClose(a) || l.Ack(a, max) || l.Outstanding() != max || !l.RetireAfterDisposal(a) || l.Outstanding() != max-1 {
		t.Fatal("close/disposal charge")
	}
	c, ok := l.Open(Forward, 1, 1)
	if !ok || c.generation == a.generation || l.Reserve(a, 1) || !l.Reserve(c, 1) || l.Outstanding() != max {
		t.Fatal("stale reuse or aggregate accounting")
	}
	if !l.BeginClose(c) || !l.RetireAfterDisposal(c) || l.RetireAfterDisposal(c) || l.Outstanding() != max-1 {
		t.Fatal("double retirement")
	}
}
