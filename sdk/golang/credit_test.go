package proxy

import "testing"

type modelState struct { sent, acked uint64; closed bool }
func TestCreditModel(t *testing.T) {
	checks, states := 0, 0
	for window:=uint64(0);window<=4;window++ {
		front:=map[modelState]bool{{}:true}; seen:=map[modelState]bool{{}:true}
		for depth:=0;depth<8;depth++ {
			next:=map[modelState]bool{}
			for s:=range front {
				for kind:=0;kind<3;kind++ {
					for n:=uint64(0);n<=6;n++ {
						c:=Credit{window:window,sent:s.sent,acked:s.acked,closed:s.closed}; want:=s; ok:=false; var got bool
						switch kind {
						case 0: ok=!s.closed && n>0 && s.sent+n<=s.acked+window; if ok {want.sent+=n}; got=c.Reserve(n)
						case 1: ok=!s.closed && n>=s.acked && n<=s.sent; if ok {want.acked=n}; got=c.Ack(n)
						case 2: ok=true; want.closed=true; c.Close(); got=true
						}
						actual:=modelState{c.sent,c.acked,c.closed}
						if got!=ok || actual!=want || c.Outstanding()>window {t.Fatalf("window=%d state=%+v op=%d arg=%d got=%+v want=%+v",window,s,kind,n,actual,want)}
						checks++; if !seen[actual] {seen[actual]=true;next[actual]=true}
					}
				}
			}
			front=next
		}
		states+=len(seen)
	}
	t.Logf("%d states; %d transition comparisons",states,checks)
}
func TestCreditOverflowAndReplay(t *testing.T) {
	max:=^uint64(0); c:=Credit{window:4,sent:max-1,acked:max-3}
	if c.Reserve(2) || !c.Reserve(1) || c.Reserve(1) || !c.Ack(max) || !c.Ack(max) || c.Ack(max-1) || c.Reserve(1) {t.Fatal("overflow or replay accepted")}
	c.Close();if c.Ack(max)||c.Reserve(1){t.Fatal("closed stream accepted operation")}
}
