package proxy

import "testing"

type abstractStream struct {sent,ack uint64; phase uint8}
func TestLedgerHistories(t *testing.T) {
 checks:=0
 for budget:=uint64(0);budget<=3;budget++ {
  for code:=0;code<65536;code++ {
   l:=NewLedger(2,budget);a,_:=l.Open(Forward,1,budget);b,_:=l.Open(Reverse,1,budget);hs:=[2]Handle{a,b};var m [2]abstractStream
   x:=code
   for step:=0;step<4;step++ {
    op:=x%16;x/=16;i:=op/8;k:=op%8;s:=&m[i];total:=m[0].sent-m[0].ack+m[1].sent-m[1].ack;var want,got bool
    switch {
    case k<3: n:=uint64(k);want=s.phase==0&&n>0&&total+n<=budget;got=l.Reserve(hs[i],n);if want{s.sent+=n}
    case k<6: n:=uint64(k-3);want=s.phase==0&&n>=s.ack&&n<=s.sent;got=l.Ack(hs[i],n);if want{s.ack=n}
    case k==6:want=s.phase!=2;got=l.BeginClose(hs[i]);if want{s.phase=1}
    default:want=s.phase==1;got=l.RetireAfterDisposal(hs[i]);if want{s.phase=2;s.ack=s.sent}
    }
    expected:=m[0].sent-m[0].ack+m[1].sent-m[1].ack
    if got!=want || l.Outstanding()!=expected {t.Fatalf("budget=%d history=%d step=%d got=%v/%d want=%v/%d",budget,code,step,got,l.Outstanding(),want,expected)};checks++
   }
  }
 }
 t.Logf("%d histories, %d transitions",4*65536,checks)
}
func TestLedgerFences(t *testing.T) {
 l:=NewLedger(1,3);a,_:=l.Open(Forward,1,3);if !l.Reserve(a,3)||l.RetireAfterDisposal(a)||!l.BeginClose(a)||l.Outstanding()!=3||l.Ack(a,3)||l.Reserve(a,1){t.Fatal("premature release")};if _,ok:=l.Open(Forward,1,3);ok{t.Fatal("early reuse")};if !l.RetireAfterDisposal(a)||l.Outstanding()!=0{t.Fatal("retirement")};b,_:=l.Open(Forward,1,3);other:=NewLedger(1,3);first,_:=other.Open(Forward,1,3);other.BeginClose(first);other.RetireAfterDisposal(first);foreign,_:=other.Open(Forward,1,3);if l.Reserve(a,1)||l.Reserve(foreign,1)||l.BeginClose(a)||l.RetireAfterDisposal(a)||!l.Reserve(b,3){t.Fatal("identity fence")}
 copied:=*l;if copied.Reserve(b,1)||copied.Ack(b,3)||copied.BeginClose(b){t.Fatal("copied ledger authority")};if _,ok:=copied.Open(Reverse,2,0);ok{t.Fatal("copied ledger open")};l.generation=^uint64(0);l.BeginClose(b);l.RetireAfterDisposal(b);if _,ok:=l.Open(Reverse,1,1);ok{t.Fatal("generation wrap")}
}
