package proxy

// Ledger serializes logical stream credit through a single trusted owner.
// Handles are host capabilities, never decoded from network input.
type Direction uint8
const ( Forward Direction = iota; Reverse )
type key struct { direction Direction; id uint64 }
type Handle struct { key key; owner *Ledger; generation uint64 }
type stream struct { handle Handle; credit *Credit; closing bool }
type Ledger struct { self *Ledger; streams map[key]*stream; maxStreams int; maxBytes, used, generation uint64 }
func NewLedger(maxStreams int, maxBytes uint64) *Ledger {
 if maxStreams < 1 || maxStreams > 65536 { return nil }
 l:=&Ledger{streams:make(map[key]*stream),maxStreams:maxStreams,maxBytes:maxBytes}; l.self=l; return l
}
func (l *Ledger) Open(d Direction,id,window uint64) (Handle,bool) {
 k:=key{d,id}; if l==nil || l.self!=l || d>Reverse || id==0 || window>l.maxBytes || len(l.streams)>=l.maxStreams || l.streams[k]!=nil || l.generation==^uint64(0) {return Handle{},false}
 l.generation++; h:=Handle{k,l,l.generation}; l.streams[k]=&stream{handle:h,credit:NewCredit(window)}; return h,true
}
func (l *Ledger) resolve(h Handle) *stream {if l==nil || l.self!=l{return nil};s:=l.streams[h.key];if s==nil || s.handle!=h {return nil};return s}
func (l *Ledger) Reserve(h Handle,n uint64) bool {s:=l.resolve(h);if s==nil || s.closing || n>l.maxBytes-l.used || !s.credit.Reserve(n) {return false};l.used+=n;return true}
func (l *Ledger) Ack(h Handle,offset uint64) bool {s:=l.resolve(h);if s==nil || s.closing {return false};before:=s.credit.Outstanding();if !s.credit.Ack(offset){return false};l.used-=before-s.credit.Outstanding();return true}
// BeginClose rejects new operations without releasing retained bytes or the slot.
func (l *Ledger) BeginClose(h Handle) bool {s:=l.resolve(h);if s==nil{return false};s.closing=true;return true}
// Trusted owner must confirm actual disposal before invoking this method.
func (l *Ledger) RetireAfterDisposal(h Handle) bool {s:=l.resolve(h);if s==nil || !s.closing{return false};l.used-=s.credit.Outstanding();delete(l.streams,h.key);return true}
func (l *Ledger) Outstanding() uint64 {return l.used}
