package proxy

import (
 "encoding/binary"
 "errors"
 "testing"
)

var errBodyProbe = errors.New("body probe")

type boundaryReader struct {
 header [4]byte
 calls int
 bodySize int
}
func (r *boundaryReader) Read(p []byte) (int,error) {
 r.calls++
 if r.calls==1 { return copy(p,r.header[:]),nil }
 r.bodySize=len(p)
 return 0,errBodyProbe
}

// The unsigned 32-bit length predicate is constant across each high-word
// interval except the low-word zero boundary at high words 0 and 16.
// Check every high word against representatives of the low-word intervals.
func TestHeaderPartition(t *testing.T) {
 accepted,rejected:=0,0
 for high:=uint32(0);high<=0xffff;high++ {
  for _,low:=range []uint32{0,1,0xffff} {
   n:=(high<<16)|low
   r:=&boundaryReader{}
   binary.BigEndian.PutUint32(r.header[:],n)
   p,e:=ReadFrame(r)
   valid:=(high==0&&low!=0)||(high>0&&high<16)||(high==16&&low==0)
   if p!=nil || e==nil { t.Fatalf("unexpected success: %08x",n) }
   if valid {
    accepted++
    if !errors.Is(e,errBodyProbe)||r.calls!=2||r.bodySize!=int(n) {t.Fatalf("bad admitted header %08x: calls=%d size=%d err=%v",n,r.calls,r.bodySize,e)}
   } else {
    rejected++
    if errors.Is(e,errBodyProbe)||r.calls!=1||r.bodySize!=0 {t.Fatalf("invalid header read body: %08x",n)}
   }
  }
 }
 t.Logf("%d partition representatives: %d admitted to body read, %d rejected before body read",accepted+rejected,accepted,rejected)
}
