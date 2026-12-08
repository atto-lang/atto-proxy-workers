package proxy
import ("encoding/binary"; "io"; "errors")
const MaxFrame = 1 << 20
func ReadFrame(r io.Reader)([]byte,error){var h [4]byte; if _,e:=io.ReadFull(r,h[:]);e!=nil{return nil,e}; n:=binary.BigEndian.Uint32(h[:]);if n==0||n>MaxFrame{return nil,errors.New("invalid length")}; b:=make([]byte,int(n));_,e:=io.ReadFull(r,b);if e!=nil{return nil,e};return b,nil}
func WriteFrame(w io.Writer,b []byte)error{if len(b)==0||len(b)>MaxFrame{return errors.New("invalid length")};var h [4]byte;binary.BigEndian.PutUint32(h[:],uint32(len(b)));for _,p:=range [][]byte{h[:],b}{n,e:=w.Write(p);if e!=nil{return e};if n!=len(p){return io.ErrShortWrite}};return nil}
