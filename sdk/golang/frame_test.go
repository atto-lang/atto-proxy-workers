package proxy
import("bytes";"testing")
func TestFrame(t *testing.T){var b bytes.Buffer;if e:=WriteFrame(&b,[]byte("{}"));e!=nil{t.Fatal(e)};p,e:=ReadFrame(&b);if e!=nil||string(p)!="{}"{t.Fatal(p,e)}}
func TestInvalid(t *testing.T){for _,b:=range [][]byte{{0,0,0,0},{0,16,0,1},{255,255,255,255},{0,0,0,2,1}}{if _,e:=ReadFrame(bytes.NewReader(b));e==nil{t.Fatal(b)}}}
