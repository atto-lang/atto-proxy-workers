package main
import (
 "os"
 proxy "github.com/atto-lang/atto-proxy-workers/sdk/golang"
)
func main() {
 p,e:=proxy.ReadFrame(os.Stdin); if e!=nil {os.Exit(2)}
 if e=proxy.WriteFrame(os.Stdout,p); e!=nil {os.Exit(3)}
}
