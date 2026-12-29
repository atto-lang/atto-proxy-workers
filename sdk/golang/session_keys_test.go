package proxy

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestSessionKeysV1(t *testing.T) {
	h := sha256.New()
	for i := 0; i < 256; i++ {
		var e, c [32]byte
		for j := range e {
			e[j] = byte(i + 3*j)
			c[j] = byte(7*i + 11*j + 1)
		}
		k, ok := DeriveSessionKeysV1(e, c)
		if !ok {
			t.Fatal(i)
		}
		h.Write(k.Session[:])
		h.Write(k.InitiatorACK[:])
		h.Write(k.ResponderACK[:])
		c[0] ^= 1
		other, ok := DeriveSessionKeysV1(e, c)
		if !ok || other.Session == k.Session || other.InitiatorACK == k.InitiatorACK || other.ResponderACK == k.ResponderACK {
			t.Fatal("context binding", i)
		}
	}
	if hex.EncodeToString(h.Sum(nil)) != "3cecec9b4cce4bbde73863756b06403f392354c19adb4a54978d96c32d919145" {
		t.Fatal("vector mismatch")
	}
	if _, ok := DeriveSessionKeysV1([32]byte{}, [32]byte{1}); ok {
		t.Fatal("zero exporter")
	}
	if _, ok := DeriveSessionKeysV1([32]byte{1}, [32]byte{}); ok {
		t.Fatal("zero context")
	}
}
