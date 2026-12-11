package proxy

import (
	"crypto/hmac"
	"crypto/sha256"
)

// SessionKeysV1 derives independent ACK signing keys for canonical initiator
// and responder roles. Exporter MUST come from an authenticated fresh channel;
// transcript MUST be the agreed authenticated context hash. Not a handshake.
type SessionKeysV1 struct {
	Session                    [16]byte
	InitiatorACK, ResponderACK [32]byte
}

func sessionMAC(key []byte, data []byte) [32]byte {
	m := hmac.New(sha256.New, key)
	m.Write(data)
	var out [32]byte
	copy(out[:], m.Sum(nil))
	return out
}
func DeriveSessionKeysV1(exporter, transcript [32]byte) (SessionKeysV1, bool) {
	if exporter == [32]byte{} || transcript == [32]byte{} {
		return SessionKeysV1{}, false
	}
	prk := sessionMAC(transcript[:], exporter[:])
	expand := func(label string) [32]byte { return sessionMAC(prk[:], append([]byte(label), 1)) }
	sid := expand("ATTO-PROXY-V1/session-id")
	var k SessionKeysV1
	copy(k.Session[:], sid[:16])
	k.InitiatorACK = expand("ATTO-PROXY-V1/ack/initiator")
	k.ResponderACK = expand("ATTO-PROXY-V1/ack/responder")
	if k.Session == [16]byte{} || k.InitiatorACK == [32]byte{} || k.ResponderACK == [32]byte{} || k.InitiatorACK == k.ResponderACK {
		return SessionKeysV1{}, false
	}
	return k, true
}
