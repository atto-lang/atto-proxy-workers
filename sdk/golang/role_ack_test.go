package proxy

import (
	"net"
	"testing"
)

func TestRoleAckBinding(t *testing.T) {
	for _, local := range []AckRole{AckInitiator, AckResponder} {
		for _, context := range [][32]byte{{2}, {3}} {
			a, b := net.Pipe()
			s := NewFramedSession(a, 1, 8)
			e := [32]byte{1}
			k, ok := DeriveSessionKeysV1(e, context)
			if !ok || s.EnableRoleAckAuth(e, context, 2) || s.EnableRoleAckAuth([32]byte{}, context, local) || !s.EnableRoleAckAuth(e, context, local) || s.EnableRoleAckAuth(e, context, local) {
				t.Fatal("configuration")
			}
			h, ok := s.OpenAuthenticated(Forward, 1, 8, 1)
			if !ok {
				t.Fatal("open")
			}
			done := make(chan error, 1)
			go func() { done <- s.TrySend(h, []byte{1, 2, 3}) }()
			if _, err := ReadFrame(b); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			own, peer := k.InitiatorACK, k.ResponderACK
			if local == AckResponder {
				own, peer = peer, own
			}
			oldContext := context
			oldContext[0] ^= 1
			old, _ := DeriveSessionKeysV1(e, oldContext)
			oldPeer := old.ResponderACK
			if local == AckResponder {
				oldPeer = old.InitiatorACK
			}
			if s.AckEnvelope(envelope(k.Session, own, 0, 1, 1, 3)) || s.AckEnvelope(envelope(old.Session, oldPeer, 0, 1, 1, 3)) || s.AckEnvelope(envelope(k.Session, oldPeer, 0, 1, 1, 3)) || s.Ack(h, 3) {
				t.Fatal("reflection, old context or raw ACK")
			}
			if u, p, z := s.Outstanding(); u != 3 || p != 0 || z {
				t.Fatal(u, p, z)
			}
			good := envelope(k.Session, peer, 0, 1, 1, 3)
			if !s.AckEnvelope(good) || !s.AckEnvelope(good) {
				t.Fatal("peer ACK")
			}
			if err := s.Close(); err != nil || s.AckEnvelope(good) || !s.Retire(h) {
				t.Fatal("close", err)
			}
			b.Close()
		}
	}
}
