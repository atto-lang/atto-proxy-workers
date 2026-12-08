package proxy

// AckRole is the local endpoint role, established by the authenticated channel,
// never selected from an inbound frame.
type AckRole uint8

const (
	AckInitiator AckRole = iota
	AckResponder
)

// EnableRoleAckAuth binds the receiver to the peer's derived role key. The
// trusted caller supplies a fresh authenticated exporter and context hash.
// No rekey or role change is allowed on an existing enabled session.
func (s *FramedSession) EnableRoleAckAuth(exporter, context [32]byte, local AckRole) bool {
	if local != AckInitiator && local != AckResponder {
		return false
	}
	keys, ok := DeriveSessionKeysV1(exporter, context)
	if !ok {
		return false
	}
	peer := keys.ResponderACK
	if local == AckResponder {
		peer = keys.InitiatorACK
	}
	return s.EnableAckAuth(keys.Session, peer)
}
