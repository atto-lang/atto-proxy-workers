package proxy

// Credit is a single-owner, session-scoped stream window. The caller must
// serialize access, authenticate the peer and bind it to one stream identity.
// Acknowledgments are cumulative consumed-byte offsets, not new grants.
type Credit struct {
	window, sent, acked uint64
	closed bool
}

func NewCredit(window uint64) *Credit { return &Credit{window: window} }
func (c *Credit) Reserve(n uint64) bool {
	if c.closed || n == 0 || n > c.window-(c.sent-c.acked) || n > ^uint64(0)-c.sent { return false }
	c.sent += n
	return true
}
func (c *Credit) Ack(offset uint64) bool {
	if c.closed || offset < c.acked || offset > c.sent { return false }
	c.acked = offset
	return true
}
func (c *Credit) Close() { c.closed = true }
func (c *Credit) Outstanding() uint64 { return c.sent-c.acked }
