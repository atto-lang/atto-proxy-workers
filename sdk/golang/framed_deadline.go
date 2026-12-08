package proxy

import (
	"io"
	"os"
	"time"
)

func deadlineExpired(d time.Time) bool {
	return !d.IsZero() && !time.Now().Before(d)
}

func writeBefore(w io.Writer, p []byte, d time.Time) (int, error) {
	if deadlineExpired(d) {
		return 0, os.ErrDeadlineExceeded
	}
	return writeStrict(w, p)
}

// The legacy path retains io.ReadFull behavior. The timed path checks expiry
// at each partial read, rejects invalid counts, and rejects no-progress reads.
func readBefore(r io.Reader, p []byte, d time.Time) (int, error) {
	if d.IsZero() {
		return io.ReadFull(r, p)
	}
	n := 0
	for n < len(p) {
		if deadlineExpired(d) {
			return n, os.ErrDeadlineExceeded
		}
		k, err := r.Read(p[n:])
		if k < 0 || k > len(p)-n {
			return n, ErrFramedRejected
		}
		n += k
		if err != nil {
			return n, err
		}
		if k == 0 {
			return n, io.ErrNoProgress
		}
	}
	return n, nil
}
