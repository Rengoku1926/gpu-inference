package worker

import (
	"math/rand/v2"
	"time"
)

// Backoff returns the wait before retry number attempt (1 = first retry):
// exponential from base, capped at max, with "equal jitter" (half fixed,
// half random) so failed jobs don't all retry in the same instant.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := base
	for i := 1; i < attempt && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + rand.N(half+1)
}
