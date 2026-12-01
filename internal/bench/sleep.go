package bench

import "time"

// SleepCheck notices the machine sleeping during a measurement. Go's
// monotonic clock stops during sleep (on macOS and Linux), so a run cut up by
// sleep looks like a short, slow one. The wall clock keeps going.
type SleepCheck struct {
	start time.Time
}

func NewSleepCheck() *SleepCheck { return &SleepCheck{start: time.Now()} }

// Slept is how far the two clocks have moved apart, in either direction.
func (s *SleepCheck) Slept() time.Duration {
	now := time.Now()
	return clockGap(now.Round(0).Sub(s.start.Round(0)), now.Sub(s.start)) // Round drops the monotonic reading
}

func clockGap(wall, mono time.Duration) time.Duration { return (wall - mono).Abs() }
