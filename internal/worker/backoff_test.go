package worker

import (
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	base, max := time.Second, 30*time.Second
	tests := []struct {
		attempt  int
		min, max time.Duration
	}{
		{0, 500 * time.Millisecond, time.Second},
		{1, 500 * time.Millisecond, time.Second},
		{2, time.Second, 2 * time.Second},
		{3, 2 * time.Second, 4 * time.Second},
		{10, 15 * time.Second, 30 * time.Second}, // capped
	}
	for _, tt := range tests {
		for range 100 {
			got := Backoff(tt.attempt, base, max)
			if got < tt.min || got > tt.max {
				t.Fatalf("Backoff(%d) = %s, want between %s and %s", tt.attempt, got, tt.min, tt.max)
			}
		}
	}
}
