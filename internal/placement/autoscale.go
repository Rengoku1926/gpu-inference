package placement

import (
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// Desired is how many replicas m should have now.
//
// A model is active if it served a request within its idle timeout or has
// unfinished jobs. An active model runs at least one replica plus its buffer
// (warm spares, so a burst doesn't wait for a cold start); an idle one falls
// back to min_replicas, which may be zero. Never more than max_replicas.
//
// It scales by activity, not by load: going above one replica under load
// is still done by raising min_replicas.
func Desired(m *model.Model, hasJobs bool, now time.Time) int {
	active := hasJobs || (m.LastActiveAt != nil && now.Sub(*m.LastActiveAt) < time.Duration(m.IdleTimeoutSecs)*time.Second)
	n := m.MinReplicas
	if active {
		n = max(n, 1) + m.BufferReplicas
	}
	return min(n, m.MaxReplicas)
}
