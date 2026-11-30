package reconciler

import (
	"context"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/repository"
)

// Reaper requeues jobs whose worker died. It is separate from the reconciler
// because a real replica can take minutes to start, and dead workers' jobs
// must not wait for that. It needs no leader: the requeue is one atomic UPDATE.
type Reaper struct {
	interval time.Duration
	lease    time.Duration
	jobs     *repository.JobRepository
	logger   zerolog.Logger
}

func NewReaper(interval, lease time.Duration, jobs *repository.JobRepository, logger zerolog.Logger) *Reaper {
	return &Reaper{
		interval: interval,
		lease:    lease,
		jobs:     jobs,
		logger:   logger.With().Str("component", "job_reaper").Logger(),
	}
}

func (r *Reaper) Name() string { return "job_reaper" }

func (r *Reaper) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		requeued, failed, err := r.jobs.RequeueExpired(ctx, r.lease)
		switch {
		case err != nil && ctx.Err() == nil:
			r.logger.Error().Err(err).Msg("failed to reap expired jobs")
		case requeued+failed > 0:
			r.logger.Warn().Int("requeued", requeued).Int("failed", failed).Msg("reaped jobs with expired leases")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
