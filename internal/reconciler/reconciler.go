// Package reconciler drives actual state towards desired state: it compares
// each model's desired_replicas with its live replicas and starts or stops
// the difference, and takes back jobs whose worker died. It is level
// triggered (every tick looks at the whole picture), so a missed tick or a
// restart costs nothing.
package reconciler

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/repository"
)

// Arbitrary constant; only one reconciler across all instances holds it.
const leaderLockID = 727275

type Provisioner interface {
	Start(ctx context.Context, m *model.Model, r *model.Replica) (endpoint string, err error)
	Stop(ctx context.Context, m *model.Model, r *model.Replica) error
}

type Config struct {
	Interval      time.Duration
	JobLease      time.Duration // jobs whose lease is older than this are reaped
	ActionTimeout time.Duration // per Start/Stop call
}

type Reconciler struct {
	cfg         Config
	pool        *pgxpool.Pool
	models      *repository.ModelRepository
	replicas    *repository.ReplicaRepository
	jobs        *repository.JobRepository
	provisioner Provisioner
	logger      zerolog.Logger
}

func New(cfg Config, pool *pgxpool.Pool, models *repository.ModelRepository, replicas *repository.ReplicaRepository,
	jobs *repository.JobRepository, provisioner Provisioner, logger zerolog.Logger) *Reconciler {
	return &Reconciler{
		cfg:         cfg,
		pool:        pool,
		models:      models,
		replicas:    replicas,
		jobs:        jobs,
		provisioner: provisioner,
		logger:      logger.With().Str("component", "reconciler").Logger(),
	}
}

func (r *Reconciler) Name() string { return "reconciler" }

// Run reconciles every Interval until ctx is cancelled. A failed tick is
// logged and retried on the next one; it never stops the loop.
func (r *Reconciler) Run(ctx context.Context) error {
	r.logger.Info().Dur("interval", r.cfg.Interval).Msg("reconciler started")

	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()

	for {
		if err := r.tick(ctx); err != nil && ctx.Err() == nil {
			r.logger.Error().Err(err).Msg("reconcile tick failed")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (r *Reconciler) tick(ctx context.Context) error {
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()

	var leader bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, leaderLockID).Scan(&leader); err != nil {
		return fmt.Errorf("try leader lock: %w", err)
	}
	if !leader {
		r.logger.Debug().Msg("another instance is reconciling, skipping tick")
		return nil
	}
	defer func() {
		unlockCtx := context.WithoutCancel(ctx)
		if _, err := conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, leaderLockID); err != nil {
			// Closing the session is the only other way to drop the lock;
			// otherwise this pooled connection would keep leadership forever.
			r.logger.Warn().Err(err).Msg("failed to release leader lock, closing connection")
			conn.Conn().Close(unlockCtx)
		}
	}()

	if err := r.reapJobs(ctx); err != nil {
		r.logger.Error().Err(err).Msg("failed to reap expired jobs")
	}

	models, err := r.models.List(ctx)
	if err != nil {
		return err
	}
	for _, m := range models {
		if err := r.reconcileModel(ctx, m); err != nil {
			r.logger.Error().Err(err).Str("model", m.Name).Msg("failed to reconcile model")
		}
	}
	return nil
}

func (r *Reconciler) reapJobs(ctx context.Context) error {
	requeued, failed, err := r.jobs.RequeueExpired(ctx, r.cfg.JobLease)
	if err != nil {
		return err
	}
	if requeued+failed > 0 {
		r.logger.Warn().Int("requeued", requeued).Int("failed", failed).Msg("reaped jobs with expired leases")
	}
	return nil
}

func (r *Reconciler) reconcileModel(ctx context.Context, m *model.Model) error {
	active, err := r.replicas.ListByModel(ctx, m.ID, true)
	if err != nil {
		return err
	}

	diff := m.DesiredReplicas - len(active)
	log := r.logger.With().Str("model", m.Name).Int("desired", m.DesiredReplicas).Int("actual", len(active)).Logger()

	switch {
	case diff > 0:
		log.Info().Int("starting", diff).Msg("scaling up")
		for range diff {
			if err := r.startReplica(ctx, m, log); err != nil {
				return err
			}
		}
	case diff < 0:
		log.Info().Int("stopping", -diff).Msg("scaling down")
		for _, rep := range pickForScaleDown(active, -diff) {
			if err := r.stopReplica(ctx, m, rep, log); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Reconciler) startReplica(ctx context.Context, m *model.Model, log zerolog.Logger) error {
	rep, err := r.replicas.Create(ctx, m.ID)
	if err != nil {
		return err
	}
	log = log.With().Int64("replica_id", rep.ID).Logger()

	if err := r.replicas.UpdateStatus(ctx, rep.ID, model.ReplicaStatusStarting, nil, nil); err != nil {
		return err
	}

	actionCtx, cancel := context.WithTimeout(ctx, r.cfg.ActionTimeout)
	defer cancel()
	start := time.Now()
	endpoint, startErr := r.provisioner.Start(actionCtx, m, rep)

	if startErr != nil {
		msg := startErr.Error()
		log.Error().Err(startErr).Msg("replica failed to start")
		// Failed replicas don't count as active, so the next tick replaces it.
		return r.replicas.UpdateStatus(context.WithoutCancel(ctx), rep.ID, model.ReplicaStatusFailed, nil, &msg)
	}

	if err := r.replicas.UpdateStatus(ctx, rep.ID, model.ReplicaStatusReady, &endpoint, nil); err != nil {
		return err
	}
	log.Info().Str("endpoint", endpoint).Dur("startup", time.Since(start)).Msg("replica ready")
	return nil
}

func (r *Reconciler) stopReplica(ctx context.Context, m *model.Model, rep *model.Replica, log zerolog.Logger) error {
	log = log.With().Int64("replica_id", rep.ID).Logger()

	if err := r.replicas.UpdateStatus(ctx, rep.ID, model.ReplicaStatusDraining, nil, nil); err != nil {
		return err
	}

	actionCtx, cancel := context.WithTimeout(ctx, r.cfg.ActionTimeout)
	defer cancel()
	if err := r.provisioner.Stop(actionCtx, m, rep); err != nil {
		// Leave it draining; it no longer counts as active, and stopping
		// is retried by hand or by a later cleanup pass.
		log.Error().Err(err).Msg("replica failed to stop")
		return nil
	}

	if err := r.replicas.UpdateStatus(ctx, rep.ID, model.ReplicaStatusStopped, nil, nil); err != nil {
		return err
	}
	log.Info().Msg("replica stopped")
	return nil
}

// pickForScaleDown chooses which replicas to stop: ones still coming up
// first (they serve nothing yet), then the newest ready ones, so the longest
// running (warmest) replicas survive.
func pickForScaleDown(active []*model.Replica, n int) []*model.Replica {
	var notReady, ready []*model.Replica
	for i := len(active) - 1; i >= 0; i-- { // newest first
		if active[i].Status == model.ReplicaStatusReady {
			ready = append(ready, active[i])
		} else {
			notReady = append(notReady, active[i])
		}
	}
	ordered := append(notReady, ready...)
	if n > len(ordered) {
		n = len(ordered)
	}
	return ordered[:n]
}
