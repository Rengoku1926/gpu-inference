// Package reconciler drives actual state towards desired state. Each tick it
// marks silent nodes lost, fails replicas that never started, works out how
// many replicas each model should have, adds or drains the difference, and
// places waiting replicas on nodes. Agents do the starting and stopping. It
// is level triggered (every tick looks at the whole picture), so a missed
// tick or a restart costs nothing. The Reaper takes back jobs whose worker
// died.
package reconciler

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/placement"
	"github.com/Rengoku1926/gpu-inference/internal/repository"
	"github.com/Rengoku1926/gpu-inference/internal/worker"
)

// Arbitrary constant; only one reconciler across all instances holds it.
const leaderLockID = 727275

const (
	startBackoffBase = 5 * time.Second
	startBackoffMax  = 5 * time.Minute
	failureWindow    = 30 * time.Minute
	unplacedLogEvery = time.Minute
)

type Config struct {
	Interval     time.Duration
	NodeTimeout  time.Duration // a node silent for this long is lost
	StartTimeout time.Duration // a placed replica must be ready within this
}

type Reconciler struct {
	cfg      Config
	pool     *pgxpool.Pool
	models   *repository.ModelRepository
	replicas *repository.ReplicaRepository
	nodes    *repository.NodeRepository
	logger   zerolog.Logger
	now      func() time.Time
	unplaced map[int64]time.Time // when each model's waiting replicas were last logged

	// When this instance became leader. Silence from before then may be
	// our own fault (the control plane was down, so agents couldn't
	// heartbeat), so nodes aren't judged lost until NodeTimeout after it.
	leaderSince time.Time
}

func New(cfg Config, pool *pgxpool.Pool, models *repository.ModelRepository, replicas *repository.ReplicaRepository,
	nodes *repository.NodeRepository, logger zerolog.Logger) *Reconciler {
	return &Reconciler{
		cfg:      cfg,
		pool:     pool,
		models:   models,
		replicas: replicas,
		nodes:    nodes,
		logger:   logger.With().Str("component", "reconciler").Logger(),
		now:      time.Now,
		unplaced: map[int64]time.Time{},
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
		if err := r.Tick(ctx); err != nil && ctx.Err() == nil {
			r.logger.Error().Err(err).Msg("reconcile tick failed")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Tick runs one reconcile pass if this instance is the leader.
func (r *Reconciler) Tick(ctx context.Context) error {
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
		r.leaderSince = time.Time{}
		r.logger.Debug().Msg("another instance is reconciling, skipping tick")
		return nil
	}
	if r.leaderSince.IsZero() {
		r.leaderSince = r.now()
		r.logger.Info().Dur("node_timeout", r.cfg.NodeTimeout).Msg("became leader; giving nodes one timeout to check in")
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

	if err := r.checkHealth(ctx); err != nil {
		return err
	}
	models, err := r.models.List(ctx)
	if err != nil {
		return err
	}
	withJobs, err := r.models.ActiveJobs(ctx)
	if err != nil {
		return err
	}
	byID := map[int64]*model.Model{}
	for _, m := range models {
		byID[m.ID] = m
		if err := r.scale(ctx, m, withJobs[m.ID]); err != nil {
			r.logger.Error().Err(err).Str("model", m.Name).Msg("failed to scale model")
		}
	}
	return r.place(ctx, byID)
}

// checkHealth fails replicas that can't be serving: those on lost nodes and
// those that never became ready.
func (r *Reconciler) checkHealth(ctx context.Context) error {
	var lost []*model.Node
	if r.now().Sub(r.leaderSince) >= r.cfg.NodeTimeout {
		var err error
		if lost, err = r.nodes.MarkLost(ctx, r.cfg.NodeTimeout); err != nil {
			return err
		}
	}
	for _, n := range lost {
		failed, err := r.replicas.FailOnNode(ctx, n.ID, nil, "node lost: no heartbeat")
		if err != nil {
			return err
		}
		r.logger.Warn().Str("node", n.Name).Time("last_heartbeat", n.LastHeartbeatAt).Int64("replicas_failed", failed).Msg("node lost")
	}
	stuck, err := r.replicas.FailStuck(ctx, r.cfg.StartTimeout)
	if err != nil {
		return err
	}
	if stuck > 0 {
		r.logger.Warn().Int64("replicas", stuck).Dur("start_timeout", r.cfg.StartTimeout).Msg("failed replicas that did not start")
	}
	return nil
}

func (r *Reconciler) scale(ctx context.Context, m *model.Model, hasJobs bool) error {
	desired := placement.Desired(m, hasJobs, r.now())
	if desired != m.DesiredReplicas {
		if err := r.models.SetDesired(ctx, m.ID, desired); err != nil {
			return err
		}
		r.logger.Info().Str("model", m.Name).Int("from", m.DesiredReplicas).Int("to", desired).Bool("has_jobs", hasJobs).Msg("desired replicas changed")
	}

	active, err := r.replicas.ListByModel(ctx, m.ID, true)
	if err != nil {
		return err
	}
	diff := desired - len(active)
	log := r.logger.With().Str("model", m.Name).Int("desired", desired).Int("actual", len(active)).Logger()

	switch {
	case diff > 0:
		// Replicas that keep failing to start are retried less and less often.
		failures, last, err := r.replicas.RecentFailures(ctx, m.ID, failureWindow)
		if err != nil {
			return err
		}
		if failures > 0 {
			if wait := worker.Backoff(failures, startBackoffBase, startBackoffMax); r.now().Before(last.Add(wait)) {
				log.Debug().Int("recent_failures", failures).Time("retry_after", last.Add(wait)).Msg("backing off replica starts")
				return nil
			}
		}
		for range diff {
			rep, err := r.replicas.Create(ctx, m.ID)
			if err != nil {
				return err
			}
			log.Info().Int64("replica_id", rep.ID).Msg("replica added")
		}
	case diff < 0:
		for _, rep := range pickForScaleDown(active, -diff) {
			to := model.ReplicaStatusDraining
			if rep.Status == model.ReplicaStatusPending {
				to = model.ReplicaStatusStopped // never ran anywhere
			}
			if _, err := r.replicas.Transition(ctx, rep.ID, []model.ReplicaStatus{rep.Status}, to, nil); err != nil {
				return err
			}
			log.Info().Int64("replica_id", rep.ID).Str("status", string(to)).Msg("replica removed")
		}
	}
	return nil
}

// place gives waiting replicas a node.
func (r *Reconciler) place(ctx context.Context, models map[int64]*model.Model) error {
	pending, err := r.replicas.ListPending(ctx)
	if err != nil || len(pending) == 0 {
		return err
	}
	all, err := r.nodes.List(ctx)
	if err != nil {
		return err
	}
	placed, err := r.replicas.ListPlaced(ctx)
	if err != nil {
		return err
	}

	nodes := map[int64]*placement.Node{}
	var candidates []*placement.Node
	for _, n := range all {
		if n.Status == model.NodeStatusReady {
			pn := &placement.Node{ID: n.ID, Name: n.Name, Slots: n.Slots, Models: n.Models}
			nodes[n.ID] = pn
			candidates = append(candidates, pn)
		}
	}
	for _, rep := range placed {
		if n := nodes[*rep.NodeID]; n != nil {
			n.Take(rep.ModelID)
		}
	}

	for _, rep := range pending {
		m := models[rep.ModelID]
		if m == nil {
			continue
		}
		n, ok := placement.Pick(candidates, m)
		if !ok {
			if r.now().Sub(r.unplaced[m.ID]) > unplacedLogEvery {
				r.unplaced[m.ID] = r.now()
				r.logger.Warn().Str("model", m.Name).Int64("replica_id", rep.ID).Int("ready_nodes", len(candidates)).
					Msg("no node can take the replica: none serves the model with a free slot")
			}
			continue
		}
		ok, err := r.replicas.Assign(ctx, rep.ID, n.ID)
		if err != nil {
			return err
		}
		if ok {
			n.Take(m.ID)
			delete(r.unplaced, m.ID)
			r.logger.Info().Str("model", m.Name).Int64("replica_id", rep.ID).Str("node", n.Name).Msg("replica placed")
		}
	}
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
