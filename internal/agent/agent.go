// Package agent runs next to a model server on each node. It heartbeats to
// the control plane, loads and unloads models as told, checks that loaded
// models stay loaded, and reports what it sees.
package agent

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// Runtime is the model server on this node.
type Runtime interface {
	// Models lists what the server can serve, loaded or not.
	Models(ctx context.Context) ([]string, error)
	// Load makes the model ready to serve and keeps it resident.
	Load(ctx context.Context, name string) error
	// Loaded reports whether the model is ready to serve now.
	Loaded(ctx context.Context, name string) (bool, error)
	Unload(ctx context.Context, name string) error
}

type ControlPlane interface {
	Heartbeat(ctx context.Context, hb model.Heartbeat) (*model.HeartbeatReply, error)
}

type Config struct {
	Name           string
	Endpoint       string // what the router will call
	Slots          int
	Interval       time.Duration
	LoadTimeout    time.Duration
	HealthFailures int // failed checks in a row before a replica is reported failed
}

type replica struct {
	model   string
	state   model.ReplicaState
	err     string
	loadMs  int64
	fails   int
	loading bool
}

type Agent struct {
	cfg     Config
	runtime Runtime
	cp      ControlPlane
	logger  zerolog.Logger
	wake    chan struct{}

	mu       sync.Mutex
	replicas map[int64]*replica
	loaded   map[string]bool // models this agent loaded, so only these are unloaded
	loads    sync.WaitGroup
}

func New(cfg Config, runtime Runtime, cp ControlPlane, logger zerolog.Logger) *Agent {
	return &Agent{
		cfg:      cfg,
		runtime:  runtime,
		cp:       cp,
		logger:   logger.With().Str("component", "agent").Str("node", cfg.Name).Logger(),
		wake:     make(chan struct{}, 1),
		replicas: map[int64]*replica{},
		loaded:   map[string]bool{},
	}
}

func (a *Agent) Name() string { return "agent " + a.cfg.Name }

// Run heartbeats until ctx ends. If the control plane is unreachable it
// keeps serving what it has: an outage there must not take models down.
func (a *Agent) Run(ctx context.Context) error {
	a.logger.Info().Str("endpoint", a.cfg.Endpoint).Int("slots", a.cfg.Slots).Dur("interval", a.cfg.Interval).Msg("agent started")
	ticker := time.NewTicker(a.cfg.Interval)
	defer ticker.Stop()
	failing := false

	for {
		err := a.tick(ctx)
		switch {
		case err != nil && ctx.Err() == nil && !failing:
			failing = true
			a.logger.Error().Err(err).Msg("heartbeat failed, keeping current models")
		case err == nil && failing:
			failing = false
			a.logger.Info().Msg("heartbeat recovered")
		}
		select {
		case <-ctx.Done():
			a.loads.Wait()
			a.leave(ctx)
			return nil
		case <-ticker.C:
		case <-a.wake: // a load finished; report it now, not next tick
		}
	}
}

func (a *Agent) tick(ctx context.Context) error {
	models, err := a.runtime.Models(ctx)
	if err != nil {
		a.logger.Warn().Err(err).Msg("model server not answering")
		models = []string{} // nothing new can be placed here
	}
	a.checkHealth(ctx)

	reqCtx, cancel := context.WithTimeout(ctx, a.cfg.Interval*3)
	defer cancel()
	reply, err := a.cp.Heartbeat(reqCtx, a.heartbeat(models))
	if err != nil {
		return err
	}
	a.apply(ctx, reply.Assignments)
	return nil
}

// leave tells the control plane this node is going, so its replicas are
// replaced at once rather than after the node times out.
func (a *Agent) leave(ctx context.Context) {
	leaveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	hb := a.heartbeat(nil)
	hb.Models, hb.Leaving = []string{}, true
	if _, err := a.cp.Heartbeat(leaveCtx, hb); err != nil {
		a.logger.Warn().Err(err).Msg("could not tell the control plane this node is leaving; it will time out instead")
	} else {
		a.logger.Info().Msg("left the control plane")
	}

	// The control plane has written these replicas off and stopped routing
	// to them, so free the memory. Otherwise a model loaded with
	// keep_alive -1 stays resident until someone restarts the server.
	unloadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	a.mu.Lock()
	names := slices.Collect(maps.Keys(a.loaded))
	a.mu.Unlock()
	for _, name := range names {
		if err := a.runtime.Unload(unloadCtx, name); err != nil {
			a.logger.Warn().Err(err).Str("model", name).Msg("failed to unload model on shutdown")
		}
	}
}

func (a *Agent) heartbeat(models []string) model.Heartbeat {
	a.mu.Lock()
	defer a.mu.Unlock()
	hb := model.Heartbeat{Name: a.cfg.Name, Endpoint: a.cfg.Endpoint, Slots: a.cfg.Slots, Models: models}
	for id, r := range a.replicas {
		hb.Replicas = append(hb.Replicas, model.ReplicaReport{ReplicaID: id, State: r.state, Error: r.err, LoadMs: r.loadMs})
	}
	return hb
}

// checkHealth confirms every ready model is still loaded. A model server can
// restart or evict a model by itself; the agent loads it again, and only
// after HealthFailures failures in a row reports the replica failed.
func (a *Agent) checkHealth(ctx context.Context) {
	a.mu.Lock()
	ready := map[string][]*replica{}
	for _, r := range a.replicas {
		if r.state == model.ReplicaStateReady && !r.loading {
			ready[r.model] = append(ready[r.model], r)
		}
	}
	a.mu.Unlock()

	for name, reps := range ready {
		checkCtx, cancel := context.WithTimeout(ctx, a.cfg.Interval)
		ok, err := a.runtime.Loaded(checkCtx, name)
		cancel()
		if err == nil && !ok {
			loadCtx, cancel := context.WithTimeout(ctx, a.cfg.Interval*3)
			err = a.runtime.Load(loadCtx, name)
			cancel()
			if err == nil {
				a.logger.Warn().Str("model", name).Msg("model was no longer loaded; loaded it again")
				continue
			}
			err = fmt.Errorf("not loaded, and reloading failed: %w", err)
		}

		a.mu.Lock()
		for _, r := range reps {
			if err == nil {
				r.fails = 0
				continue
			}
			r.fails++
			if r.fails >= a.cfg.HealthFailures {
				r.state, r.err = model.ReplicaStateFailed, "health check: "+err.Error()
				a.logger.Error().Err(err).Str("model", name).Int("failures", r.fails).Msg("replica unhealthy")
			}
		}
		a.mu.Unlock()
	}
}

// apply makes local state match the assignments.
func (a *Agent) apply(ctx context.Context, assignments []model.Assignment) {
	a.mu.Lock()
	defer a.mu.Unlock()

	keep := map[string]bool{}
	assigned := map[int64]bool{}
	for _, as := range assignments {
		assigned[as.ReplicaID] = true
		keep[as.Model] = true
		if _, ok := a.replicas[as.ReplicaID]; ok || as.Action != model.ActionRun {
			continue
		}
		r := &replica{model: as.Model, state: model.ReplicaStateStarting, loading: true}
		a.replicas[as.ReplicaID] = r
		a.logger.Info().Int64("replica_id", as.ReplicaID).Str("model", as.Model).Msg("loading model")
		a.loads.Add(1)
		go a.load(ctx, as.ReplicaID, r)
	}

	for id, r := range a.replicas {
		if !assigned[id] && !r.loading {
			delete(a.replicas, id)
		}
	}
	for name := range a.loaded {
		if keep[name] || a.loadingLocked(name) {
			continue
		}
		delete(a.loaded, name)
		a.logger.Info().Str("model", name).Msg("unloading model")
		a.loads.Add(1)
		go func() {
			defer a.loads.Done()
			unloadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.cfg.LoadTimeout)
			defer cancel()
			if err := a.runtime.Unload(unloadCtx, name); err != nil {
				a.logger.Error().Err(err).Str("model", name).Msg("failed to unload model")
			}
		}()
	}
}

func (a *Agent) loadingLocked(name string) bool {
	for _, r := range a.replicas {
		if r.loading && r.model == name {
			return true
		}
	}
	return false
}

func (a *Agent) load(ctx context.Context, id int64, r *replica) {
	defer a.loads.Done()
	loadCtx, cancel := context.WithTimeout(ctx, a.cfg.LoadTimeout)
	defer cancel()

	start := time.Now()
	err := a.runtime.Load(loadCtx, r.model)
	took := time.Since(start)
	if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("loading took longer than %s", a.cfg.LoadTimeout)
	}

	a.mu.Lock()
	r.loading, r.loadMs = false, took.Milliseconds()
	if err != nil {
		r.state, r.err = model.ReplicaStateFailed, "load: "+err.Error()
		a.logger.Error().Err(err).Int64("replica_id", id).Str("model", r.model).Msg("failed to load model")
	} else {
		r.state = model.ReplicaStateReady
		a.loaded[r.model] = true
		a.logger.Info().Int64("replica_id", id).Str("model", r.model).Dur("took", took).Msg("model loaded")
	}
	a.mu.Unlock()

	select {
	case a.wake <- struct{}{}:
	default:
	}
}
