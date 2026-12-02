package service

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/repository"
)

const (
	MaxNodeSlots    = 64
	maxNodeModels   = 1000
	maxReportLength = 1000
)

var validNodeName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`)

// StartObserver is told how long replicas took to start, for metrics.
type StartObserver interface {
	ReplicaReady(rep *model.Replica, loadMs int64)
}

type NodeService struct {
	nodes    *repository.NodeRepository
	replicas *repository.ReplicaRepository
	grace    time.Duration
	observer StartObserver
	logger   zerolog.Logger
}

func NewNodeService(nodes *repository.NodeRepository, replicas *repository.ReplicaRepository, drainGrace time.Duration,
	observer StartObserver, logger zerolog.Logger) *NodeService {
	return &NodeService{
		nodes:    nodes,
		replicas: replicas,
		grace:    drainGrace,
		observer: observer,
		logger:   logger.With().Str("component", "node_service").Logger(),
	}
}

// Heartbeat records a node's state and what its agent says about its
// replicas, then returns the node's assignments.
func (s *NodeService) Heartbeat(ctx context.Context, hb model.Heartbeat) (*model.HeartbeatReply, error) {
	if err := validateHeartbeat(&hb); err != nil {
		return nil, err
	}
	node, previous, err := s.nodes.Heartbeat(ctx, hb)
	if err != nil {
		return nil, err
	}
	log := s.logger.With().Str("node", node.Name).Logger()

	switch {
	case previous == "":
		log.Info().Str("endpoint", node.Endpoint).Int("slots", node.Slots).Strs("models", node.Models).Msg("node registered")
	case previous != node.Endpoint:
		// Ready replicas point at the old address; start them again.
		n, err := s.replicas.FailOnNode(ctx, node.ID, nil, "node changed its endpoint")
		if err != nil {
			return nil, err
		}
		log.Warn().Str("from", previous).Str("to", node.Endpoint).Int64("replicas_failed", n).Msg("node endpoint changed")
	}

	if hb.Leaving {
		if err := s.nodes.Leave(ctx, node.ID); err != nil {
			return nil, err
		}
		n, err := s.replicas.FailOnNode(ctx, node.ID, nil, "node shut down")
		if err != nil {
			return nil, err
		}
		log.Info().Int64("replicas_failed", n).Msg("node left")
		return &model.HeartbeatReply{Assignments: []model.Assignment{}}, nil
	}

	held := make([]int64, 0, len(hb.Replicas))
	var failed []int64
	for _, rep := range hb.Replicas {
		held = append(held, rep.ReplicaID)
		switch rep.State {
		case model.ReplicaStateReady:
			ready, err := s.replicas.MarkReady(ctx, rep.ReplicaID, node.ID, node.Endpoint)
			if err != nil {
				return nil, err
			}
			if ready != nil {
				log.Info().Int64("replica_id", ready.ID).Int64("load_ms", rep.LoadMs).
					Dur("since_created", ready.ReadyAt.Sub(ready.CreatedAt)).Msg("replica ready")
				s.observer.ReplicaReady(ready, rep.LoadMs)
			}
		case model.ReplicaStateFailed:
			n, err := s.replicas.FailOnNode(ctx, node.ID, []int64{rep.ReplicaID}, "agent: "+truncateString(rep.Error, 500))
			if err != nil {
				return nil, err
			}
			if n > 0 {
				failed = append(failed, rep.ReplicaID)
				log.Warn().Int64("replica_id", rep.ReplicaID).Str("error", rep.Error).Msg("agent reported replica failed")
			}
		}
	}
	if err := s.replicas.StopDrained(ctx, node.ID, held); err != nil {
		return nil, err
	}

	assignments, err := s.replicas.Assignments(ctx, node.ID, s.grace)
	if err != nil {
		return nil, err
	}
	return &model.HeartbeatReply{Assignments: assignments}, nil
}

func (s *NodeService) List(ctx context.Context) ([]*model.Node, error) { return s.nodes.List(ctx) }

func validateHeartbeat(hb *model.Heartbeat) error {
	invalid := func(format string, args ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{errs.ErrValidation}, args...)...)
	}
	u, err := url.Parse(hb.Endpoint)
	switch {
	case !validNodeName.MatchString(hb.Name):
		return invalid("name must be 1-63 letters, digits, dots, dashes or underscores")
	case err != nil || (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "fake") || u.Host == "" || u.RawQuery != "" || u.Fragment != "":
		return invalid("endpoint must be an http(s) base URL")
	case hb.Slots < 0 || hb.Slots > MaxNodeSlots:
		return invalid("slots must be between 0 and %d", MaxNodeSlots)
	case len(hb.Models) > maxNodeModels || len(hb.Replicas) > maxReportLength:
		return invalid("too many models or replicas")
	}
	for _, r := range hb.Replicas {
		if !slices.Contains([]model.ReplicaState{model.ReplicaStateStarting, model.ReplicaStateReady, model.ReplicaStateFailed}, r.State) {
			return invalid("unknown replica state %q", r.State)
		}
	}
	if hb.Models == nil {
		hb.Models = []string{}
	}
	return nil
}

func truncateString(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
