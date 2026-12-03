package service

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/repository"
)

// Lowercase, digits and dashes, so names are safe in URLs and later as k8s resource names.
var validModelName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// MaxReplicas guards against a typo scaling to thousands of GPUs.
const MaxReplicas = 64

// Defaults for a new model: scale to zero, one replica when used, back to
// zero after five idle minutes.
const (
	DefaultMaxReplicas = 1
	DefaultIdleTimeout = 300
	// A small batch: right for Ollama, low for vLLM, which batches far more.
	DefaultMaxConcurrency = 8
	MaxMaxConcurrency     = 1024
	MaxIdleTimeout        = 7 * 24 * 3600
)

type ModelService struct {
	repo     *repository.ModelRepository
	replicas *repository.ReplicaRepository
	logger   zerolog.Logger
}

func NewModelService(repo *repository.ModelRepository, replicas *repository.ReplicaRepository, logger zerolog.Logger) *ModelService {
	return &ModelService{
		repo:     repo,
		replicas: replicas,
		logger:   logger.With().Str("component", "model_service").Logger(),
	}
}

func (s *ModelService) RegisterModel(ctx context.Context, in model.CreateModelInput) (*model.Model, error) {
	in.Name = strings.TrimSpace(in.Name)
	in.Image = strings.TrimSpace(in.Image)
	in.HFRepo = strings.TrimSpace(in.HFRepo)

	applyDefaults(&in.Scaling)

	switch {
	case !validModelName.MatchString(in.Name):
		return nil, fmt.Errorf("%w: name must be 1-63 chars of lowercase letters, digits and dashes", errs.ErrValidation)
	case in.Image == "":
		return nil, fmt.Errorf("%w: image is required", errs.ErrValidation)
	case in.HFRepo == "":
		return nil, fmt.Errorf("%w: hf_repo is required", errs.ErrValidation)
	}
	if err := validateScaling(in.Scaling); err != nil {
		return nil, err
	}
	if *in.MinReplicas > *in.MaxReplicas {
		return nil, fmt.Errorf("%w: min_replicas must not exceed max_replicas", errs.ErrValidation)
	}

	m, err := s.repo.Create(ctx, in)
	if err != nil {
		return nil, err
	}

	s.logger.Info().
		Int64("model_id", m.ID).
		Str("name", m.Name).
		Int("min_replicas", m.MinReplicas).
		Int("max_replicas", m.MaxReplicas).
		Msg("model registered")
	return m, nil
}

func (s *ModelService) GetModel(ctx context.Context, name string) (*model.Model, error) {
	return s.repo.GetByName(ctx, name)
}

func (s *ModelService) ListModels(ctx context.Context) ([]*model.Model, error) {
	return s.repo.List(ctx)
}

// UpdateModel changes the scaling bounds; the reconciler does the scaling.
func (s *ModelService) UpdateModel(ctx context.Context, name string, in model.Scaling) (*model.Model, error) {
	if in == (model.Scaling{}) {
		return nil, fmt.Errorf("%w: nothing to update", errs.ErrValidation)
	}
	if err := validateScaling(in); err != nil {
		return nil, err
	}
	m, err := s.repo.UpdateScaling(ctx, name, in)
	if err != nil {
		return nil, err
	}
	s.logger.Info().Str("name", m.Name).Int("min_replicas", m.MinReplicas).Int("max_replicas", m.MaxReplicas).
		Int("buffer_replicas", m.BufferReplicas).Int("idle_timeout_seconds", m.IdleTimeoutSecs).Int("max_concurrency", m.MaxConcurrency).Msg("scaling updated")
	return m, nil
}

// applyDefaults fills in what a new model left out.
func applyDefaults(in *model.Scaling) {
	setDefault := func(p **int, v int) {
		if *p == nil {
			*p = &v
		}
	}
	setDefault(&in.MinReplicas, 0)
	setDefault(&in.MaxReplicas, max(DefaultMaxReplicas, *in.MinReplicas))
	setDefault(&in.BufferReplicas, 0)
	setDefault(&in.IdleTimeoutSecs, DefaultIdleTimeout)
	setDefault(&in.MaxConcurrency, DefaultMaxConcurrency)
}

func validateScaling(in model.Scaling) error {
	for name, v := range map[string]*int{"min_replicas": in.MinReplicas, "max_replicas": in.MaxReplicas, "buffer_replicas": in.BufferReplicas} {
		if v != nil && (*v < 0 || *v > MaxReplicas) {
			return fmt.Errorf("%w: %s must be between 0 and %d", errs.ErrValidation, name, MaxReplicas)
		}
	}
	if v := in.IdleTimeoutSecs; v != nil && (*v < 1 || *v > MaxIdleTimeout) {
		return fmt.Errorf("%w: idle_timeout_seconds must be between 1 and %d", errs.ErrValidation, MaxIdleTimeout)
	}
	if v := in.MaxConcurrency; v != nil && (*v < 1 || *v > MaxMaxConcurrency) {
		return fmt.Errorf("%w: max_concurrency must be between 1 and %d", errs.ErrValidation, MaxMaxConcurrency)
	}
	return nil
}

func (s *ModelService) ListReplicas(ctx context.Context, name string) ([]*model.Replica, error) {
	m, err := s.repo.GetByName(ctx, name)
	if err != nil {
		return nil, err
	}
	return s.replicas.ListByModel(ctx, m.ID, false)
}
