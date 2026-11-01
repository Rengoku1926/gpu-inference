package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/repository"
)

const (
	DefaultMaxTokens     = 128
	MaxMaxTokens         = 4096
	MaxPromptChars       = 32_000
	MaxIdempotencyKeyLen = 128
	DefaultJobListLimit  = 50
	MaxJobListLimit      = 200
)

type JobService struct {
	jobs        *repository.JobRepository
	models      *repository.ModelRepository
	maxAttempts int
	logger      zerolog.Logger
}

func NewJobService(jobs *repository.JobRepository, models *repository.ModelRepository, maxAttempts int, logger zerolog.Logger) *JobService {
	return &JobService{
		jobs:        jobs,
		models:      models,
		maxAttempts: maxAttempts,
		logger:      logger.With().Str("component", "job_service").Logger(),
	}
}

// Submit validates and enqueues an inference job. created is false when the
// idempotency key matched an existing job, which is returned unchanged.
func (s *JobService) Submit(ctx context.Context, in model.CreateJobInput) (job *model.Job, created bool, err error) {
	if err := ValidateInferenceRequest(&in.Request); err != nil {
		return nil, false, err
	}
	in.IdempotencyKey = strings.TrimSpace(in.IdempotencyKey)
	if len(in.IdempotencyKey) > MaxIdempotencyKeyLen {
		return nil, false, fmt.Errorf("%w: Idempotency-Key must be at most %d characters", errs.ErrValidation, MaxIdempotencyKeyLen)
	}

	m, err := s.models.GetByName(ctx, in.ModelName)
	if err != nil {
		return nil, false, err
	}

	payload, err := json.Marshal(in.Request)
	if err != nil {
		return nil, false, fmt.Errorf("marshal job payload: %w", err)
	}

	job, created, err = s.jobs.Create(ctx, m.ID, payload, in.IdempotencyKey, s.maxAttempts)
	if err != nil {
		return nil, false, err
	}

	if created {
		s.logger.Info().Int64("job_id", job.ID).Str("model", m.Name).Int("max_tokens", in.Request.MaxTokens).Msg("job enqueued")
	} else {
		s.logger.Info().Int64("job_id", job.ID).Str("model", m.Name).Msg("duplicate submit, returning existing job")
	}
	return job, created, nil
}

func (s *JobService) Get(ctx context.Context, id int64) (*model.Job, error) {
	return s.jobs.GetByID(ctx, id)
}

func (s *JobService) List(ctx context.Context, status model.JobStatus, limit int) ([]*model.Job, error) {
	if status != "" && !status.Valid() {
		return nil, fmt.Errorf("%w: status must be one of queued, running, done, failed", errs.ErrValidation)
	}
	switch {
	case limit == 0:
		limit = DefaultJobListLimit
	case limit < 0 || limit > MaxJobListLimit:
		return nil, fmt.Errorf("%w: limit must be between 1 and %d", errs.ErrValidation, MaxJobListLimit)
	}
	return s.jobs.List(ctx, status, limit)
}

// ValidateInferenceRequest checks req and fills in defaults.
func ValidateInferenceRequest(req *model.InferenceRequest) error {
	req.Prompt = strings.TrimSpace(req.Prompt)
	if req.MaxTokens == 0 {
		req.MaxTokens = DefaultMaxTokens
	}

	switch {
	case req.Prompt == "":
		return fmt.Errorf("%w: prompt is required", errs.ErrValidation)
	case len(req.Prompt) > MaxPromptChars:
		return fmt.Errorf("%w: prompt must be at most %d characters", errs.ErrValidation, MaxPromptChars)
	case req.MaxTokens < 1 || req.MaxTokens > MaxMaxTokens:
		return fmt.Errorf("%w: max_tokens must be between 1 and %d", errs.ErrValidation, MaxMaxTokens)
	}
	return nil
}
