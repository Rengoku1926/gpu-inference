// Package inference holds the engines that turn a job into tokens. Week 1
// only has the fake engine; Week 2 adds the vLLM client behind the same
// interface.
package inference

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

type FakeConfig struct {
	FirstTokenLatency time.Duration // stands in for prefill
	TokenLatency      time.Duration // stands in for one decode step
	FailureRate       float64       // 0..1, for exercising retries
}

// FakeEngine simulates generation with realistic shape (a slower first
// token, then a steady per token cost) so the queue, pool and timeouts can be
// built and tested without a GPU.
type FakeEngine struct {
	cfg FakeConfig
}

func NewFakeEngine(cfg FakeConfig) *FakeEngine {
	return &FakeEngine{cfg: cfg}
}

var ErrSimulatedFailure = errors.New("simulated engine failure")

func (e *FakeEngine) Generate(ctx context.Context, job *model.Job) ([]byte, error) {
	var req model.InferenceRequest
	if err := json.Unmarshal(job.Payload, &req); err != nil {
		return nil, fmt.Errorf("decode payload: %w", err)
	}

	if e.cfg.FailureRate > 0 && rand.Float64() < e.cfg.FailureRate {
		return nil, ErrSimulatedFailure
	}

	start := time.Now()
	if err := wait(ctx, e.cfg.FirstTokenLatency); err != nil {
		return nil, err
	}
	ttft := time.Since(start)

	var text strings.Builder
	for i := range req.MaxTokens {
		if i > 0 {
			if err := wait(ctx, e.cfg.TokenLatency); err != nil {
				return nil, err
			}
			text.WriteByte(' ')
		}
		fmt.Fprintf(&text, "tok%d", i)
	}

	return json.Marshal(model.InferenceResult{
		Text:             text.String(),
		FinishReason:     "length",
		PromptTokens:     len(strings.Fields(req.Prompt)),
		CompletionTokens: req.MaxTokens,
		TTFTMs:           ttft.Milliseconds(),
		DurationMs:       time.Since(start).Milliseconds(),
	})
}

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
