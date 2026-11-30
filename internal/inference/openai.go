package inference

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/router"
)

// Opener is the part of the router the engine needs.
type Opener interface {
	Open(ctx context.Context, modelName string, stream bool, buildBody func(*model.Model) ([]byte, error)) (*router.Response, error)
}

// OpenAIEngine runs queued jobs on real replicas (vLLM or Ollama). It streams
// even though the job only needs the final text, to measure TTFT and to
// notice a replica that stalls.
type OpenAIEngine struct {
	router Opener
}

func NewOpenAIEngine(r Opener) *OpenAIEngine {
	return &OpenAIEngine{router: r}
}

type chatRequest struct {
	Model         string        `json:"model"`
	Messages      []chatMessage `json:"messages"`
	MaxTokens     int           `json:"max_tokens"`
	Stream        bool          `json:"stream"`
	StreamOptions streamOptions `json:"stream_options"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

func (e *OpenAIEngine) Generate(ctx context.Context, job *model.Job) ([]byte, error) {
	var req model.InferenceRequest
	if err := json.Unmarshal(job.Payload, &req); err != nil {
		return nil, fmt.Errorf("decode payload: %w", err)
	}

	start := time.Now()
	resp, err := e.router.Open(ctx, job.ModelName, true, func(m *model.Model) ([]byte, error) {
		return json.Marshal(chatRequest{
			Model:         m.HFRepo,
			Messages:      []chatMessage{{Role: "user", Content: req.Prompt}},
			MaxTokens:     req.MaxTokens,
			Stream:        true,
			StreamOptions: streamOptions{IncludeUsage: true},
		})
	})
	if err != nil {
		return nil, err
	}
	defer resp.Close()

	var result model.InferenceResult
	var text strings.Builder
	gotToken := false
	for {
		ev, err := resp.Stream.Next()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, err
		}
		if ev.Done {
			break
		}
		if ev.HasToken && !gotToken {
			gotToken = true
			result.TTFTMs = time.Since(start).Milliseconds()
		}
		text.WriteString(ev.Text)
		if ev.FinishReason != "" {
			result.FinishReason = ev.FinishReason
		}
		if ev.Usage != nil {
			result.PromptTokens = ev.Usage.PromptTokens
			result.CompletionTokens = ev.Usage.CompletionTokens
		}
	}

	result.Text = text.String()
	result.DurationMs = time.Since(start).Milliseconds()
	return json.Marshal(result)
}
