package service

import (
	"errors"
	"strings"
	"testing"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

func TestValidateInferenceRequest(t *testing.T) {
	tests := []struct {
		name    string
		req     model.InferenceRequest
		wantErr bool
		wantMax int
	}{
		{"defaults max_tokens", model.InferenceRequest{Prompt: "hello"}, false, DefaultMaxTokens},
		{"keeps max_tokens", model.InferenceRequest{Prompt: "hello", MaxTokens: 64}, false, 64},
		{"empty prompt", model.InferenceRequest{Prompt: "   "}, true, 0},
		{"prompt too long", model.InferenceRequest{Prompt: strings.Repeat("a", MaxPromptChars+1)}, true, 0},
		{"negative max_tokens", model.InferenceRequest{Prompt: "hi", MaxTokens: -1}, true, 0},
		{"max_tokens too high", model.InferenceRequest{Prompt: "hi", MaxTokens: MaxMaxTokens + 1}, true, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := tt.req
			err := ValidateInferenceRequest(&req)
			if tt.wantErr {
				if !errors.Is(err, errs.ErrValidation) {
					t.Fatalf("want ErrValidation, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if req.MaxTokens != tt.wantMax {
				t.Fatalf("max_tokens = %d, want %d", req.MaxTokens, tt.wantMax)
			}
		})
	}
}
