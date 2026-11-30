package service

import (
	"encoding/json"
	"fmt"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
)

// ChatRequest is an OpenAI chat completion request. Only the fields the
// platform acts on are parsed; the rest are passed to the replica untouched.
type ChatRequest struct {
	Model  string
	Stream bool
	fields map[string]json.RawMessage
}

// ParseChatRequest validates body and fills in the token limit, so one
// request can't hold a GPU for an unbounded time.
func ParseChatRequest(body []byte) (*ChatRequest, error) {
	var in struct {
		Model               string            `json:"model"`
		Messages            []json.RawMessage `json:"messages"`
		Stream              bool              `json:"stream"`
		MaxTokens           *int              `json:"max_tokens"`
		MaxCompletionTokens *int              `json:"max_completion_tokens"`
		N                   *int              `json:"n"`
	}
	req := &ChatRequest{}
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, fmt.Errorf("%w: invalid JSON body: %s", errs.ErrValidation, err.Error())
	}
	if err := json.Unmarshal(body, &req.fields); err != nil {
		return nil, fmt.Errorf("%w: invalid JSON body: %s", errs.ErrValidation, err.Error())
	}

	switch {
	case in.Model == "":
		return nil, fmt.Errorf("%w: model is required", errs.ErrValidation)
	case len(in.Messages) == 0:
		return nil, fmt.Errorf("%w: messages is required", errs.ErrValidation)
	case in.N != nil && *in.N != 1:
		return nil, fmt.Errorf("%w: n must be 1", errs.ErrValidation)
	}
	for _, v := range []*int{in.MaxTokens, in.MaxCompletionTokens} {
		if v != nil && (*v < 1 || *v > MaxMaxTokens) {
			return nil, fmt.Errorf("%w: max_tokens must be between 1 and %d", errs.ErrValidation, MaxMaxTokens)
		}
	}
	if in.MaxTokens == nil && in.MaxCompletionTokens == nil {
		req.fields["max_tokens"] = json.RawMessage(fmt.Sprint(DefaultMaxTokens))
	}

	req.Model, req.Stream = in.Model, in.Stream
	return req, nil
}

// Body is the request to send upstream, addressed to the name the replica
// knows the model by.
func (r *ChatRequest) Body(upstreamModel string) ([]byte, error) {
	name, err := json.Marshal(upstreamModel)
	if err != nil {
		return nil, err
	}
	r.fields["model"] = name
	return json.Marshal(r.fields)
}
