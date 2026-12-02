package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/placement"
)

type httpClient struct {
	base    string
	headers map[string]string
	client  *http.Client
}

func newHTTPClient(base string, headers map[string]string) httpClient {
	return httpClient{base: base, headers: headers, client: &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c httpClient) do(ctx context.Context, method, path string, body, out any) error {
	var r io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, r)
	if err != nil {
		return err
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s: status %d: %.300s", method, path, resp.StatusCode, data)
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

// OpenAI is any OpenAI-compatible server that serves a fixed set of models,
// such as vLLM. Loading is a one token request, which also proves the model
// generates; unloading is not possible, so it does nothing.
type OpenAI struct{ c httpClient }

func NewOpenAI(base string, headers map[string]string) *OpenAI {
	return &OpenAI{c: newHTTPClient(base, headers)}
}

func (o *OpenAI) Models(ctx context.Context) ([]string, error) {
	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := o.c.do(ctx, http.MethodGet, "/v1/models", nil, &list); err != nil {
		return nil, err
	}
	out := make([]string, len(list.Data))
	for i, m := range list.Data {
		out[i] = m.ID
	}
	return out, nil
}

func (o *OpenAI) Load(ctx context.Context, name string) error {
	return o.c.do(ctx, http.MethodPost, "/v1/chat/completions", map[string]any{
		"model": name, "max_tokens": 1, "messages": []map[string]string{{"role": "user", "content": "hi"}},
	}, nil)
}

func (o *OpenAI) Loaded(ctx context.Context, name string) (bool, error) {
	models, err := o.Models(ctx)
	return slices.Contains(models, name), err
}

func (o *OpenAI) Unload(context.Context, string) error { return nil }

// Ollama loads models on demand and can unload them, which is what makes
// scaling to zero free memory.
type Ollama struct{ c httpClient }

func NewOllama(base string, headers map[string]string) *Ollama {
	return &Ollama{c: newHTTPClient(base, headers)}
}

type ollamaList struct {
	Models []struct {
		Name string `json:"name"`
	} `json:"models"`
}

func (o *Ollama) list(ctx context.Context, path string) ([]string, error) {
	var l ollamaList
	if err := o.c.do(ctx, http.MethodGet, path, nil, &l); err != nil {
		return nil, err
	}
	out := make([]string, len(l.Models))
	for i, m := range l.Models {
		out[i] = m.Name
	}
	return out, nil
}

func (o *Ollama) Models(ctx context.Context) ([]string, error) { return o.list(ctx, "/api/tags") }

// Load with keep_alive -1 keeps the model in memory until it is unloaded.
// Requests through the OpenAI API still reset that to the server's default,
// so run Ollama with OLLAMA_KEEP_ALIVE=-1; the health check reloads it
// either way.
func (o *Ollama) Load(ctx context.Context, name string) error {
	return o.c.do(ctx, http.MethodPost, "/api/generate", map[string]any{"model": name, "keep_alive": -1}, nil)
}

func (o *Ollama) Loaded(ctx context.Context, name string) (bool, error) {
	loaded, err := o.list(ctx, "/api/ps")
	return slices.Contains(loaded, name), err
}

func (o *Ollama) Unload(ctx context.Context, name string) error {
	return o.c.do(ctx, http.MethodPost, "/api/generate", map[string]any{"model": name, "keep_alive": 0}, nil)
}

// Fake serves any model, for running the platform without a model server.
type Fake struct {
	LoadDelay   time.Duration
	FailureRate float64

	mu     sync.Mutex
	loaded map[string]bool
}

func (f *Fake) Models(context.Context) ([]string, error) { return []string{placement.AnyModel}, nil }

func (f *Fake) Load(ctx context.Context, name string) error {
	select {
	case <-time.After(f.LoadDelay):
	case <-ctx.Done():
		return ctx.Err()
	}
	if f.FailureRate > 0 && rand.Float64() < f.FailureRate {
		return fmt.Errorf("simulated load failure")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.loaded == nil {
		f.loaded = map[string]bool{}
	}
	f.loaded[name] = true
	return nil
}

func (f *Fake) Loaded(_ context.Context, name string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loaded[name], nil
}

func (f *Fake) Unload(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.loaded, name)
	return nil
}

// HTTPControlPlane sends heartbeats to the control plane's API.
type HTTPControlPlane struct{ c httpClient }

func NewHTTPControlPlane(base, token string) *HTTPControlPlane {
	return &HTTPControlPlane{c: newHTTPClient(base, map[string]string{"Authorization": "Bearer " + token})}
}

func (h *HTTPControlPlane) Heartbeat(ctx context.Context, hb model.Heartbeat) (*model.HeartbeatReply, error) {
	var reply model.HeartbeatReply
	if err := h.c.do(ctx, http.MethodPost, "/api/v1/nodes/heartbeat", hb, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}
