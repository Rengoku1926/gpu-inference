package provisioner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

const readyPollInterval = time.Second

var ErrNoFreeEndpoint = errors.New("every configured endpoint is already used by this model")

type ReplicaLister interface {
	ListByModel(ctx context.Context, modelID int64, activeOnly bool) ([]*model.Replica, error)
}

type StaticConfig struct {
	Endpoints []string          // OpenAI-compatible base URLs, without /v1
	Headers   map[string]string // auth for those endpoints
}

// Static hands out model servers that already exist: Ollama on this machine,
// or vLLM deployed elsewhere. It doesn't create or destroy anything; a
// replica is ready once its endpoint lists the model.
type Static struct {
	cfg      StaticConfig
	replicas ReplicaLister
	client   *http.Client
}

func NewStatic(cfg StaticConfig, replicas ReplicaLister) *Static {
	return &Static{
		cfg:      cfg,
		replicas: replicas,
		client: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (s *Static) Owns(endpoint string) bool { return slices.Contains(s.cfg.Endpoints, endpoint) }

// Start claims an endpoint the model isn't using yet and waits for it. The
// first probe is also what wakes a server that scales to zero.
func (s *Static) Start(ctx context.Context, m *model.Model, r *model.Replica) (string, error) {
	active, err := s.replicas.ListByModel(ctx, m.ID, true)
	if err != nil {
		return "", err
	}
	used := map[string]bool{}
	for _, rep := range active {
		if rep.Endpoint != nil {
			used[*rep.Endpoint] = true
		}
	}
	i := slices.IndexFunc(s.cfg.Endpoints, func(e string) bool { return !used[e] })
	if i < 0 {
		return "", ErrNoFreeEndpoint
	}
	endpoint := s.cfg.Endpoints[i]

	for {
		err := s.probe(ctx, endpoint, m.HFRepo)
		if err == nil {
			return endpoint, nil
		}
		select {
		case <-time.After(readyPollInterval):
		case <-ctx.Done():
			return "", fmt.Errorf("endpoint %s not ready: %w", endpoint, err)
		}
	}
}

// Stop has nothing to shut down; the router stops using the replica as soon
// as it is no longer ready.
func (s *Static) Stop(ctx context.Context, m *model.Model, r *model.Replica) error { return ctx.Err() }

func (s *Static) probe(ctx context.Context, endpoint, modelID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/v1/models", nil)
	if err != nil {
		return err
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}

	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&list); err != nil {
		return fmt.Errorf("decode model list: %w", err)
	}
	for _, served := range list.Data {
		if served.ID == modelID {
			return nil
		}
	}
	return fmt.Errorf("model %q is not served there", modelID)
}
