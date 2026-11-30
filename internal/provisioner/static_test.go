package provisioner

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

type lister []*model.Replica

func (l lister) ListByModel(context.Context, int64, bool) ([]*model.Replica, error) { return l, nil }

func TestStaticWaitsUntilModelIsServed(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		w.Write([]byte(`{"data":[{"id":"org/repo"}]}`))
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	m := &model.Model{ID: 1, HFRepo: "org/repo"}
	taken := "http://taken"
	p := NewStatic(StaticConfig{Endpoints: []string{taken, srv.URL}}, lister{{Endpoint: &taken}})
	if got, err := p.Start(ctx, m, &model.Replica{}); err != nil || got != srv.URL {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := p.Start(ctx, &model.Model{HFRepo: "other"}, &model.Replica{}); err == nil {
		t.Fatal("ready without serving the model")
	}
}

func TestStaticRunsOutOfEndpoints(t *testing.T) {
	e := "http://a"
	p := NewStatic(StaticConfig{Endpoints: []string{e}}, lister{{Endpoint: &e}})
	if _, err := p.Start(context.Background(), &model.Model{}, &model.Replica{}); !errors.Is(err, ErrNoFreeEndpoint) {
		t.Fatalf("err = %v", err)
	}
}
