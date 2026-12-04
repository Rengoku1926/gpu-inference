package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// cp is a control plane that hands out fixed assignments and records reports.
type cp struct {
	mu          sync.Mutex
	assignments []model.Assignment
	last        model.Heartbeat
	beats       int
	down        bool
}

func (c *cp) Heartbeat(_ context.Context, hb model.Heartbeat) (*model.HeartbeatReply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.last, c.beats = hb, c.beats+1
	if c.down {
		return nil, errors.New("control plane down")
	}
	return &model.HeartbeatReply{Assignments: c.assignments}, nil
}

func (c *cp) set(a ...model.Assignment) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.assignments = a
}

func (c *cp) state(id int64) (model.ReplicaReport, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.last.Replicas {
		if r.ReplicaID == id {
			return r, true
		}
	}
	return model.ReplicaReport{}, false
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func start(t *testing.T, rt Runtime, c ControlPlane) context.CancelFunc {
	t.Helper()
	a := New(Config{Name: "n", Endpoint: "http://n", Slots: 2, Interval: 20 * time.Millisecond, LoadTimeout: time.Second, HealthFailures: 3},
		rt, c, zerolog.Nop())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return cancel
}

func TestLoadsAndReportsReady(t *testing.T) {
	c, rt := &cp{}, &Fake{LoadDelay: 50 * time.Millisecond}
	c.set(model.Assignment{ReplicaID: 1, Model: "a", Action: model.ActionRun})
	start(t, rt, c)
	eventually(t, "replica is ready", func() bool { r, _ := c.state(1); return r.State == model.ReplicaStateReady })
	if r, _ := c.state(1); r.LoadMs < 50 {
		t.Errorf("load_ms = %d", r.LoadMs)
	}
}

func TestUnloadsOnlyWhatItLoaded(t *testing.T) {
	c, rt := &cp{}, &Fake{}
	rt.Load(context.Background(), "users-own") // loaded by someone else
	c.set(model.Assignment{ReplicaID: 1, Model: "a", Action: model.ActionRun})
	start(t, rt, c)
	eventually(t, "a is loaded", func() bool { ok, _ := rt.Loaded(context.Background(), "a"); return ok })

	c.set(model.Assignment{ReplicaID: 1, Model: "a", Action: model.ActionDrain})
	time.Sleep(100 * time.Millisecond)
	if ok, _ := rt.Loaded(context.Background(), "a"); !ok {
		t.Fatal("unloaded while still draining")
	}
	c.set()
	eventually(t, "a is unloaded", func() bool { ok, _ := rt.Loaded(context.Background(), "a"); return !ok })
	eventually(t, "replica is no longer reported", func() bool { _, ok := c.state(1); return !ok })
	if ok, _ := rt.Loaded(context.Background(), "users-own"); !ok {
		t.Fatal("unloaded a model the agent never loaded")
	}
}

func TestReloadsEvictedModel(t *testing.T) {
	c, rt := &cp{}, &Fake{}
	c.set(model.Assignment{ReplicaID: 1, Model: "a", Action: model.ActionRun})
	start(t, rt, c)
	eventually(t, "ready", func() bool { r, _ := c.state(1); return r.State == model.ReplicaStateReady })
	rt.Unload(context.Background(), "a") // the server dropped it by itself
	eventually(t, "reloaded", func() bool { ok, _ := rt.Loaded(context.Background(), "a"); return ok })
	if r, _ := c.state(1); r.State != model.ReplicaStateReady {
		t.Fatalf("state %s after a reload that worked", r.State)
	}
}

// broken loads once, then loses the model and can't load it again.
type broken struct {
	Fake
	mu    sync.Mutex
	loads int
}

func (b *broken) Load(ctx context.Context, name string) error {
	b.mu.Lock()
	b.loads++
	n := b.loads
	b.mu.Unlock()
	if n > 1 {
		return errors.New("out of memory")
	}
	return b.Fake.Load(ctx, name)
}

func TestReportsFailedAfterRepeatedHealthFailures(t *testing.T) {
	c, rt := &cp{}, &broken{}
	c.set(model.Assignment{ReplicaID: 1, Model: "a", Action: model.ActionRun})
	start(t, rt, c)
	eventually(t, "ready", func() bool { r, _ := c.state(1); return r.State == model.ReplicaStateReady })
	rt.Fake.Unload(context.Background(), "a")
	eventually(t, "failed", func() bool { r, _ := c.state(1); return r.State == model.ReplicaStateFailed })
	r, _ := c.state(1)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if !strings.Contains(r.Error, "out of memory") || rt.loads < 4 { // 1 load, then 3 failed reloads
		t.Fatalf("error %q after %d loads", r.Error, rt.loads)
	}
}

func TestReportsLoadFailure(t *testing.T) {
	c := &cp{}
	c.set(model.Assignment{ReplicaID: 1, Model: "a", Action: model.ActionRun})
	start(t, &Fake{FailureRate: 1}, c)
	eventually(t, "failed", func() bool { r, _ := c.state(1); return r.State == model.ReplicaStateFailed })
}

func TestKeepsServingWhileControlPlaneIsDown(t *testing.T) {
	c, rt := &cp{}, &Fake{}
	c.set(model.Assignment{ReplicaID: 1, Model: "a", Action: model.ActionRun})
	start(t, rt, c)
	eventually(t, "ready", func() bool { r, _ := c.state(1); return r.State == model.ReplicaStateReady })
	c.mu.Lock()
	c.down, c.beats = true, 0
	c.mu.Unlock()
	eventually(t, "a few failed heartbeats", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.beats > 5 })
	if ok, _ := rt.Loaded(context.Background(), "a"); !ok {
		t.Fatal("unloaded the model because the control plane was unreachable")
	}
}

func TestLeavesAndUnloadsOnShutdown(t *testing.T) {
	c, rt := &cp{}, &Fake{}
	rt.Load(context.Background(), "users-own")
	c.set(model.Assignment{ReplicaID: 1, Model: "a", Action: model.ActionRun})
	stop := start(t, rt, c)
	eventually(t, "ready", func() bool { r, _ := c.state(1); return r.State == model.ReplicaStateReady })
	stop()
	eventually(t, "left", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.last.Leaving })
	eventually(t, "a unloaded", func() bool { ok, _ := rt.Loaded(context.Background(), "a"); return !ok })
	if ok, _ := rt.Loaded(context.Background(), "users-own"); !ok {
		t.Fatal("unloaded a model the agent never loaded")
	}
}

// ollama mimics the parts of Ollama's API the runtime uses.
func ollama(t *testing.T) (*Ollama, *map[string]bool) {
	loaded := map[string]bool{}
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/api/tags":
			fmt.Fprint(w, `{"models":[{"name":"a:1"},{"name":"b:2"}]}`)
		case "/api/ps":
			var names []string
			for n := range loaded {
				names = append(names, fmt.Sprintf(`{"name":%q}`, n))
			}
			fmt.Fprintf(w, `{"models":[%s]}`, strings.Join(names, ","))
		case "/api/generate":
			body, _ := io.ReadAll(r.Body)
			name := strings.Split(strings.Split(string(body), `"model":"`)[1], `"`)[0]
			if strings.Contains(string(body), `"keep_alive":0`) {
				delete(loaded, name)
			} else if strings.Contains(string(body), `"keep_alive":-1`) {
				loaded[name] = true
			}
			fmt.Fprint(w, `{}`)
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(srv.Close)
	return NewOllama(srv.URL, nil), &loaded
}

func TestOllamaRuntime(t *testing.T) {
	o, _ := ollama(t)
	ctx := context.Background()
	if models, err := o.Models(ctx); err != nil || strings.Join(models, ",") != "a:1,b:2" {
		t.Fatalf("models %v, %v", models, err)
	}
	if err := o.Load(ctx, "a:1"); err != nil {
		t.Fatal(err)
	}
	if ok, err := o.Loaded(ctx, "a:1"); !ok || err != nil {
		t.Fatalf("loaded %v, %v", ok, err)
	}
	if err := o.Unload(ctx, "a:1"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := o.Loaded(ctx, "a:1"); ok {
		t.Fatal("still loaded")
	}
}

// openAIServer answers chat requests with the given statuses in turn, the
// last one from then on, and counts every request.
func openAIServer(t *testing.T, statuses ...int) (*OpenAI, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		status := statuses[min(n, len(statuses))-1]
		if r.URL.Path == "/v1/models" {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		io.WriteString(w, `{"data":[{"id":"m"}]}`)
	}))
	t.Cleanup(srv.Close)
	o := NewOpenAI(srv.URL, nil)
	o.retryEvery = 5 * time.Millisecond
	return o, &calls
}

func TestOpenAILoadWaitsWhileServerStarts(t *testing.T) {
	o, calls := openAIServer(t, http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout, http.StatusOK)
	if err := o.Load(context.Background(), "m"); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 4 {
		t.Fatalf("%d requests, want 4", calls.Load())
	}
}

func TestOpenAILoadFailsAtOnceOnRealErrors(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusNotFound, http.StatusInternalServerError} {
		o, calls := openAIServer(t, status)
		err := o.Load(context.Background(), "m")
		var se *StatusError
		if !errors.As(err, &se) || se.Status != status || calls.Load() != 1 {
			t.Fatalf("status %d: err %v after %d requests, want it at once", status, err, calls.Load())
		}
	}
}

func TestOpenAILoadGivesUpAtTheLoadTimeout(t *testing.T) {
	o, calls := openAIServer(t, http.StatusServiceUnavailable)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	err := o.Load(ctx, "m")
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "503") || calls.Load() < 2 {
		t.Fatalf("err %v after %d requests", err, calls.Load())
	}
}

func TestOpenAILoadRetriesWhenNothingListens(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	o := NewOpenAI(srv.URL, nil)
	o.retryEvery = 5 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := o.Load(ctx, "m"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v, want it to keep trying until the deadline", err)
	}
}

// A serverless GPU starts on any request. With a fixed model list the agent
// must leave the server alone while it has nothing to run there.
func TestFixedModelsLeaveAnIdleServerAlone(t *testing.T) {
	o, calls := openAIServer(t, http.StatusOK)
	c := &cp{}
	start(t, Fixed{Runtime: o, Names: []string{"m"}}, c)
	eventually(t, "ten heartbeats", func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.beats >= 10 })
	c.mu.Lock()
	models := c.last.Models
	c.mu.Unlock()
	if strings.Join(models, ",") != "m" || calls.Load() != 0 {
		t.Fatalf("reported %v after %d requests to the server, want [m] and none", models, calls.Load())
	}

	// Once it runs a replica, it loads and checks it as usual.
	c.set(model.Assignment{ReplicaID: 1, Model: "m", Action: model.ActionRun})
	eventually(t, "replica ready", func() bool { r, ok := c.state(1); return ok && r.State == model.ReplicaStateReady })
	if calls.Load() == 0 {
		t.Fatal("never loaded")
	}
}
