package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/config"
	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/handler"
	"github.com/Rengoku1926/gpu-inference/internal/inference"
	"github.com/Rengoku1926/gpu-inference/internal/metrics"
	"github.com/Rengoku1926/gpu-inference/internal/model"
	"github.com/Rengoku1926/gpu-inference/internal/router"
	"github.com/Rengoku1926/gpu-inference/internal/server"
)

type store struct {
	max       int
	endpoints []string
	touched   *atomic.Int64
}

func (s store) GetByName(_ context.Context, name string) (*model.Model, error) {
	if name != "m" {
		return nil, errs.ErrNotFound
	}
	return &model.Model{ID: 1, Name: "m", HFRepo: "org/repo", MaxReplicas: s.max}, nil
}

func (s store) Touch(context.Context, int64, time.Time) error {
	if s.touched != nil {
		s.touched.Add(1)
	}
	return nil
}

func (s store) ListByModel(context.Context, int64, bool) ([]*model.Replica, error) {
	var out []*model.Replica
	for i, e := range s.endpoints {
		out = append(out, &model.Replica{ID: int64(i + 1), Status: model.ReplicaStatusReady, Endpoint: &e})
	}
	// Must never be picked.
	fake := "fake://m/replica-9"
	return append(out,
		&model.Replica{ID: 8, Status: model.ReplicaStatusStarting},
		&model.Replica{ID: 9, Status: model.ReplicaStatusReady, Endpoint: &fake}), nil
}

func newRouter(endpoints ...string) *router.Router {
	s := store{max: 1, endpoints: endpoints}
	return router.New(router.Config{
		StartTimeout: time.Second, IdleTimeout: 300 * time.Millisecond, RequestTimeout: 5 * time.Second,
		Headers: map[string]string{"Modal-Key": "secret"},
	}, s, s, s, zerolog.Nop())
}

// serve runs the real server stack, with server timeouts far shorter than
// the streams in these tests.
func serve(t *testing.T, rt *router.Router) string {
	t.Helper()
	m := metrics.New(nil, zerolog.Nop())
	srv := httptest.NewUnstartedServer(server.NewRouter(config.ServerConfig{}, zerolog.Nop(), server.Handlers{
		Health:  handler.NewHealthHandler(nil, nil),
		Chat:    handler.NewChatHandler(rt, &m.Chat),
		Metrics: m.Handler(),
	}))
	srv.Config.ReadTimeout = 200 * time.Millisecond
	srv.Config.WriteTimeout = 200 * time.Millisecond
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.URL
}

func upstream(t *testing.T, h http.HandlerFunc) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}

func send(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", text)
	w.(http.Flusher).Flush()
}

func sendDone(w http.ResponseWriter) {
	fmt.Fprint(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n")
}

func post(t *testing.T, url, body string) (int, string) {
	t.Helper()
	resp, err := http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v (got %q)", err, data)
	}
	return resp.StatusCode, string(data)
}

const streamBody = `{"model":"m","stream":true,"temperature":0.5,"messages":[{"role":"user","content":"hi"}]}`

func TestStreamOutlivesServerTimeouts(t *testing.T) {
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		for i := range 8 {
			send(w, fmt.Sprintf("t%d", i))
			time.Sleep(100 * time.Millisecond)
		}
		sendDone(w)
	})
	status, body := post(t, serve(t, newRouter(up)), streamBody)
	if status != 200 || !strings.Contains(body, "t7") || !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("status %d, body %q", status, body)
	}
}

func TestTokensAreFlushedOneByOne(t *testing.T) {
	release := make(chan struct{})
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		send(w, "first")
		<-release
		sendDone(w)
	})
	defer close(release)
	got := make(chan string, 1)
	url := serve(t, newRouter(up))
	go func() {
		resp, err := http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
		if err != nil {
			got <- err.Error()
			return
		}
		defer resp.Body.Close()
		buf := make([]byte, 1024)
		n, _ := resp.Body.Read(buf)
		got <- string(buf[:n])
	}()
	select {
	case body := <-got:
		if !strings.Contains(body, "first") {
			t.Fatalf("got %q", body)
		}
	case <-time.After(200 * time.Millisecond): // before the idle timeout flushes an error
		t.Error("first token was buffered")
	}
}

func TestRequestIsRewrittenForReplica(t *testing.T) {
	var got map[string]any
	var key string
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		key = r.Header.Get("Modal-Key")
		json.NewDecoder(r.Body).Decode(&got)
		send(w, "x")
		sendDone(w)
	})
	post(t, serve(t, newRouter(up)), streamBody)
	if got["model"] != "org/repo" || got["max_tokens"] != float64(128) || got["temperature"] != 0.5 || key != "secret" {
		t.Fatalf("upstream got %v, key %q", got, key)
	}
}

func TestBusyReplicaFailsOverToAnother(t *testing.T) {
	var busyHits, goodHits atomic.Int64
	busy := upstream(t, func(w http.ResponseWriter, r *http.Request) { busyHits.Add(1); w.WriteHeader(503) })
	good := upstream(t, func(w http.ResponseWriter, r *http.Request) { goodHits.Add(1); send(w, "x"); sendDone(w) })
	url := serve(t, newRouter(busy, "http://127.0.0.1:1", good))
	for range 6 {
		if status, body := post(t, url, streamBody); status != 200 || !strings.Contains(body, "[DONE]") {
			t.Fatalf("status %d, body %q", status, body)
		}
	}
	if goodHits.Load() != 6 || busyHits.Load() == 0 {
		t.Fatalf("good %d, busy %d", goodHits.Load(), busyHits.Load())
	}
}

func TestColdReplicaIsWaitedFor(t *testing.T) {
	var hits atomic.Int64
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) < 3 {
			w.WriteHeader(503)
			return
		}
		send(w, "x")
		sendDone(w)
	})
	if status, _ := post(t, serve(t, newRouter(up)), streamBody); status != 200 {
		t.Fatalf("status %d", status)
	}
}

func TestCutStreamIsReportedAndNotRetried(t *testing.T) {
	var hits atomic.Int64
	for name, behave := range map[string]func(http.ResponseWriter, *http.Request){
		"dies":   func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) },
		"ends":   func(w http.ResponseWriter, r *http.Request) {},
		"stalls": func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
	} {
		t.Run(name, func(t *testing.T) {
			hits.Store(0)
			up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				io.Copy(io.Discard, r.Body)
				send(w, "partial")
				behave(w, r)
			})
			start := time.Now()
			_, body := post(t, serve(t, newRouter(up)), streamBody)
			if took := time.Since(start); took > 2*time.Second {
				t.Fatalf("took %s, should not wait for the request timeout", took)
			}
			if !strings.Contains(body, "partial") || !strings.Contains(body, "upstream_error") || strings.Contains(body, "[DONE]") {
				t.Fatalf("body %q", body)
			}
			if hits.Load() != 1 {
				t.Fatalf("replica called %d times", hits.Load())
			}
		})
	}
}

func TestClientDisconnectStopsGeneration(t *testing.T) {
	stopped := make(chan struct{})
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		send(w, "x")
		<-r.Context().Done()
		close(stopped)
	})
	// Long idle timeout, so only the disconnect can stop it.
	s := store{max: 1, endpoints: []string{up}}
	rt := router.New(router.Config{StartTimeout: time.Second, IdleTimeout: time.Minute, RequestTimeout: time.Minute}, s, s, s, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", serve(t, rt)+"/v1/chat/completions", strings.NewReader(streamBody))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Read(make([]byte, 64))
	cancel()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("replica kept generating")
	}
}

func TestConnectionIsReused(t *testing.T) {
	remotes := make(chan string, 2)
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		remotes <- r.RemoteAddr
		send(w, "x")
		sendDone(w)
		w.(http.Flusher).Flush()
		time.Sleep(50 * time.Millisecond) // end of body arrives after [DONE]
	})
	url := serve(t, newRouter(up))
	post(t, url, streamBody)
	time.Sleep(50 * time.Millisecond)
	post(t, url, streamBody)
	if a, b := <-remotes, <-remotes; a != b {
		t.Fatalf("new connection per request: %s, %s", a, b)
	}
}

func TestNonStreaming(t *testing.T) {
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond) // past the server's timeouts
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"ok":true}`))
	})
	status, body := post(t, serve(t, newRouter(up)), `{"model":"m","messages":[{}]}`)
	if status != 200 || body != `{"ok":true}` {
		t.Fatalf("status %d, body %q", status, body)
	}
}

func TestChatErrors(t *testing.T) {
	reply := func(status int) string {
		return upstream(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
			w.Write([]byte("replica detail"))
		})
	}
	tests := map[string]struct {
		rt       *router.Router
		body     string
		status   int
		contains string
	}{
		"bad json":      {newRouter(), `{`, 400, "invalid JSON"},
		"null":          {newRouter(), `null`, 400, "model is required"},
		"no messages":   {newRouter(), `{"model":"m"}`, 400, "messages"},
		"token limit":   {newRouter(), `{"model":"m","messages":[{}],"max_tokens":5000}`, 400, "max_tokens"},
		"token limit 2": {newRouter(), `{"model":"m","messages":[{}],"max_completion_tokens":5000}`, 400, "max_tokens"},
		"unknown model": {newRouter(), `{"model":"nope","messages":[{}]}`, 404, "not found"},
		"no replicas":   {newRouter(), streamBody, 503, "no replica"},
		"input refused": {newRouter(reply(400)), streamBody, 400, "replica detail"},
		"our auth bad":  {newRouter(reply(401)), streamBody, 502, "replica returned an error"},
		"redirect":      {newRouter(reply(303)), streamBody, 502, "replica returned an error"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			status, body := post(t, serve(t, tc.rt), tc.body)
			if status != tc.status || !strings.Contains(body, tc.contains) {
				t.Fatalf("status %d, body %q", status, body)
			}
		})
	}
}

func TestDisabledModelFailsFast(t *testing.T) {
	s := store{}
	rt := router.New(router.Config{StartTimeout: time.Minute, IdleTimeout: time.Minute, RequestTimeout: time.Minute}, s, s, s, zerolog.Nop())
	start := time.Now()
	if status, body := post(t, serve(t, rt), streamBody); status != 503 || !strings.Contains(body, "disabled") || time.Since(start) > time.Second {
		t.Fatalf("status %d after %s: %s", status, time.Since(start), body)
	}
}

// A model scaled to zero has no ready replicas: the request records activity
// (which makes the reconciler start one) and waits for it.
func TestRequestWakesModelAndWaits(t *testing.T) {
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) { send(w, "x"); sendDone(w) })
	var touched atomic.Int64
	waking := &wakingStore{store: store{max: 1, touched: &touched}, wakeAfter: 300 * time.Millisecond, endpoint: up}
	rt := router.New(router.Config{StartTimeout: 5 * time.Second, IdleTimeout: time.Second, RequestTimeout: 10 * time.Second},
		waking, waking, waking, zerolog.Nop())
	start := time.Now()
	status, _ := post(t, serve(t, rt), streamBody)
	if status != 200 || time.Since(start) < 300*time.Millisecond {
		t.Fatalf("status %d after %s", status, time.Since(start))
	}
	time.Sleep(50 * time.Millisecond)
	if touched.Load() != 1 {
		t.Fatalf("activity recorded %d times", touched.Load())
	}
}

// wakingStore has no replicas until wakeAfter has passed since the first touch.
type wakingStore struct {
	store
	wakeAfter time.Duration
	endpoint  string
	woke      atomic.Int64
}

func (s *wakingStore) Touch(ctx context.Context, id int64, at time.Time) error {
	s.woke.CompareAndSwap(0, at.UnixNano())
	return s.store.Touch(ctx, id, at)
}

func (s *wakingStore) ListByModel(context.Context, int64, bool) ([]*model.Replica, error) {
	if w := s.woke.Load(); w == 0 || time.Since(time.Unix(0, w)) < s.wakeAfter {
		return nil, nil
	}
	return []*model.Replica{{ID: 1, Status: model.ReplicaStatusReady, Endpoint: &s.endpoint}}, nil
}

func TestEngineCollectsStream(t *testing.T) {
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) { send(w, "Hel"); send(w, "lo"); sendDone(w) })
	job := &model.Job{ModelName: "m", Payload: []byte(`{"prompt":"hi","max_tokens":5}`)}
	data, err := inference.NewOpenAIEngine(newRouter(up)).Generate(context.Background(), job)
	if err != nil {
		t.Fatal(err)
	}
	var res model.InferenceResult
	json.Unmarshal(data, &res)
	if res.Text != "Hello" || res.PromptTokens != 3 || res.CompletionTokens != 2 {
		t.Fatalf("result %+v", res)
	}
}

func TestEngineRejectsCutStream(t *testing.T) {
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) { send(w, "Hel") })
	job := &model.Job{ModelName: "m", Payload: []byte(`{"prompt":"hi","max_tokens":5}`)}
	if _, err := inference.NewOpenAIEngine(newRouter(up)).Generate(context.Background(), job); !errors.Is(err, router.ErrStreamCut) {
		t.Fatalf("err = %v, a partial answer must not complete the job", err)
	}
}

// A shed request gets 503 with Retry-After, in the OpenAI error shape, so
// clients back off and retry instead of treating it as a failure.
func TestShedRequestGets503WithRetryAfter(t *testing.T) {
	release := make(chan struct{})
	up := upstream(t, func(w http.ResponseWriter, r *http.Request) {
		send(w, "hold")
		select {
		case <-release:
		case <-r.Context().Done():
		}
		sendDone(w)
	})
	defer close(release)
	s := store{max: 1, endpoints: []string{up}} // max_concurrency 0 means 1
	rt := router.New(router.Config{
		StartTimeout: 2 * time.Second, IdleTimeout: 2 * time.Second, RequestTimeout: 5 * time.Second, MaxQueue: 1,
	}, s, s, s, zerolog.Nop())
	url := serve(t, rt)

	holding := make(chan struct{})
	go func() { // takes the only slot
		resp, err := http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
		if err == nil {
			defer resp.Body.Close()
			resp.Body.Read(make([]byte, 64))
		}
		close(holding)
		<-release
	}()
	<-holding
	go http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(streamBody)) // queued
	time.Sleep(100 * time.Millisecond)

	resp, err := http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got struct {
		Error struct{ Type string } `json:"error"`
	}
	json.NewDecoder(resp.Body).Decode(&got)
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" || got.Error.Type != "overloaded_error" {
		t.Fatalf("status %d, Retry-After %q, type %q", resp.StatusCode, resp.Header.Get("Retry-After"), got.Error.Type)
	}
}
