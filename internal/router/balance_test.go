package router

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// stub is the model and replica store. Replicas can be swapped mid test.
type stub struct {
	mu       sync.Mutex
	limit    int
	replicas []*model.Replica
	touches  atomic.Int64
}

func (s *stub) GetByName(_ context.Context, name string) (*model.Model, error) {
	return &model.Model{ID: 1, Name: name, HFRepo: "org/repo", MaxReplicas: 4, MaxConcurrency: s.limit}, nil
}

func (s *stub) Touch(context.Context, int64, time.Time) error { s.touches.Add(1); return nil }

func (s *stub) ListByModel(context.Context, int64, bool) ([]*model.Replica, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*model.Replica(nil), s.replicas...), nil
}

func (s *stub) set(endpoints ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replicas = nil
	for i, e := range endpoints {
		s.replicas = append(s.replicas, &model.Replica{ID: int64(i + 1), Status: model.ReplicaStatusReady, Endpoint: &e})
	}
}

// replica is an upstream that streams one token, then waits on its gate
// (if any) before finishing. It records how many requests it got.
type replica struct {
	url    string
	hits   atomic.Int64
	status atomic.Int64 // answer with this instead, when not zero
	gate   chan struct{}
}

func newReplica(t *testing.T, gated bool) *replica {
	t.Helper()
	rp := &replica{}
	if gated {
		rp.gate = make(chan struct{})
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rp.hits.Add(1)
		if s := rp.status.Load(); s != 0 {
			w.WriteHeader(int(s))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		w.(http.Flusher).Flush()
		if rp.gate != nil {
			select {
			case <-rp.gate:
			case <-r.Context().Done():
				return
			}
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(rp.open)
	rp.url = srv.URL
	return rp
}

func (rp *replica) open() {
	if rp.gate != nil {
		select {
		case <-rp.gate:
		default:
			close(rp.gate)
		}
	}
}

func newTestRouter(s *stub, cfg Config) *Router {
	if cfg.StartTimeout == 0 {
		cfg.StartTimeout = 3 * time.Second
	}
	cfg.IdleTimeout, cfg.RequestTimeout = 3*time.Second, 5*time.Second
	return New(cfg, s, s, s, zerolog.Nop())
}

func body(*model.Model) ([]byte, error) { return []byte(`{}`), nil }

// finish reads a response to the end and closes it.
func finish(t *testing.T, resp *Response) {
	t.Helper()
	defer resp.Close()
	for {
		ev, err := resp.Stream.Next()
		if err != nil {
			t.Errorf("stream: %v", err)
			return
		}
		if ev.Done {
			return
		}
	}
}

// opened is Open run in the background.
type opened struct {
	resp *Response
	err  error
	took time.Duration
}

func openAsync(rt *Router, ctx context.Context) chan opened {
	ch := make(chan opened, 1)
	go func() {
		start := time.Now()
		resp, err := rt.Open(ctx, "m", true, body)
		ch <- opened{resp, err, time.Since(start)}
	}()
	return ch
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (r *Router) queued() int {
	g := r.gateFor(1)
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiters)
}

func (r *Router) busy() int {
	g := r.gateFor(1)
	g.mu.Lock()
	defer g.mu.Unlock()
	n := 0
	for _, v := range g.inflight {
		n += v
	}
	return n
}

func shedReason(err error) string {
	var shed *ShedError
	if errors.As(err, &shed) {
		return shed.Reason
	}
	return ""
}

// One long request is running. Least outstanding sends every short request
// that follows to the idle replica; round robin sends half of them to the
// busy one, where on a real engine they would share its batch.
func TestLeastOutstandingAvoidsTheBusyReplica(t *testing.T) {
	for _, tc := range []struct {
		policy Policy
		onBusy func(int64) bool
	}{
		{LeastOutstanding, func(n int64) bool { return n == 0 }},
		{RoundRobin, func(n int64) bool { return n >= 2 }},
	} {
		t.Run(string(tc.policy), func(t *testing.T) {
			a, b := newReplica(t, true), newReplica(t, false)
			s := &stub{limit: 8}
			s.set(a.url, b.url)
			rt := newTestRouter(s, Config{Policy: tc.policy})

			// Make the long request land on a: b gets it first only if
			// the turn says so, so retry until a has it.
			var long *Response
			for long == nil {
				resp, err := rt.Open(t.Context(), "m", true, body)
				if err != nil {
					t.Fatal(err)
				}
				if resp.ReplicaID == 1 {
					long = resp
					break
				}
				finish(t, resp)
			}
			before := a.hits.Load()

			for range 4 {
				resp, err := rt.Open(t.Context(), "m", true, body)
				if err != nil {
					t.Fatal(err)
				}
				if resp.ReplicaID == 1 {
					resp.Close() // a is gated; don't wait for it
				} else {
					finish(t, resp)
				}
			}
			if got := a.hits.Load() - before; !tc.onBusy(got) {
				t.Errorf("%d of 4 short requests went to the busy replica", got)
			}
			a.open()
			finish(t, long)
		})
	}
}

// With one slot, the rest wait. They get it in arrival order (reading them
// in order would deadlock otherwise: a later one would hold the slot), and
// each starts as soon as the one before frees it, not at the next poll.
func TestRequestsQueueInOrderForAFreeSlot(t *testing.T) {
	for _, policy := range []Policy{LeastOutstanding, RoundRobin} {
		t.Run(string(policy), func(t *testing.T) {
			a := newReplica(t, true)
			s := &stub{limit: 1}
			s.set(a.url)
			rt := newTestRouter(s, Config{Policy: policy})

			first, err := rt.Open(t.Context(), "m", true, body)
			if err != nil {
				t.Fatal(err)
			}
			// Queue three, one at a time so their order is known.
			var waiting []chan opened
			for i := range 3 {
				waiting = append(waiting, openAsync(rt, t.Context()))
				waitFor(t, fmt.Sprintf("%d queued", i+1), func() bool { return rt.queued() == i+1 })
			}
			if a.hits.Load() != 1 {
				t.Fatalf("replica got %d requests, want 1: the rest must wait", a.hits.Load())
			}

			a.open()
			start := time.Now()
			finish(t, first)
			for i, ch := range waiting {
				got := <-ch
				if got.err != nil {
					t.Fatalf("waiter %d: %v", i, got.err)
				}
				finish(t, got.resp)
			}
			if took := time.Since(start); took > 200*time.Millisecond {
				t.Errorf("three handovers took %s: freed slots must wake the next request", took)
			}
			if rt.busy() != 0 || rt.queued() != 0 {
				t.Fatalf("after everything finished: %d busy, %d queued", rt.busy(), rt.queued())
			}
		})
	}
}

func TestShedWhenTheQueueIsFull(t *testing.T) {
	a := newReplica(t, true)
	s := &stub{limit: 1}
	s.set(a.url)
	rt := newTestRouter(s, Config{MaxQueue: 1})

	first, err := rt.Open(t.Context(), "m", true, body)
	if err != nil {
		t.Fatal(err)
	}
	second := openAsync(rt, t.Context())
	waitFor(t, "one queued", func() bool { return rt.queued() == 1 })

	start := time.Now()
	_, err = rt.Open(t.Context(), "m", true, body)
	if shedReason(err) != ShedQueueFull || !errors.Is(err, errs.ErrOverloaded) {
		t.Fatalf("got %v, want shed with %s", err, ShedQueueFull)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Errorf("shedding took %s; it should not wait", took)
	}
	if a.hits.Load() != 1 {
		t.Errorf("replica got %d requests, want 1", a.hits.Load())
	}

	a.open()
	finish(t, first)
	if got := <-second; got.err != nil {
		t.Fatalf("the queued request: %v", got.err)
	} else {
		finish(t, got.resp)
	}
}

func TestShedAfterWaitingTooLong(t *testing.T) {
	a := newReplica(t, true)
	s := &stub{limit: 1}
	s.set(a.url)
	rt := newTestRouter(s, Config{QueueTimeout: 300 * time.Millisecond})

	first, err := rt.Open(t.Context(), "m", true, body)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	got := <-openAsync(rt, t.Context())
	if shedReason(got.err) != ShedQueueTimeout {
		t.Fatalf("got %v, want shed with %s", got.err, ShedQueueTimeout)
	}
	if got.took < 300*time.Millisecond || got.took > time.Second {
		t.Errorf("shed after %s, want just past the 300ms queue timeout", got.took)
	}
	if rt.queued() != 0 {
		t.Errorf("%d still queued", rt.queued())
	}
}

// With requests holding a slot for about 200ms each and one slot, a request
// with two ahead of it would wait about 600ms. Past a 400ms queue timeout,
// it is told at once instead of after 400ms.
func TestShedAtOnceWhenTheWaitWouldBeTooLong(t *testing.T) {
	a := newReplica(t, true)
	s := &stub{limit: 1}
	s.set(a.url)
	rt := newTestRouter(s, Config{QueueTimeout: 400 * time.Millisecond})

	for range 3 { // learn how long requests hold a slot
		resp, err := rt.Open(t.Context(), "m", true, body)
		if err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(200*time.Millisecond, func() { a.gate <- struct{}{} })
		finish(t, resp)
	}

	holder, err := rt.Open(t.Context(), "m", true, body)
	if err != nil {
		t.Fatal(err)
	}
	next := openAsync(rt, t.Context()) // position 1: about 200ms, fine
	waitFor(t, "one queued", func() bool { return rt.queued() == 1 })

	start := time.Now()
	_, err = rt.Open(t.Context(), "m", true, body)
	if shedReason(err) != ShedPredictedWait {
		t.Fatalf("got %v, want shed with %s", err, ShedPredictedWait)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Errorf("took %s to shed; the point is not waiting", took)
	}
	holder.Close()
	if got := <-next; got.err != nil {
		t.Fatalf("the request ahead was shed too: %v", got.err)
	} else {
		got.resp.Close()
	}
}

// A model scaled to zero has no replica to shed to: requests wait for the
// cold start, however long the queue timeout.
func TestColdStartWaitIsNotShed(t *testing.T) {
	a := newReplica(t, false)
	s := &stub{limit: 1}
	rt := newTestRouter(s, Config{QueueTimeout: 100 * time.Millisecond})

	ch := openAsync(rt, t.Context())
	time.Sleep(500 * time.Millisecond)
	s.set(a.url)
	got := <-ch
	if got.err != nil {
		t.Fatalf("got %v after %s, want to wait for the replica", got.err, got.took)
	}
	finish(t, got.resp)
}

func TestClientLeavingTheQueueFreesItsPlace(t *testing.T) {
	a := newReplica(t, true)
	s := &stub{limit: 1}
	s.set(a.url)
	rt := newTestRouter(s, Config{MaxQueue: 1})

	first, err := rt.Open(t.Context(), "m", true, body)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	gone := openAsync(rt, ctx)
	waitFor(t, "one queued", func() bool { return rt.queued() == 1 })
	cancel()
	if got := <-gone; !errors.Is(got.err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", got.err)
	}
	if rt.queued() != 0 {
		t.Fatal("the cancelled request kept its place")
	}
	next := openAsync(rt, t.Context()) // fits: the queue has room again
	waitFor(t, "one queued", func() bool { return rt.queued() == 1 })
	a.open()
	finish(t, first)
	if got := <-next; got.err != nil {
		t.Fatal(got.err)
	} else {
		finish(t, got.resp)
	}
}

func TestBreakerSkipsAFailingReplicaThenProbesIt(t *testing.T) {
	bad, good := newReplica(t, false), newReplica(t, false)
	bad.status.Store(http.StatusServiceUnavailable)
	s := &stub{limit: 8}
	s.set(bad.url, good.url)
	rt := newTestRouter(s, Config{BreakerFailures: 3, BreakerCooldown: 300 * time.Millisecond})

	call := func() *Response {
		t.Helper()
		resp, err := rt.Open(t.Context(), "m", true, body)
		if err != nil {
			t.Fatal(err)
		}
		finish(t, resp)
		return resp
	}

	for bad.hits.Load() < 3 { // every request still succeeds, via good
		call()
	}
	before := bad.hits.Load()
	for range 10 {
		if resp := call(); resp.Attempts != 1 {
			t.Fatalf("request took %d attempts while the breaker should be open", resp.Attempts)
		}
	}
	if bad.hits.Load() != before {
		t.Fatalf("open breaker let %d requests through", bad.hits.Load()-before)
	}

	// After the cooldown one probe goes through; it fails, so the next
	// cooldown is twice as long.
	time.Sleep(350 * time.Millisecond)
	for bad.hits.Load() == before {
		call()
	}
	if bad.hits.Load() != before+1 {
		t.Fatalf("%d probes, want 1", bad.hits.Load()-before)
	}
	time.Sleep(350 * time.Millisecond) // past the first cooldown, not the second
	for range 5 {
		call()
	}
	if bad.hits.Load() != before+1 {
		t.Fatal("probed again before the doubled cooldown")
	}

	// Fixed: the next probe succeeds and closes the breaker.
	bad.status.Store(0)
	time.Sleep(400 * time.Millisecond)
	for bad.hits.Load() == before+1 {
		call()
	}
	for range 20 {
		call()
	}
	if bad.hits.Load() < before+5 {
		t.Fatalf("replica got %d requests after recovering; the breaker stayed open", bad.hits.Load()-before-1)
	}
}

func TestBreaker(t *testing.T) {
	now := time.Now()
	b := &breaker{}
	for range 2 {
		if b.record(failure, now, 3, time.Second) != breakerSame || b.open() {
			t.Fatal("opened before 3 failures")
		}
	}
	if b.record(success, now, 3, time.Second); b.failures != 0 {
		t.Fatal("success must reset the count: the failures must be in a row")
	}
	for range 3 {
		b.record(failure, now, 3, time.Second)
	}
	if !b.open() || b.allows(now) {
		t.Fatal("not open after 3 failures")
	}
	// Requests sent before it opened finish now. They change nothing.
	b.record(failure, now, 3, time.Second)
	b.record(success, now, 3, time.Second)
	if !b.open() || b.cooldown != time.Second {
		t.Fatalf("late outcomes changed an open breaker: open %v, cooldown %s", b.open(), b.cooldown)
	}

	later := now.Add(time.Second)
	if !b.allows(later) {
		t.Fatal("no probe after the cooldown")
	}
	b.startProbe(later)
	if b.allows(later) {
		t.Fatal("a second probe while the first is out")
	}
	b.record(neutral, later, 3, time.Second) // the probe's client left
	if !b.allows(later) {
		t.Fatal("a probe that told us nothing must let another go")
	}
	b.startProbe(later)
	b.record(failure, later, 3, time.Second)
	if b.cooldown != 2*time.Second || b.allows(later.Add(1500*time.Millisecond)) {
		t.Fatalf("failed probe: cooldown %s, want 2s", b.cooldown)
	}
	at := later
	for range 10 {
		at = at.Add(maxCooldown)
		b.startProbe(at)
		b.record(failure, at, 3, time.Second)
	}
	if b.cooldown != maxCooldown {
		t.Fatalf("cooldown %s, want capped at %s", b.cooldown, maxCooldown)
	}
	b.startProbe(at.Add(maxCooldown))
	if b.record(success, at, 3, time.Second) != breakerClosed || b.open() || b.cooldown != 0 {
		t.Fatal("a successful probe must close it and reset the cooldown")
	}
}

// Every way a request can end must give its slot back, or capacity leaks
// until nothing is admitted.
func TestSlotsAreReturnedOnEveryPath(t *testing.T) {
	var mode atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case "bad request":
			http.Error(w, "too long", http.StatusBadRequest)
		case "server error":
			http.Error(w, "boom", http.StatusInternalServerError)
		case "not a stream":
			w.Write([]byte("{}"))
		case "cut":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		default:
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n")
		}
	}))
	defer srv.Close()
	s := &stub{limit: 1}
	s.set(srv.URL)
	rt := newTestRouter(s, Config{BreakerFailures: 100})

	for _, m := range []string{"bad request", "server error", "not a stream", "cut", "ok", "client gone"} {
		mode.Store(m)
		ctx, cancel := context.WithCancel(t.Context())
		resp, err := rt.Open(ctx, "m", true, body)
		if err == nil {
			if m == "client gone" {
				cancel()
			}
			for {
				ev, err := resp.Stream.Next()
				if err != nil || ev.Done {
					break
				}
			}
			io.Copy(io.Discard, resp)
			resp.Close()
		}
		cancel()
		if rt.busy() != 0 {
			t.Fatalf("%s: slot not returned", m)
		}
	}
}

func (r *Router) breakerOpen(id int64) bool {
	g := r.gateFor(1)
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.breakers[id].open()
}

// Busy (429), a bad request (400) and a client that hangs up say nothing
// about the replica's health, so none of them may open its breaker.
func TestBreakerIgnoresWhatIsNotTheReplicasFault(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
	}{{"busy", http.StatusTooManyRequests}, {"bad request", http.StatusBadRequest}, {"client gone", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			a := newReplica(t, true)
			a.status.Store(int64(tc.status))
			s := &stub{limit: 4}
			s.set(a.url)
			rt := newTestRouter(s, Config{BreakerFailures: 2, StartTimeout: 300 * time.Millisecond})
			for range 5 {
				ctx, cancel := context.WithCancel(t.Context())
				resp, err := rt.Open(ctx, "m", true, body)
				if err == nil {
					resp.Stream.Next() // the first token, then the client leaves
					cancel()
					resp.Stream.Next()
					resp.Close()
				}
				cancel()
			}
			if a.hits.Load() < 5 {
				t.Fatalf("replica got %d requests", a.hits.Load())
			}
			if rt.breakerOpen(1) {
				t.Fatal("breaker opened")
			}
		})
	}
}

// While a probe is out, nobody else is sent to the replica: if it is still
// broken, one request finds out, not all of them.
func TestOnlyOneProbeAtATime(t *testing.T) {
	var hits, failing atomic.Int64
	failing.Store(1)
	hold, streaming := make(chan struct{}), make(chan struct{})
	var once, once2 sync.Once
	release := func() { once.Do(func() { close(hold) }) }
	endStreams := func() { once2.Do(func() { close(streaming) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if failing.Load() == 1 {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		select { // slow to answer at all: the probe stays out
		case <-hold:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		w.(http.Flusher).Flush()
		select { // a long generation
		case <-streaming:
		case <-r.Context().Done():
			return
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()
	defer release() // these run before Close, which waits for held requests
	defer endStreams()
	s := &stub{limit: 8}
	s.set(srv.URL)
	rt := newTestRouter(s, Config{BreakerFailures: 1, BreakerCooldown: 100 * time.Millisecond})
	if _, err := rt.Open(t.Context(), "m", true, body); err == nil {
		t.Fatal("want the 500")
	}
	if !rt.breakerOpen(1) {
		t.Fatal("breaker not open")
	}

	failing.Store(0)
	time.Sleep(150 * time.Millisecond)
	var results []chan opened
	for range 4 {
		results = append(results, openAsync(rt, t.Context()))
	}
	waitFor(t, "three queued behind the probe", func() bool { return rt.queued() == 3 })
	if got := hits.Load(); got != 2 {
		t.Fatalf("replica got %d requests during the probe, want 1", got-1)
	}
	// The probe is answered and keeps streaming. That is enough: the rest
	// start now, not when its generation ends.
	release()
	var resps []*Response
	for _, ch := range results {
		got := <-ch
		if got.err != nil {
			t.Fatal(got.err)
		}
		resps = append(resps, got.resp)
	}
	endStreams()
	for _, r := range resps {
		finish(t, r)
	}
}

// A replica that accepts requests and then cuts every stream is broken too.
func TestBreakerOpensOnCutStreams(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
	}))
	defer srv.Close()
	s := &stub{limit: 4}
	s.set(srv.URL)
	rt := newTestRouter(s, Config{BreakerFailures: 2})
	for range 2 {
		resp, err := rt.Open(t.Context(), "m", true, body)
		if err != nil {
			t.Fatal(err)
		}
		for {
			if _, err := resp.Stream.Next(); err != nil {
				break
			}
		}
		resp.Close()
	}
	if !rt.breakerOpen(1) {
		t.Fatal("two cut streams in a row did not open the breaker")
	}
}

// When every replica has failed a request, it backs off before trying them
// again, instead of hammering a replica that just said no.
func TestRetriesBackOffOnceEveryReplicaFailed(t *testing.T) {
	a := newReplica(t, false)
	a.status.Store(http.StatusServiceUnavailable)
	s := &stub{limit: 4}
	s.set(a.url)
	rt := newTestRouter(s, Config{BreakerFailures: 1000, StartTimeout: 600 * time.Millisecond})
	if _, err := rt.Open(t.Context(), "m", true, body); err == nil {
		t.Fatal("want an error")
	}
	// Tries at 0, 250ms and 750ms is 3; allow one more for timing.
	if got := a.hits.Load(); got > 4 {
		t.Fatalf("%d tries in 600ms: no backoff", got)
	}
}

func TestUnreachableReplicaReturnsItsSlot(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	dead := srv.URL
	srv.Close()
	s := &stub{limit: 1}
	s.set(dead)
	rt := newTestRouter(s, Config{StartTimeout: 300 * time.Millisecond})
	if _, err := rt.Open(t.Context(), "m", true, body); err == nil {
		t.Fatal("want an error")
	}
	if rt.busy() != 0 {
		t.Fatal("slot not returned after the replica refused the connection")
	}
}

// A model must count as used while a request waits for its cold start or
// streams, not only when the request arrives: otherwise a cold start longer
// than the idle timeout scales down the replica it is waiting for.
func TestModelInUseStaysActive(t *testing.T) {
	s := &stub{limit: 4}
	r := newTestRouter(s, Config{StartTimeout: 4 * time.Second})
	r.touchEvery = 40 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	touchesDuring := func(d time.Duration) int64 {
		before := s.touches.Load()
		time.Sleep(d)
		time.Sleep(20 * time.Millisecond) // touches are recorded in the background
		return s.touches.Load() - before
	}

	// Cold: no replica yet, the request waits.
	opened := make(chan *Response, 1)
	go func() {
		resp, err := r.Open(context.Background(), "m", true, body)
		if err != nil {
			t.Error(err)
		}
		opened <- resp
	}()
	time.Sleep(50 * time.Millisecond)
	if n := touchesDuring(400 * time.Millisecond); n < 5 {
		t.Fatalf("%d touches while waiting for a cold start, want about 10", n)
	}

	// Started: the request streams for as long as the replica holds it.
	rp := newReplica(t, true)
	s.set(rp.url)
	resp := <-opened
	if resp == nil {
		t.FailNow()
	}
	if n := touchesDuring(400 * time.Millisecond); n < 5 {
		t.Fatalf("%d touches while streaming, want about 10", n)
	}

	// Done: nothing waiting or running, so the idle clock may run.
	rp.open()
	finish(t, resp)
	time.Sleep(100 * time.Millisecond)
	if n := touchesDuring(400 * time.Millisecond); n != 0 {
		t.Fatalf("%d touches with nothing to do, want 0", n)
	}
}
