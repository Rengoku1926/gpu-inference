// Package router sends inference requests to a ready replica of a model. It
// speaks the OpenAI HTTP API, so the same code talks to Ollama and vLLM.
package router

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/metrics"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

const (
	chatPath       = "/v1/chat/completions"
	firstRetryWait = 250 * time.Millisecond
	maxRetryWait   = 2 * time.Second
	maxErrorBody   = 64 << 10
)

type ModelStore interface {
	GetByName(ctx context.Context, name string) (*model.Model, error)
}

// Activity keeps a model scaled up while it is used.
type Activity interface {
	Touch(ctx context.Context, modelID int64, at time.Time) error
}

type ReplicaStore interface {
	ListByModel(ctx context.Context, modelID int64, activeOnly bool) ([]*model.Replica, error)
}

type Config struct {
	StartTimeout   time.Duration     // to get a streaming response started, retries and queueing included
	IdleTimeout    time.Duration     // longest silence allowed inside a stream
	RequestTimeout time.Duration     // whole request
	Headers        map[string]string // sent to every replica, e.g. auth tokens

	Policy          Policy
	MaxQueue        int           // requests per model that may wait for a slot
	QueueTimeout    time.Duration // longest wait for a slot while the model has replicas
	BreakerFailures int           // failures in a row that open a replica's breaker
	BreakerCooldown time.Duration // first time an open breaker waits before a probe
	Metrics         *metrics.Router
}

// Defaults for what a Config leaves at zero.
const (
	DefaultMaxQueue        = 100
	DefaultQueueTimeout    = 5 * time.Second
	DefaultBreakerFailures = 3
	DefaultBreakerCooldown = 5 * time.Second
)

type Router struct {
	cfg      Config
	models   ModelStore
	replicas ReplicaStore
	activity Activity
	touched  sync.Map // model ID -> time.Time of the last recorded use
	// How often use of a model is recorded at most, and how often a model
	// with requests waiting or running is recorded as used.
	touchEvery time.Duration
	gates      sync.Map // model ID -> *gate
	client     *http.Client
	next       atomic.Uint64 // whose turn it is
	logger     zerolog.Logger
}

func New(cfg Config, models ModelStore, replicas ReplicaStore, activity Activity, logger zerolog.Logger) *Router {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	transport.MaxIdleConns = 512
	transport.MaxIdleConnsPerHost = 256
	transport.DisableCompression = true // gzip would buffer tokens

	if cfg.Policy == "" {
		cfg.Policy = LeastOutstanding
	}
	if cfg.MaxQueue == 0 {
		cfg.MaxQueue = DefaultMaxQueue
	}
	if cfg.QueueTimeout == 0 {
		cfg.QueueTimeout = DefaultQueueTimeout
	}
	if cfg.BreakerFailures == 0 {
		cfg.BreakerFailures = DefaultBreakerFailures
	}
	if cfg.BreakerCooldown == 0 {
		cfg.BreakerCooldown = DefaultBreakerCooldown
	}

	return &Router{
		cfg:      cfg,
		models:   models,
		replicas: replicas,
		activity: activity,
		client: &http.Client{
			Transport: transport,
			// Following a redirect would leak the auth headers to another host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		touchEvery: time.Second,
		logger:     logger.With().Str("component", "router").Logger(),
	}
}

func (r *Router) Name() string { return "router" }

// Run keeps every model that has requests waiting or running marked as
// used. A model is scaled down after idle_timeout_seconds without use, and
// a request only counts as use when it arrives: one waiting for a cold
// start longer than the idle timeout would see its replica removed while
// it starts, and a long stream would lose its replica mid answer.
func (r *Router) Run(ctx context.Context) error {
	t := time.NewTicker(r.touchEvery / 2)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			r.gates.Range(func(id, g any) bool {
				if g.(*gate).busy() {
					r.touch(ctx, id.(int64))
				}
				return true
			})
		}
	}
}

// UpstreamError is a response from a replica that retrying won't fix.
type UpstreamError struct {
	Status int
	Body   []byte
}

func (e *UpstreamError) Error() string {
	return fmt.Sprintf("replica returned %d: %s", e.Status, truncate(e.Body, 300))
}

// Response is an open response from one replica. Close must be called.
type Response struct {
	ReplicaID   int64
	Attempts    int
	ContentType string
	Stream      *Stream

	body    io.ReadCloser
	cancel  context.CancelFunc
	ctx     context.Context // the request to the replica
	slot    *slot
	readErr error
}

// Read exposes the raw body, for responses that aren't streamed.
func (r *Response) Read(p []byte) (int, error) {
	n, err := r.body.Read(p)
	if err != nil && err != io.EOF {
		r.readErr = err
	}
	return n, err
}

// Close ends the request and frees its slot on the replica.
func (r *Response) Close() {
	r.slot.release(r.outcome())
	if r.Stream != nil && r.Stream.done {
		// Read the few bytes after [DONE], or the connection can't be reused.
		time.AfterFunc(time.Second, r.cancel)
		io.Copy(io.Discard, io.LimitReader(r.body, 4<<10))
	}
	r.cancel()
	r.body.Close()
}

// outcome tells the replica's breaker how the request went. Called before
// cancel, so a cancelled context means the client left or time ran out.
func (r *Response) outcome() outcome {
	if r.Stream == nil {
		if r.readErr != nil && r.ctx.Err() == nil {
			return failure
		}
		return success
	}
	switch {
	case r.Stream.done:
		return success
	case r.Stream.stalled.Load():
		return failure
	case r.Stream.err != nil && r.ctx.Err() == nil:
		return failure // cut, or garbage, while we were still listening
	}
	return neutral
}

// Open sends body to a ready replica and returns once it starts answering.
// Until then nothing has reached the client, so refused connections and busy
// or cold replicas (503) are retried, on another replica if there is one.
// After that a failure belongs to the caller: tokens can't be unsent.
//
// A request first needs a slot: room on a replica under the model's
// max_concurrency. Without one it waits in a queue, or is shed with a
// *ShedError when waiting looks pointless.
func (r *Router) Open(ctx context.Context, modelName string, stream bool, buildBody func(*model.Model) ([]byte, error)) (*Response, error) {
	m, err := r.models.GetByName(ctx, modelName)
	if err != nil {
		return nil, err
	}
	if m.MaxReplicas == 0 {
		return nil, fmt.Errorf("%w: model %q is disabled (max_replicas is 0)", errs.ErrUnavailable, modelName)
	}
	// Also what wakes a model scaled to zero; the wait for it to start is
	// the retry loop in send.
	r.touch(ctx, m.ID)
	body, err := buildBody(m)
	if err != nil {
		return nil, err
	}

	// A response that isn't streamed only starts once generation is done.
	startTimeout := r.cfg.StartTimeout
	if !stream {
		startTimeout = r.cfg.RequestTimeout
	}

	reqCtx, cancel := context.WithTimeout(ctx, r.cfg.RequestTimeout)
	startTimer := time.AfterFunc(startTimeout, cancel)

	resp, s, attempts, err := r.send(reqCtx, m, body)
	if err == nil && !startTimer.Stop() {
		resp.Body.Close()
		s.release(neutral)
		err = context.DeadlineExceeded
	}
	if err != nil {
		startTimer.Stop()
		timedOut := reqCtx.Err() != nil || errors.Is(err, context.DeadlineExceeded)
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err() // the caller gave up
		}
		if timedOut {
			return nil, fmt.Errorf("%w: no replica of %q answered within %s", errs.ErrUnavailable, modelName, startTimeout)
		}
		return nil, err
	}

	rep := s.rep
	out := &Response{
		ReplicaID:   rep.ID,
		Attempts:    attempts,
		ContentType: resp.Header.Get("Content-Type"),
		body:        resp.Body,
		cancel:      cancel,
		ctx:         reqCtx,
		slot:        s,
	}
	if stream {
		if !strings.HasPrefix(out.ContentType, "text/event-stream") {
			out.readErr = errors.New("not an event stream") // a broken replica
			out.Close()
			return nil, fmt.Errorf("replica %d answered with %q, want an event stream", rep.ID, out.ContentType)
		}
		out.Stream = NewStream(resp.Body, r.cfg.IdleTimeout, cancel)
	}
	return out, nil
}

// send takes a slot and posts to its replica until one accepts the request,
// it fails for good, it is shed, or ctx ends. A replica that fails is
// avoided for the rest of this request until every replica has failed it,
// then they are all tried again after a backoff.
func (r *Router) send(ctx context.Context, m *model.Model, body []byte) (*http.Response, *slot, int, error) {
	wait := firstRetryWait
	attempts := 0
	avoid := map[int64]bool{}

	for {
		s, err := r.acquireAvoiding(ctx, m, avoid)
		if errors.Is(err, errAllTried) {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return nil, nil, attempts, ctx.Err()
			}
			wait = min(wait*2, maxRetryWait)
			clear(avoid)
			continue
		}
		if err != nil {
			return nil, nil, attempts, err
		}

		rep := s.rep
		attempts++
		resp, err := r.post(ctx, *rep.Endpoint, body)
		if err == nil && resp.StatusCode == http.StatusOK {
			s.answer()
			return resp, s, attempts, nil
		}
		if ctx.Err() != nil {
			if resp != nil {
				resp.Body.Close()
			}
			s.release(neutral)
			return nil, nil, attempts, ctx.Err()
		}
		avoid[rep.ID] = true

		event := r.logger.Warn().Str("model", m.Name).Int64("replica_id", rep.ID).Int("attempt", attempts)
		if err != nil {
			s.release(failure)
			event.Err(err).Msg("replica unreachable")
			continue
		}
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusTooManyRequests:
			s.release(neutral) // busy, not broken
		case resp.StatusCode >= 500:
			s.release(failure)
		default:
			s.release(success) // it answered; the request was at fault
		}
		if !retryable(resp.StatusCode) {
			event.Discard()
			return nil, nil, attempts, &UpstreamError{Status: resp.StatusCode, Body: msg}
		}
		event.Int("status", resp.StatusCode).Msg("replica not accepting requests")
	}
}

// touch records use of a model at most once every touchEvery, in the
// background so it adds no latency.
func (r *Router) touch(ctx context.Context, modelID int64) {
	now := time.Now()
	if last, ok := r.touched.Load(modelID); ok && now.Sub(last.(time.Time)) < r.touchEvery {
		return
	}
	r.touched.Store(modelID, now)
	go func() {
		touchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := r.activity.Touch(touchCtx, modelID, now); err != nil {
			r.logger.Error().Err(err).Int64("model_id", modelID).Msg("failed to record model activity")
		}
	}()
}

func (r *Router) post(ctx context.Context, endpoint string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+chatPath, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for k, v := range r.cfg.Headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	return r.client.Do(req)
}

func (r *Router) ready(ctx context.Context, modelID int64) ([]*model.Replica, error) {
	active, err := r.replicas.ListByModel(ctx, modelID, true)
	if err != nil {
		return nil, err
	}
	var ready []*model.Replica
	for _, rep := range active {
		if rep.Status == model.ReplicaStatusReady && rep.Endpoint != nil && isHTTP(*rep.Endpoint) {
			ready = append(ready, rep)
		}
	}
	return ready, nil
}

func retryable(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func isHTTP(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https")
}

func truncate(b []byte, n int) string {
	if len(b) > n {
		b = b[:n]
	}
	return string(b)
}
