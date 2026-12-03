package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// memQueue is an in-memory Queue with the same state rules as the SQL one.
type memQueue struct {
	mu   sync.Mutex
	jobs map[int64]*model.Job
	next []int64
}

func newMemQueue(n, maxAttempts int) *memQueue {
	q := &memQueue{jobs: map[int64]*model.Job{}}
	for i := 1; i <= n; i++ {
		id := int64(i)
		q.jobs[id] = &model.Job{ID: id, ModelName: "test", Status: model.JobStatusQueued, MaxAttempts: maxAttempts,
			Payload: json.RawMessage(`{"prompt":"hi","max_tokens":1}`)}
		q.next = append(q.next, id)
	}
	return q
}

func (q *memQueue) Claim(_ context.Context, workerID string) (*model.Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, id := range q.next {
		j := q.jobs[id]
		if j.Status == model.JobStatusQueued {
			q.next = append(q.next[:i:i], q.next[i+1:]...)
			j.Status, j.LockedBy = model.JobStatusRunning, &workerID
			j.Attempts++
			cp := *j
			return &cp, nil
		}
	}
	return nil, nil
}

func (q *memQueue) owned(id int64, workerID string) (*model.Job, error) {
	j := q.jobs[id]
	if j == nil || j.Status != model.JobStatusRunning || j.LockedBy == nil || *j.LockedBy != workerID {
		return nil, errs.ErrLeaseLost
	}
	return j, nil
}

func (q *memQueue) ExtendLease(_ context.Context, id int64, workerID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	_, err := q.owned(id, workerID)
	return err
}

func (q *memQueue) Complete(_ context.Context, id int64, workerID string, result []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	j, err := q.owned(id, workerID)
	if err != nil {
		return err
	}
	j.Status, j.Result, j.LockedBy = model.JobStatusDone, result, nil
	return nil
}

func (q *memQueue) Fail(_ context.Context, id int64, workerID, errMsg string, _ time.Duration) (model.JobStatus, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	j, err := q.owned(id, workerID)
	if err != nil {
		return "", err
	}
	j.LastError, j.LockedBy = &errMsg, nil
	if j.Attempts < j.MaxAttempts {
		j.Status = model.JobStatusQueued
		q.next = append(q.next, id)
	} else {
		j.Status = model.JobStatusFailed
	}
	return j.Status, nil
}

func (q *memQueue) Release(_ context.Context, id int64, workerID string, _ time.Duration) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	j, err := q.owned(id, workerID)
	if err != nil {
		return err
	}
	j.Status, j.LockedBy = model.JobStatusQueued, nil
	j.Attempts--
	q.next = append(q.next, id)
	return nil
}

func (q *memQueue) count(status model.JobStatus) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, j := range q.jobs {
		if j.Status == status {
			n++
		}
	}
	return n
}

// stubEngine sleeps for delay, tracks peak concurrency, and fails the
// first failTimes calls for each job.
type stubEngine struct {
	delay     time.Duration
	failTimes int

	mu      sync.Mutex
	calls   map[int64]int
	running atomic.Int64
	peak    atomic.Int64
}

func (e *stubEngine) Generate(ctx context.Context, job *model.Job) ([]byte, error) {
	n := e.running.Add(1)
	defer e.running.Add(-1)
	for {
		p := e.peak.Load()
		if n <= p || e.peak.CompareAndSwap(p, n) {
			break
		}
	}

	e.mu.Lock()
	if e.calls == nil {
		e.calls = map[int64]int{}
	}
	e.calls[job.ID]++
	call := e.calls[job.ID]
	e.mu.Unlock()

	select {
	case <-time.After(e.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if call <= e.failTimes {
		return nil, errors.New("boom")
	}
	return fmt.Appendf(nil, `{"job":%d}`, job.ID), nil
}

func testConfig() PoolConfig {
	return PoolConfig{
		WorkerID:      "test-worker",
		Concurrency:   4,
		PollInterval:  5 * time.Millisecond,
		LeaseDuration: 3 * time.Second,
		JobTimeout:    5 * time.Second,
		DrainTimeout:  2 * time.Second,
		BackoffBase:   time.Millisecond,
		BackoffMax:    time.Millisecond,
	}
}

func runPool(t *testing.T, p *Pool, until func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for !until() {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("timed out waiting for pool")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("pool returned error: %v", err)
	}
}

func TestPoolProcessesAllJobsWithinConcurrency(t *testing.T) {
	q := newMemQueue(40, 3)
	eng := &stubEngine{delay: 10 * time.Millisecond}
	p := NewPool(testConfig(), q, eng, zerolog.Nop())

	runPool(t, p, func() bool { return q.count(model.JobStatusDone) == 40 })

	if peak := eng.peak.Load(); peak > 4 {
		t.Fatalf("peak concurrency %d exceeds limit 4", peak)
	}
	if peak := eng.peak.Load(); peak < 2 {
		t.Fatalf("peak concurrency %d, expected jobs to run in parallel", peak)
	}
}

func TestPoolRetriesThenSucceeds(t *testing.T) {
	q := newMemQueue(5, 3)
	eng := &stubEngine{delay: time.Millisecond, failTimes: 2}
	p := NewPool(testConfig(), q, eng, zerolog.Nop())

	runPool(t, p, func() bool { return q.count(model.JobStatusDone) == 5 })

	for id, j := range q.jobs {
		if j.Attempts != 3 {
			t.Errorf("job %d: attempts = %d, want 3", id, j.Attempts)
		}
	}
}

func TestPoolFailsAfterMaxAttempts(t *testing.T) {
	q := newMemQueue(3, 2)
	eng := &stubEngine{delay: time.Millisecond, failTimes: 99}
	p := NewPool(testConfig(), q, eng, zerolog.Nop())

	runPool(t, p, func() bool { return q.count(model.JobStatusFailed) == 3 })

	for id, j := range q.jobs {
		if j.Attempts != 2 || j.LastError == nil || *j.LastError != "boom" {
			t.Errorf("job %d: attempts=%d last_error=%v", id, j.Attempts, j.LastError)
		}
	}
}

func TestPoolDrainsInFlightJobsOnShutdown(t *testing.T) {
	q := newMemQueue(4, 3)
	eng := &stubEngine{delay: 200 * time.Millisecond}
	p := NewPool(testConfig(), q, eng, zerolog.Nop())

	// Stop as soon as all four are running; they must still finish.
	runPool(t, p, func() bool { return p.Active() == 4 })

	if done := q.count(model.JobStatusDone); done != 4 {
		t.Fatalf("done = %d after graceful drain, want 4", done)
	}
}

func TestPoolReleasesJobsWhenDrainTimesOut(t *testing.T) {
	q := newMemQueue(2, 3)
	eng := &stubEngine{delay: 10 * time.Second}
	cfg := testConfig()
	cfg.DrainTimeout = 50 * time.Millisecond
	p := NewPool(cfg, q, eng, zerolog.Nop())

	runPool(t, p, func() bool { return p.Active() == 2 })

	if queued := q.count(model.JobStatusQueued); queued != 2 {
		t.Fatalf("queued = %d after forced drain, want 2 released", queued)
	}
	for id, j := range q.jobs {
		if j.Attempts != 0 {
			t.Errorf("job %d: released job should not use up an attempt, got %d", id, j.Attempts)
		}
	}
}

// shedEngine is a model that is always overloaded.
type shedEngine struct{ calls atomic.Int64 }

func (e *shedEngine) Generate(context.Context, *model.Job) ([]byte, error) {
	e.calls.Add(1)
	return nil, fmt.Errorf("model is overloaded: %w", errs.ErrOverloaded)
}

// Being shed is not the job's fault: it goes back to the queue as often as
// it takes, without ever using up its attempts.
func TestPoolPutsBackShedJobsWithoutUsingAttempts(t *testing.T) {
	q := newMemQueue(1, 2)
	eng := &shedEngine{}
	p := NewPool(testConfig(), q, eng, zerolog.Nop())

	runPool(t, p, func() bool { return eng.calls.Load() >= 5 })

	j := q.jobs[1]
	if j.Status == model.JobStatusFailed || j.Attempts > 1 {
		t.Fatalf("after %d sheds: status %s, attempts %d", eng.calls.Load(), j.Status, j.Attempts)
	}
}

func TestPoolRecoversEnginePanic(t *testing.T) {
	q := newMemQueue(1, 1)
	p := NewPool(testConfig(), q, panicEngine{}, zerolog.Nop())

	runPool(t, p, func() bool { return q.count(model.JobStatusFailed) == 1 })
}

type panicEngine struct{}

func (panicEngine) Generate(context.Context, *model.Job) ([]byte, error) { panic("engine exploded") }
