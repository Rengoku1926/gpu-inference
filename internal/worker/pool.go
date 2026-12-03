package worker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// Queue is the subset of the job repository the pool needs.
type Queue interface {
	Claim(ctx context.Context, workerID string) (*model.Job, error)
	ExtendLease(ctx context.Context, id int64, workerID string) error
	Complete(ctx context.Context, id int64, workerID string, result []byte) error
	Fail(ctx context.Context, id int64, workerID, errMsg string, retryIn time.Duration) (model.JobStatus, error)
	// Release puts a job back without counting the attempt, to run after a delay.
	Release(ctx context.Context, id int64, workerID string, after time.Duration) error
}

// Engine runs one job. See the inference package for implementations.
type Engine interface {
	Generate(ctx context.Context, job *model.Job) ([]byte, error)
}

type PoolConfig struct {
	WorkerID      string
	Concurrency   int
	PollInterval  time.Duration
	LeaseDuration time.Duration
	JobTimeout    time.Duration
	DrainTimeout  time.Duration
	BackoffBase   time.Duration
	BackoffMax    time.Duration
}

// Pool claims jobs and runs up to Concurrency of them at once. On shutdown
// it stops claiming, lets in flight jobs finish for up to DrainTimeout, then
// cancels the rest and hands them back to the queue.
type Pool struct {
	cfg    PoolConfig
	queue  Queue
	engine Engine
	logger zerolog.Logger
	active atomic.Int64
}

func NewPool(cfg PoolConfig, queue Queue, engine Engine, logger zerolog.Logger) *Pool {
	return &Pool{
		cfg:    cfg,
		queue:  queue,
		engine: engine,
		logger: logger.With().Str("component", "job_pool").Str("worker_id", cfg.WorkerID).Logger(),
	}
}

func (p *Pool) Name() string { return "job_pool" }

// Active is the number of jobs running right now.
func (p *Pool) Active() int64 { return p.active.Load() }

func (p *Pool) Run(ctx context.Context) error {
	p.logger.Info().
		Int("concurrency", p.cfg.Concurrency).
		Dur("poll_interval", p.cfg.PollInterval).
		Dur("lease", p.cfg.LeaseDuration).
		Msg("job pool started")

	// Jobs get their own context so shutdown doesn't kill them mid-token;
	// it is only cancelled if draining takes longer than DrainTimeout.
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	slots := make(chan struct{}, p.cfg.Concurrency)
	var wg sync.WaitGroup
	errDelay := p.cfg.PollInterval

loop:
	for {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break loop
		}

		job, err := p.queue.Claim(ctx, p.cfg.WorkerID)
		if err != nil || job == nil {
			<-slots
			wait := p.cfg.PollInterval
			if err != nil && ctx.Err() == nil {
				p.logger.Error().Err(err).Dur("retry_in", errDelay).Msg("failed to claim job")
				wait = errDelay
				errDelay = min(errDelay*2, 5*time.Second)
			}
			if !sleep(ctx, wait) {
				break loop
			}
			continue
		}
		errDelay = p.cfg.PollInterval

		wg.Add(1)
		p.active.Add(1)
		go func() {
			defer func() {
				p.active.Add(-1)
				<-slots
				wg.Done()
			}()
			p.process(jobCtx, job)
		}()
	}

	p.drain(&wg, cancelJobs)
	return nil
}

func (p *Pool) drain(wg *sync.WaitGroup, cancelJobs context.CancelFunc) {
	inFlight := p.active.Load()
	p.logger.Info().Int64("in_flight", inFlight).Dur("timeout", p.cfg.DrainTimeout).Msg("draining job pool")

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.logger.Info().Msg("job pool drained")
	case <-time.After(p.cfg.DrainTimeout):
		p.logger.Warn().Int64("in_flight", p.active.Load()).Msg("drain timeout, cancelling remaining jobs")
		cancelJobs()
		<-done
	}
}

func (p *Pool) process(ctx context.Context, job *model.Job) {
	log := p.logger.With().
		Int64("job_id", job.ID).
		Str("model", job.ModelName).
		Int("attempt", job.Attempts).
		Int("max_attempts", job.MaxAttempts).
		Logger()
	log.Debug().Msg("job started")

	runCtx, cancelRun := context.WithTimeout(ctx, p.cfg.JobTimeout)
	defer cancelRun()

	var leaseLost atomic.Bool
	leaseDone := make(chan struct{})
	go func() {
		defer close(leaseDone)
		p.keepLease(runCtx, job.ID, &leaseLost, cancelRun, log)
	}()

	start := time.Now()
	result, runErr := p.generate(runCtx, job)
	elapsed := time.Since(start)
	cancelRun()
	<-leaseDone

	// Writes must go through even when ctx is cancelled (forced drain).
	writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelWrite()

	switch {
	case leaseLost.Load():
		log.Warn().Dur("duration", elapsed).Msg("lease lost, dropping result; another worker owns the job now")

	case runErr == nil:
		if err := p.queue.Complete(writeCtx, job.ID, p.cfg.WorkerID, result); err != nil {
			log.Error().Err(err).Msg("failed to mark job done")
			return
		}
		log.Info().Dur("duration", elapsed).Msg("job done")

	case ctx.Err() != nil:
		// Shutdown forced us to stop; not the job's fault.
		if err := p.queue.Release(writeCtx, job.ID, p.cfg.WorkerID, 0); err != nil {
			log.Error().Err(err).Msg("failed to release job on shutdown")
			return
		}
		log.Warn().Msg("job released back to queue on shutdown")

	case errors.Is(runErr, errs.ErrOverloaded):
		// Shed before it reached a replica: the job did nothing wrong, so it
		// keeps its attempts. Nobody is watching a job, which makes it the
		// cheapest request to put off while users wait.
		retryIn := Backoff(1, p.cfg.BackoffBase, p.cfg.BackoffMax)
		if err := p.queue.Release(writeCtx, job.ID, p.cfg.WorkerID, retryIn); err != nil {
			log.Error().Err(err).Msg("failed to put back a shed job")
			return
		}
		log.Info().Dur("retry_in", retryIn).Msg("model overloaded, job put back")

	default:
		if errors.Is(runErr, context.DeadlineExceeded) {
			runErr = fmt.Errorf("job timed out after %s", p.cfg.JobTimeout)
		}
		retryIn := Backoff(job.Attempts, p.cfg.BackoffBase, p.cfg.BackoffMax)
		status, err := p.queue.Fail(writeCtx, job.ID, p.cfg.WorkerID, runErr.Error(), retryIn)
		if err != nil {
			log.Error().Err(err).AnErr("job_error", runErr).Msg("failed to record job failure")
			return
		}
		if status == model.JobStatusFailed {
			log.Error().Err(runErr).Dur("duration", elapsed).Msg("job failed permanently")
		} else {
			log.Warn().Err(runErr).Dur("retry_in", retryIn).Msg("job failed, will retry")
		}
	}
}

// generate calls the engine and turns a panic into an error so one bad job
// can't take the worker down.
func (p *Pool) generate(ctx context.Context, job *model.Job) (result []byte, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			p.logger.Error().Int64("job_id", job.ID).Interface("panic", rec).Bytes("stack", debug.Stack()).Msg("engine panicked")
			err = fmt.Errorf("engine panicked: %v", rec)
		}
	}()
	return p.engine.Generate(ctx, job)
}

// keepLease renews the lease every third of its length until ctx ends. If
// the lease is lost, it cancels the run so we stop burning GPU on a job
// someone else now owns.
func (p *Pool) keepLease(ctx context.Context, jobID int64, lost *atomic.Bool, cancelRun context.CancelFunc, log zerolog.Logger) {
	ticker := time.NewTicker(p.cfg.LeaseDuration / 3)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := p.queue.ExtendLease(ctx, jobID, p.cfg.WorkerID)
			switch {
			case err == nil:
			case errors.Is(err, errs.ErrLeaseLost):
				lost.Store(true)
				cancelRun()
				return
			case ctx.Err() == nil:
				log.Warn().Err(err).Msg("failed to extend lease, will retry")
			}
		}
	}
}

// sleep waits for d or until ctx is done; it reports whether it slept fully.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
