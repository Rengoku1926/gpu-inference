package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// JobRepository is the durable queue. Every state change is a single
// UPDATE guarded by status (and by locked_by for the owning worker), so two
// workers can never both finish the same job.
type JobRepository struct {
	pool *pgxpool.Pool
}

func NewJobRepository(pool *pgxpool.Pool) *JobRepository {
	return &JobRepository{pool: pool}
}

// The model name subquery works in SELECT ... FROM jobs and in RETURNING.
const jobColumns = `id, model_id, (SELECT m.name FROM models m WHERE m.id = jobs.model_id),
	status, payload, result, attempts, max_attempts, last_error, locked_by,
	run_after, started_at, finished_at, created_at, updated_at`

func scanJob(row pgx.Row) (*model.Job, error) {
	j := &model.Job{}
	err := row.Scan(&j.ID, &j.ModelID, &j.ModelName,
		&j.Status, &j.Payload, &j.Result, &j.Attempts, &j.MaxAttempts, &j.LastError, &j.LockedBy,
		&j.RunAfter, &j.StartedAt, &j.FinishedAt, &j.CreatedAt, &j.UpdatedAt)
	return j, err
}

// Create enqueues a job. With an idempotency key, a repeat submit returns the
// original job and created=false instead of enqueueing a duplicate.
func (r *JobRepository) Create(ctx context.Context, modelID int64, payload []byte, idempotencyKey string, maxAttempts int) (job *model.Job, created bool, err error) {
	var key *string
	if idempotencyKey != "" {
		key = &idempotencyKey
	}

	query := `INSERT INTO jobs (model_id, payload, max_attempts, idempotency_key)
	          VALUES ($1, $2, $3, $4)
	          ON CONFLICT (model_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
	          RETURNING ` + jobColumns

	job, err = scanJob(r.pool.QueryRow(ctx, query, modelID, string(payload), maxAttempts, key))
	if err == nil {
		return job, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) || key == nil {
		return nil, false, fmt.Errorf("insert job: %w", err)
	}

	job, err = scanJob(r.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE model_id = $1 AND idempotency_key = $2`, modelID, *key))
	if err != nil {
		return nil, false, fmt.Errorf("get job by idempotency key: %w", err)
	}
	return job, false, nil
}

func (r *JobRepository) GetByID(ctx context.Context, id int64) (*model.Job, error) {
	job, err := scanJob(r.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: job %d", errs.ErrNotFound, id)
		}
		return nil, fmt.Errorf("get job %d: %w", id, err)
	}
	return job, nil
}

// List returns the newest jobs first, optionally filtered by status.
func (r *JobRepository) List(ctx context.Context, status model.JobStatus, limit int) ([]*model.Job, error) {
	var statusArg *string
	if status != "" {
		s := string(status)
		statusArg = &s
	}

	rows, err := r.pool.Query(ctx,
		`SELECT `+jobColumns+` FROM jobs
		 WHERE ($1::text IS NULL OR status = $1)
		 ORDER BY id DESC LIMIT $2`, statusArg, limit)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	jobs := []*model.Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("scan job: %w", err)
		}
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	return jobs, nil
}

// Claim takes the oldest runnable job and leases it to workerID. SKIP LOCKED
// lets many workers claim concurrently without blocking on each other or
// taking the same row. Returns nil, nil when the queue is empty.
func (r *JobRepository) Claim(ctx context.Context, workerID string) (*model.Job, error) {
	query := `UPDATE jobs
	          SET status = 'running', attempts = attempts + 1,
	              locked_by = $1, locked_at = now(), started_at = now(), updated_at = now()
	          WHERE id = (
	              SELECT id FROM jobs
	              WHERE status = 'queued' AND run_after <= now()
	              ORDER BY run_after, id
	              FOR UPDATE SKIP LOCKED
	              LIMIT 1)
	          RETURNING ` + jobColumns

	job, err := scanJob(r.pool.QueryRow(ctx, query, workerID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim job: %w", err)
	}
	return job, nil
}

// ExtendLease refreshes the lease on a running job. ErrLeaseLost means the
// reaper already took it back.
func (r *JobRepository) ExtendLease(ctx context.Context, id int64, workerID string) error {
	tag, err := r.pool.Exec(ctx,
		`UPDATE jobs SET locked_at = now(), updated_at = now()
		 WHERE id = $1 AND locked_by = $2 AND status = 'running'`, id, workerID)
	if err != nil {
		return fmt.Errorf("extend lease on job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: job %d", errs.ErrLeaseLost, id)
	}
	return nil
}

func (r *JobRepository) Complete(ctx context.Context, id int64, workerID string, result []byte) error {
	tag, err := r.pool.Exec(ctx,
		`UPDATE jobs
		 SET status = 'done', result = $3, last_error = NULL,
		     locked_by = NULL, locked_at = NULL, finished_at = now(), updated_at = now()
		 WHERE id = $1 AND locked_by = $2 AND status = 'running'`, id, workerID, string(result))
	if err != nil {
		return fmt.Errorf("complete job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: job %d", errs.ErrLeaseLost, id)
	}
	return nil
}

// Fail records an attempt failure. The job goes back to the queue after
// retryIn while it has attempts left, otherwise it is marked failed. Returns
// the job's new status.
func (r *JobRepository) Fail(ctx context.Context, id int64, workerID, errMsg string, retryIn time.Duration) (model.JobStatus, error) {
	var status model.JobStatus
	err := r.pool.QueryRow(ctx,
		`UPDATE jobs
		 SET status      = CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'failed' END,
		     run_after   = CASE WHEN attempts < max_attempts THEN now() + make_interval(secs => $4) ELSE run_after END,
		     finished_at = CASE WHEN attempts < max_attempts THEN NULL ELSE now() END,
		     last_error  = $3, locked_by = NULL, locked_at = NULL, updated_at = now()
		 WHERE id = $1 AND locked_by = $2 AND status = 'running'
		 RETURNING status`, id, workerID, errMsg, retryIn.Seconds()).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("%w: job %d", errs.ErrLeaseLost, id)
	}
	if err != nil {
		return "", fmt.Errorf("fail job %d: %w", id, err)
	}
	return status, nil
}

// Release hands a job back without counting the attempt, for when the job
// isn't at fault: the worker is shutting down, or the model was overloaded.
// It can be claimed again after the delay.
func (r *JobRepository) Release(ctx context.Context, id int64, workerID string, after time.Duration) error {
	tag, err := r.pool.Exec(ctx,
		`UPDATE jobs
		 SET status = 'queued', attempts = GREATEST(attempts - 1, 0), run_after = now() + make_interval(secs => $3),
		     locked_by = NULL, locked_at = NULL, started_at = NULL, updated_at = now()
		 WHERE id = $1 AND locked_by = $2 AND status = 'running'`, id, workerID, after.Seconds())
	if err != nil {
		return fmt.Errorf("release job %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: job %d", errs.ErrLeaseLost, id)
	}
	return nil
}

// RequeueExpired takes back jobs whose worker stopped renewing its lease
// (crashed, partitioned, OOM killed). Jobs with attempts left are requeued,
// the rest are failed.
func (r *JobRepository) RequeueExpired(ctx context.Context, lease time.Duration) (requeued, failed int, err error) {
	rows, err := r.pool.Query(ctx,
		`UPDATE jobs
		 SET status      = CASE WHEN attempts < max_attempts THEN 'queued' ELSE 'failed' END,
		     finished_at = CASE WHEN attempts < max_attempts THEN NULL ELSE now() END,
		     last_error  = 'lease expired: worker ' || coalesce(locked_by, 'unknown') || ' stopped responding',
		     run_after   = now(), locked_by = NULL, locked_at = NULL, updated_at = now()
		 WHERE status = 'running' AND locked_at < now() - make_interval(secs => $1)
		 RETURNING status`, lease.Seconds())
	if err != nil {
		return 0, 0, fmt.Errorf("requeue expired jobs: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var status model.JobStatus
		if err := rows.Scan(&status); err != nil {
			return requeued, failed, err
		}
		if status == model.JobStatusQueued {
			requeued++
		} else {
			failed++
		}
	}
	return requeued, failed, rows.Err()
}
