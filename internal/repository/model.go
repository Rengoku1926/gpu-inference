package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Rengoku1926/gpu-inference/internal/errs"
	"github.com/Rengoku1926/gpu-inference/internal/model"
)

type ModelRepository struct {
	pool *pgxpool.Pool
}

func NewModelRepository(pool *pgxpool.Pool) *ModelRepository {
	return &ModelRepository{pool: pool}
}

const modelColumns = `id, name, image, hf_repo, min_replicas, max_replicas, buffer_replicas,
	idle_timeout_seconds, max_concurrency, desired_replicas, last_active_at, created_at, updated_at`

func scanModel(row pgx.Row) (*model.Model, error) {
	m := &model.Model{}
	err := row.Scan(&m.ID, &m.Name, &m.Image, &m.HFRepo, &m.MinReplicas, &m.MaxReplicas, &m.BufferReplicas,
		&m.IdleTimeoutSecs, &m.MaxConcurrency, &m.DesiredReplicas, &m.LastActiveAt, &m.CreatedAt, &m.UpdatedAt)
	return m, err
}

// Create expects every scaling field to be set.
func (r *ModelRepository) Create(ctx context.Context, in model.CreateModelInput) (*model.Model, error) {
	query := `INSERT INTO models (name, image, hf_repo, min_replicas, max_replicas, buffer_replicas, idle_timeout_seconds, max_concurrency, desired_replicas)
	          VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $4)
	          RETURNING ` + modelColumns

	m, err := scanModel(r.pool.QueryRow(ctx, query, in.Name, in.Image, in.HFRepo,
		*in.MinReplicas, *in.MaxReplicas, *in.BufferReplicas, *in.IdleTimeoutSecs, *in.MaxConcurrency))
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation
			return nil, fmt.Errorf("%w: model %q", errs.ErrDuplicate, in.Name)
		}
		return nil, fmt.Errorf("insert model %q: %w", in.Name, err)
	}
	return m, nil
}

func (r *ModelRepository) GetByName(ctx context.Context, name string) (*model.Model, error) {
	query := `SELECT ` + modelColumns + ` FROM models WHERE name = $1`

	m, err := scanModel(r.pool.QueryRow(ctx, query, name))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: model %q", errs.ErrNotFound, name)
		}
		return nil, fmt.Errorf("get model %q: %w", name, err)
	}
	return m, nil
}

// UpdateScaling changes the bounds; nil fields are kept. The bounds are
// checked again in SQL, against the stored values.
func (r *ModelRepository) UpdateScaling(ctx context.Context, name string, s model.Scaling) (*model.Model, error) {
	query := `UPDATE models SET
	            min_replicas = coalesce($2, min_replicas),
	            max_replicas = coalesce($3, max_replicas),
	            buffer_replicas = coalesce($4, buffer_replicas),
	            idle_timeout_seconds = coalesce($5, idle_timeout_seconds),
	            max_concurrency = coalesce($6, max_concurrency),
	            updated_at = now()
	          WHERE name = $1
	          RETURNING ` + modelColumns

	m, err := scanModel(r.pool.QueryRow(ctx, query, name, s.MinReplicas, s.MaxReplicas, s.BufferReplicas, s.IdleTimeoutSecs, s.MaxConcurrency))
	if err != nil {
		var pgErr *pgconn.PgError
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return nil, fmt.Errorf("%w: model %q", errs.ErrNotFound, name)
		case errors.As(err, &pgErr) && pgErr.Code == "23514" && pgErr.ConstraintName == "models_replica_bounds":
			return nil, fmt.Errorf("%w: min_replicas must not exceed max_replicas", errs.ErrValidation)
		case errors.As(err, &pgErr) && pgErr.Code == "23514": // check_violation
			return nil, fmt.Errorf("%w: a value is out of range (%s)", errs.ErrValidation, pgErr.ConstraintName)
		}
		return nil, fmt.Errorf("update model %q: %w", name, err)
	}
	return m, nil
}

// SetDesired records what the reconciler decided.
func (r *ModelRepository) SetDesired(ctx context.Context, id int64, desired int) error {
	_, err := r.pool.Exec(ctx, `UPDATE models SET desired_replicas = $2 WHERE id = $1 AND desired_replicas <> $2`, id, desired)
	if err != nil {
		return fmt.Errorf("set desired replicas of model %d: %w", id, err)
	}
	return nil
}

// Touch records that the model was used at t, which keeps it scaled up.
func (r *ModelRepository) Touch(ctx context.Context, id int64, t time.Time) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE models SET last_active_at = $2 WHERE id = $1 AND (last_active_at IS NULL OR last_active_at < $2)`, id, t)
	if err != nil {
		return fmt.Errorf("touch model %d: %w", id, err)
	}
	return nil
}

func (r *ModelRepository) List(ctx context.Context) ([]*model.Model, error) {
	rows, err := r.pool.Query(ctx, `SELECT `+modelColumns+` FROM models ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("list models: %w", err)
	}
	defer rows.Close()

	models := []*model.Model{}
	for rows.Next() {
		m, err := scanModel(rows)
		if err != nil {
			return nil, fmt.Errorf("scan model: %w", err)
		}
		models = append(models, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list models: %w", err)
	}
	return models, nil
}

// ActiveJobs lists models with unfinished jobs. Queued work counts as
// activity, so it wakes a model scaled to zero.
func (r *ModelRepository) ActiveJobs(ctx context.Context) (map[int64]bool, error) {
	rows, err := r.pool.Query(ctx, `SELECT DISTINCT model_id FROM jobs WHERE status IN ('queued', 'running')`)
	if err != nil {
		return nil, fmt.Errorf("models with jobs: %w", err)
	}
	defer rows.Close()
	out := map[int64]bool{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}
