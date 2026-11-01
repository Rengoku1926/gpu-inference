package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

type ReplicaRepository struct {
	pool *pgxpool.Pool
}

func NewReplicaRepository(pool *pgxpool.Pool) *ReplicaRepository {
	return &ReplicaRepository{pool: pool}
}

const replicaColumns = `id, model_id, status, endpoint, last_error, created_at, updated_at`

func scanReplica(row pgx.Row) (*model.Replica, error) {
	rep := &model.Replica{}
	err := row.Scan(&rep.ID, &rep.ModelID, &rep.Status, &rep.Endpoint, &rep.LastError, &rep.CreatedAt, &rep.UpdatedAt)
	return rep, err
}

func (r *ReplicaRepository) Create(ctx context.Context, modelID int64) (*model.Replica, error) {
	rep, err := scanReplica(r.pool.QueryRow(ctx,
		`INSERT INTO replicas (model_id) VALUES ($1) RETURNING `+replicaColumns, modelID))
	if err != nil {
		return nil, fmt.Errorf("insert replica for model %d: %w", modelID, err)
	}
	return rep, nil
}

// ListByModel returns replicas oldest first. activeOnly limits it to the ones
// that count towards desired_replicas (pending, starting, ready).
func (r *ReplicaRepository) ListByModel(ctx context.Context, modelID int64, activeOnly bool) ([]*model.Replica, error) {
	query := `SELECT ` + replicaColumns + ` FROM replicas WHERE model_id = $1`
	if activeOnly {
		query += ` AND status IN ('pending', 'starting', 'ready')`
	}
	query += ` ORDER BY id`

	rows, err := r.pool.Query(ctx, query, modelID)
	if err != nil {
		return nil, fmt.Errorf("list replicas for model %d: %w", modelID, err)
	}
	defer rows.Close()

	replicas := []*model.Replica{}
	for rows.Next() {
		rep, err := scanReplica(rows)
		if err != nil {
			return nil, fmt.Errorf("scan replica: %w", err)
		}
		replicas = append(replicas, rep)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list replicas for model %d: %w", modelID, err)
	}
	return replicas, nil
}

func (r *ReplicaRepository) UpdateStatus(ctx context.Context, id int64, status model.ReplicaStatus, endpoint, lastError *string) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE replicas
		 SET status = $2, endpoint = coalesce($3, endpoint), last_error = $4, updated_at = now()
		 WHERE id = $1`, id, string(status), endpoint, lastError)
	if err != nil {
		return fmt.Errorf("update replica %d to %s: %w", id, status, err)
	}
	return nil
}
