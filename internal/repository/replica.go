package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

// Replica rows are written by the reconciler and by heartbeats on any API
// instance at once, so every status change names the status it expects and
// does nothing if someone else got there first.
type ReplicaRepository struct {
	pool *pgxpool.Pool
}

func NewReplicaRepository(pool *pgxpool.Pool) *ReplicaRepository {
	return &ReplicaRepository{pool: pool}
}

const replicaColumns = `id, model_id, node_id, status, endpoint, last_error, assigned_at, ready_at, created_at, updated_at`

func scanReplica(row pgx.Row) (*model.Replica, error) {
	rep := &model.Replica{}
	err := row.Scan(&rep.ID, &rep.ModelID, &rep.NodeID, &rep.Status, &rep.Endpoint, &rep.LastError,
		&rep.AssignedAt, &rep.ReadyAt, &rep.CreatedAt, &rep.UpdatedAt)
	return rep, err
}

func collect(rows pgx.Rows, err error) ([]*model.Replica, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*model.Replica{}
	for rows.Next() {
		rep, err := scanReplica(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rep)
	}
	return out, rows.Err()
}

// Create adds a pending replica; placement gives it a node later.
func (r *ReplicaRepository) Create(ctx context.Context, modelID int64) (*model.Replica, error) {
	rep, err := scanReplica(r.pool.QueryRow(ctx,
		`INSERT INTO replicas (model_id) VALUES ($1) RETURNING `+replicaColumns, modelID))
	if err != nil {
		return nil, fmt.Errorf("insert replica for model %d: %w", modelID, err)
	}
	return rep, nil
}

// ListByModel returns replicas oldest first. activeOnly limits it to the ones
// that count towards desired replicas (pending, starting, ready).
func (r *ReplicaRepository) ListByModel(ctx context.Context, modelID int64, activeOnly bool) ([]*model.Replica, error) {
	query := `SELECT ` + replicaColumns + ` FROM replicas WHERE model_id = $1`
	if activeOnly {
		query += ` AND status IN ('pending', 'starting', 'ready')`
	}
	out, err := collect(r.pool.Query(ctx, query+` ORDER BY id`, modelID))
	if err != nil {
		return nil, fmt.Errorf("list replicas for model %d: %w", modelID, err)
	}
	return out, nil
}

// ListPlaced returns replicas that occupy a slot on some node.
func (r *ReplicaRepository) ListPlaced(ctx context.Context) ([]*model.Replica, error) {
	out, err := collect(r.pool.Query(ctx, `SELECT `+replicaColumns+` FROM replicas
		WHERE node_id IS NOT NULL AND status IN ('starting', 'ready', 'draining')`))
	if err != nil {
		return nil, fmt.Errorf("list placed replicas: %w", err)
	}
	return out, nil
}

// ListPending returns replicas waiting for a node, oldest first.
func (r *ReplicaRepository) ListPending(ctx context.Context) ([]*model.Replica, error) {
	out, err := collect(r.pool.Query(ctx, `SELECT `+replicaColumns+` FROM replicas WHERE status = 'pending' ORDER BY id`))
	if err != nil {
		return nil, fmt.Errorf("list pending replicas: %w", err)
	}
	return out, nil
}

// Assign places a pending replica on a node.
func (r *ReplicaRepository) Assign(ctx context.Context, id, nodeID int64) (bool, error) {
	tag, err := r.pool.Exec(ctx, `UPDATE replicas SET node_id = $2, status = 'starting', assigned_at = now(), updated_at = now()
		WHERE id = $1 AND status = 'pending'`, id, nodeID)
	if err != nil {
		return false, fmt.Errorf("assign replica %d: %w", id, err)
	}
	return tag.RowsAffected() == 1, nil
}

// Transition moves a replica to status if it is in one of from. It reports
// whether it did.
func (r *ReplicaRepository) Transition(ctx context.Context, id int64, from []model.ReplicaStatus, to model.ReplicaStatus, lastError *string) (bool, error) {
	tag, err := r.pool.Exec(ctx, `UPDATE replicas SET status = $3, last_error = coalesce($4, last_error), updated_at = now()
		WHERE id = $1 AND status = ANY($2)`, id, statuses(from), string(to), lastError)
	if err != nil {
		return false, fmt.Errorf("replica %d to %s: %w", id, to, err)
	}
	return tag.RowsAffected() == 1, nil
}

// MarkReady is the agent saying a starting replica on its node can serve.
// It returns the replica, or nil if it wasn't starting on that node.
func (r *ReplicaRepository) MarkReady(ctx context.Context, id, nodeID int64, endpoint string) (*model.Replica, error) {
	rep, err := scanReplica(r.pool.QueryRow(ctx, `UPDATE replicas SET status = 'ready', endpoint = $3, ready_at = now(), updated_at = now()
		WHERE id = $1 AND node_id = $2 AND status = 'starting' RETURNING `+replicaColumns, id, nodeID, endpoint))
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("mark replica %d ready: %w", id, err)
	}
	return rep, nil
}

// FailOnNode fails a node's live replicas: all of them when ids is nil.
func (r *ReplicaRepository) FailOnNode(ctx context.Context, nodeID int64, ids []int64, reason string) (int64, error) {
	tag, err := r.pool.Exec(ctx, `UPDATE replicas SET status = 'failed', last_error = $3, updated_at = now()
		WHERE node_id = $1 AND status IN ('starting', 'ready', 'draining') AND ($2::bigint[] IS NULL OR id = ANY($2))`,
		nodeID, ids, reason)
	if err != nil {
		return 0, fmt.Errorf("fail replicas on node %d: %w", nodeID, err)
	}
	return tag.RowsAffected(), nil
}

// StopDrained finishes draining replicas on a node that its agent no longer
// holds.
func (r *ReplicaRepository) StopDrained(ctx context.Context, nodeID int64, held []int64) error {
	_, err := r.pool.Exec(ctx, `UPDATE replicas SET status = 'stopped', updated_at = now()
		WHERE node_id = $1 AND status = 'draining' AND NOT (id = ANY($2))`, nodeID, held)
	if err != nil {
		return fmt.Errorf("stop drained replicas on node %d: %w", nodeID, err)
	}
	return nil
}

// FailStuck fails replicas that took longer than timeout to start, and ones
// still marked as running without a node (left from before nodes existed).
func (r *ReplicaRepository) FailStuck(ctx context.Context, timeout time.Duration) (int64, error) {
	tag, err := r.pool.Exec(ctx, `UPDATE replicas SET updated_at = now(), status = 'failed',
		last_error = CASE WHEN node_id IS NULL THEN 'not on a registered node' ELSE 'did not become ready in time' END
		WHERE (status = 'starting' AND assigned_at < now() - make_interval(secs => $1))
		   OR (node_id IS NULL AND status IN ('starting', 'ready', 'draining'))`, timeout.Seconds())
	if err != nil {
		return 0, fmt.Errorf("fail stuck replicas: %w", err)
	}
	return tag.RowsAffected(), nil
}

// RecentFailures counts a model's replicas that failed to start (failed
// without ever being ready) since its last successful start, and when the
// latest one failed. Replicas that served and then lost their node don't
// count: that is not the model's fault, and they should be replaced at once.
func (r *ReplicaRepository) RecentFailures(ctx context.Context, modelID int64, since time.Duration) (int, time.Time, error) {
	var n int
	var last *time.Time
	err := r.pool.QueryRow(ctx, `SELECT count(*), max(updated_at) FROM replicas
		WHERE model_id = $1 AND status = 'failed' AND ready_at IS NULL AND updated_at > now() - make_interval(secs => $2)
		  AND updated_at > coalesce((SELECT max(ready_at) FROM replicas WHERE model_id = $1), '-infinity')`,
		modelID, since.Seconds()).Scan(&n, &last)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("recent failures of model %d: %w", modelID, err)
	}
	if last == nil {
		return n, time.Time{}, nil
	}
	return n, *last, nil
}

// Assignments is a node's work: placed replicas, and draining ones until
// their grace period ends.
func (r *ReplicaRepository) Assignments(ctx context.Context, nodeID int64, grace time.Duration) ([]model.Assignment, error) {
	rows, err := r.pool.Query(ctx, `SELECT r.id, m.hf_repo, CASE WHEN r.status = 'draining' THEN 'drain' ELSE 'run' END
		FROM replicas r JOIN models m ON m.id = r.model_id
		WHERE r.node_id = $1 AND (r.status IN ('starting', 'ready')
		   OR (r.status = 'draining' AND r.updated_at > now() - make_interval(secs => $2)))
		ORDER BY r.id`, nodeID, grace.Seconds())
	if err != nil {
		return nil, fmt.Errorf("assignments for node %d: %w", nodeID, err)
	}
	defer rows.Close()
	out := []model.Assignment{}
	for rows.Next() {
		var a model.Assignment
		if err := rows.Scan(&a.ReplicaID, &a.Model, &a.Action); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func statuses(s []model.ReplicaStatus) []string {
	out := make([]string, len(s))
	for i, v := range s {
		out[i] = string(v)
	}
	return out
}
