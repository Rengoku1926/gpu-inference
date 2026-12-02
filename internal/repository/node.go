package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Rengoku1926/gpu-inference/internal/model"
)

type NodeRepository struct {
	pool *pgxpool.Pool
}

func NewNodeRepository(pool *pgxpool.Pool) *NodeRepository {
	return &NodeRepository{pool: pool}
}

const nodeColumns = `id, name, endpoint, slots, models, status, last_heartbeat_at, created_at, updated_at`

func scanNode(row pgx.Row) (*model.Node, error) {
	n := &model.Node{}
	err := row.Scan(&n.ID, &n.Name, &n.Endpoint, &n.Slots, &n.Models, &n.Status, &n.LastHeartbeatAt, &n.CreatedAt, &n.UpdatedAt)
	return n, err
}

// Heartbeat registers or refreshes a node. previousEndpoint is empty for a
// new node.
func (r *NodeRepository) Heartbeat(ctx context.Context, hb model.Heartbeat) (n *model.Node, previousEndpoint string, err error) {
	err = r.pool.QueryRow(ctx, `
		WITH old AS (SELECT endpoint FROM nodes WHERE name = $1)
		INSERT INTO nodes (name, endpoint, slots, models) VALUES ($1, $2, $3, $4)
		ON CONFLICT (name) DO UPDATE SET endpoint = $2, slots = $3, models = $4, status = 'ready',
			last_heartbeat_at = now(), updated_at = now()
		RETURNING id, coalesce((SELECT endpoint FROM old), '')`,
		hb.Name, hb.Endpoint, hb.Slots, hb.Models).Scan(new(int64), &previousEndpoint)
	if err != nil {
		return nil, "", fmt.Errorf("heartbeat from node %q: %w", hb.Name, err)
	}
	n, err = scanNode(r.pool.QueryRow(ctx, `SELECT `+nodeColumns+` FROM nodes WHERE name = $1`, hb.Name))
	if err != nil {
		return nil, "", fmt.Errorf("get node %q: %w", hb.Name, err)
	}
	return n, previousEndpoint, nil
}

func (r *NodeRepository) List(ctx context.Context) ([]*model.Node, error) {
	rows, err := r.pool.Query(ctx, `SELECT `+nodeColumns+` FROM nodes ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	defer rows.Close()
	out := []*model.Node{}
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// Leave marks one node lost at its agent's request.
func (r *NodeRepository) Leave(ctx context.Context, id int64) error {
	if _, err := r.pool.Exec(ctx, `UPDATE nodes SET status = 'lost', updated_at = now() WHERE id = $1`, id); err != nil {
		return fmt.Errorf("node %d leaving: %w", id, err)
	}
	return nil
}

// MarkLost marks nodes silent for longer than timeout as lost and returns them.
func (r *NodeRepository) MarkLost(ctx context.Context, timeout time.Duration) ([]*model.Node, error) {
	rows, err := r.pool.Query(ctx, `UPDATE nodes SET status = 'lost', updated_at = now()
		WHERE status = 'ready' AND last_heartbeat_at < now() - make_interval(secs => $1)
		RETURNING `+nodeColumns, timeout.Seconds())
	if err != nil {
		return nil, fmt.Errorf("mark lost nodes: %w", err)
	}
	defer rows.Close()
	out := []*model.Node{}
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}
