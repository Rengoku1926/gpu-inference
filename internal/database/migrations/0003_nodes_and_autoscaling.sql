-- Machines that host replicas. Their agents register and heartbeat; a node
-- that stops heartbeating is marked lost and its replicas are replaced.
CREATE TABLE nodes (
  id                BIGSERIAL PRIMARY KEY,
  name              TEXT UNIQUE NOT NULL,
  endpoint          TEXT NOT NULL,
  slots             INT NOT NULL CHECK (slots >= 0),
  models            TEXT[] NOT NULL DEFAULT '{}', -- what its model server can serve
  status            TEXT NOT NULL DEFAULT 'ready' CHECK (status IN ('ready', 'lost')),
  last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE replicas
  ADD COLUMN node_id     BIGINT REFERENCES nodes(id) ON DELETE SET NULL,
  ADD COLUMN assigned_at TIMESTAMPTZ,
  ADD COLUMN ready_at    TIMESTAMPTZ;

CREATE INDEX replicas_node_idx ON replicas (node_id) WHERE status IN ('starting', 'ready', 'draining');

-- Scaling is now set by bounds; desired_replicas is computed from activity.
ALTER TABLE models
  ADD COLUMN min_replicas         INT,
  ADD COLUMN max_replicas         INT,
  ADD COLUMN buffer_replicas      INT NOT NULL DEFAULT 0 CHECK (buffer_replicas >= 0),
  ADD COLUMN idle_timeout_seconds INT NOT NULL DEFAULT 300 CHECK (idle_timeout_seconds > 0),
  ADD COLUMN last_active_at       TIMESTAMPTZ;

-- Keep today's behaviour for existing models.
UPDATE models SET min_replicas = desired_replicas, max_replicas = greatest(desired_replicas, 1);

ALTER TABLE models
  ALTER COLUMN min_replicas SET NOT NULL,
  ALTER COLUMN min_replicas SET DEFAULT 0,
  ALTER COLUMN max_replicas SET NOT NULL,
  ALTER COLUMN max_replicas SET DEFAULT 1,
  ADD CONSTRAINT models_replica_bounds CHECK (0 <= min_replicas AND min_replicas <= max_replicas);
