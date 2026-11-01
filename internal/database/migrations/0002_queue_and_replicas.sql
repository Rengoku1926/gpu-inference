-- Queue: retries with backoff, leases, idempotent submits.
ALTER TABLE jobs
  ADD COLUMN max_attempts    INT NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
  ADD COLUMN run_after       TIMESTAMPTZ NOT NULL DEFAULT now(),
  ADD COLUMN last_error      TEXT,
  ADD COLUMN idempotency_key TEXT,
  ADD COLUMN started_at      TIMESTAMPTZ,
  ADD COLUMN finished_at     TIMESTAMPTZ;

-- Same key for the same model returns the original job instead of a duplicate.
CREATE UNIQUE INDEX jobs_idempotency_key_idx
  ON jobs (model_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- Claim order is run_after then id; only queued rows are in the index.
DROP INDEX jobs_queued_idx;
CREATE INDEX jobs_claimable_idx ON jobs (run_after, id) WHERE status = 'queued';

-- Lets the reaper find expired leases without scanning finished jobs.
CREATE INDEX jobs_running_lease_idx ON jobs (locked_at) WHERE status = 'running';

CREATE INDEX jobs_model_id_idx ON jobs (model_id);

-- Actual state the reconciler drives towards models.desired_replicas.
CREATE TABLE replicas (
  id         BIGSERIAL PRIMARY KEY,
  model_id   BIGINT NOT NULL REFERENCES models(id) ON DELETE CASCADE,
  status     TEXT NOT NULL DEFAULT 'pending'
             CHECK (status IN ('pending', 'starting', 'ready', 'draining', 'stopped', 'failed')),
  endpoint   TEXT,
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX replicas_model_active_idx
  ON replicas (model_id) WHERE status IN ('pending', 'starting', 'ready');
