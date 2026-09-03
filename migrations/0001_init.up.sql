CREATE EXTENSION IF NOT EXISTS pgcrypto; -- for gen_random_uuid()

CREATE TABLE jobs (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    target_url          TEXT NOT NULL,
    method              TEXT NOT NULL DEFAULT 'GET',
    status              TEXT NOT NULL DEFAULT 'queued'
                            CHECK (status IN ('queued','running','retry_pending','succeeded','dead_letter')),
    attempt             INT NOT NULL DEFAULT 0,
    max_attempts        INT NOT NULL DEFAULT 5,
    next_run_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner         TEXT,
    lease_expires_at    TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The claim query (Phase 5) filters on exactly these columns — this partial index keeps
-- claiming O(log n) even with millions of historical succeeded/dead_letter rows, because
-- it only indexes rows that are actually claimable.
CREATE INDEX idx_jobs_claimable
    ON jobs (next_run_at)
    WHERE status IN ('queued','retry_pending');

-- The reaper (Phase 5) filters on this — again a partial index scoped to only running rows.
CREATE INDEX idx_jobs_lease_expiry
    ON jobs (lease_expires_at)
    WHERE status = 'running';

CREATE OR REPLACE FUNCTION set_updated_at() RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_jobs_updated_at
    BEFORE UPDATE ON jobs
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- Append-only, immutable execution history. One row per attempt.
CREATE TABLE job_executions (
    id              BIGSERIAL PRIMARY KEY,
    job_id          UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt         INT NOT NULL,
    worker_id       TEXT NOT NULL,
    execution_state JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (job_id, attempt)
);

CREATE INDEX idx_job_executions_job_id ON job_executions (job_id, attempt);
-- GIN index enables efficient queries like:
--   SELECT * FROM job_executions WHERE execution_state @> '{"outcome":"error"}';
--   SELECT * FROM job_executions WHERE (execution_state->'timing'->>'ttfb_ms')::float > 1000;
CREATE INDEX idx_job_executions_state_gin ON job_executions USING GIN (execution_state);

-- STRUCTURAL immutability guarantee: no UPDATE or DELETE is permitted on this table, ever,
-- regardless of which role or application bug attempts it.
CREATE OR REPLACE FUNCTION prevent_mutation() RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'job_executions is append-only: % is not permitted on this table', TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_job_executions_immutable
    BEFORE UPDATE OR DELETE ON job_executions
    FOR EACH ROW EXECUTE FUNCTION prevent_mutation();
