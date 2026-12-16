-- The queue table. Every state change is a single UPDATE on one row, guarded
-- by a WHERE clause that states the state it expects (see src/queue/*.ts).
-- The CHECK constraints below are a second line of defence: if application
-- code ever tries to write an impossible state, PostgreSQL rejects the write
-- instead of silently storing it.
CREATE TABLE jobs (
    -- pg returns BIGINT as a JavaScript string (it can exceed 2^53), so
    -- TypeScript code treats ids as strings everywhere.
    id               BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type             TEXT        NOT NULL,
    payload          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    status           TEXT        NOT NULL DEFAULT 'READY',
    priority         SMALLINT    NOT NULL DEFAULT 0,
    -- Earliest time the job may run (database clock).
    run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Claim order. run_at minus a 60 s head start per priority point, so a
    -- priority-9 job jumps ahead of up to 9 minutes of priority-0 backlog,
    -- but a priority-0 job that has waited longer than that still goes first.
    -- Kept as a real column (not computed at claim time) so the partial index
    -- below can serve the claim query in order.
    sort_at          TIMESTAMPTZ NOT NULL,
    -- Number of times the job has been claimed. Incremented by the claim,
    -- not by failure, so a worker that crashes mid-job still uses an attempt.
    attempts         INTEGER     NOT NULL DEFAULT 0,
    max_attempts     INTEGER     NOT NULL DEFAULT 5,
    locked_by        TEXT,
    lease_expires_at TIMESTAMPTZ,
    -- Fencing token. Every claim increments it. Heartbeat, complete and fail
    -- must present the version they were given, so a worker whose lease was
    -- recovered and re-claimed by someone else can never touch the new run,
    -- even though status is RUNNING again. INTEGER (not BIGINT) so it is a
    -- plain JS number; a job would need 2^31 claims to overflow it.
    lease_version    INTEGER     NOT NULL DEFAULT 0,
    -- NULL allowed many times (UNIQUE ignores NULLs); non-NULL is unique.
    idempotency_key  TEXT,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,

    CONSTRAINT jobs_idempotency_key_key UNIQUE (idempotency_key),
    CONSTRAINT jobs_type_check CHECK (length(type) BETWEEN 1 AND 100),
    CONSTRAINT jobs_status_check
        CHECK (status IN ('READY', 'RUNNING', 'DONE', 'DEAD', 'CANCELLED')),
    CONSTRAINT jobs_priority_check CHECK (priority BETWEEN 0 AND 9),
    CONSTRAINT jobs_max_attempts_check CHECK (max_attempts >= 1),
    CONSTRAINT jobs_attempts_check CHECK (attempts BETWEEN 0 AND max_attempts),
    -- A READY job must be claimable, and a claim adds 1 to attempts. Without
    -- this, a READY job with attempts = max_attempts could never be claimed
    -- (the claim would violate jobs_attempts_check) and would sit forever.
    CONSTRAINT jobs_ready_has_attempts_left
        CHECK (status <> 'READY' OR attempts < max_attempts),
    -- Lease columns exist exactly while a worker holds the job.
    CONSTRAINT jobs_lease_only_while_running CHECK (
        (status = 'RUNNING' AND locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)
        OR
        (status <> 'RUNNING' AND locked_by IS NULL AND lease_expires_at IS NULL)
    ),
    CONSTRAINT jobs_lease_version_check CHECK (lease_version >= 0),
    -- sort_at is derived data; this keeps every writer honest. Subtracting a
    -- whole number of minutes from a timestamptz does not depend on the
    -- session time zone, so the expression is deterministic.
    CONSTRAINT jobs_sort_at_check
        CHECK (sort_at = run_at - make_interval(mins => priority))
);

-- Serves the claim query: "READY rows in (sort_at, id) order". Partial, so it
-- only holds the waiting jobs, not the millions of finished ones.
CREATE INDEX jobs_ready_sort_idx ON jobs (sort_at, id) WHERE status = 'READY';

-- Serves lease recovery: "RUNNING rows whose lease has expired".
CREATE INDEX jobs_running_lease_idx ON jobs (lease_expires_at) WHERE status = 'RUNNING';

-- Every claim, heartbeat and completion rewrites a row, and none of them can
-- be HOT updates (each changes a column used by an index or an index
-- predicate), so this table produces dead tuples quickly. Vacuum it after 2%
-- of rows change instead of the default 20%, and analyze it sooner too.
ALTER TABLE jobs SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 1000,
    autovacuum_analyze_scale_factor = 0.02
);
