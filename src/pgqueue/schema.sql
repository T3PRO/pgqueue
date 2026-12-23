CREATE TABLE IF NOT EXISTS pgqueue_job (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue        text        NOT NULL DEFAULT 'default',
    task         text        NOT NULL,
    payload      jsonb       NOT NULL DEFAULT '{}',
    state        text        NOT NULL DEFAULT 'queued'
                 CHECK (state IN ('queued', 'running', 'done', 'dead')),
    priority     smallint    NOT NULL DEFAULT 0,
    run_at       timestamptz NOT NULL DEFAULT now(),
    attempts     smallint    NOT NULL DEFAULT 0,
    max_attempts smallint    NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    unique_key   text,
    lease_token  uuid,
    lease_until  timestamptz,
    worker       text,
    result       jsonb,
    last_error   text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz,
    CHECK ((state = 'running') = (lease_token IS NOT NULL))
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02);

-- Each index covers one state only, so finished jobs cost nothing when a worker looks for work.
CREATE INDEX IF NOT EXISTS pgqueue_job_ready
    ON pgqueue_job (queue, priority DESC, run_at, id) WHERE state = 'queued';
CREATE INDEX IF NOT EXISTS pgqueue_job_lease
    ON pgqueue_job (lease_until) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS pgqueue_job_finished
    ON pgqueue_job (finished_at) WHERE state IN ('done', 'dead');
CREATE UNIQUE INDEX IF NOT EXISTS pgqueue_job_unique
    ON pgqueue_job (unique_key) WHERE state IN ('queued', 'running');

CREATE TABLE IF NOT EXISTS pgqueue_schedule (
    name     text PRIMARY KEY,
    cron     text        NOT NULL,
    timezone text        NOT NULL DEFAULT 'UTC',
    queue    text        NOT NULL DEFAULT 'default',
    task     text        NOT NULL,
    payload  jsonb       NOT NULL DEFAULT '{}',
    next_run timestamptz NOT NULL
);
