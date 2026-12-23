-- The event log is the source of truth. Everything else in this file is either
-- immutable input (workflows, runs), a memo keyed to the log (step_results),
-- derived and disposable (checkpoints), or scheduling metadata (leases).

CREATE TABLE workflows (
    id          uuid PRIMARY KEY,
    name        text        NOT NULL,
    version     int         NOT NULL CHECK (version > 0),
    definition  jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (name, version)
);

-- There is deliberately no status column. Status is what the log says it is:
-- see the runs_with_status view below and cadence/state.py.
CREATE TABLE runs (
    id              uuid PRIMARY KEY,
    workflow_id     uuid        NOT NULL REFERENCES workflows (id),
    input           jsonb       NOT NULL,
    idempotency_key text UNIQUE,
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX runs_recent ON runs (created_at DESC);

CREATE TABLE events (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      uuid        NOT NULL REFERENCES runs (id),
    seq         int         NOT NULL CHECK (seq > 0),
    type        text        NOT NULL,
    payload     jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (run_id, seq)
);

-- Append-only is enforced by the database, not by convention. Compaction is the
-- one exception, and it has to announce itself inside its own transaction.
CREATE FUNCTION events_are_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' AND current_setting('cadence.compacting', true) = 'on' THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'events is append-only: % refused on run % seq %', TG_OP, OLD.run_id, OLD.seq;
END $$;

CREATE TRIGGER events_append_only
    BEFORE UPDATE OR DELETE ON events
    FOR EACH ROW EXECUTE FUNCTION events_are_append_only();

-- One row per completed attempt. Replay reads this instead of calling the LLM again.
CREATE TABLE step_results (
    run_id      uuid        NOT NULL REFERENCES runs (id),
    step_index  int         NOT NULL,
    attempt     int         NOT NULL,
    output      jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, step_index, attempt)
);

-- A checkpoint is fold(events[1..seq]) saved to disk. Deleting every row here
-- costs time on the next load and nothing else.
CREATE TABLE checkpoints (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      uuid        NOT NULL REFERENCES runs (id),
    seq         int         NOT NULL,
    state       jsonb       NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (run_id, seq)
);

-- A lease row exists exactly while its run is unfinished.
--   worker_id   who holds the run, NULL when nobody does
--   expires_at  nobody may claim the run before this moment. A live worker keeps
--               pushing it forward; a paused run sets it to infinity; a retry
--               sets it to the retry time. That makes this table the durable
--               timer queue as well as the ownership record.
--   epoch       fencing token, +1 on every claim. Writes must quote the current one.
--   last_seq    the log's tail. Bumping it is how a writer reserves sequence
--               numbers, so every writer to a run serialises on this row.
CREATE TABLE leases (
    run_id      uuid PRIMARY KEY REFERENCES runs (id),
    worker_id   text,
    expires_at  timestamptz NOT NULL,
    epoch       bigint      NOT NULL DEFAULT 0,
    last_seq    int         NOT NULL
) WITH (fillfactor = 70);
CREATE INDEX leases_due ON leases (expires_at);

-- Finished runs' logs, gzipped, once compaction has moved them out of `events`.
CREATE TABLE events_archive (
    run_id       uuid PRIMARY KEY REFERENCES runs (id),
    event_count  int         NOT NULL,
    log          bytea       NOT NULL,
    archived_at  timestamptz NOT NULL DEFAULT now()
);

-- The few event types that change a run's status. Compaction never removes the
-- first or last event of a run, so status survives it.
CREATE INDEX events_status ON events (run_id, seq DESC)
    WHERE type IN ('run.created', 'lease.acquired', 'run.paused', 'run.stalled',
                   'compensation.started', 'run.completed', 'run.failed', 'run.cancelled');

-- The same rule as RunState.status in cadence/state.py, written a second time in
-- SQL so that listing runs does not fold every log. A test holds the two equal.
CREATE VIEW runs_with_status AS
SELECT r.id, r.workflow_id, w.name AS workflow, w.version, s.status, r.input,
       r.idempotency_key, r.created_at, s.since AS status_since
FROM runs r
JOIN workflows w ON w.id = r.workflow_id
CROSS JOIN LATERAL (
    SELECT CASE e.type
               WHEN 'run.created' THEN 'pending'
               WHEN 'lease.acquired' THEN
                   CASE WHEN EXISTS (SELECT 1 FROM events c
                                     WHERE c.run_id = r.id AND c.type = 'compensation.started')
                        THEN 'compensating' ELSE 'running' END
               WHEN 'run.paused' THEN 'paused'
               WHEN 'run.stalled' THEN 'stalled'
               WHEN 'compensation.started' THEN 'compensating'
               ELSE substr(e.type, 5)  -- run.completed, run.failed, run.cancelled
           END AS status,
           e.created_at AS since
    FROM events e
    WHERE e.run_id = r.id
      AND e.type IN ('run.created', 'lease.acquired', 'run.paused', 'run.stalled',
                     'compensation.started', 'run.completed', 'run.failed', 'run.cancelled')
    ORDER BY e.seq DESC
    LIMIT 1
) s;
