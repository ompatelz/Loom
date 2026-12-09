CREATE TABLE workflow_runs (
    id uuid PRIMARY KEY,
    workflow_id text NOT NULL UNIQUE,
    workflow_type text NOT NULL,
    queue text NOT NULL,
    input json NOT NULL,
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    completed boolean NOT NULL DEFAULT false
);

CREATE TABLE workflow_events (
    run_id uuid NOT NULL REFERENCES workflow_runs (id),
    sequence bigint NOT NULL CHECK (sequence > 0),
    kind text NOT NULL CHECK (kind IN ('started', 'activity_scheduled',
                                      'activity_completed', 'completed')),
    payload json NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, sequence)
);

CREATE TABLE workflow_tasks (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id uuid NOT NULL,
    source_sequence bigint NOT NULL,
    queue text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('decision', 'activity')),
    claimable_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempt bigint NOT NULL DEFAULT 0,
    lease_token uuid,
    completion_sequence bigint,
    completion_request text,
    CHECK ((completion_sequence IS NULL) = (completion_request IS NULL)),
    FOREIGN KEY (run_id, source_sequence) REFERENCES workflow_events (run_id, sequence),
    FOREIGN KEY (run_id, completion_sequence) REFERENCES workflow_events (run_id, sequence)
);

CREATE INDEX workflow_tasks_claim ON workflow_tasks (queue, claimable_at, id)
    WHERE completion_sequence IS NULL;

CREATE UNIQUE INDEX workflow_tasks_one_open ON workflow_tasks (run_id)
    WHERE completion_sequence IS NULL;
