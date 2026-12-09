ALTER TABLE workflow_events DROP CONSTRAINT workflow_events_kind_check;
ALTER TABLE workflow_events ADD CHECK (kind IN ('started', 'activity_scheduled',
    'activity_completed', 'activity_retry_scheduled', 'failed', 'completed',
    'timer_scheduled', 'timer_fired', 'signal_received', 'signal_wait_scheduled',
    'signal_consumed', 'replay_error'));

CREATE TABLE workflow_timers (
    run_id uuid NOT NULL,
    timer_id text NOT NULL,
    due_at timestamptz NOT NULL,
    scheduled_sequence bigint NOT NULL,
    fired_sequence bigint,
    PRIMARY KEY (run_id, timer_id),
    FOREIGN KEY (run_id, scheduled_sequence) REFERENCES workflow_events (run_id, sequence),
    FOREIGN KEY (run_id, fired_sequence) REFERENCES workflow_events (run_id, sequence)
);

CREATE INDEX workflow_timers_due ON workflow_timers (due_at) WHERE fired_sequence IS NULL;

-- Receipt for a client signal ID: the request fingerprint and where it landed.
CREATE TABLE workflow_signals (
    run_id uuid NOT NULL,
    signal_id text NOT NULL,
    name text NOT NULL,
    request text NOT NULL,
    sequence bigint NOT NULL,
    consumed_sequence bigint,
    PRIMARY KEY (run_id, signal_id),
    FOREIGN KEY (run_id, sequence) REFERENCES workflow_events (run_id, sequence),
    FOREIGN KEY (run_id, consumed_sequence) REFERENCES workflow_events (run_id, sequence)
);
