ALTER TABLE workflow_tasks ADD COLUMN lease_expires_at timestamptz;

UPDATE workflow_tasks SET lease_expires_at = claimable_at WHERE lease_token IS NOT NULL;

ALTER TABLE workflow_tasks ADD CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL));

ALTER TABLE workflow_events DROP CONSTRAINT workflow_events_kind_check;
ALTER TABLE workflow_events ADD CHECK (kind IN ('started', 'activity_scheduled',
    'activity_completed', 'activity_retry_scheduled', 'failed', 'completed'));
