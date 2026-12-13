pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS config (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL,
    toml TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS config_history (version INTEGER PRIMARY KEY, toml TEXT NOT NULL, created_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    status TEXT NOT NULL CHECK (status IN ('queued','scheduling','running','cancelling','succeeded','failed','cancelled','interrupted')),
    config_version INTEGER NOT NULL,
    submitted_ms INTEGER NOT NULL,
    started_ms INTEGER,
    finished_ms INTEGER,
    worker TEXT,
    slot INTEGER,
    spec TEXT NOT NULL,
    request TEXT NOT NULL,
    result TEXT,
    error TEXT
);
CREATE INDEX IF NOT EXISTS jobs_by_status ON jobs(status, id);
CREATE INDEX IF NOT EXISTS jobs_by_finish ON jobs(finished_ms, id) WHERE finished_ms IS NOT NULL;
CREATE VIEW IF NOT EXISTS job_metrics AS
    SELECT id AS job_id, status, config_version, worker, submitted_ms, started_ms, finished_ms,
           started_ms - submitted_ms AS first_start_wait_ms,
           finished_ms - submitted_ms AS elapsed_ms,
           json_extract(spec,'$.job.source') AS source,
           json_extract(spec,'$.job.argv') AS argv,
           json_extract(request,'$.platform') AS platform
    FROM jobs;
CREATE TABLE IF NOT EXISTS job_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL,
    stream TEXT NOT NULL,
    content TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS logs_by_job ON job_logs(job_id,id);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    at_ms INTEGER NOT NULL,
    kind TEXT NOT NULL,
    data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_by_job ON events(job_id, id);
CREATE TABLE IF NOT EXISTS attempts (
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    number INTEGER NOT NULL,
    record TEXT NOT NULL,
    finished_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.finished_ms')) VIRTUAL,
    worker TEXT GENERATED ALWAYS AS (json_extract(record,'$.worker')) VIRTUAL,
    provider TEXT GENERATED ALWAYS AS (json_extract(record,'$.provider')) VIRTUAL,
    market TEXT GENERATED ALWAYS AS (json_extract(record,'$.market')) VIRTUAL,
    platform TEXT GENERATED ALWAYS AS (json_extract(record,'$.platform')) VIRTUAL,
    outcome TEXT GENERATED ALWAYS AS (json_extract(record,'$.outcome')) VIRTUAL,
    queue_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.queue_ms')) VIRTUAL,
    connection_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.connection_ms')) VIRTUAL,
    aws_start_to_ready_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.aws_start_to_ready_ms')) VIRTUAL,
    source_sync_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.source_sync_ms')) VIRTUAL,
    source_uploaded_bytes INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.source_uploaded_bytes')) VIRTUAL,
    environment_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.environment_ms')) VIRTUAL,
    execution_request_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.execution_request_ms')) VIRTUAL,
    export_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.export_ms')) VIRTUAL,
    total_ms INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.total_ms')) VIRTUAL,
    forced_execution INTEGER GENERATED ALWAYS AS (json_extract(record,'$.timing.forced_execution')) VIRTUAL,
    PRIMARY KEY(job_id, number)
);
CREATE INDEX IF NOT EXISTS attempts_by_finish ON attempts(finished_ms);
CREATE TABLE IF NOT EXISTS leases (
    worker TEXT NOT NULL,
    slot INTEGER NOT NULL,
    job_id INTEGER REFERENCES jobs(id),
    PRIMARY KEY(worker, slot)
);
CREATE TABLE IF NOT EXISTS gates (name TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS workers (
    name TEXT PRIMARY KEY,
    activity_ms INTEGER NOT NULL,
    draining INTEGER NOT NULL DEFAULT 0,
    retiring INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS controller_state (key TEXT PRIMARY KEY, value BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS controller_maintenance (
    generation INTEGER PRIMARY KEY CHECK (generation > 0),
    paused_ms INTEGER NOT NULL,
    resumed_ms INTEGER CHECK (resumed_ms >= paused_ms)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_maintenance
    ON controller_maintenance((1)) WHERE resumed_ms IS NULL;
CREATE INDEX IF NOT EXISTS maintenance_queue_credit
    ON controller_maintenance(resumed_ms,paused_ms);
CREATE TABLE IF NOT EXISTS worker_maintenance (
    worker TEXT PRIMARY KEY,
    generation INTEGER NOT NULL CHECK (generation > 0),
    paused_ms INTEGER
);
CREATE TABLE IF NOT EXISTS worker_runtime_rollout (
    worker TEXT PRIMARY KEY REFERENCES worker_maintenance(worker),
    generation INTEGER NOT NULL CHECK (generation > 0),
    previous_runtime_sha256 TEXT NOT NULL,
    expected_runtime_sha256 TEXT NOT NULL,
    observed_runtime_sha256 TEXT,
    requires_drain_verification INTEGER NOT NULL DEFAULT 0 CHECK (requires_drain_verification IN (0,1)),
    drain_verification_id TEXT
);
CREATE TABLE IF NOT EXISTS worker_runtime_normal_release (
    worker TEXT NOT NULL,
    slot INTEGER NOT NULL,
    PRIMARY KEY(worker, slot)
);
CREATE TRIGGER IF NOT EXISTS detect_unconfirmed_worker_lease_release
AFTER DELETE ON leases
WHEN NOT EXISTS (
    SELECT 1 FROM worker_runtime_normal_release WHERE worker=OLD.worker AND slot=OLD.slot
)
BEGIN
    UPDATE worker_runtime_rollout SET requires_drain_verification=1,drain_verification_id=NULL
    WHERE worker=OLD.worker AND observed_runtime_sha256 IS NULL AND EXISTS (
        SELECT 1 FROM worker_maintenance AS maintenance
        WHERE maintenance.worker=OLD.worker AND maintenance.generation=worker_runtime_rollout.generation
          AND maintenance.paused_ms IS NOT NULL
    );
END;
CREATE TRIGGER IF NOT EXISTS guard_worker_runtime_pause
BEFORE UPDATE OF worker,generation,paused_ms ON worker_maintenance
WHEN OLD.paused_ms IS NOT NULL
    AND (OLD.worker IS NOT NEW.worker OR OLD.generation IS NOT NEW.generation
         OR OLD.paused_ms IS NOT NEW.paused_ms)
    AND EXISTS (
        SELECT 1 FROM worker_runtime_rollout WHERE worker=OLD.worker AND generation=OLD.generation
            AND observed_runtime_sha256 IS NULL
    )
BEGIN
    SELECT RAISE(ABORT, 'worker runtime still needs a readiness observation');
END;
CREATE TRIGGER IF NOT EXISTS guard_worker_runtime_pause_removal
BEFORE DELETE ON worker_maintenance
WHEN OLD.paused_ms IS NOT NULL
    AND EXISTS (
        SELECT 1 FROM worker_runtime_rollout WHERE worker=OLD.worker AND generation=OLD.generation
            AND observed_runtime_sha256 IS NULL
    )
BEGIN
    SELECT RAISE(ABORT, 'worker runtime still needs a readiness observation');
END;
"#;
