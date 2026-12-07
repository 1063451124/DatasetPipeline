-- Use the metadata schema configured for the task.
CREATE SCHEMA IF NOT EXISTS metadata;

CREATE TABLE metadata.ingestion_metadata (
    metadata_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    details JSONB NOT NULL
);

CREATE TABLE metadata.ingestion_submissions (
    submission_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    unit INTEGER NOT NULL,
    plan_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_location TEXT NOT NULL,
    probe_partition_id TEXT NOT NULL,
    run_directory TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ
);
