-- Use the metadata schema configured for the task.
CREATE SCHEMA IF NOT EXISTS metadata;

CREATE TABLE metadata.ingestion_metadata (
    metadata_id VARCHAR PRIMARY KEY,
    kind VARCHAR NOT NULL,
    dataset_id VARCHAR NOT NULL,
    details JSON NOT NULL
);

CREATE TABLE metadata.ingestion_submissions (
    submission_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL,
    unit INTEGER NOT NULL,
    plan_id VARCHAR NOT NULL,
    source_id VARCHAR NOT NULL,
    source_location VARCHAR NOT NULL,
    probe_partition_id VARCHAR NOT NULL,
    run_directory VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ
);
