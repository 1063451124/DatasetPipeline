-- Doris 3.x metadata DDL for review on the target cluster.
-- Target-specific loading and source linking require a Doris writer.

CREATE TABLE metadata.ingestion_metadata (
    metadata_id VARCHAR(128) NOT NULL,
    kind VARCHAR(32) NOT NULL,
    dataset_id VARCHAR(256) NOT NULL,
    details JSON NOT NULL
)
UNIQUE KEY(metadata_id)
DISTRIBUTED BY HASH(metadata_id) BUCKETS 1;

CREATE TABLE metadata.ingestion_submissions (
    submission_id VARCHAR(128) NOT NULL,
    run_id VARCHAR(128) NOT NULL,
    unit INT NOT NULL,
    plan_id VARCHAR(128) NOT NULL,
    source_id VARCHAR(128) NOT NULL,
    source_location STRING NOT NULL,
    probe_partition_id VARCHAR(256) NOT NULL,
    run_directory STRING NOT NULL,
    status VARCHAR(32) NOT NULL,
    started_at DATETIME(3) NOT NULL,
    completed_at DATETIME(3) NULL
)
UNIQUE KEY(submission_id)
DISTRIBUTED BY HASH(submission_id) BUCKETS 1;
