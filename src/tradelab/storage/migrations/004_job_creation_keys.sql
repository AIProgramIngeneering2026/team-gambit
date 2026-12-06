CREATE TABLE job_creation_keys (
    job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id),
    idempotency_key TEXT NOT NULL
);
