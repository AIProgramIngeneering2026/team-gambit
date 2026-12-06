CREATE TABLE job_keys (
    job_id TEXT NOT NULL REFERENCES jobs(id),
    client_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY(client_id, idempotency_key)
);
