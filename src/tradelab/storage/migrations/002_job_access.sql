CREATE TABLE job_access (
    job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id),
    client_id TEXT NOT NULL
);
