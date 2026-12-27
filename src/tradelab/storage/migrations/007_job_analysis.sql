CREATE TABLE job_analysis_proposals (
    id TEXT PRIMARY KEY NOT NULL,
    job_id TEXT UNIQUE NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    payload TEXT NOT NULL
);
