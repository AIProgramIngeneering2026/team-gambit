CREATE TABLE job_analysis_decisions (
    proposal_id TEXT PRIMARY KEY NOT NULL REFERENCES job_analysis_proposals(id) ON DELETE CASCADE,
    choice TEXT NOT NULL CHECK (choice IN ('accept', 'reject')),
    comment TEXT NOT NULL CHECK (length(trim(comment)) > 0),
    decided_at TEXT NOT NULL
);
