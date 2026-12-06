INSERT INTO job_creation_keys (job_id, idempotency_key)
SELECT k.job_id, k.idempotency_key
FROM job_keys AS k
JOIN jobs AS j ON j.id = k.job_id
WHERE NOT EXISTS (
    SELECT 1 FROM job_creation_keys AS diagnostic WHERE diagnostic.job_id = k.job_id
);
