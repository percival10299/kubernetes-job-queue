ALTER TABLE jobs
    ADD COLUMN claim_token CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
    ADD COLUMN lease_until DATETIME(6) NULL,
    ADD COLUMN attempt_count INT NOT NULL DEFAULT 0,
    ADD COLUMN max_attempts INT NOT NULL DEFAULT 3,
    ADD INDEX jobs_status_lease (status, lease_until),
    ADD CHECK (max_attempts > 0);

UPDATE jobs
SET attempt_count = 1, lease_until = UTC_TIMESTAMP(6)
WHERE status = 'running';
