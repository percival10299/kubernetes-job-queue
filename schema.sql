CREATE TABLE jobs (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    status VARCHAR(16) NOT NULL,
    claimed_by VARCHAR(255) NULL,
    payload TEXT NOT NULL,
    result TEXT NULL,
    claim_token CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NULL,
    lease_until DATETIME(6) NULL,
    attempt_count INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3,
    INDEX jobs_status_id (status, id),
    INDEX jobs_status_lease (status, lease_until),
    CHECK (max_attempts > 0)
) ENGINE=InnoDB;
