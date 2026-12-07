package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func testDatabase(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := os.Getenv("MYSQL_TEST_DSN")
	if dsn == "" {
		t.Skip("set MYSQL_TEST_DSN to run MySQL integration tests")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("parse test DSN: %v", err)
	}
	config.DBName = ""
	admin, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatalf("open MySQL: %v", err)
	}
	t.Cleanup(func() {
		if err := admin.Close(); err != nil {
			t.Errorf("close MySQL admin connection: %v", err)
		}
	})

	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatalf("generate database name: %v", err)
	}
	name := "job_queue_test_" + hex.EncodeToString(suffix[:])
	if _, err := admin.Exec("CREATE DATABASE `" + name + "`"); err != nil {
		t.Fatalf("create test database: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE `" + name + "`"); err != nil {
			t.Errorf("drop test database %s: %v", name, err)
		}
	})

	config.DBName = name
	testDSN := config.FormatDSN()
	db, err := sql.Open("mysql", testDSN)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
	})

	schema, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	for _, statement := range strings.Split(string(schema), ";") {
		if statement = strings.TrimSpace(statement); statement != "" {
			if _, err := db.Exec(statement); err != nil {
				t.Fatalf("initialize test database: %v", err)
			}
		}
	}
	return db, testDSN
}

func testWorkerRace(t *testing.T, jobs, workers int) {
	t.Helper()
	db, dsn := testDatabase(t)
	for i := 0; i < jobs; i++ {
		if _, err := db.Exec("INSERT INTO jobs (status, payload) VALUES ('queued', ?)", fmt.Sprintf("job-%d", i+1)); err != nil {
			t.Fatalf("seed job: %v", err)
		}
	}

	binary := filepath.Join(t.TempDir(), "worker")
	build := exec.Command("go", "build", "-o", binary, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build worker: %v\n%s", err, output)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	type result struct {
		worker string
		output string
		err    error
	}
	results := make(chan result, workers)
	start := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(workers)
	for i := 0; i < workers; i++ {
		worker := fmt.Sprintf("worker-%d", i+1)
		go func() {
			ready.Done()
			<-start
			cmd := exec.CommandContext(ctx, binary, "--id", worker)
			cmd.Env = append(os.Environ(), "MYSQL_DSN="+dsn)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			output, err := cmd.Output()
			if err != nil {
				err = fmt.Errorf("%w: %s", err, stderr.String())
			}
			results <- result{worker, strings.TrimSpace(string(output)), err}
		}()
	}
	ready.Wait()
	close(start)

	claimed := make(map[int64]string)
	noJob := 0
	for i := 0; i < workers; i++ {
		r := <-results
		if r.err != nil {
			t.Errorf("%s failed: %v: %s", r.worker, r.err, r.output)
			continue
		}
		if r.output == "no job available" {
			noJob++
			continue
		}
		idText, ok := strings.CutPrefix(r.output, "claimed job ")
		id, err := strconv.ParseInt(idText, 10, 64)
		if !ok || err != nil {
			t.Errorf("%s produced unexpected output: %q", r.worker, r.output)
			continue
		}
		if previous, exists := claimed[id]; exists {
			t.Errorf("job %d claimed by both %s and %s", id, previous, r.worker)
		}
		claimed[id] = r.worker
	}
	if len(claimed) != jobs || noJob != workers-jobs {
		t.Errorf("got %d distinct claims and %d unavailable; want %d and %d",
			len(claimed), noJob, jobs, workers-jobs)
	}

	rows, err := db.Query("SELECT id, status, claimed_by, payload, result FROM jobs ORDER BY id")
	if err != nil {
		t.Fatalf("query jobs: %v", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id int64
		var status, payload string
		var owner, result sql.NullString
		if err := rows.Scan(&id, &status, &owner, &payload, &result); err != nil {
			t.Fatalf("scan job: %v", err)
		}
		count++
		hash := sha256.Sum256([]byte(payload))
		if status != "succeeded" || !owner.Valid || claimed[id] != owner.String ||
			!result.Valid || result.String != fmt.Sprintf("%x", hash) {
			t.Errorf("job %d: status=%q owner=%q result=%q; reported owner=%q",
				id, status, owner.String, result.String, claimed[id])
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read jobs: %v", err)
	}
	if count != jobs {
		t.Errorf("got %d rows, want %d", count, jobs)
	}
}

func TestOneJobTwoWorkers(t *testing.T) {
	testWorkerRace(t, 1, 2)
}

func TestTenJobsTwelveWorkers(t *testing.T) {
	testWorkerRace(t, 10, 12)
}

func TestRolledBackClaimCanBeReclaimed(t *testing.T) {
	db, _ := testDatabase(t)
	if _, err := db.Exec("INSERT INTO jobs (status, payload) VALUES ('queued', 'hello')"); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	defer tx.Rollback()

	first, claimed, err := claimInTx(ctx, tx, "worker-a")
	if err != nil || !claimed {
		t.Fatalf("first claim: job=%+v claimed=%t err=%v", first, claimed, err)
	}
	if first.payload != "hello" {
		t.Fatalf("claimed payload = %q; want hello", first.payload)
	}
	var status, owner string
	if err := tx.QueryRowContext(ctx, "SELECT status, claimed_by FROM jobs WHERE id = ?", first.id).Scan(&status, &owner); err != nil {
		t.Fatalf("read uncommitted claim: %v", err)
	}
	if status != "running" || owner != "worker-a" {
		t.Fatalf("uncommitted job: status=%q owner=%q", status, owner)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback claim: %v", err)
	}

	second, claimed, err := claim(ctx, db, "worker-b")
	if err != nil || !claimed || second.id != first.id || second.payload != first.payload || second.token == first.token {
		t.Fatalf("second claim: job=%+v claimed=%t err=%v; want job=%+v", second, claimed, err, first)
	}
	if err := db.QueryRowContext(ctx, "SELECT status, claimed_by FROM jobs WHERE id = ?", first.id).Scan(&status, &owner); err != nil {
		t.Fatalf("read committed claim: %v", err)
	}
	if status != "running" || owner != "worker-b" {
		t.Errorf("committed job: status=%q owner=%q", status, owner)
	}
}

func TestExpiredLeaseIsFencedAndReclaimed(t *testing.T) {
	db, _ := testDatabase(t)
	if _, err := db.Exec("INSERT INTO jobs (status, payload) VALUES ('queued', 'hello')"); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	ctx := context.Background()
	first, claimed, err := claim(ctx, db, "worker-a")
	if err != nil || !claimed {
		t.Fatalf("first claim: job=%+v claimed=%t err=%v", first, claimed, err)
	}
	if _, claimed, err := claim(ctx, db, "worker-b"); err != nil || claimed {
		t.Fatalf("active lease was claimable: claimed=%t err=%v", claimed, err)
	}
	if _, err := db.Exec("UPDATE jobs SET lease_until = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE id = ?", first.id); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	if err := complete(ctx, db, "worker-a", first); err == nil {
		t.Fatal("completion succeeded after expiry but before reclaim")
	}
	second, claimed, err := claim(ctx, db, "worker-b")
	if err != nil || !claimed || second.id != first.id || second.token == first.token {
		t.Fatalf("reclaim: job=%+v claimed=%t err=%v; first=%+v", second, claimed, err, first)
	}
	if err := complete(ctx, db, "worker-a", first); err == nil {
		t.Fatal("stale worker completed a reclaimed job")
	}
	if err := complete(ctx, db, "worker-b", second); err != nil {
		t.Fatalf("complete current claim: %v", err)
	}
	var status, result string
	var attempts int
	if err := db.QueryRow("SELECT status, result, attempt_count FROM jobs WHERE id = ?", first.id).Scan(&status, &result, &attempts); err != nil {
		t.Fatalf("read completed job: %v", err)
	}
	if status != "succeeded" || result != "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824" || attempts != 2 {
		t.Errorf("job: status=%q result=%q attempts=%d", status, result, attempts)
	}
}

func TestCompletionBlockedUntilAfterExpiryIsRejected(t *testing.T) {
	db, _ := testDatabase(t)
	if _, err := db.Exec("INSERT INTO jobs (status, payload) VALUES ('queued', 'hello')"); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	ctx := context.Background()
	j, claimed, err := claim(ctx, db, "worker-a")
	if err != nil || !claimed {
		t.Fatalf("claim: claimed=%t err=%v", claimed, err)
	}
	if _, err := db.Exec("UPDATE jobs SET lease_until = TIMESTAMPADD(SECOND, 2, UTC_TIMESTAMP(6)) WHERE id = ?", j.id); err != nil {
		t.Fatalf("shorten lease: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin lock transaction: %v", err)
	}
	defer tx.Rollback()
	var id int64
	if err := tx.QueryRow("SELECT id FROM jobs WHERE id = ? FOR UPDATE", j.id).Scan(&id); err != nil {
		t.Fatalf("lock job: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- complete(ctx, db, "worker-a", j) }()
	time.Sleep(3 * time.Second)
	if err := tx.Commit(); err != nil {
		t.Fatalf("release lock: %v", err)
	}
	if err := <-done; err == nil {
		t.Fatal("completion succeeded after waiting past lease expiry")
	}
	var status string
	var result sql.NullString
	if err := db.QueryRow("SELECT status, result FROM jobs WHERE id = ?", j.id).Scan(&status, &result); err != nil {
		t.Fatalf("read job: %v", err)
	}
	if status != "running" || result.Valid {
		t.Errorf("job after expired completion: status=%q result=%+v", status, result)
	}
}

func TestLeaseComparisonWithNonUTCSession(t *testing.T) {
	db, dsn := testDatabase(t)
	if _, err := db.Exec("INSERT INTO jobs (status, payload) VALUES ('queued', 'hello')"); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("parse test DSN: %v", err)
	}
	if config.Params == nil {
		config.Params = make(map[string]string)
	}
	config.Params["time_zone"] = "'+05:30'"
	other, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatalf("open non-UTC session: %v", err)
	}
	defer other.Close()
	j, claimed, err := claim(context.Background(), other, "worker-a")
	if err != nil || !claimed {
		t.Fatalf("claim: claimed=%t err=%v", claimed, err)
	}
	if err := complete(context.Background(), other, "worker-a", j); err != nil {
		t.Fatalf("complete with non-UTC session: %v", err)
	}
}

func TestFinalExpiredAttemptFailsWithoutReclaim(t *testing.T) {
	db, _ := testDatabase(t)
	if _, err := db.Exec("INSERT INTO jobs (status, payload) VALUES ('queued', 'hello')"); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	ctx := context.Background()
	var last job
	for attempt := 1; attempt <= 3; attempt++ {
		j, claimed, err := claim(ctx, db, "worker-a")
		if err != nil || !claimed {
			t.Fatalf("attempt %d: job=%+v claimed=%t err=%v", attempt, j, claimed, err)
		}
		last = j
		if _, err := db.Exec("UPDATE jobs SET lease_until = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE id = ?", j.id); err != nil {
			t.Fatalf("expire attempt %d: %v", attempt, err)
		}
	}
	if err := failExpiredJobs(ctx, db); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if err := complete(ctx, db, "worker-a", last); err == nil {
		t.Fatal("completion of expired final attempt succeeded")
	}
	if _, claimed, err := claim(ctx, db, "worker-b"); err != nil || claimed {
		t.Fatalf("failed job was claimable: claimed=%t err=%v", claimed, err)
	}
	var status string
	var attempts int
	var result sql.NullString
	if err := db.QueryRow("SELECT status, attempt_count, result FROM jobs WHERE id = ?", last.id).Scan(&status, &attempts, &result); err != nil {
		t.Fatalf("read failed job: %v", err)
	}
	if status != "failed" || attempts != 3 || result.Valid {
		t.Errorf("job: status=%q attempts=%d result=%+v", status, attempts, result)
	}
}

func TestPeriodicCleanupWhileWorkerIsBusy(t *testing.T) {
	db, dsn := testDatabase(t)
	if _, err := db.Exec(`INSERT INTO jobs (status, payload, attempt_count, lease_until)
		VALUES ('running', 'old', 3, TIMESTAMPADD(MINUTE, 5, UTC_TIMESTAMP(6))),
		       ('queued', 'new', 0, NULL)`); err != nil {
		t.Fatalf("seed jobs: %v", err)
	}
	binary := filepath.Join(t.TempDir(), "worker")
	if output, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build worker: %v\n%s", err, output)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, binary, "--id", "busy-worker", "--poll=100ms", "--processing-delay=10s")
	cmd.Env = append(os.Environ(), "MYSQL_DSN="+dsn)
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start worker: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		cmd.Wait()
	})
	awaitStatus := func(id int, want string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			var status string
			if err := db.QueryRow("SELECT status FROM jobs WHERE id = ?", id).Scan(&status); err != nil {
				t.Fatalf("read job %d: %v", id, err)
			}
			if status == want {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("job %d did not become %q", id, want)
	}
	awaitStatus(2, "running")
	if _, err := db.Exec("UPDATE jobs SET lease_until = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE id = 1"); err != nil {
		t.Fatalf("expire final attempt: %v", err)
	}
	awaitStatus(1, "failed")
	var status string
	if err := db.QueryRow("SELECT status FROM jobs WHERE id = 2").Scan(&status); err != nil {
		t.Fatalf("read busy job: %v", err)
	}
	if status != "running" {
		t.Errorf("busy job is %q, want running", status)
	}
}

func TestSameWorkerIDCannotCompleteOldClaim(t *testing.T) {
	db, _ := testDatabase(t)
	if _, err := db.Exec("INSERT INTO jobs (status, payload) VALUES ('queued', 'hello')"); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	ctx := context.Background()
	first, claimed, err := claim(ctx, db, "worker-a")
	if err != nil || !claimed {
		t.Fatalf("first claim: claimed=%t err=%v", claimed, err)
	}
	if _, err := db.Exec("UPDATE jobs SET lease_until = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE id = ?", first.id); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	second, claimed, err := claim(ctx, db, "worker-a")
	if err != nil || !claimed || first.token == second.token {
		t.Fatalf("second claim: claimed=%t err=%v", claimed, err)
	}
	if err := complete(ctx, db, "worker-a", first); err == nil {
		t.Fatal("old token completed a claim held by the same worker ID")
	}
	if err := complete(ctx, db, "worker-a", second); err != nil {
		t.Fatalf("complete current claim: %v", err)
	}
}

func TestCompletionRejectsLostClaim(t *testing.T) {
	db, _ := testDatabase(t)
	if _, err := db.Exec("INSERT INTO jobs (status, payload) VALUES ('queued', 'hello')"); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	ctx := context.Background()
	j, claimed, err := claim(ctx, db, "worker-a")
	if err != nil || !claimed {
		t.Fatalf("claim: job=%+v claimed=%t err=%v", j, claimed, err)
	}
	if _, err := db.Exec("UPDATE jobs SET claimed_by = 'worker-b' WHERE id = ?", j.id); err != nil {
		t.Fatalf("change owner: %v", err)
	}
	if err := complete(ctx, db, "worker-a", j); err == nil {
		t.Fatal("completion unexpectedly succeeded after ownership changed")
	}
	var status, owner string
	var result sql.NullString
	if err := db.QueryRow("SELECT status, claimed_by, result FROM jobs WHERE id = ?", j.id).Scan(&status, &owner, &result); err != nil {
		t.Fatalf("read job: %v", err)
	}
	if status != "running" || owner != "worker-b" || result.Valid {
		t.Errorf("job after failed completion: status=%q owner=%q result=%+v", status, owner, result)
	}
}

func TestMigrateExistingJobs(t *testing.T) {
	db, _ := testDatabase(t)
	if _, err := db.Exec("DROP TABLE jobs"); err != nil {
		t.Fatalf("remove new schema: %v", err)
	}

	if _, err := db.Exec(`CREATE TABLE jobs (
		id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
		status VARCHAR(16) NOT NULL,
		claimed_by VARCHAR(255) NULL,
		INDEX jobs_status_id (status, id)
	) ENGINE=InnoDB`); err != nil {
		t.Fatalf("create old schema: %v", err)
	}
	if _, err := db.Exec("INSERT INTO jobs (status, claimed_by) VALUES ('running', 'worker-a')"); err != nil {
		t.Fatalf("seed old job: %v", err)
	}
	migration, err := os.ReadFile("migration_add_payload_result.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	for _, statement := range strings.Split(string(migration), ";") {
		if statement = strings.TrimSpace(statement); statement != "" {
			if _, err := db.Exec(statement); err != nil {
				t.Fatalf("apply migration: %v", err)
			}
		}
	}
	var status, owner, payload string
	var result sql.NullString
	if err := db.QueryRow("SELECT status, claimed_by, payload, result FROM jobs WHERE id = 1").Scan(&status, &owner, &payload, &result); err != nil {
		t.Fatalf("read migrated job: %v", err)
	}
	if status != "running" || owner != "worker-a" || payload != "" || result.Valid {
		t.Errorf("migrated job: status=%q owner=%q payload=%q result=%+v", status, owner, payload, result)
	}
}

func TestMigrateExistingClaimsToExpiredLeases(t *testing.T) {
	db, _ := testDatabase(t)
	if _, err := db.Exec("DROP TABLE jobs"); err != nil {
		t.Fatalf("remove new schema: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE jobs (
		id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
		status VARCHAR(16) NOT NULL,
		claimed_by VARCHAR(255) NULL,
		payload TEXT NOT NULL,
		result TEXT NULL,
		INDEX jobs_status_id (status, id)
	) ENGINE=InnoDB`); err != nil {
		t.Fatalf("create old schema: %v", err)
	}
	if _, err := db.Exec("INSERT INTO jobs (status, claimed_by, payload) VALUES ('running', 'old-worker', 'hello')"); err != nil {
		t.Fatalf("seed old job: %v", err)
	}
	migration, err := os.ReadFile("migration_add_leases.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	for _, statement := range strings.Split(string(migration), ";") {
		if statement = strings.TrimSpace(statement); statement != "" {
			if _, err := db.Exec(statement); err != nil {
				t.Fatalf("apply migration: %v", err)
			}
		}
	}
	var attempts, expired int
	if err := db.QueryRow("SELECT attempt_count, lease_until <= UTC_TIMESTAMP(6) FROM jobs WHERE id = 1").Scan(&attempts, &expired); err != nil {
		t.Fatalf("read migrated lease: %v", err)
	}
	if attempts != 1 || expired != 1 {
		t.Errorf("migrated lease: attempts=%d expired=%d", attempts, expired)
	}
	j, claimed, err := claim(context.Background(), db, "new-worker")
	if err != nil || !claimed || j.id != 1 || j.payload != "hello" {
		t.Fatalf("reclaim migrated job: job=%+v claimed=%t err=%v", j, claimed, err)
	}
}
