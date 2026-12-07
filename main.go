package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
)

type job struct {
	id      int64
	payload string
	token   string
}

const leaseDuration = 30 * time.Second

func claim(ctx context.Context, db *sql.DB, workerID string) (job, bool, error) {
	var j job
	var claimed bool
	err := retryDeadlocks(ctx, func() error {
		var err error
		j, claimed, err = claimOnce(ctx, db, workerID)
		return err
	})
	return j, claimed, err
}

func claimOnce(ctx context.Context, db *sql.DB, workerID string) (job, bool, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return job{}, false, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback()

	j, claimed, err := claimInTx(ctx, tx, workerID)
	if err != nil {
		return job{}, false, err
	}
	if !claimed {
		if err := tx.Rollback(); err != nil {
			return job{}, false, fmt.Errorf("roll back empty claim: %w", err)
		}
		return job{}, false, nil
	}
	if err := tx.Commit(); err != nil {
		return job{}, false, fmt.Errorf("commit claim: %w", err)
	}
	return j, true, nil
}

func claimInTx(ctx context.Context, tx *sql.Tx, workerID string) (job, bool, error) {
	var j job
	err := tx.QueryRowContext(ctx,
		`SELECT id, payload FROM jobs
		 WHERE attempt_count < max_attempts
		   AND (status = 'queued' OR (status = 'running' AND lease_until <= UTC_TIMESTAMP(6)))
		 ORDER BY id LIMIT 1 FOR UPDATE`,
	).Scan(&j.id, &j.payload)
	if errors.Is(err, sql.ErrNoRows) {
		return job{}, false, nil
	}
	if err != nil {
		return job{}, false, fmt.Errorf("select queued job: %w", err)
	}

	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return job{}, false, fmt.Errorf("generate claim token: %w", err)
	}
	j.token = hex.EncodeToString(token[:])
	if _, err := tx.ExecContext(ctx,
		`UPDATE jobs SET status = 'running', claimed_by = ?, claim_token = ?,
		 lease_until = TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6)),
		 attempt_count = attempt_count + 1 WHERE id = ?`,
		workerID, j.token, leaseDuration.Microseconds(), j.id,
	); err != nil {
		return job{}, false, fmt.Errorf("update job: %w", err)
	}
	return j, true, nil
}

func failExpiredJobs(ctx context.Context, db *sql.DB) error {
	return retryDeadlocks(ctx, func() error {
		_, err := db.ExecContext(ctx,
			`UPDATE jobs SET status = 'failed', claim_token = NULL, lease_until = NULL
			 WHERE status = 'running' AND attempt_count >= max_attempts
			   AND lease_until <= UTC_TIMESTAMP(6)`)
		if err != nil {
			return fmt.Errorf("fail expired jobs: %w", err)
		}
		return nil
	})
}

func complete(ctx context.Context, db *sql.DB, workerID string, j job) error {
	hash := sha256.Sum256([]byte(j.payload))
	return retryDeadlocks(ctx, func() error {
		// SYSDATE advances during lock waits, unlike statement-start UTC_TIMESTAMP.
		result, err := db.ExecContext(ctx,
			`UPDATE jobs SET status = 'succeeded', result = ?, claim_token = NULL, lease_until = NULL
			 WHERE id = ? AND status = 'running' AND claimed_by = ? AND claim_token = ?
			   AND TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', lease_until)
			       > UNIX_TIMESTAMP(SYSDATE(6)) * 1000000`,
			fmt.Sprintf("%x", hash), j.id, workerID, j.token)
		if err != nil {
			return fmt.Errorf("complete job %d: %w", j.id, err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("check completion of job %d: %w", j.id, err)
		}
		if affected != 1 {
			return fmt.Errorf("complete job %d: claim is no longer valid for %s", j.id, workerID)
		}
		return nil
	})
}

func retryDeadlocks(ctx context.Context, operation func() error) error {
	const maxAttempts = 6
	for attempt := 1; ; attempt++ {
		err := operation()
		var mysqlErr *mysql.MySQLError
		if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1213 || attempt == maxAttempts {
			return err
		}
		log.Printf("MySQL deadlock; retrying (attempt %d of %d)", attempt+1, maxAttempts)
		if !wait(ctx, time.Duration(attempt)*10*time.Millisecond) {
			return fmt.Errorf("retry after MySQL deadlock: %w", ctx.Err())
		}
	}
}

func validateDatabaseClock(ctx context.Context, db *sql.DB) error {
	var before, after string
	var slept int
	if err := db.QueryRowContext(ctx, "SELECT SYSDATE(6), SLEEP(0.02), SYSDATE(6)").Scan(&before, &slept, &after); err != nil {
		return fmt.Errorf("check database clock: %w", err)
	}
	if before == after {
		return errors.New("database SYSDATE must advance during a statement; disable sysdate-is-now")
	}
	return nil
}

func run() error {
	workerID := flag.String("id", "", "worker identifier (required)")
	poll := flag.Duration("poll", 0, "poll interval (zero processes one job)")
	delay := flag.Duration("processing-delay", 0, "delay processing (for recovery demonstrations)")
	flag.Parse()
	if strings.TrimSpace(*workerID) == "" {
		return errors.New("--id is required")
	}
	if *poll < 0 || *delay < 0 {
		return errors.New("--poll and --processing-delay cannot be negative")
	}
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		return errors.New("MYSQL_DSN is required")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := validateDatabaseClock(ctx, db); err != nil {
		return err
	}
	if err := failExpiredJobs(ctx, db); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cleanupErrors := make(chan error, 1)
	if *poll > 0 {
		go func() {
			ticker := time.NewTicker(*poll)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := failExpiredJobs(ctx, db); err != nil && ctx.Err() == nil {
						cleanupErrors <- err
						cancel()
						return
					}
				}
			}
		}()
	}
	err = processJobs(ctx, db, *workerID, *poll, *delay)
	select {
	case cleanupErr := <-cleanupErrors:
		return cleanupErr
	default:
		return err
	}
}

func processJobs(ctx context.Context, db *sql.DB, workerID string, poll, delay time.Duration) error {
	for {
		j, claimed, err := claim(ctx, db, workerID)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if claimed {
			fmt.Printf("claimed job %d\n", j.id)
			if !wait(ctx, delay) {
				return nil
			}
			if err := complete(ctx, db, workerID, j); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
		if poll == 0 {
			if !claimed {
				fmt.Println("no job available")
			}
			return nil
		}
		if !claimed && !wait(ctx, poll) {
			return nil
		}
	}
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
