package main

import (
	"context"
	"errors"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestRetryDeadlocks(t *testing.T) {
	deadlock := &mysql.MySQLError{Number: 1213, Message: "deadlock"}
	t.Run("retries deadlocks", func(t *testing.T) {
		attempts := 0
		err := retryDeadlocks(context.Background(), func() error {
			attempts++
			if attempts < 3 {
				return deadlock
			}
			return nil
		})
		if err != nil || attempts != 3 {
			t.Fatalf("err=%v attempts=%d", err, attempts)
		}
	})
	t.Run("limits retries", func(t *testing.T) {
		attempts := 0
		err := retryDeadlocks(context.Background(), func() error {
			attempts++
			return deadlock
		})
		if !errors.Is(err, deadlock) || attempts != 6 {
			t.Fatalf("err=%v attempts=%d", err, attempts)
		}
	})
	t.Run("does not retry other errors", func(t *testing.T) {
		attempts := 0
		other := errors.New("connection failed")
		err := retryDeadlocks(context.Background(), func() error {
			attempts++
			return other
		})
		if !errors.Is(err, other) || attempts != 1 {
			t.Fatalf("err=%v attempts=%d", err, attempts)
		}
	})
	t.Run("stops on cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		attempts := 0
		err := retryDeadlocks(ctx, func() error {
			attempts++
			return deadlock
		})
		if !errors.Is(err, context.Canceled) || attempts != 1 {
			t.Fatalf("err=%v attempts=%d", err, attempts)
		}
	})
}
