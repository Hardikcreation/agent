package scheduler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunExecutesImmediatelyAndPeriodically(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, 10*time.Millisecond, func(context.Context) error {
			if calls.Add(1) == 3 {
				cancel()
			}
			return nil
		}, nil)
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not stop after cancellation")
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("task called %d times, want 3", got)
	}
}

func TestRunRejectsInvalidInterval(t *testing.T) {
	if err := Run(context.Background(), 0, func(context.Context) error { return nil }, nil); err == nil {
		t.Fatal("Run() error = nil, want invalid-interval error")
	}
}

func TestRunReportsTaskErrorAndContinues(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	errorsSeen := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, 10*time.Millisecond, func(context.Context) error {
			if calls.Add(1) == 2 {
				cancel()
				return errors.New("expected task error")
			}
			return nil
		}, func(err error) { errorsSeen <- err })
	}()

	select {
	case err := <-errorsSeen:
		if err.Error() != "expected task error" {
			t.Fatalf("reported error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("task error was not reported")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not stop after cancellation")
	}
}
