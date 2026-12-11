// Package scheduler runs a task immediately and then at a fixed interval.
package scheduler

import (
	"context"
	"fmt"
	"time"
)

// Task is one unit of work run by the scheduler.
type Task func(context.Context) error

// Run runs task immediately and then on each ticker event until ctx is canceled.
// Task errors are passed to onError; if it is nil, the first task error is returned.
func Run(ctx context.Context, interval time.Duration, task Task, onError func(error)) error {
	if interval <= 0 {
		return fmt.Errorf("scheduler interval must be greater than zero")
	}
	if task == nil {
		return fmt.Errorf("scheduler task must not be nil")
	}

	if err := runTask(ctx, task, onError); err != nil {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := runTask(ctx, task, onError); err != nil {
				return err
			}
		}
	}
}

func runTask(ctx context.Context, task Task, onError func(error)) error {
	if err := ctx.Err(); err != nil {
		return nil
	}
	if err := task(ctx); err != nil {
		if onError == nil {
			return fmt.Errorf("scheduled task failed: %w", err)
		}
		onError(err)
	}
	return nil
}
