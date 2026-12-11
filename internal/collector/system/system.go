// Package system collects basic identity information about the local endpoint.
package system

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"time"

	"agnigate-thin-client/internal/collector"
)

// Collector gathers stable system identity details supported by Go on each OS.
type Collector struct{}

// Name returns the identifier used for this collector's results.
func (Collector) Name() string {
	return "system"
}

// Collect returns the hostname, operating system, architecture, and CPU count.
func (c Collector) Collect(ctx context.Context) (collector.Result, error) {
	select {
	case <-ctx.Done():
		return collector.Result{}, ctx.Err()
	default:
	}

	hostname, err := os.Hostname()
	if err != nil {
		return collector.Result{}, fmt.Errorf("get system hostname: %w", err)
	}

	return collector.Result{
		CollectorName: c.Name(),
		CollectedAt:   time.Now().UTC(),
		Values: map[string]any{
			"hostname":          hostname,
			"operating_system":  runtime.GOOS,
			"architecture":      runtime.GOARCH,
			"logical_cpu_count": runtime.NumCPU(),
		},
	}, nil
}
