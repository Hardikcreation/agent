// Package collector defines the common contract for telemetry collectors.
package collector

import (
	"context"
	"fmt"
	"time"
)

// Collector gathers one category of information from the local endpoint.
type Collector interface {
	Name() string
	Collect(ctx context.Context) (Result, error)
}

// Result contains the values and timestamp from one collector run.
type Result struct {
	CollectorName string         `json:"collector_name"`
	CollectedAt   time.Time      `json:"collected_at"`
	Values        map[string]any `json:"values"`
}

// Failure identifies a failed collector without embedding potentially sensitive
// operating-system details in its displayed error text.
type Failure struct {
	CollectorName string
	Cause         error
}

func (f Failure) Error() string {
	return fmt.Sprintf("collector %q failed", f.CollectorName)
}

func (f Failure) Unwrap() error { return f.Cause }
