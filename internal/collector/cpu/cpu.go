// Package cpu collects sampled CPU utilization.
package cpu

import (
	"context"
	"fmt"
	"math"
	"time"

	gopsutil "github.com/shirou/gopsutil/v4/cpu"

	"agnigate-thin-client/internal/collector"
)

const defaultSamplingInterval = 250 * time.Millisecond

// Source makes CPU sampling replaceable in tests.
type Source interface {
	Percent(context.Context, time.Duration) ([]float64, error)
}

type systemSource struct{}

func (systemSource) Percent(ctx context.Context, interval time.Duration) ([]float64, error) {
	return gopsutil.PercentWithContext(ctx, interval, false)
}

// Collector measures the total CPU utilization over a short sample interval.
type Collector struct {
	source           Source
	samplingInterval time.Duration
}

// NewCollector creates a CPU collector with a context-cancelable 250 ms sample.
func NewCollector() *Collector {
	return &Collector{source: systemSource{}, samplingInterval: defaultSamplingInterval}
}

// NewCollectorWithSource creates a collector for tests or alternate providers.
func NewCollectorWithSource(source Source, samplingInterval time.Duration) (*Collector, error) {
	if source == nil {
		return nil, fmt.Errorf("CPU source must not be nil")
	}
	if samplingInterval <= 0 {
		return nil, fmt.Errorf("CPU sampling interval must be greater than zero")
	}
	return &Collector{source: source, samplingInterval: samplingInterval}, nil
}

func (Collector) Name() string { return "cpu" }

// Collect blocks briefly to compare CPU counters across the sampling interval.
// The interval is part of the measurement, so the first collection is valid.
func (c *Collector) Collect(ctx context.Context) (collector.Result, error) {
	if err := ctx.Err(); err != nil {
		return collector.Result{}, err
	}
	values, err := c.source.Percent(ctx, c.samplingInterval)
	if err != nil {
		return collector.Result{}, fmt.Errorf("sample CPU utilization: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return collector.Result{}, err
	}
	if len(values) == 0 || math.IsNaN(values[0]) || math.IsInf(values[0], 0) || values[0] < 0 || values[0] > 100 {
		return collector.Result{}, fmt.Errorf("CPU utilization sample is unavailable or outside 0-100 percent")
	}
	return collector.Result{
		CollectorName: c.Name(),
		CollectedAt:   time.Now().UTC(),
		Values:        map[string]any{"cpu_usage_percent": values[0]},
	}, nil
}
