// Package memory collects cross-platform virtual memory statistics.
package memory

import (
	"context"
	"fmt"
	"time"

	gopsutil "github.com/shirou/gopsutil/v4/mem"

	"agnigate-thin-client/internal/collector"
)

// Stats is the platform-independent memory subset reported by the collector.
type Stats struct {
	Total     uint64
	Used      uint64
	Available uint64
	Free      uint64
}

// Source provides memory statistics and can be replaced in tests.
type Source interface {
	VirtualMemory(context.Context) (Stats, error)
}

type systemSource struct{}

func (systemSource) VirtualMemory(ctx context.Context) (Stats, error) {
	stats, err := gopsutil.VirtualMemoryWithContext(ctx)
	if err != nil {
		return Stats{}, err
	}
	return Stats{Total: stats.Total, Used: stats.Used, Available: stats.Available, Free: stats.Free}, nil
}

// Collector reads total, used, available, and free memory in bytes.
type Collector struct{ source Source }

func NewCollector() *Collector { return &Collector{source: systemSource{}} }

func NewCollectorWithSource(source Source) (*Collector, error) {
	if source == nil {
		return nil, fmt.Errorf("memory source must not be nil")
	}
	return &Collector{source: source}, nil
}

func (Collector) Name() string { return "memory" }

func (c *Collector) Collect(ctx context.Context) (collector.Result, error) {
	if err := ctx.Err(); err != nil {
		return collector.Result{}, err
	}
	stats, err := c.source.VirtualMemory(ctx)
	if err != nil {
		return collector.Result{}, fmt.Errorf("read memory statistics: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return collector.Result{}, err
	}
	if stats.Total == 0 {
		return collector.Result{}, fmt.Errorf("total memory is zero or unavailable")
	}
	if stats.Used > stats.Total || stats.Available > stats.Total || stats.Free > stats.Total {
		return collector.Result{}, fmt.Errorf("memory source returned values larger than total memory")
	}
	usagePercent := float64(stats.Used) / float64(stats.Total) * 100
	return collector.Result{
		CollectorName: c.Name(),
		CollectedAt:   time.Now().UTC(),
		Values: map[string]any{
			"memory_total_bytes":     stats.Total,
			"memory_used_bytes":      stats.Used,
			"memory_available_bytes": stats.Available,
			"memory_free_bytes":      stats.Free,
			"memory_usage_percent":   usagePercent,
		},
	}, nil
}
