package memory

import (
	"context"
	"errors"
	"testing"
)

type fakeSource struct {
	stats Stats
	err   error
}

func (s fakeSource) VirtualMemory(context.Context) (Stats, error) { return s.stats, s.err }

func TestCollectorReturnsMemoryValuesAndPercentage(t *testing.T) {
	c, _ := NewCollectorWithSource(fakeSource{stats: Stats{Total: 1000, Used: 400, Available: 600, Free: 200}})
	result, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	if result.Values["memory_total_bytes"] != uint64(1000) || result.Values["memory_used_bytes"] != uint64(400) {
		t.Fatalf("memory byte values = %#v", result.Values)
	}
	if result.Values["memory_available_bytes"] != uint64(600) || result.Values["memory_free_bytes"] != uint64(200) {
		t.Fatalf("available/free byte values = %#v", result.Values)
	}
	if result.Values["memory_usage_percent"] != 40.0 {
		t.Fatalf("usage percent = %v, want 40", result.Values["memory_usage_percent"])
	}
	if result.CollectedAt.IsZero() {
		t.Fatal("CollectedAt is zero")
	}
}

func TestCollectorRejectsZeroOrInvalidTotal(t *testing.T) {
	for _, stats := range []Stats{
		{},
		{Total: 100, Used: 101},
		{Total: 100, Available: 101},
		{Total: 100, Free: 101},
	} {
		c, _ := NewCollectorWithSource(fakeSource{stats: stats})
		if _, err := c.Collect(context.Background()); err == nil {
			t.Errorf("Collect(%+v) error = nil, want invalid memory error", stats)
		}
	}
}

func TestCollectorReturnsSourceError(t *testing.T) {
	wantErr := errors.New("memory source unavailable")
	c, _ := NewCollectorWithSource(fakeSource{err: wantErr})
	_, err := c.Collect(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Collect() error = %v, want wrapped source error", err)
	}
}

func TestCollectorHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c, _ := NewCollectorWithSource(fakeSource{stats: Stats{Total: 100}})
	if _, err := c.Collect(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Collect() error = %v, want context.Canceled", err)
	}
}
