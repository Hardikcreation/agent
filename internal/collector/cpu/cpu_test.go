package cpu

import (
	"context"
	"errors"
	"testing"
	"time"

	"agnigate-thin-client/internal/collector"
)

type fakeSource struct {
	values   []float64
	err      error
	interval time.Duration
	called   bool
}

func (s *fakeSource) Percent(_ context.Context, interval time.Duration) ([]float64, error) {
	s.called = true
	s.interval = interval
	return s.values, s.err
}

func TestCollectorReturnsSampledUtilization(t *testing.T) {
	source := &fakeSource{values: []float64{23.5}}
	c, err := NewCollectorWithSource(source, 40*time.Millisecond)
	if err != nil {
		t.Fatalf("NewCollectorWithSource() error = %v", err)
	}
	result, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	if result.CollectorName != "cpu" || result.Values["cpu_usage_percent"] != 23.5 {
		t.Fatalf("Collect() = %+v", result)
	}
	if !source.called || source.interval != 40*time.Millisecond {
		t.Fatalf("sample interval = %v, called = %t", source.interval, source.called)
	}
	if result.CollectedAt.IsZero() {
		t.Fatal("CollectedAt is zero")
	}
}

func TestCollectorRejectsUnavailableSample(t *testing.T) {
	cases := []struct {
		name   string
		values []float64
	}{
		{name: "empty"},
		{name: "out of range", values: []float64{101}},
		{name: "negative", values: []float64{-1}},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			c, _ := NewCollectorWithSource(&fakeSource{values: tt.values}, time.Millisecond)
			if _, err := c.Collect(context.Background()); err == nil {
				t.Fatal("Collect() error = nil, want invalid sample error")
			}
		})
	}
}

func TestCollectorReturnsSourceError(t *testing.T) {
	wantErr := errors.New("source unavailable")
	c, _ := NewCollectorWithSource(&fakeSource{err: wantErr}, time.Millisecond)
	_, err := c.Collect(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Collect() error = %v, want wrapped source error", err)
	}
}

func TestCollectorHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	source := &fakeSource{values: []float64{50}}
	c, _ := NewCollectorWithSource(source, time.Millisecond)
	if _, err := c.Collect(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Collect() error = %v, want context.Canceled", err)
	}
	if source.called {
		t.Fatal("source was called after context cancellation")
	}
}

var _ collector.Collector = (*Collector)(nil)
