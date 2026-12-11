package system

import (
	"context"
	"os"
	"runtime"
	"testing"
	"time"
)

func TestCollectorName(t *testing.T) {
	if got := (Collector{}).Name(); got != "system" {
		t.Fatalf("Name() = %q, want %q", got, "system")
	}
}

func TestCollectReturnsSystemInformation(t *testing.T) {
	before := time.Now()
	result, err := (Collector{}).Collect(context.Background())
	after := time.Now()
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	if result.CollectorName != "system" {
		t.Errorf("CollectorName = %q, want %q", result.CollectorName, "system")
	}
	if got := result.Values["hostname"]; got == "" {
		t.Error("hostname is empty")
	} else if want, err := os.Hostname(); err != nil {
		t.Errorf("os.Hostname() error = %v", err)
	} else if got != want {
		t.Errorf("hostname = %v, want %q", got, want)
	}
	if got := result.Values["operating_system"]; got != runtime.GOOS {
		t.Errorf("operating_system = %v, want %q", got, runtime.GOOS)
	}
	if got := result.Values["architecture"]; got != runtime.GOARCH {
		t.Errorf("architecture = %v, want %q", got, runtime.GOARCH)
	}
	if got := result.Values["logical_cpu_count"]; got != runtime.NumCPU() {
		t.Errorf("logical_cpu_count = %v, want %d", got, runtime.NumCPU())
	}
	if result.CollectedAt.IsZero() || result.CollectedAt.Before(before) || result.CollectedAt.After(after) {
		t.Errorf("CollectedAt = %v, want timestamp between %v and %v", result.CollectedAt, before, after)
	}
}

func TestCollectReturnsErrorWhenContextIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	result, err := (Collector{}).Collect(ctx)
	if err == nil {
		t.Fatal("Collect() error = nil, want context cancellation error")
	}
	if result.CollectorName != "" || result.Values != nil {
		t.Errorf("Collect() result = %+v, want empty result on cancellation", result)
	}
}
