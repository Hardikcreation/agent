package network

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"agnigate-thin-client/pkg/telemetry"
)

type fakeSource struct {
	interfaces   []InterfaceInfo
	counters     []Counters
	interfaceErr error
	counterErr   error
}

func (s *fakeSource) Interfaces(context.Context) ([]InterfaceInfo, error) {
	return s.interfaces, s.interfaceErr
}
func (s *fakeSource) Counters(context.Context) ([]Counters, error) {
	return s.counters, s.counterErr
}

func makeCollector(t *testing.T, source *fakeSource, times ...time.Time) (*Collector, func()) {
	t.Helper()
	index := 0
	clock := func() time.Time {
		if index >= len(times) {
			t.Fatalf("network clock requested more than %d times", len(times))
		}
		value := times[index]
		index++
		return value
	}
	collector, err := NewCollectorWithSource(source, clock)
	if err != nil {
		t.Fatalf("NewCollectorWithSource() error = %v", err)
	}
	return collector, func() {
		if index != len(times) {
			t.Errorf("network clock called %d times, want %d", index, len(times))
		}
	}
}

func networkValues(t *testing.T, resultValues map[string]any) []telemetry.NetworkInterface {
	t.Helper()
	values, ok := resultValues["network_interfaces"].([]telemetry.NetworkInterface)
	if !ok {
		t.Fatalf("network_interfaces has type %T", resultValues["network_interfaces"])
	}
	return values
}

func TestCollectorUsesBaselineAndActualElapsedTime(t *testing.T) {
	start := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	source := &fakeSource{
		interfaces: []InterfaceInfo{{Name: "eth0", IsUp: true}},
		counters:   []Counters{{Name: "eth0", BytesReceived: 100, BytesSent: 200, PacketsReceived: 3, PacketsSent: 4}},
	}
	c, finish := makeCollector(t, source, start, start.Add(5*time.Second))
	defer finish()

	first, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("first Collect() error = %v", err)
	}
	firstItem := networkValues(t, first.Values)[0]
	if first.CollectedAt.Location() != time.UTC {
		t.Fatalf("CollectedAt location = %v, want UTC", first.CollectedAt.Location())
	}
	if firstItem.ReceiveBytesPerSecond != nil || firstItem.TransmitBytesPerSecond != nil {
		t.Fatalf("first sample rates should be unavailable: %+v", firstItem)
	}

	source.counters = []Counters{{Name: "eth0", BytesReceived: 350, BytesSent: 600, PacketsReceived: 8, PacketsSent: 9}}
	second, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("second Collect() error = %v", err)
	}
	item := networkValues(t, second.Values)[0]
	if item.ReceiveBytesPerSecond == nil || *item.ReceiveBytesPerSecond != 50 {
		t.Fatalf("receive rate = %v, want 50 bytes/second", item.ReceiveBytesPerSecond)
	}
	if item.TransmitBytesPerSecond == nil || *item.TransmitBytesPerSecond != 80 {
		t.Fatalf("transmit rate = %v, want 80 bytes/second", item.TransmitBytesPerSecond)
	}
	if item.PacketsReceived != 8 || item.PacketsSent != 9 || !item.IsUp {
		t.Fatalf("counters/status = %+v", item)
	}
}

func TestCollectorHandlesCounterResetWithoutNegativeRates(t *testing.T) {
	start := time.Now().UTC()
	source := &fakeSource{
		interfaces: []InterfaceInfo{{Name: "wlan0", IsUp: true}},
		counters:   []Counters{{Name: "wlan0", BytesReceived: 1000, BytesSent: 1000}},
	}
	c, finish := makeCollector(t, source, start, start.Add(time.Second), start.Add(2500*time.Millisecond))
	defer finish()
	_, _ = c.Collect(context.Background())

	source.counters = []Counters{{Name: "wlan0", BytesReceived: 50, BytesSent: 1200}}
	reset, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	resetItem := networkValues(t, reset.Values)[0]
	if resetItem.ReceiveBytesPerSecond != nil {
		t.Fatalf("receive rate after reset = %v, want unavailable", *resetItem.ReceiveBytesPerSecond)
	}
	if resetItem.TransmitBytesPerSecond == nil || *resetItem.TransmitBytesPerSecond != 200 {
		t.Fatalf("transmit rate after receive reset = %v, want 200", resetItem.TransmitBytesPerSecond)
	}

	source.counters = []Counters{{Name: "wlan0", BytesReceived: 90, BytesSent: 1250}}
	next, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	item := networkValues(t, next.Values)[0]
	if item.ReceiveBytesPerSecond == nil || math.Abs(*item.ReceiveBytesPerSecond-40.0/1.5) > 0.0001 {
		t.Fatalf("rate after fresh baseline = %v", item.ReceiveBytesPerSecond)
	}
	if item.ReceiveBytesPerSecond != nil && *item.ReceiveBytesPerSecond < 0 {
		t.Fatalf("negative bandwidth reported: %v", *item.ReceiveBytesPerSecond)
	}
}

func TestCollectorFiltersLoopbackAndTracksInterfaceChanges(t *testing.T) {
	start := time.Now().UTC()
	source := &fakeSource{
		interfaces: []InterfaceInfo{{Name: "eth0", IsUp: true}, {Name: "lo", IsLoopback: true, IsUp: true}, {Name: "en0", IsUp: true}},
		counters: []Counters{
			{Name: "eth0", BytesReceived: 10}, {Name: "lo", BytesReceived: 100}, {Name: "en0", BytesReceived: 20},
		},
	}
	c, finish := makeCollector(t, source, start, start.Add(time.Second), start.Add(2*time.Second))
	defer finish()
	first, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	if got := networkValues(t, first.Values); len(got) != 2 || got[0].Name == "lo" || got[1].Name == "lo" {
		t.Fatalf("loopback filtering failed: %+v", got)
	}

	source.interfaces = []InterfaceInfo{{Name: "eth0", IsUp: true}, {Name: "wlan0", IsUp: true}}
	source.counters = []Counters{{Name: "eth0", BytesReceived: 20}, {Name: "wlan0", BytesReceived: 5}}
	second, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	items := networkValues(t, second.Values)
	if len(items) != 2 || items[1].Name != "wlan0" || items[1].ReceiveBytesPerSecond != nil {
		t.Fatalf("added interface should establish a baseline: %+v", items)
	}
	if len(c.previous) != 2 {
		t.Fatalf("state retained disappeared or loopback interfaces: %#v", c.previous)
	}

	source.interfaces = []InterfaceInfo{{Name: "eth0", IsUp: true}, {Name: "en0", IsUp: true}}
	source.counters = []Counters{{Name: "eth0", BytesReceived: 30}, {Name: "en0", BytesReceived: 30}}
	third, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	for _, item := range networkValues(t, third.Values) {
		if item.Name == "en0" && item.ReceiveBytesPerSecond != nil {
			t.Fatalf("reappearing interface must establish a fresh baseline: %+v", item)
		}
	}
}

func TestCollectorDownInterfaceHasNoRate(t *testing.T) {
	source := &fakeSource{
		interfaces: []InterfaceInfo{{Name: "eth0", IsUp: false}},
		counters:   []Counters{{Name: "eth0", BytesReceived: 100}},
	}
	c, finish := makeCollector(t, source, time.Now())
	defer finish()
	result, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	item := networkValues(t, result.Values)[0]
	if item.IsUp || item.ReceiveBytesPerSecond != nil || len(c.previous) != 0 {
		t.Fatalf("down interface state = %+v, baseline=%v", item, c.previous)
	}
}

func TestCollectorReturnsSourceErrorsAndHonorsCancellation(t *testing.T) {
	wantErr := errors.New("interface query failed")
	source := &fakeSource{interfaceErr: wantErr}
	c, _ := NewCollectorWithSource(source, time.Now)
	if _, err := c.Collect(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("Collect() error = %v, want source error", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Collect(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Collect() error = %v, want context.Canceled", err)
	}
}
