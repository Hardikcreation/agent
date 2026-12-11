// Package network collects per-interface counters and measured byte rates.
package network

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	gopsnet "github.com/shirou/gopsutil/v4/net"

	"agnigate-thin-client/internal/collector"
	"agnigate-thin-client/pkg/telemetry"
)

type InterfaceInfo struct {
	Name       string
	IsLoopback bool
	IsUp       bool
}

type Counters struct {
	Name            string
	BytesReceived   uint64
	BytesSent       uint64
	PacketsReceived uint64
	PacketsSent     uint64
}

// Source provides interface flags and cumulative counters.
type Source interface {
	Interfaces(context.Context) ([]InterfaceInfo, error)
	Counters(context.Context) ([]Counters, error)
}

type systemSource struct{}

func (systemSource) Interfaces(ctx context.Context) ([]InterfaceInfo, error) {
	interfaces, err := gopsnet.InterfacesWithContext(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]InterfaceInfo, 0, len(interfaces))
	for _, current := range interfaces {
		info := InterfaceInfo{Name: current.Name}
		for _, flag := range current.Flags {
			switch strings.ToLower(flag) {
			case "loopback":
				info.IsLoopback = true
			case "up":
				info.IsUp = true
			}
		}
		result = append(result, info)
	}
	return result, nil
}

func (systemSource) Counters(ctx context.Context) ([]Counters, error) {
	values, err := gopsnet.IOCountersWithContext(ctx, true)
	if err != nil {
		return nil, err
	}
	result := make([]Counters, 0, len(values))
	for _, current := range values {
		result = append(result, Counters{
			Name: current.Name, BytesReceived: current.BytesRecv, BytesSent: current.BytesSent,
			PacketsReceived: current.PacketsRecv, PacketsSent: current.PacketsSent,
		})
	}
	return result, nil
}

type previousSample struct {
	bytesReceived uint64
	bytesSent     uint64
	sampledAt     time.Time
}

// Collector reports current counters. Loopback interfaces are excluded; rates
// are null until a second valid, up-interface sample has been collected.
type Collector struct {
	source   Source
	now      func() time.Time
	mu       sync.Mutex
	previous map[string]previousSample
}

func NewCollector() *Collector {
	return &Collector{source: systemSource{}, now: time.Now, previous: make(map[string]previousSample)}
}

// NewCollectorWithSource provides deterministic sources and clock behavior in tests.
func NewCollectorWithSource(source Source, now func() time.Time) (*Collector, error) {
	if source == nil {
		return nil, fmt.Errorf("network source must not be nil")
	}
	if now == nil {
		return nil, fmt.Errorf("network clock must not be nil")
	}
	return &Collector{source: source, now: now, previous: make(map[string]previousSample)}, nil
}

func (*Collector) Name() string { return "network" }

func (c *Collector) Collect(ctx context.Context) (collector.Result, error) {
	if err := ctx.Err(); err != nil {
		return collector.Result{}, err
	}
	// Serialize sampling so concurrent on-demand and scheduled collections
	// cannot update the per-interface baselines out of order.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.previous == nil {
		c.previous = make(map[string]previousSample)
	}
	interfaces, err := c.source.Interfaces(ctx)
	if err != nil {
		return collector.Result{}, fmt.Errorf("enumerate network interfaces: %w", err)
	}
	counters, err := c.source.Counters(ctx)
	if err != nil {
		return collector.Result{}, fmt.Errorf("read network counters: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return collector.Result{}, err
	}

	interfaceByName := make(map[string]InterfaceInfo, len(interfaces))
	for _, current := range interfaces {
		if current.Name != "" && !current.IsLoopback {
			interfaceByName[current.Name] = current
		}
	}
	sampledAt := c.now()

	nextPrevious := make(map[string]previousSample, len(interfaceByName))
	seen := make(map[string]struct{}, len(counters))
	result := make([]telemetry.NetworkInterface, 0, len(interfaceByName))
	for _, current := range counters {
		if current.Name == "" {
			continue
		}
		info, exists := interfaceByName[current.Name]
		if !exists {
			continue
		}
		if _, exists := seen[current.Name]; exists {
			continue
		}
		seen[current.Name] = struct{}{}

		item := telemetry.NetworkInterface{
			Name: current.Name, IsUp: info.IsUp,
			BytesReceived: current.BytesReceived, BytesSent: current.BytesSent,
			PacketsReceived: current.PacketsReceived, PacketsSent: current.PacketsSent,
		}
		if info.IsUp {
			if previous, exists := c.previous[current.Name]; exists {
				elapsed := sampledAt.Sub(previous.sampledAt)
				if elapsed > 0 {
					item.ReceiveBytesPerSecond = calculateRate(current.BytesReceived, previous.bytesReceived, elapsed)
					item.TransmitBytesPerSecond = calculateRate(current.BytesSent, previous.bytesSent, elapsed)
				}
			}
			nextPrevious[current.Name] = previousSample{
				bytesReceived: current.BytesReceived, bytesSent: current.BytesSent, sampledAt: sampledAt,
			}
		}
		result = append(result, item)
	}
	// Replacing the state also removes disappeared, loopback, and down interfaces.
	c.previous = nextPrevious
	return collector.Result{
		CollectorName: c.Name(), CollectedAt: sampledAt.UTC(),
		Values: map[string]any{"network_interfaces": result},
	}, nil
}

func calculateRate(current, previous uint64, elapsed time.Duration) *float64 {
	if current < previous || elapsed <= 0 {
		return nil
	}
	rate := float64(current-previous) / elapsed.Seconds()
	if rate < 0 {
		return nil
	}
	return &rate
}
