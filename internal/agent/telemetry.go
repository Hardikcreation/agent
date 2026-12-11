package agent

import (
	"context"
	"errors"
	"fmt"
	"time"

	"agnigate-thin-client/internal/collector"
	"agnigate-thin-client/pkg/telemetry"
)

// CollectSnapshot gathers results from each registered collector and combines them.
func CollectSnapshot(ctx context.Context, agentID string, collectors []collector.Collector) (telemetry.Snapshot, error) {
	snapshot := telemetry.Snapshot{
		DeviceID: agentID,
		Metrics:  make(map[string]any),
	}
	var failures []error
	for _, current := range collectors {
		if err := ctx.Err(); err != nil {
			failures = append(failures, err)
			break
		}
		result, err := current.Collect(ctx)
		for key, value := range result.Values {
			switch key {
			case "hostname":
				snapshot.Hostname, _ = value.(string)
			case "operating_system":
				snapshot.OperatingSystem, _ = value.(string)
			case "architecture":
				snapshot.Architecture, _ = value.(string)
			default:
				snapshot.Metrics[key] = value
			}
		}
		if result.CollectedAt.After(snapshot.CollectedAt) {
			snapshot.CollectedAt = result.CollectedAt
		}
		if err != nil {
			failures = append(failures, collector.Failure{CollectorName: current.Name(), Cause: err})
		}
	}
	if snapshot.Hostname == "" || snapshot.OperatingSystem == "" || snapshot.Architecture == "" {
		failures = append(failures, fmt.Errorf("system identity fields are incomplete"))
	}
	if snapshot.CollectedAt.IsZero() {
		snapshot.CollectedAt = time.Now().UTC()
	}
	return snapshot, errors.Join(failures...)
}
