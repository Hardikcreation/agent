package agent

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"agnigate-thin-client/internal/collector"
	"agnigate-thin-client/internal/config"
	"agnigate-thin-client/internal/storage"
	ws "agnigate-thin-client/internal/transport/websocket"
)

type testCollector struct {
	result collector.Result
	err    error
}

func (c testCollector) Name() string { return c.result.CollectorName }
func (c testCollector) Collect(context.Context) (collector.Result, error) {
	return c.result, c.err
}

func TestCollectSnapshotNormalizesSystemResult(t *testing.T) {
	collectedAt := time.Now().UTC()
	systemCollector := testCollector{result: collector.Result{
		CollectorName: "system",
		CollectedAt:   collectedAt,
		Values: map[string]any{
			"hostname": "host-1", "operating_system": "linux", "architecture": "amd64", "logical_cpu_count": 4,
		},
	}}

	snapshot, err := CollectSnapshot(context.Background(), "agent-1", []collector.Collector{systemCollector})
	if err != nil {
		t.Fatalf("CollectSnapshot() error = %v", err)
	}
	if snapshot.DeviceID != "agent-1" || snapshot.Hostname != "host-1" || snapshot.OperatingSystem != "linux" || snapshot.Architecture != "amd64" {
		t.Fatalf("snapshot identity = %+v", snapshot)
	}
	if snapshot.Metrics["logical_cpu_count"] != 4 || !snapshot.CollectedAt.Equal(collectedAt) {
		t.Fatalf("snapshot metrics/timestamp = %+v", snapshot)
	}
}

func TestCollectSnapshotReturnsCollectorErrors(t *testing.T) {
	wantErr := errors.New("collection failed")
	_, err := CollectSnapshot(context.Background(), "agent-1", []collector.Collector{
		testCollector{result: collector.Result{CollectorName: "test"}, err: wantErr},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("CollectSnapshot() error = %v, want wrapped collection error", err)
	}
}

func TestCollectSnapshotKeepsSuccessfulMetricsWhenAnotherCollectorFails(t *testing.T) {
	collectedAt := time.Now().UTC()
	systemCollector := testCollector{result: collector.Result{
		CollectorName: "system",
		CollectedAt:   collectedAt,
		Values: map[string]any{
			"hostname": "host-1", "operating_system": "linux", "architecture": "amd64", "logical_cpu_count": 4,
		},
	}}
	collectorError := errors.New("sensitive host detail")
	failedCPU := testCollector{
		result: collector.Result{CollectorName: "cpu", Values: map[string]any{"cpu_usage_percent": 12.5}},
		err:    collectorError,
	}
	memoryCollector := testCollector{result: collector.Result{
		CollectorName: "memory", Values: map[string]any{"memory_total_bytes": uint64(1024)},
	}}

	snapshot, err := CollectSnapshot(context.Background(), "agent-1", []collector.Collector{systemCollector, failedCPU, memoryCollector})
	if !errors.Is(err, collectorError) {
		t.Fatalf("CollectSnapshot() error = %v, want collector error", err)
	}
	if snapshot.Metrics["cpu_usage_percent"] != 12.5 || snapshot.Metrics["memory_total_bytes"] != uint64(1024) {
		t.Fatalf("successful metric results were lost: %#v", snapshot.Metrics)
	}
	if strings.Contains(err.Error(), "sensitive host detail") {
		t.Fatalf("error display exposed source details: %v", err)
	}
}

func TestCollectionWarningsAreDeduplicatedUntilRecovery(t *testing.T) {
	var output bytes.Buffer
	a := &Agent{logger: slog.New(slog.NewTextHandler(&output, nil))}
	diskFailure := collector.Failure{CollectorName: "disk", Cause: errors.New("/private/mount: permission denied")}

	a.logCollectionStatus(diskFailure)
	a.logCollectionStatus(diskFailure)
	if got := strings.Count(output.String(), "telemetry collection completed with failures"); got != 1 {
		t.Fatalf("warning count = %d, want one for repeated failure", got)
	}
	if strings.Contains(output.String(), "/private/mount") {
		t.Fatalf("warning exposed mount details: %s", output.String())
	}

	a.logCollectionStatus(nil)
	a.logCollectionStatus(diskFailure)
	if got := strings.Count(output.String(), "telemetry collection completed with failures"); got != 2 {
		t.Fatalf("warning count after recovery = %d, want a new warning", got)
	}
	if got := strings.Count(output.String(), "telemetry collectors recovered"); got != 1 {
		t.Fatalf("recovery count = %d, want one recovery message", got)
	}
}

func TestTelemetryAcknowledgementValidationPreservesQueueUntilAccepted(t *testing.T) {
	tests := []struct {
		name      string
		inFlight  string
		ack       ws.TelemetryAck
		wantError bool
	}{
		{name: "rejected status", inFlight: "message-1", ack: ws.TelemetryAck{Type: ws.TypeTelemetryAck, AgentID: "agent-1", MessageID: "message-1", Status: "rejected"}, wantError: true},
		{name: "wrong agent", inFlight: "message-1", ack: ws.TelemetryAck{Type: ws.TypeTelemetryAck, AgentID: "other-agent", MessageID: "message-1", Status: "accepted"}, wantError: true},
		{name: "unknown ID", inFlight: "unknown", ack: ws.TelemetryAck{Type: ws.TypeTelemetryAck, AgentID: "agent-1", MessageID: "unknown", Status: "accepted"}},
		{name: "missing ID", inFlight: "message-1", ack: ws.TelemetryAck{Type: ws.TypeTelemetryAck, AgentID: "agent-1", Status: "accepted"}, wantError: true},
		{name: "missing status", inFlight: "message-1", ack: ws.TelemetryAck{Type: ws.TypeTelemetryAck, AgentID: "agent-1", MessageID: "message-1"}, wantError: true},
		{name: "wrong type", inFlight: "message-1", ack: ws.TelemetryAck{Type: ws.TypeHeartbeat, AgentID: "agent-1", MessageID: "message-1", Status: "accepted"}, wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			a := newAckTestAgent(t, "message-1")
			dest := a.destinations[0]
			removed, err := dest.acknowledgeTelemetry(test.inFlight, test.ack)
			if test.wantError && err == nil {
				t.Fatal("acknowledgeTelemetry() error = nil, want validation error")
			}
			if !test.wantError && err != nil {
				t.Fatalf("acknowledgeTelemetry() error = %v", err)
			}
			if removed {
				t.Fatal("invalid or unknown acknowledgement removed a record")
			}
			pending, err := dest.queue.Pending()
			if err != nil || len(pending) != 1 || pending[0].ID != "message-1" {
				t.Fatalf("pending queue = %#v, error %v; queued telemetry must remain", pending, err)
			}
		})
	}
}

func TestTelemetryAcknowledgementDeletesOnlyMatchingMessageAndDuplicateIsSafe(t *testing.T) {
	a := newAckTestAgent(t, "message-1", "message-2")
	dest := a.destinations[0]
	first := ws.TelemetryAck{Type: ws.TypeTelemetryAck, AgentID: "agent-1", MessageID: "message-1", Status: "accepted"}
	removed, err := dest.acknowledgeTelemetry("message-1", first)
	if err != nil || !removed {
		t.Fatalf("valid acknowledgement = removed %v, error %v", removed, err)
	}
	// A repeated ACK for the first record must not remove the next in-flight record.
	removed, err = dest.acknowledgeTelemetry("message-2", first)
	if err != nil || removed {
		t.Fatalf("duplicate acknowledgement = removed %v, error %v", removed, err)
	}
	pending, err := dest.queue.Pending()
	if err != nil || len(pending) != 1 || pending[0].ID != "message-2" {
		t.Fatalf("pending after duplicate ACK = %#v, error %v", pending, err)
	}
	second := ws.TelemetryAck{Type: ws.TypeTelemetryAck, AgentID: "agent-1", MessageID: "message-2", Status: "accepted"}
	removed, err = dest.acknowledgeTelemetry("message-2", second)
	if err != nil || !removed {
		t.Fatalf("second valid acknowledgement = removed %v, error %v", removed, err)
	}
	pending, err = dest.queue.Pending()
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending after accepted ACKs = %#v, error %v", pending, err)
	}
}

func newAckTestAgent(t *testing.T, messageIDs ...string) *Agent {
	t.Helper()
	queue, err := storage.Open(t.TempDir(), storage.Limits{MaximumBytes: 1 << 20, MaximumRecords: 10, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range messageIDs {
		if _, err := queue.Enqueue(id, time.Now(), []byte(`{"queued":true}`)); err != nil {
			t.Fatal(err)
		}
	}
	dest := &destination{
		agentID: "agent-1",
		queue:   queue,
		logger:  slog.New(slog.NewTextHandler(new(strings.Builder), nil)),
	}
	return &Agent{
		config:       config.Config{AgentID: "agent-1"},
		destinations: []*destination{dest},
	}
}
