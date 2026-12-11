package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"agnigate-thin-client/internal/config"
	"agnigate-thin-client/internal/storage"
	ws "agnigate-thin-client/internal/transport/websocket"
)

func TestAgentWebSocketTelemetryHeartbeatAndCommands(t *testing.T) {
	t.Setenv(config.APIKeyEnvironmentVariable, "")
	incoming := make(chan ws.Message, 32)
	authenticated := make(chan struct{}, 1)
	upgrader := gws.Upgrader{}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "integration-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		select {
		case authenticated <- struct{}{}:
		default:
		}
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		for _, command := range []ws.Message{
			{Type: ws.TypeCommand, CommandID: "refresh-1", Command: "refresh_config", Payload: json.RawMessage(`{}`)},
			{Type: ws.TypeCommand, CommandID: "collect-1", Command: "collect_now", Payload: json.RawMessage(`{}`)},
		} {
			data, _ := json.Marshal(command)
			if err := connection.WriteMessage(gws.TextMessage, data); err != nil {
				return
			}
		}
		for {
			_, data, err := connection.ReadMessage()
			if err != nil {
				return
			}
			var message ws.Message
			if json.Unmarshal(data, &message) == nil {
				if message.Type == ws.TypeTelemetry && message.MessageID != "" {
					ack, _ := json.Marshal(ws.TelemetryAckMessage(message.AgentID, message.MessageID, time.Now()))
					if err := connection.WriteMessage(gws.TextMessage, ack); err != nil {
						return
					}
				}
				select {
				case incoming <- message:
				default:
				}
			}
		}
	})
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for integration server: %v", err)
	}
	server := &httptest.Server{Config: &http.Server{Handler: handler}, Listener: listener}
	server.Start()
	defer server.Close()

	serverURL := strings.Replace(server.URL, "http://", "ws://", 1) + "/ws"
	configPath := filepath.Join(t.TempDir(), "agent.json")
	configJSON := fmt.Sprintf(`{"agent_name":"integration-agent","agent_id":"integration-agent","server_url":%q,"telemetry_interval_seconds":1,"heartbeat_interval_seconds":1,"reconnect_initial_seconds":1,"reconnect_maximum_seconds":2,"log_level":"debug"}`, serverURL)
	if err := os.WriteFile(configPath, []byte(configJSON), 0o600); err != nil {
		t.Fatalf("write integration config: %v", err)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatalf("config.Load() error = %v", err)
	}
	setLegacyDestination(&cfg, "integration-secret", filepath.Join(t.TempDir(), "queue"))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	process, err := New(cfg, configPath, logger)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- process.Run(ctx) }()

	telemetryCount := 0
	heartbeatCount := 0
	commandResultCount := 0
	activeNetworkInterfaceSeen := false
	networkRateSeen := false
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for telemetryCount < 3 || heartbeatCount < 1 || commandResultCount < 2 {
		select {
		case message := <-incoming:
			switch message.Type {
			case ws.TypeTelemetry:
				telemetryCount++
				if message.Data == nil || message.Data.Hostname == "" || message.Data.Metrics["logical_cpu_count"] == nil {
					t.Errorf("telemetry payload is incomplete: %+v", message.Data)
					continue
				}
				for _, key := range []string{"cpu_usage_percent", "memory_total_bytes", "memory_used_bytes", "memory_available_bytes", "memory_free_bytes", "memory_usage_percent", "disks", "network_interfaces"} {
					if _, exists := message.Data.Metrics[key]; !exists {
						t.Errorf("telemetry metrics missing %q: %#v", key, message.Data.Metrics)
					}
				}
				if usage, ok := message.Data.Metrics["cpu_usage_percent"].(float64); !ok || usage < 0 || usage > 100 {
					t.Errorf("invalid CPU usage value: %#v", message.Data.Metrics["cpu_usage_percent"])
				}
				if interfaces, ok := message.Data.Metrics["network_interfaces"].([]any); ok {
					for _, value := range interfaces {
						item, ok := value.(map[string]any)
						if !ok {
							continue
						}
						if item["is_up"] == true {
							activeNetworkInterfaceSeen = true
						}
						if item["receive_bytes_per_second"] != nil || item["transmit_bytes_per_second"] != nil {
							networkRateSeen = true
						}
					}
				}
			case ws.TypeHeartbeat:
				heartbeatCount++
			case ws.TypeCommandResult:
				commandResultCount++
				if message.Status != "success" {
					t.Errorf("command %q status = %q, message = %q", message.CommandID, message.Status, message.Text)
				}
			}
		case <-timer.C:
			cancel()
			<-done
			t.Fatalf("timed out: telemetry=%d heartbeat=%d command_results=%d", telemetryCount, heartbeatCount, commandResultCount)
		}
	}
	if activeNetworkInterfaceSeen && !networkRateSeen {
		t.Error("network rate did not become available after repeated telemetry samples")
	}
	queueDeadline := time.Now().Add(time.Second)
	for time.Now().Before(queueDeadline) {
		queued, _, err := process.destinations[0].queue.Stats()
		if err != nil {
			t.Errorf("read acknowledged telemetry queue: %v", err)
			break
		}
		if queued == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	queued, _, err := process.destinations[0].queue.Stats()
	if err != nil || queued != 0 {
		t.Errorf("acknowledged telemetry queue has %d records, error %v", queued, err)
	}
	select {
	case <-authenticated:
	default:
		t.Error("server did not observe authenticated connection")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("agent did not shut down after cancellation")
	}
}

func TestAgentQueuesOfflineTelemetryAndDeliversAfterReconnect(t *testing.T) {
	t.Setenv(config.APIKeyEnvironmentVariable, "")
	var accepting atomic.Bool
	delivered := make(chan string, 8)
	upgrader := gws.Upgrader{}
	server := newAgentTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !accepting.Load() {
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		for {
			_, data, err := connection.ReadMessage()
			if err != nil {
				return
			}
			var message ws.Message
			if json.Unmarshal(data, &message) != nil || message.Type != ws.TypeTelemetry {
				continue
			}
			ack, _ := json.Marshal(ws.TelemetryAckMessage(message.AgentID, message.MessageID, time.Now()))
			if err := connection.WriteMessage(gws.TextMessage, ack); err != nil {
				return
			}
			select {
			case delivered <- message.MessageID:
			default:
			}
		}
	}))
	defer server.Close()

	configPath := filepath.Join(t.TempDir(), "agent.json")
	serverURL := strings.Replace(server.URL, "http://", "ws://", 1) + "/ws"
	configJSON := fmt.Sprintf(`{"agent_name":"offline-agent","agent_id":"offline-agent","server_url":%q,"telemetry_interval_seconds":60,"heartbeat_interval_seconds":60,"reconnect_initial_seconds":1,"reconnect_maximum_seconds":2,"log_level":"info"}`, serverURL)
	if err := os.WriteFile(configPath, []byte(configJSON), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatal(err)
	}
	setLegacyDestination(&cfg, "test-key", filepath.Join(t.TempDir(), "persistent-queue"))
	process, err := New(cfg, configPath, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- process.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("agent did not shut down")
		}
	}()

	var pending []storage.Record
	deadline := time.After(4 * time.Second)
	for len(pending) == 0 {
		select {
		case <-deadline:
			t.Fatal("agent did not persist telemetry while disconnected")
		default:
		}
		pending, err = process.destinations[0].queue.Pending()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) == 0 {
			time.Sleep(25 * time.Millisecond)
		}
	}
	firstID := pending[0].ID
	accepting.Store(true)
	select {
	case gotID := <-delivered:
		if gotID != firstID {
			t.Fatalf("first delivered ID = %q, want oldest queued ID %q", gotID, firstID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued telemetry was not delivered after the connection recovered")
	}
	deadline = time.After(time.Second)
	for {
		pending, err = process.destinations[0].queue.Pending()
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, record := range pending {
			if record.ID == firstID {
				found = true
			}
		}
		if !found {
			break
		}
		select {
		case <-deadline:
			t.Fatal("matching acknowledgement did not remove the queued record")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestAgentRetainsTelemetryWhenConnectionDropsBeforeAcknowledgement(t *testing.T) {
	t.Setenv(config.APIKeyEnvironmentVariable, "")
	var connectionNumber atomic.Int32
	firstMessage := make(chan string, 1)
	deliveredAfterReconnect := make(chan string, 1)
	upgrader := gws.Upgrader{}
	server := newAgentTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		attempt := connectionNumber.Add(1)
		for {
			_, data, err := connection.ReadMessage()
			if err != nil {
				return
			}
			var message ws.Message
			if json.Unmarshal(data, &message) != nil || message.Type != ws.TypeTelemetry {
				continue
			}
			if attempt == 1 {
				firstMessage <- message.MessageID
				return // Simulate loss before the server acknowledges the record.
			}
			ack, _ := json.Marshal(ws.TelemetryAckMessage(message.AgentID, message.MessageID, time.Now()))
			if err := connection.WriteMessage(gws.TextMessage, ack); err != nil {
				return
			}
			deliveredAfterReconnect <- message.MessageID
		}
	}))
	defer server.Close()

	configPath := filepath.Join(t.TempDir(), "agent.json")
	serverURL := strings.Replace(server.URL, "http://", "ws://", 1) + "/ws"
	configJSON := fmt.Sprintf(`{"agent_name":"loss-agent","agent_id":"loss-agent","server_url":%q,"telemetry_interval_seconds":60,"heartbeat_interval_seconds":60,"reconnect_initial_seconds":1,"reconnect_maximum_seconds":2,"log_level":"info"}`, serverURL)
	if err := os.WriteFile(configPath, []byte(configJSON), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatal(err)
	}
	setLegacyDestination(&cfg, "test-key", filepath.Join(t.TempDir(), "queue"))
	process, err := New(cfg, configPath, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- process.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("agent did not shut down")
		}
	}()

	var firstID string
	select {
	case firstID = <-firstMessage:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not receive first telemetry message")
	}
	pending, err := process.destinations[0].queue.Pending()
	if err != nil || len(pending) != 1 || pending[0].ID != firstID {
		t.Fatalf("telemetry was not retained after connection loss: pending=%+v error=%v", pending, err)
	}
	select {
	case retriedID := <-deliveredAfterReconnect:
		if retriedID != firstID {
			t.Fatalf("retried message ID = %q, want %q", retriedID, firstID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("agent did not retry telemetry after reconnecting")
	}
	deadline := time.After(time.Second)
	for {
		pending, err = process.destinations[0].queue.Pending()
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) == 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("valid acknowledgement did not remove retried message: %+v", pending)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func newAgentTestServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for agent test server: %v", err)
	}
	server := &httptest.Server{Config: &http.Server{Handler: handler}, Listener: listener}
	server.Start()
	return server
}

// setLegacyDestination overrides the single destination that a legacy
// configuration produces with test credentials and an isolated queue.
func setLegacyDestination(cfg *config.Config, apiKey, queueDirectory string) {
	cfg.APIKey = apiKey
	cfg.QueueDirectory = queueDirectory
	if len(cfg.Destinations) != 1 {
		panic("legacy configuration must produce exactly one destination")
	}
	cfg.Destinations[0].APIKey = apiKey
	cfg.Destinations[0].QueueDirectory = queueDirectory
}

// queueOf returns the persistent queue of the named destination.
func queueOf(t *testing.T, process *Agent, name string) *storage.Queue {
	t.Helper()
	for _, destination := range process.destinations {
		if destination.name == name {
			return destination.queue
		}
	}
	t.Fatalf("destination %q not found", name)
	return nil
}

// TestAgentDualDestinationDeliverySamePayload verifies that the same telemetry
// is delivered independently to both configured destinations.
func TestAgentDualDestinationDeliverySamePayload(t *testing.T) {
	t.Setenv(config.APIKeyEnvironmentVariable, "")
	localDelivered := make(chan string, 8)
	cloudDelivered := make(chan string, 8)
	upgrader := gws.Upgrader{}
	makeHandler := func(delivered chan<- string, apiKey string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-API-Key") != apiKey {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			connection, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer connection.Close()
			for {
				_, data, err := connection.ReadMessage()
				if err != nil {
					return
				}
				var message ws.Message
				if json.Unmarshal(data, &message) != nil || message.Type != ws.TypeTelemetry {
					continue
				}
				ack, _ := json.Marshal(ws.TelemetryAckMessage(message.AgentID, message.MessageID, time.Now()))
				if err := connection.WriteMessage(gws.TextMessage, ack); err != nil {
					return
				}
				select {
				case delivered <- message.MessageID:
				default:
				}
			}
		})
	}
	localServer := newAgentTestServer(t, makeHandler(localDelivered, "local-key"))
	defer localServer.Close()
	cloudServer := newAgentTestServer(t, makeHandler(cloudDelivered, "cloud-key"))
	defer cloudServer.Close()

	configPath := filepath.Join(t.TempDir(), "agent.json")
	localURL := strings.Replace(localServer.URL, "http://", "ws://", 1) + "/ws"
	cloudURL := strings.Replace(cloudServer.URL, "http://", "ws://", 1) + "/ws"
	configJSON := fmt.Sprintf(`{
		"agent_name":"dual-agent","agent_id":"dual-agent",
		"telemetry_interval_seconds":60,"heartbeat_interval_seconds":60,
		"reconnect_initial_seconds":1,"reconnect_maximum_seconds":2,"log_level":"info",
		"destinations":[
			{"name":"local_nms","server_url":%q,"api_key":"local-key"},
			{"name":"cloud_nms","server_url":%q,"api_key":"cloud-key"}
		]
	}`, localURL, cloudURL)
	if err := os.WriteFile(configPath, []byte(configJSON), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg.QueueDirectory = t.TempDir()
	cfg.Destinations[0].QueueDirectory = filepath.Join(cfg.QueueDirectory, "local_nms")
	cfg.Destinations[1].QueueDirectory = filepath.Join(cfg.QueueDirectory, "cloud_nms")
	process, err := New(cfg, configPath, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- process.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("agent did not shut down")
		}
	}()

	select {
	case <-process.collectNow:
	case <-time.After(100 * time.Millisecond):
	}
	process.collectNow <- struct{}{}

	var localID, cloudID string
	select {
	case localID = <-localDelivered:
	case <-time.After(5 * time.Second):
		t.Fatal("local NMS did not receive telemetry")
	}
	select {
	case cloudID = <-cloudDelivered:
	case <-time.After(5 * time.Second):
		t.Fatal("cloud NMS did not receive telemetry")
	}
	if localID != cloudID {
		t.Fatalf("delivered message IDs differ: local=%q cloud=%q", localID, cloudID)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		localPending, _ := queueOf(t, process, "local_nms").Pending()
		cloudPending, _ := queueOf(t, process, "cloud_nms").Pending()
		if len(localPending) == 0 && len(cloudPending) == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	localPending, _ := queueOf(t, process, "local_nms").Pending()
	cloudPending, _ := queueOf(t, process, "cloud_nms").Pending()
	if len(localPending) != 0 {
		t.Errorf("local queue has %d pending, want 0", len(localPending))
	}
	if len(cloudPending) != 0 {
		t.Errorf("cloud queue has %d pending, want 0", len(cloudPending))
	}
}

// TestAgentDualDestinationIndependentFailure verifies that one destination's
// failure does not block the other destination's delivery.
func TestAgentDualDestinationIndependentFailure(t *testing.T) {
	t.Setenv(config.APIKeyEnvironmentVariable, "")
	var cloudAccepting atomic.Bool
	cloudDelivered := make(chan string, 8)
	upgrader := gws.Upgrader{}
	localHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	cloudHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !cloudAccepting.Load() {
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		for {
			_, data, err := connection.ReadMessage()
			if err != nil {
				return
			}
			var message ws.Message
			if json.Unmarshal(data, &message) != nil || message.Type != ws.TypeTelemetry {
				continue
			}
			ack, _ := json.Marshal(ws.TelemetryAckMessage(message.AgentID, message.MessageID, time.Now()))
			if err := connection.WriteMessage(gws.TextMessage, ack); err != nil {
				return
			}
			select {
			case cloudDelivered <- message.MessageID:
			default:
			}
		}
	})
	localServer := newAgentTestServer(t, localHandler)
	defer localServer.Close()
	cloudServer := newAgentTestServer(t, cloudHandler)
	defer cloudServer.Close()

	configPath := filepath.Join(t.TempDir(), "agent.json")
	localURL := strings.Replace(localServer.URL, "http://", "ws://", 1) + "/ws"
	cloudURL := strings.Replace(cloudServer.URL, "http://", "ws://", 1) + "/ws"
	configJSON := fmt.Sprintf(`{
		"agent_name":"dual-agent","agent_id":"dual-agent",
		"telemetry_interval_seconds":60,"heartbeat_interval_seconds":60,
		"reconnect_initial_seconds":1,"reconnect_maximum_seconds":2,"log_level":"info",
		"destinations":[
			{"name":"local_nms","server_url":%q,"api_key":"local-key"},
			{"name":"cloud_nms","server_url":%q,"api_key":"cloud-key"}
		]
	}`, localURL, cloudURL)
	if err := os.WriteFile(configPath, []byte(configJSON), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg.QueueDirectory = t.TempDir()
	cfg.Destinations[0].QueueDirectory = filepath.Join(cfg.QueueDirectory, "local_nms")
	cfg.Destinations[1].QueueDirectory = filepath.Join(cfg.QueueDirectory, "cloud_nms")
	process, err := New(cfg, configPath, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- process.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("agent did not shut down")
		}
	}()

	select {
	case <-process.collectNow:
	case <-time.After(100 * time.Millisecond):
	}
	process.collectNow <- struct{}{}

	time.Sleep(2 * time.Second)
	cloudAccepting.Store(true)
	select {
	case cloudID := <-cloudDelivered:
		t.Logf("cloud NMS received telemetry %s", cloudID)
	case <-time.After(5 * time.Second):
		t.Fatal("cloud NMS did not receive telemetry after recovery")
	}
	deadline := time.Now().Add(2 * time.Second)
	var cloudPending []storage.Record
	for time.Now().Before(deadline) {
		cloudPending, _ = queueOf(t, process, "cloud_nms").Pending()
		if len(cloudPending) == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cloudPending, _ = queueOf(t, process, "cloud_nms").Pending()
	if len(cloudPending) != 0 {
		t.Errorf("cloud queue has %d pending after ack, want 0", len(cloudPending))
	}
	localPending, _ := queueOf(t, process, "local_nms").Pending()
	if len(localPending) == 0 {
		t.Error("local queue has 0 pending, want at least one (server unavailable)")
	}
}

// TestAgentDualDestinationIndependentQueues verifies that an acknowledgement
// from one destination does not remove records from another destination's queue.
func TestAgentDualDestinationIndependentQueues(t *testing.T) {
	t.Setenv(config.APIKeyEnvironmentVariable, "")
	var localAcknowledging, cloudAcknowledging atomic.Bool
	upgrader := gws.Upgrader{}
	makeHandler := func(acknowledging *atomic.Bool) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			connection, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer connection.Close()
			for {
				_, data, err := connection.ReadMessage()
				if err != nil {
					return
				}
				var message ws.Message
				if json.Unmarshal(data, &message) != nil || message.Type != ws.TypeTelemetry {
					continue
				}
				if acknowledging.Load() {
					ack, _ := json.Marshal(ws.TelemetryAckMessage(message.AgentID, message.MessageID, time.Now()))
					if err := connection.WriteMessage(gws.TextMessage, ack); err != nil {
						return
					}
				}
			}
		})
	}
	localServer := newAgentTestServer(t, makeHandler(&localAcknowledging))
	defer localServer.Close()
	cloudServer := newAgentTestServer(t, makeHandler(&cloudAcknowledging))
	defer cloudServer.Close()

	configPath := filepath.Join(t.TempDir(), "agent.json")
	localURL := strings.Replace(localServer.URL, "http://", "ws://", 1) + "/ws"
	cloudURL := strings.Replace(cloudServer.URL, "http://", "ws://", 1) + "/ws"
	configJSON := fmt.Sprintf(`{
		"agent_name":"dual-agent","agent_id":"dual-agent",
		"telemetry_interval_seconds":60,"heartbeat_interval_seconds":60,
		"reconnect_initial_seconds":1,"reconnect_maximum_seconds":2,"log_level":"info",
		"destinations":[
			{"name":"local_nms","server_url":%q,"api_key":"local-key"},
			{"name":"cloud_nms","server_url":%q,"api_key":"cloud-key"}
		]
	}`, localURL, cloudURL)
	if err := os.WriteFile(configPath, []byte(configJSON), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg.QueueDirectory = t.TempDir()
	cfg.Destinations[0].QueueDirectory = filepath.Join(cfg.QueueDirectory, "local_nms")
	cfg.Destinations[1].QueueDirectory = filepath.Join(cfg.QueueDirectory, "cloud_nms")
	process, err := New(cfg, configPath, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- process.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run() error = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("agent did not shut down")
		}
	}()

	select {
	case <-process.collectNow:
	case <-time.After(100 * time.Millisecond):
	}
	process.collectNow <- struct{}{}
	time.Sleep(500 * time.Millisecond)

	localAcknowledging.Store(true)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		localPending, _ := queueOf(t, process, "local_nms").Pending()
		if len(localPending) == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	localPending, _ := queueOf(t, process, "local_nms").Pending()
	cloudPending, _ := queueOf(t, process, "cloud_nms").Pending()
	if len(localPending) != 0 {
		t.Errorf("local queue has %d pending after ack, want 0", len(localPending))
	}
	if len(cloudPending) == 0 {
		t.Error("cloud queue has 0 pending, want at least one (acknowledgement disabled)")
	}

	cloudAcknowledging.Store(true)
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cloudPending, _ = queueOf(t, process, "cloud_nms").Pending()
		if len(cloudPending) == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cloudPending, _ = queueOf(t, process, "cloud_nms").Pending()
	if len(cloudPending) != 0 {
		t.Errorf("cloud queue has %d pending after ack, want 0", len(cloudPending))
	}
}
