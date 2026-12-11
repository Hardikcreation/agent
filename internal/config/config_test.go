package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, contents string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "agent.json")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write test configuration: %v", err)
	}
	return path
}

func TestLoadValidConfiguration(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "")
	path := writeConfig(t, `{"agent_name":"test-agent","monitoring_interval_seconds":15,"log_level":"debug"}`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.AgentName != "test-agent" || cfg.MonitoringIntervalSeconds != 15 || cfg.LogLevel != "debug" {
		t.Fatalf("Load() = %+v, want test configuration values", cfg)
	}
	if cfg.AgentID != "test-agent" || cfg.TelemetryIntervalSeconds != 15 || cfg.HeartbeatIntervalSeconds != 15 {
		t.Fatalf("Load() defaults/compatibility fields = %+v", cfg)
	}
	if cfg.ServerURL != "ws://localhost:8080/ws" {
		t.Fatalf("ServerURL = %q, want local WebSocket default", cfg.ServerURL)
	}
}

func TestLoadAPIKeyFromEnvironment(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "test-secret")
	path := writeConfig(t, `{"agent_name":"test-agent","telemetry_interval_seconds":30,"log_level":"info"}`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.APIKey != "test-secret" {
		t.Fatalf("APIKey = %q, want environment value", cfg.APIKey)
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "missing.json"))
	if err == nil || !strings.Contains(err.Error(), "open configuration file") {
		t.Fatalf("Load() error = %v, want missing-file error", err)
	}
}

func TestLoadInvalidJSON(t *testing.T) {
	path := writeConfig(t, `{"agent_name":`)
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "decode configuration file") {
		t.Fatalf("Load() error = %v, want JSON decode error", err)
	}
}

func TestLoadRejectsInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		json    string
		wantErr string
	}{
		{
			name:    "empty agent name",
			json:    `{"agent_name":"  ","monitoring_interval_seconds":15,"log_level":"info"}`,
			wantErr: "agent_name must not be empty",
		},
		{
			name:    "invalid monitoring interval",
			json:    `{"agent_name":"test-agent","monitoring_interval_seconds":0,"log_level":"info"}`,
			wantErr: "monitoring_interval_seconds must be greater than zero",
		},
		{
			name:    "invalid log level",
			json:    `{"agent_name":"test-agent","monitoring_interval_seconds":15,"log_level":"verbose"}`,
			wantErr: "log_level must be one of debug, info, warn, or error",
		},
		{
			name:    "invalid telemetry queue limits",
			json:    `{"agent_name":"test-agent","monitoring_interval_seconds":15,"log_level":"info","queue_directory":"/tmp/queue","queue_maximum_records":0}`,
			wantErr: "queue limits and retention must be greater than zero",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeConfig(t, tt.json)
			if _, err := Load(path); err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Load() error = %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestLoadDualDestinationConfiguration(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "")
	t.Setenv("AGNI_GATE_API_KEY_LOCAL_NMS", "local-secret")
	t.Setenv("AGNI_GATE_API_KEY_CLOUD_NMS", "cloud-secret")
	path := writeConfig(t, `{
		"agent_name":"test-agent","monitoring_interval_seconds":30,"log_level":"info",
		"destinations":[
			{"name":"local_nms","server_url":"ws://127.0.0.1:8080/ws"},
			{"name":"cloud_nms","server_url":"wss://cloud.example.com/ws","enabled":true}
		]
	}`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if len(cfg.Destinations) != 2 {
		t.Fatalf("Destinations count = %d, want 2", len(cfg.Destinations))
	}
	local := cfg.Destinations[0]
	if local.Name != "local_nms" || local.ServerURL != "ws://127.0.0.1:8080/ws" || local.APIKey != "local-secret" || !local.Enabled {
		t.Errorf("local destination = %+v", local)
	}
	cloud := cfg.Destinations[1]
	if cloud.Name != "cloud_nms" || cloud.ServerURL != "wss://cloud.example.com/ws" || cloud.APIKey != "cloud-secret" || !cloud.Enabled {
		t.Errorf("cloud destination = %+v", cloud)
	}
}

func TestLoadSingleDestinationSharesLegacyQueue(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "")
	path := writeConfig(t, `{
		"agent_name":"test-agent","monitoring_interval_seconds":30,"log_level":"info",
		"queue_directory":"/var/lib/agent/queue",
		"destinations":[{"name":"primary","server_url":"ws://localhost:8080/ws","api_key":"test-key"}]
	}`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if len(cfg.Destinations) != 1 {
		t.Fatalf("Destinations count = %d, want 1", len(cfg.Destinations))
	}
	if cfg.Destinations[0].QueueDirectory != "/var/lib/agent/queue" {
		t.Errorf("single destination queue = %q, want legacy queue directory", cfg.Destinations[0].QueueDirectory)
	}
}

func TestLoadMultipleDestinationsIsolateQueues(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "")
	path := writeConfig(t, `{
		"agent_name":"test-agent","monitoring_interval_seconds":30,"log_level":"info",
		"queue_directory":"/var/lib/agent/queue",
		"destinations":[
			{"name":"local_nms","server_url":"ws://127.0.0.1:8080/ws","api_key":"key1"},
			{"name":"cloud_nms","server_url":"wss://cloud.example.com/ws","api_key":"key2"}
		]
	}`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Destinations[0].QueueDirectory != "/var/lib/agent/queue/local_nms" {
		t.Errorf("local queue = %q, want isolated subdirectory", cfg.Destinations[0].QueueDirectory)
	}
	if cfg.Destinations[1].QueueDirectory != "/var/lib/agent/queue/cloud_nms" {
		t.Errorf("cloud queue = %q, want isolated subdirectory", cfg.Destinations[1].QueueDirectory)
	}
}

func TestLoadBackwardCompatibleLegacyConfiguration(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "legacy-secret")
	path := writeConfig(t, `{
		"agent_name":"test-agent","monitoring_interval_seconds":30,"log_level":"info",
		"server_url":"ws://127.0.0.1:8080/ws"
	}`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if len(cfg.Destinations) != 1 {
		t.Fatalf("Destinations count = %d, want 1 (derived from legacy fields)", len(cfg.Destinations))
	}
	destination := cfg.Destinations[0]
	if destination.Name != "default" || destination.ServerURL != "ws://127.0.0.1:8080/ws" || destination.APIKey != "legacy-secret" {
		t.Errorf("legacy-derived destination = %+v", destination)
	}
	if cfg.ServerURL != destination.ServerURL || cfg.APIKey != destination.APIKey {
		t.Error("legacy ServerURL and APIKey fields must match the derived destination")
	}
}

func TestLoadRejectsDuplicateDestinationName(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "")
	path := writeConfig(t, `{
		"agent_name":"test-agent","monitoring_interval_seconds":30,"log_level":"info",
		"destinations":[
			{"name":"local_nms","server_url":"ws://127.0.0.1:8080/ws","api_key":"key1"},
			{"name":"local_nms","server_url":"ws://127.0.0.2:8080/ws","api_key":"key2"}
		]
	}`)

	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "used more than once") {
		t.Fatalf("Load() error = %v, want duplicate name error", err)
	}
}

func TestLoadRejectsInvalidDestinationName(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "")
	tests := []string{"Local_NMS", "local nms", "0invalid", "-invalid", "local/nms"}
	for _, name := range tests {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, fmt.Sprintf(`{
				"agent_name":"test-agent","monitoring_interval_seconds":30,"log_level":"info",
				"destinations":[{"name":%q,"server_url":"ws://localhost:8080/ws","api_key":"test"}]
			}`, name))
			if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "must match") {
				t.Fatalf("Load() error = %v, want invalid name error", err)
			}
		})
	}
}

func TestDestinationAPIKeyEnvironmentVariable(t *testing.T) {
	tests := []struct {
		name string
		want string
	}{
		{"local_nms", "AGNI_GATE_API_KEY_LOCAL_NMS"},
		{"cloud_nms", "AGNI_GATE_API_KEY_CLOUD_NMS"},
		{"primary-server", "AGNI_GATE_API_KEY_PRIMARY_SERVER"},
		{"server123", "AGNI_GATE_API_KEY_SERVER123"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := DestinationAPIKeyEnvironmentVariable(test.name)
			if got != test.want {
				t.Errorf("DestinationAPIKeyEnvironmentVariable(%q) = %q, want %q", test.name, got, test.want)
			}
		})
	}
}

func TestAllowInsecureWSPermitsNonLoopbackPlainWS(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "")
	path := writeConfig(t, `{
		"agent_name":"test-agent","monitoring_interval_seconds":30,"log_level":"info",
		"destinations":[
			{"name":"local_nms","server_url":"ws://192.168.100.40:8443/ws","api_key":"key1","allow_insecure_ws":true},
			{"name":"cloud_nms","server_url":"ws://189.31.38.191:3004/ws","api_key":"key2","allow_insecure_ws":true}
		]
	}`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v; allow_insecure_ws:true must permit non-loopback ws://", err)
	}
	if !cfg.Destinations[0].AllowInsecureWS || !cfg.Destinations[1].AllowInsecureWS {
		t.Error("AllowInsecureWS not propagated to destinations")
	}
}

func TestAllowInsecureWSFalseStillBlocksNonLoopback(t *testing.T) {
	t.Setenv(APIKeyEnvironmentVariable, "")
	path := writeConfig(t, `{
		"agent_name":"test-agent","monitoring_interval_seconds":30,"log_level":"info",
		"destinations":[
			{"name":"local_nms","server_url":"ws://192.168.100.40:8443/ws","api_key":"key1"}
		]
	}`)

	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), "allow_insecure_ws") {
		t.Fatalf("Load() error = %v; want loopback restriction error mentioning allow_insecure_ws", err)
	}
}
