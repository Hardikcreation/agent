// Package config loads and validates the agent's JSON configuration.
package config

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	defaultTelemetryIntervalSeconds = 30
	defaultHeartbeatIntervalSeconds = 15
	defaultReconnectInitialSeconds  = 1
	defaultReconnectMaximumSeconds  = 30
	defaultQueueDirectory           = "./data/queue"
	defaultQueueMaximumBytes        = int64(256 << 20)
	defaultQueueMaximumRecords      = 10000
	defaultQueueRetentionHours      = 168
	apiKeyEnvironmentVariable       = "AGNI_GATE_API_KEY"
	defaultDestinationName          = "default"
)

// Config contains settings used by the agent and its WebSocket destinations.
type Config struct {
	AgentName                 string `json:"agent_name"`
	AgentID                   string `json:"agent_id"`
	ServerURL                 string `json:"server_url"`
	APIKey                    string `json:"api_key,omitempty"`
	MonitoringIntervalSeconds int    `json:"monitoring_interval_seconds,omitempty"`
	TelemetryIntervalSeconds  int    `json:"telemetry_interval_seconds"`
	HeartbeatIntervalSeconds  int    `json:"heartbeat_interval_seconds"`
	ReconnectInitialSeconds   int    `json:"reconnect_initial_seconds"`
	ReconnectMaximumSeconds   int    `json:"reconnect_maximum_seconds"`
	QueueDirectory            string `json:"queue_directory"`
	QueueMaximumBytes         int64  `json:"queue_maximum_bytes"`
	QueueMaximumRecords       int    `json:"queue_maximum_records"`
	QueueRetentionHours       int    `json:"queue_retention_hours"`
	LogLevel                  string `json:"log_level"`
	// Destinations lists the independently configured NMS endpoints. When the
	// configuration file omits "destinations", a single legacy destination is
	// derived from server_url and the top-level queue settings.
	Destinations []Destination `json:"destinations"`
}

// Destination describes one independently configured NMS endpoint with its own
// connection settings, credentials, and persistent queue.
type Destination struct {
	Name      string
	ServerURL string
	APIKey    string
	Enabled   bool
	// AllowInsecureWS permits an unencrypted ws:// connection to a non-loopback
	// address. Set this only in development. Production deployments must use wss://.
	AllowInsecureWS         bool
	QueueDirectory          string
	QueueMaximumBytes       int64
	QueueMaximumRecords     int
	QueueRetentionHours     int
	ReconnectInitialSeconds int
	ReconnectMaximumSeconds int
}

// fileConfig uses pointers for optional numbers so an omitted field can receive
// a default while an explicitly configured zero can still be rejected.
type fileConfig struct {
	AgentName                 string            `json:"agent_name"`
	AgentID                   string            `json:"agent_id"`
	ServerURL                 string            `json:"server_url"`
	APIKey                    string            `json:"api_key"`
	MonitoringIntervalSeconds *int              `json:"monitoring_interval_seconds"`
	TelemetryIntervalSeconds  *int              `json:"telemetry_interval_seconds"`
	HeartbeatIntervalSeconds  *int              `json:"heartbeat_interval_seconds"`
	ReconnectInitialSeconds   *int              `json:"reconnect_initial_seconds"`
	ReconnectMaximumSeconds   *int              `json:"reconnect_maximum_seconds"`
	QueueDirectory            string            `json:"queue_directory"`
	QueueMaximumBytes         *int64            `json:"queue_maximum_bytes"`
	QueueMaximumRecords       *int              `json:"queue_maximum_records"`
	QueueRetentionHours       *int              `json:"queue_retention_hours"`
	LogLevel                  string            `json:"log_level"`
	Destinations              []fileDestination `json:"destinations"`
}

// fileDestination mirrors Destination for strict JSON decoding.
type fileDestination struct {
	Name      string `json:"name"`
	ServerURL string `json:"server_url"`
	APIKey    string `json:"api_key,omitempty"`
	Enabled   *bool  `json:"enabled,omitempty"`
	// AllowInsecureWS permits ws:// to non-loopback addresses in development.
	AllowInsecureWS         bool   `json:"allow_insecure_ws,omitempty"`
	QueueDirectory          string `json:"queue_directory,omitempty"`
	QueueMaximumBytes       *int64 `json:"queue_maximum_bytes,omitempty"`
	QueueMaximumRecords     *int   `json:"queue_maximum_records,omitempty"`
	QueueRetentionHours     *int   `json:"queue_retention_hours,omitempty"`
	ReconnectInitialSeconds *int   `json:"reconnect_initial_seconds,omitempty"`
	ReconnectMaximumSeconds *int   `json:"reconnect_maximum_seconds,omitempty"`
}

// destinationNamePattern restricts destination names to safe identifier characters.
var destinationNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// Load reads JSON, applies defaults and the API-key environment overrides, then validates.
func Load(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open configuration file %q: %w", path, err)
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()

	var raw fileConfig
	if err := decoder.Decode(&raw); err != nil {
		return Config{}, fmt.Errorf("decode configuration file %q: %w", path, err)
	}

	cfg := Config{
		AgentName:                raw.AgentName,
		AgentID:                  raw.AgentID,
		ServerURL:                raw.ServerURL,
		APIKey:                   raw.APIKey,
		LogLevel:                 raw.LogLevel,
		TelemetryIntervalSeconds: defaultTelemetryIntervalSeconds,
		HeartbeatIntervalSeconds: defaultHeartbeatIntervalSeconds,
		ReconnectInitialSeconds:  defaultReconnectInitialSeconds,
		ReconnectMaximumSeconds:  defaultReconnectMaximumSeconds,
		QueueDirectory:           defaultQueueDirectory,
		QueueMaximumBytes:        defaultQueueMaximumBytes,
		QueueMaximumRecords:      defaultQueueMaximumRecords,
		QueueRetentionHours:      defaultQueueRetentionHours,
	}
	if raw.TelemetryIntervalSeconds != nil {
		cfg.TelemetryIntervalSeconds = *raw.TelemetryIntervalSeconds
	} else if raw.MonitoringIntervalSeconds != nil {
		cfg.TelemetryIntervalSeconds = *raw.MonitoringIntervalSeconds
	}
	if raw.MonitoringIntervalSeconds != nil {
		cfg.MonitoringIntervalSeconds = *raw.MonitoringIntervalSeconds
	} else {
		cfg.MonitoringIntervalSeconds = cfg.TelemetryIntervalSeconds
	}
	if raw.HeartbeatIntervalSeconds != nil {
		cfg.HeartbeatIntervalSeconds = *raw.HeartbeatIntervalSeconds
	}
	if raw.ReconnectInitialSeconds != nil {
		cfg.ReconnectInitialSeconds = *raw.ReconnectInitialSeconds
	}
	if raw.ReconnectMaximumSeconds != nil {
		cfg.ReconnectMaximumSeconds = *raw.ReconnectMaximumSeconds
	}
	if raw.QueueDirectory != "" {
		cfg.QueueDirectory = raw.QueueDirectory
	}
	if raw.QueueMaximumBytes != nil {
		cfg.QueueMaximumBytes = *raw.QueueMaximumBytes
	}
	if raw.QueueMaximumRecords != nil {
		cfg.QueueMaximumRecords = *raw.QueueMaximumRecords
	}
	if raw.QueueRetentionHours != nil {
		cfg.QueueRetentionHours = *raw.QueueRetentionHours
	}
	if cfg.AgentID == "" {
		cfg.AgentID = cfg.AgentName
	}
	if cfg.ServerURL == "" {
		cfg.ServerURL = "ws://localhost:8080/ws"
	}
	if apiKey := os.Getenv(apiKeyEnvironmentVariable); apiKey != "" {
		cfg.APIKey = apiKey
	}

	if len(raw.Destinations) > 0 {
		destinations, err := buildDestinations(raw, cfg)
		if err != nil {
			return Config{}, fmt.Errorf("validate configuration file %q: %w", path, err)
		}
		cfg.Destinations = destinations
		// Keep the legacy fields populated for compatibility with callers
		// and with configuration-refresh identity checks.
		cfg.ServerURL = destinations[0].ServerURL
		cfg.APIKey = destinations[0].APIKey
		cfg.QueueDirectory = destinations[0].QueueDirectory
	} else {
		cfg.Destinations = []Destination{legacyDestination(cfg)}
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("validate configuration file %q: %w", path, err)
	}
	return cfg, nil
}

// buildDestinations converts configured destination entries, applying defaults
// from the top-level settings and resolving API keys from the environment.
func buildDestinations(raw fileConfig, cfg Config) ([]Destination, error) {
	if len(raw.Destinations) > 8 {
		return nil, fmt.Errorf("at most 8 destinations are supported")
	}
	globalEnvKey := os.Getenv(apiKeyEnvironmentVariable)
	seen := make(map[string]struct{}, len(raw.Destinations))
	destinations := make([]Destination, 0, len(raw.Destinations))
	for _, entry := range raw.Destinations {
		name := strings.TrimSpace(entry.Name)
		if !destinationNamePattern.MatchString(name) {
			return nil, fmt.Errorf("destination name %q must match %s", entry.Name, destinationNamePattern.String())
		}
		if _, exists := seen[name]; exists {
			return nil, fmt.Errorf("destination name %q is used more than once", name)
		}
		seen[name] = struct{}{}

		destination := Destination{
			Name:                    name,
			ServerURL:               entry.ServerURL,
			Enabled:                 entry.Enabled == nil || *entry.Enabled,
			AllowInsecureWS:         entry.AllowInsecureWS,
			QueueMaximumBytes:       cfg.QueueMaximumBytes,
			QueueMaximumRecords:     cfg.QueueMaximumRecords,
			QueueRetentionHours:     cfg.QueueRetentionHours,
			ReconnectInitialSeconds: cfg.ReconnectInitialSeconds,
			ReconnectMaximumSeconds: cfg.ReconnectMaximumSeconds,
		}
		if entry.QueueMaximumBytes != nil {
			destination.QueueMaximumBytes = *entry.QueueMaximumBytes
		}
		if entry.QueueMaximumRecords != nil {
			destination.QueueMaximumRecords = *entry.QueueMaximumRecords
		}
		if entry.QueueRetentionHours != nil {
			destination.QueueRetentionHours = *entry.QueueRetentionHours
		}
		if entry.ReconnectInitialSeconds != nil {
			destination.ReconnectInitialSeconds = *entry.ReconnectInitialSeconds
		}
		if entry.ReconnectMaximumSeconds != nil {
			destination.ReconnectMaximumSeconds = *entry.ReconnectMaximumSeconds
		}
		if entry.QueueDirectory != "" {
			destination.QueueDirectory = entry.QueueDirectory
		} else if len(raw.Destinations) == 1 {
			// A single configured destination keeps using the shared queue
			// directory so existing pending records continue to deliver.
			destination.QueueDirectory = cfg.QueueDirectory
		} else {
			destination.QueueDirectory = filepath.Join(cfg.QueueDirectory, name)
		}

		destination.APIKey = entry.APIKey
		if destinationEnvKey := os.Getenv(DestinationAPIKeyEnvironmentVariable(name)); destinationEnvKey != "" {
			destination.APIKey = destinationEnvKey
		} else if destination.APIKey == "" && globalEnvKey != "" {
			destination.APIKey = globalEnvKey
		} else if destination.APIKey == "" && cfg.APIKey != "" {
			destination.APIKey = cfg.APIKey
		}

		if err := destination.Validate(); err != nil {
			return nil, fmt.Errorf("destination %q: %w", name, err)
		}
		destinations = append(destinations, destination)
	}
	if len(destinations) == 0 {
		return nil, fmt.Errorf("at least one destination is required")
	}
	return destinations, nil
}

// legacyDestination derives a single destination from the legacy top-level
// server_url, api_key, and queue settings.
func legacyDestination(cfg Config) Destination {
	queueDirectory := cfg.QueueDirectory
	if strings.TrimSpace(queueDirectory) == "" {
		queueDirectory = defaultQueueDirectory
	}
	return Destination{
		Name:                    defaultDestinationName,
		ServerURL:               cfg.ServerURL,
		APIKey:                  cfg.APIKey,
		Enabled:                 true,
		QueueDirectory:          queueDirectory,
		QueueMaximumBytes:       cfg.QueueMaximumBytes,
		QueueMaximumRecords:     cfg.QueueMaximumRecords,
		QueueRetentionHours:     cfg.QueueRetentionHours,
		ReconnectInitialSeconds: cfg.ReconnectInitialSeconds,
		ReconnectMaximumSeconds: cfg.ReconnectMaximumSeconds,
	}
}

// EnabledDestinations returns the destinations that should run at startup.
func (cfg Config) EnabledDestinations() []Destination {
	enabled := make([]Destination, 0, len(cfg.Destinations))
	for _, destination := range cfg.Destinations {
		if destination.Enabled {
			enabled = append(enabled, destination)
		}
	}
	if len(cfg.Destinations) == 0 {
		// A hand-built configuration without destinations uses the legacy
		// single-server fields.
		enabled = append(enabled, legacyDestination(cfg))
	}
	return enabled
}

// Validate checks required values, supported log levels, positive intervals,
// and every configured destination.
func (cfg Config) Validate() error {
	if strings.TrimSpace(cfg.AgentName) == "" {
		return fmt.Errorf("agent_name must not be empty")
	}
	if strings.TrimSpace(cfg.AgentID) == "" {
		return fmt.Errorf("agent_id must not be empty")
	}
	if cfg.TelemetryIntervalSeconds <= 0 {
		if cfg.MonitoringIntervalSeconds <= 0 {
			return fmt.Errorf("monitoring_interval_seconds must be greater than zero")
		}
		return fmt.Errorf("telemetry_interval_seconds must be greater than zero")
	}
	if cfg.MonitoringIntervalSeconds <= 0 {
		return fmt.Errorf("monitoring_interval_seconds must be greater than zero")
	}
	if cfg.HeartbeatIntervalSeconds <= 0 {
		return fmt.Errorf("heartbeat_interval_seconds must be greater than zero")
	}
	if cfg.ReconnectInitialSeconds <= 0 || cfg.ReconnectMaximumSeconds <= 0 || cfg.ReconnectInitialSeconds > cfg.ReconnectMaximumSeconds {
		return fmt.Errorf("reconnect intervals must be positive and initial must not exceed maximum")
	}
	if cfg.QueueDirectory != "" && (cfg.QueueMaximumBytes <= 0 || cfg.QueueMaximumRecords <= 0 || cfg.QueueRetentionHours <= 0) {
		return fmt.Errorf("queue limits and retention must be greater than zero")
	}
	if len(cfg.Destinations) == 0 {
		if err := validateServerURL(cfg.ServerURL, false); err != nil {
			return err
		}
	}
	seen := make(map[string]struct{}, len(cfg.Destinations))
	for _, destination := range cfg.Destinations {
		if !destination.Enabled {
			continue
		}
		if _, exists := seen[destination.Name]; exists {
			return fmt.Errorf("destination name %q is used more than once", destination.Name)
		}
		seen[destination.Name] = struct{}{}
		if err := destination.Validate(); err != nil {
			return fmt.Errorf("destination %q: %w", destination.Name, err)
		}
	}
	switch strings.ToLower(strings.TrimSpace(cfg.LogLevel)) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log_level must be one of debug, info, warn, or error")
	}
	return nil
}

// Validate checks one destination's connection and queue settings.
func (d Destination) Validate() error {
	if strings.TrimSpace(d.Name) == "" {
		return fmt.Errorf("destination name must not be empty")
	}
	if !destinationNamePattern.MatchString(d.Name) {
		return fmt.Errorf("destination name %q must match %s", d.Name, destinationNamePattern.String())
	}
	if err := validateServerURL(d.ServerURL, d.AllowInsecureWS); err != nil {
		return err
	}
	if strings.TrimSpace(d.QueueDirectory) == "" {
		return fmt.Errorf("queue directory must not be empty")
	}
	if d.QueueMaximumBytes <= 0 || d.QueueMaximumRecords <= 0 || d.QueueRetentionHours <= 0 {
		return fmt.Errorf("queue limits and retention must be greater than zero")
	}
	if d.ReconnectInitialSeconds <= 0 || d.ReconnectMaximumSeconds <= 0 || d.ReconnectInitialSeconds > d.ReconnectMaximumSeconds {
		return fmt.Errorf("reconnect intervals must be positive and initial must not exceed maximum")
	}
	return nil
}

// validateServerURL checks the scheme, host, and credential rules for one URL.
// allowInsecureWS permits ws:// to non-loopback addresses when explicitly set.
func validateServerURL(rawURL string, allowInsecureWS bool) error {
	parsedURL, err := url.ParseRequestURI(rawURL)
	if err != nil || parsedURL.Host == "" || (parsedURL.Scheme != "ws" && parsedURL.Scheme != "wss") {
		return fmt.Errorf("server_url must be a valid ws:// or wss:// URL")
	}
	if parsedURL.User != nil {
		return fmt.Errorf("server_url must not contain embedded credentials")
	}
	if parsedURL.Scheme == "ws" && !allowInsecureWS {
		host := strings.ToLower(parsedURL.Hostname())
		ip := net.ParseIP(host)
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return fmt.Errorf("unencrypted ws:// connections are allowed only to localhost or a loopback address; set allow_insecure_ws:true in the destination for development use")
		}
	}
	return nil
}

// APIKeyEnvironmentVariable is the environment variable used to provide API keys.
const APIKeyEnvironmentVariable = apiKeyEnvironmentVariable

// DestinationAPIKeyEnvironmentVariable returns the environment variable that
// overrides the API key for one destination, for example
// AGNI_GATE_API_KEY_LOCAL_NMS for the destination named "local_nms".
func DestinationAPIKeyEnvironmentVariable(name string) string {
	normalized := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' {
			return r - ('a' - 'A')
		}
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			return r
		}
		return '_'
	}, strings.TrimSpace(name))
	return apiKeyEnvironmentVariable + "_" + normalized
}
