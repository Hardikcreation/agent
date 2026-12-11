// Package telemetry contains shared telemetry models.
package telemetry

import "time"

// Snapshot represents the endpoint identity and metrics assembled from
// multiple collector results for a future report or transmission.
type Snapshot struct {
	DeviceID        string         `json:"device_id,omitempty"`
	Hostname        string         `json:"hostname"`
	OperatingSystem string         `json:"operating_system"`
	Architecture    string         `json:"architecture"`
	CollectedAt     time.Time      `json:"collected_at"`
	Metrics         map[string]any `json:"metrics,omitempty"`
}

// DiskPartition reports filesystem capacity in bytes. UsagePercent is 0-100.
type DiskPartition struct {
	MountPoint     string  `json:"mount_point"`
	FilesystemType string  `json:"filesystem_type,omitempty"`
	TotalBytes     uint64  `json:"total_bytes"`
	UsedBytes      uint64  `json:"used_bytes"`
	FreeBytes      uint64  `json:"free_bytes"`
	UsagePercent   float64 `json:"usage_percent"`
}

// NetworkInterface reports cumulative counters and optional byte rates.
// Rate pointers are nil until two valid samples are available or while down.
type NetworkInterface struct {
	Name                   string   `json:"name"`
	IsUp                   bool     `json:"is_up"`
	BytesReceived          uint64   `json:"bytes_received"`
	BytesSent              uint64   `json:"bytes_sent"`
	PacketsReceived        uint64   `json:"packets_received"`
	PacketsSent            uint64   `json:"packets_sent"`
	ReceiveBytesPerSecond  *float64 `json:"receive_bytes_per_second"`
	TransmitBytesPerSecond *float64 `json:"transmit_bytes_per_second"`
}
