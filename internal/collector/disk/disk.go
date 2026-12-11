// Package disk collects capacity usage for accessible mounted filesystems.
package disk

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	gopsutil "github.com/shirou/gopsutil/v4/disk"

	"agnigate-thin-client/internal/collector"
	"agnigate-thin-client/pkg/telemetry"
)

type Partition struct {
	MountPoint     string
	FilesystemType string
}

type Usage struct {
	Total uint64
	Used  uint64
	Free  uint64
}

// Source exposes only the disk queries needed by the collector.
type Source interface {
	Partitions(context.Context) ([]Partition, error)
	Usage(context.Context, string) (Usage, error)
}

type systemSource struct{}

func (systemSource) Partitions(ctx context.Context) ([]Partition, error) {
	parts, err := gopsutil.PartitionsWithContext(ctx, true)
	if err != nil {
		return nil, err
	}
	result := make([]Partition, 0, len(parts))
	for _, part := range parts {
		result = append(result, Partition{MountPoint: part.Mountpoint, FilesystemType: part.Fstype})
	}
	return result, nil
}

func (systemSource) Usage(ctx context.Context, mountPoint string) (Usage, error) {
	stats, err := gopsutil.UsageWithContext(ctx, mountPoint)
	if err != nil {
		return Usage{}, err
	}
	return Usage{Total: stats.Total, Used: stats.Used, Free: stats.Free}, nil
}

// Collector reports capacity for each unique accessible, non-pseudo filesystem.
type Collector struct{ source Source }

func NewCollector() *Collector { return &Collector{source: systemSource{}} }

func NewCollectorWithSource(source Source) (*Collector, error) {
	if source == nil {
		return nil, fmt.Errorf("disk source must not be nil")
	}
	return &Collector{source: source}, nil
}

func (Collector) Name() string { return "disk" }

func (c *Collector) Collect(ctx context.Context) (collector.Result, error) {
	if err := ctx.Err(); err != nil {
		return collector.Result{}, err
	}
	parts, err := c.source.Partitions(ctx)
	if err != nil {
		return collector.Result{}, fmt.Errorf("enumerate disk partitions: %w", err)
	}
	result := make([]telemetry.DiskPartition, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	var failures []error
	for _, part := range parts {
		if err := ctx.Err(); err != nil {
			failures = append(failures, err)
			break
		}
		mount := strings.TrimSpace(part.MountPoint)
		if mount == "" || isPseudoFilesystem(part.FilesystemType) {
			continue
		}
		key := filepath.Clean(mount)
		if runtime.GOOS == "windows" {
			key = strings.ToLower(key)
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}

		usage, err := c.source.Usage(ctx, mount)
		if err != nil {
			failures = append(failures, collector.Failure{CollectorName: c.Name(), Cause: err})
			continue
		}
		if usage.Total == 0 || usage.Used > usage.Total || usage.Free > usage.Total {
			failures = append(failures, collector.Failure{CollectorName: c.Name(), Cause: fmt.Errorf("invalid capacity values")})
			continue
		}
		result = append(result, telemetry.DiskPartition{
			MountPoint:     mount,
			FilesystemType: part.FilesystemType,
			TotalBytes:     usage.Total,
			UsedBytes:      usage.Used,
			FreeBytes:      usage.Free,
			UsagePercent:   float64(usage.Used) / float64(usage.Total) * 100,
		})
	}
	return collector.Result{
		CollectorName: c.Name(),
		CollectedAt:   time.Now().UTC(),
		Values:        map[string]any{"disks": result},
	}, errors.Join(failures...)
}

func isPseudoFilesystem(filesystemType string) bool {
	switch strings.ToLower(strings.TrimSpace(filesystemType)) {
	case "proc", "sysfs", "devtmpfs", "devpts", "tmpfs", "ramfs", "cgroup", "cgroup2",
		"securityfs", "debugfs", "tracefs", "pstore", "bpf", "configfs", "mqueue",
		"rpc_pipefs", "fusectl", "nsfs", "autofs", "efivarfs", "binfmt_misc", "squashfs", "iso9660",
		"fuse.portal", "fuse.gvfsd-fuse", "hugetlbfs":
		return true
	default:
		return false
	}
}
