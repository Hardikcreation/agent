package disk

import (
	"context"
	"errors"
	"testing"

	"agnigate-thin-client/pkg/telemetry"
)

type fakeSource struct {
	partitions []Partition
	usage      map[string]Usage
	errors     map[string]error
	partErr    error
}

func (s fakeSource) Partitions(context.Context) ([]Partition, error) { return s.partitions, s.partErr }
func (s fakeSource) Usage(_ context.Context, mount string) (Usage, error) {
	if err := s.errors[mount]; err != nil {
		return Usage{}, err
	}
	return s.usage[mount], nil
}

func TestCollectorHandlesMultiplePartitionsAndDeduplicatesMounts(t *testing.T) {
	source := fakeSource{
		partitions: []Partition{
			{MountPoint: "/", FilesystemType: "ext4"},
			{MountPoint: "/data", FilesystemType: "xfs"},
			{MountPoint: "/data", FilesystemType: "xfs"},
			{MountPoint: "/proc", FilesystemType: "proc"},
		},
		usage: map[string]Usage{
			"/":     {Total: 1000, Used: 250, Free: 750},
			"/data": {Total: 2000, Used: 1000, Free: 1000},
		},
	}
	c, _ := NewCollectorWithSource(source)
	result, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	disks := result.Values["disks"].([]telemetry.DiskPartition)
	if len(disks) != 2 {
		t.Fatalf("got %d partitions, want 2: %+v", len(disks), disks)
	}
	if disks[0].UsagePercent != 25 || disks[1].UsagePercent != 50 {
		t.Fatalf("usage percentages = %v, %v", disks[0].UsagePercent, disks[1].UsagePercent)
	}
	if disks[0].TotalBytes != 1000 || disks[0].FreeBytes != 750 || disks[0].FilesystemType != "ext4" {
		t.Fatalf("partition capacity = %+v", disks[0])
	}
}

func TestCollectorKeepsAccessibleMountsWhenOneIsInaccessible(t *testing.T) {
	wantErr := errors.New("permission denied")
	source := fakeSource{
		partitions: []Partition{{MountPoint: "/ok"}, {MountPoint: "/private"}},
		usage:      map[string]Usage{"/ok": {Total: 10, Used: 4, Free: 6}},
		errors:     map[string]error{"/private": wantErr},
	}
	c, _ := NewCollectorWithSource(source)
	result, err := c.Collect(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Collect() error = %v, want inaccessible mount error", err)
	}
	disks := result.Values["disks"].([]telemetry.DiskPartition)
	if len(disks) != 1 || disks[0].MountPoint != "/ok" {
		t.Fatalf("partial disk results = %+v", disks)
	}
	if got := err.Error(); got != `collector "disk" failed` {
		t.Fatalf("displayed failure includes sensitive mount details: %q", got)
	}
}

func TestCollectorSkipsInvalidCapacityAndPropagatesEnumerationError(t *testing.T) {
	c, _ := NewCollectorWithSource(fakeSource{
		partitions: []Partition{{MountPoint: "/zero"}},
		usage:      map[string]Usage{"/zero": {Total: 0}},
	})
	result, err := c.Collect(context.Background())
	if err == nil || len(result.Values["disks"].([]telemetry.DiskPartition)) != 0 {
		t.Fatalf("invalid capacity result=%+v error=%v", result, err)
	}

	wantErr := errors.New("enumeration failed")
	c, _ = NewCollectorWithSource(fakeSource{partErr: wantErr})
	if _, err := c.Collect(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("Collect() error = %v, want partition enumeration error", err)
	}
}

func TestCollectorFiltersOnlyKnownPseudoFilesystems(t *testing.T) {
	for _, fs := range []string{"proc", "tmpfs", "cgroup2", "debugfs", "squashfs", "iso9660", "fuse.portal", "fuse.gvfsd-fuse", "hugetlbfs"} {
		if !isPseudoFilesystem(fs) {
			t.Errorf("isPseudoFilesystem(%q) = false", fs)
		}
	}
	for _, fs := range []string{"ext4", "nfs", "overlay", "ntfs", "fuse.ext4", ""} {
		if isPseudoFilesystem(fs) {
			t.Errorf("isPseudoFilesystem(%q) = true", fs)
		}
	}
}

func TestCollectorSkipsUserSpaceVirtualFilesystems(t *testing.T) {
	// fuse.portal denies usage queries ("operation not permitted") and
	// fuse.gvfsd-fuse reports zero capacity; both must be excluded entirely
	// so neither surfaces as a collector failure or invalid capacity error.
	source := fakeSource{
		partitions: []Partition{
			{MountPoint: "/", FilesystemType: "ext4"},
			{MountPoint: "/run/user/1000/doc", FilesystemType: "fuse.portal"},
			{MountPoint: "/run/user/1000/gvfs", FilesystemType: "fuse.gvfsd-fuse"},
			{MountPoint: "/dev/hugepages", FilesystemType: "hugetlbfs"},
		},
		usage: map[string]Usage{
			"/": {Total: 1000, Used: 250, Free: 750},
		},
		errors: map[string]error{
			"/run/user/1000/doc": errors.New("operation not permitted"),
		},
	}
	c, _ := NewCollectorWithSource(source)
	result, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() error = %v, want nil when only pseudo FUSE mounts are unusable", err)
	}
	disks := result.Values["disks"].([]telemetry.DiskPartition)
	if len(disks) != 1 || disks[0].MountPoint != "/" {
		t.Fatalf("disk results = %+v, want only /", disks)
	}
}
