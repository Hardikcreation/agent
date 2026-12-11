//go:build windows

package storage

// Directory fsync is not supported by the Windows filesystem APIs exposed by
// os.File. Record files themselves are flushed before their atomic rename.
func syncDirectory(string) error { return nil }
