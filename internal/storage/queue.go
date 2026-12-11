// Package storage provides a small durable filesystem-backed telemetry queue.
package storage

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Record stores an encoded telemetry envelope until its server acknowledgement arrives.
type Record struct {
	ID        string    `json:"id"`
	CreatedAt time.Time `json:"created_at"`
	Payload   []byte    `json:"payload"`
}

// Limits bounds queue disk use and age.
type Limits struct {
	MaximumBytes   int64
	MaximumRecords int
	Retention      time.Duration
}

// Queue is safe for concurrent use within one process.
type Queue struct {
	directory string
	limits    Limits
	mu        sync.Mutex
}

// Open creates or opens a private queue directory and removes expired records.
func Open(directory string, limits Limits) (*Queue, error) {
	if strings.TrimSpace(directory) == "" {
		return nil, fmt.Errorf("queue directory must not be empty")
	}
	if limits.MaximumBytes <= 0 || limits.MaximumRecords <= 0 || limits.Retention <= 0 {
		return nil, fmt.Errorf("queue limits must be greater than zero")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, fmt.Errorf("create telemetry queue directory: %w", err)
	}
	if err := os.Chmod(directory, 0700); err != nil {
		return nil, fmt.Errorf("secure telemetry queue directory: %w", err)
	}
	queue := &Queue{directory: directory, limits: limits}
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if err := queue.secureRecords(); err != nil {
		return nil, err
	}
	if err := queue.pruneExpired(time.Now().UTC()); err != nil {
		return nil, err
	}
	return queue, nil
}

// Enqueue durably stores a payload before it can be sent. Reusing an ID with
// the same payload is safe; reusing it with different data is an error.
func (q *Queue) Enqueue(id string, createdAt time.Time, payload []byte) (Record, error) {
	if id == "" || len(payload) == 0 {
		return Record{}, fmt.Errorf("message ID and payload are required")
	}
	if !json.Valid(payload) {
		return Record{}, fmt.Errorf("telemetry payload must be valid JSON")
	}
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	} else {
		createdAt = createdAt.UTC()
	}
	record := Record{ID: id, CreatedAt: createdAt, Payload: append([]byte(nil), payload...)}
	data, err := json.Marshal(record)
	if err != nil {
		return Record{}, fmt.Errorf("encode telemetry queue record: %w", err)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.pruneExpired(time.Now().UTC()); err != nil {
		return Record{}, err
	}
	if existing, err := q.find(id); err == nil {
		if string(existing.Payload) == string(record.Payload) {
			return existing, nil
		}
		return Record{}, fmt.Errorf("telemetry message ID %q already exists with different data", id)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return Record{}, err
	}
	count, size, err := q.usage()
	if err != nil {
		return Record{}, err
	}
	if count+1 > q.limits.MaximumRecords || size+int64(len(data)) > q.limits.MaximumBytes {
		return Record{}, fmt.Errorf("telemetry queue capacity reached (%d records, %d bytes)", count, size)
	}
	filename := q.filename(record)
	temp, err := os.CreateTemp(q.directory, ".pending-*.tmp")
	if err != nil {
		return Record{}, fmt.Errorf("create telemetry queue record: %w", err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if err := temp.Chmod(0600); err != nil {
		_ = temp.Close()
		return Record{}, fmt.Errorf("secure telemetry queue record: %w", err)
	}
	if _, err := temp.Write(data); err != nil {
		_ = temp.Close()
		return Record{}, fmt.Errorf("write telemetry queue record: %w", err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return Record{}, fmt.Errorf("sync telemetry queue record: %w", err)
	}
	if err := temp.Close(); err != nil {
		return Record{}, fmt.Errorf("close telemetry queue record: %w", err)
	}
	if err := os.Rename(tempName, filename); err != nil {
		return Record{}, fmt.Errorf("commit telemetry queue record: %w", err)
	}
	if err := syncDirectory(q.directory); err != nil {
		return Record{}, fmt.Errorf("sync telemetry queue directory: %w", err)
	}
	return record, nil
}

// Pending returns a snapshot of pending records in collection order.
func (q *Queue) Pending() ([]Record, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.pruneExpired(time.Now().UTC()); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(q.directory)
	if err != nil {
		return nil, fmt.Errorf("read telemetry queue: %w", err)
	}
	records := make([]Record, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		record, err := q.read(filepath.Join(q.directory, entry.Name()))
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].CreatedAt.Equal(records[j].CreatedAt) {
			return records[i].ID < records[j].ID
		}
		return records[i].CreatedAt.Before(records[j].CreatedAt)
	})
	return records, nil
}

// Acknowledge removes a stored record only after a matching server acknowledgement.
func (q *Queue) Acknowledge(id string) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	path, err := q.pathForID(id)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := os.Remove(path); err != nil {
		return false, fmt.Errorf("remove acknowledged telemetry: %w", err)
	}
	if err := syncDirectory(q.directory); err != nil {
		return false, fmt.Errorf("sync telemetry queue directory: %w", err)
	}
	return true, nil
}

// Stats reports the number and serialized size of queued records.
func (q *Queue) Stats() (int, int64, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.pruneExpired(time.Now().UTC()); err != nil {
		return 0, 0, err
	}
	return q.usage()
}

func (q *Queue) pruneExpired(now time.Time) error {
	entries, err := os.ReadDir(q.directory)
	if err != nil {
		return fmt.Errorf("read telemetry queue: %w", err)
	}
	cutoff := now.Add(-q.limits.Retention)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(q.directory, entry.Name())
		record, err := q.read(path)
		if err != nil {
			return err
		}
		if record.CreatedAt.Before(cutoff) {
			if err := os.Remove(path); err != nil {
				return fmt.Errorf("remove expired telemetry: %w", err)
			}
		}
	}
	return nil
}

func (q *Queue) secureRecords() error {
	entries, err := os.ReadDir(q.directory)
	if err != nil {
		return fmt.Errorf("read telemetry queue: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if err := os.Chmod(filepath.Join(q.directory, entry.Name()), 0600); err != nil {
			return fmt.Errorf("secure telemetry queue record %q: %w", entry.Name(), err)
		}
	}
	return nil
}

func (q *Queue) usage() (int, int64, error) {
	entries, err := os.ReadDir(q.directory)
	if err != nil {
		return 0, 0, fmt.Errorf("read telemetry queue: %w", err)
	}
	var count int
	var size int64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return 0, 0, fmt.Errorf("inspect telemetry queue record: %w", err)
		}
		count++
		size += info.Size()
	}
	return count, size, nil
}

func (q *Queue) find(id string) (Record, error) {
	path, err := q.pathForID(id)
	if err != nil {
		return Record{}, err
	}
	return q.read(path)
}

func (q *Queue) pathForID(id string) (string, error) {
	entries, err := os.ReadDir(q.directory)
	if err != nil {
		return "", fmt.Errorf("read telemetry queue: %w", err)
	}
	suffix := "-" + id + ".json"
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), suffix) {
			return filepath.Join(q.directory, entry.Name()), nil
		}
	}
	return "", fs.ErrNotExist
}

func (q *Queue) filename(record Record) string {
	return filepath.Join(q.directory, fmt.Sprintf("%020d-%s.json", record.CreatedAt.UnixNano(), record.ID))
}

func (q *Queue) read(path string) (Record, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Record{}, fmt.Errorf("read telemetry queue record: %w", err)
	}
	var record Record
	if err := json.Unmarshal(data, &record); err != nil {
		return Record{}, fmt.Errorf("decode telemetry queue record %q: %w", filepath.Base(path), err)
	}
	if record.ID == "" || record.CreatedAt.IsZero() || len(record.Payload) == 0 || !json.Valid(record.Payload) {
		return Record{}, fmt.Errorf("invalid telemetry queue record %q", filepath.Base(path))
	}
	return record, nil
}

// NewMessageID returns a collision-resistant random identifier suitable for an envelope ID.
func NewMessageID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", fmt.Errorf("generate telemetry message ID: %w", err)
	}
	return hex.EncodeToString(bytes), nil
}
