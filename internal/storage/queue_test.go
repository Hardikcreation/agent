package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testLimits() Limits {
	return Limits{MaximumBytes: 1 << 20, MaximumRecords: 10, Retention: time.Hour}
}

func TestQueuePersistsRecordsInTimestampOrderAcrossOpen(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "queue")
	queue, err := Open(directory, testLimits())
	if err != nil {
		t.Fatal(err)
	}
	older := time.Now().UTC().Add(-time.Minute)
	if _, err := queue.Enqueue("second", older.Add(time.Second), []byte(`{"value":2}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Enqueue("first", older, []byte(`{"value":1}`)); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(directory, testLimits())
	if err != nil {
		t.Fatal(err)
	}
	records, err := reopened.Pending()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[0].ID != "first" || records[1].ID != "second" {
		t.Fatalf("Pending() order = %#v", records)
	}
	info, err := os.Stat(directory)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0700 {
		t.Errorf("queue directory mode = %o, want 700", info.Mode().Perm())
	}
}

func TestQueueAcknowledgementRemovesOnlyMatchingRecord(t *testing.T) {
	queue, err := Open(filepath.Join(t.TempDir(), "queue"), testLimits())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Enqueue("keep", time.Now(), []byte(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	removed, err := queue.Acknowledge("unknown")
	if err != nil || removed {
		t.Fatalf("Acknowledge(unknown) = %v, %v", removed, err)
	}
	removed, err = queue.Acknowledge("keep")
	if err != nil || !removed {
		t.Fatalf("Acknowledge(keep) = %v, %v", removed, err)
	}
	got, err := queue.Pending()
	if err != nil || len(got) != 0 {
		t.Fatalf("Pending() = %#v, %v", got, err)
	}
}

func TestQueueDuplicateIDIsIdempotentButConflictingPayloadFails(t *testing.T) {
	queue, err := Open(filepath.Join(t.TempDir(), "queue"), testLimits())
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	if _, err := queue.Enqueue("same", at, []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Enqueue("same", at, []byte(`{"v":1}`)); err != nil {
		t.Fatalf("identical duplicate: %v", err)
	}
	if _, err := queue.Enqueue("same", at, []byte(`{"v":2}`)); err == nil {
		t.Fatal("conflicting duplicate should fail")
	}
	count, _, err := queue.Stats()
	if err != nil || count != 1 {
		t.Fatalf("Stats() = %d, %v", count, err)
	}
}

func TestQueueEnforcesRecordAndByteLimits(t *testing.T) {
	limits := testLimits()
	limits.MaximumRecords = 1
	queue, err := Open(filepath.Join(t.TempDir(), "queue"), limits)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Enqueue("one", time.Now(), []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Enqueue("two", time.Now(), []byte(`{"v":2}`)); err == nil {
		t.Fatal("queue should reject a record above count limit")
	}
	limits.MaximumBytes = 1
	queue, err = Open(filepath.Join(t.TempDir(), "small"), limits)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Enqueue("large", time.Now(), []byte(`{"v":1}`)); err == nil {
		t.Fatal("queue should reject a record above byte limit")
	}
}

func TestQueueExpiresOldRecords(t *testing.T) {
	limits := testLimits()
	limits.Retention = time.Minute
	queue, err := Open(filepath.Join(t.TempDir(), "queue"), limits)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Enqueue("old", time.Now().Add(-2*time.Minute), []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	got, err := queue.Pending()
	if err != nil || len(got) != 0 {
		t.Fatalf("Pending() after retention = %#v, %v", got, err)
	}
}

func TestNewMessageIDIsUnique(t *testing.T) {
	first, err := NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	if first == second || len(first) != 32 {
		t.Fatalf("message IDs = %q, %q", first, second)
	}
}
