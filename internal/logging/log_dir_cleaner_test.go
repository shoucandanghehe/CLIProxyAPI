package logging

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestEnforceLogDirSizeLimitDeletesOldest(t *testing.T) {
	dir := t.TempDir()

	writeLogFile(t, filepath.Join(dir, "old.log"), 60, time.Unix(1, 0))
	writeLogFile(t, filepath.Join(dir, "mid.log"), 60, time.Unix(2, 0))
	protected := filepath.Join(dir, "main.log")
	writeLogFile(t, protected, 60, time.Unix(3, 0))

	deleted, err := enforceLogDirSizeLimit(dir, 120, protected)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("expected 1 deleted file, got %d", deleted)
	}

	if _, err := os.Stat(filepath.Join(dir, "old.log")); !os.IsNotExist(err) {
		t.Fatalf("expected old.log to be removed, stat error: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "mid.log")); err != nil {
		t.Fatalf("expected mid.log to remain, stat error: %v", err)
	}
	if _, err := os.Stat(protected); err != nil {
		t.Fatalf("expected protected main.log to remain, stat error: %v", err)
	}
}

func TestEnforceLogDirSizeLimitSkipsProtected(t *testing.T) {
	dir := t.TempDir()

	protected := filepath.Join(dir, "main.log")
	writeLogFile(t, protected, 200, time.Unix(1, 0))
	writeLogFile(t, filepath.Join(dir, "other.log"), 50, time.Unix(2, 0))

	deleted, err := enforceLogDirSizeLimit(dir, 100, protected)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("expected 1 deleted file, got %d", deleted)
	}

	if _, err := os.Stat(protected); err != nil {
		t.Fatalf("expected protected main.log to remain, stat error: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "other.log")); !os.IsNotExist(err) {
		t.Fatalf("expected other.log to be removed, stat error: %v", err)
	}
}

func TestRequestLogPartsSurviveOnlyWhileActive(t *testing.T) {
	dir := t.TempDir()
	active, err := NewFileBodySourceInDir(dir, "api-request")
	if err != nil {
		t.Fatal(err)
	}
	defer active.Cleanup()
	if err := active.AppendBytes(make([]byte, 80)); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(dir, "request-log-parts-api-response-123")
	if err := os.Mkdir(stale, 0700); err != nil {
		t.Fatal(err)
	}
	writeLogFile(t, filepath.Join(stale, "part-456.tmp"), 30, time.Unix(1, 0))
	other := filepath.Join(dir, "request-log-parts-api-request-789")
	if err := os.Mkdir(other, 0700); err != nil {
		t.Fatal(err)
	}
	writeLogFile(t, filepath.Join(other, "unrelated.txt"), 10, time.Unix(1, 0))
	NewFileRequestLogger(true, dir, "", 0)
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("abandoned parts still present: %v", err)
	}
	if _, err := os.Stat(filepath.Join(other, "unrelated.txt")); err != nil {
		t.Fatal(err)
	}
	writeLogFile(t, filepath.Join(dir, "old.log"), 30, time.Unix(1, 0))
	writeLogFile(t, filepath.Join(dir, "response-body-123.tmp"), 25, time.Unix(2, 0))
	publishing, err := os.Create(filepath.Join(dir, "merging.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer publishing.Close()
	defer protectPublishingLog(publishing)()
	if _, err := publishing.WriteString("writing"); err != nil {
		t.Fatal(err)
	}
	if deleted, err := enforceLogDirSizeLimit(dir, 120, ""); err != nil || deleted != 1 {
		t.Fatalf("deleted %d completed logs, want 1: %v", deleted, err)
	}
	if data, err := active.Bytes(); err != nil || len(data) != 80 {
		t.Fatalf("active source lost: %d bytes, %v", len(data), err)
	}
	if deleted, err := enforceLogDirSizeLimit(dir, 1, ""); err != nil || deleted != 0 {
		t.Fatalf("evicted an active log: %d, %v", deleted, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "response-body-123.tmp")); err != nil {
		t.Fatal(err)
	}
}

func writeLogFile(t *testing.T, path string, size int, modTime time.Time) {
	t.Helper()

	data := make([]byte, size)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := os.Chtimes(path, modTime, modTime); err != nil {
		t.Fatalf("set times: %v", err)
	}
}
