package host

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// TestRuntimeWriteRecord checks the runtime record fields, JSON key names, UTC timestamp format and trailing newline.
func TestRuntimeWriteRecord(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	rec := runtimeRecord{
		PID:       4242,
		Project:   root,
		Address:   "127.0.0.1:41731",
		MCPURL:    "http://127.0.0.1:41731/mcp/train",
		StartedAt: "2026-12-14T10:00:02Z",
		Version:   "0.1.0",
	}
	if err := writeRuntimeRecord(paths, rec); err != nil {
		t.Fatalf("writeRuntimeRecord: %v", err)
	}
	data, err := os.ReadFile(paths.Runtime)
	if err != nil {
		t.Fatalf("read runtime record: %v", err)
	}
	if !bytes.HasSuffix(data, []byte("\n")) {
		t.Fatalf("runtime record does not end with newline: %q", string(data))
	}
	var got runtimeRecord
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal runtime record: %v", err)
	}
	if got != rec {
		t.Fatalf("runtime record = %+v, want %+v", got, rec)
	}
	if _, err := time.Parse(time.RFC3339, got.StartedAt); err != nil {
		t.Fatalf("started_at %q is not RFC3339: %v", got.StartedAt, err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal runtime record object: %v", err)
	}
	wantKeys := []string{"pid", "project", "address", "mcp_url", "started_at", "version"}
	if len(raw) != len(wantKeys) {
		t.Fatalf("runtime record keys = %v, want %v", raw, wantKeys)
	}
	for _, key := range wantKeys {
		if _, ok := raw[key]; !ok {
			t.Fatalf("runtime record missing key %q in %v", key, raw)
		}
	}
	if entries := pathsReadDirNames(t, paths.Dir); !reflect.DeepEqual(entries, []string{"runtime.json"}) {
		t.Fatalf("runtime dir entries = %v, want [runtime.json]", entries)
	}

	short := runtimeRecord{
		PID:       1,
		Project:   "/p",
		Address:   "127.0.0.1:1",
		MCPURL:    "http://127.0.0.1:1/mcp/train",
		StartedAt: "2026-12-14T10:00:03Z",
		Version:   "0.1.0",
	}
	if err := writeRuntimeRecord(paths, short); err != nil {
		t.Fatalf("overwrite runtime record: %v", err)
	}
	data, err = os.ReadFile(paths.Runtime)
	if err != nil {
		t.Fatalf("read overwritten runtime record: %v", err)
	}
	got = runtimeRecord{}
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal overwritten runtime record: %v", err)
	}
	if got != short {
		t.Fatalf("overwritten runtime record = %+v, want %+v", got, short)
	}
	if entries := pathsReadDirNames(t, paths.Dir); !reflect.DeepEqual(entries, []string{"runtime.json"}) {
		t.Fatalf("runtime dir entries after overwrite = %v, want [runtime.json]", entries)
	}
}

// TestRuntimeWriteRecordMissingDir checks that writing fails without creating a record when the runtime directory is absent.
func TestRuntimeWriteRecordMissingDir(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := writeRuntimeRecord(paths, runtimeRecord{PID: 4242}); err == nil {
		t.Fatal("writeRuntimeRecord succeeded without runtime directory")
	}
	if _, err := os.Stat(paths.Runtime); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat runtime record: err = %v, want not exist", err)
	}
}

// TestRuntimeWriteRecordRenameFailureCleansTempFile checks that a rename failure leaves no temporary file behind.
func TestRuntimeWriteRecordRenameFailureCleansTempFile(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	if err := os.Mkdir(paths.Runtime, 0o755); err != nil {
		t.Fatalf("create directory at runtime record path: %v", err)
	}
	if err := writeRuntimeRecord(paths, runtimeRecord{PID: 4242}); err == nil {
		t.Fatal("writeRuntimeRecord succeeded when runtime record path is a directory")
	}
	if entries := pathsReadDirNames(t, paths.Dir); !reflect.DeepEqual(entries, []string{"runtime.json"}) {
		t.Fatalf("runtime dir entries = %v, want [runtime.json]", entries)
	}
}

// TestRuntimeRemoveRecord checks that removing existing, missing and repeatedly removed runtime records succeeds.
func TestRuntimeRemoveRecord(t *testing.T) {
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := ensureRuntimeDir(paths); err != nil {
		t.Fatalf("ensureRuntimeDir: %v", err)
	}
	if err := removeRuntimeRecord(paths); err != nil {
		t.Fatalf("remove absent runtime record: %v", err)
	}
	if err := writeRuntimeRecord(paths, runtimeRecord{
		PID:       4242,
		Project:   root,
		Address:   "127.0.0.1:41731",
		MCPURL:    "http://127.0.0.1:41731/mcp/train",
		StartedAt: "2026-12-14T10:00:02Z",
		Version:   "0.1.0",
	}); err != nil {
		t.Fatalf("writeRuntimeRecord: %v", err)
	}
	if err := removeRuntimeRecord(paths); err != nil {
		t.Fatalf("remove runtime record: %v", err)
	}
	if _, err := os.Stat(paths.Runtime); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat removed runtime record: err = %v, want not exist", err)
	}
	if err := removeRuntimeRecord(paths); err != nil {
		t.Fatalf("remove already absent runtime record: %v", err)
	}
	if entries := pathsReadDirNames(t, paths.Dir); len(entries) != 0 {
		t.Fatalf("runtime dir entries = %v, want empty", entries)
	}
}
