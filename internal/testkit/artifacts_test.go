package testkit

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/train"
)

// TestArtifactsCopyOnStop checks artifact path layout, copied files and per-test sequence numbers.
func TestArtifactsCopyOnStop(t *testing.T) {
	artifactRoot := t.TempDir()
	t.Setenv("MERGE_TRAIN_TEST_ARTIFACTS", artifactRoot)

	h := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.Service().TickNow(ctx, "main"); err != nil {
		t.Fatalf("TickNow: %v", err)
	}
	if _, err := h.Service().Pause(ctx, train.PauseRequest{Target: "main", Reason: "snapshot", RequestedBy: "ops"}); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	sandboxRoot := filepath.Dir(h.ProjectDir())
	h.Stop()

	dest := filepath.Join(artifactRoot, h.packageTag, sanitizeArtifactPart(t.Name()), "1")
	for _, name := range []string{"state.db", "logs/daemon.log", "fake-requests.json", "events-tail.json", "diagnostics.txt"} {
		path := filepath.Join(dest, filepath.FromSlash(name))
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("artifact %s: %v", path, err)
		}
		if info.Size() == 0 {
			t.Fatalf("artifact %s is empty", path)
		}
	}
	logData, err := os.ReadFile(filepath.Join(dest, "logs", "daemon.log"))
	if err != nil || !strings.Contains(string(logData), "testkit harness starting") {
		t.Fatalf("copied log = %q, err=%v", logData, err)
	}
	requestData, err := os.ReadFile(filepath.Join(dest, "fake-requests.json"))
	if err != nil {
		t.Fatalf("read requests artifact: %v", err)
	}
	var requests []map[string]any
	if err := json.Unmarshal(requestData, &requests); err != nil {
		t.Fatalf("decode requests artifact: %v", err)
	}
	if len(requests) == 0 || !strings.Contains(string(requestData), "/repos/example/project/") {
		t.Fatalf("requests artifact = %s", requestData)
	}
	eventData, err := os.ReadFile(filepath.Join(dest, "events-tail.json"))
	if err != nil {
		t.Fatalf("read events artifact: %v", err)
	}
	var events []json.RawMessage
	if err := json.Unmarshal(eventData, &events); err != nil {
		t.Fatalf("decode events artifact: %v", err)
	}
	if len(events) == 0 || !strings.Contains(string(eventData), "target_paused") {
		t.Fatalf("events artifact = %s", eventData)
	}
	diagnosticData, err := os.ReadFile(filepath.Join(dest, "diagnostics.txt"))
	if err != nil || !strings.Contains(string(diagnosticData), "target=main") {
		t.Fatalf("diagnostics artifact = %s, err=%v", diagnosticData, err)
	}
	if _, err := os.Stat(sandboxRoot); err != nil {
		t.Fatalf("sandbox temp directory was changed by artifact copying: %v", err)
	}

	h2 := startHarness(t, WithTier(TierL1), WithTimeout(5*time.Second))
	h2.Stop()
	dest2 := filepath.Join(artifactRoot, h2.packageTag, sanitizeArtifactPart(t.Name()), "2")
	if _, err := os.Stat(filepath.Join(dest2, "state.db")); err != nil {
		t.Fatalf("second artifact sequence directory: %v", err)
	}
}
