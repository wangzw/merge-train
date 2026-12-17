package l2

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type normalFlowLogRecord struct {
	Level string `json:"level"`
	Msg   string `json:"msg"`
}

// TestNormalFlowLogsNoError checks a normal first-start, submit, check ingestion and landing flow writes no ERROR log records.
func TestNormalFlowLogsNoError(t *testing.T) {
	h := frStartHarness(t)
	base := frPrepareTarget(t, h, "main")
	id, head, pr := frCreateCheckingSegment(t, h, "main", "normal-flow", "train/main/normal-flow", base, "normal-flow", nil)
	frScriptPassedRun(t, h, head, pr, 4101, 4102, 4103)
	frSync(t, h, "main")
	if state := frDBState(t, h, id); state != "landed" {
		t.Fatalf("segment %d state = %q, want landed", id, state)
	}

	logPath := filepath.Join(h.ProjectDir(), ".merge-train", "logs", "daemon.log")
	file, err := os.Open(logPath)
	if err != nil {
		t.Fatalf("opening log file %s: %v", logPath, err)
	}
	defer func() { _ = file.Close() }()

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var errors []string
	records := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		records++
		var record normalFlowLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decoding log line %q: %v", line, err)
		}
		if strings.EqualFold(record.Level, "ERROR") {
			errors = append(errors, line)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("reading log file %s: %v", logPath, err)
	}
	if records == 0 {
		t.Fatalf("log file %s has no records", logPath)
	}
	if len(errors) != 0 {
		t.Fatalf("normal flow wrote %d ERROR log records:\n%s", len(errors), strings.Join(errors, "\n"))
	}
}
