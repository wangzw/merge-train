package l2

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/testkit"
)

// TestAbandonedCancelStillVoidsSegmentWithoutCancellationLog checks that a cancel whose caller disconnects after its transaction passed the last context check still commits and logs no caller cancellation.
func TestAbandonedCancelStillVoidsSegmentWithoutCancellationLog(t *testing.T) {
	h := frStartHarness(t)
	base := frPrepareTarget(t, h, "main")
	wt := h.Repo().Worktree("given-up-cancel")
	branch := "train/main/given-up"
	head := wt.Commit(branch, map[string]string{"given-up.txt": "given-up\n"})
	wt.Push(branch)
	id := frSubmitSegment(t, h, "main", branch, head, base, "issue-83")
	h.WaitIdle()
	baseline := len(cancelLogLines(t, h))

	atUpdate := make(chan struct{})
	allowUpdate := make(chan struct{})
	var allowOnce sync.Once
	allow := func() { allowOnce.Do(func() { close(allowUpdate) }) }
	t.Cleanup(allow)
	var updateOnce sync.Once
	hookName := "test:l2_abandoned_cancel_update"
	if err := h.ServiceDB().Callback().Update().Before("gorm:update").Register(hookName, func(tx *gorm.DB) {
		if tx == nil || tx.Statement == nil || tx.Statement.Table != "segments" {
			return
		}
		updateOnce.Do(func() {
			close(atUpdate)
			<-allowUpdate
		})
	}); err != nil {
		t.Fatalf("registering update callback: %v", err)
	}

	cancelCtx, cancelClient := context.WithCancel(context.Background())
	defer cancelClient()
	url := fmt.Sprintf("%s/api/v1/trains/segments/%d/cancel", h.BaseURL(), id)
	req, err := http.NewRequestWithContext(cancelCtx, http.MethodPost, url,
		strings.NewReader(`{"reason":"withdraw","requested_by":"engineer/session-a"}`))
	if err != nil {
		t.Fatalf("building cancel request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Transport: &http.Transport{Proxy: nil}}
	defer client.CloseIdleConnections()
	clientDone := make(chan error, 1)
	go func() {
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
		clientDone <- err
	}()
	select {
	case <-atUpdate:
	case err := <-clientDone:
		t.Fatalf("cancel request ended before starting its transaction: %v", err)
	case <-time.After(testkit.HangTimeout):
		t.Fatal("cancel transaction did not reach the segment update")
	}
	cancelClient()
	select {
	case <-clientDone:
	case <-time.After(testkit.HangTimeout):
		t.Fatal("cancel HTTP client did not disconnect")
	}
	time.Sleep(300 * time.Millisecond)
	allow()
	h.Eventually(testkit.HangTimeout, func() bool {
		return frDBState(t, h, id) == "voided"
	})
	h.WaitIdle()
	var nextBase string
	if err := h.ReadOnlyDB().QueryRow("SELECT next_base FROM targets WHERE repo = ? AND target = ?", "example/project", "main").Scan(&nextBase); err != nil {
		t.Fatalf("reading next_base after abandoned cancel: %v", err)
	}
	if nextBase != base {
		t.Errorf("next_base after abandoned cancel = %q, want %q", nextBase, base)
	}

	lines := cancelLogLines(t, h)
	if len(lines) < baseline {
		t.Fatalf("log shrank from %d to %d lines", baseline, len(lines))
	}
	for _, line := range lines[baseline:] {
		var record cancelLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decoding log line %q: %v", line, err)
		}
		if record.Module == "train" && record.Msg == "train request canceled by caller" {
			t.Fatalf("abandoned cancel that committed logged caller cancellation: %s", line)
		}
	}
}
