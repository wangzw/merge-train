package l2

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

const tickReadsTargetBranchPath = "/repos/example/project/git/ref/heads/main"

func tickReadsBranchRequests(h *testkit.Harness, path string) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodGet && request.Path == path {
			count++
		}
	}
	return count
}

type tickReadsCancelResponse struct {
	VoidedSegments []int64 `json:"voided_segments"`
}

// TestCancelReturnsWhileSyncTargetHeadReadIsSlow checks that an HTTP cancel does not wait for a train.sync whose target head read is delayed by a GitHub fault.
func TestCancelReturnsWhileSyncTargetHeadReadIsSlow(t *testing.T) {
	h := frStartHarness(t)
	base := frPrepareTarget(t, h, "main")
	const branch = "train/main/tick-slow-cancel"
	worktree := h.Repo().Worktree("tick-slow-cancel")
	head := worktree.Commit(branch, map[string]string{"tick-slow-cancel.txt": "slow\n"})
	worktree.Push(branch)
	id := frSubmitSegment(t, h, "main", branch, head, base, "tick-slow-cancel")

	const slowDelay = 10 * time.Second
	const cancelBudget = 2 * time.Second
	before := tickReadsBranchRequests(h, tickReadsTargetBranchPath)
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "GET " + tickReadsTargetBranchPath,
		Delay:    slowDelay,
		Times:    1,
	})

	var syncErr error
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		ctx, cancel := context.WithTimeout(context.Background(), slowDelay+testkit.HangTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL()+frTargetPath("main", "/sync"), nil)
		if err != nil {
			syncErr = fmt.Errorf("building train.sync request: %w", err)
			return
		}
		resp, err := frHTTPClient.Do(req)
		if err != nil {
			syncErr = fmt.Errorf("POST train.sync: %w", err)
			return
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			syncErr = fmt.Errorf("reading train.sync response: %w", readErr)
			return
		}
		if resp.StatusCode != http.StatusOK {
			syncErr = fmt.Errorf("POST train.sync status = %d, body=%s", resp.StatusCode, body)
		}
	}()
	var waitSyncOnce sync.Once
	waitSync := func() {
		waitSyncOnce.Do(func() {
			select {
			case <-syncDone:
			case <-time.After(slowDelay + testkit.HangTimeout):
				t.Errorf("slow train.sync did not finish within %s", slowDelay+testkit.HangTimeout)
			}
		})
	}
	t.Cleanup(func() {
		waitSync()
		if syncErr != nil {
			t.Errorf("slow train.sync error: %v", syncErr)
		}
	})

	h.Eventually(testkit.HangTimeout, func() bool {
		return tickReadsBranchRequests(h, tickReadsTargetBranchPath) > before
	})

	cancelPayload, err := json.Marshal(map[string]any{
		"reason":       "stop while sync reads target head",
		"requested_by": "ops",
	})
	if err != nil {
		t.Fatalf("encoding cancel payload: %v", err)
	}
	cancelCtx, cancel := context.WithTimeout(context.Background(), cancelBudget)
	defer cancel()
	cancelReq, err := http.NewRequestWithContext(cancelCtx, http.MethodPost,
		h.BaseURL()+fmt.Sprintf("/api/v1/trains/segments/%d/cancel", id), bytes.NewReader(cancelPayload))
	if err != nil {
		t.Fatalf("building cancel request: %v", err)
	}
	cancelReq.Header.Set("Content-Type", "application/json")
	started := time.Now()
	cancelResp, err := frHTTPClient.Do(cancelReq)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("POST cancel while train.sync reads target head took %s and failed: %v", elapsed, err)
	}
	cancelBody, readErr := io.ReadAll(cancelResp.Body)
	_ = cancelResp.Body.Close()
	if readErr != nil {
		t.Fatalf("reading cancel response: %v", readErr)
	}
	if cancelResp.StatusCode != http.StatusOK {
		t.Fatalf("POST cancel status = %d after %s, want 200, body=%s", cancelResp.StatusCode, elapsed, cancelBody)
	}
	if elapsed > cancelBudget {
		t.Fatalf("POST cancel returned after %s, want within %s", elapsed, cancelBudget)
	}
	var decoded tickReadsCancelResponse
	if err := json.Unmarshal(cancelBody, &decoded); err != nil {
		t.Fatalf("decoding cancel response %s: %v", cancelBody, err)
	}
	if len(decoded.VoidedSegments) != 1 || decoded.VoidedSegments[0] != id {
		t.Errorf("cancel voided_segments = %v, want [%d]", decoded.VoidedSegments, id)
	}
	if state := frDBState(t, h, id); state != "voided" {
		t.Errorf("segment %d state after cancel = %q, want voided", id, state)
	}
	waitSync()
	if syncErr != nil {
		t.Fatalf("slow train.sync error: %v", syncErr)
	}
	h.WaitIdle()
}
