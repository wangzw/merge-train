package l2

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

var statusAvailabilityHTTPClient = &http.Client{Transport: &http.Transport{Proxy: nil}}

func statusAvailabilityBranchRequests(h *testkit.Harness, path string) int {
	count := 0
	for _, request := range h.GitHub().Requests() {
		if request.Method == http.MethodGet && request.Path == path {
			count++
		}
	}
	return count
}

func TestStatusReturnsWhileGitHubRequestIsSlow(t *testing.T) {
	h := frStartHarness(t)
	frPrepareTarget(t, h, "main")
	before := frStatus(t, h, "main")

	const branchPath = "/repos/example/project/git/ref/heads/main"
	const slowDelay = 4 * time.Second
	const statusBudget = 2 * time.Second
	syncWait := slowDelay + testkit.HangTimeout
	beforeRequests := statusAvailabilityBranchRequests(h, branchPath)
	h.GitHub().Inject(testkit.Fault{
		Endpoint: "GET " + branchPath,
		Delay:    slowDelay,
		Times:    1,
	})

	var syncErr error
	syncDone := make(chan struct{})
	go func() {
		defer close(syncDone)
		ctx, cancel := context.WithTimeout(context.Background(), testkit.HangTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.BaseURL()+frTargetPath("main", "/sync"), nil)
		if err != nil {
			syncErr = err
			return
		}
		resp, err := statusAvailabilityHTTPClient.Do(req)
		if err != nil {
			syncErr = err
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			syncErr = fmt.Errorf("POST train.sync status = %d", resp.StatusCode)
		}
	}()
	t.Cleanup(func() {
		select {
		case <-syncDone:
			if syncErr != nil {
				t.Errorf("slow train.sync error: %v", syncErr)
			}
		case <-time.After(syncWait):
			t.Errorf("slow train.sync did not finish within %s", syncWait)
		}
	})

	h.Eventually(testkit.HangTimeout, func() bool {
		return statusAvailabilityBranchRequests(h, branchPath) > beforeRequests
	})

	req, err := http.NewRequest(http.MethodGet, h.BaseURL()+frTargetPath("main", "/status"), nil)
	if err != nil {
		t.Fatalf("building train.status request: %v", err)
	}
	statusCtx, cancel := context.WithTimeout(context.Background(), statusBudget)
	defer cancel()
	started := time.Now()
	resp, err := statusAvailabilityHTTPClient.Do(req.WithContext(statusCtx))
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("GET train.status while GitHub request is delayed: %v after %s", err, elapsed)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("reading train.status response: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET train.status status = %d, body=%s", resp.StatusCode, body)
	}
	var view frStatusView
	if err := json.Unmarshal(body, &view); err != nil {
		t.Fatalf("decoding train.status response %s: %v", body, err)
	}
	if view.Target != "main" {
		t.Errorf("train.status target = %q, want main", view.Target)
	}
	if view.TargetHead != before.TargetHead || view.NextBase != before.NextBase {
		t.Errorf("train.status head/next_base = %q/%q, want pre-block %q/%q", view.TargetHead, view.NextBase, before.TargetHead, before.NextBase)
	}
}
