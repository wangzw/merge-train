package l3

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/train"
)

type concurrentAPI struct {
	t      *testing.T
	base   string
	client *http.Client
}

func newConcurrentAPI(t *testing.T, h *testkit.Harness) *concurrentAPI {
	t.Helper()
	return &concurrentAPI{
		t:      t,
		base:   h.BaseURL(),
		client: &http.Client{Timeout: testkit.HangTimeout, Transport: &http.Transport{Proxy: nil}},
	}
}

func (a *concurrentAPI) raw(method, path string, payload any) (int, []byte, error) {
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, err
		}
		body = bytes.NewReader(data)
	}
	request, err := http.NewRequest(method, a.base+path, body)
	if err != nil {
		return 0, nil, err
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := a.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, data, nil
}

func (a *concurrentAPI) do(method, path string, payload any) (int, []byte) {
	a.t.Helper()
	status, body, err := a.raw(method, path, payload)
	if err != nil {
		a.t.Fatalf("%s %s: %v", method, path, err)
	}
	return status, body
}

func (a *concurrentAPI) submit(req train.SubmitRequest) (int, []byte) {
	a.t.Helper()
	return a.do(http.MethodPost, "/api/v1/trains/submit", req)
}

func (a *concurrentAPI) syncTarget(target string) {
	a.t.Helper()
	status, body := a.do(http.MethodPost, "/api/v1/trains/"+target+"/sync", nil)
	if status != http.StatusOK {
		a.t.Fatalf("sync %s status = %d body=%s, want 200", target, status, body)
	}
}

func (a *concurrentAPI) status(target string) train.StatusResponse {
	a.t.Helper()
	status, body := a.do(http.MethodGet, "/api/v1/trains/"+target+"/status", nil)
	if status != http.StatusOK {
		a.t.Fatalf("status %s = %d body=%s, want 200", target, status, body)
	}
	var snapshot train.StatusResponse
	if err := json.Unmarshal(body, &snapshot); err != nil {
		a.t.Fatalf("decoding status %s: %v body=%s", target, err, body)
	}
	return snapshot
}

func concurrentSetup(t *testing.T) (*testkit.Harness, *concurrentAPI, string) {
	t.Helper()
	h := testkit.NewHarness(t,
		testkit.WithTier(testkit.TierL3),
		testkit.WithRepoFixture("linear"),
		testkit.WithTimeout(testkit.HangTimeout),
		testkit.WithConfigOverride("train.poll-interval", time.Hour),
	)
	h.Start()
	api := newConcurrentAPI(t, h)
	api.syncTarget("main")
	base, ok := h.Repo().RemoteHead("main")
	if !ok {
		t.Fatal("remote main branch is missing")
	}
	snapshot := api.status("main")
	if snapshot.TargetHead != base || snapshot.NextBase != base || len(snapshot.Segments) != 0 {
		t.Fatalf("initial status = target_head %q next_base %q segments %d, want %q with empty queue", snapshot.TargetHead, snapshot.NextBase, len(snapshot.Segments), base)
	}
	return h, api, base
}

func concurrentProblem(t *testing.T, status int, body []byte, wantStatus int) map[string]any {
	t.Helper()
	if status != wantStatus {
		t.Fatalf("problem status = %d body=%s, want %d", status, body, wantStatus)
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("decoding problem body %q: %v", body, err)
	}
	if doc["type"] != "urn:merge-train:conflict" {
		t.Fatalf("problem type = %v, want urn:merge-train:conflict; body=%s", doc["type"], body)
	}
	return doc
}

func concurrentIntField(t *testing.T, doc map[string]any, key string) int64 {
	t.Helper()
	value, ok := doc[key]
	if !ok {
		t.Fatalf("problem field %q missing in %v", key, doc)
	}
	number, ok := value.(float64)
	if !ok {
		t.Fatalf("problem field %q = %#v, want number", key, value)
	}
	return int64(number)
}

func concurrentDecodeSubmit(t *testing.T, body []byte) train.SubmitResponse {
	t.Helper()
	var response train.SubmitResponse
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decoding submit response %q: %v", body, err)
	}
	return response
}

type concurrentResult struct {
	branch string
	head   string
	status int
	body   []byte
	err    error
}

// TestConcurrentSubmitStaleBaseLinearAndBranchInvariants checks concurrent session submits, stale base, non-linear and merge history, and branch head conflicts.
func TestConcurrentSubmitStaleBaseLinearAndBranchInvariants(t *testing.T) {
	t.Run("simultaneous sessions accept one and rebuild", func(t *testing.T) {
		h, api, base := concurrentSetup(t)
		worktreeA := h.Repo().Worktree("session-a")
		worktreeB := h.Repo().Worktree("session-b")
		branchA := "train/main/concurrent-session-a"
		branchB := "train/main/concurrent-session-b"
		headA := worktreeA.Commit(branchA, map[string]string{"concurrent/a.txt": "session-a\n"})
		headB := worktreeB.Commit(branchB, map[string]string{"concurrent/b.txt": "session-b\n"})

		results := make([]concurrentResult, 2)
		start := make(chan struct{})
		var wait sync.WaitGroup
		sessions := []struct {
			branch string
			head   string
			root   *testkit.Worktree
			tag    string
			user   string
		}{
			{branch: branchA, head: headA, root: worktreeA, tag: "session-a", user: "engineer/session-a"},
			{branch: branchB, head: headB, root: worktreeB, tag: "session-b", user: "engineer/session-b"},
		}
		for i, session := range sessions {
			wait.Add(1)
			go func(index int, current struct {
				branch string
				head   string
				root   *testkit.Worktree
				tag    string
				user   string
			}) {
				defer wait.Done()
				<-start
				current.root.Push(current.branch)
				status, body, err := api.raw(http.MethodPost, "/api/v1/trains/submit", train.SubmitRequest{
					Target:      "main",
					Branch:      current.branch,
					Head:        current.head,
					Base:        base,
					Tag:         current.tag,
					RequestedBy: current.user,
				})
				results[index] = concurrentResult{branch: current.branch, head: current.head, status: status, body: body, err: err}
			}(i, session)
		}
		close(start)
		wait.Wait()

		var winner, loser concurrentResult
		accepted := 0
		conflicted := 0
		for _, result := range results {
			if result.err != nil {
				t.Fatalf("concurrent submit for %s: %v", result.branch, result.err)
			}
			switch result.status {
			case http.StatusOK:
				accepted++
				winner = result
			case http.StatusConflict:
				conflicted++
				loser = result
			default:
				t.Fatalf("concurrent submit for %s status = %d body=%s", result.branch, result.status, result.body)
			}
		}
		if accepted != 1 || conflicted != 1 {
			t.Fatalf("concurrent results: accepted=%d conflicted=%d, want one of each", accepted, conflicted)
		}
		winnerResponse := concurrentDecodeSubmit(t, winner.body)
		if winnerResponse.SegmentID <= 0 || winnerResponse.State != "accepted" || winnerResponse.Position != 1 || len(winnerResponse.VoidedSegments) != 0 || winnerResponse.Cursor <= 0 {
			t.Fatalf("winner response = %+v, want accepted segment at position 1", winnerResponse)
		}
		doc := concurrentProblem(t, loser.status, loser.body, http.StatusConflict)
		if doc["title"] != "base is stale" || doc["detail"] != "base must equal next_base" {
			t.Fatalf("loser problem = %v, want stale base conflict", doc)
		}
		if got := doc["next_base"]; got != winner.head {
			t.Fatalf("loser next_base = %v, want winner head %s", got, winner.head)
		}
		if got := doc["current_target_head"]; got != base {
			t.Fatalf("loser current_target_head = %v, want %s", got, base)
		}

		loserRoot := worktreeA
		if loser.branch == branchB {
			loserRoot = worktreeB
		}
		loserRoot.ResetBranch(loser.branch, winner.head)
		rebuiltHead := loserRoot.Commit(loser.branch, map[string]string{"concurrent/rebuilt.txt": "rebuilt\n"})
		if rebuiltHead == loser.head {
			t.Fatal("rebuilt head equals the stale head")
		}
		loserRoot.Push(loser.branch)
		status, body := api.submit(train.SubmitRequest{
			Target:      "main",
			Branch:      loser.branch,
			Head:        rebuiltHead,
			Base:        winner.head,
			Tag:         "rebuilt",
			RequestedBy: "engineer/session-rebuild",
		})
		if status != http.StatusOK {
			t.Fatalf("rebuilt submit status = %d body=%s, want 200", status, body)
		}
		rebuilt := concurrentDecodeSubmit(t, body)
		if rebuilt.SegmentID <= winnerResponse.SegmentID || rebuilt.State != "accepted" || rebuilt.Position != 2 || len(rebuilt.VoidedSegments) != 0 {
			t.Fatalf("rebuilt response = %+v, want accepted second segment", rebuilt)
		}
		snapshot := api.status("main")
		if snapshot.TargetHead != base || snapshot.NextBase != rebuiltHead || len(snapshot.Segments) != 2 {
			t.Fatalf("status after rebuild = target_head %q next_base %q segments %d", snapshot.TargetHead, snapshot.NextBase, len(snapshot.Segments))
		}
		if snapshot.Segments[0].SegmentID != winnerResponse.SegmentID || snapshot.Segments[0].Head != winner.head || snapshot.Segments[0].Base != base {
			t.Fatalf("first segment = %+v, want winner %+v", snapshot.Segments[0], winner)
		}
		if snapshot.Segments[1].SegmentID != rebuilt.SegmentID || snapshot.Segments[1].Head != rebuiltHead || snapshot.Segments[1].Base != winner.head {
			t.Fatalf("second segment = %+v, want rebuilt head %s", snapshot.Segments[1], rebuiltHead)
		}
	})

	t.Run("reject non-linear history", func(t *testing.T) {
		h, api, base := concurrentSetup(t)
		worktree := h.Repo().Worktree("nonlinear-session")
		winnerBranch := "train/main/concurrent-linear-winner"
		winnerHead := worktree.Commit(winnerBranch, map[string]string{"concurrent/w.txt": "w\n"})
		worktree.Push(winnerBranch)
		status, body := api.submit(train.SubmitRequest{
			Target:      "main",
			Branch:      winnerBranch,
			Head:        winnerHead,
			Base:        base,
			RequestedBy: "session-linear",
		})
		if status != http.StatusOK {
			t.Fatalf("winner submit status = %d body=%s, want 200", status, body)
		}

		nonlinearBranch := "train/main/concurrent-nonlinear"
		worktree.ResetBranch(nonlinearBranch, base)
		nonlinearHead := worktree.Commit(nonlinearBranch, map[string]string{"concurrent/nonlinear.txt": "diverged\n"})
		worktree.Push(nonlinearBranch)
		before := api.status("main")
		status, body = api.submit(train.SubmitRequest{
			Target:      "main",
			Branch:      nonlinearBranch,
			Head:        nonlinearHead,
			Base:        winnerHead,
			RequestedBy: "session-nonlinear",
		})
		doc := concurrentProblem(t, status, body, http.StatusConflict)
		if doc["title"] != "head is not a linear descendant of base" || doc["detail"] != "base must be an ancestor of head" {
			t.Fatalf("non-linear problem = %v, want linear descendant conflict", doc)
		}
		after := api.status("main")
		if after.Cursor != before.Cursor || len(after.Segments) != 1 || after.Segments[0].Head != winnerHead || after.NextBase != winnerHead {
			t.Fatalf("status changed after non-linear rejection: before=%+v after=%+v", before, after)
		}
	})

	t.Run("reject merge commit", func(t *testing.T) {
		h, api, base := concurrentSetup(t)
		worktree := h.Repo().Worktree("merge-commit-session")
		sideBranch := "concurrent-side"
		worktree.ResetBranch(sideBranch, base)
		worktree.Commit(sideBranch, map[string]string{"concurrent/side.txt": "side\n"})
		worktree.Push(sideBranch)
		mergeBranch := "train/main/concurrent-merge"
		worktree.ResetBranch(mergeBranch, base)
		mainSide := worktree.Commit(mergeBranch, map[string]string{"concurrent/main.txt": "main\n"})
		mergeHead := worktree.Merge(sideBranch, mergeBranch)
		if mergeHead == mainSide {
			t.Fatal("merge did not create a merge commit")
		}
		worktree.Push(mergeBranch)
		before := api.status("main")
		status, body := api.submit(train.SubmitRequest{
			Target:      "main",
			Branch:      mergeBranch,
			Head:        mergeHead,
			Base:        base,
			RequestedBy: "session-merge",
		})
		doc := concurrentProblem(t, status, body, http.StatusConflict)
		if doc["title"] != "history contains a merge commit" || doc["detail"] != "base..head must not contain merge commits" {
			t.Fatalf("merge commit problem = %v, want merge commit conflict", doc)
		}
		after := api.status("main")
		if after.Cursor != before.Cursor || len(after.Segments) != 0 || after.NextBase != base {
			t.Fatalf("status changed after merge commit rejection: before=%+v after=%+v", before, after)
		}
	})

	t.Run("reject branch with changed head", func(t *testing.T) {
		h, api, base := concurrentSetup(t)
		worktree := h.Repo().Worktree("same-branch-session")
		branch := "train/main/concurrent-same"
		head1 := worktree.Commit(branch, map[string]string{"concurrent/same.txt": "one\n"})
		worktree.Push(branch)
		status, body := api.submit(train.SubmitRequest{
			Target:      "main",
			Branch:      branch,
			Head:        head1,
			Base:        base,
			Tag:         "first",
			RequestedBy: "session-same",
		})
		if status != http.StatusOK {
			t.Fatalf("first submit status = %d body=%s, want 200", status, body)
		}
		head2 := worktree.Commit(branch, map[string]string{"concurrent/same.txt": "two\n"})
		worktree.Push(branch)
		before := api.status("main")

		status, body = api.submit(train.SubmitRequest{
			Target:      "main",
			Branch:      branch,
			Head:        head1,
			Base:        head1,
			RequestedBy: "session-same",
		})
		doc := concurrentProblem(t, status, body, http.StatusConflict)
		if doc["title"] != "head mismatch" || doc["detail"] != "submitted head does not match the remote branch head" {
			t.Fatalf("actual head problem = %v, want head mismatch conflict", doc)
		}
		if got := doc["actual_head"]; got != head2 {
			t.Fatalf("actual_head = %v, want %s", got, head2)
		}
		firstID := before.Segments[0].SegmentID
		if got := concurrentIntField(t, doc, "branch_in_flight"); got != firstID {
			t.Fatalf("head mismatch branch_in_flight = %d, want %d", got, firstID)
		}
		afterHeadMismatch := api.status("main")
		if afterHeadMismatch.Cursor != before.Cursor || len(afterHeadMismatch.Segments) != 1 {
			t.Fatalf("status changed after head mismatch: before=%+v after=%+v", before, afterHeadMismatch)
		}

		status, body = api.submit(train.SubmitRequest{
			Target:      "main",
			Branch:      branch,
			Head:        head2,
			Base:        head1,
			RequestedBy: "session-same",
		})
		doc = concurrentProblem(t, status, body, http.StatusConflict)
		if doc["title"] != "branch is already in flight" || doc["detail"] != "branch already has an open segment" {
			t.Fatalf("branch in flight problem = %v, want branch in flight conflict", doc)
		}
		if got := concurrentIntField(t, doc, "branch_in_flight"); got != firstID {
			t.Fatalf("branch_in_flight = %d, want %d", got, firstID)
		}
		after := api.status("main")
		if after.Cursor != before.Cursor || len(after.Segments) != 1 || after.Segments[0].SegmentID != firstID || after.Segments[0].Head != head1 || after.NextBase != head1 {
			t.Fatalf("status changed after branch in flight rejection: before=%+v after=%+v", before, after)
		}
		if after.Segments[0].Branch != branch {
			t.Fatalf("open segment branch = %q, want %q", after.Segments[0].Branch, branch)
		}
	})
}
