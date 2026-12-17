package testkit_test

import (
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/assert"
	"github.com/wangzw/merge-train/internal/testkit/clock"
	"github.com/wangzw/merge-train/internal/testkit/github"
	"github.com/wangzw/merge-train/internal/testkit/repo"
)

var (
	_ testkit.FakeGitHub       = github.FakeGitHub{}
	_ testkit.Repo             = repo.Repo{}
	_ testkit.Clock            = clock.Clock{}
	_ testkit.Request          = github.Request{}
	_ testkit.Fault            = github.Fault{}
	_ testkit.RequiredCheck    = github.RequiredCheck{}
	_ testkit.CheckRun         = github.CheckRun{}
	_ testkit.CheckRunOutput   = github.CheckRunOutput{}
	_ testkit.Status           = github.Status{}
	_ testkit.WorkflowRun      = github.WorkflowRun{}
	_ testkit.Job              = github.Job{}
	_ testkit.Step             = github.Step{}
	_ testkit.Runner           = github.Runner{}
	_ testkit.HookPoint        = github.HookBefore
	_ testkit.FakeGitHubConfig = github.Config{}
	_ testkit.RepoOption       = repo.RepoOption(nil)
	_ testkit.Worktree         = repo.Worktree{}
	_ testkit.Event            = assert.Event{}
)

// TestRootNewClock checks that the root clock alias preserves virtual time, waits and advancement.
func TestRootNewClock(t *testing.T) {
	start := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	c := testkit.NewClock(start)
	if !c.Now().Equal(start) {
		t.Fatalf("Now() = %v, want %v", c.Now(), start)
	}
	ch := c.After(time.Minute)
	c.Advance(time.Minute)
	select {
	case got := <-ch:
		if !got.Equal(start.Add(time.Minute)) {
			t.Fatalf("After received %v, want %v", got, start.Add(time.Minute))
		}
	default:
		t.Fatal("After channel is not ready after Advance")
	}
	if !c.Now().Equal(start.Add(time.Minute)) {
		t.Fatalf("Now() after Advance = %v, want %v", c.Now(), start.Add(time.Minute))
	}
}

// TestRootNewRepoDelegates checks that the root repository constructor and option alias delegate to the repo fixture.
func TestRootNewRepoDelegates(t *testing.T) {
	root := filepath.Join(t.TempDir(), "sandbox")
	r := testkit.NewRepo(t, repo.WithRoot(root))
	if r.RemoteURL() != filepath.Join(root, "remote.git") {
		t.Fatalf("RemoteURL() = %q", r.RemoteURL())
	}
	if r.ProjectDir() != filepath.Join(root, "project") {
		t.Fatalf("ProjectDir() = %q", r.ProjectDir())
	}
	sha := r.Commit("main", map[string]string{"README.md": "root fixture\n"})
	if got := r.Head("main"); got != sha {
		t.Fatalf("Head(main) = %s, want %s", got, sha)
	}
	r.Push("main")
	remote, ok := r.RemoteHead("main")
	if !ok || remote != sha {
		t.Fatalf("RemoteHead(main) = %q, %v, want %s", remote, ok, sha)
	}
	w := r.Worktree("session-a")
	var _ testkit.Worktree = *w
	if w.Path() != filepath.Join(root, "sessions", "session-a") {
		t.Fatalf("Worktree.Path() = %q", w.Path())
	}
	if got := w.Head("main"); got != sha {
		t.Fatalf("Worktree.Head(main) = %s, want %s", got, sha)
	}
}

// TestRootNewFakeGitHubDelegates checks that the root fake constructor serves scripted state over loopback HTTP.
func TestRootNewFakeGitHubDelegates(t *testing.T) {
	f := testkit.NewFakeGitHub(testkit.FakeGitHubConfig{Owner: "example", Repo: "project"})
	t.Cleanup(f.Close)
	f.SetRunners(testkit.Runner{ID: 7, Name: "runner-7", Status: "online", Labels: []string{"linux"}})
	baseURL := f.URL()
	if !strings.HasPrefix(baseURL, "http://127.0.0.1:") {
		t.Fatalf("URL() = %q, want a loopback ephemeral address", baseURL)
	}
	transport := &http.Transport{Proxy: nil}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Timeout: testkit.HangTimeout, Transport: transport}
	resp, err := client.Get(baseURL + "/repos/example/project/actions/runners")
	if err != nil {
		t.Fatalf("GET runners: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read runners response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("runners status = %d, want 200", resp.StatusCode)
	}
	if !strings.Contains(string(body), "runner-7") {
		t.Fatalf("runners response does not contain scripted runner: %s", body)
	}
}

// TestRootEventuallyDelegates checks that the root Eventually wrapper runs a satisfied condition.
func TestRootEventuallyDelegates(t *testing.T) {
	calls := 0
	testkit.Eventually(t, testkit.HangTimeout, func() bool {
		calls++
		return true
	})
	if calls != 1 {
		t.Fatalf("condition called %d times, want 1", calls)
	}
}

// TestRootRequireEventDelegates checks that the root RequireEvent wrapper matches events by type and predicate.
func TestRootRequireEventDelegates(t *testing.T) {
	segmentID := int64(42)
	events := []testkit.Event{
		{ID: 1, Type: "segment_accepted", SegmentID: &segmentID},
		{ID: 2, Type: "segment_passed"},
	}
	testkit.RequireEvent(t, events, "segment_accepted", func(event testkit.Event) bool {
		return event.ID == 1 && event.SegmentID != nil && *event.SegmentID == segmentID
	})
	testkit.RequireEvent(t, events, "segment_passed", nil)
}

// TestRootRequireRequestsDelegates checks that the root RequireRequests wrapper matches requests recorded by the fake.
func TestRootRequireRequestsDelegates(t *testing.T) {
	f := testkit.NewFakeGitHub(testkit.FakeGitHubConfig{Owner: "example", Repo: "project"})
	t.Cleanup(f.Close)
	transport := &http.Transport{Proxy: nil}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Timeout: testkit.HangTimeout, Transport: transport}
	resp, err := client.Get(f.URL() + "/repos/example/project/actions/runners")
	if err != nil {
		t.Fatalf("GET runners: %v", err)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatalf("read runners response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("runners status = %d, want 200", resp.StatusCode)
	}
	testkit.RequireRequests(t, f, []testkit.Request{
		{
			Method: http.MethodGet,
			Path:   "/repos/example/project/actions/runners",
			Route:  "/repos/example/project/actions/runners",
		},
	})
	requests := f.Requests()
	if len(requests) != 1 || requests[0].Status != http.StatusOK {
		t.Fatalf("recorded requests = %#v, want one 200 request", requests)
	}
}
