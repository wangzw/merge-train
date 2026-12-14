package github

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/clock"
	"github.com/wangzw/merge-train/internal/testkit/repo"
)

type checksTestCheckRun struct {
	ID         int64   `json:"id"`
	Name       string  `json:"name"`
	Status     string  `json:"status"`
	Conclusion *string `json:"conclusion"`
	App        struct {
		ID int64 `json:"id"`
	} `json:"app"`
	CheckSuite struct {
		ID int64 `json:"id"`
	} `json:"check_suite"`
	HeadSHA     string  `json:"head_sha"`
	StartedAt   *string `json:"started_at"`
	CompletedAt *string `json:"completed_at"`
	DetailsURL  string  `json:"details_url"`
	Output      struct {
		Title   string `json:"title"`
		Summary string `json:"summary"`
	} `json:"output"`
}

type checksTestCheckRunsResponse struct {
	TotalCount int                  `json:"total_count"`
	CheckRuns  []checksTestCheckRun `json:"check_runs"`
}

type checksTestStatus struct {
	ID          int64  `json:"id"`
	Context     string `json:"context"`
	State       string `json:"state"`
	Description string `json:"description"`
	TargetURL   string `json:"target_url"`
	CreatedAt   string `json:"created_at"`
}

type checksTestCombinedStatus struct {
	State      string             `json:"state"`
	TotalCount int                `json:"total_count"`
	Statuses   []checksTestStatus `json:"statuses"`
}

var checksTestStrongETag = regexp.MustCompile(`^"[0-9a-f]{64}"$`)

func checksTestDecodeCheckRuns(t *testing.T, f *FakeGitHub, path string) (checksTestCheckRunsResponse, *http.Response) {
	t.Helper()
	resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, body = %q", path, resp.StatusCode, body)
	}
	var decoded checksTestCheckRunsResponse
	coreDecodeBody(t, body, &decoded)
	return decoded, resp
}

func checksTestDecodeCombined(t *testing.T, f *FakeGitHub, path string) (checksTestCombinedStatus, *http.Response) {
	t.Helper()
	resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, body = %q", path, resp.StatusCode, body)
	}
	var decoded checksTestCombinedStatus
	coreDecodeBody(t, body, &decoded)
	return decoded, resp
}

func checksTestIDs(runs []checksTestCheckRun) []int64 {
	ids := make([]int64, len(runs))
	for i, run := range runs {
		ids[i] = run.ID
	}
	return ids
}

func checksTestRequireIDs(t *testing.T, got checksTestCheckRunsResponse, want []int64) {
	t.Helper()
	if got.TotalCount != len(want) {
		t.Fatalf("total_count = %d, want %d (runs=%v)", got.TotalCount, len(want), checksTestIDs(got.CheckRuns))
	}
	if !reflect.DeepEqual(checksTestIDs(got.CheckRuns), want) {
		t.Fatalf("check-run ids = %v, want %v", checksTestIDs(got.CheckRuns), want)
	}
}

func checksTestFindRun(t *testing.T, runs []checksTestCheckRun, id int64) checksTestCheckRun {
	t.Helper()
	for _, run := range runs {
		if run.ID == id {
			return run
		}
	}
	t.Fatalf("check-run %d not found in %+v", id, runs)
	return checksTestCheckRun{}
}

// TestCheckRunsListFiltersAndOnlineShape checks check-run list filtering, latest selection, wire field shape, defaults and request recording.
func TestCheckRunsListFiltersAndOnlineShape(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	head := "head-a"
	input := []CheckRun{
		{
			ID:           101,
			Name:         "build",
			Status:       "completed",
			Conclusion:   "success",
			AppID:        11,
			CheckSuiteID: 501,
			StartedAt:    start.Add(-10 * time.Minute),
			CompletedAt:  start.Add(-8 * time.Minute),
			DetailsURL:   "https://example.test/checks/101",
			Output:       CheckRunOutput{Title: "Build", Summary: "all good"},
		},
		{
			ID:           102,
			Name:         "build",
			Status:       "completed",
			Conclusion:   "failure",
			AppID:        22,
			CheckSuiteID: 502,
			StartedAt:    start.Add(-5 * time.Minute),
			CompletedAt:  start.Add(-4 * time.Minute),
		},
		{
			ID:           103,
			Name:         "test",
			Status:       "in_progress",
			AppID:        11,
			CheckSuiteID: 501,
			StartedAt:    start.Add(-3 * time.Minute),
		},
		{
			ID:           104,
			Name:         "build",
			Status:       "completed",
			Conclusion:   "success",
			AppID:        11,
			CheckSuiteID: 503,
			StartedAt:    start.Add(-time.Minute),
			CompletedAt:  start.Add(-30 * time.Second),
		},
		{
			ID:           105,
			Name:         "build",
			Status:       "completed",
			Conclusion:   "success",
			AppID:        11,
			CheckSuiteID: 504,
			StartedAt:    start.Add(-time.Minute),
			CompletedAt:  start.Add(-30 * time.Second),
		},
	}
	f.SetChecks(head, input...)
	input[0].Name = "mutated"
	input[0].AppID = 999
	input[0].Output.Title = "mutated"
	f.SetChecks("head-default", CheckRun{ID: 201, Name: "default", Status: "completed", Conclusion: "success"})

	all, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs")
	checksTestRequireIDs(t, all, []int64{101, 102, 103, 104, 105})

	run101 := checksTestFindRun(t, all.CheckRuns, 101)
	if run101.Name != "build" || run101.Status != "completed" {
		t.Fatalf("run101 basic fields = %+v", run101)
	}
	if run101.Conclusion == nil || *run101.Conclusion != "success" {
		t.Fatalf("run101 conclusion = %v", run101.Conclusion)
	}
	if run101.App.ID != 11 || run101.CheckSuite.ID != 501 || run101.HeadSHA != head {
		t.Fatalf("run101 identity fields = %+v", run101)
	}
	if run101.StartedAt == nil || *run101.StartedAt != formatTimestamp(start.Add(-10*time.Minute)) {
		t.Fatalf("run101 started_at = %v", run101.StartedAt)
	}
	if run101.CompletedAt == nil || *run101.CompletedAt != formatTimestamp(start.Add(-8*time.Minute)) {
		t.Fatalf("run101 completed_at = %v", run101.CompletedAt)
	}
	if run101.DetailsURL != "https://example.test/checks/101" || run101.Output.Title != "Build" || run101.Output.Summary != "all good" {
		t.Fatalf("run101 details/output = %+v", run101)
	}

	run103 := checksTestFindRun(t, all.CheckRuns, 103)
	if run103.Conclusion != nil || run103.CompletedAt != nil {
		t.Fatalf("in-progress run conclusion/completed_at = %v/%v, want nil/nil", run103.Conclusion, run103.CompletedAt)
	}
	if run103.StartedAt == nil || *run103.StartedAt != formatTimestamp(start.Add(-3*time.Minute)) {
		t.Fatalf("in-progress run started_at = %v", run103.StartedAt)
	}

	defaults, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/head-default/check-runs")
	checksTestRequireIDs(t, defaults, []int64{201})
	defaultRun := defaults.CheckRuns[0]
	if defaultRun.HeadSHA != "head-default" {
		t.Fatalf("default head_sha = %q", defaultRun.HeadSHA)
	}
	if defaultRun.StartedAt == nil || *defaultRun.StartedAt != formatTimestamp(start) {
		t.Fatalf("default started_at = %v, want %s", defaultRun.StartedAt, formatTimestamp(start))
	}
	if defaultRun.CompletedAt == nil || *defaultRun.CompletedAt != formatTimestamp(start) {
		t.Fatalf("default completed_at = %v, want %s", defaultRun.CompletedAt, formatTimestamp(start))
	}

	byName, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?check_name=build")
	checksTestRequireIDs(t, byName, []int64{101, 102, 104, 105})
	byApp, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?app_id=11")
	checksTestRequireIDs(t, byApp, []int64{101, 103, 104, 105})
	byBoth, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?check_name=build&app_id=11")
	checksTestRequireIDs(t, byBoth, []int64{101, 104, 105})
	noMatch, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?check_name=test&app_id=22")
	checksTestRequireIDs(t, noMatch, []int64{})
	if noMatch.CheckRuns == nil {
		t.Fatal("empty check_runs decoded as null, want []")
	}

	latest, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?filter=latest")
	checksTestRequireIDs(t, latest, []int64{103, 105})
	latestBuild, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?check_name=build&filter=latest")
	checksTestRequireIDs(t, latestBuild, []int64{105})
	latestApp, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?app_id=22&filter=latest")
	checksTestRequireIDs(t, latestApp, []int64{102})

	badApp, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs?app_id=not-an-int")
	checksTestRequireIDs(t, badApp, []int64{})
	unknownHead, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/no-such-head/check-runs")
	checksTestRequireIDs(t, unknownHead, []int64{})
	if unknownHead.CheckRuns == nil {
		t.Fatal("unknown head check_runs decoded as null, want []")
	}

	returned := f.store.checksFor(head)
	if len(returned) == 0 {
		t.Fatal("checksFor returned no entries")
	}
	returned[0].Name = "mutated-store"
	returned[0].Output.Title = "mutated-store"
	refetched, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs")
	if got := checksTestFindRun(t, refetched.CheckRuns, 101); got.Name != "build" || got.Output.Title != "Build" {
		t.Fatalf("server state mutated through returned store data: %+v", got)
	}

	requests := f.Requests()
	foundRequest := false
	for _, request := range requests {
		if request.Path != "/repos/acme/project/commits/"+head+"/check-runs" {
			continue
		}
		if request.Route != "/repos/acme/project/commits/{ref}/check-runs" {
			t.Fatalf("check-runs route = %q", request.Route)
		}
		if !request.Modelled || request.Status != http.StatusOK {
			t.Fatalf("check-runs request metadata = %+v", request)
		}
		foundRequest = true
		break
	}
	if !foundRequest {
		t.Fatalf("check-runs request not recorded in %+v", requests)
	}
}

// TestCompleteCheckUsesControlledClockWithoutTouchingOtherEntries checks that CompleteCheck stamps the controlled clock and leaves other entries unchanged.
func TestCompleteCheckUsesControlledClockWithoutTouchingOtherEntries(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	head := "head-complete"
	f.SetChecks(head,
		CheckRun{ID: 1, Name: "build", Status: "in_progress", AppID: 7, CheckSuiteID: 70},
		CheckRun{
			ID:           2,
			Name:         "lint",
			Status:       "completed",
			Conclusion:   "success",
			AppID:        7,
			CheckSuiteID: 70,
			StartedAt:    start.Add(-time.Hour),
			CompletedAt:  start.Add(-50 * time.Minute),
			Output:       CheckRunOutput{Title: "Lint", Summary: "clean"},
		},
	)

	before, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs")
	clk.Advance(5 * time.Minute)
	afterAdvance, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs")
	if !reflect.DeepEqual(before, afterAdvance) {
		t.Fatalf("clock advance alone changed check runs:\nbefore=%+v\nafter=%+v", before, afterAdvance)
	}

	f.CompleteCheck(head, 1, "success")
	completed, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+head+"/check-runs")
	run1 := checksTestFindRun(t, completed.CheckRuns, 1)
	if run1.Status != "completed" || run1.Conclusion == nil || *run1.Conclusion != "success" {
		t.Fatalf("completed check = %+v", run1)
	}
	if run1.StartedAt == nil || *run1.StartedAt != formatTimestamp(start) {
		t.Fatalf("completed check started_at = %v, want original %s", run1.StartedAt, formatTimestamp(start))
	}
	if run1.CompletedAt == nil || *run1.CompletedAt != formatTimestamp(start.Add(5*time.Minute)) {
		t.Fatalf("completed check completed_at = %v, want %s", run1.CompletedAt, formatTimestamp(start.Add(5*time.Minute)))
	}
	run2 := checksTestFindRun(t, completed.CheckRuns, 2)
	if !reflect.DeepEqual(run2, checksTestFindRun(t, before.CheckRuns, 2)) {
		t.Fatalf("CompleteCheck changed other entry:\nbefore=%+v\nafter=%+v", checksTestFindRun(t, before.CheckRuns, 2), run2)
	}
}

// TestCheckRunAndStatusRefResolutionWithSandboxRepo checks branch and slash-branch ref resolution for check-runs and commit statuses against a sandbox repository.
func TestCheckRunAndStatusRefResolutionWithSandboxRepo(t *testing.T) {
	r := repo.NewRepo(t)
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	mainSHA := r.Commit("main", map[string]string{"README.md": "root\n"})
	r.Push("main")
	releaseSHA := r.Commit("release/one", map[string]string{"release.txt": "one\n"})
	r.Push("release/one")
	trainSHA := r.Commit("train/main/2026", map[string]string{"train.txt": "train\n"})
	r.Push("train/main/2026")
	for branch, want := range map[string]string{
		"main":            mainSHA,
		"release/one":     releaseSHA,
		"train/main/2026": trainSHA,
	} {
		got, ok := r.RemoteHead(branch)
		if !ok || got != want {
			t.Fatalf("remote head %q = %q ok=%v, want %q", branch, got, ok, want)
		}
	}

	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) {
		cfg.Remote = r
		cfg.Clock = clk
	})
	f.SetChecks(mainSHA, CheckRun{ID: 1, Name: "ci", Status: "completed", Conclusion: "success"})
	f.SetChecks(releaseSHA, CheckRun{ID: 2, Name: "ci", Status: "completed", Conclusion: "success"})
	f.SetChecks(trainSHA, CheckRun{ID: 3, Name: "ci", Status: "completed", Conclusion: "success"})

	byMain, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/main/check-runs")
	checksTestRequireIDs(t, byMain, []int64{1})
	byRelease, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/release/one/check-runs")
	checksTestRequireIDs(t, byRelease, []int64{2})
	byTrain, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/train/main/2026/check-runs")
	checksTestRequireIDs(t, byTrain, []int64{3})
	byEncoded, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/train%2Fmain%2F2026/check-runs")
	checksTestRequireIDs(t, byEncoded, []int64{3})
	missing, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/no-such-branch/check-runs")
	checksTestRequireIDs(t, missing, []int64{})

	f.SetChecks("main", CheckRun{ID: 9, Name: "literal-key", Status: "completed", Conclusion: "success"})
	literal, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/main/check-runs")
	checksTestRequireIDs(t, literal, []int64{9})
	bySHA, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+mainSHA+"/check-runs")
	checksTestRequireIDs(t, bySHA, []int64{1})

	f.SetCommitStatuses(mainSHA, Status{Context: "ci", State: "success", CreatedAt: start})
	f.SetCommitStatuses(releaseSHA, Status{Context: "release", State: "pending", CreatedAt: start})
	combinedMain, _ := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/main/status")
	if combinedMain.State != "success" || combinedMain.TotalCount != 1 || len(combinedMain.Statuses) != 1 || combinedMain.Statuses[0].Context != "ci" {
		t.Fatalf("branch-resolved combined status = %+v", combinedMain)
	}
	combinedRelease, _ := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/release/one/status")
	if combinedRelease.State != "pending" || combinedRelease.TotalCount != 1 || combinedRelease.Statuses[0].Context != "release" {
		t.Fatalf("branch-resolved release status = %+v", combinedRelease)
	}
	resp, body := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/commits/release/one/statuses", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("branch-resolved statuses status = %d", resp.StatusCode)
	}
	var statuses []checksTestStatus
	coreDecodeBody(t, body, &statuses)
	if len(statuses) != 1 || statuses[0].Context != "release" || statuses[0].State != "pending" {
		t.Fatalf("branch-resolved statuses = %+v", statuses)
	}
}

type checksTestRemote struct {
	mu    sync.Mutex
	heads map[string]string
	calls []string
}

func (r *checksTestRemote) RemoteHead(ref string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, ref)
	sha, ok := r.heads[ref]
	return sha, ok
}

func (r *checksTestRemote) UpdateRemoteRef(string, string) error { return nil }

func (r *checksTestRemote) DeleteRemoteRef(string) error { return nil }

func (r *checksTestRemote) Calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

// TestCheckRunRefResolutionSkipsRemoteForCommitSHA checks that commit SHA refs skip remote lookup while branch refs resolve through it.
func TestCheckRunRefResolutionSkipsRemoteForCommitSHA(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clk := clock.NewClock(start)
	unknownSHA := "0123456789abcdef0123456789abcdef01234567"
	branchSHA := "fedcba9876543210fedcba9876543210fedcba98"
	remote := &checksTestRemote{heads: map[string]string{"feature/topic": branchSHA}}
	f := newCoreTestFake(t, func(cfg *Config) {
		cfg.Remote = remote
		cfg.Clock = clk
	})
	f.SetChecks(branchSHA, CheckRun{ID: 1, Name: "ci", Status: "completed", Conclusion: "success"})
	f.SetCommitStatuses(branchSHA, Status{Context: "ci", State: "success"})

	unknown, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/"+unknownSHA+"/check-runs")
	checksTestRequireIDs(t, unknown, []int64{})
	unknownStatus, _ := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/"+unknownSHA+"/status")
	if unknownStatus.TotalCount != 0 || unknownStatus.State != "pending" {
		t.Fatalf("unknown SHA combined status = %+v", unknownStatus)
	}
	if calls := remote.Calls(); len(calls) != 0 {
		t.Fatalf("remote head called for commit SHA: %v", calls)
	}

	byBranch, _ := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/feature/topic/check-runs")
	checksTestRequireIDs(t, byBranch, []int64{1})
	combined, _ := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/feature/topic/status")
	if combined.TotalCount != 1 || combined.State != "success" {
		t.Fatalf("branch resolved combined status = %+v", combined)
	}
	if calls := remote.Calls(); !reflect.DeepEqual(calls, []string{"feature/topic", "feature/topic"}) {
		t.Fatalf("remote head calls = %v", calls)
	}
}

// TestCheckRunsPaginationAndConditionalRequests checks check-run pagination, link preservation, ETags and conditional 304 responses.
func TestCheckRunsPaginationAndConditionalRequests(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	base, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse fake URL: %v", err)
	}
	runs := make([]CheckRun, 5)
	for i := range runs {
		runs[i] = CheckRun{
			ID:          int64(100 + i),
			Name:        "build",
			Status:      "completed",
			Conclusion:  "success",
			AppID:       3,
			StartedAt:   start.Add(time.Duration(i) * time.Minute),
			CompletedAt: start.Add(time.Duration(i) * time.Minute),
		}
	}
	f.SetChecks("head", runs...)

	path1 := "/repos/acme/project/commits/head/check-runs?check_name=build&tag=keep&per_page=2&page=1"
	page1, resp1 := checksTestDecodeCheckRuns(t, f, path1)
	if page1.TotalCount != 5 || !reflect.DeepEqual(checksTestIDs(page1.CheckRuns), []int64{100, 101}) {
		t.Fatalf("check-runs page1 = %+v", page1)
	}
	etag := resp1.Header.Get("ETag")
	if !checksTestStrongETag.MatchString(etag) {
		t.Fatalf("check-runs ETag = %q", etag)
	}
	links1 := coreParseLinks(t, resp1.Header.Get("Link"))
	if _, ok := links1["prev"]; ok {
		t.Fatalf("page1 has prev link: %v", links1)
	}
	coreRequireLinkQuery(t, links1["next"], base, map[string]string{
		"check_name": "build",
		"tag":        "keep",
		"per_page":   "2",
		"page":       "2",
	})

	notModified, body304 := coreDoRequest(t, f, http.MethodGet, path1, nil, http.Header{"If-None-Match": []string{etag}})
	if notModified.StatusCode != http.StatusNotModified || len(body304) != 0 {
		t.Fatalf("conditional check-runs status=%d body=%q", notModified.StatusCode, body304)
	}
	if got := notModified.Header.Get("ETag"); got != etag {
		t.Fatalf("304 ETag = %q, want %q", got, etag)
	}
	if got := notModified.Header.Get("Link"); got != resp1.Header.Get("Link") {
		t.Fatalf("304 Link = %q, want %q", got, resp1.Header.Get("Link"))
	}

	page2, resp2 := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/head/check-runs?check_name=build&tag=keep&per_page=2&page=2")
	if page2.TotalCount != 5 || !reflect.DeepEqual(checksTestIDs(page2.CheckRuns), []int64{102, 103}) {
		t.Fatalf("check-runs page2 = %+v", page2)
	}
	links2 := coreParseLinks(t, resp2.Header.Get("Link"))
	coreRequireLinkQuery(t, links2["next"], base, map[string]string{"check_name": "build", "tag": "keep", "per_page": "2", "page": "3"})
	coreRequireLinkQuery(t, links2["prev"], base, map[string]string{"check_name": "build", "tag": "keep", "per_page": "2", "page": "1"})

	page3, resp3 := checksTestDecodeCheckRuns(t, f, "/repos/acme/project/commits/head/check-runs?check_name=build&tag=keep&per_page=2&page=3")
	if page3.TotalCount != 5 || !reflect.DeepEqual(checksTestIDs(page3.CheckRuns), []int64{104}) {
		t.Fatalf("check-runs page3 = %+v", page3)
	}
	links3 := coreParseLinks(t, resp3.Header.Get("Link"))
	if _, ok := links3["next"]; ok {
		t.Fatalf("last page has next link: %v", links3)
	}
	coreRequireLinkQuery(t, links3["prev"], base, map[string]string{"check_name": "build", "tag": "keep", "per_page": "2", "page": "2"})
}

// TestCommitStatusEndpointsCombinedStateConsistencyAndPagination checks commit status wire content, combined state, pagination, ETags and update invalidation.
func TestCommitStatusEndpointsCombinedStateConsistencyAndPagination(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	base, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse fake URL: %v", err)
	}
	head := "head-status"
	input := []Status{
		{ID: 201, Context: "build", State: "success", Description: "built", TargetURL: "https://example.test/build", CreatedAt: start.Add(-4 * time.Minute)},
		{ID: 202, Context: "unit", State: "pending", Description: "running", TargetURL: "https://example.test/unit"},
		{ID: 203, Context: "e2e", State: "success", Description: "passed", TargetURL: "https://example.test/e2e", CreatedAt: start.Add(-2 * time.Minute)},
		{ID: 204, Context: "deploy", State: "failure", Description: "failed", TargetURL: "https://example.test/deploy", CreatedAt: start.Add(-time.Minute)},
		{ID: 205, Context: "audit", State: "error", Description: "error", CreatedAt: start.Add(-time.Minute)},
	}
	f.SetCommitStatuses(head, input...)
	input[0].Context = "mutated"

	combined, _ := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/"+head+"/status")
	if combined.State != "failure" || combined.TotalCount != 5 || len(combined.Statuses) != 5 {
		t.Fatalf("combined status = %+v", combined)
	}
	want := []checksTestStatus{
		{ID: 201, Context: "build", State: "success", Description: "built", TargetURL: "https://example.test/build", CreatedAt: formatTimestamp(start.Add(-4 * time.Minute))},
		{ID: 202, Context: "unit", State: "pending", Description: "running", TargetURL: "https://example.test/unit", CreatedAt: formatTimestamp(start)},
		{ID: 203, Context: "e2e", State: "success", Description: "passed", TargetURL: "https://example.test/e2e", CreatedAt: formatTimestamp(start.Add(-2 * time.Minute))},
		{ID: 204, Context: "deploy", State: "failure", Description: "failed", TargetURL: "https://example.test/deploy", CreatedAt: formatTimestamp(start.Add(-time.Minute))},
		{ID: 205, Context: "audit", State: "error", Description: "error", CreatedAt: formatTimestamp(start.Add(-time.Minute))},
	}
	if !reflect.DeepEqual(combined.Statuses, want) {
		t.Fatalf("combined statuses = %+v, want %+v", combined.Statuses, want)
	}

	resp, body := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/commits/"+head+"/statuses", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("statuses status = %d, body = %q", resp.StatusCode, body)
	}
	var list []checksTestStatus
	coreDecodeBody(t, body, &list)
	if !reflect.DeepEqual(list, combined.Statuses) {
		t.Fatalf("statuses list = %+v, want same content as combined %+v", list, combined.Statuses)
	}

	stateCases := []struct {
		head     string
		statuses []Status
		want     string
	}{
		{head: "head-success", statuses: []Status{{Context: "a", State: "success"}, {Context: "b", State: "success"}}, want: "success"},
		{head: "head-pending", statuses: []Status{{Context: "a", State: "success"}, {Context: "b", State: "pending"}}, want: "pending"},
		{head: "head-none", statuses: []Status{}, want: "pending"},
		{head: "head-error", statuses: []Status{{Context: "a", State: "error"}}, want: "failure"},
	}
	for _, tc := range stateCases {
		f.SetCommitStatuses(tc.head, tc.statuses...)
		got, _ := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/"+tc.head+"/status")
		if got.State != tc.want || got.TotalCount != len(tc.statuses) || len(got.Statuses) != len(tc.statuses) {
			t.Fatalf("state case %s = %+v, want state %q total %d", tc.head, got, tc.want, len(tc.statuses))
		}
	}

	statusPath1 := "/repos/acme/project/commits/" + head + "/status?tag=z&per_page=2&page=1"
	page1, resp1 := checksTestDecodeCombined(t, f, statusPath1)
	if page1.State != "failure" || page1.TotalCount != 5 || len(page1.Statuses) != 2 || page1.Statuses[0].Context != "build" || page1.Statuses[1].Context != "unit" {
		t.Fatalf("combined page1 = %+v", page1)
	}
	etag := resp1.Header.Get("ETag")
	if !checksTestStrongETag.MatchString(etag) {
		t.Fatalf("combined ETag = %q", etag)
	}
	links1 := coreParseLinks(t, resp1.Header.Get("Link"))
	if _, ok := links1["prev"]; ok {
		t.Fatalf("combined page1 has prev link: %v", links1)
	}
	coreRequireLinkQuery(t, links1["next"], base, map[string]string{"tag": "z", "per_page": "2", "page": "2"})

	notModified, body304 := coreDoRequest(t, f, http.MethodGet, statusPath1, nil, http.Header{"If-None-Match": []string{etag}})
	if notModified.StatusCode != http.StatusNotModified || len(body304) != 0 {
		t.Fatalf("conditional combined status=%d body=%q", notModified.StatusCode, body304)
	}
	if got := notModified.Header.Get("ETag"); got != etag {
		t.Fatalf("combined 304 ETag = %q, want %q", got, etag)
	}
	if got := notModified.Header.Get("Link"); got != resp1.Header.Get("Link") {
		t.Fatalf("combined 304 Link = %q, want %q", got, resp1.Header.Get("Link"))
	}

	page2, resp2 := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/"+head+"/status?tag=z&per_page=2&page=2")
	if page2.State != "failure" || page2.TotalCount != 5 || len(page2.Statuses) != 2 || page2.Statuses[0].Context != "e2e" || page2.Statuses[1].Context != "deploy" {
		t.Fatalf("combined page2 = %+v", page2)
	}
	links2 := coreParseLinks(t, resp2.Header.Get("Link"))
	coreRequireLinkQuery(t, links2["next"], base, map[string]string{"tag": "z", "per_page": "2", "page": "3"})
	coreRequireLinkQuery(t, links2["prev"], base, map[string]string{"tag": "z", "per_page": "2", "page": "1"})

	page3, resp3 := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/"+head+"/status?tag=z&per_page=2&page=3")
	if page3.TotalCount != 5 || len(page3.Statuses) != 1 || page3.Statuses[0].Context != "audit" {
		t.Fatalf("combined page3 = %+v", page3)
	}
	if _, ok := coreParseLinks(t, resp3.Header.Get("Link"))["next"]; ok {
		t.Fatalf("combined last page has next link: %v", resp3.Header.Get("Link"))
	}

	statusesPath2 := "/repos/acme/project/commits/" + head + "/statuses?tag=w&per_page=2&page=2"
	sResp2, sBody2 := coreDoRequest(t, f, http.MethodGet, statusesPath2, nil, nil)
	if sResp2.StatusCode != http.StatusOK {
		t.Fatalf("statuses page2 status = %d", sResp2.StatusCode)
	}
	var sPage2 []checksTestStatus
	coreDecodeBody(t, sBody2, &sPage2)
	if len(sPage2) != 2 || sPage2[0].Context != "e2e" || sPage2[1].Context != "deploy" {
		t.Fatalf("statuses page2 = %+v", sPage2)
	}
	sETag := sResp2.Header.Get("ETag")
	if !checksTestStrongETag.MatchString(sETag) {
		t.Fatalf("statuses ETag = %q", sETag)
	}
	sLinks := coreParseLinks(t, sResp2.Header.Get("Link"))
	coreRequireLinkQuery(t, sLinks["next"], base, map[string]string{"tag": "w", "per_page": "2", "page": "3"})
	coreRequireLinkQuery(t, sLinks["prev"], base, map[string]string{"tag": "w", "per_page": "2", "page": "1"})
	sNotModified, sBody304 := coreDoRequest(t, f, http.MethodGet, statusesPath2, nil, http.Header{"If-None-Match": []string{sETag}})
	if sNotModified.StatusCode != http.StatusNotModified || len(sBody304) != 0 {
		t.Fatalf("conditional statuses status=%d body=%q", sNotModified.StatusCode, sBody304)
	}
	if got := sNotModified.Header.Get("ETag"); got != sETag {
		t.Fatalf("statuses 304 ETag = %q, want %q", got, sETag)
	}
	if got := sNotModified.Header.Get("Link"); got != sResp2.Header.Get("Link") {
		t.Fatalf("statuses 304 Link = %q, want %q", got, sResp2.Header.Get("Link"))
	}

	f.SetCommitStatuses(head, Status{Context: "build", State: "failure", CreatedAt: start})
	_, changedResp := checksTestDecodeCombined(t, f, statusPath1)
	if changed := changedResp.Header.Get("ETag"); changed == etag {
		t.Fatalf("combined ETag did not change after status update: %q", changed)
	}
}

// TestChecksFaultInjectionUnmodelledAndCopyIsolation checks check endpoint fault injection, unmodelled requests and response copying.
func TestChecksFaultInjectionUnmodelledAndCopyIsolation(t *testing.T) {
	t.Run("faults", func(t *testing.T) {
		start := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
		clk := clock.NewClock(start)
		f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
		f.SetChecks("head", CheckRun{ID: 1, Name: "build", Status: "completed", Conclusion: "success"})
		f.SetCommitStatuses("head", Status{Context: "build", State: "success"})
		f.Inject(Fault{
			Endpoint: "GET /repos/{owner}/{repo}/commits/{ref}/check-runs",
			Status:   http.StatusTooManyRequests,
			Body:     `{"message":"rate limited"}`,
			Headers: map[string]string{
				"Retry-After":           "4",
				"X-RateLimit-Reset":     "1800000000",
				"X-RateLimit-Remaining": "0",
				"X-RateLimit-Limit":     "60",
				"X-RateLimit-Resource":  "core",
			},
			Times: 2,
		})
		f.Inject(Fault{
			Endpoint: "GET /repos/{owner}/{repo}/commits/{ref}/statuses",
			Status:   http.StatusServiceUnavailable,
			Body:     `{"message":"unavailable"}`,
			Times:    1,
		})

		checkPath := "/repos/acme/project/commits/head/check-runs"
		for i := 0; i < 2; i++ {
			resp, body := coreDoRequest(t, f, http.MethodGet, checkPath, nil, nil)
			if resp.StatusCode != http.StatusTooManyRequests || string(body) != `{"message":"rate limited"}` {
				t.Fatalf("fault %d status=%d body=%q", i, resp.StatusCode, body)
			}
			for key, want := range map[string]string{
				"Retry-After":           "4",
				"X-RateLimit-Reset":     "1800000000",
				"X-RateLimit-Remaining": "0",
				"X-RateLimit-Limit":     "60",
				"X-RateLimit-Resource":  "core",
			} {
				if got := resp.Header.Get(key); got != want {
					t.Fatalf("fault %d header %s = %q, want %q", i, key, got, want)
				}
			}
		}
		resp, _ := coreDoRequest(t, f, http.MethodGet, checkPath, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("check-runs after faults status = %d, want 200", resp.StatusCode)
		}

		resp, body := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/commits/head/statuses", nil, nil)
		if resp.StatusCode != http.StatusServiceUnavailable || string(body) != `{"message":"unavailable"}` {
			t.Fatalf("statuses fault status=%d body=%q", resp.StatusCode, body)
		}
		resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/commits/head/statuses", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("statuses after fault status = %d, want 200", resp.StatusCode)
		}
		if left := f.UnconsumedFaults(); len(left) != 0 {
			t.Fatalf("unconsumed faults = %+v", left)
		}
	})

	t.Run("unmodelled", func(t *testing.T) {
		f := newCoreTestFake(t, nil)
		f.SetChecks("head", CheckRun{ID: 1, Name: "build", Status: "completed", Conclusion: "success"})
		resp, _ := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/commits/head/other", nil, nil)
		if resp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("unknown path status = %d, want 501", resp.StatusCode)
		}
		resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/other/project/commits/head/check-runs", nil, nil)
		if resp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("wrong owner status = %d, want 501", resp.StatusCode)
		}
		resp, _ = coreDoRequest(t, f, http.MethodPost, "/repos/acme/project/commits/head/check-runs", []byte(`{}`), nil)
		if resp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("wrong method status = %d, want 501", resp.StatusCode)
		}
		resp, body := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/commits/head/check-runs", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("modelled check-runs status = %d, body=%q", resp.StatusCode, body)
		}
		unmodelled := f.Unmodelled()
		if len(unmodelled) != 3 {
			t.Fatalf("unmodelled count = %d, want 3: %+v", len(unmodelled), unmodelled)
		}
		for i, request := range unmodelled {
			if request.Modelled || request.Route != "" || request.Status != http.StatusNotImplemented {
				t.Fatalf("unmodelled request %d = %+v", i, request)
			}
		}
		if got := unmodelled[0]; got.Method != http.MethodGet || !strings.HasSuffix(got.Path, "/commits/head/other") {
			t.Fatalf("first unmodelled request = %+v", got)
		}
		if got := unmodelled[2]; got.Method != http.MethodPost || string(got.Body) != `{}` {
			t.Fatalf("third unmodelled request = %+v", got)
		}
	})
}

// TestCommitStatusSameTimeTieBreakUsesOriginalID checks that online commit statuses carry their original IDs so same-context same-time ties select the larger ID.
func TestCommitStatusSameTimeTieBreakUsesOriginalID(t *testing.T) {
	start := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	sameTime := start.Add(-time.Minute)
	clk := clock.NewClock(start)
	f := newCoreTestFake(t, func(cfg *Config) { cfg.Clock = clk })
	head := "head-tie"
	f.SetCommitStatuses(head,
		Status{ID: 10, Context: "ci", State: "failure", Description: "lowest-id", CreatedAt: sameTime},
		Status{ID: 30, Context: "ci", State: "success", Description: "largest-id", CreatedAt: sameTime},
		Status{ID: 20, Context: "ci", State: "pending", Description: "middle-id", CreatedAt: sameTime},
		Status{ID: 5, Context: "ci", State: "error", Description: "older", CreatedAt: sameTime.Add(-time.Minute)},
	)

	resp, body := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/commits/"+head+"/statuses", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET statuses status = %d, body=%q", resp.StatusCode, body)
	}
	var statuses []checksTestStatus
	coreDecodeBody(t, body, &statuses)
	if len(statuses) != 4 {
		t.Fatalf("statuses count = %d, want 4: %+v", len(statuses), statuses)
	}
	wantIDs := []int64{10, 30, 20, 5}
	for i, status := range statuses {
		if status.ID != wantIDs[i] {
			t.Fatalf("status[%d] ID = %d, want %d (statuses=%+v)", i, status.ID, wantIDs[i], statuses)
		}
		if i < 3 && status.CreatedAt != formatTimestamp(sameTime) {
			t.Fatalf("status[%d] created_at = %q, want %s", i, status.CreatedAt, formatTimestamp(sameTime))
		}
	}

	parseTime := func(raw string) time.Time {
		t.Helper()
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			t.Fatalf("parse created_at %q: %v", raw, err)
		}
		return parsed
	}
	selected := statuses[0]
	selectedAt := parseTime(selected.CreatedAt)
	for _, candidate := range statuses[1:] {
		candidateAt := parseTime(candidate.CreatedAt)
		if candidateAt.After(selectedAt) || (candidateAt.Equal(selectedAt) && candidate.ID > selected.ID) {
			selected = candidate
			selectedAt = candidateAt
		}
	}
	if selected.ID != 30 || selected.State != "success" || selected.Description != "largest-id" {
		t.Fatalf("tie-break selected = %+v, want ID 30 success", selected)
	}

	combined, _ := checksTestDecodeCombined(t, f, "/repos/acme/project/commits/"+head+"/status")
	if combined.TotalCount != 4 || !reflect.DeepEqual(combined.Statuses, statuses) {
		t.Fatalf("combined statuses = %+v, want %+v", combined.Statuses, statuses)
	}
}

// TestBrokenRemoteCheckHandlersReturn500AndRecordError checks that check-run and status ref handlers return 500 and record remote errors instead of failing the test goroutine.
func TestBrokenRemoteCheckHandlersReturn500AndRecordError(t *testing.T) {
	wantErr := fmt.Errorf("remote git failed")
	f := newCoreTestFake(t, func(cfg *Config) {
		cfg.Remote = &coreTestBrokenRemote{err: wantErr}
	})
	paths := []string{
		"/repos/acme/project/commits/main/check-runs",
		"/repos/acme/project/commits/main/status",
		"/repos/acme/project/commits/main/statuses",
	}
	for _, path := range paths {
		resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("GET %s status = %d, want 500, body=%q", path, resp.StatusCode, body)
		}
		var errBody map[string]string
		coreDecodeBody(t, body, &errBody)
		if !strings.Contains(errBody["message"], wantErr.Error()) {
			t.Fatalf("GET %s error body = %q, want %q", path, body, wantErr)
		}
	}
	errs := f.Errors()
	if len(errs) != len(paths) {
		t.Fatalf("recorded errors = %v, want %d entries", errs, len(paths))
	}
	for _, err := range errs {
		if err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
			t.Fatalf("recorded error = %v, want %q", err, wantErr)
		}
	}
}
