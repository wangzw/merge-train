package train

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func linearHasCommit(t *testing.T, dir, sha string) bool {
	t.Helper()
	cmd := exec.Command("git", "cat-file", "-e", sha+"^{commit}")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_TERMINAL_PROMPT=0",
	)
	return cmd.Run() == nil
}

// TestLinearAcceptFetchesCommits checks that linear validation fetches missing base and head commits before checking ancestry.
func TestLinearAcceptFetchesCommits(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	project := fixture.CloneProject()
	seg1 := fixture.CommitBranch(fixture.base, "train/main/1", "fetch1")
	seg2 := fixture.CommitBranch(seg1, "train/main/2", "fetch2")
	if linearHasCommit(t, project, seg2) {
		t.Fatalf("project clone unexpectedly already contains %s before fetch", seg2)
	}

	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/2", seg2)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)

	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/2",
		Head:        seg2,
		Base:        fixture.base,
		Tag:         "linear",
		RequestedBy: "dev",
	}
	resp, err := svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("linear submit with fetch: %v", err)
	}
	if resp.SegmentID != 1 || resp.State != "accepted" || resp.Position != 1 || resp.Cursor == 0 {
		t.Errorf("linear submit response = %+v", resp)
	}
	if !linearHasCommit(t, project, seg2) {
		t.Errorf("project clone still lacks fetched head %s after submit", seg2)
	}
	target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	if target.NextBase != seg2 {
		t.Errorf("next_base = %q, want %q", target.NextBase, seg2)
	}
	events := submitStoredEvents(t, db, "acme/app", "main")
	if len(events) != 1 || events[0].Type != "segment_accepted" {
		t.Fatalf("events = %+v, want one segment_accepted", events)
	}
	payload := submitStoredPayload(t, events[0])
	if payload["tag"] != "linear" || payload["requested_by"] != "dev" || payload["head"] != seg2 || payload["base"] != fixture.base {
		t.Errorf("accepted payload = %v", payload)
	}
}

// TestLinearAcceptsLocalRepository checks that linear validation accepts a linear descendant history in a local repository.
func TestLinearAcceptsLocalRepository(t *testing.T) {
	repo := newTestGitRepo(t)
	base := repo.Commit("base", map[string]string{"base.txt": "base\n"})
	repo.MustRun("checkout", "-q", "-b", "train/main/local", base)
	head := repo.Commit("local", map[string]string{"local.txt": "local\n"})

	gh := newFakeGitHub()
	gh.setBranch("main", base)
	gh.setBranch("train/main/local", head)
	svc, _, _ := newSubmitTestEnv(t, supportTestConfig(), gh, repo.Dir())
	submitRegisterTarget(t, svc, gh, "main", base)

	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/local",
		Head:        head,
		Base:        base,
		RequestedBy: "dev",
	}
	resp, err := svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("linear submit in local repository: %v", err)
	}
	if resp.SegmentID != 1 || resp.Position != 1 || resp.State != "accepted" {
		t.Errorf("local linear response = %+v", resp)
	}
}

// TestLinearRejectsNonDescendant checks that linear validation rejects a head that is not a descendant of base.
func TestLinearRejectsNonDescendant(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	seg1 := fixture.CommitBranch(fixture.base, "train/main/1", "desc1")
	sibling := fixture.CommitBranch(fixture.base, "train/main/other", "desc2")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/1", seg1)
	gh.setBranch("train/main/other", sibling)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)

	first := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/1",
		Head:        seg1,
		Base:        fixture.base,
		RequestedBy: "dev",
	}
	if _, err := svc.Submit(context.Background(), first); err != nil {
		t.Fatalf("submitting first segment: %v", err)
	}
	second := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/other",
		Head:        sibling,
		Base:        seg1,
		RequestedBy: "dev",
	}
	_, err := svc.Submit(context.Background(), second)
	perr := submitCheckProblem(t, err, 409, "conflict")
	if len(perr.Ext) != 0 {
		t.Errorf("normal non-descendant conflict extensions = %v, want none", perr.Ext)
	}
	target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	if target.NextBase != seg1 {
		t.Errorf("next_base = %q, want %q", target.NextBase, seg1)
	}
	if got := submitTestCount(t, db, "segments"); got != 1 {
		t.Errorf("segments = %d, want 1", got)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
}

// TestLinearRejectsMergeCommit checks that linear validation rejects history containing a merge commit.
func TestLinearRejectsMergeCommit(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	mergeHead := fixture.MergeBranch(fixture.base, "train/main/merge", "merge")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/merge", mergeHead)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)

	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/merge",
		Head:        mergeHead,
		Base:        fixture.base,
		RequestedBy: "dev",
	}
	_, err := svc.Submit(context.Background(), req)
	perr := submitCheckProblem(t, err, 409, "conflict")
	if len(perr.Ext) != 0 {
		t.Errorf("normal merge conflict extensions = %v, want none", perr.Ext)
	}
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	if got := submitTestCount(t, db, "events"); got != 0 {
		t.Errorf("events = %d, want 0", got)
	}
	target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	if target.NextBase != fixture.base {
		t.Errorf("next_base = %q, want %q", target.NextBase, fixture.base)
	}
}

// TestLinearUrgentFailureCarriesNextBaseAndInsertPoints checks that urgent linear-validation conflicts include next_base and insert_points.
func TestLinearUrgentFailureCarriesNextBaseAndInsertPoints(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	seg1 := fixture.CommitBranch(fixture.base, "train/main/1", "urg1")
	sibling := fixture.CommitBranch(fixture.base, "train/main/other", "urg2")
	mergeHead := fixture.MergeBranch(fixture.base, "train/main/merge", "urgmerge")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/1", seg1)
	gh.setBranch("train/main/other", sibling)
	gh.setBranch("train/main/merge", mergeHead)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)

	first := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/1",
		Head:        seg1,
		Base:        fixture.base,
		RequestedBy: "dev",
	}
	if _, err := svc.Submit(context.Background(), first); err != nil {
		t.Fatalf("submitting first segment: %v", err)
	}

	nonDescendant := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/other",
		Head:        sibling,
		Base:        seg1,
		RequestedBy: "alice",
		Mode:        "urgent",
		Reason:      "hotfix",
	}
	_, err := svc.Submit(context.Background(), nonDescendant)
	perr := submitCheckProblem(t, err, 409, "conflict")
	if got := submitExtString(t, perr.Ext, "next_base"); got != seg1 {
		t.Errorf("non-descendant urgent next_base = %q, want %q", got, seg1)
	}
	points := submitExtStrings(t, perr.Ext, "insert_points")
	if !submitStringsEqual(points, []string{fixture.base, seg1}) {
		t.Errorf("non-descendant urgent insert_points = %v", points)
	}
	if len(perr.Ext) != 2 {
		t.Errorf("non-descendant urgent extensions = %v, want next_base and insert_points only", perr.Ext)
	}

	mergeUrgent := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/merge",
		Head:        mergeHead,
		Base:        fixture.base,
		RequestedBy: "alice",
		Mode:        "urgent",
		Reason:      "hotfix with merge",
	}
	_, err = svc.Submit(context.Background(), mergeUrgent)
	perr = submitCheckProblem(t, err, 409, "conflict")
	if got := submitExtString(t, perr.Ext, "next_base"); got != seg1 {
		t.Errorf("merge urgent next_base = %q, want %q", got, seg1)
	}
	points = submitExtStrings(t, perr.Ext, "insert_points")
	if !submitStringsEqual(points, []string{fixture.base, seg1}) {
		t.Errorf("merge urgent insert_points = %v", points)
	}
	if len(perr.Ext) != 2 {
		t.Errorf("merge urgent extensions = %v, want next_base and insert_points only", perr.Ext)
	}

	if got := submitTestCount(t, db, "segments"); got != 1 {
		t.Errorf("segments = %d, want 1", got)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
	target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	if target.NextBase != seg1 {
		t.Errorf("next_base after urgent linear conflicts = %q, want %q", target.NextBase, seg1)
	}
}

// TestLinearIgnoresHostileGitConfigAndEnvironment checks that git validation isolates itself from repository config and inherited GIT_ environment.
func TestLinearIgnoresHostileGitConfigAndEnvironment(t *testing.T) {
	submitIsolated := func(t *testing.T, configure func(*testing.T)) {
		t.Helper()
		fixture := newSubmitGitFixture(t)
		project := fixture.CloneProject()
		seg := fixture.CommitBranch(fixture.base, "train/main/1", "isolated")
		gh := newFakeGitHub()
		gh.setBranch("main", fixture.base)
		gh.setBranch("train/main/1", seg)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		configure(t)
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        seg,
			Base:        fixture.base,
			RequestedBy: "dev",
		})
		if err != nil {
			t.Fatalf("submit under hostile git environment: %v", err)
		}
		if resp.SegmentID != 1 || resp.State != "accepted" {
			t.Errorf("submit response = %+v, want accepted segment 1", resp)
		}
		target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
		if err != nil || !found {
			t.Fatalf("loading target: found=%v err=%v", found, err)
		}
		if target.NextBase != seg {
			t.Errorf("next_base = %q, want %q", target.NextBase, seg)
		}
	}

	t.Run("hostile user and system config", func(t *testing.T) {
		submitIsolated(t, func(t *testing.T) {
			dir := t.TempDir()
			hostile := "[protocol \"file\"]\n\tallow = never\n[url \"https://invalid.example/\"]\n\tinsteadOf = /\n"
			userConfig := filepath.Join(dir, ".gitconfig")
			if err := os.WriteFile(userConfig, []byte(hostile), 0o600); err != nil {
				t.Fatalf("writing hostile user config: %v", err)
			}
			systemConfig := filepath.Join(dir, "system.gitconfig")
			if err := os.WriteFile(systemConfig, []byte(hostile), 0o600); err != nil {
				t.Fatalf("writing hostile system config: %v", err)
			}
			t.Setenv("HOME", dir)
			t.Setenv("GIT_CONFIG_GLOBAL", userConfig)
			t.Setenv("GIT_CONFIG_SYSTEM", systemConfig)
			t.Setenv("GIT_CONFIG_NOSYSTEM", "0")
		})
	})

	t.Run("ambient git dir and work tree", func(t *testing.T) {
		submitIsolated(t, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("GIT_DIR", filepath.Join(dir, "bogus.git"))
			t.Setenv("GIT_WORK_TREE", filepath.Join(dir, "bogus-worktree"))
			t.Setenv("GIT_INDEX_FILE", filepath.Join(dir, "bogus-index"))
		})
	})
}

// TestLinearGitFailureReturnsGitHubError checks that an unexpected git execution failure during linear validation returns 502 github-error and logs one WARN with the git error text.
func TestLinearGitFailureReturnsGitHubError(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	head := strings.Repeat("2", 40)
	gh := newFakeGitHub()
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, t.TempDir())
	capture := &captureLogHandler{}
	svc.logger = slog.New(capture)
	submitRegisterTarget(t, svc, gh, "main", targetHead)
	gh.setBranch("train/main/seg", head)
	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/seg",
		Head:        head,
		Base:        targetHead,
		RequestedBy: "dev",
	}
	_, err := svc.Submit(context.Background(), req)
	perr := submitCheckProblem(t, err, http.StatusBadGateway, "github-error")
	if perr.Title != "linear validation failed" || perr.Detail != "could not validate linear history" {
		t.Errorf("problem title/detail = %q/%q, want linear validation failed/could not validate linear history", perr.Title, perr.Detail)
	}
	if len(perr.Ext) != 0 {
		t.Errorf("git failure problem extensions = %v, want none", perr.Ext)
	}
	if strings.Contains(perr.Detail, "repository root") {
		t.Errorf("problem detail = %q, must not include the git error text", perr.Detail)
	}
	if got := submitTestCount(t, db, "segments"); got != 0 {
		t.Errorf("segments = %d, want 0", got)
	}
	if got := submitTestCount(t, db, "events"); got != 0 {
		t.Errorf("events = %d, want 0", got)
	}
	records := capture.snapshot()
	if len(records) != 1 {
		t.Fatalf("git failure logged %d records, want 1: %#v", len(records), records)
	}
	if records[0].level != slog.LevelWarn {
		t.Errorf("git failure log level = %s, want WARN (record %#v)", records[0].level, records[0])
	}
	if !strings.Contains(records[0].attrs["error"], "not a git repository") {
		t.Errorf("git failure log error attribute = %q, want git error text", records[0].attrs["error"])
	}
}
