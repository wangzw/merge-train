package train

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/problem"
	testkitrepo "github.com/wangzw/merge-train/internal/testkit/repo"
)

const submitTestGitTimeText = "2026-12-14T09:00:00Z"

func newSubmitTestEnv(t *testing.T, cfg Config, gh *fakeGitHub, repoRoot string) (*Service, *gorm.DB, *testClock) {
	t.Helper()
	if gh == nil {
		gh = newFakeGitHub()
	}
	if repoRoot == "" {
		repoRoot = t.TempDir()
	}
	clk := newTestClock(supportTestTime)
	db := newStoreTestDB(t)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: repoRoot,
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("creating submit test service: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		if err := svc.Stop(ctx); err != nil {
			t.Errorf("stopping submit test service: %v", err)
		}
	})
	return svc, db, clk
}

func submitRegisterTarget(t *testing.T, svc *Service, gh *fakeGitHub, target, head string) *targetActor {
	t.Helper()
	gh.setBranch(target, head)
	actor, perr := svc.actorFor(context.Background(), target, targetAutoRegister)
	if perr != nil {
		t.Fatalf("registering target %s: %v", target, perr)
	}
	return actor
}

func submitCheckProblem(t *testing.T, err error, status int, code string) *problem.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("expected problem %s (%d), got nil error", code, status)
	}
	var perr *problem.Error
	if !errors.As(err, &perr) || perr == nil {
		t.Fatalf("error %v is not *problem.Error", err)
	}
	wantType := problem.ProblemTypePrefix + code
	if perr.Status != status {
		t.Errorf("problem status = %d, want %d (%+v)", perr.Status, status, perr)
	}
	if perr.Type != wantType {
		t.Errorf("problem type = %q, want %q", perr.Type, wantType)
	}
	return perr
}

func submitExtString(t *testing.T, ext problem.Extensions, key string) string {
	t.Helper()
	value, ok := ext[key]
	if !ok {
		t.Fatalf("problem extensions lack %q: %v", key, ext)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("problem extension %q = %#v (%T), want string", key, value, value)
	}
	return text
}

func submitExtInt(t *testing.T, ext problem.Extensions, key string) int {
	t.Helper()
	value, ok := ext[key]
	if !ok {
		t.Fatalf("problem extensions lack %q: %v", key, ext)
	}
	number, ok := value.(int)
	if !ok {
		t.Fatalf("problem extension %q = %#v (%T), want int", key, value, value)
	}
	return number
}

func submitExtInt64(t *testing.T, ext problem.Extensions, key string) int64 {
	t.Helper()
	value, ok := ext[key]
	if !ok {
		t.Fatalf("problem extensions lack %q: %v", key, ext)
	}
	number, ok := value.(int64)
	if !ok {
		t.Fatalf("problem extension %q = %#v (%T), want int64", key, value, value)
	}
	return number
}

func submitExtStrings(t *testing.T, ext problem.Extensions, key string) []string {
	t.Helper()
	value, ok := ext[key]
	if !ok {
		t.Fatalf("problem extensions lack %q: %v", key, ext)
	}
	list, ok := value.([]string)
	if !ok {
		t.Fatalf("problem extension %q = %#v (%T), want []string", key, value, value)
	}
	return list
}

func submitTestCount(t *testing.T, db *gorm.DB, table string) int64 {
	t.Helper()
	var count int64
	if err := db.Table(table).Count(&count).Error; err != nil {
		t.Fatalf("counting %s: %v", table, err)
	}
	return count
}

func submitAssertNoRows(t *testing.T, db *gorm.DB) {
	t.Helper()
	for _, table := range []string{"targets", "segments", "events", "actions"} {
		if count := submitTestCount(t, db, table); count != 0 {
			t.Errorf("%s has %d rows, want 0", table, count)
		}
	}
}

func submitStoredEvents(t *testing.T, db *gorm.DB, repo, target string) []eventRow {
	t.Helper()
	var rows []eventRow
	if err := db.Table("events").
		Where("repo = ? AND target = ?", repo, target).
		Order("id ASC").
		Find(&rows).Error; err != nil {
		t.Fatalf("loading events for %s/%s: %v", repo, target, err)
	}
	return rows
}

func submitStoredPayload(t *testing.T, row eventRow) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal([]byte(row.Payload), &payload); err != nil {
		t.Fatalf("decoding event %d payload: %v", row.ID, err)
	}
	return payload
}

func submitPayloadInt64Slice(t *testing.T, payload map[string]any, key string) []int64 {
	t.Helper()
	value, ok := payload[key]
	if !ok {
		t.Fatalf("payload lacks %q: %v", key, payload)
	}
	items, ok := value.([]any)
	if !ok {
		t.Fatalf("payload %q = %#v (%T), want array", key, value, value)
	}
	out := make([]int64, 0, len(items))
	for _, item := range items {
		number, ok := item.(float64)
		if !ok {
			t.Fatalf("payload %q item = %#v (%T), want number", key, item, item)
		}
		out = append(out, int64(number))
	}
	return out
}

func submitInt64Equal(left, right []int64) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

type submitGitFixture struct {
	t       *testing.T
	remote  string
	source  *testGitRepo
	base    string
	project string
}

func submitGitEnv() []string {
	return append(os.Environ(),
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=Merge Train Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Merge Train Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_AUTHOR_DATE="+submitTestGitTimeText,
		"GIT_COMMITTER_DATE="+submitTestGitTimeText,
	)
}

func submitRunGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = submitGitEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func newSubmitGitFixture(t *testing.T) *submitGitFixture {
	t.Helper()
	bareParent := t.TempDir()
	remoteDir := filepath.Join(bareParent, "remote.git")
	submitRunGit(t, bareParent, "init", "--bare", remoteDir)
	testkitrepo.DisableAutoMaintenance(t, "git", remoteDir, submitGitEnv())
	source := newTestGitRepo(t)
	source.MustRun("remote", "add", "origin", remoteDir)
	base := source.Commit("initial", map[string]string{"README.md": "base\n"})
	source.MustRun("push", "-q", "origin", "main")
	return &submitGitFixture{t: t, remote: remoteDir, source: source, base: base}
}

func (f *submitGitFixture) CloneProject() string {
	f.t.Helper()
	if f.project != "" {
		return f.project
	}
	parent := f.t.TempDir()
	projectDir := filepath.Join(parent, "project")
	submitRunGit(f.t, parent, "clone", "-q", f.remote, projectDir)
	testkitrepo.DisableAutoMaintenance(f.t, "git", projectDir, submitGitEnv())
	f.project = projectDir
	return projectDir
}

func (f *submitGitFixture) CommitBranch(baseRef, branch, label string) string {
	f.t.Helper()
	f.source.MustRun("checkout", "-q", "-b", branch, baseRef)
	head := f.source.Commit("commit "+label, map[string]string{label + ".txt": label + "\n"})
	f.source.MustRun("push", "-q", "origin", branch)
	return head
}

func (f *submitGitFixture) MergeBranch(baseRef, branch, label string) string {
	f.t.Helper()
	sideBranch := "side/" + label
	f.CommitBranch(baseRef, sideBranch, "side-"+label)
	f.source.MustRun("checkout", "-q", "-b", branch, baseRef)
	f.source.Commit("commit "+label, map[string]string{label + ".txt": label + "\n"})
	f.source.MustRun("merge", "--no-ff", "-m", "merge "+label, sideBranch)
	head := f.source.Head()
	f.source.MustRun("push", "-q", "origin", branch)
	return head
}

type submitChainFixture struct {
	*submitGitFixture
	seg1    string
	seg2    string
	seg3    string
	project string
}

func newSubmitChainFixture(t *testing.T) *submitChainFixture {
	t.Helper()
	fi := newSubmitGitFixture(t)
	seg1 := fi.CommitBranch(fi.base, "train/main/1", "seg1")
	seg2 := fi.CommitBranch(seg1, "train/main/2", "seg2")
	seg3 := fi.CommitBranch(seg2, "train/main/3", "seg3")
	project := fi.CloneProject()
	return &submitChainFixture{submitGitFixture: fi, seg1: seg1, seg2: seg2, seg3: seg3, project: project}
}

func (c *submitChainFixture) githubBranches() *fakeGitHub {
	gh := newFakeGitHub()
	gh.setBranch("main", c.base)
	gh.setBranch("train/main/1", c.seg1)
	gh.setBranch("train/main/2", c.seg2)
	gh.setBranch("train/main/3", c.seg3)
	return gh
}

func (c *submitChainFixture) env(t *testing.T, cfg Config) (*Service, *gorm.DB, *fakeGitHub) {
	t.Helper()
	gh := c.githubBranches()
	svc, db, _ := newSubmitTestEnv(t, cfg, gh, c.project)
	return svc, db, gh
}

// TestSubmitRequestValidation checks missing or malformed submit fields and mode values are rejected with invalid-request.
func TestSubmitRequestValidation(t *testing.T) {
	validHead := strings.Repeat("a", 40)
	validBase := strings.Repeat("b", 40)
	baseReq := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/seg",
		Head:        validHead,
		Base:        validBase,
		Tag:         "issue-1",
		RequestedBy: "dev",
	}
	cases := []struct {
		name   string
		mutate func(*SubmitRequest)
	}{
		{"missing target", func(r *SubmitRequest) { r.Target = "" }},
		{"missing branch", func(r *SubmitRequest) { r.Branch = "" }},
		{"missing head", func(r *SubmitRequest) { r.Head = "" }},
		{"missing base", func(r *SubmitRequest) { r.Base = "" }},
		{"missing requested_by", func(r *SubmitRequest) { r.RequestedBy = "" }},
		{"blank requested_by", func(r *SubmitRequest) { r.RequestedBy = "   " }},
		{"invalid mode", func(r *SubmitRequest) { r.Mode = "fast" }},
		{"short head", func(r *SubmitRequest) { r.Head = "abc123" }},
		{"non-hex head", func(r *SubmitRequest) { r.Head = strings.Repeat("g", 40) }},
		{"long base", func(r *SubmitRequest) { r.Base = strings.Repeat("b", 41) }},
		{"non-hex base", func(r *SubmitRequest) { r.Base = strings.Repeat("A", 40) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub()
			svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
			req := baseReq
			tc.mutate(&req)
			resp, err := svc.Submit(context.Background(), req)
			if resp.SegmentID != 0 || resp.State != "" || resp.Position != 0 || resp.Cursor != 0 {
				t.Errorf("response = %+v, want zero value", resp)
			}
			submitCheckProblem(t, err, 400, "invalid-request")
			if calls := gh.totalBranchHeadCalls(); calls != 0 {
				t.Errorf("BranchHead calls = %d, want 0 for invalid fields", calls)
			}
			submitAssertNoRows(t, db)
		})
	}
}

// TestSubmitTargetValidation checks submit target pattern, naming and remote existence validation.
func TestSubmitTargetValidation(t *testing.T) {
	validHead := strings.Repeat("a", 40)
	validBase := strings.Repeat("b", 40)
	request := func(target string) SubmitRequest {
		return SubmitRequest{
			Target:      target,
			Branch:      "train/" + target + "/seg",
			Head:        validHead,
			Base:        validBase,
			RequestedBy: "dev",
		}
	}

	t.Run("disallowed target returns extensions", func(t *testing.T) {
		cfg := supportTestConfig()
		cfg.AllowedTargets = []string{"main"}
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, cfg, gh, "")
		_, err := svc.Submit(context.Background(), request("other"))
		perr := submitCheckProblem(t, err, 400, "invalid-request")
		if got := submitExtString(t, perr.Ext, "target"); got != "other" {
			t.Errorf("extension target = %q, want other", got)
		}
		allowed := submitExtStrings(t, perr.Ext, "allowed_targets")
		if len(allowed) != 1 || allowed[0] != "main" {
			t.Errorf("extension allowed_targets = %v, want [main]", allowed)
		}
		if calls := gh.totalBranchHeadCalls(); calls != 0 {
			t.Errorf("BranchHead calls = %d, want 0", calls)
		}
		submitAssertNoRows(t, db)
	})

	t.Run("train prefix target rejected before registration", func(t *testing.T) {
		cfg := supportTestConfig()
		cfg.AllowedTargets = []string{"main", "train/*"}
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, cfg, gh, "")
		req := request("train/foo")
		req.Branch = "train/train/foo/seg"
		_, err := svc.Submit(context.Background(), req)
		submitCheckProblem(t, err, 400, "invalid-request")
		if calls := gh.totalBranchHeadCalls(); calls != 0 {
			t.Errorf("BranchHead calls = %d, want 0", calls)
		}
		submitAssertNoRows(t, db)
	})

	t.Run("allowed new target auto-registers and accepts", func(t *testing.T) {
		fixture := newSubmitGitFixture(t)
		seg := fixture.CommitBranch(fixture.base, "train/integ/release-1/1", "newtarget")
		project := fixture.CloneProject()
		gh := newFakeGitHub()
		gh.setBranch("integ/release-1", fixture.base)
		gh.setBranch("train/integ/release-1/1", seg)
		svc, db, clk := newSubmitTestEnv(t, supportTestConfig(), gh, project)
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "integ/release-1",
			Branch:      "train/integ/release-1/1",
			Head:        seg,
			Base:        fixture.base,
			RequestedBy: "dev",
		})
		if err != nil {
			t.Fatalf("submit for new target: %v", err)
		}
		if resp.SegmentID != 1 || resp.Position != 1 || resp.State != "accepted" {
			t.Errorf("response = %+v, want accepted at position 1", resp)
		}
		row, found, err := svc.store.targetByKey(db, svc.repoKey(), "integ/release-1")
		if err != nil || !found {
			t.Fatalf("loading auto-registered target: found=%v err=%v", found, err)
		}
		if row.TargetHead != fixture.base || row.NextBase != seg || row.LastLandedHead != fixture.base {
			t.Errorf("target row = %+v, want baseline %s and next_base %s", row, fixture.base, seg)
		}
		if row.ObservedAt == nil || !row.ObservedAt.Equal(clk.Now()) {
			t.Errorf("observed_at = %v, want %v", row.ObservedAt, clk.Now())
		}
		if calls := gh.branchHeadCallCount("integ/release-1"); calls != 2 {
			t.Errorf("target BranchHead calls = %d, want 2 (registration and submit validation)", calls)
		}
		if count := submitTestCount(t, db, "segments"); count != 1 {
			t.Errorf("segments = %d, want 1", count)
		}
	})

	t.Run("missing new target branch returns not-found without rows", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		_, err := svc.Submit(context.Background(), request("main"))
		submitCheckProblem(t, err, 404, "not-found")
		submitAssertNoRows(t, db)
	})

	t.Run("missing existing target branch leaves state unchanged", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", validBase)
		before, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
		if err != nil || !found {
			t.Fatalf("loading target before submit: found=%v err=%v", found, err)
		}
		gh.removeBranch("main")
		_, err = svc.Submit(context.Background(), request("main"))
		submitCheckProblem(t, err, 404, "not-found")
		after, found, loadErr := svc.store.targetByKey(db, svc.repoKey(), "main")
		if loadErr != nil || !found {
			t.Fatalf("loading target after submit: found=%v err=%v", found, loadErr)
		}
		if after.InvalidAt != nil {
			t.Errorf("invalid_at = %v, want nil; tick decides invalidation", after.InvalidAt)
		}
		if after.TargetHead != before.TargetHead || after.NextBase != before.NextBase || after.LastCursor != before.LastCursor {
			t.Errorf("target changed after missing branch: before=%+v after=%+v", before, after)
		}
		if count := submitTestCount(t, db, "segments"); count != 0 {
			t.Errorf("segments = %d, want 0", count)
		}
		if count := submitTestCount(t, db, "events"); count != 0 {
			t.Errorf("events = %d, want 0", count)
		}
	})

	t.Run("target GitHub error maps without rows", func(t *testing.T) {
		gh := newFakeGitHub()
		gh.setBranchError("main", &github.Error{Kind: github.RateLimited, Status: 429, Message: "slow down", RetryAfter: 2 * time.Second})
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		_, err := svc.Submit(context.Background(), request("main"))
		perr := submitCheckProblem(t, err, 503, "rate-limited")
		if got := perr.Headers["Retry-After"]; got != "2" {
			t.Errorf("Retry-After header = %q, want 2", got)
		}
		submitAssertNoRows(t, db)
	})
}

// TestSubmitBranchValidation checks segment branch existence, head match and naming validation.
func TestSubmitBranchValidation(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	requestedHead := strings.Repeat("2", 40)
	actualHead := strings.Repeat("3", 40)

	t.Run("missing branch returns not-found before prefix check", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		req := SubmitRequest{
			Target:      "main",
			Branch:      "feature/not-a-train-branch",
			Head:        requestedHead,
			Base:        targetHead,
			RequestedBy: "dev",
		}
		_, err := svc.Submit(context.Background(), req)
		submitCheckProblem(t, err, 404, "not-found")
		if count := submitTestCount(t, db, "segments"); count != 0 {
			t.Errorf("segments = %d, want 0", count)
		}
		if count := submitTestCount(t, db, "events"); count != 0 {
			t.Errorf("events = %d, want 0", count)
		}
	})

	t.Run("head mismatch normal returns actual_head only", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		gh.setBranch("train/main/seg", actualHead)
		req := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/seg",
			Head:        requestedHead,
			Base:        targetHead,
			RequestedBy: "dev",
		}
		_, err := svc.Submit(context.Background(), req)
		perr := submitCheckProblem(t, err, 409, "conflict")
		if got := submitExtString(t, perr.Ext, "actual_head"); got != actualHead {
			t.Errorf("actual_head = %q, want %q", got, actualHead)
		}
		if _, ok := perr.Ext["next_base"]; ok {
			t.Errorf("normal conflict unexpectedly carries next_base: %v", perr.Ext)
		}
		if _, ok := perr.Ext["insert_points"]; ok {
			t.Errorf("normal conflict unexpectedly carries insert_points: %v", perr.Ext)
		}
		if count := submitTestCount(t, db, "segments"); count != 0 {
			t.Errorf("segments = %d, want 0", count)
		}
		if count := submitTestCount(t, db, "events"); count != 0 {
			t.Errorf("events = %d, want 0", count)
		}
	})

	t.Run("head mismatch urgent adds next_base and insert_points", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		gh.setBranch("train/main/seg", actualHead)
		req := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/seg",
			Head:        requestedHead,
			Base:        targetHead,
			RequestedBy: "dev",
			Mode:        "urgent",
			Reason:      "hotfix",
		}
		_, err := svc.Submit(context.Background(), req)
		perr := submitCheckProblem(t, err, 409, "conflict")
		if got := submitExtString(t, perr.Ext, "actual_head"); got != actualHead {
			t.Errorf("actual_head = %q, want %q", got, actualHead)
		}
		if got := submitExtString(t, perr.Ext, "next_base"); got != targetHead {
			t.Errorf("next_base = %q, want %q", got, targetHead)
		}
		points := submitExtStrings(t, perr.Ext, "insert_points")
		if len(points) != 1 || points[0] != targetHead {
			t.Errorf("insert_points = %v, want [%s]", points, targetHead)
		}
		if count := submitTestCount(t, db, "segments"); count != 0 {
			t.Errorf("segments = %d, want 0", count)
		}
		if count := submitTestCount(t, db, "events"); count != 0 {
			t.Errorf("events = %d, want 0", count)
		}
	})

	t.Run("head mismatch precedes prefix check", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		gh.setBranch("feature/whatever", actualHead)
		req := SubmitRequest{
			Target:      "main",
			Branch:      "feature/whatever",
			Head:        requestedHead,
			Base:        targetHead,
			RequestedBy: "dev",
		}
		_, err := svc.Submit(context.Background(), req)
		perr := submitCheckProblem(t, err, 409, "conflict")
		if got := submitExtString(t, perr.Ext, "actual_head"); got != actualHead {
			t.Errorf("actual_head = %q, want %q", got, actualHead)
		}
		if count := submitTestCount(t, db, "events"); count != 0 {
			t.Errorf("events = %d, want 0", count)
		}
	})

	t.Run("head mismatch carries branch_in_flight for open segment", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		open := segmentRow{
			Repo: svc.repoKey(), Target: "main", Branch: "train/main/seg",
			Kind: "segment", Base: targetHead, Head: requestedHead, State: "accepted",
			RequestedBy: "dev", AcceptedAt: supportTestTime,
		}
		if err := svc.store.insertSegment(db, &open); err != nil {
			t.Fatalf("seeding open segment: %v", err)
		}
		gh.setBranch("train/main/seg", actualHead)
		_, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: "train/main/seg", Head: requestedHead, Base: targetHead, RequestedBy: "dev",
		})
		perr := submitCheckProblem(t, err, 409, "conflict")
		if got := submitExtString(t, perr.Ext, "actual_head"); got != actualHead {
			t.Errorf("actual_head = %q, want %q", got, actualHead)
		}
		if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != open.ID {
			t.Errorf("branch_in_flight = %d, want %d", got, open.ID)
		}
	})

	t.Run("missing branch carries branch_in_flight for open segment", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		open := segmentRow{
			Repo: svc.repoKey(), Target: "main", Branch: "train/main/missing",
			Kind: "segment", Base: targetHead, Head: requestedHead, State: "accepted",
			RequestedBy: "dev", AcceptedAt: supportTestTime,
		}
		if err := svc.store.insertSegment(db, &open); err != nil {
			t.Fatalf("seeding open segment: %v", err)
		}
		_, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: "train/main/missing", Head: requestedHead, Base: targetHead, RequestedBy: "dev",
		})
		perr := submitCheckProblem(t, err, 404, "not-found")
		if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != open.ID {
			t.Errorf("branch_in_flight = %d, want %d", got, open.ID)
		}
	})

	t.Run("prefix rejection carries branch_in_flight for open segment", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		open := segmentRow{
			Repo: svc.repoKey(), Target: "main", Branch: "feature/whatever",
			Kind: "segment", Base: targetHead, Head: requestedHead, State: "accepted",
			RequestedBy: "dev", AcceptedAt: supportTestTime,
		}
		if err := svc.store.insertSegment(db, &open); err != nil {
			t.Fatalf("seeding open segment: %v", err)
		}
		gh.setBranch("feature/whatever", requestedHead)
		_, err := svc.Submit(context.Background(), SubmitRequest{
			Target: "main", Branch: "feature/whatever", Head: requestedHead, Base: targetHead, RequestedBy: "dev",
		})
		perr := submitCheckProblem(t, err, 400, "invalid-request")
		if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != open.ID {
			t.Errorf("branch_in_flight = %d, want %d", got, open.ID)
		}
	})

	prefixCases := []struct {
		name   string
		branch string
		head   string
		base   string
	}{
		{"wrong root prefix", "feature/x", requestedHead, targetHead},
		{"wrong target prefix", "train/other/x", requestedHead, targetHead},
		{"missing trailing slash", "train/main", requestedHead, targetHead},
		{"branch equals target", "main", targetHead, targetHead},
	}
	for _, tc := range prefixCases {
		t.Run("prefix "+tc.name, func(t *testing.T) {
			gh := newFakeGitHub()
			svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
			submitRegisterTarget(t, svc, gh, "main", targetHead)
			if tc.branch == "main" {
				gh.setBranch("main", tc.head)
			} else {
				gh.setBranch(tc.branch, tc.head)
			}
			req := SubmitRequest{
				Target:      "main",
				Branch:      tc.branch,
				Head:        tc.head,
				Base:        tc.base,
				RequestedBy: "dev",
			}
			_, err := svc.Submit(context.Background(), req)
			submitCheckProblem(t, err, 400, "invalid-request")
			if count := submitTestCount(t, db, "segments"); count != 0 {
				t.Errorf("segments = %d, want 0", count)
			}
			if count := submitTestCount(t, db, "events"); count != 0 {
				t.Errorf("events = %d, want 0", count)
			}
		})
	}
}

func submitRawJSONKeys(t *testing.T, raw []byte) []string {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	token, err := decoder.Token()
	if err != nil {
		t.Fatalf("decoding JSON object start %s: %v", raw, err)
	}
	if delim, ok := token.(json.Delim); !ok || delim != '{' {
		t.Fatalf("JSON %s starts with %v, want an object", raw, token)
	}
	var keys []string
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			t.Fatalf("decoding JSON key in %s: %v", raw, err)
		}
		key, ok := token.(string)
		if !ok {
			t.Fatalf("JSON key %v in %s is not a string", token, raw)
		}
		keys = append(keys, key)
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			t.Fatalf("decoding JSON value for %q in %s: %v", key, raw, err)
		}
	}
	return keys
}

func submitRawAcceptedAt(t *testing.T, raw []byte) (json.RawMessage, string) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decoding submit response %s: %v", raw, err)
	}
	value, ok := fields["accepted_at"]
	if !ok {
		t.Fatalf("submit response %s lacks accepted_at", raw)
	}
	var text string
	if err := json.Unmarshal(value, &text); err != nil {
		t.Fatalf("decoding submit response accepted_at %s: %v", value, err)
	}
	return value, text
}

func statusRawSegmentAcceptedAt(t *testing.T, raw []byte, segmentID int64) json.RawMessage {
	t.Helper()
	var document struct {
		Segments []map[string]json.RawMessage `json:"segments"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatalf("decoding status response %s: %v", raw, err)
	}
	for _, segment := range document.Segments {
		var id int64
		if err := json.Unmarshal(segment["segment_id"], &id); err != nil {
			t.Fatalf("decoding status segment_id %s: %v", segment["segment_id"], err)
		}
		if id != segmentID {
			continue
		}
		value, ok := segment["accepted_at"]
		if !ok {
			t.Fatalf("status segment %d lacks accepted_at: %s", segmentID, raw)
		}
		return value
	}
	t.Fatalf("status response %s lacks segment %d", raw, segmentID)
	return nil
}

func submitResponseFieldOrder() []string {
	return []string{"segment_id", "state", "position", "accepted_at", "voided_segments", "cursor"}
}

// TestSubmitResponseAcceptedAt checks normal, urgent and idempotent responses return the acceptance time matching train.status.
func TestSubmitResponseAcceptedAt(t *testing.T) {
	t.Run("normal and idempotent", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		gh := fixture.githubBranches()
		svc, _, clk := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		clk.Advance(123456789 * time.Nanosecond)
		wantAcceptedAt := clk.Now()
		req := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        fixture.seg1,
			Base:        fixture.base,
			RequestedBy: "dev",
		}
		resp, err := svc.Submit(context.Background(), req)
		if err != nil {
			t.Fatalf("normal submit: %v", err)
		}
		rawResponse, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshalling normal submit response: %v", err)
		}
		if keys := submitRawJSONKeys(t, rawResponse); !slices.Equal(keys, submitResponseFieldOrder()) {
			t.Errorf("normal submit response keys = %v, want %v", keys, submitResponseFieldOrder())
		}
		acceptedRaw, acceptedText := submitRawAcceptedAt(t, rawResponse)
		if want := wantAcceptedAt.Format(time.RFC3339Nano); acceptedText != want {
			t.Errorf("normal submit accepted_at = %q, want %q", acceptedText, want)
		}
		status, err := svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status after normal submit: %v", err)
		}
		statusRaw, err := json.Marshal(status)
		if err != nil {
			t.Fatalf("marshalling status response: %v", err)
		}
		if statusAccepted := statusRawSegmentAcceptedAt(t, statusRaw, resp.SegmentID); !bytes.Equal(acceptedRaw, statusAccepted) {
			t.Errorf("normal submit accepted_at = %s, status accepted_at = %s, want byte-for-byte equal", acceptedRaw, statusAccepted)
		}

		clk.Advance(5 * time.Minute)
		replay, err := svc.Submit(context.Background(), req)
		if err != nil {
			t.Fatalf("idempotent normal submit: %v", err)
		}
		rawReplay, err := json.Marshal(replay)
		if err != nil {
			t.Fatalf("marshalling idempotent submit response: %v", err)
		}
		if keys := submitRawJSONKeys(t, rawReplay); !slices.Equal(keys, submitResponseFieldOrder()) {
			t.Errorf("idempotent submit response keys = %v, want %v", keys, submitResponseFieldOrder())
		}
		replayRaw, replayText := submitRawAcceptedAt(t, rawReplay)
		if replayText != acceptedText {
			t.Errorf("idempotent submit accepted_at = %q, want the original %q", replayText, acceptedText)
		}
		if !bytes.Equal(replayRaw, acceptedRaw) {
			t.Errorf("idempotent submit accepted_at = %s, want %s", replayRaw, acceptedRaw)
		}
		status, err = svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status after idempotent submit: %v", err)
		}
		statusRaw, err = json.Marshal(status)
		if err != nil {
			t.Fatalf("marshalling status after idempotent submit: %v", err)
		}
		if statusAccepted := statusRawSegmentAcceptedAt(t, statusRaw, resp.SegmentID); !bytes.Equal(acceptedRaw, statusAccepted) {
			t.Errorf("idempotent status accepted_at = %s, submit accepted_at = %s, want byte-for-byte equal", statusAccepted, acceptedRaw)
		}
	})

	t.Run("urgent and idempotent", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		urgentHead := fixture.CommitBranch(fixture.seg1, "train/main/urgent", "urgent")
		gh := fixture.githubBranches()
		gh.setBranch("train/main/urgent", urgentHead)
		svc, _, clk := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		if _, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        fixture.seg1,
			Base:        fixture.base,
			RequestedBy: "dev",
		}); err != nil {
			t.Fatalf("seeding normal segment: %v", err)
		}
		clk.Advance(987654321 * time.Nanosecond)
		wantAcceptedAt := clk.Now()
		req := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/urgent",
			Head:        urgentHead,
			Base:        fixture.base,
			RequestedBy: "alice",
			Mode:        "urgent",
			Reason:      "hotfix must land first",
		}
		resp, err := svc.Submit(context.Background(), req)
		if err != nil {
			t.Fatalf("urgent submit: %v", err)
		}
		rawResponse, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshalling urgent submit response: %v", err)
		}
		if keys := submitRawJSONKeys(t, rawResponse); !slices.Equal(keys, submitResponseFieldOrder()) {
			t.Errorf("urgent submit response keys = %v, want %v", keys, submitResponseFieldOrder())
		}
		acceptedRaw, acceptedText := submitRawAcceptedAt(t, rawResponse)
		if want := wantAcceptedAt.Format(time.RFC3339Nano); acceptedText != want {
			t.Errorf("urgent submit accepted_at = %q, want %q", acceptedText, want)
		}
		status, err := svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status after urgent submit: %v", err)
		}
		statusRaw, err := json.Marshal(status)
		if err != nil {
			t.Fatalf("marshalling status response: %v", err)
		}
		if statusAccepted := statusRawSegmentAcceptedAt(t, statusRaw, resp.SegmentID); !bytes.Equal(acceptedRaw, statusAccepted) {
			t.Errorf("urgent submit accepted_at = %s, status accepted_at = %s, want byte-for-byte equal", acceptedRaw, statusAccepted)
		}

		clk.Advance(time.Minute)
		replay, err := svc.Submit(context.Background(), req)
		if err != nil {
			t.Fatalf("idempotent urgent submit: %v", err)
		}
		rawReplay, err := json.Marshal(replay)
		if err != nil {
			t.Fatalf("marshalling idempotent urgent response: %v", err)
		}
		if keys := submitRawJSONKeys(t, rawReplay); !slices.Equal(keys, submitResponseFieldOrder()) {
			t.Errorf("idempotent urgent response keys = %v, want %v", keys, submitResponseFieldOrder())
		}
		replayRaw, replayText := submitRawAcceptedAt(t, rawReplay)
		if replayText != acceptedText {
			t.Errorf("idempotent urgent accepted_at = %q, want the original %q", replayText, acceptedText)
		}
		if !bytes.Equal(replayRaw, acceptedRaw) {
			t.Errorf("idempotent urgent accepted_at = %s, want %s", replayRaw, acceptedRaw)
		}
		status, err = svc.Status(context.Background(), StatusRequest{Target: "main"})
		if err != nil {
			t.Fatalf("status after idempotent urgent submit: %v", err)
		}
		statusRaw, err = json.Marshal(status)
		if err != nil {
			t.Fatalf("marshalling status after idempotent urgent submit: %v", err)
		}
		if statusAccepted := statusRawSegmentAcceptedAt(t, statusRaw, resp.SegmentID); !bytes.Equal(acceptedRaw, statusAccepted) {
			t.Errorf("idempotent urgent status accepted_at = %s, submit accepted_at = %s, want byte-for-byte equal", statusAccepted, acceptedRaw)
		}
	})
}

// TestSubmitNormalAcceptAndIdempotency checks a normal submit writes the segment and event, and an identical replay is idempotent.
func TestSubmitNormalAcceptAndIdempotency(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	gh := fixture.githubBranches()
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
	actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	watcher := newTestWatcher(32)
	if _, ok := actor.subscribeWatch(context.Background(), watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}

	req1 := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/1",
		Head:        fixture.seg1,
		Base:        fixture.base,
		Tag:         "issue-1",
		RequestedBy: "dev-a",
		Reason:      strings.Repeat("r", 1500),
	}
	resp1, err := svc.Submit(context.Background(), req1)
	if err != nil {
		t.Fatalf("submitting first segment: %v", err)
	}
	if resp1.SegmentID != 1 || resp1.State != "accepted" || resp1.Position != 1 || resp1.Cursor == 0 {
		t.Fatalf("first response = %+v, want accepted id 1 position 1 cursor", resp1)
	}
	if resp1.VoidedSegments == nil || len(resp1.VoidedSegments) != 0 {
		t.Errorf("first voided_segments = %#v, want empty array", resp1.VoidedSegments)
	}

	seg, found, err := svc.store.segmentByID(db, resp1.SegmentID)
	if err != nil || !found {
		t.Fatalf("loading segment after submit: found=%v err=%v", found, err)
	}
	if seg.Kind != "segment" || seg.State != "accepted" || seg.Repo != "acme/app" || seg.Target != "main" {
		t.Errorf("segment row = %+v", seg)
	}
	if seg.Branch != req1.Branch || seg.Base != req1.Base || seg.Head != req1.Head || seg.Tag != "issue-1" || seg.RequestedBy != "dev-a" {
		t.Errorf("segment fields = %+v", seg)
	}
	if !seg.AcceptedAt.Equal(supportTestTime) || seg.Ended != nil || seg.CheckPR != nil || seg.Why != "" {
		t.Errorf("segment lifecycle fields = %+v", seg)
	}
	target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target after submit: found=%v err=%v", found, err)
	}
	if target.NextBase != fixture.seg1 || target.TargetHead != fixture.base || target.LastCursor != resp1.Cursor {
		t.Errorf("target after submit = %+v", target)
	}
	if target.ObservedAt == nil || !target.ObservedAt.Equal(supportTestTime) {
		t.Errorf("observed_at = %v, want %v", target.ObservedAt, supportTestTime)
	}

	events := submitStoredEvents(t, db, "acme/app", "main")
	if len(events) != 1 {
		t.Fatalf("stored events = %d, want 1", len(events))
	}
	event := events[0]
	if event.Type != "segment_accepted" || event.Target != "main" || event.Repo != "acme/app" || !event.At.UTC().Equal(supportTestTime) {
		t.Errorf("segment_accepted event row = %+v", event)
	}
	if event.ID != resp1.Cursor {
		t.Errorf("event id = %d, want response cursor %d", event.ID, resp1.Cursor)
	}
	payload := submitStoredPayload(t, event)
	if payload["target"] != "main" || payload["schema_version"] != float64(1) {
		t.Errorf("event payload identity = %v", payload)
	}
	if payload["segment_id"] != float64(resp1.SegmentID) || payload["kind"] != "segment" {
		t.Errorf("event payload segment = %v", payload)
	}
	if payload["branch"] != req1.Branch || payload["base"] != req1.Base || payload["head"] != req1.Head {
		t.Errorf("event payload commits = %v", payload)
	}
	if payload["tag"] != "issue-1" || payload["requested_by"] != "dev-a" {
		t.Errorf("event payload metadata = %v", payload)
	}
	if reason, ok := payload["reason"]; ok && reason != "" {
		t.Errorf("normal accepted payload unexpectedly has reason %v", reason)
	}
	if got := watcher.snapshot(); len(got) != 1 || got[0].ID != event.ID || got[0].Type != "segment_accepted" {
		t.Errorf("watcher events = %+v, want one segment_accepted", got)
	}

	replay, err := svc.Submit(context.Background(), req1)
	if err != nil {
		t.Fatalf("idempotent resubmit: %v", err)
	}
	wantReplay := SubmitResponse{
		SegmentID:      resp1.SegmentID,
		State:          "accepted",
		Position:       1,
		VoidedSegments: []int64{},
		Cursor:         resp1.Cursor,
	}
	if replay.SegmentID != wantReplay.SegmentID || replay.State != wantReplay.State || replay.Position != wantReplay.Position || replay.Cursor != wantReplay.Cursor || len(replay.VoidedSegments) != 0 {
		t.Errorf("idempotent response = %+v, want %+v", replay, wantReplay)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
		t.Errorf("events after idempotent resubmit = %d, want 1", got)
	}
	if got := len(watcher.snapshot()); got != 1 {
		t.Errorf("watcher events after idempotent resubmit = %d, want 1", got)
	}

	seg.State = "checking"
	if err := svc.store.updateSegment(db, seg); err != nil {
		t.Fatalf("updating segment state: %v", err)
	}
	replay, err = svc.Submit(context.Background(), req1)
	if err != nil {
		t.Fatalf("idempotent resubmit after state change: %v", err)
	}
	if replay.State != "checking" || replay.Position != 1 || replay.SegmentID != resp1.SegmentID || replay.Cursor != resp1.Cursor {
		t.Errorf("idempotent response with checking segment = %+v", replay)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
		t.Errorf("events after checking replay = %d, want 1", got)
	}

	mismatch := req1
	mismatch.Mode = "urgent"
	mismatch.Reason = "urgent replay"
	mismatch.Base = fixture.base
	_, err = svc.Submit(context.Background(), mismatch)
	perr := submitCheckProblem(t, err, 409, "conflict")
	if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != resp1.SegmentID {
		t.Errorf("branch_in_flight = %d, want %d", got, resp1.SegmentID)
	}
	if got := submitExtString(t, perr.Ext, "next_base"); got != fixture.seg1 {
		t.Errorf("urgent mode mismatch next_base = %q, want %q", got, fixture.seg1)
	}
	points := submitExtStrings(t, perr.Ext, "insert_points")
	if len(points) != 2 || points[0] != fixture.base || points[1] != fixture.seg1 {
		t.Errorf("urgent mode mismatch insert_points = %v, want [%s %s]", points, fixture.base, fixture.seg1)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
		t.Errorf("events after mode mismatch = %d, want 1", got)
	}

	req2 := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/2",
		Head:        fixture.seg2,
		Base:        fixture.seg1,
		Tag:         "issue-2",
		RequestedBy: "dev-b",
	}
	resp2, err := svc.Submit(context.Background(), req2)
	if err != nil {
		t.Fatalf("submitting second segment: %v", err)
	}
	if resp2.SegmentID != 2 || resp2.State != "accepted" || resp2.Position != 2 || len(resp2.VoidedSegments) != 0 {
		t.Errorf("second response = %+v, want accepted id 2 position 2", resp2)
	}
	if resp2.Cursor <= resp1.Cursor {
		t.Errorf("second cursor = %d, want greater than %d", resp2.Cursor, resp1.Cursor)
	}
	target, found, err = svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("reloading target: found=%v err=%v", found, err)
	}
	if target.NextBase != fixture.seg2 {
		t.Errorf("next_base after second segment = %q, want %q", target.NextBase, fixture.seg2)
	}

	movedHead := strings.Repeat("9", 40)
	gh.setBranch("train/main/2", movedHead)
	moved := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/2",
		Head:        movedHead,
		Base:        fixture.seg2,
		RequestedBy: "dev-c",
	}
	_, err = svc.Submit(context.Background(), moved)
	perr = submitCheckProblem(t, err, 409, "conflict")
	if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != resp2.SegmentID {
		t.Errorf("moved branch_in_flight = %d, want %d", got, resp2.SegmentID)
	}
	if _, ok := perr.Ext["next_base"]; ok {
		t.Errorf("normal moved-branch conflict unexpectedly carries next_base: %v", perr.Ext)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 2 {
		t.Errorf("events after moved branch conflict = %d, want 2", got)
	}
	if got := submitTestCount(t, db, "segments"); got != 2 {
		t.Errorf("segments after moved branch conflict = %d, want 2", got)
	}
}

// TestSubmitCrossTargetBranchInFlight checks that an open branch in another target conflicts with branch_in_flight.
func TestSubmitCrossTargetBranchInFlight(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	cfg := supportTestConfig()
	cfg.AllowedTargets = []string{"main", "main/sub"}
	gh := fixture.githubBranches()
	gh.setBranch("main/sub", fixture.base)
	gh.setBranch("train/main/sub/cross", fixture.seg3)
	svc, db, _ := newSubmitTestEnv(t, cfg, gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	submitRegisterTarget(t, svc, gh, "main/sub", fixture.base)

	req1 := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/1",
		Head:        fixture.seg1,
		Base:        fixture.base,
		RequestedBy: "dev",
	}
	if _, err := svc.Submit(context.Background(), req1); err != nil {
		t.Fatalf("submitting first segment: %v", err)
	}
	req2 := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/2",
		Head:        fixture.seg2,
		Base:        fixture.seg1,
		RequestedBy: "dev",
	}
	if _, err := svc.Submit(context.Background(), req2); err != nil {
		t.Fatalf("submitting second segment: %v", err)
	}
	cross := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/sub/cross",
		Head:        fixture.seg3,
		Base:        fixture.seg2,
		RequestedBy: "dev",
	}
	resp, err := svc.Submit(context.Background(), cross)
	if err != nil {
		t.Fatalf("submitting cross-prefix branch: %v", err)
	}
	if resp.SegmentID != 3 || resp.Position != 3 {
		t.Fatalf("cross segment response = %+v, want id 3 position 3", resp)
	}
	beforeSub, found, err := svc.store.targetByKey(db, svc.repoKey(), "main/sub")
	if err != nil || !found {
		t.Fatalf("loading main/sub target: found=%v err=%v", found, err)
	}
	eventsBefore := len(submitStoredEvents(t, db, "acme/app", "main/sub"))

	same := SubmitRequest{
		Target:      "main/sub",
		Branch:      "train/main/sub/cross",
		Head:        fixture.seg3,
		Base:        fixture.base,
		RequestedBy: "dev",
	}
	_, err = svc.Submit(context.Background(), same)
	perr := submitCheckProblem(t, err, 409, "conflict")
	if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != resp.SegmentID {
		t.Errorf("cross-target branch_in_flight = %d, want %d", got, resp.SegmentID)
	}
	if _, ok := perr.Ext["next_base"]; ok {
		t.Errorf("normal cross-target conflict unexpectedly carries next_base: %v", perr.Ext)
	}
	afterSub, found, err := svc.store.targetByKey(db, svc.repoKey(), "main/sub")
	if err != nil || !found {
		t.Fatalf("reloading main/sub target: found=%v err=%v", found, err)
	}
	if afterSub.NextBase != beforeSub.NextBase || afterSub.LastCursor != beforeSub.LastCursor {
		t.Errorf("main/sub target changed: before=%+v after=%+v", beforeSub, afterSub)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main/sub")); got != eventsBefore {
		t.Errorf("main/sub events changed = %d, want %d", got, eventsBefore)
	}
	if got := submitTestCount(t, db, "segments"); got != 3 {
		t.Errorf("segments = %d, want 3", got)
	}
}

// TestSubmitCrossTargetBranchInFlightDifferentHeadAndPriority checks cross-target branch conflicts with a different head and priority ordering.
func TestSubmitCrossTargetBranchInFlightDifferentHeadAndPriority(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	cfg := supportTestConfig()
	cfg.AllowedTargets = []string{"main", "main/sub"}
	gh := fixture.githubBranches()
	gh.setBranch("main/sub", fixture.base)
	gh.setBranch("train/main/sub/cross", fixture.seg3)
	svc, db, _ := newSubmitTestEnv(t, cfg, gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	submitRegisterTarget(t, svc, gh, "main/sub", fixture.base)

	first, err := svc.Submit(context.Background(), SubmitRequest{
		Target:      "main",
		Branch:      "train/main/sub/cross",
		Head:        fixture.seg3,
		Base:        fixture.base,
		RequestedBy: "dev",
	})
	if err != nil {
		t.Fatalf("seeding cross-target segment: %v", err)
	}
	other, found, err := svc.store.targetByKey(db, svc.repoKey(), "main/sub")
	if err != nil || !found {
		t.Fatalf("loading main/sub target: found=%v err=%v", found, err)
	}
	since := supportTestTime.Add(-time.Minute)
	other.Paused = true
	other.PausedSince = &since
	other.PausedReason = "maintenance"
	other.Updated = supportTestTime
	if err := svc.store.updateTarget(db, other); err != nil {
		t.Fatalf("pausing main/sub target: %v", err)
	}
	movedHead := strings.Repeat("d", 40)
	gh.setBranch("train/main/sub/cross", movedHead)
	eventsBefore := len(submitStoredEvents(t, db, "acme/app", "main/sub"))

	t.Run("normal conflict wins over stale base and pause", func(t *testing.T) {
		_, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main/sub",
			Branch:      "train/main/sub/cross",
			Head:        movedHead,
			Base:        strings.Repeat("e", 40),
			RequestedBy: "dev",
		})
		perr := submitCheckProblem(t, err, 409, "conflict")
		if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != first.SegmentID {
			t.Errorf("branch_in_flight = %d, want %d", got, first.SegmentID)
		}
		if _, ok := perr.Ext["next_base"]; ok {
			t.Errorf("normal cross-target conflict carries next_base: %v", perr.Ext)
		}
		if _, ok := perr.Ext["current_target_head"]; ok {
			t.Errorf("normal cross-target conflict carries current_target_head: %v", perr.Ext)
		}
		if _, ok := perr.Ext["actual_head"]; ok {
			t.Errorf("normal cross-target conflict carries actual_head: %v", perr.Ext)
		}
	})

	t.Run("urgent conflict keeps priority extensions", func(t *testing.T) {
		_, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main/sub",
			Branch:      "train/main/sub/cross",
			Head:        movedHead,
			Base:        strings.Repeat("e", 40),
			Mode:        "urgent",
			Reason:      "priority fix",
			RequestedBy: "dev",
		})
		perr := submitCheckProblem(t, err, 409, "conflict")
		if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != first.SegmentID {
			t.Errorf("branch_in_flight = %d, want %d", got, first.SegmentID)
		}
		if got := submitExtString(t, perr.Ext, "next_base"); got != fixture.base {
			t.Errorf("urgent cross-target next_base = %q, want %q", got, fixture.base)
		}
		points := submitExtStrings(t, perr.Ext, "insert_points")
		if len(points) != 1 || points[0] != fixture.base {
			t.Errorf("urgent cross-target insert_points = %v, want [%s]", points, fixture.base)
		}
	})

	if got := len(submitStoredEvents(t, db, "acme/app", "main/sub")); got != eventsBefore {
		t.Errorf("main/sub events changed = %d, want %d", got, eventsBefore)
	}
	if got := submitTestCount(t, db, "segments"); got != 1 {
		t.Errorf("segments = %d, want 1", got)
	}
	open, err := svc.store.openSegments(db, svc.repoKey(), "main")
	if err != nil {
		t.Fatalf("listing main open segments: %v", err)
	}
	if len(open) != 1 || open[0].ID != first.SegmentID || open[0].State != "accepted" {
		t.Errorf("main open segments after conflicts = %+v", open)
	}
}

// TestSubmitIdempotentReplayMiddleSegmentDoesNotVoidLaterSegments checks replaying an existing segment does not void later segments or append events.
func TestSubmitIdempotentReplayMiddleSegmentDoesNotVoidLaterSegments(t *testing.T) {
	t.Run("normal replay keeps later segment open", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		gh := fixture.githubBranches()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		for _, req := range []SubmitRequest{
			{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
			{Target: "main", Branch: "train/main/2", Head: fixture.seg2, Base: fixture.seg1, RequestedBy: "dev"},
			{Target: "main", Branch: "train/main/3", Head: fixture.seg3, Base: fixture.seg2, RequestedBy: "dev"},
		} {
			if _, err := svc.Submit(context.Background(), req); err != nil {
				t.Fatalf("seeding segment %s: %v", req.Branch, err)
			}
		}
		second, found, err := svc.store.segmentByID(db, 2)
		if err != nil || !found {
			t.Fatalf("loading second segment: found=%v err=%v", found, err)
		}
		second.State = "checking"
		if err := svc.store.updateSegment(db, second); err != nil {
			t.Fatalf("updating second segment state: %v", err)
		}
		third, found, err := svc.store.segmentByID(db, 3)
		if err != nil || !found {
			t.Fatalf("loading third segment: found=%v err=%v", found, err)
		}
		checkPR := 404
		third.CheckPR = &checkPR
		if err := svc.store.updateSegment(db, third); err != nil {
			t.Fatalf("setting third segment check_pr: %v", err)
		}
		targetBefore, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
		eventsBefore := len(submitStoredEvents(t, db, "acme/app", "main"))
		actionsBefore := submitTestCount(t, db, "actions")

		replay, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main",
			Branch:      "train/main/2",
			Head:        fixture.seg2,
			Base:        fixture.seg1,
			RequestedBy: "dev",
		})
		if err != nil {
			t.Fatalf("replaying middle segment: %v", err)
		}
		if replay.SegmentID != second.ID || replay.State != "checking" || replay.Position != 2 || replay.Cursor != targetBefore.LastCursor || len(replay.VoidedSegments) != 0 {
			t.Errorf("middle replay response = %+v, want id %d state checking position 2 cursor %d", replay, second.ID, targetBefore.LastCursor)
		}
		if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != eventsBefore {
			t.Errorf("events after middle replay = %d, want %d", got, eventsBefore)
		}
		if got := submitTestCount(t, db, "actions"); got != actionsBefore {
			t.Errorf("actions after middle replay = %d, want %d", got, actionsBefore)
		}
		open, err := svc.store.openSegments(db, svc.repoKey(), "main")
		if err != nil {
			t.Fatalf("listing open segments: %v", err)
		}
		if len(open) != 3 || open[0].ID != 1 || open[1].ID != 2 || open[2].ID != 3 || open[2].State != "accepted" || open[2].CheckPR == nil || *open[2].CheckPR != checkPR {
			t.Errorf("open segments after middle replay = %+v, want all three with later segment untouched", open)
		}
		targetAfter, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
		if targetAfter.NextBase != targetBefore.NextBase || targetAfter.LastCursor != targetBefore.LastCursor {
			t.Errorf("target changed after middle replay: before=%+v after=%+v", targetBefore, targetAfter)
		}
	})

	t.Run("urgent replay does not re-void later segment", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		urgentHead := fixture.CommitBranch(fixture.seg1, "train/main/urgent", "urgent")
		laterHead := fixture.CommitBranch(urgentHead, "train/main/5", "seg5")
		gh := fixture.githubBranches()
		gh.setBranch("train/main/urgent", urgentHead)
		gh.setBranch("train/main/5", laterHead)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		for _, req := range []SubmitRequest{
			{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
			{Target: "main", Branch: "train/main/2", Head: fixture.seg2, Base: fixture.seg1, RequestedBy: "dev"},
			{Target: "main", Branch: "train/main/3", Head: fixture.seg3, Base: fixture.seg2, RequestedBy: "dev"},
		} {
			if _, err := svc.Submit(context.Background(), req); err != nil {
				t.Fatalf("seeding segment %s: %v", req.Branch, err)
			}
		}
		urgentReq := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/urgent",
			Head:        urgentHead,
			Base:        fixture.seg1,
			Mode:        "urgent",
			Reason:      "urgent fix",
			RequestedBy: "alice",
		}
		urgentResp, err := svc.Submit(context.Background(), urgentReq)
		if err != nil {
			t.Fatalf("urgent insert: %v", err)
		}
		if !submitInt64Equal(urgentResp.VoidedSegments, []int64{2, 3}) || urgentResp.Position != 2 {
			t.Fatalf("urgent insert response = %+v, want position 2 voiding [2 3]", urgentResp)
		}
		laterResp, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main",
			Branch:      "train/main/5",
			Head:        laterHead,
			Base:        urgentHead,
			RequestedBy: "dev",
		})
		if err != nil {
			t.Fatalf("submitting later segment: %v", err)
		}
		later, found, err := svc.store.segmentByID(db, laterResp.SegmentID)
		if err != nil || !found {
			t.Fatalf("loading later segment: found=%v err=%v", found, err)
		}
		checkPR := 505
		later.CheckPR = &checkPR
		if err := svc.store.updateSegment(db, later); err != nil {
			t.Fatalf("setting later segment check_pr: %v", err)
		}
		run := runRow{SegmentID: later.ID, GitHubRunID: 950, RunAttempt: 1}
		supportInsertRun(t, db, svc.store, &run)
		targetBefore, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
		eventsBefore := len(submitStoredEvents(t, db, "acme/app", "main"))
		actionsBefore := submitTestCount(t, db, "actions")

		replay, err := svc.Submit(context.Background(), urgentReq)
		if err != nil {
			t.Fatalf("replaying urgent middle segment: %v", err)
		}
		if replay.SegmentID != urgentResp.SegmentID || replay.State != "accepted" || replay.Position != 2 || replay.Cursor != targetBefore.LastCursor || len(replay.VoidedSegments) != 0 {
			t.Errorf("urgent replay response = %+v, want id %d position 2 cursor %d", replay, urgentResp.SegmentID, targetBefore.LastCursor)
		}
		if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != eventsBefore {
			t.Errorf("events after urgent replay = %d, want %d", got, eventsBefore)
		}
		if got := submitTestCount(t, db, "actions"); got != actionsBefore {
			t.Errorf("actions after urgent replay = %d, want %d", got, actionsBefore)
		}
		open, err := svc.store.openSegments(db, svc.repoKey(), "main")
		if err != nil {
			t.Fatalf("listing open segments: %v", err)
		}
		if len(open) != 3 || open[0].ID != 1 || open[1].ID != urgentResp.SegmentID || open[2].ID != later.ID || open[2].State != "accepted" || open[2].CheckPR == nil || *open[2].CheckPR != checkPR {
			t.Errorf("open segments after urgent replay = %+v, want later segment untouched", open)
		}
		targetAfter, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
		if targetAfter.NextBase != laterHead || targetAfter.NextBase != targetBefore.NextBase || targetAfter.LastCursor != targetBefore.LastCursor {
			t.Errorf("target changed after urgent replay: before=%+v after=%+v", targetBefore, targetAfter)
		}
	})
}

// TestSubmitNormalBaseStateAndCapacity checks normal submit base, broken, paused and capacity validation.
func TestSubmitNormalBaseStateAndCapacity(t *testing.T) {
	t.Run("stale base reports next_base and current_target_head", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		gh := fixture.githubBranches()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		first := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        fixture.seg1,
			Base:        fixture.base,
			RequestedBy: "dev",
		}
		if _, err := svc.Submit(context.Background(), first); err != nil {
			t.Fatalf("submitting first segment: %v", err)
		}
		moved := strings.Repeat("7", 40)
		gh.setBranch("train/main/2", moved)
		second := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/2",
			Head:        moved,
			Base:        fixture.base,
			RequestedBy: "dev",
		}
		_, err := svc.Submit(context.Background(), second)
		perr := submitCheckProblem(t, err, 409, "conflict")
		if perr.Title != "base is stale" {
			t.Errorf("title = %q, want base is stale", perr.Title)
		}
		if got := submitExtString(t, perr.Ext, "next_base"); got != fixture.seg1 {
			t.Errorf("next_base = %q, want %q", got, fixture.seg1)
		}
		if got := submitExtString(t, perr.Ext, "current_target_head"); got != fixture.base {
			t.Errorf("current_target_head = %q, want %q", got, fixture.base)
		}
		if _, ok := perr.Ext["actual_head"]; ok {
			t.Errorf("stale base unexpectedly carries actual_head: %v", perr.Ext)
		}
		if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
			t.Errorf("events = %d, want 1", got)
		}
		if got := submitTestCount(t, db, "segments"); got != 1 {
			t.Errorf("segments = %d, want 1", got)
		}
		target, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
		if target.NextBase != fixture.seg1 {
			t.Errorf("next_base = %q, want %q", target.NextBase, fixture.seg1)
		}
	})

	t.Run("paused and broken targets reject normal submissions", func(t *testing.T) {
		seed := []struct {
			name  string
			apply func(*targetRow)
		}{
			{"paused", func(row *targetRow) {
				since := supportTestTime.Add(-time.Minute)
				row.Paused = true
				row.PausedSince = &since
				row.PausedReason = "maintenance"
			}},
			{"broken", func(row *targetRow) {
				at := supportTestTime.Add(-time.Minute)
				row.BrokenAt = &at
				row.BrokenHead = strings.Repeat("1", 40)
				row.BrokenDetail = "target checks failed"
			}},
		}
		for _, tc := range seed {
			t.Run(tc.name, func(t *testing.T) {
				head := strings.Repeat("2", 40)
				targetHead := strings.Repeat("1", 40)
				gh := newFakeGitHub()
				svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
				submitRegisterTarget(t, svc, gh, "main", targetHead)
				row, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
				if err != nil || !found {
					t.Fatalf("loading target: found=%v err=%v", found, err)
				}
				tc.apply(&row)
				row.Updated = supportTestTime
				if err := svc.store.updateTarget(db, row); err != nil {
					t.Fatalf("seeding %s target: %v", tc.name, err)
				}
				gh.setBranch("train/main/seg", head)
				req := SubmitRequest{
					Target:      "main",
					Branch:      "train/main/seg",
					Head:        head,
					Base:        targetHead,
					RequestedBy: "dev",
				}
				_, err = svc.Submit(context.Background(), req)
				perr := submitCheckProblem(t, err, 409, "invalid-state")
				if len(perr.Ext) != 0 {
					t.Errorf("%s invalid-state extensions = %v, want none", tc.name, perr.Ext)
				}
				if got := submitTestCount(t, db, "segments"); got != 0 {
					t.Errorf("segments = %d, want 0", got)
				}
				if got := submitTestCount(t, db, "events"); got != 0 {
					t.Errorf("events = %d, want 0", got)
				}
			})
		}
	})

	t.Run("stale base precedes paused state", func(t *testing.T) {
		targetHead := strings.Repeat("1", 40)
		otherBase := strings.Repeat("2", 40)
		head := strings.Repeat("3", 40)
		gh := newFakeGitHub()
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		row, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
		if err != nil || !found {
			t.Fatalf("loading target: found=%v err=%v", found, err)
		}
		row.Paused = true
		row.PausedReason = "maintenance"
		if err := svc.store.updateTarget(db, row); err != nil {
			t.Fatalf("seeding paused target: %v", err)
		}
		gh.setBranch("train/main/seg", head)
		req := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/seg",
			Head:        head,
			Base:        otherBase,
			RequestedBy: "dev",
		}
		_, err = svc.Submit(context.Background(), req)
		perr := submitCheckProblem(t, err, 409, "conflict")
		if got := submitExtString(t, perr.Ext, "next_base"); got != targetHead {
			t.Errorf("next_base = %q, want %q", got, targetHead)
		}
		if got := submitExtString(t, perr.Ext, "current_target_head"); got != targetHead {
			t.Errorf("current_target_head = %q, want %q", got, targetHead)
		}
		if len(perr.Ext) != 2 {
			t.Errorf("stale base extensions = %v, want next_base and current_target_head only", perr.Ext)
		}
	})

	t.Run("normal capacity limit", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		cfg := supportTestConfig()
		cfg.TrainCapacity = 1
		gh := fixture.githubBranches()
		svc, db, _ := newSubmitTestEnv(t, cfg, gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		first := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        fixture.seg1,
			Base:        fixture.base,
			RequestedBy: "dev",
		}
		if _, err := svc.Submit(context.Background(), first); err != nil {
			t.Fatalf("submitting first segment: %v", err)
		}
		second := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/2",
			Head:        fixture.seg2,
			Base:        fixture.seg1,
			RequestedBy: "dev",
		}
		_, err := svc.Submit(context.Background(), second)
		perr := submitCheckProblem(t, err, 409, "conflict")
		if got := submitExtInt(t, perr.Ext, "capacity"); got != 1 {
			t.Errorf("capacity = %d, want 1", got)
		}
		if len(perr.Ext) != 1 {
			t.Errorf("capacity conflict extensions = %v, want capacity only", perr.Ext)
		}
		if got := submitTestCount(t, db, "segments"); got != 1 {
			t.Errorf("segments = %d, want 1", got)
		}
		if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
			t.Errorf("events = %d, want 1", got)
		}
	})
}

// TestSubmitUrgentValidation checks urgent reason, pause and insert-point validation.
func TestSubmitUrgentValidation(t *testing.T) {
	fixture := newSubmitChainFixture(t)

	t.Run("missing and oversized reason", func(t *testing.T) {
		gh := fixture.githubBranches()
		gh.setBranch("train/main/urgent", fixture.seg3)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		before, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
		baseReq := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/urgent",
			Head:        fixture.seg3,
			Base:        fixture.base,
			RequestedBy: "dev",
			Mode:        "urgent",
		}
		missing := baseReq
		missing.Reason = "   "
		_, err := svc.Submit(context.Background(), missing)
		submitCheckProblem(t, err, 400, "invalid-request")
		tooLong := baseReq
		tooLong.Reason = strings.Repeat("r", 1025)
		_, err = svc.Submit(context.Background(), tooLong)
		submitCheckProblem(t, err, 400, "invalid-request")
		after, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
		if after.NextBase != before.NextBase || after.LastCursor != before.LastCursor {
			t.Errorf("target changed after reason validation: before=%+v after=%+v", before, after)
		}
		if got := submitTestCount(t, db, "segments"); got != 0 {
			t.Errorf("segments = %d, want 0", got)
		}
		if got := submitTestCount(t, db, "events"); got != 0 {
			t.Errorf("events = %d, want 0", got)
		}
	})

	t.Run("paused target rejects urgent", func(t *testing.T) {
		gh := fixture.githubBranches()
		gh.setBranch("train/main/urgent", fixture.seg3)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		row, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
		if err != nil || !found {
			t.Fatalf("loading target: found=%v err=%v", found, err)
		}
		row.Paused = true
		row.PausedReason = "maintenance"
		if err := svc.store.updateTarget(db, row); err != nil {
			t.Fatalf("seeding paused target: %v", err)
		}
		req := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/urgent",
			Head:        fixture.seg3,
			Base:        fixture.base,
			RequestedBy: "dev",
			Mode:        "urgent",
			Reason:      "hotfix",
		}
		_, err = svc.Submit(context.Background(), req)
		perr := submitCheckProblem(t, err, 409, "invalid-state")
		if len(perr.Ext) != 0 {
			t.Errorf("urgent paused extensions = %v, want none", perr.Ext)
		}
		if got := submitTestCount(t, db, "segments"); got != 0 {
			t.Errorf("segments = %d, want 0", got)
		}
		if got := submitTestCount(t, db, "events"); got != 0 {
			t.Errorf("events = %d, want 0", got)
		}
	})

	t.Run("non-insert point returns next_base and insert_points", func(t *testing.T) {
		gh := fixture.githubBranches()
		gh.setBranch("train/main/urgent", fixture.seg3)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		first := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        fixture.seg1,
			Base:        fixture.base,
			RequestedBy: "dev",
		}
		if _, err := svc.Submit(context.Background(), first); err != nil {
			t.Fatalf("submitting first segment: %v", err)
		}
		badBase := strings.Repeat("8", 40)
		req := SubmitRequest{
			Target:      "main",
			Branch:      "train/main/urgent",
			Head:        fixture.seg3,
			Base:        badBase,
			RequestedBy: "dev",
			Mode:        "urgent",
			Reason:      "hotfix",
		}
		_, err := svc.Submit(context.Background(), req)
		perr := submitCheckProblem(t, err, 409, "conflict")
		if perr.Title != "base is not an insert point" {
			t.Errorf("title = %q, want base is not an insert point", perr.Title)
		}
		if got := submitExtString(t, perr.Ext, "next_base"); got != fixture.seg1 {
			t.Errorf("next_base = %q, want %q", got, fixture.seg1)
		}
		points := submitExtStrings(t, perr.Ext, "insert_points")
		if len(points) != 2 || points[0] != fixture.base || points[1] != fixture.seg1 {
			t.Errorf("insert_points = %v, want [%s %s]", points, fixture.base, fixture.seg1)
		}
		if got := submitTestCount(t, db, "segments"); got != 1 {
			t.Errorf("segments = %d, want 1", got)
		}
		if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
			t.Errorf("events = %d, want 1", got)
		}
	})
}

// TestSubmitUrgentCapacity checks the urgent capacity calculation after voiding.
func TestSubmitUrgentCapacity(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	cfg := supportTestConfig()
	cfg.TrainCapacity = 2
	gh := fixture.githubBranches()
	gh.setBranch("train/main/urgent", fixture.seg3)
	svc, db, _ := newSubmitTestEnv(t, cfg, gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	for _, req := range []SubmitRequest{
		{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
		{Target: "main", Branch: "train/main/2", Head: fixture.seg2, Base: fixture.seg1, RequestedBy: "dev"},
	} {
		if _, err := svc.Submit(context.Background(), req); err != nil {
			t.Fatalf("seeding segment %s: %v", req.Branch, err)
		}
	}

	tail := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/urgent",
		Head:        fixture.seg3,
		Base:        fixture.seg2,
		RequestedBy: "dev",
		Mode:        "urgent",
		Reason:      "hotfix",
	}
	_, err := svc.Submit(context.Background(), tail)
	perr := submitCheckProblem(t, err, 409, "conflict")
	if got := submitExtInt(t, perr.Ext, "capacity"); got != 2 {
		t.Errorf("capacity = %d, want 2", got)
	}
	if got := submitExtString(t, perr.Ext, "next_base"); got != fixture.seg2 {
		t.Errorf("tail conflict next_base = %q, want %q", got, fixture.seg2)
	}
	points := submitExtStrings(t, perr.Ext, "insert_points")
	wantPoints := []string{fixture.base, fixture.seg1, fixture.seg2}
	if len(points) != len(wantPoints) {
		t.Fatalf("insert_points = %v, want %v", points, wantPoints)
	}
	for i := range wantPoints {
		if points[i] != wantPoints[i] {
			t.Errorf("insert_points[%d] = %q, want %q", i, points[i], wantPoints[i])
		}
	}
	if got := submitTestCount(t, db, "segments"); got != 2 {
		t.Errorf("segments after tail capacity conflict = %d, want 2", got)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 2 {
		t.Errorf("events after tail capacity conflict = %d, want 2", got)
	}

	middle := tail
	middle.Base = fixture.seg1
	middle.Reason = "insert after first"
	resp, err := svc.Submit(context.Background(), middle)
	if err != nil {
		t.Fatalf("urgent insert freeing capacity: %v", err)
	}
	if resp.SegmentID != 3 || resp.State != "accepted" || resp.Position != 2 {
		t.Errorf("middle urgent response = %+v, want id 3 position 2", resp)
	}
	if !submitInt64Equal(resp.VoidedSegments, []int64{2}) {
		t.Errorf("voided_segments = %v, want [2]", resp.VoidedSegments)
	}
	target, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
	if target.NextBase != fixture.seg3 {
		t.Errorf("next_base after urgent insert = %q, want %q", target.NextBase, fixture.seg3)
	}
}

// TestSubmitUrgentInsertVoidsEventsAndReplays checks urgent insertion voids later segments, emits ordered events and replays idempotently.
func TestSubmitUrgentInsertVoidsEventsAndReplays(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	urgentHead := fixture.CommitBranch(fixture.seg1, "train/main/urgent", "urgent")
	gh := fixture.githubBranches()
	gh.setBranch("train/main/urgent", urgentHead)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
	actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	svc.pendingActionHook = &recordingVoidHooks{}

	var initial []SubmitResponse
	for _, req := range []SubmitRequest{
		{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
		{Target: "main", Branch: "train/main/2", Head: fixture.seg2, Base: fixture.seg1, RequestedBy: "dev"},
		{Target: "main", Branch: "train/main/3", Head: fixture.seg3, Base: fixture.seg2, RequestedBy: "dev"},
	} {
		resp, err := svc.Submit(context.Background(), req)
		if err != nil {
			t.Fatalf("seeding segment %s: %v", req.Branch, err)
		}
		initial = append(initial, resp)
	}
	beforeEvents := len(submitStoredEvents(t, db, "acme/app", "main"))

	second, found, err := svc.store.segmentByID(db, initial[1].SegmentID)
	if err != nil || !found {
		t.Fatalf("loading second segment: found=%v err=%v", found, err)
	}
	checkPR := 77
	second.CheckPR = &checkPR
	if err := svc.store.updateSegment(db, second); err != nil {
		t.Fatalf("setting check_pr on second segment: %v", err)
	}
	run := runRow{SegmentID: second.ID, GitHubRunID: 901, RunAttempt: 1}
	supportInsertRun(t, db, svc.store, &run)

	watcher := newTestWatcher(16)
	if _, ok := actor.subscribeWatch(context.Background(), watcher); !ok {
		t.Fatal("subscribeWatch returned false")
	}

	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/urgent",
		Head:        urgentHead,
		Base:        fixture.seg1,
		Tag:         "hotfix-1",
		RequestedBy: "alice",
		Mode:        "urgent",
		Reason:      "security fix must land first",
	}
	resp, err := svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("urgent submit: %v", err)
	}
	if resp.SegmentID != 4 || resp.State != "accepted" || resp.Position != 2 {
		t.Errorf("urgent response = %+v, want accepted id 4 position 2", resp)
	}
	if !submitInt64Equal(resp.VoidedSegments, []int64{2, 3}) {
		t.Errorf("urgent voided_segments = %v, want [2 3]", resp.VoidedSegments)
	}

	events := submitStoredEvents(t, db, "acme/app", "main")
	if len(events) != beforeEvents+3 {
		t.Fatalf("events = %d, want %d", len(events), beforeEvents+3)
	}
	newEvents := events[beforeEvents:]
	if newEvents[0].Type != "segment_voided" || newEvents[1].Type != "segment_voided" || newEvents[2].Type != "segment_accepted" {
		t.Fatalf("new event types = [%s %s %s], want [segment_voided segment_voided segment_accepted]", newEvents[0].Type, newEvents[1].Type, newEvents[2].Type)
	}
	if newEvents[2].ID != resp.Cursor {
		t.Errorf("urgent accepted event id = %d, want response cursor %d", newEvents[2].ID, resp.Cursor)
	}
	for i, wantID := range []int64{second.ID, initial[2].SegmentID} {
		event := newEvents[i]
		payload := submitStoredPayload(t, event)
		if payload["segment_id"] != float64(wantID) {
			t.Errorf("voided event %d segment_id = %v, want %d", i, payload["segment_id"], wantID)
		}
		if payload["reason"] != "urgent_insert" || payload["reason_detail"] != req.Reason || payload["by"] != "alice" {
			t.Errorf("voided event %d fields = %v", i, payload)
		}
		if payload["next_base"] != urgentHead {
			t.Errorf("voided event %d next_base = %v, want %q", i, payload["next_base"], urgentHead)
		}
		if payload["target"] != "main" || payload["schema_version"] != float64(1) {
			t.Errorf("voided event %d identity = %v", i, payload)
		}
	}
	firstVoided := submitStoredPayload(t, newEvents[0])
	if firstVoided["branch"] != "train/main/2" || firstVoided["head"] != fixture.seg2 {
		t.Errorf("first voided event locator = %v", firstVoided)
	}
	accepted := submitStoredPayload(t, newEvents[2])
	if accepted["kind"] != "urgent" || accepted["reason"] != req.Reason || accepted["tag"] != "hotfix-1" || accepted["requested_by"] != "alice" {
		t.Errorf("urgent accepted payload = %v", accepted)
	}
	if accepted["schema_version"] != float64(1) || accepted["target"] != "main" {
		t.Errorf("urgent accepted identity = %v", accepted)
	}
	if accepted["segment_id"] != float64(4) || accepted["branch"] != req.Branch || accepted["base"] != req.Base || accepted["head"] != req.Head {
		t.Errorf("urgent accepted locator = %v", accepted)
	}
	if got := submitPayloadInt64Slice(t, accepted, "voided_segments"); !submitInt64Equal(got, []int64{2, 3}) {
		t.Errorf("urgent accepted voided_segments = %v, want [2 3]", got)
	}

	for _, wantID := range []int64{2, 3} {
		seg, found, err := svc.store.segmentByID(db, wantID)
		if err != nil || !found {
			t.Fatalf("loading voided segment %d: found=%v err=%v", wantID, found, err)
		}
		if seg.State != "voided" || seg.Ended == nil || !seg.Ended.UTC().Equal(supportTestTime) {
			t.Errorf("voided segment %d row = %+v", wantID, seg)
		}
		if seg.Why != req.Reason {
			t.Errorf("voided segment %d why = %q, want %q", wantID, seg.Why, req.Reason)
		}
	}
	firstSeg, _, _ := svc.store.segmentByID(db, initial[0].SegmentID)
	if firstSeg.State != "accepted" || firstSeg.Ended != nil {
		t.Errorf("first segment changed by urgent insert = %+v", firstSeg)
	}
	urgentSeg, found, err := svc.store.segmentByID(db, resp.SegmentID)
	if err != nil || !found {
		t.Fatalf("loading urgent segment: found=%v err=%v", found, err)
	}
	if urgentSeg.Kind != "urgent" || urgentSeg.State != "accepted" || urgentSeg.Base != fixture.seg1 || urgentSeg.Head != urgentHead {
		t.Errorf("urgent segment row = %+v", urgentSeg)
	}
	if urgentSeg.Tag != "hotfix-1" || urgentSeg.RequestedBy != "alice" || !urgentSeg.AcceptedAt.Equal(supportTestTime) || urgentSeg.Ended != nil {
		t.Errorf("urgent segment metadata = %+v", urgentSeg)
	}
	target, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
	if target.NextBase != urgentHead {
		t.Errorf("target next_base = %q, want %q", target.NextBase, urgentHead)
	}

	var actions []actionRow
	if err := db.Table("actions").Order("id ASC").Find(&actions).Error; err != nil {
		t.Fatalf("loading actions: %v", err)
	}
	if len(actions) != 2 {
		t.Fatalf("actions = %+v, want close_check_request and cancel_run", actions)
	}
	var closeIntent map[string]any
	if err := json.Unmarshal([]byte(actions[0].Intent), &closeIntent); err != nil {
		t.Fatalf("decoding close intent: %v", err)
	}
	if actions[0].Kind != "close_check_request" || actions[0].Status != "pending" || closeIntent["number"] != float64(checkPR) || closeIntent["branch"] != "train/main/2" || closeIntent["head"] != fixture.seg2 {
		t.Errorf("close action = %+v intent=%v", actions[0], closeIntent)
	}
	if _, ok := closeIntent["check_pr"]; ok {
		t.Errorf("close intent unexpectedly uses check_pr: %v", closeIntent)
	}
	var cancelIntent cancelRunIntent
	if err := json.Unmarshal([]byte(actions[1].Intent), &cancelIntent); err != nil {
		t.Fatalf("decoding cancel intent: %v", err)
	}
	if actions[1].Kind != "cancel_run" || actions[1].Status != "pending" || cancelIntent.RunID != 901 || cancelIntent.SegmentID != second.ID {
		t.Errorf("cancel action = %+v intent=%+v", actions[1], cancelIntent)
	}

	delivered := watcher.snapshot()
	if len(delivered) != 3 {
		t.Fatalf("watcher delivered %d events, want 3: %+v", len(delivered), delivered)
	}
	if delivered[0].Type != "segment_voided" || delivered[1].Type != "segment_voided" || delivered[2].Type != "segment_accepted" {
		t.Errorf("watcher event order = %s, %s, %s", delivered[0].Type, delivered[1].Type, delivered[2].Type)
	}
	if delivered[0].ID != newEvents[0].ID || delivered[2].ID != resp.Cursor {
		t.Errorf("watcher event ids = %d,%d,%d; want %d,%d,%d", delivered[0].ID, delivered[1].ID, delivered[2].ID, newEvents[0].ID, newEvents[1].ID, newEvents[2].ID)
	}

	replay, err := svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("urgent idempotent replay: %v", err)
	}
	if replay.SegmentID != resp.SegmentID || replay.State != "accepted" || replay.Position != 2 || replay.Cursor != resp.Cursor || len(replay.VoidedSegments) != 0 {
		t.Errorf("urgent replay response = %+v", replay)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != len(events) {
		t.Errorf("events after urgent replay = %d, want %d", got, len(events))
	}
	if got := submitTestCount(t, db, "actions"); got != 2 {
		t.Errorf("actions after urgent replay = %d, want 2", got)
	}
	if got := len(watcher.snapshot()); got != 3 {
		t.Errorf("watcher events after urgent replay = %d, want 3", got)
	}
}

// TestSubmitUrgentInsertPostCommitHooks checks urgent insert void hooks run after commit with committed state and events.
func TestSubmitUrgentInsertPostCommitHooks(t *testing.T) {
	t.Run("hooks run after commit and observe committed state", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		urgentHead := fixture.CommitBranch(fixture.seg1, "train/main/urgent", "urgent")
		gh := fixture.githubBranches()
		gh.setBranch("train/main/urgent", urgentHead)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		actor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
		for _, req := range []SubmitRequest{
			{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
			{Target: "main", Branch: "train/main/2", Head: fixture.seg2, Base: fixture.seg1, RequestedBy: "dev"},
			{Target: "main", Branch: "train/main/3", Head: fixture.seg3, Base: fixture.seg2, RequestedBy: "dev"},
		} {
			if _, err := svc.Submit(context.Background(), req); err != nil {
				t.Fatalf("seeding %s: %v", req.Branch, err)
			}
		}
		second, found, err := svc.store.segmentByID(db, 2)
		if err != nil || !found {
			t.Fatalf("loading second segment: found=%v err=%v", found, err)
		}
		checkPR := 77
		second.CheckPR = &checkPR
		if err := svc.store.updateSegment(db, second); err != nil {
			t.Fatalf("setting check_pr: %v", err)
		}
		run := runRow{SegmentID: second.ID, GitHubRunID: 931, RunAttempt: 1}
		supportInsertRun(t, db, svc.store, &run)
		watcher := newTestWatcher(16)
		if _, ok := actor.subscribeWatch(context.Background(), watcher); !ok {
			t.Fatal("subscribeWatch returned false")
		}

		var obs []string
		var errs []error
		var hookActions []actionRow
		hooks := &recordingVoidHooks{}
		hooks.onCall = func(kind, target string, segmentIDs, actionIDs []int64) {
			obs = append(obs, kind)
			if target != "main" {
				errs = append(errs, fmt.Errorf("hook target = %q, want main", target))
			}
			received := watcher.snapshot()
			if len(received) != 3 || received[0].Type != "segment_voided" || received[1].Type != "segment_voided" || received[2].Type != "segment_accepted" {
				errs = append(errs, fmt.Errorf("watcher events at %s hook = %+v, want two segment_voided then segment_accepted", kind, received))
			}
			targetRow, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
			if err != nil || !found || targetRow.NextBase != urgentHead {
				errs = append(errs, fmt.Errorf("target at %s hook = %+v found=%v err=%v", kind, targetRow, found, err))
			}
			open, err := svc.store.openSegments(db, svc.repoKey(), "main")
			if err != nil || len(open) != 2 || open[0].ID != 1 || open[1].Kind != "urgent" {
				errs = append(errs, fmt.Errorf("open segments at %s hook = %+v err=%v", kind, open, err))
			}
			var actions []actionRow
			if err := db.Table("actions").Where("repo = ? AND target = ?", svc.repoKey(), "main").Order("id ASC").Find(&actions).Error; err != nil {
				errs = append(errs, err)
			} else if len(actions) != 2 {
				errs = append(errs, fmt.Errorf("actions at %s hook = %d, want 2", kind, len(actions)))
			} else if kind == "segments" {
				hookActions = actions
				if len(segmentIDs) != 2 || segmentIDs[0] != second.ID || segmentIDs[1] != 3 {
					errs = append(errs, fmt.Errorf("segment hook IDs = %v, want [%d 3]", segmentIDs, second.ID))
				}
			} else if len(actionIDs) != 2 || actionIDs[0] != actions[0].ID || actionIDs[1] != actions[1].ID {
				errs = append(errs, fmt.Errorf("action hook IDs = %v, want [%d %d]", actionIDs, actions[0].ID, actions[1].ID))
			}
		}
		svc.voidSegmentHook = hooks
		svc.pendingActionHook = hooks

		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main",
			Branch:      "train/main/urgent",
			Head:        urgentHead,
			Base:        fixture.seg1,
			Mode:        "urgent",
			Reason:      "urgent fix",
			RequestedBy: "alice",
		})
		if err != nil {
			t.Fatalf("urgent submit: %v", err)
		}
		if len(errs) != 0 {
			t.Errorf("hook observations: %v", errs)
		}
		if len(obs) != 2 || obs[0] != "segments" || obs[1] != "actions" {
			t.Errorf("hook order = %v, want [segments actions]", obs)
		}
		if resp.SegmentID != 4 || resp.Position != 2 || !submitInt64Equal(resp.VoidedSegments, []int64{2, 3}) {
			t.Errorf("urgent response = %+v, want id 4 position 2 voiding [2 3]", resp)
		}
		if len(hookActions) != 2 || hookActions[0].Kind != "close_check_request" || hookActions[1].Kind != "cancel_run" {
			t.Errorf("hook observed actions = %+v", hookActions)
		}
		calls := hooks.snapshotCalls()
		if len(calls) != 2 || len(calls[0].SegmentIDs) != 2 || len(calls[1].ActionIDs) != 2 {
			t.Errorf("recorded hook calls = %+v", calls)
		}
	})

	t.Run("hook error does not roll back committed submit", func(t *testing.T) {
		fixture := newSubmitChainFixture(t)
		urgentHead := fixture.CommitBranch(fixture.seg1, "train/main/urgent", "urgent")
		gh := fixture.githubBranches()
		gh.setBranch("train/main/urgent", urgentHead)
		svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
		logs := &syncBuffer{}
		svc.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		submitRegisterTarget(t, svc, gh, "main", fixture.base)
		for _, req := range []SubmitRequest{
			{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
			{Target: "main", Branch: "train/main/2", Head: fixture.seg2, Base: fixture.seg1, RequestedBy: "dev"},
		} {
			if _, err := svc.Submit(context.Background(), req); err != nil {
				t.Fatalf("seeding %s: %v", req.Branch, err)
			}
		}
		second, found, err := svc.store.segmentByID(db, 2)
		if err != nil || !found {
			t.Fatalf("loading second segment: found=%v err=%v", found, err)
		}
		checkPR := 78
		second.CheckPR = &checkPR
		if err := svc.store.updateSegment(db, second); err != nil {
			t.Fatalf("setting check_pr: %v", err)
		}
		run := runRow{SegmentID: second.ID, GitHubRunID: 932, RunAttempt: 1}
		supportInsertRun(t, db, svc.store, &run)
		hooks := &recordingVoidHooks{
			segmentErr: errors.New("segment hook failed"),
			actionErr:  errors.New("action hook failed"),
		}
		svc.voidSegmentHook = hooks
		svc.pendingActionHook = hooks

		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main",
			Branch:      "train/main/urgent",
			Head:        urgentHead,
			Base:        fixture.seg1,
			Mode:        "urgent",
			Reason:      "urgent fix",
			RequestedBy: "alice",
		})
		if err != nil {
			t.Fatalf("urgent submit returned error after hook failure: %v", err)
		}
		if resp.SegmentID != 3 || resp.Position != 2 || !submitInt64Equal(resp.VoidedSegments, []int64{2}) {
			t.Errorf("urgent response = %+v, want id 3 position 2 voiding [2]", resp)
		}
		seg, found, err := svc.store.segmentByID(db, second.ID)
		if err != nil || !found || seg.State != "voided" || seg.Ended == nil {
			t.Errorf("committed voided segment = %+v found=%v err=%v", seg, found, err)
		}
		events := submitStoredEvents(t, db, "acme/app", "main")
		if len(events) != 4 || events[2].Type != "segment_voided" || events[3].Type != "segment_accepted" {
			t.Errorf("committed events = %+v, want seeded accepts followed by segment_voided then segment_accepted", events)
		}
		if actions := submitTestCount(t, db, "actions"); actions != 2 {
			t.Errorf("committed actions = %d, want 2", actions)
		}
		targetRow, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
		if err != nil || !found || targetRow.NextBase != urgentHead {
			t.Errorf("committed target = %+v found=%v err=%v", targetRow, found, err)
		}
		calls := hooks.snapshotCalls()
		if len(calls) != 2 || calls[0].Kind != "segments" || calls[1].Kind != "actions" {
			t.Errorf("hook calls after first error = %+v, want both segments and actions", calls)
		}
		if !strings.Contains(logs.String(), "train post-commit hook failed") {
			t.Errorf("hook failures were not logged: %q", logs.String())
		}
	})
}

// TestSubmitUrgentInsertAtTargetHead checks an urgent submit at the target head inserts at the front of the queue.
func TestSubmitUrgentInsertAtTargetHead(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	urgentHead := fixture.CommitBranch(fixture.base, "train/main/urgent", "urgent-t0")
	gh := fixture.githubBranches()
	gh.setBranch("train/main/urgent", urgentHead)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	for _, req := range []SubmitRequest{
		{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
		{Target: "main", Branch: "train/main/2", Head: fixture.seg2, Base: fixture.seg1, RequestedBy: "dev"},
	} {
		if _, err := svc.Submit(context.Background(), req); err != nil {
			t.Fatalf("seeding %s: %v", req.Branch, err)
		}
	}
	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/urgent",
		Head:        urgentHead,
		Base:        fixture.base,
		RequestedBy: "alice",
		Mode:        "urgent",
		Reason:      "emergency fix",
	}
	resp, err := svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("urgent submit at target head: %v", err)
	}
	if resp.SegmentID != 3 || resp.Position != 1 || resp.State != "accepted" {
		t.Errorf("urgent head response = %+v, want id 3 position 1", resp)
	}
	if !submitInt64Equal(resp.VoidedSegments, []int64{1, 2}) {
		t.Errorf("voided_segments = %v, want [1 2]", resp.VoidedSegments)
	}
	events := submitStoredEvents(t, db, "acme/app", "main")
	if len(events) != 5 {
		t.Fatalf("events = %d, want 5", len(events))
	}
	if events[2].Type != "segment_voided" || events[3].Type != "segment_voided" || events[4].Type != "segment_accepted" {
		t.Errorf("urgent event types = %s, %s, %s; want segment_voided, segment_voided, segment_accepted", events[2].Type, events[3].Type, events[4].Type)
	}
	if events[4].ID != resp.Cursor {
		t.Errorf("last event id = %d, want cursor %d", events[4].ID, resp.Cursor)
	}
	for _, row := range events[2:4] {
		payload := submitStoredPayload(t, row)
		if payload["reason"] != "urgent_insert" || payload["next_base"] != urgentHead || payload["by"] != "alice" || payload["reason_detail"] != req.Reason {
			t.Errorf("voided payload = %v", payload)
		}
	}
	acceptedPayload := submitStoredPayload(t, events[4])
	if acceptedPayload["kind"] != "urgent" || acceptedPayload["reason"] != req.Reason || acceptedPayload["requested_by"] != "alice" {
		t.Errorf("urgent accepted payload = %v", acceptedPayload)
	}
}

// TestSubmitUrgentAtTailAndBrokenTarget checks urgent submission at the queue tail and on a broken target.
func TestSubmitUrgentAtTailAndBrokenTarget(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	tailHead := fixture.CommitBranch(fixture.seg1, "train/main/tail", "tail")
	gh := fixture.githubBranches()
	gh.setBranch("train/main/tail", tailHead)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	first := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/1",
		Head:        fixture.seg1,
		Base:        fixture.base,
		RequestedBy: "dev",
	}
	if _, err := svc.Submit(context.Background(), first); err != nil {
		t.Fatalf("submitting first segment: %v", err)
	}
	row, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	brokenAt := supportTestTime.Add(-time.Minute)
	row.BrokenAt = &brokenAt
	row.BrokenHead = fixture.base
	row.BrokenDetail = "target checks failed"
	if err := svc.store.updateTarget(db, row); err != nil {
		t.Fatalf("seeding broken target: %v", err)
	}
	reason := strings.Repeat("r", 1024)
	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/tail",
		Head:        tailHead,
		Base:        fixture.seg1,
		Tag:         "broken-fix",
		RequestedBy: "alice",
		Mode:        "urgent",
		Reason:      reason,
	}
	resp, err := svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("urgent submit on broken target: %v", err)
	}
	if resp.SegmentID != 2 || resp.State != "accepted" || resp.Position != 2 || len(resp.VoidedSegments) != 0 {
		t.Errorf("tail urgent response = %+v, want accepted id 2 position 2 with empty voided", resp)
	}
	if resp.VoidedSegments == nil {
		t.Errorf("voided_segments is nil, want empty array")
	}
	events := submitStoredEvents(t, db, "acme/app", "main")
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if events[1].Type != "segment_accepted" {
		t.Fatalf("second event type = %s, want segment_accepted", events[1].Type)
	}
	payload := submitStoredPayload(t, events[1])
	if payload["kind"] != "urgent" || payload["reason"] != reason || payload["tag"] != "broken-fix" || payload["requested_by"] != "alice" {
		t.Errorf("tail urgent payload = %v", payload)
	}
	if got := submitPayloadInt64Slice(t, payload, "voided_segments"); len(got) != 0 {
		t.Errorf("tail urgent voided_segments = %v, want empty array", got)
	}
	firstSeg, _, _ := svc.store.segmentByID(db, 1)
	if firstSeg.State != "accepted" || firstSeg.Ended != nil {
		t.Errorf("first segment changed by tail urgent insert = %+v", firstSeg)
	}
	target, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
	if target.NextBase != tailHead {
		t.Errorf("next_base = %q, want %q", target.NextBase, tailHead)
	}
	if target.BrokenAt == nil || target.BrokenHead != fixture.base {
		t.Errorf("urgent submit cleared target breakage fields: %+v", target)
	}
}

// TestSubmitConcurrencySameNextBase checks concurrent submissions from the same next_base accept only one.
func TestSubmitConcurrencySameNextBase(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	branchA := fixture.CommitBranch(fixture.base, "train/main/a", "sega")
	branchB := fixture.CommitBranch(fixture.base, "train/main/b", "segb")
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/a", branchA)
	gh.setBranch("train/main/b", branchB)
	project := fixture.CloneProject()
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)

	reqA := SubmitRequest{Target: "main", Branch: "train/main/a", Head: branchA, Base: fixture.base, RequestedBy: "alice"}
	reqB := SubmitRequest{Target: "main", Branch: "train/main/b", Head: branchB, Base: fixture.base, RequestedBy: "bob"}
	type outcome struct {
		resp SubmitResponse
		err  error
	}
	results := make([]outcome, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, req := range []SubmitRequest{reqA, reqB} {
		wg.Add(1)
		go func(idx int, request SubmitRequest) {
			defer wg.Done()
			<-start
			resp, err := svc.Submit(context.Background(), request)
			results[idx] = outcome{resp: resp, err: err}
		}(i, req)
	}
	close(start)
	wg.Wait()

	successes := 0
	conflicts := 0
	var winnerHead string
	for _, result := range results {
		if result.err == nil {
			successes++
			if result.resp.SegmentID == 0 || result.resp.State != "accepted" || result.resp.Position != 1 {
				t.Errorf("successful concurrent response = %+v", result.resp)
			}
			seg, found, err := svc.store.segmentByID(db, result.resp.SegmentID)
			if err != nil || !found {
				t.Fatalf("loading winning segment: found=%v err=%v", found, err)
			}
			winnerHead = seg.Head
			continue
		}
		conflicts++
		perr := submitCheckProblem(t, result.err, 409, "conflict")
		if _, ok := perr.Ext["next_base"]; !ok {
			t.Errorf("stale concurrent conflict lacks next_base: %v", perr.Ext)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("concurrent results: successes=%d conflicts=%d", successes, conflicts)
	}
	for _, result := range results {
		if result.err == nil {
			continue
		}
		perr := submitCheckProblem(t, result.err, 409, "conflict")
		if got := submitExtString(t, perr.Ext, "next_base"); got != winnerHead {
			t.Errorf("conflict next_base = %q, want winner head %q", got, winnerHead)
		}
		if got := submitExtString(t, perr.Ext, "current_target_head"); got != fixture.base {
			t.Errorf("conflict current_target_head = %q, want %q", got, fixture.base)
		}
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
	if target.NextBase != winnerHead {
		t.Errorf("target next_base = %q, want winner head %q", target.NextBase, winnerHead)
	}
}

// TestSubmitGitHubErrorsLeaveStateUnchanged checks GitHub errors during submit map to problems without changing state.
func TestSubmitGitHubErrorsLeaveStateUnchanged(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	head := strings.Repeat("2", 40)
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{
			name:       "github error",
			err:        &github.Error{Kind: github.GitHub, Status: 500, Message: "boom"},
			wantStatus: 502,
			wantCode:   "github-error",
		},
		{
			name:       "auth error",
			err:        &github.Error{Kind: github.Auth, Status: 401, Message: "bad token"},
			wantStatus: 502,
			wantCode:   "auth-error",
		},
		{
			name:       "rate limited",
			err:        &github.Error{Kind: github.RateLimited, Status: 429, Message: "slow", RetryAfter: 3 * time.Second},
			wantStatus: 503,
			wantCode:   "rate-limited",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub()
			svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
			submitRegisterTarget(t, svc, gh, "main", targetHead)
			before, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
			gh.setBranch("train/main/seg", head)
			gh.setBranchError("train/main/seg", tc.err)
			req := SubmitRequest{
				Target:      "main",
				Branch:      "train/main/seg",
				Head:        head,
				Base:        targetHead,
				RequestedBy: "dev",
			}
			_, err := svc.Submit(context.Background(), req)
			perr := submitCheckProblem(t, err, tc.wantStatus, tc.wantCode)
			if tc.wantCode == "rate-limited" && perr.Headers["Retry-After"] != "3" {
				t.Errorf("Retry-After = %q, want 3", perr.Headers["Retry-After"])
			}
			after, _, _ := svc.store.targetByKey(db, svc.repoKey(), "main")
			if after.NextBase != before.NextBase || after.LastCursor != before.LastCursor || after.TargetHead != before.TargetHead {
				t.Errorf("target changed after %s: before=%+v after=%+v", tc.name, before, after)
			}
			if got := submitTestCount(t, db, "segments"); got != 0 {
				t.Errorf("segments = %d, want 0", got)
			}
			if got := submitTestCount(t, db, "events"); got != 0 {
				t.Errorf("events = %d, want 0", got)
			}
		})
	}
}

// TestSubmitNormalIgnoresReasonField checks normal mode accepts and ignores a reason field.
func TestSubmitNormalIgnoresReasonField(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	gh := fixture.githubBranches()
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/1",
		Head:        fixture.seg1,
		Base:        fixture.base,
		RequestedBy: "dev",
		Mode:        "normal",
		Reason:      strings.Repeat("x", 2048),
	}
	resp, err := svc.Submit(context.Background(), req)
	if err != nil {
		t.Fatalf("normal submit with long reason: %v", err)
	}
	if resp.SegmentID != 1 || resp.State != "accepted" {
		t.Errorf("normal submit response = %+v", resp)
	}
	events := submitStoredEvents(t, db, "acme/app", "main")
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1", len(events))
	}
	if _, ok := submitStoredPayload(t, events[0])["reason"]; ok {
		t.Errorf("normal segment_accepted payload should not carry reason: %s", events[0].Payload)
	}
}

// TestSubmitUrgentConflictFromInsertPointShowsOnlyInsertPoints checks urgent insert-point conflicts carry only next_base and insert_points.
func TestSubmitUrgentConflictFromInsertPointShowsOnlyInsertPoints(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	gh := fixture.githubBranches()
	gh.setBranch("train/main/urgent", fixture.seg3)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, fixture.project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	for _, req := range []SubmitRequest{
		{Target: "main", Branch: "train/main/1", Head: fixture.seg1, Base: fixture.base, RequestedBy: "dev"},
	} {
		if _, err := svc.Submit(context.Background(), req); err != nil {
			t.Fatalf("seeding %s: %v", req.Branch, err)
		}
	}
	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/urgent",
		Head:        fixture.seg3,
		Base:        strings.Repeat("4", 40),
		RequestedBy: "dev",
		Mode:        "urgent",
		Reason:      "hotfix",
	}
	_, err := svc.Submit(context.Background(), req)
	perr := submitCheckProblem(t, err, 409, "conflict")
	if got := submitExtString(t, perr.Ext, "next_base"); got != fixture.seg1 {
		t.Errorf("next_base = %q, want %q", got, fixture.seg1)
	}
	if got := submitExtStrings(t, perr.Ext, "insert_points"); !submitStringsEqual(got, []string{fixture.base, fixture.seg1}) {
		t.Errorf("insert_points = %v", got)
	}
	if got := submitTestCount(t, db, "segments"); got != 1 {
		t.Errorf("segments = %d, want 1", got)
	}
	if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
}

// TestSubmitUniqueInsertConflictMapsToBranchInFlight checks a unique-constraint race maps to branch_in_flight.
func TestSubmitUniqueInsertConflictMapsToBranchInFlight(t *testing.T) {
	db := newStoreTestDB(t)
	st := newStore(db)
	repo := "acme/app"
	target := targetRow{
		Repo:           repo,
		Target:         "main",
		TargetHead:     strings.Repeat("1", 40),
		NextBase:       strings.Repeat("1", 40),
		LastLandedHead: strings.Repeat("1", 40),
		Updated:        supportTestTime,
	}
	if err := st.createTarget(db, target); err != nil {
		t.Fatalf("creating target: %v", err)
	}
	branch := "train/main/conflict"
	existing := segmentRow{
		Repo:        repo,
		Target:      "main",
		Branch:      branch,
		Kind:        "segment",
		Base:        target.TargetHead,
		Head:        strings.Repeat("2", 40),
		RequestedBy: "dev",
		State:       "accepted",
		AcceptedAt:  supportTestTime,
	}
	if err := st.insertSegment(db, &existing); err != nil {
		t.Fatalf("seeding open segment: %v", err)
	}
	var insertErr error
	var returned error
	err := db.Transaction(func(tx *gorm.DB) error {
		duplicate := existing
		duplicate.ID = 0
		duplicate.Target = "main/sub"
		if err := st.insertSegment(tx, &duplicate); err != nil {
			insertErr = err
			returned = submitInsertError(tx, repo, branch, err)
			return returned
		}
		return errors.New("duplicate open branch insert succeeded")
	})
	if insertErr == nil {
		t.Fatal("duplicate open branch insert did not fail")
	}
	if err == nil {
		t.Fatal("expected transaction to return the branch-in-flight sentinel")
	}
	var inFlight submitBranchInFlight
	if !errors.As(returned, &inFlight) {
		t.Fatalf("submitInsertError returned %v, want submitBranchInFlight", returned)
	}
	if inFlight.ID != existing.ID {
		t.Errorf("branch in flight id = %d, want existing segment id %d", inFlight.ID, existing.ID)
	}
	svc := &Service{}
	problemErr := submitCommitProblem(svc, repo, "normal", target, nil, SubmitRequest{Target: "main", Branch: branch}, returned)
	perr := submitCheckProblem(t, problemErr, 409, "conflict")
	if got := submitExtInt64(t, perr.Ext, "branch_in_flight"); got != existing.ID {
		t.Errorf("mapped branch_in_flight = %d, want %d", got, existing.ID)
	}
	if got := submitTestCount(t, db, "segments"); got != 1 {
		t.Errorf("segments after rollback = %d, want 1", got)
	}
}

func submitStringsEqual(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

// TestSubmitContextEnded checks a canceled or expired context during submit returns the base 500 problem.
func TestSubmitContextEnded(t *testing.T) {
	targetHead := strings.Repeat("1", 40)
	head := strings.Repeat("2", 40)
	req := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/seg",
		Head:        head,
		Base:        targetHead,
		RequestedBy: "dev",
	}

	t.Run("github deadline maps to github-error 502", func(t *testing.T) {
		gh := newFakeGitHub()
		svc, _, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
		submitRegisterTarget(t, svc, gh, "main", targetHead)
		gh.setBranchError("main", context.DeadlineExceeded)
		gh.setBranch("train/main/seg", head)
		_, err := svc.Submit(context.Background(), req)
		perr := submitCheckProblem(t, err, http.StatusBadGateway, "github-error")
		if perr.Title != "GitHub request failed" || perr.Detail != "GitHub request timed out" {
			t.Errorf("problem title/detail = %q/%q, want GitHub request failed/timed out", perr.Title, perr.Detail)
		}
	})

	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{
			name: "canceled context returns base 500",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
		},
		{
			name: "deadline context returns base 500",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				return ctx, cancel
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub()
			svc, _, _ := newSubmitTestEnv(t, supportTestConfig(), gh, "")
			submitRegisterTarget(t, svc, gh, "main", targetHead)
			gh.setBranch("train/main/seg", head)
			ctx, cancel := tc.ctx()
			defer cancel()
			_, err := svc.Submit(ctx, req)
			if err == nil {
				t.Fatal("Submit with an ended context succeeded")
			}
			var perr *problem.Error
			if !errors.As(err, &perr) || perr == nil {
				t.Fatalf("Submit error %v is not *problem.Error", err)
			}
			if perr.Status != http.StatusInternalServerError || perr.Type != "" ||
				perr.Title != "Internal Server Error" || perr.Detail != "internal server error" {
				t.Errorf("problem = status %d type %q title %q detail %q, want base 500",
					perr.Status, perr.Type, perr.Title, perr.Detail)
			}
		})
	}
}

func waitActorActiveCommit(t *testing.T, a *targetActor) {
	t.Helper()
	deadline := time.Now().Add(testHangTimeout)
	for {
		a.mu.Lock()
		active := a.activeCommits
		a.mu.Unlock()
		if active > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for actor commit to start")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestSubmitEventTimesSampledInsideTransaction checks a pause commit on another target does not make segment_accepted precede it by id.
func TestSubmitEventTimesSampledInsideTransaction(t *testing.T) {
	fixture := newSubmitChainFixture(t)
	gh := fixture.githubBranches()
	clk := newTestClock(supportTestTime)
	db := newWALStoreTestDB(t)
	svc, err := New(Options{
		Config:   supportTestConfig(),
		RepoRoot: fixture.project,
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("creating submit service: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		if err := svc.Stop(ctx); err != nil {
			t.Errorf("stopping submit service: %v", err)
		}
	})
	mainActor := submitRegisterTarget(t, svc, gh, "main", fixture.base)
	submitRegisterTarget(t, svc, gh, "integ/a", fixture.base)

	entered := make(chan struct{})
	release := make(chan struct{})
	var paused atomic.Bool
	const callbackName = "test:hold_pause_transaction"
	_ = db.Callback().Query().After("gorm:query").Register(callbackName, func(q *gorm.DB) {
		if _, ok := q.Statement.ConnPool.(*sql.Tx); !ok || !paused.CompareAndSwap(false, true) {
			return
		}
		close(entered)
		<-release
	})
	t.Cleanup(func() { db.Callback().Query().Remove(callbackName) })

	pauseDone := make(chan error, 1)
	go func() {
		_, err := svc.Pause(context.Background(), PauseRequest{Target: "integ/a", RequestedBy: "ops"})
		pauseDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(testHangTimeout):
		t.Fatal("timed out waiting for pause transaction to hold the write lock")
	}

	type submitResult struct {
		resp SubmitResponse
		err  error
	}
	submitDone := make(chan submitResult, 1)
	go func() {
		resp, err := svc.Submit(context.Background(), SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        fixture.seg1,
			Base:        fixture.base,
			RequestedBy: "dev",
		})
		submitDone <- submitResult{resp: resp, err: err}
	}()
	waitActorActiveCommit(t, mainActor)
	const advance = time.Minute
	clk.Advance(advance)
	commitAt := supportTestTime.Add(advance)
	close(release)

	if err := <-pauseDone; err != nil {
		t.Fatalf("Pause: %v", err)
	}
	result := <-submitDone
	if result.err != nil {
		t.Fatalf("Submit: %v", result.err)
	}
	if !result.resp.AcceptedAt.Equal(commitAt) {
		t.Errorf("accepted_at = %v, want %v", result.resp.AcceptedAt, commitAt)
	}
	var rows []eventRow
	if err := db.Table("events").Order("id ASC").Find(&rows).Error; err != nil {
		t.Fatalf("loading events: %v", err)
	}
	if len(rows) != 2 || rows[0].Type != "target_paused" || rows[1].Type != "segment_accepted" {
		t.Fatalf("events = %+v, want target_paused then segment_accepted", rows)
	}
	if !rows[0].At.Equal(commitAt) {
		t.Errorf("target_paused at = %v, want %v", rows[0].At, commitAt)
	}
	if !rows[1].At.Equal(commitAt) {
		t.Errorf("segment_accepted at = %v, want %v", rows[1].At, commitAt)
	}
}
