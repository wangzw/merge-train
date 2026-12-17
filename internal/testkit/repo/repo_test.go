package repo_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
	"github.com/wangzw/merge-train/internal/testkit/repo"
)

type refUpdateFailure interface {
	error
	IsNotFastForward() bool
	IsRefNotFound() bool
}

var _ refUpdateFailure = (*repo.RefUpdateError)(nil)

// TestRepoProcessHelper runs failure scenarios in a subprocess so the parent test can assert failures.
func TestRepoProcessHelper(t *testing.T) {
	mode := os.Getenv("MERGE_TRAIN_REPO_TEST_HELPER")
	if mode == "" {
		return
	}
	switch mode {
	case "missing-git":
		_ = repo.NewRepo(t)
	case "command-failure":
		r := repo.NewRepo(t)
		_ = r.Head("no-such-ref")
	default:
		t.Fatalf("unknown helper mode %q", mode)
	}
}

// TestNewRepoFailsWhenGitIsMissing checks that a missing git executable fails clearly instead of skipping.
func TestNewRepoFailsWhenGitIsMissing(t *testing.T) {
	out, err := runRepoHelper(t, "missing-git", map[string]string{"PATH": t.TempDir()})
	if err == nil {
		t.Fatalf("helper with missing git succeeded:\n%s", out)
	}
	if !strings.Contains(out, "git") || !strings.Contains(out, "not found") {
		t.Fatalf("failure does not name missing git:\n%s", out)
	}
	if strings.Contains(out, "--- SKIP") {
		t.Fatalf("missing git skipped the test:\n%s", out)
	}
}

// TestRepoCommandFailureFailsWithStderr checks that git command failures fail the test and include stderr.
func TestRepoCommandFailureFailsWithStderr(t *testing.T) {
	out, err := runRepoHelper(t, "command-failure", nil)
	if err == nil {
		t.Fatalf("helper with failing git command succeeded:\n%s", out)
	}
	if !strings.Contains(out, "stderr") || !strings.Contains(out, "fatal:") {
		t.Fatalf("failure does not include git stderr:\n%s", out)
	}
	if strings.Contains(out, "--- SKIP") {
		t.Fatalf("failing git command skipped the test:\n%s", out)
	}
}

// TestRepoLayoutAndCleanup checks sandbox directory layout, paths and cleanup by the testing package.
func TestRepoLayoutAndCleanup(t *testing.T) {
	probe := newGitProbe(t)
	root := filepath.Join(t.TempDir(), "sandbox")
	r := repo.NewRepo(t, repo.WithRoot(root))

	assertEqual(t, "RemoteURL", r.RemoteURL(), filepath.Join(root, "remote.git"))
	assertEqual(t, "ProjectDir", r.ProjectDir(), filepath.Join(root, "project"))
	for _, name := range []string{"remote.git", "project", "sessions"} {
		path := filepath.Join(root, name)
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("layout entry %s missing: %v", name, err)
		}
	}
	if !filepath.IsAbs(r.RemoteURL()) || !filepath.IsAbs(r.ProjectDir()) {
		t.Fatalf("fixture paths are not absolute: remote=%q project=%q", r.RemoteURL(), r.ProjectDir())
	}
	if bare := probe.must(r.RemoteURL(), "rev-parse", "--is-bare-repository"); bare != "true" {
		t.Fatalf("remote is not bare: %q", bare)
	}
	if origin := probe.must(r.ProjectDir(), "remote", "get-url", "origin"); origin != r.RemoteURL() {
		t.Fatalf("project origin = %q, want %q", origin, r.RemoteURL())
	}

	var remotePath, projectPath, sessionsPath string
	t.Run("cleanup", func(t *testing.T) {
		rr := repo.NewRepo(t)
		remotePath = rr.RemoteURL()
		projectPath = rr.ProjectDir()
		sessionsPath = filepath.Join(filepath.Dir(remotePath), "sessions")
		for _, path := range []string{remotePath, projectPath, sessionsPath} {
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("fixture path %s missing: %v", path, err)
			}
		}
	})
	for _, path := range []string{remotePath, projectPath, sessionsPath} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("fixture path %s still exists after test cleanup: %v", path, err)
		}
	}
}

// TestNewRepoDisablesAutoMaintenance checks fixture repositories turn off git maintenance and auto-gc that could write after commands return.
func TestNewRepoDisablesAutoMaintenance(t *testing.T) {
	probe := newGitProbe(t)
	r := repo.NewRepo(t)
	worktree := r.Worktree("session-a")
	settings := []struct {
		key   string
		value string
	}{
		{"maintenance.auto", "false"},
		{"gc.auto", "0"},
		{"gc.autoDetach", "false"},
	}
	for _, target := range []struct {
		name string
		dir  string
	}{
		{"remote", r.RemoteURL()},
		{"project", r.ProjectDir()},
		{"worktree", worktree.Path()},
	} {
		for _, setting := range settings {
			if got := probe.must(target.dir, "config", "--get", setting.key); got != setting.value {
				t.Errorf("%s %s = %q, want %q", target.name, setting.key, got, setting.value)
			}
		}
	}
}

// TestRepoDeterministicCommitGraph checks fixed metadata, identical SHAs across repos, linear history and merge parents.
func TestRepoDeterministicCommitGraph(t *testing.T) {
	probe := newGitProbe(t)
	type graph struct {
		base     string
		main2    string
		feature1 string
		feature2 string
		merge    string
	}
	build := func(t *testing.T, root string) (*repo.Repo, graph) {
		t.Helper()
		r := repo.NewRepo(t, repo.WithRoot(root))
		base := r.Commit("main", map[string]string{
			"README.md":   "base\n",
			"src/app.txt": "v1\n",
		})
		main2 := r.Commit("main", map[string]string{"src/app.txt": "v2\n"})
		feature1 := r.Commit("feature", map[string]string{"feature.txt": "f1\n"})
		feature2 := r.Commit("feature", map[string]string{"feature.txt": "f2\n"})
		merge := r.Merge("feature", "main")
		return r, graph{base: base, main2: main2, feature1: feature1, feature2: feature2, merge: merge}
	}

	r1, g1 := build(t, t.TempDir())
	r2, g2 := build(t, t.TempDir())
	if g1 != g2 {
		t.Fatalf("identical operations produced different SHAs:\nfirst:  %+v\nsecond: %+v", g1, g2)
	}

	assertEqual(t, "main head", r1.Head("main"), g1.merge)
	assertEqual(t, "feature head", r1.Head("feature"), g1.feature2)
	assertEqual(t, "HEAD", r1.Head("HEAD"), g1.merge)

	assertParents(t, probe, r1.ProjectDir(), g1.base, nil)
	assertParents(t, probe, r1.ProjectDir(), g1.main2, []string{g1.base})
	assertParents(t, probe, r1.ProjectDir(), g1.feature1, []string{g1.main2})
	assertParents(t, probe, r1.ProjectDir(), g1.feature2, []string{g1.feature1})
	assertParents(t, probe, r1.ProjectDir(), g1.merge, []string{g1.main2, g1.feature2})

	const fixedIdentity = "merge-train testkit|testkit@merge-train.invalid|1767225600|merge-train testkit|testkit@merge-train.invalid|1767225600"
	assertCommitMetadata(t, probe, "base", r1.ProjectDir(), g1.base, fixedIdentity, "fixture commit")
	assertCommitMetadata(t, probe, "merge", r1.ProjectDir(), g1.merge, fixedIdentity, "fixture merge feature into main")
	assertCommitMetadata(t, probe, "second repo base", r2.ProjectDir(), g2.base, fixedIdentity, "fixture commit")

	assertFileContent(t, filepath.Join(r1.ProjectDir(), "README.md"), "base\n")
	assertFileContent(t, filepath.Join(r1.ProjectDir(), "src", "app.txt"), "v2\n")
	assertFileContent(t, filepath.Join(r1.ProjectDir(), "feature.txt"), "f2\n")
}

// TestRepoDivergentHistory checks that diverging commits on two branches have a shared ancestor and no ancestry between heads.
func TestRepoDivergentHistory(t *testing.T) {
	probe := newGitProbe(t)
	r := repo.NewRepo(t)
	r.Commit("main", map[string]string{"base.txt": "base\n"})
	shared := r.Commit("main", map[string]string{"shared.txt": "shared\n"})
	feature := r.Commit("feature", map[string]string{"feature.txt": "feature\n"})
	mainTip := r.Commit("main", map[string]string{"main.txt": "main\n"})

	assertParents(t, probe, r.ProjectDir(), feature, []string{shared})
	assertParents(t, probe, r.ProjectDir(), mainTip, []string{shared})
	if !probe.fails(r.ProjectDir(), "merge-base", "--is-ancestor", mainTip, feature) {
		t.Fatalf("main tip %s is unexpectedly an ancestor of feature %s", mainTip, feature)
	}
	if !probe.fails(r.ProjectDir(), "merge-base", "--is-ancestor", feature, mainTip) {
		t.Fatalf("feature %s is unexpectedly an ancestor of main tip %s", feature, mainTip)
	}
	assertEqual(t, "merge base", probe.must(r.ProjectDir(), "merge-base", mainTip, feature), shared)
	if !probe.fails(r.ProjectDir(), "cat-file", "-e", mainTip+":feature.txt") {
		t.Fatalf("main tip unexpectedly contains feature.txt")
	}
	if !probe.fails(r.ProjectDir(), "cat-file", "-e", feature+":main.txt") {
		t.Fatalf("feature unexpectedly contains main.txt")
	}
}

// TestRepoCustomDefaultBranch checks WithDefaultBranch across commit, push and session clone.
func TestRepoCustomDefaultBranch(t *testing.T) {
	r := repo.NewRepo(t, repo.WithDefaultBranch("trunk"))
	commit := r.Commit("trunk", map[string]string{"README.md": "trunk\n"})
	r.Push("trunk")

	sha, ok := r.RemoteHead("trunk")
	if !ok || sha != commit {
		t.Fatalf("remote trunk = (%q, %v), want (%q, true)", sha, ok, commit)
	}
	if sha, ok := r.RemoteHead("main"); ok || sha != "" {
		t.Fatalf("default branch main unexpectedly exists: (%q, %v)", sha, ok)
	}

	w := r.Worktree("session")
	assertEqual(t, "worktree HEAD", w.Head("HEAD"), commit)
	assertEqual(t, "worktree trunk", w.Head("trunk"), commit)
}

// TestRepoPushAndRemoteRefs checks push, remote ref reads, fast-forward updates and ref error results.
func TestRepoPushAndRemoteRefs(t *testing.T) {
	r := repo.NewRepo(t)
	base := r.Commit("main", map[string]string{"a.txt": "1\n"})
	if sha, ok := r.RemoteHead("main"); ok || sha != "" {
		t.Fatalf("remote main before push = (%q, %v), want (\"\", false)", sha, ok)
	}
	r.Push("main")
	assertEqual(t, "remote main after push", requireRemoteHead(t, r, "main"), base)
	assertEqual(t, "remote full ref", requireRemoteHead(t, r, "refs/heads/main"), base)

	feature := r.Commit("feature", map[string]string{"b.txt": "2\n"})
	r.Push("feature")
	if err := r.UpdateRemoteRef("main", feature); err != nil {
		t.Fatalf("fast-forward UpdateRemoteRef failed: %v", err)
	}
	assertEqual(t, "remote main after fast-forward", requireRemoteHead(t, r, "main"), feature)
	assertEqual(t, "local main unchanged by remote update", r.Head("main"), base)

	if err := r.UpdateRemoteRef("main", feature); err != nil {
		t.Fatalf("idempotent UpdateRemoteRef failed: %v", err)
	}

	notFF := requireRefUpdateError(t, r.UpdateRemoteRef("main", base))
	if !notFF.IsNotFastForward() || notFF.IsRefNotFound() {
		t.Fatalf("non-fast-forward error flags = (notFF=%v, notFound=%v)", notFF.IsNotFastForward(), notFF.IsRefNotFound())
	}
	assertEqual(t, "remote main unchanged after rejected update", requireRemoteHead(t, r, "main"), feature)

	missingRef := requireRefUpdateError(t, r.UpdateRemoteRef("missing", feature))
	if !missingRef.IsRefNotFound() || missingRef.IsNotFastForward() {
		t.Fatalf("missing ref error flags = (notFF=%v, notFound=%v)", missingRef.IsNotFastForward(), missingRef.IsRefNotFound())
	}
	missingCommit := requireRefUpdateError(t, r.UpdateRemoteRef("main", strings.Repeat("0", 40)))
	if !missingCommit.IsRefNotFound() || missingCommit.IsNotFastForward() {
		t.Fatalf("missing commit error flags = (notFF=%v, notFound=%v)", missingCommit.IsNotFastForward(), missingCommit.IsRefNotFound())
	}

	localOnly := r.Commit("local-only", map[string]string{"c.txt": "3\n"})
	if err := r.UpdateRemoteRef("main", localOnly); err != nil {
		t.Fatalf("UpdateRemoteRef from project-local commit failed: %v", err)
	}
	assertEqual(t, "remote main after local-only fast-forward", requireRemoteHead(t, r, "main"), localOnly)

	slashBranch := "train/main/2026-01-01"
	slash := r.Commit(slashBranch, map[string]string{"slash.txt": "slash\n"})
	r.Push(slashBranch)
	assertEqual(t, "remote slash branch", requireRemoteHead(t, r, slashBranch), slash)

	if err := r.DeleteRemoteRef(slashBranch); err != nil {
		t.Fatalf("DeleteRemoteRef failed: %v", err)
	}
	if sha, ok := r.RemoteHead(slashBranch); ok || sha != "" {
		t.Fatalf("remote slash branch after delete = (%q, %v), want (\"\", false)", sha, ok)
	}
	assertEqual(t, "local slash branch kept", r.Head(slashBranch), slash)

	missingDelete := requireRefUpdateError(t, r.DeleteRemoteRef(slashBranch))
	if !missingDelete.IsRefNotFound() || missingDelete.IsNotFastForward() {
		t.Fatalf("missing delete error flags = (notFF=%v, notFound=%v)", missingDelete.IsNotFastForward(), missingDelete.IsRefNotFound())
	}

	if err := r.DeleteRemoteRef("main"); err != nil {
		t.Fatalf("DeleteRemoteRef main failed: %v", err)
	}
	if sha, ok := r.RemoteHead("main"); ok || sha != "" {
		t.Fatalf("remote main after delete = (%q, %v), want (\"\", false)", sha, ok)
	}
	assertEqual(t, "local main kept after remote delete", r.Head("main"), base)
}

// TestRepoRemoteHeadBrokenRemoteDoesNotFailTest checks that RemoteHead reports a
// broken remote through LastRemoteError and returns false without calling t.Fatalf
// from a handler goroutine.
func TestRepoRemoteHeadBrokenRemoteDoesNotFailTest(t *testing.T) {
	r := repo.NewRepo(t)
	base := r.Commit("main", map[string]string{"file.txt": "base\n"})
	r.Push("main")

	if sha, ok := r.RemoteHead("main"); !ok || sha != base {
		t.Fatalf("RemoteHead(main) = (%q, %v), want (%q, true)", sha, ok, base)
	}
	if err := r.LastRemoteError(); err != nil {
		t.Fatalf("LastRemoteError() after successful read = %v, want nil", err)
	}
	if sha, ok := r.RemoteHead("missing"); ok || sha != "" {
		t.Fatalf("RemoteHead(missing) = (%q, %v), want (\"\", false)", sha, ok)
	}
	if err := r.LastRemoteError(); err != nil {
		t.Fatalf("LastRemoteError() for missing branch = %v, want nil", err)
	}

	broken := r.RemoteURL() + ".broken"
	if err := os.Rename(r.RemoteURL(), broken); err != nil {
		t.Fatalf("break remote repository: %v", err)
	}

	type result struct {
		sha string
		ok  bool
	}
	results := make(chan result, 1)
	go func() {
		sha, ok := r.RemoteHead("main")
		results <- result{sha: sha, ok: ok}
	}()
	var got result
	select {
	case got = <-results:
	case <-time.After(testkit.HangTimeout):
		t.Fatal("RemoteHead did not return; it likely failed the test from the handler goroutine")
	}
	if got.ok || got.sha != "" {
		t.Fatalf("RemoteHead(main) on broken remote = (%q, %v), want (\"\", false)", got.sha, got.ok)
	}
	if err := r.LastRemoteError(); err == nil {
		t.Fatal("LastRemoteError() on broken remote = nil, want the git failure")
	}

	if err := os.Rename(broken, r.RemoteURL()); err != nil {
		t.Fatalf("restore remote repository: %v", err)
	}
	if sha, ok := r.RemoteHead("main"); !ok || sha != base {
		t.Fatalf("RemoteHead(main) after restore = (%q, %v), want (%q, true)", sha, ok, base)
	}
	if err := r.LastRemoteError(); err != nil {
		t.Fatalf("LastRemoteError() after subsequent success = %v, want nil", err)
	}
}

// TestRepoDeleteForcePushAndResetBranch checks local and remote differences for deletion, force push and branch reset.
func TestRepoDeleteForcePushAndResetBranch(t *testing.T) {
	probe := newGitProbe(t)
	r := repo.NewRepo(t)
	base := r.Commit("main", map[string]string{"file.txt": "base\n"})
	r.Push("main")

	feature := r.Commit("feature", map[string]string{"feature.txt": "feature\n"})
	r.Push("feature")
	assertEqual(t, "local feature before delete", r.Head("feature"), feature)
	assertEqual(t, "remote feature before delete", requireRemoteHead(t, r, "feature"), feature)
	r.DeleteBranch("feature")
	if !probe.fails(r.ProjectDir(), "show-ref", "--verify", "--quiet", "refs/heads/feature") {
		t.Fatalf("local feature branch still exists after DeleteBranch")
	}
	if sha, ok := r.RemoteHead("feature"); ok || sha != "" {
		t.Fatalf("remote feature branch after DeleteBranch = (%q, %v), want (\"\", false)", sha, ok)
	}
	assertEqual(t, "main local after deleting feature", r.Head("main"), base)
	assertEqual(t, "main remote after deleting feature", requireRemoteHead(t, r, "main"), base)

	dev1 := r.Commit("dev", map[string]string{"dev.txt": "v1\n"})
	r.Push("dev")
	dev2 := r.Commit("dev", map[string]string{"dev.txt": "v2\n"})
	assertEqual(t, "dev local before force push", r.Head("dev"), dev2)
	assertEqual(t, "dev remote before force push", requireRemoteHead(t, r, "dev"), dev1)

	r.ForcePush("dev", dev1)
	assertEqual(t, "dev local after backward force push", r.Head("dev"), dev2)
	assertEqual(t, "dev remote after backward force push", requireRemoteHead(t, r, "dev"), dev1)
	assertFileContent(t, filepath.Join(r.ProjectDir(), "dev.txt"), "v2\n")

	r.ForcePush("dev", dev2)
	assertEqual(t, "dev local after forward force push", r.Head("dev"), dev2)
	assertEqual(t, "dev remote after forward force push", requireRemoteHead(t, r, "dev"), dev2)

	dev3 := r.Commit("dev", map[string]string{"dev.txt": "v3\n"})
	assertEqual(t, "dev local before reset", r.Head("dev"), dev3)
	assertEqual(t, "dev remote before reset", requireRemoteHead(t, r, "dev"), dev2)
	r.ResetBranch("dev", dev2)
	assertEqual(t, "dev local after reset to dev2", r.Head("dev"), dev2)
	assertEqual(t, "dev remote after reset to dev2", requireRemoteHead(t, r, "dev"), dev2)
	assertFileContent(t, filepath.Join(r.ProjectDir(), "dev.txt"), "v2\n")

	dev4 := r.Commit("dev", map[string]string{"dev.txt": "v4\n"})
	assertEqual(t, "dev local before remote reset", r.Head("dev"), dev4)
	assertEqual(t, "dev remote before remote reset", requireRemoteHead(t, r, "dev"), dev2)
	r.ResetBranch("dev", dev4)
	assertEqual(t, "dev local after reset to dev4", r.Head("dev"), dev4)
	assertEqual(t, "dev remote after reset to dev4", requireRemoteHead(t, r, "dev"), dev4)

	r.ResetBranch("dev", base)
	assertEqual(t, "dev local after reset to base", r.Head("dev"), base)
	assertEqual(t, "dev remote after reset to base", requireRemoteHead(t, r, "dev"), base)
	assertFileContent(t, filepath.Join(r.ProjectDir(), "file.txt"), "base\n")
	if _, err := os.Stat(filepath.Join(r.ProjectDir(), "dev.txt")); !os.IsNotExist(err) {
		t.Fatalf("dev.txt still exists after reset to base: %v", err)
	}

	r.DeleteBranch("dev")
	if !probe.fails(r.ProjectDir(), "show-ref", "--verify", "--quiet", "refs/heads/dev") {
		t.Fatalf("local dev branch still exists after DeleteBranch")
	}
	if sha, ok := r.RemoteHead("dev"); ok || sha != "" {
		t.Fatalf("remote dev branch after DeleteBranch = (%q, %v), want (\"\", false)", sha, ok)
	}

	r.DeleteBranch("main")
	if !probe.fails(r.ProjectDir(), "show-ref", "--verify", "--quiet", "refs/heads/main") {
		t.Fatalf("local main branch still exists after DeleteBranch")
	}
	if sha, ok := r.RemoteHead("main"); ok || sha != "" {
		t.Fatalf("remote main branch after DeleteBranch = (%q, %v), want (\"\", false)", sha, ok)
	}
}

// TestRepoWorktreeConcurrentSessions checks independent session clones can commit and push distinct branches concurrently.
func TestRepoWorktreeConcurrentSessions(t *testing.T) {
	probe := newGitProbe(t)
	r := repo.NewRepo(t)
	base := r.Commit("main", map[string]string{"base.txt": "base\n"})
	r.Push("main")
	root := filepath.Dir(r.RemoteURL())

	worktreeA := r.Worktree("a")
	worktreeB := r.Worktree("b")
	assertEqual(t, "worktree a path", worktreeA.Path(), filepath.Join(root, "sessions", "a"))
	assertEqual(t, "worktree b path", worktreeB.Path(), filepath.Join(root, "sessions", "b"))
	for _, w := range []*repo.Worktree{worktreeA, worktreeB} {
		if _, err := os.Stat(filepath.Join(w.Path(), ".git")); err != nil {
			t.Fatalf("worktree %s has no .git: %v", w.Path(), err)
		}
		assertEqual(t, "worktree main head", w.Head("main"), base)
		assertEqual(t, "worktree origin", probe.must(w.Path(), "remote", "get-url", "origin"), r.RemoteURL())
	}
	if worktreeA.Path() == worktreeB.Path() || worktreeA.Path() == r.ProjectDir() {
		t.Fatalf("worktree paths are not independent: a=%q b=%q project=%q", worktreeA.Path(), worktreeB.Path(), r.ProjectDir())
	}

	type job struct {
		worktree *repo.Worktree
		branch   string
	}
	jobs := []job{
		{worktree: worktreeA, branch: "session-a"},
		{worktree: worktreeB, branch: "session-b"},
	}
	type result struct {
		branch string
		sha    string
	}
	start := make(chan struct{})
	results := make(chan result, len(jobs))
	var wg sync.WaitGroup
	for _, item := range jobs {
		wg.Add(1)
		go func(item job) {
			defer wg.Done()
			<-start
			sha := item.worktree.Commit(item.branch, map[string]string{item.branch + ".txt": item.branch + "\n"})
			item.worktree.Push(item.branch)
			results <- result{branch: item.branch, sha: sha}
		}(item)
	}
	close(start)
	wg.Wait()
	close(results)

	got := make(map[string]string)
	for res := range results {
		got[res.branch] = res.sha
	}
	for _, item := range jobs {
		sha, ok := got[item.branch]
		if !ok {
			t.Fatalf("no result for branch %s", item.branch)
		}
		assertEqual(t, "remote "+item.branch, requireRemoteHead(t, r, item.branch), sha)
		assertEqual(t, "worktree head "+item.branch, item.worktree.Head(item.branch), sha)
		assertParents(t, probe, item.worktree.Path(), sha, []string{base})
	}

	if !probe.fails(worktreeA.Path(), "show-ref", "--verify", "--quiet", "refs/heads/session-b") {
		t.Fatalf("worktree a unexpectedly has local session-b branch")
	}
	if !probe.fails(worktreeB.Path(), "show-ref", "--verify", "--quiet", "refs/heads/session-a") {
		t.Fatalf("worktree b unexpectedly has local session-a branch")
	}
	if !probe.fails(r.ProjectDir(), "show-ref", "--verify", "--quiet", "refs/heads/session-a") {
		t.Fatalf("project clone unexpectedly has local session-a branch")
	}
}

// TestRepoWorktreeOperations checks merge, force push, reset and deletion through a session clone.
func TestRepoWorktreeOperations(t *testing.T) {
	probe := newGitProbe(t)
	r := repo.NewRepo(t)
	base := r.Commit("main", map[string]string{"main.txt": "base\n"})
	r.Push("main")

	w := r.Worktree("ops")
	feature := w.Commit("feature", map[string]string{"feature.txt": "feature\n"})
	w.Push("feature")
	assertEqual(t, "remote feature from worktree", requireRemoteHead(t, r, "feature"), feature)

	merge := w.Merge("feature", "main")
	assertParents(t, probe, w.Path(), merge, []string{base, feature})
	w.Push("main")
	assertEqual(t, "remote main after worktree merge", requireRemoteHead(t, r, "main"), merge)

	w.DeleteBranch("feature")
	if !probe.fails(w.Path(), "show-ref", "--verify", "--quiet", "refs/heads/feature") {
		t.Fatalf("worktree local feature branch still exists after DeleteBranch")
	}
	if sha, ok := r.RemoteHead("feature"); ok || sha != "" {
		t.Fatalf("remote feature after worktree DeleteBranch = (%q, %v), want (\"\", false)", sha, ok)
	}
	assertEqual(t, "worktree main head after delete", w.Head("main"), merge)

	dev1 := w.Commit("dev", map[string]string{"dev.txt": "v1\n"})
	w.Push("dev")
	dev2 := w.Commit("dev", map[string]string{"dev.txt": "v2\n"})
	w.ForcePush("dev", dev1)
	assertEqual(t, "worktree dev local after force push", w.Head("dev"), dev2)
	assertEqual(t, "remote dev after worktree force push", requireRemoteHead(t, r, "dev"), dev1)

	w.ResetBranch("dev", dev1)
	assertEqual(t, "worktree dev local after reset", w.Head("dev"), dev1)
	assertEqual(t, "remote dev after worktree reset", requireRemoteHead(t, r, "dev"), dev1)
	assertEqual(t, "project main unaffected", r.Head("main"), base)
}

type gitProbe struct {
	t   *testing.T
	env []string
}

func newGitProbe(t *testing.T) *gitProbe {
	t.Helper()
	dir := t.TempDir()
	home := filepath.Join(dir, "home")
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatalf("create probe home: %v", err)
	}
	config := filepath.Join(dir, "gitconfig")
	if err := os.WriteFile(config, nil, 0o600); err != nil {
		t.Fatalf("create probe git config: %v", err)
	}
	env := []string{
		"HOME=" + home,
		"GIT_CONFIG_GLOBAL=" + config,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=probe",
		"GIT_AUTHOR_EMAIL=probe@example.invalid",
		"GIT_COMMITTER_NAME=probe",
		"GIT_COMMITTER_EMAIL=probe@example.invalid",
		"GIT_AUTHOR_DATE=2026-01-01T00:00:00 +0000",
		"GIT_COMMITTER_DATE=2026-01-01T00:00:00 +0000",
		"LC_ALL=C",
		"TZ=UTC",
	}
	if pathValue := os.Getenv("PATH"); pathValue != "" {
		env = append(env, "PATH="+pathValue)
	}
	return &gitProbe{t: t, env: env}
}

func (p *gitProbe) run(dir string, args ...string) (string, string, error) {
	p.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = p.env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

func (p *gitProbe) must(dir string, args ...string) string {
	p.t.Helper()
	stdout, stderr, err := p.run(dir, args...)
	if err != nil {
		p.t.Fatalf("git %s in %s failed: %v\nstderr:\n%s\nstdout:\n%s",
			strings.Join(args, " "), dir, err, strings.TrimSpace(stderr), strings.TrimSpace(stdout))
	}
	return strings.TrimSpace(stdout)
}

func (p *gitProbe) fails(dir string, args ...string) bool {
	p.t.Helper()
	_, _, err := p.run(dir, args...)
	return err != nil
}

func runRepoHelper(t *testing.T, mode string, overrides map[string]string) (string, error) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestRepoProcessHelper$", "-test.v")
	allOverrides := make(map[string]string, len(overrides)+1)
	for key, value := range overrides {
		allOverrides[key] = value
	}
	allOverrides["MERGE_TRAIN_REPO_TEST_HELPER"] = mode
	env := make([]string, 0, len(os.Environ())+len(allOverrides))
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if _, skip := allOverrides[key]; skip {
			continue
		}
		env = append(env, entry)
	}
	for key, value := range allOverrides {
		env = append(env, key+"="+value)
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func requireRemoteHead(t *testing.T, r *repo.Repo, branch string) string {
	t.Helper()
	sha, ok := r.RemoteHead(branch)
	if !ok {
		t.Fatalf("remote branch %q not found", branch)
	}
	return sha
}

func requireRefUpdateError(t *testing.T, err error) *repo.RefUpdateError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected *repo.RefUpdateError, got nil")
	}
	var target *repo.RefUpdateError
	if !errors.As(err, &target) {
		t.Fatalf("error %T %v is not *repo.RefUpdateError", err, err)
	}
	if target.Error() == "" {
		t.Fatalf("RefUpdateError has an empty message")
	}
	return target
}

func assertEqual(t *testing.T, name, got, want string) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = %q, want %q", name, got, want)
	}
}

func assertCommitMetadata(t *testing.T, probe *gitProbe, name, dir, sha, fixedIdentity, message string) {
	t.Helper()
	assertEqual(t, name+" metadata", probe.must(dir, "show", "-s", "--format=%an|%ae|%at|%cn|%ce|%ct|%s", sha), fixedIdentity+"|"+message)
	fields := strings.Split(probe.must(dir, "show", "-s", "--format=%aI|%cI", sha), "|")
	if len(fields) != 2 {
		t.Fatalf("%s ISO timestamps = %v, want author and committer timestamps", name, fields)
	}
	wantTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, label := range []string{"author", "committer"} {
		got, err := time.Parse(time.RFC3339, fields[i])
		if err != nil {
			t.Fatalf("%s %s timestamp %q: %v", name, label, fields[i], err)
		}
		if !got.Equal(wantTime) {
			t.Fatalf("%s %s timestamp = %s, want %s", name, label, got.Format(time.RFC3339), wantTime.Format(time.RFC3339))
		}
	}
}

func assertParents(t *testing.T, probe *gitProbe, dir, sha string, want []string) {
	t.Helper()
	fields := strings.Fields(probe.must(dir, "rev-list", "--parents", "-n", "1", sha))
	if len(fields) == 0 || fields[0] != sha {
		t.Fatalf("rev-list output for %s = %v", sha, fields)
	}
	got := fields[1:]
	if len(got) != len(want) {
		t.Fatalf("parents of %s = %v, want %v", sha, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("parent %d of %s = %s, want %s", i+1, sha, got[i], want[i])
		}
	}
}

func assertFileContent(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if string(data) != want {
		t.Fatalf("content of %s = %q, want %q", path, string(data), want)
	}
}
