// Package repo provides a sandbox git repository fixture for tests.
package repo

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	stdpath "path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
)

const (
	fixedGitName  = "merge-train testkit"
	fixedGitEmail = "testkit@merge-train.invalid"
	fixedGitDate  = "2026-01-01T00:00:00 +0000"
	commitMessage = "fixture commit"
)

// RepoOption configures NewRepo.
type RepoOption func(*repoOptions)

type repoOptions struct {
	root          string
	defaultBranch string
}

// WithRoot sets the directory in which NewRepo creates remote.git, project and sessions.
func WithRoot(dir string) RepoOption {
	return func(o *repoOptions) {
		o.root = dir
	}
}

// WithDefaultBranch sets the default branch of the bare remote. It defaults to main.
func WithDefaultBranch(branch string) RepoOption {
	return func(o *repoOptions) {
		o.defaultBranch = branch
	}
}

// Repo is a sandbox git fixture with a bare remote, a project clone and session clones.
type Repo struct {
	t             *testing.T
	gitPath       string
	env           []string
	root          string
	remoteDir     string
	projectDir    string
	sessionsDir   string
	defaultBranch string

	mu            sync.Mutex
	lastRemoteErr error
}

// Worktree is an independent clone under the sandbox root's sessions directory.
type Worktree struct {
	repo *Repo
	dir  string
}

type refUpdateErrorKind int

const (
	refUpdateNotFastForward refUpdateErrorKind = iota + 1
	refUpdateNotFound
	refUpdateFailed
)

// RefUpdateError reports why a remote ref update or deletion failed.
type RefUpdateError struct {
	ref     string
	current string
	sha     string
	kind    refUpdateErrorKind
	detail  string
}

// Error returns a message describing the failed remote ref operation.
func (e *RefUpdateError) Error() string {
	if e == nil {
		return "<nil>"
	}
	switch e.kind {
	case refUpdateNotFastForward:
		return fmt.Sprintf("repo: remote ref %s cannot fast-forward from %s to %s", e.ref, e.current, e.sha)
	case refUpdateNotFound:
		if e.detail == "" {
			return fmt.Sprintf("repo: remote ref %s not found", e.ref)
		}
		return fmt.Sprintf("repo: remote ref %s not found: %s", e.ref, e.detail)
	default:
		if e.detail == "" {
			return fmt.Sprintf("repo: remote ref %s update failed", e.ref)
		}
		return fmt.Sprintf("repo: remote ref %s update failed: %s", e.ref, e.detail)
	}
}

// IsNotFastForward reports whether the update would discard commits from the remote branch.
func (e *RefUpdateError) IsNotFastForward() bool {
	return e != nil && e.kind == refUpdateNotFastForward
}

// IsRefNotFound reports whether the remote branch or commit does not exist.
func (e *RefUpdateError) IsRefNotFound() bool {
	return e != nil && e.kind == refUpdateNotFound
}

// NewRepo creates a bare remote, a project clone and a sessions directory under the configured root.
// It fails the test when git is unavailable or fixture initialization fails.
func NewRepo(t *testing.T, opts ...RepoOption) *Repo {
	t.Helper()
	o := repoOptions{defaultBranch: "main"}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.defaultBranch == "" {
		o.defaultBranch = "main"
	}

	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatalf("repo: git executable not found: %v", err)
	}
	absGit, err := filepath.Abs(gitPath)
	if err != nil {
		t.Fatalf("repo: resolve git path %q: %v", gitPath, err)
	}
	gitPath = absGit

	root := o.root
	if root == "" {
		root = t.TempDir()
	}
	root, err = filepath.Abs(root)
	if err != nil {
		t.Fatalf("repo: resolve root %q: %v", o.root, err)
	}

	envDir := t.TempDir()
	homeDir := filepath.Join(envDir, "home")
	globalConfig := filepath.Join(envDir, "gitconfig")
	if err := os.MkdirAll(homeDir, 0o755); err != nil {
		t.Fatalf("repo: create isolated home: %v", err)
	}
	if err := os.WriteFile(globalConfig, nil, 0o600); err != nil {
		t.Fatalf("repo: create isolated git config: %v", err)
	}

	r := &Repo{
		t:             t,
		gitPath:       gitPath,
		env:           isolatedGitEnv(homeDir, globalConfig),
		root:          root,
		remoteDir:     filepath.Join(root, "remote.git"),
		projectDir:    filepath.Join(root, "project"),
		sessionsDir:   filepath.Join(root, "sessions"),
		defaultBranch: o.defaultBranch,
	}
	if err := os.MkdirAll(r.sessionsDir, 0o755); err != nil {
		t.Fatalf("repo: create sandbox directories: %v", err)
	}
	r.mustGit(root, "init", "--bare", "--object-format=sha1", r.remoteDir)
	DisableAutoMaintenance(t, r.gitPath, r.remoteDir, r.env)
	r.mustGit(r.remoteDir, "symbolic-ref", "HEAD", "refs/heads/"+o.defaultBranch)
	r.mustGit(r.remoteDir, "config", "receive.denyDeleteCurrent", "ignore")
	r.mustGit(root, "clone", "--quiet", r.remoteDir, r.projectDir)
	DisableAutoMaintenance(t, r.gitPath, r.projectDir, r.env)
	return r
}

// DisableAutoMaintenance writes repository-local settings that prevent git commands from starting automatic maintenance or auto-gc after they return.
// It fails t when git config fails.
func DisableAutoMaintenance(t *testing.T, gitPath, dir string, env []string) {
	t.Helper()
	settings := [][2]string{
		{"maintenance.auto", "false"},
		{"gc.auto", "0"},
		{"gc.autoDetach", "false"},
	}
	for _, setting := range settings {
		cmd := exec.Command(gitPath, "-C", dir, "config", setting[0], setting[1])
		cmd.Env = env
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("repo: disable auto maintenance %s in %s: %v\n%s", setting[0], dir, err, output)
		}
	}
}

func isolatedGitEnv(homeDir, globalConfig string) []string {
	env := []string{
		"HOME=" + homeDir,
		"XDG_CONFIG_HOME=" + filepath.Join(homeDir, ".config"),
		"GIT_CONFIG_GLOBAL=" + globalConfig,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_AUTHOR_NAME=" + fixedGitName,
		"GIT_AUTHOR_EMAIL=" + fixedGitEmail,
		"GIT_COMMITTER_NAME=" + fixedGitName,
		"GIT_COMMITTER_EMAIL=" + fixedGitEmail,
		"GIT_AUTHOR_DATE=" + fixedGitDate,
		"GIT_COMMITTER_DATE=" + fixedGitDate,
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"TZ=UTC",
	}
	if pathValue := os.Getenv("PATH"); pathValue != "" {
		env = append(env, "PATH="+pathValue)
	}
	if tmpDir := os.Getenv("TMPDIR"); tmpDir != "" {
		env = append(env, "TMPDIR="+tmpDir)
	}
	return env
}

func (r *Repo) runGit(dir string, args ...string) (string, string, error) {
	cmd := exec.Command(r.gitPath, args...)
	cmd.Dir = dir
	cmd.Env = r.env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

func (r *Repo) mustGit(dir string, args ...string) string {
	r.t.Helper()
	stdout, stderr, err := r.runGit(dir, args...)
	if err != nil {
		r.t.Fatalf("repo: git %s in %s failed: %v\nstderr:\n%s\nstdout:\n%s",
			strings.Join(args, " "), dir, err, strings.TrimSpace(stderr), strings.TrimSpace(stdout))
	}
	return strings.TrimSpace(stdout)
}

// RemoteURL returns the absolute path of the bare remote repository.
func (r *Repo) RemoteURL() string {
	return r.remoteDir
}

// ProjectDir returns the absolute path of the project clone.
func (r *Repo) ProjectDir() string {
	return r.projectDir
}

// Commit writes files on branch and returns the resulting commit SHA.
// A missing branch is created from the current HEAD; git failures fail the test.
func (r *Repo) Commit(branch string, files map[string]string) string {
	r.t.Helper()
	return r.commitIn(r.projectDir, branch, files)
}

// Merge merges branch into into with a merge commit and returns its SHA.
// Git failures fail the test.
func (r *Repo) Merge(branch, into string) string {
	r.t.Helper()
	return r.mergeIn(r.projectDir, branch, into)
}

// Head returns the commit SHA that ref resolves to in the project clone.
// It fails the test when ref cannot be resolved.
func (r *Repo) Head(ref string) string {
	r.t.Helper()
	return r.headIn(r.projectDir, ref)
}

// Push pushes ref to the bare remote and fails the test when the push fails.
func (r *Repo) Push(ref string) {
	r.t.Helper()
	r.pushIn(r.projectDir, ref)
}

// DeleteBranch deletes ref from the project clone and the bare remote.
// Missing copies are ignored; unexpected git failures fail the test.
func (r *Repo) DeleteBranch(ref string) {
	r.t.Helper()
	r.deleteBranchIn(r.projectDir, ref)
}

// ForcePush rewrites the remote branch ref to sha without moving the local branch.
// Git failures fail the test.
func (r *Repo) ForcePush(ref, sha string) {
	r.t.Helper()
	r.forcePushIn(r.projectDir, ref, sha)
}

// ResetBranch resets the local branch and its remote branch to sha.
// Git failures fail the test.
func (r *Repo) ResetBranch(ref, sha string) {
	r.t.Helper()
	r.resetBranchIn(r.projectDir, ref, sha)
}

// Worktree creates an independent clone of the bare remote under sessions/name.
// It fails the test when the name is invalid or the clone fails.
func (r *Repo) Worktree(name string) *Worktree {
	r.t.Helper()
	clean, err := validateWorktreeName(name)
	if err != nil {
		r.t.Fatalf("repo: worktree %q: %v", name, err)
	}
	dir := filepath.Join(r.sessionsDir, clean)
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		r.t.Fatalf("repo: create sessions parent for %q: %v", name, err)
	}
	r.mustGit(r.root, "clone", "--quiet", r.remoteDir, dir)
	DisableAutoMaintenance(r.t, r.gitPath, dir, r.env)
	return &Worktree{repo: r, dir: dir}
}

// RemoteHead returns the commit SHA of the bare remote branch ref and whether it exists.
// On a git failure it returns ("", false) and records the error for LastRemoteError
// instead of failing the test.
func (r *Repo) RemoteHead(ref string) (sha string, ok bool) {
	sha, ok, err := r.lookupRemoteHead(fullHeadRef(ref))
	if err != nil {
		r.setLastRemoteError(err)
		return "", false
	}
	r.setLastRemoteError(nil)
	return sha, ok
}

// LastRemoteError returns the error from the most recent RemoteHead failure, or
// nil when the last call succeeded or the ref was absent. Safe for concurrent use.
func (r *Repo) LastRemoteError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastRemoteErr
}

func (r *Repo) setLastRemoteError(err error) {
	r.mu.Lock()
	r.lastRemoteErr = err
	r.mu.Unlock()
}

// UpdateRemoteRef fast-forwards the remote branch ref to sha.
// It returns a *RefUpdateError when the branch or commit is missing or the update is not a fast-forward.
func (r *Repo) UpdateRemoteRef(ref, sha string) error {
	full := fullHeadRef(ref)
	if normalizeBranch(ref) == "" {
		return &RefUpdateError{ref: full, sha: sha, kind: refUpdateFailed, detail: "empty ref"}
	}
	current, ok, err := r.lookupRemoteHead(full)
	if err != nil {
		return &RefUpdateError{ref: full, sha: sha, kind: refUpdateFailed, detail: err.Error()}
	}
	if !ok {
		return &RefUpdateError{ref: full, sha: sha, kind: refUpdateNotFound, detail: "branch does not exist"}
	}

	target, err := r.resolveRemoteCommit(sha)
	if err != nil {
		r.fetchRemoteCommitFromProject(sha)
		target, err = r.resolveRemoteCommit(sha)
	}
	if err != nil {
		return &RefUpdateError{ref: full, current: current, sha: sha, kind: refUpdateNotFound,
			detail: fmt.Sprintf("commit %s does not exist", sha)}
	}
	if target == current {
		return nil
	}

	ff, err := r.isAncestorRemote(current, target)
	if err != nil {
		return &RefUpdateError{ref: full, current: current, sha: target, kind: refUpdateFailed, detail: err.Error()}
	}
	if !ff {
		return &RefUpdateError{ref: full, current: current, sha: target, kind: refUpdateNotFastForward}
	}

	_, stderr, err := r.runGit(r.remoteDir, "update-ref", full, target, current)
	if err != nil {
		return &RefUpdateError{ref: full, current: current, sha: target, kind: refUpdateFailed,
			detail: fmt.Sprintf("%v: %s", err, strings.TrimSpace(stderr))}
	}
	return nil
}

// CompareRemoteCommits reports how head relates to base in the bare remote
// repository: identical, ahead, behind or diverged. It returns found false
// when either commit is missing from the remote.
func (r *Repo) CompareRemoteCommits(base, head string) (string, bool, error) {
	baseSHA, ok, err := r.remoteCommit(base)
	if err != nil || !ok {
		return "", false, err
	}
	headSHA, ok, err := r.remoteCommit(head)
	if err != nil || !ok {
		return "", false, err
	}
	if baseSHA == headSHA {
		return "identical", true, nil
	}
	ahead, err := r.isAncestorRemote(baseSHA, headSHA)
	if err != nil {
		return "", false, err
	}
	if ahead {
		return "ahead", true, nil
	}
	behind, err := r.isAncestorRemote(headSHA, baseSHA)
	if err != nil {
		return "", false, err
	}
	if behind {
		return "behind", true, nil
	}
	return "diverged", true, nil
}

func (r *Repo) remoteCommit(sha string) (string, bool, error) {
	sha = strings.TrimSpace(sha)
	if sha == "" {
		return "", false, nil
	}
	stdout, stderr, err := r.runGit(r.remoteDir, "rev-parse", "--verify", "--quiet", sha+"^{commit}")
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return "", false, nil
		}
		return "", false, fmt.Errorf("git rev-parse %s: %v: %s", sha, err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout), true, nil
}

// DeleteRemoteRef deletes the remote branch ref.
// It returns a *RefUpdateError when the branch does not exist or git cannot delete it.
func (r *Repo) DeleteRemoteRef(ref string) error {
	full := fullHeadRef(ref)
	if normalizeBranch(ref) == "" {
		return &RefUpdateError{ref: full, kind: refUpdateFailed, detail: "empty ref"}
	}
	current, ok, err := r.lookupRemoteHead(full)
	if err != nil {
		return &RefUpdateError{ref: full, kind: refUpdateFailed, detail: err.Error()}
	}
	if !ok {
		return &RefUpdateError{ref: full, kind: refUpdateNotFound, detail: "branch does not exist"}
	}
	_, stderr, err := r.runGit(r.remoteDir, "update-ref", "-d", full, current)
	if err != nil {
		return &RefUpdateError{ref: full, current: current, kind: refUpdateFailed,
			detail: fmt.Sprintf("%v: %s", err, strings.TrimSpace(stderr))}
	}
	return nil
}

// Path returns the absolute path of the session clone.
func (w *Worktree) Path() string {
	return w.dir
}

// Head returns the commit SHA that ref resolves to in the session clone.
// It fails the test when ref cannot be resolved.
func (w *Worktree) Head(ref string) string {
	w.repo.t.Helper()
	return w.repo.headIn(w.dir, ref)
}

// Commit writes files on branch and returns the resulting commit SHA.
// A missing branch is created from the current HEAD; git failures fail the test.
func (w *Worktree) Commit(branch string, files map[string]string) string {
	w.repo.t.Helper()
	return w.repo.commitIn(w.dir, branch, files)
}

// Merge merges branch into into with a merge commit and returns its SHA.
// Git failures fail the test.
func (w *Worktree) Merge(branch, into string) string {
	w.repo.t.Helper()
	return w.repo.mergeIn(w.dir, branch, into)
}

// Push pushes ref from the session clone to the bare remote and fails the test when the push fails.
func (w *Worktree) Push(ref string) {
	w.repo.t.Helper()
	w.repo.pushIn(w.dir, ref)
}

// DeleteBranch deletes ref from the session clone and the bare remote.
// Missing copies are ignored; unexpected git failures fail the test.
func (w *Worktree) DeleteBranch(ref string) {
	w.repo.t.Helper()
	w.repo.deleteBranchIn(w.dir, ref)
}

// ForcePush rewrites the remote branch ref to sha without moving the local branch.
// Git failures fail the test.
func (w *Worktree) ForcePush(ref, sha string) {
	w.repo.t.Helper()
	w.repo.forcePushIn(w.dir, ref, sha)
}

// ResetBranch resets the local branch and its remote branch to sha.
// Git failures fail the test.
func (w *Worktree) ResetBranch(ref, sha string) {
	w.repo.t.Helper()
	w.repo.resetBranchIn(w.dir, ref, sha)
}

func (r *Repo) headIn(dir, ref string) string {
	r.t.Helper()
	return r.mustGit(dir, "rev-parse", "--verify", ref+"^{commit}")
}

func (r *Repo) commitIn(dir, branch string, files map[string]string) string {
	r.t.Helper()
	branch = normalizeBranch(branch)
	if branch == "" {
		r.t.Fatalf("repo: branch name is empty")
	}
	exists, err := r.localBranchExists(dir, branch)
	if err != nil {
		r.t.Fatalf("repo: check branch %q: %v", branch, err)
	}
	if exists {
		r.mustGit(dir, "checkout", branch)
	} else {
		r.mustGit(dir, "checkout", "-b", branch)
	}

	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	paths := make([]string, 0, len(names))
	for _, name := range names {
		clean, err := validateFilePath(name)
		if err != nil {
			r.t.Fatalf("repo: write file %q: %v", name, err)
		}
		target := filepath.Join(dir, filepath.FromSlash(clean))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			r.t.Fatalf("repo: create directory for %q: %v", name, err)
		}
		if err := os.WriteFile(target, []byte(files[name]), 0o644); err != nil {
			r.t.Fatalf("repo: write file %q: %v", name, err)
		}
		paths = append(paths, clean)
	}
	if len(paths) > 0 {
		args := append([]string{"add", "--"}, paths...)
		r.mustGit(dir, args...)
	}
	r.mustGit(dir, "commit", "--allow-empty", "-m", commitMessage)
	return r.headIn(dir, "HEAD")
}

func (r *Repo) mergeIn(dir, branch, into string) string {
	r.t.Helper()
	branch = normalizeBranch(branch)
	into = normalizeBranch(into)
	if branch == "" {
		r.t.Fatalf("repo: merge source branch is empty")
	}
	if into == "" {
		r.t.Fatalf("repo: merge target branch is empty")
	}
	r.mustGit(dir, "checkout", into)
	r.mustGit(dir, "merge", "--no-ff", "-m", fmt.Sprintf("fixture merge %s into %s", branch, into), branch)
	return r.headIn(dir, "HEAD")
}

func (r *Repo) pushIn(dir, ref string) {
	r.t.Helper()
	branch := normalizeBranch(ref)
	if branch == "" {
		r.t.Fatalf("repo: push branch is empty")
	}
	full := "refs/heads/" + branch
	r.mustGit(dir, "push", "origin", full+":"+full)
}

func (r *Repo) deleteBranchIn(dir, ref string) {
	r.t.Helper()
	branch := normalizeBranch(ref)
	if branch == "" {
		r.t.Fatalf("repo: delete branch is empty")
	}
	full := "refs/heads/" + branch

	_, remoteOK, err := r.lookupRemoteHead(full)
	if err != nil {
		r.t.Fatalf("repo: inspect remote branch %q: %v", branch, err)
	}
	if remoteOK {
		r.mustGit(dir, "push", "origin", "--delete", full)
	}

	localOK, err := r.localBranchExists(dir, branch)
	if err != nil {
		r.t.Fatalf("repo: inspect local branch %q: %v", branch, err)
	}
	if !localOK {
		return
	}
	if current := r.currentBranch(dir); current == branch {
		if next := r.fallbackBranch(dir, branch); next != "" {
			r.mustGit(dir, "checkout", next)
		} else {
			r.mustGit(dir, "update-ref", "-d", full)
			r.mustGit(dir, "read-tree", "--empty")
			return
		}
	}
	r.mustGit(dir, "branch", "-D", branch)
}

func (r *Repo) forcePushIn(dir, ref, sha string) {
	r.t.Helper()
	branch := normalizeBranch(ref)
	sha = strings.TrimSpace(sha)
	if branch == "" {
		r.t.Fatalf("repo: force push branch is empty")
	}
	if sha == "" {
		r.t.Fatalf("repo: force push sha is empty")
	}
	r.tryFetchLocalCommit(dir, sha)
	r.mustGit(dir, "push", "--force", "origin", sha+":refs/heads/"+branch)
}

func (r *Repo) resetBranchIn(dir, ref, sha string) {
	r.t.Helper()
	branch := normalizeBranch(ref)
	sha = strings.TrimSpace(sha)
	if branch == "" {
		r.t.Fatalf("repo: reset branch is empty")
	}
	if sha == "" {
		r.t.Fatalf("repo: reset sha is empty")
	}
	r.tryFetchLocalCommit(dir, sha)
	r.mustGit(dir, "checkout", "-B", branch, sha)
	full := "refs/heads/" + branch
	r.mustGit(dir, "push", "--force", "origin", full+":"+full)
}

func (r *Repo) currentBranch(dir string) string {
	r.t.Helper()
	stdout, stderr, err := r.runGit(dir, "symbolic-ref", "--quiet", "--short", "HEAD")
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return ""
		}
		r.t.Fatalf("repo: read current branch: %v: %s", err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout)
}

func (r *Repo) fallbackBranch(dir, exclude string) string {
	r.t.Helper()
	stdout := r.mustGit(dir, "for-each-ref", "--format=%(refname:short)", "refs/heads")
	var branches []string
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line != "" && line != exclude {
			branches = append(branches, line)
		}
	}
	for _, branch := range branches {
		if branch == r.defaultBranch {
			return branch
		}
	}
	if len(branches) > 0 {
		return branches[0]
	}
	return ""
}

func (r *Repo) localBranchExists(dir, branch string) (bool, error) {
	_, stderr, err := r.runGit(dir, "show-ref", "--verify", "--quiet", "refs/heads/"+branch)
	if err == nil {
		return true, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return false, fmt.Errorf("%v: %s", err, strings.TrimSpace(stderr))
}

func (r *Repo) lookupRemoteHead(fullRef string) (string, bool, error) {
	stdout, stderr, err := r.runGit(r.remoteDir, "rev-parse", "--verify", "--quiet", fullRef)
	if err == nil {
		return strings.TrimSpace(stdout), true, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return "", false, nil
	}
	return "", false, fmt.Errorf("git rev-parse %s: %v: %s", fullRef, err, strings.TrimSpace(stderr))
}

func (r *Repo) resolveRemoteCommit(sha string) (string, error) {
	sha = strings.TrimSpace(sha)
	if sha == "" {
		return "", errors.New("empty commit")
	}
	stdout, stderr, err := r.runGit(r.remoteDir, "rev-parse", "--verify", "--quiet", sha+"^{commit}")
	if err != nil {
		return "", fmt.Errorf("%v: %s", err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(stdout), nil
}

func (r *Repo) fetchRemoteCommitFromProject(sha string) {
	sha = strings.TrimSpace(sha)
	if sha == "" {
		return
	}
	r.runGit(r.remoteDir, "fetch", "--quiet", r.projectDir, sha)
}

func (r *Repo) isAncestorRemote(current, target string) (bool, error) {
	_, stderr, err := r.runGit(r.remoteDir, "merge-base", "--is-ancestor", current, target)
	if err == nil {
		return true, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return false, fmt.Errorf("git merge-base --is-ancestor: %v: %s", err, strings.TrimSpace(stderr))
}

func (r *Repo) tryFetchLocalCommit(dir, sha string) {
	r.t.Helper()
	if _, _, err := r.runGit(dir, "rev-parse", "--verify", "--quiet", sha+"^{commit}"); err == nil {
		return
	}
	_, _, _ = r.runGit(dir, "fetch", "--quiet", "origin", sha)
}

func normalizeBranch(ref string) string {
	return strings.TrimPrefix(ref, "refs/heads/")
}

func fullHeadRef(ref string) string {
	if strings.HasPrefix(ref, "refs/heads/") {
		return ref
	}
	if strings.HasPrefix(ref, "heads/") {
		return "refs/" + ref
	}
	return "refs/heads/" + ref
}

func validateFilePath(name string) (string, error) {
	if name == "" {
		return "", errors.New("empty path")
	}
	slash := filepath.ToSlash(name)
	if filepath.IsAbs(name) || strings.HasPrefix(slash, "/") {
		return "", fmt.Errorf("absolute path %q", name)
	}
	clean := stdpath.Clean(slash)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("path escapes repository: %q", name)
	}
	if clean == ".git" || strings.HasPrefix(clean, ".git/") {
		return "", fmt.Errorf("path inside .git: %q", name)
	}
	return clean, nil
}

func validateWorktreeName(name string) (string, error) {
	if name == "" {
		return "", errors.New("empty name")
	}
	slash := filepath.ToSlash(name)
	if filepath.IsAbs(name) || strings.HasPrefix(slash, "/") {
		return "", fmt.Errorf("absolute path %q", name)
	}
	clean := stdpath.Clean(slash)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("path escapes sessions directory: %q", name)
	}
	return filepath.FromSlash(clean), nil
}
