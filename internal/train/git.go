package train

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

const gitWaitDelay = 5 * time.Second

var (
	errNotDescendant = errors.New("train: head is not a linear descendant of base")
	errMergeCommit   = errors.New("train: history between base and head contains a merge commit")
)

type gitRepo struct {
	root      string
	fetchLock *cancelableLock
}

func newGitRepo(root string) *gitRepo {
	return &gitRepo{root: root, fetchLock: newCancelableLock()}
}

func (g *gitRepo) validateLinear(ctx context.Context, base, head string) error {
	if g == nil || strings.TrimSpace(g.root) == "" {
		return errors.New("train: repository root is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := g.ensureCommits(ctx, base, head); err != nil {
		return err
	}
	ancestor, err := g.isAncestor(ctx, base, head)
	if err != nil {
		return err
	}
	if !ancestor {
		return errNotDescendant
	}
	merges, err := g.run(ctx, "rev-list", "--merges", base+".."+head)
	if err != nil {
		return err
	}
	if merges != "" {
		return errMergeCommit
	}
	return nil
}

func (g *gitRepo) ensureCommits(ctx context.Context, base, head string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if g.hasCommit(ctx, base) && g.hasCommit(ctx, head) {
		return nil
	}
	unlock, err := g.fetchLock.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if g.hasCommit(ctx, base) && g.hasCommit(ctx, head) {
		return nil
	}
	refs := []string{base}
	if head != base {
		refs = append(refs, head)
	}
	firstErr := g.fetch(ctx, refs...)
	if firstErr == nil && g.hasCommit(ctx, base) && g.hasCommit(ctx, head) {
		return nil
	}
	fallbackErr := g.fetch(ctx, "+refs/heads/*:refs/remotes/origin/*")
	if fallbackErr == nil && g.hasCommit(ctx, base) && g.hasCommit(ctx, head) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if fallbackErr != nil {
		return fmt.Errorf("train: fetching commits for linear validation: %w", fallbackErr)
	}
	if firstErr != nil {
		return fmt.Errorf("train: fetching commits for linear validation: %w", firstErr)
	}
	return errors.New("train: base or head commit is not available locally")
}

func (g *gitRepo) fetch(ctx context.Context, refs ...string) error {
	args := []string{"fetch", "--no-tags", "--quiet", "origin"}
	args = append(args, refs...)
	_, err := g.run(ctx, args...)
	return err
}

func (g *gitRepo) hasCommit(ctx context.Context, sha string) bool {
	if sha == "" {
		return false
	}
	_, err := g.run(ctx, "cat-file", "-e", sha+"^{commit}")
	return err == nil
}

func (g *gitRepo) isAncestor(ctx context.Context, base, head string) (bool, error) {
	out, code, err := g.exitCode(ctx, "merge-base", "--is-ancestor", base, head)
	if err == nil {
		return true, nil
	}
	if code == 1 {
		return false, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, ctxErr
	}
	if out != "" {
		return false, fmt.Errorf("train: merge-base --is-ancestor: %w: %s", err, out)
	}
	return false, fmt.Errorf("train: merge-base --is-ancestor: %w", err)
}

func (g *gitRepo) gitCommand(ctx context.Context, args ...string) *exec.Cmd {
	if ctx == nil {
		ctx = context.Background()
	}
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = g.root
	cmd.Env = isolatedGitEnv(os.Environ())
	cmd.WaitDelay = gitWaitDelay
	return cmd
}

func gitWaitDelaySucceeded(cmd *exec.Cmd, ctx context.Context, err error) bool {
	return errors.Is(err, exec.ErrWaitDelay) && cmd.ProcessState != nil && cmd.ProcessState.Success() && ctx.Err() == nil
}

func isolatedGitEnv(base []string) []string {
	env := make([]string, 0, len(base)+4)
	for _, entry := range base {
		name, _, ok := strings.Cut(entry, "=")
		if !ok || strings.HasPrefix(name, "GIT_") {
			continue
		}
		env = append(env, entry)
	}
	return append(env,
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_CONFIG_SYSTEM="+os.DevNull,
	)
}

func (g *gitRepo) run(ctx context.Context, args ...string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cmd := g.gitCommand(ctx, args...)
	out, err := cmd.CombinedOutput()
	text := strings.TrimSpace(string(out))
	if err != nil {
		if gitWaitDelaySucceeded(cmd, ctx, err) {
			return text, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return text, ctxErr
		}
		if text != "" {
			return text, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, text)
		}
		return text, fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return text, nil
}

func (g *gitRepo) diffNameOnly(ctx context.Context, base, head string) ([]string, error) {
	if g == nil || strings.TrimSpace(g.root) == "" {
		return []string{}, errors.New("train: repository root is not configured")
	}
	if strings.TrimSpace(base) == "" || strings.TrimSpace(head) == "" {
		return []string{}, errors.New("train: base and head are required for git diff")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	out, err := g.run(ctx, "diff", "--name-only", base+".."+head)
	if err != nil {
		return []string{}, err
	}
	if out == "" {
		return []string{}, nil
	}
	lines := strings.Split(out, "\n")
	files := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSuffix(line, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		files = append(files, line)
	}
	return files, nil
}

func (g *gitRepo) exitCode(ctx context.Context, args ...string) (string, int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cmd := g.gitCommand(ctx, args...)
	out, err := cmd.CombinedOutput()
	text := strings.TrimSpace(string(out))
	if err == nil {
		return text, 0, nil
	}
	if gitWaitDelaySucceeded(cmd, ctx, err) {
		return text, 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return text, exitErr.ExitCode(), err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return text, -1, ctxErr
	}
	return text, -1, err
}
