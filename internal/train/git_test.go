package train

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeGitTestScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("writing script %s: %v", path, err)
	}
	return path
}

func shellSingleQuoted(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

func waitForGitTestFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestGitFetchReturnsOnContextDeadlineWithSSHChild checks that a git fetch whose ssh child keeps the output pipe open returns the context error instead of waiting for the child to exit.
func TestGitFetchReturnsOnContextDeadlineWithSSHChild(t *testing.T) {
	repo := newTestGitRepo(t)
	marker := filepath.Join(t.TempDir(), "ssh-started")
	script := writeGitTestScript(t, t.TempDir(), "ssh-hold.sh", "#!/bin/sh\nif [ \"$1\" = \"-G\" ]; then exit 0; fi\n: > "+shellSingleQuoted(marker)+"\nsleep 30\n")
	repo.MustRun("config", "core.sshCommand", script)
	repo.MustRun("remote", "add", "origin", "ssh://git@example.invalid/acme/app.git")

	ctx := newManualDeadlineContext()
	fetchDone := make(chan error, 1)
	go func() {
		fetchDone <- newGitRepo(repo.Dir()).fetch(ctx, "refs/heads/main")
	}()
	waitForGitTestFile(t, marker, testHangTimeout)
	expired := time.Now()
	ctx.expire(context.DeadlineExceeded)
	var err error
	select {
	case err = <-fetchDone:
	case <-time.After(10 * time.Second):
		t.Fatal("fetch did not return within 10s after context deadline")
	}
	elapsed := time.Since(expired)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("fetch error = %v after %s, want context deadline exceeded", err, elapsed)
	}
	if _, statErr := os.Stat(marker); statErr != nil {
		t.Fatalf("ssh script was not invoked: %v (fetch error %v after %s)", statErr, err, elapsed)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("fetch took %s after context deadline, want under 10s", elapsed)
	}
}

// TestGitCommandIgnoresBackgroundChildHoldingPipe checks that a git command that exits successfully returns success when a background child keeps the pipes open.
func TestGitCommandIgnoresBackgroundChildHoldingPipe(t *testing.T) {
	repo := newTestGitRepo(t)
	script := writeGitTestScript(t, t.TempDir(), "bg.sh", "#!/bin/sh\necho handled\n(sleep 30) &\n")
	repo.MustRun("config", "alias.bg", "!"+script)
	g := newGitRepo(repo.Dir())

	t.Run("run", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		started := time.Now()
		out, err := g.run(ctx, "bg")
		elapsed := time.Since(started)
		if err != nil {
			t.Fatalf("run error = %v after %s, want success", err, elapsed)
		}
		if out != "handled" {
			t.Errorf("run output = %q, want %q", out, "handled")
		}
		if elapsed > 10*time.Second {
			t.Fatalf("run took %s, want under 10s", elapsed)
		}
	})

	t.Run("exitCode", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancel()
		started := time.Now()
		out, code, err := g.exitCode(ctx, "bg")
		elapsed := time.Since(started)
		if err != nil {
			t.Fatalf("exitCode error = %v after %s, want success", err, elapsed)
		}
		if code != 0 {
			t.Errorf("exitCode code = %d, want 0", code)
		}
		if out != "handled" {
			t.Errorf("exitCode output = %q, want %q", out, "handled")
		}
		if elapsed > 10*time.Second {
			t.Fatalf("exitCode took %s, want under 10s", elapsed)
		}
	})
}

// TestSubmitCanceledDuringFetchDoesNotBlockActor checks that canceling a submit whose git fetch hangs makes Submit return, accepts no segment and leaves the actor free for a later cancel.
func TestSubmitCanceledDuringFetchDoesNotBlockActor(t *testing.T) {
	repo := newTestGitRepo(t)
	marker := filepath.Join(t.TempDir(), "fetch-started")
	script := writeGitTestScript(t, filepath.Dir(marker), "ssh-hold.sh", "#!/bin/sh\nif [ \"$1\" = \"-G\" ]; then exit 0; fi\n: > "+shellSingleQuoted(marker)+"\nsleep 30\n")
	repo.MustRun("config", "core.sshCommand", script)
	repo.MustRun("remote", "add", "origin", "ssh://git@example.invalid/acme/app.git")

	targetHead := strings.Repeat("1", 40)
	baseHead := strings.Repeat("3", 40)
	head := strings.Repeat("2", 40)
	gh := newFakeGitHub()
	gh.setBranch("main", targetHead)
	gh.setBranch("train/main/seg", head)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, repo.Dir())
	submitRegisterTarget(t, svc, gh, "main", targetHead)
	seg := segmentRow{
		Repo:        svc.repoKey(),
		Target:      "main",
		Branch:      "train/main/open",
		Kind:        "segment",
		Base:        targetHead,
		Head:        baseHead,
		RequestedBy: "tester",
		State:       "accepted",
		AcceptedAt:  supportTestTime,
	}
	if err := svc.store.insertSegment(db, &seg); err != nil {
		t.Fatalf("seeding open segment: %v", err)
	}
	targetRow, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("loading target: found=%v err=%v", found, err)
	}
	targetRow.NextBase = baseHead
	if err := svc.store.updateTarget(db, targetRow); err != nil {
		t.Fatalf("updating target next_base: %v", err)
	}
	segmentsBefore := submitTestCount(t, db, "segments")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	submitDone := make(chan error, 1)
	go func() {
		_, err := svc.Submit(ctx, SubmitRequest{
			Target:      "main",
			Branch:      "train/main/seg",
			Head:        head,
			Base:        baseHead,
			RequestedBy: "dev",
		})
		submitDone <- err
	}()
	waitForGitTestFile(t, marker, testHangTimeout)
	cancel()

	var submitErr error
	select {
	case submitErr = <-submitDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Submit did not return within 10s after caller cancellation")
	}
	if submitErr == nil {
		t.Fatal("Submit with a canceled caller context succeeded")
	}
	if got := submitTestCount(t, db, "segments"); got != segmentsBefore {
		t.Fatalf("segments after canceled submit = %d, want %d", got, segmentsBefore)
	}

	cancelCtx, cancelCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCancel()
	cancelStarted := time.Now()
	resp, err := svc.Cancel(cancelCtx, CancelRequest{ID: seg.ID, RequestedBy: "ops"})
	if err != nil {
		t.Fatalf("Cancel after canceled submit failed after %s: %v", time.Since(cancelStarted), err)
	}
	if len(resp.VoidedSegments) != 1 || resp.VoidedSegments[0] != seg.ID {
		t.Fatalf("Cancel voided_segments = %v, want [%d]", resp.VoidedSegments, seg.ID)
	}
}
