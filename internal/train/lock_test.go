package train

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/problem"
)

// TestCancelableLockHonorsContext checks that the lock is not acquired when the
// context is already done or ends while waiting, and remains usable afterward.
func TestCancelableLockHonorsContext(t *testing.T) {
	t.Run("free lock with ended context", func(t *testing.T) {
		lock := newCancelableLock()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		unlock, err := lock.lock(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lock error = %v, want context.Canceled", err)
		}
		if unlock != nil {
			t.Fatal("lock returned unlock for an ended context")
		}
		unlock, err = lock.lock(context.Background())
		if err != nil || unlock == nil {
			t.Fatalf("lock after ended context = (unlock %v, err %v), want success", unlock != nil, err)
		}
		unlock()
	})

	t.Run("waiting context deadline", func(t *testing.T) {
		lock := newCancelableLock()
		held, err := lock.lock(context.Background())
		if err != nil || held == nil {
			t.Fatalf("initial lock = (unlock %v, err %v), want success", held != nil, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		unlock, err := lock.lock(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting lock error = %v, want context.DeadlineExceeded", err)
		}
		if unlock != nil {
			t.Fatal("waiting lock returned unlock after context deadline")
		}
		held()
		next, err := lock.lock(context.Background())
		if err != nil || next == nil {
			t.Fatalf("lock after release = (unlock %v, err %v), want success", next != nil, err)
		}
		next()
	})
}

// TestRegistrationLockHonorsContextDeadline checks that a registration request
// waiting on another registration's lock returns its own context error, cleans
// up its lock reference, and leaves later registration working.
func TestRegistrationLockHonorsContextDeadline(t *testing.T) {
	env := newActorTestEnv(t, func(cfg *Config, gh *fakeGitHub) {
		gh.setBranch("main", "head-0")
		gh.setBranch("integ/slow", "head-slow")
	})
	env.start(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	var hookOnce sync.Once
	env.gh.setBranchHook(func(ctx context.Context, branch string) (string, error, bool) {
		if branch != "integ/slow" {
			return "", nil, false
		}
		hookOnce.Do(func() {
			close(entered)
			<-release
		})
		return "head-slow", nil, true
	})

	firstCh := make(chan *problem.Error, 1)
	go func() {
		_, perr := env.svc.actorFor(context.Background(), "integ/slow", targetAutoRegister)
		firstCh <- perr
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first registration did not reach BranchHead")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	t.Cleanup(cancel)
	secondCh := make(chan *problem.Error, 1)
	go func() {
		_, perr := env.svc.actorFor(ctx, "integ/slow", targetAutoRegister)
		secondCh <- perr
	}()

	var second *problem.Error
	returned := false
	select {
	case second = <-secondCh:
		returned = true
	case <-time.After(2 * time.Second):
		t.Error("second registration did not return within 2s while waiting for the registration lock")
	}
	if returned {
		if second == nil {
			t.Error("second registration succeeded, want a context error while the lock is held")
		} else if second.Type != "" || second.Status != http.StatusInternalServerError {
			t.Errorf("second registration problem = %q/%d, want base 500", second.Type, second.Status)
		}
		env.svc.regMu.Lock()
		lockCount := len(env.svc.regLocks)
		refs := 0
		if lock := env.svc.regLocks["integ/slow"]; lock != nil {
			refs = lock.refs
		}
		env.svc.regMu.Unlock()
		if lockCount != 1 || refs != 1 {
			t.Errorf("registration locks after abandoned wait = entries %d, refs %d; want 1, 1", lockCount, refs)
		}
	}

	unblock()
	select {
	case perr := <-firstCh:
		if perr != nil {
			t.Errorf("first registration error = %v, want nil", perr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first registration did not finish after release")
	}
	if !returned {
		select {
		case second = <-secondCh:
			if second == nil {
				t.Error("second registration succeeded after release, want context error before acquiring")
			} else {
				t.Errorf("second registration error after release = %+v, want error before acquiring", second)
			}
		case <-time.After(2 * time.Second):
			t.Error("second registration did not finish after release")
		}
	}

	thirdCtx, thirdCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer thirdCancel()
	actor, perr := env.svc.actorFor(thirdCtx, "integ/slow", targetAutoRegister)
	if perr != nil || actor == nil {
		t.Fatalf("registration after release = actor %v err %v, want success", actor, perr)
	}
	env.svc.regMu.Lock()
	remaining := len(env.svc.regLocks)
	env.svc.regMu.Unlock()
	if remaining != 0 {
		t.Errorf("registration lock entries remaining = %d, want 0", remaining)
	}
}

func installFetchBlockScript(t *testing.T, dir string) (scriptPath, releasePath string) {
	t.Helper()
	scriptPath = filepath.Join(dir, "uploadpack.sh")
	releasePath = filepath.Join(dir, "release")
	quote := func(value string) string {
		return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
	}
	content := "#!/bin/sh\n" +
		"touch " + quote(filepath.Join(dir, "started.")) + "$$\n" +
		"while [ ! -e " + quote(releasePath) + " ]; do\n" +
		"  sleep 0.05\n" +
		"done\n" +
		"exec git-upload-pack \"$@\"\n"
	if err := os.WriteFile(scriptPath, []byte(content), 0o755); err != nil {
		t.Fatalf("writing uploadpack script: %v", err)
	}
	return scriptPath, releasePath
}

func fetchStartCount(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading fetch state directory: %v", err)
	}
	count := 0
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), "started.") {
			count++
		}
	}
	return count
}

func waitForFetchStarts(t *testing.T, dir string, want int, timeout time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fetchStartCount(t, dir) >= want {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type fetchLockEnv struct {
	fixture   *submitGitFixture
	project   string
	svc       *Service
	db        *gorm.DB
	stateDir  string
	release   string
	headA     string
	headB     string
	releaseMu sync.Once
}

func (e *fetchLockEnv) unblock() {
	e.releaseMu.Do(func() {
		_ = os.WriteFile(e.release, nil, 0o644)
	})
}

func newFetchLockEnv(t *testing.T) *fetchLockEnv {
	t.Helper()
	fixture := newSubmitGitFixture(t)
	project := fixture.CloneProject()
	headA := fixture.CommitBranch(fixture.base, "train/main/seg-a", "a")
	headB := fixture.CommitBranch(fixture.base, "train/integ/other/seg-b", "b")
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/seg-a", headA)
	gh.setBranch("integ/other", fixture.base)
	gh.setBranch("train/integ/other/seg-b", headB)
	svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
	submitRegisterTarget(t, svc, gh, "main", fixture.base)
	submitRegisterTarget(t, svc, gh, "integ/other", fixture.base)
	stateDir := t.TempDir()
	script, release := installFetchBlockScript(t, stateDir)
	submitRunGit(t, project, "config", "remote.origin.uploadpack", script)
	env := &fetchLockEnv{
		fixture:  fixture,
		project:  project,
		svc:      svc,
		db:       db,
		stateDir: stateDir,
		release:  release,
		headA:    headA,
		headB:    headB,
	}
	t.Cleanup(env.unblock)
	return env
}

func (e *fetchLockEnv) requestA() SubmitRequest {
	return SubmitRequest{
		Target:      "main",
		Branch:      "train/main/seg-a",
		Head:        e.headA,
		Base:        e.fixture.base,
		RequestedBy: "dev",
	}
}

func (e *fetchLockEnv) requestB() SubmitRequest {
	return SubmitRequest{
		Target:      "integ/other",
		Branch:      "train/integ/other/seg-b",
		Head:        e.headB,
		Base:        e.fixture.base,
		RequestedBy: "dev",
	}
}

type asyncSubmitResult struct {
	resp SubmitResponse
	err  error
}

// TestFetchLockSerializesConcurrentFetches checks that concurrent submits for
// different targets run only one git fetch at a time and both complete.
func TestFetchLockSerializesConcurrentFetches(t *testing.T) {
	env := newFetchLockEnv(t)
	results := make(chan asyncSubmitResult, 2)
	for _, req := range []SubmitRequest{env.requestA(), env.requestB()} {
		req := req
		go func() {
			resp, err := env.svc.Submit(context.Background(), req)
			results <- asyncSubmitResult{resp: resp, err: err}
		}()
	}
	if !waitForFetchStarts(t, env.stateDir, 1, 2*time.Second) {
		env.unblock()
		t.Fatal("no git fetch started")
	}
	waitForFetchStarts(t, env.stateDir, 2, time.Second)
	startsBeforeRelease := fetchStartCount(t, env.stateDir)
	env.unblock()

	var submitErrs []error
	for i := 0; i < 2; i++ {
		select {
		case res := <-results:
			if res.err != nil {
				submitErrs = append(submitErrs, res.err)
			}
		case <-time.After(10 * time.Second):
			env.unblock()
			t.Fatalf("submits did not complete after releasing fetch (completed %d)", i)
		}
	}
	if startsBeforeRelease != 1 {
		t.Errorf("git fetches started before release = %d, want 1", startsBeforeRelease)
	}
	for _, err := range submitErrs {
		t.Errorf("submit error = %v, want nil", err)
	}
}

// TestFetchLockWaitHonorsContextDeadline checks that a submit waiting for the
// shared fetch lock returns on its context deadline without starting a fetch,
// while the fetch holder completes normally.
func TestFetchLockWaitHonorsContextDeadline(t *testing.T) {
	env := newFetchLockEnv(t)
	firstCh := make(chan asyncSubmitResult, 1)
	go func() {
		resp, err := env.svc.Submit(context.Background(), env.requestA())
		firstCh <- asyncSubmitResult{resp: resp, err: err}
	}()
	if !waitForFetchStarts(t, env.stateDir, 1, 2*time.Second) {
		env.unblock()
		t.Fatal("first submit did not start a git fetch")
	}

	ctxB, cancelB := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancelB()
	secondCh := make(chan asyncSubmitResult, 1)
	go func() {
		resp, err := env.svc.Submit(ctxB, env.requestB())
		secondCh <- asyncSubmitResult{resp: resp, err: err}
	}()

	var second asyncSubmitResult
	gotSecond := false
	select {
	case second = <-secondCh:
		gotSecond = true
	case <-time.After(2 * time.Second):
		t.Error("second submit did not return within 2s after context deadline")
	}
	if gotSecond {
		if second.err == nil {
			t.Errorf("second submit succeeded, want context error")
		} else {
			var perr *problem.Error
			if !errors.As(second.err, &perr) || perr == nil {
				t.Errorf("second submit error = %v, want *problem.Error", second.err)
			} else if perr.Type != "" || perr.Status != http.StatusInternalServerError {
				t.Errorf("second submit problem = %q/%d, want base 500", perr.Type, perr.Status)
			}
		}
	}
	if starts := fetchStartCount(t, env.stateDir); starts != 1 {
		t.Errorf("git fetches started before release = %d, want 1", starts)
	}
	select {
	case res := <-firstCh:
		t.Errorf("first submit finished before release: %+v", res)
	default:
	}

	env.unblock()
	select {
	case res := <-firstCh:
		if res.err != nil {
			t.Errorf("first submit error = %v, want nil", res.err)
		}
	case <-time.After(10 * time.Second):
		env.unblock()
		t.Fatal("first submit did not complete after release")
	}
	if got := submitTestCount(t, env.db, "segments"); got != 1 {
		t.Errorf("segments = %d, want 1", got)
	}
}
