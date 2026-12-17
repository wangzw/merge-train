package train

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

func logRecordsFor(capture *captureLogHandler, msg string) []captureLogRecord {
	var out []captureLogRecord
	for _, record := range capture.snapshot() {
		if record.msg == msg {
			out = append(out, record)
		}
	}
	return out
}

func waitForLogRecords(t *testing.T, capture *captureLogHandler, msg string, want int) []captureLogRecord {
	t.Helper()
	deadline := time.Now().Add(tickReadWait)
	for {
		records := logRecordsFor(capture, msg)
		if len(records) >= want {
			return records
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d %q log records, got %d; all records: %+v", want, msg, len(records), capture.snapshot())
		}
		time.Sleep(time.Millisecond)
	}
}

func waitForNoRegistrationLocks(t *testing.T, svc *Service) {
	t.Helper()
	deadline := time.Now().Add(testHangTimeout)
	for {
		svc.regMu.Lock()
		count := len(svc.regLocks)
		svc.regMu.Unlock()
		if count == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for registration locks to drain, still %d", count)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitForSyncResult(t *testing.T, ch <-chan syncTestCallResult) syncTestCallResult {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(testHangTimeout):
		t.Fatal("Sync did not return")
		return syncTestCallResult{}
	}
}

// TestSyncTimeoutContinuesTickAndLogsFailure checks a timed-out sync leaves the tick running and the later tick error is logged once as WARN.
func TestSyncTimeoutContinuesTickAndLogsFailure(t *testing.T) {
	capture := &captureLogHandler{}
	env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
		cfg.PollInterval = time.Hour
		gh.setBranch("main", "head-main")
	}, nil, slog.New(capture), nil)
	tickSeedTarget(t, env, "main", "head-main", env.now)

	entered := make(chan struct{})
	releaseCh := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)
	env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
		if called != "main" {
			return "", nil, false
		}
		select {
		case <-entered:
		default:
			close(entered)
		}
		select {
		case <-releaseCh:
			return "", &github.Error{Kind: github.GitHub, Status: 500, Message: "tick boom"}, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	})

	results := make(chan syncTestCallResult, 1)
	go func() {
		resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
		results <- syncTestCallResult{resp: resp, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(tickReadWait):
		t.Fatal("tick did not start reading target head")
	}
	env.clk.waitForAfter(t)
	env.clk.Advance(30 * time.Second)
	result := waitForSyncResult(t, results)
	requireTickReadSyncTimeout(t, result.err, "Sync")

	release()
	idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
	defer cancelIdle()
	if err := env.svc.WaitIdle(idleCtx); err != nil {
		t.Fatalf("WaitIdle: %v", err)
	}
	records := waitForLogRecords(t, capture, "train target tick failed", 1)
	if len(records) != 1 {
		t.Fatalf("tick failure warning count = %d, want 1", len(records))
	}
	record := records[0]
	if record.level != slog.LevelWarn {
		t.Errorf("tick failure log level = %s, want WARN", record.level)
	}
	if record.attrs["target"] != "main" {
		t.Errorf("tick failure target = %q, want main", record.attrs["target"])
	}
	if !strings.Contains(record.attrs["error"], "tick boom") {
		t.Errorf("tick failure error = %q, want it to contain tick boom", record.attrs["error"])
	}
}

func assertSyncTimeoutLogs(t *testing.T, capture *captureLogHandler) {
	t.Helper()
	records := capture.snapshot()
	ended := 0
	canceled := 0
	otherErrors := 0
	for _, record := range records {
		switch {
		case record.msg == "train request canceled by caller":
			canceled++
		case record.msg == "train request context ended":
			if record.level != slog.LevelError {
				t.Errorf("context ended log level = %s, want ERROR", record.level)
			}
			if !strings.Contains(record.attrs["error"], "deadline exceeded") {
				t.Errorf("context ended error attr = %q, want deadline exceeded", record.attrs["error"])
			}
			ended++
		case record.level == slog.LevelError:
			otherErrors++
		}
	}
	if ended != 1 {
		t.Errorf("context ended ERROR records = %d, want exactly 1; records = %+v", ended, records)
	}
	if canceled != 0 {
		t.Errorf("canceled by caller records = %d, want 0; records = %+v", canceled, records)
	}
	if otherErrors != 0 {
		t.Errorf("other ERROR records = %d, want 0; records = %+v", otherErrors, records)
	}
}

// TestSyncTimeoutLogsOneError checks timeouts while a tick runs, while waiting for the work lock, and while re-registering an invalid target log exactly one ERROR without caller-canceled messages.
func TestSyncTimeoutLogsOneError(t *testing.T) {
	t.Run("tick running", func(t *testing.T) {
		capture := &captureLogHandler{}
		env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.PollInterval = time.Hour
			gh.setBranch("main", "head-main")
		}, nil, slog.New(capture), nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			select {
			case <-entered:
			default:
				close(entered)
			}
			select {
			case <-releaseCh:
				return "head-main", nil, true
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		})
		results := make(chan syncTestCallResult, 1)
		go func() {
			resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			results <- syncTestCallResult{resp: resp, err: err}
		}()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("tick did not start")
		}
		env.clk.waitForAfter(t)
		env.clk.Advance(30 * time.Second)
		requireTickReadSyncTimeout(t, waitForSyncResult(t, results).err, "Sync")
		release()
		idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelIdle()
		if err := env.svc.WaitIdle(idleCtx); err != nil {
			t.Fatalf("WaitIdle: %v", err)
		}
		assertSyncTimeoutLogs(t, capture)
	})

	t.Run("waiting for work lock", func(t *testing.T) {
		capture := &captureLogHandler{}
		env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.PollInterval = time.Hour
			gh.setBranch("main", "head-main")
		}, nil, slog.New(capture), nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		var callsMu sync.Mutex
		calls := 0
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			callsMu.Lock()
			calls++
			n := calls
			callsMu.Unlock()
			if n == 1 {
				close(entered)
				select {
				case <-releaseCh:
				case <-ctx.Done():
					return "", ctx.Err(), true
				}
			}
			return "head-main", nil, true
		})
		firstDone := make(chan error, 1)
		go func() { firstDone <- env.svc.TickNow(context.Background(), "main") }()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("first tick did not start")
		}
		results := make(chan syncTestCallResult, 1)
		go func() {
			resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			results <- syncTestCallResult{resp: resp, err: err}
		}()
		waitForWorkLockWaiter(t, env.svc, "main", 1)
		env.clk.waitForAfter(t)
		env.clk.Advance(30 * time.Second)
		requireTickReadSyncTimeout(t, waitForSyncResult(t, results).err, "Sync")
		release()
		select {
		case err := <-firstDone:
			if err != nil {
				t.Fatalf("first TickNow: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("first TickNow did not finish")
		}
		idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelIdle()
		if err := env.svc.WaitIdle(idleCtx); err != nil {
			t.Fatalf("WaitIdle: %v", err)
		}
		assertSyncTimeoutLogs(t, capture)
	})

	t.Run("re-registering invalid target", func(t *testing.T) {
		capture := &captureLogHandler{}
		env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.PollInterval = time.Hour
			gh.setBranch("main", "head-main")
		}, nil, slog.New(capture), nil)
		tickSeedTarget(t, env, "main", "old-head", env.now)
		updateTriggerTarget(t, env, "main", func(row *targetRow) {
			invalid := env.now
			row.InvalidAt = &invalid
		})
		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			select {
			case <-entered:
			default:
				close(entered)
			}
			select {
			case <-releaseCh:
				return "head-main", nil, true
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		})
		results := make(chan syncTestCallResult, 1)
		go func() {
			resp, err := env.svc.Sync(context.Background(), SyncRequest{Target: "main"})
			results <- syncTestCallResult{resp: resp, err: err}
		}()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("Sync registration did not start reading target head")
		}
		env.clk.waitForAfter(t)
		env.clk.Advance(30 * time.Second)
		requireTickReadSyncTimeout(t, waitForSyncResult(t, results).err, "Sync")
		release()
		waitForNoRegistrationLocks(t, env.svc)
		idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelIdle()
		if err := env.svc.WaitIdle(idleCtx); err != nil {
			t.Fatalf("WaitIdle: %v", err)
		}
		assertSyncTimeoutLogs(t, capture)
	})
}

func assertSyncCanceledLogs(t *testing.T, capture *captureLogHandler) {
	t.Helper()
	records := capture.snapshot()
	canceled := 0
	errorsCount := 0
	for _, record := range records {
		if record.level == slog.LevelError {
			errorsCount++
		}
		if record.msg == "train request canceled by caller" {
			if record.level != slog.LevelInfo {
				t.Errorf("canceled log level = %s, want INFO", record.level)
			}
			if !strings.Contains(record.attrs["error"], "context canceled") {
				t.Errorf("canceled error attr = %q, want context canceled", record.attrs["error"])
			}
			canceled++
		}
	}
	if canceled != 1 {
		t.Errorf("canceled by caller records = %d, want exactly 1; records = %+v", canceled, records)
	}
	if errorsCount != 0 {
		t.Errorf("ERROR records = %d, want 0; records = %+v", errorsCount, records)
	}
}

// TestSyncCallerDisconnectLogsOneInfo checks a caller disconnecting while a tick runs or while waiting for the work lock logs one INFO and no ERROR.
func TestSyncCallerDisconnectLogsOneInfo(t *testing.T) {
	t.Run("tick running", func(t *testing.T) {
		capture := &captureLogHandler{}
		env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.PollInterval = time.Hour
			gh.setBranch("main", "head-main")
		}, nil, slog.New(capture), nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			select {
			case <-entered:
			default:
				close(entered)
			}
			select {
			case <-releaseCh:
				return "head-main", nil, true
			case <-ctx.Done():
				return "", ctx.Err(), true
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		results := make(chan syncTestCallResult, 1)
		go func() {
			resp, err := env.svc.Sync(ctx, SyncRequest{Target: "main"})
			results <- syncTestCallResult{resp: resp, err: err}
		}()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("tick did not start")
		}
		cancel()
		result := waitForSyncResult(t, results)
		if result.err == nil {
			t.Fatal("Sync succeeded after caller disconnect")
		}
		if _, status, _ := problemCode(t, result.err); status != http.StatusInternalServerError {
			t.Errorf("Sync status = %d, want 500", status)
		}
		release()
		idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelIdle()
		if err := env.svc.WaitIdle(idleCtx); err != nil {
			t.Fatalf("WaitIdle: %v", err)
		}
		assertSyncCanceledLogs(t, capture)
	})

	t.Run("waiting for work lock", func(t *testing.T) {
		capture := &captureLogHandler{}
		env := newTriggerWALEnv(t, func(cfg *Config, gh *fakeGitHub) {
			cfg.PollInterval = time.Hour
			gh.setBranch("main", "head-main")
		}, nil, slog.New(capture), nil)
		tickSeedTarget(t, env, "main", "head-main", env.now)
		entered := make(chan struct{})
		releaseCh := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		var callsMu sync.Mutex
		calls := 0
		env.gh.setBranchHook(func(ctx context.Context, called string) (string, error, bool) {
			if called != "main" {
				return "", nil, false
			}
			callsMu.Lock()
			calls++
			n := calls
			callsMu.Unlock()
			if n == 1 {
				close(entered)
				select {
				case <-releaseCh:
				case <-ctx.Done():
					return "", ctx.Err(), true
				}
			}
			return "head-main", nil, true
		})
		firstDone := make(chan error, 1)
		go func() { firstDone <- env.svc.TickNow(context.Background(), "main") }()
		select {
		case <-entered:
		case <-time.After(tickReadWait):
			t.Fatal("first tick did not start")
		}
		ctx, cancel := context.WithCancel(context.Background())
		results := make(chan syncTestCallResult, 1)
		go func() {
			resp, err := env.svc.Sync(ctx, SyncRequest{Target: "main"})
			results <- syncTestCallResult{resp: resp, err: err}
		}()
		waitForWorkLockWaiter(t, env.svc, "main", 1)
		cancel()
		result := waitForSyncResult(t, results)
		if result.err == nil {
			t.Fatal("Sync succeeded after caller disconnect")
		}
		if _, status, _ := problemCode(t, result.err); status != http.StatusInternalServerError {
			t.Errorf("Sync status = %d, want 500", status)
		}
		release()
		select {
		case err := <-firstDone:
			if err != nil {
				t.Fatalf("first TickNow: %v", err)
			}
		case <-time.After(testHangTimeout):
			t.Fatal("first TickNow did not finish")
		}
		idleCtx, cancelIdle := context.WithTimeout(context.Background(), testHangTimeout)
		defer cancelIdle()
		if err := env.svc.WaitIdle(idleCtx); err != nil {
			t.Fatalf("WaitIdle: %v", err)
		}
		assertSyncCanceledLogs(t, capture)
	})
}
