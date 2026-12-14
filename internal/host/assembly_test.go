package host

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/version"
)

func assemblyTestFreePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving an ephemeral port: %v", err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

func assemblyTestApplyPaths(body string, paths runtimePaths) string {
	body = strings.Replace(body,
		"path: .merge-train/logs/daemon.log",
		"path: "+strconv.Quote(filepath.Join(paths.Logs, "daemon.log")), 1)
	oldDSN := `"file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"`
	newDSN := strconv.Quote("file:" + paths.Database + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)")
	return strings.Replace(body, oldDSN, newDSN, 1)
}

func assemblyTestLoad(t *testing.T, mutate func(string) string) (runtimePaths, *core.Registry, configSnapshot) {
	t.Helper()
	root := t.TempDir()
	port := assemblyTestFreePort(t)
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	body := assemblyTestApplyPaths(string(renderProjectConfig(port, 5, "none", "merge-train")), paths)
	if mutate != nil {
		body = mutate(body)
	}
	if err := os.MkdirAll(paths.Dir, 0o755); err != nil {
		t.Fatalf("creating runtime directory: %v", err)
	}
	if err := os.WriteFile(paths.Config, []byte(body), 0o600); err != nil {
		t.Fatalf("writing project configuration: %v", err)
	}
	registry, snapshot, err := loadValidatedConfig(context.Background(), paths, true)
	if err != nil {
		t.Fatalf("loadValidatedConfig(serve=true): %v", err)
	}
	return paths, registry, snapshot
}

func assemblyTestDisableMetrics(body string) string {
	return strings.Replace(body, "  metrics: true\n", "  metrics: false\n", 1)
}

func assemblyTestSorted(names []string) []string {
	copied := slices.Clone(names)
	slices.Sort(copied)
	return copied
}

func assemblyTestWaitRuntime(t *testing.T, path string, done <-chan error) []byte {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil && json.Valid(data) {
			return data
		}
		select {
		case err := <-done:
			t.Fatalf("serveAction returned before runtime record appeared: %v", err)
		default:
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for runtime record %s", path)
	return nil
}

func assemblyTestActionPaths(t *testing.T) runtimePaths {
	t.Helper()
	root := t.TempDir()
	paths := newRuntimePaths(root, filepath.Join(root, ".merge-train", "config.yaml"))
	if err := os.MkdirAll(paths.Dir, 0o755); err != nil {
		t.Fatalf("creating runtime directory: %v", err)
	}
	return paths
}

// TestAssemblyServeParticipantsAndMetricsInjection checks serve participant selection and the noop metrics injection for both values of observe.metrics.
func TestAssemblyServeParticipantsAndMetricsInjection(t *testing.T) {
	base := []string{"log", "db.sqlite", "problem", "http", "ops", "mcp", "train", "observe"}
	cases := []struct {
		name    string
		metrics bool
		mutate  func(string) string
	}{
		{name: "metrics enabled", metrics: true, mutate: nil},
		{name: "metrics disabled", metrics: false, mutate: assemblyTestDisableMetrics},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, registry, snapshot := assemblyTestLoad(t, tc.mutate)
			if snapshot.ObserveMetrics != tc.metrics {
				t.Fatalf("ObserveMetrics = %v, want %v", snapshot.ObserveMetrics, tc.metrics)
			}
			participants := serveParticipants(snapshot)
			want := slices.Clone(base)
			if tc.metrics {
				want = append(want, "metrics")
			}
			if got, expected := assemblyTestSorted(participants), assemblyTestSorted(want); !slices.Equal(got, expected) {
				t.Fatalf("serveParticipants = %v, want %v", got, expected)
			}
			if !slices.Contains(participants, "problem") {
				t.Fatalf("serveParticipants = %v, want problem present", participants)
			}

			supplyServeMetrics(registry, snapshot)
			recorder, recorderErr := core.Resolve[metrics.Recorder](registry)
			reader, readerErr := core.Resolve[metrics.Reader](registry)
			if tc.metrics {
				if !errors.Is(recorderErr, core.ErrMissingProvider) {
					t.Fatalf("metrics were supplied with observe.metrics=true: recorder error = %v", recorderErr)
				}
				if !errors.Is(readerErr, core.ErrMissingProvider) {
					t.Fatalf("metrics were supplied with observe.metrics=true: reader error = %v", readerErr)
				}
			} else {
				if recorderErr != nil {
					t.Fatalf("resolving the injected recorder: %v", recorderErr)
				}
				if readerErr != nil {
					t.Fatalf("resolving the injected reader: %v", readerErr)
				}
				if _, ok := recorder.(noopMetrics); !ok {
					t.Fatalf("injected recorder has type %T, want noopMetrics", recorder)
				}
				if _, ok := reader.(noopMetrics); !ok {
					t.Fatalf("injected reader has type %T, want noopMetrics", reader)
				}
				if histograms := reader.Histograms(); len(histograms) != 0 {
					t.Fatalf("noop reader returned histograms: %+v", histograms)
				}
				recorder.RecordHistogram("merge_train_tick_duration_seconds", metrics.Labels{"target": "main"}, 1)
				if histograms := reader.Histograms(); len(histograms) != 0 {
					t.Fatalf("noop recorder stored a sample: %+v", histograms)
				}
			}

			err := registry.Drive(context.Background(), core.Drive{
				Depth:        core.StagePrepare,
				Participants: serveParticipants(snapshot),
				Action:       func(context.Context, *core.Registry) error { return nil },
			})
			if err != nil {
				t.Fatalf("Drive(StagePrepare): %v", err)
			}
			for _, name := range participants {
				if !registry.Participating(name) {
					t.Errorf("Participating(%q) = false, want true", name)
				}
			}
			if !registry.Participating(metrics.ModuleName) {
				t.Errorf("Participating(%q) = false, want true", metrics.ModuleName)
			}
		})
	}
}

// TestAssemblyObservabilityModulesSelection checks that observability modules stay registered, enter Participants only for configured sections, and stay unconstructed without a section.
func TestAssemblyObservabilityModulesSelection(t *testing.T) {
	registered := []string{"observability.otel", "observability.otlp", "observability.stdout"}
	cases := []struct {
		name   string
		extra  string
		wanted observabilityModules
	}{
		{name: "absent", extra: "", wanted: observabilityModules{}},
		{name: "otel", extra: "observability:\n  otel: {}\n", wanted: observabilityModules{OTel: true}},
		{name: "otlp", extra: "observability:\n  otlp:\n    endpoint: 127.0.0.1:4317\n", wanted: observabilityModules{OTel: true, OTLP: true}},
		{name: "stdout", extra: "observability:\n  stdout: {}\n", wanted: observabilityModules{OTel: true, Stdout: true}},
		{name: "all", extra: "observability:\n  otel: {}\n  otlp:\n    endpoint: 127.0.0.1:4317\n  stdout: {}\n", wanted: observabilityModules{OTel: true, OTLP: true, Stdout: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, registry, snapshot := assemblyTestLoad(t, func(body string) string { return tc.extra + body })
			for _, name := range registered {
				if _, ok := registry.Lookup(name); !ok {
					t.Errorf("registry missing module %q", name)
				}
			}
			if snapshot.Observability != tc.wanted {
				t.Fatalf("Observability = %+v, want %+v", snapshot.Observability, tc.wanted)
			}
			participants := serveParticipants(snapshot)
			wants := map[string]bool{
				"observability.otel":   tc.wanted.OTel,
				"observability.otlp":   tc.wanted.OTLP,
				"observability.stdout": tc.wanted.Stdout,
			}
			for name, want := range wants {
				if got := slices.Contains(participants, name); got != want {
					t.Errorf("serveParticipants contains %q = %v, want %v", name, got, want)
				}
			}
		})
	}

	t.Run("absent modules are not constructed or warned about", func(t *testing.T) {
		paths, registry, snapshot := assemblyTestLoad(t, nil)
		registry.Supply(&struct{}{}, "train")
		if err := prepareRuntimeLayout(paths); err != nil {
			t.Fatalf("prepareRuntimeLayout: %v", err)
		}
		err := registry.Drive(context.Background(), core.Drive{
			Depth:        core.StageNew,
			Participants: serveParticipants(snapshot),
			Action:       func(context.Context, *core.Registry) error { return nil },
		})
		if err != nil {
			t.Fatalf("Drive(StageNew): %v", err)
		}
		for _, name := range registered {
			if registry.Participating(name) {
				t.Errorf("Participating(%q) = true without an observability section", name)
			}
		}
		data, readErr := os.ReadFile(filepath.Join(paths.Logs, "daemon.log"))
		if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
			t.Fatalf("reading daemon log: %v", readErr)
		}
		if strings.Contains(string(data), "export backend") {
			t.Fatalf("unconfigured observability produced a warning: %s", data)
		}
	})
}

// TestAssemblyRuntimeRecordLifecycle checks fingerprint writing and runtime record timing while serve waits.
func TestAssemblyRuntimeRecordLifecycle(t *testing.T) {
	snapshot := configSnapshot{
		ListenAddress: "127.0.0.1:41731",
		MCPPath:       "/mcp/train",
		MCPURL:        "http://127.0.0.1:41731/mcp/train",
	}
	t.Run("writes missing fingerprint and runtime record while waiting", func(t *testing.T) {
		paths := assemblyTestActionPaths(t)
		fingerprint := "sha256:" + strings.Repeat("ab", 32)
		before := time.Now().Add(-time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- serveAction(ctx, paths, snapshot, fingerprint) }()
		rawRuntime := assemblyTestWaitRuntime(t, paths.Runtime, done)
		select {
		case err := <-done:
			t.Fatalf("serveAction returned while the context was active: %v", err)
		default:
		}
		rawFingerprint, err := os.ReadFile(paths.Fingerprint)
		if err != nil {
			t.Fatalf("reading schema fingerprint: %v", err)
		}
		if string(rawFingerprint) != fingerprint+"\n" {
			t.Fatalf("schema fingerprint = %q, want %q", rawFingerprint, fingerprint+"\n")
		}
		var record runtimeRecord
		if err := json.Unmarshal(rawRuntime, &record); err != nil {
			t.Fatalf("decoding runtime record: %v", err)
		}
		if record.PID != os.Getpid() {
			t.Errorf("runtime pid = %d, want %d", record.PID, os.Getpid())
		}
		if record.Project != paths.Root {
			t.Errorf("runtime project = %q, want %q", record.Project, paths.Root)
		}
		if record.Address != snapshot.ListenAddress {
			t.Errorf("runtime address = %q, want %q", record.Address, snapshot.ListenAddress)
		}
		if record.MCPURL != snapshot.MCPURL {
			t.Errorf("runtime mcp_url = %q, want %q", record.MCPURL, snapshot.MCPURL)
		}
		if record.Version != version.Version {
			t.Errorf("runtime version = %q, want %q", record.Version, version.Version)
		}
		startedAt, parseErr := time.Parse(time.RFC3339, record.StartedAt)
		if parseErr != nil {
			t.Fatalf("runtime started_at %q: %v", record.StartedAt, parseErr)
		}
		if !strings.HasSuffix(record.StartedAt, "Z") || startedAt.Location() != time.UTC {
			t.Fatalf("runtime started_at %q is not UTC RFC3339", record.StartedAt)
		}
		if startedAt.Before(before) || startedAt.After(time.Now().Add(time.Second)) {
			t.Fatalf("runtime started_at %q is outside the run window", record.StartedAt)
		}
		if !strings.Contains(string(rawRuntime), `"mcp_url":`) {
			t.Fatalf("runtime record lacks mcp_url: %s", rawRuntime)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("serveAction after cancel: %v", err)
		}
		if err := removeRuntimeRecord(paths); err != nil {
			t.Fatalf("removeRuntimeRecord: %v", err)
		}
		if _, err := os.Stat(paths.Runtime); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("runtime record still exists after removal: %v", err)
		}
	})

	t.Run("rewrites a stale fingerprint", func(t *testing.T) {
		paths := assemblyTestActionPaths(t)
		stale := "sha256:" + strings.Repeat("cd", 32)
		current := "sha256:" + strings.Repeat("ef", 32)
		if err := writeFingerprint(paths.Fingerprint, stale); err != nil {
			t.Fatalf("writing stale fingerprint: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- serveAction(ctx, paths, snapshot, current) }()
		assemblyTestWaitRuntime(t, paths.Runtime, done)
		raw, err := os.ReadFile(paths.Fingerprint)
		if err != nil {
			t.Fatalf("reading schema fingerprint: %v", err)
		}
		if string(raw) != current+"\n" {
			t.Fatalf("schema fingerprint = %q, want %q", raw, current+"\n")
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("serveAction after cancel: %v", err)
		}
	})

	t.Run("keeps a matching fingerprint unchanged", func(t *testing.T) {
		paths := assemblyTestActionPaths(t)
		current := "sha256:" + strings.Repeat("12", 32)
		if err := writeFingerprint(paths.Fingerprint, current); err != nil {
			t.Fatalf("writing current fingerprint: %v", err)
		}
		old := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		if err := os.Chtimes(paths.Fingerprint, old, old); err != nil {
			t.Fatalf("setting fingerprint timestamps: %v", err)
		}
		before, err := os.Stat(paths.Fingerprint)
		if err != nil {
			t.Fatalf("stat schema fingerprint: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- serveAction(ctx, paths, snapshot, current) }()
		assemblyTestWaitRuntime(t, paths.Runtime, done)
		raw, err := os.ReadFile(paths.Fingerprint)
		if err != nil {
			t.Fatalf("reading schema fingerprint: %v", err)
		}
		if string(raw) != current+"\n" {
			t.Fatalf("schema fingerprint = %q, want %q", raw, current+"\n")
		}
		after, err := os.Stat(paths.Fingerprint)
		if err != nil {
			t.Fatalf("stat schema fingerprint: %v", err)
		}
		if !after.ModTime().Equal(before.ModTime()) {
			t.Fatalf("fingerprint mtime = %v, want unchanged %v", after.ModTime(), before.ModTime())
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("serveAction after cancel: %v", err)
		}
	})
}
