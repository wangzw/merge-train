package train

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/problem"
)

func configOpTestService(t *testing.T, cfg Config) (*Service, *fakeGitHub) {
	t.Helper()
	gh := newFakeGitHub()
	clk := newTestClock(supportTestTime)
	svc, _ := newSupportTestService(t, cfg, gh, clk)
	return svc, gh
}

func configOpTestSeedTarget(t *testing.T, svc *Service, target string, invalidAt *time.Time) {
	t.Helper()
	row := targetRow{
		Repo:           svc.repoKey(),
		Target:         target,
		TargetHead:     "seed-head",
		NextBase:       "seed-head",
		LastLandedHead: "seed-head",
		InvalidAt:      invalidAt,
		Updated:        supportTestTime,
	}
	if err := svc.store.createTarget(svc.db, row); err != nil {
		t.Fatalf("seeding target %q: %v", target, err)
	}
}

func configOpTestJSON(t *testing.T, value any) (string, map[string]any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encoding config response: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decoding config response %s: %v", raw, err)
	}
	return string(raw), decoded
}

// TestConfigResponseEffectiveConfig checks the effective config fields,
// duration formatting, nullable hosted limit, and empty labels array.
func TestConfigResponseEffectiveConfig(t *testing.T) {
	t.Run("parsed defaults", func(t *testing.T) {
		doc := defaultTrainConfigDocument()
		doc.DefaultTarget = "main"
		doc.AllowedTargets = []string{"main"}
		gitHubDoc := defaultGitHubConfigDocument()
		gitHubDoc.Owner = "SecretOwnerXYZ"
		gitHubDoc.Repo = "SecretRepoXYZ"
		gitHubDoc.BaseURL = "https://secret-base-url.invalid"
		cfg, err := configFromDocuments(doc, gitHubDoc)
		if err != nil {
			t.Fatalf("building config from documents: %v", err)
		}
		svc, _ := configOpTestService(t, cfg)
		resp, err := svc.Config(context.Background())
		if err != nil {
			t.Fatalf("config: %v", err)
		}
		if resp.DefaultTarget != "main" || resp.MaxTargets != 64 || resp.TrainCapacity != 8 {
			t.Errorf("config fields = %+v", resp)
		}
		if !reflect.DeepEqual(resp.AllowedTargets, []string{"main"}) {
			t.Errorf("allowed_targets = %#v, want [main]", resp.AllowedTargets)
		}
		if resp.PollInterval != "20s" || resp.FailureTimeout != "30m" {
			t.Errorf("poll/failure = %q/%q, want 20s/30m", resp.PollInterval, resp.FailureTimeout)
		}
		if resp.HistoryRetention != "90d" || resp.EventRetention != "90d" || resp.CleanupInterval != "1h" {
			t.Errorf("retention/cleanup = %q/%q/%q, want 90d/90d/1h", resp.HistoryRetention, resp.EventRetention, resp.CleanupInterval)
		}
		if resp.MaxConcurrentJobs != nil {
			t.Errorf("max_concurrent_jobs = %v, want nil", *resp.MaxConcurrentJobs)
		}
		if resp.SelfHostedLabels == nil || len(resp.SelfHostedLabels) != 0 {
			t.Errorf("self_hosted_labels = %#v, want empty non-nil slice", resp.SelfHostedLabels)
		}
		wantTargets := []TargetConfig{{Name: "main", Source: "configured"}}
		if !reflect.DeepEqual(resp.Targets, wantTargets) {
			t.Errorf("targets = %+v, want %+v", resp.Targets, wantTargets)
		}

		raw, decoded := configOpTestJSON(t, resp)
		wantKeys := map[string]bool{
			"default_target": true, "allowed_targets": true, "max_targets": true,
			"targets": true, "train_capacity": true, "poll_interval": true,
			"failure_timeout": true, "max_concurrent_jobs": true, "self_hosted_labels": true,
			"history_retention": true, "event_retention": true, "cleanup_interval": true,
		}
		if len(decoded) != len(wantKeys) {
			t.Errorf("config JSON keys = %#v, want %d keys", decoded, len(wantKeys))
		}
		for key := range wantKeys {
			if _, ok := decoded[key]; !ok {
				t.Errorf("config JSON missing %q: %#v", key, decoded)
			}
		}
		if value, ok := decoded["max_concurrent_jobs"]; !ok || value != nil {
			t.Errorf("max_concurrent_jobs JSON = %#v, want null", decoded["max_concurrent_jobs"])
		}
		labels, ok := decoded["self_hosted_labels"].([]any)
		if !ok || labels == nil || len(labels) != 0 {
			t.Errorf("self_hosted_labels JSON = %#v, want []", decoded["self_hosted_labels"])
		}
		if decoded["poll_interval"] != "20s" || decoded["failure_timeout"] != "30m" ||
			decoded["history_retention"] != "90d" || decoded["event_retention"] != "90d" ||
			decoded["cleanup_interval"] != "1h" {
			t.Errorf("duration JSON values = %#v", decoded)
		}
		for _, secret := range []string{"SecretOwnerXYZ", "SecretRepoXYZ", "https://secret-base-url.invalid", "github", "token", "owner", "base_url", "base-url"} {
			if strings.Contains(raw, secret) {
				t.Errorf("config JSON leaks %q: %s", secret, raw)
			}
		}
	})

	t.Run("configured hosted limit and labels", func(t *testing.T) {
		cfg := supportTestConfig()
		limit := 20
		cfg.MaxConcurrentJobs = &limit
		cfg.SelfHostedLabels = []string{"self-hosted-linux"}
		svc, _ := configOpTestService(t, cfg)
		resp, err := svc.Config(context.Background())
		if err != nil {
			t.Fatalf("config: %v", err)
		}
		if resp.MaxConcurrentJobs == nil || *resp.MaxConcurrentJobs != 20 {
			t.Errorf("max_concurrent_jobs = %v, want 20", resp.MaxConcurrentJobs)
		}
		if !reflect.DeepEqual(resp.SelfHostedLabels, []string{"self-hosted-linux"}) {
			t.Errorf("self_hosted_labels = %#v, want [self-hosted-linux]", resp.SelfHostedLabels)
		}
		_, decoded := configOpTestJSON(t, resp)
		if decoded["max_concurrent_jobs"] != float64(20) {
			t.Errorf("max_concurrent_jobs JSON = %#v, want 20", decoded["max_concurrent_jobs"])
		}
		labels, ok := decoded["self_hosted_labels"].([]any)
		if !ok || len(labels) != 1 || labels[0] != "self-hosted-linux" {
			t.Errorf("self_hosted_labels JSON = %#v, want [self-hosted-linux]", decoded["self_hosted_labels"])
		}
	})
}

// TestConfigResponseTargetSourcesAndOrder checks configured and implicit target
// provenance, ordering, deduplication, and SQLite-only reads.
func TestConfigResponseTargetSourcesAndOrder(t *testing.T) {
	cfg := supportTestConfig()
	cfg.DefaultTarget = "main"
	cfg.AllowedTargets = []string{"integ/*", "release", "main", "release", "qa/[0-9]", "ghost", "canary?"}
	svc, gh := configOpTestService(t, cfg)

	before, err := svc.Config(context.Background())
	if err != nil {
		t.Fatalf("config before registrations: %v", err)
	}
	wantConfiguredOnly := []TargetConfig{
		{Name: "main", Source: "configured"},
		{Name: "release", Source: "configured"},
		{Name: "ghost", Source: "configured"},
	}
	if !reflect.DeepEqual(before.Targets, wantConfiguredOnly) {
		t.Errorf("configured targets = %+v, want %+v", before.Targets, wantConfiguredOnly)
	}

	invalidAt := supportTimePtr(time.Date(2026, 12, 14, 8, 0, 0, 0, time.UTC))
	for _, target := range []string{"main", "release", "ghost", "integ/release-1", "integ/a", "integ/m"} {
		configOpTestSeedTarget(t, svc, target, nil)
	}
	configOpTestSeedTarget(t, svc, "integ/old", invalidAt)

	resp, err := svc.Config(context.Background())
	if err != nil {
		t.Fatalf("config with registered targets: %v", err)
	}
	wantTargets := []TargetConfig{
		{Name: "main", Source: "configured"},
		{Name: "release", Source: "configured"},
		{Name: "ghost", Source: "configured"},
		{Name: "integ/a", Source: "implicit"},
		{Name: "integ/m", Source: "implicit"},
		{Name: "integ/old", Source: "implicit"},
		{Name: "integ/release-1", Source: "implicit"},
	}
	if !reflect.DeepEqual(resp.Targets, wantTargets) {
		t.Errorf("targets = %+v, want %+v", resp.Targets, wantTargets)
	}
	if calls := gh.totalBranchHeadCalls(); calls != 0 {
		t.Errorf("config accessed GitHub BranchHead %d times, want 0", calls)
	}
	_, decoded := configOpTestJSON(t, resp)
	targetsJSON, ok := decoded["targets"].([]any)
	if !ok || len(targetsJSON) != len(wantTargets) {
		t.Fatalf("targets JSON = %#v, want %d entries", decoded["targets"], len(wantTargets))
	}
	for i, entry := range targetsJSON {
		obj, ok := entry.(map[string]any)
		if !ok {
			t.Fatalf("targets JSON[%d] = %#v", i, entry)
		}
		if obj["name"] != wantTargets[i].Name || obj["source"] != wantTargets[i].Source {
			t.Errorf("targets JSON[%d] = %#v, want %+v", i, obj, wantTargets[i])
		}
	}
}

// TestConfigResponseImplicitTargetsFilterByRepo checks that implicit targets include only registered targets of the configured repository.
func TestConfigResponseImplicitTargetsFilterByRepo(t *testing.T) {
	cfg := supportTestConfig()
	svc, _ := configOpTestService(t, cfg)
	configOpTestSeedTarget(t, svc, "integ/same-repo", nil)
	foreign := targetRow{
		Repo:           "other/repo",
		Target:         "integ/foreign",
		TargetHead:     "foreign-head",
		NextBase:       "foreign-head",
		LastLandedHead: "foreign-head",
		Updated:        supportTestTime,
	}
	if err := svc.store.createTarget(svc.db, foreign); err != nil {
		t.Fatalf("seeding foreign target: %v", err)
	}
	resp, err := svc.Config(context.Background())
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	want := []TargetConfig{
		{Name: "main", Source: "configured"},
		{Name: "integ/same-repo", Source: "implicit"},
	}
	if !reflect.DeepEqual(resp.Targets, want) {
		t.Errorf("targets = %+v, want %+v", resp.Targets, want)
	}
}

// TestConfigResponsePollIntervalValue checks that config reports the configured poll interval.
func TestConfigResponsePollIntervalValue(t *testing.T) {
	cfg := supportTestConfig()
	cfg.PollInterval = 45 * time.Second
	svc, _ := configOpTestService(t, cfg)
	resp, err := svc.Config(context.Background())
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	if resp.PollInterval != "45s" {
		t.Errorf("poll_interval = %q, want 45s", resp.PollInterval)
	}
	_, decoded := configOpTestJSON(t, resp)
	if decoded["poll_interval"] != "45s" {
		t.Errorf("poll_interval JSON = %#v, want 45s", decoded["poll_interval"])
	}
}

// TestConfigResponseNoCredentials checks that config responses never include
// GitHub coordinates or tokens.
func TestConfigResponseNoCredentials(t *testing.T) {
	cfg := supportTestConfig()
	cfg.DefaultTarget = "main"
	cfg.AllowedTargets = []string{"main"}
	cfg.GitHub = GitHubConfig{
		Owner:   "SecretOwnerXYZ",
		Repo:    "SecretRepoXYZ",
		BaseURL: "https://secret-base-url.invalid",
	}
	db := newStoreTestDB(t)
	svc, err := New(Options{
		Config:      cfg,
		RepoRoot:    t.TempDir(),
		DB:          db,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:       newTestClock(supportTestTime),
		GitHub:      newFakeGitHub(),
		GitHubToken: "SecretTokenXYZ",
	})
	if err != nil {
		t.Fatalf("creating service: %v", err)
	}
	resp, err := svc.Config(context.Background())
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	raw, _ := configOpTestJSON(t, resp)
	for _, secret := range []string{"SecretOwnerXYZ", "SecretRepoXYZ", "https://secret-base-url.invalid", "SecretTokenXYZ", "token", "owner", "repo", "github", "base-url", "base_url"} {
		if strings.Contains(raw, secret) {
			t.Errorf("config JSON contains forbidden %q: %s", secret, raw)
		}
	}
}

// TestConfigContextEndedReturnsBase500 checks that a canceled or expired context returns the base 500 problem.
func TestConfigContextEndedReturnsBase500(t *testing.T) {
	cases := []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want string
	}{
		{
			name: "canceled",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
			want: "context canceled",
		},
		{
			name: "deadline exceeded",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				return ctx, cancel
			},
			want: "context deadline exceeded",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := configOpTestService(t, supportTestConfig())
			logs := &syncBuffer{}
			svc.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			ctx, cancel := tc.ctx()
			defer cancel()
			_, err := svc.Config(ctx)
			if err == nil {
				t.Fatal("Config with an ended context succeeded")
			}
			var perr *problem.Error
			if !errors.As(err, &perr) || perr == nil {
				t.Fatalf("Config error %v is not *problem.Error", err)
			}
			if perr.Status != http.StatusInternalServerError || perr.Type != "" ||
				perr.Title != "Internal Server Error" || perr.Detail != "internal server error" {
				t.Errorf("problem = status %d type %q title %q detail %q, want base 500",
					perr.Status, perr.Type, perr.Title, perr.Detail)
			}
			if len(perr.Ext) != 0 {
				t.Errorf("base 500 problem extensions = %v, want none", perr.Ext)
			}
			if !strings.Contains(logs.String(), tc.want) {
				t.Errorf("log does not contain underlying cause %q: %q", tc.want, logs.String())
			}
		})
	}
}
