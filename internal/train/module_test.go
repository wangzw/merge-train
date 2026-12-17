package train

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/mcp/events"
	"gorm.io/gorm"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/github"
	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/modcontract"
	"github.com/wangzw/merge-train/internal/problem"
)

type moduleTestGitHub struct {
	github.Client
}

type moduleTestClock struct {
	now time.Time
}

func (c moduleTestClock) Now() time.Time { return c.now }
func (c moduleTestClock) After(time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	return ch
}

type moduleTestRecorder struct {
	mu    sync.Mutex
	calls int
}

func (r *moduleTestRecorder) RecordHistogram(string, metrics.Labels, float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
}

type moduleTestLogger struct {
	mu    sync.Mutex
	names []string
	base  *slog.Logger
}

func newModuleTestLogger() *moduleTestLogger {
	return &moduleTestLogger{base: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func (l *moduleTestLogger) Named(name string) *slog.Logger {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.names = append(l.names, name)
	return l.base.With(speedlog.ModuleAttrKey, name)
}

func (l *moduleTestLogger) Redaction() speedlog.Redaction { return moduleTestRedaction{} }

type moduleTestRedaction struct{}

func (moduleTestRedaction) AddKeys(...string)                   {}
func (moduleTestRedaction) AddPattern(string, speedlog.Matcher) {}

type moduleTestDatabase struct{}

func (moduleTestDatabase) DB() *gorm.DB             { return nil }
func (moduleTestDatabase) Dialect() db.Dialect      { return db.SQLite }
func (moduleTestDatabase) BlindIndex(string) string { return "" }
func (moduleTestDatabase) Open(context.Context, string) (*gorm.DB, error) {
	return nil, nil
}

func moduleTestProvide(t *testing.T, reg *core.Registry, name string, token core.Token, instance any) {
	t.Helper()
	reg.Register(core.Module{
		Name:     name,
		Provides: []core.Provision{{Token: token}},
	})
	reg.Supply(instance, name)
}

func validConfigForTest() Config {
	cfg := defaultConfig()
	cfg.DefaultTarget = "main"
	cfg.AllowedTargets = []string{"main", "integ/*"}
	return cfg
}

// TestModuleDescriptor checks requires, provides, resources, callbacks and process registration.
func TestModuleDescriptor(t *testing.T) {
	mod := Module()
	if ModuleName != "train" || mod.Name != ModuleName {
		t.Errorf("module name = %q / %q, want %q", ModuleName, mod.Name, "train")
	}
	wantRequires := []struct {
		token    any
		optional bool
	}{
		{token: (*db.Database)(nil), optional: false},
		{token: (*speedlog.Logger)(nil), optional: true},
		{token: (*speedhttp.Router)(nil), optional: false},
		{token: (*metrics.Recorder)(nil), optional: true},
		{token: (*clock.Clock)(nil), optional: true},
		{token: (*events.Registry)(nil), optional: true},
	}
	if len(mod.Requires) != len(wantRequires) {
		t.Fatalf("Requires length = %d, want %d", len(mod.Requires), len(wantRequires))
	}
	for i, want := range wantRequires {
		got := mod.Requires[i]
		if reflect.TypeOf(got.Token) != reflect.TypeOf(want.token) {
			t.Errorf("Requires[%d].Token type = %v, want %v", i, reflect.TypeOf(got.Token), reflect.TypeOf(want.token))
		}
		if got.Optional != want.optional {
			t.Errorf("Requires[%d].Optional = %v, want %v", i, got.Optional, want.optional)
		}
	}
	if len(mod.Provides) != 1 || reflect.TypeOf(mod.Provides[0].Token) != reflect.TypeOf((*modcontract.TrainReady)(nil)) {
		t.Errorf("Provides = %+v, want one TrainReady provision", mod.Provides)
	}
	if mod.Provides[0].Exclusive {
		t.Error("TrainReady provision is exclusive, want shared")
	}
	if mod.New == nil || mod.Prepare == nil || mod.Init == nil || mod.Start == nil || mod.Stop == nil || mod.Close == nil {
		t.Fatalf("module callbacks missing: %+v", mod)
	}

	ctx := context.Background()
	reg := core.New()
	if err := mod.Close(ctx, reg, nil); err != nil {
		t.Errorf("Close(nil) error = %v, want nil", err)
	}
	if err := mod.Init(ctx, reg, nil); err != nil {
		t.Errorf("Init(nil) error = %v, want nil", err)
	}
	if err := mod.Start(ctx, reg, nil); err != nil {
		t.Errorf("Start(nil) error = %v, want nil", err)
	}
	if err := mod.Stop(ctx, reg, nil); err != nil {
		t.Errorf("Stop(nil) error = %v, want nil", err)
	}

	registered, ok := core.ProcessRegistry.Lookup(ModuleName)
	if !ok {
		t.Fatal("train module was not registered with core.ProcessRegistry")
	}
	if registered.Name != ModuleName || len(registered.Requires) != len(wantRequires) {
		t.Errorf("registered module = %+v, want train descriptor", registered)
	}
}

// TestModuleResources checks the declared schemas, spec, operations and migrations match the package declarations.
func TestModuleResources(t *testing.T) {
	resources := Module().Resources
	if len(resources) != 6 {
		t.Fatalf("resources length = %d, want 6", len(resources))
	}
	var schemas []speedconfig.Schema
	var specs []speedhttp.Spec
	var operations []speedhttp.Operations
	var migrations []db.Migrations
	var eventTypes []events.Type
	for i, resource := range resources {
		switch value := resource.(type) {
		case speedconfig.Schema:
			schemas = append(schemas, value)
		case speedhttp.Spec:
			specs = append(specs, value)
		case speedhttp.Operations:
			operations = append(operations, value)
		case db.Migrations:
			migrations = append(migrations, value)
		case events.Type:
			eventTypes = append(eventTypes, value)
		default:
			t.Errorf("resources[%d] has unexpected type %T", i, resource)
		}
	}
	if len(eventTypes) != 1 || !reflect.DeepEqual(eventTypes[0], trainEventType) {
		t.Errorf("event type resources = %+v, want trainEventType", eventTypes)
	}
	if len(schemas) != 2 {
		t.Fatalf("config schemas = %d, want 2", len(schemas))
	}
	schemasByNamespace := map[string]speedconfig.Schema{}
	for _, schema := range schemas {
		schemasByNamespace[schema.Namespace] = schema
	}
	if !reflect.DeepEqual(schemasByNamespace["train"], trainConfigSchema()) {
		t.Error("train schema resource differs from trainConfigSchema()")
	}
	if !reflect.DeepEqual(schemasByNamespace["github"], githubConfigSchema()) {
		t.Error("github schema resource differs from githubConfigSchema()")
	}
	if len(specs) != 1 {
		t.Fatalf("speedhttp specs = %d, want 1", len(specs))
	}
	if !reflect.DeepEqual(specs[0], trainSpec) {
		t.Errorf("spec resource = %+v, want trainSpec", specs[0])
	}
	if specs[0].Endpoint != "api" || specs[0].Prefix != "api" || specs[0].Version != "v1" || specs[0].Scope != "" {
		t.Errorf("spec coordinates = %+v, want api/api/v1 with empty scope", specs[0])
	}
	if len(specs[0].Document) == 0 {
		t.Error("spec Document is empty, want embedded OpenAPI fragment")
	}
	if len(operations) != 1 {
		t.Fatalf("speedhttp operations resources = %d, want 1", len(operations))
	}
	if len(operations[0]) == 0 || len(operations[0]) != len(trainOperations) {
		t.Errorf("operations resource has %d entries, want %d", len(operations[0]), len(trainOperations))
	}
	if len(migrations) != 1 {
		t.Fatalf("db migrations resources = %d, want 1", len(migrations))
	}
	if migrations[0].FS == nil {
		t.Error("migrations FS is nil, want embedded migration files")
	}
}

// TestModulePrepareAndNewConfigErrors checks config validation in Prepare and New with missing reader and database errors.
func TestModulePrepareAndNewConfigErrors(t *testing.T) {
	ctx := context.Background()
	mod := Module()

	if _, err := mod.Prepare(ctx, core.New()); !errors.Is(err, core.ErrMissingProvider) {
		t.Errorf("Prepare() without reader error = %v, want ErrMissingProvider", err)
	}
	if _, err := mod.New(ctx, core.New()); !errors.Is(err, core.ErrMissingProvider) {
		t.Errorf("New() without reader error = %v, want ErrMissingProvider", err)
	}

	invalidReg := newTrainConfigTestRegistry(t, `{}`, "config.json", jsonformat.Module())
	for _, call := range []struct {
		name string
		fn   func() error
	}{
		{
			name: "prepare",
			fn: func() error {
				_, err := mod.Prepare(ctx, invalidReg)
				return err
			},
		},
		{
			name: "new",
			fn: func() error {
				_, err := mod.New(ctx, invalidReg)
				return err
			},
		},
	} {
		err := call.fn()
		var configErr *problem.ConfigError
		if !errors.As(err, &configErr) || configErr.Key != "train.default-target" {
			t.Errorf("%s invalid config error = %v, want train.default-target ConfigError", call.name, err)
		}
	}

	validReg := newTrainConfigTestRegistry(t, `{"train":{"default-target":"main"}}`, "config.json", jsonformat.Module())
	enablement, err := mod.Prepare(ctx, validReg)
	if err != nil {
		t.Fatalf("Prepare() valid config error = %v", err)
	}
	if enablement.State != core.StateEnabled {
		t.Errorf("Prepare() state = %v, want enabled", enablement.State)
	}
	if _, err := mod.New(ctx, validReg); !errors.Is(err, core.ErrMissingProvider) {
		t.Errorf("New() without database error = %v, want ErrMissingProvider", err)
	}

	t.Setenv(githubTokenEnv, "test-token")
	moduleTestProvide(t, validReg, "test-db", (*db.Database)(nil), moduleTestDatabase{})
	if _, err := mod.New(ctx, validReg); err == nil {
		t.Fatal("New() without GitHub coordinates error = nil, want github.New error")
	} else if !strings.Contains(err.Error(), "Owner is required") {
		t.Errorf("New() error = %v, want github.New Owner error", err)
	}
}

// TestModuleOptionalCapabilities checks optional clock, recorder and logger resolution falls back to nil.
func TestModuleOptionalCapabilities(t *testing.T) {
	reg := core.New()
	clk, err := trainModuleClock(reg)
	if err != nil || clk != nil {
		t.Errorf("trainModuleClock(empty) = %v, %v; want nil, nil", clk, err)
	}
	recorder, err := trainModuleRecorder(reg)
	if err != nil || recorder != nil {
		t.Errorf("trainModuleRecorder(empty) = %v, %v; want nil, nil", recorder, err)
	}
	logger, err := trainModuleLogger(reg)
	if err != nil || logger != nil {
		t.Errorf("trainModuleLogger(empty) = %v, %v; want nil, nil", logger, err)
	}

	fixed := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	moduleTestProvide(t, reg, "test-clock", (*clock.Clock)(nil), moduleTestClock{now: fixed})
	gotClk, err := trainModuleClock(reg)
	if err != nil || gotClk == nil || !gotClk.Now().Equal(fixed) {
		t.Errorf("trainModuleClock() = %v, %v; want fixed clock", gotClk, err)
	}
	rec := &moduleTestRecorder{}
	moduleTestProvide(t, reg, "test-metrics", (*metrics.Recorder)(nil), rec)
	gotRecorder, err := trainModuleRecorder(reg)
	if err != nil || gotRecorder != rec {
		t.Errorf("trainModuleRecorder() = %v, %v; want injected recorder", gotRecorder, err)
	}
	fakeLogger := newModuleTestLogger()
	moduleTestProvide(t, reg, "test-log", (*speedlog.Logger)(nil), fakeLogger)
	gotLogger, err := trainModuleLogger(reg)
	if err != nil || gotLogger == nil {
		t.Fatalf("trainModuleLogger() = %v, %v; want named logger", gotLogger, err)
	}
	if len(fakeLogger.names) != 1 || fakeLogger.names[0] != ModuleName {
		t.Errorf("Named calls = %v, want [%s]", fakeLogger.names, ModuleName)
	}
}

// TestNewDefaultsAndInjection checks nil dependencies receive defaults and injected dependencies are retained.
func TestNewDefaultsAndInjection(t *testing.T) {
	svc, err := New(Options{Config: validConfigForTest(), GitHub: &moduleTestGitHub{}})
	if err != nil {
		t.Fatalf("New() nil dependencies error = %v", err)
	}
	if svc == nil {
		t.Fatal("New() service = nil")
	}
	if svc.logger != slog.Default() {
		t.Error("New() nil logger did not use slog.Default")
	}
	if svc.clock == nil {
		t.Error("New() nil clock did not use clock.Real")
	}
	if svc.recorder == nil {
		t.Error("New() nil recorder did not use metrics.NewNoop")
	}
	if svc.db != nil || svc.store != nil {
		t.Error("New() nil DB produced a store")
	}
	if svc.repoRoot != "" {
		t.Errorf("New() RepoRoot = %q, want empty", svc.repoRoot)
	}

	fixed := time.Date(2026, 12, 14, 9, 30, 0, 0, time.UTC)
	clk := moduleTestClock{now: fixed}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rec := &moduleTestRecorder{}
	fakeGH := &moduleTestGitHub{}
	svc, err = New(Options{
		Config:   validConfigForTest(),
		RepoRoot: "/project",
		Logger:   logger,
		Clock:    clk,
		Recorder: rec,
		GitHub:   fakeGH,
	})
	if err != nil {
		t.Fatalf("New() injected dependencies error = %v", err)
	}
	if svc.logger != logger {
		t.Error("New() did not retain injected logger")
	}
	if !svc.clock.Now().Equal(fixed) {
		t.Error("New() did not retain injected clock")
	}
	if svc.recorder != rec {
		t.Error("New() did not retain injected recorder")
	}
	if svc.repoRoot != "/project" {
		t.Errorf("New() RepoRoot = %q, want /project", svc.repoRoot)
	}
	if svc.githubFor("main") != fakeGH || svc.githubFor("integ/x") != fakeGH {
		t.Error("New() injected GitHub client is not shared by all targets")
	}
	if svc.githubFactory != nil {
		t.Error("New() built a factory despite an injected GitHub client")
	}
}

// TestNewNormalizesConfigAndBuildsFactory checks defaults are normalized and github.New is used without network access.
func TestNewNormalizesConfigAndBuildsFactory(t *testing.T) {
	cfg := defaultConfig()
	cfg.DefaultTarget = "main"
	cfg.GitHub.BaseURL = ""
	svc, err := New(Options{Config: cfg, GitHub: &moduleTestGitHub{}})
	if err != nil {
		t.Fatalf("New() normalized config error = %v", err)
	}
	if !reflect.DeepEqual(svc.cfg.AllowedTargets, []string{"main"}) {
		t.Errorf("normalized AllowedTargets = %v, want [main]", svc.cfg.AllowedTargets)
	}
	if svc.cfg.GitHub.BaseURL != defaultGitHubBaseURL {
		t.Errorf("normalized GitHub.BaseURL = %q, want %q", svc.cfg.GitHub.BaseURL, defaultGitHubBaseURL)
	}

	cfg.GitHub.Owner = "example"
	cfg.GitHub.Repo = "project"
	svc, err = New(Options{Config: cfg, GitHubToken: "test-token"})
	if err != nil {
		t.Fatalf("New() with GitHub token error = %v", err)
	}
	if svc.githubClient != nil {
		t.Error("New() set fixed GitHub client without Options.GitHub")
	}
	if svc.githubFactory == nil {
		t.Fatal("New() did not build a GitHub factory")
	}
	if got := svc.githubFor("main"); got == nil {
		t.Error("githubFor(main) = nil, want a target view")
	}
	if got := svc.githubFor("integ/release-1"); got == nil {
		t.Error("githubFor(integ/release-1) = nil, want a target view")
	}

	cfg.TrainCapacity = 0
	if svc, err := New(Options{Config: cfg, GitHub: &moduleTestGitHub{}}); err == nil || svc != nil {
		t.Fatalf("New() invalid config = (%v, %v), want nil service and ConfigError", svc, err)
	} else {
		var configErr *problem.ConfigError
		if !errors.As(err, &configErr) || configErr.Key != "train.train-capacity" || configErr.Value != "0" {
			t.Errorf("New() invalid config error = %v, want train.train-capacity ConfigError", err)
		}
	}

	for _, tc := range []struct {
		poll time.Duration
		want time.Duration
	}{
		{poll: 5 * time.Second, want: 5 * time.Second},
		{poll: 20 * time.Second, want: 20 * time.Second},
		{poll: 30 * time.Second, want: 20 * time.Second},
		{poll: time.Hour, want: 20 * time.Second},
	} {
		if got := githubBackoffMax(tc.poll); got != tc.want {
			t.Errorf("githubBackoffMax(%v) = %v, want %v", tc.poll, got, tc.want)
		}
	}
}

// TestModuleErrorMapping checks GitHub error kinds and problem constructors map to the documented statuses and extensions.
func TestModuleErrorMapping(t *testing.T) {
	if got := problemFromGitHub(nil, "", ""); got != nil {
		t.Errorf("problemFromGitHub(nil) = %v, want nil", got)
	}
	cases := []struct {
		name       string
		err        error
		notFound   string
		conflict   string
		wantStatus int
		wantCode   string
		wantDetail string
		wantHeader string
	}{
		{name: "auth", err: &github.Error{Kind: github.Auth, Message: "bad token"}, wantStatus: http.StatusBadGateway, wantCode: "auth-error", wantDetail: "bad token"},
		{name: "rate limited", err: &github.Error{Kind: github.RateLimited, Message: "slow down", RetryAfter: 2500 * time.Millisecond}, wantStatus: http.StatusServiceUnavailable, wantCode: "rate-limited", wantDetail: "slow down", wantHeader: "3"},
		{name: "not found custom", err: &github.Error{Kind: github.NotFound}, notFound: "branch missing", wantStatus: http.StatusNotFound, wantCode: "not-found", wantDetail: "branch missing"},
		{name: "not found default", err: &github.Error{Kind: github.NotFound}, wantStatus: http.StatusNotFound, wantCode: "not-found", wantDetail: "GitHub resource not found"},
		{name: "conflict custom", err: &github.Error{Kind: github.Conflict}, conflict: "head moved", wantStatus: http.StatusConflict, wantCode: "conflict", wantDetail: "head moved"},
		{name: "conflict default", err: &github.Error{Kind: github.Conflict}, wantStatus: http.StatusConflict, wantCode: "conflict", wantDetail: "GitHub reported a conflict"},
		{name: "branch protected", err: &github.Error{Kind: github.BranchProtected, Message: "rule"}, wantStatus: http.StatusConflict, wantCode: "branch-protected", wantDetail: "rule"},
		{name: "github error", err: &github.Error{Kind: github.GitHub, Message: "boom"}, wantStatus: http.StatusBadGateway, wantCode: "github-error", wantDetail: "boom"},
		{name: "non github error", err: errors.New("secret internal detail"), wantStatus: http.StatusBadGateway, wantCode: "github-error", wantDetail: "upstream request failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := problemFromGitHub(tc.err, tc.notFound, tc.conflict)
			if got == nil {
				t.Fatal("problemFromGitHub() = nil")
			}
			if got.Status != tc.wantStatus {
				t.Errorf("Status = %d, want %d", got.Status, tc.wantStatus)
			}
			if got.Type != problem.ProblemTypePrefix+tc.wantCode {
				t.Errorf("Type = %q, want %q", got.Type, problem.ProblemTypePrefix+tc.wantCode)
			}
			if got.Detail != tc.wantDetail {
				t.Errorf("Detail = %q, want %q", got.Detail, tc.wantDetail)
			}
			if tc.wantHeader != "" && got.Headers["Retry-After"] != tc.wantHeader {
				t.Errorf("Retry-After = %q, want %q", got.Headers["Retry-After"], tc.wantHeader)
			}
		})
	}

	invalidRequest := newInvalidRequestProblem("missing field", problem.Extensions{"target": "x"})
	if invalidRequest.Status != http.StatusBadRequest || invalidRequest.Type != problem.ProblemTypePrefix+"invalid-request" || invalidRequest.Ext["target"] != "x" {
		t.Errorf("newInvalidRequestProblem() = %+v", invalidRequest)
	}
	invalidState := newInvalidStateProblem("", "not failed", nil)
	if invalidState.Status != http.StatusConflict || invalidState.Type != problem.ProblemTypePrefix+"invalid-state" || invalidState.Title != "invalid state" {
		t.Errorf("newInvalidStateProblem() = %+v", invalidState)
	}
	conflict := newConflictProblem("base is stale", "base must equal next_base", problem.Extensions{"next_base": "abc"})
	if conflict.Status != http.StatusConflict || conflict.Type != problem.ProblemTypePrefix+"conflict" || conflict.Title != "base is stale" {
		t.Errorf("newConflictProblem() = %+v", conflict)
	}
	notFound := newNotFoundProblem("segment not found", "missing")
	if notFound.Status != http.StatusNotFound || notFound.Type != problem.ProblemTypePrefix+"not-found" || notFound.Title != "segment not found" {
		t.Errorf("newNotFoundProblem() = %+v", notFound)
	}
	expired := newCursorExpiredProblem(10, 42)
	if expired.Status != http.StatusGone || expired.Type != problem.ProblemTypePrefix+"cursor-expired" {
		t.Errorf("newCursorExpiredProblem() = %+v", expired)
	}
	if expired.Ext["oldest_supported_cursor"] != int64(10) || expired.Ext["latest_cursor"] != int64(42) {
		t.Errorf("cursor expired extensions = %+v", expired.Ext)
	}
}
