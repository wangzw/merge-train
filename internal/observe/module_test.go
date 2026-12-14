package observe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	stdhttp "net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	speedconfig "github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/observability"

	"github.com/wangzw/merge-train/internal/clock"
	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/modcontract"
	"github.com/wangzw/merge-train/internal/problem"
)

type moduleTestConfigReader struct {
	cfg          Config
	err          error
	mcpTrainPath string
}

func (r moduleTestConfigReader) Decode(path string, target any) error {
	if r.err != nil {
		return r.err
	}
	switch path {
	case ConfigNamespace:
		dst, ok := target.(*Config)
		if !ok {
			return fmt.Errorf("unexpected decode target %T", target)
		}
		*dst = r.cfg
		return nil
	case "mcp":
		dst, ok := target.(*mcpModuleConfig)
		if !ok {
			return fmt.Errorf("unexpected mcp decode target %T", target)
		}
		if r.mcpTrainPath != "" {
			dst.Servers = map[string]mcpServerConfig{"train": {Path: r.mcpTrainPath}}
		}
		return nil
	default:
		return fmt.Errorf("unexpected config path %q", path)
	}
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
	return l.base.With("module", name)
}

func (l *moduleTestLogger) Redaction() speedlog.Redaction { return moduleTestRedaction{} }

func (l *moduleTestLogger) recordedNames() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.names...)
}

type moduleTestRedaction struct{}

func (moduleTestRedaction) AddKeys(...string)                   {}
func (moduleTestRedaction) AddPattern(string, speedlog.Matcher) {}

type moduleTestReader struct{}

func (*moduleTestReader) Histograms() []metrics.Histogram { return []metrics.Histogram{} }

type moduleTestOp struct {
	id     string
	method string
	path   string
}

func (o moduleTestOp) Descriptor() speedhttp.OperationDescriptor {
	return speedhttp.OperationDescriptor{ID: o.id, Method: o.method, Path: o.path}
}

type moduleTestRoute struct {
	endpoint string
	method   string
	path     string
	handlers []gin.HandlerFunc
}

type moduleTestUse struct {
	endpoint string
	mw       speedhttp.Middleware
}

type moduleTestEndpoint struct {
	name   string
	router *moduleTestRouter
}

func (e *moduleTestEndpoint) Route(method, path string, handlers ...gin.HandlerFunc) {
	e.router.mu.Lock()
	defer e.router.mu.Unlock()
	e.router.routes = append(e.router.routes, moduleTestRoute{
		endpoint: e.name,
		method:   method,
		path:     path,
		handlers: append([]gin.HandlerFunc(nil), handlers...),
	})
}

func (e *moduleTestEndpoint) Use(mw speedhttp.Middleware) {
	e.router.mu.Lock()
	defer e.router.mu.Unlock()
	e.router.uses = append(e.router.uses, moduleTestUse{endpoint: e.name, mw: mw})
}

func (e *moduleTestEndpoint) Accepting() bool { return true }

type moduleTestRouter struct {
	mu            sync.Mutex
	endpointNames []string
	endpoints     map[string]*moduleTestEndpoint
	endpointErrs  map[string]error
	routes        []moduleTestRoute
	uses          []moduleTestUse
}

func newModuleTestRouter(names ...string) *moduleTestRouter {
	r := &moduleTestRouter{
		endpoints:    make(map[string]*moduleTestEndpoint, len(names)),
		endpointErrs: make(map[string]error),
	}
	for _, name := range names {
		r.endpointNames = append(r.endpointNames, name)
		r.endpoints[name] = &moduleTestEndpoint{name: name, router: r}
	}
	return r
}

func (r *moduleTestRouter) Endpoint(name string) (speedhttp.Endpoint, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.endpointErrs[name]; err != nil {
		return nil, err
	}
	endpoint, ok := r.endpoints[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", speedhttp.ErrUnknownEndpoint, name)
	}
	return endpoint, nil
}

func (r *moduleTestRouter) Endpoints() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.endpointNames...)
}

func (r *moduleTestRouter) routesOn(endpoint string) []moduleTestRoute {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []moduleTestRoute
	for _, route := range r.routes {
		if route.endpoint == endpoint {
			out = append(out, route)
		}
	}
	return out
}

func (r *moduleTestRouter) usesOn(endpoint string) []moduleTestUse {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []moduleTestUse
	for _, use := range r.uses {
		if use.endpoint == endpoint {
			out = append(out, use)
		}
	}
	return out
}

func (r *moduleTestRouter) allUses() []moduleTestUse {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]moduleTestUse(nil), r.uses...)
}

type moduleTestDispatchCall struct {
	endpoint string
	method   string
	uri      string
}

type moduleTestResponse struct {
	status int
	header stdhttp.Header
	body   []byte
}

type moduleTestDispatcher struct {
	mu      sync.Mutex
	calls   []moduleTestDispatchCall
	respond func(endpoint string, req *stdhttp.Request) moduleTestResponse
}

func (d *moduleTestDispatcher) Dispatch(_ context.Context, endpoint string, w stdhttp.ResponseWriter, r *stdhttp.Request) error {
	d.mu.Lock()
	d.calls = append(d.calls, moduleTestDispatchCall{
		endpoint: endpoint,
		method:   r.Method,
		uri:      r.URL.RequestURI(),
	})
	respond := d.respond
	d.mu.Unlock()
	if respond == nil {
		return fmt.Errorf("module test dispatcher has no response for %s %s", r.Method, r.URL.RequestURI())
	}
	resp := respond(endpoint, r)
	for name, values := range resp.header {
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}
	w.WriteHeader(resp.status)
	if len(resp.body) == 0 {
		return nil
	}
	_, err := w.Write(resp.body)
	return err
}

func (d *moduleTestDispatcher) callList() []moduleTestDispatchCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]moduleTestDispatchCall(nil), d.calls...)
}

func countModuleTestCalls(calls []moduleTestDispatchCall, uri string) int {
	count := 0
	for _, call := range calls {
		if call.uri == uri {
			count++
		}
	}
	return count
}

func countModuleTestCallsPrefix(calls []moduleTestDispatchCall, prefix string) int {
	count := 0
	for _, call := range calls {
		if strings.HasPrefix(call.uri, prefix) {
			count++
		}
	}
	return count
}

func moduleTestProvide(t *testing.T, reg *core.Registry, moduleName string, token core.Token, instance any) {
	t.Helper()
	reg.Register(core.Module{
		Name:     moduleName,
		Provides: []core.Provision{{Token: token}},
	})
	reg.Supply(instance, moduleName)
}

func newModuleTestSetup(t *testing.T, cfg *Config, router *moduleTestRouter, dispatcher *moduleTestDispatcher) (*core.Registry, core.Module) {
	t.Helper()
	return newModuleTestSetupWithMCP(t, cfg, router, dispatcher, "")
}

func newModuleTestSetupWithMCP(t *testing.T, cfg *Config, router *moduleTestRouter, dispatcher *moduleTestDispatcher, mcpTrainPath string) (*core.Registry, core.Module) {
	t.Helper()
	reg := core.New()
	reg.Register(Module())
	mod, ok := reg.Lookup(ModuleName)
	if !ok {
		t.Fatal("Module() was not registered in the test registry")
	}
	if cfg != nil {
		moduleTestProvide(t, reg, "test-config", (*speedconfig.Reader)(nil), moduleTestConfigReader{cfg: *cfg, mcpTrainPath: mcpTrainPath})
	}
	if router != nil {
		moduleTestProvide(t, reg, "test-router", (*speedhttp.Router)(nil), router)
	}
	if dispatcher != nil {
		moduleTestProvide(t, reg, "test-dispatcher", (*speedhttp.Dispatcher)(nil), dispatcher)
	}
	return reg, mod
}

func moduleTestRegisterTrainResources(reg *core.Registry) {
	reg.Register(core.Module{
		Name: "train",
		Resources: []any{
			speedhttp.Operations{
				moduleTestOp{id: "train.status", method: stdhttp.MethodGet, path: "/trains/:target/status"},
				moduleTestOp{id: "train.events", method: stdhttp.MethodGet, path: "/trains/:target/events"},
				moduleTestOp{id: "train.report", method: stdhttp.MethodGet, path: "/trains/:target/report"},
				moduleTestOp{id: "train.config", method: stdhttp.MethodGet, path: "/trains/config"},
			},
			speedhttp.Spec{Endpoint: "api", Prefix: "api", Version: "v1"},
		},
	})
}

func moduleTestPrepareNewInit(t *testing.T, mod core.Module, reg *core.Registry) *moduleProduct {
	t.Helper()
	enablement, err := mod.Prepare(context.Background(), reg)
	if err != nil {
		t.Fatalf("Prepare() error = %v", err)
	}
	if enablement.State != core.StateEnabled {
		t.Fatalf("Prepare() state = %v, want enabled", enablement.State)
	}
	instance, err := mod.New(context.Background(), reg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if err := mod.Init(context.Background(), reg, instance); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	product, ok := instance.(*moduleProduct)
	if !ok {
		t.Fatalf("New() returned %T, want *moduleProduct", instance)
	}
	return product
}

// TestModuleDescriptor checks module requires, resources, callbacks and process registration.
func TestModuleDescriptor(t *testing.T) {
	mod := Module()
	if ModuleName != "observe" {
		t.Errorf("ModuleName = %q, want %q", ModuleName, "observe")
	}
	if mod.Name != ModuleName {
		t.Errorf("module name = %q, want %q", mod.Name, ModuleName)
	}
	wantRequires := []struct {
		token    any
		optional bool
	}{
		{(*speedhttp.Router)(nil), false},
		{(*speedhttp.Dispatcher)(nil), false},
		{(*speedlog.Logger)(nil), true},
		{(*metrics.Recorder)(nil), true},
		{(*metrics.Reader)(nil), true},
		{(*observability.MeterProvider)(nil), true},
		{(*clock.Clock)(nil), true},
		{(*modcontract.TrainReady)(nil), false},
	}
	if len(mod.Requires) != len(wantRequires) {
		t.Fatalf("Requires length = %d, want %d", len(mod.Requires), len(wantRequires))
	}
	for index, want := range wantRequires {
		got := mod.Requires[index]
		if reflect.TypeOf(got.Token) != reflect.TypeOf(want.token) {
			t.Errorf("Requires[%d].Token type = %T, want %T", index, got.Token, want.token)
		}
		if got.Optional != want.optional {
			t.Errorf("Requires[%d].Optional = %v, want %v", index, got.Optional, want.optional)
		}
	}
	if len(mod.Provides) != 0 {
		t.Errorf("Provides = %d entries, want none", len(mod.Provides))
	}
	if mod.Prepare == nil || mod.New == nil || mod.Init == nil || mod.Stop == nil || mod.Close == nil {
		t.Errorf("module callbacks Prepare/New/Init/Stop/Close must all be declared")
	}
	if mod.Serve != nil {
		t.Error("module declares Serve, which observe does not own")
	}
	if mod.Migrate != nil {
		t.Error("module declares Migrate, which observe does not own")
	}
	if err := mod.Close(context.Background(), nil, nil); err != nil {
		t.Errorf("Close() error = %v, want nil", err)
	}

	if len(mod.Resources) != 3 {
		t.Fatalf("Resources length = %d, want 3", len(mod.Resources))
	}
	declaredSchema, ok := mod.Resources[0].(speedconfig.Schema)
	if !ok {
		t.Fatalf("Resources[0] type = %T, want config.Schema", mod.Resources[0])
	}
	if declaredSchema.Namespace != ConfigNamespace {
		t.Errorf("schema namespace = %q, want %q", declaredSchema.Namespace, ConfigNamespace)
	}
	spec, ok := mod.Resources[1].(speedhttp.Spec)
	if !ok {
		t.Fatalf("Resources[1] type = %T, want speedhttp.Spec", mod.Resources[1])
	}
	if !reflect.DeepEqual(spec, observeSpec) {
		t.Errorf("registered spec = %+v, want observeSpec", spec)
	}
	if spec.Endpoint != "api" || spec.Prefix != "api" || spec.Version != "v1" || spec.Scope != "" {
		t.Errorf("spec = %+v, want endpoint api prefix api version v1 with empty scope", spec)
	}
	if !json.Valid(spec.Document) {
		t.Error("spec document is not valid JSON")
	}
	ops, ok := mod.Resources[2].(speedhttp.Operations)
	if !ok {
		t.Fatalf("Resources[2] type = %T, want speedhttp.Operations", mod.Resources[2])
	}
	wantOps := []struct {
		id   string
		path string
	}{
		{"observe.trains", "/observe/trains"},
		{"observe.train", "/observe/trains/:target"},
		{"observe.changes", "/observe/trains/:target/changes"},
		{"observe.report", "/observe/report"},
		{"observe.metrics", "/observe/metrics"},
	}
	if len(ops) != len(wantOps) {
		t.Fatalf("operations length = %d, want %d", len(ops), len(wantOps))
	}
	for index, want := range wantOps {
		descriptor := ops[index].Descriptor()
		if descriptor.ID != want.id || descriptor.Method != stdhttp.MethodGet || descriptor.Path != want.path {
			t.Errorf("operations[%d] = %s %s %s, want GET %s %s", index, descriptor.Method, descriptor.Path, descriptor.ID, want.path, want.id)
		}
		if descriptor.Access != speedhttp.AccessPublic {
			t.Errorf("operations[%d].Access = %v, want public", index, descriptor.Access)
		}
		if descriptor.Tool != nil {
			t.Errorf("operations[%d].Tool = %+v, want nil", index, descriptor.Tool)
		}
	}

	registered, ok := core.ProcessRegistry.Lookup(ModuleName)
	if !ok {
		t.Fatal("Module() was not registered with core.ProcessRegistry by init")
	}
	if registered.Name != ModuleName || len(registered.Requires) != len(wantRequires) || len(registered.Resources) != 3 {
		t.Errorf("process registry module = %+v, want the observe descriptor", registered)
	}
}

// TestModulePrepareValidatesConfig checks Prepare and New validate config and return ConfigError with kebab keys.
func TestModulePrepareValidatesConfig(t *testing.T) {
	ctx := context.Background()

	t.Run("missing reader", func(t *testing.T) {
		reg, mod := newModuleTestSetup(t, nil, nil, nil)
		_, err := mod.Prepare(ctx, reg)
		if err == nil {
			t.Fatal("Prepare() error = nil, want missing provider error")
		}
		if !errors.Is(err, core.ErrMissingProvider) {
			t.Errorf("Prepare() error = %v, want ErrMissingProvider", err)
		}
		_, newErr := mod.New(ctx, reg)
		if !errors.Is(newErr, core.ErrMissingProvider) {
			t.Errorf("New() error = %v, want ErrMissingProvider", newErr)
		}
	})

	t.Run("decode error unchanged", func(t *testing.T) {
		reg, mod := newModuleTestSetup(t, nil, nil, nil)
		moduleTestProvide(t, reg, "test-config", (*speedconfig.Reader)(nil), moduleTestConfigReader{
			cfg: defaultConfig(),
			err: speedconfig.ErrTypeMismatch,
		})
		_, err := mod.Prepare(ctx, reg)
		if !errors.Is(err, speedconfig.ErrTypeMismatch) {
			t.Fatalf("Prepare() error = %v, want ErrTypeMismatch", err)
		}
		var configErr *problem.ConfigError
		if errors.As(err, &configErr) {
			t.Errorf("decode error was reported as ConfigError: %v", err)
		}
	})

	invalid := []struct {
		name       string
		mutate     func(*Config)
		wantKey    string
		wantValue  string
		wantDetail string
	}{
		{
			name:       "empty endpoint",
			mutate:     func(c *Config) { c.TrainEndpoint = "" },
			wantKey:    "observe.train-endpoint",
			wantValue:  "",
			wantDetail: "must be non-empty",
		},
		{
			name:       "blank endpoint",
			mutate:     func(c *Config) { c.TrainEndpoint = "  " },
			wantKey:    "observe.train-endpoint",
			wantValue:  "  ",
			wantDetail: "must be non-empty",
		},
		{
			name:       "page size low",
			mutate:     func(c *Config) { c.PageSize = 0 },
			wantKey:    "observe.page-size",
			wantValue:  "0",
			wantDetail: "must be between 1 and 1000",
		},
		{
			name:       "page size high",
			mutate:     func(c *Config) { c.PageSize = 1001 },
			wantKey:    "observe.page-size",
			wantValue:  "1001",
			wantDetail: "must be between 1 and 1000",
		},
		{
			name:       "report window short",
			mutate:     func(c *Config) { c.ReportWindow = time.Hour - time.Nanosecond },
			wantKey:    "observe.report-window",
			wantValue:  "59m59.999999999s",
			wantDetail: "must be between 1h and 29d",
		},
		{
			name:       "report window long",
			mutate:     func(c *Config) { c.ReportWindow = 29*24*time.Hour + time.Nanosecond },
			wantKey:    "observe.report-window",
			wantValue:  "696h0m0.000000001s",
			wantDetail: "must be between 1h and 29d",
		},
		{
			name:       "metrics timeout zero",
			mutate:     func(c *Config) { c.MetricsTimeout = 0 },
			wantKey:    "observe.metrics-timeout",
			wantValue:  "0s",
			wantDetail: "must be greater than 0",
		},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultConfig()
			tc.mutate(&cfg)
			reg, mod := newModuleTestSetup(t, &cfg, nil, nil)
			for _, call := range []struct {
				name string
				run  func() error
			}{
				{"Prepare", func() error {
					_, err := mod.Prepare(ctx, reg)
					return err
				}},
				{"New", func() error {
					_, err := mod.New(ctx, reg)
					return err
				}},
			} {
				err := call.run()
				if err == nil {
					t.Fatalf("%s() error = nil, want *problem.ConfigError", call.name)
				}
				var configErr *problem.ConfigError
				if !errors.As(err, &configErr) {
					t.Fatalf("%s() error type = %T, want *problem.ConfigError", call.name, err)
				}
				if configErr.Key != tc.wantKey || configErr.Value != tc.wantValue || configErr.Detail != tc.wantDetail {
					t.Errorf("%s() ConfigError = {%q %q %q}, want {%q %q %q}",
						call.name, configErr.Key, configErr.Value, configErr.Detail,
						tc.wantKey, tc.wantValue, tc.wantDetail)
				}
			}
		})
	}

	t.Run("valid config", func(t *testing.T) {
		cfg := defaultConfig()
		reg, mod := newModuleTestSetup(t, &cfg, nil, nil)
		enablement, err := mod.Prepare(ctx, reg)
		if err != nil {
			t.Fatalf("Prepare() error = %v", err)
		}
		if enablement.State != core.StateEnabled {
			t.Errorf("Prepare() state = %v, want enabled", enablement.State)
		}
	})
}

// TestModuleNewValidatesTrainEndpoint checks New rejects undeclared train endpoints and requires router and dispatcher.
func TestModuleNewValidatesTrainEndpoint(t *testing.T) {
	ctx := context.Background()

	t.Run("undeclared endpoint", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.TrainEndpoint = "missing"
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		if _, err := mod.Prepare(ctx, reg); err != nil {
			t.Fatalf("Prepare() error = %v", err)
		}
		instance, err := mod.New(ctx, reg)
		if err == nil {
			t.Fatal("New() error = nil, want ConfigError for an undeclared endpoint")
		}
		if instance != nil {
			t.Errorf("New() instance = %T, want nil on error", instance)
		}
		var configErr *problem.ConfigError
		if !errors.As(err, &configErr) {
			t.Fatalf("New() error type = %T, want *problem.ConfigError", err)
		}
		if configErr.Key != "observe.train-endpoint" || configErr.Value != "missing" || configErr.Detail == "" {
			t.Errorf("ConfigError = {%q %q %q}, want key observe.train-endpoint value missing and a detail",
				configErr.Key, configErr.Value, configErr.Detail)
		}
	})

	t.Run("declared custom endpoint", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.TrainEndpoint = "train"
		router := newModuleTestRouter("api", "train")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		if _, err := mod.Prepare(ctx, reg); err != nil {
			t.Fatalf("Prepare() error = %v", err)
		}
		instance, err := mod.New(ctx, reg)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		product, ok := instance.(*moduleProduct)
		if !ok {
			t.Fatalf("New() returned %T, want *moduleProduct", instance)
		}
		if product.client == nil || product.client.endpoint != "train" {
			t.Errorf("client endpoint = %+v, want train", product.client)
		}
		if product.cfg.TrainEndpoint != "train" {
			t.Errorf("product cfg train endpoint = %q, want train", product.cfg.TrainEndpoint)
		}
	})

	t.Run("missing router", func(t *testing.T) {
		cfg := defaultConfig()
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, nil, dispatcher)
		_, err := mod.New(ctx, reg)
		if !errors.Is(err, core.ErrMissingProvider) {
			t.Errorf("New() error = %v, want ErrMissingProvider for the HTTP router", err)
		}
	})

	t.Run("missing dispatcher", func(t *testing.T) {
		cfg := defaultConfig()
		router := newModuleTestRouter("api")
		reg, mod := newModuleTestSetup(t, &cfg, router, nil)
		_, err := mod.New(ctx, reg)
		if !errors.Is(err, core.ErrMissingProvider) {
			t.Errorf("New() error = %v, want ErrMissingProvider for the HTTP dispatcher", err)
		}
	})
}

// TestWiringInitRegistersRoutes checks Init registers all observe routes for metrics enabled and disabled and calls every route.
func TestWiringInitRegistersRoutes(t *testing.T) {
	t.Run("metrics enabled", func(t *testing.T) {
		cfg := defaultConfig()
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{
			respond: func(_ string, req *stdhttp.Request) moduleTestResponse {
				switch req.URL.Path {
				case "/api/v1/trains/config":
					return moduleTestResponse{status: stdhttp.StatusOK, body: []byte(`{"targets":[{"name":"main","source":"configured"}]}`)}
				case "/api/v1/trains/main/status":
					return moduleTestResponse{status: stdhttp.StatusOK, body: []byte(`{"target":"main","cursor":5,"observed_at":"2026-12-14T10:00:00Z"}`)}
				case "/api/v1/trains/main/events":
					return moduleTestResponse{status: stdhttp.StatusOK, body: []byte(`{"events":[],"next_cursor":5,"has_more":false}`)}
				case "/api/v1/trains/main/report":
					return moduleTestResponse{status: stdhttp.StatusOK, body: []byte(`{"target":"main","from":"2026-12-14T00:00:00Z","to":"2026-12-14T01:00:00Z"}`)}
				default:
					return moduleTestResponse{status: stdhttp.StatusNotFound, body: []byte(`{"type":"urn:merge-train:not-found","title":"Not Found","status":404}`)}
				}
			},
		}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		moduleTestRegisterTrainResources(reg)
		_ = moduleTestPrepareNewInit(t, mod, reg)

		routes := router.routesOn("api")
		wantRoutes := []struct {
			method string
			path   string
		}{
			{stdhttp.MethodGet, "/api/v1/observe/trains"},
			{stdhttp.MethodGet, "/api/v1/observe/trains/:target"},
			{stdhttp.MethodGet, "/api/v1/observe/trains/:target/changes"},
			{stdhttp.MethodGet, "/api/v1/observe/report"},
			{stdhttp.MethodGet, "/api/v1/observe/metrics"},
		}
		if len(routes) != len(wantRoutes) {
			t.Fatalf("registered routes = %d, want %d: %+v", len(routes), len(wantRoutes), routes)
		}
		for index, want := range wantRoutes {
			got := routes[index]
			if got.method != want.method || got.path != want.path {
				t.Errorf("route[%d] = %s %s, want %s %s", index, got.method, got.path, want.method, want.path)
			}
			if len(got.handlers) != 1 || got.handlers[0] == nil {
				t.Errorf("route[%d] handlers = %d, want one non-nil handler", index, len(got.handlers))
			}
		}

		uses := router.usesOn("api")
		if len(uses) != 1 {
			t.Fatalf("api middleware registrations = %d, want 1", len(uses))
		}
		if uses[0].mw.Name != "observe" || uses[0].mw.Stage != speedhttp.StageObserve || uses[0].mw.Handler == nil {
			t.Errorf("api middleware = {Name:%q Stage:%v Handler:%v}, want observe/StageObserve/non-nil",
				uses[0].mw.Name, uses[0].mw.Stage, uses[0].mw.Handler != nil)
		}

		gin.SetMode(gin.TestMode)
		engine := gin.New()
		for _, route := range routes {
			engine.Handle(route.method, route.path, route.handlers...)
		}

		fleetRecorder := httptest.NewRecorder()
		engine.ServeHTTP(fleetRecorder, httptest.NewRequest(stdhttp.MethodGet, "/api/v1/observe/trains", nil))
		if fleetRecorder.Code != stdhttp.StatusOK {
			t.Fatalf("observe.trains status = %d, want 200; body=%s", fleetRecorder.Code, fleetRecorder.Body.String())
		}
		var fleet FleetView
		if err := json.Unmarshal(fleetRecorder.Body.Bytes(), &fleet); err != nil {
			t.Fatalf("decoding observe.trains body: %v", err)
		}
		if fleet.Schema != fleetViewSchema || len(fleet.Targets) != 1 || fleet.Targets[0].Target != "main" {
			t.Errorf("observe.trains body = %+v, want schema %s and target main", fleet, fleetViewSchema)
		}

		requests := []struct {
			path   string
			status int
		}{
			{"/api/v1/observe/trains/main", stdhttp.StatusOK},
			{"/api/v1/observe/trains/main/changes?cursor=5", stdhttp.StatusOK},
			{"/api/v1/observe/report?target=main", stdhttp.StatusOK},
			{"/api/v1/observe/metrics", stdhttp.StatusOK},
		}
		for _, tc := range requests {
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, httptest.NewRequest(stdhttp.MethodGet, tc.path, nil))
			if recorder.Code != tc.status {
				t.Errorf("GET %s status = %d, want %d; body=%s", tc.path, recorder.Code, tc.status, recorder.Body.String())
			}
		}
		metricsRecorder := httptest.NewRecorder()
		engine.ServeHTTP(metricsRecorder, httptest.NewRequest(stdhttp.MethodGet, "/api/v1/observe/metrics", nil))
		if contentType := metricsRecorder.Header().Get("Content-Type"); contentType != observeMetricsMediaType {
			t.Errorf("observe.metrics Content-Type = %q, want %q", contentType, observeMetricsMediaType)
		}
		if body := metricsRecorder.Body.String(); !strings.Contains(body, `merge_train_queue_depth{target="main"}`) {
			t.Errorf("observe.metrics body = %q, want main queue sample", body)
		}

		calls := dispatcher.callList()
		seen := map[string]bool{}
		for index, call := range calls {
			if call.endpoint != "api" || call.method != stdhttp.MethodGet {
				t.Errorf("call[%d] = %+v, want GET on api", index, call)
			}
			seen[call.uri] = true
		}
		for _, uri := range []string{
			"/api/v1/trains/config",
			"/api/v1/trains/main/status",
			"/api/v1/trains/main/events?limit=200&since=5&wait=0",
			"/api/v1/trains/main/report?since=",
		} {
			if uri != "/api/v1/trains/main/report?since=" && !seen[uri] {
				t.Errorf("dispatcher calls = %+v, missing %s", calls, uri)
			}
		}
		if configCalls := countModuleTestCalls(calls, "/api/v1/trains/config"); configCalls == 0 {
			t.Errorf("dispatcher calls = %+v, want train.config calls", calls)
		}
		if reportCalls := countModuleTestCallsPrefix(calls, "/api/v1/trains/main/report"); reportCalls == 0 {
			t.Errorf("dispatcher calls = %+v, want train.report calls", calls)
		}
	})

	t.Run("metrics disabled", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.Metrics = false
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{
			respond: func(_ string, req *stdhttp.Request) moduleTestResponse {
				if req.URL.Path == "/api/v1/trains/config" {
					return moduleTestResponse{status: stdhttp.StatusOK, body: []byte(`{"targets":[]}`)}
				}
				return moduleTestResponse{status: stdhttp.StatusNotFound}
			},
		}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		moduleTestRegisterTrainResources(reg)
		provider := &otelTestProvider{}
		moduleTestProvide(t, reg, "test-meter", (*observability.MeterProvider)(nil), provider)
		clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
		histogramRecorder := &fakeHistogramRecorder{}
		moduleTestProvide(t, reg, "test-clock", (*clock.Clock)(nil), clk)
		moduleTestProvide(t, reg, "test-recorder", (*metrics.Recorder)(nil), histogramRecorder)
		product := moduleTestPrepareNewInit(t, mod, reg)

		routes := router.routesOn("api")
		wantPaths := []string{
			"/api/v1/observe/trains",
			"/api/v1/observe/trains/:target",
			"/api/v1/observe/trains/:target/changes",
			"/api/v1/observe/report",
		}
		if len(routes) != len(wantPaths) {
			t.Fatalf("registered routes = %d, want %d: %+v", len(routes), len(wantPaths), routes)
		}
		for index, path := range wantPaths {
			if routes[index].method != stdhttp.MethodGet || routes[index].path != path {
				t.Errorf("route[%d] = %s %s, want GET %s", index, routes[index].method, routes[index].path, path)
			}
		}
		for _, route := range routes {
			if route.path == "/api/v1/observe/metrics" {
				t.Errorf("metrics route was registered with metrics=false")
			}
		}

		uses := router.usesOn("api")
		if len(uses) != 1 || uses[0].mw.Name != "observe" || uses[0].mw.Stage != speedhttp.StageObserve || uses[0].mw.Handler == nil {
			t.Errorf("api middleware = %+v, want one observe StageObserve layer", uses)
		}
		if len(uses) == 1 && uses[0].mw.Handler != nil {
			gin.SetMode(gin.TestMode)
			middlewareEngine := gin.New()
			middlewareEngine.Use(uses[0].mw.Handler)
			middlewareEngine.GET("/api/v1/trains/:target/status", func(c *gin.Context) {
				c.Status(stdhttp.StatusOK)
			})
			middlewareRecorder := httptest.NewRecorder()
			middlewareEngine.ServeHTTP(middlewareRecorder,
				httptest.NewRequest(stdhttp.MethodGet, "/api/v1/trains/main/status", nil))
			if middlewareRecorder.Code != stdhttp.StatusOK {
				t.Fatalf("middleware request status = %d, want 200", middlewareRecorder.Code)
			}
			samples := histogramRecorder.snapshot()
			requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
				metrics.Labels{"operation": "train.status", "status": "200"}, 0)
			if len(samples) != 1 {
				t.Errorf("recorded samples with metrics=false = %+v, want one operation duration sample", samples)
			}
		}

		provider.mu.Lock()
		meterCount := len(provider.meterNames)
		registerCalls := provider.registerCalls
		registration := provider.registration
		provider.mu.Unlock()
		if meterCount != 0 || registerCalls != 0 || registration != nil {
			t.Errorf("OTel registered with metrics=false: meters=%d calls=%d registration=%v", meterCount, registerCalls, registration)
		}

		gin.SetMode(gin.TestMode)
		engine := gin.New()
		for _, route := range routes {
			engine.Handle(route.method, route.path, route.handlers...)
		}
		metricsResponse := httptest.NewRecorder()
		engine.ServeHTTP(metricsResponse, httptest.NewRequest(stdhttp.MethodGet, "/api/v1/observe/metrics", nil))
		if metricsResponse.Code != stdhttp.StatusNotFound {
			t.Errorf("disabled observe.metrics status = %d, want 404", metricsResponse.Code)
		}
		if len(dispatcher.callList()) != 0 {
			t.Errorf("disabled observe.metrics reached the dispatcher: %+v", dispatcher.callList())
		}

		reply, err := product.metrics.handleMetrics(context.Background(), MetricsRequest{}, &speedhttp.Meta{})
		if reply != nil || err == nil {
			t.Fatalf("handleMetrics() with metrics=false = (%v, %v), want nil and a 404 problem", reply, err)
		}
		var perr *problem.Error
		if !errors.As(err, &perr) || perr.Status != stdhttp.StatusNotFound {
			t.Errorf("handleMetrics() error = %v, want 404 problem", err)
		}
		if len(dispatcher.callList()) != 0 {
			t.Errorf("handleMetrics() with metrics=false collected from train: %+v", dispatcher.callList())
		}
	})
}

// TestWiringMiddlewareEndpoints checks middleware registration on shared and distinct endpoints and missing endpoint errors.
func TestWiringMiddlewareEndpoints(t *testing.T) {
	t.Run("same endpoint", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.TrainEndpoint = "api"
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		moduleTestRegisterTrainResources(reg)
		_ = moduleTestPrepareNewInit(t, mod, reg)

		uses := router.allUses()
		if len(uses) != 1 || uses[0].endpoint != "api" {
			t.Fatalf("middleware registrations = %+v, want one on api", uses)
		}
		if uses[0].mw.Name != "observe" || uses[0].mw.Stage != speedhttp.StageObserve || uses[0].mw.Handler == nil {
			t.Errorf("middleware = {Name:%q Stage:%v Handler:%v}, want observe/StageObserve/non-nil",
				uses[0].mw.Name, uses[0].mw.Stage, uses[0].mw.Handler != nil)
		}
	})

	t.Run("different endpoints", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.TrainEndpoint = "train"
		router := newModuleTestRouter("api", "train")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		moduleTestRegisterTrainResources(reg)
		_ = moduleTestPrepareNewInit(t, mod, reg)

		if uses := router.usesOn("api"); len(uses) != 1 {
			t.Errorf("api middleware registrations = %d, want 1", len(uses))
		} else if uses[0].mw.Stage != speedhttp.StageObserve || uses[0].mw.Handler == nil {
			t.Errorf("api middleware = %+v, want StageObserve with handler", uses[0].mw)
		}
		if uses := router.usesOn("train"); len(uses) != 1 {
			t.Errorf("train middleware registrations = %d, want 1", len(uses))
		} else if uses[0].mw.Stage != speedhttp.StageObserve || uses[0].mw.Handler == nil {
			t.Errorf("train middleware = %+v, want StageObserve with handler", uses[0].mw)
		}
		if uses := router.allUses(); len(uses) != 2 {
			t.Errorf("total middleware registrations = %d, want 2", len(uses))
		}
		if routes := router.routesOn("api"); len(routes) != 5 {
			t.Errorf("api routes = %d, want 5", len(routes))
		}
		if routes := router.routesOn("train"); len(routes) != 0 {
			t.Errorf("train routes = %d, want 0", len(routes))
		}
	})

	t.Run("missing api endpoint in init", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.TrainEndpoint = "train"
		router := newModuleTestRouter("train")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		if _, err := mod.Prepare(context.Background(), reg); err != nil {
			t.Fatalf("Prepare() error = %v", err)
		}
		instance, err := mod.New(context.Background(), reg)
		if err != nil {
			t.Fatalf("New() error = %v, want nil because train endpoint is declared", err)
		}
		if err := mod.Init(context.Background(), reg, instance); err == nil {
			t.Fatal("Init() error = nil, want an error for the missing api endpoint")
		}
	})
}

// TestWiringMiddlewareOperationMap checks the middleware measures train and observe operations and updates request counters.
func TestWiringMiddlewareOperationMap(t *testing.T) {
	cfg := defaultConfig()
	router := newModuleTestRouter("api")
	dispatcher := &moduleTestDispatcher{}
	clockNow := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	clk := newFakeClock(clockNow)
	recorder := &fakeHistogramRecorder{}

	reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
	moduleTestRegisterTrainResources(reg)
	moduleTestProvide(t, reg, "test-clock", (*clock.Clock)(nil), clk)
	moduleTestProvide(t, reg, "test-recorder", (*metrics.Recorder)(nil), recorder)
	product := moduleTestPrepareNewInit(t, mod, reg)

	uses := router.usesOn("api")
	if len(uses) != 1 {
		t.Fatalf("api middleware registrations = %d, want 1", len(uses))
	}

	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(uses[0].mw.Handler)
	engine.GET("/api/v1/trains/:target/status", func(c *gin.Context) { c.Status(stdhttp.StatusOK) })
	engine.GET("/api/v1/trains/:target/events", func(c *gin.Context) { c.Status(stdhttp.StatusOK) })
	engine.GET("/api/v1/observe/trains", func(c *gin.Context) { c.Status(stdhttp.StatusOK) })
	for _, path := range []string{
		"/api/v1/trains/main/status",
		"/api/v1/trains/main/events",
		"/api/v1/observe/trains",
	} {
		recorderResponse := httptest.NewRecorder()
		engine.ServeHTTP(recorderResponse, httptest.NewRequest(stdhttp.MethodGet, path, nil))
		if recorderResponse.Code != stdhttp.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, recorderResponse.Code)
		}
	}

	samples := recorder.snapshot()
	requireSample(t, samples, 0, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "train.status", "status": "200"}, 0)
	requireSample(t, samples, 1, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "train.events", "status": "200"}, 0)
	requireSample(t, samples, 2, "merge_train_events_wait_seconds",
		metrics.Labels{"operation": "train.events"}, 0)
	requireSample(t, samples, 3, "merge_train_operation_duration_seconds",
		metrics.Labels{"operation": "observe.trains", "status": "200"}, 0)
	if len(samples) != 4 {
		t.Errorf("recorded samples = %d, want 4: %+v", len(samples), samples)
	}

	counterSamples := product.counters.samples()
	if len(counterSamples) != 1 {
		t.Fatalf("counter samples = %+v, want only observe_requests_total for observe.trains", counterSamples)
	}
	counter := counterSamples[0]
	if counter.Name != "observe_requests_total" ||
		counter.Labels["operation"] != "observe.trains" ||
		counter.Labels["status"] != "200" ||
		counter.Value != 1 {
		t.Errorf("counter sample = %+v, want observe_requests_total operation=observe.trains status=200 value=1", counter)
	}
}

// TestWiringOptionalCapabilities checks defaults when optional capabilities are absent and supplied capabilities are wired.
func TestWiringOptionalCapabilities(t *testing.T) {
	t.Run("defaults when absent", func(t *testing.T) {
		cfg := defaultConfig()
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		moduleTestRegisterTrainResources(reg)
		product := moduleTestPrepareNewInit(t, mod, reg)

		if product.logger == nil || product.logger.Handler() == nil {
			t.Errorf("default logger = %v, want a non-nil logger with a handler", product.logger)
		}
		if product.clk != clock.Real() {
			t.Errorf("default clock = %T, want clock.Real()", product.clk)
		}
		if product.views.now().IsZero() || product.report.now().IsZero() || product.metrics.now().IsZero() {
			t.Errorf("default clock is not wired into the services")
		}
		if product.recorder == nil || product.reader == nil {
			t.Fatalf("default metrics capabilities = recorder %v reader %v, want non-nil no-op implementations", product.recorder, product.reader)
		}
		if product.meterProvider != nil {
			t.Errorf("default meter provider = %T, want nil", product.meterProvider)
		}
		if histograms := product.reader.Histograms(); len(histograms) != 0 {
			t.Errorf("default reader histograms = %+v, want empty", histograms)
		}
		product.recorder.RecordHistogram(metricsNameOperationDuration, metrics.Labels{
			"operation": "observe.train",
			"status":    "200",
		}, 0.25)
		if histograms := product.reader.Histograms(); len(histograms) != 0 {
			t.Errorf("default recorder stored histograms = %+v, want empty", histograms)
		}
		if product.client == nil || product.views.train != product.client || product.changes.train != product.client ||
			product.report.train != product.client || product.metrics.train != product.client {
			t.Errorf("services were not constructed around the shared dispatcher client")
		}
		if product.changes.counters != product.counters || product.metrics.counters != product.counters {
			t.Errorf("services do not share the observe counters")
		}
	})

	t.Run("supplied capabilities", func(t *testing.T) {
		cfg := defaultConfig()
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{}
		clockNow := time.Date(2026, 12, 14, 11, 30, 0, 0, time.UTC)
		clk := newFakeClock(clockNow)
		logger := newModuleTestLogger()
		recorder := &fakeHistogramRecorder{}
		reader := &moduleTestReader{}
		provider := &otelTestProvider{}

		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		moduleTestRegisterTrainResources(reg)
		moduleTestProvide(t, reg, "test-logger", (*speedlog.Logger)(nil), logger)
		moduleTestProvide(t, reg, "test-clock", (*clock.Clock)(nil), clk)
		moduleTestProvide(t, reg, "test-recorder", (*metrics.Recorder)(nil), recorder)
		moduleTestProvide(t, reg, "test-reader", (*metrics.Reader)(nil), reader)
		moduleTestProvide(t, reg, "test-meter", (*observability.MeterProvider)(nil), provider)
		product := moduleTestPrepareNewInit(t, mod, reg)
		t.Cleanup(func() {
			if err := mod.Stop(context.Background(), reg, product); err != nil {
				t.Errorf("Stop() error = %v", err)
			}
		})

		names := logger.recordedNames()
		if len(names) != 1 || names[0] != ModuleName {
			t.Errorf("logger Named calls = %v, want [%s]", names, ModuleName)
		}
		if product.logger == nil {
			t.Error("supplied logger produced a nil *slog.Logger")
		}
		if product.clk != clk {
			t.Errorf("clock = %T, want supplied fake clock", product.clk)
		}
		if got := product.views.now(); !got.Equal(clockNow) {
			t.Errorf("views now = %v, want %v", got, clockNow)
		}
		if got := product.report.now(); !got.Equal(clockNow) {
			t.Errorf("report now = %v, want %v", got, clockNow)
		}
		if got := product.metrics.now(); !got.Equal(clockNow) {
			t.Errorf("metrics now = %v, want %v", got, clockNow)
		}
		if product.recorder != recorder {
			t.Errorf("recorder = %T, want supplied recorder", product.recorder)
		}
		if product.reader != reader {
			t.Errorf("reader = %T, want supplied reader", product.reader)
		}
		if product.meterProvider != provider {
			t.Errorf("meter provider = %T, want supplied provider", product.meterProvider)
		}
		if product.cfg != cfg {
			t.Errorf("product cfg = %+v, want %+v", product.cfg, cfg)
		}
		if product.changes.pageSize != cfg.PageSize {
			t.Errorf("changes page size = %d, want %d", product.changes.pageSize, cfg.PageSize)
		}
		if product.report.window != cfg.ReportWindow {
			t.Errorf("report window = %v, want %v", product.report.window, cfg.ReportWindow)
		}
		if product.metrics.reader != reader || product.metrics.mp != provider {
			t.Errorf("metrics service did not receive the supplied reader and meter provider")
		}
	})
}

// TestWiringStopUnregistersOTel checks Stop unregisters OTel idempotently and propagates errors.
func TestWiringStopUnregistersOTel(t *testing.T) {
	build := func(t *testing.T, metricsEnabled bool, provider *otelTestProvider) (core.Module, *core.Registry, *moduleProduct) {
		t.Helper()
		cfg := defaultConfig()
		cfg.Metrics = metricsEnabled
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		moduleTestRegisterTrainResources(reg)
		if provider != nil {
			moduleTestProvide(t, reg, "test-meter", (*observability.MeterProvider)(nil), provider)
		}
		product := moduleTestPrepareNewInit(t, mod, reg)
		return mod, reg, product
	}

	t.Run("idempotent unregister", func(t *testing.T) {
		provider := &otelTestProvider{}
		mod, reg, product := build(t, true, provider)
		provider.mu.Lock()
		registerCalls := provider.registerCalls
		registration := provider.registration
		provider.mu.Unlock()
		if registerCalls != 1 {
			t.Fatalf("RegisterCallback calls = %d, want 1", registerCalls)
		}
		if registration == nil {
			t.Fatal("provider has no registration after Init")
		}
		if err := mod.Stop(context.Background(), reg, product); err != nil {
			t.Fatalf("first Stop() error = %v", err)
		}
		if calls := registration.calls(); calls != 1 {
			t.Errorf("Unregister calls after first Stop = %d, want 1", calls)
		}
		if err := mod.Stop(context.Background(), reg, product); err != nil {
			t.Fatalf("second Stop() error = %v", err)
		}
		if calls := registration.calls(); calls != 1 {
			t.Errorf("Unregister calls after second Stop = %d, want 1", calls)
		}
	})

	t.Run("error propagation", func(t *testing.T) {
		unregisterErr := errors.New("unregister failed")
		provider := &otelTestProvider{unregisterErr: unregisterErr}
		mod, reg, product := build(t, true, provider)
		provider.mu.Lock()
		registration := provider.registration
		provider.mu.Unlock()
		if registration == nil {
			t.Fatal("provider has no registration after Init")
		}
		if err := mod.Stop(context.Background(), reg, product); !errors.Is(err, unregisterErr) {
			t.Errorf("first Stop() error = %v, want %v", err, unregisterErr)
		}
		if err := mod.Stop(context.Background(), reg, product); err != nil {
			t.Errorf("second Stop() error = %v, want nil", err)
		}
		if calls := registration.calls(); calls != 1 {
			t.Errorf("Unregister calls = %d, want 1", calls)
		}
	})

	t.Run("metrics disabled", func(t *testing.T) {
		provider := &otelTestProvider{}
		mod, reg, product := build(t, false, provider)
		provider.mu.Lock()
		meterNames := len(provider.meterNames)
		registerCalls := provider.registerCalls
		registration := provider.registration
		provider.mu.Unlock()
		if meterNames != 0 || registerCalls != 0 || registration != nil {
			t.Errorf("OTel registered with metrics=false: meters=%d calls=%d registration=%v",
				meterNames, registerCalls, registration)
		}
		if err := mod.Stop(context.Background(), reg, product); err != nil {
			t.Errorf("Stop() error = %v, want nil", err)
		}
	})

	t.Run("absent provider", func(t *testing.T) {
		mod, reg, product := build(t, true, nil)
		if err := mod.Stop(context.Background(), reg, product); err != nil {
			t.Errorf("Stop() error = %v, want nil", err)
		}
		if err := mod.Close(context.Background(), reg, product); err != nil {
			t.Errorf("Close() error = %v, want nil", err)
		}
	})

	t.Run("stop before init", func(t *testing.T) {
		cfg := defaultConfig()
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		if _, err := mod.Prepare(context.Background(), reg); err != nil {
			t.Fatalf("Prepare() error = %v", err)
		}
		instance, err := mod.New(context.Background(), reg)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if err := mod.Stop(context.Background(), reg, instance); err != nil {
			t.Errorf("Stop() before Init error = %v, want nil", err)
		}
		if err := mod.Close(context.Background(), reg, instance); err != nil {
			t.Errorf("Close() error = %v, want nil", err)
		}
		if err := mod.Stop(context.Background(), reg, nil); err != nil {
			t.Errorf("Stop() with nil instance error = %v, want nil", err)
		}
	})

	t.Run("registration error fails init", func(t *testing.T) {
		registerErr := errors.New("callback registration failed")
		provider := &otelTestProvider{registerErr: registerErr}
		cfg := defaultConfig()
		router := newModuleTestRouter("api")
		dispatcher := &moduleTestDispatcher{}
		reg, mod := newModuleTestSetup(t, &cfg, router, dispatcher)
		moduleTestRegisterTrainResources(reg)
		moduleTestProvide(t, reg, "test-meter", (*observability.MeterProvider)(nil), provider)
		if _, err := mod.Prepare(context.Background(), reg); err != nil {
			t.Fatalf("Prepare() error = %v", err)
		}
		instance, err := mod.New(context.Background(), reg)
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if err := mod.Init(context.Background(), reg, instance); !errors.Is(err, registerErr) {
			t.Errorf("Init() error = %v, want %v", err, registerErr)
		}
		if err := mod.Stop(context.Background(), reg, instance); err != nil {
			t.Errorf("Stop() after failed Init error = %v, want nil", err)
		}
	})
}

// TestModuleDoesNotImportTrainOrSQLite checks production observe files import neither train, testkit, database nor gorm.
func TestModuleDoesNotImportTrainOrSQLite(t *testing.T) {
	forbidden := []string{
		"github.com/wangzw/merge-train/internal/train",
		"github.com/wangzw/merge-train/internal/testkit",
		"github.com/vislake/speed/pkg/db",
		"gorm.io/",
		"database/sql",
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("reading package directory: %v", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		path := filepath.Join(".", name)
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatalf("unquoting import in %s: %v", path, err)
			}
			for _, prefix := range forbidden {
				if strings.HasPrefix(importPath, prefix) {
					t.Errorf("%s imports %q, which observe must not depend on", path, importPath)
				}
			}
		}
	}
}

// TestWiringMiddlewareSkipsMCPTrainPath checks module wiring reads
// mcp.servers.train.path and the observe middleware skips that transport path.
func TestWiringMiddlewareSkipsMCPTrainPath(t *testing.T) {
	cfg := defaultConfig()
	router := newModuleTestRouter("api")
	dispatcher := &moduleTestDispatcher{}
	clk := newFakeClock(time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC))
	recorder := &fakeHistogramRecorder{}
	reg, mod := newModuleTestSetupWithMCP(t, &cfg, router, dispatcher, "/mcp/train")
	moduleTestRegisterTrainResources(reg)
	moduleTestProvide(t, reg, "test-clock", (*clock.Clock)(nil), clk)
	moduleTestProvide(t, reg, "test-recorder", (*metrics.Recorder)(nil), recorder)
	product := moduleTestPrepareNewInit(t, mod, reg)
	if product.mcpTrainPath != "/mcp/train" {
		t.Fatalf("mcpTrainPath = %q, want /mcp/train", product.mcpTrainPath)
	}
	uses := router.usesOn("api")
	if len(uses) != 1 || uses[0].mw.Handler == nil {
		t.Fatalf("api middleware = %+v, want one registered handler", uses)
	}

	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(uses[0].mw.Handler)
	var mcpSawMeter bool
	engine.POST("/mcp/train", func(c *gin.Context) {
		mcpSawMeter = metrics.WaitMeterFrom(c.Request.Context()) != nil
		c.Status(stdhttp.StatusOK)
	})
	engine.GET("/api/v1/observe/trains", func(c *gin.Context) {
		clk.Advance(50 * time.Millisecond)
		c.Status(stdhttp.StatusOK)
	})
	mcpResponse := httptest.NewRecorder()
	engine.ServeHTTP(mcpResponse, httptest.NewRequest(stdhttp.MethodPost, "/mcp/train", nil))
	if mcpResponse.Code != stdhttp.StatusOK {
		t.Fatalf("mcp path status = %d, want 200", mcpResponse.Code)
	}
	if mcpSawMeter {
		t.Error("mcp transport path received a WaitMeter, want skipped")
	}
	if samples := recorder.snapshot(); len(samples) != 0 {
		t.Errorf("mcp transport path recorded samples: %+v", samples)
	}
	observeResponse := httptest.NewRecorder()
	engine.ServeHTTP(observeResponse, httptest.NewRequest(stdhttp.MethodGet, "/api/v1/observe/trains", nil))
	if observeResponse.Code != stdhttp.StatusOK {
		t.Fatalf("observe.trains status = %d, want 200", observeResponse.Code)
	}
	samples := recorder.snapshot()
	requireSample(t, samples, 0, metricsNameOperationDuration,
		metrics.Labels{"operation": "observe.trains", "status": "200"}, 0.05)
}

// TestReadMCPTrainPathFromConfigReader checks mcp.servers.train.path decodes
// from a real speed config document through the config reader.
func TestReadMCPTrainPathFromConfigReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	document := `{"mcp":{"servers":{"train":{"endpoint":"api","path":"/mcp/train"}}}}`
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatalf("writing config document: %v", err)
	}
	reg := core.New()
	reg.Register(speedconfig.Module())
	reg.Register(jsonformat.Module())
	reg.Register(filesource.Module())
	reg.Register(core.Module{
		Name: "host",
		Resources: []any{
			speedconfig.HostIdentity{DefaultLocator: "file:" + path},
		},
	})
	reg.Register(core.Module{
		Name: "mcp-schema",
		Resources: []any{speedconfig.Schema{
			Namespace: "mcp",
			Mounts:    []speedconfig.Mount{{Value: &mcpModuleConfig{}}},
			Items: map[string]speedconfig.Item{
				"servers": {Origins: speedconfig.OriginPrimary},
			},
		}},
	})
	reader, err := speedconfig.Load(t.Context(), reg, nil)
	if err != nil {
		t.Fatalf("loading config: %v", err)
	}
	reg.Supply(reader, speedconfig.ModuleName)
	if got := readMCPTrainPath(reg); got != "/mcp/train" {
		t.Errorf("readMCPTrainPath() = %q, want /mcp/train", got)
	}
}
