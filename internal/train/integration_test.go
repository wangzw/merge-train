package train

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	speeddb "github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"

	"github.com/wangzw/merge-train/internal/problem"
)

const (
	integrationLogModuleName = "integration-log"
	integrationDBModuleName  = "integration-db"
	integrationRouterName    = "integration-router"
)

type integrationRoute struct {
	method   string
	path     string
	handlers []gin.HandlerFunc
}

type integrationRecordingEndpoint struct {
	routes []integrationRoute
}

func (e *integrationRecordingEndpoint) Route(method, path string, handlers ...gin.HandlerFunc) {
	e.routes = append(e.routes, integrationRoute{
		method:   method,
		path:     path,
		handlers: append([]gin.HandlerFunc(nil), handlers...),
	})
}

func (e *integrationRecordingEndpoint) Use(speedhttp.Middleware) {}

func (e *integrationRecordingEndpoint) Accepting() bool { return true }

type integrationRecordingRouter struct {
	endpoints map[string]speedhttp.Endpoint
}

func (r integrationRecordingRouter) Endpoint(name string) (speedhttp.Endpoint, error) {
	endpoint, ok := r.endpoints[name]
	if !ok {
		return nil, fmt.Errorf("integration router has no endpoint %q", name)
	}
	return endpoint, nil
}

func (r integrationRecordingRouter) Endpoints() []string {
	names := make([]string, 0, len(r.endpoints))
	for name := range r.endpoints {
		names = append(names, name)
	}
	return names
}

func integrationRouterRegistry(router speedhttp.Router) *core.Registry {
	reg := core.New()
	reg.Register(core.Module{
		Name: integrationRouterName,
		Provides: []core.Provision{
			{Token: (*speedhttp.Router)(nil)},
		},
	})
	reg.Supply(router, integrationRouterName)
	return reg
}

// TestRoutesRegisteredRoutesMatchSpec verifies the registered route set,
// methods, paths and the raw watch handler.
func TestRoutesRegisteredRoutesMatchSpec(t *testing.T) {
	ep := &integrationRecordingEndpoint{}
	registerRoutes(ep, trainSpec, &Service{})

	expected := []struct {
		decl   speedhttp.Declared
		method string
		path   string
	}{
		{trainStatusOperation, http.MethodGet, "/api/v1/trains/:target/status"},
		{trainSubmitOperation, http.MethodPost, "/api/v1/trains/submit"},
		{trainCancelOperation, http.MethodPost, "/api/v1/trains/segments/:id/cancel"},
		{trainRetryOperation, http.MethodPost, "/api/v1/trains/segments/:id/retry"},
		{trainAcceptOperation, http.MethodPost, "/api/v1/trains/segments/:id/accept"},
		{trainEventsOperation, http.MethodGet, "/api/v1/trains/:target/events"},
		{trainWatchOperation, http.MethodGet, "/api/v1/trains/:target/watch"},
		{trainReportOperation, http.MethodGet, "/api/v1/trains/:target/report"},
		{trainSyncOperation, http.MethodPost, "/api/v1/trains/:target/sync"},
		{trainPauseOperation, http.MethodPost, "/api/v1/trains/:target/pause"},
		{trainResumeOperation, http.MethodPost, "/api/v1/trains/:target/resume"},
		{trainConfigOperation, http.MethodGet, "/api/v1/trains/config"},
	}
	want := make(map[string]bool, len(expected))
	for _, item := range expected {
		descriptor := item.decl.Descriptor()
		resolved := trainSpec.ResolvePath(descriptor.Path)
		key := descriptor.Method + " " + resolved
		if key != item.method+" "+item.path {
			t.Errorf("operation %s declares %s, want %s %s", descriptor.ID, key, item.method, item.path)
		}
		if want[key] {
			t.Errorf("expected route %q listed twice", key)
		}
		want[key] = true
	}

	if len(ep.routes) != len(expected) {
		t.Fatalf("registered %d routes, want %d: %+v", len(ep.routes), len(expected), integrationRouteKeys(ep.routes))
	}
	seen := make(map[string]bool, len(ep.routes))
	for _, route := range ep.routes {
		key := route.method + " " + route.path
		if seen[key] {
			t.Errorf("duplicate route %q", key)
		}
		seen[key] = true
		if !want[key] {
			t.Errorf("unexpected route %q", key)
		}
		if len(route.handlers) != 1 || route.handlers[0] == nil {
			t.Errorf("route %q has %d handlers, want one non-nil handler", key, len(route.handlers))
		}
	}
	for key := range want {
		if !seen[key] {
			t.Errorf("route %q was not registered", key)
		}
	}

	watchKey := trainWatchOperation.Method + " " + trainSpec.ResolvePath(trainWatchOperation.Path)
	var watchHandler gin.HandlerFunc
	for _, route := range ep.routes {
		if route.method+" "+route.path == watchKey && len(route.handlers) == 1 {
			watchHandler = route.handlers[0]
		}
	}
	if watchHandler == nil {
		t.Fatal("watch route has no handler")
	}
	fn := runtime.FuncForPC(reflect.ValueOf(watchHandler).Pointer())
	if fn == nil || !strings.Contains(fn.Name(), "newWatchHandler") {
		name := ""
		if fn != nil {
			name = fn.Name()
		}
		t.Errorf("watch route handler = %q, want the raw newWatchHandler raw gin handler", name)
	}
}

func integrationRouteKeys(routes []integrationRoute) []string {
	keys := make([]string, len(routes))
	for i, route := range routes {
		keys[i] = route.method + " " + route.path
	}
	return keys
}

// TestRoutesModuleInitRegistersRoutes checks Module().Init resolves the api
// endpoint and binds routes through the router capability.
func TestRoutesModuleInitRegistersRoutes(t *testing.T) {
	ctx := context.Background()
	mod := Module()

	t.Run("registers through api endpoint", func(t *testing.T) {
		ep := &integrationRecordingEndpoint{}
		reg := integrationRouterRegistry(integrationRecordingRouter{
			endpoints: map[string]speedhttp.Endpoint{"api": ep},
		})
		if err := mod.Init(ctx, reg, &Service{}); err != nil {
			t.Fatalf("Init() error = %v", err)
		}
		if len(ep.routes) != 12 {
			t.Errorf("Init() registered %d routes, want 12: %v", len(ep.routes), integrationRouteKeys(ep.routes))
		}
	})

	t.Run("nil instance is tolerated", func(t *testing.T) {
		if err := mod.Init(ctx, core.New(), nil); err != nil {
			t.Errorf("Init(nil instance) error = %v, want nil", err)
		}
	})

	t.Run("missing router capability", func(t *testing.T) {
		err := mod.Init(ctx, core.New(), &Service{})
		if !errors.Is(err, core.ErrMissingProvider) {
			t.Errorf("Init() without router error = %v, want ErrMissingProvider", err)
		}
	})

	t.Run("unknown endpoint", func(t *testing.T) {
		reg := integrationRouterRegistry(integrationRecordingRouter{
			endpoints: map[string]speedhttp.Endpoint{},
		})
		err := mod.Init(ctx, reg, &Service{})
		if err == nil {
			t.Fatal("Init() without api endpoint error = nil, want failure")
		}
		if !strings.Contains(err.Error(), "api") {
			t.Errorf("Init() error = %v, want mention of the api endpoint", err)
		}
	})
}

func integrationServiceStarted(service *Service) bool {
	service.mu.Lock()
	defer service.mu.Unlock()
	return service.started
}

// TestRoutesModuleStartStop drives Module().Start and Module().Stop against a
// real Service and checks the service lifecycle state changes.
func TestRoutesModuleStartStop(t *testing.T) {
	cfg := supportTestConfig()
	gh := newFakeGitHub()
	clk := newTestClock(supportTestTime)
	db := newStoreTestDB(t)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: t.TempDir(),
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("creating service: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mod := Module()

	if err := mod.Start(ctx, core.New(), svc); err != nil {
		t.Fatalf("Module().Start() error = %v", err)
	}
	if !integrationServiceStarted(svc) {
		t.Fatal("service is not started after Module().Start()")
	}
	row, found, err := svc.store.targetByKey(db, svc.repoKey(), cfg.DefaultTarget)
	if err != nil || !found {
		t.Fatalf("default target after Start: found=%v err=%v", found, err)
	}
	if row.Target != cfg.DefaultTarget {
		t.Errorf("default target row = %+v, want target %q", row, cfg.DefaultTarget)
	}
	if err := mod.Start(ctx, core.New(), svc); err != nil {
		t.Errorf("second Module().Start() error = %v", err)
	}

	if err := mod.Stop(ctx, core.New(), svc); err != nil {
		t.Fatalf("Module().Stop() error = %v", err)
	}
	if integrationServiceStarted(svc) {
		t.Error("service is still started after Module().Stop()")
	}
	if actors := svc.actorsSnapshot(); len(actors) != 0 {
		t.Errorf("actors after Stop = %d, want 0", len(actors))
	}
	if err := mod.Close(ctx, core.New(), svc); err != nil {
		t.Errorf("Module().Close() error = %v", err)
	}
}

type integrationLogCapture struct {
	mu        sync.Mutex
	addresses map[string]string
}

func newIntegrationLogCapture() *integrationLogCapture {
	return &integrationLogCapture{addresses: make(map[string]string)}
}

func (c *integrationLogCapture) Enabled(context.Context, slog.Level) bool { return true }

func (c *integrationLogCapture) Handle(_ context.Context, record slog.Record) error {
	if record.Message != "an HTTP listener is listening" {
		return nil
	}
	var listener, address string
	record.Attrs(func(attr slog.Attr) bool {
		switch attr.Key {
		case "listener":
			listener = attr.Value.String()
		case "address":
			address = attr.Value.String()
		}
		return true
	})
	if listener != "" && address != "" {
		c.mu.Lock()
		c.addresses[listener] = address
		c.mu.Unlock()
	}
	return nil
}

func (c *integrationLogCapture) WithAttrs([]slog.Attr) slog.Handler { return c }

func (c *integrationLogCapture) WithGroup(string) slog.Handler { return c }

func (c *integrationLogCapture) address(listener string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.addresses[listener]
}

type integrationRedaction struct{}

func (integrationRedaction) AddKeys(...string) {}

func (integrationRedaction) AddPattern(string, speedlog.Matcher) {}

type integrationLogger struct {
	logger *slog.Logger
}

func (l integrationLogger) Named(string) *slog.Logger { return l.logger }

func (l integrationLogger) Redaction() speedlog.Redaction { return integrationRedaction{} }

func integrationLogModule(capture *integrationLogCapture) core.Module {
	return core.Module{
		Name: integrationLogModuleName,
		Provides: []core.Provision{
			{Token: (*speedlog.Logger)(nil)},
		},
		New: func(context.Context, *core.Registry) (any, error) {
			return integrationLogger{logger: slog.New(capture)}, nil
		},
	}
}

type integrationDatabase struct {
	handle *gorm.DB
}

func (d *integrationDatabase) DB() *gorm.DB { return d.handle }

func (d *integrationDatabase) Dialect() speeddb.Dialect { return speeddb.SQLite }

func (d *integrationDatabase) BlindIndex(plaintext string) string { return plaintext }

func (d *integrationDatabase) Open(context.Context, string) (*gorm.DB, error) {
	return nil, errors.New("integration database cannot open another handle")
}

func integrationDBModule(handle *gorm.DB) core.Module {
	return core.Module{
		Name: integrationDBModuleName,
		Provides: []core.Provision{
			{Token: (*speeddb.Database)(nil)},
		},
		New: func(context.Context, *core.Registry) (any, error) {
			return &integrationDatabase{handle: handle}, nil
		},
	}
}

var integrationDurationType = reflect.TypeOf(time.Duration(0))

type integrationReader struct {
	root map[string]any
}

func (r integrationReader) Decode(path string, target any) error {
	value, ok := integrationConfigAt(r.root, path)
	if !ok {
		return nil
	}
	ptr := reflect.ValueOf(target)
	if ptr.Kind() != reflect.Pointer || ptr.IsNil() {
		return fmt.Errorf("integration config reader: target must be a non-nil pointer, got %T", target)
	}
	return integrationSetConfigValue(ptr.Elem(), value)
}

func integrationConfigAt(root map[string]any, path string) (any, bool) {
	var current any = root
	for _, segment := range strings.Split(path, ".") {
		if segment == "" {
			continue
		}
		table, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		value, exists := table[segment]
		if !exists {
			return nil, false
		}
		current = value
	}
	return current, true
}

func integrationSetConfigValue(dst reflect.Value, src any) error {
	if !dst.CanSet() {
		return fmt.Errorf("integration config reader: cannot set %s", dst.Type())
	}
	if src == nil {
		return nil
	}
	if dst.Kind() == reflect.Pointer {
		elem := reflect.New(dst.Type().Elem())
		if err := integrationSetConfigValue(elem.Elem(), src); err != nil {
			return err
		}
		dst.Set(elem)
		return nil
	}
	if dst.Kind() == reflect.Interface {
		value := reflect.ValueOf(src)
		if value.Type().AssignableTo(dst.Type()) {
			dst.Set(value)
			return nil
		}
		return fmt.Errorf("integration config reader: %T does not assign to %s", src, dst.Type())
	}
	if dst.Type() == integrationDurationType {
		text, ok := src.(string)
		if !ok {
			return fmt.Errorf("integration config reader: duration must be a string, got %T", src)
		}
		parsed, err := time.ParseDuration(text)
		if err != nil {
			return fmt.Errorf("integration config reader: parsing duration %q: %w", text, err)
		}
		dst.SetInt(int64(parsed))
		return nil
	}
	switch dst.Kind() {
	case reflect.Struct:
		fields, ok := src.(map[string]any)
		if !ok {
			return fmt.Errorf("integration config reader: %s needs a map, got %T", dst.Type(), src)
		}
		used := make(map[string]bool, len(fields))
		for i := 0; i < dst.NumField(); i++ {
			field := dst.Type().Field(i)
			if field.PkgPath != "" {
				continue
			}
			tag := field.Tag.Get("config")
			parts := strings.Split(tag, ",")
			key := parts[0]
			if key == "-" {
				continue
			}
			remain := false
			for _, part := range parts[1:] {
				if part == "remain" {
					remain = true
				}
			}
			if remain {
				rest := make(map[string]any)
				for name, value := range fields {
					if !used[name] {
						rest[name] = value
					}
				}
				if err := integrationSetConfigValue(dst.Field(i), rest); err != nil {
					return err
				}
				continue
			}
			if key == "" {
				continue
			}
			value, exists := fields[key]
			if !exists {
				continue
			}
			used[key] = true
			if err := integrationSetConfigValue(dst.Field(i), value); err != nil {
				return fmt.Errorf("integration config reader: field %s: %w", field.Name, err)
			}
		}
		return nil
	case reflect.Map:
		fields, ok := src.(map[string]any)
		if !ok {
			return fmt.Errorf("integration config reader: %s needs a map, got %T", dst.Type(), src)
		}
		if dst.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("integration config reader: unsupported map key type %s", dst.Type().Key())
		}
		if dst.IsNil() {
			dst.Set(reflect.MakeMap(dst.Type()))
		}
		for name, value := range fields {
			elem := reflect.New(dst.Type().Elem()).Elem()
			if err := integrationSetConfigValue(elem, value); err != nil {
				return err
			}
			dst.SetMapIndex(reflect.ValueOf(name).Convert(dst.Type().Key()), elem)
		}
		return nil
	case reflect.Slice:
		items, ok := src.([]any)
		if !ok {
			return fmt.Errorf("integration config reader: %s needs a slice, got %T", dst.Type(), src)
		}
		slice := reflect.MakeSlice(dst.Type(), len(items), len(items))
		for i, item := range items {
			if err := integrationSetConfigValue(slice.Index(i), item); err != nil {
				return err
			}
		}
		dst.Set(slice)
		return nil
	case reflect.String:
		text, ok := src.(string)
		if !ok {
			return fmt.Errorf("integration config reader: %s needs a string, got %T", dst.Type(), src)
		}
		dst.SetString(text)
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		switch number := src.(type) {
		case int:
			dst.SetInt(int64(number))
		case int64:
			dst.SetInt(number)
		case float64:
			dst.SetInt(int64(number))
		default:
			return fmt.Errorf("integration config reader: %s needs a number, got %T", dst.Type(), src)
		}
		return nil
	case reflect.Bool:
		flag, ok := src.(bool)
		if !ok {
			return fmt.Errorf("integration config reader: %s needs a bool, got %T", dst.Type(), src)
		}
		dst.SetBool(flag)
		return nil
	default:
		return fmt.Errorf("integration config reader: unsupported target type %s", dst.Type())
	}
}

type integrationReady struct {
	dispatcher speedhttp.Dispatcher
}

type integrationHarness struct {
	t          *testing.T
	svc        *Service
	db         *gorm.DB
	gh         *fakeGitHub
	clk        *testClock
	cfg        Config
	dispatcher speedhttp.Dispatcher
	address    string
	capture    *integrationLogCapture
	cancel     context.CancelFunc
	driveDone  chan error
	stopped    bool
}

func newIntegrationHarness(t *testing.T, cfg Config, gh *fakeGitHub, clk *testClock, repoRoot string) *integrationHarness {
	t.Helper()
	if gh == nil {
		gh = newFakeGitHub()
	}
	if clk == nil {
		clk = newTestClock(supportTestTime)
	}
	if repoRoot == "" {
		repoRoot = t.TempDir()
	}
	db := newStoreTestDB(t)
	svc, err := New(Options{
		Config:   cfg,
		RepoRoot: repoRoot,
		DB:       db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:    clk,
		GitHub:   gh,
	})
	if err != nil {
		t.Fatalf("creating integration service: %v", err)
	}

	capture := newIntegrationLogCapture()
	reader := integrationReader{root: integrationHTTPConfigValues()}
	reg := core.New()
	reg.Register(config.Module())
	reg.Supply(reader, config.ModuleName)
	reg.Register(integrationLogModule(capture))
	reg.Register(problem.Module())
	reg.Register(speedhttp.Module())
	reg.Register(integrationDBModule(db))
	reg.Register(Module())
	reg.Supply(svc, ModuleName)

	participants := []string{
		config.ModuleName,
		integrationLogModuleName,
		problem.ModuleName,
		speedhttp.ModuleName,
		integrationDBModuleName,
		ModuleName,
	}
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan integrationReady, 1)
	done := make(chan error, 1)
	go func() {
		done <- reg.Drive(ctx, core.Drive{
			Depth:        core.StageServe,
			Participants: participants,
			Action: func(ctx context.Context, reg *core.Registry) error {
				dispatcher, err := core.Resolve[speedhttp.Dispatcher](reg)
				if err != nil {
					return err
				}
				ready <- integrationReady{dispatcher: dispatcher}
				<-ctx.Done()
				return nil
			},
		})
	}()

	var startup integrationReady
	select {
	case startup = <-ready:
	case err := <-done:
		cancel()
		if err == nil {
			t.Fatal("integration registry ended before serving")
		}
		t.Fatalf("driving integration registry: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		t.Fatal("timed out starting integration registry")
	}

	address := capture.address("loopback")
	if address == "" {
		cancel()
		t.Fatal("integration HTTP listener address was not logged")
	}
	h := &integrationHarness{
		t:          t,
		svc:        svc,
		db:         db,
		gh:         gh,
		clk:        clk,
		cfg:        cfg,
		dispatcher: startup.dispatcher,
		address:    address,
		capture:    capture,
		cancel:     cancel,
		driveDone:  done,
	}
	t.Cleanup(h.stop)
	return h
}

func integrationHTTPConfigValues() map[string]any {
	return map[string]any{
		"http": map[string]any{
			"listeners": map[string]any{
				"loopback": map[string]any{
					"address":       "127.0.0.1:0",
					"drain-timeout": "5s",
				},
			},
			"endpoints": map[string]any{
				"api": map[string]any{"listener": "loopback"},
			},
		},
	}
}

func (h *integrationHarness) stop() {
	if h == nil || h.stopped {
		return
	}
	h.stopped = true
	h.cancel()
	select {
	case err := <-h.driveDone:
		if err != nil {
			h.t.Errorf("stopping integration registry: %v", err)
		}
	case <-time.After(5 * time.Second):
		h.t.Errorf("timed out waiting for integration registry shutdown")
	}
}

type integrationHTTPResult struct {
	status int
	header http.Header
	body   []byte
}

func (h *integrationHarness) request(t *testing.T, method, path string, body []byte, contentType string) integrationHTTPResult {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := httptest.NewRequest(method, path, reader).WithContext(ctx)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	if err := h.dispatcher.Dispatch(ctx, trainSpec.Endpoint, rec, req); err != nil {
		t.Fatalf("dispatching %s %s: %v", method, path, err)
	}
	res := rec.Result()
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("reading %s %s response: %v", method, path, err)
	}
	return integrationHTTPResult{status: res.StatusCode, header: res.Header.Clone(), body: data}
}

func (h *integrationHarness) get(t *testing.T, path string) integrationHTTPResult {
	return h.request(t, http.MethodGet, path, nil, "")
}

func (h *integrationHarness) postJSON(t *testing.T, path string, value any) integrationHTTPResult {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encoding request body for %s: %v", path, err)
	}
	return h.request(t, http.MethodPost, path, data, "application/json")
}

func (r integrationHTTPResult) expectStatus(t *testing.T, want int) {
	t.Helper()
	if r.status != want {
		t.Fatalf("HTTP status = %d, want %d; body=%s", r.status, want, r.body)
	}
}

func (r integrationHTTPResult) decodeJSON(t *testing.T, target any) {
	t.Helper()
	if ct := r.header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json; body=%s", ct, r.body)
	}
	if err := json.Unmarshal(r.body, target); err != nil {
		t.Fatalf("decoding response body %s: %v", r.body, err)
	}
}

func (r integrationHTTPResult) decodeObject(t *testing.T) map[string]any {
	t.Helper()
	var object map[string]any
	if err := json.Unmarshal(r.body, &object); err != nil {
		t.Fatalf("decoding response object %s: %v", r.body, err)
	}
	return object
}

func (r integrationHTTPResult) problem(t *testing.T) map[string]any {
	t.Helper()
	if ct := r.header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("problem Content-Type = %q, want application/problem+json; body=%s", ct, r.body)
	}
	var document map[string]any
	if err := json.Unmarshal(r.body, &document); err != nil {
		t.Fatalf("decoding problem document %s: %v", r.body, err)
	}
	status, ok := document["status"].(float64)
	if !ok || int(status) != r.status {
		t.Errorf("problem status field = %#v, want %d; body=%s", document["status"], r.status, r.body)
	}
	return document
}

func integrationProblemString(t *testing.T, doc map[string]any, key, want string) {
	t.Helper()
	got, ok := doc[key].(string)
	if !ok || got != want {
		t.Errorf("problem field %q = %#v, want %q; doc=%v", key, doc[key], want, doc)
	}
}

func integrationProblemNumber(t *testing.T, doc map[string]any, key string, want float64) {
	t.Helper()
	got, ok := doc[key].(float64)
	if !ok || got != want {
		t.Errorf("problem field %q = %#v, want %v; doc=%v", key, doc[key], want, doc)
	}
}

func integrationProblemStrings(t *testing.T, doc map[string]any, key string, want []string) {
	t.Helper()
	items, ok := doc[key].([]any)
	if !ok {
		t.Errorf("problem field %q = %#v, want array %v", key, doc[key], want)
		return
	}
	got := make([]string, len(items))
	for i, item := range items {
		text, ok := item.(string)
		if !ok {
			t.Errorf("problem field %q item %d = %#v, want string", key, i, item)
			return
		}
		got[i] = text
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("problem field %q = %v, want %v", key, got, want)
	}
}

type integrationWatchStream struct {
	t         *testing.T
	cancel    context.CancelFunc
	resp      *http.Response
	reader    *bufio.Reader
	transport *http.Transport
	closed    bool
}

func (h *integrationHarness) openWatch(t *testing.T, pathTarget string) *integrationWatchStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	watchPath := strings.Replace(trainSpec.ResolvePath(trainWatchOperation.Path), ":target", pathTarget, 1)
	url := "http://" + h.address + watchPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		cancel()
		t.Fatalf("building watch request: %v", err)
	}
	transport := &http.Transport{DisableCompression: true}
	client := &http.Client{Transport: transport}
	type responseResult struct {
		resp *http.Response
		err  error
	}
	results := make(chan responseResult, 1)
	go func() {
		resp, err := client.Do(req)
		results <- responseResult{resp: resp, err: err}
	}()
	var result responseResult
	select {
	case result = <-results:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out opening watch stream")
	}
	if result.err != nil {
		cancel()
		transport.CloseIdleConnections()
		t.Fatalf("opening watch stream: %v", result.err)
	}
	if result.resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(result.resp.Body)
		_ = result.resp.Body.Close()
		cancel()
		transport.CloseIdleConnections()
		t.Fatalf("watch HTTP status = %d, want 200; body=%s", result.resp.StatusCode, body)
	}
	stream := &integrationWatchStream{
		t:         t,
		cancel:    cancel,
		resp:      result.resp,
		reader:    bufio.NewReader(result.resp.Body),
		transport: transport,
	}
	t.Cleanup(stream.close)
	return stream
}

func (w *integrationWatchStream) readMessageFrame(t *testing.T) watchFrame {
	t.Helper()
	type frameResult struct {
		frame watchFrame
		err   error
	}
	results := make(chan frameResult, 1)
	go func() {
		frame, err := readWatchFrame(w.reader)
		results <- frameResult{frame: frame, err: err}
	}()
	select {
	case result := <-results:
		if result.err != nil {
			t.Fatalf("reading watch frame: %v", result.err)
		}
		if result.frame.Event != watchEventName {
			t.Fatalf("watch frame event = %q, want %q", result.frame.Event, watchEventName)
		}
		return result.frame
	case <-time.After(3 * time.Second):
		t.Fatal("timed out reading watch frame")
		return watchFrame{}
	}
}

func (w *integrationWatchStream) close() {
	if w == nil || w.closed {
		return
	}
	w.closed = true
	w.cancel()
	if w.resp != nil && w.resp.Body != nil {
		_ = w.resp.Body.Close()
	}
	if w.transport != nil {
		w.transport.CloseIdleConnections()
	}
}

// TestIntegrationSubmitAcceptedAt checks HTTP submit responses carry accepted_at matching train.status for normal, urgent and idempotent submissions.
func TestIntegrationSubmitAcceptedAt(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	head1 := fixture.CommitBranch(fixture.base, "train/main/1", "seg1")
	urgentHead := fixture.CommitBranch(fixture.base, "train/main/urgent", "urgent")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/1", head1)
	gh.setBranch("train/main/urgent", urgentHead)
	cfg := supportTestConfig()
	cfg.PollInterval = time.Hour
	clk := newTestClock(time.Date(2026, 12, 14, 9, 0, 0, 123456789, time.UTC))
	h := newIntegrationHarness(t, cfg, gh, clk, project)
	h.get(t, "/api/v1/trains/main/status").expectStatus(t, http.StatusOK)

	normalRequest := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/1",
		Head:        head1,
		Base:        fixture.base,
		RequestedBy: "dev",
	}
	wantNormal := clk.Now().Format(time.RFC3339Nano)
	normalHTTP := h.postJSON(t, "/api/v1/trains/submit", normalRequest)
	normalHTTP.expectStatus(t, http.StatusOK)
	if keys := submitRawJSONKeys(t, normalHTTP.body); !slices.Equal(keys, submitResponseFieldOrder()) {
		t.Errorf("normal submit response keys = %v, want %v", keys, submitResponseFieldOrder())
	}
	normalRaw, normalText := submitRawAcceptedAt(t, normalHTTP.body)
	if normalText != wantNormal {
		t.Errorf("normal submit accepted_at = %q, want %q", normalText, wantNormal)
	}
	var normalResponse SubmitResponse
	normalHTTP.decodeJSON(t, &normalResponse)
	normalStatus := h.get(t, "/api/v1/trains/main/status")
	normalStatus.expectStatus(t, http.StatusOK)
	if statusRaw := statusRawSegmentAcceptedAt(t, normalStatus.body, normalResponse.SegmentID); !bytes.Equal(normalRaw, statusRaw) {
		t.Errorf("normal submit accepted_at = %s, status accepted_at = %s, want byte-for-byte equal", normalRaw, statusRaw)
	}

	clk.Advance(5 * time.Minute)
	normalReplayHTTP := h.postJSON(t, "/api/v1/trains/submit", normalRequest)
	normalReplayHTTP.expectStatus(t, http.StatusOK)
	if keys := submitRawJSONKeys(t, normalReplayHTTP.body); !slices.Equal(keys, submitResponseFieldOrder()) {
		t.Errorf("idempotent normal response keys = %v, want %v", keys, submitResponseFieldOrder())
	}
	normalReplayRaw, normalReplayText := submitRawAcceptedAt(t, normalReplayHTTP.body)
	if normalReplayText != normalText || !bytes.Equal(normalReplayRaw, normalRaw) {
		t.Errorf("idempotent normal accepted_at = %q (%s), want original %q (%s)", normalReplayText, normalReplayRaw, normalText, normalRaw)
	}

	clk.Advance(time.Minute)
	urgentRequest := SubmitRequest{
		Target:      "main",
		Branch:      "train/main/urgent",
		Head:        urgentHead,
		Base:        fixture.base,
		RequestedBy: "alice",
		Mode:        "urgent",
		Reason:      "hotfix must land first",
	}
	wantUrgent := clk.Now().Format(time.RFC3339Nano)
	urgentHTTP := h.postJSON(t, "/api/v1/trains/submit", urgentRequest)
	urgentHTTP.expectStatus(t, http.StatusOK)
	if keys := submitRawJSONKeys(t, urgentHTTP.body); !slices.Equal(keys, submitResponseFieldOrder()) {
		t.Errorf("urgent submit response keys = %v, want %v", keys, submitResponseFieldOrder())
	}
	urgentRaw, urgentText := submitRawAcceptedAt(t, urgentHTTP.body)
	if urgentText != wantUrgent {
		t.Errorf("urgent submit accepted_at = %q, want %q", urgentText, wantUrgent)
	}
	var urgentResponse SubmitResponse
	urgentHTTP.decodeJSON(t, &urgentResponse)
	urgentStatus := h.get(t, "/api/v1/trains/main/status")
	urgentStatus.expectStatus(t, http.StatusOK)
	if statusRaw := statusRawSegmentAcceptedAt(t, urgentStatus.body, urgentResponse.SegmentID); !bytes.Equal(urgentRaw, statusRaw) {
		t.Errorf("urgent submit accepted_at = %s, status accepted_at = %s, want byte-for-byte equal", urgentRaw, statusRaw)
	}

	clk.Advance(time.Minute)
	urgentReplayHTTP := h.postJSON(t, "/api/v1/trains/submit", urgentRequest)
	urgentReplayHTTP.expectStatus(t, http.StatusOK)
	if keys := submitRawJSONKeys(t, urgentReplayHTTP.body); !slices.Equal(keys, submitResponseFieldOrder()) {
		t.Errorf("idempotent urgent response keys = %v, want %v", keys, submitResponseFieldOrder())
	}
	urgentReplayRaw, urgentReplayText := submitRawAcceptedAt(t, urgentReplayHTTP.body)
	if urgentReplayText != urgentText || !bytes.Equal(urgentReplayRaw, urgentRaw) {
		t.Errorf("idempotent urgent accepted_at = %q (%s), want original %q (%s)", urgentReplayText, urgentReplayRaw, urgentText, urgentRaw)
	}
}

// TestIntegrationFullFlow exercises submit, status, events, watch, cancel,
// pause, resume and config through the real HTTP routes, an injected clock,
// a fake GitHub client and a temporary git repository.
func TestIntegrationFullFlow(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	head1 := fixture.CommitBranch(fixture.base, "train/main/1", "seg1")
	head2 := fixture.CommitBranch(head1, "train/main/2", "seg2")
	project := fixture.CloneProject()

	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("train/main/1", head1)
	gh.setBranch("train/main/2", head2)
	cfg := supportTestConfig()
	cfg.PollInterval = time.Hour
	clk := newTestClock(supportTestTime)
	h := newIntegrationHarness(t, cfg, gh, clk, project)

	if !integrationServiceStarted(h.svc) {
		t.Fatal("service was not started through the module lifecycle")
	}
	row, found, err := h.svc.store.targetByKey(h.db, h.svc.repoKey(), "main")
	if err != nil || !found {
		t.Fatalf("default target row after Start: found=%v err=%v", found, err)
	}
	if row.Target != "main" {
		t.Fatalf("default target row target = %q, want main", row.Target)
	}

	configHTTP := h.get(t, "/api/v1/trains/config")
	configHTTP.expectStatus(t, http.StatusOK)
	var configOut ConfigResponse
	configHTTP.decodeJSON(t, &configOut)
	if configOut.DefaultTarget != "main" || configOut.MaxTargets != 64 || configOut.TrainCapacity != 8 {
		t.Errorf("config response = %+v", configOut)
	}
	if !reflect.DeepEqual(configOut.AllowedTargets, []string{"main", "integ/*"}) {
		t.Errorf("config allowed_targets = %#v", configOut.AllowedTargets)
	}
	wantTargets := []TargetConfig{{Name: "main", Source: "configured"}}
	if !reflect.DeepEqual(configOut.Targets, wantTargets) {
		t.Errorf("config targets = %+v, want %+v", configOut.Targets, wantTargets)
	}
	if configOut.PollInterval != "1h" || configOut.FailureTimeout != "30m" ||
		configOut.HistoryRetention != "90d" || configOut.EventRetention != "90d" ||
		configOut.CleanupInterval != "1h" || configOut.MaxConcurrentJobs != nil ||
		configOut.SelfHostedLabels == nil || len(configOut.SelfHostedLabels) != 0 {
		t.Errorf("config response fields = %+v", configOut)
	}
	if calls := gh.branchHeadCalls(); len(calls) != 0 {
		t.Errorf("config performed GitHub calls: %v", calls)
	}

	statusHTTP := h.get(t, "/api/v1/trains/main/status")
	statusHTTP.expectStatus(t, http.StatusOK)
	var statusOut StatusResponse
	statusHTTP.decodeJSON(t, &statusOut)
	if statusOut.Target != "main" || statusOut.TargetHead != fixture.base || statusOut.NextBase != fixture.base {
		t.Errorf("initial status = %+v", statusOut)
	}
	if len(statusOut.Segments) != 0 || statusOut.Broken != nil || statusOut.Paused.Paused || statusOut.Cursor != 0 {
		t.Errorf("initial status state = %+v", statusOut)
	}
	if !statusOut.ObservedAt.Equal(supportTestTime) {
		t.Errorf("initial observed_at = %v, want %v", statusOut.ObservedAt, supportTestTime)
	}
	if hosted, ok := statusOut.Resources["hosted"]; !ok {
		t.Errorf("initial resources = %+v, want hosted pool", statusOut.Resources)
	} else if hosted.MaxConcurrentJobs != nil || hosted.Available != nil || hosted.InProgress == nil || *hosted.InProgress != 0 {
		t.Errorf("initial hosted resources = %+v", hosted)
	}
	rawStatus := statusHTTP.decodeObject(t)
	if paused, ok := rawStatus["paused"].(bool); !ok || paused {
		t.Errorf("status JSON paused = %#v, want false", rawStatus["paused"])
	}
	if rawStatus["broken"] != nil {
		t.Errorf("status JSON broken = %#v, want null", rawStatus["broken"])
	}
	if segments, ok := rawStatus["segments"].([]any); !ok || len(segments) != 0 {
		t.Errorf("status JSON segments = %#v, want []", rawStatus["segments"])
	}
	if gh.branchHeadCallCount("main") != 1 {
		t.Errorf("initial status BranchHead(main) calls = %d, want 1", gh.branchHeadCallCount("main"))
	}
	secondStatus := h.get(t, "/api/v1/trains/main/status")
	secondStatus.expectStatus(t, http.StatusOK)
	if gh.branchHeadCallCount("main") != 1 {
		t.Errorf("valid target status called BranchHead(main) %d times, want 1", gh.branchHeadCallCount("main"))
	}

	emptyEventsHTTP := h.get(t, "/api/v1/trains/main/events")
	emptyEventsHTTP.expectStatus(t, http.StatusOK)
	var emptyEvents EventsResponse
	emptyEventsHTTP.decodeJSON(t, &emptyEvents)
	if emptyEvents.Events == nil || len(emptyEvents.Events) != 0 || emptyEvents.NextCursor != 0 || emptyEvents.HasMore {
		t.Errorf("initial events = %+v, want empty at cursor 0", emptyEvents)
	}
	if !strings.Contains(string(emptyEventsHTTP.body), `"events":[]`) {
		t.Errorf("initial events JSON = %s, want an empty events array", emptyEventsHTTP.body)
	}

	submit1HTTP := h.postJSON(t, "/api/v1/trains/submit", SubmitRequest{
		Target:      "main",
		Branch:      "train/main/1",
		Head:        head1,
		Base:        fixture.base,
		Tag:         "t1",
		RequestedBy: "dev",
	})
	submit1HTTP.expectStatus(t, http.StatusOK)
	var submit1 SubmitResponse
	submit1HTTP.decodeJSON(t, &submit1)
	if submit1.SegmentID != 1 || submit1.State != "accepted" || submit1.Position != 1 || submit1.Cursor != 1 {
		t.Errorf("submit1 response = %+v", submit1)
	}
	if submit1.VoidedSegments == nil || len(submit1.VoidedSegments) != 0 {
		t.Errorf("submit1 voided_segments = %#v, want empty slice", submit1.VoidedSegments)
	}
	startCursor := submit1.Cursor

	waitCtx, waitCancel := context.WithTimeout(context.Background(), submitScheduleHangTimeout)
	if err := h.svc.WaitIdle(waitCtx); err != nil {
		waitCancel()
		t.Fatalf("WaitIdle after submit1: %v", err)
	}
	waitCancel()

	afterSubmitHTTP := h.get(t, "/api/v1/trains/main/status")
	afterSubmitHTTP.expectStatus(t, http.StatusOK)
	var afterSubmit StatusResponse
	afterSubmitHTTP.decodeJSON(t, &afterSubmit)
	if afterSubmit.TargetHead != fixture.base || afterSubmit.NextBase != head1 || afterSubmit.Cursor != startCursor {
		t.Errorf("status after submit1 = %+v", afterSubmit)
	}
	if len(afterSubmit.Segments) != 1 {
		t.Fatalf("status after submit1 has %d segments, want 1", len(afterSubmit.Segments))
	}
	seg1 := afterSubmit.Segments[0]
	if seg1.SegmentID != 1 || seg1.Kind != "segment" || seg1.Branch != "train/main/1" ||
		seg1.Base != fixture.base || seg1.Head != head1 || seg1.State != "checking" ||
		seg1.Tag != "t1" || seg1.RequestedBy != "dev" || seg1.CheckPR == nil || *seg1.CheckPR <= 0 ||
		seg1.Failure != nil || seg1.BlockedBy != "waiting_for_check" || !seg1.AcceptedAt.Equal(supportTestTime) {
		t.Errorf("segment after submit1 = %+v", seg1)
	}

	watch := h.openWatch(t, "main")
	if ct := watch.resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("watch Content-Type = %q, want text/event-stream", ct)
	}
	if cc := watch.resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Errorf("watch Cache-Control = %q, want no-store", cc)
	}
	ready := decodeWatchReady(t, watch.readMessageFrame(t))
	if ready.Type != "ready" || ready.Target != "main" || ready.Cursor != startCursor || !ready.ObservedAt.Equal(supportTestTime) {
		t.Errorf("watch ready = %+v, want target main cursor %d observed %v", ready, startCursor, supportTestTime)
	}

	pauseAt := supportTestTime.Add(time.Minute)
	clk.Advance(time.Minute)
	pauseHTTP := h.postJSON(t, "/api/v1/trains/main/pause", map[string]any{
		"reason":       "maintenance",
		"requested_by": "ops",
	})
	pauseHTTP.expectStatus(t, http.StatusOK)
	var pauseOut PauseResponse
	pauseHTTP.decodeJSON(t, &pauseOut)
	if pauseOut.State != "paused" || !pauseOut.Since.Equal(pauseAt) || pauseOut.Reason != "maintenance" {
		t.Errorf("pause response = %+v", pauseOut)
	}
	pauseEvent := decodeWatchEvent(t, watch.readMessageFrame(t))
	if pauseEvent.ID != startCursor+1 || pauseEvent.Type != "target_paused" || pauseEvent.Target != "main" ||
		!pauseEvent.At.Equal(pauseAt) || !pauseEvent.Since.Equal(pauseAt) || pauseEvent.Reason != "maintenance" ||
		pauseEvent.RequestedBy != "ops" || pauseEvent.SchemaVersion != storeEventSchemaVersion {
		t.Errorf("target_paused event = %+v", pauseEvent)
	}

	pausedStatusHTTP := h.get(t, "/api/v1/trains/main/status")
	pausedStatusHTTP.expectStatus(t, http.StatusOK)
	var pausedStatus StatusResponse
	pausedStatusHTTP.decodeJSON(t, &pausedStatus)
	if !pausedStatus.Paused.Paused || !pausedStatus.Paused.Since.Equal(pauseAt) || pausedStatus.Paused.Reason != "maintenance" {
		t.Errorf("paused status = %+v", pausedStatus.Paused)
	}
	if !pausedStatus.ObservedAt.Equal(supportTestTime) {
		t.Errorf("pause changed observed_at to %v", pausedStatus.ObservedAt)
	}

	resumeAt := pauseAt.Add(time.Minute)
	clk.Advance(time.Minute)
	resumeHTTP := h.postJSON(t, "/api/v1/trains/main/resume", map[string]any{
		"reason":       "done",
		"requested_by": "ops",
	})
	resumeHTTP.expectStatus(t, http.StatusOK)
	var resumeOut ResumeResponse
	resumeHTTP.decodeJSON(t, &resumeOut)
	if resumeOut.State != "running" {
		t.Errorf("resume response = %+v, want running", resumeOut)
	}
	resumeEvent := decodeWatchEvent(t, watch.readMessageFrame(t))
	if resumeEvent.ID != startCursor+2 || resumeEvent.Type != "target_resumed" || resumeEvent.Target != "main" ||
		!resumeEvent.At.Equal(resumeAt) || !resumeEvent.Since.Equal(pauseAt) || resumeEvent.Reason != "done" ||
		resumeEvent.RequestedBy != "ops" || resumeEvent.SchemaVersion != storeEventSchemaVersion {
		t.Errorf("target_resumed event = %+v", resumeEvent)
	}
	resumedStatusHTTP := h.get(t, "/api/v1/trains/main/status")
	resumedStatusHTTP.expectStatus(t, http.StatusOK)
	var resumedStatus StatusResponse
	resumedStatusHTTP.decodeJSON(t, &resumedStatus)
	if resumedStatus.Paused.Paused || resumedStatus.Cursor != startCursor+2 || !resumedStatus.ObservedAt.Equal(supportTestTime) {
		t.Errorf("status after resume = %+v", resumedStatus)
	}

	submit2HTTP := h.postJSON(t, "/api/v1/trains/submit", SubmitRequest{
		Target:      "main",
		Branch:      "train/main/2",
		Head:        head2,
		Base:        head1,
		RequestedBy: "dev",
	})
	submit2HTTP.expectStatus(t, http.StatusOK)
	var submit2 SubmitResponse
	submit2HTTP.decodeJSON(t, &submit2)
	if submit2.SegmentID != 2 || submit2.State != "accepted" || submit2.Position != 2 || submit2.Cursor != startCursor+3 {
		t.Errorf("submit2 response = %+v", submit2)
	}
	accepted2 := decodeWatchEvent(t, watch.readMessageFrame(t))
	if accepted2.ID != startCursor+3 || accepted2.Type != "segment_accepted" || accepted2.SegmentID != 2 ||
		accepted2.Kind != "segment" || accepted2.Branch != "train/main/2" || accepted2.Base != head1 ||
		accepted2.Head != head2 || accepted2.RequestedBy != "dev" || accepted2.Target != "main" ||
		accepted2.SchemaVersion != storeEventSchemaVersion {
		t.Errorf("second segment_accepted event = %+v", accepted2)
	}
	scheduleEventually(t, submitScheduleHangTimeout, "segment 2 checking with check_pr", func() bool {
		row, found, err := h.svc.store.segmentByID(h.db, 2)
		return err == nil && found && row.State == "checking" && row.CheckPR != nil
	})

	cancelAt := resumeAt.Add(time.Minute)
	clk.Advance(time.Minute)
	cancelHTTP := h.postJSON(t, "/api/v1/trains/segments/1/cancel", map[string]any{
		"reason":       "stop",
		"requested_by": "ops",
	})
	cancelHTTP.expectStatus(t, http.StatusOK)
	var cancelOut CancelResponse
	cancelHTTP.decodeJSON(t, &cancelOut)
	if !reflect.DeepEqual(cancelOut.VoidedSegments, []int64{1, 2}) ||
		cancelOut.NextBase != fixture.base || cancelOut.Cursor != startCursor+5 {
		t.Errorf("cancel response = %+v", cancelOut)
	}
	voided1 := decodeWatchEvent(t, watch.readMessageFrame(t))
	if voided1.ID != startCursor+4 || voided1.Type != "segment_voided" || voided1.SegmentID != 1 ||
		voided1.Branch != "train/main/1" || voided1.Head != head1 || voided1.Reason != "cancelled" ||
		voided1.ReasonDetail != "stop" || voided1.By != "ops" || voided1.NextBase != fixture.base ||
		voided1.Target != "main" || !voided1.At.Equal(cancelAt) || voided1.SchemaVersion != storeEventSchemaVersion {
		t.Errorf("first segment_voided event = %+v", voided1)
	}
	voided2 := decodeWatchEvent(t, watch.readMessageFrame(t))
	if voided2.ID != startCursor+5 || voided2.Type != "segment_voided" || voided2.SegmentID != 2 ||
		voided2.Branch != "train/main/2" || voided2.Head != head2 || voided2.Reason != "superseded" ||
		voided2.ReasonDetail != "stop" || voided2.By != "ops" || voided2.NextBase != fixture.base ||
		voided2.Target != "main" || !voided2.At.Equal(cancelAt) || voided2.SchemaVersion != storeEventSchemaVersion {
		t.Errorf("second segment_voided event = %+v", voided2)
	}

	actor, ok := h.svc.actorByTarget("main")
	if !ok || actor == nil {
		t.Fatal("main actor is not running")
	}
	watch.close()
	waitForActorWatchCount(t, actor, 0)
	waitCtx, waitCancel = context.WithTimeout(context.Background(), submitScheduleHangTimeout)
	if err := h.svc.WaitIdle(waitCtx); err != nil {
		waitCancel()
		t.Fatalf("WaitIdle after watch close: %v", err)
	}
	waitCancel()

	eventsHTTP := h.get(t, "/api/v1/trains/main/events?since=0")
	eventsHTTP.expectStatus(t, http.StatusOK)
	var eventsOut EventsResponse
	eventsHTTP.decodeJSON(t, &eventsOut)
	if len(eventsOut.Events) != 6 || eventsOut.NextCursor != startCursor+5 || eventsOut.HasMore {
		t.Fatalf("final events page = %+v, want 6 events at cursor %d", eventsOut, startCursor+5)
	}
	wantTypes := []string{"segment_accepted", "target_paused", "target_resumed", "segment_accepted", "segment_voided", "segment_voided"}
	for i, event := range eventsOut.Events {
		if event.ID != startCursor+int64(i) || event.Type != wantTypes[i] ||
			event.Target != "main" || event.SchemaVersion != storeEventSchemaVersion {
			t.Errorf("event[%d] = %+v, want id %d type %s", i, event, startCursor+int64(i), wantTypes[i])
		}
	}
	if eventsOut.Events[0].SegmentID != 1 || eventsOut.Events[0].Branch != "train/main/1" ||
		eventsOut.Events[0].Base != fixture.base || eventsOut.Events[0].Head != head1 ||
		eventsOut.Events[0].Tag != "t1" || eventsOut.Events[0].RequestedBy != "dev" {
		t.Errorf("first event payload = %+v", eventsOut.Events[0])
	}
	if !eventsOut.Events[1].Since.Equal(pauseAt) || eventsOut.Events[1].Reason != "maintenance" {
		t.Errorf("paused event payload = %+v", eventsOut.Events[1])
	}
	if !eventsOut.Events[2].Since.Equal(pauseAt) || !eventsOut.Events[2].At.Equal(resumeAt) || eventsOut.Events[2].Reason != "done" {
		t.Errorf("resumed event payload = %+v", eventsOut.Events[2])
	}
	if !reflect.DeepEqual(eventsOut.Events[1:], []Event{pauseEvent, resumeEvent, accepted2, voided1, voided2}) {
		t.Errorf("events API objects differ from watch frames:\napi=%+v\nwatch=%+v",
			eventsOut.Events[1:], []Event{pauseEvent, resumeEvent, accepted2, voided1, voided2})
	}

	finalStatusHTTP := h.get(t, "/api/v1/trains/main/status")
	finalStatusHTTP.expectStatus(t, http.StatusOK)
	var finalStatus StatusResponse
	finalStatusHTTP.decodeJSON(t, &finalStatus)
	if finalStatus.TargetHead != fixture.base || finalStatus.NextBase != fixture.base ||
		finalStatus.Cursor != startCursor+5 || len(finalStatus.Segments) != 0 ||
		finalStatus.Paused.Paused || !finalStatus.ObservedAt.Equal(supportTestTime) {
		t.Errorf("final status = %+v", finalStatus)
	}
	if got := submitTestCount(t, h.db, "actions"); got != 4 {
		t.Errorf("actions rows = %d, want 4 check request creations and closures without land actions", got)
	}
	for kind, want := range map[string]int64{
		actionKindCreateCheckRequest: 2,
		actionKindCloseCheckRequest:  2,
		actionKindLand:               0,
	} {
		var count int64
		if err := h.db.Table("actions").Where("kind = ?", kind).Count(&count).Error; err != nil {
			t.Fatalf("counting %s actions: %v", kind, err)
		}
		if count != want {
			t.Errorf("%s actions = %d, want %d", kind, count, want)
		}
	}

	h.stop()
	if integrationServiceStarted(h.svc) {
		t.Error("service is still started after module Stop")
	}
	if actors := h.svc.actorsSnapshot(); len(actors) != 0 {
		t.Errorf("actors after module Stop = %d, want 0", len(actors))
	}
}

// TestIntegrationEventsCursorForNewTarget checks a target whose first event follows another target's events is readable from cursor zero.
func TestIntegrationEventsCursorForNewTarget(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	head := fixture.CommitBranch(fixture.base, "train/integ/release-1/1", "seg")
	project := fixture.CloneProject()
	gh := newFakeGitHub()
	gh.setBranch("main", fixture.base)
	gh.setBranch("integ/release-1", fixture.base)
	gh.setBranch("train/integ/release-1/1", head)
	cfg := supportTestConfig()
	cfg.PollInterval = time.Hour
	h := newIntegrationHarness(t, cfg, gh, newTestClock(supportTestTime), project)

	repo := h.svc.repoKey()
	for i := 0; i < 3; i++ {
		at := supportTestTime.Add(time.Duration(i) * time.Second)
		storeTestAppend(t, h.db, h.svc.store, repo, "main", EventDraft{
			Type: "target_paused",
			At:   at,
			Payload: TargetPausedPayload{
				Target:        "main",
				SchemaVersion: storeEventSchemaVersion,
				Since:         at,
				Reason:        "seed",
				RequestedBy:   "ops",
			},
		})
	}

	statusHTTP := h.get(t, "/api/v1/trains/integ~release-1/status")
	statusHTTP.expectStatus(t, http.StatusOK)
	var statusOut StatusResponse
	statusHTTP.decodeJSON(t, &statusOut)
	if statusOut.Cursor != 0 {
		t.Fatalf("new target cursor = %d, want 0", statusOut.Cursor)
	}

	submitHTTP := h.postJSON(t, "/api/v1/trains/submit", SubmitRequest{
		Target:      "integ/release-1",
		Branch:      "train/integ/release-1/1",
		Head:        head,
		Base:        fixture.base,
		RequestedBy: "dev",
	})
	submitHTTP.expectStatus(t, http.StatusOK)
	var submitOut SubmitResponse
	submitHTTP.decodeJSON(t, &submitOut)
	if submitOut.Cursor != 4 {
		t.Fatalf("second target submit cursor = %d, want 4", submitOut.Cursor)
	}

	eventsHTTP := h.get(t, "/api/v1/trains/integ~release-1/events?since=0")
	eventsHTTP.expectStatus(t, http.StatusOK)
	var page EventsResponse
	eventsHTTP.decodeJSON(t, &page)
	if len(page.Events) != 1 || page.Events[0].ID != 4 || page.Events[0].Type != "segment_accepted" ||
		page.Events[0].Target != "integ/release-1" {
		t.Errorf("second target events = %+v, want segment_accepted id 4", page.Events)
	}
	if page.NextCursor != 4 || page.HasMore {
		t.Errorf("second target next_cursor=%d has_more=%v, want 4 false", page.NextCursor, page.HasMore)
	}
}

// TestIntegrationTildeTargetDecoding checks that target path parameters restore
// ~ to / at every handler entry.
func TestIntegrationTildeTargetDecoding(t *testing.T) {
	const target = "integ/release-1"
	head := strings.Repeat("a", 40)
	gh := newFakeGitHub()
	gh.setBranch(target, head)
	cfg := supportTestConfig()
	cfg.PollInterval = time.Hour
	clk := newTestClock(supportTestTime)
	h := newIntegrationHarness(t, cfg, gh, clk, t.TempDir())

	statusHTTP := h.get(t, "/api/v1/trains/integ~release-1/status")
	statusHTTP.expectStatus(t, http.StatusOK)
	var statusOut StatusResponse
	statusHTTP.decodeJSON(t, &statusOut)
	if statusOut.Target != target || statusOut.TargetHead != head || statusOut.NextBase != head {
		t.Errorf("tilde status = %+v, want target %q head %q", statusOut, target, head)
	}
	calls := gh.branchHeadCalls()
	if !containsString(calls, target) {
		t.Errorf("BranchHead calls = %v, want %q", calls, target)
	}
	if containsString(calls, "integ~release-1") {
		t.Errorf("BranchHead received undecoded target: %v", calls)
	}

	eventsHTTP := h.get(t, "/api/v1/trains/integ~release-1/events?since=0")
	eventsHTTP.expectStatus(t, http.StatusOK)
	var eventsOut EventsResponse
	eventsHTTP.decodeJSON(t, &eventsOut)
	if len(eventsOut.Events) != 0 || eventsOut.NextCursor != 0 {
		t.Errorf("tilde events before pause = %+v", eventsOut)
	}

	watch := h.openWatch(t, "integ~release-1")
	if ct := watch.resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("tilde watch Content-Type = %q, want text/event-stream", ct)
	}
	ready := decodeWatchReady(t, watch.readMessageFrame(t))
	if ready.Type != "ready" || ready.Target != target || ready.Cursor != 0 || !ready.ObservedAt.Equal(supportTestTime) {
		t.Errorf("tilde watch ready = %+v, want target %q", ready, target)
	}

	pauseAt := supportTestTime.Add(time.Minute)
	clk.Advance(time.Minute)
	pauseHTTP := h.postJSON(t, "/api/v1/trains/integ~release-1/pause", map[string]any{
		"reason":       "hold",
		"requested_by": "ops",
	})
	pauseHTTP.expectStatus(t, http.StatusOK)
	var pauseOut PauseResponse
	pauseHTTP.decodeJSON(t, &pauseOut)
	if pauseOut.State != "paused" || !pauseOut.Since.Equal(pauseAt) || pauseOut.Reason != "hold" {
		t.Errorf("tilde pause response = %+v", pauseOut)
	}
	pauseEvent := decodeWatchEvent(t, watch.readMessageFrame(t))
	if pauseEvent.Type != "target_paused" || pauseEvent.Target != target || pauseEvent.Reason != "hold" || pauseEvent.RequestedBy != "ops" {
		t.Errorf("tilde pause event = %+v, want target %q", pauseEvent, target)
	}

	eventsHTTP = h.get(t, "/api/v1/trains/integ~release-1/events?since=0")
	eventsHTTP.expectStatus(t, http.StatusOK)
	eventsHTTP.decodeJSON(t, &eventsOut)
	if len(eventsOut.Events) != 1 || eventsOut.Events[0].Type != "target_paused" || eventsOut.Events[0].Target != target {
		t.Errorf("tilde events after pause = %+v", eventsOut)
	}

	pausedStatusHTTP := h.get(t, "/api/v1/trains/integ~release-1/status")
	pausedStatusHTTP.expectStatus(t, http.StatusOK)
	var pausedStatus StatusResponse
	pausedStatusHTTP.decodeJSON(t, &pausedStatus)
	if !pausedStatus.Paused.Paused || pausedStatus.Paused.Reason != "hold" {
		t.Errorf("tilde paused status = %+v", pausedStatus.Paused)
	}

	actor, ok := h.svc.actorByTarget(target)
	if !ok || actor == nil {
		t.Fatalf("actor for %q is not running", target)
	}
	watch.close()
	waitForActorWatchCount(t, actor, 0)

	resumeHTTP := h.postJSON(t, "/api/v1/trains/integ~release-1/resume", map[string]any{
		"requested_by": "ops",
	})
	resumeHTTP.expectStatus(t, http.StatusOK)
	var resumeOut ResumeResponse
	resumeHTTP.decodeJSON(t, &resumeOut)
	if resumeOut.State != "running" {
		t.Errorf("tilde resume response = %+v, want running", resumeOut)
	}
	resumedStatusHTTP := h.get(t, "/api/v1/trains/integ~release-1/status")
	resumedStatusHTTP.expectStatus(t, http.StatusOK)
	var resumedStatus StatusResponse
	resumedStatusHTTP.decodeJSON(t, &resumedStatus)
	if resumedStatus.Target != target || resumedStatus.Paused.Paused {
		t.Errorf("tilde status after resume = %+v", resumedStatus)
	}
}

// TestIntegrationProblemResponses checks problem media type, declared extensions
// and binding failures served through the real HTTP routes.
func TestIntegrationProblemResponses(t *testing.T) {
	t.Run("binding and request errors", func(t *testing.T) {
		gh := newFakeGitHub()
		gh.setBranch("main", strings.Repeat("a", 40))
		clk := newTestClock(supportTestTime)
		h := newIntegrationHarness(t, supportTestConfig(), gh, clk, t.TempDir())

		disallowed := h.get(t, "/api/v1/trains/other/status")
		disallowed.expectStatus(t, http.StatusBadRequest)
		doc := disallowed.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)
		integrationProblemString(t, doc, "target", "other")
		integrationProblemStrings(t, doc, "allowed_targets", []string{"main", "integ/*"})

		malformed := h.request(t, http.MethodPost, "/api/v1/trains/submit", []byte(`{"target":`), "application/json")
		malformed.expectStatus(t, http.StatusBadRequest)
		doc = malformed.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)

		for _, endpoint := range []string{
			"/api/v1/trains/submit",
			"/api/v1/trains/segments/1/cancel",
			"/api/v1/trains/segments/1/retry",
			"/api/v1/trains/segments/1/accept",
			"/api/v1/trains/main/pause",
			"/api/v1/trains/main/resume",
		} {
			unsupported := h.request(t, http.MethodPost, endpoint, []byte(`{}`), "text/plain")
			unsupported.expectStatus(t, http.StatusUnsupportedMediaType)
			doc = unsupported.problem(t)
			integrationProblemString(t, doc, "type", "about:blank")
		}

		unknownMember := h.request(t, http.MethodPost, "/api/v1/trains/submit",
			[]byte(`{"target":"main","branch":"b","head":"h","base":"b","requested_by":"dev","extra":true}`), "application/json")
		unknownMember.expectStatus(t, http.StatusBadRequest)
		doc = unknownMember.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)

		missingBody := h.request(t, http.MethodPost, "/api/v1/trains/main/pause", nil, "application/json")
		missingBody.expectStatus(t, http.StatusBadRequest)
		doc = missingBody.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)

		pauseUnknownMember := h.request(t, http.MethodPost, "/api/v1/trains/main/pause",
			[]byte(`{"reason":"x","requested_by":"dev","extra":1}`), "application/json")
		pauseUnknownMember.expectStatus(t, http.StatusBadRequest)
		doc = pauseUnknownMember.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)

		badID := h.request(t, http.MethodPost, "/api/v1/trains/segments/not-a-number/cancel",
			[]byte(`{"reason":"x","requested_by":"dev"}`), "application/json")
		badID.expectStatus(t, http.StatusBadRequest)
		doc = badID.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)

		invalidSince := h.get(t, "/api/v1/trains/main/events?since=5")
		invalidSince.expectStatus(t, http.StatusBadRequest)
		doc = invalidSince.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)
		integrationProblemNumber(t, doc, "latest_cursor", 0)

		invalidSinceText := h.get(t, "/api/v1/trains/main/events?since=abc")
		invalidSinceText.expectStatus(t, http.StatusBadRequest)
		doc = invalidSinceText.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)
		integrationProblemNumber(t, doc, "latest_cursor", 0)

		notFound := h.get(t, "/api/v1/trains/integ~missing/status")
		notFound.expectStatus(t, http.StatusNotFound)
		doc = notFound.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeNotFound)

		notPaused := h.postJSON(t, "/api/v1/trains/main/resume", map[string]any{"requested_by": "dev"})
		notPaused.expectStatus(t, http.StatusConflict)
		doc = notPaused.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidState)

		watchDisallowed := h.get(t, "/api/v1/trains/other/watch")
		watchDisallowed.expectStatus(t, http.StatusBadRequest)
		if ct := watchDisallowed.header.Get("Content-Type"); ct != "application/problem+json" {
			t.Errorf("watch error Content-Type = %q, want application/problem+json", ct)
		}
		if ct := watchDisallowed.header.Get("Content-Type"); strings.Contains(ct, "text/event-stream") {
			t.Errorf("watch error carried SSE content type: %q", ct)
		}
		doc = watchDisallowed.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeInvalidRequest)
		integrationProblemString(t, doc, "target", "other")
		integrationProblemStrings(t, doc, "allowed_targets", []string{"main", "integ/*"})
	})

	t.Run("max targets conflict", func(t *testing.T) {
		cfg := supportTestConfig()
		cfg.AllowedTargets = []string{"*"}
		cfg.MaxTargets = 1
		gh := newFakeGitHub()
		clk := newTestClock(supportTestTime)
		h := newIntegrationHarness(t, cfg, gh, clk, t.TempDir())

		conflictHTTP := h.get(t, "/api/v1/trains/integ~x/status")
		conflictHTTP.expectStatus(t, http.StatusConflict)
		doc := conflictHTTP.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeConflict)
		integrationProblemNumber(t, doc, "max_targets", 1)
		if calls := gh.branchHeadCalls(); len(calls) != 0 {
			t.Errorf("max_targets conflict performed GitHub calls: %v", calls)
		}
	})

	t.Run("submit conflicts", func(t *testing.T) {
		fixture := newSubmitGitFixture(t)
		head1 := fixture.CommitBranch(fixture.base, "train/main/1", "seg1")
		head2 := fixture.CommitBranch(fixture.base, "train/main/2", "seg2")
		project := fixture.CloneProject()
		gh := newFakeGitHub()
		gh.setBranch("main", fixture.base)
		gh.setBranch("train/main/1", head1)
		gh.setBranch("train/main/2", head2)
		cfg := supportTestConfig()
		cfg.TrainCapacity = 1
		clk := newTestClock(supportTestTime)
		h := newIntegrationHarness(t, cfg, gh, clk, project)

		first := h.postJSON(t, "/api/v1/trains/submit", SubmitRequest{
			Target:      "main",
			Branch:      "train/main/1",
			Head:        head1,
			Base:        fixture.base,
			RequestedBy: "dev",
		})
		first.expectStatus(t, http.StatusOK)

		capacity := h.postJSON(t, "/api/v1/trains/submit", SubmitRequest{
			Target:      "main",
			Branch:      "train/main/2",
			Head:        head2,
			Base:        head1,
			RequestedBy: "dev",
		})
		capacity.expectStatus(t, http.StatusConflict)
		doc := capacity.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeConflict)
		integrationProblemString(t, doc, "title", "train capacity reached")
		integrationProblemNumber(t, doc, "capacity", 1)
		if _, ok := doc["next_base"]; ok {
			t.Errorf("normal capacity conflict carries undeclared next_base: %v", doc)
		}

		stale := h.postJSON(t, "/api/v1/trains/submit", SubmitRequest{
			Target:      "main",
			Branch:      "train/main/2",
			Head:        head2,
			Base:        fixture.base,
			RequestedBy: "dev",
		})
		stale.expectStatus(t, http.StatusConflict)
		doc = stale.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeConflict)
		integrationProblemString(t, doc, "title", "base is stale")
		integrationProblemString(t, doc, "next_base", head1)
		integrationProblemString(t, doc, "current_target_head", fixture.base)

		urgent := h.postJSON(t, "/api/v1/trains/submit", SubmitRequest{
			Target:      "main",
			Branch:      "train/main/2",
			Head:        head2,
			Base:        head2,
			RequestedBy: "dev",
			Mode:        "urgent",
			Reason:      "fix",
		})
		urgent.expectStatus(t, http.StatusConflict)
		doc = urgent.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeConflict)
		integrationProblemString(t, doc, "title", "base is not an insert point")
		integrationProblemString(t, doc, "next_base", head1)
		integrationProblemStrings(t, doc, "insert_points", []string{fixture.base, head1})
	})

	t.Run("cursor expired", func(t *testing.T) {
		gh := newFakeGitHub()
		clk := newTestClock(supportTestTime)
		h := newIntegrationHarness(t, supportTestConfig(), gh, clk, t.TempDir())

		storeTestAppend(t, h.db, h.svc.store, h.svc.repoKey(), "main", EventDraft{
			Type: "target_paused",
			At:   supportTestTime,
			Payload: TargetPausedPayload{
				Target:        "main",
				SchemaVersion: storeEventSchemaVersion,
				Since:         supportTestTime,
				Reason:        "seed",
				RequestedBy:   "ops",
			},
		})
		supportDeleteEventsForTarget(t, h.db, h.svc.store, h.svc.repoKey(), "main")

		expired := h.get(t, "/api/v1/trains/main/events?since=0")
		expired.expectStatus(t, http.StatusGone)
		doc := expired.problem(t)
		integrationProblemString(t, doc, "type", problem.ProblemTypePrefix+errorCodeCursorExpired)
		integrationProblemNumber(t, doc, "oldest_supported_cursor", 1)
		integrationProblemNumber(t, doc, "latest_cursor", 1)

		boundary := h.get(t, "/api/v1/trains/main/events?since=1")
		boundary.expectStatus(t, http.StatusOK)
		var page EventsResponse
		boundary.decodeJSON(t, &page)
		if len(page.Events) != 0 || page.NextCursor != 1 || page.HasMore {
			t.Errorf("events at latest cursor after cleanup = %+v", page)
		}
	})

	t.Run("unexpected internal error uses base 500", func(t *testing.T) {
		gh := newFakeGitHub()
		clk := newTestClock(supportTestTime)
		h := newIntegrationHarness(t, supportTestConfig(), gh, clk, t.TempDir())
		repo := h.svc.repoKey()
		if err := h.svc.store.updateTargetColumns(h.db, repo, "main", map[string]any{
			"target_head":      "target-head",
			"next_base":        "target-head",
			"last_landed_head": "target-head",
			"updated":          supportTestTime,
		}); err != nil {
			t.Fatalf("seeding target baseline: %v", err)
		}
		seg := segmentRow{
			Repo:        repo,
			Target:      "main",
			Branch:      "train/main/internal",
			Kind:        "segment",
			Base:        "target-head",
			Head:        strings.Repeat("b", 40),
			RequestedBy: "dev",
			State:       "accepted",
			AcceptedAt:  supportTestTime,
		}
		if err := h.svc.store.insertSegment(h.db, &seg); err != nil {
			t.Fatalf("seeding segment: %v", err)
		}
		if err := h.db.Exec("CREATE TRIGGER integration_fail_events BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'events unavailable'); END;").Error; err != nil {
			t.Fatalf("creating failing event trigger: %v", err)
		}

		res := h.postJSON(t, fmt.Sprintf("/api/v1/trains/segments/%d/cancel", seg.ID), map[string]any{
			"reason":       "withdraw",
			"requested_by": "dev",
		})
		res.expectStatus(t, http.StatusInternalServerError)
		doc := res.problem(t)
		integrationProblemString(t, doc, "type", "about:blank")
		integrationProblemString(t, doc, "title", "Internal Server Error")
		integrationProblemString(t, doc, "detail", "internal server error")
		for _, leak := range []string{"internal-error", "events unavailable", "trigger"} {
			if strings.Contains(string(res.body), leak) {
				t.Errorf("base 500 problem leaks %q: %s", leak, res.body)
			}
		}
	})
}
