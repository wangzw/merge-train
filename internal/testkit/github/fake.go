package github

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type routeRequest struct {
	HTTP   *http.Request
	Params map[string]string
	Body   []byte
}

func (r *routeRequest) decodeJSON(v any) error {
	return json.Unmarshal(r.Body, v)
}

type routeResponse struct {
	Status   int
	Headers  http.Header
	Body     []byte
	List     *listPage
	ETagSeed string
}

type handlerFunc func(*FakeGitHub, *routeRequest) routeResponse

type route struct {
	method  string
	pattern string
	list    bool
	handler handlerFunc
}

var routeRegistry = struct {
	sync.RWMutex
	routes []*route
}{}

// registerRoute adds a modeled endpoint. Handlers write results through the
// response helpers so the core applies faults, hooks, pagination and ETag.
func registerRoute(method, pattern string, list bool, handler handlerFunc) {
	if method == "" || pattern == "" || handler == nil {
		panic("github: invalid route registration")
	}
	routeRegistry.Lock()
	routeRegistry.routes = append(routeRegistry.routes, &route{
		method:  strings.ToUpper(method),
		pattern: pattern,
		list:    list,
		handler: handler,
	})
	routeRegistry.Unlock()
}

func jsonResponse(status int, value any) routeResponse {
	body, err := json.Marshal(value)
	if err != nil {
		return errorResponse(http.StatusInternalServerError, "failed to encode response")
	}
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json; charset=utf-8")
	return routeResponse{Status: status, Headers: headers, Body: body}
}

func textResponse(status int, contentType string, body []byte) routeResponse {
	headers := make(http.Header)
	if contentType != "" {
		headers.Set("Content-Type", contentType)
	}
	return routeResponse{
		Status:  status,
		Headers: headers,
		Body:    append([]byte(nil), body...),
	}
}

func redirectResponse(location string) routeResponse {
	headers := make(http.Header)
	headers.Set("Location", location)
	return routeResponse{Status: http.StatusFound, Headers: headers}
}

func emptyResponse(status int) routeResponse {
	return routeResponse{Status: status}
}

func errorResponse(status int, message string) routeResponse {
	return jsonResponse(status, map[string]string{"message": message})
}

func listResponse[T any](items []T, wrap func(page []T, total int) any) routeResponse {
	total := len(items)
	page := &listPage{
		Total: total,
		Render: func(offset, limit int) any {
			if offset < 0 {
				offset = 0
			}
			if offset > total {
				offset = total
			}
			end := offset + limit
			if end > total {
				end = total
			}
			part := make([]T, end-offset)
			copy(part, items[offset:end])
			if wrap == nil {
				return part
			}
			return wrap(part, total)
		},
	}
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json; charset=utf-8")
	return routeResponse{Status: http.StatusOK, Headers: headers, List: page}
}

func (rt *route) canonicalPath(owner, repo string) string {
	segments := splitPath(rt.pattern)
	if len(segments) == 0 {
		return "/"
	}
	out := make([]string, len(segments))
	for i, segment := range segments {
		switch segment {
		case "{owner}":
			segment = owner
		case "{repo}":
			segment = repo
		}
		out[i] = segment
	}
	return "/" + strings.Join(out, "/")
}

// FakeGitHub is an httptest-backed fake GitHub REST server. Safe for concurrent
// use by tests and request handlers.
type FakeGitHub struct {
	owner         string
	repo          string
	remote        Remote
	clock         Clock
	abnormalAfter int
	store         *store
	server        *httptest.Server

	seq       atomic.Int64
	mu        sync.Mutex
	requests  []Request
	faults    []queuedFault
	hooks     []hookEntry
	errs      []error
	closeOnce sync.Once
}

// New starts a fake GitHub server on a loopback ephemeral port.
func New(cfg Config) *FakeGitHub {
	clock := cfg.Clock
	if clock == nil {
		clock = realClock{}
	}
	f := &FakeGitHub{
		owner:         cfg.Owner,
		repo:          cfg.Repo,
		remote:        cfg.Remote,
		clock:         clock,
		abnormalAfter: cfg.AbnormalPaginationAfter,
		store:         newStore(),
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	return f
}

// Close shuts down the httptest server. It is safe to call more than once.
func (f *FakeGitHub) Close() {
	if f.server == nil {
		return
	}
	f.closeOnce.Do(f.server.Close)
}

// URL returns the base URL of the fake server.
func (f *FakeGitHub) URL() string {
	if f.server == nil {
		return ""
	}
	return f.server.URL
}

// Inject queues a fault for matching requests.
func (f *FakeGitHub) Inject(fault Fault) {
	entry := normalizeFault(fault)
	f.mu.Lock()
	f.faults = append(f.faults, entry)
	f.mu.Unlock()
}

// ClearFaults removes all queued faults, consumed or not.
func (f *FakeGitHub) ClearFaults() {
	f.mu.Lock()
	f.faults = nil
	f.mu.Unlock()
}

// Requests returns a copy of all recorded requests in arrival order.
func (f *FakeGitHub) Requests() []Request {
	f.mu.Lock()
	out := cloneRequests(f.requests)
	f.mu.Unlock()
	if out == nil {
		out = []Request{}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Seq < out[j].Seq
	})
	return out
}

// Unmodelled returns copies of recorded requests that matched no modeled route.
func (f *FakeGitHub) Unmodelled() []Request {
	f.mu.Lock()
	var out []Request
	for _, request := range f.requests {
		if !request.Modelled {
			out = append(out, cloneRequest(request))
		}
	}
	f.mu.Unlock()
	if out == nil {
		out = []Request{}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Seq < out[j].Seq
	})
	return out
}

// UnconsumedFaults returns copies of faults that still have remaining uses.
func (f *FakeGitHub) UnconsumedFaults() []Fault {
	out := f.unconsumedFaultsSnapshot()
	if out == nil {
		out = []Fault{}
	}
	return out
}

// Errors returns copies of scripted-state errors recorded by the fake.
func (f *FakeGitHub) Errors() []error {
	f.mu.Lock()
	out := append([]error(nil), f.errs...)
	f.mu.Unlock()
	if out == nil {
		out = []error{}
	}
	return out
}

// KillOn registers a hook that runs before matching endpoint side effects.
func (f *FakeGitHub) KillOn(endpoint string, hook func()) {
	f.KillAt(endpoint, HookBefore, hook)
}

// KillAt registers a hook that runs at point for matching endpoints.
func (f *FakeGitHub) KillAt(endpoint string, point HookPoint, hook func()) {
	f.addHook(endpoint, point, hook)
}

func (f *FakeGitHub) recordError(err error) {
	if err == nil {
		return
	}
	f.mu.Lock()
	f.errs = append(f.errs, err)
	f.mu.Unlock()
}

func (f *FakeGitHub) now() time.Time {
	return f.clock.Now()
}

func (f *FakeGitHub) remoteHead(branch string) (string, bool, error) {
	if f.remote == nil {
		return "", false, nil
	}
	sha, ok := f.remote.RemoteHead(branch)
	if ok {
		return sha, true, nil
	}
	if reporter, has := f.remote.(interface{ LastRemoteError() error }); has {
		if err := reporter.LastRemoteError(); err != nil {
			f.recordError(err)
			return "", false, err
		}
	}
	return "", false, nil
}

func remoteErrorResponse(err error) routeResponse {
	return errorResponse(http.StatusInternalServerError, fmt.Sprintf("remote repository error: %v", err))
}

func (f *FakeGitHub) appendRequest(request Request) {
	f.mu.Lock()
	f.requests = append(f.requests, request)
	f.mu.Unlock()
}

func (f *FakeGitHub) finishRequest(seq, status int) {
	f.mu.Lock()
	for i := range f.requests {
		if f.requests[i].Seq == seq {
			f.requests[i].Status = status
			break
		}
	}
	f.mu.Unlock()
}

func (f *FakeGitHub) matchRoute(method, path string) (*route, map[string]string, bool) {
	routeRegistry.RLock()
	routes := append([]*route(nil), routeRegistry.routes...)
	routeRegistry.RUnlock()
	for _, candidate := range routes {
		if candidate.method != method {
			continue
		}
		params, ok := matchPathPattern(candidate.pattern, path)
		if !ok {
			continue
		}
		if owner, present := params["owner"]; present && owner != f.owner {
			continue
		}
		if repo, present := params["repo"]; present && repo != f.repo {
			continue
		}
		return candidate, params, true
	}
	return nil, nil, false
}

func (f *FakeGitHub) serveHTTP(w http.ResponseWriter, r *http.Request) {
	seq := int(f.seq.Add(1))
	request, body := captureRequest(r, seq, time.Now())
	method := strings.ToUpper(r.Method)
	matchedRoute, params, matched := f.matchRoute(method, r.URL.Path)
	if matched {
		request.Modelled = true
		request.Route = matchedRoute.canonicalPath(f.owner, f.repo)
	}
	f.appendRequest(request)
	if !matched {
		result := errorResponse(http.StatusNotImplemented, fmt.Sprintf("request not modelled: %s %s", r.Method, r.URL.Path))
		status := f.writeNormal(w, r, method, nil, result)
		f.finishRequest(seq, status)
		return
	}
	fault := f.consumeFault(method, r.URL.Path)
	if fault != nil && fault.Delay > 0 {
		if !waitForDelay(r.Context(), fault.Delay) {
			f.finishRequest(seq, 0)
			return
		}
	}
	if fault != nil && fault.Status != 0 && !fault.ApplyThenFail {
		result := faultResponse(*fault)
		status := f.writeNormal(w, r, method, nil, result)
		f.finishRequest(seq, status)
		return
	}
	if f.runHooks(method, r.URL.Path, HookBefore) {
		f.finishRequest(seq, 0)
		panic(http.ErrAbortHandler)
	}
	result := matchedRoute.handler(f, &routeRequest{HTTP: r, Params: params, Body: body})
	if responseApplied(result) {
		if f.runHooks(method, r.URL.Path, HookAfter) {
			status := result.Status
			if status == 0 {
				status = http.StatusOK
			}
			if fault != nil && fault.Status != 0 && fault.ApplyThenFail {
				status = fault.Status
			}
			f.finishRequest(seq, status)
			panic(http.ErrAbortHandler)
		}
	}
	if fault != nil && fault.Status != 0 && fault.ApplyThenFail {
		status := f.writeNormal(w, r, method, nil, faultResponse(*fault))
		f.finishRequest(seq, status)
		return
	}
	status := f.writeNormal(w, r, method, matchedRoute, result)
	f.finishRequest(seq, status)
}

func responseApplied(result routeResponse) bool {
	status := result.Status
	if status == 0 {
		status = http.StatusOK
	}
	return status >= 200 && status < 400
}

func (f *FakeGitHub) writeNormal(w http.ResponseWriter, r *http.Request, method string, rt *route, result routeResponse) int {
	status := result.Status
	if status == 0 {
		status = http.StatusOK
	}
	headers := make(http.Header)
	for key, values := range result.Headers {
		for _, value := range values {
			headers.Add(key, value)
		}
	}
	body := result.Body
	if rt != nil && rt.list && result.List != nil && status == http.StatusOK {
		paginated, link, err := paginateList(r, result.List, f.abnormalAfter)
		if err != nil {
			f.recordError(fmt.Errorf("paginate %s: %w", r.URL.Path, err))
			status = http.StatusInternalServerError
			headers = make(http.Header)
			headers.Set("Content-Type", "application/json; charset=utf-8")
			body = []byte(`{"message":"failed to encode response"}`)
		} else {
			body = paginated
			if link != "" {
				headers.Set("Link", link)
			}
		}
	}
	if status == http.StatusNoContent || status == http.StatusNotModified {
		body = nil
	}
	if rt != nil && strings.EqualFold(method, http.MethodGet) {
		etag := computeETag(status, headers, body, result.ETagSeed)
		headers.Set("ETag", etag)
		if (status == http.StatusOK || status == http.StatusFound) &&
			matchesIfNoneMatch(r.Header.Get("If-None-Match"), etag) {
			status = http.StatusNotModified
			body = nil
		}
	}
	for key, values := range headers {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(status)
	if len(body) > 0 && status != http.StatusNoContent && status != http.StatusNotModified {
		_, _ = w.Write(body)
	}
	return status
}
