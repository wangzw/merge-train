package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	nethttp "net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/http"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/problem"
)

const trainAPIBase = "/api/v1/trains"
const maxDispatchResponseBytes = 16 << 20

var (
	errInvalidTrainEndpoint = errors.New("observe: train endpoint is not declared")
	errResponseTooLarge     = errors.New("observe: dispatcher response exceeds the buffer limit")
)

type trainReader interface {
	Status(ctx context.Context, target string) (trainStatus, *problem.Error, error)
	Events(ctx context.Context, target string, since int64, wait, limit int) (trainEvents, *problem.Error, error)
	Report(ctx context.Context, target string, since *time.Time, limit int) (trainReport, *problem.Error, error)
	Config(ctx context.Context) (trainConfig, *problem.Error, error)
}

type dispatcherClient struct {
	dispatcher http.Dispatcher
	endpoint   string
}

var _ trainReader = (*dispatcherClient)(nil)

func newDispatcherClient(dispatcher http.Dispatcher, endpoint string) *dispatcherClient {
	return &dispatcherClient{dispatcher: dispatcher, endpoint: endpoint}
}

func encodeTargetPath(target string) string {
	return strings.ReplaceAll(target, "/", "~")
}

func decodeTargetPath(raw string) string {
	return strings.ReplaceAll(raw, "~", "/")
}

type internalDispatchKey struct{}

func withInternalDispatch(ctx context.Context) context.Context {
	return context.WithValue(ctx, internalDispatchKey{}, true)
}

func isInternalDispatch(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	internal, _ := ctx.Value(internalDispatchKey{}).(bool)
	return internal
}

func (c *dispatcherClient) Status(ctx context.Context, target string) (trainStatus, *problem.Error, error) {
	var out trainStatus
	path := trainAPIBase + "/" + encodeTargetPath(target) + "/status"
	perr, err := c.get(ctx, "train.status", path, nil, &out)
	if perr != nil || err != nil {
		return trainStatus{}, perr, err
	}
	return out, nil, nil
}

func (c *dispatcherClient) Events(ctx context.Context, target string, since int64, wait, limit int) (trainEvents, *problem.Error, error) {
	var out trainEvents
	query := url.Values{}
	query.Set("since", strconv.FormatInt(since, 10))
	query.Set("wait", strconv.Itoa(wait))
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	path := trainAPIBase + "/" + encodeTargetPath(target) + "/events"
	perr, err := c.get(ctx, "train.events", path, query, &out)
	if perr != nil || err != nil {
		return trainEvents{}, perr, err
	}
	return out, nil, nil
}

func (c *dispatcherClient) Report(ctx context.Context, target string, since *time.Time, limit int) (trainReport, *problem.Error, error) {
	var out trainReport
	query := url.Values{}
	if since != nil {
		query.Set("since", since.UTC().Format(time.RFC3339Nano))
	}
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	path := trainAPIBase + "/" + encodeTargetPath(target) + "/report"
	perr, err := c.get(ctx, "train.report", path, query, &out)
	if perr != nil || err != nil {
		return trainReport{}, perr, err
	}
	return out, nil, nil
}

func (c *dispatcherClient) Config(ctx context.Context) (trainConfig, *problem.Error, error) {
	var out trainConfig
	perr, err := c.get(ctx, "train.config", trainAPIBase+"/config", nil, &out)
	if perr != nil || err != nil {
		return trainConfig{}, perr, err
	}
	return out, nil, nil
}

func (c *dispatcherClient) get(ctx context.Context, operation, path string, query url.Values, out any) (*problem.Error, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("observe: %s on endpoint %q: %w", operation, c.endpoint, err)
	}
	req, err := newDispatchRequest(ctx, path, query)
	if err != nil {
		return nil, fmt.Errorf("observe: %s on endpoint %q: %w", operation, c.endpoint, err)
	}
	if c.dispatcher == nil {
		return nil, fmt.Errorf("observe: %s on endpoint %q: dispatcher unavailable", operation, c.endpoint)
	}
	rec := &responseBuffer{}
	if err := c.dispatcher.Dispatch(ctx, c.endpoint, rec, req); err != nil {
		if errors.Is(err, http.ErrUnknownEndpoint) {
			return nil, fmt.Errorf("%w: endpoint %q: %w", errInvalidTrainEndpoint, c.endpoint, err)
		}
		return nil, fmt.Errorf("observe: dispatch %s to endpoint %q: %w", operation, c.endpoint, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("observe: %s on endpoint %q: %w", operation, c.endpoint, err)
	}
	if rec.overflow {
		return nil, fmt.Errorf("observe: %s on endpoint %q: %w (%d bytes)", operation, c.endpoint, errResponseTooLarge, maxDispatchResponseBytes)
	}
	status := rec.status
	if status == 0 {
		return nil, fmt.Errorf("observe: %s on endpoint %q returned no response", operation, c.endpoint)
	}
	if isProblemPassthroughStatus(status) {
		perr, err := decodeProblem(status, rec.header, rec.body.Bytes())
		if err != nil {
			return nil, fmt.Errorf("observe: decode %s problem document from endpoint %q: %w", operation, c.endpoint, err)
		}
		return perr, nil
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("observe: %s on endpoint %q returned HTTP %d", operation, c.endpoint, status)
	}
	if err := json.Unmarshal(rec.body.Bytes(), out); err != nil {
		return nil, fmt.Errorf("observe: decode %s response from endpoint %q: %w", operation, c.endpoint, err)
	}
	return nil, nil
}

func isProblemPassthroughStatus(status int) bool {
	return status >= 400 && status < 500
}

func newDispatchRequest(ctx context.Context, path string, query url.Values) (*nethttp.Request, error) {
	u := &url.URL{Path: path}
	if len(query) > 0 {
		u.RawQuery = query.Encode()
	}
	dispatchCtx := metrics.WithWaitMeter(withInternalDispatch(ctx), nil)
	return nethttp.NewRequestWithContext(dispatchCtx, nethttp.MethodGet, u.RequestURI(), nil)
}

type responseBuffer struct {
	header   nethttp.Header
	status   int
	body     bytes.Buffer
	overflow bool
}

func (b *responseBuffer) Header() nethttp.Header {
	if b.header == nil {
		b.header = make(nethttp.Header)
	}
	return b.header
}

func (b *responseBuffer) WriteHeader(status int) {
	if b.status == 0 {
		b.status = status
	}
}

func (b *responseBuffer) Write(data []byte) (int, error) {
	if b.status == 0 {
		b.status = nethttp.StatusOK
	}
	if b.overflow || len(data) > maxDispatchResponseBytes-b.body.Len() {
		b.overflow = true
		return 0, errResponseTooLarge
	}
	return b.body.Write(data)
}

func (b *responseBuffer) Flush() {}

type wireProblem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail"`
	Instance string `json:"instance"`
}

func decodeProblem(status int, header nethttp.Header, body []byte) (*problem.Error, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, errors.New("problem document is not an object")
	}
	var wire wireProblem
	if err := json.Unmarshal(body, &wire); err != nil {
		return nil, err
	}
	var ext problem.Extensions
	for key, value := range raw {
		switch key {
		case "type", "title", "status", "detail", "instance":
			continue
		}
		var decoded any
		if err := json.Unmarshal(value, &decoded); err != nil {
			return nil, err
		}
		if ext == nil {
			ext = problem.Extensions{}
		}
		ext[key] = decoded
	}
	var headers map[string]string
	for name, values := range header {
		if isProblemInternalHeader(name) || len(values) == 0 {
			continue
		}
		if headers == nil {
			headers = map[string]string{}
		}
		headers[nethttp.CanonicalHeaderKey(name)] = strings.Join(values, ", ")
	}
	return &problem.Error{
		Status:  status,
		Type:    wire.Type,
		Title:   wire.Title,
		Detail:  wire.Detail,
		Ext:     ext,
		Headers: headers,
	}, nil
}

func isProblemInternalHeader(name string) bool {
	switch nethttp.CanonicalHeaderKey(name) {
	case "Content-Type", "Content-Length", "Content-Encoding", "Transfer-Encoding", "Connection":
		return true
	default:
		return false
	}
}

type trainStatus struct {
	Target     string                   `json:"target"`
	TargetHead string                   `json:"target_head"`
	NextBase   string                   `json:"next_base"`
	Segments   []trainSegment           `json:"segments"`
	Resources  map[string]trainResource `json:"resources"`
	Broken     *trainBreakage           `json:"broken"`
	Paused     *trainPaused             `json:"paused"`
	ObservedAt time.Time                `json:"observed_at"`
	Cursor     int64                    `json:"cursor"`
}

func (s *trainStatus) UnmarshalJSON(data []byte) error {
	type wire struct {
		Target     string                   `json:"target"`
		TargetHead string                   `json:"target_head"`
		NextBase   string                   `json:"next_base"`
		Segments   []trainSegment           `json:"segments"`
		Resources  map[string]trainResource `json:"resources"`
		Broken     *trainBreakage           `json:"broken"`
		Paused     json.RawMessage          `json:"paused"`
		ObservedAt time.Time                `json:"observed_at"`
		Cursor     int64                    `json:"cursor"`
	}
	var w wire
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	*s = trainStatus{
		Target:     w.Target,
		TargetHead: w.TargetHead,
		NextBase:   w.NextBase,
		Segments:   w.Segments,
		Resources:  w.Resources,
		Broken:     w.Broken,
		ObservedAt: w.ObservedAt,
		Cursor:     w.Cursor,
	}
	paused := bytes.TrimSpace(w.Paused)
	if len(paused) > 0 && !bytes.Equal(paused, []byte("false")) && !bytes.Equal(paused, []byte("null")) {
		var p trainPaused
		if err := json.Unmarshal(paused, &p); err != nil {
			return err
		}
		s.Paused = &p
	}
	return nil
}

type trainPaused struct {
	Since  time.Time `json:"since"`
	Reason string    `json:"reason"`
}

type trainBreakage struct {
	Since      time.Time       `json:"since"`
	Failing    json.RawMessage `json:"failing"`
	LastPassed string          `json:"last_passed,omitempty"`
	ClosedAt   *time.Time      `json:"closed_at,omitempty"`
}

type trainSegment struct {
	SegmentID     int64           `json:"segment_id"`
	Kind          string          `json:"kind"`
	Branch        string          `json:"branch"`
	Base          string          `json:"base"`
	Head          string          `json:"head"`
	State         string          `json:"state"`
	CheckPR       int             `json:"check_pr"`
	Tag           string          `json:"tag"`
	RequestedBy   string          `json:"requested_by"`
	AcceptedAt    time.Time       `json:"accepted_at"`
	BlockedBy     string          `json:"blocked_by"`
	BlockedDetail json.RawMessage `json:"blocked_detail"`
	Failure       json.RawMessage `json:"failure"`
}

type trainResource struct {
	Online            int  `json:"online"`
	Busy              int  `json:"busy"`
	Pending           int  `json:"pending"`
	Available         *int `json:"available"`
	MaxConcurrentJobs *int `json:"max_concurrent_jobs"`
	InProgress        int  `json:"in_progress"`
}

type trainEvents struct {
	Events     []json.RawMessage `json:"events"`
	NextCursor int64             `json:"next_cursor"`
	HasMore    bool              `json:"has_more"`
}

type trainReport struct {
	Target        string          `json:"target"`
	From          time.Time       `json:"from"`
	To            time.Time       `json:"to"`
	Landed        []trainLanded   `json:"landed"`
	Voided        []trainVoided   `json:"voided"`
	Checks        trainChecks     `json:"checks"`
	Rates         trainRates      `json:"rates"`
	Breakages     []trainBreakage `json:"breakages"`
	Retries       int             `json:"retries"`
	UrgentInserts int             `json:"urgent_inserts"`
	Performance   json.RawMessage `json:"performance"`
	HasMore       json.RawMessage `json:"has_more"`
}

type trainLanded struct {
	SegmentID       int64     `json:"segment_id"`
	Tag             string    `json:"tag"`
	Base            string    `json:"base"`
	Head            string    `json:"head"`
	LandedAt        time.Time `json:"landed_at"`
	DurationSeconds int       `json:"duration_seconds"`
}

type trainVoided struct {
	SegmentID    int64     `json:"segment_id"`
	Tag          string    `json:"tag"`
	Reason       string    `json:"reason"`
	ReasonDetail string    `json:"reason_detail"`
	VoidedAt     time.Time `json:"voided_at"`
}

type trainChecks struct {
	Runs             int `json:"runs"`
	Passed           int `json:"passed"`
	Failed           int `json:"failed"`
	MedianRunSeconds int `json:"median_run_seconds"`
}

type trainRates struct {
	FirstPass               float64 `json:"first_pass"`
	FirstPassNumerator      int     `json:"first_pass_numerator"`
	FirstPassDenominator    int     `json:"first_pass_denominator"`
	MedianTimeToLandSeconds int     `json:"median_time_to_land_seconds"`
}

type trainConfig struct {
	Targets []trainConfigTarget `json:"targets"`
}

type trainConfigTarget struct {
	Name   string `json:"name"`
	Source string `json:"source"`
}
