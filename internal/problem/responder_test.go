package problem_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/wangzw/merge-train/internal/problem"
)

type headerSnapshotWriter struct {
	header      http.Header
	status      int
	wroteHeader bool
	atWrite     http.Header
	body        bytes.Buffer
}

func newHeaderSnapshotWriter() *headerSnapshotWriter {
	return &headerSnapshotWriter{header: make(http.Header)}
}

func (w *headerSnapshotWriter) Header() http.Header { return w.header }

func (w *headerSnapshotWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.status = status
	w.atWrite = w.header.Clone()
	w.wroteHeader = true
}

func (w *headerSnapshotWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.body.Write(p)
}

func decodeBody(t *testing.T, encoded []byte) map[string]any {
	t.Helper()
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("body %q is not a JSON object: %v", encoded, err)
	}
	return decoded
}

func respond(t *testing.T, p speedhttp.Problem) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	problem.Responder{}.RespondError(recorder, httptest.NewRequest(http.MethodGet, "/things/7", nil), p)
	return recorder
}

// TestResponderWritesBaseProblemDefaults checks the default type, title, status and media type.
func TestResponderWritesBaseProblemDefaults(t *testing.T) {
	recorder := respond(t, speedhttp.Problem{Status: http.StatusNotFound})

	if recorder.Code != http.StatusNotFound {
		t.Errorf("status = %d, want %d", recorder.Code, http.StatusNotFound)
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Errorf("Content-Type = %q, want %q", got, "application/problem+json")
	}
	want := map[string]any{
		"type":   "about:blank",
		"title":  "Not Found",
		"status": float64(http.StatusNotFound),
	}
	if got := decodeBody(t, recorder.Body.Bytes()); !reflect.DeepEqual(got, want) {
		t.Errorf("body = %v, want %v", got, want)
	}
}

// TestResponderWritesGivenProblemFields checks that all given base problem fields reach the response.
func TestResponderWritesGivenProblemFields(t *testing.T) {
	recorder := respond(t, speedhttp.Problem{
		Type:     "https://example.test/problems/exists",
		Title:    "The thing exists",
		Status:   http.StatusConflict,
		Detail:   "a thing with that name is already there",
		Instance: "/things/7",
	})

	if recorder.Code != http.StatusConflict {
		t.Errorf("status = %d, want %d", recorder.Code, http.StatusConflict)
	}
	want := map[string]any{
		"type":     "https://example.test/problems/exists",
		"title":    "The thing exists",
		"status":   float64(http.StatusConflict),
		"detail":   "a thing with that name is already there",
		"instance": "/things/7",
	}
	if got := decodeBody(t, recorder.Body.Bytes()); !reflect.DeepEqual(got, want) {
		t.Errorf("body = %v, want %v", got, want)
	}
}

// TestResponderOmitsEmptyTitleDetailAndInstance checks that empty optional fields are absent from the JSON shape.
func TestResponderOmitsEmptyTitleDetailAndInstance(t *testing.T) {
	recorder := respond(t, speedhttp.Problem{Status: 299})
	want := map[string]any{
		"type":   "about:blank",
		"status": float64(299),
	}
	if got := decodeBody(t, recorder.Body.Bytes()); !reflect.DeepEqual(got, want) {
		t.Errorf("body = %v, want %v", got, want)
	}
	if strings.Contains(recorder.Body.String(), "title") ||
		strings.Contains(recorder.Body.String(), "detail") ||
		strings.Contains(recorder.Body.String(), "instance") {
		t.Errorf("body %s carries an empty optional field", recorder.Body.String())
	}
}

// TestResponderNormalizesIllegalStatuses checks that statuses outside 200 to 599 are written as 500 and edges stay intact.
func TestResponderNormalizesIllegalStatuses(t *testing.T) {
	for _, status := range []int{0, -1, 99, 100, 103, 199, 600, 1000} {
		t.Run(fmt.Sprintf("status_%d", status), func(t *testing.T) {
			recorder := respond(t, speedhttp.Problem{Status: status})
			if recorder.Code != http.StatusInternalServerError {
				t.Errorf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
			}
			body := decodeBody(t, recorder.Body.Bytes())
			if body["status"] != float64(http.StatusInternalServerError) {
				t.Errorf("body status = %v, want %d", body["status"], http.StatusInternalServerError)
			}
			if body["title"] != http.StatusText(http.StatusInternalServerError) {
				t.Errorf("body title = %v, want %q", body["title"], http.StatusText(http.StatusInternalServerError))
			}
		})
	}
	for _, status := range []int{http.StatusOK, 599} {
		t.Run(fmt.Sprintf("legal_status_%d", status), func(t *testing.T) {
			recorder := respond(t, speedhttp.Problem{Status: status})
			if recorder.Code != status {
				t.Errorf("status = %d, want %d", recorder.Code, status)
			}
			if body := decodeBody(t, recorder.Body.Bytes()); body["status"] != float64(status) {
				t.Errorf("body status = %v, want %d", body["status"], status)
			}
		})
	}
}

// TestResponderDeletesLengthAndEncodingAndKeepsOtherHeaders checks header cleanup without disturbing caller headers.
func TestResponderDeletesLengthAndEncodingAndKeepsOtherHeaders(t *testing.T) {
	recorder := httptest.NewRecorder()
	recorder.Header().Set("Content-Length", "1000")
	recorder.Header().Set("Content-Encoding", "gzip")
	recorder.Header().Set("X-Existing", "keep")
	recorder.Header().Set("Cache-Control", "no-store")

	problem.Responder{}.RespondError(recorder, httptest.NewRequest(http.MethodGet, "/things", nil), speedhttp.Problem{Status: http.StatusUnauthorized})

	if got := recorder.Header().Get("Content-Length"); got != "" {
		t.Errorf("Content-Length = %q, want removed", got)
	}
	if got := recorder.Header().Get("Content-Encoding"); got != "" {
		t.Errorf("Content-Encoding = %q, want removed", got)
	}
	if got := recorder.Header().Get("X-Existing"); got != "keep" {
		t.Errorf("X-Existing = %q, want %q", got, "keep")
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want %q", got, "no-store")
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Errorf("Content-Type = %q, want %q", got, "application/problem+json")
	}
}

// TestResponderMergesExtensionsAtTopLevel checks that *Error extensions and headers appear in the response.
func TestResponderMergesExtensionsAtTopLevel(t *testing.T) {
	e := &problem.Error{
		Status: http.StatusConflict,
		Type:   problem.ProblemTypePrefix + "conflict",
		Title:  "Conflict",
		Detail: "head moved",
		Ext: problem.Extensions{
			"next_base":       "abc123",
			"latest_cursor":   42,
			"allowed_targets": []string{"main", "release"},
		},
		Headers: map[string]string{"Retry-After": "5"},
	}
	recorder := respond(t, e.Problem())

	if recorder.Code != http.StatusConflict {
		t.Errorf("status = %d, want %d", recorder.Code, http.StatusConflict)
	}
	if got := recorder.Header().Get("Retry-After"); got != "5" {
		t.Errorf("Retry-After = %q, want %q", got, "5")
	}
	want := map[string]any{
		"type":            "urn:merge-train:conflict",
		"title":           "Conflict",
		"status":          float64(http.StatusConflict),
		"detail":          "head moved",
		"next_base":       "abc123",
		"latest_cursor":   float64(42),
		"allowed_targets": []any{"main", "release"},
	}
	if got := decodeBody(t, recorder.Body.Bytes()); !reflect.DeepEqual(got, want) {
		t.Errorf("body = %v, want %v", got, want)
	}
}

// TestResponderPreservesBaseFieldsOverExtensions checks that reserved base members cannot be overridden by extensions.
func TestResponderPreservesBaseFieldsOverExtensions(t *testing.T) {
	t.Run("base fields present", func(t *testing.T) {
		e := &problem.Error{
			Status: http.StatusConflict,
			Type:   problem.ProblemTypePrefix + "conflict",
			Ext: problem.Extensions{
				"type":     "urn:merge-train:evil",
				"title":    "Evil",
				"status":   999,
				"detail":   "evil detail",
				"instance": "/evil",
				"extra":    "kept",
			},
		}
		p := e.Problem()
		p.Instance = "/things/7"
		recorder := respond(t, p)

		body := decodeBody(t, recorder.Body.Bytes())
		if body["type"] != "urn:merge-train:conflict" {
			t.Errorf("type = %v, want base type", body["type"])
		}
		if body["title"] != http.StatusText(http.StatusConflict) {
			t.Errorf("title = %v, want %q", body["title"], http.StatusText(http.StatusConflict))
		}
		if body["status"] != float64(http.StatusConflict) {
			t.Errorf("status = %v, want %d", body["status"], http.StatusConflict)
		}
		if _, present := body["detail"]; present {
			t.Errorf("body carries extension detail: %v", body)
		}
		if body["instance"] != "/things/7" {
			t.Errorf("instance = %v, want /things/7", body["instance"])
		}
		if body["extra"] != "kept" {
			t.Errorf("extra = %v, want kept", body["extra"])
		}
	})

	t.Run("base fields empty", func(t *testing.T) {
		e := &problem.Error{
			Status: http.StatusNotFound,
			Ext: problem.Extensions{
				"type":     "urn:merge-train:evil",
				"title":    "Evil",
				"status":   999,
				"detail":   "evil detail",
				"instance": "/evil",
				"extra":    "kept",
			},
		}
		recorder := respond(t, speedhttp.Problem{Status: http.StatusBadRequest, Cause: e})

		want := map[string]any{
			"type":   "about:blank",
			"title":  "Bad Request",
			"status": float64(http.StatusBadRequest),
			"extra":  "kept",
		}
		if got := decodeBody(t, recorder.Body.Bytes()); !reflect.DeepEqual(got, want) {
			t.Errorf("body = %v, want %v", got, want)
		}
	})
}

// TestResponderWritesHeadersBeforeWriteHeader checks that error and caller headers are set when WriteHeader runs.
func TestResponderWritesHeadersBeforeWriteHeader(t *testing.T) {
	writer := newHeaderSnapshotWriter()
	writer.Header().Set("X-Caller", "keep")
	writer.Header().Set("Content-Length", "1000")
	writer.Header().Set("Content-Encoding", "gzip")

	e := &problem.Error{
		Status:  http.StatusTooManyRequests,
		Headers: map[string]string{"Retry-After": "9", "X-Problem": "yes"},
	}
	problem.Responder{}.RespondError(writer, httptest.NewRequest(http.MethodGet, "/things", nil), e.Problem())

	if !writer.wroteHeader {
		t.Fatal("WriteHeader was not called")
	}
	if writer.status != http.StatusTooManyRequests {
		t.Errorf("status = %d, want %d", writer.status, http.StatusTooManyRequests)
	}
	for name, want := range map[string]string{
		"Retry-After":  "9",
		"X-Problem":    "yes",
		"X-Caller":     "keep",
		"Content-Type": "application/problem+json",
	} {
		if got := writer.atWrite.Get(name); got != want {
			t.Errorf("header %s at WriteHeader = %q, want %q", name, got, want)
		}
	}
	for _, name := range []string{"Content-Length", "Content-Encoding"} {
		if got := writer.atWrite.Get(name); got != "" {
			t.Errorf("header %s at WriteHeader = %q, want removed", name, got)
		}
	}
}

// TestResponderKeepsProblemHeadersOverErrorHeaders checks that caller and error headers stay while problem response headers remain dominant.
func TestResponderKeepsProblemHeadersOverErrorHeaders(t *testing.T) {
	for _, c := range []struct {
		name    string
		headers map[string]string
	}{
		{
			name: "canonical names",
			headers: map[string]string{
				"Content-Type":     "text/plain",
				"Content-Length":   "999",
				"Content-Encoding": "gzip",
			},
		},
		{
			name: "lowercase names",
			headers: map[string]string{
				"content-type":     "text/plain",
				"content-length":   "999",
				"content-encoding": "gzip",
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			writer := newHeaderSnapshotWriter()
			writer.Header().Set("X-Caller", "keep")
			writer.Header().Set("Cache-Control", "no-store")
			e := &problem.Error{
				Status:  http.StatusConflict,
				Headers: c.headers,
			}
			e.Headers["Retry-After"] = "3"
			e.Headers["X-Problem"] = "yes"
			problem.Responder{}.RespondError(writer, httptest.NewRequest(http.MethodPost, "/things", nil), e.Problem())

			if !writer.wroteHeader {
				t.Fatal("WriteHeader was not called")
			}
			if writer.status != http.StatusConflict {
				t.Errorf("status = %d, want %d", writer.status, http.StatusConflict)
			}
			for name, want := range map[string]string{
				"Content-Type":  "application/problem+json",
				"Retry-After":   "3",
				"X-Problem":     "yes",
				"X-Caller":      "keep",
				"Cache-Control": "no-store",
			} {
				if got := writer.atWrite.Get(name); got != want {
					t.Errorf("header %s at WriteHeader = %q, want %q", name, got, want)
				}
			}
			for _, name := range []string{"Content-Length", "Content-Encoding"} {
				if got := writer.atWrite.Get(name); got != "" {
					t.Errorf("header %s at WriteHeader = %q, want removed", name, got)
				}
			}
		})
	}
}

// TestResponderTreatsTypedNilCauseAsBaseProblem checks that a typed nil *Error Cause writes the base problem without panic.
func TestResponderTreatsTypedNilCauseAsBaseProblem(t *testing.T) {
	var typedNil *problem.Error
	for _, c := range []struct {
		name  string
		cause error
	}{
		{"direct typed nil", typedNil},
		{"wrapped typed nil", fmt.Errorf("submit: %w", typedNil)},
	} {
		t.Run(c.name, func(t *testing.T) {
			recorder := respond(t, speedhttp.Problem{
				Status: http.StatusConflict,
				Type:   problem.ProblemTypePrefix + "conflict",
				Title:  "Conflict",
				Detail: "head moved",
				Cause:  c.cause,
			})

			if recorder.Code != http.StatusConflict {
				t.Errorf("status = %d, want %d", recorder.Code, http.StatusConflict)
			}
			if got := recorder.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Errorf("Content-Type = %q, want %q", got, "application/problem+json")
			}
			want := map[string]any{
				"type":   "urn:merge-train:conflict",
				"title":  "Conflict",
				"status": float64(http.StatusConflict),
				"detail": "head moved",
			}
			if got := decodeBody(t, recorder.Body.Bytes()); !reflect.DeepEqual(got, want) {
				t.Errorf("body = %v, want %v", got, want)
			}
		})
	}
}

// TestResponderAppliesWrappedErrorExtensions checks that an *Error nested in fmt.Errorf wrappers still supplies extensions and headers.
func TestResponderAppliesWrappedErrorExtensions(t *testing.T) {
	e := &problem.Error{
		Status:  http.StatusBadGateway,
		Type:    problem.ProblemTypePrefix + "github-error",
		Detail:  "upstream failed",
		Ext:     problem.Extensions{"upstream_status": 502},
		Headers: map[string]string{"X-Upstream": "github"},
	}
	p := speedhttp.Problem{
		Status: e.Status,
		Type:   e.Type,
		Detail: e.Detail,
		Cause:  fmt.Errorf("operation: %w", fmt.Errorf("client: %w", e)),
	}
	recorder := respond(t, p)

	if recorder.Code != http.StatusBadGateway {
		t.Errorf("status = %d, want %d", recorder.Code, http.StatusBadGateway)
	}
	if got := recorder.Header().Get("X-Upstream"); got != "github" {
		t.Errorf("X-Upstream = %q, want %q", got, "github")
	}
	body := decodeBody(t, recorder.Body.Bytes())
	if body["upstream_status"] != float64(502) {
		t.Errorf("upstream_status = %v, want 502", body["upstream_status"])
	}
	if body["type"] != "urn:merge-train:github-error" {
		t.Errorf("type = %v, want %q", body["type"], "urn:merge-train:github-error")
	}
	if body["detail"] != "upstream failed" {
		t.Errorf("detail = %v, want %q", body["detail"], "upstream failed")
	}
}

// TestResponderWithoutExtensionsMatchesSpeedDefaultShape checks that absent or reserved-only extensions match speed's default body shape.
func TestResponderWithoutExtensionsMatchesSpeedDefaultShape(t *testing.T) {
	type defaultShape struct {
		Type     string `json:"type"`
		Title    string `json:"title,omitempty"`
		Status   int    `json:"status"`
		Detail   string `json:"detail,omitempty"`
		Instance string `json:"instance,omitempty"`
	}

	cases := []struct {
		name    string
		problem speedhttp.Problem
	}{
		{
			name:    "nil cause and nil extension",
			problem: speedhttp.Problem{Status: http.StatusNotFound, Detail: "missing"},
		},
		{
			name:    "ordinary error cause",
			problem: speedhttp.Problem{Status: http.StatusInternalServerError, Cause: errors.New("secret detail")},
		},
		{
			name: "error with nil extension",
			problem: speedhttp.Problem{Status: http.StatusConflict, Cause: &problem.Error{
				Status: http.StatusConflict,
			}},
		},
		{
			name: "error whose extension holds only reserved fields",
			problem: speedhttp.Problem{Status: http.StatusForbidden, Cause: &problem.Error{
				Ext: problem.Extensions{
					"type":     "urn:merge-train:evil",
					"title":    "Evil",
					"status":   999,
					"detail":   "evil",
					"instance": "/evil",
				},
			}},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			recorder := respond(t, c.problem)
			base := c.problem
			if base.Status < http.StatusOK || base.Status > 599 {
				base.Status = http.StatusInternalServerError
			}
			if base.Type == "" {
				base.Type = "about:blank"
			}
			if base.Title == "" {
				base.Title = http.StatusText(base.Status)
			}
			expectedJSON, err := json.Marshal(defaultShape{
				Type:     base.Type,
				Title:    base.Title,
				Status:   base.Status,
				Detail:   base.Detail,
				Instance: base.Instance,
			})
			if err != nil {
				t.Fatalf("marshaling expected shape: %v", err)
			}
			want := decodeBody(t, expectedJSON)
			got := decodeBody(t, recorder.Body.Bytes())
			if !reflect.DeepEqual(got, want) {
				t.Errorf("body = %v, want %v", got, want)
			}
			if strings.Contains(recorder.Body.String(), "secret detail") {
				t.Errorf("body %q leaks the Cause text", recorder.Body.String())
			}
		})
	}
}
