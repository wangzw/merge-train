package observe

import (
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/problem"
)

// TestAcceptNegotiation checks the default version, explicit version 1, omitted
// version, unsupported versions, and unrelated media types.
func TestAcceptNegotiation(t *testing.T) {
	cases := []struct {
		name      string
		accept    string
		wantError bool
	}{
		{name: "absent", accept: ""},
		{name: "whitespace", accept: "   "},
		{name: "vendor media type without version", accept: observeAcceptMediaType},
		{name: "version 1", accept: observeAcceptMediaType + "; version=1"},
		{name: "version 1 without spaces", accept: observeAcceptMediaType + ";version=1"},
		{name: "quoted version 1", accept: observeAcceptMediaType + `; version="1"`},
		{name: "version 1 with quality", accept: observeAcceptMediaType + "; version=1; q=0.9"},
		{name: "unsupported vendor q zero ignored", accept: observeAcceptMediaType + "; version=2; q=0"},
		{name: "unsupported vendor q zero decimal ignored", accept: observeAcceptMediaType + "; version=2; q=0.000"},
		{name: "supported vendor q zero ignored", accept: observeAcceptMediaType + "; version=1; q=0, application/json"},
		{name: "supported q zero then unsupported active", accept: observeAcceptMediaType + "; version=1; q=0, " + observeAcceptMediaType + "; version=2", wantError: true},
		{name: "uppercase media type", accept: "APPLICATION/VND.MERGE-TRAIN.OBSERVE+JSON; VERSION=1"},
		{name: "version 2", accept: observeAcceptMediaType + "; version=2", wantError: true},
		{name: "version 0", accept: observeAcceptMediaType + "; version=0", wantError: true},
		{name: "version 1.0", accept: observeAcceptMediaType + "; version=1.0", wantError: true},
		{name: "non-numeric version", accept: observeAcceptMediaType + "; version=latest", wantError: true},
		{name: "malformed version parameter", accept: observeAcceptMediaType + "; version", wantError: true},
		{name: "unterminated quoted version", accept: observeAcceptMediaType + `; version="2`, wantError: true},
		{name: "unrelated application json", accept: "application/json"},
		{name: "unrelated plain text", accept: "text/plain"},
		{name: "unrelated wildcard", accept: "*/*"},
		{name: "unrelated vendor with version 2", accept: "application/vnd.other+json; version=2"},
		{name: "json first then supported vendor", accept: "application/json, " + observeAcceptMediaType + "; version=1"},
		{name: "unsupported vendor then unrelated wildcard", accept: observeAcceptMediaType + "; version=2, */*", wantError: true},
		{name: "unsupported vendor then supported vendor", accept: observeAcceptMediaType + "; version=2, " + observeAcceptMediaType + "; version=1"},
		{name: "supported vendor then unsupported vendor", accept: observeAcceptMediaType + "; version=1, " + observeAcceptMediaType + "; version=2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := negotiateObserveAccept(tc.accept)
			if !tc.wantError {
				if err != nil {
					t.Fatalf("negotiateObserveAccept(%q) = %+v, want nil", tc.accept, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("negotiateObserveAccept(%q) = nil, want a 406 problem", tc.accept)
			}
			if err.Status != http.StatusNotAcceptable {
				t.Errorf("status = %d, want 406", err.Status)
			}
			if err.Type != problem.ProblemTypePrefix+"invalid-request" {
				t.Errorf("type = %q, want invalid-request", err.Type)
			}
			if err.Title != http.StatusText(http.StatusNotAcceptable) {
				t.Errorf("title = %q, want %q", err.Title, http.StatusText(http.StatusNotAcceptable))
			}
			if err.Detail == "" {
				t.Error("detail is empty")
			}
			wantSchemas := []string{observeSchema}
			if got := err.Ext["supported_schemas"]; !reflect.DeepEqual(got, wantSchemas) {
				t.Errorf("supported_schemas = %#v, want %#v", got, wantSchemas)
			}
		})
	}
}

// TestErrorConstructors checks the status, problem type, detail, extension and
// Retry-After header of each error helper.
func TestErrorConstructors(t *testing.T) {
	ext := problem.Extensions{"field": "wait", "allowed": "0 to 30"}
	invalid := errInvalidRequest("invalid wait", ext)
	if invalid.Status != http.StatusBadRequest {
		t.Errorf("errInvalidRequest status = %d, want 400", invalid.Status)
	}
	if invalid.Type != problem.ProblemTypePrefix+"invalid-request" {
		t.Errorf("errInvalidRequest type = %q", invalid.Type)
	}
	if invalid.Title != http.StatusText(http.StatusBadRequest) {
		t.Errorf("errInvalidRequest title = %q", invalid.Title)
	}
	if invalid.Detail != "invalid wait" {
		t.Errorf("errInvalidRequest detail = %q", invalid.Detail)
	}
	if !reflect.DeepEqual(invalid.Ext, ext) {
		t.Errorf("errInvalidRequest ext = %v, want %v", invalid.Ext, ext)
	}
	if invalid.Headers != nil {
		t.Errorf("errInvalidRequest headers = %v, want nil", invalid.Headers)
	}

	notFound := errNotFound("target main not found")
	if notFound.Status != http.StatusNotFound || notFound.Type != problem.ProblemTypePrefix+"not-found" {
		t.Errorf("errNotFound = %+v", notFound)
	}
	if notFound.Detail != "target main not found" || notFound.Ext != nil || notFound.Headers != nil {
		t.Errorf("errNotFound details = %+v", notFound)
	}

	reportErrors := problem.Extensions{"errors": []ReportError{{Target: "main", Cause: "down"}}}
	unavailable := errDependencyUnavailable("train unavailable", reportErrors)
	if unavailable.Status != http.StatusServiceUnavailable {
		t.Errorf("errDependencyUnavailable status = %d, want 503", unavailable.Status)
	}
	if unavailable.Type != problem.ProblemTypePrefix+"dependency-unavailable" {
		t.Errorf("errDependencyUnavailable type = %q", unavailable.Type)
	}
	if unavailable.Title != http.StatusText(http.StatusServiceUnavailable) {
		t.Errorf("errDependencyUnavailable title = %q", unavailable.Title)
	}
	if unavailable.Detail != "train unavailable" {
		t.Errorf("errDependencyUnavailable detail = %q", unavailable.Detail)
	}
	if !reflect.DeepEqual(unavailable.Ext, reportErrors) {
		t.Errorf("errDependencyUnavailable ext = %v, want %v", unavailable.Ext, reportErrors)
	}
	if got := unavailable.Headers["Retry-After"]; got != observeRetryAfterValue {
		t.Errorf("Retry-After = %q, want %q", got, observeRetryAfterValue)
	}

	problemDoc := unavailable.Problem()
	if problemDoc.Status != http.StatusServiceUnavailable || problemDoc.Cause != unavailable {
		t.Errorf("Problem() = %+v, want status and cause of the error", problemDoc)
	}
	if got := problem.Headers(problemDoc); got["Retry-After"] != observeRetryAfterValue {
		t.Errorf("problem.Headers() = %v, want Retry-After", got)
	}
	if got := problem.ExtensionsOf(problemDoc); !reflect.DeepEqual(got, reportErrors) {
		t.Errorf("problem.ExtensionsOf() = %v, want %v", got, reportErrors)
	}

	runtimeConfig := errRuntimeConfig("observe train endpoint is not declared")
	if runtimeConfig.Status != http.StatusInternalServerError {
		t.Errorf("errRuntimeConfig status = %d, want 500", runtimeConfig.Status)
	}
	if runtimeConfig.Type != problem.ProblemTypePrefix+"config-error" {
		t.Errorf("errRuntimeConfig type = %q, want config-error", runtimeConfig.Type)
	}
	if runtimeConfig.Title != http.StatusText(http.StatusInternalServerError) {
		t.Errorf("errRuntimeConfig title = %q", runtimeConfig.Title)
	}
	if runtimeConfig.Detail != "observe train endpoint is not declared" {
		t.Errorf("errRuntimeConfig detail = %q", runtimeConfig.Detail)
	}
	if runtimeConfig.Ext != nil || runtimeConfig.Headers != nil {
		t.Errorf("errRuntimeConfig ext/headers = %v/%v, want nil", runtimeConfig.Ext, runtimeConfig.Headers)
	}
}

// TestCauseText checks cause messages collapse whitespace and redact query
// strings, URL userinfo, bearer tokens and credential values.
func TestCauseText(t *testing.T) {
	if got := causeText(nil); got != "" {
		t.Errorf("causeText(nil) = %q, want empty", got)
	}
	plain := errors.New("dial tcp 127.0.0.1:1: connection refused")
	if got := causeText(plain); got != plain.Error() {
		t.Errorf("causeText(plain) = %q, want %q", got, plain.Error())
	}
	cases := []struct {
		name      string
		text      string
		want      string
		forbidden []string
	}{
		{
			name:      "query string removed",
			text:      "dispatch https://example.test/api?cursor=9&token=abc failed",
			want:      "dispatch https://example.test/api failed",
			forbidden: []string{"?", "cursor=9", "token=abc"},
		},
		{
			name:      "url userinfo removed",
			text:      "request https://alice:secret@example.test/path?x=1 failed",
			want:      "request https://example.test/path failed",
			forbidden: []string{"alice", "secret", "x=1"},
		},
		{
			name:      "credentials redacted",
			text:      "upstream Authorization: Bearer abc.def token=xyz password=hunter2 failed",
			want:      "upstream Authorization=[redacted] token=[redacted] password=[redacted] failed",
			forbidden: []string{"abc.def", "xyz", "hunter2"},
		},
		{
			name:      "whitespace collapsed",
			text:      "line1\n\tline2  \r\nline3",
			want:      "line1 line2 line3",
			forbidden: nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := causeText(errors.New(tc.text))
			if got != tc.want {
				t.Errorf("causeText() = %q, want %q", got, tc.want)
			}
			for _, secret := range tc.forbidden {
				if strings.Contains(got, secret) {
					t.Errorf("causeText() = %q, still contains %q", got, secret)
				}
			}
		})
	}
}

// TestETagFormatAndMatch checks the quoted ETag format, target escaping, and
// weak comparison across single tags, lists, weak tags and the wildcard.
func TestETagFormatAndMatch(t *testing.T) {
	observed := time.Unix(1000, 0).UTC()
	if got := etagFor("main", 1842, observed); got != `"main-1842-1000"` {
		t.Errorf("etagFor(main) = %q, want %q", got, `"main-1842-1000"`)
	}
	if got := etagFor(`br"anch\1`, 7, observed); got != `"br\"anch\\1-7-1000"` {
		t.Errorf("etagFor(escaped) = %q, want %q", got, `"br\"anch\\1-7-1000"`)
	}
	if got := etagFor("integ/release-1", 3, observed); got != `"integ/release-1-3-1000"` {
		t.Errorf("etagFor(slash) = %q", got)
	}

	etag := etagFor("main", 1842, observed)
	weak := "W/" + etag
	cases := []struct {
		name        string
		ifNoneMatch string
		want        bool
	}{
		{name: "empty", ifNoneMatch: "", want: false},
		{name: "exact", ifNoneMatch: etag, want: true},
		{name: "weak", ifNoneMatch: weak, want: true},
		{name: "lowercase weak", ifNoneMatch: "w/" + etag, want: true},
		{name: "list", ifNoneMatch: `"other", ` + weak, want: true},
		{name: "wildcard", ifNoneMatch: "*", want: true},
		{name: "mismatch", ifNoneMatch: `"other-1-2"`, want: false},
		{name: "prefix is not equal", ifNoneMatch: `"main-1842"`, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := etagMatches(tc.ifNoneMatch, etag); got != tc.want {
				t.Errorf("etagMatches(%q, %q) = %v, want %v", tc.ifNoneMatch, etag, got, tc.want)
			}
		})
	}

	commaETag := etagFor("a,b", 1, observed)
	if !etagMatches(commaETag, commaETag) {
		t.Errorf("etagMatches(%q, %q) = false, want true", commaETag, commaETag)
	}
	if !etagMatches(`"first", `+commaETag, commaETag) {
		t.Errorf("etagMatches with comma inside quoted tag failed")
	}
}
