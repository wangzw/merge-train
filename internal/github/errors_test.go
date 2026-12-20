package github

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func errTestHeader(pairs ...string) http.Header {
	h := make(http.Header, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		h.Set(pairs[i], pairs[i+1])
	}
	return h
}

func errTestTime() time.Time {
	return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
}

// TestKindOf checks that KindOf extracts the Kind from direct and wrapped *Error values only.
func TestKindOf(t *testing.T) {
	base := &Error{Kind: Conflict, Status: http.StatusConflict, Message: "head moved"}
	cases := []struct {
		name string
		err  error
		want Kind
		ok   bool
	}{
		{"direct", base, Conflict, true},
		{"wrapped", fmt.Errorf("update ref: %w", base), Conflict, true},
		{"double wrapped", fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", base)), Conflict, true},
		{"joined", errors.Join(errors.New("other"), fmt.Errorf("wrapped: %w", base)), Conflict, true},
		{"plain error", errors.New("plain"), "", false},
		{"nil", nil, "", false},
		{"typed nil", (*Error)(nil), "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := KindOf(tc.err)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("KindOf(%v) = (%q, %v), want (%q, %v)", tc.err, got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestError checks the Error string carries kind, status, and message without credentials or auth headers.
func TestError(t *testing.T) {
	err := &Error{Kind: BranchProtected, Status: http.StatusUnprocessableEntity, Message: "Repository rule violations found"}
	got := err.Error()
	for _, want := range []string{"branch-protected", "422", "Repository rule violations found"} {
		if !strings.Contains(got, want) {
			t.Errorf("Error() = %q, want it to contain %q", got, want)
		}
	}

	noStatus := (&Error{Kind: GitHub, Message: "network unreachable"}).Error()
	if !strings.Contains(noStatus, "github-error") || !strings.Contains(noStatus, "network unreachable") {
		t.Errorf("Error() without status = %q, want kind and message", noStatus)
	}
	if strings.Contains(noStatus, "status") {
		t.Errorf("Error() without status = %q, want no status marker", noStatus)
	}

	secret := "ghp_test_secret_token_123"
	header := http.Header{
		"Authorization":       {"Bearer " + secret},
		"Proxy-Authorization": {"Basic " + secret},
		"Retry-After":         {"9"},
	}
	classified := classifyHTTP(http.StatusUnauthorized, header, []byte(`{"message":"Bad credentials"}`), errTestTime())
	text := classified.Error()
	if !strings.Contains(text, "Bad credentials") {
		t.Errorf("Error() = %q, want the response message", text)
	}
	lower := strings.ToLower(text)
	for _, forbidden := range []string{secret, "authorization", "bearer", "proxy-authorization"} {
		if strings.Contains(lower, strings.ToLower(forbidden)) {
			t.Errorf("Error() = %q, must not contain %q", text, forbidden)
		}
	}
}

// TestClassifyStatusMapping checks every HTTP status class and priority in the error mapping.
func TestClassifyStatusMapping(t *testing.T) {
	at := errTestTime()
	cases := []struct {
		name   string
		status int
		header http.Header
		body   string
		want   Kind
	}{
		{"bad request", http.StatusBadRequest, nil, `{"message":"bad input"}`, GitHub},
		{
			"unauthorized overrides rate limit and protection",
			http.StatusUnauthorized,
			errTestHeader("Retry-After", "5", "X-RateLimit-Remaining", "0"),
			`{"message":"Protected branch access denied"}`,
			Auth,
		},
		{"forbidden protected", http.StatusForbidden, nil, `{"message":"Cannot update protected ref"}`, BranchProtected},
		{"forbidden auth", http.StatusForbidden, nil, `{"message":"Resource not accessible by integration"}`, Auth},
		{"not found", http.StatusNotFound, nil, `{"message":"Not Found"}`, NotFound},
		{"gone", http.StatusGone, nil, `{"message":"Gone"}`, NotFound},
		{"conflict", http.StatusConflict, nil, `{"message":"Conflict"}`, Conflict},
		{"unprocessable other", http.StatusUnprocessableEntity, nil, `{"message":"Validation Failed"}`, GitHub},
		{"too many requests", http.StatusTooManyRequests, nil, `{"message":"slow down"}`, RateLimited},
		{"redirect", http.StatusFound, nil, ``, GitHub},
		{"internal server error", http.StatusInternalServerError, nil, `{"message":"boom"}`, GitHub},
		{"bad gateway", http.StatusBadGateway, nil, ``, GitHub},
		{"service unavailable", http.StatusServiceUnavailable, nil, ``, GitHub},
		{"unassigned server error", 599, nil, ``, GitHub},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyHTTP(tc.status, tc.header, []byte(tc.body), at)
			if err == nil {
				t.Fatal("classifyHTTP returned nil")
			}
			if err.Kind != tc.want {
				t.Errorf("Kind = %q, want %q", err.Kind, tc.want)
			}
			if err.Status != tc.status {
				t.Errorf("Status = %d, want %d", err.Status, tc.status)
			}
			if err.MayHaveSucceeded {
				t.Error("MayHaveSucceeded must be false")
			}
			if err.Message == "" {
				t.Error("Message must not be empty")
			}
			if tc.want != RateLimited {
				if err.RetryAfter != 0 {
					t.Errorf("RetryAfter = %v on non-rate-limited error, want 0", err.RetryAfter)
				}
				if !err.ResetAt.IsZero() {
					t.Errorf("ResetAt = %v on non-rate-limited error, want zero", err.ResetAt)
				}
			}
		})
	}
}

// TestClassifyForbiddenRateLimitOrder checks the four-step 403 rate-limit decision order.
func TestClassifyForbiddenRateLimitOrder(t *testing.T) {
	at := errTestTime()
	resetUnix := at.Add(2 * time.Minute).Unix()
	resetHeader := strconv.FormatInt(resetUnix, 10)
	resetAt := time.Unix(resetUnix, 0)

	t.Run("retry-after precedes secondary marker and exhausted quota", func(t *testing.T) {
		header := errTestHeader(
			"Retry-After", "17",
			"X-RateLimit-Remaining", "0",
			"X-RateLimit-Reset", resetHeader,
		)
		body := `{"message":"You have exceeded a secondary rate limit; protected branch hook declined"}`
		err := classifyHTTP(http.StatusForbidden, header, []byte(body), at)
		if err.Kind != RateLimited {
			t.Fatalf("Kind = %q, want %q", err.Kind, RateLimited)
		}
		if err.RetryAfter != 17*time.Second {
			t.Errorf("RetryAfter = %v, want 17s", err.RetryAfter)
		}
		if !err.ResetAt.Equal(resetAt) {
			t.Errorf("ResetAt = %v, want %v", err.ResetAt, resetAt)
		}
		if err.Status != http.StatusForbidden {
			t.Errorf("Status = %d, want 403", err.Status)
		}
	})

	t.Run("secondary rate limit marker precedes exhausted quota", func(t *testing.T) {
		header := errTestHeader("X-RateLimit-Remaining", "0")
		body := `{"message":"You have exceeded a secondary rate limit. Please wait a few minutes before you try again."}`
		err := classifyHTTP(http.StatusForbidden, header, []byte(body), at)
		if err.Kind != RateLimited {
			t.Fatalf("Kind = %q, want %q", err.Kind, RateLimited)
		}
		if err.RetryAfter != 60*time.Second {
			t.Errorf("RetryAfter = %v, want 60s", err.RetryAfter)
		}
		if !err.ResetAt.IsZero() {
			t.Errorf("ResetAt = %v, want zero", err.ResetAt)
		}
	})

	t.Run("abuse detection marker is a secondary rate limit", func(t *testing.T) {
		body := `{"message":"You have triggered an abuse detection mechanism. Please wait a few minutes before you try again."}`
		err := classifyHTTP(http.StatusForbidden, nil, []byte(body), at)
		if err.Kind != RateLimited || err.RetryAfter != 60*time.Second {
			t.Fatalf("got Kind=%q RetryAfter=%v, want rate-limited 60s", err.Kind, err.RetryAfter)
		}
	})

	t.Run("zero remaining is primary rate limit even with protection message", func(t *testing.T) {
		header := errTestHeader(
			"X-RateLimit-Remaining", "0",
			"X-RateLimit-Reset", resetHeader,
		)
		body := `{"message":"Protected branch hook declined"}`
		err := classifyHTTP(http.StatusForbidden, header, []byte(body), at)
		if err.Kind != RateLimited {
			t.Fatalf("Kind = %q, want %q", err.Kind, RateLimited)
		}
		if err.RetryAfter != 0 {
			t.Errorf("RetryAfter = %v, want 0 for primary limit", err.RetryAfter)
		}
		if !err.ResetAt.Equal(resetAt) {
			t.Errorf("ResetAt = %v, want %v", err.ResetAt, resetAt)
		}
	})

	t.Run("other forbidden falls through to protection then auth", func(t *testing.T) {
		header := errTestHeader("X-RateLimit-Remaining", "12")
		if err := classifyHTTP(http.StatusForbidden, header, []byte(`{"message":"Cannot update protected ref"}`), at); err.Kind != BranchProtected {
			t.Errorf("protected 403 Kind = %q, want %q", err.Kind, BranchProtected)
		}
		if err := classifyHTTP(http.StatusForbidden, header, []byte(`{"message":"Bad credentials"}`), at); err.Kind != Auth {
			t.Errorf("auth 403 Kind = %q, want %q", err.Kind, Auth)
		}
	})

	t.Run("missing remaining header is not a primary limit", func(t *testing.T) {
		err := classifyHTTP(http.StatusForbidden, nil, []byte(`{"message":"API rate limit exceeded"}`), at)
		if err.Kind != Auth {
			t.Fatalf("Kind = %q, want %q", err.Kind, Auth)
		}
	})
}

// TestClassifyProtectionMarkers checks protection detection across structured fields and message phrasings.
func TestClassifyProtectionMarkers(t *testing.T) {
	at := errTestTime()
	cases := []struct {
		name   string
		status int
		body   string
		want   Kind
	}{
		{
			"422 ProtectedBranch resource",
			http.StatusUnprocessableEntity,
			`{"message":"Validation Failed","errors":[{"resource":"ProtectedBranch","code":"custom"}]}`,
			BranchProtected,
		},
		{
			"422 RepositoryRule resource",
			http.StatusUnprocessableEntity,
			`{"message":"Validation Failed","errors":[{"resource":"RepositoryRule","code":"custom"}]}`,
			BranchProtected,
		},
		{
			"422 protected code",
			http.StatusUnprocessableEntity,
			`{"message":"Validation Failed","errors":[{"resource":"Branch","code":"protected"}]}`,
			BranchProtected,
		},
		{
			"422 rule_violation code",
			http.StatusUnprocessableEntity,
			`{"message":"Validation Failed","errors":[{"resource":"Repository","code":"rule_violation"}]}`,
			BranchProtected,
		},
		{
			"422 protected ref message",
			http.StatusUnprocessableEntity,
			`{"message":"Cannot update protected ref"}`,
			BranchProtected,
		},
		{
			"422 repository rules message",
			http.StatusUnprocessableEntity,
			`{"message":"Repository rule violations found for refs/heads/main"}`,
			BranchProtected,
		},
		{
			"422 branch protection message",
			http.StatusUnprocessableEntity,
			`{"message":"Changes must be made through a pull request because branch protection is enabled"}`,
			BranchProtected,
		},
		{
			"422 plain text protected",
			http.StatusUnprocessableEntity,
			`Repository rule violations found`,
			BranchProtected,
		},
		{
			"422 required status check failing",
			http.StatusUnprocessableEntity,
			`{"message":"Required status check \"check\" is failing."}`,
			BranchProtected,
		},
		{
			"422 required status check expected",
			http.StatusUnprocessableEntity,
			`{"message":"Required status check \"check\" is expected."}`,
			BranchProtected,
		},
		{
			"422 required status check queued",
			http.StatusUnprocessableEntity,
			`{"message":"Required status check \"check\" is queued."}`,
			BranchProtected,
		},
		{
			"422 required status checks must pass",
			http.StatusUnprocessableEntity,
			`{"message":"Required status checks must pass"}`,
			BranchProtected,
		},
		{
			"422 required status check case and whitespace insensitive",
			http.StatusUnprocessableEntity,
			`{"message":"  required   STATUS check \"check\"   IS   FAILING.  "}`,
			BranchProtected,
		},
		{
			"422 protection resource precedes non-fast-forward message",
			http.StatusUnprocessableEntity,
			`{"message":"Update is not a fast forward","errors":[{"resource":"ProtectedBranch","code":"custom"}]}`,
			BranchProtected,
		},
		{
			"422 protection code precedes non-fast-forward message",
			http.StatusUnprocessableEntity,
			`{"message":"Update is not a fast forward","errors":[{"code":"rule_violation"}]}`,
			BranchProtected,
		},
		{
			"422 unrelated validation",
			http.StatusUnprocessableEntity,
			`{"message":"Validation Failed","errors":[{"resource":"PullRequest","code":"custom","message":"something else"}]}`,
			GitHub,
		},
		{
			"403 protected ref message",
			http.StatusForbidden,
			`{"message":"Cannot update protected ref"}`,
			BranchProtected,
		},
		{
			"403 protected branch message",
			http.StatusForbidden,
			`{"message":"Protected branch hook declined"}`,
			BranchProtected,
		},
		{
			"403 repository rule violations message",
			http.StatusForbidden,
			`{"message":"Repository rule violations found\n\nChanges must be made through a pull request."}`,
			BranchProtected,
		},
		{
			"403 structured resource",
			http.StatusForbidden,
			`{"message":"Forbidden","errors":[{"resource":"ProtectedBranch"}]}`,
			BranchProtected,
		},
		{
			"403 structured code",
			http.StatusForbidden,
			`{"message":"Forbidden","errors":[{"resource":"Other","code":"rule_violation"}]}`,
			BranchProtected,
		},
		{
			"403 integration auth message",
			http.StatusForbidden,
			`{"message":"Resource not accessible by integration"}`,
			Auth,
		},
		{
			"403 admin message",
			http.StatusForbidden,
			`{"message":"Must have admin rights to Repository."}`,
			Auth,
		},
		{
			"403 docs URL is not a marker",
			http.StatusForbidden,
			`{"message":"Resource not accessible by integration","documentation_url":"https://docs.github.com/rest/branches/branch-protection"}`,
			Auth,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyHTTP(tc.status, nil, []byte(tc.body), at)
			if err.Kind != tc.want {
				t.Errorf("Kind = %q, want %q", err.Kind, tc.want)
			}
			if err.Status != tc.status {
				t.Errorf("Status = %d, want %d", err.Status, tc.status)
			}
			if err.MayHaveSucceeded {
				t.Error("MayHaveSucceeded must be false")
			}
		})
	}
}

// TestClassifyNonFastForwardMarkers checks 422 non-fast-forward detection across code, entry, and message forms.
func TestClassifyNonFastForwardMarkers(t *testing.T) {
	at := errTestTime()
	cases := []struct {
		name string
		body string
		want Kind
	}{
		{"message not a fast forward", `{"message":"Update is not a fast forward"}`, Conflict},
		{"message hyphenated", `{"message":"Update is not fast-forward"}`, Conflict},
		{"message non fast forward", `{"message":"non-fast-forward update rejected"}`, Conflict},
		{"message cannot fast forward", `{"message":"Cannot fast forward branch main"}`, Conflict},
		{"message must be fast forward", `{"message":"Update must be a fast forward"}`, Conflict},
		{"message requires fast forward", `{"message":"Reference update failed: fast forward is required"}`, Conflict},
		{"code not_fast_forward", `{"message":"Reference update failed","errors":[{"resource":"Reference","code":"not_fast_forward"}]}`, Conflict},
		{"code fast_forward", `{"message":"Reference update failed","errors":[{"code":"fast_forward"}]}`, Conflict},
		{"code hyphenated", `{"message":"Reference update failed","errors":[{"code":"non-fast-forward"}]}`, Conflict},
		{"entry message", `{"message":"Validation Failed","errors":[{"resource":"Reference","message":"It is not a fast forward"}]}`, Conflict},
		{"string entry", `{"message":"Validation Failed","errors":["not a fast forward"]}`, Conflict},
		{"plain text body", `Update is not a fast forward`, Conflict},
		{"unrelated fast forward mention", `{"message":"Reference is a fast forward"}`, GitHub},
		{"unrelated validation", `{"message":"Validation Failed","errors":[{"resource":"PullRequest","code":"custom","message":"title is too long"}]}`, GitHub},
		{"protection still wins", `{"message":"Update is not a fast forward","errors":[{"resource":"ProtectedBranch"}]}`, BranchProtected},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyHTTP(http.StatusUnprocessableEntity, nil, []byte(tc.body), at)
			if err.Kind != tc.want {
				t.Errorf("Kind = %q, want %q", err.Kind, tc.want)
			}
			if err.Status != http.StatusUnprocessableEntity {
				t.Errorf("Status = %d, want 422", err.Status)
			}
		})
	}
}

// TestClassifyRetryAfterAndResetAt checks Retry-After formats, the 60s default, and Unix reset parsing.
func TestClassifyRetryAfterAndResetAt(t *testing.T) {
	at := errTestTime()
	resetUnix := at.Add(2 * time.Minute).Unix()
	resetHeader := strconv.FormatInt(resetUnix, 10)
	resetAt := time.Unix(resetUnix, 0)

	cases := []struct {
		name      string
		status    int
		header    http.Header
		body      string
		wantKind  Kind
		wantRetry time.Duration
		wantReset time.Time
	}{
		{
			"429 retry-after seconds",
			http.StatusTooManyRequests,
			errTestHeader("Retry-After", "45"),
			`{"message":"slow down"}`,
			RateLimited, 45 * time.Second, time.Time{},
		},
		{
			"429 retry-after HTTP date",
			http.StatusTooManyRequests,
			errTestHeader("Retry-After", at.Add(90*time.Second).Format(http.TimeFormat)),
			`{"message":"slow down"}`,
			RateLimited, 90 * time.Second, time.Time{},
		},
		{
			"429 missing retry-after defaults to 60s",
			http.StatusTooManyRequests,
			nil,
			`{"message":"slow down"}`,
			RateLimited, 60 * time.Second, time.Time{},
		},
		{
			"429 with reset header",
			http.StatusTooManyRequests,
			errTestHeader("Retry-After", "12", "X-RateLimit-Reset", resetHeader),
			`{"message":"slow down"}`,
			RateLimited, 12 * time.Second, resetAt,
		},
		{
			"403 retry-after seconds",
			http.StatusForbidden,
			errTestHeader("Retry-After", "5"),
			`{"message":"slow down"}`,
			RateLimited, 5 * time.Second, time.Time{},
		},
		{
			"403 retry-after HTTP date",
			http.StatusForbidden,
			errTestHeader("Retry-After", at.Add(30*time.Second).Format(http.TimeFormat)),
			`{"message":"slow down"}`,
			RateLimited, 30 * time.Second, time.Time{},
		},
		{
			"403 secondary marker missing retry-after defaults to 60s",
			http.StatusForbidden,
			nil,
			`{"message":"You have triggered an abuse detection mechanism."}`,
			RateLimited, 60 * time.Second, time.Time{},
		},
		{
			"403 primary parses Unix reset seconds",
			http.StatusForbidden,
			errTestHeader("X-RateLimit-Remaining", "0", "X-RateLimit-Reset", resetHeader),
			`{"message":"API rate limit exceeded for user"}`,
			RateLimited, 0, resetAt,
		},
		{
			"403 secondary includes reset header",
			http.StatusForbidden,
			errTestHeader("Retry-After", "20", "X-RateLimit-Reset", resetHeader),
			`{"message":"slow down"}`,
			RateLimited, 20 * time.Second, resetAt,
		},
		{
			"403 invalid retry-after falls back to 60s",
			http.StatusForbidden,
			errTestHeader("Retry-After", "tomorrow"),
			`{"message":"slow down"}`,
			RateLimited, 60 * time.Second, time.Time{},
		},
		{
			"403 invalid reset header leaves zero time",
			http.StatusForbidden,
			errTestHeader("X-RateLimit-Remaining", "0", "X-RateLimit-Reset", "not-a-number"),
			`{"message":"API rate limit exceeded"}`,
			RateLimited, 0, time.Time{},
		},
		{
			"401 ignores retry headers",
			http.StatusUnauthorized,
			errTestHeader("Retry-After", "9", "X-RateLimit-Reset", resetHeader),
			`{"message":"Bad credentials"}`,
			Auth, 0, time.Time{},
		},
		{
			"422 ignores retry headers",
			http.StatusUnprocessableEntity,
			errTestHeader("Retry-After", "9", "X-RateLimit-Reset", resetHeader),
			`{"message":"Validation Failed"}`,
			GitHub, 0, time.Time{},
		},
		{
			"500 ignores retry headers",
			http.StatusInternalServerError,
			errTestHeader("Retry-After", "9", "X-RateLimit-Reset", resetHeader),
			`{"message":"boom"}`,
			GitHub, 0, time.Time{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyHTTP(tc.status, tc.header, []byte(tc.body), at)
			if err.Kind != tc.wantKind {
				t.Errorf("Kind = %q, want %q", err.Kind, tc.wantKind)
			}
			if err.RetryAfter != tc.wantRetry {
				t.Errorf("RetryAfter = %v, want %v", err.RetryAfter, tc.wantRetry)
			}
			if tc.wantReset.IsZero() {
				if !err.ResetAt.IsZero() {
					t.Errorf("ResetAt = %v, want zero", err.ResetAt)
				}
			} else if !err.ResetAt.Equal(tc.wantReset) {
				t.Errorf("ResetAt = %v, want %v", err.ResetAt, tc.wantReset)
			}
			if err.Status != tc.status {
				t.Errorf("Status = %d, want %d", err.Status, tc.status)
			}
		})
	}
}

// TestClassifyMessageHandling checks message extraction, fallbacks, and case-insensitive headers.
func TestClassifyMessageHandling(t *testing.T) {
	at := errTestTime()

	t.Run("JSON message is preserved", func(t *testing.T) {
		err := classifyHTTP(http.StatusConflict, nil, []byte(`{"message":"head has moved"}`), at)
		if err.Message != "head has moved" {
			t.Errorf("Message = %q, want %q", err.Message, "head has moved")
		}
	})

	t.Run("plain text body becomes message", func(t *testing.T) {
		err := classifyHTTP(http.StatusNotFound, nil, []byte("  no such branch  \n"), at)
		if err.Message != "no such branch" {
			t.Errorf("Message = %q, want %q", err.Message, "no such branch")
		}
		if err.Kind != NotFound {
			t.Errorf("Kind = %q, want %q", err.Kind, NotFound)
		}
	})

	t.Run("empty body gets fallback message", func(t *testing.T) {
		err := classifyHTTP(http.StatusBadGateway, nil, nil, at)
		if err.Message == "" {
			t.Fatal("Message is empty")
		}
		if !strings.Contains(err.Message, "502") {
			t.Errorf("Message = %q, want it to mention 502", err.Message)
		}
		if err.Kind != GitHub {
			t.Errorf("Kind = %q, want %q", err.Kind, GitHub)
		}
	})

	t.Run("errors string is treated as a message", func(t *testing.T) {
		err := classifyHTTP(http.StatusUnprocessableEntity, nil, []byte(`{"message":"Validation Failed","errors":"not a fast forward"}`), at)
		if err.Kind != Conflict {
			t.Errorf("Kind = %q, want %q", err.Kind, Conflict)
		}
	})

	t.Run("non-canonical header keys are recognized", func(t *testing.T) {
		header := http.Header{
			"retry-after":           {"25"},
			"x-ratelimit-remaining": {"0"},
		}
		err := classifyHTTP(http.StatusForbidden, header, []byte(`{"message":"slow down"}`), at)
		if err.Kind != RateLimited || err.RetryAfter != 25*time.Second {
			t.Errorf("got Kind=%q RetryAfter=%v, want rate-limited 25s", err.Kind, err.RetryAfter)
		}
	})

	t.Run("nil header and nil body do not panic", func(t *testing.T) {
		err := classifyHTTP(http.StatusForbidden, nil, nil, at)
		if err.Kind != Auth {
			t.Errorf("Kind = %q, want %q", err.Kind, Auth)
		}
	})
}
