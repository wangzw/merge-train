package github

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const defaultSecondaryRetryAfter = 60 * time.Second

// Error returns a line containing the kind, non-zero HTTP status, and message.
func (e *Error) Error() string {
	if e == nil {
		return "github: <nil>"
	}
	var b strings.Builder
	b.WriteString("github ")
	if e.Kind != "" {
		b.WriteString(string(e.Kind))
	} else {
		b.WriteString("error")
	}
	if e.Status != 0 {
		fmt.Fprintf(&b, " (status %d)", e.Status)
	}
	if e.Message != "" {
		b.WriteString(": ")
		b.WriteString(e.Message)
	}
	return b.String()
}

// KindOf returns the Kind of the *Error in err's chain, or false when err does not wrap one.
func KindOf(err error) (Kind, bool) {
	var target *Error
	if errors.As(err, &target) && target != nil {
		return target.Kind, true
	}
	return "", false
}

type apiErrorEntry struct {
	resource string
	field    string
	code     string
	message  string
}

// classifyHTTP maps a GitHub response to an *Error. Callers handle status
// exceptions (such as 404 as success or 422 already-exists) before calling it.
func classifyHTTP(status int, header http.Header, body []byte, at time.Time) *Error {
	message, entries, plain := parseErrorBody(body)
	err := &Error{
		Kind:    GitHub,
		Status:  status,
		Message: message,
	}
	if err.Message == "" {
		err.Message = fallbackErrorMessage(status)
	}

	switch status {
	case http.StatusUnauthorized:
		err.Kind = Auth
	case http.StatusForbidden:
		if limited, retryAfter := classifyForbidden(header, message, entries, plain, at); limited {
			err.Kind = RateLimited
			err.RetryAfter = retryAfter
			err.ResetAt = parseResetAt(header)
		} else if hasProtectionMarker(entries, message, plain) {
			err.Kind = BranchProtected
		} else {
			err.Kind = Auth
		}
	case http.StatusNotFound, http.StatusGone:
		err.Kind = NotFound
	case http.StatusConflict:
		err.Kind = Conflict
	case http.StatusUnprocessableEntity:
		switch {
		case hasProtectionMarker(entries, message, plain):
			err.Kind = BranchProtected
		case hasNotFastForwardMarker(entries, message, plain):
			err.Kind = Conflict
		default:
			err.Kind = GitHub
		}
	case http.StatusTooManyRequests:
		err.Kind = RateLimited
		err.RetryAfter = secondaryRetryAfter(header, at)
		err.ResetAt = parseResetAt(header)
	}
	return err
}

func parseErrorBody(body []byte) (message string, entries []apiErrorEntry, plain string) {
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return "", nil, ""
	}
	var payload struct {
		Message string          `json:"message"`
		Errors  json.RawMessage `json:"errors"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return trimmed, nil, trimmed
	}
	return strings.TrimSpace(payload.Message), parseErrorEntries(payload.Errors), ""
}

func parseErrorEntries(raw json.RawMessage) []apiErrorEntry {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	switch trimmed[0] {
	case '[':
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil
		}
		entries := make([]apiErrorEntry, 0, len(items))
		for _, item := range items {
			if e, ok := parseErrorEntry(item); ok {
				entries = append(entries, e)
			}
		}
		return entries
	case '{':
		if e, ok := parseErrorEntry(trimmed); ok {
			return []apiErrorEntry{e}
		}
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return []apiErrorEntry{{message: s}}
		}
	}
	return nil
}

func parseErrorEntry(raw json.RawMessage) (apiErrorEntry, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return apiErrorEntry{}, false
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return apiErrorEntry{}, false
		}
		return apiErrorEntry{message: s}, true
	}
	var obj struct {
		Resource string `json:"resource"`
		Field    string `json:"field"`
		Code     string `json:"code"`
		Message  string `json:"message"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return apiErrorEntry{}, false
	}
	return apiErrorEntry{
		resource: obj.Resource,
		field:    obj.Field,
		code:     obj.Code,
		message:  obj.Message,
	}, true
}

func fallbackErrorMessage(status int) string {
	if text := http.StatusText(status); text != "" {
		return fmt.Sprintf("GitHub API returned %d %s", status, text)
	}
	return fmt.Sprintf("GitHub API returned status %d", status)
}

func classifyForbidden(header http.Header, message string, entries []apiErrorEntry, plain string, at time.Time) (bool, time.Duration) {
	if limited, wait := classifySecondaryLimit(http.StatusForbidden, header, message, entries, plain, at); limited {
		return true, wait
	}
	if remaining, ok := parseRemaining(header); ok && remaining == 0 {
		return true, 0
	}
	return false, 0
}

func classifySecondaryLimit(status int, header http.Header, message string, entries []apiErrorEntry, plain string, at time.Time) (bool, time.Duration) {
	switch status {
	case http.StatusTooManyRequests:
		return true, secondaryRetryAfter(header, at)
	case http.StatusForbidden:
		if raw := strings.TrimSpace(headerValue(header, "Retry-After")); raw != "" {
			if d, ok := parseRetryAfter(raw, at); ok {
				return true, d
			}
			return true, defaultSecondaryRetryAfter
		}
		if hasSecondaryRateLimitMarker(message, entries, plain) {
			return true, defaultSecondaryRetryAfter
		}
	}
	return false, 0
}

func secondaryRetryAfter(header http.Header, at time.Time) time.Duration {
	if raw := strings.TrimSpace(headerValue(header, "Retry-After")); raw != "" {
		if d, ok := parseRetryAfter(raw, at); ok {
			return d
		}
	}
	return defaultSecondaryRetryAfter
}

func headerValue(header http.Header, name string) string {
	if header == nil {
		return ""
	}
	if v := header.Get(name); v != "" {
		return v
	}
	for key, values := range header {
		if strings.EqualFold(key, name) {
			if len(values) > 0 {
				return values[0]
			}
			return ""
		}
	}
	return ""
}

func parseRetryAfter(value string, at time.Time) (time.Duration, bool) {
	v := strings.TrimSpace(value)
	if v == "" {
		return 0, false
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		if secs < 0 {
			secs = 0
		}
		return time.Duration(secs) * time.Second, true
	}
	if when, err := http.ParseTime(v); err == nil {
		d := when.Sub(at)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}

func parseResetAt(header http.Header) time.Time {
	raw := strings.TrimSpace(headerValue(header, "X-RateLimit-Reset"))
	if raw == "" {
		return time.Time{}
	}
	secs, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || secs <= 0 {
		return time.Time{}
	}
	return time.Unix(secs, 0)
}

func parseRemaining(header http.Header) (int64, bool) {
	raw := strings.TrimSpace(headerValue(header, "X-RateLimit-Remaining"))
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func markerTexts(message string, entries []apiErrorEntry, plain string) []string {
	texts := make([]string, 0, 2+len(entries))
	if message != "" {
		texts = append(texts, message)
	}
	if plain != "" {
		texts = append(texts, plain)
	}
	for _, e := range entries {
		if e.message != "" {
			texts = append(texts, e.message)
		}
	}
	return texts
}

func hasSecondaryRateLimitMarker(message string, entries []apiErrorEntry, plain string) bool {
	for _, text := range markerTexts(message, entries, plain) {
		lower := normalizeForMatch(text)
		if strings.Contains(lower, "secondary rate limit") || strings.Contains(lower, "abuse detection") {
			return true
		}
	}
	return false
}

func hasProtectionMarker(entries []apiErrorEntry, message, plain string) bool {
	for _, e := range entries {
		if strings.EqualFold(e.resource, "ProtectedBranch") || strings.EqualFold(e.resource, "RepositoryRule") {
			return true
		}
		if strings.EqualFold(e.code, "protected") || strings.EqualFold(e.code, "rule_violation") {
			return true
		}
	}
	for _, text := range markerTexts(message, entries, plain) {
		if mentionsProtectedBranch(text) {
			return true
		}
	}
	return false
}

func mentionsProtectedBranch(text string) bool {
	lower := strings.ToLower(text)
	for _, marker := range []string{
		"protected branch",
		"branch is protected",
		"branch protection",
		"protected ref",
		"ref is protected",
		"repository rule",
		"repository ruleset",
		"must be made through a pull request",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return mentionsRequiredStatusCheckProtection(text)
}

func mentionsRequiredStatusCheckProtection(text string) bool {
	normalized := normalizeForMatch(text)
	if !strings.Contains(normalized, "required status check") {
		return false
	}
	for _, marker := range []string{
		"is failing",
		"is expected",
		"is queued",
		"is pending",
		"is not complete",
		"must pass",
		"must succeed",
		"has not passed",
		"have not passed",
		"not passing",
		"not passed",
	} {
		if strings.Contains(normalized, marker) {
			return true
		}
	}
	return false
}

func isPlanLimitedForbidden(err error) bool {
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr == nil {
		return false
	}
	if apiErr.Status != http.StatusForbidden || apiErr.Kind != Auth {
		return false
	}
	return mentionsPlanLimit(apiErr.Message)
}

func mentionsPlanLimit(message string) bool {
	if message == "" {
		return false
	}
	lower := strings.ToLower(message)
	for _, reject := range []string{
		"<", ">", "&lt;", "&gt;", "://", "http:", "https:", "www.",
		"forbidden", "saml", "admin", "not accessible", "unauthorized",
		"permission", "docs.github.com",
	} {
		if strings.Contains(lower, reject) {
			return false
		}
	}
	normalized := strings.Join(strings.Fields(lower), " ")
	normalized = strings.TrimSuffix(normalized, ".")
	switch normalized {
	case "upgrade to github pro or make this repository public to enable this feature",
		"make this repository public to enable this feature":
		return true
	default:
		return false
	}
}

func hasNotFastForwardMarker(entries []apiErrorEntry, message, plain string) bool {
	if mentionsNotFastForward(message) || mentionsNotFastForward(plain) {
		return true
	}
	for _, e := range entries {
		if mentionsFastForwardCode(e.code) || mentionsNotFastForward(e.message) {
			return true
		}
	}
	return false
}

func mentionsFastForwardCode(code string) bool {
	if code == "" {
		return false
	}
	normalized := strings.ToLower(strings.ReplaceAll(code, "-", "_"))
	return strings.Contains(normalized, "fast_forward") || strings.Contains(normalized, "fastforward")
}

func mentionsNotFastForward(text string) bool {
	if text == "" {
		return false
	}
	normalized := normalizeForMatch(text)
	for _, phrase := range []string{"fast forward", "fastforward"} {
		search := 0
		for {
			rel := strings.Index(normalized[search:], phrase)
			if rel < 0 {
				break
			}
			idx := search + rel
			start := idx - 48
			if start < 0 {
				start = 0
			}
			if containsNegation(normalized[start:idx]) {
				return true
			}
			end := idx + len(phrase) + 32
			if end > len(normalized) {
				end = len(normalized)
			}
			if containsPostFailure(normalized[idx+len(phrase) : end]) {
				return true
			}
			search = idx + len(phrase)
		}
	}
	return false
}

func normalizeForMatch(text string) string {
	lower := strings.ToLower(text)
	replaced := strings.NewReplacer("-", " ", "_", " ", "’", "'", "‘", "'").Replace(lower)
	return strings.Join(strings.Fields(replaced), " ")
}

func containsNegation(before string) bool {
	for _, raw := range strings.Fields(before) {
		tok := strings.TrimRight(raw, ",.:;!?()[]\"")
		switch tok {
		case "not", "non", "no", "cannot", "can't", "cant", "isn't", "isnt",
			"wasn't", "wasnt", "doesn't", "doesnt", "never", "without",
			"unable", "failed", "refused", "denied", "must", "expected",
			"required", "require", "requires", "need", "needs":
			return true
		}
		if strings.Contains(tok, "n't") {
			return true
		}
	}
	return false
}

func containsPostFailure(after string) bool {
	for _, marker := range []string{
		"not allowed", "not possible", "not permitted", "is not", "was not",
		"failed", "rejected", "denied", "required", "impossible", "invalid", "refused",
	} {
		if strings.Contains(after, marker) {
			return true
		}
	}
	return false
}
