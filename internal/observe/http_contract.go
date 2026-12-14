package observe

import (
	"fmt"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/wangzw/merge-train/internal/problem"
)

const (
	observeHeaderSchema       = "X-Observe-Schema"
	observeHeaderCursor       = "X-Observe-Cursor"
	observeHeaderCacheControl = "Cache-Control"
	observeHeaderETag         = "ETag"
	observeHeaderRetryAfter   = "Retry-After"

	observeCacheControlValue = "no-store"
	observeRetryAfterValue   = "1"

	observeJSONMediaType    = "application/json; charset=utf-8"
	observeMetricsMediaType = "text/plain; version=0.0.4; charset=utf-8"
)

const (
	observeInvalidRequestType        = "invalid-request"
	observeNotFoundType              = "not-found"
	observeCursorExpiredType         = "cursor-expired"
	observeDependencyUnavailableType = "dependency-unavailable"
	observeConfigErrorType           = "config-error"
)

var (
	causeQueryPattern      = regexp.MustCompile(`\?[^\s"'<>]*`)
	causeUserInfoPattern   = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://)[^/\s@]+@`)
	causeCredentialPattern = regexp.MustCompile(`(?i)\b(token|access_token|api_key|apikey|x-api-key|password|passwd|secret|authorization)\s*[=:]\s*(?:(?:Bearer|Basic)\s+)?("[^"]*"|[^\s,;]+)`)
	causeBearerPattern     = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+`)
)

func negotiateObserveAccept(accept string) *problem.Error {
	accept = strings.TrimSpace(accept)
	if accept == "" {
		return nil
	}
	sawObserve := false
	for _, item := range splitQuotedList(accept) {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		mediaType, params, err := mime.ParseMediaType(item)
		if err != nil {
			base := item
			if index := strings.IndexByte(base, ';'); index >= 0 {
				base = base[:index]
			}
			if strings.EqualFold(strings.TrimSpace(base), observeAcceptMediaType) {
				sawObserve = true
			}
			continue
		}
		if !strings.EqualFold(mediaType, observeAcceptMediaType) {
			continue
		}
		if quality, hasQuality := params["q"]; hasQuality {
			if parsed, parseErr := strconv.ParseFloat(quality, 64); parseErr == nil && parsed <= 0 {
				continue
			}
		}
		sawObserve = true
		version, hasVersion := params["version"]
		if !hasVersion || version == "1" {
			return nil
		}
	}
	if sawObserve {
		return &problem.Error{
			Status: http.StatusNotAcceptable,
			Type:   problem.ProblemTypePrefix + observeInvalidRequestType,
			Title:  http.StatusText(http.StatusNotAcceptable),
			Detail: "unsupported observe API version",
			Ext:    problem.Extensions{"supported_schemas": []string{observeSchema}},
		}
	}
	return nil
}

func errInvalidRequest(detail string, ext problem.Extensions) *problem.Error {
	return observeProblem(http.StatusBadRequest, observeInvalidRequestType, detail, ext, nil)
}

func errNotFound(detail string) *problem.Error {
	return observeProblem(http.StatusNotFound, observeNotFoundType, detail, nil, nil)
}

func errDependencyUnavailable(detail string, ext problem.Extensions) *problem.Error {
	return observeProblem(
		http.StatusServiceUnavailable,
		observeDependencyUnavailableType,
		detail,
		ext,
		map[string]string{observeHeaderRetryAfter: observeRetryAfterValue},
	)
}

func errRuntimeConfig(detail string) *problem.Error {
	return observeProblem(http.StatusInternalServerError, observeConfigErrorType, detail, nil, nil)
}

var endpointInErrorPattern = regexp.MustCompile(`endpoint "([^"]+)"`)

func runtimeConfigDetail(endpoint string, err error) string {
	if endpoint == "" && err != nil {
		if match := endpointInErrorPattern.FindStringSubmatch(err.Error()); len(match) == 2 {
			endpoint = match[1]
		}
	}
	if endpoint != "" {
		return fmt.Sprintf("observe train endpoint %q is not declared", endpoint)
	}
	return "observe train endpoint is not declared"
}

func normalizeAcceptHeader(request *http.Request) {
	if request == nil {
		return
	}
	values := request.Header.Values("Accept")
	if len(values) > 1 {
		request.Header.Set("Accept", strings.Join(values, ", "))
	}
}

func observeProblem(status int, code, detail string, ext problem.Extensions, headers map[string]string) *problem.Error {
	return &problem.Error{
		Status:  status,
		Type:    problem.ProblemTypePrefix + code,
		Title:   http.StatusText(status),
		Detail:  detail,
		Ext:     ext,
		Headers: headers,
	}
}

func causeText(err error) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	message = causeUserInfoPattern.ReplaceAllString(message, "$1")
	message = causeQueryPattern.ReplaceAllString(message, "")
	message = causeBearerPattern.ReplaceAllString(message, "Bearer [redacted]")
	message = causeCredentialPattern.ReplaceAllString(message, "$1=[redacted]")
	return strings.Join(strings.Fields(message), " ")
}

func etagFor(target string, cursor int64, observedAt time.Time) string {
	escaped := strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(target)
	return `"` + escaped + "-" + strconv.FormatInt(cursor, 10) + "-" + strconv.FormatInt(observedAt.Unix(), 10) + `"`
}

func etagMatches(ifNoneMatch, etag string) bool {
	if strings.TrimSpace(ifNoneMatch) == "" {
		return false
	}
	etag = stripWeakETag(strings.TrimSpace(etag))
	for _, candidate := range splitQuotedList(ifNoneMatch) {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" {
			return true
		}
		if stripWeakETag(candidate) == etag {
			return true
		}
	}
	return false
}

func stripWeakETag(value string) string {
	if strings.HasPrefix(value, "W/") || strings.HasPrefix(value, "w/") {
		return strings.TrimSpace(value[2:])
	}
	return value
}

func withObserveCursor(reply speedhttp.Reply, cursor int64) speedhttp.Reply {
	return speedhttp.WithHeaders(reply, speedhttp.HeaderValue{
		Name:  observeHeaderCursor,
		Value: strconv.FormatInt(cursor, 10),
	})
}

func withObserveETag(reply speedhttp.Reply, etag string) speedhttp.Reply {
	return speedhttp.WithHeaders(reply, speedhttp.HeaderValue{
		Name:  observeHeaderETag,
		Value: etag,
	})
}

func withObserveTrainHeaders(reply speedhttp.Reply, etag string, cursor int64) speedhttp.Reply {
	return speedhttp.WithHeaders(reply,
		speedhttp.HeaderValue{Name: observeHeaderETag, Value: etag},
		speedhttp.HeaderValue{Name: observeHeaderCursor, Value: strconv.FormatInt(cursor, 10)},
	)
}

func splitQuotedList(value string) []string {
	var parts []string
	start := 0
	inQuotes := false
	escaped := false
	for index := 0; index < len(value); index++ {
		char := value[index]
		if escaped {
			escaped = false
			continue
		}
		if inQuotes {
			switch char {
			case '\\':
				escaped = true
			case '"':
				inQuotes = false
			}
			continue
		}
		switch char {
		case '"':
			inQuotes = true
		case ',':
			parts = append(parts, value[start:index])
			start = index + 1
		}
	}
	return append(parts, value[start:])
}
