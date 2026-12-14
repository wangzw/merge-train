package github

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"time"
)

func captureRequest(r *http.Request, seq int, at time.Time) (Request, []byte) {
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	if body == nil {
		body = []byte{}
	}
	rawQuery := r.URL.Query()
	query := make(map[string][]string, len(rawQuery))
	for k, values := range rawQuery {
		query[k] = append([]string(nil), values...)
	}
	return Request{
		Seq:     seq,
		Method:  r.Method,
		Path:    r.URL.Path,
		Query:   query,
		Headers: r.Header.Clone(),
		Body:    append([]byte(nil), body...),
		At:      at,
	}, body
}

func matchEndpointPattern(spec, method, path string) bool {
	fields := strings.Fields(spec)
	if len(fields) != 2 {
		return false
	}
	if !strings.EqualFold(fields[0], method) {
		return false
	}
	_, ok := matchPathPattern(fields[1], path)
	return ok
}

func matchPathPattern(pattern, path string) (map[string]string, bool) {
	patternSegments := splitPath(pattern)
	pathSegments := splitPath(path)
	params := make(map[string]string)
	if !matchSegments(patternSegments, pathSegments, 0, 0, params) {
		return nil, false
	}
	return params, true
}

func matchSegments(pattern, path []string, pi, si int, params map[string]string) bool {
	if pi == len(pattern) {
		return si == len(path)
	}
	segment := pattern[pi]
	if name, ok := placeholderName(segment); ok {
		if multiSegmentPlaceholder(name) {
			for end := si + 1; end <= len(path); end++ {
				if path[end-1] == "" {
					break
				}
				params[name] = strings.Join(path[si:end], "/")
				if matchSegments(pattern, path, pi+1, end, params) {
					return true
				}
			}
			delete(params, name)
			return false
		}
		if si >= len(path) || path[si] == "" {
			return false
		}
		params[name] = path[si]
		if matchSegments(pattern, path, pi+1, si+1, params) {
			return true
		}
		delete(params, name)
		return false
	}
	if si >= len(path) || segment != path[si] {
		return false
	}
	return matchSegments(pattern, path, pi+1, si+1, params)
}

func placeholderName(segment string) (string, bool) {
	if len(segment) < 3 || segment[0] != '{' || segment[len(segment)-1] != '}' {
		return "", false
	}
	name := segment[1 : len(segment)-1]
	if name == "" || strings.ContainsAny(name, "{}") {
		return "", false
	}
	return name, true
}

func multiSegmentPlaceholder(name string) bool {
	switch name {
	case "branch", "ref", "target":
		return true
	default:
		return false
	}
}

func splitPath(path string) []string {
	trimmed := strings.TrimPrefix(path, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}
