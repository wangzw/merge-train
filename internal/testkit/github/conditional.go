package github

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

type listPage struct {
	Total  int
	Render func(offset, limit int) any
}

const (
	defaultPerPage = 30
	maxPerPage     = 100
)

func paginationParams(r *http.Request) (perPage int, page int64) {
	query := r.URL.Query()
	perPage = defaultPerPage
	if raw := query.Get("per_page"); raw != "" {
		if value, err := strconv.Atoi(raw); err == nil && value > 0 {
			perPage = value
		}
	}
	if perPage > maxPerPage {
		perPage = maxPerPage
	}
	page = 1
	if raw := query.Get("page"); raw != "" {
		if value, err := strconv.ParseInt(raw, 10, 64); err == nil && value > 0 {
			page = value
		}
	}
	maxPage := int64(math.MaxInt64) / int64(perPage)
	if page > maxPage {
		page = maxPage
	}
	return perPage, page
}

func paginateList(r *http.Request, list *listPage, abnormalAfter int) ([]byte, string, error) {
	perPage, page := paginationParams(r)
	total := list.Total
	offset64 := (page - 1) * int64(perPage)
	offset := total
	if offset64 < int64(total) {
		offset = int(offset64)
	}
	body, err := json.Marshal(list.Render(offset, perPage))
	if err != nil {
		return nil, "", err
	}
	hasNext := offset64+int64(perPage) < int64(total)
	if abnormalAfter > 0 && page >= int64(abnormalAfter) {
		hasNext = true
	}
	hasPrev := page > 1
	return body, buildLinkHeader(r, page, hasPrev, hasNext), nil
}

func buildLinkHeader(r *http.Request, page int64, hasPrev, hasNext bool) string {
	if !hasPrev && !hasNext {
		return ""
	}
	parts := make([]string, 0, 2)
	if hasNext {
		parts = append(parts, fmt.Sprintf("<%s>; rel=\"next\"", pageURL(r, page+1)))
	}
	if hasPrev {
		parts = append(parts, fmt.Sprintf("<%s>; rel=\"prev\"", pageURL(r, page-1)))
	}
	return strings.Join(parts, ", ")
}

func pageURL(r *http.Request, page int64) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	query := r.URL.Query()
	query.Set("page", strconv.FormatInt(page, 10))
	u := url.URL{
		Scheme:   scheme,
		Host:     r.Host,
		Path:     r.URL.Path,
		RawQuery: query.Encode(),
	}
	return u.String()
}

func computeETag(status int, headers http.Header, body []byte, seed string) string {
	digest := sha256.New()
	fmt.Fprintf(digest, "%d\n", status)
	keys := make([]string, 0, len(headers))
	for key := range headers {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		fmt.Fprintf(digest, "%s:", key)
		for _, value := range headers[key] {
			fmt.Fprintf(digest, "%s\x00", value)
		}
		fmt.Fprint(digest, "\n")
	}
	digest.Write([]byte(seed))
	digest.Write([]byte{0})
	digest.Write(body)
	return `"` + hex.EncodeToString(digest.Sum(nil)) + `"`
}

func matchesIfNoneMatch(headerValue, etag string) bool {
	if headerValue == "" {
		return false
	}
	for _, part := range strings.Split(headerValue, ",") {
		candidate := strings.TrimSpace(part)
		if candidate == "*" {
			return true
		}
		if strings.HasPrefix(candidate, "W/") {
			candidate = strings.TrimSpace(strings.TrimPrefix(candidate, "W/"))
		}
		if candidate == etag {
			return true
		}
	}
	return false
}

func pickLatestCheckRuns(runs []CheckRun) []CheckRun {
	best := make(map[string]int, len(runs))
	for i, run := range runs {
		index, ok := best[run.Name]
		if !ok {
			best[run.Name] = i
			continue
		}
		current := runs[index]
		if run.StartedAt.After(current.StartedAt) ||
			(run.StartedAt.Equal(current.StartedAt) && run.ID > current.ID) {
			best[run.Name] = i
		}
	}
	out := make([]CheckRun, 0, len(best))
	for i, run := range runs {
		if best[run.Name] == i {
			out = append(out, cloneCheckRun(run))
		}
	}
	return out
}
