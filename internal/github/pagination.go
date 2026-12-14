package github

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	perPage      = 100
	maxListPages = 50
)

func (v *clientView) listJSON(ctx context.Context, method, path string, query url.Values, conditional bool, onPage func([]byte) error) error {
	return v.listJSONWithTokens(ctx, method, path, query, conditional, func(body []byte, _ string) error {
		if onPage == nil {
			return nil
		}
		return onPage(body)
	})
}

func (v *clientView) listJSONWithTokens(ctx context.Context, method, path string, query url.Values, conditional bool, onPage func([]byte, string) error) error {
	pageURL, err := v.factory.buildURL(path, withPerPage(query))
	if err != nil {
		return err
	}
	for page := 1; page <= maxListPages; page++ {
		result, err := v.getPage(ctx, method, pageURL, conditional)
		if err != nil {
			return err
		}
		if onPage != nil {
			if err := onPage(result.Body, result.token); err != nil {
				var classified *Error
				if errors.As(err, &classified) {
					return err
				}
				return scrubError(&Error{Kind: GitHub, Status: result.Status, Message: err.Error()}, result.token)
			}
		}
		nextRef := parseNextLink(result.Link)
		if nextRef == "" {
			return nil
		}
		if page == maxListPages {
			return &Error{Kind: GitHub, Message: "pagination exceeded 50 pages"}
		}
		nextURL, err := resolveNextLink(pageURL, nextRef)
		if err != nil {
			return scrubError(&Error{Kind: GitHub, Message: "invalid Link header: " + err.Error()}, result.token)
		}
		pageURL = withPerPageURL(nextURL)
	}
	return nil
}

func withPerPage(query url.Values) url.Values {
	out := make(url.Values, len(query)+1)
	for key, values := range query {
		out[key] = append([]string(nil), values...)
	}
	out.Set("per_page", strconv.Itoa(perPage))
	return out
}

func withPerPageURL(u *url.URL) *url.URL {
	clone := *u
	query := clone.Query()
	query.Set("per_page", strconv.Itoa(perPage))
	clone.RawQuery = query.Encode()
	return &clone
}

func resolveNextLink(current *url.URL, ref string) (*url.URL, error) {
	parsed, err := url.Parse(ref)
	if err != nil {
		return nil, errors.New("invalid URL syntax")
	}
	resolved := current.ResolveReference(parsed)
	if resolved.Scheme == "" || resolved.Host == "" {
		return nil, errors.New("missing host")
	}
	if !sameOrigin(current, resolved) {
		return nil, errors.New("cross-origin Link")
	}
	return resolved, nil
}

func linkHeader(header http.Header) string {
	var values []string
	for key, vals := range header {
		if strings.EqualFold(key, "Link") {
			values = append(values, vals...)
		}
	}
	if len(values) == 0 {
		return ""
	}
	if len(values) == 1 {
		return values[0]
	}
	return strings.Join(values, ", ")
}

func parseNextLink(header string) string {
	if strings.TrimSpace(header) == "" {
		return ""
	}
	for _, entry := range splitLinkEntries(header) {
		ref, rel, ok := parseLinkEntry(entry)
		if !ok || ref == "" {
			continue
		}
		for _, value := range strings.Fields(strings.ToLower(rel)) {
			if value == "next" {
				return ref
			}
		}
	}
	return ""
}

func splitLinkEntries(header string) []string {
	var entries []string
	start := 0
	inAngle := false
	inQuote := false
	for i := 0; i < len(header); i++ {
		c := header[i]
		if inQuote {
			if c == '\\' {
				i++
				continue
			}
			if c == '"' {
				inQuote = false
			}
			continue
		}
		if inAngle {
			if c == '>' {
				inAngle = false
			}
			continue
		}
		switch c {
		case '<':
			inAngle = true
		case '"':
			inQuote = true
		case ',':
			entries = append(entries, strings.TrimSpace(header[start:i]))
			start = i + 1
		}
	}
	if tail := strings.TrimSpace(header[start:]); tail != "" {
		entries = append(entries, tail)
	}
	return entries
}

func parseLinkEntry(entry string) (string, string, bool) {
	open := strings.IndexByte(entry, '<')
	closeIdx := strings.IndexByte(entry, '>')
	if open < 0 || closeIdx < open {
		return "", "", false
	}
	ref := strings.TrimSpace(entry[open+1 : closeIdx])
	rest := entry[closeIdx+1:]
	rel := ""
	for _, param := range strings.Split(rest, ";") {
		param = strings.TrimSpace(param)
		if param == "" {
			continue
		}
		key, value, found := strings.Cut(param, "=")
		if !found || !strings.EqualFold(strings.TrimSpace(key), "rel") {
			continue
		}
		value = strings.TrimSpace(value)
		value = strings.Trim(value, `"`)
		rel = value
	}
	return ref, rel, true
}
