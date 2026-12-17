package github

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
)

const (
	maxRequestAttempts = 3
	maxRedirectHops    = 10
)

func purposeForMethod(method string) requestPurpose {
	switch method {
	case "UpdateRef", "DeleteBranch", "CancelRun", "CloseCheckRequest":
		return emergency
	case "EnsureCheckRequest", "RerunFailedJobs":
		return write
	case "Runners", "InProgressJobs", "WorkflowRunAttempt":
		return discovery
	case "BranchHead", "JobLog", "CheckRuns", "CommitStatuses", "WorkflowRuns",
		"WorkflowRun", "RunJobs", "RequiredChecks", "CompareCommits":
		return judgment
	default:
		return judgment
	}
}

func (v *clientView) token(ctx context.Context) (string, error) {
	token, err := v.factory.tokens.Token(ctx)
	if err != nil {
		return "", &Error{Kind: Auth, Message: "GitHub token unavailable"}
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", &Error{Kind: Auth, Message: "GitHub token unavailable"}
	}
	return token, nil
}

func (v *clientView) acquire(ctx context.Context, method string) (*waiter, error) {
	probe, err := v.factory.gate.acquireProbe(ctx, purposeForMethod(method), v.tick)
	if err == nil {
		return probe, nil
	}
	if errors.Is(err, errBudgetExhausted) {
		return nil, &Error{Kind: RateLimited, Message: "request budget exhausted"}
	}
	var waitErr *rateLimitDeadlineError
	if errors.As(err, &waitErr) && waitErr != nil {
		return nil, &Error{
			Kind:       RateLimited,
			Status:     0,
			Message:    "GitHub rate limit exceeded",
			RetryAfter: waitErr.retryAfter,
			ResetAt:    waitErr.resetAt,
		}
	}
	if errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		return nil, &Error{Kind: GitHub, Status: 0, Message: "GitHub request timed out"}
	}
	return nil, err
}

func (f *factory) buildURL(path string, query url.Values) (*url.URL, error) {
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	raw := f.baseURL + path
	if encoded := query.Encode(); encoded != "" {
		raw += "?" + encoded
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, &Error{Kind: GitHub, Message: "invalid request URL"}
	}
	return parsed, nil
}

func (f *factory) applyHeaders(req *http.Request, token string, includeAuth bool) {
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", f.userAgent)
	if includeAuth {
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-GitHub-Api-Version", f.apiVersion)
	}
}

func newHTTPRequest(ctx context.Context, method, rawURL string, body []byte) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	return http.NewRequestWithContext(ctx, method, rawURL, reader)
}

func isNetTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func (v *clientView) mapTransportError(ctx, reqCtx context.Context, err error, token string, status int) (error, bool) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err(), false
	}
	if errors.Is(err, context.Canceled) && ctx.Err() == nil {
		return context.Canceled, false
	}
	timedOut := errors.Is(ctx.Err(), context.DeadlineExceeded) ||
		errors.Is(reqCtx.Err(), context.DeadlineExceeded) ||
		errors.Is(err, context.DeadlineExceeded) ||
		isNetTimeout(err)
	if timedOut {
		mapped := scrubError(&Error{Kind: GitHub, Status: status, Message: "GitHub request timed out"}, token)
		return mapped, ctx.Err() == nil
	}
	message := "GitHub request failed"
	if err != nil {
		message = err.Error()
	}
	mapped := scrubError(&Error{Kind: GitHub, Status: status, Message: message}, token)
	return mapped, ctx.Err() == nil
}

func scrubError(err *Error, token string) *Error {
	if err == nil || token == "" {
		return err
	}
	if err.Message != "" {
		err.Message = strings.ReplaceAll(err.Message, token, "[redacted]")
	}
	if err.CurrentHead != "" {
		err.CurrentHead = strings.ReplaceAll(err.CurrentHead, token, "[redacted]")
	}
	return err
}

func scrubTokens(err *Error, tokens ...string) *Error {
	if err == nil {
		return nil
	}
	for _, token := range tokens {
		err = scrubError(err, token)
	}
	return err
}

func (v *clientView) sendHTTP(ctx context.Context, client *http.Client, method, rawURL string, body []byte, token, ifNoneMatch string) (httpResponse, error, bool) {
	requestURL, parseErr := url.Parse(rawURL)
	if parseErr != nil || !sameOrigin(requestURL, v.factory.baseURLParsed) {
		return httpResponse{}, &Error{Kind: GitHub, Message: "request URL is outside the configured GitHub origin"}, false
	}
	reqCtx, cancel := context.WithTimeout(ctx, v.factory.requestTimeout)
	defer cancel()
	req, err := newHTTPRequest(reqCtx, method, rawURL, body)
	if err != nil {
		mapped := scrubError(&Error{Kind: GitHub, Message: "invalid request: " + err.Error()}, token)
		return httpResponse{}, mapped, false
	}
	v.factory.applyHeaders(req, token, true)
	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		mapped, retryable := v.mapTransportError(ctx, reqCtx, err, token, 0)
		return httpResponse{}, mapped, retryable
	}
	bodyBytes, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		mapped, retryable := v.mapTransportError(ctx, reqCtx, readErr, token, resp.StatusCode)
		return httpResponse{
			Status: resp.StatusCode,
			Header: resp.Header.Clone(),
			Body:   bodyBytes,
			token:  token,
		}, mapped, retryable
	}
	return httpResponse{
		Status: resp.StatusCode,
		Header: resp.Header.Clone(),
		Body:   bodyBytes,
		token:  token,
	}, nil, false
}

type tailResult struct {
	text      string
	status    int
	outcomeOK bool
	err       error
	retryable bool
}

func (v *clientView) getTail(ctx context.Context, method, path string, maxBytes int64) (string, error) {
	if maxBytes <= 0 {
		return "", nil
	}
	initialURL, err := v.factory.buildURL(path, nil)
	if err != nil {
		return "", err
	}
	for attempt := 0; attempt < maxRequestAttempts; attempt++ {
		token, err := v.token(ctx)
		if err != nil {
			return "", err
		}
		probe, err := v.acquire(ctx, method)
		if err != nil {
			return "", err
		}
		timer := v.beginRequest(method)
		result := v.attemptTail(ctx, initialURL, token, maxBytes, probe)
		end := v.factory.now()
		timer.finish(result.outcomeOK, end)
		if result.err == nil {
			return result.text, nil
		}
		if errors.Is(result.err, context.Canceled) {
			return "", result.err
		}
		if result.retryable && attempt+1 < maxRequestAttempts {
			continue
		}
		return "", result.err
	}
	return "", &Error{Kind: GitHub, Message: "GitHub request failed"}
}

func originOf(u *url.URL) string {
	return canonicalOrigin(u)
}

func canonicalOrigin(u *url.URL) string {
	if u == nil {
		return ""
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if port == "" {
		switch scheme {
		case "https":
			port = "443"
		case "http":
			port = "80"
		}
	}
	return scheme + "://" + net.JoinHostPort(host, port)
}

func sameOrigin(a, b *url.URL) bool {
	if a == nil || b == nil || a.Scheme == "" || a.Host == "" || b.Scheme == "" || b.Host == "" {
		return false
	}
	scheme := strings.ToLower(a.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	if !strings.EqualFold(a.Scheme, b.Scheme) {
		return false
	}
	return canonicalOrigin(a) == canonicalOrigin(b)
}

func (v *clientView) attemptTail(ctx context.Context, initialURL *url.URL, token string, maxBytes int64, probe *waiter) tailResult {
	current := initialURL
	initialOrigin := originOf(initialURL)
	redirects := 0
	for {
		reqCtx, cancel := context.WithTimeout(ctx, v.factory.requestTimeout)
		req, err := newHTTPRequest(reqCtx, http.MethodGet, current.String(), nil)
		if err != nil {
			cancel()
			mapped := scrubError(&Error{Kind: GitHub, Message: "invalid request: " + err.Error()}, token)
			return tailResult{err: mapped}
		}
		v.factory.applyHeaders(req, token, originOf(current) == initialOrigin)
		resp, err := v.factory.noRedirectClient.Do(req)
		if err != nil {
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			mapped, retryable := v.mapTransportError(ctx, reqCtx, err, token, 0)
			cancel()
			if errors.Is(mapped, context.Canceled) {
				v.factory.gate.recordAborted(probe)
			} else {
				v.factory.gate.recordTransportError()
			}
			return tailResult{err: mapped, retryable: retryable}
		}
		if resp.StatusCode == http.StatusFound {
			location := headerValue(resp.Header, "Location")
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			cancel()
			now := v.factory.now()
			v.factory.gate.observeResponse(resp.StatusCode, resp.Header, nil, now)
			if location == "" {
				classified := scrubError(classifyHTTP(resp.StatusCode, resp.Header, nil, now), token)
				return tailResult{status: resp.StatusCode, outcomeOK: false, err: classified}
			}
			if redirects >= maxRedirectHops {
				return tailResult{
					status: resp.StatusCode,
					err:    &Error{Kind: GitHub, Status: resp.StatusCode, Message: "too many redirects"},
				}
			}
			ref, err := url.Parse(location)
			if err != nil {
				return tailResult{
					status: resp.StatusCode,
					err:    &Error{Kind: GitHub, Status: resp.StatusCode, Message: "invalid redirect location"},
				}
			}
			next := current.ResolveReference(ref)
			if next.Scheme == "" || next.Host == "" {
				return tailResult{
					status: resp.StatusCode,
					err:    &Error{Kind: GitHub, Status: resp.StatusCode, Message: "invalid redirect location"},
				}
			}
			redirects++
			current = next
			continue
		}
		return v.finishTailResponse(ctx, reqCtx, cancel, resp, token, maxBytes, probe)
	}
}

func (v *clientView) finishTailResponse(ctx, reqCtx context.Context, cancel context.CancelFunc, resp *http.Response, token string, maxBytes int64, probe *waiter) tailResult {
	status := resp.StatusCode
	var (
		text           string
		bodyForObserve []byte
		readErr        error
	)
	if status >= 200 && status < 300 {
		text, readErr = readTail(resp.Body, maxBytes)
	} else {
		bodyForObserve, readErr = io.ReadAll(resp.Body)
	}
	_ = resp.Body.Close()
	if readErr != nil {
		mapped, transportRetryable := v.mapTransportError(ctx, reqCtx, readErr, token, status)
		cancel()
		if errors.Is(mapped, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
			v.factory.gate.recordAborted(probe)
			return tailResult{status: status, outcomeOK: false, err: mapped}
		}
		if status >= 200 && status < 300 {
			v.factory.gate.recordTransportError()
			return tailResult{
				status:    status,
				outcomeOK: false,
				err:       mapped,
				retryable: transportRetryable,
			}
		}
		now := v.factory.now()
		v.factory.gate.observeResponse(status, resp.Header, bodyForObserve, now)
		classified := scrubError(classifyHTTP(status, resp.Header, bodyForObserve, now), token)
		return tailResult{
			status:    status,
			outcomeOK: false,
			err:       classified,
			retryable: status >= 500 && transportRetryable,
		}
	}
	now := v.factory.now()
	cancel()
	v.factory.gate.observeResponse(status, resp.Header, bodyForObserve, now)
	outcomeOK := requestOutcomeOK(status)
	if status >= 200 && status < 300 {
		return tailResult{text: text, status: status, outcomeOK: true}
	}
	classified := scrubError(classifyHTTP(status, resp.Header, bodyForObserve, now), token)
	return tailResult{
		status:    status,
		outcomeOK: outcomeOK,
		err:       classified,
		retryable: status >= 500,
	}
}

func readTail(r io.Reader, maxBytes int64) (string, error) {
	if maxBytes <= 0 {
		return "", nil
	}
	maxInt := int64(int(^uint(0) >> 1))
	limit := maxBytes
	if limit > maxInt {
		limit = maxInt
	}
	initialCap := int64(32 * 1024)
	if limit < initialCap {
		initialCap = limit
	}
	chunk := make([]byte, 32*1024)
	tail := make([]byte, 0, int(initialCap))
	for {
		n, err := r.Read(chunk)
		if n > 0 {
			part := chunk[:n]
			partLen := int64(len(part))
			if partLen >= limit {
				tail = append(tail[:0], part[len(part)-int(limit):]...)
			} else {
				if total := int64(len(tail)) + partLen; total > limit {
					drop := int(total - limit)
					copy(tail, tail[drop:])
					tail = tail[:len(tail)-drop]
				}
				tail = append(tail, part...)
			}
		}
		if err == io.EOF {
			return string(tail), nil
		}
		if err != nil {
			return "", err
		}
	}
}
