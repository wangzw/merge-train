package github

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
)

type httpResponse struct {
	Status int
	Header http.Header
	Body   []byte

	token string
}

type pageResponse struct {
	Status int
	Header http.Header
	Body   []byte
	Link   string

	token string
}

func (v *clientView) getPage(ctx context.Context, method string, pageURL *url.URL, conditional bool, opts ...requestOption) (pageResponse, error) {
	options := resolveRequestOptions(opts)
	rawURL := pageURL.String()
	keyPath := pageURL.Path
	keyQuery := pageURL.Query()
	for attempt := 0; attempt < maxRequestAttempts; attempt++ {
		token, err := v.token(ctx)
		if err != nil {
			return pageResponse{}, err
		}
		probe, err := v.acquire(ctx, method)
		if err != nil {
			return pageResponse{}, err
		}
		var (
			key      string
			cached   cacheEntry
			hasCache bool
			ifNone   string
		)
		if conditional {
			key = cacheKey(token, http.MethodGet, keyPath, keyQuery)
			cached, hasCache = v.factory.cache.get(key)
			if hasCache && cached.ETag != "" {
				ifNone = cached.ETag
			}
		}
		timer := v.beginRequest(method)
		resp, sendErr, retryable := v.sendHTTP(ctx, v.factory.httpClient, http.MethodGet, rawURL, nil, token, ifNone)
		end := v.factory.now()
		if sendErr != nil {
			if errors.Is(sendErr, context.Canceled) {
				timer.finish(false, end)
				v.factory.gate.recordAborted(probe)
				return pageResponse{}, sendErr
			}
			if resp.Status >= 200 && resp.Status < 300 {
				timer.finish(false, end)
				v.factory.gate.recordTransportError()
				if retryable && attempt+1 < maxRequestAttempts {
					continue
				}
				return pageResponse{}, sendErr
			}
			if resp.Status != 0 {
				classified := scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, end), token)
				timer.finishOutcome(errorOutcome(classified, options), end)
				v.factory.gate.observeResponse(resp.Status, resp.Header, resp.Body, end)
				if resp.Status >= 500 && retryable && attempt+1 < maxRequestAttempts {
					continue
				}
				return pageResponse{}, classified
			}
			timer.finish(false, end)
			v.factory.gate.recordTransportError()
			if retryable && attempt+1 < maxRequestAttempts {
				continue
			}
			return pageResponse{}, sendErr
		}
		timer.finishOutcome(responseOutcome(resp.Status, resp.Header, resp.Body, end, options), end)
		v.factory.gate.observeResponse(resp.Status, resp.Header, resp.Body, end)

		if conditional && resp.Status == http.StatusNotModified {
			if !hasCache {
				return pageResponse{}, scrubError(
					&Error{Kind: GitHub, Status: resp.Status, Message: "received 304 without a cached response"},
					token,
				)
			}
			return pageResponse{
				Status: resp.Status,
				Header: resp.Header,
				Body:   cached.Body,
				Link:   cached.Link,
				token:  token,
			}, nil
		}

		if conditional {
			switch {
			case resp.Status >= 200 && resp.Status < 300:
				if etag := headerValue(resp.Header, "ETag"); etag != "" {
					v.factory.cache.put(key, cacheEntry{
						ETag: etag,
						Link: linkHeader(resp.Header),
						Body: resp.Body,
					})
				} else {
					v.factory.cache.delete(key)
				}
			case resp.Status == http.StatusNotFound:
				v.factory.cache.delete(key)
			}
		}

		if resp.Status >= 200 && resp.Status < 300 {
			return pageResponse{
				Status: resp.Status,
				Header: resp.Header,
				Body:   resp.Body,
				Link:   linkHeader(resp.Header),
				token:  token,
			}, nil
		}

		classified := scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, end), token)
		if classified.Kind == RateLimited {
			return pageResponse{}, classified
		}
		if resp.Status >= 500 && attempt+1 < maxRequestAttempts {
			continue
		}
		return pageResponse{}, classified
	}
	return pageResponse{}, &Error{Kind: GitHub, Message: "GitHub request failed"}
}

func (v *clientView) getJSON(ctx context.Context, method, path string, query url.Values, conditional bool, out any, opts ...requestOption) error {
	_, err := v.getJSONToken(ctx, method, path, query, conditional, out, opts...)
	return err
}

func (v *clientView) getJSONToken(ctx context.Context, method, path string, query url.Values, conditional bool, out any, opts ...requestOption) (string, error) {
	pageURL, err := v.factory.buildURL(path, query)
	if err != nil {
		return "", err
	}
	page, err := v.getPage(ctx, method, pageURL, conditional, opts...)
	if err != nil {
		return "", err
	}
	if out == nil {
		return page.token, nil
	}
	if err := json.Unmarshal(page.Body, out); err != nil {
		return page.token, scrubError(&Error{Kind: GitHub, Status: page.Status, Message: "decode response: " + err.Error()}, page.token)
	}
	return page.token, nil
}

func (v *clientView) buildWriteRequest(path string, query url.Values, body any) (string, []byte, error) {
	requestURL, err := v.factory.buildURL(path, query)
	if err != nil {
		return "", nil, err
	}
	var bodyBytes []byte
	if body != nil {
		bodyBytes, err = json.Marshal(body)
		if err != nil {
			return "", nil, &Error{Kind: GitHub, Message: "encode request body: " + err.Error()}
		}
	}
	return requestURL.String(), bodyBytes, nil
}

func (v *clientView) doWrite(ctx context.Context, method, httpMethod, path string, query url.Values, body any, retry bool) (httpResponse, error) {
	rawURL, bodyBytes, err := v.buildWriteRequest(path, query, body)
	if err != nil {
		return httpResponse{}, err
	}
	attempts := 1
	if retry {
		attempts = maxRequestAttempts
	}
	var last httpResponse
	for attempt := 0; attempt < attempts; attempt++ {
		token, err := v.token(ctx)
		if err != nil {
			return httpResponse{}, err
		}
		probe, err := v.acquire(ctx, method)
		if err != nil {
			return httpResponse{}, err
		}
		timer := v.beginRequest(method)
		resp, sendErr, retryable := v.sendHTTP(ctx, v.factory.httpClient, httpMethod, rawURL, bodyBytes, token, "")
		end := v.factory.now()
		if sendErr != nil {
			timer.finish(false, end)
			if errors.Is(sendErr, context.Canceled) {
				v.factory.gate.recordAborted(probe)
				return httpResponse{}, sendErr
			}
			if resp.Status >= 200 && resp.Status < 300 {
				v.factory.gate.recordTransportError()
				if retryable && attempt+1 < attempts {
					continue
				}
				return httpResponse{}, sendErr
			}
			if resp.Status != 0 {
				v.factory.gate.observeResponse(resp.Status, resp.Header, resp.Body, end)
				if resp.Status >= 500 && retryable && attempt+1 < attempts {
					continue
				}
				last = resp
				return resp, nil
			}
			v.factory.gate.recordTransportError()
			if retryable && attempt+1 < attempts {
				continue
			}
			return httpResponse{}, sendErr
		}
		timer.finish(requestOutcomeOK(resp.Status), end)
		v.factory.gate.observeResponse(resp.Status, resp.Header, resp.Body, end)
		last = resp
		if resp.Status >= 500 && attempt+1 < attempts {
			continue
		}
		return resp, nil
	}
	return last, nil
}
