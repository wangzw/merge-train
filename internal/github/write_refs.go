package github

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
)

// UpdateRef updates branch to sha with force false. Attempts split into
// attempts that were never sent, complete responses below 500, and sent
// attempts whose outcome is unknown: disconnects, timeouts, 5xx responses and
// incomplete reads. A non-fast-forward 422 or 409 is resolved against a fresh
// branch head: success when the head already equals sha, otherwise Conflict
// carrying the observed head. When the last attempt's outcome is unknown, the
// head is read once and success is reported when it equals sha. Any error
// returned after at least one unknown attempt has MayHaveSucceeded set, except
// context errors, which are returned as-is without that flag and must be
// treated as an unknown outcome.
func (v *clientView) UpdateRef(ctx context.Context, branch, sha string) error {
	branchPath := writeChecksEncodeBranchPath(branch)
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/git/refs/heads/" + branchPath
	payload := struct {
		SHA   string `json:"sha"`
		Force bool   `json:"force"`
	}{SHA: sha}
	rawURL, bodyBytes, err := v.buildWriteRequest(path, nil, payload)
	if err != nil {
		return err
	}
	var (
		anyUnknown     bool
		lastUnknown    bool
		lastUnknownErr *Error
	)
	for attempt := 0; attempt < maxRequestAttempts; attempt++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				// Context errors are returned as-is; callers treat them as unknown.
				return err
			}
		}
		token, err := v.token(ctx)
		if err != nil {
			return mayHaveSucceeded(err, anyUnknown)
		}
		probe, err := v.acquire(ctx, "UpdateRef")
		if err != nil {
			if errors.Is(err, context.Canceled) {
				// Context errors are returned as-is; callers treat them as unknown.
				return err
			}
			var apiErr *Error
			if errors.As(err, &apiErr) && apiErr != nil {
				return mayHaveSucceeded(apiErr, anyUnknown)
			}
			return mayHaveSucceeded(&Error{Kind: GitHub, Status: 0, Message: err.Error()}, anyUnknown)
		}
		timer := v.beginRequest("UpdateRef")
		resp, sendErr, retryable := v.sendHTTP(ctx, v.factory.httpClient, http.MethodPatch, rawURL, bodyBytes, token, "")
		end := v.factory.now()
		if sendErr != nil {
			timer.finish(false, end)
			if errors.Is(sendErr, context.Canceled) || (ctx != nil && errors.Is(ctx.Err(), context.Canceled)) {
				v.factory.gate.recordAborted(probe)
				// Context errors are returned as-is; callers treat them as unknown.
				if errors.Is(sendErr, context.Canceled) {
					return sendErr
				}
				return ctx.Err()
			}
			if resp.Status == 0 && !retryable && (ctx == nil || ctx.Err() == nil) {
				v.factory.gate.recordTransportError()
				var apiErr *Error
				if !errors.As(sendErr, &apiErr) || apiErr == nil {
					apiErr = &Error{Kind: GitHub, Status: 0, Message: sendErr.Error()}
				}
				return mayHaveSucceeded(apiErr, anyUnknown)
			}
			if resp.Status != 0 {
				v.factory.gate.observeResponse(resp.Status, resp.Header, resp.Body, end)
			} else {
				v.factory.gate.recordTransportError()
			}
			unknownErr := asUnknownOutcomeError(sendErr, resp.Status)
			anyUnknown = true
			lastUnknown = true
			lastUnknownErr = unknownErr
			if retryable && attempt+1 < maxRequestAttempts &&
				(resp.Status == 0 || resp.Status >= 500 || (resp.Status >= 200 && resp.Status < 300)) {
				continue
			}
			return v.resolveUnknownUpdateRef(ctx, branch, branchPath, sha, lastUnknownErr)
		}
		timer.finish(requestOutcomeOK(resp.Status), end)
		v.factory.gate.observeResponse(resp.Status, resp.Header, resp.Body, end)
		if resp.Status >= 200 && resp.Status < 300 {
			return nil
		}
		if resp.Status >= 500 {
			anyUnknown = true
			lastUnknown = true
			lastUnknownErr = scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, v.factory.now()), token)
			if attempt+1 < maxRequestAttempts {
				continue
			}
			return v.resolveUnknownUpdateRef(ctx, branch, branchPath, sha, lastUnknownErr)
		}
		lastUnknown = false
		now := v.factory.now()
		switch resp.Status {
		case http.StatusUnprocessableEntity:
			classified := scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, now), token)
			if classified.Kind != Conflict {
				return mayHaveSucceeded(classified, anyUnknown)
			}
			head, headToken, readErr := v.updateRefHead(ctx, branch, branchPath)
			if readErr != nil {
				return mayHaveSucceeded(classified, anyUnknown)
			}
			if head == sha {
				return nil
			}
			classified.CurrentHead = head
			return mayHaveSucceeded(scrubTokens(classified, resp.token, headToken), anyUnknown)
		case http.StatusConflict:
			classified := scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, now), token)
			head, headToken, readErr := v.updateRefHead(ctx, branch, branchPath)
			if readErr == nil {
				if head == sha {
					return nil
				}
				classified.CurrentHead = head
				classified = scrubTokens(classified, resp.token, headToken)
			}
			return mayHaveSucceeded(classified, anyUnknown)
		default:
			return mayHaveSucceeded(scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, now), token), anyUnknown)
		}
	}
	if lastUnknown && lastUnknownErr != nil {
		return v.resolveUnknownUpdateRef(ctx, branch, branchPath, sha, lastUnknownErr)
	}
	return &Error{Kind: GitHub, Message: "GitHub request failed"}
}

func (v *clientView) resolveUnknownUpdateRef(ctx context.Context, branch, branchPath, sha string, lastErr *Error) error {
	head, _, readErr := v.updateRefHead(ctx, branch, branchPath)
	if readErr == nil && head == sha {
		return nil
	}
	if errors.Is(readErr, context.Canceled) {
		// Context errors are returned as-is; callers treat them as unknown.
		return readErr
	}
	return mayHaveSucceeded(lastErr, true)
}

func asUnknownOutcomeError(err error, status int) *Error {
	var apiErr *Error
	if errors.As(err, &apiErr) && apiErr != nil {
		return apiErr
	}
	return &Error{Kind: GitHub, Status: status, Message: err.Error()}
}

func mayHaveSucceeded(err error, unknown bool) error {
	if !unknown || err == nil {
		return err
	}
	var apiErr *Error
	if errors.As(err, &apiErr) && apiErr != nil {
		apiErr.MayHaveSucceeded = true
	}
	return err
}

func (v *clientView) updateRefHead(ctx context.Context, branch, branchPath string) (string, string, error) {
	if branchPath == "" {
		branchPath = writeChecksEncodeBranchPath(branch)
	}
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/git/ref/heads/" + branchPath
	var raw json.RawMessage
	token, err := v.getJSONToken(ctx, "UpdateRef", path, nil, false, &raw)
	if err != nil {
		return "", token, err
	}
	head, err := decodeBranchHead(raw)
	if err != nil {
		var ghErr *Error
		if errors.As(err, &ghErr) {
			err = scrubError(ghErr, token)
		}
		return "", token, err
	}
	return head, token, nil
}

// RerunFailedJobs sends one rerun-failed-jobs request for runID. Transport
// failures, timeouts, 5xx responses and unreadable bodies report an unknown
// outcome with MayHaveSucceeded; the request is never resent.
func (v *clientView) RerunFailedJobs(ctx context.Context, runID int64) (Rerun, error) {
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/actions/runs/" +
		strconv.FormatInt(runID, 10) + "/rerun-failed-jobs"
	resp, err := v.doWrite(ctx, "RerunFailedJobs", http.MethodPost, path, nil, nil, false)
	if err != nil {
		var ghErr *Error
		if !errors.As(err, &ghErr) {
			return Rerun{}, err
		}
		if ghErr.Kind == Auth || ghErr.Kind == RateLimited {
			return Rerun{}, ghErr
		}
		return Rerun{}, rerunUnknownError(ghErr)
	}
	if resp.Status >= 200 && resp.Status < 300 {
		return Rerun{RunID: runID}, nil
	}
	classified := scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, v.factory.now()), resp.token)
	if resp.Status >= 500 {
		classified.MayHaveSucceeded = true
	}
	return Rerun{}, classified
}

func rerunUnknownError(err *Error) *Error {
	unknown := &Error{
		Kind:             GitHub,
		Status:           err.Status,
		Message:          err.Message,
		MayHaveSucceeded: true,
	}
	if unknown.Message == "" {
		unknown.Message = "GitHub request outcome unknown"
	}
	return unknown
}

// CancelRun cancels runID. A 2xx response, 404 and 409 succeed.
func (v *clientView) CancelRun(ctx context.Context, runID int64) error {
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/actions/runs/" +
		strconv.FormatInt(runID, 10) + "/cancel"
	resp, err := v.doWrite(ctx, "CancelRun", http.MethodPost, path, nil, nil, true)
	if err != nil {
		return err
	}
	if (resp.Status >= 200 && resp.Status < 300) ||
		resp.Status == http.StatusNotFound ||
		resp.Status == http.StatusConflict {
		return nil
	}
	return scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, v.factory.now()), resp.token)
}
