package github

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
)

// UpdateRef updates branch to sha with force false. A non-fast-forward 422 is
// resolved against a fresh branch head: success when the head already equals
// sha, otherwise Conflict carrying the observed head.
func (v *clientView) UpdateRef(ctx context.Context, branch, sha string) error {
	branchPath := writeChecksEncodeBranchPath(branch)
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/git/refs/heads/" + branchPath
	payload := struct {
		SHA   string `json:"sha"`
		Force bool   `json:"force"`
	}{SHA: sha}
	resp, err := v.doWrite(ctx, "UpdateRef", http.MethodPatch, path, nil, payload, true)
	if err != nil {
		return err
	}
	now := v.factory.now()
	switch {
	case resp.Status >= 200 && resp.Status < 300:
		return nil
	case resp.Status == http.StatusUnprocessableEntity:
		classified := scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, now), resp.token)
		if classified.Kind != Conflict {
			return classified
		}
		head, headToken, readErr := v.updateRefHead(ctx, branch, branchPath)
		if readErr != nil {
			return classified
		}
		if head == sha {
			return nil
		}
		classified.CurrentHead = head
		return scrubTokens(classified, resp.token, headToken)
	case resp.Status == http.StatusConflict:
		classified := scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, now), resp.token)
		if head, headToken, readErr := v.updateRefHead(ctx, branch, branchPath); readErr == nil {
			classified.CurrentHead = head
			classified = scrubTokens(classified, resp.token, headToken)
		}
		return classified
	default:
		return scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, now), resp.token)
	}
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
