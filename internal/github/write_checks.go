package github

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const maxCheckRequestCreateAttempts = 3

type writeChecksCreatePullRequestPayload struct {
	Title string `json:"title"`
	Head  string `json:"head"`
	Base  string `json:"base"`
	Body  string `json:"body"`
}

type writeChecksClosePullRequestPayload struct {
	State string `json:"state"`
}

func (v *clientView) EnsureCheckRequest(ctx context.Context, req CheckRequest) (CheckRequestRef, error) {
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/pulls"
	query := url.Values{}
	query.Set("state", "open")
	query.Set("head", v.factory.owner+":"+req.HeadBranch)

	var lastUnknown *Error
	for attempt := 0; attempt < maxCheckRequestCreateAttempts; attempt++ {
		prs, tokens, err := v.writeChecksListOpenPullRequests(ctx, path, query)
		if err != nil {
			return CheckRequestRef{}, err
		}
		if candidate, ok := writeChecksSelectOpenPullRequest(prs, req.BaseBranch); ok {
			return writeChecksCheckExistingPullRequest(candidate, req, 0, tokens)
		}

		payload := writeChecksCreatePullRequestPayload{
			Title: req.Title,
			Head:  req.HeadBranch,
			Base:  req.BaseBranch,
			Body:  req.Body,
		}
		resp, err := v.doWrite(ctx, "EnsureCheckRequest", http.MethodPost, path, nil, payload, false)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return CheckRequestRef{}, err
			}
			var apiErr *Error
			if errors.As(err, &apiErr) {
				if apiErr.Kind == Auth || apiErr.Kind == RateLimited {
					return CheckRequestRef{}, err
				}
				lastUnknown = apiErr
				if ctxErr := ctx.Err(); ctxErr != nil {
					if errors.Is(ctxErr, context.Canceled) {
						return CheckRequestRef{}, ctxErr
					}
					return CheckRequestRef{}, apiErr
				}
				continue
			}
			return CheckRequestRef{}, err
		}

		switch {
		case resp.Status >= 200 && resp.Status < 300:
			created, decodeErr := decodeCreatedPullRequest(resp.Body)
			if decodeErr != nil {
				lastUnknown = scrubError(writeChecksAsGitHubError(decodeErr, resp.Status), resp.token)
				continue
			}
			if created.HeadSHA != req.HeadSHA {
				return CheckRequestRef{}, scrubTokens(writeChecksConflict(
					created.HeadSHA,
					"created pull request head does not match requested head",
					0,
				), append(append([]string(nil), tokens...), resp.token)...)
			}
			return CheckRequestRef{
				Number:  created.Number,
				URL:     created.URL,
				HeadSHA: created.HeadSHA,
			}, nil
		case resp.Status == http.StatusUnprocessableEntity && writeChecksIsPullRequestAlreadyExists(resp.Body):
			return v.writeChecksResolveExistingPullRequest(ctx, path, query, req, resp.Status)
		case resp.Status >= 500:
			lastUnknown = scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, v.factory.now()), resp.token)
			if ctxErr := ctx.Err(); ctxErr != nil {
				if errors.Is(ctxErr, context.Canceled) {
					return CheckRequestRef{}, ctxErr
				}
				return CheckRequestRef{}, lastUnknown
			}
			continue
		default:
			return CheckRequestRef{}, scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, v.factory.now()), resp.token)
		}
	}
	if lastUnknown != nil {
		return CheckRequestRef{}, lastUnknown
	}
	return CheckRequestRef{}, &Error{Kind: GitHub, Message: "check request creation did not complete"}
}

func (v *clientView) CloseCheckRequest(ctx context.Context, number int) error {
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/pulls/" + strconv.Itoa(number)
	payload := writeChecksClosePullRequestPayload{State: "closed"}
	resp, err := v.doWrite(ctx, "CloseCheckRequest", http.MethodPatch, path, nil, payload, true)
	if err != nil {
		return err
	}
	if (resp.Status >= 200 && resp.Status < 300) || resp.Status == http.StatusNotFound {
		return nil
	}
	return scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, v.factory.now()), resp.token)
}

func (v *clientView) DeleteBranch(ctx context.Context, branch string) error {
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/git/refs/heads/" + writeChecksEncodeBranchPath(branch)
	resp, err := v.doWrite(ctx, "DeleteBranch", http.MethodDelete, path, nil, nil, true)
	if err != nil {
		return err
	}
	switch {
	case resp.Status >= 200 && resp.Status < 300:
		return nil
	case resp.Status == http.StatusNotFound:
		return nil
	case resp.Status == http.StatusUnprocessableEntity && writeChecksIsReferenceMissing(resp.Body):
		return nil
	default:
		return scrubError(classifyHTTP(resp.Status, resp.Header, resp.Body, v.factory.now()), resp.token)
	}
}

func (v *clientView) writeChecksListOpenPullRequests(ctx context.Context, path string, query url.Values) ([]pullRequest, []string, error) {
	var prs []pullRequest
	var tokens []string
	err := v.listJSONWithTokens(ctx, "EnsureCheckRequest", path, query, false, func(body []byte, token string) error {
		if token != "" {
			tokens = append(tokens, token)
		}
		page, err := decodeOpenPullRequests(body)
		if err != nil {
			return err
		}
		prs = append(prs, page...)
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return prs, tokens, nil
}

func (v *clientView) writeChecksResolveExistingPullRequest(ctx context.Context, path string, query url.Values, req CheckRequest, status int) (CheckRequestRef, error) {
	prs, tokens, err := v.writeChecksListOpenPullRequests(ctx, path, query)
	if err != nil {
		return CheckRequestRef{}, err
	}
	candidate, ok := writeChecksSelectOpenPullRequest(prs, req.BaseBranch)
	if !ok {
		return CheckRequestRef{}, scrubTokens(writeChecksConflict(
			"",
			"pull request already exists but no matching open pull request was found",
			status,
		), tokens...)
	}
	return writeChecksCheckExistingPullRequest(candidate, req, status, tokens)
}

func writeChecksSelectOpenPullRequest(prs []pullRequest, base string) (pullRequest, bool) {
	var fallback pullRequest
	haveFallback := false
	for _, pr := range prs {
		if pr.State != "" && !strings.EqualFold(pr.State, "open") {
			continue
		}
		if !haveFallback {
			fallback = pr
			haveFallback = true
		}
		if pr.BaseRef == base {
			return pr, true
		}
	}
	return fallback, haveFallback
}

func writeChecksCheckExistingPullRequest(candidate pullRequest, req CheckRequest, status int, tokens []string) (CheckRequestRef, error) {
	if candidate.HeadSHA != req.HeadSHA || candidate.BaseRef != req.BaseBranch {
		return CheckRequestRef{}, scrubTokens(writeChecksConflict(
			candidate.HeadSHA,
			"open pull request does not match requested head or base",
			status,
		), tokens...)
	}
	return CheckRequestRef{
		Number:  candidate.Number,
		URL:     candidate.URL,
		HeadSHA: candidate.HeadSHA,
	}, nil
}

func writeChecksConflict(currentHead, message string, status int) *Error {
	return &Error{
		Kind:        Conflict,
		Status:      status,
		Message:     message,
		CurrentHead: currentHead,
	}
}

func writeChecksAsGitHubError(err error, status int) *Error {
	var apiErr *Error
	if errors.As(err, &apiErr) {
		clone := *apiErr
		if clone.Kind == "" {
			clone.Kind = GitHub
		}
		if clone.Status == 0 {
			clone.Status = status
		}
		return &clone
	}
	return &Error{Kind: GitHub, Status: status, Message: err.Error()}
}

func writeChecksIsPullRequestAlreadyExists(body []byte) bool {
	message, entries, plain := parseErrorBody(body)
	for _, text := range markerTexts(message, entries, plain) {
		normalized := normalizeForMatch(text)
		if strings.Contains(normalized, "pull request already exists") {
			return true
		}
		if strings.Contains(normalized, "already exists") && strings.Contains(normalized, "pull request") {
			return true
		}
	}
	for _, entry := range entries {
		if !strings.EqualFold(entry.resource, "PullRequest") {
			continue
		}
		code := normalizeForMatch(entry.code)
		if strings.Contains(code, "already exists") || code == "exists" {
			return true
		}
	}
	return false
}

func writeChecksIsReferenceMissing(body []byte) bool {
	message, entries, plain := parseErrorBody(body)
	for _, text := range markerTexts(message, entries, plain) {
		normalized := normalizeForMatch(text)
		for _, marker := range []string{
			"reference does not exist",
			"ref does not exist",
			"reference not found",
			"ref not found",
			"reference is missing",
			"ref is missing",
			"no such reference",
			"no such ref",
			"no reference found",
			"no ref found",
		} {
			if strings.Contains(normalized, marker) {
				return true
			}
		}
	}
	for _, entry := range entries {
		if !strings.EqualFold(entry.resource, "Reference") && !strings.EqualFold(entry.resource, "Ref") {
			continue
		}
		code := normalizeForMatch(entry.code)
		if strings.Contains(code, "missing") ||
			strings.Contains(code, "not found") ||
			strings.Contains(code, "does not exist") {
			return true
		}
	}
	return false
}

func writeChecksEncodeBranchPath(branch string) string {
	parts := strings.Split(branch, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}
