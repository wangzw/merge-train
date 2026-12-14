package github

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

func init() {
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/git/ref/heads/{branch}", false, handleGetRef)
	registerRoute(http.MethodPatch, "/repos/{owner}/{repo}/git/refs/heads/{branch}", false, handlePatchRef)
	registerRoute(http.MethodDelete, "/repos/{owner}/{repo}/git/refs/heads/{branch}", false, handleDeleteRef)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/pulls", true, handleListPulls)
	registerRoute(http.MethodPost, "/repos/{owner}/{repo}/pulls", false, handleCreatePull)
	registerRoute(http.MethodPatch, "/repos/{owner}/{repo}/pulls/{number}", false, handlePatchPull)
}

type gitRefObject struct {
	SHA  string `json:"sha"`
	Type string `json:"type"`
}

type gitRefJSON struct {
	Ref    string       `json:"ref"`
	Object gitRefObject `json:"object"`
}

func newGitRefJSON(branch, sha string) gitRefJSON {
	return gitRefJSON{
		Ref: "refs/heads/" + branch,
		Object: gitRefObject{
			SHA:  sha,
			Type: "commit",
		},
	}
}

type refsAPIErrorItem struct {
	Resource string `json:"resource,omitempty"`
	Code     string `json:"code,omitempty"`
	Field    string `json:"field,omitempty"`
	Message  string `json:"message,omitempty"`
}

func refsValidationErrorResponse(message string, items []refsAPIErrorItem) routeResponse {
	return jsonResponse(http.StatusUnprocessableEntity, map[string]any{
		"message": message,
		"errors":  items,
	})
}

func refsProtectedBranchResponse(rule string) routeResponse {
	message := "branch is protected by push restriction"
	if rule != "" {
		message = fmt.Sprintf("branch is protected by push restriction %q", rule)
	}
	return refsValidationErrorResponse("Cannot update protected ref", []refsAPIErrorItem{{
		Resource: "ProtectedBranch",
		Code:     "protected",
		Message:  message,
	}})
}

func handleGetRef(f *FakeGitHub, req *routeRequest) routeResponse {
	branch := req.Params["branch"]
	if f.remote == nil {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	sha, ok, err := f.remoteHead(branch)
	if err != nil {
		return remoteErrorResponse(err)
	}
	if !ok {
		return errorResponse(http.StatusNotFound, fmt.Sprintf("Not Found: refs/heads/%s", branch))
	}
	return jsonResponse(http.StatusOK, newGitRefJSON(branch, sha))
}

type updateRefPayload struct {
	SHA   string `json:"sha"`
	Force bool   `json:"force"`
}

func handlePatchRef(f *FakeGitHub, req *routeRequest) routeResponse {
	branch := req.Params["branch"]
	if rule := f.store.pushRestrictionFor(branch); rule != "" {
		return refsProtectedBranchResponse(rule)
	}
	var payload updateRefPayload
	if err := req.decodeJSON(&payload); err != nil {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "Reference",
			Code:     "invalid",
			Message:  "request body must be valid JSON",
		}})
	}
	if payload.Force {
		return errorResponse(http.StatusUnprocessableEntity, "Force updates are not allowed")
	}
	sha := strings.TrimSpace(payload.SHA)
	if sha == "" {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "Reference",
			Code:     "invalid",
			Field:    "sha",
			Message:  "sha is required",
		}})
	}
	if f.remote == nil {
		return errorResponse(http.StatusInternalServerError, "remote repository is not configured")
	}
	if err := f.remote.UpdateRemoteRef(branch, sha); err != nil {
		var failure RefUpdateFailure
		if errors.As(err, &failure) {
			switch {
			case failure.IsNotFastForward():
				return errorResponse(http.StatusUnprocessableEntity, "Update is not a fast forward")
			case failure.IsRefNotFound():
				return errorResponse(http.StatusUnprocessableEntity, failure.Error())
			}
		}
		f.recordError(err)
		return errorResponse(http.StatusInternalServerError, err.Error())
	}
	resolved, ok, err := f.remoteHead(branch)
	if err != nil {
		return remoteErrorResponse(err)
	}
	if !ok {
		resolveErr := fmt.Errorf("remote ref refs/heads/%s not found after update", branch)
		f.recordError(resolveErr)
		return remoteErrorResponse(resolveErr)
	}
	return jsonResponse(http.StatusOK, newGitRefJSON(branch, resolved))
}

func handleDeleteRef(f *FakeGitHub, req *routeRequest) routeResponse {
	branch := req.Params["branch"]
	if f.remote == nil {
		return errorResponse(http.StatusInternalServerError, "remote repository is not configured")
	}
	if err := f.remote.DeleteRemoteRef(branch); err != nil {
		var failure RefUpdateFailure
		if errors.As(err, &failure) && failure.IsRefNotFound() {
			return errorResponse(http.StatusNotFound, fmt.Sprintf("Not Found: refs/heads/%s", branch))
		}
		f.recordError(err)
		return errorResponse(http.StatusInternalServerError, err.Error())
	}
	return emptyResponse(http.StatusNoContent)
}

type pullHeadJSON struct {
	Ref   string `json:"ref"`
	SHA   string `json:"sha"`
	Label string `json:"label"`
}

type pullBaseJSON struct {
	Ref string `json:"ref"`
}

type pullJSON struct {
	Number  int          `json:"number"`
	State   string       `json:"state"`
	Title   string       `json:"title"`
	Body    string       `json:"body"`
	URL     string       `json:"url"`
	HTMLURL string       `json:"html_url"`
	Head    pullHeadJSON `json:"head"`
	Base    pullBaseJSON `json:"base"`
}

func (f *FakeGitHub) pullResponse(record pullRecord) (pullJSON, error) {
	headSHA := record.HeadSHA
	if sha, ok, err := f.remoteHead(record.Head); err != nil {
		return pullJSON{}, err
	} else if ok {
		headSHA = sha
	}
	url := record.URL
	if url == "" {
		url = fmt.Sprintf("%s/repos/%s/%s/pulls/%d", f.URL(), f.owner, f.repo, record.Number)
	}
	htmlURL := record.HTMLURL
	if htmlURL == "" {
		htmlURL = fmt.Sprintf("%s/%s/%s/pull/%d", f.URL(), f.owner, f.repo, record.Number)
	}
	return pullJSON{
		Number:  record.Number,
		State:   record.State,
		Title:   record.Title,
		Body:    record.Body,
		URL:     url,
		HTMLURL: htmlURL,
		Head: pullHeadJSON{
			Ref:   record.Head,
			SHA:   headSHA,
			Label: f.owner + ":" + record.Head,
		},
		Base: pullBaseJSON{Ref: record.Base},
	}, nil
}

func handleListPulls(f *FakeGitHub, req *routeRequest) routeResponse {
	query := req.HTTP.URL.Query()
	state := query.Get("state")
	if state == "" {
		state = "open"
	}
	switch state {
	case "open", "closed", "all":
	default:
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "PullRequest",
			Code:     "invalid",
			Field:    "state",
			Message:  "state must be open, closed or all",
		}})
	}
	headFilter := query.Get("head")
	var filterOwner, filterBranch string
	if headFilter != "" {
		if owner, branch, ok := strings.Cut(headFilter, ":"); ok {
			filterOwner, filterBranch = owner, branch
		} else {
			filterOwner, filterBranch = f.owner, headFilter
		}
	}
	baseFilter := query.Get("base")

	f.store.mu.Lock()
	records := make([]pullRecord, len(f.store.pulls))
	copy(records, f.store.pulls)
	f.store.mu.Unlock()

	items := make([]pullJSON, 0, len(records))
	for _, record := range records {
		if state != "all" && record.State != state {
			continue
		}
		if headFilter != "" && (filterOwner != f.owner || filterBranch != record.Head) {
			continue
		}
		if baseFilter != "" && baseFilter != record.Base {
			continue
		}
		item, err := f.pullResponse(record)
		if err != nil {
			return remoteErrorResponse(err)
		}
		items = append(items, item)
	}
	return listResponse(items, nil)
}

type createPullPayload struct {
	Title string `json:"title"`
	Body  string `json:"body"`
	Head  string `json:"head"`
	Base  string `json:"base"`
}

func handleCreatePull(f *FakeGitHub, req *routeRequest) routeResponse {
	var payload createPullPayload
	if err := req.decodeJSON(&payload); err != nil {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "PullRequest",
			Code:     "invalid",
			Message:  "request body must be valid JSON",
		}})
	}
	headInput := strings.TrimSpace(payload.Head)
	base := strings.TrimSpace(payload.Base)
	if headInput == "" || base == "" {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "PullRequest",
			Code:     "invalid",
			Message:  "head and base are required",
		}})
	}
	headBranch := headInput
	if owner, branch, ok := strings.Cut(headInput, ":"); ok {
		if owner != f.owner {
			return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
				Resource: "PullRequest",
				Code:     "invalid",
				Field:    "head",
				Message:  "head repository does not match",
			}})
		}
		headBranch = branch
	}
	if f.remote == nil {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "PullRequest",
			Code:     "invalid",
			Field:    "head",
			Message:  "head branch does not exist",
		}})
	}
	headSHA, ok, err := f.remoteHead(headBranch)
	if err != nil {
		return remoteErrorResponse(err)
	}
	if !ok {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "PullRequest",
			Code:     "invalid",
			Field:    "head",
			Message:  fmt.Sprintf("head branch %s does not exist", headBranch),
		}})
	}
	if _, ok, err := f.remoteHead(base); err != nil {
		return remoteErrorResponse(err)
	} else if !ok {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "PullRequest",
			Code:     "invalid",
			Field:    "base",
			Message:  fmt.Sprintf("base branch %s does not exist", base),
		}})
	}

	f.store.mu.Lock()
	for _, record := range f.store.pulls {
		if record.State == "open" && record.Head == headBranch && record.Base == base {
			f.store.mu.Unlock()
			return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
				Resource: "PullRequest",
				Code:     "already_exists",
				Field:    "head",
				Message:  fmt.Sprintf("A pull request already exists for %s:%s.", f.owner, headBranch),
			}})
		}
	}
	number := f.store.nextPullNumber
	if number <= 0 {
		number = 1
	}
	f.store.nextPullNumber = number + 1
	record := pullRecord{
		Number:  number,
		State:   "open",
		Title:   payload.Title,
		Body:    payload.Body,
		Head:    headBranch,
		Base:    base,
		HeadSHA: headSHA,
		URL:     fmt.Sprintf("%s/repos/%s/%s/pulls/%d", f.URL(), f.owner, f.repo, number),
		HTMLURL: fmt.Sprintf("%s/%s/%s/pull/%d", f.URL(), f.owner, f.repo, number),
	}
	f.store.pulls = append(f.store.pulls, record)
	f.store.mu.Unlock()
	response, err := f.pullResponse(record)
	if err != nil {
		return remoteErrorResponse(err)
	}
	return jsonResponse(http.StatusCreated, response)
}

func handlePatchPull(f *FakeGitHub, req *routeRequest) routeResponse {
	number, err := strconv.Atoi(req.Params["number"])
	if err != nil || number <= 0 {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	var payload struct {
		State string `json:"state"`
	}
	if err := req.decodeJSON(&payload); err != nil {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "PullRequest",
			Code:     "invalid",
			Message:  "request body must be valid JSON",
		}})
	}
	if payload.State != "" && payload.State != "open" && payload.State != "closed" {
		return refsValidationErrorResponse("Validation Failed", []refsAPIErrorItem{{
			Resource: "PullRequest",
			Code:     "invalid",
			Field:    "state",
			Message:  "state must be open or closed",
		}})
	}

	f.store.mu.Lock()
	index := -1
	for i := range f.store.pulls {
		if f.store.pulls[i].Number == number {
			index = i
			break
		}
	}
	if index < 0 {
		f.store.mu.Unlock()
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	if payload.State != "" {
		f.store.pulls[index].State = payload.State
	}
	record := f.store.pulls[index]
	f.store.mu.Unlock()
	response, err := f.pullResponse(record)
	if err != nil {
		return remoteErrorResponse(err)
	}
	return jsonResponse(http.StatusOK, response)
}
