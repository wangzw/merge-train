package github

import (
	"net/http"
	"strconv"
	"time"
)

func init() {
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/commits/{ref}/check-runs", true, listCheckRunsHandler)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/commits/{ref}/status", true, combinedStatusHandler)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/commits/{ref}/statuses", true, statusListHandler)
}

type onlineID struct {
	ID int64 `json:"id"`
}

type onlineCheckRun struct {
	ID          int64          `json:"id"`
	Name        string         `json:"name"`
	Status      string         `json:"status"`
	Conclusion  *string        `json:"conclusion"`
	App         onlineID       `json:"app"`
	CheckSuite  onlineID       `json:"check_suite"`
	HeadSHA     string         `json:"head_sha"`
	StartedAt   *string        `json:"started_at"`
	CompletedAt *string        `json:"completed_at"`
	DetailsURL  string         `json:"details_url"`
	Output      CheckRunOutput `json:"output"`
}

type onlineStatus struct {
	ID          int64  `json:"id"`
	Context     string `json:"context"`
	State       string `json:"state"`
	Description string `json:"description"`
	TargetURL   string `json:"target_url"`
	CreatedAt   string `json:"created_at"`
}

type onlineCombinedStatus struct {
	State      string         `json:"state"`
	TotalCount int            `json:"total_count"`
	Statuses   []onlineStatus `json:"statuses"`
}

type checkRunsEnvelope struct {
	TotalCount int              `json:"total_count"`
	CheckRuns  []onlineCheckRun `json:"check_runs"`
}

func formatTimestamp(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func optionalTimestamp(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	formatted := formatTimestamp(t)
	return &formatted
}

func looksLikeCommitSHA(ref string) bool {
	if len(ref) != 40 {
		return false
	}
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

func (f *FakeGitHub) checkRunsForRef(ref string) ([]CheckRun, error) {
	if runs := f.store.checksFor(ref); runs != nil {
		return runs, nil
	}
	if f.remote != nil && !looksLikeCommitSHA(ref) {
		sha, ok, err := f.remoteHead(ref)
		if err != nil {
			return nil, err
		}
		if ok {
			return f.store.checksFor(sha), nil
		}
	}
	return nil, nil
}

func (f *FakeGitHub) statusesForRef(ref string) ([]Status, error) {
	if statuses := f.store.statusesFor(ref); statuses != nil {
		return statuses, nil
	}
	if f.remote != nil && !looksLikeCommitSHA(ref) {
		sha, ok, err := f.remoteHead(ref)
		if err != nil {
			return nil, err
		}
		if ok {
			return f.store.statusesFor(sha), nil
		}
	}
	return nil, nil
}

func filterCheckRuns(runs []CheckRun, query map[string][]string) []CheckRun {
	name := firstQueryValue(query, "check_name")
	appRaw := firstQueryValue(query, "app_id")
	var appID int64
	filterApp := appRaw != ""
	if filterApp {
		parsed, err := strconv.ParseInt(appRaw, 10, 64)
		if err != nil {
			return []CheckRun{}
		}
		appID = parsed
	}
	filtered := make([]CheckRun, 0, len(runs))
	for _, run := range runs {
		if name != "" && run.Name != name {
			continue
		}
		if filterApp && run.AppID != appID {
			continue
		}
		filtered = append(filtered, run)
	}
	if firstQueryValue(query, "filter") == "latest" {
		return pickLatestCheckRuns(filtered)
	}
	return filtered
}

func firstQueryValue(query map[string][]string, key string) string {
	values := query[key]
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func toOnlineCheckRuns(runs []CheckRun) []onlineCheckRun {
	out := make([]onlineCheckRun, len(runs))
	for i, run := range runs {
		out[i] = onlineCheckRun{
			ID:          run.ID,
			Name:        run.Name,
			Status:      run.Status,
			Conclusion:  optionalString(run.Conclusion),
			App:         onlineID{ID: run.AppID},
			CheckSuite:  onlineID{ID: run.CheckSuiteID},
			HeadSHA:     run.HeadSHA,
			StartedAt:   optionalTimestamp(run.StartedAt),
			CompletedAt: optionalTimestamp(run.CompletedAt),
			DetailsURL:  run.DetailsURL,
			Output:      run.Output,
		}
	}
	return out
}

func toOnlineStatuses(statuses []Status) []onlineStatus {
	out := make([]onlineStatus, len(statuses))
	for i, status := range statuses {
		out[i] = onlineStatus{
			ID:          status.ID,
			Context:     status.Context,
			State:       status.State,
			Description: status.Description,
			TargetURL:   status.TargetURL,
			CreatedAt:   formatTimestamp(status.CreatedAt),
		}
	}
	return out
}

func combinedStatusState(statuses []onlineStatus) string {
	if len(statuses) == 0 {
		return "pending"
	}
	pending := false
	for _, status := range statuses {
		switch status.State {
		case "failure", "error":
			return "failure"
		case "success":
		default:
			pending = true
		}
	}
	if pending {
		return "pending"
	}
	return "success"
}

func listCheckRunsHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	runs, err := f.checkRunsForRef(req.Params["ref"])
	if err != nil {
		return remoteErrorResponse(err)
	}
	filtered := filterCheckRuns(runs, req.HTTP.URL.Query())
	online := toOnlineCheckRuns(filtered)
	return listResponse(online, func(page []onlineCheckRun, total int) any {
		return checkRunsEnvelope{TotalCount: total, CheckRuns: page}
	})
}

func combinedStatusHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	statuses, err := f.statusesForRef(req.Params["ref"])
	if err != nil {
		return remoteErrorResponse(err)
	}
	online := toOnlineStatuses(statuses)
	state := combinedStatusState(online)
	return listResponse(online, func(page []onlineStatus, total int) any {
		return onlineCombinedStatus{State: state, TotalCount: total, Statuses: page}
	})
}

func statusListHandler(f *FakeGitHub, req *routeRequest) routeResponse {
	statuses, err := f.statusesForRef(req.Params["ref"])
	if err != nil {
		return remoteErrorResponse(err)
	}
	online := toOnlineStatuses(statuses)
	return listResponse(online, nil)
}
