package github

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
)

const maxCheckRunsPerCommit = 1000

// BranchHead returns the remote head SHA of branch. It returns NotFound when the branch does not exist.
func (v *clientView) BranchHead(ctx context.Context, branch string) (string, error) {
	path := readChecksRepoPrefix(v) + "/git/ref/heads/" + readChecksBranchPath(branch)
	var raw json.RawMessage
	if err := v.getJSON(ctx, "BranchHead", path, nil, true, &raw); err != nil {
		return "", err
	}
	return decodeBranchHead(raw)
}

// CheckRuns returns the check-runs on sha matching filter, or every check-run when filter is empty.
func (v *clientView) CheckRuns(ctx context.Context, sha string, filter CheckFilter) ([]CheckRun, error) {
	path := readChecksRepoPrefix(v) + "/commits/" + url.PathEscape(sha) + "/check-runs"
	if len(filter.Checks) == 0 {
		return v.allCheckRuns(ctx, path)
	}
	return v.filteredCheckRuns(ctx, path, filter.Checks)
}

// CommitStatuses returns the commit statuses on sha matching contexts, or every status when contexts is empty.
func (v *clientView) CommitStatuses(ctx context.Context, sha string, contexts []string) ([]CommitStatus, error) {
	path := readChecksRepoPrefix(v) + "/commits/" + url.PathEscape(sha) + "/status"
	var items []commitStatusRecord
	err := v.listJSON(ctx, "CommitStatuses", path, nil, true, func(body []byte) error {
		page, err := decodeCommitStatusesRecords(body)
		if err != nil {
			return err
		}
		items = append(items, page...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return projectCommitStatusRecords(items, contexts), nil
}

func (v *clientView) allCheckRuns(ctx context.Context, path string) ([]CheckRun, error) {
	var runs []CheckRun
	err := v.listJSON(ctx, "CheckRuns", path, nil, true, func(body []byte) error {
		page, total, err := decodeCheckRunsPage(body)
		if err != nil {
			return err
		}
		if total > maxCheckRunsPerCommit {
			return checkRunsLimitError()
		}
		runs = append(runs, page...)
		if len(runs) > maxCheckRunsPerCommit {
			return checkRunsLimitError()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return runs, nil
}

func (v *clientView) filteredCheckRuns(ctx context.Context, path string, checks []RequiredCheck) ([]CheckRun, error) {
	seen := make(map[RequiredCheck]struct{}, len(checks))
	identities := make([]RequiredCheck, 0, len(checks))
	for _, check := range checks {
		if _, duplicate := seen[check]; duplicate {
			continue
		}
		seen[check] = struct{}{}
		identities = append(identities, check)
	}
	var out []CheckRun
	for _, identity := range identities {
		query := url.Values{}
		query.Set("check_name", identity.Context)
		query.Set("filter", "latest")
		if identity.AppID != 0 {
			query.Set("app_id", strconv.FormatInt(identity.AppID, 10))
		}
		var runs []CheckRun
		err := v.listJSON(ctx, "CheckRuns", path, query, true, func(body []byte) error {
			page, total, err := decodeCheckRunsPage(body)
			if err != nil {
				return err
			}
			if identity.AppID == 0 && (total > maxCheckRunsPerCommit || len(runs)+len(page) > maxCheckRunsPerCommit) {
				return checkRunsLimitError()
			}
			runs = append(runs, page...)
			return nil
		})
		if err != nil {
			return nil, err
		}
		if chosen, ok := latestCheckRun(runs, identity.AppID); ok {
			out = append(out, chosen)
		}
	}
	return out, nil
}

func readChecksRepoPrefix(v *clientView) string {
	return "/repos/" + url.PathEscape(v.factory.owner) + "/" + url.PathEscape(v.factory.repo)
}

func readChecksBranchPath(branch string) string {
	segments := strings.Split(branch, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	return strings.Join(segments, "/")
}

func checkRunsLimitError() *Error {
	return &Error{Kind: GitHub, Message: "check runs exceed 1000 entries"}
}
