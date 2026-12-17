package github

import (
	"fmt"
	"net/http"
)

func init() {
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/compare/{base}...{head}", false, handleCompareCommits)
}

func handleCompareCommits(f *FakeGitHub, req *routeRequest) routeResponse {
	base := req.Params["base"]
	head := req.Params["head"]
	if f.remote == nil {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	comparer, ok := f.remote.(RemoteComparer)
	if !ok {
		return errorResponse(http.StatusNotFound, "Not Found")
	}
	relation, found, err := comparer.CompareRemoteCommits(base, head)
	if err != nil {
		f.recordError(err)
		return remoteErrorResponse(err)
	}
	if !found {
		return errorResponse(http.StatusNotFound, fmt.Sprintf("Not Found: commit %s or %s", base, head))
	}
	return jsonResponse(http.StatusOK, map[string]any{
		"status":        relation,
		"base_commit":   map[string]string{"sha": base},
		"head_commit":   map[string]string{"sha": head},
		"total_commits": 0,
		"commits":       []any{},
		"files":         []any{},
	})
}
