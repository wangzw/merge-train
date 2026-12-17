package github

import (
	"context"
	"fmt"
	"net/url"
)

// CompareCommits returns head's relation to base. It reads a single compare
// page from the second page so GitHub omits the file patch list while still
// reporting status.
func (v *clientView) CompareCommits(ctx context.Context, base, head string) (CommitRelation, error) {
	path := "/repos/" + url.PathEscape(v.factory.owner) + "/" + url.PathEscape(v.factory.repo) +
		"/compare/" + url.PathEscape(base) + "..." + url.PathEscape(head)
	query := url.Values{}
	query.Set("per_page", "1")
	query.Set("page", "2")
	var body struct {
		Status string `json:"status"`
	}
	if err := v.getJSON(ctx, "CompareCommits", path, query, false, &body); err != nil {
		return "", err
	}
	relation := CommitRelation(body.Status)
	switch relation {
	case CommitIdentical, CommitAhead, CommitBehind, CommitDiverged:
		return relation, nil
	default:
		return "", &Error{
			Kind:    GitHub,
			Message: fmt.Sprintf("unexpected compare status %q", body.Status),
		}
	}
}
