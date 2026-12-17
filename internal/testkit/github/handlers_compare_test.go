package github

import (
	"encoding/json"
	"net/http"
	"testing"
)

func compareTestStatus(t *testing.T, f *FakeGitHub, base, head string) (int, string) {
	t.Helper()
	resp, body := refsTestDo(t, f, http.MethodGet,
		refsTestBase+"/compare/"+base+"..."+head+"?per_page=1&page=2", nil, nil)
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, ""
	}
	var decoded struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode compare body %q: %v", body, err)
	}
	return resp.StatusCode, decoded.Status
}

func TestCompareCommitsHandlerRelationsAndMissing(t *testing.T) {
	r := refsTestNewRepo(t)
	base := r.Commit("main", map[string]string{"base.txt": "base\n"})
	r.Push("main")
	side := r.Commit("feature", map[string]string{"feature.txt": "feature\n"})
	r.Push("feature")
	mainHead := r.Commit("main", map[string]string{"main.txt": "main\n"})
	r.Push("main")
	f := refsTestNewFake(t, r)

	cases := []struct {
		name string
		base string
		head string
		want string
	}{
		{"identical", base, base, "identical"},
		{"ahead", base, mainHead, "ahead"},
		{"behind", mainHead, base, "behind"},
		{"diverged", mainHead, side, "diverged"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, got := compareTestStatus(t, f, tc.base, tc.head)
			if status != http.StatusOK {
				t.Fatalf("status = %d, want 200", status)
			}
			if got != tc.want {
				t.Errorf("relation = %q, want %q", got, tc.want)
			}
		})
	}

	missingBase := "0000000000000000000000000000000000000001"
	missingHead := "0000000000000000000000000000000000000002"
	for _, tc := range []struct {
		name string
		base string
		head string
	}{
		{"missing base", missingBase, mainHead},
		{"missing head", base, missingHead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, _ := compareTestStatus(t, f, tc.base, tc.head)
			if status != http.StatusNotFound {
				t.Errorf("status = %d, want 404", status)
			}
		})
	}

	requests := f.Requests()
	found := false
	for _, req := range requests {
		if req.Method == http.MethodGet && req.Path == refsTestBase+"/compare/"+base+"..."+mainHead {
			found = true
			if got := req.Query.Get("per_page"); got != "1" {
				t.Errorf("per_page = %q, want 1", got)
			}
			if got := req.Query.Get("page"); got != "2" {
				t.Errorf("page = %q, want 2", got)
			}
			if !req.Modelled {
				t.Error("compare request was not modelled")
			}
		}
	}
	if !found {
		t.Errorf("compare request not recorded in %+v", requests)
	}
}

func TestCompareCommitsHandlerFaultsAndHooks(t *testing.T) {
	r := refsTestNewRepo(t)
	base := r.Commit("main", map[string]string{"base.txt": "base\n"})
	r.Push("main")
	head := r.Commit("main", map[string]string{"next.txt": "next\n"})
	r.Push("main")
	f := refsTestNewFake(t, r)

	f.Inject(Fault{Endpoint: "GET " + refsTestBase + "/compare/" + base + "..." + head, Status: http.StatusServiceUnavailable})
	status, _ := compareTestStatus(t, f, base, head)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("fault status = %d, want 503", status)
	}
	if _, got := compareTestStatus(t, f, base, head); got != "ahead" {
		t.Fatalf("relation after fault = %q, want ahead", got)
	}

	hookCalls := 0
	f.KillAt("GET /repos/{owner}/{repo}/compare/{base}...{head}", HookAfter, func() {
		hookCalls++
	})
	status, got := compareTestStatus(t, f, base, head)
	if status != http.StatusOK || got != "ahead" {
		t.Errorf("hook response = %d %q, want 200 ahead", status, got)
	}
	if hookCalls != 1 {
		t.Errorf("hook calls = %d, want 1", hookCalls)
	}
}
