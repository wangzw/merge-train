package github

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit/repo"
)

const (
	refsTestOwner = "acme"
	refsTestRepo  = "project"
	refsTestBase  = "/repos/" + refsTestOwner + "/" + refsTestRepo
)

type refsTestRef struct {
	Ref    string `json:"ref"`
	Object struct {
		SHA  string `json:"sha"`
		Type string `json:"type"`
	} `json:"object"`
}

type refsTestPull struct {
	Number  int    `json:"number"`
	State   string `json:"state"`
	Title   string `json:"title"`
	Body    string `json:"body"`
	URL     string `json:"url"`
	HTMLURL string `json:"html_url"`
	Head    struct {
		Ref   string `json:"ref"`
		SHA   string `json:"sha"`
		Label string `json:"label"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

type refsTestErrorBody struct {
	Message string `json:"message"`
	Errors  []struct {
		Resource string `json:"resource"`
		Code     string `json:"code"`
		Field    string `json:"field"`
		Message  string `json:"message"`
	} `json:"errors"`
}

func refsTestNewRepo(t *testing.T) *repo.Repo {
	t.Helper()
	return repo.NewRepo(t, repo.WithRoot(t.TempDir()))
}

func refsTestNewFake(t *testing.T, remote Remote) *FakeGitHub {
	t.Helper()
	f := New(Config{Owner: refsTestOwner, Repo: refsTestRepo, Remote: remote})
	t.Cleanup(f.Close)
	return f
}

func refsTestDo(t *testing.T, f *FakeGitHub, method, path string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, f.URL()+path, reader)
	if err != nil {
		t.Fatalf("construct %s %s: %v", method, path, err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		_ = resp.Body.Close()
		t.Fatalf("read %s %s response: %v", method, path, err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close %s %s response: %v", method, path, err)
	}
	return resp, respBody
}

func refsTestJSON(t *testing.T, payload any) []byte {
	t.Helper()
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	return data
}

func refsTestDecode(t *testing.T, body []byte, target any) {
	t.Helper()
	if err := json.Unmarshal(body, target); err != nil {
		t.Fatalf("decode %q: %v", string(body), err)
	}
}

func refsTestRequireMapKeys(t *testing.T, doc map[string]any, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if _, ok := doc[key]; !ok {
			t.Fatalf("JSON missing key %q in %v", key, doc)
		}
	}
}

func refsTestRequireError(t *testing.T, body []byte, resource, code string) {
	t.Helper()
	var errBody refsTestErrorBody
	refsTestDecode(t, body, &errBody)
	if errBody.Message == "" {
		t.Fatalf("error body has empty message: %s", body)
	}
	for _, item := range errBody.Errors {
		if item.Resource == resource && item.Code == code {
			return
		}
	}
	t.Fatalf("error body %s missing resource=%q code=%q", body, resource, code)
}

var refsTestLinkPattern = regexp.MustCompile(`<([^>]+)>;\s*rel="([^"]+)"`)

func refsTestParseLinks(header string) map[string]string {
	links := make(map[string]string)
	for _, match := range refsTestLinkPattern.FindAllStringSubmatch(header, -1) {
		links[match[2]] = match[1]
	}
	return links
}

// TestRefEndpointsUseRemoteAndPreserveFastForwardSemantics checks ref reads, fast-forward updates, rejections, deletion and conditional GETs against the sandbox remote.
func TestRefEndpointsUseRemoteAndPreserveFastForwardSemantics(t *testing.T) {
	r := refsTestNewRepo(t)
	base := r.Commit("main", map[string]string{"README.md": "base"})
	r.Push("main")
	ff := r.Commit("main", map[string]string{"README.md": "fast-forward"})

	slashBranch := "train/main/2026-12-14"
	slashEncoded := "train%2Fmain%2F2026-12-14"
	slash1 := r.Commit(slashBranch, map[string]string{"train.txt": "one"})
	r.Push(slashBranch)
	slash2 := r.Commit(slashBranch, map[string]string{"train.txt": "two"})

	r.ResetBranch("side", base)
	divergent := r.Commit("side", map[string]string{"side.txt": "divergent"})
	r.Push("side")

	f := refsTestNewFake(t, r)
	getRefPath := func(branch string) string {
		return refsTestBase + "/git/ref/heads/" + branch
	}
	refsPath := func(branch string) string {
		return refsTestBase + "/git/refs/heads/" + branch
	}

	resp, body := refsTestDo(t, f, http.MethodGet, getRefPath("main"), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET ref main status = %d, body %s", resp.StatusCode, body)
	}
	var gotRef refsTestRef
	refsTestDecode(t, body, &gotRef)
	if gotRef.Ref != "refs/heads/main" || gotRef.Object.SHA != base || gotRef.Object.Type != "commit" {
		t.Fatalf("GET ref main = %+v, want refs/heads/main at %s", gotRef, base)
	}
	var rawRef map[string]any
	refsTestDecode(t, body, &rawRef)
	refsTestRequireMapKeys(t, rawRef, "ref", "object")
	objectMap, ok := rawRef["object"].(map[string]any)
	if !ok {
		t.Fatalf("ref object is not an object: %v", rawRef)
	}
	refsTestRequireMapKeys(t, objectMap, "sha", "type")
	etag := resp.Header.Get("ETag")
	if etag == "" {
		t.Fatal("GET ref main missing ETag")
	}
	resp, body = refsTestDo(t, f, http.MethodGet, getRefPath("main"), nil, map[string]string{"If-None-Match": etag})
	if resp.StatusCode != http.StatusNotModified || len(body) != 0 || resp.Header.Get("ETag") != etag {
		t.Fatalf("GET ref main conditional status=%d body=%q ETag=%q", resp.StatusCode, body, resp.Header.Get("ETag"))
	}

	resp, body = refsTestDo(t, f, http.MethodGet, getRefPath("missing"), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET missing ref status = %d, want 404", resp.StatusCode)
	}
	var notFound refsTestErrorBody
	refsTestDecode(t, body, &notFound)
	if notFound.Message == "" {
		t.Fatalf("missing ref body = %s, want message", body)
	}

	resp, body = refsTestDo(t, f, http.MethodGet, getRefPath(slashEncoded), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET encoded slash ref status = %d, body %s", resp.StatusCode, body)
	}
	refsTestDecode(t, body, &gotRef)
	if gotRef.Ref != "refs/heads/"+slashBranch || gotRef.Object.SHA != slash1 {
		t.Fatalf("GET encoded slash ref = %+v, want %s at %s", gotRef, slashBranch, slash1)
	}

	payload := refsTestJSON(t, map[string]any{"sha": slash2, "force": false})
	resp, body = refsTestDo(t, f, http.MethodPatch, refsPath(slashEncoded), payload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH encoded slash ref status = %d, body %s", resp.StatusCode, body)
	}
	refsTestDecode(t, body, &gotRef)
	if gotRef.Ref != "refs/heads/"+slashBranch || gotRef.Object.SHA != slash2 || gotRef.Object.Type != "commit" {
		t.Fatalf("PATCH encoded slash ref = %+v, want %s at %s", gotRef, slashBranch, slash2)
	}
	if head, ok := r.RemoteHead(slashBranch); !ok || head != slash2 {
		t.Fatalf("remote slash head = %q, %v; want %s", head, ok, slash2)
	}

	payload = refsTestJSON(t, map[string]any{"sha": ff, "force": false})
	resp, body = refsTestDo(t, f, http.MethodPatch, refsPath("main"), payload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH fast-forward status = %d, body %s", resp.StatusCode, body)
	}
	refsTestDecode(t, body, &gotRef)
	if gotRef.Object.SHA != ff {
		t.Fatalf("PATCH fast-forward ref = %+v, want sha %s", gotRef, ff)
	}
	if head, ok := r.RemoteHead("main"); !ok || head != ff {
		t.Fatalf("remote main head = %q, %v; want %s", head, ok, ff)
	}
	resp, body = refsTestDo(t, f, http.MethodGet, getRefPath("main"), nil, nil)
	refsTestDecode(t, body, &gotRef)
	if resp.StatusCode != http.StatusOK || gotRef.Object.SHA != ff {
		t.Fatalf("GET ref after fast-forward status=%d ref=%+v, want %s", resp.StatusCode, gotRef, ff)
	}

	payload = refsTestJSON(t, map[string]any{"sha": divergent, "force": false})
	resp, body = refsTestDo(t, f, http.MethodPatch, refsPath("main"), payload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("PATCH non-fast-forward status = %d, want 422, body %s", resp.StatusCode, body)
	}
	var nonFF refsTestErrorBody
	refsTestDecode(t, body, &nonFF)
	if nonFF.Message == "" {
		t.Fatal("PATCH non-fast-forward error has empty message")
	}
	if head, ok := r.RemoteHead("main"); !ok || head != ff {
		t.Fatalf("remote main after non-fast-forward = %q, %v; want %s", head, ok, ff)
	}

	payload = refsTestJSON(t, map[string]any{"sha": slash2, "force": true})
	resp, body = refsTestDo(t, f, http.MethodPatch, refsPath("main"), payload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("PATCH force=true status = %d, want 422, body %s", resp.StatusCode, body)
	}
	if head, ok := r.RemoteHead("main"); !ok || head != ff {
		t.Fatalf("remote main after force=true = %q, %v; want %s", head, ok, ff)
	}

	f.SetPushRestriction("main", "protected-main")
	payload = refsTestJSON(t, map[string]any{"sha": slash2, "force": false})
	resp, body = refsTestDo(t, f, http.MethodPatch, refsPath("main"), payload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("PATCH restricted status = %d, want 422, body %s", resp.StatusCode, body)
	}
	refsTestRequireError(t, body, "ProtectedBranch", "protected")
	if head, ok := r.RemoteHead("main"); !ok || head != ff {
		t.Fatalf("remote main after restriction = %q, %v; want %s", head, ok, ff)
	}
	f.SetPushRestriction("main", "")
	resp, body = refsTestDo(t, f, http.MethodPatch, refsPath("main"), payload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH after clearing restriction status = %d, body %s", resp.StatusCode, body)
	}
	if head, ok := r.RemoteHead("main"); !ok || head != slash2 {
		t.Fatalf("remote main after clearing restriction = %q, %v; want %s", head, ok, slash2)
	}

	payload = refsTestJSON(t, map[string]any{"sha": ff, "force": false})
	resp, body = refsTestDo(t, f, http.MethodPatch, refsPath("missing"), payload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("PATCH missing branch status = %d, want 422, body %s", resp.StatusCode, body)
	}

	resp, body = refsTestDo(t, f, http.MethodDelete, refsPath(slashEncoded), nil, nil)
	if resp.StatusCode != http.StatusNoContent || len(body) != 0 {
		t.Fatalf("DELETE slash branch status=%d body=%q, want 204 empty", resp.StatusCode, body)
	}
	if head, ok := r.RemoteHead(slashBranch); ok {
		t.Fatalf("remote slash branch still at %q after delete", head)
	}
	resp, body = refsTestDo(t, f, http.MethodGet, getRefPath(slashEncoded), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET deleted ref status = %d, want 404, body %s", resp.StatusCode, body)
	}
	resp, body = refsTestDo(t, f, http.MethodDelete, refsPath(slashEncoded), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("DELETE missing branch status = %d, want 404, body %s", resp.StatusCode, body)
	}
}

// TestPullRequestEndpointsLifecycleAndFiltering checks pull request creation, duplicate rejection, filtering, closing, recreation, pagination and request copies.
func TestPullRequestEndpointsLifecycleAndFiltering(t *testing.T) {
	r := refsTestNewRepo(t)
	base := r.Commit("main", map[string]string{"README.md": "base"})
	r.Push("main")
	b1 := r.Commit("b1", map[string]string{"b1.txt": "one"})
	r.Push("b1")
	r.ResetBranch("b2", base)
	b2 := r.Commit("b2", map[string]string{"b2.txt": "one"})
	r.Push("b2")
	r.ResetBranch("b3", base)
	b3 := r.Commit("b3", map[string]string{"b3.txt": "one"})
	r.Push("b3")

	f := refsTestNewFake(t, r)
	pullsPath := refsTestBase + "/pulls"

	firstBody := refsTestJSON(t, map[string]any{
		"title": "first pull",
		"body":  "first description",
		"head":  "b1",
		"base":  "main",
	})
	resp, body := refsTestDo(t, f, http.MethodPost, pullsPath, firstBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST pull status = %d, body %s", resp.StatusCode, body)
	}
	var first refsTestPull
	refsTestDecode(t, body, &first)
	if first.Number != 1 || first.State != "open" || first.Title != "first pull" || first.Body != "first description" {
		t.Fatalf("first pull = %+v", first)
	}
	if first.Head.Ref != "b1" || first.Head.SHA != b1 || first.Head.Label != "acme:b1" || first.Base.Ref != "main" {
		t.Fatalf("first pull refs = %+v", first)
	}
	if first.URL != f.URL()+"/repos/acme/project/pulls/1" || first.HTMLURL != f.URL()+"/acme/project/pull/1" {
		t.Fatalf("first pull urls = %q %q", first.URL, first.HTMLURL)
	}
	var rawPull map[string]any
	refsTestDecode(t, body, &rawPull)
	refsTestRequireMapKeys(t, rawPull, "number", "state", "title", "body", "url", "html_url", "head", "base")
	headMap, ok := rawPull["head"].(map[string]any)
	if !ok {
		t.Fatalf("pull head is not an object: %v", rawPull)
	}
	refsTestRequireMapKeys(t, headMap, "ref", "sha", "label")
	baseMap, ok := rawPull["base"].(map[string]any)
	if !ok {
		t.Fatalf("pull base is not an object: %v", rawPull)
	}
	refsTestRequireMapKeys(t, baseMap, "ref")
	if got := f.store.checksFor(b1); len(got) != 0 {
		t.Fatalf("PR creation auto-created check-runs: %+v", got)
	}
	if got := f.store.runsSnapshot(); len(got) != 0 {
		t.Fatalf("PR creation auto-created workflow runs: %+v", got)
	}

	resp, body = refsTestDo(t, f, http.MethodPost, pullsPath, firstBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("duplicate POST pull status = %d, want 422, body %s", resp.StatusCode, body)
	}
	refsTestRequireError(t, body, "PullRequest", "already_exists")

	secondBody := refsTestJSON(t, map[string]any{"title": "second pull", "head": "b2", "base": "main"})
	resp, body = refsTestDo(t, f, http.MethodPost, pullsPath, secondBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST second pull status = %d, body %s", resp.StatusCode, body)
	}
	var second refsTestPull
	refsTestDecode(t, body, &second)
	if second.Number != 2 || second.Head.Ref != "b2" || second.Head.SHA != b2 {
		t.Fatalf("second pull = %+v", second)
	}

	thirdBody := refsTestJSON(t, map[string]any{"title": "third pull", "head": "acme:b3", "base": "main"})
	resp, body = refsTestDo(t, f, http.MethodPost, pullsPath, thirdBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST third pull status = %d, body %s", resp.StatusCode, body)
	}
	var third refsTestPull
	refsTestDecode(t, body, &third)
	if third.Number != 3 || third.Head.Ref != "b3" || third.Head.SHA != b3 || third.Head.Label != "acme:b3" {
		t.Fatalf("third pull = %+v", third)
	}

	missingHeadBody := refsTestJSON(t, map[string]any{"title": "missing", "head": "absent", "base": "main"})
	resp, body = refsTestDo(t, f, http.MethodPost, pullsPath, missingHeadBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("POST missing head pull status = %d, want 422, body %s", resp.StatusCode, body)
	}
	var missingHeadErr refsTestErrorBody
	refsTestDecode(t, body, &missingHeadErr)
	if missingHeadErr.Message == "" {
		t.Fatal("missing head pull error has empty message")
	}

	missingBaseBody := refsTestJSON(t, map[string]any{"title": "missing base", "head": "b1", "base": "absent-base"})
	resp, body = refsTestDo(t, f, http.MethodPost, pullsPath, missingBaseBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("POST missing base pull status = %d, want 422, body %s", resp.StatusCode, body)
	}
	var missingBaseErr refsTestErrorBody
	refsTestDecode(t, body, &missingBaseErr)
	if missingBaseErr.Message == "" {
		t.Fatal("missing base pull error has empty message")
	}
	foundBaseField := false
	for _, item := range missingBaseErr.Errors {
		if item.Field == "base" && strings.Contains(item.Message, "absent-base") {
			foundBaseField = true
			break
		}
	}
	if !foundBaseField {
		t.Fatalf("missing base pull errors did not name base field: %s", body)
	}

	query := url.Values{"head": {"acme:b1"}, "state": {"open"}}.Encode()
	resp, body = refsTestDo(t, f, http.MethodGet, pullsPath+"?"+query, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET pulls filtered status = %d, body %s", resp.StatusCode, body)
	}
	var openFiltered []refsTestPull
	refsTestDecode(t, body, &openFiltered)
	if len(openFiltered) != 1 || openFiltered[0].Number != 1 {
		t.Fatalf("GET pulls head=acme:b1 state=open = %+v", openFiltered)
	}

	query = url.Values{"head": {"acme:absent"}, "state": {"open"}}.Encode()
	resp, body = refsTestDo(t, f, http.MethodGet, pullsPath+"?"+query, nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("GET pulls absent head status=%d body=%q, want []", resp.StatusCode, body)
	}

	resp, body = refsTestDo(t, f, http.MethodGet, pullsPath+"?state=all", nil, nil)
	var allPulls []refsTestPull
	refsTestDecode(t, body, &allPulls)
	if resp.StatusCode != http.StatusOK || len(allPulls) != 3 {
		t.Fatalf("GET pulls state=all status=%d pulls=%+v", resp.StatusCode, allPulls)
	}
	for i, want := range []int{1, 2, 3} {
		if allPulls[i].Number != want {
			t.Fatalf("all pull %d number = %d, want %d", i, allPulls[i].Number, want)
		}
	}
	resp, body = refsTestDo(t, f, http.MethodGet, pullsPath+"?state=closed", nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("GET pulls closed status=%d body=%q, want []", resp.StatusCode, body)
	}

	f.SetChecks(b1,
		CheckRun{ID: 10, Name: "build", Status: "completed", Conclusion: "failure"},
		CheckRun{ID: 11, Name: "lint", Status: "queued"},
	)
	beforeChecks := f.store.checksFor(b1)
	if len(beforeChecks) != 2 {
		t.Fatalf("seed checks = %+v, want 2", beforeChecks)
	}
	closeBody := refsTestJSON(t, map[string]any{"state": "closed"})
	resp, body = refsTestDo(t, f, http.MethodPatch, pullsPath+"/1", closeBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH close pull status = %d, body %s", resp.StatusCode, body)
	}
	var closed refsTestPull
	refsTestDecode(t, body, &closed)
	if closed.Number != 1 || closed.State != "closed" || closed.Head.SHA != b1 {
		t.Fatalf("closed pull = %+v", closed)
	}
	afterChecks := f.store.checksFor(b1)
	if !reflect.DeepEqual(beforeChecks, afterChecks) {
		t.Fatalf("closing pull changed check-runs: before=%+v after=%+v", beforeChecks, afterChecks)
	}

	query = url.Values{"head": {"acme:b1"}, "state": {"open"}}.Encode()
	resp, body = refsTestDo(t, f, http.MethodGet, pullsPath+"?"+query, nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("GET open pulls after close status=%d body=%q, want []", resp.StatusCode, body)
	}
	query = url.Values{"head": {"acme:b1"}, "state": {"closed"}}.Encode()
	resp, body = refsTestDo(t, f, http.MethodGet, pullsPath+"?"+query, nil, nil)
	var closedFiltered []refsTestPull
	refsTestDecode(t, body, &closedFiltered)
	if resp.StatusCode != http.StatusOK || len(closedFiltered) != 1 || closedFiltered[0].Number != 1 {
		t.Fatalf("GET closed pulls = status %d %+v", resp.StatusCode, closedFiltered)
	}

	resp, body = refsTestDo(t, f, http.MethodPost, pullsPath, firstBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST recreated pull status = %d, body %s", resp.StatusCode, body)
	}
	var recreated refsTestPull
	refsTestDecode(t, body, &recreated)
	if recreated.Number != 4 || recreated.State != "open" || recreated.Head.SHA != b1 {
		t.Fatalf("recreated pull = %+v", recreated)
	}

	resp, body = refsTestDo(t, f, http.MethodPatch, pullsPath+"/999", closeBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("PATCH missing pull status = %d, want 404, body %s", resp.StatusCode, body)
	}
	resp, body = refsTestDo(t, f, http.MethodPatch, pullsPath+"/not-a-number", closeBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("PATCH non-numeric pull status = %d, want 404, body %s", resp.StatusCode, body)
	}
	invalidStateBody := refsTestJSON(t, map[string]any{"state": "merged"})
	resp, body = refsTestDo(t, f, http.MethodPatch, pullsPath+"/2", invalidStateBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("PATCH invalid pull state status = %d, want 422, body %s", resp.StatusCode, body)
	}

	pagePath := pullsPath + "?state=open&per_page=2&page=1"
	resp, body = refsTestDo(t, f, http.MethodGet, pagePath, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET pulls page1 status = %d, body %s", resp.StatusCode, body)
	}
	var page1 []refsTestPull
	refsTestDecode(t, body, &page1)
	if len(page1) != 2 || page1[0].Number != 2 || page1[1].Number != 3 {
		t.Fatalf("pulls page1 = %+v, want numbers [2 3]", page1)
	}
	pageETag := resp.Header.Get("ETag")
	pageLink := resp.Header.Get("Link")
	if pageETag == "" || pageLink == "" {
		t.Fatalf("pulls page1 ETag=%q Link=%q", pageETag, pageLink)
	}
	links := refsTestParseLinks(pageLink)
	nextLink, ok := links["next"]
	if !ok {
		t.Fatalf("pulls page1 missing next link: %q", pageLink)
	}
	baseURL, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse fake URL: %v", err)
	}
	nextURL, err := url.Parse(nextLink)
	if err != nil {
		t.Fatalf("parse next link %q: %v", nextLink, err)
	}
	if !nextURL.IsAbs() || nextURL.Scheme != baseURL.Scheme || nextURL.Host != baseURL.Host {
		t.Fatalf("next link %q is not absolute for %q", nextLink, baseURL)
	}
	if nextURL.Query().Get("state") != "open" || nextURL.Query().Get("per_page") != "2" || nextURL.Query().Get("page") != "2" {
		t.Fatalf("next link query = %v", nextURL.Query())
	}
	resp, body = refsTestDo(t, f, http.MethodGet, pagePath, nil, map[string]string{"If-None-Match": pageETag})
	if resp.StatusCode != http.StatusNotModified || len(body) != 0 || resp.Header.Get("ETag") != pageETag || resp.Header.Get("Link") != pageLink {
		t.Fatalf("pulls conditional status=%d body=%q ETag=%q Link=%q", resp.StatusCode, body, resp.Header.Get("ETag"), resp.Header.Get("Link"))
	}
	resp, body = refsTestDo(t, f, http.MethodGet, nextURL.RequestURI(), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET pulls page2 status = %d, body %s", resp.StatusCode, body)
	}
	var page2 []refsTestPull
	refsTestDecode(t, body, &page2)
	if len(page2) != 1 || page2[0].Number != 4 {
		t.Fatalf("pulls page2 = %+v, want number 4", page2)
	}
	if links2 := refsTestParseLinks(resp.Header.Get("Link")); links2["next"] != "" {
		t.Fatalf("pulls page2 has next link: %v", links2)
	}

	requests := f.Requests()
	if len(requests) == 0 {
		t.Fatal("no requests recorded")
	}
	createRequest := requests[0]
	if createRequest.Method != http.MethodPost || createRequest.Path != pullsPath || createRequest.Route != pullsPath ||
		!createRequest.Modelled || createRequest.Status != http.StatusCreated {
		t.Fatalf("create request metadata = %+v", createRequest)
	}
	if !bytes.Equal(createRequest.Body, firstBody) || createRequest.Headers.Get("Content-Type") != "application/json" {
		t.Fatalf("create request body/header = %q %q", createRequest.Body, createRequest.Headers.Get("Content-Type"))
	}
	createRequest.Body[0] = 'X'
	createRequest.Route = "changed"
	createRequest.Headers.Set("Content-Type", "changed")
	if createRequest.Query != nil {
		createRequest.Query.Set("injected", "1")
	}
	fresh := f.Requests()
	if !bytes.Equal(fresh[0].Body, firstBody) || fresh[0].Route != pullsPath ||
		fresh[0].Headers.Get("Content-Type") != "application/json" || fresh[0].Query.Get("injected") != "" {
		t.Fatalf("request snapshot mutation leaked: %+v", fresh[0])
	}
}

// TestProtectionAndRulesetEndpoints checks branch protection and ruleset responses, conditional GETs and branch-name path encoding.
func TestProtectionAndRulesetEndpoints(t *testing.T) {
	r := refsTestNewRepo(t)
	f := refsTestNewFake(t, r)
	protectionPath := func(branch string) string {
		return refsTestBase + "/branches/" + branch + "/protection"
	}
	rulesPath := func(branch string) string {
		return refsTestBase + "/rules/branches/" + branch
	}

	resp, body := refsTestDo(t, f, http.MethodGet, protectionPath("main"), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unset protection status = %d, want 404, body %s", resp.StatusCode, body)
	}
	var notProtected refsTestErrorBody
	refsTestDecode(t, body, &notProtected)
	if notProtected.Message == "" {
		t.Fatal("unset protection body has empty message")
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("main"), nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("unset ruleset status=%d body=%q, want []", resp.StatusCode, body)
	}
	emptyRulesETag := resp.Header.Get("ETag")
	if emptyRulesETag == "" {
		t.Fatal("unset ruleset missing ETag")
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("main"), nil, map[string]string{"If-None-Match": emptyRulesETag})
	if resp.StatusCode != http.StatusNotModified || len(body) != 0 || resp.Header.Get("ETag") != emptyRulesETag {
		t.Fatalf("unset ruleset conditional status=%d body=%q ETag=%q", resp.StatusCode, body, resp.Header.Get("ETag"))
	}

	f.SetProtection("main",
		RequiredCheck{Context: "unit"},
		RequiredCheck{Context: "lint", AppID: 42},
	)
	resp, body = refsTestDo(t, f, http.MethodGet, protectionPath("main"), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET protection status = %d, body %s", resp.StatusCode, body)
	}
	var protectionDoc map[string]any
	refsTestDecode(t, body, &protectionDoc)
	requiredStatusChecks, ok := protectionDoc["required_status_checks"].(map[string]any)
	if !ok {
		t.Fatalf("protection body missing required_status_checks: %v", protectionDoc)
	}
	contexts, ok := requiredStatusChecks["contexts"].([]any)
	if !ok || len(contexts) != 2 || contexts[0] != "unit" || contexts[1] != "lint" {
		t.Fatalf("protection contexts = %v", requiredStatusChecks["contexts"])
	}
	checks, ok := requiredStatusChecks["checks"].([]any)
	if !ok || len(checks) != 2 {
		t.Fatalf("protection checks = %v", requiredStatusChecks["checks"])
	}
	unitCheck, ok := checks[0].(map[string]any)
	if !ok || unitCheck["context"] != "unit" {
		t.Fatalf("unit check = %v", checks[0])
	}
	unitAppID, present := unitCheck["app_id"]
	if !present || unitAppID != nil {
		t.Fatalf("unbound check app_id = %v present=%v, want null", unitAppID, present)
	}
	lintCheck, ok := checks[1].(map[string]any)
	if !ok || lintCheck["context"] != "lint" {
		t.Fatalf("lint check = %v", checks[1])
	}
	lintAppID, ok := lintCheck["app_id"].(float64)
	if !ok || lintAppID != 42 {
		t.Fatalf("bound check app_id = %v, want 42", lintCheck["app_id"])
	}
	protectionETag := resp.Header.Get("ETag")
	if protectionETag == "" {
		t.Fatal("GET protection missing ETag")
	}
	resp, body = refsTestDo(t, f, http.MethodGet, protectionPath("main"), nil, map[string]string{"If-None-Match": protectionETag})
	if resp.StatusCode != http.StatusNotModified || len(body) != 0 || resp.Header.Get("ETag") != protectionETag {
		t.Fatalf("GET protection conditional status=%d body=%q ETag=%q", resp.StatusCode, body, resp.Header.Get("ETag"))
	}

	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("main"), nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("ruleset before SetRuleset status=%d body=%q, want []", resp.StatusCode, body)
	}

	f.SetRuleset("main",
		RequiredCheck{Context: "lint", AppID: 42},
		RequiredCheck{Context: "e2e"},
	)
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("main"), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET ruleset status = %d, body %s", resp.StatusCode, body)
	}
	var rawRules []map[string]any
	refsTestDecode(t, body, &rawRules)
	if len(rawRules) != 1 || rawRules[0]["type"] != "required_status_checks" {
		t.Fatalf("ruleset body = %v", rawRules)
	}
	parameters, ok := rawRules[0]["parameters"].(map[string]any)
	if !ok {
		t.Fatalf("ruleset parameters missing: %v", rawRules[0])
	}
	ruleChecks, ok := parameters["required_status_checks"].([]any)
	if !ok || len(ruleChecks) != 2 {
		t.Fatalf("ruleset required_status_checks = %v", parameters["required_status_checks"])
	}
	ruleLint, ok := ruleChecks[0].(map[string]any)
	if !ok || ruleLint["context"] != "lint" {
		t.Fatalf("ruleset lint check = %v", ruleChecks[0])
	}
	if integration, present := ruleLint["integration_id"]; !present || integration != float64(42) {
		t.Fatalf("ruleset lint integration_id = %v present=%v, want 42", integration, present)
	}
	ruleE2E, ok := ruleChecks[1].(map[string]any)
	if !ok || ruleE2E["context"] != "e2e" {
		t.Fatalf("ruleset e2e check = %v", ruleChecks[1])
	}
	if integration, present := ruleE2E["integration_id"]; !present || integration != float64(0) {
		t.Fatalf("ruleset unbound integration_id = %v present=%v, want 0", integration, present)
	}
	rulesETag := resp.Header.Get("ETag")
	if rulesETag == "" {
		t.Fatal("GET ruleset missing ETag")
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("main"), nil, map[string]string{"If-None-Match": rulesETag})
	if resp.StatusCode != http.StatusNotModified || len(body) != 0 || resp.Header.Get("ETag") != rulesETag {
		t.Fatalf("GET ruleset conditional status=%d body=%q ETag=%q", resp.StatusCode, body, resp.Header.Get("ETag"))
	}

	resp, body = refsTestDo(t, f, http.MethodGet, protectionPath("main"), nil, nil)
	refsTestDecode(t, body, &protectionDoc)
	requiredStatusChecks, _ = protectionDoc["required_status_checks"].(map[string]any)
	checks, _ = requiredStatusChecks["checks"].([]any)
	if resp.StatusCode != http.StatusOK || len(checks) != 2 {
		t.Fatalf("protection after SetRuleset status=%d checks=%v, want only protection checks", resp.StatusCode, checks)
	}

	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("main")+"?per_page=1&page=1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET ruleset page1 status = %d, body %s", resp.StatusCode, body)
	}
	var rulesPage1 []map[string]any
	refsTestDecode(t, body, &rulesPage1)
	if len(rulesPage1) != 1 || rulesPage1[0]["type"] != "required_status_checks" {
		t.Fatalf("ruleset page1 = %v", rulesPage1)
	}
	if links := refsTestParseLinks(resp.Header.Get("Link")); links["next"] != "" {
		t.Fatalf("single-rule page1 has next link: %v", links)
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("main")+"?per_page=1&page=2", nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("GET ruleset page2 status=%d body=%q, want []", resp.StatusCode, body)
	}

	slashBranch := "train/main/2026-12-14"
	slashEncoded := "train%2Fmain%2F2026-12-14"
	f.SetProtection(slashBranch, RequiredCheck{Context: "slash-check"})
	resp, body = refsTestDo(t, f, http.MethodGet, protectionPath(slashEncoded), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET slash protection status = %d, body %s", resp.StatusCode, body)
	}
	refsTestDecode(t, body, &protectionDoc)
	requiredStatusChecks, _ = protectionDoc["required_status_checks"].(map[string]any)
	contexts, _ = requiredStatusChecks["contexts"].([]any)
	checks, _ = requiredStatusChecks["checks"].([]any)
	if len(contexts) != 1 || contexts[0] != "slash-check" || len(checks) != 1 {
		t.Fatalf("slash protection = %v", protectionDoc)
	}
	slashCheck, _ := checks[0].(map[string]any)
	if slashCheck["context"] != "slash-check" || slashCheck["app_id"] != nil {
		t.Fatalf("slash protection check = %v", slashCheck)
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath(slashEncoded), nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("slash ruleset unset status=%d body=%q, want []", resp.StatusCode, body)
	}
	f.SetRuleset(slashBranch, RequiredCheck{Context: "slash-rule"})
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath(slashEncoded), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET slash ruleset status = %d, body %s", resp.StatusCode, body)
	}
	refsTestDecode(t, body, &rawRules)
	if len(rawRules) != 1 {
		t.Fatalf("slash ruleset rules = %v", rawRules)
	}
	parameters, _ = rawRules[0]["parameters"].(map[string]any)
	ruleChecks, _ = parameters["required_status_checks"].([]any)
	if len(ruleChecks) != 1 {
		t.Fatalf("slash ruleset checks = %v", ruleChecks)
	}
	slashRule, _ := ruleChecks[0].(map[string]any)
	if slashRule["context"] != "slash-rule" || slashRule["integration_id"] != float64(0) {
		t.Fatalf("slash ruleset check = %v", slashRule)
	}

	resp, body = refsTestDo(t, f, http.MethodGet, protectionPath("release"), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET unset release protection status = %d, want 404, body %s", resp.StatusCode, body)
	}
}

// TestRefFaultInjectionAndUnmodelledRequests checks ref fault injection, apply-then-fail, request recording and unmodelled route diagnostics.
func TestRefFaultInjectionAndUnmodelledRequests(t *testing.T) {
	r := refsTestNewRepo(t)
	base := r.Commit("main", map[string]string{"README.md": "base"})
	r.Push("main")
	next := r.Commit("main", map[string]string{"README.md": "next"})

	f := refsTestNewFake(t, r)
	patchPath := refsTestBase + "/git/refs/heads/main"
	payload := refsTestJSON(t, map[string]any{"sha": next, "force": false})
	headers := map[string]string{"Content-Type": "application/json"}

	f.Inject(Fault{
		Endpoint: "PATCH /repos/{owner}/{repo}/git/refs/heads/{branch}",
		Status:   http.StatusTooManyRequests,
		Body:     `{"message":"rate limited"}`,
		Headers: map[string]string{
			"Retry-After":           "7",
			"X-RateLimit-Reset":     "1700000000",
			"X-RateLimit-Remaining": "0",
			"X-RateLimit-Limit":     "5000",
			"X-RateLimit-Resource":  "core",
		},
		Times: 1,
	})
	resp, body := refsTestDo(t, f, http.MethodPatch, patchPath, payload, headers)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("injected fault status = %d, want 429, body %s", resp.StatusCode, body)
	}
	if string(body) != `{"message":"rate limited"}` {
		t.Fatalf("injected fault body = %q", body)
	}
	if resp.Header.Get("Retry-After") != "7" || resp.Header.Get("X-RateLimit-Reset") != "1700000000" ||
		resp.Header.Get("X-RateLimit-Remaining") != "0" || resp.Header.Get("X-RateLimit-Limit") != "5000" ||
		resp.Header.Get("X-RateLimit-Resource") != "core" {
		t.Fatalf("injected fault headers = %v", resp.Header)
	}
	if head, ok := r.RemoteHead("main"); !ok || head != base {
		t.Fatalf("fault without ApplyThenFail changed remote main to %q, want %s", head, base)
	}

	f.Inject(Fault{
		Endpoint:      "PATCH " + refsTestBase + "/git/refs/heads/main",
		Status:        http.StatusServiceUnavailable,
		ApplyThenFail: true,
		Times:         1,
	})
	resp, body = refsTestDo(t, f, http.MethodPatch, patchPath, payload, headers)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("apply-then-fail status = %d, want 503, body %s", resp.StatusCode, body)
	}
	if head, ok := r.RemoteHead("main"); !ok || head != next {
		t.Fatalf("apply-then-fail remote main = %q, %v; want %s", head, ok, next)
	}
	if left := f.UnconsumedFaults(); len(left) != 0 {
		t.Fatalf("unconsumed faults = %+v, want none", left)
	}

	requests := f.Requests()
	if len(requests) != 2 {
		t.Fatalf("recorded requests = %d, want 2", len(requests))
	}
	if requests[0].Status != http.StatusTooManyRequests || requests[1].Status != http.StatusServiceUnavailable {
		t.Fatalf("recorded fault statuses = %d, %d", requests[0].Status, requests[1].Status)
	}
	for i, request := range requests {
		if request.Method != http.MethodPatch || request.Path != patchPath ||
			request.Route != refsTestBase+"/git/refs/heads/{branch}" || !request.Modelled {
			t.Fatalf("recorded patch request %d = %+v", i, request)
		}
		if !bytes.Equal(request.Body, payload) {
			t.Fatalf("recorded patch request %d body = %q, want %q", i, request.Body, payload)
		}
	}

	resp, body = refsTestDo(t, f, http.MethodGet, refsTestBase+"/unknown/endpoint", nil, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unmodelled path status = %d, want 501, body %s", resp.StatusCode, body)
	}
	var unmodelledErr refsTestErrorBody
	refsTestDecode(t, body, &unmodelledErr)
	if unmodelledErr.Message == "" {
		t.Fatal("unmodelled response missing message")
	}
	resp, body = refsTestDo(t, f, http.MethodGet, "/repos/other/project/git/ref/heads/main", nil, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("wrong owner status = %d, want 501, body %s", resp.StatusCode, body)
	}
	resp, body = refsTestDo(t, f, http.MethodPost, refsTestBase+"/git/ref/heads/main", payload, headers)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unmodelled method status = %d, want 501, body %s", resp.StatusCode, body)
	}

	unmodelled := f.Unmodelled()
	if len(unmodelled) != 3 {
		t.Fatalf("unmodelled count = %d, want 3: %+v", len(unmodelled), unmodelled)
	}
	for i, wantPath := range []string{
		refsTestBase + "/unknown/endpoint",
		"/repos/other/project/git/ref/heads/main",
		refsTestBase + "/git/ref/heads/main",
	} {
		if unmodelled[i].Path != wantPath || unmodelled[i].Modelled || unmodelled[i].Route != "" ||
			unmodelled[i].Status != http.StatusNotImplemented {
			t.Fatalf("unmodelled[%d] = %+v, want path %q", i, unmodelled[i], wantPath)
		}
	}
	unmodelled[0].Path = "changed"
	if fresh := f.Unmodelled(); fresh[0].Path != refsTestBase+"/unknown/endpoint" {
		t.Fatalf("unmodelled snapshot mutation leaked: %q", fresh[0].Path)
	}
	all := f.Requests()
	if len(all) != 5 {
		t.Fatalf("recorded requests after unmodelled = %d, want 5", len(all))
	}
	for i, request := range all {
		if request.Seq != i+1 {
			t.Fatalf("request %d seq = %d, want %d", i, request.Seq, i+1)
		}
	}
	if len(f.Errors()) != 0 {
		t.Fatalf("handler errors recorded: %v", f.Errors())
	}
}

// TestPatchRefResolvesShortInputSHAInResponse checks that a successful ref update reports the full commit SHA resolved by the remote.
func TestPatchRefResolvesShortInputSHAInResponse(t *testing.T) {
	r := refsTestNewRepo(t)
	r.Commit("main", map[string]string{"README.md": "base"})
	r.Push("main")
	ff := r.Commit("other", map[string]string{"other.txt": "fast-forward"})
	r.Push("other")
	short := ff[:10]
	f := refsTestNewFake(t, r)
	payload := refsTestJSON(t, map[string]any{"sha": short, "force": false})
	resp, body := refsTestDo(t, f, http.MethodPatch, refsTestBase+"/git/refs/heads/main", payload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH short sha status = %d, body %s", resp.StatusCode, body)
	}
	var got refsTestRef
	refsTestDecode(t, body, &got)
	if got.Ref != "refs/heads/main" || got.Object.SHA != ff || len(got.Object.SHA) != 40 || got.Object.Type != "commit" {
		t.Fatalf("PATCH short sha response = %+v, want refs/heads/main at full %s", got, ff)
	}
	if head, ok := r.RemoteHead("main"); !ok || head != ff {
		t.Fatalf("remote main head = %q, %v; want %s", head, ok, ff)
	}
}

// TestPullRequestHeadSHATracksBranchMovement checks that pull request responses report the current head commit after fast-forward pushes and force pushes.
func TestPullRequestHeadSHATracksBranchMovement(t *testing.T) {
	r := refsTestNewRepo(t)
	base := r.Commit("main", map[string]string{"README.md": "base"})
	r.Push("main")
	b1 := r.Commit("b1", map[string]string{"b1.txt": "one"})
	r.Push("b1")
	f := refsTestNewFake(t, r)
	pullsPath := refsTestBase + "/pulls"
	createBody := refsTestJSON(t, map[string]any{"title": "tracked pull", "head": "b1", "base": "main"})
	resp, body := refsTestDo(t, f, http.MethodPost, pullsPath, createBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST pull status = %d, body %s", resp.StatusCode, body)
	}
	var created refsTestPull
	refsTestDecode(t, body, &created)
	if created.Head.SHA != b1 {
		t.Fatalf("created pull head sha = %q, want %q", created.Head.SHA, b1)
	}

	moved := r.Commit("b1", map[string]string{"b1.txt": "two"})
	r.Push("b1")
	resp, body = refsTestDo(t, f, http.MethodGet, pullsPath+"?head=acme:b1&state=open", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET pulls after fast-forward status = %d, body %s", resp.StatusCode, body)
	}
	var listed []refsTestPull
	refsTestDecode(t, body, &listed)
	if len(listed) != 1 || listed[0].Head.SHA != moved {
		t.Fatalf("GET pulls head after fast-forward = %+v, want sha %s", listed, moved)
	}

	r.ResetBranch("b1", base)
	resp, body = refsTestDo(t, f, http.MethodGet, pullsPath+"?head=acme:b1&state=open", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET pulls after force push status = %d, body %s", resp.StatusCode, body)
	}
	listed = nil
	refsTestDecode(t, body, &listed)
	if len(listed) != 1 || listed[0].Head.SHA != base {
		t.Fatalf("GET pulls head after force push = %+v, want sha %s", listed, base)
	}

	forced := r.Commit("b1", map[string]string{"b1.txt": "forced"})
	r.Push("b1")
	patchBody := refsTestJSON(t, map[string]any{"state": "open"})
	resp, body = refsTestDo(t, f, http.MethodPatch, pullsPath+"/1", patchBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH pull status = %d, body %s", resp.StatusCode, body)
	}
	var patched refsTestPull
	refsTestDecode(t, body, &patched)
	if patched.Head.SHA != forced {
		t.Fatalf("PATCH pull head sha = %q, want %q", patched.Head.SHA, forced)
	}
}

// TestHookAfterSkipsRejectedRefAndPullMutations checks that after-hooks do not run for rejected ref or pull request mutations.
func TestHookAfterSkipsRejectedRefAndPullMutations(t *testing.T) {
	r := refsTestNewRepo(t)
	r.Commit("main", map[string]string{"README.md": "base"})
	r.Push("main")
	b1 := r.Commit("b1", map[string]string{"b1.txt": "one"})
	r.Push("b1")
	f := refsTestNewFake(t, r)
	pullsPath := refsTestBase + "/pulls"
	pullBody := refsTestJSON(t, map[string]any{"title": "pull", "head": "b1", "base": "main"})
	resp, body := refsTestDo(t, f, http.MethodPost, pullsPath, pullBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST pull status = %d, body %s", resp.StatusCode, body)
	}

	var after int32
	f.KillAt("", HookAfter, func() {
		atomic.AddInt32(&after, 1)
	})

	f.SetPushRestriction("main", "protected-main")
	refPayload := refsTestJSON(t, map[string]any{"sha": b1, "force": false})
	resp, body = refsTestDo(t, f, http.MethodPatch, refsTestBase+"/git/refs/heads/main", refPayload, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("PATCH protected ref status = %d, want 422, body %s", resp.StatusCode, body)
	}
	if got := atomic.LoadInt32(&after); got != 0 {
		t.Fatalf("after-hook ran %d times for protected ref", got)
	}

	resp, body = refsTestDo(t, f, http.MethodPost, pullsPath, pullBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("duplicate POST pull status = %d, want 422, body %s", resp.StatusCode, body)
	}
	if got := atomic.LoadInt32(&after); got != 0 {
		t.Fatalf("after-hook ran %d times for duplicate pull", got)
	}

	closeBody := refsTestJSON(t, map[string]any{"state": "closed"})
	resp, body = refsTestDo(t, f, http.MethodPatch, pullsPath+"/999", closeBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("PATCH missing pull status = %d, want 404, body %s", resp.StatusCode, body)
	}
	if got := atomic.LoadInt32(&after); got != 0 {
		t.Fatalf("after-hook ran %d times for missing pull", got)
	}

	openBody := refsTestJSON(t, map[string]any{"state": "open"})
	resp, body = refsTestDo(t, f, http.MethodPatch, pullsPath+"/1", openBody, map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH existing pull status = %d, body %s", resp.StatusCode, body)
	}
	if got := atomic.LoadInt32(&after); got != 1 {
		t.Fatalf("after-hook count after successful pull patch = %d, want 1", got)
	}
}

// TestProtectionAndRulesetContentSingleSourceAndPaginationLinks checks exact protection and ruleset content, single-source branches and ruleset pagination links.
func TestProtectionAndRulesetContentSingleSourceAndPaginationLinks(t *testing.T) {
	r := refsTestNewRepo(t)
	f := refsTestNewFake(t, r)
	protectionPath := func(branch string) string {
		return refsTestBase + "/branches/" + branch + "/protection"
	}
	rulesPath := func(branch string) string {
		return refsTestBase + "/rules/branches/" + branch
	}

	f.SetProtection("protected-only",
		RequiredCheck{Context: "unit"},
		RequiredCheck{Context: "lint", AppID: 42},
	)
	resp, body := refsTestDo(t, f, http.MethodGet, protectionPath("protected-only"), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET protection status = %d, body %s", resp.StatusCode, body)
	}
	var protection struct {
		RequiredStatusChecks struct {
			Contexts []string `json:"contexts"`
			Checks   []struct {
				Context string `json:"context"`
				AppID   *int64 `json:"app_id"`
			} `json:"checks"`
		} `json:"required_status_checks"`
	}
	refsTestDecode(t, body, &protection)
	if !reflect.DeepEqual(protection.RequiredStatusChecks.Contexts, []string{"unit", "lint"}) {
		t.Fatalf("protection contexts = %v", protection.RequiredStatusChecks.Contexts)
	}
	if len(protection.RequiredStatusChecks.Checks) != 2 {
		t.Fatalf("protection checks = %+v", protection.RequiredStatusChecks.Checks)
	}
	if protection.RequiredStatusChecks.Checks[0].Context != "unit" || protection.RequiredStatusChecks.Checks[0].AppID != nil {
		t.Fatalf("unbound protection check = %+v", protection.RequiredStatusChecks.Checks[0])
	}
	if protection.RequiredStatusChecks.Checks[1].Context != "lint" || protection.RequiredStatusChecks.Checks[1].AppID == nil || *protection.RequiredStatusChecks.Checks[1].AppID != 42 {
		t.Fatalf("bound protection check = %+v", protection.RequiredStatusChecks.Checks[1])
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("protected-only"), nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("protected-only ruleset status=%d body=%q, want []", resp.StatusCode, body)
	}

	f.SetRuleset("rules-only",
		RequiredCheck{Context: "docs", AppID: 7},
		RequiredCheck{Context: "e2e"},
	)
	resp, body = refsTestDo(t, f, http.MethodGet, protectionPath("rules-only"), nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("rules-only protection status = %d, want 404, body %s", resp.StatusCode, body)
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("rules-only"), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET ruleset status = %d, body %s", resp.StatusCode, body)
	}
	var rules []struct {
		Type       string `json:"type"`
		Parameters struct {
			RequiredStatusChecks []struct {
				Context       string `json:"context"`
				IntegrationID int64  `json:"integration_id"`
			} `json:"required_status_checks"`
		} `json:"parameters"`
	}
	refsTestDecode(t, body, &rules)
	if len(rules) != 1 || rules[0].Type != "required_status_checks" {
		t.Fatalf("ruleset content = %+v", rules)
	}
	checks := rules[0].Parameters.RequiredStatusChecks
	if len(checks) != 2 {
		t.Fatalf("ruleset checks = %+v", checks)
	}
	if checks[0].Context != "docs" || checks[0].IntegrationID != 7 || checks[1].Context != "e2e" || checks[1].IntegrationID != 0 {
		t.Fatalf("ruleset check content = %+v", checks)
	}

	f.SetProtection("both", RequiredCheck{Context: "prot"})
	f.SetRuleset("both", RequiredCheck{Context: "rule"})
	resp, body = refsTestDo(t, f, http.MethodGet, protectionPath("both"), nil, nil)
	protection = struct {
		RequiredStatusChecks struct {
			Contexts []string `json:"contexts"`
			Checks   []struct {
				Context string `json:"context"`
				AppID   *int64 `json:"app_id"`
			} `json:"checks"`
		} `json:"required_status_checks"`
	}{}
	refsTestDecode(t, body, &protection)
	if resp.StatusCode != http.StatusOK || !reflect.DeepEqual(protection.RequiredStatusChecks.Contexts, []string{"prot"}) {
		t.Fatalf("both protection = %+v", protection)
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("both"), nil, nil)
	rules = nil
	refsTestDecode(t, body, &rules)
	if resp.StatusCode != http.StatusOK || len(rules) != 1 || len(rules[0].Parameters.RequiredStatusChecks) != 1 || rules[0].Parameters.RequiredStatusChecks[0].Context != "rule" {
		t.Fatalf("both ruleset = %+v", rules)
	}

	f.SetProtection("empty")
	resp, body = refsTestDo(t, f, http.MethodGet, protectionPath("empty"), nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET empty protection status = %d, body %s", resp.StatusCode, body)
	}
	var emptyProtection map[string]any
	refsTestDecode(t, body, &emptyProtection)
	required, ok := emptyProtection["required_status_checks"].(map[string]any)
	if !ok {
		t.Fatalf("empty protection body = %v", emptyProtection)
	}
	if contexts, ok := required["contexts"].([]any); !ok || len(contexts) != 0 {
		t.Fatalf("empty protection contexts = %v", required["contexts"])
	}
	if apiChecks, ok := required["checks"].([]any); !ok || len(apiChecks) != 0 {
		t.Fatalf("empty protection checks = %v", required["checks"])
	}

	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("rules-only")+"?per_page=1&page=1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET ruleset page1 status = %d, body %s", resp.StatusCode, body)
	}
	page1Links := refsTestParseLinks(resp.Header.Get("Link"))
	if _, ok := page1Links["next"]; ok {
		t.Fatalf("ruleset page1 has next link: %v", page1Links)
	}
	if _, ok := page1Links["prev"]; ok {
		t.Fatalf("ruleset page1 has prev link: %v", page1Links)
	}
	resp, body = refsTestDo(t, f, http.MethodGet, rulesPath("rules-only")+"?per_page=1&page=2", nil, nil)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "[]" {
		t.Fatalf("GET ruleset page2 status=%d body=%q, want []", resp.StatusCode, body)
	}
	page2Links := refsTestParseLinks(resp.Header.Get("Link"))
	prevLink, ok := page2Links["prev"]
	if !ok {
		t.Fatalf("ruleset page2 missing prev link: %q", resp.Header.Get("Link"))
	}
	baseURL, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse fake URL: %v", err)
	}
	prevURL, err := url.Parse(prevLink)
	if err != nil {
		t.Fatalf("parse prev link %q: %v", prevLink, err)
	}
	if !prevURL.IsAbs() || prevURL.Scheme != baseURL.Scheme || prevURL.Host != baseURL.Host {
		t.Fatalf("ruleset prev link %q is not absolute for %q", prevLink, baseURL)
	}
	if prevURL.Query().Get("per_page") != "1" || prevURL.Query().Get("page") != "1" {
		t.Fatalf("ruleset prev link query = %v", prevURL.Query())
	}

	abnormal := New(Config{Owner: refsTestOwner, Repo: refsTestRepo, AbnormalPaginationAfter: 1})
	t.Cleanup(abnormal.Close)
	abnormal.SetRuleset("main", RequiredCheck{Context: "unit"})
	resp, body = refsTestDo(t, abnormal, http.MethodGet, rulesPath("main")+"?per_page=1&page=1", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET abnormal ruleset status = %d, body %s", resp.StatusCode, body)
	}
	abnormalLinks := refsTestParseLinks(resp.Header.Get("Link"))
	nextLink, ok := abnormalLinks["next"]
	if !ok {
		t.Fatalf("abnormal ruleset missing next link: %q", resp.Header.Get("Link"))
	}
	nextURL, err := url.Parse(nextLink)
	if err != nil {
		t.Fatalf("parse abnormal next link %q: %v", nextLink, err)
	}
	if nextURL.Query().Get("per_page") != "1" || nextURL.Query().Get("page") != "2" {
		t.Fatalf("abnormal ruleset next link query = %v", nextURL.Query())
	}
}

// TestBrokenRemoteHandlersReturn500AndRecordError checks that ref and pull handlers return 500 and record errors when the remote reports a failure instead of failing the test goroutine.
func TestBrokenRemoteHandlersReturn500AndRecordError(t *testing.T) {
	wantErr := fmt.Errorf("remote git failed")
	f := New(Config{Owner: refsTestOwner, Repo: refsTestRepo, Remote: &coreTestBrokenRemote{err: wantErr}})
	t.Cleanup(f.Close)
	requests := []struct {
		method string
		path   string
		body   []byte
	}{
		{method: http.MethodGet, path: refsTestBase + "/git/ref/heads/main"},
		{method: http.MethodPost, path: refsTestBase + "/pulls", body: refsTestJSON(t, map[string]any{"title": "pull", "head": "b1", "base": "main"})},
		{method: http.MethodPatch, path: refsTestBase + "/git/refs/heads/main", body: refsTestJSON(t, map[string]any{"sha": "0123456789abcdef0123456789abcdef01234567", "force": false})},
	}
	for _, request := range requests {
		resp, body := refsTestDo(t, f, request.method, request.path, request.body, map[string]string{"Content-Type": "application/json"})
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("%s %s status = %d, want 500, body %s", request.method, request.path, resp.StatusCode, body)
		}
		var errBody refsTestErrorBody
		refsTestDecode(t, body, &errBody)
		if !strings.Contains(errBody.Message, wantErr.Error()) {
			t.Fatalf("%s %s error body = %q, want error %q", request.method, request.path, body, wantErr)
		}
	}
	errs := f.Errors()
	if len(errs) != len(requests) {
		t.Fatalf("recorded errors = %v, want %d entries", errs, len(requests))
	}
	for _, err := range errs {
		if err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
			t.Fatalf("recorded error = %v, want %q", err, wantErr)
		}
	}
}
