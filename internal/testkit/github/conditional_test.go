package github

import (
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"
)

var coreLinkPattern = regexp.MustCompile(`<([^>]+)>;\s*rel="([^"]+)"`)

func coreParseLinks(t *testing.T, header string) map[string]string {
	t.Helper()
	links := make(map[string]string)
	if header == "" {
		return links
	}
	for _, match := range coreLinkPattern.FindAllStringSubmatch(header, -1) {
		links[match[2]] = match[1]
	}
	return links
}

func coreRequireLinkQuery(t *testing.T, rawURL string, base *url.URL, want map[string]string) {
	t.Helper()
	parsed, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse link %q: %v", rawURL, err)
	}
	if parsed.Scheme != base.Scheme || parsed.Host != base.Host {
		t.Fatalf("link %q is not absolute for %q", rawURL, base.String())
	}
	query := parsed.Query()
	for key, value := range want {
		if got := query.Get(key); got != value {
			t.Fatalf("link %q query %s = %q, want %q", rawURL, key, got, value)
		}
	}
}

// TestETagStableStrongAndChangesWithContent checks that ETags are strong, stable for unchanged responses and change with content.
func TestETagStableStrongAndChangesWithContent(t *testing.T) {
	f := newCoreTestFake(t, nil)
	strongETag := regexp.MustCompile(`^"[0-9a-f]{64}"$`)
	f.SetRunners(Runner{ID: 1, Name: "r1", Status: "online", Labels: []string{"linux"}})

	resp, _ := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	first := resp.Header.Get("ETag")
	if resp.StatusCode != http.StatusOK || !strongETag.MatchString(first) {
		t.Fatalf("single status=%d ETag=%q", resp.StatusCode, first)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if second := resp.Header.Get("ETag"); second != first {
		t.Fatalf("stable response ETag changed from %q to %q", first, second)
	}

	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/list?per_page=2", nil, nil)
	listFirst := resp.Header.Get("ETag")
	if !strongETag.MatchString(listFirst) {
		t.Fatalf("list ETag = %q", listFirst)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/list?per_page=2", nil, nil)
	if listSecond := resp.Header.Get("ETag"); listSecond != listFirst {
		t.Fatalf("stable list ETag changed from %q to %q", listFirst, listSecond)
	}

	f.SetRunners(Runner{ID: 1, Name: "r1-changed", Status: "busy", Labels: []string{"linux"}})
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	if changed := resp.Header.Get("ETag"); changed == first {
		t.Fatalf("ETag did not change after content change: %q", changed)
	}
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/list?per_page=2", nil, nil)
	if changedList := resp.Header.Get("ETag"); changedList == listFirst {
		t.Fatalf("list ETag did not change after content change: %q", changedList)
	}
}

// TestIfNoneMatchReturns304WithoutBodyPreservingETagAndLink checks conditional GET handling for list, single and redirect responses.
func TestIfNoneMatchReturns304WithoutBodyPreservingETagAndLink(t *testing.T) {
	f := newCoreTestFake(t, nil)
	runners := make([]Runner, 5)
	for i := range runners {
		runners[i] = Runner{ID: int64(i + 1), Name: fmt.Sprintf("r%d", i), Status: "online"}
	}
	f.SetRunners(runners...)
	path := "/repos/acme/project/__test_core__/list?filter=online&tag=x&per_page=2&page=1"
	resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
	if resp.StatusCode != http.StatusOK || len(body) == 0 {
		t.Fatalf("first status=%d body=%q", resp.StatusCode, body)
	}
	etag := resp.Header.Get("ETag")
	link := resp.Header.Get("Link")
	if etag == "" || link == "" {
		t.Fatalf("first response ETag=%q Link=%q", etag, link)
	}

	for _, condition := range []string{etag, `"other", ` + etag, "W/" + etag, "*"} {
		resp, body = coreDoRequest(t, f, http.MethodGet, path, nil, http.Header{"If-None-Match": []string{condition}})
		if resp.StatusCode != http.StatusNotModified {
			t.Fatalf("If-None-Match %q status = %d, want 304", condition, resp.StatusCode)
		}
		if len(body) != 0 {
			t.Fatalf("304 body = %q, want empty", body)
		}
		if got := resp.Header.Get("ETag"); got != etag {
			t.Fatalf("304 ETag = %q, want %q", got, etag)
		}
		if got := resp.Header.Get("Link"); got != link {
			t.Fatalf("304 Link = %q, want %q", got, link)
		}
	}
	requests := f.Requests()
	if requests[len(requests)-1].Status != http.StatusNotModified {
		t.Fatalf("recorded 304 status = %d", requests[len(requests)-1].Status)
	}

	resp, body = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, nil)
	singleETag := resp.Header.Get("ETag")
	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/single", nil, http.Header{"If-None-Match": []string{singleETag}})
	if resp.StatusCode != http.StatusNotModified || resp.Header.Get("ETag") != singleETag {
		t.Fatalf("single conditional status=%d ETag=%q", resp.StatusCode, resp.Header.Get("ETag"))
	}

	resp, _ = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/redirect", nil, nil)
	if resp.StatusCode != http.StatusFound || resp.Header.Get("ETag") == "" {
		t.Fatalf("redirect status=%d ETag=%q", resp.StatusCode, resp.Header.Get("ETag"))
	}
	redirectETag := resp.Header.Get("ETag")
	resp, body = coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/redirect", nil, http.Header{"If-None-Match": []string{redirectETag}})
	if resp.StatusCode != http.StatusNotModified || resp.Header.Get("ETag") != redirectETag || len(body) != 0 {
		t.Fatalf("redirect conditional status=%d ETag=%q body=%q", resp.StatusCode, resp.Header.Get("ETag"), body)
	}

	f.SetRunners(Runner{ID: 9, Name: "new", Status: "online"})
	resp, body = coreDoRequest(t, f, http.MethodGet, path, nil, http.Header{"If-None-Match": []string{etag}})
	if resp.StatusCode != http.StatusOK || len(body) == 0 || resp.Header.Get("ETag") == etag {
		t.Fatalf("changed content conditional status=%d ETag=%q old=%q", resp.StatusCode, resp.Header.Get("ETag"), etag)
	}
}

// TestPaginationSplitsPagesPreservesQueryAndAbsoluteLinks checks page slicing, query preservation, absolute links and edge queries.
func TestPaginationSplitsPagesPreservesQueryAndAbsoluteLinks(t *testing.T) {
	f := newCoreTestFake(t, nil)
	base, err := url.Parse(f.URL())
	if err != nil {
		t.Fatalf("parse fake URL: %v", err)
	}
	runners := make([]Runner, 5)
	for i := range runners {
		runners[i] = Runner{ID: int64(i + 1), Name: fmt.Sprintf("r%d", i), Status: "online", Labels: []string{"linux"}}
	}
	f.SetRunners(runners...)
	type listEnvelope struct {
		TotalCount int      `json:"total_count"`
		Runners    []Runner `json:"runners"`
	}
	decodePage := func(path string) (int, listEnvelope, map[string]string) {
		t.Helper()
		resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d", path, resp.StatusCode)
		}
		var envelope listEnvelope
		coreDecodeBody(t, body, &envelope)
		return resp.StatusCode, envelope, coreParseLinks(t, resp.Header.Get("Link"))
	}

	_, page1, links1 := decodePage("/repos/acme/project/__test_core__/list?filter=online&tag=x&per_page=2&page=1")
	if page1.TotalCount != 5 || len(page1.Runners) != 2 || page1.Runners[0].Name != "r0" || page1.Runners[1].Name != "r1" {
		t.Fatalf("page1 = %+v", page1)
	}
	if _, ok := links1["prev"]; ok {
		t.Fatalf("page1 has prev link: %v", links1)
	}
	next1, ok := links1["next"]
	if !ok {
		t.Fatalf("page1 missing next link: %v", links1)
	}
	coreRequireLinkQuery(t, next1, base, map[string]string{"filter": "online", "tag": "x", "per_page": "2", "page": "2"})

	_, page2, links2 := decodePage("/repos/acme/project/__test_core__/list?filter=online&tag=x&per_page=2&page=2")
	if page2.TotalCount != 5 || len(page2.Runners) != 2 || page2.Runners[0].Name != "r2" || page2.Runners[1].Name != "r3" {
		t.Fatalf("page2 = %+v", page2)
	}
	coreRequireLinkQuery(t, links2["next"], base, map[string]string{"filter": "online", "tag": "x", "per_page": "2", "page": "3"})
	coreRequireLinkQuery(t, links2["prev"], base, map[string]string{"filter": "online", "tag": "x", "per_page": "2", "page": "1"})

	_, page3, links3 := decodePage("/repos/acme/project/__test_core__/list?filter=online&tag=x&per_page=2&page=3")
	if page3.TotalCount != 5 || len(page3.Runners) != 1 || page3.Runners[0].Name != "r4" {
		t.Fatalf("page3 = %+v", page3)
	}
	if _, ok := links3["next"]; ok {
		t.Fatalf("last page has next link: %v", links3)
	}
	coreRequireLinkQuery(t, links3["prev"], base, map[string]string{"filter": "online", "tag": "x", "per_page": "2", "page": "2"})

	_, emptyPage, linksEmpty := decodePage("/repos/acme/project/__test_core__/list?per_page=2&page=99")
	if emptyPage.TotalCount != 5 || len(emptyPage.Runners) != 0 {
		t.Fatalf("past-end page = %+v", emptyPage)
	}
	if _, ok := linksEmpty["next"]; ok {
		t.Fatalf("past-end page has next link: %v", linksEmpty)
	}
	coreRequireLinkQuery(t, linksEmpty["prev"], base, map[string]string{"page": "98"})

	resp, arrayBody := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/array?tag=a&per_page=2&page=2", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("array list status = %d", resp.StatusCode)
	}
	var arrayPage []Runner
	coreDecodeBody(t, arrayBody, &arrayPage)
	if len(arrayPage) != 2 || arrayPage[0].Name != "r2" || arrayPage[1].Name != "r3" {
		t.Fatalf("array page = %+v", arrayPage)
	}
	arrayLinks := coreParseLinks(t, resp.Header.Get("Link"))
	coreRequireLinkQuery(t, arrayLinks["next"], base, map[string]string{"tag": "a", "per_page": "2", "page": "3"})
	coreRequireLinkQuery(t, arrayLinks["prev"], base, map[string]string{"tag": "a", "per_page": "2", "page": "1"})

	invalidResp, invalidBody := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/list?page=abc&per_page=0", nil, nil)
	if invalidResp.StatusCode != http.StatusOK {
		t.Fatalf("invalid pagination query status = %d", invalidResp.StatusCode)
	}
	var invalidPage listEnvelope
	coreDecodeBody(t, invalidBody, &invalidPage)
	if len(invalidPage.Runners) != 5 || invalidPage.TotalCount != 5 {
		t.Fatalf("invalid pagination query page = %+v", invalidPage)
	}
	if links := coreParseLinks(t, invalidResp.Header.Get("Link")); len(links) != 0 {
		t.Fatalf("invalid pagination query links = %v", links)
	}
	negativeResp, negativeBody := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/list?page=-2&per_page=-1", nil, nil)
	var negativePage listEnvelope
	coreDecodeBody(t, negativeBody, &negativePage)
	if negativeResp.StatusCode != http.StatusOK || len(negativePage.Runners) != 5 {
		t.Fatalf("negative pagination query status=%d page=%+v", negativeResp.StatusCode, negativePage)
	}
}

// TestPaginationDefaultsAndPerPageCap checks the default page size and the maximum per_page cap.
func TestPaginationDefaultsAndPerPageCap(t *testing.T) {
	f := newCoreTestFake(t, nil)
	runners := make([]Runner, 31)
	for i := range runners {
		runners[i] = Runner{ID: int64(i + 1), Name: fmt.Sprintf("r%02d", i), Status: "online"}
	}
	f.SetRunners(runners...)
	type listEnvelope struct {
		TotalCount int      `json:"total_count"`
		Runners    []Runner `json:"runners"`
	}
	resp, body := coreDoRequest(t, f, http.MethodGet, "/repos/acme/project/__test_core__/list", nil, nil)
	var first listEnvelope
	coreDecodeBody(t, body, &first)
	if first.TotalCount != 31 || len(first.Runners) != 30 || first.Runners[0].Name != "r00" || first.Runners[29].Name != "r29" {
		t.Fatalf("default page = %+v", first)
	}
	base, _ := url.Parse(f.URL())
	links := coreParseLinks(t, resp.Header.Get("Link"))
	nextURL := links["next"]
	coreRequireLinkQuery(t, nextURL, base, map[string]string{"page": "2"})
	parsedNext, _ := url.Parse(nextURL)
	resp, body = coreDoRequest(t, f, http.MethodGet, parsedNext.RequestURI(), nil, nil)
	var second listEnvelope
	coreDecodeBody(t, body, &second)
	if second.TotalCount != 31 || len(second.Runners) != 1 || second.Runners[0].Name != "r30" {
		t.Fatalf("second default page = %+v", second)
	}
	if links := coreParseLinks(t, resp.Header.Get("Link")); len(links["next"]) != 0 {
		t.Fatalf("second default page has next link: %v", links)
	}

	capped := newCoreTestFake(t, nil)
	many := make([]Runner, 105)
	for i := range many {
		many[i] = Runner{ID: int64(i + 1), Name: fmt.Sprintf("m%03d", i), Status: "online"}
	}
	capped.SetRunners(many...)
	resp, body = coreDoRequest(t, capped, http.MethodGet, "/repos/acme/project/__test_core__/list?per_page=500&page=1", nil, nil)
	var cappedFirst listEnvelope
	coreDecodeBody(t, body, &cappedFirst)
	if cappedFirst.TotalCount != 105 || len(cappedFirst.Runners) != 100 || cappedFirst.Runners[0].Name != "m000" || cappedFirst.Runners[99].Name != "m099" {
		t.Fatalf("capped first page = total %d len %d", cappedFirst.TotalCount, len(cappedFirst.Runners))
	}
	cappedLinks := coreParseLinks(t, resp.Header.Get("Link"))
	cappedNext, ok := cappedLinks["next"]
	if !ok {
		t.Fatalf("capped first page missing next link: %v", cappedLinks)
	}
	cappedBase, _ := url.Parse(capped.URL())
	coreRequireLinkQuery(t, cappedNext, cappedBase, map[string]string{"per_page": "500", "page": "2"})
	parsedCappedNext, _ := url.Parse(cappedNext)
	resp, body = coreDoRequest(t, capped, http.MethodGet, parsedCappedNext.RequestURI(), nil, nil)
	var cappedSecond listEnvelope
	coreDecodeBody(t, body, &cappedSecond)
	if cappedSecond.TotalCount != 105 || len(cappedSecond.Runners) != 5 || cappedSecond.Runners[0].Name != "m100" || cappedSecond.Runners[4].Name != "m104" {
		t.Fatalf("capped second page = total %d len %d", cappedSecond.TotalCount, len(cappedSecond.Runners))
	}
	if links := coreParseLinks(t, resp.Header.Get("Link")); len(links["next"]) != 0 {
		t.Fatalf("capped second page has next link: %v", links)
	}
}

// TestAbnormalPaginationAfterForcesNextLinks checks that abnormal pagination configuration keeps producing next links.
func TestAbnormalPaginationAfterForcesNextLinks(t *testing.T) {
	f := newCoreTestFake(t, func(cfg *Config) {
		cfg.AbnormalPaginationAfter = 2
	})
	f.SetRunners(
		Runner{ID: 1, Name: "r0", Status: "online"},
		Runner{ID: 2, Name: "r1", Status: "online"},
		Runner{ID: 3, Name: "r2", Status: "online"},
	)
	type listEnvelope struct {
		TotalCount int      `json:"total_count"`
		Runners    []Runner `json:"runners"`
	}
	base, _ := url.Parse(f.URL())
	path := "/repos/acme/project/__test_core__/list?per_page=2&page=1"
	resp, body := coreDoRequest(t, f, http.MethodGet, path, nil, nil)
	var page1 listEnvelope
	coreDecodeBody(t, body, &page1)
	if len(page1.Runners) != 2 {
		t.Fatalf("page1 len = %d, want 2", len(page1.Runners))
	}
	links := coreParseLinks(t, resp.Header.Get("Link"))
	coreRequireLinkQuery(t, links["next"], base, map[string]string{"page": "2"})

	for pageNumber := int64(2); pageNumber <= 6; pageNumber++ {
		requestPath := fmt.Sprintf("/repos/acme/project/__test_core__/list?per_page=2&page=%d", pageNumber)
		resp, body = coreDoRequest(t, f, http.MethodGet, requestPath, nil, nil)
		var envelope listEnvelope
		coreDecodeBody(t, body, &envelope)
		if envelope.TotalCount != 3 {
			t.Fatalf("page %d total_count = %d, want 3", pageNumber, envelope.TotalCount)
		}
		if pageNumber == 2 && (len(envelope.Runners) != 1 || envelope.Runners[0].Name != "r2") {
			t.Fatalf("page 2 runners = %+v", envelope.Runners)
		}
		if pageNumber >= 3 && len(envelope.Runners) != 0 {
			t.Fatalf("page %d runners = %+v, want empty", pageNumber, envelope.Runners)
		}
		links := coreParseLinks(t, resp.Header.Get("Link"))
		next, ok := links["next"]
		if !ok {
			t.Fatalf("page %d missing abnormal next link: %v", pageNumber, links)
		}
		coreRequireLinkQuery(t, next, base, map[string]string{"per_page": "2", "page": fmt.Sprintf("%d", pageNumber+1)})
	}

	emptyFake := newCoreTestFake(t, func(cfg *Config) {
		cfg.AbnormalPaginationAfter = 1
	})
	resp, body = coreDoRequest(t, emptyFake, http.MethodGet, "/repos/acme/project/__test_core__/list?per_page=2&page=1", nil, nil)
	var emptyPage listEnvelope
	coreDecodeBody(t, body, &emptyPage)
	if emptyPage.TotalCount != 0 || len(emptyPage.Runners) != 0 || !strings.Contains(resp.Header.Get("Link"), `rel="next"`) {
		t.Fatalf("empty abnormal page total=%d runners=%d Link=%q", emptyPage.TotalCount, len(emptyPage.Runners), resp.Header.Get("Link"))
	}
}

// TestPickLatestCheckRunsFiltersByNameAndKeepsOrder checks latest check-run selection by name, time and ID while preserving order.
func TestPickLatestCheckRunsFiltersByNameAndKeepsOrder(t *testing.T) {
	t0 := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t0.Add(2 * time.Minute)
	runs := []CheckRun{
		{ID: 1, Name: "a", StartedAt: t0},
		{ID: 2, Name: "b", StartedAt: t2},
		{ID: 3, Name: "a", StartedAt: t1},
		{ID: 4, Name: "a", StartedAt: t1},
		{ID: 5, Name: "b", StartedAt: t0},
	}
	latest := pickLatestCheckRuns(runs)
	if len(latest) != 2 || latest[0].ID != 2 || latest[1].ID != 4 {
		t.Fatalf("latest check runs = %+v, want IDs [2 4]", latest)
	}
	latest[0].Name = "changed"
	if runs[1].Name != "b" {
		t.Fatalf("pickLatestCheckRuns returned aliased check run: %+v", runs[1])
	}

	tie := []CheckRun{
		{ID: 10, Name: "x", StartedAt: t1},
		{ID: 20, Name: "x", StartedAt: t1},
		{ID: 15, Name: "x", StartedAt: t1},
	}
	tied := pickLatestCheckRuns(tie)
	if len(tied) != 1 || tied[0].ID != 20 {
		t.Fatalf("tie latest = %+v, want ID 20", tied)
	}

	if empty := pickLatestCheckRuns(nil); len(empty) != 0 {
		t.Fatalf("empty latest = %+v", empty)
	}
}
