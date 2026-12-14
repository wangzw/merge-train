package l2

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	yamlv3 "go.yaml.in/yaml/v3"

	"github.com/wangzw/merge-train/internal/testkit"
)

func cfgConfigResponse(t *testing.T, h *testkit.Harness) map[string]any {
	t.Helper()
	status, document, body := frDoJSON(t, h, http.MethodGet, "/api/v1/trains/config", nil)
	if status != http.StatusOK {
		t.Fatalf("GET train.config status = %d, body=%s", status, body)
	}
	return document
}

func cfgStringSlice(t *testing.T, document map[string]any, key string) []string {
	t.Helper()
	raw, ok := document[key].([]any)
	if !ok {
		t.Fatalf("config field %q = %#v, want array", key, document[key])
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		text, ok := item.(string)
		if !ok {
			t.Fatalf("config field %q item = %#v, want string", key, item)
		}
		out = append(out, text)
	}
	return out
}

func cfgRequireStrings(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("strings = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("strings = %v, want %v", got, want)
		}
	}
}

func cfgStatusProblem(t *testing.T, h *testkit.Harness, target string) (int, map[string]any, []byte) {
	t.Helper()
	status, document, body := frDoJSON(t, h, http.MethodGet, frTargetPath(target, "/status"), nil)
	return status, document, body
}

func cfgRequireAllowedProblem(t *testing.T, status int, problem map[string]any, body []byte, target string, wantAllowed []string) {
	t.Helper()
	if status != http.StatusBadRequest {
		t.Fatalf("GET status(%s) = %d, want 400, body=%s", target, status, body)
	}
	if got := frStringField(t, problem, "type"); got != "urn:merge-train:invalid-request" {
		t.Fatalf("problem type = %q, want urn:merge-train:invalid-request; problem=%#v", got, problem)
	}
	if got, ok := problem["target"]; ok {
		if text, ok := got.(string); !ok || text != target {
			t.Fatalf("problem target = %#v, want %q", got, target)
		}
	}
	allowed := cfgStringSlice(t, problem, "allowed_targets")
	cfgRequireStrings(t, allowed, wantAllowed)
}

func cfgEditProjectConfig(t *testing.T, h *testkit.Harness, allowed []string, maxConcurrentJobs int) {
	t.Helper()
	path := filepath.Join(h.ProjectDir(), ".merge-train", "config.yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading project config: %v", err)
	}
	var document map[string]any
	if err := yamlv3.Unmarshal(data, &document); err != nil {
		t.Fatalf("decoding project config: %v", err)
	}
	trainSection, ok := document["train"].(map[string]any)
	if !ok {
		t.Fatalf("project config train section = %#v", document["train"])
	}
	values := make([]any, len(allowed))
	for i, item := range allowed {
		values[i] = item
	}
	trainSection["allowed-targets"] = values
	trainSection["max-concurrent-jobs"] = maxConcurrentJobs
	edited, err := yamlv3.Marshal(document)
	if err != nil {
		t.Fatalf("encoding project config: %v", err)
	}
	if err := os.WriteFile(path, edited, 0o644); err != nil {
		t.Fatalf("writing project config: %v", err)
	}
}

func cfgHostedResources(t *testing.T, view frStatusView) map[string]any {
	t.Helper()
	resources, ok := view.Resources["hosted"]
	if !ok {
		t.Fatalf("status resources = %#v, missing hosted pool", view.Resources)
	}
	return resources
}

// TestConfigReload checks old rules stay active until Restart and changed allowed targets and concurrency apply afterwards.
func TestConfigReload(t *testing.T) {
	h := frStartHarness(t, testkit.WithConfigOverride("train.max-concurrent-jobs", 1))
	base := frPrepareTarget(t, h, "main")

	integWorktree := h.Repo().Worktree("cfg-integ")
	integHead := integWorktree.Commit("integ/one", map[string]string{"integ/one.txt": "one\n"})
	integWorktree.Push("integ/one")

	status, problem, body := cfgStatusProblem(t, h, "integ/one")
	cfgRequireAllowedProblem(t, status, problem, body, "integ/one", []string{"main"})
	if count := retCount(t, h, "SELECT COUNT(*) FROM targets WHERE target = ?", "integ/one"); count != 0 {
		t.Fatalf("rejected target rows = %d, want 0", count)
	}

	wt := h.Repo().Worktree("cfg-chain")
	head1 := wt.Commit("train/main/cfg-1", map[string]string{"cfg/1.txt": "one\n"})
	wt.Push("train/main/cfg-1")
	id1 := frSubmitSegment(t, h, "main", "train/main/cfg-1", head1, base, "cfg-1")
	head2 := wt.Commit("train/main/cfg-2", map[string]string{"cfg/2.txt": "two\n"})
	wt.Push("train/main/cfg-2")
	id2 := frSubmitSegment(t, h, "main", "train/main/cfg-2", head2, head1, "cfg-2")
	frSync(t, h, "main")
	view := frStatus(t, h, "main")
	segment1 := frFindSegment(t, view, id1)
	segment2 := frFindSegment(t, view, id2)
	if segment1.State != "checking" || segment1.CheckPR == nil {
		t.Fatalf("segment 1 = %+v, want checking with check_pr", segment1)
	}
	if segment2.State != "accepted" || segment2.BlockedBy != "resources" {
		t.Fatalf("segment 2 = %+v, want accepted blocked by resources", segment2)
	}
	hosted := cfgHostedResources(t, view)
	if pending := frRequireIntField(t, hosted, "pending"); pending != 1 {
		t.Fatalf("hosted pending = %d, want 1", pending)
	}
	if available := frRequireIntField(t, hosted, "available"); available != 0 {
		t.Fatalf("hosted available = %d, want 0", available)
	}
	initialConfig := cfgConfigResponse(t, h)
	cfgRequireStrings(t, cfgStringSlice(t, initialConfig, "allowed_targets"), []string{"main"})
	if got := frRequireIntField(t, initialConfig, "max_concurrent_jobs"); got != 1 {
		t.Fatalf("initial max_concurrent_jobs = %d, want 1", got)
	}

	cfgEditProjectConfig(t, h, []string{"main", "integ/*"}, 2)

	status, problem, body = cfgStatusProblem(t, h, "integ/one")
	cfgRequireAllowedProblem(t, status, problem, body, "integ/one", []string{"main"})
	beforeRestartConfig := cfgConfigResponse(t, h)
	cfgRequireStrings(t, cfgStringSlice(t, beforeRestartConfig, "allowed_targets"), []string{"main"})
	if got := frRequireIntField(t, beforeRestartConfig, "max_concurrent_jobs"); got != 1 {
		t.Fatalf("max_concurrent_jobs before Restart = %d, want 1", got)
	}
	frSync(t, h, "main")
	view = frStatus(t, h, "main")
	segment1 = frFindSegment(t, view, id1)
	segment2 = frFindSegment(t, view, id2)
	if segment1.State != "checking" {
		t.Fatalf("segment 1 state before Restart = %q, want checking", segment1.State)
	}
	if segment2.State != "accepted" || segment2.BlockedBy != "resources" {
		t.Fatalf("segment 2 before Restart = %+v, want still blocked by resources", segment2)
	}

	h.Restart()

	afterRestartConfig := cfgConfigResponse(t, h)
	cfgRequireStrings(t, cfgStringSlice(t, afterRestartConfig, "allowed_targets"), []string{"main", "integ/*"})
	if got := frRequireIntField(t, afterRestartConfig, "max_concurrent_jobs"); got != 2 {
		t.Fatalf("max_concurrent_jobs after Restart = %d, want 2", got)
	}

	status, _, body = frDo(t, h, http.MethodGet, frTargetPath("integ/one", "/status"), "")
	if status != http.StatusOK {
		t.Fatalf("GET status(integ/one) after Restart = %d, body=%s", status, body)
	}
	var integView frStatusView
	if err := json.Unmarshal(body, &integView); err != nil {
		t.Fatalf("decoding integ status %s: %v", body, err)
	}
	if integView.Target != "integ/one" || integView.TargetHead != integHead || integView.NextBase != integHead {
		t.Fatalf("integ status = %+v, want target head/next_base %s", integView, integHead)
	}
	if count := retCount(t, h, "SELECT COUNT(*) FROM targets WHERE target = ?", "integ/one"); count != 1 {
		t.Fatalf("registered target rows after Restart = %d, want 1", count)
	}

	frSync(t, h, "main")
	view = frStatus(t, h, "main")
	segment1 = frFindSegment(t, view, id1)
	segment2 = frFindSegment(t, view, id2)
	if segment1.State != "checking" {
		t.Fatalf("segment 1 state after Restart = %q, want checking", segment1.State)
	}
	if segment2.State != "checking" || segment2.CheckPR == nil {
		t.Fatalf("segment 2 after Restart = %+v, want checking with check_pr", segment2)
	}
	hosted = cfgHostedResources(t, view)
	if pending := frRequireIntField(t, hosted, "pending"); pending != 2 {
		t.Fatalf("hosted pending after Restart = %d, want 2", pending)
	}
	if available := frRequireIntField(t, hosted, "available"); available != 0 {
		t.Fatalf("hosted available after Restart = %d, want 0", available)
	}
}
