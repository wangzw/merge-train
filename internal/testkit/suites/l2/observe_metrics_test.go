package l2

import (
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/testkit"
)

type observeMetricsTestSample struct {
	name      string
	labels    map[string]string
	labelKeys []string
	value     string
}

func observeMetricsTestParseSample(t *testing.T, line string) observeMetricsTestSample {
	t.Helper()
	space := strings.IndexByte(line, ' ')
	if space <= 0 {
		t.Fatalf("sample line %q has no value separator", line)
	}
	sample := observeMetricsTestSample{
		name:   line[:space],
		labels: map[string]string{},
		value:  strings.TrimSpace(line[space+1:]),
	}
	head := line[:space]
	if open := strings.IndexByte(head, '{'); open >= 0 {
		if !strings.HasSuffix(head, "}") {
			t.Fatalf("sample line %q has unterminated labels", line)
		}
		sample.name = head[:open]
		body := head[open+1 : len(head)-1]
		for i := 0; i < len(body); {
			for i < len(body) && body[i] == ',' {
				i++
			}
			if i >= len(body) {
				break
			}
			eq := strings.IndexByte(body[i:], '=')
			if eq < 0 {
				t.Fatalf("sample line %q malformed label near %q", line, body[i:])
			}
			key := body[i : i+eq]
			i += eq + 1
			if i >= len(body) || body[i] != '"' {
				t.Fatalf("sample line %q label %s lacks quote", line, key)
			}
			i++
			var value strings.Builder
			closed := false
			for i < len(body) {
				c := body[i]
				if c == '\\' {
					if i+1 >= len(body) {
						t.Fatalf("sample line %q has dangling escape", line)
					}
					next := body[i+1]
					i += 2
					switch next {
					case '\\':
						value.WriteByte('\\')
					case '"':
						value.WriteByte('"')
					case 'n':
						value.WriteByte('\n')
					default:
						value.WriteByte(next)
					}
					continue
				}
				if c == '"' {
					closed = true
					i++
					break
				}
				value.WriteByte(c)
				i++
			}
			if !closed {
				t.Fatalf("sample line %q label %s is unterminated", line, key)
			}
			sample.labels[key] = value.String()
			sample.labelKeys = append(sample.labelKeys, key)
			if i < len(body) && body[i] != ',' {
				t.Fatalf("sample line %q has unexpected character after label %s", line, key)
			}
		}
	}
	return sample
}

type observeMetricsTestFamily struct {
	name    string
	typ     string
	help    string
	samples []observeMetricsTestSample
}

func observeMetricsTestFamilies(t *testing.T, body string) []observeMetricsTestFamily {
	t.Helper()
	var families []observeMetricsTestFamily
	index := map[string]int{}
	for _, line := range strings.Split(strings.TrimSuffix(body, "\n"), "\n") {
		switch {
		case strings.HasPrefix(line, "# HELP "):
			parts := strings.SplitN(strings.TrimPrefix(line, "# HELP "), " ", 2)
			if len(parts) != 2 {
				t.Fatalf("malformed HELP line %q", line)
			}
			if _, exists := index[parts[0]]; exists {
				t.Fatalf("duplicate HELP for %s", parts[0])
			}
			index[parts[0]] = len(families)
			families = append(families, observeMetricsTestFamily{name: parts[0], help: parts[1]})
		case strings.HasPrefix(line, "# TYPE "):
			parts := strings.SplitN(strings.TrimPrefix(line, "# TYPE "), " ", 2)
			if len(parts) != 2 {
				t.Fatalf("malformed TYPE line %q", line)
			}
			pos, ok := index[parts[0]]
			if !ok || families[pos].typ != "" {
				t.Fatalf("TYPE without preceding HELP for %q", parts[0])
			}
			families[pos].typ = parts[1]
		case strings.HasPrefix(line, "#"):
			t.Fatalf("unexpected comment line %q", line)
		default:
			sample := observeMetricsTestParseSample(t, line)
			familyName := sample.name
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				if strings.HasSuffix(sample.name, suffix) {
					familyName = strings.TrimSuffix(sample.name, suffix)
					break
				}
			}
			pos, ok := index[familyName]
			if !ok {
				t.Fatalf("sample %q has no HELP family", line)
			}
			if families[pos].typ == "" {
				t.Fatalf("sample %q appears before TYPE", line)
			}
			families[pos].samples = append(families[pos].samples, sample)
		}
	}
	return families
}

func observeMetricsTestLabelSignature(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var builder strings.Builder
	for _, key := range keys {
		builder.WriteString(key)
		builder.WriteByte('=')
		builder.WriteString(labels[key])
		builder.WriteByte(0)
	}
	return builder.String()
}

func observeMetricsTestWithoutLabels(labels map[string]string, drop ...string) map[string]string {
	out := make(map[string]string, len(labels))
	for key, value := range labels {
		dropIt := false
		for _, name := range drop {
			if key == name {
				dropIt = true
				break
			}
		}
		if !dropIt {
			out[key] = value
		}
	}
	return out
}

func observeMetricsTestFamilyName(name string) string {
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if strings.HasSuffix(name, suffix) {
			return strings.TrimSuffix(name, suffix)
		}
	}
	return name
}

func observeMetricsTestFind(t *testing.T, families []observeMetricsTestFamily, name string, labels map[string]string) (observeMetricsTestSample, bool) {
	t.Helper()
	familyName := observeMetricsTestFamilyName(name)
	for _, family := range families {
		if family.name != familyName {
			continue
		}
		for _, sample := range family.samples {
			if sample.name != name || len(sample.labels) != len(labels) {
				continue
			}
			match := true
			for key, value := range labels {
				if sample.labels[key] != value {
					match = false
					break
				}
			}
			if match {
				return sample, true
			}
		}
	}
	return observeMetricsTestSample{}, false
}

func observeMetricsTestRequireValue(t *testing.T, families []observeMetricsTestFamily, name string, labels map[string]string, want string) {
	t.Helper()
	sample, ok := observeMetricsTestFind(t, families, name, labels)
	if !ok {
		t.Errorf("sample %s %v not found", name, labels)
		return
	}
	if sample.value != want {
		t.Errorf("sample %s %v = %s, want %s", name, labels, sample.value, want)
	}
}

func observeMetricsTestStripObservationRequests(body string) string {
	lines := strings.Split(body, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.Contains(line, `operation="observe.metrics"`) {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

// TestObserveMetricsTextFormatFilteringAndEscaping checks Prometheus ordering, histogram text, escaping and target filtering.
func TestObserveMetricsTextFormatFilteringAndEscaping(t *testing.T) {
	t0 := observeTestClockStart
	h := observeTestStart(t,
		testkit.WithConfigOverride("train.allowed-targets", []any{"main", `weird"branch`}),
		testkit.WithConfigOverride("train.poll-interval", "24h"),
		testkit.WithConfigOverride("train.failure-timeout", "24h"),
		testkit.WithConfigOverride("train.max-concurrent-jobs", 2),
	)
	h.GitHub().SetProtection("main", testkit.RequiredCheck{Context: "unit", AppID: 1})
	weirdWT := h.Repo().Worktree("metrics-weird")
	weirdWT.Commit(`weird"branch`, map[string]string{"weird.txt": "w\n"})
	weirdWT.Push(`weird"branch`)
	observeTestRegisterTarget(t, h, `weird"branch`)
	mainBase := h.Repo().Head("main")
	observeTestRegisterTarget(t, h, "main")

	branch, head := observeTestPushSegment(t, h, "metrics-seg", "main", "metrics", map[string]string{"metrics.txt": "1\n"})
	submitted := observeTestSubmit(t, h, "main", branch, head, mainBase, "", "")
	segmentID := observeTestInt(t, submitted, "segment_id")
	h.Clock().Advance(10 * time.Second)
	observeTestSyncTarget(t, h, "main")
	pr := observeTestCheckPR(t, h, "main", segmentID)
	observeTestSetWorkflowRun(t, h, 301, 601, pr, head, "success", 1,
		t0.Add(2500*time.Millisecond), t0.Add(4*time.Second))
	observeTestSetCheckRun(t, h, 401, 601, head, "success",
		t0.Add(2500*time.Millisecond), t0.Add(4*time.Second))
	observeTestSyncTarget(t, h, "main")

	changesResponse := observeTestObserveGet(t, h, "/api/v1/observe/trains/main/changes?cursor=0", nil)
	observeTestRequireStatus(t, changesResponse, http.StatusOK)
	observeTestObserveGet(t, h, "/api/v1/observe/trains/main", nil)

	response := observeTestObserveGet(t, h, "/api/v1/observe/metrics", nil)
	observeTestRequireStatus(t, response, http.StatusOK)
	if got := response.header.Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("metrics Content-Type = %q", got)
	}
	if got := response.header.Get("X-Observe-Schema"); got != observeTestSchema {
		t.Errorf("metrics X-Observe-Schema = %q", got)
	}
	if got := response.header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("metrics Cache-Control = %q", got)
	}
	body := string(response.body)
	families := observeMetricsTestFamilies(t, body)
	if len(families) == 0 {
		t.Fatal("metrics body has no families")
	}
	for i := 1; i < len(families); i++ {
		if families[i-1].name >= families[i].name {
			t.Errorf("metric families out of order: %s before %s", families[i-1].name, families[i].name)
		}
	}
	for _, family := range families {
		switch family.typ {
		case "gauge", "counter":
			previous := ""
			for _, sample := range family.samples {
				if sample.name != family.name {
					t.Errorf("scalar family %s contains sample %s", family.name, sample.name)
				}
				sortedKeys := append([]string(nil), sample.labelKeys...)
				sort.Strings(sortedKeys)
				if len(sample.labelKeys) > 0 && !sameOrder(sample.labelKeys, sortedKeys) {
					t.Errorf("sample %s %v labels are not sorted by key", sample.name, sample.labels)
				}
				signature := observeMetricsTestLabelSignature(sample.labels)
				if previous != "" && previous >= signature {
					t.Errorf("family %s series out of order: %q before %q", family.name, previous, signature)
				}
				previous = signature
			}
		case "histogram":
			seriesOrder := map[string]string{}
			seenInFamily := []string{}
			for _, sample := range family.samples {
				base := observeMetricsTestWithoutLabels(sample.labels, "le")
				signature := observeMetricsTestLabelSignature(base)
				if _, ok := seriesOrder[signature]; !ok {
					if len(seenInFamily) > 0 && seenInFamily[len(seenInFamily)-1] >= signature {
						t.Errorf("histogram family %s series out of order: %q before %q", family.name, seenInFamily[len(seenInFamily)-1], signature)
					}
					seenInFamily = append(seenInFamily, signature)
				}
				seriesOrder[signature] = sample.name
			}
		default:
			t.Errorf("family %s has unknown type %q", family.name, family.typ)
		}
	}
	for _, family := range families {
		if family.help == "" {
			t.Errorf("family %s has empty HELP", family.name)
		}
	}

	observedUnix := t0.Add(10 * time.Second).Unix()
	observeMetricsTestRequireValue(t, families, "merge_train_queue_depth", map[string]string{"target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_open_segments", map[string]string{"state": "accepted", "target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_blocked_segments", map[string]string{"reason": "none", "target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_target_broken", map[string]string{"target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_target_paused", map[string]string{"target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_oldest_segment_age_seconds", map[string]string{"state": "accepted", "target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_resources_available", map[string]string{"pool": "hosted", "target": "main"}, "2")
	observeMetricsTestRequireValue(t, families, "merge_train_first_pass_ratio", map[string]string{"target": "main"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_time_to_land_seconds", map[string]string{"target": "main"}, "10")
	observeMetricsTestRequireValue(t, families, "merge_train_last_observed_timestamp_seconds", map[string]string{"target": "main"}, strconv.FormatInt(observedUnix, 10))
	observeMetricsTestRequireValue(t, families, "merge_train_landed_30d", map[string]string{"target": "main"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_check_runs_30d", map[string]string{"result": "passed", "target": "main"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_check_runs_30d", map[string]string{"result": "failed", "target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_check_runs_30d", map[string]string{"result": "other", "target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_retries_30d", map[string]string{"target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_urgent_inserts_30d", map[string]string{"target": "main"}, "0")
	observeMetricsTestRequireValue(t, families, "observe_requests_total", map[string]string{"operation": "observe.train", "status": "200"}, "1")
	observeMetricsTestRequireValue(t, families, "observe_requests_total", map[string]string{"operation": "observe.changes", "status": "200"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_events_wait_seconds_bucket", map[string]string{"operation": "observe.changes", "le": "+Inf"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_operation_duration_seconds_bucket", map[string]string{"operation": "observe.train", "status": "200", "le": "+Inf"}, "1")

	weirdLabels := map[string]string{"target": `weird"branch`}
	observeMetricsTestRequireValue(t, families, "merge_train_queue_depth", weirdLabels, "0")
	if strings.Contains(body, `target="weird"branch"`) {
		t.Error("weird target label was not escaped")
	}
	if !strings.Contains(body, `target="weird\"branch"`) {
		t.Error("escaped weird target label is missing")
	}

	observeMetricsTestRequireValue(t, families, "merge_train_check_run_duration_seconds_bucket",
		map[string]string{"result": "passed", "target": "main", "le": "5"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_check_run_duration_seconds_bucket",
		map[string]string{"result": "passed", "target": "main", "le": "+Inf"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_check_run_duration_seconds_sum",
		map[string]string{"result": "passed", "target": "main"}, "1.5")
	observeMetricsTestRequireValue(t, families, "merge_train_check_run_duration_seconds_count",
		map[string]string{"result": "passed", "target": "main"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_check_wait_seconds_bucket",
		map[string]string{"kind": "segment", "target": "main", "le": "1"}, "0")
	observeMetricsTestRequireValue(t, families, "merge_train_check_wait_seconds_bucket",
		map[string]string{"kind": "segment", "target": "main", "le": "5"}, "1")
	observeMetricsTestRequireValue(t, families, "merge_train_check_wait_seconds_sum",
		map[string]string{"kind": "segment", "target": "main"}, "2.5")
	observeMetricsTestRequireValue(t, families, "merge_train_check_wait_seconds_count",
		map[string]string{"kind": "segment", "target": "main"}, "1")
	if !strings.Contains(body, "merge_train_check_run_duration_seconds_bucket{result=\"passed\",target=\"main\",le=\"+Inf\"} 1\n") {
		t.Errorf("weighted +Inf bucket line missing from body")
	}
	if !strings.Contains(body, "merge_train_check_run_duration_seconds_sum{result=\"passed\",target=\"main\"} 1.5\n") {
		t.Errorf("fractional sum line missing from body")
	}
	if !strings.Contains(body, "merge_train_check_run_duration_seconds_count{result=\"passed\",target=\"main\"} 1\n") {
		t.Errorf("integer count line missing from body")
	}
	operationSample, ok := observeMetricsTestFind(t, families, "merge_train_operation_duration_seconds_bucket",
		map[string]string{"operation": "observe.train", "status": "200", "le": "+Inf"})
	if !ok || operationSample.value != "1" {
		t.Errorf("operation +Inf bucket = %+v, want count 1", operationSample)
	}
	checkWait := observeMetricsTestFindSample(families, "merge_train_check_wait_seconds_sum", map[string]string{"kind": "segment", "target": "main"})
	if checkWait.value != "2.5" {
		t.Errorf("check wait sum = %q, want 2.5", checkWait.value)
	}

	second := observeTestObserveGet(t, h, "/api/v1/observe/metrics", nil)
	observeTestRequireStatus(t, second, http.StatusOK)
	if got := observeMetricsTestStripObservationRequests(string(second.body)); got != observeMetricsTestStripObservationRequests(body) {
		t.Errorf("Prometheus output changed for the same state after removing observe.metrics series")
	}

	filteredMain := observeTestObserveGet(t, h, "/api/v1/observe/metrics?target=main", nil)
	observeTestRequireStatus(t, filteredMain, http.StatusOK)
	filteredMainBody := string(filteredMain.body)
	if !strings.Contains(filteredMainBody, `merge_train_queue_depth{target="main"} 0`) {
		t.Error("target=main metrics lack main samples")
	}
	if strings.Contains(filteredMainBody, `target="weird\"branch"`) {
		t.Error("target=main metrics retained other target samples")
	}
	if !strings.Contains(filteredMainBody, `merge_train_events_wait_seconds_count{operation="observe.changes"}`) {
		t.Error("target=main metrics dropped global events wait histogram")
	}
	if !strings.Contains(filteredMainBody, `merge_train_operation_duration_seconds_count{operation="observe.train",status="200"}`) {
		t.Error("target=main metrics dropped global operation histogram")
	}

	filteredWeird := observeTestObserveGet(t, h, "/api/v1/observe/metrics?target="+url.QueryEscape(`weird"branch`), nil)
	observeTestRequireStatus(t, filteredWeird, http.StatusOK)
	filteredWeirdBody := string(filteredWeird.body)
	if !strings.Contains(filteredWeirdBody, `merge_train_queue_depth{target="weird\"branch"} 0`) {
		t.Errorf("target=weird metrics lack escaped target sample")
	}
	if strings.Contains(filteredWeirdBody, `target="main"`) {
		t.Error("target=weird metrics retained main samples")
	}

	disallowedTarget := observeTestObserveGet(t, h, "/api/v1/observe/metrics?target=other", nil)
	bodyProblem := observeTestRequireProblem(t, disallowedTarget, http.StatusBadRequest, "urn:merge-train:invalid-request")
	if bodyProblem["target"] != "other" {
		t.Errorf("metrics disallowed target = %v, want other", bodyProblem["target"])
	}
	if allowed, ok := bodyProblem["allowed_targets"].([]any); !ok || len(allowed) != 2 {
		t.Errorf("metrics allowed_targets = %#v, want 2 entries", bodyProblem["allowed_targets"])
	}
	acceptProblem := observeTestObserveGet(t, h, "/api/v1/observe/metrics", map[string]string{
		"Accept": "application/vnd.merge-train.observe+json; version=2",
	})
	problemBody := observeTestRequireProblem(t, acceptProblem, http.StatusNotAcceptable, "urn:merge-train:invalid-request")
	if schemas, ok := problemBody["supported_schemas"].([]any); !ok || len(schemas) != 1 || schemas[0] != observeTestSchema {
		t.Errorf("metrics supported_schemas = %#v", problemBody["supported_schemas"])
	}

}

func observeMetricsTestFindSample(families []observeMetricsTestFamily, name string, labels map[string]string) observeMetricsTestSample {
	familyName := observeMetricsTestFamilyName(name)
	for _, family := range families {
		if family.name != familyName {
			continue
		}
		for _, sample := range family.samples {
			if sample.name != name || len(sample.labels) != len(labels) {
				continue
			}
			match := true
			for key, value := range labels {
				if sample.labels[key] != value {
					match = false
					break
				}
			}
			if match {
				return sample
			}
		}
	}
	return observeMetricsTestSample{}
}

func sameOrder(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestObserveMetricsDisabledAndAllFailures checks metrics=false 404 and all-target collection failure 503.
func TestObserveMetricsDisabledAndAllFailures(t *testing.T) {
	t.Run("metrics disabled", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("observe.metrics", false),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		response := observeTestObserveGet(t, h, "/api/v1/observe/metrics", nil)
		observeTestRequireStatus(t, response, http.StatusNotFound)
		other := observeTestObserveGet(t, h, "/api/v1/observe/trains", nil)
		observeTestRequireStatus(t, other, http.StatusOK)
	})

	t.Run("all target collection failures", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.default-target", "ghost"),
			testkit.WithConfigOverride("train.allowed-targets", []any{"ghost"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		response := observeTestObserveGet(t, h, "/api/v1/observe/metrics", nil)
		body := observeTestRequireProblem(t, response, http.StatusServiceUnavailable, "urn:merge-train:dependency-unavailable")
		observeTestCheckRetryAfterIfPresent(t, response)
		if _, present := body["errors"]; present {
			t.Errorf("metrics all-fail problem carries errors field: %v", body)
		}
	})

	t.Run("partial failure and target errors", func(t *testing.T) {
		h := observeTestStart(t,
			testkit.WithConfigOverride("train.allowed-targets", []any{"main", "ghost"}),
			testkit.WithConfigOverride("train.poll-interval", "24h"),
		)
		observeTestRegisterTarget(t, h, "main")
		response := observeTestObserveGet(t, h, "/api/v1/observe/metrics", nil)
		observeTestRequireStatus(t, response, http.StatusOK)
		body := string(response.body)
		if !strings.Contains(body, `merge_train_queue_depth{target="main"} 0`) {
			t.Error("partial metrics lack main samples")
		}
		if strings.Contains(body, `target="ghost"`) {
			t.Error("failed ghost target emitted samples")
		}
		missingTarget := observeTestObserveGet(t, h, "/api/v1/observe/metrics?target=ghost", nil)
		observeTestRequireProblem(t, missingTarget, http.StatusNotFound, "urn:merge-train:not-found")
		otherTarget := observeTestObserveGet(t, h, "/api/v1/observe/metrics?target=other", nil)
		problem := observeTestRequireProblem(t, otherTarget, http.StatusBadRequest, "urn:merge-train:invalid-request")
		if problem["target"] != "other" {
			t.Errorf("metrics disallowed target = %v, want other", problem["target"])
		}
		if allowed, ok := problem["allowed_targets"].([]any); !ok || len(allowed) != 2 {
			t.Errorf("metrics allowed_targets = %#v, want 2 entries", problem["allowed_targets"])
		}
	})
}
