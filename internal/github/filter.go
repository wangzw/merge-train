package github

func latestCheckRun(runs []CheckRun, appID int64) (CheckRun, bool) {
	var best CheckRun
	found := false
	for _, run := range runs {
		if appID != 0 && run.AppID != appID {
			continue
		}
		if !found || laterCheckRun(run, best) {
			best = run
			found = true
		}
	}
	return best, found
}

func laterCheckRun(candidate, current CheckRun) bool {
	if candidate.StartedAt.After(current.StartedAt) {
		return true
	}
	if candidate.StartedAt.Equal(current.StartedAt) {
		return candidate.ID > current.ID
	}
	return false
}

func projectCommitStatuses(items []CommitStatus, contexts []string) []CommitStatus {
	if len(items) == 0 {
		return nil
	}
	if len(contexts) == 0 {
		out := make([]CommitStatus, len(items))
		copy(out, items)
		return out
	}
	latest := make(map[string]CommitStatus, len(contexts))
	for _, item := range items {
		previous, ok := latest[item.Context]
		if !ok || !item.CreatedAt.Before(previous.CreatedAt) {
			latest[item.Context] = item
		}
	}
	seen := make(map[string]struct{}, len(contexts))
	var out []CommitStatus
	for _, context := range contexts {
		if _, duplicate := seen[context]; duplicate {
			continue
		}
		seen[context] = struct{}{}
		if item, ok := latest[context]; ok {
			out = append(out, item)
		}
	}
	return out
}

func projectCommitStatusRecords(items []commitStatusRecord, contexts []string) []CommitStatus {
	if len(items) == 0 {
		return nil
	}
	if len(contexts) == 0 {
		out := make([]CommitStatus, len(items))
		for i, item := range items {
			out[i] = item.status
		}
		return out
	}
	latest := make(map[string]commitStatusRecord, len(contexts))
	for _, item := range items {
		previous, ok := latest[item.status.Context]
		if !ok ||
			item.status.CreatedAt.After(previous.status.CreatedAt) ||
			(item.status.CreatedAt.Equal(previous.status.CreatedAt) && item.id >= previous.id) {
			latest[item.status.Context] = item
		}
	}
	seen := make(map[string]struct{}, len(contexts))
	var out []CommitStatus
	for _, context := range contexts {
		if _, duplicate := seen[context]; duplicate {
			continue
		}
		seen[context] = struct{}{}
		if item, ok := latest[context]; ok {
			out = append(out, item.status)
		}
	}
	return out
}

func projectWorkflowRuns(items []WorkflowRun, sha string, filter RunFilter) []WorkflowRun {
	var out []WorkflowRun
	events := make(map[string]struct{}, len(filter.Events))
	for _, event := range filter.Events {
		events[event] = struct{}{}
	}
	checkSuites := make(map[int64]struct{}, len(filter.CheckSuites))
	for _, id := range filter.CheckSuites {
		checkSuites[id] = struct{}{}
	}
	for _, run := range items {
		if run.HeadSHA != sha {
			continue
		}
		if len(filter.PullRequests) > 0 && !workflowRunMatchesPullRequests(run, filter.PullRequests) {
			continue
		}
		if len(filter.Events) > 0 {
			if _, ok := events[run.Event]; !ok {
				continue
			}
		}
		if len(filter.CheckSuites) > 0 {
			if _, ok := checkSuites[run.CheckSuiteID]; !ok {
				continue
			}
		}
		out = append(out, run)
	}
	return out
}

func workflowRunMatchesPullRequests(run WorkflowRun, wanted []int) bool {
	for _, number := range run.PullRequests {
		for _, target := range wanted {
			if number == target {
				return true
			}
		}
	}
	return false
}

func mergeRequiredChecks(protection, ruleset []RequiredCheck, protectionDeclared, rulesetDeclared bool) RequiredChecks {
	var merged []RequiredCheck
	var sources []string
	seen := make(map[RequiredCheck]struct{})
	add := func(items []RequiredCheck) {
		for _, item := range items {
			item.AppID = decodeCheckAppID(item.AppID)
			if _, duplicate := seen[item]; duplicate {
				continue
			}
			seen[item] = struct{}{}
			merged = append(merged, item)
		}
	}
	if protectionDeclared && len(protection) > 0 {
		add(protection)
		sources = append(sources, "branch_protection")
	}
	if rulesetDeclared && len(ruleset) > 0 {
		add(ruleset)
		sources = append(sources, "ruleset")
	}
	return RequiredChecks{
		All:     len(merged) == 0,
		Checks:  merged,
		Sources: sources,
	}
}

func summarizeRunners(runners []Runner, labels []string) RunnerStatus {
	status := RunnerStatus{ByLabel: make(map[string]LabelCount)}
	var requested []string
	requestedSet := make(map[string]struct{}, len(labels))
	for _, label := range labels {
		if _, duplicate := requestedSet[label]; duplicate {
			continue
		}
		requestedSet[label] = struct{}{}
		requested = append(requested, label)
	}
	for _, runner := range runners {
		if runner.Status != "online" {
			continue
		}
		runnerLabels := make(map[string]struct{}, len(runner.Labels))
		for _, label := range runner.Labels {
			runnerLabels[label] = struct{}{}
		}
		if len(requested) > 0 {
			matched := false
			for _, label := range requested {
				if _, ok := runnerLabels[label]; ok {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		status.Total++
		if len(requested) > 0 {
			for _, label := range requested {
				if _, ok := runnerLabels[label]; !ok {
					continue
				}
				status.ByLabel[label] = incrementLabelCount(status.ByLabel[label], runner.Busy)
			}
			continue
		}
		for label := range runnerLabels {
			status.ByLabel[label] = incrementLabelCount(status.ByLabel[label], runner.Busy)
		}
	}
	return status
}

func incrementLabelCount(count LabelCount, busy bool) LabelCount {
	count.Online++
	if busy {
		count.Busy++
	}
	return count
}

func countHostedActiveJobs(jobs []Job) int {
	count := 0
	for _, job := range jobs {
		if job.Status != "queued" && job.Status != "in_progress" {
			continue
		}
		selfHosted := false
		for _, label := range job.Labels {
			if label == "self-hosted" {
				selfHosted = true
				break
			}
		}
		if selfHosted {
			continue
		}
		count++
	}
	return count
}
