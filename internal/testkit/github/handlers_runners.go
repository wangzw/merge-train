package github

import "net/http"

func init() {
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/actions/runners", true, listRunnersHandler)
}

type onlineRunnerLabel struct {
	Name string `json:"name"`
}

type onlineRunner struct {
	ID     int64               `json:"id"`
	Name   string              `json:"name"`
	Status string              `json:"status"`
	Busy   bool                `json:"busy"`
	Labels []onlineRunnerLabel `json:"labels"`
}

type runnersEnvelope struct {
	TotalCount int            `json:"total_count"`
	Runners    []onlineRunner `json:"runners"`
}

func toOnlineRunners(runners []Runner) []onlineRunner {
	out := make([]onlineRunner, len(runners))
	for i, runner := range runners {
		labels := make([]onlineRunnerLabel, len(runner.Labels))
		for j, label := range runner.Labels {
			labels[j] = onlineRunnerLabel{Name: label}
		}
		out[i] = onlineRunner{
			ID:     runner.ID,
			Name:   runner.Name,
			Status: runner.Status,
			Busy:   runner.Busy,
			Labels: labels,
		}
	}
	return out
}

func listRunnersHandler(f *FakeGitHub, _ *routeRequest) routeResponse {
	online := toOnlineRunners(f.store.runnersSnapshot())
	return listResponse(online, func(page []onlineRunner, total int) any {
		return runnersEnvelope{TotalCount: total, Runners: page}
	})
}
