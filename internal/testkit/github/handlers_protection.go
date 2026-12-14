package github

import "net/http"

func init() {
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/branches/{branch}/protection", false, handleGetProtection)
	registerRoute(http.MethodGet, "/repos/{owner}/{repo}/rules/branches/{branch}", true, handleListRuleset)
}

type protectionCheckJSON struct {
	Context string `json:"context"`
	AppID   any    `json:"app_id"`
}

type requiredStatusChecksJSON struct {
	Contexts []string              `json:"contexts"`
	Checks   []protectionCheckJSON `json:"checks"`
}

type branchProtectionJSON struct {
	RequiredStatusChecks requiredStatusChecksJSON `json:"required_status_checks"`
}

func handleGetProtection(f *FakeGitHub, req *routeRequest) routeResponse {
	branch := req.Params["branch"]
	checks, ok := f.store.protectionFor(branch)
	if !ok {
		return errorResponse(http.StatusNotFound, "Branch not protected")
	}
	contexts := make([]string, 0, len(checks))
	apiChecks := make([]protectionCheckJSON, 0, len(checks))
	for _, check := range checks {
		contexts = append(contexts, check.Context)
		var appID any
		if check.AppID > 0 {
			appID = check.AppID
		}
		apiChecks = append(apiChecks, protectionCheckJSON{Context: check.Context, AppID: appID})
	}
	return jsonResponse(http.StatusOK, branchProtectionJSON{
		RequiredStatusChecks: requiredStatusChecksJSON{
			Contexts: contexts,
			Checks:   apiChecks,
		},
	})
}

type rulesetRequiredCheckJSON struct {
	Context       string `json:"context"`
	IntegrationID int64  `json:"integration_id"`
}

type rulesetParametersJSON struct {
	RequiredStatusChecks []rulesetRequiredCheckJSON `json:"required_status_checks"`
}

type rulesetRuleJSON struct {
	Type       string                `json:"type"`
	Parameters rulesetParametersJSON `json:"parameters"`
}

func handleListRuleset(f *FakeGitHub, req *routeRequest) routeResponse {
	branch := req.Params["branch"]
	f.store.mu.Lock()
	checks, present := f.store.ruleset[branch]
	copied := cloneRequiredChecks(checks)
	f.store.mu.Unlock()

	rules := make([]rulesetRuleJSON, 0, 1)
	if !present {
		return listResponse(rules, nil)
	}
	items := make([]rulesetRequiredCheckJSON, 0, len(copied))
	for _, check := range copied {
		integrationID := check.AppID
		if integrationID < 0 {
			integrationID = 0
		}
		items = append(items, rulesetRequiredCheckJSON{
			Context:       check.Context,
			IntegrationID: integrationID,
		})
	}
	rules = append(rules, rulesetRuleJSON{
		Type: "required_status_checks",
		Parameters: rulesetParametersJSON{
			RequiredStatusChecks: items,
		},
	})
	return listResponse(rules, nil)
}
