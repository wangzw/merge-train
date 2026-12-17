package github

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

// RequiredChecks returns the required checks declared for branch by branch
// protection and applicable repository rulesets.
func (v *clientView) RequiredChecks(ctx context.Context, branch string) (RequiredChecks, error) {
	escapedBranch := escapeMetaBranch(branch)
	protection, protectionDeclared, err := v.requiredChecksFromProtection(ctx, escapedBranch)
	if err != nil {
		return RequiredChecks{}, err
	}
	ruleset, rulesetDeclared, err := v.requiredChecksFromRuleset(ctx, escapedBranch)
	if err != nil {
		return RequiredChecks{}, err
	}
	return mergeRequiredChecks(protection, ruleset, protectionDeclared, rulesetDeclared), nil
}

func (v *clientView) requiredChecksFromProtection(ctx context.Context, branch string) ([]RequiredCheck, bool, error) {
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/branches/" + branch + "/protection"
	var raw json.RawMessage
	if err := v.getJSON(ctx, "RequiredChecks", path, nil, true, &raw, withExpectedOutcome(requiredChecksSourceOutcome)); err != nil {
		if metaSourceNotDeclared(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	checks, declared, err := decodeProtectionRequiredChecks(raw)
	if err != nil {
		return nil, false, err
	}
	return checks, declared, nil
}

func (v *clientView) requiredChecksFromRuleset(ctx context.Context, branch string) ([]RequiredCheck, bool, error) {
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/rules/branches/" + branch
	var raw json.RawMessage
	if err := v.getJSON(ctx, "RequiredChecks", path, nil, true, &raw, withExpectedOutcome(requiredChecksSourceOutcome)); err != nil {
		if metaSourceNotDeclared(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	checks, declared, err := decodeRulesetRequiredChecks(raw)
	if err != nil {
		return nil, false, err
	}
	return checks, declared, nil
}

// Runners returns the online and busy runner summary filtered by labels.
func (v *clientView) Runners(ctx context.Context, labels []string) (RunnerStatus, error) {
	path := "/repos/" + v.factory.owner + "/" + v.factory.repo + "/actions/runners"
	var runners []Runner
	err := v.listJSON(ctx, "Runners", path, nil, true, func(page []byte) error {
		decoded, err := decodeRunnersPage(page)
		if err != nil {
			return err
		}
		runners = append(runners, decoded...)
		return nil
	})
	if err != nil {
		return RunnerStatus{}, err
	}
	return summarizeRunners(runners, labels), nil
}

func escapeMetaBranch(branch string) string {
	segments := strings.Split(branch, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	return strings.Join(segments, "/")
}

func metaStatusIs(err error, status int) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr != nil && apiErr.Status == status
}

func metaSourceNotDeclared(err error) bool {
	return metaStatusIs(err, http.StatusNotFound) || isPlanLimitedForbidden(err)
}

func requiredChecksSourceOutcome(err *Error) string {
	if metaSourceNotDeclared(err) {
		return metricOutcomeNotDeclared
	}
	return ""
}
