package train

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"strings"

	"github.com/wangzw/merge-train/internal/github"
)

const (
	evidenceLogTailBytes   = 1 << 20
	evidenceMaxTests       = 50
	evidenceEventDiffLimit = 100
)

var (
	ansiEscapePattern         = regexp.MustCompile(`\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[@-Z\\-_])`)
	actionsTimestampPrefixRE  = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z[ \t]+`)
	partialTimestampResidueRE = regexp.MustCompile(`^[0-9:.T-]*Z[ \t]+`)
	partialCSIResidueRE       = regexp.MustCompile(`^(?:\x1b)?(?:\[[0-?]*[ -/]*[@-~]|[0-?]+[ -/]*[@-~]|[mGKABCDHfJlsun])[ \t]*`)
	partialOSCResidueRE       = regexp.MustCompile(`^(?:\x1b)?\]?[^\x07\x1b]*(?:\x07|\x1b\\)[ \t]*`)
	jestDurationRE            = regexp.MustCompile(`(?i)(?:\s*\(\s*\d+(?:\.\d+)?\s*(?:seconds?|secs?|ms|s)\s*\)|\s+\d+(?:\.\d+)?\s*(?:seconds?|secs?|ms|s))\s*$`)
	logLevelRE                = regexp.MustCompile(`^(?:\[(?:ERROR|WARN|WARNING|INFO|DEBUG|TRACE)\]|(?:ERROR|WARN|WARNING|INFO|DEBUG|TRACE):)\s*`)
	testSummaryRE             = regexp.MustCompile(`^(?:Tests run:|Failures:\s*\d+|Errors:\s*\d+)`)
)

type failedCheckInput struct {
	InternalRunID *int64
	GitHubRunID   int64
	Source        string
	CheckName     string
	AppID         int64
	CommitContext string
	Conclusion    string
	State         string
	JobName       string
	JobID         int64
	LogURL        string
	TargetURL     string
}

type segmentFailureRef struct {
	SegmentID int
	Target    string
	Base      string
	Head      string
	Branch    string
}

type failureRow struct {
	RunID      *int64
	Source     string
	CheckName  string
	AppID      int64
	Context    string
	Test       string
	Job        string
	Conclusion string
	State      string
	LogURL     string
	TargetURL  string
	Evidence   string
}

func extractFailedTests(logText string) []string {
	tests := make([]string, 0)
	if logText == "" {
		return tests
	}
	partialFirstLine := false
	if len(logText) > evidenceLogTailBytes {
		cut := len(logText) - evidenceLogTailBytes
		partialFirstLine = logText[cut-1] != '\n'
		logText = logText[cut:]
	}
	seen := make(map[string]struct{})
	for i, raw := range strings.Split(logText, "\n") {
		line := normalizeLogLine(raw)
		if line == "" {
			continue
		}
		name, ok := extractTestName(line)
		if !ok && i == 0 && partialFirstLine {
			line = normalizeTruncatedLogLine(raw)
			if line == "" {
				continue
			}
			name, ok = extractTestName(line)
		}
		if !ok {
			continue
		}
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		tests = append(tests, name)
		if len(tests) == evidenceMaxTests {
			break
		}
	}
	return tests
}

func stripANSI(text string) string {
	return ansiEscapePattern.ReplaceAllString(text, "")
}

func normalizeLogLine(raw string) string {
	line := strings.TrimSpace(strings.TrimSuffix(stripANSI(raw), "\r"))
	line = actionsTimestampPrefixRE.ReplaceAllString(line, "")
	line = stripLogLevelPrefixes(line)
	return strings.TrimSpace(line)
}

func normalizeTruncatedLogLine(raw string) string {
	line := normalizeLogLine(raw)
	for i := 0; i < 2; i++ {
		next := stripTruncatedLogPrefixResidue(line)
		next = actionsTimestampPrefixRE.ReplaceAllString(next, "")
		next = stripLogLevelPrefixes(next)
		next = strings.TrimSpace(next)
		if next == line {
			break
		}
		line = next
	}
	return line
}

func stripTruncatedLogPrefixResidue(line string) string {
	for _, re := range []*regexp.Regexp{partialTimestampResidueRE, partialOSCResidueRE, partialCSIResidueRE} {
		if loc := re.FindStringIndex(line); loc != nil {
			return strings.TrimSpace(line[loc[1]:])
		}
	}
	return line
}

func extractTestName(line string) (string, bool) {
	if name, ok := goFailedTestName(line); ok {
		return name, true
	}
	if name, ok := jestFailedTestName(line); ok {
		return name, true
	}
	if name, ok := failedLineTestName(line); ok {
		return name, true
	}
	if name, ok := mavenFailureTestName(line); ok {
		return name, true
	}
	if name, ok := genericFailedTestName(line); ok {
		return name, true
	}
	return "", false
}

func goFailedTestName(line string) (string, bool) {
	const marker = "--- FAIL:"
	if !strings.HasPrefix(line, marker) {
		return "", false
	}
	fields := strings.Fields(line[len(marker):])
	if len(fields) == 0 {
		return "", false
	}
	name := fields[0]
	if strings.HasPrefix(name, "(") {
		return "", false
	}
	return name, true
}

func jestFailedTestName(line string) (string, bool) {
	for _, marker := range []string{"✕", "●", "×"} {
		if !strings.HasPrefix(line, marker) {
			continue
		}
		rest := strings.TrimSpace(line[len(marker):])
		if rest == "" {
			return "", false
		}
		rest = strings.TrimSpace(jestDurationRE.ReplaceAllString(rest, ""))
		if rest == "" {
			return "", false
		}
		return rest, true
	}
	return "", false
}

func failedLineTestName(line string) (string, bool) {
	core := stripLogLevelPrefixes(line)
	if isGradleStatusLine(core) {
		return "", false
	}
	if rest, ok := cutLeadingToken(core, "FAILED"); ok {
		rest = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(rest), ":"))
		if idx := strings.Index(rest, " - "); idx >= 0 {
			rest = strings.TrimSpace(rest[:idx])
		}
		if rest != "" {
			return rest, true
		}
	}
	if rest, ok := cutTrailingToken(core, "FAILED"); ok {
		rest = strings.TrimSpace(rest)
		if isTestSummaryLine(rest) || isShellEchoLine(core) {
			return "", false
		}
		rest = trimMavenElapsed(rest)
		if rest != "" {
			return rest, true
		}
	}
	return "", false
}

func isShellEchoLine(line string) bool {
	if strings.Contains(line, "||") || strings.Contains(line, "&&") || strings.Contains(line, ";") {
		return true
	}
	for _, field := range strings.Fields(line) {
		if idx := strings.LastIndex(field, "/"); idx >= 0 {
			field = field[idx+1:]
		}
		if field == "echo" {
			return true
		}
	}
	return false
}

func isGradleStatusLine(core string) bool {
	return strings.HasPrefix(core, "> Task ") ||
		core == "BUILD FAILED" || strings.HasPrefix(core, "BUILD FAILED ") ||
		core == "BUILD SUCCESSFUL" || strings.HasPrefix(core, "BUILD SUCCESSFUL ")
}

func isTestSummaryLine(line string) bool {
	return testSummaryRE.MatchString(line)
}

func mavenFailureTestName(line string) (string, bool) {
	const marker = "<<< FAILURE!"
	if !strings.HasSuffix(line, marker) {
		return "", false
	}
	prefix := strings.TrimSpace(line[:len(line)-len(marker)])
	prefix = stripLogLevelPrefixes(prefix)
	if prefix == "" || isTestSummaryLine(prefix) || isShellEchoLine(prefix) {
		return "", false
	}
	prefix = trimMavenElapsed(prefix)
	if prefix == "" {
		return "", false
	}
	return prefix, true
}

func genericFailedTestName(line string) (string, bool) {
	const marker = "FAIL:"
	if !strings.HasPrefix(line, marker) {
		return "", false
	}
	rest := strings.TrimSpace(line[len(marker):])
	if cut := strings.Index(rest, " - "); cut >= 0 {
		rest = strings.TrimSpace(rest[:cut])
	}
	if rest == "" {
		return "", false
	}
	return rest, true
}

func stripLogLevelPrefixes(line string) string {
	for {
		trimmed := strings.TrimSpace(line)
		next := logLevelRE.ReplaceAllString(trimmed, "")
		if next == trimmed {
			return trimmed
		}
		line = next
	}
}

func cutLeadingToken(line, token string) (string, bool) {
	if !strings.HasPrefix(line, token) {
		return "", false
	}
	rest := line[len(token):]
	if rest == "" {
		return "", true
	}
	switch rest[0] {
	case ' ', '\t', ':':
		return rest, true
	default:
		return "", false
	}
}

func cutTrailingToken(line, token string) (string, bool) {
	if !strings.HasSuffix(line, token) {
		return "", false
	}
	prefix := line[:len(line)-len(token)]
	if prefix == "" {
		return "", true
	}
	switch prefix[len(prefix)-1] {
	case ' ', '\t':
		return prefix, true
	default:
		return "", false
	}
}

func trimMavenElapsed(text string) string {
	if idx := strings.Index(text, "Time elapsed:"); idx >= 0 {
		return strings.TrimSpace(text[:idx])
	}
	return text
}

func buildFailureCheck(ctx context.Context, gh github.Client, in failedCheckInput) FailureCheck {
	check := FailureCheck{
		Check:  in.CheckName,
		AppID:  in.AppID,
		Source: in.Source,
		Tests:  []string{},
	}
	if in.Source == "commit_status" {
		if in.State != "" {
			state := in.State
			check.State = &state
		}
		if in.TargetURL != "" {
			targetURL := in.TargetURL
			check.TargetURL = &targetURL
		}
		return check
	}
	if in.GitHubRunID != 0 {
		runID := in.GitHubRunID
		check.RunID = &runID
	}
	if in.JobName != "" {
		job := in.JobName
		check.Job = &job
	}
	if in.Conclusion != "" {
		conclusion := in.Conclusion
		check.Conclusion = &conclusion
	}
	if in.LogURL != "" {
		logURL := in.LogURL
		check.LogURL = &logURL
	}
	if in.JobID <= 0 {
		return check
	}
	if gh == nil {
		slog.Default().Warn("train: reading failed job log", "check", in.CheckName, "job_id", in.JobID, "error", errors.New("GitHub client is not configured"))
		return check
	}
	logText, err := gh.JobLog(ctx, in.JobID, evidenceLogTailBytes)
	if err != nil {
		slog.Default().Warn("train: reading failed job log", "check", in.CheckName, "job_id", in.JobID, "error", err)
		return check
	}
	check.Tests = extractFailedTests(logText)
	return check
}

func buildSegmentFailure(ctx context.Context, gh github.Client, repoRoot string, seg segmentFailureRef, checks []failedCheckInput, attempts int) (SegmentFailure, []failureRow, error) {
	if attempts < 1 {
		attempts = 1
	}
	failure := SegmentFailure{
		Checks:        make([]FailureCheck, 0, len(checks)),
		DiffFiles:     []string{},
		DiffFileCount: 0,
		Attempts:      attempts,
	}
	rows := make([]failureRow, 0)
	for _, in := range checks {
		check := buildFailureCheck(ctx, gh, in)
		failure.Checks = append(failure.Checks, check)
		rows = append(rows, failureRowsForCheck(in, check)...)
	}
	diffFiles, err := diffNameOnly(ctx, repoRoot, seg.Base, seg.Head)
	if err != nil {
		diffFiles = []string{}
	}
	if diffFiles == nil {
		diffFiles = []string{}
	}
	failure.DiffFileCount = len(diffFiles)
	if len(diffFiles) > evidenceEventDiffLimit {
		failure.DiffFiles = append([]string{}, diffFiles[:evidenceEventDiffLimit]...)
	} else {
		failure.DiffFiles = append([]string{}, diffFiles...)
	}
	return failure, rows, nil
}

func buildTargetFailure(ctx context.Context, gh github.Client, checks []failedCheckInput) ([]FailureCheck, error) {
	failures := make([]FailureCheck, 0, len(checks))
	for _, in := range checks {
		failures = append(failures, buildFailureCheck(ctx, gh, in))
	}
	return failures, nil
}

func failureRowsForCheck(in failedCheckInput, check FailureCheck) []failureRow {
	evidence := failureEvidenceJSON(check)
	tests := check.Tests
	if len(tests) == 0 {
		tests = []string{""}
	}
	rows := make([]failureRow, 0, len(tests))
	for _, test := range tests {
		rows = append(rows, failureRowForCheck(in, check, test, evidence))
	}
	return rows
}

func failureRowForCheck(in failedCheckInput, check FailureCheck, test, evidence string) failureRow {
	row := failureRow{
		Source:    check.Source,
		CheckName: check.Check,
		AppID:     check.AppID,
		Context:   in.CommitContext,
		Test:      test,
		Evidence:  evidence,
	}
	if check.Source == "commit_status" {
		row.State = stringValue(check.State)
		row.TargetURL = stringValue(check.TargetURL)
		return row
	}
	if in.InternalRunID != nil {
		id := *in.InternalRunID
		row.RunID = &id
	}
	row.Job = stringValue(check.Job)
	row.Conclusion = stringValue(check.Conclusion)
	row.LogURL = stringValue(check.LogURL)
	return row
}

func failureEvidenceJSON(check FailureCheck) string {
	raw, err := json.Marshal(check)
	if err != nil {
		slog.Default().Warn("train: encoding failure evidence", "check", check.Check, "error", err)
		return ""
	}
	return string(raw)
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func diffNameOnly(ctx context.Context, repoRoot, base, head string) ([]string, error) {
	files, err := newGitRepo(repoRoot).diffNameOnly(ctx, base, head)
	if err != nil {
		slog.Default().Error("train: git diff failed", "repo", repoRoot, "base", base, "head", head, "error", err)
		return []string{}, err
	}
	if files == nil {
		return []string{}, nil
	}
	return files, nil
}
