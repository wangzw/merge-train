package testkit

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

const (
	coverageMappingRowCount = 38
	coveragePRDReqCount     = 62
	coverageRequiredJourney = "journey-land-a-change.md"
	coveragePkgL1           = "internal/testkit/suites/l1"
	coveragePkgL2           = "internal/testkit/suites/l2"
	coveragePkgL3           = "internal/testkit/suites/l3"
	coveragePkgTrain        = "internal/train"
	coveragePkgGitHub       = "internal/github"
	coveragePkgObserve      = "internal/observe"
	coveragePkgMetrics      = "internal/metrics"
	coverageMappingHeading  = "覆盖映射"
)

var (
	coverageREQPattern           = regexp.MustCompile(`\bREQ-[a-z0-9]+-[0-9]{3}\b`)
	coverageSeparatorCellPattern = regexp.MustCompile(`^:?-{3,}:?$`)
	coverageTierPattern          = regexp.MustCompile(`^L([1-3])(?: 到 L([1-3]))?$`)
)

var (
	coverageSuitePackageTiers = map[string]string{
		coveragePkgL1: "L1",
		coveragePkgL2: "L2",
		coveragePkgL3: "L3",
	}
	coverageCatalogPackageExceptions = map[string]map[string]string{
		"GitHub 传输与缓存": {
			coveragePkgGitHub: "L1",
		},
		"接口契约与 MCP 清单": {
			coveragePkgTrain:   "L2",
			coveragePkgObserve: "L2",
		},
		"MCP 失败文本来源": {
			coveragePkgTrain: "L2",
		},
		"observe 端点契约": {
			coveragePkgObserve: "L2",
			coveragePkgMetrics: "L2",
		},
	}
)

type coverageMappingRow struct {
	UseCase string
	Tier    string
}

type coverageMapping struct {
	Rows      []coverageMappingRow
	ReqIDs    map[string]struct{}
	TableText string
}

type coverageTestRef struct {
	Package string
	Test    string
}

type coverageCatalogEntry struct {
	UseCase string
	Tests   []coverageTestRef
}

type coverageTestLookup func(pkg, test string) (bool, error)

func coverageTestRefs(pkg string, tests ...string) []coverageTestRef {
	refs := make([]coverageTestRef, 0, len(tests))
	for _, test := range tests {
		refs = append(refs, coverageTestRef{Package: pkg, Test: test})
	}
	return refs
}

func coverageTests(groups ...[]coverageTestRef) []coverageTestRef {
	var refs []coverageTestRef
	for _, group := range groups {
		refs = append(refs, group...)
	}
	return refs
}

var coverageCatalog = []coverageCatalogEntry{
	{
		UseCase: "正常提交与顺序落地",
		Tests:   coverageTestRefs(coveragePkgL3, "TestNormalJourney"),
	},
	{
		UseCase: "落地结果未知",
		Tests:   coverageTestRefs(coveragePkgL2, "TestUnknownLandingEndToEnd"),
	},
	{
		UseCase: "GitHub 变慢时的调用方操作",
		Tests:   coverageTestRefs(coveragePkgL2, "TestCallerActionsWhileGitHubIsSlow"),
	},
	{
		UseCase: "放弃的请求",
		Tests:   coverageTestRefs(coveragePkgL2, "TestAbandonedCancelStillVoidsSegmentWithoutCancellationLog"),
	},
	{
		UseCase: "失败后重试",
		Tests:   coverageTestRefs(coveragePkgL3, "TestRetryFailure"),
	},
	{
		UseCase: "无关 workflow 过滤",
		Tests:   coverageTestRefs(coveragePkgL3, "TestUnrelatedWorkflow"),
	},
	{
		UseCase: "接受失败",
		Tests:   coverageTestRefs(coveragePkgL3, "TestAcceptFailure"),
	},
	{
		UseCase: "取消与级联作废",
		Tests:   coverageTestRefs(coveragePkgL3, "TestCancelCascade"),
	},
	{
		UseCase: "并发提交与过期下一基点",
		Tests:   coverageTestRefs(coveragePkgL3, "TestConcurrentSubmitStaleBaseLinearAndBranchInvariants"),
	},
	{
		UseCase: "紧急插入与断枝",
		Tests:   coverageTestRefs(coveragePkgL3, "TestUrgentInsertionAndBreakageLifecycle"),
	},
	{
		UseCase: "target 外部改动",
		Tests:   coverageTestRefs(coveragePkgL3, "TestExternalChangeVoidsOpenSegments"),
	},
	{
		UseCase: "非快进落地",
		Tests:   coverageTestRefs(coveragePkgL3, "TestNonFastForwardLandingConflictReconciles"),
	},
	{
		UseCase: "分支保护拒绝落地",
		Tests:   coverageTestRefs(coveragePkgL1, "TestProtectionRejectsLanding"),
	},
	{
		UseCase: "required checks 来源与身份",
		Tests: coverageTestRefs(coveragePkgL1,
			"TestChecksSourcesUnionAndSingleSources",
			"TestChecksBindingAndCommitStatusIdentity",
			"TestChecksQueryFilterUsesLatest",
		),
	},
	{
		UseCase: "套餐不可用的保护读取",
		Tests:   coverageTestRefs(coveragePkgL1, "TestChecksSourcesPlanUnavailableProtection"),
	},
	{
		UseCase: "资源调度与跨 target 协调",
		Tests: coverageTests(
			coverageTestRefs(coveragePkgL1,
				"TestResourcesCapacityFormulas",
				"TestResourcesPendingVisible",
				"TestResourcesDemandPerPool",
				"TestResourcesPendingExpiry",
				"TestResourcesPoolConflict",
				"TestResourcesReservationRelease",
				"TestResourcesRestartRebuild",
			),
			coverageTestRefs(coveragePkgL2,
				"TestResourcesMultiTargetContention",
				"TestResourcesAdmissionOrdering",
			),
			coverageTestRefs(coveragePkgL3, "TestResourcesL3CrossTargetCapacity"),
		),
	},
	{
		UseCase: "失败超时",
		Tests:   coverageTestRefs(coveragePkgL2, "TestFailureTimeout"),
	},
	{
		UseCase: "暂停与恢复",
		Tests: coverageTestRefs(coveragePkgL3,
			"TestPauseResumePauseIntakeSchedulingAndLanding",
			"TestPauseResumeKeepsBreakage",
		),
	},
	{
		UseCase: "target 声明与动态注册",
		Tests: coverageTestRefs(coveragePkgL3,
			"TestDynamicTargetsDefaultTargetValidation",
			"TestDynamicTargetsAutoRegistrationAndSource",
			"TestDynamicTargetsRejectDisallowed",
			"TestDynamicTargetsMaxTargets",
			"TestDynamicTargetsBranchRemovalLifecycle",
		),
	},
	{
		UseCase: "可观测性",
		Tests: coverageTestRefs(coveragePkgL2,
			"TestObservabilityStatusSnapshotFields",
			"TestObservabilityBlockedByPriority",
			"TestObservabilityEventsIncrementalPaginationAndBounds",
			"TestObservabilityEventsLongPoll",
			"TestObservabilityEventsPageBudget",
			"TestObservabilityEventsWithoutPush",
			"TestObservabilityReportHistory",
			"TestObservabilityConfigSourcesAndCredentials",
			"TestObservabilitySyncReturnsCursor",
			"TestObservabilityResponsesExcludeToken",
		),
	},
	{
		UseCase: "判定之后的检查运行",
		Tests: coverageTestRefs(coveragePkgL2,
			"TestRunEndingAfterDecision",
			"TestRunAppearingAfterVoid",
		),
	},
	{
		UseCase: "性能指标与 MCP 导出",
		Tests:   coverageTestRefs(coveragePkgL3, "TestReportPerformance"),
	},
	{
		UseCase: "MCP 事件订阅与重连",
		Tests: coverageTestRefs(coveragePkgL3,
			"TestMCPWatchWriteFailureUnregistersWatcher",
			"TestMCPWatchMetricsExcludeWatch",
			"TestMCPReconnectOverflowTailLoss",
			"TestMCPEventStreamActiveAndEventCursor",
			"TestMCPEventStreamProtocolHeadersAndRefusals",
			"TestMCPEventStreamRegistrationAtomic",
			"TestMCPEventStreamConcurrentSubmitArrivesOnce",
			"TestMCPEventStreamAutoRegisterDeletionAndIsolation",
			"TestMCPEventStreamCloseCancel",
			"TestHTTPWatchCloseCancelWriteFailure",
			"TestMCPEventStreamWriteFailureUnregisters",
			"TestMCPEventStreamStopDrainWithinFiveSeconds",
			"TestMCPEventStreamMetricsExcludeSubscription",
			"TestMCPEventStreamReconnectMissedOnce",
			"TestMCPEventStreamTrimmedEventAndEventsPages",
			"TestMCPEventStreamCursorExpiredAndCleanedPosition",
			"TestMCPEventStreamIdleWakesOnSubmitCancelLand",
			"TestMCPEventStreamSegmentFilter",
			"TestMCPEventStreamRestartKeepsCursor",
			"TestMCPEventStreamSlowConsumer",
		),
	},
	{
		UseCase: "接口契约与 MCP 清单",
		Tests: coverageTests(
			coverageTestRefs(coveragePkgL2,
				"TestContractManifestMatchesToolsList",
				"TestContractManifestEventsList",
				"TestContractManifestOpenAPIMergesObserveFragment",
			),
			coverageTestRefs(coveragePkgTrain,
				"TestContractFilesMatchGenerated",
				"TestContractFilesUpdateBehavior",
				"TestContractFilesOpenAPI",
				"TestMCPManifestMatchesOperations",
			),
			coverageTestRefs(coveragePkgObserve,
				"TestContractFilesMatchGenerated",
				"TestContractFilesUpdateBehavior",
				"TestContractFilesFragment",
			),
		),
	},
	{
		UseCase: "MCP 失败文本来源",
		Tests: coverageTests(
			coverageTestRefs(coveragePkgL2,
				"TestMCPMissingBodyReturnsOperationProblem",
				"TestMCPPreReplayRefusalsStayPlainText",
				"TestMCPReplayProblemPassThroughAndScalarLiterals",
				"TestMCPResultCapStaysPlainText",
				"TestMCPUnknownToolIsProtocolError",
			),
			coverageTestRefs(coveragePkgTrain,
				"TestMCPDispatchRefusalReturns503Problem",
				"TestMCPEventStreamGuardDispatchRefusalIsError",
			),
		),
	},
	{
		UseCase: "失败测试名解析",
		Tests: coverageTestRefs(coveragePkgL1,
			"TestFailureEvidenceLogFormats",
			"TestFailureEvidenceTailTruncatesToOneMiB",
			"TestFailureEvidenceDedupAndLimit",
			"TestFailureEvidenceDiffFilesCappedInEvent",
			"TestFailureEvidenceNoMatchPreservesMetadata",
		),
	},
	{
		UseCase: "数据保留与清理",
		Tests:   coverageTestRefs(coveragePkgL2, "TestRetention"),
	},
	{
		UseCase: "崩溃恢复",
		Tests: coverageTestRefs(coveragePkgL3,
			"TestCrashRecoveryLandWalkthrough",
			"TestCrashRecoveryLandNotApplied",
			"TestCrashRecoveryCheckRequestCreate",
			"TestCrashRecoveryLandingCleanupActions",
			"TestCrashRecoveryCancelRun",
			"TestCrashRecoveryRerunFailedJobs",
			"TestCrashRecoveryPreservesAcceptedSegments",
		),
	},
	{
		UseCase: "入口同源",
		Tests: coverageTestRefs(coveragePkgL2,
			"TestEntryEquivalenceOperationsMatch",
			"TestEntryEquivalenceProblemDocuments",
			"TestEntryEquivalenceWatchStream",
			"TestEntryEquivalenceEmptyResultsAcrossSubscriptions",
		),
	},
	{
		UseCase: "配置重读",
		Tests:   coverageTestRefs(coveragePkgL2, "TestConfigReload"),
	},
	{
		UseCase: "项目隔离与单实例",
		Tests: coverageTestRefs(coveragePkgL3,
			"TestIsolationDaemonPersistence",
			"TestIsolationSingleInstanceLock",
			"TestIsolationLoopbackAndRuntimeFiles",
			"TestIsolationNoGitHubCredentials",
		),
	},
	{
		UseCase: "数据库约束与迁移",
		Tests: coverageTestRefs(coveragePkgL1,
			"TestDBConstraintsSchemaMetadata",
			"TestDBPartialUniqueAndRuntimeDedup",
			"TestDBCascadeCleanupDeletesChildren",
			"TestDBEventSequenceSurvivesCleanup",
		),
	},
	{
		UseCase: "宿主生命周期",
		Tests: coverageTestRefs(coveragePkgL3,
			"TestHostLifecycleVersion",
			"TestHostLifecycleSetupTemplateAndPorts",
			"TestHostLifecycleSetupIdempotent",
			"TestHostLifecycleSetupSelectiveFlagsAndForce",
			"TestHostLifecycleMCPConfig",
			"TestHostLifecycleMigrateBackupAndFailure",
			"TestHostConfigErrorsMatrix",
			"TestHostConfigErrorsBoundaryValuesAccepted",
			"TestHostConfigErrorsSetupCategories",
			"TestHostDaemonManagedConfig",
			"TestHostDaemonLockHeld",
			"TestHostDaemonGracefulShutdown",
			"TestHostDaemonSecondSignal",
		),
	},
	{
		UseCase: "GitHub 传输与缓存",
		Tests: coverageTests(
			coverageTestRefs(coveragePkgGitHub,
				"TestGitHubCoverageBudgetTierOrderAndReserve",
				"TestGitHubCoverageBudgetReserveFromQuota",
				"TestGitHubCoverageBudgetPerTickAndDiscovery",
				"TestGitHubCoverageRateLimitPrimary403",
				"TestGitHubCoverageRateLimitSecondaryAnd429",
				"TestGitHubCoverageBackoff5xx",
				"TestGitHubCoverageRateLimitCancelDuringWait",
				"TestGitHubCoverageRerunFailedJobsUnknownOutcome",
				"TestGitHubCoverageErrorMappingAndKindOf",
				"TestGitHubCoverageTransportConditionalReuseAndLinkPagination",
				"TestGitHubCoverageTransportPaginationLimit",
				"TestGitHubCoverageTransportTokenRotationCacheScope",
			),
			coverageTestRefs(coveragePkgL1, "TestGitHubUnreachableMatrix"),
		),
	},
	{
		UseCase: "observe 端点契约",
		Tests: coverageTests(
			coverageTestRefs(coveragePkgL2,
				"TestObserveTrainsAndTrainContract",
				"TestObserveChangesContract",
				"TestObserveReportContract",
				"TestObserveReportFailures",
				"TestObserveMetricsTextFormatFilteringAndEscaping",
				"TestObserveMetricsDisabledAndAllFailures",
				"TestObserveOTelCallbacksAndSyncHistograms",
			),
			coverageTestRefs(coveragePkgObserve,
				"TestCoverageProjectionEventsV2AndUnknown",
				"TestCoverageProjectionEventPagination",
				"TestCoverageProjectionViews",
				"TestCoverageProjectionReports",
				"TestCoverageProjectionMetricsBranches",
			),
			coverageTestRefs(coveragePkgMetrics,
				"TestRecorderConcurrentValidSamplesAndInvalidDrops",
				"TestRecorderHistogramsStableOrderAcrossInsertionOrders",
				"TestRecorderSyncHistogramWithMeterProvider",
			),
		),
	},
	{
		UseCase: "分支变化、幂等与拒绝转换",
		Tests:   coverageTestRefs(coveragePkgL3, "TestBranchInvariants"),
	},
	{
		UseCase: "GitHub 故障与恢复",
		Tests: coverageTestRefs(coveragePkgL1,
			"TestGitHubFaults5xxRetainsAndResumes",
			"TestGitHubFaults429RateLimitRecoversToFailure",
			"TestGitHubFaultsTimeoutRetainsAndResumes",
			"TestGitHubFaultsRequiredChecksRunnersAndRerun",
			"TestGitHubUnreachableMatrix",
		),
	},
	{
		UseCase: "性能与超时",
		Tests: coverageTestRefs(coveragePkgL2,
			"TestEventsTimeout",
			"TestPerformancePollInterval",
			"TestPerformanceSubmitStartsCheck",
			"TestPerformanceMultiTargetConcurrency",
			"TestPerformanceResourceGrowth",
		),
	},
}

// TestCoveragePrdMatchesMapping verifies the design coverage table covers all PRD requirements and journeys.
func TestCoveragePrdMatchesMapping(t *testing.T) {
	root, _ := guardRepoRoot(t)
	designDoc, features, journeys, err := coverageLoadDocs(root)
	if err != nil {
		t.Fatalf("load coverage documents: %v", err)
	}
	mapping, err := coverageParseMapping(designDoc)
	if err != nil {
		t.Fatalf("parse coverage mapping: %v", err)
	}
	if violations := coverageDocumentViolations(mapping, features, journeys); len(violations) > 0 {
		t.Fatalf("coverage document violations:\n%s", strings.Join(violations, "\n"))
	}
	if len(mapping.Rows) != coverageMappingRowCount {
		t.Fatalf("coverage mapping rows = %d, want %d", len(mapping.Rows), coverageMappingRowCount)
	}
	if len(mapping.ReqIDs) != coveragePRDReqCount {
		t.Fatalf("coverage mapping REQ ids = %d, want %d", len(mapping.ReqIDs), coveragePRDReqCount)
	}
}

// TestCoverageCatalogPointsToExistingTests verifies every mapping row catalog entry resolves to real test functions.
func TestCoverageCatalogPointsToExistingTests(t *testing.T) {
	root, _ := guardRepoRoot(t)
	designDoc, _, _, err := coverageLoadDocs(root)
	if err != nil {
		t.Fatalf("load coverage documents: %v", err)
	}
	mapping, err := coverageParseMapping(designDoc)
	if err != nil {
		t.Fatalf("parse coverage mapping: %v", err)
	}
	if len(coverageCatalog) != coverageMappingRowCount {
		t.Fatalf("coverage catalog entries = %d, want %d", len(coverageCatalog), coverageMappingRowCount)
	}
	violations, err := coverageCatalogViolations(mapping, coverageCatalog, coverageLookupFromRoot(root))
	if err != nil {
		t.Fatalf("look up coverage tests: %v", err)
	}
	if len(violations) > 0 {
		t.Fatalf("coverage catalog violations:\n%s", strings.Join(violations, "\n"))
	}
}

// TestCoverageMappingDetectsDrift verifies missing requirements, journeys and mapping rows fail the guard.
func TestCoverageMappingDetectsDrift(t *testing.T) {
	root, _ := guardRepoRoot(t)
	baseDesign, features, journeys, err := coverageLoadDocs(root)
	if err != nil {
		t.Fatalf("load coverage documents: %v", err)
	}
	baseMapping, err := coverageParseMapping(baseDesign)
	if err != nil {
		t.Fatalf("parse baseline coverage mapping: %v", err)
	}
	if violations := coverageDocumentViolations(baseMapping, features, journeys); len(violations) > 0 {
		t.Fatalf("baseline document violations:\n%s", strings.Join(violations, "\n"))
	}

	t.Run("missing requirement", func(t *testing.T) {
		mutated := strings.ReplaceAll(baseDesign, "REQ-queue-001", "")
		if mutated == baseDesign {
			t.Fatal("REQ-queue-001 not found in design document")
		}
		mapping, err := coverageParseMapping(mutated)
		if err != nil {
			t.Fatalf("parse mutated coverage mapping: %v", err)
		}
		violations := coverageDocumentViolations(mapping, features, journeys)
		if !coverageHasViolationContaining(violations, "REQ-queue-001 missing from coverage mapping") {
			t.Fatalf("violations = %q, want missing REQ-queue-001", violations)
		}
	})

	t.Run("missing journey", func(t *testing.T) {
		mutated := strings.ReplaceAll(baseDesign, "journey-land-a-change", "journey-removed")
		if mutated == baseDesign {
			t.Fatal("journey reference not found in design document")
		}
		mapping, err := coverageParseMapping(mutated)
		if err != nil {
			t.Fatalf("parse mutated coverage mapping: %v", err)
		}
		violations := coverageDocumentViolations(mapping, features, journeys)
		if !coverageHasViolationContaining(violations, coverageRequiredJourney+" missing from coverage mapping") {
			t.Fatalf("violations = %q, want missing journey %s", violations, coverageRequiredJourney)
		}
	})

	t.Run("invalid mapping tier", func(t *testing.T) {
		mutated := strings.Replace(baseDesign, "| 失败超时 | L2 |", "| 失败超时 | L9 |", 1)
		if mutated == baseDesign {
			t.Fatal("失败超时 mapping row not found in design document")
		}
		mapping, err := coverageParseMapping(mutated)
		if err != nil {
			t.Fatalf("parse mutated coverage mapping: %v", err)
		}
		violations := coverageDocumentViolations(mapping, features, journeys)
		want := `coverage mapping row "失败超时" has invalid test tier "L9"`
		if !coverageHasViolationContaining(violations, want) {
			t.Fatalf("violations = %q, want %q", violations, want)
		}
	})

	t.Run("missing mapping row", func(t *testing.T) {
		lines := strings.Split(baseDesign, "\n")
		mutatedLines := make([]string, 0, len(lines))
		removed := false
		for _, line := range lines {
			if strings.HasPrefix(strings.TrimSpace(line), "| 正常提交与顺序落地 |") {
				removed = true
				continue
			}
			mutatedLines = append(mutatedLines, line)
		}
		if !removed {
			t.Fatal("mapping row not found in design document")
		}
		mapping, err := coverageParseMapping(strings.Join(mutatedLines, "\n"))
		if err != nil {
			t.Fatalf("parse mutated coverage mapping: %v", err)
		}
		violations := coverageDocumentViolations(mapping, features, journeys)
		wantRowCount := fmt.Sprintf("coverage mapping has %d rows, want %d", coverageMappingRowCount-1, coverageMappingRowCount)
		if !coverageHasViolationContaining(violations, wantRowCount) {
			t.Fatalf("violations = %q, want row count failure", violations)
		}
		catalogViolations, err := coverageCatalogViolations(mapping, coverageCatalog, coverageLookupFromRoot(root))
		if err != nil {
			t.Fatalf("look up catalog after row removal: %v", err)
		}
		if !coverageHasViolationContaining(catalogViolations, `coverage catalog references unknown mapping row "正常提交与顺序落地"`) {
			t.Fatalf("catalog violations = %q, want unknown mapping row", catalogViolations)
		}
	})
}

// TestCoverageCatalogDetectsDrift verifies missing catalog entries and renamed test functions fail the guard.
func TestCoverageCatalogDetectsDrift(t *testing.T) {
	root, _ := guardRepoRoot(t)
	designDoc, _, _, err := coverageLoadDocs(root)
	if err != nil {
		t.Fatalf("load coverage documents: %v", err)
	}
	mapping, err := coverageParseMapping(designDoc)
	if err != nil {
		t.Fatalf("parse coverage mapping: %v", err)
	}
	realLookup := coverageLookupFromRoot(root)
	if violations, err := coverageCatalogViolations(mapping, coverageCatalog, realLookup); err != nil || len(violations) > 0 {
		t.Fatalf("baseline catalog check failed: violations=%q err=%v", violations, err)
	}

	t.Run("missing catalog entry", func(t *testing.T) {
		mutated := make([]coverageCatalogEntry, 0, len(coverageCatalog))
		removed := false
		for _, entry := range coverageCatalog {
			if entry.UseCase == "接受失败" {
				removed = true
				continue
			}
			mutated = append(mutated, entry)
		}
		if !removed {
			t.Fatal("catalog entry 接受失败 not found")
		}
		violations, err := coverageCatalogViolations(mapping, mutated, realLookup)
		if err != nil {
			t.Fatalf("check mutated catalog: %v", err)
		}
		if !coverageHasViolationContaining(violations, `coverage mapping row "接受失败" has no catalog entry`) {
			t.Fatalf("violations = %q, want missing catalog entry", violations)
		}
	})

	t.Run("renamed test function", func(t *testing.T) {
		tempRoot := t.TempDir()
		guardWriteTestFile(t, tempRoot, "internal/testkit/suites/l3/normal_journey_test.go", `package l3

import "testing"

func TestNormalJourneyRenamed(t *testing.T) {}
`)
		renamedFuncs, err := coveragePackageTestFunctions(filepath.Join(tempRoot, filepath.FromSlash(coveragePkgL3)))
		if err != nil {
			t.Fatalf("parse renamed test package: %v", err)
		}
		if !renamedFuncs["TestNormalJourneyRenamed"] {
			t.Fatal("renamed test function not discovered")
		}
		if renamedFuncs["TestNormalJourney"] {
			t.Fatal("old test function name unexpectedly present")
		}
		lookup := func(pkg, test string) (bool, error) {
			if pkg == coveragePkgL3 {
				return renamedFuncs[test], nil
			}
			return realLookup(pkg, test)
		}
		violations, err := coverageCatalogViolations(mapping, coverageCatalog, lookup)
		if err != nil {
			t.Fatalf("check renamed catalog: %v", err)
		}
		want := "coverage catalog entry \"正常提交与顺序落地\" points to missing test " + coveragePkgL3 + ".TestNormalJourney"
		if !coverageHasViolationContaining(violations, want) {
			t.Fatalf("violations = %q, want %q", violations, want)
		}
	})

	t.Run("mapping tier package mismatch", func(t *testing.T) {
		mismatched := mapping
		mismatched.Rows = append([]coverageMappingRow(nil), mapping.Rows...)
		changed := false
		for i := range mismatched.Rows {
			if mismatched.Rows[i].UseCase == "接受失败" {
				mismatched.Rows[i].Tier = "L2"
				changed = true
			}
		}
		if !changed {
			t.Fatal("mapping row 接受失败 not found")
		}
		violations, err := coverageCatalogViolations(mismatched, coverageCatalog, realLookup)
		if err != nil {
			t.Fatalf("check mismatched mapping tier: %v", err)
		}
		want := `coverage catalog entry "接受失败" test ` + coveragePkgL3 + `.TestAcceptFailure package ` + coveragePkgL3 + ` is tier L3, but mapping row tier is "L2"`
		if !coverageHasViolationContaining(violations, want) {
			t.Fatalf("violations = %q, want %q", violations, want)
		}
	})

	t.Run("catalog package tier mismatch", func(t *testing.T) {
		mutated := make([]coverageCatalogEntry, len(coverageCatalog))
		changed := false
		for i, entry := range coverageCatalog {
			mutated[i] = entry
			mutated[i].Tests = append([]coverageTestRef(nil), entry.Tests...)
			if entry.UseCase == "接受失败" {
				mutated[i].Tests[0].Package = coveragePkgL1
				changed = true
			}
		}
		if !changed {
			t.Fatal("catalog entry 接受失败 not found")
		}
		lookup := func(string, string) (bool, error) { return true, nil }
		violations, err := coverageCatalogViolations(mapping, mutated, lookup)
		if err != nil {
			t.Fatalf("check mutated catalog tier: %v", err)
		}
		want := `coverage catalog entry "接受失败" test ` + coveragePkgL1 + `.TestAcceptFailure package ` + coveragePkgL1 + ` is tier L1, but mapping row tier is "L3"`
		if !coverageHasViolationContaining(violations, want) {
			t.Fatalf("violations = %q, want %q", violations, want)
		}
	})
}

// TestCoverageGuardDoesNotModifyDocs verifies running the coverage guard leaves design and PRD documents unchanged.
func TestCoverageGuardDoesNotModifyDocs(t *testing.T) {
	root, _ := guardRepoRoot(t)
	docPaths, err := coverageDocPaths(root)
	if err != nil {
		t.Fatalf("list coverage documents: %v", err)
	}
	before := make(map[string][]byte, len(docPaths))
	for _, docPath := range docPaths {
		data, err := os.ReadFile(docPath)
		if err != nil {
			t.Fatalf("read %s: %v", docPath, err)
		}
		before[docPath] = data
	}
	designDoc, features, journeys, err := coverageLoadDocs(root)
	if err != nil {
		t.Fatalf("load coverage documents: %v", err)
	}
	mapping, err := coverageParseMapping(designDoc)
	if err != nil {
		t.Fatalf("parse coverage mapping: %v", err)
	}
	if violations := coverageDocumentViolations(mapping, features, journeys); len(violations) > 0 {
		t.Fatalf("document violations:\n%s", strings.Join(violations, "\n"))
	}
	if violations, err := coverageCatalogViolations(mapping, coverageCatalog, coverageLookupFromRoot(root)); err != nil || len(violations) > 0 {
		t.Fatalf("catalog check failed: violations=%q err=%v", violations, err)
	}
	for _, docPath := range docPaths {
		after, err := os.ReadFile(docPath)
		if err != nil {
			t.Fatalf("reread %s: %v", docPath, err)
		}
		if !bytes.Equal(before[docPath], after) {
			t.Fatalf("coverage guard modified %s", docPath)
		}
	}
}

func coverageParseMapping(markdown string) (coverageMapping, error) {
	lines := strings.Split(markdown, "\n")
	heading := -1
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "#") {
			continue
		}
		title := strings.TrimSpace(strings.TrimLeft(trimmed, "#"))
		if title == coverageMappingHeading {
			heading = i
			break
		}
	}
	if heading < 0 {
		return coverageMapping{}, fmt.Errorf("coverage mapping heading %q not found", coverageMappingHeading)
	}
	var tableLines []string
	tableStarted := false
	for _, line := range lines[heading+1:] {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "|") {
			tableLines = append(tableLines, trimmed)
			tableStarted = true
			continue
		}
		if tableStarted || strings.HasPrefix(trimmed, "#") {
			break
		}
	}
	if len(tableLines) < 2 {
		return coverageMapping{}, fmt.Errorf("coverage mapping table not found under heading %q", coverageMappingHeading)
	}
	header := coverageSplitTableRow(tableLines[0])
	separator := coverageSplitTableRow(tableLines[1])
	if len(header) < 3 {
		return coverageMapping{}, fmt.Errorf("coverage mapping header has %d columns, want at least 3", len(header))
	}
	if len(separator) != len(header) {
		return coverageMapping{}, fmt.Errorf("coverage mapping separator has %d columns, want %d", len(separator), len(header))
	}
	for _, cell := range separator {
		if !coverageSeparatorCellPattern.MatchString(cell) {
			return coverageMapping{}, fmt.Errorf("invalid coverage mapping separator cell %q", cell)
		}
	}
	rows := make([]coverageMappingRow, 0, len(tableLines)-2)
	reqIDs := map[string]struct{}{}
	for i, line := range tableLines[2:] {
		cells := coverageSplitTableRow(line)
		if len(cells) != len(header) {
			return coverageMapping{}, fmt.Errorf("coverage mapping row %d has %d columns, want %d", i+1, len(cells), len(header))
		}
		for reqID := range coverageExtractREQIDs(cells[2]) {
			reqIDs[reqID] = struct{}{}
		}
		rows = append(rows, coverageMappingRow{UseCase: cells[0], Tier: cells[1]})
	}
	return coverageMapping{
		Rows:      rows,
		ReqIDs:    reqIDs,
		TableText: strings.Join(tableLines[2:], "\n"),
	}, nil
}

func coverageSplitTableRow(line string) []string {
	trimmed := strings.TrimSpace(line)
	trimmed = strings.TrimPrefix(trimmed, "|")
	trimmed = strings.TrimSuffix(trimmed, "|")
	parts := strings.Split(trimmed, "|")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

func coverageExtractREQIDs(text string) map[string]struct{} {
	matches := coverageREQPattern.FindAllString(text, -1)
	ids := make(map[string]struct{}, len(matches))
	for _, match := range matches {
		ids[match] = struct{}{}
	}
	return ids
}

func coverageMappingTierLabels(raw string) ([]string, error) {
	match := coverageTierPattern.FindStringSubmatch(strings.TrimSpace(raw))
	if match == nil {
		return nil, fmt.Errorf("unknown test tier %q", raw)
	}
	start := int(match[1][0] - '0')
	end := start
	if match[2] != "" {
		end = int(match[2][0] - '0')
	}
	if start > end {
		return nil, fmt.Errorf("test tier range %q is descending", raw)
	}
	labels := make([]string, 0, end-start+1)
	for tier := start; tier <= end; tier++ {
		labels = append(labels, fmt.Sprintf("L%d", tier))
	}
	return labels, nil
}

func coveragePackageTier(useCase, pkg string) (string, bool) {
	if tier, ok := coverageSuitePackageTiers[pkg]; ok {
		return tier, true
	}
	tier, ok := coverageCatalogPackageExceptions[useCase][pkg]
	return tier, ok
}

func coverageDocumentViolations(mapping coverageMapping, featureDocs, journeyDocs map[string]string) []string {
	var violations []string
	expectedReqs := map[string]struct{}{}
	for _, name := range coverageSortedKeys(featureDocs) {
		for reqID := range coverageExtractREQIDs(featureDocs[name]) {
			expectedReqs[reqID] = struct{}{}
		}
	}
	if len(expectedReqs) != coveragePRDReqCount {
		violations = append(violations, fmt.Sprintf("PRD features define %d REQ ids, want %d", len(expectedReqs), coveragePRDReqCount))
	}
	var missing []string
	for reqID := range expectedReqs {
		if _, ok := mapping.ReqIDs[reqID]; !ok {
			missing = append(missing, reqID)
		}
	}
	sort.Strings(missing)
	for _, reqID := range missing {
		violations = append(violations, fmt.Sprintf("REQ %s missing from coverage mapping", reqID))
	}
	var unknown []string
	for reqID := range mapping.ReqIDs {
		if _, ok := expectedReqs[reqID]; !ok {
			unknown = append(unknown, reqID)
		}
	}
	sort.Strings(unknown)
	for _, reqID := range unknown {
		violations = append(violations, fmt.Sprintf("REQ %s in coverage mapping is not defined by PRD features", reqID))
	}
	if len(mapping.Rows) != coverageMappingRowCount {
		violations = append(violations, fmt.Sprintf("coverage mapping has %d rows, want %d", len(mapping.Rows), coverageMappingRowCount))
	}
	seenRows := map[string]bool{}
	for _, row := range mapping.Rows {
		if seenRows[row.UseCase] {
			violations = append(violations, fmt.Sprintf("duplicate coverage mapping row %q", row.UseCase))
		}
		seenRows[row.UseCase] = true
		if _, err := coverageMappingTierLabels(row.Tier); err != nil {
			violations = append(violations, fmt.Sprintf("coverage mapping row %q has invalid test tier %q", row.UseCase, row.Tier))
		}
	}
	if _, ok := journeyDocs[coverageRequiredJourney]; !ok {
		violations = append(violations, fmt.Sprintf("PRD journey %s is missing", coverageRequiredJourney))
	}
	if len(journeyDocs) == 0 {
		violations = append(violations, "no PRD journey documents found")
	}
	for _, name := range coverageSortedKeys(journeyDocs) {
		journey := strings.TrimSuffix(name, filepath.Ext(name))
		if !strings.Contains(mapping.TableText, journey) {
			violations = append(violations, fmt.Sprintf("journey %s missing from coverage mapping", name))
		}
	}
	return violations
}

func coverageCatalogViolations(mapping coverageMapping, catalog []coverageCatalogEntry, lookup coverageTestLookup) ([]string, error) {
	var violations []string
	mappingRows := make(map[string]bool, len(mapping.Rows))
	rowTiers := make(map[string]map[string]bool, len(mapping.Rows))
	rowTierText := make(map[string]string, len(mapping.Rows))
	for _, row := range mapping.Rows {
		mappingRows[row.UseCase] = true
		rowTierText[row.UseCase] = row.Tier
		labels, err := coverageMappingTierLabels(row.Tier)
		if err != nil {
			continue
		}
		allowed := make(map[string]bool, len(labels))
		for _, label := range labels {
			allowed[label] = true
		}
		rowTiers[row.UseCase] = allowed
	}
	seenCatalog := map[string]bool{}
	for _, entry := range catalog {
		if seenCatalog[entry.UseCase] {
			violations = append(violations, fmt.Sprintf("duplicate coverage catalog entry for row %q", entry.UseCase))
			continue
		}
		seenCatalog[entry.UseCase] = true
		if !mappingRows[entry.UseCase] {
			violations = append(violations, fmt.Sprintf("coverage catalog references unknown mapping row %q", entry.UseCase))
		}
		if len(entry.Tests) == 0 {
			violations = append(violations, fmt.Sprintf("coverage catalog entry %q has no test functions", entry.UseCase))
			continue
		}
		allowedTiers, hasTier := rowTiers[entry.UseCase]
		for _, ref := range entry.Tests {
			if ref.Package == "" || ref.Test == "" {
				violations = append(violations, fmt.Sprintf("coverage catalog entry %q has incomplete test reference", entry.UseCase))
				continue
			}
			if hasTier {
				pkgTier, ok := coveragePackageTier(entry.UseCase, ref.Package)
				switch {
				case !ok:
					violations = append(violations, fmt.Sprintf("coverage catalog entry %q test %s.%s uses package %s without a tier mapping exception", entry.UseCase, ref.Package, ref.Test, ref.Package))
				case !allowedTiers[pkgTier]:
					violations = append(violations, fmt.Sprintf("coverage catalog entry %q test %s.%s package %s is tier %s, but mapping row tier is %q", entry.UseCase, ref.Package, ref.Test, ref.Package, pkgTier, rowTierText[entry.UseCase]))
				}
			}
			if lookup == nil {
				violations = append(violations, fmt.Sprintf("coverage catalog entry %q has no test lookup", entry.UseCase))
				continue
			}
			exists, err := lookup(ref.Package, ref.Test)
			if err != nil {
				return nil, fmt.Errorf("look up %s.%s: %w", ref.Package, ref.Test, err)
			}
			if !exists {
				violations = append(violations, fmt.Sprintf("coverage catalog entry %q points to missing test %s.%s", entry.UseCase, ref.Package, ref.Test))
			}
		}
	}
	for _, row := range mapping.Rows {
		if !seenCatalog[row.UseCase] {
			violations = append(violations, fmt.Sprintf("coverage mapping row %q has no catalog entry", row.UseCase))
		}
	}
	return violations, nil
}

func coveragePackageTestFunctions(dir string) (map[string]bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read package directory %s: %w", dir, err)
	}
	fset := token.NewFileSet()
	functions := map[string]bool{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		filePath := filepath.Join(dir, entry.Name())
		file, err := parser.ParseFile(fset, filePath, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, fmt.Errorf("parse test file %s: %w", filePath, err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Name == nil {
				continue
			}
			name := fn.Name.Name
			if name == "TestMain" || !strings.HasPrefix(name, "Test") {
				continue
			}
			functions[name] = true
		}
	}
	return functions, nil
}

func coverageLookupFromRoot(root string) coverageTestLookup {
	cache := map[string]map[string]bool{}
	return func(pkg, test string) (bool, error) {
		functions, ok := cache[pkg]
		if !ok {
			dir := filepath.Join(root, filepath.FromSlash(pkg))
			parsed, err := coveragePackageTestFunctions(dir)
			if err != nil {
				return false, err
			}
			cache[pkg] = parsed
			functions = parsed
		}
		return functions[test], nil
	}
}

func coverageLoadDocs(root string) (string, map[string]string, map[string]string, error) {
	designPath := filepath.Join(root, "docs", "design", "modules", "design-testing.md")
	designData, err := os.ReadFile(designPath)
	if err != nil {
		return "", nil, nil, fmt.Errorf("read %s: %w", designPath, err)
	}
	featurePaths, err := filepath.Glob(filepath.Join(root, "docs", "prd", "features", "*.md"))
	if err != nil {
		return "", nil, nil, err
	}
	if len(featurePaths) == 0 {
		return "", nil, nil, fmt.Errorf("no PRD feature documents found under docs/prd/features")
	}
	featureDocs := make(map[string]string, len(featurePaths))
	for _, featurePath := range featurePaths {
		data, err := os.ReadFile(featurePath)
		if err != nil {
			return "", nil, nil, fmt.Errorf("read %s: %w", featurePath, err)
		}
		featureDocs[filepath.Base(featurePath)] = string(data)
	}
	journeyPaths, err := filepath.Glob(filepath.Join(root, "docs", "prd", "journeys", "*.md"))
	if err != nil {
		return "", nil, nil, err
	}
	if len(journeyPaths) == 0 {
		return "", nil, nil, fmt.Errorf("no PRD journey documents found under docs/prd/journeys")
	}
	journeyDocs := make(map[string]string, len(journeyPaths))
	for _, journeyPath := range journeyPaths {
		data, err := os.ReadFile(journeyPath)
		if err != nil {
			return "", nil, nil, fmt.Errorf("read %s: %w", journeyPath, err)
		}
		journeyDocs[filepath.Base(journeyPath)] = string(data)
	}
	return string(designData), featureDocs, journeyDocs, nil
}

func coverageDocPaths(root string) ([]string, error) {
	designPath := filepath.Join(root, "docs", "design", "modules", "design-testing.md")
	featurePaths, err := filepath.Glob(filepath.Join(root, "docs", "prd", "features", "*.md"))
	if err != nil {
		return nil, err
	}
	journeyPaths, err := filepath.Glob(filepath.Join(root, "docs", "prd", "journeys", "*.md"))
	if err != nil {
		return nil, err
	}
	paths := append([]string{designPath}, featurePaths...)
	paths = append(paths, journeyPaths...)
	sort.Strings(paths)
	return paths, nil
}

func coverageSortedKeys(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func coverageHasViolationContaining(violations []string, want string) bool {
	for _, violation := range violations {
		if strings.Contains(violation, want) {
			return true
		}
	}
	return false
}
