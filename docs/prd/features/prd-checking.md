# 检查与失败动作

## 问题陈述

合并段必须由项目 CI 检查。检查失败后，工程师需要根据失败证据选择重跑、接受或作废；系统不判断失败原因。

## 范围

- 为合并段触发项目 CI。
- 按项目声明的 required checks 判定检查结果。
- 检查失败后的重跑、接受与取消。
- 失败超时处理。

### 范围之外

- CI 的构建、测试与 runner 管理。
- 失败原因的分类与间歇测试的识别。
- issue 的创建与状态管理。

## 参与者

- 工程师会话：读取失败证据，选择重试、接受或取消。
- GitHub Actions：执行项目 CI。
- 项目维护者：维护项目 CI 与 required checks。

## 功能需求

### REQ-checking-001

系统必须为每个接收的合并段触发项目 CI 检查。

- **验收**：每个开始检查的合并段都有一个对应的检查请求，该请求在合并段接收后、获得资源准入时创建；资源不足、暂停或断枝等待中的已接收合并段可以没有检查请求。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`

### REQ-checking-002

系统必须使用项目声明的 required checks 判定合并段是否通过，不得维护自己的检查清单。

- **验收**：分支保护或 ruleset 声明 required checks 时，只有这些检查参与判定；没有保护规则时，检查请求上的全部检查都算必须通过。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`、`internal/testkit/suites/l3/unrelated_workflow_test.go` `TestUnrelatedWorkflow`、`internal/testkit/suites/l1/checks_sources_test.go` `TestChecksSourcesUnionAndSingleSources`、`internal/testkit/suites/l1/checks_sources_test.go` `TestChecksBindingAndCommitStatusIdentity`、`internal/testkit/suites/l1/checks_sources_test.go` `TestChecksQueryFilterUsesLatest`、`internal/testkit/suites/l1/checks_sources_test.go` `TestChecksSourcesPlanUnavailableProtection`

### REQ-checking-003

检查尚未全部完成时，系统不得把合并段判定为通过或失败。

- **验收**：仍有 required check 未完成时，合并段保持检查中，不进入通过或失败。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`、`internal/testkit/suites/l1/checks_sources_test.go` `TestChecksSourcesUnionAndSingleSources`、`internal/testkit/suites/l1/checks_sources_test.go` `TestChecksBindingAndCommitStatusIdentity`、`internal/testkit/suites/l1/checks_sources_test.go` `TestChecksQueryFilterUsesLatest`、`internal/testkit/suites/l1/checks_sources_test.go` `TestChecksSourcesPlanUnavailableProtection`

### REQ-checking-004

全部 required check 完成后，任一 required check 失败时，合并段必须停在失败状态，等待调用方选择动作。

- **验收**：失败后合并段不再自动通过或落地，直到调用方选择重试、接受或取消，或超过配置时限按失败超时规则自动作废。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/retry_failure_test.go` `TestRetryFailure`

### REQ-checking-005

合并段停在失败状态时，系统必须提供失败 job、测试、结论、日志链接与相对落点的变更文件。

- **验收**：调用方查询失败合并段时能读到上述证据，足以判断失败是否与变更相关。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/retry_failure_test.go` `TestRetryFailure`、`internal/testkit/suites/l3/unrelated_workflow_test.go` `TestUnrelatedWorkflow`、`internal/testkit/suites/l1/failure_evidence_test.go` `TestFailureEvidenceLogFormats`、`internal/testkit/suites/l1/failure_evidence_test.go` `TestFailureEvidenceTailTruncatesToOneMiB`、`internal/testkit/suites/l1/failure_evidence_test.go` `TestFailureEvidenceDedupAndLimit`、`internal/testkit/suites/l1/failure_evidence_test.go` `TestFailureEvidenceDiffFilesCappedInEvent`、`internal/testkit/suites/l1/failure_evidence_test.go` `TestFailureEvidenceNoMatchPreservesMetadata`

### REQ-checking-006

调用方必须能重跑失败合并段中的失败 job。

- **验收**：重跑后失败的 job 重新执行，合并段回到检查中；重跑只覆盖失败的 job，不重跑整轮。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/retry_failure_test.go` `TestRetryFailure`、`internal/testkit/suites/l3/unrelated_workflow_test.go` `TestUnrelatedWorkflow`、`internal/testkit/suites/l3/branch_invariants_test.go` `TestBranchInvariants`

### REQ-checking-007

调用方必须能接受失败，让合并段继续走向落地。

- **验收**：接受后合并段进入通过状态并等待前序落地；系统记录接受理由。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/accept_failure_test.go` `TestAcceptFailure`

### REQ-checking-008

调用方必须能取消失败合并段。

- **验收**：取消后失败合并段与所有后续未落地段作废，下一基点回退。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/cancel_cascade_test.go` `TestCancelCascade`、`internal/testkit/suites/l3/branch_invariants_test.go` `TestBranchInvariants`

### REQ-checking-009

失败合并段超过配置的时限没有动作时，系统必须作废该合并段与所有后续未落地合并段。

- **验收**：超过时限后，该段与后续段都作废，下一基点回退；事件记录超时作废。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/failure_timeout_test.go` `TestFailureTimeout`

### REQ-checking-010

重跑后再次失败时，合并段必须重新停在失败状态，并提供更新后的证据。

- **验收**：第二次失败后合并段仍为失败，证据包含新的检查结果与尝试次数。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/retry_failure_test.go` `TestRetryFailure`
