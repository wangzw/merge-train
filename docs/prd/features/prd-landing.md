# 落地与断枝

## 问题陈述

检查通过的合并段必须按接收顺序、快进地进入 target。target 自身的检查失败时，系统必须暂停普通工作并提供修复路径。

## 范围

- 按顺序快进落地。
- 前序落地与作废对后续合并段的影响。
- 绕过火车直接修改 target 时的处理。
- 断枝的进入、修复与退出。

### 范围之外

- 回滚已经落地的内容；它作为新的紧急修复提交处理。
- 分支保护与仓库权限的配置。
- target 分支的创建与删除。

## 参与者

- 项目维护者：处理落地权限与断枝修复。
- 工程师会话：提交紧急修复。
- GitHub Actions：执行 target 与合并段的检查。

## 功能需求

### REQ-landing-001

检查通过的合并段必须按接收顺序落地。

- **验收**：只有前序未作废合并段全部落地后，当前合并段才落地；落地后 target 末端等于该合并段的末端。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`

### REQ-landing-002

前序合并段未落地时，当前合并段不得落地。

- **验收**：前序未落地时，当前合并段保持等待，target 不变。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`

### REQ-landing-003

前序合并段作废时，后续未落地合并段必须一并作废。

- **验收**：前序段作废后，依赖它的后续段全部作废，落点回退。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/cancel_cascade_test.go` `TestCancelCascade`

### REQ-landing-004

落地必须是快进，不得覆盖 target 上已有的新提交。

- **验收**：target 在合并段基于的落点之后有新提交时，系统拒绝落地，target 保持不变。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/non_fast_forward_test.go` `TestNonFastForwardLandingConflictReconciles`

### REQ-landing-005

target 发生绕过火车的直接修改时，系统必须作废所有未落地合并段并采用新的 target 末端作为落点。

- **验收**：检测到外部修改后，所有未落地段作废，新落点等于 target 当前末端，事件记录旧末端与新末端。系统自己的落地不得判为外部修改，包括结果一度未知的落地。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/external_change_test.go` `TestExternalChangeVoidsOpenSegments`、`internal/testkit/suites/l2/unknown_landing_test.go` `TestUnknownLandingEndToEnd`

### REQ-landing-006

target 自身的检查失败时，系统必须进入断枝并暂停普通提交与普通检查。

- **验收**：target 检查失败后，普通合并段不再接收，也不启动新检查；断枝状态可查询。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/unrelated_workflow_test.go` `TestUnrelatedWorkflow`、`internal/testkit/suites/l3/urgent_breakage_test.go` `TestUrgentInsertionAndBreakageLifecycle`

### REQ-landing-007

断枝期间，紧急合并段仍必须能够提交和检查。

- **验收**：断枝期间提交紧急合并段，系统接收它并进入检查；系统拒绝普通提交。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/urgent_breakage_test.go` `TestUrgentInsertionAndBreakageLifecycle`

### REQ-landing-008

修复落地且 target 检查重新通过后，系统必须退出断枝并恢复普通提交。

- **验收**：修复落地后 target 检查恢复通过，断枝关闭，普通提交重新可用。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/urgent_breakage_test.go` `TestUrgentInsertionAndBreakageLifecycle`

### REQ-landing-009

落地后系统必须通知调用方，并提供落地提交范围。

- **验收**：调用方能读到落地合并段、落地提交范围与落地时间。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`

### REQ-landing-010

落地后系统必须清理该合并段的检查请求与临时分支。

- **验收**：落地后检查请求关闭，临时分支删除；target 上的提交不受影响。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`
