# 提交与队列

## 问题陈述

多个已验收的工作分支等待落地时，需要按顺序提交，避免重复检查和反复 rebase，并允许紧急修复插入到队列中间。

## 范围

- 已验收工作分支作为合并段的提交。
- 普通提交的落点校验与接收顺序。
- 紧急合并段的插入。
- 合并段的取消。

### 范围之外

- 分支是否已验收；这由工程师会话与项目维护者判断。
- 工作分支的 rebase 与冲突解决。
- 业务优先级与紧急程度的判断。

## 参与者

- 工程师会话：构建并提交合并段，取消尚未落地的合并段。
- 项目维护者：决定允许的 target 与落点。

## 功能需求

### REQ-queue-001

提交者必须能把一个已验收的工作分支作为合并段提交到指定 target。

- **验收**：提交成功返回合并段标识、接收时间与排队位置；服务不会检查未验收的内容。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`

### REQ-queue-002

系统必须按接收顺序排列同一 target 的合并段。

- **验收**：先后提交的两个合并段在快照中的顺序与提交顺序一致，落地也按这个顺序。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`

### REQ-queue-003

普通提交必须声明它所基于的落点；系统必须拒绝基于过期落点的提交，并返回当前落点。

- **验收**：落点前进后提交旧落点，系统拒绝并返回当前落点；调用方可以据此重建并再次提交。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/concurrent_submit_test.go` `TestConcurrentSubmitStaleBaseLinearAndBranchInvariants`

### REQ-queue-004

系统必须拒绝与当前落点没有线性关系的普通提交。

- **验收**：提交的提交历史不是当前落点的后代，或路径上包含合并提交时，系统拒绝。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/concurrent_submit_test.go` `TestConcurrentSubmitStaleBaseLinearAndBranchInvariants`、`internal/testkit/suites/l3/branch_invariants_test.go` `TestBranchInvariants`

### REQ-queue-005

提交者必须能取消一个尚未落地的合并段。

- **验收**：取消成功后，该合并段不再出现在未落地列表中，也不会落地。该段的落地可能已经发出而结果未知时，系统拒绝取消并说明原因；结果确定后，该段要么已落地，要么可以取消。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/cancel_cascade_test.go` `TestCancelCascade`、`internal/testkit/suites/l2/unknown_landing_test.go` `TestUnknownLandingEndToEnd`

### REQ-queue-006

取消一个合并段必须同时取消它之后的所有未落地合并段，并把落点回退到前一个未落地合并段的末端。

- **验收**：取消中间合并段后，该段与所有后续段都作废；新落点等于前一个未落地段的末端，前面没有未落地段时等于 target 当前末端。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/cancel_cascade_test.go` `TestCancelCascade`

### REQ-queue-007

提交者必须能插入一个紧急合并段，并指定它插在 target 当前末端或某个未落地合并段的末端之后。

- **验收**：提交紧急合并段后，它排在指定插入点之后；插入点之后的原未落地段全部作废。其中有落地结果未知的段时，系统拒绝提交并给出该段的标识。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/urgent_breakage_test.go` `TestUrgentInsertionAndBreakageLifecycle`、`internal/testkit/suites/l2/unknown_landing_test.go` `TestUnknownLandingEndToEnd`

### REQ-queue-008

系统必须拒绝插入点不在 target 当前末端或未落地合并段末端的紧急提交。

- **验收**：使用其他提交作为插入点时，系统拒绝并返回可用的插入点。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/urgent_breakage_test.go` `TestUrgentInsertionAndBreakageLifecycle`

### REQ-queue-009

同一分支已有不同内容的未落地合并段时，系统必须拒绝新的提交，直到旧合并段取消或落地。

- **验收**：同一分支以新内容再次提交时，系统拒绝；旧合并段取消或落地后，可以再次提交。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/concurrent_submit_test.go` `TestConcurrentSubmitStaleBaseLinearAndBranchInvariants`、`internal/testkit/suites/l3/branch_invariants_test.go` `TestBranchInvariants`

### REQ-queue-010

系统必须记录每个合并段的提交者与调用方提供的关联标识，并在快照与事件中回带。

- **验收**：合并段快照始终带提交者与关联标识；`segment_accepted` 事件带这两项，其余段级事件带 `segment_id` 与 `target` 供关联；服务不解释关联标识的含义。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`
