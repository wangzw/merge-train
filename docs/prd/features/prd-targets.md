# target 管理

## 问题陈述

target 通常是默认分支，但集成分支会临时出现、用完即删。项目需要在不改配置的情况下纳入临时 target，同时限制可以写哪些分支。

## 范围

- 默认 target 与允许的 target 模式。
- 临时 target 的自动纳入与记录保留。
- target 的暂停与恢复。

### 范围之外

- 分支保护与仓库权限的配置。
- target 分支的创建与删除。
- 业务优先级。

## 参与者

- 项目维护者：声明允许的 target，暂停或恢复 target。
- 工程师会话：向 target 提交合并段。

## 功能需求

### REQ-targets-001

项目必须声明一个默认 target，用于服务启动时建立初始 target 记录与配置默认值；默认 target 必须匹配允许的模式。

- **验收**：缺少默认 target 或默认 target 不匹配允许模式时系统拒绝启动；默认 target 的远端分支不存在时服务仍可启动，但对该 target 的查询、提交或订阅返回不存在；所有 operation 显式携带 target。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsDefaultTargetValidation`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsAutoRegistrationAndSource`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsRejectDisallowed`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsMaxTargets`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsBranchRemovalLifecycle`

### REQ-targets-002

项目必须声明允许作为 target 的分支模式。

- **验收**：系统不能接收、查询或落地不在允许模式内的 target。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsDefaultTargetValidation`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsAutoRegistrationAndSource`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsRejectDisallowed`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsMaxTargets`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsBranchRemovalLifecycle`

### REQ-targets-003

匹配允许模式且远端存在的 target 必须能在第一次查询、提交或事件订阅时自动纳入，不需要修改配置。

- **验收**：新建一个匹配模式的集成分支后，第一次查询、提交或事件订阅即可使用该 target，配置文件不变；首次订阅由 Guard 重放 `train.status` 自动注册 target。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsDefaultTargetValidation`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsAutoRegistrationAndSource`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsRejectDisallowed`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsMaxTargets`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsBranchRemovalLifecycle`

### REQ-targets-004

系统必须拒绝不匹配允许模式的 target，并返回该 target 与允许的模式。

- **验收**：使用不匹配的 target 时，调用方收到拒绝和上述信息，系统状态不变。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsDefaultTargetValidation`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsAutoRegistrationAndSource`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsRejectDisallowed`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsMaxTargets`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsBranchRemovalLifecycle`

### REQ-targets-005

target 记录必须在临时分支删除后保留。

- **验收**：临时分支删除后，target 记录仍在，不再参与调度，已建立的事件订阅在读出 `target_missing` 后结束，未落地合并段作废并释放资源，再次查询或提交返回不存在；分支重新出现后，第一次查询、提交或订阅重新纳入。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsDefaultTargetValidation`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsAutoRegistrationAndSource`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsRejectDisallowed`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsMaxTargets`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsBranchRemovalLifecycle`

### REQ-targets-006

项目维护者必须能暂停一个 target 的接收与调度。

- **验收**：暂停后系统不再接收任何新合并段（含 urgent），不启动新检查，也不落地已通过合并段；已在检查的合并段继续完成并记录结果；暂停状态可查询。暂停之前已经发出的落地可能仍然成功，暂停应答给出该合并段的标识。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumePauseIntakeSchedulingAndLanding`、`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumeKeepsBreakage`、`internal/testkit/suites/l2/unknown_landing_test.go` `TestUnknownLandingEndToEnd`

### REQ-targets-007

项目维护者必须能恢复一个暂停的 target。

- **验收**：恢复后普通合并段重新可以接收、调度与落地；恢复状态可查询，仍处于断枝时恢复应答标明断枝状态。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumePauseIntakeSchedulingAndLanding`、`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumeKeepsBreakage`

### REQ-targets-008

暂停不得中断已经在跑的检查。

- **验收**：暂停时正在跑的检查继续到结束；系统仍记录它们的结果。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumePauseIntakeSchedulingAndLanding`、`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumeKeepsBreakage`

### REQ-targets-009

恢复不得自动解除断枝。

- **验收**：target 处于断枝时，恢复操作只解除手动暂停；断枝仍保持，直到 target 检查重新通过。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumePauseIntakeSchedulingAndLanding`、`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumeKeepsBreakage`
