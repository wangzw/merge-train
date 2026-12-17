# 运行与部署

## 问题陈述

服务必须在工程师会话之外持续运行，项目数据必须留在项目内，并且只在本机暴露。服务需要访问 GitHub CI，但调用方不应持有 GitHub 凭据。

## 范围

- 每项目一个本机服务进程。
- 项目内的状态、锁、日志与临时文件。
- 配置加载与重新读取。
- GitHub 访问与崩溃恢复。

### 范围之外

- 多租户与公网部署。
- 模型推理与自动决策。
- GitHub 账号、仓库权限与分支保护的配置。

## 参与者

- 项目维护者：启动、停止与配置服务。
- 工程师会话：通过 MCP 或 HTTP 调用服务。
- GitHub：提供检查状态、runner 状态与仓库操作。

## 功能需求

### REQ-operations-001

每个项目必须由一个本机常驻进程服务。

- **验收**：服务在一个项目上启动后，工程师会话关闭不影响它继续推进和落地。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/isolation_test.go` `TestIsolationDaemonPersistence`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationSingleInstanceLock`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationLoopbackAndRuntimeFiles`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationNoGitHubCredentials`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleVersion`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupTemplateAndPorts`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupIdempotent`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupSelectiveFlagsAndForce`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMCPConfig`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMigrateBackupAndFailure`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsMatrix`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsBoundaryValuesAccepted`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsSetupCategories`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonManagedConfig`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonLockHeld`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonGracefulShutdown`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonSecondSignal`

### REQ-operations-002

同一项目不得同时运行两个服务实例。

- **验收**：系统拒绝第二个实例启动，第一个实例继续服务。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/isolation_test.go` `TestIsolationDaemonPersistence`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationSingleInstanceLock`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationLoopbackAndRuntimeFiles`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationNoGitHubCredentials`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleVersion`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupTemplateAndPorts`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupIdempotent`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupSelectiveFlagsAndForce`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMCPConfig`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMigrateBackupAndFailure`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsMatrix`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsBoundaryValuesAccepted`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsSetupCategories`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonManagedConfig`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonLockHeld`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonGracefulShutdown`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonSecondSignal`

### REQ-operations-003

项目状态、锁、日志与临时文件必须留在项目目录内。

- **验收**：删除或搬迁项目目录时，项目的全部运行数据随之移动；全局目录不含该项目的运行文件。项目根的 `.mcp.json` 与用户目录的 launchd plist/systemd unit 属于集成配置，不随目录移动；搬迁后重新运行 setup 生成新托管配置并移除旧项。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/isolation_test.go` `TestIsolationDaemonPersistence`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationSingleInstanceLock`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationLoopbackAndRuntimeFiles`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationNoGitHubCredentials`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleVersion`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupTemplateAndPorts`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupIdempotent`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupSelectiveFlagsAndForce`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMCPConfig`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMigrateBackupAndFailure`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsMatrix`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsBoundaryValuesAccepted`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsSetupCategories`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonManagedConfig`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonLockHeld`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonGracefulShutdown`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonSecondSignal`

### REQ-operations-004

调用方必须能通过 HTTP 接口、MCP 工具与 MCP events 事件订阅入口访问系统能力。

- **验收**：普通能力通过 HTTP 与 MCP 工具两种入口调用结果一致；事件订阅入口提供 `events/list` 与 `events/stream`，事件模型与 `train.events` 一致。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/contract_manifest_test.go` `TestContractManifestMatchesToolsList`、`internal/testkit/suites/l2/contract_manifest_test.go` `TestContractManifestOpenAPIMergesObserveFragment`、`internal/testkit/suites/l2/contract_manifest_test.go` `TestContractManifestEventsList`、`internal/testkit/suites/l2/entry_equivalence_test.go` `TestEntryEquivalenceOperationsMatch`、`internal/testkit/suites/l2/entry_equivalence_test.go` `TestEntryEquivalenceProblemDocuments`、`internal/testkit/suites/l2/entry_equivalence_test.go` `TestEntryEquivalenceWatchStream`、`internal/testkit/suites/l2/entry_equivalence_test.go` `TestEntryEquivalenceEmptyResultsAcrossSubscriptions`

### REQ-operations-005

服务必须在启动时读取当前项目配置；修改后的配置在下一次启动时生效。

- **验收**：修改允许的 target 或资源设置并重启服务后，新的设置生效；重启前保持旧配置。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/config_reload_test.go` `TestConfigReload`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleVersion`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupTemplateAndPorts`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupIdempotent`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupSelectiveFlagsAndForce`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMCPConfig`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMigrateBackupAndFailure`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsMatrix`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsBoundaryValuesAccepted`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsSetupCategories`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonManagedConfig`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonLockHeld`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonGracefulShutdown`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonSecondSignal`

### REQ-operations-006

服务必须只监听本机回环地址。

- **验收**：从非回环地址无法连接服务端口；本机调用方可以连接。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/isolation_test.go` `TestIsolationDaemonPersistence`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationSingleInstanceLock`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationLoopbackAndRuntimeFiles`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationNoGitHubCredentials`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleVersion`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupTemplateAndPorts`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupIdempotent`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleSetupSelectiveFlagsAndForce`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMCPConfig`、`internal/testkit/suites/l3/host_lifecycle_test.go` `TestHostLifecycleMigrateBackupAndFailure`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsMatrix`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsBoundaryValuesAccepted`、`internal/testkit/suites/l3/host_config_errors_test.go` `TestHostConfigErrorsSetupCategories`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonManagedConfig`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonLockHeld`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonGracefulShutdown`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonSecondSignal`

### REQ-operations-007

服务必须能在崩溃后恢复未完成的检查请求与落地动作。

- **验收**：在检查请求创建或落地过程中终止服务，重启后不重复落地、不丢失已接收合并段。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryLandWalkthrough`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryLandNotApplied`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryCheckRequestCreate`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryLandingCleanupActions`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryCancelRun`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryRerunFailedJobs`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryPreservesAcceptedSegments`、`internal/testkit/suites/l1/db_constraints_test.go` `TestDBConstraintsSchemaMetadata`、`internal/testkit/suites/l1/db_constraints_test.go` `TestDBPartialUniqueAndRuntimeDedup`、`internal/testkit/suites/l1/db_constraints_test.go` `TestDBCascadeCleanupDeletesChildren`、`internal/testkit/suites/l1/db_constraints_test.go` `TestDBEventSequenceSurvivesCleanup`

### REQ-operations-008

服务必须能从 GitHub 读取 required checks、runner 状态，并能重跑失败的 job。

- **验收**：服务能按项目声明判定检查，能发现可用的 self-hosted runner，能重跑失败 job。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l1/github_unreachable_test.go` `TestGitHubUnreachableMatrix`、`internal/testkit/suites/l1/github_faults_test.go` `TestGitHubFaults5xxRetainsAndResumes`、`internal/testkit/suites/l1/github_faults_test.go` `TestGitHubFaults429RateLimitRecoversToFailure`、`internal/testkit/suites/l1/github_faults_test.go` `TestGitHubFaultsTimeoutRetainsAndResumes`、`internal/testkit/suites/l1/github_faults_test.go` `TestGitHubFaultsRequiredChecksRunnersAndRerun`

### REQ-operations-009

调用方不得需要持有 GitHub 凭据。

- **验收**：调用方只使用服务提供的 MCP 或 HTTP 接口；GitHub 凭据只存在于服务进程。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l3/isolation_test.go` `TestIsolationDaemonPersistence`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationSingleInstanceLock`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationLoopbackAndRuntimeFiles`、`internal/testkit/suites/l3/isolation_test.go` `TestIsolationNoGitHubCredentials`

### REQ-operations-010

GitHub 不可达时，系统必须保留已接受状态，并在恢复后继续。

- **验收**：GitHub 不可达期间不丢失已接收合并段；恢复后继续检查、落地或失败处理。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l1/github_faults_test.go` `TestGitHubFaults5xxRetainsAndResumes`、`internal/testkit/suites/l1/github_faults_test.go` `TestGitHubFaults429RateLimitRecoversToFailure`、`internal/testkit/suites/l1/github_faults_test.go` `TestGitHubFaultsTimeoutRetainsAndResumes`、`internal/testkit/suites/l1/github_faults_test.go` `TestGitHubFaultsRequiredChecksRunnersAndRerun`、`internal/testkit/suites/l1/github_unreachable_test.go` `TestGitHubUnreachableMatrix`

### REQ-operations-011

缺少 GitHub 凭据时，服务必须以配置错误退出。

- **验收**：`serve` 在打开端口前以 `config-error` 和退出码 2 失败。
- **状态**：已实现
- **端到端测试**：`internal/host/serve_test.go` `TestServeMissingGitHubToken`、`internal/host/serve_test.go` `TestSetupAndMigrateSucceedWithoutGitHubToken`

### REQ-operations-012

systemd 托管的服务因配置错误退出后，不得被反复重启。

- **验收**：`setup --daemon systemd` 生成的 unit 在退出码 2 时不重启，其他失败（包括进程 panic）照常重启；launchd 托管不受此约束。
- **状态**：已实现
- **端到端测试**：`internal/host/managed_test.go` `TestManagedSystemdGolden`、`internal/host/setup_test.go` `TestSetupDaemonWritesManagedConfigAndPrintsCommands`、`internal/host/managed_test.go` `TestManagedSystemdPanicTerminatesBySIGABRT`、`internal/testkit/suites/l3/host_daemon_test.go` `TestHostDaemonManagedConfig`

### REQ-operations-013

调用方放弃请求时，系统不得在之后执行它，也不得把已执行的操作报告为失败。`train.sync` 是例外：到期或断开时立即应答，正在等锁或登记的 tick 不再执行，已经开始的 tick 继续执行并可能已经写入部分结果，调用方用 `train.status` 确认。

- **验收**：放弃时尚未执行的操作不再执行；已经开始的操作返回真实结果；`train.sync` 按上述例外处理。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/given_up_actions_test.go` `TestAbandonedCancelStillVoidsSegmentWithoutCancellationLog`、`internal/train/given_up_actions_test.go` `TestActorAbandonedQueuedCancelDoesNotVoid`

### REQ-operations-014

GitHub 或 git 变慢时，取消、暂停、恢复、重试与接受必须及时生效。

- **验收**：GitHub 请求延迟或配额用完期间，这些操作不等待 tick、提交与落地的网络操作；取消落地结果未知的合并段时，立即得到没有执行的答复。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/caller_actions_test.go` `TestCallerActionsWhileGitHubIsSlow`

## 数据需求

项目数据包括合并段、检查结果、失败证据、事件、配置与运行日志。这些数据保存在项目目录内，不含 GitHub 凭据。临时 target 的记录在分支删除后保留，但不再参与调度。

## 外部接口需求

- GitHub：读取检查状态、required checks 与 runner 状态，触发或重跑检查，更新 target 与检查请求。
- MCP 客户端与 HTTP 客户端：调用方访问系统能力。
- 本机文件系统：项目目录内的状态、锁、日志与临时文件。

## 约束

- 项目托管在 GitHub，CI 在 GitHub Actions 上执行。
- target 分支必须保持线性历史，不允许合并提交。
- 系统面向单用户本机使用，不面向公网或多租户。
- 仓库能使用 GitHub 平台自带的 merge queue 时，使用平台队列，不使用本系统。

## 假设与依赖

- 项目 CI 在检查请求的 pull request 上运行。
- 工作分支的 rebase 与冲突解决由工程师会话完成。
- required checks 由项目分支保护与 ruleset 声明，取两者并集；两者都没有时，检查请求上的全部检查都算必须通过。
