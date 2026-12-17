# 观测与报告

## 问题陈述

调用方需要知道 target 当前状态、每个合并段为什么没有推进、发生了什么变化，以及过去一段时间的落地与失败情况。

## 范围

- target 快照与单段阻塞原因。
- 增量事件。
- 已结束合并段的历史与指标。
- 生效配置与 target 来源。

### 范围之外

- dashboard 的视觉设计。
- 指标后端与告警系统。

## 参与者

- 工程师会话：读取状态、事件与失败证据。
- 项目维护者：查看配置、历史与断枝。
- 观测者：通过 dashboard 或命令行读取状态与报告。

## 功能需求

### REQ-observability-001

调用方必须能查询 target 的当前末端、下一落点、未落地合并段、可用资源、断枝与暂停状态。

- **验收**：一次查询返回上述全部内容，且与最近一次检查结果一致。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityBlockedByPriority`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsLongPoll`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsPageBudget`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsWithoutPush`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityReportHistory`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityConfigSourcesAndCredentials`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilitySyncReturnsCursor`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityResponsesExcludeToken`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveTrainsAndTrainContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveChangesContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveReportContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveReportFailures`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsTextFormatFilteringAndEscaping`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsDisabledAndAllFailures`、`internal/testkit/suites/l2/observe_otel_test.go` `TestObserveOTelCallbacksAndSyncHistograms`

### REQ-observability-002

调用方必须能查询每个未落地合并段没有推进的原因。

- **验收**：每个未落地段都带一个阻塞原因和对应数值或关联标识，例如资源不足、前序未落地、失败待动作、断枝、暂停。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityBlockedByPriority`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsLongPoll`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsPageBudget`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsWithoutPush`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityReportHistory`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityConfigSourcesAndCredentials`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilitySyncReturnsCursor`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityResponsesExcludeToken`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveTrainsAndTrainContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveChangesContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveReportContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveReportFailures`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsTextFormatFilteringAndEscaping`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsDisabledAndAllFailures`、`internal/testkit/suites/l2/observe_otel_test.go` `TestObserveOTelCallbacksAndSyncHistograms`

### REQ-observability-003

调用方必须能读取自某个位置之后的增量事件，并在订阅连接上从已知位置重连。

- **验收**：在事件保留期内，使用上次返回的位置继续读取，不重复也不遗漏其后的变化；没有新变化时返回空结果；该位置之后有事件已被清理时返回 `cursor-expired` 与可用位置。订阅重连保存最后游标：位置在 `[cleaned_event_id, last_cursor]` 内才视为已知；未知、过期或超前的位置返回 `Truncated` 与续读位置，被过滤的事件也推进已检查位置；`train.events` 的按位置读取行为不变。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityBlockedByPriority`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsLongPoll`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsPageBudget`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsWithoutPush`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityReportHistory`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityConfigSourcesAndCredentials`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilitySyncReturnsCursor`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityResponsesExcludeToken`、`internal/testkit/suites/l2/retention_test.go` `TestRetention`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveChangesContract`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsCursorReplayAndReconnect`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsMaxAgeTruncated`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsUnknownAndAheadCursor`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamReconnectMissedOnce`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamRestartKeepsCursor`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamCursorExpiredAndCleanedPosition`

### REQ-observability-004

事件必须覆盖合并段接收、检查开始与结束、失败、重试、接受、作废、落地、target 暂停、恢复、断枝开关与外部改动。

- **验收**：上述每一类变化都产生一个可读事件，事件带 target 与相关合并段的定位信息。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityBlockedByPriority`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsLongPoll`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsPageBudget`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsWithoutPush`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityReportHistory`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityConfigSourcesAndCredentials`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilitySyncReturnsCursor`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityResponsesExcludeToken`、`internal/testkit/suites/l3/report_performance_test.go` `TestReportPerformance`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsOpenActiveAndLiveEvent`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsArgumentFilters`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsTargetRemoved`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsHTTPWatchRemains`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamActiveAndEventCursor`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamProtocolHeadersAndRefusals`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamRegistrationAtomic`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamConcurrentSubmitArrivesOnce`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamAutoRegisterDeletionAndIsolation`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamCloseCancel`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestHTTPWatchCloseCancelWriteFailure`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamWriteFailureUnregisters`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamStopDrainWithinFiveSeconds`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamMetricsExcludeSubscription`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamIdleWakesOnSubmitCancelLand`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamSegmentFilter`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamSlowConsumer`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPWatchWriteFailureUnregistersWatcher`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPWatchMetricsExcludeWatch`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamReconnectMissedOnce`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPReconnectOverflowTailLoss`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamTrimmedEventAndEventsPages`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamCursorExpiredAndCleanedPosition`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamRestartKeepsCursor`

### REQ-observability-005

调用方必须能查询已结束合并段的历史与指标。

- **验收**：报告包含落地范围（每项带 `base` 与 `head`）、作废与取消原因、检查运行次数与时长、首轮通过率、提交到落地的耗时和断枝历史，每个落地与作废条目都带提交时的 `tag`；还包含重试操作次数、urgent 插入次数、检查运行与 required check 耗时分布、检查等待、落地等待、失败等待、合并段总耗时与断枝时长。检查运行的次数与时长包括合并段判定之后才结束的运行，不包括服务自己停掉的运行。`duration_seconds = landed_at - accepted_at`；`first_pass` 的分母为已落地合并段数，分子为首次检查运行即通过且未 retry 或 accept 的已落地段数，报告同时返回分子与分母。CI 优化明细随报告的 MCP 工具返回。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityBlockedByPriority`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsLongPoll`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsPageBudget`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsWithoutPush`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityReportHistory`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityConfigSourcesAndCredentials`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilitySyncReturnsCursor`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityResponsesExcludeToken`、`internal/testkit/suites/l3/report_performance_test.go` `TestReportPerformance`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveTrainsAndTrainContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveChangesContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveReportContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveReportFailures`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsTextFormatFilteringAndEscaping`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsDisabledAndAllFailures`、`internal/testkit/suites/l2/observe_otel_test.go` `TestObserveOTelCallbacksAndSyncHistograms`、`internal/testkit/suites/l2/run_after_decision_test.go` `TestRunEndingAfterDecision`、`internal/testkit/suites/l2/run_after_void_test.go` `TestRunAppearingAfterVoid`

### REQ-observability-006

调用方必须能查询生效配置与每个 target 的来源。

- **验收**：查询结果区分配置声明的 target 与自动纳入的 target，但不返回 GitHub 凭据。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityBlockedByPriority`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsLongPoll`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsPageBudget`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsWithoutPush`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityReportHistory`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityConfigSourcesAndCredentials`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilitySyncReturnsCursor`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityResponsesExcludeToken`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveTrainsAndTrainContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveChangesContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveReportContract`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveReportFailures`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsTextFormatFilteringAndEscaping`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsDisabledAndAllFailures`、`internal/testkit/suites/l2/observe_otel_test.go` `TestObserveOTelCallbacksAndSyncHistograms`

### REQ-observability-007

调用方必须能手动触发一次对账。

- **验收**：触发后系统重新读取 GitHub 与远端分支状态，并返回这次对账后的最新事件位置。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityBlockedByPriority`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsLongPoll`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsPageBudget`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsWithoutPush`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityReportHistory`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityConfigSourcesAndCredentials`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilitySyncReturnsCursor`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityResponsesExcludeToken`

### REQ-observability-008

系统必须通过 MCP events 的 `events/stream` 向会话交付事件提示，并保留按位置回读事件的能力。

- **验收**：支持 `io.modelcontextprotocol/events` 扩展、协议协商到 MCP 2026-07-28 的调用方先经 `events/list` 找到 `train.event`，再经 `events/stream` 订阅一个 target；订阅参数 `target` 必填，`segment_id` 与 `types` 可选，Guard 为 `train.status`。收到 `active` 后保存 `cursor`；每条事件的 `eventId` 与游标是 `events.id` 的十进制字符串，重复的 `eventId` 去重；位置未知、过期或超前时收到 `truncated: true` 并从返回位置续读；载荷超过 16 KiB 时带 `details_omitted: true` 并只含有界字段，完整事件通过 `train.events` 以事件 id 读取。订阅断开、丢失或裁剪不改变合并段、检查与落地状态；不支持扩展或协议不是 MCP 2026-07-28 的客户端继续按位置轮询 `train.events`。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityBlockedByPriority`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsLongPoll`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsPageBudget`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsWithoutPush`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityReportHistory`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityConfigSourcesAndCredentials`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilitySyncReturnsCursor`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityResponsesExcludeToken`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsOpenActiveAndLiveEvent`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsArgumentFilters`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsCursorReplayAndReconnect`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsMaxAgeTruncated`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsUnknownAndAheadCursor`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsInvalidArgumentsBeforeGuard`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsDisallowedAndMissingTarget`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsAutoRegistersTarget`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsTargetRemoved`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsHTTPWatchRemains`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsToolsListOmitsWatch`、`internal/testkit/suites/l2/contract_manifest_test.go` `TestContractManifestEventsList`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamActiveAndEventCursor`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamProtocolHeadersAndRefusals`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamRegistrationAtomic`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamConcurrentSubmitArrivesOnce`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamAutoRegisterDeletionAndIsolation`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamCloseCancel`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestHTTPWatchCloseCancelWriteFailure`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamWriteFailureUnregisters`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamStopDrainWithinFiveSeconds`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamMetricsExcludeSubscription`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamIdleWakesOnSubmitCancelLand`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamSegmentFilter`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamSlowConsumer`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPWatchWriteFailureUnregistersWatcher`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPWatchMetricsExcludeWatch`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamReconnectMissedOnce`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPReconnectOverflowTailLoss`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamTrimmedEventAndEventsPages`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamCursorExpiredAndCleanedPosition`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamRestartKeepsCursor`、`internal/testkit/suites/l2/retention_test.go` `TestRetention`

### REQ-observability-009

系统必须按配置的保留期清理已结束的历史与事件，未落地的合并段与待完成的外部动作不得删除。

- **验收**：超过保留期的已结束合并段、检查运行、失败证据、完成的外部动作与事件被清理；未落地合并段与 pending 动作保留；清理不影响进行中的合并段状态；清理在同一事务里推进 `cleaned_event_id`；`train.events` 在位置之后有事件已被清理时返回 `cursor-expired`；`train.event` 订阅的位置 `after` 小于 `cleaned_event_id` 时返回 `Truncated` 与 `Cursor: max(cleaned_event_id, F)`（`F` 为 `notBefore` 之前仍保留的最大事件 id），不返回 410，`after == cleaned_event_id` 仍然有效。
- **状态**：已实现
- **端到端测试**：`internal/testkit/suites/l2/retention_test.go` `TestRetention`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamCursorExpiredAndCleanedPosition`
