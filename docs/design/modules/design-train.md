# train 模块

`train` 是 merge-train 服务唯一的业务模块。它持有一个项目的合并段队列，提供查询、提交、失败动作与落地接口，按 target 串行接收合并段并调度检查。它不构建合并段、不做 rebase、不做 cherry-pick（[ADR-rebase-in-session](../../adr/adr-rebase-in-session.md)）；这些工作由会话完成。心智模型是：会话查询下一基点并构建合并段，服务只校验合并段与下一基点的线性关系，然后按接收顺序检查与落地。

阅读顺序：核心概念与职责给出边界；外部接口契约与依赖是调用方与服务之间的约定；状态一览、核心算法与流程是实现的依据；错误与失败语义、并发与事务边界用于最后自检。走查给出一次并发提交与落地的状态变化。

## 核心概念

模块围绕乐观提交组织。会话通过 `train.status` 查询下一基点，在本地把工作分支 rebase 成一个线性合并段，推送到远端，再通过 `train.submit` 提交。服务只做一次线性校验：普通提交的 base 必须等于下一基点，urgent 提交的 base 必须是有效插入点；head 必须是 base 的线性后代。校验通过就接收并更新下一基点；线性语义校验失败（不是线性后代或含 merge commit）返回 409 与下一基点，会话基于新的下一基点重新构建；git 执行失败返回 502 `github-error`，不带扩展字段；校验等待超时返回 502 `submission timed out`，等待限流窗口超时返回 503 `rate-limited`。

接收之后，合并段成为一个独立的检查与落点单位。检查通过的合并段按接收顺序落地；前面的合并段失败或作废时，后面的合并段一并作废，下一基点回退，会话重新提交（[ADR-no-bisection](../../adr/adr-no-bisection.md)）。服务不拆分合并段，也不把多个会话的工作分支组合成新分支。

## 职责

- 提供 `train.status`、`train.events` 等查询，返回 target head、下一基点、已接收未落地的合并段与资源状态。
- 声明并登记 `train.event` 事件类型与来源，按 target、segment 与事件类型过滤持久事件，供 MCP events 订阅交付。
- 接收 `train.submit`，校验 target 模式（[ADR-dynamic-targets](../../adr/adr-dynamic-targets.md)）、合并段分支、base 与下一基点的关系、线性历史，记录合并段并更新下一基点。
- 按接收顺序与资源容量启动检查运行，创建 check request，轮询 GitHub 的检查结果。
- 判定检查结果；失败时暂停该合并段并收集证据，等待调用方选择 retry、accept 或 cancel（[ADR-failure-attribution-in-session](../../adr/adr-failure-attribution-in-session.md)）。
- 执行 retry、accept 或 cancel；作废一个合并段时一并作废后续合并段并回退下一基点。
- 按接收顺序落地合并段，快进更新 target，清理 check request 与合并段分支。
- 检测 target 自身的断枝，暂停接收新合并段；断枝修复经 `train.submit` 的 urgent 模式插队并落地。
- 记录外部动作的意图与结果，启动时对账。
- 生成 target 快照与火车报告。

### 非职责

- 监听端口、解析 HTTP、挂载路由与中间件，这些由 speed 的 http 模块负责。
- 应答 MCP 协议、生成工具清单与实现 MCP events 扩展的订阅流，这些由 speed 的 mcp 模块负责；`train` 只声明 `train.event` 事件类型并登记事件来源。
- 建立数据库连接、执行迁移、管理连接池与字段加密，这些由 speed 的 db 模块负责；`train` 只声明自己拥有的迁移。
- 判断一个分支是否已验收，或管理 issue 与 workflow 状态。提交请求只记录 `requested_by` 与不透明的 `tag`。
- 判断失败原因。调用方根据证据选择 retry、accept 或 cancel，模块只收集证据并执行动作。
- 构建合并段、rebase 工作分支、解决冲突。合并段由会话构建并推送，服务只校验。
- 决定业务优先级。合并段按接收顺序处理，先提交先接收。
- 运行检查本身，检查在 GitHub Actions 上执行。
- 实现 GitHub 平台自带的 merge queue。平台队列可用时，本模块不参与。

## 外部接口契约

### HTTP operation

普通 operation 以 `http.NewOperation` 声明，带 `http.ExportTool(http.Tool{Servers: []string{"train"}})`，因此同时是 HTTP 端点与 MCP 工具。`train.watch` 以 `http.NewReplyOperation` 声明，只用于 OpenAPI 与 operation 元数据；实际 HTTP handler 是 `routes.go` 注册的原始 gin handler `newWatchHandler`，它写响应头与状态码并用 `speedhttp.NewSSEWriter` 写出事件流。成功应答媒体类型为 `text/event-stream`，只保留 HTTP SSE，不带 MCP 导出注解，不是 MCP 工具。`train.event` 作为 `events.Type` 声明并登记事件来源，由 speed mcp 的 MCP events 扩展（[REF-mcp-events](../../references.md)）提供 `events/list` 与 `events/stream`。其余成功应答都是 JSON。路径前缀为 `/api/v1/trains`。错误使用 speed 的 problem document。operation 声明为公开，服务只监听回环地址。

| operationId | 方法与路径 | 请求 | 成功应答 |
|---|---|---|---|
| `train.status` | `GET /api/v1/trains/{target}/status` | 路径参数 `target` | `target`、`target_head`、`next_base`、`segments`、`resources`、`broken`、`paused`、`observed_at`、`cursor`；`segments` 含每个未落地合并段的完整状态 |
| `train.submit` | `POST /api/v1/trains/submit` | `target`、`branch`、`head`、`base`、`tag`、`requested_by`、可选 `mode`、条件 `reason` | `segment_id`、`state`、`position`、`accepted_at`、`voided_segments`、`cursor` |
| `train.cancel` | `POST /api/v1/trains/segments/{id}/cancel` | 路径参数 `id`；`reason`、`requested_by` | `voided_segments`、`next_base`、`cursor` |
| `train.retry` | `POST /api/v1/trains/segments/{id}/retry` | 路径参数 `id`；`requested_by` | `state`、`cursor` |
| `train.accept` | `POST /api/v1/trains/segments/{id}/accept` | 路径参数 `id`；`reason`、`requested_by` | `state`、`cursor` |
| `train.events` | `GET /api/v1/trains/{target}/events` | 查询参数 `since`、`wait`、`limit`、`until` | `events`、`next_cursor`、`has_more` |
| `train.watch` | `GET /api/v1/trains/{target}/watch` | 路径参数 `target` | `text/event-stream` 事件帧；仅 HTTP SSE，不是 MCP 工具 |
| `train.report` | `GET /api/v1/trains/{target}/report` | 可选 `since` | 结构化报告，JSON |
| `train.sync` | `POST /api/v1/trains/{target}/sync` | 路径参数 `target` | `cursor`、`observed_at` |
| `train.pause` | `POST /api/v1/trains/{target}/pause` | `reason`、`requested_by` | `state`、`since`、`reason` |
| `train.resume` | `POST /api/v1/trains/{target}/resume` | 可选 `reason`、`requested_by` | `state` |
| `train.config` | `GET /api/v1/trains/config` | 无 | 生效配置与来源 |

写 operation 只把请求投递给 actor 并返回事件游标，不等待检查或落地完成。事件由 `train.event` MCP events 订阅交付给会话，`train.events` 用于按位置回读、补齐与读取完整事件；HTTP `train.watch` 是保留给非 MCP 客户端的原始 SSE 入口。

路径参数中的 `target` 用 `~` 代替 `/`，例如 `integ/release-1` 写作 `integ~release-1`；服务解析路径时还原为分支名。请求体与查询参数中的 `target` 使用原名。

### 契约文件与 MCP 工具

operation 的 Go 声明是唯一来源。`internal/train/spec.go` 中每个 operation 的 Summary、Description、请求类型、应答类型与 Response 集合生成两份对外契约，生成结果入库并由测试逐字节比对：

- `internal/train/openapi/train.json`：OpenAPI 3.1 fragment，由 `speed/http/openapigen` 从 operation 声明生成，包含路径、参数、请求与应答的 components schema、每个 operation 可能返回的错误状态与共享 `Problem` schema。`train.watch` 仍在 OpenAPI 中保留路径、参数与 200 应答媒体类型 `text/event-stream`，但 operation 声明已去掉 `http.ExportTool` 注解，生成文件中没有 `x-speed-mcp` 导出扩展。
- `internal/train/mcp/tools.json`：MCP 工具清单，由 `http.Spec` 的 `ExportTool` 注解生成，列出每个工具的名称、description、annotations、输入 schema 与成功应答媒体类型。`train.watch` 不带导出注解，不在清单中，清单中也没有任何成功应答为 `text/event-stream` 的工具。测试通过 speed mcp 列出工具并与清单比较。

`Problem` 使用 speed 的 problem document：`Content-Type: application/problem+json`，固定字段 `type`（`urn:merge-train:<错误码>`）、`title`、`status`、`detail`；错误表列出的附加字段（如 `next_base`、`insert_points`、`allowed_targets`）是该 operation 的扩展属性，在 fragment 中按状态声明。每个 operation 的 Response 集合封闭，只列实际可能出现的成功与错误状态。

除 `train.watch` 外，所有 train operation 都导出为 MCP 工具，工具名等于 operationId，输入 schema 取自 operation 请求。普通工具的成功结果为 JSON 文本；失败结果为 `isError=true`，文本来源不同：重放到达目标 operation 且应答非 2xx 时，文本是目标 HTTP 应答体原文，train 的错误为 problem document；重放分派被拒或 tenant 名册读取失败时，文本是 speed mcp 生成的 503 `about:blank` problem document；speed mcp 在重放前拒绝或应答体超过 `mcp.max-result-bytes` 时，文本是纯文本错误，不是 problem document。调用不在清单中的未知工具（包括旧的 `tools/call train.watch`）由 MCP SDK 作为 JSON-RPC/HTTP 协议错误拒绝，不产生工具结果。各类失败文本的完整区分见下文“错误与失败语义”的入口错误表。工具注解在 `ExportTool` 中显式声明：

| operation | ReadOnly | Destructive | Idempotent |
|---|---|---|---|
| `train.status`、`train.events`、`train.report`、`train.config` | true | false | true |
| `train.submit` | false | true | true |
| `train.cancel` | false | true | false |
| `train.retry`、`train.accept` | false | false | false |
| `train.sync`、`train.pause` | false | false | true |
| `train.resume` | false | false | false |

工具 description 至少说明 operation 改变的状态、是否触发 GitHub 动作与可能返回的主要错误码。`train.event` 是事件类型声明，不是 MCP 工具，也不进入 `tools.json` 或 OpenAPI fragment：`train` 模块的 `Resources` 包含该 `events.Type`，`Init` 在 speed mcp 的 `events.Registry` 存在时以 `Register("train.event", source)` 登记来源；`events/list` 返回类型声明与 `delivery: ["push"]`，`events/stream` 请求由 speed mcp 在 `/mcp/train` 处理，不经过 operation 路由。observe 端点只提供 HTTP，不导出 MCP 工具；其 OpenAPI fragment 位于 `internal/observe/openapi/observe.json`，由 host 的 `/openapi.json` 合并。

### `train.status`

`GET /api/v1/trains/{target}/status`。返回一个 target 的当前快照。请求只有路径参数 `target`，没有 body。服务启动时为 `default-target` 建立记录；远端 head 在首次 tick 或请求读取，分支不存在时记录存在但查询返回 `not-found`，不阻塞启动。其他 target 在第一次 `train.status`、`train.submit`、HTTP `train.watch` 或 `train.event` 订阅（Guard 重放 `train.status`）时，如果匹配 `allowed-targets` 且远端分支存在，建立记录并读取 target head；不匹配返回 `invalid-request`，远端不存在返回 `not-found`。已注册 target 数达到 `train.max-targets` 时，新 target 返回 `conflict` 并带 `max_targets`，已有 target 继续使用。

对已登记且有效的 target，`train.status` 不经过 target actor，在一个只读 SQLite 事务里读取 target 行、未落地合并段以及失败证据、保护详情、待完成检查与断枝等运行期数据。事务以 `BEGIN DEFERRED` 开启，不获取写锁，其他连接持有写锁时仍能返回。target 的登记、恢复与有效性校验仍由 `actorFor` 完成；未登记、失效或没有基线的 target 可能因此访问 GitHub。资源仲裁者的容量数据与每个合并段的资源阻塞在事务结束后读取，`train.status` 不会在持有数据库连接时等待仲裁者的锁。

远端 target 分支在运行中消失时，tick 写入 `targets.invalid_at`、关闭该 target 的全部 HTTP watcher、唤醒该 target 的 `train.event` 订阅、作废所有未落地合并段（`reason=target_missing`）、停止调度并经 pending actions 取消关联运行与关闭 check request，追加 `target_missing` 事件（payload 含 `target`、`last_head`、`voided_segments`），释放全部资源预约。`train.event` 订阅先按当前位置读完剩余事件（含 `target_missing`），再以 `terminated`（`-32023`）结束；HTTP `train.watch` 流结束。失效期间 `status`、`submit`、`watch` 返回 `not-found`；事件订阅经 Guard 重放得到 404 时以 `-32024` 拒绝；之后若远端分支重新出现，这些入口先查 `BranchHead`，存在时清除 `invalid_at` 并重新读取 head，恢复参与调度，新订阅重新进入。

应答字段：

| 字段 | 类型 | 含义 |
|---|---|---|
| `target` | string | target 分支名 |
| `target_head` | string | 服务已知的远端 target head |
| `next_base` | string | 最后一个未落地合并段的 head；队列为空时等于 `target_head` |
| `segments` | array | 未落地合并段，按接收顺序。每项含 `segment_id`、`kind`、`branch`、`base`、`head`、`state`、`check_pr`、`tag`、`requested_by`、`accepted_at`、`blocked_by`、`blocked_detail`、`failure`。`failure` 只在 `state=failed` 时给出 |
| `resources` | object | 资源可用量。self-hosted 按 label 给出 `online`、`busy`、`pending`、`available`；hosted 给出 `max_concurrent_jobs`、`in_progress`、`pending`、`available`，未设上限时 `available` 为 `null`。`busy` 与 `in_progress` 包含仓库内全部在跑的检查；`pending` 是本服务已放行但 GitHub 快照尚未反映的预约，`available` 已扣除它 |
| `broken` | null 或 object | `null` 表示正常；对象含 `since`、`failing`、`last_passed` |
| `paused` | false 或 object | `false` 表示未暂停；对象含 `since`、`reason` |
| `observed_at` | time | 快照里的 target head 最近一次从 GitHub 记录下来的时间，由周期 tick、sync 与落地更新；提交校验也会读 GitHub，但不更新它。不是本次查询的时间；可能早于本次调用，也可能早于同一应答里合并段的 `accepted_at` |
| `cursor` | integer | 该 target 的最新事件位置，取 `targets.last_cursor`；`train.events` 的 `latest_cursor`、`train.event` 订阅 `Latest` 的起始位置与 HTTP `train.watch` ready 的 `cursor` 都以它为来源 |

`blocked_by` 的取值为 `failure_pending`、`branch_protected`、`breakage`、`paused`、`resources`、`predecessor_not_landed`、`waiting_for_check`、`none`。它按这个顺序取第一个成立的阻塞原因；`blocked_detail` 给出具体数值、规则名或关联 id。每个未落地合并段的阻塞原因直接在该段上，服务不提供单独的单段查询。

| 取值 | 成立条件 | `blocked_detail` |
|---|---|---|
| `failure_pending` | `state=failed` | `null` |
| `branch_protected` | `state=passed` 且最近一次落地被保护规则拒绝 | 规则名或错误消息 |
| `breakage` | target 断枝且 `state=accepted`、`kind=segment` | 断枝 `since` 与失败检查 |
| `paused` | target 手动暂停且 `state` 为 `accepted`、`checking` 或 `passed` | `since` 与暂停 `reason` |
| `resources` | `state=accepted` 且资源仲裁者未放行 | `pool`、`demand`、`available` 或 `pool_conflict` |
| `predecessor_not_landed` | `state=passed` 且存在更早的未作废未落地合并段 | 前序合并段 id |
| `waiting_for_check` | `state=checking` 且未命中暂停 | 尚未完成的 required check 数或名称 |
| `none` | 其余可立即推进的段 | `null` |

```json
{
  "target": "main",
  "target_head": "8da2e6120975e75b0934c9b8b9c9fb6efcbcfb2a",
  "next_base": "c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0",
  "segments": [
    {
      "segment_id": 41,
      "kind": "segment",
      "branch": "train/main/20261214-093000",
      "base": "8da2e6120975e75b0934c9b8b9c9fb6efcbcfb2a",
      "head": "4b1d0e9c2a7f63e815d40c9b7a2e1f0d3c5b6a78",
      "state": "passed",
      "check_pr": 101,
      "tag": "issue-61",
      "requested_by": "engineer/session-a",
      "accepted_at": "2026-12-14T09:31:02Z",
      "blocked_by": "none",
      "blocked_detail": null,
      "failure": null
    },
    {
      "segment_id": 42,
      "kind": "segment",
      "branch": "train/main/20261214-093500",
      "base": "4b1d0e9c2a7f63e815d40c9b7a2e1f0d3c5b6a78",
      "head": "f3a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7",
      "state": "failed",
      "check_pr": 102,
      "tag": "issue-66",
      "requested_by": "engineer/session-b",
      "accepted_at": "2026-12-14T09:35:40Z",
      "blocked_by": "failure_pending",
      "blocked_detail": null,
      "failure": {
        "checks": [
          {
            "check": "unit",
            "app_id": 15368,
            "source": "check_run",
            "run_id": 902,
            "job": "unit",
            "tests": ["TestCacheEviction"],
            "conclusion": "failure",
            "state": null,
            "log_url": "https://github.com/example/project/actions/runs/902",
            "target_url": null
          }
        ],
        "diff_files": ["internal/cache/eviction.go"],
        "diff_file_count": 1,
        "attempts": 1
      }
    },
    {
      "segment_id": 43,
      "kind": "segment",
      "branch": "train/main/20261214-093900",
      "base": "f3a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7",
      "head": "c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0",
      "state": "checking",
      "check_pr": 103,
      "tag": "issue-70",
      "requested_by": "engineer/session-c",
      "accepted_at": "2026-12-14T09:39:12Z",
      "blocked_by": "waiting_for_check",
      "blocked_detail": "2 required checks pending",
      "failure": null
    }
  ],
  "resources": {
    "self-hosted-linux": { "online": 8, "busy": 2, "pending": 1, "available": 5 },
    "hosted": { "max_concurrent_jobs": 20, "in_progress": 6, "pending": 2, "available": 12 }
  },
  "broken": null,
  "paused": false,
  "observed_at": "2026-12-14T09:40:05Z",
  "cursor": 1842
}
```

`next_base` 是会话构建下一个合并段时使用的 `base`。`segments` 只列未落地的合并段，已落地与已作废的记录用 `train.report` 查询。合并段是 `base..head` 的线性区间，可以包含多个提交和多个工作分支；具体提交不展开，需要时用 `git log base..head` 查看。`resources` 是调度参考，不是提交许可；提交时服务按当时的资源与容量重新判定。`failure` 给出失败证据，调用方据此选择 `train.retry`、`train.accept` 或 `train.cancel`。

快照来自 SQLite，不是实时的 GitHub 查询。GitHub 不可达时仍返回上次轮询的结果。`observed_at` 是快照里的 target head 最近一次从 GitHub 记录下来的时间，由周期 tick、sync 与落地更新，提交校验也会读 GitHub，但不更新它；它不是本次查询的时间，可能早于本次调用，也可能早于同一应答里合并段的 `accepted_at`。查询不锁下一基点，提交时服务会再次校验；下一基点在查询后前进是正常情况，提交返回 409 并给出新的 `next_base`。

同一个应答中的未落地合并段、`next_base`、`broken`、`paused` 与 `cursor` 来自同一个事务快照，`next_base` 与列出的最后一个未落地合并段的 `head` 一致；队列为空时 `next_base` 是 `last_landed_head`，通常等于 `target_head`。一次 `train.status` 可能读到 tick 尚未全部提交时的持久化状态，例如 `observed_at` 已更新时，某个合并段的状态仍反映上一轮 tick；单个应答内部一致。

`train.submit`、`train.cancel`、`train.retry`、`train.accept`、`train.pause` 与 `train.resume` 都在事务提交后才返回；在任一操作返回之后发起的 `train.status` 一定能看到它写入的结果。

### `train.submit`

请求体：

| 字段 | 类型 | 必填 | 含义 |
|---|---|---|---|
| `target` | string | 是 | target 分支名，匹配 `allowed-targets` 中的一个模式 |
| `branch` | string | 是 | 远端合并段分支名，必须以 `train/<target>/` 开头，不能是 target 本身 |
| `head` | string | 是 | 合并段头的提交 SHA |
| `base` | string | 是 | 普通模式下必须等于下一基点；urgent 模式下是插入点，target head 或任一未落地合并段的 head |
| `tag` | string | 否 | 不透明关联标识，服务只存储、回带，不解释 |
| `requested_by` | string | 是 | 提交方标识，写入记录与事件 |
| `mode` | string | 否 | `normal`（默认）或 `urgent` |
| `reason` | string | 条件 | `mode=urgent` 时必填，写入事件与审计 |

请求示例：

```json
{
  "target": "main",
  "branch": "train/main/20261214-093900",
  "head": "c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0",
  "base": "f3a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7",
  "tag": "issue-70",
  "requested_by": "engineer/session-c"
}
```

普通模式下 `base` 来自 `train.status` 返回的 `next_base`；urgent 模式下 `base` 是插入点。`head` 是会话构建出的合并段头。

校验顺序：

1. `target` 匹配 `allowed-targets`，否则 `invalid-request`；target 不以 `train/` 开头；target 分支在远端存在，否则 `not-found`。
2. `branch` 在远端存在，且当前 head 等于请求的 `head`。分支不存在为 `not-found`；head 不同为 `conflict`，应答带 `actual_head`。
3. `branch` 以 `train/<target>/` 开头且不等于 target，否则 `invalid-request`。分支不存在、head 不同、target 不存在与分支前缀不符合拒绝时，只要有未落地合并段正在使用该分支，应答都带 `branch_in_flight`。
4. 幂等短路：同一 `target`、`branch` 与 `head` 的未落地合并段已存在时，若请求 `mode` 与该段 `kind` 一致，返回该段的 `segment_id`、原 `state`、`position`、`accepted_at`、`cursor` 与空 `voided_segments`，不再执行后面的校验，也不重复取消后续合并段；`mode` 与已有段 `kind` 不一致时返回 `conflict`，带 `branch_in_flight`。
5. 同一 `branch`（不分 target）且 head 不同的未落地合并段存在时返回 `conflict`，应答带 `branch_in_flight`；调用方先用 `train.cancel` 取消旧合并段。
6. 普通模式：`base` 等于下一基点，否则 `conflict`，带 `next_base` 与 `current_target_head`；target 处于断枝或暂停时返回 `invalid-state`；未落地合并段数达到 `train-capacity` 时返回 `conflict`，带 `capacity`。
7. urgent 模式：`reason` 非空，否则 `invalid-request`；target 暂停时返回 `invalid-state`，断枝不阻止 urgent；`base` 是有效插入点，即 target head 或某个未落地合并段的 head，否则 `conflict`，应答带 `next_base` 与 `insert_points`；计算插入点之后将被作废的段集合后，若 `未落地段数 - 被作废段数 + 1 > train-capacity`，返回 `conflict`，带 `capacity`；插入点之后含有落地结果未定（存在 pending `land` 意图，推送正在进行或已经发出而结果未知）的合并段时返回 `invalid-state`，应答带 `landing_segment_id`，提交没有接收。以该合并段的 head 为插入点不受影响。
8. `head` 是 `base` 的线性后代：`base` 可达 `head`，且 `base..head` 中没有 merge commit。不是线性后代返回 `conflict`，标题 `head is not a linear descendant of base`；含 merge commit 返回 `conflict`，标题 `history contains a merge commit`；urgent 模式在这两种 `conflict` 中附 `next_base` 与 `insert_points`。git 执行失败返回 502 `github-error`，标题 `linear validation failed`，`detail` 为 `could not validate linear history`，不带扩展字段，urgent 模式也不带；服务写一条 WARN，带 git 的错误文本，应答里不带。git 执行失败包括启动失败、fetch 失败、`merge-base` 退出码不是 0 或 1、`rev-list` 出错、fetch 成功后本地仍缺少 `base` 或 `head`、没有配置仓库路径。只有不是线性后代与含 merge commit 返回 409。

提交从进入 `train.submit` 到应答的总时限为 60 秒，覆盖 target 登记、读取 GitHub、等待 fetch 锁、执行 git 与在 actor 队列里等待，使用真实时间。写事务还没有开始时，时限到期没有接收合并段：

- 正在等待 GitHub 限流窗口时返回 503 `rate-limited`，`Retry-After` 为到窗口打开的剩余秒数，向上取整，不写日志。
- 其他情况返回 502 `github-error`，标题 `submission timed out`，`detail` 见下，每次提交写一条 ERROR 日志。

到期时已经得到的确定结果照常返回，例如 404、409 与凭据错误。在 actor 队列里等待时到期，接收任务从队列移除，不会执行。写事务已经开始时，服务等它结束并返回真实结果，总耗时可以超过 60 秒；事务因上下文结束而回滚时返回 502。调用方自己的截止时间与取消不属于这一时限，应答与日志沿用原有规则；等待限流窗口时调用方自己的截止时间仍返回 `github-error` 超时，不返回 503。登记锁的持有者在等待限流、本提交在等待这把锁时，也返回 502。

502 超时应答：

```json
{
  "type": "urn:merge-train:github-error",
  "title": "submission timed out",
  "status": 502,
  "detail": "the submission did not finish within 60 seconds; the segment was not accepted. Repeat the same request."
}
```

服务只在合并段落地时删除提交登记的 `train/<target>/` 分支。提交被拒绝时，分支没有登记，由调用方删除；例外是应答带 `branch_in_flight` 的请求，此时有未落地合并段正在使用该分支，不能删除。取消或作废的合并段，分支由调用方删除。

服务行为：

普通模式：

1. 写入 `segments` 行，`kind=segment`，状态 `accepted`，`accepted_at` 取当前时间。
2. 更新 `targets.next_base` 为 `head`。
3. 追加 `segment_accepted` 事件，payload 带 `segment_id`、`kind`、`branch`、`base`、`head`、`tag`、`requested_by`。
4. 事务提交之后，在该 target 的 actor 上排一次资源调度，规则与“一个 tick”的第 8 步相同，不读 GitHub，operation 不等它。没有启动的合并段由下一次 tick 调度。这次调度只使用已记录的 target 状态与容量快照，不执行“一个 tick”的第 1、2、7 步；外部改动、分支变化或断枝在 tick 观察到之前，合并段可能先启动一次检查。

urgent 模式：

1. 找到插入点之后的所有未落地合并段，经 `github.CancelRun` 停止它们的检查运行，经 `github.CloseCheckRequest` 关闭它们的 check request，把它们标记为作废，并为每一段追加 `segment_voided` 事件，`reason=urgent_insert`。
2. 写入 `segments` 行，`kind=urgent`，状态 `accepted`，`accepted_at` 取当前时间。
3. 更新 `targets.next_base` 为 `head`，因为插入点之后的合并段都已取消，urgent 合并段成为最后一个未落地合并段。
4. 追加 `segment_accepted` 事件，payload 带 `segment_id`、`kind=urgent`、`branch`、`base`、`head`、`tag`、`requested_by`、`reason`、`voided_segments`。
5. 事务提交之后，在该 target 的 actor 上排一次资源调度，规则与“一个 tick”的第 8 步相同，不读 GitHub，operation 不等它。urgent 合并段可以立即进入检查，落地仍按 `segment_id` 顺序等待前面的合并段；没有启动的合并段由下一次 tick 调度。这次调度同样只使用已记录的 target 状态与容量快照，不执行“一个 tick”的第 1、2、7 步；外部改动或分支变化在 tick 观察到之前，urgent 合并段可能先启动一次检查。

成功应答：

| 字段 | 含义 |
|---|---|
| `segment_id` | 合并段 id，也是接收顺序 |
| `state` | `accepted`；幂等命中时为原记录的状态 |
| `position` | 在未落地合并段中的位置，从 1 开始 |
| `accepted_at` | 合并段的接收时间，UTC；幂等命中时为原记录的时间 |
| `voided_segments` | urgent 插入时一并作废的合并段 id；普通模式为空数组 |
| `cursor` | 事件游标 |

普通成功示例：

```json
{
  "segment_id": 43,
  "state": "accepted",
  "position": 3,
  "accepted_at": "2026-12-14T09:39:12Z",
  "voided_segments": [],
  "cursor": 1843
}
```

urgent 请求示例：

```json
{
  "target": "main",
  "branch": "train/main/20261214-100000",
  "head": "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
  "base": "4b1d0e9c2a7f63e815d40c9b7a2e1f0d3c5b6a78",
  "tag": "hotfix-123",
  "requested_by": "engineer/session-a",
  "mode": "urgent",
  "reason": "security fix must land before queued work"
}
```

urgent 成功示例：

```json
{
  "segment_id": 44,
  "state": "accepted",
  "position": 2,
  "accepted_at": "2026-12-14T10:00:08Z",
  "voided_segments": [42, 43],
  "cursor": 1861
}
```

示例中插入点是 41 的 head。42 与 43 一并作废，44 插在 41 后面，落地顺序为 41、44。

下一基点在查询后前进时返回 409：

```json
{
  "type": "urn:merge-train:conflict",
  "title": "base is stale",
  "status": 409,
  "detail": "base must equal next_base",
  "next_base": "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
  "current_target_head": "8da2e6120975e75b0934c9b8b9c9fb6efcbcfb2a"
}
```

会话拿新的 `next_base` 重新构建合并段，推送后再次提交。

urgent 的 `base` 不是有效插入点时返回 409：

```json
{
  "type": "urn:merge-train:conflict",
  "title": "base is not an insert point",
  "status": 409,
  "detail": "urgent base must be the target head or the head of an open segment",
  "next_base": "d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3",
  "insert_points": [
    "8da2e6120975e75b0934c9b8b9c9fb6efcbcfb2a",
    "4b1d0e9c2a7f63e815d40c9b7a2e1f0d3c5b6a78",
    "f3a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7"
  ]
}
```

`insert_points` 是 target head 与所有未落地合并段 head 的列表，会话据此选择插入点。

幂等：同一 `branch` 与 `head` 的未落地合并段已存在时返回原记录，urgent 模式不重复取消后续合并段。同一 `branch` 的 head 已变化时按规则 4 返回 409，不做替换。

### `train.cancel`

取消一个未落地的合并段，用于会话撤回提交。请求只有路径参数 `segment_id`，body 含 `reason` 与必填的 `requested_by`。

```http
POST /api/v1/trains/segments/42/cancel
Content-Type: application/json
```

```json
{
  "reason": "target moved; rebuilding against new next_base",
  "requested_by": "engineer/session-b"
}
```

服务行为：

1. 校验合并段存在且未落地。已落地或已作废返回 `invalid-state`，合并段不存在返回 `not-found`。该段的落地结果未定（第一个未落地段为 `passed` 且存在 pending `land` 意图，推送正在进行或已经发出而结果未知）时返回 `invalid-state`，应答带 `landing_segment_id`，取消没有执行；取消它后面的合并段照常执行，下一基点回退到该段 head。
2. 经 `github.CancelRun` 停止该合并段与所有后续合并段的检查运行，经 `github.CloseCheckRequest` 关闭它们的 check request。
3. 把这些合并段的 state 改为 `voided`，写入 `ended`，并为每一段追加 `segment_voided` 事件；取消目标所在的段 `reason=cancelled`，后续合并段 `reason=superseded`。请求里的 `reason` 写入 `segments.why`，`segment_voided` payload 的 `reason_detail` 取该文本。作废合并段时在同一个事务里把它的 pending `land` 意图记为 `failed`、`error_kind=segment-ended`。
4. 下一基点回退到前一个未落地合并段的 head；前面没有未落地合并段时回退到 target head。
5. 不删除这些合并段的分支。服务只在合并段落地后删除提交时登记的 `train/<target>/` 分支；取消或作废的合并段，分支由调用方删除。提交被拒绝时分支没有登记，由调用方删除，例外是应答带 `branch_in_flight` 的请求，此时分支仍被未落地合并段使用，不能删除。

成功应答：

| 字段 | 含义 |
|---|---|
| `voided_segments` | 一并作废的合并段 id，按接收顺序 |
| `next_base` | 回退后的下一基点 |
| `cursor` | 事件游标 |

```json
{
  "voided_segments": [42, 43],
  "next_base": "4b1d0e9c2a7f63e815d40c9b7a2e1f0d3c5b6a78",
  "cursor": 1860
}
```

`voided_segments` 包含该合并段与所有后续合并段。后续合并段的 base 链在取消后失效，不能继续保留。

错误示例：

```json
{
  "type": "urn:merge-train:invalid-state",
  "title": "landing result is unknown",
  "status": 409,
  "detail": "the landing of segment 41 may already have been pushed and its result is not known; the segment was not cancelled. Call train.sync to have the landing checked, then repeat the request. Or call train.pause first, so that it is not pushed again; its result is then known after about 45 seconds.",
  "landing_segment_id": 41
}
```

```json
{
  "type": "urn:merge-train:invalid-state",
  "title": "segment already landed",
  "status": 409,
  "detail": "a landed segment cannot be cancelled"
}
```

```json
{
  "type": "urn:merge-train:not-found",
  "title": "segment not found",
  "status": 404
}
```

### `train.retry`

重跑一个失败合并段的检查。请求只有路径参数 `segment_id` 与必填的 `requested_by`。服务只接受 `state=failed` 的合并段，否则 `invalid-state`；target 处于暂停，或 target 断枝且该段是普通段时，也返回 `invalid-state`。urgent 合并段不受断枝限制。

服务在一个事务里完成接受边界：找出所有包含失败 required check 的 workflow run；若没有关联 workflow run（失败只来自 commit status），返回 `invalid-state`，合并段保持 `failed`，调用方只能 accept 或 cancel。否则把合并段改为 `checking`，追加一条 `segment_retry_requested` 事件（payload 含 `segment_id`、`requested_by` 与本次重跑的 `run_ids`），并为每个 run 写入一条 `actions.kind=rerun_failed_jobs` 的 pending 意图，记录重跑前的 `run_attempt`。事务提交后返回 `state=checking` 与 cursor；各 run 的 `RerunFailedJobs` 由动作执行器逐个调用，作为独立 actions 记录对账。部分 run 调用失败时动作保持 pending，由下一 tick 按 `WorkflowRun(runID)` 的 attempt 与 `MayHaveSucceeded` 对账后补发，不重复调用已生效的 run，也不产生第二条 `segment_retry_requested`。同 run 内其他失败 job 随 GitHub 的 run 粒度一并重跑，但不进入失败证据。重跑启动后追加 `run_started` 事件，`trigger=retry`。重跑后再次失败时，合并段回到 `failed`，失败证据更新。重跑通过后，合并段照常进入 `passed` 并按顺序落地，不需要再调用 `train.accept`。返回 `state`、`cursor`。

```json
{
  "requested_by": "engineer/session-b"
}
```

```json
{
  "state": "checking",
  "cursor": 1850
}
```

### `train.accept`

接受一个失败合并段的失败，不重跑。请求只有路径参数 `segment_id`，body 含 `reason` 与必填的 `requested_by`。服务只接受 `state=failed` 的合并段，否则 `invalid-state`。

服务把合并段改为 `passed`，记录接受的失败与 `reason`，追加 `segment_passed` 事件，payload 带 `accepted_failure=true` 与 `reason`，之后按正常顺序等待落地。返回 `state`、`cursor`。

```json
{
  "reason": "known flaky test, tracked in issue 52",
  "requested_by": "engineer/session-b"
}
```

```json
{
  "state": "passed",
  "cursor": 1851
}
```

`accept` 是调用方对失败的显式接受。`train.accept` 只用于调用方决定带着这次失败落地、不要求一次通过的运行，例如已登记的间歇性失败。服务不判断测试是否间歇，也不要求 issue 号；调用方把理由写进 `reason`，由 workflow 自己维护关联记录。

`train.accept` 把合并段置为 `passed`，不改变 GitHub 上的检查结果，也不绕过分支保护。target 强制要求的必需检查失败、缺失或排队时，落地推送仍被 GitHub 拒绝：合并段保持 `passed`，`train.status` 显示 `blocked_by=branch_protected`，`blocked_detail` 给出 GitHub 的消息；规则修复或检查通过后，下一 tick 重试。

`train.cancel` 也可以用于失败合并段：作废该段与所有后续合并段，返回 `voided_segments` 与 `next_base`。

### `train.events`

会话通过 `train.event` 的 MCP events 订阅接收事件提示；`train.events` 保留为按位置回读，用于重连补齐、审计、读取裁剪事件的完整内容与不支持订阅或协议较旧的调用方，不再作为会话的常规轮询方式（[ADR-mcp-push-events](../../adr/adr-mcp-push-events.md)）。

`GET /api/v1/trains/{target}/events?since=<cursor>&wait=<秒>&limit=<条数>&until=<cursor>`。`since` 为可选排他起点，省略时取当前 `latest_cursor`（不重放历史）；`wait` 默认 0，范围 0 到 30 秒；`limit` 默认 200、最大 1000；`until` 为可选闭区间上界，已读到 `until` 或当前 `latest_cursor` 不小于 `until` 时立即返回而不等待。返回 `events`、`next_cursor` 与 `has_more`；`has_more` 只统计 `since` 之后且不超过 `until` 的未返回事件，`has_more=true` 时用 `next_cursor` 继续。每页还受 512 KiB 字节预算限制，先到条数或预算即停，保证低于下限 1 MiB 的 `mcp.max-result-bytes`；单条事件已在 256 KiB 内，至少返回一条。没有新事件时返回空数组，`next_cursor` 等于请求的 `since`。路径、参数、分页、410 `cursor-expired` 与 200 长轮询保持不变；`observe.changes` 继续转发该读取，没有 events 扩展或协议不是 MCP 2026-07-28 的调用方仍按位置轮询 `train.events`。

事件对象中，段级事件含 `id`、`type`、`at`、`segment_id`、`branch`、`head`、`run_url`、`reason` 等字段；target 级事件用 `target` 与相关 commit 定位。

```json
{
  "events": [
    {
      "id": 1843,
      "type": "segment_failed",
      "at": "2026-12-14T09:42:10Z",
      "segment_id": 42,
      "branch": "train/main/20261214-093500",
      "head": "f3a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7",
      "run_url": "https://github.com/example/project/actions/runs/902"
    }
  ],
  "next_cursor": 1843,
  "has_more": false
}
```

会话把 `next_cursor` 存下来；重连 `train.event` 时以最后游标作为 `cursor` 续读，裁剪事件用事件 `id` 调用 `train.events?since=<id-1>&until=<id>` 读取完整内容，HTTP `train.watch` 使用方用 ready 的 cursor 与 `train.events` 补齐。没有本地位置时先调用 `train.status` 取当前 cursor，或订阅时不带 `cursor` 从 `Latest` 开始。`train.events` 的 `wait` 只服务回读与不支持订阅的客户端，不再建议会话用 `/loop` 轮询。

事件按 `train.event-retention` 清理后，该位置之后有事件已被清理的 `since` 返回 `cursor-expired` 410，附 `oldest_supported_cursor` 与 `latest_cursor`；调用方先取 `train.status`，把本地位置重置为它的 `cursor`，再用 `train.report` 补充历史与指标。`train.event` 订阅对 `after < cleaned_event_id` 不返回 410，而是返回 `Truncated` 与续读位置，规则见下节。

### `train.event`

`train.event` 是 MCP events 扩展的事件类型，由 `train` 模块声明并登记来源；它承载一个 target 的全部持久事件。类型声明字段如下：

- `Name`：`train.event`。
- `Title`：`Train event`。
- `Servers`：`["train"]`，挂在现有 `/mcp/train` 服务器。
- `Guard`：`train.status`。
- `Arguments` 与 `Payload`：JSON Schema，见下。
- `Delivery`：`push`；`events.Type` 在 Go 侧没有 `Delivery` 字段，由 speed mcp 在 `events/list` 固定报告 `["push"]`。`resultType` 为 `complete`，不分页。
- Description 说明它承载一个 target 的全部持久事件，按 target、segment 与事件类型过滤，事件位置与 `train.events` 的游标相同，载荷过大时会裁剪并从 `train.events` 读取完整事件。

参数 JSON Schema：

```json
{
  "type": "object",
  "properties": {
    "target": {
      "type": "string",
      "minLength": 1,
      "description": "Target branch name; a slash is written as ~ in the path."
    },
    "segment_id": {
      "type": "integer",
      "minimum": 1,
      "description": "Only events whose own segment_id equals this value; target-level events are excluded."
    },
    "types": {
      "type": "array",
      "minItems": 1,
      "uniqueItems": true,
      "items": {
        "type": "string",
        "enum": [
          "segment_accepted", "segment_retry_requested", "run_started",
          "run_finished", "segment_failed", "segment_passed",
          "segment_voided", "segment_landed", "target_breakage_opened",
          "target_breakage_closed", "target_paused", "target_resumed",
          "target_changed_externally", "target_missing"
        ]
      },
      "description": "Only these event types; absent means every type."
    }
  },
  "required": ["target"],
  "additionalProperties": false
}
```

参数语义：

| 参数 | 必填 | 过滤规则 |
|---|---|---|
| `target` | 是 | 单个 target 分支；路径编码与现有 HTTP operation 相同，`/` 写作 `~`。`Open` 把 `~` 还原为 `/`，拒绝含 `/`、空串、`.` 与 `..` 的值。Guard 用该参数重放 `train.status` 的路径。 |
| `segment_id` | 否 | 只匹配事件自身的 `segment_id`；`target_breakage_opened`、`target_breakage_closed`、`target_paused`、`target_resumed`、`target_changed_externally`、`target_missing` 没有该字段，因此被排除。级联作废时被作废段各有自己的 `segment_voided` 事件，不靠 `voided_segments` 数组匹配。 |
| `types` | 否 | 只匹配给定类型；省略表示全部 14 种。常见的“只收结果”可传 `["segment_landed", "segment_failed", "segment_voided", "target_breakage_opened", "target_breakage_closed"]`。 |

每个订阅只能看一个 target，不提供跨 target 订阅。`tag` 过滤本期不提供：`tag` 只出现在 `segment_accepted`，`segment_failed`、`segment_voided`、`segment_landed` 都不带 `tag`，且 `tag` 无长度上限、没有索引。

载荷是 `internal/train/types.go` 的 `Event` 对象，属性与 `train.events` 返回的事件一致，根为对象；`id`、`type`、`at`、`target`、`schema_version` 必填，其余按事件类型出现。`type` 取上面 14 个枚举值，`schema_version` 当前恒为 1。另加可选布尔字段 `details_omitted`，只在事件载荷被裁剪时出现；它不属于 `events` 表，也不在 `train.events` 返回的事件中。

大小规则：完整事件对象通常远小于 1 KiB；`segment_failed` 的 `failure` 证据与 `tag` 理论上可接近 256 KiB。opencode 会把事件载荷与用户提示拼成一段文本，超过 32 KiB 会直接丢弃事件且不会重取，因此来源在发送前执行 16 KiB 软上限：

1. 先序列化完整事件对象；不超过 16 KiB 时原样作为载荷。
2. 超过时改用精简载荷，只保留公共五字段，以及 `segment_id`、`kind`、`branch`、`head`、`reason`、`next_base`、`landed_at`、`duration_seconds`、`accepted_failure`、`fixed_by` 这些有界字段，并加 `details_omitted: true`。`tag`、`failure`、`failed_tests`、`failed_jobs`、`failing`、`voided_segments`、`run_ids`、`reason_detail` 等不进入精简载荷。
3. 精简字段仍有界（`reason` 上限 1024 字节，其他是标识与时间），保证单条载荷远小于 16 KiB。完整内容由调用方以事件 `id` 调 `train.events` 读取。

`mcp.max-event-bytes`（默认 1 MiB）继续作为 speed 侧最外层保护，不承担 32 KiB 的约束；合并火车不新增配置项。

事件 `ID` 与 `Cursor` 都是 `events.id` 的十进制字符串（例如 `"1843"`），`Time` 取事件 `at` 的 UTC 时间。id 是项目级全局游标，不同 target 的 id 不连续，跳号不代表丢事件。游标跨重启有效，因为 id 持久化在 SQLite。

`Latest` 读取该 target 的 `targets.last_cursor`，没有事件时返回 `"0"`。`Read(after, notBefore)` 在一个只读事务中运行：

- 记 `C = targets.cleaned_event_id`，`L = targets.last_cursor`，`F` 为该 target 仍有保留的事件中 `at < notBefore` 的最大 id（`notBefore` 为零时 `F = 0`）。设计约定事件 `at` 随 id 不倒退，因此 `F` 之后的事件都不早于 `notBefore`。
- 游标只接受规范十进制非负整数（`0` 或无前导零的数字，且 fit `int64`）。`after` 在 `[C, L]` 内才算已知位置；小于 `C` 为过期，大于 `L` 为超前（例如数据库从备份恢复），格式不合法为未知。
- 位置未知、过期或超前：返回 `Truncated: true`、无事件，`Cursor` 为 `max(C, F)` 的十进制值。调用方立刻从这个位置续读；这等价于从仍保留且不早于 `notBefore` 的首条重读。
- 位置已知但 `F > after`：`notBefore` 会越过本应返回的事件，返回 `Truncated: true`、无事件，`Cursor` 为 `F`。
- 其他情况：读取 `id > after` 的该 target 事件，按 id 升序应用 `types` 与 `segment_id` 过滤；被过滤的事件也推进已检查位置。每页最多扫描 200 条原始事件（多取一条判断是否还有），并限制编码后约 512 KiB 的返回预算。返回 `More: true` 时调用方立刻再读。
- `Page.Cursor` 是本次已检查到的最后一条原始事件 id；`More` 或 `Truncated` 时它与传入位置不同。`Truncated` 页不带事件。

保留期与游标的关系：清理按 `at` 删除事件并在同事务推进 `cleaned_event_id`；`after < C` 时按过期处理并置 `Truncated`，不返回 `train.events` 的 410。`after == C` 仍然有效。数据库回退后 `after > L` 按未知处理，从保留区重读并置 `Truncated`，不会把备份里未来的位置当作已知。

`ErrEnded` 表示这个订阅的来源已经结束，不等于服务停止：

- target 被标记失效（例如分支删除写入 `target_missing`，`targets.invalid_at` 非空）后，来源先按当前位置读完剩余事件，包括 `target_missing`；只有当该位置之后确实没有可给事件时才返回 `ErrEnded`。speed 收到后写 `terminated`（`-32023`）并结束流。服务继续运行，其他 target 的订阅不受影响；分支以后重新出现时由新的订阅重新进入。
- 服务收到 `Stop` 或排空时，actor 停止会关闭唤醒信号，订阅随后按没有剩余事件结束；speed 还负责排空时写最终结果、不写 `terminated`。
- `Open` 对 schema 允许但来源不能接受的值返回 `ErrInvalidArguments`，例如 `target` 为空、含 `/`、为 `.`/`..`，或 target 不匹配 `allowed-targets`；speed 映射为 `-32602`。其他 SQLite 读取失败、上下文超时属于暂时失败，speed 发 `error` 帧并按 1 秒起、上限 30 秒退避重读。

Guard 取 `train.status`。它是只读 GET，成功应答为 JSON，唯一必填参数是路径参数 `target`，与订阅参数的 `target` 同名，正好由 Guard 重放判断；`segment_id` 与 `types` 不是 Guard 参数，只缩小结果范围。`train.status` 对新 target 按 `allowed-targets` 自动注册并读取远端 head，满足 REQ-targets-003“首次查询、提交或订阅自动纳入”的要求。

Guard 状态码换算：400（target 不在允许模式）为 `-32602`；404（target 不存在或无效）为 `-32024`；目标检查的 409、GitHub 502/503 与超时在打开阶段拒绝为 `-32603`，已开订阅继续到下次核对。Guard 每 5 分钟重放 `train.status`，target 已失效返回 404 时写 `terminated`（`-32024`）。首次打开新 target 可能由 Guard 触发一次 GitHub 读取，来源自身始终只读 SQLite。服务只监听回环地址且没有认证，`events.Caller` 的账户与租户不做限制，事件按 target 归属，不存在跨目标数据。极端情况下 Guard 的 404 可能早于来源送出 `target_missing`，调用方仍应以 `train.events` 从最后位置回读补齐。

来源实现约束：`train.Module()` 增加可选依赖 `(*events.Registry)(nil)`，`Resources` 增加 `trainEventType`；`Init` 在现有路由注册之后取 `events.Registry`，缺席时跳过注册继续运行，存在时以 `events.Registry.Register("train.event", source)` 登记来源，注册错误使启动失败；host 的模块清单不变。来源不另起 goroutine，`Latest` 与 `Read` 都在只读事务里读取，复用 `store.eventBounds`、`store.eventsAfter` 或等价只读查询，`F` 用按 `repo`、`target`、`at` 的 `MAX(id)` 查询得到；读取不获取写锁、不调用 GitHub、不写任何表。`Changed()` 返回 target actor 的提交唤醒通道（`eventSignal`），每次提交后 actor 调用 `wakeEvents`；target 失效退场与 actor 停止处也调用 `wakeEvents`。多个订阅共享广播关闭通道，不需要逐订阅队列或 goroutine；即使唤醒丢失，speed 默认 30 秒心跳时会读取一次，来源不加轮询定时器。慢订阅者不设来源缓冲，speed 对每条消息写出限 30 秒，超时结束订阅并关闭来源；排空由 speed 在 5 秒内写最终结果，来源的 `Close` 不阻塞等待。不新增配置：默认 `drain-timeout` 40s 大于 speed 的 5s，`write-timeout` 保持 `0s`，`mcp.max-event-bytes` 保持默认 1 MiB；host 对 `mcp.max-event-bytes` 的 256 KiB 下限保留。

有扩展的客户端流程：

1. 先 `events/list` 找到 `train.event`；支持 MCP 2026-07-28 的客户端会在服务器能力中看到 `io.modelcontextprotocol/events`。
2. 调用 `events/stream`，`name` 为 `train.event`，`arguments` 传 `{"target":"main"}` 或叠加 `segment_id`、`types`；不传 `cursor` 表示从当前 `Latest` 开始，不重放历史。
3. 收到 `active` 后保存 `cursor`；每条 `event` 的 `eventId` 去重，`cursor` 作为重连位置；收到 `truncated: true` 时从返回位置续读，并可用 `train.events` 检查缺口。
4. 断开后带最后 `cursor` 重连；需要限制补发时长时同时传 `maxAgeMs`，speed 换算成 `notBefore`，本来源据此置 `Truncated` 或跳过旧事件。
5. 需要完整失败证据或裁剪事件时，用事件 `id` 调 `train.events?since=<id-1>&until=<id>` 或 `train.report` 读取；权威状态仍以 `train.status` 与 `train.report` 为准。

### HTTP `train.watch`

`GET /api/v1/trains/{target}/watch` 是保留的 HTTP SSE 入口，不是 MCP 工具。operation 声明使用 `http.NewReplyOperation`，只用于声明与 OpenAPI；实际 handler 为 `routes.go` 注册的原始 gin handler `newWatchHandler`，写响应头与状态码并用 `speedhttp.NewSSEWriter` 写出事件流，成功应答媒体类型为 `text/event-stream`；operation 不带 `http.ExportTool` 注解，因此不在 `tools/list` 与 `tools.json` 中，`tools/call` 名为 `train.watch` 得到未知工具协议错误。OpenAPI fragment 保留该 HTTP 路径、参数、响应与媒体类型，但没有导出扩展。

target 不匹配 `allowed-targets` 或远端不存在时，在建立事件流之前返回 `invalid-request` 或 `not-found`；匹配且远端存在但尚无本地记录时，第一次打开与 `train.status`、`train.submit` 一样建立 target 记录并读取 head；GitHub 不可达时返回 `github-error`。建立后应答为 `200 text/event-stream`，连接保持打开，直到调用方断开、watcher 溢出、target 消失、事件流结束或服务停机排空。

事件用 `speedhttp.SSEWriter.Send` 逐条写出，由它补结尾空行并刷新。事件帧不带 SSE `id` 字段，也不写注释保活；事件位置在 data 的 `id` 中：

```
event: message
data: {"id":1843,"type":"segment_failed","at":"...","segment_id":42,...}
```

连接建立后先发一条 ready 帧，data 为 `{"type":"ready","target":"main","cursor":1842,"observed_at":"..."}`，cursor 取 `targets.last_cursor`；ready 不是 `events` 表的事件，只是 HTTP 流的起点。之后每提交一条事件，就把与 `train.events` 相同的事件对象作为 data 写出。服务不额外写 SSE 注释；连接空闲时没有字节，客户端必须允许长时间连接，写出时限必须为 `0s`。

订阅注册与游标读取在同一次 target actor 消息里完成：handler 把请求上下文与一个容量 64 的 watcher 交给 actor；actor 先检查上下文是否已取消，未取消才登记，并在同一轮返回当前 cursor，此后提交的事件投给该 watcher。ready 之前的旧事件不推，避免与回读重复。每个 watcher 独立；缓冲满时结束该 watcher 的流，handler 退出并注销，不继续丢帧，也不阻塞 actor、其他 watcher 或状态写入。handler 用 `defer` 发送注销消息，同时监听请求上下文、`speedhttp.Draining` 与自己的结束信号；断开、取消、写出失败、缓冲满、target 消失与服务排空都走同一条收尾路径。SSE 写出放在可取消的写出协程中，handler 收到结束信号时关闭或重置底层连接以打断阻塞中的 `Send`，等待写出协程退出后再注销，保证排空在 `drain-timeout` 内结束。actor 停止时清空该 target 的全部 watcher。target 分支被删除或记录失效时，轮询器关闭该 target 的全部 watcher，流结束；调用方下一次查询得到 `not-found`。

HTTP watch 是原始 SSE 通道，不持久化、不重试、不补发、不保证送达或到达顺序；事件只是提示，权威状态用 `train.status`、`train.report` 与 `train.events` 回读。事件 id 是项目级全局 cursor，不是 target 内的连续序列；不要用 id 跳号判断丢帧，watcher 结束或连接中断才需要重连与回读。

HTTP watch 的重连顺序：

1. 调用方保存最后收到的 data.id 为 `last_seen`。
2. 重新打开 `train.watch`，收到 ready 的 `cursor` 为 `baseline`。
3. 循环调用 `train.events?since=<position>&until=<baseline>&limit=<条数>`，用 `has_more` 与 `next_cursor` 直到读完 `last_seen` 之后、`baseline` 及之前的事件；若返回 `cursor-expired`，关闭当前流并注销 watcher，调用 `train.status` 把 `last_seen` 重置为它的 `cursor`，重新打开取得新的 `baseline`，必要时再用 `train.report` 补充历史与指标；旧流未消费的帧丢弃，不按旧 `baseline` 继续回读。
4. 继续消费 `id > baseline` 的事件；与回读结果按 `id` 去重。

没有 `last_seen` 时直接以 ready 的 `cursor` 为起点，不补历史。HTTP watch 丢失、溢出或连接中断都不改变火车状态；调用方重新打开并回读即可。MCP 客户端的对应流程是订阅 `train.event` 并保存订阅游标；HTTP watch 与 MCP 监听共用同一条 loopback listener，写出时限必须为 `0s`，见 [host 模块](design-host.md)。

### `train.report`

`GET /api/v1/trains/{target}/report?since=<时间>&limit=<条数>`。`since` 为 RFC3339 时间；省略时取当前时间减 30 天；早于 30 天前或晚于当前时间返回 `invalid-request`。`limit` 默认 200、最大 1000，限制 `landed`、`voided`、`breakages` 每个列表返回的最近条目数；应答的 `has_more` 对象分别标记各列表是否被截断，聚合指标仍按完整窗口计算。返回已结束合并段的历史与指标，应答是 JSON，不提供 Markdown 渲染。

字段包括 `target`、`from`、`to`、`landed`、`voided`、`checks`、`rates`、`breakages`、`retries`、`urgent_inserts`、`performance` 与 `has_more`。`landed` 每项含 `segment_id`、`tag`、`base`、`head`、`landed_at`、`duration_seconds`，`base..head` 是落地提交范围；`voided` 每项含 `segment_id`、`tag`、`reason`（枚举）、`reason_detail`（自由文本）、`voided_at`；`breakages` 每项含 `since`、`failing`，已关闭时含 `closed_at`。`tag` 取提交时传给 `train.submit` 的 `tag` 原值，不截断也不转换，长度不设上限，很长的 `tag` 会让应答变大；MCP 调用超过 `mcp.max-result-bytes` 时，用 `limit` 或 `since` 缩小范围。提交时未提供 `tag`，或已作废的合并段记录已按 `train.history-retention` 清理时，`tag` 为空字符串，字段不省略，也不返回 `null`；记录已清理只在保留期边界上出现：`train.history-retention` 最短 30 天，与报告窗口相同。已作废的合并段记录缺失时，该作废条目仍照常返回。

统计口径：`checks.runs` 是窗口内结束的工作流运行数，计入所属合并段判定之后才结束的运行，也计入判定前在检查中结束的运行；服务自己停掉的运行不计入 `checks` 的任何字段与 `merge_train_check_run_duration_seconds`，判断条件是 `actions` 里有该 run id 的 `cancel_run` 动作，不论动作状态，且运行的 `conclusion` 为 `cancelled`。run 开始满 24 小时仍未结束的，服务不再跟踪，其 `ended` 保持为空，不计入 `checks`。`checks.passed` 与 `checks.failed` 按运行的判定结果计数，`cancelled` 按失败归类，但服务自己停掉的运行已排除；`checks.median_run_seconds` 是这些运行 `ended_at - started_at` 的中位数。`performance.jobs` 在每个检查完成时计数，因此仍在运行的工作流里已完成的检查只出现在后者。`landed[].duration_seconds = landed_at - accepted_at`，向下取整到秒。`rates.first_pass = first_pass_numerator / first_pass_denominator`，其中分母是窗口内已落地的合并段数，分子是其中第一次检查运行即通过、未发生 retry 或 accept 的合并段数；没有已落地段时两个字段为 0，`first_pass` 省略。`rates.median_time_to_land_seconds` 是已落地 `duration_seconds` 的中位数，偶数取中间两值平均并向下取整。`retries` 是窗口内 `train.retry` 操作接受的次数，按 `segment_retry_requested` 事件计数；一次操作重跑多个 run 仍计一次。`urgent_inserts` 是窗口内 `kind=urgent` 合并段的接收数，按 `segment_accepted` 事件计数。计数与直方图按事件发生时间或检查完成时间落在 `[from, to]` 统计。

`performance` 供优化 CI 使用，包含 `histograms` 与 `jobs`：

- `histograms` 是数组，每项含 `name`、`labels`、`bounds`、`counts`、`sum_seconds`、`count`、`p50_seconds`、`p90_seconds`、`p99_seconds`。`name` 取固定集合 `merge_train_check_run_duration_seconds`、`merge_train_check_duration_seconds`、`merge_train_check_wait_seconds`、`merge_train_land_wait_seconds`、`merge_train_failure_wait_seconds`、`merge_train_segment_duration_seconds`、`merge_train_breakage_duration_seconds`；`labels` 与该指标在 observe 表中的除 `target` 外标签完全一致（`result` 取 `passed`、`failed`、`other`，`kind` 取 `segment`、`urgent`，`action` 取 `retry`、`accept`、`cancel`、`timeout`、`superseded`、`urgent_insert`、`target_changed`、`branch_changed`、`target_missing`，`outcome` 取 `landed`、`voided`）；`bounds` 是秒上界，与 observe 模块的固定分桶相同；`counts` 长度比 `bounds` 多一，逐项累计，最后一项为 `+Inf`。
- `jobs` 是按 required check 名称分组的数组，每项含 `name`、`runs`、`passed`、`failed`、`median_seconds`、`p90_seconds`，按 `median_seconds` 降序、`name` 升序排列，供定位慢检查。耗时取 required check-run 的 `StartedAt` 与 `CompletedAt`；Actions 中 job 与同名 check-run 一一对应，非 Actions 检查也按 check-run 计入，不另分 job。检查名称只出现在报告 JSON 与 MCP 结果中，不作为 Prometheus 标签。

`train.report` 导出为 MCP 工具，`performance` 与 `jobs` 随该工具返回，不新增 operation；列表截断通过 `limit` 与 `has_more` 控制，客户端缩小 `since` 窗口读取更旧条目。会话通过 MCP 调用 `train.report` 读取这些 CI 优化明细。

```json
{
  "target": "main",
  "from": "2026-12-14T00:00:00Z",
  "to": "2026-12-14T12:00:00Z",
  "landed": [
    {
      "segment_id": 41,
      "tag": "issue-61",
      "base": "8da2e6120975e75b0934c9b8b9c9fb6efcbcfb2a",
      "head": "4b1d0e9c2a7f63e815d40c9b7a2e1f0d3c5b6a78",
      "landed_at": "2026-12-14T09:40:02Z",
      "duration_seconds": 540
    }
  ],
  "voided": [
    {
      "segment_id": 42,
      "tag": "issue-66",
      "reason": "cancelled",
      "reason_detail": "cancelled by caller",
      "voided_at": "2026-12-14T09:45:00Z"
    }
  ],
  "checks": { "runs": 8, "passed": 6, "failed": 2, "median_run_seconds": 420 },
  "rates": {
    "first_pass": 0.75,
    "first_pass_numerator": 3,
    "first_pass_denominator": 4,
    "median_time_to_land_seconds": 900
  },
  "breakages": [],
  "retries": 2,
  "urgent_inserts": 1,
  "has_more": { "landed": false, "voided": false, "breakages": false },
  "performance": {
    "histograms": [
      {
        "name": "merge_train_check_run_duration_seconds",
        "labels": { "result": "passed" },
        "bounds": [5, 15, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200],
        "counts": [0, 0, 0, 1, 2, 4, 5, 6, 6, 6, 6, 6],
        "sum_seconds": 1680,
        "count": 6,
        "p50_seconds": 180,
        "p90_seconds": 420,
        "p99_seconds": 540
      }
    ],
    "jobs": [
      { "name": "unit", "runs": 8, "passed": 6, "failed": 2, "median_seconds": 300, "p90_seconds": 420 }
    ]
  }
}
```

### `train.sync`

`POST /api/v1/trains/{target}/sync`。手动触发一次对账，重新读取 GitHub 的检查与分支状态并推进一次 tick。它是写 operation 的例外：已有 tick 在执行时先等它结束，再跑完整的一轮，等待与执行都计入 30 秒。超时或调用方断开时立即应答，超时返回 `timeout` 504；504 只表示没有等到结果，已经开始的 tick 继续执行，可能已经写入部分结果，到期时仍在等锁或登记的这一轮不再执行，调用方用 `train.status` 确认。成功完成后返回新的 `cursor` 与 `observed_at`。

```json
{ "cursor": 1844, "observed_at": "2026-12-14T09:46:00Z" }
```

正常运行时不需要调用。用于调试、怀疑轮询卡住，或修好落地权限后立即重试。重复调用没有额外效果。

### `train.pause`

`POST /api/v1/trains/{target}/pause`，body 含 `reason` 与必填的 `requested_by`。停止接收任何新合并段（含 urgent）、启动新检查与落地已通过合并段；已在检查的合并段继续完成并记录结果，结果等待恢复后处理。首次暂停追加 `target_paused` 事件；target 已暂停时是幂等空操作，返回现有 `state`、`since` 与 `reason`，不追加事件。应答在存在落地结果未定的合并段（推送正在进行或已经发出而结果未知）时带可选字段 `landing_segment_id`，表示暂停之前发出的推送可能已经生效；每次调用都按当前状态重新计算，包括重复暂停，字段消失表示已有结果；该合并段可能在 `target_paused` 之后记为 `landed`。

```json
{ "state": "paused", "since": "2026-12-14T09:50:00Z", "reason": "GitHub incident" }
```

断枝是服务自动进入的暂停，有独立的 `broken` 状态与恢复条件；`train.pause` 是手动暂停，用 `train.resume` 解除。

### `train.resume`

`POST /api/v1/trains/{target}/resume`，可选 `reason` 与必填的 `requested_by`。解除手动暂停，恢复接收、调度与落地；target 未暂停时返回 `invalid-state`。追加 `target_resumed` 事件。应答 `state` 取 `running` 或 `broken`：恢复后 target 仍处于断枝时返回 `broken`。

```json
{ "state": "running" }
```

`resume` 不解除断枝。断枝要等修复落地且 target 检查重新通过才清除；断枝仍在时 `state` 为 `broken`。

### `train.config`

`GET /api/v1/trains/config`。返回生效配置与来源，不包含 GitHub token。

```json
{
  "default_target": "main",
  "allowed_targets": ["main", "integ/*"],
  "max_targets": 64,
  "targets": [
    { "name": "main", "source": "configured" },
    { "name": "integ/release-1", "source": "implicit" }
  ],
  "train_capacity": 8,
  "poll_interval": "20s",
  "failure_timeout": "30m",
  "max_concurrent_jobs": 20,
  "self_hosted_labels": ["self-hosted-linux"],
  "history_retention": "90d",
  "event_retention": "90d",
  "cleanup_interval": "1h"
}
```

`source` 为 `configured` 或 `implicit`。用来排查配置漂移，或确认临时集成分支是否命中模式。

### 配置资源

| 键 | 含义 |
|---|---|
| `train.default-target` | 默认 target 分支名，必填，且必须匹配 `allowed-targets` |
| `train.max-targets` | 允许注册的 target 记录上限，默认 64，范围 1 到 1000 |
| `train.allowed-targets` | 允许作为 target 的分支名模式列表，默认只含 `default-target`；`*` 匹配任意分支 |
| `train.train-capacity` | 同时未落地的合并段数上限，默认 8 |
| `train.poll-interval` | GitHub 轮询间隔，默认 20 秒 |
| `train.failure-timeout` | 失败合并段等待动作的上限，默认 30 分钟 |
| `train.max-concurrent-jobs` | 可选，GitHub-hosted 的并发上限；不设则不限制 |
| `train.self-hosted-labels` | 可选，自动发现哪些 self-hosted runner label |
| `train.history-retention` | 已结束历史记录的保留期，默认 `90d`，最短 `30d` |
| `train.event-retention` | 事件的保留期，默认 `90d`，最短 `30d` |
| `train.cleanup-interval` | 保留期清理周期，默认 `1h`，最短 `1m` |

`allowed-targets` 中，单独的 `*` 是 match-all，匹配任意分支名，包括带 `/` 的名称；其他模式按 `path.Match` 匹配，其中的 `*` 不跨 `/`。临时集成分支匹配模式后，第一次 `train.status`、`train.submit`、HTTP `train.watch` 或 `train.event` 订阅（Guard 重放 `train.status`）时自动注册，不需要改配置文件。target 级 CI 由项目的分支保护与 workflow 决定，火车不保存 target 覆盖。

配置校验：`poll-interval` 与 `failure-timeout` 大于 0；`train-capacity` 至少为 1；`max-concurrent-jobs` 未设置或至少为 1；`max-targets` 取 1 到 1000；`self-hosted-labels` 非空、去重且不含 `hosted`；`allowed-targets` 非空且每个模式可被 `path.Match` 解析；`default-target` 必须匹配 `allowed-targets`；`history-retention` 与 `event-retention` 不小于 `30d`；`cleanup-interval` 至少为 `1m`。任一不满足或无法解析时按 `config-error` 终止启动。

### 数据保留与清理

保留期由 train 模块的一个项目级维护循环执行，周期为 `cleanup-interval`。每轮清理在独立事务里分批删除，每批最多 1000 行，避免长时间占用 SQLite 写锁；清理失败写日志并在下个周期重试，不改变火车状态。

1. 删除 `ended` 早于 `now - history-retention` 的 `landed` 或 `voided` 合并段，并级联删除它们的 `runs`、`check_runs`、`failures`。
2. 删除 `finished` 早于 `now - history-retention` 且 `status` 为 `done` 或 `failed` 的 `actions`；`pending` 动作永不删除。
3. 删除 `at` 早于 `now - event-retention` 的 `events`；同一事务里按 `repo`、`target` 汇总本批删除的最大事件 id，把每个受影响 target 的 `cleaned_event_id` 更新为原值与此 id 中较大的一个。
4. 未落地合并段、它们关联的 `runs` 与 `check_runs`、`targets` 记录永不删除。备份文件由 host 的 `host.backup-keep` 单独清理。

`targets.cleaned_event_id` 记录该 target 已被清理事件的最大 id，新登记的 target 为 0；旧数据库升级时，有保留事件的 target 取最小事件 id 减一，没有保留事件的 target 取 `last_cursor`。`train.events` 在 `since` 小于该值时返回 `cursor-expired` 410：`oldest_supported_cursor` 等于该值，`latest_cursor` 取 `targets.last_cursor`；`since` 等于或大于该值不过期，没有事件时也一样；`since` 大于 `latest_cursor` 仍返回 `invalid-request`。`train.event` 订阅把位置不在 `[cleaned_event_id, last_cursor]` 内的 `after` 按未知、过期或超前处理，返回 `Truncated: true` 与 `Cursor: max(cleaned_event_id, F)`，不返回 410；`after == cleaned_event_id` 仍然有效。target 失效后又恢复时该值保留。应答附 `oldest_supported_cursor` 与 `latest_cursor`，调用方用 `train.status` 的 cursor 从当前视图重新开始。observe.changes 透传该错误。

升级时的回填取保守值，原因是升级时无法知道旧版本是否清理过事件；这个值等于升级前的判断，升级后最多多报一次 `cursor-expired`，但不会掩盖真实的丢失。已知限制：升级前最后一次清理若删除了时间较早、id 较大的一条事件，同时保留了时间较晚、id 较小的一条事件，两条时间与 id 不同序的事件就跨过了这次清理，回填值会小于实际清理位置；`since` 落在回填值与实际清理位置之间时不会返回 `cursor-expired`，那一次丢失可能不被发现。回滚到旧版本后再升级时，旧版本清理事件不更新该列，重新升级前需对每个 target 再执行一次保守回填，取 `cleaned_event_id` 当前值与保守值中的较大者；保守值在有保留事件时取最小事件 id 减一，没有保留事件时取 `last_cursor`。

### 事件

事件类型为 `segment_accepted`、`segment_retry_requested`、`run_started`、`run_finished`、`segment_failed`、`segment_passed`、`segment_voided`、`segment_landed`、`target_breakage_opened`、`target_breakage_closed`、`target_paused`、`target_resumed`、`target_changed_externally`、`target_missing`。

| 事件 | 触发 | payload 要点 | 用途 |
|---|---|---|---|
| `segment_accepted` | `train.submit` 校验通过，合并段写入 `accepted` | `segment_id`、`kind`、`branch`、`base`、`head`、`tag`、`requested_by`；urgent 时另有 `reason` 与 `voided_segments` | 提交已接收；urgent 时同时告知取消的后续合并段 |
| `segment_retry_requested` | `train.retry` 接受重跑请求 | `segment_id`、`requested_by`、`run_ids` | 记录一次重试操作；一次操作重跑多个 run 仍只有一条 |
| `run_started` | tick 或 run 跟踪循环首次观察到属于该合并段的 required workflow run 或新的 run attempt | `segment_id`、`run_id`、`run_url`、`trigger`（`initial` 或 `retry`）、`started_at`（取 GitHub run 的开始时间） | 合并段进入检查；用 `run_url` 查看日志；check request 已创建但尚无 run 时不发此事件；作废段查找在 `segment_voided` 之后发现新 run 时由 run 跟踪循环追加（失败段重试回到 `checking` 后新 attempt 的 `run_started` 另计） |
| `run_finished` | 对应 run 的 attempt 完成，或 run 跟踪循环补记其完成 | `segment_id`、`run_id`、`run_url`、`verdict`、`conclusion`、`started_at`、`ended_at`、`failed_jobs`、`failed_tests` | 记录原始运行结果；合并段状态由后续事件给出；可能晚于合并段的判定、落地或作废 |
| `segment_failed` | required checks 失败，合并段进入 `failed` | `segment_id`、`run_ids`、`failure`，含按失败检查项分组的证据、diff 文件与尝试次数 | 合并段等待 retry、accept 或 cancel |
| `segment_passed` | 检查通过，或 `train.accept` 后回到 `passed`，或重跑通过 | `segment_id`、`run_ids`、`accepted_failure`、`reason` | 检查阶段结束，等待前序合并段落地 |
| `segment_voided` | 取消、urgent 插入、失败超时、target 外部改动、target 缺失、分支内容变化、前序合并段失效 | `segment_id`、`reason`（`cancelled`、`superseded`、`timeout`、`target_changed`、`urgent_insert`、`branch_changed`、`target_missing`）、`reason_detail`、`by`、`next_base` | 合并段已作废；按 `next_base` 重新提交 |
| `segment_landed` | 前序全部落地，且推送成功或 tick 核实 target head 等于或包含该合并段 head | `segment_id`、`target`、`base`、`head`、`landed_at`、`duration_seconds` | 内容已进入 target，生命周期结束 |
| `target_breakage_opened` | target head 自身检查失败 | `target`、`since`、`failing`、`last_passed` | 暂停普通提交，准备 urgent 修复 |
| `target_breakage_closed` | 修复落地且 target 检查重新通过 | `target`、`since`、`closed_at`、`fixed_by`（含 `segment_id` 与 `head`） | 恢复正常接收与调度 |
| `target_paused` | `train.pause` 停止接收与调度 | `target`、`since`、`reason`、`requested_by` | 人工冻结；已在检查的合并段继续 |
| `target_resumed` | `train.resume` 解除手动暂停 | `target`、`since`、`reason`、`requested_by` | 恢复接收与调度 |
| `target_changed_externally` | tick 核实后判定 target head 发生外部直接改动，即不等于 `last_landed_head` 且不属于本服务自己的落地 | `target`、`previous_head`、`new_head`、`voided_segments` | 所有未落地合并段失效，按新的 target head 重新提交 |
| `target_missing` | tick 读到 target 分支不存在 | `target`、`last_head`、`voided_segments` | target 失效，HTTP watcher 关闭、事件订阅先送 `target_missing` 再结束、未落地段作废、记录保留 |

段级事件的 payload 带 `segment_id`、`branch`、`head` 等定位字段，调用方据此更新自己的记录。每条事件的 payload 另带整数 `schema_version`，当前为 1；同一主版本只追加字段与事件类型，删除、改名或改变语义进入新的主版本。断枝事件与 `target_changed_externally` 是 target 级事件，用 `target` 与相关 commit 定位，不带 `segment_id`。

检查中结束的 run 在同一 tick 内先发 `run_finished`，再发 `segment_failed` 或 `segment_passed`；`run_finished` 也可能晚于段的判定、落地或作废，由 run 跟踪循环追加；`run_started` 由 run 跟踪循环在作废段查找中追加时，可能晚于 `segment_voided`。`segment_voided` 每个作废合并段一条；urgent 插入时，插入点之后的合并段都用 `reason=urgent_insert`。事件追加写入；`train.event` 订阅在事件提交后经 actor 唤醒读取并投递给订阅者，HTTP `train.watch` 把事件排入各 watcher 的 64 帧缓冲，`train.events` 按 cursor 回读增量。订阅默认发送完整事件，超过 16 KiB 时按 `train.event` 一节裁剪并带 `details_omitted: true`，完整事件仍留在 `events` 表与 `train.events`。每条事件的 `at` 取写入该事件的事务时间，按 `id` 顺序不倒退。tick 记录的 `observed_at` 是这一轮开始读 target head 的时间，可能早于同一轮写入的事件；落地写入的 `observed_at` 取该提交的事务时间。

事件负载预算：`reason` 与 `reason_detail` 最大 1024 字节，超过的请求返回 `invalid-request`；`failure.diff_files` 最多 100 条并附 `diff_file_count`，完整列表留在 `failures` 表；单条事件 JSON 控制在 256 KiB 以内。`mcp.max-event-bytes`（默认 1 MiB）继续作为 speed 侧最外层保护，订阅载荷在发送前另按 16 KiB 裁剪。

`segment_voided` 的字段取值统一如下：`by` 取触发方的 `requested_by`（`cancel`、urgent 插入），自动路径为 `system`；`reason_detail` 对调用方请求取请求里的 `reason`，自动路径为空字符串；同一次级联作废的所有事件携带相同的最终 `next_base`（`cancel`、`timeout`、`branch_changed` 为前一个未落地段 head 或 target head；`urgent_insert` 为 urgent 段 head；`target_changed` 为新 target head）。

### 数据库迁移

模块拥有 `targets`、`segments`、`runs`、`check_runs`、`failures`、`actions`、`events` 七张表，迁移随模块声明，由 speed 的 db 模块执行。

### 稳定性

operation 的路径、请求字段、应答字段与事件类型是对外契约，改变它们要同时更新调用方。`train.event` 的类型名、Title、参数 schema、载荷裁剪字段、Guard 与游标语义，以及 HTTP `train.watch` 的保留路径与媒体类型，同属对外契约。删除 MCP 工具 `train.watch` 是不兼容变化，调用方改用 `train.event` 订阅或 HTTP SSE 入口。配置键同样是对外契约。`internal/train` 的 Go 类型与包内函数不承诺稳定，只有 speed 能看到的 `core.Module`、`http.Spec`、`events.Type`、`events.Registry` 登记与迁移声明是模块边界。

## 依赖

| 依赖 | 用途 | 约束 |
|---|---|---|
| speed `config` | 读取 `train.*` 与 `http`、`mcp`、`db` 配置 | 只读，启动时读取；修改后重启生效 |
| speed `log` | 运行日志 | 写入项目的 `.merge-train/logs/` |
| speed `db` 与 `db.sqlite` | 连接、迁移、事务 | 模块只使用交付的 `*gorm.DB` |
| speed `http` | 注册 operation 与路由 | 不直接监听 |
| speed `mcp/events` | 声明 `train.event` 事件类型，可选依赖 `events.Registry` 登记事件来源 | Registry 缺席时跳过来源登记，服务照常运行；`events/list` 与 `events/stream` 的协议、订阅流与错误帧由 speed mcp 提供 |
| git 命令行 | `ls-remote`、`fetch`、`merge-base`、`rev-list`、`diff` | 只读与图关系判断；校验与对账时已 fetch `base` 与 `head`，`diff --name-only` 用于失败证据；diff 失败记日志并返回空列表，不改变失败判定；不构建合并段，不 push |
| github 模块 | 按 required checks 过滤的 check-runs、commit statuses、workflow runs 与 job，refs、pull request、actions、runners、job 日志与 run 取消 | 由 github 封装；凭据只在服务进程内 |
| 时钟接口 | 记录时间与退避 | 测试注入 |
| 指标记录接口 | 记录 tick 耗时等进程内直方图 | 宿主注入；不持久化，重启归零 |

依赖方向符合[架构](../architecture.md)的不变量：`train` 依赖 speed 的入口与存储模块，反向不成立；项目仓库与 GitHub 是进程外边界，所有写入都先有 `actions` 意图记录。

## UML 图

### 实体关系

```mermaid
classDiagram
    class Target {
        +string Repo
        +string Name
        +string NextBase
        +string LastLandedHead
        +time BrokenAt
        +bool Paused
    }
    class Segment {
        +int ID
        +string Branch
        +string Kind
        +string Base
        +string Head
        +string Tag
        +string RequestedBy
        +string State
        +int CheckPR
    }
    class Run {
        +int ID
        +string Verdict
        +string URL
    }
    class Action {
        +int ID
        +string Kind
        +string Status
    }
    Target "1" --> "*" Segment
    Segment "1" --> "*" Run
    Segment "1" --> "*" Action
```

一个 target 拥有多个合并段，合并段 id 是接收顺序。合并段拥有检查运行、失败证据与动作记录。target 的 `next_base` 指向最后一个未落地合并段，`last_landed_head` 是发现外部改动的基线。

### 合并段生命周期

```mermaid
stateDiagram-v2
    [*] --> accepted: train.submit 接收
    accepted --> checking: 资源足够，创建 check request
    accepted --> voided: cancel、urgent 插入、target 缺失或外部变化
    checking --> passed: 检查运行通过
    checking --> failed: 检查运行失败
    checking --> voided: cancel、urgent 插入、分支变化、target 缺失或外部变化
    failed --> voided: cancel、超时、前序作废、urgent 插入、target 缺失或外部变化
    failed --> checking: retry
    failed --> passed: accept
    passed --> landed: 所有未作废的前序合并段已落地并快进
    passed --> voided: cancel、前序作废、urgent 插入、分支变化、target 缺失或外部变化
    landed --> [*]
    voided --> [*]
```

合并段有 `accepted`、`checking`、`passed`、`failed`、`landed`、`voided` 六个状态。`failed` 表示检查失败后等待调用方选择 retry、accept 或 cancel。合并段进入 `landed` 或 `voided` 后结束，`ended` 在同一事务里写入。

### 一次提交与检查

```mermaid
sequenceDiagram
    participant S as 会话
    participant O as train operation
    participant A as target actor
    participant T as 对账 tick
    participant G as 项目 git
    participant GH as GitHub
    participant DB as SQLite
    S->>O: train.status(target)
    O->>DB: 只读事务读快照
    DB-->>O: target_head, next_base, segments
    O-->>S: target_head, next_base, segments
    S->>G: 从 next_base 构建合并段，rebase 工作分支
    S->>GH: push 合并段分支
    S->>O: train.submit(base, head, branch)
    O->>GH: 读 target 与合并段分支 head
    O->>DB: 只读事务读快照并判定
    O->>G: git 线性校验，缺少提交时 fetch
    O->>A: 送交接收任务
    A->>DB: 写事务重读并判定，写 segments、next_base 与事件
    A-->>O: segment_id, state=accepted
    O-->>S: segment_id, state=accepted
    A->>GH: 创建 check request
    loop 每个 tick
        T->>GH: 按 required checks 查询 check-runs、commit statuses 与 workflow runs
        GH-->>T: 状态与结论
        T->>A: 提交检查记录与状态
        A->>DB: 写事务重读后写检查运行记录与事件
    end
    T->>A: 认领落地，提交 land 意图与 unknown_at
    A->>DB: 写事务写 actions（pending）
    T->>GH: 在 actor 之外推送 target（30 秒时限）
    GH-->>T: 推送结果
    T->>A: 记录推送结果
    A->>DB: 写事务更新 segments(landed) 与事件
```

会话构建合并段与服务检查是两段独立的路径；会话经服务端的 `train.status` operation 读取 SQLite 快照，不经过 target actor。`train.submit` 的远端 head 读取、快照判定与 git 线性校验在 operation 中执行，接收任务交给 target actor 在一个写事务里重新判定并写入。服务在构建与检查阶段只读取合并段分支做校验，不修改它；合并段落地后删除分支。target 分支只在检查通过且前序合并段全部落地之后更新。tick 在 actor 之外查询 GitHub 并执行落地推送，落地的认领与记录经 actor 的事务提交，落地状态由这些事务写入。

## 核心数据结构

### 数据表

| 表 | 关键列 | 说明 |
|---|---|---|
| `targets` | `repo, target, next_base, last_landed_head, last_cursor, cleaned_event_id, invalid_at, broken_at, broken_head, fix_segment_id, paused, updated` | 每个 target 一行。`next_base` 是最后一个未落地合并段的 head；`last_cursor` 是该 target 最近一条事件的 id；`cleaned_event_id` 是该 target 已被清理事件的最大 id，新 target 为 0；`invalid_at` 非空表示远端分支缺失、记录无效；`broken_head` 是断枝打开时的 target head；`fix_segment_id` 是断枝期间最近一次落地的合并段 id |
| `segments` | `id, repo, target, branch, kind, base, head, tag, requested_by, state, check_pr, accepted_at, ended, why` | 合并段记录。`id` 自增，即接收顺序；`kind` 为 `segment` 或 `urgent`；`why` 是取消或作废请求给出的自由文本原因 |
| `runs` | `id, segment_id, github_run_id, run_attempt, url, started, ended, verdict, demand_json` | 每个包含 required check 的检查运行与重跑一行；无关 workflow 的 run 不记录 |
| `check_runs` | `id, run_id, check_run_id, name, app_id, conclusion, started, completed` | 每个关联 run 的 check-run 一行，按 `check_run_id` 去重；时间取 GitHub 的时间，用于 job 耗时与慢检查统计 |
| `failures` | `id, segment_id, run_id NULL, source, check_name, app_id, context, test, job, conclusion, state, log_url, target_url, evidence` | 失败证据，不判断类别；`run_id` 允许为空以容纳 commit status 失败 |
| `actions` | `id, repo, target, kind, intent, result, status, created, finished` | 外部动作的意图与结果。`kind` 取 `create_check_request`、`close_check_request`、`delete_branch`、`land`、`cancel_run`、`rerun_failed_jobs`；`intent` 记录目标标识（如 run id、branch、sha、重跑前 attempt），`result` 记录确认结果 |
| `events` | `id, repo, target, at, type, payload` | 追加写的事件流 |

`segments.ended` 非空当且仅当 `state` 为 `landed` 或 `voided`。未落地合并段按 `id` 升序排列，`targets.next_base` 等于最后一个未落地合并段的 `head`；全部落地时等于 `last_landed_head`。`actions` 的 `status` 为 `pending`、`done` 或 `failed`，恢复时只重新对账 `pending`。

`events.id` 使用 `INTEGER PRIMARY KEY AUTOINCREMENT`，删除旧事件后序列不回退。追加事件时在同一事务里更新 `targets.last_cursor`；它也是 `train.status.cursor`、`train.event` 订阅 `Latest` 起始位置、HTTP `train.watch` ready cursor 与 `train.events.latest_cursor` 的唯一来源。`events.id` 的十进制字符串即订阅的 `eventId` 与游标，跨重启有效。事件清理不修改 `last_cursor`，但在同一事务里推进该 target 的 `cleaned_event_id`；它是 `train.events` 的 `oldest_supported_cursor`，也是 `train.event` 订阅判断已知位置的左边界，`after < cleaned_event_id` 时返回 `Truncated`；`train.events` 在 `since` 小于它时返回 `cursor-expired`。订阅只读取现有 `events` 与 `targets` 列，无新增迁移。

约束与索引：

- `targets` 唯一键 `(repo, target)`。
- `segments` 主键 `id`；对未结束行建部分唯一索引 `(repo, branch) WHERE ended IS NULL`，保证同一分支跨 target 只有一个未落地合并段；普通索引 `(target, state, id)` 与 `(ended)`。
- `runs` 主键 `id`；唯一键 `(github_run_id, run_attempt)`；外键 `segment_id → segments.id ON DELETE CASCADE`；索引 `(segment_id)`、`(started)`、`(ended)`。
- `check_runs` 主键 `id`；唯一键 `(run_id, check_run_id)`；外键 `run_id → runs.id ON DELETE CASCADE`；索引 `(name, completed)`。
- `failures` 的 `run_id` 可为空，外键 `run_id → runs.id ON DELETE CASCADE`；索引 `(run_id)`、`(segment_id)`。
- `actions` 普通索引 `(status, created)`；不设外键，外部动作可以跨合并段。
- `events` 主键 `id` 为 `INTEGER PRIMARY KEY AUTOINCREMENT`；索引 `(target, id)` 与 `(at)`，分别服务 cursor 读取与保留期清理。
- 连接启用 `foreign_keys=1`（DSN 已包含），清理依靠级联删除子表。迁移只增不改：初始迁移建立全部表与索引，每次结构变化新增一个迁移文件，不写回滚迁移；升级前的备份由 host 模块负责。

### 状态一览

| 状态 | 一句话含义 | 服务在做什么 | 直觉画面 |
|---|---|---|---|
| 已接收 | 通过了线性校验，等待检查资源。 | 按接受顺序与资源可用量决定何时启动检查。 | 合并段已挂上合并火车，等待检测。 |
| 检查中 | 检查运行在跑或等待 GitHub 返回。 | 轮询 check-runs 与 workflow runs，写检查运行记录。 | 合并段停在检测线上。 |
| 已通过 | 检查通过，等待前序合并段落地。 | 等待前序落地，检查 target 基线。 | 检测合格，排队等发车。 |
| 已失败 | 检查失败，等待调用方选择 retry、accept 或 cancel。 | 收集失败证据并暂停该合并段。 | 检测亮红灯，等待判定。 |
| 已落地 | target 已快进到合并段头。 | 清理 check request 与合并段分支。 | 合并段已并入干线。 |
| 已作废 | 合并段已放弃。 | 后续合并段一并作废，下一基点回退。 | 合并段退回编组区。 |

## 核心算法与流程

### 走查

初始状态：target `main` 的 head 为 `T0`，下一基点为 `T0`，没有未落地合并段。

1. 会话 A 调用 `train.status`，得到 `target_head=T0`、`next_base=T0`。
2. 会话 A 从 `T0` 构建合并段分支，把工作分支 rebase 到 `T0`，推送，得到 head `A1`。
3. 会话 A 调用 `train.submit(target=main, branch=segment/a, base=T0, head=A1)`。服务校验通过，写入合并段 1，状态 `accepted`，`next_base=A1`，事件 `segment_accepted`。
4. 会话 B 在 A 提交后查询 `train.status`，得到 `next_base=A1`。B 从 `A1` 构建合并段，head 为 `B1`，提交。服务接收合并段 2，`next_base=B1`。
5. 资源足够，合并段 1 启动检查，状态 `checking`，创建 check request。
6. 检查通过，合并段 1 状态 `passed`。target head 仍为 `T0`，等于合并段 1 的 base，服务用 `sha=A1`、`force=false` 更新 target，合并段 1 状态 `landed`，事件 `segment_landed`。
7. 合并段 2 的检查通过，target head 为 `A1`，等于它的 base，服务更新 target 到 `B1`，合并段 2 状态 `landed`，事件 `segment_landed`。

并发冲突：会话 B 若在 A 提交前查询到 `next_base=T0`，提交 `base=T0` 的合并段。A 先接收后，B 的提交返回 409，带 `next_base=A1`。B 基于 `A1` 重新构建 head `B2`，再次提交，服务接收。

### 一个 tick

作废一个已有检查运行的合并段统一包含三步：经 `github.CancelRun` 停止它的检查运行，经 `github.CloseCheckRequest` 关闭它的 check request，然后把状态改为 `voided`、写 `ended` 并追加 `segment_voided` 事件。`CancelRun` 以 workflow run 为单位，同 run 内不属于 required check 的 job 也随运行停止；服务只取消关联到该合并段的 run，不取消无关 workflow 的 run。尚未启动检查的合并段没有前两步。作废不删除分支，作废合并段的分支由调用方删除。作废之后 10 分钟内才出现的 run 由 run 跟踪循环取消，见“判定之后的检查运行”。

tick 取得 target 的工作锁后按固定顺序执行，每次写入是 actor 的一个事务：

1. 记下读取开始时间后读远端 target head。target 分支不存在时写入 `targets.invalid_at`，关闭该 target 的全部 HTTP watcher 并唤醒 `train.event` 订阅，按统一作废清理作废所有未落地合并段（`reason=target_missing`），释放全部资源预约，追加 `target_missing` 事件，停止后续步骤；事件订阅先读完剩余事件（含 `target_missing`）再以 `terminated` 结束。第一个未落地合并段是 `passed` 且存在 pending `land` 意图时，该段称为落地结果未定。tick 先在写事务之外读取 target 行、第一个未落地合并段与该 `land` 意图；需要判断祖先关系时也在事务之外完成，优先使用本地 `git merge-base --is-ancestor`，缺少本地对象或出错时调用 `github.CompareCommits`，总时限 15 秒。随后开写事务，重新读取这三项并取事务内的时间；段的 id 与 `head`、意图的 id 与 `unknown_at`、`last_landed_head` 中任何一项与判断祖先关系时不同，本轮不写数据、返回无错误，下一轮重新判断。写事务内不运行 git，也不访问 GitHub。按读到的 head 处理：

   | 读到的 target head | 处理 |
   |---|---|
   | 等于第一个未落地且 `passed` 的合并段的 head，不论有没有意图、是否暂停 | 在同一个事务里写 `target_head` 并记 `landed`，复用 `completeLandingTx`，然后继续本轮；没有意图但 head 恰好等于该段 head 时同样处理 |
   | 等于 `last_landed_head`，有落地结果未定的合并段 | 读取开始时间距 `unknown_at` 满 45 秒时把意图记为 `failed`、`error_kind=unconfirmed`，本轮落地阶段可以重新写意图再推；不满时意图保持 pending，本轮落地阶段沿用它再推一次 |
   | 其他值，没有落地结果未定的合并段 | 按外部直接改动处理：作废所有未落地合并段，每段追加 `segment_voided`、`reason=target_changed`，`next_base` 与 `last_landed_head` 设为新的 target head，事件 `target_changed_externally` |
   | 其他值，且包含段的 head | 在同一个事务里先记 `landed`，再按外部改动处理；`target_changed_externally` 的 `previous_head` 是段的 head，`voided_segments` 不含该段 |
   | 其他值，且与段的 head 分叉 | 意图记 `failed`、`error_kind=unconfirmed`，按外部改动处理 |
   | 其他值，是段的 head 的祖先，或者判断不了 | 不满 45 秒时本轮到此结束，返回无错误并写 WARN；满 45 秒时意图记 `failed`、`error_kind=unconfirmed`，按外部改动处理并写 WARN |

   读取得到的 `observed_at` 与传给后续阶段的 `tickState` 的 `At`、`ObservedAt` 都用读 target head 的开始时间；写入 `observed_at` 时只增不减，已有的值更晚就保留。事件的 `at`、作废时间与落地写入的 `observed_at` 用事务内的时间；`failure-timeout` 的比较使用本轮读取开始时间。一个事务里写多个事件时使用同一个事务内的时间，顺序为 `segment_landed`、`segment_voided`、`target_changed_externally`。记 `landed` 后释放资源预约并唤醒清理动作。
2. 对每节未落地合并段查远端分支 head。分支不存在或与记录的 `head` 不同时，作废该合并段与后续合并段；该段 `reason=branch_changed`，后续段 `reason=superseded`；`next_base` 回退，每段追加 `segment_voided`。落地结果未定的合并段遇到分支不存在或 head 不符时，本轮既不作废也不推送，继续检查后面的合并段；意图结束后按 `branch_changed` 作废。
3. 对 `checking` 合并段按 required checks 身份查询 check request head 的 check-runs、commit statuses 与 workflow runs，只把 required check 及其所属 run、check-run 记录与 job 写入检查运行记录与 `check_runs` 表；`All=true` 时取全部检查。每个首次观察到的 required workflow run 或新 attempt 追加一条 `run_started` 事件。检查轮询提交观察时，若对应 run 行在库里已经有 `ended` 且这次观察没有结束它，就不再为该 run 所属 check suite 插入或更新 `check_runs` 行；任何后续观察都不能把 `completed` 已有值的行改回未完成。
4. 判定检查运行。任一 required check 尚未完成时保持 `checking`；全部完成后，全部通过则 `passed`，任一失败则 `failed` 并写入失败证据，追加 `segment_failed` 事件。
5. 处理失败动作：`failed` 合并段等待调用方选择 retry、accept 或 cancel；超过 `failure-timeout` 时按上文的作废清理作废该段与所有后续合并段，每段 `reason=timeout`，下一基点回退。
6. 落地队首的 `passed` 合并段，分认领、推送、记录三步。target 暂停时不落地。认领是一次 actor 提交，重新检查落地条件并写入或沿用 `land` 意图与事务内的 `unknown_at`；推送在 actor 之外，在推送时限内以 `force=false` 更新 ref；记录是另一次 actor 提交，按“落地”一节的规则写入推送结果。认领与记录两次提交在 actor 里。结果为未知时意图保持 pending，本轮不报错。成功后写 `landed`，清理资源，更新 `next_base` 与 `last_landed_head`；若 target 处于断枝，同时把 `fix_segment_id` 设为该合并段 id。
7. 检查 target head 自身的 completed checks。失败时直接进入断枝，写入 `targets.broken_at`、`broken_head` 与失败详情，清除 `fix_segment_id`，暂停接收，追加 `target_breakage_opened` 事件；只有 target head 已从 `broken_head` 前进（期间有一次合并段落地）且新 head 的 required checks 全部完成并通过时关闭断枝，`fixed_by` 取最近落地段 `fix_segment_id` 与该 target head，追加 `target_breakage_closed` 事件并清除 `broken_head` 与 `fix_segment_id`。
8. 调度检查：把待启动的 `accepted` 合并段提交给资源仲裁者；target 暂停时全部等待，target 断枝时只有 `kind=urgent` 的合并段参与准入，普通合并段等待断枝恢复。仲裁者按项目级容量与预约放行，被放行的段启动检查并改为 `checking`，未被放行的段保持 `accepted` 并记录资源阻塞。接收合并段之后单独执行这一步；恢复 target、接受合并段和取消合并段之后不执行。单独执行时只使用已记录的 target 状态与容量快照，不执行第 1、2、7 步；外部改动、分支变化或断枝在 tick 观察到之前，合并段可能先启动一次检查；断枝打开后，已在检查的普通合并段仍继续检查与落地。
9. 各步的写入分别在事务中提交，追加事件并刷新观测快照。
10. 轮末清理：不属于第一个未落地且 `passed` 的合并段的 pending `land` 意图，段已 `landed` 的记 `done`，其余记 `failed`、`error_kind=segment-ended`；无法解析的意图同样记 `failed`、`segment-ended`。作废合并段时已在同一个事务里结束该段的 `land` 意图。

每次 tick 从取得工作锁到结束的耗时记录到进程内直方图 `merge_train_tick_duration_seconds`，标签为 `target`。

### 线性校验

`train.submit` 在接收前执行：

1. 普通模式下 `base` 等于 `targets.next_base`；urgent 模式下 `base` 是 target head 或某个未落地合并段的 head。
2. 远端 `branch` 的 head 等于请求的 `head`。
3. `git merge-base --is-ancestor <base> <head>` 成立。
4. `git rev-list --merges <base>..<head>` 为空，路径上没有 merge commit。
5. 同一 `branch` 没有未落地合并段。

服务只读取远端分支并做图关系判断，不修改合并段内容。远端 head 与线性关系在 target actor 之外校验；校验期间同一 target 的暂停、取消与其他提交不再等待。接收时 target actor 在一个写事务里重新读取并检查下一基点、容量、暂停、断枝与同名分支，通过后在同一事务里写入合并段、下一基点与事件。校验期间下一基点已变的提交返回 409 `base is stale`，应答带新的 `next_base` 与 `current_target_head`。

### 检查判定

服务读取 target 分支的 branch protection 与 rulesets，取两者 required status checks 的并集；来源返回 404，或返回 403 且消息精确匹配 GitHub 套餐不可用文案时，视为该来源未声明。没有保护规则时，check request 上的所有检查都算必须通过。

合并段的检查读取 check request head 上的检查。`All=true` 时 `CheckRuns` 以空过滤读取 head 上的全部 check-run；声明了 required checks 时，`CheckRuns` 同样以空过滤读取全部 check-run，服务先按本段 required checks 的 context 与 app 身份保留候选，再按检查请求分支过滤，最后取每个身份最新一条。整次判定的 `CheckRuns` 读取由按身份逐个请求变为一次全量读取，多页时按页请求；超过 `maxCheckRunsPerCommit` 时沿用全量读取的错误。`CommitStatuses` 只取未绑定 app 的 required check 的 context，没有这类检查且 `All=true` 不成立时不调用。`WorkflowRuns` 按 head 与候选 check-run 的 `CheckSuiteID` 过滤，不按 pull request 或事件名限定，结果用于确认每个 check suite 的 `HeadBranch` 并作为检查运行观察的来源；合并段有非空检查请求分支且存在候选 check-run 时，每次判定读取一次并复用，即使 commit status 时间更新也不跳过，没有候选 check-run 时不调用。绑定 app 的 required check 只由 `AppID` 相同的 check-run 满足；未绑定 app 的 required check 可由同名 commit status 满足，同一 context 取 `CreatedAt` 最新一条，与 check-run 比较时只使用本分支保留下来的 check-run；没有保护规则时 commit status 也计入必须通过的检查。

合并段判定在分支过滤完成后才做最新检查选择、commit status 覆盖比较、outcomes 与失败证据。判定采用所属 check suite 的 workflow run `HeadBranch` 等于检查请求分支的 check-run，也采用没有关联 workflow run 或所属运行 `HeadBranch` 为空的 check-run；同一 head 上其他分支的 check suite 的 check-run 在判定前剔除，不参与判定，不写入检查运行记录，不进入失败证据，其 workflow run 与 job 也不进入观察记录或待完成运行。分支归属优先于 pull request 关联：`HeadBranch` 等于检查请求分支的运行即使 `PullRequests` 列表不含当前检查请求也保留并观察，`PullRequests` 只在 `HeadBranch` 为空时作为回退条件；这类同分支运行的 `RunJobs` 可能多读取一次。检查请求上无关 workflow 产生的 check-run、commit status、run 与 job 不参与判定，不写入检查运行记录，不进入失败证据，服务也不重跑或取消它们。失败证据只取 required check 对应的失败检查与 job；同一个 run 内的其他 job 不写入证据。`WorkflowRuns` 请求失败时判定返回错误，本轮保持原状态。

`All=true` 时，判定还要求关联的 workflow run 全部 `completed`。任一关联 workflow run 的 `status` 不是 `completed`（如 `queued`、`in_progress`、`waiting`）时保持 `checking`，即使已出现的 check-run 与 commit status 全部成功；未完成的 workflow run 计入待完成检查数与待完成名称，名称取 workflow run 名，为空时取 `workflow run <id>`，同一 workflow run 只计一次。关联 workflow run 全部 `completed` 后按全部 check-run 与 commit status 判定，全部成功为 `passed`，任一失败为 `failed`；workflow run 的 `conclusion` 不参与判定，check-run 的结论按原有规则处理。声明了 required checks 时只看必需的检查，必需检查全部完成并成功即 `passed`，不等待同一 workflow run 中的其他作业。这条规则处理 GitHub 按作业依赖延迟创建 check-run 的情况：先完成的作业已产生成功 check-run，依赖它的作业的 check-run 稍后才会出现，期间只有关联 workflow run 的未完成状态表明检查尚未齐全。

target head 的检查采用相同的身份规则。声明了 required checks 时 `CheckRuns` 按每个 required check 的身份查询 `filter=latest`，按身份判定，不因触发事件排除；检查运行的 job 与失败证据只映射到 `push` 事件触发的 run。没有保护规则（`All=true`）时，只保留由 `push` 事件 run 的 check suite 关联的 check-run，加上该 commit 上的全部 commit status；`schedule`、`workflow_dispatch`、`release` 等其他事件的 run 及其 check-run 不参与断枝判定。项目在 target 上运行的其他 push workflow 仍在这份全量集合中；项目要排除它们，需要在分支保护或 ruleset 声明 required checks。非 Actions app 的 check-run 没有 workflow run，在 `All=true` 时不归入 push 触发集合；声明为 required check 时按身份参与判定。pending 或 in_progress 不改变断枝状态，只有 completed 失败才开断枝。`All=true` 时关联的 push workflow run 未完成时判定保持 `checking`，不开也不关断枝，全部 `completed` 后再按全部检查判定；声明了 required checks 时只看必需的检查，不等待同一 workflow run 中的其他作业。target head 同样按这条规则处理 GitHub 按作业依赖延迟创建 check-run 的情况。

全部 required check 完成，且 `All=true` 时关联 workflow run 也全部 `completed` 后，才判定：全部通过时合并段 `passed`，任一失败进入 `failed`，仍有未完成时保持 `checking`（REQ-checking-003）。超时由项目 workflow 的 `timeout-minutes` 决定，GitHub 返回 `timed_out`，服务按失败处理。

### 判定之后的检查运行

检查判定之后仍有两件事要由项目级 run 跟踪循环完成：补记判定之后才结束的 run 的结束时间，取消段作废之后才出现的 run。循环是项目级的，一个服务一个，所有 target 共用；它不放进 tick，因为 tick 里的请求会推迟判定与落地，而周期 tick 在一个协程里逐个处理 target，一个请求变慢会推迟所有 target。循环在 actor 之外访问 GitHub，写入时经 actor 提交一次，在事务里重新检查它依赖的行；取得 actor 只用 `actorByTarget`，不用 `ensureActor`，没有 actor 时跳过这一项，不做查询也不读取 GitHub。到期表与下次查询时间只放在进程内存里，不写数据库。

run 跟踪循环按下面的期限与间隔查询：

| 名称 | 取值 | 从什么时候算起 |
|---|---|---|
| 跟踪期限 | 24 小时 | run 的 `started`；它为空时用段的 `accepted_at` |
| 跟踪间隔 | run 已开始时长的十分之一，最短是 `train.poll-interval`，最长是 10 分钟；`train.poll-interval` 大于 10 分钟时取 `train.poll-interval` | 上一次查询 |
| 查找期限 | 10 分钟 | 段的 `ended` |
| 查找间隔 | 1 分钟；`train.poll-interval` 更大时取 `train.poll-interval` | 段的 `ended`：按间隔对齐，超过查找期限时截到期限，期限之后不再查找 |
| 每轮上限 | 5 项 | 一个 run 的一次查询算一项，一个作废段的一次查找算一项 |

run 跟踪的候选是 `ended` 为空、所属段属于本项目且 target 已登记并有效、在跟踪期限之内，并且段的状态不是 `checking` 或同一 `github_run_id` 已有更大的 `run_attempt` 的 `runs` 行。每一轮把新出现的候选立即排期，到期项按到期时间升序最多取 5 项。run 项每处理一项不论结果都从处理完的时间起按跟踪间隔重新排期；作废段项按段 `ended` 对齐到查找间隔，首轮之后的下一次查找可能不足一个查找间隔，下一次对齐点超过查找期限时截到期限，期限之后不再查找。循环读取每个 attempt 的当前状态，读到 attempt 已结束时在事务里重新读取该行，`ended` 仍为空才写入结束时间、判定与结论，并追加一条 `run_finished`；`failed_jobs` 与 `failed_tests` 取该行已有值，不再读取 job 与日志。一个 attempt 的结束是事实，段这时回到 `checking` 也照样补记。读不到 actor 或提交返回 actor 已停止时重新排期，不写日志；`not-found` 在本进程内不再查询并写 INFO；其他错误写 WARN 并结束本轮，未处理的项下一轮再处理。`run_started` 与 `run_finished` 的含义仍是观察到 run 开始与 attempt 完成，与段是否已经结束无关，载荷不变。

处理 run 项时先确认目标有 actor；没有 actor 时静默重新排期，不查询 `check_runs`，也不读取 GitHub。有 actor 且 attempt 已结束时，run 跟踪先用只读查询查看这条 run 的 `check_runs` 行有没有 `completed` 为空的行。没有这样的行时不读取 GitHub 的 check-run，行为与上面相同；有未完成的行且 `HeadSHA` 非空时，按 `HeadSHA` 不带过滤读取该提交的全部 check-run。读取失败（包括 `not-found`）时写 WARN `train run follow-up failed`，重新排期，不提交 run 结束，下一轮重试；这里的 `not-found` 按读取失败重试，不套用 run 查询的停止规则；`HeadSHA` 为空时跳过这次读取，未完成行保持原状，run 结束照常补记。在补记 run 结束的同一个事务里，重读该 run 行，`ended` 非空时不动该行；随后对本 run 的 `check_runs` 行中 `completed` 为空的行按 `check_run_id` 匹配刚读到的 check-run：找到且该项已 `completed` 并有 `completed_at` 时，只用 GitHub 的 `status`、`conclusion`、`started_at`、`completed_at` 更新该行的 `state`、`conclusion`、`started`、`completed`，保留原有 `name`、`app_id`、`run_id`、`segment_id`；匹配到但还没 `completed` 或 `completed_at` 为空时，不写这一行，也不在本轮补记 run 结束，重新排期，下一轮重新读取后再判断，期限到点仍等不到终态则按现有期限规则不再跟踪；找不到时保持原状；已经完成的行不动。补全这些行不写事件，也不插入 GitHub 返回而库里没有的 check-run；补记只更新本次 run 的已有行，不修补其他 run 遗留的未完成行。更新检查行后再按现有逻辑写 run 的结束、判定与 `run_finished`。检查轮询提交较晚的观察时遵守同一不变量：已结束 run 的后续观察不插入未完成行，也不把 `completed` 已有值的行改回未完成。

跟踪一个 run 的请求数，按默认的 20 秒轮询间隔计算，每次查询是一个请求。attempt 已结束且这条 run 有 `completed` 为空的 `check_runs` 行、`HeadSHA` 非空时，每个处理该 run 的到期轮次各读取一次该提交的 check-run，直到补记成功或跟踪期限到点；没有未完成的行时不发这个请求。下表中的请求数只计 attempt 查询：

| run 开始 1 分钟后段被判定，run 的总时长 | 请求数 | 结束之后最多多久被记录 |
|---|---|---|
| 10 分钟 | 16 | 1 分钟 |
| 30 分钟 | 27 | 3 分钟 |
| 2 小时 | 41 | 10 分钟 |
| 6 小时 | 65 | 10 分钟 |
| 一直不结束 | 24 小时内约 175 个，之后为零 | 不记录 |

跟踪期限取 24 小时，因为 GitHub 托管的 job 最长执行 6 小时，自托管的 job 最多排队 24 小时，而一个 run 最长可以存在 35 天。满 24 小时仍没有结束的 run 不再查询，写一条 WARN，带 `segment_id`、`run_id` 与 attempt，`ended` 保持为空，不计入报告；首次扫描时就已过期的 run 也写这条 WARN，每个进程里每个 run 在候选集合中最多写一条，run 离开候选集合后清除记录。服务停机超过 24 小时，期间结束的 run 不再补记；升级之前留下的、开始超过 24 小时的记录也不补记。

作废段的查找同时满足下面的条件：状态是 `voided`，在查找期限之内，target 已登记而且有效；有过检查请求，即 `check_pr` 非空，或有一个 `created` 不早于段 `ended` 的 `close_check_request` 动作且意图里的 `segment_id` 是它，后一种对应作废时检查请求正在创建、`check_pr` 没有写入；同一项目里没有 id 更大、分支和 `head` 都相同的段，不论那个段的 target 与状态，有的话新出现的 run 分不清属于哪一个。查找与 run 的查询共用一张到期表、同一个每轮上限和同一张错误处理表。查找期限是段 `ended` 后 10 分钟，到点的那一轮仍可查找，期限之后不再查找这个段。

处理一个作废段时，先按 `head` 与 `pull_request` 事件查询 workflow run，留下 `HeadBranch` 等于段的分支、尚未结束且 `(ID, attempt)` 在 `runs` 表里没有记录的 run，`attempt` 小于 1 时按 1 处理。没有这样的 run 时重新排期。随后读取 target 的 required checks 与段 head 的 check-runs，过滤方式与检查判定相同，只留下 `CheckSuiteID` 与某个返回的 check-run 相同的 run；没有时重新排期。最后在一个事务里重新检查段、target、上面没有新段的条件与每个 run 是否已有记录，对仍然符合的 run 插入 `runs` 行，`verdict` 是 `other`，`demand_json` 是 `{}`，追加一条 `run_started`；同一 `run_id` 在该段下已有处于 `pending` 的 `cancel_run` 动作时不再写第二条；`done` 或 `failed` 的旧动作不阻止写新动作。写新动作时意图与作废动作相同，并唤醒动作执行器；提交后对每条新动作写一条 INFO，带 `segment_id` 与 `run_id`。找到 run 之后查找继续到期限为止，同一个段可能还有别的 run 或新的 attempt；新插入的行由 run 跟踪补记结束。

查找只取 `pull_request` 事件，因为 push 等其他事件触发的 run 不是服务启动的检查。同一个提交可能已经出现在 target 上，target 的 push run 有相同的 head 与同名检查，取消它会让 target 进入断枝；段的分支上若配置了 push 触发的 workflow，它也不是服务启动的检查。查找按 `HeadBranch` 与段的分支关联，不按 pull request 编号过滤，也不看 `PullRequests`，因为检查请求在作废时已经关闭，而 `pull_requests` 可能只列出仍然打开的 pull request。

tick 读到的新 run 在写入之前段被作废时，tick 的提交看到段已结束或不再处于 `checking`，丢弃这一轮结果，随后由查找取消这个 run。tick 不覆盖已经结束的 run：它在提交事务里重新读取同一个 attempt 的行，库里已有 `ended` 而刚读到的 run 还没有结束时，保留库里的 `ended`、`verdict` 与 `conclusion`，其他列照常更新，不产生事件；两边都已结束时与原来相同。反过来不需要额外处理，补记只更新 `ended` 为空的行。

所有的读取都是条件请求，没有变化时 GitHub 返回 304，不消耗主配额，只消耗服务自己的令牌桶。查找一个作废段在 10 分钟内最多 11 次；没有新 run 时每次一个请求，有新 run 时另外读取 target 的 required checks 与段 head 的 check-run，一般是 2 个请求加上每个 required check 一个。整个服务每小时最多处理 900 项，令牌桶每小时补充 4000 个。

已接受的限制：required check 的 job 要等别的 job 完成才创建时，作废之后服务在它出现之前认不出这个 run，也不取消它。

### 资源调度

每个项目只有一个资源仲裁者，由 train 模块的一个 goroutine 持有；同一项目的全部 target actor 共用它。target actor 不再各自按快照放行检查，而是把待启动的 `accepted` 合并段提交给仲裁者，由仲裁者串行决定哪些段启动检查。

容量快照由轮询器每个轮询周期读取一次，所有 target 共用。self-hosted 的在线数与 busy 来自 `GET /repos/{owner}/{repo}/actions/runners`，`self-hosted-labels` 可选过滤；hosted 的并发上限来自 `max-concurrent-jobs`，`in_progress` 来自仓库内 queued 与 in_progress 的 job 数；未配置上限时 `available` 为 `null`，仲裁者不因 hosted 容量阻塞，由 GitHub 自行排队。

仲裁者维护内存中的预约表，每条预约含 `target`、`segment_id`、`pool`、`demand`、`state`、`run_id`、`created_at`。`pool` 为 `hosted` 或 self-hosted label；`state` 为 `pending` 或 `visible`。检查获准时写 `pending` 预约；只有对应 job 真正出现在该 pool 的 GitHub 占用计数中时才转为 `visible`：hosted job 出现在 queued 或 in_progress 计数中，self-hosted job 达到 in_progress 且所在 runner 的 busy 计数已包含它；仅 run 或 check-run 可见不构成转换。检查结束、取消、作废、启动检查失败，以及非法意图或 `create_check_request` 永久失败回退为 `accepted` 时删除预约；`create_check_request` 瞬时失败、缺少 GitHub 客户端，以及非法意图或永久失败回退未成功时保留预约。`create_check_request` 动作的执行器在释放预约前，在 actor 的提交里重新读取合并段：段仍在 `checking`，或是等待启动的 `accepted` 且本次提交没有改动它，不释放；段不存在、已经结束、为 `passed` 或 `failed`，或本次提交把它从 `checking` 退回 `accepted`，释放。`pending` 超过 3 个轮询周期仍不可见时标记为待对账并保持占用，`pending` 与 `available` 的计算不变；tick 对账时只处理仍然存在的预约：对应合并段存在、未结束且为 `checking` 或 `accepted` 时恢复为等价 `pending` 预约并刷新过期窗口，否则释放，读取候选后已经释放的预约不再重建。对账期间 job 出现在快照中时，该预约只从 `pending` 转为 `visible`，或在缺失时由检查运行观察重建为 `visible`，不重复扣减或重复计入。服务重启时从全部 `checking` 合并段与 `runs` 重建预约，GitHub 快照已包含的 job 记为 `visible`，其余记为 `pending`。

有效占用按 pool 计算，`pending` 只计 GitHub 快照尚未反映的本服务预约，`visible` 已包含在 `busy` 或 `in_progress` 中，不重复扣减：

```
self-hosted: capacity[label] = online[label]
             effective_busy[label] = busy[label] + pending[label]
             available[label] = online[label] - busy[label] - pending[label]
hosted:      effective_usage = in_progress + pending[hosted]
             available = max-concurrent-jobs - in_progress - pending[hosted]
fits(segment) = 对每个需要的 pool，demand <= available
```

快照本身的占用已超过上限时，`available` 仍按上述公式计算，可为负；待对账预约沿用的占用计入不改变该口径。

`demand` 是最近一次同 target 检查运行实际使用的 job 数，按 pool 分别记录。每个 self-hosted job 的 label 集合必须恰好命中一个已配置 pool；命中多个或一个都不命中时不启动该段，`blocked_detail` 记为 `pool_conflict`。仲裁者在读取 Runners 时若发现同一 online runner 同时带有多个已配置 pool 的 label，同样按配置冲突阻断该 pool 的调度并记录错误，避免同一物理 runner 被多个 pool 重复计入容量。首次运行每个需要的 pool 按 1 估算。

准入顺序由仲裁者对全部 target 的候选段统一排序：urgent 段优先，其次按 `accepted_at` 升序，再按 target 名与 segment id 升序。仲裁者逐个尝试 `fits`，满足则写预约并通知 target actor 启动检查，不满足则跳过该段继续尝试后面的段；不要求同一个 target 中前面的合并段先检查，落地仍按 `id` 顺序。未被放行的段保持 `accepted`，`blocked_by=resources`，`blocked_detail` 给出 `pool`、`demand` 与 `available`。启动检查失败或 `create_check_request` 永久失败并成功回退时释放预约；调度只在仲裁者中发生，其他状态转换仍由各 target actor 串行处理。

### 落地

前置条件：合并段为 `passed`，所有 id 更小且未作废的合并段都已 `landed`，target head 等于合并段 base。落地分认领、推送、记录三步，全程持有该 target 的工作锁：

1. 认领（claim）。一次 actor 提交。先取得 GitHub 客户端，客户端缺失时返回错误且不写意图。在同一个事务里重新检查全部条件：target 行存在、没有失效、没有暂停；第一个未落地段为 `passed`；target head 等于该段 `base`（`target_head` 为空时用 `last_landed_head`）；没有更早的未落地段阻塞；该段不在本轮看到分支已变的段集合中。`tickState` 的其他字段不作为判断依据。任一条件不满足时不写数据，返回无错误，落地阶段结束。条件满足时写入或沿用 pending 的 `land` 意图：没有 pending 意图时新写一个，`unknown_at` 取事务内的时间，`PrevUnknownAt` 为空；已有 pending 意图时沿用，`unknown_at` 改为事务内的时间，改之前的 `unknown_at` 作为 `PrevUnknownAt` 交给记录步骤，旧意图没有 `unknown_at` 时用 `created` 代替。`Base` 与 `Head` 取自事务里读到的合并段。一轮 tick 最多认领一次。
2. 推送（push）。在 actor 之外，用 tick 的上下文派生 30 秒时限，调用一次 `UpdateRef`：`PATCH /repos/{owner}/{repo}/git/refs/heads/{target}`，`sha` 为合并段 head，`force=false`。时限从认领提交之后开始算。最后一次尝试结果未知时，`UpdateRef` 在剩余时间内读一次分支 head，等于推送的 `sha` 时返回成功。停机时服务上下文先取消，推送立即中断，得到裸的上下文错误，按结果未知处理。认领与推送之间不持有数据库连接、仲裁者的锁与 `scheduleMu`。
3. 记录（record）。另一次 actor 提交，使用不可取消的上下文，停机或调用方离开时已经得到的结果也写入。除结果未知外，先在事务里重新读取意图与合并段；意图不是 pending，或合并段不是未结束的 `passed` 时，不写数据并返回错误。推送结果按下表写入；只有 `*github.Error` 且 `MayHaveSucceeded` 为假才算确定失败，裸的上下文错误和其他错误都按未知处理。确定失败都以此前没有结果未知的尝试为前提；此前有结果未知的尝试时，把 `unknown_at` 恢复为 `PrevUnknownAt`，意图保持 pending。冲突不阻止以后的落地：下一轮先核实 target head，已被推进的按外部改动处理，回到 `base` 的重新推送。记录的提交失败时返回错误，意图保持 pending，`unknown_at` 是本次认领的时间，下一轮 tick 按结果未定的落地核实。成功写入之后释放资源预约并唤醒动作执行器。

   取消、暂停、取消后续段、恢复、重试、接受、普通提交与 urgent 提交和落地的先后关系：

   | 操作提交的时刻 | 结果 |
   |---|---|
   | 认领之前 | 操作生效；认领发现条件不满足，不推送 |
   | 认领之后、记录之前 | 取消该段，或用 urgent 提交作废该段，立即返回 409，带 `landing_segment_id`；暂停立即生效，应答带 `landing_segment_id`；取消后面的段、恢复、重试、接受与普通提交照常生效 |
   | 记录之后 | 已落地则取消返回 `segment already landed`；推送确定失败则照常作废 |

   外部推送与落地同时发生时，`force=false` 使 GitHub 拒绝非快进更新，服务不覆盖外部提交。

   推送结果按下表写入：

   | 结果 | 写入 | tick 的返回 |
   |---|---|---|
   | 成功 | 在事务里把合并段改为 `landed`，写 `ended`，更新 `last_landed_head`；队列为空时 `next_base` 等于 `last_landed_head`，否则保持最后一个未作废合并段的 head；追加事件，关闭 check request、删除合并段分支，写 `actions` 结果 | 无错误 |
   | 结果未知 | 不提交，意图保持 pending，写一条 WARN | 无错误 |
   | 冲突，读到的 head 既不是 base 也不是合并段 head | `failed`，`error_kind=conflict`，记录 `conflict_head` | 无错误 |
   | 冲突，读到的 head 等于 base 或没有读到 | `failed`，`error_kind=github-error` | 无错误，写 WARN |
   | 分支保护（含必需检查保护拒绝）、凭据、不存在 | `failed`，`error_kind` 依次为 `branch-protected`、`auth-error`、`not-found`；此前有结果未知的尝试时意图保持 pending | 依次返回 `branch-protected`、`auth-error`、`not-found` 问题；此前有结果未知的尝试时无错误 |
   | 限流应答 | `failed`，`error_kind=rate-limited` | 无错误，写 WARN |
   | 其他小于 500 的应答 | `failed`，`error_kind=github-error` | 无错误，写 WARN |
   | 没有发出 | `failed`，`error_kind=not-sent` | 无错误，写 WARN |

分支保护拒绝包括权限或规则未获准与必需检查保护拒绝（`Required status check "<name>" is failing.`、`is expected.`、`is queued.` 等消息），两者都写 `error_kind=branch-protected`。`train.accept` 接受的失败不绕过 GitHub 分支保护：强制要求的必需检查失败时落地仍被拒，状态保持 `blocked_by=branch_protected`，规则修复或检查通过后下一 tick 重试。

推送失败后不唤醒动作执行器，由下一个 tick 重试。落地结果未定时，取消和 urgent 提交都不得作废该合并段；tick 按“一个 tick”一节的规则核实 target head。target 分支不存在导致作废时，作废事务同时把该意图记为 `failed`、`error_kind=segment-ended`。

`land` 意图只由 tick 处理；动作执行器列出待办动作时不返回 `land`，启动时仍按全部 pending 动作执行一次 tick，未完成的落地由该 tick 核实。

### 失败动作

检查运行失败后，服务不判断原因，只做三件事：

1. 合并段改为 `failed`，把失败证据写入 `failures` 表，追加 `segment_failed` 事件。
2. 证据放进 `train.status` 该合并段的 `failure` 字段：`checks` 数组按失败检查项分组，每项含 `check`、`app_id`、`source`（`check_run` 或 `commit_status`）、可空的 `run_id`、`job`、`tests`、`conclusion`、`state`、`log_url`、`target_url`；另有 `diff_files`、`diff_file_count` 与 `attempts`。只收集 required check 的失败项，无关 workflow 的失败不进入证据。失败的测试名从失败 job 的日志末尾最多 1 MiB 提取。截断落在窗口首行前缀中间时，先剔除残缺的 GitHub Actions 时间戳或 ANSI 转义前缀，保留该行的完整失败标记。每行先去掉 ANSI 转义、行尾 `\r` 与首尾空白，再去掉一个可选的 GitHub Actions 行首时间戳前缀及常见日志级别前缀并修剪空白；随后在规范化行首匹配内置失败标记，包括 Go test 的 `--- FAIL:`、Jest 与 Vitest 的 `✕`、`●` 与 `×`（并去掉尾随耗时，含 Vitest 无括号的 `12ms`、`1.5s` 形式）、pytest 的 `FAILED` 以及通用的 `FAIL:`，名称中的可打印引号字符保留；Maven 与 Gradle 的行尾 `FAILED` 和 Maven 行尾的 `<<< FAILURE!` 按各自位置匹配；命令回显与 shell 行、`XFAIL:`、Gradle 任务与构建状态行，以及 `Tests run:`、`Failures: N`、`Errors: N` 形状的 Maven 摘要行不产生测试名；名称去重后最多保留 50 个。无法识别时不猜测，`tests` 为空，job 名、conclusion 与 `log_url` 仍然保留；日志读取或解析失败不改变合并段判定。`failures` 表对每个识别出的测试写一行，无法识别时写一行 `test` 为空；commit status 失败没有 run 与 job，`run_id`、`job`、`log_url` 为空，只填 `check`、`state` 与 `target_url`。diff 文件用 `git diff --name-only <base>..<head>` 计算，事件中最多带 100 条并附 `diff_file_count`，完整列表留在 `failures` 表。
3. 合并段停在 `failed`，等待调用方选择动作。

调用方的动作：

| 动作 | 服务行为 |
|---|---|
| `train.retry` | 重跑包含失败 required check 的 run 的失败 job，合并段回到 `checking`。 |
| `train.accept` | 合并段回到 `passed`，记录接受的失败与理由。 |
| `train.cancel` | 作废该合并段与所有后续合并段，下一基点回退。 |

服务不判断测试是否间歇，不要求 issue 号，也不区分基础设施失败与代码失败。调用方根据证据自行判断，并把理由写在请求里。失败合并段超过 `failure-timeout` 没有动作时，作废该合并段与所有后续合并段，每段追加 `segment_voided`、`reason=timeout`，下一基点回退。

### 断枝

target head 上按 required checks 身份过滤后的 completed checks 出现失败时，服务直接进入断枝：写入 `targets.broken_at`、`broken_head` 与失败 job，清除 `fix_segment_id`，暂停接收普通合并段与启动普通合并段的检查，追加 `target_breakage_opened` 事件。urgent 合并段仍可提交并检查。已在检查的合并段继续：通过则按正常顺序落地并更新 `fix_segment_id`，失败则停下等待动作；普通段落地本身不关闭断枝。断枝修复经 `train.submit` 的 `mode=urgent` 进入：base 选择 target head 或任意插入点，服务接收后取消插入点之后的合并段，urgent 合并段按顺序检查与落地。urgent 不要求 target 处于断枝，断枝修复只是它的一个用例。只有 target head 从 `broken_head` 前进且新 head 的 required checks 全部完成并通过后清除断枝，`target_breakage_closed` 的 `fixed_by` 取 `{segment_id: fix_segment_id, head: target head}`，恢复接收（REQ-landing-008）。

### 崩溃恢复

启动时读取所有 `actions.status=pending` 的记录与所有未结束的合并段，按 `actions.kind` 逐个向 GitHub 对账，确认已生效的写 `done`，未生效的重新执行或保持 pending：

- `land`：不由动作执行器处理，启动时的 tick 核实 target head；head 等于合并段 head 时补记 `landed` 与 `done`，其余按落地结果未定的规则处理。
- `create_check_request`：按 branch 与 head 查询 GitHub 是否已有 open pull request，补记或重新创建。
- `close_check_request`：open pull request 的查询结果为空即已关闭，写 `done`；否则关闭。
- `delete_branch`：远端分支不存在（`not-found`）即已删除，写 `done`；分支 head 与意图记录的 `head` 不同时不删除，写 `done` 并记 INFO；意图没有 `head` 时照旧删除。对账时已经读过分支 head，不重复读取。
- `cancel_run`：用 `WorkflowRun(runID)` 查状态；已结束、已取消、不存在或取消返回 409 即视为完成，否则调用 `CancelRun`。
- `rerun_failed_jobs`：用 `WorkflowRun(runID)` 比较当前 `RunAttempt` 与 intent 记录的重跑前 attempt；attempt 已增加即已生效，写 `done`；未增加则按 `MayHaveSucceeded` 与 attempt 决定补发一次，仍不确定时保持 pending 到下一 tick。

检查运行按合并段记录的 check request 重新查询状态。`accepted` 合并段重新进入调度；`checking` 合并段重新查询检查运行；`passed` 合并段等待前序落地；`failed` 合并段保持等待动作，超过 `failure-timeout` 按超时作废。对账完成后执行一次完整 tick。服务重启后，run 跟踪循环在第一轮查询未结束的 run；作废段的查找期限仍从段的 `ended` 算起。

`accepted` 合并段重新进入调度；`checking` 合并段重新查询检查运行；`passed` 合并段等待前序落地；`failed` 合并段保持等待动作，超过 `failure-timeout` 按超时作废。对账完成后执行一次完整 tick。

## 错误与失败语义

| 错误码 | 触发 | 调用方可见的行为 |
|---|---|---|
| `invalid-request` | 字段缺失、类型错误、取值不合法、target 不匹配 `allowed-targets` | 400，不改变状态；target 不匹配时，应答带 `target` 与 `allowed_targets`；提交因分支前缀被拒绝且该分支有未落地合并段时带 `branch_in_flight` |
| `not-found` | target、合并段或分支不存在 | 404，不改变状态；提交因 target 或分支不存在被拒绝且该分支有未落地合并段时带 `branch_in_flight` |
| `cursor-expired` | `train.events` 的 `since` 小于该 target 的 `cleaned_event_id`，即该位置之后有事件已被清理 | 410，附 `oldest_supported_cursor`、`latest_cursor`；调用方用 `train.status` 的 cursor 重新开始 |
| `invalid-state` | 取消已落地或已作废的合并段、取消落地结果未定的合并段、用 urgent 提交作废落地结果未定的合并段、对非 `failed` 合并段 retry 或 accept、对失败只来自 commit status、没有关联 workflow run 的合并段 retry、target 暂停或普通段断枝时 retry、target 暂停时提交（含 urgent）、恢复未暂停的 target | 409，不改变状态；取消或 urgent 提交遇到落地结果未定时应答带 `landing_segment_id` |
| `conflict` | base 不等于下一基点、urgent 的 base 不是有效插入点、head 不是 base 的线性后代、同一分支已有未落地合并段、未落地合并段达到容量上限、已注册 target 达到 `max-targets`、远端 head 不一致 | 409，按触发返回 `next_base`、`current_target_head`、`insert_points`、`actual_head`、`branch_in_flight`、`capacity` 或 `max_targets` |
| `github-error` | GitHub 5xx、网络失败、应答解码失败、未映射到其他错误码的 4xx 与 422、提交时 git 执行失败、提交超过 60 秒且不属于等待限流 | 502；提交超过 60 秒记为 `submission timed out` 并写一条 ERROR 日志，git 执行失败记为 `linear validation failed` 并写一条 WARN 日志；读操作与外部动作的意图保留为 `pending`，下一 tick 重试；落地推送不唤醒动作执行器，由下一 tick 重试，推送结果按“落地”一节的规则写入，结果未知时意图保持 pending，确定失败时记为 `failed`；`RerunFailedJobs` 例外，见下 |
| `timeout` | 手动对账在 30 秒内未完成 | 504，客户端可以重试；`train.sync` 立即应答，已经开始的 tick 继续执行，可能已经写入部分结果，到期时仍在等锁或登记的这一轮不再执行，调用方用 `train.status` 确认 |
| `auth-error` | 凭据无效或权限不足 | 502，不重试，要求修复凭据 |
| `rate-limited` | GitHub 返回 429、剩余配额为零，或提交等待限流窗口超过 60 秒 | 503，按重置时间等待；提交等待超过 60 秒时 `Retry-After` 为到窗口打开的剩余秒数，向上取整，不写日志 |
| `branch-protected` | 落地时 target 受保护或 GitHub 的必需检查保护拒绝更新；`train.accept` 不绕过分支保护 | 409；合并段保持 `passed`，`train.status` 的 `blocked_by=branch_protected`、`blocked_detail` 给规则名或 GitHub 消息；`train.sync` 返回该错误，权限或规则修复或必需检查通过后下一 tick 重试 |
| `config-error` | 配置无效 | 500，指出键路径与原值 |

GitHub 的 5xx 与网络错误按指数退避重试，退避上限取 `min(train.poll-interval, 20s)`；4xx 除 422 的快进冲突外都不自动重试。落地推送不由动作执行器重试，遇到临时错误后等下一个 tick；`submit` 对同一 target、branch 与 head 的未落地合并段幂等；`cancel` 对已作废合并段返回 `invalid-state`。`RerunFailedJobs` 不套用通用重试：结果未知时先按 run attempt 与 `actions` 记录对账，确认未生效才补发，避免同一 job 重跑两次。

GitHub 不可达期间，GET operation、HTTP `train.watch` 与 `train.event` 订阅仍从 SQLite 返回已持久化的快照与事件；`train.event` 订阅打开阶段的 Guard 重放遇到 GitHub 502/503 或超时以 `-32603` 拒绝，已开订阅继续到下次核对。本地状态写 operation（`pause`、`resume`、`accept`、`cancel`、`retry`）在本地事务推进并留下 pending actions，等 GitHub 恢复后由动作执行器对账补做；需要同步远端校验的 `submit` 与 `sync` 返回 `github-error` 502，不改状态。落地结果未定的合并段要等 GitHub 恢复并由 tick 核实或超过等待期后才能取消；取消该段与用 urgent 提交作废该段立即返回 409，不等待推送结果。

请求因调用方取消而结束、错误为 `context.Canceled` 时记 INFO；因超过时限而结束、错误为 `context.DeadlineExceeded` 时记 ERROR；同一错误链同时包含两者时按超时记 ERROR。`train.sync` 自己的 30 秒到期按超时记一条 ERROR `train request context ended`，被停机中断的 `train.sync` 记一条 INFO `train sync interrupted by service stop`，不记 ERROR；后台因调用方到期或断开而放弃的等待与登记不写日志。提交超过 60 秒的 502 写一条 ERROR，git 执行失败写一条 WARN；503 限流应答不写日志。

### 入口错误与失败文本

HTTP 绑定与 MCP 重放共享同一组 operation 声明，但错误来源不同；直接 HTTP 的请求体媒体类型拒绝与 MCP 重放的缺失 body 必须区分。

| 场景 | 入口 | 调用方可见结果 |
|---|---|---|
| 声明请求体的 operation 缺少 `Content-Type` 或使用错误媒体类型 | 直接 HTTP | 415 基础 problem，`type` 为 `about:blank`，在进入 handler 前由 HTTP 绑定拒绝 |
| `Content-Type: application/json` 但 body 为空字节 | 直接 HTTP | 400 `urn:merge-train:invalid-request` problem，由 HTTP 绑定在进入 handler 前拒绝，不带 `detail` |
| `Content-Type: application/json` 且 body 为 `{}` 或缺少必填字段 | 直接 HTTP | 400 `urn:merge-train:invalid-request` problem，由 handler 校验产生，带 `detail` |
| 声明必填请求体的 operation 的工具参数为 `{}`、缺 `body` 字段或 `body: null` | MCP 重放 | speed mcp 对声明 requestBody 的 operation 始终设置 `Content-Type: application/json`，没有 body 字节时不伪造 body；HTTP 绑定在进入 handler 前返回 operation 声明的 400 `urn:merge-train:invalid-request` problem，不带 `detail`。与直接 HTTP 空字节 body 比较 status 与 problem `type`，不比较 `detail` 字节 |
| 缺必填 path 参数、path 段为空或 `.`/`..` 或含 `/`、未声明参数（包括 `tenant` 与多余 `body`）、query 参数的 JSON 形状不符（标量声明的参数传对象、数组或 `null`，数组声明的参数传 `null`、对象或含非标量元素的数组） | MCP 重放前 | `isError=true` 纯文本，命名参数或条件；不发出 HTTP 重放，不是 problem document，不含 `urn:merge-train`；拒绝文本不回显参数值或请求头，不泄漏凭据 |
| path 或 query 传入 JSON 数字或布尔 | MCP 重放 | speed mcp 按 JSON 字面值转写为文本（数字 `123` 写作 `"123"`，布尔 `true` 写作 `"true"`），交由 HTTP operation 绑定判定，不按输入 schema 做严格类型校验；数值 `target` 转写为文本后由 `allowed-targets` 校验，只有被拒的 target 返回 400 `invalid-request` problem，允许的数值 target 继续走常规 200/404/409 处理；范围内的数值 query 参数可被接受 |
| 重放目标返回非 2xx | MCP 重放 | `isError=true`，文本是目标 HTTP 应答体原文；train 错误为 problem document，例如不允许的 target 返回 400 `invalid-request`，不存在的 target 返回 404 `not-found`；应答体为空时退化为 `<status> <status text>` 纯文本 |
| 应答体超过 `mcp.max-result-bytes` | MCP 重放 | `isError=true` 纯文本，指出结果上限字节数；不包装为 problem document |
| 重放分派被拒（端点未接受请求）或 tenant 名册读取失败 | MCP 重放 | speed mcp 返回 503 `about:blank` problem document；train 不导出 tenant-addressed 工具，名册读取失败不在 train 工具中触发 |
| 调用未知工具（如 `train.nope` 或已删除的 `train.watch`） | MCP 协议 | MCP SDK 返回 JSON-RPC/HTTP 协议错误，客户端报告为 transport/protocol rejection；不是工具结果，不是 problem document；会话保持可用，merge-train 不拦截 |
| HTTP `train.watch` 在流建立前失败（400/404/502/503 等） | 直接 HTTP | 返回 operation 声明的 problem document；HTTP `train.watch` 不是 MCP 工具，不产生工具结果 |
| `events/stream` 参数不合 schema（缺 `target`、`target` 为空、`segment_id` 不是正整数、`types` 为空数组、重复值或未知类型、未声明属性），或 Guard 返回 400（不允许的 target，包括含 `/`、`.`、`..`） | MCP events 订阅 | JSON-RPC `-32602`，HTTP 400 与 JSON 应答，不建立事件流；不是工具结果，也不是 problem document |
| Guard 返回 404（target 不存在或无效） | MCP events 订阅 | JSON-RPC `-32024`，HTTP 200 与 JSON 应答，不建立事件流 |
| 订阅打开后 target 失效，来源读完剩余事件（含 `target_missing`） | MCP events 订阅 | 先送 `event` 帧，再送 `terminated`（`-32023`），最后送最终结果；HTTP 200 `text/event-stream`；之后不再有事件 |
| Guard 每 5 分钟重放 `train.status` 返回 404 | MCP events 订阅 | 送 `terminated`（`-32024`）并结束流；极端情况下早于来源送出 `target_missing`，调用方用 `train.events` 从最后位置回读补齐 |
| 来源读取暂时失败（SQLite 错误、上下文超时等） | MCP events 订阅 | 送 `error` 帧，speed 按 1 秒起、上限 30 秒退避重读；`error` 与 `terminated` 是帧，之后继续读到最终结果、连接关闭或客户端关闭 |
| MCP events 订阅载荷超过 `mcp.max-event-bytes`（默认 1 MiB，最外层保护） | MCP events 订阅 | speed mcp 跳过该事件并标记 `truncated`；来源默认在 16 KiB 处裁剪，调用方用 `train.events` 回读完整事件 |
| 服务排空或停止 | MCP events 订阅 | 排空由 speed 在 5 秒内写最终结果，不写 `terminated`；来源的 `Close` 不阻塞等待 |

普通工具共用 operation 重放路径；MCP events 订阅走 `/mcp/train` 的 events 扩展，不经过 operation 重放；HTTP `train.watch` 是独立的 HTTP SSE 入口。

## 并发与事务边界

每个 target 一个 actor，actor 持有该 target 的邮箱与 watcher 集合，状态保存在 SQLite。actor 的任务包含数据库事务与内存操作。轮询在 actor 之外访问 GitHub，写入时在事务里重新检查所依赖的行，行已变化则放弃该项。落地分认领、推送、记录三步：认领与记录各是 actor 的一次提交，推送在 actor 之外调用 `UpdateRef`，两次提交之间不持有数据库连接、仲裁者的锁与 `scheduleMu`。每个 target 有一把工作锁，tick 与落地全程持有；提交、取消、暂停、恢复、重试、接受、动作执行器与 target 登记不拿这把锁，actor 的任务里也不取工作锁。调用方在消息排队时放弃请求，actor 撤回该消息，请求返回上下文错误，操作不执行，空出的邮箱位置立即可用；消息已开始执行时，请求等待操作结束并返回实际结果。`train.sync` 是例外：到期或断开时立即应答，正在等锁或登记的一轮不再执行，已经开始的 tick 继续执行并可能已经写入部分结果，调用方用 `train.status` 确认。读 operation 直接读取数据库，不把读取投递给 actor：`train.status`、`train.events`、`train.report` 与 `train.config` 读取持久化数据。`train.status`、`train.events` 与 `train.report` 使用只读 SQLite 事务，事务以 `BEGIN DEFERRED` 开启，不获取写锁，其他连接持有写锁时仍能返回。`train.status` 在已登记且有效的 target 调用时，在一个只读事务里读取 target 行、未落地合并段与运行期数据；`train.report` 在一个只读事务里读取 target 行与报告所需的合并段、运行、检查与事件记录；`train.events` 直接读 SQLite，每页在一个只读事务里读取游标边界与事件，并经 target actor 取得事件唤醒信号；`train.config` 读取配置与已登记 target。`train.event` 订阅的 `Latest` 与 `Read` 各在一个只读 SQLite 事务里读取，不把读取投递给 actor，不获取写锁、不调用 GitHub、不写表；订阅经 `Open` 绑定 target actor，`Changed` 返回 actor 的广播唤醒通道，多个订阅共享该通道，不设逐订阅队列或 goroutine；事件提交后 actor 调用 `wakeEvents`，target 失效退场与 actor 停止也关闭唤醒信号；来源不加轮询定时器，speed 默认 30 秒心跳时读取一次。target 的登记、恢复与有效性校验在 actor 之外读取 GitHub，写入由 target actor 在一个事务里重新判定后提交。资源仲裁者的容量数据与每个合并段的资源阻塞在事务结束后读取，`train.status` 不会在持有数据库连接时等待仲裁者的锁。会话在 actor 之外构建合并段；提交的远端读取与线性校验在 actor 之外执行，接收时由 target actor 在一个写事务里重新判定并接收，下一基点的读取、比较与更新在同一个事务里完成。

同一个 `train.status` 应答的未落地合并段、`next_base`、`broken`、`paused` 与 `cursor` 来自同一事务快照，`next_base` 与列出的最后一个未落地合并段的 `head` 一致；队列为空时是 `last_landed_head`，通常等于 `target_head`。应答可能反映 tick 尚未全部提交时的状态，例如 `observed_at` 已更新时，某个合并段仍处于上一轮 tick 的状态，但单个应答内部一致。`train.submit`、`train.cancel`、`train.retry`、`train.accept`、`train.pause` 与 `train.resume` 都在事务提交后才返回，之后发起的 `train.status` 一定能看到结果。

状态更新与事件追加在同一个 SQLite 事务里提交。外部动作在事务之外执行：先提交 `actions` 意图，再执行开 pull request、更新 ref 或清理，最后在另一个事务里写结果。这个顺序保证崩溃恢复能看到未完成的动作。pending 的 `land` 意图表示推送正在进行，或者已经发出而结果未知；它存在时该合并段视为落地结果未定，取消与 urgent 提交不把它作废；作废合并段时在同一个事务里结束它的 `land` 意图。合并段分支的创建与推送由会话完成，不在服务的动作清单里。

服务对项目 git 只做读取、校验与 ref 更新，不改变工作树。会话构建合并段时使用自己的 worktree，路径带合并段标识，不会互相覆盖。不同 target 的 actor 并行，检查启动经项目级资源仲裁者串行准入，其他状态转换由各自 actor 串行处理；它们共享同一个 SQLite 连接池，写事务由 SQLite 串行化；读操作中 `train.status`、`train.report` 与 `train.events` 的只读事务不获取写锁。保留期清理由项目级维护循环在同一数据库上分批执行。run 跟踪循环在 actor 之外访问 GitHub，不取工作锁，写入经 actor 提交一次，在事务里重新检查它依赖的行；它的到期表只放在内存里。http listener 的 drain timeout 必须大于 `train.events` 的 30 秒长轮询上限与 speed 对 `train.event` 订阅的 5 秒排空时限，否则停机时会截断正在等待事件的请求。HTTP `train.watch` 的 watcher 集合挂在 target actor 上；`train.event` 订阅不新增配置项，共享 actor 唤醒通道。多个项目由多个进程隔离，进程之间不共享任何可变状态。

## 实现状态

| 能力 | 状态 | 代码 |
|---|---|---|
| 合并段队列与线性校验 | 已实现 | `internal/train/submit.go` `Submit`、`internal/train/store.go` `openSegments`、`internal/train/git.go` `validateLinear`、`internal/train/migrations.go` `migrationsResource` |
| 检查集成与失败动作 | 已实现 | `internal/train/checks.go` `evaluateSegmentChecks`、`internal/train/evidence.go` `buildSegmentFailure`、`internal/train/failure_timeout.go` `stageFailureTimeout`、`internal/train/service_failure_actions.go` `Retry`、`internal/train/service_failure_actions.go` `Accept`、`internal/github/read_checks.go` `CheckRuns`、`internal/github/write_checks.go` `EnsureCheckRequest` |
| 落地与断枝 | 已实现 | `internal/train/landing.go` `stageLanding`、`internal/train/landing.go` `claimLanding`、`internal/train/landing.go` `recordLanding`、`internal/train/breakage.go` `stageBreakage`、`internal/train/breakage.go` `applyBreakageFailure`、`internal/train/breakage.go` `applyBreakagePassed` |
| `train.event` 事件类型与来源 | 已实现 | `internal/train/mcp_event.go` `trainEventType`、`internal/train/mcp_event.go` `trainEventPayload`、`internal/train/mcp_event_source.go` `trainEventSource`、`internal/train/mcp_event_source.go` `trainEventStream`、`internal/train/module.go` `Module` |
| HTTP `train.watch` 事件流 | 已实现 | `internal/train/watch.go` `newWatchHandler`、`internal/train/watch.go` `writeWatchStream`、`internal/train/actor.go` `subscribeWatch`、`internal/train/watch_test.go` `TestWatchSSEHeadersReadyAndBaseline` |
