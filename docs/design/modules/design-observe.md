# observe 模块

observe 是 merge-train 服务内的只读观察面，代码目录为 `internal/observe`。它把 train 的读取 operation 投影成 dashboard、CLI 与 HTTP 调用方消费的数据：当前视图、cursor 增量、报告、指标与日志字段。它不持有合并火车状态，不写 target，不调用 GitHub，也不产生事件。心智模型是：train 的状态是唯一真相，observe 只做带版本号的投影。

阅读顺序：核心概念与职责给出边界；外部接口契约与依赖是调用方与实现方之间的约定；UML 图与核心数据结构给出数据形状；核心算法与流程给出 cursor、投影、聚合与指标的计算；错误与失败语义、并发与事务边界用于最后自检。走查在核心算法与流程开头，给出一次 dashboard 拉取与长轮询的 cursor 变化。

## 核心概念

本模块围绕只读投影组织。合并火车、合并段、下一基点、作废、失败动作与断枝按[术语表](../../glossary.md)的定义使用。train 的 SQLite 持有合并火车状态，target actor 串行执行状态变更，observe 不复制这份状态；每次请求只经 train 的 GET operation 读取当前快照、事件或报告，再按消费者需要重新组织。投影不增加状态读取路径，也不产生新的写路径。

投影面向 dashboard、CLI 与观测者。dashboard 需要稳定的 JSON 形状、可缓存的视图与增量游标；CLI 需要可脚本化的报告与指标；观测者需要固定字段的日志。这些消费者不应依赖 train 的内部表结构，也不应直接查询 GitHub。observe 因此把 train 的读取 operation 当作唯一输入，把输出固定为本文列出的端点、JSON 字段、事件 payload、指标名与日志字段。

事件契约单独版本化。train 产生事件，observe 读取事件并加上观察面的外封装；事件 payload 的 `schema_version` 标识主版本，同一主版本只允许追加字段与新增事件类型，删除、改名、改类型或改语义必须进入新的主版本。消费方按主版本选择请求的版本，按 cursor 读取增量。

observe 端点不推送。会话事件由 train 的 `train.event` MCP events 订阅交付，订阅只作提示；observe 继续为 dashboard、CLI 与不支持订阅的调用方提供按 cursor 拉取与长轮询，保留期内的事件都能通过这些读取接口取得（REQ-observability-008）。

## 职责

- 把 `train.status` 的 target 快照投影为 `TrainView`，计算每个合并段的展示阶段、阻塞摘要与已等待时长。
- 把 `train.config` 与各 target 的 `train.status` 投影为 `FleetView`，给出 target 来源、队列深度、失败数、断枝与暂停标志。
- 把 `train.events` 投影为带 `cursor`、`schema` 与稳定 payload 的变更页，提供长轮询与分页。
- 定义事件 schema 的主版本、兼容规则与 payload 稳定面，并在读取时校验与映射。
- 把 `train.report` 投影为单 target 或跨 target 的报告，计算合计、加权首轮通过率、合并中位耗时、断枝时长与 CI 优化指标。
- 定义指标集合，从快照、报告与进程内指标记录器生成 gauge、counter 与 histogram，经 OpenTelemetry 上报，并以 Prometheus 文本格式暴露同一组样本。
- 在 serve 装配时注册接口耗时观察中间件，记录 operation 处理耗时与长轮询等待；内部 `Dispatcher` 请求带标记，不重复计量。
- 定义 observe 自己的结构化日志字段与记录，不改变 speed log 的格式、目的地与脱敏。
- 注册只读 HTTP 端点，经 `speed http` 的 `Dispatcher` 在进程内调用 train 的 GET operation。
- 维护 `internal/observe/openapi/observe.json`：端点以 `http.NewOperation` 声明但不带 `ExportTool`，由 `speed/http/openapigen` 生成 OpenAPI 3.1 fragment（包含端点、请求与应答 schema 与错误状态），测试重新生成并逐字节比对；host 将其合并进 `/openapi.json`。

### 非职责

- 合并段状态机、接收、检查调度、失败动作、落地与断枝，由 train 负责。
- 任何写 operation，由 train 负责；observe 没有 POST、PUT、PATCH 或 DELETE 路由。
- GitHub REST 与 Actions 调用，由 train 负责。
- 事件类型 `train.event` 与来源由 train 声明和登记，speed mcp 提供 MCP events 扩展；HTTP `train.watch` 由 train 提供。observe 不参与订阅、不持有事件来源与 watcher，也不把 observe 端点导出为 MCP 工具。
- 事件的产生与持久化，由 train 的 `events` 表负责；observe 只读取。
- 判断失败原因与选择失败动作，由调用方与 train 负责（[ADR-failure-attribution-in-session](../../adr/adr-failure-attribution-in-session.md)）；observe 只投影失败证据。
- `train.sync` 对账，由 train 负责（REQ-observability-007）；observe 不触发对账。
- dashboard 的 HTML、图形、交互与接入，由 dashboard 负责；observe 只提供只读 operation 与数据。
- 告警规则与告警后端，由部署方负责。
- 日志的格式、目的地、级别过滤与脱敏，由 speed 的 log 模块负责。
- 认证与授权。服务只监听回环地址，observe 的 operation 声明为公开；引入远程访问时由 speed 的 authn 模块承担。
- 配置的真相，由 speed 的 config 模块负责；observe 只读取 `observe.*`。

## 术语表

| 术语 | English | 适用范围 | 定义 |
|---|---|---|---|
| 观察面 | observation surface | 本模块 | observe 对外提供的只读视图、变更流、指标与日志字段的合称。 |
| 投影 | projection | 本模块 | 从 train 的读取 operation 结果派生 dashboard 数据的过程，不复制状态。 |
| 视图 | view | 本模块 | 由 train 快照按消费者需要组织出的 JSON 结构。 |
| 变更页 | change page | 本模块 | 一次 cursor 增量读取返回的事件集合。 |
| 外封装 | envelope | 本模块 | 事件在 observe 输出中的固定外层，含 cursor、schema、type、at、target、segment_id 与 payload。 |

## 外部接口契约

### 通用约定

所有端点都是 GET，声明为公开，路径前缀为 `/api/v1/observe`。请求与应答为 JSON，指标端点除外。错误使用 speed 的 problem document，`type` 为 `urn:merge-train:` 加错误码，不新增错误码。

observe 的每个请求在处理时经 `http.Dispatcher` 分派一个进程内 GET 到 train 的 operation。分派目标是 `observe.train-endpoint` 指定的端，默认 `api`。分派请求继承调用方请求的上下文，调用方断开时 train 的长轮询随之取消。observe 自身不读取 SQLite、不查询 GitHub、不写任何表；分派的 `train.status` 首次注册 target 时由 train 读取远端 head 并写 `targets`，这是 train 的行为，不构成 observe 的写路径。

observe 端点不导出为 MCP 工具。MCP 调用方继续使用 train 的读取 operation 与 `train.event` MCP events 事件订阅；dashboard 与 CLI 走本文的 HTTP 端点。底层状态与报告仍经 train 的 MCP 工具可用，系统能力继续满足 MCP 与 HTTP 双入口的要求（REQ-operations-004）；observe 只增加 dashboard 需要的投影，不增加第二套 MCP 工具。

端点版本用 `Accept: application/vnd.merge-train.observe+json; version=1` 协商；省略 `Accept` 或省略版本参数时取 1。请求的主版本不是 1 时返回 406，附 `supported_schemas`。事件主版本由事件 payload 的 `schema_version` 单独表达，与端点版本无关。

通用应答头：

| 头 | 值 |
|---|---|
| `Content-Type` | `application/json; charset=utf-8`；指标端点为 `text/plain; version=0.0.4; charset=utf-8` |
| `X-Observe-Schema` | `merge-train.observe/v1` |
| `X-Observe-Cursor` | `observe.train` 返回的 cursor；变更页用应答体的 `next_cursor` |
| `ETag` | `observe.train` 为弱 ETag，写成 `W/"<64 位小写十六进制 SHA-256>"`；摘要对 `TrainView` 各合并段的 `age_seconds` 置零后的 JSON 编码计算；`If-None-Match` 命中返回 304，无应答体 |
| `Cache-Control` | `no-store` |

### operation

| 操作名 | 方法与路径 | 请求 | 成功应答 | 需求 |
|---|---|---|---|---|
| `observe.trains` | `GET /api/v1/observe/trains` | 无 | `FleetView` | REQ-observability-001、REQ-observability-006 |
| `observe.train` | `GET /api/v1/observe/trains/{target}` | 路径参数 `target` | `TrainView` | REQ-observability-001、REQ-observability-002 |
| `observe.changes` | `GET /api/v1/observe/trains/{target}/changes` | `cursor`、`wait` | `ChangePage` | REQ-observability-003、REQ-observability-004、REQ-observability-008 |
| `observe.report` | `GET /api/v1/observe/report` | 可选 `target`、可选 `since` | `ReportView` | REQ-observability-005 |

路径参数中的 `target` 与 train 使用同一编码：`/` 写作 `~`，例如 `integ/release-1` 写作 `integ~release-1`；服务解析路径时还原。查询参数中的 `target` 使用原名。
| `observe.metrics` | `GET /api/v1/observe/metrics` | 可选 `target` | Prometheus 文本 | REQ-observability-001、REQ-observability-005 |

### `observe.trains`

返回所有已知 target 的摘要。target 列表来自 `train.config` 的 `targets`，每项的 `name` 投影为 `target`，`source` 原样投影。请求没有参数。

`FleetView`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `schema` | string | `merge-train.observe.fleet/v1` |
| `targets` | array | `FleetEntry`，按 `target` 字典序排列 |

`FleetEntry`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `target` | string | target 分支名 |
| `source` | string | `configured` 或 `implicit`，来自 `train.config` |
| `phase` | string | `idle`、`running`、`failed`、`broken`、`paused` 或 `unknown` |
| `cursor` | integer | 该 target 当前事件 cursor |
| `head` | string | target head |
| `next_base` | string | 下一基点 |
| `open_segments` | integer | 未落地合并段数 |
| `failed_segments` | integer | 未落地且 `state=failed` 的合并段数 |
| `broken` | bool | 是否处于断枝 |
| `paused` | bool | 是否手动暂停 |
| `observed_at` | time | 快照时间 |

单个 target 的 `train.status` 读取失败时，该 target 仍出现在 `targets` 中，`phase` 为 `unknown`，其余字段为空或零，`observed_at` 为零时间；失败原因写入日志，不写入应答。全部 target 都读取失败时返回 `dependency-unavailable` 503。`train.config` 读取失败时返回 `dependency-unavailable` 503。

### `observe.train`

返回一个 target 的当前视图。observe 直接分派 `train.status(target)`；target 不匹配 `allowed-targets` 时返回 `invalid-request` 400，远端分支不存在时返回 `not-found` 404。

`observe.train` 的 `ETag` 是弱 ETag，写成 `W/"<64 位小写十六进制 SHA-256>"`，由应答内容算出：复制 `TrainView`，在副本中把每个 `SegmentView` 的 `age_seconds` 置零，对副本做 JSON 编码，再对编码结果取 SHA-256。`target`、`cursor`、`observed_at`、各合并段的状态与明细等字段都参与计算；只有 `age_seconds` 的值不参与，它随调用时间变化，不代表视图内容变化。排除 `age_seconds` 后内容相同则两次应答的 ETag 相同，`If-None-Match` 按弱比较匹配，带不带 `W/` 的同一摘要都命中并返回 304；304 没有应答体，客户端按本地保存的 `accepted_at` 与当前时间重算 `age_seconds`。任一其他字段变化时 ETag 不同，携带旧值的 `If-None-Match` 不命中，返回 200 与新应答体。

`TrainView`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `schema` | string | `merge-train.observe.train/v1` |
| `target` | string | target 分支名 |
| `cursor` | integer | `train.status.cursor` |
| `observed_at` | time | `train.status.observed_at` |
| `head` | string | target head |
| `next_base` | string | 下一基点 |
| `phase` | string | 按本文的优先级计算 |
| `segments` | array | `SegmentView`，按接收顺序 |
| `breakage` | null 或 object | `since`、`failing`、`last_passed` |
| `paused` | null 或 object | `since`、`reason` |
| `resources` | array | `ResourceView`，按 `kind`、`pool` 排序 |

`SegmentView`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `id` | integer | 合并段 id，也是接收顺序 |
| `position` | integer | 在未落地合并段中的位置，从 1 开始 |
| `kind` | string | `segment` 或 `urgent` |
| `branch` | string | 合并段分支名 |
| `base` | string | 合并段 base |
| `head` | string | 合并段 head |
| `state` | string | `accepted`、`checking`、`passed` 或 `failed` |
| `phase` | string | `queued`、`checking`、`waiting`、`ready`、`blocked` 或 `failed` |
| `tag` | string | 不透明关联标识 |
| `requested_by` | string | 提交方标识 |
| `accepted_at` | time | 接收时间 |
| `age_seconds` | integer | `now - accepted_at`，小于零时取 0 |
| `blocker` | object | `reason` 与 `detail`，来自 `train.status` 的 `blocked_by` 与 `blocked_detail` |
| `failure` | null 或 object | 失败证据，原样投影 `train.status` 的 `failure` |

`ResourceView`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `pool` | string | runner label 或 `hosted` |
| `kind` | string | `self-hosted` 或 `hosted` |
| `online` | integer | self-hosted 在线数；hosted 为 0 |
| `busy` | integer | self-hosted 忙碌数，包含全部在跑检查；hosted 为 0 |
| `pending` | integer | 本服务已放行但 GitHub 快照尚未反映的预约数；没有预约时为 0 |
| `max_concurrent_jobs` | null 或 integer | hosted 并发上限；self-hosted 为 `null` |
| `in_progress` | integer | hosted 在跑的 job 数；self-hosted 为 0 |
| `available` | null 或 integer | 扣除 `pending` 后的可用量；hosted 未设上限时为 `null` |

target 的 `phase` 按以下优先级取第一个成立的取值：

1. `paused`：`paused` 非空。
2. `broken`：`breakage` 非空。
3. `failed`：任一未落地合并段 `state=failed`。
4. `running`：`segments` 非空。
5. `idle`：其余情况。

### `observe.changes`

按 cursor 读取事件增量。`cursor` 是上一次应答的 `next_cursor`；省略时从当前最新 cursor 开始，不重放历史。`wait` 是最长等待秒数，取值 0 到 30，默认 0。

`observe.changes` 是 `train.events` 的回读路径；MCP events 的 `train.event` 订阅由 train 的 `train.event` 事件来源在只读事务中读取 `events` 表，经 speed mcp 的 `events/stream` 交付，不经过 observe。`observe.changes` 继续透传 `cursor-expired`，不支持订阅的调用方仍可从这里拉取保留期内事件。

`ChangePage`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `schema` | string | `merge-train.observe.changes/v1` |
| `cursor` | integer | 请求的 cursor；省略时为开始读取时的最新 cursor |
| `next_cursor` | integer | 本页最后一个事件的 cursor；没有事件时等于 `cursor` |
| `has_more` | bool | 是否因分页上限还有未返回的事件 |
| `unsupported_event_id` | null 或 integer | 遇到不支持主版本的事件 id；没有时为 `null` |
| `events` | array | `Change`，按 cursor 升序；兼容前缀仍交付 |

`Change`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `cursor` | integer | 事件的 `id`，对调用方不透明 |
| `schema` | string | 事件外封装的 schema，当前为 `merge-train.observe.event/v1` |
| `type` | string | 事件类型，取值见下表 |
| `at` | time | 事件时间 |
| `target` | string | target 分支名 |
| `segment_id` | null 或 integer | 段级事件的合并段 id；target 级事件为 `null` |
| `known` | bool | 是否为当前主版本已知的事件类型 |
| `payload` | object | 事件字段，至少含整数 `schema_version` |

`payload` 的映射规则：原事件的顶层定位字段 `id`、`type`、`at`、`segment_id` 进入外封装；`target` 由请求路径填入；其余顶层字段进入 `payload`。原事件没有 `schema_version` 时按 1 读取并补入 `payload`；`schema_version` 必须为正整数，否则按不支持的事件处理。`payload` 中未知字段原样保留。

事件 payload 的稳定面：

| 事件类型 | `payload` 稳定字段 |
|---|---|
| `segment_accepted` | `schema_version`、`kind`、`branch`、`base`、`head`、`tag`、`requested_by`；urgent 时另有 `reason`、`voided_segments` |
| `segment_retry_requested` | `schema_version`、`requested_by`、`run_ids` |
| `run_started` | `schema_version`、`run_id`、`run_url`、`trigger`、`started_at` |
| `run_finished` | `schema_version`、`run_id`、`run_url`、`verdict`、`conclusion`、`started_at`、`ended_at`、`failed_jobs`、`failed_tests` |
| `segment_failed` | `schema_version`、`run_ids`、`failure` |
| `segment_passed` | `schema_version`、`run_ids`、`accepted_failure`、`reason` |
| `segment_voided` | `schema_version`、`reason`、`reason_detail`、`by`、`next_base` |
| `segment_landed` | `schema_version`、`base`、`head`、`landed_at`、`duration_seconds` |
| `target_breakage_opened` | `schema_version`、`since`、`failing`、`last_passed` |
| `target_breakage_closed` | `schema_version`、`since`、`closed_at`、`fixed_by`（含 `segment_id` 与 `head`） |
| `target_paused` | `schema_version`、`since`、`reason`、`requested_by` |
| `target_resumed` | `schema_version`、`since`、`reason`、`requested_by` |
| `target_changed_externally` | `schema_version`、`previous_head`、`new_head`、`voided_segments` |
| `target_missing` | `schema_version`、`last_head`、`voided_segments` |

事件的触发条件与语义由 [train 模块](design-train.md)定义；上表只固定 observe 输出的字段集合。新增事件类型在同一主版本内属于兼容变更，`known` 为 `false`，`payload` 原样返回。

### `observe.report`

返回一个 target 或全部 target 的报告。`target` 省略时聚合 `train.config` 中的全部 target。`since` 为 RFC3339 时间，省略时取当前时间减去 `observe.report-window`；早于 30 天前或晚于当前时间返回 `invalid-request` 400。

`ReportView`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `schema` | string | `merge-train.observe.report/v1` |
| `from` | time | 各 target 报告 `from` 的最小值；没有 target 时为请求的 `since` 或默认窗口起点 |
| `to` | time | 各 target 报告 `to` 的最大值 |
| `targets` | array | `TargetReport`，按 `target` 字典序排列 |
| `total` | object | 聚合后的 `ReportTotals` |
| `errors` | array | 单个 target 读取失败时的 `target` 与 `cause`；成功时为空数组 |

`TargetReport`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `target` | string | target 分支名 |
| `landed` | array | 每项含 `segment_id`、`tag`、`base`、`head`、`landed_at`、`duration_seconds` |
| `voided` | array | 每项含 `segment_id`、`tag`、`reason`、`reason_detail`、`voided_at` |
| `checks` | object | `runs`、`passed`、`failed`、`median_run_seconds` |
| `rates` | object | `first_pass`、`first_pass_numerator`、`first_pass_denominator`、`median_time_to_land_seconds` |
| `breakages` | array | 每项含 `since`、`failing`；已关闭时含 `closed_at` |
| `retries` | integer | 窗口内 `train.retry` 操作接受次数 |
| `urgent_inserts` | integer | 窗口内 `kind=urgent` 合并段的接收数 |
| `performance` | object | `histograms` 与 `jobs`，原样复制 `train.report`；`jobs` 按 required check 名称分组 |
| `has_more` | object | 各列表是否因 train.report 的 limit 截断，原样复制 |

`landed`、`voided` 的 `tag` 由 `train.report` 原样转来，没有时为空字符串；取值见 [train 模块](design-train.md)的 `train.report` 一节。

`ReportTotals`：

| 字段 | 类型 | 含义 |
|---|---|---|
| `landed` | integer | 各 target `landed` 数之和 |
| `voided_by_reason` | object | 按 `reason` 求和的作废数 |
| `check_runs` | integer | 各 target `checks.runs` 之和 |
| `check_passed` | integer | 各 target `checks.passed` 之和 |
| `check_failed` | integer | 各 target `checks.failed` 之和 |
| `first_pass` | number | 各 target `rates.first_pass_numerator` 之和除以 `first_pass_denominator` 之和；分母为 0 时省略 |
| `first_pass_numerator` | integer | 各 target `rates.first_pass_numerator` 之和 |
| `first_pass_denominator` | integer | 各 target `rates.first_pass_denominator` 之和 |
| `median_time_to_land_seconds` | integer | 汇总各 target 的 `landed[].duration_seconds` 后的中位数 |
| `open_breakages` | integer | 没有 `closed_at` 的断枝数 |
| `breakage_seconds` | integer | 已关闭断枝的 `closed_at` 与 `since` 之差的秒数之和 |
| `retries` | integer | 各 target `retries` 之和 |
| `urgent_inserts` | integer | 各 target `urgent_inserts` 之和 |

`ReportTotals` 不聚合 `performance` 的直方图与 `jobs`；这些明细按 `TargetReport.performance` 查看，Prometheus 指标也按 target 给出。

### `observe.metrics`

返回 Prometheus 文本格式的当前样本。`target` 可选，省略时返回全部 target。正文按指标名与标签排序，保证同一状态下的输出稳定。

指标定义：

| 指标名 | 类型 | 单位 | 标签 | 来源与计算 |
|---|---|---|---|---|
| `merge_train_open_segments` | gauge | 1 | `target`、`state` | 按 `TrainView.segments[].state` 计数；`state` 取 `accepted`、`checking`、`passed`、`failed`，缺省为 0 |
| `merge_train_queue_depth` | gauge | 1 | `target` | `TrainView.segments` 的长度 |
| `merge_train_blocked_segments` | gauge | 1 | `target`、`reason` | 按 `blocker.reason` 计数；`reason` 取 `failure_pending`、`branch_protected`、`breakage`、`paused`、`resources`、`predecessor_not_landed`、`waiting_for_check`、`none`，缺省为 0 |
| `merge_train_target_broken` | gauge | 1 | `target` | `breakage` 非空为 1，否则为 0 |
| `merge_train_target_paused` | gauge | 1 | `target` | `paused` 非空为 1，否则为 0 |
| `merge_train_oldest_segment_age_seconds` | gauge | s | `target`、`state` | 同状态未落地合并段的最大 `age_seconds`；没有该状态时为 0 |
| `merge_train_resources_available` | gauge | 1 | `target`、`pool` | `ResourceView.available`；值为 `null` 时不输出该样本 |
| `merge_train_first_pass_ratio` | gauge | 1 | `target` | `TargetReport.rates.first_pass`；没有已落地合并段时不输出 |
| `merge_train_time_to_land_seconds` | gauge | s | `target` | `TargetReport.rates.median_time_to_land_seconds`；没有已落地合并段时不输出 |
| `merge_train_last_observed_timestamp_seconds` | gauge | s | `target` | `TrainView.observed_at` 的 Unix 秒 |
| `merge_train_landed_30d` | gauge | 1 | `target` | `train.report` 默认 30 天窗口内 `TargetReport.landed` 的长度 |
| `merge_train_voided_30d` | gauge | 1 | `target`、`reason` | 30 天窗口内 `TargetReport.voided` 按 `reason` 计数 |
| `merge_train_check_runs_30d` | gauge | 1 | `target`、`result` | 30 天窗口内 `result` 取 `passed`、`failed`、`other`；`other` 为 `runs - passed - failed`，小于 0 时取 0 |
| `merge_train_retries_30d` | gauge | 1 | `target` | 30 天窗口内 `train.retry` 操作接受次数，取 `TargetReport.retries` |
| `merge_train_urgent_inserts_30d` | gauge | 1 | `target` | 30 天窗口内 urgent 合并段接收数，取 `TargetReport.urgent_inserts` |
| `merge_train_check_run_duration_seconds` | histogram | s | `target`、`result` | 检查运行耗时，`result` 取 `passed`、`failed`、`other`；`actions` 里有该 run id 的 `cancel_run` 动作且 `conclusion` 为 `cancelled` 的运行不计入 |
| `merge_train_check_duration_seconds` | histogram | s | `target`、`result` | 单个 required check-run 的耗时，`result` 同上；Actions job 与同名 check-run 对应 |
| `merge_train_check_wait_seconds` | histogram | s | `target`、`kind` | 合并段从接收到首次检查运行开始的时间，`kind` 取 `segment`、`urgent`；段作废之后才出现第一个检查运行的，不计入 |
| `merge_train_land_wait_seconds` | histogram | s | `target` | 合并段从检查通过到落地的时间 |
| `merge_train_failure_wait_seconds` | histogram | s | `target`、`action` | 失败合并段从进入 `failed` 到调用方动作、超时或间接作废的等待，`action` 取 `retry`、`accept`、`cancel`、`timeout`、`superseded`、`urgent_insert`、`target_changed`、`branch_changed`、`target_missing` |
| `merge_train_segment_duration_seconds` | histogram | s | `target`、`kind`、`outcome` | 合并段从接收到结束的总耗时，`outcome` 取 `landed`、`voided` |
| `merge_train_breakage_duration_seconds` | histogram | s | `target` | 断枝从打开到关闭的持续时间 |
| `merge_train_operation_duration_seconds` | histogram | s | `operation`、`status` | operation 处理耗时，不含长轮询等待与 HTTP `train.watch` 流式调用；MCP events 订阅请求不计入；Guard 重放的 `train.status` 按普通 `train.status` 请求计一个样本；`operation` 取 operationId，`status` 为 HTTP 状态码 |
| `merge_train_events_wait_seconds` | histogram | s | `operation` | 长轮询实际等待时长，`operation` 取 `train.events` 或 `observe.changes` |
| `merge_train_github_request_duration_seconds` | histogram | s | `method`、`outcome` | 每次 GitHub REST 请求耗时，`method` 为 Client 方法名，`outcome` 取 `ok`、`error`、`not_declared`；`not_declared` 仅用于 `RequiredChecks` 读取分支保护或 ruleset 时被视为该来源未声明的 404 与套餐不可用 403；不含限流门等待 |
| `merge_train_tick_duration_seconds` | histogram | s | `target` | 每个 target 的 tick 从取得工作锁到结束的耗时 |
| `observe_requests_total` | counter | 1 | `operation`、`status` | 本进程处理的 observe 请求数，按操作名与 HTTP 状态码 |
| `observe_events_delivered_total` | counter | 1 | `type` | 本进程通过变更页交付的事件数 |
| `observe_schema_incompatible_total` | counter | 1 | `target`、`event_type` | 本进程遇到不支持主版本的次数 |

直方图的固定分桶如下，表中的数值为秒上界，最后隐含 `+Inf`：

| 指标 | 上界 |
|---|---|
| `merge_train_operation_duration_seconds` | 0.005、0.01、0.025、0.05、0.1、0.25、0.5、1、2.5、5、10、30 |
| `merge_train_events_wait_seconds` | 0.1、0.5、1、2.5、5、10、20、30 |
| `merge_train_github_request_duration_seconds` | 0.05、0.1、0.25、0.5、1、2.5、5、10、20 |
| `merge_train_tick_duration_seconds` | 0.001、0.005、0.01、0.05、0.1、0.5、1、5 |
| `merge_train_check_run_duration_seconds`、`merge_train_check_duration_seconds`、`merge_train_segment_duration_seconds` | 5、15、30、60、120、300、600、1200、1800、3600、7200 |
| `merge_train_check_wait_seconds`、`merge_train_land_wait_seconds`、`merge_train_failure_wait_seconds` | 1、5、15、30、60、120、300、600、1800 |
| `merge_train_breakage_duration_seconds` | 60、300、600、1800、3600、14400、86400 |

`operation` 标签取 operationId。MCP 工具调用重放的 HTTP 请求按对应 operation 计一次，MCP 传输层请求与 `/mcp/train` 的 `events/*` 订阅请求不在 operation 路由，不另计；observe 经 `Dispatcher` 转发的内部请求带标记，不重复计量。长轮询 operation 的处理耗时不包含实际等待，等待时长单独记入 `merge_train_events_wait_seconds`。HTTP `train.watch` 是长连接 SSE，不记入 `merge_train_operation_duration_seconds`，观察中间件在路由匹配时跳过它。Guard 重放的 `train.status` 不带 observe 私有内部标记，按普通 `train.status` 请求计一个样本，一次重放计一个样本，没有任何路径跳过它；订阅打开与事件投递都不增加 operation 样本。

指标集合使用 gauge、counter 与 histogram。比率限制在 0 到 1；时长、计数与年龄小于 0 时取 0。`merge_train_*_30d` 与报告直方图是 30 天窗口快照，不保证单调；`observe_*` 计数器与进程内直方图（operation、events wait、github request、tick）由本进程维护，重启后归零。报告直方图按窗口内完成事件计算，分桶与上表一致。

OpenTelemetry 映射：gauge 映射为可观察 gauge，counter 映射为可观察 counter；进程内直方图由记录器的 `RecordHistogram` 直接写入带相同桶边界的同步 OTel Histogram 仪器，不在收集回调里重放累计桶。30 天窗口的报告直方图只在 Prometheus 文本输出，不写入 OTel 回调，避免窗口快照被重复累加。仪器作用域名为 `merge-train/observe`，属性名与标签名相同。observe 从注册表取 `speed` observability 模块交付的 `MeterProvider`，为 gauge 与 counter 注册收集回调；该能力缺席时跳过 OpenTelemetry 注册，Prometheus 端点仍按本文计算并输出。

Prometheus 文本由同一个收集函数生成，不依赖 OpenTelemetry 导出器。每个指标输出一行 `# HELP` 与一行 `# TYPE`，随后输出样本；直方图输出 `_bucket`（带 `le` 标签，最后一条为 `+Inf`）、`_sum` 与 `_count`；标签值按 Prometheus 文本格式转义；浮点数用最短往返表示，整数不带小数点。target 过滤与 `observe.train` 使用同一校验：不匹配 `allowed-targets` 返回 400，不存在返回 404。单个 target 收集失败时省略该 target 的样本并写日志；target 集合非空且全部收集失败时返回 `dependency-unavailable` 503；target 集合为空时返回 200 空文本。`train.config` 读取失败时返回 `dependency-unavailable` 503。

### 日志字段

observe 经 speed log 的 `Named("observe")` 取得 logger，模块名写入 `module` 属性。追踪模块在请求路径上绑定的 `trace_id` 与 `span_id` 原样保留。observe 不改变日志格式、目的地、级别过滤与脱敏。

领域字段：

| 字段 | 类型 | 含义 |
|---|---|---|
| `operation` | string | `observe.trains`、`observe.train`、`observe.changes`、`observe.report` 或 `observe.metrics` |
| `target` | string | target 分支名 |
| `cursor` | integer | 请求的 cursor |
| `next_cursor` | integer | 应答的 cursor |
| `latest_cursor` | integer | 当前最新事件 cursor |
| `supported_schema` | string | 本服务支持的事件主版本 |
| `event_type` | string | 事件类型 |
| `event_schema` | string | 事件外封装的 schema |
| `segment_id` | integer | 合并段 id |
| `wait_seconds` | number | 请求的长轮询等待秒数 |
| `duration_ms` | integer | 一次分派或一次收集的耗时 |
| `error_type` | string | 失败的类别 |
| `cause` | string | 失败原因文本，不含请求体、查询串或凭据 |

observe 写出的记录：

| 消息 | 级别 | 字段 | 触发 |
|---|---|---|---|
| `observe.train_read_failed` | error | `operation`、`target`、`cause` | 分派 train 的读取 operation 失败，或返回 problem document |
| `observe.schema_incompatible` | warn | `target`、`event_type`、`event_schema`、`cursor` | 事件主版本高于本服务支持的主版本 |
| `observe.report_target_failed` | warn | `target`、`cause` | 单个 target 的报告读取失败 |
| `observe.metrics_collect_failed` | warn | `target`、`cause` | 单个 target 的指标收集失败 |

请求本身的访问日志由 speed http 写出，observe 不重复记录。

### 配置

| 键 | 默认 | 含义 |
|---|---|---|
| `observe.train-endpoint` | `api` | 承载 train operation 的 speed http 端名 |
| `observe.page-size` | `200` | 变更页单次返回的最大事件数，最大 1000 |
| `observe.report-window` | `24h` | `observe.report` 省略 `since` 时的默认窗口，取 1h 到 29d |
| `observe.metrics` | `true` | 是否注册指标端点 |
| `observe.metrics-timeout` | `2s` | 指标收集单次分派的超时 |

配置在启动时校验：`train-endpoint` 非空且指向已声明的端点，`page-size` 取 1 到 1000，`report-window` 取 1h 到 29d，`metrics-timeout` 大于 0。任一不满足时以 `config-error` 终止启动。`metrics` 为 false 时不注册指标端点，请求由 speed http 返回 404。

## 依赖

| 依赖 | 用途 | 约束 |
|---|---|---|
| speed `http` 的 `Dispatcher` | 在进程内把 GET 请求交给承载 train operation 的端 | 排他交付；`Dispatch` 可并发调用；`ErrUnknownEndpoint` 与 `ErrNotAccepting` 不写应答 |
| train 的 `train.status`、`train.events`、`train.report`、`train.config` | 视图、变更、报告与 target 列表的唯一数据来源 | 只调用 GET；只依赖 JSON 契约，不依赖 `internal/train` 的 Go 类型 |
| speed `log` | `Named("observe")`、上下文 logger、字段绑定 | 不定义格式与目的地，不绕过脱敏 |
| speed `observability` 的 `MeterProvider` | OpenTelemetry 指标上报 | 可选；缺席时跳过上报，指标端点仍工作 |
| 进程内指标记录器 | 保存接口、长轮询等待、GitHub 请求与 tick 的直方图，供指标端点读取 | 宿主创建并注入；不持久化，重启归零 |
| 时钟接口 | 计算 `age_seconds`、默认报告窗口与指标时间戳 | 测试注入 |

依赖方向满足[架构](../architecture.md)的不变量：observe 依赖 speed 的 http、log 与 observability，依赖 train 的 HTTP operation 契约；train 不依赖 observe，speed 模块不认识 observe 的类型。进程内指标记录器由宿主注入，train、github 与 observe 只依赖记录接口。observe 自身不读取 SQLite，不调用 git，不调用 GitHub；分派的读取 operation 由 train 执行，首次 `train.status` 可能让 train 注册 target 并读取远端 head。`Dispatcher` 把请求交回同一个监听的处理链，observe 看到的结果与直接调用 train operation 相同；内部请求通过 speed http 的内部调度选项带标记，公开请求头不能伪造，观察中间件不重复计量。

## UML 图

### dashboard 拉取

dashboard 先取视图，再按 cursor 长轮询变更。视图与变更页都经 observe 的端点进入，observe 再经 `Dispatcher` 在进程内调用 train 的读取 operation；`train.status` 直接读数据库快照，不经过 target actor；observe 不接触 GitHub。

```mermaid
sequenceDiagram
    participant D as dashboard
    participant O as observe
    participant H as speed http Dispatcher
    participant T as train operation
    participant DB as SQLite

    D->>O: GET /api/v1/observe/trains/main
    O->>H: Dispatch GET /api/v1/trains/main/status
    H->>T: train.status
    T->>DB: 只读事务读快照
    DB-->>T: target head、next_base、segments、cursor
    T-->>H: JSON 应答
    H-->>O: JSON 应答
    O-->>D: TrainView、ETag、X-Observe-Cursor
    loop cursor 长轮询
        D->>O: GET /changes?cursor=1842&wait=30
        O->>H: Dispatch GET /api/v1/trains/main/events?since=1842&wait=30
        H->>T: train.events
        alt 有新事件
            T-->>H: 事件数组与 next_cursor
            H-->>O: JSON 应答
            O-->>D: ChangePage、next_cursor
        else 等待超时
            T-->>H: 空事件数组与原 cursor
            H-->>O: JSON 应答
            O-->>D: 空 ChangePage、原 cursor
        end
    end
```

长轮询在调用方断开时取消：observe 把请求上下文交给分派请求，train 的等待随之结束，observe 不写错误日志。视图与变更页的读取都不加锁，多个 dashboard 可以并发拉取。

### 事件 schema 版本演进

同一主版本只允许兼容变更；删除、改名、改类型或改语义进入新的主版本。服务只读取自己声明的主版本，遇到更高的主版本时停在兼容边界。

```mermaid
stateDiagram-v2
    state "v1（当前）" as v1
    state "v2" as v2
    [*] --> v1
    v1 --> v1: 追加字段、增加事件类型
    v1 --> v2: 删除、改名、改类型或改语义
    v2 --> [*]
```

`v1` 的自环表示同一主版本内的兼容变更：消费方忽略未知字段，未知事件类型以 `known=false` 原样交付。进入 `v2` 需要同时提供新的读取契约；本服务在 `supported_schema` 为 `merge-train.observe.event/v1` 时遇到 `v2` 事件，停止当前页并以 200 交付兼容前缀、`unsupported_event_id` 与最后一个可读事件的 `next_cursor`，不跳过不能解析的事件。

## 核心数据结构

```go
type Cursor int64

type Change struct {
    Cursor    Cursor         `json:"cursor"`
    Schema    string         `json:"schema"`
    Type      string         `json:"type"`
    At        time.Time      `json:"at"`
    Target    string         `json:"target"`
    SegmentID *int64         `json:"segment_id"`
    Known     bool           `json:"known"`
    Payload   map[string]any `json:"payload"`
}

type MetricSample struct {
    Name      string
    Type      string            // gauge、counter 或 histogram
    Labels    map[string]string
    Value     float64
    Histogram *HistogramSample
}

type HistogramSample struct {
    Bounds []float64
    Counts []uint64 // 与 Bounds 等长加一，按上界累计，最后一项为 +Inf
    Sum    float64
    Count  uint64
}
```

数据结构的不变量：

- `Change.Cursor` 在一次变更页内严格递增；`ChangePage.NextCursor` 等于最后一个已交付事件的 cursor，没有事件时等于请求的 cursor。
- `TrainView.Cursor` 等于同一时刻 `train.status.cursor`；`TrainView.ObservedAt` 等于 `train.status.observed_at`。两者与 `train.status` 的对应字段在同一分派结果内取得，不跨两次读取拼接。
- `Change.Payload["schema_version"]` 为正整数；原事件缺失该字段时按 1 读取；非正整数按不支持主版本处理。`Change.Schema` 由主版本决定，当前固定为 `merge-train.observe.event/v1`。
- `MetricSample.Name` 取自指标定义表，`Labels` 的键取自该表声明的标签集合；标签值不包含合并段 id、提交 SHA 或自由文本，避免无界基数。`target` 标签的数量由 `train.max-targets` 限定。检查或 job 名称不进入 Prometheus 标签，只保留在报告 JSON 与 MCP 结果中。
- `HistogramSample.Bounds` 取指标定义表的固定分桶，`Counts` 按上界累计；`Count` 等于最后一项，也等于 `+Inf` 桶计数。
- `ReportView.Total` 的计数等于 `targets` 中对应字段之和；`median_time_to_land_seconds` 由汇总的 `landed[].duration_seconds` 计算，不由各 target 的中位数再平均。

### 进程内指标记录器

共享组件位于 `internal/metrics`，不依赖任何业务模块；宿主在 serve 装配时创建它，交给 observe、train，train 再传给 github。观察中间件、train、github 与 observe 都只依赖这个包，业务模块之间不互相 import。

```go
type Labels map[string]string

type Recorder interface {
    RecordHistogram(name string, labels Labels, seconds float64)
}

type Histogram struct {
    Name   string
    Labels Labels
    Bounds []float64
    Counts []uint64
    Sum    float64
    Count  uint64
}

type Reader interface {
    Histograms() []Histogram
}
```

- `RecordHistogram` 按指标定义表校验指标名、标签键与标签值；未知名称、未知标签或非法值丢弃样本，不 panic，不阻塞调用方。合法样本同时写入进程内累计桶与可用的同步 OTel Histogram 仪器，OTel 不通过收集回调重放桶。
- 记录器按指标名与标签组合保存累计桶计数与和，并发安全；标签组合数由固定枚举与 `allowed-targets` 限定，`train.max-targets` 限制动态 target 记录总数；检查或 job 名称不进入记录器。
- `Histograms` 返回按指标名与标签排序的副本；进程内直方图随进程生命周期，重启后归零。
- observe 在 serve 装配时向 `api` 端点注册 `StageObserve` 观察中间件。中间件只记录已注册 operation 路由：MCP 传输层、静态路由与 HTTP `train.watch` 跳过，MCP 工具调用重放的 operation 路由计一次；`/mcp/train` 的 events 订阅请求不在 operation 路由，不计入；observe 通过 speed http 的内部调度选项发起分派，该选项在请求上下文打标记，公开请求头不能伪造，带标记的内部请求跳过。Guard 重放的 `train.status` 不带该私有内部标记，按普通 `train.status` 请求计一个样本，一次重放计一个样本，没有任何路径跳过它。中间件在上下文中放入一个可变的 wait 计量器，`train.events` 与 `observe.changes` 的 handler 向它累加实际等待秒数；中间件从总耗时扣除后记入 operation 耗时，等待时长单独记入 events wait。
- `observe.metrics` 为 false 时宿主注入空实现；train 与 github 收到 nil 或空实现时跳过记录，行为不变。

## 核心算法与流程

### 走查

初始状态：target `main` 的最新事件 cursor 为 1842，dashboard 没有本地 cursor。

1. dashboard 调用 `observe.trains`，得到 `main` 的 `cursor=1842`、`open_segments=2`、`phase=running`。
2. dashboard 调用 `observe.train`，得到 `TrainView`，`cursor=1842`，应答头 `ETag: W/"<64 位小写十六进制 SHA-256>"`。dashboard 保存 `cursor` 与各合并段的 `accepted_at`。
3. dashboard 调用 `observe.changes?cursor=1842&wait=30`。observe 分派 `train.events?since=1842&wait=30`。此时事件 1843 为 `segment_failed`，1844 为 `segment_voided`，train 立即返回两条事件。observe 输出 `next_cursor=1844`、`has_more=false`，dashboard 更新本地 cursor。
4. dashboard 再次调用 `observe.changes?cursor=1844&wait=30`。30 秒内没有新事件，train 返回空数组；observe 输出 `cursor=1844`、`next_cursor=1844`、`events=[]`。
5. dashboard 根据 1843 的失败证据调用 train 的 `train.retry`。这条写路径不经过 observe。下一次 `observe.train` 读到合并段回到 `checking`，`phase=checking`。

### 视图投影

1. 分派 `train.status(target)`。失败时按错误表映射，不返回部分视图。
2. 把 train.status 的 target 级字段映射到 `TrainView`：`target`、`next_base`、`resources`、`observed_at`、`cursor` 原样；`target_head` 映射为 `head`；`broken` 映射为 `breakage`；`paused` 的 `false` 写 `null`，对象原样。
3. 遍历 `segments`，按接收顺序生成 `SegmentView`：`segment_id` 映射为 `id`，`blocked_by` 与 `blocked_detail` 映射为 `blocker.reason` 与 `blocker.detail`，其余字段原样。`age_seconds` 取当前时间与 `accepted_at` 之差，小于零时取 0。
4. 计算每个合并段的 `phase`：
   - `state=accepted` 为 `queued`。
   - `state=checking` 为 `checking`。
   - `state=failed` 为 `failed`。
   - `state=passed` 且 `blocked_by=predecessor_not_landed` 为 `waiting`。
   - `state=passed` 且 `blocked_by=none` 为 `ready`。
   - `state=passed` 且其余阻塞原因为 `blocked`。
5. 把 `resources` 的对象按键展开为 `ResourceView` 数组。键等于 `hosted` 时 `kind=hosted`，否则 `kind=self-hosted`、`pool` 取键名。数组按 `kind`、`pool` 排序。
6. 按 target `phase` 的优先级计算 `TrainView.phase`。
7. 生成弱 `ETag`：复制 `TrainView`，在副本中把每个 `SegmentView` 的 `age_seconds` 置零后做 JSON 编码，取编码结果的 SHA-256，写成 `W/"<64 位小写十六进制串>"`。`If-None-Match` 按弱比较命中时返回 304；客户端用 `accepted_at` 重算 `age_seconds`。

`observe.trains` 对每个 target 执行一次 `train.status`，只取摘要字段；单个 target 失败时写 `observe.train_read_failed` 并继续。target 列表来自 `train.config`，`name` 复制为 `target`，`source` 原样复制。

### cursor 增量与长轮询

1. 解析 `cursor` 前先分派 `train.status(target)` 取当前最新事件位置 `latest`。`cursor` 省略时以 `latest` 为起点，立即返回空事件数组；提供 `cursor` 时继续下一步。
2. 校验 `cursor` 为不小于 0 的整数。`cursor` 大于 `latest` 时返回 `invalid-request` 400，附 `latest_cursor`。
3. 解析 `wait`。低于 0 或高于 30 时返回 `invalid-request` 400。
4. 分派 `train.events?since=<cursor>&wait=<wait>&limit=<observe.page-size>`。请求上下文继承调用方上下文。train 返回 `cursor-expired` 时，observe 原样返回 410，附 `oldest_supported_cursor` 与 `latest_cursor`；train 的 `has_more` 只表示还有未返回的事件，observe 按自己的 `page-size` 截断并设置本页 `has_more`。
5. 对每条事件：
   - 读取 `payload.schema_version`，缺失按 1；不是正整数时与大于 1 同等处理。
   - 主版本大于 1 时停止本页，已映射的兼容前缀事件照常放进 `events` 并以 200 返回；`unsupported_event_id` 为该事件 id，`event_schema` 记为 `merge-train.observe.event/v<主版本>`（无法解析时为 `null`），`supported_schema=merge-train.observe.event/v1`，`has_more=true`，`next_cursor` 为最后一个兼容事件的 cursor；首个事件即不支持时 `next_cursor` 等于请求的 `cursor`，`events` 为空。调用方据此升级后从同一 cursor 重试。
   - 主版本等于 1 时映射为 `Change`；`type` 不在 v1 事件表内时 `known=false`，`payload` 原样返回。
6. 按 cursor 升序取前 `observe.page-size` 条。还有未返回的事件时 `has_more=true`，`next_cursor` 为最后一条已返回事件的 cursor；不得跳过未返回的事件推进 cursor。
7. 没有事件时返回空数组，`next_cursor` 等于请求的 cursor。

cursor 是事件 id，对调用方不透明；调用方只保存 `next_cursor` 并原样回传。observe 不设独立的事件保留窗口，cursor 的有效范围由 train 的事件保留期决定；该位置之后有事件已被清理时返回 `cursor-expired`，调用方用当前视图的 cursor 重新开始；保留范围内不因为新事件而跳过中间事件。

### 报告聚合

1. 确定 target 集合。请求给出 `target` 时只取该 target，不存在时返回 `not-found`；省略时取 `train.config` 的 `targets`。`train.config` 读取失败时返回 `dependency-unavailable` 503。
2. 对每个 target 分派 `train.report?since=<since>`。单个失败写入 `errors` 并继续；全部失败返回 `dependency-unavailable` 503。
3. 对每个成功报告，复制 `landed`、`voided`、`checks`、`rates`、`breakages`、`retries`、`urgent_inserts`、`performance` 与 `has_more`，形成 `TargetReport`。
4. 计算 `ReportTotals.landed`、`check_runs`、`check_passed`、`check_failed`、`retries`、`urgent_inserts` 为对应字段之和。
5. 计算 `voided_by_reason`：遍历全部 `voided[].reason` 求和。
6. 计算 `first_pass_numerator` 与 `first_pass_denominator` 为各 target 对应字段之和；分母大于 0 时 `first_pass = numerator / denominator`，否则省略 `first_pass`。
7. 计算 `median_time_to_land_seconds`：汇总全部 `landed[].duration_seconds`，排序后取中位数；元素个数为偶数时取中间两个的平均值并向下取整。
8. 计算 `open_breakages`：`breakages` 中没有 `closed_at` 的项数。计算 `breakage_seconds`：对每个有 `closed_at` 的项取 `closed_at - since` 的秒数，小于 0 时取 0，再求和。
9. `from` 取各 target 报告 `from` 的最小值；没有 target 时取请求的 `since` 或默认窗口起点。`to` 取各 target 报告 `to` 的最大值。

### 指标计算

1. 对请求涉及的每个 target，在 `observe.metrics-timeout` 内分派 `train.status` 与 `train.report`（省略 `since`，取默认 30 天窗口）。任一失败时记录 `observe.metrics_collect_failed`，跳过该 target。进程内指标记录器不经过分派，直接读取当前快照。
2. 从 `TrainView` 计算 gauge：未落地合并段数、队列深度、阻塞分布、断枝、暂停、最老合并段年龄、可用资源、最近观测时间。
3. 从 `TargetReport` 计算 30 天窗口的 gauge：首轮通过率、合并中位耗时、已落地数、按原因作废数、检查运行数、重试操作数、urgent 插入数。
4. 把 `TargetReport.performance.histograms` 转成 `HistogramSample`，添加 `target` 标签；把进程内指标记录器的 operation、长轮询等待、GitHub 请求与 tick 直方图转成同样的样本。`target` 过滤只影响带 `target` 标签的样本，全局直方图照常输出。
5. 把每个样本写入 `MetricSample`。Prometheus 渲染器按指标名、标签名与标签值排序输出，同一组标签只输出一次。
6. OpenTelemetry 收集回调调用同一个收集函数，把 gauge 与 counter 样本交给对应可观察仪器；进程内直方图由 `RecordHistogram` 在记录时同步写入 OTel Histogram，30 天窗口直方图只在 Prometheus 文本输出，不在回调中重放。回调不等待长轮询，也不持有锁；单个 target 失败只影响该 target 的观测值。
7. `observe_*` 计数器与进程内直方图由处理请求的代码以原子操作累加；进程重启后归零。

## 错误与失败语义

| 条件 | problem `type` | HTTP | 应答附加字段 | 行为 |
|---|---|---|---|---|
| `target` 不匹配 `allowed-targets` | `urn:merge-train:invalid-request` | 400 | `target`、`allowed_targets` | 不改变状态 |
| `target` 远端不存在，或报告未收录该 target | `urn:merge-train:not-found` | 404 | 无 | 不改变状态 |
| `cursor`、`wait`、`since` 格式或取值不合法 | `urn:merge-train:invalid-request` | 400 | 出错字段与允许范围 | 不改变状态 |
| `cursor` 大于当前最新 cursor | `urn:merge-train:invalid-request` | 400 | `latest_cursor` | 调用方从视图重新取 cursor |
| 该位置之后有事件已被清理 | `urn:merge-train:cursor-expired` | 410 | `oldest_supported_cursor`、`latest_cursor` | 调用方重新取视图并从当前 cursor 开始 |
| 请求的 `Accept` 版本不受支持 | `urn:merge-train:invalid-request` | 406 | `supported_schemas` | 不改变状态 |
| 事件主版本高于服务支持的主版本 | 无 | 200 | 兼容前缀 `events`、`event_schema`、`supported_schema`、`unsupported_event_id`、`has_more=true`、`next_cursor` | 变更页停在兼容边界并交付兼容前缀；调用方升级后从同一 cursor 重试 |
| train 快照尚未建立 | `urn:merge-train:dependency-unavailable` | 503 | `Retry-After` | 服务启动后短暂出现，调用方重试 |
| train 返回 problem document（400、404、410 等） | 原 problem `type` | 原状态码 | 原字段 | 原样透传，不写 `observe.train_read_failed`，不映射 503 |
| train 分派失败、传输失败或返回 5xx | `urn:merge-train:dependency-unavailable` | 503 | 无内部错误文本 | 写 `observe.train_read_failed`，调用方重试 |
| `observe.train-endpoint` 未声明或不存在 | `urn:merge-train:config-error` | 500 | 无 | 启动期校验失败；运行期记录端名并返回 500 |
| 分派遇到 `ErrNotAccepting`（端点停机排空） | `urn:merge-train:dependency-unavailable` | 503 | `Retry-After` | 写日志，调用方重试 |
| 报告的全部 target 读取失败 | `urn:merge-train:dependency-unavailable` | 503 | `errors` 列出各 target 的失败 | 写日志；部分失败时仍返回 200 |
| 指标的全部 target 收集失败 | `urn:merge-train:dependency-unavailable` | 503 | 无 | 写日志；部分失败时仍返回 200 文本 |
| 长轮询在 `wait` 内没有事件 | 无 | 200 | 空 `events`、原 `next_cursor` | 正常结果，不是错误 |
| 调用方断开长轮询 | 无 | 无应答 | 无 | 取消分派请求，不写错误日志 |
| `If-None-Match` 命中 | 无 | 304 | 无 | 不返回应答体 |
| 未知事件类型 | 无 | 200 | `known=false`、原 `payload` | 兼容变更，原样交付 |
| `payload.schema_version` 缺失 | 无 | 200 | 按 1 处理 | 兼容旧事件 |
| 单页事件超过 `page-size` | 无 | 200 | `has_more=true`、`next_cursor` | 调用方立即用 `next_cursor` 继续 |

错误码只使用架构已定义的集合：train 读取失败映射为 `dependency-unavailable` 503，该位置之后有事件已被清理时映射为 `cursor-expired` 410。`supported_schemas` 的当前取值为 `["merge-train.observe/v1"]`。

## 并发与事务边界

observe 不持有可变共享状态，也不加锁。每个请求独立构造自己的分派请求、缓冲应答与投影结果；`http.Dispatcher` 可并发调用，多个 dashboard 与 CLI 可以同时读取。

长轮询占一个处理协程与一次 train 分派，等待上限为 30 秒。调用方断开时，请求上下文取消，分派请求随之结束。http listener 的 drain timeout 必须大于 30 秒，否则停机时会截断仍在等待的变更页请求；这一约束与 [train 模块](design-train.md)的 `train.events` 相同。

指标收集在 OpenTelemetry 回调或 Prometheus 请求中执行，使用 `observe.metrics-timeout` 限时，不等待长轮询。收集失败只影响该次观测值，不阻塞后续请求。

observe 没有写事务。它不打开数据库连接，不更新任何表，不创建或删除分支，也不直接触发 GitHub；分派的 `train.status` 首次注册 target 时由 train 执行远端读取与记录创建。投影的输入是 train 读取 operation 的一次应答；train 在同一时刻的快照是它的读一致性边界。

## 实现状态

| 能力 | 状态 | 代码 |
|---|---|---|
| 火车视图与 target 摘要 | 已实现 | `internal/observe/views.go` `projectTrainView`、`internal/observe/views.go` `handleTrain`、`internal/observe/views.go` `handleTrains`、`internal/observe/views.go` `fleetEntryFromStatus` |
| cursor 变更流与长轮询 | 已实现 | `internal/observe/changes.go` `handleChanges`、`internal/observe/changes.go` `parseCursor`、`internal/observe/changes.go` `parseWait` |
| 事件 schema 版本与兼容校验 | 已实现 | `internal/observe/changes.go` `parseSchemaVersion`、`internal/observe/changes.go` `projectEvents`、`internal/observe/changes.go` `isKnownEventType` |
| 报告投影与跨 target 聚合 | 已实现 | `internal/observe/report.go` `handleReport`、`internal/observe/report.go` `projectTargetReport`、`internal/observe/report.go` `computeReportTotals`、`internal/observe/report.go` `reportTargets` |
| 指标定义、OpenTelemetry 上报与 Prometheus 端点 | 已实现 | `internal/observe/metric_defs.go` `allMetricDefinitions`、`internal/metrics/catalog.go` `buildCatalog`、`internal/observe/otel.go` `registerOTel`、`internal/metrics/recorder.go` `NewWithMeterProvider`、`internal/observe/metrics_endpoint.go` `handleMetrics`、`internal/observe/prometheus.go` `renderPrometheus` |
| 结构化日志字段与 observe 记录 | 已实现 | `internal/observe/views.go` `requestLogger`、`internal/observe/views.go` `logTrainReadFailed`、`internal/observe/changes.go` `logSchemaIncompatible`、`internal/observe/metrics_collect.go` `logMetricsCollectFailed`、`internal/observe/report.go` `warnTargetFailed` |
