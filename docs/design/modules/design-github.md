# github 模块

`github` 模块位于 `internal/github`，在 train 之下，是进程访问 GitHub API 的唯一通道。它拥有与 GitHub 的 HTTP 交互、认证头、条件缓存、分页、限流等待、错误分类，以及创建 check request、更新 target 分支 ref、重跑失败 job 与关闭 check request 等写入；它不拥有火车状态、失败动作、rebase、CI 执行与凭据分发。心智模型是：所有调用经过同一条请求管线，读写结果归入一组封闭的错误类型，train 只看到 Go 类型与错误，不看到 HTTP。合并段、下一基点、落地、失败动作、断枝与作废按[术语表](../../glossary.md)的定义使用。

阅读顺序：开头的模块定位、核心概念、职责与外部接口契约给出边界与调用约定；依赖、UML 图、核心数据结构、核心算法与流程是实现依据；错误与失败语义、并发与事务边界留作最后自检。走查给出一次轮询在 ETag 缓存、限流门与 train 状态之间的变化。

## 核心概念

模块围绕一条统一的请求管线组织：每次调用都先取认证头与 API 版本，再经请求预算与限流门放行，读取走条件请求与分页，最后把 HTTP 结果归入封闭的错误类型集合之一。train 不接触 HTTP 方法、状态码、头或分页。管线让轮询在内容未变时只花一次 304，让限流表现为一次有截止时间的等待，而不是每个请求各自失败，也让失败结果成为 train 可以分支处理的封闭集合。

写入是管线的例外：写入少，每一种都配一条幂等规则，使响应丢失后的重试不产生第二次效果。条件读取、限流等待与写入幂等共同保证：GitHub 短暂不可用或限流时，已接收的合并段保持原状态，下一 tick 从缓存或窗口继续，不丢状态也不重复动作。

## 职责

- 读取 target 分支的 head，返回远端分支当前的提交 SHA；分支不存在返回 `not-found`。
- 读取提交上的 check-run 与 commit status，按 required check 身份与查询条件过滤后返回，分页取全，供 train 判定 required checks（REQ-checking-002、REQ-checking-003）。
- 读取某个提交的 workflow run 与每个 run 的 job，按事件、检查请求与 check suite 过滤 run，返回状态、结论、标签、步骤与日志链接；提供 job 日志文本供 train 提取失败测试名（REQ-checking-005）。
- 读取仓库内 queued 或 in_progress 的 job 数，供 train 计算 hosted runner 的可用并发（REQ-observability-001）。
- 读取 target 分支的 required checks，来源为分支保护与应用于该分支的 ruleset，返回检查名与绑定的 app。
- 读取仓库的 self-hosted runner，按 label 汇总在线与忙碌数量，供 train 计算资源（REQ-operations-008、REQ-observability-001）。
- 创建 check request：以合并段分支为 head、target 为 base 打开 pull request，使项目 CI 在合并段上运行（REQ-checking-001）。
- 关闭 check request：落地后把 pull request 置为 closed（REQ-landing-010）。
- 删除合并段分支：落地后删除已登记的 `train/<target>/` 分支；分支已不存在视为成功（REQ-landing-010）。
- 更新 target 分支 ref：以 `sha` 与 `force=false` 更新分支，构成 compare-and-swap（REQ-landing-004）。
- 重跑失败 job：对一个已失败的 workflow run 重跑其失败 job 集合（REQ-checking-006）。
- 取消 workflow run：在合并段取消，或 urgent 插入截断后续合并段时，停止正在运行的检查（REQ-queue-006、REQ-queue-007）。
- 为每次请求附加 token 与 API 版本，并在日志、错误与缓存键中不出现 token。
- 对 GET 应用条件请求与 ETag 缓存、分页、限流等待与指数退避。
- 把 HTTP 结果分类为 `auth`、`not-found`、`conflict`、`branch-protected`、`rate-limited`、`github-error`。
- 按请求类别执行幂等与重试边界：读取与幂等写可重试，重跑失败 job 至多执行一次。

### 非职责

- 合并段状态机、队列、下一基点、断枝与落地顺序，这些由 train 负责。
- 失败动作的选择；train 把失败证据交给调用方，由调用方选择 retry、accept 或 cancel（[ADR-failure-attribution-in-session](../../adr/adr-failure-attribution-in-session.md)）。
- 构建合并段、rebase 工作分支、解决冲突（[ADR-rebase-in-session](../../adr/adr-rebase-in-session.md)）。
- 执行 CI、管理 runner、配置项目 workflow。
- 凭据分发：token 的值由 train 从进程环境变量 `MERGE_TRAIN_GITHUB_TOKEN` 读取后传入，模块只负责附加与脱敏。
- 判断检查是否通过、失败属于代码还是基础设施；模块只返回原始 status、conclusion 与证据。读接口按 required check 身份与查询条件缩小返回范围，不把过滤结果解释为通过或失败。
- 从 job 日志中解析测试名，或计算合并段相对 base 的 diff 文件；这两项由 train 完成。
- 读取配置或监听端口；模块接收 train 传入的 `Config`。

## 术语表

| 术语 | 英文 | 适用范围 | 定义 |
|---|---|---|---|
| check request | check request | 本模块与 train | train 为合并段创建的 pull request，head 为合并段分支、base 为 target，只用于触发 CI 与收集检查结果。 |
| required check | required check | 本模块与 train | target 分支的分支保护或 ruleset 声明为必须通过的检查，按 context 名与绑定 app 识别。 |
| check-run | check run | 本模块与 train | 提交上的一个检查条目，带 name、status、conclusion 与 app；判定合并段时以它为单位。 |
| workflow run | workflow run | 本模块与 train | GitHub Actions 的一次运行，聚合多个 job，带 run attempt；重跑以 run 为单位。 |
| job | job | 本模块与 train | workflow run 内的执行单元，与同名 check-run 对应；失败证据取自 job 与步骤。 |
| runner | runner | 本模块与 train | 注册在仓库上的 Actions 执行器；self-hosted runner 的在线与忙碌状态供资源调度。 |

## 外部接口契约

train 只依赖下面的 Go 接口与错误类型。HTTP 方法、路径、头、JSON 结构、分页与缓存都在模块内，不导出。

```go
type Client interface {
    BranchHead(ctx context.Context, branch string) (string, error)
    CompareCommits(ctx context.Context, base, head string) (CommitRelation, error)
    CheckRuns(ctx context.Context, sha string, filter CheckFilter) ([]CheckRun, error)
    CommitStatuses(ctx context.Context, sha string, contexts []string) ([]CommitStatus, error)
    WorkflowRuns(ctx context.Context, sha string, filter RunFilter) ([]WorkflowRun, error)
    WorkflowRun(ctx context.Context, runID int64) (WorkflowRun, error)
    WorkflowRunAttempt(ctx context.Context, runID int64, attempt int) (WorkflowRun, error)
    RunJobs(ctx context.Context, runID int64) ([]Job, error)
    InProgressJobs(ctx context.Context) (int, error)
    JobLog(ctx context.Context, jobID int64, maxBytes int64) (string, error)
    RequiredChecks(ctx context.Context, branch string) (RequiredChecks, error)
    Runners(ctx context.Context, labels []string) (RunnerStatus, error)

    EnsureCheckRequest(ctx context.Context, req CheckRequest) (CheckRequestRef, error)
    CloseCheckRequest(ctx context.Context, number int) error
    DeleteBranch(ctx context.Context, branch string) error
    UpdateRef(ctx context.Context, branch, sha string) error
    RerunFailedJobs(ctx context.Context, runID int64) (Rerun, error)
    CancelRun(ctx context.Context, runID int64) error
}

type CheckFilter struct {
    Checks []RequiredCheck
}

type RunFilter struct {
    PullRequests []int
    Events       []string
    CheckSuites  []int64
}

type CommitRelation string // "identical"、"ahead"、"behind"、"diverged"，说明 head 相对 base 的位置
```

`Client` 绑定一个 target，仅用于请求预算计量；train 为每个 target actor 构造一个视图，视图共享同一个底层客户端。`Config` 由 train 构造：`owner`、`repo`、`base-url` 取项目配置，token 取进程环境变量 `MERGE_TRAIN_GITHUB_TOKEN`；token 缺失或只含空白时，train 不构造客户端，返回配置错误；宿主不读取 token。所有方法可并发调用。

| 方法 | 语义 | 请求类别 | 条件请求与分页 | 幂等与重试 |
|---|---|---|---|---|
| `BranchHead` | 返回远端分支的 head SHA；分支不存在为 `not-found` | 读 | 条件 GET | 幂等，可重试 |
| `CompareCommits` | 返回 head 相对 base 的位置；`ahead` 表示 head 包含 base；未知 `status` 为 `github-error` | 判定读 | 普通 GET，固定 `per_page=1&page=2`，不缓存 | 幂等，可重试 |
| `CheckRuns` | 返回提交上符合 `CheckFilter` 的 check-run，取全部页；过滤为空时返回全部 | 读 | 条件 GET，分页 | 幂等，可重试 |
| `CommitStatuses` | 返回提交上符合 `contexts` 的 commit status，取全部页；`contexts` 为空时返回全部 | 读 | 条件 GET，分页 | 幂等，可重试 |
| `WorkflowRuns` | 返回该提交触发且符合 `RunFilter` 的 workflow run，取全部页；带 `Event`、`PullRequests` 与 `CheckSuiteID` 供 train 关联 | 读 | 条件 GET，分页 | 幂等，可重试 |
| `WorkflowRun` | 按 run id 返回单个 workflow run 的当前 attempt 与状态；供重跑对账 | 读 | 条件 GET | 幂等，可重试 |
| `WorkflowRunAttempt` | 按 run id 与 attempt 返回指定 attempt 的状态与结论；run 或 attempt 不存在为 `not-found` | 发现读 | 条件 GET | 幂等，可重试 |
| `RunJobs` | 返回 workflow run 的全部 job，取全部页；供资源 demand 与失败证据 | 读 | 条件 GET，分页 | 幂等，可重试 |
| `InProgressJobs` | 返回仓库内 hosted 作业中 queued 与 in_progress 的 job 数，供 hosted 并发判定；实现按 status 分别列 run 再读 job，轮询周期内缓存 | 读 | 条件 GET，分页 | 幂等，可重试 |
| `JobLog` | 返回一个 job 日志末尾的文本，最多 `maxBytes`；跟随 302 重定向，日志不可得（404 或 410）为 `not-found` | 读 | 条件 GET，重定向 | 幂等，可重试 |
| `RequiredChecks` | 返回 target 分支的 required checks 与来源；无声明时 `All=true` | 读 | 条件 GET | 幂等，可重试 |
| `Runners` | 返回按 label 过滤的 runner 与按 label 汇总的在线、忙碌数量 | 读 | 条件 GET，分页 | 幂等，可重试 |
| `EnsureCheckRequest` | 查已有 open pull request，没有则创建；校验其 head SHA 等于请求的 head、base 等于请求的 base | 写 | 无 | 幂等，可重试 |
| `CloseCheckRequest` | 把 pull request 置为 closed；已不存在视为成功 | 写 | 无 | 幂等，可重试 |
| `DeleteBranch` | 删除远端分支；分支已不存在视为成功 | 写 | 无 | 幂等，可重试 |
| `UpdateRef` | 以 `force=false` 更新分支到 `sha`；409 或非快进 422 复核 head；最后一次尝试结果未知时复核 head，仍不能确认时返回带 `MayHaveSucceeded=true` 的错误；上下文取消或超时原样返回，不带该标志 | 写 | 无 | 幂等，可重试 |
| `RerunFailedJobs` | 重跑一个 run 的失败 job 集合 | 写 | 无 | 非幂等，至多一次；结果未知交 train 对账 |
| `CancelRun` | 取消一个 workflow run；整 run 粒度，同 run 的其余 job 一并停止；run 已结束、不存在或返回 409 视为成功 | 写 | 无 | 幂等，可重试 |

错误类型：

```go
type Kind string

const (
    Auth            Kind = "auth"
    NotFound        Kind = "not-found"
    Conflict        Kind = "conflict"
    BranchProtected Kind = "branch-protected"
    RateLimited     Kind = "rate-limited"
    GitHub          Kind = "github-error"
)

type Error struct {
    Kind             Kind
    Status           int
    Message          string
    CurrentHead      string
    RetryAfter       time.Duration
    ResetAt          time.Time
    MayHaveSucceeded bool
}

func (e *Error) Error() string
func KindOf(err error) (Kind, bool)
```

错误类型到 train 的对外错误码的映射：

| 错误类型 | train 错误码 |
|---|---|
| `auth` | `auth-error` |
| `not-found` | `not-found` |
| `conflict` | `conflict` |
| `branch-protected` | `branch-protected` |
| `rate-limited` | `rate-limited` |
| `github-error` | `github-error` |

`Error` 的 `Status` 是原始 HTTP 状态码。普通限流响应中，主限流 403 只填 `ResetAt`、`RetryAfter` 为零；429 与二级限流响应填 `RetryAfter`，带重置头时也填 `ResetAt`。服务自己的时限在等待限流窗口时到达上下文截止时间也返回 `rate-limited`，`RetryAfter` 是到窗口打开的剩余时间（不足 1 秒取 1 秒），`ResetAt` 在主限流时填重置时间、只有二级限流时为零值；调用方自己的截止时间、等待退避与请求进行中到达上下文截止时间返回 `github-error`。`MayHaveSucceeded` 在写请求的结果未知时为真，用于 `RerunFailedJobs` 与 `UpdateRef`。`UpdateRef` 的上下文取消或超时错误原样返回，不带 `MayHaveSucceeded`，调用方必须按结果未知处理。`KindOf` 用 `errors.As` 取类型，非 `*Error` 返回 `false`。

稳定性：上面的接口、错误类型（含 `Error.CurrentHead`）、`Kind` 取值，以及 `CheckRun`、`WorkflowRun`、`Job`、`RequiredChecks`、`RunnerStatus`、`CheckRequestRef`、`CheckFilter`、`RunFilter` 的导出字段是对外契约；改变它们要同时更新 train。缓存、限流门、HTTP 传输与内部请求路径不承诺稳定。

## 依赖

| 依赖 | 用途 | 约束 |
|---|---|---|
| `net/http` | HTTP 客户端、连接池与超时 | 不直接监听；传输可注入以便测试 |
| `encoding/json`、`net/url`、`io`、`time`、`sync`、`context`、`errors` | 解码、URL、读取、时间、并发与错误包装 | 仅标准库，不引入第三方限流库 |
| GitHub REST API（[REF-github-rest](../../references.md)） | 分支、check-run、commit status、workflow run、job、分支保护、ruleset、runner、pull request 与 ref 读写 | API 版本固定为 `2022-11-28`；模块不访问 GraphQL |
| train 注入的 `Config` | 仓库坐标、base URL、token、预算与超时 | 模块不读环境变量或配置文件；token 由 train 从 `MERGE_TRAIN_GITHUB_TOKEN` 读取 |
| train 传入的指标记录接口 | 记录每次 GitHub REST 请求的耗时与结果 | 不含限流门等待；记录器缺席时跳过记录 |

token 的最小权限由部署配置保证；模块不校验 scope，权限不足在请求时表现为 `auth`（REQ-operations-009）。读取提交上的 commit status 需要 Commit statuses 读；读取分支保护与 ruleset 需要 Administration 读，自动发现 self-hosted runner 也需要它；缺少这些权限时 `CommitStatuses`、`RequiredChecks` 或 `Runners` 返回 `auth`，由部署修复。依赖方向符合[架构](../architecture.md)的不变量：train 依赖 github，github 不导入 train 或 speed 的业务包，只依赖标准库与 GitHub REST。github 是依赖图的叶子。

## UML 图

### 一次检查状态查询

```mermaid
sequenceDiagram
    participant A as target actor
    participant C as github Client
    participant G as 限流门
    participant E as ETag 缓存
    participant H as GitHub
    A->>C: CheckRuns(ctx, sha, filter)
    C->>G: acquire(ctx, 判定读)
    G-->>C: 放行
    C->>E: lookup(key)
    E-->>C: ETag
    C->>H: GET commits/{sha}/check-runs，带过滤参数与 If-None-Match
    alt 304
        H-->>C: 304 与配额头
        C->>E: touch(key)
        E-->>C: 缓存 body
        C-->>A: 匹配的 []CheckRun
    else 200
        H-->>C: 200、ETag 与 Link
        C->>E: put(key, ETag, body)
        loop Link 有 next
            C->>H: GET next，If-None-Match
            H-->>C: 200 或 304
        end
        C-->>A: 匹配的 []CheckRun
    else 限流
        H-->>C: 403 或 429，带 reset 或 retry-after
        C->>G: recordWait(reset, retry-after)
        G-->>C: 等待窗口
        C-->>A: *Error{Kind: rate-limited}
    end
```

查询顺序固定：先过限流门，再查缓存，再发请求。304 不消耗主配额，因此同一提交在多个 tick 上重复查询只在首次花一次完整响应。列表读取在返回前取完全部分页，按过滤条件投影后返回；限流或失败时返回错误，不返回部分列表。

### 限流与退避

```mermaid
stateDiagram-v2
    state "正常" as Normal
    state "主限流等待" as PrimaryWait
    state "二级限流等待" as SecondaryWait
    state "退避" as Backoff
    state "预算耗尽" as BudgetExhausted
    [*] --> Normal
    Normal --> PrimaryWait: 剩余配额为 0
    Normal --> SecondaryWait: 429 或 403 带 retry-after
    Normal --> Backoff: 5xx 或网络错误
    Normal --> BudgetExhausted: tick 或窗口预算用完
    PrimaryWait --> Normal: 到达 reset
    SecondaryWait --> Normal: 到达 retry-after
    Backoff --> Normal: 探测成功
    Backoff --> Backoff: 再次失败，退避加倍
    BudgetExhausted --> Normal: 下一 tick 或窗口开始
```

状态由共享的限流门持有，所有 target 共用。等待时间取 `ResetAt` 与 `RetryAfter` 的较晚者；403 二级限流标记缺少 `retry-after` 时按固定 60 秒等待；退避从 1 秒起倍增至 `Config.BackoffMax`，默认 20 秒；train 把该值注入为不超过轮询间隔。门在等待时阻塞请求，不轮询；等待中上下文取消时返回上下文取消错误，由 train 结束本次 tick，不伪装成限流；等待限流窗口时到达上下文截止时间返回 `rate-limited` 与剩余等待时间。预算耗尽只拒绝可选读取，落地 ref 更新与关闭请求仍可放行，避免配额紧张时卡住已经通过的合并段。

## 核心数据结构

### Config

| 字段 | 类型 | 默认 | 含义 |
|---|---|---|---|
| `Owner` | string | 必填 | 仓库所有者；train 从项目配置 `github.owner` 读取 |
| `Repo` | string | 必填 | 仓库名；train 从项目配置 `github.repo` 读取 |
| `BaseURL` | string | `https://api.github.com` | REST 根地址；train 从项目配置 `github.base-url` 读取，GitHub Enterprise 或 sandbox 测试改为目标地址 |
| `Token` | string | 必填 | train 从环境变量 `MERGE_TRAIN_GITHUB_TOKEN` 读取；附加为 `Authorization: Bearer`，不出现在日志、错误或缓存键 |
| `TokenSource` | `TokenSource` | 包装固定 token | 支持轮换；每次请求取当前值 |
| `APIVersion` | string | `2022-11-28` | 附加为 `X-GitHub-Api-Version` |
| `UserAgent` | string | `merge-train` | 附加为 `User-Agent`；GitHub 要求该头存在 |
| `HTTPClient` | `*http.Client` | 模块构造 | 连接池与超时；测试注入 |
| `Now` | `func() time.Time` | `time.Now` | 退避、重置时间与缓存时间 |
| `After` | `func(time.Duration) <-chan time.Time` | `time.After` | 限流与退避等待；测试注入可控时钟 |
| `RequestTimeout` | `time.Duration` | 20s | 单次请求上限，受 ctx 约束 |
| `BackoffMax` | `time.Duration` | 20s | 5xx 与网络错误的退避上限；train 注入为 `min(poll_interval, 20s)` |
| `Budget` | `Budget` | 见并发与事务边界 | 全局窗口速率、保留量与每 tick 上限 |
| `ETagCapacity` | int | 512 | 缓存条目上限，超出按最近最少使用淘汰 |

每个请求固定带 `Accept: application/vnd.github+json`、`Authorization: Bearer <token>`、`X-GitHub-Api-Version` 与 `User-Agent`；token 不进入日志与缓存键。

### 读取结构

| 结构 | 关键字段 | 说明 |
|---|---|---|
| `CheckRun` | `ID`、`Name`、`Status`、`Conclusion`、`AppID`、`CheckSuiteID`、`HeadSHA`、`StartedAt`、`CompletedAt`、`DetailsURL`、`Output{Title, Summary}` | 一个 check-run；`Status` 与 `Conclusion` 原样返回，不做通过判断；`CheckSuiteID` 用于关联 workflow run |
| `CommitStatus` | `Context`、`State`、`Description`、`TargetURL`、`CreatedAt` | 提交上的一个 commit status |
| `WorkflowRun` | `ID`、`Name`、`Event`、`Status`、`Conclusion`、`HeadSHA`、`HeadBranch`、`CheckSuiteID`、`RunAttempt`、`StartedAt`、`UpdatedAt`、`URL`、`PullRequests []int` | 一次 Actions 运行；`CheckSuiteID` 与 `CheckRun.CheckSuiteID` 相同，`HeadBranch` 是触发这个 run 的分支名、GitHub 没有给出时为空，`PullRequests` 只在 `HeadBranch` 为空时把 run 关联到 check request，`StartedAt` 取 GitHub 的 `run_started_at`，`UpdatedAt` 用于完成时间 |
| `Job` | `ID`、`RunID`、`Name`、`Status`、`Conclusion`、`Labels []string`、`Steps []Step`、`URL` | run 内的执行单元；`Step` 含 `Name`、`Status`、`Conclusion` |
| `RequiredChecks` | `All bool`、`Checks []RequiredCheck`、`Sources []string` | `All=true` 表示没有声明，请求上的全部检查都算必须通过；`Sources` 为 `branch_protection`、`ruleset` |
| `RequiredCheck` | `Context string`、`AppID int64` | `AppID` 为 0 表示不绑定 app |
| `Runner` | `ID`、`Name`、`Status`、`Busy`、`Labels []string` | `Status` 为 `online` 或 `offline` |
| `RunnerStatus` | `Total int`、`ByLabel map[string]LabelCount` | `LabelCount` 含 `Online`、`Busy`；只统计在线 runner |
| `CheckFilter` | `Checks []RequiredCheck` | 读接口的检查过滤条件；空表示全部，非空按 context 与 app 身份匹配 |
| `RunFilter` | `PullRequests []int`、`Events []string`、`CheckSuites []int64` | 读接口的运行过滤条件；非空的条件同时成立，空条件不限制 |

### 写入结构

| 结构 | 关键字段 | 说明 |
|---|---|---|
| `CheckRequest` | `HeadBranch`、`BaseBranch`、`Title`、`Body`、`HeadSHA` | 创建 check request 的输入；`Title` 与 `Body` 对模块不透明 |
| `CheckRequestRef` | `Number int`、`URL`、`HeadSHA` | 已存在的或新建的 pull request |
| `Rerun` | `RunID int64` | 重跑请求已接受的 run；attempt 由后续读取确认 |

### ETag 缓存

缓存只存 GET 的 200 响应，键为方法、路径、规范化查询串与 token 作用域哈希。条目保存 `ETag`、`Link`、原始 body 与最近使用时间；命中时发送 `If-None-Match`，304 复用 body 与 `Link` 并刷新最近使用时间，不覆盖条目，因此首面 304 时仍能按 `Link` 续页。返回给 train 的结果由缓存或新响应按过滤条件投影，过滤条件不在缓存键里的部分不改写原始 body。404 删除对应条目；其他 4xx 与 5xx 不写入。缓存是进程内内存，重启后为空，不持久化；容量按最近最少使用淘汰。

### 限流门状态

| 字段 | 含义 |
|---|---|
| `Remaining`、`Limit` | 最近一次响应报告的主配额剩余与上限 |
| `ResetAt` | 主配额重置时间，来自 `x-ratelimit-reset` |
| `Resource` | `x-ratelimit-resource`，区分 core、search 等配额 |
| `SecondaryUntil` | 二级限流的解除时间，来自 `retry-after` |
| `Backoff` | 5xx 或网络错误后的退避时长，成功探测后归零 |
| `State` | 正常、主限流等待、二级限流等待、退避、预算耗尽 |

每个响应都更新门，304 也更新；等待时间取 `ResetAt` 与 `SecondaryUntil` 的较晚者。

### 状态一览

| 状态 | 一句话含义 | 当前动作 | 直觉画面 |
|---|---|---|---|
| 正常 | 请求可直接发出。 | 按优先级放行，记录每个响应的配额头。 | 闸门抬起，车流通过。 |
| 主限流等待 | 主配额耗尽，等待窗口重置。 | 阻塞请求到 reset 时间。 | 闸门落下，等到重置时刻。 |
| 二级限流等待 | 触发二级限流，等待罚时结束。 | 阻塞请求到 retry-after 时间。 | 闸门落下，按罚时等待。 |
| 退避 | 上游 5xx 或网络失败，暂停重试。 | 指数退避后放行一次探测。 | 闸门半开，只放一辆车试探。 |
| 预算耗尽 | 本 tick 或本窗口的请求预算用完。 | 停止可选读取，保留落地 ref 更新。 | 闸门按配额关闭，只留应急通道。 |

### 查询过滤

读接口只返回查询范围内的条目，过滤在模块返回之前完成。GitHub 查询参数能表达的条件带参数请求；不能表达的条件在解码后丢弃，不进入返回值。过滤不判定检查通过或失败，判定归 train。

| 方法 | 过滤语义 | 请求与模块处理 |
|---|---|---|
| `CheckRuns` | `Checks` 为空返回全部；非空时按 context 与 app 身份匹配，每个身份只保留最新一条 | 单一身份带 `check_name`、`filter=latest` 与绑定 app 时的 `app_id`，每个身份一次请求；未绑定 app 时若返回多个 app 的同名项，按 `StartedAt` 取最新，时间相同按 `ID` 大者。`filter=latest` 返回全部时受 GitHub 单提交 1000 条 check-run 上限约束，超出返回 `github-error` |
| `CommitStatuses` | `contexts` 为空返回全部；非空时只保留这些 context | GitHub 状态列表不按 context 过滤，模块取全量后丢弃其他 context，每个 context 保留 `CreatedAt` 最新一条。只有未绑定 app 的 required check 或 `All=true` 时才读取；绑定 app 的 required check 不能由 commit status 满足 |
| `WorkflowRuns` | `PullRequests`、`Events`、`CheckSuites` 中非空的条件同时成立 | 固定带 `head_sha`；`Events` 只有一个值时带 `event`，其余条件在解码后按 `PullRequests`、`Event` 与 `CheckSuiteID` 过滤。`CheckSuites` 为空不限制；调用方需要空集合时跳过调用。只返回 `head_sha` 等于该提交的 run |
| `RunJobs` | 返回 run 的全部 job | job 列表用于资源 demand；失败证据只取与 required check 对应的失败 job，同 run 的其他 job 不写入证据 |

检查请求的 run 过滤按 check suite 与 `HeadBranch` 归属完成，不只看事件名：train 用候选 check-run 的 `CheckSuiteID` 查询 run，不传 `PullRequests` 过滤；run 的 `HeadBranch` 等于检查请求分支时保留并观察，即使 `PullRequests` 不含当前检查请求；`HeadBranch` 为空时才按 `PullRequests` 回退过滤；`HeadBranch` 为其他分支时剔除。run 的 `HeadSHA` 必须等于检查请求 head；`pull_request_target` 等在 base 上下文产生、head 不同的 run 不由本接口按 head 查询，项目的 required check 必须由在检查请求 head 上产生的检查满足。target head 的断枝只取 `Events` 为 `push` 的 run。项目没有声明 required checks，或保护规则存在但没有 `required_status_checks` 声明时，`RequiredChecks.All=true`，`CheckRuns` 与 `CommitStatuses` 的空过滤返回提交上的全部条目；合并段声明了 required checks 时 train 也以空过滤调用 `CheckRuns` 再按 required 身份与检查请求分支筛选，target head 的声明式判定仍按身份调用 `CheckRuns` 查询 `filter=latest`。

### run 与 job 的映射

check-run 是判定单位，workflow run 是运行容器，job 是证据来源。关联键是 check suite：`CheckRun.CheckSuiteID` 等于 `WorkflowRun.CheckSuiteID`，`Job.RunID` 指回 run。检查请求的 run 归属以 `WorkflowRun.HeadBranch` 为准，`WorkflowRun.PullRequests` 只在 `HeadBranch` 为空时把 run 关联到检查请求。合并段的 train 先读取 head 上的全部 check-run 候选，按 required check 身份保留候选，用候选的 `CheckSuiteID` 读取 workflow run 并完成检查请求分支过滤，再取每个身份最新一条与比较 commit status，最后只在所属 run 内按名称把 check-run 映射到 job 与日志链接。target head 的声明式判定按 required check 身份查询 `filter=latest`。名称不跨 run 匹配，因此不会把无关 workflow 中同名的 job 当成该检查的 job。一个 required check 对应多个同名 check-run 时，取 `StartedAt` 最晚、时间相同按 `ID` 大者。

### required checks 的来源

required checks 取分支保护与应用于该分支的 ruleset 中 `required_status_checks` 规则的并集。来源返回 404，或返回 403 且消息规范化后精确等于 `Upgrade to GitHub Pro or make this repository public to enable this feature.` 或 `Make this repository public to enable this feature.`（忽略大小写、空白差异与末尾句号）时，视为该来源未声明并继续读取另一来源；分支保护与 ruleset 对此对称。消息缺失、未知、混合其他文本，或含鉴权与权限语义（如 `Resource not accessible by integration`、SAML、admin、`Forbidden`）、URL 或 HTML 的 403，以及限流 403、保护标记 403、401 与 422 等其他状态、5xx 与解码错误，均按错误映射传播，不降级为未声明；一个来源的套餐不可用 403 不掩盖另一来源的错误。两者都不存在、均为套餐不可用 403，或存在但没有 `required_status_checks` 声明时返回 `All=true`。每条检查的身份是 context 名与绑定 app：绑定 app 时，只有 `CheckRun.AppID` 相同才算满足；未绑定 app 时任意 app 的同名 check-run 都算。GitHub 的 `app_id` 为 `null` 或 `-1` 时，以及 ruleset 的 `integration_id` 为 `0` 时，映射为未绑定 app（`AppID=0`）。同名 check-run 取最新一条。

commit status 只对未绑定 app 的 required check 生效：context 相同且 `RequiredCheck.AppID=0` 时，commit status 的 `State=success` 算满足；绑定 app 的 required check 不能由 commit status 满足。同一 context 有多条 commit status 时取 `CreatedAt` 最新一条；`All=true` 时 commit status 也计入必须通过的检查。同一 context 同时存在 check-run 与 commit status 时，取两者中时间最新的一条（check-run 用 `StartedAt`/`CompletedAt`，commit status 用 `CreatedAt`；时间相同则 check-run 优先）；绑定 app 的 required check 只看 check-run。

`Sources` 记录实际命中的来源，供 train 写入 `blocked_detail`。`strict` 要求分支包含 base 的最新提交；合并段 head 是 target 的后代，已满足该要求，模块不使用 `strict`。

## 核心算法与流程

### 走查

初始状态：target `main` 的合并段 S 处于 `checking`，head 为 `H`；ETag 缓存为空；限流门正常，`Remaining=4999`；本 tick 预算 64。

1. train 调用 `RequiredChecks("main")`，缓存未命中，发条件 GET，得到 200 与 ETag `E1`，required checks 为 `unit`、`lint`，写入缓存；预算剩 63。
2. train 调用 `CheckRuns("H", 空过滤)`，一次读取 head 上的全部 check-run；缓存未命中，发条件 GET，得到 200 与 ETag `E2`；train 按 `unit`、`lint` 身份与检查请求分支筛选后，`unit` 已成功、`lint` 在运行；写入缓存；预算剩 62。判定所需检查未全部完成，train 保持 S 为 `checking`。
3. 下一个 tick，`RequiredChecks("main")` 带 `If-None-Match: E1` 得到 304，复用缓存，不消耗主配额；`CheckRuns("H", 空过滤)` 带 `If-None-Match: E2` 得到 200，`lint` 已完成且成功，ETag 更新为 `E3`；train 把 S 置为 `passed`。
4. train 调用 `UpdateRef("main", H)`，发 `PATCH` 且 `force=false`，得到 200；S 置为 `landed`，缓存与门保持不变。
5. 另一个 tick，`CheckRuns("H2", 空过滤)` 收到 403、`x-ratelimit-remaining: 0`、`x-ratelimit-reset` 在 30 秒后。门进入主限流等待，方法返回 `*Error{Kind: rate-limited, ResetAt: ...}`；train 不改变 S2 的状态，等窗口打开后由条件 GET 继续，缓存内容未受影响。

走查中的持久状态只有 train 的 SQLite 与模块的进程内缓存、限流门。模块不写项目状态；缓存与门在重启后重建。

### 条件请求与缓存

1. 条件请求只对 GET 启用。键由方法、路径、按字典序排列的查询串与 token 作用域哈希拼成。
2. 命中条目时附加 `If-None-Match: <ETag>`。
3. 304 时复用缓存 body，刷新最近使用时间，仍读取并更新限流门；主配额不因 304 减少。
4. 200 时以响应的 `ETag`、`Link` 与 body 替换条目；响应无 `ETag` 时不缓存。
5. 404 删除条目；其余 4xx 与 5xx 保留旧条目，避免一次错误清空可用缓存。
6. 条目数超过 `ETagCapacity` 时淘汰最久未使用的条目。

### 分页

1. 请求带 `per_page=100`。
2. 解析响应的 `Link` 头，跟随 `rel="next"`，直到不存在。
3. 每一页按自己的 URL 作为缓存键，独立条件请求；上一页 304 时使用缓存条目的 `Link` 继续下一页。
4. 用于判定的列表必须取完全部分页；任何一页失败都返回错误，不返回部分结果。判定所需检查未取全时，train 不会误判（REQ-checking-003）。
5. 页数上限 50，超过视为异常，返回 `github-error`，防止错误的 Link 造成无限循环。

### 限流与退避

1. 每个响应读取 `x-ratelimit-remaining`、`x-ratelimit-limit`、`x-ratelimit-reset`、`x-ratelimit-resource` 与 `retry-after`，包括 304。
2. 限流识别按下表执行，顺序即优先级：

| 信号 | 判定 |
|---|---|
| 状态 429 | 二级限流，等待 `retry-after` |
| 状态 403 且 `retry-after` 存在 | 二级限流 |
| 状态 403 且消息含二级限流标记 | 二级限流 |
| 状态 403 且 `x-ratelimit-remaining` 为 0 | 主限流，等待 `ResetAt` |
| 其他 | 非限流，进入错误映射 |

3. 主限流等到 `ResetAt`，二级限流等到 `RetryAfter`，两者都有时取较晚者。
4. 5xx 与网络错误进入退避：从 1 秒起，每次乘 2，加全抖动，上限取 `Config.BackoffMax`，默认 20 秒。
5. 一次读取调用最多尝试 3 次；3 次后返回 `github-error`。train 的下一 tick 会再次尝试。
6. 门等待受 ctx 约束；ctx 在等待中取消时返回上下文取消错误，不返回 `rate-limited`；服务自己的时限在等待限流窗口时到达 ctx 截止时间返回 `rate-limited`，`RetryAfter` 为到窗口打开的剩余时间（不足 1 秒取 1 秒），`ResetAt` 在主限流时为重置时间、只有二级限流时为零值；调用方自己的截止时间、等待退避和请求进行中到达 ctx 截止时间归 `github-error`。

每次 REST 请求在门放行后开始计时，到响应体读完结束，记录到进程内直方图 `merge_train_github_request_duration_seconds`：`method` 为发起请求的 Client 方法名，`outcome` 为 `ok`、`error` 或 `not_declared`：2xx 与 304 记 `ok`，其他结果记 `error`，仅 `RequiredChecks` 读取分支保护或 ruleset 时被视为该来源未声明的 404 与套餐不可用 403 记 `not_declared`。分页的每一页各记一次；限流门与退避等待不计入。

### 错误映射

分类顺序：

1. 网络错误、超时、响应解码失败归 `github-error`。
2. 401 归 `auth`。
3. 403 先按限流表判定；不是限流时，带保护标记归 `branch-protected`，否则归 `auth`。`RequiredChecks` 读取分支保护与 ruleset 时仅把消息精确匹配套餐不可用文案的 403 视为该来源未声明，不新增错误类型；消息缺失、未知、混合其他文本或含鉴权、URL、HTML 的 403 仍归 `auth`。
4. 404 与 410 归 `not-found`；`JobLog` 的 410 视为日志不可得。
5. 409 归 `conflict`。
6. 422 先看保护标记，再看非快进标记；命中分别归 `branch-protected` 与 `conflict`；创建 check request 的“已存在”由 `EnsureCheckRequest` 消化，不报错；其余 422 归 `github-error`。
7. 429 归 `rate-limited`。
8. 其余 5xx 归 `github-error`。

保护标记的判定看状态与响应体：422 的 `errors[].resource` 为 `ProtectedBranch` 或 `RepositoryRule`，或 `errors[].code` 为 `protected` 或 `rule_violation`；403 的消息含 protected branch 或 Repository rule violations 的语义；422 的消息表示必需检查保护拒绝，包括 `Required status check "<name>" is failing.`、`Required status check "<name>" is expected.`、`Required status check "<name>" is queued.` 与 `Required status checks must pass` 等语义相同的措辞，匹配忽略大小写与空白差异。非快进标记看 422 的消息是否表示不是 fast forward，保护标记先于非快进标记判定。两者都用响应体中的结构化字段与消息判断，不依赖固定的完整文案。

### 重跑粒度

`RerunFailedJobs` 调用 Actions 的 rerun-failed-jobs 端点，重跑一个 run 中所有失败的 job，成功的 job 不重跑。这是 GitHub 提供的最细粒度：接口没有单 job 重跑。调用前 train 已确认该 run 通过 check suite 关联到失败合并段的 required check，调用后 train 用 `WorkflowRun(runID)` 读取新的 `RunAttempt` 确认结果；同 run 内不属于 required check 的失败 job 会随 run 一并重跑，但不进入失败证据（REQ-checking-006、REQ-checking-010）。该调用非幂等：请求发出后遇到网络错误、5xx 或应答解码失败等结果未知情形时返回 `MayHaveSucceeded=true`，模块不自动重发，train 按 `actions` 对账决定是否补发。

### 复杂度

条件请求的缓存查找与更新平均为常数时间，内存上限 512 条；一次列表读取的请求数与页数成正比，页数上限 50，结果拼接与条目数成正比；限流门每个响应常数时间更新，等待由定时器与 ctx 控制；令牌桶每次请求常数时间。

## 错误与失败语义

| 错误类型 | 触发 | train 侧行为 | 自动重试 |
|---|---|---|---|
| `auth` | 401；403 且非限流、非保护（`RequiredChecks` 读取中精确匹配套餐不可用文案的 403 视为该来源未声明） | 返回 `auth-error`，要求修复凭据或权限 | 否 |
| `not-found` | 404 | 返回 `not-found`；分支、pull request 或 run 不存在 | 否 |
| `conflict` | 409；422 非快进 | 返回 `conflict`，带当前 head；train 重新对账 | 否 |
| `branch-protected` | 422 或 403 带保护标记，包括 422 的必需检查保护拒绝消息 | 返回 `branch-protected`；train 置 `blocked_by=branch_protected` 并给出规则消息 | 否 |
| `rate-limited` | 429；403 且剩余为 0 或带 retry-after；服务自己的时限在等待限流窗口时到达上下文截止时间 | 返回 `rate-limited`，带 `ResetAt` 或 `RetryAfter`；train 等待窗口，提交等待超过 60 秒时返回 503 与剩余等待秒数 | 等窗口后 |
| `github-error` | 5xx、网络、请求超时、调用方自己的截止时间、解码失败、其他 4xx 与 422 | 返回 `github-error`，带状态码；train 保持状态 | 读与幂等写按退避；落地更新在最后一次结果未知时复核 head，仍不能确认时带 `MayHaveSucceeded=true`；重跑否，结果未知带 `MayHaveSucceeded=true` |

幂等与重试边界：

| 操作 | 幂等 | 重试 |
|---|---|---|
| 全部 GET | 是 | 网络与 5xx 最多 3 次；4xx 不重试 |
| `CompareCommits` | 是 | 5xx 与网络最多 3 次；4xx 不重试；不使用条件请求 |
| `EnsureCheckRequest` | 是 | 可重试；第二次先查已有 pull request |
| `CloseCheckRequest` | 是 | 404 视为成功；其余按读写边界 |
| `UpdateRef` | 是 | 可重试；`force=false` 使其成为 compare-and-swap，409 与非快进时复核 head；最后一次尝试结果未知时复核 head，仍不能确认时返回 `MayHaveSucceeded=true`；上下文错误原样返回，不带该标志 |
| `DeleteBranch` | 是 | 404 视为成功；其余按读写边界 |
| `RerunFailedJobs` | 否 | 至多一次；结果未知时交 train 对账 |
| `CancelRun` | 是 | 404 与 409 视为成功；其余按读写边界 |

失败与降级：

- GitHub 不可达或持续 5xx 时，模块返回 `github-error`；train 的 GET operation 仍从 SQLite 返回已持久化的快照，写 operation 的推进等到 GitHub 恢复（REQ-operations-010）。
- 限流时不失败合并段，门记录窗口，train 的下一个 tick 重新读取；304 使恢复后的第一次轮询通常只花一次请求。
- `EnsureCheckRequest` 在创建时收到“已存在”的 422，查回已有 open pull request 并校验 head SHA 与 base；head 或 base 不符返回 `conflict`，避免把检查建立到已移动的分支或错误目标上。
- `CloseCheckRequest` 的 404 视为成功，因为目标状态“没有 open pull request”已经成立。
- `UpdateRef` 的 422 非快进或 409 先重新读取分支 head；head 已等于目标 `sha` 时视为成功，覆盖响应丢失后的重放；否则返回 `conflict` 与当前 head。
- `UpdateRef` 有任意一次尝试结果未知且未确认成功时，返回的错误带 `MayHaveSucceeded=true`，不论最后一次应答是什么；最后一次尝试结果未知时先在剩余时间内读取一次分支 head，等于目标 `sha` 视为成功。所有尝试都是小于 500 的完整应答或一次都没有发出时，标志为假。上下文取消或超时发生在尝试途中时，返回裸的上下文错误，不带 `MayHaveSucceeded`，调用方必须按结果未知处理。
- `CompareCommits` 调用 `GET /repos/{owner}/{repo}/compare/{base}...{head}?per_page=1&page=2`，从第 2 页开始使 GitHub 不返回文件列表与补丁，`status` 照常返回；请求不带条件头，也不写入缓存。
- 一次列表读取的任一分页失败都整体失败；模块不返回部分结果，防止 train 用不完整检查集判定通过。

## 并发与事务边界

- `Client` 的方法允许多个 goroutine 并发调用。所有 target actor 共享一个底层客户端、一个连接池、一个 ETag 缓存、一个限流门与一个全局预算；每个 target 视图持有自己的 tick 计数。
- 同一 target 的 tick 内串行调用；提交、动作执行器与 tick 可能同时调用。共享结构的读写由互斥锁与原子量保护，临界区只覆盖状态读取与更新，不覆盖 HTTP 往返。
- 连接池：`MaxIdleConns` 64、`MaxIdleConnsPerHost` 32、`IdleConnTimeout` 90 秒、`TLSHandshakeTimeout` 10 秒、`ResponseHeaderTimeout` 15 秒。单次请求上限 20 秒，且不超过调用方 ctx 的截止时间。
- 请求预算由全局令牌桶与每 tick 计数共同约束。全局令牌桶按主配额的 80% 补充，保留量取配额的 10% 与 200 中的较大者；每个 target 视图另有每个 tick 开始时重置的计数，上限 64，分页计入。请求按用途分档：落地 ref 更新、删除分支、取消 run 与关闭 check request 最高，创建 check request 与重跑次之，判定读（check-run、commit status、workflow run、job、required checks、compare）再次，发现读（`WorkflowRunAttempt`、runner 与 hosted 在跑 job）最低。保留量以下拒绝可选读取，返回 `rate-limited` 且不发送请求。
- `WorkflowRunAttempt` 同样归入发现读，与其他读取一样使用条件请求与 ETag 缓存，304 时复用缓存的响应。`InProgressJobs` 与 `Runners` 是仓库级发现读，由项目轮询器每个 `poll_interval` 取一次并缓存，所有 target 共用，不计入单个 target 的 64 次 tick 预算。`InProgressJobs` 按 `status=queued` 与 `status=in_progress` 分别分页列出 workflow run，再逐个 run 读取 job 并统计 queued 与 in_progress 数；单次最多读取 200 个 run，超过返回 `github-error` 并沿用上次缓存值。
- 门按到达顺序放行，但优先级更高的请求可以消费最后的令牌；因此配额紧张时，一个 target 的大批轮询不会挡住另一个 target 的落地。每 tick 计数防止单个 target 用尽共享预算。
- 模块没有事务。每次方法调用是一个逻辑操作；`EnsureCheckRequest` 的查询与创建、`UpdateRef` 的更新与复核都可能发多个请求，原子性由幂等规则与 train 的 `actions` 意图记录保证。模块不在后台重试非幂等写，也不跨调用保留未完成的操作。

## 扩展点

- `Config.BaseURL` 支持 GitHub Enterprise，路径与头保持不变。
- `Config.HTTPClient` 注入测试传输，用于构造 304、限流、5xx 与保护响应；不改变生产连接池参数。
- `Config.TokenSource` 支持 token 轮换；缓存键包含 token 作用域哈希，轮换后键随之变化，旧条目按最近最少使用淘汰。
- `Config.Now` 注入时钟，用于退避、重置与缓存时间的确定性测试。

## 实现状态

| 能力 | 状态 | 代码 |
|---|---|---|
| 读取 target 分支 head | 已实现 | `internal/github/read_checks.go` `BranchHead` |
| 比较两个提交的祖先关系 | 已实现 | `internal/github/read_compare.go` `CompareCommits` |
| 读取 check-run 与 commit status | 已实现 | `internal/github/read_checks.go` `CheckRuns`、`internal/github/read_checks.go` `CommitStatuses` |
| 读取 workflow run 与 job | 已实现 | `internal/github/read_runs.go` `WorkflowRuns`、`internal/github/read_runs.go` `WorkflowRun`、`internal/github/read_runs.go` `WorkflowRunAttempt`、`internal/github/read_runs.go` `RunJobs` |
| 读取 required checks | 已实现 | `internal/github/read_meta.go` `RequiredChecks`、`internal/github/filter.go` `mergeRequiredChecks` |
| 读取 self-hosted runner 状态 | 已实现 | `internal/github/read_meta.go` `Runners`、`internal/github/filter.go` `summarizeRunners` |
| 创建与关闭 check request | 已实现 | `internal/github/write_checks.go` `EnsureCheckRequest`、`internal/github/write_checks.go` `CloseCheckRequest` |
| 更新 target 分支 ref | 已实现 | `internal/github/write_refs.go` `UpdateRef` |
| 重跑失败 job | 已实现 | `internal/github/write_refs.go` `RerunFailedJobs` |
| 条件请求、分页与 ETag 缓存 | 已实现 | `internal/github/cache.go` `etagCache`、`internal/github/pagination.go` `parseNextLink`、`internal/github/pipeline.go` `getPage` |
| 限流、退避与请求预算 | 已实现 | `internal/github/limiter.go` `gate`、`internal/github/backoff.go` `fullJitter`、`internal/github/budget.go` `Budget` |
| 错误分类 | 已实现 | `internal/github/errors.go` `classifyHTTP`、`internal/github/errors.go` `KindOf`、`internal/github/types.go` `Kind` |
