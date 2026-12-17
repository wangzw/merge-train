# testing 模块

testing 模块为 merge-train 的测试提供外部边界的替身、sandbox 仓库 fixture、可控时钟与断言辅助，并按测试层组织套件。它位于服务运行时之外，生产包不导入 `internal/testkit`；测试通过替身驱动 `train` 的 actor、HTTP operation 与 MCP 入口。它不定义产品行为，也不承担生产运行。心智模型是：每个外部边界都有确定性的替身，测试从状态机表驱动逐层叠加到 sandbox 端到端，失败时能分清是产品、替身、fixture 还是环境的问题。

阅读顺序：先读核心概念与职责，再看外部接口契约、依赖与核心数据结构；核心算法与流程中的走查给出一次崩溃恢复的状态变化，覆盖映射说明每个需求与旅程落在哪个端到端用例；错误与失败语义、并发与事务边界用于最后自检。

## 核心概念

模块围绕两个机制组织：外部边界替身与测试分层。

`train` 的行为依赖四类外部边界：GitHub REST、项目 git 仓库与远端、时钟、HTTP 监听。测试不访问真实 GitHub，也不等待真实时间。GitHub 由进程内的 fake GitHub 代替，git 远端由 sandbox 仓库代替，时钟由可控时钟注入，HTTP 监听绑定回环地址的临时端口。每个替身只实现 `train` 实际调用的接口，测试结束由断言确认没有调用未建模的端点。

测试分层用来定位失败。L0 表驱动测试只测纯函数与状态转换；L1 组件测试用真实 SQLite、sandbox 仓库、fake GitHub 与可控时钟驱动 `train` actor；L2 接口集成测试加上 speed 的 `http` 与 `mcp`，验证外部 operation 契约；L3 sandbox 端到端测试启动真实的 `merge-train serve` 进程，使用临时项目目录与 sandbox 仓库跑完整旅程。上层复用下层的 fixture，不绕过下层直接调用内部函数。崩溃恢复、并发提交、资源调度、可观测性、性能与超时是横向专项，各选一个承载层，不另立一套基础设施。

测试场景的期望来自需求与 ADR：失败动作按 [ADR-failure-attribution-in-session](../../adr/adr-failure-attribution-in-session.md) 只执行调用方选择，取消按 [ADR-no-bisection](../../adr/adr-no-bisection.md) 整体作废，提交校验按 [ADR-rebase-in-session](../../adr/adr-rebase-in-session.md) 只做线性校验，[target](../../glossary.md) 的注册由 [ADR-dynamic-targets](../../adr/adr-dynamic-targets.md) 规定为按模式自动纳入。

## 职责

- 提供 fake GitHub，模拟 `train` 调用的 GitHub REST 接口，保存脚本化的检查、runner 与保护规则，记录每个请求，并支持故障注入。
- 提供 sandbox 仓库 fixture：创建 bare 远端与工作 clone，用真实 git CLI 构造提交、分支、merge commit 与推送，固定提交元数据以保证可复现的提交 SHA。
- 提供可控时钟与等待辅助，驱动超时、退避、轮询与长轮询，不让测试依赖真实睡眠。
- 提供断言辅助，读取[合并段](../../glossary.md)的最终状态、事件序列、target 快照与 fake GitHub 收到的请求。
- 组织 L0 状态机表驱动测试，覆盖合并段状态转换、提交校验、target 模式匹配与资源计算。
- 组织 L1 组件测试，通过 `train` actor 与真实的 SQLite、sandbox 仓库、fake GitHub、可控时钟驱动完整状态推进。
- 组织 L2 接口集成测试，经 speed 的 HTTP 与 MCP 入口调用同一批 operation，验证应答、problem document、重放前纯文本拒绝、标量字面值与入口一致性。
- 组织 L3 sandbox 端到端测试，启动真实的 `merge-train serve` 进程，在临时项目目录内跑需求旅程。
- 组织崩溃恢复、并发提交、资源调度、可观测性、性能与超时专项测试。
- 维护需求与旅程到端到端用例的覆盖映射；没有用例覆盖的条目在映射中标记未实现，不写成已覆盖。
- 隔离并行测试：每个测试独立临时目录、临时端口、SQLite 文件、fake GitHub 与时钟，测试之间不共享可变状态。

### 非职责

- 定义产品行为；合并段的接收、检查、落地与[失败动作](../../glossary.md)由 [train](design-train.md) 与需求文档定义。
- 运行 CI 或实现 GitHub Actions；CI 供应商不在本模块。
- 承担生产运行、部署、监控与告警。
- 提供替代真实 GitHub 的沙箱；fake GitHub 是测试替身，只覆盖 `train` 调用的接口，不保证与真实 GitHub 的行为一致，真实 GitHub 的兼容性不在本模块验证。
- 维护生产数据库 schema 或迁移；表结构由 `train` 拥有，迁移由 speed 的 `db` 模块执行。
- 判断一个分支是否已验收，或管理 issue 与 workflow 状态。
- 替代代码评审、验收与发布流程。

## 术语表

| 术语 | 英文 | 适用范围 | 定义 |
|---|---|---|---|
| 测试层 | test tier | 本文与测试套件 | 按替身范围与运行开销划分的测试级别，L0 到 L3，上层复用下层的 fixture。 |
| fake GitHub | fake GitHub | 本文与 `internal/testkit` | 进程内实现 `train` 调用的 GitHub REST 接口、可脚本化检查结果与故障的 httptest 服务。 |
| sandbox 仓库 | sandbox repository | 本文与 `internal/testkit` | 测试临时创建的 bare git 仓库与工作 clone，只存在于测试目录，用真实 git CLI 操作。 |
| fixture | fixture | 本文与测试套件 | 测试开始前写入的仓库、配置、GitHub 状态与测试数据集合。 |

## 外部接口契约

只有测试代码导入 `internal/testkit`。接口按测试层的需要组织，签名只列设计相关的部分。

```go
package testkit

type Harness struct{ /* ... */ }

func NewHarness(t *testing.T, opts ...Option) *Harness
func (h *Harness) Start()
func (h *Harness) Stop()
func (h *Harness) Kill(at Hook)
func (h *Harness) Restart()
func (h *Harness) WaitIdle()
func (h *Harness) WaitCleanup()
func (h *Harness) ProjectDir() string
func (h *Harness) GitHub() *FakeGitHub
func (h *Harness) Repo() *Repo
func (h *Harness) Clock() *Clock
func (h *Harness) BaseURL() string
func (h *Harness) MCP() *mcp.Client
func (h *Harness) ReadOnlyDB() *sql.DB
func (h *Harness) ServiceDB() *gorm.DB

type FakeGitHub struct{ /* ... */ }

func (f *FakeGitHub) URL() string
func (f *FakeGitHub) SetProtection(ref string, checks ...RequiredCheck)
func (f *FakeGitHub) SetRuleset(ref string, checks ...RequiredCheck)
func (f *FakeGitHub) SetPushRestriction(ref string, rule string)
func (f *FakeGitHub) SetChecks(head string, runs ...CheckRun)
func (f *FakeGitHub) CompleteCheck(head string, checkRunID int64, conclusion string)
func (f *FakeGitHub) SetCommitStatuses(head string, statuses ...Status)
func (f *FakeGitHub) SetWorkflowRuns(runs ...WorkflowRun)
func (f *FakeGitHub) SetJobs(runID int64, jobs ...Job)
func (f *FakeGitHub) SetJobLog(jobID int64, text string)
func (f *FakeGitHub) SetInProgressJobs(n int)
func (f *FakeGitHub) SetRunners(runners ...Runner)
func (f *FakeGitHub) Inject(fault Fault)
func (f *FakeGitHub) Requests() []Request
func (f *FakeGitHub) KillOn(endpoint string, hook func()) 

type Repo struct{ /* ... */ }

func NewRepo(t *testing.T, opts ...RepoOption) *Repo
func (r *Repo) RemoteURL() string
func (r *Repo) Commit(branch string, files map[string]string) string
func (r *Repo) Merge(branch, into string) string
func (r *Repo) Head(ref string) string
func (r *Repo) Push(ref string)
func (r *Repo) DeleteBranch(ref string)
func (r *Repo) ForcePush(ref string, sha string)
func (r *Repo) ResetBranch(ref, sha string)
func (r *Repo) Worktree(name string) *Worktree

type Clock struct{ /* ... */ }

func NewClock(start time.Time) *Clock
func (c *Clock) Now() time.Time
func (c *Clock) Advance(d time.Duration)
func (c *Clock) After(d time.Duration) <-chan time.Time

func Eventually(t *testing.T, timeout time.Duration, cond func() bool)
func RequireSegmentState(t *testing.T, h *Harness, id int, want string)
func RequireEvent(t *testing.T, events []Event, typ string, match func(Event) bool)
func RequireRequests(t *testing.T, f *FakeGitHub, want []Request)
```

`Harness` 拥有一个测试的全部可变状态。`Start` 创建项目目录、运行 `train` 的迁移、启动 target actor 与 HTTP/MCP 监听；`Stop` 关闭监听、actor 与 fake GitHub；`Kill` 只停止运行中的服务进程与 actor，保留项目目录，不关闭 fake GitHub 与 sandbox 仓库；`Restart` 重新打开同一目录并复用同一替身，供崩溃恢复用例比较崩溃前后的远端状态。`WaitIdle` 等待 actor 邮箱、资源仲裁者队列、正在执行和正在等锁的 tick、pending 外部动作（不含 `land`）、run 跟踪循环正在执行的一轮已结束与 HTTP watcher 退出都为空；`train.event` 订阅不在服务端另起 goroutine，不纳入等待条件；`WaitCleanup` 等待当前保留期清理周期完成，断言不靠真实睡眠。MCP events 用例使用测试客户端夹具：请求协议为 2026-07-28，经 `events/list` 发现 `train.event`，经 `events/stream` 携带 `name`、`arguments`、可选 `cursor` 与 `maxAgeMs` 订阅；解析 `active`、`event`、`heartbeat`、`error`、`terminated` 与最终结果，订阅 id 放在 `_meta["io.modelcontextprotocol/subscriptionId"]`；`Close` 取消请求，收到 `error` 或 `terminated` 后继续读取到最终结果、连接关闭或调用方关闭。MCP 工具调用结果按来源断言：重放非 2xx 的 `isError` 结果文本是目标应答体，重放前拒绝与结果上限是纯文本，未知工具（包括旧的 `train.watch`）由客户端返回传输/协议错误而不是 `CallResult`。`BaseURL()` 返回 L2 的 httptest 地址或 L3 真实进程的监听地址，测试使用同一 HTTP client，不依赖具体服务器类型。L1 与 L2 注入可控 `Clock`；L3 运行真实进程，不控制时间，需要推进时钟的用例在 L2 运行。`ReadOnlyDB()` 打开项目 `state.db` 的只读连接，只供测试断言失败证据、表行与清理结果，不写入也不作为公开 operation 的结果。 `ServiceDB()` 返回 L1 与 L2 服务进程内使用的数据库句柄，只供测试注册 gorm 回调观察事务时机，不写表。

`Kill` 的注入由 fake GitHub 的请求边界触发，生产包不导入 `internal/testkit`，也不含测试钩子：`KillOn` 在 fake 收到匹配端点请求时调用 hook，hook 通过 `Harness.Kill` 杀掉进程；fake 可在响应前或应用副作用后调用。典型注入点：

| Hook | 触发位置 |
|---|---|
| `HookAfterLandIntent` | fake 收到 `PATCH .../git/refs/heads/{target}`、处理前杀进程。 |
| `HookAfterRefUpdate` | fake 应用 ref 更新后、响应前杀进程。 |
| `HookAfterCheckRequestCreate` | fake 创建 pull request 后、响应前杀进程。 |
| `HookAfterCancelIntent` | fake 收到 `POST .../cancel`、处理前杀进程。 |
| `HookAfterRerunIntent` | fake 收到 `POST .../rerun-failed-jobs`、处理前杀进程；另可应用 attempt 后再杀，覆盖结果未知。 |

`FakeGitHub` 的支持接口如下。未列出的端点返回 501 并记录为未建模请求，`Harness.Stop` 在测试结束时把它报为失败。

| 用途 | fake 端点 | 行为 |
|---|---|---|
| 读取分支 head | `GET /repos/{owner}/{repo}/git/ref/heads/{branch}` | 从 sandbox 仓库读取 head；不存在返回 404。 |
| 比较两个提交 | `GET /repos/{owner}/{repo}/compare/{base}...{head}` | 用 sandbox 仓库计算 head 相对 base 的位置：`identical`、`ahead`、`behind` 或 `diverged`；任一提交不存在返回 404；支持故障与钩子。 |
| 更新分支 head | `PATCH /repos/{owner}/{repo}/git/refs/heads/{branch}` | 校验 `force=false` 与快进关系，更新 sandbox 仓库；非快进返回 422；命中 `SetPushRestriction` 时返回带 `ProtectedBranch` 标记的 422。 |
| 查询检查请求 | `GET /repos/{owner}/{repo}/pulls?head={owner}:{branch}&state=open` | 返回匹配的 pull request 列表，供崩溃恢复对账。 |
| 创建检查请求 | `POST /repos/{owner}/{repo}/pulls` | 分配编号，记录 head、base 与状态，返回 pull request。 |
| 关闭检查请求 | `PATCH /repos/{owner}/{repo}/pulls/{number}` | 记录 `state=closed`，不改变 check-run。 |
| 删除合并段分支 | `DELETE /repos/{owner}/{repo}/git/refs/heads/{branch}` | 删除 sandbox 仓库中的分支。 |
| 列出 check-run | `GET /repos/{owner}/{repo}/commits/{ref}/check-runs` | 按查询参数 `check_name`、`app_id` 与 `filter=latest` 过滤后返回该 head 的脚本化 check-run 列表。 |
| 列出 commit status | `GET /repos/{owner}/{repo}/commits/{ref}/status` | 返回该 head 的脚本化 commit status；按 context 过滤由模块在解码后完成。 |
| 列出 workflow run | `GET /repos/{owner}/{repo}/actions/runs?head_sha={sha}` | 按 `head_sha` 与 `event` 查询参数过滤后返回脚本化 workflow run，带 `CheckSuiteID`、`Event`、`HeadBranch` 与 `PullRequests`。 |
| 列出在跑 run | `GET /repos/{owner}/{repo}/actions/runs?status=queued` 与 `GET .../actions/runs?status=in_progress` | 两个 status 分别分页返回脚本化 run；`InProgressJobs` 再逐个 run 读取 job 统计 queued 与 in_progress 数。 |
| 读取 workflow run | `GET /repos/{owner}/{repo}/actions/runs/{run_id}` | 返回 run 的状态与结论。 |
| 读取 workflow run 的指定 attempt | `GET /repos/{owner}/{repo}/actions/runs/{run_id}/attempts/{attempt_number}` | 请求的 attempt 等于当前值时返回当前的 run；更小时返回重跑之前保存的那一份；其他情况返回 404；`head_branch` 为空时写成 `null`。 |
| 列出 workflow job | `GET /repos/{owner}/{repo}/actions/runs/{run_id}/jobs` | 返回 job 列表，供失败证据与重跑使用。 |
| 读取 job 日志 | `GET /repos/{owner}/{repo}/actions/jobs/{job_id}/logs` | 先返回 302 重定向，再返回脚本化日志，只保留末尾至多 `maxBytes`；日志不存在返回 410。 |
| 重跑失败 job | `POST /repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs` | 把 run 的 `RunAttempt` 加一，失败 job 与新 attempt 的 check-run 置为 `queued`，成功 job 保持不变，记录请求；支持 `ApplyThenFail` 故障，先应用再返回 5xx。 |
| 取消 workflow run | `POST /repos/{owner}/{repo}/actions/runs/{run_id}/cancel` | 把该 run 中 `in_progress` 的 job 置为 `cancelled`，记录请求；已结束的 run 返回 409。 |
| 列出 runner | `GET /repos/{owner}/{repo}/actions/runners` | 返回脚本化的 `online` 与 `busy`。 |
| 读取 required checks | `GET /repos/{owner}/{repo}/branches/{branch}/protection` | 返回脚本化 required checks；没有保护规则返回 404。 |
| 读取 ruleset required checks | `GET /repos/{owner}/{repo}/rules/branches/{branch}` | 返回脚本化 ruleset；没有规则返回空数组。 |
| 故障注入 | 任意上述端点 | 按 `Fault` 返回 5xx、429、422、延迟，或应用副作用后返回 5xx（`ApplyThenFail`），可按次数一次性生效；响应可带 `Retry-After`、`X-RateLimit-Reset`、`X-RateLimit-Remaining`。 |
| 条件请求与分页 | 任意列表端点 | 生成 `ETag`，支持 `If-None-Match` 返回 304；按 `per_page` 与页号返回 `Link` 头，超过 50 页时按配置制造异常分页。 |

`SetProtection` 与 `SetRuleset` 分别写入两个来源的 required checks，每条带 `Context` 与 `AppID`；branch protection 端点返回保护列表，未设置时返回 404；ruleset 端点返回规则集列表，未设置时返回空数组。测试据此构造并集、单来源以及绑定与未绑定 app 的检查。`SetChecks` 按 `head` 与 `check_run_id` 保存多条 check-run，允许同名不同 AppID 的多条记录并存；列表端点按 `check_name`、`app_id` 与 `filter=latest` 过滤，`CompleteCheck` 用 `check_run_id` 定位。`SetWorkflowRuns` 写入的 run 带 `CheckSuiteID`、`Event`、`HeadBranch`、`PullRequests` 与多个 attempt，空字符串的 `HeadBranch` 在应答里写成 `null`；`rerun-failed-jobs` 在改动 run 之前保存一份，推进 attempt 并生成新 attempt 的 check-run。`SetChecks` 与 `CompleteCheck` 用可控时钟填写 `CheckRun` 的 `StartedAt` 与 `CompletedAt`，测试通过推进时钟构造检查耗时与等待时间；检查运行的开始与结束时间取 run 的 `StartedAt`、`UpdatedAt`。`SetPushRestriction` 让指定分支的 ref 更新返回带 `ProtectedBranch` 保护标记的 422，驱动 `branch-protected` 路径。429 与 403 限流故障可以带 `Retry-After`、`X-RateLimit-Reset` 与 `X-RateLimit-Remaining` 响应头，测试据此断言服务等待到窗口打开；5xx、网络超时与 `ApplyThenFail` 用 `Fault` 的次数与延迟控制。

`Repo` 构造提交图。`Commit` 在指定分支上写入文件并提交，返回提交 SHA；`Merge` 生成 merge commit，供拒绝用例使用；`Push` 把分支推到 bare 远端；`DeleteBranch` 删除本地与远端分支；`ForcePush` 与 `ResetBranch` 改写远端历史，供分支变化与外部改动用例；`Worktree` 为并发会话创建独立 clone。提交的作者、提交者与时间戳使用 fixture 常量，同一 fixture 在任意机器上产生相同 SHA。

`Clock` 实现 `train` 与 `github` 的时钟接口。`Advance` 推进时间并唤醒到期的等待者；`After` 返回受控的定时通道。L1 与 L2 用 `Advance` 驱动轮询、退避、`failure-timeout` 与保留期清理，不使用 `time.Sleep`；L3 真实进程不接受外部时钟注入，时间相关用例在 L2 运行，L3 只验证真实时间下的正常路径与短时限。

稳定性：`internal/testkit` 的 Go 类型与函数只在测试内使用，不承诺给生产代码。所有测试套件与 `testkit` 在同一变更里更新。fake GitHub 的端点表是契约；`train` 新增 GitHub 调用时，必须在同一变更里补 handler、补端点表并补覆盖映射。`Harness`、`FakeGitHub`、`Repo`、`Clock` 的并发安全由实现保证，断言方法读取快照；`ReadOnlyDB()` 是只读断言辅助，生产路径不读取测试数据库。

## 依赖

| 依赖 | 用途 | 约束 |
|---|---|---|
| Go `testing` | 测试入口、子测试、临时目录 | 标准库。 |
| `net/http/httptest` | fake GitHub 与 HTTP 入口的临时监听 | 绑定 `127.0.0.1:0`，不占用固定端口。 |
| git CLI | sandbox 仓库的提交、分支、合并、推送与读取 | 用真实 git，不用 mock 代替；命令带 `Dir` 与隔离的 git 配置。 |
| sandbox 仓库 | 模拟 GitHub 远端与本地项目仓库 | 每个测试新建，位于 `t.TempDir()`。 |
| speed `config`、`db`、`http`、`mcp` | L2 与 L3 的入口、存储与配置 | 与生产同源，不复制实现。 |
| `train` 包 | L1 起的 actor、operation 与状态机 | 测试只通过公开接口与故障注入驱动，不直接写表。 |
| 可控时钟 | 轮询、退避、失败超时与长轮询 | 通过 `train` 的时钟接口注入。 |
| 无真实 GitHub、无外部网络、无 CI 供应商 | 测试的边界 | fake GitHub 只覆盖 `train` 调用的接口。 |

依赖方向满足[架构](../architecture.md)的不变量：`internal/testkit` 依赖 `train` 与 speed，反向不成立；生产包不导入 `internal/testkit`。`internal/` 的可见性允许同仓库生产包导入，因此这条规则需要导入检查，目录名本身不够。

## UML 图

### 测试分层

```mermaid
flowchart TB
    L3["L3 sandbox 端到端<br/>真实进程 + 临时项目目录 + sandbox 仓库 + fake GitHub"]
    L2["L2 接口集成<br/>speed http/mcp + httptest"]
    L1["L1 组件<br/>train actor + SQLite + sandbox 仓库 + fake GitHub + 可控时钟"]
    L0["L0 表驱动<br/>状态机、提交校验、资源计算"]
    X["横向专项<br/>崩溃恢复、并发提交、资源调度、可观测性、性能与超时"]
    L3 --> L2
    L2 --> L1
    L1 --> L0
    X -.-> L1
    X -.-> L2
    X -.-> L3
```

箭头表示上层复用下层的 fixture 与入口，不表示生产依赖。L0 没有 I/O；L1 不经过 HTTP；L2 不启动真实进程、可注入 `Clock`；L3 用真实 `merge-train serve`，使用真实时间，但仍以 fake GitHub 代替 GitHub。L3 把项目配置的 `github.base-url` 写成 `FakeGitHub.URL()`，服务进程因此把 REST 请求发往 fake。横向专项在能观察到目标行为的最低层运行：崩溃恢复与项目隔离用 L3，并发提交与资源调度用 L1 到 L3，可观测性与入口契约用 L2。

### fake GitHub 状态机

```mermaid
stateDiagram-v2
    [*] --> absent
    absent --> queued: 创建 check-run
    queued --> in_progress: 测试推进
    in_progress --> succeeded: conclusion=success
    in_progress --> failed: conclusion=failure/timed_out/cancelled
    failed --> in_progress: rerun-failed-jobs
    succeeded --> [*]
    failed --> [*]: 不重跑
```

状态属于单个 check-run，按 head 与检查名索引。fake GitHub 不自动推进，测试通过 `SetChecks` 或 `CompleteCheck` 驱动 check-run 转换；`Clock.Advance` 只推进时间，不改变 check-run 状态。`rerun-failed-jobs` 只把结论为失败的 job 置回 `queued`，成功 job 保持不变。一个检查请求的整体判定由 required checks 计算，fake 只提供 check-run 与 job，不预置“通过”或“失败”的汇总。检查请求的 pull request 在 `train` 关闭前保持打开，关闭 pull request 不改变 check-run 状态。

## 核心数据结构

### fixture 目录布局

`testdata` 只放跨用例复用的仓库图、GitHub 状态与配置，不放运行时生成的文件。

```
internal/testkit/
├── testkit.go          # Harness、Option、生命周期
├── github/             # fake GitHub 的 handler 与存储
├── repo/               # sandbox 仓库 fixture
├── clock/              # 可控时钟
├── assert/             # Eventually 与断言辅助
└── testdata/
    ├── repos/
    │   ├── linear/     # 线性提交图，正常落地
    │   ├── with-merge/ # 含 merge commit，拒绝普通提交
    │   └── divergent/  # 分叉历史，拒绝线性校验
    ├── github/
    │   ├── required-checks.json
    │   ├── runners.json
    │   └── check-runs/*.json
    └── config/
        ├── minimal.json
        └── multi-target.json
```

仓库 fixture 只保存生成脚本或固定的提交元数据，不在 `testdata` 中保存 `.git` 目录。测试启动时在 `t.TempDir()` 下执行 `git init --bare` 与 `git clone`，再按 fixture 的提交图构造提交。这样同一 fixture 不依赖机器上的 git 版本产生的对象布局，也不把二进制仓库文件放进版本库。

### sandbox 项目布局

每个 L3 用例在临时目录下创建一个项目。服务只看到 `project/`，会话使用 `sessions/` 下的独立 clone。`sessions/` 是测试夹具，只用于构造并推送合并段；生产中的会话 worktree 在项目内，两者不混用。

```
<testdir>/
├── remote.git/        # 模拟 GitHub 的 bare 仓库
├── project/           # 项目目录，merge-train serve 的工作目录
│   ├── .git/
│   └── .merge-train/
│       ├── .gitignore
│       ├── config.yaml
│       ├── daemon.lock
│       ├── runtime.json
│       ├── schema.fingerprint
│       ├── state.db
│       ├── state.db-wal
│       ├── state.db-shm
│       ├── logs/
│       ├── backups/
│       ├── tmp/
│       └── worktrees/
└── sessions/
    ├── a/             # 会话 A 的 clone
    └── b/             # 会话 B 的 clone
```

`project/.git` 是 `remote.git` 的 clone。`project/.merge-train/` 是服务的全部运行文件，其中 `.gitignore` 与 `schema.fingerprint` 由宿主首次启动时创建；测试断言目录外没有本项目的运行文件。会话 clone 只用于构建并推送合并段，不切换 `project/` 的工作树，也不参与服务的运行文件布局。

### 测试数据保留

- `testdata/` 随代码提交，只读；测试不写入，也不在其中生成文件。
- 运行时数据全部在 `t.TempDir()` 下，测试结束由 Go 删除；sandbox 仓库与 SQLite 不跨用例复用。
- 失败时默认不保留。设置 `MERGE_TRAIN_TEST_ARTIFACTS` 时，`Harness.Stop` 把 `state.db`、`logs/`、fake GitHub 的请求记录与事件尾部复制到 `$MERGE_TRAIN_TEST_ARTIFACTS/<package>/<test>/<序号>/`，不影响测试目录的清理。
- 每个用例的 `testdata` 选择、配置、GitHub 脚本与预期事件都在用例内显式给出，不依赖上一个用例留下的状态。

### 状态一览

fake GitHub 的 check-run 只有五个状态。`failed` 合并 `failure`、`timed_out` 与 `cancelled` 三种结论，因为三者在测试里都表现为“检查结束且未通过”。

| 状态 | 一句话含义 | fake GitHub 的当前动作 | 直觉画面 |
|---|---|---|---|
| `absent` | 该 head 与检查名还没有 check-run。 | 不返回该检查，其他检查照常返回。 | 检查还没登记。 |
| `queued` | check-run 已创建，尚未开始。 | 返回 `status=queued`，等待测试推进。 | 排队等 worker。 |
| `in_progress` | 检查正在运行。 | 返回 `status=in_progress`，`conclusion` 为空。 | worker 已接单。 |
| `succeeded` | 检查完成且结论为 `success`。 | 返回 `status=completed` 与 `conclusion=success`。 | 检查通过。 |
| `failed` | 检查完成且未通过：`failure` 为测试失败，`timed_out` 为超时，`cancelled` 为取消。 | 返回 `status=completed` 与对应结论，等待重跑或测试结束。 | 检查失败，等待动作。 |

## 核心算法与流程

### 走查

一次崩溃恢复用例的完整状态变化。

初始状态：target `main` 的 head 为 `T0`，合并段 41 已检查通过，队列为空，`actions` 表没有 pending 记录。

1. 用例驱动落地。服务写入 `actions` 意图（`kind=land`、`status=pending`），随后在 ref 更新前用 `Kill(HookAfterLandIntent)` 停下。持久化状态：合并段 41 `passed`，`actions.status=pending`，target head `T0`，没有 `segment_landed` 事件。
2. `Restart` 重新打开同一项目目录。启动时的 tick 读到 pending 的落地意图，读取远端 target head `T0`，与合并段 head `A1` 比较，在落地阶段重新执行落地。
3. tick 的落地阶段执行 `PATCH /repos/{owner}/{repo}/git/refs/heads/main`。fake GitHub 校验 `force=false` 与快进关系，把 sandbox 仓库的 `main` 更新为 `A1`。合并段改为 `landed`，`actions.status=done`，追加 `segment_landed`，`next_base` 与 `last_landed_head` 更新为 `A1`。
4. 断言最终状态：target head `A1`，合并段 `landed`，`next_base=A1`，`segment_landed` 只出现一次，fake GitHub 只收到一次 `PATCH`。

另一个断点在 ref 更新后、合并段状态写入前（`HookAfterRefUpdate`）。恢复时 tick 读到 target head 已经等于合并段 head，在同一事务里补记 `landed` 与 `actions.status=done`，不再发 `PATCH`；用例断言请求记录里仍然只有一次 `PATCH`，事件序列没有重复的 `segment_landed`。

这个走查固定了两条恢复规则：落地动作先写意图再执行，恢复时按实际 target head 判断是重试还是补记；ref 更新与状态写入不在同一个事务里，因此状态写入可能缺失，但 ref 更新是幂等的。

### 测试用例骨架

每个用例按四个阶段执行：

1. 构造：`NewHarness` 建立临时项目目录，加载 `testdata` 的配置与仓库图，设置 fake GitHub 的 required checks、runner 与检查脚本。
2. 驱动：通过 `Harness` 的 HTTP/MCP 入口或 `train` 的公开 operation 提交、查询、选择失败动作；通过 `Clock.Advance` 推进时间；通过 `WaitIdle` 等待 actor 处理完当前消息。
3. 断言：读取 `train.status` 的快照、`train.events` 的事件与 fake GitHub 的请求记录，按用例的预期逐项比较。
4. 清理：`Stop` 关闭监听与 actor；未建模请求、未消费的 fault 与未满足的 `Eventually` 在这里报为失败。

用例不直接写 `segments`、`events` 或 `actions` 表。需要构造中间状态时，用公开 operation 与崩溃注入点到达该状态；断言内部失败证据、清理结果与表行时只通过 `ReadOnlyDB()` 读取，不写表。

### 覆盖映射

端到端指从外部入口到持久化状态与 fake GitHub 的完整路径。L3 使用真实进程与项目目录，L2 覆盖入口到存储，L1 覆盖 actor 到存储。下表使用[术语表](../../glossary.md)中的合并段、下一基点与断枝，每一行给出一个端到端用例；没有列入的测试不构成覆盖。

| 端到端用例 | 测试层 | 覆盖的需求 | 关键断言 | 状态 |
|---|---|---|---|---|
| 正常提交与顺序落地 | L3 | REQ-queue-001、REQ-queue-002、REQ-queue-010、REQ-checking-001、REQ-checking-002、REQ-checking-003、REQ-landing-001、REQ-landing-002、REQ-landing-009、REQ-landing-010；[journey-land-a-change](../../prd/journeys/journey-land-a-change.md) | 提交返回 id 与位置；快照顺序等于接收顺序；required checks 未齐时保持 checking；落地按 id；落地事件带提交范围；检查请求关闭且分支删除；tag 与 requested_by 回带 | 已实现 |
| 落地结果未知 | L2 | REQ-queue-005、REQ-queue-007、REQ-targets-006、REQ-landing-005 | PATCH 已生效但应答连接中断，随后读 head 返回 502；段保持 passed 且 `land` 意图 pending；HTTP 取消返回 409 并带 `landing_segment_id`，没有作废；HTTP urgent 提交返回同样的 409，暂停应答带 `landing_segment_id`，恢复后继续；故障消失后 `train.sync` 将段记为 landed；再次取消返回已落地 | 已实现 |
| GitHub 变慢时的调用方操作 | L2 | REQ-operations-014 | GitHub 请求读 target head、读提交分支 head、落地 PATCH 与配额用完期间，暂停、恢复、接受、重试、取消都在 2 秒内返回 200；查询快照显示预期状态；落地 PATCH 期间暂停返回 200 并带 `landing_segment_id`，取消第一段返回 409 并带 `landing_segment_id`；放行后第一段恰好一条 `segment_landed` 且没有它的作废事件与外部改动事件；提交分支 head 被读时放行后第五段提交返回 409 `base is stale` | 已实现 |
| 失败后重试 | L3 | REQ-checking-004、REQ-checking-005、REQ-checking-006、REQ-checking-010 | 失败段停住；证据含 job、test、结论、日志、diff 与尝试次数；retry 只重跑失败 job；二次失败后证据更新 | 已实现 |
| 无关 workflow 过滤 | L3 | REQ-checking-002、REQ-checking-005、REQ-checking-006、REQ-landing-006 | 声明 required checks 时，检查请求上的无关 workflow 失败不阻断合并段、不写入运行记录或失败证据；声明 required checks 时，target 上名称不匹配的无关 workflow 失败不触发断枝；没有保护规则时，target 上 schedule 与 workflow_dispatch 触发的失败不触发断枝，全部 push 检查参与判定；无关 run 中的同名 job 不当作证据或重跑对象 | 已实现 |
| 接受失败 | L3 | REQ-checking-007 | accept 后段变 passed，理由入事件，随后按序落地 | 已实现 |
| 取消与级联作废 | L3 | REQ-queue-005、REQ-queue-006、REQ-checking-008、REQ-landing-003 | 分别取消中间段与失败段：失败段先进入 failed，取消后该段及后续段一并 voided，next_base 回退到前一个未落地段或 target head；前序作废后后续不落地；服务取消作废段的检查运行并关闭其 check request | 已实现 |
| 放弃的请求 | L2 | REQ-operations-013 | 排队中的取消被撤回，不执行也不改变段状态；已经开始的取消由 gorm 回调停在段更新处，越过最后一次上下文检查后断开 HTTP 客户端，放行后事务仍完成并作废合并段，`daemon.log` 没有 `train request canceled by caller` | 已实现 |
| 并发提交与过期下一基点 | L3 | REQ-queue-003、REQ-queue-004、REQ-queue-009 | 两个会话基于同一 next_base 提交，服务只接收一个，另一个收到 409 并带 next_base；服务拒绝非线性历史与 merge commit；同分支不同 head 返回 409 | 已实现 |
| 紧急插入与断枝 | L3 | REQ-queue-007、REQ-queue-008、REQ-landing-006、REQ-landing-007、REQ-landing-008 | 以非插入点提交 urgent 返回 409 并带 insert_points；target 检查失败开断枝；普通提交与普通检查暂停；urgent 提交接收并检查；插入点之后作废；修复落地且 target 检查重新全部通过后断枝关闭 | 已实现 |
| target 外部改动 | L3 | REQ-landing-005 | 直接 push target 后，所有未落地段作废，next_base 等于新 head，事件记录旧 head 与新 head | 已实现 |
| 非快进落地 | L3 | REQ-landing-004 | fake 在落地 PATCH 前推进 target，服务收到 422 后 target 不变、不覆盖已有提交，合并段保持 passed 并在后续对账中处理；以 fake 请求记录与快照断言 | 已实现 |
| 分支保护拒绝落地 | L1 | — | 保护规则拒绝 ref 更新时返回 branch-protected；段保持 passed、blocked_by=branch_protected，target 不变 | 已实现 |
| required checks 来源与身份 | L1 | REQ-checking-002、REQ-checking-003 | 分支保护与 ruleset 取并集；单来源可用；绑定 app 的检查只由同 AppID 的 check-run 满足；未绑定 app 的检查可由 commit status 满足 | 已实现 |
| 套餐不可用的保护读取 | L1 | REQ-checking-002、REQ-checking-003 | 分支保护返回套餐不可用 403 时视为未声明并继续读取 ruleset，两者均未声明时按 All=true 读取全部检查并落地；周期 tick 不记录 `train target tick failed` | 已实现 |
| 资源调度与跨 target 协调 | L1 到 L3 | — | self-hosted 按 online - busy - pending，hosted 按 max-concurrent-jobs - in_progress - pending；pending 只在 job 进入相应占用计数后转 visible，排队时仍计入；两个 target 同时争用同一容量时不超卖，urgent 优先、其余按 accepted_at；`demand` 按 pool 记录，job 多 label 命中多个 pool 或 runner 带多个已配置 pool label 时记 `pool_conflict` 并阻断；`pending` 超过 3 个周期标记为待对账并保持占用，target actor 对账确认段仍在 `checking` 时恢复并刷新窗口，段非 `checking` 或不存在时释放；启动失败或作废释放预约；重启从 `checking` 段重建预约；资源不足时不启动检查，释放后启动 | 已实现 |
| 失败超时 | L2 | REQ-checking-009 | 时钟推进过 failure-timeout，失败段与后续段作废，reason=timeout | 已实现 |
| 暂停与恢复 | L3 | REQ-targets-006、REQ-targets-007、REQ-targets-008、REQ-targets-009 | pause 停接收含 urgent、新检查与落地，正在运行的检查继续完成并记录结果；重复 pause 幂等不重复事件；resume 恢复；resume 在断枝时返回 broken 且不解除断枝 | 已实现 |
| target 声明与动态注册 | L3 | REQ-targets-001、REQ-targets-002、REQ-targets-003、REQ-targets-004、REQ-targets-005 | default-target 必填且匹配 allowed-targets；省略 default 远端不存在仍可启动；模式外拒绝并回带模式；首次 status、submit 或事件订阅（Guard 重放 `train.status`）自动注册，超过 max-targets 返回 conflict；分支删除后记录保留、未落地段作废、事件订阅先收到 `target_missing` 再收到 `terminated` 结束、HTTP watch 结束、预约释放，再次查询返回不存在；分支重新出现后恢复 | 已实现 |
| 可观测性 | L2 | REQ-observability-001、REQ-observability-002、REQ-observability-003、REQ-observability-004、REQ-observability-005、REQ-observability-006、REQ-observability-007、REQ-observability-008 | 快照字段齐全；每段 blocked_by 按优先级；事件增量无重无漏，`limit`、`until`、`has_more`、`next_cursor` 与 512 KiB 页预算分页正确；报告含落地、作废、检查与断枝；config 区分配置与自动注册且不含凭据；sync 返回 cursor；不支持订阅或订阅断开时也能用 `train.events` 拉取保留期内全部事件 | 已实现 |
| 判定之后的检查运行 | L2 | REQ-observability-005 | 判定之后才结束的 run 补记结束时间并在报告中计一次，`median_run_seconds` 与首次通过按补记后的结果计算，`run_finished` 恰好一条且 `ended_at` 取 run 的 `updated_at`；作废之后才出现的 run 被记录并只取消一次，事件依次为 `segment_voided`、`run_started`、`run_finished`；服务自己停掉的 run 不计入报告，检查等待直方图没有样本 | 已实现 |
| 性能指标与 MCP 导出 | L3 | REQ-observability-004、REQ-observability-005 | 一次 retry 重跑两个 run 时 `retries=1` 且有 `segment_retry_requested` 事件；urgent 提交后 `urgent_inserts=1`；`train.report` 的 `landed`、`voided` 回带提交时的 `tag`，`landed` 带 `base`、`rates` 带 first_pass 分子分母与 `median_time_to_land_seconds`、`duration_seconds=landed_at-accepted_at`；`performance` 含固定分桶直方图与按 required check 名称分组的 `jobs`，MCP 调用 `train.report` 与 HTTP 结果一致；`limit` 与 `has_more` 截断正确；`observe.metrics` 输出直方图 `_bucket`、`_sum`、`_count`；接口耗时不含长轮询等待与 HTTP `train.watch` 流式调用，MCP events 订阅请求不在 operation 路由，不计入；Guard 重放的 `train.status` 按普通 `train.status` 请求计一次样本；等待单独记入 events wait；GitHub 请求与 tick 耗时按标签记录；进程直方图在重启后归零 | 已实现 |
| MCP 事件订阅与重连 | L3 | REQ-observability-004、REQ-observability-008 | `events/list` 声明 `train.event`；`events/stream` 收到 `active` 后收到后续事件，无 `cursor` 从当前 `Latest` 开始且不重放历史，事件 id 与 `train.events` 一致；`target`、`segment_id` 与 `types` 过滤只返回匹配事件，被过滤事件推进游标；带最后 `cursor` 重连只补发错过事件，`maxAgeMs` 触发 `truncated`，未知、过期或超前游标触发 `truncated` 后从返回位置重读；并发提交在 `active` 后只到达一次，两个订阅者与两个 target 互不干扰；关闭、取消、写出失败与排空后订阅结束，排空写最终结果不写 `terminated`，`Stop` 在 5 秒内结束；不设来源队列，慢订阅者由 speed 30 秒写出超时结束；target 删除后先收到 `target_missing` 再收到 `terminated`；16 KiB 裁剪后带 `details_omitted`，完整事件用 `train.events` 翻页补齐；HTTP `train.watch` 不进入接口耗时直方图，订阅请求不计入 operation 耗时直方图，Guard 重放的 `train.status` 按普通 `train.status` 请求计一个样本；未注册 target 首次订阅经 Guard 自动注册；服务重启后同一 cursor 续读；HTTP `train.watch` 保留并覆盖 ready、事件与断开 | 已实现 |
| 接口契约与 MCP 清单 | L2 | REQ-operations-004 | 重新生成 `internal/train/openapi/train.json` 与 `internal/train/mcp/tools.json` 与入库文件逐字节一致；OpenAPI 3.1 fragment 包含全部 operation、请求与应答 schema、错误状态与 `Problem`，HTTP `train.watch` 仍留在 OpenAPI 中且唯一 2xx 媒体类型是 `text/event-stream`，不带 `x-speed-mcp` 导出注解；通过 `Harness.MCP()` 的 `tools/list` 比较工具名称、description、annotations、`inputSchema` 与清单，清单不含 `train.watch` 与任何 SSE 工具；`events/list` 与 `train.event` 类型声明逐字段一致；observe fragment 合并进 `/openapi.json` | 已实现 |
| 失败测试名解析 | L1 | REQ-checking-005 | 对 Go、Jest/Vitest、pytest、Maven/Gradle 与通用 `FAIL:` 行日志提取测试名；ANSI 转义被去除；日志超过 1 MiB 只读末尾；无匹配时测试列表为空但 job、结论与日志链接保留；最多 50 个名称并去重；diff 文件超过 100 条时事件只带前 100 条与 `diff_file_count`，完整列表留在 `failures` 表 | 已实现 |
| 数据保留与清理 | L2 | REQ-observability-003、REQ-observability-008、REQ-observability-009 | 注入时钟推进超过保留期后，已结束段及其 runs、check_runs、failures、完成 actions 与旧 events 被分批清理；未落地段与 pending 动作保留；30 天报告仍完整；旧 cursor 返回 `cursor-expired` 与 `oldest_supported_cursor`，当前 cursor 正常；observe.changes 透传该错误；保留期清空后新事件 id 继续增长，`targets.last_cursor` 不回退 | 已实现 |
| 崩溃恢复 | L3 | REQ-operations-007 | 在落地、检查请求创建、cancel 与 rerun 的 fake 请求边界杀进程并重启；不重复落地，不丢已接收段；pending action 分别对账：`land` 由启动时的 tick 核实，其余由执行器对账，`delete_branch` 比较分支 head；rerun 比较 RunAttempt 与 MayHaveSucceeded 后补发或补记；cancel/rerun 不产生重复事件 | 已实现 |
| 入口同源 | L2 | REQ-operations-004 | 普通 operation 经 HTTP 与 MCP 成功结果一致，重放非 2xx 的 problem document 原样；HTTP `train.watch` 的 SSE ready 与事件帧和 `events/stream` 的 `active` 与事件载荷按同一事件对照，两个空结果订阅各自收到 `target_missing`、`terminated` 与空最终结果；没有只给 MCP 的旁路 | 已实现 |
| MCP 失败文本来源 | L2 | REQ-operations-004 | 重放前拒绝（缺必填 path、path 含 `/`、未声明参数）返回纯文本 `isError`、不发出 HTTP 重放、不含 URN、不泄漏 target 值或凭据；数字/布尔 path 与 query 标量按字面值进入 HTTP 绑定，数值 query 的 `since`/`limit` 改变分页结果，数值 target 经 `allowed-targets` 校验后允许值正常处理、被拒值返回 400；直接 HTTP 缺/错 Content-Type 返回 415 基础 problem，空字节 body 返回不带 detail 的 400 `invalid-request`，`{}` 缺必填字段由 handler 返回带 detail 的 400，与 MCP 缺失 body 的 400 problem 区分；结果超过 `mcp.max-result-bytes` 返回纯文本；未知工具（含旧的 `train.watch`）为 SDK 协议错误且会话保持可用；普通工具分派被拒返回 503 `about:blank` problem document；MCP events 订阅参数不合 schema 或不允许的 target 为 `-32602`，不存在的 target 为 `-32024`，target 失效后 `target_missing` 之后为 `terminated`（`-32023`），Guard 404 为 `terminated`（`-32024`），暂时读取失败为 `error` 帧并按 1 秒到 30 秒退避；HTTP `train.watch` 在流建立前返回 problem document | 已实现 |
| 配置重读 | L2 | REQ-operations-005 | 修改 allowed-targets 或并发上限并重启后新配置生效；未重启时旧配置仍然生效 | 已实现 |
| 项目隔离与单实例 | L3 | REQ-operations-001、REQ-operations-002、REQ-operations-003、REQ-operations-006、REQ-operations-009 | 进程常驻；daemon.lock 拒绝第二实例；运行文件在 .merge-train 内；非回环地址不可连；调用方不持有 GitHub 凭据 | 已实现 |
| 数据库约束与迁移 | L1 | REQ-operations-007 | 同一分支跨 target 不能有两条未落地合并段；check-run 唯一约束阻止重复记录；删除合并段级联删除 runs、check_runs 与 failures；`events.id` 与 `targets.last_cursor` 在清理后不回退 | 已实现 |
| 宿主生命周期 | L1 到 L3 | REQ-operations-001、REQ-operations-002、REQ-operations-003、REQ-operations-005、REQ-operations-006、REQ-operations-011、REQ-operations-012 | setup 生成模板、端口分配、`--force`、`.mcp.json` 合并；config-error 矩阵（write-timeout、max-result/event 下限、DSN、前缀、端点、github 坐标）；缺 token 以配置错误退出；unit 对配置错误不重启、对 panic 重启（`internal/host` 包内测试，unit 文本比对在 L3）；migrate 前备份与 fingerprint、备份保留；launchd/systemd 生成与卸载；lock-held 不改写文件；有序停机在 drain-timeout 内完成 | 已实现 |
| GitHub 传输与缓存 | L1 | REQ-operations-008 | ETag/304 复用 body 与 Link 续页；分页上限 50；预算分档与保留量；token 轮换改变缓存键；403 主限流与二级限流、429 与 5xx 退避；取消不伪装限流；Rerun 结果未知置 MayHaveSucceeded；GitHub 不可达时写 operation 的接受/拒绝矩阵 | 已实现 |
| observe 端点契约 | L2 | REQ-observability-001、REQ-observability-002、REQ-observability-005、REQ-observability-006 | observe.trains/train/changes/report 字段与 phase 计算；ETag 304；406 版本协商；schema 不兼容交付兼容前缀与 unsupported_event_id；分页与 cursor-expired；报告聚合、first_pass 分子分母与 landed、voided 的 tag 透传；Prometheus 排序、直方图分桶与转义；OTel gauge/counter 回调与同步 histogram；记录器并发与校验 | 已实现 |
| 分支变化、幂等与拒绝转换 | L3 | REQ-queue-004、REQ-queue-009、REQ-checking-006、REQ-checking-008 | 保留分支变化或缺失触发 branch_changed/superseded 级联作废；同一 branch/head 同 mode 幂等、跨 mode 返回 conflict；不同 target 不命中短路；urgent 队尾与容量校验；commit status 失败 retry 返回 invalid-state；暂停时 urgent submit、断枝时普通 retry 返回 invalid-state | 已实现 |
| GitHub 故障与恢复 | L1 | REQ-operations-008、REQ-operations-010 | 5xx、429 与超时保留已接收状态，恢复后继续；required checks、runner 与 rerun 从 fake 读取并执行 | 已实现 |
| 性能与超时 | L2 | — | events 的 wait 上限为 30 秒；轮询间隔内推进；接收后不等轮询就启动检查；多 target 并发；内存与文件句柄随 target 与未落地段数量线性增长 | 已实现 |

性能与超时没有对应的 REQ id，按架构的性能目标单独验证。

### 真实客户端验证状态

- opencode 2.5.1：客户端侧空闲唤醒与把事件送达模型已经由 wangzw/speed#248 验证并关闭，结果链接在 wangzw/speed#239 评论 7810008517（评论只给出相对证据名）。该结果只证明已验证的空闲唤醒与事件送达模型，同一评论记录 busy `--auto` 未完成（run 1 passed、run 2 inconclusive、run 3 未运行），outage、demo restart、closing and reopening opencode 均未运行，且不代表 merge-train 的端到端验证已经完成。
- merge-train 端到端验证：状态为待执行。按 `.workflow/merge-train/e2e.md` 的“MCP events 订阅唤醒”场景，依赖包含 #107、#108、#109 与 #110 的版本部署，由 train-e2e 或工程师执行后把结果记入 issue #87。
- Claude Code：在本机未验证。订阅由内置 `McpEvents` 工具发起，需要 2.1.345 及以上、`CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1`、claude.ai Pro/Max/Ultra 登录，且不能在 `bypassPermissions`、`dontAsk` 等权限模式，订阅还要用户逐条批准；本机为 Team 登录，管理员默认 `disableMcpEvents` 时 MCP events 不可用，待具备条件后补测。

## 错误与失败语义

测试失败按来源分类，处理方式不同。分类写在失败消息里，避免把基础设施问题当成产品缺陷。

| 分类 | 判定 | 处理 |
|---|---|---|
| 产品失败 | 断言不成立，或预期状态在期限内没有出现。 | 记录为产品缺陷；不改弱断言，不通过增加等待时间掩盖。 |
| 替身契约失败 | fake GitHub 收到未建模的请求，或 `train` 调用的端点与端点表不一致。 | 补 fake 的 handler 与端点表，或在确认 `train` 不应调用后修 `train`；同一变更更新覆盖映射。 |
| fixture 构造失败 | git 命令失败，提交图与 fixture 描述不符，或 SHA 与预期不同。 | 修 fixture；不把失败归因于产品。 |
| 环境失败 | git 不存在，端口无法绑定，临时目录不可写。 | 直接失败并给出缺失项；不跳过用例，不以环境问题为由标记通过。 |
| flaky | 未改代码时同一用例时而通过、时而失败。 | 按产品失败处理，先定位根因；根因通常是真实睡眠、共享端口或目录、全局状态、map 顺序或外部网络。修复后重跑，不靠重试通过。 |
| 超时 | `Eventually` 到达期限，或 `go test -timeout` 触发。 | 失败消息带最后一次快照、事件尾部与 fake 请求记录；按超时前的状态定位。 |

测试自身不重试，也不在 CI 里对失败套件整体重跑。`Eventually` 只在期限内轮询条件，不重试已经失败的断言。产品内部的退避与重试由可控时钟驱动，属于产品行为，不属于测试框架。

fake GitHub 的 handler 运行在 httptest 的 goroutine 里，不能调用 `t.Fatalf`。未建模请求、未消费的 fault 与 handler 内部的断言错误先记录，由 `Harness.Stop` 或下一次断言在测试 goroutine 里报出。

## 并发与事务边界

并行测试的隔离规则如下。只有全部满足时才用 `t.Parallel()`。

| 资源 | 隔离方式 | 并行条件 |
|---|---|---|
| 临时目录 | 每个用例一个 `t.TempDir()`，harness 内再分子目录。 | 总是可以并行。 |
| 端口 | `net.Listen("tcp", "127.0.0.1:0")`，fake GitHub 与 HTTP 入口各自监听。 | 不使用固定端口时可以并行。 |
| SQLite | 每个 harness 一个数据库文件，位于临时目录。 | 不共享数据库时可以并行。 |
| fake GitHub | 每个 harness 一个 httptest 服务与独立存储。 | 不共享服务时可以并行。 |
| 时钟 | 每个 harness 一个可控时钟。 | 不共享时钟时可以并行。 |
| git 配置 | 通过命令参数或每个 harness 的 `HOME`、`GIT_CONFIG_GLOBAL`、`GIT_CONFIG_NOSYSTEM` 隔离。 | 不用 `os.Setenv` 修改进程级环境时可以并行。 |
| 环境变量 | 配置显式传入，不读进程环境。 | 需要 `os.Setenv` 的用例串行执行。 |
| L3 真实进程 | 每个用例一个项目目录与一个端口。 | 不共享项目目录与端口时可以并行；测量资源占用时串行。 |

事务边界：`train` 的状态写入与事件追加在同一个 SQLite 事务里，测试不拆开它们。必要时用崩溃注入点停在事务之间，不用直接写表模拟部分提交。fake GitHub 的存储在 handler 与断言之间共享，读写都要加锁，`Requests()`、`SetChecks()` 与检查结果读取返回复制值，不把内部切片或 map 暴露给调用方。

sandbox 仓库的同一分支不并发写入。并发提交用例为每个会话建独立 worktree，两个 goroutine 同时推送并提交，断言服务只接收一个，另一个收到 409 并在基于新 `next_base` 重建后成功。落地用例不并发更新 target，快进更新由 git 的 ref 锁串行化。

L3 用例启动真实进程时，项目锁是 `.merge-train/daemon.lock`。`daemon.lock` 必须拒绝第二个实例，测试断言它退出而不是接管端口或数据库。

## 扩展点

- 新增 GitHub 接口：在 fake GitHub 注册 handler，在端点表中补一行，在 `Requests()` 中记录请求，并在覆盖映射里补用例。未补端点表的 handler 不算支持。
- 新增 fixture：在 `testdata/<kind>/<name>` 下放数据与生成说明，提供 `Load<Kind>` 读取函数；不在用例内联构造大对象。
- 新增测试层：只有现有四层无法表达时才加，必须在分层图与覆盖映射中登记。不得为了省事跳过低层，直接用高层断言替代状态机测试。
- 新增崩溃注入点：在 `Hook` 枚举与 `Harness.Kill` 中登记，并在走查或覆盖映射中给出使用它的用例。

## 实现状态

| 能力 | 状态 | 代码 |
|---|---|---|
| 测试分层与隔离 | 已实现 | `internal/testkit/harness_test.go` `TestHarnessL1SubmitCheckLandFlow`、`internal/testkit/harness_l2_test.go` `TestHarnessL2ParallelListeners`、`internal/testkit/harness_l3_test.go` `TestHarnessL3Parallel`、`internal/testkit/ports_test.go` `TestPortsParallelLoopbackListeners`、`internal/testkit/guard_test.go` `TestGuardImportBoundaries`、`internal/testkit/guard_test.go` `TestGuardSuiteLayout`、`internal/testkit/imports_test.go` `TestProductionPackagesDoNotImportTestkit` |
| fake GitHub | 已实现 | `internal/testkit/github` `FakeGitHub`、`internal/testkit/github/fake_test.go` `TestRequestsAreRecordedInOrderWithDeepCopies`、`internal/testkit/github/fake_test.go` `TestFaultApplyThenFailExecutesHandlerBeforeFailure`、`internal/testkit/github/handlers_runs_test.go` `TestRerunFailedJobsEndpointSemanticsAndCompleteRestoresLatest` |
| sandbox 仓库 fixture | 已实现 | `internal/testkit/repo` `Repo`、`internal/testkit/repo` `NewRepo`、`internal/testkit/fixtures.go` `LoadRepoFixture`、`internal/testkit/repo/repo_test.go` `TestRepoDeterministicCommitGraph`、`internal/testkit/fixtures_test.go` `TestLoadRepoFixtureGraphs`、`internal/testkit/repo/repo_test.go` `TestRepoWorktreeConcurrentSessions` |
| 可控时钟与断言辅助 | 已实现 | `internal/testkit/clock` `Clock`、`internal/testkit/clock/clock_test.go` `TestConcurrentAdvanceAndAfter`、`internal/testkit/assert` `Eventually`、`internal/testkit/assert` `RequireRequests`、`internal/testkit/assert` `RequireSegmentState` |
| MCP 事件测试客户端 | 已实现 | `internal/testkit/mcp/events.go` `Session.ListEvents`、`internal/testkit/mcp/events.go` `Session.OpenEvents`、`internal/testkit/mcp/events.go` `EventStream`、`internal/testkit/mcp/events_test.go` `TestEventStreamRequestAndFrames`、`internal/testkit/mcp/events_test.go` `TestEventStreamCloseCancelsRequest` |
| 状态机表驱动测试 | 已实现 | `internal/train/coverage_l0_state_test.go` `TestL0FailedActionGuards`、`internal/train/coverage_l0_linear_test.go` `TestL0LinearDecisionPaths`、`internal/train/coverage_l0_targets_test.go` `TestL0TargetPatternMatching`、`internal/train/coverage_l0_resources_test.go` `TestL0ResourceAvailability` |
| HTTP 与 MCP 接口集成测试 | 已实现 | `internal/testkit/suites/l2/entry_equivalence_test.go` `TestEntryEquivalenceOperationsMatch`、`internal/testkit/suites/l2/entry_equivalence_test.go` `TestEntryEquivalenceProblemDocuments`、`internal/testkit/suites/l2/entry_equivalence_test.go` `TestEntryEquivalenceWatchStream`、`internal/testkit/suites/l2/entry_equivalence_test.go` `TestEntryEquivalenceEmptyResultsAcrossSubscriptions`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsOpenActiveAndLiveEvent`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsArgumentFilters`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsCursorReplayAndReconnect`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsMaxAgeTruncated`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsUnknownAndAheadCursor`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsInvalidArgumentsBeforeGuard`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsDisallowedAndMissingTarget`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsAutoRegistersTarget`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsTargetRemoved`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsHTTPWatchRemains`、`internal/testkit/suites/l2/mcp_events_test.go` `TestMCPEventsToolsListOmitsWatch`、`internal/testkit/suites/l2/mcp_missing_body_test.go` `TestMCPMissingBodyReturnsOperationProblem`、`internal/testkit/suites/l2/mcp_error_contract_test.go` `TestMCPPreReplayRefusalsStayPlainText`、`internal/testkit/suites/l2/mcp_error_contract_test.go` `TestMCPReplayProblemPassThroughAndScalarLiterals`、`internal/testkit/suites/l2/mcp_error_contract_test.go` `TestMCPResultCapStaysPlainText`、`internal/testkit/suites/l2/mcp_error_contract_test.go` `TestMCPUnknownToolIsProtocolError`、`internal/train/mcp_dispatch_test.go` `TestMCPDispatchRefusalReturns503Problem`、`internal/train/mcp_dispatch_test.go` `TestMCPEventStreamGuardDispatchRefusalIsError`、`internal/testkit/suites/l2/contract_manifest_test.go` `TestContractManifestMatchesToolsList`、`internal/testkit/suites/l2/contract_manifest_test.go` `TestContractManifestEventsList`、`internal/train/contract_files_test.go` `TestContractFilesOpenAPI`、`internal/train/contract_files_test.go` `TestMCPManifestMatchesOperations`、`internal/observe/contract_files_test.go` `TestContractFilesFragment` |
| sandbox 端到端测试 | 已实现 | `internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`、`internal/testkit/suites/l3/retry_failure_test.go` `TestRetryFailure`、`internal/testkit/suites/l3/cancel_cascade_test.go` `TestCancelCascade`、`internal/testkit/suites/l3/urgent_breakage_test.go` `TestUrgentInsertionAndBreakageLifecycle`、`internal/testkit/suites/l3/pause_resume_test.go` `TestPauseResumePauseIntakeSchedulingAndLanding`、`internal/testkit/suites/l3/dynamic_targets_test.go` `TestDynamicTargetsAutoRegistrationAndSource` |
| 崩溃恢复测试 | 已实现 | `internal/testkit/hooks_test.go` `TestHooksTriggerOnceAtBoundary`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryLandWalkthrough`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryRerunFailedJobs`、`internal/testkit/suites/l3/crash_recovery_test.go` `TestCrashRecoveryPreservesAcceptedSegments` |
| 并发提交测试 | 已实现 | `internal/testkit/suites/l3/concurrent_submit_test.go` `TestConcurrentSubmitStaleBaseLinearAndBranchInvariants`、`internal/testkit/repo/repo_test.go` `TestRepoWorktreeConcurrentSessions` |
| 资源调度测试 | 已实现 | `internal/train/coverage_l0_resources_test.go` `TestL0AdmissionOrdering`、`internal/testkit/suites/l1/resources_test.go` `TestResourcesCapacityFormulas`、`internal/testkit/suites/l1/resources_test.go` `TestResourcesReservationRelease`、`internal/testkit/suites/l2/resources_test.go` `TestResourcesMultiTargetContention`、`internal/testkit/suites/l3/resources_test.go` `TestResourcesL3CrossTargetCapacity` |
| 可观测性测试 | 已实现 | `internal/testkit/suites/l2/observability_test.go` `TestObservabilityStatusSnapshotFields`、`internal/testkit/suites/l2/observability_test.go` `TestObservabilityEventsIncrementalPaginationAndBounds`、`internal/testkit/suites/l2/observe_contract_test.go` `TestObserveTrainsAndTrainContract`、`internal/testkit/suites/l2/observe_metrics_test.go` `TestObserveMetricsTextFormatFilteringAndEscaping`、`internal/testkit/suites/l2/observe_otel_test.go` `TestObserveOTelCallbacksAndSyncHistograms`、`internal/testkit/suites/l2/retention_test.go` `TestRetention`、`internal/testkit/suites/l3/report_performance_test.go` `TestReportPerformance`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamActiveAndEventCursor`、`internal/testkit/suites/l3/mcp_reconnect_test.go` `TestMCPEventStreamReconnectMissedOnce`、`internal/observe/coverage_projection_test.go` `TestCoverageProjectionReports`、`internal/metrics/coverage_recorder_test.go` `TestRecorderConcurrentValidSamplesAndInvalidDrops` |
| 性能与超时测试 | 已实现 | `internal/testkit/suites/l2/failure_timeout_test.go` `TestFailureTimeout`、`internal/testkit/suites/l2/performance_timeout_test.go` `TestEventsTimeout`、`internal/testkit/suites/l2/performance_timeout_test.go` `TestPerformancePollInterval`、`internal/testkit/suites/l2/performance_timeout_test.go` `TestPerformanceSubmitStartsCheck`、`internal/testkit/suites/l2/performance_timeout_test.go` `TestPerformanceMultiTargetConcurrency`、`internal/testkit/suites/l2/performance_timeout_test.go` `TestPerformanceResourceGrowth`、`internal/testkit/suites/l3/report_performance_test.go` `TestReportPerformance` |
