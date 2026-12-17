# 架构

merge-train 为每个纳入管理的 git 项目运行一个常驻进程，替该项目的一个或多个 target 分支执行合并火车。会话查询当前落点，自己构建合并段并提交；服务只校验合并段与提交位置的线性关系，按接收顺序调度检查、失败动作与落地。普通 MCP 工具由同一批 HTTP operation 导出（[REF-mcp](../references.md)），会话事件由 MCP events 扩展（[REF-mcp-events](../references.md)）的 `train.event` 订阅交付；人、dashboard 与 MCP 客户端使用同一份状态。

## 概览

系统的边界是项目。一个项目对应一个 git 仓库、一个 `.merge-train/` 状态目录和一个服务进程。项目之间不共享内存、数据库或运行文件。服务内部按 target 分 actor，每个 actor 串行处理该 target 的合并段接收、检查状态与落地记录的写入以及失败处理；落地的网络推送在 actor 之外执行。会话在服务之外构建合并段，二者只通过查询与提交接口交互。服务提供 HTTP operation、MCP 工具与 MCP events 事件订阅；与外部 skill、ledger 或 dashboard 的集成和界面实现不在系统范围内，由使用方自行接入。

### 核心概念

本文的合并段、下一基点、作废、失败动作与断枝按[术语表](../glossary.md)的定义使用。

| 概念 | 关系 | 生命周期与范围 |
|---|---|---|
| 项目 | 拥有一个 git 仓库与一个 `.merge-train/` 目录；每个项目一个服务实例 | 长期存在；搬迁时随目录移动 |
| target 分支 | 火车的落地目标；一个项目可有多个 | 通常长期存在；匹配 `allowed-targets` 的临时集成分支可注册、用完即删；`targets` 记录保留 |
| 合并火车 | 某个 target 按接收顺序排列的合并段序列 | 随 target 存在；合并段全部落地或作废后为空 |
| 合并段 | 会话构建并提交的线性分支；检查与落地的单位 | 从接收到落地或作废 |
| 下一基点 | 下一个合并段应基于的提交；已接收未落地部分的末端，队列空时等于 target head | 随接收前进；cancel、timeout、branch_changed 等作废回退到前一个未落地段 head 或 target head，urgent 插入设为 urgent head，外部改动设为新 target head |
| 失败合并段 | 检查失败后停在 `failed`，等待调用方选择动作 | 从失败到 retry、accept 或 cancel |
| 断枝 | target 自身的检查失败、普通提交暂不接收的状态 | 从发现到修复落地且检查重新通过 |

```mermaid
flowchart TB
    Project["项目"] --> Target["target 分支"]
    Target --> Train["合并火车"]
    Train --> Segment["合并段"]
    Train --> NextBase["下一基点"]
    Segment --> Failure["失败动作"]
    Target --> Breakage["断枝"]
```

合并段按接收顺序排列，下一基点指向最后一个未落地的合并段。只有前一个合并段落地，后一个才能落地；下一基点随接收前进，cancel、timeout、branch_changed 等作废回退到前一个未落地段 head 或 target head，urgent 插入设为 urgent head，target 外部改动设为新 target head。失败的合并段停在 `failed`，等待调用方选择 retry、accept 或 cancel；断枝暂停接收普通合并段与启动普通检查，urgent 合并段仍可提交并检查，已经在检查的合并段继续完成。临时 target 的远端分支删除后，`targets` 记录保留；再次对不存在的分支调用 `train.status` 或 `train.submit` 返回 `not-found`，记录不再参与调度。

### 设计主线

| 问题 | 机制 | 展开位置 |
|---|---|---|
| 会话结束后火车继续推进 | 每个项目一个常驻进程，状态写入项目内 SQLite | 物理部署架构、并发模型 |
| 会话并发提交时保证顺序 | 乐观提交：会话查询下一基点并构建，服务线性校验，冲突返回下一基点让会话重试 | 数据一致性与事务边界、失败与降级 |
| rebase 需要推理能力 | 会话构建合并段，服务不做 rebase、不做 cherry-pick（[ADR-rebase-in-session](../adr/adr-rebase-in-session.md)） | 模块间调用关系、安全边界 |
| 失败定位成本高 | 不做二分；调用方选择 cancel 或超时时，整段作废，后续合并段一并作废（[ADR-no-bisection](../adr/adr-no-bisection.md)） | 失败与降级、架构不变量 |
| 失败处理需要语义判断 | 服务收集证据，调用方选择 retry、accept 或 cancel（[ADR-failure-attribution-in-session](../adr/adr-failure-attribution-in-session.md)） | 失败与降级 |
| agent 与人需要同一份状态 | 普通 HTTP operation 同时导出 MCP 工具；HTTP `train.watch` 保留为非 MCP 的 SSE 入口；事件经 MCP events 订阅交付 | 模块间调用关系 |
| 项目之间需要隔离 | 状态、锁、日志都在项目内；会话的构建 worktree 也在项目内 | 逻辑部署架构、安全边界 |
| 临时集成分支不需要改配置 | 默认 target 加模式白名单，匹配的 target 首次查询、提交或订阅（Guard 重放 `train.status`）时自动注册（[ADR-dynamic-targets](../adr/adr-dynamic-targets.md)） | 安全边界 |

## 模块依赖图

```mermaid
graph TD
    Client["Claude Code / dashboard"] --> Host["host"]
    Host --> MCP["speed mcp"]
    Host --> HTTP["speed http"]
    Host --> Config["speed config"]
    Host --> Log["speed log"]
    Host --> Store["speed db.sqlite"]
    Host --> Ops["speed ops"]
    Host --> Obs["speed observability"]
    Host --> Train["train"]
    Host --> Observe["observe"]
    MCP --> HTTP
    HTTP --> Train
    Train --> GitHub["github"]
    Train --> Repo["项目 git 仓库"]
    GitHub --> Remote["GitHub REST 与 Actions"]
    Observe --> Train
    Observe --> HTTP
    Observe --> Log
    Observe --> Obs
    Host --> Metrics["internal/metrics"]
    Train --> Metrics
    GitHub --> Metrics
    Observe --> Metrics
    Testing["testing（testkit）"] -.-> Train
    Testing -.-> HTTP
```

箭头表示调用或依赖方向。`host` 是进程入口，装配 speed 的配置、日志、存储、HTTP 与 MCP 模块，以及 `train` 与 `observe`。`speed mcp` 提供 MCP events 扩展；host 装配时 `train` 通过可选的 `events.Registry` 登记 `train.event` 事件来源，Registry 缺席时跳过登记。`train` 依赖 `github` 客户端访问 GitHub；`github` 不感知火车状态，读接口按 required check 身份与查询范围过滤，不把仓库内无关 workflow 的检查数据返回给 `train`。宿主还创建进程内指标记录器，交给 train 与 observe，train 把记录接口传给 github；记录器不持久化，重启归零。`observe` 只读 `train` 的快照与事件，经 HTTP 输出。`testing` 是测试支撑，虚线表示只在测试装配中使用，不进入生产进程；它通过 HTTP/分派边界驱动 `train` 与 fake GitHub，不直接 import `github` 生产实现。`internal/metrics` 是共享的进程内指标记录器，由宿主创建并注入 train、github 与 observe。项目 git 仓库与 GitHub 是进程外的边界，服务对项目仓库只做读取与 ref 更新，不构建合并段。

## 逻辑部署架构

```mermaid
graph TD
    Session["Claude Code 会话"] -->|HTTP MCP| Service["merge-train serve（项目 A）"]
    Session -->|查询下一基点、构建并提交合并段| Repo["项目 A 的 git 仓库"]
    Dashboard["dashboard / curl"] -->|HTTP operation| Service
    Service --> Store[("A/.merge-train/state.db")]
    Service --> Lock["A/.merge-train/daemon.lock"]
    Service --> Logs["A/.merge-train/logs/"]
    Service -->|读取与更新 ref| Repo
    Service -->|REST 与轮询| Actions["GitHub Actions"]
```

进程边界是 `merge-train serve`。SQLite、锁与日志都是项目内文件，生命周期跟随项目目录。构建合并段的会话使用项目仓库或 `.merge-train/worktrees/`。服务只监听回环地址，MCP 客户端与 dashboard 从本机连接。GitHub 是唯一的外部服务，服务通过 REST 读取检查状态并更新分支与 pull request。

## 物理部署架构

```mermaid
graph LR
    subgraph Host["开发机"]
        A["merge-train（项目 A）"] --> ADB[("A/.merge-train/state.db")]
        B["merge-train（项目 B）"] --> BDB[("B/.merge-train/state.db")]
    end
    A --> GH["GitHub"]
    B --> GH
```

每个项目一个进程，多项目对应多进程。进程之间不共享内存、数据库或端口；每个项目的端口写在自己的配置里。进程由 launchd 或 systemd 拉起，也可由会话手动启动。项目锁在项目目录内，同一项目不能同时运行两个实例；不同项目的锁互不相干。

## 模块间调用关系

```mermaid
sequenceDiagram
    participant C as MCP 客户端
    participant M as speed mcp
    participant H as speed http
    participant T as train operation
    participant A as target actor
    C->>M: tools/call train.submit
    M->>H: 构造并重放 HTTP 请求
    H->>T: 路由到 operation
    T->>A: mailbox 消息
    A-->>T: 接受、合并段 id 与事件游标
    T-->>H: JSON 应答
    H-->>M: HTTP 应答
    M-->>C: 工具结果
```

speed 的 mcp 模块把一次 MCP 调用重放为进程内 HTTP 调用，经过与直接 HTTP 调用相同的路由与中间件。`train` 的读 operation，即 `train.status`、`train.report`、`train.events` 与 `train.config`，直接读取持久化数据，不把读取投递给 target actor，也不访问 GitHub；写 operation 才向 target actor 投递消息，由 actor 串行推进状态。读操作中 `train.status`、`train.report` 与 `train.events` 使用只读事务，事务以 `BEGIN DEFERRED` 开启，不获取写锁：`train.status` 在已登记且有效的 target 调用时不进入 actor，在一个只读事务里读取持久化行，未登记、失效或没有基线的 target 仍在登记与恢复路径上访问 GitHub；`train.report` 直接读 SQLite，在一个只读事务里读取报告所需记录；`train.events` 直接读 SQLite，每页在只读事务里读取事件，并经 target actor 取得唤醒信号；`train.config` 读取配置与已登记 target。提交操作在 actor 接受后立即返回合并段 id 与事件游标；检查由 actor 异步启动。

会话事件经 MCP events 扩展交付（[ADR-mcp-push-events](../adr/adr-mcp-push-events.md)）：`train` 声明 `train.event` 事件类型，以 `train.status` 为 Guard，并把来源登记到可选的 `events.Registry`；speed mcp 在 `/mcp/train` 提供 `events/list` 与 `events/stream`，按 `target`、`segment_id` 与 `types` 过滤。订阅读取 SQLite 的 `events` 表，经 target actor 的广播唤醒通道在提交后唤醒；`train.events` 按位置回读，仍是完整事件的权威记录。订阅载荷超过 16 KiB 时只保留有界字段并标 `details_omitted: true`，完整内容用事件 id 从 `train.events` 读取。Guard 每 5 分钟重放 `train.status`，首次订阅经 Guard 自动注册新 target；target 失效时先送 `target_missing` 再以 `terminated` 结束。HTTP `GET /api/v1/trains/{target}/watch` 保留为非 MCP 的原始 SSE 入口，不再导出为 MCP 工具。

## 数据流

```mermaid
flowchart LR
    Actions["GitHub Actions"] --> Poller["轮询器"]
    Poller --> Actor["target actor"]
    Actor --> Store[("SQLite")]
    Actor --> Events["events 追加表"]
    Store --> API["HTTP operation"]
    Events --> API
    API -->|写请求| Actor
    Events --> Source["train.event 事件来源"]
    Source --> EventStream["speed mcp events/stream"]
    EventStream --> Client["MCP 客户端 / dashboard"]
    Events --> Watcher["HTTP train.watch watcher"]
    Watcher --> Client
    API --> Client
    Client --> Builder["会话：查询下一基点并构建合并段"]
    Builder --> Repo["项目 git 仓库"]
    Repo --> Remote["GitHub 合并段分支"]
    Actor --> GitHub["check request"]
    Poller --> GitHub["target 推送（actor 之外）"]
```

SQLite 是状态的唯一真相。轮询在 actor 之外访问 GitHub，按 required checks 与检查请求过滤 GitHub 的检查数据；actor 在写事务里重新检查合并段的状态，再写检查运行记录、状态与事件。事件提交后经 `train.event` 事件来源读取，由 speed mcp 的 `events/stream` 送到 MCP 客户端；HTTP `train.watch` watcher 把事件作为原始 SSE 帧送到非 MCP 客户端。订阅载荷按 16 KiB 裁剪，缺失或裁剪的事件由 `train.events` 按位置回读补齐。HTTP operation 中读操作直接读 SQLite 快照与事件，写操作只向 actor 投递消息，不直接修改状态。会话查询下一基点后构建合并段并推送；提交的远端 head 读取与 git 线性校验在 target actor 之外执行，actor 接收提交、创建 check request。落地是对 target 的唯一写操作：tick 先在 actor 的事务里认领并写 `land` 意图，再在 actor 之外推送 target，最后在 actor 的事务里记录推送结果。

## 跨切面设计

### 错误模型

对外的 operation 失败返回 speed 的 problem document，`type` 固定为 `urn:merge-train:` 加错误码，错误码集合为 `invalid-request`、`not-found`、`invalid-state`、`conflict`、`github-error`、`auth-error`、`rate-limited`、`branch-protected`、`config-error`、`dependency-unavailable`、`cursor-expired`、`timeout`。普通 MCP 工具调用方收到 `isError` 工具结果，文本按来源区分：重放目标返回非 2xx 时是目标应答体原文，train 的错误为 problem document；重放分派被拒或 tenant 名册读取失败时是 speed mcp 生成的 503 `about:blank` problem document；重放前拒绝与结果超过 `mcp.max-result-bytes` 时是纯文本错误。未知工具（包括旧的 `train.watch`）由 MCP SDK 返回 JSON-RPC/HTTP 协议错误，不是工具结果。MCP events 订阅的错误走 `/mcp/train` 的 JSON-RPC 与事件流：参数或 Guard 400 为 `-32602`，target 不存在或失效为 `-32024`，来源结束为 `terminated`（`-32023`），暂时读取失败为 `error` 帧并按 1 秒到 30 秒退避重读，排空写最终结果不写 `terminated`；单条事件超过 `mcp.max-event-bytes` 时跳过该事件并标记 `truncated`。HTTP `train.watch` 在流建立前失败返回 problem document，建立后的流不产生工具错误。内部错误标识不跨出 `train` 模块。

### 认证与授权边界

服务只监听回环地址（`127.0.0.1` 或 `::1`），不启用 authn 模块，`train` 的 operation 声明为公开。授权边界因此是网络边界：能从回环地址连接本机端口的调用方可以使用全部 operation。GitHub 的凭据只存在于服务进程及其环境变量中，调用方不接触凭据。引入远程访问需要同时引入 authn 模块并把 operation 改为受保护，两者缺一不可。

### 数据一致性与事务边界

SQLite 以 WAL 模式运行，多个 target actor 与项目级维护循环共同写入，SQLite 写锁把写事务串行化；连接使用 `busy_timeout=5000ms`，锁冲突按写失败重试策略在下一个 tick 或下一维护周期重试。合并段、下一基点与事件在同一个事务里提交。外部动作不可回滚，因此每次开 pull request、落地与清理都先在 `actions` 表写意图，执行后写结果；进程崩溃后，启动对账读取未完成的动作，向 GitHub 确认实际状态，再决定重试还是补记；未完成的落地由启动时执行的 tick 核实 target head 后补记、结束或重试。落地使用 `sha` 与 `force=false` 的 ref 更新，GitHub 拒绝非快进更新，这一步因此是 compare-and-swap。

### 并发模型

每个 target 一个 actor，持有该 target 的邮箱，所有状态变更串行进入。检查启动的容量由项目级资源仲裁者统一放行，target actor 不各自按 GitHub 快照决定启动。轮询在 actor 之外访问 GitHub；actor 在事务里重新检查状态，再写记录、状态与事件。项目级资源仲裁者串行放行检查启动，项目级维护循环分批清理过期历史，项目级 run 跟踪循环在 actor 之外查询未结束的检查运行、补记结果并取消作废后出现的 run；三者与各 target actor 共同访问同一 SQLite。读 operation 直接读取数据库，不把读取投递给 target actor；`train.status`、`train.report` 与 `train.events` 使用只读事务，事务以 `BEGIN DEFERRED` 开启，不获取写锁：`train.status` 在已登记且有效的 target 调用时不进入 actor，在一个只读事务里读取持久化行；`train.report` 在一个只读事务里读取报告所需记录；`train.events` 每页在只读事务里读取事件，并经 target actor 取得唤醒信号；`train.config` 读取配置与已登记 target。写 operation 才投递给 target actor，由 actor 串行执行；提交的远端读取与 git 线性校验在 actor 之外执行，接收由 target actor 在一个写事务里判定并写入。落地的认领与记录经 target actor 提交，`UpdateRef` 在 actor 之外执行，推送期间同一 target 的取消、暂停等操作不等待该网络请求。会话在 actor 之外构建合并段，使用自己的 worktree，不经过 actor 的写路径。多项目由多进程隔离，进程之间没有共享的可变状态。

### 失败与降级

GitHub 不可达或返回 5xx 时，当前 tick 不推进状态，按指数退避重试；已持久化的合并段保持原状态。触发 rate limit 时读取响应头的重置时间，等到窗口打开再请求。检查运行失败后，服务把合并段置为 `failed`，收集失败证据放进 `train.status`，等待调用方选择 `train.retry`、`train.accept` 或 `train.cancel`；服务不判断原因。失败合并段超过 `failure-timeout` 没有动作时，作废整段与后续合并段。选择 cancel 或超时作废时按 `ADR-no-bisection` 作废整个合并段，后续合并段一并作废，下一基点回退，会话基于新的下一基点重新提交。target 自身检查失败时直接进入断枝，暂停接收普通合并段与启动普通检查，urgent 合并段仍可提交并检查，已在检查的普通段继续落地但不直接关闭断枝；只有 target head 从断枝打开时前进且新 head 的 required checks 全部通过才退出断枝。会话构建合并段与提交的冲突由 `train.status` 与 409 应答驱动重试，服务不解决冲突。

### 可观测性

`events` 表是主要的观测流，记录接收、重试请求、检查运行开始与结束、失败、接受、作废、落地、暂停、恢复与断枝开关；事件经 `train.event` MCP events 订阅交付，载荷按 16 KiB 裁剪并标 `details_omitted`，`train.events` 提供按位置回读与完整内容，HTTP `train.watch` 保留为非 MCP SSE 入口。observe 继续为 dashboard、CLI 与不支持订阅的调用方提供拉取与长轮询。GET operation 提供 target 快照、队列、事件增量与报告；`train.report` 返回 CI 优化明细，随 MCP 工具导出。服务日志写入项目的 `.merge-train/logs/`。指标包含 gauge、counter 与 histogram：快照与 30 天报告指标由 observe 投影，接口耗时、长轮询等待、GitHub 请求与 tick 耗时写入进程内记录器；MCP events 订阅请求不在 operation 路由，不计入接口耗时直方图，Guard 重放的 `train.status` 按普通 `train.status` 请求计一个样本。启用 speed 的 observability 模块时，指标与追踪经 OpenTelemetry 输出，该模块缺席不影响火车运行。

### 性能与容量目标

轮询间隔默认 20 秒，可配置；接收合并段后，有容量就立即启动检查，不等轮询，这次调度只使用已记录的 target 状态与容量快照，不执行 tick 的读步骤，外部改动、分支变化或断枝在 tick 观察到之前可能让合并段先启动一次检查，断枝打开后已在检查的普通合并段仍继续检查与落地；检查运行完成到状态推进的延迟不超过一个轮询间隔加一次 GitHub 请求的往返。事件提交后经 actor 唤醒通道唤醒订阅来源，由 speed mcp 的 `events/stream` 送到本进程的订阅者；来源不设缓冲，慢订阅者由 speed 在 30 秒写出超时后结束，订阅载荷按 16 KiB 裁剪；HTTP `train.watch` 的每个 watcher 缓冲 64 帧；`train.events` 长轮询的等待上限为 30 秒。一个项目一个进程，进程的内存与文件句柄随 target 数和未落地合并段数线性增长。同一 target 的接收与落地记录经 actor 串行，网络推送可与接收并行，不同 target 之间并行。

### 安全边界

GitHub token 的最小权限是仓库内容写、pull request 写、checks 读、commit statuses 读、actions 读写、administration 读；commit statuses 读用于读取提交上的状态检查，administration 读用于读取分支保护与 ruleset 的 required checks，也用于自动发现 self-hosted runner。服务只在合并段落地后删除提交时登记的 `train/<target>/` 分支；作废的合并段分支由会话清理。服务只更新 `allowed-targets` 匹配且已注册的 target。服务对项目仓库只做读取与 ref 更新；构建合并段的会话使用项目仓库或 `.merge-train/worktrees/`，不切换用户当前的 checkout，不删除用户分支。落地是唯一的 target 写操作，且要求快进；服务总是尝试落地，目标分支受保护时 GitHub 拒绝更新，返回 `branch-protected`，由调用方处理权限。提交记录必填 `requested_by`，所有操作写入事件流供审计。

## 架构不变量

1. 项目内 SQLite 是合并火车状态的唯一真相。运行时不从 ledger 文件、旧 JSON 或单独的 GitHub 推导已持久化的状态。
2. target 只经快进更新写入，更新请求带 `force=false`。服务没有第二条写 target 的路径，断枝修复也走同一条路径。
3. 一个项目的运行文件只在 `.merge-train/` 内。全局目录不承载项目运行文件；项目根的 `.mcp.json` 与用户目录的 launchd plist/systemd unit 是集成配置，不属于运行数据。项目根搬迁后需重新运行 `setup` 生成新 `slug` 的托管配置并移除旧项，旧文件不会自动随目录移动。
4. 同一项目同时只有一个服务实例，实例由 `.merge-train/daemon.lock` 的文件锁判定。
5. 服务不构建合并段、不做 rebase、不做 cherry-pick；合并段由会话构建，服务只校验线性关系。
6. 普通提交的线性校验只有三项：合并段分支的远端 head 等于提交的 head；base 等于下一基点；head 是 base 的线性后代且路径上没有 merge commit。接收还要求 target 匹配 `allowed-targets`、分支存在且以 `train/<target>/` 开头、同一分支跨 target 没有未落地合并段、未达到容量（urgent 按作废后剩余段数计算）、target 未暂停（普通段另要求未断枝）。urgent 提交的 base 是 target head 或某个未落地合并段的 head。
7. 普通 MCP 工具与 HTTP operation 同源；事件订阅以 `train.status` 为 Guard 读取同一 `events` 表，HTTP `train.watch` 与 `train.events` 访问同一事件记录；没有第二套状态读取路径或写入路径。
8. 失败合并段不做二分；调用方选择 cancel 时，整段作废，后续合并段一并作废，下一基点回退。
9. 服务只监听回环地址（`127.0.0.1` 或 `::1`）。远程访问必须同时引入认证模块并取消 operation 的公开声明。

## 实现状态

| 模块 | 状态 |
|---|---|
| [host](modules/design-host.md) | 已实现 |
| [github](modules/design-github.md) | 已实现 |
| [observe](modules/design-observe.md) | 已实现 |
| [testing](modules/design-testing.md) | 已实现 |
| [train](modules/design-train.md) | 已实现 |
