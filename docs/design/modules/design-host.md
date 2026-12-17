# host 模块

`host` 是 `cmd/merge-train` 与 `internal/host` 的实现，也是进程里唯一同时认识 speed、`train` 与 `observe` 的地方。它从项目目录取得配置与运行文件，取得单例锁，装配 speed 的配置、日志、SQLite、HTTP、MCP 与运维模块，再把 `train` 与 `observe` 挂上去；进程收到停止信号后，它按入口先停的顺序排空并释放资源。心智模型是：宿主不推进[合并火车](../../glossary.md)，它保证一个项目只有一个进程、一个数据库、一个回环地址，然后让 `train` 自己跑。

阅读顺序：核心概念与职责给出边界；外部接口契约是命令行、配置、目录与托管文件的约定；启动与停机序列、进程生命周期给出进程的全貌；核心数据结构与核心算法是实现的依据；错误语义与并发边界用于最后自检。走查给出从 `setup` 到第一次 `serve`、再到停机的状态变化。

## 核心概念

模块围绕启动前置组织。speed 的模块在装配时一次性读取配置、建立连接并打开监听，装配开始之后不再接受新的结构；因此进程在发起装配之前必须已经知道项目根、配置快照与运行目录，并且已经持有该项目的单例锁。这四项前置不成立时，进程不进入装配。数据库结构可能随二进制变化，SQLite 的迁移又不可回滚，所以宿主在迁移之前先按迁移集指纹备份数据库；备份失败同样中止启动。

一个[项目](../../glossary.md)对应一个进程和一个运行目录。项目根由 `--project` 指定，缺省取当前工作目录所在的 git 工作树顶；运行目录固定为 `<项目根>/.merge-train/`，数据库、锁、日志、备份、临时文件与运行记录都在其中。宿主在读取配置之前把工作目录切到项目根，配置里的相对路径因此相对项目根解析，项目目录整体搬迁后仍然有效。全局配置只保存 `setup` 生成项目配置时使用的默认值，不含任何项目运行文件。

## 职责

- 解析命令行：speed 命令树提供根分组节点与 `serve`、`setup`、`migrate`、`version` 这些 Client 动词及帮助与补全，宿主在 ClientAction 内读取 `--project`、`--config`，把项目根解析为绝对路径并切换工作目录；`version` 不要求项目。结果：后续步骤拿到确定的项目根与配置路径（REQ-operations-001）。
- 建立运行目录与单例锁：创建 `.merge-train/` 下的日志、备份、临时与 worktree 目录，取得 `daemon.lock` 的排他文件锁。结果：同一项目同时只有一个 `serve`、`migrate` 或 `setup` 在运行（REQ-operations-002、REQ-operations-003）。
- 生成或校验项目配置：`setup` 在配置缺失时按模板生成，从项目根的 `origin` remote 推导 `github.owner` 与 `github.repo`，无法推导时使用占位值 `example` 与 `project`，分配回环端口，写运行目录的 `.gitignore`；配置存在时校验并保留，不从 remote 推导，`--force` 整份重写并按同一规则推导这两项，其余开关只改对应键。
- 校验宿主约束：监听地址只允许回环，端口非零，HTTP 排空时限大于 `train.events` 的 30 秒长轮询上限并覆盖 speed 对 `train.event` 订阅的 5 秒排空时限（缺省模板 `40s`），监听写出时限为 `0s`（同时服务 HTTP `train.watch` 与 MCP `events/stream`），`mcp.max-result-bytes` 不小于 1 MiB 且 `mcp.max-event-bytes` 不小于 256 KiB，固定端点与 MCP 服务器存在且前缀覆盖必需路由，MCP 路径落在其端点前缀内，端点引用存在，`github.owner` 与 `github.repo` 必填，数据库定位符必须指向运行目录内的 `state.db`，日志文件落在运行目录内，托管类型受支持。结果：不满足时在装配之前失败，不打开端口（REQ-operations-006）。写出时限为 `0s` 是 HTTP `train.watch` 与 MCP `events/stream` 长连接的前提。
- 装配并驱动模块：`serve` 纳入 config、log、db.sqlite、http、ops、mcp、observability、observe 与 train，创建进程内指标记录器并交给 train 与 observe，train 构造 github 客户端时传入记录接口，驱动到 `Serve`；`migrate` 与 `setup` 纳入 log、db.sqlite，静态纳入 train，驱动到 `Migrate`。
- 备份与迁移：按迁移集指纹决定是否在迁移前备份 `state.db`，保留有限份数；迁移由 speed 的 db 模块执行，宿主决定备份时机、迁移命令与失败后的报告（REQ-operations-003、REQ-operations-007）。
- 固定日志目录与轮转参数：`setup` 生成 file 输出，默认 100 MB、10 份、30 天；`serve` 校验每个文件输出落在 `.merge-train/logs/` 内。写入与轮转由 speed log 的执行链完成。
- 生成 MCP 注册：在 `<项目根>/.mcp.json` 写入或更新 `mcpServers.<client-name>`，保留文件里的其他内容（REQ-operations-004）。
- 生成托管配置：按 `--daemon` 写出 launchd plist 或 systemd user unit，打印加载命令，不调用 `launchctl` 或 `systemctl`。
- 维护运行记录：`serve` 到达 `Serve` 后写 `.merge-train/runtime.json`，驱动返回后删除；健康端点由 ops 模块提供，宿主固定其端点与监听地址。
- 有序停机：先关闭 HTTP 监听并等在途请求排空，再停止 observe 与 train，最后关闭数据库并刷新日志缓冲；删除运行记录与释放锁在驱动返回之后。

### 非职责

- 合并段队列、检查调度、失败动作、落地与断枝。这些由 `train` 负责；宿主只启动它，不读它的表，也不替它决定状态。
- GitHub REST、检查运行、runner 发现与失败 job 重跑。这些由 `github` 模块负责。
- 只读观测面、dashboard 数据、指标与日志投影。这些由 `observe` 模块负责；宿主只把它装配进 `serve`。
- 观测数据模型、事件内容与报告结构。这些由 `observe` 模块负责。
- CI 的执行、required checks 的声明与分支保护。这些由项目 CI 与 GitHub 负责。
- speed 各模块的内部：HTTP 路由与中间件、MCP 协议、SQLite 驱动与迁移执行、日志链与轮转。
- 构建合并段、rebase 工作分支与创建清理 worktree。这些由会话完成（[ADR-rebase-in-session](../../adr/adr-rebase-in-session.md)）。
- GitHub 凭据的读取、校验与存储。`train` 从进程环境变量 `MERGE_TRAIN_GITHUB_TOKEN` 读取，宿主不读取、不记录，也不写进配置（REQ-operations-009）。
- 配置热更新。配置是启动快照，修改后重启进程才生效；运行期参数不在本模块的设计范围内。
- 跨机器的项目搬迁、滚动升级与多副本编排。项目根在本机搬迁后，`.mcp.json` 与用户目录里的 launchd plist/systemd unit 不会随目录移动；重新运行 `setup` 生成新 `slug` 的托管配置，并按打印的卸载方式移除旧项；宿主不扫描全局目录猜测旧项目。

## 术语表

| 术语 | 英文 | 适用范围 | 定义 |
|---|---|---|---|
| 运行目录 | runtime directory | host 模块与项目目录布局 | `<项目根>/.merge-train/`，保存该项目的配置、数据库、锁、日志、备份、临时文件与运行记录。 |
| 托管配置 | managed configuration | host 模块 | 由 `setup` 生成、交给 launchd 或 systemd 拉起 `serve` 的文件。 |

## 外部接口契约

### 命令行

命令行由 speed 的 `pkg/config` 命令树提供。根节点是非 Client 的分组节点，不带 `Do`，单独运行或给出 `-h`、`--help` 时打印帮助；`serve`、`setup`、`migrate`、`version` 是根节点下的 Client 动词，`help` 与 `completion` 由命令树生成。帮助与补全在 ClientAction 之前处理，以 `0` 退出，写标准输出，不解析项目根，也不创建运行目录。

每个 Client 动词声明自己的宿主参数：`serve`、`setup`、`migrate`、`version` 都接受 `--project` 与 `--config`，`version` 接受并忽略这两个参数；`setup` 另接受 `--port`、`--daemon`、`--mcp`、`--client-name` 与 `--force`。`--project` 与 `--config` 可写在动词之前或之后，两个位置由所选动词的同一组参数解析，重复给出时后出现的值生效。动词声明的 `--config FILE` 是项目配置路径，按宿主路径语义相对项目根解析，不是 speed 的配置定位符。根命令与各动词都是 Client，命令树中没有加载主配置源的命令，speed 不在根命令声明保留的 `--config LOCATOR`，根帮助也不列出 `--config`；根命令单独给出 `--config` 时按未知键拒绝，写在动词前的 `--config` 由所选动词按自己的 `--config FILE` 解析。

宿主在 ClientAction 内解码本动词的参数，解析项目根与配置路径，切换工作目录，创建运行目录并取得单例锁；`setup` 在读取项目配置之前先读取全局配置并生成或校验项目配置。随后宿主以转义后的 `file:///` URI 调用 speed 的 `config.Load` 读取项目配置并校验宿主约束，计算迁移集指纹，按需在迁移前备份 `state.db`，把取得的配置读取器 `Supply` 给注册表，按配置选择 Participants 并 `Drive`。锁、备份、目录切换、配置路径与驱动的所有权在宿主；speed 提供命令树、参数解析、帮助与补全。`version` 不进入项目解析与装配，打印 `merge-train <Version>`。

未知命令、未知 `help` 主题、`help` 的多余参数以及带 `--help`/`-h` 的未知命令由宿主在调用命令树之前作为用法错误拒绝；未知参数、缺少参数值、类型不匹配与多余的位置参数由命令树作为用法错误拒绝；宿主在 ClientAction 内校验 `--port`、`--mcp`、`--daemon`、`--client-name` 与 `--force` 的取值。用法错误写标准错误并以 `2` 退出，不带错误标识；宿主编排返回的错误按错误与失败语义表映射标识与退出码。错误不写标准输出；正常输出与帮助写标准输出，不写标准错误。

| 命令 | 参数 | 行为 |
|---|---|---|
| 根命令（无动词） | `--project` | 打印根帮助并退出；根节点是分组节点，不执行动作，不解析项目根。 |
| `serve` | `--project`、`--config` | 前台运行常驻进程，直到收到 `SIGTERM` 或 `SIGINT`。 |
| `setup` | `--project`、`--config`、`--port`、`--daemon`、`--mcp`、`--client-name`、`--force` | 初始化或校验运行目录，生成项目配置与 MCP 注册，按需生成托管配置，施加迁移。 |
| `migrate` | `--project`、`--config` | 取得锁，按需备份，施加待执行迁移，退出。不打开 HTTP 监听。 |
| `version` | `--project`、`--config`（接受并忽略） | 打印程序名与版本号，退出；不解析项目根，不创建运行目录。 |
| `help [command]` | 可选命令名 | 打印根命令或指定命令的用法；`-h` 与 `--help` 可用于根命令与每个子命令。 |
| `completion SHELL` | `bash`、`zsh`、`fish` 或 `powershell` | 打印对应的 shell 补全脚本。 |

| 参数 | 缺省 | 含义 |
|---|---|---|
| `--project DIR` | 当前工作目录所在的 git 工作树顶 | 项目根。可写在动词之前或之后；路径先解析为绝对路径，再切换工作目录。 |
| `--config FILE` | `<项目根>/.merge-train/config.yaml` | 项目配置路径。可写在动词之前或之后；相对路径相对项目根解析。每个动词自己的 `--config FILE` 是权威路径参数。 |
| `--port N` | 已有配置的监听端口，否则从全局配置的端口区间分配 | `setup` 使用的回环端口，取值 1～65535。低于 1024 的端口通常需要特权，宿主不自行提权，实际可用端口通常从 1024 起。 |
| `--daemon KIND` | 已有配置的 `host.daemon`，新建配置时取全局配置的 `host.daemon` | `none`、`auto`、`launchd` 或 `systemd`。`auto` 在 macOS 选 launchd，在 Linux 选 systemd，其他系统退回 `none`。 |
| `--mcp BOOL` | `true` | 是否写入或更新 `.mcp.json`。 |
| `--client-name NAME` | 已有配置的 `host.mcp-client-name`，新建配置时取全局配置的 `host.mcp-client-name` | `.mcp.json` 中本服务的键名。 |
| `--force` | 关闭 | 按模板重新生成项目配置并覆盖已有值，从项目根的 `origin` remote 重新推导 `github.owner` 与 `github.repo`；`.mcp.json` 始终按合并规则更新，不需要这个开关。 |

宿主参数接受 `--flag VALUE` 与 `--flag=VALUE` 两种写法，重复给出时最后一个值生效。对已有项目配置，`--port`、`--daemon` 与 `--client-name` 只更新对应的键，`github.owner` 与 `github.repo` 不被推导或改写；`--force` 才按模板整份重写并重新推导这两项。

退出码：`0` 表示成功；`1` 表示启动或运行失败；`2` 表示参数、配置或 `setup` 的输入不合法；`130` 表示第二次收到停止信号后立即退出。命令行用法错误不带错误标识；其余宿主编排错误带错误与失败语义表中的标识。

### 配置

配置分两层。全局配置只由 `setup` 读取，提供生成项目配置时的默认值；`serve` 与 `migrate` 只从项目配置读取运行配置。宿主在装配前解析项目配置路径，以 `file:` 定位符调用 speed 的 `config.Load`。全局配置不含项目运行文件，也不在运行期重新读取。

| 层 | 路径 | 读取者 | 内容 |
|---|---|---|---|
| 全局配置 | `$MERGE_TRAIN_GLOBAL_CONFIG`，否则 `$XDG_CONFIG_HOME/merge-train/config.yaml`，否则 `~/.config/merge-train/config.yaml` | `setup` | 端口区间、备份份数、托管方式、MCP 键名与托管标签前缀的默认值。文件缺失时使用内置默认值。 |
| 项目配置 | `--config`，否则 `$MERGE_TRAIN_CONFIG`，否则 `<项目根>/.merge-train/config.yaml` | `setup`、`serve`、`migrate` | 本项目的宿主、日志、HTTP、ops、MCP、数据库、GitHub、observe 与 train 配置。 |

配置值的优先级从低到高为：内置默认值、`setup` 从全局配置抄入项目配置的值、项目配置。运行期只读项目配置。`--config FILE` 与 `MERGE_TRAIN_CONFIG` 只选择项目配置文件路径，`MERGE_TRAIN_GLOBAL_CONFIG` 只供 `setup` 选择全局配置路径，都不是运行期的键值覆盖；修改全局配置不会改变已经生成的项目配置。

全局配置键：

| 键 | 缺省 | 含义 |
|---|---|---|
| `host.port-range` | `41000-41999` | `setup` 分配端口时尝试的闭区间。 |
| `host.backup-keep` | `5` | 备份保留份数。 |
| `host.daemon` | `none` | `setup` 未给 `--daemon` 时的托管方式。 |
| `host.mcp-client-name` | `merge-train` | `setup` 未给 `--client-name` 时的 MCP 键名。 |
| `host.daemon-label-prefix` | `com.merge-train` | launchd 标签的前缀。 |

项目配置的固定键名由宿主校验，取值按对应模块的规则判定：

| 键 | 缺省或要求 | 含义 |
|---|---|---|
| `host.backup-keep` | `5`，至少为 1 | 备份保留份数。 |
| `host.daemon` | `none` | 已生成的托管方式，供再次运行 `setup` 时沿用。 |
| `host.mcp-client-name` | `merge-train` | `.mcp.json` 中本服务的键名。 |
| `http.listeners.loopback.address` | 必填，`127.0.0.1:<port>` 或 `[::1]:<port>` | 服务唯一的监听地址。端口为 0 或不落在回环地址上都是配置错误。 |
| `http.listeners.loopback.drain-timeout` | 必填，大于 `30s` | HTTP 排空时限。`train.events` 的长轮询上限是 30 秒，speed 对 `train.event` 订阅的排空时限是 5 秒，排空时限必须更长，缺省模板写 `40s`。 |
| `http.listeners.loopback.write-timeout` | 必填，`0s` | 应答写出时限，duration 必须带单位。HTTP `train.watch` 与 MCP `events/stream` 的事件流长于默认 30 秒，必须不设上限。 |
| `mcp.max-result-bytes` | `1048576`，至少 `1048576` | 普通工具成功应答与任一工具缓冲错误应答体的上限；下限保证 `train.events` 的 512 KiB 页预算可用；不适用于 MCP `events/stream` 订阅。 |
| `mcp.max-event-bytes` | `1048576`，至少 `262144` | 订阅单条事件载荷的上限；默认 1 MiB，保留 256 KiB 的更严格下限；超过时 speed mcp 跳过该事件并标记 `truncated`；来源另按 16 KiB 软上限裁剪。 |
| `http.endpoints.api` | 必须存在，监听 `loopback` | 承载 `/api` 与 `/mcp` 的端点。 |
| `http.endpoints.ops` | 必须存在，监听 `loopback` | 承载 `/health`、`/ready` 与 `/openapi.json` 的端点。 |
| `ops.endpoint` | `ops` | 运维模块挂探针的端点名。 |
| `mcp.servers.train.endpoint` | `api` | MCP 服务器所在的端点。 |
| `mcp.servers.train.path` | `/mcp/train` | MCP 服务器的路由路径。 |
| `db.sqlite.dsn` | 必填，解析后等于 `<运行目录>/state.db` | SQLite 连接定位符。备份与恢复固定针对 `state.db`，其他路径视为配置错误。 |
| `log.*` | 文件输出落在 `.merge-train/logs/` 内 | speed log 的级别、目的地、格式与轮转参数。 |
| `github.owner` | 必填，模板占位值 `example` | GitHub 仓库所有者；`setup` 生成或 `--force` 重写配置时从 `origin` remote 推导；train 构造 github 客户端时读取。 |
| `github.repo` | 必填，模板占位值 `project` | GitHub 仓库名；`setup` 生成或 `--force` 重写配置时从 `origin` remote 推导；train 构造 github 客户端时读取。 |
| `github.base-url` | `https://api.github.com` | GitHub REST 根地址；train 读取并构造客户端。生产保持默认，sandbox 端到端测试指向 fake。 |
| `observability.*` | 由 speed observability 判定 | OpenTelemetry 导出配置；缺省时模块不导出，指标端点仍由 observe 提供。 |
| `observe.*` | 由 observe 模块判定 | `train-endpoint`、`page-size`、`report-window`、`metrics` 与 `metrics-timeout`；键与校验规则见 [observe 模块](design-observe.md) 的配置一节。 |
| `train.*` | 由 train 模块判定 | `default-target`、`allowed-targets`、容量、轮询与失败超时等（REQ-targets-001、REQ-targets-002）。 |

`setup` 生成的项目配置模板：

```yaml
host:
  backup-keep: 5
  daemon: none
  mcp-client-name: merge-train
log:
  level: info
  outputs:
    - to: file
      format: json
      path: .merge-train/logs/daemon.log
      max-size-mb: 100
      max-files: 10
      max-age-days: 30
http:
  listeners:
    loopback:
      address: 127.0.0.1:41731
      drain-timeout: 40s
      write-timeout: 0s
  endpoints:
    api:
      listener: loopback
      prefixes: ["/api", "/mcp"]
      max-body-bytes: 1048576
    ops:
      listener: loopback
      prefixes: ["/health", "/ready", "/openapi.json"]
ops:
  endpoint: ops
mcp:
  max-result-bytes: 1048576
  max-event-bytes: 1048576
  servers:
    train:
      endpoint: api
      path: /mcp/train
db.sqlite:
  dsn: "file:.merge-train/state.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
github:
  owner: example
  repo: project
  base-url: https://api.github.com
observe:
  train-endpoint: api
  page-size: 200
  report-window: 24h
  metrics: true
  metrics-timeout: 2s
train:
  default-target: main
  allowed-targets: [main]
  train-capacity: 8
  poll-interval: 20s
  failure-timeout: 30m
```

项目配置模板中的 `github.owner: example` 与 `github.repo: project` 是占位值，`github.base-url` 保持 `https://api.github.com`。`setup` 生成缺失的项目配置或以 `--force` 重写项目配置时，从项目根的 `origin` remote URL 推导 `github.owner` 与 `github.repo`；推导只读取本地 git 配置，不访问网络，不调用 `gh`，也不依赖当前工作目录。只使用名为 `origin` 的 remote；该 remote 缺失、读取失败或没有 URL 时，视为没有可用的 remote。识别成功时，把 URL 路径中的仓库所有者与仓库名写入这两个键，URL 中的用户名、凭据或 token 不写入配置或日志。主机名 `github.com` 按大小写不敏感比较，支持以下 URL 形式，方括号部分可选：

- `https://[userinfo@]github.com/<owner>/<repo>[.git]` 与 `http://[userinfo@]github.com/<owner>/<repo>[.git]`，路径首尾斜杠规范化；
- `ssh://[user@]github.com[:port]/<owner>/<repo>[.git]` 与 `git://github.com/<owner>/<repo>[.git]`；
- SCP 风格的 `[user@]github.com:<owner>/<repo>[.git]`，典型形式为 `git@github.com:<owner>/<repo>.git`。

去掉可选的 `.git` 后缀并规范化路径后，路径必须恰好包含两段非空部分：第一段为 `github.owner`，第二段为 `github.repo`。空段、`.`、`..`、多余路径段、含空白的值、不能安全写成配置标量的值、带查询串或片段的 URL、非 `github.com` 主机与无法解析的 URL 都视为无法推导。无法推导时，`github.owner` 与 `github.repo` 使用模板占位值 `example` 与 `project`，`setup` 仍以退出码 `0` 成功，不产生错误标识，也不新增标准输出或标准错误。推导对 YAML 与 JSON 项目配置都生效，写入值按对应格式安全编码，不改变其他配置项。

已有项目配置且未给 `--force` 时，`setup` 不从 `origin` 推导，也不改写 `github.owner` 与 `github.repo`，其值保持不变；没有键需要更新时配置文件保持原字节，给出 `--port`、`--daemon` 或 `--client-name` 时只更新对应键，其他键与注释保留。`--force` 按模板整份重写，端口、`host.daemon` 与 `host.mcp-client-name` 按现有优先级取值，`github.owner` 与 `github.repo` 使用本次推导结果或模板占位值。

项目配置里的相对路径都以项目根为基准。数据库定位符解析后的文件必须在运行目录内；日志的文件输出必须在 `.merge-train/logs/` 内。两个约束把运行文件留在项目内。

### 项目目录布局

```text
<项目根>/
├── .git/
├── .mcp.json
└── .merge-train/
    ├── .gitignore
    ├── config.yaml
    ├── daemon.lock
    ├── runtime.json
    ├── schema.fingerprint
    ├── state.db
    ├── state.db-wal
    ├── state.db-shm
    ├── backups/
    ├── logs/
    │   ├── daemon.log
    │   ├── daemon.out.log
    │   └── daemon.err.log
    ├── tmp/
    └── worktrees/
```

`.merge-train/.gitignore` 的内容为 `*` 与 `!.gitignore`，运行目录里的文件不进入版本库。`.mcp.json` 位于项目根，是否提交由项目决定；它包含本机分配的端口，提交后其他工作副本会指向同一个端口。`.mcp.json` 是 MCP 客户端的注册文件，不是服务的运行文件；服务的运行文件全部在 `.merge-train/` 内。

### `.mcp.json` 片段

`setup` 写入的条目：

```json
{
  "mcpServers": {
    "merge-train": {
      "type": "http",
      "url": "http://127.0.0.1:41731/mcp/train"
    }
  }
}
```

宿主持有 `mcpServers.<client-name>` 这一个键，文件里的其他顶层键与其他服务器条目不改动。文件不存在时创建；文件不是合法 JSON，或 `mcpServers` 不是对象时，`setup` 以 `mcp-config-invalid` 失败，原文件保持不变。写入采用同目录临时文件加原子重命名，重写后为两空格缩进并以换行结尾。

### 托管配置

`setup` 只写文件，不执行 `launchctl` 或 `systemctl`，写完打印加载命令。

| 托管方式 | 文件 | 关键字段 |
|---|---|---|
| launchd | `~/Library/LaunchAgents/<label>.plist` | `Label`、`ProgramArguments`、`WorkingDirectory`、`RunAtLoad`、`KeepAlive`、`ThrottleInterval`、`StandardOutPath`、`StandardErrorPath`。 |
| systemd | `~/.config/systemd/user/<unit>.service` | `ExecStart`、`WorkingDirectory`、`Restart`、`RestartSec`、`RestartPreventExitStatus`、`LimitCORE`、`StandardOutput`、`StandardError`、`Environment`、`EnvironmentFile`、`WantedBy=default.target`。 |

`<label>` 为 `<daemon-label-prefix>.<slug>`，`<unit>` 为 `<slug>.service`。`slug` 取项目根目录名的小写形式，非字母数字替换为 `-`，再追加项目根绝对路径 SHA-256 的前 8 位十六进制。参数固定为 `<二进制绝对路径> --project <项目根> --config <项目配置> serve`。launchd 的 `KeepAlive` 使用 `SuccessfulExit=false`，不区分非零退出码；systemd 的 `Restart` 使用 `on-failure`；两者在正常停机时都不重启。systemd unit 写入 `RestartPreventExitStatus=2`、`Environment=GOTRACEBACK=crash` 与 `LimitCORE=0`：`RestartPreventExitStatus=2` 使退出码 2 不重新拉起，`serve` 以 2 退出的错误范围与修好原因后的启动命令见错误与失败语义一节；Go 进程因未恢复的 panic 退出时退出码也是 2，设置 `GOTRACEBACK=crash` 后 panic 以 `SIGABRT` 终止，因此仍按 `Restart=on-failure` 重启，代价是 panic 时打印全部协程的栈，反复崩溃时 `daemon.err.log` 增长更快，该文件不轮转；`LimitCORE=0` 避免崩溃时写出 core 文件。`github.env` 中若设置 `GOTRACEBACK`，按 systemd 的规则会覆盖 unit 中的值，宿主不处理这种覆盖。标准输出与标准错误追加到 `.merge-train/logs/daemon.out.log` 与 `daemon.err.log`。

systemd user unit 的 `[Service]` 段写入可选的 `EnvironmentFile=-<用户主目录>/.config/merge-train/github.env` 配置行，路径取用户主目录，与 unit 目标路径使用同一主目录来源，并按 systemd `EnvironmentFile=` 的原始路径语义渲染：写入未引用的绝对路径，仅把 `%` 双写为 `%%`，空格、引号、反斜杠与 `$` 保持字面值，不套用 `ExecStart=` 的引号或反向转义，也不把 `$` 双写为 `$$`。`-` 前缀表示文件缺失时 systemd 忽略该行且不报警；操作者在该文件中写 `MERGE_TRAIN_GITHUB_TOKEN=...`，文件权限应为 `0600`。宿主不创建 `~/.config/merge-train/` 目录或 `github.env` 文件，不读取其内容，不检查权限，也不把 token 写入配置、unit 或日志。文件缺失不影响 `setup` 成功；`serve` 仍从 systemd user manager 的环境读取 `MERGE_TRAIN_GITHUB_TOKEN`。

### 健康端点

| 端点 | 成功应答 | 失败应答 |
|---|---|---|
| `GET /health` | `200`，`{"status":"ok"}` | 无；不读任何状态。 |
| `GET /ready` | `200`，各端点与数据库均可服务 | `503`，逐项列出失败的端点或数据库。 |
| `GET /openapi.json` | `200`，合并 train 与 observe 的 OpenAPI 3.1 fragment 以及共享 `Problem` schema 后的 API 文档 | 无。 |

三条路由挂在 `ops` 端点，只经回环监听可达。`/ready` 报告进程层可服务，不判断 `train` 是否推进、GitHub 是否可达，也不读业务状态。

## 依赖

| 依赖 | 用途 | 约束 |
|---|---|---|
| speed `core` | 模块注册、驱动阶段、资源查询 | 宿主是唯一声明命令树并发起驱动的地方。 |
| speed `config` | 命令树、参数解析、帮助与补全，以及项目配置的解析、层叠与读取接口 | 命令树承载根分组与 Client 动词；项目配置是唯一主配置源，宿主用 `config.Load` 读取并驱动，不自建命令行或配置解析。 |
| speed `log` | 结构化日志、轮转与刷新 | 文件输出固定在 `.merge-train/logs/`。 |
| speed `db` 与 `db.sqlite` | 连接、迁移、事务、SQLite 驱动 | 宿主只决定迁移时机与备份，不执行 SQL。 |
| speed `http` | 监听、路由、中间件与排空 | 监听地址由配置给定，宿主校验回环。 |
| speed `ops` | `/health`、`/ready` 与合并文档 | 端点名由宿主配置。 |
| speed `mcp` | 把普通 operation 导出为 MCP 工具，并提供 MCP events 扩展的 `events/list` 与 `events/stream` | MCP 服务器固定为 `train`；事件类型 `train.event` 与来源由 `train` 声明和登记；HTTP `train.watch` 不是 MCP 工具。 |
| speed `observability` | OpenTelemetry 指标与追踪 | 可选；启用时 observe 从注册表取 MeterProvider，缺席不影响火车与指标端点。 |
| 进程内指标记录器 | 保存 operation、长轮询等待、GitHub 请求与 tick 的直方图 | 宿主创建并交给 train 与 observe，train 传给 github；不持久化，重启归零。 |
| `internal/train` | 合并火车 | 宿主只装配与启动，不读它的表，也不替它推进。 |
| `internal/observe` | 只读观测面、dashboard 数据、指标与日志投影 | 宿主只装配与启动；observe 只读 train。 |
| git 命令行 | 解析项目根的工作树顶 | 项目根必须在 git 工作树内。 |
| 操作系统文件锁 | `daemon.lock` 的排他锁 | 只用于本机文件系统；项目目录放在网络文件系统上时锁不可靠。 |
| SQLite 备份接口 | 迁移前备份 `state.db` | 备份必须包含 WAL 中已提交的内容，不能只复制主文件。 |

依赖方向：宿主是进程入口，import speed 模块、`train` 与 `observe`；`train`、`observe` 与 speed 模块都不 import 宿主。speed 模块不认识 `train` 的业务类型，`train` 也不认识宿主的命令行、锁与托管配置。GitHub 凭据只存在于 `train` 读取的进程环境中，宿主不接触（REQ-operations-009）。

## UML 图

### 启动与停机序列

```mermaid
sequenceDiagram
    participant O as 操作者或 launchd
    participant H as 宿主 main
    participant C as 配置源
    participant L as daemon.lock
    participant B as 备份
    participant R as speed 注册表
    participant W as HTTP 入口
    participant T as train
    participant E as observe
    participant D as SQLite
    participant G as 日志模块
    O->>H: merge-train --project P serve
    H->>H: 解析项目根，切换工作目录
    H->>L: flock 排他，非阻塞
    L-->>H: 取得锁
    H->>C: 读取项目配置
    C-->>H: 配置快照
    H->>B: 比较迁移集指纹
    B->>D: 备份 state.db
    B-->>H: 备份路径
    H->>R: 驱动到 Serve
    R->>D: 应用待执行迁移
    R->>T: 构造、初始化、启动
    R->>E: 构造、初始化、启动
    R->>W: 打开回环监听
    R-->>H: 到达 Serve
    H->>H: 写 runtime.json
    Note over H,W: 进程运行，train 推进，observe 只读
    O->>H: SIGTERM
    H->>R: 取消上下文
    R->>W: Stop 关闭监听并排空
    R->>E: Stop
    R->>T: Stop
    R->>D: Close
    R->>G: Close 刷新日志
    H->>H: 删除 runtime.json，释放锁
```

锁在读取配置之前取得，在全部 `Close` 返回之后释放。备份发生在迁移之前、监听打开之前。HTTP 入口的 `Stop` 先关闭监听并等排空结束，之后 observe 与 train 才收到 `Stop`，observe 先于 train；这不依赖模块的构造顺序，由 speed 的停机顺序保证。`runtime.json` 在 `Serve` 到达后出现，在驱动返回后删除，崩溃时残留的文件不参与判定。

### 进程生命周期

```mermaid
stateDiagram-v2
    state "解析命令行" as Parse
    state "初始化" as Init
    state "备份" as Backup
    state "装配" as Assemble
    state "运行中" as Running
    state "排空中" as Draining
    state "关闭中" as Closing
    state "启动失败" as Failed

    [*] --> Parse
    Parse --> [*]: version
    Parse --> Failed: 项目根无效或参数错误
    Parse --> Init: setup / serve / migrate
    Init --> Failed: 配置无效或锁冲突
    Init --> Backup: 取得锁并读取配置
    Backup --> Failed: 备份失败
    Backup --> Assemble
    Assemble --> Failed: 迁移失败、端口占用或模块启动失败
    Assemble --> Running: serve 到达 Serve
    Assemble --> Closing: setup / migrate 到达 Migrate
    Running --> Draining: SIGTERM 或 SIGINT
    Draining --> Closing: 排空结束
    Closing --> [*]
    Failed --> [*]
```

`setup` 与 `migrate` 在到达 `Migrate` 后直接进入关闭，不打开监听。`serve` 只有在全部 `Start` 完成、HTTP 开始接受请求之后才进入运行中；此前的失败都不留下运行记录。第二次停止信号从任一状态直接退出，退出码为 130，文件锁由内核释放。

## 核心数据结构

宿主自己持有的结构只有三类：宿主配置、运行路径与两份运行文件。模块配置由 speed 各模块自行声明与解码，宿主只读取需要校验的固定键。

```go
type hostConfig struct {
    BackupKeep    int    `config:"backup-keep"`
    Daemon        string `config:"daemon"`
    MCPClientName string `config:"mcp-client-name"`
}

type runtimePaths struct {
    Root       string // 项目根
    Dir        string // <Root>/.merge-train
    Config     string // 项目配置
    Database   string // <Dir>/state.db
    Lock       string // <Dir>/daemon.lock
    Runtime    string // <Dir>/runtime.json
    Fingerprint string // <Dir>/schema.fingerprint
    Logs       string // <Dir>/logs
    Backups    string // <Dir>/backups
    Tmp        string // <Dir>/tmp
    Worktrees  string // <Dir>/worktrees
    MCP        string // <Root>/.mcp.json
}
```

`daemon.lock` 的内容是锁持有者的记录，供启动失败的实例报告占用者。锁本身以 `flock` 为准，记录只作诊断。取得锁后保持同一个 inode，在原文件描述符上 `ftruncate` 并原地写入记录，绝不对 `daemon.lock` 做重命名；否则替换 inode 会使已持有的锁失效：

```json
{
  "pid": 4242,
  "project": "/work/demo",
  "started_at": "2026-12-14T10:00:00Z",
  "version": "0.1.0",
  "address": "127.0.0.1:41731",
  "config": "/work/demo/.merge-train/config.yaml"
}
```

`runtime.json` 记录本次运行：

```json
{
  "pid": 4242,
  "project": "/work/demo",
  "address": "127.0.0.1:41731",
  "mcp_url": "http://127.0.0.1:41731/mcp/train",
  "started_at": "2026-12-14T10:00:02Z",
  "version": "0.1.0"
}
```

`schema.fingerprint` 是一行文本，形如 `sha256:<64 位十六进制>`，对本次装配可见的全部 `db.Migrations` 资源按模块名、方言与文件名排序后计算。它只用于判断迁移集是否变化，不表示数据库结构版本。

### 状态一览

| 状态 | 一句话含义 | 当前动作（宿主进程） | 直觉画面 |
|---|---|---|---|
| 初始化 | 命令行与项目根已确定，正在取得锁并读取配置。 | 解析参数，解析工作树顶，切换工作目录，创建运行目录，取得锁，读取配置。 | 车头还没挂上车厢。 |
| 备份 | 锁已取得，迁移集指纹已比较。 | 需要时把 `state.db` 备份到运行目录，准备装配。 | 出发前留一份车辆清单。 |
| 装配 | 模块正在迁移、构造、启动。 | 驱动 speed 的阶段，打开监听，启动 train。 | 逐节检查，准备发车。 |
| 运行中 | 监听已打开，train 在推进。 | 等待停止信号，维护运行记录与锁。 | 火车在轨道上跑。 |
| 排空中 | 已收到停止信号，入口在等在途请求结束。 | 关闭监听，等待 HTTP 排空。 | 进站，等乘客下车。 |
| 关闭中 | 入口已排空，其余模块在释放资源。 | 停止 train，关闭数据库，刷新日志，删除运行记录。 | 熄火，关车门。 |
| 启动失败 | 前置条件不满足，进程没有开始服务。 | 输出错误与退出码，释放锁。 | 发车失败，退回检修。 |

## 核心算法与流程

### 走查

初始状态：`/work/demo` 是 git 工作树，`origin` remote 指向 `https://github.com/acme/demo.git`，没有 `.merge-train/`；`~/.config/merge-train/config.yaml` 不存在；端口 41731 空闲。

1. 执行 `merge-train --project /work/demo setup`。宿主解析项目根，切换工作目录，创建 `.merge-train/` 与 `logs/`、`backups/`、`tmp/`、`worktrees/`，取得 `daemon.lock`。项目配置缺失，宿主从模板生成配置，从 `origin` 推导并写入 `github.owner: acme` 与 `github.repo: demo`，用端口区间分配 41731，写入 `127.0.0.1:41731` 与 `drain-timeout: 40s`，并写 `.gitignore`。
2. 数据库不存在，跳过备份。驱动到 `Migrate`，db 模块建立 `db_migrations` 记录表与 `train` 的七张表，宿主的 `Migrate` 回调在迁移成功后写入 `schema.fingerprint`。驱动返回后，宿主合并 `.mcp.json`，按 `--daemon none` 不写托管配置，释放锁。持久结果是 `config.yaml`、`state.db`、`schema.fingerprint` 与 `.mcp.json`。
3. 执行 `merge-train --project /work/demo serve`。宿主取得锁并写入记录，读取配置，计算迁移集指纹，与 `schema.fingerprint` 相同，跳过备份。驱动到 `Serve`，HTTP 绑定 `127.0.0.1:41731`，`train` 启动，`/ready` 返回 200。宿主写入 `runtime.json`。
4. 收到 `SIGTERM`。上下文取消，`serve` 的动作返回；HTTP 入口的 `Stop` 关闭监听并等待在途请求排空；`train` 随后收到 `Stop`；db 模块的 `Close` 关闭连接；log 模块的 `Close` 刷新缓冲。驱动返回后，宿主删除 `runtime.json` 并释放锁。
5. 二进制升级带来一条新迁移。下一次 `serve` 计算出的指纹与文件不同，宿主在迁移前把 `state.db` 备份为 `backups/state-20261214T101500Z.db`，db 模块施加新迁移，宿主的 `Migrate` 回调随后写入新指纹。旧备份按 `host.backup-keep` 保留最近 5 份。

### 启动

1. 解析命令行：命令树选定动词并解码 `--project`、`--config`。`version` 直接打印并退出，不解析项目根。其他动词由宿主在 ClientAction 中把项目根解析为绝对路径，用 git 工作树顶校正；不在工作树内时报 `not-a-project`。
2. 切换工作目录到项目根，把配置路径解析为绝对路径。只确保运行目录存在并打开 `daemon.lock`；不创建其他子目录，也不写 `.gitignore` 或其他文件。
3. 取得 `daemon.lock` 的排他锁。锁已占用时报 `lock-held`，读出占用者的 `pid`、`started_at` 与已有时的 `address`，不改写任何文件；取得锁后先写入初始持有者记录（`pid`、`project`、`started_at`、`version`），再创建日志、备份、临时与 worktree 子目录，删除上一次崩溃残留的 `runtime.json`，写入 `.gitignore`。读到配置后再在原文件描述符上原地更新持有者记录的 `address` 与 `config`。
4. `setup` 的配置生成在宿主调用 `config.Load` 之前完成：配置缺失时读取全局配置，按模板生成项目配置，从项目根的 `origin` remote 推导 `github.owner` 与 `github.repo`，并分配端口，生成的配置随即作为本次驱动的项目配置；配置存在时校验并保留，不从 remote 推导，`--port`、`--daemon` 与 `--client-name` 只更新对应键，`--force` 才整份重写并重新推导这两项。推导与占位值规则见配置一节。`serve` 与 `migrate` 读取项目配置，配置缺失时报 `config-error` 并提示运行 `setup`。
5. 校验宿主约束。失败时报 `config-error`，指出键路径与原值。
6. 计算迁移集指纹。`state.db` 存在且指纹与文件不同，或指纹文件缺失时，备份数据库；备份失败中止启动。
7. 发起驱动。`serve` 推进到 `Serve`，`migrate` 与 `setup` 推进到 `Migrate`。
8. 到达 `Serve` 后写 `runtime.json`，等待上下文取消。到达 `Migrate` 的命令在驱动返回后直接关闭。
9. 驱动在 `Migrate` 阶段成功之后，宿主在自己的 `Migrate` 回调里写入新的迁移集指纹；该回调排在 db 模块的迁移之后。驱动返回后删除 `runtime.json`，释放锁。启动失败时只释放锁，不写运行记录。

### 停机

1. 第一次 `SIGTERM` 或 `SIGINT` 取消上下文；`serve` 的动作返回，驱动进入 `Stop`。取消的上下文同时是 `train` 服务的上下文，正在执行的 tick 与网络读取在 HTTP 排空之前就已中断。
2. HTTP 入口先收到 `Stop`：关闭监听器，等在途请求结束，时限为 `http.listeners.loopback.drain-timeout`。排空时限到期仍未结束的请求由系统切断，失败在 `Stop` 阶段报出。
3. `observe` 收到 `Stop`，随后 `train` 收到 `Stop`：`train` 先中断正在执行的 tick 并等它结束，再停止 actor 与 HTTP watcher；actor 停止关闭事件唤醒信号，`train.event` 订阅按没有剩余事件结束，排空由 speed 写最终结果、不写 `terminated`；之后 db 模块停止接受新的查询。该顺序由宿主按明确的停机顺序声明，不依赖模块的构造顺序。
4. 全部 `Stop` 返回后进入 `Close`：db 模块关闭连接池，log 模块刷新缓冲并关闭文件，其余模块释放资源。
5. 驱动返回后删除 `runtime.json`，释放 `daemon.lock`。释放锁放在最后，避免另一个实例在旧进程尚未关闭数据库时启动。
6. 第二次信号直接退出，退出码 130。内核释放文件锁，日志缓冲可能丢失，`runtime.json` 可能残留。

### 端口分配

`setup` 按以下顺序确定回环端口：

1. `--port` 给定且合法时使用它；端口已占用时报 `port-in-use`。
2. 项目配置已有 `http.listeners.loopback.address` 时，校验并沿用；端口为 0 或地址不在回环时报 `config-error`。
3. 配置缺失或没有地址时，从全局配置读取端口区间，取项目根绝对路径的 FNV-1a 64 位哈希对区间长度取模，作为起始偏移，按环形顺序逐个尝试绑定 `127.0.0.1:<port>`。绑定成功即关闭探针监听并采用该端口；整个区间都不可用时 `setup` 以 `port-exhausted` 失败。

探测是建议性的：从探测到 `serve` 真正绑定之间，其他进程可能占用端口；`serve` 绑定失败时报 `port-in-use`，不改写配置。最坏情况下 `setup` 尝试整个区间，耗时与区间长度成正比，区间固定为 1000 个端口，开销可以接受。

### MCP 注册合并

1. 读取 `<项目根>/.mcp.json`。文件不存在时从空对象开始；文件不可读时以 `setup-permission` 失败，JSON 不合法时以 `mcp-config-invalid` 失败。
2. 把顶层对象解码为 `map[string]json.RawMessage`，保留未知键。`mcpServers` 缺失时创建空对象；存在但不是对象时以 `mcp-config-invalid` 失败。
3. 把 `mcpServers[<client-name>]` 设为 `{"type":"http","url":"<mcp_url>"}`。其他服务器条目原样保留。
4. 在 `.mcp.json` 所在目录创建临时文件，写入两空格缩进的 JSON 与结尾换行，刷新后重命名为 `.mcp.json`。重命名失败或没有写权限时以 `setup-permission` 失败。
5. 写入前比较现有条目；内容相同就不重写，重复运行 `setup` 不改变文件。

`mcp_url` 由 `http.listeners.loopback.address` 与 `mcp.servers.train.path` 拼出。地址为 `::1` 时 URL 写成 `http://[::1]:<port>/mcp/train`。

### 数据库备份与迁移

备份在迁移之前完成，使用 SQLite 的备份接口把主文件与 WAL 中已提交的内容写成一个一致的备份文件，不单独复制 `state.db-wal`。备份文件名为 `backups/state-<UTC 时间戳>.db`，权限为 0600；写入完成后按文件名倒序保留 `host.backup-keep` 份，删除更旧的备份。备份失败、备份文件无法刷新或无法重命名时以 `backup-failed` 中止启动，不施加迁移。

迁移由 speed 的 db 模块在 `Migrate` 阶段执行。`serve` 的运行级纳入包含 `train`，`migrate` 的运行级纳入只包含引擎与 log，因此 `migrate` 通过静态级纳入把 `train` 放进声明集，否则这条命令不会建立 `train` 的表。迁移失败时以 `migration-failed` 退出，错误文本点名模块与文件；已经施加的部分不回滚，用户按备份路径手工恢复。恢复步骤是停止服务、用备份替换 `state.db`、删除 `state.db-wal` 与 `state.db-shm`、重新启动。宿主不自动恢复。

迁移集指纹由宿主的 `Migrate` 回调在 db 模块的迁移成功之后写入。驱动在 `Migrate` 之前失败时保留旧指纹，下一次启动会再次备份。

### 托管配置生成

1. 计算 `slug`：项目根目录名转小写，非字母数字替换为 `-`，去掉首尾的 `-`，空结果写作 `project`，再追加项目根绝对路径 SHA-256 的前 8 位十六进制。
2. `launchd` 写出 `~/Library/LaunchAgents/<label>.plist`，`label` 为 `<daemon-label-prefix>.<slug>`；`systemd` 写出 `~/.config/systemd/user/<slug>.service`。目标目录不存在时先创建。两种文件都先写同目录临时文件，再原子重命名，权限为 0644。
3. 参数固定为当前二进制的绝对路径、`--project <项目根>`、`--config <项目配置>` 与 `serve`。标准输出与标准错误写到 `.merge-train/logs/daemon.out.log` 与 `daemon.err.log`。systemd unit 的其余字段与重启行为见托管配置一节。
4. 写完打印加载命令：launchd 为 `launchctl bootstrap gui/<uid> <plist>`，systemd 为 `systemctl --user daemon-reload` 与 `systemctl --user enable --now <unit>`。宿主不执行它们。systemd user unit 随用户会话运行；用户未登录时的启动由 `loginctl enable-linger` 决定，不在宿主的管理范围。
5. 模板渲染、写文件或重命名失败时以 `managed-config-failed` 退出。已经生成的目录、配置、数据库与 `.mcp.json` 保留，重复运行 `setup` 是幂等的。

## 错误与失败语义

| 错误标识 | 触发 | 进程行为 | 退出码 |
|---|---|---|---|
| `not-a-project` | `--project` 不在 git 工作树内：解析工作树顶时 git 以非零状态退出或找不到 git，或 git 返回的工作树顶为空、无法读取、不是目录 | 不创建运行目录，不取得锁；标准错误给出路径。 | 2 |
| `config-error` | 配置无法解析、含未知键、固定端点或 MCP 服务器缺失、端点前缀不覆盖必需路由、MCP 路径不在端点前缀内、端点引用不存在、`github.owner` 或 `github.repo` 缺失、监听地址不在回环、端口为 0、`drain-timeout` 不大于 30 秒、`write-timeout` 不为 `0s`、`mcp.max-result-bytes` 小于 1048576、`mcp.max-event-bytes` 小于 262144、数据库定位符不是运行目录内的 `state.db` 或日志文件落在运行目录之外、`host.backup-keep` 小于 1、托管类型不受支持、`serve` 启动时 GitHub token 缺失或只有空白（由 train 装配时检测） | 宿主校验出的配置错误不装配，释放已取得的锁；缺少 GitHub token 时在 `train` 的 `New` 阶段、打开端口之前失败，已构造的模块回滚。错误点名键路径与原值；例外是 GitHub token 的值不显示，固定写作 `empty`。 | 2 |
| `lock-held` | `daemon.lock` 的 `flock` 返回冲突 | 不读取配置、不改写任何文件；标准错误给出占用者的 `pid`、启动时间与地址。 | 1 |
| `port-in-use` | `serve` 绑定监听时返回地址已占用，或 `setup --port` 指定的端口已占用 | 进程不进入运行状态，不写 `runtime.json`；配置不改写。 | 1 |
| `port-exhausted` | 端口区间内没有可绑定的端口 | `setup` 不生成配置；已创建的目录保留。 | 2 |
| `backup-failed` | 备份文件无法创建、写入或重命名 | 中止启动，不施加迁移；释放锁。 | 1 |
| `migration-failed` | db 模块的迁移执行失败 | 中止启动；标准错误给出模块、文件与备份路径。数据库可能停留在部分迁移的状态。 | 1 |
| `setup-permission` | 创建运行目录、写项目配置、写 `.mcp.json` 或写托管文件时返回 `EACCES`、`EPERM` 或 `EROFS` | `setup` 停止；已经写入的文件保留；标准错误给出路径。 | 2 |
| `mcp-config-invalid` | `.mcp.json` 不是合法 JSON，或 `mcpServers` 不是对象 | 不修改文件；已完成的目录、配置与迁移保留。 | 2 |
| `managed-config-failed` | 托管模板渲染失败、目标目录不可写或原子重命名失败 | `setup` 停止；其他已生成文件保留，重复运行可恢复。 | 2 |
| `startup-failed` | 其他模块在 `Prepare`、`New`、`Migrate`、`Init`、`Start` 或 `Serve` 中失败，且不属于上面的类别；解析工作树顶时 git 被信号终止或无法启动 | 中止启动；错误文本来自失败的模块。 | 1 |
| `interrupted` | 停机期间收到第二次 `SIGTERM` 或 `SIGINT` | 立即退出；文件锁由内核释放，日志缓冲可能丢失。 | 130 |

带键和值的配置错误打印为 `config-error: <键> (<值>): <说明>`，不带模块前缀；不带键和值的配置错误仍带 `config-error:` 前缀打印原始错误文本；并列的清理失败另起一行。

`setup` 的重复运行是幂等的：没有 `--force` 时只更新显式给出的键，`.mcp.json` 内容相同时不重写，迁移记录表让已经施加的迁移不再执行，指纹相同时不重复备份。`serve` 不在启动失败后自动重试；launchd 的 `KeepAlive` 与 systemd 的 `Restart=on-failure` 负责重新拉起。systemd 对退出码 2 不重新拉起，`serve` 以 2 退出的错误包括配置错误、不是 git 项目、运行目录权限与用法错误；launchd 不区分非零退出码。修好原因后，用 `systemctl --user start <unit>` 手动启动。`migrate` 在锁已占用时拒绝执行，不等待。

## 并发与事务边界

- 单例由 `daemon.lock` 的排他 `flock` 保证。`serve`、`migrate` 与 `setup` 都在读取或改写项目配置之前取得锁，在全部 `Close` 返回之后释放。`version` 不取锁。
- 锁文件只用于本机文件系统。项目目录位于网络文件系统时，`flock` 的语义不可靠，两个实例可能同时通过；这种部署不在设计范围内。
- 端口探测与真正绑定之间存在竞争窗口。探测不预留端口，`serve` 必须重新绑定并处理 `port-in-use`。
- 停机顺序由 speed 保证：声明了 `Serve` 的入口先收到 `Stop`，HTTP 关闭监听并等待排空，之后其余模块才收到 `Stop`。`train` 的 `Stop` 在排空结束时执行，避免 actor 拒收入口已经放进来的请求。
- `runtime.json` 在取得锁之后以临时文件加原子重命名写入，删除放在驱动返回之后，防止排空期间误认为已停止。`daemon.lock` 取得锁后保持 inode 不变，在原文件描述符上原地截断并写入持有者记录，不参与重命名。`lock-held` 路径只读取锁文件，不写任何文件。
- SQLite 的运行期连接只由 db 模块持有。宿主的备份连接在驱动之前打开、备份完成后关闭，装配期间没有第二个写连接。迁移、`state.db` 与 WAL 的关闭由 db 模块负责。
- 日志缓冲由 log 模块的 `Close` 刷新。驱动返回之后宿主不再写结构化日志；启动引导段的诊断直接写标准错误，因为 log 模块尚未构造。
- 崩溃时内核释放 `flock`，`runtime.json` 可能残留。下一次启动覆盖它；读取方不得把残留文件当作运行中的证据。

## 实现状态

| 能力 | 状态 | 代码 |
|---|---|---|
| 命令行、子命令与项目根解析 | 已实现 | `cmd/merge-train/main.go` `main`、`internal/host/command.go` `newHostCommandApp`、`internal/host/cli.go` `hostCommonItems`、`internal/host/project.go` `resolveProjectRoot`、`internal/host/run.go` `runMain` |
| 配置生成、校验与运行目录布局 | 已实现 | `internal/host/config.go` `ensureProjectConfig`、`internal/host/validate.go` `validateHostConfiguration`、`internal/host/paths.go` `prepareRuntimeLayout` |
| 单例锁与端口分配 | 已实现 | `internal/host/lock.go` `acquireLock`、`internal/host/ports.go` `allocateLoopbackPort` |
| MCP 注册合并与托管配置生成 | 已实现 | `internal/host/mcpjson.go` `mergeMCPConfig`、`internal/host/managed.go` `writeManagedConfig` |
| 启动、有序停机与数据库备份迁移 | 已实现 | `internal/host/serve.go` `runServe`、`internal/host/signals.go` `signalContext`、`internal/host/backup.go` `maybeBackupDatabase`、`internal/host/migrate.go` `driveMigrations` |
| 健康端点的装配与固定配置 | 已实现 | `internal/host/config.go` `projectConfigTemplate`、`internal/host/validate.go` `ensureEndpointPrefixes`、`internal/host/assembly.go` `serveParticipants` |
