# merge-train

merge-train 是一个本机常驻服务，为 git 项目的 target 分支运行合并火车。工程师会话在本地构建合并段并提交，服务按接收顺序触发项目 CI、处理检查结果、按顺序快进落地；检查失败时收集失败证据，由调用方选择重试、接受失败或取消。

服务把状态保存在项目目录内的 SQLite 数据库，按 target 串行处理状态推进，并提供同一批操作的 HTTP 与 MCP 入口。

## 能力

- 队列与 target：接收普通与 urgent 合并段，维护下一基点，支持按 `allowed-targets` 动态注册 target、取消与级联作废、暂停与恢复、事件流与回读。
- 检查与失败动作：读取项目声明的 required checks，记录检查运行与失败证据，执行重试、接受失败、取消与失败超时。
- 落地与断枝：仅通过快进更新 target，检测 target 自身检查失败形成的断枝，按插入点与修复流程恢复。
- 资源调度与恢复：按 hosted 与 self-hosted runner 容量统一仲裁检查启动，排队并释放预约，崩溃后对账未完成的外部动作。
- 观测与报告：提供只读观测面、事件投影、结构化报告、Prometheus 指标与 OpenTelemetry 导出。
- 运行与部署：单实例锁、项目配置生成与校验、迁移前备份、MCP 注册合并、launchd/systemd 托管配置、健康检查与有序停机。

## 环境与构建

需要 Go 1.27.4，以及 git 与可用的 GitHub 仓库访问凭据。`go.mod` 通过本地 `replace` 引用同级目录的 speed 仓库：

```text
workspace/
├── merge-train/
└── speed/
```

按以下方式取得源码并构建：

```sh
git clone https://github.com/wangzw/merge-train.git
git clone https://github.com/wangzw/speed.git
git -C speed checkout 179437b84f6e96bffea72025134eecdd94af3fa6
cd merge-train
make build
./merge-train version
```

`make check` 依次执行 `go build ./...`、`go vet ./...` 与 `go test ./...`。

## 快速开始

服务从环境变量 `MERGE_TRAIN_GITHUB_TOKEN` 读取 GitHub token，调用方不接触凭据。token 需要仓库内容写、pull request 写、checks 读、commit statuses 读、actions 读写与 administration 读权限。

在目标项目目录初始化并运行服务：

```sh
export MERGE_TRAIN_GITHUB_TOKEN=...
/path/to/merge-train --project /path/to/project setup --daemon none
```

`setup` 创建 `<项目根>/.merge-train/` 运行目录与项目配置模板，申请回环端口，写入 `.mcp.json` 中的 MCP 注册，并按需生成托管配置。修改 `.merge-train/config.yaml` 中的 `github.owner`、`github.repo`、`train.default-target` 与 `train.allowed-targets` 等项目设置后启动服务：

```sh
/path/to/merge-train --project /path/to/project serve
```

`serve` 在前台运行，直到收到 `SIGINT` 或 `SIGTERM`。使用 `--daemon auto`、`launchd` 或 `systemd` 时，`setup` 生成对应托管文件并打印加载命令，不直接调用系统服务管理器。

## 命令行

| 命令 | 行为 |
|---|---|
| `serve` | 前台运行常驻服务，按顺序停止 HTTP、train、observe 与数据库。 |
| `setup` | 生成或校验项目配置与运行目录，更新 `.mcp.json`，按需生成托管配置并施加迁移。 |
| `migrate` | 取得单例锁，按迁移集指纹决定是否备份数据库，施加待执行迁移后退出。 |
| `version` | 打印程序名与版本号，不要求项目目录。 |

`--project DIR` 与 `--config FILE` 可写在子命令之前或之后。项目根缺省为当前 git 工作树顶，项目配置缺省为 `<项目根>/.merge-train/config.yaml`。`setup` 还接受 `--port`、`--daemon`、`--mcp`、`--client-name` 与 `--force`。退出码 `0` 表示成功，`1` 表示启动或运行失败，`2` 表示参数、配置或输入不合法，`130` 表示第二次停止信号。

## 配置

项目配置默认读取 `.merge-train/config.yaml`，也可通过 `--config` 或 `MERGE_TRAIN_CONFIG` 指定。`setup` 还会读取全局配置，路径依次为 `MERGE_TRAIN_GLOBAL_CONFIG`、`$XDG_CONFIG_HOME/merge-train/config.yaml`、`~/.config/merge-train/config.yaml`，用于生成默认端口区间、备份份数与托管方式。

配置文件键使用 kebab-case。运行文件全部位于 `<项目根>/.merge-train/`，包括 `state.db`、`daemon.lock`、`runtime.json`、`logs/` 与 `backups/`；数据库路径与日志路径都必须落在该运行目录内。完整配置项与校验规则见 [host 模块设计](docs/design/modules/design-host.md#配置)。

## 服务入口

服务只监听回环地址（`127.0.0.1` 或 `::1`），不启用鉴权，授权边界为本机网络。主要入口如下：

| 前缀或路径 | 用途 |
|---|---|
| `/api/v1/trains/` | 合并火车操作：`train.status`、`train.submit`、`train.cancel`、`train.retry`、`train.accept`、`train.events`、`train.watch`、`train.report`、`train.sync`、`train.pause`、`train.resume`、`train.config` |
| `/api/v1/observe/` | 只读观测面：`observe.trains`、`observe.train`、`observe.changes`、`observe.report`、`observe.metrics` |
| `/mcp/train` | MCP 入口，工具名与 operationId 一致，包含事件推送工具 `train.watch` |
| `/health`、`/ready`、`/openapi.json` | 健康、就绪与合并后的 OpenAPI 3.1 文档 |

`train.submit` 只校验并接收合并段，构建合并段、rebase 与推送由会话完成。`train.watch` 通过 MCP 进度通知推送事件，要求 MCP 协议版本 `2026-07-28` 或更晚并携带进度令牌；事件权威记录仍由 `train.events` 提供。失败响应用 `application/problem+json` 的 problem document，错误码以 `urn:merge-train:` 为前缀。

## 测试

测试不访问真实 GitHub，也不依赖真实时间：GitHub 使用进程内 fake，git 远端使用临时 sandbox 仓库，时钟与 HTTP 监听使用可控替身与临时端口。

```sh
make check
```

测试按 L0 到 L3 分层，覆盖状态机、组件、HTTP/MCP 接口集成与真实进程端到端场景；覆盖映射列出每条需求对应的端到端用例，见 [testing 模块设计](docs/design/modules/design-testing.md#覆盖映射)。仓库的 Pull Request 通过 `.github/workflows/ci.yml` 运行 `make check`，`main` 分支检查可手动触发。

## 文档

- [需求总览](docs/prd/README.md)
- [设计文档](docs/design/README.md)
- [架构](docs/design/architecture.md)
- [术语表](docs/glossary.md)
- [架构决策记录](docs/adr/README.md)
- [外部引用](docs/references.md)
- [host 模块](docs/design/modules/design-host.md)
- [github 模块](docs/design/modules/design-github.md)
- [train 模块](docs/design/modules/design-train.md)
- [observe 模块](docs/design/modules/design-observe.md)
- [testing 模块](docs/design/modules/design-testing.md)

## 许可证

本项目使用 Apache License 2.0，见 [LICENSE](LICENSE)。
