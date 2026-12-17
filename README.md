# merge-train

merge-train is a local long-running service that runs a merge train for the target branches of a git project. An engineer session builds a merge segment locally and submits it; the service triggers project CI in acceptance order, processes check results and lands segments in order using fast-forward updates. When a check fails, the service collects failure evidence and lets the caller choose retry, accept failure or cancel.

The service persists state in SQLite inside the project directory, processes state transitions serially per target, exposes ordinary operations over both HTTP and MCP tools, keeps the HTTP SSE `train.watch` endpoint outside MCP tools, and offers MCP events subscriptions for train events.

## Capabilities

- Queue and targets: accepts normal and urgent merge segments, maintains the next base, supports dynamic target registration through `allowed-targets`, cancellation and cascade voiding, pause and resume, event streaming and replay.
- Checks and failure actions: reads the required checks declared by the project, records check runs and failure evidence, and handles retry, accept failure, cancel and failure timeout.
- Landing and breakage: updates targets only through fast-forward updates, detects breakage caused by failed checks on the target itself, and recovers through insertion points and fix flows.
- Resource scheduling and recovery: arbitrates check starts across hosted and self-hosted runner capacity, queues and releases reservations, and reconciles unfinished external actions after a crash.
- Observation and reports: provides a read-only observation surface, event projections, structured reports, Prometheus metrics and OpenTelemetry export.
- Runtime and deployment: singleton locking, project configuration generation and validation, pre-migration backups, MCP registration merging, launchd/systemd managed configurations, health checks and graceful shutdown.

## Requirements and Build

Go 1.27.4, git, network access to the Go module proxy or GitHub, and credentials for the GitHub repository are required.

Fetch the sources and build:

```sh
git clone https://github.com/wangzw/merge-train.git
cd merge-train
make build
./merge-train version
```

`make check` runs `go build ./...`, `go vet ./...` and `go test ./...` in order.

## Quick Start

The service reads its GitHub token from the `MERGE_TRAIN_GITHUB_TOKEN` environment variable; callers never handle credentials. The token needs repository contents write, pull requests write, checks read, commit statuses read, actions read/write and administration read permissions.

Initialize and run the service for a target project:

```sh
export MERGE_TRAIN_GITHUB_TOKEN=...
/path/to/merge-train --project /path/to/project setup --daemon none
```

`setup` creates the `<project root>/.merge-train/` runtime directory and a project configuration, allocates a loopback port, writes the MCP entry in `.mcp.json`, and generates managed configuration when requested. When it creates the project configuration or rewrites it with `--force`, `setup` derives `github.owner` and `github.repo` from the project's GitHub `origin` remote; if no usable GitHub `origin` remote exists, the generated file keeps the template placeholders `example` and `project`, which require manual editing. Without `--force`, an existing project configuration is preserved byte-for-byte when no key needs updating; `--port`, `--daemon` and `--client-name` update only their corresponding keys, and `github.owner` and `github.repo` are neither derived nor changed. `--force` rewrites the file from the template. Set `train.default-target` and `train.allowed-targets` in `.merge-train/config.yaml`, edit `github.owner`, `github.repo` and other project settings as needed, then start the service:

```sh
/path/to/merge-train --project /path/to/project serve
```

`serve` runs in the foreground until it receives `SIGINT` or `SIGTERM`. With `--daemon auto`, `launchd` or `systemd`, `setup` writes the managed file and prints the command to load it; it does not call the system service manager directly.

With `--daemon systemd`, the generated systemd user unit includes `EnvironmentFile=-<home>/.config/merge-train/github.env`, where `<home>` is the user's home directory. The file is optional and uses systemd environment-file syntax with one `KEY=VALUE` assignment per line, providing `MERGE_TRAIN_GITHUB_TOKEN=...`; permissions of `0600` are recommended. The host does not create the directory or the file, does not read or check its contents or permissions, and does not write the token into configuration, the unit or logs. When the file is absent, systemd ignores it and `setup` still succeeds, so the token may also come from the systemd user manager environment. The unit sets `RestartPreventExitStatus=2`, so systemd does not restart the service when it exits with code `2`, such as a configuration error from a missing token; other failures still restart. After fixing the cause, start it again with `systemctl --user start <unit>`.

## Command Line

| Command | Behavior |
|---|---|
| `serve` | Runs the long-running service in the foreground and stops HTTP, train, observe and the database in order. |
| `setup` | Creates or validates the project configuration and runtime directory, updates `.mcp.json`, generates managed configuration when requested, and applies migrations. |
| `migrate` | Acquires the singleton lock, backs up the database when the migration fingerprint requires it, applies pending migrations and exits. |
| `version` | Prints the program name and version without requiring a project; accepts and ignores `--project` and `--config`. |
| `help [command]` | Prints usage for the root command or a subcommand. |
| `completion SHELL` | Prints the shell completion script for `bash`, `zsh`, `fish` or `powershell`. |

`--project DIR` and `--config FILE` may appear before or after the subcommand, written as `--flag VALUE` or `--flag=VALUE`; a repeated flag takes its last value. The project root defaults to the git working tree containing the current directory, and the project configuration defaults to `<project root>/.merge-train/config.yaml`. `setup` also accepts `--port`, `--daemon`, `--mcp`, `--client-name` and `--force`. Running `merge-train` with no arguments prints the root help and exits `0`. `-h` and `--help` work on the root command and on every subcommand, and `help [command]` prints the same usage. Help and shell completion are provided by the command tree and exit `0` without resolving a project or creating a runtime directory. The root command accepts only `--project` and refuses `--config`; each subcommand's `--config FILE` is the authoritative project configuration path, including when `--config` is written before the subcommand. Unknown commands, unknown `help` topics, extra arguments to `help`, unknown commands carrying `--help` or `-h`, and invalid flag values write to standard error and exit `2` without an error identifier. Exit codes are `0` for success, `1` for startup or runtime failure, `2` for invalid arguments, configuration or input, and `130` for a second termination signal.

## Configuration

The project configuration is read from `.merge-train/config.yaml` by default, or from the path given by `--config` or `MERGE_TRAIN_CONFIG`. `setup` also reads the global configuration from `MERGE_TRAIN_GLOBAL_CONFIG`, `$XDG_CONFIG_HOME/merge-train/config.yaml`, or `~/.config/merge-train/config.yaml`, in that order, to obtain default port ranges, backup counts and daemon settings.

`setup` reads the project's `origin` remote from the local git configuration without network access when it generates a missing project configuration or rewrites one with `--force`. For a supported GitHub `origin` URL, including HTTPS, HTTP, SSH, `git://` and SCP-like remotes, `setup` fills `github.owner` and `github.repo` from the repository path and keeps `github.base-url` at `https://api.github.com`; URL credentials are not written to the configuration. If no usable GitHub `origin` remote exists, the generated configuration keeps the template placeholders `example` and `project`, which require manual editing. Without `--force`, an existing project configuration is preserved byte-for-byte when no key needs updating; `--port`, `--daemon` and `--client-name` update only their corresponding keys, and `github.owner` and `github.repo` are neither derived nor changed. `--force` rewrites the file from the template.

Configuration keys use kebab-case. Runtime files live under `<project root>/.merge-train/`, including `state.db`, `daemon.lock`, `runtime.json`, `logs/` and `backups/`; database and log paths must stay inside that runtime directory. See the [host module design](docs/design/modules/design-host.md) for the full configuration reference and validation rules.

## Service Entry Points

The service listens only on loopback addresses (`127.0.0.1` or `::1`) and does not enable authentication; the network boundary is the authorization boundary. Main entry points:

| Prefix or path | Purpose |
|---|---|
| `/api/v1/trains/` | Train operations: `train.status`, `train.submit`, `train.cancel`, `train.retry`, `train.accept`, `train.events`, `train.watch` (HTTP SSE endpoint, not an MCP tool), `train.report`, `train.sync`, `train.pause`, `train.resume`, `train.config` |
| `/api/v1/observe/` | Read-only observation operations: `observe.trains`, `observe.train`, `observe.changes`, `observe.report`, `observe.metrics` |
| `/mcp/train` | MCP endpoint; tool names match operation IDs, and MCP clients that support the MCP events extension can subscribe to the `train.event` event type |
| `/health`, `/ready`, `/openapi.json` | Health, readiness and the merged OpenAPI 3.1 document |

`train.submit` only validates and accepts a merge segment; building, rebasing and pushing the segment are done by the session. The service deletes a segment branch only when the segment lands; the caller deletes the branch of a rejected submission (except a refusal carrying `branch_in_flight`, meaning an open segment uses it) and of a canceled or voided segment. MCP clients that support the MCP events extension and negotiate protocol version MCP `2026-07-28` subscribe to `train.event` through `events/stream`: `target` is required, optional `segment_id` and `types` narrow the events, and event id and cursor are decimal `events.id` values. A cursor reconnect resumes after the last position; unknown, expired or ahead cursors return `truncated` with a continuation position. Payloads over 16 KiB are trimmed to bounded fields with `details_omitted: true`, and `train.events` remains the authoritative event record for full events and readback by position. `train.watch` is the retained HTTP SSE endpoint for non-MCP clients and is not an MCP tool. Error responses use `application/problem+json` problem documents with error codes prefixed by `urn:merge-train:`.

## Testing

Tests use no real GitHub access and do not depend on real time: GitHub is replaced by an in-process fake, the git remote by a temporary sandbox repository, and clocks and HTTP listeners by controllable substitutes and temporary ports.

```sh
make check
```

Tests are organized in tiers L0 to L3, covering state-machine tables, components, HTTP/MCP interface integration and real-process end-to-end scenarios. The coverage mapping lists the end-to-end tests for every requirement; see the [testing module design](docs/design/modules/design-testing.md). Pull requests run `make check` through `.github/workflows/ci.yml`; checks on `main` can be dispatched manually.

## Releases

Pushing a `v*` tag or manually dispatching `.github/workflows/release.yml` with a tag builds `merge-train-<version>-<os>-<arch>` binaries for Linux and macOS on amd64 and arm64, writes `checksums.txt`, and uploads them to the GitHub release for that tag.

## Documentation

- [Requirements overview](docs/prd/README.md)
- [Design documents](docs/design/README.md)
- [Architecture](docs/design/architecture.md)
- [Glossary](docs/glossary.md)
- [Architecture decision records](docs/adr/README.md)
- [External references](docs/references.md)
- [host module](docs/design/modules/design-host.md)
- [github module](docs/design/modules/design-github.md)
- [train module](docs/design/modules/design-train.md)
- [observe module](docs/design/modules/design-observe.md)
- [testing module](docs/design/modules/design-testing.md)

## License

This project is licensed under the Apache License 2.0. See [LICENSE](LICENSE).
