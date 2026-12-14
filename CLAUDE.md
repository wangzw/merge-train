# merge-train

合并火车的常驻服务，基于 speed 组件，用 MCP 与 HTTP 提供接口。

## Documentation

- design: docs/design
- requirements: docs/prd
- adr: docs/adr
- glossary: docs/glossary.md
- references: docs/references.md
- language: zh-CN

## Commit Convention

Supplements the `commit-convention` skill.

### Scopes

- `host`: `cmd/merge-train`, `internal/host`, `internal/version`
- `github`: `internal/github`
- `train`: `internal/train`
- `observe`: `internal/observe`
- `testing`: `internal/testkit`
- `metrics`: `internal/metrics`
- `contracts`: `internal/clock`, `internal/modcontract`, `internal/problem`
- `docs`: `docs/`
- `repo`: repository-level configuration, guidance and standards (`CLAUDE.md`, `.gitignore`, `Makefile`, `.github/`)
- `deps`: dependency updates

## Merge Train

Train runs execute on GitHub Actions through `.github/workflows/ci.yml`. A train run runs, in this order:

1. `make check`

Pull request checks run automatically; the `main` branch check runs only on manual `workflow_dispatch`.
