# target 按模式动态注册

## 背景

合并火车的 target 通常是默认分支，但集成分支会临时出现，用完即删。把 target 逐个写进配置，每加一个集成分支就要改配置，成本高且容易遗漏。火车会更新 target 分支，不能对任意远端分支开放，否则服务会把一个误写的 feature 分支当作落点。

## 考虑过的选项

### 静态列出 target

配置逐个声明 target，每个 target 带自己的 CI 设置。

**否决**：临时集成分支每次出现都要改配置文件，与“验收后立即提交”的目标冲突。

### 任意存在的分支

任何远端分支都可以作为 target。

**否决**：服务的落地操作会更新 target，任意分支意味着误把 feature 分支当作落点也会执行。

### 默认 target 加模式白名单

配置声明默认 target 与允许的名称模式，匹配模式的 target 首次 `train.status`、`train.submit` 或 `train.watch` 时自动注册。

**采纳**，见决策。

## 决策

配置声明 `default-target` 与 `allowed-targets` 模式列表。target 匹配 `allowed-targets` 时，首次 `train.status`、`train.submit` 或 `train.watch` 自动创建记录；不匹配的 target 拒绝。target 级 CI 由项目的分支保护与 workflow 决定，火车不保存 target 覆盖。

## 后果

**接受的代价：**

- 临时集成分支只要匹配模式即可使用，不需要改配置文件。临时分支删除后，`targets` 记录保留；再次查询不存在的分支返回 `not-found`，记录不再参与调度。
- 服务拒绝未匹配的分支，火车不会更新任意分支。
- `targets` 行随临时分支积累，历史保留，不影响运行。
- target 级 CI 由项目的分支保护与 workflow 决定；火车不保存 target 覆盖，也不会为一个 target 复制一套 CI 配置。
- 模式写错会拒绝合法 target，错误信息同时给出 target 与配置的模式。

## 失效条件

集成分支命名没有规律，模式无法覆盖时，可以设置 `*`；`*` 是 match-all，匹配包括 `/` 在内的任意分支名。`*` 会降低 target 写操作的保护边界。
