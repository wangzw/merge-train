# 把一个变更送上 target

## 参与者

工程师会话，代表项目维护者，有权提交已验收的工作分支并选择失败动作。

## 前置条件

target 已配置且可达、未手动暂停；工作分支已验收；项目 CI 已配置；target 当前没有阻塞的断枝；会话使用支持 MCP 2026-07-28 与 MCP events 扩展的客户端，并订阅 `train.event`。检查资源不足或 target 在步骤 5 前被暂停时，检查开始提示延后到资源放行或恢复之后。

## 步骤

1. 查询 target 的当前落点。
2. 基于落点构建合并段，解决 rebase 冲突，推送到远端。
3. 提交合并段，记录关联标识。
4. 系统校验并接收，返回排队位置。
5. 系统触发 CI，会话在 `train.event` 事件订阅上收到检查开始提示。
6. 检查失败，工程师读取失败 job、测试与日志。
7. 工程师选择重试、接受或取消。
8. 重试通过或接受后，系统按接收顺序快进落地。
9. 会话在 `train.event` 事件订阅上收到落地提示，并读取落地提交范围。

```mermaid
flowchart TD
    submit([提交合并段]) --> check{检查结果}
    check -->|通过| land[按序落地]
    check -->|失败| fail[读取失败证据]
    fail --> action{选择动作}
    action -->|重试| check
    action -->|接受| land
    action -->|取消| rebuild[基于新落点重新构建]
    rebuild --> submit
```

分支取决于检查结果和工程师的选择。重试只重跑失败的检查；接受让合并段继续落地；取消让合并段与后续合并段一并作废。

## 结果

target 上出现该合并段的提交，工程师收到落地提交范围。若取消，target 不变，工程师基于新落点重新提交。

## 备选路径

- 断枝期间提交紧急修复，插队后落地。
- 检查失败后取消，重新构建并再次提交。
- 订阅连接断开或漏事件，会话带最后游标重连 `train.event`，并用 `train.events` 按位置回读补齐；状态不受影响。

## 覆盖的需求

- `REQ-queue-001`
- `REQ-queue-002`
- `REQ-queue-003`
- `REQ-queue-005`
- `REQ-queue-007`
- `REQ-checking-001`
- `REQ-checking-004`
- `REQ-checking-005`
- `REQ-checking-006`
- `REQ-checking-007`
- `REQ-checking-008`
- `REQ-landing-001`
- `REQ-landing-002`
- `REQ-landing-004`
- `REQ-landing-009`
- `REQ-observability-008`

## 端到端测试

`internal/testkit/suites/l3/normal_journey_test.go` `TestNormalJourney`、`internal/testkit/suites/l3/mcp_watch_test.go` `TestMCPEventStreamIdleWakesOnSubmitCancelLand`
