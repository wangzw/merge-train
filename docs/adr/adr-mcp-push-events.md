# 会话事件经 MCP events 订阅，保留按位置回读

## 背景

会话需要知道合并段何时开始检查、失败、通过或落地。此前由会话长轮询 `train.events`。旧的 `train.watch` 工具把事件作为 `notifications/progress` 放进一次工具调用；MCP 客户端只在界面显示进度通知，不把进度交给模型，空闲会话在等待期间无法据此醒来。speed 的 mcp 模块已删除推送工具，改由 MCP events 扩展（[REF-mcp-events](../references.md)）提供 `events/list` 与 `events/stream`：客户端发现事件类型并保持订阅，事件到达时唤醒空闲会话。

merge-train 的 `events` 表已经保存完整事件与单调 cursor，状态与报告可从 SQLite 读取。订阅只需要降低会话看到变化的延迟，不需要成为唯一的事件来源。

## 考虑过的选项

### 继续轮询 `train.events`

会话按 cursor 反复调用，或使用 `/loop` 定时轮询。

**否决**：每次轮询要占一次工具调用与 HTTP 请求，空闲时仍反复唤醒；MCP events 扩展已能唤醒空闲会话。

### 用 HTTP `train.watch` 或进度通知交付给 MCP 客户端

会话保持旧的工具调用或直接读取 HTTP `train.watch` 的 SSE 流。

**否决**：进度通知只在界面显示，不交给模型，无法唤醒等待中的会话；HTTP `train.watch` 是原始 SSE 入口，不是 MCP 事件机制。HTTP 路由仅保留为非 MCP 客户端的 SSE 入口。

### 使用 MCP events 扩展订阅

客户端通过 `events/list` 发现 `train.event`，通过 `events/stream` 订阅一个 target 的持久事件，事件到达时唤醒空闲会话。

**采纳**，见决策。

## 决策

采用 MCP events 扩展订阅交付会话事件。`train` 声明一个事件类型 `train.event`，Title 为 `Train event`，服务器为 `train`，Guard 为 `train.status`，交付方式为 `push`；全部 14 种持久事件共用该类型。订阅以 `target` 为必填参数，路径编码与 HTTP operation 相同，`/` 写作 `~`；可选 `segment_id` 只匹配事件自身的 `segment_id`，可选 `types` 只匹配给定的事件类型，省略时包含全部 14 种。每个订阅只看一个 target，不提供跨 target 订阅，本期不提供 `tag` 过滤。`segment_id` 过滤下 target 级事件被排除。`tag` 只出现在 `segment_accepted`，且无长度上限与索引，因此不作为过滤条件。

事件的 `eventId` 与游标都是 `events.id` 的十进制字符串；游标是项目级全局值，跨重启有效。位置在 `[targets.cleaned_event_id, targets.last_cursor]` 内才视为已知；未知、过期或超前的位置返回 `truncated: true`、无事件与续读位置 `max(cleaned_event_id, F)`，其中 `F` 为该 target 仍有保留且早于 `notBefore` 的事件最大 id。`maxAgeMs` 经 speed 换算成 `notBefore`；被过滤的事件也推进已检查位置。`train.events` 的路径、参数、分页、410 `cursor-expired` 与 200 长轮询保持不变，仍是按位置回读与读取完整事件的入口。

订阅载荷是 `train.events` 返回的同一事件对象。完整事件序列化后超过 16 KiB 时，来源改为只传公共五字段与有界字段并加 `details_omitted: true`；完整内容由调用方以事件 id 调用 `train.events` 读取。`details_omitted` 不进入 `events` 表，也不出现在 `train.events` 的返回中。`mcp.max-event-bytes` 保留为 speed 侧最外层保护，默认 1 MiB；合并火车不新增配置项。

Guard 使用 `train.status`，首次打开新 target 时按 `allowed-targets` 自动注册并读取远端 head；来源自身只读 SQLite。target 被标记失效后，来源先按当前位置读完剩余事件，包括 `target_missing`，再以 `terminated`（`-32023`）结束订阅。Guard 每 5 分钟重放 `train.status`，target 已失效并返回 404 时写 `terminated`（`-32024`）。`train.status` 暂时的 GitHub 失败不判失效，已开订阅继续到下一次核对。服务停机或排空时，actor 停止关闭唤醒信号，订阅按没有剩余事件结束，speed 写最终结果且不写 `terminated`。

HTTP `GET /api/v1/trains/{target}/watch` 保留，只从 operation 移除 MCP 导出注解；它不再是 `tools/list` 与 `tools.json` 中的 MCP 工具，`tools/call` 名为 `train.watch` 得到未知工具协议错误。没有 MCP events 扩展或协议不是 MCP 2026-07-28（客户端协商到该版本）的调用方继续按位置轮询 `train.events`。

## 后果

**接受的代价：**

- MCP 客户端需要支持 MCP events 扩展，并在客户端协商到 MCP 2026-07-28 时携带 `io.modelcontextprotocol/events` 能力；不支持扩展或协议不是该版本的客户端继续轮询 `train.events`。
- 已有的 `tools/call` 调用 `train.watch` 流程失效并得到未知工具协议错误；HTTP `train.watch` 仍可作为非 MCP 的原始 SSE 入口使用。
- 慢订阅者由 speed 在 30 秒写出超时后结束订阅，来源不设缓冲；事件保留在事件表，调用方需要带最后游标重连并用 `train.events` 补齐。
- 被裁剪的事件只带 `details_omitted: true` 与有界字段，调用方需要以事件 id 回读 `train.events` 才能取得完整的失败证据与 `tag`。
- Guard 打开新 target 时可能读取一次 GitHub；GitHub 暂不可用时打开订阅失败，已开订阅继续到下一次核对。
- 订阅只在单个进程内可见；项目本身一个进程，因此没有跨副本问题。
- opencode 2.5.1 的客户端侧空闲唤醒与事件送达模型已验证；merge-train 自身的端到端验证尚未执行。Claude Code 的订阅由内置 `McpEvents` 工具发起，需要 2.1.345 及以上、`CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1`、claude.ai Pro/Max/Ultra 登录与非 `bypassPermissions`、`dontAsk` 权限模式，并由用户逐条批准；本机为 Team 登录，管理员默认 `disableMcpEvents` 时不可用，因此 Claude Code 在本机未验证。

## 失效条件

- MCP events 扩展或协议修订改变事件发现、订阅帧或错误语义时，重议本决策。
- speed 改变 Guard、游标、截断或排空语义时，随实现重议。
- 主要 MCP 客户端不支持 `io.modelcontextprotocol/events` 时，回到 `train.events` 轮询。
- 需要跨 target 或按 `tag` 订阅时，先补充事件字段与索引并重议。
- 需要超过 16 KiB 的订阅载荷或跨进程即时到达时，改用以持久事件与游标为核心的投递机制。
- 事件保留期与 `cleaned_event_id` 的游标规则变化时，重议截断语义。
