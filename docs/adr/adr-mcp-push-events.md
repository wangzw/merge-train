# 会话事件经 MCP 推送，保留按位置回读

## 背景

会话需要知道合并段何时开始检查、失败、通过或落地。此前由会话长轮询 `train.events`。speed 的 mcp 模块提供推送工具：成功应答为 `text/event-stream` 的 operation 导出为 MCP 工具，调用方保持一次 `tools/call` 打开，每条 SSE 事件作为 `notifications/progress` 送达。该推送只面向 MCP 2026-07-28 及更晚协议，要求调用方在 `_meta` 中带进度令牌，不持久化、不补发、不保证顺序。

merge-train 的 `events` 表已经保存完整事件与单调 cursor，状态与报告可以从 SQLite 读取。推送只需要降低会话看到变化的延迟，不需要成为唯一的事件来源。

## 考虑过的选项

### 继续由会话轮询 `train.events`

会话按 cursor 反复调用，或使用 `/loop` 定时轮询。

**否决**：每次轮询要占一次工具调用与 HTTP 请求，空闲时仍反复唤醒；推送工具可用后没有理由让会话承担这份轮询。

### 由服务端建立独立于工具调用的推送通道

服务端主动向已连接的 MCP 客户端推送，不要求客户端保持某次工具调用。

**否决**：当前 MCP 无状态模式下没有这种通道。资源订阅或服务端发起请求都需要会话状态与额外能力，speed 的推送设计明确没有走这两条；自建旁路会破坏“MCP 工具与 HTTP operation 同源”的不变量。

### 只使用 MCP 推送，删除 `train.events`

会话只靠推送，不保留按位置读取。

**否决**：推送不持久化、不补发、可能丢帧；断线期间的事件与慢消费者丢掉的帧将无法补齐。事件表与 cursor 是审计和重连恢复的依据，不能删除。

### 使用 MCP 推送，保留 `train.events` 回读

会话保持推送工具调用打开接收提示；重连与丢帧时用 `train.events` 按 cursor 补齐，权威状态用 `train.status` 与 `train.report` 读取。

**采纳**，见决策。

## 决策

新增 `train.watch` operation 与 MCP 推送工具：`GET /api/v1/trains/{target}/watch` 返回 `text/event-stream`，每条事件写成一条 SSE `message` 帧，事件 cursor 在 `data.id`，`data` 是与 `train.events` 相同的事件对象。连接建立时先发 ready 帧，携带订阅起始 cursor。订阅注册与 cursor 读取在同一个 target actor 消息里完成，此后提交的事件推给该 watcher；每个连接独立缓冲 64 帧，满时结束该 watcher 的流并由 handler 注销，不继续丢帧，也不阻塞 actor 或其他 watcher。

会话使用 `train.watch` 作为常规事件来源，不再轮询 `train.events`。`train.events` 保留为按位置回读：重连后以 ready 的 cursor 为边界补齐 `last_seen` 之后的事件；返回 `cursor-expired` 时取 `train.status`，把 `last_seen` 重置为它的 cursor，再用 `train.report` 补充历史与指标。推送事件与回读事件按 `id` 去重与排序。

推送只是提示，不是权威状态。事件在推送链路上丢失、乱序或连接中断都不改变合并段、检查与落地状态；调用方回读即可补齐。承载 `/api` 与 `/mcp` 的单一 loopback listener 写出时限必须为 `0s`，`mcp.max-event-bytes` 限制单条事件大小。缺少进度令牌或不满足 MCP 2026-07-28 的调用在重放前以错误结果拒绝。

## 后果

**接受的代价：**

- 会话必须保持一次长期 `tools/call` 打开；MCP 客户端不支持进度通知或会话关闭时收不到推送。
- 推送没有送达、顺序或跨重连保证；调用方必须实现按 cursor 回读与去重。
- 连接缓冲满时该 watcher 的流结束；慢消费者需要重连并按 cursor 回读补齐。
- 监听不能设置有限的写出时限，长连接会占住一个请求处理协程。
- 推送只在单个进程内可见；项目本身一个进程，因此没有跨副本问题。
- `train.watch` 的实现依赖 speed 的推送工具，该工具已实现；merge-train 自身的推送尚未实现。

## 失效条件

- MCP 提供标准的流式工具结果或独立于工具调用的服务端业务消息类型时，watcher 与推送映射重议。
- speed 的推送工具改变协议、取消或错误语义时，随之调整。
- 需要跨重连至少一次送达或跨进程即时到达时，改用以持久事件与游标为核心的投递机制。
- 主要 MCP 客户端不支持进度通知，或调用工具时不带进度令牌时，回到 `train.events` 轮询。
