# merge-train 需求

本目录描述 merge-train 从外部可见的行为、约束与验收标准，不描述实现方式。

## 索引

- [概述](overview.md)：系统是什么、提供哪些能力、整体范围边界
- [术语表](../glossary.md)：全项目共用的术语与定义
- [引用](../references.md)：文档引用的公开外部来源

### 旅程

| 旅程 | 文档 |
|---|---|
| 把一个变更送上 target | [把一个变更送上 target](journeys/journey-land-a-change.md) |

### 能力

| 能力 | 文档 |
|---|---|
| 提交与队列 | [提交与队列](features/prd-queue.md) |
| 检查与失败动作 | [检查与失败动作](features/prd-checking.md) |
| 落地与断枝 | [落地与断枝](features/prd-landing.md) |
| target 管理 | [target 管理](features/prd-targets.md) |
| 观测与报告 | [观测与报告](features/prd-observability.md) |
| 运行与部署 | [运行与部署](features/prd-operations.md) |
